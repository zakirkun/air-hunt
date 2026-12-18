//! Watching a coin: rolling candle window -> movement events.
//!
//! One `Watcher` per (chain, address). Pure state machine: feed it
//! `MarketEvent`s, get `Vec<Event>` back. No I/O, no clock reads, no
//! global state - so a recorded session replays exactly.

use crate::model::{Candle, Coin, Event, EventKind, MarketEvent, Side};
use std::collections::VecDeque;

/// Tunables for one watcher. Defaults are the documented starting points.
#[derive(Debug, Clone)]
pub struct SignalConfig {
    /// Candle window used for rolling statistics.
    pub window: usize,
    /// Robust z-score threshold for volume spikes.
    pub volume_z_threshold: f64,
    /// After firing, z must drop below `threshold - hysteresis` to re-arm.
    pub hysteresis: f64,
    /// Percent return over the window that counts as momentum.
    pub breakout_roc_pct: f64,
    /// Relative liquidity change (negative) that counts as a drop.
    pub liquidity_drop_pct: f64,
    /// Minimum bars before any statistic is trusted.
    pub min_bars: usize,
    /// Composite score threshold - below this, movement is recorded but not alerted.
    pub alert_threshold: u8,
    /// A trade is a whale when its USD notional is at least this multiple of
    /// the rolling median trade notional.
    pub whale_multiplier: f64,
    /// Trades kept for the whale baseline.
    pub trade_window: usize,
    /// Minimum trades in the window before the whale baseline is trusted.
    pub min_trades: usize,
    /// Absolute floor: trades below this many USD are never whales, no
    /// matter the multiplier (dust market with a dust median).
    pub whale_min_usd: f64,
    /// Expected price for a pegged asset (stablecoin). `None` = not a
    /// stablecoin, no peg check.
    pub peg: Option<f64>,
    /// Peg deviation in percent that counts as a depeg.
    pub depeg_pct: f64,
}

impl Default for SignalConfig {
    fn default() -> Self {
        Self {
            window: 30,
            volume_z_threshold: 3.0,
            hysteresis: 1.0,
            breakout_roc_pct: 10.0,
            liquidity_drop_pct: -20.0,
            min_bars: 10,
            alert_threshold: 70,
            whale_multiplier: 5.0,
            trade_window: 100,
            min_trades: 20,
            whale_min_usd: 1_000.0,
            peg: None,
            depeg_pct: 2.0,
        }
    }
}

impl SignalConfig {
    /// Meme coin profile: fast and noisy. Lower thresholds because these
    /// tokens move in minutes, higher absolute floors because the market is
    /// full of dust. Pair with the safety gates before alerting.
    pub fn meme() -> Self {
        Self {
            window: 15,
            volume_z_threshold: 2.5,
            breakout_roc_pct: 15.0,
            liquidity_drop_pct: -30.0,
            min_bars: 5,
            whale_multiplier: 3.0,
            whale_min_usd: 500.0,
            ..Default::default()
        }
    }

    /// Stablecoin profile: quiet. Peg check on, volume anomalies still fire
    /// (a stablecoin's volume spike means redemption pressure, worth seeing).
    pub fn stablecoin(peg: f64) -> Self {
        Self {
            peg: Some(peg),
            depeg_pct: 2.0,
            volume_z_threshold: 4.0,
            breakout_roc_pct: 5.0,
            liquidity_drop_pct: -15.0,
            whale_multiplier: 10.0,
            ..Default::default()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Armed {
    Yes,
    Fired,
}

/// Rolling state for one coin.
#[derive(Debug)]
pub struct Watcher {
    coin: Coin,
    cfg: SignalConfig,
    candles: VecDeque<Candle>,
    /// USD notional of recent trades - whale baseline.
    trade_notionals: VecDeque<f64>,
    last_liquidity: Option<f64>,
    volume_armed: Armed,
    breakout_armed: Armed,
    depeg_armed: Armed,
}

impl Watcher {
    pub fn new(coin: Coin, cfg: SignalConfig) -> Self {
        Self {
            coin,
            candles: VecDeque::with_capacity(cfg.window + 1),
            trade_notionals: VecDeque::with_capacity(cfg.trade_window + 1),
            cfg,
            last_liquidity: None,
            volume_armed: Armed::Yes,
            breakout_armed: Armed::Yes,
            depeg_armed: Armed::Yes,
        }
    }

    pub fn coin(&self) -> &Coin {
        &self.coin
    }

    /// Process one normalized event. Returns events worth alerting.
    pub fn on_event(&mut self, ev: &MarketEvent) -> Vec<Event> {
        debug_assert_eq!(ev.coin(), &self.coin, "event routed to wrong watcher");
        let mut out = Vec::new();
        match ev {
            MarketEvent::Candle { candle, .. } => self.on_candle(candle, &mut out),
            MarketEvent::Liquidity { usd, ts, .. } => self.on_liquidity(decimal_to_f64(*usd), *ts, &mut out),
            MarketEvent::Trade { side, price, qty, ts, .. } => {
                self.on_trade(*side, decimal_to_f64(*price), decimal_to_f64(*qty), *ts, &mut out)
            }
            MarketEvent::Airdrop { amount, usd, source, ts, .. } => {
                self.on_airdrop(*amount, *usd, source, *ts, &mut out)
            }
        }
        out
    }

    /// Any token that lands in a watched wallet unprompted is news - fake
    /// airdrops are also a phishing vector, hence "verify before interacting"
    /// in the summary. `usd` is best-effort (price lookup may fail).
    fn on_airdrop(
        &mut self,
        amount: rust_decimal::Decimal,
        usd: Option<rust_decimal::Decimal>,
        source: &str,
        ts: i64,
        out: &mut Vec<Event>,
    ) {
        if amount.is_zero() {
            return;
        }
        let value = match usd {
            Some(v) => format!("~${v:.2}"),
            None => "value unknown".to_string(),
        };
        out.push(self.event(
            EventKind::AirdropFound,
            format!("received {amount} from {source} ({value}) - verify before interacting"),
            ts,
        ));
    }

    /// Whale detection: a trade whose USD notional is `whale_multiplier` times
    /// the rolling median notional (and above an absolute floor).
    ///
    /// Median, not mean: one whale must not raise the baseline enough to hide
    /// the next one. The current trade is compared against the window
    /// *before* it is pushed.
    fn on_trade(
        &mut self,
        side: crate::model::Side,
        price: f64,
        qty: f64,
        ts: i64,
        out: &mut Vec<Event>,
    ) {
        let notional = price * qty;
        if notional <= 0.0 {
            return;
        }
        if self.trade_notionals.len() >= self.cfg.min_trades {
            let base = crate::signal::indicators::median(
                &self.trade_notionals.iter().copied().collect::<Vec<f64>>(),
            );
            if notional >= self.cfg.whale_min_usd && notional >= base * self.cfg.whale_multiplier {
                let kind = match side {
                    crate::model::Side::Buy => EventKind::WhaleBuy,
                    crate::model::Side::Sell => EventKind::WhaleSell,
                };
                out.push(self.event(
                    kind,
                    format!(
                        "{side:?} ${notional:.0} ({:.1}x median ${base:.0})",
                        if base > 0.0 { notional / base } else { f64::INFINITY }
                    ),
                    ts,
                ));
            }
        }
        self.trade_notionals.push_back(notional);
        while self.trade_notionals.len() > self.cfg.trade_window {
            self.trade_notionals.pop_front();
        }
    }

    fn on_candle(&mut self, c: &Candle, out: &mut Vec<Event>) {
        self.candles.push_back(c.clone());
        while self.candles.len() > self.cfg.window {
            self.candles.pop_front();
        }
        if self.candles.len() < self.cfg.min_bars {
            return;
        }

        let vols: Vec<f64> = self.candles.iter().map(|c| decimal_to_f64(c.volume)).collect();
        let closes: Vec<f64> = self.candles.iter().map(|c| decimal_to_f64(c.close)).collect();
        // Statistics over the window *excluding* the newest bar.
        let (hist_vol, cur_vol) = vols.split_at(vols.len() - 1);
        let (hist_close, cur_close) = closes.split_at(closes.len() - 1);
        let cur_vol = cur_vol[0];
        let cur_close = cur_close[0];

        let z = crate::signal::indicators::robust_z(cur_vol, hist_vol);

        // Volume spike with hysteresis: fire once, re-arm only after z drops.
        match self.volume_armed {
            Armed::Yes if z >= self.cfg.volume_z_threshold => {
                self.volume_armed = Armed::Fired;
                out.push(self.event(
                    EventKind::VolumeSpike,
                    format!("volume z={z:.1} (thr {:.1})", self.cfg.volume_z_threshold),
                    c.ts,
                ));
            }
            Armed::Fired if z < self.cfg.volume_z_threshold - self.cfg.hysteresis => {
                self.volume_armed = Armed::Yes;
            }
            _ => {}
        }

        // Breakout: newest close above the prior window high with momentum.
        let base = *hist_close.first().unwrap_or(&cur_close);
        let roc_pct = if base > 0.0 { (cur_close / base - 1.0) * 100.0 } else { 0.0 };
        let prior_high = hist_close.iter().copied().fold(f64::MIN, f64::max);
        match self.breakout_armed {
            Armed::Yes if cur_close > prior_high && roc_pct >= self.cfg.breakout_roc_pct => {
                self.breakout_armed = Armed::Fired;
                out.push(self.event(
                    EventKind::PriceBreakout,
                    format!("close {cur_close:.6} > high {prior_high:.6}, ROC {roc_pct:.1}%"),
                    c.ts,
                ));
            }
            Armed::Fired if cur_close <= prior_high => self.breakout_armed = Armed::Yes,
            _ => {}
        }

        // Stablecoin peg: fires on drift beyond `depeg_pct`, re-arms only
        // when price returns within half the threshold (no flapping).
        if let Some(peg) = self.cfg.peg {
            let dev_pct = (cur_close / peg - 1.0) * 100.0;
            match self.depeg_armed {
                Armed::Yes if dev_pct.abs() >= self.cfg.depeg_pct => {
                    self.depeg_armed = Armed::Fired;
                    out.push(self.event(
                        EventKind::StablecoinDepeg,
                        format!("{cur_close:.4} vs peg {peg:.4} ({dev_pct:+.2}%)"),
                        c.ts,
                    ));
                }
                Armed::Fired if dev_pct.abs() < self.cfg.depeg_pct / 2.0 => {
                    self.depeg_armed = Armed::Yes;
                }
                _ => {}
            }
        }
    }

    fn on_liquidity(&mut self, usd: f64, ts: i64, out: &mut Vec<Event>) {
        if let Some(prev) = self.last_liquidity {
            if prev > 0.0 {
                let pct = (usd / prev - 1.0) * 100.0;
                if pct <= self.cfg.liquidity_drop_pct {
                    out.push(self.event(
                        EventKind::LiquidityDrop,
                        format!("liquidity {pct:.1}% ({prev:.0} -> {usd:.0} USD)"),
                        ts,
                    ));
                }
            }
        }
        self.last_liquidity = Some(usd);
    }

    fn event(&self, kind: EventKind, detail: String, ts: i64) -> Event {
        let score = crate::score::score_for(kind, &detail);
        Event {
            coin: self.coin.clone(),
            kind,
            severity: kind.default_severity(),
            summary: format!("{} {}: {detail}", self.coin.symbol, kind_name(kind)),
            score,
            ts,
        }
    }
}

fn kind_name(k: EventKind) -> &'static str {
    match k {
        EventKind::NewCoin => "new coin",
        EventKind::VolumeSpike => "volume spike",
        EventKind::PriceBreakout => "price breakout",
        EventKind::LiquidityDrop => "liquidity drop",
        EventKind::WhaleBuy => "whale buy",
        EventKind::WhaleSell => "whale sell",
        EventKind::HolderShift => "holder shift",
        EventKind::HoneypotRisk => "honeypot risk",
        EventKind::AirdropFound => "airdrop",
        EventKind::StablecoinDepeg => "stablecoin depeg",
    }
}

pub fn decimal_to_f64(d: rust_decimal::Decimal) -> f64 {
    d.to_string().parse().unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Severity;
    use rust_decimal::Decimal;

    fn coin() -> Coin {
        Coin { chain: "solana".into(), address: "mint".into(), symbol: "TEST".into() }
    }

    fn candle(close: f64, volume: f64, ts: i64) -> MarketEvent {
        let d = |x: f64| Decimal::from_f64_retain(x).unwrap();
        MarketEvent::Candle {
            coin: coin(),
            candle: Candle { open: d(close), high: d(close), low: d(close), close: d(close), volume: d(volume), ts },
        }
    }

    #[test]
    fn volume_spike_fires_once_with_hysteresis() {
        let cfg = SignalConfig { min_bars: 5, window: 10, ..Default::default() };
        let mut w = Watcher::new(coin(), cfg);
        // Flat volume baseline.
        for i in 0..8 {
            assert!(w.on_event(&candle(1.0, 100.0, i)).is_empty());
        }
        // Spike.
        let evs = w.on_event(&candle(1.0, 10_000.0, 8));
        assert_eq!(evs.len(), 1, "spike fires once: {evs:?}");
        assert_eq!(evs[0].kind, EventKind::VolumeSpike);
        // Still elevated -> no re-fire (MAD stays 0-ish -> z is huge, but armed=Fired).
        let evs = w.on_event(&candle(1.0, 10_000.0, 9));
        assert!(evs.iter().all(|e| e.kind != EventKind::VolumeSpike), "no re-fire: {evs:?}");
    }

    #[test]
    fn liquidity_drop_fires_crit() {
        let mut w = Watcher::new(coin(), SignalConfig::default());
        let d = |x: f64| Decimal::from_f64_retain(x).unwrap();
        assert!(w.on_event(&MarketEvent::Liquidity { coin: coin(), usd: d(100_000.0), ts: 0 }).is_empty());
        let evs = w.on_event(&MarketEvent::Liquidity { coin: coin(), usd: d(70_000.0), ts: 1 });
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].severity, Severity::Crit);
        assert_eq!(evs[0].kind, EventKind::LiquidityDrop);
    }

    #[test]
    fn breakout_needs_high_and_momentum() {
        let cfg = SignalConfig { min_bars: 3, window: 5, breakout_roc_pct: 10.0, ..Default::default() };
        let mut w = Watcher::new(coin(), cfg);
        for (i, px) in [2.0, 2.0, 2.0].iter().enumerate() {
            assert!(w.on_event(&candle(*px, 100.0, i as i64)).is_empty());
        }
        let evs = w.on_event(&candle(2.5, 100.0, 3));
        assert!(evs.iter().any(|e| e.kind == EventKind::PriceBreakout), "{evs:?}");
    }

    fn trade(side: Side, price: f64, qty: f64, ts: i64) -> MarketEvent {
        let d = |x: f64| Decimal::from_f64_retain(x).unwrap();
        MarketEvent::Trade { coin: coin(), side, price: d(price), qty: d(qty), ts }
    }

    #[test]
    fn whale_fires_on_large_trade_after_baseline() {
        let cfg = SignalConfig { min_trades: 10, trade_window: 50, whale_min_usd: 100.0, ..Default::default() };
        let mut w = Watcher::new(coin(), cfg);
        // Baseline: 10 small $10 trades.
        for i in 0..10 {
            assert!(w.on_event(&trade(Side::Buy, 1.0, 10.0, i)).is_empty());
        }
        // $5000 buy = 500x median -> whale.
        let evs = w.on_event(&trade(Side::Buy, 1.0, 5_000.0, 10));
        assert_eq!(evs.len(), 1, "{evs:?}");
        assert_eq!(evs[0].kind, EventKind::WhaleBuy);
        // Sell side maps to WhaleSell.
        let evs = w.on_event(&trade(Side::Sell, 1.0, 5_000.0, 11));
        assert_eq!(evs[0].kind, EventKind::WhaleSell);
    }

    #[test]
    fn whale_respects_absolute_floor() {
        let cfg = SignalConfig { min_trades: 5, whale_min_usd: 1_000.0, ..Default::default() };
        let mut w = Watcher::new(coin(), cfg);
        for i in 0..5 {
            w.on_event(&trade(Side::Buy, 1.0, 0.01, i)); // $0.01 baseline
        }
        // 100x median but only $1 -> below floor.
        let evs = w.on_event(&trade(Side::Buy, 1.0, 1.0, 5));
        assert!(evs.is_empty(), "{evs:?}");
    }

    #[test]
    fn whale_needs_min_trades() {
        let cfg = SignalConfig { min_trades: 10, ..Default::default() };
        let mut w = Watcher::new(coin(), cfg);
        // Big trade with no baseline yet -> no alert.
        assert!(w.on_event(&trade(Side::Buy, 1.0, 100_000.0, 0)).is_empty());
    }

    #[test]
    fn median_baseline_not_poisoned_by_whale() {
        let cfg = SignalConfig { min_trades: 10, trade_window: 50, whale_min_usd: 100.0, ..Default::default() };
        let mut w = Watcher::new(coin(), cfg);
        for i in 0..10 {
            w.on_event(&trade(Side::Buy, 1.0, 10.0, i));
        }
        // First whale raises the mean but not the median baseline.
        let first = w.on_event(&trade(Side::Buy, 1.0, 5_000.0, 10));
        assert_eq!(first.len(), 1);
        // A second whale of the same size still fires.
        let second = w.on_event(&trade(Side::Buy, 1.0, 5_000.0, 11));
        assert_eq!(second.len(), 1, "{second:?}");
    }

    #[test]
    fn airdrop_always_reported_with_value_or_unknown() {
        let mut w = Watcher::new(coin(), SignalConfig::default());
        let d = |x: f64| Decimal::from_f64_retain(x).unwrap();
        let priced = MarketEvent::Airdrop {
            coin: coin(), amount: d(500.0), usd: Some(d(12.5)), source: "wallet So11...1112".into(), ts: 7,
        };
        let evs = w.on_event(&priced);
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].kind, EventKind::AirdropFound);
        assert!(evs[0].summary.contains("~$12.50"), "{}", evs[0].summary);
        assert!(evs[0].summary.contains("verify before interacting"));

        let unpriced = MarketEvent::Airdrop {
            coin: coin(), amount: d(1.0), usd: None, source: "wallet x".into(), ts: 8,
        };
        let evs = w.on_event(&unpriced);
        assert!(evs[0].summary.contains("value unknown"));
    }

    #[test]
    fn zero_amount_airdrop_ignored() {
        let mut w = Watcher::new(coin(), SignalConfig::default());
        let ev = MarketEvent::Airdrop {
            coin: coin(), amount: Decimal::ZERO, usd: None, source: "x".into(), ts: 1,
        };
        assert!(w.on_event(&ev).is_empty());
    }

    #[test]
    fn stablecoin_depeg_fires_crit_once_with_hysteresis() {
        let mut w = Watcher::new(coin(), SignalConfig::stablecoin(1.0));
        // Feed flat 1.00 baseline.
        for i in 0..15 {
            assert!(w.on_event(&candle(1.0, 1e6, i)).is_empty(), "bar {i}");
        }
        // 2.5% off peg -> depeg.
        let evs = w.on_event(&candle(0.975, 1e6, 15));
        let depeg: Vec<_> = evs.iter().filter(|e| e.kind == EventKind::StablecoinDepeg).collect();
        assert_eq!(depeg.len(), 1, "{evs:?}");
        assert_eq!(depeg[0].severity, Severity::Crit);
        // Still off peg -> no re-fire.
        let evs = w.on_event(&candle(0.97, 1e6, 16));
        assert!(evs.iter().all(|e| e.kind != EventKind::StablecoinDepeg), "{evs:?}");
        // Back near peg re-arms, then a new depeg fires.
        w.on_event(&candle(1.0, 1e6, 17));
        let evs = w.on_event(&candle(0.98, 1e6, 18));
        assert!(evs.iter().any(|e| e.kind == EventKind::StablecoinDepeg), "{evs:?}");
    }

    #[test]
    fn regular_coin_has_no_peg_check() {
        let mut w = Watcher::new(coin(), SignalConfig::default());
        for i in 0..15 {
            w.on_event(&candle(1.0, 100.0, i));
        }
        let evs = w.on_event(&candle(0.5, 100.0, 15));
        assert!(evs.iter().all(|e| e.kind != EventKind::StablecoinDepeg));
    }

    #[test]
    fn meme_preset_is_more_sensitive_than_default() {
        let m = SignalConfig::meme();
        let d = SignalConfig::default();
        assert!(m.volume_z_threshold < d.volume_z_threshold);
        assert!(m.min_bars < d.min_bars);
        assert!(m.whale_multiplier < d.whale_multiplier);
        assert_eq!(m.peg, None);
        assert_eq!(SignalConfig::stablecoin(1.0).peg, Some(1.0));
    }
}
