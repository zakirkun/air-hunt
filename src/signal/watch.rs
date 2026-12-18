//! Watching a coin: rolling candle window -> movement events.
//!
//! One `Watcher` per (chain, address). Pure state machine: feed it
//! `MarketEvent`s, get `Vec<Event>` back. No I/O, no clock reads, no
//! global state - so a recorded session replays exactly.

use crate::model::{Candle, Coin, Event, EventKind, MarketEvent};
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
    last_liquidity: Option<f64>,
    volume_armed: Armed,
    breakout_armed: Armed,
}

impl Watcher {
    pub fn new(coin: Coin, cfg: SignalConfig) -> Self {
        Self {
            coin,
            candles: VecDeque::with_capacity(cfg.window + 1),
            cfg,
            last_liquidity: None,
            volume_armed: Armed::Yes,
            breakout_armed: Armed::Yes,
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
        }
        out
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
        EventKind::HolderShift => "holder shift",
        EventKind::HoneypotRisk => "honeypot risk",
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
}
