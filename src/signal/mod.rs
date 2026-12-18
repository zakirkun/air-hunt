//! Signal engine facade: routes events to per-coin watchers.

pub mod indicators;
pub mod watch;

pub use watch::{SignalConfig, Watcher};

use crate::model::{Event, MarketEvent};
use std::collections::HashMap;

/// Owns one `Watcher` per coin and fans events out.
#[derive(Debug, Default)]
pub struct Engine {
    cfg: SignalConfig,
    /// Per-coin config overrides (meme, stablecoin presets).
    profiles: HashMap<(String, String), SignalConfig>,
    watchers: HashMap<(String, String), Watcher>,
}

impl Engine {
    pub fn new(cfg: SignalConfig) -> Self {
        Self { cfg, profiles: HashMap::new(), watchers: HashMap::new() }
    }

    /// Use `cfg` for this coin's watcher (meme, stablecoin, ...). Applies
    /// immediately: an existing watcher is rebuilt with the new config.
    pub fn set_profile(&mut self, chain: &str, address: &str, cfg: SignalConfig) {
        let key = (chain.to_string(), address.to_string());
        self.watchers.remove(&key);
        self.profiles.insert(key, cfg);
    }

    /// Feed one normalized market event; returns alert-worthy events.
    pub fn process(&mut self, ev: &MarketEvent) -> Vec<Event> {
        let key = (ev.coin().chain.clone(), ev.coin().address.clone());
        let cfg = self.profiles.get(&key).unwrap_or(&self.cfg);
        // ponytail: unbounded watcher map - add an idle sweep when symbol count
        // from discovery grows (drop watchers with no event for N minutes).
        let w = self
            .watchers
            .entry(key)
            .or_insert_with(|| Watcher::new(ev.coin().clone(), cfg.clone()));
        w.on_event(ev)
            .into_iter()
            .filter(|e| e.score >= cfg.alert_threshold || e.severity == crate::model::Severity::Crit)
            .collect()
    }

    pub fn watched(&self) -> usize {
        self.watchers.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Candle, Coin};
    use rust_decimal::Decimal;

    fn ev(addr: &str, volume: f64, ts: i64) -> MarketEvent {
        let d = Decimal::from_f64_retain(volume).unwrap();
        let px = Decimal::from_f64_retain(1.0).unwrap();
        MarketEvent::Candle {
            coin: Coin { chain: "solana".into(), address: addr.into(), symbol: addr.into() },
            candle: Candle { open: px, high: px, low: px, close: px, volume: d, ts },
        }
    }

    #[test]
    fn routes_per_coin_and_filters_by_score() {
        let mut e = Engine::new(SignalConfig { min_bars: 3, alert_threshold: 0, ..Default::default() });
        for i in 0..5 {
            e.process(&ev("A", 100.0, i));
            e.process(&ev("B", 100.0, i));
        }
        assert_eq!(e.watched(), 2);
        let out = e.process(&ev("A", 50_000.0, 5));
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].coin.address, "A");
    }

    /// Per-coin profiles: a stablecoin depeg must fire even when another
    /// coin's watcher is just feeding candles, and presets are per watcher.
    #[test]
    fn profiles_are_per_coin() {
        let mut e = Engine::new(SignalConfig::default());
        e.set_profile("solana", "USDX", SignalConfig::stablecoin(1.0));
        let px = |x: f64| Decimal::from_f64_retain(x).unwrap();
        let feed = |e: &mut Engine, addr: &str, price: f64, ts: i64| {
            let d = px(price);
            e.process(&MarketEvent::Candle {
                coin: Coin { chain: "solana".into(), address: addr.into(), symbol: addr.into() },
                candle: Candle { open: d, high: d, low: d, close: d, volume: d, ts },
            })
        };
        for i in 0..12 {
            feed(&mut e, "USDX", 1.0, i);
            feed(&mut e, "PEPE", 1.0, i);
        }
        let out = feed(&mut e, "USDX", 0.95, 12);
        assert!(out.iter().any(|x| x.kind == crate::model::EventKind::StablecoinDepeg), "{out:?}");
        let out = feed(&mut e, "PEPE", 0.95, 12);
        assert!(out.iter().all(|x| x.kind != crate::model::EventKind::StablecoinDepeg), "{out:?}");
    }
}
