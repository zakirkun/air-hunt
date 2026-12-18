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
    watchers: HashMap<(String, String), Watcher>,
}

impl Engine {
    pub fn new(cfg: SignalConfig) -> Self {
        Self { cfg, watchers: HashMap::new() }
    }

    /// Feed one normalized market event; returns alert-worthy events.
    pub fn process(&mut self, ev: &MarketEvent) -> Vec<Event> {
        let key = (ev.coin().chain.clone(), ev.coin().address.clone());
        // ponytail: unbounded watcher map - add an idle sweep when symbol count
        // from discovery grows (drop watchers with no event for N minutes).
        let w = self
            .watchers
            .entry(key)
            .or_insert_with(|| Watcher::new(ev.coin().clone(), self.cfg.clone()));
        w.on_event(ev)
            .into_iter()
            .filter(|e| e.score >= self.cfg.alert_threshold || e.severity == crate::model::Severity::Crit)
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
}
