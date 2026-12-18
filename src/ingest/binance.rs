//! Binance public WebSocket stream source.
//!
//! One combined stream URL, `!miniTicker@arr` by default: an array of
//! 24h-rolling tickers republished every second. We keep the last price and
//! the 24h quote volume, and emit a candle-like event per ticker update -
//! cheap way to give the signal engine a live CEX feed without kline state.
//!
//! Endpoint: `wss://stream.binance.com:9443/stream?streams=!miniTicker@arr`
//! (public, no auth; 5 inbound msgs/s limit is per connection and we only
//! subscribe once per connection).

use crate::ingest::{Source, backoff};
use crate::model::{Candle, Coin, MarketEvent};
use futures_util::StreamExt;
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_util::sync::CancellationToken;

const WS_URL: &str = "wss://stream.binance.com:9443/stream?streams=!miniTicker@arr";

/// Only quote assets we care about; everything else is dropped early.
const QUOTES: [&str; 2] = ["USDT", "USDC"];

#[derive(Debug, Deserialize)]
struct MiniTicker {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "c")]
    close: String,
    #[serde(rename = "q")]
    quote_volume: String,
    #[serde(rename = "E")]
    event_time: i64,
}

#[derive(Debug, Deserialize)]
struct Envelope {
    data: Vec<MiniTicker>,
}

#[derive(Debug, Default)]
pub struct BinanceSpot;

impl BinanceSpot {
    pub fn new() -> Self {
        Self
    }
}

impl Source for BinanceSpot {
    fn name(&self) -> &'static str {
        "binance-spot"
    }

    async fn run(&self, tx: mpsc::Sender<MarketEvent>, cancel: CancellationToken) {
        let mut attempt = 0u32;
        loop {
            if cancel.is_cancelled() {
                return;
            }
            match self.session(&tx, &cancel).await {
                Ok(()) => return, // cancelled cleanly
                Err(e) => {
                    attempt += 1;
                    tracing::warn!(source = self.name(), %e, attempt, "stream error, reconnecting");
                    tokio::select! {
                        _ = tokio::time::sleep(backoff(attempt)) => {}
                        _ = cancel.cancelled() => return,
                    }
                }
            }
        }
    }
}

impl BinanceSpot {
    async fn session(
        &self,
        tx: &mpsc::Sender<MarketEvent>,
        cancel: &CancellationToken,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (ws, _) = connect_async(WS_URL).await?;
        let (_, mut read) = ws.split();
        tracing::info!(source = self.name(), "connected");
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                msg = read.next() => {
                    let Some(msg) = msg else { return Err("stream ended".into()) };
                    let text = match msg? {
                        tokio_tungstenite::tungstenite::Message::Text(t) => t,
                        tokio_tungstenite::tungstenite::Message::Ping(_) => continue, // tungstenite auto-pongs
                        tokio_tungstenite::tungstenite::Message::Close(_) => return Err("closed by peer".into()),
                        _ => continue,
                    };
                    let Ok(env) = serde_json::from_str::<Envelope>(&text) else { continue };
                    for t in env.data {
                        let Some(ev) = normalize(t) else { continue };
                        // Bounded channel: drop on full rather than queue forever.
                        // Next ticker update for the same symbol supersedes this one.
                        match tx.try_send(ev) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {}
                            Err(mpsc::error::TrySendError::Closed(_)) => return Ok(()),
                        }
                    }
                }
            }
        }
    }
}

fn normalize(t: MiniTicker) -> Option<MarketEvent> {
    let base = QUOTES.iter().find_map(|q| t.symbol.strip_suffix(q))?;
    if base.is_empty() {
        return None;
    }
    let close: Decimal = t.close.parse().ok()?;
    let volume: Decimal = t.quote_volume.parse().ok()?;
    if close.is_zero() {
        return None;
    }
    Some(MarketEvent::Candle {
        coin: Coin {
            chain: "binance".into(),
            address: t.symbol.clone(),
            symbol: base.to_string(),
        },
        candle: Candle {
            open: close,
            high: close,
            low: close,
            close,
            volume,
            ts: t.event_time / 1000, // ms -> s
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_usdt_pair() {
        let ev = normalize(MiniTicker {
            symbol: "SOLUSDT".into(),
            close: "150.25".into(),
            quote_volume: "1000000".into(),
            event_time: 1_700_000_000_000,
        })
        .expect("event");
        assert_eq!(ev.coin().symbol, "SOL");
        assert_eq!(ev.coin().address, "SOLUSDT");
        assert_eq!(ev.ts(), 1_700_000_000);
    }

    #[test]
    fn drops_other_quotes_and_bad_prices() {
        let other = MiniTicker { symbol: "SOLBTC".into(), close: "0.001".into(), quote_volume: "1".into(), event_time: 0 };
        assert!(normalize(other).is_none());
        let bad = MiniTicker { symbol: "SOLUSDT".into(), close: "nope".into(), quote_volume: "1".into(), event_time: 0 };
        assert!(normalize(bad).is_none());
    }
}
