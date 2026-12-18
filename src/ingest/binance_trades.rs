//! Binance aggregate trade stream - input for whale detection.
//!
//! `wss://stream.binance.com:9443/ws/{symbol}@aggTrade` pushes every
//! aggregated trade: aggTrades merge fills from the same taker order at the
//! same price, so one message ~ one aggressor decision, which is exactly the
//! granularity a whale detector wants.
//!
//! One connection per symbol (`m` = buyer-is-maker decides the side: true
//! means the taker sold). Connection limit is 300 per 5 minutes per IP, so
//! watch a curated list, not every pair.

use crate::ingest::Source;
use crate::model::{Coin, MarketEvent, Side};
use futures_util::StreamExt;
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_tungstenite::connect_async;
use tokio_util::sync::CancellationToken;

/// Base URL; `{symbol}` is the Binance pair (e.g. `SOLUSDT`).
const WS_BASE: &str = "wss://stream.binance.com:9443/ws";

#[derive(Debug, Deserialize)]
struct AggTrade {
    /// Price.
    #[serde(rename = "p")]
    price: String,
    /// Quantity (base asset).
    #[serde(rename = "q")]
    qty: String,
    /// Trade time, ms.
    #[serde(rename = "T")]
    trade_time: i64,
    /// Buyer is market maker: true = taker sold.
    #[serde(rename = "m")]
    buyer_is_maker: bool,
}

/// Streams aggregate trades for one Binance symbol.
#[derive(Debug)]
pub struct BinanceTrades {
    /// Binance pair, e.g. `SOLUSDT`.
    symbol: String,
    /// Display symbol for the coin (e.g. `SOL`).
    base: String,
}

impl BinanceTrades {
    pub fn new(symbol: impl Into<String>) -> Self {
        let symbol = symbol.into();
        let base = symbol
            .strip_suffix("USDT")
            .or_else(|| symbol.strip_suffix("USDC"))
            .unwrap_or(&symbol)
            .to_string();
        Self { symbol, base }
    }

    fn url(&self) -> String {
        format!("{WS_BASE}/{}@aggTrade", self.symbol.to_lowercase())
    }

    fn coin(&self) -> Coin {
        Coin { chain: "binance".into(), address: self.symbol.clone(), symbol: self.base.clone() }
    }

    async fn session(
        &self,
        tx: &mpsc::Sender<MarketEvent>,
        cancel: &CancellationToken,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (ws, _) = connect_async(self.url()).await?;
        let (_, mut read) = ws.split();
        tracing::info!(source = self.name(), symbol = self.symbol, "trade stream connected");
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                msg = read.next() => {
                    let Some(msg) = msg else { return Err("stream ended".into()) };
                    let text = match msg? {
                        tokio_tungstenite::tungstenite::Message::Text(t) => t,
                        tokio_tungstenite::tungstenite::Message::Close(_) => return Err("closed by peer".into()),
                        _ => continue,
                    };
                    let Ok(t) = serde_json::from_str::<AggTrade>(&text) else { continue };
                    let Some(ev) = normalize(self.coin(), t) else { continue };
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

impl Source for BinanceTrades {
    fn name(&self) -> &'static str {
        "binance-trades"
    }

    async fn run(&self, tx: mpsc::Sender<MarketEvent>, cancel: CancellationToken) {
        crate::ingest::ws_supervisor(self.name(), cancel.clone(), || self.session(&tx, &cancel))
            .await;
    }
}

fn normalize(coin: Coin, t: AggTrade) -> Option<MarketEvent> {
    let price: Decimal = t.price.parse().ok()?;
    let qty: Decimal = t.qty.parse().ok()?;
    if price.is_zero() || qty.is_zero() {
        return None;
    }
    Some(MarketEvent::Trade {
        coin,
        side: if t.buyer_is_maker { Side::Sell } else { Side::Buy },
        price,
        qty,
        ts: t.trade_time / 1000,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(m: bool) -> AggTrade {
        AggTrade { price: "150.25".into(), qty: "2".into(), trade_time: 1_700_000_000_000, buyer_is_maker: m }
    }

    #[test]
    fn side_follows_aggressor() {
        let coin = Coin { chain: "binance".into(), address: "SOLUSDT".into(), symbol: "SOL".into() };
        // buyer is maker -> taker sold
        let ev = normalize(coin.clone(), raw(true)).unwrap();
        assert!(matches!(ev, MarketEvent::Trade { side: Side::Sell, .. }));
        let ev = normalize(coin, raw(false)).unwrap();
        assert!(matches!(ev, MarketEvent::Trade { side: Side::Buy, .. }));
    }

    #[test]
    fn parses_decimals_and_seconds() {
        let coin = Coin { chain: "binance".into(), address: "SOLUSDT".into(), symbol: "SOL".into() };
        let MarketEvent::Trade { price, qty, ts, .. } = normalize(coin, raw(false)).unwrap() else {
            panic!("expected trade")
        };
        assert_eq!(price, Decimal::new(15025, 2));
        assert_eq!(qty, Decimal::from(2));
        assert_eq!(ts, 1_700_000_000);
    }

    #[test]
    fn rejects_zero_and_garbage() {
        let coin = Coin { chain: "binance".into(), address: "SOLUSDT".into(), symbol: "SOL".into() };
        let mut t = raw(false);
        t.qty = "0".into();
        assert!(normalize(coin.clone(), t).is_none());
        let mut t = raw(false);
        t.price = "nope".into();
        assert!(normalize(coin, t).is_none());
    }

    #[test]
    fn url_and_base_symbol() {
        let s = BinanceTrades::new("SOLUSDT");
        assert_eq!(s.url(), "wss://stream.binance.com:9443/ws/solusdt@aggTrade");
        assert_eq!(s.coin().symbol, "SOL");
    }
}
