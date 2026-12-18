//! Core domain types shared by ingest, signal engine and alert router.
//!
//! Prices and amounts are `Decimal` - never `f64` - because money math must
//! not drift. Indicators that need float math convert explicitly at the edge.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// A tradeable token on a chain.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Coin {
    /// Chain id, e.g. "solana", "ethereum".
    pub chain: String,
    /// Token mint / contract address.
    pub address: String,
    pub symbol: String,
}

/// One OHLCV bar for a coin.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Candle {
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    /// Unix seconds at the start of the bar.
    pub ts: i64,
}

impl Candle {
    /// Typical price - the VWAP price input.
    pub fn typical_price(&self) -> Decimal {
        (self.high + self.low + self.close) / Decimal::from(3)
    }
}

/// Normalized market data entering the signal engine.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MarketEvent {
    /// A completed candle for a coin.
    Candle { coin: Coin, candle: Candle },
    /// Current liquidity of the pair in USD.
    Liquidity { coin: Coin, usd: Decimal, ts: i64 },
    /// One executed trade - the whale detector's input.
    Trade { coin: Coin, side: Side, price: Decimal, qty: Decimal, ts: i64 },
    /// Tokens received without buying them - the airdrop watcher's input.
    /// `usd` is the estimated value when a price is known.
    Airdrop { coin: Coin, amount: Decimal, usd: Option<Decimal>, source: String, ts: i64 },
}

/// Aggressor side of a trade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Buy,
    Sell,
}

impl MarketEvent {
    pub fn coin(&self) -> &Coin {
        match self {
            MarketEvent::Candle { coin, .. }
            | MarketEvent::Liquidity { coin, .. }
            | MarketEvent::Trade { coin, .. }
            | MarketEvent::Airdrop { coin, .. } => coin,
        }
    }

    pub fn ts(&self) -> i64 {
        match self {
            MarketEvent::Candle { candle, .. } => candle.ts,
            MarketEvent::Liquidity { ts, .. }
            | MarketEvent::Trade { ts, .. }
            | MarketEvent::Airdrop { ts, .. } => *ts,
        }
    }
}

/// What the signal engine emits for the alert layer.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub coin: Coin,
    pub kind: EventKind,
    pub severity: Severity,
    /// Human summary, rendered per channel by the alert layer.
    pub summary: String,
    /// `score` 0-100 at emission time.
    pub score: u8,
    pub ts: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventKind {
    NewCoin,
    VolumeSpike,
    PriceBreakout,
    LiquidityDrop,
    WhaleBuy,
    WhaleSell,
    HolderShift,
    HoneypotRisk,
    /// Tokens arrived in a watched wallet.
    AirdropFound,
    /// Stablecoin drifted from its peg.
    StablecoinDepeg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Severity {
    Info,
    Warn,
    Crit,
}

impl EventKind {
    /// Stable wire/DB name - also used in dedupe keys, so never rename.
    pub fn as_str(self) -> &'static str {
        match self {
            EventKind::NewCoin => "NEW_COIN",
            EventKind::VolumeSpike => "VOLUME_SPIKE",
            EventKind::PriceBreakout => "PRICE_BREAKOUT",
            EventKind::LiquidityDrop => "LIQUIDITY_DROP",
            EventKind::WhaleBuy => "WHALE_BUY",
            EventKind::WhaleSell => "WHALE_SELL",
            EventKind::HolderShift => "HOLDER_SHIFT",
            EventKind::HoneypotRisk => "HONEYPOT_RISK",
            EventKind::AirdropFound => "AIRDROP_FOUND",
            EventKind::StablecoinDepeg => "STABLECOIN_DEPEG",
        }
    }

    pub fn default_severity(self) -> Severity {
        match self {
            EventKind::NewCoin | EventKind::WhaleBuy | EventKind::AirdropFound => Severity::Info,
            EventKind::VolumeSpike
            | EventKind::PriceBreakout
            | EventKind::HolderShift
            | EventKind::WhaleSell => Severity::Warn,
            EventKind::LiquidityDrop
            | EventKind::HoneypotRisk
            | EventKind::StablecoinDepeg => Severity::Crit,
        }
    }
}
