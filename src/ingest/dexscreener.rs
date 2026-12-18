//! DexScreener REST poller source.
//!
//! Polls the pair search endpoint and emits `Liquidity` events for Solana
//! pairs. Rate limit is shared: 300 rpm for pair/token/search endpoints
//! (docs.dexscreener.com). With the default 30s interval and one request per
//! poll we sit at 2 rpm - well inside the budget.
//!
//! Endpoint: `GET https://api.dexscreener.com/latest/dex/search?q=solana`

use crate::ingest::{Source, backoff};
use crate::model::{Coin, MarketEvent};
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const API: &str = "https://api.dexscreener.com/latest/dex/search?q=solana";

#[derive(Debug, Deserialize)]
struct Resp {
    #[serde(default)]
    pairs: Vec<Pair>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pair {
    chain_id: String,
    base_token: TokenInfo,
    #[serde(default)]
    liquidity: Option<Liquidity>,
    #[serde(default)]
    price_usd: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TokenInfo {
    address: String,
    symbol: String,
}

#[derive(Debug, Deserialize)]
struct Liquidity {
    usd: Option<f64>,
}

/// Polls every `interval` until cancelled.
#[derive(Debug)]
pub struct DexScreener {
    interval: std::time::Duration,
    client: reqwest::Client,
}

impl DexScreener {
    pub fn new(interval: std::time::Duration) -> Self {
        Self {
            interval,
            client: reqwest::Client::builder()
                .user_agent(concat!("watchtower/", env!("CARGO_PKG_VERSION")))
                .build()
                .expect("client"),
        }
    }
}

impl Source for DexScreener {
    fn name(&self) -> &'static str {
        "dexscreener"
    }

    async fn run(&self, tx: mpsc::Sender<MarketEvent>, cancel: CancellationToken) {
        let mut attempt = 0u32;
        loop {
            match self.poll(&tx).await {
                Ok(()) => attempt = 0,
                Err(e) => {
                    attempt += 1;
                    tracing::warn!(source = self.name(), %e, attempt, "poll failed");
                    tokio::select! {
                        _ = tokio::time::sleep(backoff(attempt)) => {}
                        _ = cancel.cancelled() => return,
                    }
                    continue;
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(self.interval) => {}
                _ = cancel.cancelled() => return,
            }
        }
    }
}

impl DexScreener {
    async fn poll(&self, tx: &mpsc::Sender<MarketEvent>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let resp = self.client.get(API).send().await?.error_for_status()?;
        let body: Resp = resp.json().await?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        let mut sent = 0usize;
        for p in body.pairs {
            let Some(liq) = p.liquidity.and_then(|l| l.usd) else { continue };
            if p.chain_id != "solana" {
                continue;
            }
            let ev = MarketEvent::Liquidity {
                coin: Coin { chain: p.chain_id, address: p.base_token.address, symbol: p.base_token.symbol },
                usd: Decimal::try_from(liq).unwrap_or_default(),
                ts: now,
            };
            if tx.try_send(ev).is_err() {
                break; // channel full: next poll supersedes
            }
            sent += 1;
        }
        tracing::debug!(source = self.name(), sent, "poll done");
        Ok(())
    }
}
