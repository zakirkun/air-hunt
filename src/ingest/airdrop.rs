//! Airdrop watcher: polls a Solana wallet for new SPL token accounts.
//!
//! `getTokenAccountsByOwner` (jsonParsed) lists every token account of the
//! wallet with mint, amount and decimals. Each poll diffs against the
//! previous snapshot; a mint that is new, or whose amount grew, becomes an
//! `Airdrop` event. Value in USD is best-effort via Jupiter price (keyless
//! free tier) and simply omitted when pricing fails.
//!
//! Endpoint: `POST {rpc}` JSON-RPC - use a Helius/Ankr/... key URL; the
//! public `api.mainnet-beta.solana.com` works for testing but is rate-limited.

use crate::ingest::Source;
use crate::model::{Coin, MarketEvent};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const JUP_PRICE: &str = "https://api.jup.ag/price/v3?ids=";

#[derive(Debug, Deserialize)]
struct RpcResp {
    result: Option<TokenAccounts>,
}

#[derive(Debug, Deserialize)]
struct TokenAccounts {
    value: Vec<AccountEntry>,
}

#[derive(Debug, Deserialize)]
struct AccountEntry {
    account: AccountData,
}

#[derive(Debug, Deserialize)]
struct AccountData {
    data: ParsedData,
}

#[derive(Debug, Deserialize)]
struct ParsedData {
    parsed: ParsedInfo,
}

#[derive(Debug, Deserialize)]
struct ParsedInfo {
    info: InfoFields,
}

#[derive(Debug, Deserialize)]
struct InfoFields {
    mint: String,
    #[serde(rename = "tokenAmount")]
    token_amount: Amount,
}

#[derive(Debug, Deserialize)]
struct Amount {
    amount: String,
    decimals: u8,
}

/// Watches one wallet for incoming tokens.
#[derive(Debug)]
pub struct AirdropWatcher {
    rpc_url: String,
    wallet: String,
    interval: Duration,
    client: reqwest::Client,
}

impl AirdropWatcher {
    pub fn new(rpc_url: impl Into<String>, wallet: impl Into<String>, interval: Duration) -> Self {
        Self {
            rpc_url: rpc_url.into(),
            wallet: wallet.into(),
            interval,
            client: reqwest::Client::new(),
        }
    }

    /// Token balances by mint: (raw amount, decimals).
    async fn snapshot(&self) -> Result<HashMap<String, (u128, u8)>, Box<dyn std::error::Error + Send + Sync>> {
        let body = json!({
            "jsonrpc": "2.0", "id": 1, "method": "getTokenAccountsByOwner",
            "params": [self.wallet, { "programId": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA" },
                       { "encoding": "jsonParsed" }]
        });
        let resp: RpcResp = self
            .client
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let mut out = HashMap::new();
        for a in resp.result.unwrap_or(TokenAccounts { value: vec![] }).value {
            let info = a.account.data.parsed.info;
            let raw: u128 = info.token_amount.amount.parse().unwrap_or(0);
            out.insert(info.mint, (raw, info.token_amount.decimals));
        }
        Ok(out)
    }

    /// Best-effort USD price for one mint via Jupiter. `None` on any failure.
    async fn price_usd(&self, mint: &str) -> Option<Decimal> {
        let body: serde_json::Value =
            self.client.get(format!("{JUP_PRICE}{mint}")).send().await.ok()?.json().await.ok()?;
        let p = body.get(mint)?;
        let price = p.get("usdPrice")?.as_f64()?;
        Decimal::try_from(price).ok()
    }

    async fn poll_once(
        &self,
        prev: &mut HashMap<String, (u128, u8)>,
        tx: &mpsc::Sender<MarketEvent>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let cur = self.snapshot().await?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        for (mint, (raw, decimals)) in &cur {
            let delta = raw.saturating_sub(prev.get(mint).map(|p| p.0).unwrap_or(0));
            if delta == 0 {
                continue;
            }
            let amount = Decimal::from(delta) / Decimal::from(10u64.pow(*decimals as u32));
            let usd = self.price_usd(mint).await.map(|p| p * amount);
            let ev = MarketEvent::Airdrop {
                coin: Coin { chain: "solana".into(), address: mint.clone(), symbol: short_mint(mint) },
                amount,
                usd,
                source: format!("wallet {}", short_mint(&self.wallet)),
                ts: now,
            };
            if tx.try_send(ev).is_err() {
                break;
            }
        }
        *prev = cur;
        Ok(())
    }
}

impl Source for AirdropWatcher {
    fn name(&self) -> &'static str {
        "airdrop-watcher"
    }

    async fn run(&self, tx: mpsc::Sender<MarketEvent>, cancel: CancellationToken) {
        let mut prev = HashMap::new();
        // First snapshot is the baseline - do not alert on everything the
        // wallet already holds.
        match self.snapshot().await {
            Ok(s) => prev = s,
            Err(e) => tracing::warn!(source = self.name(), %e, "baseline snapshot failed"),
        }
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                r = self.poll_once(&mut prev, &tx) => {
                    if let Err(e) = r {
                        tracing::warn!(source = self.name(), %e, "airdrop poll failed");
                    }
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(self.interval) => {}
                _ = cancel.cancelled() => return,
            }
        }
    }
}

/// `AbCd...WxYz` - mints are unreadable in full inside a chat message.
fn short_mint(m: &str) -> String {
    if m.chars().count() <= 8 {
        return m.to_string();
    }
    let head: String = m.chars().take(4).collect();
    let tail: String = m.chars().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect();
    format!("{head}...{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_mint_elides_middle() {
        assert_eq!(short_mint("So11111111111111111111111111111111111111112"), "So11...1112");
        assert_eq!(short_mint("abc"), "abc");
    }

    #[test]
    fn parses_rpc_snapshot_shape() {
        let raw = r#"{"jsonrpc":"2.0","id":1,"result":{"value":[{
            "account":{"data":{"parsed":{"info":{
                "mint":"EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                "tokenAmount":{"amount":"1500000","decimals":6}
            }},"type":"mint"},"executable":false,"lamports":1,"owner":"x"},"pubkey":"p"}]}}"#;
        let resp: RpcResp = serde_json::from_str(raw).unwrap();
        let info = &resp.result.unwrap().value[0].account.data.parsed.info;
        assert_eq!(info.mint, "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v");
        assert_eq!(info.token_amount.amount, "1500000");
        assert_eq!(info.token_amount.decimals, 6);
    }
}
