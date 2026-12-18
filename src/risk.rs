//! Safety gates for Solana tokens.
//!
//! Data: Jupiter tokens v2 (`GET https://api.jup.ag/tokens/v2/search?query={mint}`)
//! - keyless, returns an `audit` block with mint/freeze authority state and
//! top-holder share. Every gate is binary and any failure blocks alerting:
//! a watchtower that screams about rugs is worse than no watchtower.
//!
//! Honeypot sell-simulation (Jupiter quote round-trip) is a later gate - it
//! needs a quote pair and adds latency per token.

use serde::Deserialize;

const API: &str = "https://api.jup.ag/tokens/v2/search?query=";

/// Token safety facts, normalized from the provider response.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TokenAudit {
    #[serde(rename = "mintAuthorityDisabled", default)]
    pub mint_authority_disabled: bool,
    #[serde(rename = "freezeAuthorityDisabled", default)]
    pub freeze_authority_disabled: bool,
    #[serde(rename = "topHoldersPercentage", default)]
    pub top_holders_pct: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TokenInfo {
    pub id: String,
    pub symbol: String,
    #[serde(default)]
    pub liquidity: f64,
    #[serde(rename = "isVerified", default)]
    pub is_verified: bool,
    #[serde(default)]
    pub audit: Option<TokenAudit>,
}

/// Why a token is blocked (or allowed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Gate {
    MintAuthorityActive,
    FreezeAuthorityActive,
    TopHoldersConcentrated,
    LowLiquidity,
    Unverified,
    NoAuditData,
}

impl Gate {
    pub fn reason(&self) -> &'static str {
        match self {
            Gate::MintAuthorityActive => "mint authority active - supply can be inflated",
            Gate::FreezeAuthorityActive => "freeze authority active - honeypot lever",
            Gate::TopHoldersConcentrated => "top holders own too much",
            Gate::LowLiquidity => "liquidity below minimum",
            Gate::Unverified => "token not verified by provider",
            Gate::NoAuditData => "no audit data available",
        }
    }
}

/// Verdict for one token.
#[derive(Debug, Clone, PartialEq)]
pub struct SafetyReport {
    pub mint: String,
    pub symbol: String,
    pub score: u8,
    pub failed: Vec<Gate>,
}

impl SafetyReport {
    pub fn safe(&self) -> bool {
        self.failed.is_empty()
    }
}

/// Gate thresholds. Defaults match docs/signals.md.
#[derive(Debug, Clone)]
pub struct RiskConfig {
    pub max_top_holders_pct: f64,
    pub min_liquidity_usd: f64,
    pub require_verified: bool,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self { max_top_holders_pct: 50.0, min_liquidity_usd: 10_000.0, require_verified: true }
    }
}

/// Evaluate gates for one token. Pure - the network fetch is separate.
pub fn evaluate(info: &TokenInfo, cfg: &RiskConfig) -> SafetyReport {
    let mut failed = Vec::new();
    match &info.audit {
        None => failed.push(Gate::NoAuditData),
        Some(a) => {
            if !a.mint_authority_disabled {
                failed.push(Gate::MintAuthorityActive);
            }
            if !a.freeze_authority_disabled {
                failed.push(Gate::FreezeAuthorityActive);
            }
            if a.top_holders_pct * 100.0 > cfg.max_top_holders_pct {
                failed.push(Gate::TopHoldersConcentrated);
            }
        }
    }
    if info.liquidity < cfg.min_liquidity_usd {
        failed.push(Gate::LowLiquidity);
    }
    if cfg.require_verified && !info.is_verified {
        failed.push(Gate::Unverified);
    }
    // Score: 100 when clean, -20 per failed gate (floored at 0).
    let score = 100u8.saturating_sub(20 * failed.len() as u8);
    SafetyReport { mint: info.id.clone(), symbol: info.symbol.clone(), score, failed }
}

/// Fetch token info for one mint. Returns `None` when the provider has no data.
pub async fn fetch_token(
    client: &reqwest::Client,
    mint: &str,
) -> Result<Option<TokenInfo>, reqwest::Error> {
    let resp = client.get(format!("{API}{mint}")).send().await?.error_for_status()?;
    let list: Vec<TokenInfo> = resp.json().await?;
    Ok(list.into_iter().find(|t| t.id == mint))
}

/// Check one mint end-to-end: fetch, evaluate, report.
pub async fn check_mint(
    client: &reqwest::Client,
    mint: &str,
    cfg: &RiskConfig,
) -> Result<Option<SafetyReport>, reqwest::Error> {
    Ok(fetch_token(client, mint).await?.map(|t| evaluate(&t, cfg)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Trimmed real response for wrapped SOL (fields we use only).
    const FIXTURE: &str = r#"[{
        "id": "So11111111111111111111111111111111111111112",
        "symbol": "SOL",
        "liquidity": 658607274.12,
        "isVerified": true,
        "audit": {
            "mintAuthorityDisabled": true,
            "freezeAuthorityDisabled": true,
            "topHoldersPercentage": 0.576
        }
    }]"#;

    fn sol() -> TokenInfo {
        serde_json::from_str::<Vec<TokenInfo>>(FIXTURE).unwrap().remove(0)
    }

    /// A healthy token: authorities revoked, 30% top holders, deep liquidity.
    fn healthy() -> TokenInfo {
        TokenInfo {
            id: "mint".into(),
            symbol: "GOOD".into(),
            liquidity: 100_000.0,
            is_verified: true,
            audit: Some(TokenAudit {
                mint_authority_disabled: true,
                freeze_authority_disabled: true,
                top_holders_pct: 0.30,
            }),
        }
    }

    #[test]
    fn parses_real_jupiter_response() {
        let t = sol();
        assert_eq!(t.id, "So11111111111111111111111111111111111111112");
        let a = t.audit.unwrap();
        assert!(a.mint_authority_disabled && a.freeze_authority_disabled);
        assert!((a.top_holders_pct - 0.576).abs() < 1e-9);
    }

    #[test]
    fn real_sol_flagged_for_concentration_under_default() {
        // Documents reality: 57.6% top holders fails the default 50% gate.
        let r = evaluate(&sol(), &RiskConfig::default());
        assert!(r.failed.contains(&Gate::TopHoldersConcentrated));
    }

    #[test]
    fn healthy_token_passes() {
        let r = evaluate(&healthy(), &RiskConfig::default());
        assert!(r.safe(), "{:?}", r.failed);
        assert_eq!(r.score, 100);
    }

    #[test]
    fn mint_and_freeze_authority_block() {
        let mut t = healthy();
        let a = t.audit.as_mut().unwrap();
        a.mint_authority_disabled = false;
        a.freeze_authority_disabled = false;
        let r = evaluate(&t, &RiskConfig::default());
        assert!(!r.safe());
        assert!(r.failed.contains(&Gate::MintAuthorityActive));
        assert!(r.failed.contains(&Gate::FreezeAuthorityActive));
        assert_eq!(r.score, 60);
    }

    #[test]
    fn concentrated_holders_block() {
        let mut t = healthy();
        t.audit.as_mut().unwrap().top_holders_pct = 0.72; // 72%
        let r = evaluate(&t, &RiskConfig::default());
        assert!(r.failed.contains(&Gate::TopHoldersConcentrated));
    }

    #[test]
    fn thin_liquidity_and_unverified_block() {
        let mut t = healthy();
        t.liquidity = 500.0;
        t.is_verified = false;
        let r = evaluate(&t, &RiskConfig::default());
        assert!(r.failed.contains(&Gate::LowLiquidity));
        assert!(r.failed.contains(&Gate::Unverified));
    }

    #[test]
    fn missing_audit_is_blocked() {
        let mut t = healthy();
        t.audit = None;
        let r = evaluate(&t, &RiskConfig::default());
        assert!(r.failed.contains(&Gate::NoAuditData));
        assert!(!r.safe());
    }
}
