//! PostgreSQL persistence (sqlx).
//!
//! The `alerts` table's unique index on (dedupe_key, channel) is the dedupe
//! mechanism: `claim_alert` is an `INSERT ... ON CONFLICT DO NOTHING
//! RETURNING id` and yields a row id only when the alert is new. No
//! app-level dedupe set to keep in sync.

use crate::model::{Event, MarketEvent};
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::{PgPool, Row};
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("db: {0}")]
    Db(#[from] sqlx::Error),
    #[error("migration: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
}

#[derive(Debug, Clone)]
pub struct Store {
    pool: PgPool,
}

impl Store {
    /// Connect to PostgreSQL and run migrations.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .acquire_timeout(Duration::from_secs(5))
            .connect(url)
            .await?;
        sqlx::migrate!("./migrations").run(&pool).await?;
        Ok(Self { pool })
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Persist one normalized market event.
    pub async fn record_market_event(&self, ev: &MarketEvent) -> Result<(), StoreError> {
        let (kind, payload) = match ev {
            MarketEvent::Candle { candle, .. } => (
                "candle",
                serde_json::json!({
                    "open": candle.open, "high": candle.high, "low": candle.low,
                    "close": candle.close, "volume": candle.volume
                })
                .to_string(),
            ),
            MarketEvent::Liquidity { usd, .. } => ("liquidity", serde_json::json!({ "usd": usd }).to_string()),
            MarketEvent::Trade { side, price, qty, .. } => (
                "trade",
                serde_json::json!({ "side": format!("{side:?}"), "price": price, "qty": qty }).to_string(),
            ),
            MarketEvent::Airdrop { amount, usd, source, .. } => (
                "airdrop",
                serde_json::json!({ "amount": amount, "usd": usd, "source": source }).to_string(),
            ),
        };
        sqlx::query(
            "INSERT INTO market_events (ts, chain, address, symbol, kind, payload) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(ev.ts())
        .bind(&ev.coin().chain)
        .bind(&ev.coin().address)
        .bind(&ev.coin().symbol)
        .bind(kind)
        .bind(payload)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Claim an alert for one channel. `Some(id)` = new, deliver it.
    /// `None` = duplicate inside the dedupe window, skip.
    pub async fn claim_alert(
        &self,
        ts: i64,
        dedupe_key: &str,
        channel: &str,
        payload: &str,
    ) -> Result<Option<i64>, StoreError> {
        let row: Option<PgRow> = sqlx::query(
            "INSERT INTO alerts (ts, dedupe_key, channel, payload) VALUES ($1, $2, $3, $4) \
             ON CONFLICT (dedupe_key, channel) DO NOTHING RETURNING id",
        )
        .bind(ts)
        .bind(dedupe_key)
        .bind(channel)
        .bind(payload)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| r.get::<i64, _>("id")))
    }

    pub async fn mark_sent(&self, id: i64) -> Result<(), StoreError> {
        self.update(id, "sent", None).await
    }

    /// Retryable failure: row stays claimable for a later retry pass.
    pub async fn mark_failed(&self, id: i64, err: &str) -> Result<(), StoreError> {
        self.update(id, "failed", Some(err)).await
    }

    /// Fatal failure: give up on this alert.
    pub async fn mark_dead(&self, id: i64, err: &str) -> Result<(), StoreError> {
        self.update(id, "dead", Some(err)).await
    }

    async fn update(&self, id: i64, status: &str, err: Option<&str>) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE alerts SET status = $2, attempts = attempts + 1, last_error = $3 WHERE id = $1",
        )
        .bind(id)
        .bind(status)
        .bind(err)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Count rows in a table - test/admin helper.
    pub async fn count(&self, table: &str) -> Result<i64, StoreError> {
        // Only known tables; the name is interpolated, so keep it strict.
        if !matches!(table, "market_events" | "alerts") {
            return Err(StoreError::Db(sqlx::Error::Configuration(
                format!("unknown table: {table}").into(),
            )));
        }
        let row = sqlx::query(&format!("SELECT COUNT(*) AS n FROM {table}"))
            .fetch_one(&self.pool)
            .await?;
        Ok(row.get::<i64, _>("n"))
    }

    pub async fn alert_status(&self, id: i64) -> Result<Option<String>, StoreError> {
        let row = sqlx::query("SELECT status FROM alerts WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| r.get::<String, _>("status")))
    }
}

/// Dedupe key: one alert per (kind, coin, cooldown bucket).
pub fn dedupe_key(ev: &Event, cooldown_secs: i64) -> String {
    let bucket = ev.ts / cooldown_secs.max(1);
    format!(
        "{}:{}:{}:{}",
        ev.kind.as_str(),
        ev.coin.chain,
        ev.coin.symbol,
        bucket
    )
}

/// Test support: a Store on a throwaway database.
///
/// Requires `TEST_DATABASE_URL` (e.g. the docker Postgres in
/// docs/operations.md). Creates `wt_test_<unique>` on the server, runs
/// migrations there, and leaves it behind - the test container is ephemeral.
/// Returns `None` (tests skip) when the variable is not set.
#[cfg(test)]
pub async fn test_store() -> Option<Store> {
    use sqlx::postgres::PgConnectOptions;
    use std::str::FromStr;

    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let name = {
        use std::sync::atomic::{AtomicU64, Ordering};
        static N: AtomicU64 = AtomicU64::new(0);
        format!(
            "wt_test_{}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0),
            N.fetch_add(1, Ordering::Relaxed)
        )
    };
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .ok()?;
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&admin)
        .await
        .ok()?;
    let opts = PgConnectOptions::from_str(&url).ok()?.database(&name);
    let pool = PgPoolOptions::new().max_connections(2).connect_with(opts).await.ok()?;
    sqlx::migrate!("./migrations").run(&pool).await.ok()?;
    Some(Store { pool })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Coin, EventKind, Severity};

    fn ev() -> Event {
        Event {
            coin: Coin { chain: "solana".into(), address: "a".into(), symbol: "A".into() },
            kind: EventKind::VolumeSpike,
            severity: Severity::Warn,
            summary: "A volume spike".into(),
            score: 70,
            ts: 1_700_000_000,
        }
    }

    #[tokio::test]
    async fn claim_dedupes_per_channel() {
        let Some(s) = test_store().await else { return };
        let key = dedupe_key(&ev(), 3600);
        let first = s.claim_alert(0, &key, "discord", "p").await.unwrap();
        let second = s.claim_alert(0, &key, "discord", "p").await.unwrap();
        let other_channel = s.claim_alert(0, &key, "telegram", "p").await.unwrap();
        assert!(first.is_some());
        assert!(second.is_none(), "same key+channel must dedupe");
        assert!(other_channel.is_some(), "different channel must not");
    }

    #[tokio::test]
    async fn status_transitions() {
        let Some(s) = test_store().await else { return };
        let id = s.claim_alert(0, "k", "c", "p").await.unwrap().unwrap();
        s.mark_failed(id, "429").await.unwrap();
        assert_eq!(s.alert_status(id).await.unwrap().as_deref(), Some("failed"));
        s.mark_sent(id).await.unwrap();
        assert_eq!(s.alert_status(id).await.unwrap().as_deref(), Some("sent"));
    }

    #[tokio::test]
    async fn records_market_events() {
        let Some(s) = test_store().await else { return };
        let ev = MarketEvent::Liquidity {
            coin: Coin { chain: "solana".into(), address: "a".into(), symbol: "A".into() },
            usd: rust_decimal::Decimal::from(1000),
            ts: 5,
        };
        s.record_market_event(&ev).await.unwrap();
        assert_eq!(s.count("market_events").await.unwrap(), 1);
    }

    #[test]
    fn dedupe_key_buckets_by_cooldown() {
        let a = ev();
        let mut b = ev();
        b.ts += 3600;
        assert_eq!(dedupe_key(&a, 3600), dedupe_key(&ev(), 3600));
        assert_ne!(dedupe_key(&a, 3600), dedupe_key(&b, 3600));
    }
}
