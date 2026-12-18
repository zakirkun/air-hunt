//! Ingest sources: every source normalizes into `MarketEvent` and pushes
//! into one bounded channel. Sources own their reconnect loop; the engine
//! never knows where data came from.

pub mod airdrop;
pub mod binance;
pub mod binance_trades;
pub mod dexscreener;

use crate::model::MarketEvent;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// A market data source.
///
/// `run` is the whole lifecycle: connect, subscribe, forward until cancelled,
/// then reconnect with backoff. Implementations must be cancel-safe: returning
/// on `cancel.cancelled()` without leaking tasks.
pub trait Source: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    fn run(
        &self,
        tx: mpsc::Sender<MarketEvent>,
        cancel: CancellationToken,
    ) -> impl std::future::Future<Output = ()> + Send;
}

/// Spawn a concrete source on the runtime.
///
/// `Source` uses `impl Future` (not a boxed one) so it stays ergonomic, which
/// makes it not dyn-compatible - hence this generic helper instead of
/// `Box<dyn Source>`.
pub fn spawn<S: Source>(src: S, tx: mpsc::Sender<MarketEvent>, cancel: CancellationToken) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move { src.run(tx, cancel).await })
}

/// Exponential backoff between reconnect attempts.
pub fn backoff(attempt: u32) -> std::time::Duration {
    let millis = (500u64.saturating_mul(1 << attempt.min(6))).min(30_000);
    std::time::Duration::from_millis(millis)
}

/// Reconnect loop shared by every WebSocket source.
///
/// `session` does one connection's lifetime: it returns `Ok(())` when
/// cancelled and `Err` when the connection failed, after which this loop
/// backs off and reconnects.
pub async fn ws_supervisor<F, Fut>(name: &'static str, cancel: CancellationToken, mut session: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>>,
{
    let mut attempt = 0u32;
    loop {
        if cancel.is_cancelled() {
            return;
        }
        match session().await {
            Ok(()) => return, // cancelled cleanly
            Err(e) => {
                attempt += 1;
                tracing::warn!(source = name, %e, attempt, "stream error, reconnecting");
                tokio::select! {
                    _ = tokio::time::sleep(backoff(attempt)) => {}
                    _ = cancel.cancelled() => return,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_caps_at_30s() {
        assert_eq!(backoff(0).as_millis(), 500);
        assert_eq!(backoff(3).as_millis(), 4_000);
        assert_eq!(backoff(20).as_millis(), 30_000);
    }
}
