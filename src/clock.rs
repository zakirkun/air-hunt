//! Time source abstraction so the same signal code runs live and in replay.

use std::time::{SystemTime, UNIX_EPOCH};

/// Where "now" comes from.
///
/// Live: system clock. Replay: the timestamp of the next recorded event.
/// That is the whole difference - the signal engine never calls
/// `SystemTime` directly.
pub trait Clock: Send + Sync {
    fn now_secs(&self) -> i64;
}

/// Wall clock.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_secs(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0)
    }
}

/// Replay clock: driven explicitly by recorded event timestamps.
#[derive(Debug, Default)]
pub struct ReplayClock {
    now: std::sync::atomic::AtomicI64,
}

impl ReplayClock {
    pub fn advance_to(&self, ts: i64) {
        self.now
            .fetch_max(ts, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Clock for ReplayClock {
    fn now_secs(&self) -> i64 {
        self.now.load(std::sync::atomic::Ordering::Relaxed)
    }
}
