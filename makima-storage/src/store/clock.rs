use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::session_lock::STALE_AFTER;

pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

pub fn system_clock() -> Clock {
    Arc::new(SystemTime::now)
}

pub fn epoch_ms(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

pub fn from_epoch_ms(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}

/// A lease is fresh while its heartbeat is within `STALE_AFTER` of `now` on
/// either side: a small future skew (coarse clocks, timezone-clobbered mtimes)
/// still counts as fresh, but a far-future beat goes stale like any other so
/// a skewed lease cannot block a session forever.
pub fn is_fresh(at: SystemTime, now: SystemTime) -> bool {
    is_within(at, now, STALE_AFTER)
}

/// Whether `at` is at most `window` away from `now`, on either side.
pub fn is_within(at: SystemTime, now: SystemTime, window: Duration) -> bool {
    let skew = if at > now {
        at.duration_since(now).unwrap_or_default()
    } else {
        now.duration_since(at).unwrap_or_default()
    };
    skew <= window
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case(0, true; "now")]
    #[test_case(4, true; "just_under_stale")]
    #[test_case(6, false; "past_stale")]
    fn is_fresh_threshold(age_secs: u64, fresh: bool) {
        let now = SystemTime::now();
        assert_eq!(is_fresh(now - Duration::from_secs(age_secs), now), fresh);
    }

    #[test_case(4, true; "small_future_skew")]
    #[test_case(6, false; "far_future_skew")]
    fn future_beats_go_stale_past_the_window(ahead_secs: u64, fresh: bool) {
        let now = SystemTime::now();
        assert_eq!(is_fresh(now + Duration::from_secs(ahead_secs), now), fresh);
    }
}
