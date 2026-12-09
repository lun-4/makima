//! How long a run waits on a provider, and how patient it is with one that
//! keeps failing.

use std::time::Duration;

pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;
pub const DEFAULT_LOW_SPEED_TIMEOUT_SECS: u64 = 120;
pub const DEFAULT_STREAM_TIMEOUT_SECS: u64 = 300;
pub const DEFAULT_RETRY_BASE_MS: u64 = 2_000;
/// Server errors are retried for as long as they last, so this cap sets the
/// pace of a long outage: a minute between tries is around 180 requests over
/// three hours, where the old eight seconds would have sent around 1350.
pub const DEFAULT_RETRY_MAX_MS: u64 = 60_000;
pub const DEFAULT_MAX_TIMEOUT_RETRIES: u32 = 10;
/// Spent only on rate limits the server sent no `Retry-After` for, which is how
/// a spend cap reads, and that one does not clear for the rest of the billing
/// period.
pub const DEFAULT_MAX_RETRIES: u32 = 5;

/// How patient a run is with a provider that keeps failing. Read from user
/// config, because a rate limited cloud endpoint and a local llama.cpp want
/// very different numbers.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub base_delay: Duration,
    pub max_delay: Duration,
    /// Budget for rate limits the server gave no `Retry-After` for, and,
    /// counted separately, for connections that were never established. `0`
    /// never retries either.
    pub max_retries: u32,
    pub max_timeout_retries: u32,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            base_delay: Duration::from_millis(DEFAULT_RETRY_BASE_MS),
            max_delay: Duration::from_millis(DEFAULT_RETRY_MAX_MS),
            max_retries: DEFAULT_MAX_RETRIES,
            max_timeout_retries: DEFAULT_MAX_TIMEOUT_RETRIES,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Timeouts {
    pub connect: Duration,
    pub low_speed: Duration,
    pub stream: Duration,
    pub retry: RetryPolicy,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
            low_speed: Duration::from_secs(DEFAULT_LOW_SPEED_TIMEOUT_SECS),
            stream: Duration::from_secs(DEFAULT_STREAM_TIMEOUT_SECS),
            retry: RetryPolicy::default(),
        }
    }
}
