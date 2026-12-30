//! Canonical domain contracts shared by storage, providers, and agent consumers.

use std::sync::{Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use serde::{Deserialize, Serialize};

pub mod calls;
pub mod conversation;
pub mod id;
pub mod intern;
pub mod makima_thinking;
pub mod model_id;
pub mod model_policy;
pub mod post;
pub mod provider_tuning;
pub mod selection;
pub mod shell;
pub mod title;

pub use model_policy::{ModelPatternError, ModelPolicy};
pub use post::{POST_LEVELS, Post, PostLevel};
pub use provider_tuning::{
    DEFAULT_CONNECT_TIMEOUT_SECS, DEFAULT_LOW_SPEED_TIMEOUT_SECS, DEFAULT_MAX_RETRIES,
    DEFAULT_MAX_TIMEOUT_RETRIES, DEFAULT_RETRY_BASE_MS, DEFAULT_RETRY_MAX_MS,
    DEFAULT_STREAM_TIMEOUT_SECS, RetryPolicy, Timeouts,
};

pub use model_id::{ModelId, ModelIdError, ModelIdPatch};
pub use selection::{
    FAST_VALUES, MODEL_FAST_KEY, MODEL_THINKING_KEY, ModelOption, ModelSelection,
    ModelSelectionError, ModelSelectionPatch, ModelSettings, ModelSettingsPatch, parse_fast,
    parse_thinking,
};

pub use makima_thinking::{
    Effort, FALLBACK_MAX_THINKING_BUDGET, MIN_THINKING_BUDGET, StoredThinking, THINKING_METADATA,
    THINKING_OPTIONS, ThinkingConfig, ThinkingLevels, ThinkingMetadata, ThinkingParseError,
    ThinkingRow,
};

pub trait LockExt<T: ?Sized> {
    fn lock_unpoisoned(&self) -> MutexGuard<'_, T>;
}

impl<T: ?Sized> LockExt<T> for Mutex<T> {
    fn lock_unpoisoned(&self) -> MutexGuard<'_, T> {
        self.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub trait RwLockExt<T: ?Sized> {
    fn read_unpoisoned(&self) -> RwLockReadGuard<'_, T>;
    fn write_unpoisoned(&self) -> RwLockWriteGuard<'_, T>;
}

impl<T: ?Sized> RwLockExt<T> for RwLock<T> {
    fn read_unpoisoned(&self) -> RwLockReadGuard<'_, T> {
        self.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write_unpoisoned(&self) -> RwLockWriteGuard<'_, T> {
        self.write().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Token counts and what they billed, as sessions persist them: per turn
/// record and per model.
#[derive(Debug, Default, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct StoredTokenUsage {
    #[serde(default)]
    pub input: u32,
    #[serde(default)]
    pub output: u32,
    #[serde(default)]
    pub cache_creation: u32,
    #[serde(default)]
    pub cache_read: u32,
    /// What the turns billed, in USD. Prices move (some providers by the hour),
    /// so re-pricing these counters later would be fiction. `None` on unpriced
    /// models, and on entries written before we recorded it until the next load
    /// settles an estimate into them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
}

impl StoredTokenUsage {
    pub fn total_input(&self) -> u32 {
        self.input
            .saturating_add(self.cache_read)
            .saturating_add(self.cache_creation)
    }

    pub fn total(&self) -> u32 {
        self.total_input().saturating_add(self.output)
    }
}

impl std::ops::AddAssign for StoredTokenUsage {
    fn add_assign(&mut self, rhs: Self) {
        self.input = self.input.saturating_add(rhs.input);
        self.output = self.output.saturating_add(rhs.output);
        self.cache_creation = self.cache_creation.saturating_add(rhs.cache_creation);
        self.cache_read = self.cache_read.saturating_add(rhs.cache_read);
        add_cost(&mut self.cost, rhs.cost);
    }
}

/// Token counts summed over many sessions, where the `u32` counters of
/// [`StoredTokenUsage`] would saturate.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TokenTotals {
    pub input: u64,
    pub output: u64,
    pub cache_creation: u64,
    pub cache_read: u64,
}

impl TokenTotals {
    pub fn total(&self) -> u64 {
        self.input + self.output + self.cache_creation + self.cache_read
    }

    /// Applies {f} to each counter of `self` and {other}.
    pub fn zip_with(self, other: Self, f: impl Fn(u64, u64) -> u64) -> Self {
        Self {
            input: f(self.input, other.input),
            output: f(self.output, other.output),
            cache_creation: f(self.cache_creation, other.cache_creation),
            cache_read: f(self.cache_read, other.cache_read),
        }
    }
}

impl From<StoredTokenUsage> for TokenTotals {
    fn from(usage: StoredTokenUsage) -> Self {
        Self {
            input: usage.input.into(),
            output: usage.output.into(),
            cache_creation: usage.cache_creation.into(),
            cache_read: usage.cache_read.into(),
        }
    }
}

impl std::ops::AddAssign for TokenTotals {
    fn add_assign(&mut self, rhs: Self) {
        *self = self.zip_with(rhs, |total, addend| total + addend);
    }
}

/// The one way costs are summed, so every running total agrees: `None` until
/// the first priced turn shows up, and from there it only grows.
pub fn add_cost(total: &mut Option<f64>, addend: Option<f64>) {
    if let Some(addend) = addend {
        *total = Some(total.unwrap_or_default() + addend);
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::add_cost;

    const FIRST_COST: f64 = 0.25;
    const SECOND_COST: f64 = 0.5;

    /// A turn that reports no price must not erase what was already billed.
    #[test_case(None, None, None ; "unpriced_stays_unpriced")]
    #[test_case(None, Some(FIRST_COST), Some(FIRST_COST) ; "first_price_starts_the_total")]
    #[test_case(Some(FIRST_COST), Some(SECOND_COST), Some(FIRST_COST + SECOND_COST) ; "priced_turns_accumulate")]
    #[test_case(Some(FIRST_COST), None, Some(FIRST_COST) ; "unpriced_turn_keeps_the_total")]
    fn add_cost_only_grows_a_total(
        mut total: Option<f64>,
        addend: Option<f64>,
        expected: Option<f64>,
    ) {
        add_cost(&mut total, addend);
        assert_eq!(total, expected);
    }
}
