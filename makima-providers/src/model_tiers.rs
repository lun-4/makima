//! User tier overrides (strong / medium / weak / compaction), one model per
//! tier. The caller loads them and saves every change.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use makima_domain::RwLockExt;

use crate::model::ModelTier;

/// Keyed by tier (not spec) so inserting a model automatically evicts the
/// previous holder.
pub type TierOverrides = BTreeMap<ModelTier, String>;

type Persist = Box<dyn Fn(&TierOverrides) + Send + Sync>;

/// The user's tier assignments, shared by every clone. Built once per process
/// and handed to the provider registry; the default value holds no assignment
/// and persists nothing.
#[derive(Clone, Default)]
pub struct ModelTiers(Arc<Shared>);

#[derive(Default)]
struct Shared {
    overrides: RwLock<TierOverrides>,
    persist: Option<Persist>,
}

impl ModelTiers {
    /// Starts from {overrides} and hands every later change to {persist}.
    pub fn new(
        overrides: TierOverrides,
        persist: impl Fn(&TierOverrides) + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(Shared {
            overrides: RwLock::new(overrides),
            persist: Some(Box::new(persist)),
        }))
    }

    /// The spec the user assigned to `tier`, whatever its provider.
    pub fn tier_override(&self, tier: ModelTier) -> Option<String> {
        self.0.overrides.read_unpoisoned().get(&tier).cloned()
    }

    /// Tiers whose override points at `spec`, in descending tier order.
    pub fn override_tiers(&self, spec: &str) -> Vec<ModelTier> {
        override_tiers_in(&self.0.overrides.read_unpoisoned(), spec)
    }

    /// A spec may hold several tiers; the strongest agent tier wins, and
    /// Compaction only when it is the sole assignment. Without an override the
    /// descriptor's tier stands, else Medium.
    pub fn tier_for(&self, spec: &str, declared: Option<ModelTier>) -> ModelTier {
        tier_for_in(&self.0.overrides.read_unpoisoned(), spec, declared)
    }

    pub fn assign(&self, spec: String, tier: ModelTier) {
        self.update(|overrides| {
            overrides.insert(tier, spec);
        });
    }

    pub fn unassign(&self, spec: &str, tier: ModelTier) {
        self.update(|overrides| unset(overrides, spec, tier));
    }

    /// Persisting must never run while holding the lock.
    fn update(&self, update: impl FnOnce(&mut TierOverrides)) {
        let snapshot = {
            let mut overrides = self.0.overrides.write_unpoisoned();
            update(&mut overrides);
            overrides.clone()
        };
        if let Some(persist) = &self.0.persist {
            persist(&snapshot);
        }
    }
}

fn unset(overrides: &mut TierOverrides, spec: &str, tier: ModelTier) {
    if overrides.get(&tier).map(String::as_str) == Some(spec) {
        overrides.remove(&tier);
    }
}

fn override_tiers_in(overrides: &TierOverrides, spec: &str) -> Vec<ModelTier> {
    overrides
        .iter()
        .rev()
        .filter(|(_, s)| s.as_str() == spec)
        .map(|(&t, _)| t)
        .collect()
}

fn tier_for_in(overrides: &TierOverrides, spec: &str, declared: Option<ModelTier>) -> ModelTier {
    let mut tiers = override_tiers_in(overrides, spec).into_iter();
    match tiers.next() {
        Some(ModelTier::Compaction) => tiers.next().unwrap_or(ModelTier::Compaction),
        Some(tier) => tier,
        None => declared.unwrap_or(ModelTier::Medium),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    fn overrides_of(pairs: &[(ModelTier, &str)]) -> TierOverrides {
        pairs.iter().map(|(t, s)| (*t, s.to_string())).collect()
    }

    #[test_case("p/pinned", Some(ModelTier::Strong), ModelTier::Weak ; "override_beats_declared")]
    #[test_case("p/other", Some(ModelTier::Strong), ModelTier::Strong ; "declared_without_override")]
    #[test_case("p/other", None, ModelTier::Medium ; "medium_without_either")]
    #[test_case("p/multi", None, ModelTier::Strong ; "strongest_of_several")]
    #[test_case("p/compact", Some(ModelTier::Strong), ModelTier::Compaction ; "compaction_when_sole_override")]
    fn tier_for_resolution(spec: &str, declared: Option<ModelTier>, expected: ModelTier) {
        let overrides = overrides_of(&[
            (ModelTier::Weak, "p/pinned"),
            (ModelTier::Medium, "p/multi"),
            (ModelTier::Strong, "p/multi"),
            (ModelTier::Compaction, "p/compact"),
        ]);
        assert_eq!(tier_for_in(&overrides, spec, declared), expected);
    }

    #[test_case("p/a", ModelTier::Strong, true ; "matching_override_removed")]
    #[test_case("p/b", ModelTier::Strong, false ; "mismatched_spec_kept")]
    #[test_case("p/a", ModelTier::Weak, false ; "mismatched_tier_kept")]
    fn unset_removes_only_a_matching_override(spec: &str, tier: ModelTier, removed: bool) {
        let mut overrides = overrides_of(&[(ModelTier::Strong, "p/a")]);
        unset(&mut overrides, spec, tier);
        assert_eq!(overrides.is_empty(), removed);
    }
}
