//! User tier overrides (strong / medium / weak / compaction), one model per
//! tier. The caller loads them and saves every change.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use makima_domain::{ModelId, RwLockExt};

use crate::model::ModelTier;

/// Keyed by tier (not model) so inserting a model automatically evicts the
/// previous holder.
pub type TierOverrides = BTreeMap<ModelTier, ModelId>;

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

    /// The model the user assigned to `tier`, whatever its provider.
    pub fn tier_override(&self, tier: ModelTier) -> Option<ModelId> {
        self.0.overrides.read_unpoisoned().get(&tier).cloned()
    }

    /// The models that hold a tier, one entry per tier.
    pub fn assigned_models(&self) -> Vec<ModelId> {
        let overrides = self.0.overrides.read_unpoisoned();
        overrides.values().cloned().collect()
    }

    /// Whether the user assigned a tier to a model of `provider`.
    pub fn uses_provider(&self, provider: &str) -> bool {
        let overrides = self.0.overrides.read_unpoisoned();
        overrides.values().any(|model| *model.provider == *provider)
    }

    /// Tiers whose override points at `model`, in descending tier order.
    pub fn override_tiers(&self, model: &ModelId) -> Vec<ModelTier> {
        override_tiers_in(&self.0.overrides.read_unpoisoned(), model)
    }

    /// A model may hold several tiers; the strongest agent tier wins, and
    /// Compaction only when it is the sole assignment. Without an override the
    /// descriptor's tier stands, else Medium.
    pub fn tier_for(&self, model: &ModelId, declared: Option<ModelTier>) -> ModelTier {
        tier_for_in(&self.0.overrides.read_unpoisoned(), model, declared)
    }

    pub fn assign(&self, model: ModelId, tier: ModelTier) {
        self.update(|overrides| {
            overrides.insert(tier, model);
        });
    }

    pub fn unassign(&self, model: &ModelId, tier: ModelTier) {
        self.update(|overrides| unset(overrides, model, tier));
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

fn unset(overrides: &mut TierOverrides, model: &ModelId, tier: ModelTier) {
    if overrides.get(&tier) == Some(model) {
        overrides.remove(&tier);
    }
}

fn override_tiers_in(overrides: &TierOverrides, model: &ModelId) -> Vec<ModelTier> {
    overrides
        .iter()
        .rev()
        .filter(|(_, assigned)| *assigned == model)
        .map(|(&t, _)| t)
        .collect()
}

fn tier_for_in(
    overrides: &TierOverrides,
    model: &ModelId,
    declared: Option<ModelTier>,
) -> ModelTier {
    let mut tiers = override_tiers_in(overrides, model).into_iter();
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

    const PROVIDER: &str = "p";

    fn model(id: &str) -> ModelId {
        ModelId::new(PROVIDER, id)
    }

    fn overrides_of(pairs: &[(ModelTier, &str)]) -> TierOverrides {
        pairs.iter().map(|(t, id)| (*t, model(id))).collect()
    }

    #[test_case("pinned", Some(ModelTier::Strong), ModelTier::Weak ; "override_beats_declared")]
    #[test_case("other", Some(ModelTier::Strong), ModelTier::Strong ; "declared_without_override")]
    #[test_case("other", None, ModelTier::Medium ; "medium_without_either")]
    #[test_case("multi", None, ModelTier::Strong ; "strongest_of_several")]
    #[test_case("compact", Some(ModelTier::Strong), ModelTier::Compaction ; "compaction_when_sole_override")]
    fn tier_for_resolution(id: &str, declared: Option<ModelTier>, expected: ModelTier) {
        let overrides = overrides_of(&[
            (ModelTier::Weak, "pinned"),
            (ModelTier::Medium, "multi"),
            (ModelTier::Strong, "multi"),
            (ModelTier::Compaction, "compact"),
        ]);
        assert_eq!(tier_for_in(&overrides, &model(id), declared), expected);
    }

    #[test_case("a", ModelTier::Strong, true ; "matching_override_removed")]
    #[test_case("b", ModelTier::Strong, false ; "mismatched_spec_kept")]
    #[test_case("a", ModelTier::Weak, false ; "mismatched_tier_kept")]
    fn unset_removes_only_a_matching_override(id: &str, tier: ModelTier, removed: bool) {
        let mut overrides = overrides_of(&[(ModelTier::Strong, "a")]);
        unset(&mut overrides, &model(id), tier);
        assert_eq!(overrides.is_empty(), removed);
    }
}
