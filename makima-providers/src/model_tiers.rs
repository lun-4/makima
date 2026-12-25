//! User tier overrides (strong / medium / weak / compaction), one model per
//! tier. The caller loads them and saves every change.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use makima_domain::{ModelId, RwLockExt};

use crate::model::ModelTier;

/// Keyed by tier (not model) so inserting a model automatically evicts the
/// previous holder.
pub type TierOverrides = BTreeMap<ModelTier, ModelId>;

/// What the user changed about one tier.
#[derive(Clone)]
pub struct TierChange {
    tier: ModelTier,
    model: ModelId,
    assigned: bool,
}

impl TierChange {
    pub fn apply(&self, overrides: &mut TierOverrides) {
        if self.assigned {
            overrides.insert(self.tier, self.model.clone());
        } else if overrides.get(&self.tier) == Some(&self.model) {
            overrides.remove(&self.tier);
        }
    }
}

/// Where the assignments are kept, and may be changed by other processes too.
pub trait TierStore: Send + Sync {
    fn save(&self, change: &TierChange);

    /// What is saved once every change so far is. `None` when that cannot be
    /// told. Blocks nobody.
    fn read(&self) -> flume::Receiver<Option<TierOverrides>>;
}

/// The user's tier assignments, shared by every clone. Built once per process
/// and handed to the provider registry; the default value holds no assignment
/// and persists nothing.
#[derive(Clone, Default)]
pub struct ModelTiers(Arc<Shared>);

#[derive(Default)]
struct Shared {
    known: RwLock<Known>,
    store: Option<Box<dyn TierStore>>,
}

#[derive(Default)]
struct Known {
    overrides: TierOverrides,
    changes: u64,
}

impl ModelTiers {
    /// Starts from {overrides} and hands every later change to {store}.
    pub fn new(overrides: TierOverrides, store: impl TierStore + 'static) -> Self {
        Self(Arc::new(Shared {
            known: RwLock::new(Known {
                overrides,
                changes: 0,
            }),
            store: Some(Box::new(store)),
        }))
    }

    /// Takes over what other processes assigned meanwhile, and tells whether
    /// that is news.
    pub async fn refresh(&self) -> bool {
        let Some(store) = &self.0.store else {
            return false;
        };
        loop {
            let changes = self.0.known.read_unpoisoned().changes;
            let Ok(Some(saved)) = store.read().recv_async().await else {
                return false;
            };
            let mut known = self.0.known.write_unpoisoned();
            // The user assigned something here that {saved} may not have.
            if known.changes == changes {
                let is_news = known.overrides != saved;
                known.overrides = saved;
                return is_news;
            }
        }
    }

    /// The model the user assigned to `tier`, whatever its provider.
    pub fn tier_override(&self, tier: ModelTier) -> Option<ModelId> {
        self.0.known.read_unpoisoned().overrides.get(&tier).cloned()
    }

    /// The models that hold a tier, one entry per tier.
    pub fn assigned_models(&self) -> Vec<ModelId> {
        let known = self.0.known.read_unpoisoned();
        known.overrides.values().cloned().collect()
    }

    /// Whether the user assigned a tier to a model of `provider`.
    pub fn uses_provider(&self, provider: &str) -> bool {
        let known = self.0.known.read_unpoisoned();
        let mut assigned = known.overrides.values();
        assigned.any(|model| *model.provider == *provider)
    }

    /// Tiers whose override points at `model`, in descending tier order.
    pub fn override_tiers(&self, model: &ModelId) -> Vec<ModelTier> {
        override_tiers_in(&self.0.known.read_unpoisoned().overrides, model)
    }

    /// A model may hold several tiers; the strongest agent tier wins, and
    /// Compaction only when it is the sole assignment. Without an override the
    /// descriptor's tier stands, else Medium.
    pub fn tier_for(&self, model: &ModelId, declared: Option<ModelTier>) -> ModelTier {
        tier_for_in(&self.0.known.read_unpoisoned().overrides, model, declared)
    }

    pub fn assign(&self, model: ModelId, tier: ModelTier) {
        self.update(&TierChange {
            tier,
            model,
            assigned: true,
        });
    }

    pub fn unassign(&self, model: &ModelId, tier: ModelTier) {
        self.update(&TierChange {
            tier,
            model: model.clone(),
            assigned: false,
        });
    }

    /// Saving must never run while holding the lock.
    fn update(&self, change: &TierChange) {
        {
            let mut known = self.0.known.write_unpoisoned();
            change.apply(&mut known.overrides);
            known.changes += 1;
        }
        if let Some(store) = &self.0.store {
            store.save(change);
        }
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
        let change = TierChange {
            tier,
            model: model(id),
            assigned: false,
        };
        change.apply(&mut overrides);
        assert_eq!(overrides.is_empty(), removed);
    }
}
