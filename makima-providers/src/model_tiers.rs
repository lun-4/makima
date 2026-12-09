//! User tier overrides (strong / medium / weak / compaction), one model per
//! tier, persisted across runs.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use makima_domain::RwLockExt;
use makima_storage::{StateDir, atomic_write};
use tracing::warn;

use crate::model::ModelTier;

const TIERS_FILE: &str = "model-tiers";

/// Keyed by tier (not spec) so inserting a model automatically evicts the
/// previous holder.
type Overrides = BTreeMap<ModelTier, String>;

/// The user's tier assignments, shared by every clone. Built once per process
/// with [`ModelTiers::load`] and handed to the provider registry; the default
/// value holds no assignment and persists nothing.
#[derive(Clone, Default)]
pub struct ModelTiers(Arc<Shared>);

#[derive(Default)]
struct Shared {
    overrides: RwLock<Overrides>,
    file: Option<PathBuf>,
}

impl ModelTiers {
    /// The assignments saved in {dir}, where every later change is saved.
    pub fn load(dir: &StateDir) -> Self {
        let file = dir.path().join(TIERS_FILE);
        Self(Arc::new(Shared {
            overrides: RwLock::new(read_overrides(&file)),
            file: Some(file),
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

    /// File IO must never run while holding the lock.
    fn update(&self, update: impl FnOnce(&mut Overrides)) {
        let snapshot = {
            let mut overrides = self.0.overrides.write_unpoisoned();
            update(&mut overrides);
            overrides.clone()
        };
        if let Some(file) = &self.0.file {
            write_overrides(file, &snapshot);
        }
    }
}

fn unset(overrides: &mut Overrides, spec: &str, tier: ModelTier) {
    if overrides.get(&tier).map(String::as_str) == Some(spec) {
        overrides.remove(&tier);
    }
}

fn override_tiers_in(overrides: &Overrides, spec: &str) -> Vec<ModelTier> {
    overrides
        .iter()
        .rev()
        .filter(|(_, s)| s.as_str() == spec)
        .map(|(&t, _)| t)
        .collect()
}

fn tier_for_in(overrides: &Overrides, spec: &str, declared: Option<ModelTier>) -> ModelTier {
    let mut tiers = override_tiers_in(overrides, spec).into_iter();
    match tiers.next() {
        Some(ModelTier::Compaction) => tiers.next().unwrap_or(ModelTier::Compaction),
        Some(tier) => tier,
        None => declared.unwrap_or(ModelTier::Medium),
    }
}

// On-disk format: { "tier": "spec", ... } keyed by tier, matching the in-memory
// map. Tier-keyed storage preserves a model assigned to multiple tiers; a
// spec-keyed file would collapse them to a single entry.

fn read_overrides(path: &Path) -> Overrides {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return Overrides::new();
    };
    if raw.trim().is_empty() {
        return Overrides::new();
    }
    match serde_json::from_str(&raw) {
        Ok(map) => map,
        Err(e) => {
            warn!(path = %path.display(), error = %e, "failed to parse tier overrides, ignoring");
            Overrides::new()
        }
    }
}

fn write_overrides(path: &Path, overrides: &Overrides) {
    let json = match serde_json::to_vec_pretty(overrides) {
        Ok(v) => v,
        Err(e) => {
            warn!(error = %e, "failed to serialize tier overrides");
            return;
        }
    };
    if let Err(e) = atomic_write(path, &json) {
        warn!(path = %path.display(), error = %e, "failed to persist tier overrides");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use test_case::test_case;

    fn overrides_of(pairs: &[(ModelTier, &str)]) -> Overrides {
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

    #[test]
    fn persistence_round_trip() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join(TIERS_FILE);

        assert!(read_overrides(&path).is_empty());

        let mut m = Overrides::new();
        m.insert(ModelTier::Strong, "p/qwen3".into());
        m.insert(ModelTier::Medium, "p/qwen3:8b".into());
        write_overrides(&path, &m);

        let loaded = read_overrides(&path);
        assert_eq!(loaded.get(&ModelTier::Strong).unwrap(), "p/qwen3");
        assert_eq!(loaded.get(&ModelTier::Medium).unwrap(), "p/qwen3:8b");
    }

    #[test]
    fn persistence_handles_missing_or_invalid_input() {
        let tmp = TempDir::new().unwrap();
        assert!(read_overrides(&tmp.path().join("does-not-exist")).is_empty());

        for bad in [
            b"".as_slice(),
            b"   \n".as_slice(),
            b"not json at all".as_slice(),
        ] {
            let path = tmp.path().join(TIERS_FILE);
            std::fs::write(&path, bad).unwrap();
            assert!(read_overrides(&path).is_empty());
        }
    }

    #[test_case("p/a", ModelTier::Strong, true ; "matching_override_removed")]
    #[test_case("p/b", ModelTier::Strong, false ; "mismatched_spec_kept")]
    #[test_case("p/a", ModelTier::Weak, false ; "mismatched_tier_kept")]
    fn unset_removes_only_a_matching_override(spec: &str, tier: ModelTier, removed: bool) {
        let mut overrides = overrides_of(&[(ModelTier::Strong, "p/a")]);
        unset(&mut overrides, spec, tier);
        assert_eq!(overrides.is_empty(), removed);
    }

    #[test]
    fn assignments_persist_across_loads() {
        let tmp = TempDir::new().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let tiers = ModelTiers::load(&dir);
        tiers.assign("p/a".into(), ModelTier::Strong);
        tiers.assign("p/b".into(), ModelTier::Weak);
        tiers.unassign("p/b", ModelTier::Weak);

        let reloaded = ModelTiers::load(&dir);
        assert_eq!(
            reloaded.tier_override(ModelTier::Strong).as_deref(),
            Some("p/a")
        );
        assert_eq!(reloaded.tier_override(ModelTier::Weak), None);
    }

    #[test]
    fn write_then_read_preserves_multi_tier_assignment() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join(TIERS_FILE);

        let mut m = Overrides::new();
        m.insert(ModelTier::Strong, "p/qwen3".into());
        m.insert(ModelTier::Medium, "p/qwen3".into());
        m.insert(ModelTier::Weak, "p/qwen3:8b".into());
        write_overrides(&path, &m);

        let loaded = read_overrides(&path);
        assert_eq!(loaded.get(&ModelTier::Strong).unwrap(), "p/qwen3");
        assert_eq!(loaded.get(&ModelTier::Medium).unwrap(), "p/qwen3");
        assert_eq!(loaded.get(&ModelTier::Weak).unwrap(), "p/qwen3:8b");
    }
}
