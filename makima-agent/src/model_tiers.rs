//! The user's tier overrides, saved in the store across runs.

use makima_providers::{ModelTiers, TierOverrides};
use makima_storage::StateDir;
use makima_storage::store::settings;
use tracing::warn;

// Stored format: { "tier": {"provider": .., "id": ..}, ... } keyed by tier,
// matching the in-memory map. Tier-keyed storage preserves a model assigned to
// multiple tiers; a model-keyed map would collapse them to a single entry.

/// The assignments saved for {dir}, where every later change is saved.
pub fn load(dir: &StateDir) -> ModelTiers {
    let saved = dir.clone();
    ModelTiers::new(read_overrides(dir), move |overrides| {
        write_overrides(&saved, overrides)
    })
}

fn read_overrides(dir: &StateDir) -> TierOverrides {
    dir.store()
        .and_then(|store| settings::read_json(store.as_ref(), settings::MODEL_TIERS))
        .unwrap_or_else(|error| {
            warn!(%error, "failed to read tier overrides, ignoring them");
            None
        })
        .unwrap_or_default()
}

fn write_overrides(dir: &StateDir, overrides: &TierOverrides) {
    let written = dir
        .store()
        .and_then(|store| settings::write_json(store.as_ref(), settings::MODEL_TIERS, overrides));
    if let Err(error) = written {
        warn!(%error, "failed to persist tier overrides");
    }
}

#[cfg(test)]
mod tests {
    use makima_providers::{ModelId, ModelTier};
    use tempfile::TempDir;

    use super::*;

    const PROVIDER: &str = "p";

    fn model(id: &str) -> ModelId {
        ModelId::new(PROVIDER, id)
    }

    fn state(tmp: &TempDir) -> StateDir {
        StateDir::from_path(tmp.path().to_path_buf())
    }

    #[test]
    fn missing_overrides_read_empty() {
        let tmp = TempDir::new().unwrap();
        assert!(read_overrides(&state(&tmp)).is_empty());
    }

    #[test]
    fn assignments_persist_across_loads() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);
        let tiers = load(&dir);
        tiers.assign(model("a"), ModelTier::Strong);
        tiers.assign(model("b"), ModelTier::Weak);
        tiers.unassign(&model("b"), ModelTier::Weak);

        let reloaded = load(&dir);
        assert_eq!(reloaded.tier_override(ModelTier::Strong), Some(model("a")));
        assert_eq!(reloaded.tier_override(ModelTier::Weak), None);
    }

    #[test]
    fn write_then_read_preserves_multi_tier_assignment() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);

        let mut overrides = TierOverrides::new();
        overrides.insert(ModelTier::Strong, model("qwen3"));
        overrides.insert(ModelTier::Medium, model("qwen3"));
        overrides.insert(ModelTier::Weak, model("qwen3:8b"));
        write_overrides(&dir, &overrides);

        assert_eq!(read_overrides(&dir), overrides);
    }
}
