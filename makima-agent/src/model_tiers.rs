//! The user's tier overrides, saved in the state dir across runs.

use std::path::Path;

use makima_providers::{ModelTiers, TierOverrides};
use makima_storage::{StateDir, atomic_write};
use tracing::warn;

const TIERS_FILE: &str = "model-tiers";

/// The assignments saved in {dir}, where every later change is saved.
pub fn load(dir: &StateDir) -> ModelTiers {
    let file = dir.path().join(TIERS_FILE);
    ModelTiers::new(read_overrides(&file), move |overrides| {
        write_overrides(&file, overrides)
    })
}

// On-disk format: { "tier": "spec", ... } keyed by tier, matching the in-memory
// map. Tier-keyed storage preserves a model assigned to multiple tiers; a
// spec-keyed file would collapse them to a single entry.

fn read_overrides(path: &Path) -> TierOverrides {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return TierOverrides::new();
    };
    if raw.trim().is_empty() {
        return TierOverrides::new();
    }
    match serde_json::from_str(&raw) {
        Ok(map) => map,
        Err(e) => {
            warn!(path = %path.display(), error = %e, "failed to parse tier overrides, ignoring");
            TierOverrides::new()
        }
    }
}

fn write_overrides(path: &Path, overrides: &TierOverrides) {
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
    use makima_providers::ModelTier;
    use tempfile::TempDir;

    use super::*;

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

    #[test]
    fn assignments_persist_across_loads() {
        let tmp = TempDir::new().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let tiers = load(&dir);
        tiers.assign("p/a".into(), ModelTier::Strong);
        tiers.assign("p/b".into(), ModelTier::Weak);
        tiers.unassign("p/b", ModelTier::Weak);

        let reloaded = load(&dir);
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

        let mut overrides = TierOverrides::new();
        overrides.insert(ModelTier::Strong, "p/qwen3".into());
        overrides.insert(ModelTier::Medium, "p/qwen3".into());
        overrides.insert(ModelTier::Weak, "p/qwen3:8b".into());
        write_overrides(&path, &overrides);

        assert_eq!(read_overrides(&path), overrides);
    }
}
