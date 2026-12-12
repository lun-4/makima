//! The user's tier overrides, saved in the state dir across runs.

use std::collections::BTreeMap;
use std::path::Path;

use makima_providers::{ModelId, ModelTier, ModelTiers, TierOverrides};
use makima_storage::{StateDir, atomic_write};
use serde::Deserialize;
use tracing::warn;

const TIERS_FILE: &str = "model-tiers";

/// The assignments saved in {dir}, where every later change is saved.
pub fn load(dir: &StateDir) -> ModelTiers {
    let file = dir.path().join(TIERS_FILE);
    ModelTiers::new(read_overrides(&file), move |overrides| {
        write_overrides(&file, overrides)
    })
}

// On-disk format: { "tier": {"provider": .., "id": ..}, ... } keyed by tier,
// matching the in-memory map. Tier-keyed storage preserves a model assigned to
// multiple tiers; a model-keyed file would collapse them to a single entry.
// Earlier versions wrote each model as `provider/model-id` text, which still
// reads.

#[derive(Deserialize)]
#[serde(untagged)]
enum StoredTierModel {
    Id(ModelId),
    Legacy(String),
}

fn read_overrides(path: &Path) -> TierOverrides {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return TierOverrides::new();
    };
    if raw.trim().is_empty() {
        return TierOverrides::new();
    }
    match serde_json::from_str::<BTreeMap<ModelTier, StoredTierModel>>(&raw) {
        Ok(map) => map
            .into_iter()
            .filter_map(|(tier, model)| match model {
                StoredTierModel::Id(model) => Some((tier, model)),
                StoredTierModel::Legacy(text) => {
                    ModelId::parse(&text).ok().map(|model| (tier, model))
                }
            })
            .collect(),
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
    use tempfile::TempDir;

    use super::*;

    const PROVIDER: &str = "p";

    fn model(id: &str) -> ModelId {
        ModelId::new(PROVIDER, id)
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

    #[test]
    fn assignments_persist_across_loads() {
        let tmp = TempDir::new().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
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
        let path = tmp.path().join(TIERS_FILE);

        let mut overrides = TierOverrides::new();
        overrides.insert(ModelTier::Strong, model("qwen3"));
        overrides.insert(ModelTier::Medium, model("qwen3"));
        overrides.insert(ModelTier::Weak, model("qwen3:8b"));
        write_overrides(&path, &overrides);

        assert_eq!(read_overrides(&path), overrides);
    }

    /// Overrides the previous version saved as `provider/model-id` text still
    /// load, split on the first slash, and the next save writes them structured.
    #[test]
    fn previous_version_text_overrides_still_load() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join(TIERS_FILE);
        std::fs::write(
            &path,
            r#"{"strong": "openrouter/openai/gpt-oss-120b", "weak": "no-slash"}"#,
        )
        .unwrap();

        let overrides = read_overrides(&path);
        assert_eq!(
            overrides,
            TierOverrides::from([(
                ModelTier::Strong,
                ModelId::new("openrouter", "openai/gpt-oss-120b")
            )])
        );
        write_overrides(&path, &overrides);
        let written: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(written["strong"]["id"], "openai/gpt-oss-120b");
    }
}
