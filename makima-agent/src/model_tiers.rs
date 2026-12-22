//! The user's tier overrides, saved in the store across runs.

use makima_providers::{ModelTiers, TierChange, TierOverrides};
use makima_storage::StateDir;
use makima_storage::ordered_saves::OrderedSaves;
use makima_storage::store::settings;
use tracing::warn;

// Stored format: { "tier": {"provider": .., "id": ..}, ... } keyed by tier,
// matching the in-memory map. Tier-keyed storage preserves a model assigned to
// multiple tiers; a model-keyed map would collapse them to a single entry.

/// The assignments saved for {dir}, where every later change is saved. A
/// change is saved off the caller's thread, which may be the UI loop, in
/// the order the changes were made, and leaves alone what other processes
/// assigned meanwhile.
pub fn load(dir: &StateDir) -> ModelTiers {
    let saved = dir.clone();
    let saves = OrderedSaves::default();
    ModelTiers::new(read_overrides(dir), move |change| {
        let (dir, change) = (saved.clone(), change.clone());
        saves.queue(move || save_change(&dir, &change));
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

fn save_change(dir: &StateDir, change: &TierChange) {
    let written = dir.store().and_then(|store| {
        settings::update_json(store.as_ref(), settings::MODEL_TIERS, |overrides| {
            change.apply(overrides);
        })
    });
    if let Err(error) = written {
        warn!(%error, "failed to persist tier overrides");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use makima_providers::{ModelId, ModelTier};
    use tempfile::TempDir;

    use super::*;
    use crate::test_util::{ForbidStoreCalls, GateStore, HANG_GUARD, poll_until};
    use makima_storage::store::{SqliteStore, Store, install};

    const PROVIDER: &str = "p";
    const RAPID_ASSIGNMENTS: usize = 20;
    const SENTINEL: &str = "queued-last";
    const NEVER_SAVED: &str = "the last tier assignment never landed";

    fn model(id: &str) -> ModelId {
        ModelId::new(PROVIDER, id)
    }

    fn state(tmp: &TempDir) -> StateDir {
        StateDir::from_path(tmp.path().to_path_buf())
    }

    /// Quick assignments land in the order they were made: once the last
    /// one queued is stored, every earlier one is too, and none after it.
    #[test]
    fn rapid_assignments_are_saved_in_order() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);
        let tiers = load(&dir);
        for index in 0..RAPID_ASSIGNMENTS {
            tiers.assign(model(&index.to_string()), ModelTier::Strong);
        }
        tiers.assign(model(SENTINEL), ModelTier::Weak);

        let saved = smol::block_on(poll_until(HANG_GUARD, || {
            let saved = read_overrides(&dir);
            saved.contains_key(&ModelTier::Weak).then_some(saved)
        }))
        .expect(NEVER_SAVED);
        assert_eq!(
            saved.get(&ModelTier::Strong),
            Some(&model(&(RAPID_ASSIGNMENTS - 1).to_string()))
        );
    }

    #[test]
    fn missing_overrides_read_empty() {
        let tmp = TempDir::new().unwrap();
        assert!(read_overrides(&state(&tmp)).is_empty());
    }

    /// Assignments come from the UI loop: saving them never blocks it on
    /// the store.
    #[test]
    fn assignments_persist_across_loads_off_the_calling_thread() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);
        let local: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        install(&dir, Arc::new(GateStore::new(local, |_| Ok(()))));
        let tiers = load(&dir);
        {
            let _ui = ForbidStoreCalls::on_this_thread();
            tiers.assign(model("a"), ModelTier::Strong);
            tiers.assign(model("b"), ModelTier::Weak);
            tiers.unassign(&model("b"), ModelTier::Weak);
        }

        let mut expected = TierOverrides::new();
        expected.insert(ModelTier::Strong, model("a"));
        let persisted = smol::block_on(poll_until(HANG_GUARD, || {
            (read_overrides(&dir) == expected).then_some(())
        }));
        assert!(persisted.is_some());
    }

    #[test]
    fn write_then_read_preserves_multi_tier_assignment() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);

        let mut overrides = TierOverrides::new();
        overrides.insert(ModelTier::Strong, model("qwen3"));
        overrides.insert(ModelTier::Medium, model("qwen3"));
        overrides.insert(ModelTier::Weak, model("qwen3:8b"));
        let store = dir.store().unwrap();
        settings::write_json(store.as_ref(), settings::MODEL_TIERS, &overrides).unwrap();

        assert_eq!(read_overrides(&dir), overrides);
    }

    /// Every tab has a process of its own, which loaded the tiers on its own.
    #[test]
    fn assignments_of_two_processes_are_both_kept() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);
        let (one, other) = (load(&dir), load(&dir));
        one.assign(model("a"), ModelTier::Strong);
        other.assign(model("b"), ModelTier::Weak);

        let expected: TierOverrides = [
            (ModelTier::Strong, model("a")),
            (ModelTier::Weak, model("b")),
        ]
        .into();
        let saved = smol::block_on(poll_until(HANG_GUARD, || {
            (read_overrides(&dir) == expected).then_some(())
        }));
        assert!(saved.is_some());
    }
}
