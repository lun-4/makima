//! The user's tier overrides, saved in the store across runs.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_providers::{ModelTiers, TierOverrides};
use makima_storage::StateDir;
use makima_storage::store::settings;
use tracing::warn;

// Stored format: { "tier": {"provider": .., "id": ..}, ... } keyed by tier,
// matching the in-memory map. Tier-keyed storage preserves a model assigned to
// multiple tiers; a model-keyed map would collapse them to a single entry.

/// The assignments saved for {dir}, where every later change is saved. A
/// change is saved off the caller's thread, which may be the UI loop, and a
/// save that lands after a newer one is skipped.
pub fn load(dir: &StateDir) -> ModelTiers {
    let saved = dir.clone();
    let changes = AtomicU64::new(0);
    let written = Arc::new(Mutex::new(0));
    ModelTiers::new(read_overrides(dir), move |overrides| {
        let change = changes.fetch_add(1, Ordering::Relaxed) + 1;
        let (dir, written, overrides) = (saved.clone(), Arc::clone(&written), overrides.clone());
        smol::unblock(move || {
            let mut written = written.lock_unpoisoned();
            if change > *written {
                write_overrides(&dir, &overrides);
                *written = change;
            }
        })
        .detach();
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
    use crate::test_util::{ForbidStoreCalls, GateStore, HANG_GUARD, poll_until};
    use makima_storage::store::{SqliteStore, Store, install};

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
        write_overrides(&dir, &overrides);

        assert_eq!(read_overrides(&dir), overrides);
    }
}
