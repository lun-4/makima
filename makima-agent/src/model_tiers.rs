//! The user's tier overrides, saved in the store across runs.

use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_providers::{ModelTiers, TierChange, TierOverrides, TierStore};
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
    let saved = SavedTiers {
        dir: dir.clone(),
        work: OrderedSaves::default(),
        unsaved: Arc::default(),
    };
    ModelTiers::new(read_overrides(dir).unwrap_or_default(), saved)
}

struct SavedTiers {
    dir: StateDir,
    work: OrderedSaves,
    /// They hold in this process though the store did not take them.
    unsaved: Arc<Mutex<Vec<TierChange>>>,
}

impl TierStore for SavedTiers {
    fn save(&self, change: &TierChange) {
        let (dir, change) = (self.dir.clone(), change.clone());
        let unsaved = Arc::clone(&self.unsaved);
        self.work.queue(move || {
            if !save_change(&dir, &change) {
                unsaved.lock_unpoisoned().push(change);
            }
        });
    }

    fn read(&self) -> flume::Receiver<Option<TierOverrides>> {
        let (reply, saved) = flume::bounded(1);
        let (dir, unsaved) = (self.dir.clone(), Arc::clone(&self.unsaved));
        self.work.queue(move || {
            let overrides = read_overrides(&dir).map(|mut overrides| {
                for change in unsaved.lock_unpoisoned().iter() {
                    change.apply(&mut overrides);
                }
                overrides
            });
            let _ = reply.send(overrides);
        });
        saved
    }
}

/// `None` when they cannot be read.
fn read_overrides(dir: &StateDir) -> Option<TierOverrides> {
    dir.store()
        .and_then(|store| settings::read_json(store.as_ref(), settings::MODEL_TIERS))
        .inspect_err(|error| warn!(%error, "failed to read tier overrides, ignoring them"))
        .ok()
        .map(Option::unwrap_or_default)
}

fn save_change(dir: &StateDir, change: &TierChange) -> bool {
    let written = dir.store().and_then(|store| {
        settings::update_json(store.as_ref(), settings::MODEL_TIERS, |overrides| {
            change.apply(overrides);
        })
    });
    if let Err(error) = &written {
        warn!(%error, "failed to persist tier overrides");
    }
    written.is_ok()
}

#[cfg(test)]
mod tests {
    use makima_providers::{ModelId, ModelTier};
    use tempfile::TempDir;

    use super::*;
    use crate::test_util::{ForbidStoreCalls, GateStore, HANG_GUARD, poll_until};
    use makima_storage::store::fault::FaultStore;
    use makima_storage::store::{SqliteStore, Store, StoreError, install};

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
            let saved = read_overrides(&dir).unwrap();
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
        assert!(read_overrides(&state(&tmp)).unwrap().is_empty());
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
        let expected = Some(expected);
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

        assert_eq!(read_overrides(&dir), Some(overrides));
    }

    /// Every makima and every thread is a process that loaded the tiers on its own.
    #[test]
    fn assignments_of_two_processes_are_both_kept() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);
        let (one, other) = (load(&dir), load(&dir));
        one.assign(model("a"), ModelTier::Strong);
        other.assign(model("b"), ModelTier::Weak);

        let both = [
            (ModelTier::Strong, model("a")),
            (ModelTier::Weak, model("b")),
        ];
        let expected = Some(both.into());
        let saved = smol::block_on(poll_until(HANG_GUARD, || {
            (read_overrides(&dir) == expected).then_some(())
        }));
        assert!(saved.is_some());
        assert!(smol::block_on(one.refresh()));
        assert_eq!(one.tier_override(ModelTier::Weak), Some(model("b")));
        assert!(!smol::block_on(one.refresh()), "nothing is new");
    }

    /// The store does not have it, and here it goes on to count.
    #[test]
    fn an_assignment_that_was_not_saved_outlives_a_refresh() {
        let tmp = TempDir::new().unwrap();
        let dir = state(&tmp);
        let local: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        let refusing = Arc::new(FaultStore::new(local));
        refusing.fail_writes(Some(StoreError::Io("full".into())));
        install(&dir, refusing);
        let tiers = load(&dir);
        tiers.assign(model("a"), ModelTier::Strong);

        smol::block_on(tiers.refresh());

        assert_eq!(tiers.tier_override(ModelTier::Strong), Some(model("a")));
    }
}
