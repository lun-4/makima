//! The ids of sessions a client was given and keeps on its own, as an editor
//! does over ACP. The store has a session only once it has content, so an
//! editor may ask for one the store never had. These ids tell that session
//! from one that never existed or was deleted.

use makima_domain::id::MakimaId;

use crate::StateDir;
use crate::store::settings::{self, setting};
use crate::store::{Setting, Store, StoreError};

/// How many ids are kept, newest last.
const KEPT: usize = 100;
/// Swaps lost to other writers before a change counts as busy.
const SWAP_ATTEMPTS: usize = 16;

/// Blocks on the store.
pub fn remember(dir: &StateDir, id: MakimaId) -> Result<(), StoreError> {
    change(dir, |ids| {
        ids.retain(|known| *known != id);
        ids.push(id);
        ids.drain(..ids.len().saturating_sub(KEPT));
    })
}

/// Blocks on the store.
pub fn forget(dir: &StateDir, id: MakimaId) -> Result<(), StoreError> {
    change(dir, |ids| ids.retain(|known| *known != id))
}

/// Blocks on the store.
pub fn is_known(dir: &StateDir, id: MakimaId) -> Result<bool, StoreError> {
    Ok(decode(&read(&*dir.store()?)?).contains(&id))
}

fn change(dir: &StateDir, apply: impl Fn(&mut Vec<MakimaId>)) -> Result<(), StoreError> {
    let store = dir.store()?;
    for _ in 0..SWAP_ATTEMPTS {
        let current = read(&*store)?;
        let before = decode(&current);
        let mut ids = before.clone();
        apply(&mut ids);
        if ids == before {
            return Ok(());
        }
        let changed = setting(
            settings::CLIENT_SESSIONS,
            Some(serde_json::json!(ids).to_string()),
        );
        if store.put_settings(&current, &[changed])? {
            return Ok(());
        }
    }
    Err(StoreError::Busy)
}

fn read(store: &dyn Store) -> Result<Vec<Setting>, StoreError> {
    store.settings(&[settings::CLIENT_SESSIONS.to_owned()])
}

/// Ids that do not decode are forgotten.
fn decode(entries: &[Setting]) -> Vec<MakimaId> {
    entries
        .iter()
        .find_map(|entry| serde_json::from_str(entry.value.as_deref()?).ok())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn newest_ids_are_known_until_forgotten() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let ids: Vec<_> = (0..=KEPT).map(|_| MakimaId::generate()).collect();
        assert!(!is_known(&dir, ids[0]).unwrap());
        for id in &ids[..KEPT] {
            remember(&dir, *id).unwrap();
        }
        remember(&dir, ids[0]).unwrap();
        remember(&dir, ids[KEPT]).unwrap();
        forget(&dir, ids[2]).unwrap();

        let known = ids.iter().map(|id| is_known(&dir, *id).unwrap());
        let expected = (0..=KEPT).map(|index| index != 1 && index != 2);
        assert!(known.eq(expected));
    }

    #[test]
    fn concurrent_clients_keep_each_others_ids() {
        const CLIENTS: usize = 4;
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let ids: Vec<_> = (0..CLIENTS).map(|_| MakimaId::generate()).collect();
        // Clients find the store there. Openings of a new one that race hold
        // its write lock in turn, and on a slow disk longer than the busy timeout.
        dir.store().unwrap();
        thread::scope(|scope| {
            for id in &ids {
                scope.spawn(|| remember(&dir, *id).unwrap());
            }
        });
        assert!(ids.iter().all(|id| is_known(&dir, *id).unwrap()));
    }
}
