//! This node's identity and its directory, kept in `ukai.db`.

use std::{
    fmt::Display,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

use ed25519_dalek::SigningKey;
use makima_domain::LockExt;
use makima_storage::store::StoreError;
use serde_json::Value as Json;
use thiserror::Error;
use ukai_directory::{Body, Choices, Directory, EntryError, Key, Node, NodeId, SignedEntry};
use ukai_store::{EntryRow, Login, OwnedSession, UkaiStore};

pub const CUT_OFF: &str = "every machine that this one came in through was revoked elsewhere, so it \
    trusts only itself and whom it let in. Enroll it again: run `makima ukai invite` on a machine \
    that you trust, then `makima ukai enroll <TICKET>` here";

#[derive(Debug, Error)]
pub enum StateError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Entry(#[from] EntryError),
    #[error("cannot encode a directory entry: {0}")]
    Encode(#[from] serde_json::Error),
}

/// Milliseconds since the epoch.
pub type Now = Arc<dyn Fn() -> u64 + Send + Sync>;

fn ignored(error: &impl Display) {
    tracing::error!(%error, "stored directory entry ignored");
}

fn rows(entries: &[SignedEntry]) -> Result<Vec<EntryRow>, StateError> {
    let rows = entries.iter().map(|signed| {
        let entry = signed.verify()?;
        let slot = match &entry.body {
            // Of two that differ both stay.
            Body::Kind { .. } => serde_json::to_string(&(&entry.key, &entry.body))?,
            _ => serde_json::to_string(&entry.key)?,
        };
        Ok((
            slot,
            entry.author.to_string(),
            serde_json::to_string(signed)?,
        ))
    });
    rows.collect()
}

/// Every method that writes blocks on the disk.
pub(crate) struct State {
    store: UkaiStore,
    key: SigningKey,
    pub(crate) node: NodeId,
    pub(crate) name: String,
    pub(crate) now: Now,
    /// Held only to look or to swap: tasks that nothing may hold up look too.
    directory: Mutex<Directory>,
    /// Held by whoever changes the directory or who may connect, also while the disk is slow.
    writing: Mutex<()>,
    /// What this node wrote, for the mesh to spread.
    pub(crate) written: flume::Receiver<Vec<SignedEntry>>,
    write_out: flume::Sender<Vec<SignedEntry>>,
}

impl State {
    pub(crate) fn load(store: UkaiStore, name: &str, now: Now) -> Result<Self, StateError> {
        let key = SigningKey::from_bytes(&store.node_key()?);
        let node = NodeId::of(&key);
        let stored = store.entries()?.into_iter();
        let stored = stored.map(|text| serde_json::from_str(&text));
        let stored: Vec<SignedEntry> = stored
            .filter_map(|entry| entry.inspect_err(ignored).ok())
            .collect();
        let mut directory = Directory::new(node);
        directory.accept_all(stored, |error| ignored(&error));
        if directory.is_cut_off() {
            tracing::warn!("{CUT_OFF}");
        }
        let (write_out, written) = flume::unbounded();
        let state = Self {
            store,
            key,
            node,
            name: name.to_owned(),
            now,
            directory: Mutex::new(directory),
            writing: Mutex::default(),
            written,
            write_out,
        };
        let mut own = Vec::new();
        // A key is made when ukai.db is, and says then what it is.
        if state.directory().kind_of(node).is_none() {
            own.push((Key::Kind, Body::Kind { client_only: false }));
        }
        if state.directory().get(&Key::Node { node }).is_none() {
            let entry = Node {
                name: name.to_owned(),
                introduced_by: node,
                asked_by: None,
            };
            own.push((Key::Node { node }, Body::Node(entry)));
        }
        if !own.is_empty() {
            state.write(own)?;
        }
        Ok(state)
    }

    pub(crate) fn directory(&self) -> MutexGuard<'_, Directory> {
        self.directory.lock_unpoisoned()
    }

    /// This node's secret key, which is also its network identity.
    pub(crate) fn secret(&self) -> [u8; 32] {
        self.key.to_bytes()
    }

    /// Changes the directory. Nobody sees a change that is not on the disk, and nobody waits for
    /// the disk to see what was before.
    fn change<T>(
        &self,
        change: impl FnOnce(&mut Directory) -> Result<(Vec<SignedEntry>, T), StateError>,
    ) -> Result<(Vec<SignedEntry>, T), StateError> {
        let _writing = self.writing();
        let mut next = self.directory().clone();
        let (signed, result) = change(&mut next)?;
        if !signed.is_empty() {
            self.keep(&signed)?;
            *self.directory() = next;
        }
        Ok((signed, result))
    }

    fn writing(&self) -> MutexGuard<'_, ()> {
        self.writing.lock_unpoisoned()
    }

    /// Signs and stores entries together.
    pub(crate) fn write(&self, entries: Vec<(Key, Body)>) -> Result<(), StateError> {
        let now = (self.now)();
        let (signed, ()) = self.change(|directory| {
            let signed = entries
                .into_iter()
                .map(|(key, body)| directory.write(key, body, &self.key, now))
                .collect::<Result<Vec<_>, _>>()?;
            Ok((signed, ()))
        })?;
        let _ = self.write_out.send(signed);
        Ok(())
    }

    /// Trusts a node whose ticket this one used, for good, or as long as whoever asked for that.
    pub(crate) fn anchor(&self, node: NodeId, asked_by: Option<NodeId>) -> Result<(), StateError> {
        if self.directory().is_anchored_to(node, asked_by) {
            return Ok(());
        }
        self.write(vec![(Key::Anchor { node }, Body::Anchor { asked_by })])
    }

    /// Takes entries from a peer and returns the ones that were news. A forged one is dropped and
    /// the others still count.
    pub(crate) fn accept(&self, entries: Vec<SignedEntry>) -> Result<Vec<SignedEntry>, StateError> {
        let (news, ()) = self.change(|directory| {
            let was_cut_off = directory.is_cut_off();
            let news = directory.accept_all(
                entries,
                |error| tracing::warn!(%error, "directory entry from a peer refused"),
            );
            if directory.is_cut_off() && !was_cut_off {
                tracing::warn!("{CUT_OFF}");
            }
            Ok((news, ()))
        })?;
        Ok(news)
    }

    /// Takes what a node signed that it is, as its hello had it, and spreads it as its own.
    pub(crate) fn take_kind(&self, kind: SignedEntry) -> Result<(), StateError> {
        let news = self.accept(vec![kind])?;
        if !news.is_empty() {
            let _ = self.write_out.send(news);
        }
        Ok(())
    }

    pub(crate) fn revoke(&self, node: NodeId, choices: &Choices) -> Result<(), StateError> {
        let now = (self.now)();
        let (signed, ()) =
            self.change(|directory| Ok((directory.revoke(node, choices, &self.key, now)?, ())))?;
        let _ = self.write_out.send(signed);
        Ok(())
    }

    pub(crate) fn owned_sessions(&self) -> Result<Vec<OwnedSession>, StateError> {
        Ok(self.store.owned_sessions()?)
    }

    /// Whether the last daemon ended in order, until [`Self::begins`].
    pub(crate) fn ended_in_order(&self) -> Result<bool, StateError> {
        Ok(self.store.ended_in_order()?)
    }

    /// From here on this one did not end in order, until [`Self::ends`].
    pub(crate) fn begins(&self) -> Result<(), StateError> {
        Ok(self.store.set_ended_in_order(false)?)
    }

    pub(crate) fn ends(&self) -> Result<(), StateError> {
        Ok(self.store.set_ended_in_order(true)?)
    }

    /// Records a session as the daemon's, or its new lease.
    pub(crate) fn own_session(&self, session: &OwnedSession) -> Result<(), StateError> {
        Ok(self.store.own_session(session)?)
    }

    pub(crate) fn disown_session(&self, session_id: &str) -> Result<(), StateError> {
        Ok(self.store.disown_session(session_id)?)
    }

    pub(crate) fn waiting_threads(&self) -> Result<Vec<(String, String)>, StateError> {
        Ok(self.store.waiting_threads()?)
    }

    pub(crate) fn set_waiting_thread(
        &self,
        id: &str,
        thread: Option<&str>,
    ) -> Result<(), StateError> {
        Ok(self.store.set_waiting_thread(id, thread)?)
    }

    /// What each node told last of its threads.
    pub(crate) fn heard_threads(&self) -> Result<Vec<(String, String)>, StateError> {
        Ok(self.store.heard_threads()?)
    }

    pub(crate) fn set_heard_threads(&self, node: NodeId, told: &str) -> Result<(), StateError> {
        Ok(self.store.set_heard_threads(&node.to_string(), told)?)
    }

    /// Makes a folder known as temporary before it is there. See [`UkaiStore::add_temporary_folder`].
    pub(crate) fn add_temporary_folder(&self, path: &Path) -> Result<(), StateError> {
        Ok(self.store.add_temporary_folder(&path.to_string_lossy())?)
    }

    pub(crate) fn forget_temporary_folder(&self, path: &Path) -> Result<(), StateError> {
        Ok(self
            .store
            .forget_temporary_folder(&path.to_string_lossy())?)
    }

    pub(crate) fn temporary_folders(&self) -> Result<Vec<PathBuf>, StateError> {
        let folders = self.store.temporary_folders()?.into_iter();
        Ok(folders.map(PathBuf::from).collect())
    }

    /// Has the daemon make a folder that ukai may delete again. This machine alone knows which ones
    /// those are: what the directory says of them comes from any node, and is only for people.
    pub(crate) fn add_made_folder(&self, path: &str) -> Result<(), StateError> {
        Ok(self.store.add_made_folder(path)?)
    }

    pub(crate) fn forget_made_folder(&self, path: &str) -> Result<(), StateError> {
        Ok(self.store.forget_made_folder(path)?)
    }

    pub(crate) fn is_made_folder(&self, path: &str) -> Result<bool, StateError> {
        Ok(self.store.is_made_folder(path)?)
    }

    /// Whether the user's composition decides what is allowed, as far as anybody knew last.
    pub(crate) fn guarded(&self) -> Result<bool, StateError> {
        Ok(self.store.guarded()?)
    }

    pub(crate) fn set_guarded(&self, guarded: bool) -> Result<(), StateError> {
        Ok(self.store.set_guarded(guarded)?)
    }

    /// What an entry of the composition keeps under {key}, `null` for nothing.
    pub(crate) fn plugin_state(&self, entry: &str, key: &str) -> Result<Json, StateError> {
        let kept = self.store.plugin_state(entry, key)?;
        Ok(kept
            .map(|kept| serde_json::from_str(&kept))
            .transpose()?
            .unwrap_or_default())
    }

    /// `null` forgets the key.
    pub(crate) fn set_plugin_state(
        &self,
        entry: &str,
        key: &str,
        value: &Json,
    ) -> Result<(), StateError> {
        let value = (!value.is_null()).then(|| value.to_string());
        Ok(self.store.set_plugin_state(entry, key, value.as_deref())?)
    }

    /// Lets a browser of this machine say hello with `token`.
    pub(crate) fn add_browser(&self, token: &str) -> Result<(), StateError> {
        let node = self.node.to_string();
        Ok(self.store.add_device_token(token, &node, (self.now)())?)
    }

    /// Every browser of this machine has to log in again.
    pub(crate) fn forget_browsers(&self) -> Result<(), StateError> {
        Ok(self.store.revoke_device_tokens(&self.node.to_string())?)
    }

    /// Of the browsers of this machine.
    pub(crate) fn browser_logins(&self) -> Result<Vec<Login>, StateError> {
        Ok(self.store.logins(&self.node.to_string())?)
    }

    /// `false` when no browser of this machine has it.
    pub(crate) fn end_browser_login(&self, login: &str) -> Result<bool, StateError> {
        Ok(self.store.revoke_login(&self.node.to_string(), login)?)
    }

    pub(crate) fn device_of(&self, token: &str) -> Result<Option<NodeId>, StateError> {
        let device = self.store.device_of(token)?;
        Ok(device.and_then(|node| NodeId::try_from(node).ok()))
    }

    fn keep(&self, entries: &[SignedEntry]) -> Result<(), StateError> {
        if entries.is_empty() {
            return Ok(());
        }
        Ok(self.store.put_entries(&rows(entries)?)?)
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use ukai_directory::{Entry, Stamp};

    use super::*;

    const PATIENCE: std::time::Duration = std::time::Duration::from_secs(20);

    fn key(name: &str) -> Key {
        Key::Project {
            project: name.to_owned(),
        }
    }

    /// The daemon's tasks look at the directory, and one that waits holds all of them up.
    #[test]
    fn whoever_looks_does_not_wait_for_the_disk() {
        let root = tempfile::tempdir().unwrap();
        let store = UkaiStore::open(root.path()).unwrap();
        let before_write = Arc::clone(&store.before_write);
        let state = Arc::new(State::load(store, "desk", Arc::new(|| 1)).unwrap());
        let node = state.node;
        let (reached, at_the_disk) = flume::bounded(1);
        let (go_on, goes_on) = flume::bounded::<()>(0);
        *before_write.lock().unwrap() = Some(Box::new(move || {
            reached.send(()).unwrap();
            let _ = goes_on.recv();
        }));
        let writing = {
            let state = Arc::clone(&state);
            thread::spawn(move || state.write(vec![(key("p"), Body::Tombstone)]).unwrap())
        };
        at_the_disk.recv_timeout(PATIENCE).unwrap();
        let (looked, looks) = flume::bounded(1);
        let looking = Arc::clone(&state);
        let looker = thread::spawn(move || {
            let directory = looking.directory();
            looked
                .send((directory.trusts(node), directory.digest().len()))
                .unwrap();
        });
        let before = looks.recv_timeout(PATIENCE);
        // Another one that writes at the same time must not take the first change back.
        let (begins, began) = flume::bounded(1);
        let second = {
            let state = Arc::clone(&state);
            thread::spawn(move || {
                begins.send(()).unwrap();
                state.write(vec![(key("q"), Body::Tombstone)]).unwrap();
            })
        };
        began.recv_timeout(PATIENCE).unwrap();
        drop(go_on);
        writing.join().unwrap();
        second.join().unwrap();
        looker.join().unwrap();
        // Only what this node says about itself: the change is not on the disk.
        assert_eq!(before, Ok((true, 2)));
        assert_eq!(state.directory().digest().len(), 4);
        drop(state);
        let store = UkaiStore::open(root.path()).unwrap();
        let state = State::load(store, "desk", Arc::new(|| 1)).unwrap();
        let known = state.directory().digest();
        for name in ["p", "q"] {
            assert!(
                known.iter().any(|(known, ..)| *known == key(name)),
                "{name}"
            );
        }
    }

    /// The stamp is the last one that a machine takes, and it is still there after a restart.
    #[test]
    fn whoever_wrote_the_last_stamp_can_be_revoked() {
        const LAST_MS: u64 = 253_402_300_799_999;
        let root = tempfile::tempdir().unwrap();
        let load = || {
            let store = UkaiStore::open(root.path()).unwrap();
            State::load(store, "desk", Arc::new(|| 1)).unwrap()
        };
        let state = load();
        let secret = SigningKey::from_bytes(&[7; 32]);
        let phone = NodeId::of(&secret);
        let entry = Node {
            name: "phone".to_owned(),
            introduced_by: state.node,
            asked_by: None,
        };
        let let_in = vec![(Key::Node { node: phone }, Body::Node(entry))];
        state.write(let_in).unwrap();
        let last = Entry {
            key: key("p"),
            body: Body::Tombstone,
            stamp: Stamp {
                wall_ms: LAST_MS,
                counter: u32::MAX,
            },
            author: phone,
        };
        let last = SignedEntry::sign(&last, &secret).unwrap();
        assert_eq!(state.accept(vec![last]).unwrap().len(), 1);
        drop(state);

        let state = load();
        state.write(vec![(key("q"), Body::Tombstone)]).unwrap();
        state.revoke(phone, &Choices::default()).unwrap();
        drop(state);
        assert!(load().directory().is_revoked(phone));
    }
}
