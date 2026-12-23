//! This node's identity and its directory, kept in `ukai.db`.

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};

use ed25519_dalek::SigningKey;
use makima_storage::store::{OwnedSession, StoreError, UkaiStore};
use serde_json::Value as Json;
use thiserror::Error;
use ukai_directory::{Body, Choices, Directory, EntryError, Key, Node, NodeId, SignedEntry};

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

/// Every method that writes blocks on the disk.
pub(crate) struct State {
    store: UkaiStore,
    key: SigningKey,
    pub(crate) node: NodeId,
    pub(crate) name: String,
    pub(crate) now: Now,
    directory: Mutex<Directory>,
    /// What this node wrote, for the mesh to spread.
    pub(crate) written: flume::Receiver<Vec<SignedEntry>>,
    write_out: flume::Sender<Vec<SignedEntry>>,
}

impl State {
    pub(crate) fn load(store: UkaiStore, name: &str, now: Now) -> Result<Self, StateError> {
        let key = SigningKey::from_bytes(&store.node_key()?);
        let node = NodeId::of(&key);
        let mut directory = Directory::default();
        for text in store.entries()? {
            let stored = serde_json::from_str::<SignedEntry>(&text)
                .map_err(EntryError::from)
                .and_then(|entry| directory.accept(entry));
            if let Err(error) = stored {
                tracing::error!(%error, "stored directory entry ignored");
            }
        }
        let (write_out, written) = flume::unbounded();
        let state = Self {
            store,
            key,
            node,
            name: name.to_owned(),
            now,
            directory: Mutex::new(directory),
            written,
            write_out,
        };
        if state.directory().get(&Key::Node { node }).is_none() {
            let entry = Node {
                name: name.to_owned(),
                introduced_by: node,
                client_only: false,
            };
            state.write(vec![(Key::Node { node }, Body::Node(entry))])?;
        }
        Ok(state)
    }

    pub(crate) fn directory(&self) -> MutexGuard<'_, Directory> {
        self.directory
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// This node's secret key, which is also its network identity.
    pub(crate) fn secret(&self) -> [u8; 32] {
        self.key.to_bytes()
    }

    /// Signs and stores entries together.
    pub(crate) fn write(&self, entries: Vec<(Key, Body)>) -> Result<(), StateError> {
        let mut directory = self.directory();
        let now = (self.now)();
        let signed = entries
            .into_iter()
            .map(|(key, body)| directory.write(key, body, &self.key, now))
            .collect::<Result<Vec<_>, _>>()?;
        self.keep(&signed)?;
        let _ = self.write_out.send(signed);
        Ok(())
    }

    /// Takes entries from a peer and returns the ones that were news. A forged one is dropped and
    /// the others still count.
    pub(crate) fn accept(&self, entries: Vec<SignedEntry>) -> Result<Vec<SignedEntry>, StateError> {
        let mut directory = self.directory();
        let mut news = Vec::new();
        for entry in entries {
            match directory.accept(entry.clone()) {
                Ok(true) => news.push(entry),
                Ok(false) => {}
                Err(error) => tracing::warn!(%error, "directory entry from a peer refused"),
            }
        }
        self.keep(&news)?;
        self.forget_revoked_devices(&directory)?;
        Ok(news)
    }

    pub(crate) fn revoke(&self, node: NodeId, choices: &Choices) -> Result<(), StateError> {
        let mut directory = self.directory();
        let signed = directory.revoke(node, choices, &self.key, (self.now)())?;
        self.keep(&signed)?;
        self.forget_revoked_devices(&directory)?;
        let _ = self.write_out.send(signed);
        Ok(())
    }

    pub(crate) fn owned_sessions(&self) -> Result<Vec<OwnedSession>, StateError> {
        Ok(self.store.owned_sessions()?)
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

    /// Lets a device say hello without being a node on the network.
    pub(crate) fn add_device_token(&self, token: &str, node: NodeId) -> Result<(), StateError> {
        Ok(self.store.add_device_token(token, &node.to_string())?)
    }

    /// Every browser of this machine has to log in again.
    pub(crate) fn forget_browsers(&self) -> Result<(), StateError> {
        Ok(self.store.revoke_device_tokens(&self.node.to_string())?)
    }

    /// The node that a device token was given to.
    pub(crate) fn device_of(&self, token: &str) -> Result<Option<NodeId>, StateError> {
        let device = self.store.device_of(token)?;
        Ok(device.and_then(|node| NodeId::try_from(node).ok()))
    }

    fn keep(&self, entries: &[SignedEntry]) -> Result<(), StateError> {
        if entries.is_empty() {
            return Ok(());
        }
        let rows = entries
            .iter()
            .map(|signed| {
                let entry = signed.verify()?;
                Ok((
                    serde_json::to_string(&entry.key)?,
                    entry.author.to_string(),
                    serde_json::to_string(signed)?,
                ))
            })
            .collect::<Result<Vec<_>, StateError>>()?;
        Ok(self.store.put_entries(&rows)?)
    }

    fn forget_revoked_devices(&self, directory: &Directory) -> Result<(), StateError> {
        for node in directory.revoked() {
            self.store.revoke_device_tokens(&node.to_string())?;
        }
        Ok(())
    }
}

/// The system clock.
#[must_use]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}
