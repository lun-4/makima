//! This node's identity and its directory, kept in `ukai.db`.

use std::{
    sync::{Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};

use ed25519_dalek::SigningKey;
use makima_storage::store::{StoreError, UkaiStore};
use thiserror::Error;
use ukai_directory::{Body, Directory, EntryError, Key, Node, NodeId, SignedEntry};

#[derive(Debug, Error)]
pub enum StateError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Entry(#[from] EntryError),
    #[error("cannot encode a directory entry: {0}")]
    Encode(#[from] serde_json::Error),
}

/// Every method blocks on the disk.
pub(crate) struct State {
    store: UkaiStore,
    key: SigningKey,
    pub(crate) node: NodeId,
    directory: Mutex<Directory>,
}

impl State {
    pub(crate) fn load(store: UkaiStore, name: &str) -> Result<Self, StateError> {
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
        let state = Self {
            store,
            key,
            node,
            directory: Mutex::new(directory),
        };
        if state.directory().get(&Key::Node { node }).is_none() {
            let entry = Node {
                name: name.to_owned(),
                introduced_by: node,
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

    /// Signs and stores entries together. They count from the moment they are on disk.
    pub(crate) fn write(&self, entries: Vec<(Key, Body)>) -> Result<(), StateError> {
        let mut directory = self.directory();
        let mut rows = Vec::with_capacity(entries.len());
        for (key, body) in entries {
            let row_key = serde_json::to_string(&key)?;
            let signed = directory.write(key, body, &self.key, now_ms())?;
            rows.push((
                row_key,
                self.node.to_string(),
                serde_json::to_string(&signed)?,
            ));
        }
        Ok(self.store.put_entries(&rows)?)
    }
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}
