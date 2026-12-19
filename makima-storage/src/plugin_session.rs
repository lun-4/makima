//! Bounded plugin records owned by a specific live session lease. The store
//! fences every read and write by the lease, so a replaced runtime can no
//! longer touch the session's records.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};

use makima_domain::LockExt;

use serde_json::Map;
use serde_json::Value;

use crate::session_lock::SessionPublicationGuard;
use crate::store::StoreError;
use makima_domain::id::MakimaId;

/// Where sidecars of older makimas lived; the importer moves them into the
/// store and a delete sweeps what is left.
pub(crate) const PLUGIN_STATE_DIR: &str = "plugin-state";
const MAX_RECORD_BYTES: usize = 32 * 1024;
const MAX_NAME_BYTES: usize = 128;
const INVALID_NAME: &str = "invalid plugin session sidecar key";
const TOO_LARGE: &str = "plugin session record exceeds size limit";
const RETIRED: &str = "plugin session runtime retired";
const LEASE_LOST: &str = "plugin session lease lost";

pub type PluginRecord = Map<String, Value>;

/// One call order per session, shared by every binding of it in this
/// process, so a retired runtime's call under way finishes before a
/// replacement's first call starts.
static CALL_ORDERS: LazyLock<Mutex<HashMap<MakimaId, Weak<Mutex<()>>>>> =
    LazyLock::new(Mutex::default);

fn call_order(id: MakimaId) -> Arc<Mutex<()>> {
    let mut orders = CALL_ORDERS.lock_unpoisoned();
    if let Some(order) = orders.get(&id).and_then(Weak::upgrade) {
        return order;
    }
    orders.retain(|_, order| order.strong_count() > 0);
    let order = Arc::default();
    orders.insert(id, Arc::downgrade(&order));
    order
}

/// A host binding, not a discoverable session ID. Clones keep the original
/// lease and runtime validity even when a replacement opens the same ID.
#[derive(Clone)]
pub struct PluginSession {
    id: MakimaId,
    lease: SessionPublicationGuard,
    live: Arc<AtomicBool>,
    calls: Arc<Mutex<()>>,
}

fn validate(names: [&str; 2]) -> Result<(), String> {
    if names.iter().any(|name| {
        name.is_empty()
            || name.len() > MAX_NAME_BYTES
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
            || matches!(*name, "." | "..")
    }) {
        return Err(INVALID_NAME.into());
    }
    Ok(())
}

fn store_error(error: StoreError) -> String {
    match error {
        StoreError::LeaseLost { .. } => LEASE_LOST.to_owned(),
        error => error.to_string(),
    }
}

impl PluginSession {
    pub fn new(id: MakimaId, lease: SessionPublicationGuard) -> Option<Self> {
        (lease.session_id() == id.to_string()).then(|| Self {
            id,
            lease,
            live: Arc::new(AtomicBool::new(true)),
            calls: call_order(id),
        })
    }

    pub fn id(&self) -> MakimaId {
        self.id
    }

    /// No call starts after this returns. It never waits, so the UI thread
    /// can retire while a call is stuck on the store; that call still ends
    /// before any call of a replacement binding starts.
    pub fn retire(&self) {
        self.live.store(false, Ordering::Release);
    }

    /// Takes the session's call order, then checks liveness under it.
    fn with_lease<T>(
        &self,
        f: impl FnOnce(&SessionPublicationGuard) -> Result<T, StoreError>,
    ) -> Result<T, String> {
        let _order = self.calls.lock_unpoisoned();
        if !self.live.load(Ordering::Acquire) {
            return Err(RETIRED.into());
        }
        f(&self.lease).map_err(store_error)
    }

    /// Blocks on the store.
    pub fn read(&self, plugin: &str, key: &str) -> Result<Option<PluginRecord>, String> {
        validate([plugin, key])?;
        let Some(value) =
            self.with_lease(|guard| guard.store().plugin_state_get(guard.lease(), plugin, key))?
        else {
            return Ok(None);
        };
        if value.len() > MAX_RECORD_BYTES {
            return Err(TOO_LARGE.into());
        }
        serde_json::from_str(&value)
            .map(Some)
            .map_err(|e| e.to_string())
    }

    /// Blocks on the store.
    pub fn write(&self, plugin: &str, key: &str, record: &PluginRecord) -> Result<(), String> {
        validate([plugin, key])?;
        let value = serde_json::to_string(record).map_err(|e| e.to_string())?;
        if value.len() > MAX_RECORD_BYTES {
            return Err(TOO_LARGE.into());
        }
        self.with_lease(|guard| {
            guard
                .store()
                .plugin_state_put(guard.lease(), plugin, key, &value)
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::StateDir;
    use crate::session_lock::claim;

    const PLUGIN: &str = "owner";
    const KEY: &str = "record";

    #[test]
    fn stale_lease_and_retired_runtime_cannot_replace_plugin_record() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let id = MakimaId::generate();
        let first = claim(&dir, &id).unwrap().unwrap();
        let stale = PluginSession::new(id, first.publication_guard()).unwrap();
        assert!(PluginSession::new(MakimaId::generate(), first.publication_guard()).is_none());
        assert!(stale.read(PLUGIN, KEY).unwrap().is_none());
        let old = json!({"version": 1, "content": "old"});
        stale.write(PLUGIN, KEY, old.as_object().unwrap()).unwrap();
        first.release().unwrap();
        let second = claim(&dir, &id).unwrap().unwrap();
        let current = PluginSession::new(id, second.publication_guard()).unwrap();
        let new = json!({"version": 1, "content": "new"});
        current
            .write(PLUGIN, KEY, new.as_object().unwrap())
            .unwrap();
        assert_eq!(
            stale.write(PLUGIN, KEY, old.as_object().unwrap()),
            Err(LEASE_LOST.to_owned())
        );
        assert_eq!(current.read(PLUGIN, KEY).unwrap().as_ref(), new.as_object());
        current.retire();
        assert_eq!(
            current.write(PLUGIN, KEY, old.as_object().unwrap()),
            Err(RETIRED.to_owned())
        );
        let reopened = PluginSession::new(id, second.publication_guard()).unwrap();
        assert_eq!(
            reopened.read(PLUGIN, KEY).unwrap().as_ref(),
            new.as_object()
        );
    }

    #[test]
    fn invalid_names_and_oversized_records_are_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let id = MakimaId::generate();
        let lease = claim(&dir, &id).unwrap().unwrap();
        let session = PluginSession::new(id, lease.publication_guard()).unwrap();
        let big = json!({"content": "x".repeat(MAX_RECORD_BYTES)});

        assert_eq!(session.read("..", KEY), Err(INVALID_NAME.to_owned()));
        assert_eq!(
            session.write(PLUGIN, KEY, big.as_object().unwrap()),
            Err(TOO_LARGE.to_owned())
        );
    }
}
