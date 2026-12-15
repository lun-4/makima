use std::sync::{Arc, Mutex};

use event_listener::EventListener;
use makima_domain::LockExt;
use makima_storage::session_lock::LockBeat;
use makima_storage::sessions::SessionSummary;
use makima_storage::store::{
    AppendAck, CwdKey, JournalHead, LeaseToken, ListFilter, NewSession, RecordIn, RecordPage,
    Setting, Store, StoreError, StoreStatus, TrustedFolder,
};

/// A journal call the gate sees before the wrapped store does.
pub enum GateCall<'a> {
    Head,
    Publish(&'a [RecordIn]),
    Append(&'a [RecordIn]),
}

type Gate = Box<dyn FnMut(GateCall<'_>) -> Result<(), StoreError> + Send>;

/// Wraps a store and runs every journal call through a gate first, which can
/// block on a channel, fail the call, or let it through. Calls run one at a
/// time through the gate.
pub struct GateStore {
    inner: Arc<dyn Store>,
    gate: Mutex<Gate>,
}

impl GateStore {
    pub fn new(
        inner: Arc<dyn Store>,
        gate: impl FnMut(GateCall<'_>) -> Result<(), StoreError> + Send + 'static,
    ) -> Self {
        Self {
            inner,
            gate: Mutex::new(Box::new(gate)),
        }
    }

    fn pass(&self, call: GateCall<'_>) -> Result<(), StoreError> {
        (self.gate.lock_unpoisoned())(call)
    }
}

impl Store for GateStore {
    fn publish_session(
        &self,
        lease: &LeaseToken,
        head: NewSession,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        self.pass(GateCall::Publish(&records))?;
        self.inner.publish_session(lease, head, records)
    }

    fn append(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        self.pass(GateCall::Append(&records))?;
        self.inner.append(lease, session_id, base_ord, records)
    }

    fn rewrite_legacy_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        self.inner
            .rewrite_legacy_stage(lease, session_id, base_ord, records)
    }

    fn rewrite_legacy_commit(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        expected_log_version: u32,
        expected_next_ord: u64,
        staged_count: u64,
    ) -> Result<AppendAck, StoreError> {
        self.inner.rewrite_legacy_commit(
            lease,
            session_id,
            expected_log_version,
            expected_next_ord,
            staged_count,
        )
    }

    fn journal_head(&self, session_id: &str) -> Result<Option<JournalHead>, StoreError> {
        self.pass(GateCall::Head)?;
        self.inner.journal_head(session_id)
    }

    fn records(
        &self,
        session_id: &str,
        after_ord: Option<u64>,
        limit_bytes: usize,
    ) -> Result<RecordPage, StoreError> {
        self.inner.records(session_id, after_ord, limit_bytes)
    }

    fn list(&self, filter: &ListFilter) -> Result<Vec<SessionSummary>, StoreError> {
        self.inner.list(filter)
    }

    fn latest(&self, cwd: &CwdKey) -> Result<Option<String>, StoreError> {
        self.inner.latest(cwd)
    }

    fn delete_session(&self, session_id: &str, own: Option<&LeaseToken>) -> Result<(), StoreError> {
        self.inner.delete_session(session_id, own)
    }

    fn claim(
        &self,
        session_id: &str,
        pid: u32,
        previous: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, StoreError> {
        self.inner.claim(session_id, pid, previous)
    }

    fn heartbeat(&self, lease: &LeaseToken) -> Result<LockBeat, StoreError> {
        self.inner.heartbeat(lease)
    }

    fn release(&self, lease: &LeaseToken) -> Result<(), StoreError> {
        self.inner.release(lease)
    }

    fn open_elsewhere(
        &self,
        session_id: &str,
        own: Option<&LeaseToken>,
    ) -> Result<bool, StoreError> {
        self.inner.open_elsewhere(session_id, own)
    }

    fn settings(&self, keys: &[String]) -> Result<Vec<Setting>, StoreError> {
        self.inner.settings(keys)
    }

    fn put_settings(&self, expected: &[Setting], writes: &[Setting]) -> Result<bool, StoreError> {
        self.inner.put_settings(expected, writes)
    }

    fn push_recent_model(&self, model: &str, max: usize) -> Result<Vec<String>, StoreError> {
        self.inner.push_recent_model(model, max)
    }

    fn recent_models(&self, limit: usize) -> Result<Vec<String>, StoreError> {
        self.inner.recent_models(limit)
    }

    fn push_input_history(&self, entry: &str, cap: usize) -> Result<(), StoreError> {
        self.inner.push_input_history(entry, cap)
    }

    fn input_history(&self, limit: usize) -> Result<Vec<String>, StoreError> {
        self.inner.input_history(limit)
    }

    fn trusted_folders(&self) -> Result<Vec<TrustedFolder>, StoreError> {
        self.inner.trusted_folders()
    }

    fn trust_folder(&self, path: &str, files: &[String]) -> Result<bool, StoreError> {
        self.inner.trust_folder(path, files)
    }

    fn cover_trusted_file(&self, path: &str, file: &str) -> Result<bool, StoreError> {
        self.inner.cover_trusted_file(path, file)
    }

    fn reject_folder(&self, path: &str) -> Result<bool, StoreError> {
        self.inner.reject_folder(path)
    }

    fn forget_folder(&self, candidates: &[String]) -> Result<bool, StoreError> {
        self.inner.forget_folder(candidates)
    }

    fn plugin_state_get(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<Option<String>, StoreError> {
        self.inner.plugin_state_get(lease, plugin, key)
    }

    fn plugin_state_put(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
        value: &str,
    ) -> Result<(), StoreError> {
        self.inner.plugin_state_put(lease, plugin, key, value)
    }

    fn plugin_state_delete(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<(), StoreError> {
        self.inner.plugin_state_delete(lease, plugin, key)
    }

    fn status(&self) -> StoreStatus {
        self.inner.status()
    }

    fn subscribe_status(&self) -> EventListener {
        self.inner.subscribe_status()
    }
}
