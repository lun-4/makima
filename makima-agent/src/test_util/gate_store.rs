use std::cell::Cell;
use std::sync::{Arc, Mutex};

use event_listener::EventListener;
use makima_domain::LockExt;
use makima_storage::session_lock::LockBeat;
use makima_storage::sessions::SessionSummary;
use makima_storage::store::{
    AppendAck, CwdKey, HistoryEntry, JournalHead, LeaseToken, ListFilter, NewSession, RecordIn,
    RecordPage, Setting, Store, StoreError, StoreStatus, TrustedFolder,
};

pub const STORE_CALL_ON_FORBIDDEN_THREAD: &str =
    "store call on a thread that must never block on the store";

thread_local! {
    static FORBIDDEN: Cell<bool> = const { Cell::new(false) };
}

/// Marks the current thread, such as a UI or executor thread, as one where
/// any `GateStore` call panics, until the guard drops. Guards nest.
pub struct ForbidStoreCalls {
    was_forbidden: bool,
}

impl ForbidStoreCalls {
    pub fn on_this_thread() -> Self {
        Self {
            was_forbidden: FORBIDDEN.replace(true),
        }
    }
}

impl Drop for ForbidStoreCalls {
    fn drop(&mut self) {
        FORBIDDEN.set(self.was_forbidden);
    }
}

/// A journal, lease or plugin-state call the gate sees before the wrapped
/// store does.
pub enum GateCall<'a> {
    Head,
    Publish(&'a [RecordIn]),
    Append(&'a [RecordIn]),
    /// A lease claim on the session with this id.
    Claim(&'a str),
    /// A heartbeat of a lease on the session with this id.
    Heartbeat(&'a str),
    /// A plugin-state read, write or delete.
    PluginState,
}

type Gate = Box<dyn FnMut(GateCall<'_>) -> Result<(), StoreError> + Send>;
type AfterGate = Box<dyn FnMut() -> Result<(), StoreError> + Send>;

/// Wraps a store and runs every journal call and lease claim through a gate
/// first, which can block on a channel, fail the call, or let it through.
/// Calls run one at a time through the gate. Every call panics on a thread marked with
/// `ForbidStoreCalls`.
pub struct GateStore {
    inner: Arc<dyn Store>,
    gate: Mutex<Gate>,
    after_append: Mutex<Option<AfterGate>>,
    max_write_bytes: usize,
}

impl GateStore {
    pub fn new(
        inner: Arc<dyn Store>,
        gate: impl FnMut(GateCall<'_>) -> Result<(), StoreError> + Send + 'static,
    ) -> Self {
        Self {
            max_write_bytes: inner.max_write_bytes(),
            inner,
            gate: Mutex::new(Box::new(gate)),
            after_append: Mutex::new(None),
        }
    }

    /// Reports `limit` in place of the wrapped store's. The gate still has to
    /// refuse what is over it.
    pub fn with_max_write_bytes(mut self, limit: usize) -> Self {
        self.max_write_bytes = limit;
        self
    }

    /// Runs `after` once an append committed in the wrapped store; an error
    /// it returns replaces the ack, as when a reply is lost after a commit.
    pub fn after_append(
        self,
        after: impl FnMut() -> Result<(), StoreError> + Send + 'static,
    ) -> Self {
        *self.after_append.lock_unpoisoned() = Some(Box::new(after));
        self
    }

    fn pass(&self, call: GateCall<'_>) -> Result<(), StoreError> {
        check_thread();
        (self.gate.lock_unpoisoned())(call)
    }
}

impl Store for GateStore {
    fn publish_session(
        &self,
        lease: &LeaseToken,
        head: NewSession,
        staged: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        self.pass(GateCall::Publish(&records))?;
        self.inner.publish_session(lease, head, staged, records)
    }

    fn append(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        self.pass(GateCall::Append(&records))?;
        let ack = self.inner.append(lease, session_id, base_ord, records)?;
        if let Some(after) = self.after_append.lock_unpoisoned().as_mut() {
            after()?;
        }
        Ok(ack)
    }

    fn max_write_bytes(&self) -> usize {
        self.max_write_bytes
    }

    fn publish_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        check_thread();
        self.inner
            .publish_stage(lease, session_id, base_ord, records)
    }

    fn rewrite_legacy_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        check_thread();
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
        check_thread();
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
        check_thread();
        self.inner.records(session_id, after_ord, limit_bytes)
    }

    fn list(&self, filter: &ListFilter) -> Result<Vec<SessionSummary>, StoreError> {
        check_thread();
        self.inner.list(filter)
    }

    fn latest(&self, cwd: &CwdKey) -> Result<Option<String>, StoreError> {
        check_thread();
        self.inner.latest(cwd)
    }

    fn delete_session(&self, session_id: &str, own: Option<&LeaseToken>) -> Result<(), StoreError> {
        check_thread();
        self.inner.delete_session(session_id, own)
    }

    fn claim(
        &self,
        session_id: &str,
        pid: u32,
        previous: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, StoreError> {
        self.pass(GateCall::Claim(session_id))?;
        self.inner.claim(session_id, pid, previous)
    }

    fn heartbeat(&self, lease: &LeaseToken) -> Result<LockBeat, StoreError> {
        self.pass(GateCall::Heartbeat(&lease.session_id))?;
        self.inner.heartbeat(lease)
    }

    fn release(&self, lease: &LeaseToken) -> Result<(), StoreError> {
        check_thread();
        self.inner.release(lease)
    }

    fn open_elsewhere(
        &self,
        session_id: &str,
        own: Option<&LeaseToken>,
    ) -> Result<bool, StoreError> {
        check_thread();
        self.inner.open_elsewhere(session_id, own)
    }

    fn settings(&self, keys: &[String]) -> Result<Vec<Setting>, StoreError> {
        check_thread();
        self.inner.settings(keys)
    }

    fn put_settings(&self, expected: &[Setting], writes: &[Setting]) -> Result<bool, StoreError> {
        check_thread();
        self.inner.put_settings(expected, writes)
    }

    fn push_recent_model(&self, model: &str, max: usize) -> Result<Vec<String>, StoreError> {
        check_thread();
        self.inner.push_recent_model(model, max)
    }

    fn recent_models(&self, limit: usize) -> Result<Vec<String>, StoreError> {
        check_thread();
        self.inner.recent_models(limit)
    }

    fn push_input_history(&self, entry: &str, cap: usize) -> Result<u64, StoreError> {
        check_thread();
        self.inner.push_input_history(entry, cap)
    }

    fn input_history(&self, limit: usize) -> Result<Vec<HistoryEntry>, StoreError> {
        check_thread();
        self.inner.input_history(limit)
    }

    fn remove_input_history(&self, id: u64) -> Result<bool, StoreError> {
        check_thread();
        self.inner.remove_input_history(id)
    }

    fn trusted_folders(&self) -> Result<Vec<TrustedFolder>, StoreError> {
        check_thread();
        self.inner.trusted_folders()
    }

    fn trust_folder(&self, path: &str, files: &[String]) -> Result<bool, StoreError> {
        check_thread();
        self.inner.trust_folder(path, files)
    }

    fn cover_trusted_file(&self, path: &str, file: &str) -> Result<bool, StoreError> {
        check_thread();
        self.inner.cover_trusted_file(path, file)
    }

    fn reject_folder(&self, path: &str) -> Result<bool, StoreError> {
        check_thread();
        self.inner.reject_folder(path)
    }

    fn forget_folder(&self, candidates: &[String]) -> Result<bool, StoreError> {
        check_thread();
        self.inner.forget_folder(candidates)
    }

    fn plugin_state_get(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<Option<String>, StoreError> {
        self.pass(GateCall::PluginState)?;
        self.inner.plugin_state_get(lease, plugin, key)
    }

    fn plugin_state_put(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
        value: &str,
    ) -> Result<(), StoreError> {
        self.pass(GateCall::PluginState)?;
        self.inner.plugin_state_put(lease, plugin, key, value)
    }

    fn plugin_state_delete(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<(), StoreError> {
        self.pass(GateCall::PluginState)?;
        self.inner.plugin_state_delete(lease, plugin, key)
    }

    fn status(&self) -> StoreStatus {
        self.inner.status()
    }

    fn subscribe_status(&self) -> EventListener {
        self.inner.subscribe_status()
    }
}

fn check_thread() {
    assert!(!FORBIDDEN.get(), "{STORE_CALL_ON_FORBIDDEN_THREAD}");
}
