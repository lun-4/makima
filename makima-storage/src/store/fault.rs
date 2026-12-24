//! A test [`Store`] that delegates to a real one and fails reads or writes on
//! demand, for callers that must handle a busy, unreachable or broken store.

use std::sync::{Arc, Mutex};

use event_listener::{Event, EventListener};
use makima_domain::LockExt;

use super::{
    AppendAck, CwdKey, HistoryEntry, JournalHead, LeaseToken, ListFilter, LockBeat, NewSession,
    RecordIn, RecordPage, SessionSummary, Setting, Store, StoreError, StoreStatus, TrustedFolder,
};

pub struct FaultStore {
    inner: Arc<dyn Store>,
    reads: Mutex<Option<StoreError>>,
    writes: Mutex<Option<StoreError>>,
    status: Mutex<Option<StoreStatus>>,
    refusal: Mutex<Option<String>>,
    status_changed: Event,
}

impl FaultStore {
    pub fn new(inner: Arc<dyn Store>) -> Self {
        Self {
            inner,
            reads: Mutex::default(),
            writes: Mutex::default(),
            status: Mutex::default(),
            refusal: Mutex::default(),
            status_changed: Event::new(),
        }
    }

    /// Reports `status` and notifies subscribers; `None` reports the inner
    /// store's status again. Only these changes notify.
    pub fn set_status(&self, status: Option<StoreStatus>) {
        *self.status.lock_unpoisoned() = status;
        self.status_changed.notify(usize::MAX);
    }

    /// Reports `refusal` and notifies subscribers.
    pub fn set_refusal(&self, refusal: Option<String>) {
        *self.refusal.lock_unpoisoned() = refusal;
        self.status_changed.notify(usize::MAX);
    }

    /// Every later read fails with `error`; `None` heals them.
    pub fn fail_reads(&self, error: Option<StoreError>) {
        *self.reads.lock_unpoisoned() = error;
    }

    /// Every later write fails with `error`; `None` heals them.
    pub fn fail_writes(&self, error: Option<StoreError>) {
        *self.writes.lock_unpoisoned() = error;
    }

    fn read(&self) -> Result<&dyn Store, StoreError> {
        match self.reads.lock_unpoisoned().clone() {
            Some(error) => Err(error),
            None => Ok(self.inner.as_ref()),
        }
    }

    fn write(&self) -> Result<&dyn Store, StoreError> {
        match self.writes.lock_unpoisoned().clone() {
            Some(error) => Err(error),
            None => Ok(self.inner.as_ref()),
        }
    }
}

impl Store for FaultStore {
    fn publish_session(
        &self,
        lease: &LeaseToken,
        head: NewSession,
        staged: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        self.write()?.publish_session(lease, head, staged, records)
    }

    fn append(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        self.write()?.append(lease, session_id, base_ord, records)
    }

    fn publish_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        self.write()?
            .publish_stage(lease, session_id, base_ord, records)
    }

    fn rewrite_legacy_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        self.write()?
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
        self.write()?.rewrite_legacy_commit(
            lease,
            session_id,
            expected_log_version,
            expected_next_ord,
            staged_count,
        )
    }

    fn journal_head(&self, session_id: &str) -> Result<Option<JournalHead>, StoreError> {
        self.read()?.journal_head(session_id)
    }

    fn records(
        &self,
        session_id: &str,
        after_ord: Option<u64>,
        limit_bytes: usize,
    ) -> Result<RecordPage, StoreError> {
        self.read()?.records(session_id, after_ord, limit_bytes)
    }

    fn list(&self, filter: &ListFilter) -> Result<Vec<SessionSummary>, StoreError> {
        self.read()?.list(filter)
    }

    fn latest(&self, cwd: &CwdKey) -> Result<Option<String>, StoreError> {
        self.read()?.latest(cwd)
    }

    fn delete_session(&self, session_id: &str, own: Option<&LeaseToken>) -> Result<(), StoreError> {
        self.write()?.delete_session(session_id, own)
    }

    fn claim(
        &self,
        session_id: &str,
        pid: u32,
        previous: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, StoreError> {
        self.write()?.claim(session_id, pid, previous)
    }

    fn heartbeat(&self, lease: &LeaseToken) -> Result<LockBeat, StoreError> {
        self.write()?.heartbeat(lease)
    }

    fn release(&self, lease: &LeaseToken) -> Result<(), StoreError> {
        self.write()?.release(lease)
    }

    fn open_elsewhere(
        &self,
        session_id: &str,
        own: Option<&LeaseToken>,
    ) -> Result<bool, StoreError> {
        self.read()?.open_elsewhere(session_id, own)
    }

    fn settings(&self, keys: &[String]) -> Result<Vec<Setting>, StoreError> {
        self.read()?.settings(keys)
    }

    fn put_settings(&self, expected: &[Setting], writes: &[Setting]) -> Result<bool, StoreError> {
        self.write()?.put_settings(expected, writes)
    }

    fn push_recent_model(&self, model: &str, max: usize) -> Result<Vec<String>, StoreError> {
        self.write()?.push_recent_model(model, max)
    }

    fn recent_models(&self, limit: usize) -> Result<Vec<String>, StoreError> {
        self.read()?.recent_models(limit)
    }

    fn push_input_history(&self, entry: &str, cap: usize) -> Result<u64, StoreError> {
        self.write()?.push_input_history(entry, cap)
    }

    fn input_history(&self, limit: usize) -> Result<Vec<HistoryEntry>, StoreError> {
        self.read()?.input_history(limit)
    }

    fn remove_input_history(&self, id: u64) -> Result<bool, StoreError> {
        self.write()?.remove_input_history(id)
    }

    fn trusted_folders(&self) -> Result<Vec<TrustedFolder>, StoreError> {
        self.read()?.trusted_folders()
    }

    fn trust_folder(&self, path: &str, files: &[String]) -> Result<bool, StoreError> {
        self.write()?.trust_folder(path, files)
    }

    fn cover_trusted_file(&self, path: &str, file: &str) -> Result<bool, StoreError> {
        self.write()?.cover_trusted_file(path, file)
    }

    fn reject_folder(&self, path: &str) -> Result<bool, StoreError> {
        self.write()?.reject_folder(path)
    }

    fn forget_folder(&self, candidates: &[String]) -> Result<bool, StoreError> {
        self.write()?.forget_folder(candidates)
    }

    fn plugin_state_get(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<Option<String>, StoreError> {
        self.read()?.plugin_state_get(lease, plugin, key)
    }

    fn plugin_state_put(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
        value: &str,
    ) -> Result<(), StoreError> {
        self.write()?.plugin_state_put(lease, plugin, key, value)
    }

    fn plugin_state_delete(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<(), StoreError> {
        self.write()?.plugin_state_delete(lease, plugin, key)
    }

    fn status(&self) -> StoreStatus {
        self.status
            .lock_unpoisoned()
            .unwrap_or_else(|| self.inner.status())
    }

    fn refusal(&self) -> Option<String> {
        self.refusal.lock_unpoisoned().clone()
    }

    fn subscribe_status(&self) -> EventListener {
        self.status_changed.listen()
    }
}
