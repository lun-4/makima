//! The `Store` contract against a `RemoteStore` talking to an in-process
//! server on loopback. Every call runs on smol's blocking pool, the way
//! callers inside the app reach the store.

use std::sync::Arc;
use std::thread::{self, JoinHandle};

use event_listener::EventListener;
use makima_storage::store::clock::Clock;
use makima_storage::store::contract::ContractStore;
use makima_storage::store::{
    AppendAck, CwdKey, HistoryEntry, JournalHead, LeaseToken, ListFilter, LockBeat, NewSession,
    RecordIn, RecordPage, SessionSummary, Setting, SqliteStore, Store, StoreError, StoreStatus,
    TrustedFolder,
};
use makima_store_remote::protocol::{STORE_PATH, generate_token};
use makima_store_remote::{RemoteStore, Server};
use smol::channel::{self, Sender};
use smol::net::TcpListener;
use tempfile::TempDir;

const LOOPBACK: &str = "127.0.0.1:0";

/// Stops the server and joins its thread before the state dir goes away.
struct RunningServer {
    stop: Sender<()>,
    thread: Option<JoinHandle<()>>,
    _dir: TempDir,
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        self.stop.close();
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}

fn remote_store(clock: Clock) -> ContractStore {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SqliteStore::open_with_clock(dir.path(), clock).unwrap());
    let listener = smol::block_on(TcpListener::bind(LOOPBACK)).unwrap();
    let url = format!("ws://{}{STORE_PATH}", listener.local_addr().unwrap());
    let token = generate_token();
    let (stop, stopped) = channel::bounded::<()>(1);
    let server = Server::new(store, token.clone());
    let thread = thread::spawn(move || {
        smol::block_on(server.serve(&listener, async move {
            stopped.recv().await.ok();
        }))
        .unwrap();
    });
    let client = RemoteStore::connect(&url, &token).unwrap();
    ContractStore {
        store: Arc::new(Unblocked(Arc::new(client))),
        root: dir.path().to_path_buf(),
        keep: Box::new(RunningServer {
            stop,
            thread: Some(thread),
            _dir: dir,
        }),
    }
}

makima_storage::store_contract_tests!(remote_store);

/// Sends every call through `smol::unblock` from inside `smol::block_on`.
struct Unblocked(Arc<RemoteStore>);

impl Unblocked {
    fn run<T: Send + 'static>(&self, call: impl FnOnce(&RemoteStore) -> T + Send + 'static) -> T {
        let store = Arc::clone(&self.0);
        smol::block_on(async move { smol::unblock(move || call(&store)).await })
    }
}

impl Store for Unblocked {
    fn publish_session(
        &self,
        lease: &LeaseToken,
        head: NewSession,
        staged: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        let lease = lease.clone();
        self.run(move |store| store.publish_session(&lease, head, staged, records))
    }

    fn append(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        let (lease, session_id) = (lease.clone(), session_id.to_owned());
        self.run(move |store| store.append(&lease, &session_id, base_ord, records))
    }

    fn publish_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        let (lease, session_id) = (lease.clone(), session_id.to_owned());
        self.run(move |store| store.publish_stage(&lease, &session_id, base_ord, records))
    }

    fn rewrite_legacy_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        let (lease, session_id) = (lease.clone(), session_id.to_owned());
        self.run(move |store| store.rewrite_legacy_stage(&lease, &session_id, base_ord, records))
    }

    fn rewrite_legacy_commit(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        expected_log_version: u32,
        expected_next_ord: u64,
        staged_count: u64,
    ) -> Result<AppendAck, StoreError> {
        let (lease, session_id) = (lease.clone(), session_id.to_owned());
        self.run(move |store| {
            store.rewrite_legacy_commit(
                &lease,
                &session_id,
                expected_log_version,
                expected_next_ord,
                staged_count,
            )
        })
    }

    fn journal_head(&self, session_id: &str) -> Result<Option<JournalHead>, StoreError> {
        let session_id = session_id.to_owned();
        self.run(move |store| store.journal_head(&session_id))
    }

    fn records(
        &self,
        session_id: &str,
        after_ord: Option<u64>,
        limit_bytes: usize,
    ) -> Result<RecordPage, StoreError> {
        let session_id = session_id.to_owned();
        self.run(move |store| store.records(&session_id, after_ord, limit_bytes))
    }

    fn list(&self, filter: &ListFilter) -> Result<Vec<SessionSummary>, StoreError> {
        let filter = filter.clone();
        self.run(move |store| store.list(&filter))
    }

    fn latest(&self, cwd: &CwdKey) -> Result<Option<String>, StoreError> {
        let cwd = cwd.clone();
        self.run(move |store| store.latest(&cwd))
    }

    fn schema_version(&self) -> Result<u32, StoreError> {
        self.run(|store| store.schema_version())
    }

    fn delete_session(&self, session_id: &str, own: Option<&LeaseToken>) -> Result<(), StoreError> {
        let (session_id, own) = (session_id.to_owned(), own.cloned());
        self.run(move |store| store.delete_session(&session_id, own.as_ref()))
    }

    fn claim(
        &self,
        session_id: &str,
        pid: u32,
        previous: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, StoreError> {
        let (session_id, previous) = (session_id.to_owned(), previous.cloned());
        self.run(move |store| store.claim(&session_id, pid, previous.as_ref()))
    }

    fn heartbeat(&self, lease: &LeaseToken) -> Result<LockBeat, StoreError> {
        let lease = lease.clone();
        self.run(move |store| store.heartbeat(&lease))
    }

    fn release(&self, lease: &LeaseToken) -> Result<(), StoreError> {
        let lease = lease.clone();
        self.run(move |store| store.release(&lease))
    }

    fn open_elsewhere(
        &self,
        session_id: &str,
        own: Option<&LeaseToken>,
    ) -> Result<bool, StoreError> {
        let (session_id, own) = (session_id.to_owned(), own.cloned());
        self.run(move |store| store.open_elsewhere(&session_id, own.as_ref()))
    }

    fn settings(&self, keys: &[String]) -> Result<Vec<Setting>, StoreError> {
        let keys = keys.to_vec();
        self.run(move |store| store.settings(&keys))
    }

    fn put_settings(&self, expected: &[Setting], writes: &[Setting]) -> Result<bool, StoreError> {
        let (expected, writes) = (expected.to_vec(), writes.to_vec());
        self.run(move |store| store.put_settings(&expected, &writes))
    }

    fn push_recent_model(&self, model: &str, max: usize) -> Result<Vec<String>, StoreError> {
        let model = model.to_owned();
        self.run(move |store| store.push_recent_model(&model, max))
    }

    fn recent_models(&self, limit: usize) -> Result<Vec<String>, StoreError> {
        self.run(move |store| store.recent_models(limit))
    }

    fn push_input_history(&self, entry: &str, cap: usize) -> Result<u64, StoreError> {
        let entry = entry.to_owned();
        self.run(move |store| store.push_input_history(&entry, cap))
    }

    fn input_history(&self, limit: usize) -> Result<Vec<HistoryEntry>, StoreError> {
        self.run(move |store| store.input_history(limit))
    }

    fn remove_input_history(&self, id: u64) -> Result<bool, StoreError> {
        self.run(move |store| store.remove_input_history(id))
    }

    fn trusted_folders(&self) -> Result<Vec<TrustedFolder>, StoreError> {
        self.run(|store| store.trusted_folders())
    }

    fn trust_folder(&self, path: &str, files: &[String]) -> Result<bool, StoreError> {
        let (path, files) = (path.to_owned(), files.to_vec());
        self.run(move |store| store.trust_folder(&path, &files))
    }

    fn cover_trusted_file(&self, path: &str, file: &str) -> Result<bool, StoreError> {
        let (path, file) = (path.to_owned(), file.to_owned());
        self.run(move |store| store.cover_trusted_file(&path, &file))
    }

    fn reject_folder(&self, path: &str) -> Result<bool, StoreError> {
        let path = path.to_owned();
        self.run(move |store| store.reject_folder(&path))
    }

    fn forget_folder(&self, candidates: &[String]) -> Result<bool, StoreError> {
        let candidates = candidates.to_vec();
        self.run(move |store| store.forget_folder(&candidates))
    }

    fn plugin_state_get(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<Option<String>, StoreError> {
        let (lease, plugin, key) = (lease.clone(), plugin.to_owned(), key.to_owned());
        self.run(move |store| store.plugin_state_get(&lease, &plugin, &key))
    }

    fn plugin_state_put(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
        value: &str,
    ) -> Result<(), StoreError> {
        let (lease, plugin, key, value) = (
            lease.clone(),
            plugin.to_owned(),
            key.to_owned(),
            value.to_owned(),
        );
        self.run(move |store| store.plugin_state_put(&lease, &plugin, &key, &value))
    }

    fn plugin_state_delete(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<(), StoreError> {
        let (lease, plugin, key) = (lease.clone(), plugin.to_owned(), key.to_owned());
        self.run(move |store| store.plugin_state_delete(&lease, &plugin, &key))
    }

    fn status(&self) -> StoreStatus {
        self.0.status()
    }

    fn subscribe_status(&self) -> EventListener {
        self.0.subscribe_status()
    }
}
