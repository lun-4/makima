//! The one handle on a store that the rest of the process gets. What is behind
//! it can change while everybody goes on with the handle they have.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use event_listener::{Event, EventListener};
use makima_domain::LockExt;

use super::{
    AppendAck, CwdKey, JournalHead, LeaseToken, ListFilter, LockBeat, NewSession, RecordIn,
    RecordPage, SessionSummary, Setting, Store, StoreError, StoreStatus, TrustedFolder,
};

/// Every call counts while it runs, so [`Self::hold`] knows when nothing is on
/// its way to the old store any more.
pub struct SwapStore {
    calls: Mutex<Calls>,
    turned: Condvar,
    /// Fires for the store behind this, and when that changes.
    status: Arc<Event>,
    /// Brings the changes of the store behind this, once somebody asked.
    following: Mutex<Option<smol::Task<()>>>,
}

struct Calls {
    store: Arc<dyn Store>,
    running: usize,
    held: bool,
}

/// No call reaches a store until this is dropped. They wait, and then go to
/// the store that is there by then.
pub struct StoreHold<'a>(&'a SwapStore);

struct Running<'a>(&'a SwapStore);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.calls.lock_unpoisoned().running -= 1;
        self.0.turned.notify_all();
    }
}

impl SwapStore {
    pub(super) fn new(store: Arc<dyn Store>) -> Self {
        let calls = Calls {
            store,
            running: 0,
            held: false,
        };
        Self {
            calls: Mutex::new(calls),
            turned: Condvar::new(),
            status: Arc::default(),
            following: Mutex::default(),
        }
    }

    /// Has every call from here on wait, once those that run are done. `None`
    /// when they take longer than {limit}, or somebody else holds it.
    pub fn hold(&self, limit: Duration) -> Option<StoreHold<'_>> {
        let deadline = Instant::now() + limit;
        let mut calls = self.calls.lock_unpoisoned();
        if calls.held {
            return None;
        }
        calls.held = true;
        let hold = StoreHold(self);
        while calls.running > 0 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                drop(calls);
                return None;
            }
            calls = self.wait(calls, left);
        }
        drop(calls);
        Some(hold)
    }

    fn wait<'a>(&self, calls: MutexGuard<'a, Calls>, limit: Duration) -> MutexGuard<'a, Calls> {
        self.turned
            .wait_timeout(calls, limit)
            .unwrap_or_else(PoisonError::into_inner)
            .0
    }

    fn call<T>(&self, call: impl FnOnce(&dyn Store) -> T) -> T {
        let mut calls = self
            .turned
            .wait_while(self.calls.lock_unpoisoned(), |calls| calls.held)
            .unwrap_or_else(PoisonError::into_inner);
        calls.running += 1;
        let store = Arc::clone(&calls.store);
        drop(calls);
        let _running = Running(self);
        call(&*store)
    }

    fn current(&self) -> Arc<dyn Store> {
        Arc::clone(&self.calls.lock_unpoisoned().store)
    }

    fn follow(&self, store: &Arc<dyn Store>) -> smol::Task<()> {
        smol::spawn(follow(Arc::downgrade(store), Arc::clone(&self.status)))
    }
}

/// Fires {status} whenever that of {store} changes.
async fn follow(store: Weak<dyn Store>, status: Arc<Event>) {
    while let Some(changed) = store.upgrade().map(|store| store.subscribe_status()) {
        // Also for what changed since the last time.
        status.notify(usize::MAX);
        changed.await;
    }
}

impl StoreHold<'_> {
    /// The store that calls went to so far.
    pub fn store(&self) -> Arc<dyn Store> {
        self.0.current()
    }

    /// Has the calls that wait, and every later one, go to {store}. Returns
    /// the one before.
    pub fn swap(&self, store: Arc<dyn Store>) -> Arc<dyn Store> {
        if let Some(following) = &mut *self.0.following.lock_unpoisoned() {
            *following = self.0.follow(&store);
        }
        let old = std::mem::replace(&mut self.0.calls.lock_unpoisoned().store, store);
        self.0.status.notify(usize::MAX);
        old
    }
}

impl Drop for StoreHold<'_> {
    fn drop(&mut self) {
        self.0.calls.lock_unpoisoned().held = false;
        self.0.turned.notify_all();
    }
}

macro_rules! pass_on {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $ok:ty;)*) => {
        $(fn $name(&self, $($arg: $ty),*) -> Result<$ok, StoreError> {
            self.call(|store| store.$name($($arg),*))
        })*
    };
}

impl Store for SwapStore {
    pass_on! {
        publish_session(lease: &LeaseToken, head: NewSession, records: Vec<RecordIn>) -> AppendAck;
        publish_stage(lease: &LeaseToken, session_id: &str, base_ord: u64, records: Vec<RecordIn>) -> ();
        append(lease: &LeaseToken, session_id: &str, base_ord: u64, records: Vec<RecordIn>) -> AppendAck;
        rewrite_legacy_stage(lease: &LeaseToken, session_id: &str, base_ord: u64, records: Vec<RecordIn>) -> ();
        rewrite_legacy_commit(lease: &LeaseToken, session_id: &str, expected_log_version: u32, expected_next_ord: u64, staged_count: u64) -> AppendAck;
        journal_head(session_id: &str) -> Option<JournalHead>;
        records(session_id: &str, after_ord: Option<u64>, limit_bytes: usize) -> RecordPage;
        list(filter: &ListFilter) -> Vec<SessionSummary>;
        latest(cwd: &CwdKey) -> Option<String>;
        schema_version() -> u32;
        delete_session(session_id: &str, own: Option<&LeaseToken>) -> ();
        claim(session_id: &str, pid: u32, previous: Option<&LeaseToken>) -> Option<LeaseToken>;
        heartbeat(lease: &LeaseToken) -> LockBeat;
        release(lease: &LeaseToken) -> ();
        open_elsewhere(session_id: &str, own: Option<&LeaseToken>) -> bool;
        settings(keys: &[String]) -> Vec<Setting>;
        put_settings(expected: &[Setting], writes: &[Setting]) -> bool;
        push_recent_model(model: &str, max: usize) -> Vec<String>;
        recent_models(limit: usize) -> Vec<String>;
        push_input_history(entry: &str, cap: usize) -> ();
        input_history(limit: usize) -> Vec<String>;
        trusted_folders() -> Vec<TrustedFolder>;
        trust_folder(path: &str, files: &[String]) -> bool;
        cover_trusted_file(path: &str, file: &str) -> bool;
        reject_folder(path: &str) -> bool;
        forget_folder(candidates: &[String]) -> bool;
        plugin_state_get(lease: &LeaseToken, plugin: &str, key: &str) -> Option<String>;
        plugin_state_put(lease: &LeaseToken, plugin: &str, key: &str, value: &str) -> ();
        plugin_state_delete(lease: &LeaseToken, plugin: &str, key: &str) -> ();
    }

    fn status(&self) -> StoreStatus {
        self.current().status()
    }

    fn subscribe_status(&self) -> EventListener {
        let changed = self.status.listen();
        let mut following = self.following.lock_unpoisoned();
        if following.is_none() {
            *following = Some(self.follow(&self.current()));
        }
        changed
    }

    fn refusal(&self) -> Option<String> {
        self.current().refusal()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;

    use event_listener::Listener;

    use super::*;
    use crate::store::SqliteStore;
    use crate::store::fault::FaultStore;

    const HANG_GUARD: Duration = Duration::from_secs(30);
    const MODEL: &str = "a/model";

    fn store() -> (tempfile::TempDir, Arc<dyn Store>) {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(dir.path()).unwrap();
        (dir, Arc::new(store))
    }

    fn recent(store: &dyn Store) -> Vec<String> {
        store.recent_models(1).unwrap()
    }

    #[test]
    fn calls_wait_for_the_hold_and_go_to_the_new_store() {
        let ((_a, old), (_b, new)) = (store(), store());
        let swap = Arc::new(SwapStore::new(Arc::clone(&old)));
        let hold = swap.hold(HANG_GUARD).unwrap();
        assert!(swap.hold(HANG_GUARD).is_none(), "one at a time");
        let (starting, started) = mpsc::channel();
        let writing = thread::spawn({
            let swap = Arc::clone(&swap);
            move || {
                starting.send(()).unwrap();
                swap.push_recent_model(MODEL, 1).unwrap();
            }
        });
        started.recv_timeout(HANG_GUARD).unwrap();
        assert!(Arc::ptr_eq(&hold.store(), &old));
        assert!(Arc::ptr_eq(&hold.swap(Arc::clone(&new)), &old));
        assert!(!writing.is_finished());
        assert!(recent(&*new).is_empty());
        drop(hold);
        writing.join().unwrap();
        assert!(recent(&*old).is_empty());
        assert_eq!(recent(&*new), [MODEL]);
    }

    #[test]
    fn a_hold_waits_for_the_calls_that_run() {
        let (_dir, old) = store();
        let swap = Arc::new(SwapStore::new(old));
        let (entered, running) = mpsc::channel();
        let (finish, finished) = mpsc::channel::<()>();
        let call = thread::spawn({
            let swap = Arc::clone(&swap);
            move || {
                swap.call(|_| {
                    entered.send(()).unwrap();
                    finished.recv().unwrap();
                });
            }
        });
        running.recv_timeout(HANG_GUARD).unwrap();
        assert!(swap.hold(Duration::ZERO).is_none());
        assert_eq!(swap.recent_models(1).unwrap(), [""; 0], "given up again");
        finish.send(()).unwrap();
        assert!(swap.hold(HANG_GUARD).is_some());
        call.join().unwrap();
    }

    #[test]
    fn a_swap_is_news_to_whoever_follows_the_status() {
        let ((_a, old), (_b, new)) = (store(), store());
        let new = Arc::new(FaultStore::new(new));
        let swap = SwapStore::new(old);
        let changed = swap.subscribe_status();
        let hold = swap.hold(HANG_GUARD).unwrap();
        hold.swap(Arc::clone(&new) as Arc<dyn Store>);
        drop(hold);
        assert!(changed.wait_timeout(HANG_GUARD).is_some());
        let disconnected = StoreStatus::Disconnected { since_ms: 1 };
        let deadline = Instant::now() + HANG_GUARD;
        new.set_status(Some(disconnected));
        while swap.status() != disconnected {
            assert!(swap.subscribe_status().wait_deadline(deadline).is_some());
        }
    }
}
