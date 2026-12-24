use std::cell::Cell;
use std::sync::{Arc, Mutex};

use event_listener::EventListener;
use makima_domain::LockExt;
use makima_storage::session_lock::LockBeat;
use makima_storage::store::{
    AppendAck, JournalHead, LeaseToken, NewSession, RecordIn, Store, StoreError, StoreStatus,
};
use makima_storage::store_methods;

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

macro_rules! ungated {
    ($($kind:ident $name:ident $args:tt -> $ok:ty;)*) => {
        $(ungated_method! { $name $args -> $ok })*
    };
}

/// The calls with a [`GateCall`] are written out below.
macro_rules! ungated_method {
    (publish_session $($rest:tt)*) => {};
    (append $($rest:tt)*) => {};
    (journal_head $($rest:tt)*) => {};
    (claim $($rest:tt)*) => {};
    (heartbeat $($rest:tt)*) => {};
    (plugin_state_get $($rest:tt)*) => {};
    (plugin_state_put $($rest:tt)*) => {};
    (plugin_state_delete $($rest:tt)*) => {};
    ($name:ident ($($arg:ident: $ty:ty),*) -> $ok:ty) => {
        fn $name(&self, $($arg: $ty),*) -> Result<$ok, StoreError> {
            check_thread();
            self.inner.$name($($arg),*)
        }
    };
}

impl Store for GateStore {
    store_methods!(ungated);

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

    fn journal_head(&self, session_id: &str) -> Result<Option<JournalHead>, StoreError> {
        self.pass(GateCall::Head)?;
        self.inner.journal_head(session_id)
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
