mod checkpoints;
mod gate_store;

pub use checkpoints::Checkpoints;
pub use gate_store::{ForbidStoreCalls, GateCall, GateStore, STORE_CALL_ON_FORBIDDEN_THREAD};

use crate::CompactionOutcome;
use crate::{
    ActorBackend, AgentInput, BackendResult, TurnContext, WorkKind,
    actor::{ActorHistory, AdmissionPreparation, PreparedReadiness},
    agent::TurnSetup,
    journal::{JournalMessage, SessionJournal},
    session::writer::{SessionWriter, StoredSession},
};
use makima_providers::provider::BoxFuture;
use makima_storage::store::{SqliteStore, Store, StoreError};
use serde_json::Value;
#[cfg(any(unix, all(test, windows)))]
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
#[cfg(unix)]
use std::{ffi::CString, os::unix::ffi::OsStrExt};

/// Bounds a wait only a stuck test exceeds; generous so a loaded runner cannot
/// trip it.
pub const HANG_GUARD: Duration = Duration::from_secs(30);
/// A 1x1 PNG in base64. A request leaves out images that do not decode.
pub const TINY_PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYIIA";
const UNEXPECTED_OPERATION: &str = "unexpected work in MockBackend";
#[cfg(unix)]
const FIFO_MODE: libc::mode_t = 0o600;

/// A writer for `session` on a fresh store under `root`, whose journal calls
/// all pass through `gate` first.
pub fn gated_writer(
    root: &Path,
    session: &StoredSession,
    gate: impl FnMut(GateCall<'_>) -> Result<(), StoreError> + Send + 'static,
) -> (SessionWriter, Arc<GateStore>) {
    let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(root).expect("open test store"));
    let store = Arc::new(GateStore::new(inner, gate));
    let writer = SessionWriter::with_store(Arc::clone(&store) as Arc<dyn Store>, session);
    (writer, store)
}

/// The records `store` holds for `session` past its first `skip`, decoded.
pub fn stored_records(store: &dyn Store, session: &StoredSession, skip: usize) -> Vec<Value> {
    store
        .load_all(&session.id.to_string())
        .expect("load stored records")
        .iter()
        .skip(skip)
        .map(|record| serde_json::from_str(&record.payload).expect("stored record is JSON"))
        .collect()
}

/// Every record of {journal} as a client that subscribes now reads it.
pub fn replayed_records(journal: &Arc<SessionJournal>) -> Vec<String> {
    let mut records = Vec::new();
    let mut keep = |message: JournalMessage| match message {
        JournalMessage::Stored { record, .. } => records.push(record),
        JournalMessage::Live(record) => {
            records.push(serde_json::to_string(&*record).expect("a record encodes"));
        }
        JournalMessage::Start { .. }
        | JournalMessage::CaughtUp(_)
        | JournalMessage::Saved { .. } => {}
    };
    let mut live = smol::block_on(journal.subscribe(None, &(), &mut keep)).expect("subscribed");
    while let Some(message) = live.try_next() {
        keep(message);
    }
    records
}

/// Create a FIFO at {path}. rustix has no `mkfifoat` on Apple targets.
#[cfg(unix)]
pub fn make_fifo(path: &Path) -> io::Result<()> {
    let path = CString::new(path.as_os_str().as_bytes())?;
    // SAFETY: `path` is a valid NUL-terminated string that outlives the call.
    if unsafe { libc::mkfifo(path.as_ptr(), FIFO_MODE) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(all(test, windows))]
pub(crate) fn test_symlink(
    link: impl FnOnce(&Path, &Path) -> io::Result<()>,
    target: &Path,
    path: &Path,
) -> bool {
    const ERROR_PRIVILEGE_NOT_HELD: i32 = 1314;
    match link(target, path) {
        Ok(()) => true,
        Err(error) if error.raw_os_error() == Some(ERROR_PRIVILEGE_NOT_HELD) => {
            eprintln!("skipping symlink assertions: {error}");
            false
        }
        Err(error) => panic!("could not create test symlink {path:?}: {error}"),
    }
}

/// Poll state that has no notification API. The timeout only guards against hangs.
pub async fn poll_until<T>(timeout: Duration, mut probe: impl FnMut() -> Option<T>) -> Option<T> {
    futures_lite::future::or(
        async {
            loop {
                if let Some(value) = probe() {
                    return Some(value);
                }
                smol::future::yield_now().await;
            }
        },
        async {
            smol::Timer::after(timeout).await;
            None
        },
    )
    .await
}

type MockTurn = dyn for<'a> FnMut(
        ActorHistory<'a>,
        TurnContext,
        AgentInput,
        WorkKind,
    ) -> BoxFuture<'a, BackendResult>
    + Send;

/// A fixture backend with an optional scripted turn and admission setup.
/// Unexpected work panics unless the fixture opts into no-op controls.
pub struct MockBackend {
    turn: Option<Box<MockTurn>>,
    setup: Option<TurnSetup>,
    noop_compact: bool,
    hold_input: bool,
}

impl MockBackend {
    pub const STRICT: Self = Self {
        turn: None,
        setup: None,
        noop_compact: false,
        hold_input: false,
    };

    pub fn with_turn(
        mut self,
        turn: impl for<'a> FnMut(
            ActorHistory<'a>,
            TurnContext,
            AgentInput,
            WorkKind,
        ) -> BoxFuture<'a, BackendResult>
        + Send
        + 'static,
    ) -> Self {
        self.turn = Some(Box::new(turn));
        self
    }

    pub fn with_setup(mut self, setup: TurnSetup) -> Self {
        self.setup = Some(setup);
        self
    }

    pub fn with_noop_compact(mut self) -> Self {
        self.noop_compact = true;
        self
    }

    /// Holds queued input after a failed turn, as the TUI does.
    pub fn with_input_hold(mut self) -> Self {
        self.hold_input = true;
        self
    }
}

impl ActorBackend for MockBackend {
    fn hold_input_after_failure(&self) -> bool {
        self.hold_input
    }

    fn admission_preparation(&self) -> Option<AdmissionPreparation> {
        self.setup.clone().map(TurnSetup::preparation)
    }

    fn prepared_readiness(&self) -> Option<PreparedReadiness> {
        self.setup.as_ref().map(|_| TurnSetup::readiness())
    }

    fn run_turn<'a>(
        &'a mut self,
        history: ActorHistory<'a>,
        context: TurnContext,
        input: AgentInput,
        work: WorkKind,
    ) -> BoxFuture<'a, BackendResult> {
        match &mut self.turn {
            Some(turn) => turn(history, context, input, work),
            None => Box::pin(async { panic!("{UNEXPECTED_OPERATION}: turn") }),
        }
    }

    fn run_compact<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, BackendResult> {
        let enabled = self.noop_compact;
        Box::pin(async move {
            assert!(enabled, "{UNEXPECTED_OPERATION}: compact");
            BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
        })
    }
}
