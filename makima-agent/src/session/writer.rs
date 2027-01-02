//! Ordered, retrying durability queue for one session journal in the store.
//!
//! One actor per session sends one batch at a time and awaits it before the
//! next, so records land in enqueue order. A batch is encoded once and the
//! identical records are re-sent until the store acknowledges them: appends
//! are idempotent, so a retry after an unknown outcome cannot duplicate them.

mod oversize;

use crate::{ToolOutput, journal::SessionJournal};
use event_listener::EventListener;
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_providers::{Message, TokenUsage, json_len};
use makima_storage::{
    StateDir, StorageError,
    paths::canonicalize_clean,
    session_lock::{self, ClaimedSessionLock, SessionPublicationGuard},
    sessions::{
        Session, SessionError, SessionRecord, append_record, initialize_session, journal_records,
    },
    store::{
        AppendAck as StoreAck, JournalHead, LeaseToken, RecordIn, Store, StoreError, StoreStatus,
        WRITE_BATCH_BYTES,
    },
};
use serde_json::Value;
use std::{
    collections::{HashMap, VecDeque},
    fmt::Display,
    future::{self, Future},
    mem,
    path::PathBuf,
    pin::{Pin, pin},
    process, slice,
    sync::{Arc, LazyLock, Mutex, MutexGuard, Weak},
    task::{Context, Poll},
    thread,
    time::{Duration, Instant},
};
use tracing::warn;

use self::oversize::fit_records;
pub(crate) use self::oversize::payload_len;

#[cfg(not(test))]
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
/// Retries in this crate's tests run past the attempt limit within moments.
#[cfg(test)]
const INITIAL_BACKOFF: Duration = Duration::from_millis(1);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
/// Failures initialization may meet before the writer gives up. An
/// unreachable store does not count: its writes stay queued until it comes
/// back. Plain appends retry forever.
const MAX_INITIALIZE_ATTEMPTS: u32 = 5;
/// Attempts of an atomic write whose outcome stays unknown, because the
/// journal head cannot be read either, before it fails.
const MAX_UNKNOWN_ATOMIC_ATTEMPTS: u32 = 5;
const OUTCOME_UNKNOWN: &str = "its outcome is unknown";
const STALL_WARNING_AFTER: Duration = Duration::from_secs(10);
const CLOSED: &str = "session writer closed";
const ABANDONED: &str = "what is not saved yet is lost when makima exits";
const PANICKED: &str = "session writer stopped unexpectedly";
const STALLED: &str = "the store has not confirmed a write";
const SEQUENCE_EXHAUSTED: &str = "session sequence exhausted";
const DELETED: &str = "the session was deleted";
const FORK_NEEDS_APPEND_FORK: &str = "fork records require append_fork";
const APPEND_FORK_NEEDS_FORK: &str = "append_fork requires a fork record";

type WriterKey = (PathBuf, MakimaId);

static WRITERS: LazyLock<Mutex<HashMap<WriterKey, SessionWriter>>> = LazyLock::new(Mutex::default);

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("session {session_id} was not saved: {message}")]
pub struct WriterError {
    pub session_id: MakimaId,
    pub message: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendAck {
    pub next_ord: u64,
    pub next_seq: u64,
}

#[derive(Clone, Debug, Default)]
pub struct WriterStatus {
    pub unsaved_records: usize,
    pub error: Option<WriterError>,
    /// A store call is under way that takes too long, and may never return.
    pub is_stalled: bool,
}

type ReceiptFuture = Pin<Box<dyn Future<Output = Result<AppendAck, WriterError>> + Send>>;
type Reply = flume::Sender<Result<AppendAck, WriterError>>;

pub struct Receipt(ReceiptFuture);

impl Future for Receipt {
    type Output = Result<AppendAck, WriterError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

struct Request {
    payload: Payload,
    guard: Option<SessionPublicationGuard>,
    reply: Reply,
    /// How long the request can wait for others to be written with. `None` for
    /// one that cannot, which also ends the wait of those before it.
    due: Option<Instant>,
}

enum Payload {
    Close,
    /// Answered once every request before it is saved, or the writer stops.
    Settle,
    /// Like `Settle`, but records before it that can wait still do.
    Mark,
    /// Like `Settle`, but a write before it that failed answers it too, although it is retried.
    Drain,
    Records(Vec<Record>),
    Fork(Box<Record>),
    Recovery(Vec<Record>),
    AgentRevision(Box<Record>),
}

impl Payload {
    fn count(&self) -> usize {
        match self {
            Self::Close | Self::Settle | Self::Mark | Self::Drain => 0,
            Self::Records(records) | Self::Recovery(records) => records.len(),
            Self::Fork(_) | Self::AgentRevision(_) => 1,
        }
    }

    fn is_atomic(&self) -> bool {
        matches!(
            self,
            Self::Fork(_) | Self::Recovery(_) | Self::AgentRevision(_)
        )
    }
}

pub type StoredSession = Session<Message, TokenUsage, ToolOutput>;
pub type Record = SessionRecord<Message, TokenUsage, ToolOutput>;

struct WriterHandle {
    session_id: MakimaId,
    store: Arc<dyn Store>,
    tx: flume::Sender<Request>,
    status: Arc<Mutex<WriterStatus>>,
    journals: Arc<Mutex<Vec<Weak<SessionJournal>>>>,
    publication_guard: Mutex<Option<SessionPublicationGuard>>,
}

#[derive(Clone)]
pub struct SessionWriter(Arc<WriterHandle>);

/// Where a writer's batches go. `state` names the state dir whose held
/// leases an unleased writer may write under.
struct Target {
    store: Arc<dyn Store>,
    state: Option<StateDir>,
    session: StoredSession,
}

impl SessionWriter {
    pub fn session_id(&self) -> MakimaId {
        self.0.session_id
    }

    /// A writer without its own lease writes under the one this process holds
    /// on the session, or else takes a lease for each write alone.
    pub fn open_session(state: &StateDir, session: &StoredSession) -> Result<Self, WriterError> {
        Self::open_initialized(state, session, None)
    }

    pub fn open_leased(
        state: &StateDir,
        session: &StoredSession,
        lease: &mut ClaimedSessionLock,
    ) -> Result<Self, WriterError> {
        Self::open_initialized(state, session, Some(lease))
    }

    fn open_initialized(
        state: &StateDir,
        session: &StoredSession,
        lease: Option<&mut ClaimedSessionLock>,
    ) -> Result<Self, WriterError> {
        let store = state
            .store()
            .map_err(|error| writer_error(session.id, error))?;
        let key = writer_key(state, session.id);
        let guard = lease.as_deref().map(ClaimedSessionLock::publication_guard);
        let mut writers = WRITERS.lock_unpoisoned();
        if let Some(writer) = writers.get(&key)
            && (guard.is_none() || *writer.0.publication_guard.lock_unpoisoned() == guard)
        {
            return Ok(writer.clone());
        }
        let writer = Self::spawn(
            STALL_WARNING_AFTER,
            INITIAL_BACKOFF,
            Target {
                store,
                state: Some(state.clone()),
                session: session.clone(),
            },
        );
        writer.bind_publication_guard(guard);
        writers.insert(key.clone(), writer.clone());
        if let Some(lease) = lease {
            let leased_writer = writer.clone();
            lease.on_release(move || evict(&key, &leased_writer));
        }
        Ok(writer)
    }

    /// A writer on `store` alone, outside the per-state-dir registry.
    #[cfg(debug_assertions)]
    pub fn with_store(store: Arc<dyn Store>, session: &StoredSession) -> Self {
        Self::spawn(
            STALL_WARNING_AFTER,
            INITIAL_BACKOFF,
            Target {
                store,
                state: None,
                session: session.clone(),
            },
        )
    }

    /// Like [`Self::with_store`], and gives up on a store call sooner.
    #[cfg(test)]
    pub(crate) fn with_stall_after(
        store: Arc<dyn Store>,
        session: &StoredSession,
        stall_after: Duration,
    ) -> Self {
        Self::spawn(
            stall_after,
            INITIAL_BACKOFF,
            Target {
                store,
                state: None,
                session: session.clone(),
            },
        )
    }

    fn spawn(stall_after: Duration, initial_backoff: Duration, target: Target) -> Self {
        let (writer, actor) = Self::unstarted(stall_after, initial_backoff, &target);
        thread::spawn(move || smol::block_on(actor.run(target.session)));
        writer
    }

    fn unstarted(
        stall_after: Duration,
        initial_backoff: Duration,
        target: &Target,
    ) -> (Self, Actor) {
        let session_id = target.session.id;
        let (tx, rx) = flume::unbounded();
        let status = Arc::new(Mutex::new(WriterStatus::default()));
        let journals = Arc::new(Mutex::new(Vec::new()));
        let actor = Actor {
            session_id,
            stall_after,
            initial_backoff,
            store: Arc::clone(&target.store),
            state: target.state.clone(),
            rx,
            status: Arc::clone(&status),
            journals: Arc::clone(&journals),
            pending: VecDeque::new(),
            next_ord: 0,
            next_seq: 0,
            head_unknown: false,
        };
        let writer = Self(Arc::new(WriterHandle {
            session_id,
            store: Arc::clone(&target.store),
            tx,
            status,
            journals,
            publication_guard: Mutex::new(None),
        }));
        (writer, actor)
    }

    pub fn bind_publication_guard(&self, guard: Option<SessionPublicationGuard>) {
        *self.0.publication_guard.lock_unpoisoned() = guard;
    }

    /// Enqueues immediately, even when the returned receipt is not polled.
    pub fn append(&self, records: Vec<Record>) -> Receipt {
        self.enqueue(Payload::Records(records), None)
    }

    /// Like [`Self::append`] for records that can wait for company until {due}.
    /// Whatever is queued behind them takes them along.
    pub(crate) fn append_by(&self, records: Vec<Record>, due: Instant) -> Receipt {
        self.enqueue_by(Payload::Records(records), None, Some(due))
    }

    pub(crate) fn append_fork(&self, record: Record) -> Receipt {
        self.enqueue(Payload::Fork(Box::new(record)), None)
    }

    pub(crate) fn append_agent_revision(&self, record: Record) -> Receipt {
        self.enqueue(Payload::AgentRevision(Box::new(record)), None)
    }

    pub(crate) fn append_recovery(
        &self,
        records: Vec<Record>,
        guard: SessionPublicationGuard,
    ) -> Receipt {
        self.enqueue(Payload::Recovery(records), Some(guard))
    }

    /// Discards unsaved records and stops this writer. Use only before deletion.
    pub fn close(&self) -> Receipt {
        self.enqueue(Payload::Close, None)
    }

    /// Resolves once every record queued before it is saved, and fails only
    /// once the writer gave up or closed. Unlike a drain, a failed write that
    /// is still being retried does not answer it.
    pub async fn settle(&self) -> Result<(), WriterError> {
        self.mark().await.map(drop)
    }

    /// Tells whether every record queued before it is saved, or that it is not for now.
    pub(crate) fn drained(&self) -> Receipt {
        self.enqueue(Payload::Drain, None)
    }

    /// A [`settle`](Self::settle) queued at once, which answers the ord of the
    /// first record queued after it.
    pub(crate) fn mark(&self) -> Receipt {
        self.enqueue(Payload::Settle, None)
    }

    /// Like [`Self::mark`], for who asks after every record: it hurries none.
    pub(crate) fn mark_in_passing(&self) -> Receipt {
        self.enqueue(Payload::Mark, None)
    }

    /// Answers whether a handle to this writer is left, without being one.
    #[cfg(debug_assertions)]
    pub fn liveness(&self) -> impl Fn() -> bool + use<> {
        let handle = Arc::downgrade(&self.0);
        move || handle.strong_count() > 0
    }

    #[cfg(debug_assertions)]
    pub fn append_owned(&self, records: Vec<Record>, guard: SessionPublicationGuard) -> Receipt {
        self.enqueue(Payload::Records(records), Some(guard))
    }

    fn enqueue(&self, payload: Payload, guard: Option<SessionPublicationGuard>) -> Receipt {
        self.enqueue_by(payload, guard, None)
    }

    fn enqueue_by(
        &self,
        payload: Payload,
        guard: Option<SessionPublicationGuard>,
        due: Option<Instant>,
    ) -> Receipt {
        let guard = guard.or_else(|| self.0.publication_guard.lock_unpoisoned().clone());
        let (reply, response) = flume::bounded(1);
        let count = payload.count();
        let mut status = self.0.status.lock_unpoisoned();
        status.unsaved_records += count;
        let sent = self.0.tx.send(Request {
            payload,
            guard,
            reply,
            due,
        });
        if sent.is_err() {
            status.unsaved_records -= count;
        }
        drop(status);
        let session_id = self.0.session_id;
        Receipt(Box::pin(async move {
            sent.map_err(|_| writer_error(session_id, CLOSED))?;
            response
                .recv_async()
                .await
                .unwrap_or_else(|_| Err(writer_error(session_id, CLOSED)))
        }))
    }

    pub fn attach_journal(&self, journal: &Arc<SessionJournal>) {
        let mut journals = self.0.journals.lock_unpoisoned();
        journals.clear();
        journals.push(Arc::downgrade(journal));
        drop(journals);
        journal.set_writer_error(self.status().error.map(|error| error.to_string()));
    }

    pub(crate) fn journals(&self) -> Vec<Arc<SessionJournal>> {
        self.0
            .journals
            .lock_unpoisoned()
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }

    pub(crate) fn store(&self) -> Arc<dyn Store> {
        Arc::clone(&self.0.store)
    }

    pub fn status(&self) -> WriterStatus {
        self.0.status.lock_unpoisoned().clone()
    }
}

fn writer_error(session_id: MakimaId, error: impl ToString) -> WriterError {
    WriterError {
        session_id,
        message: error.to_string().into(),
    }
}

/// How a failed store call is retried.
#[derive(PartialEq, Eq)]
enum Failure {
    /// The store could not be reached, did not answer or stayed locked:
    /// retried forever.
    Unreachable,
    /// Plain appends retry it forever; it counts toward
    /// `MAX_INITIALIZE_ATTEMPTS`. An atomic write fails at once unless the
    /// journal head shows it committed; while the head cannot be read it
    /// retries, up to `MAX_UNKNOWN_ATOMIC_ATTEMPTS`.
    Transient,
    /// Another owner took the session, the journal moved underneath, or the
    /// store refuses even what is left of a record.
    Terminal,
    /// The session no longer exists: what it still holds can never land.
    Deleted,
}

fn failure(error: &SessionError) -> Failure {
    if error.is_not_found() {
        return Failure::Deleted;
    }
    error.store().map_or(Failure::Transient, store_failure)
}

fn store_failure(error: &StoreError) -> Failure {
    if error.is_passing() {
        return Failure::Unreachable;
    }
    match error {
        StoreError::LeaseLost { .. }
        | StoreError::AppendConflict { .. }
        | StoreError::TooLarge { .. } => Failure::Terminal,
        _ => Failure::Transient,
    }
}

/// Runs `write` under `lease`, else the lease this process holds on the
/// session, else a lease taken for this write alone. Blocks on the store.
fn with_lease<T>(
    store: &dyn Store,
    state: Option<&StateDir>,
    session_id: MakimaId,
    lease: Option<&LeaseToken>,
    write: impl FnOnce(&LeaseToken) -> Result<T, SessionError>,
) -> Result<T, SessionError> {
    if let Some(lease) = lease {
        return write(lease);
    }
    if let Some(held) = state.and_then(|state| session_lock::held(state, &session_id)) {
        return write(&held);
    }
    let transient = store
        .claim(&session_id.to_string(), process::id(), None)?
        .ok_or(StoreError::OpenElsewhere)?;
    let result = write(&transient);
    if let Err(error) = store.release(&transient) {
        warn!(%session_id, %error, "transient session lease release failed; it lapses on its own");
    }
    result
}

fn encode_record(record: &Record, seq: &mut u64, encoded: &mut Vec<u8>) -> Result<(), String> {
    let mut record = serde_json::to_value(record).map_err(|error| error.to_string())?;
    if record["t"] == "agent"
        && let Some(object) = record.as_object_mut()
        && let Some(journal_seq) = object.remove("seq")
    {
        object.insert("journal_seq".into(), journal_seq);
    }
    record["seq"] = Value::from(*seq);
    *seq = seq.checked_add(1).ok_or(SEQUENCE_EXHAUSTED)?;
    append_record(encoded, &record).map_err(|error| error.to_string())
}

/// Encodes `records` from `seq`, which advances only when all of them encode.
fn encode_payload(records: &[Record], fork: bool, seq: &mut u64) -> Result<Vec<u8>, String> {
    let mut candidate = *seq;
    let mut encoded = Vec::new();
    for record in records {
        match (fork, matches!(record, Record::Fork { .. })) {
            (false, true) => return Err(FORK_NEEDS_APPEND_FORK.into()),
            (true, false) => return Err(APPEND_FORK_NEEDS_FORK.into()),
            _ => encode_record(record, &mut candidate, &mut encoded)?,
        }
    }
    *seq = candidate;
    Ok(encoded)
}

enum Landed {
    Committed(StoreAck),
    /// With the journal head, when the session still exists.
    Missing(Option<JournalHead>),
    /// Only a retry of the identical append can tell.
    Unknown,
}

/// How sending one chunk of a batch ended.
enum Written {
    Committed(StoreAck),
    /// Too large together, which says nothing about each record alone.
    Refused(Vec<RecordIn>),
    /// The batch ended without it; false once the writer stopped too.
    Ended(bool),
}

/// Splits `records` into runs of at most `WRITE_BATCH_BYTES`; a larger
/// record goes alone.
fn chunked(records: Vec<RecordIn>) -> Vec<Vec<RecordIn>> {
    let mut chunks: Vec<Vec<RecordIn>> = Vec::new();
    let mut bytes = 0;
    for record in records {
        let size = record.payload.len();
        match chunks.last_mut() {
            Some(chunk) if bytes + size <= WRITE_BATCH_BYTES => chunk.push(record),
            _ => {
                chunks.push(vec![record]);
                bytes = 0;
            }
        }
        bytes += size;
    }
    chunks
}

/// Whether the journal holds exactly `expected` from `base_ord`. Blocks on
/// the store.
fn stored_from(
    store: &dyn Store,
    session_id: &str,
    base_ord: u64,
    expected: &[String],
) -> Result<bool, StoreError> {
    let limit = expected.iter().map(String::len).sum();
    let mut after = base_ord.checked_sub(1);
    let mut stored = Vec::with_capacity(expected.len());
    while stored.len() < expected.len() {
        let page = store.records(session_id, after, limit)?;
        stored.extend(page.records.into_iter().map(|record| record.payload));
        match page.next_after {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    stored.truncate(expected.len());
    Ok(stored == expected)
}

/// One store write: the records of one or more requests, encoded once.
struct Batch {
    atomic: bool,
    lease: Option<LeaseToken>,
    records: Vec<RecordIn>,
    count: usize,
    replies: Vec<Reply>,
}

struct Actor {
    session_id: MakimaId,
    stall_after: Duration,
    initial_backoff: Duration,
    store: Arc<dyn Store>,
    state: Option<StateDir>,
    rx: flume::Receiver<Request>,
    status: Arc<Mutex<WriterStatus>>,
    journals: Arc<Mutex<Vec<Weak<SessionJournal>>>>,
    pending: VecDeque<Request>,
    next_ord: u64,
    next_seq: u64,
    /// An atomic write failed without its outcome known, so the journal head
    /// is read again before the next batch is encoded.
    head_unknown: bool,
}

impl Actor {
    async fn run(mut self, session: StoredSession) {
        if !session.checkpoint_required() && !self.wait_for_records().await {
            return;
        }
        if !self.initialize(session).await {
            return;
        }
        loop {
            if !self.receive().await {
                return;
            }
            if self.head_unknown && !self.resync().await {
                return;
            }
            if let Some(batch) = self.next_batch()
                && !self.write(batch).await
            {
                return;
            }
        }
    }

    /// Answers requests that write nothing until one does, so a new session
    /// reaches the store with its first records. False once the writer closed.
    async fn wait_for_records(&mut self) -> bool {
        while self.receive().await {
            if self
                .pending
                .iter()
                .any(|request| request.payload.is_atomic() || request.payload.count() > 0)
            {
                return true;
            }
            for request in self.pending.drain(..) {
                let _ = request.reply.send(Ok(AppendAck {
                    next_ord: self.next_ord,
                    next_seq: self.next_seq,
                }));
            }
        }
        false
    }

    /// Waits for work and takes everything queued. False once the writer
    /// closed or every handle is gone.
    async fn receive(&mut self) -> bool {
        if self.pending.is_empty() {
            match self.rx.recv_async().await {
                Ok(request) => self.pending.push_back(request),
                Err(_) => return false,
            }
        }
        self.pending.extend(self.rx.try_iter());
        while let Some(due) = self.can_wait_until()
            && let Some(request) = self.request_before(due).await
        {
            self.pending.push_back(request);
            self.pending.extend(self.rx.try_iter());
        }
        !self.close_if_requested()
    }

    /// When the first of the queued requests is due. `None` when one of them
    /// cannot wait, as that is less than any time. A mark can wait only for the
    /// records before it.
    fn can_wait_until(&self) -> Option<Instant> {
        let is_mark = |request: &&Request| matches!(request.payload, Payload::Mark);
        if self.pending.front().is_some_and(|first| is_mark(&first)) {
            return None;
        }
        let others = self.pending.iter().filter(|request| !is_mark(request));
        others.map(|request| request.due).min().flatten()
    }

    /// The next request, if one comes before {due}.
    async fn request_before(&self, due: Instant) -> Option<Request> {
        let request = async { self.rx.recv_async().await.ok() };
        smol::future::or(request, async {
            smol::Timer::at(due).await;
            None
        })
        .await
    }

    /// A close discards whatever is still queued, wherever it sits.
    fn close_if_requested(&mut self) -> bool {
        let Some(index) = self
            .pending
            .iter()
            .position(|request| matches!(request.payload, Payload::Close))
        else {
            return false;
        };
        let close = self.pending.remove(index).expect("close request");
        self.disconnect().unsaved_records = 0;
        let _ = close.reply.send(Ok(AppendAck {
            next_ord: self.next_ord,
            next_seq: self.next_seq,
        }));
        true
    }

    /// Drops every queued request and refuses new ones. Both happen under the
    /// lock `enqueue` sends under: flume keeps what is sent between a drain and
    /// a disconnect, and nobody would ever answer it.
    fn disconnect(&mut self) -> MutexGuard<'_, WriterStatus> {
        self.pending.clear();
        let rx = mem::replace(&mut self.rx, flume::bounded(0).1);
        let status = self.status.lock_unpoisoned();
        drop(rx.drain());
        drop(rx);
        status
    }

    /// Publishes the session, or upgrades its legacy journal, and learns the
    /// journal head. False when the writer closed or gave up meanwhile.
    async fn initialize(&mut self, session: StoredSession) -> bool {
        let session = Arc::new(session);
        let mut attempts = 0;
        let mut backoff = self.initial_backoff;
        let mut ordinary_error: Option<WriterError> = None;
        loop {
            if !self.receive().await {
                return false;
            }
            if let Some(error) = &ordinary_error {
                self.fail_atomic(error);
            }
            let lease = self
                .pending
                .iter()
                .find_map(|request| request.guard.as_ref().map(|guard| guard.lease().clone()));
            let status_changed = self.store.subscribe_status();
            let (store, state, session, id) = (
                Arc::clone(&self.store),
                self.state.clone(),
                Arc::clone(&session),
                self.session_id,
            );
            let result = self
                .stalled(smol::unblock(move || {
                    with_lease(&*store, state.as_ref(), id, lease.as_ref(), |lease| {
                        initialize_session(&*store, lease, &session, |record| {
                            fit_records(id, slice::from_mut(record), store.max_write_bytes())
                        })
                    })
                }))
                .await;
            let error = match result {
                Ok(StoreAck { next_ord, next_seq }) => {
                    self.next_ord = next_ord;
                    self.next_seq = next_seq;
                    return true;
                }
                Err(error) => error,
            };
            let kind = failure(&error);
            if kind != Failure::Unreachable {
                attempts += 1;
            }
            if matches!(kind, Failure::Terminal | Failure::Deleted)
                || attempts == MAX_INITIALIZE_ATTEMPTS
            {
                let error = self.abandon(format!("{error}; gave up after {attempts} attempts"));
                self.refuse(error, false).await;
                return false;
            }
            let error = writer_error(self.session_id, error);
            self.report(Some(error.clone()));
            if !self.answer_waiting(&error) {
                return false;
            }
            self.fail_atomic(&error);
            if !self.pending.is_empty() {
                warn!(session_id = %self.session_id, %error, "session initialization failed; retrying retained records");
                ordinary_error = Some(error);
                let unreachable = kind == Failure::Unreachable;
                self.back_off(backoff, status_changed, unreachable, None)
                    .await;
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        }
    }

    /// Takes the next batch off the queue: one atomic request, or the
    /// consecutive plain appends under the same lease that fit in
    /// `WRITE_BATCH_BYTES`, so one store call stays small after an outage.
    fn next_batch(&mut self) -> Option<Batch> {
        let Request {
            payload,
            guard,
            reply,
            ..
        } = self.pending.pop_front()?;
        if let Payload::Settle | Payload::Mark = payload {
            let _ = reply.send(Ok(AppendAck {
                next_ord: self.next_ord,
                next_seq: self.next_seq,
            }));
            return None;
        }
        let lease = guard.map(|guard| guard.lease().clone());
        let count = payload.count();
        let atomic = payload.is_atomic();
        let mut seq = self.next_seq;
        let encoded = match &payload {
            Payload::Close | Payload::Settle | Payload::Mark => {
                unreachable!("taken before batching")
            }
            Payload::Drain => Ok(Vec::new()),
            Payload::Records(records) | Payload::Recovery(records) => {
                encode_payload(records, false, &mut seq)
            }
            Payload::Fork(record) => {
                encode_payload(slice::from_ref(record.as_ref()), true, &mut seq)
            }
            Payload::AgentRevision(record) => {
                encode_payload(slice::from_ref(record.as_ref()), false, &mut seq)
            }
        };
        let mut bytes = match encoded {
            Ok(bytes) => bytes,
            Err(error) => {
                self.reject(count, reply, &error);
                return None;
            }
        };
        let mut count = count;
        let mut replies = vec![reply];
        while !atomic
            && let Some(next) = self.pending.front()
            && let Payload::Records(records) = &next.payload
            && next.guard.as_ref().map(SessionPublicationGuard::lease) == lease.as_ref()
        {
            let mut next_seq = seq;
            let encoded = encode_payload(records, false, &mut next_seq);
            if encoded
                .as_ref()
                .is_ok_and(|more| bytes.len() + more.len() > WRITE_BATCH_BYTES)
            {
                break;
            }
            let Some(Request {
                payload: Payload::Records(records),
                reply,
                ..
            }) = self.pending.pop_front()
            else {
                unreachable!("front is a plain append");
            };
            match encoded {
                Ok(more) => {
                    seq = next_seq;
                    bytes.extend(more);
                    count += records.len();
                    replies.push(reply);
                }
                Err(error) => self.reject(records.len(), reply, &error),
            }
        }
        match self.store_records(&bytes, atomic) {
            Ok(records) => Some(Batch {
                atomic,
                lease,
                records,
                count,
                replies,
            }),
            Err(error) => {
                self.status.lock_unpoisoned().unsaved_records -= count;
                for reply in replies {
                    self.reject(0, reply, &error);
                }
                None
            }
        }
    }

    /// Splits `bytes` into records the store can take. An `atomic` batch has to
    /// fit in one call, any other may go one record at a time.
    fn store_records(&self, bytes: &[u8], atomic: bool) -> Result<Vec<RecordIn>, SessionError> {
        let mut records = journal_records(bytes)?;
        let per_call = if atomic { records.len().max(1) } else { 1 };
        for call in records.chunks_mut(per_call) {
            fit_records(self.session_id, call, self.store.max_write_bytes())?;
        }
        Ok(records)
    }

    fn reject(&self, count: usize, reply: Reply, error: impl ToString) {
        self.status.lock_unpoisoned().unsaved_records -= count;
        let _ = reply.send(Err(writer_error(self.session_id, error)));
    }

    /// Sends `batch` until the store acknowledges it. A plain batch goes in
    /// chunks of at most `WRITE_BATCH_BYTES`, so one large append never
    /// outgrows a store call; an atomic one goes whole. False when the
    /// writer closed or gave up meanwhile.
    async fn write(&mut self, mut batch: Batch) -> bool {
        if batch.records.is_empty() {
            self.acknowledge(batch);
            return true;
        }
        let records = mem::take(&mut batch.records);
        let mut chunks = VecDeque::from(match batch.atomic {
            true => vec![records],
            false => chunked(records),
        });
        while let Some(chunk) = chunks.pop_front() {
            let saved = chunk.len();
            match self.write_chunk(&mut batch, chunk).await {
                Written::Committed(ack) => {
                    self.next_ord = ack.next_ord;
                    self.next_seq = ack.next_seq;
                    batch.count -= saved;
                    self.status.lock_unpoisoned().unsaved_records -= saved;
                }
                Written::Refused(mut first) => {
                    chunks.push_front(first.split_off(saved / 2));
                    chunks.push_front(first);
                }
                Written::Ended(go_on) => return go_on,
            }
        }
        self.acknowledge(batch);
        true
    }

    /// Sends one chunk of `batch` until the store acknowledges it.
    async fn write_chunk(&mut self, batch: &mut Batch, mut chunk: Vec<RecordIn>) -> Written {
        let mut backoff = self.initial_backoff;
        let mut unknown = 0;
        loop {
            let status_changed = self.store.subscribe_status();
            let (store, state, id, base_ord) = (
                Arc::clone(&self.store),
                self.state.clone(),
                self.session_id,
                self.next_ord,
            );
            let (lease, records) = (batch.lease.clone(), chunk.clone());
            let result = self
                .stalled(smol::unblock(move || {
                    with_lease(&*store, state.as_ref(), id, lease.as_ref(), |lease| {
                        Ok(store.append(lease, &id.to_string(), base_ord, records)?)
                    })
                }))
                .await;
            let error = match result {
                Ok(ack) => return Written::Committed(ack),
                Err(error) => error,
            };
            let mut kind = failure(&error);
            if matches!(error.store(), Some(StoreError::TooLarge { .. })) {
                if batch.atomic {
                    return Written::Ended(self.fail_batch(batch, error));
                }
                if chunk.len() > 1 {
                    return Written::Refused(chunk);
                }
                if self.halve(&mut chunk) {
                    warn!(session_id = %self.session_id, %error, "the store refused a record within its limit; saving less of it");
                    continue;
                }
            }
            if batch.atomic && kind == Failure::Transient {
                match self.landed(base_ord, &chunk).await {
                    Landed::Committed(ack) => return Written::Committed(ack),
                    Landed::Missing(head) => {
                        if let Some(head) = head {
                            self.next_ord = head.next_ord;
                            self.next_seq = head.next_seq;
                        }
                        return Written::Ended(self.fail_batch(batch, error));
                    }
                    Landed::Unknown => {
                        unknown += 1;
                        if unknown == MAX_UNKNOWN_ATOMIC_ATTEMPTS {
                            self.head_unknown = true;
                            let error = format!("{error}; {OUTCOME_UNKNOWN}");
                            return Written::Ended(self.fail_batch(batch, error));
                        }
                        kind = Failure::Unreachable;
                    }
                }
            }
            if kind == Failure::Deleted {
                let replies = mem::take(&mut batch.replies);
                self.discard_deleted(batch.count, replies).await;
                return Written::Ended(false);
            }
            if kind == Failure::Terminal {
                let error = self.abandon(&error);
                if batch.atomic {
                    self.status.lock_unpoisoned().unsaved_records -= batch.count;
                }
                for reply in mem::take(&mut batch.replies) {
                    let _ = reply.send(Err(error.clone()));
                }
                self.refuse(error, false).await;
                return Written::Ended(false);
            }
            let error = writer_error(self.session_id, error);
            self.report(Some(error.clone()));
            warn!(session_id = %self.session_id, %error, retained = batch.count, "session has unsaved records; retrying");
            let unreachable = kind == Failure::Unreachable;
            if !self.answer_waiting(&error) {
                return Written::Ended(false);
            }
            if !batch.atomic {
                for reply in mem::take(&mut batch.replies) {
                    let _ = reply.send(Err(error.clone()));
                }
            }
            self.back_off(backoff, status_changed, unreachable, Some(&error))
                .await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
            self.pending.extend(self.rx.try_iter());
            if self.close_if_requested() {
                return Written::Ended(false);
            }
            if !batch.atomic {
                self.fail_atomic(&error);
            }
        }
    }

    /// Cuts `record`, alone in its call, to half its size. False when that is
    /// not possible, so a store that takes nothing at all still ends the writer.
    fn halve(&self, record: &mut [RecordIn]) -> bool {
        let half = json_len(&record) / 2;
        fit_records(self.session_id, record, half).is_ok() && json_len(&record) <= half
    }

    /// Fails every request of the atomic {batch}; the writer goes on.
    fn fail_batch(&self, batch: &mut Batch, error: impl ToString) -> bool {
        let error = writer_error(self.session_id, error);
        self.status.lock_unpoisoned().unsaved_records -= batch.count;
        self.report(Some(error.clone()));
        for reply in mem::take(&mut batch.replies) {
            let _ = reply.send(Err(error.clone()));
        }
        true
    }

    /// Reads the journal head until the store answers, so the next batch is
    /// encoded after whatever an atomic write of unknown outcome left.
    /// Atomic writes queued meanwhile fail at once. False once the writer
    /// closed.
    async fn resync(&mut self) -> bool {
        let mut backoff = self.initial_backoff;
        loop {
            let status_changed = self.store.subscribe_status();
            let (store, id) = (Arc::clone(&self.store), self.session_id.to_string());
            let head = smol::unblock(move || store.journal_head(&id));
            let head = self.stalled(head).await;
            let error = match head {
                Ok(Some(head)) => {
                    self.next_ord = head.next_ord;
                    self.next_seq = head.next_seq;
                    self.head_unknown = false;
                    return true;
                }
                Ok(None) => {
                    self.discard_deleted(0, Vec::new()).await;
                    return false;
                }
                Err(error) => error,
            };
            let unreachable = error.is_passing();
            let error = writer_error(self.session_id, error);
            self.report(Some(error.clone()));
            if !self.answer_waiting(&error) {
                return false;
            }
            self.fail_atomic(&error);
            self.back_off(backoff, status_changed, unreachable, Some(&error))
                .await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
            self.pending.extend(self.rx.try_iter());
            if self.close_if_requested() {
                return false;
            }
        }
    }

    fn acknowledge(&self, batch: Batch) {
        {
            let mut status = self.status.lock_unpoisoned();
            status.unsaved_records -= batch.count;
            status.error = None;
        }
        update_journals(&self.journals, None);
        for reply in batch.replies {
            let _ = reply.send(Ok(AppendAck {
                next_ord: self.next_ord,
                next_seq: self.next_seq,
            }));
        }
    }

    /// Answers the plain requests that arrived before a store call failed with
    /// its {error}, as the retry may never land; their records stay queued.
    /// Runs before the failed requests get their replies, so whoever drains in
    /// answer to one learns how the next attempt ends. False once the writer
    /// closed.
    fn answer_waiting(&mut self, error: &WriterError) -> bool {
        self.pending.extend(self.rx.try_iter());
        if self.close_if_requested() {
            return false;
        }
        for request in &mut self.pending {
            if request.payload.is_atomic()
                || matches!(request.payload, Payload::Settle | Payload::Mark)
            {
                continue;
            }
            let _ = request.reply.try_send(Err(error.clone()));
            request.reply = flume::bounded(1).0;
        }
        true
    }

    /// While plain records wait for a retry, atomic writes queued behind them
    /// fail at once instead of waiting.
    fn fail_atomic(&mut self, error: &WriterError) {
        let status = &self.status;
        self.pending.retain(|request| {
            if !request.payload.is_atomic() {
                return true;
            }
            status.lock_unpoisoned().unsaved_records -= request.payload.count();
            let _ = request.reply.send(Err(error.clone()));
            false
        });
    }

    fn report(&self, error: Option<WriterError>) {
        self.status.lock_unpoisoned().error = error.clone();
        update_journals(&self.journals, error.map(|error| error.to_string()));
    }

    /// Whether a failed atomic append of `records` at `base_ord` committed
    /// anyway, which a transient error can hide: the journal holds exactly
    /// them from `base_ord`, whatever was appended after.
    async fn landed(&self, base_ord: u64, records: &[RecordIn]) -> Landed {
        let (store, id) = (Arc::clone(&self.store), self.session_id.to_string());
        let expected: Vec<String> = records
            .iter()
            .map(|record| record.payload.clone())
            .collect();
        let found = self
            .stalled(smol::unblock(move || {
                let Some(head) = store.journal_head(&id)? else {
                    return Ok((None, false));
                };
                let end = base_ord + expected.len() as u64;
                let stored =
                    head.next_ord >= end && stored_from(&*store, &id, base_ord, &expected)?;
                Ok::<_, StoreError>((Some(head), stored))
            }))
            .await;
        match found {
            Ok((Some(head), true)) => Landed::Committed(StoreAck {
                next_ord: head.next_ord,
                next_seq: head.next_seq,
            }),
            Ok((head, _)) => Landed::Missing(head),
            Err(error) => {
                warn!(session_id = %self.session_id, %error, "journal head unknown after a failed atomic append; retrying it");
                Landed::Unknown
            }
        }
    }

    fn abandon(&self, error: impl Display) -> WriterError {
        let error = writer_error(self.session_id, format!("{error}; {ABANDONED}"));
        warn!(session_id = %self.session_id, %error, "session writer abandoned");
        self.report(Some(error.clone()));
        error
    }

    /// The session was deleted: the `count` records being written, and every
    /// one queued or still to come, are dropped and no longer unsaved.
    async fn discard_deleted(&mut self, count: usize, replies: Vec<Reply>) {
        let dropped = {
            let mut status = self.status.lock_unpoisoned();
            let dropped = status.unsaved_records;
            status.unsaved_records -= count;
            dropped
        };
        let error = writer_error(
            self.session_id,
            format!("{DELETED}; dropped {dropped} unsaved records"),
        );
        warn!(session_id = %self.session_id, dropped, "session deleted while it had unsaved records");
        self.report(Some(error.clone()));
        for reply in replies {
            let _ = reply.send(Err(error.clone()));
        }
        self.refuse(error, true).await;
    }

    /// Fails every request from now on, until a close. Plain records stay
    /// counted as unsaved, as they never reached the store, unless `drops`.
    async fn refuse(&mut self, error: WriterError, drops: bool) {
        loop {
            let request = match self.pending.pop_front() {
                Some(request) => request,
                None => match self.rx.recv_async().await {
                    Ok(request) => request,
                    Err(_) => return,
                },
            };
            if matches!(request.payload, Payload::Close) {
                self.pending.push_back(request);
                self.close_if_requested();
                return;
            }
            if drops || request.payload.is_atomic() {
                self.status.lock_unpoisoned().unsaved_records -= request.payload.count();
            }
            let _ = request.reply.send(Err(error.clone()));
        }
    }

    /// Waits out `backoff` before a retry. An unreachable store cuts it short
    /// once it reports itself connected again, so queued records land as soon
    /// as it is back, and a close cuts it short at once. Requests that arrive
    /// meanwhile join the queue, apart from drains, which hear {error} at once.
    /// `status_changed` was taken before the failed call.
    async fn back_off(
        &mut self,
        backoff: Duration,
        mut status_changed: EventListener,
        unreachable: bool,
        error: Option<&WriterError>,
    ) {
        let (store, rx, pending) = (&self.store, &self.rx, &mut self.pending);
        let queue = |request: Request| match error {
            Some(error) if matches!(request.payload, Payload::Drain) => {
                let _ = request.reply.send(Err(error.clone()));
                None
            }
            _ => Some(request),
        };
        *pending = mem::take(pending).into_iter().filter_map(queue).collect();
        let timer = async {
            smol::Timer::after(backoff).await;
        };
        let reconnected = async {
            if !unreachable {
                return future::pending().await;
            }
            loop {
                status_changed.await;
                status_changed = store.subscribe_status();
                if store.status() == StoreStatus::Connected {
                    return;
                }
            }
        };
        let closed = async {
            while let Ok(request) = rx.recv_async().await {
                let close = matches!(request.payload, Payload::Close);
                pending.extend(queue(request));
                if close {
                    return;
                }
            }
            future::pending().await
        };
        smol::future::or(timer, smol::future::or(reconnected, closed)).await;
    }

    /// A write the store never confirms raises no error, so flag it as
    /// degraded once it outlives `stall_after`. Completion replaces the flag
    /// with its outcome.
    async fn stalled<T>(&self, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        let stall_after = self.stall_after;
        let finished = smol::future::or(async { Some(work.as_mut().await) }, async {
            smol::Timer::after(stall_after).await;
            None
        })
        .await;
        if let Some(output) = finished {
            return output;
        }
        let error = writer_error(
            self.session_id,
            format!("{STALLED} after {stall_after:?}; until it does, changes are only in memory"),
        );
        warn!(session_id = %self.session_id, after = ?stall_after, "session write stalled");
        self.status.lock_unpoisoned().is_stalled = true;
        self.report(Some(error));
        let output = work.await;
        self.status.lock_unpoisoned().is_stalled = false;
        output
    }
}

/// A panicking store call unwinds the actor, whose handles outlive it.
impl Drop for Actor {
    fn drop(&mut self) {
        if thread::panicking() {
            self.abandon(PANICKED);
        }
        drop(self.disconnect());
    }
}

/// Stores a session that no writer owns, such as an imported one. False when
/// the store has one with its id, which stays as it is. Blocks on the store.
pub fn store_new(state: &StateDir, session: &StoredSession) -> Result<bool, SessionError> {
    let id = session.id;
    let lock = session_lock::claim(state, &id)?.ok_or(SessionError::OpenElsewhere)?;
    let guard = lock.publication_guard();
    let store = guard.store();
    if store.journal_head(guard.session_id())?.is_some() {
        return Ok(false);
    }
    initialize_session(&**store, guard.lease(), session, |record| {
        fit_records(id, slice::from_mut(record), store.max_write_bytes())
    })?;
    Ok(true)
}

fn update_journals(journals: &Mutex<Vec<Weak<SessionJournal>>>, error: Option<String>) {
    let attached = {
        let mut journals = journals.lock_unpoisoned();
        let mut attached = Vec::new();
        journals.retain(|journal| {
            if let Some(journal) = journal.upgrade() {
                attached.push(journal);
                true
            } else {
                false
            }
        });
        attached
    };
    for journal in attached {
        journal.set_writer_error(error.clone());
    }
}

/// Closes the session's writer, then deletes the session from the store.
/// Blocks on the store.
pub fn delete(state: &StateDir, session_id: MakimaId) -> Result<(), SessionError> {
    forget(state, session_id)?;
    StoredSession::delete(session_id, state)
}

pub fn forget(state: &StateDir, session_id: MakimaId) -> Result<(), SessionError> {
    let key = writer_key(state, session_id);
    let writer = WRITERS.lock_unpoisoned().get(&key).cloned();
    if let Some(writer) = writer {
        smol::block_on(writer.close())
            .map_err(|error| StorageError::from(std::io::Error::other(error)))?;
        evict(&key, &writer);
    }
    Ok(())
}

/// Keyed like the store registry, so every spelling of one root shares a writer.
fn writer_key(state: &StateDir, session_id: MakimaId) -> WriterKey {
    (canonicalize_clean(state.path()), session_id)
}

fn evict(key: &WriterKey, writer: &SessionWriter) {
    let mut writers = WRITERS.lock_unpoisoned();
    if writers
        .get(key)
        .is_some_and(|current| Arc::ptr_eq(&current.0, &writer.0))
    {
        writers.remove(key);
    }
}

#[cfg(test)]
mod tests;
