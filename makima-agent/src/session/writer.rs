//! Ordered, retrying durability queue for one session log.

use crate::{ToolOutput, journal::SessionJournal};
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_providers::{Message, TokenUsage};
use makima_storage::{
    StorageError, session_lock::ClaimedSessionLock, session_lock::SessionPublicationGuard,
    sessions::Session, sessions::SessionError, sessions::SessionRecord, sessions::append_record,
    sessions::initialize_session_log, sync_directory,
};
use serde_json::Value;
use std::{
    collections::{HashMap, VecDeque},
    fs::{File, OpenOptions, create_dir_all},
    future::Future,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf, absolute},
    pin::{Pin, pin},
    sync::{Arc, Mutex, OnceLock, Weak},
    task::{Context, Poll},
    thread,
    time::Duration,
};
use tracing::warn;

const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
const MAX_INITIALIZE_ATTEMPTS: u32 = 5;
const STALL_WARNING_AFTER: Duration = Duration::from_secs(10);
const CLOSED: &str = "session writer closed";
const ABANDONED: &str = "restart makima to retry";
const STALLED: &str = "the disk has not confirmed a write";
static WRITERS: OnceLock<Mutex<HashMap<PathBuf, SessionWriter>>> = OnceLock::new();

pub(crate) type OpenedSessionIo = (Box<dyn SessionIo>, u64);

pub trait SessionIo: Send + 'static {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize>;
    fn sync(&mut self) -> io::Result<()>;

    /// Returns the end of the log and positions the next write there.
    fn position(&mut self) -> io::Result<u64> {
        Err(io::ErrorKind::Unsupported.into())
    }

    /// Truncates the log and positions the next write at `len`. The caller syncs separately.
    fn truncate(&mut self, _len: u64) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

struct SessionFile {
    file: File,
    unsynced_directory: Option<PathBuf>,
}

impl SessionIo for SessionFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        Write::write(&mut self.file, bytes)
    }

    fn sync(&mut self) -> io::Result<()> {
        self.file.sync_all()?;
        if let Some(directory) = &self.unsynced_directory {
            sync_directory(directory)?;
            self.unsynced_directory = None;
        }
        Ok(())
    }

    fn position(&mut self) -> io::Result<u64> {
        self.file.seek(SeekFrom::End(0))
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)?;
        self.file.seek(SeekFrom::Start(len))?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("session {session_id} was not saved: {message}")]
pub struct WriterError {
    pub session_id: MakimaId,
    pub message: Arc<str>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppendAck {
    pub next_seq: u64,
    pub(crate) warning: Option<WriterError>,
}

#[derive(Clone, Debug, Default)]
pub struct WriterStatus {
    pub unsaved_records: usize,
    pub error: Option<WriterError>,
}

type ReceiptFuture = Pin<Box<dyn Future<Output = Result<AppendAck, WriterError>> + Send>>;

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
    reply: flume::Sender<Result<AppendAck, WriterError>>,
}

enum Payload {
    Close,
    Records(Vec<Record>),
    Fork(Box<Record>),
    Recovery(Vec<Record>),
    AgentRevision(Box<Record>),
}

impl Payload {
    fn count(&self) -> usize {
        match self {
            Self::Close => 0,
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

#[derive(Debug, thiserror::Error)]
enum AtomicWriteError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("atomic append failed ({write}); rollback failed ({rollback}); writer fenced")]
    Rollback {
        write: io::Error,
        rollback: io::Error,
        batch_visible: bool,
    },
}

pub type StoredSession = Session<Message, TokenUsage, ToolOutput>;
pub type Record = SessionRecord<Message, TokenUsage, ToolOutput>;

struct WriterHandle {
    session_id: MakimaId,
    tx: flume::Sender<Request>,
    status: Arc<Mutex<WriterStatus>>,
    journals: Arc<Mutex<Vec<Weak<SessionJournal>>>>,
    publication_guard: Mutex<Option<SessionPublicationGuard>>,
}

#[derive(Clone)]
pub struct SessionWriter(Arc<WriterHandle>);

impl SessionWriter {
    pub fn session_id(&self) -> MakimaId {
        self.0.session_id
    }

    pub fn open(path: &Path, session_id: MakimaId) -> Result<Self, WriterError> {
        Self::open_initialized(path, session_id, None, None)
    }

    pub fn open_session(directory: &Path, session: &StoredSession) -> Result<Self, WriterError> {
        Self::open_initialized(
            &directory.join(format!("{}.jsonl", session.id)),
            session.id,
            Some(session),
            None,
        )
    }

    pub fn open_leased(
        directory: &Path,
        session: &StoredSession,
        lease: &mut ClaimedSessionLock,
    ) -> Result<Self, WriterError> {
        Self::open_initialized(
            &directory.join(format!("{}.jsonl", session.id)),
            session.id,
            Some(session),
            Some(lease),
        )
    }

    fn open_initialized(
        path: &Path,
        session_id: MakimaId,
        session: Option<&StoredSession>,
        lease: Option<&mut ClaimedSessionLock>,
    ) -> Result<Self, WriterError> {
        let path = absolute(path).map_err(|error| writer_error(session_id, error))?;
        let guard = lease.as_deref().map(ClaimedSessionLock::publication_guard);
        let mut writers = WRITERS.get_or_init(Mutex::default).lock_unpoisoned();
        if let Some(writer) = writers.get(&path)
            && (guard.is_none() || *writer.0.publication_guard.lock_unpoisoned() == guard)
        {
            return Ok(writer.clone());
        }
        let session = session.cloned();
        let log_path = path.clone();
        let writer = Self::with_factory(session_id, move || {
            let directory = log_path.parent().unwrap_or_else(|| Path::new("."));
            create_dir_all(directory)?;
            if let Some(session) = &session {
                initialize_session_log(directory, session).map_err(io::Error::other)?;
            }
            let (file, next_seq) = open_log(&log_path)?;
            Ok((
                Box::new(SessionFile {
                    file,
                    unsynced_directory: Some(directory.to_owned()),
                }),
                next_seq,
            ))
        });
        writer.bind_publication_guard(guard);
        writers.insert(path.clone(), writer.clone());
        if let Some(lease) = lease {
            let leased_writer = writer.clone();
            lease.on_release(move || {
                evict(&path, &leased_writer);
                drop(leased_writer.close());
            });
        }
        Ok(writer)
    }

    pub(crate) fn with_factory(
        session_id: MakimaId,
        factory: impl FnMut() -> io::Result<OpenedSessionIo> + Send + 'static,
    ) -> Self {
        Self::spawn(session_id, STALL_WARNING_AFTER, factory)
    }

    fn spawn(
        session_id: MakimaId,
        stall_after: Duration,
        factory: impl FnMut() -> io::Result<OpenedSessionIo> + Send + 'static,
    ) -> Self {
        let (tx, rx) = flume::unbounded();
        let status = Arc::new(Mutex::new(WriterStatus::default()));
        let journals = Arc::new(Mutex::new(Vec::new()));
        let worker_status = Arc::clone(&status);
        let worker_journals = Arc::clone(&journals);
        thread::spawn(move || {
            smol::block_on(initialize(
                session_id,
                stall_after,
                Box::new(factory),
                rx,
                worker_status,
                worker_journals,
            ));
        });
        Self(Arc::new(WriterHandle {
            session_id,
            tx,
            status,
            journals,
            publication_guard: Mutex::new(None),
        }))
    }

    pub fn bind_publication_guard(&self, guard: Option<SessionPublicationGuard>) {
        *self.0.publication_guard.lock_unpoisoned() = guard;
    }

    /// Enqueues immediately, even when the returned receipt is not polled.
    pub fn append(&self, records: Vec<Record>) -> Receipt {
        self.enqueue(Payload::Records(records), None)
    }

    /// A visible fork whose durability cannot be confirmed returns an acknowledgment with a warning.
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

    #[cfg(any(test, feature = "test-util"))]
    pub fn append_owned(&self, records: Vec<Record>, guard: SessionPublicationGuard) -> Receipt {
        self.enqueue(Payload::Records(records), Some(guard))
    }

    fn enqueue(&self, payload: Payload, guard: Option<SessionPublicationGuard>) -> Receipt {
        let guard = guard.or_else(|| self.0.publication_guard.lock_unpoisoned().clone());
        let (reply, response) = flume::bounded(1);
        let count = payload.count();
        let mut status = self.0.status.lock_unpoisoned();
        status.unsaved_records += count;
        let sent = self.0.tx.send(Request {
            payload,
            guard,
            reply,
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

pub(crate) fn open_log(path: &Path) -> io::Result<(File, u64)> {
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let complete = bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |index| index + 1);
    let mut next_seq = 0;
    for line in bytes[..complete]
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        let record: Value = serde_json::from_slice(line)?;
        if let Some(seq) = record.get("seq").and_then(Value::as_u64) {
            next_seq = next_seq.max(
                seq.checked_add(1)
                    .ok_or_else(|| io::Error::other("session sequence exhausted"))?,
            );
        }
    }
    file.set_len(complete as u64)?;
    file.seek(SeekFrom::End(0))?;
    Ok((file, next_seq))
}

async fn initialize(
    session_id: MakimaId,
    stall_after: Duration,
    mut factory: Box<dyn FnMut() -> io::Result<OpenedSessionIo> + Send>,
    rx: flume::Receiver<Request>,
    status: Arc<Mutex<WriterStatus>>,
    journals: Arc<Mutex<Vec<Weak<SessionJournal>>>>,
) {
    let mut pending = Vec::new();
    let mut backoff = INITIAL_BACKOFF;
    let mut ordinary_error: Option<WriterError> = None;
    let mut failed_attempts = 0;
    loop {
        if pending.is_empty() {
            let Ok(request) = rx.recv_async().await else {
                return;
            };
            pending.push(request);
            backoff = INITIAL_BACKOFF;
        }
        pending.extend(rx.try_iter());
        if let Some(index) = pending
            .iter()
            .position(|request| matches!(request.payload, Payload::Close))
        {
            let request = pending.swap_remove(index);
            disconnect(rx, &status);
            let _ = request.reply.send(Ok(AppendAck {
                next_seq: 0,
                warning: None,
            }));
            return;
        }
        if let Some(error) = &ordinary_error {
            pending.retain(|request| {
                if request.payload.is_atomic() {
                    status.lock_unpoisoned().unsaved_records -= request.payload.count();
                    let _ = request.reply.send(Err(error.clone()));
                    return false;
                }
                true
            });
        }
        let guard = pending.iter().find_map(|request| request.guard.clone());
        let opening = smol::unblock(move || {
            let result = publish(guard.as_ref(), &mut factory);
            (factory, result)
        });
        let (returned_factory, opened) =
            flag_stall(opening, stall_after, session_id, &status, &journals).await;
        factory = returned_factory;
        match opened {
            Ok((io, next_seq)) => {
                drop(factory);
                run(
                    session_id,
                    stall_after,
                    (io, next_seq),
                    rx,
                    status,
                    journals,
                    pending.into(),
                )
                .await;
                return;
            }
            Err(error) => {
                failed_attempts += 1;
                if failed_attempts == MAX_INITIALIZE_ATTEMPTS {
                    give_up(session_id, error, pending, rx, &status, &journals).await;
                    return;
                }
                let error = writer_error(session_id, error);
                status.lock_unpoisoned().error = Some(error.clone());
                update_journals(&journals, Some(error.to_string()));
                pending.retain_mut(|request| {
                    let atomic = request.payload.is_atomic();
                    if atomic {
                        status.lock_unpoisoned().unsaved_records -= request.payload.count();
                    }
                    let _ = request.reply.try_send(Err(error.clone()));
                    if !atomic {
                        let (reply, receiver) = flume::bounded(1);
                        drop(receiver);
                        request.reply = reply;
                    }
                    !atomic
                });
                if !pending.is_empty() {
                    warn!(%session_id, %error, "session initialization failed; retrying retained records");
                    ordinary_error = Some(error);
                    smol::Timer::after(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }
}

/// Each initialization reads and parses the whole log, so a failure that does not
/// clear on its own stops retrying. Ordinary records stay counted as unsaved.
async fn give_up(
    session_id: MakimaId,
    error: io::Error,
    pending: Vec<Request>,
    rx: flume::Receiver<Request>,
    status: &Mutex<WriterStatus>,
    journals: &Mutex<Vec<Weak<SessionJournal>>>,
) {
    let error = writer_error(
        session_id,
        format!("{error}; gave up after {MAX_INITIALIZE_ATTEMPTS} attempts, {ABANDONED}"),
    );
    warn!(%session_id, %error, attempts = MAX_INITIALIZE_ATTEMPTS, "session initialization abandoned");
    status.lock_unpoisoned().error = Some(error.clone());
    update_journals(journals, Some(error.to_string()));
    let mut pending = pending.into_iter();
    loop {
        let request = match pending.next() {
            Some(request) => request,
            None => match rx.recv_async().await {
                Ok(request) => request,
                Err(_) => return,
            },
        };
        if matches!(request.payload, Payload::Close) {
            disconnect(rx, status);
            let _ = request.reply.send(Ok(AppendAck {
                next_seq: 0,
                warning: None,
            }));
            return;
        }
        if request.payload.is_atomic() {
            status.lock_unpoisoned().unsaved_records -= request.payload.count();
        }
        let _ = request.reply.send(Err(error.clone()));
    }
}

async fn run(
    session_id: MakimaId,
    stall_after: Duration,
    opened: OpenedSessionIo,
    rx: flume::Receiver<Request>,
    status: Arc<Mutex<WriterStatus>>,
    journals: Arc<Mutex<Vec<Weak<SessionJournal>>>>,
    mut pending: VecDeque<Request>,
) {
    let (mut io, mut next_seq) = opened;
    let mut bytes = Vec::new();
    let mut written = 0;
    let mut retained = 0;
    let mut needs_sync = false;
    let mut replies = Vec::new();
    let mut publication_guard = None;
    let mut backoff = INITIAL_BACKOFF;
    let mut ordinary_error: Option<WriterError> = None;
    loop {
        if !needs_sync && pending.is_empty() {
            match rx.recv_async().await {
                Ok(request) => pending.push_back(request),
                Err(_) => return,
            }
        }
        while let Some(request) = pending.pop_front().or_else(|| rx.try_recv().ok()) {
            let Request {
                payload,
                guard,
                reply,
            } = request;
            match payload {
                Payload::Close => {
                    drop(io);
                    disconnect(rx, &status);
                    let _ = reply.send(Ok(AppendAck {
                        next_seq,
                        warning: None,
                    }));
                    return;
                }
                payload @ (Payload::Fork(_) | Payload::Recovery(_) | Payload::AgentRevision(_)) => {
                    let count = payload.count();
                    if let Some(error) = &ordinary_error {
                        status.lock_unpoisoned().unsaved_records -= count;
                        let _ = reply.send(Err(error.clone()));
                        continue;
                    }
                    if needs_sync {
                        pending.push_front(Request {
                            payload,
                            guard,
                            reply,
                        });
                        break;
                    }
                    let mut candidate_seq = next_seq;
                    let mut encoded = Vec::new();
                    let fork = matches!(payload, Payload::Fork(_));
                    let accept_visible = fork || matches!(payload, Payload::AgentRevision(_));
                    let records = match &payload {
                        Payload::Fork(record) | Payload::AgentRevision(record) => {
                            std::slice::from_ref(record.as_ref())
                        }
                        Payload::Recovery(records) => records.as_slice(),
                        _ => unreachable!(),
                    };
                    let encoded_result =
                        records.iter().try_for_each(|record| match (fork, record) {
                            (false, Record::Fork { .. }) => {
                                Err(io::Error::other("fork records require append_fork"))
                            }
                            (true, Record::Fork { .. }) | (false, _) => {
                                encode_record(record, &mut candidate_seq, &mut encoded)
                            }
                            (true, _) => {
                                Err(io::Error::other("append_fork requires a fork record"))
                            }
                        });
                    if let Err(error) = encoded_result {
                        status.lock_unpoisoned().unsaved_records -= count;
                        let _ = reply.send(Err(writer_error(session_id, error)));
                        continue;
                    }
                    let writing = smol::unblock(move || {
                        let result = publish(guard.as_ref(), || write_atomic(&mut *io, &encoded));
                        (io, result)
                    });
                    let (returned_io, result) =
                        flag_stall(writing, stall_after, session_id, &status, &journals).await;
                    io = returned_io;
                    let fenced = matches!(&result, Err(AtomicWriteError::Rollback { .. }));
                    let visible = accept_visible
                        && matches!(
                            &result,
                            Err(AtomicWriteError::Rollback {
                                batch_visible: true,
                                ..
                            })
                        );
                    let error = result.err().map(|error| writer_error(session_id, error));
                    let receipt = if let Some(error) = &error
                        && !visible
                    {
                        Err(error.clone())
                    } else {
                        next_seq = candidate_seq;
                        Ok(AppendAck {
                            next_seq,
                            warning: error.clone(),
                        })
                    };
                    {
                        let mut status = status.lock_unpoisoned();
                        status.unsaved_records -= count;
                        status.error = error.clone();
                    }
                    update_journals(&journals, error.as_ref().map(ToString::to_string));
                    let _ = reply.send(receipt);
                    if fenced && let Some(error) = error {
                        drop(io);
                        // The durable tail is unknown. Keep this writer fenced, including against close/reopen.
                        warn!(%session_id, %error, "session writer fenced");
                        loop {
                            let request = match pending.pop_front() {
                                Some(request) => request,
                                None => match rx.recv_async().await {
                                    Ok(request) => request,
                                    Err(_) => return,
                                },
                            };
                            status.lock_unpoisoned().unsaved_records -= request.payload.count();
                            let _ = request.reply.send(Err(error.clone()));
                        }
                    }
                }
                Payload::Records(records) => {
                    if guard.is_some() {
                        publication_guard = guard;
                    }
                    let mut encoded = Vec::new();
                    let mut seq = next_seq;
                    let result = records.iter().try_for_each(|record| {
                        if matches!(record, Record::Fork { .. }) {
                            return Err(io::Error::other("fork records require append_fork"));
                        }
                        encode_record(record, &mut seq, &mut encoded)
                    });
                    if let Err(error) = result {
                        status.lock_unpoisoned().unsaved_records -= records.len();
                        let _ = reply.send(Err(writer_error(session_id, error)));
                        continue;
                    }
                    next_seq = seq;
                    retained += records.len();
                    bytes.extend(encoded);
                    replies.push(reply);
                    needs_sync = true;
                }
            }
        }
        if !needs_sync {
            continue;
        }
        let writing = smol::unblock(move || {
            let result = publish(publication_guard.as_ref(), || {
                write_and_sync(&mut *io, &bytes, &mut written)
            });
            (io, bytes, written, publication_guard, result)
        });
        let result = flag_stall(writing, stall_after, session_id, &status, &journals).await;
        (io, bytes, written, publication_guard) = (result.0, result.1, result.2, result.3);
        match result.4 {
            Ok(()) => {
                {
                    let mut status = status.lock_unpoisoned();
                    status.unsaved_records -= retained;
                    status.error = None;
                }
                update_journals(&journals, None);
                for reply in replies.drain(..) {
                    let _ = reply.send(Ok(AppendAck {
                        next_seq,
                        warning: None,
                    }));
                }
                bytes.clear();
                written = 0;
                retained = 0;
                needs_sync = false;
                publication_guard = None;
                ordinary_error = None;
                backoff = INITIAL_BACKOFF;
            }
            Err(error) => {
                let error = writer_error(session_id, error);
                let degraded = writer_error(
                    session_id,
                    format!("{}; retrying {retained} records", error.message),
                );
                status.lock_unpoisoned().error = Some(degraded.clone());
                update_journals(&journals, Some(degraded.to_string()));
                warn!(%session_id, %error, retained, "session has unsaved records; retrying");
                for reply in replies.drain(..) {
                    let _ = reply.send(Err(error.clone()));
                }
                ordinary_error = Some(error);
                smol::Timer::after(backoff).await;
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        }
    }
}

/// A write the disk never confirms raises no error, so flag it as degraded once it
/// outlives `stall_after`. Completion replaces the flag with its outcome.
async fn flag_stall<T>(
    work: impl Future<Output = T>,
    stall_after: Duration,
    session_id: MakimaId,
    status: &Mutex<WriterStatus>,
    journals: &Mutex<Vec<Weak<SessionJournal>>>,
) -> T {
    let mut work = pin!(work);
    let finished = smol::future::or(async { Some(work.as_mut().await) }, async {
        smol::Timer::after(stall_after).await;
        None
    })
    .await;
    if let Some(output) = finished {
        return output;
    }
    let error = writer_error(
        session_id,
        format!("{STALLED} after {stall_after:?}; changes are waiting in memory"),
    );
    warn!(%session_id, after = ?stall_after, "session write stalled");
    status.lock_unpoisoned().error = Some(error.clone());
    update_journals(journals, Some(error.to_string()));
    work.await
}

fn encode_record(record: &Record, seq: &mut u64, encoded: &mut Vec<u8>) -> io::Result<()> {
    let mut record = serde_json::to_value(record)?;
    if record["t"] == "agent"
        && let Some(object) = record.as_object_mut()
        && let Some(journal_seq) = object.remove("seq")
    {
        object.insert("journal_seq".into(), journal_seq);
    }
    record["seq"] = Value::from(*seq);
    *seq = seq
        .checked_add(1)
        .ok_or_else(|| io::Error::other("session sequence exhausted"))?;
    append_record(encoded, &record).map_err(io::Error::other)
}

fn publish<T, E: From<io::Error>>(
    guard: Option<&SessionPublicationGuard>,
    write: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    match guard {
        Some(guard) => guard
            .publish(write)?
            .unwrap_or_else(|| Err(io::Error::other("session ownership lost").into())),
        None => write(),
    }
}

fn write_and_sync(io: &mut dyn SessionIo, bytes: &[u8], written: &mut usize) -> io::Result<()> {
    while *written < bytes.len() {
        match io.write(&bytes[*written..]) {
            Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero)),
            Ok(count) => *written += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    io.sync()
}

fn write_atomic(io: &mut dyn SessionIo, bytes: &[u8]) -> Result<(), AtomicWriteError> {
    let position = io.position()?;
    let mut written = 0;
    if let Err(write) = write_and_sync(io, bytes, &mut written) {
        let (rollback, batch_visible) = match io.truncate(position) {
            Ok(()) => (io.sync(), false),
            Err(error) => {
                let batch_visible = io.position().map_or(written == bytes.len(), |end| {
                    end.saturating_sub(position) >= bytes.len() as u64
                });
                (Err(error), batch_visible)
            }
        };
        return match rollback {
            Ok(()) => Err(write.into()),
            Err(rollback) => Err(AtomicWriteError::Rollback {
                write,
                rollback,
                batch_visible,
            }),
        };
    }
    Ok(())
}

fn disconnect(rx: flume::Receiver<Request>, status: &Mutex<WriterStatus>) {
    let mut status = status.lock_unpoisoned();
    drop(rx.drain());
    drop(rx);
    status.unsaved_records = 0;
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

pub fn delete(directory: &Path, session_id: MakimaId) -> Result<(), SessionError> {
    forget(directory, session_id)?;
    StoredSession::delete_from(session_id, directory)
}

pub fn forget(directory: &Path, session_id: MakimaId) -> Result<(), SessionError> {
    let path =
        absolute(directory.join(format!("{session_id}.jsonl"))).map_err(StorageError::from)?;
    let writer = WRITERS
        .get_or_init(Mutex::default)
        .lock_unpoisoned()
        .get(&path)
        .cloned();
    if let Some(writer) = writer {
        smol::block_on(writer.close())
            .map_err(|error| StorageError::from(io::Error::other(error)))?;
        evict(&path, &writer);
    }
    Ok(())
}

fn evict(path: &Path, writer: &SessionWriter) {
    let mut writers = WRITERS.get_or_init(Mutex::default).lock_unpoisoned();
    if writers
        .get(path)
        .is_some_and(|current| Arc::ptr_eq(&current.0, &writer.0))
    {
        writers.remove(path);
    }
}

#[cfg(test)]
mod tests;
