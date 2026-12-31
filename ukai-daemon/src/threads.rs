//! The threads of this machine: sessions that run in workers of the daemon.
//!
//! Each has at most one worker. The one that is there is used, and otherwise the next message or
//! client starts one, which continues from the journal.

use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs, io, mem,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};

use event_listener::{Event, EventListener};
use futures_lite::FutureExt;
use makima_domain::{LockExt, ModelId, id::MakimaId};
use makima_protocol::{
    launch::{STARTED_BY_FLAG, WORKER_COMMAND, program_version},
    method::MODELS_CATALOG,
    model::ModelEntry,
    session::{
        OpenParams, OpenReason, OpenSession, OpenedSession, SESSION_BUSY_CODE, SessionLease,
    },
};
use makima_storage::{
    auth::AUTH_DIR,
    halt::halt_at,
    sessions::{OFFLOAD_DIR, SESSIONS_DIR},
    store::LeaseToken,
};
use makima_store_remote::Endpoint;
use smol::{
    Timer,
    lock::{Mutex as AsyncMutex, MutexGuardArc},
};
use thiserror::Error;
use ukai_plugins::contracts::Happening;
use ukai_protocol::{Ask, FirstRun, GivenThread};
use ukai_store::OwnedSession;

use crate::{
    activity::{Activity, Attached, CutOff},
    channel::{Incoming, Outgoing, Pipe},
    folders::{Folders, IsThere, NotKnown},
    launch::{Access, LaunchRequest, Mount, Spawner, SpecError, check, mounts_for},
    plugins::{Plugins, Served},
    projects::{self, NoAnswer},
    state::{State, StateError},
    worker::{Channel, Socket, Worker, WorkerError},
};

/// How long a worker stays without a client and without work.
pub const IDLE_LIMIT: Duration = Duration::from_secs(15 * 60);
/// How long a list of models is good for.
pub const MODELS_LIFETIME: Duration = Duration::from_secs(60);
/// How long a thread that was not continued waits for the next try at most. It starts with the time
/// between two looks for idle workers.
const LONGEST_RETRY: Duration = Duration::from_secs(10 * 60);
/// A turn that a crash cut off goes on by itself, unless another crash was less than this ago.
pub const RECOVERY_PAUSE: Duration = Duration::from_secs(60 * 60);
/// How long whoever gives a session waits for the end or start of a worker that the thread has.
const TAKING_GATE_LIMIT: Duration = Duration::from_secs(3);
/// On top of [`WorkerOptions::patience`], for workers that stop.
const SHUTDOWN_MARGIN: Duration = Duration::from_secs(10);
/// For those that are killed. A folder that does not answer may hold up whoever would do it.
const KILLS_LIMIT: Duration = Duration::from_secs(5);
/// Some providers take their time to list what they have.
const MODELS_TIMEOUT: Duration = Duration::from_secs(60);
pub const NO_PROVIDER: &str = "no provider configured on";
pub const BUSY: &str =
    "the ukai daemon is starting or stopping a worker for this session; try again in a moment";
const GIVEN_UP: &str = "its turn was cut off twice within an hour, so it does not go on by itself. Send a message to go on";
/// To whoever has such a thread open.
pub const RESTS: &str = "The turn of this thread was cut off twice within an hour, so it does not go on by itself. Send a message to go on.";
pub const SHUTTING_DOWN: &str = "the daemon is shutting down";

#[derive(Debug, Error)]
pub enum ThreadError {
    #[error("no thread {0}")]
    Unknown(String),
    #[error("{NO_PROVIDER} {0}")]
    NoProvider(String),
    #[error("{} is missing, and the thread works there", .0.display())]
    MissingFolder(PathBuf),
    #[error("{SHUTTING_DOWN}")]
    ShuttingDown,
    #[error("{GIVEN_UP}")]
    GivenUp,
    #[error("the thread was stopped, but its end was not saved: {0}")]
    NotSaved(String),
    #[error(
        "the thread was stopped, but that could not be recorded: {0}. Its turn may go on after the next start of the daemon"
    )]
    NotMarked(StateError),
    #[error("the ukai daemon runs this session already")]
    RunsAlready,
    #[error("{BUSY}")]
    Busy,
    #[error(
        "{machine} speaks worker protocol {ours} and this client {client}; update makima on the older one"
    )]
    OtherProtocol {
        machine: String,
        ours: u32,
        client: u32,
    },
    #[error("the providers of {0} did not list their models in time")]
    ModelsTimeout(String),
    #[error("the folder for the output of its tools was not made: {0}")]
    Offload(#[from] io::Error),
    #[error("the spawner failed: {0}")]
    Spawner(String),
    #[error("the spawner '{entry}' cannot be used: {error}")]
    Spec { entry: String, error: SpecError },
    #[error(transparent)]
    Folder(#[from] NoAnswer),
    #[error(transparent)]
    FolderNotKnown(#[from] NotKnown),
    #[error(transparent)]
    Worker(#[from] WorkerError),
    #[error(transparent)]
    State(#[from] StateError),
    /// The message did not reach the agent, for certain.
    #[error(transparent)]
    NotSent(Box<ThreadError>),
}

impl ThreadError {
    fn not_sent(self) -> Self {
        Self::NotSent(Box::new(self))
    }

    /// Whether another makima runs the session. Nothing else is a reason to give it up.
    fn is_held_elsewhere(&self) -> bool {
        matches!(self, Self::Worker(WorkerError::Refused(refusal)) if refusal.code == SESSION_BUSY_CODE)
    }
}

/// Why the daemon does not have a session that somebody gave it.
#[derive(Debug, Error)]
#[error(transparent)]
pub(crate) struct NotTaken(#[from] ThreadError);

/// How the daemon starts its workers.
pub struct WorkerOptions {
    /// The makima program, as it runs now.
    pub program: PathBuf,
    /// Its file, which an update may have replaced.
    pub program_file: PathBuf,
    /// The store of the sessions, which the daemon serves.
    pub store: Endpoint,
    /// makima's state directory.
    pub state: PathBuf,
    /// What every worker needs besides its project and its session's files, and what is kept from it.
    pub mounts: Vec<Mount>,
    /// What every worker gets on top of the daemon's own environment.
    pub env: BTreeMap<String, String>,
    /// The entry `spawner`, unless `ukai.luau` replaces it.
    pub spawner: Arc<dyn Spawner>,
    /// How it looks for folders.
    pub is_there: IsThere,
    /// How often idle workers are looked for.
    pub idle_poll: Duration,
    /// How long a worker may leave a simple request without an answer before it counts as stuck.
    pub patience: Duration,
}

/// What somebody needs a worker for. Whichever it is, a turn that was given up after crashes is over.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Wish {
    /// The thread goes on with a message.
    GoOn,
    /// Nobody asks: a turn that was cut off goes on, unless that ends things again and again.
    Continue,
    /// To look at the thread. Whoever looks hears why it rests.
    Look,
}

pub struct NewThread {
    /// `None` for a scratch thread.
    pub project: Option<String>,
    pub cwd: PathBuf,
    /// `None` for the saved default of this machine.
    pub model: Option<ModelId>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ThreadInfo {
    pub session_id: String,
    pub project: Option<String>,
    pub cwd: String,
    pub state: ThreadState,
    /// How many clients follow it.
    pub attached: usize,
    /// What an agent waits for the user with.
    pub waiting: Option<Ask>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ThreadState {
    /// The next message or client starts a worker.
    Resting,
    Running {
        pid: u32,
        /// An agent runs a turn, or waits for the user in one.
        working: bool,
        /// How many calls run in the background. They keep the worker, as a turn does.
        jobs: usize,
    },
    /// Like `Resting`, but not as it should be.
    Failed { reason: String },
}

/// A client's connection to a thread, which speaks the worker protocol after the hello. Lines keep
/// their ends. Dropping it disconnects the client.
pub struct Attachment {
    channel: Channel,
    _attached: Attached,
}

impl Attachment {
    /// Ends when the worker does.
    #[must_use]
    pub fn from_worker(&self) -> &flume::Receiver<String> {
        &self.channel.from_worker
    }

    #[must_use]
    pub fn to_worker(&self) -> &flume::Sender<String> {
        &self.channel.to_worker
    }
}

/// Clones share the threads.
#[derive(Clone)]
pub struct Threads(Arc<Inner>);

struct Inner {
    state: Arc<State>,
    workers: WorkerOptions,
    plugins: Plugins,
    happened: Happened,
    threads: Mutex<BTreeMap<String, Arc<Thread>>>,
    changed: Arc<Event>,
    closing: AtomicBool,
    models: AsyncMutex<Option<Models>>,
    folders: Folders,
}

/// Session and what happened in it.
type Happened = flume::Sender<(String, Happening)>;

struct Models {
    entries: Vec<ModelEntry>,
    listed_ms: u64,
    logins: Option<SystemTime>,
}

/// Holds the gate of a thread until the last clone is gone.
type Gate = Arc<MutexGuardArc<()>>;

struct Thread {
    owned: Mutex<OwnedSession>,
    activity: Arc<Activity>,
    worker: Mutex<Option<Arc<Worker>>>,
    /// Why the last worker did not start.
    failure: Mutex<Option<String>>,
    /// Held while a worker starts, stops or takes a message, so none stops under a message.
    gate: Arc<AsyncMutex<()>>,
}

impl Thread {
    fn new(owned: OwnedSession, activity: Arc<Activity>) -> Self {
        activity.belongs_to(&owned.session_id);
        let failure = owned.is_given_up.then(|| GIVEN_UP.to_owned());
        Self {
            owned: Mutex::new(owned),
            activity,
            worker: Mutex::default(),
            failure: Mutex::new(failure),
            gate: Arc::default(),
        }
    }

    async fn hold(&self) -> Gate {
        Arc::new(self.gate.lock_arc().await)
    }

    fn running(&self) -> Option<Arc<Worker>> {
        self.worker
            .lock_unpoisoned()
            .clone()
            .filter(|worker| worker.is_running())
    }

    fn session_id(&self) -> String {
        self.owned.lock_unpoisoned().session_id.clone()
    }

    fn info(&self) -> ThreadInfo {
        let OwnedSession {
            session_id,
            project,
            cwd,
            ..
        } = self.owned.lock_unpoisoned().clone();
        let worker = self.worker.lock_unpoisoned().clone();
        let failed = |reason| ThreadState::Failed { reason };
        // A worker that the daemon stops is there until its end is recorded.
        let state = match worker {
            Some(worker) => worker.crash().map_or_else(
                || ThreadState::Running {
                    pid: worker.pid,
                    working: self.activity.is_working(),
                    jobs: self.activity.jobs(),
                },
                failed,
            ),
            None => self
                .failure
                .lock_unpoisoned()
                .clone()
                .map_or(ThreadState::Resting, failed),
        };
        ThreadInfo {
            session_id,
            project,
            cwd,
            state,
            attached: self.activity.attached(),
            waiting: self.activity.waiting(),
        }
    }
}

impl Threads {
    /// Blocks on the disk.
    pub(crate) fn load(
        state: Arc<State>,
        workers: WorkerOptions,
        plugins: Plugins,
        happened: Happened,
    ) -> Result<Self, StateError> {
        let changed = Arc::<Event>::default();
        let was_orderly = state.ended_in_order().unwrap_or_else(|error| {
            tracing::error!(%error, "it is not known how the last daemon ended");
            true
        });
        let threads = state.owned_sessions()?.into_iter().map(|owned| {
            let activity = activity(&state, &changed, &happened);
            // Known before any client can start a worker.
            if !was_orderly && owned.lease.is_some() && !owned.is_given_up {
                activity.cuts_off(CutOff::Daemon);
            }
            let id = owned.session_id.clone();
            (id, Arc::new(Thread::new(owned, Arc::new(activity))))
        });
        let threads = Mutex::new(threads.collect());
        let folders = Folders::new(Arc::clone(&workers.is_there));
        Ok(Self(Arc::new(Inner {
            state,
            workers,
            plugins,
            happened,
            threads,
            changed,
            closing: AtomicBool::new(false),
            models: AsyncMutex::default(),
            folders,
        })))
    }

    pub(crate) fn folders(&self) -> &Folders {
        &self.0.folders
    }

    /// Notified whenever [`Self::list`] may say something else.
    #[must_use]
    pub fn changed(&self) -> EventListener {
        self.0.changed.listen()
    }

    pub(crate) fn changes(&self) -> Arc<Event> {
        Arc::clone(&self.0.changed)
    }

    pub(crate) fn check_known(&self, session_id: &str) -> Result<(), ThreadError> {
        self.find(session_id).map(drop)
    }

    #[must_use]
    pub fn list(&self) -> Vec<ThreadInfo> {
        self.all().iter().map(|thread| thread.info()).collect()
    }

    fn all(&self) -> Vec<Arc<Thread>> {
        self.0.threads.lock_unpoisoned().values().cloned().collect()
    }

    fn find(&self, session_id: &str) -> Result<Arc<Thread>, ThreadError> {
        self.0
            .threads
            .lock_unpoisoned()
            .get(session_id)
            .cloned()
            .ok_or_else(|| ThreadError::Unknown(session_id.to_owned()))
    }

    fn machine(&self) -> String {
        self.0.state.name.clone()
    }

    /// Starts a thread, with a worker that waits for the first message. Returns its session id.
    pub async fn start(&self, new: NewThread) -> Result<String, ThreadError> {
        self.start_as(MakimaId::generate(), new).await
    }

    /// As [`Self::start`], under an id that others know already.
    pub(crate) async fn start_as(
        &self,
        id: MakimaId,
        new: NewThread,
    ) -> Result<String, ThreadError> {
        let NewThread {
            project,
            cwd,
            model,
        } = new;
        if !self.folders().has(&cwd).await? {
            return Err(ThreadError::MissingFolder(cwd));
        }
        let activity = self.activity();
        let worker = self
            .launch(
                &cwd,
                Some(&id.to_string()),
                project.as_deref(),
                &[],
                None,
                Arc::clone(&activity),
            )
            .await?;
        let started = self.open_new(&worker, id, model).await;
        let (session_id, lease, warnings) = match started {
            Ok(OpenedSession {
                session_id,
                lease,
                warnings,
                ..
            }) => (session_id.to_string(), lease, warnings),
            Err(error) => {
                worker.stop().await;
                return Err(error);
            }
        };
        let owned = OwnedSession {
            lease: lease.map(|lease| token(&session_id, lease)),
            session_id: session_id.clone(),
            project,
            cwd: cwd.to_string_lossy().into_owned(),
            flags: Vec::new(),
            is_stopped: false,
            cut_off_ms: None,
            is_given_up: false,
        };
        // On disk before anything runs, so that a daemon that dies finds it again.
        if let Err(error) = self.store(owned.clone()).await {
            worker.stop().await;
            return Err(error.into());
        }
        let worker = Arc::new(worker);
        let thread = Arc::new(Thread::new(owned, activity));
        *thread.worker.lock_unpoisoned() = Some(Arc::clone(&worker));
        let _gate = thread.gate.lock().await;
        self.0
            .threads
            .lock_unpoisoned()
            .insert(session_id.clone(), Arc::clone(&thread));
        self.0.changed.notify(usize::MAX);
        if self.0.closing.load(Ordering::Acquire) {
            // `shut_down` did not see the thread.
            worker.stop().await;
            return Err(ThreadError::ShuttingDown);
        }
        worker.follow(&session_id).await?;
        worker.tell_warnings(&session_id, &warnings);
        Ok(session_id)
    }

    async fn open_new(
        &self,
        worker: &Worker,
        id: MakimaId,
        model: Option<ModelId>,
    ) -> Result<OpenedSession, ThreadError> {
        if worker.needs_login {
            return Err(ThreadError::NoProvider(self.machine()));
        }
        let reason = match model {
            Some(_) => OpenReason::Tab,
            None => OpenReason::Startup,
        };
        let params = OpenParams {
            session: OpenSession::New {
                model,
                id: Some(id),
            },
            reason,
            in_place_of: None,
            beside: None,
            previous: None,
        };
        Ok(worker.open(&params).await?)
    }

    /// Returns once the message is with the agent and saved.
    pub async fn prompt(&self, session_id: &str, text: String) -> Result<(), ThreadError> {
        let thread = self.find(session_id).map_err(ThreadError::not_sent)?;
        let worker = {
            let gate = thread.hold().await;
            let worker = self.ensure(&thread, &gate, Wish::GoOn).await;
            let worker = worker.map_err(ThreadError::not_sent)?;
            thread.activity.touch();
            worker
                .prompt(session_id, text)
                .await
                .map_err(|error| match error {
                    WorkerError::PromptRefused(_) => ThreadError::from(error).not_sent(),
                    error => error.into(),
                })?;
            worker
        };
        // Without the gate: a store that fails must not keep anybody from stopping the thread.
        Ok(worker.saved(session_id).await?)
    }

    /// Only the worker of a session writes into it, so there has to be one.
    pub(crate) async fn rename(&self, session_id: &str, title: String) -> Result<(), ThreadError> {
        let thread = self.find(session_id)?;
        let gate = thread.hold().await;
        let worker = self.ensure(&thread, &gate, Wish::Look).await?;
        thread.activity.touch();
        worker.rename(session_id, title).await?;
        self.0.changed.notify(usize::MAX);
        Ok(())
    }

    /// Shows a warning in every thread that runs.
    pub(crate) fn warn(&self, text: &str) {
        for thread in self.all() {
            if let Some(worker) = thread.running()
                && let Err(error) = worker.warn(&thread.session_id(), text)
            {
                tracing::debug!(%error, "a worker was not warned");
            }
        }
    }

    /// Connects a client, which the others know as `client`, to a thread.
    pub async fn attach(&self, session_id: &str, client: &str) -> Result<Attachment, ThreadError> {
        let (socket, attached) = self.connect(session_id, client).await?;
        Ok(Attachment {
            channel: Channel::over(socket),
            _attached: attached,
        })
    }

    /// As [`Self::attach`], to pass on as it is.
    pub(crate) async fn open(&self, session_id: &str, client: &str) -> Result<Pipe, ThreadError> {
        let (Socket { reader, writer }, attached) = self.connect(session_id, client).await?;
        Ok(Pipe {
            incoming: Incoming::socket(reader),
            outgoing: Outgoing::Socket(writer),
            attached: Some(attached),
        })
    }

    async fn connect(
        &self,
        session_id: &str,
        client: &str,
    ) -> Result<(Socket, Attached), ThreadError> {
        let thread = self.find(session_id)?;
        // First, so that the worker does not leave meanwhile.
        let attached = thread.activity.attach();
        let gate = thread.hold().await;
        let worker = self.ensure(&thread, &gate, Wish::Look).await?;
        let socket = worker.connect(client, &thread.activity).await?;
        Ok((socket, attached))
    }

    /// Whether [`Self::take`] would try.
    pub(crate) fn may_take(&self, session_id: &str) -> Result<(), ThreadError> {
        let is_running = |thread: Arc<Thread>| thread.running().is_some();
        if self.find(session_id).is_ok_and(is_running) {
            return Err(ThreadError::RunsAlready);
        }
        if self.0.closing.load(Ordering::Acquire) {
            return Err(ThreadError::ShuttingDown);
        }
        Ok(())
    }

    /// Opens a session that whoever had it released. After an error it is not ours, and nothing of
    /// it is on record that was not before.
    pub(crate) async fn take(&self, given: GivenThread) -> Result<(), NotTaken> {
        halt_at("taking");
        let GivenThread {
            session,
            cwd,
            flags,
            first,
        } = given;
        let links = self.folders().links();
        let project = projects::around(&self.0.state, links, Path::new(&cwd))
            .await
            .map_err(ThreadError::from)?;
        let owned = OwnedSession {
            session_id: session.clone(),
            project,
            cwd,
            lease: None,
            flags,
            is_stopped: false,
            cut_off_ms: None,
            is_given_up: false,
        };
        let (thread, is_new) = {
            let mut threads = self.0.threads.lock_unpoisoned();
            match threads.get(&session) {
                Some(thread) => (Arc::clone(thread), false),
                None => {
                    let thread = Arc::new(Thread::new(owned.clone(), self.activity()));
                    threads.insert(session.clone(), Arc::clone(&thread));
                    (thread, true)
                }
            }
        };
        let gate = async { Some(thread.hold().await) }.or(async {
            Timer::after(TAKING_GATE_LIMIT).await;
            None
        });
        // `shut_down` waits for the gate of every thread that is known when it begins.
        let gate = gate.await;
        let refusal = match (&gate, thread.running()) {
            (None, _) => Some(ThreadError::Busy),
            (_, Some(_)) => Some(ThreadError::RunsAlready),
            _ if self.0.closing.load(Ordering::Acquire) => Some(ThreadError::ShuttingDown),
            // Deleted while this waited for the gate.
            _ => self.check_known(&session).err(),
        };
        if let Some(refusal) = refusal {
            if is_new {
                self.0.threads.lock_unpoisoned().remove(&session);
            }
            return Err(refusal.into());
        }
        // Of an earlier worker.
        thread.activity.take_cut_off();
        let before = mem::replace(&mut *thread.owned.lock_unpoisoned(), owned.clone());
        let started = async {
            // On record first, so that a daemon that dies knows of what its worker did.
            self.store(owned).await?;
            halt_at("recorded");
            self.start_worker(&thread, Wish::GoOn, Some(&first)).await
        };
        let Err(error) = started.await else {
            halt_at("opened");
            return Ok(());
        };
        tracing::warn!(%error, session, "a session was not taken");
        if is_new {
            self.0.threads.lock_unpoisoned().remove(&session);
            let state = Arc::clone(&self.0.state);
            let disowned = smol::unblock(move || state.disown_session(&session)).await;
            if let Err(error) = disowned {
                tracing::error!(%error, "a session that was not taken stays on record");
            }
        } else {
            *thread.owned.lock_unpoisoned() = before.clone();
            *thread.failure.lock_unpoisoned() = None;
            if let Err(error) = self.store(before).await {
                tracing::error!(%error, "a session that was not taken stays on record");
            }
        }
        self.0.changed.notify(usize::MAX);
        Err(error.into())
    }

    /// The models of this machine's providers, listed again when `refresh` asks for it, somebody
    /// logged in or out since, or the last time is a minute ago: a check of a login may have failed
    /// then, or a key be there now.
    pub async fn models(&self, refresh: bool) -> Result<Vec<ModelEntry>, ThreadError> {
        let mut models = self.0.models.lock().await;
        let now = (self.0.state.now)();
        let logins = self.logins_changed().await;
        if let Some(known) = models.as_ref().filter(|_| !refresh)
            && known.logins == logins
            && u128::from(now.saturating_sub(known.listed_ms)) < MODELS_LIFETIME.as_millis()
        {
            return Ok(known.entries.clone());
        }
        let listed = self.list_models().await;
        match (listed, models.as_ref()) {
            (Err(error), Some(known)) if !refresh => {
                tracing::warn!(%error, "models not listed again, going on with the old list");
                Ok(known.entries.clone())
            }
            (listed, _) => {
                let entries = listed?;
                *models = Some(Models {
                    entries: entries.clone(),
                    listed_ms: now,
                    logins,
                });
                Ok(entries)
            }
        }
    }

    /// When a login was last saved or removed: each replaces a file in that folder.
    async fn logins_changed(&self) -> Option<SystemTime> {
        let folder = self.0.workers.state.join(AUTH_DIR);
        smol::unblock(move || {
            fs::metadata(folder)
                .and_then(|folder| folder.modified())
                .ok()
        })
        .await
    }

    /// Asks a worker that is there for nothing else.
    async fn list_models(&self) -> Result<Vec<ModelEntry>, ThreadError> {
        let cwd = &self.0.workers.state;
        let worker = self
            .launch(cwd, None, None, &[], None, self.activity())
            .await?;
        let listed = if worker.needs_login {
            Err(ThreadError::NoProvider(self.machine()))
        } else {
            let asked = async { Ok(worker.request::<MODELS_CATALOG>(&()).await?) };
            asked
                .or(async {
                    Timer::after(MODELS_TIMEOUT).await;
                    Err(ThreadError::ModelsTimeout(self.machine()))
                })
                .await
        };
        worker.stop().await;
        listed
    }

    /// Tells what happened in a thread that has no worker yet.
    pub(crate) fn tell(&self, session_id: &str, kind: Happening) {
        let _ = self.0.happened.send((session_id.to_owned(), kind));
    }

    fn activity(&self) -> Arc<Activity> {
        let Inner {
            state,
            changed,
            happened,
            ..
        } = &*self.0;
        Arc::new(activity(state, changed, happened))
    }

    /// Ends the worker of a thread, has `delete` delete what is on the disk, and lets go of it. No
    /// message reaches the thread meanwhile. `delete` gets the lease on record, which a worker that
    /// crashed or was killed did not release. When it fails, the thread stays and can be deleted
    /// again.
    pub(crate) async fn forget(
        &self,
        session_id: &str,
        delete: impl FnOnce(Option<&LeaseToken>) -> Result<(), ThreadError> + Send + 'static,
    ) -> Result<(), ThreadError> {
        let thread = self.find(session_id)?;
        let _gate = thread.gate.lock().await;
        // Also when it cannot be deleted, nobody wants its turn to go on.
        self.mark_stopped(&thread).await;
        // One that lost its connection may still be on its way out, and has the same lease.
        let worker = thread.worker.lock_unpoisoned().clone();
        if let Some(worker) = worker {
            worker.stop().await;
        }
        thread.worker.lock_unpoisoned().take();
        self.0.changed.notify(usize::MAX);
        let lease = thread.owned.lock_unpoisoned().lease.clone();
        smol::unblock(move || delete(lease.as_ref())).await?;
        // Whoever still tries to continue it stops.
        thread.owned.lock_unpoisoned().lease = None;
        self.0.threads.lock_unpoisoned().remove(session_id);
        self.0.changed.notify(usize::MAX);
        Ok(())
    }

    /// Ends the worker of a thread. The next message starts another one.
    pub(crate) async fn end_worker(&self, session_id: &str) -> Result<(), ThreadError> {
        let thread = self.find(session_id)?;
        let _gate = thread.gate.lock().await;
        let running = thread.running();
        // One that waits to be continued is not to be continued any more.
        if running.is_none() && thread.owned.lock_unpoisoned().lease.is_none() {
            return Ok(());
        }
        // On record before the worker is gone: it leaves its turns to be continued.
        let is_marked = self.mark_stopped(&thread).await;
        let unsaved = match running {
            Some(worker) => {
                worker.stop_turns(session_id, &thread.activity).await;
                worker.stop().await
            }
            None => Vec::new(),
        };
        let rested = self.rest(&thread).await;
        thread.worker.lock_unpoisoned().take();
        let problem = match rested {
            _ if !unsaved.is_empty() => Some(ThreadError::NotSaved(unsaved.join("; "))),
            Err(error) if !is_marked => Some(ThreadError::NotMarked(error)),
            _ => None,
        };
        *thread.failure.lock_unpoisoned() = problem.as_ref().map(ToString::to_string);
        self.0.changed.notify(usize::MAX);
        problem.map_or(Ok(()), Err)
    }

    /// No later worker goes on with what this one leaves. Whether that is on record too: without it,
    /// only this daemon knows.
    async fn mark_stopped(&self, thread: &Thread) -> bool {
        let owned = {
            let mut owned = thread.owned.lock_unpoisoned();
            owned.is_stopped = true;
            owned.clone()
        };
        let stored = self.store(owned).await;
        stored
            .inspect_err(|error| tracing::error!(%error, "it is not recorded that a thread stops"))
            .is_ok()
    }

    /// Starts a worker in `cwd`, for a stored session or a new one.
    async fn launch(
        &self,
        cwd: &Path,
        session_id: Option<&str>,
        project: Option<&str>,
        flags: &[String],
        first: Option<&FirstRun>,
        activity: Arc<Activity>,
    ) -> Result<Worker, ThreadError> {
        if self.0.closing.load(Ordering::Acquire) {
            return Err(ThreadError::ShuttingDown);
        }
        let plugins = &self.0.plugins;
        let once = first.map_or(&[][..], |first| &first.flags);
        let flags = [flags, once].concat();
        let session_id = session_id.map(str::to_owned);
        let (threads, cwd) = (self.clone(), cwd.to_owned());
        let project = project.map(str::to_owned);
        let request = smol::unblock(move || {
            launch_request(
                &threads.0.workers,
                cwd,
                session_id.as_deref(),
                project,
                &flags,
            )
        });
        let request = request.await?;
        let Served { entry, value: spec } = plugins
            .launch_spec(&request)
            .await
            .map_err(ThreadError::Spawner)?;
        check(&spec, &request, &plugins.allowed_launchers())
            .map_err(|error| ThreadError::Spec { entry, error })?;
        let workers = &self.0.workers;
        Ok(Worker::launch(
            &spec,
            first.map(|first| &first.env),
            &workers.store.token,
            workers.patience,
            activity,
        )
        .await?)
    }

    /// The thread's worker, started if there is none. The start keeps the gate and goes on to its
    /// end, also when the caller stops waiting for it.
    async fn ensure(
        &self,
        thread: &Arc<Thread>,
        gate: &Gate,
        wish: Wish,
    ) -> Result<Arc<Worker>, ThreadError> {
        if let Some(worker) = thread.running() {
            return Ok(worker);
        }
        // It may have been deleted while the caller waited for the gate.
        self.check_known(&thread.session_id())?;
        let (done, started) = flume::bounded(1);
        let (threads, thread, gate) = (self.clone(), Arc::clone(thread), Arc::clone(gate));
        smol::spawn(async move {
            let _gate = gate;
            let _ = done.send(threads.start_worker(&thread, wish, None).await);
        })
        .detach();
        started
            .recv_async()
            .await
            .unwrap_or(Err(WorkerError::Gone.into()))
    }

    async fn start_worker(
        &self,
        thread: &Thread,
        wish: Wish,
        first: Option<&FirstRun>,
    ) -> Result<Arc<Worker>, ThreadError> {
        // One that lost its connection may still be on its way out.
        let last = thread.worker.lock_unpoisoned().take();
        if let Some(last) = last {
            last.stop().await;
        }
        self.count_crash(thread, wish == Wish::Look).await;
        let mut resumed = self.resume(thread, wish, first).await;
        if wish != Wish::Continue && matches!(resumed, Err(ThreadError::GivenUp)) {
            // That is on record, so now it opens with its turn over.
            resumed = self.resume(thread, wish, first).await;
        }
        *thread.failure.lock_unpoisoned() = resumed.as_ref().err().map(ToString::to_string);
        self.0.changed.notify(usize::MAX);
        resumed
    }

    async fn resume(
        &self,
        thread: &Thread,
        wish: Wish,
        first: Option<&FirstRun>,
    ) -> Result<Arc<Worker>, ThreadError> {
        let mut owned = thread.owned.lock_unpoisoned().clone();
        let is_over = owned.is_stopped || owned.is_given_up;
        let rests = owned.is_given_up && wish == Wish::Look;
        let session_id = owned.session_id.clone();
        let unknown = || ThreadError::Unknown(session_id.clone());
        let id: MakimaId = session_id.parse().map_err(|_| unknown())?;
        let activity = Arc::clone(&thread.activity);
        let began_in = PathBuf::from(&owned.cwd);
        let project = owned.project.as_deref();
        let folder =
            projects::folder_of_thread(&self.0.state, self.folders(), project, &began_in).await?;
        let folder = folder.ok_or_else(|| ThreadError::MissingFolder(began_in.clone()))?;
        let moved = folder != began_in;
        owned.cwd = folder.to_string_lossy().into_owned();
        let worker = self
            .launch(
                &folder,
                Some(&session_id),
                owned.project.as_deref(),
                &owned.flags,
                first,
                activity,
            )
            .await?;
        let opened = async {
            if worker.needs_login {
                return Err(ThreadError::NoProvider(self.machine()));
            }
            let previous = owned.lease.take().map(|lease| SessionLease {
                token: lease.token,
                pid: lease.pid,
            });
            let params = OpenParams {
                session: OpenSession::Stored { id },
                reason: match is_over {
                    true => OpenReason::Stopped,
                    false => OpenReason::Restart,
                },
                in_place_of: None,
                beside: None,
                previous,
            };
            let opened = worker.open(&params).await?;
            owned.lease = opened.lease.map(|lease| token(&session_id, lease));
            owned.is_stopped = false;
            owned.is_given_up = false;
            self.store(owned.clone()).await?;
            *thread.owned.lock_unpoisoned() = owned;
            thread.activity.touch();
            worker.subscribe(&session_id).await?;
            if thread.activity.cut_off() == Some(CutOff::Daemon) {
                // On record before it goes on, as it may be what ended the daemon.
                let may_go_on = !worker.has_interrupted_turn(&session_id).await?
                    || self.may_go_on(thread).await;
                thread.activity.take_cut_off();
                if !may_go_on {
                    return Err(ThreadError::GivenUp);
                }
            }
            worker.restored(&session_id)?;
            worker.activate(&session_id).await?;
            if moved {
                worker.work_in(&session_id, opened.root, &folder).await?;
            }
            worker.tell_warnings(&session_id, &opened.warnings);
            if rests {
                worker.warn(&session_id, RESTS)?;
            }
            Ok(())
        };
        if let Err(error) = opened.await {
            // A crash, maybe of a turn that went on and was not known yet.
            if !worker.is_running() && !matches!(error, ThreadError::GivenUp) {
                thread.activity.cuts_off(CutOff::Worker);
            }
            worker.stop().await;
            return Err(error);
        }
        let worker = Arc::new(worker);
        *thread.worker.lock_unpoisoned() = Some(Arc::clone(&worker));
        Ok(worker)
    }

    async fn store(&self, owned: OwnedSession) -> Result<(), StateError> {
        let state = Arc::clone(&self.0.state);
        smol::unblock(move || {
            halt_at("owning");
            state.own_session(&owned)
        })
        .await
    }

    /// Forgets the lease: no worker has the session, and none is to continue it by itself.
    async fn rest(&self, thread: &Thread) -> Result<(), StateError> {
        thread.activity.take_cut_off();
        let owned = {
            let mut owned = thread.owned.lock_unpoisoned();
            owned.lease = None;
            owned.is_given_up = false;
            owned.clone()
        };
        let stored = self.store(owned).await;
        stored.inspect_err(|error| tracing::error!(%error, "the end of a worker is not recorded"))
    }

    /// Starts a worker for a thread that was in the middle of something, and tries again until there
    /// is one. Its lease on record is what tells a later daemon to do the same.
    async fn go_on(&self, thread: &Arc<Thread>) {
        let mut pause = self.0.workers.idle_poll;
        loop {
            {
                let gate = thread.hold().await;
                // The user stopped or deleted it, or this daemon ends.
                if thread.owned.lock_unpoisoned().lease.is_none()
                    || self.0.closing.load(Ordering::Acquire)
                {
                    return;
                }
                if self.count_crash(thread, true).await {
                    return;
                }
                let Err(error) = self.ensure(thread, &gate, Wish::Continue).await else {
                    return;
                };
                if matches!(error, ThreadError::GivenUp) {
                    return;
                }
                let session = thread.session_id();
                tracing::error!(%error, session, "a thread was not continued");
                if error.is_held_elsewhere() {
                    // Another makima has it, so it is no longer ours to continue.
                    let _ = self.rest(thread).await;
                    return;
                }
            }
            Timer::after(pause).await;
            pause = (pause * 2).min(LONGEST_RETRY);
        }
    }

    /// Has another worker go on with a turn that a crash cut off. It tries once, so that a turn which
    /// crashes every worker comes to rest, and then the user is told.
    async fn recover(&self, thread: &Arc<Thread>) {
        // Whoever has the gate counts the crash too, or the next look does.
        let Some(gate) = thread.gate.try_lock_arc() else {
            return;
        };
        let gate = Arc::new(gate);
        if thread.activity.cut_off().is_none()
            || self.0.closing.load(Ordering::Acquire)
            || self.count_crash(thread, true).await
        {
            return;
        }
        let Err(error) = self.ensure(thread, &gate, Wish::Continue).await else {
            return;
        };
        let session = thread.session_id();
        tracing::error!(%error, session, "a thread was not continued after a crash");
        if error.is_held_elsewhere() {
            let _ = self.rest(thread).await;
            return;
        }
        // This worker crashed too, which the next look counts and tells.
        if thread.activity.cut_off().is_none() {
            thread.activity.happened(Happening::Failed);
        }
    }

    /// Looks into a crash that nobody looked into yet, before another worker starts for whomever.
    /// Returns whether the thread is given up.
    async fn count_crash(&self, thread: &Thread, tells: bool) -> bool {
        let Some(by) = thread.activity.cut_off() else {
            return thread.owned.lock_unpoisoned().is_given_up;
        };
        // Only its worker knows whether it was in a turn, see `resume`.
        if by == CutOff::Daemon {
            return false;
        }
        thread.activity.take_cut_off();
        if self.may_go_on(thread).await {
            return false;
        }
        *thread.failure.lock_unpoisoned() = Some(GIVEN_UP.to_owned());
        self.0.changed.notify(usize::MAX);
        if tells {
            thread.activity.happened(Happening::Failed);
        }
        true
    }

    /// Whether a turn that was cut off just now goes on by itself. On record before it does, as the
    /// turn may be what ends the daemon too.
    async fn may_go_on(&self, thread: &Thread) -> bool {
        let is_given_up = self.was_cut_off_lately(thread);
        let owned = {
            let mut owned = thread.owned.lock_unpoisoned();
            owned.cut_off_ms = Some((self.0.state.now)());
            owned.is_given_up = is_given_up;
            owned.clone()
        };
        let may = !owned.is_given_up;
        if let Err(error) = self.store(owned).await {
            tracing::error!(%error, "it is not recorded that a turn was cut off");
        }
        may
    }

    fn was_cut_off_lately(&self, thread: &Thread) -> bool {
        let now = (self.0.state.now)();
        let last = thread.owned.lock_unpoisoned().cut_off_ms;
        last.is_some_and(|last| u128::from(now.saturating_sub(last)) < RECOVERY_PAUSE.as_millis())
    }

    /// Continues what a daemon before this one left, then looks after the workers: those that nobody
    /// needs are stopped, and those that crashed in a turn are replaced.
    pub(crate) async fn run(&self) {
        let state = Arc::clone(&self.0.state);
        if let Err(error) = smol::unblock(move || state.begins()).await {
            tracing::error!(%error, "a crash of this daemon will not be known");
        }
        for thread in self.all() {
            {
                let owned = thread.owned.lock_unpoisoned();
                if owned.lease.is_none() || owned.is_given_up {
                    continue;
                }
            }
            let threads = self.clone();
            smol::spawn(async move { threads.go_on(&thread).await }).detach();
        }
        loop {
            Timer::after(self.0.workers.idle_poll).await;
            for thread in self.all() {
                if thread.activity.idle_for(IDLE_LIMIT) && thread.running().is_some() {
                    let (threads, thread) = (self.clone(), Arc::clone(&thread));
                    smol::spawn(async move { threads.retire(&thread).await }).detach();
                }
                if thread.activity.cut_off() == Some(CutOff::Worker) {
                    let threads = self.clone();
                    smol::spawn(async move { threads.recover(&thread).await }).detach();
                }
            }
        }
    }

    /// Stops the thread's worker, unless somebody turned up meanwhile.
    async fn retire(&self, thread: &Thread) {
        // Whoever has the gate needs the worker.
        let Some(_gate) = thread.gate.try_lock() else {
            return;
        };
        let Some(worker) = thread.running() else {
            return;
        };
        let session = thread.session_id();
        // What the worker began in the meantime is on its way here.
        match worker.settle(&session).await {
            Ok(()) if thread.activity.idle_for(IDLE_LIMIT) => {}
            // Whoever turned up needs another one.
            Err(WorkerError::Stuck) => {}
            _ => return,
        }
        tracing::info!(
            session,
            pid = worker.pid,
            "nobody needs the worker, stopping it"
        );
        worker.stop().await;
        let _ = self.rest(thread).await;
        thread.worker.lock_unpoisoned().take();
        self.0.changed.notify(usize::MAX);
    }

    /// Stops every worker. Those with a turn under way go on with it when the daemon is back. A job
    /// in the background is over: its agent hears so when somebody uses the thread again.
    pub(crate) async fn shut_down(&self) {
        self.0.closing.store(true, Ordering::Release);
        let stops: Vec<_> = self
            .all()
            .into_iter()
            .map(|thread| {
                let threads = self.clone();
                smol::spawn(async move {
                    let _gate = thread.gate.lock().await;
                    // One that a signal reached first hung up, and is still saving.
                    let worker = thread.worker.lock_unpoisoned().clone();
                    let Some(worker) = worker else {
                        return;
                    };
                    let working = thread.activity.is_working()
                        || thread.activity.cut_off().is_some()
                        || thread.owned.lock_unpoisoned().is_given_up;
                    worker.stop().await;
                    if !working {
                        let _ = threads.rest(&thread).await;
                    }
                    thread.worker.lock_unpoisoned().take();
                })
            })
            .collect();
        let stopped = async {
            for stop in stops {
                stop.await;
            }
        };
        let is_over = async {
            stopped.await;
            true
        };
        let is_late = async {
            Timer::after(self.0.workers.patience + SHUTDOWN_MARGIN).await;
            false
        };
        if !is_over.or(is_late).await {
            tracing::error!("session workers did not stop in time and are killed");
            let workers = self.all().into_iter();
            let kills: Vec<_> = workers
                .filter_map(|thread| thread.worker.lock_unpoisoned().clone())
                .map(|worker| smol::spawn(async move { worker.kill().await }))
                .collect();
            let killed = async {
                for kill in kills {
                    kill.await;
                }
            };
            killed
                .or(async {
                    Timer::after(KILLS_LIMIT).await;
                    tracing::error!("session workers were not killed, and leave by themselves");
                })
                .await;
        }
        let state = Arc::clone(&self.0.state);
        if let Err(error) = smol::unblock(move || state.ends()).await {
            tracing::error!(%error, "the next daemon takes this end for a crash");
        }
    }
}

fn token(session_id: &str, lease: SessionLease) -> LeaseToken {
    LeaseToken {
        session_id: session_id.to_owned(),
        token: lease.token,
        pid: lease.pid,
    }
}

/// Passes on what the agents of its thread do.
fn activity(state: &State, changed: &Arc<Event>, happened: &Happened) -> Activity {
    let happened = happened.clone();
    Activity::new(Arc::clone(&state.now), Arc::clone(changed)).telling(move |session, kind| {
        let _ = happened.send((session.to_owned(), kind));
    })
}

/// Blocks on the disk.
fn launch_request(
    workers: &WorkerOptions,
    cwd: PathBuf,
    session_id: Option<&str>,
    project: Option<String>,
    flags: &[String],
) -> Result<LaunchRequest, ThreadError> {
    let store = format!("--storage-server={}", workers.store.url);
    let started_by = format!("{STARTED_BY_FLAG}={}", program_version());
    let argv = [workers.program.as_os_str(), store.as_ref()]
        .into_iter()
        .chain(flags.iter().map(OsStr::new))
        .chain([OsStr::new(WORKER_COMMAND), started_by.as_ref()])
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
    let mut mounts = workers.mounts.clone();
    if let Some(id) = session_id {
        let offload = workers.state.join(SESSIONS_DIR).join(OFFLOAD_DIR).join(id);
        // A sandbox can only mount what is there.
        fs::create_dir_all(&offload)?;
        mounts.push(Mount::new(offload, Access::Write));
    }
    // A worker that only lists models has no session, and works nowhere.
    let (mounts, exposed) = mounts_for(&mounts, session_id.map(|_| cwd.as_path()));
    Ok(LaunchRequest {
        argv,
        program: workers.program_file.clone(),
        env: workers.env.clone(),
        cwd,
        project,
        mounts,
        exposed,
    })
}
