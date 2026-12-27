//! One worker process and the daemon's connection to it.
//!
//! The daemon is the worker's owner: the worker leaves once this connection ends. It follows the
//! worker's session to know whether an agent works, and never answers what the agents ask, so that
//! waits for a client.

use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    future::{Future, pending},
    io,
    net::Ipv4Addr,
    path::Path,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};

use event_listener::Event;
use futures_lite::{
    AsyncBufReadExt, AsyncWriteExt, FutureExt, StreamExt,
    io::{AsyncRead, BufReader},
};
use makima_domain::{LockExt, id::AgentId};
use makima_protocol::{
    acp::{ContentBlock, PromptMeta, PromptParams, SESSION_PROMPT, SESSION_REQUEST_PERMISSION},
    config::{ConfigureChange, ConfigureParams},
    frontend::{ClientNotice, SessionRestored},
    hello::{ClientId, ClientsParams, HelloParams, HelloResult, PROTOCOL_VERSION, WorkerToken},
    input::{AdmissionOutcome, TitleParams},
    launch::{Launched, Listening, Started},
    method::{
        ANSWERED, ASK_WITHDRAWN, CLIENTS, HELLO, Method, NOTIFY, QUESTION, RequestMethod,
        SESSION_ACTIVATE, SESSION_ADMITTED, SESSION_CONFIGURE, SESSION_FLUSH, SESSION_INPUT,
        SESSION_INTERRUPTED, SESSION_OPEN, SESSION_RESTORED, SESSION_STATE, SESSION_STOP,
        SESSION_SYNC, SESSION_TITLE, SHUTDOWN, SUBSCRIBE, notice, read,
    },
    rpc::{CodecError, Message, Notification, Request, RequestId, RpcError},
    session::{OpenParams, OpenedSession, ShutdownResult},
    subscribe::{SessionParams, SubscribeParams},
    ui::NoticeLevel,
};
use serde_json::Value;
use smol::{
    Timer,
    net::TcpStream,
    process::{Child, ChildStdin, Command},
};
use thiserror::Error;
use ukai_protocol::Ask;

use crate::{
    activity::{Activity, Work},
    launch::LaunchSpec,
    process::{Stranger, detach, end_group, was_killed},
};

/// For [`WorkerOptions::patience`](crate::WorkerOptions::patience). A worker gives its own agents,
/// writers and plugins less than this to end.
pub const PATIENCE: Duration = Duration::from_secs(30);
/// Opening a session and following it reads all of it.
const OPEN_TIMEOUT: Duration = Duration::from_secs(120);
const START_TIMEOUT: Duration = Duration::from_secs(60);
/// Shorter than an adopted worker waits for the daemon's answer.
const ADOPT_TIMEOUT: Duration = Duration::from_secs(5);
pub const STUCK: &str = "the session worker does not answer";
const ENDED: &str = "it ended";
/// How long agents may take to end their turns when the user stops a thread.
const TURNS_LIMIT: Duration = Duration::from_secs(10);
const KILL_TIMEOUT: Duration = Duration::from_secs(2);
const DAEMON_NAME: &str = "daemon";
/// Of what a worker prints, for the error when it does not start.
const KEPT_LINES: usize = 20;
/// Lines on their way to a client that does not read. Past that the worker waits, and drops the
/// client in the end.
const READ_AHEAD: usize = 64;

#[derive(Debug, Error)]
pub enum WorkerError {
    #[error("the session worker did not start: {0}")]
    NotStarted(String),
    #[error("the session worker is gone")]
    Gone,
    #[error("{STUCK}")]
    Stuck,
    #[error("the prompt was not taken: {0}")]
    PromptRefused(String),
    #[error("{0}")]
    Refused(#[from] RpcError),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("cannot reach the session worker: {0}")]
    Io(#[from] io::Error),
}

pub(crate) struct Worker {
    pub(crate) pid: u32,
    pub(crate) needs_login: bool,
    /// What it said about its start, as what it goes without.
    pub(crate) warnings: Vec<String>,
    listening: Listening,
    /// As [`WorkerOptions::patience`](crate::WorkerOptions::patience).
    patience: Duration,
    /// The worker takes its end for ours, until it knows its owner. `None` for one that a makima
    /// started.
    _stdin: Option<ChildStdin>,
    kill: flume::Sender<()>,
    /// Closes once the process is over and `status` is there.
    gone: flume::Receiver<Infallible>,
    status: Arc<Mutex<Option<String>>>,
    /// The daemon ended it, so its end is no news.
    stopping: AtomicBool,
    control: Control,
}

type Answer = Result<Value, RpcError>;

struct Control {
    last_request: AtomicI64,
    waiting: Arc<Waiting>,
    /// Closes once everything that the worker said is known, and that it is gone.
    heard: flume::Receiver<Infallible>,
}

/// Who waits for a line of the worker. Emptied when the connection ends, which tells them.
#[derive(Default)]
struct Waiting {
    /// Dropping it ends the connection.
    lines: Mutex<Option<flume::Sender<String>>>,
    over: AtomicBool,
    ended: Event,
    answers: Mutex<HashMap<RequestId, flume::Sender<Answer>>>,
    admissions: Mutex<HashMap<RequestId, flume::Sender<AdmissionOutcome>>>,
}

impl Worker {
    /// Starts a process and connects to it. What it is doing goes to `activity`.
    pub(crate) async fn launch(
        spec: &LaunchSpec,
        store_token: &str,
        patience: Duration,
        activity: Arc<Activity>,
    ) -> Result<Self, WorkerError> {
        let not_started = |error: String| WorkerError::NotStarted(error);
        let mut child = command(spec)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| not_started(format!("{}: {error}", spec.argv[0])))?;
        let pid = child.id();
        let (Some(mut stdin), Some(stdout), Some(stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            return Err(not_started("it has no pipes".to_owned()));
        };
        // The environment of a process can be read by what runs beside it in its sandbox. One that
        // ended already says why below.
        let _ = stdin.write_all(format!("{store_token}\n").as_bytes()).await;
        let _ = stdin.flush().await;
        let printed = Arc::new(Mutex::new(VecDeque::new()));
        smol::spawn(keep_last_lines(stderr, pid, Arc::clone(&printed))).detach();
        let started = match within(START_TIMEOUT, started(stdout)).await {
            Ok(started) => started,
            Err(error) => {
                let printed = Vec::from(printed.lock_unpoisoned().clone()).join("\n");
                return Err(not_started(
                    [error.to_string(), printed].join("\n").trim().to_owned(),
                ));
            }
        };
        let Started {
            listening,
            warnings,
        } = started;
        let (stream, _) = within(START_TIMEOUT, dial(&listening, DAEMON_NAME, true)).await?;
        tracing::info!(pid, port = listening.port, "session worker started");
        let (kill, gone, status) = watch(child, pid, Arc::clone(&activity));
        Ok(Self {
            pid,
            needs_login: listening.needs_login,
            warnings,
            listening,
            patience,
            _stdin: Some(stdin),
            kill,
            gone,
            status,
            stopping: AtomicBool::new(false),
            control: Control::over(stream, activity),
        })
    }

    /// Connects to a worker that a makima started, as its owner from now on.
    pub(crate) async fn adopt(
        pid: u32,
        listening: Listening,
        patience: Duration,
        activity: Arc<Activity>,
    ) -> Result<Self, WorkerError> {
        let process = Stranger::find(pid)?;
        let (stream, _) = within(ADOPT_TIMEOUT, dial(&listening, DAEMON_NAME, true)).await?;
        let control = Control::over(stream, Arc::clone(&activity));
        let waiting = Arc::clone(&control.waiting);
        let (kill, gone, status) = watch_stranger(process, pid, waiting, activity);
        Ok(Self {
            pid,
            needs_login: listening.needs_login,
            warnings: Vec::new(),
            listening,
            patience,
            _stdin: None,
            kill,
            gone,
            status,
            stopping: AtomicBool::new(false),
            control,
        })
    }

    /// Ends the daemon's connection. A worker that is ours leaves then.
    pub(crate) fn hang_up(&self) {
        self.control.waiting.hang_up();
    }

    pub(crate) fn is_running(&self) -> bool {
        self.status.lock_unpoisoned().is_none()
            && !self.control.waiting.over.load(Ordering::Acquire)
    }

    /// How the process ended by itself. `None` while it is there, or the daemon sees to its end.
    pub(crate) fn crash(&self) -> Option<String> {
        self.status
            .lock_unpoisoned()
            .clone()
            .filter(|_| !self.stopping.load(Ordering::Acquire))
    }

    /// Resolves once the process is over.
    pub(crate) async fn ended(&self) {
        let _ = self.gone.recv_async().await;
    }

    pub(crate) async fn open(&self, params: &OpenParams) -> Result<OpenedSession, WorkerError> {
        let opened = self.control.request::<SESSION_OPEN>(params);
        within(OPEN_TIMEOUT, opened).await
    }

    /// The session came out of the store, and what was cut off in it goes on: the worker wakes the
    /// subagents that were in a turn. The main agent goes on by itself once it may run.
    pub(crate) fn restored(&self, session_id: &str) -> Result<(), WorkerError> {
        let restored = SessionRestored {
            session_id: session_id.to_owned(),
        };
        self.control.notify::<SESSION_RESTORED>(&restored)
    }

    /// Follows the session, and lets its agents run.
    pub(crate) async fn follow(&self, session_id: &str) -> Result<(), WorkerError> {
        self.subscribe(session_id).await?;
        self.activate(session_id).await
    }

    /// Follows the session, whose agents wait for [`Self::activate`].
    pub(crate) async fn subscribe(&self, session_id: &str) -> Result<(), WorkerError> {
        let subscribe = SubscribeParams {
            session_id: session_id.to_owned(),
            after_ord: None,
            log_version: None,
            held: false,
        };
        within(OPEN_TIMEOUT, self.control.request::<SUBSCRIBE>(&subscribe)).await?;
        Ok(())
    }

    /// Whether an agent goes on with a turn that was cut off, once it may run.
    pub(crate) async fn has_interrupted_turn(&self, session_id: &str) -> Result<bool, WorkerError> {
        let known = named(session_id);
        let interrupted = self.control.request::<SESSION_INTERRUPTED>(&known);
        Ok(within(OPEN_TIMEOUT, interrupted).await?.turns > 0)
    }

    /// Lets the agents run.
    pub(crate) async fn activate(&self, session_id: &str) -> Result<(), WorkerError> {
        self.control
            .notify::<SESSION_ACTIVATE>(&named(session_id))?;
        self.settle(session_id).await
    }

    /// The main agent works in another folder from now on.
    pub(crate) async fn work_in(
        &self,
        session_id: &str,
        agent: AgentId,
        folder: &Path,
    ) -> Result<(), WorkerError> {
        let params = ConfigureParams {
            session_id: session_id.to_owned(),
            agent,
            incarnation: None,
            change: ConfigureChange::Cwd {
                path: folder.to_string_lossy().into_owned(),
            },
        };
        let changed = self.control.request::<SESSION_CONFIGURE>(&params);
        within(OPEN_TIMEOUT, changed).await?;
        Ok(())
    }

    /// Has every agent end its turn as after a cancel by the user, and waits for that. One that takes
    /// too long is cut off with the worker.
    pub(crate) async fn stop_turns(&self, session_id: &str, activity: &Activity) {
        if !activity.is_working() {
            return;
        }
        activity.stops();
        if let Err(error) = self.control.notify::<SESSION_STOP>(&named(session_id)) {
            return tracing::warn!(pid = self.pid, %error, "a worker was not asked to stop");
        }
        let rests = async {
            loop {
                let changed = activity.changed();
                if !activity.is_working() {
                    return true;
                }
                changed.await;
            }
        };
        if !rests.or(after(TURNS_LIMIT)).await {
            tracing::warn!(pid = self.pid, session_id, "a turn did not end in time");
        }
    }

    /// Returns once everything that happened in the session so far is known here.
    pub(crate) async fn settle(&self, session_id: &str) -> Result<(), WorkerError> {
        let known = named(session_id);
        let settled = self.control.request::<SESSION_SYNC>(&known);
        within(self.patience, settled).await
    }

    /// Returns once an agent has the prompt. A worker that is slow after that has it nevertheless, and
    /// whoever sent it again would have the agent get it twice.
    pub(crate) async fn prompt(&self, session_id: &str, text: String) -> Result<(), WorkerError> {
        let params = PromptParams {
            session_id: session_id.to_owned(),
            prompt: vec![ContentBlock::Text { text }],
            meta: PromptMeta::default(),
        };
        match within(self.patience, self.control.prompt(&params)).await? {
            AdmissionOutcome::Admitted(_) => match self.settle(session_id).await {
                Err(error @ WorkerError::Stuck) => {
                    tracing::warn!(pid = self.pid, session_id, %error, "it has the prompt already");
                    Ok(())
                }
                settled => settled,
            },
            AdmissionOutcome::Refused(reason) => Err(WorkerError::PromptRefused(reason)),
        }
    }

    /// Returns once everything that happened in the session so far is saved, so that a worker which
    /// crashes after that has lost none of it.
    pub(crate) async fn saved(&self, session_id: &str) -> Result<(), WorkerError> {
        self.control
            .request::<SESSION_FLUSH>(&named(session_id))
            .await
    }

    pub(crate) async fn request<M: RequestMethod>(
        &self,
        params: &M::Params,
    ) -> Result<M::Result, WorkerError> {
        self.control.request::<M>(params).await
    }

    /// Clients of the worker show this until the user takes it away.
    pub(crate) fn warn(&self, session_id: &str, text: &str) -> Result<(), WorkerError> {
        let notice = ClientNotice {
            session_id: session_id.to_owned(),
            text: text.to_owned(),
            level: NoticeLevel::Warn,
            key: None,
            agent_id: None,
            turn_id: None,
            timeout_ms: Some(0),
        };
        self.control.notify::<NOTIFY>(&notice)
    }

    /// Has clients show what its start and the open of the session had to say.
    pub(crate) fn tell_warnings(&self, session_id: &str, of_session: &[String]) {
        for text in self.warnings.iter().chain(of_session) {
            tracing::warn!(session_id, text, "a thread started with a warning");
            if let Err(error) = self.warn(session_id, text) {
                tracing::debug!(%error, "a worker was not warned");
            }
        }
    }

    pub(crate) async fn rename(&self, session_id: &str, title: String) -> Result<(), WorkerError> {
        let renamed = TitleParams {
            session_id: session_id.to_owned(),
            title,
        };
        self.control.notify::<SESSION_TITLE>(&renamed)?;
        self.settle(session_id).await
    }

    /// Opens a connection of its own for a client.
    pub(crate) async fn connect(
        &self,
        client: &str,
        activity: &Activity,
    ) -> Result<Socket, WorkerError> {
        let (stream, id) = within(START_TIMEOUT, dial(&self.listening, client, false)).await?;
        activity.connected(id);
        Ok(stream)
    }

    /// Has the worker save its sessions and exit, and kills it when it does not. Nothing that it did
    /// comes to the activity of its thread afterwards, which is the next worker's.
    pub(crate) async fn stop(&self) -> Vec<String> {
        self.stopping.store(true, Ordering::Release);
        let saved = within(self.patience, self.control.request::<SHUTDOWN>(&()));
        let unsaved = match saved.await {
            Ok(ShutdownResult { unsaved, .. }) => unsaved,
            Err(error) => {
                tracing::warn!(pid = self.pid, %error, "session worker not saved");
                Vec::new()
            }
        };
        for notice in &unsaved {
            tracing::error!(pid = self.pid, notice, "a session worker lost records");
        }
        self.control.waiting.hang_up();
        let over = async {
            self.ended().await;
            let _ = self.control.heard.recv_async().await;
            true
        };
        if over.or(after(self.patience)).await {
            return unsaved;
        }
        tracing::error!(pid = self.pid, "a session worker was stuck and is killed");
        self.kill().await;
        unsaved
    }

    pub(crate) async fn kill(&self) {
        let _ = self.kill.try_send(());
        self.ended()
            .or(async {
                after(KILL_TIMEOUT).await;
            })
            .await;
    }
}

impl Drop for Worker {
    /// One that nobody has any more leaves.
    fn drop(&mut self) {
        self.hang_up();
    }
}

async fn after(limit: Duration) -> bool {
    Timer::after(limit).await;
    false
}

async fn within<T>(
    limit: Duration,
    work: impl Future<Output = Result<T, WorkerError>>,
) -> Result<T, WorkerError> {
    work.or(async {
        Timer::after(limit).await;
        Err(WorkerError::Stuck)
    })
    .await
}

fn named(session_id: &str) -> SessionParams {
    SessionParams {
        session_id: session_id.to_owned(),
    }
}

fn command(spec: &LaunchSpec) -> Command {
    let mut command = std::process::Command::new(&spec.argv[0]);
    command
        .args(&spec.argv[1..])
        .envs(&spec.env)
        .current_dir(&spec.cwd);
    detach(&mut command);
    command.into()
}

/// Waits until the worker tells where it listens.
async fn started(stdout: impl AsyncRead + Unpin) -> Result<Started, WorkerError> {
    let mut lines = BufReader::new(stdout).split(b'\n');
    while let Some(line) = lines.next().await {
        match serde_json::from_slice(&line?) {
            Ok(Launched::Ready(started)) => return Ok(started),
            Ok(Launched::Failed { chain }) => return Err(io::Error::other(chain.join(": ")).into()),
            // A plugin may print while it loads.
            Ok(Launched::Other) | Err(_) => {}
        }
    }
    Err(io::Error::other("it ended before it was ready").into())
}

async fn keep_last_lines(
    output: impl AsyncRead + Unpin,
    pid: u32,
    kept: Arc<Mutex<VecDeque<String>>>,
) {
    let mut lines = BufReader::new(output).split(b'\n');
    while let Some(Ok(line)) = lines.next().await {
        let line = String::from_utf8_lossy(&line).trim_end().to_owned();
        tracing::warn!(pid, line, "a session worker printed");
        let mut kept = kept.lock_unpoisoned();
        if kept.len() == KEPT_LINES {
            kept.pop_front();
        }
        kept.push_back(line);
    }
}

type Watched = (
    flume::Sender<()>,
    flume::Receiver<Infallible>,
    Arc<Mutex<Option<String>>>,
);

/// Waits for the end of the process in a task of its own.
fn watch(mut child: Child, pid: u32, activity: Arc<Activity>) -> Watched {
    let (kill, killed) = flume::bounded(1);
    let (going, gone) = flume::bounded(0);
    let status = Arc::new(Mutex::new(None));
    let known = Arc::clone(&status);
    smol::spawn(async move {
        let over = child.status();
        let killing = async {
            if killed.recv_async().await.is_ok()
                && let Err(error) = child.kill()
            {
                tracing::warn!(pid, %error, "a session worker was not killed");
            }
            pending().await
        };
        let ended = match over.or(killing).await {
            Ok(status) => {
                if was_killed(status) {
                    end_group(pid);
                }
                status.to_string()
            }
            Err(error) => error.to_string(),
        };
        tracing::info!(pid, status = ended, "session worker exited");
        *known.lock_unpoisoned() = Some(ended);
        activity.worker_ended();
        drop(going);
    })
    .detach();
    (kill, gone, status)
}

/// The same for a process that is no child of ours. How it ended is not known.
fn watch_stranger(
    process: Stranger,
    pid: u32,
    connection: Arc<Waiting>,
    activity: Arc<Activity>,
) -> Watched {
    let (kill, killed) = flume::bounded(1);
    let (going, gone) = flume::bounded(0);
    let status = Arc::new(Mutex::new(None));
    let known = Arc::clone(&status);
    smol::spawn(async move {
        let over = async {
            if cfg!(not(unix)) {
                connection.ended().await;
            }
            process.ended().await;
        };
        let killing = async {
            if killed.recv_async().await.is_ok()
                && let Err(error) = process.kill()
            {
                tracing::warn!(pid, %error, "a session worker was not killed");
            }
            pending().await
        };
        over.or(killing).await;
        tracing::info!(pid, "adopted session worker exited");
        *known.lock_unpoisoned() = Some(ENDED.to_owned());
        activity.worker_ended();
        drop(going);
    })
    .detach();
    (kill, gone, status)
}

/// A connection after the hello, with the name that the worker has for it.
async fn dial(
    listening: &Listening,
    client: &str,
    owner: bool,
) -> Result<(Socket, ClientId), WorkerError> {
    let stream = TcpStream::connect((Ipv4Addr::LOCALHOST, listening.port)).await?;
    stream.set_nodelay(true)?;
    let mut socket = Socket {
        reader: BufReader::new(stream.clone()),
        writer: stream,
    };
    let hello = HelloParams {
        protocol_version: PROTOCOL_VERSION,
        token: WorkerToken(listening.token.0.clone()),
        client: client.to_owned(),
        owner,
    };
    let id = RequestId::Number(0);
    let request = Request::new(id, HELLO, &hello).map_err(CodecError::from)?;
    let line = Message::Request(request).encode()?;
    socket.writer.write_all(line.as_bytes()).await?;
    let mut answer = String::new();
    if socket.reader.read_line(&mut answer).await? == 0 {
        return Err(WorkerError::Gone);
    }
    let Message::Response(response) = Message::decode(&answer)? else {
        return Err(WorkerError::Gone);
    };
    let HelloResult { client, .. } = response.into_result()?;
    Ok((socket, client))
}

pub(crate) struct Socket {
    pub(crate) reader: BufReader<TcpStream>,
    pub(crate) writer: TcpStream,
}

/// Names an ask of an agent: whoever asks, and which of its asks. ACP keeps it in `_meta`.
fn key_of(params: &Value) -> Option<String> {
    let ask = params
        .get("ask")
        .or_else(|| params.get("_meta")?.get("ask"));
    ask.map(ToString::to_string)
}

/// The lines of one connection both ways. It ends when `to_worker` is dropped, and `from_worker`
/// ends with it.
pub(crate) struct Channel {
    pub(crate) from_worker: flume::Receiver<String>,
    pub(crate) to_worker: flume::Sender<String>,
}

impl Channel {
    pub(crate) fn over(socket: Socket) -> Self {
        let Socket {
            mut reader,
            mut writer,
        } = socket;
        let (read, from_worker) = flume::bounded(READ_AHEAD);
        let (to_worker, lines) = flume::unbounded::<String>();
        let reading = async move {
            loop {
                let mut line = String::new();
                match reader.read_line(&mut line).await {
                    Ok(1..) if line.ends_with('\n') => {}
                    _ => return,
                }
                if read.send_async(line).await.is_err() {
                    return pending().await;
                }
            }
        };
        let writing = async move {
            while let Ok(line) = lines.recv_async().await {
                if writer.write_all(line.as_bytes()).await.is_err() {
                    return;
                }
            }
            let _ = writer.close().await;
        };
        smol::spawn(reading.or(writing)).detach();
        Self {
            from_worker,
            to_worker,
        }
    }
}

impl Control {
    fn over(socket: Socket, activity: Arc<Activity>) -> Self {
        let Channel {
            from_worker,
            to_worker,
        } = Channel::over(socket);
        let waiting = Arc::new(Waiting {
            lines: Mutex::new(Some(to_worker)),
            ..Waiting::default()
        });
        let known = Arc::clone(&waiting);
        let (hearing, heard) = flume::bounded(0);
        smol::spawn(async move {
            while let Ok(line) = from_worker.recv_async().await {
                if let Err(error) = known.on_line(&line, &activity) {
                    tracing::warn!(%error, "a line of a session worker was not understood");
                }
            }
            known.end();
            activity.worker_ended();
            drop::<flume::Sender<Infallible>>(hearing);
        })
        .detach();
        Self {
            last_request: AtomicI64::new(0),
            waiting,
            heard,
        }
    }

    fn send(&self, line: String) -> Result<(), WorkerError> {
        let sent = {
            let lines = self.waiting.lines.lock_unpoisoned();
            lines.as_ref().ok_or(WorkerError::Gone)?.send(line)
        };
        sent.map_err(|_| {
            // The task that reads hears of it a moment later. Until then whoever gets this error
            // would take the worker for one that runs, and start no other.
            self.waiting.end();
            WorkerError::Gone
        })
    }

    fn notify<M: Method>(&self, params: &M::Params) -> Result<(), WorkerError> {
        self.send(notice::<M>(params)?)
    }

    fn encode<M: RequestMethod>(
        &self,
        params: &M::Params,
    ) -> Result<(RequestId, String), WorkerError> {
        let id = RequestId::Number(self.last_request.fetch_add(1, Ordering::Relaxed) + 1);
        let request = Request::new(id.clone(), M::NAME, params).map_err(CodecError::from)?;
        Ok((id, Message::Request(request).encode()?))
    }

    async fn request<M: RequestMethod>(
        &self,
        params: &M::Params,
    ) -> Result<M::Result, WorkerError> {
        let (id, line) = self.encode::<M>(params)?;
        let answer = self.waiting.wait_for(&self.waiting.answers, id)?;
        self.send(line)?;
        let value = answer.recv_async().await.map_err(|_| WorkerError::Gone)??;
        Ok(serde_json::from_value(value).map_err(CodecError::from)?)
    }

    /// The answer to a prompt comes at the end of its turn, so nobody waits for that.
    async fn prompt(&self, params: &PromptParams) -> Result<AdmissionOutcome, WorkerError> {
        let (id, line) = self.encode::<SESSION_PROMPT>(params)?;
        let admitted = self.waiting.wait_for(&self.waiting.admissions, id)?;
        self.send(line)?;
        admitted.recv_async().await.map_err(|_| WorkerError::Gone)
    }
}

impl Waiting {
    fn wait_for<T>(
        &self,
        waiting: &Mutex<HashMap<RequestId, flume::Sender<T>>>,
        id: RequestId,
    ) -> Result<flume::Receiver<T>, WorkerError> {
        let (reply, answer) = flume::bounded(1);
        let mut waiting = waiting.lock_unpoisoned();
        // Under the lock: `end` empties the map after it said so.
        if self.over.load(Ordering::Acquire) {
            return Err(WorkerError::Gone);
        }
        waiting.insert(id, reply);
        Ok(answer)
    }

    async fn ended(&self) {
        loop {
            let ended = self.ended.listen();
            if self.over.load(Ordering::Acquire) {
                return;
            }
            ended.await;
        }
    }

    fn hang_up(&self) {
        self.lines.lock_unpoisoned().take();
    }

    fn end(&self) {
        self.over.store(true, Ordering::Release);
        self.ended.notify(usize::MAX);
        self.answers.lock_unpoisoned().clear();
        self.admissions.lock_unpoisoned().clear();
    }

    fn on_line(&self, line: &str, activity: &Activity) -> Result<(), CodecError> {
        match Message::decode(line)? {
            Message::Notification(Notification { method, params, .. }) => match method.as_str() {
                SESSION_INPUT => {
                    let input = read::<SESSION_INPUT>(params)?;
                    activity.agent(input.agent, Work::of(&input));
                }
                CLIENTS => {
                    let ClientsParams { clients } = read::<CLIENTS>(params)?;
                    activity.clients(clients);
                }
                ANSWERED | ASK_WITHDRAWN => {
                    if let Some(key) = key_of(&params) {
                        activity.settled(&key);
                    }
                }
                SESSION_ADMITTED => {
                    let admitted = read::<SESSION_ADMITTED>(params)?;
                    if let Some(reply) = self.admissions.lock_unpoisoned().remove(&admitted.request)
                    {
                        let _ = reply.send(admitted.outcome);
                    }
                }
                SESSION_STATE => {
                    let state = read::<SESSION_STATE>(params)?;
                    activity.saves(state.save_error.is_none());
                    if let Some(end) = state.ended {
                        tracing::warn!(session = state.session_id, ?end, "a thread was stopped");
                        // The worker saves nothing any more, so it goes.
                        self.hang_up();
                    }
                }
                _ => {}
            },
            Message::Response(response) => {
                let reply = response
                    .id
                    .as_ref()
                    .and_then(|id| self.answers.lock_unpoisoned().remove(id));
                if let Some(reply) = reply {
                    let _ = reply.send(response.into_result());
                }
            }
            // Agents ask every client. The daemon is none that could answer.
            Message::Request(Request { method, params, .. }) => {
                let ask = match method.as_str() {
                    SESSION_REQUEST_PERMISSION => Some(Ask::Permission),
                    QUESTION => Some(Ask::Question),
                    _ => None,
                };
                if let Some((ask, key)) = ask.zip(key_of(&params)) {
                    activity.asked(key, ask);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use makima_protocol::input::Admission;

    use super::*;

    #[test]
    fn a_line_that_is_no_text_does_not_end_what_a_worker_prints() {
        let kept = Arc::default();
        smol::block_on(keep_last_lines(&b"\xff\nlast\n"[..], 1, Arc::clone(&kept)));
        assert_eq!(*kept.lock_unpoisoned(), ["\u{fffd}", "last"]);
        let ready = br#"{"type":"ready","port":7,"token":"","needs_login":false}"#;
        let said = [&b"\xff\n"[..], ready, b"\n"].concat();
        let started = smol::block_on(started(said.as_slice())).unwrap();
        assert_eq!(started.listening.port, 7);
    }

    #[test]
    fn a_prompt_that_a_slow_worker_took_is_not_refused() {
        let (to_worker, lines) = flume::unbounded();
        let waiting = Arc::new(Waiting {
            lines: Mutex::new(Some(to_worker)),
            ..Waiting::default()
        });
        let (kill, _killed) = flume::unbounded();
        let (_gone, gone) = flume::unbounded();
        let worker = Worker {
            pid: 0,
            needs_login: false,
            warnings: Vec::new(),
            listening: Listening {
                port: 0,
                token: WorkerToken(String::new()),
                needs_login: false,
            },
            patience: Duration::from_millis(50),
            _stdin: None,
            kill,
            gone,
            status: Arc::default(),
            stopping: AtomicBool::new(false),
            control: Control {
                last_request: AtomicI64::new(0),
                waiting: Arc::clone(&waiting),
                heard: flume::bounded(0).1,
            },
        };
        let taken = std::thread::spawn(move || {
            let prompt = Message::decode(&lines.recv().unwrap()).unwrap();
            let Message::Request(Request { id, .. }) = prompt else {
                panic!("the prompt comes first");
            };
            let reply = waiting.admissions.lock_unpoisoned().remove(&id).unwrap();
            let admitted = Admission {
                presentation: 1,
                starting: true,
            };
            reply.send(AdmissionOutcome::Admitted(admitted)).unwrap();
            // It does not get to anything else.
            lines
        });
        let prompted = smol::block_on(worker.prompt("session", "hello".to_owned()));
        taken.join().unwrap();
        assert!(prompted.is_ok(), "{prompted:?}");
    }

    /// The task that reads has not heard of it yet: here there is none.
    #[test]
    fn a_worker_that_cannot_be_told_anything_does_not_run() {
        let (to_worker, lines) = flume::unbounded();
        let control = Control {
            last_request: AtomicI64::new(0),
            waiting: Arc::new(Waiting {
                lines: Mutex::new(Some(to_worker)),
                ..Waiting::default()
            }),
            heard: flume::bounded(0).1,
        };
        assert!(control.send(String::new()).is_ok());
        assert!(!control.waiting.over.load(Ordering::Acquire));
        drop(lines);
        assert!(matches!(
            control.send(String::new()),
            Err(WorkerError::Gone)
        ));
        assert!(control.waiting.over.load(Ordering::Acquire));
    }
}
