use std::collections::HashMap;
use std::env;
use std::io::{BufRead, BufReader, ErrorKind, Result as IoResult};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use event_listener::{Event, Listener};
use makima_agent::CallFeed;
use makima_agent::calls::CallStatus;
use makima_agent::cancel::CancelToken;
use makima_agent::shell::{ResolvedShell, command};
#[cfg(test)]
use makima_config::Shell;
use makima_domain::LockExt;
use makima_lua_macro::{lua_fn, lua_table};
use makima_storage::paths::expand_tilde;
use mlua::{FromLua, Function, Lua, RegistryKey, Result as LuaResult, Value};
use serde::{Deserialize, Serialize};

use crate::api::env::resolved_shell;

use crate::api::registry::release_keys;
use crate::api::util::command::{UiAction, WinView, for_acting_client, ui_roundtrip, ui_send};
use crate::api::util::lua_serde::{
    LuaStringish, from_lua, from_lua_data, from_lua_serde, into_lua_serde, optional_stringish_map,
    table_expected,
};
use crate::api::util::pair::{Pair, err_pair, pair, try_pair};
use crate::plugin_permissions::PluginPermissions;
use crate::runtime::{
    LUA_MEMORY_LIMIT, TaskCell, active_task, active_task_id, job_task_id,
    loading_plugin_generation, lock_cell, with_jobs,
};

const READER_BUF_SIZE: usize = 8 * 1024;
/// Longest line a job reader hands on when `max_line_bytes` sets no cap of
/// its own. A line that never ends still stays out of the shared heap.
const DEFAULT_MAX_LINE_BYTES: usize = LUA_MEMORY_LIMIT / 8;
const LINE_CUT_MARKER: &str = "...";
/// Unread output a job may queue while Lua is busy. Past this its readers
/// wait, so the pipe fills and the child blocks on write until callbacks
/// catch up. Far above what a job normally has unread, so only a runaway
/// command ever meets it.
const JOB_QUEUE_BYTES: usize = 16 * 1024 * 1024;
/// How far a full queue drains before its readers go on. Waking them for
/// every freed line costs a cross-thread wake per line.
const JOB_QUEUE_RESUME: usize = JOB_QUEUE_BYTES / 2;
const STDOUT_STREAM: &str = "stdout";
const STDERR_STREAM: &str = "stderr";
const UTF8_CONTINUATION_MASK: u8 = 0xC0;
const UTF8_CONTINUATION_BITS: u8 = 0x80;
/// How long a job that never runs dry may keep the Lua thread.
const DELIVERY_SLICE: Duration = Duration::from_millis(10);
/// The pause after it. The executor polls the loop that takes new requests
/// only when it runs out of ready tasks, so a bare yield would not do.
const DELIVERY_PAUSE: Duration = Duration::from_millis(1);
const DEFAULT_JOBWAIT_MS: u64 = 30_000;
const DEFAULT_TOPLINE: i64 = 1;
const JOBSTART_OPTS_TYPE: &str = "jobstart options";
const ON_STDOUT_KEY: &str = "on_stdout";
const ON_STDERR_KEY: &str = "on_stderr";
const ON_EXIT_KEY: &str = "on_exit";
const EMPTY_ARGV_ERR: &str = "jobstart: empty argv";
const COMMAND_TYPE_ERR: &str = "jobstart: command must be string or table of strings";
const UNKNOWN_JOB_ERR: &str = "unknown job id or already waited";
const LOST_EXIT_ERR: &str = "the job ended without reporting its exit";

#[derive(Clone)]
pub(crate) enum JobEvent {
    Stdout(Line),
    Stderr(Line),
    Exit(i32),
}

#[derive(Clone)]
pub(crate) struct Line {
    pub text: String,
    /// Its length before `max_line_bytes` cut it, so a caller can say how
    /// much was dropped.
    pub bytes: u64,
}

#[cfg(test)]
impl From<&str> for Line {
    fn from(text: &str) -> Self {
        Self {
            text: text.to_owned(),
            bytes: text.len() as u64,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) enum JobOwner {
    Task(u64),
    Plugin(Arc<str>),
    PluginCandidate { plugin: Arc<str>, generation: u64 },
}

struct JobMeta {
    owner: JobOwner,
    pid: u32,
    callbacks: JobCallbacks,
    event_rx: Option<JobEvents>,
    _queue: QueueOwner,
    /// Stdout and stderr lines a timed-out `jobwait` read, for the next one.
    waited_lines: (Vec<String>, Vec<String>),
    /// Until the job is killed for it.
    call: Option<JobCall>,
}

/// The tool call that a job runs for.
pub(crate) struct JobCall {
    cancel: CancelToken,
    feed: Arc<CallFeed>,
}

impl JobCall {
    /// `None` for other tasks, whose token says nothing about a cancel, and for
    /// what a call starts after its cancel, to clean up.
    fn of(task: &TaskCell) -> Option<Self> {
        let feed = task.live.clone()?;
        let cancel = task.cancel.clone();
        (!cancel.is_cancelled()).then_some(Self { cancel, feed })
    }

    /// The end of a call fires its token too, and what it left behind goes on.
    fn is_cut_off(&self) -> bool {
        self.cancel.is_cancelled() && self.feed.status() != CallStatus::Ended
    }
}

/// A child no thread waits for yet. Dropping it kills and reaps the child, so
/// a start that fails halfway leaves nothing running.
struct StartingChild(Option<Child>);

impl Drop for StartingChild {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            kill_process_group(child.id());
            // Windows leaves no zombies, and there the kill may not have run yet.
            #[cfg(unix)]
            let _ = child.wait();
        }
    }
}

/// How to spawn a job's process.
#[derive(Default)]
pub(crate) struct JobSpawn {
    pub cwd: Option<String>,
    pub env: HashMap<String, String>,
    /// Start from an empty environment instead of inheriting makima's.
    pub clear_env: bool,
    pub pipe_stdin: bool,
    /// Longest line a reader hands on; the rest of a longer line is skipped
    /// unread. `None` is [`DEFAULT_MAX_LINE_BYTES`].
    pub max_line_bytes: Option<usize>,
    pub call: Option<JobCall>,
}

#[derive(Default)]
pub(crate) struct JobCallbacks {
    pub on_stdout: Option<RegistryKey>,
    pub on_stderr: Option<RegistryKey>,
    pub on_exit: Option<RegistryKey>,
}

pub(crate) struct StartedJob {
    pub id: u32,
    pub pid: u32,
    /// Present only when the job was spawned with `pipe_stdin`.
    pub stdin: Option<ChildStdin>,
    /// Set once the process has been reaped, after which its pid may name
    /// another process and must not be signalled.
    pub reaped: Arc<AtomicBool>,
}

pub(crate) struct JobStore {
    jobs: HashMap<u32, JobMeta>,
    next_id: u32,
    released: ReleasedReceivers,
}

/// Receivers whose `jobwait` future died. A `Drop` can run inside a Luau GC
/// sweep, where any call into the VM aborts, so the receiver parks here and
/// the next safe point gives it back to the store.
type ReleasedReceivers = Arc<Mutex<Vec<(u32, JobEvents)>>>;

pub(crate) struct CheckedOutReceiver {
    job_id: u32,
    receiver: Option<JobEvents>,
    released: ReleasedReceivers,
}

#[derive(Clone, Debug)]
pub(crate) enum JobCommand {
    Shell(String),
    Argv(Vec<String>),
}

impl JobCommand {
    fn build(&self, shell: impl Into<ResolvedShell>) -> Command {
        match self {
            Self::Shell(cmd) => command(shell, cmd),
            Self::Argv(argv) => {
                let mut command = Command::new(&argv[0]);
                command.args(&argv[1..]);
                command
            }
        }
    }
}

impl FromLua for JobCommand {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        match value {
            Value::String(cmd) => Ok(Self::Shell(cmd.to_str()?.to_string())),
            Value::Table(_) => {
                let argv: Vec<String> = from_lua::<Vec<LuaStringish>>(value)?
                    .into_iter()
                    .map(String::from)
                    .collect();
                if argv.is_empty() {
                    return Err(mlua::Error::runtime(EMPTY_ARGV_ERR));
                }
                Ok(Self::Argv(argv))
            }
            _ => Err(mlua::Error::runtime(COMMAND_TYPE_ERR)),
        }
    }
}

/// `owner` in `jobstart` options: how long the job may outlive its caller.
#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum JobLifetime {
    #[default]
    Task,
    Plugin,
}

impl JobLifetime {
    pub(crate) fn resolve(self, lua: &Lua, plugin: &Arc<str>, api: &str) -> LuaResult<JobOwner> {
        match self {
            Self::Task => job_task_id(lua).map(JobOwner::Task).ok_or_else(|| {
                mlua::Error::runtime(format!("{api}: no active task; use owner = \"plugin\""))
            }),
            Self::Plugin => Ok(loading_plugin_generation(lua, plugin)
                .map(|generation| JobOwner::PluginCandidate {
                    plugin: Arc::clone(plugin),
                    generation,
                })
                .unwrap_or_else(|| JobOwner::Plugin(Arc::clone(plugin)))),
        }
    }
}

#[derive(Default, Deserialize)]
pub(crate) struct JobStartFields {
    pub cwd: Option<String>,
    #[serde(default, deserialize_with = "optional_stringish_map")]
    pub env: Option<HashMap<String, String>>,
    #[serde(default)]
    pub owner: JobLifetime,
}

#[derive(Default, Deserialize)]
struct JobStartData {
    #[serde(flatten)]
    fields: JobStartFields,
    max_line_bytes: Option<usize>,
}

#[derive(Default)]
struct JobStartOpts {
    data: JobStartData,
    on_stdout: Option<Function>,
    on_stderr: Option<Function>,
    on_exit: Option<Function>,
}

impl FromLua for JobStartOpts {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        let Value::Table(opts) = &value else {
            return Err(table_expected(&value, JOBSTART_OPTS_TYPE));
        };
        Ok(Self {
            on_stdout: opts.get(ON_STDOUT_KEY)?,
            on_stderr: opts.get(ON_STDERR_KEY)?,
            on_exit: opts.get(ON_EXIT_KEY)?,
            data: from_lua_data(value)?,
        })
    }
}

#[derive(Serialize)]
struct JobResult {
    stdout: String,
    stderr: String,
    exit_code: i32,
}

/// The transcript viewport as `winsaveview` reports it; `topline` is 1-based.
#[derive(Serialize)]
struct SavedView {
    topline: i64,
    line_count: u32,
    height: u16,
    auto_scroll: bool,
}

impl From<WinView> for SavedView {
    fn from(view: WinView) -> Self {
        Self {
            topline: i64::from(view.scroll_top) + 1,
            line_count: view.line_count,
            height: view.height,
            auto_scroll: view.auto_scroll,
        }
    }
}

#[derive(Deserialize)]
struct RestoredView {
    topline: Option<i64>,
}

from_lua_serde!(RestoredView);
into_lua_serde!(JobResult, SavedView);

impl From<&str> for JobCommand {
    fn from(s: &str) -> Self {
        Self::Shell(s.to_string())
    }
}

impl From<String> for JobCommand {
    fn from(s: String) -> Self {
        Self::Shell(s)
    }
}

impl From<&String> for JobCommand {
    fn from(s: &String) -> Self {
        Self::Shell(s.clone())
    }
}

impl From<Vec<String>> for JobCommand {
    fn from(argv: Vec<String>) -> Self {
        Self::Argv(argv)
    }
}

impl From<&JobCommand> for JobCommand {
    fn from(cmd: &JobCommand) -> Self {
        cmd.clone()
    }
}

impl JobStore {
    pub fn new() -> Self {
        Self {
            jobs: HashMap::new(),
            next_id: 1,
            released: Arc::default(),
        }
    }

    pub fn start(
        &mut self,
        owner: JobOwner,
        cmd: impl Into<JobCommand>,
        spawn: JobSpawn,
        callbacks: JobCallbacks,
        shell: impl Into<ResolvedShell>,
    ) -> Result<StartedJob, String> {
        let cmd = cmd.into();
        let mut command = cmd.build(shell);
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .stdin(if spawn.pipe_stdin {
                Stdio::piped()
            } else {
                Stdio::null()
            });

        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            // SAFETY: both calls are async-signal-safe, so it is sound to call in pre_exec.
            unsafe {
                command.pre_exec(|| {
                    rustix::process::setsid()?;
                    // A process that is killed cannot end its jobs. The kernel does it when the
                    // thread that started them is gone, which is Lua's and lives as long as the VM.
                    #[cfg(target_os = "linux")]
                    rustix::process::set_parent_process_death_signal(Some(
                        rustix::process::Signal::KILL,
                    ))?;
                    Ok(())
                });
            }
        }

        if let Some(dir) = spawn.cwd.as_deref().map(|dir| expand_tilde(Path::new(dir))) {
            if !dir.is_dir() {
                return Err(format!("cwd is not a directory: {}", dir.display()));
            }
            command.current_dir(dir);
        }
        if spawn.clear_env {
            command.env_clear();
        }
        command.envs(spawn.env);

        let mut child = command.spawn().map_err(|e| e.to_string())?;
        let pid = child.id();
        let id = self.next_id;
        self.next_id += 1;

        let stdin = child.stdin.take();
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let mut starting = StartingChild(Some(child));
        // The owner exists before any thread does, so a failed spawn below
        // still closes the queue on a reader that is already waiting on it.
        let (sender, events, queue) = job_queue();
        let max_line_bytes = spawn.max_line_bytes.unwrap_or(DEFAULT_MAX_LINE_BYTES);

        macro_rules! spawn_reader {
            ($stream:expr, $name:expr, $variant:ident) => {
                if let Some(stream) = $stream {
                    let sender = sender.clone();
                    Some(
                        thread::Builder::new()
                            .name($name.into())
                            .spawn(move || {
                                let mut reader = BufReader::with_capacity(READER_BUF_SIZE, stream);
                                while let Ok(Some(line)) = next_line(&mut reader, max_line_bytes) {
                                    if !sender.send(JobEvent::$variant(line)) {
                                        break;
                                    }
                                }
                            })
                            .map_err(|e| e.to_string())?,
                    )
                } else {
                    None
                }
            };
        }
        let stdout_handle = spawn_reader!(stdout, "job-stdout", Stdout);
        let stderr_handle = spawn_reader!(stderr, "job-stderr", Stderr);
        let reaped = Arc::new(AtomicBool::new(false));
        let reaped_by_waiter = Arc::clone(&reaped);

        thread::Builder::new()
            .name("job-wait".into())
            .spawn(move || {
                let status = starting.0.take().and_then(|mut child| child.wait().ok());
                let code = status.and_then(|status| status.code()).unwrap_or(-1);
                reaped_by_waiter.store(true, Ordering::Release);
                for reader in [stdout_handle, stderr_handle].into_iter().flatten() {
                    if reader.join().is_err() {
                        tracing::warn!("plugin job output reader panicked");
                    }
                }
                sender.send(JobEvent::Exit(code));
            })
            .map_err(|e| e.to_string())?;

        self.jobs.insert(
            id,
            JobMeta {
                owner,
                pid,
                callbacks,
                event_rx: Some(events),
                _queue: queue,
                waited_lines: Default::default(),
                call: spawn.call,
            },
        );

        Ok(StartedJob {
            id,
            pid,
            stdin,
            reaped,
        })
    }

    pub fn is_empty(&self, owner: &JobOwner) -> bool {
        !self.jobs.values().any(|job| job.owner == *owner)
    }

    pub fn callback_key(&self, job_id: u32, event: &JobEvent) -> Option<&RegistryKey> {
        let callbacks = &self.jobs.get(&job_id)?.callbacks;
        match event {
            JobEvent::Stdout(_) => callbacks.on_stdout.as_ref(),
            JobEvent::Stderr(_) => callbacks.on_stderr.as_ref(),
            JobEvent::Exit(_) => callbacks.on_exit.as_ref(),
        }
    }

    pub fn take_receiver(
        &mut self,
        job_id: u32,
        task_id: Option<u64>,
        plugin: &str,
    ) -> Option<CheckedOutReceiver> {
        self.reclaim_released();
        let job = self.jobs.get_mut(&job_id)?;
        if !job.can_access(task_id, plugin) {
            return None;
        }
        Some(CheckedOutReceiver {
            job_id,
            receiver: Some(job.event_rx.take()?),
            released: Arc::clone(&self.released),
        })
    }

    pub(crate) fn reclaim_released(&mut self) {
        let released = std::mem::take(&mut *self.released.lock_unpoisoned());
        for (job_id, receiver) in released {
            self.restore_receiver(job_id, receiver);
        }
    }

    pub fn restore_receiver(&mut self, job_id: u32, receiver: JobEvents) {
        if let Some(job) = self.jobs.get_mut(&job_id)
            && job.event_rx.is_none()
        {
            job.event_rx = Some(receiver);
        }
    }

    pub fn drain_events(&self, owner: &JobOwner, buf: &mut Vec<(u32, JobEvent)>) {
        self.drain_batch(owner, usize::MAX, buf);
    }

    /// Takes up to {max_per_job} events of each job and leaves the rest
    /// queued in order.
    pub fn drain_batch(
        &self,
        owner: &JobOwner,
        max_per_job: usize,
        buf: &mut Vec<(u32, JobEvent)>,
    ) {
        self.drain_matching(max_per_job, buf, |job| job.owner == *owner);
    }

    pub fn drain_plugin_events(&self, buf: &mut Vec<(u32, JobEvent)>) {
        self.drain_matching(usize::MAX, buf, |job| {
            matches!(
                job.owner,
                JobOwner::Plugin(_) | JobOwner::PluginCandidate { .. }
            )
        });
    }

    /// Takes only the events queued when the drain starts: a reader the
    /// drain wakes refills the queue, and taking those too would grow {buf}
    /// past the queue's bound.
    fn drain_matching(
        &self,
        max_per_job: usize,
        buf: &mut Vec<(u32, JobEvent)>,
        wanted: impl Fn(&JobMeta) -> bool,
    ) {
        buf.clear();
        for (&id, job) in self.jobs.iter().filter(|(_, job)| wanted(job)) {
            if let Some(ref events) = job.event_rx {
                let take = events.len().min(max_per_job);
                buf.extend((0..take).map_while(|_| events.try_recv().map(|e| (id, e))));
            }
        }
    }

    pub fn kill(&mut self, job_id: u32, task_id: Option<u64>, plugin: &str) {
        if let Some(job) = self.jobs.get_mut(&job_id)
            && job.can_access(task_id, plugin)
        {
            kill_job(job);
        }
    }

    pub fn kill_owner(&mut self, lua: &Lua, owner: &JobOwner) {
        let ids = self
            .jobs
            .iter()
            .filter_map(|(&id, job)| (job.owner == *owner).then_some(id))
            .collect::<Vec<_>>();
        for id in ids {
            self.remove(lua, id, true);
        }
    }

    pub fn abort_candidate(&mut self, lua: &Lua, plugin: &str, generation: u64) {
        let owner = JobOwner::PluginCandidate {
            plugin: Arc::from(plugin),
            generation,
        };
        self.kill_owner(lua, &owner);
    }

    pub fn promote_candidate(&mut self, plugin: &str, generation: u64) {
        for job in self.jobs.values_mut() {
            if job.owner
                == (JobOwner::PluginCandidate {
                    plugin: Arc::from(plugin),
                    generation,
                })
            {
                job.owner = JobOwner::Plugin(Arc::from(plugin));
            }
        }
    }

    pub fn finish(&mut self, lua: &Lua, job_id: u32) {
        self.remove(lua, job_id, false);
    }

    fn remove(&mut self, lua: &Lua, job_id: u32, kill: bool) {
        if let Some(mut job) = self.jobs.remove(&job_id) {
            if kill {
                kill_job(&mut job);
            }
            let JobCallbacks {
                on_stdout,
                on_stderr,
                on_exit,
            } = job.callbacks;
            release_keys(lua, [on_stdout, on_stderr, on_exit].into_iter().flatten());
        }
    }

    /// Kills the jobs of cancelled calls, which cannot do it themselves while
    /// something else holds the Lua thread.
    pub(crate) fn kill_cancelled(&mut self) {
        for job in self.jobs.values_mut() {
            if job.call.take_if(|call| call.is_cut_off()).is_some() {
                kill_job(job);
            }
        }
    }

    pub(crate) fn kill_all(&mut self) {
        for job in self.jobs.values_mut() {
            kill_job(job);
        }
    }
}

impl Drop for JobStore {
    fn drop(&mut self) {
        self.kill_all();
    }
}

impl CheckedOutReceiver {
    pub(crate) fn get(&self) -> &JobEvents {
        self.receiver.as_ref().expect("receiver is checked out")
    }
}

impl Drop for CheckedOutReceiver {
    fn drop(&mut self) {
        if let Some(receiver) = self.receiver.take() {
            self.released
                .lock_unpoisoned()
                .push((self.job_id, receiver));
        }
    }
}

impl JobMeta {
    fn can_access(&self, task_id: Option<u64>, plugin: &str) -> bool {
        match &self.owner {
            JobOwner::Task(owner_id) => task_id == Some(*owner_id),
            JobOwner::Plugin(owner_plugin)
            | JobOwner::PluginCandidate {
                plugin: owner_plugin,
                ..
            } => owner_plugin.as_ref() == plugin,
        }
    }
}

/// Counts the bytes a job has queued. Readers wait here once the count hits
/// [`JOB_QUEUE_BYTES`] and go on when consumers drain it to
/// [`JOB_QUEUE_RESUME`]. Removing the job closes it for good, which frees
/// them even while a checked-out receiver is not draining.
#[derive(Default)]
struct JobQueue {
    bytes: AtomicUsize,
    drained: Event,
    closed: AtomicBool,
}

impl JobQueue {
    fn is_full(&self) -> bool {
        self.bytes.load(Ordering::Acquire) >= JOB_QUEUE_BYTES
    }

    fn popped(&self, event: &JobEvent) {
        let cost = queued_bytes(event);
        let before = self
            .bytes
            .update(Ordering::AcqRel, Ordering::Acquire, |bytes| {
                bytes.saturating_sub(cost)
            });
        // Only the pop that crosses into the resume zone can free a reader.
        if before > JOB_QUEUE_RESUME && before.saturating_sub(cost) <= JOB_QUEUE_RESUME {
            self.drained.notify(usize::MAX);
        }
    }
}

/// What an event holds in the queue. The fixed part keeps a flood of empty
/// lines from queueing without bound.
fn queued_bytes(event: &JobEvent) -> usize {
    size_of::<JobEvent>()
        + match event {
            JobEvent::Stdout(line) | JobEvent::Stderr(line) => line.text.len(),
            JobEvent::Exit(_) => 0,
        }
}

/// A job's receiving end. Taking an event through it settles that event's
/// bytes with the [`JobQueue`], so no consumer can forget to and leave the
/// readers waiting on a queue that is long drained.
pub(crate) struct JobEvents {
    rx: flume::Receiver<JobEvent>,
    queue: Arc<JobQueue>,
}

impl JobEvents {
    pub(crate) fn try_recv(&self) -> Option<JobEvent> {
        let event = self.rx.try_recv().ok()?;
        self.queue.popped(&event);
        Some(event)
    }

    /// `None` once the job's threads are gone and every event was taken.
    pub(crate) async fn recv_async(&self) -> Option<JobEvent> {
        let event = self.rx.recv_async().await.ok()?;
        self.queue.popped(&event);
        Some(event)
    }

    fn len(&self) -> usize {
        self.rx.len()
    }
}

struct QueueOwner(Arc<JobQueue>);

impl Drop for QueueOwner {
    fn drop(&mut self) {
        self.0.closed.store(true, Ordering::Release);
        self.0.drained.notify(usize::MAX);
    }
}

/// The sending, receiving and owning ends of one job's queue.
fn job_queue() -> (JobEventSender, JobEvents, QueueOwner) {
    let (tx, rx) = flume::unbounded();
    let queue = Arc::new(JobQueue::default());
    let sender = JobEventSender {
        tx,
        queue: Arc::clone(&queue),
    };
    let events = JobEvents {
        rx,
        queue: Arc::clone(&queue),
    };
    (sender, events, QueueOwner(queue))
}

#[derive(Clone)]
struct JobEventSender {
    tx: flume::Sender<JobEvent>,
    queue: Arc<JobQueue>,
}

impl JobEventSender {
    /// Returns false once the job is gone, so the reader can stop. The exit
    /// never waits on the bound, so a full queue cannot lose it.
    fn send(&self, event: JobEvent) -> bool {
        while !matches!(event, JobEvent::Exit(_)) && self.queue.is_full() {
            // Listen before looking, so a drain in between still wakes us.
            let drained = self.queue.drained.listen();
            if self.queue.closed.load(Ordering::Acquire) {
                return false;
            }
            if self.queue.bytes.load(Ordering::Acquire) > JOB_QUEUE_RESUME {
                drained.wait();
            }
        }
        self.queue
            .bytes
            .fetch_add(queued_bytes(&event), Ordering::AcqRel);
        self.tx.send(event).is_ok()
    }
}

/// The next line without its `\n` or `\r\n`, or `None` at the end of the
/// stream. A line over {max_bytes} is cut at a UTF-8 boundary and ends in
/// [`LINE_CUT_MARKER`]; the rest of it is skipped without landing in memory.
/// Bytes that are not UTF-8 are replaced, so one bad byte cannot end the
/// stream.
fn next_line(reader: &mut impl BufRead, max_bytes: usize) -> IoResult<Option<Line>> {
    // One byte past the cap tells a line of exactly `max_bytes` and its
    // `\r` apart from a longer one.
    let keep = max_bytes.saturating_add(1);
    let mut kept = Vec::new();
    let (mut raw, mut last, mut read_any) = (0usize, None, false);
    loop {
        let buf = match reader.fill_buf() {
            Ok(buf) => buf,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if buf.is_empty() {
            if !read_any {
                return Ok(None);
            }
            break;
        }
        read_any = true;
        let newline = buf.iter().position(|b| *b == b'\n');
        let chunk = &buf[..newline.unwrap_or(buf.len())];
        let room = keep.saturating_sub(kept.len()).min(chunk.len());
        kept.extend_from_slice(&chunk[..room]);
        raw += chunk.len();
        last = chunk.last().copied().or(last);
        let consumed = chunk.len() + usize::from(newline.is_some());
        reader.consume(consumed);
        if newline.is_some() {
            break;
        }
    }
    let bytes = raw - usize::from(last == Some(b'\r'));
    if bytes <= max_bytes {
        kept.truncate(bytes);
    } else {
        let mut cut = max_bytes;
        while cut > 0 && kept[cut] & UTF8_CONTINUATION_MASK == UTF8_CONTINUATION_BITS {
            cut -= 1;
        }
        kept.truncate(cut);
        kept.extend_from_slice(LINE_CUT_MARKER.as_bytes());
    }
    let text = match String::from_utf8(kept) {
        Ok(text) => text,
        Err(e) => String::from_utf8_lossy(e.as_bytes()).into_owned(),
    };
    Ok(Some(Line {
        text,
        bytes: bytes as u64,
    }))
}

fn kill_job(meta: &mut JobMeta) {
    kill_process_group(meta.pid);
}

/// Kill {pid} and the process group it leads (every job runs in its own
/// session). Touches no Lua state, so it is safe from a `Drop`.
pub(crate) fn kill_process_group(pid: u32) {
    #[cfg(unix)]
    {
        use rustix::io::Errno;
        use rustix::process::{Pid, Signal};
        let raw = match i32::try_from(pid) {
            Ok(raw) => raw,
            Err(_) => return,
        };
        if let Some(group) = Pid::from_raw(raw)
            && let Err(error) = rustix::process::kill_process_group(group, Signal::KILL)
            && error != Errno::SRCH
        {
            tracing::warn!(pid, %error, "failed to kill plugin job process group");
        }
    }
    #[cfg(windows)]
    {
        if let Err(error) = Command::new("taskkill")
            .args(["/T", "/F", "/PID", &pid.to_string()])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
        {
            tracing::warn!(pid, %error, "failed to start taskkill for plugin job");
        }
    }
}

/// Run a shell command in the background. The command runs through
/// `bash -c` on Unix, and on Windows through whatever `agent.shell` selects
/// (Git Bash by default). You get back a job id that you can pass to
/// `jobstop` or `jobwait` to control the process.
///
/// Output nobody has read yet waits in a queue of up to 16 MiB per job.
/// Past that the child blocks on write until `on_stdout` / `on_stderr` or
/// `jobwait` drain it.
///
/// When the process cannot start, for example because `cwd` or the program
/// of an argument array does not exist, you get nil plus an error. A shell
/// command that names a missing program does start: the shell reports it on
/// stderr and exits with a nonzero code.
///
/// The call returns two values, so put the id in a local before you pass it
/// to `table.insert`.
///
/// @param cmd string|string[] Shell command to run, or array of arguments.
/// @param opts table? Optional settings:
///   `cwd` (string?) working directory (tilde is expanded).
///   `env` (table?) extra environment variables, `{ VAR = "value" }`.
///   `on_stdout` (function?) called with `(job_id, line, "stdout", bytes)`
///     for each stdout line, the stream name third as in Neovim (which
///     passes a list of lines where makima passes one). `bytes` is the
///     line's length before `max_line_bytes` cut it, so it equals `#line`
///     unless the line was cut.
///   `on_stderr` (function?) called with `(job_id, line, "stderr", bytes)`
///     for each stderr line.
///   `on_exit` (function?) called with `(job_id, code)` when the process finishes.
///   `owner` (string?) job lifetime. `"task"` (default) ends the job with
///     the current call. When a tool call is cancelled and other Lua code
///     runs on for half a second without a pause, its jobs are killed right
///     away. A job that starts after the cancel, to clean up, is not.
///     `"plugin"` keeps it alive until the plugin unloads or reloads.
///   `max_line_bytes` (integer?) longest line delivered, in bytes. A longer
///     line is cut at a UTF-8 boundary and ends in `...`, and its rest is
///     skipped without being read into memory (default and `0`: 64 MiB).
/// @return (integer?, string?) Job id, or nil plus an error.
/// @example
/// local id, err = makima.fn.jobstart("ls -la", {
///   cwd = "~/projects",
///   on_stdout = function(_, line) print(line) end,
///   on_exit = function(_, code) print("exit: " .. code) end,
/// })
/// if not id then print("could not start: " .. err) end
#[lua_fn(guard = Run)]
fn jobstart(
    lua: &Lua,
    #[ctx] plugin: Arc<str>,
    cmd: JobCommand,
    opts: Option<JobStartOpts>,
) -> LuaResult<Pair<u32>> {
    let JobStartOpts {
        data:
            JobStartData {
                fields: JobStartFields { cwd, env, owner },
                max_line_bytes,
            },
        on_stdout,
        on_stderr,
        on_exit,
    } = opts.unwrap_or_default();
    let owner = owner.resolve(lua, &plugin, "jobstart")?;
    let spawn = JobSpawn {
        cwd,
        env: env.unwrap_or_default(),
        max_line_bytes: max_line_bytes.filter(|max| *max > 0),
        call: matches!(owner, JobOwner::Task(_))
            .then(|| JobCall::of(&lock_cell(&active_task(lua))))
            .flatten(),
        ..JobSpawn::default()
    };
    let register = |callback: Option<Function>| {
        callback
            .map(|callback| lua.create_registry_value(callback))
            .transpose()
    };
    let callbacks = JobCallbacks {
        on_stdout: register(on_stdout)?,
        on_stderr: register(on_stderr)?,
        on_exit: register(on_exit)?,
    };

    let shell = resolved_shell(lua);
    let started = with_jobs(lua, |store| {
        store.start(owner, &cmd, spawn, callbacks, shell)
    });
    Ok(pair(started.map(|job| job.id)))
}

/// Kill a running job immediately (SIGKILL on Unix). Safe to call on
/// jobs that already exited or on unknown ids.
///
/// @param job_id integer Job id returned by `jobstart`.
/// @return
/// @example
/// makima.fn.jobstop(id)
#[lua_fn(guard = Run)]
fn jobstop(lua: &Lua, #[ctx] plugin: Arc<str>, job_id: u32) -> LuaResult<()> {
    let task_id = active_task_id(lua);
    with_jobs(lua, |store| store.kill(job_id, task_id, &plugin));
    Ok(())
}

/// Wait for a job to finish and collect its output. Returns a result
/// table with `stdout`, `stderr`, and `exit_code`.
///
/// Nil without an error means the timeout passed first and the job is still
/// running. The next `jobwait` returns the output read so far too. Output
/// that is already waiting when the timeout passes is still read, so an exit
/// that is already there is returned even with a timeout of 0. Nil plus an
/// error means this call cannot wait for the job: the id is unknown, the
/// job has ended and its exit was already delivered to `on_exit` or an
/// earlier `jobwait`, or another `jobwait` is already waiting for it.
///
/// While waiting, the job's `on_stdout`, `on_stderr`, and `on_exit`
/// callbacks fire as events arrive (like Neovim), so you can stream
/// output into a buffer while parked here.
///
/// The output is collected in memory without a limit, until the job exits.
/// For a command that may print a lot, use the callbacks without `jobwait`
/// and keep only what you need.
///
/// @param job_id integer Job id returned by `jobstart`.
/// @param timeout_ms integer? Maximum wait in milliseconds (default 30000).
/// @return (table?, string?) `{ stdout, stderr, exit_code }`, nil on timeout, or nil plus an error.
/// @example
/// local id = assert(makima.fn.jobstart("echo hello"))
/// local result, err = makima.fn.jobwait(id, 5000)
/// if result then
///   print(result.stdout)
/// elseif err then
///   print("could not wait: " .. err)
/// else
///   makima.fn.jobstop(id) -- timed out
/// end
#[lua_fn(guard = Run)]
async fn jobwait(
    lua: Lua,
    #[ctx] plugin: Arc<str>,
    job_id: u32,
    timeout_ms: Option<u64>,
) -> LuaResult<Pair<JobResult>> {
    let task_id = active_task_id(&lua);
    let receiver = try_pair!(
        with_jobs(&lua, |store| store.take_receiver(job_id, task_id, &plugin))
            .ok_or(UNKNOWN_JOB_ERR)
    );

    let started = Instant::now();
    let timeout = Duration::from_millis(timeout_ms.unwrap_or(DEFAULT_JOBWAIT_MS));
    let deadline = smol::Timer::after(timeout);
    futures_lite::pin!(deadline);

    let (mut stdout_lines, mut stderr_lines) = with_jobs(&lua, |store| {
        let job = store.jobs.get_mut(&job_id);
        job.map(|job| std::mem::take(&mut job.waited_lines))
    })
    .unwrap_or_default();

    let mut slice = DeliverySlice::start();
    // Events still to take once the timeout has passed: those that waited in
    // the queue then, an exit included. A flood would never let the timer run.
    let mut overtime = None;
    let exit_code = loop {
        let event = if overtime == Some(0) {
            None
        } else {
            futures_lite::future::or(async { Some(receiver.get().recv_async().await) }, async {
                (&mut deadline).await;
                None
            })
            .await
        };

        let Some(event) = event else {
            with_jobs(&lua, |store| {
                if let Some(job) = store.jobs.get_mut(&job_id) {
                    job.waited_lines = (stdout_lines, stderr_lines);
                }
            });
            return Ok((None, None));
        };
        let Some(event) = event else {
            return Ok(err_pair(LOST_EXIT_ERR));
        };
        deliver_job_event(&lua, job_id, &event)?;
        match event {
            JobEvent::Stdout(line) => stdout_lines.push(line.text),
            JobEvent::Stderr(line) => stderr_lines.push(line.text),
            JobEvent::Exit(code) => break code,
        }
        overtime = match overtime {
            Some(left) => Some(left - 1),
            None => (started.elapsed() >= timeout).then(|| receiver.get().len()),
        };
        slice.pause_if_spent().await;
    };

    Ok((
        Some(JobResult {
            stdout: stdout_lines.join("\n"),
            stderr: stderr_lines.join("\n"),
            exit_code,
        }),
        None,
    ))
}

/// Paces a loop that delivers job events, so that a job which prints faster
/// than its callbacks run leaves the Lua thread to others now and then.
pub(crate) struct DeliverySlice(Instant);

impl DeliverySlice {
    pub(crate) fn start() -> Self {
        Self(Instant::now())
    }

    pub(crate) async fn pause_if_spent(&mut self) {
        if self.0.elapsed() >= DELIVERY_SLICE {
            smol::Timer::after(DELIVERY_PAUSE).await;
            *self = Self::start();
        }
    }
}

/// Fire the job's Lua callback for {event} (if any) and mark the job
/// dead on exit. Shared by `jobwait` and the async dispatch loop so
/// both deliver events identically.
pub(crate) fn deliver_job_event(lua: &Lua, job_id: u32, event: &JobEvent) -> LuaResult<()> {
    let callback = with_jobs(lua, |store| {
        store
            .callback_key(job_id, event)
            .and_then(|key| lua.registry_value::<Function>(key).ok())
    });
    if let JobEvent::Exit(_) = event {
        with_jobs(lua, |store| store.finish(lua, job_id));
    }
    let Some(callback) = callback else {
        return Ok(());
    };
    let (line, stream) = match event {
        JobEvent::Stdout(line) => (line, STDOUT_STREAM),
        JobEvent::Stderr(line) => (line, STDERR_STREAM),
        JobEvent::Exit(code) => return callback.call::<()>((job_id, *code)),
    };
    let text = lua.create_string(&line.text)?;
    callback.call::<()>((job_id, text, stream, line.bytes))
}

/// Check whether {name} can be found on `$PATH` or is a path to a file,
/// and on Unix whether that file may be executed. Returns 1 when found, 0
/// otherwise (matches Neovim's `vim.fn.executable`).
///
/// @param name string Program name (e.g. `"git"`) or path.
/// @return (integer) `1` if found, `0` otherwise.
/// @example
/// if makima.fn.executable("rg") == 1 then
///   -- use ripgrep
/// end
#[lua_fn(guard = Env)]
fn executable(_lua: &Lua, name: String) -> LuaResult<i32> {
    let found = env::var_os("PATH")
        .map(|paths| env::split_paths(&paths).any(|dir| is_executable(&dir.join(&name))))
        .unwrap_or(false)
        || is_executable(Path::new(&name));
    Ok(if found { 1 } else { 0 })
}

fn is_executable(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        path.metadata()
            .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        path.is_file()
    }
}

/// Read the viewport of the focused chat transcript, like Neovim's
/// `vim.fn.winsaveview()`. The transcript is the only scrollable window
/// makima has, so there is no window argument.
///
/// `topline` is the 1-based transcript line at the top of the viewport, so
/// the last visible one is `math.min(topline + height - 1, line_count)`.
/// `auto_scroll` has no Vim counterpart: it is true while the transcript
/// follows streaming output.
///
/// @return (table|nil, string|nil) `{topline, line_count, height, auto_scroll}`, or nil and an error.
/// @example
/// local view = makima.fn.winsaveview()
/// makima.fn.winrestview({ topline = view.topline + 1 })
#[lua_fn]
async fn winsaveview(
    lua: Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
) -> LuaResult<Pair<SavedView>> {
    let view = try_pair!(
        ui_roundtrip(tx.as_ref(), |reply_tx| for_acting_client(
            &lua,
            UiAction::WinSaveView { reply_tx }
        ))
        .await
    );
    Ok((Some(view.into()), None))
}

/// Scroll the focused chat transcript so that the `topline` field of
/// {view} becomes the top visible line, like Neovim's
/// `vim.fn.winrestview()`. Out of range values are clamped. Other keys are
/// ignored, so a table straight from `winsaveview()` round-trips.
///
/// Scrolling away from the bottom unpins the transcript; landing back at
/// the bottom re-pins it so streaming output keeps following.
///
/// @param view table View to restore. Only `topline` (1-based) is read.
/// @return (boolean|nil, string|nil) true on success, or nil and an error.
/// @example
/// makima.fn.winrestview({ topline = 1 })
#[lua_fn]
fn winrestview(
    lua: &Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    view: RestoredView,
) -> LuaResult<Pair<bool>> {
    let topline = view.topline.unwrap_or(DEFAULT_TOPLINE);
    let scroll_top = topline.saturating_sub(1).clamp(0, i64::from(u32::MAX)) as u32;
    let action = for_acting_client(lua, UiAction::WinRestView { scroll_top });
    try_pair!(ui_send(tx.as_ref(), action));
    Ok((Some(true), None))
}

lua_table! {
    /// Process and environment helpers, modeled after Neovim's `vim.fn` job
    /// control. Use these to run shell commands, wait for output, and check
    /// whether programs are installed.
    ///
    /// ```lua
    /// local id = assert(makima.fn.jobstart("git status", {
    ///   on_exit = function(_, code) print("done: " .. code) end,
    /// }))
    /// ```
    "makima.fn" => pub(crate) fn create_fn_table(
        plugin: Arc<str>,
        perms: &PluginPermissions,
        tx: Option<flume::Sender<UiAction>>,
    ), DOCS [
        jobstart(perms, plugin), jobstop(perms, plugin), jobwait(perms, plugin), executable(perms),
        winsaveview(tx), winrestview(tx),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::util::command::NO_UI_ERR;
    use mlua::{IntoLua, Table};

    use crate::test_support::{HANG_GUARD, block_on_bounded, poll_until};

    const TEST_PLUGIN: &str = "test-plugin";
    const MISSING_PROGRAM: &str = "makima-no-such-program";
    const LOST_JOB_ID: u32 = 1;
    const NUMERIC_ARGV: &str = "{ 'sleep', 1, 0.5 }";
    const NUMERIC_ENV: &str = "{ env = { RETRIES = 3, RATIO = 0.5, NAME = 'x' } }";

    #[test]
    fn jobstart_argv_numbers_become_text() {
        let lua = Lua::new();
        let argv: Value = lua.load(format!("return {NUMERIC_ARGV}")).eval().unwrap();
        let JobCommand::Argv(argv) = JobCommand::from_lua(argv, &lua).unwrap() else {
            panic!("expected argv");
        };
        assert_eq!(argv, ["sleep", "1", "0.5"]);
    }

    #[test]
    fn jobstart_env_numbers_become_text() {
        let lua = Lua::new();
        let opts: Value = lua.load(format!("return {NUMERIC_ENV}")).eval().unwrap();
        let env = JobStartOpts::from_lua(opts, &lua)
            .unwrap()
            .data
            .fields
            .env
            .unwrap();
        let expected: HashMap<String, String> = [("RETRIES", "3"), ("RATIO", "0.5"), ("NAME", "x")]
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .into();
        assert_eq!(env, expected);
    }

    fn api_function(lua: &Lua, name: &str) -> Function {
        create_fn_table(
            lua,
            Arc::from(TEST_PLUGIN),
            &PluginPermissions::trusted(),
            None,
        )
        .unwrap()
        .get(name)
        .unwrap()
    }

    fn start_plugin_job(lua: &Lua, cmd: impl IntoLua) -> LuaResult<Pair<u32>> {
        let opts = lua.create_table_from([("owner", "plugin")])?;
        api_function(lua, "jobstart").call((cmd, opts))
    }

    fn wait_for_job(lua: &Lua, id: u32, timeout_ms: Option<u64>) -> Pair<Table> {
        block_on_bounded(api_function(lua, "jobwait").call_async((id, timeout_ms))).unwrap()
    }

    #[test]
    fn jobstart_missing_program_returns_nil_and_message() {
        let (id, err) = start_plugin_job(&Lua::new(), vec![MISSING_PROGRAM]).unwrap();
        assert_eq!(id, None);
        assert!(err.is_some());
    }

    #[test_case::test_case(Vec::<&str>::new(), EMPTY_ARGV_ERR ; "empty_argv")]
    #[test_case::test_case(42, COMMAND_TYPE_ERR ; "number")]
    fn jobstart_malformed_command_throws(cmd: impl IntoLua, expected: &str) {
        let err = start_plugin_job(&Lua::new(), cmd).unwrap_err();
        assert!(err.to_string().contains(expected), "got: {err}");
    }

    #[test]
    fn jobwait_timeout_has_no_error_and_leaves_the_job_waitable() {
        let lua = Lua::new();
        let (id, _) = start_plugin_job(&lua, "sleep 30").unwrap();
        let id = id.expect("job started");

        assert_eq!(wait_for_job(&lua, id, Some(0)), (None, None));

        api_function(&lua, "jobstop").call::<()>(id).unwrap();
        let (result, err) = wait_for_job(&lua, id, None);
        assert!(result.is_some());
        assert_eq!(err, None);
        assert_eq!(
            wait_for_job(&lua, id, None),
            (None, Some(UNKNOWN_JOB_ERR.to_owned()))
        );
    }

    #[test]
    fn jobwait_without_a_timeout_left_still_returns_a_queued_exit() {
        const EVENTS: usize = 3;
        let lua = Lua::new();
        let (id, _) = start_plugin_job(&lua, "echo one; echo two; exit 3").unwrap();
        let id = id.expect("job started");
        poll_until("the exit is queued", || {
            with_jobs(&lua, |store| {
                (store.jobs[&id].event_rx.as_ref()?.len() == EVENTS).then_some(())
            })
        });

        let (result, err) = wait_for_job(&lua, id, Some(0));

        let result = result.expect("the job had already exited");
        assert_eq!(result.get::<String>("stdout").unwrap(), "one\ntwo");
        assert_eq!(result.get::<i32>("exit_code").unwrap(), 3);
        assert_eq!(err, None);
    }

    #[test]
    fn jobwait_without_an_exit_event_is_an_error_not_a_timeout() {
        let lua = Lua::new();
        let (sender, events, queue) = job_queue();
        drop(sender);
        with_jobs(&lua, |store| {
            store.jobs.insert(
                LOST_JOB_ID,
                JobMeta {
                    owner: plugin_owner(),
                    pid: 0,
                    callbacks: JobCallbacks::default(),
                    event_rx: Some(events),
                    _queue: queue,
                    waited_lines: Default::default(),
                    call: None,
                },
            );
        });

        let (result, err) = wait_for_job(&lua, LOST_JOB_ID, None);

        assert_eq!(result, None);
        assert_eq!(err.as_deref(), Some(LOST_EXIT_ERR));
    }

    /// `cat` runs until its stdin closes, and the test holds that open.
    #[cfg(unix)]
    #[test]
    fn dropping_a_starting_child_kills_and_reaps_it() {
        use rustix::io::Errno;
        use rustix::process::{Pid, WaitOptions, waitpid};
        use std::os::unix::process::CommandExt;

        let mut child = Command::new("cat")
            .stdin(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let _stdin = child.stdin.take();
        let pid = Pid::from_child(&child);
        let (dropped_tx, dropped_rx) = flume::bounded(1);
        thread::spawn(move || {
            drop(StartingChild(Some(child)));
            dropped_tx.send(()).unwrap();
        });

        dropped_rx
            .recv_timeout(HANG_GUARD)
            .expect("the child was killed");
        assert_eq!(
            waitpid(Some(pid), WaitOptions::NOHANG).unwrap_err(),
            Errno::CHILD
        );
    }

    fn make_store() -> JobStore {
        JobStore::new()
    }

    fn task_owner(id: u64) -> JobOwner {
        JobOwner::Task(id)
    }

    fn plugin_owner() -> JobOwner {
        JobOwner::Plugin(Arc::from(TEST_PLUGIN))
    }

    fn start_echo(store: &mut JobStore) -> u32 {
        store
            .start(
                task_owner(1),
                "echo hello",
                JobSpawn::default(),
                JobCallbacks::default(),
                Shell::default(),
            )
            .unwrap()
            .id
    }

    #[cfg(unix)]
    fn group_alive(pid: u32) -> bool {
        use rustix::process::{Pid, test_kill_process_group};
        i32::try_from(pid)
            .ok()
            .and_then(Pid::from_raw)
            .is_some_and(|pid| test_kill_process_group(pid).is_ok())
    }

    #[cfg(unix)]
    fn wait_for_group_exit(pid: u32) {
        poll_until("process group exit", || (!group_alive(pid)).then_some(()));
    }

    #[cfg(unix)]
    #[test]
    fn dropping_the_store_kills_its_jobs() {
        let mut store = make_store();
        let id = store
            .start(
                task_owner(1),
                "sleep 30",
                JobSpawn::default(),
                JobCallbacks::default(),
                Shell::default(),
            )
            .expect("job started")
            .id;
        let pid = store.jobs[&id].pid;
        assert!(group_alive(pid), "job should be running before the drop");

        drop(store);

        wait_for_group_exit(pid);
    }

    #[test]
    fn start_invalid_cwd_returns_error() {
        let mut store = make_store();
        let result = store.start(
            task_owner(1),
            "echo hello",
            JobSpawn {
                cwd: Some("/nonexistent_dir_abc_xyz_123".into()),
                ..JobSpawn::default()
            },
            JobCallbacks::default(),
            Shell::default(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn dropped_receiver_returns_at_the_next_safe_point() {
        let mut store = make_store();
        let id = start_echo(&mut store);
        let receiver = store.take_receiver(id, Some(1), TEST_PLUGIN).unwrap();
        assert!(store.take_receiver(id, Some(1), TEST_PLUGIN).is_none());
        drop(receiver);
        assert!(store.take_receiver(id, Some(1), TEST_PLUGIN).is_some());
    }

    #[test]
    fn finishing_a_job_removes_it() {
        let lua = Lua::new();
        let mut store = make_store();
        let owner = task_owner(1);
        assert!(store.is_empty(&owner));

        let id = start_echo(&mut store);
        assert!(!store.is_empty(&owner));
        let receiver = store.take_receiver(id, Some(1), TEST_PLUGIN).unwrap();
        while !matches!(
            receiver.get().rx.recv_timeout(HANG_GUARD).unwrap(),
            JobEvent::Exit(_)
        ) {}

        store.finish(&lua, id);
        assert!(store.is_empty(&owner));
    }

    #[test]
    fn unknown_job_operations_are_noops() {
        let mut store = make_store();
        store.kill(999, Some(1), TEST_PLUGIN);
        assert!(store.take_receiver(999, Some(1), TEST_PLUGIN).is_none());
        assert!(store.callback_key(999, &JobEvent::Exit(0)).is_none());
    }

    #[test]
    fn take_receiver_lifecycle() {
        let mut store = make_store();
        assert!(store.take_receiver(999, Some(1), TEST_PLUGIN).is_none());

        let id = start_echo(&mut store);
        assert!(
            store.take_receiver(id, Some(2), TEST_PLUGIN).is_none(),
            "another task must not access the job"
        );
        let lease = store.take_receiver(id, Some(1), TEST_PLUGIN).unwrap();
        assert!(
            store.take_receiver(id, Some(1), TEST_PLUGIN).is_none(),
            "second take should fail while the lease is held"
        );
        drop(lease);
        assert!(store.take_receiver(id, Some(1), TEST_PLUGIN).is_some());
    }

    #[test]
    fn plugin_owner_can_be_accessed_only_by_its_plugin() {
        let mut store = make_store();
        let id = store
            .start(
                plugin_owner(),
                "echo hello",
                JobSpawn::default(),
                JobCallbacks::default(),
                Shell::default(),
            )
            .unwrap()
            .id;

        assert!(store.take_receiver(id, Some(1), "other-plugin").is_none());
        assert!(store.take_receiver(id, None, TEST_PLUGIN).is_some());
    }

    #[cfg(unix)]
    #[test]
    fn kill_requires_owner_access() {
        let lua = Lua::new();
        let mut store = make_store();
        let id = store
            .start(
                task_owner(1),
                "sleep 30",
                JobSpawn::default(),
                JobCallbacks::default(),
                Shell::default(),
            )
            .unwrap()
            .id;
        let pid = store.jobs[&id].pid;

        store.kill(id, Some(2), TEST_PLUGIN);
        assert!(group_alive(pid));

        store.kill(id, Some(1), TEST_PLUGIN);
        wait_for_group_exit(pid);
        store.finish(&lua, id);
    }

    #[cfg(unix)]
    #[test]
    fn owner_cleanup_is_isolated() {
        let lua = Lua::new();
        let mut store = make_store();
        let task = task_owner(1);
        let plugin = plugin_owner();
        let task_id = store
            .start(
                task.clone(),
                "sleep 30",
                JobSpawn::default(),
                JobCallbacks::default(),
                Shell::default(),
            )
            .unwrap()
            .id;
        let plugin_id = store
            .start(
                plugin.clone(),
                "sleep 30",
                JobSpawn::default(),
                JobCallbacks::default(),
                Shell::default(),
            )
            .unwrap()
            .id;
        let task_pid = store.jobs[&task_id].pid;
        let plugin_pid = store.jobs[&plugin_id].pid;

        store.kill_owner(&lua, &task);

        assert!(store.is_empty(&task));
        assert!(!store.is_empty(&plugin));
        wait_for_group_exit(task_pid);
        assert!(group_alive(plugin_pid));
        store.kill_owner(&lua, &plugin);
        wait_for_group_exit(plugin_pid);
    }

    #[test]
    fn callback_key_returns_none_without_callbacks() {
        let mut store = make_store();
        let id = start_echo(&mut store);
        assert!(
            store
                .callback_key(id, &JobEvent::Stdout("x".into()))
                .is_none()
        );
        assert!(
            store
                .callback_key(id, &JobEvent::Stderr("x".into()))
                .is_none()
        );
        assert!(store.callback_key(id, &JobEvent::Exit(0)).is_none());
    }

    #[test]
    fn take_receiver_delivers_events() {
        let mut store = make_store();
        let id = start_echo(&mut store);
        let rx = store.take_receiver(id, Some(1), TEST_PLUGIN).unwrap();

        let got_exit = std::iter::from_fn(|| rx.get().rx.recv_timeout(HANG_GUARD).ok())
            .any(|event| matches!(event, JobEvent::Exit(_)));
        assert!(got_exit, "should receive exit event for completed job");
    }

    #[test]
    fn drain_events_filters_by_owner() {
        let mut store = make_store();
        let id = start_echo(&mut store);
        let plugin_id = store
            .start(
                plugin_owner(),
                "echo plugin",
                JobSpawn::default(),
                JobCallbacks::default(),
                Shell::default(),
            )
            .unwrap()
            .id;

        let mut buf = Vec::new();
        poll_until("exit event for completed job", || {
            store.drain_events(&task_owner(1), &mut buf);
            buf.iter()
                .any(|(jid, e)| *jid == id && matches!(e, JobEvent::Exit(_)))
                .then_some(())
        });
        assert!(buf.iter().all(|(job_id, _)| *job_id != plugin_id));

        poll_until("plugin job exit event", || {
            store.drain_plugin_events(&mut buf);
            buf.iter()
                .any(|(job_id, event)| *job_id == plugin_id && matches!(event, JobEvent::Exit(_)))
                .then_some(())
        });
        assert!(buf.iter().all(|(job_id, _)| *job_id != id));
    }

    #[test]
    fn drain_batch_leaves_the_rest_queued_in_order() {
        const BATCH: usize = 2;
        let mut store = make_store();
        let id = start_echo(&mut store);
        let (sender, events, queue) = job_queue();
        for line in ["1", "2", "3"] {
            assert!(sender.send(JobEvent::Stdout(line.into())));
        }
        let job = store.jobs.get_mut(&id).unwrap();
        (job.event_rx, job._queue) = (Some(events), queue);

        let mut buf = Vec::new();
        let mut batch = || {
            store.drain_batch(&task_owner(1), BATCH, &mut buf);
            buf.iter()
                .map(|(_, event)| match event {
                    JobEvent::Stdout(line) => line.text.clone(),
                    _ => panic!("expected a line"),
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(batch(), ["1", "2"]);
        assert_eq!(batch(), ["3"]);
    }

    #[test]
    fn drain_events_empty_after_take() {
        let mut store = make_store();
        let id = start_echo(&mut store);
        let _rx = store.take_receiver(id, Some(1), TEST_PLUGIN).unwrap();

        let mut buf = Vec::new();
        store.drain_events(&task_owner(1), &mut buf);
        assert!(
            buf.is_empty(),
            "drained receiver yields no events via drain_events"
        );
    }

    fn lua_with_view(tx: Option<flume::Sender<UiAction>>) -> Lua {
        let lua = Lua::new();
        let t = lua.create_table().unwrap();
        winsaveview__register(&t, &lua, tx.clone()).unwrap();
        winrestview__register(&t, &lua, tx).unwrap();
        lua.globals().set("f", t).unwrap();
        lua
    }

    #[test_case::test_case("return f.winsaveview()" ; "winsaveview")]
    #[test_case::test_case("return f.winrestview({ topline = 3 })" ; "winrestview")]
    fn view_without_ui_returns_error_pair(code: &str) {
        let lua = lua_with_view(None);
        let (val, err): (Value, Option<String>) =
            smol::block_on(lua.load(code).eval_async()).unwrap();
        assert!(val.is_nil());
        assert_eq!(err.as_deref(), Some(NO_UI_ERR));
    }

    #[test]
    fn winsaveview_reports_the_viewport_one_based() {
        const SCROLL_TOP: u32 = 70_000;
        const LINE_COUNT: u32 = 100_000;
        const HEIGHT: u16 = 24;

        let (tx, rx) = flume::unbounded::<UiAction>();
        let lua = lua_with_view(Some(tx));
        std::thread::spawn(move || {
            let Ok(UiAction::WinSaveView { reply_tx }) = rx.recv() else {
                panic!("expected winsaveview request");
            };
            reply_tx
                .send(WinView {
                    scroll_top: SCROLL_TOP,
                    line_count: LINE_COUNT,
                    height: HEIGHT,
                    auto_scroll: false,
                })
                .unwrap();
        });
        let (view, err): (Table, Option<String>) =
            smol::block_on(lua.load("return f.winsaveview()").eval_async()).unwrap();
        assert_eq!(err, None);
        assert_eq!(view.get::<u32>("topline").unwrap(), SCROLL_TOP + 1);
        assert_eq!(view.get::<u32>("line_count").unwrap(), LINE_COUNT);
        assert_eq!(view.get::<u16>("height").unwrap(), HEIGHT);
        assert!(!view.get::<bool>("auto_scroll").unwrap());
    }

    #[test_case::test_case("{ topline = 12 }", 11 ; "explicit_topline")]
    #[test_case::test_case("{ topline = 70001 }", 70_000 ; "topline_over_u16")]
    #[test_case::test_case("{}", 0 ; "missing_topline_defaults_to_first_line")]
    #[test_case::test_case("{ topline = -5 }", 0 ; "below_range_clamps_to_first_line")]
    fn winrestview_forwards_zero_based_scroll_top(arg: &str, expected: u32) {
        let (tx, rx) = flume::unbounded::<UiAction>();
        let lua = lua_with_view(Some(tx));
        let (ok, err): (bool, Option<String>) = smol::block_on(
            lua.load(format!("return f.winrestview({arg})"))
                .eval_async(),
        )
        .unwrap();
        assert!(ok);
        assert_eq!(err, None);
        let Ok(UiAction::WinRestView { scroll_top }) = rx.recv() else {
            panic!("expected winrestview request");
        };
        assert_eq!(scroll_top, expected);
    }

    #[test]
    fn exit_cleanup_runs_before_a_failing_callback() {
        let lua = Lua::new();
        lua.set_app_data(JobStore::new());
        let callback = lua
            .create_function(|_, ()| Err::<(), _>(mlua::Error::runtime("callback failed")))
            .unwrap();
        let callback_key = lua.create_registry_value(callback).unwrap();
        with_jobs(&lua, |store| {
            store.jobs.insert(
                1,
                JobMeta {
                    owner: task_owner(1),
                    pid: 0,
                    callbacks: JobCallbacks {
                        on_exit: Some(callback_key),
                        ..JobCallbacks::default()
                    },
                    event_rx: None,
                    _queue: QueueOwner(Arc::default()),
                    waited_lines: Default::default(),
                    call: None,
                },
            );
        });

        assert!(deliver_job_event(&lua, 1, &JobEvent::Exit(0)).is_err());
        assert!(with_jobs(&lua, |store| store.is_empty(&task_owner(1))));
    }

    #[test]
    fn finish_releases_callback_registry_values() {
        let lua = Lua::new();
        let capture = Arc::new(());
        let callback_capture = Arc::clone(&capture);
        let callback = lua
            .create_function(move |_, ()| {
                let _ = &callback_capture;
                Ok(())
            })
            .unwrap();
        let callback_key = lua.create_registry_value(callback).unwrap();
        let mut store = make_store();
        store.jobs.insert(
            1,
            JobMeta {
                owner: task_owner(1),
                pid: 0,
                callbacks: JobCallbacks {
                    on_stdout: Some(callback_key),
                    ..JobCallbacks::default()
                },
                event_rx: None,
                _queue: QueueOwner(Arc::default()),
                waited_lines: Default::default(),
                call: None,
            },
        );
        assert_eq!(Arc::strong_count(&capture), 2);

        store.finish(&lua, 1);
        lua.gc_collect().unwrap();

        assert_eq!(Arc::strong_count(&capture), 1);
    }

    /// A reader buffer smaller than the lines, so they span several fills.
    const SMALL_READER: usize = 4;
    const LINE_CAP: usize = 4;

    fn first_line(content: &[u8], max_bytes: usize) -> Line {
        let mut reader = BufReader::with_capacity(SMALL_READER, content);
        next_line(&mut reader, max_bytes).unwrap().unwrap()
    }

    #[test_case::test_case(b"abc\n", "abc", 3 ; "short_line")]
    #[test_case::test_case(b"abcd\r\n", "abcd", 4 ; "crlf_at_the_cap")]
    #[test_case::test_case(b"abcdefgh\n", "abcd...", 8 ; "cut_line")]
    #[test_case::test_case(b"abcdefgh\r\n", "abcd...", 8 ; "cut_crlf_line")]
    #[test_case::test_case(b"abcdefgh", "abcd...", 8 ; "cut_line_at_eof")]
    #[test_case::test_case("abc\u{e9}fg\n".as_bytes(), "abc...", 7 ; "cut_backs_off_to_a_char_boundary")]
    #[test_case::test_case(b"a\xffb\n", "a\u{fffd}b", 3 ; "invalid_utf8_is_replaced")]
    fn next_line_cuts_and_reports_the_uncut_length(content: &[u8], text: &str, bytes: u64) {
        let line = first_line(content, LINE_CAP);
        assert_eq!((line.text.as_str(), line.bytes), (text, bytes));
    }

    #[test]
    fn next_line_resumes_after_a_cut_line() {
        let mut reader = BufReader::with_capacity(SMALL_READER, &b"abcdefgh\nnext\n"[..]);
        next_line(&mut reader, LINE_CAP).unwrap();
        let next = next_line(&mut reader, LINE_CAP).unwrap().unwrap();
        assert_eq!(next.text, "next");
        assert!(next_line(&mut reader, LINE_CAP).unwrap().is_none());
    }

    #[cfg(unix)]
    fn collect_until_exit(store: &JobStore, owner: &JobOwner) -> Vec<JobEvent> {
        let (mut events, mut buf) = (Vec::new(), Vec::new());
        poll_until("job exit", || {
            store.drain_events(owner, &mut buf);
            events.extend(buf.drain(..).map(|(_, event)| event));
            matches!(events.last(), Some(JobEvent::Exit(_))).then_some(())
        });
        events
    }

    #[cfg(unix)]
    #[test]
    fn reader_cuts_lines_at_max_line_bytes() {
        const LONG_LINE: &str = "abcdefgh";
        let mut store = make_store();
        store
            .start(
                task_owner(1),
                format!("echo {LONG_LINE}"),
                JobSpawn {
                    max_line_bytes: Some(LINE_CAP),
                    ..JobSpawn::default()
                },
                JobCallbacks::default(),
                Shell::default(),
            )
            .unwrap();

        let events = collect_until_exit(&store, &task_owner(1));

        let [JobEvent::Stdout(line), JobEvent::Exit(0)] = events.as_slice() else {
            panic!("expected one line and the exit");
        };
        let expected = format!("{}{LINE_CUT_MARKER}", &LONG_LINE[..LINE_CAP]);
        assert_eq!(line.text, expected);
        assert_eq!(line.bytes, LONG_LINE.len() as u64);
    }

    #[test]
    fn exit_passes_a_full_queue() {
        let (sender, events, _queue) = job_queue();
        sender.queue.bytes.store(JOB_QUEUE_BYTES, Ordering::Release);
        assert!(sender.send(JobEvent::Exit(0)));
        assert!(matches!(events.try_recv(), Some(JobEvent::Exit(0))));
    }

    #[cfg(unix)]
    mod backpressure {
        use super::*;

        /// Prints 4 KiB lines forever: a few thousand of them fill the queue.
        const FLOOD_CMD: &str = "yes \"$(printf '%04096d' 0)\"";
        const PADDED_LINE_BYTES: usize = 4096;
        const NEVER_FILLED: &str = "the job's queue never filled";
        const NEVER_RELEASED: &str = "a reader blocked on a full queue was never released";

        fn queue_of(store: &JobStore, id: u32) -> Arc<JobQueue> {
            let events = store.jobs[&id]
                .event_rx
                .as_ref()
                .expect("receiver in store");
            Arc::clone(&events.queue)
        }

        /// Starts {cmd} and waits for its queue to fill, so its readers are
        /// parked on a send.
        fn start_blocked(store: &mut JobStore, owner: JobOwner, cmd: &str) -> (u32, StartedJob) {
            let job = store
                .start(
                    owner,
                    cmd,
                    JobSpawn::default(),
                    JobCallbacks::default(),
                    Shell::default(),
                )
                .unwrap();
            let queue = queue_of(store, job.id);
            poll_until(NEVER_FILLED, || queue.is_full().then_some(()));
            (job.id, job)
        }

        #[test]
        fn blocked_reader_delivers_every_line_in_order() {
            let lines = 2 * JOB_QUEUE_BYTES / PADDED_LINE_BYTES;
            let mut store = make_store();
            let cmd = format!("seq -f %0{PADDED_LINE_BYTES}g 1 {lines}");
            let (_, job) = start_blocked(&mut store, task_owner(1), &cmd);
            assert!(
                !job.reaped.load(Ordering::Acquire),
                "a parked reader must hold off the exit"
            );

            let events = collect_until_exit(&store, &task_owner(1));

            let stdout: Vec<String> = events
                .iter()
                .filter_map(|event| match event {
                    JobEvent::Stdout(line) => Some(line.text.clone()),
                    _ => None,
                })
                .collect();
            let expected: Vec<String> = (1..=lines)
                .map(|n| format!("{n:0PADDED_LINE_BYTES$}"))
                .collect();
            assert!(stdout == expected, "lines were lost or reordered");
            assert!(matches!(events.last(), Some(JobEvent::Exit(0))));
        }

        /// The flood is four queues long and starts with a full one, so no
        /// machine is fast enough to reach its exit before the timeout.
        #[test]
        fn jobwait_times_out_during_a_flood_and_loses_no_output() {
            /// Short, so the reader refills the queue faster than it drains.
            const LINE_BYTES: usize = 256;
            let lines = 4 * JOB_QUEUE_BYTES / LINE_BYTES;
            let cmd = format!("seq -f %0{LINE_BYTES}g 1 {lines}");
            let lua = Lua::new();
            let (id, queued) = with_jobs(&lua, |store| {
                let (id, _) = start_blocked(store, plugin_owner(), &cmd);
                (id, store.jobs[&id].event_rx.as_ref().unwrap().len())
            });

            assert_eq!(wait_for_job(&lua, id, Some(0)), (None, None));
            let kept = with_jobs(&lua, |store| store.jobs[&id].waited_lines.0.len());
            // The queue counts a line just before it holds it.
            assert!(
                (queued..=queued + 1).contains(&kept),
                "{kept} lines read of the {queued} that were waiting"
            );

            let (result, _) = wait_for_job(&lua, id, Some(u32::MAX.into()));
            let stdout: String = result.unwrap().get("stdout").unwrap();
            assert_eq!(stdout.len(), lines * (LINE_BYTES + 1) - 1);
        }

        #[test]
        fn one_drain_takes_no_more_than_the_queue_held() {
            let mut store = make_store();
            let (id, _) = start_blocked(&mut store, task_owner(1), FLOOD_CMD);
            let mut buf = Vec::new();

            store.drain_events(&task_owner(1), &mut buf);
            store.kill(id, Some(1), TEST_PLUGIN);

            let drained: usize = buf.iter().map(|(_, event)| queued_bytes(event)).sum();
            assert!(drained <= JOB_QUEUE_BYTES + queued_bytes(&buf[0].1));
        }

        enum Teardown {
            KillOwner,
            DropStore,
            KillOwnerWhileCheckedOut,
        }

        /// The checked-out case is a receiver nobody drains: only closing
        /// the job's queue can release the readers and the wait thread.
        #[test_case::test_case(Teardown::KillOwner ; "kill_owner")]
        #[test_case::test_case(Teardown::DropStore ; "drop_store")]
        #[test_case::test_case(Teardown::KillOwnerWhileCheckedOut ; "kill_owner_while_checked_out")]
        fn teardown_releases_blocked_readers(teardown: Teardown) {
            let lua = Lua::new();
            let mut store = make_store();
            let (id, _) = start_blocked(&mut store, task_owner(1), FLOOD_CMD);
            let queue = queue_of(&store, id);
            let held = matches!(teardown, Teardown::KillOwnerWhileCheckedOut)
                .then(|| store.take_receiver(id, Some(1), TEST_PLUGIN).unwrap());

            match teardown {
                Teardown::DropStore => drop(store),
                Teardown::KillOwner | Teardown::KillOwnerWhileCheckedOut => {
                    store.kill_owner(&lua, &task_owner(1));
                }
            }

            // Every reader and the wait thread hold the queue until they end.
            let left = 1 + usize::from(held.is_some());
            poll_until(NEVER_RELEASED, || {
                (Arc::strong_count(&queue) == left).then_some(())
            });
        }

        #[test]
        fn jobstop_on_a_blocked_job_drains_to_exit() {
            let mut store = make_store();
            let (id, _) = start_blocked(&mut store, task_owner(1), FLOOD_CMD);

            store.kill(id, Some(1), TEST_PLUGIN);
            let events = collect_until_exit(&store, &task_owner(1));

            let delivered: usize = events.iter().map(queued_bytes).sum();
            assert!(delivered > JOB_QUEUE_BYTES, "queued lines were lost");
        }
    }
}
