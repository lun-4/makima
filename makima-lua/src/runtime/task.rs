use super::async_task::{BufsClaim, PendingAsyncTask, SpawnQueue, TaskCall, until_abandoned};
use super::gate::{ActiveMutationTask, GateGuard, InflightGate, MUTATION_TASK, covered};
use super::tool_call::strip_traceback;
use super::{
    ASYNC_RUN_DEFAULT_DEADLINE, CANCELLED_MSG, DISPATCH_POLL_INTERVAL, HANDLER_TIMEOUT_MSG,
    MAX_FORGIVEN_WAIT,
};
use crate::api::autocmd::{self, EventData};
use crate::api::r#fn::{JobOwner, JobStore, deliver_job_event};
use crate::api::registry::release_keys;
use crate::api::ui::buf::BufferStore;
use crate::api::util::command::ArgumentValues;
use crate::api::util::image::LuaImage;
use crate::api::util::lua_serde::into_lua_serde;
use crate::orchestration::{PinnedCommandTarget, TrustedTarget};
use event_listener::Event;
use luau_host::{KILL_GRACE, WATCHDOG_POLL_INTERVAL};
use makima_agent::cancel::{CancelToken, CancelTrigger, PublicationRegistration};
use makima_agent::tools::Deadline;
use makima_agent::{AgentRef, CallFeed, CurrentManagedTurn, MoveError, MovedBy, SharedBuf};
use makima_commands::CommandInvocation;
use makima_domain::LockExt;
use makima_domain::id::{MakimaId, SessionRef};
use makima_protocol::hello::ClientId;
use makima_storage::checkpoint::CheckpointPublication;
use mlua::{Function, Lua, RegistryKey};
use serde::Serialize;
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::panic::catch_unwind;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

const COMMAND_COMPLETION_DEADLINE: Duration = Duration::from_secs(2);
static NEXT_TASK_ID: AtomicU64 = AtomicU64::new(1);
pub(super) const SPAWN_QUEUE_NOT_INIT: &str = "spawn queue not initialized";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum KillReason {
    Cancelled,
    Deadline,
}

/// Shares invocation state between Lua execution and captured publication claims.
pub(crate) struct TaskCell {
    pub(crate) id: u64,
    pub(crate) cancel: CancelToken,
    pub(super) worker_cancel: Option<CancelToken>,
    pub(crate) managed_turn: Option<CurrentManagedTurn>,
    pub(crate) plugin_origin: Option<(Arc<str>, u64)>,
    pub(crate) plugin_owner: Option<Arc<crate::orchestration::PluginAuthority>>,
    pub(crate) scope_alive: bool,
    pub(super) mutation_owner: Option<TaskHandle>,
    pub(super) mutations_open: bool,
    pub(super) pending_mutations: usize,
    pub(super) mutations_changed: Event,
    publication_cancel: CancelToken,
    publication_trigger: Option<CancelTrigger>,
    pub(crate) delegated_tool: Option<DelegatedTool>,
    /// Ids of the tasks whose `makima.async.run` spawned this one, outermost first.
    pub(super) ancestors: Arc<[u64]>,
    /// How many event callbacks fired one another to start this task.
    pub(crate) event_depth: u8,
    pub(super) defer_close: Vec<ScopeCleanup>,
    /// End of the current kill grace, armed by the first watchdog poke that
    /// sees a doomed task and cleared at every yield.
    pub(super) kill_at: Cell<Option<Instant>>,
    kill_grace: Duration,
    /// The grace counts from the cancel, and not anew for each slice, since many
    /// tasks end with that cancel and each could loop.
    shares_grace: bool,
    /// When the watchdog last found the task doomed.
    poked_at: Cell<Option<Instant>>,
    /// When the watchdog first poked the task since it was last polled.
    held_since: Cell<Option<Instant>>,
    /// How far waiting moved `kill_at` back so far.
    forgiven: Cell<Duration>,
    /// Shared with the call's context, so a permission prompt pauses the
    /// budget the watchdog and [`until_abandoned`] enforce here too.
    pub(crate) deadline: RefCell<Deadline>,
    pub(crate) deadline_secs: Cell<Option<u64>>,
    /// The model call this task serves, when it is a tool handler.
    pub(crate) call: Option<Arc<makima_agent::CallScope>>,
    /// Move the call instead of killing it when the deadline lapses.
    pub(crate) expire_background: bool,
    /// Notified by `ctx:set_deadline`, so [`until_abandoned`] re-arms on the
    /// new deadline instead of staying parked on the one it started with.
    pub(crate) deadline_changed: Event,
    pub(crate) bufs: BufferStore,
    pub(crate) live: Option<Arc<CallFeed>>,
    /// The buf that owns click routing for this task: the last one passed
    /// to `ctx:live_buf` or returned as a reply/restore `body`. Fallback is
    /// the first buf the task created (`bufs.live_buf()`).
    pub(crate) root_buf: Option<Arc<SharedBuf>>,
    /// When `Some`, `makima.async.run` tasks queue here instead of the global
    /// `SpawnQueue` so restore can run them inline before snapshotting.
    pub(crate) inline_spawn: Option<Vec<PendingAsyncTask>>,
    /// Cleared for delivery scopes: a job may not bind to a scope that dies
    /// with one event-delivery batch.
    owns_jobs: bool,
    /// `makima.async.on_cancel` callbacks, fired once by [`ScopedFuture::poll`]
    /// and dropped, so a handler parked in an await still gets to paint the
    /// cancelled state before the host stops waiting for it.
    pub(super) cancel_hooks: Vec<RegistryKey>,
    pub(crate) cancel_hooks_fired: bool,
    /// Set by [`TaskScope::new`]; `enqueue_async_task` upgrades it so queued
    /// tasks share ownership of `bufs`. See [`BufsClaim`].
    pub(super) bufs_claim: Weak<BufsClaim>,
    /// Slash-command hops that led to this task, so `makima.api.run_command`
    /// can refuse to extend a chain that never ends. Inherited by
    /// `makima.async.run` tasks, or a cycle could hop through one and reset it.
    pub(crate) command_depth: u8,
    pub(crate) command_invocation: Option<CommandTaskInvocation>,
    /// The agent a keymap or event callback was pinned to, so nested
    /// `run_command` calls address it rather than current focus.
    pub(crate) pinned_target: Option<TrustedTarget>,
    /// The client whose key or click led to this task. It gets what the task
    /// asks a frontend for.
    pub(crate) client: Option<ClientId>,
    /// The agent this task runs for. It grants no authority, so it is also set
    /// where the task gets none, and stays when the agent is gone.
    pub(crate) caller: Option<AgentRef>,
}

impl TaskCell {
    pub(crate) fn register_publication(
        &self,
        publication: &CheckpointPublication,
    ) -> [PublicationRegistration; 2] {
        if !self.is_live() {
            publication.cancel();
        }
        [
            self.publication_cancel.register_publication(publication),
            self.cancel.register_publication(publication),
        ]
    }

    pub(crate) fn invalidate_publications(&mut self) {
        self.publication_trigger.take();
    }

    pub(crate) fn set_plugin_origin(&mut self, origin: Option<(Arc<str>, u64)>) {
        if self.plugin_origin != origin {
            self.publication_trigger.take();
            let (trigger, cancel) = CancelToken::new();
            self.publication_trigger = Some(trigger);
            self.publication_cancel = cancel;
            self.plugin_origin = origin;
        }
    }

    pub(crate) fn validate_plugin_effect(&self) -> Result<(), String> {
        if self
            .plugin_owner
            .as_ref()
            .is_some_and(|owner| !owner.is_alive())
        {
            return Err(crate::agent_errors::AgentApiError::OrchestrationContextExpired.into());
        }
        if !self.is_live() {
            return Err(crate::agent_errors::AgentApiError::InvocationExpired.into());
        }
        Ok(())
    }

    pub(crate) fn is_live(&self) -> bool {
        if !self.scope_alive || self.cancel.is_cancelled() {
            return false;
        }
        if self.call.as_ref().is_some_and(|call| call.is_moved()) {
            return true;
        }
        let now = Instant::now();
        self.effective_deadline()
            .is_none_or(|deadline| now <= deadline || self.expire_to_background())
    }

    pub(super) fn effective_deadline(&self) -> Option<Instant> {
        self.deadline.borrow().instant()
    }

    /// Moves the call to the background instead of timing it out. `task_stop`
    /// can still end it.
    pub(super) fn expire_to_background(&self) -> bool {
        if !self.expire_background || self.effective_deadline().is_none() {
            return false;
        }
        let Some(call) = &self.call else {
            return false;
        };
        let moved = call.agent().is_some()
            && matches!(
                call.move_home(MovedBy::Deadline),
                Ok(()) | Err(MoveError::AlreadyMoved)
            );
        if moved {
            self.deadline.take();
        }
        moved
    }

    pub(crate) fn new(
        cancel: CancelToken,
        deadline: Option<Instant>,
        live: Option<Arc<CallFeed>>,
    ) -> Self {
        let (publication_trigger, publication_cancel) = CancelToken::new();
        Self {
            id: NEXT_TASK_ID.fetch_add(1, Ordering::Relaxed),
            cancel,
            worker_cancel: None,
            managed_turn: None,
            delegated_tool: None,
            ancestors: Arc::default(),
            event_depth: 0,
            plugin_origin: None,
            plugin_owner: None,
            scope_alive: true,
            mutation_owner: None,
            mutations_open: true,
            pending_mutations: 0,
            mutations_changed: Event::new(),
            publication_cancel,
            publication_trigger: Some(publication_trigger),
            defer_close: Vec::new(),
            kill_at: Cell::new(None),
            kill_grace: KILL_GRACE,
            shares_grace: false,
            poked_at: Cell::new(None),
            held_since: Cell::new(None),
            forgiven: Cell::default(),
            deadline: RefCell::new(Deadline::from(deadline)),
            deadline_secs: Cell::new(None),
            call: None,
            expire_background: false,
            deadline_changed: Event::new(),
            bufs: BufferStore::new(),
            live,
            root_buf: None,
            inline_spawn: None,
            cancel_hooks: Vec::new(),
            cancel_hooks_fired: false,
            bufs_claim: Weak::new(),
            owns_jobs: true,
            command_depth: 0,
            command_invocation: None,
            pinned_target: None,
            client: None,
            caller: None,
        }
    }

    pub(super) fn with_kill_grace(mut self, kill_grace: Duration) -> Self {
        self.kill_grace = kill_grace;
        self
    }

    pub(super) fn with_shared_grace(mut self, shares_grace: bool) -> Self {
        self.shares_grace = shares_grace;
        self
    }

    pub(crate) fn into_handle(self) -> TaskHandle {
        Arc::new(Mutex::new(self))
    }

    /// Cancel outranks the deadline: once nobody waits for the reply,
    /// reporting a timeout would only mislead.
    pub(super) fn doomed(&self, now: Instant) -> Option<KillReason> {
        if self.cancel.is_cancelled() {
            Some(KillReason::Cancelled)
        } else if self.call.as_ref().is_some_and(|call| call.is_moved()) {
            None
        } else if self.effective_deadline().is_some_and(|d| now > d) {
            (!self.expire_to_background()).then_some(KillReason::Deadline)
        } else {
            None
        }
    }

    /// [`Self::doomed`] gated by [`KILL_GRACE`]: the task is only shot
    /// once it has run for a whole grace inside one execution slice.
    pub(super) fn kill_due(&self, now: Instant) -> Option<KillReason> {
        let Some(reason) = self.doomed(now) else {
            self.renew_kill_grace();
            return None;
        };
        // A running task is poked once per tick. A longer gap means it waited,
        // for a disk or for a CPU, so the kill moves back by as much. One wait
        // may take what it takes; what is limited is how often that goes on.
        let gap = self.poked_at.replace(Some(now)).map(|last| now - last);
        let waited = gap
            .filter(|_| self.forgiven.get() < MAX_FORGIVEN_WAIT)
            .unwrap_or_default()
            .saturating_sub(WATCHDOG_POLL_INTERVAL);
        self.forgiven.set(self.forgiven.get() + waited);
        match self.kill_at.get().map(|kill_at| kill_at + waited) {
            Some(kill_at) if now <= kill_at => {
                self.kill_at.set(Some(kill_at));
                None
            }
            // A new slice starts: a raise is usually caught, and what runs
            // next is the cleanup the grace exists for.
            stamp => {
                self.forgiven.take();
                self.kill_at.set(Some(self.grace_end(now)));
                stamp.is_some().then_some(reason)
            }
        }
    }

    /// When a slice that begins {now} has to end. After a shared grace there is
    /// still a tick of the watchdog left, for the short cleanup behind a wait.
    fn grace_end(&self, now: Instant) -> Instant {
        let shared = self.cancel.cancelled_at().filter(|_| self.shares_grace);
        shared.map_or(now + self.kill_grace, |at| {
            (at + self.kill_grace).max(now + WATCHDOG_POLL_INTERVAL)
        })
    }

    /// Whether the task has run for a whole grace without a pause, cancelled or
    /// not. All other tasks wait for it.
    pub(super) fn holds_thread(&self, now: Instant) -> bool {
        let since = self.held_since.get().unwrap_or(now);
        self.held_since.set(Some(since));
        now - since >= self.kill_grace
    }

    /// The task yielded, so its grace starts over: a task parked in an await
    /// would otherwise burn the whole budget before it gets to clean up.
    pub(super) fn renew_kill_grace(&self) {
        self.kill_at.set(None);
        self.poked_at.set(None);
        self.forgiven.take();
    }

    /// Takes what leads from the task to its agent, and so to the history of
    /// the whole session. The cell can outlive the task by far: the last tool
    /// calls keep theirs to answer clicks, and an overlapping task can put it
    /// back as the running one.
    fn take_agent(&mut self) -> impl Sized + use<> {
        (
            self.managed_turn.take(),
            self.command_invocation.take(),
            self.pinned_target.take(),
            self.caller.take(),
            self.call.take(),
        )
    }

    /// Hooks of a task that ended without a cancel never fire, so this is
    /// the only thing that unpins their closures and captures.
    fn clear_cancel_hooks(&mut self, lua: &Lua) {
        for key in self.cancel_hooks.drain(..) {
            release_keys(lua, [key]);
        }
    }
}

#[derive(Clone)]
pub(crate) struct CommandTaskInvocation {
    pub(crate) invocation: CommandInvocation,
}

pub(crate) type TaskHandle = Arc<Mutex<TaskCell>>;

pub(super) type LiveTasks = Rc<RefCell<HashMap<String, TaskHandle>>>;
pub(super) type WarmTools = Rc<RefCell<VecDeque<WarmTool>>>;

/// A finished tool that still answers clicks. `handle` is a fresh cell
/// holding only the root buf; `_claim` keeps the buf handler slots alive
/// (they normally clear at scope drop) until this entry is evicted.
pub(super) struct WarmTool {
    pub(super) id: String,
    pub(super) handle: TaskHandle,
    pub(super) _claim: Arc<BufsClaim>,
}

pub(crate) fn lock_cell(handle: &TaskHandle) -> std::sync::MutexGuard<'_, TaskCell> {
    handle.lock_unpoisoned()
}

/// Backs `makima.async.on_cancel`. An already cancelled task has no
/// transition left for [`ScopedFuture::poll`] to ride, so it fires inline,
/// and only after registering, so a raising hook is contained either way
/// instead of blowing up whoever armed it.
pub(crate) fn register_cancel_hook(lua: &Lua, callback: Function) -> Result<(), mlua::Error> {
    let handle = active_task(lua);
    let key = lua.create_registry_value(callback)?;
    let cancelled = {
        let mut cell = lock_cell(&handle);
        cell.cancel_hooks.push(key);
        cell.cancel.is_cancelled()
    };
    if cancelled {
        fire_cancel_hooks(lua, &handle, KillReason::Cancelled);
    }
    Ok(())
}

pub(super) fn fire_cancel_hooks(lua: &Lua, handle: &TaskHandle, reason: KillReason) {
    // Hooks word their partial-output marker from this string.
    let reason = match reason {
        KillReason::Cancelled => CANCELLED_MSG,
        KillReason::Deadline => HANDLER_TIMEOUT_MSG,
    };
    let hooks = {
        let mut cell = lock_cell(handle);
        cell.cancel_hooks_fired = true;
        std::mem::take(&mut cell.cancel_hooks)
    };
    for key in hooks {
        if let Err(e) = lua
            .registry_value::<Function>(&key)
            .and_then(|f| f.call::<()>(reason))
        {
            tracing::warn!(error = %strip_traceback(&e), "cancel hook failed");
        }
        release_keys(lua, [key]);
    }
}

pub(super) fn resolve_root_buf(handle: &TaskHandle) -> Option<Arc<SharedBuf>> {
    let cell = lock_cell(handle);
    cell.root_buf
        .clone()
        .or_else(|| cell.bufs.live_buf().cloned())
}

/// Scopes a `TaskCell` into `Lua::app_data` for one task, restoring
/// the previous on drop. Async work must use `scope_future` because
/// concurrent tasks on the same executor overwrite app_data between yields.
pub(crate) struct TaskScope {
    pub(super) lua: Lua,
    pub(super) handle: TaskHandle,
    prev: Option<TaskHandle>,
    /// Dropped after `Drop::drop` runs, so jobs die before bufs can clear.
    /// Warm entries clone it to keep buf handlers alive past completion.
    pub(super) bufs_claim: Arc<BufsClaim>,
}

impl TaskScope {
    pub(crate) fn new(lua: &Lua, cell: TaskCell) -> Self {
        let handle: TaskHandle = Arc::new(Mutex::new(cell));
        let claim = Arc::new(BufsClaim(Arc::clone(&handle)));
        lock_cell(&handle).bufs_claim = Arc::downgrade(&claim);
        let prev = lua.set_app_data::<TaskHandle>(Arc::clone(&handle));
        Self {
            lua: lua.clone(),
            handle,
            prev,
            bufs_claim: claim,
        }
    }

    /// The shared Lua keeps the last task's handle around, so system
    /// callbacks need a fresh scope or the watchdog interrupt kills them
    /// (stale handle looks cancelled).
    pub(crate) fn detached(lua: &Lua) -> Self {
        Self::new(lua, TaskCell::new(CancelToken::none(), None, None))
    }

    /// [`Self::detached`] for event-delivery batches: the scope dies with the
    /// batch, so a job bound to it would be killed microseconds after its
    /// callback returns. `job_task_id` returns `None` under it, turning that
    /// silent kill into a loud `jobstart` error.
    pub(crate) fn delivery(lua: &Lua) -> Self {
        let scope = Self::detached(lua);
        lock_cell(&scope.handle).owns_jobs = false;
        scope
    }

    pub(crate) fn handle(&self) -> &TaskHandle {
        &self.handle
    }

    pub(crate) fn bufs_claim(&self) -> Arc<BufsClaim> {
        Arc::clone(&self.bufs_claim)
    }

    pub(crate) fn scope_future<F>(&self, inner: F) -> ScopedFuture<F> {
        ScopedFuture::new(self.lua.clone(), Arc::clone(&self.handle), inner)
    }
}

/// Runs an async system callback under a [detached] scope.
///
/// Job callbacks (`on_stdout` etc.) are pumped whenever {fut} is
/// suspended, so a handler parked in e.g. `win:recv()` still streams
/// job output, like Neovim firing callbacks from its idle event loop.
///
/// [detached]: TaskScope::detached
pub(crate) async fn run_detached<F: Future>(lua: &Lua, fut: F) -> F::Output {
    run_scoped(lua, TaskScope::detached(lua), fut).await
}

pub(super) fn dispatch_host_autocmd(
    lua: &Lua,
    event: &str,
    data: &Value,
    agent: Option<&AgentRef>,
) {
    let _scope = TaskScope::detached(lua);
    autocmd::dispatch(lua, event, None, EventData::Host(data), agent);
}

pub(super) async fn run_callback<F: Future>(lua: &Lua, fut: F) -> F::Output {
    run_scoped(
        lua,
        TaskScope::new(lua, TaskCell::new(CancelToken::none(), None, None)),
        fut,
    )
    .await
}

/// [`run_detached`] for plugin code a host caller is blocked on, carrying every
/// obligation that waiting creates:
///
/// - counted against the [`InflightGate`], so a reload drains the code instead
///   of tearing its environment away;
/// - [`covered`], so a tool call the code makes rides this slot rather than
///   queueing behind a gate its own caller is holding;
/// - scoped to the caller's cancellation and `deadline`, so the watchdog can
///   interrupt code that spins past either;
/// - [`until_abandoned`], the only thing that ends code parked in an await,
///   which runs no Lua for the watchdog to interrupt.
///
/// `Err` says why the wait ended, never how the code fared.
pub(super) async fn run_awaited<F: Future>(
    lua: &Lua,
    gate: &Rc<InflightGate>,
    cancel: CancelToken,
    deadline: Instant,
    caller: Option<AgentRef>,
    shares_grace: bool,
    fut: F,
) -> Result<F::Output, &'static str> {
    let mut cell = TaskCell::new(cancel, Some(deadline), None).with_shared_grace(shares_grace);
    cell.caller = caller;
    let scope = TaskScope::new(lua, cell);
    let handle = Arc::clone(scope.handle());
    covered(
        Some(GateGuard::new(gate)),
        until_abandoned(run_scoped(lua, scope, fut), &handle),
    )
    .await
}

/// [`run_detached`] for a slash-command handler, seeding the hop count that
/// `makima.api.run_command` checks before extending the chain. `Err` means
/// {cancel} fired: the handler is dropped where it waits, and everything
/// bound to its scope closes.
pub(super) async fn run_command_scoped<F: Future>(
    lua: &Lua,
    invocation: CommandInvocation,
    target: Option<TrustedTarget>,
    cancel: CancelToken,
    fut: F,
) -> Result<F::Output, String> {
    let scope = TaskScope::new(lua, TaskCell::new(cancel.clone(), None, None));
    {
        let mut cell = lock_cell(scope.handle());
        cell.command_depth = invocation.depth as u8;
        cell.caller = invocation
            .admission_context::<PinnedCommandTarget>()
            .map(|pinned| pinned.target.clone())
            .or_else(|| {
                let trusted = invocation.admission_context::<TrustedTarget>()?;
                Some(trusted.target.clone())
            });
        cell.command_invocation = Some(CommandTaskInvocation { invocation });
        cell.pinned_target = target;
    }
    run_scoped(lua, scope, cancel.race(fut)).await
}

/// The `opts` a command handler receives: the raw argument remainder, plus
/// the decoded tokens and name-keyed values of a typed command.
#[derive(Serialize)]
pub(super) struct CommandArgs {
    args: String,
    images: Vec<LuaImage>,
    fargs: Option<Vec<String>>,
    values: Option<BTreeMap<String, Option<ArgumentValues>>>,
}

into_lua_serde!(CommandArgs);

impl CommandArgs {
    pub(super) fn new(invocation: &CommandInvocation) -> Self {
        let parsed = invocation.parsed_arguments.as_ref();
        Self {
            args: invocation.arguments.as_ref().to_owned(),
            images: invocation
                .content
                .attachments
                .iter()
                .map(LuaImage::from)
                .collect(),
            fargs: parsed.map(|parsed| {
                parsed
                    .tokens()
                    .iter()
                    .map(|token| token.value.as_ref().to_owned())
                    .collect()
            }),
            values: parsed.map(|parsed| {
                parsed
                    .arguments()
                    .iter()
                    .map(|argument| {
                        let value = if argument.variadic {
                            Some(ArgumentValues::Many(
                                argument.values.iter().map(Into::into).collect(),
                            ))
                        } else {
                            argument
                                .values
                                .first()
                                .map(|value| ArgumentValues::One(value.into()))
                        };
                        (argument.name.as_ref().to_owned(), value)
                    })
                    .collect()
            }),
        }
    }
}

pub(super) async fn run_command_completion_scoped<F: Future>(
    lua: &Lua,
    cancel: CancelToken,
    fut: F,
) -> Option<F::Output> {
    let scope = TaskScope::new(
        lua,
        TaskCell::new(
            cancel.clone(),
            Some(Instant::now() + COMMAND_COMPLETION_DEADLINE),
            None,
        ),
    );
    let deadline = smol::Timer::after(COMMAND_COMPLETION_DEADLINE);
    let bounded = smol::future::or(async { Some(fut.await) }, async {
        deadline.await;
        None
    });
    let result = scope
        .scope_future(cancel.race(bounded))
        .await
        .ok()
        .flatten();
    drop(scope);
    result
}

pub(crate) async fn run_scoped<F: Future>(lua: &Lua, scope: TaskScope, fut: F) -> F::Output {
    let handle = Arc::clone(scope.handle());
    let pump = async {
        let mut event_buf = Vec::new();
        loop {
            let owner = JobOwner::Task(lock_cell(&handle).id);
            with_jobs(lua, |store| store.drain_events(&owner, &mut event_buf));
            for (job_id, event) in event_buf.drain(..) {
                if let Err(e) = deliver_job_event(lua, job_id, &event) {
                    tracing::warn!(error = %strip_traceback(&e), "detached job callback failed");
                }
            }
            smol::Timer::after(DISPATCH_POLL_INTERVAL).await;
        }
    };
    let out = scope.scope_future(smol::future::or(fut, pump)).await;
    drop(scope);
    out
}

impl Drop for TaskScope {
    fn drop(&mut self) {
        let (task_id, cleanup, _agent) = {
            let mut cell = lock_cell(&self.handle);
            cell.scope_alive = false;
            cell.publication_trigger.take();
            cell.clear_cancel_hooks(&self.lua);
            (
                cell.id,
                std::mem::take(&mut cell.defer_close),
                cell.take_agent(),
            )
        };
        for cleanup in cleanup.into_iter().rev() {
            if catch_unwind(std::panic::AssertUnwindSafe(cleanup.close)).is_err() {
                tracing::error!(task_id, "scope resource cleanup panicked");
            }
        }
        with_jobs(&self.lua, |store| {
            store.kill_owner(&self.lua, &JobOwner::Task(task_id));
        });
        match self.prev.take() {
            Some(p) => {
                self.lua.set_app_data(p);
            }
            None => {
                self.lua.remove_app_data::<TaskHandle>();
            }
        }
    }
}

pin_project_lite::pin_project! {
    /// Re-publishes the task handle on every `poll` so concurrent tasks
    /// on the shared Lua each see their own `TaskCell`.
    pub(crate) struct ScopedFuture<F> {
        lua: Lua,
        handle: TaskHandle,
        // Without it nothing polls a handler parked in an await, so its cancel
        // hooks would never fire. Already `Box::pin`ned: no structural pinning.
        cancel_wait: Option<Pin<Box<dyn Future<Output = ()>>>>,
        #[pin]
        inner: F,
    }
}

impl<F> ScopedFuture<F> {
    pub(super) fn new(lua: Lua, handle: TaskHandle, inner: F) -> Self {
        let cancel = lock_cell(&handle).cancel.clone();
        Self {
            lua,
            handle,
            cancel_wait: Some(Box::pin(async move { cancel.cancelled().await })),
            inner,
        }
    }
}

impl<F: Future> Future for ScopedFuture<F> {
    type Output = F::Output;
    fn poll(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.project();
        {
            let cell = lock_cell(this.handle);
            cell.renew_kill_grace();
            cell.held_since.take();
        }
        let prev = this.lua.set_app_data::<TaskHandle>(Arc::clone(this.handle));
        let _mutation_task =
            ActiveMutationTask(MUTATION_TASK.replace(Some(Arc::clone(this.handle))));
        if let Some(wait) = this.cancel_wait.as_mut()
            && wait.as_mut().poll(cx).is_ready()
        {
            *this.cancel_wait = None;
            fire_cancel_hooks(this.lua, this.handle, KillReason::Cancelled);
        }
        let result = this.inner.poll(cx);
        match prev {
            Some(p) => {
                this.lua.set_app_data(p);
            }
            None => {
                this.lua.remove_app_data::<TaskHandle>();
            }
        }
        result
    }
}

pub(crate) fn current_managed_turn(lua: &Lua) -> Option<CurrentManagedTurn> {
    let handle = lua.app_data_ref::<TaskHandle>()?;
    let cell = lock_cell(&handle);
    cell.scope_alive
        .then(|| cell.managed_turn.clone())
        .flatten()
}

pub(crate) fn current_plugin(lua: &Lua) -> Option<(Arc<str>, u64)> {
    let handle = lua.app_data_ref::<TaskHandle>()?;
    let cell = lock_cell(&handle);
    cell.scope_alive
        .then(|| cell.plugin_origin.clone())
        .flatten()
}

pub(crate) fn bind_plugin_owner(
    lua: &Lua,
    plugin: Arc<str>,
    owner: Arc<crate::orchestration::PluginAuthority>,
) -> mlua::Result<()> {
    let task = active_task(lua);
    let mut cell = lock_cell(&task);
    cell.set_plugin_origin(Some((plugin, owner.generation())));
    cell.plugin_owner = Some(owner);
    cell.validate_plugin_effect().map_err(mlua::Error::runtime)
}

pub(crate) fn validate_plugin_effect(lua: &Lua) -> Result<(), String> {
    let Some(task) = lua.app_data_ref::<TaskHandle>() else {
        return Ok(());
    };
    lock_cell(&task).validate_plugin_effect()
}

/// A cleanup the task runs when its scope ends. `pending` says whether it
/// still has anything to do; one that does not is dropped when the next is
/// registered, so a callback that keeps creating and closing helpers keeps
/// as many as it has open.
pub(super) struct ScopeCleanup {
    pending: Option<Box<dyn Fn() -> bool + Send>>,
    close: Box<dyn FnOnce() + Send>,
}

pub(crate) fn register_defer_close(
    lua: &Lua,
    close: Box<dyn FnOnce() + Send>,
) -> Result<(), String> {
    register_scope_cleanup(lua, None, close)
}

/// [`register_defer_close`] for a cleanup that is only needed while
/// {pending} holds.
pub(crate) fn register_defer_close_while(
    lua: &Lua,
    pending: Box<dyn Fn() -> bool + Send>,
    close: Box<dyn FnOnce() + Send>,
) -> Result<(), String> {
    register_scope_cleanup(lua, Some(pending), close)
}

fn register_scope_cleanup(
    lua: &Lua,
    pending: Option<Box<dyn Fn() -> bool + Send>>,
    close: Box<dyn FnOnce() + Send>,
) -> Result<(), String> {
    let handle = lua
        .app_data_ref::<TaskHandle>()
        .ok_or("no active task scope")?;
    let mut cell = lock_cell(&handle);
    if !cell.scope_alive || cell.cancel.is_cancelled() {
        return Err("task scope expired".into());
    }
    cell.defer_close
        .retain(|cleanup| cleanup.pending.as_ref().is_none_or(|pending| pending()));
    cell.defer_close.push(ScopeCleanup { pending, close });
    Ok(())
}

pub(crate) fn active_task(lua: &Lua) -> TaskHandle {
    lua.app_data_ref::<TaskHandle>()
        .map(|r| Arc::clone(&*r))
        .expect("task accessor called outside a task scope")
}

pub(crate) fn with_jobs<R>(lua: &Lua, f: impl FnOnce(&mut JobStore) -> R) -> R {
    if lua.app_data_ref::<JobStore>().is_none() {
        lua.set_app_data(JobStore::new());
    }
    let mut store = lua
        .app_data_mut::<JobStore>()
        .expect("job store was just installed");
    store.reclaim_released();
    f(&mut store)
}

pub(crate) fn active_task_id(lua: &Lua) -> Option<u64> {
    let handle = lua.app_data_ref::<TaskHandle>()?;
    Some(lock_cell(&handle).id)
}

/// Whether the running task may act on behalf of `origin`: it is `origin`
/// or an async worker `origin` spawned. A sibling invocation under the same
/// managed turn is not. Callers must not hold `origin`'s lock.
pub(crate) fn same_invocation(lua: &Lua, origin: &TaskHandle) -> bool {
    let Some(current) = lua.app_data_ref::<TaskHandle>() else {
        return false;
    };
    if Arc::ptr_eq(&current, origin) {
        return true;
    }
    let origin = lock_cell(origin).id;
    lock_cell(&current).ancestors.contains(&origin)
}

/// Slash-command hops that led to the running task; 0 outside a command
/// handler, so a keybind or tool calling `makima.api.run_command` starts fresh.
pub(crate) fn command_depth(lua: &Lua) -> u8 {
    lua.app_data_ref::<TaskHandle>()
        .map_or(0, |handle| lock_cell(&handle).command_depth)
}

pub(crate) fn pinned_target(lua: &Lua) -> Option<crate::orchestration::TrustedTarget> {
    lua.app_data_ref::<TaskHandle>()
        .and_then(|handle| lock_cell(&handle).pinned_target.clone())
}

/// The client whose key or click the running task goes back to.
pub(crate) fn acting_client(lua: &Lua) -> Option<ClientId> {
    lua.app_data_ref::<TaskHandle>()
        .and_then(|handle| lock_cell(&handle).client)
}

/// What the running task does from now on is for {client}.
pub(crate) fn act_for(lua: &Lua, client: ClientId) {
    if let Some(handle) = lua.app_data_ref::<TaskHandle>() {
        lock_cell(&handle).client = Some(client);
    }
}

/// The agent the running task works for: the one whose turn it serves, or the
/// one its command, keymap or event was for. `None` for code that no agent
/// asked for, such as a timer. The agent may be gone by now.
pub(crate) fn calling_agent(lua: &Lua) -> Option<AgentRef> {
    current_managed_turn(lua)
        .map(|turn| turn.manager().reference(turn.agent_id()))
        .or_else(|| {
            let handle = lua.app_data_ref::<TaskHandle>()?;
            lock_cell(&handle).caller.clone()
        })
}

/// [`calling_agent`] for what runs inside a tool call of that agent, and the
/// events it fires. A command or a key runs for an agent too, but the user is
/// there and can mean something else than that agent.
pub(crate) fn tool_call_agent(lua: &Lua) -> Option<AgentRef> {
    (in_delegated_tool(lua) || current_managed_turn(lua).is_some())
        .then(|| calling_agent(lua))
        .flatten()
}

pub(crate) fn command_invocation(lua: &Lua) -> Option<CommandTaskInvocation> {
    lua.app_data_ref::<TaskHandle>()
        .and_then(|handle| lock_cell(&handle).command_invocation.clone())
}

/// A tool handler acting for a delegated turn, and the session that turn
/// belongs to.
#[derive(Clone, Default)]
pub(crate) struct DelegatedTool {
    pub(crate) session: Option<MakimaId>,
}

pub(crate) fn delegated_tool(lua: &Lua) -> Option<DelegatedTool> {
    lua.app_data_ref::<TaskHandle>()
        .and_then(|handle| lock_cell(&handle).delegated_tool.clone())
}

pub(crate) fn in_delegated_tool(lua: &Lua) -> bool {
    lua.app_data_ref::<TaskHandle>()
        .is_some_and(|handle| lock_cell(&handle).delegated_tool.is_some())
}

/// Host entry points registered from a delegated tool would later run with
/// trusted contexts, so registration requires a non-delegated caller.
pub(crate) fn deny_delegated_registration(lua: &Lua) -> mlua::Result<()> {
    if in_delegated_tool(lua) {
        return Err(mlua::Error::runtime(
            crate::agent_errors::AgentApiError::DelegatedRegistration.message(),
        ));
    }
    validate_plugin_effect(lua).map_err(mlua::Error::runtime)
}

/// Task id for job ownership; `None` under a delivery scope.
pub(crate) fn job_task_id(lua: &Lua) -> Option<u64> {
    let handle = lua.app_data_ref::<TaskHandle>()?;
    let cell = lock_cell(&handle);
    cell.owns_jobs.then_some(cell.id)
}

pub(crate) fn with_task_bufs<R>(lua: &Lua, f: impl FnOnce(&mut BufferStore) -> R) -> R {
    if let Some(handle) = lua.app_data_ref::<TaskHandle>() {
        f(&mut lock_cell(&handle).bufs)
    } else {
        if lua.app_data_ref::<BufferStore>().is_none() {
            lua.set_app_data(BufferStore::new());
        }
        let mut store = lua
            .app_data_mut::<BufferStore>()
            .expect("buffer store was just installed");
        f(&mut store)
    }
}

pub(crate) fn enqueue_async_task(lua: &Lua, work_fn: RegistryKey) -> Result<(), mlua::Error> {
    let handle = lua.app_data_ref::<TaskHandle>();
    let (cancel, live_ctx, managed_turn, command_depth, command_invocation, ancestors) =
        match &handle {
            Some(h) => {
                let cell = lock_cell(h);
                (
                    cell.worker_cancel.as_ref().unwrap_or(&cell.cancel).clone(),
                    cell.live.clone(),
                    cell.managed_turn.clone(),
                    cell.command_depth,
                    cell.command_invocation.clone(),
                    cell.ancestors.iter().copied().chain([cell.id]).collect(),
                )
            }
            None => (CancelToken::none(), None, None, 0, None, Arc::default()),
        };

    let mut task = PendingAsyncTask {
        work_fn,
        cancel,
        deadline: Some(Instant::now() + ASYNC_RUN_DEFAULT_DEADLINE),
        live_ctx,
        owner: None,
        plugin_grant: None,
        managed_turn,
        ancestors,
        delegated_tool: handle
            .as_ref()
            .and_then(|handle| lock_cell(handle).delegated_tool.clone()),
        command_depth,
        command_invocation,
        pinned_target: handle
            .as_ref()
            .and_then(|handle| lock_cell(handle).pinned_target.clone()),
        caller: handle
            .as_ref()
            .and_then(|handle| lock_cell(handle).caller.clone()),
        call: TaskCall::Plain,
    };

    if let Some(h) = &handle {
        let mut cell = lock_cell(h);
        // Inline tasks live inside the cell, so a claim there would be a
        // strong Arc cycle; they run before the scope drops anyway.
        if let Some(inline) = cell.inline_spawn.as_mut() {
            inline.push(task);
            return Ok(());
        }
        task.owner = cell.bufs_claim.upgrade();
    }

    let queue = lua
        .app_data_ref::<SpawnQueue>()
        .ok_or_else(|| mlua::Error::runtime(SPAWN_QUEUE_NOT_INIT))?;
    queue.tx.send(task).ok();
    Ok(())
}

pub(crate) fn event_depth(lua: &Lua) -> u8 {
    lua.app_data_ref::<TaskHandle>()
        .map_or(0, |handle| lock_cell(&handle).event_depth)
}

/// The context a permission_scopes callback receives: the session and its
/// option values, since the callback runs before the tool has a ctx.
#[derive(Default, Serialize)]
pub(super) struct PermissionScopesContext {
    session_id: Option<String>,
    options: Option<BTreeMap<String, String>>,
}

into_lua_serde!(PermissionScopesContext);

impl PermissionScopesContext {
    pub(super) fn new(session: Option<&SessionRef>) -> Self {
        let Some(session) = session else {
            return Self::default();
        };
        let options =
            makima_agent::session::coordinator::SessionCoordinatorHandle::resolve(session.id())
                .map(|coordinator| {
                    coordinator
                        .read()
                        .options()
                        .options
                        .iter()
                        .map(|state| {
                            (
                                state.definition.id.as_ref().to_owned(),
                                state.current_value.as_ref().to_owned(),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
        Self {
            session_id: Some(session.to_string()),
            options: Some(options),
        }
    }
}

/// Queues an event callback {work} as its own task, owned by {plugin} and
/// cancelled with {cancel}, with a trusted ctx for {target} when there is one.
/// {caller} is the agent of the event, which can be gone.
pub(crate) fn enqueue_callback(
    lua: &Lua,
    work: Function,
    plugin: Arc<str>,
    event: &str,
    cancel: CancelToken,
    target: Option<TrustedTarget>,
    caller: Option<AgentRef>,
) -> mlua::Result<()> {
    let depth = event_depth(lua) + 1;
    let incarnation = target.as_ref().map(|target| {
        target
            .target
            .incarnation()
            .map_err(|error| error.to_string())
    });
    let owner = crate::orchestration::plugin_authority(lua, plugin.clone());
    let task = PendingAsyncTask {
        work_fn: lua.create_registry_value(work)?,
        cancel,
        deadline: None,
        live_ctx: None,
        owner: None,
        plugin_grant: Some((plugin.clone(), owner)),
        managed_turn: None,
        ancestors: Arc::default(),
        delegated_tool: delegated_tool(lua),
        command_depth: 0,
        command_invocation: None,
        pinned_target: target,
        caller,
        call: TaskCall::Event {
            plugin,
            event: Arc::from(event),
            depth,
            incarnation,
            client: acting_client(lua),
        },
    };
    lua.app_data_ref::<SpawnQueue>()
        .ok_or_else(|| mlua::Error::runtime(SPAWN_QUEUE_NOT_INIT))?
        .tx
        .send(task)
        .ok();
    Ok(())
}

/// Queues a toast's `on_close` {work_fn} with {reason} as its own task. It
/// runs only if the copy of {plugin} that registered it, by load
/// {generation}, is still live then.
pub(crate) fn enqueue_close_callback(
    lua: &Lua,
    work_fn: RegistryKey,
    plugin: Arc<str>,
    generation: u64,
    reason: &'static str,
) {
    let task = PendingAsyncTask {
        work_fn,
        cancel: CancelToken::none(),
        deadline: Some(Instant::now() + ASYNC_RUN_DEFAULT_DEADLINE),
        live_ctx: None,
        owner: None,
        plugin_grant: None,
        managed_turn: None,
        ancestors: Arc::default(),
        delegated_tool: None,
        command_depth: 0,
        command_invocation: None,
        pinned_target: None,
        caller: None,
        call: TaskCall::Close {
            plugin,
            generation,
            reason,
        },
    };
    let rejected = match lua.app_data_ref::<SpawnQueue>() {
        Some(queue) => queue.tx.send(task).err().map(|error| error.into_inner()),
        None => Some(task),
    };
    if let Some(task) = rejected {
        release_keys(lua, [task.work_fn]);
    }
}
