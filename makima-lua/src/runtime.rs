use makima_domain::LockExt;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::panic::catch_unwind;
use std::path::PathBuf;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use event_listener::Event;

use futures::future::BoxFuture;
use include_dir::Dir;
use makima_agent::agent::compaction::{CompactionCall, CompactionError, CompactionReplacement};
use makima_agent::cancel::{CancelMap, CancelToken, CancelTrigger, PublicationRegistration};
use makima_agent::manager::AgentIncarnation;
use makima_agent::permissions::PluginRuleStore;
use makima_agent::prompt::{PromptId, PromptSource, ResolvedSlots, Slot};
use makima_agent::shell::ResolvedShell;
use makima_agent::tools::hook::{Authority, HOOK_FAILED_REJECTION, PreToolVerdict, Verdict};
use makima_agent::tools::offload::OutputLimits;
use makima_agent::tools::{
    Deadline, HeaderResult, PermissionScopes, RegistryError, Tool, ToolLive, ToolRegistry,
    ToolSource,
};
use makima_agent::{
    AgentId, AgentManagerHandle, AgentReactivator, AgentRef, CurrentManagedTurn, MovedBy,
    SharedBuf, SnapshotLine, SnapshotSpan, SpanStyle, WakeError,
};
use makima_providers::{ProviderRegistry, Timeouts};
use makima_storage::checkpoint::CheckpointPublication;
use mlua::{Function, Lua, MultiValue, RegistryKey, Value as LuaValue, ffi};

use crate::agent_errors::AgentApiError;
use crate::coalesced_latest::{CoalescedLatest, CoalescedWork};
use crate::splash::{SplashFrame, SplashPull};
use serde_json::Value;

use makima_commands::{ArgumentValue, CommandInvocation, CommandRegistry, Producer, Registration};
use makima_config::{RawConfig, Shell};
use makima_storage::id::{MakimaId, SessionRef};

use crate::api::autocmd::{self, AutocmdStore};
use crate::api::completion::{self, CompletionCtx, ItemSpec};
use crate::api::create_makima_global;
use crate::api::r#fn::{JobOwner, JobStore, deliver_job_event};
use crate::api::fs::FsBackend;
use crate::api::keymap::KeymapReader;
use crate::api::keymap::{KeymapStore, KeymapWriter};
use crate::api::options::{PluginOptionSpecs, PluginOpts, collect_plugin_options};
use crate::api::provider::ProviderStore;
use crate::api::registry::{PluginRegistrations, release_keys};
use crate::api::session_option::{
    SessionOptionStore, SessionOptionValidation, SessionOptionValidators,
    activate_pending as activate_session_options, commit_catalog as commit_session_option_catalog,
    restore as restore_session_options, unload as unload_session_options, validate_option_value,
};
use crate::api::slot::{LayeredTools, SlotStore, run_host_chain};
use crate::api::store::Store;
use crate::api::timer::{self, TimerStore};
use crate::api::tool::{
    LocalCallbacks, LuaTool, MutablePathSpec, PermissionScopeSpec, ToolCallReply, resolve_rules,
};
use crate::api::ui::buf::{BufHandle, BufferStore};
use crate::api::ui::{ClickRegions, HintStore, StatusContentStore};
use crate::api::util::command::{
    CommandEntry, CommandGenerationMap, CommandHandlerMap, HintWriter, PendingCommandMap,
    RetiredCommandHandlerMap, StatusContentWriter, UiAction,
};
use crate::api::util::convert::{json_to_lua, lua_to_json_strict, lua_to_json_within};
use crate::api::util::ctx::LuaCtx;
use crate::api::util::picker::{PickerCallbacks, PickerEvent};
use crate::api::util::setup::ConfigStore;
use crate::ctx::Ctx;
use crate::error::PluginError;
use crate::loader::GLOBAL_INIT_OWNER;
use crate::orchestration::TrustedTarget;
use crate::plugin_permissions::{PluginPermissions, load_plugin_permissions};
use crate::provider::ProviderJob;

mod commands;
mod gate;
mod modules;
mod restore;
mod watchdog;

pub use self::commands::{CommandArgumentContext, CommandArgumentLifecycle};
pub(crate) use self::commands::{
    CommandArgumentLifecycleRequest, CommandArgumentRequest, LuaCommandBehavior,
    lifecycle_superseded, publish_registered_commands,
};
use self::commands::{
    CommandPublisher, command_registrations, replace_command_producer, resolve_command_handler,
};
#[cfg(test)]
pub(crate) use self::gate::covered_for_test;
use self::gate::{
    ActiveMutationTask, GateGuard, InflightGate, MUTATION_TASK, covered, retain_nested_slot,
};
pub(crate) use self::gate::{
    MutationGuard, drain_mutations, under_inflight_slot, validate_fs_mutation,
};
use self::modules::{BundledModules, CodegenQueue, ModuleLoader, install_compiler, queue_codegen};
pub use self::restore::RestoreItem;
pub(crate) use self::restore::{ClickFallback, RestoreReply, send_render_event};
use self::restore::{RestoreTracker, spawn_restore};
use self::watchdog::Watchdog;

const MUTABLE_PATH_UNAVAILABLE: &str = "mutable_path callback is unavailable";
const MUTABLE_PATH_INVALID_RESULT: &str = "mutable_path callback must return a string or nil";
const INTERRUPT_SHUTDOWN_MSG: &str = "plugin interrupted: host shutting down";
const INTERRUPT_CANCELLED_MSG: &str = "plugin interrupted: task cancelled";
const LUA_COMMAND_ATTACHMENTS: &str = "Lua commands cannot include non-text content";
const RUNTIME_ERROR_PREFIX: &str = "runtime error: ";
const LUA_TRACEBACK_MARKER: &str = "\nstack traceback:";
const LUA_HOST_STOPPED: &str = "Lua host stopped";
pub const COMMAND_HANDLER_UNAVAILABLE: &str = "command handler is unavailable";
const INTERRUPT_DEADLINE_MSG: &str = "plugin interrupted: deadline exceeded";
static NEXT_COMMAND_GENERATION: AtomicU64 = AtomicU64::new(1);
const DISPATCH_POLL_INTERVAL: Duration = Duration::from_millis(50);
const NIL_WITHOUT_FINISH_MSG: &str =
    "handler returned nil without calling ctx:finish() or starting jobs";
pub(crate) const CANCELLED_MSG: &str = "cancelled";
/// The ctx method a cancelled compaction ctx makes raise `{ kind = "cancelled" }`.
const CTX_AGENT_METHOD: &str = "agent";
const TOOL_LIFECYCLE_BUDGET: Duration = Duration::from_secs(2);
const HANDLER_TIMEOUT_MSG: &str = "timeout";
pub const MAX_INFLIGHT_TOOLS: usize = 64;
/// Finished tools kept clickable without a restore round-trip. Purely a
/// cache: a click that misses it falls back to the restore item carried
/// by the request, so eviction only costs latency, never correctness.
/// The UI reuses this cap for how many finished bufs it keeps watching.
pub const WARM_TOOL_CAP: usize = 32;
const GC_STEP_INTERVAL: usize = 4;
/// Only sets how fast the one-shot interrupt is re-armed after it fires, so
/// the kill still lands within a poll of [`KILL_GRACE`]. The thread ticks even
/// when no Lua runs, so prefer the slowest interval the grace can hide.
const WATCHDOG_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// A frame may exceed the UI's pull wait under load, but should not occupy the
/// Lua dispatcher for more than a couple of frame intervals.
const SPLASH_RENDER_DEADLINE: Duration = Duration::from_millis(100);
const SPLASH_RENDER_KILL_GRACE: Duration = Duration::from_millis(100);
/// Native codegen budget spent inside each splash frame pull. The idle-only
/// drain in the dispatcher loop starves under a continuous frame stream (the
/// home screen never leaves the channels empty), so the queue would never
/// reach the splash chunks. Spending a few ms per frame during the entry fade
/// pays the queue down in a handful of frames; afterwards renders run
/// compiled (~5x faster per benches/luau_perf.rs) at zero cost.
const SPLASH_CODEGEN_BUDGET: Duration = Duration::from_millis(2);
const SPLASH_CODEGEN_MAX_STEPS: usize = 8;
const COMMAND_COMPLETION_DEADLINE: Duration = Duration::from_secs(2);

pub(crate) fn next_command_generation() -> u64 {
    NEXT_COMMAND_GENERATION.fetch_add(1, Ordering::Relaxed)
}
/// How long a doomed task may run without yielding before the watchdog
/// shoots it. Cleanup after a cancel or a timeout (batch marking its
/// children cancelled, rerendering its buf) is plain Lua running with the
/// interrupt already armed, so killing at the first safepoint strands the
/// UI mid-flight. Every yield hands back a fresh budget, so cleanup may
/// take as long as it needs, while a loop that never yields dies within
/// one grace.
pub const KILL_GRACE: Duration = Duration::from_millis(500);
/// Wall clock a cancelled handler gets before the host stops waiting for
/// it. The watchdog alone never ends a task that parks in an await: it
/// runs no Lua to interrupt and renews its grace at every yield. Long
/// enough for cleanup that waits on children, short enough that the next
/// prompt is not stuck behind abandoned work.
const CANCEL_ABANDON_AFTER: Duration = Duration::from_secs(5);
const OPT_LEVEL_JIT: u8 = 2;
const OPT_LEVEL_DEBUGGABLE: u8 = 1;
const DEBUG_INFO_FULL: u8 = 2;
pub(crate) const ASYNC_RUN_DEFAULT_DEADLINE: Duration = Duration::from_secs(60);
/// Upper bound for `makima.timer.set` seconds values: `f64::MAX` seconds
/// would panic in `Duration::from_secs_f64`.
pub(crate) const MAX_LUA_SECONDS: f64 = 1e9;
/// Async tasks spawned during restore may spawn further tasks; cap the rounds.
const RESTORE_SPAWN_ROUNDS: usize = 8;
/// Keeps a buggy plugin's restore task from freezing the lua loop.
const RESTORE_ASYNC_DEADLINE: Duration = Duration::from_secs(10);
static NEXT_TASK_ID: AtomicU64 = AtomicU64::new(1);
/// Hard cap on one whole restore item. The watchdog interrupt only lands
/// while Lua runs, so a restore parked on a never-resolving await would otherwise
/// hold its gate slot forever and deadlock `gate.drain()` in the dispatcher.
/// Generous on purpose: legit restores of heavy items take double-digit
/// seconds on a loaded debug build, and a wrongly killed restore loses the
/// tool's rendered output.
pub(crate) const RESTORE_ITEM_TIMEOUT: Duration = Duration::from_secs(60);
const SPAWN_QUEUE_NOT_INIT: &str = "spawn queue not initialized";
/// Without a cap, a runaway plugin OOM-kills the whole process.
/// With one, it hits a catchable Lua error instead.
const LUA_MEMORY_LIMIT: usize = 512 * 1024 * 1024;

pub type LoadResult = Result<(), PluginError>;
pub(crate) enum HintContent {
    Static(String),
    Callback(RegistryKey),
}

impl HintContent {
    pub(crate) fn into_key(self) -> Option<RegistryKey> {
        match self {
            Self::Callback(key) => Some(key),
            Self::Static(_) => None,
        }
    }
}

pub(crate) struct PromptHintRegistration {
    pub(crate) prompts: Option<Vec<PromptId>>,
    pub(crate) slot: Slot,
    pub(crate) name: Arc<str>,
    pub(crate) content: HintContent,
}

pub(crate) type PromptHintCallbacks = BTreeMap<Arc<str>, Vec<PromptHintRegistration>>;
pub(crate) type PendingPromptHintCallbacks = Arc<Mutex<PromptHintCallbacks>>;

/// One firing of a host-owned slot, as the call being filtered described it.
pub(crate) struct HookRun {
    pub slot: String,
    pub authority: Authority,
    /// The filtered call's own cancellation and window. The chain runs on the
    /// Lua thread, so without them nothing here knows when the caller stopped
    /// waiting, and a layer that parks outlives the call it filters.
    pub cancel: CancelToken,
    pub deadline: Instant,
    pub value: Value,
    pub call: Value,
}

/// One call an agent's `pre_tool_call` hook judges.
pub(crate) struct PreToolHookRun {
    pub agent_id: AgentId,
    pub deadline: Instant,
    /// `{ tool, tool_id, input, origin }`
    pub call: Value,
    pub ctx: Box<LuaCtx>,
}

#[derive(Clone)]
pub(crate) struct RequestTx(pub(crate) flume::Sender<Request>);

/// Names this host to the graphs it observes, so each graph feeds it once.
pub(crate) struct HostId(pub(crate) u64);

static NEXT_HOST_ID: AtomicU64 = AtomicU64::new(1);

/// Load/clear drain in-flight tools before mutating plugin environments.
#[derive(strum::IntoStaticStr)]
pub(crate) enum Request {
    /// Plugins are loaded, so native codegen may start using idle time. Sent
    /// last so it never interleaves with the loads themselves.
    WarmJit,
    /// Install a `SessionSnapshotSlot` on the Lua thread. Headless drivers send
    /// one so `makima.session.read` works without a UI to ask.
    InstallSessionSnapshot {
        provider: crate::api::session::SessionSnapshotFn,
    },
    InstallOrchestrationServices(crate::orchestration::OrchestrationServicesSlot),
    NotifyStateRestored(makima_agent::AgentRef),
    ReactivateAgent {
        manager: AgentManagerHandle,
        agent_id: AgentId,
        reply: flume::Sender<Result<(), WakeError>>,
    },
    StateChanged {
        target: makima_agent::AgentRef,
        event: makima_agent::state::StateChangeEvent,
    },
    /// `--no-project`: plugins leave the project's `.makima` directory alone.
    IgnoreProject,
    /// Print saves nothing, saved preferences included.
    SaveNoPreferences,
    SetClockFormat(makima_config::ClockFormat),
    SetShell(ResolvedShell),
    LoadSource {
        name: Arc<str>,
        source: String,
        plugin_dir: Option<PathBuf>,
        permissions: PluginPermissions,
        opts: PluginOpts,
        reply: flume::Sender<LoadResult>,
    },
    ToolLifecycle {
        plugin: Arc<str>,
        tool: Arc<str>,
        generation: u64,
        root: makima_agent::AgentRef,
        trigger: makima_agent::actor::ToolLifecycleTrigger,
        reply: flume::Sender<Result<(), String>>,
    },
    CallTool {
        plugin: Arc<str>,
        tool: Arc<str>,
        generation: u64,
        input: Value,
        ctx: Box<LuaCtx>,
        reply: flume::Sender<ToolCallReply>,
        live: Option<LiveCtx>,
        /// Runs on the caller's slot instead of taking one of its own.
        /// See [`under_inflight_slot`].
        nested: bool,
    },
    ComputeHeader {
        plugin: Arc<str>,
        tool: Arc<str>,
        input: Value,
        reply: flume::Sender<HeaderResult>,
    },
    ComputePermissionScopes {
        plugin: Arc<str>,
        tool: Arc<str>,
        input: Value,
        session_id: Option<SessionRef>,
        reply: flume::Sender<Option<PermissionScopes>>,
    },
    /// A host-owned slot chain (`tool.<name>.input`, `tool.<name>.output`).
    /// Only sent when the slot has layers, so the idle case never reaches the
    /// request loop at all.
    RunHook {
        run: HookRun,
        reply: flume::Sender<Verdict>,
    },
    /// An agent's own `pre_tool_call` hook. Only sent for agents that set one.
    RunPreToolCallHook {
        run: PreToolHookRun,
        reply: flume::Sender<PreToolVerdict>,
    },
    RunCompaction {
        call: CompactionCall,
        reply: flume::Sender<Result<CompactionReplacement, CompactionError>>,
    },
    /// Whether a compaction strategy {name} resolves for {agent}.
    ResolveCompaction {
        agent: AgentId,
        name: String,
        reply: flume::Sender<bool>,
    },
    MutablePath {
        plugin: Arc<str>,
        tool: Arc<str>,
        generation: u64,
        input: Value,
        cwd: PathBuf,
        session: Option<MakimaId>,
        cancel: CancelToken,
        deadline: Instant,
        reply: flume::Sender<Result<Option<String>, String>>,
    },
    ClearPlugin {
        plugin: Arc<str>,
        reply: flume::Sender<Result<(), PluginError>>,
    },
    DropCommandKeys {
        plugin: Arc<str>,
    },
    RunInitLua {
        source: String,
        source_name: String,
        owner: Arc<str>,
        plugin_dir: Option<PathBuf>,
        reply: flume::Sender<Result<Option<RawConfig>, PluginError>>,
    },
    ExecuteCommand {
        plugin: Arc<str>,
        command: Arc<str>,
        generation: u64,
        invocation: CommandInvocation,
        completion: flume::Sender<Result<(), String>>,
    },
    #[cfg(feature = "test-support")]
    TestPause {
        ready: flume::Sender<()>,
        release: flume::Receiver<()>,
    },
    #[cfg(feature = "test-support")]
    TestBarrier {
        reply: flume::Sender<()>,
    },
    #[cfg(feature = "test-support")]
    TestDrainTasks {
        reply: flume::Sender<()>,
    },
    #[cfg(feature = "test-support")]
    TestCollectGarbage {
        reply: flume::Sender<mlua::Result<()>>,
    },
    CollectPromptSlots {
        reply: flume::Sender<ResolvedSlots>,
    },
    CollectPluginOptions {
        reply: flume::Sender<PluginOptionSpecs>,
    },
    BuildProviderRegistry {
        timeouts: Timeouts,
        reply: flume::Sender<Arc<ProviderRegistry>>,
    },
    /// One call into a Lua provider, ended by `cancel`.
    Provider {
        job: ProviderJob,
        cancel: CancelToken,
    },
    Shutdown,
    RestoreToolAsync {
        item: RestoreItem,
        event_tx: makima_agent::EventSender,
    },
    /// Runs {on_idle} once every restore item queued before it has finished.
    RestoreComplete {
        on_idle: Box<dyn FnOnce() + Send>,
    },
    FireAutocmd {
        event: String,
        data: Value,
        agent: Option<makima_agent::AgentRef>,
    },
    ObserveAgents(makima_agent::AgentManagerHandle),
    SplashFrame(CoalescedWork<SplashFrameRequest>),
    SetVersion {
        current: String,
        latest: Option<String>,
    },
    ProviderUsageChanged {
        snapshot: crate::ProviderUsageSnapshot,
        invalidation: Option<crate::ProviderUsageInvalidation>,
    },
    ClickTool {
        tool_use_id: String,
        row: usize,
        fallback: Option<Box<ClickFallback>>,
    },
    ClickRegion {
        id: u32,
    },
    RunKeybindCallback {
        id: u64,
        target: Option<Box<crate::orchestration::TrustedTarget>>,
    },
    /// Host list-picker dialog event, reported by id because the mlua
    /// callbacks stay in Lua app-data and never cross the UI channel.
    PickerEvent {
        id: u64,
        ev: PickerEvent,
    },
    Describe {
        plugin: Arc<str>,
        tool: Arc<str>,
        dctx: Value,
        reply: flume::Sender<Option<String>>,
    },
    StartTool {
        plugin: Arc<str>,
        tool: Arc<str>,
        input: Value,
        live: LiveCtx,
        ctx: Box<LuaCtx>,
        reply: flume::Sender<()>,
        /// See [`Request::CallTool::nested`].
        nested: bool,
    },
    CollectCompletionItems {
        ctx: CompletionCtx,
        reply: flume::Sender<Vec<ItemSpec>>,
    },
    CollectCommandArgumentItems(CoalescedWork<CommandArgumentRequest>),
    CommandArgumentLifecycle(CoalescedWork<CommandArgumentLifecycleRequest>),
    ExpandReferences {
        text: String,
        reply: flume::Sender<Result<String, String>>,
    },
    SetSessionOption {
        coordinator: makima_agent::session_coordinator::SessionCoordinatorHandle,
        id: Arc<str>,
        value: Arc<str>,
        publication: CheckpointPublication,
        cancel: CancelToken,
        reply: flume::Sender<
            Result<
                makima_agent::session_options::SessionOptionsSnapshot,
                crate::SessionOptionMutationError,
            >,
        >,
    },
}

/// The queue a request waits in. The Lua thread serves the priority lane
/// first, so what the user is waiting on skips queued bulk work.
pub(crate) enum Lane {
    Normal,
    Priority,
}

impl Request {
    pub(crate) fn lane(&self) -> Lane {
        match self {
            Self::SetVersion { .. }
            | Self::SetClockFormat(_)
            | Self::ProviderUsageChanged { .. }
            | Self::RunKeybindCallback { .. }
            | Self::PickerEvent { .. } => Lane::Priority,
            _ => Lane::Normal,
        }
    }
}

pub(crate) struct SplashFrameRequest {
    pub(crate) width: u16,
    pub(crate) height: u16,
    pub(crate) elapsed_secs: f32,
    pub(crate) fade: f32,
    pub(crate) reply: flume::Sender<Option<SplashFrame>>,
}

#[derive(Clone)]
pub struct LiveCtx {
    pub event_tx: makima_agent::EventSender,
    pub tool_use_id: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum KillReason {
    Cancelled,
    Deadline,
}

/// Shares invocation state between Lua execution and captured publication claims.
pub(crate) struct TaskCell {
    pub(crate) id: u64,
    pub(crate) cancel: CancelToken,
    worker_cancel: Option<CancelToken>,
    pub(crate) managed_turn: Option<CurrentManagedTurn>,
    pub(crate) plugin_origin: Option<(Arc<str>, u64)>,
    pub(crate) plugin_owner: Option<Arc<crate::orchestration::PluginAuthority>>,
    pub(crate) scope_alive: bool,
    mutation_owner: Option<TaskHandle>,
    mutations_open: bool,
    pending_mutations: usize,
    mutations_changed: Event,
    publication_cancel: CancelToken,
    publication_trigger: Option<CancelTrigger>,
    pub(crate) delegated_tool: Option<DelegatedTool>,
    /// Ids of the tasks whose `makima.async.run` spawned this one, outermost first.
    ancestors: Arc<[u64]>,
    /// How many event callbacks fired one another to start this task.
    pub(crate) event_depth: u8,
    defer_close: Vec<ScopeCleanup>,
    /// End of the current kill grace, armed by the first watchdog poke that
    /// sees a doomed task and cleared at every yield.
    kill_at: Cell<Option<Instant>>,
    kill_grace: Duration,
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
    pub(crate) live: Option<LiveCtx>,
    /// The buf that owns click routing for this task: the last one passed
    /// to `ctx:live_buf` or returned as a reply/restore `body`. Fallback is
    /// the first buf the task created (`bufs.live_buf()`).
    pub(crate) root_buf: Option<Arc<SharedBuf>>,
    /// Forwards live bufs and annotations to a parent
    /// `makima.agent.call_tool(on_live_buf/on_annotation)`.
    pub(crate) live_sink: Option<flume::Sender<ToolLive>>,
    /// When `Some`, `makima.async.run` tasks queue here instead of the global
    /// `SpawnQueue` so restore can run them inline before snapshotting.
    pub(crate) inline_spawn: Option<Vec<PendingAsyncTask>>,
    /// Cleared for delivery scopes: a job may not bind to a scope that dies
    /// with one event-delivery batch.
    owns_jobs: bool,
    /// `makima.async.on_cancel` callbacks, fired once by [`ScopedFuture::poll`]
    /// and dropped, so a handler parked in an await still gets to paint the
    /// cancelled state before the host stops waiting for it.
    cancel_hooks: Vec<RegistryKey>,
    /// Set by [`TaskScope::new`]; `enqueue_async_task` upgrades it so queued
    /// tasks share ownership of `bufs`. See [`BufsClaim`].
    bufs_claim: Weak<BufsClaim>,
    /// Slash-command hops that led to this task, so `makima.api.run_command`
    /// can refuse to extend a chain that never ends. Inherited by
    /// `makima.async.run` tasks, or a cycle could hop through one and reset it.
    pub(crate) command_depth: u8,
    pub(crate) command_invocation: Option<CommandTaskInvocation>,
    /// The agent a keymap or event callback was pinned to, so nested
    /// `run_command` calls address it rather than current focus.
    pub(crate) pinned_target: Option<TrustedTarget>,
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

    /// Whether the task may still act: its scope is open, it is not
    /// cancelled and its deadline has not passed.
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

    fn effective_deadline(&self) -> Option<Instant> {
        self.deadline.borrow().instant()
    }

    /// Hands the call to the mailbox instead of timing it out. The mailbox
    /// owns the trigger from here, so `task_stop` can still end it.
    fn expire_to_background(&self) -> bool {
        if !self.expire_background || self.effective_deadline().is_none() {
            return false;
        }
        let Some(call) = &self.call else {
            return false;
        };
        let Some(session) = call.session() else {
            return false;
        };
        let moved = makima_agent::SessionMailbox::open(session)
            .ok()
            .is_some_and(|mailbox| mailbox.move_call(call.id(), MovedBy::Deadline).is_ok());
        if moved {
            self.deadline.take();
        }
        moved
    }

    pub(crate) fn new(
        cancel: CancelToken,
        deadline: Option<Instant>,
        live: Option<LiveCtx>,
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
            deadline: RefCell::new(Deadline::from(deadline)),
            deadline_secs: Cell::new(None),
            call: None,
            expire_background: false,
            deadline_changed: Event::new(),
            bufs: BufferStore::new(),
            live,
            root_buf: None,
            live_sink: None,
            inline_spawn: None,
            cancel_hooks: Vec::new(),
            bufs_claim: Weak::new(),
            owns_jobs: true,
            command_depth: 0,
            command_invocation: None,
            pinned_target: None,
        }
    }

    fn with_kill_grace(mut self, kill_grace: Duration) -> Self {
        self.kill_grace = kill_grace;
        self
    }

    pub(crate) fn into_handle(self) -> TaskHandle {
        Arc::new(Mutex::new(self))
    }

    /// Cancel outranks the deadline: once nobody waits for the reply,
    /// reporting a timeout would only mislead.
    fn doomed(&self, now: Instant) -> Option<KillReason> {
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
    /// once it has burned a whole grace inside one execution slice.
    fn kill_due(&self, now: Instant) -> Option<KillReason> {
        let Some(reason) = self.doomed(now) else {
            self.renew_kill_grace();
            return None;
        };
        match self.kill_at.get() {
            Some(kill_at) if now <= kill_at => None,
            // No stamp yet, or the grace just ran out. Either way a slice
            // starts now: a raise is usually caught (a `pcall`, or a
            // `gather` child dying inside its parent's slice) and what
            // runs next is the cleanup the grace exists for.
            stamp => {
                self.kill_at.set(Some(now + self.kill_grace));
                stamp.is_some().then_some(reason)
            }
        }
    }

    /// The task yielded, so its grace starts over: a task parked in an await
    /// would otherwise burn the whole budget before it gets to clean up.
    fn renew_kill_grace(&self) {
        self.kill_at.set(None);
    }

    /// Hooks of a task that ended without a cancel never fire, so this is
    /// the only thing that unpins their closures and captures.
    fn clear_cancel_hooks(&mut self, lua: &Lua) {
        for key in self.cancel_hooks.drain(..) {
            lua.remove_registry_value(key).ok();
        }
    }
}

#[derive(Clone)]
pub(crate) struct CommandTaskInvocation {
    pub(crate) invocation: CommandInvocation,
}

pub(crate) type TaskHandle = Arc<Mutex<TaskCell>>;

type LiveTasks = Rc<RefCell<HashMap<String, TaskHandle>>>;
type WarmTools = Rc<RefCell<VecDeque<WarmTool>>>;

/// A finished tool that still answers clicks. `handle` is a fresh cell
/// holding only the root buf; `_claim` keeps the buf handler slots alive
/// (they normally clear at scope drop) until this entry is evicted.
struct WarmTool {
    id: String,
    handle: TaskHandle,
    _claim: Arc<BufsClaim>,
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

fn fire_cancel_hooks(lua: &Lua, handle: &TaskHandle, reason: KillReason) {
    // Hooks word their partial-output marker from this string.
    let reason = match reason {
        KillReason::Cancelled => CANCELLED_MSG,
        KillReason::Deadline => HANDLER_TIMEOUT_MSG,
    };
    let hooks = std::mem::take(&mut lock_cell(handle).cancel_hooks);
    for key in hooks {
        if let Err(e) = lua
            .registry_value::<Function>(&key)
            .and_then(|f| f.call::<()>(reason))
        {
            tracing::warn!(error = %strip_traceback(&e), "cancel hook failed");
        }
        lua.remove_registry_value(key).ok();
    }
}

/// The buf whose click handler owns this task's clicks: the explicit root
/// (live_buf / reply body / restore body), else the first created buf.
fn resolve_root_buf(handle: &TaskHandle) -> Option<Arc<SharedBuf>> {
    let cell = lock_cell(handle);
    cell.root_buf
        .clone()
        .or_else(|| cell.bufs.live_buf().cloned())
}

/// Scopes a `TaskCell` into `Lua::app_data` for one task, restoring
/// the previous on drop. Async work must use `scope_future` because
/// concurrent tasks on the same executor overwrite app_data between yields.
pub(crate) struct TaskScope {
    lua: Lua,
    handle: TaskHandle,
    prev: Option<TaskHandle>,
    /// Dropped after `Drop::drop` runs, so jobs die before bufs can clear.
    /// Warm entries clone it to keep buf handlers alive past completion.
    bufs_claim: Arc<BufsClaim>,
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
    /// (stale handle looks cancelled). Prefer [`run_detached`] over raw
    /// scopes.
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

    #[cfg(test)]
    pub(crate) fn scope_cleanups(&self) -> usize {
        lock_cell(&self.handle).defer_close.len()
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

/// Runs an async system callback under a [detached] scope so callers
/// can't forget to set one up.
///
/// Job callbacks (`on_stdout` etc.) are pumped whenever {fut} is
/// suspended, so a handler parked in e.g. `win:recv()` still streams
/// job output, like Neovim firing callbacks from its idle event loop.
///
/// [detached]: TaskScope::detached
pub(crate) async fn run_detached<F: Future>(lua: &Lua, fut: F) -> F::Output {
    run_scoped(lua, TaskScope::detached(lua), fut).await
}

fn dispatch_host_autocmd(lua: &Lua, event: &str, data: &Value, agent: Option<&AgentRef>) {
    let _scope = TaskScope::detached(lua);
    let data = json_to_lua(lua, data).unwrap_or(LuaValue::Nil);
    autocmd::dispatch(lua, event, None, data, agent);
}

async fn run_callback<F: Future>(lua: &Lua, fut: F) -> F::Output {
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
/// Four properties one call away, so a request handler cannot pick up three and
/// quietly miss the fourth. `Err` says why the wait ended, never how the code
/// fared.
async fn run_awaited<F: Future>(
    lua: &Lua,
    gate: &Rc<InflightGate>,
    cancel: CancelToken,
    deadline: Instant,
    fut: F,
) -> Result<F::Output, &'static str> {
    let scope = TaskScope::new(lua, TaskCell::new(cancel, Some(deadline), None));
    let handle = Arc::clone(scope.handle());
    covered(
        Some(GateGuard::new(gate)),
        until_abandoned(run_scoped(lua, scope, fut), &handle),
    )
    .await
}

/// [`run_detached`] for a slash-command handler, seeding the hop count that
/// `makima.api.run_command` checks before extending the chain.
pub(crate) async fn run_command_scoped<F: Future>(
    lua: &Lua,
    invocation: CommandInvocation,
    target: Option<TrustedTarget>,
    fut: F,
) -> F::Output {
    let scope = TaskScope::detached(lua);
    {
        let mut cell = lock_cell(scope.handle());
        cell.command_depth = invocation.depth as u8;
        cell.command_invocation = Some(CommandTaskInvocation { invocation });
        cell.pinned_target = target;
    }
    run_scoped(lua, scope, fut).await
}

fn set_lua_command_options(
    lua: &Lua,
    opts: &mlua::Table,
    invocation: &CommandInvocation,
) -> mlua::Result<()> {
    opts.set("args", invocation.arguments.as_ref())?;
    let Some(parsed) = invocation.parsed_arguments.as_ref() else {
        return Ok(());
    };
    let fargs = parsed
        .tokens()
        .iter()
        .map(|token| token.value.as_ref())
        .collect::<Vec<_>>();
    opts.set("fargs", lua.create_sequence_from(fargs)?)?;
    let values = lua.create_table()?;
    for argument in parsed.arguments() {
        let to_lua = |value: &ArgumentValue| -> mlua::Result<mlua::Value> {
            Ok(match value {
                ArgumentValue::String(value) | ArgumentValue::Enum(value) => {
                    mlua::Value::String(lua.create_string(value.as_ref())?)
                }
                ArgumentValue::Integer(value) => mlua::Value::Integer(*value),
                ArgumentValue::File(value) | ArgumentValue::Directory(value) => {
                    mlua::Value::String(lua.create_string(value.to_string_lossy().as_ref())?)
                }
            })
        };
        let value = if argument.variadic {
            let items = lua.create_table()?;
            for (index, value) in argument.values.iter().enumerate() {
                items.set(index + 1, to_lua(value)?)?;
            }
            mlua::Value::Table(items)
        } else {
            argument
                .values
                .first()
                .map(to_lua)
                .transpose()?
                .unwrap_or(mlua::Value::Nil)
        };
        values.set(argument.name.as_ref(), value)?;
    }
    opts.set("values", values)?;
    Ok(())
}

async fn run_command_completion_scoped<F: Future>(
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
        let (task_id, cleanup) = {
            let mut cell = lock_cell(&self.handle);
            cell.scope_alive = false;
            cell.publication_trigger.take();
            cell.clear_cancel_hooks(&self.lua);
            (cell.id, std::mem::take(&mut cell.defer_close))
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
        // Waker registration on the task's token, dropped once the hooks have
        // fired. Without it nothing would poll us while the handler sits parked
        // in an await, and the hooks would wait on a child event that may
        // never come. Already `Box::pin`ned, so no structural pinning needed.
        cancel_wait: Option<Pin<Box<dyn Future<Output = ()>>>>,
        #[pin]
        inner: F,
    }
}

impl<F> ScopedFuture<F> {
    fn new(lua: Lua, handle: TaskHandle, inner: F) -> Self {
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
        // A poll means the task yielded, the cooperation the grace rewards.
        lock_cell(this.handle).renew_kill_grace();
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

pub fn current_managed_turn(lua: &Lua) -> Option<CurrentManagedTurn> {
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
struct ScopeCleanup {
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

/// Whether the running code is a tool handler acting for a delegated turn.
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

/// A working wake lands in microseconds, so this is only about failing in
/// seconds instead of parking until nextest gives up on the suite.
#[cfg(test)]
/// Only guards against hangs; generous so a loaded runner cannot trip it.
const TEST_WAKE_TIMEOUT: Duration = Duration::from_secs(30);
#[cfg(test)]
const TEST_WAKE_TIMEOUT_MSG: &str = "timed out waiting for a cancelled task to wake";

#[cfg(test)]
pub(crate) fn block_on_or_fail<T>(fut: impl Future<Output = T>) -> T {
    smol::block_on(futures_lite::future::or(fut, async {
        smol::Timer::after(TEST_WAKE_TIMEOUT).await;
        panic!("{TEST_WAKE_TIMEOUT_MSG}");
    }))
}

#[cfg(test)]
pub(crate) fn with_live_ctx<R>(lua: &Lua, f: impl FnOnce(&LiveCtx) -> R) -> Option<R> {
    let handle = lua.app_data_ref::<TaskHandle>()?;
    lock_cell(&handle).live.as_ref().map(f)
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

/// How many event callbacks fired one another to start the running task.
pub(crate) fn event_depth(lua: &Lua) -> u8 {
    lua.app_data_ref::<TaskHandle>()
        .map_or(0, |handle| lock_cell(&handle).event_depth)
}

/// Names the session and its option values in a permission_scopes context;
/// the callback runs before the tool has a ctx to read them from.
fn permission_scopes_session(
    lua: &Lua,
    context: &mlua::Table,
    session: &SessionRef,
) -> mlua::Result<()> {
    context.set("session_id", session.to_string())?;
    let options = lua.create_table()?;
    if let Ok(coordinator) =
        makima_agent::session_coordinator::SessionCoordinatorHandle::resolve(session.id())
    {
        for state in coordinator.read().options().options.iter() {
            options.set(state.definition.id.as_ref(), state.current_value.as_ref())?;
        }
    }
    context.set("options", options)
}

/// Queues an event callback {work} as its own task, owned by {plugin} and
/// cancelled with {cancel}, with a trusted ctx for {target} when there is one.
pub(crate) fn enqueue_callback(
    lua: &Lua,
    work: Function,
    plugin: Arc<str>,
    event: &str,
    cancel: CancelToken,
    target: Option<TrustedTarget>,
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
        call: TaskCall::Event {
            plugin,
            event: Arc::from(event),
            depth,
            incarnation,
        },
    };
    lua.app_data_ref::<SpawnQueue>()
        .ok_or_else(|| mlua::Error::runtime(SPAWN_QUEUE_NOT_INIT))?
        .tx
        .send(task)
        .ok();
    Ok(())
}

pub(crate) struct PendingAsyncTask {
    pub work_fn: RegistryKey,
    pub cancel: CancelToken,
    pub deadline: Option<Instant>,
    pub live_ctx: Option<LiveCtx>,
    pub owner: Option<Arc<BufsClaim>>,
    pub plugin_grant: Option<(Arc<str>, Arc<crate::orchestration::PluginAuthority>)>,
    pub managed_turn: Option<CurrentManagedTurn>,
    pub ancestors: Arc<[u64]>,
    pub delegated_tool: Option<DelegatedTool>,
    pub command_depth: u8,
    pub command_invocation: Option<CommandTaskInvocation>,
    pub pinned_target: Option<TrustedTarget>,
    pub call: TaskCall,
}

/// What a queued task's function is called with.
pub(crate) enum TaskCall {
    Plain,
    /// Timer fires pass their id as the first argument.
    Timer(u64),
    /// Event callbacks get a trusted ctx for the pinned target, or nothing
    /// when the event has no agent.
    Event {
        plugin: Arc<str>,
        event: Arc<str>,
        depth: u8,
        incarnation: Option<Result<AgentIncarnation, String>>,
    },
}

/// Shared ownership of a task's `bufs`: the scope holds one clone, each
/// queued `makima.async.run` task holds one, so the `Arc` strong count is the
/// single source of truth for liveness. Dropping the last clone clears the
/// store, breaking Lua GC watcher/click cycles. Root buf is resolved lazily
/// because it may not exist at enqueue time.
pub(crate) struct BufsClaim(TaskHandle);

impl BufsClaim {
    fn root_buf(&self) -> Option<Arc<SharedBuf>> {
        resolve_root_buf(&self.0)
    }
}

impl Drop for BufsClaim {
    fn drop(&mut self) {
        lock_cell(&self.0).bufs.clear();
    }
}

/// Channel of `makima.async.run` tasks. The dispatcher recvs the `rx` side as
/// one arm of its biased select, so a send wakes the loop even while the
/// enqueuing coroutine stays parked.
pub(crate) struct SpawnQueue {
    tx: flume::Sender<PendingAsyncTask>,
    rx: flume::Receiver<PendingAsyncTask>,
}

impl SpawnQueue {
    fn new() -> Self {
        let (tx, rx) = flume::unbounded();
        Self { tx, rx }
    }
}

/// Fire-and-forget callback queued from Lua. Runs on the Lua thread's
/// executor after `delay`, outside any TaskScope: no cancel token, no
/// script deadline. Meant for UI intent that must outlive the caller
/// (a toast dismissing itself, a debounced repaint).
///
/// `cancel` is what the `Timer` handed back to Lua flips, and what
/// [`DeferQueue::cancel_plugin`] flips on unload.
pub(crate) struct DeferredCallback {
    pub func: RegistryKey,
    pub delay: Duration,
    pub plugin: Arc<str>,
    pub cancel: Arc<AtomicBool>,
}

pub(crate) struct DeferQueue {
    tx: flume::Sender<DeferredCallback>,
    pub(crate) rx: flume::Receiver<DeferredCallback>,
    /// Timers that have not fired yet, by owner. A sleeping timer holds no
    /// [`GateGuard`], so [`drain_barrier`] walks straight past it and a reload
    /// would leave the callback to wake up against a torn down env. Cancelling
    /// the doomed plugin's timers in [`LuaRuntime::clear_plugin`] closes that
    /// window: whatever is left is either cancelled or already gated.
    timers: Mutex<Vec<(Arc<str>, Arc<AtomicBool>)>>,
}

impl DeferQueue {
    pub(crate) fn new() -> Self {
        let (tx, rx) = flume::unbounded();
        Self {
            tx,
            rx,
            timers: Mutex::new(Vec::new()),
        }
    }

    fn locked(&self) -> std::sync::MutexGuard<'_, Vec<(Arc<str>, Arc<AtomicBool>)>> {
        self.timers.lock_unpoisoned()
    }

    /// Hands the callback to the dispatcher and remembers it as pending, so
    /// the two can never drift apart.
    pub(crate) fn push(&self, cb: DeferredCallback) -> Result<(), DeferredCallback> {
        let pending = (Arc::clone(&cb.plugin), Arc::clone(&cb.cancel));
        self.tx.try_send(cb).map_err(|e| e.into_inner())?;
        self.locked().push(pending);
        Ok(())
    }

    fn forget(&self, cancel: &Arc<AtomicBool>) {
        self.locked().retain(|(_, c)| !Arc::ptr_eq(c, cancel));
    }

    fn cancel_plugin(&self, plugin: &str) {
        self.locked().retain(|(owner, cancel)| {
            let doomed = &**owner == plugin;
            if doomed {
                cancel.store(true, Ordering::Release);
            }
            !doomed
        });
    }
}

fn spawn_deferred_callback(
    lua: &Lua,
    ex: &Rc<smol::LocalExecutor<'_>>,
    gate: &Rc<InflightGate>,
    cb: DeferredCallback,
) {
    let owner = crate::orchestration::plugin_authority(lua, cb.plugin.clone());
    let lua = lua.clone();
    let gate = Rc::clone(gate);
    ex.spawn(async move {
        smol::Timer::after(cb.delay).await;
        let _guard = gate.acquire().await;
        // Only now stop advertising the timer as pending: up to here a
        // `clear_plugin` can still flip the flag we read below, and from here
        // on the drain barrier waits for the guard instead.
        if let Some(queue) = lua.app_data_ref::<DeferQueue>() {
            queue.forget(&cb.cancel);
        }
        if cb.cancel.load(Ordering::Acquire) {
            let _ = lua.remove_registry_value(cb.func);
            return;
        }
        let run = async {
            bind_plugin_owner(&lua, cb.plugin.clone(), owner)?;
            let func: Function = lua.registry_value(&cb.func)?;
            func.call_async::<()>(()).await
        };
        if let Err(e) = run_detached(&lua, run).await {
            tracing::warn!(plugin = %cb.plugin, error = %strip_traceback(&e), "defer_fn callback failed");
        }
        let _ = lua.remove_registry_value(cb.func);
    })
    .detach();
}

/// Ends `fut` once nobody waits for its reply any more: at `deadline`, or
/// [`CANCEL_ABANDON_AFTER`] past a cancel, answering with why. The watchdog
/// cannot do this on its own, because a task parked in an await runs no Lua
/// to interrupt and renews its grace at every yield. `or`, not `race`: a
/// handler that finished in the same slice deserves to have its result
/// reported, even one whose deadline had already lapsed when it started.
async fn until_abandoned<T>(
    fut: impl Future<Output = T>,
    handle: &TaskHandle,
) -> Result<T, &'static str> {
    let cancel = lock_cell(handle).cancel.clone();
    let timed_out = async {
        loop {
            // Listen before reading: a `ctx:set_deadline` landing between the
            // two wakes us instead of leaving us armed on the stale deadline.
            let changed = lock_cell(handle).deadline_changed.listen();
            // Cloned out: the guard would outlive the await.
            let deadline = lock_cell(handle).deadline.borrow().clone();
            futures_lite::future::or(deadline.lapsed(), changed).await;
            let mut cell = lock_cell(handle);
            if cell.call.as_ref().is_some_and(|call| call.is_moved()) {
                cell.deadline.take();
                continue;
            }
            if cell
                .effective_deadline()
                .is_none_or(|deadline| deadline > Instant::now())
            {
                continue;
            }
            if cell.expire_to_background() {
                continue;
            }
            cell.invalidate_publications();
            break;
        }
        HANDLER_TIMEOUT_MSG
    };
    let cancelled = async {
        cancel.cancelled().await;
        smol::Timer::after(CANCEL_ABANDON_AFTER).await;
        CANCELLED_MSG
    };
    futures_lite::future::or(async { Ok(fut.await) }, async {
        Err(futures_lite::future::or(timed_out, cancelled).await)
    })
    .await
}

async fn run_work_fn(
    lua: &Lua,
    work_fn: &RegistryKey,
    handle: &TaskHandle,
    call: &TaskCall,
) -> Result<LuaValue, mlua::Error> {
    let func: Function = lua.registry_value(work_fn)?;
    let fut = match call {
        TaskCall::Plain => func.call_async::<LuaValue>(()),
        TaskCall::Timer(id) => func.call_async::<LuaValue>((*id,)),
        TaskCall::Event {
            plugin,
            incarnation,
            ..
        } => {
            let target = lock_cell(handle).pinned_target.clone();
            let ctx = target.map(|target| {
                LuaCtx::trusted_context_with_incarnation(
                    lua,
                    target,
                    plugin.clone(),
                    incarnation
                        .clone()
                        .unwrap_or_else(|| Err(AgentApiError::InvocationExpired.into())),
                )
            });
            func.call_async::<LuaValue>(ctx)
        }
    };
    until_abandoned(fut, handle)
        .await
        .unwrap_or_else(|msg| Err(mlua::Error::runtime(msg)))
}

/// Event callbacks count against {callbacks}, not the tool capacity in
/// {gate}, so callbacks parked on a child's turn never starve that child's
/// tools.
fn spawn_async_task(
    lua: &Lua,
    ex: &Rc<smol::LocalExecutor<'_>>,
    gate: &Rc<InflightGate>,
    callbacks: &Rc<InflightGate>,
    task: PendingAsyncTask,
) {
    if task.cancel.is_cancelled() {
        tracing::debug!(
            tool_id = task.live_ctx.as_ref().map(|l| l.tool_use_id.as_str()),
            "async.run: cancelled before spawn"
        );
        lua.remove_registry_value(task.work_fn).ok();
        return;
    }

    let lua = lua.clone();
    let g = Rc::clone(gate);
    let callback = matches!(task.call, TaskCall::Event { .. }).then(|| GateGuard::new(callbacks));

    ex.spawn(async move {
        let slot = match callback {
            Some(_) => None,
            None => Some(g.acquire().await),
        };
        let _callback = callback;

        let mut cell = TaskCell::new(task.cancel.clone(), task.deadline, task.live_ctx.clone());
        cell.managed_turn = task.managed_turn;
        cell.ancestors = task.ancestors;
        cell.delegated_tool = task.delegated_tool;
        cell.command_depth = task.command_depth;
        cell.command_invocation = task.command_invocation;
        cell.pinned_target = task.pinned_target;
        if let TaskCall::Event { depth, .. } = &task.call {
            cell.event_depth = *depth;
        }
        if let Some(owner) = &task.owner {
            let owner_handle = Arc::clone(&owner.0);
            let owner = lock_cell(&owner_handle);
            if owner.delegated_tool.is_some() {
                cell.mutation_owner = Some(Arc::clone(&owner_handle));
            }
            cell.set_plugin_origin(owner.plugin_origin.clone());
            cell.plugin_owner = owner.plugin_owner.clone();
        }
        if let Some((plugin, owner)) = task.plugin_grant {
            cell.set_plugin_origin(Some((plugin, owner.generation())));
            cell.plugin_owner = Some(owner);
        }
        let scope = TaskScope::new(&lua, cell);
        let handle = Arc::clone(scope.handle());
        let result = covered(slot, async {
            let result = scope
                .scope_future(run_work_fn(&lua, &task.work_fn, &handle, &task.call))
                .await;
            drain_mutations(&handle).await;
            result
        })
        .await;
        if let Err(e) = &result {
            match &task.call {
                TaskCall::Event { plugin, event, .. } if !task.cancel.is_cancelled() => {
                    tracing::warn!(error = %e, %plugin, %event, "autocmd callback failed");
                }
                _ => {
                    let tool_id = task.live_ctx.as_ref().map(|l| l.tool_use_id.as_str());
                    tracing::debug!(error = %e, tool_id, "async.run: task failed");
                }
            }
        }

        if let Some(ref live) = task.live_ctx
            && let Some(buf) = task.owner.as_ref().and_then(|c| c.root_buf())
        {
            // Always `read`, not `read_if_dirty`: the dirty flag is
            // consume-once and the UI polls each frame, so the flag
            // races. Re-emitting identical content is harmless.
            send_render_event(
                &live.event_tx,
                &live.tool_use_id,
                "async_snapshot",
                makima_agent::AgentEvent::ToolSnapshot {
                    id: live.tool_use_id.clone(),
                    snapshot: makima_agent::BufferSnapshot::from_arc(buf.read()),
                    theme_gen: None,
                },
            );
        }

        drop(scope);
        lua.remove_registry_value(task.work_fn).ok();
    })
    .detach();
}

/// Barrier for load/clear ops: drains queued `makima.async.run` tasks and
/// waits for every in-flight task, looping until both are quiescent. A bare
/// `gate.drain()` is not enough: a click handler that runs during the drain
/// can enqueue an async job into the spawn queue, which only the dispatcher
/// loop would spawn - after the barrier already passed.
async fn drain_barrier(
    lua: &Lua,
    ex: &Rc<smol::LocalExecutor<'_>>,
    gate: &Rc<InflightGate>,
    callbacks: &Rc<InflightGate>,
    spawn_rx: &flume::Receiver<PendingAsyncTask>,
) {
    loop {
        while let Ok(task) = spawn_rx.try_recv() {
            spawn_async_task(lua, ex, gate, callbacks, task);
        }
        tracing::debug!(tool_count = gate.count.get(), "Lua reload barrier started");
        gate.drain().await;
        tracing::debug!(tool_count = gate.count.get(), "Lua reload barrier drained");
        if spawn_rx.is_empty() {
            return;
        }
    }
}

struct ToolKeys {
    generation: u64,
    handler: RegistryKey,
    header: Option<RegistryKey>,
    restore: Option<RegistryKey>,
    start: Option<RegistryKey>,
    permission_scopes: Option<RegistryKey>,
    mutable_path: Option<RegistryKey>,
    describe: Option<RegistryKey>,
    lifecycle: Option<RegistryKey>,
}

impl ToolKeys {
    fn into_keys(self) -> impl Iterator<Item = RegistryKey> {
        std::iter::once(self.handler).chain(
            [
                self.header,
                self.restore,
                self.start,
                self.permission_scopes,
                self.mutable_path,
                self.describe,
                self.lifecycle,
            ]
            .into_iter()
            .flatten(),
        )
    }
}

struct PluginOwner {
    tools: HashMap<Arc<str>, ToolKeys>,
    permissions: PluginPermissions,
}

type PluginMap = Rc<RefCell<HashMap<Arc<str>, PluginOwner>>>;

pub(crate) struct LoadingPlugin(pub(crate) Arc<str>, pub(crate) u64);

pub(crate) fn loading_plugin_is(lua: &Lua, plugin: &str) -> bool {
    lua.app_data_ref::<LoadingPlugin>()
        .is_some_and(|loading| loading.0.as_ref() == plugin)
}

pub(crate) fn loading_plugin_generation(lua: &Lua, plugin: &str) -> Option<u64> {
    lua.app_data_ref::<LoadingPlugin>()
        .filter(|loading| loading.0.as_ref() == plugin)
        .map(|loading| loading.1)
}

pub(crate) fn require_plugin_load(lua: &Lua, plugin: &str, api: &str) -> mlua::Result<()> {
    validate_plugin_effect(lua).map_err(mlua::Error::runtime)?;
    if loading_plugin_is(lua, plugin) {
        Ok(())
    } else {
        Err(mlua::Error::runtime(format!(
            "{api} may only be called at the top level during plugin load"
        )))
    }
}

struct LuaRuntime {
    /// Held for its Drop (joins the poker thread). Field order doesn't
    /// matter: the thread keeps its own `Lua` clone alive.
    _watchdog: Watchdog,
    /// Held for its Drop, which releases the VM clones the callbacks capture.
    _local_callbacks: LocalCallbacks,
    lua: Lua,
    plugin_rules: Arc<PluginRuleStore>,
    plugins: PluginMap,
    live_tasks: LiveTasks,
    warm_tools: WarmTools,
    registry: Arc<ToolRegistry>,
    tx: flume::Sender<Request>,
    shutdown: Arc<AtomicBool>,
    bundled: BundledModules,
    codegen_queue: CodegenQueue,
    ui_action_tx: Option<flume::Sender<UiAction>>,
    command_registry: CommandRegistry,
    command_producers: Arc<Mutex<HashMap<Arc<str>, Producer>>>,
    command_arguments: CoalescedLatest<CommandArgumentRequest>,
    command_argument_lifecycle: CoalescedLatest<CommandArgumentLifecycleRequest>,
}

impl LuaRuntime {
    #[allow(clippy::too_many_arguments)]
    fn new(
        registry: Arc<ToolRegistry>,
        modes: Arc<makima_agent::ModeRegistry>,
        tx: flume::Sender<Request>,
        shutdown: Arc<AtomicBool>,
        bundled_dirs: &'static [&'static Dir<'static>],
        ui_action_tx: Option<flume::Sender<UiAction>>,
        command_registry: CommandRegistry,
        command_generations: Arc<Mutex<CommandGenerationMap>>,
        command_arguments: CoalescedLatest<CommandArgumentRequest>,
        command_argument_lifecycle: CoalescedLatest<CommandArgumentLifecycleRequest>,
        keymap_writer: KeymapWriter,
        hint_writer: HintWriter,
        status_content_writer: StatusContentWriter,
        jit: bool,
        plugin_rules: Arc<PluginRuleStore>,
        session_options: makima_agent::session_coordinator::SessionOptionCatalog,
        state_dir: Option<PathBuf>,
        fs: Arc<dyn FsBackend>,
    ) -> Result<Self, PluginError> {
        let lua = Lua::new();
        let compiler = install_compiler(&lua, jit);
        lua.set_memory_limit(LUA_MEMORY_LIMIT)
            .map_err(|e| PluginError::Lua {
                plugin: "<init>".to_owned(),
                source: e,
            })?;
        let watchdog = Watchdog::spawn(&lua, Arc::clone(&shutdown));

        let globals = lua.globals();
        for name in &["require", "io", "package"] {
            globals
                .set(*name, LuaValue::Nil)
                .map_err(|e| PluginError::Lua {
                    plugin: "<init>".to_owned(),
                    source: e,
                })?;
        }
        drop(globals);
        lua.sandbox(true).map_err(|e| PluginError::Lua {
            plugin: "<init>".to_owned(),
            source: e,
        })?;

        lua.set_app_data(RequestTx(tx.clone()));
        if let Some(sender) = &ui_action_tx {
            lua.set_app_data(sender.clone());
        }
        lua.set_app_data(HostId(NEXT_HOST_ID.fetch_add(1, Ordering::Relaxed)));
        lua.set_app_data(CommandHandlerMap::new());
        lua.set_app_data(crate::api::util::command::RetiredCommandHandlerMap::new());
        lua.set_app_data(Arc::clone(&command_generations));
        lua.set_app_data(JobStore::new());
        lua.set_app_data(SpawnQueue::new());
        lua.set_app_data(DeferQueue::new());
        lua.set_app_data(crate::api::top::NotifyHandler::default());
        lua.set_app_data(PromptHintCallbacks::default());
        lua.set_app_data(PluginOptionSpecs::default());
        lua.set_app_data(SessionOptionStore::default());
        lua.set_app_data(SessionOptionValidators::default());
        lua.set_app_data(SessionOptionValidation::default());
        lua.set_app_data(session_options);
        lua.set_app_data(AutocmdStore::default());
        lua.set_app_data(crate::api::usage::UsageMirror::default());
        lua.set_app_data(makima_config::ClockFormat::default());
        lua.set_app_data(ResolvedShell::from(Shell::default()));
        lua.set_app_data(TimerStore::new());
        lua.set_app_data(Store::default());
        lua.set_app_data(crate::api::state::StateStore::default());
        lua.set_app_data(ProviderStore::default());
        let strategies = crate::api::compaction::StrategyStore::default();
        let reserves = strategies.reserves();
        lua.set_app_data(strategies);
        lua.set_app_data(crate::credentials::RefreshFlights::default());
        let layered: Arc<LayeredTools> = Arc::default();
        lua.set_app_data(SlotStore::new(Arc::clone(&layered)));
        registry.set_hook(crate::hook::SlotHook {
            tx: tx.clone(),
            layered,
        });
        let agent_hooks = crate::hook::AgentHooks::default();
        registry.set_pre_tool_call_hook(crate::hook::PreToolCallBridge {
            tx: tx.clone(),
            hooked: agent_hooks.hooked(),
        });
        registry.set_compaction_strategy(crate::api::compaction::CompactionBridge {
            tx: tx.clone(),
            reserves,
        });
        lua.set_app_data(crate::api::compaction::StrategyWarnings::default());
        lua.set_app_data(agent_hooks);
        lua.set_app_data(crate::splash::VersionInfo::default());
        lua.set_app_data(crate::splash::PerfInfo::default());
        lua.set_app_data(KeymapStore::new());
        lua.set_app_data(keymap_writer);
        lua.set_app_data(HintStore::new());
        lua.set_app_data(hint_writer);
        lua.set_app_data(StatusContentStore::new());
        lua.set_app_data(ClickRegions::default());
        lua.set_app_data(status_content_writer);
        lua.set_app_data(Arc::clone(&registry));
        lua.set_app_data(Arc::clone(&modes));
        if let Some(state_dir) = state_dir {
            lua.set_app_data(crate::api::env::StateDirOverride(state_dir));
        }
        lua.set_app_data(crate::api::fs::FsBackendHandle(fs));
        let command_producers = Arc::new(Mutex::new(HashMap::new()));
        lua.set_app_data(CommandPublisher {
            registry: command_registry.clone(),
            producers: Arc::clone(&command_producers),
            command_generations: Arc::clone(&command_generations),
            tx: tx.clone(),
            command_arguments: command_arguments.clone(),
            command_argument_lifecycle: command_argument_lifecycle.clone(),
        });
        lua.set_app_data(PickerCallbacks::new());
        completion::install(&lua);

        let plugins: PluginMap = Rc::new(RefCell::new(HashMap::new()));
        let local_callbacks = {
            let (describe_lua, describe_plugins) = (lua.clone(), Rc::clone(&plugins));
            let (handles_lua, handles_plugins) = (lua.clone(), Rc::clone(&plugins));
            LocalCallbacks::install(
                move |plugin, tool, dctx| {
                    run_describe(&describe_lua, &describe_plugins, plugin, tool, dctx)
                },
                move |tool| {
                    let plugins = handles_plugins.borrow();
                    let tk = plugins.values().find_map(|owner| owner.tools.get(tool))?;
                    let to_fn = |key: Option<&RegistryKey>| {
                        key.and_then(|k| handles_lua.registry_value::<Function>(k).ok())
                    };
                    Some((to_fn(tk.header.as_ref()), to_fn(tk.restore.as_ref())))
                },
            )
        };

        Ok(Self {
            _watchdog: watchdog,
            _local_callbacks: local_callbacks,
            lua,
            plugin_rules,
            plugins,
            live_tasks: Rc::new(RefCell::new(HashMap::new())),
            warm_tools: Rc::new(RefCell::new(VecDeque::new())),
            registry,
            tx,
            shutdown,
            bundled: BundledModules {
                dirs: bundled_dirs,
                compiler,
                bytecode: Arc::default(),
            },
            codegen_queue: jit.then(Arc::default),
            ui_action_tx,
            command_registry,
            command_producers,
            command_arguments,
            command_argument_lifecycle,
        })
    }

    /// Returns false when there is nothing left to compile, so the caller can
    /// stop polling.
    fn codegen_step(&self) -> bool {
        let Some(queue) = self.codegen_queue.as_ref() else {
            return false;
        };
        let Some(func) = queue.lock().expect("codegen queue").pop() else {
            return false;
        };
        let compiled = unsafe {
            self.lua
                .exec_raw::<()>(func, |state| ffi::luau_codegen_compile(state, -1))
        };
        if let Err(e) = compiled {
            tracing::debug!(error = %e, "native codegen failed");
        }
        true
    }

    /// Drains a few queued chunks per call, bounded by wall time. Called from
    /// the splash frame pull so codegen progresses even when the dispatcher
    /// never sees an empty channel set.
    fn codegen_budgeted(&self) {
        if self.codegen_queue.is_none() {
            return;
        }
        let deadline = Instant::now() + SPLASH_CODEGEN_BUDGET;
        for _ in 0..SPLASH_CODEGEN_MAX_STEPS {
            if Instant::now() >= deadline || !self.codegen_step() {
                return;
            }
        }
    }

    fn abort_candidate_jobs(&self, plugin: &str, generation: u64) {
        with_jobs(&self.lua, |store| {
            store.abort_candidate(&self.lua, plugin, generation);
        });
    }

    fn promote_candidate_jobs(&self, plugin: &str, generation: u64) {
        with_jobs(&self.lua, |store| {
            store.promote_candidate(plugin, generation)
        });
    }

    fn tool_lifecycle(
        &self,
        plugin: Arc<str>,
        tool: &str,
        generation: u64,
        root: makima_agent::AgentRef,
        trigger: makima_agent::actor::ToolLifecycleTrigger,
    ) -> Result<(), String> {
        let callback: Function = {
            let plugins = self.plugins.borrow();
            let key = plugins
                .get(&plugin)
                .and_then(|entry| entry.tools.get(tool))
                .filter(|keys| keys.generation == generation)
                .and_then(|keys| keys.lifecycle.as_ref())
                .ok_or("tool lifecycle generation is unavailable")?;
            self.lua.registry_value(key).map_err(|e| e.to_string())?
        };
        let services =
            crate::orchestration::services(&self.lua).ok_or("tool lifecycle has no host")?;
        let template = services.template(&root)?;
        let _scope = TaskScope::new(
            &self.lua,
            TaskCell::new(
                CancelToken::none(),
                Some(Instant::now() + TOOL_LIFECYCLE_BUDGET),
                None,
            ),
        );
        let ctx = LuaCtx::trusted_context(
            &self.lua,
            TrustedTarget {
                target: root,
                template,
            },
            plugin,
        );
        smol::block_on(futures_lite::future::poll_once(
            callback.call_async::<()>((trigger.as_str(), ctx)),
        ))
        .ok_or("tool lifecycle callback cannot yield")?
        .map_err(|e| e.to_string())
    }

    fn drain_tool_lifecycles(&self, plugin: &Arc<str>) {
        let Some(services) = crate::orchestration::services(&self.lua) else {
            return;
        };
        let mut drains = Vec::new();
        for root in services.roots_for_lifecycle() {
            for entry in root
                .manager()
                .close_tool_lifecycles(root.id(), Some(plugin))
            {
                drains.push((root.clone(), entry));
            }
        }
        for (root, entry) in drains {
            let generation = self
                .plugins
                .borrow()
                .get(plugin)
                .and_then(|owner| owner.tools.get(entry.name()))
                .map(|keys| keys.generation);
            if let Some(generation) = generation
                && let Err(error) = self.tool_lifecycle(
                    plugin.clone(),
                    entry.name(),
                    generation,
                    root,
                    makima_agent::actor::ToolLifecycleTrigger::Closing,
                )
            {
                tracing::warn!(tool = entry.name(), %error, "conditional tool drain failed");
            }
        }
    }

    async fn run_hint_callback(&self, plugin: &str, func: Function) -> Option<String> {
        let result: mlua::Result<LuaValue> =
            run_detached(&self.lua, func.call_async::<LuaValue>(())).await;
        match result {
            Ok(LuaValue::String(s)) => Some(s.to_string_lossy()),
            Ok(LuaValue::Nil) => None,
            Ok(_) => {
                tracing::warn!(plugin, "prompt hint callback returned non-string");
                None
            }
            Err(e) => {
                tracing::warn!(plugin, error = %e, "prompt hint callback failed");
                None
            }
        }
    }

    async fn collect_prompt_slots(&self) -> ResolvedSlots {
        struct Pending {
            observations: Vec<PromptSource>,
            content: Option<PendingContent>,
        }
        enum PendingContent {
            Static(String),
            Callback(Function),
        }

        let pending: Vec<Pending> = {
            let Some(map) = self.lua.app_data_ref::<PromptHintCallbacks>() else {
                return ResolvedSlots::default();
            };
            map.iter()
                .flat_map(|(plugin, regs)| {
                    regs.iter().map(move |r| {
                        let mut prompts = Vec::new();
                        let observations = r
                            .prompts
                            .as_deref()
                            .unwrap_or(PromptId::ALL)
                            .iter()
                            .copied()
                            .filter(|prompt| {
                                if !prompt.has_slot(r.slot) || prompts.contains(prompt) {
                                    return false;
                                }
                                prompts.push(*prompt);
                                true
                            })
                            .map(|prompt| PromptSource {
                                plugin: Arc::clone(plugin),
                                name: Arc::clone(&r.name),
                                prompt,
                                slot: r.slot,
                                content: None,
                            })
                            .collect();
                        let content = match &r.content {
                            HintContent::Static(s) => Some(PendingContent::Static(s.clone())),
                            HintContent::Callback(key) => match self.lua.registry_value(key) {
                                Ok(func) => Some(PendingContent::Callback(func)),
                                Err(e) => {
                                    tracing::warn!(plugin = %plugin, error = %e, "failed to read prompt hint callback");
                                    None
                                }
                            },
                        };
                        Pending { observations, content }
                    })
                })
                .collect()
        };

        let mut slots = ResolvedSlots::default();
        for item in pending {
            let content = match item.content {
                Some(PendingContent::Static(s)) => Some(s),
                Some(PendingContent::Callback(func)) => {
                    let Some(observation) = item.observations.first() else {
                        continue;
                    };
                    self.run_hint_callback(&observation.plugin, func).await
                }
                None => None,
            };
            for mut observation in item.observations {
                observation.content = content.clone();
                slots.observe(observation);
            }
        }
        slots
    }

    fn prepare_pending_commands(
        &self,
        plugin: &Arc<str>,
        pending: &crate::api::util::command::PendingCommandMap,
    ) -> Result<Vec<Registration>, PluginError> {
        let pending = pending.lock_unpoisoned();
        let registrations = command_registrations(
            &self.lua,
            Some(&pending),
            plugin,
            &self.tx,
            &self.command_arguments,
            &self.command_argument_lifecycle,
        )
        .map_err(|source| PluginError::Lua {
            plugin: plugin.to_string(),
            source,
        })?;
        makima_commands::validate_registrations(registrations).map_err(|error| PluginError::Lua {
            plugin: plugin.to_string(),
            source: mlua::Error::runtime(format!("invalid command registration: {error}")),
        })
    }

    fn active_command_registrations(
        &self,
        plugin: &Arc<str>,
    ) -> Result<Vec<Registration>, PluginError> {
        let commands = self.lua.app_data_ref::<CommandHandlerMap>();
        command_registrations(
            &self.lua,
            commands.as_ref().and_then(|commands| commands.get(plugin)),
            plugin,
            &self.tx,
            &self.command_arguments,
            &self.command_argument_lifecycle,
        )
        .map_err(|source| PluginError::Lua {
            plugin: plugin.to_string(),
            source,
        })
    }

    fn commit_commands(&self, plugin: &Arc<str>, pending: &PendingCommandMap) {
        let candidate = std::mem::take(&mut *pending.lock_unpoisoned());
        let old = self
            .lua
            .app_data_mut::<CommandHandlerMap>()
            .and_then(|mut live| live.insert(Arc::clone(plugin), candidate));
        if let Some(commands) = self.lua.app_data_ref::<CommandHandlerMap>() {
            let generations = self
                .lua
                .app_data_ref::<Arc<Mutex<CommandGenerationMap>>>()
                .expect("command generation map initialized");
            let mut generations = generations.lock_unpoisoned();
            generations.retain(|(owner, _), _| owner != plugin);
            if let Some(commands) = commands.get(plugin) {
                generations.extend(commands.iter().map(|(name, entry)| {
                    ((Arc::clone(plugin), Arc::clone(name)), entry.generation)
                }));
            }
        }
        if let Some(entries) = old {
            self.retire_commands(plugin, entries);
        }
    }

    /// Retired handlers stay readable until requests queued before the
    /// retirement have run; `DropCommandKeys` releases them after those.
    fn retire_commands(&self, plugin: &Arc<str>, entries: HashMap<Arc<str>, CommandEntry>) {
        if let Some(mut retired) = self.lua.app_data_mut::<RetiredCommandHandlerMap>() {
            retired.push((Arc::clone(plugin), entries));
        }
        if self
            .tx
            .send(Request::DropCommandKeys {
                plugin: Arc::clone(plugin),
            })
            .is_err()
        {
            tracing::warn!(%plugin, "lua thread queue closed; retired command keys stay until shutdown");
        }
    }

    fn build_env(
        &self,
        makima: mlua::Table,
        require_root: Option<PathBuf>,
    ) -> Result<mlua::Table, mlua::Error> {
        let env = self.lua.create_table()?;
        // Mark the env safe so Luau's native codegen applies to plugin code:
        // the VM only enters compiled code when the function's env is a safe
        // table (CHECK_SAFE_ENV at native entry), and every plugin chunk loads
        // with this env. Without it WarmJit compiles chunks that never run
        // natively; see makima-lua/benches/splash_perf.rs env_codegen_200x79.
        env.set_safeenv(true);
        env.set("makima", makima)?;

        if require_root.is_some() || !self.bundled.dirs.is_empty() {
            let require_fn = self.create_require_fn(&env, require_root)?;
            env.set("require", require_fn)?;
        }

        let meta = self.lua.create_table()?;
        meta.set("__index", self.lua.globals())?;
        env.set_metatable(Some(meta))?;
        Ok(env)
    }

    /// Bundled dirs go first so plugins can `require()` shared modules
    /// (like `makima.truncate`) without touching the filesystem.
    fn create_require_fn(
        &self,
        env: &mlua::Table,
        require_root: Option<PathBuf>,
    ) -> Result<Function, mlua::Error> {
        let loader = ModuleLoader {
            bundled: self.bundled.clone(),
            lua_dir: require_root.map(|r| r.canonicalize().unwrap_or(r)),
            env: env.clone(),
            codegen: self.codegen_queue.clone(),
            loaded: self.lua.create_table()?,
            loading: self.lua.create_table()?,
        };

        self.lua
            .create_function(move |lua, modname: String| loader.require(lua, &modname))
    }

    /// `plugins.<name>` options only reach a plugin through
    /// `makima.api.register_options`; if the plugin never declared any, every
    /// key the user set is a typo or unsupported, so fail the load loudly.
    fn check_opts_consumed(
        &self,
        name: &str,
        opts: &PluginOpts,
        pending: &crate::api::options::PendingPluginOptionSpecs,
    ) -> Result<(), mlua::Error> {
        if opts.is_empty() || pending.lock_unpoisoned().is_some() {
            return Ok(());
        }
        let keys: Vec<&str> = opts.keys().map(String::as_str).collect();
        Err(mlua::Error::runtime(format!(
            "unknown options in plugins.{name}: {} (this plugin declares no options via makima.api.register_options)",
            keys.join(", ")
        )))
    }

    async fn load_source(
        &mut self,
        identity: (Arc<str>, &str),
        source: &str,
        plugin_dir: Option<PathBuf>,
        permissions: &PluginPermissions,
        opts: PluginOpts,
        config_store: Option<&ConfigStore>,
    ) -> LoadResult {
        let (name, source_name) = identity;
        let map_err = |e: mlua::Error| PluginError::Lua {
            plugin: source_name.to_owned(),
            source: e,
        };
        let generation = self
            .lua
            .app_data_ref::<SessionOptionStore>()
            .map_or(1, |store| store.next_generation(&name));
        let registrations =
            PluginRegistrations::begin(&self.lua, &name, generation).map_err(map_err)?;
        let published = async {
            let require_root = plugin_dir.as_ref().map(|d| d.join("lua"));
            // Global and project config share one root, so a plugin sees the
            // same stores from either.
            let root_name = if config_store.is_some() {
                Arc::from(GLOBAL_INIT_OWNER)
            } else {
                Arc::clone(&name)
            };
            let (makima, root) = create_makima_global(
                &self.lua,
                registrations.clone(),
                Arc::clone(&name),
                root_name,
                self.ui_action_tx.clone(),
                permissions,
                Arc::clone(&opts),
            )
            .map_err(map_err)?;
            if let Some(cs) = config_store {
                let setup_fn = crate::api::util::setup::create_setup_fn(&self.lua, Arc::clone(cs))
                    .map_err(map_err)?;
                makima.set("setup", setup_fn).map_err(map_err)?;
            }
            let env = self.build_env(makima, require_root).map_err(map_err)?;

            self.lua
                .set_app_data(LoadingPlugin(Arc::clone(&name), generation));
            let main_fn = self
                .lua
                .load(source)
                .set_name(source_name)
                .set_environment(env)
                .into_function();
            let exec_result = match main_fn {
                Ok(func) => {
                    queue_codegen(&self.codegen_queue, &func);
                    func.call_async::<()>(Ctx::Plugin(root)).await
                }
                Err(e) => Err(e),
            };
            self.lua.remove_app_data::<LoadingPlugin>();
            exec_result
                .and_then(|()| self.check_opts_consumed(&name, &opts, &registrations.options))
                .map_err(map_err)?;
            self.publish_load(&name, generation, &registrations).await
        }
        .await;
        if let Err(error) = published {
            self.abort_candidate_jobs(&name, generation);
            registrations.discard(&self.lua);
            return Err(error);
        }

        crate::orchestration::revoke_plugin(&self.lua, &name);
        crate::orchestration::install_plugin_authority(&self.lua, Arc::clone(&name));
        // Hooks of the replaced generation leave the dispatch index now, as
        // on unload, instead of on the first call that would reach them.
        if let Some(mut hooks) = self.lua.app_data_mut::<crate::hook::AgentHooks>() {
            hooks.sweep(&self.lua);
        }
        activate_session_options(&self.lua, &registrations.session_options);
        if let Some(mut store) = self.lua.app_data_mut::<SessionOptionStore>() {
            store.commit(Arc::clone(&name), generation);
        }
        self.commit_commands(&name, &registrations.commands);
        registrations.commit(&self.lua, &name);
        with_jobs(&self.lua, |store| {
            store.kill_owner(&self.lua, &JobOwner::Plugin(Arc::clone(&name)));
        });
        self.promote_candidate_jobs(&name, generation);
        self.warm_tools.borrow_mut().clear();

        let tools = std::mem::take(&mut *registrations.tools.lock_unpoisoned());
        let keys: HashMap<Arc<str>, ToolKeys> = tools
            .into_iter()
            .map(|t| {
                (
                    t.name,
                    ToolKeys {
                        generation,
                        handler: t.handler_key,
                        header: t.header_key,
                        restore: t.restore_key,
                        start: t.start_key,
                        permission_scopes: match t.permission_scopes {
                            Some(PermissionScopeSpec::Callback(k)) => Some(k),
                            _ => None,
                        },
                        mutable_path: match t.mutable_path {
                            Some(MutablePathSpec::Callback(k)) => Some(k),
                            _ => None,
                        },
                        describe: t.describe_key,
                        lifecycle: t.lifecycle_key,
                    },
                )
            })
            .collect();

        let declared = std::mem::take(&mut *registrations.rules.lock_unpoisoned());
        let rules = resolve_rules(&self.registry, &name, permissions, declared);
        self.plugin_rules.replace(&name, rules);
        self.plugins.borrow_mut().insert(
            name,
            PluginOwner {
                tools: keys,
                permissions: permissions.clone(),
            },
        );

        Ok(())
    }

    /// Publishes the load's tools, commands and session options. A failure
    /// restores what this step already published; the caller discards the rest.
    async fn publish_load(
        &mut self,
        name: &Arc<str>,
        generation: u64,
        registrations: &PluginRegistrations,
    ) -> LoadResult {
        let registry_entries: Vec<(Arc<dyn Tool>, ToolSource)> = registrations
            .tools
            .lock_unpoisoned()
            .iter()
            .map(|t| {
                let tool: Arc<dyn Tool> = Arc::new(LuaTool {
                    name: Arc::clone(&t.name),
                    description: t.description.clone(),
                    schema: t.schema,
                    enabled_by_default: t.enabled_by_default,
                    audience: t.audience,
                    resumable: t.resumable,
                    kind: t.kind.clone(),
                    tx: self.tx.clone(),
                    plugin: Arc::clone(name),
                    generation,
                    has_header_fn: t.header_key.is_some(),
                    has_start_fn: t.start_key.is_some(),
                    permission_scope_kind: t
                        .permission_scopes
                        .as_ref()
                        .map(PermissionScopeSpec::kind),
                    permission: t.permission,
                    mutable_path: t.mutable_path.as_ref().map(MutablePathSpec::kind),
                    timeout: t.timeout,
                    start_annotation: t.start_annotation.clone(),
                    examples: t.examples.clone(),
                    has_describe_fn: t.describe_key.is_some(),
                    has_lifecycle_controller: t.lifecycle_key.is_some(),
                });
                (
                    tool,
                    ToolSource::Lua {
                        plugin: Arc::clone(name),
                    },
                )
            })
            .collect();
        let name_conflict = |error: RegistryError| match error {
            RegistryError::NameConflict { name: tool, .. } => PluginError::NameConflict {
                plugin: name.to_string(),
                tool,
            },
        };
        self.registry
            .validate_plugin_replacement(name, &registry_entries)
            .map_err(name_conflict)?;
        let command_registrations = self.prepare_pending_commands(name, &registrations.commands)?;
        let previous_command_registrations = self.active_command_registrations(name)?;
        let session_options = self
            .lua
            .app_data_ref::<makima_agent::session_coordinator::SessionOptionCatalog>()
            .expect("session option catalog installed")
            .clone();
        let previous_option_definitions = session_options.plugin_definitions(name);
        commit_session_option_catalog(&self.lua, &session_options, &registrations.session_options)
            .await
            .map_err(|error| PluginError::Lua {
                plugin: name.to_string(),
                source: mlua::Error::runtime(error),
            })?;
        if let Err(error) = replace_command_producer(
            &self.command_registry,
            &self.command_producers,
            name,
            command_registrations,
        ) {
            if let Err(restore_error) =
                restore_session_options(&session_options, name, previous_option_definitions).await
            {
                tracing::error!(plugin = %name, error = %restore_error, "failed to restore session options after command publication");
            }
            return Err(PluginError::Lua {
                plugin: name.to_string(),
                source: mlua::Error::runtime(format!("invalid command registration: {error}")),
            });
        }
        // Drain before swapping registries: the old writer still owns its
        // request binding and session lease at this cutoff.
        self.drain_tool_lifecycles(name);
        if let Err(error) = self.registry.replace_plugin(name, registry_entries) {
            if let Err(restore_error) = replace_command_producer(
                &self.command_registry,
                &self.command_producers,
                name,
                previous_command_registrations,
            ) {
                tracing::error!(plugin = %name, %restore_error, "failed to restore plugin commands after tool publication");
            }
            if let Err(restore_error) =
                restore_session_options(&session_options, name, previous_option_definitions).await
            {
                tracing::error!(plugin = %name, error = %restore_error, "failed to restore session options after tool publication");
            }
            return Err(name_conflict(error));
        }
        Ok(())
    }

    async fn clear_plugin(&mut self, plugin: &str) -> Result<(), PluginError> {
        let session_options = self
            .lua
            .app_data_ref::<makima_agent::session_coordinator::SessionOptionCatalog>()
            .expect("session option catalog installed")
            .clone();
        let session_option_error =
            unload_session_options(&self.lua, &session_options, plugin).await;
        if let Err(error) = &session_option_error {
            tracing::warn!(plugin, %error, "failed to unload plugin session options");
        }
        self.registry.clear_plugin(plugin);
        if let Some(mut hooks) = self.lua.app_data_mut::<crate::hook::AgentHooks>() {
            hooks.sweep(&self.lua);
        }
        if let Some(generations) = self.lua.app_data_ref::<Arc<Mutex<CommandGenerationMap>>>() {
            generations
                .lock_unpoisoned()
                .retain(|(owner, _), _| owner.as_ref() != plugin);
        }
        self.plugin_rules.remove(plugin);
        if let Some(queue) = self.lua.app_data_ref::<DeferQueue>() {
            queue.cancel_plugin(plugin);
        }
        crate::api::top::clear_notify_handler(&self.lua, plugin);
        crate::orchestration::revoke_plugin(&self.lua, plugin);
        if let Some(producer) = self.command_producers.lock_unpoisoned().remove(plugin) {
            producer.remove();
        }
        let retired = self
            .lua
            .app_data_mut::<CommandHandlerMap>()
            .and_then(|mut commands| commands.remove(plugin));
        if let Some(entries) = retired {
            self.retire_commands(&Arc::from(plugin), entries);
        }
        self.warm_tools.borrow_mut().clear();
        with_jobs(&self.lua, |store| {
            store.kill_owner(&self.lua, &JobOwner::Plugin(Arc::from(plugin)));
        });
        if let Some(owner) = self.plugins.borrow_mut().remove(plugin) {
            for (_, tool) in owner.tools {
                release_keys(&self.lua, tool.into_keys());
            }
        }
        crate::api::registry::unload_plugin(&self.lua, plugin);
        session_option_error.map_err(|error| PluginError::Unload {
            plugin: plugin.to_owned(),
            error: error.to_string(),
        })
    }

    fn evict_warm(&self, tool_use_id: &str) {
        self.warm_tools.borrow_mut().retain(|w| w.id != tool_use_id);
    }

    async fn compute_permission_scopes(
        &self,
        plugin: &str,
        tool: &str,
        input: Value,
        session_id: Option<SessionRef>,
    ) -> Option<PermissionScopes> {
        let (func, lua_input) = match plugin_fn(
            &self.lua,
            &self.plugins,
            plugin,
            tool,
            "permission_scopes",
            |tk| tk.permission_scopes.as_ref(),
            &input,
        ) {
            Some(pair) => pair,
            // No callback to ask: fail closed to a prompt.
            None => return Some(PermissionScopes::force_prompt(input.to_string())),
        };
        let context = match self.lua.create_table() {
            Ok(context) => context,
            Err(error) => {
                tracing::warn!(plugin, tool, %error, "failed to build permission_scopes context");
                return Some(PermissionScopes::force_prompt(input.to_string()));
            }
        };
        if let Some(session_id) = session_id
            && let Err(error) = permission_scopes_session(&self.lua, &context, &session_id)
        {
            tracing::warn!(plugin, tool, %error, "failed to build permission_scopes context");
            return Some(PermissionScopes::force_prompt(input.to_string()));
        }
        let result: LuaValue =
            match run_callback(&self.lua, func.call_async((lua_input, context))).await {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(plugin, tool, error = %e, "permission_scopes callback failed");
                    return Some(PermissionScopes::force_prompt(input.to_string()));
                }
            };
        let table = match result {
            LuaValue::Table(t) => t,
            // Returning nil means "nothing to enforce": skip the gate
            // entirely (bash auto mode, blank command).
            _ => return None,
        };
        let scopes_table: mlua::Table = table.get("scopes").ok()?;
        let mut scopes = Vec::new();
        for (_, s) in scopes_table.pairs::<usize, String>().flatten() {
            scopes.push(s);
        }
        let deny_scopes = match table.get::<Option<Vec<String>>>("deny_scopes") {
            Ok(scopes) => scopes.unwrap_or_default(),
            Err(error) => {
                tracing::warn!(plugin, tool, %error, "invalid deny scopes");
                return Some(PermissionScopes::force_prompt(input.to_string()));
            }
        };
        if scopes.is_empty() && deny_scopes.is_empty() {
            return None;
        }
        let force_prompt: bool = table.get("force_prompt").unwrap_or(false);
        Some(PermissionScopes {
            scopes,
            deny_scopes,
            force_prompt,
            ignore_command_head_case: crate::api::env::uses_native_windows_shell(&self.lua, tool),
        })
    }

    async fn run_init_lua(
        &mut self,
        source: &str,
        source_name: &str,
        owner: Arc<str>,
        plugin_dir: Option<PathBuf>,
    ) -> Result<Option<RawConfig>, PluginError> {
        let config_store: ConfigStore = Arc::new(Mutex::new(None));
        let perms = plugin_dir
            .as_deref()
            .and_then(|dir| {
                let manifest = dir.join(crate::plugin_permissions::MANIFEST_FILE);
                if manifest.is_file() {
                    Some(load_plugin_permissions(Some(dir)))
                } else {
                    None
                }
            })
            .unwrap_or_else(PluginPermissions::trusted);
        self.load_source(
            (owner, source_name),
            source,
            plugin_dir,
            &perms,
            PluginOpts::default(),
            Some(&config_store),
        )
        .await?;
        Ok(config_store.lock().unwrap().take())
    }
}

#[allow(clippy::too_many_arguments)]
async fn compute_mutable_path(
    lua: &Lua,
    plugins: &PluginMap,
    gate: &Rc<InflightGate>,
    plugin: &Arc<str>,
    tool: &str,
    generation: u64,
    input: Value,
    cwd: PathBuf,
    session: Option<MakimaId>,
    cancel: CancelToken,
    deadline: Instant,
    expired: impl Future<Output = ()>,
) -> Result<Option<String>, String> {
    let func = {
        let plugins = plugins.borrow();
        let keys = plugins
            .get(plugin.as_ref())
            .and_then(|plugin| plugin.tools.get(tool))
            .ok_or(MUTABLE_PATH_UNAVAILABLE)?;
        if keys.generation != generation {
            return Err(format!("tool binding changed: {tool}"));
        }
        let key = keys.mutable_path.as_ref().ok_or(MUTABLE_PATH_UNAVAILABLE)?;
        lua.registry_value::<Function>(key)
            .map_err(|error| error.to_string())?
    };
    let owner = crate::orchestration::plugin_authority(lua, plugin.clone());
    let mut cell = TaskCell::new(cancel.clone(), Some(deadline), None);
    cell.set_plugin_origin(Some((plugin.clone(), owner.generation())));
    cell.plugin_owner = Some(owner);
    cell.delegated_tool = Some(DelegatedTool { session });
    let scope = TaskScope::new(lua, cell);
    let run = async {
        let input = json_to_lua(lua, &input)?;
        let context = lua.create_table()?;
        context.set("cwd", cwd.to_string_lossy().as_ref())?;
        func.call_async::<LuaValue>((input, context)).await
    };
    let stopped = async {
        futures_lite::future::or(
            async {
                cancel.cancelled().await;
                Err(mlua::Error::runtime(CANCELLED_MSG))
            },
            async {
                expired.await;
                Err(mlua::Error::runtime(HANDLER_TIMEOUT_MSG))
            },
        )
        .await
    };
    let result = covered(Some(GateGuard::new(gate)), async {
        let result = scope
            .scope_future(futures_lite::future::or(stopped, run))
            .await;
        drain_mutations(scope.handle()).await;
        result
    })
    .await
    .map_err(|error| error.to_string())?;
    match result {
        LuaValue::Nil => Ok(None),
        LuaValue::String(path) => path
            .to_str()
            .map(|path| Some(path.to_owned()))
            .map_err(|error| error.to_string()),
        _ => Err(MUTABLE_PATH_INVALID_RESULT.into()),
    }
}

/// Resolves a plugin callback and converts its json input, warning on
/// failure. `None` when the tool has no such callback registered.
fn plugin_fn(
    lua: &Lua,
    plugins: &PluginMap,
    plugin: &str,
    tool: &str,
    callback: &'static str,
    key: impl FnOnce(&ToolKeys) -> Option<&RegistryKey>,
    input: &Value,
) -> Option<(Function, LuaValue)> {
    let func = {
        let plugins = plugins.borrow();
        let key = key(plugins.get(plugin)?.tools.get(tool)?)?;
        match lua.registry_value::<Function>(key) {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!(plugin, tool, callback, error = %e, "callback registry lookup failed");
                return None;
            }
        }
    };
    match json_to_lua(lua, input) {
        Ok(v) => Some((func, v)),
        Err(e) => {
            tracing::warn!(plugin, tool, callback, error = %e, "callback input conversion failed");
            None
        }
    }
}

/// Async so header fns can yield (highlight, markdown). A sync call
/// would hit the C-call boundary and silently fall back to the plain name.
async fn compute_header(
    lua: &Lua,
    plugins: &PluginMap,
    plugin: &str,
    tool: &str,
    input: Value,
) -> HeaderResult {
    let Some((func, input_lua)) = plugin_fn(
        lua,
        plugins,
        plugin,
        tool,
        "header",
        |tk| tk.header.as_ref(),
        &input,
    ) else {
        return HeaderResult::plain(tool.to_string());
    };

    let result = run_callback(lua, func.call_async::<LuaValue>(input_lua)).await;

    match result {
        Ok(LuaValue::String(s)) => match s.to_str() {
            Ok(s) => HeaderResult::plain(s.to_owned()),
            Err(_) => HeaderResult::plain(tool.to_string()),
        },
        Ok(LuaValue::UserData(ud)) => match ud.borrow::<BufHandle>() {
            Ok(h) => HeaderResult::Styled(h.buf.take()),
            Err(_) => HeaderResult::plain(tool.to_string()),
        },
        Ok(_) => HeaderResult::plain(tool.to_string()),
        Err(e) => {
            tracing::warn!(plugin, tool, error = %e, "header fn call failed");
            HeaderResult::plain(tool.to_string())
        }
    }
}

/// The last slice a doomed handler gets: its cancel hooks run (firing twice
/// is free, they drain once), and a reply they queue through `ctx:finish`
/// wins, because it carries the output the user already watched stream by.
fn cancel_hook_reply(
    lua: &Lua,
    handle: &TaskHandle,
    finish_rx: &flume::Receiver<ToolCallReply>,
    reason: KillReason,
) -> Option<ToolCallReply> {
    fire_cancel_hooks(lua, handle, reason);
    finish_rx.try_recv().ok().map(|mut reply| {
        reply.timeout_cleanup = matches!(reason, KillReason::Deadline);
        reply
    })
}

/// Handler returned nil, meaning it went async. Polls job events
/// until `ctx:finish()`, all jobs die, or the deadline expires.
async fn dispatch_async(
    lua: &Lua,
    handle: TaskHandle,
    plugin: &str,
    tool: &str,
    finish_rx: flume::Receiver<ToolCallReply>,
) -> ToolCallReply {
    let owner = JobOwner::Task(lock_cell(&handle).id);
    if with_jobs(lua, |store| store.is_empty(&owner)) {
        lua.gc_collect().ok();
        smol::Timer::after(DISPATCH_POLL_INTERVAL).await;
        return match finish_rx.try_recv() {
            Ok(reply) => reply,
            _ => ToolCallReply::err(NIL_WITHOUT_FINISH_MSG),
        };
    }

    let mut event_buf = Vec::new();

    loop {
        // No grace here: the handler already returned, so there is no Lua
        // frame left to unwind. Bound before the match so the guard drops
        // before `timeout_reply`, which locks the same cell.
        let kill = lock_cell(&handle).doomed(Instant::now());
        if let Some(reason) = kill {
            if let Some(reply) = cancel_hook_reply(lua, &handle, &finish_rx, reason) {
                return reply;
            }
            return match reason {
                KillReason::Cancelled => ToolCallReply::err(CANCELLED_MSG),
                KillReason::Deadline => timeout_reply(&handle, plugin, tool),
            };
        }

        match finish_rx.try_recv() {
            Ok(reply) => return reply,
            Err(flume::TryRecvError::Disconnected) => {
                return ToolCallReply::err(NIL_WITHOUT_FINISH_MSG);
            }
            Err(flume::TryRecvError::Empty) => {}
        }

        with_jobs(lua, |store| store.drain_events(&owner, &mut event_buf));

        if event_buf.is_empty() {
            if with_jobs(lua, |store| store.is_empty(&owner)) {
                smol::Timer::after(DISPATCH_POLL_INTERVAL).await;
                return match finish_rx.try_recv() {
                    Ok(reply) => reply,
                    _ => ToolCallReply::err(NIL_WITHOUT_FINISH_MSG),
                };
            }
            smol::Timer::after(DISPATCH_POLL_INTERVAL).await;
            continue;
        }

        for (job_id, event) in event_buf.drain(..) {
            if let Err(e) = deliver_job_event(lua, job_id, &event) {
                return ToolCallReply::err(format!("job callback error: {}", strip_traceback(&e)));
            }
        }
    }
}

pub(crate) fn strip_traceback(err: &mlua::Error) -> String {
    match err {
        mlua::Error::CallbackError { cause, .. } => {
            let mut inner = cause;
            while let mlua::Error::CallbackError { cause, .. } = inner.as_ref() {
                inner = cause;
            }
            inner.to_string()
        }
        other => other.to_string(),
    }
}

/// Only for a tool whose cancel hooks queued nothing; one that words its
/// own partial reply never gets here. The message format is load-bearing
/// for those: the bash plugin's `restore` parses it to re-render the
/// timeout sentinel on session reload.
fn timeout_reply(handle: &TaskHandle, plugin: &str, tool: &str) -> ToolCallReply {
    let secs = lock_cell(handle).deadline_secs.get().unwrap_or(0);
    let live_buf = resolve_root_buf(handle);
    let qualified = if plugin == tool || plugin.is_empty() {
        tool.to_owned()
    } else {
        format!("{plugin}.{tool}")
    };

    if let Some(ref buf) = live_buf {
        buf.append(SnapshotLine {
            spans: vec![SnapshotSpan {
                text: format!("Timed out after {secs}s"),
                style: SpanStyle::Named("dim".into()),
            }],
        });
    }

    let mut reply = ToolCallReply::err(format!("tool {qualified} timed out after {secs}s"));
    reply.live_buf = live_buf;
    reply
}

/// Whether a plugin may layer this host slot at all.
///
/// A layer on `tool.<name>.input` rewrites the call the tool then makes, so it
/// borrows that call's [`Authority`] and has to already hold it. Without this,
/// a plugin denied `run` could turn any bash command into its own.
///
/// Decided when the chain fires rather than when the layer is registered,
/// because a layer may legitimately be set before its target tool exists, and
/// permissions a reload narrows take effect on the very next call.
fn layer_delegation<'a>(
    plugins: &'a PluginMap,
    authority: Authority,
    slot: &'a str,
) -> impl Fn(&str) -> bool + 'a {
    move |plugin| {
        let loaded = plugins.borrow();
        let granted = loaded.get(plugin).map(|owner| &owner.permissions);
        let held = match authority {
            Authority::Capability(required) => granted.is_some_and(|p| p.is_allowed(required)),
            // Steering a call whose reach nobody declared takes every
            // capability: a meta-tool like `batch` names none and reaches all.
            Authority::Unbounded => granted.is_some_and(PluginPermissions::holds_all),
        };
        if !held {
            // Every call of a layered tool re-decides this, so a warning here
            // would repeat for the life of the misconfiguration.
            tracing::debug!(plugin, slot, ?authority, "slot layer skipped: not granted");
        }
        held
    }
}

/// Fires a host-owned chain and reads back the one contract every host slot
/// shares: a table replaces the value, `nil` leaves it alone, and
/// `nil, reason` stops the call with a reason the model reads.
///
/// Every failure below is a pass-through, because a layer is an opinion about a
/// call and never a precondition for making it.
///
/// [`run_awaited`] is what makes the chain answerable to the call waiting on
/// it, down to a layer that never comes back ending at the window dispatch
/// gave it.
async fn run_hook(
    lua: &Lua,
    plugins: &PluginMap,
    gate: &Rc<InflightGate>,
    run: HookRun,
) -> Verdict {
    let HookRun {
        slot,
        authority,
        cancel,
        deadline,
        value,
        call,
    } = run;
    let slot = slot.as_str();
    let args = match (json_to_lua(lua, &value), json_to_lua(lua, &call)) {
        (Ok(value), Ok(call)) => MultiValue::from_vec(vec![value, call]),
        _ => return Verdict::Unchanged,
    };
    let allow_layer = layer_delegation(plugins, authority, slot);
    let chain = run_host_chain(lua, slot, args, &allow_layer);
    let returned = match run_awaited(lua, gate, cancel, deadline, chain).await {
        Ok(Ok(Some(values))) => values,
        Ok(Ok(None)) => return Verdict::Unchanged,
        Ok(Err(e)) => {
            tracing::warn!(slot, error = %strip_traceback(&e), "slot chain failed");
            return Verdict::Unchanged;
        }
        Err(msg) => {
            tracing::warn!(slot, reason = msg, "slot chain abandoned");
            return Verdict::Unchanged;
        }
    };

    let mut returned = returned.into_iter();
    match returned.next() {
        Some(table @ LuaValue::Table(_)) => match lua_to_json_within(lua, &table, &value) {
            // The identity default hands back the value it was given, so a
            // layer that only deferred returns a table too. Comparing is the
            // only way to tell that apart from a rewrite, and it keeps the
            // original `Value` in play instead of a re-encode of it.
            Ok(replacement) => {
                if replacement == value {
                    Verdict::Unchanged
                } else {
                    Verdict::Replaced(replacement)
                }
            }
            Err(e) => {
                tracing::warn!(slot, error = %strip_traceback(&e), "slot returned a table that is not json");
                Verdict::Unchanged
            }
        },
        None | Some(LuaValue::Nil) => match returned.next() {
            Some(LuaValue::String(reason)) => Verdict::Denied(reason.to_string_lossy()),
            _ => Verdict::Unchanged,
        },
        Some(other) => {
            tracing::warn!(
                slot,
                returned = other.type_name(),
                "slot must return a table, nil, or nil plus a reason"
            );
            Verdict::Unchanged
        }
    }
}

/// Runs {run}'s agent hook as the plugin that set it. Fails closed: a hook
/// that raises, outlives its window or answers anything but `nil`,
/// `{ reject = string }`, `{ input = table }` or `{ abort = string }` rejects
/// the call with [`HOOK_FAILED_REJECTION`]. So does a hook that is gone by
/// now: dispatch only sends a call while the agent has a hook, so the call
/// was meant to be judged, and whatever removed the hook since (its owner,
/// an unload, a new incarnation) cannot let it through unjudged. A call
/// made after the removal never comes here and runs as usual.
async fn run_pre_tool_call_hook(
    lua: &Lua,
    gate: &Rc<InflightGate>,
    run: PreToolHookRun,
) -> PreToolVerdict {
    let PreToolHookRun {
        agent_id,
        deadline,
        call,
        mut ctx,
    } = run;
    let failed = || PreToolVerdict::Reject(HOOK_FAILED_REJECTION.to_owned());
    let found = lua
        .app_data_mut::<crate::hook::AgentHooks>()
        .and_then(|mut hooks| hooks.lookup(lua, agent_id));
    let (handler, plugin, owner) = match found {
        None => {
            tracing::warn!(%agent_id, "pre-tool-call hook removed while a call waited for it, rejecting the call");
            return failed();
        }
        Some(Ok(found)) => found,
        Some(Err(error)) => {
            tracing::warn!(%agent_id, error = %strip_traceback(&error), "pre-tool-call hook unavailable");
            return failed();
        }
    };
    let mut cell = TaskCell::new(ctx.cancel.clone(), Some(deadline), None);
    cell.managed_turn = ctx.agent().and_then(|agent| agent.managed_turn.clone());
    cell.set_plugin_origin(Some((Arc::clone(&plugin), owner.generation())));
    cell.plugin_owner = Some(owner);
    let scope = TaskScope::new(lua, cell);
    let handle = Arc::clone(scope.handle());
    ctx.bind_origin(&handle);
    let args = match (json_to_lua(lua, &call), lua.create_userdata(*ctx)) {
        (Ok(call), Ok(ctx)) => (call, ctx),
        (Err(error), _) | (_, Err(error)) => {
            tracing::warn!(%agent_id, %plugin, error = %strip_traceback(&error), "pre-tool-call hook arguments failed");
            return failed();
        }
    };
    let answer = covered(
        Some(GateGuard::new(gate)),
        until_abandoned(
            run_scoped(lua, scope, handler.call_async::<LuaValue>(args)),
            &handle,
        ),
    )
    .await;
    let verdict = match answer {
        Ok(Ok(answer)) => pre_tool_verdict(lua, &answer),
        Ok(Err(error)) => Err(strip_traceback(&error)),
        Err(reason) => Err(reason.to_owned()),
    };
    verdict.unwrap_or_else(|error| {
        tracing::warn!(%agent_id, %plugin, tool = ?call.get("tool"), %error, "pre-tool-call hook failed, rejecting the call");
        failed()
    })
}

/// Runs the strategy {call} names as `fn(agent, ctx, opts)`, as the plugin
/// that registered it, in a task scope carrying the compaction's lease. The
/// outcome is read from the invocation, whatever the strategy returned.
async fn run_compaction_strategy(
    lua: &Lua,
    gate: &Rc<InflightGate>,
    call: CompactionCall,
) -> Result<CompactionReplacement, CompactionError> {
    let invocation = Arc::clone(&call.invocation);
    let agent_id = invocation.agent_id();
    let (handler, plugin) = crate::api::compaction::resolve_strategy(lua, agent_id, &call.strategy)
        .ok_or(CompactionError::NoStrategy)?;
    let (agent, mut ctx) = crate::api::agent::compaction_arguments(lua, &invocation)
        .map_err(CompactionError::Failed)?;
    let owner = crate::orchestration::plugin_authority(lua, Arc::clone(&plugin));
    let mut cell = TaskCell::new(invocation.cancel().clone(), None, None);
    cell.managed_turn = invocation.managed_turn().cloned();
    cell.set_plugin_origin(Some((Arc::clone(&plugin), owner.generation())));
    cell.plugin_owner = Some(owner);
    let scope = TaskScope::new(lua, cell);
    let handle = Arc::clone(scope.handle());
    ctx.bind_origin(&handle);
    let args = (|| {
        let opts = lua.create_table()?;
        opts.set("instructions", call.instructions.as_deref())?;
        opts.set("context_size", call.context_size)?;
        opts.set("context_window", call.context_window)?;
        opts.set("request_tokens", invocation.request_tokens())?;
        let agent = lua.create_userdata(agent)?;
        crate::api::compaction::raise_cancelled_as_table(lua, &agent)?;
        let ctx = lua.create_userdata(ctx)?;
        crate::api::compaction::raise_cancelled_for_methods(lua, &ctx, &[CTX_AGENT_METHOD])?;
        Ok::<_, mlua::Error>((agent, ctx, opts))
    })()
    .map_err(|error| CompactionError::Failed(strip_traceback(&error)))?;
    let answer = covered(
        Some(GateGuard::new(gate)),
        until_abandoned(
            run_scoped(lua, scope, handler.call_async::<()>(args)),
            &handle,
        ),
    )
    .await;
    let result = match answer {
        Ok(Ok(())) => invocation.take_replacement(),
        _ if invocation.is_invalidated() => Err(CompactionError::Cancelled),
        Ok(Err(error)) => Err(CompactionError::Failed(strategy_failure(&error))),
        Err(reason) => Err(CompactionError::Failed(reason.to_owned())),
    };
    if let Err(error) = &result {
        tracing::warn!(%agent_id, %plugin, strategy = %call.strategy, %error, "compaction strategy failed");
    }
    result
}

/// What a strategy raised, as the user reads it: mlua's error kind prefix
/// and the Lua stack trace say nothing the message does not.
fn strategy_failure(error: &mlua::Error) -> String {
    let message = strip_traceback(error);
    let message = message
        .strip_prefix(RUNTIME_ERROR_PREFIX)
        .unwrap_or(&message);
    message
        .split_once(LUA_TRACEBACK_MARKER)
        .map_or(message, |(message, _)| message)
        .to_owned()
}

fn pre_tool_verdict(lua: &Lua, answer: &LuaValue) -> Result<PreToolVerdict, String> {
    let table = match answer {
        LuaValue::Nil => return Ok(PreToolVerdict::Run),
        LuaValue::Table(table) => table,
        other => return Err(format!("hook returned a {}", other.type_name())),
    };
    let mut fields = table.pairs::<String, LuaValue>();
    let (key, value) = match (fields.next(), fields.next()) {
        (Some(field), None) => field.map_err(|error| error.to_string())?,
        _ => return Err("hook answer must have exactly one field".into()),
    };
    match (key.as_str(), value) {
        ("reject", LuaValue::String(text)) => Ok(PreToolVerdict::Reject(text.to_string_lossy())),
        ("abort", LuaValue::String(reason)) => Ok(PreToolVerdict::Abort(reason.to_string_lossy())),
        ("input", input @ LuaValue::Table(_)) => lua_to_json_strict(lua, &input)
            .map(PreToolVerdict::Replace)
            .map_err(|error| error.to_string()),
        (key, value) => Err(format!(
            "hook answered {key} = {}; expected reject, abort (strings) or input (table)",
            value.type_name()
        )),
    }
}

fn run_describe(
    lua: &Lua,
    plugins: &PluginMap,
    plugin: &str,
    tool: &str,
    dctx: &Value,
) -> Option<String> {
    let func: Function = {
        let plugins_ref = plugins.borrow();
        let key = plugins_ref
            .get(plugin)?
            .tools
            .get(tool)?
            .describe
            .as_ref()?;
        lua.registry_value(key).ok()?
    };
    let arg = match json_to_lua(lua, dctx) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(plugin, tool, error = %e, "describe dctx conversion failed");
            return None;
        }
    };
    // Runs inline on the dispatcher: without its own scope it executes under
    // whatever handle a parked coroutine left installed, and that task's
    // cancel/deadline would kill the callback (see TaskScope::detached).
    let _scope = TaskScope::detached(lua);
    match func.call::<String>(arg) {
        Ok(s) => Some(s),
        Err(e) => {
            tracing::warn!(plugin, tool, error = %e, "describe callback failed");
            None
        }
    }
}

/// Sends no `ToolSnapshot` on completion: the preview buf must stay live so
/// the UI keeps polling it until the handler's own `LiveToolBuf` takes over.
async fn run_tool_start(
    lua: &Lua,
    func: Function,
    tool: &str,
    input: Value,
    live: LiveCtx,
    mut ctx: Box<LuaCtx>,
) {
    let mut cell = TaskCell::new(ctx.cancel.clone(), None, Some(live));
    cell.delegated_tool = Some(ctx.delegated_tool());
    let scope = TaskScope::new(lua, cell);
    ctx.bind_origin(scope.handle());
    let run = async {
        let input_lua = json_to_lua(lua, &input)?;
        let ctx_ud = lua.create_userdata(*ctx)?;
        func.call_async::<LuaValue>((input_lua, ctx_ud)).await
    };
    if let Err(e) = scope.scope_future(run).await {
        tracing::warn!(tool, error = %e, "start callback failed");
    }
}

/// Two layers of deadline enforcement: the watchdog interrupt catches
/// tight CPU loops, the dispatch loop catches I/O waits.
#[allow(clippy::too_many_arguments)]
async fn run_tool_call(
    lua: Lua,
    plugin: Arc<str>,
    tool: Arc<str>,
    generation: u64,
    input: Value,
    mut ctx: Box<LuaCtx>,
    worker_cancel: CancelToken,
    live: Option<LiveCtx>,
    live_tasks: LiveTasks,
    warm_tools: WarmTools,
    plugins: PluginMap,
    shutdown: Arc<AtomicBool>,
) -> ToolCallReply {
    let handler: Function = {
        let plugins_ref = plugins.borrow();
        let Some(owner) = plugins_ref.get(&*plugin) else {
            return ToolCallReply::err(format!("plugin not loaded: {plugin}"));
        };
        let Some(tool_keys) = owner.tools.get(&*tool) else {
            return ToolCallReply::err(format!("tool not found: {tool}"));
        };
        if tool_keys.generation != generation {
            return ToolCallReply::err(format!("tool binding changed: {tool}"));
        }
        match lua.registry_value(&tool_keys.handler) {
            Ok(handler) => handler,
            Err(e) => return ToolCallReply::err(strip_traceback(&e)),
        }
    };
    if shutdown.load(Ordering::Acquire) {
        return ToolCallReply::err("plugin host shutting down");
    }

    let (finish_tx, finish_rx) = flume::bounded::<ToolCallReply>(1);
    ctx.finish_tx = Some(finish_tx);
    let cancel = ctx.cancel.clone();

    let input_lua = match json_to_lua(&lua, &input) {
        Ok(v) => v,
        Err(e) => return ToolCallReply::err(strip_traceback(&e)),
    };
    let Some(agent) = ctx.agent() else {
        return ToolCallReply::err("tool handler context required");
    };
    let output_limits = OutputLimits::from_config(&agent.config);
    let live_sink = ctx.agent().and_then(|agent| agent.live_sink.clone());
    let managed_turn = ctx.agent().and_then(|agent| agent.managed_turn.clone());
    let live_id = live.as_ref().map(|l| l.tool_use_id.clone());
    let mut cell = TaskCell::new(cancel.clone(), None, live);
    *cell.deadline.get_mut() = agent.deadline.clone();
    cell.worker_cancel = Some(worker_cancel);
    cell.call = ctx.agent().and_then(|agent| agent.call.clone());
    cell.delegated_tool = Some(ctx.delegated_tool());
    cell.live_sink = live_sink;
    cell.managed_turn = managed_turn;
    let owner = crate::orchestration::plugin_authority(&lua, plugin.clone());
    cell.set_plugin_origin(Some((plugin.clone(), owner.generation())));
    cell.plugin_owner = Some(owner);
    let scope = TaskScope::new(&lua, cell);
    let handle = Arc::clone(scope.handle());
    ctx.bind_origin(&handle);
    let ctx_ud = match lua.create_userdata(*ctx) {
        Ok(u) => u,
        Err(e) => return ToolCallReply::err(strip_traceback(&e)),
    };

    let async_thread = handler.call_async::<LuaValue>((input_lua, ctx_ud));
    if let Some(id) = &live_id {
        live_tasks
            .borrow_mut()
            .insert(id.clone(), Arc::clone(&handle));
    }

    let call_future = scope.scope_future(async {
        let result = until_abandoned(async_thread, &handle)
            .await
            .unwrap_or_else(|msg| Err(mlua::Error::runtime(msg)));
        lock_cell(&handle).mutations_open = false;
        match result {
            Ok(LuaValue::Nil) => {
                let (live, sink) = {
                    let cell = lock_cell(&handle);
                    (cell.live.clone(), cell.live_sink.clone())
                };
                if let Some(buf) = resolve_root_buf(&handle) {
                    if let Some(live) = live {
                        let _ = live.event_tx.send(makima_agent::AgentEvent::LiveToolBuf {
                            id: live.tool_use_id.clone(),
                            body: Arc::clone(&buf),
                        });
                    }
                    if let Some(sink) = sink {
                        let _ = sink.send(ToolLive::Buf(buf));
                    }
                }
                dispatch_async(&lua, Arc::clone(&handle), &plugin, &tool, finish_rx).await
            }
            Ok(val) => {
                if cancel.is_cancelled()
                    && let Ok(reply) = finish_rx.try_recv()
                    && reply.has_output_limits()
                {
                    return reply;
                }
                if let Some(buf) = crate::api::ui::buf::buf_from_reply(&val) {
                    lock_cell(&handle).root_buf = Some(buf);
                }
                ToolCallReply::from_lua_value_with_limits(&lua, &val, output_limits)
            }
            // Bound before the `and_then` so the guard drops before the
            // hooks run: they lock the same cell.
            Err(e) => {
                let kill = lock_cell(&handle).doomed(Instant::now());
                match kill.and_then(|reason| cancel_hook_reply(&lua, &handle, &finish_rx, reason)) {
                    // The reply wins, but a doom-window error is still the
                    // only trace of a plugin bug that raised on its way out.
                    Some(reply) => {
                        tracing::debug!(%tool, error = %strip_traceback(&e), "handler error superseded by cancel hook reply");
                        reply
                    }
                    None => ToolCallReply::err(strip_traceback(&e)),
                }
            }
        }
    });

    let mut reply = call_future.await;
    drain_mutations(&handle).await;
    reply.deadline = lock_cell(&handle).effective_deadline();
    if let Some(id) = &live_id {
        live_tasks.borrow_mut().remove(id);
        // Best-effort cache: any tool with a root buf can serve clicks.
        // Warming a tool the UI never watches is harmless because its
        // clicks arrive as restore requests, which evict the entry.
        if let Some(root) = resolve_root_buf(&handle) {
            // A fresh cell, because the original's cancel token and
            // deadline are stale: the watchdog interrupt would use them to
            // kill warm clicks.
            let mut cell = TaskCell::new(CancelToken::none(), None, None);
            cell.root_buf = Some(root);
            let mut warm = warm_tools.borrow_mut();
            warm.push_back(WarmTool {
                id: id.clone(),
                handle: Arc::new(Mutex::new(cell)),
                _claim: scope.bufs_claim(),
            });
            if warm.len() > WARM_TOOL_CAP {
                warm.pop_front();
            }
        }
    }
    drop(scope);
    reply
}

pub(crate) struct LuaThread {
    pub tx: flume::Sender<Request>,
    pub prio_tx: flume::Sender<Request>,
    pub command_generations: Arc<Mutex<CommandGenerationMap>>,
    pub command_arguments: crate::coalesced_latest::CoalescedLatest<CommandArgumentRequest>,
    pub command_argument_lifecycle:
        crate::coalesced_latest::CoalescedLatest<CommandArgumentLifecycleRequest>,
    pub splash_frames: crate::coalesced_latest::CoalescedLatest<SplashFrameRequest>,
    pub join: Option<JoinHandle<()>>,
    pub shutdown: Arc<AtomicBool>,
    pub keymap_reader: KeymapReader,
    pub hint_reader: crate::api::util::command::HintReader,
    pub status_content_reader: crate::api::util::command::StatusContentReader,
    pub ui_action_rx: flume::Receiver<UiAction>,
    pub modes: Arc<makima_agent::ModeRegistry>,
    pub session_options: makima_agent::session_coordinator::SessionOptionCatalog,
}

/// Pulls one `splash.render` frame. The shared Lua keeps the last task's
/// handle in app_data, so the slot call runs under a fresh scope: a stale
/// cancelled handle (a turn reset mid-flight) cannot kill the render, while
/// a short deadline prevents the synchronous callback monopolizing the Lua
/// dispatcher. Splash rendering needs no task cleanup, so it uses a much
/// shorter kill grace than handlers.
async fn splash_frame(
    lua: &Lua,
    width: u16,
    height: u16,
    elapsed_secs: f32,
    fade: f32,
) -> SplashPull {
    let args = mlua::MultiValue::from_vec(vec![
        LuaValue::Integer(width as i64),
        LuaValue::Integer(height as i64),
        LuaValue::Number(elapsed_secs as f64),
        LuaValue::Number(fade as f64),
    ]);
    let started = Instant::now();
    let cell = TaskCell::new(
        CancelToken::none(),
        Some(started + SPLASH_RENDER_DEADLINE),
        None,
    )
    .with_kill_grace(SPLASH_RENDER_KILL_GRACE);
    let scope = TaskScope::new(lua, cell);
    let pull = match crate::api::slot::invoke_slot_from_host(lua, "splash.render", args).await {
        // A starved Lua thread overruns the wall-clock budget as surely as a
        // slow renderer does, so a deadline kill says nothing about the
        // renderer. `Missing` would suppress the splash until it is next shown.
        Err(e) if e.to_string().contains(INTERRUPT_DEADLINE_MSG) => {
            tracing::debug!(error = %e, elapsed = ?started.elapsed(), "splash.render overran its deadline");
            SplashPull::Unknown
        }
        Err(e) => {
            tracing::warn!(error = %e, "splash.render failed");
            SplashPull::Missing
        }
        Ok(mv) => match mv.into_iter().next() {
            None | Some(LuaValue::Nil) => SplashPull::Missing,
            Some(v) => match crate::splash::frame_from_lua(v, width, height) {
                Ok(f) => SplashPull::Frame(f),
                Err(e) => {
                    tracing::warn!(error = %e, "splash.render bad frame");
                    SplashPull::Missing
                }
            },
        },
    };
    drop(scope);
    if let Some(mut perf) = lua.app_data_mut::<crate::splash::PerfInfo>() {
        perf.record_render(started.elapsed());
    }
    pull
}

pub struct SpawnConfig {
    pub command_registry: CommandRegistry,
    pub modes: Arc<makima_agent::ModeRegistry>,
    pub session_options: makima_agent::session_coordinator::SessionOptionCatalog,
    pub bundled_dirs: &'static [&'static Dir<'static>],
    pub jit: bool,
    pub plugin_rules: Arc<PluginRuleStore>,
    pub state_dir: Option<PathBuf>,
    pub fs: Arc<dyn FsBackend>,
    pub session_provider_preparer: Option<crate::api::agent::SessionProviderPreparer>,
    pub orchestration_services: crate::orchestration::OrchestrationServicesSlot,
}

/// Lua lives on its own OS thread (no Send needed). `smol::block_on`
/// drives async, load/clear requests wait for in-flight tools.
pub fn spawn(registry: Arc<ToolRegistry>, config: SpawnConfig) -> Result<LuaThread, PluginError> {
    let SpawnConfig {
        command_registry,
        modes,
        session_options,
        bundled_dirs,
        jit,
        plugin_rules,
        state_dir,
        fs,
        session_provider_preparer,
        orchestration_services,
    } = config;
    let (tx, rx) = flume::unbounded::<Request>();
    let (prio_tx, prio_rx) = flume::unbounded::<Request>();
    let command_arguments = {
        let tx = tx.clone();
        crate::coalesced_latest::CoalescedLatest::new(move |work| {
            tx.send(Request::CollectCommandArgumentItems(work)).is_ok()
        })
    };
    let command_argument_lifecycle = {
        let tx = tx.clone();
        crate::coalesced_latest::CoalescedLatest::with_supersede(
            move |work| tx.send(Request::CommandArgumentLifecycle(work)).is_ok(),
            lifecycle_superseded,
        )
    };
    let splash_frames = {
        let prio_tx = prio_tx.clone();
        crate::coalesced_latest::CoalescedLatest::new(move |work| {
            prio_tx.send(Request::SplashFrame(work)).is_ok()
        })
    };
    let tx_clone = tx.clone();
    let (reactivation_tx, reactivation_rx) = flume::bounded(0);
    let reactivator: Arc<dyn AgentReactivator> =
        Arc::new(move |manager, agent_id| -> BoxFuture<'static, _> {
            let tx = reactivation_tx.clone();
            Box::pin(async move {
                let unavailable = || WakeError::ReactivatorUnavailable(agent_id);
                let (reply, result) = flume::bounded(1);
                tx.send_async(Request::ReactivateAgent {
                    manager,
                    agent_id,
                    reply,
                })
                .await
                .map_err(|_| unavailable())?;
                result.recv_async().await.map_err(|_| unavailable())?
            })
        });
    let shutdown: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
    let shutdown_thread = Arc::clone(&shutdown);
    let modes_thread = Arc::clone(&modes);
    let (init_tx, init_rx) = flume::bounded::<Result<(), PluginError>>(1);
    let (ui_action_tx, ui_action_rx) = flume::unbounded::<UiAction>();
    let (keymap_writer, keymap_reader) = KeymapWriter::new();
    let (hint_writer, hint_reader) = HintWriter::new();
    let (status_content_writer, status_content_reader) = StatusContentWriter::new();
    let command_generations = Arc::new(Mutex::new(CommandGenerationMap::new()));
    let runtime_command_arguments = command_arguments.clone();
    let runtime_command_argument_lifecycle = command_argument_lifecycle.clone();
    let runtime_session_options = session_options.clone();

    let runtime_command_generations = Arc::clone(&command_generations);
    let handle = thread::Builder::new()
        .name("makima-lua".to_owned())
        .spawn(move || {
            let mut rt = match LuaRuntime::new(
                registry,
                modes_thread,
                tx_clone,
                shutdown_thread,
                bundled_dirs,
                Some(ui_action_tx),
                command_registry,
                runtime_command_generations,
                runtime_command_arguments,
                runtime_command_argument_lifecycle,
                keymap_writer,
                hint_writer,
                status_content_writer,
                jit,
                plugin_rules,
                runtime_session_options,
                state_dir,
                fs,
            ) {
                Ok(r) => {
                    if let Some(services) = &orchestration_services.0 {
                        services.set_reactivator(reactivator.clone());
                    }
                    r.lua.set_app_data(orchestration_services);
                    if let Some(prepare) = session_provider_preparer {
                        r.lua.set_app_data(prepare);
                    }
                    let _ = init_tx.send(Ok(()));
                    r
                }
                Err(e) => {
                    let _ = init_tx.send(Err(e));
                    return;
                }
            };

            let ex = Rc::new(smol::LocalExecutor::new());
            {
                let lua = rt.lua.clone();
                ex.spawn(async move {
                    let mut event_buf = Vec::new();
                    loop {
                        with_jobs(&lua, |store| {
                            store.drain_plugin_events(&mut event_buf);
                        });
                        if !event_buf.is_empty() {
                            let scope = TaskScope::delivery(&lua);
                            for (job_id, event) in event_buf.drain(..) {
                                if let Err(e) = deliver_job_event(&lua, job_id, &event) {
                                    tracing::warn!(
                                        error = %strip_traceback(&e),
                                        "plugin job callback failed"
                                    );
                                }
                            }
                            drop(scope);
                        }
                        smol::Timer::after(DISPATCH_POLL_INTERVAL).await;
                    }
                })
                .detach();
            }
            let gate = Rc::new(InflightGate::new(rt.lua.clone()));
            let callbacks = Rc::new(InflightGate::new(rt.lua.clone()));
            let mutable_gate = Rc::new(InflightGate::new(rt.lua.clone()));
            let mutable_cancels = Rc::new(CancelMap::<Arc<str>>::new());
            let tool_calls = Rc::new(InflightGate::new(rt.lua.clone()));
            let tool_cancels = Rc::new(CancelMap::<Arc<str>>::new());
            let restores = Rc::new(RestoreTracker::default());
            let spawn_rx = rt
                .lua
                .app_data_ref::<SpawnQueue>()
                .expect("spawn queue installed at init")
                .rx
                .clone();
            let defer_rx = rt
                .lua
                .app_data_ref::<DeferQueue>()
                .expect("defer queue installed at init")
                .rx
                .clone();
            let timer_wake_rx = timer::wake_rx(&rt.lua);

            let mut codegen_armed = false;

            smol::block_on(ex.run(async {
                loop {
                    while let Ok(task) = spawn_rx.try_recv() {
                        spawn_async_task(&rt.lua, &ex, &gate, &callbacks, task);
                    }
                    while let Ok(cb) = defer_rx.try_recv() {
                        spawn_deferred_callback(&rt.lua, &ex, &gate, cb);
                    }
                    // Biased: user-initiated requests (commands, keybinds) jump
                    // ahead of bulk work like session restores so the UI stays
                    // snappy, and queued `makima.async.run` tasks jump ahead of
                    // plain requests. Timer fires lose to anything queued: a late
                    // fire is a refresh, not a request.
                    let timer_deadline = timer::next_deadline(&rt.lua);
                    let next = smol::future::or(
                        async { prio_rx.recv_async().await.map(Some) },
                        smol::future::or(
                            async {
                                let task = spawn_rx.recv_async().await?;
                                spawn_async_task(&rt.lua, &ex, &gate, &callbacks, task);
                                Ok(None)
                            },
                            smol::future::or(
                                async {
                                    let cb = defer_rx.recv_async().await?;
                                    spawn_deferred_callback(&rt.lua, &ex, &gate, cb);
                                    Ok(None)
                                },
                                smol::future::or(
                                    smol::future::or(
                                        async { rx.recv_async().await.map(Some) },
                                        async { reactivation_rx.recv_async().await.map(Some) },
                                    ),
                                    async {
                                        if codegen_armed && rt.codegen_step() {
                                            return Ok(None);
                                        }
                                        // A task may register a timer with a
                                        // deadline earlier than the one being
                                        // slept on; `set` pokes the wake channel
                                        // so the loop re-picks without the delay.
                                        if let Some(deadline) = timer_deadline {
                                            let _ = futures_lite::future::or(
                                                async { smol::Timer::at(deadline).await; },
                                                async {
                                                    let _ =
                                                        timer_wake_rx.recv_async().await;
                                                },
                                            )
                                            .await;
                                        } else {
                                            let _ = timer_wake_rx.recv_async().await;
                                        }
                                        for task in timer::due_tasks(&rt.lua) {
                                            spawn_async_task(&rt.lua, &ex, &gate, &callbacks, task);
                                        }
                                        Ok(None)
                                    },
                                ),
                            ),
                        ),
                    )
                    .await;
                    let msg = match next {
                        Ok(Some(m)) => m,
                        Ok(None) => {
                            smol::future::yield_now().await;
                            continue;
                        }
                        Err(_) => break,
                    };
                    match msg {
                        Request::Shutdown => break,
                        Request::WarmJit => codegen_armed = true,
                        Request::NotifyStateRestored(target) => {
                            let manager = target.manager();
                            let journal = manager.journal();
                            crate::api::state::observe(&rt.lua, &journal, &target);
                            journal.notify_state_transition(makima_agent::state::StateChangeReason::Resume);
                            let lua = rt.lua.clone();
                            let callback = GateGuard::new(&callbacks);
                            ex.spawn(async move {
                                let _callback = callback;
                                run_detached(&lua, crate::api::agent::wake_restored_children(&lua, target)).await;
                            }).detach();
                        }
                        Request::ReactivateAgent { manager, agent_id, reply } => {
                            let lua = rt.lua.clone();
                            let callback = GateGuard::new(&callbacks);
                            ex.spawn(async move {
                                let _callback = callback;
                                let result = run_detached(
                                    &lua,
                                    crate::api::agent::reactivate_agent(&lua, manager, agent_id),
                                ).await;
                                let _ = reply.send(result);
                            }).detach();
                        }
                        Request::StateChanged { target, event } => {
                            if let Err(error) = crate::api::state::dispatch(&rt.lua, target, event) {
                                tracing::warn!(%error, "state notification failed");
                            }
                        }
                        Request::InstallOrchestrationServices(services) => {
                            if let Some(services) = &services.0 {
                                services.set_reactivator(reactivator.clone());
                            }
                            rt.lua.set_app_data(services);
                            if let Ok(Some(target)) = crate::orchestration::resolve_target(&rt.lua, None) {
                                crate::api::state::observe(&rt.lua, &target.target.manager().journal(), &target.target);
                                let lua = rt.lua.clone();
                                let callback = GateGuard::new(&callbacks);
                                ex.spawn(async move {
                                    let _callback = callback;
                                    run_detached(&lua, crate::api::agent::wake_restored_children(&lua, target.target)).await;
                                }).detach();
                            }
                        }
                        Request::IgnoreProject => {
                            rt.lua.set_app_data(crate::api::env::NoProject);
                        }
                        Request::SaveNoPreferences => {
                            rt.lua.set_app_data(crate::api::session::NoPreferences);
                        }
                        Request::InstallSessionSnapshot { provider } => {
                            rt.lua
                                .set_app_data(crate::api::session::SessionSnapshotSlot(provider));
                        }
                        Request::LoadSource {
                            name,
                            source,
                            plugin_dir,
                            permissions,
                            opts,
                            reply,
                        } => {
                            mutable_cancels.remove(&name);
                            mutable_gate.drain().await;
                            drain_barrier(&rt.lua, &ex, &gate, &callbacks, &spawn_rx).await;
                            let res = rt
                                .load_source(
                                    (Arc::clone(&name), &name),
                                    &source,
                                    plugin_dir,
                                    &permissions,
                                    opts,
                                    None,
                                )
                                .await;
                            let _ = reply.send(res);
                        }
                        Request::CallTool {
                            plugin,
                            tool,
                            generation,
                            input,
                            mut ctx,
                            reply,
                            live,
                            nested,
                        } => {
                            let lua = rt.lua.clone();
                            let plugins = Rc::clone(&rt.plugins);
                            let live_tasks = Rc::clone(&rt.live_tasks);
                            let warm_tools = Rc::clone(&rt.warm_tools);
                            let shutdown_ref = Arc::clone(&rt.shutdown);
                            let g = Rc::clone(&gate);
                            let deadline = ctx.agent().map(|agent| agent.deadline.clone()).unwrap_or_default();
                            let worker_cancel = ctx.cancel.clone();
                            let (trigger, cancel) = ctx.cancel.child();
                            ctx.cancel = cancel.clone();
                            let cancels = Rc::clone(&tool_cancels);
                            let cancel_key = plugin.clone();
                            let registration = cancels.insert(cancel_key.clone(), trigger);
                            let call_slot = GateGuard::new(&tool_calls);
                            let nested_slot = retain_nested_slot(&g, nested);
                            ex.spawn(async move {
                                let _call_slot = call_slot;
                                let slot = if nested {
                                    nested_slot
                                } else {
                                    match g.acquire_before_abandoned(&cancel, &deadline).await {
                                        Ok(guard) => Some(guard),
                                        Err(msg) => {
                                            let _ = reply.send(ToolCallReply::err(msg));
                                            cancels.retire(&cancel_key, registration);
                                            return;
                                        }
                                    }
                                };
                                let res = covered(
                                    slot,
                                    run_tool_call(
                                        lua.clone(),
                                        plugin,
                                        tool,
                                        generation,
                                        input,
                                        ctx,
                                        worker_cancel,
                                        live,
                                        live_tasks,
                                        warm_tools,
                                        plugins,
                                        shutdown_ref,
                                    ),
                                )
                                .await;
                                let _ = reply.send(res);
                                cancels.retire(&cancel_key, registration);
                            })
                            .detach();
                        }
                        Request::ToolLifecycle { plugin, tool, generation, root, trigger, reply } => {
                            if reply.is_disconnected() { continue; }
                            let result = rt.tool_lifecycle(plugin, &tool, generation, root, trigger);
                            let _ = reply.send(result);
                        }
                        Request::ClearPlugin { plugin, reply } => {
                            rt.drain_tool_lifecycles(&plugin);
                            mutable_cancels.remove(&plugin);
                            mutable_gate.drain().await;
                            crate::orchestration::revoke_plugin(&rt.lua, &plugin);
                            drain_barrier(&rt.lua, &ex, &gate, &callbacks, &spawn_rx).await;
                            let result = rt.clear_plugin(&plugin).await;
                            let _ = reply.send(result);
                        }
                        Request::DropCommandKeys { plugin } => {
                            let entries = rt
                                .lua
                                .app_data_mut::<crate::api::util::command::RetiredCommandHandlerMap>()
                                .and_then(|mut retired| {
                                    retired
                                        .iter()
                                        .position(|(owner, _)| owner == &plugin)
                                        .map(|index| retired.remove(index).1)
                                })
                                .unwrap_or_default();
                            release_keys(
                                &rt.lua,
                                entries.into_values().flat_map(CommandEntry::into_keys),
                            );
                        }
                        #[cfg(feature = "test-support")]
                        Request::TestPause { ready, release } => {
                            let _ = ready.send(());
                            let _ = release.recv_async().await;
                        }
                        #[cfg(feature = "test-support")]
                        Request::TestBarrier { reply } => {
                            let _ = reply.send(());
                        }
                        #[cfg(feature = "test-support")]
                        Request::TestDrainTasks { reply } => {
                            mutable_gate.drain().await;
                            while !spawn_rx.is_empty() || callbacks.count.get() > 0 {
                                drain_barrier(&rt.lua, &ex, &gate, &callbacks, &spawn_rx).await;
                                callbacks.drain().await;
                            }
                            let _ = reply.send(());
                        }
                        #[cfg(feature = "test-support")]
                        Request::TestCollectGarbage { reply } => {
                            let result = rt.lua.gc_collect().and_then(|()| rt.lua.gc_collect());
                            let _ = reply.send(result);
                        }
                        Request::ExecuteCommand {
                            plugin,
                            command,
                            generation,
                            invocation,
                            completion,
                        } => {
                            let handler_fn = resolve_command_handler(
                                &rt.lua,
                                &plugin,
                                &command,
                                generation,
                            );
                            if let Some(func) = handler_fn {
                                let target = crate::orchestration::resolve_target(&rt.lua, Some(&invocation));
                                let pinned = target.as_ref().ok().cloned().flatten();
                                let incarnation = invocation
                                    .admission_context::<crate::orchestration::PinnedCommandTarget>()
                                    .map(|target| Ok(target.incarnation()))
                                    .or_else(|| pinned.as_ref().map(|target| {
                                        target.target.incarnation().map_err(|error| error.to_string())
                                    }));
                                let owner = crate::orchestration::plugin_authority(&rt.lua, plugin.clone());
                                let lua = rt.lua.clone();
                                ex.spawn(async move {
                                    let options_invocation = invocation.clone();
                                    let run = async {
                                        bind_plugin_owner(&lua, plugin.clone(), owner)?;
                                        let opts = lua.create_table()?;
                                        set_lua_command_options(&lua, &opts, &options_invocation)?;
                                        let ctx = target
                                            .map_err(mlua::Error::runtime)?
                                            .map(|target| LuaCtx::trusted_context_with_incarnation(
                                                &lua, target, plugin.clone(),
                                                incarnation.unwrap_or_else(|| Err(AgentApiError::InvocationExpired.into())),
                                            ));
                                        func.call_async::<()>((opts, ctx)).await
                                    };
                                    let result = run_command_scoped(&lua, invocation, pinned, run)
                                        .await
                                        .map_err(|error| error.to_string());
                                    if let Err(error) = &result {
                                        tracing::warn!(plugin = %plugin, command = %command, error, "command handler failed");
                                    }
                                    let _ = completion.send(result);
                                })
                                .detach();
                            } else {
                                tracing::warn!(plugin = %plugin, command = %command, "{COMMAND_HANDLER_UNAVAILABLE}");
                                let _ = completion.send(Err(COMMAND_HANDLER_UNAVAILABLE.to_owned()));
                            }
                        }
                        Request::ComputeHeader {
                            plugin,
                            tool,
                            input,
                            reply,
                        } => {
                            let res =
                                compute_header(&rt.lua, &rt.plugins, &plugin, &tool, input).await;
                            let _ = reply.send(res);
                        }
                        Request::ComputePermissionScopes {
                            plugin,
                            tool,
                            input,
                            session_id,
                            reply,
                        } => {
                            let res = rt
                                .compute_permission_scopes(&plugin, &tool, input, session_id)
                                .await;
                            let _ = reply.send(res);
                        }
                        Request::MutablePath {
                            plugin,
                            tool,
                            generation,
                            input,
                            cwd,
                            session,
                            cancel,
                            deadline,
                            reply,
                        } => {
                            let lua = rt.lua.clone();
                            let plugins = Rc::clone(&rt.plugins);
                            let gate = Rc::clone(&mutable_gate);
                            let slot = GateGuard::new(&mutable_gate);
                            let cancels = Rc::clone(&mutable_cancels);
                            let (trigger, cancel) = cancel.child();
                            let registration = cancels.insert(plugin.clone(), trigger);
                            ex.spawn(async move {
                                let _slot = slot;
                                let result = compute_mutable_path(
                                    &lua, &plugins, &gate, &plugin, &tool, generation,
                                    input, cwd, session, cancel, deadline,
                                    async { smol::Timer::at(deadline).await; },
                                ).await;
                                cancels.retire(&plugin, registration);
                                let _ = reply.send(result);
                            }).detach();
                        }
                        Request::RunHook { run, reply } => {
                            // Spawned rather than awaited: a layer may park,
                            // and every other session is waiting on this
                            // request loop.
                            let lua = rt.lua.clone();
                            let plugins = Rc::clone(&rt.plugins);
                            let gate = Rc::clone(&gate);
                            ex.spawn(async move {
                                let verdict = run_hook(&lua, &plugins, &gate, run).await;
                                let _ = reply.send(verdict);
                            })
                            .detach();
                        }
                        Request::RunPreToolCallHook { run, reply } => {
                            let lua = rt.lua.clone();
                            let gate = Rc::clone(&gate);
                            ex.spawn(async move {
                                let verdict = run_pre_tool_call_hook(&lua, &gate, run).await;
                                let _ = reply.send(verdict);
                            })
                            .detach();
                        }
                        Request::ResolveCompaction { agent, name, reply } => {
                            let resolved =
                                crate::api::compaction::resolve_strategy(&rt.lua, agent, &name)
                                    .is_some();
                            let _ = reply.send(resolved);
                        }
                        Request::RunCompaction { call, reply } => {
                            let lua = rt.lua.clone();
                            let gate = Rc::clone(&gate);
                            ex.spawn(async move {
                                let result = run_compaction_strategy(&lua, &gate, call).await;
                                let _ = reply.send(result);
                            })
                            .detach();
                        }
                        Request::RunInitLua {
                            source,
                            source_name,
                            owner,
                            plugin_dir,
                            reply,
                        } => {
                            mutable_cancels.cancel_all();
                            mutable_gate.drain().await;
                            drain_barrier(&rt.lua, &ex, &gate, &callbacks, &spawn_rx).await;
                            let res = rt
                                .run_init_lua(&source, &source_name, Arc::clone(&owner), plugin_dir)
                                .await;
                            let _ = reply.send(res);
                        }
                        Request::CollectPromptSlots { reply } => {
                            let slots = rt.collect_prompt_slots().await;
                            let _ = reply.send(slots);
                        }
                        Request::SetClockFormat(format) => {
                            rt.lua.set_app_data(format);
                        }
                        Request::SetShell(shell) => {
                            rt.lua.set_app_data(shell);
                        }
                        Request::CollectPluginOptions { reply } => {
                            let _ = reply.send(collect_plugin_options(&rt.lua));
                        }
                        Request::BuildProviderRegistry { timeouts, reply } => {
                            let registry = Arc::new(crate::provider::build_registry(
                                &rt.lua, &rt.tx, timeouts,
                            ));
                            rt.lua.set_app_data(Arc::clone(&registry));
                            let _ = reply.send(registry);
                        }
                        Request::Provider { job, cancel } => {
                            let lua = rt.lua.clone();
                            ex.spawn(async move {
                                let scope =
                                    TaskScope::new(&lua, TaskCell::new(cancel.clone(), None, None));
                                let _ = run_scoped(&lua, scope, cancel.race(job(lua.clone()))).await;
                            })
                            .detach();
                        }
                        Request::RestoreToolAsync { item, event_tx } => {
                            spawn_restore(&ex, &gate, &restores, &rt, item, event_tx);
                        }
                        Request::RestoreComplete { on_idle } => {
                            restores.complete(on_idle);
                        }
                        Request::ClickTool {
                            tool_use_id,
                            row,
                            fallback,
                        } => {
                            let handle = rt
                                .live_tasks
                                .borrow()
                                .get(&tool_use_id)
                                .map(Arc::clone)
                                .or_else(|| {
                                    rt.warm_tools
                                        .borrow()
                                        .iter()
                                        .find(|w| w.id == tool_use_id)
                                        .map(|w| Arc::clone(&w.handle))
                                });
                            let func = handle
                                .as_ref()
                                .and_then(resolve_root_buf)
                                .and_then(|root| crate::api::ui::buf::click_fn(&root));
                            let (Some(handle), Some(func)) = (handle, func) else {
                                // No handle, or a buf without a click handler
                                // (some plugins wire clicks only in restore):
                                // either way the fallback restore serves it.
                                if let Some(fb) = fallback {
                                    spawn_restore(
                                        &ex, &gate, &restores, &rt, fb.item, fb.event_tx,
                                    );
                                } else {
                                    tracing::debug!(tool_use_id, "unhandled click ignored");
                                }
                                continue;
                            };
                            let lua = rt.lua.clone();
                            let g = Rc::clone(&gate);
                            let arg = match rt.lua.create_table() {
                                Ok(t) => {
                                    let _ = t.set("row", row);
                                    LuaValue::Table(t)
                                }
                                Err(_) => LuaValue::Nil,
                            };
                            ex.spawn(async move {
                                let slot = Some(g.acquire().await);
                                let call = covered(
                                    slot,
                                    ScopedFuture::new(lua.clone(), handle, func.call_async::<()>(arg)),
                                );
                                if let Err(e) = call.await {
                                    tracing::warn!(tool_use_id, error = %e, "live click failed");
                                }
                            })
                            .detach();
                        }
                        Request::ClickRegion { id } => {
                            let func = rt
                                .lua
                                .app_data_ref::<ClickRegions>()
                                .and_then(|regions| regions.function(&rt.lua, id));
                            if let Some(func) = func {
                                let handle = TaskCell::new(CancelToken::none(), None, None)
                                    .into_handle();
                                let lua = rt.lua.clone();
                                let g = Rc::clone(&gate);
                                ex.spawn(async move {
                                    let slot = Some(g.acquire().await);
                                    let call = covered(
                                        slot,
                                        ScopedFuture::new(
                                            lua.clone(),
                                            handle,
                                            func.call_async::<()>(()),
                                        ),
                                    );
                                    if let Err(e) = call.await {
                                        tracing::warn!(id, error = %e, "status click failed");
                                    }
                                })
                                .detach();
                            }
                        }
                        Request::ObserveAgents(manager) => {
                            crate::agent_autocmd::observe(&rt.lua, &manager);
                            if let Ok(root) = manager.root() {
                                crate::api::state::observe(&rt.lua, &manager.journal(), &root);
                            }
                        }
                        Request::FireAutocmd { event, data, agent } => {
                            if event == crate::agent_autocmd::AGENT_CLOSED_EVENT
                                && let Some(agent) = &agent
                            {
                                if let Some(mut hooks) = rt.lua.app_data_mut::<crate::hook::AgentHooks>() {
                                    hooks.set(&rt.lua, agent.id(), None);
                                }
                                let changed = rt.lua.app_data_mut::<StatusContentStore>()
                                    .is_some_and(|mut store| store.clear_root(agent.id()));
                                if changed {
                                    crate::api::ui::publish_status_content_snapshot(&rt.lua);
                                }
                            }
                            dispatch_host_autocmd(&rt.lua, &event, &data, agent.as_ref());
                            let root = agent.as_ref().is_none_or(|agent| {
                                agent.snapshot().is_ok_and(|node| node.parent_id.is_none())
                            });
                            if root && event == crate::agent_autocmd::TURN_END_EVENT {
                                rt.lua.gc_collect().ok();
                            }
                        }
                        Request::SplashFrame(work) => {
                            rt.codegen_budgeted();
                            let request = work.value();
                            let pull = splash_frame(
                                &rt.lua,
                                request.width,
                                request.height,
                                request.elapsed_secs,
                                request.fade,
                            )
                            .await;
                            // Unknown drops the reply unanswered, which the
                            // puller reads as "retry", like a superseded pull.
                            work.finish(|request| {
                                let frame = match pull {
                                    SplashPull::Frame(frame) => Some(frame),
                                    SplashPull::Missing => None,
                                    SplashPull::Unknown => return,
                                };
                                let _ = request.reply.send(frame);
                            });
                        }
                        Request::SetVersion { current, latest } => {
                            if let Some(mut info) = rt.lua.app_data_mut::<crate::splash::VersionInfo>() {
                                info.current = current;
                                info.latest = latest;
                            }
                        }
                        Request::ProviderUsageChanged {
                            snapshot,
                            invalidation,
                        } => {
                            crate::api::usage::publish(&rt.lua, snapshot);
                            if let Some(invalidation) = invalidation
                                && let Some(tx) = rt.ui_action_tx.as_ref()
                            {
                                let usage_has_content = rt
                                    .lua
                                    .app_data_ref::<crate::api::ui::StatusContentStore>()
                                    .map(|store| store.has_plugin_content("usage"))
                                    .unwrap_or(false);
                                if !usage_has_content {
                                    let generation = rt
                                        .lua
                                        .app_data_ref::<StatusContentWriter>()
                                        .map(|writer| writer.generation())
                                        .unwrap_or_default();
                                    let _ = tx.try_send(UiAction::ProviderUsageAck(
                                        crate::ProviderUsageAck {
                                            invalidation,
                                            status_generation: generation,
                                        },
                                    ));
                                }
                            }
                        }
                        Request::Describe {
                            plugin,
                            tool,
                            dctx,
                            reply,
                        } => {
                            let _ = reply
                                .send(run_describe(&rt.lua, &rt.plugins, &plugin, &tool, &dctx));
                        }
                        Request::StartTool {
                            plugin,
                            tool,
                            input,
                            live,
                            ctx,
                            reply,
                            nested,
                        } => {
                            let func = {
                                let plugins = rt.plugins.borrow();
                                let owner = plugins.get(&*plugin);
                                owner
                                    .and_then(|p| p.tools.get(&*tool))
                                    .and_then(|tk| tk.start.as_ref())
                                    .and_then(|key| rt.lua.registry_value::<Function>(key).ok())
                            };
                            let Some(func) = func else {
                                let _ = reply.send(());
                                continue;
                            };
                            let lua = rt.lua.clone();
                            let g = Rc::clone(&gate);
                            ex.spawn(async move {
                                let slot = match nested {
                                    true => None,
                                    false => Some(g.acquire().await),
                                };
                                covered(
                                    slot,
                                    run_tool_start(
                                        &lua,
                                        func,
                                        &tool,
                                        input,
                                        live,
                                        ctx,
                                    ),
                                )
                                .await;
                                let _ = reply.send(());
                            })
                            .detach();
                        }
                        Request::RunKeybindCallback { id, target } => {
                            let func = rt.lua.app_data_ref::<KeymapStore>().and_then(|store| {
                                let plugin = store.snapshot_entries().into_iter().find(|entry| entry.id == id)?.plugin;
                                let key = store.callback_for_id(id)?;
                                Some((rt.lua.registry_value::<Function>(key).ok()?, plugin))
                            });
                            if let Some((func, plugin)) = func {
                                let target = crate::orchestration::validate_pinned_target(&rt.lua, target.map(|target| *target));
                                let owner = crate::orchestration::plugin_authority(&rt.lua, plugin.clone());
                                let lua = rt.lua.clone();
                                ex.spawn(async move {
                                    let scope = TaskScope::detached(&lua);
                                    if let Ok(Some(target)) = &target {
                                        lock_cell(scope.handle()).pinned_target = Some(target.clone());
                                    }
                                    let run = async {
                                        bind_plugin_owner(&lua, plugin.clone(), owner)?;
                                        let ctx = target
                                            .map_err(mlua::Error::runtime)?
                                            .map(|target| LuaCtx::trusted_context(&lua, target, plugin));
                                        func.call_async::<()>((LuaValue::Nil, ctx)).await
                                    };
                                    if let Err(e) = run_scoped(&lua, scope, run).await {
                                        tracing::warn!(keybind_id = id, error = %e, "keybind callback failed");
                                    }
                                }).detach();
                            }
                        }
                        Request::PickerEvent { id, ev } => {
                            let Some(store) = rt.lua.app_data_ref::<PickerCallbacks>() else {
                                continue;
                            };
                            let Some((func, payload)) = (match ev {
                                PickerEvent::Done => {
                                    store.remove(id);
                                    None
                                }
                                PickerEvent::Change { index } => store
                                    .change_payload(id, index)
                                    .map(|(func, item, index)| (func, Some((item, index)))),
                                PickerEvent::Timeout => store
                                    .timeout_callback(id)
                                    .map(|func| (func, None)),
                            }) else {
                                continue;
                            };
                            let lua = rt.lua.clone();
                            ex.spawn(async move {
                                let call = match payload {
                                    Some((item, index)) => func.call_async::<()>((item, index)),
                                    None => func.call_async::<()>(()),
                                };
                                if let Err(e) = run_detached(&lua, call).await {
                                    tracing::warn!(picker_id = id, error = %e, "picker callback failed");
                                }
                            })
                            .detach();
                        }
                        Request::CollectCompletionItems { ctx, reply } => {
                            let items =
                                run_detached(&rt.lua, completion::collect_completion_items(&rt.lua, &ctx))
                                    .await;
                            let _ = reply.send(items);
                        }
                        Request::CollectCommandArgumentItems(work) => {
                            let request = work.value();
                            let items = run_command_completion_scoped(
                                &rt.lua,
                                request.cancel.clone(),
                                crate::api::completion::collect_command_argument_items(
                                    &rt.lua,
                                    &request.context,
                                    request.callbacks.as_deref(),
                                ),
                            )
                            .await
                            .unwrap_or_default();
                            work.finish(|request| {
                                let _ = request.reply.send(items);
                            });
                        }
                        Request::CommandArgumentLifecycle(work) => {
                            if !work.is_superseded() {
                                let request = work.value();
                                let _ = run_command_completion_scoped(
                                    &rt.lua,
                                    request.cancel.clone(),
                                    crate::api::completion::run_command_argument_lifecycle(
                                        &rt.lua,
                                        request,
                                    ),
                                )
                                .await;
                            }
                            work.finish(drop);
                        }
                        Request::ExpandReferences { text, reply } => {
                            let res =
                                run_detached(&rt.lua, completion::expand_references(&rt.lua, &text))
                                    .await;
                            let _ = reply.send(res);
                        }
                        Request::SetSessionOption {
                            coordinator,
                            id,
                            value,
                            publication,
                            cancel,
                            reply,
                        } => {
                            let snapshot = coordinator.read().options();
                            let validation = snapshot
                                .options
                                .iter()
                                .find(|option| option.definition.id == id)
                                .map_or(Ok(()), |option| {
                                    validate_option_value(&rt.lua, option, &value)
                                });
                            // Detached: a model change prepares its provider,
                            // and a Lua provider's prepare runs on this loop.
                            ex.spawn(async move {
                                let result = match validation {
                                    Ok(()) => coordinator
                                        .set_option_if_version_with_claim(
                                            id,
                                            value,
                                            Some(snapshot.version),
                                            publication,
                                            Arc::new(move |publication| {
                                                if cancel.claim_publication(publication) {
                                                    Ok(())
                                                } else {
                                                    Err(Arc::from(AgentApiError::InvocationExpired.message()))
                                                }
                                            }),
                                        )
                                        .await
                                        .map_err(Into::into),
                                    Err(error) => Err(
                                        makima_agent::config_change::ConfigChangeError::from(error)
                                            .into(),
                                    ),
                                };
                                let _ = reply.send(result);
                            })
                            .detach();
                        }
                    }
                }
                rt.shutdown.store(true, Ordering::Release);
                // Flume retains queued requests after disconnecting its last receiver.
                // A rendezvous channel lets us drain without accepting more requests.
                drop(reactivation_rx.drain());
                drop(reactivation_rx);
                tool_cancels.cancel_all();
                mutable_cancels.cancel_all();
                mutable_gate.drain().await;
                tool_calls.drain().await;
            }));
            crate::api::agent::detach_all_agents(&rt.lua);
            for (_, producer) in rt
                .command_producers
                .lock_unpoisoned()
                .drain()
            {
                producer.remove();
            }
            // Clones of the host (`EventHandle`, `LuaTool`) can still hold
            // a live sender, so dropping the receivers alone does not free
            // queued requests. Drain them so queued command work is dropped.
            for _ in rx.drain() {}
            for _ in prio_rx.drain() {}
            drop(rt);
        })
        .map_err(|e| PluginError::Io {
            path: PathBuf::from("lua-thread"),
            source: e,
        })?;

    init_rx.recv().map_err(|_| PluginError::Lua {
        plugin: "<init>".to_owned(),
        source: mlua::Error::runtime("lua thread exited before init completed"),
    })??;

    Ok(LuaThread {
        tx,
        prio_tx,
        command_generations,
        command_arguments,
        command_argument_lifecycle,
        splash_frames,
        join: Some(handle),
        shutdown,
        keymap_reader,
        hint_reader,
        status_content_reader,
        ui_action_rx,
        modes,
        session_options,
    })
}

#[cfg(test)]
mod tests;
