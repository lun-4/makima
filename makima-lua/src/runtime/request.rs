use super::commands::{
    CommandArgumentLifecycleRequest, CommandArgumentRequest, lifecycle_superseded,
};
use super::restore::{ClickFallback, RestoreItem, RestoreSink};
use super::{HookRun, LoadResult, PreToolHookRun};
use crate::agent_autocmd::ToolEvents;
use crate::api::completion::{CompletionCtx, ItemSpec};
use crate::api::options::{PluginOptionSpecs, PluginOpts};
use crate::api::renderer::RenderedToken;
use crate::api::tool::ToolCallReply;
use crate::api::top::HostNotice;
use crate::api::ui::Screens;
use crate::api::ui::label::{MessageLabel, MessageLabelContext};
use crate::api::ui::toast::ToastEvent;
use crate::api::util::ctx::LuaCtx;
use crate::api::util::picker::PickerEvent;
use crate::coalesced_latest::{CoalescedLatest, CoalescedWork};
use crate::error::PluginError;
use crate::plugin_permissions::PluginPermissions;
use crate::provider::ProviderJob;
use crate::splash::SplashFrame;
#[cfg(debug_assertions)]
use futures::future::LocalBoxFuture;
use makima_agent::agent::compaction::{CompactionCall, CompactionError, CompactionReplacement};
use makima_agent::cancel::CancelToken;
use makima_agent::prompt::ResolvedSlots;
use makima_agent::shell::ResolvedShell;
use makima_agent::tools::hook::{PreToolVerdict, Verdict};
use makima_agent::tools::{HeaderResult, PermissionScopes};
use makima_agent::{AgentId, AgentManagerHandle, CallFeed, WakeError};
use makima_commands::CommandInvocation;
use makima_config::RawConfig;
use makima_domain::Timeouts;
use makima_domain::id::{MakimaId, SessionRef};
use makima_protocol::hello::ClientId;
use makima_protocol::reference::{InputSurface, IntentToken};
use makima_providers::{ModelTiers, ProviderRegistry};
use makima_storage::checkpoint::CheckpointPublication;
#[cfg(debug_assertions)]
use mlua::Lua;
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

#[derive(Clone)]
pub(crate) struct RequestTx(pub(crate) flume::Sender<Request>);

/// Runs on the Lua worker with its VM and a future that settles once every
/// queued and running Lua task has finished; the worker waits for it.
#[cfg(debug_assertions)]
pub(crate) type TestHook =
    Box<dyn for<'a> FnOnce(&'a Lua, LocalBoxFuture<'a, ()>) -> LocalBoxFuture<'a, ()> + Send>;

/// Takes the answer. Dropped without a call when there is none.
pub(crate) type Reply<T> = Box<dyn FnOnce(T) + Send>;

pub(crate) fn reply_to<T: Send + 'static>(receiver: flume::Sender<T>) -> Reply<T> {
    Box::new(move |reply| {
        let _ = receiver.send(reply);
    })
}

/// Load/clear drain in-flight tools before mutating plugin environments.
#[derive(strum::IntoStaticStr)]
pub(crate) enum Request {
    /// Sent after the loads so native codegen never interleaves with them.
    WarmJit,
    /// Headless drivers send one so `makima.session.read` and `messages` work
    /// without a UI.
    InstallHeadlessSession(crate::api::session::HeadlessSession),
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
    SetScreens(Screens),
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
        live: Option<Arc<CallFeed>>,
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
    /// Only sent when the slot has layers.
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
        cancel: CancelToken,
        completion: flume::Sender<Result<Option<String>, String>>,
    },
    #[cfg(debug_assertions)]
    Test(TestHook),
    CollectPromptSlots {
        reply: flume::Sender<ResolvedSlots>,
    },
    CollectPluginOptions {
        reply: flume::Sender<PluginOptionSpecs>,
    },
    BuildProviderRegistry {
        timeouts: Timeouts,
        tiers: ModelTiers,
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
        sink: RestoreSink,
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
    ObserveAgents {
        manager: makima_agent::AgentManagerHandle,
        tools: Option<ToolEvents>,
    },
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
        span: Option<String>,
        client: Option<ClientId>,
    },
    /// The frontend dismissed toast {id}, or its timer ran out.
    ToastEvent {
        id: u32,
        event: ToastEvent,
    },
    /// A frontend's notice about session {session_id}, for `makima.notify`.
    Notify {
        session_id: String,
        notice: HostNotice,
    },
    /// The frontend closed session {session_id} and the chats of its
    /// {agents}, so what is scoped to them can never show again.
    SessionClosed {
        session_id: String,
        agents: Vec<AgentId>,
    },
    /// The frontend closed {agent}'s chat in a session that stays open.
    ChatClosed {
        agent: AgentId,
    },
    RunKeybindCallback {
        id: u64,
        target: Option<Box<crate::orchestration::TrustedTarget>>,
        client: Option<ClientId>,
    },
    /// Host list-picker dialog event, reported by id because the mlua
    /// callbacks stay in Lua app-data and never cross the UI channel.
    PickerEvent {
        id: u64,
        ev: PickerEvent,
    },
    /// One label policy call; replies `None` for the default label.
    MessageLabel {
        label: MessageLabel,
        ctx: Box<MessageLabelContext>,
        reply: Reply<Option<String>>,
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
        live: Arc<CallFeed>,
        ctx: Box<LuaCtx>,
        reply: flume::Sender<()>,
        /// See [`Request::CallTool::nested`].
        nested: bool,
    },
    CollectCompletionItems {
        ctx: CompletionCtx,
        reply: Reply<Vec<ItemSpec>>,
    },
    CollectCommandArgumentItems(CoalescedWork<CommandArgumentRequest>),
    CommandArgumentLifecycle(CoalescedWork<CommandArgumentLifecycleRequest>),
    ExpandReferences {
        text: String,
        surface: InputSurface,
        reply: Reply<Result<String, String>>,
    },
    /// One for each token, in its order: `None` draws it as it is.
    RenderReferences {
        tokens: Vec<IntentToken>,
        reply: Reply<Vec<Option<RenderedToken>>>,
    },
    SetSessionOption {
        coordinator: makima_agent::session::coordinator::SessionCoordinatorHandle,
        id: Arc<str>,
        value: Arc<str>,
        publication: CheckpointPublication,
        cancel: CancelToken,
        reply: flume::Sender<
            Result<
                makima_agent::session::options::SessionOptionsSnapshot,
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
            | Self::SetScreens(_)
            | Self::ProviderUsageChanged { .. }
            | Self::RunKeybindCallback { .. }
            | Self::PickerEvent { .. }
            | Self::MessageLabel { .. }
            | Self::RenderReferences { .. } => Lane::Priority,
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

/// Every way to queue work on the Lua thread: the two lanes and the coalesced
/// queues that sit in front of them. Hosts and hostless handles both build it
/// here, so a new coalesced queue is added once.
#[derive(Clone)]
pub(crate) struct RequestLanes {
    pub(crate) tx: flume::Sender<Request>,
    pub(crate) prio_tx: flume::Sender<Request>,
    pub(crate) command_arguments: CoalescedLatest<CommandArgumentRequest>,
    pub(crate) command_argument_lifecycle: CoalescedLatest<CommandArgumentLifecycleRequest>,
    pub(crate) splash_frames: CoalescedLatest<SplashFrameRequest>,
}

impl RequestLanes {
    pub(crate) fn new(tx: flume::Sender<Request>, prio_tx: flume::Sender<Request>) -> Self {
        let command_arguments = {
            let tx = tx.clone();
            CoalescedLatest::new(move |work| {
                tx.send(Request::CollectCommandArgumentItems(work)).is_ok()
            })
        };
        let command_argument_lifecycle = {
            let tx = tx.clone();
            CoalescedLatest::with_supersede(
                move |work| tx.send(Request::CommandArgumentLifecycle(work)).is_ok(),
                lifecycle_superseded,
            )
        };
        let splash_frames = {
            let prio_tx = prio_tx.clone();
            CoalescedLatest::new(move |work| prio_tx.send(Request::SplashFrame(work)).is_ok())
        };
        Self {
            tx,
            prio_tx,
            command_arguments,
            command_argument_lifecycle,
            splash_frames,
        }
    }

    /// Queues {request} on its lane. False when the host has stopped, so it never runs.
    pub(crate) fn post(&self, request: Request) -> bool {
        let tx = match request.lane() {
            Lane::Normal => &self.tx,
            Lane::Priority => &self.prio_tx,
        };
        tx.send(request).is_ok()
    }
}
