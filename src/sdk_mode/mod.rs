//! SDK streaming mode: `makima --print --input-format stream-json`.
//!
//! Wire protocol matches Claude Code's SDK interface so tools like Conductor, Windsurf, and custom
//! orchestrators work without adaptation; the format itself lives in [`wire`].

use makima_domain::LockExt;
use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::io::{self, BufRead, BufReader, Read};
use std::iter;
use std::mem;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::thread;
use std::time::{Duration, Instant};

use event_listener::Event;

use color_eyre::Result;
use color_eyre::eyre::{Context, eyre};
use flume::{Receiver, Sender};
use futures_lite::future::zip;
use makima_agent::calls::CallRef;
use makima_agent::cancel::{CancelScope, CancelToken, CancelTrigger, SessionCancellation};
#[cfg(test)]
use makima_agent::command::CustomCommand;
use makima_agent::command::{StandardCommands, session_capabilities};
use makima_agent::config_change::ConfigChangeError;
use makima_agent::headless::{
    self, FrontendProfile, InteractiveControlSender, InteractiveInputSender, InteractiveParams,
    OPERATION_CANCELLED, RootSubmission, WorkCancel, wait_limit_notice,
};
use makima_agent::permissions::{PermissionAnswer, PermissionManager};
use makima_agent::session::coordinator::{SessionCoordinatorHandle, SessionReadHandle};
use makima_agent::session::options::{DISABLED_VALUE, ENABLED_VALUE, YOLO_OPTION_ID};
#[cfg(test)]
use makima_agent::session::recovery::{OpenModel, SessionOpening, open_session};
use makima_agent::session::recovery::{OpenSessionError, SessionSource, seed_fork};
#[cfg(test)]
use makima_agent::session::writer::SessionWriter;
use makima_agent::session::{
    AnswerKey, AnswerRouter, Durability, FrontendServices, OpenRequest, PrepareOptions, ResetSeed,
    SessionEvent, SessionHandle, SessionSubscription, prepare,
};
use makima_agent::stop::{Deferral, StopRequest};
use makima_agent::tools::ToolRegistry;
use makima_agent::turn_result::{TurnEnd, TurnResult, add_event_cost};
use makima_agent::{
    AgentEvent, AgentInput, AgentManagerHandle, AgentMode, Envelope, ModeId, ToolOutput,
    TurnFailureKind, TurnId, TurnOutcome,
};
#[cfg(test)]
use makima_agent::{
    command::SessionCommandHost, headless::InteractiveHandle, session::defaults as session_defaults,
};
use makima_commands::{
    BuiltinOperation, CommandContent, CommandError, CommandFuture, CommandHost, CommandOutcome,
    CommandRegistry, HostRequest, HostResponse, InputDispatch, Producer, ProducerPrecedence,
    Registration, TargetHandle,
};
use makima_domain::id::{MakimaId, SessionRef};
use makima_lua::orchestration::{
    ACTIVE_DISCOVERY_BOUND, AUTH_CHECK_BOUND, BoundHeadless, Discovery, HeadlessServices,
    ModelCatalog, PinnedCommandHost, PinnedCommandTarget, TrustedTarget,
};
#[cfg(test)]
use makima_lua::session_snapshot::HeadlessObserver;
use makima_providers::provider::BoxFuture;
use makima_providers::{ImageSource, Message, ModelId, TokenUsage};
use makima_storage::StateDir;
use makima_storage::ordered_saves::OrderedSaves;
use makima_storage::session_lock;
use makima_storage::sessions::Session;
use serde_json::Value;
use tracing::warn;

use crate::cli::Cli;
use crate::command_attachments;
use crate::headless::{ClientOutput, HeadlessParams, start_mcp};

mod wire;
use wire::{
    AssistantMessage, AssistantPayload, ControlCancelRequestPayload, ControlRequestInner,
    ControlRequestPayload, ControlResponseInner, ControlResponsePayload,
    InboundControlCancelRequest, InboundControlRequest, InboundControlRequestType,
    InboundControlResponse, InboundMessage, InboundMessageType, InboundUser, ResultPayload,
    StreamEventPayload, StreamSynth, SystemPayload, ToolCallPayload, ToolCallStatus, UserMessage,
    UserPayload, WireInner, WireMessage, content_images, content_text, makima_to_claude_tool_name,
    map_tool_names_in_content, wire_uuid,
};

const WORK_ACTIVE: &str = "a command is already running";
/// How long an ending session waits for what it still has to save, such as
/// the model the client switched to last.
const SAVES_FLUSH_BOUND: Duration = Duration::from_secs(5);
const OUTPUT_CLOSED: &str = "the SDK output is closed";
const SESSION_ID_CONFLICT: &str =
    "--session-id must match the resumed session; use --fork-session to copy it to a new session";
const FORK_DESTINATION_EXISTS: &str = "--fork-session requires a new --session-id";
const CONTINUING_PERMISSION_MODE: &str = "cannot apply --permission-mode to a continuing root turn; omit the flag or set MAKIMA_CONTINUE_ALL_AGENTS=0";
const RESET_COMMAND: &str = "/reset";
/// Lines read from stdin before the loop took them, as a blocking read had none.
const STDIN_READ_AHEAD: usize = 0;
/// How long the work that a stop request cancelled has to report its result.
const STOP_REPORT_LIMIT: Duration = Duration::from_secs(3);

const CHILD_SESSION_RESET: &str = "resetting the session is unsupported for child agents";

#[derive(Clone, Copy, PartialEq, Debug)]
enum PermissionMode {
    Default,
    AcceptEdits,
    Plan,
    BypassPermissions,
}

impl PermissionMode {
    fn resolve(flag: Option<&str>, yolo: bool) -> Self {
        match flag {
            Some(s) => Self::parse(s).unwrap_or_else(|| {
                eprintln!("warning: unknown permission mode '{s}', using default");
                Self::Default
            }),
            None if yolo => Self::BypassPermissions,
            None => Self::Default,
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "default" => Some(Self::Default),
            "acceptEdits" => Some(Self::AcceptEdits),
            "plan" => Some(Self::Plan),
            "bypassPermissions" => Some(Self::BypassPermissions),
            _ => None,
        }
    }

    fn agent_mode(self) -> ModeId {
        if self == Self::Plan {
            ModeId::Plan
        } else {
            ModeId::Build
        }
    }

    fn bypasses(self) -> bool {
        self == Self::BypassPermissions
    }

    /// The YOLO session option value this mode sets.
    fn yolo_value(self) -> &'static str {
        if self.bypasses() {
            ENABLED_VALUE
        } else {
            DISABLED_VALUE
        }
    }

    /// This mode with the session's YOLO state: on means bypass, off drops a
    /// bypass to the default.
    fn with_yolo(self, yolo: bool) -> Self {
        match (yolo, self) {
            (true, _) => Self::BypassPermissions,
            (false, Self::BypassPermissions) => Self::Default,
            (false, mode) => mode,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::AcceptEdits => "acceptEdits",
            Self::Plan => "plan",
            Self::BypassPermissions => "bypassPermissions",
        }
    }
}

#[derive(Clone)]
struct SdkWriter {
    session_id: SessionRef,
    out_tx: Sender<String>,
}

impl SdkWriter {
    fn emit(&self, inner: WireInner) -> Result<()> {
        let msg = WireMessage {
            inner,
            session_id: self.session_id.clone(),
            uuid: wire_uuid(),
        };
        let mut line = serde_json::to_string(&msg)?;
        line.push('\n');
        self.out_tx
            .send(line)
            .map_err(|_| eyre!("stdout writer closed"))
    }

    fn emit_system(&self, subtype: &'static str, extra: Value) -> Result<()> {
        self.emit(WireInner::System(SystemPayload { subtype, extra }))
    }

    fn emit_control_response(
        &self,
        request_id: &str,
        response: Option<Value>,
        error: Option<String>,
    ) -> Result<()> {
        self.emit(WireInner::ControlResponse(ControlResponsePayload {
            response: ControlResponseInner {
                subtype: if error.is_some() { "error" } else { "success" },
                request_id: request_id.into(),
                response,
                error,
            },
        }))
    }
}

struct Shared {
    turn_start: Instant,
    pending: HashMap<String, AnswerKey>,
    /// The turns carrying SDK user messages.
    work: Vec<WorkCancel>,
    local: Option<(LocalOperation, WorkCancel)>,
    /// A restored admission cancelled before it starts may not emit a wire result.
    restored_work: Vec<WorkCancel>,
    /// Counts the local operations begun, so one that ends after an
    /// interrupt dropped it leaves the work begun since alone.
    operation: u64,
    /// Stdin ended, so no answer to a new permission ask can arrive.
    input_closed: bool,
    /// The event pump stopped, so nothing reports or ends SDK work any more.
    output_closed: bool,
    idle: Event,
    /// A user message is dispatching: the results of root turns it did not
    /// start, such as the ones a command's handler runs, are held until it
    /// ends, so the message gets one result.
    dispatching: bool,
    held: Vec<ResultPayload>,
    /// Tells the pump a dispatch ended (and whether as a completed command),
    /// and hears back once it reported. The pump reports after the events
    /// already queued, so the turns a handler waited for are held by then.
    dispatch_end: (Sender<DispatchEnd>, Receiver<DispatchEnd>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LocalOperation {
    Compaction,
    Background,
}

/// How a dispatch ended, for the pump to report with whatever the command
/// spent meanwhile.
enum DispatchResult {
    /// Turns or operations report for themselves.
    Elsewhere,
    /// A command that finished on its own: the last turn it waited for is its
    /// result, or an empty one.
    Completed,
    /// A command that answered with this text.
    Command { is_error: bool, text: String },
}

struct DispatchEnd {
    result: DispatchResult,
    reported: Sender<()>,
}

impl Shared {
    fn idle(&self) -> bool {
        self.work.is_empty() && self.local.is_none()
    }

    fn new() -> Self {
        Self {
            turn_start: Instant::now(),
            pending: HashMap::new(),
            work: Vec::new(),
            local: None,
            restored_work: Vec::new(),
            operation: 0,
            input_closed: false,
            output_closed: false,
            idle: Event::new(),
            dispatching: false,
            held: Vec::new(),
            dispatch_end: flume::unbounded(),
        }
    }
}

struct SdkCommands {
    registry: CommandRegistry,
    target: TargetHandle,
    _standard_commands: Arc<StandardCommands>,
}

impl SdkCommands {
    #[cfg(test)]
    fn new(
        registry: CommandRegistry,
        custom: &[CustomCommand],
        host: impl CommandHost,
    ) -> Result<Self> {
        let standard_commands = StandardCommands::register(&registry, custom)?;
        let target = registry.bind_target(session_capabilities(), Arc::new(host));
        Ok(Self {
            target,
            registry,
            _standard_commands: Arc::new(standard_commands),
        })
    }

    fn bind(
        registry: CommandRegistry,
        standard_commands: Arc<StandardCommands>,
        host: impl CommandHost,
    ) -> Self {
        let target = registry.bind_target(session_capabilities(), Arc::new(host));
        Self {
            registry,
            target,
            _standard_commands: standard_commands,
        }
    }

    fn projection(&self) -> Vec<Value> {
        projected_commands(&self.registry, &self.target).unwrap_or_default()
    }

    fn slash_commands(&self) -> Vec<String> {
        self.projection()
            .into_iter()
            .filter_map(|command| command["name"].as_str().map(str::to_owned))
            .collect()
    }

    #[cfg(test)]
    fn dispatch_input(&self, prompt: &str, images: &[ImageSource]) -> CommandFuture<InputDispatch> {
        let content = CommandContent {
            text: Arc::from(prompt),
            attachments: command_attachments::from_images(images),
        };
        self.registry.dispatch_input(&self.target, content)
    }

    fn dispatch_pinned_input(
        &self,
        prompt: &str,
        images: &[ImageSource],
        pinned: PinnedCommandTarget,
    ) -> CommandFuture<InputDispatch> {
        self.registry.dispatch_input_with_admission(
            &self.target,
            CommandContent {
                text: Arc::from(prompt),
                attachments: command_attachments::from_images(images),
            },
            Arc::new(pinned),
        )
    }
}

struct SdkRuntime {
    handle: SessionHandle,
    root: TrustedTarget,
    commands: Arc<SdkCommands>,
    bound: BoundHeadless,
    catalog: ModelCatalog,
    writer: SdkWriter,
    shared: Arc<Mutex<Shared>>,
    init: Value,
    tasks: Mutex<Vec<smol::Task<()>>>,
    discovery: Mutex<Option<Discovery>>,
}

struct SdkSession {
    params: HeadlessParams,
    storage: StateDir,
    standard_commands: Arc<StandardCommands>,
    _reset_alias: Producer,
    out_tx: Sender<String>,
    current: Mutex<Option<Arc<SdkRuntime>>>,
    retired: Mutex<Vec<Arc<SdkRuntime>>>,
    input_closed: AtomicBool,
    reset: smol::lock::Mutex<()>,
}

struct SdkServices<'a> {
    lua: HeadlessServices<'a>,
    params: &'a HeadlessParams,
    storage: &'a StateDir,
    permission_mode: PermissionMode,
}

impl FrontendServices for SdkServices<'_> {
    fn extends(&mut self) -> Option<&mut (dyn FrontendServices + Send)> {
        Some(&mut self.lua)
    }

    fn configure<'a>(
        &'a mut self,
        params: &'a mut InteractiveParams,
        _continuing_root: bool,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            params.mcp_handle = start_mcp(
                &params.initial_wd,
                params.project_config.clone(),
                self.params.inherit_mcp,
                self.params.command_registry.clone(),
                &params.config.disabled_tools,
                &self.params.stop,
            )
            .await;
            Ok(())
        })
    }

    fn bind_root<'a>(&'a mut self, handle: &'a SessionHandle) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let explicit = self.params.cli.permission_mode.is_some();
            if explicit && !handle.continuing_root().is_empty() {
                let config = handle
                    .root()
                    .effective_config()
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| "recovered root has no effective config".to_owned())?;
                if config.mode.id() != self.permission_mode.agent_mode()
                    || handle.permissions.is_yolo() != self.permission_mode.bypasses()
                {
                    return Err(CONTINUING_PERMISSION_MODE.into());
                }
            }
            self.lua.bind_root(handle).await?;
            self.permission_mode = restored_permission_mode(
                handle.permissions.persisted_yolo(),
                self.permission_mode,
                explicit,
            );
            Ok(())
        })
    }
}

impl SdkServices<'_> {
    async fn apply_startup_permission_mode(&self, handle: &SessionHandle) -> Result<(), String> {
        if self.params.cli.permission_mode.is_some() && handle.continuing_root().is_empty() {
            handle
                .coordinator
                .set_option(YOLO_OPTION_ID, self.permission_mode.yolo_value())
                .await
                .map_err(|error| error.to_string())?;
            makima_lua::orchestration::set_mode(
                &*self.lua.bound()?.orchestration,
                handle.root(),
                &self.params.lua_handle.mode_registry(),
                self.permission_mode.agent_mode().key(),
                self.storage,
            )
            .await
            .map_err(|error| format!("set startup permission mode: {error}"))?;
            handle
                .permissions
                .try_set_yolo(self.permission_mode.bypasses())
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }
}

impl SdkRuntime {
    async fn prepare(session: &Arc<SdkSession>, reset: Option<ResetSeed>) -> Result<Arc<Self>> {
        let params = &session.params;
        let cli = &params.cli;
        let storage = &session.storage;
        let fresh = reset.is_some();
        let source = match reset {
            Some(seed) => seed.into_source(),
            None => {
                let session = Arc::clone(session);
                smol::unblock(move || {
                    let params = &session.params;
                    sdk_session_source(
                        &params.cli,
                        &params.cwd.to_string_lossy(),
                        &session.storage,
                        params.model.id.clone(),
                    )
                })
                .await?
            }
        };
        let yolo = cli.yolo || params.permissions_config.yolo;
        let permission_mode = PermissionMode::resolve(cli.permission_mode.as_deref(), yolo);
        let mut permissions_config = params.permissions_config.clone();
        // An explicit mode supersedes ambient YOLO but must not seed the policy checked on resume.
        permissions_config.yolo = cli.permission_mode.is_none() && yolo;
        let providers = &params.providers;
        let catalog = ModelCatalog::new(Arc::clone(providers), Arc::clone(&params.model_policy))
            .remembering(storage.clone());
        zip(
            catalog.check_auth(AUTH_CHECK_BOUND),
            catalog.recents_loaded(AUTH_CHECK_BOUND),
        )
        .await;
        let mut services = SdkServices {
            lua: HeadlessServices::new("SDK", &catalog, params.lua_handle.clone())
                .ignore_stream_closed(),
            params,
            storage,
            permission_mode,
        };
        let prepared = match prepare(
            OpenRequest {
                params: InteractiveParams {
                    config: params.config.clone(),
                    permissions_config,
                    timeouts: params.timeouts,
                    prompt_slots: params.prompt_slots.clone(),
                    profile: FrontendProfile::unattended(),
                    system_prompt_override: cli.system_prompt.clone().filter(|s| !s.is_empty()),
                    append_system_prompt: cli
                        .append_system_prompt
                        .clone()
                        .filter(|s| !s.is_empty()),
                    defaults: params.defaults,
                    plugin_rules: Arc::clone(&params.plugin_rules),
                    state_dir: Some(storage.path().to_path_buf()),
                    answers: true,
                    ..InteractiveParams::new(
                        params.model.clone(),
                        Arc::clone(providers),
                        Arc::clone(&params.model_policy),
                        params.lua_handle.mode_registry(),
                        params.project_config.clone(),
                        params.cwd.clone(),
                    )
                },
                durability: Durability::Persistent {
                    storage,
                    source: Box::new(source),
                    explicit_model: params.explicit_model && !fresh,
                    require_matching_cwd: true,
                    skip_startup_if_children_continue: false,
                },
                options: params.session_options.clone(),
                model_options: catalog.ranked(),
                prepare: headless::default_preparation(Arc::clone(providers)),
                services: &mut services,
            },
            PrepareOptions::default(),
        )
        .await
        {
            Err(OpenSessionError::Exists(_)) if !fresh && cli.fork_session => {
                return Err(eyre!(FORK_DESTINATION_EXISTS));
            }
            Err(OpenSessionError::Busy(id)) => {
                let held = match params.elsewhere.clone() {
                    Some(elsewhere) => smol::unblock(move || elsewhere.busy(id)).await,
                    None => None,
                };
                return Err(
                    held.map_or_else(|| OpenSessionError::Busy(id).into(), |held| eyre!(held))
                );
            }
            result => result?,
        };
        let handle = prepared.publish().await?;
        let opened: Result<_> = async {
            services
                .apply_startup_permission_mode(&handle)
                .await
                .map_err(|error| eyre!(error))?;
            let permission_mode = services.permission_mode;
            let bound = services.lua.into_bound().map_err(|error| eyre!(error))?;
            let root = handle.root();
            let committed_config = root
                .effective_config()?
                .ok_or_else(|| eyre!("recovered root has no effective config"))?;
            Ok((permission_mode, bound, committed_config, root.actor()?))
        }
        .await;
        let (permission_mode, bound, committed_config, actor) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                if let Err(close) = handle.close().await {
                    warn!(error = %close, "failed to close SDK session");
                }
                return Err(error);
            }
        };
        let restored_work = handle
            .continuing_root()
            .iter()
            .filter_map(|&id| actor.turn_ticket(id))
            .filter(|ticket| ticket.peek().is_none())
            .map(|ticket| WorkCancel::Scope(CancelScope::Turn(ticket), handle.cancellation.clone()))
            .collect();
        let commands = Arc::new(SdkCommands::bind(
            params.command_registry.clone(),
            Arc::clone(&session.standard_commands),
            SdkCommandHost {
                inner: bound.command_host(&handle, handle.command_host()),
                root: bound.root.clone(),
                session: Arc::downgrade(session),
            },
        ));
        bound.bind_commands(&handle, &commands.registry, &commands.target);
        let permission_mode = if matches!(committed_config.mode, AgentMode::Plan(_)) {
            PermissionMode::Plan
        } else {
            permission_mode.with_yolo(handle.permissions.is_yolo())
        };
        let writer = SdkWriter {
            session_id: handle.session_id.clone(),
            out_tx: session.out_tx.clone(),
        };
        let tools: Vec<_> = handle
            .tool_names
            .iter()
            .map(|name| makima_to_claude_tool_name(name))
            .collect();
        let init = serde_json::json!({
            "cwd": committed_config.context.cwd(), "tools": tools,
            "model": committed_config.model.id.id, "permissionMode": permission_mode.as_str(),
            "apiKeySource": "none", "mcp_servers": [],
            "slash_commands": commands.slash_commands(), "output_style": "default",
        });
        Ok(Arc::new(Self {
            handle,
            root: bound.root.clone(),
            commands,
            bound,
            catalog,
            writer,
            shared: Arc::new(Mutex::new(Shared {
                restored_work,
                input_closed: session.input_closed.load(Ordering::Acquire),
                ..Shared::new()
            })),
            init,
            tasks: Mutex::new(Vec::new()),
            discovery: Mutex::new(None),
        }))
    }

    fn activate(&self, session: &SdkSession) {
        let params = &session.params;
        self.bound.activate();
        if self.handle.was_existing()
            && let Some(message) = self.handle.continuation_notice()
            && let Err(error) = self
                .writer
                .emit_system("warning", serde_json::json!({ "message": message }))
        {
            warn!(%error, "failed to emit continuation notice");
        }
        let pump = EventPump {
            writer: self.writer.clone(),
            shared: Arc::clone(&self.shared),
            read: self.handle.coordinator.read(),
            permissions: Arc::clone(&self.handle.permissions),
            answers: self.handle.answers.clone(),
            include_partial_messages: params.cli.include_partial_messages,
            synth: StreamSynth::new(),
            result_text: String::new(),
            cost: None,
            outside_turns_cost: None,
            terminal_run_id: None,
        }
        .spawn(self.handle.events.subscribe());
        self.tasks.lock_unpoisoned().extend([
            pump,
            watch_command_projection(
                self.writer.clone(),
                self.commands.registry.clone(),
                self.commands.target.clone(),
            ),
        ]);
        *self.discovery.lock_unpoisoned() = Some(
            self.catalog
                .discover(params.model.id.provider.to_string(), |_| {}),
        );
        self.bound.start(&self.handle);
        self.handle.release_load_memory();
    }

    fn dispatch(&self) -> UserDispatch {
        UserDispatch {
            root: self.root.clone(),
            commands: Arc::clone(&self.commands),
            input_tx: self.handle.input_tx.clone(),
            cancellation: self.handle.cancellation.clone(),
            control_tx: self.handle.control_tx.clone(),
            writer: self.writer.clone(),
            shared: Arc::clone(&self.shared),
        }
    }

    async fn close(&self) -> Result<()> {
        self.discovery.lock_unpoisoned().take();
        let closed = self.handle.close().await;
        let tasks = mem::take(&mut *self.tasks.lock_unpoisoned());
        for task in tasks {
            task.cancel().await;
        }
        closed?;
        Ok(())
    }
}

impl SdkSession {
    fn new(params: HeadlessParams, storage: StateDir, out_tx: Sender<String>) -> Result<Arc<Self>> {
        let standard_commands = Arc::new(StandardCommands::register(
            &params.command_registry,
            &params.commands,
        )?);
        let reset_alias = params
            .command_registry
            .create_producer(ProducerPrecedence::Builtin);
        let session = Arc::new(Self {
            params,
            storage,
            standard_commands,
            _reset_alias: reset_alias,
            out_tx,
            current: Mutex::new(None),
            retired: Mutex::new(Vec::new()),
            input_closed: AtomicBool::new(false),
            reset: smol::lock::Mutex::new(()),
        });
        let runtime = smol::block_on(SdkRuntime::prepare(&session, None))?;
        if let Err(error) = session.start(&runtime) {
            if let Err(close) = smol::block_on(runtime.close()) {
                warn!(error = %close, "failed to close SDK session");
            }
            return Err(error);
        }
        Ok(session)
    }

    /// Announces the first {runtime} and makes it current.
    fn start(&self, runtime: &Arc<SdkRuntime>) -> Result<()> {
        let original = runtime
            .commands
            .registry
            .resolve_input_for(&runtime.commands.target, "/new")?;
        let mut spec = original.command.spec().clone();
        spec.name = RESET_COMMAND.into();
        spec.aliases = Arc::from([]);
        self._reset_alias.replace(vec![Registration {
            spec,
            behavior: original.command.behavior(),
            argument_completions: original.command.argument_completions(),
        }])?;
        let mut init = runtime.init.clone();
        init["slash_commands"] = serde_json::to_value(runtime.commands.slash_commands())?;
        let mut current = self.current.lock_unpoisoned();
        runtime.writer.emit_system("init", init)?;
        *current = Some(Arc::clone(runtime));
        runtime.activate(self);
        Ok(())
    }

    fn current(&self) -> Arc<SdkRuntime> {
        Arc::clone(
            self.current
                .lock_unpoisoned()
                .as_ref()
                .expect("SDK runtime initialized"),
        )
    }

    async fn replace(self: &Arc<Self>, pinned: PinnedCommandTarget) -> Result<(), CommandError> {
        let _reset = self.reset.lock().await;
        let old = self.current();
        pinned.validate().map_err(|_| CommandError::StaleTarget)?;
        if pinned.target.id() != old.root.target.id()
            || !pinned.target.same_manager(&old.root.target)
        {
            return Err(CommandError::StaleTarget);
        }
        let active_work = || {
            if old.shared.lock_unpoisoned().local.is_some() {
                return true;
            }
            old.handle.manager.snapshot().iter().any(|node| {
                node.actor
                    .as_ref()
                    .is_some_and(|actor| actor.active_turn.is_some() || actor.queued > 0)
            })
        };
        if active_work() {
            return Err(sdk_command_error(WORK_ACTIVE));
        }
        old.handle.manager.wait_settled().await;
        let seed = ResetSeed::new(self.params.model.id.clone(), &self.params.cwd);
        let prepared = SdkRuntime::prepare(self, Some(seed))
            .await
            .map_err(sdk_command_error)?;
        let switched = async {
            if active_work() {
                return Err(sdk_command_error(WORK_ACTIVE));
            }
            old.handle.manager.wait_settled().await;
            old.handle.drain().await.map_err(sdk_command_error)?;
            pinned.validate().map_err(sdk_command_error)?;
            let mut current = self.current.lock_unpoisoned();
            prepared
                .writer
                .emit_system("init", prepared.init.clone())
                .map_err(sdk_command_error)?;
            old.handle
                .manager
                .close_incarnation(&pinned.incarnation())
                .map_err(sdk_command_error)?;
            old.handle.coordinator.retire();
            old.handle.manager.journal().invalidate_state_access();
            *current = Some(Arc::clone(&prepared));
            prepared.activate(self);
            Ok(())
        }
        .await;
        if let Err(error) = switched {
            if let Err(close) = prepared.close().await {
                warn!(error = %close, "failed to close the unused reset runtime");
            }
            return Err(error);
        }
        self.params.lua_handle.fire_autocmd(
            "SessionReset",
            serde_json::json!({
                "session_id": old.handle.session_id.id(),
            }),
        );
        self.retired.lock_unpoisoned().push(old);
        Ok(())
    }

    async fn drain_retired(&self) -> Result<()> {
        let mut drained = Ok(());
        loop {
            // It stays listed until it closed, as the dispatcher can be dropped meanwhile.
            let next = self.retired.lock_unpoisoned().first().cloned();
            let Some(runtime) = next else {
                return drained;
            };
            let closed = runtime.close().await;
            self.retired
                .lock_unpoisoned()
                .retain(|other| !Arc::ptr_eq(other, &runtime));
            drained = drained.and(closed);
        }
    }

    fn spawn_dispatcher(
        self: &Arc<Self>,
        stop: &StopRequest,
    ) -> (Sender<UserInput>, smol::Task<Result<()>>) {
        let (sender, receiver) = flume::unbounded::<UserInput>();
        let session = Arc::clone(self);
        let stop = stop.clone();
        let task = smol::spawn(async move {
            while let Some((prompt, images)) = next_prompt(&receiver, &stop).await {
                let runtime = session.current();
                let dispatched = runtime.dispatch().dispatch(&prompt, &images).await;
                end_dispatch(&runtime.shared, DispatchResult::Elsewhere).await;
                session.drain_retired().await?;
                if !dispatched? {
                    break;
                }
            }
            Ok(())
        });
        (sender, task)
    }
}

impl Drop for SdkSession {
    fn drop(&mut self) {
        self._reset_alias.remove();
    }
}

struct SdkCommandHost {
    inner: PinnedCommandHost,
    root: TrustedTarget,
    session: Weak<SdkSession>,
}

impl CommandHost for SdkCommandHost {
    fn admission_context(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        self.inner.admission_context()
    }

    fn request(&self, request: HostRequest) -> CommandFuture<Result<HostResponse, CommandError>> {
        self.request_with_admission(request, self.admission_context())
    }

    fn request_with_admission(
        &self,
        request: HostRequest,
        admission: Option<Arc<dyn Any + Send + Sync>>,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        if !matches!(
            request,
            HostRequest::Builtin(BuiltinOperation::ResetSession)
        ) {
            return self.inner.request_with_admission(request, admission);
        }
        let pinned = admission
            .and_then(|admission| admission.downcast_ref::<PinnedCommandTarget>().cloned());
        let session = self.session.upgrade();
        let root = self.root.clone();
        Box::pin(async move {
            let pinned = pinned.ok_or(CommandError::StaleTarget)?;
            pinned.validate().map_err(|_| CommandError::StaleTarget)?;
            if pinned.target.id() != root.target.id() || !pinned.target.same_manager(&root.target) {
                return Err(sdk_command_error(CHILD_SESSION_RESET));
            }
            session
                .ok_or(CommandError::StaleTarget)?
                .replace(pinned)
                .await?;
            Ok(HostResponse::Completed)
        })
    }
}

fn sdk_command_error(error: impl ToString) -> CommandError {
    CommandError::Producer(error.to_string().into())
}

/// Takes a share in {deferral} before anything starts that the session ends.
pub fn run(params: HeadlessParams, deferral: &mut Option<Deferral>) -> Result<()> {
    params.cli.warn_ignored_flags();
    let stop = &params.stop.clone();
    let storage = StateDir::resolve().context("resolve state dir")?;
    let (out_tx, output) = ClientOutput::spawn(io::stdout(), stop);
    *deferral = Some(stop.defer());
    let session = SdkSession::new(params, storage, out_tx)?;
    let (user_tx, dispatcher) = session.spawn_dispatcher(stop);
    let lines = read_lines(io::stdin());
    let input_result = (|| -> Result<()> {
        while let Some(line) = next_line(&lines, stop) {
            let line = line.context("read stdin")?;
            if line.is_empty() {
                continue;
            }

            let msg: InboundMessage = match serde_json::from_str(&line) {
                Ok(msg) => msg,
                Err(e) => {
                    eprintln!("warning: ignoring malformed input line: {e}");
                    continue;
                }
            };

            if !handle_sdk_message(&session, &user_tx, msg)? {
                break;
            }
        }
        Ok(())
    })();

    drop(user_tx);
    let ended = end_session(session, dispatcher, stop);
    let written = output.finish(stop).context("write to stdout");
    input_result.and(ended).and(written)
}

/// Reads {input} on a thread of its own, so that waiting for a line does not
/// keep a stop request waiting.
fn read_lines(input: impl Read + Send + 'static) -> Receiver<io::Result<String>> {
    let (line_tx, lines) = flume::bounded(STDIN_READ_AHEAD);
    thread::spawn(move || {
        for line in BufReader::new(input).lines() {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });
    lines
}

/// The next line of {lines}, or `None` at the end of the input or once a stop
/// request came, even with lines waiting.
fn next_line(
    lines: &Receiver<io::Result<String>>,
    stop: &StopRequest,
) -> Option<io::Result<String>> {
    smol::block_on(smol::future::or(
        async {
            stop.requested().await;
            None
        },
        async { lines.recv_async().await.ok() },
    ))
}

/// The next prompt of {queue}, or `None` once it is closed or a stop request
/// came: what is still queued then never starts.
async fn next_prompt(queue: &Receiver<UserInput>, stop: &StopRequest) -> Option<UserInput> {
    let prompt = queue.recv_async().await.ok()?;
    (!stop.is_requested()).then_some(prompt)
}

/// Waits for the work in flight, then closes every runtime. A failure skips
/// none of these steps, and the first one is returned. A stop request cancels
/// the work in flight instead.
fn end_session(
    session: Arc<SdkSession>,
    dispatcher: impl Future<Output = Result<()>>,
    stop: &StopRequest,
) -> Result<()> {
    session.input_closed.store(true, Ordering::Release);
    let ending = session.current();
    let wait_limit = session.params.config.background_wait_limit();
    let dispatched = smol::block_on(finish_unless_stopped(
        stop,
        &ending.shared,
        &ending.handle.manager,
        finish_in_flight(
            &ending.shared,
            &ending.handle.manager,
            &ending.handle.answers,
            dispatcher,
            wait_limit,
        ),
    ));
    drop(ending);
    let runtime = session.current();
    let finished = smol::block_on(finish_unless_stopped(
        stop,
        &runtime.shared,
        &runtime.handle.manager,
        finish_in_flight(
            &runtime.shared,
            &runtime.handle.manager,
            &runtime.handle.answers,
            async { Ok(()) },
            wait_limit,
        ),
    ));
    session.params.lua_handle.clear_orchestration_services();
    let drained = smol::block_on(session.drain_retired());
    let closed = smol::block_on(runtime.close());
    if !OrderedSaves::flush_all(SAVES_FLUSH_BOUND) {
        warn!(bound = ?SAVES_FLUSH_BOUND, "some saves were still running when the SDK session ended");
    }
    dispatched.and(finished).and(drained).and(closed)
}

fn handle_sdk_message(
    session: &Arc<SdkSession>,
    user_tx: &Sender<UserInput>,
    msg: InboundMessage,
) -> Result<bool> {
    let runtime = session.current();
    let writer = &runtime.writer;
    let coordinator = &runtime.handle.coordinator;
    let shared = &runtime.shared;
    let sdk_commands = &runtime.commands;
    let set_mode = |key: &str| {
        smol::block_on(makima_lua::orchestration::set_mode(
            &*runtime.bound.orchestration,
            &runtime.root.target,
            &session.params.lua_handle.mode_registry(),
            key,
            &session.storage,
        ))
        .map(|_| ())
    };
    match msg.msg_type {
        InboundMessageType::User => {
            let Some(user) = parse_or_warn::<InboundUser>(msg.payload, "user message") else {
                return Ok(true);
            };
            let content = user.message.content;
            let prompt = content_text(&content).unwrap_or_else(|| content.to_string());
            let images = content_images(&content);
            if user_tx.send((prompt, images)).is_err() {
                return Ok(false);
            }
        }
        InboundMessageType::ControlRequest => {
            let Some(cr) = parse_or_warn::<InboundControlRequest>(msg.payload, "control_request")
            else {
                return Ok(true);
            };
            handle_control_request(
                &cr,
                ControlRequestContext {
                    writer,
                    coordinator,
                    shared,
                    commands: sdk_commands,
                    catalog: &runtime.catalog,
                    set_mode: &set_mode,
                },
            )?;
        }
        InboundMessageType::ControlResponse => {
            let Some(cr) = parse_or_warn::<InboundControlResponse>(msg.payload, "control_response")
            else {
                return Ok(true);
            };
            let data = cr.response;
            if let Some(req_id) = data.get("request_id").and_then(Value::as_str)
                && let Some(ask) = shared.lock_unpoisoned().pending.remove(req_id)
            {
                let _ = runtime
                    .handle
                    .answers
                    .answer(ask, decode_permission_response(&data).encode());
            }
        }
        InboundMessageType::ControlCancelRequest => {
            let Some(ccr) =
                parse_or_warn::<InboundControlCancelRequest>(msg.payload, "control_cancel_request")
            else {
                return Ok(true);
            };
            let cancelled = shared.lock_unpoisoned().pending.remove(&ccr.request_id);
            runtime.handle.answers.refuse_permissions(cancelled);
        }
        InboundMessageType::Unknown(message_type) => {
            warn!("unknown inbound message type: {message_type}")
        }
    }
    Ok(true)
}

type UserInput = (String, Vec<ImageSource>);

/// Dispatches user messages in arrival order on a task of their own, so the
/// stdin loop keeps reading answers and interrupts while a command handler
/// waits on them.
struct UserDispatch {
    root: TrustedTarget,
    commands: Arc<SdkCommands>,
    input_tx: InteractiveInputSender,
    cancellation: SessionCancellation,
    control_tx: InteractiveControlSender,
    writer: SdkWriter,
    shared: Arc<Mutex<Shared>>,
}

impl UserDispatch {
    /// `Ok(false)` means the session has ended.
    async fn dispatch(&self, prompt: &str, images: &[ImageSource]) -> Result<bool> {
        let Self {
            root,
            commands,
            input_tx,
            cancellation,
            control_tx,
            writer,
            shared,
        } = self;
        {
            let mut shared = shared.lock_unpoisoned();
            if shared.work.is_empty() {
                shared.turn_start = Instant::now();
            }
            shared.dispatching = true;
        }
        let pinned = match PinnedCommandTarget::pin(root.clone()) {
            Ok(pinned) => pinned,
            Err(error) => {
                emit_command_result(writer, shared, true, error)?;
                return Ok(true);
            }
        };
        let input = match commands
            .dispatch_pinned_input(prompt, images, pinned.clone())
            .await
        {
            InputDispatch::Dispatched(CommandOutcome::AgentTurn(turn)) => {
                command_attachments::agent_input(turn)?
            }
            InputDispatch::LiteralInput(content) => AgentInput::new(
                content.text.to_string(),
                command_attachments::into_images(&content.attachments)?,
            ),
            InputDispatch::Dispatched(CommandOutcome::Completed) => {
                end_dispatch(shared, DispatchResult::Completed).await;
                return Ok(true);
            }
            InputDispatch::Dispatched(CommandOutcome::FrontendFeedback(feedback)) => {
                let result = DispatchResult::Command {
                    is_error: false,
                    text: feedback.to_string(),
                };
                end_dispatch(shared, result).await;
                return Ok(true);
            }
            InputDispatch::Dispatched(CommandOutcome::Background(command)) => {
                spawn_sdk_operation(
                    writer,
                    shared,
                    LocalOperation::Background,
                    move |cancel| async move {
                        let result = match cancel.race(command.reply).await {
                            Ok(Ok(reply)) => Ok(reply.as_deref().unwrap_or_default().to_owned()),
                            Ok(Err(error)) => Err(error.to_string()),
                            Err(_) => Err(OPERATION_CANCELLED.to_owned()),
                        };
                        (result, None)
                    },
                )?;
                return Ok(true);
            }
            InputDispatch::Dispatched(CommandOutcome::ManualCompaction(instructions)) => {
                let control = control_tx.clone();
                spawn_sdk_operation(
                    writer,
                    shared,
                    LocalOperation::Compaction,
                    move |cancel| async move {
                        let actor = match pinned.actor() {
                            Ok(actor) => actor,
                            Err(error) => return (Err(error), None),
                        };
                        let report = control.compact_to(actor, instructions, cancel).await;
                        (report.result.map(|()| String::new()), report.cost)
                    },
                )?;
                return Ok(true);
            }
            InputDispatch::Dispatched(CommandOutcome::Failed(error)) => {
                let result = DispatchResult::Command {
                    is_error: true,
                    text: error.to_string(),
                };
                end_dispatch(shared, result).await;
                return Ok(true);
            }
        };
        let admitted = pinned.actor().and_then(|actor| {
            admit_sdk_submission(
                shared,
                cancellation,
                input_tx.admitter().for_actor(actor),
                input,
            )
        });
        match admitted {
            Ok(admitted) => Ok(admitted),
            Err(error) => {
                emit_command_result(writer, shared, true, error)?;
                Ok(true)
            }
        }
    }
}

fn projected_commands(registry: &CommandRegistry, target: &TargetHandle) -> Result<Vec<Value>> {
    Ok(registry
        .presented_commands(target)?
        .iter()
        .map(|command| {
            serde_json::json!({
                "name": command.name.trim_start_matches('/'),
                "description": command.description,
                "argumentHint": command.argument_hint.as_deref().unwrap_or_default(),
            })
        })
        .collect())
}

fn watch_command_projection(
    writer: SdkWriter,
    registry: CommandRegistry,
    target: TargetHandle,
) -> smol::Task<()> {
    let subscription = registry.subscribe();
    smol::spawn(async move {
        let mut generation = subscription.generation();
        loop {
            generation = subscription.changed(generation).await;
            let Ok(commands) = projected_commands(&registry, &target) else {
                return;
            };
            let slash_commands = commands
                .iter()
                .filter_map(|command| command["name"].as_str().map(str::to_owned))
                .collect::<Vec<_>>();
            if writer
                .emit_system(
                    "commands_update",
                    serde_json::json!({
                        "commands": commands,
                        "slash_commands": slash_commands,
                    }),
                )
                .is_err()
            {
                return;
            }
        }
    })
}

fn restored_permission_mode(
    persisted_yolo: Option<bool>,
    startup: PermissionMode,
    explicit: bool,
) -> PermissionMode {
    match persisted_yolo {
        Some(yolo) if !explicit => startup.with_yolo(yolo),
        _ => startup,
    }
}

/// `plan` commits the plan mode and every other permission mode commits
/// build, both through {set_mode}; only `bypassPermissions` turns YOLO on.
fn set_permission_mode(
    mode: PermissionMode,
    coordinator: &SessionCoordinatorHandle,
    set_mode: &ModeSetter<'_>,
) -> Result<(), ConfigChangeError> {
    smol::block_on(coordinator.set_option(YOLO_OPTION_ID, mode.yolo_value()))?;
    set_mode(mode.agent_mode().key())
}

/// Runs {operation} as the SDK's active work, so an interrupt cancels it,
/// and reports its text as the result.
fn spawn_sdk_operation<F>(
    writer: &SdkWriter,
    shared: &Arc<Mutex<Shared>>,
    kind: LocalOperation,
    operation: impl FnOnce(CancelToken) -> F + Send + 'static,
) -> Result<()>
where
    F: Future<Output = (Result<String, String>, Option<f64>)> + Send + 'static,
{
    let (trigger, cancel) = CancelToken::new();
    let begun = match begin_sdk_operation(shared, kind, trigger) {
        Ok(begun) => begun,
        Err(error) => return emit_command_result(writer, shared, true, error.into()),
    };
    let writer = writer.clone();
    let shared = Arc::clone(shared);
    smol::spawn(async move {
        let (result, cost) = operation(cancel).await;
        let (is_error, text) = match result {
            Ok(text) => (false, text),
            Err(error) => (true, error),
        };
        if let Err(error) = emit_costed_result(&writer, &shared, is_error, text, cost) {
            warn!(%error, "failed to report SDK command result");
        }
        end_sdk_operation(&shared, begun);
    })
    .detach();
    Ok(())
}

fn emit_command_result(
    writer: &SdkWriter,
    shared: &Mutex<Shared>,
    is_error: bool,
    result: String,
) -> Result<()> {
    emit_costed_result(writer, shared, is_error, result, None)
}

/// A command's result with what the command itself spent.
fn emit_costed_result(
    writer: &SdkWriter,
    shared: &Mutex<Shared>,
    is_error: bool,
    result: String,
    cost: Option<f64>,
) -> Result<()> {
    writer.emit(WireInner::Result(ResultPayload {
        subtype: if is_error {
            "error_during_execution"
        } else {
            "success"
        },
        is_error,
        duration_ms: shared.lock_unpoisoned().turn_start.elapsed().as_millis(),
        duration_api_ms: 0,
        num_turns: 0,
        result,
        total_cost_usd: cost.unwrap_or_default(),
        usage: TokenUsage::default(),
        permission_denials: Vec::new(),
    }))
}

type StoredSession = Session<Message, TokenUsage, ToolOutput>;

#[cfg(test)]
fn open_sdk_session(
    cli: &Cli,
    cwd: &str,
    storage: &StateDir,
    model: OpenModel<'_>,
) -> Result<SessionOpening> {
    let source = sdk_session_source(cli, cwd, storage, model.startup.id.clone())?;
    match open_session(storage, source, model, Some(cwd)) {
        Err(OpenSessionError::Exists(_)) if cli.fork_session => Err(eyre!(FORK_DESTINATION_EXISTS)),
        result => Ok(result?),
    }
}

fn sdk_session_source(
    cli: &Cli,
    cwd: &str,
    storage: &StateDir,
    startup_model: ModelId,
) -> Result<SessionSource> {
    let pinned = cli
        .session_id
        .as_deref()
        .map(|id| {
            id.parse::<MakimaId>()
                .map_err(|error| eyre!("invalid session id {id:?}: {error}"))
        })
        .transpose()?;
    // A bare --continue is rejected before SDK mode starts.
    let explicit = cli
        .continue_session
        .as_ref()
        .and_then(|id| id.as_deref())
        .map(|id| {
            id.parse::<MakimaId>()
                .map_err(|error| eyre!("invalid session id {id}: {error}"))
        })
        .transpose()?;
    let latest = if explicit.is_none() && cli.last_session {
        StoredSession::latest_id(cwd, storage)?
    } else {
        None
    };
    if !cli.fork_session
        && let Some(id) = explicit.or(latest)
    {
        if pinned.is_some_and(|pinned| pinned != id) {
            return Err(eyre!(SESSION_ID_CONFLICT));
        }
        return Ok(SessionSource::Existing(id));
    }

    let mut seed = StoredSession::new(startup_model, cwd);
    if let Some(id) = pinned {
        seed.id = id;
    }
    if cli.fork_session {
        if let Some(id) = explicit {
            let source = StoredSession::load(id, storage)
                .map_err(|error| eyre!("load session {id}: {error}"))?;
            seed_fork(&mut seed, &source, cwd)?;
        } else if let Some(id) = latest {
            let source = StoredSession::load(id, storage)?;
            if let Some(block) = session_lock::resume_block(
                &source.cwd,
                cwd,
                session_lock::open_elsewhere(storage, &source.id)?,
            ) {
                return Err(eyre!("session {}: {block}", source.id));
            }
            seed_fork(&mut seed, &source, cwd)?;
        }
    }
    if pinned.is_some() && !cli.fork_session {
        Ok(SessionSource::ExistingOrNew(seed))
    } else {
        Ok(SessionSource::New(seed))
    }
}

fn parse_or_warn<T: serde::de::DeserializeOwned>(payload: Value, what: &str) -> Option<T> {
    match serde_json::from_value(payload) {
        Ok(v) => Some(v),
        Err(e) => {
            eprintln!("warning: ignoring malformed {what}: {e}");
            None
        }
    }
}

struct ControlRequestContext<'a> {
    writer: &'a SdkWriter,
    coordinator: &'a SessionCoordinatorHandle,
    shared: &'a Mutex<Shared>,
    commands: &'a SdkCommands,
    catalog: &'a ModelCatalog,
    set_mode: &'a ModeSetter<'a>,
}

type ModeSetter<'a> = dyn Fn(&str) -> Result<(), ConfigChangeError> + 'a;

/// Submits {input} like the TUI's input does: it joins the turn in flight or
/// starts one, which an interrupt then cancels. `Ok(false)` means the session
/// has ended; any other refusal, such as a full inbox, is an error.
#[cfg(test)]
async fn admit_sdk_turn(
    shared: &Mutex<Shared>,
    handle: &InteractiveHandle,
    input: AgentInput,
) -> Result<bool, String> {
    let Ok(submission) = handle.input_tx.admitter().ready().await else {
        return Ok(false);
    };
    admit_sdk_submission(shared, &handle.cancellation, submission, input)
}

fn admit_sdk_submission(
    shared: &Mutex<Shared>,
    cancellation: &SessionCancellation,
    submission: RootSubmission,
    input: AgentInput,
) -> Result<bool, String> {
    let mut shared = shared.lock_unpoisoned();
    check_sdk_work(
        &shared,
        matches!(shared.local, Some((LocalOperation::Compaction, _))),
    )?;
    let ticket = match submission.submit(input) {
        Ok((ticket, _)) => ticket,
        Err(error) if error.is_closed() => return Ok(false),
        Err(error) => return Err(error.to_string()),
    };
    let turn_id = Some(ticket.turn_id());
    if !shared.work.iter().any(|work| work.turn_id() == turn_id) {
        shared
            .restored_work
            .retain(|work| work.turn_id() != turn_id);
        shared.work.push(WorkCancel::Scope(
            CancelScope::Turn(ticket),
            cancellation.clone(),
        ));
    }
    Ok(true)
}

fn begin_sdk_operation(
    shared: &Mutex<Shared>,
    kind: LocalOperation,
    cancel: CancelTrigger,
) -> Result<u64, &'static str> {
    let mut shared = shared.lock_unpoisoned();
    check_sdk_work(
        &shared,
        shared.local.is_some() || (kind == LocalOperation::Compaction && !shared.work.is_empty()),
    )?;
    shared.local = Some((kind, WorkCancel::Control(cancel)));
    shared.operation += 1;
    Ok(shared.operation)
}

/// Ends local operation {operation}, unless an interrupt already dropped it
/// and other work began since.
fn end_sdk_operation(shared: &Mutex<Shared>, operation: u64) {
    let mut shared = shared.lock_unpoisoned();
    if shared.operation == operation {
        shared.local.take();
    }
    if shared.idle() {
        shared.idle.notify(usize::MAX);
    }
}

fn check_sdk_work(shared: &Shared, conflicts: bool) -> Result<(), &'static str> {
    if shared.output_closed {
        return Err(OUTPUT_CLOSED);
    }
    if conflicts {
        return Err(WORK_ACTIVE);
    }
    Ok(())
}

fn end_sdk_work(shared: &Mutex<Shared>) {
    let mut shared = shared.lock_unpoisoned();
    shared.work.clear();
    if matches!(shared.local, Some((LocalOperation::Compaction, _))) {
        shared.local.take();
    }
    if shared.idle() {
        shared.idle.notify(usize::MAX);
    }
}

/// Returns whether {turn_id}'s result waits for the dispatch in flight.
fn finish_sdk_turn(shared: &Mutex<Shared>, turn_id: TurnId) -> bool {
    let mut shared = shared.lock_unpoisoned();
    let tracked = shared.work.len();
    shared.work.retain(|work| work.turn_id() != Some(turn_id));
    shared
        .restored_work
        .retain(|work| work.turn_id() != Some(turn_id));
    if shared.idle() {
        shared.idle.notify(usize::MAX);
    }
    shared.dispatching && shared.work.len() == tracked
}

/// Cancels the captured SDK work and restored root admissions.
fn cancel_sdk_work(shared: &Mutex<Shared>) {
    let (work, restored_work, local) = {
        let mut shared = shared.lock_unpoisoned();
        (
            mem::take(&mut shared.work),
            mem::take(&mut shared.restored_work),
            shared.local.take().map(|(_, work)| work),
        )
    };
    for work in work.into_iter().chain(restored_work).chain(local) {
        work.cancel();
    }
    shared.lock_unpoisoned().idle.notify(usize::MAX);
}

/// Waits for the pump to report the dispatch in flight, unless it has
/// stopped or already reported it.
async fn end_dispatch(shared: &Mutex<Shared>, result: DispatchResult) {
    report_through_pump(shared, result, |shared| shared.dispatching).await;
}

/// Waits for the pump to report {result} after the events queued by now, if
/// it runs and {wanted} holds.
async fn report_through_pump(
    shared: &Mutex<Shared>,
    result: DispatchResult,
    wanted: fn(&Shared) -> bool,
) {
    let (reported, done) = flume::bounded(1);
    {
        let shared = shared.lock_unpoisoned();
        if shared.output_closed || !wanted(&shared) {
            return;
        }
        let _ = shared.dispatch_end.0.send(DispatchEnd { result, reported });
    }
    let _ = done.recv_async().await;
}

/// {finishing}, unless a stop request comes first. Then the work in flight is
/// cancelled as an interrupt does, and has {STOP_REPORT_LIMIT} to report, the
/// results that a dispatch held included. The cancel also lets {finishing} end,
/// so the report waits for the pump whichever ended first.
async fn finish_unless_stopped(
    stop: &StopRequest,
    shared: &Mutex<Shared>,
    graph: &AgentManagerHandle,
    finishing: impl Future<Output = Result<()>>,
) -> Result<()> {
    let finished = smol::future::or(finishing, async {
        stop.requested().await;
        cancel_sdk_work(shared);
        Ok(())
    })
    .await;
    if stop.is_requested() {
        cancel_sdk_work(shared);
        smol::future::or(
            async {
                graph.wait_settled().await;
                report_through_pump(shared, DispatchResult::Elsewhere, |_| true).await;
            },
            async {
                smol::Timer::after(STOP_REPORT_LIMIT).await;
            },
        )
        .await;
    }
    finished
}

/// The pump stopped (stdout broke): the work in flight can no longer report,
/// so it is cancelled and no new work starts.
fn close_output(shared: &Mutex<Shared>) {
    {
        let mut shared = shared.lock_unpoisoned();
        shared.output_closed = true;
        while shared.dispatch_end.1.try_recv().is_ok() {}
    }
    cancel_sdk_work(shared);
}

/// Stdin ended but stdout is still read: the user messages already read are
/// dispatched ({dispatched}), and the work in flight runs to its end and
/// reports, background subagents and calls in {graph} and the turns their
/// results start included, while permission asks nobody can answer any more are denied.
/// Once stdout is gone too, nothing is left to wait for, a dispatch still
/// waiting on a command's handler included: it is dropped. Background calls
/// are interrupted once no turn ran for {wait_limit}.
async fn finish_in_flight(
    shared: &Mutex<Shared>,
    graph: &AgentManagerHandle,
    answers: &AnswerRouter,
    dispatched: impl Future<Output = Result<()>>,
    wait_limit: Option<Duration>,
) -> Result<()> {
    let unanswered = {
        let mut shared = shared.lock_unpoisoned();
        shared.input_closed = true;
        mem::take(&mut shared.pending)
    };
    answers.refuse_permissions(unanswered.into_values());
    let until = |done: fn(&Shared) -> bool| async move {
        loop {
            let idle = {
                let shared = shared.lock_unpoisoned();
                if done(&shared) {
                    return;
                }
                shared.idle.listen()
            };
            idle.await;
        }
    };
    let dispatched = smol::future::or(dispatched, async {
        until(|shared| shared.output_closed).await;
        Ok(())
    })
    .await;
    until(Shared::idle).await;
    let finished = async {
        let interrupted = graph.wait_finished(wait_limit).await;
        if let Some(notice) = wait_limit_notice(wait_limit, &interrupted) {
            eprintln!("{notice}");
        }
    };
    smol::future::or(finished, until(|shared| shared.output_closed)).await;
    dispatched
}

fn handle_control_request(
    cr: &InboundControlRequest,
    ctx: ControlRequestContext<'_>,
) -> Result<()> {
    let ControlRequestContext {
        writer,
        coordinator,
        shared,
        commands,
        catalog,
        set_mode,
    } = ctx;
    let ok = Some(Value::Object(Default::default()));
    match &cr.request.subtype {
        InboundControlRequestType::Initialize => {
            if let Some(extra) = cr.request.extra.as_object()
                && (extra.contains_key("hooks") || extra.contains_key("agents"))
            {
                eprintln!("note: hooks/agents payloads are ignored");
            }
            writer.emit_control_response(
                &cr.request_id,
                Some(serde_json::json!({"commands": commands.projection()})),
                None,
            )
        }
        InboundControlRequestType::Interrupt => {
            cancel_sdk_work(shared);
            writer.emit_control_response(&cr.request_id, ok, None)
        }
        InboundControlRequestType::SetPermissionMode => {
            let mode_str = cr.request.extra.get("mode").and_then(Value::as_str);
            match mode_str.and_then(PermissionMode::parse) {
                Some(mode) => match set_permission_mode(mode, coordinator, set_mode) {
                    Ok(()) => writer.emit_control_response(&cr.request_id, ok, None),
                    Err(error) => {
                        writer.emit_control_response(&cr.request_id, None, Some(error.to_string()))
                    }
                },
                None => writer.emit_control_response(
                    &cr.request_id,
                    None,
                    Some(format!(
                        "invalid permission mode: {}",
                        mode_str.unwrap_or("<missing>")
                    )),
                ),
            }
        }
        InboundControlRequestType::SetModel => {
            let requested = cr.request.extra.get("model");
            let current = coordinator.read().model();
            match smol::block_on(requested_model(requested, current.clone(), catalog)) {
                Some(model) => match smol::block_on(coordinator.set_model(model.clone().into())) {
                    Ok(_) => {
                        if current.as_ref() != Some(&model) {
                            catalog.record(&model);
                        }
                        writer.emit_control_response(&cr.request_id, ok, None)
                    }
                    Err(error) => {
                        writer.emit_control_response(&cr.request_id, None, Some(error.to_string()))
                    }
                },
                None => {
                    writer.emit_control_response(&cr.request_id, None, Some("invalid model".into()))
                }
            }
        }
        InboundControlRequestType::Unknown(subtype) => writer.emit_control_response(
            &cr.request_id,
            None,
            Some(format!("unsupported: {subtype}")),
        ),
    }
}

/// The model a `set_model` request names. A bare id is looked up on the
/// provider in use first, whatever its auth check says, then in the list. One
/// nobody lists may belong to a provider whose auth check is still running,
/// so it is looked up again once that lands. The wait holds the input loop,
/// hence only then.
async fn requested_model(
    model_val: Option<&Value>,
    current: Option<ModelId>,
    catalog: &ModelCatalog,
) -> Option<ModelId> {
    // Taken before the first lookup, or a check landing in between is missed.
    let pending = catalog.pending_checks(ACTIVE_DISCOVERY_BOUND);
    let in_use: Vec<_> = current
        .iter()
        .flat_map(|model| iter::once(model.clone()).chain(catalog.models_of(&model.provider)))
        .collect();
    let resolve = || {
        let named_in = |known: &[ModelId]| resolve_set_model(model_val, current.clone(), known);
        named_in(&in_use).or_else(|| named_in(&catalog.listed()))
    };
    let resolved = resolve();
    match pending {
        Some(landed) if resolved.is_none() && model_val.is_some_and(Value::is_string) => {
            landed.await;
            resolve()
        }
        _ => resolved,
    }
}

/// The model a `set_model` request names; the coordinator validates it.
fn resolve_set_model(
    model_val: Option<&Value>,
    current: Option<ModelId>,
    known: &[ModelId],
) -> Option<ModelId> {
    match model_val? {
        Value::Null => current,
        Value::String(text) => resolve_wire_model(text, known),
        _ => None,
    }
}

/// SDK clients send ids without a provider: a bare id names the first
/// {known} model with that id.
fn resolve_wire_model(text: &str, known: &[ModelId]) -> Option<ModelId> {
    ModelId::parse(text)
        .ok()
        .or_else(|| known.iter().find(|model| *model.id == *text).cloned())
}

fn decode_permission_response(data: &Value) -> PermissionAnswer {
    match data.get("behavior").and_then(Value::as_str) {
        Some("allow") if data.get("updatedPermissions").is_some() => PermissionAnswer::AllowSession,
        Some("allow") => PermissionAnswer::AllowOnce,
        Some("deny") => match data.get("message").and_then(Value::as_str) {
            Some(msg) if !msg.is_empty() => PermissionAnswer::DenyWithGuidance(msg.to_string()),
            _ => PermissionAnswer::Deny,
        },
        _ => PermissionAnswer::Deny,
    }
}

struct EventPump {
    writer: SdkWriter,
    shared: Arc<Mutex<Shared>>,
    read: SessionReadHandle,
    permissions: Arc<PermissionManager>,
    answers: AnswerRouter,
    include_partial_messages: bool,
    synth: StreamSynth,
    result_text: String,
    /// Summed as the turns land: rates move mid-prompt, and only a turn knows
    /// the rate it paid.
    cost: Option<f64>,
    /// Spend that belongs to no turn, such as a compaction a command waited
    /// for: the command's result takes it, or else the next turn's result.
    outside_turns_cost: Option<f64>,
    terminal_run_id: Option<u64>,
}

impl EventPump {
    fn spawn(mut self, events: SessionSubscription) -> smol::Task<()> {
        let dispatch_end = self.shared.lock_unpoisoned().dispatch_end.1.clone();
        smol::spawn(async move {
            loop {
                let next = smol::future::or(async { events.next().await.map(Ok) }, async {
                    dispatch_end.recv_async().await.map(Err).ok()
                })
                .await;
                let pumped = match next {
                    Some(Ok(SessionEvent::Agent(envelope))) => self.pump(envelope),
                    Some(Err(end)) => self.report_dispatch(&events, end),
                    None => break,
                };
                match pumped {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(e) => {
                        warn!(error = %e, "sdk event pump stopped");
                        break;
                    }
                }
            }
            close_output(&self.shared);
        })
    }

    /// Handles {envelope}; `Ok(false)` means the stream ended.
    fn pump(&mut self, envelope: Envelope) -> Result<bool> {
        if matches!(envelope.event, AgentEvent::StreamClosed) {
            return Ok(false);
        }
        self.handle(envelope)?;
        Ok(true)
    }

    /// A dispatch ended. The turns a command's handler waited for are queued
    /// by now, so they are held first; a completed command reports the last
    /// of them as its result, like print does, or an empty one. Any other
    /// dispatch reported for itself, and what was held goes out as it came.
    /// A command's result carries what was spent outside its turns meanwhile,
    /// such as a compaction it waited for, so none of it reaches the next
    /// result.
    fn report_dispatch(&mut self, events: &SessionSubscription, end: DispatchEnd) -> Result<bool> {
        while let Some(SessionEvent::Agent(envelope)) = events.try_next() {
            if !self.pump(envelope)? {
                return Ok(false);
            }
        }
        self.settle_dispatch(end)?;
        Ok(true)
    }

    fn settle_dispatch(&mut self, end: DispatchEnd) -> Result<()> {
        let mut held = {
            let mut shared = self.shared.lock_unpoisoned();
            shared.dispatching = false;
            mem::take(&mut shared.held)
        };
        match end.result {
            DispatchResult::Completed => match held.pop() {
                Some(mut result) => {
                    result.total_cost_usd += self.outside_turns_cost.take().unwrap_or_default();
                    self.writer.emit(WireInner::Result(result))?;
                }
                None => emit_costed_result(
                    &self.writer,
                    &self.shared,
                    false,
                    String::new(),
                    self.outside_turns_cost.take(),
                )?,
            },
            DispatchResult::Command { is_error, text } => {
                for result in held {
                    self.writer.emit(WireInner::Result(result))?;
                }
                emit_costed_result(
                    &self.writer,
                    &self.shared,
                    is_error,
                    text,
                    self.outside_turns_cost.take(),
                )?;
            }
            DispatchResult::Elsewhere => {
                for result in held {
                    self.writer.emit(WireInner::Result(result))?;
                }
            }
        }
        let _ = end.reported.send(());
        Ok(())
    }

    fn model_id(&self) -> String {
        self.read
            .model()
            .map(|model| model.id.to_string())
            .unwrap_or_default()
    }

    fn emit_stream(&self, events: Vec<Value>) -> Result<()> {
        events.into_iter().try_for_each(|event| {
            self.writer
                .emit(WireInner::StreamEvent(StreamEventPayload { event }))
        })
    }

    fn reset_turn(&mut self) {
        self.synth.reset();
        self.result_text.clear();
        self.cost = None;
    }

    /// Emits a turn's result, or holds it for the dispatch in flight.
    fn emit_turn_result(
        &mut self,
        hold: bool,
        is_error: bool,
        result: String,
        num_turns: u32,
        usage: TokenUsage,
    ) -> Result<()> {
        let duration_ms = self
            .shared
            .lock_unpoisoned()
            .turn_start
            .elapsed()
            .as_millis();
        // Zero on an unpriced model, which is what its turns reported too.
        let total_cost_usd =
            self.cost.unwrap_or_default() + self.outside_turns_cost.take().unwrap_or_default();
        let payload = ResultPayload {
            subtype: if is_error {
                "error_during_execution"
            } else {
                "success"
            },
            is_error,
            duration_ms,
            duration_api_ms: duration_ms,
            num_turns,
            result,
            total_cost_usd,
            usage,
            permission_denials: Vec::new(),
        };
        if hold {
            self.shared.lock_unpoisoned().held.push(payload);
        } else {
            self.writer.emit(WireInner::Result(payload))?;
        }
        self.reset_turn();
        Ok(())
    }

    fn handle(&mut self, envelope: Envelope) -> Result<()> {
        let parent_tool_use_id = envelope
            .subagent
            .as_ref()
            .map(|s| s.parent_tool_use_id.clone());
        // A `stream_event` cannot name its agent, so only the root's are sent.
        let stream_partial = self.include_partial_messages && envelope.subagent.is_none();
        // A running prompt keeps its spend for its own result, even when a
        // command settles meanwhile.
        let in_turn = envelope
            .identity
            .is_some_and(|work| work.kind.turn_id().is_some());
        add_event_cost(
            if in_turn {
                &mut self.cost
            } else {
                &mut self.outside_turns_cost
            },
            &envelope.event,
        );

        if let Some(call) = tool_call(&envelope.event, parent_tool_use_id.as_deref()) {
            self.writer.emit(WireInner::ToolCall(call))?;
        }
        match &envelope.event {
            AgentEvent::TextDelta { text } => {
                if stream_partial {
                    let model = self.model_id();
                    let events = self.synth.text_delta(&model, text);
                    self.emit_stream(events)?;
                }
            }
            AgentEvent::ThinkingDelta { text } => {
                if stream_partial {
                    let model = self.model_id();
                    let events = self.synth.thinking_delta(&model, text);
                    self.emit_stream(events)?;
                }
            }
            AgentEvent::ThinkingBlockEnd => {
                if stream_partial {
                    let events = self.synth.thinking_block_end();
                    self.emit_stream(events)?;
                }
            }
            AgentEvent::ToolStart(ts) if !ts.call.is_nested() => {
                let name = ts.tool.to_string();
                let input = ts.raw_input.clone().unwrap_or(Value::Null);

                if stream_partial {
                    let model = self.model_id();
                    let events = self.synth.tool_use(
                        &model,
                        &ts.call.id,
                        makima_to_claude_tool_name(&name),
                        &serde_json::to_string(&input)?,
                    );
                    self.emit_stream(events)?;
                }
            }
            AgentEvent::Retry {
                attempt,
                message,
                delay_ms,
            } => {
                self.writer.emit_system(
                    "api_retry",
                    serde_json::json!({
                        "attempt": attempt,
                        "retry_delay_ms": delay_ms,
                        "error": message,
                    }),
                )?;
            }
            AgentEvent::TurnComplete(tc) => {
                if stream_partial {
                    let events = self.synth.finish_message(&tc.usage);
                    self.emit_stream(events)?;
                }

                let content_value = serde_json::to_value(&tc.message.content)?;
                if parent_tool_use_id.is_none() {
                    self.result_text = content_text(&content_value).unwrap_or_default();
                }
                self.writer.emit(WireInner::Assistant(AssistantPayload {
                    message: AssistantMessage {
                        id: wire_uuid(),
                        model: tc.model.to_string(),
                        role: "assistant",
                        content: map_tool_names_in_content(&content_value),
                        stop_reason: None,
                        usage: tc.usage,
                    },
                    parent_tool_use_id,
                }))?;
            }
            AgentEvent::ToolResultsSubmitted { message } => {
                self.writer.emit(WireInner::User(UserPayload {
                    message: UserMessage {
                        role: "user",
                        content: serde_json::to_value(&message.content)?,
                    },
                    parent_tool_use_id,
                }))?;
            }
            AgentEvent::PermissionRequest {
                call,
                ask,
                called,
                input,
                ..
            } => {
                if self.permissions.is_yolo() {
                    let _ = self
                        .answers
                        .answer(ask.clone(), PermissionAnswer::AllowSession.encode());
                    return Ok(());
                }

                let req_id = wire_uuid();
                {
                    let mut shared = self.shared.lock_unpoisoned();
                    if shared.input_closed {
                        drop(shared);
                        self.answers.refuse_permissions([ask.clone()]);
                        return Ok(());
                    }
                    shared.pending.insert(req_id.clone(), ask.clone());
                }

                self.writer
                    .emit(WireInner::ControlRequest(ControlRequestPayload {
                        request_id: req_id,
                        request: ControlRequestInner {
                            subtype: "can_use_tool",
                            tool_name: Some(makima_to_claude_tool_name(called).into()),
                            input: Some(Value::clone(input)),
                            tool_use_id: Some(call.id.clone()),
                        },
                    }))?;
            }
            AgentEvent::PermissionWithdrawn { ask, .. } => {
                let mut shared = self.shared.lock_unpoisoned();
                let asked = shared.pending.extract_if(|_, pending| pending == ask);
                let withdrawn: Vec<_> = asked.map(|(request_id, _)| request_id).collect();
                drop(shared);
                for request_id in withdrawn {
                    let cancel = ControlCancelRequestPayload { request_id };
                    self.writer.emit(WireInner::ControlCancelRequest(cancel))?;
                }
            }
            AgentEvent::TurnOutcome(outcome) => {
                self.shared
                    .lock_unpoisoned()
                    .pending
                    .retain(|_, ask| ask.agent_id() != outcome.agent_id());
                if envelope.subagent.is_some() {
                    return Ok(());
                }
                let hold = finish_sdk_turn(&self.shared, outcome.turn_id());
                self.terminal_run_id = envelope.presentation();
                let text = mem::take(&mut self.result_text);
                // A hook or the spending cap stopped the turn: the reason is the
                // answer, and the assistant event has the text before it.
                let stopped = matches!(outcome, TurnOutcome::Failed { failure, .. }
                    if failure.kind == TurnFailureKind::Aborted);
                let result = TurnResult::from(outcome);
                let (is_error, text) = match result.end {
                    // A turn that a restart continued after its answer was
                    // saved ends without a `TurnComplete`.
                    TurnEnd::Completed(_) if text.is_empty() => {
                        let saved = self.read.turn_text(outcome.turn_id());
                        (false, saved.unwrap_or_default())
                    }
                    TurnEnd::Completed(_) => (false, text),
                    TurnEnd::Cancelled => (true, text),
                    TurnEnd::Failed(failure) if text.is_empty() || stopped => (true, failure),
                    TurnEnd::Failed(_) => (true, text),
                };
                self.emit_turn_result(hold, is_error, text, result.num_turns, result.usage)?;
            }
            AgentEvent::ControlError { message } if envelope.subagent.is_none() => {
                end_sdk_work(&self.shared);
                if self.terminal_run_id == envelope.presentation() {
                    self.writer
                        .emit_system("warning", serde_json::json!({ "message": message }))?;
                } else {
                    self.emit_turn_result(false, true, message.clone(), 0, TokenUsage::default())?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// What {event} says of a call. {parent_tool_use_id} is the call that spawned
/// the agent it belongs to.
fn tool_call(event: &AgentEvent, parent_tool_use_id: Option<&str>) -> Option<ToolCallPayload> {
    let of = |call: &CallRef, tool: &str, status| ToolCallPayload {
        id: call.id.clone(),
        parent_id: call.parent.clone(),
        tool: tool.to_owned(),
        kind: ToolRegistry::global()
            .get(tool)
            .and_then(|entry| entry.tool.tool_kind().map(str::to_owned)),
        status,
        input: None,
        output: None,
        duration_ms: None,
        parent_tool_use_id: parent_tool_use_id.map(str::to_owned),
    };
    Some(match event {
        AgentEvent::ToolPending { call, name } => of(call, name, ToolCallStatus::Pending),
        AgentEvent::ToolStart(start) => ToolCallPayload {
            input: start.raw_input.clone(),
            ..of(&start.call, &start.tool, ToolCallStatus::Started)
        },
        AgentEvent::ToolDone(done) => {
            let status = if done.is_error {
                ToolCallStatus::Failed
            } else {
                ToolCallStatus::Completed
            };
            ToolCallPayload {
                output: Some(done.output.as_text()),
                duration_ms: done.run.as_ref().map(|run| run.duration.as_millis()),
                ..of(&done.call, &done.tool, status)
            }
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests;
