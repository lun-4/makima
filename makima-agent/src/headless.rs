use makima_providers::PreparedProvider;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use event_listener::Event;
use flume::{Receiver, Sender};
use futures_lite::future;
use makima_config::{ProjectConfig, SessionDefaults};
use makima_domain::ModelPolicy;
use makima_domain::Timeouts;
use makima_domain::id::{MakimaId, SessionRef};
use makima_providers::model::Model;
use makima_providers::provider::BoxFuture;
use makima_providers::{Message, estimate_message_tokens};
use makima_providers::{ModelSettings, ProviderRegistry};
use makima_storage::session_state::{StateChange, StoredCall};
use serde_json::Value;
use tracing::warn;

use crate::actor::{
    ActorError, ActorHistory, AdmissionPreparation, AgentActorHandle, AgentContextSnapshot,
    CompactionHandle, ConfigCommit, PreparedReadiness, SubmissionPresentation, TerminalCheckpoint,
    TurnAdmissionOptions, TurnOrigin, TurnProvenance, run_correlation,
};
use crate::agent::History;
use crate::agent::compaction::{
    self, CompactionCall, CompactionCheckpoint, CompactionInvocation, CompactionMode,
    CompactionOutcome, CompactionReport,
};
use crate::agent::prefix::{PromptFrame, PromptFrames};
use crate::agent::request_inputs::{RequestAssembler, RequestAssembly, RequestInputs};
use crate::agent::{
    Instructions, LoadedInstructions, NO_ADMITTED_CWD_ERR, PromptSlotSource, TurnPromptInputs,
    TurnSetup, build_mode_system_prompt, build_system_prompt_with_def,
};
use crate::cancel::{CancelMap, CancelScope, CancelToken, CancelTrigger, SessionCancellation};
use crate::config_change::{ConfigChangeError, unresolved_model};
#[cfg(test)]
use crate::context::root_context;
use crate::journal::{JournalChange, JournalCommit, JournalIncarnation, SessionJournal};
use crate::manager::{
    ReactivationError, ResidentAgent, ResidentInitialization, ResidentInitializer,
};
use crate::permissions::{PermissionManager, PermissionSnapshot, PluginRuleStore};
use crate::prompt::{ResolvedSlots, TextId};
use crate::session::checkpoint::stored_agent_config;
use crate::session::coordinator::{ModelPreparer, SessionCoordinatorHandle};
use crate::session::options::SessionOptionError;
use crate::session::writer::SessionWriter;
use crate::session::{AnswerRouter, SessionEventPump};
use crate::template::{self, IDENTITY_NAME_VAR, Vars, env_vars_for};
use crate::tools::offload::{OffloadCleanup, OffloadStore};
use crate::tools::{
    Deadline, FileReadTracker, FileWriteLocks, LocalTools, QuestionMode, RequestTools, ToolAbort,
    ToolAudience, ToolContext, ToolFilter, ToolOutputMode, ToolRegistry, TurnToolBindings,
};
use crate::{
    ActorBackend, Agent, AgentConfig, AgentError, AgentEvent, AgentId, AgentInput, AgentLimits,
    AgentManagerHandle, AgentMode, AgentParams, AgentRef, AgentRunParams, BackendResult,
    EffectiveAgentConfig, Envelope, EventSender, HistorySnapshot, McpHandle, McpSession, ModeDef,
    ModeRegistry, PermissionsConfig, RunLedger, RunSettings, SessionMailbox, SharedMessages,
    ToolOutputLines, TurnCancellationReason, TurnContext, TurnFailure, TurnFailureKind, TurnId,
    TurnOutcome, TurnTicket, WorkKind,
};

/// How long a closing session waits for its agents before cancelling them.
pub const SESSION_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const INITIALIZATION_CLOSED: &str = "session ended before initialization";
const TERMINAL_CHECKPOINT_TIMEOUT: &str = "checkpoint timed out";
const NO_TURN_CONFIG: &str = "turn was admitted without an effective agent configuration";
const SETUP_FAILED: &str = "agent turn setup failed";
const MCP_INIT_CANCELLED: &str = "MCP initialization cancelled";
const HEADLESS_CONFIG_UNAVAILABLE: &str = "managed headless configuration unavailable";
const FALLBACK_CHECKPOINT_UNAVAILABLE: &str =
    "restored mode fallback requires a session checkpoint";
const COMPACTION_CANCELLED: &str = "compaction cancelled";
pub const OPERATION_CANCELLED: &str = "operation cancelled";

#[derive(Clone, Default)]
pub struct RootReadiness(Arc<RootInitialization>);

#[derive(Default)]
struct RootInitialization {
    result: OnceLock<Result<AgentRef, String>>,
    changed: Event,
}

impl RootReadiness {
    pub async fn get(&self) -> Result<AgentRef, String> {
        loop {
            let listener = self.0.changed.listen();
            if let Some(result) = self.0.result.get() {
                return result.clone();
            }
            listener.await;
        }
    }

    #[cfg(test)]
    fn current(&self) -> Option<Result<AgentRef, String>> {
        self.0.result.get().cloned()
    }

    fn finish(&self, result: Result<AgentRef, String>) {
        let _ = self.0.result.set(result);
        self.0.changed.notify(usize::MAX);
    }
}

/// Called after provider preparation and root creation, before admissions can run.
pub type RootBinding = Box<
    dyn for<'a> FnOnce(
            AgentManagerHandle,
            AgentRef,
            ToolContext,
            Option<&'a ResidentInitialization>,
        ) -> BoxFuture<'a, Result<(), String>>
        + Send,
>;

#[derive(Default)]
pub enum McpLifecycle {
    #[default]
    Owned,
    Shared {
        init_cancel: CancelToken,
    },
}

pub struct FrontendProfile {
    pub question_mode: QuestionMode,
    pub interactive_reauth: bool,
    pub tool_output_lines: ToolOutputLines,
    pub hold_input_after_failure: bool,
    pub excluded_tools: Vec<&'static str>,
    pub mcp_lifecycle: McpLifecycle,
    /// Emit `ControlError` for frontends that do not display root setup outcomes.
    pub report_setup_errors: bool,
    /// Let plugins attach opt-in tools to the root for its next requests.
    pub tool_attachments: bool,
}

impl Default for FrontendProfile {
    fn default() -> Self {
        Self {
            question_mode: QuestionMode::Headless,
            interactive_reauth: false,
            tool_output_lines: ToolOutputLines::default(),
            hold_input_after_failure: false,
            excluded_tools: Vec::new(),
            mcp_lifecycle: McpLifecycle::Owned,
            report_setup_errors: false,
            tool_attachments: false,
        }
    }
}

impl FrontendProfile {
    /// A frontend with nobody to ask: the question tool is left out.
    pub fn unattended() -> Self {
        Self {
            excluded_tools: vec![crate::tools::QUESTION_TOOL_NAME],
            ..Self::default()
        }
    }

    pub fn tui(tool_output_lines: ToolOutputLines, init_cancel: CancelToken) -> Self {
        Self {
            question_mode: QuestionMode::Elicitation,
            interactive_reauth: true,
            tool_output_lines,
            hold_input_after_failure: true,
            mcp_lifecycle: McpLifecycle::Shared { init_cancel },
            report_setup_errors: true,
            tool_attachments: true,
            ..Self::default()
        }
    }
}

pub struct InteractiveParams {
    pub model: Model,
    pub config: AgentConfig,
    pub permissions_config: PermissionsConfig,
    pub timeouts: Timeouts,
    pub prompt_slots: PromptSlotSource,
    pub profile: FrontendProfile,
    pub mcp_handle: Option<McpHandle>,
    pub initial_wd: PathBuf,
    pub session_id: Option<SessionRef>,
    pub root_id: Option<AgentId>,
    pub journal: Option<Arc<SessionJournal>>,
    pub initial_history: Vec<Message>,
    pub yolo: bool,
    pub system_prompt_override: Option<String>,
    pub append_system_prompt: Option<String>,
    pub defaults: SessionDefaults,
    pub model_policy: Arc<ModelPolicy>,
    pub providers: Arc<ProviderRegistry>,
    pub modes: Arc<crate::ModeRegistry>,
    pub registry: Arc<ToolRegistry>,
    pub plugin_rules: Arc<PluginRuleStore>,
    pub project_config: ProjectConfig,
    pub local_tools: LocalTools,
    pub state_dir: Option<PathBuf>,
    /// Whether the frontend answers permission asks through the answer router. Without
    /// it every ask is denied at once instead of waiting on nobody.
    pub answers: bool,
}

impl InteractiveParams {
    /// A fresh root's params, with the defaults every frontend shares; a
    /// frontend overrides what it decides.
    pub fn new(
        model: Model,
        providers: Arc<ProviderRegistry>,
        model_policy: Arc<ModelPolicy>,
        modes: Arc<crate::ModeRegistry>,
        project_config: ProjectConfig,
        initial_wd: PathBuf,
    ) -> Self {
        Self {
            model,
            config: AgentConfig::default(),
            permissions_config: PermissionsConfig::default(),
            timeouts: Timeouts::default(),
            prompt_slots: PromptSlotSource::default(),
            profile: FrontendProfile::default(),
            mcp_handle: None,
            initial_wd,
            session_id: None,
            root_id: None,
            journal: None,
            initial_history: Vec::new(),
            yolo: false,
            system_prompt_override: None,
            append_system_prompt: None,
            defaults: SessionDefaults::default(),
            model_policy,
            providers,
            modes,
            registry: Arc::clone(ToolRegistry::global()),
            plugin_rules: Arc::default(),
            project_config,
            local_tools: LocalTools::default(),
            state_dir: None,
            answers: false,
        }
    }
}

/// How a `/compact` ended and what it spent, failed or not.
pub struct ManualCompactionReport {
    pub result: Result<(), String>,
    pub cost: Option<f64>,
}

impl ManualCompactionReport {
    fn unrun(error: String) -> Self {
        Self {
            result: Err(error),
            cost: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManualCompactionEvent {
    Started,
    Completed,
    Cancelled,
    Failed(String),
}

pub enum InteractiveControl {
    ManualCompaction {
        instructions: Option<String>,
        output: flume::Sender<ManualCompactionEvent>,
        cancel: CancelToken,
    },
}

#[derive(Clone)]
pub struct InteractiveControlSender {
    root: RootReadiness,
}

impl InteractiveControlSender {
    pub async fn send(&self, control: InteractiveControl) -> Result<(), String> {
        let actor = self
            .root
            .get()
            .await?
            .actor()
            .map_err(|error| error.to_string())?;
        self.send_to(actor, control)
    }

    /// Queues the compaction as a standalone operation and reports when the
    /// actor starts running it and how its handle settles; cancelling
    /// {control}'s token cancels the operation.
    pub fn send_to(
        &self,
        actor: AgentActorHandle,
        control: InteractiveControl,
    ) -> Result<(), String> {
        self.queue(actor, control, false).map(drop)
    }

    /// [`Self::send_to`] whose caller reports the compaction's cost in its
    /// own result when {reported}.
    fn queue(
        &self,
        actor: AgentActorHandle,
        control: InteractiveControl,
        reported: bool,
    ) -> Result<CompactionHandle, String> {
        let InteractiveControl::ManualCompaction {
            instructions,
            output,
            cancel,
        } = control;
        let run_id = actor.reserve_presentation(actor.presentation_id());
        if cancel.is_cancelled() {
            actor.cancel_correlation(&run_correlation(run_id), TurnCancellationReason::User);
        }
        let handle = actor
            .push_compact_reported(run_id, instructions, reported)
            .map_err(|error| error.to_string())?;
        let settled = handle.clone();
        smol::spawn(async move {
            let run = async {
                if handle.started().await {
                    let _ = output.send(ManualCompactionEvent::Started);
                }
                handle.wait().await
            };
            let outcome = future::or(run, async {
                cancel.cancelled().await;
                actor.cancel_compaction(&handle);
                handle.wait().await
            })
            .await;
            let _ = output.send(match outcome {
                CompactionOutcome::Completed { .. } => ManualCompactionEvent::Completed,
                CompactionOutcome::Cancelled => ManualCompactionEvent::Cancelled,
                CompactionOutcome::Failed { message } => ManualCompactionEvent::Failed(message),
            });
        })
        .detach();
        Ok(settled)
    }

    pub async fn compact_to(
        &self,
        actor: AgentActorHandle,
        instructions: Option<String>,
        cancel: CancelToken,
    ) -> ManualCompactionReport {
        let (output, events) = flume::unbounded();
        let handle = match self.queue(
            actor,
            InteractiveControl::ManualCompaction {
                instructions,
                output,
                cancel,
            },
            true,
        ) {
            Ok(handle) => handle,
            Err(error) => return ManualCompactionReport::unrun(error),
        };
        let result = loop {
            match events.recv_async().await {
                Ok(ManualCompactionEvent::Started) => {}
                Ok(ManualCompactionEvent::Completed) => break Ok(()),
                Ok(ManualCompactionEvent::Failed(error)) => break Err(error),
                Ok(ManualCompactionEvent::Cancelled) => break Err(COMPACTION_CANCELLED.into()),
                Err(_) => break Err(OPERATION_CANCELLED.into()),
            }
        };
        ManualCompactionReport {
            result,
            cost: handle.cost(),
        }
    }
}

/// Admits turns on the root like the frontend's input does, without keeping
/// the session alive: plugin-run commands hold one past the frontend's input.
#[derive(Clone)]
pub struct TurnAdmitter {
    root: RootReadiness,
    events: flume::Sender<Envelope>,
    next: Arc<AtomicU64>,
}

impl TurnAdmitter {
    pub async fn admit(&self, input: AgentInput) -> Result<TurnTicket, String> {
        self.ready()
            .await?
            .submit(input)
            .map(|(ticket, _)| ticket)
            .map_err(|error| error.to_string())
    }

    /// Waits for the root, so a frontend can then submit synchronously and
    /// record the turn under its own lock before the turn's events reach it.
    pub async fn ready(&self) -> Result<RootSubmission, String> {
        let root = self.root.get().await?;
        root.wake().await.map_err(|error| error.to_string())?;
        Ok(self.for_actor(root.actor().map_err(|error| error.to_string())?))
    }

    pub fn for_actor(&self, actor: AgentActorHandle) -> RootSubmission {
        RootSubmission {
            actor,
            events: self.events.clone(),
            run: self.next.fetch_add(1, Ordering::Relaxed),
        }
    }
}

/// One submission to a ready root, made the way the TUI's input makes it.
pub struct RootSubmission {
    actor: AgentActorHandle,
    events: flume::Sender<Envelope>,
    run: u64,
}

impl RootSubmission {
    /// Joins the root's compatible turn in flight, or starts one, and returns
    /// the ticket and presentation of the turn that carries {input}. The
    /// frontend shows {input} itself.
    pub fn submit(self, input: AgentInput) -> Result<(TurnTicket, u64), ActorError> {
        self.actor.submit_presented(
            input,
            Some(EventSender::new(self.events)),
            format!("run:{}", self.run),
            TurnAdmissionOptions {
                provenance: TurnProvenance {
                    origin: TurnOrigin::User,
                    ..Default::default()
                },
                presentation: SubmissionPresentation {
                    already_displayed: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
    }
}

#[derive(Clone)]
pub struct InteractiveInputSender {
    admitter: TurnAdmitter,
    _lifetime: flume::Sender<()>,
}

impl InteractiveInputSender {
    pub async fn admit(&self, input: AgentInput) -> Result<TurnTicket, String> {
        self.admitter.admit(input).await
    }

    pub fn admitter(&self) -> TurnAdmitter {
        self.admitter.clone()
    }
}

pub enum WorkCancel {
    Control(CancelTrigger),
    Scope(CancelScope, SessionCancellation),
}

impl WorkCancel {
    pub fn turn_id(&self) -> Option<TurnId> {
        match self {
            Self::Scope(CancelScope::Turn(ticket), _) => Some(ticket.turn_id()),
            _ => None,
        }
    }

    pub fn cancel(self) {
        match self {
            Self::Control(trigger) => trigger.cancel(),
            Self::Scope(scope, cancellation) => {
                if let Err(error) = cancellation.cancel(scope) {
                    warn!(%error, "work cancellation failed");
                }
            }
        }
    }
}

pub struct InteractiveHandle {
    pub manager: AgentManagerHandle,
    pub cancellation: SessionCancellation,
    pub root: RootReadiness,
    pub events: Arc<SessionEventPump>,
    pub(crate) agent_tx: Sender<Envelope>,
    pub(crate) runner_start: Option<Sender<()>>,
    pub(crate) template: Receiver<ToolContext>,
    pub(crate) history: SharedMessages,
    pub(crate) offload: Option<Arc<OffloadStore>>,
    pub tool_names: Vec<String>,
    pub input_tx: InteractiveInputSender,
    pub answers: AnswerRouter,
    pub control_tx: InteractiveControlSender,
    pub session_id: SessionRef,
    pub mailbox: SessionMailbox,
    pub permissions: Arc<PermissionManager>,
    pub offload_cleanup: Option<OffloadCleanup>,
    pub task: smol::Task<()>,
}

impl InteractiveHandle {
    pub async fn initialized_root(&self) -> Result<AgentRef, String> {
        self.root.get().await
    }
}

pub type ProviderPreparation = Box<
    dyn FnOnce(Model) -> BoxFuture<'static, Result<PreparedProvider, crate::AgentError>> + Send,
>;

pub async fn checkpoint_startup_config(
    root: &AgentRef,
    coordinator: &SessionCoordinatorHandle,
) -> Result<Arc<EffectiveAgentConfig>, String> {
    let manager = root.manager();
    let idle = manager
        .prepare_idle_subtree(root.id())
        .map_err(|error| error.to_string())?;
    let source = idle.source_snapshot().map_err(|error| error.to_string())?;
    persist_startup_config(root, coordinator, source.config, source.history).await
}

async fn persist_startup_config(
    root: &AgentRef,
    coordinator: &SessionCoordinatorHandle,
    commit: ConfigCommit,
    history: HistorySnapshot,
) -> Result<Arc<EffectiveAgentConfig>, String> {
    let options = coordinator.read().options().config_values();
    let config = stored_agent_config(&commit.config, options).map_err(|error| error.to_string())?;
    coordinator
        .permissions()
        .map_err(|error| error.to_string())?
        .commit_startup(JournalCommit {
            changes: vec![JournalChange {
                agent: Some(root.id()),
                generation: commit.generation,
                change: StateChange::Config(config),
            }],
            histories: [(root.id(), history.clone())].into(),
            managed_histories: [root.id()].into(),
            ..Default::default()
        })
        .map_err(|error| error.to_string())?;
    coordinator
        .persist_history(history)
        .await
        .map_err(|error| error.to_string())?;
    Ok(commit.config)
}

/// Names {calls} for a line on standard error.
pub fn call_names(calls: &[StoredCall]) -> String {
    calls
        .iter()
        .map(|call| {
            let summary = call.summary.lines().next().unwrap_or_default();
            format!("{}: {summary} ({})", call.tool, call.tool_use_id)
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// The line a headless run writes once no agent ran a turn for {limit} and
/// it interrupted background calls; `None` when it {interrupted} none.
pub fn wait_limit_notice(limit: Option<Duration>, interrupted: &[StoredCall]) -> Option<String> {
    let limit = limit.filter(|_| !interrupted.is_empty())?;
    Some(format!(
        "interrupted background calls after {}s without a turn: {}",
        limit.as_secs(),
        call_names(interrupted)
    ))
}

pub fn default_preparation(providers: Arc<ProviderRegistry>) -> ProviderPreparation {
    Box::new(|model| Box::pin(async move { providers.prepare(model).await }))
}

/// Resolves and prepares the model a session coordinator commits.
pub fn default_model_preparer(providers: Arc<ProviderRegistry>) -> ModelPreparer {
    Arc::new(move |id| {
        let providers = Arc::clone(&providers);
        Box::pin(async move {
            let model = providers.model(&id).map_err(unresolved_model)?;
            providers
                .prepare(model)
                .await
                .map_err(|error| ConfigChangeError::ModelPreparation(error.user_message().into()))
        })
    })
}

#[derive(Default)]
pub struct HeadlessBackendOptions {
    pub persist_turn_results: bool,
    pub child: bool,
    pub system_override: Option<String>,
    pub append_system: Option<String>,
    pub prompt_slots: PromptSlotSource,
    pub local_tools: LocalTools,
    pub mcp: Option<McpSession>,
    pub answers: Option<AnswerRouter>,
}

/// The user's override of the system prompt, and the text they append to it.
#[derive(Clone)]
struct SystemPrompt {
    override_text: Option<Arc<str>>,
    append_text: Option<Arc<str>>,
    modes: Arc<ModeRegistry>,
}

impl SystemPrompt {
    /// Why the turn must not start: without an override, the default
    /// template it would be built from is gone because a plugin failed to
    /// load.
    fn refusal(&self, prompt_inputs: &TurnPromptInputs, live: &ResolvedSlots) -> Option<String> {
        if self.override_text.is_some() {
            return None;
        }
        match prompt_inputs.root_context() {
            Some(context) => context.slots.missing_default_template(),
            None => live.missing_default_template(),
        }
    }

    fn compose(
        &self,
        cwd: &Path,
        identity_name: &str,
        mode: &AgentMode,
        definition: Option<&ModeDef>,
        instructions: &Instructions,
        slots: &ResolvedSlots,
    ) -> String {
        let mut system = self.override_text.as_deref().map_or_else(
            || {
                build_system_prompt_with_def(
                    &env_vars_for(cwd).with_custom(IDENTITY_NAME_VAR, identity_name),
                    definition.unwrap_or(&self.modes.current(mode)),
                    mode,
                    &instructions.text,
                    slots,
                )
            },
            str::to_owned,
        );
        if let Some(append) = &self.append_text {
            system.push_str("\n\n");
            system.push_str(append);
        }
        system
    }

    /// The values [`Self::compose`] builds from. An override holds none,
    /// and the date, folder and platform are only there with the text of
    /// the environment section or of the default template that names them.
    fn frame(
        &self,
        cwd: &Path,
        identity_name: &str,
        mode: &AgentMode,
        definition: Option<&ModeDef>,
        instructions: &Instructions,
        slots: &ResolvedSlots,
    ) -> PromptFrame {
        if self.override_text.is_some() {
            return PromptFrame::default();
        }
        let vars = env_vars_for(cwd).with_custom(IDENTITY_NAME_VAR, identity_name);
        let current = self.modes.current(mode);
        let mode_prompt = build_mode_system_prompt(&vars, definition.unwrap_or(&current), mode);
        let environment = slots.text(TextId::Environment).is_some();
        let template_text = slots
            .default_template()
            .and_then(|name| slots.template(name))
            .map(|entry| entry.template.text.as_str());
        let named = vars
            .entries()
            .filter(|(key, _)| environment || template_text.is_some_and(|text| text.contains(key)))
            .fold(Vars::new(), |named, (key, value)| named.set(key, value));
        let frame = PromptFrame::default()
            .vars(&named)
            .mode(mode, &mode_prompt)
            .instructions(instructions);
        match slots.default_template() {
            Some(template) => frame.template(slots, template, &vars),
            None => frame,
        }
    }
}

pub struct HeadlessBackend {
    params: AgentParams,
    persist_turn_results: bool,
    excluded_tools: Vec<&'static str>,
    tool_attachments: bool,
    hold_input_after_failure: bool,
    report_setup_errors: bool,
    mcp_lifecycle: McpLifecycle,
    mcp_initialized: bool,
    prompt: SystemPrompt,
    setup: TurnSetup,
    answers: Option<AnswerRouter>,
    raw_tx: flume::Sender<Envelope>,
}

impl HeadlessBackend {
    pub fn new(
        mut params: AgentParams,
        profile: FrontendProfile,
        raw_tx: flume::Sender<Envelope>,
        options: HeadlessBackendOptions,
    ) -> Self {
        params.tool_output_lines = profile.tool_output_lines;
        params.question_mode = profile.question_mode;
        params.interactive_reauth = profile.interactive_reauth;
        let setup = TurnSetup {
            registry: Arc::clone(&params.registry),
            local_tools: options.local_tools,
            mcp: options.mcp,
            slots: options.prompt_slots,
            modes: Arc::clone(&params.modes),
            instructions: !options.child,
        };
        Self {
            persist_turn_results: options.persist_turn_results,
            excluded_tools: profile.excluded_tools,
            tool_attachments: profile.tool_attachments && !options.child,
            hold_input_after_failure: profile.hold_input_after_failure,
            report_setup_errors: profile.report_setup_errors,
            mcp_lifecycle: profile.mcp_lifecycle,
            mcp_initialized: false,
            prompt: SystemPrompt {
                override_text: options.system_override.map(Arc::from),
                append_text: options.append_system.map(Arc::from),
                modes: Arc::clone(&params.modes),
            },
            answers: options.answers,
            raw_tx,
            params,
            setup,
        }
    }

    fn event_sender(&self, context: &TurnContext) -> EventSender {
        EventSender::with_identity(self.raw_tx.clone(), Some(context.work))
    }

    async fn initialize_mcp(&mut self) -> bool {
        let McpLifecycle::Shared { init_cancel } = &self.mcp_lifecycle else {
            return true;
        };
        if self.mcp_initialized {
            return true;
        }
        if init_cancel.is_cancelled() {
            return false;
        }
        if let Some(mcp) = &self.setup.mcp {
            if init_cancel.race(mcp.ready()).await.is_err() || init_cancel.is_cancelled() {
                return false;
            }
            mcp.spawn_oauth_for_needs_auth();
        }
        self.mcp_initialized = !init_cancel.is_cancelled();
        self.mcp_initialized
    }

    /// Waits for what the turn's first request needs, until the turn is
    /// cancelled.
    async fn set_up(
        &self,
        context: &mut TurnContext,
        input: &mut AgentInput,
    ) -> Result<Option<Arc<ResolvedSlots>>, AgentError> {
        let admission = &mut context.admission;
        let setup = async {
            match admission {
                Some(admission) => admission.resolve(input, self.setup.mcp.as_ref()).await,
                None => Ok(None),
            }
        };
        context
            .cancel
            .race(setup)
            .await
            .unwrap_or(Err(AgentError::Cancelled))
    }

    /// Fails a turn that cannot run at all, without taking its input.
    fn setup_failed(
        &self,
        context: &TurnContext,
        turn_id: TurnId,
        message: String,
    ) -> BackendResult {
        warn!(%turn_id, error = %message, "{SETUP_FAILED}");
        let failure = TurnFailure {
            kind: TurnFailureKind::Internal,
            diagnostic: message.clone(),
            user_message: message,
            retryable: true,
        };
        if !self.report_setup_errors {
            return BackendResult::SetupFailed(Some(failure));
        }
        if let Some(inbox) = &context.inbox {
            inbox.close();
        }
        let event_tx = self.event_sender(context);
        context.output.set_terminal_sender(event_tx.clone());
        let _ = event_tx.send(AgentEvent::ControlError {
            message: format!("{SETUP_FAILED}: {}", failure.user_message),
        });
        BackendResult::EnteredRun(TurnOutcome::failed(
            context.agent_id,
            turn_id,
            Default::default(),
            0,
            failure,
        ))
    }

    fn cancel_setup(&self, context: &TurnContext, turn_id: TurnId) -> BackendResult {
        if let Some(inbox) = &context.inbox {
            inbox.close();
        }
        context
            .output
            .set_terminal_sender(self.event_sender(context));
        BackendResult::EnteredRun(TurnOutcome::cancelled(
            context.agent_id,
            turn_id,
            Default::default(),
            0,
            context
                .cancel_reason
                .reason()
                .unwrap_or(TurnCancellationReason::User),
        ))
    }

    fn request_source(&self) -> HeadlessRequestSource {
        HeadlessRequestSource {
            params: self.params.clone(),
            prompt: self.prompt.clone(),
            setup: self.setup.clone(),
            answers: self.answers.clone(),
            excluded_tools: self.excluded_tools.clone(),
            tool_attachments: self.tool_attachments,
        }
    }

    fn tools(&self, config: &EffectiveAgentConfig) -> RequestTools {
        self.request_source().tools(config)
    }

    pub fn template(&self, config: &EffectiveAgentConfig) -> ToolContext {
        let tools = self.tools(config);
        ToolContext {
            execution_agent_id: Some(self.params.agent_id),
            provider: Arc::clone(&config.provider),
            model: Arc::new(config.model.clone()),
            event_tx: EventSender::new(self.raw_tx.clone()),
            mode: config.mode.clone(),
            mode_def: config.mode_def.clone().map(Arc::new),
            question_mode: self.params.question_mode,
            interactive_reauth: self.params.interactive_reauth,
            session_id: self.params.session_id.clone(),
            cwd: config.context.cwd().to_path_buf(),
            call: None,
            answers: self.answers.clone(),
            loaded_instructions: Default::default(),
            cancel: CancelToken::none(),
            mcp: self.setup.mcp.clone(),
            deadline: Deadline::default(),
            config: self.params.config.clone(),
            tool_filter: Arc::clone(tools.filter()),
            request_tools: Some(tools),
            tool_output_lines: self.params.tool_output_lines,
            output_mode: ToolOutputMode::Compact,
            permissions: Arc::clone(&self.params.permissions),
            timeouts: self.params.timeouts,
            file_tracker: Arc::clone(&self.params.file_tracker),
            prompt_slots: Arc::clone(&self.params.prompt_slots),
            root_context: self.params.root_context.clone(),
            modes: Arc::clone(&self.params.modes),
            opts: ModelSettings {
                thinking: config.thinking,
                fast: config.fast,
            },
            subagent_cancels: Arc::clone(&self.params.subagent_cancels),
            ledger: Arc::new(RunLedger::default()),
            registry: Arc::clone(&self.params.registry),
            workflow: config.workflow,
            audience: self.params.audience,
            local_tools: Arc::clone(&self.setup.local_tools),
            local_tool_capture: None,
            turn_bindings: Arc::new(TurnToolBindings::capture(
                &self.params.registry,
                &self.setup.local_tools,
                self.setup.mcp.as_ref(),
            )),
            model_policy: Arc::clone(&self.params.model_policy),
            providers: Arc::clone(&self.params.providers),
            file_write_locks: Arc::clone(&self.params.file_write_locks),
            offload: self.params.offload.clone(),
            pending_output_limits: None,
            write_lock_chain: Arc::new(Vec::new()),
            managed_turn: None,
            advertised_attachments: None,
            tool_claim: None,
            pre_tool_call: self.params.registry.pre_tool_call_hook(),
            tool_abort: ToolAbort::default(),
            withheld_tools: Arc::default(),
        }
    }

    async fn compact(
        &self,
        history: ActorHistory<'_>,
        context: &TurnContext,
        instructions: Option<&str>,
        event_tx: &EventSender,
    ) -> CompactionReport {
        let Some(config) = &context.policy else {
            return CompactionReport::unrun(CompactionOutcome::failed(NO_TURN_CONFIG));
        };
        let previous = history.snapshot().clone();
        let session = self
            .params
            .session_id
            .as_ref()
            .filter(|_| self.persist_turn_results);
        let call = CompactionCall {
            strategy: compaction::strategy_name(config.compaction.as_deref(), &self.params.config),
            instructions: compaction::compaction_instructions(&self.params.config, instructions),
            context_size: estimate_message_tokens(&previous.messages, &config.model.image_limits),
            context_window: Some(config.model.context_window),
            invocation: CompactionInvocation::new(
                context.agent_id,
                previous,
                context.request_inputs.clone(),
                context.managed_turn.clone(),
                context.cancel.clone(),
            ),
        };
        event_tx.try_send(AgentEvent::CompactionStarted {
            strategy: call.strategy.clone(),
            context_size: call.context_size,
            context_window: config.model.context_window,
        });
        compaction::run_compaction(
            history,
            self.params.registry.compaction_strategy(),
            call,
            CompactionMode::Standalone,
            &self.params.config,
            &config.provider,
            session.map(|session| -> CompactionCheckpoint<'_> {
                let session = session.id();
                Box::new(move |snapshot| Box::pin(persist_history(session, snapshot)))
            }),
        )
        .await
    }
}

/// What a headless turn builds its request from, shared by the turn and by
/// idle assembly so both send the same request.
#[derive(Clone)]
struct HeadlessRequestSource {
    params: AgentParams,
    prompt: SystemPrompt,
    setup: TurnSetup,
    answers: Option<AnswerRouter>,
    excluded_tools: Vec<&'static str>,
    tool_attachments: bool,
}

impl HeadlessRequestSource {
    fn tools(&self, config: &EffectiveAgentConfig) -> RequestTools {
        let build = if self.tool_attachments {
            RequestTools::build_for_tui
        } else {
            RequestTools::build
        };
        build(
            &self.params.registry,
            &template::env_vars_for(config.context.cwd()),
            &config.model,
            &self.params.config,
            &self.excluded_tools,
            config.workflow,
            self.setup.mcp.is_some(),
        )
    }

    fn agent<'h>(
        self,
        history: ActorHistory<'h>,
        event_tx: EventSender,
        config: &EffectiveAgentConfig,
        prompt_inputs: &TurnPromptInputs,
        slots: Arc<ResolvedSlots>,
        build: impl FnOnce(AgentParams, AgentRunParams<'h>, LoadedInstructions) -> Agent<'h>,
    ) -> Agent<'h> {
        let root_context = prompt_inputs.root_context();
        let instructions = root_context
            .as_ref()
            .map(|context| context.instructions.clone())
            .unwrap_or_else(|| prompt_inputs.instructions.clone());
        let slots = root_context
            .as_ref()
            .map(|context| Arc::clone(&context.slots))
            .unwrap_or(slots);
        let cwd = config.context.cwd();
        let identity_name = &self.params.config.identity_name;
        let definition = config.mode_def.as_ref();
        let system = self.prompt.compose(
            cwd,
            identity_name,
            &config.mode,
            definition,
            &instructions,
            &slots,
        );
        let observed = prompt_inputs.observed_context();
        let (current_instructions, current_slots) = observed
            .as_ref()
            .map_or((&instructions, &slots), |observed| {
                (&observed.instructions, &observed.slots)
            });
        let frame = |instructions, slots| {
            self.prompt.frame(
                cwd,
                identity_name,
                &config.mode,
                definition,
                instructions,
                slots,
            )
        };
        let frames = PromptFrames {
            system: frame(&instructions, &slots),
            current: frame(current_instructions, current_slots),
        };
        let tools = self.tools(config);
        let mut params = self.params;
        params.prompt_slots = slots;
        build(
            params,
            AgentRunParams {
                history,
                system,
                event_tx,
                tools,
            },
            instructions.loaded,
        )
        .with_prompt_frames(frames)
        .with_answers(self.answers)
        .with_local_tools(Arc::clone(&self.setup.local_tools))
        .with_mcp(self.setup.mcp)
    }

    async fn assemble(self, mut assembly: RequestAssembly) -> Result<RequestInputs, AgentError> {
        let mut input = AgentInput::new(String::new(), Vec::new());
        let slots = assembly
            .admission
            .resolve(&mut input, self.setup.mcp.as_ref())
            .await?;
        let (Some(slots), Some(prompt_inputs)) = (slots, assembly.admission.prompt_inputs.clone())
        else {
            return Err(AgentError::Config {
                message: NO_ADMITTED_CWD_ERR.into(),
            });
        };
        let mut history = History::new(Vec::new());
        let (events, _) = flume::unbounded();
        let policy = Arc::clone(&assembly.policy);
        let mut agent = self.agent(
            ActorHistory::new(&mut history),
            EventSender::new(events),
            &policy,
            &prompt_inputs,
            slots,
            |params, run, loaded| Agent::for_assembly(params, run, &assembly, loaded),
        );
        agent.assemble_next_request().await
    }
}

impl ActorBackend for HeadlessBackend {
    fn request_assembler(&self) -> Option<RequestAssembler> {
        let source = self.request_source();
        Some(Arc::new(move |assembly| {
            Box::pin(source.clone().assemble(assembly))
        }))
    }

    fn hold_input_after_failure(&self) -> bool {
        self.hold_input_after_failure
    }

    fn context_event_sender(&self) -> Option<EventSender> {
        Some(EventSender::new(self.raw_tx.clone()))
    }

    fn persist_turn_results(&self) -> bool {
        self.persist_turn_results
    }

    fn terminal_checkpoint(&self) -> Option<TerminalCheckpoint> {
        if !self.persist_turn_results {
            return None;
        }
        let session_id = self.params.session_id.as_ref()?.id();
        let timeout = self.params.timeouts.low_speed;
        Some(Arc::new(move |snapshot| {
            Box::pin(async move {
                future::or(
                    async {
                        if let Some(journal) = snapshot.journal {
                            journal
                                .wait_terminal_conversion(
                                    snapshot.result.outcome.agent_id(),
                                    snapshot.result.outcome.turn_id(),
                                )
                                .await?;
                            if journal.has_writer() {
                                return journal.flush().await;
                            }
                        }
                        persist_history(session_id, snapshot.history).await
                    },
                    async {
                        smol::Timer::after(timeout).await;
                        Err(TERMINAL_CHECKPOINT_TIMEOUT.to_owned())
                    },
                )
                .await
            })
        }))
    }

    fn offload_store(&self) -> Option<Arc<OffloadStore>> {
        self.params.offload.clone()
    }

    fn admission_preparation(&self) -> Option<AdmissionPreparation> {
        Some(self.setup.clone().preparation())
    }

    fn prepared_readiness(&self) -> Option<PreparedReadiness> {
        Some(TurnSetup::readiness())
    }

    fn run_turn<'a>(
        &'a mut self,
        history: ActorHistory<'a>,
        mut context: TurnContext,
        mut input: AgentInput,
        _work: WorkKind,
    ) -> BoxFuture<'a, BackendResult> {
        Box::pin(async move {
            let turn_id = context.turn_id.unwrap_or_else(TurnId::generate);
            let event_tx = self.event_sender(&context);
            if let Some(config) = &context.policy
                && !context.cancel.is_cancelled()
            {
                event_tx.try_send(AgentEvent::ModelSwitched {
                    model: config.model.id.clone(),
                    context_window: config.model.context_window,
                });
            }
            // The frontend lets go of the session while it closes. The turn
            // may not be suspended yet, but its input stays in the journal.
            if let Ok(false) = context.cancel.race(self.initialize_mcp()).await {
                return self.setup_failed(&context, turn_id, MCP_INIT_CANCELLED.into());
            }
            let (slots, setup_error) = match self.set_up(&mut context, &mut input).await {
                Ok(slots) => (slots.unwrap_or_default(), None),
                Err(error) => (Arc::default(), Some(error)),
            };
            let cancelled = matches!(setup_error, Some(AgentError::Cancelled));
            if setup_error.is_some() && context.is_suspended() {
                return self.cancel_setup(&context, turn_id);
            }
            let prompt_inputs = context
                .admission
                .as_ref()
                .and_then(|admission| admission.prompt_inputs.as_ref());
            let (config, prompt_inputs) = match (&context.policy, prompt_inputs) {
                (Some(config), Some(prompt_inputs)) => (config, prompt_inputs),
                _ if cancelled => return self.cancel_setup(&context, turn_id),
                (policy, _) => {
                    let message = setup_error.map_or_else(
                        || match policy {
                            Some(_) => NO_ADMITTED_CWD_ERR.into(),
                            None => NO_TURN_CONFIG.into(),
                        },
                        |error| error.user_message(),
                    );
                    return self.setup_failed(&context, turn_id, message);
                }
            };
            if let Some(error) = setup_error.as_ref().filter(|_| !cancelled) {
                warn!(%turn_id, %error, "{SETUP_FAILED}");
            }
            if let Some(reason) = self.prompt.refusal(prompt_inputs, &slots) {
                return self.setup_failed(&context, turn_id, reason);
            }
            context.output.set_terminal_sender(event_tx.clone());
            let mut agent = self
                .request_source()
                .agent(
                    history,
                    event_tx.clone(),
                    config,
                    prompt_inputs,
                    slots,
                    |params, run, loaded| Agent::for_actor_turn(params, run, &context, loaded),
                )
                .with_setup_error(setup_error);
            let outcome = agent.run(turn_id, input).await;
            drop(agent);
            BackendResult::EnteredRun(outcome)
        })
    }

    fn run_compact<'a>(
        &'a mut self,
        history: ActorHistory<'a>,
        context: TurnContext,
        instructions: Option<&'a str>,
    ) -> BoxFuture<'a, BackendResult> {
        Box::pin(async move {
            let event_tx = self.event_sender(&context);
            if let Some(config) = &context.policy {
                event_tx.try_send(AgentEvent::ModelSwitched {
                    model: config.model.id.clone(),
                    context_window: config.model.context_window,
                });
            }
            let report = self
                .compact(history, &context, instructions, &event_tx)
                .await;
            BackendResult::Compacted(report, Some(event_tx))
        })
    }
}

async fn persist_history(
    session_id: MakimaId,
    history: crate::agent::HistorySnapshot,
) -> Result<(), String> {
    SessionCoordinatorHandle::resolve(session_id)
        .map_err(|error| error.to_string())?
        .persist_history(history)
        .await
        .map_err(|error| error.to_string())
}

struct ManagedLifetime {
    manager: AgentManagerHandle,
    root: RootReadiness,
    cleanup: Option<OffloadCleanup>,
    children: Arc<CancelMap<String>>,
}

impl ManagedLifetime {
    fn offload_cleanup(&self) -> Option<&OffloadCleanup> {
        self.cleanup
            .as_ref()
            .filter(|_| self.manager.journal().session_id().is_none())
    }
}

impl Drop for ManagedLifetime {
    fn drop(&mut self) {
        self.root.finish(Err(INITIALIZATION_CLOSED.into()));
        if self.manager.journal().session_id().is_none() {
            self.children.cancel_all();
        }
        if let Some(cleanup) = self.offload_cleanup() {
            cleanup.request();
        }
        let manager = self.manager.clone();
        smol::spawn(async move {
            manager.suspend(SESSION_SHUTDOWN_TIMEOUT).await;
        })
        .detach();
    }
}

async fn drain_offload(cleanup: Option<&OffloadCleanup>) {
    if let Some(cleanup) = cleanup {
        cleanup.request();
        let _ = cleanup.wait().await;
    }
}

fn session_offload(state_dir: Option<&Path>, session: &SessionRef) -> Option<Arc<OffloadStore>> {
    state_dir.map(|root| Arc::new(OffloadStore::for_session(root, session)))
}

pub fn spawn_interactive_with_binding(
    params: InteractiveParams,
    prepare: ProviderPreparation,
    history: Option<HistorySnapshot>,
    binding: Option<RootBinding>,
) -> InteractiveHandle {
    spawn_session_runner(
        params,
        prepare,
        history,
        binding,
        true,
        None,
        Default::default(),
    )
}

pub fn spawn_interactive_with_checkpoint(
    params: InteractiveParams,
    prepare: ProviderPreparation,
    history: Option<HistorySnapshot>,
    binding: Option<RootBinding>,
    checkpoint: Arc<SessionWriter>,
) -> InteractiveHandle {
    spawn_session_runner(
        params,
        prepare,
        history,
        binding,
        true,
        Some(checkpoint),
        Default::default(),
    )
}

#[cfg(test)]
#[cfg(test)]
pub(crate) fn spawn_nonpersistent_with_binding(
    params: InteractiveParams,
    prepare: ProviderPreparation,
    binding: Option<RootBinding>,
) -> InteractiveHandle {
    spawn_session_runner(
        params,
        prepare,
        None,
        binding,
        false,
        None,
        Default::default(),
    )
}

#[derive(Default)]
pub(crate) struct SessionRunnerSettings {
    pub permissions: Option<Arc<PermissionManager>>,
    pub mailbox: Option<SessionMailbox>,
    pub file_write_locks: Option<Arc<FileWriteLocks>>,
    pub offload: Option<Arc<OffloadStore>>,
    pub effective_config: Option<EffectiveAgentConfig>,
    pub deferred: bool,
    // The trigger paired with the token passed to FrontendProfile::tui.
    pub init_trigger: Option<CancelTrigger>,
}

pub(crate) fn spawn_session_runner(
    mut params: InteractiveParams,
    prepare: ProviderPreparation,
    history: Option<HistorySnapshot>,
    binding: Option<RootBinding>,
    persist_turn_results: bool,
    checkpoint: Option<Arc<SessionWriter>>,
    settings: SessionRunnerSettings,
) -> InteractiveHandle {
    let SessionRunnerSettings {
        permissions,
        mailbox,
        file_write_locks,
        offload,
        effective_config,
        deferred,
        init_trigger,
    } = settings;
    let session_ref = params
        .session_id
        .clone()
        .unwrap_or_else(|| SessionRef::from(MakimaId::generate()));
    let mailbox = mailbox.unwrap_or_else(|| SessionMailbox::new(session_ref.id()));
    let file_write_locks = file_write_locks.unwrap_or_else(|| {
        let state_dir = params.state_dir.as_deref();
        Arc::new(state_dir.map_or_else(FileWriteLocks::new, FileWriteLocks::across))
    });
    let limits = AgentLimits {
        max_concurrent_agent_turns: params.config.max_concurrent_agent_turns.max(1),
        max_agent_depth: params.config.max_agent_depth,
        max_children_per_agent: params.config.max_children_per_agent,
        max_active_agents: params.config.max_active_agents,
        max_retained_agents: params.config.max_retained_agents,
    };
    let journal = params.journal.take().unwrap_or_else(|| {
        if persist_turn_results {
            Arc::default()
        } else {
            Arc::new(SessionJournal::nonpersistent())
        }
    });
    let preserve_offload = journal.session_id().is_some();
    let snapshot = journal.snapshot();
    let root_id = params
        .root_id
        .or_else(|| snapshot.root_agent_id())
        .unwrap_or_else(AgentId::generate);
    let restored_graph = snapshot.agent_revisions.iter().next().is_some();
    let history = snapshot
        .histories
        .get(&root_id)
        .cloned()
        .or(history)
        .unwrap_or_else(|| HistorySnapshot::new(std::mem::take(&mut params.initial_history)));
    let history = Arc::new(arc_swap::ArcSwap::from_pointee(history));
    let mut restored_config = None;
    let mut restored_permissions = PermissionSnapshot::default();
    let manager = if restored_graph {
        snapshot
            .fold()
            .map_err(|error| error.to_string())
            .and_then(|view| {
                if permissions.is_none()
                    && let Some(scope) = view.scopes.get(&None)
                {
                    restored_permissions =
                        PermissionSnapshot::from_stored(&scope.rules, scope.yolo)
                            .map_err(|error| error.to_string())?;
                }
                if effective_config.is_none() {
                    restored_config = view
                        .scopes
                        .get(&Some(root_id))
                        .and_then(|scope| scope.config.clone());
                }
                if let Some(stored) = &mut restored_config {
                    if checkpoint.is_some() {
                        stored.model = params.model.id.clone();
                    } else {
                        let model = params
                            .providers
                            .model(&stored.model)
                            .map_err(|error| error.to_string())?;
                        if !model.allowed_by(&params.model_policy) {
                            return Err(SessionOptionError::PolicyRejected(
                                stored.model.to_string().into(),
                            )
                            .to_string());
                        }
                        params.model = model;
                    }
                    params.initial_wd = PathBuf::from(&stored.cwd);
                    params.defaults = SessionDefaults {
                        fast: stored.fast,
                        workflow: stored.workflow,
                        thinking: stored.thinking,
                    };
                }
                AgentManagerHandle::restore_graph(limits, journal, view, snapshot.histories.clone())
                    .map_err(|error| error.to_string())
            })
    } else {
        AgentManagerHandle::new_with_journal(limits, journal).map_err(|error| error.to_string())
    };
    let startup_error = manager.as_ref().err().cloned();
    let manager = manager.unwrap_or_else(|_| {
        AgentManagerHandle::new(AgentLimits::default()).expect("default agent limits are valid")
    });
    if params.profile.tool_attachments {
        manager.enable_tool_attachments();
    }
    let root = RootReadiness::default();
    let (guard, events) = crate::types::event_stream();
    let agent_tx = guard.tx().clone();
    let (lifetime_tx, lifetime_rx) = flume::unbounded();
    let input_tx = InteractiveInputSender {
        admitter: TurnAdmitter {
            root: root.clone(),
            events: agent_tx.clone(),
            next: Arc::new(AtomicU64::new(0)),
        },
        _lifetime: lifetime_tx,
    };
    let control_tx = InteractiveControlSender { root: root.clone() };
    let answers = AnswerRouter::default();
    let backend_answers = params.answers.then(|| answers.clone());
    let permissions = permissions.unwrap_or_else(|| {
        let mut permission_config = params.permissions_config.clone();
        permission_config.yolo |= params.yolo;
        let permissions = Arc::new(PermissionManager::new(
            permission_config,
            effective_config.as_ref().map_or_else(
                || params.initial_wd.clone(),
                |config| config.context.cwd().to_path_buf(),
            ),
            params.project_config.clone(),
            Arc::clone(&params.plugin_rules),
        ));
        permissions.restore(restored_permissions);
        permissions
    });
    let (offload, cleanup) = match offload {
        Some(store) => (Some(store), None),
        None => {
            let store = session_offload(params.state_dir.as_deref(), &session_ref);
            let cleanup = store
                .as_ref()
                .filter(|_| !preserve_offload)
                .map(|store| OffloadCleanup::new(Arc::clone(store)));
            (store, cleanup)
        }
    };
    let children = Arc::new(CancelMap::new());
    let cancellation = SessionCancellation::new(
        manager.clone(),
        root_id,
        Arc::clone(&children),
        init_trigger,
    );
    let lifetime = ManagedLifetime {
        manager: manager.clone(),
        root: root.clone(),
        cleanup: cleanup.clone(),
        children: Arc::clone(&children),
    };
    let (cwd, model, workflow) = effective_config.as_ref().map_or(
        (
            params.initial_wd.as_path(),
            &params.model,
            params.defaults.workflow,
        ),
        |config| (config.context.cwd(), &config.model, config.workflow),
    );
    let tools = RequestTools::build(
        &params.registry,
        &template::env_vars_for(cwd),
        model,
        &params.config,
        &params.profile.excluded_tools,
        workflow,
        params.mcp_handle.is_some(),
    );
    let mcp = params
        .mcp_handle
        .clone()
        .map(|handle| McpSession::new(handle, &history.load().messages));
    let tool_names = advertised_tool_names(tools.definitions(), tools.filter(), mcp.as_ref());
    let offload_cleanup = cleanup;
    let (template_tx, template) = flume::bounded(1);
    let (start, started) = flume::bounded(1);
    let (runner_start, automatic_start) = if deferred {
        (Some(start), None)
    } else {
        (None, Some(start))
    };
    let task = smol::spawn({
        let manager = manager.clone();
        let root = root.clone();
        let permissions = Arc::clone(&permissions);
        let mailbox = mailbox.clone();
        let session_ref = session_ref.clone();
        let offload = offload.clone();
        let history = Arc::clone(&history);
        let raw_tx = agent_tx.clone();
        async move {
            let _lifetime = lifetime;
            let owns_mcp = matches!(params.profile.mcp_lifecycle, McpLifecycle::Owned);
            let initialized = async {
                if let Some(error) = startup_error {
                    return Err(error);
                }
                if let Some(store) = &offload {
                    manager
                        .bind_result_store(Arc::clone(store))
                        .map_err(|error| error.to_string())?;
                }
                let config = if let Some(config) = effective_config {
                    config
                } else {
                    let prepared = prepare(params.model.clone())
                        .await
                        .map_err(|error| error.user_message())?;
                    if let Some(stored) = restored_config {
                        let restored = crate::plan_state::prepare_restore_for_agent(
                            &snapshot.fold().map_err(|error| error.to_string())?,
                            root_id,
                            &stored.mode,
                            &params.modes,
                        )
                        .map_err(|error| error.to_string())?;
                        if let Some(warning) = restored.warning {
                            warn!(%warning, "saved mode restoration fell back to read-only");
                            let _ = raw_tx.send(Envelope {
                                event: AgentEvent::ControlError { message: warning },
                                subagent: None,
                                identity: None,
                            });
                        }
                        EffectiveAgentConfig::from_stored(
                            &stored,
                            prepared,
                            (restored.mode, restored.definition),
                        )
                        .map_err(|error| error.to_string())?
                    } else {
                        EffectiveAgentConfig::new(
                            RunSettings {
                                provider: prepared.provider,
                                model: prepared.model,
                                fast: params.defaults.fast,
                                workflow: params.defaults.workflow,
                                thinking: params.defaults.thinking.into(),
                            },
                            AgentMode::Build,
                        )
                        .with_context(AgentContextSnapshot::new(params.initial_wd.clone()))
                        .with_mode_def(Some(params.modes.current(&AgentMode::Build)))
                    }
                }
                .normalize_initial_mode();
                let config = match config.compaction {
                    Some(_) => config,
                    None => config.with_compaction(Some(params.config.compaction_strategy.clone())),
                };
                let mode_fallback =
                    restored_graph && crate::modes::is_read_only_fallback(&config.mode);
                if mode_fallback {
                    manager
                        .suppress_root_continuations()
                        .map_err(|error| error.to_string())?;
                }
                let backend = HeadlessBackend::new(
                    AgentParams {
                        agent_id: root_id,
                        provider: Arc::clone(&config.provider),
                        model: config.model.clone(),
                        config: params.config,
                        tool_output_lines: ToolOutputLines::default(),
                        permissions,
                        session_id: Some(session_ref.clone()),
                        mailbox: Some(mailbox),
                        timeouts: params.timeouts,
                        file_tracker: FileReadTracker::fresh(),
                        prompt_slots: Arc::default(),
                        root_context: None,
                        modes: Arc::clone(&params.modes),
                        subagent_cancels: children,
                        registry: params.registry,
                        audience: ToolAudience::MAIN,
                        question_mode: QuestionMode::Headless,
                        interactive_reauth: false,
                        model_policy: params.model_policy,
                        providers: params.providers,
                        file_write_locks,
                        offload,
                        managed_turn: None,
                    },
                    params.profile,
                    raw_tx.clone(),
                    HeadlessBackendOptions {
                        persist_turn_results,
                        child: false,
                        system_override: params.system_prompt_override,
                        append_system: params.append_system_prompt,
                        prompt_slots: params.prompt_slots,
                        local_tools: params.local_tools,
                        mcp,
                        answers: backend_answers,
                    },
                );
                let mut template = backend.template(&config);
                let reference = if restored_graph {
                    let manager_for_binding = manager.clone();
                    let binding_template = template.clone();
                    let initialize: ResidentInitializer =
                        Box::new(move |installed: ResidentInitialization| {
                            Box::pin(async move {
                                manager_for_binding
                                    .validate_activation(&installed.incarnation)
                                    .map_err(|error| {
                                        ReactivationError::Initialization(error.to_string())
                                    })?;
                                let journal = manager_for_binding.journal();
                                binding_template
                                    .permissions
                                    .bind_journal(
                                        Arc::clone(&journal),
                                        Some(JournalIncarnation {
                                            agent: installed.incarnation.agent_id,
                                            reservation: installed.incarnation.reservation,
                                        }),
                                    )
                                    .map_err(|error| {
                                        ReactivationError::Initialization(error.to_string())
                                    })?;
                                let incarnation = JournalIncarnation {
                                    agent: installed.incarnation.agent_id,
                                    reservation: installed.incarnation.reservation,
                                };
                                if let Some(binding) = binding {
                                    binding(
                                        manager_for_binding,
                                        installed.agent.clone(),
                                        binding_template,
                                        Some(&installed),
                                    )
                                    .await
                                    .map_err(ReactivationError::Initialization)?;
                                }
                                if deferred || !mode_fallback {
                                    return Ok(());
                                }
                                let actor = installed.actor.clone();
                                installed
                                    .finish_with(async move {
                                        let checkpoint = checkpoint.ok_or_else(|| {
                                            ReactivationError::Initialization(
                                                FALLBACK_CHECKPOINT_UNAVAILABLE.into(),
                                            )
                                        })?;
                                        let commit = actor.config_snapshot().ok_or_else(|| {
                                            ReactivationError::Initialization(
                                                HEADLESS_CONFIG_UNAVAILABLE.into(),
                                            )
                                        })?;
                                        let stored =
                                            stored_agent_config(&commit.config, Default::default())
                                                .map_err(|error| {
                                                    ReactivationError::Initialization(
                                                        error.to_string(),
                                                    )
                                                })?;
                                        let (_startup_trigger, startup_cancel) = CancelToken::new();
                                        let expected_incarnation = incarnation.clone();
                                        let prepared = journal
                                            .prepare_with(move |current| {
                                                let mut stored = stored;
                                                if let Some(latest) =
                                                    current.state.iter().rev().find_map(|record| {
                                                        match &record.change {
                                                            StateChange::Config(config)
                                                                if record.agent
                                                                    == Some(incarnation.agent) =>
                                                            {
                                                                Some(config)
                                                            }
                                                            _ => None,
                                                        }
                                                    })
                                                {
                                                    stored.options = latest.options.clone();
                                                }
                                                JournalCommit {
                                                    incarnations: vec![incarnation.clone()],
                                                    changes: vec![JournalChange {
                                                        agent: Some(incarnation.agent),
                                                        generation: commit.generation,
                                                        change: StateChange::Config(stored),
                                                    }],
                                                    ..Default::default()
                                                }
                                            })
                                            .await
                                            .map_err(|error| {
                                                ReactivationError::Initialization(error.to_string())
                                            })?;
                                        checkpoint
                                            .publish_prepared(
                                                prepared,
                                                startup_cancel,
                                                expected_incarnation,
                                                Arc::clone(&journal),
                                            )
                                            .await
                                            .map_err(|error| {
                                                ReactivationError::Initialization(error.to_string())
                                            })?;
                                        Ok(())
                                    })
                                    .await
                            })
                        });
                    manager
                        .ensure_resident_with(root_id, move |_| async move {
                            Ok(ResidentAgent {
                                backend: Box::new(backend),
                                config,
                                shared_messages: Some(history),
                                start: Some(started),
                                initialize: Some(initialize),
                            })
                        })
                        .await
                        .map_err(|error| error.to_string())?
                } else {
                    let initial_history = history.load().messages.as_ref().clone();
                    let reference = manager
                        .create_root_deferred_with_id_and_config(
                            root_id,
                            Some(config),
                            initial_history,
                            Some(history),
                            |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(backend)),
                            started,
                        )
                        .await
                        .map_err(|error| error.to_string())?;
                    template.execution_agent_id = Some(reference.id());
                    let journal = manager.journal();
                    template
                        .permissions
                        .bind_journal(
                            Arc::clone(&journal),
                            Some(journal.incarnation(reference.id())),
                        )
                        .map_err(|error| error.to_string())?;
                    if let Some(binding) = binding {
                        binding(manager.clone(), reference.clone(), template.clone(), None).await?;
                    }
                    reference
                };
                // Startup cannot wait for a frontend to receive the template.
                let _ = template_tx.try_send(template);
                root.finish(Ok(reference));
                if let Some(start) = automatic_start {
                    start
                        .try_send(())
                        .map_err(|_| INITIALIZATION_CLOSED.to_owned())?;
                }
                Ok::<_, String>(())
            }
            .await;
            drop(template_tx);
            match initialized {
                Ok(_) => {
                    let _ = lifetime_rx.recv_async().await;
                }
                Err(message) => {
                    root.finish(Err(message.clone()));
                    let _ = EventSender::new(raw_tx).send(AgentEvent::ControlError { message });
                }
            }
            manager.suspend(SESSION_SHUTDOWN_TIMEOUT).await;
            if owns_mcp && let Some(handle) = params.mcp_handle {
                handle.shutdown().await;
            }
            drain_offload(_lifetime.offload_cleanup()).await;
            drop(guard);
        }
    });
    let events = SessionEventPump::new(events.into_receiver());
    InteractiveHandle {
        manager,
        cancellation,
        root,
        events,
        agent_tx,
        runner_start,
        template,
        history,
        offload,
        tool_names,
        input_tx,
        answers,
        control_tx,
        session_id: session_ref,
        mailbox,
        permissions,
        offload_cleanup,
        task,
    }
}

fn advertised_tool_names(
    tools: &Value,
    filter: &ToolFilter,
    mcp: Option<&McpSession>,
) -> Vec<String> {
    let mut probe = tools.clone();
    if let Some(mcp) = mcp {
        mcp.extend_tools(filter, &mut probe);
    }
    extract_tool_names(&probe)
}

fn extract_tool_names(tools: &Value) -> Vec<String> {
    tools
        .as_array()
        .map(|array| {
            array
                .iter()
                .filter_map(|tool| tool.get("name").and_then(Value::as_str).map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
pub(crate) mod tests;
