use makima_agent::CompactionOutcome;
use makima_agent::SessionMailbox;
use makima_agent::SubmitWhen;
use makima_agent::agent::compaction::{
    self, CompactionCall, CompactionError, CompactionInvocation, CompactionMode,
    CompactionReplacement, CompactionStatus, CompactionStrategy, InstalledCompactionStrategy,
};
use makima_agent::config_change::ConfigChangeError;
use makima_agent::manager::AgentResidency;
use makima_agent::permissions::{PERMISSION_DENIED_PREFIX, PermissionManager};
use makima_agent::session::coordinator::{
    ConfigMutation, SessionCheckpoint, SessionCoordinatorHandle, SessionCoordinatorParams,
    SessionOptionCatalog, builtin_option_definitions,
};
use makima_agent::session::options::SessionOptionError;
use makima_agent::test_util::poll_until;
use makima_agent::{
    ActorBackend, Agent, AgentId, AgentInput, AgentLimits, AgentManagerHandle, AgentMode,
    AgentParams, AgentRunParams, BackendResult, ControlWork, DoneReason, GraphLifecycle,
    ManagerError, ModeId, RunLedger, RunSettings, TurnCancellationReason, TurnContext, TurnId,
    TurnOutcome, WorkKind,
    actor::{
        ActorEvent, ActorHistory, AdmissionPreparation, AgentContextSnapshot, DeliveryStatus,
        EffectiveAgentConfig, PreparedReadiness, TurnOrigin, TurnProvenance,
    },
    agent::{PromptSlotSource, TurnSetup},
    cancel::CancelToken,
    tools::{
        PLAN_WRITE_RESTRICTED, RequestTools, ToolContext, ToolOutputMode, ToolRegistry,
        hook::HOOK_FAILED_REJECTION, test_support::mock_tool,
    },
};
use makima_commands::CommandInvocation;
use makima_config::{PermissionsConfig, ProjectConfig};
use makima_lua::test_support::{EventHandleTestExt, PluginHostTestExt};
use makima_lua::{
    PluginHost, UNKNOWN_STRATEGY_ERROR, UiAction,
    agent_errors::AgentApiError,
    orchestration::{
        AgentOrchestration, ConfigMutationReserver, OrchestrationServices, TrustedTarget,
        TurnCompletion, TurnCompletionFuture, nonpersistent_config_mutation,
    },
    test_support::{InMemoryFs, run_command},
};
use makima_providers::PreparedProvider;
use makima_providers::{
    AgentError, ContentBlock, Effort, Invocation, InvocationPurpose, Message, Model,
    ObservationSource, ProviderEvent, RequestDelivery, RequestOptions, RetryKind, Role, StopReason,
    StreamResponse, ThinkingConfig, TokenUsage,
    provider::{BoxFuture, Provider, Timeouts},
};
use makima_storage::StateDir;
use makima_storage::checkpoint::{
    CheckpointAck, CheckpointClaim, CheckpointError, CheckpointFuture, CheckpointPublication,
    CheckpointRequest, CheckpointWriter,
};
use makima_storage::conversation::{ConversationLink, ConversationRelation};
use makima_storage::defaults::DefaultsStore;
use makima_storage::id::{MakimaId, SessionRef};
use makima_storage::plans::PLANS_DIR;
use makima_storage::session_state::{StateChange, StoredAgentLifecycle, StoredToolRoute};
use makima_storage::sessions::{HistorySnapshot, read_prefs};
use serde_json::{Value, json};
use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

mod common;

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
/// Only guards against hangs; generous so a loaded runner cannot trip it.
const TEST_TIMEOUT: Duration = Duration::from_secs(30);
const SYSTEM: &str = "deterministic child system";
const FIRST_REPLY: &str = "first gated reply";
const SECOND_REPLY: &str = "second gated reply";
const CAPTURE_TOOL: &str = "capture_result";
const CAPTURE_REPLY: &str = "structured response committed";
const UPDATED_MODEL: &str = "anthropic/claude-opus-4-20250514";
const FAST_MODEL: &str = "anthropic/claude-opus-4-8";
const MODEL_CATALOG_UNAVAILABLE: &str = "host model catalog is unavailable";
const TOOLS_ONLY_MODE: &str = "pr5_tools_only";
const BUNDLED_TASK_INSTRUCTIONS: &str = "admitted bundled task fixture instructions";
const ADMITTED_STRATEGY: &str = "pr_admitted";
const COMMITTED_STRATEGY: &str = "pr_committed";
const SPAWNED_STRATEGY: &str = "pr_spawned";
const MISSING_STRATEGY: &str = "pr_missing";

async fn bounded<T>(future: impl Future<Output = T>, operation: &str) -> T {
    futures_lite::future::race(future, async {
        smol::Timer::after(TEST_TIMEOUT).await;
        panic!("{operation} did not complete within {TEST_TIMEOUT:?}")
    })
    .await
}

struct CapturedRequest {
    model: String,
    messages: Vec<Message>,
    options: RequestOptions,
    system: String,
    tools: Value,
    operation_id: Arc<str>,
    attempt: u32,
    conversation_id: Arc<str>,
    previous: Option<ConversationLink>,
    purpose: InvocationPurpose,
    reply: flume::Sender<StreamResponse>,
    fail: flume::Sender<AgentError>,
}

impl CapturedRequest {
    fn mentions(&self, text: &str) -> bool {
        serde_json::to_string(&self.messages)
            .unwrap()
            .contains(text)
    }
}

async fn request_with_command_diagnostics(
    requests: &flume::Receiver<CapturedRequest>,
    command: &flume::Receiver<Result<(), String>>,
    operation: &str,
) -> CapturedRequest {
    futures_lite::future::race(
        async {
            requests
                .recv_async()
                .await
                .expect("provider request channel closed")
        },
        async {
            smol::Timer::after(TEST_TIMEOUT).await;
            panic!(
                "{operation} did not arrive; command: {:?}",
                command.try_recv()
            );
        },
    )
    .await
}

async fn wait_for_gate_drop(request: &CapturedRequest, operation: &str) {
    assert!(
        poll_until(TEST_TIMEOUT, || request
            .reply
            .is_disconnected()
            .then_some(()))
        .await
        .is_some(),
        "{operation} did not complete within {TEST_TIMEOUT:?}"
    );
}

struct ScriptedProvider {
    requests: flume::Sender<CapturedRequest>,
}

struct GatedConfigCheckpoint {
    path: PathBuf,
    entered: flume::Sender<()>,
    released: flume::Receiver<()>,
    after_claim: bool,
}

impl CheckpointWriter<SessionCheckpoint> for GatedConfigCheckpoint {
    fn checkpoint(&self, request: CheckpointRequest<SessionCheckpoint>) -> CheckpointFuture {
        Box::pin(async move {
            Err(CheckpointError::Save {
                session_id: request.session_id,
                message: Arc::from("config test requires guarded checkpoint"),
            })
        })
    }

    fn checkpoint_guarded(
        &self,
        request: CheckpointRequest<SessionCheckpoint>,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> CheckpointFuture {
        let path = self.path.clone();
        let entered = self.entered.clone();
        let released = self.released.clone();
        let after_claim = self.after_claim;
        Box::pin(async move {
            let config = &request.snapshot.config.as_ref().unwrap().config;
            let candidate = json!({
                "model": config.model.spec(),
                "thinking": config.thinking.to_string(),
                "fast": config.fast,
                "mode": config.mode.id().key(),
            });
            let staged = path.with_extension("pending");
            std::fs::write(&staged, serde_json::to_vec(&candidate).unwrap()).unwrap();
            if !after_claim {
                entered.send(()).unwrap();
                released.recv_async().await.unwrap();
            }
            if let Err(message) = claim(&publication) {
                std::fs::remove_file(staged).unwrap();
                return Err(CheckpointError::Save {
                    session_id: request.session_id,
                    message,
                });
            }
            if after_claim {
                entered.send(()).unwrap();
                released.recv_async().await.unwrap();
            }
            std::fs::rename(staged, path).unwrap();
            Ok(CheckpointAck::for_request(&request))
        })
    }
}

fn gated_config_mutations(
    checkpoint: Arc<GatedConfigCheckpoint>,
    committed: Arc<Mutex<Option<Arc<EffectiveAgentConfig>>>>,
    coordinator: Arc<Mutex<Option<SessionCoordinatorHandle>>>,
) -> ConfigMutationReserver {
    Arc::new(move |target, publication| {
        if target.snapshot()?.parent_id.is_some() {
            return Ok(nonpersistent_config_mutation(publication));
        }
        let mut slot = coordinator.lock().unwrap();
        if slot.is_none() {
            let config = target.effective_config()?.unwrap();
            let id = MakimaId::generate();
            let handle = SessionCoordinatorHandle::register(SessionCoordinatorParams {
                session_id: id,
                catalog: SessionOptionCatalog::default(),
                definitions: builtin_option_definitions(
                    config.model.spec(),
                    [Arc::from(config.model.spec()), Arc::from(FAST_MODEL)],
                    false,
                    false,
                    false,
                    config.thinking,
                ),
                persisted_options: Default::default(),
                model_policy: Arc::new(makima_config::ModelPolicy::default()),
                checkpoint: checkpoint.clone(),
                mailbox: SessionMailbox::new(id),
            })?;
            let provider = Arc::clone(&config.provider);
            let committed = Arc::clone(&committed);
            *committed.lock().unwrap() = Some(Arc::clone(&config));
            handle.bind_actor(
                target.clone(),
                Arc::new(move |spec| {
                    let provider = Arc::clone(&provider);
                    let model = Model::from_spec(&spec).unwrap();
                    Box::pin(async move { Ok(PreparedProvider { model, provider }) })
                }),
                Arc::new(move |commit| {
                    *committed.lock().unwrap() = Some(Arc::clone(&commit.config))
                }),
            )?;
            *slot = Some(handle);
        }
        Ok(slot
            .as_ref()
            .unwrap()
            .reserve_transaction(publication)?
            .into_config_mutation())
    })
}

struct RegisteredOrchestrationTargets {
    targets: Mutex<Vec<TrustedTarget>>,
    selected: AtomicUsize,
    models: Result<Vec<String>, String>,
    config_mutations: Option<ConfigMutationReserver>,
    completion: Option<TurnCompletion>,
}

impl RegisteredOrchestrationTargets {
    fn new(targets: Vec<TrustedTarget>) -> Self {
        Self {
            targets: Mutex::new(targets),
            selected: AtomicUsize::new(0),
            models: Err(MODEL_CATALOG_UNAVAILABLE.into()),
            config_mutations: None,
            completion: None,
        }
    }
}

impl OrchestrationServices for RegisteredOrchestrationTargets {
    fn resolve_target(
        &self,
        _: Option<&CommandInvocation>,
    ) -> Result<Option<TrustedTarget>, String> {
        let target = self
            .targets
            .lock()
            .unwrap()
            .get(self.selected.load(Ordering::SeqCst))
            .map(|registered| registered.target.clone());
        target
            .map(|target| {
                self.template(&target)
                    .map(|template| TrustedTarget { target, template })
            })
            .transpose()
    }

    fn register_child_target(&self, target: TrustedTarget, _: String) -> Result<(), String> {
        target.target.actor().map_err(|error| error.to_string())?;
        let mut targets = self.targets.lock().unwrap();
        if !targets.iter().any(|registered| {
            registered
                .target
                .manager()
                .same_manager(&target.target.manager())
        }) {
            return Err("unregistered test runtime".into());
        }
        if let Some(registered) = targets.iter_mut().find(|registered| {
            registered.target.id() == target.target.id()
                && registered
                    .target
                    .manager()
                    .same_manager(&target.target.manager())
        }) {
            *registered = target;
        } else {
            targets.push(target);
        }
        Ok(())
    }

    fn reserve_config_mutation(
        &self,
        target: &makima_agent::AgentRef,
        publication: CheckpointPublication,
    ) -> Result<ConfigMutation, ConfigChangeError> {
        self.validate_target(target)?;
        match &self.config_mutations {
            Some(reserve) => reserve(target, publication),
            None => Ok(nonpersistent_config_mutation(publication)),
        }
    }

    fn complete_turn(
        &self,
        target: &makima_agent::AgentRef,
        history: HistorySnapshot<Message>,
    ) -> TurnCompletionFuture {
        match &self.completion {
            Some(completion) => completion(target, history),
            None => Box::pin(async { Ok(()) }),
        }
    }

    fn available_models(&self, target: &makima_agent::AgentRef) -> Result<Vec<String>, String> {
        let template = self.template(target)?;
        self.models.clone().map(|models| {
            models
                .into_iter()
                .filter(|spec| template.model_policy.allows(spec))
                .collect()
        })
    }

    fn template(&self, target: &makima_agent::AgentRef) -> Result<ToolContext, String> {
        let config = target
            .effective_config()
            .map_err(|error| error.to_string())?
            .ok_or("test target configuration is unavailable")?;
        let mut template = self
            .targets
            .lock()
            .unwrap()
            .iter()
            .find(|registered| {
                registered.target.id() == target.id()
                    && registered.target.manager().same_manager(&target.manager())
            })
            .map(|registered| registered.template.clone())
            .ok_or_else(|| "unregistered test target".to_owned())?;
        template.provider = Arc::clone(&config.provider);
        template.model = Arc::new(config.model.clone());
        template.opts.thinking = config.thinking;
        template.opts.fast = config.fast;
        template.workflow = config.workflow;
        template.mode = config.mode.clone();
        template.mode_def = config.mode_def.clone().map(Arc::new);
        Ok(template)
    }
}

impl Provider for ScriptedProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        system: &'a str,
        tools: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        options: RequestOptions,
        _: Option<&'a SessionRef>,
        invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let (reply, response) = flume::bounded(1);
            let (fail, failure) = flume::bounded(1);
            self.requests
                .send(CapturedRequest {
                    model: model.spec(),
                    messages: messages.to_vec(),
                    options,
                    system: system.into(),
                    tools: tools.clone(),
                    operation_id: invocation.operation_id.clone(),
                    attempt: invocation.attempt,
                    conversation_id: invocation.conversation_id.clone(),
                    previous: invocation.previous.clone(),
                    purpose: invocation.purpose,
                    reply,
                    fail,
                })
                .map_err(|_| AgentError::Config {
                    message: "scripted request receiver closed".into(),
                })?;
            futures_lite::future::race(async { response.recv_async().await.map(Ok) }, async {
                match failure.recv_async().await {
                    Ok(error) => Ok(Err(error)),
                    // Callers that only use `reply` can drop the failure gate.
                    Err(_) => std::future::pending().await,
                }
            })
            .await
            .map_err(|_| AgentError::Config {
                message: "scripted response gate closed".into(),
            })?
        })
    }
}

struct LuaInvocationBackend {
    registry: Arc<ToolRegistry>,
    context: ToolContext,
    tool: &'static str,
    completed: flume::Sender<Result<(), String>>,
    observations: flume::Sender<(TurnId, TurnProvenance, Vec<Message>)>,
    invocation_cancel: Option<CancelToken>,
    sibling: Option<SiblingInvocation>,
    setup: Option<TurnSetup>,
}

/// Receives the result of a sibling invocation of the fixture tool, run
/// concurrently with the managed one under the same turn context. The turn
/// settles only after both finish, since the Lua runtime may start either
/// call first.
type SiblingInvocation = flume::Sender<Result<(), String>>;

impl ActorBackend for LuaInvocationBackend {
    fn admission_preparation(&self) -> Option<AdmissionPreparation> {
        self.setup.clone().map(TurnSetup::preparation)
    }

    fn prepared_readiness(&self) -> Option<PreparedReadiness> {
        self.setup.as_ref().map(|_| TurnSetup::readiness())
    }

    fn run_turn<'a>(
        &'a mut self,
        mut history: ActorHistory<'a>,
        context: TurnContext,
        mut input: AgentInput,
        _: WorkKind,
    ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            if let Some(inbox) = &context.inbox {
                let mut batch = history.input_batch().await;
                for instruction in inbox.drain_instructions() {
                    batch.push(Message::user(instruction.message));
                }
                inbox.commit_completions(&mut |message| {
                    batch.push_observation(message.clone()).unwrap();
                    input.preamble.push(message);
                });
                inbox.instructions_submitted();
            }
            if input.preamble.iter().any(|message| {
                matches!(
                    message.observation_source,
                    Some(ObservationSource::ChildResult { .. })
                )
            }) {
                if let Some(inbox) = &context.inbox {
                    assert!(inbox.finish());
                }
                self.observations
                    .send((context.turn_id.unwrap(), context.provenance, input.preamble))
                    .unwrap();
                return BackendResult::EnteredRun(TurnOutcome::completed(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    Default::default(),
                    1,
                    DoneReason::EndTurn,
                ));
            }
            if let Some(config) = &context.policy {
                self.context.provider = Arc::clone(&config.provider);
                self.context.model = Arc::new(config.model.clone());
                self.context.opts.thinking = config.thinking;
                self.context.opts.fast = config.fast;
                self.context.workflow = config.workflow;
                self.context.mode = config.mode.clone();
                self.context.mode_def = config.mode_def.clone().map(Arc::new);
            }
            self.context.root_context = context
                .admission
                .as_ref()
                .and_then(|admission| admission.prompt_inputs.as_ref())
                .and_then(|inputs| inputs.root_context());
            if self.setup.is_some() {
                assert!(
                    self.context
                        .root_context
                        .as_ref()
                        .unwrap()
                        .instructions
                        .text
                        .contains(BUNDLED_TASK_INSTRUCTIONS)
                );
            }
            self.context.cancel = self
                .invocation_cancel
                .clone()
                .unwrap_or_else(|| context.cancel.clone());
            self.context.execution_agent_id = Some(context.agent_id);
            self.context.managed_turn = context.managed_turn;
            self.context.ledger = Arc::new(RunLedger::default());
            let tool = &self.registry.get(self.tool).unwrap().tool;
            let execution = tool.parse(&json!({})).unwrap().execute(&self.context);
            let output = match &self.sibling {
                Some(sibling) => {
                    let sibling_execution = tool.parse(&json!({})).unwrap().execute(&self.context);
                    let (output, sibling_output) =
                        futures_lite::future::zip(execution, sibling_execution).await;
                    sibling.send(sibling_output.output.map(|_| ())).unwrap();
                    output
                }
                None => execution.await,
            };
            let result = output.output.map(|_| ());
            let _ = self.completed.send(result.clone());
            if let Some(inbox) = &context.inbox {
                loop {
                    let mut batch = history.input_batch().await;
                    for instruction in inbox.drain_instructions() {
                        batch.push(Message::user(instruction.message));
                    }
                    let mut observations = Vec::new();
                    inbox.commit_completions(&mut |message| {
                        batch.push_observation(message.clone()).unwrap();
                        observations.push(message);
                    });
                    if !observations.is_empty() {
                        self.observations
                            .send((
                                context.turn_id.unwrap(),
                                context.provenance.clone(),
                                observations,
                            ))
                            .unwrap();
                    }
                    inbox.instructions_submitted();
                    if inbox.finish() {
                        break;
                    }
                }
            }
            if result.is_err() {
                return BackendResult::SetupFailed(None);
            }
            BackendResult::EnteredRun(TurnOutcome::completed(
                context.agent_id,
                context.turn_id.unwrap(),
                self.context.ledger.totals().usage,
                1,
                DoneReason::EndTurn,
            ))
        })
    }

    fn run_control<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: &'a ControlWork,
    ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async { BackendResult::ControlDone })
    }

    fn run_compact<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async {
            BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
        })
    }
}

#[derive(Default)]
struct FixtureOptions {
    mode: Option<AgentMode>,
    modes: Vec<makima_agent::ModeDefSpec>,
    limits: AgentLimits,
    bundled_tasks: bool,
    real_orchestration: bool,
    authority_probes: bool,
    audience_ceiling: bool,
    nested_capture: bool,
    schema_inheritance: bool,
    plugin_source: String,
    config_mutations: Option<ConfigMutationReserver>,
    completion: Option<TurnCompletion>,
    invocation_cancel: Option<CancelToken>,
    sibling: Option<SiblingInvocation>,
    compaction: Option<&'static str>,
    post_compaction: Option<&'static str>,
    bundled_compaction: bool,
    /// Spec of a model of a provider `plugin_source` registers, which the
    /// root and the children inheriting its provider then stream through.
    lua_provider: Option<&'static str>,
    thinking: ThinkingConfig,
    /// The root asks a TUI to log in again on an authentication error, with
    /// an answer router to wait on.
    interactive_reauth: bool,
    /// Calls no rule claims prompt the user instead of running.
    prompting_permissions: bool,
}

impl FixtureOptions {
    fn one_permit() -> Self {
        Self {
            limits: AgentLimits {
                max_concurrent_agent_turns: 1,
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

async fn wait_for_retained_children(
    manager: &AgentManagerHandle,
    children: &[AgentId],
    lifecycle: GraphLifecycle,
    stored_lifecycle: StoredAgentLifecycle,
    operation: &str,
) {
    let settled = poll_until(TEST_TIMEOUT, || {
        children
            .iter()
            .all(|&id| {
                manager.node(id).is_ok_and(|node| {
                    node.graph_lifecycle == lifecycle
                        && node.residency == AgentResidency::Dormant
                        && node.actor.is_none()
                }) && manager.runner_finished(id).unwrap()
            })
            .then_some(())
    })
    .await;
    if settled.is_none() {
        let nodes: Vec<String> = manager
            .snapshot()
            .iter()
            .map(|node| {
                format!(
                    "{} parent={:?} graph={:?} actor={:?}",
                    node.agent_id,
                    node.parent_id,
                    node.graph_lifecycle,
                    node.actor.as_ref().map(|actor| (
                        actor.lifecycle,
                        actor.status,
                        actor.active_turn
                    ))
                )
            })
            .collect();
        panic!("{operation} did not complete: {nodes:?}");
    }
    assert_eq!(
        manager
            .snapshot()
            .iter()
            .filter(|node| node.parent_id.is_some())
            .count(),
        children.len(),
    );
    for &id in children {
        let node = manager.node(id).unwrap();
        let record = manager.journal().agent(id).unwrap();
        assert_eq!(record.lifecycle, stored_lifecycle);
        assert_eq!(record.parent, node.parent_id);
    }
}

async fn shutdown_manager(manager: &AgentManagerHandle) {
    let report = manager.shutdown(SHUTDOWN_TIMEOUT).await;
    assert!(report.timed_out.is_empty(), "{report:?}");
}

struct Fixture {
    _host: PluginHost,
    fs: Arc<InMemoryFs>,
    registry: Arc<ToolRegistry>,
    _state_dir: tempfile::TempDir,
    manager: AgentManagerHandle,
    requests: flume::Receiver<CapturedRequest>,
    completed: flume::Receiver<Result<(), String>>,
    observations: flume::Receiver<(TurnId, TurnProvenance, Vec<Message>)>,
    root_ticket: makima_agent::TurnTicket,
    root_target: TrustedTarget,
}

impl Fixture {
    fn start(tool: &'static str, handler: &str) -> Self {
        Self::start_with_mode(tool, handler, AgentMode::Build)
    }

    fn start_with_mode(tool: &'static str, handler: &str, mode: AgentMode) -> Self {
        Self::start_with_options(
            tool,
            FixtureOptions {
                mode: Some(mode),
                ..Default::default()
            },
            handler,
        )
    }

    fn start_with_options(tool: &'static str, options: FixtureOptions, handler: &str) -> Self {
        let FixtureOptions {
            mode,
            modes,
            limits,
            bundled_tasks,
            real_orchestration,
            authority_probes,
            audience_ceiling,
            nested_capture,
            schema_inheritance,
            plugin_source,
            config_mutations,
            completion,
            invocation_cancel,
            sibling,
            compaction,
            post_compaction,
            bundled_compaction,
            lua_provider,
            thinking,
            interactive_reauth,
            prompting_permissions,
        } = options;
        let mode = mode.unwrap_or(AgentMode::Build);
        let registry = Arc::new(ToolRegistry::new());
        let (requests_tx, requests) = flume::unbounded();
        let provider = Arc::new(ScriptedProvider {
            requests: requests_tx,
        });
        let prepared_provider: Arc<Mutex<Arc<dyn Provider>>> =
            Arc::new(Mutex::new(provider.clone()));
        let state_dir = tempfile::tempdir().unwrap();
        let fs = Arc::new(InMemoryFs::new());
        let host = PluginHost::with_session_provider_preparer(
            Arc::clone(&registry),
            Default::default(),
            true,
            fs.clone(),
            Some(state_dir.path().to_path_buf()),
            Some(Arc::new({
                let prepared_provider = Arc::clone(&prepared_provider);
                move |model| Ok((model, Arc::clone(&prepared_provider.lock().unwrap())))
            })),
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        if bundled_compaction {
            host.load_source(
                "compaction",
                include_str!("../../plugins/compaction/init.lua"),
            )
            .unwrap();
        }
        if bundled_tasks {
            host.load_source(
                "pr5_bundled_task",
                include_str!("../../plugins/task/init.lua"),
            )
            .unwrap();
        }
        host.load_source(
            tool,
            &format!(
                r#"
            {plugin_source}
            if {audience_ceiling} then
                makima.api.register_tool({{
                    name = "{tool}_sub", description = "subagent-only registry tool",
                    schema = {{ type = "object", properties = {{}} }}, audiences = {{ "general_sub" }},
                    handler = function() error("audience capability escalated") end,
                }})
                makima.api.register_tool({{
                    name = "{tool}_unpublished", description = "unadvertised registry tool",
                    schema = {{ type = "object", properties = {{}} }}, audiences = {{ "main", "general_sub" }},
                    handler = function() error("request capability escalated") end,
                }})
            end
            if {nested_capture} then
                makima.api.register_tool({{
                    name = "pr6_spawn_grandchild", description = "exercise inherited capture",
                    schema = {{ type = "object", properties = {{}} }}, audiences = {{ "main", "general_sub" }},
                    handler = function(_, child_ctx)
                        local grandchild = assert(makima.agent.spawn(child_ctx, {{ inherit_provider = true, silent = true }}))
                        local first = assert(grandchild:send(child_ctx, "grandchild capture", {{ when = "idle" }}))
                        local result = assert(first:wait(child_ctx))
                        assert(#result.output == 1 and result.output[1].answer == 42 and result.captured.answer == 42)
                        local second = assert(grandchild:send(child_ctx, "grandchild capture again", {{ when = "idle" }}))
                        local next_result = assert(second:wait(child_ctx))
                        assert(#next_result.output == 1 and next_result.output[1].answer == 7 and next_result.captured.answer == 7)
                        local frozen = assert(first:result(child_ctx))
                        assert(#frozen.output == 1 and frozen.output[1].answer == 42 and frozen.captured.answer == 42)
                        assert(grandchild:close(child_ctx))
                        local closed = assert(first:result(child_ctx))
                        assert(#closed.output == 1 and closed.output[1].answer == 42 and closed.captured.answer == 42)
                        return "grandchild complete"
                    end,
                }})
            end
            if {schema_inheritance} then
                makima.api.register_tool({{
                    name = "pr5_spawn_schema_children", description = "spawn children from a schema-enabled parent",
                    schema = {{ type = "object", properties = {{}} }}, audiences = {{ "main", "general_sub" }},
                    handler = function(input, ctx) return pr5_schema_children_handler(input, ctx) end,
                }})
            end
            if {authority_probes} then
            makima.api.register_tool({{
                name = "{tool}_probe", description = "probe executing authority",
                schema = {{ type = "object", properties = {{}} }}, audiences = {{ "main", "general_sub" }},
                handler = function(input, ctx) return pr5_child_authority_handler(input, ctx) end,
            }})
            makima.api.register_tool({{
                name = "{tool}_write", description = "nested write restriction probe",
                schema = {{ type = "object", properties = {{ path = {{ type = "string" }} }} }},
                audiences = {{ "main", "general_sub" }},
                mutable_path = "path",
                handler = function()
                    pr5_nested_write_entered = true
                    return "escaped"
                end,
            }})
            end
            makima.api.register_tool({{
                name = "{tool}", description = "exercise public agent handles",
                schema = {{ type = "object", properties = {{
                    nested = {{ type = "boolean" }}, value = {{ type = "string" }},
                }} }},
                handler = function(_, ctx)
                    {handler}
                    return "ok"
                end,
            }})
        "#
            ),
        )
        .unwrap();
        let (mut context, _events, _cancel) = common::ctx_with_provider(provider);
        if let Some(spec) = lua_provider {
            let providers = host.provider_registry(Timeouts::default()).unwrap();
            let prepared =
                smol::block_on(providers.prepare(providers.model(spec).unwrap())).unwrap();
            *prepared_provider.lock().unwrap() = Arc::clone(&prepared.provider);
            context.provider = prepared.provider;
            context.model = Arc::new(prepared.model);
        }
        context.opts.thinking = thinking;
        context.interactive_reauth = interactive_reauth;
        if interactive_reauth {
            context.answers = Some(makima_agent::session::AnswerRouter::default());
        }
        if prompting_permissions {
            context.permissions = Arc::new(PermissionManager::new(
                PermissionsConfig::default(),
                context.cwd.clone(),
                ProjectConfig::discover(&context.cwd),
                Arc::default(),
            ));
        }
        context.mode = mode.clone();
        if bundled_tasks {
            context.cwd = state_dir.path().to_path_buf();
            std::fs::write(
                state_dir.path().join("AGENTS.md"),
                BUNDLED_TASK_INSTRUCTIONS,
            )
            .unwrap();
        }
        context.registry = Arc::clone(&registry);
        context.config.post_compaction_instructions = post_compaction.map(str::to_owned);
        context.turn_bindings = Arc::new(makima_agent::tools::TurnToolBindings::capture(
            &registry,
            &context.local_tools,
            context.mcp.as_ref(),
        ));
        for definition in modes {
            context.modes.define(definition).unwrap();
        }
        let mut definition = context.modes.current(&mode);
        if authority_probes {
            definition.tools = Some(vec![
                tool.into(),
                format!("{tool}_probe"),
                format!("{tool}_write"),
            ]);
            context
                .modes
                .define(makima_agent::ModeDefSpec {
                    name: mode.id().key().into(),
                    tools: definition.tools.clone(),
                    restrict_write_to: context.restrict_write_to(),
                    ..Default::default()
                })
                .unwrap();
            definition = context.modes.current(&mode);
        }
        context.mode_def = Some(Arc::new(definition.clone()));
        let mut definitions = vec![json!({
            "name": tool, "description": "exercise public agent handles",
            "input_schema": { "type": "object", "properties": {} },
        })];
        if authority_probes {
            definitions.push(json!({
                "name": format!("{tool}_probe"), "description": "probe executing authority",
                "input_schema": { "type": "object", "properties": {} },
            }));
        }
        if authority_probes {
            definitions.push(json!({ "name": format!("{tool}_write"), "description": "nested write", "input_schema": { "type": "object", "properties": {} } }));
        }
        if audience_ceiling {
            definitions.push(json!({ "name": format!("{tool}_sub"), "description": "subagent-only registry tool", "input_schema": { "type": "object", "properties": {} } }));
        }
        if nested_capture {
            definitions.push(json!({ "name": "pr6_spawn_grandchild", "description": "spawn grandchild", "input_schema": { "type": "object" } }));
        }
        if schema_inheritance {
            definitions.push(json!({ "name": "pr5_spawn_schema_children", "description": "spawn schema children", "input_schema": { "type": "object", "properties": {} } }));
        }
        if bundled_tasks {
            for name in ["task_spawn", "task_send", "task_wait", "task_despawn"] {
                definitions.push(json!({ "name": name, "description": "managed task", "input_schema": { "type": "object" } }));
            }
        }
        let request_tools = makima_agent::tools::RequestTools::assembled(
            Value::Array(definitions),
            &context.config,
            &context.model,
        );
        context.tool_filter = Arc::clone(request_tools.filter());
        context.request_tools = Some(request_tools);
        let policy = EffectiveAgentConfig::new(
            RunSettings {
                provider: Arc::clone(&context.provider),
                model: (*context.model).clone(),
                fast: false,
                workflow: context.workflow,
                thinking,
            },
            mode.clone(),
        )
        .with_mode_def(context.mode_def.as_deref().cloned())
        .with_context(AgentContextSnapshot::new(context.cwd.clone()))
        .with_compaction(compaction.map(str::to_owned));
        let setup = bundled_tasks.then(|| TurnSetup {
            registry: Arc::clone(&registry),
            local_tools: Arc::clone(&context.local_tools),
            mcp: context.mcp.clone(),
            slots: host.event_handle().prompt_slot_source(),
            modes: Arc::clone(&context.modes),
            instructions: true,
        });
        let manager = AgentManagerHandle::new(limits).unwrap();
        let (completed_tx, completed) = flume::bounded(1);
        let (observations_tx, observations) = flume::unbounded();
        let template = context.clone();
        let root =
            smol::block_on(
                manager.create_root_with_config(Some(policy), Vec::new(), None, |_| {
                    Ok::<_, String>(Box::new(LuaInvocationBackend {
                        registry: Arc::clone(&registry),
                        context,
                        tool,
                        completed: completed_tx,
                        observations: observations_tx,
                        invocation_cancel,
                        sibling,
                        setup,
                    }) as Box<dyn ActorBackend>)
                }),
            )
            .unwrap();
        let target = TrustedTarget {
            target: root.clone(),
            template,
        };
        let services: Arc<dyn OrchestrationServices> = if real_orchestration {
            let services = AgentOrchestration::new(Arc::default());
            services.register_root(target.clone(), config_mutations);
            services.select(Some(root.clone()));
            Arc::new(services)
        } else {
            let mut services = RegisteredOrchestrationTargets::new(vec![target.clone()]);
            services.config_mutations = config_mutations;
            services.completion = completion;
            Arc::new(services)
        };
        host.event_handle().install_orchestration_services(services);
        host.wait_for_worker_barrier_for_test();
        let root_ticket = root
            .actor()
            .unwrap()
            .submit(
                AgentInput {
                    message: "exercise handles".into(),
                    images: Vec::new(),
                    preamble: Vec::new(),
                    prompt: None,
                },
                None,
                tool.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        Self {
            _host: host,
            fs,
            registry,
            _state_dir: state_dir,
            manager,
            requests,
            completed,
            observations,
            root_ticket,
            root_target: target,
        }
    }

    async fn request(&self) -> CapturedRequest {
        futures_lite::future::race(
            async { self.requests.recv_async().await.unwrap() },
            futures_lite::future::race(
                async {
                    let completed = self.completed.recv_async().await.unwrap();
                    panic!("Lua handler finished before expected provider request: {completed:?}")
                },
                async {
                    smol::Timer::after(TEST_TIMEOUT).await;
                    panic!("provider request never arrived")
                },
            ),
        )
        .await
    }

    /// Returns the root turn's outcome.
    async fn finish(self) -> TurnOutcome {
        let result = futures_lite::future::race(
            async { self.completed.recv_async().await.unwrap() },
            async {
                smol::Timer::after(TEST_TIMEOUT).await;
                panic!("Lua handler never completed")
            },
        )
        .await;
        assert_eq!(result, Ok(()));
        let outcome = bounded(self.root_ticket.wait(), "root turn settlement").await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        let drained = bounded(self.manager.drain_graph_for_test(), "graph quiescence")
            .await
            .unwrap();
        assert!(drained.iter().all(|(_, probe)| probe.is_quiescent()));
        assert!(
            self.requests.is_empty(),
            "unexpected extra provider request"
        );
        shutdown_manager(&self.manager).await;
        outcome
    }
}

#[test]
fn orchestration_completion_awaits_host_callback_and_returns_checkpoint_error() {
    const CHECKPOINT_ERROR: &str = "checkpoint unavailable";
    smol::block_on(async {
        let fixture = Fixture::start("pr5_completion_callback", "");
        let target = fixture.manager.root().unwrap();
        let (template, _, _cancel) = common::ctx_with_canned_provider();
        let services = AgentOrchestration::bind_root(
            Arc::default(),
            TrustedTarget {
                target: target.clone(),
                template,
            },
        );
        services
            .complete_turn(&target, HistorySnapshot::new(Vec::new()))
            .await
            .unwrap();
        let expected = target.id();
        let (entered, entries) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let completion: TurnCompletion = Arc::new(move |target, history| {
            assert_eq!(target.id(), expected);
            assert_eq!(history.messages.len(), 1);
            let entered = entered.clone();
            let released = released.clone();
            Box::pin(async move {
                entered.send_async(()).await.unwrap();
                released.recv_async().await.unwrap();
                Err(CHECKPOINT_ERROR.into())
            })
        });
        let services: Arc<dyn OrchestrationServices> =
            Arc::new(services.with_completion(completion));
        let history = HistorySnapshot::new(vec![Message::user("terminal history".into())]);
        let task = smol::spawn(services.complete_turn(&target, history));
        bounded(entries.recv_async(), "completion checkpoint entry")
            .await
            .unwrap();
        assert!(!task.is_finished());
        release.send(()).unwrap();
        assert_eq!(
            bounded(task, "completion checkpoint acknowledgement").await,
            Err(CHECKPOINT_ERROR.into())
        );
        fixture.finish().await;
    });
}

#[test]
fn child_checkpoint_failure_fails_the_child_result() {
    const CHECKPOINT_ERROR: &str = "child checkpoint unavailable";
    smol::block_on(async {
        let completion: TurnCompletion =
            Arc::new(|_, _| Box::pin(async { Err(CHECKPOINT_ERROR.into()) }));
        let fixture = Fixture::start_with_options(
            "pr5_child_checkpoint_failure",
            FixtureOptions {
                completion: Some(completion),
                ..Default::default()
            },
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local result = assert(assert(child:send(ctx, "persist me", {{ when = "idle" }})):wait(ctx))
            assert(result.status == "failed", result.status)
            assert(result.error.kind == "internal" and result.error.message:find("{CHECKPOINT_ERROR}", 1, true), result.error.message)
            assert(child:close(ctx))
        "#
            ),
        );
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

const OVERFLOW_ERROR: &str = "prompt is too long";
const PROVIDER_ERROR: &str = "provider unavailable";

#[test_case::test_case(Some(AgentError::Api { status: 400, message: OVERFLOW_ERROR.into(), retry_after: None, overflow: true, retry: None }), "failed", "context_overflow", OVERFLOW_ERROR ; "context_overflow")]
#[test_case::test_case(Some(AgentError::api(500, PROVIDER_ERROR)), "failed", "provider", PROVIDER_ERROR ; "provider")]
#[test_case::test_case(None, "cancelled", "cancelled", "" ; "cancelled")]
fn turn_result_error_has_kind(
    failure: Option<AgentError>,
    status: &str,
    kind: &str,
    message: &str,
) {
    smol::block_on(async {
        let cancel = failure.is_none();
        let fixture = Fixture::start(
            "pr_turn_error_kind",
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local turn = assert(child:send(ctx, "report the error kind", {{ when = "idle" }}))
            if {cancel} then assert(turn:cancel(ctx)) end
            local result = assert(turn:wait(ctx))
            local message = result.error.message
            assert(result.status == "{status}" and result.error.kind == "{kind}", result.error.kind .. ": " .. tostring(message))
            assert(({message:?} == "" and message == nil) or message:find({message:?}, 1, true), tostring(message))
            assert(child:close(ctx))
        "#
            ),
        );
        let _failed_request = match failure {
            Some(error) => {
                let request = fixture.request().await;
                request.fail.send(error).unwrap();
                Some(request)
            }
            None => None,
        };
        fixture.finish().await;
    });
}

const SEED: &str = "seeded question";

#[test]
fn spawn_seed_messages_and_replaced_system_reach_provider() {
    const TOOL: &str = "pr_spawn_seed";
    const REPLACED_SYSTEM: &str = "only this system prompt";
    const SEED_CALL: &str = "seed_call";
    const PROMPT: &str = "continue from the seed";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true, tools = {{}},
                system = {{ replace = "{REPLACED_SYSTEM}" }},
                messages = {{
                    {{ role = "user", content = {{ {{ type = "text", text = "{SEED}" }} }} }},
                    {{ role = "assistant", content = {{ {{ type = "tool_use", id = "{SEED_CALL}", name = "read", input = {{ path = "seed" }} }} }} }},
                }},
            }}))
            assert(assert(assert(child:send(ctx, "{PROMPT}", {{ when = "idle" }})):wait(ctx)).text == "{FIRST_REPLY}")
            assert(child:close(ctx))
        "#
            ),
        );
        let request = fixture.request().await;
        assert_eq!(request.system, REPLACED_SYSTEM);
        assert!(
            matches!(&request.messages[0].content[..], [ContentBlock::Text { text }] if text == SEED)
        );
        assert!(
            matches!(&request.messages[1].content[..], [ContentBlock::ToolUse { id, .. }] if id == SEED_CALL)
        );
        assert!(matches!(
            &request.messages[2].content[0],
            ContentBlock::ToolResult { tool_use_id, content, is_error: true }
                if tool_use_id == SEED_CALL && content == makima_agent::UNAVAILABLE_RESULT
        ));
        assert!(request.mentions(PROMPT));
        request
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

/// A temporary child answering over the compaction threshold reaches no
/// nested compaction (no extra request), stays out of `list`, cannot be shown,
/// is charged once to the creating turn and to the session's per-model spend,
/// writes no agent record, and is closed and reaped when the creating task ends.
#[test]
fn temporary_child_is_hidden_charged_once_and_closed_with_its_ctx() {
    const TOOL: &str = "pr_temporary_child";
    const PROMPT: &str = "temporary child";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, tools = {{}}, temporary = true,
            }}))
            for _, listed in ipairs(assert(makima.agent.list(ctx))) do
                assert(listed:id() ~= child:id(), "temporary child is listed")
            end
            local shown, err = makima.agent.spawn(ctx, {{ temporary = true, show = true }})
            assert(shown == nil and err == "{SHOW_TEMPORARY_AGENT}", err)
            local turn = assert(child:send(ctx, "{PROMPT} " .. child:id(), {{ when = "idle" }}))
            assert(assert(turn:wait(ctx)).text == "{FIRST_REPLY}")
            assert(assert(child:status(ctx)).status == "idle")
        "#
            ),
        );
        let request = fixture.request().await;
        let child_id = request.messages.iter().rev().find_map(|message| {
            message
                .first_text_content()?
                .strip_prefix(PROMPT)?
                .trim()
                .parse::<AgentId>()
                .ok()
        });
        let child_id = child_id.expect("child id in the prompt");
        let mut reply = common::canned_reply(FIRST_REPLY);
        reply.usage = MEASURED_OVER_THRESHOLD;
        request.reply.send(reply).unwrap();
        let manager = fixture.manager.clone();
        poll_until(TEST_TIMEOUT, || {
            matches!(manager.node(child_id), Err(ManagerError::UnknownAgent(_))).then_some(())
        })
        .await
        .expect("temporary child closed with its ctx");
        let journal = manager.journal();
        let outcome = fixture.finish().await;
        assert_eq!(outcome.usage(), MEASURED_OVER_THRESHOLD);
        let spend = journal.usage();
        assert_eq!(spend.tokens, MEASURED_OVER_THRESHOLD);
        assert_eq!(
            spend
                .by_model
                .values()
                .map(|usage| (usage.input, usage.output))
                .collect::<Vec<_>>(),
            [(
                MEASURED_OVER_THRESHOLD.input,
                MEASURED_OVER_THRESHOLD.output
            )]
        );
        assert!(journal.agent(child_id).is_none());
    });
}

/// The child's model calls the fixture tool, which runs in the child's turn
/// and holds it open while the parent reads the same history from its own ctx.
#[test]
fn history_from_running_turn_ctx_is_live_and_other_ctx_is_committed() {
    const TOOL: &str = "pr_history_views";
    const PROBED: &str = "history probed";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            if history_probe then return history_probe(ctx) end
            local entered_gate, read_gate = makima.async.semaphore(1), makima.async.semaphore(1)
            local entered, read = entered_gate:acquire(), read_gate:acquire()
            local live
            history_probe = function(tool_ctx)
                live = assert(assert(tool_ctx:agent()):history(tool_ctx))
                entered:release()
                read_gate:acquire():release()
                return "{PROBED}"
            end
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true,
                messages = {{ {{ role = "user", content = {{ {{ type = "text", text = "{SEED}" }} }} }} }},
            }}))
            local seeded = assert(child:history(ctx))
            assert(#seeded == 1 and seeded[1].content[1].text == "{SEED}", #seeded)
            local turn = assert(child:send(ctx, "probe history", {{ when = "idle" }}))
            entered_gate:acquire():release()
            local committed = assert(child:history(ctx))
            read:release()
            assert(#committed == 1 and committed[1].content[1].text == "{SEED}", #committed)
            assert(#live == 3 and live[3].content[1].type == "tool_use", #live)
            assert(assert(turn:wait(ctx)).text == "{SECOND_REPLY}")
            assert(#assert(child:history(ctx)) == 5)
            assert(child:close(ctx))
        "#
            ),
        );
        let first = fixture.request().await;
        first
            .reply
            .send(common::canned_tool_use(TOOL, json!({})))
            .unwrap();
        let second = fixture.request().await;
        assert!(second.mentions(PROBED));
        second
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn replace_history_rejects_busy_and_empty_then_replaces_idle_with_reason() {
    const TOOL: &str = "pr_replace_history";
    const SUMMARY: &str = "summary of the first turn";
    const ORPHAN: &str = "orphaned tool output";
    const KEPT: &str = "text beside the orphan";
    const REASON: &str = "handoff";
    const SECOND_PROMPT: &str = "after the replacement";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            local orphan = {{ type = "tool_result", tool_use_id = "gone", content = "{ORPHAN}" }}
            local replacement = {{
                {{ role = "user", content = {{ {{ type = "text", text = "{SUMMARY}" }} }} }},
                {{ role = "user", content = {{ orphan, {{ type = "text", text = "{KEPT}" }} }} }},
            }}
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local first = assert(child:send(ctx, "first prompt", {{ when = "idle" }}))
            local ok, err = child:replace_history(ctx, replacement)
            assert(ok == nil and err == "{AGENT_BUSY}", tostring(err))
            assert(first:wait(ctx))
            for _, empty in ipairs({{ {{}}, {{ {{ role = "user", content = {{ orphan }} }} }} }}) do
                ok, err = child:replace_history(ctx, empty)
                assert(ok == nil and err == "{EMPTY_HISTORY}", tostring(err))
            end
            local bad = {{ role = "assistant", content = {{ {{ type = "tool_use", id = "t1", name = "read", input = {{ limit = math.huge }} }} }} }}
            ok, err = child:replace_history(ctx, bad)
            assert(ok == nil and tostring(err):find("messages must be an array of provider messages", 1, true), tostring(err))
            assert(child:replace_history(ctx, replacement, {{ reason = "{REASON}" }}))
            local history = assert(child:history(ctx))
            assert(#history == 2 and #history[2].content == 1 and history[2].content[1].text == "{KEPT}", #history)
            assert(assert(assert(child:send(ctx, "{SECOND_PROMPT}", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
            assert(child:close(ctx))
        "#
            ),
        );
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        let second = fixture.request().await;
        assert!(
            second.mentions(SUMMARY) && second.mentions(KEPT) && second.mentions(SECOND_PROMPT)
        );
        assert!(!second.mentions(ORPHAN) && !second.mentions(FIRST_REPLY));
        let snapshot = fixture.manager.journal().checkpoint_snapshot().unwrap();
        assert!(snapshot.state.iter().any(|record| matches!(
            &record.change,
            StateChange::Compaction { reason: Some(reason), .. } if reason == REASON
        )));
        second
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

const UNAVAILABLE_TOOL: &str = "tool not available for this agent";
const UNKNOWN_TOOL: &str = "unknown tool";

fn tool_call(id: &str, tool: &str) -> StreamResponse {
    StreamResponse {
        message: Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use(id, tool, json!({}))],
            ..Default::default()
        },
        usage: TokenUsage::default(),
        stop_reason: Some(StopReason::ToolUse),
    }
}

/// The source's model calls the fixture tool, which forks the source from
/// inside its own turn: the fork's first request repeats the source's
/// request with the dangling call closed on the copy only, and the fork
/// calls the pinned tool. Once the source is idle, a durable fork reuses its
/// last request exactly, saves its frozen inputs, and fails a call to a
/// tool replaced after the fork was made.
#[test]
fn fork_reuses_source_request_and_dispatches_pinned_bindings() {
    const TOOL: &str = "pr_fork";
    const PROMPT: &str = "fork source";
    const HANDOFF: &str = "write the handoff";
    const RAN: &str = "ran inside the fork";
    const PROBED: &str = "fork probed";
    const SOURCE_CALL: &str = "source_call";
    const FORK_CALL: &str = "fork_call";
    const STALE_CALL: &str = "stale_call";
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            if fork_probe then return fork_probe(ctx) end
            local calls = 0
            fork_probe = function(tool_ctx)
                calls = calls + 1
                if calls > 1 then return "{RAN}" end
                local source = assert(tool_ctx:agent())
                local fork = assert(source:fork(tool_ctx, {{ temporary = true }}))
                local result = assert(assert(fork:send(tool_ctx, "{HANDOFF}", {{ when = "idle" }})):wait(tool_ctx))
                assert(result.text == "{SECOND_REPLY}", result.text)
                local history = assert(source:history(tool_ctx))
                assert(#history == 2 and history[2].content[1].type == "tool_use", #history)
                return "{PROBED}"
            end
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true }}))
            local ok, err = pcall(child.fork, child, ctx, {{ durable = true }})
            assert(not ok and tostring(err):find("{UNKNOWN_FORK_OPTION}", 1, true), tostring(err))
            assert(assert(assert(child:send(ctx, "{PROMPT} " .. child:id(), {{ when = "idle" }})):wait(ctx)).text == "{FIRST_REPLY}")
            local fork = assert(child:fork(ctx))
            assert(assert(assert(fork:send(ctx, "{HANDOFF}", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
            assert(fork:close(ctx))
            assert(child:close(ctx))
        "#
            ),
        );
        let first = fixture.request().await;
        let source_id = first
            .messages
            .iter()
            .find_map(|message| {
                message
                    .first_text_content()?
                    .strip_prefix(PROMPT)?
                    .trim()
                    .parse::<AgentId>()
                    .ok()
            })
            .expect("source id in the prompt");
        first.reply.send(tool_call(SOURCE_CALL, TOOL)).unwrap();
        let forked = fixture.request().await;
        let shared = first.messages.len();
        assert_eq!(
            (&forked.system, &forked.tools, &forked.model, forked.options),
            (&first.system, &first.tools, &first.model, first.options)
        );
        assert_eq!(forked.messages[..shared], first.messages[..]);
        assert!(matches!(
            &forked.messages[shared].content[..],
            [ContentBlock::ToolUse { id, .. }] if id == SOURCE_CALL
        ));
        assert!(matches!(
            &forked.messages[shared + 1].content[..],
            [ContentBlock::ToolResult { tool_use_id, content, is_error: true }]
                if tool_use_id == SOURCE_CALL && content == makima_agent::UNAVAILABLE_RESULT
        ));
        assert!(forked.mentions(HANDOFF));
        let lineage = forked.previous.as_ref().expect("fork lineage");
        assert_eq!(
            (&lineage.id, &lineage.relation),
            (&first.conversation_id, &ConversationRelation::Branches)
        );
        assert_ne!(forked.conversation_id, first.conversation_id);
        forked.reply.send(tool_call(FORK_CALL, TOOL)).unwrap();
        let fork_result = fixture.request().await;
        assert!(fork_result.mentions(RAN));
        fork_result
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        let resumed = fixture.request().await;
        assert!(resumed.mentions(PROBED) && !resumed.mentions(makima_agent::UNAVAILABLE_RESULT));
        resumed
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        let idle_fork = fixture.request().await;
        assert_eq!(
            (&idle_fork.system, &idle_fork.tools, &idle_fork.model),
            (&resumed.system, &resumed.tools, &resumed.model)
        );
        assert_eq!(
            idle_fork.messages[..resumed.messages.len()],
            resumed.messages[..]
        );
        let manager = &fixture.manager;
        assert!(manager.fork_seed(source_id, None).await.unwrap().exact);
        let root_id = fixture.root_target.target.id();
        let fork_id = manager
            .snapshot()
            .iter()
            .find(|node| node.parent_id == Some(root_id) && node.agent_id != source_id)
            .expect("durable fork")
            .agent_id;
        let spec = manager.journal().agent(fork_id).unwrap().spec.unwrap();
        assert!(spec.replace_system && spec.system == idle_fork.system);
        assert_eq!(
            spec.fork
                .unwrap()
                .tools
                .iter()
                .map(|tool| (tool.descriptor.name.as_str(), tool.descriptor.route))
                .collect::<Vec<_>>(),
            [(TOOL, StoredToolRoute::Native)]
        );
        let audience = fixture.registry.get(TOOL).unwrap().tool.audience();
        let entries = fixture
            .registry
            .plugin_entries(TOOL)
            .into_iter()
            .map(|(tool, source)| {
                if tool.name() == TOOL {
                    (mock_tool(TOOL, audience), source)
                } else {
                    (tool, source)
                }
            })
            .collect();
        fixture.registry.replace_plugin(TOOL, entries).unwrap();
        assert!(!manager.fork_seed(source_id, None).await.unwrap().exact);
        idle_fork.reply.send(tool_call(STALE_CALL, TOOL)).unwrap();
        let stale = fixture.request().await;
        assert!(stale.mentions(&format!("{UNAVAILABLE_TOOL}: {TOOL}")));
        stale
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

const HOOK_REJECTION: &str = "not now";
const HOOK_ABORT: &str = "handoff only";
const NO_ERROR: &str = "nil";

/// The child's model calls the fixture tool, whose handler makes the nested
/// call `batch` would make. The child's hook (replacing a first one) sees
/// both, runs the model call, and answers the nested one. Aborting fails the
/// turn. With `followups`, a fork of the hooked child and the child after
/// removing its hook both run the tool unjudged.
#[test_case::test_case("nil", "ran:inner", NO_ERROR, None, true ; "pre_tool_hook_sees_nested_batch_calls")]
#[test_case::test_case("{ input = { value = 'rewritten' } }", "ran:rewritten", NO_ERROR, None, false ; "pre_tool_hook_rewrites_input")]
#[test_case::test_case("{ reject = 'not now' }", NO_ERROR, HOOK_REJECTION, None, false ; "pre_tool_hook_rejects_call")]
#[test_case::test_case("error('boom')", NO_ERROR, HOOK_FAILED_REJECTION, None, false ; "throwing_lua_hook_rejects_call")]
#[test_case::test_case("{ reject = 5 }", NO_ERROR, HOOK_FAILED_REJECTION, None, false ; "malformed_lua_hook_answer_rejects_call")]
#[test_case::test_case("{ input = { value = print } }", NO_ERROR, HOOK_FAILED_REJECTION, None, false ; "malformed_lua_hook_rewrite_rejects_call")]
#[test_case::test_case("{ input = { value = 'x', [1] = 'a', ['1'] = 'b' } }", NO_ERROR, HOOK_FAILED_REJECTION, None, false ; "colliding_lua_hook_rewrite_keys_reject_call")]
#[test_case::test_case("{ abort = 'handoff only' }", NO_ERROR, HOOK_ABORT, Some("aborted"), false ; "pre_tool_hook_abort_fails_lua_turn")]
fn pre_tool_hook_judges_model_and_nested_calls(
    answer: &str,
    nested_text: &str,
    nested_err: &str,
    failure: Option<&str>,
    followups: bool,
) {
    const TOOL: &str = "pr_pre_tool_hook";
    const FREE: &str = "free";
    smol::block_on(async {
        let failure_lua = failure.map_or("nil".to_owned(), |kind| format!("{kind:?}"));
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            if hook_probe then return hook_probe(_, ctx) end
            hook_probe = function(input, tool_ctx)
                if input.nested then
                    local text, err = makima.agent.call_tool(tool_ctx, "{TOOL}", {{ value = "inner" }})
                    return "nested:" .. tostring(text) .. ":" .. tostring(err)
                end
                return "ran:" .. tostring(input.value)
            end
            local seen = {{}}
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true }}))
            assert(child:set_pre_tool_call_hook(ctx, function() return {{ reject = "replaced hook ran" }} end))
            assert(child:set_pre_tool_call_hook(ctx, function(call, hook_ctx)
                assert(assert(hook_ctx:agent()):id() == child:id())
                seen[#seen + 1] = call.origin .. ":" .. call.tool .. ":" .. tostring(call.input.value)
                if call.origin == "nested" then return {answer} end
            end))
            local result = assert(assert(child:send(ctx, "go", {{ when = "idle" }})):wait(ctx))
            local failure = {failure_lua}
            if failure then
                assert(result.status == "failed" and result.error.kind == failure, result.status)
                assert(result.error.message == "{HOOK_ABORT}", tostring(result.error.message))
            else
                assert(result.text == "{FIRST_REPLY}", result.text)
            end
            assert(table.concat(seen, ",") == "model:{TOOL}:nil,nested:{TOOL}:inner", table.concat(seen, ","))
            if {followups} then
                local fork = assert(child:fork(ctx, {{ temporary = true }}))
                assert(assert(assert(fork:send(ctx, "fork turn", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
                assert(child:set_pre_tool_call_hook(ctx, nil))
                assert(assert(assert(child:send(ctx, "unhooked turn", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
                assert(#seen == 2, table.concat(seen, ","))
            end
            assert(child:close(ctx))
        "#
            ),
        );
        fixture
            .request()
            .await
            .reply
            .send(common::canned_tool_use(TOOL, json!({ "nested": true })))
            .unwrap();
        if failure.is_none() {
            let answered = fixture.request().await;
            assert_eq!(
                last_attachment_output(&answered),
                (format!("nested:{nested_text}:{nested_err}").as_str(), false)
            );
            answered
                .reply
                .send(common::canned_reply(FIRST_REPLY))
                .unwrap();
        }
        for _ in 0..if followups { 2 } else { 0 } {
            fixture
                .request()
                .await
                .reply
                .send(common::canned_tool_use(TOOL, json!({ "value": FREE })))
                .unwrap();
            let unjudged = fixture.request().await;
            assert_eq!(
                last_attachment_output(&unjudged),
                (format!("ran:{FREE}").as_str(), false)
            );
            unjudged
                .reply
                .send(common::canned_reply(SECOND_REPLY))
                .unwrap();
        }
        fixture.finish().await;
    });
}

#[test_case::test_case(0; "zero_timeout")]
#[test_case::test_case(1; "positive_timeout")]
fn turn_wait_timeout_keeps_the_ticket_recoverable(timeout: u64) {
    smol::block_on(async {
        let expected_err = if timeout == 0 {
            "nil".to_owned()
        } else {
            format!("{TURN_WAIT_TIMEOUT:?}")
        };
        let tool = if timeout == 0 {
            "pr7_prompt_zero"
        } else {
            "pr7_prompt_positive"
        };
        let fixture = Fixture::start(
            tool,
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            assert(not pcall(child.send, child, ctx, "missing when", {{}}))
            local untouched = assert(child:status(ctx))
            assert(untouched.queued == 0 and untouched.active_turn == nil)
            local ticket = assert(child:send(ctx, "held prompt", {{ when = "idle" }}))
            local result, err = ticket:wait(ctx, {{ timeout = {timeout} }})
            assert(result == nil and err == {expected_err})
            assert(ticket:agent_id() == child:id())
            assert(ticket:result(ctx) == nil)
            local checkpoint = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            assert(assert(assert(checkpoint:send(ctx, "timeout observed", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
            local recovered = assert(ticket:wait(ctx))
            assert(recovered.text == "{FIRST_REPLY}" and recovered.status == "completed")
            assert(assert(ticket:result(ctx)).text == recovered.text)
            assert(assert(assert(child:send(ctx, "successful prompt", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
            assert(child:close(ctx))
            assert(checkpoint:close(ctx))
        "#
            ),
        );
        let a = fixture.request().await;
        let b = fixture.request().await;
        let (held, checkpoint) = if a.mentions("held prompt") {
            (a, b)
        } else {
            (b, a)
        };
        assert!(checkpoint.mentions("timeout observed"));
        assert!(
            !held.reply.is_disconnected(),
            "timeout cancelled the admitted turn"
        );
        held.reply.send(common::canned_reply(FIRST_REPLY)).unwrap();
        checkpoint
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        let successful = fixture.request().await;
        assert!(successful.mentions("successful prompt"));
        successful
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn trusted_model_catalog_filters_destination_policy_and_preserves_error_pair() {
    smol::block_on(async {
        let fixture = Fixture::start("pr7_catalog_root", "");
        assert_eq!(
            bounded(fixture.completed.recv_async(), "root setup")
                .await
                .unwrap(),
            Ok(())
        );
        assert!(matches!(
            bounded(fixture.root_ticket.wait(), "root settlement").await,
            TurnOutcome::Completed { .. }
        ));
        let handle = fixture._host.event_handle();
        fixture._host.load_source("pr7_catalog", &format!(r#"
            makima.api.register_command({{
                name = "/pr7_catalog_error", tui_only = false,
                handler = function(_, ctx)
                    local models, err = assert(ctx:agent()):available_models(ctx)
                    assert(models == nil and err == "{MODEL_CATALOG_UNAVAILABLE}")
                end,
            }})
            makima.api.register_command({{
                name = "/pr7_catalog_filtered", tui_only = false,
                handler = function(_, ctx)
                    local root = assert(ctx:agent())
                    local before = assert(root:config(ctx)).model
                    local models, err = root:available_models(ctx)
                    assert(err == nil and #models == 1 and models[1] == "{FAST_MODEL}")
                    local after = assert(root:config(ctx)).model
                    assert(before.spec == after.spec and before.thinking == after.thinking and before.fast == after.fast)
                    assert(assert(ctx:agent()):id() == root:id())
                end,
            }})
        "#)).unwrap();
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/pr7_catalog_error",
                0,
                None
            )
            .recv_timeout(TEST_TIMEOUT)
            .unwrap(),
            Ok(())
        );
        let (mut template, _events, _cancel) = common::ctx_with_canned_provider();
        template.model_policy = Arc::new(
            makima_config::ModelPolicy::new(&["anthropic/*".into()], &[UPDATED_MODEL.into()])
                .unwrap(),
        );
        let mut services = RegisteredOrchestrationTargets::new(vec![TrustedTarget {
            target: fixture.manager.root().unwrap(),
            template,
        }]);
        services.models = Ok(vec![
            UPDATED_MODEL.into(),
            FAST_MODEL.into(),
            "openai/gpt-4.1".into(),
        ]);
        handle.install_orchestration_services(Arc::new(services));
        fixture._host.wait_for_worker_barrier_for_test();
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/pr7_catalog_filtered",
                0,
                None
            )
            .recv_timeout(TEST_TIMEOUT)
            .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test_case::test_case(false; "plugin_unload")]
#[test_case::test_case(true; "manager_shutdown")]
fn trusted_config_callback_survives_subscription_gc_and_revocation(shutdown: bool) {
    smol::block_on(async {
        let fixture = Fixture::start(
            if shutdown {
                "pr7_gc_shutdown_root"
            } else {
                "pr7_gc_root"
            },
            "",
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "root setup")
                .await
                .unwrap(),
            Ok(())
        );
        assert!(matches!(
            bounded(fixture.root_ticket.wait(), "root settlement").await,
            TurnOutcome::Completed { .. }
        ));
        fixture._host.load_source("pr7_gc_config", &format!(r#"
            makima.api.register_command({{
                name = "/pr7_gc_config", tui_only = false,
                handler = function(_, ctx)
                    local root = assert(ctx:agent())
                    local selection = assert(root:set_model(ctx, {{ spec = "{FAST_MODEL}", thinking = "low", fast = true }}))
                    assert(selection.spec == "{FAST_MODEL}" and selection.thinking == "low" and selection.fast == true)
                    local disabled, selection_err = root:set_model(ctx, {{ fast = false }})
                    assert(disabled and selection_err == nil, selection_err)
                    assert(disabled.spec == selection.spec and disabled.thinking == selection.thinking and disabled.fast == false)
                    local restored = assert(root:set_model(ctx, selection))
                    for _, key in ipairs({{ "spec", "thinking", "fast" }}) do assert(restored[key] == selection[key]) end
                    local roundtrip = assert(root:config(ctx)).model
                    for _, key in ipairs({{ "spec", "thinking", "fast" }}) do assert(selection[key] == roundtrip[key]) end
                    assert(assert(root:config(ctx)).mode == "build")
                    local subscription = assert(root:on_config_change(ctx, function(event, callback_ctx)
                        assert(event.data.agent_id == root:id() and event.data.mode == "plan" and event.data.generation > 0)
                        for _, key in ipairs({{ "spec", "thinking", "fast" }}) do assert(event.data.selection[key] == selection[key]) end
                        assert(assert(root:config(callback_ctx)).mode == "plan")
                        local child = assert(makima.agent.spawn(callback_ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
                        assert(child:defer_close(callback_ctx))
                        assert(assert(child:send(callback_ctx, "callback delivered after GC", {{ when = "idle" }})):wait(callback_ctx))
                    end))
                    subscription = nil
                end,
            }})
            makima.api.register_command({{
                name = "/pr7_gc_deliver", tui_only = false,
                handler = function(_, ctx)
                    local root = assert(ctx:agent())
                    local selection = assert(root:config(ctx)).model
                    local listed_root
                    for _, reference in ipairs(assert(makima.agent.list(ctx))) do
                        if reference:id() == root:id() then listed_root = assert(makima.agent.get(ctx, reference)) end
                    end
                    assert(listed_root:set_mode(ctx, "plan") == "plan")
                    assert(assert(root:config(ctx)).mode == "plan")
                    local visible = assert(makima.agent.list(ctx))
                    local found = false
                    for _, reference in ipairs(visible) do
                        local agent = assert(makima.agent.get(ctx, reference))
                        if agent:id() == root:id() then
                            found = true
                            assert(assert(agent:config(ctx)).mode == "plan")
                            assert(assert(agent:config(ctx)).model.spec == selection.spec)
                        end
                    end
                    assert(found)
                end,
            }})
        "#)).unwrap();
        let setup = run_command(&fixture._host.command_registry(), "/pr7_gc_config", 0, None);
        assert_eq!(setup.recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));
        fixture._host.collect_garbage_for_test().unwrap();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr7_gc_deliver",
            0,
            None,
        );
        let callback = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "callback after subscription GC",
        )
        .await;
        assert!(callback.mentions("callback delivered after GC"));
        assert_eq!(command.recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));
        if shutdown {
            shutdown_manager(&fixture.manager).await;
        } else {
            fixture._host.unload("pr7_gc_config").unwrap();
        }
        wait_for_gate_drop(
            &callback,
            "revocation cancels collected subscription handler",
        )
        .await;
        if !shutdown {
            shutdown_manager(&fixture.manager).await;
        }
    });
}

#[test]
fn public_agent_tickets_retain_exact_results_across_queued_turns() {
    smol::block_on(async {
        let busy_error = AgentApiError::AgentBusy.message();
        let fixture = Fixture::start(
            "pr5_ticket_roundtrip",
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, system = "{SYSTEM}", model = {{ thinking = "off" }}, silent = true, tools = {{}},
            }}))
            local id = assert(child:id())
            assert(assert(makima.agent.get(ctx, assert(child:ref()))):id() == id)
            local first = assert(child:send(ctx, "first prompt", {{ when = "idle" }}))
            local busy, busy_err = child:send(ctx, "must not run", {{ when = "idle" }})
            assert(busy == nil and busy_err == {busy_error:?}, busy_err)
            local second = assert(child:send(ctx, "second prompt", {{ when = "queue" }}))
            assert(first:id() ~= second:id())
            assert(first:agent_id() == id and second:agent_id() == id)
            local pending, pending_err = second:result(ctx)
            assert(pending == nil and pending_err == nil)
            local invalid, invalid_err = first:wait(ctx, {{ timeout = 0 }})
            assert(invalid == nil and invalid_err == nil)
            local checkpoint = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            assert(assert(assert(checkpoint:send(ctx, "checks complete", {{ when = "idle" }})):wait(ctx)).text == "checks complete")
            assert(checkpoint:close(ctx))
            assert(assert(first:wait(ctx)).text == "{FIRST_REPLY}")
            assert(assert(second:wait(ctx)).text == "{SECOND_REPLY}")
            assert(assert(first:result(ctx)).text == "{FIRST_REPLY}")
            assert(assert(first:wait(ctx)).text == "{FIRST_REPLY}")
            assert(assert(second:result(ctx)).text == "{SECOND_REPLY}")
            assert(child:close(ctx))
        "#
            ),
        );
        let request_a = fixture.request().await;
        let request_b = fixture.request().await;
        let (first, checkpoint) = if request_a.mentions("first prompt") {
            (request_a, request_b)
        } else {
            (request_b, request_a)
        };
        assert!(checkpoint.mentions("checks complete"));
        checkpoint
            .reply
            .send(common::canned_reply("checks complete"))
            .unwrap();
        assert_eq!(first.model, common::default_model().spec());
        assert_eq!(
            first.options.thinking,
            makima_providers::ThinkingConfig::Off
        );
        assert!(!first.options.fast);
        assert!(first.system.contains(SYSTEM));
        assert!(common::tool_names(&first.tools).is_empty());
        assert!(first.mentions("first prompt"));
        assert!(
            fixture.requests.is_empty(),
            "queued turn started before gated turn finished"
        );
        first.reply.send(common::canned_reply(FIRST_REPLY)).unwrap();
        let second = fixture.request().await;
        let history = serde_json::to_string(&second.messages).unwrap();
        assert!(history.contains(FIRST_REPLY));
        assert!(history.contains("second prompt"));
        assert!(!history.contains("must not run"));
        second
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn public_agent_model_change_controls_next_request_without_losing_history() {
    smol::block_on(async {
        let stale_error = AgentApiError::StaleTurn.message();
        let fixture = Fixture::start(
            "pr5_model_change",
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local first = assert(child:send(ctx, "before model change", {{ when = "idle" }}))
            assert(assert(first:wait(ctx)).text == "{FIRST_REPLY}")
            assert(child:set_model(ctx, "{UPDATED_MODEL}"))
            local second = assert(child:send(ctx, "after model change", {{ when = "idle", after_turn = first:id() }}))
            assert(assert(second:wait(ctx)).text == "{SECOND_REPLY}")
            local stale, stale_err = child:send(ctx, "stale checkpoint must not run", {{ when = "idle", after_turn = first:id() }})
            assert(stale == nil and stale_err == {stale_error:?}, stale_err)
            local transcript = assert(child:transcript(ctx, {{ through_turn = first:id(), last_messages = 100, max_bytes = 65536 }}))
            assert(transcript.through_turn == first:id())
            assert(transcript.truncated == false)
            assert(#transcript.messages == 2)
            local latest = assert(child:transcript(ctx, {{ last_messages = 1, max_bytes = 65536 }}))
            assert(latest.truncated == true and #latest.messages == 1)
            assert(latest.omitted_messages >= 3)
            assert(assert(first:result(ctx)).text == "{FIRST_REPLY}")
            assert(child:close(ctx))
        "#
            ),
        );
        let first = fixture.request().await;
        assert_eq!(first.model, common::default_model().spec());
        first.reply.send(common::canned_reply(FIRST_REPLY)).unwrap();
        let second = fixture.request().await;
        assert_eq!(second.model, UPDATED_MODEL);
        let history = serde_json::to_string(&second.messages).unwrap();
        assert!(history.contains(FIRST_REPLY));
        assert!(history.contains("after model change"));
        second
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test_case::test_case(Some(SYSTEM); "custom_system")]
#[test_case::test_case(None; "empty_custom_system")]
fn public_child_mode_changes_provider_system_after_queued_turns(custom: Option<&str>) {
    const OWNER: &str = "pr160_mode_system";
    const COMMAND: &str = "/pr160_mode_system";
    const OLD_MODE: &str = "pr160_old_mode";
    const NEW_MODE: &str = "pr160_new_mode";
    const OLD_PROMPT: &str = "old mode directive";
    const NEW_PROMPT: &str = "new mode directive";
    const MODEL_IDENTITY: &str =
        "# Model identity\n- Model: claude-sonnet-4-20250514\n- Provider: anthropic";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            OWNER,
            FixtureOptions {
                mode: Some(AgentMode::Custom(ModeId::parse(OLD_MODE))),
                modes: vec![
                    makima_agent::ModeDefSpec {
                        name: OLD_MODE.into(),
                        system_prompt: Some(OLD_PROMPT.into()),
                        ..Default::default()
                    },
                    makima_agent::ModeDefSpec {
                        name: NEW_MODE.into(),
                        system_prompt: Some(NEW_PROMPT.into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            "",
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "mode setup")
                .await
                .unwrap(),
            Ok(())
        );
        bounded(fixture.root_ticket.wait(), "mode root settlement").await;
        let system_option = custom
            .map(|system| format!("system = {system:?},"))
            .unwrap_or_default();
        fixture._host.load_source(OWNER, &format!(r#"
            makima.api.register_command({{
                name = "{COMMAND}", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}}, {system_option} }}))
                    local first = assert(child:send(ctx, "old mode first", {{ when = "idle" }}))
                    local queued = assert(child:send(ctx, "old mode queued", {{ when = "queue" }}))
                    assert(child:set_mode(ctx, "{NEW_MODE}") == "{NEW_MODE}")
                    assert(assert(first:wait(ctx)).text == "{FIRST_REPLY}")
                    assert(assert(queued:wait(ctx)).text == "{SECOND_REPLY}")
                    local latest = assert(child:send(ctx, "new mode turn", {{ when = "idle" }}))
                    assert(assert(latest:wait(ctx)).text == "{FIRST_REPLY}")
                    assert(assert(first:result(ctx)).text == "{FIRST_REPLY}")
                    assert(child:close(ctx))
                end,
            }})
        "#)).unwrap();
        let command = run_command(&fixture._host.command_registry(), COMMAND, 0, None);
        for (prompt, reply) in [
            (OLD_PROMPT, FIRST_REPLY),
            (OLD_PROMPT, SECOND_REPLY),
            (NEW_PROMPT, FIRST_REPLY),
        ] {
            let request =
                request_with_command_diagnostics(&fixture.requests, &command, "child mode request")
                    .await;
            let expected = custom.map_or_else(
                || prompt.to_owned(),
                |system| format!("{prompt}\n\n{system}"),
            );
            assert_eq!(request.system, format!("{expected}\n\n{MODEL_IDENTITY}"));
            request.reply.send(common::canned_reply(reply)).unwrap();
        }
        assert_eq!(
            bounded(command.recv_async(), "mode command completion")
                .await
                .unwrap(),
            Ok(())
        );
        assert!(fixture.requests.is_empty());
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn required_output_schema_rejects_excluded_mode_without_allocating_and_preserves_mode() {
    const OWNER: &str = "pr160_schema_policy";
    const COMMAND: &str = "/pr160_schema_policy";
    const DENIED_MODE: &str = "pr160_schema_denied";
    const ALLOWED_MODE: &str = "pr160_schema_allowed";
    const POLICY_ERROR: &str =
        "output_schema requires tool 'structured_output' but the selected mode excludes it";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            OWNER,
            FixtureOptions {
                mode: Some(AgentMode::Custom(ModeId::parse(DENIED_MODE))),
                modes: vec![
                    makima_agent::ModeDefSpec {
                        name: DENIED_MODE.into(),
                        tools: Some(vec![OWNER.into()]),
                        ..Default::default()
                    },
                    makima_agent::ModeDefSpec {
                        name: ALLOWED_MODE.into(),
                        tools: Some(vec!["structured_output".into()]),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            "",
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "schema setup")
                .await
                .unwrap(),
            Ok(())
        );
        bounded(fixture.root_ticket.wait(), "schema root settlement").await;
        fixture._host.load_source(OWNER, &format!(r#"
            makima.api.register_command({{
                name = "{COMMAND}", tui_only = false,
                handler = function(_, ctx)
                    local opts = {{ inherit_provider = true, silent = true, output_schema = {{ type = "object", properties = {{ answer = {{ type = "integer" }} }}, required = {{ "answer" }} }} }}
                    local before = #assert(makima.agent.list(ctx))
                    local rejected, policy_err = makima.agent.spawn(ctx, opts)
                    assert(rejected == nil and policy_err == {POLICY_ERROR:?}, policy_err)
                    assert(#assert(makima.agent.list(ctx)) == before)
                    local root = assert(ctx:agent())
                    assert(root:set_mode(ctx, "{ALLOWED_MODE}") == "{ALLOWED_MODE}")
                    local child = assert(makima.agent.spawn(ctx, opts))
                    local mode, err = child:set_mode(ctx, "{DENIED_MODE}")
                    assert(mode == nil and err == {POLICY_ERROR:?}, err)
                    assert(assert(child:config(ctx)).mode == "{ALLOWED_MODE}")
                    local controlled = assert(makima.agent.get(ctx, assert(child:ref())))
                    local changed, change_err = controlled:set_mode(ctx, "{DENIED_MODE}")
                    assert(changed == nil and change_err == {POLICY_ERROR:?}, change_err)
                    assert(assert(controlled:config(ctx)).mode == "{ALLOWED_MODE}")
                    local turn = assert(child:send(ctx, "required schema under allowed mode", {{ when = "idle" }}))
                    local result = assert(turn:wait(ctx))
                    assert(result.status == "completed" and result.captured.answer == 42)
                    assert(child:close(ctx))
                    assert(assert(turn:result(ctx)).captured.answer == 42)
                end,
            }})
        "#)).unwrap();
        let command = run_command(&fixture._host.command_registry(), COMMAND, 0, None);
        let request =
            request_with_command_diagnostics(&fixture.requests, &command, "allowed schema request")
                .await;
        assert_eq!(
            common::tool_names(&request.tools),
            vec!["structured_output"]
        );
        assert!(request.mentions("required schema under allowed mode"));
        request
            .reply
            .send(common::canned_tool_use(
                "structured_output",
                json!({ "answer": 42 }),
            ))
            .unwrap();
        let completion = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "allowed schema completion",
        )
        .await;
        completion
            .reply
            .send(common::canned_reply(CAPTURE_REPLY))
            .unwrap();
        assert_eq!(
            bounded(command.recv_async(), "schema command completion")
                .await
                .unwrap(),
            Ok(())
        );
        assert!(fixture.requests.is_empty());
        shutdown_manager(&fixture.manager).await;
    });
}

#[test_case::test_case(AgentMode::Build, "pr5_tool_authority_build", false, false ; "build")]
#[test_case::test_case(AgentMode::Plan("/test/authority-plan.md".into()), "pr5_tool_authority_plan", true, true ; "restricted_plan")]
#[test_case::test_case(AgentMode::Custom(ModeId::Custom(TOOLS_ONLY_MODE.into())), "pr5_tool_authority_tools_only", true, false ; "tools_only_custom")]
fn executing_child_tool_cannot_control_ancestor_or_sibling(
    mode: AgentMode,
    tool: &'static str,
    mode_locked: bool,
    write_restricted: bool,
) {
    smol::block_on(async {
        let mode_key = mode.id().key().to_owned();
        let probe = format!("{tool}_probe");
        let (parent_id, child_id) = (AgentId::generate(), AgentId::generate());
        let not_descendant = ManagerError::NotDescendant {
            parent_id,
            child_id,
        }
        .to_string();
        let (parent_placeholder, child_placeholder) = (parent_id.to_string(), child_id.to_string());
        let fixture = Fixture::start_with_options(
            tool,
            FixtureOptions {
                mode: Some(mode),
                authority_probes: true,
                ..Default::default()
            },
            &format!(
                r#"
            local parent = assert(ctx:agent())
            local parent_id = assert(parent:id())
            local sibling = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local sibling_ref = assert(sibling:ref())
            pr5_child_authority_handler = function(_, child_ctx)
                    local current = assert(child_ctx:agent())
                    assert(current:id() ~= parent_id)
                    local function not_descendant(target)
                        return (({not_descendant:?}):gsub({child_placeholder:?}, target:id()):gsub({parent_placeholder:?}, current:id()))
                    end
                    if {mode_locked} then
                        assert(assert(current:config(child_ctx)).mode == {mode_key:?})
                        local changed, mode_err = current:set_mode(child_ctx, "build")
                        assert(changed == nil and mode_err == {RESTRICTED_MODE_CHANGE:?}, mode_err)
                    end
                    if {write_restricted} then
                        local written, write_err = makima.agent.call_tool(child_ctx, "{tool}_write", {{ path = "/test/forbidden.txt" }})
                        assert(written == nil and write_err == {PLAN_WRITE_RESTRICTED:?}, write_err)
                        assert(not pr5_nested_write_entered)
                    end
                    for _, target in ipairs({{ parent, sibling }}) do
                        local denied = not_descendant(target)
                        local status, status_err = target:status(child_ctx)
                        assert(status == nil and status_err == {NOT_DESCENDANT_OF_CALLER:?}, status_err)
                        local sent, send_err = target:send(child_ctx, "forbidden", {{ when = "idle" }})
                        assert(sent == nil and send_err == denied, send_err)
                        local cancelled, cancel_err = target:cancel(child_ctx)
                        assert(cancelled == nil and cancel_err == denied, cancel_err)
                        local closed, close_err = target:close(child_ctx)
                        assert(closed == nil and close_err == denied, close_err)
                        local changed, mode_err = target:set_mode(child_ctx, "build")
                        assert(changed == nil and mode_err == denied, mode_err)
                        local updated, model_err = target:set_model(child_ctx, "{UPDATED_MODEL}")
                        assert(updated == nil and model_err == denied, model_err)
                    end
                    local visible = {{}}
                    for _, reference in ipairs(assert(makima.agent.list(child_ctx))) do
                        visible[reference:id()] = reference
                    end
                    assert(visible[parent_id] ~= nil and visible[current:id()] ~= nil)
                    assert(visible[sibling:id()] == nil)
                    assert(assert(makima.agent.get(child_ctx, visible[current:id()])):id() == current:id())
                    local listed_parent, listed_err = makima.agent.get(child_ctx, visible[parent_id])
                    assert(listed_parent == nil and listed_err == not_descendant(parent), listed_err)
                    local foreign, foreign_err = makima.agent.get(child_ctx, sibling_ref)
                    assert(foreign == nil and foreign_err == not_descendant(sibling), foreign_err)
                    local root_ref = assert(makima.agent.root(child_ctx))
                    local ancestor, ancestor_err = makima.agent.get(child_ctx, root_ref)
                    assert(ancestor == nil and ancestor_err == not_descendant(parent), ancestor_err)
                    return "scope enforced"
                end
            local callable = assert(makima.agent.callable_tools(ctx))
            local found = false
            for _, entry in ipairs(callable) do if entry.name == "{probe}" then found = true end end
            assert(found, "parent callable probe missing before child preparation")
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true,
                tools = {{
                    {{ name = "{probe}", description = "check scope", input_schema = {{ type = "object", properties = {{}} }} }},
                    {{ name = "{tool}_write", description = "nested write", input_schema = {{ type = "object", properties = {{}} }} }},
                }},
            }}))
            local ticket = assert(child:send(ctx, "check authority", {{ when = "idle" }}))
            assert(assert(ticket:wait(ctx)).text == "{SECOND_REPLY}")
            assert(assert(sibling:status(ctx)).status == "idle")
            assert(child:close(ctx))
            for _ = 1, 3 do
                assert(assert(ticket:result(ctx)).text == "{SECOND_REPLY}")
                assert(assert(ticket:wait(ctx)).text == "{SECOND_REPLY}")
            end
            assert(sibling:close(ctx))
        "#
            ),
        );
        let first = fixture.request().await;
        assert!(
            common::tool_names(&first.tools).contains(&probe),
            "child admission filtered probe before dispatch (mode={mode_key}): {:?}",
            first.tools
        );
        first
            .reply
            .send(common::canned_tool_use(&probe, json!({})))
            .unwrap();
        let second = fixture.request().await;
        assert!(
            second.mentions("scope enforced"),
            "child tool response: {:?}",
            second.messages
        );
        second
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn trusted_command_controls_real_root_and_rejects_foreign_task_context() {
    smol::block_on(async {
        let fixture = Fixture::start("pr5_trusted_root_setup", "");
        assert_eq!(
            bounded(
                fixture.completed.recv_async(),
                "integration channel receive"
            )
            .await
            .unwrap(),
            Ok(())
        );
        assert!(matches!(
            bounded(fixture.root_ticket.wait(), "fixture root settlement").await,
            TurnOutcome::Completed { .. }
        ));
        let provider = Arc::new(ScriptedProvider {
            requests: flume::unbounded().0,
        });
        let (template, _events, _cancel) = common::ctx_with_provider(provider);
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: fixture.manager.root().unwrap(),
                template,
            },
        ])));
        fixture._host.load_source("pr5_trusted_command", &format!(r#"
            local retained
            makima.api.register_command({{
                name = "/pr5_capture", description = "retain an invocation-bound context", tui_only = false,
                handler = function(_, ctx)
                    assert(ctx ~= nil)
                    local root = assert(ctx:agent())
                    assert(root:id() == assert(makima.agent.root(ctx)):id())
                    assert(root:id() == assert(makima.agent.get(ctx, assert(root:ref()))):id())
                    assert(root:set_mode(ctx, "plan") == "plan")
                    retained = {{ ctx = ctx, root = root }}
                end,
            }})
            makima.api.register_command({{
                name = "/pr5_verify", description = "reject expired authority and use fresh authority", tui_only = false,
                handler = function(_, ctx)
                    local rejected, err = retained.root:status(retained.ctx)
                    assert(rejected == nil and err == {ORCHESTRATION_CONTEXT_EXPIRED:?}, err)
                    local root = assert(ctx:agent())
                    assert(root:id() == retained.root:id())
                    assert(root:set_mode(ctx, "build") == "build")
                end,
            }})
        "#)).unwrap();
        for command in ["/pr5_capture", "/pr5_verify"] {
            let completion = run_command(&fixture._host.command_registry(), command, 0, None);
            let result = futures_lite::future::race(
                async { completion.recv_async().await.unwrap() },
                async {
                    smol::Timer::after(TEST_TIMEOUT).await;
                    panic!("trusted command never completed")
                },
            )
            .await;
            assert_eq!(result, Ok(()));
            let config = fixture
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap();
            if command == "/pr5_capture" {
                let plans = fixture
                    ._state_dir
                    .path()
                    .canonicalize()
                    .unwrap()
                    .join(PLANS_DIR);
                assert!(config.mode.plan_path().unwrap().starts_with(plans));
            } else {
                assert_eq!(config.mode, AgentMode::Build);
            }
        }
        shutdown_manager(&fixture.manager).await;
    });
}

/// A trusted command handler carries the pinned template but no dispatch
/// authority. `makima.agent.resolve_model` reads only that template, so a weaker
/// tier must resolve there instead of failing with a capability error.
#[test]
fn trusted_command_handler_resolves_weaker_model_tier() {
    smol::block_on(async {
        let fixture = Fixture::start("resolve_model_tier", "");
        assert_eq!(
            bounded(fixture.completed.recv_async(), "fixture setup completion")
                .await
                .unwrap(),
            Ok(())
        );
        fixture
            ._host
            .load_source(
                "resolve_model_tier_command",
                r#"
            makima.api.register_command({
                name = "/resolve_model_tier", description = "resolve the weak tier", tui_only = false,
                handler = function(_, ctx)
                    local model, err = makima.agent.resolve_model(ctx, { tier = "weak" })
                    assert(model ~= nil, err)
                    assert(model.tier == "weak", "expected weak tier, got " .. model.tier)
                end,
            })
        "#,
            )
            .unwrap();
        let result = run_command(
            &fixture._host.command_registry(),
            "/resolve_model_tier",
            0,
            None,
        )
        .recv_timeout(TEST_TIMEOUT)
        .expect("trusted command never completed");
        assert_eq!(result, Ok(()));
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn tool_spawn_preserves_executing_turn_configuration_after_committed_change() {
    smol::block_on(async {
        let disk = tempfile::tempdir().unwrap();
        let (entered, entries) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let committed = Arc::new(Mutex::new(None));
        let coordinator = Arc::new(Mutex::new(None));
        let path = disk.path().join("config.json");
        let reserve = gated_config_mutations(
            Arc::new(GatedConfigCheckpoint {
                path: path.clone(),
                entered,
                released,
                after_claim: false,
            }),
            Arc::clone(&committed),
            Arc::clone(&coordinator),
        );
        let fixture = Fixture::start_with_options(
            "pr5_tool_spawn_config",
            FixtureOptions {
                config_mutations: Some(reserve),
                ..Default::default()
            },
            &format!(
                r#"
            local parent = assert(ctx:agent())
            assert(parent:set_model(ctx, {{ spec = "{FAST_MODEL}", thinking = "low", fast = true }}))
            assert(parent:set_mode(ctx, "plan") == "plan")
            local child = assert(makima.agent.spawn(ctx, {{ silent = true, tools = {{}} }}))
            assert(assert(assert(child:send(ctx, "turn snapshot", {{ when = "idle" }})):wait(ctx)).text == "{FIRST_REPLY}")
            assert(child:close(ctx))
        "#
            ),
        );
        bounded(entries.recv_async(), "model checkpoint stage")
            .await
            .unwrap();
        assert!(fixture.root_ticket.peek_result().is_none());
        assert!(!path.exists());
        assert_eq!(
            committed.lock().unwrap().as_ref().unwrap().model.spec(),
            common::default_model().spec()
        );
        release.send(()).unwrap();
        bounded(entries.recv_async(), "mode checkpoint stage")
            .await
            .unwrap();
        assert!(fixture.root_ticket.peek_result().is_none());
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(saved["model"], FAST_MODEL);
        assert_eq!(saved["mode"], "build");
        assert_eq!(
            committed.lock().unwrap().as_ref().unwrap().mode,
            AgentMode::Build
        );
        release.send(()).unwrap();
        let request = fixture.request().await;
        let parent = fixture
            .manager
            .root()
            .unwrap()
            .effective_config()
            .unwrap()
            .unwrap();
        let host = committed.lock().unwrap().clone().unwrap();
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(parent.model.spec(), FAST_MODEL);
        assert_eq!(host.model.spec(), parent.model.spec());
        assert_eq!(host.thinking, parent.thinking);
        assert_eq!(host.fast, parent.fast);
        assert_eq!(host.mode, parent.mode);
        assert_eq!(saved["model"], parent.model.spec());
        assert_eq!(saved["thinking"], parent.thinking.to_string());
        assert_eq!(saved["fast"], parent.fast);
        assert_eq!(saved["mode"], parent.mode.id().key());
        let options = coordinator
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .read()
            .options();
        for (id, expected) in [
            ("model", FAST_MODEL),
            ("thinking", "low"),
            ("fast", "enabled"),
        ] {
            let option = options
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == id)
                .unwrap();
            assert_eq!(option.current_value.as_ref(), expected);
        }
        assert!(fixture.root_ticket.peek_result().is_none());
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap();
        let config = fixture
            .manager
            .lookup(child.agent_id)
            .unwrap()
            .effective_config()
            .unwrap()
            .unwrap();
        assert_eq!(config.model.spec(), common::default_model().spec());
        assert_eq!(config.thinking, ThinkingConfig::Off);
        assert!(!config.fast);
        assert_eq!(config.mode, AgentMode::Build);
        assert_eq!(request.model, common::default_model().spec());
        assert_eq!(request.options.thinking, config.thinking);
        assert!(!request.options.fast);
        request
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn trusted_spawn_inherits_configuration_committed_in_same_invocation() {
    smol::block_on(async {
        let fixture = Fixture::start("pr5_spawn_config_setup", "");
        assert_eq!(
            bounded(fixture.completed.recv_async(), "root completion")
                .await
                .unwrap(),
            Ok(())
        );
        bounded(fixture.root_ticket.wait(), "root settlement").await;
        fixture._host.load_source("pr5_spawn_config", &format!(r#"
            makima.api.register_command({{
                name = "/pr5_spawn_config", tui_only = false,
                handler = function(_, ctx)
                    local parent = assert(ctx:agent())
                    assert(parent:set_model(ctx, {{ spec = "{FAST_MODEL}", thinking = "low", fast = true }}))
                    assert(parent:set_mode(ctx, "plan") == "plan")
                    local child = assert(makima.agent.spawn(ctx, {{ silent = true, tools = {{}} }}))
                    local selection = assert(child:config(ctx)).model
                    assert(selection.spec == "{FAST_MODEL}")
                    assert(selection.thinking == "low" and selection.fast == true)
                    assert(assert(assert(child:send(ctx, "inherited configuration", {{ when = "idle" }})):wait(ctx)).text == "{FIRST_REPLY}")
                    assert(child:close(ctx))
                end,
            }})
        "#)).unwrap();
        fixture._host.wait_for_worker_barrier_for_test();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr5_spawn_config",
            0,
            None,
        );
        let request = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "trusted child first request",
        )
        .await;
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap();
        let config = fixture
            .manager
            .lookup(child.agent_id)
            .unwrap()
            .effective_config()
            .unwrap()
            .unwrap();
        assert_eq!(config.model.spec(), FAST_MODEL);
        assert_eq!(config.thinking, ThinkingConfig::Effort(Effort::Low));
        assert!(config.fast);
        assert!(
            matches!(&config.mode, AgentMode::Plan(path) if path.starts_with(fixture._state_dir.path().canonicalize().unwrap())),
            "{:?}",
            config.mode
        );
        assert_eq!(config.mode_def.as_ref().unwrap().id.key(), "plan");
        assert_eq!(request.model, FAST_MODEL);
        assert_eq!(request.options.thinking, config.thinking);
        assert!(request.options.fast);
        assert!(request.tools.as_array().unwrap().is_empty());
        request
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        assert_eq!(
            bounded(command.recv_async(), "trusted command completion")
                .await
                .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

/// `compaction` is checked against registered strategies when set, commits
/// to the root and to a child, and is inherited: a turn ctx spawn takes the
/// strategy the turn was admitted with, a trusted spawn the committed one,
/// the spawn option overrides both, and a fork keeps its source's.
#[test]
fn compaction_option_is_validated_and_inherited() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_compaction_option",
            FixtureOptions {
                compaction: Some(ADMITTED_STRATEGY),
                plugin_source: format!(
                    r#"for _, name in ipairs({{ "{ADMITTED_STRATEGY}", "{COMMITTED_STRATEGY}", "{SPAWNED_STRATEGY}" }}) do
                        makima.compaction.register(name, function() end)
                    end"#
                ),
                ..Default::default()
            },
            &format!(
                r#"
            local function strategy(agent) return assert(agent:config(ctx)).options.compaction end
            local parent = assert(ctx:agent())
            local ok, err = parent:set_option(ctx, "compaction", "{MISSING_STRATEGY}")
            assert(ok == nil and err:find("{UNKNOWN_STRATEGY_ERROR}", 1, true), err)
            ok, err = makima.agent.spawn(ctx, {{ silent = true, tools = {{}}, compaction = "{MISSING_STRATEGY}" }})
            assert(ok == nil and err:find("{UNKNOWN_STRATEGY_ERROR}", 1, true), err)
            assert(parent:set_option(ctx, "compaction", "{COMMITTED_STRATEGY}"))
            assert(strategy(parent) == "{COMMITTED_STRATEGY}")
            local inherited = assert(makima.agent.spawn(ctx, {{ silent = true, tools = {{}} }}))
            assert(strategy(inherited) == "{ADMITTED_STRATEGY}", strategy(inherited))
            local chosen = assert(makima.agent.spawn(ctx, {{ silent = true, tools = {{}}, compaction = "{SPAWNED_STRATEGY}" }}))
            assert(strategy(chosen) == "{SPAWNED_STRATEGY}")
            assert(inherited:set_option(ctx, "compaction", "{SPAWNED_STRATEGY}"))
            assert(strategy(inherited) == "{SPAWNED_STRATEGY}")
            local fork = assert(chosen:fork(ctx, {{ temporary = true }}))
            assert(strategy(fork) == "{SPAWNED_STRATEGY}")
            for _, agent in ipairs({{ fork, chosen, inherited }}) do assert(agent:close(ctx)) end
        "#
            ),
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "root completion")
                .await
                .unwrap(),
            Ok(())
        );
        bounded(fixture.root_ticket.wait(), "root settlement").await;
        fixture
            ._host
            .load_source(
                "pr_compaction_trusted",
                &format!(
                    r#"
            makima.api.register_command({{
                name = "/pr_compaction_trusted", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{ silent = true, tools = {{}} }}))
                    assert(assert(child:config(ctx)).options.compaction == "{COMMITTED_STRATEGY}")
                    assert(child:close(ctx))
                end,
            }})
        "#
                ),
            )
            .unwrap();
        fixture._host.wait_for_worker_barrier_for_test();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr_compaction_trusted",
            0,
            None,
        );
        assert_eq!(
            bounded(command.recv_async(), "trusted command completion")
                .await
                .unwrap(),
            Ok(())
        );
        assert!(fixture.requests.is_empty());
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn trusted_context_controls_another_registered_graph_with_fresh_authority() {
    smol::block_on(async {
        let first = Fixture::start("pr5_registered_first", "");
        let second = Fixture::start("pr5_registered_second", "");
        assert_eq!(
            bounded(first.completed.recv_async(), "integration channel receive")
                .await
                .unwrap(),
            Ok(())
        );
        assert_eq!(
            bounded(second.completed.recv_async(), "integration channel receive")
                .await
                .unwrap(),
            Ok(())
        );
        let (template, _events, _cancel) = common::ctx_with_canned_provider();
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: first.manager.root().unwrap(),
                template: template.clone(),
            },
            TrustedTarget {
                target: second.manager.root().unwrap(),
                template,
            },
        ]));
        let handle = first._host.event_handle();
        handle.install_orchestration_services(services.clone());
        first._host.load_source("pr5_registered_graphs", r#"
            local other
            local other_ref
            makima.api.register_command({
                name = "/pr5_register_capture", description = "capture the second graph", tui_only = false,
                handler = function(_, ctx)
                    other = assert(ctx:agent())
                    other_ref = assert(other:ref())
                end,
            })
            makima.api.register_command({
                name = "/pr5_register_control", description = "control a registered graph from another target", tui_only = false,
                handler = function(_, ctx)
                    local current = assert(ctx:agent())
                    local resolved = assert(makima.agent.get(ctx, other_ref))
                    assert(resolved:id() == other:id())
                    assert(resolved:id() ~= current:id())
                    assert(other:set_mode(ctx, "plan") == "plan")
                    assert(other:cancel(ctx))
                    assert(assert(current:status(ctx)).status == "idle")
                end,
            })
        "#).unwrap();
        for (index, command) in ["/pr5_register_capture", "/pr5_register_control"]
            .into_iter()
            .enumerate()
        {
            services
                .selected
                .store(usize::from(index == 0), Ordering::SeqCst);
            assert_eq!(
                run_command(&first._host.command_registry(), command, 0, None)
                    .recv_timeout(TEST_TIMEOUT)
                    .unwrap(),
                Ok(())
            );
        }
        assert_eq!(
            first
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .mode,
            AgentMode::Build
        );
        assert!(matches!(
            second
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .mode,
            AgentMode::Plan(_)
        ));
        shutdown_manager(&first.manager).await;
        shutdown_manager(&second.manager).await;
    });
}

#[test_case::test_case(false ; "build")]
#[test_case::test_case(true ; "restricted_plan")]
fn tool_context_rejects_foreign_manager_handles_captured_by_trusted_command(restricted: bool) {
    smol::block_on(async {
        let owner = Fixture::start("pr5_foreign_owner", "");
        assert_eq!(
            bounded(owner.completed.recv_async(), "integration channel receive")
                .await
                .unwrap(),
            Ok(())
        );
        let other = Fixture::start("pr5_foreign_other", "");
        assert_eq!(
            bounded(other.completed.recv_async(), "integration channel receive")
                .await
                .unwrap(),
            Ok(())
        );
        let (template, _events, _cancel) = common::ctx_with_canned_provider();
        let handle = owner._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: other.manager.root().unwrap(),
                template,
            },
        ])));
        owner._host.load_source("pr5_foreign_scope", &format!(r#"
            local foreign
            local foreign_ref
            makima.api.register_command({{
                name = "/pr5_foreign_capture", description = "capture a host-registered second runtime", tui_only = false,
                handler = function(_, ctx)
                    foreign = assert(ctx:agent())
                    foreign_ref = assert(foreign:ref())
                    assert(foreign:set_mode(ctx, "plan") == "plan")
                end,
            }})
            makima.api.register_tool({{
                name = "pr5_reject_foreign", description = "reject handles from another manager",
                schema = {{ type = "object", properties = {{}} }},
                handler = function(_, ctx)
                    local target, lookup_err = makima.agent.get(ctx, foreign_ref)
                    assert(target == nil and lookup_err == {FOREIGN_AGENT_REFERENCE:?}, lookup_err)
                    for _, operation in ipairs({{ "status", "cancel", "close" }}) do
                        local result, err = foreign[operation](foreign, ctx)
                        assert(result == nil and err == {OTHER_RUNTIME:?}, err)
                    end
                    local sent, send_err = foreign:send(ctx, "foreign must not run", {{ when = "idle" }})
                    assert(sent == nil and send_err == {OTHER_RUNTIME:?}, send_err)
                    local changed, mode_err = foreign:set_mode(ctx, "build")
                    assert(changed == nil and mode_err == {OTHER_RUNTIME:?}, mode_err)
                    local updated, model_err = foreign:set_model(ctx, {UPDATED_MODEL:?})
                    assert(updated == nil and model_err == {OTHER_RUNTIME:?}, model_err)
                    return "foreign runtime rejected"
                end,
            }})
        "#)).unwrap();
        assert_eq!(
            run_command(
                &owner._host.command_registry(),
                "/pr5_foreign_capture",
                0,
                None
            )
            .recv_timeout(TEST_TIMEOUT)
            .unwrap(),
            Ok(())
        );
        assert!(matches!(
            other
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .mode,
            AgentMode::Plan(_)
        ));
        let (mut context, _events, _cancel) = common::ctx_with_canned_provider();
        if restricted {
            context.mode = AgentMode::Plan("/test/foreign-plan.md".into());
        }
        let (completed_tx, completed) = flume::bounded(1);
        let root = owner.manager.root().unwrap();
        let mut config = (*root.actor().unwrap().effective_config().unwrap()).clone();
        config.mode = context.mode.clone();
        let child = owner
            .manager
            .spawn_child_trusted_with_config(
                &root,
                config,
                Default::default(),
                Vec::new(),
                None,
                |_| {
                    Ok::<_, String>(Box::new(LuaInvocationBackend {
                        registry: owner._host.registry(),
                        context,
                        tool: "pr5_reject_foreign",
                        completed: completed_tx,
                        observations: flume::unbounded().0,
                        invocation_cancel: None,
                        sibling: None,
                        setup: None,
                    }) as Box<dyn ActorBackend>)
                },
            )
            .await
            .unwrap();
        let ticket = child
            .actor()
            .unwrap()
            .submit(
                AgentInput {
                    message: "check foreign scope".into(),
                    images: Vec::new(),
                    preamble: Vec::new(),
                    prompt: None,
                },
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert_eq!(
            bounded(completed.recv_async(), "integration channel receive")
                .await
                .unwrap(),
            Ok(())
        );
        assert!(matches!(
            bounded(ticket.wait(), "child turn settlement").await,
            TurnOutcome::Completed { .. }
        ));
        assert!(matches!(
            other
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .mode,
            AgentMode::Plan(_)
        ));
        shutdown_manager(&owner.manager).await;
        shutdown_manager(&other.manager).await;
    });
}

#[test]
fn trusted_mode_changes_preserve_registered_target_model_policy() {
    smol::block_on(async {
        let owner = Fixture::start("pr5_destination_owner", "");
        let restricted = Fixture::start_with_mode(
            "pr5_destination_restricted",
            "",
            AgentMode::Plan("/test/destination-plan.md".into()),
        );
        assert_eq!(
            bounded(owner.completed.recv_async(), "integration channel receive")
                .await
                .unwrap(),
            Ok(())
        );
        assert_eq!(
            bounded(
                restricted.completed.recv_async(),
                "integration channel receive"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let (build_template, _events, _cancel) = common::ctx_with_canned_provider();
        let mut restricted_template = build_template.clone();
        restricted_template.mode = AgentMode::Plan("/test/destination-plan.md".into());
        restricted_template.model_policy = Arc::new(
            makima_config::ModelPolicy::new(&[common::default_model().spec()], &[]).unwrap(),
        );
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: owner.manager.root().unwrap(),
                template: build_template,
            },
            TrustedTarget {
                target: restricted.manager.root().unwrap(),
                template: restricted_template,
            },
        ]));
        let handle = owner._host.event_handle();
        handle.install_orchestration_services(services.clone());
        let not_allowed = SessionOptionError::PolicyRejected(UPDATED_MODEL.into()).to_string();
        owner
            ._host
            .load_source(
                "pr5_destination_policy",
                &format!(
                    r#"
            local target
            makima.api.register_command({{
                name = "/pr5_destination_capture", tui_only = false,
                handler = function(_, ctx) target = assert(ctx:agent()) end,
            }})
            makima.api.register_command({{
                name = "/pr5_destination_attack", tui_only = false,
                handler = function(_, ctx)
                    assert(assert(ctx:agent()):id() ~= target:id())
                    assert(target:set_mode(ctx, "build") == "build")
                    local changed, model_err = target:set_model(ctx, {UPDATED_MODEL:?})
                    assert(changed == nil and model_err == {not_allowed:?}, model_err)
                    local before = assert(target:config(ctx)).model
                    local selection, selection_err = target:set_model(ctx, {{ thinking = "low" }})
                    assert(selection and selection_err == nil, selection_err)
                    assert(selection.spec == before.spec and selection.fast == before.fast and selection.thinking == "low")
                    assert(assert(target:config(ctx)).model.thinking == selection.thinking)
                end,
            }})
        "#
                ),
            )
            .unwrap();
        for (selected, command) in [
            (1, "/pr5_destination_capture"),
            (0, "/pr5_destination_attack"),
        ] {
            services.selected.store(selected, Ordering::SeqCst);
            assert_eq!(
                run_command(&owner._host.command_registry(), command, 0, None)
                    .recv_timeout(TEST_TIMEOUT)
                    .unwrap(),
                Ok(())
            );
        }
        let config = restricted
            .manager
            .root()
            .unwrap()
            .actor()
            .unwrap()
            .effective_config()
            .unwrap();
        assert!(matches!(config.mode, AgentMode::Build));
        assert_eq!(config.model.spec(), common::default_model().spec());
        assert_eq!(config.thinking, ThinkingConfig::Effort(Effort::Low));
        shutdown_manager(&owner.manager).await;
        shutdown_manager(&restricted.manager).await;
    });
}

#[test]
fn focus_reads_and_keybind_targets_ignore_later_focus_changes() {
    smol::block_on(async {
        const PLUGIN: &str = "pr5_focus_pinning";
        const KEY: &str = "<C-y>";
        let focused = Fixture::start("pr5_focus_first", "");
        let pinned = Fixture::start("pr5_focus_second", "");
        for fixture in [&focused, &pinned] {
            assert_eq!(
                bounded(
                    fixture.completed.recv_async(),
                    "integration channel receive"
                )
                .await
                .unwrap(),
                Ok(())
            );
        }
        let (template, _events, _cancel) = common::ctx_with_canned_provider();
        let pinned_target = TrustedTarget {
            target: pinned.manager.root().unwrap(),
            template: template.clone(),
        };
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![
            pinned_target.clone(),
            TrustedTarget {
                target: focused.manager.root().unwrap(),
                template,
            },
        ]));
        let handle = focused._host.event_handle();
        handle.install_orchestration_services(services.clone());
        focused
            ._host
            .load_source(
                PLUGIN,
                &format!(
                    r#"
            local captured
            makima.api.register_command({{
                name = "/pr5_focus_capture", tui_only = false,
                handler = function() captured = assert(makima.ui.focused_agent()) end,
            }})
            makima.api.register_command({{
                name = "/pr5_focus_check", tui_only = false,
                handler = function(_, ctx)
                    assert(assert(makima.ui.focused_agent()):id() ~= captured:id())
                    assert(assert(makima.agent.get(ctx, captured)):id() == captured:id())
                end,
            }})
            makima.keymap.set("n", "{KEY}", function(_, ctx)
                assert(assert(ctx:agent()):set_model(ctx, {{ thinking = "low" }}))
            end)
        "#
                ),
            )
            .unwrap();
        for (selected, command) in [(0, "/pr5_focus_capture"), (1, "/pr5_focus_check")] {
            services.selected.store(selected, Ordering::SeqCst);
            assert_eq!(
                run_command(&focused._host.command_registry(), command, 0, None)
                    .recv_timeout(TEST_TIMEOUT)
                    .unwrap(),
                Ok(())
            );
        }
        let keymap = focused._host.keymap_reader().load().entries[0].id;
        assert!(handle.run_keybind_callback(keymap, Some(pinned_target)));
        let thinking = |fixture: &Fixture| {
            fixture
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .thinking
        };
        poll_until(TEST_TIMEOUT, || {
            (thinking(&pinned) == ThinkingConfig::Effort(Effort::Low)).then_some(())
        })
        .await
        .expect("pinned keybind target did not update");
        assert_eq!(thinking(&focused), ThinkingConfig::Off);
        shutdown_manager(&focused.manager).await;
        shutdown_manager(&pinned.manager).await;
    });
}

#[test_case::test_case(None, false; "immutable_admission")]
#[test_case::test_case(Some(true), false; "plugin_revoked_before_claim")]
#[test_case::test_case(Some(true), true; "plugin_revoked_after_claim")]
#[test_case::test_case(Some(false), false; "invocation_cancelled_before_claim")]
#[test_case::test_case(Some(false), true; "invocation_cancelled_after_claim")]
fn tool_ctx_reads_the_admitted_model_after_the_agent_commits_a_change(
    revoke_plugin: Option<bool>,
    after_claim: bool,
) {
    smol::block_on(async {
        const TOOL: &str = "pr5_admitted_model";
        let disk = tempfile::tempdir().unwrap();
        let (entered, entries) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let committed = Arc::new(Mutex::new(None));
        let coordinator = Arc::new(Mutex::new(None));
        let path = disk.path().join("config.json");
        let baseline = json!({
            "model": common::default_model().spec(),
            "thinking": "off", "fast": false, "mode": "build",
        });
        std::fs::write(&path, serde_json::to_vec(&baseline).unwrap()).unwrap();
        let reserve = gated_config_mutations(
            Arc::new(GatedConfigCheckpoint {
                path: path.clone(),
                entered,
                released,
                after_claim,
            }),
            Arc::clone(&committed),
            Arc::clone(&coordinator),
        );
        let (cancel, cancelled) = CancelToken::new();
        let fixture = Fixture::start_with_options(
            TOOL,
            FixtureOptions {
                config_mutations: Some(reserve),
                invocation_cancel: Some(cancelled),
                ..Default::default()
            },
            &format!(
                r#"
            local agent = assert(ctx:agent())
            local admitted = assert(ctx:model())
            assert(admitted.thinking == "off", tostring(admitted.thinking))
            local sentinel = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local changed, err = agent:set_model(ctx, {{ spec = "{FAST_MODEL}", thinking = "high", fast = true }})
            assert(changed, err)
            if {keep_authority} then
                assert(assert(agent:config(ctx)).model.thinking == "high")
                assert(assert(ctx:model()).thinking == "off")
                assert(sentinel:close(ctx))
            end
        "#,
                keep_authority = revoke_plugin.is_none(),
            ),
        );
        bounded(entries.recv_async(), "admitted model checkpoint claim gate")
            .await
            .unwrap();
        assert!(fixture.root_ticket.peek_result().is_none());
        let root = fixture.manager.root().unwrap();
        let actor = root.actor().unwrap();
        let previous = root.effective_config().unwrap().unwrap();
        let installed = committed.lock().unwrap().clone().unwrap();
        let handle = coordinator.lock().unwrap().clone().unwrap();
        let previous_options = handle.read().options();
        for (id, expected) in [
            ("model", common::default_model().spec().as_str()),
            ("thinking", "off"),
            ("fast", "disabled"),
        ] {
            let option = previous_options
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == id)
                .unwrap();
            assert_eq!(option.current_value.as_ref(), expected);
        }
        assert_eq!(previous.model.spec(), common::default_model().spec());
        assert_eq!(previous.thinking, ThinkingConfig::Off);
        assert!(!previous.fast);
        assert_eq!(previous.mode, AgentMode::Build);
        assert!(Arc::ptr_eq(&previous, &installed));
        assert_eq!(
            serde_json::from_slice::<Value>(&std::fs::read(&path).unwrap()).unwrap(),
            baseline,
        );
        let barrier = actor.reserve_prepared_operation(None).unwrap();
        let unloading = if let Some(revoke_plugin) = revoke_plugin {
            if revoke_plugin {
                let child = fixture
                    .manager
                    .snapshot()
                    .into_iter()
                    .find(|node| node.parent_id.is_some())
                    .unwrap();
                let (finished, result) = flume::bounded(1);
                let host = fixture._host;
                std::thread::spawn(move || {
                    let unloaded = host.unload(TOOL);
                    finished.send((host, unloaded)).unwrap();
                });
                poll_until(TEST_TIMEOUT, || {
                    (!fixture.manager.is_live(child.agent_id)).then_some(())
                })
                .await
                .expect("plugin revocation did not detach child authority");
                Some((result, child.agent_id))
            } else {
                cancel.cancel();
                let result = bounded(
                    fixture.completed.recv_async(),
                    "cancelled Lua invocation before storage release",
                )
                .await
                .unwrap();
                assert!(
                    result.is_err(),
                    "cancelled invocation unexpectedly succeeded"
                );
                None
            }
        } else {
            None
        };
        release.send(()).unwrap();
        bounded(barrier.wait_predecessor(), "durable mutation finalization")
            .await
            .unwrap();
        drop(barrier);
        let current = root.effective_config().unwrap().unwrap();
        let installed = committed.lock().unwrap().clone().unwrap();
        let options = handle.read().options();
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        if revoke_plugin.is_some() && !after_claim {
            assert!(Arc::ptr_eq(&previous, &current));
            assert!(Arc::ptr_eq(&previous, &installed));
            assert_eq!(options, previous_options);
            assert_eq!(saved, baseline);
        } else {
            assert_eq!(current.model.spec(), FAST_MODEL);
            assert_eq!(current.thinking, ThinkingConfig::Effort(Effort::High));
            assert!(current.fast);
            assert_eq!(current.mode, AgentMode::Build);
            assert!(Arc::ptr_eq(&current, &installed));
            for (id, expected) in [
                ("model", FAST_MODEL),
                ("thinking", "high"),
                ("fast", "enabled"),
            ] {
                let option = options
                    .options
                    .iter()
                    .find(|option| option.definition.id.as_ref() == id)
                    .unwrap();
                assert_eq!(option.current_value.as_ref(), expected);
            }
            assert_eq!(
                saved,
                json!({
                    "model": current.model.spec(), "thinking": current.thinking.to_string(),
                    "fast": current.fast, "mode": current.mode.id().key(),
                })
            );
        }
        assert!(!path.with_extension("pending").exists());
        if revoke_plugin != Some(false) {
            let result = bounded(fixture.completed.recv_async(), "admitted model reads")
                .await
                .unwrap();
            if revoke_plugin.is_none() || after_claim {
                assert_eq!(result, Ok(()));
            } else {
                assert!(
                    result.is_err(),
                    "invalidated invocation unexpectedly succeeded"
                );
            }
        }
        if let Some((unloading, child)) = unloading {
            let (_host, result) = bounded(unloading.recv_async(), "plugin unload completion")
                .await
                .unwrap();
            result.unwrap();
            wait_for_retained_children(
                &fixture.manager,
                &[child],
                GraphLifecycle::Dormant,
                StoredAgentLifecycle::Open,
                "plugin revocation retains detached child",
            )
            .await;
        }
        bounded(fixture.root_ticket.wait(), "root turn settlement").await;
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn turn_waits_and_focus_reads_refuse_without_a_valid_subject() {
    smol::block_on(async {
        const PLUGIN: &str = "pr5_no_focus";
        let fixture = Fixture::start(
            "pr5_self_wait",
            &format!(
                r#"
            local own = assert(assert(ctx:agent()):latest_turn(ctx))
            local waited, wait_err = own:wait(ctx)
            assert(waited == nil and wait_err == {SELF_TURN_WAIT:?}, wait_err)
            local focused, focus_err = makima.ui.focused_agent()
            assert(focused == nil and focus_err == {DELEGATED_FOCUS:?}, focus_err)
        "#
            ),
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "self wait refusal")
                .await
                .unwrap(),
            Ok(())
        );
        fixture
            ._host
            .event_handle()
            .install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(
                Vec::new(),
            )));
        fixture
            ._host
            .load_source(
                PLUGIN,
                &format!(
                    r#"
            makima.api.register_command({{
                name = "/pr5_no_focus", tui_only = false,
                handler = function()
                    local focused, focus_err = makima.ui.focused_agent()
                    assert(focused == nil and focus_err == {NO_FOCUSED_AGENT:?}, focus_err)
                end,
            }})
        "#
                ),
            )
            .unwrap();
        assert_eq!(
            run_command(&fixture._host.command_registry(), "/pr5_no_focus", 0, None)
                .recv_timeout(TEST_TIMEOUT)
                .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn trusted_ctx_keeps_authority_after_its_pinned_target_closes() {
    smol::block_on(async {
        const PLUGIN: &str = "pr5_closed_pin";
        const KEY: &str = "<C-k>";
        let fixture = Fixture::start("pr5_closed_pin_root", "");
        assert_eq!(
            bounded(
                fixture.completed.recv_async(),
                "integration channel receive"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let (template, _events, _cancel) = common::ctx_with_canned_provider();
        let root = fixture.manager.root().unwrap();
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![TrustedTarget {
            target: root.clone(),
            template,
        }]));
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(services.clone());
        fixture
            ._host
            .load_source(
                PLUGIN,
                &format!(
                    r#"
            local outcome = "keymap did not run"
            makima.api.register_command({{
                name = "/pr5_closed_pin_spawn", tui_only = false,
                handler = function(_, ctx)
                    assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
                end,
            }})
            makima.api.register_command({{
                name = "/pr5_closed_pin_check", tui_only = false,
                handler = function() assert(outcome == "ok", outcome) end,
            }})
            makima.keymap.set("n", "{KEY}", function(_, ctx)
                local ok, err = pcall(function()
                    local pinned = assert(ctx:agent())
                    assert(pinned:close(ctx))
                    local current, current_err = ctx:agent()
                    assert(current == nil and current_err ~= nil, "closed target stayed current")
                    local spawned, spawn_err = makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }})
                    assert(spawned == nil and spawn_err ~= nil, "spawned under a closed target")
                    local root = assert(makima.agent.root(ctx))
                    local listed = false
                    for _, reference in ipairs(assert(makima.agent.list(ctx))) do
                        listed = listed or reference:id() == root:id()
                    end
                    assert(listed, "root missing from list")
                end)
                outcome = ok and "ok" or tostring(err)
            end)
        "#
                ),
            )
            .unwrap();
        let run = |command: &str| {
            run_command(&fixture._host.command_registry(), command, 0, None)
                .recv_timeout(TEST_TIMEOUT)
                .unwrap()
        };
        assert_eq!(run("/pr5_closed_pin_spawn"), Ok(()));
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .expect("spawned child");
        let child = fixture.manager.lookup(child.agent_id).unwrap();
        let pinned = TrustedTarget {
            template: services.template(&child).unwrap(),
            target: child,
        };
        let keymap = fixture._host.keymap_reader().load().entries[0].id;
        assert!(handle.run_keybind_callback(keymap, Some(pinned)));
        fixture._host.wait_for_worker_barrier_for_test();
        assert_eq!(run("/pr5_closed_pin_check"), Ok(()));
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn bundled_thinking_command_updates_only_its_target_agent() {
    smol::block_on(async {
        const PLUGIN: &str = "thinking";
        let target = Fixture::start("pr5_thinking_target", "");
        let other = Fixture::start("pr5_thinking_other", "");
        for fixture in [&target, &other] {
            assert_eq!(
                bounded(
                    fixture.completed.recv_async(),
                    "integration channel receive"
                )
                .await
                .unwrap(),
                Ok(())
            );
        }
        let (template, _events, _cancel) = common::ctx_with_canned_provider();
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: target.manager.root().unwrap(),
                template: template.clone(),
            },
            TrustedTarget {
                target: other.manager.root().unwrap(),
                template,
            },
        ]));
        let handle = target._host.event_handle();
        handle.install_orchestration_services(services);
        target
            ._host
            .load_source(PLUGIN, include_str!("../../plugins/thinking/init.lua"))
            .unwrap();
        let flashes = target._host.ui_action_rx();
        let state_dir = StateDir::from_path(target._state_dir.path().to_path_buf());
        // The fixture publishes no session, so no follower records the commit.
        DefaultsStore::shared(&state_dir)
            .record(None, Some(ThinkingConfig::Effort(Effort::Low).into()));
        assert_eq!(
            run_command(&target._host.command_registry(), "/thinking low", 0, None)
                .recv_timeout(TEST_TIMEOUT)
                .unwrap(),
            Ok(())
        );
        let prefs = read_prefs(&StateDir::from_path(target._state_dir.path().to_path_buf()));
        assert_eq!(
            prefs.default_thinking.map(ThinkingConfig::from),
            Some(ThinkingConfig::Effort(Effort::Low))
        );
        for expected in [
            "Thinking: low (saving default…)",
            "Thinking: low (default for new sessions)",
        ] {
            assert!(matches!(
                flashes.recv_timeout(TEST_TIMEOUT).unwrap(),
                UiAction::Flash(message) if message == expected
            ));
        }
        let thinking = |fixture: &Fixture| {
            fixture
                .manager
                .root()
                .unwrap()
                .actor()
                .unwrap()
                .effective_config()
                .unwrap()
                .thinking
        };
        assert_eq!(thinking(&target), ThinkingConfig::Effort(Effort::Low));
        assert_eq!(thinking(&other), ThinkingConfig::Off);
        shutdown_manager(&target.manager).await;
        shutdown_manager(&other.manager).await;
    });
}

#[test]
fn trusted_ticket_reads_survive_close_from_fresh_command_context() {
    smol::block_on(async {
        let fixture = Fixture::start("pr5_retained_root", "");
        assert_eq!(
            bounded(
                fixture.completed.recv_async(),
                "integration channel receive"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let rx = fixture.requests.clone();
        let (template, _events, _cancel) = common::ctx_with_canned_provider();
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: fixture.manager.root().unwrap(),
                template,
            },
        ])));
        fixture._host.load_source("pr5_retained_ticket", r#"
            local child, first, second
            makima.api.register_command({
                name = "/pr5_retained_begin", tui_only = false,
                handler = function(_, ctx)
                    child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    first = assert(child:send(ctx, "terminal history", { when = "idle" }))
                    assert(assert(first:wait(ctx)).text == "terminal reply")
                    second = assert(child:send(ctx, "active history", { when = "idle" }))
                end,
            })
            makima.api.register_command({
                name = "/pr5_retained_inspect", tui_only = false,
                handler = function(_, ctx)
                    local transcript = assert(child:transcript(ctx, { last_messages = 100, max_bytes = 65536 }))
                    assert(#transcript.messages == 2)
                    assert(transcript.through_turn == first:id())
                    local checkpoint = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    assert(assert(assert(checkpoint:send(ctx, "transcript inspected", { when = "idle" })):wait(ctx)).text == "inspected")
                    assert(checkpoint:close(ctx))
                    assert(assert(second:wait(ctx)).text == "active reply")
                    assert(child:close(ctx))
                end,
            })
            makima.api.register_command({
                name = "/pr5_retained_verify", tui_only = false,
                handler = function(_, ctx)
                    for _ = 1, 3 do
                        assert(assert(first:result(ctx)).text == "terminal reply")
                        assert(assert(first:wait(ctx)).text == "terminal reply")
                        assert(assert(second:result(ctx)).text == "active reply")
                        assert(assert(second:wait(ctx)).text == "active reply")
                    end
                end,
            })
        "#).unwrap();
        let begin = run_command(
            &fixture._host.command_registry(),
            "/pr5_retained_begin",
            0,
            None,
        );
        let terminal = request_with_command_diagnostics(&rx, &begin, "terminal request").await;
        terminal
            .reply
            .send(common::canned_reply("terminal reply"))
            .unwrap();
        let active = request_with_command_diagnostics(&rx, &begin, "active request").await;
        assert_eq!(begin.recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));
        let inspect = run_command(
            &fixture._host.command_registry(),
            "/pr5_retained_inspect",
            0,
            None,
        );
        let checkpoint =
            request_with_command_diagnostics(&rx, &inspect, "checkpoint request").await;
        assert!(checkpoint.mentions("transcript inspected"));
        checkpoint
            .reply
            .send(common::canned_reply("inspected"))
            .unwrap();
        active
            .reply
            .send(common::canned_reply("active reply"))
            .unwrap();
        assert_eq!(inspect.recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/pr5_retained_verify",
                0,
                None
            )
            .recv_timeout(TEST_TIMEOUT)
            .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn closed_child_callback_posts_stay_in_the_child_chat() {
    const POST: &str = "closed child callback post";
    const ACK: &str = "closed child callback posted";
    smol::block_on(async {
        let fixture = Fixture::start("post_callback_root", "");
        assert_eq!(
            bounded(fixture.completed.recv_async(), "root setup")
                .await
                .unwrap(),
            Ok(())
        );
        bounded(fixture.root_ticket.wait(), "root settlement").await;
        let (template, events, _cancel) = common::ctx_with_canned_provider();
        fixture
            ._host
            .event_handle()
            .install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
                TrustedTarget {
                    target: fixture.manager.root().unwrap(),
                    template,
                },
            ])));
        fixture._host.load_source("post_callback", &format!(r#"
            makima.api.register_command({{
                name = "/post_closed_child", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, tools = {{}}, show = false }}))
                    assert(child:on_close(ctx, function(event, callback_ctx)
                        local ok, err = makima.ui.post(callback_ctx, "{POST}")
                        makima.ui.flash(ok and "{ACK}" or err)
                    end))
                    assert(child:close(ctx))
                end,
            }})
        "#)).unwrap();
        let flashes = fixture._host.ui_action_rx();
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/post_closed_child",
                0,
                None
            )
            .recv_timeout(TEST_TIMEOUT)
            .unwrap(),
            Ok(())
        );
        let ack = bounded(
            async {
                loop {
                    if let UiAction::Flash(message) = flashes.recv_async().await.unwrap() {
                        break message;
                    }
                }
            },
            "closed callback acknowledgement",
        )
        .await;
        assert_eq!(ack, ACK);
        let posts: Vec<_> = events
            .drain()
            .filter(|envelope| matches!(envelope.event, makima_agent::AgentEvent::Post(_)))
            .collect();
        assert_eq!(posts.len(), 1);
        let owner = posts[0]
            .subagent
            .as_ref()
            .expect("child-owned callback post");
        let record = fixture.manager.journal().agent(owner.agent_id).unwrap();
        assert_eq!(record.parent, Some(fixture.manager.root().unwrap().id()));
        assert_eq!(record.transcript_key, owner.parent_tool_use_id);
        assert_eq!(record.lifecycle, StoredAgentLifecycle::Closed);
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn trusted_turn_callbacks_overlap_and_revocation_cancels_deferred_children() {
    smol::block_on(async {
        let fixture = Fixture::start("pr5_event_root", "");
        assert_eq!(
            bounded(
                fixture.completed.recv_async(),
                "integration channel receive"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let requests = fixture.requests.clone();
        let (template, _events, _cancel) = common::ctx_with_canned_provider();
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: fixture.manager.root().unwrap(),
                template,
            },
        ])));
        fixture._host.load_source("pr5_event_callbacks", r#"
            local callback_errors, callback_states = {}, {}
            local function guard(kind, handler)
                return function(event, ctx)
                    callback_states[kind] = "entered"
                    local ok, err = pcall(handler, event, ctx)
                    callback_states[kind] = ok and "completed" or "failed"
                    if not ok then callback_errors[#callback_errors + 1] = kind .. ": " .. tostring(err) end
                end
            end
            makima.api.register_command({ name = "/pr5_event_diagnostics", tui_only = false,
                handler = function() error("callback states: " .. makima.json.encode(callback_states) .. "; errors: " .. table.concat(callback_errors, "\n")) end,
            })
            local observed
            local start_subscription
            local end_subscription
            local close_subscription
            local close_probe
            local function hold(ctx, message)
                local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                assert(child:defer_close(ctx))
                assert(assert(child:send(ctx, message, { when = "idle" })):wait(ctx))
            end
            makima.api.register_command({
                name = "/pr5_event_begin", description = "subscribe and run an observed turn", tui_only = false,
                handler = function(_, ctx)
                    observed = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    close_probe = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    start_subscription = assert(observed:on_turn_start(ctx, guard("start", function(event, callback_ctx)
                        assert(event.data.agent_id == observed:id())
                        assert(event.data.origin.kind == "plugin" and event.data.origin.plugin == "pr5_event_callbacks")
                        assert(event.data.origin.plugin_generation ~= nil)
                        hold(callback_ctx, "start callback blocked")
                    end)))
                    end_subscription = assert(observed:on_turn_end(ctx, guard("end", function(event, callback_ctx)
                        assert(event.data.status == "completed" and event.data.text == "observed reply")
                        assert(event.data.origin.kind == "plugin" and event.data.origin.plugin == "pr5_event_callbacks")
                        hold(callback_ctx, "end callback blocked")
                    end)))
                    close_subscription = assert(observed:on_close(ctx, guard("close", function(event, callback_ctx)
                        assert(event.data.lifecycle == "closed")
                        assert(close_probe:defer_close(callback_ctx))
                        assert(assert(close_probe:send(callback_ctx, "close callback delivered", { when = "idle" })):wait(callback_ctx))
                    end)))
                    local turn = assert(observed:send(ctx, "observed turn", { when = "idle" }))
                    assert(assert(turn:wait(ctx)).text == "observed reply")
                end,
            })
            makima.api.register_command({
                name = "/pr5_event_revoke", description = "cancel an active subscription and close the actor", tui_only = false,
                handler = function(_, ctx)
                    assert(start_subscription:close())
                    assert(start_subscription:close())
                    assert(observed:close(ctx))
                end,
            })
        "#).unwrap();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr5_event_begin",
            0,
            None,
        );
        let receive = || {
            futures_lite::future::race(async { requests.recv_async().await.unwrap() }, async {
                smol::Timer::after(TEST_TIMEOUT).await;
                let diagnostics = run_command(
                    &fixture._host.command_registry(),
                    "/pr5_event_diagnostics",
                    0,
                    None,
                )
                .recv_timeout(SHUTDOWN_TIMEOUT);
                panic!(
                    "event callback request never arrived; callbacks: {diagnostics:?}; command: {:?}",
                    command.try_recv()
                )
            })
        };
        let a: CapturedRequest = receive().await;
        let b = receive().await;
        let (observed, start) = if a.mentions("observed turn") {
            (a, b)
        } else {
            (b, a)
        };
        assert!(start.mentions("start callback blocked"));
        observed
            .reply
            .send(common::canned_reply("observed reply"))
            .unwrap();
        let end = receive().await;
        assert!(end.mentions("end callback blocked"));
        assert!(
            !start.reply.is_disconnected(),
            "end callback did not overlap suspended start callback"
        );
        assert_eq!(command.recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/pr5_event_revoke",
                0,
                None
            )
            .recv_timeout(TEST_TIMEOUT)
            .unwrap(),
            Ok(())
        );
        let close = receive().await;
        assert!(close.mentions("close callback delivered"));
        wait_for_gate_drop(&start, "subscription close child cancellation").await;
        let (unloaded_tx, unloaded) = flume::bounded(1);
        let manager = fixture.manager.clone();
        std::thread::spawn(move || {
            let result = fixture._host.unload("pr5_event_callbacks");
            let _ = unloaded_tx.send(result);
        });
        unloaded
            .recv_timeout(TEST_TIMEOUT)
            .expect("plugin unload deadlocked while callback provider futures were gated")
            .unwrap();
        wait_for_gate_drop(&end, "plugin unload end callback cancellation").await;
        wait_for_gate_drop(&close, "plugin unload close callback cancellation").await;
        shutdown_manager(&manager).await;
    });
}

#[test]
fn delegated_tools_cannot_reach_trusted_entry_points() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr5_tool_events",
            FixtureOptions {
                plugin_source: r#"
                    local effects = 0
                    function pr5_timer_escape()
                        effects = effects + 1
                        assert(makima.api.run_command(nil, "/pr5_timer_effect"))
                    end
                    makima.api.register_command({ name = "/pr5_timer_effect", tui_only = false,
                        handler = function() effects = effects + 1 end,
                    })
                    makima.api.create_autocmd("User", { pattern = "pr5_escape", callback = function(_, callback_ctx)
                        local ran, err = makima.api.run_command(callback_ctx, "/pr5_timer_effect")
                        pr5_autocmd_escape = { ran = ran, err = err }
                    end })
                    makima.api.register_command({ name = "/pr5_timer_check", tui_only = false,
                        handler = function()
                            assert(effects == 0, "scheduled callback or command escaped")
                            assert(pr5_autocmd_escape.ran == nil and pr5_autocmd_escape.err == pr5_command_error,
                                tostring(pr5_autocmd_escape.err))
                            local id, err = makima.timer.set(3600, function() end)
                            assert(id == 0 and err == nil, "denied timer mutated the store")
                            makima.timer.del(id)
                        end,
                    })
                "#
                .into(),
                ..Default::default()
            },
            &format!(
                "local subscription_error = {TRUSTED_SUBSCRIPTION_REQUIRED:?}\n\
                 local command_error = {TRUSTED_RUN_COMMAND_REQUIRED:?}\n\
                 local timer_error = {TRUSTED_TIMER_REQUIRED:?}\n\
                 local registration_error = {DELEGATED_REGISTRATION:?}\n\
                 local host_mutation_error = {DELEGATED_HOST_MUTATION:?}\n{}",
                r#"
            local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
            local function callback(_, callback_ctx)
                assert(assert(child:send(callback_ctx, "forbidden callback", { when = "idle" })):wait(callback_ctx))
            end
            for _, kind in ipairs({ "on_turn_start", "on_turn_end", "on_idle", "on_config_change", "on_close" }) do
                local subscription, err = child[kind](child, ctx, callback)
                assert(subscription == nil and err == subscription_error, kind .. ": " .. tostring(err))
            end
            local ran, err = makima.api.run_command(ctx, "/pr5_timer_effect")
            assert(ran == nil and err == command_error)
            local function deny_timers()
                local id, timer_err = makima.timer.set(0.001, pr5_timer_escape)
                assert(id == nil and timer_err == timer_error, tostring(timer_err))
                local handle, defer_err = makima.defer_fn(pr5_timer_escape, 0)
                assert(handle == nil and defer_err == timer_error, tostring(defer_err))
            end
            deny_timers()
            local registrations = {
                register_command = function()
                    return makima.api.register_command({ name = "/pr5_escape", tui_only = false, handler = pr5_timer_escape })
                end,
                keymap_set = function() return makima.keymap.set("n", "<C-y>", pr5_timer_escape) end,
                keymap_del = function() return makima.keymap.del("n", "<C-y>") end,
                usage_on_change = function() return makima.usage.on_change(pr5_timer_escape) end,
                set_notify_handler = function() return makima.set_notify_handler(pr5_timer_escape) end,
                set_slot = function() return makima.api.set_slot("pr5.escape", pr5_timer_escape) end,
                create_autocmd = function() return makima.api.create_autocmd("User", { callback = pr5_timer_escape }) end,
                register_expander = function() return makima.api.register_expander("pr5", pr5_timer_escape) end,
            }
            for name, register in pairs(registrations) do
                local registered, register_err = register()
                assert(registered == nil and register_err == registration_error, name .. ": " .. tostring(register_err))
            end
            local assigned, assignment_err = pcall(function() makima.notify = pr5_timer_escape end)
            assert(not assigned and tostring(assignment_err):find(registration_error, 1, true), tostring(assignment_err))
            pr5_command_error = command_error
            makima.api.exec_autocmds("User", { pattern = "pr5_escape" })
            for name, mutate in pairs({
                mode_reset = function() return makima.api.mode.reset() end,
                session_set_default_thinking = function() return makima.session.set_default_thinking("max") end,
            }) do
                local changed, mutate_err = mutate()
                assert(changed == nil and mutate_err == host_mutation_error, name .. ": " .. tostring(mutate_err))
            end
            local async_err = makima.async.await(1, function(done)
                makima.async.run(deny_timers, function(err) done(err or false) end)
            end)
            assert(async_err == false, tostring(async_err))
            assert(child:set_model(ctx, { thinking = "low" }))
            assert(child:close(ctx))
        "#
            ),
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "delegated timer denial")
                .await
                .unwrap(),
            Ok(())
        );
        bounded(fixture.root_ticket.wait(), "delegated turn settlement").await;
        fixture._host.drain_tasks_for_test();
        let check = run_command(
            &fixture._host.command_registry(),
            "/pr5_timer_check",
            0,
            None,
        );
        assert_eq!(
            bounded(check.recv_async(), "timer effects and registration check")
                .await
                .unwrap(),
            Ok(())
        );
        assert!(
            fixture.requests.is_empty(),
            "timer callback caused agent work"
        );
        assert!(fixture._host.keymap_reader().load().entries.is_empty());
        let handle = fixture._host.event_handle();
        assert_ne!(
            handle.command_generation_for_test("pr5_tool_events", "/pr5_timer_effect"),
            0
        );
        assert_eq!(
            handle.command_generation_for_test("pr5_tool_events", "/pr5_escape"),
            0
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test_case::test_case(false ; "inherited_snapshot")]
#[test_case::test_case(true ; "explicit_registry_definitions")]
fn trusted_spawn_restores_host_bindings_without_expanding_capabilities(explicit: bool) {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr5_audience_ceiling",
            FixtureOptions {
                audience_ceiling: true,
                ..Default::default()
            },
            "",
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "root completion")
                .await
                .unwrap(),
            Ok(())
        );
        bounded(fixture.root_ticket.wait(), "root settlement").await;
        let (mut template, _events, _cancel) = common::ctx_with_canned_provider();
        template.registry = Arc::clone(&fixture.registry);
        template.turn_bindings = Arc::new(makima_agent::tools::TurnToolBindings::default());
        let definitions = json!([
            { "name": "pr5_audience_ceiling", "description": "exact parent snapshot", "input_schema": { "type": "object", "properties": {} } },
            { "name": "pr5_audience_ceiling_sub", "description": "subagent only", "input_schema": { "type": "object", "properties": {} } },
        ]);
        let tools = makima_agent::tools::RequestTools::assembled(
            definitions.clone(),
            &template.config,
            &template.model,
        );
        template.tool_filter = Arc::clone(tools.filter());
        template.request_tools = Some(tools);
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: fixture.manager.root().unwrap(),
                template,
            },
        ])));
        let selection = if explicit {
            r#"tools = {
                { name = "pr5_audience_ceiling", description = "exact parent snapshot", input_schema = { type = "object", properties = {} } },
                { name = "pr5_audience_ceiling_sub", description = "subagent only", input_schema = { type = "object", properties = {} } },
                { name = "pr5_audience_ceiling_unpublished", description = "not advertised", input_schema = { type = "object", properties = {} } },
            },"#
        } else {
            ""
        };
        fixture._host.load_source("pr5_trusted_bindings", &format!(r#"
            makima.api.register_command({{
                name = "/pr5_trusted_bindings", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{
                        inherit_provider = true, silent = true, audience = "main", {selection}
                    }}))
                    assert(assert(assert(child:send(ctx, "trusted bindings", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
                    assert(child:close(ctx))
                end,
            }})
        "#)).unwrap();
        fixture._host.wait_for_worker_barrier_for_test();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr5_trusted_bindings",
            0,
            None,
        );
        let first = fixture.request().await;
        assert_eq!(first.tools, json!([definitions[0].clone()]));
        first
            .reply
            .send(common::canned_tool_use("pr5_audience_ceiling", json!({})))
            .unwrap();
        let second = fixture.request().await;
        assert!(second.mentions("ok"));
        second
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        assert_eq!(
            bounded(command.recv_async(), "trusted command completion")
                .await
                .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test_case::test_case(false ; "inherited_snapshot")]
#[test_case::test_case(true ; "explicit_registry_definitions")]
fn child_audience_cannot_expand_parent_capabilities(explicit: bool) {
    smol::block_on(async {
        let tools = if explicit {
            r#"tools = {
                { name = "pr5_audience_ceiling_sub", description = "subagent-only registry tool", input_schema = { type = "object", properties = {} } },
                { name = "pr5_audience_ceiling_unpublished", description = "unadvertised registry tool", input_schema = { type = "object", properties = {} } },
            },"#
        } else {
            ""
        };
        let fixture = Fixture::start_with_options(
            "pr5_audience_ceiling",
            FixtureOptions {
                audience_ceiling: true,
                ..Default::default()
            },
            &format!(
                r#"
                local callable = assert(makima.agent.callable_tools(ctx))
                for _, tool in ipairs(callable) do
                    assert(tool.name ~= "pr5_audience_ceiling_sub")
                    assert(tool.name ~= "pr5_audience_ceiling_unpublished")
                end
                local child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, audience = "general_sub", {tools}
                    local_tools = {{ fresh = {{
                        description = "new local tool remains available",
                        input_schema = {{ type = "object", properties = {{}} }},
                        handler = function() return "fresh local tool ran" end,
                    }} }},
                }}))
                assert(assert(assert(child:send(ctx, "audience ceiling", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
                assert(child:close(ctx))
            "#
            ),
        );
        let first = fixture.request().await;
        let names = common::tool_names(&first.tools);
        assert!(names.iter().any(|name| name == "fresh"));
        assert!(!names.iter().any(|name| name == "pr5_audience_ceiling_sub"));
        assert!(
            !names
                .iter()
                .any(|name| name == "pr5_audience_ceiling_unpublished")
        );
        first
            .reply
            .send(common::canned_tool_use("fresh", json!({})))
            .unwrap();
        let second = fixture.request().await;
        assert!(second.mentions("fresh local tool ran"));
        second
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

/// A child spawned from a nested `call_tool` (full mode) is model-facing:
/// its turns dispatch through `Agent::tool_context_at`, which is compact
/// whatever context spawned it. The probe tool spawns on its first call and
/// reports its mode when the child's model calls it.
#[test]
fn subagent_spawned_from_full_mode_runs_tools_compact() {
    const CHILD_MODE_PREFIX: &str = "child output mode: ";
    smol::block_on(async {
        let tool = "output_mode_parent";
        let fixture = Fixture::start_with_options(
            tool,
            FixtureOptions {
                authority_probes: true,
                ..Default::default()
            },
            &format!(
                r#"
                local spawned = false
                pr5_child_authority_handler = function(_, probe_ctx)
                    if spawned then
                        return "{CHILD_MODE_PREFIX}" .. probe_ctx:output_mode()
                    end
                    spawned = true
                    assert(probe_ctx:output_mode() == "full", probe_ctx:output_mode())
                    local child = assert(makima.agent.spawn(probe_ctx, {{ inherit_provider = true, silent = true }}))
                    local result = assert(assert(child:send(probe_ctx, "report mode", {{ when = "idle" }})):wait(probe_ctx))
                    assert(result.text == "{SECOND_REPLY}", result.text)
                    assert(child:close(probe_ctx))
                    return "spawned"
                end
                assert(makima.agent.call_tool(ctx, "{tool}_probe", {{}}))
            "#
            ),
        );
        let first = fixture.request().await;
        first
            .reply
            .send(common::canned_tool_use(&format!("{tool}_probe"), json!({})))
            .unwrap();
        let second = fixture.request().await;
        let messages = serde_json::to_string(&second.messages).unwrap();
        assert!(
            messages.contains(&format!(
                "{CHILD_MODE_PREFIX}{}",
                ToolOutputMode::Compact.as_str()
            )),
            "{messages}"
        );
        second
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn inherited_tools_do_not_leak_parent_structured_output_into_children() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr5_schema_inheritance",
            FixtureOptions {
                schema_inheritance: true,
                ..Default::default()
            },
            r#"
            local schema = { type = "object", properties = { answer = { type = "integer" } }, required = { "answer" } }
            pr5_schema_children_handler = function(_, parent_ctx)
                local plain, spawn_err = makima.agent.spawn(parent_ctx, { inherit_provider = true, silent = true })
                assert(plain, "plain child spawn failed: " .. tostring(spawn_err))
                local plain_ticket, send_err = plain:send(parent_ctx, "plain inherited child", { when = "idle" })
                assert(plain_ticket, "plain child send failed: " .. tostring(send_err))
                local plain_result, wait_err = plain_ticket:wait(parent_ctx)
                assert(plain_result, "plain child wait failed: " .. tostring(wait_err))
                assert(plain_result.status == "completed" and #plain_result.output == 0 and plain_result.captured == nil)
                assert(plain:close(parent_ctx))
                local own, own_err = makima.agent.spawn(parent_ctx, { inherit_provider = true, silent = true, output_schema = schema })
                assert(own, "own-schema child spawn failed: " .. tostring(own_err))
                local own_result = assert(assert(own:send(parent_ctx, "own schema inherited child", { when = "idle" })):wait(parent_ctx))
                assert(own_result.status == "completed" and #own_result.output == 1 and own_result.output[1].answer == 7)
                assert(own_result.captured.answer == 7)
                assert(own:close(parent_ctx))
                return "children isolated"
            end
            local parent = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, output_schema = schema,
                tools = {{ name = "pr5_spawn_schema_children", description = "spawn schema children", input_schema = { type = "object", properties = {} } }},
                local_tools = { inherited_ordinary = {
                    description = "ordinary local handler inherited by children",
                    input_schema = { type = "object", properties = {} },
                    handler = function() return "ordinary inherited handler ran" end,
                } },
            }))
            local ticket = assert(parent:send(ctx, "schema parent", { when = "idle" }))
            local result = assert(ticket:wait(ctx))
            assert(result.status == "completed" and #result.output == 1 and result.output[1].answer == 42)
            assert(result.captured.answer == 42)
            assert(parent:close(ctx))
        "#,
        );
        let parent = fixture.request().await;
        parent
            .reply
            .send(common::canned_tool_use(
                "pr5_spawn_schema_children",
                json!({}),
            ))
            .unwrap();
        let plain = fixture.request().await;
        let plain_history = serde_json::to_string(&plain.messages).unwrap();
        assert!(
            plain.messages.iter().any(|message| {
                matches!(message.role, Role::User)
                    && message.content.iter().any(|block| {
                        matches!(block, ContentBlock::Text { text, .. } if text == "plain inherited child")
                    })
            }),
            "expected plain child request, received parent/tool retry instead; history: {plain_history}; tools: {:?}",
            plain.tools
        );
        let plain_tools = common::tool_names(&plain.tools);
        assert!(
            !plain_tools.iter().any(|name| name == "structured_output"),
            "parent-owned reporting tool leaked into plain child; history: {plain_history}; tools: {:?}",
            plain.tools
        );
        assert!(
            plain_tools
                .iter()
                .any(|name| name == "pr5_spawn_schema_children"),
            "ordinary inherited tool was lost: {:?}",
            plain.tools
        );
        plain
            .reply
            .send(common::canned_tool_use(
                "structured_output",
                json!({ "answer": 999 }),
            ))
            .unwrap();
        let denied = fixture.request().await;
        let history = serde_json::to_string(&denied.messages).unwrap();
        assert!(
            history.contains("structured_output")
                && (history.contains("unknown tool") || history.contains("not available")),
            "child unexpectedly executed parent reporter: {history}"
        );
        assert!(plain_tools.iter().any(|name| name == "inherited_ordinary"));
        denied
            .reply
            .send(common::canned_tool_use("inherited_ordinary", json!({})))
            .unwrap();
        let ordinary = fixture.request().await;
        assert!(ordinary.mentions("ordinary inherited handler ran"));
        ordinary
            .reply
            .send(common::canned_reply("plain done"))
            .unwrap();
        let own = fixture.request().await;
        let own_history = serde_json::to_string(&own.messages).unwrap();
        assert!(
            own_history.contains("own schema inherited child"),
            "expected own-schema child request, received retry; history: {own_history}; tools: {:?}",
            own.tools
        );
        assert_eq!(
            common::tool_names(&own.tools)
                .iter()
                .filter(|name| name.as_str() == "structured_output")
                .count(),
            1,
            "child's own schema reporter collided with inherited reporter: {:?}",
            own.tools
        );
        own.reply
            .send(common::canned_tool_use(
                "structured_output",
                json!({ "answer": 7 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply("own child done"))
            .unwrap();
        let parent_resume = fixture.request().await;
        assert!(
            parent_resume.mentions("children isolated"),
            "parent tool history: {:?}",
            parent_resume.messages
        );
        parent_resume
            .reply
            .send(common::canned_reply("parent without report"))
            .unwrap();
        let nudged = fixture.request().await;
        assert!(
            nudged.mentions("You did not call the structured_output tool"),
            "child report incorrectly satisfied parent completion: {:?}",
            nudged.messages
        );
        nudged
            .reply
            .send(common::canned_tool_use(
                "structured_output",
                json!({ "answer": 42 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply("parent done"))
            .unwrap();
        fixture.finish().await;
    });
}

/// A fork copies its source's published `structured_output` but not its
/// sink: the fork's report is refused, and the source's running turn keeps
/// only its own report.
#[test]
fn fork_cannot_report_into_its_source_turn() {
    const TOOL: &str = "pr_fork_report";
    const PROBED: &str = "fork reported";
    const SOURCE_CALL: &str = "source_call";
    const FORK_CALL: &str = "fork_call";
    const SOURCE_REPORT: &str = "source_report";
    const FORK_ANSWER: i64 = 1;
    const SOURCE_ANSWER: i64 = 42;
    smol::block_on(async {
        let fixture = Fixture::start(
            TOOL,
            &format!(
                r#"
            if fork_probe then return fork_probe(ctx) end
            fork_probe = function(tool_ctx)
                local fork = assert(assert(tool_ctx:agent()):fork(tool_ctx, {{ temporary = true }}))
                local result = assert(assert(fork:send(tool_ctx, "report", {{ when = "idle" }})):wait(tool_ctx))
                assert(result.text == "{SECOND_REPLY}", result.text)
                assert(fork:close(tool_ctx))
                return "{PROBED}"
            end
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true,
                output_schema = {{ type = "object", properties = {{ answer = {{ type = "integer" }} }}, required = {{ "answer" }} }},
            }}))
            local result = assert(assert(child:send(ctx, "source turn", {{ when = "idle" }})):wait(ctx))
            assert(result.status == "completed" and #result.output == 1, #result.output)
            assert(result.output[1].answer == {SOURCE_ANSWER}, result.output[1].answer)
            assert(child:close(ctx))
        "#
            ),
        );
        let report = |id: &str, answer: i64| {
            let mut response = tool_call(id, "structured_output");
            response.message.content[0] =
                ContentBlock::tool_use(id, "structured_output", json!({ "answer": answer }));
            response
        };
        fixture
            .request()
            .await
            .reply
            .send(tool_call(SOURCE_CALL, TOOL))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(report(FORK_CALL, FORK_ANSWER))
            .unwrap();
        let refused = fixture.request().await;
        assert!(
            refused.mentions(&format!("{UNKNOWN_TOOL}: structured_output")),
            "{:?}",
            refused.messages
        );
        refused
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        let resumed = fixture.request().await;
        assert!(resumed.mentions(PROBED));
        resumed
            .reply
            .send(report(SOURCE_REPORT, SOURCE_ANSWER))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn public_output_schema_retries_invalid_reports_and_resets_each_turn() {
    smol::block_on(async {
        let fixture = Fixture::start(
            "pr5_schema_retry",
            r#"
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true,
                output_schema = { type = "object", properties = { answer = { type = "integer" } }, required = { "answer" } },
                local_tools = { ordinary = {
                    description = "ordinary tool alongside schema reporting",
                    input_schema = { type = "object", properties = {} },
                    handler = function() return "ordinary completed" end,
                } },
            }))
            local first = assert(child:send(ctx, "first schema turn", { when = "idle" }))
            local result = assert(first:wait(ctx))
            assert(result.status == "completed" and #result.output == 1 and result.output[1].answer == 42)
            assert(result.captured.answer == result.output[#result.output].answer)
            local second = assert(child:send(ctx, "second schema turn", { when = "idle" }))
            local next_result = assert(second:wait(ctx))
            assert(next_result.status == "completed" and #next_result.output == 1 and next_result.output[1].answer == 7)
            assert(next_result.captured.answer == next_result.output[#next_result.output].answer)
            assert(assert(first:result(ctx)).output[1].answer == 42)
            assert(child:close(ctx))
            assert(assert(first:result(ctx)).output[1].answer == 42)
        "#,
        );
        let first = fixture.request().await;
        assert!(common::tool_names(&first.tools).contains(&"structured_output".to_owned()));
        assert!(common::tool_names(&first.tools).contains(&"ordinary".to_owned()));
        first
            .reply
            .send(common::canned_tool_use("ordinary", json!({})))
            .unwrap();
        let ordinary = fixture.request().await;
        assert!(ordinary.mentions("ordinary completed"));
        ordinary
            .reply
            .send(common::canned_tool_use(
                "structured_output",
                json!({ "answer": "invalid" }),
            ))
            .unwrap();
        let invalid = fixture.request().await;
        assert!(
            invalid.mentions("Fix the errors"),
            "invalid report history: {:?}",
            invalid.messages
        );
        invalid
            .reply
            .send(common::canned_tool_use(
                "structured_output",
                json!({ "answer": 42 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply("first complete"))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply("missing report on second turn"))
            .unwrap();
        let nudged = fixture.request().await;
        assert!(nudged.mentions("You did not call the structured_output tool"));
        nudged
            .reply
            .send(common::canned_tool_use(
                "structured_output",
                json!({ "answer": 7 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply("second complete"))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn managed_sibling_tool_call_cannot_use_another_calls_ctx() {
    const TOOL: &str = "pr5_managed_sibling";
    const FOREIGN_CONTEXT: &str = "context belongs to another invocation";
    smol::block_on(async {
        let (sibling, sibling_result) = flume::bounded(1);
        let fixture = Fixture::start_with_options(
            TOOL,
            FixtureOptions {
                plugin_source: "local gate, held, shared = makima.async.semaphore(1)".into(),
                sibling: Some(sibling),
                ..Default::default()
            },
            &format!(
                r#"
                if shared == nil then
                    shared = ctx
                    held = gate:acquire()
                    gate:acquire():release()
                else
                    local listed, err = makima.agent.list(shared)
                    assert(listed == nil and err == "{FOREIGN_CONTEXT}", err)
                    assert(makima.agent.list(ctx))
                    held:release()
                end
            "#
            ),
        );
        assert_eq!(
            bounded(sibling_result.recv_async(), "sibling invocation")
                .await
                .unwrap(),
            Ok(())
        );
        fixture.finish().await;
    });
}

#[test]
fn retained_tool_context_cannot_authorize_another_invocation() {
    const TOOL: &str = "pr5_origin_check";
    const PROMPT: &str = "fresh managed context";
    const REPLY: &str = "fresh reply";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            TOOL,
            FixtureOptions {
                plugin_source: "local retained".into(),
                ..Default::default()
            },
            &format!(
                r#"
                if retained == nil then
                    retained = ctx
                else
                    local before = #assert(makima.agent.list(ctx))
                    local stale, stale_err = makima.agent.spawn(retained, {{ inherit_provider = true, tools = {{}} }})
                    assert(stale == nil and stale_err == {INVOCATION_EXPIRED:?}, stale_err)
                    assert(#assert(makima.agent.list(ctx)) == before)
                    local fresh = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
                    local ticket = assert(fresh:send(ctx, "{PROMPT}", {{ when = "idle" }}))
                    assert(assert(ticket:wait(ctx)).text == "{REPLY}")
                    assert(fresh:close(ctx))
                end
            "#
            ),
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "context capture")
                .await
                .unwrap(),
            Ok(())
        );
        assert!(matches!(
            bounded(fixture.root_ticket.wait(), "context capture settlement").await,
            TurnOutcome::Completed { .. }
        ));
        assert!(fixture.requests.is_empty());
        assert_eq!(fixture.manager.snapshot().len(), 1);
        let ticket = fixture
            .manager
            .root()
            .unwrap()
            .actor()
            .unwrap()
            .submit(
                AgentInput {
                    message: PROMPT.into(),
                    images: Vec::new(),
                    preamble: Vec::new(),
                    prompt: None,
                },
                None,
                TOOL.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let request = fixture.request().await;
        assert!(request.mentions(PROMPT));
        request.reply.send(common::canned_reply(REPLY)).unwrap();
        assert!(matches!(
            bounded(ticket.wait(), "fresh context settlement").await,
            TurnOutcome::Completed { .. }
        ));
        fixture.finish().await;
    });
}

#[test_case::test_case("error('reject candidate')"; "execution_failure")]
#[test_case::test_case(r#"
    makima.api.register_tool({
        name = "pr5_reload_root", description = "conflicting candidate",
        schema = { type = "object", properties = {} }, handler = function() end,
    })
"#; "publication_failure")]
fn rejected_reload_preserves_agents_and_subscriptions(candidate: &str) {
    smol::block_on(async {
        const OWNER: &str = "pr5_reload_resources";
        const BEGIN: &str = "/pr5_reload_begin";
        const EXERCISE: &str = "/pr5_reload_exercise";
        const REPLY: &str = "resources survived";
        const AGENTS_PER_BEGIN: usize = 2;
        let fixture = Fixture::start("pr5_reload_root", "");
        assert_eq!(
            bounded(fixture.completed.recv_async(), "reload root completion")
                .await
                .unwrap(),
            Ok(())
        );
        fixture._host.load_source(OWNER, r#"
            local child, observer, subscription, ticket, observer_ticket
            makima.api.register_command({
                name = "/pr5_reload_begin", tui_only = false,
                handler = function(_, ctx)
                    child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    observer = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    subscription = assert(child:on_turn_start(ctx, function(_, callback_ctx)
                        observer_ticket = assert(observer:send(callback_ctx, "subscription after rejected reload", { when = "idle" }))
                        assert(observer_ticket:wait(callback_ctx))
                    end))
                    ticket = assert(child:send(ctx, "work across rejected reload", { when = "idle" }))
                end,
            })
            makima.api.register_command({
                name = "/pr5_reload_exercise", tui_only = false,
                handler = function(_, ctx)
                    assert(assert(ticket:wait(ctx)).text == "resources survived")
                    assert(observer_ticket:wait(ctx))
                    local next_ticket = assert(child:send(ctx, "child after rejected reload", { when = "idle" }))
                    assert(assert(next_ticket:wait(ctx)).text == "resources survived")
                end,
            })
        "#).unwrap();
        let run = |command: &str| run_command(&fixture._host.command_registry(), command, 0, None);
        assert_eq!(run(BEGIN).recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));
        let first = bounded(fixture.requests.recv_async(), "persistent reload request")
            .await
            .unwrap();
        let second = bounded(fixture.requests.recv_async(), "parked callback request")
            .await
            .unwrap();
        let (active, callback_work) = if first.mentions("work across rejected reload") {
            (first, second)
        } else {
            (second, first)
        };
        let rejected = fixture
            ._host
            .queue_load_source_for_test(OWNER, candidate)
            .unwrap();
        assert!(rejected.recv_timeout(TEST_TIMEOUT).unwrap().is_err());
        assert!(
            !callback_work.reply.is_disconnected(),
            "rejected reload cancelled callback work"
        );
        callback_work
            .reply
            .send(common::canned_reply(REPLY))
            .unwrap();
        assert!(
            !active.reply.is_disconnected(),
            "rejected reload cancelled old work"
        );
        active.reply.send(common::canned_reply(REPLY)).unwrap();
        let command = run(EXERCISE);
        let first = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "first preserved resource request",
        )
        .await;
        let second = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "second preserved resource request",
        )
        .await;
        let messages =
            [&first, &second].map(|request| serde_json::to_string(&request.messages).unwrap());
        assert!(
            messages
                .iter()
                .any(|text| text.contains("child after rejected reload"))
        );
        assert!(
            messages
                .iter()
                .any(|text| text.contains("subscription after rejected reload"))
        );
        first.reply.send(common::canned_reply(REPLY)).unwrap();
        second.reply.send(common::canned_reply(REPLY)).unwrap();
        assert_eq!(command.recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));

        assert_eq!(run(BEGIN).recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));
        let replacement_work =
            bounded(fixture.requests.recv_async(), "work before accepted reload")
                .await
                .unwrap();
        let replacement_callback = bounded(
            fixture.requests.recv_async(),
            "parked callback before accepted reload",
        )
        .await
        .unwrap();
        let children: Vec<_> = fixture
            .manager
            .snapshot()
            .into_iter()
            .filter(|node| node.parent_id.is_some())
            .map(|node| node.agent_id)
            .collect();
        assert_eq!(children.len(), AGENTS_PER_BEGIN * 2);
        fixture
            ._host
            .queue_load_source_for_test(OWNER, "")
            .unwrap()
            .recv_timeout(TEST_TIMEOUT)
            .unwrap()
            .unwrap();
        wait_for_gate_drop(&replacement_work, "accepted reload cancellation").await;
        wait_for_gate_drop(
            &replacement_callback,
            "accepted reload callback cancellation",
        )
        .await;
        wait_for_retained_children(
            &fixture.manager,
            &children,
            GraphLifecycle::Dormant,
            StoredAgentLifecycle::Open,
            "accepted reload retains detached owned agents",
        )
        .await;
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn reload_settles_running_child_once_before_wake() {
    const OWNER: &str = "reload_running_child";
    const START: &str = "/reload_running_child_start";
    const WAKE: &str = "/reload_running_child_wake";
    const NEXT_PROMPT: &str = "fresh turn after reload";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "reload_running_child_root",
            FixtureOptions {
                real_orchestration: true,
                ..Default::default()
            },
            "",
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "root completion")
                .await
                .unwrap(),
            Ok(())
        );
        fixture._host.load_source(OWNER, r#"
            makima.api.register_command({
                name = "/reload_running_child_start", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    assert(child:send(ctx, "running before reload", { when = "idle" }))
                end,
            })
        "#).unwrap();
        let run = |command: &str| {
            run_command(
                &fixture._host.command_registry(),
                command,
                0,
                Some(fixture.root_target.clone()),
            )
        };
        assert_eq!(run(START).recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));
        let active_request = fixture.request().await;
        let child_id = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap()
            .agent_id;
        let child = fixture.manager.lookup(child_id).unwrap();
        let ticket = fixture
            .manager
            .latest_retained_turn_ticket(&child)
            .unwrap()
            .unwrap();
        let turn = ticket.turn_id();
        assert!(ticket.peek().is_none());
        fixture._host.queue_load_source_for_test(OWNER, &format!(r#"
            makima.api.register_command({{
                name = "{WAKE}", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.get(ctx, "{child_id}"))
                    assert(child:send(ctx, "{NEXT_PROMPT}", {{ when = "idle", after_turn = "{turn}" }}))
                end,
            }})
        "#)).unwrap().recv_timeout(TEST_TIMEOUT).unwrap().unwrap();
        wait_for_gate_drop(&active_request, "reload cancellation").await;
        let result = bounded(ticket.wait_result(), "retained child ticket").await;
        assert!(matches!(
            result.outcome,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::Shutdown,
                ..
            }
        ));
        wait_for_retained_children(
            &fixture.manager,
            &[child_id],
            GraphLifecycle::Dormant,
            StoredAgentLifecycle::Open,
            "reload detach",
        )
        .await;
        assert_eq!(
            child.turn_ticket(turn).unwrap().peek_result(),
            Some(result.clone())
        );

        let command = run(WAKE);
        let fresh = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "fresh request after wake",
        )
        .await;
        assert_eq!(
            fresh.messages.last().and_then(Message::first_text_content),
            Some(NEXT_PROMPT)
        );
        fresh.reply.send(common::canned_reply(FIRST_REPLY)).unwrap();
        assert_eq!(command.recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));
        let next = child.actor().unwrap().latest_ticket().unwrap();
        assert_ne!(next.turn_id(), turn);
        assert!(matches!(
            bounded(next.wait(), "fresh turn settlement").await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(child.turn_ticket(turn).unwrap().peek_result(), Some(result));
        assert!(fixture.requests.is_empty());
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn repeated_deferred_subtrees_close_and_release_provider_gates() {
    const CYCLES: usize = 4;
    const AGENTS_PER_CYCLE: usize = 2;
    smol::block_on(async {
        let fixture = Fixture::start("pr5_resource_root", "");
        assert_eq!(
            bounded(fixture.completed.recv_async(), "resource root completion")
                .await
                .unwrap(),
            Ok(())
        );
        let rx = fixture.requests.clone();
        let (template, _events, _cancel) = common::ctx_with_canned_provider();
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: fixture.manager.root().unwrap(),
                template,
            },
        ])));
        fixture._host.load_source("pr5_resource_cycles", r#"
            makima.api.register_command({
                name = "/pr5_resource_cycle", tui_only = false,
                handler = function(_, ctx)
                    local parent = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    assert(parent:defer_close(ctx))
                    local subscription = assert(parent:on_turn_start(ctx, function(_, callback_ctx)
                        local child = assert(makima.agent.spawn(callback_ctx, { inherit_provider = true, silent = true, tools = {} }))
                        assert(child:defer_close(callback_ctx))
                        assert(assert(child:send(callback_ctx, "cycle descendant", { when = "idle" })):wait(callback_ctx))
                    end))
                    assert(assert(parent:send(ctx, "cycle parent", { when = "idle" })):wait(ctx))
                    assert(subscription:close())
                end,
            })
        "#).unwrap();
        for cycle in 1..=CYCLES {
            let command = run_command(
                &fixture._host.command_registry(),
                "/pr5_resource_cycle",
                0,
                None,
            );
            let a = request_with_command_diagnostics(&rx, &command, "cycle first provider request")
                .await;
            let b = request_with_command_diagnostics(
                &rx,
                &command,
                "cycle descendant provider request",
            )
            .await;
            let (parent, descendant) = if a.mentions("cycle parent") {
                (a, b)
            } else {
                (b, a)
            };
            let children: Vec<_> = fixture
                .manager
                .snapshot()
                .into_iter()
                .filter(|node| node.parent_id.is_some())
                .map(|node| node.agent_id)
                .collect();
            assert_eq!(children.len(), cycle * AGENTS_PER_CYCLE);
            parent
                .reply
                .send(common::canned_reply("cycle finished"))
                .unwrap();
            assert_eq!(command.recv_timeout(TEST_TIMEOUT).unwrap(), Ok(()));
            wait_for_gate_drop(&descendant, "deferred descendant provider cancellation").await;
            wait_for_retained_children(
                &fixture.manager,
                &children,
                GraphLifecycle::Closed,
                StoredAgentLifecycle::Closed,
                "deferred subtree closes and releases runners",
            )
            .await;
        }
        fixture._host.unload("pr5_resource_cycles").unwrap();
        shutdown_manager(&fixture.manager).await;
    });
}

#[test_case::test_case(true; "invalid_report")]
#[test_case::test_case(false; "missing_report")]
fn public_output_schema_exhaustion_falls_back_bounded(invalid: bool) {
    smol::block_on(async {
        let fixture = if invalid {
            Fixture::start(
                "pr5_schema_invalid_exhaustion",
                r#"
            local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {},
                output_schema = { type = "object", properties = { answer = { type = "integer" } }, required = { "answer" } },
            }))
            local ticket = assert(child:send(ctx, "never correct report", { when = "idle" }))
            local result = assert(ticket:wait(ctx))
            assert(result.status == "failed" and #result.output == 0 and result.captured == nil)
            assert(result.error.message:find("does not match output_schema", 1, true))
            assert(child:close(ctx))
            assert(assert(ticket:result(ctx)).status == "failed")
        "#,
            )
        } else {
            Fixture::start(
                "pr5_schema_missing",
                r#"
            local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true,
                output_schema = { type = "object", properties = {}, additionalProperties = false },
            }))
            local result, err = assert(child:send(ctx, "never report", { when = "idle" })):wait(ctx)
            assert(result ~= nil and err == nil)
            assert(result.status == "failed" and #result.output == 0)
            assert(result.error.message:find("without calling structured_output", 1, true))
            assert(child:close(ctx))
        "#,
            )
        };
        for _ in 0..3 {
            let reply = fixture.request().await;
            reply
                .reply
                .send(if invalid {
                    common::canned_tool_use("structured_output", json!({ "answer": "invalid" }))
                } else {
                    common::canned_reply("no structured report")
                })
                .unwrap();
            if invalid {
                let failed_report = fixture.request().await;
                assert!(
                    failed_report.mentions("Fix the errors"),
                    "invalid report tool history: {:?}",
                    failed_report.messages
                );
                failed_report
                    .reply
                    .send(common::canned_reply("invalid report is final"))
                    .unwrap();
            }
        }
        fixture.finish().await;
    });
}

#[test]
fn saturated_event_callbacks_can_dispatch_a_child_lua_tool() {
    smol::block_on(async {
        const CALLBACKS: usize = makima_lua::MAX_INFLIGHT_TOOLS;
        const TOOL: &str = "pr5_saturation_child_tool";
        let fixture = Fixture::start("pr5_saturation_root", "");
        assert_eq!(
            bounded(fixture.completed.recv_async(), "saturation root completion")
                .await
                .unwrap(),
            Ok(())
        );
        let requests = fixture.requests.clone();
        let (mut template, _events, _cancel) = common::ctx_with_canned_provider();
        let effective = fixture
            .manager
            .root()
            .unwrap()
            .effective_config()
            .unwrap()
            .unwrap();
        template.provider = Arc::clone(&effective.settings.provider);
        template.model = Arc::new(effective.settings.model.clone());
        template.mode = effective.mode.clone();
        template.mode_def = effective.mode_def.clone().map(Arc::new);
        let handle = fixture._host.event_handle();
        fixture._host.load_source("pr5_saturation", &format!(r#"
            local subscriptions = {{}}
            local observed, worker, checkpoint, worker_turn
            local entered = 0
            local errors = {{}}
            local tool_entered = 0
            makima.api.register_command({{
                name = "/pr5_saturation_diagnostic", tui_only = false,
                handler = function()
                    error("entered=" .. entered .. " tool_entered=" .. tool_entered .. " errors=" .. table.concat(errors, " | "))
                end,
            }})
            makima.api.register_tool({{
                name = "{TOOL}", description = "saturation child tool", audiences = {{ "main", "general_sub" }},
                schema = {{ type = "object", properties = {{}} }},
                handler = function() tool_entered = tool_entered + 1; return "child tool reached" end,
            }})
            makima.api.register_command({{
                name = "/pr5_saturation_begin", tui_only = false,
                handler = function(_, ctx)
                    observed = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
                    worker = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, audience = "general_sub",
                        tools = {{{{ name = "{TOOL}", description = "saturation child tool",
                            input_schema = {{ type = "object", properties = {{}} }} }}}} }}))
                    checkpoint = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
                    worker_turn = assert(worker:send(ctx, "worker callback", {{ when = "idle" }}))
                    for i = 1, {CALLBACKS} do
                        subscriptions[i] = assert(observed:on_turn_start(ctx, function(_, callback_ctx)
                            local ok, err = pcall(function()
                                entered = entered + 1
                                if entered == {CALLBACKS} then
                                    assert(assert(checkpoint:send(callback_ctx, "all callbacks entered", {{ when = "idle" }})):wait(callback_ctx))
                                end
                                assert(worker_turn:wait(callback_ctx))
                            end)
                            if not ok then errors[#errors + 1] = tostring(err) end
                        end))
                    end
                    assert(assert(observed:send(ctx, "observed callback trigger", {{ when = "idle" }})):wait(ctx))
                end,
            }})
            makima.api.register_command({{
                name = "/pr5_saturation_close", tui_only = false,
                handler = function(_, ctx)
                    for _, subscription in ipairs(subscriptions) do assert(subscription:close()) end
                    assert(observed:close(ctx))
                    assert(worker:close(ctx))
                    assert(checkpoint:close(ctx))
                end,
            }})
        "#)).unwrap();
        template.registry = Arc::clone(&fixture.registry);
        assert!(
            template.registry.get(TOOL).is_some(),
            "saturation tool must be in parent registry"
        );
        let request_tools = makima_agent::tools::RequestTools::assembled(
            json!([
                { "name": "pr5_saturation_root", "description": "saturation driver", "input_schema": { "type": "object", "properties": {} } },
                { "name": TOOL, "description": "saturation child tool", "input_schema": { "type": "object", "properties": {} } },
            ]),
            &template.config,
            &template.model,
        );
        template.mode_def = Some(Arc::new(template.modes.current(&template.mode)));
        template.tool_filter = Arc::clone(request_tools.filter());
        template.request_tools = Some(request_tools);
        template.turn_bindings = Arc::new(makima_agent::tools::TurnToolBindings::capture(
            &template.registry,
            &template.local_tools,
            template.mcp.as_ref(),
        ));
        let callable = makima_agent::agent::tool_dispatch::callable(&template);
        assert!(
            callable.iter().any(|tool| tool.name == TOOL),
            "parent saturation capability missing: callable={:?}, audience={:?}, filter={}, mode={:?}, binding={}, registered_audience={:?}",
            callable.iter().map(|tool| &tool.name).collect::<Vec<_>>(),
            template.audience,
            template.tool_filter.matches(TOOL),
            template.mode_def,
            template.turn_bindings.get(TOOL).is_some(),
            template
                .registry
                .get(TOOL)
                .map(|entry| entry.tool.audience())
        );
        let services = Arc::new(RegisteredOrchestrationTargets::new(vec![TrustedTarget {
            target: fixture.manager.root().unwrap(),
            template,
        }]));
        handle.install_orchestration_services(services.clone());
        fixture._host.wait_for_worker_barrier_for_test();
        let command = run_command(
            &fixture._host.command_registry(),
            "/pr5_saturation_begin",
            0,
            None,
        );
        let received = Mutex::new(Vec::<String>::new());
        let receive = || {
            futures_lite::future::race(
                async {
                    let request = requests.recv_async().await.unwrap();
                    received.lock().unwrap().push(format!(
                        "model={} tools={} messages={}",
                        request.model,
                        request.tools,
                        serde_json::to_string(&request.messages).unwrap()
                    ));
                    request
                },
                async {
                    smol::Timer::after(TEST_TIMEOUT).await;
                    let diagnostic = run_command(
                        &fixture._host.command_registry(),
                        "/pr5_saturation_diagnostic",
                        0,
                        None,
                    )
                    .recv_timeout(TEST_TIMEOUT);
                    panic!(
                        "saturated callback timeout: command={:?}, diagnostic={diagnostic:?}, received={:?}",
                        command.try_recv(),
                        received.lock().unwrap()
                    )
                },
            )
        };
        let mut observed = None;
        let mut worker = None;
        let mut checkpoint = None;
        for _ in 0..3 {
            let request = receive().await;
            let messages = serde_json::to_string(&request.messages).unwrap();
            if messages.contains("all callbacks entered") {
                checkpoint = Some(request);
            } else if messages.contains("observed callback trigger") {
                observed = Some(request);
            } else {
                assert!(
                    messages.contains("worker callback"),
                    "unclassified saturation request: {messages}"
                );
                assert!(
                    request
                        .tools
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|definition| definition["name"] == TOOL),
                    "worker missing saturation tool: {}",
                    request.tools
                );
                assert!(
                    worker.is_none(),
                    "duplicate worker initial request: {messages}"
                );
                worker = Some(request);
            }
        }
        // Reloading an unrelated plugin must not wait on these callbacks or block their child tool.
        let release = fixture._host.pause_worker_for_test();
        let reloaded = fixture
            ._host
            .queue_load_source_for_test("pr5_unrelated_reload", "")
            .unwrap();
        worker
            .unwrap()
            .reply
            .send(common::canned_tool_use(TOOL, json!({})))
            .unwrap();
        release.send(()).unwrap();
        reloaded
            .recv_timeout(TEST_TIMEOUT)
            .expect("unrelated plugin reload waited on callback child tool")
            .unwrap();
        let after_tool = receive().await;
        let history = serde_json::to_string(&after_tool.messages).unwrap();
        let capabilities = services.targets.lock().unwrap().iter().map(|target| {
            let ctx = &target.template;
            format!("id={} audience={:?} filter={} mode_tools={:?} binding={} registry_audience={:?} effective={:?}", target.target.id(), ctx.audience, ctx.tool_filter.matches(TOOL), ctx.mode_def.as_ref().map(|mode| &mode.tools), ctx.turn_bindings.get(TOOL).is_some(), ctx.registry.get(TOOL).map(|entry| entry.tool.audience()), target.target.effective_config().ok().flatten().map(|config| config.mode_def.clone()))
        }).collect::<Vec<_>>();
        assert!(
            history.contains("child tool reached"),
            "worker tool history: {history}; capabilities={capabilities:?}"
        );
        assert_eq!(command.try_recv(), Err(flume::TryRecvError::Empty));
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/pr5_saturation_close",
                0,
                None
            )
            .recv_timeout(TEST_TIMEOUT)
            .unwrap(),
            Ok(())
        );
        drop(after_tool);
        drop(checkpoint);
        drop(observed);
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn public_agent_ticket_cancel_stops_gated_request_and_keeps_actor_reusable() {
    smol::block_on(async {
        let fixture = Fixture::start(
            "pr5_ticket_cancel",
            &format!(
                r#"
            local invalid, schema_err = makima.agent.spawn(ctx, {{ inherit_provider = true, tools = {{}}, output_schema = {{ type = "string" }} }})
            assert(invalid == nil and schema_err == {OUTPUT_SCHEMA_NOT_OBJECT:?}, schema_err)
            local collision, collision_err = makima.agent.spawn(ctx, {{ inherit_provider = true,
                tools = {{{{ name = "structured_output", description = "conflict", input_schema = {{ type = "object" }} }}}},
                output_schema = {{ type = "object", properties = {{}} }},
            }})
            assert(collision == nil and collision_err == {STRUCTURED_OUTPUT_CONFLICT:?}, collision_err)
            local local_collision, local_err = makima.agent.spawn(ctx, {{ inherit_provider = true, tools = {{}},
                output_schema = {{ type = "object", properties = {{}} }},
                local_tools = {{ structured_output = {{ description = "conflict", input_schema = {{ type = "object" }}, handler = function() return "never" end }} }},
            }})
            assert(local_collision == nil and local_err == {STRUCTURED_OUTPUT_CONFLICT:?}, local_err)
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}}, output_schema = {{ type = "object", properties = {{ answer = {{ type = "integer" }} }}, required = {{ "answer" }} }} }}))
            local cancelled = assert(child:send(ctx, "cancel gated request", {{ when = "idle" }}))
            local checkpoint = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            assert(assert(assert(checkpoint:send(ctx, "ready to cancel", {{ when = "idle" }})):wait(ctx)).text == "ready to cancel")
            assert(cancelled:cancel(ctx))
            local result, err = cancelled:wait(ctx)
            assert(err == nil and result.status == "cancelled" and #result.output == 0)
            local retained, retained_err = cancelled:result(ctx)
            assert(retained_err == nil and retained.status == "cancelled")
            assert(retained.cancellation_reason == result.cancellation_reason)
            local next = assert(child:send(ctx, "after cancellation", {{ when = "idle" }}))
            assert(assert(next:wait(ctx)).text == "{SECOND_REPLY}")
            assert(child:close(ctx))
            assert(checkpoint:close(ctx))
        "#
            ),
        );
        let request_a = fixture.request().await;
        let request_b = fixture.request().await;
        let (cancelled, checkpoint) = if request_a.mentions("cancel gated request") {
            (request_a, request_b)
        } else {
            (request_b, request_a)
        };
        checkpoint
            .reply
            .send(common::canned_reply("ready to cancel"))
            .unwrap();
        let next = fixture.request().await;
        assert!(
            cancelled.reply.is_disconnected(),
            "cancelled provider future is still alive"
        );
        assert!(next.mentions("after cancellation"));
        next.reply
            .send(common::canned_tool_use(
                "structured_output",
                json!({ "answer": 7 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn inherited_local_capture_belongs_to_executing_grandchild() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr6_nested_capture",
            FixtureOptions {
                nested_capture: true,
                ..Default::default()
            },
            r#"
            local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true,
                tools = { { name = "pr6_spawn_grandchild", description = "spawn grandchild", input_schema = { type = "object" } } },
                local_tools = { inherited_capture = {
                    description = "capture answer", input_schema = { type = "object" },
                    capture_input = true,
                    handler = function() return "captured" end,
                } },
            }))
            local result = assert(assert(child:send(ctx, "spawn grandchild", { when = "idle" })):wait(ctx))
            assert(result.captured == nil and #result.output == 0, "grandchild capture leaked into parent")
            assert(child:close(ctx))
        "#,
        );
        fixture
            .request()
            .await
            .reply
            .send(common::canned_tool_use("pr6_spawn_grandchild", json!({})))
            .unwrap();
        let grandchild = fixture.request().await;
        assert!(common::tool_names(&grandchild.tools).contains(&"inherited_capture".to_owned()));
        grandchild
            .reply
            .send(common::canned_tool_use(
                "inherited_capture",
                json!({ "answer": 42 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply("grandchild complete"))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_tool_use(
                "inherited_capture",
                json!({ "answer": 7 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply("grandchild second turn complete"))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply("parent complete"))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn bundled_task_gates_new_work_on_admitted_mode_across_configuration_changes() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr5_plan_mode_send",
            FixtureOptions {
                bundled_tasks: true,
                ..Default::default()
            },
            r#"
            local text = assert(makima.agent.call_tool(ctx, "task_spawn", {
                description = "writer", prompt = "edit things", subagent_type = "general",
            }))
            local task = makima.json.decode(text)
            local parent = assert(ctx:agent())
            assert(parent:set_mode(ctx, "plan") == "plan")
            assert(ctx:mode() == "build" and assert(parent:config(ctx)).mode == "plan")
            local sent, err = makima.agent.call_tool(ctx, "task_send", {
                task_id = task.task_id, message = "keep editing",
            })
            assert(sent ~= nil and err == nil, tostring(err))
            assert(makima.agent.call_tool(ctx, "task_despawn", { task_id = task.task_id }))
        "#,
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "admitted mode send gate")
                .await
                .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn spawn_takes_the_shared_selection_and_rejects_other_options() {
    smol::block_on(async {
        let fixture = Fixture::start(
            "pr5_spawn_selection",
            &format!(
                r#"
            local parent = assert(ctx:agent())
            local selection = assert(parent:config(ctx)).model
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true, tools = {{}}, model = selection,
            }}))
            local copied = assert(child:config(ctx)).model
            assert(copied.spec == selection.spec and copied.thinking == selection.thinking and copied.fast == selection.fast)
            assert(child:close(ctx))
            for key, opts in pairs({{
                model_spec = {{ model_spec = selection.spec }},
                thinking = {{ thinking = "high" }},
                fast = {{ fast = true }},
            }}) do
                local spawned, err = makima.agent.spawn(ctx, opts)
                assert(spawned == nil and err == "{UNKNOWN_SPAWN_OPTION}: " .. key, tostring(err))
            end
            local spawned, err = makima.agent.spawn(ctx, {{ model = {{ spec = selection.spec, fast = "maybe" }} }})
            assert(spawned == nil and err == "{FAST_INVALID}", tostring(err))
        "#,
                FAST_INVALID = makima_providers::ModelSelectionError::InvalidFast,
            ),
        );
        assert_eq!(
            bounded(fixture.completed.recv_async(), "spawn selection")
                .await
                .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test_case::test_case(false, false; "agent_without_wait")]
#[test_case::test_case(false, true; "agent_with_wait")]
#[test_case::test_case(true, false; "bundled_task_without_wait")]
#[test_case::test_case(true, true; "bundled_task_with_wait")]
fn managed_capacity_one_delivers_child_once_unless_waited(bundled_tasks: bool, wait: bool) {
    smol::block_on(async {
        const TOOL: &str = "managed_capacity_one_delivery";
        let spawn = if bundled_tasks {
            r#"
            local text, err = makima.agent.call_tool(ctx, "task_spawn", {
                description = "automatic delivery", prompt = "report answer", subagent_type = "general",
                output_schema = schema,
            })
            assert(text ~= nil and err == nil, err)
            local task = makima.json.decode(text)
            "#
        } else {
            r#"
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, tools = {}, output_schema = schema,
            }))
            local ticket = assert(child:send(ctx, "report answer", { when = "idle" }))
            "#
        };
        let checkpoint = if !wait {
            ""
        } else if bundled_tasks {
            r#"
            local text, err = makima.agent.call_tool(ctx, "task_wait", {
                task_id = task.task_id, turn_id = task.turn_id,
            })
            assert(text ~= nil and err == nil, err)
            local result = makima.json.decode(text)
            assert(result.status == "done" and result.result.captured.answer == 42)
            local again = assert(makima.agent.call_tool(ctx, "task_wait", {
                task_id = task.task_id, turn_id = task.turn_id,
            }))
            assert(makima.json.decode(again).result.captured.answer == 42)
            "#
        } else {
            r#"
            local result = assert(ticket:wait(ctx))
            assert(result.captured.answer == 42 and result.output[1].answer == 42)
            assert(assert(ticket:wait(ctx)).captured.answer == 42)
            assert(assert(ticket:result(ctx)).captured.answer == 42)
            "#
        };
        let fixture = Fixture::start_with_options(
            TOOL,
            FixtureOptions {
                bundled_tasks,
                ..FixtureOptions::one_permit()
            },
            &format!(
                r#"
                local schema = {{ type = "object", properties = {{ answer = {{ type = "integer" }} }}, required = {{ "answer" }} }}
                {spawn}
                {checkpoint}
                "#
            ),
        );
        let root = fixture.manager.root().unwrap().actor().unwrap();
        let events = root.subscribe_events();
        let request = bounded(fixture.requests.recv_async(), "capacity-one child request")
            .await
            .unwrap();
        if bundled_tasks {
            assert!(request.system.contains(BUNDLED_TASK_INSTRUCTIONS));
        }
        if wait {
            assert!(fixture.root_ticket.peek().is_none());
            assert!(fixture.completed.is_empty());
        } else {
            bounded(fixture.root_ticket.wait(), "nonwaiting spawn settlement").await;
        }
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap();
        assert!(fixture.observations.is_empty());
        assert!(common::tool_names(&request.tools).contains(&"structured_output".to_owned()));
        request
            .reply
            .send(common::canned_tool_use(
                "structured_output",
                json!({ "answer": 42 }),
            ))
            .unwrap();
        let final_request = bounded(
            fixture.requests.recv_async(),
            "structured child continuation",
        )
        .await
        .unwrap();
        assert!(fixture.observations.is_empty());
        final_request
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        if wait {
            bounded(fixture.root_ticket.wait(), "waiting root settlement").await;
            let statuses = bounded(
                async {
                    let mut statuses = Vec::new();
                    while !statuses.contains(&DeliveryStatus::Discarded(
                        TurnCancellationReason::Withdrawn,
                    )) {
                        if let ActorEvent::Delivery(event) = events.recv_async().await.unwrap() {
                            statuses.push(event.status);
                        }
                    }
                    statuses
                },
                "waited delivery withdrawal",
            )
            .await;
            assert!(matches!(
                statuses[..],
                [
                    DeliveryStatus::Accepted,
                    DeliveryStatus::Discarded(TurnCancellationReason::Withdrawn)
                ]
            ));
            assert!(fixture.observations.is_empty());
            fixture.finish().await;
            return;
        }
        let (parent_turn_id, provenance, messages) = bounded(
            fixture.observations.recv_async(),
            "parent lifecycle observation execution",
        )
        .await
        .unwrap();
        assert!(fixture.root_ticket.peek().is_some());
        let lifecycle = bounded(async {
            let mut lifecycle = Vec::new();
            loop {
                let event = events.recv_async().await.unwrap();
                let idle = matches!(event, ActorEvent::Idle { .. });
                lifecycle.push(event);
                if idle && lifecycle.iter().any(|event| matches!(event,
                    ActorEvent::Delivery(event) if matches!(event.status, DeliveryStatus::Executed { .. })
                )) {
                    return lifecycle;
                }
            }
        }, "parent delivery settlement").await;
        let deliveries: Vec<_> = lifecycle
            .iter()
            .filter_map(|event| match event {
                ActorEvent::Delivery(event) => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(
            deliveries
                .iter()
                .map(|event| event.status.clone())
                .collect::<Vec<_>>(),
            vec![
                DeliveryStatus::Accepted,
                DeliveryStatus::Executed { parent_turn_id },
            ]
        );
        let envelope = &deliveries[0].delivery;
        assert_eq!(envelope.result.outcome.agent_id(), child.agent_id);
        assert!(matches!(
            envelope.result.outcome,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(envelope.result.text, FIRST_REPLY);
        assert_eq!(envelope.result.output, vec![json!({ "answer": 42 })]);
        assert_eq!(envelope.result.provenance.origin, TurnOrigin::Plugin);
        assert_eq!(
            envelope.result.provenance.source_agent,
            Some(root.agent_id())
        );
        assert_eq!(
            envelope.result.provenance.source_turn,
            Some(fixture.root_ticket.turn_id())
        );
        assert!(envelope.result.provenance.plugin.is_some());
        assert!(envelope.result.provenance.plugin_generation.is_some());
        assert_eq!(provenance.origin, TurnOrigin::Internal);
        assert_eq!(provenance.source_agent, None);
        assert_eq!(provenance.source_turn, None);
        assert_eq!(messages.len(), 1);
        assert!(messages[0].is_observation());
        assert_eq!(
            messages[0].observation_source,
            Some(ObservationSource::ChildResult {
                agent_id: child.agent_id.to_string(),
                turn_id: envelope.result.outcome.turn_id().to_string(),
            })
        );
        let starts: Vec<_> = lifecycle
            .iter()
            .filter_map(|event| match event {
                ActorEvent::Start { turn_id, .. } if *turn_id != fixture.root_ticket.turn_id() => {
                    Some(*turn_id)
                }
                _ => None,
            })
            .collect();
        assert_eq!(starts, vec![parent_turn_id]);
        assert_ne!(parent_turn_id, fixture.root_ticket.turn_id());
        let continuation = root.turn_ticket(parent_turn_id).unwrap();
        let continuation_result =
            bounded(continuation.wait_result(), "root continuation result").await;
        let original_result = fixture.root_ticket.wait_result().await;
        assert_eq!(continuation_result.outcome.turn_id(), parent_turn_id);
        assert_eq!(
            original_result.outcome.turn_id(),
            fixture.root_ticket.turn_id()
        );
        assert!(matches!(
            continuation_result.outcome,
            TurnOutcome::Completed { .. }
        ));
        assert!(matches!(
            original_result.outcome,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(
            fixture.root_ticket.wait_result().await.outcome,
            original_result.outcome
        );
        let continuation_ends: Vec<_> = lifecycle
            .iter()
            .filter_map(|event| match event {
                ActorEvent::End(result) if result.outcome.turn_id() == parent_turn_id => {
                    Some(result.outcome.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(continuation_ends, [continuation_result.outcome]);
        assert!(fixture.observations.is_empty());
        assert!(fixture.requests.is_empty());
        fixture.finish().await;
    });
}

#[test]
fn managed_task_spawn_survives_origin_invocation_completion() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr6_persistent_spawn",
            FixtureOptions {
                bundled_tasks: true,
                ..Default::default()
            },
            r#"
            local text, err = makima.agent.call_tool(ctx, "task_spawn", {
                description = "persistent child", prompt = "wait forever", subagent_type = "general",
            })
            assert(text ~= nil and err == nil, err)
        "#,
        );
        let gate = bounded(fixture.requests.recv_async(), "persistent child request")
            .await
            .unwrap();
        assert!(gate.system.contains(BUNDLED_TASK_INSTRUCTIONS));
        assert_eq!(
            bounded(fixture.completed.recv_async(), "spawn caller completion")
                .await
                .unwrap(),
            Ok(())
        );
        assert!(!gate.reply.is_disconnected());
        assert_eq!(fixture.manager.list().len(), 2);
        gate.reply
            .send(common::canned_reply("persistent complete"))
            .unwrap();
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn public_agent_ticket_surfaces_captured_local_tool_output() {
    smol::block_on(async {
        let fixture = Fixture::start(
            "pr5_captured_output",
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true, tools = {{}},
                local_tools = {{
                    {CAPTURE_TOOL} = {{
                        description = "commit a structured result",
                        input_schema = {{ type = "object", properties = {{ answer = {{ type = "integer" }} }}, required = {{ "answer" }} }},
                        capture_input = true,
                        handler = function(input)
                            assert(input.answer == 42)
                            return "committed"
                        end,
                    }},
                }},
            }}))
            local ticket = assert(child:send(ctx, "capture a structured answer", {{ when = "idle" }}))
            local result = assert(ticket:wait(ctx))
            assert(result.text == "{CAPTURE_REPLY}")
            assert(result.captured.answer == 42)
            assert(assert(ticket:result(ctx)).captured.answer == 42)
            assert(child:close(ctx))
        "#
            ),
        );
        let first = fixture.request().await;
        assert_eq!(common::tool_names(&first.tools), [CAPTURE_TOOL]);
        assert_eq!(
            first.tools[0]["input_schema"]["required"],
            json!(["answer"])
        );
        first
            .reply
            .send(common::canned_tool_use(
                CAPTURE_TOOL,
                json!({ "answer": 42 }),
            ))
            .unwrap();
        let second = fixture.request().await;
        assert!(
            second.mentions("committed"),
            "capture tool response history: {:?}",
            second.messages
        );
        second
            .reply
            .send(common::canned_reply(CAPTURE_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

async fn collect_deliveries(
    events: &flume::Receiver<ActorEvent>,
    statuses: &mut Vec<(String, DeliveryStatus)>,
    done: impl Fn(&[(String, DeliveryStatus)]) -> bool,
    operation: &str,
) {
    bounded(
        async {
            while !done(statuses) {
                if let ActorEvent::Delivery(event) = events.recv_async().await.unwrap() {
                    statuses.push((event.delivery.result.text.clone(), event.status));
                }
            }
        },
        operation,
    )
    .await
}

fn statuses_for(statuses: &[(String, DeliveryStatus)], text: &str) -> Vec<DeliveryStatus> {
    statuses
        .iter()
        .filter(|(delivered, _)| delivered == text)
        .map(|(_, status)| status.clone())
        .collect()
}

fn settled_deliveries(statuses: &[(String, DeliveryStatus)]) -> usize {
    statuses
        .iter()
        .filter(|(_, status)| !matches!(status, DeliveryStatus::Accepted))
        .count()
}

fn is_withdrawn(statuses: &[DeliveryStatus]) -> bool {
    matches!(
        statuses,
        [
            DeliveryStatus::Accepted,
            DeliveryStatus::Discarded(TurnCancellationReason::Withdrawn)
        ]
    )
}

#[test_case::test_case(false ; "result_read_keeps_delivery")]
#[test_case::test_case(true ; "settled_wait_withdraws_delivery")]
fn settled_turn_withdraws_delivery_only_when_waited(wait_settled: bool) {
    smol::block_on(async {
        const FIRST_PROMPT: &str = "settle first child";
        const SECOND_PROMPT: &str = "settle second child";
        let fixture = Fixture::start(
            "pr5_settled_delivery",
            &format!(
                r#"
            local spawn = {{ inherit_provider = true, tools = {{}} }}
            local first = assert(assert(makima.agent.spawn(ctx, spawn)):send(ctx, {FIRST_PROMPT:?}, {{ when = "idle" }}))
            local second = assert(assert(makima.agent.spawn(ctx, spawn)):send(ctx, {SECOND_PROMPT:?}, {{ when = "idle" }}))
            assert(assert(second:wait(ctx)).text == {SECOND_REPLY:?})
            assert(assert(first:result(ctx)).text == {FIRST_REPLY:?})
            if {wait_settled} then
                assert(assert(first:wait(ctx)).text == {FIRST_REPLY:?})
            end
        "#
            ),
        );
        let root = fixture.manager.root().unwrap().actor().unwrap();
        let events = root.subscribe_events();
        let request_a = fixture.request().await;
        let request_b = fixture.request().await;
        let (first, second) = if request_a.mentions(FIRST_PROMPT) {
            (request_a, request_b)
        } else {
            (request_b, request_a)
        };
        first.reply.send(common::canned_reply(FIRST_REPLY)).unwrap();
        let mut statuses = Vec::new();
        collect_deliveries(
            &events,
            &mut statuses,
            |statuses| !statuses_for(statuses, FIRST_REPLY).is_empty(),
            "first child delivery acceptance",
        )
        .await;
        assert_eq!(
            statuses_for(&statuses, FIRST_REPLY),
            vec![DeliveryStatus::Accepted]
        );
        assert_eq!(
            root.latest_ticket().unwrap().turn_id(),
            fixture.root_ticket.turn_id()
        );
        assert!(fixture.observations.is_empty());
        second
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        collect_deliveries(
            &events,
            &mut statuses,
            |statuses| settled_deliveries(statuses) == 2,
            "child delivery settlement",
        )
        .await;
        assert!(is_withdrawn(&statuses_for(&statuses, SECOND_REPLY)));
        let first_statuses = statuses_for(&statuses, FIRST_REPLY);
        if wait_settled {
            assert!(is_withdrawn(&first_statuses), "{first_statuses:?}");
            assert!(fixture.observations.is_empty());
        } else {
            let (parent_turn_id, _, _) = bounded(
                fixture.observations.recv_async(),
                "first delivery execution",
            )
            .await
            .unwrap();
            assert_eq!(
                first_statuses,
                vec![
                    DeliveryStatus::Accepted,
                    DeliveryStatus::Executed { parent_turn_id },
                ]
            );
        }
        fixture.finish().await;
    });
}

#[test]
fn trusted_command_wait_keeps_child_delivery() {
    smol::block_on(async {
        const PLUGIN: &str = "pr5_trusted_wait";
        const COMMAND: &str = "/pr5_trusted_wait";
        let fixture = Fixture::start("pr5_trusted_wait_root", "");
        assert_eq!(
            bounded(
                fixture.completed.recv_async(),
                "integration channel receive"
            )
            .await
            .unwrap(),
            Ok(())
        );
        bounded(fixture.root_ticket.wait(), "root turn settlement").await;
        let root = fixture.manager.root().unwrap();
        let events = root.actor().unwrap().subscribe_events();
        let (template, _events, _cancel) = common::ctx_with_canned_provider();
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: root,
                template,
            },
        ])));
        fixture
            ._host
            .load_source(
                PLUGIN,
                &format!(
                    r#"
            makima.api.register_command({{
                name = "{COMMAND}", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, tools = {{}} }}))
                    local ticket = assert(child:send(ctx, "trusted", {{ when = "idle" }}))
                    assert(assert(ticket:wait(ctx)).text == {FIRST_REPLY:?})
                end,
            }})
        "#
                ),
            )
            .unwrap();
        let command = run_command(&fixture._host.command_registry(), COMMAND, 0, None);
        bounded(fixture.requests.recv_async(), "trusted child request")
            .await
            .unwrap()
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        assert_eq!(
            bounded(command.recv_async(), "trusted command wait")
                .await
                .unwrap(),
            Ok(())
        );
        let (parent_turn_id, _, _) = bounded(
            fixture.observations.recv_async(),
            "trusted delivery execution",
        )
        .await
        .unwrap();
        let mut statuses = Vec::new();
        collect_deliveries(
            &events,
            &mut statuses,
            |statuses| settled_deliveries(statuses) == 1,
            "trusted delivery settlement",
        )
        .await;
        assert_eq!(
            statuses_for(&statuses, FIRST_REPLY),
            vec![
                DeliveryStatus::Accepted,
                DeliveryStatus::Executed { parent_turn_id },
            ]
        );
        shutdown_manager(&fixture.manager).await;
    });
}

struct AttachmentBackend(ToolContext);

fn attachment_agent<'a>(
    ctx: &ToolContext,
    agent_id: AgentId,
    history: ActorHistory<'a>,
) -> (AgentParams, AgentRunParams<'a>) {
    let params = AgentParams {
        agent_id,
        provider: ctx.provider.clone(),
        model: (*ctx.model).clone(),
        config: ctx.config.clone(),
        tool_output_lines: ctx.tool_output_lines,
        permissions: ctx.permissions.clone(),
        session_id: ctx.session_id.clone(),
        mailbox: None,
        timeouts: ctx.timeouts,
        file_tracker: ctx.file_tracker.clone(),
        prompt_slots: ctx.prompt_slots.clone(),
        root_context: ctx.root_context.clone(),
        modes: ctx.modes.clone(),
        subagent_cancels: ctx.subagent_cancels.clone(),
        registry: ctx.registry.clone(),
        audience: ctx.audience,
        question_mode: ctx.question_mode,
        interactive_reauth: ctx.interactive_reauth,
        model_policy: ctx.model_policy.clone(),
        providers: ctx.providers.clone(),
        file_write_locks: ctx.file_write_locks.clone(),
        offload: None,
        managed_turn: None,
    };
    let run = AgentRunParams {
        history,
        system: String::new(),
        event_tx: ctx.event_tx.clone(),
        tools: RequestTools::build_for_tui(
            &ctx.registry,
            &Default::default(),
            &ctx.model,
            &ctx.config,
            &[],
            false,
            false,
        ),
    };
    (params, run)
}

impl ActorBackend for AttachmentBackend {
    fn run_turn<'a>(
        &'a mut self,
        history: ActorHistory<'a>,
        turn: TurnContext,
        input: AgentInput,
        _: WorkKind,
    ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            let (params, run) = attachment_agent(&self.0, turn.agent_id, history);
            BackendResult::EnteredRun(
                Agent::for_actor_turn(params, run, &turn, Default::default())
                    .run(turn.turn_id.unwrap(), input)
                    .await,
            )
        })
    }

    fn run_control<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: &'a ControlWork,
    ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async { BackendResult::ControlDone })
    }

    fn run_compact<'a>(
        &'a mut self,
        mut history: ActorHistory<'a>,
        turn: TurnContext,
        _: Option<&'a str>,
    ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            let ctx = &self.0;
            let policy = turn.policy.as_deref();
            let call = CompactionCall {
                strategy: compaction::strategy_name(
                    policy.and_then(|policy| policy.compaction.as_deref()),
                    &ctx.config,
                ),
                instructions: None,
                context_size: 0,
                context_window: None,
                invocation: CompactionInvocation::new(
                    turn.agent_id,
                    history.snapshot().clone(),
                    turn.request_inputs.clone(),
                    turn.managed_turn.clone(),
                    turn.cancel.clone(),
                ),
            };
            BackendResult::compacted(
                compaction::run_compaction(
                    history.reborrow(),
                    ctx.registry.compaction_strategy(),
                    call,
                    CompactionMode::Standalone,
                    &ctx.config,
                    &ctx.provider,
                    None,
                )
                .await
                .outcome,
            )
        })
    }

    fn request_assembler(&self) -> Option<makima_agent::agent::request_inputs::RequestAssembler> {
        let ctx = self.0.clone();
        Some(Arc::new(move |assembly| {
            let ctx = ctx.clone();
            Box::pin(async move {
                let mut history = makima_agent::History::new(Vec::new());
                let (params, run) =
                    attachment_agent(&ctx, assembly.agent_id, ActorHistory::new(&mut history));
                Agent::for_assembly(params, run, &assembly, Default::default())
                    .assemble_next_request()
                    .await
            })
        }))
    }

    fn admission_preparation(&self) -> Option<makima_agent::actor::AdmissionPreparation> {
        Some(
            TurnSetup {
                registry: self.0.registry.clone(),
                modes: self.0.modes.clone(),
                local_tools: self.0.local_tools.clone(),
                slots: PromptSlotSource::default(),
                mcp: None,
                instructions: false,
            }
            .preparation(),
        )
    }
}

const ATTACHED_TOOL: &str = "attachment_probe";
const NESTING_TOOL: &str = "attachment_nest";
const ATTACHMENT_DENIED: &str = "tool not available for this agent";
const ATTACHMENT_LUA: &str = r#"
    makima.api.register_tool({
        name = "attachment_probe", description = "Snapshot probe", enabled_by_default = false,
        schema = { type = "object", properties = {} },
        handler = function(_, ctx)
            local claim, err = ctx:tool_claim()
            assert(not err, err)
            return claim and makima.json.encode(claim) or "no claim"
        end,
    })
    makima.api.register_tool({
        name = "attachment_nest", description = "Nested dispatch probe",
        schema = { type = "object", properties = {} },
        handler = function(_, ctx)
            assert(ctx:tool_claim() == nil)
            local ok, err = assert(ctx:agent()):add_tool(ctx, "attachment_probe")
            assert(not ok and err)
            local result, call_err = makima.agent.call_tool(ctx, "attachment_probe", {})
            if not result then return { llm_output = call_err, is_error = true } end
            return result
        end,
    })
    makima.api.register_command({
        name = "attachment", tui_only = true, arguments = { raw = true },
        handler = function(opts, ctx)
            local root = assert(ctx:agent())
            assert(ctx:tool_claim() == nil)
            if opts.args == "remove" then
                assert(root:remove_tool(ctx, "attachment_probe"))
                assert(root:remove_tool(ctx, "attachment_probe"))
            else
                assert(root:add_tool(ctx, "attachment_probe"))
            end
            assert(not root:add_tool(ctx, "attachment_nest"))
        end,
    })
"#;

fn last_attachment_output(request: &CapturedRequest) -> (&str, bool) {
    match request.messages.last().unwrap().content.last().unwrap() {
        ContentBlock::ToolResult {
            content, is_error, ..
        } => (content, *is_error),
        block => panic!("expected a tool result: {block:?}"),
    }
}

#[test_case::test_case(false, AgentMode::Build; "non_tui_root")]
#[test_case::test_case(true, AgentMode::Plan("/test/attachment-plan.md".into()); "mode_excludes_attachment")]
fn conditional_tool_respects_frontend_and_mode(tui: bool, mode: AgentMode) {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(registry.clone()).unwrap();
        host.load_source("attachment_owner", ATTACHMENT_LUA)
            .unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, _events, _cancel) =
            common::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        context.mode = mode;
        let mut definition = context.modes.current(&context.mode);
        if tui {
            definition.tools = Some(vec![NESTING_TOOL.into()]);
        }
        let config = common::effective_config(&context)
            .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()))
            .with_mode_def(Some(definition));
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        if tui {
            manager.enable_tool_attachments();
        }
        let root = manager
            .create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<_, String>(
                    Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                )
            })
            .await
            .unwrap();
        let target = common::install_root(&host, root.clone(), context);
        let attach = run_command(&host.command_registry(), "/attachment", 0, Some(target));
        let result = bounded(attach.recv_async(), "try attachment")
            .await
            .unwrap();
        if tui {
            assert_eq!(result, Ok(()));
        } else {
            assert!(result.unwrap_err().contains("require a live TUI root"));
        }
        let ticket = root
            .actor()
            .unwrap()
            .submit(
                AgentInput::new("probe".into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let first = bounded(requests.recv_async(), "initial request")
            .await
            .unwrap();
        assert!(
            !common::tool_names(&first.tools)
                .iter()
                .any(|name| name == ATTACHED_TOOL)
        );
        first
            .reply
            .send(common::canned_tool_use(ATTACHED_TOOL, json!({})))
            .unwrap();
        let next = bounded(requests.recv_async(), "request after rejected tool")
            .await
            .unwrap();
        assert_eq!(next.tools, first.tools);
        let (output, error) = last_attachment_output(&next);
        assert!(error && output.contains(ATTACHMENT_DENIED), "{output}");
        next.reply.send(common::canned_reply("done")).unwrap();
        assert!(matches!(
            bounded(ticket.wait(), "settle attachment test").await,
            TurnOutcome::Completed { .. }
        ));
        shutdown_manager(&manager).await;
    });
}

#[test]
fn conditional_tool_uses_answering_request_and_strips_nested_claims() {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(registry.clone()).unwrap();
        host.load_source("attachment_owner", ATTACHMENT_LUA)
            .unwrap();
        host.load_source(
            "attachment_foreign",
            r#"
            makima.api.register_command({
                name = "attachment_foreign", tui_only = true,
                handler = function(_, ctx)
                    local root = assert(ctx:agent())
                    local ok, err = root:remove_tool(ctx, "attachment_probe")
                    assert(not ok and string.find(err, "owned by this plugin", 1, true))
                end,
            })
        "#,
        )
        .unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, _events, _cancel) =
            common::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        context.timeouts.retry.base_delay = Duration::ZERO;
        context.timeouts.retry.max_delay = Duration::ZERO;
        let config = common::effective_config(&context)
            .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()));
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        manager.enable_tool_attachments();
        let root = manager
            .create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<_, String>(
                    Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                )
            })
            .await
            .unwrap();
        let target = common::install_root(&host, root.clone(), context);
        let command = |cmd| run_command(&host.command_registry(), cmd, 0, Some(target.clone()));
        let actor = root.actor().unwrap();
        let ticket = actor
            .submit(
                AgentInput::new("probe".into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let request = || bounded(requests.recv_async(), "attachment provider request");
        let first = request().await.unwrap();
        assert_eq!(common::tool_names(&first.tools), [NESTING_TOOL]);
        assert_eq!(
            bounded(command("/attachment").recv_async(), "attach")
                .await
                .unwrap(),
            Ok(())
        );
        assert_eq!(
            bounded(
                command("/attachment_foreign").recv_async(),
                "foreign remove"
            )
            .await
            .unwrap(),
            Ok(())
        );
        first
            .fail
            .send(AgentError::Transport {
                message: "scripted retry".into(),
                retry: Some(RetryKind::Connect),
            })
            .unwrap();
        let retry = request().await.unwrap();
        assert_eq!(retry.operation_id, first.operation_id);
        assert_eq!(retry.attempt, first.attempt + 1);
        assert_eq!(retry.tools, first.tools);
        retry
            .reply
            .send(common::canned_tool_use(ATTACHED_TOOL, json!({})))
            .unwrap();
        let exposed = request().await.unwrap();
        assert_ne!(exposed.operation_id, first.operation_id);
        assert_eq!(
            common::tool_names(&exposed.tools),
            [NESTING_TOOL, ATTACHED_TOOL]
        );
        let (output, error) = last_attachment_output(&exposed);
        assert!(error && output.contains(ATTACHMENT_DENIED), "{output}");
        exposed
            .reply
            .send(common::canned_tool_use(NESTING_TOOL, json!({})))
            .unwrap();
        let direct = request().await.unwrap();
        assert_eq!(last_attachment_output(&direct), ("no claim", false));
        direct
            .reply
            .send(common::canned_tool_use(ATTACHED_TOOL, json!({})))
            .unwrap();
        let replacing = request().await.unwrap();
        let (output, error) = last_attachment_output(&replacing);
        assert!(!error, "{output}");
        let first_claim: Value = serde_json::from_str(output).unwrap();
        assert_eq!(first_claim["turn_id"], ticket.turn_id().to_string());
        assert_eq!(first_claim["current"], true);
        assert_eq!(
            bounded(command("/attachment").recv_async(), "idempotent attach")
                .await
                .unwrap(),
            Ok(())
        );
        replacing
            .reply
            .send(common::canned_tool_use(ATTACHED_TOOL, json!({"round": 2})))
            .unwrap();
        let old = request().await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(last_attachment_output(&old).0).unwrap(),
            first_claim
        );
        assert_eq!(
            bounded(command("/attachment remove").recv_async(), "detach")
                .await
                .unwrap(),
            Ok(())
        );
        assert_eq!(
            bounded(command("/attachment").recv_async(), "reattach")
                .await
                .unwrap(),
            Ok(())
        );
        old.reply
            .send(common::canned_tool_use(ATTACHED_TOOL, json!({"round": 3})))
            .unwrap();
        let new = request().await.unwrap();
        let historical: Value = serde_json::from_str(last_attachment_output(&new).0).unwrap();
        assert_eq!(historical["activation"], first_claim["activation"]);
        assert_eq!(historical["current"], false);
        assert_eq!(new.tools, exposed.tools);
        new.reply
            .send(common::canned_tool_use(ATTACHED_TOOL, json!({"round": 4})))
            .unwrap();
        let revoked = request().await.unwrap();
        let after_reattach: Value =
            serde_json::from_str(last_attachment_output(&revoked).0).unwrap();
        assert_ne!(after_reattach["activation"], first_claim["activation"]);
        assert_eq!(after_reattach["turn_id"], first_claim["turn_id"]);
        assert_eq!(after_reattach["current"], true);
        host.unload("attachment_owner").unwrap();
        revoked
            .reply
            .send(common::canned_tool_use(ATTACHED_TOOL, json!({"round": 5})))
            .unwrap();
        let hidden = request().await.unwrap();
        assert!(common::tool_names(&hidden.tools).is_empty());
        assert!(last_attachment_output(&hidden).1);
        hidden.reply.send(common::canned_reply("done")).unwrap();
        assert!(matches!(
            bounded(ticket.wait(), "settle attachment test").await,
            TurnOutcome::Completed { .. }
        ));
        shutdown_manager(&manager).await;
    });
}

fn goal_fixture() -> (
    PluginHost,
    tempfile::TempDir,
    makima_storage::session_lock::ClaimedSessionLock,
    makima_storage::plugin_session::PluginSession,
    AgentManagerHandle,
    makima_agent::AgentRef,
    makima_lua::orchestration::TrustedTarget,
    flume::Receiver<CapturedRequest>,
    flume::Receiver<makima_agent::Envelope>,
) {
    goal_fixture_with(None, "")
}

/// {compaction} names the root's strategy and loads the bundled ones;
/// {probe} runs with the goal reducer in scope.
fn goal_fixture_with(
    compaction: Option<&str>,
    probe: &str,
) -> (
    PluginHost,
    tempfile::TempDir,
    makima_storage::session_lock::ClaimedSessionLock,
    makima_storage::plugin_session::PluginSession,
    AgentManagerHandle,
    makima_agent::AgentRef,
    makima_lua::orchestration::TrustedTarget,
    flume::Receiver<CapturedRequest>,
    flume::Receiver<makima_agent::Envelope>,
) {
    let registry = Arc::new(ToolRegistry::new());
    let source = format!(
        "local function build_reducer()\n{}\nend\nlocal reducer = build_reducer()\n{probe}\nlocal function require(_) return reducer end\n{}",
        include_str!("../../plugins/goal/goal_reducer.lua"),
        include_str!("../../plugins/goal/init.lua")
    );
    let host = PluginHost::new(registry.clone()).unwrap();
    host.load_source("goal", &source).unwrap();
    if compaction.is_some() {
        host.load_source(
            "compaction",
            include_str!("../../plugins/compaction/init.lua"),
        )
        .unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let sessions = dir.path().join("sessions");
    std::fs::create_dir(&sessions).unwrap();
    let id = MakimaId::generate();
    let lease = makima_storage::session_lock::claim(&sessions, &id)
        .unwrap()
        .unwrap();
    let sidecar =
        makima_storage::plugin_session::PluginSession::new(id, lease.publication_guard()).unwrap();
    let (manager, root, target, requests, events) =
        open_goal_root(&host, sidecar.clone(), compaction);
    (
        host, dir, lease, sidecar, manager, root, target, requests, events,
    )
}

fn open_goal_root(
    host: &PluginHost,
    sidecar: makima_storage::plugin_session::PluginSession,
    compaction: Option<&str>,
) -> (
    AgentManagerHandle,
    makima_agent::AgentRef,
    TrustedTarget,
    flume::Receiver<CapturedRequest>,
    flume::Receiver<makima_agent::Envelope>,
) {
    let manager = AgentManagerHandle::new(Default::default()).unwrap();
    manager.enable_tool_attachments();
    manager.bind_plugin_session(sidecar.clone());
    let (requests_tx, requests) = flume::unbounded();
    let (mut context, events, _cancel) = common::ctx_with_provider(Arc::new(ScriptedProvider {
        requests: requests_tx,
    }));
    context.registry = host.registry();
    context.session_id = Some(SessionRef::from_id(sidecar.id()));
    let config = common::effective_config(&context)
        .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()))
        .with_compaction(compaction.map(Into::into));
    let root = smol::block_on(manager.create_root_with_config(
        Some(config),
        Vec::new(),
        None,
        |_| Ok::<_, String>(Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>),
    ))
    .unwrap();
    let target = common::install_root(host, root.clone(), context);
    (manager, root, target, requests, events)
}

#[test]
fn goal_reopen_pauses_committed_activation_without_replaying_announcement() {
    smol::block_on(async {
        let (host, dir, lease, sidecar, manager, _, target, requests, _) = goal_fixture();
        let registry = host.command_registry();
        assert_eq!(
            bounded(
                run_command(&registry, "/goal Verify release", 0, Some(target)).recv_async(),
                "set goal"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let old_request = bounded(requests.recv_async(), "original announcement")
            .await
            .unwrap();
        assert_eq!(common::tool_names(&old_request.tools), ["goal"]);
        let id = sidecar.id();
        // Skip the graceful Lua drain, as an abrupt process exit would.
        manager.retire_plugin_session();
        shutdown_manager(&manager).await;
        lease.release().unwrap();

        let lease = makima_storage::session_lock::claim(&dir.path().join("sessions"), &id)
            .unwrap()
            .unwrap();
        let sidecar =
            makima_storage::plugin_session::PluginSession::new(id, lease.publication_guard())
                .unwrap();
        assert_eq!(
            sidecar.read("goal", "goal").unwrap().unwrap()["state"],
            "active"
        );
        let (manager, root, target, requests, _) = open_goal_root(&host, sidecar.clone(), None);
        let actor = root.actor().unwrap();
        assert!(actor.latest_ticket().is_none());
        assert_eq!(
            bounded(
                run_command(&registry, "/goal", 0, Some(target)).recv_async(),
                "inspect reopened goal"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let record = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(record["state"], "paused");
        assert_eq!(record["objective"], "Verify release");
        assert_eq!(record["count"], 0);
        assert!(actor.latest_ticket().is_none());
        let user = actor
            .submit(
                AgentInput::new("ordinary input".into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let request = bounded(requests.recv_async(), "ordinary input after reopen")
            .await
            .unwrap();
        assert!(common::tool_names(&request.tools).is_empty());
        assert_eq!(
            request.messages.last().unwrap().first_text_content(),
            Some("ordinary input")
        );
        request.reply.send(common::canned_reply("done")).unwrap();
        bounded(user.wait(), "settle ordinary input").await;
        shutdown_manager(&manager).await;
    });
}

#[test_case::test_case(false; "cap")]
#[test_case::test_case(true; "tenth_claim")]
fn goal_queued_successor_observes_authoritative_tenth_settlement(claim: bool) {
    smol::block_on(async {
        let (host, _dir, _lease, sidecar, manager, root, target, requests, _events) =
            goal_fixture();
        let command = |cmd| run_command(&host.command_registry(), cmd, 0, Some(target.clone()));
        let actor = root.actor().unwrap();
        assert_eq!(
            bounded(command("/goal Run tests").recv_async(), "set goal")
                .await
                .unwrap(),
            Ok(())
        );
        let request = || bounded(requests.recv_async(), "goal provider request");
        let mut current = request().await.unwrap();
        for i in 1..=10 {
            assert_eq!(common::tool_names(&current.tools), ["goal"], "turn {i}");
            let prior = actor.latest_ticket().unwrap();
            let queued = actor
                .submit(
                    AgentInput::new(format!("ordinary {i}"), Vec::new()),
                    None,
                    String::new(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap();
            if i == 1 {
                current
                    .reply
                    .send(common::canned_tool_use("goal", json!({"op": "status"})))
                    .unwrap();
                current = request().await.unwrap();
                assert!(current.messages.iter().flat_map(|msg| &msg.content).any(|block| matches!(block, ContentBlock::ToolResult { content, is_error: false, .. } if content.contains("Run tests"))), "{:?}", current.messages);
            }
            if i == 10 && claim {
                current
                    .reply
                    .send(common::canned_tool_use(
                        "goal",
                        json!({"op": "complete", "evidence": "Passed"}),
                    ))
                    .unwrap();
                current = request().await.unwrap();
                assert!(last_attachment_output(&current).0.contains("Provisional"));
            }
            current.reply.send(common::canned_reply("done")).unwrap();
            current = request().await.unwrap();
            assert_ne!(prior.turn_id(), queued.turn_id());
        }
        assert!(common::tool_names(&current.tools).is_empty());
        let saved = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(saved["state"], if claim { "complete" } else { "capped" });
        assert_eq!(saved["count"], 10);
        current.reply.send(common::canned_reply("done")).unwrap();
        shutdown_manager(&manager).await;
    });
}

/// Records the turn of every exposure the goal reduces; `/pr_exposed <turn>`
/// checks they all belong to that turn.
const EXPOSURE_PROBE: &str = r#"
    local exposed_turns = {}
    local reduce = reducer.reduce
    reducer.reduce = function(record, id, facts, ...)
        for _, fact in ipairs(facts) do
            if fact.kind == "exposed" then
                table.insert(exposed_turns, tostring(fact.turn))
            end
        end
        return reduce(record, id, facts, ...)
    end
    makima.api.register_command({
        name = "pr_exposed", tui_only = true, arguments = { raw = true },
        handler = function(opts)
            assert(#exposed_turns > 0, "no exposure was reduced")
            for _, turn in ipairs(exposed_turns) do
                assert(turn == opts.args, "exposed by turn " .. turn .. ", not " .. opts.args)
            end
        end,
    })
"#;

/// The root reports completion in the tool round that triggers an in-turn
/// `instruct` compaction. The fork advertises the inherited goal schema,
/// but a temporary agent never records exposure for the root: every
/// exposure the goal sees is the root's, and the claim counts when the
/// root's turn settles.
#[test]
fn goal_completion_survives_in_turn_instruct_compaction() {
    smol::block_on(async {
        let (host, _dir, _lease, sidecar, manager, root, target, requests, _events) =
            goal_fixture_with(Some("instruct"), EXPOSURE_PROBE);
        assert_eq!(
            bounded(
                run_command(
                    &host.command_registry(),
                    "/goal Run tests",
                    0,
                    Some(target.clone())
                )
                .recv_async(),
                "set goal"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let request = || bounded(requests.recv_async(), "goal provider request");
        let first = request().await.unwrap();
        assert_eq!(common::tool_names(&first.tools), ["goal"]);
        let ticket = root.actor().unwrap().latest_ticket().unwrap();
        let mut claim =
            common::canned_tool_use("goal", json!({"op": "complete", "evidence": "Passed"}));
        claim.usage = MEASURED_OVER_THRESHOLD;
        first.reply.send(claim).unwrap();
        let fork = request().await.unwrap();
        assert_eq!(fork.purpose, InvocationPurpose::Compaction);
        assert_eq!(common::tool_names(&fork.tools), ["goal"]);
        fork.reply.send(common::canned_reply(HANDOFF)).unwrap();
        let next = request().await.unwrap();
        assert_eq!(texts(&next)[..2], [CHECKPOINT_QUESTION, HANDOFF]);
        next.reply.send(common::canned_reply(FINAL_REPLY)).unwrap();
        assert!(matches!(
            bounded(ticket.wait(), "goal turn").await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(
            bounded(
                run_command(&host.command_registry(), "/goal", 0, Some(target.clone()))
                    .recv_async(),
                "inspect goal"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let saved = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(saved["state"], "complete", "{saved:?}");
        assert_eq!(
            bounded(
                run_command(
                    &host.command_registry(),
                    &format!("/pr_exposed {}", ticket.turn_id()),
                    0,
                    Some(target.clone())
                )
                .recv_async(),
                "exposures"
            )
            .await
            .unwrap(),
            Ok(())
        );
        assert!(requests.is_empty());
        shutdown_manager(&manager).await;
    });
}

const DURABLE_FORK_PROMPT: &str = "fork question";
const DURABLE_FORK_REPORT: &str = "child_result";
/// `/pr_fork` forks the root as a durable agent and asks it one question.
const DURABLE_FORK_COMMAND: &str = r#"
    makima.api.register_command({
        name = "pr_fork", tui_only = true,
        handler = function(_, ctx)
            local fork = assert(assert(ctx:agent()):fork(ctx))
            local result = assert(assert(fork:send(ctx, "fork question", { when = "idle" })):wait(ctx))
            assert(result.status == "completed", result.error and result.error.message)
            assert(fork:close(ctx))
        end,
    })
"#;

/// A durable fork sends the root's goal schema, so its requests keep the
/// root's cache, while the root finishes the turn that claimed completion.
/// Only the root owns the tool's exposure: the fork's request never replaces
/// it, and the claim counts when the root's turn settles. The fork's result
/// reaches the root afterwards as a turn of its own.
#[test]
fn goal_completion_survives_a_durable_fork_advertising_the_goal() {
    smol::block_on(async {
        let (host, _dir, _lease, sidecar, manager, root, target, requests, _events) =
            goal_fixture_with(None, &format!("{EXPOSURE_PROBE}{DURABLE_FORK_COMMAND}"));
        let command =
            |cmd: &str| run_command(&host.command_registry(), cmd, 0, Some(target.clone()));
        assert_eq!(
            bounded(command("/goal Run tests").recv_async(), "set goal")
                .await
                .unwrap(),
            Ok(())
        );
        let request = || bounded(requests.recv_async(), "goal provider request");
        let first = request().await.unwrap();
        let ticket = root.actor().unwrap().latest_ticket().unwrap();
        first
            .reply
            .send(common::canned_tool_use(
                "goal",
                json!({"op": "complete", "evidence": "Passed"}),
            ))
            .unwrap();
        let last = request().await.unwrap();
        assert!(last_attachment_output(&last).0.contains("Provisional"));
        let forked = command("/pr_fork");
        let fork = request().await.unwrap();
        assert!(fork.mentions(DURABLE_FORK_PROMPT));
        assert_eq!(fork.tools, last.tools);
        last.reply.send(common::canned_reply(FINAL_REPLY)).unwrap();
        assert!(matches!(
            bounded(ticket.wait(), "goal turn").await,
            TurnOutcome::Completed { .. }
        ));
        fork.reply.send(common::canned_reply(FINAL_REPLY)).unwrap();
        assert_eq!(
            bounded(forked.recv_async(), "fork command").await.unwrap(),
            Ok(())
        );
        let report = request().await.unwrap();
        assert!(report.mentions(DURABLE_FORK_REPORT));
        report
            .reply
            .send(common::canned_reply(FINAL_REPLY))
            .unwrap();
        assert_eq!(
            bounded(command("/goal").recv_async(), "inspect goal")
                .await
                .unwrap(),
            Ok(())
        );
        let saved = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(saved["state"], "complete", "{saved:?}");
        assert_eq!(
            bounded(
                command(&format!("/pr_exposed {}", ticket.turn_id())).recv_async(),
                "exposures"
            )
            .await
            .unwrap(),
            Ok(())
        );
        assert!(requests.is_empty());
        shutdown_manager(&manager).await;
    });
}

#[test]
fn goal_replacement_rejects_same_turn_old_request_and_unload_drains_new_claim() {
    smol::block_on(async {
        let (host, _dir, _lease, sidecar, manager, root, target, requests, _events) =
            goal_fixture();
        let command = |cmd| run_command(&host.command_registry(), cmd, 0, Some(target.clone()));
        assert_eq!(
            bounded(command("/goal First objective").recv_async(), "set goal")
                .await
                .unwrap(),
            Ok(())
        );
        let request = || bounded(requests.recv_async(), "goal provider request");
        let old_request = request().await.unwrap();
        let ticket = root.actor().unwrap().latest_ticket().unwrap();
        assert_eq!(
            bounded(
                command("/goal Second objective").recv_async(),
                "replace goal"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let report = |call, evidence| {
            let mut report =
                common::canned_tool_use("goal", json!({"op": "complete", "evidence": evidence}));
            report.message.content[0] = ContentBlock::tool_use(
                call,
                "goal",
                json!({"op": "complete", "evidence": evidence}),
            );
            report
        };
        old_request
            .reply
            .send(report("old_goal", "Old evidence"))
            .unwrap();
        let next =
            futures_lite::future::race(async { requests.recv_async().await.unwrap() }, async {
                panic!("old turn settled: {:?}", ticket.wait().await)
            })
            .await;
        assert!(next.messages.iter().flat_map(|msg| &msg.content).any(|block| matches!(block, ContentBlock::ToolResult { content, is_error: true, .. } if content.contains("not offered the current goal"))));
        next.reply.send(report("new_goal", "Passed")).unwrap();
        let finish = bounded(requests.recv_async(), "final request after new report")
            .await
            .unwrap();
        assert!(last_attachment_output(&finish).0.contains("Provisional"));
        finish.reply.send(common::canned_reply("done")).unwrap();
        assert!(matches!(
            bounded(ticket.wait(), "settle revised goal").await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(sidecar.read("goal", "goal").unwrap().unwrap()["count"], 0);
        host.unload("goal").unwrap();
        let stored = sidecar.read("goal", "goal").unwrap().unwrap();
        assert_eq!(stored["state"], "complete");
        assert_eq!(stored["objective"], "Second objective");
        assert_eq!(stored["count"], 1);
        shutdown_manager(&manager).await;
    });
}

const ONCE_STRATEGY: &str = "pr_once";
const ONCE_CHECKPOINT: &str = "once checkpoint";
const COMPACT_INSTRUCTIONS: &str = "keep the decisions";
const STRATEGY_RAISE: &str = "strategy gave up";
const BUSY_PROMPT: &str = "busy prompt";
const HELD_PROMPT: &str = "held prompt";
const THIRD_REPLY: &str = "reply after the in-turn compaction";
const CONTINUE_AFTER_COMPACT_PREFIX: &str = "Continue with the next step";

/// Strategies covering the contract: one replacement applies, a caught
/// second one (malformed or not), a raise after recording and returning
/// without recording all fail. `pr_once` also checks it cannot re-enter its own agent and records
/// what it was handed.
fn contract_strategies() -> String {
    let reentrant_error = CompactionError::Reentrant;
    let already_replaced_error = CompactionError::AlreadyReplaced;
    let cancelled_error = CompactionError::Cancelled;
    let no_replacement_error = CompactionError::NoReplacement;
    format!(
        r#"
        local function checkpoint(text)
            return {{ {{ role = "user", content = {{ {{ type = "text", text = text }} }} }} }}
        end
        pr_seen = {{}}
        makima.compaction.register("{ONCE_STRATEGY}", function(agent, ctx, opts)
            local history = assert(agent:history(ctx))
            for _, call in ipairs({{
                function() return agent:send(ctx, "reentrant", {{ when = "queue" }}) end,
                function() return agent:compact(ctx) end,
            }}) do
                local ok, err = pcall(call)
                assert(not ok and tostring(err):find("{reentrant_error}", 1, true), tostring(err))
            end
            pr_seen.instructions = opts.instructions
            pr_seen.context_size = opts.context_size
            pr_seen.last = history[#history].content[1].text
            assert(agent:replace_history(ctx, checkpoint("{ONCE_CHECKPOINT}"), {{ reason = "pr" }}))
        end)
        makima.compaction.register("pr_twice", function(agent, ctx)
            assert(agent:replace_history(ctx, checkpoint("twice")))
            local ok, err = pcall(function() return agent:replace_history(ctx, checkpoint("again")) end)
            assert(not ok and tostring(err):find("{already_replaced_error}", 1, true), tostring(err))
        end)
        makima.compaction.register("pr_twice_empty", function(agent, ctx)
            assert(agent:replace_history(ctx, checkpoint("twice")))
            pcall(function() return agent:replace_history(ctx, {{}}) end)
        end)
        makima.compaction.register("pr_twice_bad_opts", function(agent, ctx)
            assert(agent:replace_history(ctx, checkpoint("twice")))
            pcall(function() return agent:replace_history(ctx, checkpoint("again"), "not a table") end)
        end)
        makima.compaction.register("pr_raise", function(agent, ctx)
            assert(agent:replace_history(ctx, checkpoint("raised")))
            error("{STRATEGY_RAISE}", 0)
        end)
        makima.compaction.register("pr_skip", function() end)
        pr_held_gate = makima.async.semaphore(1)
        makima.api.register_command({{
            name = "/pr_release", tui_only = false,
            handler = function() pr_held:release() end,
        }})
        makima.api.register_command({{
            name = "/pr_contract", tui_only = false,
            handler = function(_, ctx)
                local child = assert(makima.agent.get(ctx, pr_child))
                assert(assert(child:send(ctx, "first prompt", {{ when = "idle" }})):wait(ctx))
                local done = assert(assert(child:compact(ctx, {{ instructions = "{COMPACT_INSTRUCTIONS}" }})):wait(ctx))
                assert(done.status == "completed" and done.context_size > 0 and done.error == nil, tostring(done.error))
                assert(pr_seen.instructions == "{COMPACT_INSTRUCTIONS}" and pr_seen.last == "{FIRST_REPLY}", pr_seen.last)
                local history = assert(child:history(ctx))
                assert(#history == 1 and history[1].content[1].text == "{ONCE_CHECKPOINT}", #history)

                local busy = assert(child:send(ctx, "{BUSY_PROMPT}", {{ when = "idle" }}))
                local queued = assert(child:compact(ctx))
                assert(queued:result() == nil)
                assert(assert(busy:wait(ctx)).text == "{THIRD_REPLY}")
                assert(assert(queued:wait(ctx)).status == "completed")
                assert(pr_seen.last == "{SECOND_REPLY}", pr_seen.last)

                local held = assert(child:send(ctx, "{HELD_PROMPT}", {{ when = "idle" }}))
                pr_held = pr_held_gate:acquire()
                pr_held_gate:acquire():release()
                local doomed = assert(child:compact(ctx))
                assert(child:cancel(ctx))
                local cancelled = assert(doomed:wait(ctx))
                assert(cancelled.status == "cancelled" and cancelled.error == "{cancelled_error}", tostring(cancelled.error))
                assert(assert(held:wait(ctx)).status == "cancelled")

                local kept = #assert(child:history(ctx))
                for _, case in ipairs({{
                    {{ "pr_twice", "{already_replaced_error}" }},
                    {{ "pr_twice_empty", "{already_replaced_error}" }},
                    {{ "pr_twice_bad_opts", "{already_replaced_error}" }},
                    {{ "pr_raise", "{STRATEGY_RAISE}", exact = true }},
                    {{ "pr_skip", "{no_replacement_error}" }},
                }}) do
                    assert(child:set_option(ctx, "compaction", case[1]))
                    local failed = assert(assert(child:compact(ctx)):wait(ctx))
                    assert(failed.status == "failed" and failed.error:find(case[2], 1, true), tostring(failed.error))
                    assert(not case.exact or failed.error == case[2], failed.error)
                    assert(#assert(child:history(ctx)) == kept)
                end
                assert(child:close(ctx))
            end,
        }})
    "#
    )
}

async fn command_result(fixture: &Fixture, command: &flume::Receiver<Result<(), String>>) {
    assert_eq!(
        bounded(command.recv_async(), "command completion")
            .await
            .unwrap(),
        Ok(())
    );
    assert!(fixture.requests.is_empty(), "unexpected provider request");
}

async fn root_settled(fixture: &Fixture) {
    assert_eq!(
        bounded(fixture.completed.recv_async(), "root completion")
            .await
            .unwrap(),
        Ok(())
    );
    bounded(fixture.root_ticket.wait(), "root settlement").await;
}

/// `Agent:compact` resolves its handle idle, from a busy turn that extracts
/// it (the continue message follows the replacement), and cancelled before
/// it starts; the strategy contract keeps the history on every failure.
#[test]
fn compaction_strategy_contract_and_handles() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_compaction_contract",
            FixtureOptions {
                plugin_source: contract_strategies(),
                ..Default::default()
            },
            &format!(
                r#"pr_child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, compaction = "{ONCE_STRATEGY}",
                }})):id()"#
            ),
        );
        root_settled(&fixture).await;
        let registry = fixture._host.command_registry();
        let command = run_command(&registry, "/pr_contract", 0, None);
        let request =
            request_with_command_diagnostics(&fixture.requests, &command, "first turn").await;
        request
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        let busy = request_with_command_diagnostics(&fixture.requests, &command, "busy turn").await;
        assert!(busy.mentions(ONCE_CHECKPOINT) && busy.mentions(BUSY_PROMPT));
        busy.reply.send(common::canned_reply(SECOND_REPLY)).unwrap();
        let continued =
            request_with_command_diagnostics(&fixture.requests, &command, "continued turn").await;
        assert!(continued.mentions(ONCE_CHECKPOINT));
        assert!(continued.mentions(CONTINUE_AFTER_COMPACT_PREFIX));
        assert!(!continued.mentions(BUSY_PROMPT));
        continued
            .reply
            .send(common::canned_reply(THIRD_REPLY))
            .unwrap();
        let held = request_with_command_diagnostics(&fixture.requests, &command, "held turn").await;
        assert!(held.mentions(HELD_PROMPT));
        let release = run_command(&registry, "/pr_release", 0, None);
        assert_eq!(
            bounded(release.recv_async(), "release").await.unwrap(),
            Ok(())
        );
        wait_for_gate_drop(&held, "cancelled held turn").await;
        command_result(&fixture, &command).await;
        let snapshot = fixture.manager.journal().checkpoint_snapshot().unwrap();
        assert!(snapshot.state.iter().any(|record| matches!(
            &record.change,
            StateChange::Compaction { reason: Some(reason), .. } if reason == "pr"
        )));
        shutdown_manager(&fixture.manager).await;
    });
}

const OVERFLOW_PROMPT: &str = "overflowing prompt";

/// An agent whose strategy is gone falls back to `summary` with one warning
/// per agent; with no `summary` either, manual compaction fails with
/// [`CompactionError::NoStrategy`], and the turn after a reply over the threshold fails
/// with it before sending anything.
#[test]
fn missing_strategy_warns_once_and_fails_compaction() {
    const ANSWERED_SEED: &str = r#"{
        { role = "user", content = { { type = "text", text = "seeded question" } } },
        { role = "assistant", content = { { type = "text", text = "seeded answer" } } },
    }"#;
    let no_strategy_error = CompactionError::NoStrategy;
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_missing_strategy",
            FixtureOptions {
                compaction: Some(MISSING_STRATEGY),
                plugin_source: format!(
                    r#"
                    pr_warnings = 0
                    makima.set_notify_handler(function(message)
                        if message:find("{UNKNOWN_STRATEGY_ERROR}", 1, true) then
                            pr_warnings = pr_warnings + 1
                        end
                    end)
                    local function no_strategy(handle, ctx)
                        local result = assert(handle:wait(ctx))
                        assert(result.status == "failed" and result.error == "{no_strategy_error}", tostring(result.error))
                    end
                    makima.api.register_command({{
                        name = "/pr_missing", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(assert(child:config(ctx)).options.compaction == "{MISSING_STRATEGY}")
                            no_strategy(assert(child:compact(ctx)), ctx)
                            no_strategy(assert(child:compact(ctx)), ctx)
                            assert(pr_warnings == 1, pr_warnings)
                            local measured = assert(assert(child:send(ctx, "{OVERFLOW_PROMPT}", {{ when = "idle" }})):wait(ctx))
                            assert(measured.status == "completed", measured.status)
                            local turn = assert(assert(child:send(ctx, "{OVERFLOW_PROMPT}", {{ when = "idle" }})):wait(ctx))
                            assert(turn.status == "failed" and turn.error.kind == "compaction", turn.status)
                            assert(turn.error.message:find("{no_strategy_error}", 1, true), turn.error.message)
                            assert(pr_warnings == 1, pr_warnings)
                            -- Nothing to compact still needs the strategy.
                            local other = assert(makima.agent.spawn(ctx, {{
                                inherit_provider = true, silent = true, tools = {{}},
                            }}))
                            assert(assert(other:config(ctx)).options.compaction == "{MISSING_STRATEGY}")
                            no_strategy(assert(other:compact(ctx)), ctx)
                            assert(pr_warnings == 2, pr_warnings)
                            assert(child:close(ctx))
                            assert(other:close(ctx))
                        end,
                    }})
                "#
                ),
                ..Default::default()
            },
            &format!(
                r#"pr_child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true, tools = {{}}, messages = {ANSWERED_SEED},
            }})):id()"#
            ),
        );
        root_settled(&fixture).await;
        let command = run_command(&fixture._host.command_registry(), "/pr_missing", 0, None);
        let request =
            request_with_command_diagnostics(&fixture.requests, &command, "overflowing turn").await;
        assert!(request.mentions(OVERFLOW_PROMPT));
        let mut reply = common::canned_reply(FIRST_REPLY);
        reply.usage = MEASURED_OVER_THRESHOLD;
        request.reply.send(reply).unwrap();
        command_result(&fixture, &command).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// Replacing a plugin in place drops the pre-tool-call hooks it installed
/// from the dispatch index at once, as unloading it does, so no call goes
/// through the hook path of a plugin generation that is gone.
#[test]
fn plugin_replacement_drops_its_agent_hooks() {
    const PLUGIN: &str = "pr_hook_replacement";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            PLUGIN,
            FixtureOptions {
                plugin_source: r#"
                    makima.api.register_command({
                        name = "/pr_hook", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.spawn(ctx, {
                                inherit_provider = true, silent = true, tools = {},
                            }))
                            assert(child:set_pre_tool_call_hook(ctx, function() end))
                        end,
                    })
                "#
                .into(),
                ..Default::default()
            },
            "",
        );
        root_settled(&fixture).await;
        let command = run_command(&fixture._host.command_registry(), "/pr_hook", 0, None);
        command_result(&fixture, &command).await;
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap()
            .agent_id;
        let hook = fixture.registry.pre_tool_call_hook().unwrap();
        assert!(hook.hooks(child));
        fixture._host.load_source(PLUGIN, "").unwrap();
        assert!(!hook.hooks(child));
        shutdown_manager(&fixture.manager).await;
    });
}

/// A temporary agent never waits for a login nobody sees: an
/// authentication error fails its turn as a provider error at once, so a
/// compaction strategy waiting on it fails instead of hanging.
#[test]
fn temporary_agent_fails_on_authentication_error() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_temporary_reauth",
            FixtureOptions {
                interactive_reauth: true,
                plugin_source: format!(
                    r#"
                    makima.api.register_command({{
                        name = "/pr_reauth", tui_only = false,
                        handler = function(_, ctx)
                            local helper = assert(makima.agent.spawn(ctx, {{
                                inherit_provider = true, tools = {{}}, temporary = true,
                            }}))
                            local result = assert(assert(helper:send(ctx, "{HELPER_PROMPT}", {{ when = "idle" }})):wait(ctx))
                            assert(result.status == "failed", result.status)
                            assert(result.error.kind == "provider", result.error.kind)
                            assert(helper:close(ctx))
                        end,
                    }})
                "#
                ),
                ..Default::default()
            },
            "",
        );
        root_settled(&fixture).await;
        let command = run_command(&fixture._host.command_registry(), "/pr_reauth", 0, None);
        let request =
            request_with_command_diagnostics(&fixture.requests, &command, "helper request").await;
        assert!(request.mentions(HELPER_PROMPT));
        request
            .fail
            .send(AgentError::api(UNAUTHORIZED, "expired credential"))
            .unwrap();
        command_result(&fixture, &command).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// A temporary agent never waits on a permission prompt nobody sees: a call
/// that needs one is denied at once and the helper's model reads the denial.
#[test]
fn temporary_agent_denies_a_call_that_needs_a_prompt() {
    const TOOL: &str = "pr_temporary_permission";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            TOOL,
            FixtureOptions {
                interactive_reauth: true,
                prompting_permissions: true,
                ..Default::default()
            },
            &format!(
                r#"
            if pr_prompt_probe then return pr_prompt_probe(ctx) end
            pr_prompt_probe = function(tool_ctx)
                local ok, err = makima.agent.permission_prompt(tool_ctx, {{
                    tool = "bash", scopes = {{ "probe" }}, force_prompt = true,
                }})
                assert(ok == nil, "a prompt nobody sees was allowed")
                return err
            end
            local helper = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, temporary = true }}))
            local result = assert(assert(helper:send(ctx, "{HELPER_PROMPT}", {{ when = "idle" }})):wait(ctx))
            assert(result.text == "{SECOND_REPLY}", result.status)
            assert(helper:close(ctx))
        "#
            ),
        );
        fixture
            .request()
            .await
            .reply
            .send(common::canned_tool_use(TOOL, json!({})))
            .unwrap();
        let denied = fixture.request().await;
        assert!(
            denied.mentions(PERMISSION_DENIED_PREFIX),
            "{:?}",
            denied.messages
        );
        denied
            .reply
            .send(common::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

const HELPER_PROMPT: &str = "helper prompt";
const UNAUTHORIZED: u16 = 401;

/// A strategy that wraps everything in `pcall` and waits on a temporary
/// helper cannot keep a cancelled compaction alive: under a one-permit limit
/// the helper still runs on the compaction's lent permit, cancelling settles
/// the handle `cancelled`, the strategy sees `{ kind = "cancelled" }` from
/// every later call on its expired ctx, the helper is closed and the
/// history is kept.
#[test]
fn cancel_under_pcall_keeps_history_and_closes_temporaries() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_cancel_compaction",
            FixtureOptions {
                plugin_source: format!(
                    r#"
                    pr_done_gate = makima.async.semaphore(1)
                    makima.compaction.register("pr_pcall", function(agent, ctx)
                        local ok, err = pcall(function()
                            local helper = assert(makima.agent.spawn(ctx, {{
                                inherit_provider = true, tools = {{}}, temporary = true,
                                messages = assert(agent:history(ctx)),
                            }}))
                            pr_helper = helper:id()
                            pr_turn = assert(helper:send(ctx, "{HELPER_PROMPT}", {{ when = "idle" }}))
                            return pr_turn:wait(ctx)
                        end)
                        pr_caught = (not ok and type(err) == "table") and err.kind or tostring(err)
                        local probes = {{}}
                        for _, case in ipairs({{
                            {{ "ctx:agent", function() return ctx:agent() end }},
                            {{ "result", function() return pr_turn:result(ctx) end }},
                            {{ "cancel", function() return pr_turn:cancel(ctx) end }},
                        }}) do
                            local probed, probe_err = pcall(case[2])
                            if probed or type(probe_err) ~= "table" or probe_err.kind ~= "cancelled" then
                                probes[#probes + 1] = case[1] .. ": " .. tostring(probe_err)
                            end
                        end
                        pr_probes = table.concat(probes, "; ")
                        local replaced, replace_err = pcall(function()
                            return agent:replace_history(ctx, {{ {{ role = "user", content = {{ {{ type = "text", text = "late" }} }} }} }})
                        end)
                        pr_late = (not replaced and type(replace_err) == "table") and replace_err.kind or tostring(replace_err)
                        pr_done:release()
                    end)
                    makima.api.register_command({{
                        name = "/pr_start", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(assert(child:send(ctx, "first prompt", {{ when = "idle" }})):wait(ctx))
                            pr_done = pr_done_gate:acquire()
                            pr_handle = assert(child:compact(ctx))
                        end,
                    }})
                    makima.api.register_command({{
                        name = "/pr_cancel", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(child:cancel(ctx))
                            local result = assert(pr_handle:wait(ctx))
                            assert(result.status == "cancelled", result.status)
                            pr_done_gate:acquire():release()
                            assert(pr_caught == "cancelled" and pr_late == "cancelled", tostring(pr_caught) .. " " .. tostring(pr_late))
                            assert(pr_probes == "", pr_probes)
                            local helper = makima.agent.get(ctx, pr_helper)
                            -- A reaped helper has no snapshot left to report.
                            local status = helper and helper:status(ctx)
                            assert(status == nil or status.status == "closed", status and status.status)
                            local history = assert(child:history(ctx))
                            assert(#history == 2 and history[2].content[1].text == "{FIRST_REPLY}", #history)
                            assert(child:close(ctx))
                        end,
                    }})
                "#
                ),
                ..FixtureOptions::one_permit()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_pcall",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let registry = fixture._host.command_registry();
        let start = run_command(&registry, "/pr_start", 0, None);
        request_with_command_diagnostics(&fixture.requests, &start, "first turn")
            .await
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        assert_eq!(bounded(start.recv_async(), "start").await.unwrap(), Ok(()));
        let helper = fixture.request().await;
        assert!(helper.mentions(HELPER_PROMPT) && helper.mentions(FIRST_REPLY));
        let cancel = run_command(&registry, "/pr_cancel", 0, None);
        wait_for_gate_drop(&helper, "helper closed with its compaction").await;
        command_result(&fixture, &cancel).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// A ticket a strategy resolves with `turn` or `latest_turn`, on a host that
/// never sent a turn from Lua, still raises `{ kind = "cancelled" }` from
/// every method once its compaction ctx is invalidated.
#[test]
fn retained_ticket_raises_cancelled_on_fresh_host() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_retained_ticket",
            FixtureOptions {
                plugin_source: r#"
                    pr_go_gate = makima.async.semaphore(1)
                    pr_ready_gate = makima.async.semaphore(1)
                    makima.compaction.register("pr_retained", function(agent, ctx)
                        local latest = assert(agent:latest_turn(ctx))
                        local exact = assert(agent:turn(ctx, latest:id()))
                        pr_ready:release()
                        pr_go_gate:acquire():release()
                        local failures = {}
                        for _, case in ipairs({
                            { "latest wait", function() return latest:wait(ctx) end },
                            { "latest result", function() return latest:result(ctx) end },
                            { "exact wait", function() return exact:wait(ctx) end },
                            { "exact cancel", function() return exact:cancel(ctx) end },
                        }) do
                            local ok, err = pcall(case[2])
                            if ok or type(err) ~= "table" or err.kind ~= "cancelled" then
                                failures[#failures + 1] = case[1] .. ": " .. tostring(err)
                            end
                        end
                        pr_failures = table.concat(failures, "; ")
                    end)
                    makima.api.register_command({
                        name = "/pr_compact", tui_only = false,
                        handler = function(_, ctx)
                            pr_go = pr_go_gate:acquire()
                            pr_ready = pr_ready_gate:acquire()
                            local child = assert(makima.agent.get(ctx, pr_child))
                            local result = assert(assert(child:compact(ctx)):wait(ctx))
                            assert(result.status == "cancelled", result.status)
                            assert(pr_failures == "", pr_failures)
                            assert(child:close(ctx))
                        end,
                    })
                    makima.api.register_command({
                        name = "/pr_wait_ready", tui_only = false,
                        handler = function() pr_ready_gate:acquire():release() end,
                    })
                    makima.api.register_command({
                        name = "/pr_go", tui_only = false,
                        handler = function() pr_go:release() end,
                    })
                "#
                .into(),
                ..Default::default()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_retained",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap()
            .agent_id;
        let first = fixture
            .manager
            .actor(child)
            .unwrap()
            .submit(
                AgentInput::new("first prompt".into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        bounded(first.wait(), "first turn").await;
        let (invocations, captured) = flume::unbounded();
        fixture.registry.set_compaction_strategy(CaptureInvocation {
            inner: fixture.registry.compaction_strategy().unwrap(),
            invocations,
        });
        let registry = fixture._host.command_registry();
        let compact = run_command(&registry, "/pr_compact", 0, None);
        let invocation = bounded(captured.recv_async(), "captured invocation")
            .await
            .unwrap();
        let ready = run_command(&registry, "/pr_wait_ready", 0, None);
        command_result(&fixture, &ready).await;
        invocation.invalidate_for_test();
        let go = run_command(&registry, "/pr_go", 0, None);
        command_result(&fixture, &go).await;
        command_result(&fixture, &compact).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// Hands each compaction's invocation to the test before the Lua strategy
/// runs it.
struct CaptureInvocation {
    inner: InstalledCompactionStrategy,
    invocations: flume::Sender<Arc<CompactionInvocation>>,
}

impl CompactionStrategy for CaptureInvocation {
    fn run<'a>(
        &'a self,
        call: CompactionCall,
    ) -> BoxFuture<'a, Result<CompactionReplacement, CompactionError>> {
        self.invocations.send(Arc::clone(&call.invocation)).unwrap();
        self.inner.run(call)
    }
}

/// Once its compaction is invalidated, every agent-API call with the
/// compaction ctx raises `{ kind = "cancelled" }`, a wait in progress
/// included, while the strategy keeps running; the compaction settles
/// `cancelled` and keeps the history.
#[test]
fn invalidated_compaction_ctx_calls_raise_cancelled() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_invalidated_compaction",
            FixtureOptions {
                plugin_source: format!(
                    r#"
                    pr_done_gate = makima.async.semaphore(1)
                    makima.compaction.register("pr_probe", function(agent, ctx)
                        local helper = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, tools = {{}}, temporary = true }}))
                        local turn = assert(helper:send(ctx, "{HELPER_PROMPT}", {{ when = "idle" }}))
                        local failures = {{}}
                        for _, case in ipairs({{
                            {{ "wait", function() return turn:wait(ctx) end }},
                            {{ "history", function() return agent:history(ctx) end }},
                            {{ "replace_history", function() return agent:replace_history(ctx, {{ {{ role = "user", content = {{ {{ type = "text", text = "late" }} }} }} }}) end }},
                            {{ "fork", function() return agent:fork(ctx, {{ temporary = true }}) end }},
                            {{ "spawn", function() return makima.agent.spawn(ctx, {{ inherit_provider = true, temporary = true }}) end }},
                            {{ "status", function() return agent:status(ctx) end }},
                            {{ "config", function() return agent:config(ctx) end }},
                            {{ "send", function() return helper:send(ctx, "late", {{ when = "queue" }}) end }},
                            {{ "ctx:agent", function() return ctx:agent() end }},
                            {{ "get", function() return makima.agent.get(ctx, agent:id()) end }},
                            {{ "root", function() return makima.agent.root(ctx) end }},
                            {{ "list", function() return makima.agent.list(ctx) end }},
                            {{ "resolve_model", function() return makima.agent.resolve_model(ctx, {{ tier = "weak" }}) end }},
                            {{ "system_prompt", function() return makima.agent.system_prompt(ctx, {{}}) end }},
                            {{ "tools", function() return makima.agent.tools(ctx, {{ audience = "general_sub" }}) end }},
                            {{ "callable_tools", function() return makima.agent.callable_tools(ctx) end }},
                            {{ "call_tool", function() return makima.agent.call_tool(ctx, "read", {{}}) end }},
                            {{ "permission_prompt", function() return makima.agent.permission_prompt(ctx, {{}}) end }},
                        }}) do
                            local name, call = case[1], case[2]
                            local ok, err = pcall(call)
                            if ok or type(err) ~= "table" or err.kind ~= "cancelled" then
                                failures[#failures + 1] = name .. ": " .. tostring(err)
                            end
                        end
                        pr_failures = table.concat(failures, "; ")
                        pr_done:release()
                    end)
                    makima.api.register_command({{
                        name = "/pr_invalidate", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(assert(child:send(ctx, "first prompt", {{ when = "idle" }})):wait(ctx))
                            pr_done = pr_done_gate:acquire()
                            local result = assert(assert(child:compact(ctx)):wait(ctx))
                            assert(result.status == "cancelled", result.status)
                            pr_done_gate:acquire():release()
                            assert(pr_failures == "", pr_failures)
                            assert(#assert(child:history(ctx)) == 2)
                            assert(child:close(ctx))
                        end,
                    }})
                "#
                ),
                ..Default::default()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_probe",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let (invocations, captured) = flume::unbounded();
        fixture.registry.set_compaction_strategy(CaptureInvocation {
            inner: fixture.registry.compaction_strategy().unwrap(),
            invocations,
        });
        let command = run_command(&fixture._host.command_registry(), "/pr_invalidate", 0, None);
        request_with_command_diagnostics(&fixture.requests, &command, "first turn")
            .await
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        let helper = request_with_command_diagnostics(&fixture.requests, &command, "helper").await;
        assert!(helper.mentions(HELPER_PROMPT));
        bounded(captured.recv_async(), "captured invocation")
            .await
            .unwrap()
            .invalidate_for_test();
        wait_for_gate_drop(&helper, "helper closed by invalidation").await;
        command_result(&fixture, &command).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// A ctx a strategy keeps past its successful compaction no longer reads
/// the compaction's snapshot, records a replacement or forks from it: each
/// raises `{ kind = "cancelled" }`.
#[test]
fn compaction_ctx_kept_past_completion_raises_cancelled() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_kept_compaction_ctx",
            FixtureOptions {
                plugin_source: format!(
                    r#"
                    makima.compaction.register("pr_keeper", function(agent, ctx)
                        pr_kept = {{ agent = agent, ctx = ctx }}
                        assert(agent:replace_history(ctx, {{ {{ role = "user", content = {{ {{ type = "text", text = "{DEFERRED_CHECKPOINT}" }} }} }} }}))
                    end)
                    makima.api.register_command({{
                        name = "/pr_reuse", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(assert(child:send(ctx, "first prompt", {{ when = "idle" }})):wait(ctx))
                            local result = assert(assert(child:compact(ctx)):wait(ctx))
                            assert(result.status == "completed", result.status)
                            local agent, kept = pr_kept.agent, pr_kept.ctx
                            local failures = {{}}
                            for _, case in ipairs({{
                                {{ "history", function() return agent:history(kept) end }},
                                {{ "replace_history", function() return agent:replace_history(kept, {{ {{ role = "user", content = {{ {{ type = "text", text = "late" }} }} }} }}) end }},
                                {{ "fork", function() return agent:fork(kept, {{ temporary = true }}) end }},
                            }}) do
                                local ok, err = pcall(case[2])
                                if ok or type(err) ~= "table" or err.kind ~= "cancelled" then
                                    failures[#failures + 1] = case[1] .. ": " .. tostring(err)
                                end
                            end
                            assert(#failures == 0, table.concat(failures, "; "))
                            assert(child:close(ctx))
                        end,
                    }})
                "#
                ),
                ..Default::default()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_keeper",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let command = run_command(&fixture._host.command_registry(), "/pr_reuse", 0, None);
        request_with_command_diagnostics(&fixture.requests, &command, "first turn")
            .await
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        command_result(&fixture, &command).await;
        shutdown_manager(&fixture.manager).await;
    });
}

const MEASURED_OVER_THRESHOLD: TokenUsage = TokenUsage {
    input: 170_000,
    output: 7,
    cache_creation: 0,
    cache_read: 0,
};

const AGENT_BUSY: &str = AgentApiError::AgentBusy.message();
const EMPTY_HISTORY: &str = AgentApiError::EmptyHistory.message();
const SHOW_TEMPORARY_AGENT: &str = AgentApiError::ShowTemporaryAgent.message();
const UNKNOWN_FORK_OPTION: &str = AgentApiError::UnknownForkOption.message();
const UNKNOWN_SPAWN_OPTION: &str = AgentApiError::UnknownSpawnOption.message();
const DELEGATED_FOCUS: &str = AgentApiError::DelegatedFocus.message();
const DELEGATED_HOST_MUTATION: &str = AgentApiError::DelegatedHostMutation.message();
const DELEGATED_REGISTRATION: &str = AgentApiError::DelegatedRegistration.message();
const FOREIGN_AGENT_REFERENCE: &str = AgentApiError::ForeignAgentReference.message();
const INVOCATION_EXPIRED: &str = AgentApiError::InvocationExpired.message();
const NO_FOCUSED_AGENT: &str = AgentApiError::NoFocusedAgent.message();
const NOT_DESCENDANT_OF_CALLER: &str = AgentApiError::NotDescendantOfCaller.message();
const ORCHESTRATION_CONTEXT_EXPIRED: &str = AgentApiError::OrchestrationContextExpired.message();
const OTHER_RUNTIME: &str = AgentApiError::OtherRuntime.message();
const OUTPUT_SCHEMA_NOT_OBJECT: &str = AgentApiError::OutputSchemaNotObject.message();
const RESTRICTED_MODE_CHANGE: &str = AgentApiError::RestrictedModeChange.message();
const SELF_TURN_WAIT: &str = AgentApiError::SelfTurnWait.message();
const STRUCTURED_OUTPUT_CONFLICT: &str = AgentApiError::StructuredOutputConflict.message();
const TRUSTED_RUN_COMMAND_REQUIRED: &str = AgentApiError::TrustedRunCommandRequired.message();
const TRUSTED_SUBSCRIPTION_REQUIRED: &str = AgentApiError::TrustedSubscriptionRequired.message();
const TRUSTED_TIMER_REQUIRED: &str = AgentApiError::TrustedTimerRequired.message();
const TURN_WAIT_TIMEOUT: &str = AgentApiError::TurnWaitTimeout.message();
const DEFERRED_CHECKPOINT: &str = "deferred checkpoint";
const POST_COMPACTION: &str = "re-read the plan";
const NEXT_PROMPT: &str = "next prompt";
const LAST_PROMPT: &str = "last prompt";

fn checkpoint_strategy(name: &str) -> String {
    format!(
        r#"
        makima.compaction.register("{name}", function(agent, ctx)
            pr_compactions = (pr_compactions or 0) + 1
            assert(agent:replace_history(ctx, {{ {{ role = "user", content = {{ {{ type = "text", text = "{DEFERRED_CHECKPOINT}" }} }} }} }}))
        end)
        "#
    )
}

fn texts(request: &CapturedRequest) -> Vec<&str> {
    request
        .messages
        .iter()
        .map(|message| message.first_text_content().unwrap_or_default())
        .collect()
}

#[track_caller]
fn assert_request_inputs(invocation: &CompactionInvocation, request: &CapturedRequest) {
    let inputs = invocation.request_inputs().unwrap();
    assert_eq!(inputs.system, request.system);
    assert_eq!(inputs.schemas, request.tools);
    assert_eq!(inputs.model.spec(), request.model);
    assert_eq!(inputs.options, request.options);
}

/// A child whose final reply crosses the threshold returns that reply from
/// `AgentTurn:wait`. Its next turn compacts first, with the post-compaction
/// instructions and no continue message, then sends its input; one
/// `CompactionDone` per compaction. The deferred and the idle compaction
/// both carry the request inputs the next turn then sends.
#[test]
fn deferred_compaction_keeps_final_answer_and_runs_before_next_input() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_deferred_compaction",
            FixtureOptions {
                post_compaction: Some(POST_COMPACTION),
                plugin_source: format!(
                    r#"
                    {strategy}
                    makima.api.register_command({{
                        name = "/pr_deferred", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            local first = assert(assert(child:send(ctx, "first prompt", {{ when = "idle" }})):wait(ctx))
                            assert(first.status == "completed" and first.text == "{FIRST_REPLY}", first.text)
                            assert(pr_compactions == nil)
                            local second = assert(assert(child:send(ctx, "{NEXT_PROMPT}", {{ when = "idle" }})):wait(ctx))
                            assert(second.status == "completed" and second.text == "{SECOND_REPLY}", second.status)
                            assert(pr_compactions == 1)
                            local idle = assert(assert(child:compact(ctx)):wait(ctx))
                            assert(idle.status == "completed", tostring(idle.error))
                            assert(assert(assert(child:send(ctx, "{LAST_PROMPT}", {{ when = "idle" }})):wait(ctx)).status == "completed")
                            assert(child:close(ctx))
                        end,
                    }})
                "#,
                    strategy = checkpoint_strategy("pr_checkpoint")
                ),
                ..Default::default()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_checkpoint",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap()
            .agent_id;
        let events = fixture.manager.actor(child).unwrap().subscribe_events();
        let (invocations, captured) = flume::unbounded();
        fixture.registry.set_compaction_strategy(CaptureInvocation {
            inner: fixture.registry.compaction_strategy().unwrap(),
            invocations,
        });
        let command = run_command(&fixture._host.command_registry(), "/pr_deferred", 0, None);
        let first = request_with_command_diagnostics(&fixture.requests, &command, "first").await;
        let mut reply = common::canned_reply(FIRST_REPLY);
        reply.usage = MEASURED_OVER_THRESHOLD;
        first.reply.send(reply).unwrap();

        let next = request_with_command_diagnostics(&fixture.requests, &command, "next").await;
        assert_eq!(
            texts(&next),
            [DEFERRED_CHECKPOINT, POST_COMPACTION, NEXT_PROMPT]
        );
        assert_request_inputs(&captured.try_recv().unwrap(), &next);
        next.reply.send(common::canned_reply(SECOND_REPLY)).unwrap();

        let last = request_with_command_diagnostics(&fixture.requests, &command, "last").await;
        assert_eq!(
            texts(&last),
            [DEFERRED_CHECKPOINT, POST_COMPACTION, LAST_PROMPT]
        );
        assert_request_inputs(&captured.try_recv().unwrap(), &last);
        last.reply.send(common::canned_reply(THIRD_REPLY)).unwrap();
        command_result(&fixture, &command).await;
        let settled: Vec<_> = events
            .try_iter()
            .filter_map(|event| match event {
                ActorEvent::CompactionDone { status, .. } => Some(status),
                _ => None,
            })
            .collect();
        assert_eq!(settled, [CompactionStatus::Completed; 2]);
        shutdown_manager(&fixture.manager).await;
    });
}

/// A managed turn waiting on its child's compaction lends its permit, so
/// the compaction runs under a one-permit limit.
#[test]
fn compaction_wait_lends_managed_permit() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_compaction_wait_lends",
            FixtureOptions {
                plugin_source: checkpoint_strategy("pr_lend"),
                ..FixtureOptions::one_permit()
            },
            r#"
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_lend",
            }))
            assert(assert(child:send(ctx, "first prompt", { when = "idle" })):wait(ctx))
            local done = assert(assert(child:compact(ctx)):wait(ctx))
            assert(done.status == "completed", tostring(done.error))
            assert(pr_compactions == 1)
            assert(child:close(ctx))
            "#,
        );
        fixture
            .request()
            .await
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

const FORK_STRATEGY: &str = "pr_attachment_fork";
const FORK_PROMPT: &str = "call the parent attachment";
const FORK_HANDOFF: &str = "attachment handoff";
const FORK_SEED_QUESTION: &str = "seeded attachment question";
const FORK_SEED_ANSWER: &str = "seeded attachment answer";

/// An idle compaction assembles its request under its lease, so a fork its
/// strategy makes carries the root's attachment under the same id and the
/// fork's call reaches it.
#[test]
fn fork_calls_parent_attachment() {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(registry.clone()).unwrap();
        host.load_source("attachment_owner", ATTACHMENT_LUA)
            .unwrap();
        host.load_source(
            "attachment_fork",
            &format!(
                r#"
                makima.compaction.register("{FORK_STRATEGY}", function(agent, ctx)
                    local fork = assert(agent:fork(ctx, {{ temporary = true }}))
                    local result = assert(assert(fork:send(ctx, "{FORK_PROMPT}", {{ when = "idle" }})):wait(ctx))
                    assert(agent:replace_history(ctx, {{ {{ role = "user", content = {{ {{ type = "text", text = result.text }} }} }} }}))
                end)
            "#
            ),
        )
        .unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, _events, _cancel) =
            common::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        let config = common::effective_config(&context)
            .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()))
            .with_compaction(Some(FORK_STRATEGY.into()));
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        manager.enable_tool_attachments();
        let root = manager
            .create_root_with_config(
                Some(config),
                vec![
                    Message::user(FORK_SEED_QUESTION.into()),
                    common::canned_reply(FORK_SEED_ANSWER).message,
                ],
                None,
                |_| {
                    Ok::<_, String>(
                        Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                    )
                },
            )
            .await
            .unwrap();
        let target = common::install_root(&host, root.clone(), context);
        assert_eq!(
            bounded(
                run_command(&host.command_registry(), "/attachment", 0, Some(target)).recv_async(),
                "attach"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let compacted = root.actor().unwrap().push_compact(1, None).unwrap();
        let request = || bounded(requests.recv_async(), "fork provider request");
        let first = request().await.unwrap();
        assert!(first.mentions(FORK_PROMPT));
        assert!(common::tool_names(&first.tools).contains(&ATTACHED_TOOL.to_owned()));
        first
            .reply
            .send(common::canned_tool_use(ATTACHED_TOOL, json!({})))
            .unwrap();
        let answered = request().await.unwrap();
        let (output, error) = last_attachment_output(&answered);
        assert!(!error, "{output}");
        answered
            .reply
            .send(common::canned_reply(FORK_HANDOFF))
            .unwrap();
        assert_eq!(
            bounded(compacted.wait(), "attachment fork compaction")
                .await
                .status(),
            CompactionStatus::Completed
        );
        shutdown_manager(&manager).await;
    });
}

const BTW_QUESTION: &str = "side question";
const BTW_ANSWER: &str = "side answer";

/// `/btw` sends what the agent's next request would: the attached tool and
/// the tool results coalesced, with the lineage counting the coalesced
/// messages the last request sent.
#[test]
fn btw_sends_the_next_request_with_attachments() {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(registry.clone()).unwrap();
        host.load_source("attachment_owner", ATTACHMENT_LUA)
            .unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, _events, _cancel) =
            common::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        let config = common::effective_config(&context)
            .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()));
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        manager.enable_tool_attachments();
        let tool_use = |id: &str| ContentBlock::ToolUse {
            id: id.into(),
            name: NESTING_TOOL.into(),
            input: json!({}),
            thought_signature: None,
        };
        let tool_result = |id: &str| Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: id.into(),
                content: FIRST_REPLY.into(),
                is_error: false,
            }],
            ..Default::default()
        };
        let seed = vec![
            Message::user(SEED.into()),
            Message {
                role: Role::Assistant,
                content: vec![tool_use("a"), tool_use("b")],
                ..Default::default()
            },
            tool_result("a"),
            tool_result("b"),
            common::canned_reply(SECOND_REPLY).message,
        ];
        let root = manager
            .create_root_with_config(Some(config), seed, None, |_| {
                Ok::<_, String>(
                    Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                )
            })
            .await
            .unwrap();
        let target = common::install_root(&host, root.clone(), context);
        assert_eq!(
            bounded(
                run_command(&host.command_registry(), "/attachment", 0, Some(target)).recv_async(),
                "attach"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let ticket = root
            .actor()
            .unwrap()
            .submit(
                AgentInput::new(NEXT_PROMPT.into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let normal = bounded(requests.recv_async(), "normal request")
            .await
            .unwrap();
        assert!(common::tool_names(&normal.tools).contains(&ATTACHED_TOOL.to_owned()));
        normal
            .reply
            .send(common::canned_reply(FINAL_REPLY))
            .unwrap();
        assert!(matches!(
            bounded(ticket.wait(), "normal turn").await,
            TurnOutcome::Completed { .. }
        ));
        let answer = root
            .ask_isolated(BTW_QUESTION.into(), Vec::new(), CancelToken::none())
            .unwrap();
        let btw = bounded(requests.recv_async(), "btw request").await.unwrap();
        assert_eq!(btw.tools, normal.tools);
        assert_eq!(btw.system, normal.system);
        assert_eq!(btw.options, normal.options);
        assert!(btw.messages.starts_with(&normal.messages));
        assert_eq!(btw.previous.as_ref().unwrap().shared, normal.messages.len());
        btw.reply.send(common::canned_reply(BTW_ANSWER)).unwrap();
        assert!(
            bounded(
                makima_agent::agent::isolated_turn::collect_answer(answer),
                "btw answer"
            )
            .await
            .is_ok()
        );
        shutdown_manager(&manager).await;
    });
}

const LIVE_FORK_TOOL: &str = "attachment_fork_now";
const LIVE_FORK_REPLY: &str = "forked";

/// A fork made from the root's own running turn assembles under that turn,
/// so its first request carries the root's attachment like the root's.
#[test]
fn fork_from_running_turn_carries_attachment() {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(registry.clone()).unwrap();
        host.load_source(
            "attachment_owner",
            &format!(
                r#"{ATTACHMENT_LUA}
                makima.api.register_tool({{
                    name = "{LIVE_FORK_TOOL}", description = "Forks the agent from its own turn",
                    schema = {{ type = "object", properties = {{}} }},
                    handler = function(_, ctx)
                        local fork = assert(assert(ctx:agent()):fork(ctx, {{ temporary = true }}))
                        local result = assert(assert(fork:send(ctx, "{FORK_PROMPT}", {{ when = "idle" }})):wait(ctx))
                        return result.text
                    end,
                }})
            "#
            ),
        )
        .unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, _events, _cancel) =
            common::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        let config = common::effective_config(&context)
            .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()));
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        manager.enable_tool_attachments();
        let root = manager
            .create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<_, String>(
                    Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                )
            })
            .await
            .unwrap();
        let target = common::install_root(&host, root.clone(), context);
        assert_eq!(
            bounded(
                run_command(&host.command_registry(), "/attachment", 0, Some(target)).recv_async(),
                "attach"
            )
            .await
            .unwrap(),
            Ok(())
        );
        let ticket = root
            .actor()
            .unwrap()
            .submit(
                AgentInput::new("probe".into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let request = || bounded(requests.recv_async(), "live fork request");
        let first = request().await.unwrap();
        assert!(common::tool_names(&first.tools).contains(&ATTACHED_TOOL.to_owned()));
        first
            .reply
            .send(common::canned_tool_use(LIVE_FORK_TOOL, json!({})))
            .unwrap();
        let fork = request().await.unwrap();
        assert!(fork.mentions(FORK_PROMPT));
        assert_eq!(fork.tools, first.tools);
        fork.reply
            .send(common::canned_reply(LIVE_FORK_REPLY))
            .unwrap();
        request()
            .await
            .unwrap()
            .reply
            .send(common::canned_reply(FORK_HANDOFF))
            .unwrap();
        assert!(matches!(
            bounded(ticket.wait(), "live fork turn").await,
            TurnOutcome::Completed { .. }
        ));
        shutdown_manager(&manager).await;
    });
}

const CACHE_MODEL_SPEC: &str = "pr_cache/model";
/// Leaves the handoff room `instruct` checks for on top of the fixture history.
const CACHE_CONTEXT_WINDOW: u32 = 32_000;
const CACHE_MAX_OUTPUT: u32 = 4_096;
const CACHE_THINKING_BUDGET: u32 = 2_048;
/// A context size over the threshold `CACHE_CONTEXT_WINDOW` leaves.
const CACHE_MEASURED_OVER: u32 = 21_000;
const CACHE_MEASURED_SMALL: u32 = 100;
const CACHE_CAPTURE_DIR: &str = "/pr_cache_requests";
const CACHE_COMMAND: &str = "/pr_cache";
const CACHE_TWO_TOOLS_MODE: &str = "pr_two_tools";
const CACHE_TOOLS: [&str; 3] = ["pr_alpha", "pr_beta", "pr_gamma"];
const CACHE_FILLER: &str = "The quick brown fox jumps over the lazy dog. ";
const REPLACED_QUESTION: &str = "replaced question";

#[derive(Debug, Clone, Copy)]
enum CachePath {
    InTurn,
    Idle,
    Deferred,
}

#[derive(Debug, Clone, Copy)]
enum CacheRetry {
    None,
    RejectedTool,
    Nudge,
    /// Two rejected tool calls with a nudge between them: every retry
    /// limit used up, in a mixed order.
    Mixed,
}

#[derive(Debug, Clone, Copy)]
enum CacheChange {
    None,
    ToolsChanged,
    HistoryReplaced,
}

/// A Lua provider that saves every raw request it streams and answers from
/// a script, and a command that grows a child with three tools and thinking
/// on to about [`common::CACHE_FIXTURE_HISTORY_TOKENS`], then compacts it
/// with the bundled `instruct` on {path}.
fn cache_fixture(path: CachePath, retry: CacheRetry, change: CacheChange) -> String {
    let filler_repeats = common::CACHE_FIXTURE_HISTORY_TOKENS as usize * 4 / CACHE_FILLER.len() + 1;
    let [alpha, beta, gamma] = CACHE_TOOLS;
    format!(
        r#"
        local prompts = require("compaction.prompts")
        local HANDOFF = table.concat(prompts.required_headings, "\n- noted\n") .. "\n- noted"
        local FIXTURE = string.rep("{CACHE_FILLER}", {filler_repeats})
        local OVER, SMALL = {CACHE_MEASURED_OVER}, {CACHE_MEASURED_SMALL}
        local requests = 0
        local replies = {{}}
        local function reply(content, stop, input)
            return {{
                message = {{ role = "assistant", content = content }},
                usage = {{ input_tokens = input, output_tokens = 40 }},
                stop_reason = stop,
            }}
        end
        local function thought()
            return {{ type = "thinking", thinking = "weighing the next step", signature = "sig" }}
        end
        local function text(value, input)
            return reply({{ thought(), {{ type = "text", text = value }} }}, "end_turn", input)
        end
        local function call(id, name, input)
            return reply({{ thought(), {{ type = "tool_use", id = id, name = name, input = {{ path = "src/lib.rs" }} }} }}, "tool_use", input)
        end
        local function script(...)
            for _, scripted in ipairs({{ ... }}) do
                table.insert(replies, scripted)
            end
        end
        makima.api.register_provider({{
            id = "pr_cache", display_name = "Cache fixture",
            models = {{ {{ id = "model", context_window = {CACHE_CONTEXT_WINDOW}, max_output_tokens = {CACHE_MAX_OUTPUT}, supports_thinking = true, tier = "strong" }} }},
            prepare = function()
                return {{ stream = function(_, request)
                    requests = requests + 1
                    assert(makima.fs.mkdir("{CACHE_CAPTURE_DIR}", {{ parents = true }}))
                    assert(makima.fs.write(string.format("{CACHE_CAPTURE_DIR}/%03d.json", requests), assert(makima.json.encode(request))))
                    return assert(table.remove(replies, 1), "unscripted request")
                end }}
            end,
        }})
        local function tool(description)
            return {{
                description = description,
                input_schema = {{ type = "object", properties = {{ path = {{ type = "string", description = "File path" }} }} }},
                handler = function() return description .. " done" end,
            }}
        end
        local TOOLS = {{ {alpha} = tool("read a file"), {beta} = tool("list a directory"), {gamma} = tool("search the code") }}
        local FORK = ({{
            None = {{ text(HANDOFF, SMALL) }},
            RejectedTool = {{ call("f1", "{beta}", SMALL), text(HANDOFF, SMALL) }},
            Nudge = {{ text("not a handoff yet", SMALL), text(HANDOFF, SMALL) }},
            Mixed = {{
                call("f1", "{beta}", SMALL), text("not a handoff yet", SMALL),
                call("f2", "{gamma}", SMALL), text("still not a handoff", SMALL),
                text(HANDOFF, SMALL),
            }},
        }})["{retry:?}"]
        local function completed(turn, ctx)
            local result = assert(turn:wait(ctx))
            assert(result.status == "completed", result.error and result.error.message)
        end
        makima.api.register_command({{
            name = "{CACHE_COMMAND}", tui_only = false,
            handler = function(_, ctx)
                local parent = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, local_tools = TOOLS, compaction = "instruct",
                }}))
                script(text("warmed up", SMALL))
                completed(assert(parent:send(ctx, "warm up", {{ when = "idle" }})), ctx)
                local path = "{path:?}"
                if path == "InTurn" then
                    script(call("p1", "{alpha}", OVER))
                    script(table.unpack(FORK))
                    script(text("continued", SMALL))
                    completed(assert(parent:send(ctx, FIXTURE, {{ when = "idle" }})), ctx)
                else
                    script(text("first answer", OVER))
                    completed(assert(parent:send(ctx, FIXTURE, {{ when = "idle" }})), ctx)
                    local change = "{change:?}"
                    if change == "ToolsChanged" then
                        assert(parent:set_mode(ctx, "{CACHE_TWO_TOOLS_MODE}"))
                    elseif change == "HistoryReplaced" then
                        assert(parent:replace_history(ctx, {{
                            {{ role = "user", content = {{ {{ type = "text", text = "{REPLACED_QUESTION}" }} }} }},
                            {{ role = "assistant", content = {{ {{ type = "text", text = "replaced answer" }} }} }},
                        }}))
                    end
                    script(table.unpack(FORK))
                    if path == "Idle" then
                        local done = assert(assert(parent:compact(ctx)):wait(ctx))
                        assert(done.status == "completed", tostring(done.error))
                    else
                        script(text("next answer", SMALL))
                        completed(assert(parent:send(ctx, "next prompt", {{ when = "idle" }})), ctx)
                    end
                end
                local history = assert(parent:history(ctx))
                assert(history[2].content[1].text == HANDOFF, "the handoff is installed")
                assert(#replies == 0, "every scripted reply was requested")
                assert(parent:close(ctx))
            end,
        }})
        "#
    )
}

/// Every request the fixture's Lua provider received, final attempts only,
/// as `(agent_id, request)` in the order the operations started.
fn run_cache_fixture(source: String) -> Vec<(String, Value)> {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_cache_fixture",
            FixtureOptions {
                plugin_source: source,
                bundled_compaction: true,
                lua_provider: Some(CACHE_MODEL_SPEC),
                thinking: ThinkingConfig::Budget(CACHE_THINKING_BUDGET),
                modes: vec![makima_agent::ModeDefSpec {
                    name: CACHE_TWO_TOOLS_MODE.into(),
                    tools: Some(CACHE_TOOLS[..2].iter().map(|&tool| tool.into()).collect()),
                    ..Default::default()
                }],
                ..Default::default()
            },
            "",
        );
        root_settled(&fixture).await;
        let command = run_command(&fixture._host.command_registry(), CACHE_COMMAND, 0, None);
        assert_eq!(
            bounded(command.recv_async(), "cache fixture command")
                .await
                .unwrap(),
            Ok(())
        );
        let mut files: Vec<_> = fixture
            .fs
            .files()
            .into_iter()
            .filter(|(path, _)| path.starts_with(CACHE_CAPTURE_DIR))
            .collect();
        files.sort();
        shutdown_manager(&fixture.manager).await;
        common::final_attempts(
            files
                .into_iter()
                .map(|(_, bytes)| serde_json::from_slice(&bytes).unwrap())
                .collect(),
        )
        .into_iter()
        .map(|request| (common::capture_identity(&request).0, request))
        .collect()
    })
}

/// The parent's last request before the compaction forked it, the baseline
/// every path compacts after, and the requests of the fork, in order. An
/// earlier, distinct parent request precedes the baseline, so only the
/// last one can be its prefix.
fn split_cache_requests(requests: Vec<(String, Value)>) -> (Value, Vec<Value>) {
    let parent = requests[0].0.clone();
    let mut forks = requests
        .iter()
        .filter(|(agent, _)| *agent != parent)
        .map(|(agent, _)| agent.clone());
    let fork = forks.next().expect("the compaction forked the parent");
    assert!(forks.all(|other| other == fork), "one fork");
    let first_fork = requests
        .iter()
        .position(|(agent, _)| *agent == fork)
        .unwrap();
    let [.., earlier, baseline] = &requests[..first_fork] else {
        panic!("an earlier parent request precedes the baseline");
    };
    assert_ne!(
        common::cache_view(&earlier.1),
        common::cache_view(&baseline.1)
    );
    let baseline = baseline.1.clone();
    let fork_requests = requests
        .into_iter()
        .filter(|(agent, _)| *agent == fork)
        .map(|(_, request)| request)
        .collect();
    (baseline, fork_requests)
}

fn request_tool_names(request: &Value) -> Vec<String> {
    let mut names = common::tool_names(&request["tools"]);
    names.sort();
    names
}

/// On every path the parent's last request before the compaction is an
/// exact prefix of the bundled `instruct` request in cache view, and covers
/// at least [`common::MIN_CACHED_PREFIX_RATIO`] of it; each retry, after a
/// rejected tool call or a nudge, extends the previous `instruct` request
/// the same way.
#[test_case::test_case(CachePath::InTurn, CacheRetry::None ; "in_turn")]
#[test_case::test_case(CachePath::Idle, CacheRetry::None ; "idle")]
#[test_case::test_case(CachePath::Deferred, CacheRetry::None ; "deferred")]
#[test_case::test_case(CachePath::InTurn, CacheRetry::RejectedTool ; "in_turn_retry_after_rejected_tool")]
#[test_case::test_case(CachePath::Idle, CacheRetry::RejectedTool ; "idle_retry_after_rejected_tool")]
#[test_case::test_case(CachePath::Deferred, CacheRetry::RejectedTool ; "deferred_retry_after_rejected_tool")]
#[test_case::test_case(CachePath::InTurn, CacheRetry::Nudge ; "in_turn_retry_after_nudge")]
#[test_case::test_case(CachePath::Idle, CacheRetry::Nudge ; "idle_retry_after_nudge")]
#[test_case::test_case(CachePath::Deferred, CacheRetry::Nudge ; "deferred_retry_after_nudge")]
#[test_case::test_case(CachePath::InTurn, CacheRetry::Mixed ; "in_turn_mixed_retries")]
#[test_case::test_case(CachePath::Idle, CacheRetry::Mixed ; "idle_mixed_retries")]
#[test_case::test_case(CachePath::Deferred, CacheRetry::Mixed ; "deferred_mixed_retries")]
fn instruct_request_reuses_parent_prefix(path: CachePath, retry: CacheRetry) {
    let (baseline, forks) = split_cache_requests(run_cache_fixture(cache_fixture(
        path,
        retry,
        CacheChange::None,
    )));
    let shared: Vec<Message> = serde_json::from_value(baseline["messages"].clone()).unwrap();
    let tokens = f64::from(makima_providers::tokens::estimate_message_tokens(&shared));
    let target = f64::from(common::CACHE_FIXTURE_HISTORY_TOKENS);
    assert!(
        (tokens - target).abs() <= target * common::CACHE_FIXTURE_TOLERANCE,
        "fixture history is {tokens} tokens"
    );
    assert_eq!(request_tool_names(&baseline), CACHE_TOOLS);
    assert!(!baseline["thinking"].is_null() && baseline["thinking"] != json!("off"));
    let expected_forks = match retry {
        CacheRetry::None => 1,
        CacheRetry::RejectedTool | CacheRetry::Nudge => 2,
        CacheRetry::Mixed => 5,
    };
    assert_eq!(forks.len(), expected_forks);
    let mut previous = common::cache_view(&baseline);
    for request in &forks {
        let view = common::cache_view(request);
        assert!(
            view.starts_with(&previous),
            "{path:?}/{retry:?}: the previous request is not a prefix after {} of {} bytes",
            common::common_prefix_len(&previous, &view),
            previous.len()
        );
        let ratio = common::cached_prefix_ratio(&previous, &view);
        assert!(
            ratio >= common::MIN_CACHED_PREFIX_RATIO,
            "{path:?}/{retry:?}: cached prefix ratio {ratio:.4}"
        );
        previous = view;
    }
}

/// When the tools or the history changed since the parent's last request,
/// `instruct` sends what the parent's next request would: its current
/// tools and history, so that request is no longer a prefix.
#[test_case::test_case(CacheChange::ToolsChanged ; "instruct_uses_current_inputs_after_tools_changed")]
#[test_case::test_case(CacheChange::HistoryReplaced ; "instruct_uses_current_history_after_replace_history")]
fn instruct_uses_current_request_after_change(change: CacheChange) {
    let (baseline, forks) = split_cache_requests(run_cache_fixture(cache_fixture(
        CachePath::Idle,
        CacheRetry::None,
        change,
    )));
    let [fork] = forks.as_slice() else {
        panic!("one instruct request, got {}", forks.len())
    };
    assert!(!common::cache_view(fork).starts_with(&common::cache_view(&baseline)));
    let messages: Vec<Message> = serde_json::from_value(fork["messages"].clone()).unwrap();
    let first = messages[0].first_text_content().unwrap();
    match change {
        CacheChange::ToolsChanged => {
            assert_eq!(request_tool_names(fork), CACHE_TOOLS[..2]);
            assert_eq!(baseline["messages"][0], fork["messages"][0]);
        }
        CacheChange::HistoryReplaced => {
            assert_eq!(request_tool_names(fork), CACHE_TOOLS);
            assert_eq!(first, REPLACED_QUESTION);
        }
        CacheChange::None => unreachable!(),
    }
}

/// The view catches a change to any fixed field or to one shared message:
/// the parent's request is then no longer a prefix of the changed one.
#[test]
fn cache_view_detects_changed_fixed_field_and_message() {
    let parent = json!({
        "tools": [{ "name": "pr_alpha", "description": "read a file", "input_schema": {} }],
        "system": "system prompt",
        "model": { "id": "model", "context_window": CACHE_CONTEXT_WINDOW },
        "thinking": CACHE_THINKING_BUDGET,
        "fast": false,
        "messages": [
            { "role": "user", "content": [{ "type": "text", "text": "question" }] },
            { "role": "assistant", "content": [{ "type": "text", "text": "answer" }] },
        ],
        "invocation": { "agent_id": "parent", "operation_id": "1", "attempt": 0 },
    });
    let mut extended = parent.clone();
    extended["invocation"] = json!({ "agent_id": "fork", "operation_id": "2", "attempt": 0 });
    extended["messages"]
        .as_array_mut()
        .unwrap()
        .push(json!({ "role": "user", "content": [{ "type": "text", "text": "handoff" }] }));
    let parent_view = common::cache_view(&parent);
    assert!(common::cache_view(&extended).starts_with(&parent_view));
    let changes: [(&str, Value); 6] = [
        ("/tools/0/description", json!("read two files")),
        ("/system", json!("another system prompt")),
        ("/model/context_window", json!(CACHE_CONTEXT_WINDOW + 1)),
        ("/thinking", json!("off")),
        ("/fast", json!(true)),
        ("/messages/0/content/0/text", json!("another question")),
    ];
    for (pointer, value) in changes {
        let mut changed = extended.clone();
        *changed.pointer_mut(pointer).unwrap() = value;
        let view = common::cache_view(&changed);
        assert!(
            common::common_prefix_len(&parent_view, &view) < parent_view.len(),
            "{pointer} changed without changing the view"
        );
    }
    let mut new_field = extended;
    new_field["seed"] = json!(7);
    assert!(!common::cache_view(&new_field).starts_with(&parent_view));
}

const SUMMARY_SYSTEM_PREFIX: &str =
    "You are a helpful AI assistant tasked with summarizing conversations.";
const SUMMARY_USER_PREFIX: &str =
    "Provide a detailed summary for continuing our conversation above.";
const INSTRUCT_PREFIX: &str = "Stop working on the task.";
const TOOL_REJECTION: &str = "Tool calls are disabled while you write the handoff note. Do not call tools; reply with the handoff note only.";
const CHECKPOINT_QUESTION: &str = "What did we do so far?";
const HANDOFF: &str = "## Goal\n- g\n## Constraints & Preferences\n- c\n## Progress\n- p\n## Key Decisions\n- k\n## Relevant Files\n- f\n## Next Steps\n1. n";
const SUMMARY_TEXT: &str = "the bundled summary";
const FINAL_REPLY: &str = "final reply after compaction";
const MISSING_TOOL: &str = "pr_missing_tool";

fn thinking_reply(text: &str, usage: TokenUsage) -> StreamResponse {
    let mut reply = common::canned_reply(text);
    reply.message.content.insert(
        0,
        ContentBlock::Thinking {
            thinking: "private reasoning".into(),
            signature: Some("sig".into()),
        },
    );
    reply.usage = usage;
    reply
}

fn usage(input: u32) -> TokenUsage {
    TokenUsage {
        input,
        ..TokenUsage::default()
    }
}

fn overflow() -> AgentError {
    AgentError::Api {
        status: 400,
        message: OVERFLOW_ERROR.into(),
        retry_after: None,
        overflow: true,
        retry: None,
    }
}

#[track_caller]
fn assert_summary_request(request: &CapturedRequest, rounds: &[&str]) {
    assert_eq!(request.purpose, InvocationPurpose::Compaction);
    assert!(request.system.starts_with(SUMMARY_SYSTEM_PREFIX));
    assert_eq!(request.tools, json!([]));
    assert!(
        request
            .messages
            .iter()
            .flat_map(|message| &message.content)
            .all(|block| !block.is_thinking()),
        "thinking is stripped"
    );
    let texts = texts(request);
    let (prompt, history) = texts.split_last().unwrap();
    assert_eq!(history, rounds);
    assert!(prompt.starts_with(SUMMARY_USER_PREFIX));
    assert!(prompt.ends_with(&format!("Additional instructions:\n{COMPACT_INSTRUCTIONS}")));
}

#[derive(Debug, Clone, Copy)]
enum SummaryPath {
    Idle,
    InTurn,
}

/// A limit the graph is already at when the child compacts.
#[derive(Debug, Clone, Copy)]
enum SaturatedLimit {
    /// One turn runs at a time.
    Concurrency,
    /// The root and the child hold every active-agent slot.
    ActiveAgents,
    /// The child sits at the deepest allowed nesting.
    Depth,
}

impl SaturatedLimit {
    fn limits(self) -> AgentLimits {
        match self {
            Self::Concurrency => FixtureOptions::one_permit().limits,
            Self::ActiveAgents => AgentLimits {
                max_active_agents: 2,
                ..Default::default()
            },
            Self::Depth => AgentLimits {
                max_agent_depth: 1,
                ..Default::default()
            },
        }
    }
}

/// The bundled `summary` compacts whatever limit the graph is at, idle and
/// inside a turn, since its helper is part of the compaction's work: it
/// sends the summary system prompt, no tools and the history without
/// thinking, retries with the oldest round dropped when the provider finds
/// the request too long, and installs the two-message checkpoint. The idle
/// child's strategy is unknown, so it falls back to `summary` with one
/// warning.
#[test_case::test_case(SummaryPath::Idle, SaturatedLimit::Concurrency ; "bundled_summary_idle_completes_with_one_permit_after_overflow_retry")]
#[test_case::test_case(SummaryPath::InTurn, SaturatedLimit::Concurrency ; "bundled_summary_in_turn_completes_with_one_permit")]
#[test_case::test_case(SummaryPath::Idle, SaturatedLimit::ActiveAgents ; "bundled_summary_idle_completes_with_active_agents_full")]
#[test_case::test_case(SummaryPath::InTurn, SaturatedLimit::ActiveAgents ; "bundled_summary_in_turn_completes_with_active_agents_full")]
#[test_case::test_case(SummaryPath::Idle, SaturatedLimit::Depth ; "bundled_summary_idle_completes_at_depth_limit")]
#[test_case::test_case(SummaryPath::InTurn, SaturatedLimit::Depth ; "bundled_summary_in_turn_completes_at_depth_limit")]
fn bundled_summary_compacts_under_saturated_limits(path: SummaryPath, limit: SaturatedLimit) {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_bundled_summary",
            FixtureOptions {
                bundled_compaction: true,
                compaction: matches!(path, SummaryPath::Idle).then_some(MISSING_STRATEGY),
                post_compaction: Some(POST_COMPACTION),
                plugin_source: format!(
                    r#"
                    pr_warnings = 0
                    makima.set_notify_handler(function(message)
                        if message:find("{UNKNOWN_STRATEGY_ERROR}", 1, true) then
                            pr_warnings = pr_warnings + 1
                        end
                    end)
                    "#
                ),
                limits: limit.limits(),
                ..Default::default()
            },
            &format!(
                r#"
                local path = "{path:?}"
                local child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true,
                    compaction = path == "InTurn" and "summary" or nil,
                }}))
                local function ask(prompt)
                    local result = assert(assert(child:send(ctx, prompt, {{ when = "idle" }})):wait(ctx))
                    assert(result.status == "completed", result.error and result.error.message)
                    return result
                end
                if path == "Idle" then
                    ask("{SEED}")
                    ask("{NEXT_PROMPT}")
                    local done = assert(assert(child:compact(ctx, {{ instructions = "{COMPACT_INSTRUCTIONS}" }})):wait(ctx))
                    assert(done.status == "completed", tostring(done.error))
                    assert(pr_warnings == 1, pr_warnings)
                else
                    assert(ask("{SEED}").text == "{FINAL_REPLY}")
                end
                local history = assert(child:history(ctx))
                assert(history[1].content[1].text == "{CHECKPOINT_QUESTION}", history[1].content[1].text)
                assert(history[2].role == "assistant" and history[2].content[1].text == "{SUMMARY_TEXT}")
                assert(child:close(ctx))
                "#
            ),
        );
        let first = fixture.request().await;
        match path {
            SummaryPath::Idle => {
                first
                    .reply
                    .send(thinking_reply(FIRST_REPLY, usage(1)))
                    .unwrap();
                fixture
                    .request()
                    .await
                    .reply
                    .send(thinking_reply(SECOND_REPLY, usage(1)))
                    .unwrap();
                let rounds = [SEED, FIRST_REPLY, NEXT_PROMPT, SECOND_REPLY];
                let attempt = fixture.request().await;
                assert_summary_request(&attempt, &rounds);
                assert_eq!(attempt.model, first.model);
                attempt.fail.send(overflow()).unwrap();
                let retry = fixture.request().await;
                assert_summary_request(&retry, &rounds[2..]);
                retry
                    .reply
                    .send(common::canned_reply(SUMMARY_TEXT))
                    .unwrap();
            }
            SummaryPath::InTurn => {
                let mut call = common::canned_tool_use(MISSING_TOOL, json!({}));
                call.usage = MEASURED_OVER_THRESHOLD;
                first.reply.send(call).unwrap();
                let summary = fixture.request().await;
                assert!(summary.system.starts_with(SUMMARY_SYSTEM_PREFIX));
                assert_eq!(summary.tools, json!([]));
                assert_eq!(texts(&summary)[0], SEED);
                assert!(
                    texts(&summary)
                        .last()
                        .unwrap()
                        .starts_with(SUMMARY_USER_PREFIX)
                );
                summary
                    .reply
                    .send(common::canned_reply(SUMMARY_TEXT))
                    .unwrap();
                let continued = fixture.request().await;
                let continued_texts = texts(&continued);
                assert_eq!(continued_texts[..2], [CHECKPOINT_QUESTION, SUMMARY_TEXT]);
                assert!(continued_texts[2].starts_with(CONTINUE_AFTER_COMPACT_PREFIX));
                assert!(continued_texts[2].ends_with(POST_COMPACTION));
                continued
                    .reply
                    .send(common::canned_reply(FINAL_REPLY))
                    .unwrap();
            }
        }
        fixture.finish().await;
    });
}

const FIRST_INPUT: u32 = 11;
const FORK_INPUT: u32 = 101;
const SUMMARY_INPUT: u32 = 1_009;

/// The bundled `auto` tries `instruct` first: every fork request carries the
/// agent's exact system prompt and tools, each tool call is answered with
/// the rejection text, and the third call aborts the fork. `auto` then
/// summarizes. The spend of the failed `instruct` and of the summary is
/// charged once to the agent. It runs with every limit at its minimum for
/// this graph: one turn at a time, the child at the deepest nesting, and
/// the root and the child holding every active-agent slot.
#[test]
fn bundled_auto_falls_back_to_summary_after_instruct_aborts() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_bundled_auto",
            FixtureOptions {
                bundled_compaction: true,
                limits: AgentLimits {
                    max_concurrent_agent_turns: 1,
                    max_agent_depth: 1,
                    max_active_agents: 2,
                    ..Default::default()
                },
                ..Default::default()
            },
            &format!(
                r#"
                local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, compaction = "auto" }}))
                assert(assert(assert(child:send(ctx, "{SEED}", {{ when = "idle" }})):wait(ctx)).status == "completed")
                local before = assert(child:status(ctx)).input_tokens
                local done = assert(assert(child:compact(ctx)):wait(ctx))
                assert(done.status == "completed", tostring(done.error))
                local spent = assert(child:status(ctx)).input_tokens - before
                assert(spent == 3 * {FORK_INPUT} + {SUMMARY_INPUT}, spent)
                local history = assert(child:history(ctx))
                assert(history[2].content[1].text == "{SUMMARY_TEXT}")
                assert(child:close(ctx))
                "#
            ),
        );
        let first = fixture.request().await;
        first
            .reply
            .send(thinking_reply(FIRST_REPLY, usage(FIRST_INPUT)))
            .unwrap();
        for attempt in 0..3 {
            let fork = fixture.request().await;
            assert_eq!(fork.system, first.system);
            assert_eq!(fork.tools, first.tools);
            assert_eq!(fork.options, first.options);
            assert_eq!(fork.messages[..first.messages.len()], first.messages[..]);
            let rejections = fork
                .messages
                .iter()
                .flat_map(|message| &message.content)
                .filter(|block| {
                    matches!(block, ContentBlock::ToolResult { content, is_error: true, .. }
                        if content == TOOL_REJECTION)
                })
                .count();
            assert_eq!(rejections, attempt);
            let mut call = common::canned_tool_use(FORK_TOOL_NAME, json!({}));
            call.usage = usage(FORK_INPUT);
            fork.reply.send(call).unwrap();
        }
        let summary = fixture.request().await;
        assert!(
            summary.system.starts_with(SUMMARY_SYSTEM_PREFIX),
            "{:?} {:?}",
            texts(&summary),
            summary.messages.last()
        );
        assert_eq!(summary.tools, json!([]));
        let mut reply = common::canned_reply(SUMMARY_TEXT);
        reply.usage = usage(SUMMARY_INPUT);
        summary.reply.send(reply).unwrap();
        fixture.finish().await;
    });
}

const FORK_TOOL_NAME: &str = "pr_bundled_auto";

/// Cancelling an `auto` compaction while its `instruct` fork waits never
/// starts `summary`: the fork's request is dropped, the handle settles
/// `cancelled` and the history stays.
#[test]
fn auto_cancel_never_starts_summary() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_auto_cancel",
            FixtureOptions {
                bundled_compaction: true,
                plugin_source: r#"
                    makima.api.register_command({
                        name = "/pr_start", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(assert(child:send(ctx, "first prompt", { when = "idle" })):wait(ctx))
                            pr_handle = assert(child:compact(ctx))
                        end,
                    })
                    makima.api.register_command({
                        name = "/pr_cancel", tui_only = false,
                        handler = function(_, ctx)
                            local child = assert(makima.agent.get(ctx, pr_child))
                            assert(child:cancel(ctx))
                            local result = assert(pr_handle:wait(ctx))
                            assert(result.status == "cancelled", result.status)
                            assert(#assert(child:history(ctx)) == 2)
                            assert(child:close(ctx))
                        end,
                    })
                "#
                .into(),
                ..Default::default()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "auto",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let registry = fixture._host.command_registry();
        let start = run_command(&registry, "/pr_start", 0, None);
        request_with_command_diagnostics(&fixture.requests, &start, "first turn")
            .await
            .reply
            .send(common::canned_reply(FIRST_REPLY))
            .unwrap();
        assert_eq!(bounded(start.recv_async(), "start").await.unwrap(), Ok(()));
        let fork = fixture.request().await;
        assert!(texts(&fork).last().unwrap().starts_with(INSTRUCT_PREFIX));
        let cancel = run_command(&registry, "/pr_cancel", 0, None);
        wait_for_gate_drop(&fork, "fork closed with its compaction").await;
        command_result(&fixture, &cancel).await;
        shutdown_manager(&fixture.manager).await;
    });
}

/// A history whose estimate is over the threshold, with room left for the
/// handoff, compacts before the next input; the temporary `instruct` fork
/// seeded with it never compacts itself, so its request reaches the provider
/// with the whole history.
#[test]
fn bundled_instruct_fork_over_threshold_reaches_provider_without_nested_compaction() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_bundled_instruct",
            FixtureOptions {
                bundled_compaction: true,
                ..Default::default()
            },
            &format!(
                r#"
                local child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, compaction = "instruct",
                    messages = {{
                        {{ role = "user", content = {{ {{ type = "text", text = "{SEED} " .. string.rep("filler ", 60500) }} }} }},
                        {{ role = "assistant", content = {{ {{ type = "text", text = "{FIRST_REPLY}" }} }} }},
                    }},
                }}))
                local result = assert(assert(child:send(ctx, "{NEXT_PROMPT}", {{ when = "idle" }})):wait(ctx))
                assert(result.status == "completed" and result.text == "{FINAL_REPLY}", result.status)
                assert(child:close(ctx))
                "#
            ),
        );
        let fork = fixture.request().await;
        let fork_texts = texts(&fork);
        assert_eq!(fork_texts.len(), 3);
        assert!(fork_texts[0].starts_with(SEED));
        assert_eq!(fork_texts[1], FIRST_REPLY);
        assert!(fork_texts[2].starts_with(INSTRUCT_PREFIX));
        fork.reply.send(common::canned_reply(HANDOFF)).unwrap();
        let next = fixture.request().await;
        assert_eq!(texts(&next), [CHECKPOINT_QUESTION, HANDOFF, NEXT_PROMPT]);
        next.reply.send(common::canned_reply(FINAL_REPLY)).unwrap();
        fixture.finish().await;
    });
}

/// The bundled `summary` helper runs with standard options, thinking off and
/// standard speed, on the agent's fast thinking model, and a reply cut by
/// the output limit is the summary: the helper never resends it as prefill
/// to continue.
#[test]
fn bundled_summary_runs_with_standard_options_and_keeps_a_truncated_reply() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_bundled_summary_truncated",
            FixtureOptions {
                bundled_compaction: true,
                ..Default::default()
            },
            &format!(
                r#"
                local child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, compaction = "summary",
                    messages = {{
                        {{ role = "user", content = {{ {{ type = "text", text = "{SEED}" }} }} }},
                        {{ role = "assistant", content = {{ {{ type = "text", text = "{FIRST_REPLY}" }} }} }},
                    }},
                }}))
                assert(child:set_model(ctx, {{ spec = "{FAST_MODEL}", thinking = "low", fast = true }}))
                local done = assert(assert(child:compact(ctx)):wait(ctx))
                assert(done.status == "completed", tostring(done.error))
                local history = assert(child:history(ctx))
                assert(#history == 2 and history[2].content[1].text == "{SUMMARY_TEXT}", makima.json.encode(history))
                assert(child:close(ctx))
                "#
            ),
        );
        let summary = fixture.request().await;
        assert!(summary.system.starts_with(SUMMARY_SYSTEM_PREFIX));
        assert_eq!(summary.model, FAST_MODEL);
        assert_eq!(summary.options, RequestOptions::default());
        let mut truncated = common::canned_reply(SUMMARY_TEXT);
        truncated.stop_reason = Some(StopReason::MaxTokens);
        summary.reply.send(truncated).unwrap();
        fixture.finish().await;
    });
}

const SMALL_WINDOW: u32 = 45_056;
/// Over the 28,672 tokens `instruct`'s reserve leaves [`SMALL_WINDOW`] and
/// under the 36,045 the default 20% buffer leaves it.
const SMALL_WINDOW_MEASURED: u32 = 30_000;
const SMALL_WINDOW_SPEC: &str = "pr_small/model";
const SMALL_WINDOW_COMMAND: &str = "/pr_small_window";

/// The threshold uses the reserve of the strategy the agent selected: on a
/// small window `instruct` compacts a context the configured buffer of
/// `summary` still lets through.
#[test_case::test_case("instruct", true ; "instruct_reserve_compacts_earlier")]
#[test_case::test_case("summary", false ; "summary_keeps_the_configured_buffer")]
fn small_window_threshold_follows_the_selected_strategy(strategy: &str, compacts: bool) {
    let source = format!(
        r#"
        local prompts = require("compaction.prompts")
        local HANDOFF = table.concat(prompts.required_headings, "\n- noted\n") .. "\n- noted"
        local replies = {{}}
        local function text(value, input)
            return {{
                message = {{ role = "assistant", content = {{ {{ type = "text", text = value }} }} }},
                usage = {{ input_tokens = input, output_tokens = 7 }},
                stop_reason = "end_turn",
            }}
        end
        makima.api.register_provider({{
            id = "pr_small", display_name = "Small window",
            models = {{ {{ id = "model", context_window = {SMALL_WINDOW}, max_output_tokens = 4096, tier = "strong" }} }},
            prepare = function()
                return {{ stream = function()
                    return assert(table.remove(replies, 1), "unscripted request")
                end }}
            end,
        }})
        makima.api.register_command({{
            name = "{SMALL_WINDOW_COMMAND}", tui_only = false,
            handler = function(_, ctx)
                local child = assert(makima.agent.spawn(ctx, {{
                    inherit_provider = true, silent = true, tools = {{}}, compaction = "{strategy}",
                }}))
                table.insert(replies, text("{FIRST_REPLY}", {SMALL_WINDOW_MEASURED}))
                if {compacts} then
                    table.insert(replies, text(HANDOFF, 100))
                end
                table.insert(replies, text("{FINAL_REPLY}", 100))
                for _, prompt in ipairs({{ "{SEED}", "{NEXT_PROMPT}" }}) do
                    local result = assert(assert(child:send(ctx, prompt, {{ when = "idle" }})):wait(ctx))
                    assert(result.status == "completed", result.error and result.error.message)
                end
                local history = assert(child:history(ctx))
                assert((history[2].content[1].text == HANDOFF) == {compacts}, makima.json.encode(history))
                assert(#replies == 0, "every scripted reply was requested")
                assert(child:close(ctx))
            end,
        }})
        "#
    );
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_small_window",
            FixtureOptions {
                plugin_source: source,
                bundled_compaction: true,
                lua_provider: Some(SMALL_WINDOW_SPEC),
                ..Default::default()
            },
            "",
        );
        root_settled(&fixture).await;
        let command = run_command(
            &fixture._host.command_registry(),
            SMALL_WINDOW_COMMAND,
            0,
            None,
        );
        command_result(&fixture, &command).await;
        shutdown_manager(&fixture.manager).await;
    });
}
