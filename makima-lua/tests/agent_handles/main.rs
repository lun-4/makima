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
use makima_lua::test_support::UNKNOWN_STRATEGY_ERROR;
use makima_lua::test_support::spawn_host;
use makima_lua::test_support::{EventHandleTestExt, HANG_GUARD, PluginHostTestExt, bounded_at};
use makima_lua::{
    PluginHost, UiAction,
    agent_errors::AgentApiError,
    orchestration::{
        AgentOrchestration, ConfigMutationReserver, OrchestrationServices, TrustedTarget,
        TurnCompletion, TurnCompletionFuture, nonpersistent_config_mutation,
    },
    test_support::{InMemoryFs, run_command},
};
use makima_providers::PreparedProvider;
use makima_providers::{
    AgentError, ContentBlock, Effort, Invocation, InvocationPurpose, Message, Model, ModelTiers,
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
#[path = "../common/mod.rs"]
mod common;

const FIRST_REPLY: &str = "first gated reply";

const SECOND_REPLY: &str = "second gated reply";

const UPDATED_MODEL: &str = "anthropic/claude-opus-4-20250514";

const FAST_MODEL: &str = "anthropic/claude-opus-4-8";

const MODEL_CATALOG_UNAVAILABLE: &str = "host model catalog is unavailable";

const BUNDLED_TASK_INSTRUCTIONS: &str = "admitted bundled task fixture instructions";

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
            smol::Timer::after(HANG_GUARD).await;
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
        poll_until(HANG_GUARD, || request.reply.is_disconnected().then_some(()))
            .await
            .is_some(),
        "{operation} did not complete within {HANG_GUARD:?}"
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
    let settled = poll_until(HANG_GUARD, || {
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
    let report = manager.shutdown(HANG_GUARD).await;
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
        let host = spawn_host(
            Arc::clone(&registry),
            fs.clone(),
            Some(state_dir.path().to_path_buf()),
            Some(Arc::new({
                let prepared_provider = Arc::clone(&prepared_provider);
                move |model| Ok((model, Arc::clone(&prepared_provider.lock().unwrap())))
            })),
        );
        if bundled_compaction {
            host.load_source(
                "compaction",
                include_str!("../../../plugins/compaction/init.lua"),
            )
            .unwrap();
        }
        if bundled_tasks {
            host.load_source(
                "pr5_bundled_task",
                include_str!("../../../plugins/task/init.lua"),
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
            let providers = host
                .provider_registry(Timeouts::default(), ModelTiers::default())
                .unwrap();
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
                    smol::Timer::after(HANG_GUARD).await;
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
                smol::Timer::after(HANG_GUARD).await;
                panic!("Lua handler never completed")
            },
        )
        .await;
        assert_eq!(result, Ok(()));
        let outcome = bounded_at("root turn settlement", self.root_ticket.wait()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        let drained = bounded_at("graph quiescence", self.manager.drain_graph_for_test())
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

const OVERFLOW_ERROR: &str = "prompt is too long";

const SEED: &str = "seeded question";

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

fn last_attachment_output(request: &CapturedRequest) -> (&str, bool) {
    match request.messages.last().unwrap().content.last().unwrap() {
        ContentBlock::ToolResult {
            content, is_error, ..
        } => (content, *is_error),
        block => panic!("expected a tool result: {block:?}"),
    }
}

async fn command_result(fixture: &Fixture, command: &flume::Receiver<Result<(), String>>) {
    assert_eq!(
        bounded_at("command completion", command.recv_async())
            .await
            .unwrap(),
        Ok(())
    );
    assert!(fixture.requests.is_empty(), "unexpected provider request");
}

async fn root_settled(fixture: &Fixture) {
    assert_eq!(
        bounded_at("root completion", fixture.completed.recv_async())
            .await
            .unwrap(),
        Ok(())
    );
    bounded_at("root settlement", fixture.root_ticket.wait()).await;
}

const HELPER_PROMPT: &str = "helper prompt";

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

const MEASURED_OVER_THRESHOLD: TokenUsage = TokenUsage {
    input: 170_000,
    output: 7,
    cache_creation: 0,
    cache_read: 0,
};

const NEXT_PROMPT: &str = "next prompt";

fn texts(request: &CapturedRequest) -> Vec<&str> {
    request
        .messages
        .iter()
        .map(|message| message.first_text_content().unwrap_or_default())
        .collect()
}

const CHECKPOINT_QUESTION: &str = "What did we do so far?";

const HANDOFF: &str = "## Goal\n- g\n## Constraints & Preferences\n- c\n## Progress\n- p\n## Key Decisions\n- k\n## Relevant Files\n- f\n## Next Steps\n1. n";

const FINAL_REPLY: &str = "final reply after compaction";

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

mod attachments;
mod authority;
mod compactions;
mod goal;
mod spawn;
mod tickets;
