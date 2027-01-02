use super::*;
use crate::SubmitWhen;
use crate::TurnAdmissionOptions;
use crate::actor::TurnOrigin;
use crate::actor::{ActorCheckpoint, ActorStatus, CompactionStatus};
use crate::actor::{ActorEvent, ConfigChange, ConfigPatch};
use crate::agent::CANCEL_MARKER;
use crate::agent::compaction::test_support::{SCRIPTED_CHECKPOINT, Script, ScriptedStrategy};
use crate::agent::compaction::{CompactionError, SETTLEMENT_UNSAVED_ERROR};
use crate::agent::test_support::{Captured, MockProvider};
use crate::cancel::ReasonedCancelToken;
use crate::mcp::{McpCommand, test_support::gated_session};
use crate::prompt::test_support::{
    TEST_PLUGIN, TEST_TEMPLATE, test_template, with_test_prompts, with_test_template,
};
use crate::prompt::{
    FailedLoad, NO_DEFAULT_TEMPLATE_AFTER_FAILED_LOAD, SlotEntry, TemplateEntry, TextId,
};
use crate::session::coordinator::tests::bind_initializing_actor;
use crate::session::coordinator::{SessionCoordinatorParams, builtin_option_definitions};
use crate::session::{SessionEvent, SessionSubscription};
use crate::test_util::{GateStore, HANG_GUARD, MockBackend};
use crate::tools::QUESTION_TOOL_NAME;
use crate::tools::offload::{OffloadBackend, OffloadError};
use crate::{
    ActorWorkIdentity, ActorWorkKind, DoneReason, McpPromptRef, ModeRegistry, ToolOutput,
    TurnResult,
};
use makima_domain::ModelId;
use makima_providers::PreparedProvider;
use makima_providers::provider::Provider;
use makima_providers::test_util::noise_image;
use makima_providers::{
    ContentBlock, Invocation, ProviderEvent, RequestDelivery, Role, StopReason, StreamResponse,
    TokenUsage, compress_image,
};
use makima_storage::StateDir;
use makima_storage::checkpoint::{
    CheckpointAck, CheckpointError, CheckpointFuture, CheckpointPublication, CheckpointRequest,
    CheckpointWriter, ClaimingWriter, accept_all,
};
use makima_storage::session_state::{
    MAX_INLINE_TURN_RESULT_BYTES, StoredDelivery, StoredDeliveryOp, StoredPayload,
    StoredStateRecord, StoredTurnOrigin,
};
use makima_storage::sessions::{SESSIONS_DIR, Session, SessionRecord, load_jsonl, offload_dir};
use makima_storage::store::{MAX_RECORD_BYTES, install};
use makima_storage::test_util::test_record;
use serde_json::json;
use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::sync::atomic::AtomicUsize;
use std::sync::{Barrier, LazyLock};
use std::thread;
use test_case::test_case;

const ADMITTED_CWD: &str = "/tmp/admitted";
const ADMITTED_INSTRUCTIONS: &str = "admitted instructions";
const ADMITTED_IDENTITY: &str = "admitted identity";
const MCP_TOOL: &str = "stub.tool";
const MCP_WIRE_TOOL: &str = "stub__tool";
const FIRST_MESSAGE: &str = "hello";
const JOINED_MESSAGE: &str = "and this";
const OUTPUT_LINES: usize = 12;
const IMAGE_SIDE: u32 = 64;
const CHANGED_CWD: &str = "/tmp/changed";
const PRESENTATION: u64 = 1;
const HEADLESS_PROVIDER_ERROR: &str = "headless provider failed";
const SAVED_OUTPUT: &str = "saved output";
const CONFIGURED_STRATEGY: &str = "instruct";
const SAVED_STRATEGY: &str = "auto";
const SAVE_ERROR: &str = "save failed";
const FLUSH_FAULT: &str = "injected flush fault";
const NEXT_PROMPT: &str = "next prompt after a failed compaction";
const TYPED_DURING_RESEND: &str = "message typed while a resend waits for its model";
const FIRST: &str = "first provider";
const SECOND: &str = "second provider";
const TEST_MODEL: &str = "anthropic/claude-sonnet-4-20250514";
static TEST_CWD: LazyLock<String> =
    LazyLock::new(|| std::env::temp_dir().to_string_lossy().into_owned());
const ORIGINAL_RECOVERY_INPUT: &str = "interrupted input";
const MISSING_PROMPT: &str = "srv.missing";
const MISSING_PROMPT_COMMAND: &str = "/srv:missing";
const TERMINAL_CHECKPOINT_GATE: &str = "terminal checkpoint entered";
const TERMINAL_RUNNER_DRAIN: &str = "setup-failure runner drained";
const TERMINAL_TICKET_PUBLICATION: &str = "terminal ticket published";
const TERMINAL_EXACT_PUBLICATION: &str = "exact terminal outcome published";
const TERMINAL_SHUTDOWN: &str = "shutdown after terminal publication";
const TERMINAL_SETTLEMENT: &str = "graph settled after shutdown";
const TERMINAL_HANDLE_CANCEL: &str = "headless lifetime cancelled";
const TERMINAL_COORDINATOR_CLOSE: &str = "terminal coordinator closed";
type Checkpoint = Arc<dyn CheckpointWriter<crate::session::coordinator::SessionCheckpoint>>;

#[derive(Clone, Copy)]
enum ProviderExit {
    Success,
    Pending,
}

struct GatedHeadlessProvider {
    entered: flume::Sender<()>,
    release: Receiver<()>,
    exit: ProviderExit,
}

fn oversized_response() -> StreamResponse {
    response(&SAVED_OUTPUT.repeat(MAX_INLINE_TURN_RESULT_BYTES / SAVED_OUTPUT.len() + 1))
}

fn response(text: &str) -> StreamResponse {
    StreamResponse {
        message: Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text { text: text.into() }],
            ..Default::default()
        },
        usage: TokenUsage::default(),
        stop_reason: Some(StopReason::EndTurn),
    }
}

impl Provider for GatedHeadlessProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, crate::AgentError>> {
        Box::pin(async move {
            self.entered.send_async(()).await.unwrap();
            self.release.recv_async().await.unwrap();
            match self.exit {
                ProviderExit::Success => Ok(response(SAVED_OUTPUT)),
                ProviderExit::Pending => std::future::pending().await,
            }
        })
    }
}

struct ForkProbe(&'static str);

impl crate::tools::Tool for ForkProbe {
    fn name(&self) -> &str {
        self.0
    }

    fn description(&self, _: &crate::tools::DescriptionContext) -> std::borrow::Cow<'_, str> {
        "fork probe".into()
    }

    fn schema(&self) -> Value {
        serde_json::json!({ "type": "object", "properties": {} })
    }

    fn parse(
        &self,
        _: &Value,
    ) -> Result<Box<dyn crate::tools::ToolInvocation>, crate::tools::ParseError> {
        unreachable!("a seed never executes tools")
    }
}

#[test_case(None ; "default")]
#[test_case(Some("other") ; "replaced")]
fn appended_text_is_a_section_of_its_own(replaced: Option<&str>) {
    const APPENDED: &str = "Answer in French.";
    let compose = |append: Option<&str>| {
        SystemPrompt {
            override_text: replaced.map(Into::into),
            append_text: append.map(Into::into),
            modes: Arc::new(ModeRegistry::builtin()),
        }
        .compose(
            Path::new("/project"),
            "makima",
            &AgentMode::Build,
            None,
            &Instructions::default(),
            &ResolvedSlots::default(),
        )
    };
    assert_eq!(
        compose(Some(APPENDED)),
        format!("{}\n\n{APPENDED}", compose(None))
    );
}

#[test]
fn fork_seed_uses_recorded_context_until_explicit_reload() {
    use crate::prompt::SlotEntry;

    const INSTRUCTIONS_FILE: &str = "AGENTS.md";
    const ORIGINAL_INSTRUCTIONS: &str = "Keep the original fork instructions.";
    const CHANGED_INSTRUCTIONS: &str = "Adopt the reloaded fork instructions.";
    const ORIGINAL_SLOT: &str = "Original fork conventions.";
    const CHANGED_SLOT: &str = "Reloaded fork conventions.";
    const SLOT_PLUGIN: &str = "headless-fork-context";
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let instructions = directory.path().join(INSTRUCTIONS_FILE);
        smol::fs::write(&instructions, ORIGINAL_INSTRUCTIONS)
            .await
            .unwrap();
        let session_id = MakimaId::generate();
        let coordinator = coordinator(session_id, ClaimingWriter::accept_all());
        let (provider, requests) = recording();
        let slot_content = Arc::new(std::sync::Mutex::new(ORIGINAL_SLOT.to_string()));
        let mut params = interactive_params(session_id, Vec::new());
        params.initial_wd = directory.path().to_path_buf();
        params.project_config = ProjectConfig::for_project(directory.path());
        params.system_prompt_override = None;
        params.prompt_slots = PromptSlotSource::new({
            let slot_content = Arc::clone(&slot_content);
            move || {
                let (sender, receiver) = flume::bounded(1);
                let mut slots = with_test_template();
                slots.insert(
                    "system",
                    "conventions",
                    SlotEntry {
                        plugin: Arc::from(SLOT_PLUGIN),
                        name: "default".into(),
                        content: slot_content.lock().unwrap().clone(),
                    },
                );
                sender.send(slots).unwrap();
                receiver
            }
        });
        let binding = coordinator_binding(coordinator.clone(), Arc::clone(&provider));
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
            Some(binding),
        );
        let root = bounded(handle.root.get()).await.unwrap();
        let actor = root.actor().unwrap();
        bounded(coordinator.ensure_root_context_for_actor(&actor))
            .await
            .unwrap();
        smol::fs::write(&instructions, CHANGED_INSTRUCTIONS)
            .await
            .unwrap();
        *slot_content.lock().unwrap() = CHANGED_SLOT.into();
        for reloaded in [false, true] {
            if reloaded {
                bounded(coordinator.reload_context()).await.unwrap();
            }
            let seed = bounded(root.manager().fork_seed(root.id(), true, None))
                .await
                .unwrap();
            let system = &seed.inputs.system;
            let (expected_instructions, rejected_instructions, expected_slot, rejected_slot) =
                if reloaded {
                    (
                        CHANGED_INSTRUCTIONS,
                        ORIGINAL_INSTRUCTIONS,
                        CHANGED_SLOT,
                        ORIGINAL_SLOT,
                    )
                } else {
                    (
                        ORIGINAL_INSTRUCTIONS,
                        CHANGED_INSTRUCTIONS,
                        ORIGINAL_SLOT,
                        CHANGED_SLOT,
                    )
                };
            assert!(system.contains(expected_instructions));
            assert!(!system.contains(rejected_instructions));
            assert!(system.contains(expected_slot));
            assert!(!system.contains(rejected_slot));
        }
        assert!(actor.latest_ticket().is_none());
        assert!(actor.committed_history().is_empty());
        assert!(requests.is_empty());
        bounded(handle.task.cancel()).await;
        bounded(coordinator.close()).await.unwrap();
    });
}

#[test]
fn fork_seed_initializes_nonpersistent_context_without_coordinator() {
    const INSTRUCTIONS_FILE: &str = "AGENTS.md";
    const INSTRUCTIONS: &str = "Record standalone fork instructions before execution.";
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        smol::fs::write(directory.path().join(INSTRUCTIONS_FILE), INSTRUCTIONS)
            .await
            .unwrap();
        let (provider, _requests) = recording();
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.initial_wd = directory.path().to_path_buf();
        params.project_config = ProjectConfig::for_project(directory.path());
        params.system_prompt_override = None;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let root = bounded(handle.root.get()).await.unwrap();
        let actor = root.actor().unwrap();
        assert!(!root.manager().journal().is_persistent());
        assert!(root.manager().journal().session_id().is_none());
        assert!(root_context(&root.state_access()).unwrap().is_none());
        let seed = bounded(root.manager().fork_seed(root.id(), true, None))
            .await
            .unwrap();
        assert!(seed.inputs.system.contains(INSTRUCTIONS));
        assert!(actor.latest_ticket().is_none());
        assert!(actor.committed_history().is_empty());
        bounded(handle.task.cancel()).await;
    });
}

#[test_case(true ; "live")]
#[test_case(false ; "committed")]
fn fork_seed_includes_a_running_turn_only_when_live(live: bool) {
    smol::block_on(async {
        let (entered, received) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let provider = Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit: ProviderExit::Success,
        });
        let (handle, coordinator) = fixture(Vec::new(), checkpoint(), provider);
        let primary = handle.input_tx.admit(first_input()).await.unwrap();
        bounded(received.recv_async()).await.unwrap();
        let root = bounded(handle.root.get()).await.unwrap();
        let seed = bounded(root.manager().fork_seed(root.id(), live, None))
            .await
            .unwrap();
        let input = first_input().message;
        assert_eq!(
            seed.messages
                .iter()
                .any(|message| message.first_text_content() == Some(input.as_str())),
            live
        );
        release.send_async(()).await.unwrap();
        bounded(primary.wait()).await;
        bounded(handle.task.cancel()).await;
        bounded(coordinator.close()).await.unwrap();
    });
}

/// A fork sends the agent's last request header and extends its messages
/// while the agent keeps sending it, which it does with the tools it
/// recorded when tools change, and sends the current inputs, tools
/// included, once a rebuild point recorded them.
#[test_case(false, false ; "reuses_the_agent_request")]
#[test_case(true, false ; "keeps_the_recorded_tools_after_tools_changed")]
#[test_case(true, true ; "uses_current_inputs_after_a_rebuild")]
fn fork_seed_follows_the_agent_request(tools_changed: bool, rebuilt: bool) {
    const FIRST_PROBE: &str = "fork_probe_first";
    const SECOND_PROBE: &str = "fork_probe_second";
    smol::block_on(async {
        let recorder = MockProvider::repeating(|| response(FIRST));
        let received = recorder.requests.clone();
        let provider: Arc<dyn Provider> = recorder;
        let registry = scripted_registry();
        let source = || crate::tools::ToolSource::Lua {
            plugin: Arc::from("fork-probe"),
        };
        registry
            .register(Arc::new(ForkProbe(FIRST_PROBE)), source())
            .unwrap();
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.session_id = None;
        params.registry = Arc::clone(&registry);
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let turn = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        bounded(turn.wait()).await;
        if tools_changed {
            registry
                .register(Arc::new(ForkProbe(SECOND_PROBE)), source())
                .unwrap();
        }
        let root = bounded(handle.initialized_root()).await.unwrap();
        if rebuilt {
            root.actor().unwrap().rebuild_prefix();
        }
        let seed = bounded(root.manager().fork_seed(root.id(), true, None))
            .await
            .unwrap();
        let agent = bounded(received.recv_async()).await.unwrap();
        assert!(extract_tool_names(&agent.tools).contains(&FIRST_PROBE.to_owned()));
        assert_eq!(seed.exact, !rebuilt);
        assert_eq!(seed.inputs.model.id.to_string(), agent.model);
        assert_eq!(seed.inputs.model.clamp(seed.inputs.options), agent.options);
        assert!(seed.messages.starts_with(&agent.messages));
        assert_eq!(seed.messages.len(), agent.messages.len() + 1);
        assert_eq!(
            extract_tool_names(&seed.inputs.schemas).contains(&SECOND_PROBE.to_owned()),
            rebuilt
        );
        if rebuilt {
            assert_ne!(seed.inputs.schemas, agent.tools);
        } else {
            assert_eq!(seed.inputs.system, agent.system);
            assert_eq!(seed.inputs.schemas, agent.tools);
        }
        bounded(handle.task.cancel()).await;
    });
}

/// What each message shows the user, or tells the model when it shows nothing.
fn shown_texts(messages: &[Message]) -> Vec<&str> {
    messages
        .iter()
        .filter_map(|message| message.user_text().or_else(|| message.first_text_content()))
        .collect()
}

fn first_input() -> AgentInput {
    AgentInput::new(FIRST_MESSAGE.into(), Vec::new())
}

/// Spawns a headless session on {provider} and admits its first turn.
fn spawn_started(
    params: InteractiveParams,
    provider: Result<Arc<dyn Provider>, crate::AgentError>,
) -> InteractiveHandle {
    let handle = spawn_interactive_with_binding(
        params,
        Box::new(move |model| {
            Box::pin(async move { provider.map(|provider| PreparedProvider { model, provider }) })
        }),
        None,
        None,
    );
    let _ = smol::block_on(handle.input_tx.admit(first_input()));
    handle
}

/// A registry whose compaction strategy replaces the history with
/// [`SCRIPTED_CHECKPOINT`].
fn scripted_registry() -> Arc<ToolRegistry> {
    let registry = Arc::new(ToolRegistry::new());
    ScriptedStrategy::install(&registry);
    registry
}

fn test_prompt_slots() -> PromptSlotSource {
    PromptSlotSource::new(|| {
        let (sender, receiver) = flume::bounded(1);
        sender.send(with_test_prompts()).unwrap();
        receiver
    })
}

pub(crate) fn interactive_params(session_id: MakimaId, history: Vec<Message>) -> InteractiveParams {
    InteractiveParams {
        model: Model::from_id(ModelId::parse(TEST_MODEL).unwrap()),
        providers: Arc::default(),
        config: AgentConfig::default(),
        permissions_config: PermissionsConfig::default(),
        timeouts: Timeouts::default(),
        prompt_slots: test_prompt_slots(),
        profile: FrontendProfile::default(),
        mcp_handle: None,
        initial_wd: PathBuf::from(TEST_CWD.as_str()),
        session_id: Some(SessionRef::from(session_id)),
        root_id: None,
        journal: None,
        initial_history: history,
        yolo: false,
        system_prompt_override: Some("admitted system".into()),
        append_system_prompt: None,
        defaults: Default::default(),
        model_policy: Arc::default(),
        modes: Arc::new(ModeRegistry::builtin()),
        registry: scripted_registry(),
        plugin_rules: Arc::default(),
        project_config: ProjectConfig::for_project(Path::new(TEST_CWD.as_str())),
        local_tools: Arc::default(),
        state_dir: None,
        answers: true,
    }
}

pub(crate) fn command_fixture(
    model: Model,
    coordinator: SessionCoordinatorHandle,
) -> InteractiveHandle {
    let (provider, _) = recording();
    let mut params = interactive_params(coordinator.read().session_id(), Vec::new());
    params.model = model;
    let binding = coordinator_binding(coordinator, Arc::clone(&provider));
    spawn_interactive_with_binding(
        params,
        Box::new(move |model| Box::pin(async move { Ok(PreparedProvider { model, provider }) })),
        None,
        Some(binding),
    )
}

fn coordinator_binding(
    coordinator: SessionCoordinatorHandle,
    provider: Arc<dyn Provider>,
) -> RootBinding {
    Box::new(move |_, root, template, initialization| {
        Box::pin(async move {
            coordinator
                .bind_permissions(Arc::clone(&template.permissions))
                .map_err(|error| error.to_string())?;
            let prepare: ModelPreparer = Arc::new(move |spec| {
                let provider = Arc::clone(&provider);
                let model = Model::from_id(spec);
                Box::pin(async move { Ok(PreparedProvider { provider, model }) })
            });
            match initialization {
                Some(initialization) => {
                    bind_initializing_actor(&coordinator, initialization, prepare, Arc::new(|_| {}))
                }
                None => coordinator.bind_actor(root, prepare, Arc::new(|_| {})),
            }
            .map_err(|error| error.to_string())
        })
    })
}

fn checkpoint() -> Checkpoint {
    accept_all()
}

fn coordinator(session_id: MakimaId, checkpoint: Checkpoint) -> SessionCoordinatorHandle {
    SessionCoordinatorHandle::register(SessionCoordinatorParams {
        session_id,
        catalog: Default::default(),
        definitions: builtin_option_definitions(
            &ModelId::parse(TEST_MODEL).unwrap(),
            [ModelId::parse(TEST_MODEL).unwrap()],
            false,
            false,
            false,
            Default::default(),
        ),
        persisted_options: Default::default(),
        model_policy: Arc::default(),
        checkpoint,
        mailbox: SessionMailbox::new(session_id),
    })
    .unwrap()
}

fn fixture(
    history: Vec<Message>,
    checkpoint: Checkpoint,
    provider: Arc<dyn Provider>,
) -> (InteractiveHandle, SessionCoordinatorHandle) {
    let session_id = MakimaId::generate();
    let coordinator = coordinator(session_id, checkpoint);
    let binding = coordinator_binding(coordinator.clone(), Arc::clone(&provider));
    let handle = spawn_interactive_with_binding(
        interactive_params(session_id, history),
        Box::new(move |model| Box::pin(async move { Ok(PreparedProvider { model, provider }) })),
        None,
        Some(binding),
    );
    (handle, coordinator)
}

async fn bounded<F: Future>(future: F) -> F::Output {
    future::or(future, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("headless operation did not settle");
    })
    .await
}

/// What the session has sent so far and nobody has read.
fn sent(events: &Arc<SessionEventPump>) -> impl Iterator<Item = Envelope> {
    let subscription = events.subscribe();
    std::iter::from_fn(move || subscription.try_next()).map(|SessionEvent::Agent(event)| event)
}

async fn until_model_switched(events: &SessionSubscription) {
    loop {
        let SessionEvent::Agent(event) = bounded(events.next()).await.unwrap();
        if matches!(event.event, AgentEvent::ModelSwitched { .. }) {
            return;
        }
    }
}

async fn bounded_terminal<F: Future>(
    future: F,
    phase: &str,
    handle: &InteractiveHandle,
    ticket: &TurnTicket,
) -> F::Output {
    future::or(future, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!(
            "{phase} did not settle; graph={:?}; ticket={:?}; sealed={:?}; journal_error={:?}",
            handle.manager.snapshot(),
            ticket.peek(),
            ticket.peek_result(),
            handle.manager.journal().persistence_error()
        );
    })
    .await
}

fn recording() -> (Arc<dyn Provider>, Receiver<Captured>) {
    let provider = MockProvider::repeating(|| response(FIRST));
    let requests = provider.requests.clone();
    (provider, requests)
}

fn tui_backend(
    profile: FrontendProfile,
    options: HeadlessBackendOptions,
) -> (
    HeadlessBackend,
    EffectiveAgentConfig,
    Receiver<Envelope>,
    Receiver<Captured>,
) {
    let cwd = PathBuf::from(ADMITTED_CWD);
    let (provider, requests) = recording();
    let model = Model::from_id(ModelId::parse(TEST_MODEL).unwrap());
    let (events, received) = flume::unbounded();
    let params = AgentParams {
        agent_id: AgentId::generate(),
        provider: Arc::clone(&provider),
        model: model.clone(),
        config: AgentConfig::default(),
        tool_output_lines: ToolOutputLines::default(),
        permissions: Arc::new(PermissionManager::new(
            PermissionsConfig::default(),
            cwd.clone(),
            ProjectConfig::for_project(&cwd),
            Arc::default(),
        )),
        session_id: None,
        mailbox: None,
        timeouts: Timeouts::default(),
        file_tracker: FileReadTracker::fresh(),
        prompt_slots: Arc::default(),
        root_context: None,
        modes: Arc::new(ModeRegistry::builtin()),
        subagent_cancels: Arc::default(),
        registry: Arc::clone(ToolRegistry::global()),
        audience: ToolAudience::MAIN,
        question_mode: QuestionMode::Headless,
        interactive_reauth: false,
        model_policy: Arc::default(),
        providers: Arc::default(),
        file_write_locks: Arc::new(FileWriteLocks::new()),
        offload: None,
        managed_turn: None,
    };
    let config = EffectiveAgentConfig::new(
        RunSettings {
            provider,
            model,
            fast: false,
            workflow: false,
            thinking: Default::default(),
        },
        AgentMode::Build,
    )
    .with_context(AgentContextSnapshot::new(cwd));
    (
        HeadlessBackend::new(params, profile, events, options),
        config,
        received,
        requests,
    )
}

fn turn_context(backend: &HeadlessBackend, policy: Option<EffectiveAgentConfig>) -> TurnContext {
    let agent_id = backend.params.agent_id;
    let turn_id = TurnId::generate();
    TurnContext {
        agent_id,
        turn_id: Some(turn_id),
        work: ActorWorkIdentity::new(
            agent_id,
            ActorWorkKind::Turn {
                operation_id: PRESENTATION,
                turn_id,
            },
            PRESENTATION,
        ),
        output: Default::default(),
        provenance: Default::default(),
        cancel: CancelToken::none(),
        cancel_reason: ReasonedCancelToken::none(),
        generation: 0,
        policy: policy.map(Arc::new),
        interrupt: None,
        inbox: None,
        managed_turn: None,
        admission: None,
        compactions: None,
        measurement: None,
        request_inputs: None,
        prefix: Default::default(),
    }
}

#[test_case(false, true; "missing_policy")]
#[test_case(true, true; "missing_prompt_inputs")]
#[test_case(true, false; "headless_setup_failure")]
fn a_setup_failure_reaches_the_user(has_policy: bool, tui: bool) {
    smol::block_on(async {
        let profile = if tui {
            FrontendProfile::tui(ToolOutputLines::default(), CancelToken::none())
        } else {
            FrontendProfile::default()
        };
        let (mut backend, config, events, requests) = tui_backend(profile, Default::default());
        let context = turn_context(&backend, has_policy.then_some(config));
        let mut history = History::new(Vec::new());
        let result = backend
            .run_turn(
                ActorHistory::new(&mut history),
                context,
                first_input(),
                WorkKind::Turn,
            )
            .await;
        let expected = if has_policy {
            NO_ADMITTED_CWD_ERR
        } else {
            NO_TURN_CONFIG
        };
        let failure = match result {
            BackendResult::EnteredRun(TurnOutcome::Failed { failure, .. }) if tui => failure,
            BackendResult::SetupFailed(Some(failure)) if !tui => failure,
            result => panic!("unexpected setup result: {result:?}"),
        };
        assert_eq!(failure.user_message, expected);
        let mut emitted = events.drain();
        if has_policy {
            let model = emitted.next().unwrap();
            assert_eq!(model.presentation(), Some(PRESENTATION));
            assert!(
                matches!(model.event, AgentEvent::ModelSwitched { model, .. } if model.to_string() == TEST_MODEL)
            );
        }
        if tui {
            let error = emitted.next().unwrap();
            assert_eq!(error.presentation(), Some(PRESENTATION));
            assert!(
                matches!(error.event, AgentEvent::ControlError { message } if message == format!("{SETUP_FAILED}: {expected}"))
            );
        }
        assert!(emitted.next().is_none());
        assert!(requests.is_empty());
        assert!(history.is_empty());
    });
}

/// A suspended turn runs again from the input in the journal, so its history
/// must not hold that input too.
#[test_case(TurnCancellationReason::User, false; "user")]
#[test_case(TurnCancellationReason::Closed, false; "closed")]
#[test_case(TurnCancellationReason::Shutdown, false; "shutdown")]
#[test_case(TurnCancellationReason::Shutdown, true; "suspended")]
fn cancelled_prompt_setup_releases_backend(expected: TurnCancellationReason, suspended: bool) {
    smol::block_on(async {
        let profile = FrontendProfile::tui(ToolOutputLines::default(), CancelToken::none());
        let (mut backend, config, events, requests) = tui_backend(profile, Default::default());
        let input = first_input();
        let mut snapshot = backend.setup.snapshot(&input, Some(&config));
        let (pending_prompt, receiver) = flume::bounded(1);
        Arc::make_mut(snapshot.prompt_inputs.as_mut().unwrap()).resolved = Some(receiver);
        let mut context = turn_context(&backend, Some(config.clone()));
        let (trigger, cancel) = CancelToken::new();
        let (reason_trigger, cancel_reason) = ReasonedCancelToken::new();
        context.cancel = cancel;
        context.cancel_reason = cancel_reason;
        context.admission = Some(snapshot);
        let mut history = History::new(Vec::new());
        {
            let mut run = backend.run_turn(
                ActorHistory::new(&mut history),
                context,
                input,
                WorkKind::Turn,
            );
            assert!(future::poll_once(&mut run).await.is_none());
            assert!(matches!(
                events.try_recv().unwrap().event,
                AgentEvent::ModelSwitched { .. }
            ));
            if suspended {
                reason_trigger.suspend();
            } else {
                reason_trigger.cancel(expected);
            }
            trigger.cancel();
            assert!(
                matches!(bounded(&mut run).await, BackendResult::EnteredRun(TurnOutcome::Cancelled { reason, .. }) if reason == expected)
            );
        }
        let kept: &[&str] = if suspended {
            &[]
        } else {
            &[FIRST_MESSAGE, CANCEL_MARKER]
        };
        assert_eq!(shown_texts(history.as_slice()), kept);
        assert!(events.is_empty());
        assert!(pending_prompt.is_disconnected());
        assert!(requests.is_empty());
        let successor = first_input();
        let mut context = turn_context(&backend, Some(config.clone()));
        context.admission = Some(backend.setup.snapshot(&successor, Some(&config)));
        assert!(matches!(
            bounded(backend.run_turn(
                ActorHistory::new(&mut history),
                context,
                successor,
                WorkKind::Turn
            ))
            .await,
            BackendResult::EnteredRun(TurnOutcome::Completed { .. })
        ));
        assert_eq!(requests.len(), 1);
    });
}

#[test]
fn a_cancelled_wait_adds_nothing_for_a_turn_without_a_message() {
    smol::block_on(async {
        let (mcp, _publish, _commands) = gated_session(&[]);
        let options = HeadlessBackendOptions {
            mcp: Some(mcp),
            ..Default::default()
        };
        let (mut backend, config, _events, _requests) =
            tui_backend(FrontendProfile::default(), options);
        let input = AgentInput::new(String::new(), Vec::new());
        let mut context = turn_context(&backend, Some(config.clone()));
        context.admission = Some(backend.setup.snapshot(&input, Some(&config)));
        let (trigger, cancel) = CancelToken::new();
        context.cancel = cancel;
        let mut history = History::new(vec![Message::user(FIRST_MESSAGE.into())]);
        {
            let mut run = backend.run_turn(
                ActorHistory::new(&mut history),
                context,
                input,
                WorkKind::Turn,
            );
            assert!(future::poll_once(&mut run).await.is_none());
            trigger.cancel();
            bounded(run).await;
        }
        assert_eq!(shown_texts(history.as_slice()), [FIRST_MESSAGE]);
    });
}

#[test_case(false; "cancelled_initialization")]
#[test_case(true; "cancelled_admission")]
fn submission_setup_respects_admission_cancellation(cancelled: bool) {
    smol::block_on(async {
        let (init_trigger, init_cancel) = CancelToken::new();
        let profile = FrontendProfile::tui(ToolOutputLines::default(), init_cancel);
        let (mcp, _publish, _) = gated_session(&[]);
        let options = HeadlessBackendOptions {
            mcp: Some(mcp),
            ..Default::default()
        };
        let (mut backend, config, events, requests) = tui_backend(profile, options);
        let mut context = turn_context(&backend, Some(config.clone()));
        context.admission = Some(backend.setup.snapshot(&first_input(), Some(&config)));
        let (trigger, cancel) = CancelToken::new();
        let (reason_trigger, cancel_reason) = ReasonedCancelToken::new();
        context.cancel = cancel;
        context.cancel_reason = cancel_reason;
        if cancelled {
            reason_trigger.cancel(TurnCancellationReason::User);
            trigger.cancel();
        }
        let mut history = History::new(Vec::new());
        let mut result = backend.run_turn(
            ActorHistory::new(&mut history),
            context,
            first_input(),
            WorkKind::Turn,
        );
        if cancelled {
            assert!(matches!(
                result.await,
                BackendResult::EnteredRun(TurnOutcome::Cancelled {
                    reason: TurnCancellationReason::User,
                    ..
                })
            ));
        } else {
            assert!(future::poll_once(&mut result).await.is_none());
            init_trigger.cancel();
            assert!(
                matches!(result.await, BackendResult::EnteredRun(TurnOutcome::Failed { failure, .. }) if failure.user_message == MCP_INIT_CANCELLED)
            );
            assert!(matches!(
                events.try_recv().unwrap().event,
                AgentEvent::ModelSwitched { .. }
            ));
            assert!(
                matches!(events.try_recv().unwrap().event, AgentEvent::ControlError { message } if message == format!("{SETUP_FAILED}: {MCP_INIT_CANCELLED}"))
            );
        }
        assert!(events.is_empty());
        assert!(requests.is_empty());
        // Initialization is only cancelled when the session closes, and then
        // the journal keeps the input for the restart.
        let kept: &[&str] = if cancelled {
            &[FIRST_MESSAGE, CANCEL_MARKER]
        } else {
            &[]
        };
        assert_eq!(shown_texts(history.as_slice()), kept);
    });
}

#[test]
fn admitted_prompt_inputs_survive_cwd_change() {
    smol::block_on(async {
        let lines = ToolOutputLines {
            bash: OUTPUT_LINES,
            ..Default::default()
        };
        let mut profile = FrontendProfile::tui(lines, CancelToken::none());
        profile.excluded_tools.push(QUESTION_TOOL_NAME);
        let mut slots = with_test_template();
        slots.set_text(TextId::Environment, Arc::from("{cwd}"));
        slots.insert(
            "system",
            "identity",
            SlotEntry {
                plugin: "test".into(),
                name: "default".into(),
                content: ADMITTED_IDENTITY.into(),
            },
        );
        let options = HeadlessBackendOptions {
            prompt_slots: PromptSlotSource::new(move || {
                let (tx, rx) = flume::bounded(1);
                tx.send(slots.clone()).unwrap();
                rx
            }),
            ..Default::default()
        };
        let (mut backend, config, _events, requests) = tui_backend(profile, options);
        let template = backend.template(&config);
        assert_eq!(template.cwd, Path::new(ADMITTED_CWD));
        assert_eq!(template.question_mode, QuestionMode::Elicitation);
        assert_eq!(template.tool_output_lines, lines);
        assert!(template.interactive_reauth);
        assert!(backend.hold_input_after_failure());
        assert!(Arc::ptr_eq(
            &template.file_write_locks,
            &backend.params.file_write_locks
        ));
        assert!(!template.tool_filter.matches(QUESTION_TOOL_NAME));
        let input = first_input();
        let mut snapshot = backend.setup.snapshot(&input, Some(&config));
        assert_eq!(
            backend
                .template(
                    &config
                        .clone()
                        .with_context(AgentContextSnapshot::new(PathBuf::from(CHANGED_CWD)))
                )
                .cwd,
            Path::new(CHANGED_CWD)
        );
        Arc::make_mut(snapshot.prompt_inputs.as_mut().unwrap())
            .instructions
            .text = ADMITTED_INSTRUCTIONS.into();
        let mut context = turn_context(&backend, Some(config));
        context.admission = Some(
            backend.prepared_readiness().unwrap()(snapshot)
                .await
                .unwrap(),
        );
        let mut history = History::new(Vec::new());
        assert!(matches!(
            bounded(backend.run_turn(
                ActorHistory::new(&mut history),
                context,
                input,
                WorkKind::Turn
            ))
            .await,
            BackendResult::EnteredRun(TurnOutcome::Completed { .. })
        ));
        let system = requests.try_recv().unwrap().system;
        for expected in [ADMITTED_CWD, ADMITTED_INSTRUCTIONS, ADMITTED_IDENTITY] {
            assert!(system.contains(expected));
        }
        assert!(!system.contains(CHANGED_CWD));
    });
}

#[test_case(false; "template_plugin_failed")]
#[test_case(true; "default_template_registered")]
fn a_failed_template_plugin_refuses_a_turn_with_an_empty_prompt(registered: bool) {
    const FAILED_PLUGIN: &str = "my_prompts";
    const FAILED_ERROR: &str = "syntax error near 'end'";
    smol::block_on(async {
        let profile = FrontendProfile::tui(ToolOutputLines::default(), CancelToken::none());
        let mut slots = if registered {
            with_test_template()
        } else {
            ResolvedSlots::default()
        };
        slots.set_failed_loads(vec![FailedLoad {
            plugin: Arc::from(FAILED_PLUGIN),
            error: FAILED_ERROR.into(),
        }]);
        let options = HeadlessBackendOptions {
            prompt_slots: PromptSlotSource::new(move || {
                let (tx, rx) = flume::bounded(1);
                tx.send(slots.clone()).unwrap();
                rx
            }),
            ..Default::default()
        };
        let (mut backend, config, _events, requests) = tui_backend(profile, options);
        let input = first_input();
        let snapshot = backend.setup.snapshot(&input, Some(&config));
        let mut context = turn_context(&backend, Some(config));
        context.admission = Some(
            backend.prepared_readiness().unwrap()(snapshot)
                .await
                .unwrap(),
        );
        let mut history = History::new(Vec::new());
        let result = bounded(backend.run_turn(
            ActorHistory::new(&mut history),
            context,
            input,
            WorkKind::Turn,
        ))
        .await;
        if registered {
            assert!(matches!(
                result,
                BackendResult::EnteredRun(TurnOutcome::Completed { .. })
            ));
            assert!(!requests.try_recv().unwrap().system.is_empty());
            return;
        }
        let BackendResult::EnteredRun(TurnOutcome::Failed { failure, .. }) = result else {
            panic!("unexpected result: {result:?}");
        };
        assert!(
            failure
                .user_message
                .starts_with(NO_DEFAULT_TEMPLATE_AFTER_FAILED_LOAD)
        );
        assert!(failure.user_message.contains(FAILED_PLUGIN));
        assert!(failure.user_message.contains(FAILED_ERROR));
        assert!(requests.is_empty());
    });
}

/// The date, folder and platform are values of the system prompt only
/// with the environment section or the default template that names them:
/// a session whose prompts plugin is gone is told nothing of a folder its
/// prompt never named.
#[test_case(false, false; "without_the_environment_text")]
#[test_case(true, false; "with_the_environment_text")]
#[test_case(false, true; "named_by_the_template")]
fn environment_values_are_framed_with_their_text(environment: bool, in_template: bool) {
    const ENVIRONMENT_TEXT: &str = "- Working directory: {cwd}";
    let prompt = SystemPrompt {
        override_text: None,
        append_text: None,
        modes: Arc::new(ModeRegistry::builtin()),
    };
    let mut slots = with_test_template();
    if environment {
        slots.set_text(TextId::Environment, Arc::from(ENVIRONMENT_TEXT));
    }
    if in_template {
        let mut template = test_template();
        template.text.push_str(ENVIRONMENT_TEXT);
        slots = ResolvedSlots::default();
        slots.add_template(
            Arc::from(TEST_TEMPLATE),
            TemplateEntry {
                plugin: Arc::from(TEST_PLUGIN),
                template: Arc::new(template),
            },
            true,
        );
    }
    let frame = |cwd: &str| {
        prompt.frame(
            Path::new(cwd),
            ADMITTED_IDENTITY,
            &AgentMode::Build,
            None,
            &Instructions::default(),
            &slots,
        )
    };
    assert_eq!(
        frame(ADMITTED_CWD) != frame(CHANGED_CWD),
        environment || in_template
    );
}

#[test_case(false; "owned_waits_and_shuts_mcp_down")]
#[test_case(true; "shared_waits_and_leaves_mcp_running")]
fn session_mcp_lifecycle(shared: bool) {
    smol::block_on(async {
        let (mcp, publish, commands) = gated_session(&[(MCP_TOOL, MCP_TOOL)]);
        let (provider, requests) = recording();
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.mcp_handle = Some(McpHandle::clone(&mcp));
        if shared {
            params.profile = FrontendProfile::tui(ToolOutputLines::default(), CancelToken::none());
        }
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let ticket = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        let events = handle.events.subscribe();
        until_model_switched(&events).await;
        assert!(requests.is_empty());
        publish();
        assert!(matches!(
            bounded(ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        let request = requests.try_recv().unwrap();
        let tools = extract_tool_names(&request.tools);
        assert!(tools.iter().any(|tool| tool == MCP_WIRE_TOOL), "{tools:?}");
        assert_eq!(
            request.messages.last().unwrap().user_text(),
            Some(FIRST_MESSAGE)
        );
        let notice =
            std::iter::from_fn(|| events.try_next()).find_map(|SessionEvent::Agent(envelope)| {
                match envelope.event {
                    AgentEvent::QueueItemConsumed {
                        mcp_startup_notice, ..
                    } => Some(mcp_startup_notice),
                    _ => None,
                }
            });
        assert_eq!(notice, Some(None));
        let InteractiveHandle { input_tx, task, .. } = handle;
        drop(input_tx);
        if !shared {
            let McpCommand::Shutdown { ack } = bounded(commands.recv_async()).await.unwrap() else {
                panic!("expected MCP shutdown");
            };
            ack.send(()).unwrap();
        }
        bounded(task).await;
        assert!(commands.is_empty());
    });
}

#[test_case(false; "cancelled_turn")]
#[test_case(true; "closed_session")]
fn owned_session_stops_waiting_for_mcp(close: bool) {
    smol::block_on(async {
        let (mcp, publish, commands) = gated_session(&[(MCP_TOOL, MCP_TOOL)]);
        let (provider, requests) = recording();
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.mcp_handle = Some(McpHandle::clone(&mcp));
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let ticket = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        until_model_switched(&handle.events.subscribe()).await;
        if !close {
            let joined = bounded(
                handle
                    .input_tx
                    .admit(AgentInput::new(JOINED_MESSAGE.into(), Vec::new())),
            )
            .await
            .unwrap();
            assert_eq!(joined.turn_id(), ticket.turn_id());
            handle
                .cancellation
                .cancel(CancelScope::Turn(ticket.clone()))
                .unwrap();
            assert!(matches!(
                bounded(ticket.wait()).await,
                TurnOutcome::Cancelled {
                    reason: TurnCancellationReason::User,
                    ..
                }
            ));
            assert!(requests.is_empty());
            publish();
            let next = bounded(handle.input_tx.admit(first_input())).await.unwrap();
            assert!(matches!(
                bounded(next.wait()).await,
                TurnOutcome::Completed { .. }
            ));
            let request = requests.try_recv().unwrap();
            assert_eq!(
                shown_texts(&request.messages),
                [FIRST_MESSAGE, JOINED_MESSAGE, CANCEL_MARKER, FIRST_MESSAGE]
            );
            assert!(requests.is_empty());
        }
        let InteractiveHandle { input_tx, task, .. } = handle;
        drop(input_tx);
        let McpCommand::Shutdown { ack } = bounded(commands.recv_async()).await.unwrap() else {
            panic!("expected MCP shutdown");
        };
        assert!(requests.is_empty());
        ack.send(()).unwrap();
        bounded(task).await;
    });
}

/// A cancelled wait leaves the prompt, and the one that joined it, without a
/// request. A resend sends that request, waits for the servers like any other
/// turn, and can be cancelled in its own wait too.
#[test]
fn a_prompt_cancelled_while_mcp_servers_connect_can_be_sent_again() {
    smol::block_on(async {
        let (mcp, publish, _commands) = gated_session(&[(MCP_TOOL, MCP_TOOL)]);
        let (provider, requests) = recording();
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.mcp_handle = Some(McpHandle::clone(&mcp));
        params.profile = FrontendProfile::tui(ToolOutputLines::default(), CancelToken::none());
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let actor = resident_root(&handle).await;
        let events = handle.events.subscribe();
        let waiting = || until_model_switched(&events);
        let cancelled = |ticket: TurnTicket| {
            let handle = &handle;
            async move {
                handle
                    .cancellation
                    .cancel(CancelScope::Turn(ticket.clone()))
                    .unwrap();
                bounded(ticket.wait()).await;
                ticket.turn_id()
            }
        };

        let first = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        waiting().await;
        let joined = AgentInput::new(JOINED_MESSAGE.into(), Vec::new());
        bounded(handle.input_tx.admit(joined)).await.unwrap();
        let first = cancelled(first).await;
        assert_eq!(actor.resendable_turn(), Some(first));

        let resent = resend_request(&actor, first).unwrap();
        waiting().await;
        let resent = cancelled(resent).await;
        assert_eq!(actor.resendable_turn(), Some(resent));
        assert!(requests.is_empty());

        let resent = resend_request(&actor, resent).unwrap();
        waiting().await;
        publish();
        assert!(matches!(
            bounded(resent.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        let request = requests.try_recv().unwrap();
        assert_eq!(
            shown_texts(&request.messages),
            [FIRST_MESSAGE, JOINED_MESSAGE]
        );
        let tools = extract_tool_names(&request.tools);
        assert!(tools.iter().any(|tool| tool == MCP_WIRE_TOOL), "{tools:?}");
        assert!(requests.is_empty());
        bounded(handle.task.cancel()).await;
    });
}

#[test]
fn idle_assembly_waits_for_mcp() {
    smol::block_on(async {
        let (mcp, publish, _commands) = gated_session(&[(MCP_TOOL, MCP_TOOL)]);
        let options = HeadlessBackendOptions {
            mcp: Some(mcp),
            ..Default::default()
        };
        let (backend, config, _events, _requests) =
            tui_backend(FrontendProfile::default(), options);
        let admission = backend.setup.snapshot(&first_input(), Some(&config));
        let mut assembly = backend.request_assembler().unwrap()(RequestAssembly {
            agent_id: backend.params.agent_id,
            policy: Arc::new(config),
            admission,
            managed_turn: None,
            manager: None,
            prefix: Default::default(),
        });
        assert!(future::poll_once(&mut assembly).await.is_none());
        publish();
        let tools = extract_tool_names(&bounded(assembly).await.unwrap().schemas);
        assert!(tools.iter().any(|tool| tool == MCP_WIRE_TOOL), "{tools:?}");
    });
}

#[test_case(false; "runs_after_release")]
#[test_case(true; "cancels_mcp_init")]
fn deferred_runner_uses_supplied_config_and_waits_for_release(cancel_init: bool) {
    smol::block_on(async {
        let session_id = MakimaId::generate();
        let mut params = interactive_params(session_id, Vec::new());
        let (mcp, publish, commands) = gated_session(&[]);
        params.mcp_handle = Some(McpHandle::clone(&mcp));
        let (init_trigger, init_cancel) = CancelToken::new();
        params.profile = FrontendProfile::tui(ToolOutputLines::default(), init_cancel);
        if !cancel_init {
            publish();
        }
        let (provider, requests) = recording();
        let config = EffectiveAgentConfig::new(
            RunSettings {
                provider,
                model: params.model.clone(),
                fast: false,
                workflow: false,
                thinking: Default::default(),
            },
            AgentMode::Build,
        )
        .with_context(AgentContextSnapshot::new(PathBuf::from(ADMITTED_CWD)));
        let offload_directory = tempfile::tempdir().unwrap();
        let store = session_offload(
            Some(offload_directory.path()),
            &SessionRef::from(session_id),
        )
        .unwrap();
        let handle = spawn_session_runner(
            params,
            Box::new(|_| panic!("supplied config must bypass provider preparation")),
            None,
            None,
            false,
            None,
            SessionRunnerSettings {
                deferred: true,
                init_trigger: Some(init_trigger),
                effective_config: Some(config),
                offload: Some(Arc::clone(&store)),
                ..Default::default()
            },
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let template = bounded(handle.template.recv_async()).await.unwrap();
        assert_eq!(template.execution_agent_id, Some(root.id()));
        assert_eq!(template.cwd, Path::new(ADMITTED_CWD));
        assert!(Arc::ptr_eq(handle.offload.as_ref().unwrap(), &store));
        assert!(Arc::ptr_eq(template.offload.as_ref().unwrap(), &store));
        if cancel_init {
            handle
                .cancellation
                .cancel(CancelScope::Subtree(root.id()))
                .unwrap();
        }
        let ticket = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        assert!(future::poll_once(ticket.wait()).await.is_none());
        handle.runner_start.unwrap().try_send(()).unwrap();
        let outcome = bounded(ticket.wait()).await;
        if cancel_init {
            assert!(
                matches!(outcome, TurnOutcome::Failed { failure, .. } if failure.user_message == MCP_INIT_CANCELLED)
            );
            assert!(requests.is_empty());
        } else {
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            assert_eq!(requests.len(), 1);
            assert!(!handle.history.load().messages.is_empty());
        }
        drop(handle.input_tx);
        bounded(handle.task).await;
        assert!(commands.is_empty());
        assert!(store.put(SAVED_OUTPUT).is_ok());
    });
}

#[test_case(false, false; "fallback_checkpoint_precedes_admission")]
#[test_case(true, false; "binding_failure_leaves_saved_config_unchanged")]
#[test_case(false, true; "deferred_fallback_leaves_saved_config_unchanged")]
fn restored_plan_fallback_publication(reject_binding: bool, deferred: bool) {
    use crate::session::recovery::{OpenModel, SessionSource, open_session};

    const STARTUP_MODEL: &str = "openai/gpt-5";
    const BINDING_ERROR: &str = "root binding failed";

    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let blocker = directory.path().join(SAVE_ERROR);
        std::fs::write(&blocker, SAVE_ERROR).unwrap();
        let plan_path = blocker.join(SAVED_OUTPUT);
        let mut definition = crate::ModeDef::default_for(crate::ModeId::Plan);
        definition.restrict_write_to = Some(plan_path.clone());
        let cwd = directory.path().to_string_lossy();
        let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &cwd,
        );
        let root_id = AgentId::generate();
        session.bind_root_id(root_id).unwrap();
        session
            .resolve_legacy_config(makima_storage::session_state::StoredAgentConfig {
                model: ModelId::parse(TEST_MODEL).unwrap(),
                cwd: cwd.into_owned(),
                mode: definition.stored_snapshot(&AgentMode::Plan(plan_path)),
                thinking: None,
                fast: false,
                workflow: false,
                compaction: None,
                options: Default::default(),
            })
            .unwrap();
        session.save(&storage).unwrap();
        let id = session.id;
        let mut params = interactive_params(id, Vec::new());
        params.model = Model::from_id(ModelId::parse(STARTUP_MODEL).unwrap());
        let opening = open_session(
            &storage,
            SessionSource::Existing(id),
            OpenModel {
                startup: &params.model,
                explicit: false,
                providers: &params.providers,
                policy: &params.model_policy,
            },
            None,
        )
        .unwrap();
        assert!(opening.warning.is_some());
        assert_eq!(opening.model.id.to_string(), STARTUP_MODEL);
        params.model = opening.model.clone();
        let (checkpoint, _lock, recovered) =
            opening.recover(&storage, &params.modes).await.unwrap();
        let recovered_config = recovered.session().latest_state().unwrap().scopes[&Some(root_id)]
            .config
            .clone()
            .unwrap();
        params.root_id = Some(root_id);
        params.journal = Some(recovered.journal());
        let (provider, requests) = recording();
        let (entered, entering) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let expected_config = recovered_config.clone();
        let handle = spawn_session_runner(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            Some(recovered.session().history_snapshot()),
            Some(Box::new(move |manager, root, _, initialization| {
                Box::pin(async move {
                    assert!(root.actor().is_err());
                    let config = initialization.unwrap().actor.config_snapshot().unwrap();
                    assert!(crate::modes::is_read_only_fallback(&config.config.mode));
                    assert_eq!(config.config.model.id.to_string(), STARTUP_MODEL);
                    let view = manager.journal().snapshot().fold().unwrap();
                    let stored = view.scopes[&Some(root_id)].config.as_ref().unwrap();
                    assert_eq!(stored.model, expected_config.model);
                    assert_eq!(stored.mode.id, expected_config.mode.id);
                    entered.send_async(()).await.unwrap();
                    released.recv_async().await.unwrap();
                    if reject_binding {
                        return Err(BINDING_ERROR.into());
                    }
                    Ok(())
                })
            })),
            true,
            Some(checkpoint),
            SessionRunnerSettings {
                deferred,
                ..Default::default()
            },
        );
        bounded(entering.recv_async()).await.unwrap();
        assert!(handle.root.current().is_none());
        let mut admission = Box::pin(handle.input_tx.admit(first_input()));
        assert!(future::poll_once(admission.as_mut()).await.is_none());
        drop(admission);
        release.send(()).unwrap();
        let initialized = bounded(handle.initialized_root()).await;
        let saved = Session::<Message, TokenUsage, ToolOutput>::load(id, &storage).unwrap();
        let view = saved.latest_state().unwrap();
        let config = view.scopes[&Some(root_id)].config.as_ref().unwrap();
        if reject_binding {
            assert!(initialized.unwrap_err().contains(BINDING_ERROR));
            assert_eq!(config.mode.id, recovered_config.mode.id);
            assert_eq!(config.model, ModelId::parse(TEST_MODEL).unwrap());
        } else {
            let effective = initialized.unwrap().effective_config().unwrap().unwrap();
            assert!(crate::modes::is_read_only_fallback(&effective.mode));
            assert_eq!(effective.model.id.to_string(), STARTUP_MODEL);
            if deferred {
                assert!(handle.runner_start.is_some());
                let template = bounded(handle.template.recv_async()).await.unwrap();
                assert_eq!(template.mode, effective.mode);
                assert_eq!(config.mode.id, recovered_config.mode.id);
                assert_eq!(config.model, ModelId::parse(TEST_MODEL).unwrap());
            } else {
                assert_eq!(config.mode.id, effective.mode.id().key());
                assert_eq!(config.model, ModelId::parse(STARTUP_MODEL).unwrap());
            }
        }
        assert!(requests.is_empty());
        bounded(handle.task.cancel()).await;
    });
}

#[test_case(false, None; "fresh_invocation_disabled")]
#[test_case(true, None; "invocation_yolo_is_not_stored")]
#[test_case(false, Some(true); "stored_yolo_enabled")]
#[test_case(true, Some(false); "stored_disable_overrides_invocation")]
fn permissions_restore_and_bind_before_root_ready(seed_yolo: bool, stored_yolo: Option<bool>) {
    const RULE_TOOL: &str = "bash";
    const RULE_SCOPE: &str = "blocked *";
    smol::block_on(async {
        let root_id = AgentId::generate();
        let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        session.bind_root_id(root_id).unwrap();
        let rules = vec![makima_storage::sessions::StoredRule {
            tool: RULE_TOOL.into(),
            scope: Some(RULE_SCOPE.into()),
            effect: makima_storage::sessions::StoredEffect::Deny,
        }];
        let seq = session
            .state()
            .iter()
            .map(|record| record.seq)
            .chain(session.agent_revisions().iter().map(|(seq, _)| *seq))
            .max()
            .unwrap_or_default()
            + 1;
        session.push_state(makima_storage::session_state::StoredStateRecord {
            seq,
            agent: None,
            generation: 0,
            change: StateChange::Rules {
                rules: rules.clone(),
                yolo: stored_yolo,
            },
        });
        let mut params = interactive_params(session.id, Vec::new());
        params.root_id = Some(root_id);
        params.yolo = seed_yolo;
        params.journal = Some(Arc::new(SessionJournal::from_session(&session).unwrap()));
        let (provider, requests) = recording();
        let expected_rules = rules.clone();
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            Some(session.history_snapshot()),
            Some(Box::new(move |_, root, template, initialization| {
                Box::pin(async move {
                    assert!(root.actor().is_err());
                    assert!(initialization.is_some());
                    assert_eq!(
                        template.permissions.snapshot().stored_rules(),
                        expected_rules
                    );
                    assert_eq!(template.permissions.persisted_yolo(), stored_yolo);
                    assert_eq!(
                        template.permissions.is_yolo(),
                        stored_yolo.unwrap_or(seed_yolo)
                    );
                    Ok(())
                })
            })),
        );
        bounded(handle.initialized_root()).await.unwrap();
        assert_eq!(handle.permissions.persisted_yolo(), stored_yolo);
        let before = handle.manager.journal().snapshot().state;
        handle
            .permissions
            .try_set_yolo(!stored_yolo.unwrap_or(seed_yolo))
            .unwrap();
        let snapshot = handle.manager.journal().snapshot();
        assert_eq!(snapshot.state.iter().len(), before.iter().len() + 1);
        let view = snapshot.fold().unwrap();
        assert_eq!(view.scopes[&None].rules, rules);
        assert_eq!(
            view.scopes[&None].yolo,
            Some(!stored_yolo.unwrap_or(seed_yolo))
        );
        assert!(requests.is_empty());
        let permissions = Arc::clone(&handle.permissions);
        let incarnation = handle.manager.incarnation(root_id).unwrap();
        handle.manager.detach_incarnation(&incarnation).unwrap();
        assert!(permissions.try_set_yolo(seed_yolo).is_err());
        bounded(handle.task.cancel()).await;
    });
}

#[test_case(false, None; "inherited_tools_legacy_strategy")]
#[test_case(true, Some(SAVED_STRATEGY); "empty_tools_saved_strategy")]
fn folded_config_is_installed_before_recovered_root_binding(
    empty_tools: bool,
    saved_strategy: Option<&'static str>,
) {
    const RESTORED_MODEL: &str = "openai/gpt-5";
    const MODE_NAME: &str = "removed_mode";
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let cwd = directory.path().to_path_buf();
        let root_id = AgentId::generate();
        let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        session.bind_root_id(root_id).unwrap();
        let definition = crate::ModeDef {
            id: crate::ModeId::parse(MODE_NAME),
            label: MODE_NAME.into(),
            system_prompt: Some(SAVED_OUTPUT.into()),
            restrict_write_to: Some(cwd.join(MODE_NAME)),
            tools: empty_tools.then(Vec::new),
        };
        let mode = AgentMode::Custom(definition.id.clone());
        let stored = makima_storage::session_state::StoredAgentConfig {
            model: ModelId::parse(RESTORED_MODEL).unwrap(),
            cwd: cwd.to_string_lossy().into_owned(),
            mode: definition.stored_snapshot(&mode),
            thinking: Some(makima_providers::ThinkingConfig::Off.into()),
            fast: false,
            workflow: true,
            compaction: saved_strategy.map(str::to_owned),
            options: Default::default(),
        };
        session.resolve_legacy_config(stored.clone()).unwrap();
        let mut params = interactive_params(session.id, Vec::new());
        params.config.compaction_strategy = CONFIGURED_STRATEGY.into();
        params.root_id = Some(root_id);
        params.providers = Arc::new(makima_providers::test_util::offline_ids(&["openai"]));
        params.journal = Some(Arc::new(SessionJournal::from_session(&session).unwrap()));
        let (provider, requests) = recording();
        let (prepared, preparations) = flume::bounded(1);
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                assert_eq!(model.id.to_string(), RESTORED_MODEL);
                prepared.send(()).unwrap();
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            Some(session.history_snapshot()),
            Some(Box::new(move |_, root, template, initialization| {
                Box::pin(async move {
                    assert!(root.actor().is_err());
                    let config = initialization.unwrap().actor.config_snapshot().unwrap();
                    assert_eq!(config.config.model.id, stored.model);
                    assert_eq!(config.config.context.cwd(), Path::new(&stored.cwd));
                    assert_eq!(config.config.mode, mode);
                    assert_eq!(config.config.mode_def.as_ref(), Some(&definition));
                    assert!(config.config.workflow);
                    assert_eq!(
                        config.config.compaction.as_deref(),
                        Some(saved_strategy.unwrap_or(CONFIGURED_STRATEGY))
                    );
                    assert_eq!(template.cwd, PathBuf::from(stored.cwd));
                    assert_eq!(template.mode_def.as_deref(), Some(&definition));
                    Ok(())
                })
            })),
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        assert_eq!(root.id(), root_id);
        assert!(preparations.try_recv().is_ok());
        assert!(requests.is_empty());
        bounded(handle.task.cancel()).await;
    });
}

#[test]
fn fresh_root_seeds_configured_compaction_strategy() {
    smol::block_on(async {
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.config.compaction_strategy = CONFIGURED_STRATEGY.into();
        let (provider, requests) = recording();
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let config = root.effective_config().unwrap().unwrap();
        assert_eq!(config.compaction.as_deref(), Some(CONFIGURED_STRATEGY));
        assert!(requests.is_empty());
        bounded(handle.task.cancel()).await;
    });
}

#[test_case(false; "provider_preparation")]
#[test_case(true; "hidden_root_initializer")]
fn cancelled_recovered_startup_settles_readiness_without_running_provider(initialize: bool) {
    smol::block_on(async {
        let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        let root_id = AgentId::generate();
        session.bind_root_id(root_id).unwrap();
        let mut params = interactive_params(session.id, Vec::new());
        params.root_id = Some(root_id);
        params.journal = Some(Arc::new(SessionJournal::from_session(&session).unwrap()));
        let (provider, requests) = recording();
        let (entered, entering) = flume::bounded(1);
        let (_release, released) = flume::bounded::<()>(1);
        let prepare_entered = entered.clone();
        let prepare_wait = released.clone();
        let binding: RootBinding = Box::new(move |manager, root, _, initialization| {
            Box::pin(async move {
                assert_eq!(root.id(), root_id);
                assert!(root.actor().is_err());
                assert!(root.validate_live().is_err());
                let initialization = initialization.unwrap();
                manager
                    .validate_activation(&initialization.incarnation)
                    .unwrap();
                if initialize {
                    entered.send_async(()).await.unwrap();
                    released.recv_async().await.unwrap();
                }
                Ok(())
            })
        });
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move {
                    if !initialize {
                        prepare_entered.send_async(()).await.unwrap();
                        prepare_wait.recv_async().await.unwrap();
                    }
                    Ok(PreparedProvider { model, provider })
                })
            }),
            Some(session.history_snapshot()),
            Some(binding),
        );
        bounded(entering.recv_async()).await.unwrap();
        assert!(handle.root.current().is_none());
        assert!(handle.manager.lookup(root_id).unwrap().actor().is_err());
        let readiness = handle.root.clone();
        bounded(handle.task.cancel()).await;
        assert!(
            matches!(bounded(readiness.get()).await, Err(message) if message == INITIALIZATION_CLOSED)
        );
        assert!(requests.is_empty());
    });
}

#[test]
fn rejected_recovery_publication_never_activates_root_or_prepares_provider() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        let root_id = AgentId::generate();
        session.bind_root_id(root_id).unwrap();
        let mut params = interactive_params(session.id, Vec::new());
        params.root_id = Some(root_id);
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let claim = Arc::new(|_: &CheckpointPublication| Err(Arc::from(SAVE_ERROR)));
        let (prepared, preparations) = flume::unbounded();
        let startup = smol::spawn(async move {
            let recovered = writer
                .recover(
                    session,
                    makima_storage::checkpoint::CheckpointPublication::default(),
                    claim,
                )
                .await?;
            params.journal = Some(recovered.journal());
            Ok::<_, CheckpointError>(spawn_interactive_with_binding(
                params,
                Box::new(move |model| {
                    prepared.send(()).unwrap();
                    Box::pin(async move {
                        Ok(PreparedProvider {
                            model,
                            provider: Arc::new(crate::tools::NullProvider),
                        })
                    })
                }),
                Some(recovered.session().history_snapshot()),
                None,
            ))
        });
        assert!(bounded(startup).await.is_err());
        assert!(preparations.is_empty());
    });
}

/// A compaction a running turn took over whose settlement cannot be
/// saved fails for the turn as it does for its handle: the turn stops
/// instead of going on as if the history were compacted.
#[test]
fn unsaved_extracted_compaction_fails_its_turn() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let root_id = AgentId::generate();
        let mut session = Session::<Message, makima_providers::TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        session.bind_root_id(root_id).unwrap();
        session.push_message(Message::user(FIRST.into()));
        session.push_message(response(SECOND).message);
        let session_id = session.id;
        session.save(&storage).unwrap();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let claim: makima_storage::checkpoint::CheckpointClaim = Arc::new(|publication| {
            assert!(publication.try_publish());
            Ok(())
        });
        let recovered =
            crate::session::recovery::RecoveryCandidate::prepare_with_continuation(session, false)
                .unwrap()
                .publish(
                    &writer,
                    makima_storage::checkpoint::CheckpointPublication::default(),
                    claim,
                )
                .await
                .unwrap();
        let journal = recovered.journal();
        let mut params = interactive_params(session_id, Vec::new());
        params.root_id = Some(root_id);
        params.journal = Some(Arc::clone(&journal));
        let (entered, requests) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let provider: Arc<dyn Provider> = Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit: ProviderExit::Success,
        });
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            Some(recovered.session().history_snapshot()),
            None,
        );
        let actor = bounded(handle.initialized_root())
            .await
            .unwrap()
            .actor()
            .unwrap();
        let turn = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        bounded(requests.recv_async()).await.unwrap();
        let compaction = actor.push_compact(1, None).unwrap();
        journal.set_conversion_fault(Some(FLUSH_FAULT.into()));
        release.send(()).unwrap();
        let CompactionOutcome::Failed { message } = bounded(compaction.wait()).await else {
            panic!("an unsaved compaction was reported as saved");
        };
        assert!(message.starts_with(SETTLEMENT_UNSAVED_ERROR));
        assert!(matches!(
            bounded(turn.wait()).await,
            TurnOutcome::Failed { .. }
        ));
        assert!(requests.is_empty());
        journal.set_conversion_fault(None);
        bounded(handle.task.cancel()).await;
    });
}

#[test_case(false; "continuation_disabled")]
#[test_case(true; "continue_root")]
fn recovered_startup_preserves_identity_and_resumes_work(continue_turns: bool) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let root_id = AgentId::generate();
        let turn = TurnId::generate();
        let mut session = Session::<Message, makima_providers::TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        session.bind_root_id(root_id).unwrap();
        session.push_message(Message::user(ORIGINAL_RECOVERY_INPUT.into()));
        session.push_state(makima_storage::session_state::StoredStateRecord {
            seq: 2,
            agent: Some(root_id),
            generation: 0,
            change: StateChange::Admitted {
                turn,
                origin: makima_storage::session_state::StoredTurnOrigin::User,
            },
        });
        let session_id = session.id;
        session.save(&storage).unwrap();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let claim: makima_storage::checkpoint::CheckpointClaim = Arc::new(|publication| {
            assert!(publication.try_publish());
            Ok(())
        });
        let recovered = crate::session::recovery::RecoveryCandidate::prepare_with_continuation(
            session,
            continue_turns,
        )
        .unwrap()
        .publish(
            &writer,
            makima_storage::checkpoint::CheckpointPublication::default(),
            claim,
        )
        .await
        .unwrap();
        let mut params = interactive_params(session_id, Vec::new());
        params.root_id = Some(root_id);
        params.journal = Some(recovered.journal());
        let (provider, requests) = recording();
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            Some(recovered.session().history_snapshot()),
            None,
        );
        let root = handle.initialized_root().await.unwrap();
        assert_eq!(root.id(), root_id);
        let result = root.turn_ticket(turn).unwrap().wait_result().await;
        if continue_turns {
            assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
            requests.try_recv().unwrap();
            assert_eq!(result.text, FIRST);
            let history = handle.manager.journal().snapshot().histories[&root_id].clone();
            assert_eq!(
                history
                    .messages
                    .iter()
                    .filter(|message| message.role == Role::User)
                    .count(),
                1
            );
            assert!(requests.try_recv().is_err());
        } else {
            assert!(matches!(
                result.outcome,
                crate::TurnOutcome::Cancelled {
                    reason: crate::TurnCancellationReason::Interrupted,
                    ..
                }
            ));
            assert!(requests.try_recv().is_err());
            assert_eq!(
                handle.manager.journal().snapshot().histories[&root_id]
                    .messages
                    .as_ref(),
                recovered.session().messages()
            );
        }
        handle.task.cancel().await;
    });
}

#[test]
fn oversized_results_survive_headless_restart_and_wake() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        let session_id = session.id;
        let provider: Arc<dyn Provider> = MockProvider::repeating(oversized_response);
        let coordinator = coordinator(session_id, checkpoint());
        let binding = coordinator_binding(coordinator.clone(), Arc::clone(&provider));
        let journal = Arc::new(SessionJournal::default());
        journal.bind_session(session_id).unwrap();
        let mut params = interactive_params(session_id, Vec::new());
        params.journal = Some(journal);
        params.state_dir = Some(directory.path().to_path_buf());
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
            Some(binding),
        );
        let ticket = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        let expected = bounded(ticket.wait_result()).await;
        assert!(matches!(expected.outcome, TurnOutcome::Completed { .. }));
        assert!(expected.text.len() > MAX_INLINE_TURN_RESULT_BYTES);
        let root_id = handle.manager.root_id().unwrap();
        session.bind_root_id(root_id).unwrap();
        let config = handle.manager.effective_config(root_id).unwrap().unwrap();
        let journal = handle.manager.journal();
        let snapshot = journal.checkpoint_snapshot().unwrap();
        let view = snapshot.fold().unwrap();
        let stored = &view.scopes[&Some(root_id)].results[0].1;
        assert!(matches!(stored.text, StoredPayload::Offloaded(_)));
        let child_id = AgentId::generate();
        let child_turn = TurnId::generate();
        let child_result = TurnResult {
            outcome: TurnOutcome::completed(
                child_id,
                child_turn,
                TokenUsage::default(),
                1,
                DoneReason::EndTurn,
            ),
            ..expected.clone()
        };
        let store = session_offload(Some(directory.path()), &handle.session_id).unwrap();
        let child_stored = child_result.to_stored(session_id, Some(&store)).unwrap();
        journal
            .commit(JournalCommit {
                agents: vec![test_record(child_id, Some(root_id))],
                changes: vec![
                    JournalChange {
                        agent: Some(child_id),
                        generation: 0,
                        change: StateChange::Config(
                            stored_agent_config(&config, Default::default()).unwrap(),
                        ),
                    },
                    JournalChange {
                        agent: Some(child_id),
                        generation: 0,
                        change: StateChange::Turn {
                            turn: child_turn,
                            result: child_stored.clone(),
                        },
                    },
                    JournalChange {
                        agent: Some(root_id),
                        generation: 0,
                        change: StateChange::Delivery {
                            id: (child_id, child_turn),
                            op: StoredDeliveryOp::Queued(Box::new(StoredDelivery {
                                label: None,
                                result: child_stored,
                                preview_bytes: None,
                                held: true,
                            })),
                        },
                    },
                ],
                histories: BTreeMap::from([(
                    child_id,
                    History::new(Vec::new()).snapshot().clone(),
                )]),
                ..Default::default()
            })
            .unwrap();
        journal
            .checkpoint_snapshot()
            .unwrap()
            .apply_to(&mut session)
            .unwrap();
        session.save(&storage).unwrap();
        handle.task.cancel().await;
        assert!(
            bounded(handle.manager.shutdown(HANG_GUARD))
                .await
                .timed_out
                .is_empty()
        );
        bounded(coordinator.close()).await.unwrap();
        drop(handle.manager);
        drop(journal);

        let loaded =
            Session::<Message, TokenUsage, ToolOutput>::load(session_id, &storage).unwrap();
        let mut params = interactive_params(session_id, Vec::new());
        params.providers = Arc::new(makima_providers::test_util::offline_ids(&["anthropic"]));
        params.root_id = Some(root_id);
        params.journal = Some(Arc::new(SessionJournal::from_session(&loaded).unwrap()));
        params.state_dir = Some(directory.path().to_path_buf());
        let (provider, requests) = recording();
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            Some(loaded.history_snapshot()),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let actor = root.actor().unwrap();
        assert_eq!(
            actor.turn_ticket(ticket.turn_id()).unwrap().peek_result(),
            Some(expected.clone())
        );

        let manager = &handle.manager;
        assert_eq!(
            manager
                .retained_turn_ticket(&manager.reference(child_id), child_turn)
                .unwrap()
                .peek_result(),
            Some(child_result.clone()),
        );
        let child = bounded(manager.ensure_resident_with(child_id, |_| async {
            Ok(ResidentAgent {
                backend: Box::new(MockBackend::STRICT),
                config: (*config).clone(),
                shared_messages: None,
                start: None,
                initialize: None,
            })
        }))
        .await
        .unwrap();
        assert_eq!(
            child
                .actor()
                .unwrap()
                .turn_ticket(child_turn)
                .unwrap()
                .peek_result(),
            Some(child_result.clone())
        );
        assert_eq!(
            actor.turn_ticket(ticket.turn_id()).unwrap().peek_result(),
            Some(expected)
        );
        assert!(actor.withdraw_child_delivery(child_turn));
        assert!(requests.is_empty());
        handle.task.cancel().await;
        assert!(
            bounded(manager.shutdown(HANG_GUARD))
                .await
                .timed_out
                .is_empty()
        );
    });
}

#[test_case(false ; "without_offload_store")]
#[test_case(true ; "with_offload_store")]
fn nonpersistent_print_preserves_oversized_result_without_durable_conversion(offload: bool) {
    smol::block_on(async {
        let state = tempfile::tempdir().unwrap();
        let session_id = MakimaId::generate();
        let coordinator = coordinator(session_id, checkpoint());
        let provider: Arc<dyn Provider> = MockProvider::repeating(oversized_response);
        let binding = coordinator_binding(coordinator.clone(), Arc::clone(&provider));
        let mut params = interactive_params(session_id, Vec::new());
        params.answers = false;
        params.state_dir = offload.then(|| state.path().to_path_buf());
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            Some(binding),
        );
        let ticket = handle.input_tx.admit(first_input()).await.unwrap();
        let result = bounded(ticket.wait_result()).await;
        assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
        assert_eq!(
            result.text,
            SAVED_OUTPUT.repeat(MAX_INLINE_TURN_RESULT_BYTES / SAVED_OUTPUT.len() + 1)
        );
        let journal = handle.manager.journal();
        assert!(journal.session_id().is_none());
        assert!(journal.persistence_error().is_none());
        assert!(journal.pending_revision().is_none());
        assert!(
            !journal
                .snapshot()
                .state
                .iter()
                .any(|record| { matches!(record.change, StateChange::Turn { .. }) })
        );
        let dir = offload_dir(&state.path().join(SESSIONS_DIR), session_id);
        if offload {
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("saved.txt"), SAVED_OUTPUT).unwrap();
        }
        let InteractiveHandle { input_tx, task, .. } = handle;
        drop(input_tx);
        bounded(task).await;
        assert!(!dir.exists());
        bounded(coordinator.close()).await.unwrap();
    });
}

#[test_case(None, true; "ambient_yolo_is_not_stored")]
#[test_case(Some(true), false; "explicit_enabled")]
#[test_case(Some(false), true; "explicit_disabled_overrides_seed")]
fn startup_checkpoint_publishes_coherent_config_and_rules_once(yolo: Option<bool>, seed: bool) {
    const RULE_TOOL: &str = "bash";
    const RULE_SCOPE: &str = "startup *";
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let session = Session::<Message, TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        let mut params = interactive_params(session.id, Vec::new());
        params.yolo = seed;
        let (provider, requests) = recording();
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let rules = vec![makima_storage::sessions::StoredRule {
            tool: RULE_TOOL.into(),
            scope: Some(RULE_SCOPE.into()),
            effect: makima_storage::sessions::StoredEffect::Allow,
        }];
        handle
            .permissions
            .restore(PermissionSnapshot::from_stored(&rules, yolo).unwrap());
        let journal = handle.manager.journal();
        let writer = Arc::new(SessionWriter::open_session(&storage, &session).unwrap());
        writer.bind_journal(Arc::clone(&journal)).await.unwrap();
        let coordinator = coordinator(handle.session_id.id(), writer);
        coordinator
            .bind_permissions(Arc::clone(&handle.permissions))
            .unwrap();
        coordinator
            .bind_actor(
                root.clone(),
                Arc::new(|_| Box::pin(async { unreachable!() })),
                Arc::new(|_| {}),
            )
            .unwrap();
        bounded(checkpoint_startup_config(&root, &coordinator))
            .await
            .unwrap();
        let saved =
            Session::<Message, TokenUsage, ToolOutput>::load(handle.session_id.id(), &storage)
                .unwrap();
        let view = saved.latest_state().unwrap();
        assert_eq!(view.scopes[&None].rules, rules);
        assert_eq!(view.scopes[&None].yolo, yolo);
        assert_eq!(
            view.scopes[&Some(root.id())].config.as_ref().unwrap().model,
            ModelId::parse(TEST_MODEL).unwrap()
        );
        let before = journal.snapshot();
        bounded(checkpoint_startup_config(&root, &coordinator))
            .await
            .unwrap();
        assert_eq!(journal.snapshot().state, before.state);
        assert_eq!(journal.snapshot().revision, before.revision);
        assert_eq!(handle.permissions.is_yolo(), yolo.unwrap_or(seed));
        const GRANTS: usize = 8;
        let barrier = Barrier::new(2);
        thread::scope(|scope| {
            let permissions = &handle.permissions;
            let barrier = &barrier;
            scope.spawn(move || {
                for index in 0..GRANTS {
                    barrier.wait();
                    permissions.add_session_rule(makima_config::PermissionRule {
                        tool: makima_config::ToolKey::native(RULE_TOOL),
                        scope: Some(format!("{RULE_SCOPE}{index}")),
                        effect: makima_config::Effect::Allow,
                    });
                }
            });
            for _ in 0..GRANTS {
                barrier.wait();
                permissions
                    .commit_startup(JournalCommit::default())
                    .unwrap();
            }
        });
        let mut previous = 0;
        for record in journal.snapshot().state.iter() {
            if let StateChange::Rules {
                rules,
                yolo: stored,
            } = &record.change
            {
                assert!(rules.len() >= previous);
                previous = rules.len();
                assert_eq!(*stored, yolo);
            }
        }
        assert_eq!(previous, GRANTS + rules.len());
        let snapshot = journal.snapshot();
        let folded = snapshot.fold().unwrap();
        assert_eq!(
            folded.scopes[&None].rules,
            handle.permissions.snapshot().stored_rules()
        );
        assert!(requests.is_empty());
        bounded(handle.task.cancel()).await;
        bounded(coordinator.close()).await.unwrap();
    });
}

#[test_case(false ; "fresh_session")]
#[test_case(true ; "restored_compacted_session")]
fn startup_checkpoint_adopts_the_actor_history_identity(restored: bool) {
    smol::block_on(async {
        let state = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(state.path().to_path_buf());
        let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        let root_id = AgentId::generate();
        let initial = restored.then(|| {
            let mut history = History::new(vec![Message::user(SAVED_OUTPUT.into())]);
            history
                .replace_compacted(vec![Message::observation(SAVED_OUTPUT.into())])
                .unwrap();
            history.mark_sent();
            let snapshot = history.snapshot().clone();
            session.adopt_history(&snapshot);
            session.bind_root_id(root_id).unwrap();
            snapshot
        });
        let (provider, requests) = recording();
        let mut params = interactive_params(session.id, Vec::new());
        params.root_id = Some(root_id);
        params.journal =
            restored.then(|| Arc::new(SessionJournal::from_session(&session).unwrap()));
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            initial.clone(),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let source = root
            .actor()
            .unwrap()
            .prepare_idle()
            .unwrap()
            .source_snapshot()
            .unwrap();
        let journal = handle.manager.journal();
        let attached = journal.snapshot();
        assert_eq!(attached.managed_histories.contains(&root_id), !restored);
        assert_eq!(attached.histories[&root_id].epoch, source.history.epoch);
        assert_eq!(
            attached.histories[&root_id].conversation,
            source.history.conversation
        );
        if let Some(initial) = initial {
            assert_eq!(source.history.epoch, initial.epoch);
            assert_eq!(source.history.conversation, initial.conversation);
            assert_eq!(source.history.compacted, initial.compacted);
        }
        let writer = Arc::new(SessionWriter::open_session(&storage, &session).unwrap());
        writer.bind_journal(Arc::clone(&journal)).await.unwrap();
        let coordinator = coordinator(handle.session_id.id(), writer.clone());
        coordinator
            .bind_permissions(Arc::clone(&handle.permissions))
            .unwrap();
        let (provider, _) = recording();
        coordinator
            .bind_actor(
                root.clone(),
                Arc::new(move |spec| {
                    let provider = Arc::clone(&provider);
                    let model = Model::from_id(spec);
                    Box::pin(async move { Ok(PreparedProvider { provider, model }) })
                }),
                Arc::new(|_| {}),
            )
            .unwrap();
        bounded(checkpoint_startup_config(&root, &coordinator))
            .await
            .unwrap();
        let saved =
            Session::<Message, TokenUsage, ToolOutput>::load(handle.session_id.id(), &storage)
                .unwrap();
        let saved = saved.history_snapshot();
        assert_eq!(
            journal.snapshot().histories[&root_id].epoch,
            source.history.epoch
        );
        assert_eq!(saved.compacted, source.history.compacted);
        assert_eq!(saved.conversation, source.history.conversation);
        assert_eq!(saved.messages, source.history.messages);
        assert!(journal.snapshot().managed_histories.contains(&root_id));
        assert_eq!(journal.published_revision(), journal.snapshot().revision);
        assert!(requests.is_empty());
        bounded(handle.task.cancel()).await;
        bounded(coordinator.close()).await.unwrap();
    });
}

#[test]
fn terminal_waits_for_checkpoint_then_forwards() {
    smol::block_on(async {
        let (seen, received) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let journal = Arc::new(OnceLock::<Arc<SessionJournal>>::new());
        let checkpoint_journal = Arc::clone(&journal);
        let checkpoint: Checkpoint = Arc::new(
            move |request: CheckpointRequest<crate::session::coordinator::SessionCheckpoint>| {
                let seen = seen.clone();
                let released = released.clone();
                let journal = checkpoint_journal.get().unwrap().snapshot();
                Box::pin(async move {
                    seen.send_async((request.snapshot.history.clone().unwrap(), journal))
                        .await
                        .unwrap();
                    released.recv_async().await.unwrap();
                    Ok(CheckpointAck::for_request(&request))
                }) as CheckpointFuture
            },
        );
        let (provider, _) = recording();
        let (handle, coordinator) = fixture(Vec::new(), checkpoint, provider);
        let root = handle.initialized_root().await.unwrap();
        assert!(journal.set(handle.manager.journal()).is_ok());
        let ticket = handle.input_tx.admit(first_input()).await.unwrap();
        let (saved, journal) = bounded(received.recv_async()).await.unwrap();
        assert!(saved.messages.len() >= 2);
        let sealed = ticket.peek_result().unwrap();
        assert!(journal.state.iter().any(|record| {
            record.agent == Some(root.id())
                && matches!(&record.change, StateChange::Turn { turn, result }
                    if *turn == ticket.turn_id()
                        && result.outcome == sealed.outcome.clone().into())
        }));
        assert_eq!(journal.histories[&root.id()].messages, saved.messages);
        assert!(
            !sent(&handle.events).any(|event| matches!(event.event, AgentEvent::TurnOutcome(_)))
        );
        release.send_async(()).await.unwrap();
        assert!(matches!(
            bounded(ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        let mut terminals = 0;
        for event in sent(&handle.events) {
            if let AgentEvent::TurnOutcome(outcome) = event.event {
                assert_eq!(outcome.agent_id(), root.id());
                terminals += 1;
            }
        }
        assert_eq!(terminals, 1);
        assert!(ticket.peek_result().is_some());
        handle.task.cancel().await;
        coordinator.close().await.unwrap();
    });
}

#[test_case(true, false ; "setup_failure_checkpoints_before_reporting")]
#[test_case(true, true ; "setup_failure_checkpoint_error_does_not_strand")]
#[test_case(false, false ; "queued_cancellation_checkpoints_before_reporting")]
#[test_case(false, true ; "queued_cancellation_checkpoint_error_does_not_strand")]
fn terminal_without_provider_completion_is_checkpointed(setup_failure: bool, fail: bool) {
    smol::block_on(async {
        let (seen, checkpoints) = flume::bounded(1);
        let (publish, publishing) = flume::bounded(1);
        let checkpoint_calls = Arc::new(AtomicUsize::new(0));
        let journal = Arc::new(OnceLock::<Arc<SessionJournal>>::new());
        let checkpoint_journal = Arc::clone(&journal);
        let checkpoint: Checkpoint = Arc::new(
            move |request: CheckpointRequest<crate::session::coordinator::SessionCheckpoint>| {
                let seen = seen.clone();
                let publishing = publishing.clone();
                let fail = fail && checkpoint_calls.fetch_add(1, Ordering::SeqCst) == 0;
                let journal = checkpoint_journal.get().unwrap().snapshot();
                Box::pin(async move {
                    seen.send_async(journal).await.unwrap();
                    publishing.recv_async().await.unwrap();
                    if fail {
                        Err(CheckpointError::Save {
                            session_id: request.session_id,
                            message: Arc::from(SAVE_ERROR),
                        })
                    } else {
                        Ok(CheckpointAck::for_request(&request))
                    }
                }) as CheckpointFuture
            },
        );
        let session_id = MakimaId::generate();
        let coordinator = coordinator(session_id, checkpoint);
        let (entered, requests) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let provider: Arc<dyn Provider> = Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit: ProviderExit::Success,
        });
        let binding = coordinator_binding(coordinator.clone(), Arc::clone(&provider));
        let params = interactive_params(session_id, Vec::new());
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
            Some(binding),
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        assert!(journal.set(handle.manager.journal()).is_ok());
        let mut input = first_input();
        if setup_failure {
            input.prompt = Some(Box::new(McpPromptRef {
                qualified_name: MISSING_PROMPT.into(),
                arguments: Default::default(),
            }));
        }
        let first = handle.input_tx.admit(input).await.unwrap();
        let ticket = if setup_failure {
            first.clone()
        } else {
            bounded(requests.recv_async()).await.unwrap();
            let queued = root
                .actor()
                .unwrap()
                .submit(
                    first_input(),
                    Some(EventSender::new(handle.input_tx.admitter.events.clone())),
                    SAVED_OUTPUT.into(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap();
            assert_ne!(queued.turn_id(), first.turn_id());
            handle
                .cancellation
                .cancel(CancelScope::Turn(queued.clone()))
                .unwrap();
            queued
        };
        let saved = bounded_terminal(
            checkpoints.recv_async(),
            TERMINAL_CHECKPOINT_GATE,
            &handle,
            &ticket,
        )
        .await
        .unwrap();
        let sealed = ticket.peek_result().unwrap();
        assert!(saved.state.iter().any(|record| {
            record.agent == Some(root.id())
                && matches!(&record.change, StateChange::Turn { turn, result }
                    if *turn == ticket.turn_id()
                        && result.outcome == sealed.outcome.clone().into())
        }));
        if setup_failure {
            assert!(
                matches!(&sealed.outcome, TurnOutcome::Failed { failure, .. }
                if failure.diagnostic.contains(MISSING_PROMPT_COMMAND))
            );
            assert!(requests.is_empty());
        } else {
            assert!(matches!(sealed.outcome, TurnOutcome::Cancelled { .. }));
            assert!(first.peek().is_none());
        }
        assert!(future::poll_once(ticket.wait()).await.is_none());
        let actor = root.actor().unwrap();
        if setup_failure {
            let probe = bounded_terminal(
                actor.runtime_barrier(),
                TERMINAL_RUNNER_DRAIN,
                &handle,
                &ticket,
            )
            .await
            .unwrap();
            assert!(!probe.processing);
            assert_eq!(probe.pending_publications, 1);
        }
        let mut exact = Box::pin(actor.wait_outcome(ticket.turn_id()));
        assert!(future::poll_once(&mut exact).await.is_none());
        let mut settled = Box::pin(handle.manager.wait_settled());
        assert!(future::poll_once(&mut settled).await.is_none());
        let mut shutdown = setup_failure.then(|| Box::pin(handle.manager.shutdown(HANG_GUARD)));
        if let Some(shutdown) = &mut shutdown {
            assert!(future::poll_once(shutdown).await.is_none());
        }
        assert!(!sent(&handle.events).any(|event| {
            matches!(event.event, AgentEvent::TurnOutcome(outcome)
                if outcome.turn_id() == ticket.turn_id())
        }));
        publish.send_async(()).await.unwrap();
        let outcome =
            bounded_terminal(ticket.wait(), TERMINAL_TICKET_PUBLICATION, &handle, &ticket).await;
        assert_eq!(
            bounded_terminal(exact, TERMINAL_EXACT_PUBLICATION, &handle, &ticket)
                .await
                .unwrap(),
            outcome
        );
        assert_eq!(ticket.wait_result().await.outcome, outcome);
        if let Some(shutdown) = shutdown {
            let report = bounded_terminal(shutdown, TERMINAL_SHUTDOWN, &handle, &ticket).await;
            assert!(report.timed_out.is_empty());
            assert!(report.joined.contains(&root.id()));
            bounded_terminal(&mut settled, TERMINAL_SETTLEMENT, &handle, &ticket).await;
        }
        if fail && setup_failure {
            assert!(matches!(&outcome, TurnOutcome::Failed { failure, .. }
                if failure.user_message.contains(SAVE_ERROR)));
        } else {
            assert_eq!(outcome, sealed.outcome);
        }
        if fail {
            assert!(
                journal
                    .get()
                    .unwrap()
                    .persistence_error()
                    .unwrap()
                    .contains(SAVE_ERROR)
            );
        }
        let terminals: Vec<_> = sent(&handle.events)
            .filter_map(|event| match event.event {
                AgentEvent::TurnOutcome(outcome) if outcome.turn_id() == ticket.turn_id() => {
                    Some(outcome)
                }
                _ => None,
            })
            .collect();
        assert_eq!(terminals, [outcome]);
        if !setup_failure {
            release.send_async(()).await.unwrap();
            bounded(checkpoints.recv_async()).await.unwrap();
            publish.send_async(()).await.unwrap();
            let completed = bounded(first.wait()).await;
            assert!(matches!(completed, TurnOutcome::Completed { .. }));
            assert!(journal.get().unwrap().persistence_error().is_none());
        }
        let manager = handle.manager.clone();
        future::or(handle.task.cancel(), async {
            smol::Timer::after(HANG_GUARD).await;
            panic!(
                "{TERMINAL_HANDLE_CANCEL} did not settle; graph={:?}; ticket={:?}",
                manager.snapshot(),
                ticket.peek()
            );
        })
        .await;
        future::or(coordinator.close(), async {
            smol::Timer::after(HANG_GUARD).await;
            panic!(
                "{TERMINAL_COORDINATOR_CLOSE} did not settle; graph={:?}; ticket={:?}",
                manager.snapshot(),
                ticket.peek()
            );
        })
        .await
        .unwrap();
    });
}

#[test]
fn terminal_conversion_timeout_does_not_strand_or_start_checkpoint() {
    smol::block_on(async {
        let (seen, checkpoints) = flume::unbounded();
        let checkpoint: Checkpoint = Arc::new(
            move |request: CheckpointRequest<crate::session::coordinator::SessionCheckpoint>| {
                seen.send(()).unwrap();
                Box::pin(async move { Ok(CheckpointAck::for_request(&request)) })
                    as CheckpointFuture
            },
        );
        let session_id = MakimaId::generate();
        let coordinator = coordinator(session_id, checkpoint);
        let journal = Arc::new(SessionJournal::default());
        let pending = journal.stage(JournalCommit::default(), 1).unwrap();
        let (provider, requests) = recording();
        let binding = coordinator_binding(coordinator.clone(), Arc::clone(&provider));
        let mut params = interactive_params(session_id, Vec::new());
        params.journal = Some(Arc::clone(&journal));
        params.timeouts.low_speed = Duration::ZERO;
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
            Some(binding),
        );
        let ticket = handle.input_tx.admit(first_input()).await.unwrap();
        let outcome = bounded(ticket.wait()).await;
        assert!(matches!(&outcome, TurnOutcome::Failed { failure, .. }
            if failure.user_message.contains(TERMINAL_CHECKPOINT_TIMEOUT)));
        assert!(!requests.is_empty());
        assert!(checkpoints.is_empty());
        assert_eq!(ticket.peek_result().unwrap().outcome, outcome);
        journal
            .complete(
                pending,
                vec![JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Plugin {
                        key: SAVED_OUTPUT.into(),
                        version: 1,
                        value: None,
                    },
                }],
            )
            .unwrap();
        bounded(handle.task.cancel()).await;
        bounded(coordinator.close()).await.unwrap();
    });
}

#[test_case(false, SAVE_ERROR ; "checkpoint_failure_fails_the_turn_once")]
#[test_case(true, TERMINAL_CHECKPOINT_TIMEOUT ; "hung_checkpoint_times_out_into_one_failure")]
fn checkpoint_failure_fails_the_turn_with_its_usage(hang: bool, expected: &str) {
    smol::block_on(async {
        let checkpoint: Checkpoint = Arc::new(
            move |request: CheckpointRequest<crate::session::coordinator::SessionCheckpoint>| {
                Box::pin(async move {
                    if hang {
                        future::pending::<()>().await;
                    }
                    Err(CheckpointError::Save {
                        session_id: request.session_id,
                        message: Arc::from(SAVE_ERROR),
                    })
                }) as CheckpointFuture
            },
        );
        let session_id = MakimaId::generate();
        let coordinator = coordinator(session_id, checkpoint);
        let (provider, _) = recording();
        let binding = coordinator_binding(coordinator.clone(), Arc::clone(&provider));
        let mut params = interactive_params(session_id, Vec::new());
        if hang {
            params.timeouts.low_speed = Duration::ZERO;
        }
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
            Some(binding),
        );
        let ticket = handle.input_tx.admit(first_input()).await.unwrap();
        let settled = bounded(ticket.wait()).await;
        assert!(
            matches!(&settled, TurnOutcome::Failed { failure, num_turns, .. }
                if failure.user_message.contains(expected) && *num_turns > 0),
            "{settled:?}"
        );
        let terminals: Vec<_> = sent(&handle.events)
            .filter(|envelope| {
                matches!(
                    envelope.event,
                    AgentEvent::TurnOutcome(_) | AgentEvent::ControlError { .. }
                )
            })
            .collect();
        assert!(
            matches!(
                terminals.as_slice(),
                [Envelope { event: AgentEvent::TurnOutcome(outcome), .. }] if *outcome == settled
            ),
            "{terminals:?}"
        );
        handle.task.cancel().await;
        coordinator.close().await.unwrap();
    });
}

#[test]
fn print_manual_compaction_without_session_id() {
    smol::block_on(async {
        let (provider, requests) = recording();
        let mut params = interactive_params(
            MakimaId::generate(),
            vec![Message::user(SECOND.into()), response(FIRST).message],
        );
        params.session_id = None;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let actor = root.actor().unwrap();
        bounded(
            handle
                .control_tx
                .compact_to(actor.clone(), None, CancelToken::none()),
        )
        .await
        .result
        .unwrap();
        bounded(actor.runtime_barrier()).await.unwrap();
        assert!(requests.try_recv().is_err());
        let history = actor.committed_history();
        assert_eq!(
            history
                .iter()
                .map(|message| message.first_text_content())
                .collect::<Vec<_>>(),
            [Some(SCRIPTED_CHECKPOINT)]
        );
        bounded(handle.task.cancel()).await;
    });
}

#[test_case(false ; "manual_compaction_persists_before_reporting_success")]
#[test_case(true ; "failed_persistence_reports_failure_and_rolls_history_back")]
fn managed_manual_compaction(fail: bool) {
    smol::block_on(async {
        let original = vec![Message::user("original".into()), response(FIRST).message];
        let (seen, received) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        let checkpoint: Checkpoint = Arc::new(
            move |request: CheckpointRequest<crate::session::coordinator::SessionCheckpoint>| {
                let seen = seen.clone();
                let released = released.clone();
                Box::pin(async move {
                    seen.send_async(()).await.unwrap();
                    released.recv_async().await.unwrap();
                    if fail {
                        Err(CheckpointError::Save {
                            session_id: request.session_id,
                            message: Arc::from(SAVE_ERROR),
                        })
                    } else {
                        Ok(CheckpointAck::for_request(&request))
                    }
                }) as CheckpointFuture
            },
        );
        let (provider, _) = recording();
        let (handle, coordinator) = fixture(original.clone(), checkpoint, provider);
        let root = handle.initialized_root().await.unwrap();
        let actor = root.actor().unwrap();
        let events = actor.subscribe_events();
        let (output, results) = flume::unbounded();
        handle
            .control_tx
            .send(InteractiveControl::ManualCompaction {
                instructions: None,
                output,
                cancel: CancelToken::none(),
            })
            .await
            .unwrap();
        assert_eq!(
            bounded(results.recv_async()).await.unwrap(),
            ManualCompactionEvent::Started
        );
        bounded(received.recv_async()).await.unwrap();
        assert!(results.is_empty());
        release.send_async(()).await.unwrap();
        let terminal = bounded(results.recv_async()).await.unwrap();
        if fail {
            assert!(
                matches!(terminal, ManualCompactionEvent::Failed(error) if error.contains(SAVE_ERROR))
            );
        } else {
            assert_eq!(terminal, ManualCompactionEvent::Completed);
        }
        let (ended, installed) = bounded(async {
            loop {
                if let ActorEvent::CompactionDone {
                    status, messages, ..
                } = events.recv_async().await.unwrap()
                {
                    return (status, messages);
                }
            }
        })
        .await;
        assert_eq!(
            ended,
            if fail {
                CompactionStatus::Failed
            } else {
                CompactionStatus::Completed
            }
        );
        bounded(actor.runtime_barrier()).await.unwrap();
        assert_eq!(installed, (!fail).then(|| actor.committed_history()));
        let transcript = actor
            .transcript(crate::actor::TranscriptRequest {
                through_turn: None,
                last_messages: original.len() + 4,
                max_bytes: 4096,
            })
            .unwrap();
        assert_eq!(transcript.compacted, !fail);
        if fail {
            assert_eq!(actor.committed_message_count(), original.len());
        }
        let ticket = handle.input_tx.admit(first_input()).await.unwrap();
        bounded(received.recv_async()).await.unwrap();
        release.send_async(()).await.unwrap();
        bounded(ticket.wait()).await;
        handle.task.cancel().await;
        coordinator.close().await.unwrap();
    });
}

/// The model of the same provider takes the queued turn, under the system
/// prompt as first sent, and a note names it.
#[test]
fn headless_queued_settings_survive_config_change() {
    const FIRST_SYSTEM: &str = "admitted system\n\n# Model identity\n- Model: claude-sonnet-4-20250514\n- Provider: anthropic";
    const SECOND_MODEL: &str = "claude-opus-4-8";
    smol::block_on(async {
        let first_provider = MockProvider::repeating(|| response(FIRST));
        let second_provider = MockProvider::repeating(|| response(SECOND));
        let (handle, coordinator) = fixture(Vec::new(), checkpoint(), first_provider.clone());
        let root = handle.initialized_root().await.unwrap();
        let actor = root.actor().unwrap();
        let first = handle.input_tx.admit(first_input()).await.unwrap();
        let update = actor.reserve_prepared_operation(None).unwrap();
        update
            .commit_when_ready(Some(ConfigChange::Patch(ConfigPatch {
                model: Some(PreparedProvider {
                    provider: second_provider.clone(),
                    model: Model::from_id(ModelId::new("anthropic", SECOND_MODEL)),
                }),
                fast: Some(true),
                workflow: Some(true),
                ..Default::default()
            })))
            .await
            .unwrap();
        let second = handle.input_tx.admit(first_input()).await.unwrap();
        bounded(first.wait()).await;
        bounded(second.wait()).await;
        let before = bounded(first_provider.requests.recv_async()).await.unwrap();
        let after = bounded(second_provider.requests.recv_async())
            .await
            .unwrap();
        assert_eq!(
            (before.model, before.system, before.options.fast),
            (TEST_MODEL.to_owned(), FIRST_SYSTEM.into(), false)
        );
        assert_eq!(
            (after.model, after.system, after.options.fast),
            (
                format!("anthropic/{SECOND_MODEL}"),
                FIRST_SYSTEM.into(),
                true
            )
        );
        assert!(after.messages.iter().any(|message| {
            message.is_system_note()
                && message
                    .first_text_content()
                    .is_some_and(|text| text.contains(SECOND_MODEL))
        }));
        assert!(first_provider.requests.is_empty());
        assert!(second_provider.requests.is_empty());
        handle.task.cancel().await;
        coordinator.close().await.unwrap();
    });
}

fn compaction_settlements(events: &Receiver<ActorEvent>) -> Vec<CompactionStatus> {
    events
        .try_iter()
        .filter_map(|event| match event {
            ActorEvent::CompactionDone { status, .. } => Some(status),
            _ => None,
        })
        .collect()
}

/// The CLI/SDK manual entry queues a standalone compaction; cancelling it
/// before the actor claims it settles it once, as cancelled, without
/// waiting for the active turn and without ever reporting it started. A token cancelled before the call never
/// lets an idle actor run the strategy.
#[test_case(true, true ; "compact_to_precancelled_settles_cancelled")]
#[test_case(false, true ; "compact_to_cancelled_after_enqueue_before_claim")]
#[test_case(true, false ; "compact_to_precancelled_idle_never_runs")]
fn queued_compaction_cancellation_settles_once(precancelled: bool, busy: bool) {
    smol::block_on(async {
        let (entered, received) = flume::bounded(1);
        let (_release, released) = flume::bounded(1);
        let provider = Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit: ProviderExit::Pending,
        });
        let (handle, coordinator) = fixture(Vec::new(), checkpoint(), provider);
        let primary = if busy {
            let primary = handle.input_tx.admit(first_input()).await.unwrap();
            bounded(received.recv_async()).await.unwrap();
            Some(primary)
        } else {
            None
        };
        let root = handle.initialized_root().await.unwrap();
        let actor = root.actor().unwrap();
        let settlements = actor.subscribe_events();
        let (trigger, cancel) = CancelToken::new();
        let trigger = if precancelled {
            trigger.cancel();
            None
        } else {
            Some(trigger)
        };
        let (output, events) = flume::unbounded();
        handle
            .control_tx
            .send_to(
                actor.clone(),
                InteractiveControl::ManualCompaction {
                    instructions: None,
                    output,
                    cancel,
                },
            )
            .unwrap();
        if let Some(trigger) = trigger {
            trigger.cancel();
        }
        assert_eq!(
            bounded(events.recv_async()).await.unwrap(),
            ManualCompactionEvent::Cancelled
        );
        assert_eq!(actor.snapshot().queued, 0);
        assert_eq!(
            compaction_settlements(&settlements),
            [CompactionStatus::Cancelled]
        );
        if let Some(primary) = primary {
            assert!(primary.peek().is_none());
            root.cancel().unwrap();
            assert!(matches!(
                bounded(primary.wait()).await,
                TurnOutcome::Cancelled { .. }
            ));
        } else {
            bounded(actor.runtime_barrier()).await.unwrap();
            assert!(
                actor
                    .committed_history()
                    .iter()
                    .all(|message| message.first_text_content() != Some(SCRIPTED_CHECKPOINT))
            );
        }
        assert!(received.is_empty());
        assert!(compaction_settlements(&settlements).is_empty());
        handle.task.cancel().await;
        coordinator.close().await.unwrap();
    });
}

/// The texts of {messages} that contain one of {wanted}, in order.
fn kept<'a>(messages: &[Message], wanted: &[&'a str]) -> Vec<&'a str> {
    messages
        .iter()
        .filter_map(|message| {
            let text = message.first_text_content()?;
            wanted.iter().copied().find(|wanted| text.contains(wanted))
        })
        .collect()
}

/// A turn whose compaction fails keeps the input it accepted: its own and
/// a follow-up that joined it while it was still queued go to its
/// history, once each and in order. The next turn's compaction leaves
/// them out of what it compacts and puts them right after the
/// checkpoint, before the new input, so the model answers them.
#[test]
fn follow_up_during_failing_compaction_survives() {
    const OVER_THRESHOLD_CHARS: usize = 1_000_000;
    const QUEUED: &str = "turn queued behind a compaction";
    const JOINED: &str = "follow-up joined while queued";
    const RAISED: &str = "strategy gave up";
    smol::block_on(async {
        let (entered_tx, entered) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let (provider, _requests) = recording();
        let mut params = interactive_params(
            MakimaId::generate(),
            vec![
                Message::user(SECOND.into()),
                response(&"x".repeat(OVER_THRESHOLD_CHARS)).message,
            ],
        );
        params.session_id = None;
        let registry = Arc::new(ToolRegistry::new());
        registry.set_compaction_strategy(ScriptedStrategy::new(Script::RaiseWhenReleased(
            entered_tx,
            released,
            RAISED.into(),
        )));
        params.registry = Arc::clone(&registry);
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let admit = |text: &str| {
            handle
                .input_tx
                .admit(AgentInput::new(text.into(), Vec::new()))
        };
        let actor = bounded(handle.initialized_root())
            .await
            .unwrap()
            .actor()
            .unwrap();
        let standalone = actor.push_compact(1, None).unwrap();
        bounded(entered.recv_async()).await.unwrap();
        let queued = bounded(admit(QUEUED)).await.unwrap();
        let joined = bounded(admit(JOINED)).await.unwrap();
        assert_eq!(joined.turn_id(), queued.turn_id());
        release.send(()).unwrap();
        assert_eq!(
            bounded(standalone.wait()).await.status(),
            CompactionStatus::Failed
        );
        bounded(entered.recv_async()).await.unwrap();
        release.send(()).unwrap();
        assert!(matches!(
            bounded(queued.wait()).await,
            TurnOutcome::Failed { .. }
        ));
        assert_eq!(
            kept(&actor.committed_history(), &[QUEUED, JOINED]),
            [QUEUED, JOINED]
        );

        let compacting = ScriptedStrategy::install(&registry);
        assert!(matches!(
            bounded(bounded(admit(NEXT_PROMPT)).await.unwrap().wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert!(kept(&compacting.histories.lock().unwrap()[0], &[QUEUED, JOINED]).is_empty());
        let order = [SCRIPTED_CHECKPOINT, QUEUED, JOINED, NEXT_PROMPT];
        assert_eq!(kept(&actor.committed_history(), &order), order);
        bounded(handle.task.cancel()).await;
    });
}

/// A compaction a turn took over and the turn's suspension stopped stays
/// queued to run after restart; one the user cancelled stays settled.
#[test_case(true ; "suspension_keeps_it_queued")]
#[test_case(false ; "user_cancel_settles_it")]
fn extracted_compaction_replays_only_when_suspension_stopped_it(suspended: bool) {
    const RAISED: &str = "strategy released";
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let root_id = AgentId::generate();
        let mut session = Session::<Message, makima_providers::TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        session.bind_root_id(root_id).unwrap();
        session.push_message(Message::user(FIRST.into()));
        session.push_message(response(SECOND).message);
        let session_id = session.id;
        session.save(&storage).unwrap();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let claim: makima_storage::checkpoint::CheckpointClaim = Arc::new(|publication| {
            assert!(publication.try_publish());
            Ok(())
        });
        let recovered =
            crate::session::recovery::RecoveryCandidate::prepare_with_continuation(session, false)
                .unwrap()
                .publish(
                    &writer,
                    makima_storage::checkpoint::CheckpointPublication::default(),
                    claim,
                )
                .await
                .unwrap();
        let journal = recovered.journal();
        let mut params = interactive_params(session_id, Vec::new());
        params.root_id = Some(root_id);
        params.journal = Some(Arc::clone(&journal));
        let registry = Arc::new(ToolRegistry::new());
        let (strategy_entered, strategy_started) = flume::unbounded();
        let (_strategy_release, strategy_released) = flume::unbounded();
        registry.set_compaction_strategy(ScriptedStrategy::new(Script::RaiseWhenReleased(
            strategy_entered,
            strategy_released,
            RAISED.into(),
        )));
        params.registry = registry;
        let (entered, requests) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let provider: Arc<dyn Provider> = Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit: ProviderExit::Success,
        });
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            Some(recovered.session().history_snapshot()),
            None,
        );
        let actor = bounded(handle.initialized_root())
            .await
            .unwrap()
            .actor()
            .unwrap();
        let queued = || {
            journal
                .snapshot()
                .fold()
                .unwrap()
                .scopes
                .get(&Some(root_id))
                .map_or(0, |scope| scope.compacts.len())
        };
        let _turn = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        bounded(requests.recv_async()).await.unwrap();
        let compaction = actor.push_compact(1, None).unwrap();
        assert_eq!(queued(), 1);
        release.send(()).unwrap();
        bounded(strategy_started.recv_async()).await.unwrap();
        if suspended {
            let cut = actor.capture_suspend().unwrap();
            actor.settle_close(cut);
        } else {
            actor.cancel_compaction(&compaction);
        }
        assert_eq!(
            bounded(compaction.wait()).await,
            CompactionOutcome::Cancelled
        );
        assert_eq!(queued(), usize::from(suspended));
        bounded(handle.task.cancel()).await;
    });
}

/// A manual compaction a busy turn takes over reports that it started
/// before it reports how it ended.
#[test]
fn manual_compaction_taken_over_by_a_turn_reports_started() {
    smol::block_on(async {
        let (entered, requests) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let provider: Arc<dyn Provider> = Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit: ProviderExit::Success,
        });
        let mut params = interactive_params(
            MakimaId::generate(),
            vec![Message::user(FIRST.into()), response(SECOND).message],
        );
        params.session_id = None;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let actor = bounded(handle.initialized_root())
            .await
            .unwrap()
            .actor()
            .unwrap();
        let _turn = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        bounded(requests.recv_async()).await.unwrap();
        let (output, events) = flume::unbounded();
        handle
            .control_tx
            .send_to(
                actor,
                InteractiveControl::ManualCompaction {
                    instructions: None,
                    output,
                    cancel: CancelToken::none(),
                },
            )
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(
            bounded(events.recv_async()).await.unwrap(),
            ManualCompactionEvent::Started
        );
        assert_eq!(
            bounded(events.recv_async()).await.unwrap(),
            ManualCompactionEvent::Completed
        );
        bounded(handle.task.cancel()).await;
    });
}

/// Records the messages of each request and answers with text.
/// Opens {session} from its saved file under {storage} with {registry}
/// and a provider that records each request.
async fn reopen(
    storage: &StateDir,
    session: Session<Message, makima_providers::TokenUsage, ToolOutput>,
    registry: Arc<ToolRegistry>,
) -> (InteractiveHandle, Arc<SessionJournal>, Receiver<Captured>) {
    let recorder = MockProvider::repeating(|| response(SAVED_OUTPUT));
    let requests = recorder.requests.clone();
    let (handle, journal) = reopen_on(storage, session, registry, recorder, false).await;
    (handle, journal, requests)
}

async fn reopen_on(
    storage: &StateDir,
    session: Session<Message, TokenUsage, ToolOutput>,
    registry: Arc<ToolRegistry>,
    provider: Arc<dyn Provider>,
    continue_turns: bool,
) -> (InteractiveHandle, Arc<SessionJournal>) {
    let session_id = session.id;
    let root_id = session.root_agent_id().unwrap();
    let writer = SessionWriter::open_session(storage, &session).unwrap();
    let claim: makima_storage::checkpoint::CheckpointClaim = Arc::new(|publication| {
        assert!(publication.try_publish());
        Ok(())
    });
    let recovered = crate::session::recovery::RecoveryCandidate::prepare_with_continuation(
        session,
        continue_turns,
    )
    .unwrap()
    .publish(
        &writer,
        makima_storage::checkpoint::CheckpointPublication::default(),
        claim,
    )
    .await
    .unwrap();
    let journal = recovered.journal();
    let mut params = interactive_params(session_id, Vec::new());
    params.root_id = Some(root_id);
    params.journal = Some(Arc::clone(&journal));
    params.registry = registry;
    let handle = spawn_interactive_with_binding(
        params,
        Box::new(move |model| Box::pin(async move { Ok(PreparedProvider { model, provider }) })),
        Some(recovered.session().history_snapshot()),
        None,
    );
    (handle, journal)
}

const RESENT_PROMPT: &str = "prompt whose request goes out again";

/// A session with one answered prompt, saved under {storage}.
fn answered_session(storage: &StateDir) -> Session<Message, TokenUsage, ToolOutput> {
    let mut session = Session::new(ModelId::parse(TEST_MODEL).unwrap(), &TEST_CWD);
    session.bind_root_id(AgentId::generate()).unwrap();
    session.push_message(Message::user(FIRST.into()));
    session.push_message(response(SECOND).message);
    session.save(storage).unwrap();
    session
}

async fn resident_root(handle: &InteractiveHandle) -> AgentActorHandle {
    let root = bounded(handle.initialized_root()).await.unwrap();
    root.actor().unwrap()
}

fn resend_request(actor: &AgentActorHandle, turn: TurnId) -> Result<TurnTicket, ActorError> {
    actor.submit(
        AgentInput::new(String::new(), Vec::new()),
        None,
        String::new(),
        SubmitWhen::Resend { turn }.into(),
    )
}

/// The last request of a saved session can be sent again after a restart.
/// The saved history then holds the new answer in place of what followed
/// that request, and the next restart offers the resend itself. A rewind
/// still lists each typed prompt once.
#[test_case(false ; "completed")]
#[test_case(true ; "cancelled")]
fn a_resend_replaces_the_saved_answer_across_restarts(cancelled: bool) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let session = answered_session(&storage);
        let session_id = session.id;
        let load =
            || Session::<Message, TokenUsage, ToolOutput>::load(session_id, &storage).unwrap();

        let (entered, started) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let gated = Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit: ProviderExit::Success,
        });
        let (handle, journal) =
            reopen_on(&storage, session, scripted_registry(), gated, false).await;
        let actor = resident_root(&handle).await;
        let input = AgentInput::new(RESENT_PROMPT.into(), Vec::new());
        let turn = bounded(handle.input_tx.admit(input)).await.unwrap();
        bounded(started.recv_async()).await.unwrap();
        if cancelled {
            actor.cancel_existing();
        } else {
            release.send(()).unwrap();
        }
        bounded(turn.wait()).await;
        bounded(journal.flush()).await.unwrap();
        bounded(handle.task.cancel()).await;

        let answered = load();
        let (sent, _) = answered.messages().split_at(3);
        assert_eq!(sent[2].first_text_content(), Some(RESENT_PROMPT));
        let (handle, journal, requests) = reopen(&storage, load(), scripted_registry()).await;
        let actor = resident_root(&handle).await;
        assert_eq!(actor.resendable_turn(), Some(turn.turn_id()));
        let resent = resend_request(&actor, turn.turn_id()).unwrap();
        assert!(matches!(
            bounded(resent.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(requests.try_recv().unwrap().messages, sent);
        bounded(journal.flush()).await.unwrap();
        bounded(handle.task.cancel()).await;

        let replaced = load();
        assert_eq!(
            replaced.messages(),
            [sent, &[response(SAVED_OUTPUT).message]].concat()
        );
        let (handle, ..) = reopen(&storage, replaced, scripted_registry()).await;
        let actor = resident_root(&handle).await;
        assert_eq!(actor.resendable_turn(), Some(resent.turn_id()));
        let rewind = handle.manager.root().unwrap().begin_rewind().unwrap();
        let prompts: Vec<_> = rewind
            .targets()
            .iter()
            .filter_map(|target| Some((target.prompt.as_ref()?.user_text()?, target.cut_off)))
            .collect();
        assert_eq!(prompts, [(FIRST, false), (RESENT_PROMPT, false)]);
        bounded(handle.task.cancel()).await;
    });
}

/// A turn that never ran sent no request and is not the agent's last work,
/// whether it waited with a message or with a resend. Only a resend, which a
/// plugin asks for, stays the latest ticket. The session file keeps all three.
#[test_case(false, true ; "message_removed")]
#[test_case(false, false ; "message_cancelled")]
#[test_case(true, true ; "resend_removed")]
#[test_case(true, false ; "resend_cancelled")]
fn a_turn_that_never_ran_keeps_the_last_request(resend: bool, removed: bool) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let session = answered_session(&storage);
        let session_id = session.id;
        let (handle, journal, requests) = reopen(&storage, session, scripted_registry()).await;
        let actor = resident_root(&handle).await;
        let checkpoints = actor.checkpoints();
        let (executed, go_on) = checkpoints.pause(ActorCheckpoint::AfterWorkExecution);
        let ran = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        bounded(executed.recv_async()).await.unwrap();
        // A starting runner drains too, so this waits until it has worked.
        let (drained, release) = checkpoints.pause(ActorCheckpoint::Drained);
        go_on.send(()).unwrap();
        bounded(ran.wait()).await;
        bounded(drained.recv_async()).await.unwrap();
        let last = |actor: &AgentActorHandle| {
            let latest = actor.snapshot().latest.map(|outcome| outcome.turn_id());
            let ticket = actor.latest_ticket().map(|ticket| ticket.turn_id());
            [latest, ticket, actor.resendable_turn()]
        };
        let ran = ran.turn_id();
        assert_eq!(last(&actor), [Some(ran); 3]);

        let waiting = if resend {
            resend_request(&actor, ran).unwrap()
        } else {
            bounded(handle.input_tx.admit(first_input())).await.unwrap()
        };
        if removed {
            let [submission] = &actor.pending_submissions()[..] else {
                panic!("only the new turn must wait");
            };
            assert!(actor.remove_submission(submission.id).is_some());
        } else {
            actor.cancel_turn(waiting.turn_id()).unwrap();
        }
        release.send(()).unwrap();
        assert!(matches!(
            bounded(waiting.wait()).await,
            TurnOutcome::Cancelled { .. }
        ));
        let ticket = if resend { waiting.turn_id() } else { ran };
        let expected = [ran, ticket, ran].map(Some);
        assert_eq!(last(&actor), expected);
        assert_eq!(requests.drain().count(), 1);
        bounded(journal.flush()).await.unwrap();
        bounded(handle.task.cancel()).await;

        let session = Session::load(session_id, &storage).unwrap();
        let (handle, ..) = reopen(&storage, session, scripted_registry()).await;
        assert_eq!(last(&resident_root(&handle).await), expected);
        bounded(handle.task.cancel()).await;
    });
}

#[derive(Clone, Copy)]
enum HistoryCut {
    Rewind,
    Compaction,
}

/// Only the last request of an idle agent can be sent again: a turn that
/// runs refuses it, and a later turn, a rewind or a compaction takes it
/// away.
#[test_case(HistoryCut::Rewind ; "rewind")]
#[test_case(HistoryCut::Compaction ; "compaction")]
fn a_resend_needs_an_idle_agent_and_its_last_request(cut: HistoryCut) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let (entered, started) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let gated = Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit: ProviderExit::Success,
        });
        let session = answered_session(&storage);
        let coordinator = coordinator(session.id, checkpoint());
        let (handle, _) = reopen_on(&storage, session, scripted_registry(), gated, false).await;
        let actor = resident_root(&handle).await;
        assert_eq!(actor.resendable_turn(), None);
        let start = async || {
            let turn = bounded(handle.input_tx.admit(first_input())).await.unwrap();
            bounded(started.recv_async()).await.unwrap();
            turn
        };
        let finish = async |turn: &TurnTicket| {
            release.send(()).unwrap();
            bounded(turn.wait()).await;
            assert_eq!(actor.resendable_turn(), Some(turn.turn_id()));
        };

        let first = start().await;
        assert_eq!(actor.resendable_turn(), None);
        assert!(matches!(
            resend_request(&actor, first.turn_id()),
            Err(ActorError::Busy)
        ));
        finish(&first).await;

        let second = start().await;
        finish(&second).await;
        assert!(matches!(
            resend_request(&actor, first.turn_id()),
            Err(ActorError::RequestGone)
        ));

        match cut {
            HistoryCut::Rewind => {
                let guard = handle.manager.root().unwrap().begin_rewind().unwrap();
                let prompt = guard.targets()[0].id.clone();
                bounded(guard.commit(prompt)).await.unwrap();
            }
            HistoryCut::Compaction => {
                let compaction =
                    handle
                        .control_tx
                        .compact_to(actor.clone(), None, CancelToken::none());
                bounded(compaction).await.result.unwrap();
            }
        }
        assert_eq!(actor.resendable_turn(), None);
        assert!(matches!(
            resend_request(&actor, second.turn_id()),
            Err(ActorError::RequestGone)
        ));
        bounded(handle.task.cancel()).await;
        coordinator.close().await.unwrap();
    });
}

/// A crash between the admission of a resend and its request changes
/// nothing: the turn sends the same request when the session opens again.
#[test]
fn a_resend_cut_off_by_a_crash_sends_the_same_request() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let mut session = answered_session(&storage);
        let root_id = session.root_agent_id().unwrap();
        let turn = TurnId::generate();
        let input = AgentInput {
            resend: session.message_id(0),
            ..AgentInput::new(String::new(), Vec::new())
        };
        for change in [
            StateChange::Admitted {
                turn,
                origin: StoredTurnOrigin::Plugin,
            },
            StateChange::TurnInput {
                turn,
                input: Some(serde_json::to_value(input).unwrap()),
                promoted: None,
                preambles: Vec::new(),
                after_message: None,
                policy_generation: None,
            },
        ] {
            session.push_state(StoredStateRecord {
                seq: session.next_state_seq(),
                agent: Some(root_id),
                generation: 0,
                change,
            });
        }
        session.save(&storage).unwrap();

        let recorder = MockProvider::repeating(|| response(SAVED_OUTPUT));
        let requests = recorder.requests.clone();
        let (handle, journal) =
            reopen_on(&storage, session, scripted_registry(), recorder, true).await;
        let root = bounded(handle.initialized_root()).await.unwrap();
        let outcome = bounded(root.turn_ticket(turn).unwrap().wait()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        let answered = [Message::user(FIRST.into()), response(SAVED_OUTPUT).message];
        assert_eq!(requests.try_recv().unwrap().messages, answered[..1]);
        assert_eq!(
            journal.snapshot().histories[&root_id].messages[..],
            answered
        );
        bounded(handle.task.cancel()).await;
    });
}

/// A crash while the repeated request is under way leaves the old answer in
/// the saved session. The turn repeats the request when the session opens
/// again, and still gives the answer back when that fails.
#[test]
fn a_crash_during_a_resend_keeps_the_answer_until_there_is_a_new_one() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let (session_id, turn) = resendable_session(&storage).await;
        let load =
            || Session::<Message, TokenUsage, ToolOutput>::load(session_id, &storage).unwrap();
        let answered = load().messages().to_vec();

        let (entered, started) = flume::unbounded();
        let (_release, released) = flume::unbounded();
        let gated = Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit: ProviderExit::Success,
        });
        let (handle, journal) =
            reopen_on(&storage, load(), scripted_registry(), gated, false).await;
        let actor = resident_root(&handle).await;
        let resent = resend_request(&actor, turn).unwrap().turn_id();
        bounded(started.recv_async()).await.unwrap();
        bounded(journal.flush()).await.unwrap();
        let crashed = load();
        assert_eq!(crashed.messages(), answered);
        bounded(handle.task.cancel()).await;

        let refusing = MockProvider::new(vec![Err(crate::AgentError::api(400, "refused"))]);
        let requests = refusing.requests.clone();
        let (handle, journal) =
            reopen_on(&storage, crashed, scripted_registry(), refusing, true).await;
        let root = bounded(handle.initialized_root()).await.unwrap();
        let outcome = bounded(root.turn_ticket(resent).unwrap().wait()).await;
        assert!(matches!(outcome, TurnOutcome::Failed { .. }));
        assert_eq!(
            requests.try_recv().unwrap().messages,
            answered[..answered.len() - 1]
        );
        assert_eq!(resident_root(&handle).await.resendable_turn(), Some(resent));
        bounded(journal.flush()).await.unwrap();
        assert_eq!(load().messages(), answered);
        bounded(handle.task.cancel()).await;
    });
}

/// A turn that goes on after a restart took its prompt before it, so there is
/// no new message to show for it.
#[test]
fn a_turn_continued_after_a_restart_shows_no_empty_message() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let session = answered_session(&storage);
        let session_id = session.id;
        let (entered, started) = flume::unbounded();
        let (_release, released) = flume::unbounded();
        let gated = Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit: ProviderExit::Success,
        });
        let (handle, journal) =
            reopen_on(&storage, session, scripted_registry(), gated, false).await;
        let turn = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        bounded(started.recv_async()).await.unwrap();
        bounded(journal.flush()).await.unwrap();
        let crashed =
            Session::<Message, TokenUsage, ToolOutput>::load(session_id, &storage).unwrap();
        bounded(handle.task.cancel()).await;

        let recorder = MockProvider::repeating(|| response(SAVED_OUTPUT));
        let (handle, _) = reopen_on(&storage, crashed, scripted_registry(), recorder, true).await;
        let root = bounded(handle.initialized_root()).await.unwrap();
        bounded(root.turn_ticket(turn.turn_id()).unwrap().wait()).await;
        let shown = sent(&handle.events).any(|envelope| {
            matches!(
                envelope.event,
                AgentEvent::QueueItemConsumed {
                    already_displayed: false,
                    ..
                }
            )
        });
        assert!(!shown);
        bounded(handle.task.cancel()).await;
    });
}

/// A resend saves the transcript in one record. One whose images pass the
/// limit of a record is saved all the same, because the writer shrinks them.
/// The store has a low limit here, as a debug build takes seconds to encode
/// images over the real one.
#[test]
fn a_resend_with_more_images_than_a_record_holds_is_saved() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let store = storage.store().unwrap();
        assert_eq!(store.max_write_bytes(), MAX_RECORD_BYTES);
        let image = noise_image(IMAGE_SIDE, IMAGE_SIDE);
        let limit = image.data.len() * 3 / 2;
        let store = GateStore::new(store, |_| Ok(())).with_max_write_bytes(limit);
        install(&storage, Arc::new(store));
        let mut session = answered_session(&storage);
        for _ in 0..2 {
            let images = vec![image.clone()];
            session.push_message(Message::user_with_images(FIRST.into(), images));
            session.push_message(response(SECOND).message);
        }
        session.save(&storage).unwrap();
        let session_id = session.id;
        let (handle, journal, _) = reopen(&storage, session, scripted_registry()).await;
        let actor = resident_root(&handle).await;
        let turn = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        bounded(turn.wait()).await;
        let resent = resend_request(&actor, turn.turn_id()).unwrap();
        assert!(matches!(
            bounded(resent.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        bounded(journal.flush()).await.unwrap();
        assert_eq!(journal.persistence_error(), None);
        bounded(handle.task.cancel()).await;
        let saved = Session::<Message, TokenUsage, ToolOutput>::load(session_id, &storage).unwrap();
        assert_eq!(saved.messages().len(), 8);
        let images: Vec<_> = saved
            .messages()
            .iter()
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                ContentBlock::Image { source } => Some(source),
                _ => None,
            })
            .collect();
        assert_eq!(images.len(), 2);
        assert!(images.iter().map(|image| image.data.len()).sum::<usize>() < limit);
        for image in images {
            assert!(compress_image(image, limit).is_some(), "unreadable image");
        }
    });
}

/// A restart finds notes in place of what was too large to save, and goes on
/// from there: the calls keep their results, a resend repeats the request, and a
/// rewind over the cut records survives the next restart.
#[test]
fn a_session_with_cut_records_goes_on_after_a_restart() {
    smol::block_on(async {
        const LIMIT: usize = 64 << 10;
        const CALL: &str = "large-call";
        const PATH: &str = "data.json";
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let store = GateStore::new(storage.store().unwrap(), |_| Ok(()));
        install(&storage, Arc::new(store.with_max_write_bytes(LIMIT)));
        let session = answered_session(&storage);
        let (session_id, root) = (session.id, session.root_agent_id().unwrap());
        let load =
            || Session::<Message, TokenUsage, ToolOutput>::load(session_id, &storage).unwrap();
        let large = "\"x\"\n".repeat(LIMIT);
        let call = Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use(
                CALL,
                "write",
                json!({ "path": PATH, "content": large }),
            )],
            ..Default::default()
        };
        let result = Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: CALL.into(),
                content: large.clone(),
                is_error: false,
            }],
            ..Default::default()
        };
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let messages = [
            Message::user(large.clone()),
            call,
            result,
            response(SECOND).message,
        ];
        let records = messages.map(|d| SessionRecord::Msg {
            id: MakimaId::generate(),
            agent: root,
            d,
        });
        writer.append(records.into()).await.unwrap();

        let opened = load();
        let cut = opened.messages()[2..].to_vec();
        let note = cut[0].first_text_content().unwrap().to_owned();
        assert!(note.contains(&large.len().to_string()), "{note:?}");
        let uses: Vec<_> = cut[1].tool_uses().collect();
        assert_eq!(
            uses,
            [(CALL, "write", &json!({ "path": PATH, "content": note }))]
        );
        assert!(matches!(
            &cut[2].content[..],
            [ContentBlock::ToolResult { tool_use_id, content, .. }]
                if tool_use_id == CALL && *content == note
        ));

        let (handle, journal, requests) = reopen(&storage, opened, scripted_registry()).await;
        let actor = resident_root(&handle).await;
        let turn = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        bounded(turn.wait()).await;
        let sent = requests.try_recv().unwrap().messages;
        assert_eq!(sent[2..6], cut);
        let resent = resend_request(&actor, turn.turn_id()).unwrap();
        assert!(matches!(
            bounded(resent.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(requests.try_recv().unwrap().messages, sent);

        let guard = handle.manager.root().unwrap().begin_rewind().unwrap();
        let prompts: Vec<_> = guard
            .targets()
            .iter()
            .filter_map(|target| target.prompt.as_ref()?.user_text())
            .collect();
        assert_eq!(prompts, [FIRST, &note, FIRST_MESSAGE]);
        let last = guard.targets()[2].id.clone();
        bounded(guard.commit(last)).await.unwrap();
        bounded(journal.flush()).await.unwrap();
        assert_eq!(journal.persistence_error(), None);
        bounded(handle.task.cancel()).await;
        assert_eq!(load().messages()[2..6], cut);
    });
}

/// Never gets its model ready.
struct StuckPreparation(flume::Sender<()>);

impl Provider for StuckPreparation {
    fn model_preparation(
        &self,
    ) -> Option<BoxFuture<'_, Result<&PreparedProvider, crate::AgentError>>> {
        Some(Box::pin(async {
            let _ = self.0.send(());
            future::pending().await
        }))
    }

    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, crate::AgentError>> {
        Box::pin(future::pending())
    }
}

/// Quitting stops a resend whose model is not ready yet. It repeats the same
/// request when the session opens again, without the answer it replaces, and
/// a message that joined it follows with the next request.
#[test]
fn a_resend_that_a_quit_stops_early_sends_the_same_request() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let (session_id, turn) = resendable_session(&storage).await;
        let load =
            || Session::<Message, TokenUsage, ToolOutput>::load(session_id, &storage).unwrap();
        let answered = load().messages().to_vec();

        let (entered, preparing) = flume::unbounded();
        let stuck = Arc::new(StuckPreparation(entered));
        let (handle, journal) =
            reopen_on(&storage, load(), scripted_registry(), stuck, false).await;
        let resent = resend_request(&resident_root(&handle).await, turn).unwrap();
        bounded(preparing.recv_async()).await.unwrap();
        let typed = AgentInput::new(TYPED_DURING_RESEND.into(), Vec::new());
        let joined = bounded(handle.input_tx.admit(typed)).await.unwrap();
        assert_eq!(joined.turn_id(), resent.turn_id());
        bounded(handle.manager.suspend(HANG_GUARD)).await;
        bounded(journal.flush()).await.unwrap();
        drop(handle);

        let recorder = MockProvider::repeating(|| response(SAVED_OUTPUT));
        let requests = recorder.requests.clone();
        let (handle, _) = reopen_on(&storage, load(), scripted_registry(), recorder, true).await;
        let root = bounded(handle.initialized_root()).await.unwrap();
        let continued = root.turn_ticket(resent.turn_id()).unwrap();
        assert!(matches!(
            bounded(continued.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(
            requests.try_recv().unwrap().messages,
            answered[..answered.len() - 1]
        );
        assert_eq!(
            prompts(&requests.try_recv().unwrap().messages, TYPED_DURING_RESEND),
            1
        );
        assert!(requests.is_empty());
        bounded(handle.task.cancel()).await;
    });
}

/// A saved session whose last request can be sent again, and the turn that
/// sent it.
async fn resendable_session(storage: &StateDir) -> (MakimaId, TurnId) {
    let session = answered_session(storage);
    let session_id = session.id;
    let (handle, journal, _) = reopen(storage, session, scripted_registry()).await;
    let input = AgentInput::new(RESENT_PROMPT.into(), Vec::new());
    let turn = bounded(handle.input_tx.admit(input)).await.unwrap();
    bounded(turn.wait()).await;
    bounded(journal.flush()).await.unwrap();
    bounded(handle.task.cancel()).await;
    (session_id, turn.turn_id())
}

/// How many of {messages} carry the user input {text}.
fn prompts(messages: &[Message], text: &str) -> usize {
    messages
        .iter()
        .filter(|message| {
            message
                .first_text_content()
                .is_some_and(|content| content.contains(text))
        })
        .count()
}

/// A turn cancelled while its pre-turn compaction runs keeps the input
/// it accepted, its prompt and a follow-up that joined it meanwhile:
/// after a reopen each is in the saved history once, and the next turn
/// sends them. Both cuts keep them: the actor-wide one and the
/// turn-scoped one ACP's `session/cancel` sends.
#[test_case(false ; "actor_cut")]
#[test_case(true ; "turn_scoped")]
fn cancelled_pre_turn_compaction_keeps_the_prompt(turn_scoped: bool) {
    const OVER_THRESHOLD_CHARS: usize = 1_000_000;
    const PROMPT: &str = "prompt accepted before the compaction";
    const FOLLOW_UP: &str = "follow-up joined during the compaction";
    const RAISED: &str = "strategy released";
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let mut session = Session::<Message, makima_providers::TokenUsage, ToolOutput>::new(
            ModelId::parse(TEST_MODEL).unwrap(),
            &TEST_CWD,
        );
        session.bind_root_id(AgentId::generate()).unwrap();
        session.push_message(Message::user(FIRST.into()));
        session.push_message(response(&"x".repeat(OVER_THRESHOLD_CHARS)).message);
        let session_id = session.id;
        session.save(&storage).unwrap();
        let registry = Arc::new(ToolRegistry::new());
        let (strategy_entered, strategy_started) = flume::unbounded();
        let (_strategy_release, strategy_released) = flume::unbounded();
        registry.set_compaction_strategy(ScriptedStrategy::new(Script::RaiseWhenReleased(
            strategy_entered,
            strategy_released,
            RAISED.into(),
        )));
        let (handle, journal, requests) = reopen(&storage, session, Arc::clone(&registry)).await;
        let actor = bounded(handle.initialized_root())
            .await
            .unwrap()
            .actor()
            .unwrap();
        let turn = bounded(
            handle
                .input_tx
                .admit(AgentInput::new(PROMPT.into(), Vec::new())),
        )
        .await
        .unwrap();
        bounded(strategy_started.recv_async()).await.unwrap();
        let joined = bounded(
            handle
                .input_tx
                .admit(AgentInput::new(FOLLOW_UP.into(), Vec::new())),
        )
        .await
        .unwrap();
        assert_eq!(joined.turn_id(), turn.turn_id());
        if turn_scoped {
            handle
                .cancellation
                .cancel(CancelScope::Turn(turn.clone()))
                .unwrap();
        } else {
            actor.cancel_existing();
        }
        assert!(matches!(
            bounded(turn.wait()).await,
            TurnOutcome::Cancelled { .. }
        ));
        assert!(requests.is_empty());
        bounded(journal.flush()).await.unwrap();
        bounded(handle.task.cancel()).await;

        let saved = Session::<Message, makima_providers::TokenUsage, ToolOutput>::load(
            session_id, &storage,
        )
        .unwrap();
        assert_eq!(prompts(saved.messages(), PROMPT), 1);
        assert_eq!(prompts(saved.messages(), FOLLOW_UP), 1);
        let registry = Arc::new(ToolRegistry::new());
        ScriptedStrategy::install(&registry);
        let (handle, _, requests) = reopen(&storage, saved, registry).await;
        bounded(handle.initialized_root()).await.unwrap();
        let next = bounded(
            handle
                .input_tx
                .admit(AgentInput::new(NEXT_PROMPT.into(), Vec::new())),
        )
        .await
        .unwrap();
        assert!(matches!(
            bounded(next.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        let request = requests.try_recv().unwrap().messages;
        assert_eq!(prompts(&request, PROMPT), 1);
        assert_eq!(prompts(&request, FOLLOW_UP), 1);
        assert_eq!(prompts(&request, NEXT_PROMPT), 1);
        bounded(handle.task.cancel()).await;
    });
}

const ATTACHING_PROBE: &str = "attaching_probe";
/// Request reconciles before the post-tool decision: before the turn,
/// before its first request, and after its tool round.
const ATTACH_ON_RECONCILE: usize = 3;
/// About 110k tokens: over the threshold of the test model's 128k
/// window, and inside the window.
const LARGE_SCHEMA_CHARS: usize = 440_000;

/// An opt-in tool with a schema large enough alone to cross the
/// threshold, which its controller attaches on its
/// [`ATTACH_ON_RECONCILE`]th request reconcile.
struct AttachingProbe {
    registry: std::sync::Weak<ToolRegistry>,
    reconciles: AtomicUsize,
}

impl crate::tools::Tool for AttachingProbe {
    fn name(&self) -> &str {
        ATTACHING_PROBE
    }

    fn description(&self, _: &crate::tools::DescriptionContext) -> std::borrow::Cow<'_, str> {
        "x".repeat(LARGE_SCHEMA_CHARS).into()
    }

    fn schema(&self) -> Value {
        serde_json::json!({ "type": "object", "properties": {} })
    }

    fn enabled_by_default(&self) -> bool {
        false
    }

    fn has_lifecycle_controller(&self) -> bool {
        true
    }

    fn reconcile<'a>(
        &'a self,
        root: AgentRef,
        trigger: crate::actor::ToolLifecycleTrigger,
    ) -> BoxFuture<'a, Result<(), String>> {
        let attach = matches!(trigger, crate::actor::ToolLifecycleTrigger::Request)
            && self.reconciles.fetch_add(1, Ordering::SeqCst) + 1 == ATTACH_ON_RECONCILE;
        let result = match self.registry.upgrade() {
            Some(registry) if attach => {
                let manager = root.manager();
                let owner = CancelToken::none();
                let revision = MakimaId::generate();
                registry
                    .get(ATTACHING_PROBE)
                    .ok_or_else(|| ATTACHING_PROBE.to_owned())
                    .and_then(|entry| manager.begin_tool_transition(root.id(), entry, &owner))
                    .and_then(|transition| {
                        manager.finish_tool_transition(
                            root.id(),
                            ATTACHING_PROBE,
                            &transition,
                            Some((revision, revision)),
                        )
                    })
                    .and_then(|_| {
                        manager.set_tool_attachment(
                            root.id(),
                            &registry,
                            ATTACHING_PROBE,
                            ATTACHING_PROBE,
                            &owner,
                            true,
                        )
                    })
            }
            _ => Ok(()),
        };
        Box::pin(std::future::ready(result))
    }

    fn parse(
        &self,
        _: &Value,
    ) -> Result<Box<dyn crate::tools::ToolInvocation>, crate::tools::ParseError> {
        unreachable!("the probe is never called")
    }
}

/// A tool the round attaches counts toward the size the post-tool check
/// compares with the threshold, so the compaction runs before the next
/// request instead of sending it over the threshold.
#[test]
fn tool_attached_during_round_counts_toward_post_tool_compaction() {
    smol::block_on(async {
        let calling = StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(
                    "t1",
                    "missing_tool",
                    serde_json::json!({}),
                )],
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(StopReason::ToolUse),
        };
        let provider: Arc<dyn Provider> =
            MockProvider::replying_then(vec![response(FIRST), calling], || response(SAVED_OUTPUT));
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.session_id = None;
        params.profile.tool_attachments = true;
        let registry = Arc::new(ToolRegistry::new());
        let strategy = ScriptedStrategy::install(&registry);
        registry
            .register(
                Arc::new(AttachingProbe {
                    registry: Arc::downgrade(&registry),
                    reconciles: AtomicUsize::new(0),
                }),
                crate::tools::ToolSource::Lua {
                    plugin: Arc::from(ATTACHING_PROBE),
                },
            )
            .unwrap();
        params.registry = Arc::clone(&registry);
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        handle.manager.enable_tool_attachments();
        let transition = handle
            .manager
            .begin_tool_transition(
                root.id(),
                registry.get(ATTACHING_PROBE).unwrap(),
                &CancelToken::none(),
            )
            .unwrap();
        handle
            .manager
            .finish_tool_transition(
                root.id(),
                ATTACHING_PROBE,
                &transition,
                Some((MakimaId::generate(), MakimaId::generate())),
            )
            .unwrap();
        for text in [FIRST, NEXT_PROMPT] {
            let turn = bounded(
                handle
                    .input_tx
                    .admit(AgentInput::new(text.into(), Vec::new())),
            )
            .await
            .unwrap();
            assert!(matches!(
                bounded(turn.wait()).await,
                TurnOutcome::Completed { .. }
            ));
        }
        assert_eq!(strategy.calls.lock().unwrap().len(), 1);
        bounded(handle.task.cancel()).await;
    });
}

const RECONCILE_PROBE: &str = "reconcile_probe";

/// Reports, each time a request reconciles it, how many compactions the
/// strategy had run by then.
struct ReconcileProbe {
    strategy: Arc<ScriptedStrategy>,
    reconciled: flume::Sender<usize>,
}

impl crate::tools::Tool for ReconcileProbe {
    fn name(&self) -> &str {
        RECONCILE_PROBE
    }

    fn description(&self, _: &crate::tools::DescriptionContext) -> std::borrow::Cow<'_, str> {
        "reconcile probe".into()
    }

    fn schema(&self) -> Value {
        serde_json::json!({ "type": "object", "properties": {} })
    }

    fn enabled_by_default(&self) -> bool {
        false
    }

    fn has_lifecycle_controller(&self) -> bool {
        true
    }

    fn reconcile<'a>(
        &'a self,
        _: AgentRef,
        trigger: crate::actor::ToolLifecycleTrigger,
    ) -> BoxFuture<'a, Result<(), String>> {
        if matches!(trigger, crate::actor::ToolLifecycleTrigger::Request) {
            let _ = self
                .reconciled
                .send(self.strategy.calls.lock().unwrap().len());
        }
        Box::pin(std::future::ready(Ok(())))
    }

    fn parse(
        &self,
        _: &Value,
    ) -> Result<Box<dyn crate::tools::ToolInvocation>, crate::tools::ParseError> {
        unreachable!("the probe is never called")
    }
}

/// A pre-turn compaction reconciles conditional tools before it measures
/// or captures the request, as the request itself would.
#[test]
fn pre_turn_compaction_reconciles_request_tools_first() {
    const OVER_THRESHOLD_CHARS: usize = 1_000_000;
    smol::block_on(async {
        let (provider, _requests) = recording();
        let mut params = interactive_params(
            MakimaId::generate(),
            vec![
                Message::user(SECOND.into()),
                response(&"x".repeat(OVER_THRESHOLD_CHARS)).message,
            ],
        );
        params.session_id = None;
        let registry = Arc::new(ToolRegistry::new());
        let strategy = ScriptedStrategy::install(&registry);
        let (reconciled, reconciles) = flume::unbounded();
        registry
            .register(
                Arc::new(ReconcileProbe {
                    strategy: Arc::clone(&strategy),
                    reconciled,
                }),
                crate::tools::ToolSource::Lua {
                    plugin: Arc::from(RECONCILE_PROBE),
                },
            )
            .unwrap();
        params.registry = Arc::clone(&registry);
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        handle.manager.enable_tool_attachments();
        let owner = CancelToken::none();
        let transition = handle
            .manager
            .begin_tool_transition(root.id(), registry.get(RECONCILE_PROBE).unwrap(), &owner)
            .unwrap();
        handle
            .manager
            .finish_tool_transition(
                root.id(),
                RECONCILE_PROBE,
                &transition,
                Some((MakimaId::generate(), MakimaId::generate())),
            )
            .unwrap();
        root.actor().unwrap().cancel_existing();
        let turn = bounded(
            handle
                .input_tx
                .admit(AgentInput::new(NEXT_PROMPT.into(), Vec::new())),
        )
        .await
        .unwrap();
        assert!(matches!(
            bounded(turn.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(strategy.calls.lock().unwrap().len(), 1);
        assert_eq!(reconciles.try_recv(), Ok(0));
        bounded(handle.task.cancel()).await;
    });
}

/// A follow-up submitted right after a failing turn took its last
/// instructions cannot join that turn, whose admission closed in the same
/// step: it becomes a turn of its own, whose input then reaches the
/// history once.
#[test]
fn follow_up_after_final_take_is_not_lost() {
    const OVER_THRESHOLD_CHARS: usize = 1_000_000;
    const LATE: &str = "follow-up submitted after the final take";
    const RAISED: &str = "strategy gave up";
    smol::block_on(async {
        let (entered_tx, entered) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let (provider, _requests) = recording();
        let mut params = interactive_params(
            MakimaId::generate(),
            vec![
                Message::user(SECOND.into()),
                response(&"x".repeat(OVER_THRESHOLD_CHARS)).message,
            ],
        );
        params.session_id = None;
        let registry = Arc::new(ToolRegistry::new());
        registry.set_compaction_strategy(ScriptedStrategy::new(Script::RaiseWhenReleased(
            entered_tx,
            released,
            RAISED.into(),
        )));
        params.registry = registry;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let first = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        bounded(entered.recv_async()).await.unwrap();
        let actor = bounded(handle.initialized_root())
            .await
            .unwrap()
            .actor()
            .unwrap();
        let (late_tx, late) = flume::bounded(1);
        let submitter = actor.clone();
        actor
            .checkpoints()
            .probe(ActorCheckpoint::AfterInstructionTake, move || {
                let (ticket, _) = submitter
                    .submit_presented(
                        AgentInput::new(LATE.into(), Vec::new()),
                        None,
                        String::new(),
                        TurnAdmissionOptions::default(),
                    )
                    .unwrap();
                late_tx.send(ticket).unwrap();
            });
        release.send(()).unwrap();
        assert!(matches!(
            bounded(first.wait()).await,
            TurnOutcome::Failed { .. }
        ));
        let late = bounded(late.recv_async()).await.unwrap();
        assert_ne!(late.turn_id(), first.turn_id());
        bounded(entered.recv_async()).await.unwrap();
        release.send(()).unwrap();
        assert!(matches!(
            bounded(late.wait()).await,
            TurnOutcome::Failed { .. }
        ));
        assert_eq!(kept(&actor.committed_history(), &[LATE]), [LATE]);
        bounded(handle.task.cancel()).await;
    });
}

/// Calls a tool with a reply over the threshold, after letting a
/// follow-up join while it streams, then answers plainly and records
/// what it was sent.
struct ToolRoundProvider {
    streaming: flume::Sender<()>,
    release: Receiver<()>,
    sent: flume::Sender<Vec<Message>>,
    calls: AtomicUsize,
}

impl Provider for ToolRoundProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, crate::AgentError>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::SeqCst) > 0 {
                self.sent.send_async(messages.to_vec()).await.unwrap();
                return Ok(response(SAVED_OUTPUT));
            }
            self.streaming.send_async(()).await.unwrap();
            self.release.recv_async().await.unwrap();
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::tool_use(
                        "t1",
                        "missing_tool",
                        serde_json::json!({}),
                    )],
                    ..Default::default()
                },
                usage: TokenUsage {
                    input: model.context_window,
                    ..TokenUsage::default()
                },
                stop_reason: Some(StopReason::ToolUse),
            })
        })
    }
}

/// The report of a subagent starts a turn of the main agent. What the user
/// types while that turn works reaches its next request, after the results of
/// its tools.
#[test]
fn a_message_reaches_the_next_request_of_the_turn_of_a_child_report() {
    const REPORT: &str = "report of the subagent";
    const MESSAGE: &str = "typed while the report is handled";
    smol::block_on(async {
        let (streaming_tx, streaming) = flume::unbounded();
        let (release_stream, stream_released) = flume::unbounded();
        let (sent_tx, sent) = flume::unbounded();
        let provider: Arc<dyn Provider> = Arc::new(ToolRoundProvider {
            streaming: streaming_tx,
            release: stream_released,
            sent: sent_tx,
            calls: AtomicUsize::new(0),
        });
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.session_id = None;
        params.config.auto_compact = false;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let actor = root.actor().unwrap();
        actor.receive_report(REPORT).unwrap();
        bounded(streaming.recv_async()).await.unwrap();
        let turn = actor.latest_ticket().unwrap();

        let input = AgentInput::new(MESSAGE.into(), Vec::new());
        let ticket = bounded(handle.input_tx.admit(input)).await.unwrap();
        assert_eq!(ticket.turn_id(), turn.turn_id());
        release_stream.send(()).unwrap();

        let request = bounded(sent.recv_async()).await.unwrap();
        let [report, _, tool_result, message] = &request[..] else {
            panic!("{request:?}");
        };
        assert!(report.is_observation());
        assert!(report.first_text_content().unwrap().contains(REPORT));
        assert!(matches!(
            tool_result.content[..],
            [ContentBlock::ToolResult { .. }]
        ));
        assert_eq!(message.display_text.as_deref(), Some(MESSAGE));
        assert!(matches!(
            bounded(turn.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        bounded(actor.runtime_barrier()).await.unwrap();
        assert!(sent.is_empty(), "one turn answers both");
        bounded(handle.task.cancel()).await;
    });
}

/// A stop of the whole session keeps what the user said to the turn it ends, and
/// nobody goes on before the user writes again.
#[test_case(TurnOrigin::Internal; "turn_of_a_report")]
#[test_case(TurnOrigin::User; "turn_of_a_user")]
#[test_case(TurnOrigin::Plugin; "follow_up_of_a_plugin")]
fn a_stop_keeps_the_message_that_joined_the_turn(started_by: TurnOrigin) {
    const REPORT: &str = "report of the subagent";
    const FOLLOW_UP: &str = "follow-up of a plugin";
    const MESSAGE: &str = "typed before the stop";
    smol::block_on(async {
        let (streaming_tx, streaming) = flume::unbounded();
        let (_release_stream, stream_released) = flume::unbounded();
        let (sent_tx, requests) = flume::unbounded();
        let provider = Arc::new(RefusingProvider {
            streaming: streaming_tx,
            release: stream_released,
            sent: sent_tx,
            calls: AtomicUsize::new(0),
        });
        let refusing: Arc<dyn Provider> = Arc::clone(&provider) as Arc<dyn Provider>;
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.session_id = None;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move {
                    Ok(PreparedProvider {
                        model,
                        provider: refusing,
                    })
                })
            }),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let actor = root.actor().unwrap();
        match started_by {
            TurnOrigin::Internal => actor.receive_report(REPORT).unwrap(),
            TurnOrigin::Plugin => {
                provider.calls.store(1, Ordering::SeqCst);
                let first = bounded(handle.input_tx.admit(first_input())).await.unwrap();
                bounded(first.wait()).await;
                bounded(actor.runtime_barrier()).await.unwrap();
                requests.recv().unwrap();
                provider.calls.store(0, Ordering::SeqCst);
                actor.follow_up(FOLLOW_UP).unwrap();
            }
            _ => {
                bounded(handle.input_tx.admit(first_input())).await.unwrap();
            }
        }
        bounded(streaming.recv_async()).await.unwrap();
        let input = AgentInput::new(MESSAGE.into(), Vec::new());
        let turn = bounded(handle.input_tx.admit(input)).await.unwrap();
        assert_eq!(turn.turn_id(), actor.latest_ticket().unwrap().turn_id());

        handle.manager.stop_turns();

        assert!(matches!(
            bounded(turn.wait()).await,
            TurnOutcome::Cancelled { .. }
        ));
        assert!(
            bounded(actor.runtime_barrier())
                .await
                .unwrap()
                .is_quiescent()
        );
        assert_eq!(kept(&actor.committed_history(), &[MESSAGE]), [MESSAGE]);
        assert!(requests.is_empty(), "nobody goes on");
        bounded(handle.task.cancel()).await;
    });
}

/// The main agent finishes while its subagents work, also in the turn of a
/// report that a message joined.
#[test]
fn a_joined_report_turn_of_the_main_agent_does_not_wait_for_running_subagents() {
    const REPORT: &str = "report of the subagent";
    const WORK: &str = "work that goes on";
    const MESSAGE: &str = "typed while the report is handled";
    smol::block_on(async {
        let (streaming_tx, streaming) = flume::unbounded();
        let (release_stream, stream_released) = flume::unbounded();
        let (sent_tx, sent) = flume::unbounded();
        let provider: Arc<dyn Provider> = Arc::new(ToolRoundProvider {
            streaming: streaming_tx,
            release: stream_released,
            sent: sent_tx,
            calls: AtomicUsize::new(0),
        });
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.session_id = None;
        params.config.auto_compact = false;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let actor = root.actor().unwrap();
        let config = actor.effective_config().unwrap().as_ref().clone();
        let child = bounded(handle.manager.spawn_child_trusted_with_config(
            &root,
            config,
            Default::default(),
            Vec::new(),
            None,
            |_| {
                let working = MockBackend::STRICT
                    .with_turn(|_, _, _, _| Box::pin(future::pending::<BackendResult>()));
                Ok::<_, String>(Box::new(working) as Box<dyn ActorBackend>)
            },
        ))
        .await
        .unwrap();
        let child = child.actor().unwrap();
        child.configure_parent_delivery(true).unwrap();
        let work = AgentInput::new(WORK.into(), Vec::new());
        let working = child
            .submit(work, None, WORK.into(), Default::default())
            .unwrap();

        actor.receive_report(REPORT).unwrap();
        bounded(streaming.recv_async()).await.unwrap();
        let input = AgentInput::new(MESSAGE.into(), Vec::new());
        let turn = bounded(handle.input_tx.admit(input)).await.unwrap();
        assert_eq!(turn.turn_id(), actor.latest_ticket().unwrap().turn_id());
        release_stream.send(()).unwrap();

        assert!(matches!(
            bounded(turn.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert!(working.peek().is_none());
        assert_eq!(sent.len(), 1);
        bounded(handle.task.cancel()).await;
    });
}

/// The model never saw it, so its sender has it again. A stop keeps it for the
/// next time that somebody writes.
#[test_case(false; "cancel")]
#[test_case(true; "stop")]
fn a_message_that_waits_for_a_free_place_is_not_lost(stop: bool) {
    const WORK: &str = "work that goes on";
    smol::block_on(async {
        let (provider, sent) = recording();
        let session_id = MakimaId::generate();
        let coordinator = coordinator(session_id, checkpoint());
        let binding = coordinator_binding(coordinator.clone(), Arc::clone(&provider));
        let mut params = interactive_params(session_id, Vec::new());
        params.config.max_concurrent_agent_turns = 1;
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
            Some(binding),
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let actor = root.actor().unwrap();
        let config = actor.effective_config().unwrap().as_ref().clone();
        let (working_tx, working) = flume::unbounded();
        let child = bounded(handle.manager.spawn_child_trusted_with_config(
            &root,
            config,
            Default::default(),
            Vec::new(),
            None,
            |_| {
                let backend = MockBackend::STRICT.with_turn(move |_, _, _, _| {
                    working_tx.send(()).unwrap();
                    Box::pin(future::pending::<BackendResult>())
                });
                Ok::<_, String>(Box::new(backend) as Box<dyn ActorBackend>)
            },
        ))
        .await
        .unwrap();
        let work = AgentInput::new(WORK.into(), Vec::new());
        let child = child.actor().unwrap();
        child
            .submit(work, None, WORK.into(), Default::default())
            .unwrap();
        bounded(working.recv_async()).await.unwrap();

        let turn = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        let message = actor.pending_submissions()[0].id;
        bounded(async {
            while !matches!(actor.status(), ActorStatus::Running(_)) {
                smol::future::yield_now().await;
            }
        })
        .await;
        if stop {
            handle.manager.stop_turns();
        } else {
            handle.manager.local_cancel(root.id(), 0).unwrap();
            assert!(matches!(
                bounded(turn.wait()).await,
                TurnOutcome::Cancelled { .. }
            ));
        }
        bounded(actor.runtime_barrier()).await.unwrap();
        assert_eq!(turn.has_dropped(message), !stop);
        let view = handle.manager.journal().snapshot().fold().unwrap();
        let scope = &view.scopes[&Some(root.id())];
        assert_eq!(scope.turn_inputs.contains_key(&turn.turn_id()), stop);
        assert_eq!(scope.input_held, stop);
        assert!(sent.is_empty());
        bounded(handle.task.cancel()).await;
        coordinator.close().await.unwrap();
    });
}

/// Refuses the first request once released, then answers plainly.
struct RefusingProvider {
    streaming: flume::Sender<()>,
    release: Receiver<()>,
    sent: flume::Sender<Vec<Message>>,
    calls: AtomicUsize,
}

impl Provider for RefusingProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, crate::AgentError>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::SeqCst) > 0 {
                self.sent.send(messages.to_vec()).unwrap();
                return Ok(response(SAVED_OUTPUT));
            }
            self.streaming.send_async(()).await.unwrap();
            self.release.recv_async().await.unwrap();
            Err(crate::AgentError::Config {
                message: HEADLESS_PROVIDER_ERROR.into(),
            })
        })
    }
}

/// The provider fails while a message waits for the next request. There is no
/// such request, so the message goes to the history and the transcript, and
/// the next turn sends it.
#[test_case(true; "turn_of_a_report")]
#[test_case(false; "turn_of_a_user")]
fn a_message_that_waits_when_the_provider_fails_reaches_the_next_request(report: bool) {
    const REPORT: &str = "report of the subagent";
    const MESSAGE: &str = "typed while the request streams";
    smol::block_on(async {
        let (streaming_tx, streaming) = flume::unbounded();
        let (release_stream, stream_released) = flume::unbounded();
        let (sent_tx, requests) = flume::unbounded();
        let provider: Arc<dyn Provider> = Arc::new(RefusingProvider {
            streaming: streaming_tx,
            release: stream_released,
            sent: sent_tx,
            calls: AtomicUsize::new(0),
        });
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.session_id = None;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let actor = root.actor().unwrap();
        if report {
            actor.receive_report(REPORT).unwrap();
        } else {
            bounded(handle.input_tx.admit(first_input())).await.unwrap();
        }
        bounded(streaming.recv_async()).await.unwrap();
        let input = AgentInput::new(MESSAGE.into(), Vec::new());
        let turn = actor
            .submit(input, None, MESSAGE.into(), Default::default())
            .unwrap();
        assert_eq!(turn.turn_id(), actor.latest_ticket().unwrap().turn_id());
        release_stream.send(()).unwrap();
        assert!(matches!(
            bounded(turn.wait()).await,
            TurnOutcome::Failed { .. }
        ));

        assert_eq!(kept(&actor.committed_history(), &[MESSAGE]), [MESSAGE]);
        assert!(actor.pending_submissions().is_empty());
        let shown: Vec<_> = sent(&handle.events)
            .filter_map(|envelope| match envelope.event {
                AgentEvent::QueueItemConsumed {
                    text,
                    already_displayed: false,
                    ..
                } => Some(text == MESSAGE),
                AgentEvent::TurnOutcome(_) => Some(false),
                _ => None,
            })
            .collect();
        assert_eq!(shown, [true, false], "shown once, before the turn ends");

        let next = AgentInput::new(NEXT_PROMPT.into(), Vec::new());
        let next = bounded(handle.input_tx.admit(next)).await.unwrap();
        let request = bounded(requests.recv_async()).await.unwrap();
        assert_eq!(
            kept(&request, &[MESSAGE, NEXT_PROMPT]),
            [MESSAGE, NEXT_PROMPT]
        );
        bounded(next.wait()).await;
        bounded(handle.task.cancel()).await;
    });
}

/// A turn is cancelled while it starts, so either side can come first. A
/// message that joined it sees one end in every case.
#[test]
fn a_joined_turn_ends_once_however_a_cancel_races_its_start() {
    const ROUNDS: usize = 64;
    const REPORT: &str = "report of the subagent";
    const MESSAGE: &str = "typed before the turn started";
    smol::block_on(async {
        let (provider, _requests) = recording();
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.session_id = None;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let actor = root.actor().unwrap();
        for round in 0..ROUNDS {
            let (popped, start) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
            actor.receive_report(REPORT).unwrap();
            bounded(popped.recv_async()).await.unwrap();
            let input = AgentInput::new(MESSAGE.into(), Vec::new());
            let turn = bounded(handle.input_tx.admit(input)).await.unwrap();
            assert_eq!(actor.latest_ticket().unwrap().turn_id(), turn.turn_id());

            let ready = Arc::new(Barrier::new(2));
            let cancel = thread::spawn({
                let (actor, turn, ready) = (actor.clone(), turn.turn_id(), Arc::clone(&ready));
                move || {
                    ready.wait();
                    let _ = actor.cancel_turn(turn);
                }
            });
            ready.wait();
            start.send(()).unwrap();
            cancel.join().unwrap();
            bounded(turn.wait()).await;
            bounded(handle.manager.wait_settled()).await;

            let ends = sent(&handle.events)
                .filter(|envelope| {
                    matches!(&envelope.event, AgentEvent::TurnOutcome(outcome)
                        if outcome.turn_id() == turn.turn_id())
                })
                .count();
            assert_eq!(ends, 1, "round {round}: {:?}", turn.peek());
        }
        bounded(handle.task.cancel()).await;
    });
}

/// A follow-up that joins while the model streams is still waiting when
/// the compaction after the tool round fails the turn; it goes to the
/// history after that round, once, and the next turn sends it to the
/// model before its own input.
#[test]
fn follow_up_joined_before_failing_tool_round_compaction_survives() {
    const FOLLOW_UP: &str = "follow-up typed while streaming";
    const RAISED: &str = "strategy gave up";
    smol::block_on(async {
        let (entered_tx, entered) = flume::unbounded();
        let (release_strategy, strategy_released) = flume::unbounded();
        let (streaming_tx, streaming) = flume::unbounded();
        let (release_stream, stream_released) = flume::unbounded();
        let (sent_tx, sent) = flume::unbounded();
        let provider: Arc<dyn Provider> = Arc::new(ToolRoundProvider {
            streaming: streaming_tx,
            release: stream_released,
            sent: sent_tx,
            calls: AtomicUsize::new(0),
        });
        let mut params = interactive_params(MakimaId::generate(), Vec::new());
        params.session_id = None;
        let registry = Arc::new(ToolRegistry::new());
        registry.set_compaction_strategy(ScriptedStrategy::new(Script::RaiseWhenReleased(
            entered_tx,
            strategy_released,
            RAISED.into(),
        )));
        params.registry = registry;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let admit = |text: &str| {
            handle
                .input_tx
                .admit(AgentInput::new(text.into(), Vec::new()))
        };
        let first = bounded(handle.input_tx.admit(first_input())).await.unwrap();
        bounded(streaming.recv_async()).await.unwrap();
        let follow_up = bounded(admit(FOLLOW_UP)).await.unwrap();
        assert_eq!(follow_up.turn_id(), first.turn_id());
        release_stream.send(()).unwrap();
        bounded(entered.recv_async()).await.unwrap();
        release_strategy.send(()).unwrap();
        assert!(matches!(
            bounded(first.wait()).await,
            TurnOutcome::Failed { .. }
        ));
        let next = bounded(admit(NEXT_PROMPT)).await.unwrap();
        let retried = bounded(sent.recv_async()).await.unwrap();
        assert_eq!(
            kept(&retried, &[FOLLOW_UP, NEXT_PROMPT]),
            [FOLLOW_UP, NEXT_PROMPT]
        );
        assert!(matches!(
            bounded(next.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        bounded(handle.task.cancel()).await;
    });
}

#[test]
fn compact_to_no_strategy_reports_error() {
    smol::block_on(async {
        let (provider, requests) = recording();
        let mut params =
            interactive_params(MakimaId::generate(), vec![Message::user(SECOND.into())]);
        params.session_id = None;
        params.registry = Arc::new(ToolRegistry::new());
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let actor = root.actor().unwrap();
        let settlements = actor.subscribe_events();
        let result = bounded(handle.control_tx.compact_to(
            actor.clone(),
            None,
            CancelToken::none(),
        ))
        .await;
        assert_eq!(result.result, Err(CompactionError::NoStrategy.to_string()));
        bounded(actor.runtime_barrier()).await.unwrap();
        assert_eq!(
            compaction_settlements(&settlements),
            [CompactionStatus::Failed]
        );
        assert!(requests.try_recv().is_err());
        assert_eq!(
            actor
                .committed_history()
                .iter()
                .map(|message| message.first_text_content())
                .collect::<Vec<_>>(),
            [Some(SECOND)]
        );
        bounded(handle.task.cancel()).await;
    });
}

/// A `/compact` that spends and then fails reports that spend with its
/// result, and marks its `CompactionDone` as reported so no turn's result
/// counts it again. One a plugin queues has no such result, so its spend
/// is left for the turn results.
#[test_case(true ; "compact_command_reports_its_spend")]
#[test_case(false ; "plugin_compaction_leaves_its_spend_to_turns")]
fn compaction_spend_is_reported_once(command: bool) {
    const COMPACTION_COST: f64 = 0.75;
    const RAISED: &str = "no valid handoff";
    smol::block_on(async {
        let (provider, _requests) = recording();
        let answered = vec![
            Message::user(SECOND.into()),
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: SECOND.into(),
                }],
                ..Default::default()
            },
        ];
        let mut params = interactive_params(MakimaId::generate(), answered);
        params.session_id = None;
        let registry = Arc::new(ToolRegistry::new());
        registry.set_compaction_strategy(ScriptedStrategy::new(Script::RaiseAfterSpending(
            COMPACTION_COST,
            RAISED.into(),
        )));
        params.registry = registry;
        let handle = spawn_nonpersistent_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
        );
        let root = bounded(handle.initialized_root()).await.unwrap();
        let actor = root.actor().unwrap();
        if command {
            let report = bounded(handle.control_tx.compact_to(
                actor.clone(),
                None,
                CancelToken::none(),
            ))
            .await;
            assert!(report.result.unwrap_err().contains(RAISED));
            assert_eq!(report.cost, Some(COMPACTION_COST));
        } else {
            let run_id = actor.reserve_presentation(actor.presentation_id());
            let queued = actor.push_compact(run_id, None).unwrap();
            assert_eq!(
                bounded(queued.wait()).await.status(),
                CompactionStatus::Failed
            );
        }
        bounded(actor.runtime_barrier()).await.unwrap();
        assert!(sent(&handle.events).any(|envelope| matches!(
            envelope.event,
            AgentEvent::CompactionDone {
                cost: Some(COMPACTION_COST),
                reported,
                ..
            } if reported == command
        )));
        bounded(handle.task.cancel()).await;
    });
}

#[test_case(false; "fresh_root")]
#[test_case(true; "restored_root")]
fn binding_precedes_first_admission(restored: bool) {
    const DISPATCHED_INPUT: &str = "expanded command prompt";
    smol::block_on(async {
        let (provider, received) = recording();
        let (bound, binding_seen) = flume::bounded(1);
        let session_id = MakimaId::generate();
        let coordinator = coordinator(session_id, checkpoint());
        let bind_actor = coordinator_binding(coordinator.clone(), Arc::clone(&provider));
        let mut params = interactive_params(session_id, Vec::new());
        params.config.max_concurrent_agent_turns = 1;
        params.config.max_agent_depth = 2;
        params.config.max_children_per_agent = 3;
        params.config.max_active_agents = 5;
        params.config.max_retained_agents = 7;
        let root_id = AgentId::generate();
        params.root_id = Some(root_id);
        if restored {
            let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
                ModelId::parse(TEST_MODEL).unwrap(),
                &TEST_CWD,
            );
            session.id = session_id;
            session.bind_root_id(root_id).unwrap();
            params.journal = Some(Arc::new(SessionJournal::from_session(&session).unwrap()));
        }
        let handle = spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            None,
            Some(Box::new(move |manager, root, template, initialization| {
                Box::pin(async move {
                    assert_eq!(initialization.is_some(), restored);
                    if restored {
                        assert!(root.actor().is_err());
                    }
                    assert_eq!(manager.root_id().unwrap(), root.id());
                    assert_eq!(
                        manager.limits(),
                        AgentLimits {
                            max_concurrent_agent_turns: 1,
                            max_agent_depth: 2,
                            max_children_per_agent: 3,
                            max_active_agents: 5,
                            max_retained_agents: 7,
                        }
                    );
                    assert_eq!(template.mode, AgentMode::Build);
                    assert_eq!(template.execution_agent_id, Some(root.id()));
                    assert_eq!(template.cwd, PathBuf::from(TEST_CWD.as_str()));
                    assert!(template.managed_turn.is_none());
                    bound.send_async(root.id()).await.unwrap();
                    bind_actor(manager, root, template, initialization).await
                })
            })),
        );
        let root = handle.initialized_root().await.unwrap();
        assert_eq!(root.id(), root_id);
        assert_eq!(binding_seen.recv_async().await.unwrap(), root_id);
        assert!(received.is_empty());
        let InteractiveHandle {
            input_tx,
            events,
            manager,
            task,
            ..
        } = handle;
        let ticket = input_tx
            .admit(AgentInput::new(DISPATCHED_INPUT.into(), Vec::new()))
            .await
            .unwrap();
        assert!(matches!(
            bounded(ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(received.len(), 1);
        drop(input_tx);
        bounded(task).await;
        let inputs = sent(&events)
            .filter_map(|envelope| match envelope.event {
                AgentEvent::QueueItemConsumed { text, .. } => Some(text),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(inputs, [DISPATCHED_INPUT]);
        assert!(
            !manager
                .snapshot()
                .iter()
                .any(|node| node.graph_lifecycle == crate::GraphLifecycle::Live)
        );
        coordinator.close().await.unwrap();
    });
}

#[test_case(ProviderExit::Success, false ; "nonpersistent_successful_completion")]
#[test_case(ProviderExit::Pending, false ; "nonpersistent_cancelled_task")]
#[test_case(ProviderExit::Success, true ; "persistent_successful_completion")]
#[test_case(ProviderExit::Pending, true ; "persistent_cancelled_task")]
fn headless_offload_cleanup_covers_task_exit(exit: ProviderExit, persistent: bool) {
    let state = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(state.path().to_path_buf());
    let session_id = MakimaId::generate();
    let mut params = interactive_params(session_id, Vec::new());
    params.state_dir = Some(state.path().to_path_buf());
    let (entered, received) = flume::bounded(1);
    let (release, released) = flume::bounded(1);
    let handle = spawn_started(
        params,
        Ok(Arc::new(GatedHeadlessProvider {
            entered,
            release: released,
            exit,
        })),
    );
    let InteractiveHandle {
        manager,
        input_tx,
        events,
        task,
        offload_cleanup,
        ..
    } = handle;
    received.recv_timeout(HANG_GUARD).unwrap();
    let store = session_offload(Some(state.path()), &SessionRef::from(session_id)).unwrap();
    let result = TurnResult {
        outcome: TurnOutcome::completed(
            AgentId::generate(),
            TurnId::generate(),
            TokenUsage::default(),
            0,
            DoneReason::EndTurn,
        ),
        text: SAVED_OUTPUT.repeat(MAX_INLINE_TURN_RESULT_BYTES / SAVED_OUTPUT.len() + 1),
        output: Vec::new(),
        provenance: TurnProvenance::default(),
        duration_ms: 0,
        background_calls: Vec::new(),
    };
    let stored = result.to_stored(session_id, Some(&store)).unwrap();
    assert!(matches!(&stored.text, StoredPayload::Offloaded(_)));
    let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
        ModelId::parse(TEST_MODEL).unwrap(),
        &TEST_CWD,
    );
    session.id = session_id;
    if persistent {
        manager.journal().bind_session(session_id).unwrap();
        manager
            .journal()
            .commit(JournalCommit {
                changes: vec![JournalChange {
                    agent: Some(result.outcome.agent_id()),
                    generation: 0,
                    change: StateChange::Turn {
                        turn: result.outcome.turn_id(),
                        result: stored,
                    },
                }],
                ..Default::default()
            })
            .unwrap();
        manager.journal().snapshot().apply_to(&mut session).unwrap();
        session.save(&storage).unwrap();
    }
    let dir = store.dir();
    let cleanup = offload_cleanup.unwrap();
    match exit {
        ProviderExit::Pending => {
            smol::block_on(task.cancel());
        }
        ProviderExit::Success => {
            release.send(()).unwrap();
            let mut input_tx = Some(input_tx);
            let events = events.subscribe();
            while let Some(SessionEvent::Agent(event)) = smol::block_on(events.next()) {
                match event.event {
                    AgentEvent::TurnOutcome(_) => drop(input_tx.take()),
                    AgentEvent::StreamClosed => {
                        assert_eq!(dir.exists(), persistent);
                        break;
                    }
                    _ => {}
                }
            }
            smol::block_on(task);
        }
    }
    smol::block_on(manager.shutdown(HANG_GUARD));
    if persistent {
        let loaded =
            Session::<Message, TokenUsage, ToolOutput>::load(session_id, &storage).unwrap();
        let stored = loaded
            .state()
            .iter()
            .find_map(|record| match &record.change {
                StateChange::Turn { result, .. } => Some(result.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            TurnResult::from_stored(stored, |reference| {
                std::fs::read(dir.join(&reference.path))
            })
            .unwrap(),
            result
        );
        Session::<Message, TokenUsage, ToolOutput>::delete(session_id, &storage).unwrap();
    } else {
        smol::block_on(cleanup.wait()).unwrap();
    }
    assert!(!dir.exists());
}

struct GatedGuardRemoval {
    entered: flume::Sender<()>,
    release: Receiver<()>,
}

impl OffloadBackend for GatedGuardRemoval {
    fn create_new(&self, _: &str, _: &[u8]) -> io::Result<bool> {
        Ok(true)
    }
    fn total_bytes(&self) -> io::Result<u64> {
        Ok(0)
    }
    fn remove_all(&self) -> io::Result<()> {
        self.entered.send(()).unwrap();
        self.release.recv_timeout(HANG_GUARD).unwrap();
        Ok(())
    }
    fn path(&self, name: &str) -> PathBuf {
        PathBuf::from("/headless-offload-test").join(name)
    }
}

struct RemoveOffloadOnDrop(OffloadCleanup);

impl Drop for RemoveOffloadOnDrop {
    fn drop(&mut self) {
        self.0.request();
    }
}

#[test]
fn headless_dropped_task_requests_cleanup_without_waiting_for_removal() {
    let (entered, received) = flume::bounded(1);
    let (release, released) = flume::bounded(1);
    let store = Arc::new(OffloadStore::new(Box::new(GatedGuardRemoval {
        entered,
        release: released,
    })));
    let cleanup = OffloadCleanup::new(Arc::clone(&store));
    let guard = RemoveOffloadOnDrop(cleanup.clone());
    let task = smol::spawn(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });
    drop(task);
    received.recv_timeout(HANG_GUARD).unwrap();
    assert!(matches!(store.put(SAVED_OUTPUT), Err(OffloadError::Closed)));
    let mut wait = Box::pin(cleanup.wait());
    assert!(smol::block_on(future::poll_once(&mut wait)).is_none());
    release.send(()).unwrap();
    smol::block_on(wait).unwrap();
}

#[test_case(false ; "nonpersistent_initialization_error_drains_cleanup")]
#[test_case(true ; "persistent_initialization_error_retains_offload")]
fn headless_initialization_error_drains_cleanup_before_stream_close(persistent: bool) {
    let state = tempfile::tempdir().unwrap();
    let session_id = MakimaId::generate();
    let dir = offload_dir(&state.path().join(SESSIONS_DIR), session_id);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("saved.txt"), SAVED_OUTPUT).unwrap();
    let mut params = interactive_params(session_id, Vec::new());
    params.state_dir = Some(state.path().to_path_buf());
    if persistent {
        let journal = Arc::new(SessionJournal::default());
        journal.bind_session(session_id).unwrap();
        params.journal = Some(journal);
    }
    let handle = spawn_started(
        params,
        Err(crate::AgentError::Config {
            message: HEADLESS_PROVIDER_ERROR.into(),
        }),
    );
    let mut saw_error = false;
    let mut saw_close = false;
    let events = handle.events.subscribe();
    while let Some(SessionEvent::Agent(event)) = smol::block_on(events.next()) {
        match event.event {
            AgentEvent::ControlError { message } => {
                assert!(message.contains(HEADLESS_PROVIDER_ERROR));
                saw_error = true;
            }
            AgentEvent::StreamClosed => {
                assert_eq!(dir.exists(), persistent);
                saw_close = true;
                break;
            }
            _ => {}
        }
    }
    assert!(saw_error && saw_close);
    smol::block_on(handle.task);
    if persistent {
        assert_eq!(
            std::fs::read_to_string(dir.join("saved.txt")).unwrap(),
            SAVED_OUTPUT
        );
    } else {
        smol::block_on(handle.offload_cleanup.unwrap().wait()).unwrap();
    }
}

#[test]
fn extract_tool_names_filters_valid_entries() {
    assert_eq!(
        extract_tool_names(
            &serde_json::json!([{"name": "read"}, {"type": "function"}, {"name": "bash"}])
        ),
        vec!["read", "bash"]
    );
}

#[test]
fn advertised_names_show_tool_search_not_deferred_tools() {
    let base = serde_json::json!([{"name": "read"}]);
    let mcp =
        crate::mcp::test_support::stub_session(&[("srv.fetch_issue", "Fetch a GitHub issue")]);
    assert_eq!(
        advertised_tool_names(&base, &ToolFilter::All, Some(&mcp)),
        vec!["read", crate::mcp::TOOL_SEARCH_TOOL_NAME]
    );
    assert_eq!(
        advertised_tool_names(&base, &ToolFilter::All, None),
        vec!["read"]
    );
}

#[test_case(crate::mcp::TOOL_SEARCH_TOOL_NAME, &["read", "srv__fetch_issue"] ; "search_sends_deferred_upfront")]
#[test_case("srv.fetch_issue", &["read"] ; "tool")]
#[test_case("srv.*", &["read"] ; "whole_server")]
fn blocked_mcp_names_are_not_advertised(blocked: &str, expected: &[&str]) {
    let base = serde_json::json!([{"name": "read"}]);
    let mcp =
        crate::mcp::test_support::stub_session(&[("srv.fetch_issue", "Fetch a GitHub issue")]);
    let filter = ToolFilter::All.excluding(&[blocked]);
    assert_eq!(advertised_tool_names(&base, &filter, Some(&mcp)), expected);
}

const CUT_OFF: &str = "a reply the token limit cut off";
const REQUEST_TOKENS: u32 = 7;

fn billed_response(text: &str, stop_reason: StopReason) -> StreamResponse {
    StreamResponse {
        usage: TokenUsage {
            input: REQUEST_TOKENS,
            ..Default::default()
        },
        stop_reason: Some(stop_reason),
        ..response(text)
    }
}

/// The saved session at each point where a crash can stop {turn} between its
/// input and its result.
fn crash_points(
    storage: &StateDir,
    session_id: MakimaId,
    turn: TurnId,
) -> Vec<Session<Message, TokenUsage, ToolOutput>> {
    let records = storage
        .store()
        .unwrap()
        .load_all(&session_id.to_string())
        .unwrap();
    let mut saved = String::new();
    records
        .iter()
        .filter_map(|record| {
            saved.push_str(&record.payload);
            saved.push('\n');
            let session: Session<Message, TokenUsage, ToolOutput> =
                load_jsonl(saved.as_bytes(), &storage.path().to_string_lossy()).unwrap();
            let state = session.latest_state().unwrap();
            let scope = state.scopes.get(&session.root_agent_id())?;
            (scope.admitted.contains_key(&turn) && !scope.turn_inputs.contains_key(&turn))
                .then_some(session)
        })
        .collect()
}

/// A turn that a crash stops after any of its records ends with one whole
/// answer. An answer that was saved is not asked for again, a reply that the
/// token limit cut off goes on, and no request ends with a reply, which some
/// models refuse. The last request can be sent again as before.
#[test_case(false, false ; "answer")]
#[test_case(true, false ; "cut_off_reply")]
#[test_case(false, true ; "answer_to_a_resend")]
#[test_case(true, true ; "cut_off_reply_to_a_resend")]
fn a_crash_at_any_point_of_a_turn_keeps_its_answer(cut_off: bool, resent: bool) {
    smol::block_on(async {
        let answer = || billed_response(SAVED_OUTPUT, StopReason::EndTurn);
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let (session_id, resendable) = resendable_session(&storage).await;
        let load = |storage: &StateDir| {
            Session::<Message, TokenUsage, ToolOutput>::load(session_id, storage).unwrap()
        };
        let cut = cut_off.then(|| billed_response(CUT_OFF, StopReason::MaxTokens));
        let provider = MockProvider::replying(cut.into_iter().chain([answer()]).collect());
        let (handle, journal) = reopen_on(
            &storage,
            load(&storage),
            scripted_registry(),
            provider,
            false,
        )
        .await;
        let turn = if resent {
            resend_request(&resident_root(&handle).await, resendable).unwrap()
        } else {
            bounded(handle.input_tx.admit(first_input())).await.unwrap()
        };
        bounded(turn.wait()).await;
        bounded(journal.flush()).await.unwrap();
        bounded(handle.task.cancel()).await;
        let turn = turn.turn_id();

        let mut kept = 0;
        for crashed in crash_points(&storage, session_id, turn) {
            let directory = tempfile::tempdir().unwrap();
            let storage = StateDir::from_path(directory.path().to_path_buf());
            let mut expected = crashed.messages().to_vec();
            let answered = expected.last() == Some(&answer().message);
            if !answered {
                expected.push(answer().message);
            }
            let spent = crashed.token_usage.input;
            let recorder =
                MockProvider::repeating(|| billed_response(SAVED_OUTPUT, StopReason::EndTurn));
            let requests = recorder.requests.clone();
            let (handle, journal) =
                reopen_on(&storage, crashed, scripted_registry(), recorder, true).await;
            let actor = resident_root(&handle).await;
            let result = bounded(actor.turn_ticket(turn).unwrap().wait_result()).await;

            assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
            assert_eq!(result.text, SAVED_OUTPUT);
            bounded(journal.flush()).await.unwrap();
            assert_eq!(load(&storage).messages(), expected);
            let sent: Vec<_> = requests.drain().map(|request| request.messages).collect();
            assert_eq!(sent.len(), usize::from(!answered));
            assert!(
                sent.iter()
                    .all(|request| request.last().unwrap().role == Role::User)
            );
            let asked = REQUEST_TOKENS * u32::try_from(sent.len()).unwrap();
            assert_eq!(result.outcome.usage().input, asked);
            assert_eq!(load(&storage).token_usage.input, spent + asked);

            let resent = resend_request(&actor, turn).unwrap();
            bounded(resent.wait()).await;
            assert_eq!(
                requests.try_recv().unwrap().messages,
                expected[..expected.len() - 1]
            );
            bounded(handle.task.cancel()).await;
            kept += usize::from(answered);
        }
        assert_ne!(kept, 0);
    });
}
