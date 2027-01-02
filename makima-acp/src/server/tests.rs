use makima_lua::test_support::{EventHandleTestExt, PluginHostTestExt};
use std::collections::BTreeMap;
use std::slice::from_ref;

use flume::Receiver;
use makima_agent::Envelope;
use makima_agent::actor::{ActorCheckpoint, ActorLifecycle, ActorStatus, TurnResult};
use makima_agent::agent::PromptSlotSource;
use makima_agent::agent::compaction::{
    CompactionCall, CompactionError, CompactionReplacement, CompactionStrategy, ContinueMessage,
    DEFAULT_REPLACE_REASON,
};
use makima_agent::journal::{JournalChange, JournalCommit};
use makima_agent::manager::{AgentResidency, GraphLifecycle};
use makima_agent::memory::LONG_SESSION_BYTES;
use makima_agent::session::options::MODEL_OPTION_ID;
use makima_agent::session::recovery::{OpenModel, open_session};
use makima_agent::session::writer::SessionWriter;
use makima_agent::session::{PendingAnswer, open};
use makima_agent::state::{StateError, StateRevision, StateScope, StateSlotSpec};
use makima_agent::tools::ToolRegistry;
use makima_agent::types::{ActorWorkIdentity, ActorWorkKind};
use makima_agent::{AgentId, AgentMode, DoneReason, EventSender, ModeId, ToolOutput};
use makima_agent::{TurnCancellationReason, TurnOutcome};
use makima_commands::{CommandError, TargetCapabilities};
use makima_config::ToolKey;
use makima_domain::{
    Effort, ModelId, ModelSelectionPatch, ModelSettingsPatch, Post, PostLevel, StoredThinking,
};
use makima_lua::orchestration::{OrchestrationServices, TurnCompletion};
use makima_lua::session_snapshot::HeadlessObserver;
use makima_lua::{Bundle, PluginHost};
use makima_providers::login::{AuthSpec, AuthState, AuthStatus, InteractionService};
use makima_providers::model::Model;
use makima_providers::provider::Provider;
use makima_providers::test_util::{FakeAuth, noise_image, unchecked_registry};
use makima_providers::{
    AgentError, ImageMediaType, ModelTiers, PreparedProvider, ProviderBackend, ProviderRegistry,
    RegisteredProvider,
};
use makima_providers::{
    ContentBlock as MsgBlock, FastSupport, Invocation, InvocationPurpose, ModelInfo,
    RequestDelivery, Role, ThinkingConfig,
};
use makima_storage::checkpoint::{ClaimingWriter, accept_all};
use makima_storage::plans::{PLAN_STATE_KEY, PLAN_STATE_VERSION, PlanEntry, PlanSlot};
use makima_storage::session_state::{StateChange, StoredStateRecord, StoredTurnOrigin};
use makima_storage::sessions::{Session, journal_records};
use smol::future::poll_once;
use tempfile::TempDir;
use test_case::test_case;

use super::content::UNSUPPORTED_CONTENT_BLOCK;
use super::mcp_servers::injected_servers;
use super::*;
use makima_agent::mcp::config::RawTransport;
use makima_agent::mcp::{AMBIGUOUS_NAME_ERR, UNKNOWN_SERVER_ERR};
use makima_agent::session::SessionEventPump;
use makima_agent::stop::StopRequest;
use makima_agent::test_util::{GateCall, HANG_GUARD, TINY_PNG, gated_writer};
use makima_agent::types::AgentEvent;
use makima_agent::{AgentInput, CompactionStatus, ImageSource, McpPromptRef, TurnFailureKind};
use makima_storage::store::{CwdKey, NewSession, RecordIn, StoreError};

/// Keeps {value} until the session cancels the task, as it closes.
fn hold<T: Send + 'static>(value: T) -> smol::Task<()> {
    smol::spawn(async move {
        let _value = value;
        smol::future::pending().await
    })
}

static BUNDLE: Bundle = Bundle::new(&makima_plugins::PLUGINS);

const QUESTION_TOOL: &str = "acp_ask_probe";
const SEEDED_QUESTION: &str = "question before compaction";
const COMPACTED: u32 = 120;
const LEGACY_LOG_VERSION: u32 = 2;
const LAST_USED: u32 = 500;
const WRITER_OUTLIVED_OUTPUT: &str = "the writer kept running after its output closed";
const SEEDED_ANSWER: &str = "answer before compaction";
const LATE_ANSWER: &str = "expired ask's answer";
const CURRENT_ANSWER: &str = "current ask's answer";
const PERMISSION_METHOD: &str = "session/request_permission";
const ELICITATION_METHOD: &str = "elicitation/create";
const ELICITATION_PROMPT: &str = "parked prompt";
const ELICITATION_PROMPT_ID: i64 = 41;
const NEXT_ELICITATION_PROMPT_ID: i64 = 42;
const QUESTION_BARRIER: &str = "question pump barrier";
const SESSION_CANCEL_METHOD: &str = "session/cancel";
const BTW_PROMPT_ID: i64 = 31;
const BTW_QUESTION: &str = "why?";
const BTW_PROMPT: &str = "/btw why?";
const COMPLETED: &str = "completed";
const FAILED: &str = "failed";
const CANCELLED: &str = "cancelled";
const END_TURN: &str = "end_turn";
const ANSWERED_ID: i64 = 1001;
const UNKNOWN_ID: i64 = 1002;
const DISCOVERED_SPEC: &str = "acp-test/discovered-model";
const FAST_SPEC: &str = "anthropic/claude-opus-4-8";
const OFFLINE_SPEC: &str = "openai/gpt-5";
const SAVED_PLAN_FILE: &str = "saved-plan.md";
const SAVED_PLAN_CONTENT: &str = "saved legacy plan content";

const THINKING_MODEL_ID: &str = "acp-load-thinker";
const LIFECYCLE_STRESS_ITERATIONS: usize = 64;
const SPAWN_TEST_SPEC: &str = "acp-test/acp-end-turn-test";
const REFUSED_SPEC: &str = "acp-test/refused";
const REFUSAL: &str = "this model has no such window";
const DISCOVERY_PROVIDER: &str = "acp-test";
const DISCOVERY_MODEL_ID: &str = "acp-discovery-refresh-test";
const DISCOVERED_WINDOW: u32 = 524_000;
const NEW_SESSION_REQUEST: i64 = 91;
const NEXT_SESSION_REQUEST: i64 = 92;
const MODEL_COMMAND_REQUEST: i64 = 93;
const INJECTED_SERVER: &str = "injected";
const BLOCKED_INJECTED_TOOL: &str = "injected.get";
const CLAUDE_CODE_INJECTED_TOOL: &str = "mcp__injected__get";
const SERVER_NAMED_MCP: &str = "mcp";
const UNREACHABLE_SERVER_URL: &str = "http://127.0.0.1:9";
const CURRENT_SPEC: &str = "acp-test/current";
const OTHER_SPEC: &str = "acp-test/other";
const NO_OPTION_UPDATE: &str = "the client never got the new model options";
const RESET_STATE_KEY: &str = "acp/reset-state";
const RESET_STATE_VALUE: &str = "previous session value";
static MANAGED_PLUGIN_TEST: Mutex<()> = Mutex::new(());

/// The providers of the specs above: only [`FAST_SPEC`] supports fast mode.
fn spec_providers() -> Arc<ProviderRegistry> {
    let models = [
        (model_id(FAST_SPEC), true),
        (model_id(OFFLINE_SPEC), false),
        (model_id(SPAWN_TEST_SPEC), false),
    ];
    let providers = models
        .iter()
        .map(|(model, fast)| {
            let info = ModelInfo {
                supports_thinking: Some(true),
                supports_vision: Some(true),
                supports_fast: Some(FastSupport::from(*fast)),
                ..ModelInfo::id_only(model.id.to_string())
            };
            (&*model.provider, vec![info])
        })
        .collect();
    Arc::new(makima_providers::test_util::offline_registry(providers))
}
const ACP_TURN_END: &str = "turn end ";
const PARKED_THOUGHT: &str = "parked thought";
const PARKED_REPLY: &str = "parked reply";
const TEST_AUTH_ERROR: &str = "test provider rejected credentials";
const TEST_AUTH_STATUS: u16 = 401;
const SAVE_FAILED: &str = "save failed";
const COMPACTED_HISTORY: &str = "compacted history";
const STANDALONE_FAILURE: &str = "standalone compaction failed";

/// A prompt from start to its dispatched command's outcome, the way the
/// input loop drives it.
async fn handle_prompt(srv: &mut Server, raw: &Value, id: &RequestId) -> Result<(), AcpError> {
    start_prompt(srv, raw, id)?;
    let dispatched = (&mut srv.dispatch.as_mut().expect("prompt dispatch").future).await;
    finish_prompt(srv, dispatched).await
}

fn test_event_source(raw: Receiver<Envelope>) -> Arc<SessionEventPump> {
    SessionEventPump::new(raw)
}

struct RecordingAcpProvider {
    name: &'static str,
    requests: Sender<(&'static str, ModelId, bool)>,
    nested: bool,
    permission: bool,
}

impl makima_providers::provider::Provider for RecordingAcpProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        system: &'a str,
        tools: &'a Value,
        events: &'a Sender<makima_providers::ProviderEvent>,
        options: makima_providers::ModelSettings,
        session: Option<&'a SessionRef>,
        invocation: &'a Invocation,
        delivery: RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_agent::AgentError>,
    > {
        self.requests
            .send((self.name, model.id.clone(), options.fast))
            .unwrap();
        if self.nested {
            let prompt = messages
                .iter()
                .filter(|message| matches!(message.role, Role::User))
                .flat_map(|message| &message.content)
                .find_map(|block| match block {
                    MsgBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .unwrap_or_default();
            let last_result = messages
                .iter()
                .rev()
                .flat_map(|message| message.content.iter().rev())
                .find_map(|block| match block {
                    MsgBlock::ToolResult {
                        content, is_error, ..
                    } => {
                        assert!(!is_error, "nested tool failed: {content}");
                        Some(content)
                    }
                    _ => None,
                });
            let depth = if prompt.contains("grandchild work") {
                2
            } else if prompt.contains("child work") {
                1
            } else {
                0
            };
            let call = |name: &str, input: Value| MsgBlock::ToolUse {
                id: format!("{name}-{depth}"),
                name: name.into(),
                input,
                thought_signature: None,
            };
            let follow_up = messages
                .iter()
                .filter(|message| matches!(message.role, Role::User))
                .flat_map(|message| &message.content)
                .any(|block| matches!(block, MsgBlock::Text { text } if text == "after option"));
            let block = if follow_up {
                MsgBlock::Text {
                    text: "root result".into(),
                }
            } else if depth == 2 {
                MsgBlock::Text {
                    text: "grandchild result".into(),
                }
            } else if last_result.is_none() {
                if self.permission && depth == 1 {
                    call("acp_child_permission", serde_json::json!({}))
                } else {
                    call(
                        "task_spawn",
                        serde_json::json!({
                            "description": if depth == 0 { "ACP child" } else { "ACP grandchild" },
                            "prompt": if depth == 0 { "child work" } else { "grandchild work" },
                            "subagent_type": "general",
                        }),
                    )
                }
            } else if let Some(result) = last_result
                && let Ok(spawned) = serde_json::from_str::<Value>(result)
                && spawned.get("task_id").is_some()
            {
                call(
                    "task_wait",
                    serde_json::json!({"task_id": spawned["task_id"], "turn_id": spawned["turn_id"]}),
                )
            } else {
                let expected = if self.permission && depth == 1 {
                    "permission granted"
                } else if depth == 1 {
                    "grandchild result"
                } else {
                    "child result"
                };
                assert!(
                    last_result.is_some_and(|result| result.contains(expected)),
                    "unexpected nested result: {last_result:?}"
                );
                MsgBlock::Text {
                    text: if depth == 0 {
                        "root result"
                    } else {
                        "child result"
                    }
                    .into(),
                }
            };
            let stop_reason = if matches!(block, MsgBlock::ToolUse { .. }) {
                makima_providers::StopReason::ToolUse
            } else {
                makima_providers::StopReason::EndTurn
            };
            return Box::pin(async move {
                Ok(makima_providers::StreamResponse {
                    message: Message {
                        role: Role::Assistant,
                        content: vec![block],
                        ..Default::default()
                    },
                    usage: TokenUsage::default(),
                    stop_reason: Some(stop_reason),
                })
            });
        }
        makima_providers::provider::Provider::stream_message(
            &EndTurnProvider,
            model,
            messages,
            system,
            tools,
            events,
            options,
            session,
            invocation,
            delivery,
        )
    }
}

/// Blocks each newly journaled root turn result until the test releases it.
fn terminal_sync_gate(
    root: AgentId,
    (reached, release): (Sender<()>, Receiver<()>),
) -> impl FnMut(GateCall<'_>) -> Result<(), StoreError> + Send + 'static {
    let root = root.to_string();
    let mut turns: Vec<String> = Vec::new();
    move |call| {
        let (GateCall::Publish(records) | GateCall::Append(records)) = call else {
            return Ok(());
        };
        for line in records {
            let record: Value = serde_json::from_str(&line.payload)
                .map_err(|error| StoreError::Io(error.to_string()))?;
            let records = record["records"]
                .as_array()
                .map_or_else(|| from_ref(&record), Vec::as_slice);
            for record in records {
                if record["t"] == "state"
                    && record["d"]["agent"] == root
                    && record["d"]["change"]["kind"] == "turn"
                    && matches!(
                        record["d"]["change"]["result"]["text"]["value"].as_str(),
                        Some("root result" | "done")
                    )
                    && let Some(turn) = record["d"]["change"]["turn"].as_str()
                    && !turns.iter().any(|seen| seen == turn)
                {
                    turns.push(turn.to_owned());
                    reached
                        .send(())
                        .map_err(|error| StoreError::Io(error.to_string()))?;
                    release
                        .recv()
                        .map_err(|error| StoreError::Io(error.to_string()))?;
                }
            }
        }
        Ok(())
    }
}

async fn managed_test_session(
    srv: &mut Server,
    nested: bool,
    permission: bool,
    completion: Option<TurnCompletion>,
    sync_gate: Option<(Sender<()>, Receiver<()>)>,
    checkpoint: Arc<
        dyn makima_storage::checkpoint::CheckpointWriter<
                makima_agent::session::coordinator::SessionCheckpoint,
            >,
    >,
) -> (
    makima_lua::PluginHost,
    Receiver<(&'static str, ModelId, bool)>,
    TempDir,
    Receiver<String>,
) {
    let (requests, received) = flume::unbounded();
    let provider: Arc<dyn makima_providers::provider::Provider> = Arc::new(RecordingAcpProvider {
        name: "managed provider",
        requests,
        nested,
        permission,
    });
    let prepared = Arc::clone(&provider);
    let registry = Arc::clone(makima_agent::tools::ToolRegistry::global());
    let (ui, notices) = makima_lua::test_support::RecordingUi::new();
    let host = makima_lua::PluginHost::with_session_provider_preparer(
        BUNDLE,
        registry,
        Default::default(),
        true,
        Arc::new(makima_lua::test_support::InMemoryFs::new()),
        None,
        Some(Arc::new(move |model| Ok((model, Arc::clone(&prepared))))),
        makima_lua::ui_sink::HostUi::Sink(Box::new(ui)),
    )
    .unwrap();
    host.load_source(
        "acp_bundled_task",
        include_str!("../../../plugins/task/init.lua"),
    )
    .unwrap();
    host.load_source("prompts", BUNDLE.file("prompts", "init.lua").unwrap())
        .unwrap();
    host.load_source(
        "acp_options",
        &format!(
            r#"
        makima.api.register_command({{
            name = "/acp_fast", tui_only = false,
            handler = function(_, ctx)
                local root = assert(ctx:agent())
                assert(assert(root:set_model(ctx, {{ fast = true }})).fast)
                assert(assert(root:config(ctx)).model.fast)
                local config = assert(root:config(ctx))
                assert(config.model.fast and config.model.provider .. "/" .. config.model.id == "{FAST_SPEC}", makima.json.encode(config))
                local view, view_err = makima.fn.winsaveview()
                assert(view == nil and view_err == "{no_ui}", view_err)
            end,
        }})
        makima.api.create_autocmd("TurnEnd", {{
            callback = function(ev)
                makima.notify("{ACP_TURN_END}" .. ev.data.session_id)
            end,
        }})
    "#,
            no_ui = makima_lua::ui_sink::NO_UI_ERR
        ),
    )
    .unwrap();
    if permission {
        host.load_source("acp_child_permission", r#"
            makima.api.register_tool({
                name = "acp_child_permission", description = "request a child permission",
                schema = { type = "object", properties = {} }, audiences = { "main", "general_sub" },
                permission = "run", permission_scopes = function() return { scopes = { "ACP child permission" }, force_prompt = true } end,
                handler = function() return "permission granted" end,
            })
        "#).unwrap();
    }
    let session = srv.session.as_mut().unwrap();
    let id = session.handle.session_id.clone();
    session.coordinator().close().await.unwrap();
    close_handle(&session.handle).await;
    let coordinator = test_coordinator_with(
        id.id(),
        FAST_SPEC,
        host.event_handle().session_option_catalog(),
        checkpoint,
    );
    let initial = Arc::clone(&provider);
    let (binding, root_target) = makima_lua::orchestration::root_binding();
    let handle = headless::spawn_interactive_with_binding(
        InteractiveParams {
            config: makima_agent::AgentConfig {
                max_concurrent_agent_turns: 1,
                ..Default::default()
            },
            permissions_config: makima_config::PermissionsConfig {
                default: makima_config::DefaultEffect::Prompt,
                ..Default::default()
            },
            session_id: Some(id.clone()),
            system_prompt_override: Some(String::new()),
            answers: true,
            prompt_slots: host.event_handle().prompt_slot_source(),
            ..InteractiveParams::new(
                spec_providers().model(&model_id(FAST_SPEC)).unwrap(),
                spec_providers(),
                Arc::default(),
                Arc::new(makima_agent::ModeRegistry::builtin()),
                ProjectConfig::for_project(Path::new("/tmp")),
                PathBuf::from("/tmp"),
            )
        },
        Box::new(move |model| {
            Box::pin(async move {
                Ok(PreparedProvider {
                    model,
                    provider: initial,
                })
            })
        }),
        None,
        Some(binding),
    );
    let replacement = Arc::clone(&provider);
    let root = makima_lua::orchestration::bind_frontend_root(
        &handle,
        &coordinator,
        &root_target,
        Arc::new(move |spec| {
            let provider = Arc::clone(&replacement);
            let model = spec_providers().model(&spec).unwrap();
            Box::pin(async move { Ok(PreparedProvider { provider, model }) })
        }),
    )
    .await
    .unwrap();
    let state = TempDir::new().unwrap();
    let mut child_seed = StoredSession::new(model_id(FAST_SPEC), "/tmp");
    child_seed.id = id.id();
    let child_checkpoint = Arc::new(match sync_gate {
        Some(gate) => {
            gated_writer(
                state.path(),
                &child_seed,
                terminal_sync_gate(root.target.id(), gate),
            )
            .0
        }
        None => SessionWriter::open_session(&StateDir::from_path(state.path().into()), &child_seed)
            .unwrap(),
    });
    child_checkpoint
        .bind_journal(handle.manager.journal())
        .await
        .unwrap();
    let services = Arc::new_cyclic(|services| {
        let (child_config, persist) =
            makima_lua::orchestration::child_persistence("ACP", services.clone());
        let completion: TurnCompletion = match completion {
            Some(gate) => Arc::new(move |target, history| {
                let gate = gate(target, history.clone());
                let persist = persist(target, history);
                Box::pin(async move {
                    gate.await?;
                    persist.await
                })
            }),
            None => persist,
        };
        makima_lua::orchestration::frontend_root(root.clone(), child_config, coordinator.clone())
            .with_completion(completion)
    });
    let observer = HeadlessObserver::new(host.event_handle(), id.id());
    observer.install(root.target.clone(), Arc::default());
    handle
        .events
        .set_observer(move |event| observer.observe(event));
    host.event_handle()
        .install_orchestration_services(services.clone());
    session.command_root = root.clone();
    session.command_registry = host.command_registry();
    session.command_target = session_command_target(
        &session.command_registry,
        PinnedCommandHost::new(
            makima_agent::command::SessionCommandHost::new(
                handle.control_tx.clone(),
                coordinator.clone(),
                Arc::default(),
            )
            .with_reset_session_guidance(NEW_SESSION_GUIDANCE),
            root.clone(),
            &services,
            headless::default_model_preparer(Arc::default()),
        ),
    );
    session.handle.coordinator = coordinator.clone();
    session.option_projection = Some(Arc::new(OptionProjection {
        out_tx: srv.out_tx.clone(),
        session_id: SessionId::from(session.handle.session_id.to_string()),
        read: coordinator.read(),
        supports_boolean: false,
        emitted_version: Mutex::new(coordinator.read().options().version),
    }));
    session.pending.lock().unwrap().permissions.clear();
    session.event_pump = start_event_pump(
        &handle.events,
        id,
        srv.out_tx.clone(),
        Arc::clone(&session.pending),
        false,
        handle.answers.clone(),
        coordinator.read(),
        CallUpdates::default(),
        PUMP_TRUSTED,
        None,
    );
    session.handle.manager = handle.manager.clone();
    session.handle.answers = handle.answers.clone();
    session.handle.input_tx = handle.input_tx.clone();
    session.handle.cancellation = handle.cancellation.clone();
    session.command_projection_task = hold(handle);
    srv.lua_event_handle = host.event_handle();
    (host, received, state, notices)
}

async fn prompt_terminal(out: &Receiver<Value>, id: i64) -> Value {
    smol::future::or(
        async {
            loop {
                let response = out.recv_async().await.unwrap();
                if response["id"] == id {
                    return response;
                }
                assert!(
                    response.get("result").is_none() && response.get("error").is_none(),
                    "leaked terminal: {response}"
                );
            }
        },
        async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("ACP prompt {id} did not complete");
        },
    )
    .await
}

struct EndTurnProvider;

impl makima_providers::provider::Provider for EndTurnProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a Sender<makima_providers::ProviderEvent>,
        _: makima_providers::ModelSettings,
        _: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_agent::AgentError>,
    > {
        Box::pin(async {
            Ok(makima_providers::StreamResponse {
                message: Message {
                    role: makima_providers::Role::Assistant,
                    content: vec![makima_providers::ContentBlock::Text {
                        text: "done".into(),
                    }],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(makima_providers::StopReason::EndTurn),
            })
        })
    }
}

/// Records the last user message and waits for either a provider error
/// or permission to reply.
struct ParkedProvider {
    requests: Sender<Message>,
    release: Receiver<Result<(), AgentError>>,
    /// Answers a temporary agent's requests apart from the root's.
    temporary_release: Option<Receiver<Result<(), AgentError>>>,
}

impl makima_providers::provider::Provider for ParkedProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a Value,
        events: &'a Sender<makima_providers::ProviderEvent>,
        _: makima_providers::ModelSettings,
        _: Option<&'a SessionRef>,
        invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_agent::AgentError>,
    > {
        Box::pin(async move {
            let asked = messages
                .iter()
                .rev()
                .find(|message| matches!(message.role, Role::User))
                .cloned()
                .unwrap_or_default();
            let _ = self.requests.send(asked);
            let release = match invocation.purpose {
                InvocationPurpose::Temporary => {
                    self.temporary_release.as_ref().unwrap_or(&self.release)
                }
                _ => &self.release,
            };
            release.recv_async().await.unwrap_or(Ok(()))?;
            for event in [
                makima_providers::ProviderEvent::ThinkingDelta {
                    text: PARKED_THOUGHT.into(),
                },
                makima_providers::ProviderEvent::TextDelta {
                    text: PARKED_REPLY.into(),
                },
            ] {
                let _ = events.send(event);
            }
            Ok(makima_providers::StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![MsgBlock::Text {
                        text: PARKED_REPLY.into(),
                    }],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(makima_providers::StopReason::EndTurn),
            })
        })
    }
}

/// The fixture root's real actor, and what its provider was asked.
struct RootTurns {
    actor: makima_agent::AgentActorHandle,
    requests: Receiver<Message>,
    release: Sender<Result<(), AgentError>>,
    /// Present on fixtures whose registry runs [`GatedStrategy`].
    compaction: Option<CompactionGate>,
    /// Where the fixture's session is stored, for a test that reopens it.
    storage: Option<Arc<TempDir>>,
}

/// Ends the root's compactions when released: the strategy replaces the
/// history with one message.
struct GatedStrategy {
    entered: Sender<()>,
    release: Receiver<()>,
}

struct CompactionGate {
    entered: Receiver<()>,
    release: Sender<()>,
}

impl CompactionGate {
    async fn entered(&self) {
        within(
            self.entered.recv_async(),
            "no compaction reached the strategy",
        )
        .await
        .unwrap();
    }
}

impl CompactionStrategy for GatedStrategy {
    fn run<'a>(
        &'a self,
        call: CompactionCall,
    ) -> makima_agent::tools::registry::BoxFuture<'a, Result<CompactionReplacement, CompactionError>>
    {
        Box::pin(async move {
            self.entered.send_async(()).await.unwrap();
            self.release.recv_async().await.unwrap();
            call.invocation.record(CompactionReplacement {
                messages: vec![Message::user(COMPACTED_HISTORY.into())],
                reason: DEFAULT_REPLACE_REASON.into(),
                continue_message: ContinueMessage::Default,
            })?;
            call.invocation.take_replacement()
        })
    }
}

impl RootTurns {
    async fn next(&self) -> Message {
        within(
            self.requests.recv_async(),
            "no request reached the provider",
        )
        .await
        .unwrap()
    }

    async fn next_text(&self) -> String {
        text_of(&self.next().await)
    }

    /// Lets the oldest parked request answer.
    fn release(&self) {
        self.release.send(Ok(())).unwrap();
    }

    fn reject_auth(&self) {
        self.release
            .send(Err(AgentError::api(TEST_AUTH_STATUS, TEST_AUTH_ERROR)))
            .unwrap();
    }

    fn latest(&self) -> TurnTicket {
        self.actor.latest_ticket().expect("a turn was admitted")
    }

    /// Nothing was admitted or queued on the actor, and nothing reached
    /// the provider.
    fn assert_untouched(&self) {
        let snapshot = self.actor.snapshot();
        assert!(self.actor.latest_ticket().is_none(), "a turn was admitted");
        assert_eq!(snapshot.queued, 0);
        assert!(self.requests.is_empty(), "the provider was asked");
    }

    async fn assert_cancelled(&self, ticket: &TurnTicket) {
        let outcome = within(ticket.wait(), "the turn never settled").await;
        assert!(
            matches!(outcome, makima_agent::TurnOutcome::Cancelled { .. }),
            "{outcome:?}"
        );
    }
}

async fn assert_auth_failure(ticket: &TurnTicket) {
    let outcome = within(ticket.wait(), "the turn parked on authentication").await;
    assert!(
        matches!(
            &outcome,
            TurnOutcome::Failed { failure, .. }
                if failure.kind == TurnFailureKind::Authentication
        ),
        "{outcome:?}"
    );
}

fn images_of(message: &Message) -> Vec<&ImageSource> {
    message
        .content
        .iter()
        .filter_map(|block| match block {
            MsgBlock::Image { source } => Some(source),
            _ => None,
        })
        .collect()
}

fn text_of(message: &Message) -> String {
    message
        .content
        .iter()
        .filter_map(|block| match block {
            MsgBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

async fn within<T>(work: impl std::future::Future<Output = T>, failure: &str) -> T {
    smol::future::or(work, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("{failure}");
    })
    .await
}

/// Gives the session its first content, with which a new one is saved.
async fn save_with_post(session: &SessionState) {
    const POST: &str = "shown in the session";
    session.manager().journal().record_post(
        session.handle.root().id(),
        Post {
            text: POST.into(),
            level: PostLevel::Info,
            agent: None,
        },
    );
    session.handle.drain().await.unwrap();
}

fn take_operation(
    pending: &PendingState,
    operation_id: u64,
    kind: OperationKind,
) -> Option<RequestId> {
    let mut request_id = None;
    finish_operation(pending, operation_id, kind, |id| request_id = Some(id));
    request_id
}

fn take_active_operation(pending: &PendingState, kind: OperationKind) -> Option<RequestId> {
    let mut request_id = None;
    finish_active_operation(pending, kind, |id| request_id = Some(id));
    request_id
}

fn test_params(model: Model, cwd: PathBuf) -> AcpParams {
    AcpParams {
        model,
        model_explicit: false,
        config: Default::default(),
        permissions_config: Default::default(),
        timeouts: Default::default(),
        initial_wd: cwd.clone(),
        storage: StateDir::from_path(cwd),
        prompt_slots: Default::default(),
        yolo: false,
        defaults: Default::default(),
        system_prompt_override: Some(String::new()),
        append_system_prompt: None,
        model_policy: Arc::default(),
        providers: test_providers(Arc::default()),
        plugin_rules: Arc::default(),
        lua_event_handle: makima_lua::EventHandle::disconnected_for_test(),
        command_registry: test_registry(&[]),
        trust_mode: TrustMode::Consult,
        trust_policy: Arc::default(),
        inherit_mcp: false,
        elsewhere: None,
        stop: StopRequest::default(),
    }
}

const PUMP_TRUSTED: bool = true;

fn test_registry(
    custom_commands: &[makima_agent::command::CustomCommand],
) -> makima_commands::CommandRegistry {
    let registry = makima_commands::CommandRegistry::new();
    let commands =
        makima_agent::command::StandardCommands::register(&registry, custom_commands).unwrap();
    std::mem::forget(commands);
    registry
}

fn test_target(
    registry: &makima_commands::CommandRegistry,
    control_tx: makima_agent::headless::InteractiveControlSender,
    coordinator: makima_agent::session::coordinator::SessionCoordinatorHandle,
) -> TargetHandle {
    {
        registry.bind_target_with_presentation(
            makima_agent::command::session_capabilities(),
            makima_agent::command::portable_capabilities(),
            Arc::new(
                makima_agent::command::SessionCommandHost::new(
                    control_tx,
                    coordinator,
                    spec_providers(),
                )
                .with_reset_session_guidance(NEW_SESSION_GUIDANCE),
            ),
        )
    }
}

fn successful_checkpoint() -> Arc<
    dyn makima_storage::checkpoint::CheckpointWriter<
            makima_agent::session::coordinator::SessionCheckpoint,
        >,
> {
    accept_all()
}

fn test_coordinator(
    session_id: MakimaId,
    model: &str,
) -> makima_agent::session::coordinator::SessionCoordinatorHandle {
    test_coordinator_with(
        session_id,
        model,
        Default::default(),
        successful_checkpoint(),
    )
}

fn test_coordinator_with(
    session_id: MakimaId,
    model: &str,
    catalog: makima_agent::session::coordinator::SessionOptionCatalog,
    checkpoint: Arc<
        dyn makima_storage::checkpoint::CheckpointWriter<
                makima_agent::session::coordinator::SessionCheckpoint,
            >,
    >,
) -> makima_agent::session::coordinator::SessionCoordinatorHandle {
    let model = model_id(model);
    let mut model_ids = vec![model.clone(), model_id(FAST_SPEC), model_id(OFFLINE_SPEC)];
    model_ids.sort();
    model_ids.dedup();
    makima_agent::session::coordinator::SessionCoordinatorHandle::register(
        makima_agent::session::coordinator::SessionCoordinatorParams {
            session_id,
            catalog,
            definitions: makima_agent::session::coordinator::builtin_option_definitions(
                &model,
                model_ids,
                false,
                false,
                false,
                makima_agent::ThinkingConfig::Off,
            ),
            persisted_options: Default::default(),
            model_policy: Arc::new(makima_domain::ModelPolicy::default()),
            checkpoint: Arc::new(ClaimingWriter(checkpoint)),
            mailbox: makima_agent::SessionMailbox::new(session_id),
        },
    )
    .unwrap()
}

fn spawn_test_providers(provider: Arc<dyn Provider>) -> Arc<ProviderRegistry> {
    let model = model_id(SPAWN_TEST_SPEC);
    Arc::new(ProviderRegistry::new(
        vec![RegisteredProvider {
            id: model.provider.clone(),
            display_name: model.provider,
            models: vec![ModelInfo {
                supports_vision: Some(true),
                ..ModelInfo::id_only(model.id.to_string())
            }],
            backend: Arc::new(FixedProviderBackend(provider)),
            auth: AuthSpec::default(),
            docs: None,
        }],
        ModelTiers::default(),
    ))
}

struct FixedProviderBackend(Arc<dyn Provider>);

impl ProviderBackend for FixedProviderBackend {
    fn prepare(
        &self,
        model: Model,
        _: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, makima_agent::AgentError>> {
        let provider = Arc::clone(&self.0);
        Box::pin(async move {
            if model.id == model_id(REFUSED_SPEC) {
                return Err(makima_agent::AgentError::Config {
                    message: REFUSAL.into(),
                });
            }
            Ok(PreparedProvider { model, provider })
        })
    }
    fn discover(
        &self,
        _: bool,
    ) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, makima_agent::AgentError>>> {
        None
    }
    fn login(
        &self,
        _: String,
        _: Value,
        _: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, makima_agent::AgentError>> {
        Box::pin(async { Ok(None) })
    }
    fn auth_status(
        &self,
        _: Option<Value>,
    ) -> BoxFuture<'static, Result<AuthStatus, makima_agent::AgentError>> {
        Box::pin(async {
            Ok(AuthStatus {
                state: AuthState::Configured,
                detail: None,
            })
        })
    }
    fn logout(&self) -> Option<BoxFuture<'static, Result<(), makima_agent::AgentError>>> {
        None
    }
}

#[test_case(false; "new_session")]
#[test_case(true; "resumed_session")]
fn acp_install_binds_permissions_before_first_config_request(resumed: bool) {
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let (requests, received) = flume::unbounded();
        let (_release, release) = flume::unbounded();
        let providers = spawn_test_providers(Arc::new(ParkedProvider {
            requests,
            release,
            temporary_release: None,
        }));
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            directory.path().to_path_buf(),
        );
        params.providers = providers;
        let (out_tx, _) = flume::unbounded();
        let mut server = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        let raw = if resumed {
            let mut session = StoredSession::new(
                model_id(SPAWN_TEST_SPEC),
                &directory.path().to_string_lossy(),
            );
            session.bind_root_id(AgentId::generate()).unwrap();
            session.save(&storage).unwrap();
            serde_json::json!({ "params": { "sessionId": session.id.to_string(), "cwd": directory.path(), "mcpServers": [] } })
        } else {
            serde_json::json!({ "params": { "cwd": directory.path(), "mcpServers": [] } })
        };
        if resumed {
            within(load_session(&mut server, &raw, &params), EVENT_STREAM_ENDED)
                .await
                .unwrap();
        } else {
            within(new_session(&mut server, &raw, &params), EVENT_STREAM_ENDED)
                .await
                .unwrap();
        }
        let current = server.session.as_ref().unwrap();
        let id = current.handle.session_id.id();
        assert_eq!(current.handle.permissions.persisted_yolo(), None);
        within(
            handle_set_config(
                &mut server,
                &serde_json::json!({
                    "params": {
                        "sessionId": id.to_string(),
                        "configId": makima_agent::session::options::YOLO_OPTION_ID,
                        "value": makima_agent::session::options::ENABLED_VALUE,
                    }
                }),
            ),
            EVENT_STREAM_ENDED,
        )
        .await
        .unwrap();
        let current = server.session.as_ref().unwrap();
        assert!(current.handle.permissions.is_yolo());
        assert_eq!(current.handle.permissions.persisted_yolo(), Some(true));
        save_with_post(current).await;
        let saved = StoredSession::load(id, &storage).unwrap();
        assert_eq!(saved.latest_state().unwrap().scopes[&None].yolo, Some(true));
        assert!(received.is_empty());
        close_session(&mut server).await;
    });
}

#[derive(PartialEq, Eq)]
enum RestoredRootScenario {
    CancelWhileQueued,
    CancelWhileParked,
    CancelWhileAsking,
    AuthWithoutPrompt,
    AuthWithQueuedPrompt,
    EmitImmediately,
}

#[test_case(RestoredRootScenario::CancelWhileQueued; "cancel_queued_root_before_provider_starts")]
#[test_case(RestoredRootScenario::CancelWhileParked; "cancel_parked_root_before_prompt")]
#[test_case(RestoredRootScenario::EmitImmediately; "replay_before_immediate_resumed_output")]
#[test_case(RestoredRootScenario::CancelWhileAsking; "cancel_restored_question_before_prompt")]
#[test_case(RestoredRootScenario::AuthWithoutPrompt; "auth_failure_without_prompt")]
#[test_case(RestoredRootScenario::AuthWithQueuedPrompt; "auth_failure_with_queued_prompt")]
fn acp_restored_root_protocol(scenario: RestoredRootScenario) {
    const LOAD_ID: i64 = 1;
    const PROMPT_ID: i64 = 2;
    const OLD_PROMPT: &str = "previous prompt";
    const OLD_REPLY: &str = "previous reply";
    const RESTORED_PROMPT: &str = "interrupted prompt";
    const NEW_PROMPT: &str = "new prompt after load";
    const NEXT_ANSWER: &str = "next answer";

    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let cwd = directory.path();
        let (requests, received) = flume::unbounded();
        let (release, permits) = flume::unbounded();
        if scenario == RestoredRootScenario::EmitImmediately {
            release.send(Ok(())).unwrap();
        }
        let providers = spawn_test_providers(Arc::new(ParkedProvider {
            requests,
            release: permits,
            temporary_release: None,
        }));
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            cwd.into(),
        );
        params.providers = providers;
        let (slot_requests, slot_replies) = flume::unbounded();
        if scenario == RestoredRootScenario::CancelWhileQueued {
            params.prompt_slots = PromptSlotSource::new(move || {
                let (reply, slots) = flume::bounded(1);
                slot_requests.send(reply).unwrap();
                slots
            });
        }
        let mut seed = StoredSession::new(model_id(SPAWN_TEST_SPEC), &cwd.to_string_lossy());
        seed.bind_root_id(AgentId::generate()).unwrap();
        seed.push_message(Message::user(OLD_PROMPT.into()));
        seed.push_message(Message {
            role: Role::Assistant,
            content: vec![MsgBlock::Text {
                text: OLD_REPLY.into(),
            }],
            ..Default::default()
        });
        seed.push_message(Message::user(RESTORED_PROMPT.into()));
        let turn = TurnId::generate();
        seed.push_state(StoredStateRecord {
            seq: seed.next_state_seq(),
            agent: seed.root_agent_id(),
            generation: 0,
            change: StateChange::Admitted {
                turn,
                origin: StoredTurnOrigin::User,
            },
        });
        seed.save(&params.storage).unwrap();
        let session_id = seed.id.to_string();
        let (out_tx, out_rx) = flume::unbounded();
        let mut server = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: scenario == RestoredRootScenario::CancelWhileAsking,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        within(
            handle_line(
                &mut server,
                &serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": LOAD_ID,
                    "method": "session/load",
                    "params": { "sessionId": session_id, "cwd": cwd, "mcpServers": [] }
                })
                .to_string(),
                &params,
            ),
            "ACP session/load did not return",
        )
        .await;

        match scenario {
            RestoredRootScenario::CancelWhileQueued
            | RestoredRootScenario::CancelWhileParked
            | RestoredRootScenario::CancelWhileAsking => {
                let response = prompt_terminal(&out_rx, LOAD_ID).await;
                assert!(response.get("result").is_some(), "{response}");
                let root = server.session.as_ref().unwrap().handle.root().clone();
                let turns = RootTurns {
                    actor: root.actor().unwrap(),
                    requests: received,
                    release,
                    compaction: None,
                    storage: None,
                };
                let parked_slots = if scenario == RestoredRootScenario::CancelWhileQueued {
                    let reply = within(
                        slot_replies.recv_async(),
                        "restored turn never requested prompt slots",
                    )
                    .await
                    .unwrap();
                    let snapshot = turns.actor.snapshot();
                    assert_eq!(snapshot.status, ActorStatus::Idle);
                    assert_eq!(snapshot.queued, 1);
                    Some(reply)
                } else {
                    assert_eq!(turns.next_text().await, RESTORED_PROMPT);
                    None
                };
                let questions = if scenario == RestoredRootScenario::CancelWhileAsking {
                    let events = server
                        .session
                        .as_ref()
                        .unwrap()
                        .command_root
                        .template
                        .event_tx
                        .clone();
                    let answers = server.session.as_ref().unwrap().answers().clone();
                    let old_answer = answers.register(root.id());
                    let queued_answer = answers.register(root.id());
                    events
                        .send_envelope(test_question(turn, old_answer.key()))
                        .unwrap();
                    let old_id = next_elicitation(&out_rx).await;
                    Some((events, old_id, answers, old_answer, queued_answer))
                } else {
                    None
                };
                let ticket = root.turn_ticket(turn).unwrap();
                handle_line(
                    &mut server,
                    &serde_json::json!({
                        "jsonrpc": "2.0",
                        "method": "session/cancel",
                        "params": { "sessionId": session_id }
                    })
                    .to_string(),
                    &params,
                )
                .await;
                let outcome = within(ticket.wait(), "ACP did not cancel the parked root").await;
                assert!(
                    matches!(
                        outcome,
                        TurnOutcome::Cancelled {
                            reason: TurnCancellationReason::User,
                            ..
                        }
                    ),
                    "{outcome:?}"
                );

                let prompt = serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": PROMPT_ID,
                    "method": "session/prompt",
                    "params": {
                        "sessionId": session_id,
                        "prompt": [{ "type": "text", "text": NEW_PROMPT }]
                    }
                })
                .to_string();
                handle_line(&mut server, &prompt, &params).await;
                let dispatch = server
                    .dispatch
                    .as_mut()
                    .expect("ACP did not admit a prompt after the restored root was cancelled");
                let dispatched =
                    within(&mut dispatch.future, "prompt dispatch never settled").await;
                respond_dispatch(&mut server, dispatched).await;
                if let Some(reply) = parked_slots {
                    assert!(turns.requests.is_empty());
                    reply.send(Default::default()).unwrap();
                    within(
                        slot_replies.recv_async(),
                        "new turn never requested prompt slots",
                    )
                    .await
                    .unwrap()
                    .send(Default::default())
                    .unwrap();
                }
                assert_eq!(turns.next_text().await, NEW_PROMPT);
                if let Some((events, old_id, answers, old_answer, queued_answer)) = questions {
                    events
                        .send_envelope(test_question(turn, queued_answer.key()))
                        .unwrap();
                    assert_no_ask_before_barrier(&events, &out_rx).await;
                    let next_answer = answers.register(root.id());
                    events
                        .send_envelope(test_question(turns.latest().turn_id(), next_answer.key()))
                        .unwrap();
                    let next_id = next_elicitation(&out_rx).await;
                    for (id, answer) in [(old_id, OLD_REPLY), (next_id, NEXT_ANSWER)] {
                        let response = serde_json::json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": { "action": "accept", "content": { "q1": answer } },
                        });
                        handle_line(&mut server, &response.to_string(), &params).await;
                    }
                    assert_eq!(
                        next_answer.try_recv().unwrap(),
                        serde_json::json!({"answers": [[NEXT_ANSWER]]}).to_string()
                    );
                    assert!(old_answer.is_empty());
                    assert!(queued_answer.is_empty());
                }
                turns.release();
                let response = prompt_terminal(&out_rx, PROMPT_ID).await;
                assert_eq!(response["result"]["stopReason"], END_TURN, "{response}");
            }
            RestoredRootScenario::AuthWithoutPrompt
            | RestoredRootScenario::AuthWithQueuedPrompt => {
                let response = prompt_terminal(&out_rx, LOAD_ID).await;
                assert!(response.get("result").is_some(), "{response}");
                let session = server.session.as_ref().unwrap();
                let root = session.handle.root().clone();
                let turns = RootTurns {
                    actor: root.actor().unwrap(),
                    requests: received,
                    release,
                    compaction: None,
                    storage: None,
                };
                assert_eq!(turns.next_text().await, RESTORED_PROMPT);
                let restored = root.turn_ticket(turn).unwrap();
                let request_id = RequestId::Number(PROMPT_ID);
                let queued = scenario == RestoredRootScenario::AuthWithQueuedPrompt;
                // Prevent the new prompt from joining the restored turn.
                let boundary =
                    queued.then(|| turns.actor.reserve_prepared_operation(None).unwrap());
                if queued {
                    within(
                        dispatch_prompt(&mut server, NEW_PROMPT, false, &request_id),
                        "ACP did not admit a prompt behind the restored turn",
                    )
                    .await
                    .unwrap();
                    assert_ne!(turns.latest().turn_id(), restored.turn_id());
                    assert_eq!(turns.actor.snapshot().queued, 1);
                }

                turns.reject_auth();
                assert_auth_failure(&restored).await;
                if let Some(boundary) = boundary {
                    boundary.commit_when_ready(None).await.unwrap();
                }

                if !queued {
                    within(
                        dispatch_prompt(&mut server, NEW_PROMPT, false, &request_id),
                        "ACP did not admit a prompt after the restored auth failure",
                    )
                    .await
                    .unwrap();
                }
                assert_eq!(turns.next_text().await, NEW_PROMPT);
                turns.release();
                let response = prompt_terminal(&out_rx, PROMPT_ID).await;
                assert_eq!(response["result"]["stopReason"], END_TURN, "{response}");
                let pending = &server.session.as_ref().unwrap().pending;
                assert!(!pending.lock().unwrap().continuing_root.contains(&turn));
            }
            RestoredRootScenario::EmitImmediately => {
                let expected = [
                    ("user_message_chunk", OLD_PROMPT),
                    ("agent_message_chunk", OLD_REPLY),
                    ("user_message_chunk", RESTORED_PROMPT),
                ];
                let mut replayed = 0;
                let mut loaded = false;
                let mut resumed = false;
                within(
                    async {
                        while !loaded || !resumed {
                            let frame = out_rx.recv_async().await.unwrap();
                            if frame["id"] == LOAD_ID {
                                assert!(frame.get("result").is_some(), "{frame}");
                                loaded = true;
                                continue;
                            }
                            let update = &frame["params"]["update"];
                            match update["content"]["text"].as_str() {
                                Some(OLD_PROMPT | OLD_REPLY | RESTORED_PROMPT) => {
                                    let (kind, text) = expected[replayed];
                                    assert_eq!(update["sessionUpdate"], kind);
                                    assert_eq!(update["content"]["text"], text);
                                    assert_eq!(frame["params"]["sessionId"], session_id);
                                    replayed += 1;
                                }
                                Some(PARKED_THOUGHT | PARKED_REPLY) => {
                                    assert_eq!(
                                        replayed,
                                        expected.len(),
                                        "live output before replay: {frame}"
                                    );
                                    assert_eq!(frame["params"]["sessionId"], session_id);
                                    resumed |= update["content"]["text"] == PARKED_REPLY;
                                }
                                _ => {}
                            }
                        }
                    },
                    "ACP did not send load response and resumed output",
                )
                .await;
            }
        }
        close_session(&mut server).await;
    });
}

/// A saved session whose root was asked {input} and never started on it.
fn session_with_queued_input(cwd: &Path, input: &AgentInput) -> StoredSession {
    let mut seed = StoredSession::new(model_id(SPAWN_TEST_SPEC), &cwd.to_string_lossy());
    seed.bind_root_id(AgentId::generate()).unwrap();
    let turn = TurnId::generate();
    for change in [
        StateChange::Admitted {
            turn,
            origin: StoredTurnOrigin::User,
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
        seed.push_state(StoredStateRecord {
            seq: seed.next_state_seq(),
            agent: seed.root_agent_id(),
            generation: 0,
            change,
        });
    }
    seed
}

fn load_request(id: i64, session: MakimaId, cwd: &Path) -> String {
    serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "session/load",
        "params": { "sessionId": session.to_string(), "cwd": cwd, "mcpServers": [] }
    })
    .to_string()
}

/// A server without a session, and what it sends.
fn disconnected_server(params: &AcpParams) -> (Server, Receiver<Value>) {
    let (out_tx, out_rx) = flume::unbounded();
    let server = Server {
        out_tx,
        catalog: ModelCatalog::default(),
        session: None,
        elicitation: false,
        supports_boolean: false,
        lua_event_handle: params.lua_event_handle.clone(),
        dispatch: None,
    };
    (server, out_rx)
}

/// The text of the next {kind}, without the notice about continued turns.
async fn next_chunk_of(out: &Receiver<Value>, kind: &str) -> String {
    within(
        async {
            loop {
                let frame = out.recv_async().await.unwrap();
                let update = &frame["params"]["update"];
                if update["sessionUpdate"] == kind
                    && let Some(text) = update["content"]["text"].as_str()
                    && !text.starts_with("continuing ")
                {
                    return text.to_owned();
                }
            }
        },
        "the client got no such message",
    )
    .await
}

#[test_case(false, "mcp_prompt: /gone:hello is not available: the MCP server 'gone' is not configured"; "its_server_is_gone")]
#[test_case(true, "The agent could not start this turn."; "its_admission_fails")]
fn a_restored_prompt_that_cannot_run_reports_why(admission_fails: bool, reason: &str) {
    const LOAD_ID: i64 = 1;
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let cwd = directory.path();
        let providers = spawn_test_providers(Arc::new(EndTurnProvider));
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            cwd.into(),
        );
        params.providers = providers;
        if admission_fails {
            params.prompt_slots = PromptSlotSource::new(|| panic!("no prompt slots"));
        }
        let mut input = AgentInput::new("/gone:hello you".into(), Vec::new());
        input.prompt = Some(Box::new(McpPromptRef {
            qualified_name: "gone.hello".into(),
            arguments: HashMap::new(),
        }));
        let mut seed = session_with_queued_input(cwd, &input);
        seed.save(&params.storage).unwrap();
        let (mut server, out_rx) = disconnected_server(&params);
        handle_line(&mut server, &load_request(LOAD_ID, seed.id, cwd), &params).await;
        assert_eq!(
            next_chunk_of(&out_rx, "user_message_chunk").await,
            "/gone:hello you"
        );
        let failure = next_chunk_of(&out_rx, "agent_message_chunk").await;
        assert!(failure.contains(reason), "{failure}");
        close_session(&mut server).await;
    });
}

/// The client has no other way to learn a message that waited in a saved
/// session. It shows its own prompts itself.
#[test]
fn only_a_restored_message_is_sent_to_the_client() {
    const LOAD_ID: i64 = 1;
    const PROMPT_ID: i64 = 2;
    const RESTORED: &str = "asked before the crash";
    const LIVE: &str = "asked by this client";
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let cwd = directory.path();
        let (requests, _received) = flume::unbounded();
        let (release, permits) = flume::unbounded();
        let providers = spawn_test_providers(Arc::new(ParkedProvider {
            requests,
            release: permits,
            temporary_release: None,
        }));
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            cwd.into(),
        );
        params.providers = providers;
        let image = ImageSource::new(ImageMediaType::Png, Arc::from("b64data"));
        let input = AgentInput::new(RESTORED.into(), vec![image]);
        let mut seed = session_with_queued_input(cwd, &input);
        seed.save(&params.storage).unwrap();
        let (mut server, out_rx) = disconnected_server(&params);
        handle_line(&mut server, &load_request(LOAD_ID, seed.id, cwd), &params).await;
        let mut updates = Vec::new();
        let mut until_reply = async || {
            loop {
                let frame = within(out_rx.recv_async(), "the turn never answered")
                    .await
                    .unwrap();
                let update = &frame["params"]["update"];
                let content = &update["content"];
                match update["sessionUpdate"].as_str() {
                    Some("user_message_chunk") => {
                        updates.push(content["text"].as_str().unwrap_or("image").to_owned());
                    }
                    Some("agent_message_chunk") if content["text"] == PARKED_REPLY => {
                        updates.push(PARKED_REPLY.to_owned());
                        return;
                    }
                    _ => {}
                }
            }
        };
        release.send(Ok(())).unwrap();
        until_reply().await;
        handle_line(
            &mut server,
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": PROMPT_ID,
                "method": "session/prompt",
                "params": {
                    "sessionId": seed.id.to_string(),
                    "prompt": [{ "type": "text", "text": LIVE }]
                }
            })
            .to_string(),
            &params,
        )
        .await;
        let dispatched = (&mut server.dispatch.as_mut().unwrap().future).await;
        respond_dispatch(&mut server, dispatched).await;
        release.send(Ok(())).unwrap();
        until_reply().await;
        assert_eq!(updates, [RESTORED, "image", PARKED_REPLY, PARKED_REPLY]);
        close_session(&mut server).await;
    });
}

#[test]
fn acp_reload_active_session_keeps_state_published_during_shutdown() {
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let providers = spec_providers();
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            directory.path().to_path_buf(),
        );
        params.providers = providers;
        let mut seed = StoredSession::new(
            model_id(SPAWN_TEST_SPEC),
            &directory.path().to_string_lossy(),
        );
        let root_id = AgentId::generate();
        seed.bind_root_id(root_id).unwrap();
        seed.save(&params.storage).unwrap();
        let (out_tx, out_rx) = flume::unbounded();
        let mut server = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        let raw = serde_json::json!({ "params": { "sessionId": seed.id.to_string(), "cwd": directory.path(), "mcpServers": [] } });
        within(load_session(&mut server, &raw, &params), EVENT_STREAM_ENDED)
            .await
            .unwrap();
        let current = server.session.as_ref().unwrap();
        current.manager().wait_settled().await;
        current.handle.drain().await.unwrap();
        let journal = current.manager().journal();
        let publication = journal.reserve_publication().await;
        assert!(journal.try_publication_read().is_none());
        let before = StoredSession::load(seed.id, &params.storage).unwrap();
        let mut config = before.latest_state().unwrap().scopes[&Some(root_id)]
            .config
            .clone()
            .unwrap();
        config.workflow = !config.workflow;
        config.options.values.insert(
            makima_agent::session::options::WORKFLOW_OPTION_ID.into(),
            if config.workflow {
                makima_agent::session::options::ENABLED_VALUE
            } else {
                makima_agent::session::options::DISABLED_VALUE
            }
            .into(),
        );
        let mut history = before.history_snapshot();
        Arc::make_mut(&mut history.messages).extend([
            Message::user(PARKED_THOUGHT.into()),
            Message {
                role: Role::Assistant,
                content: vec![MsgBlock::Text {
                    text: PARKED_REPLY.into(),
                }],
                ..Default::default()
            },
        ]);
        Arc::make_mut(&mut history.ids).extend([MakimaId::generate(), MakimaId::generate()]);
        let turn_id = TurnId::generate();
        let result = TurnResult {
            outcome: TurnOutcome::completed(
                root_id,
                turn_id,
                TokenUsage::default(),
                1,
                DoneReason::EndTurn,
            ),
            text: PARKED_REPLY.into(),
            output: Vec::new(),
            provenance: Default::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        }
        .to_stored(seed.id, None)
        .unwrap();
        drop(out_rx.drain());
        let mut loading = Box::pin(load_session(&mut server, &raw, &params));
        assert!(poll_once(loading.as_mut()).await.is_none());
        assert_eq!(
            serde_json::to_value(
                StoredSession::load(seed.id, &params.storage)
                    .unwrap()
                    .messages()
            )
            .unwrap(),
            serde_json::to_value(before.messages()).unwrap()
        );
        // The publication guard stalls shutdown, not an ordinary journal commit's append.
        journal
            .commit(JournalCommit {
                changes: vec![
                    JournalChange {
                        agent: Some(root_id),
                        generation: 0,
                        change: StateChange::Config(config.clone()),
                    },
                    JournalChange {
                        agent: Some(root_id),
                        generation: 0,
                        change: StateChange::Turn {
                            turn: turn_id,
                            result: result.clone(),
                        },
                    },
                ],
                histories: BTreeMap::from([(root_id, history.clone())]),
                managed_histories: iter::once(root_id).collect(),
                ..Default::default()
            })
            .unwrap();
        drop(publication);
        within(loading, EVENT_STREAM_ENDED).await.unwrap();
        let saved = StoredSession::load(seed.id, &params.storage).unwrap();
        assert_eq!(saved.root_agent_id(), Some(root_id));
        assert_eq!(
            serde_json::to_value(saved.messages()).unwrap(),
            serde_json::to_value(history.messages.as_ref()).unwrap()
        );
        let view = saved.latest_state().unwrap();
        let scope = &view.scopes[&Some(root_id)];
        assert_eq!(scope.config.as_ref(), Some(&config));
        assert_eq!(scope.results.back(), Some(&(turn_id, result)));
        assert_eq!(
            scope
                .results
                .iter()
                .filter(|(id, _)| *id == turn_id)
                .count(),
            1
        );
        let root = server.session.as_ref().unwrap().handle.root().clone();
        assert_eq!(root.id(), root_id);
        assert_eq!(
            serde_json::to_value(root.actor().unwrap().committed_history().as_ref()).unwrap(),
            serde_json::to_value(history.messages.as_ref()).unwrap()
        );
        assert_eq!(
            root.actor().unwrap().effective_config().unwrap().workflow,
            config.workflow
        );
        assert_eq!(
            root.turn_ticket(turn_id).unwrap().wait_result().await.text,
            PARKED_REPLY
        );
        assert!(
            out_rx
                .try_iter()
                .any(|event| { event["params"]["update"]["content"]["text"] == PARKED_REPLY })
        );
        close_session(&mut server).await;
    });
}

fn allow_once(id: i64) -> Value {
    serde_json::json!({
        "id": id,
        "result": { "outcome": { "outcome": "selected", "optionId": "allow_once" } },
    })
}

#[test_case(allow_once(ANSWERED_ID), PermissionAnswer::AllowOnce ; "selected_option")]
#[test_case(serde_json::json!({ "id": ANSWERED_ID, "result": { "outcome": { "outcome": "cancelled" } } }), PermissionAnswer::Deny ; "cancelled_outcome")]
#[test_case(serde_json::json!({ "id": ANSWERED_ID, "result": { "nonsense": true } }), PermissionAnswer::Deny ; "unparsable_result")]
#[test_case(serde_json::json!({ "id": ANSWERED_ID, "error": { "code": -32603 } }), PermissionAnswer::Deny ; "jsonrpc_error")]
fn permission_answer_maps_response(raw: Value, expected: PermissionAnswer) {
    assert_eq!(permission_answer(&raw), expected);
}

#[test_case(serde_json::json!({}) => false ; "missing")]
#[test_case(serde_json::json!({ "params": { "clientCapabilities": { "session": { "configOptions": { "boolean": {} } } } } }) => true ; "object")]
#[test_case(serde_json::json!({ "params": { "clientCapabilities": { "session": { "configOptions": { "boolean": true } } } } }) => false ; "non_object")]
fn boolean_config_capability_requires_object(raw: Value) -> bool {
    supports_boolean_config(&raw)
}

fn server_awaiting_answer() -> (Server, PendingAnswer, Receiver<Value>, RootTurns) {
    server_awaiting_answer_with_checkpoint(successful_checkpoint())
}

fn server_awaiting_answer_with_checkpoint(
    checkpoint: Arc<
        dyn makima_storage::checkpoint::CheckpointWriter<
                makima_agent::session::coordinator::SessionCheckpoint,
            >,
    >,
) -> (Server, PendingAnswer, Receiver<Value>, RootTurns) {
    server_with_parked_provider(checkpoint, Vec::new())
}

/// [`server_awaiting_answer_with_checkpoint`] over a history that holds
/// an answered exchange, so a compaction has something to compact.
fn server_with_answered_history(
    checkpoint: Arc<
        dyn makima_storage::checkpoint::CheckpointWriter<
                makima_agent::session::coordinator::SessionCheckpoint,
            >,
    >,
) -> (Server, PendingAnswer, Receiver<Value>, RootTurns) {
    let answer = Message {
        role: Role::Assistant,
        content: vec![MsgBlock::Text {
            text: SEEDED_ANSWER.into(),
        }],
        ..Default::default()
    };
    server_with_parked_provider(
        checkpoint,
        vec![Message::user(SEEDED_QUESTION.into()), answer],
    )
}

fn server_with_parked_provider(
    checkpoint: Arc<
        dyn makima_storage::checkpoint::CheckpointWriter<
                makima_agent::session::coordinator::SessionCheckpoint,
            >,
    >,
    history: Vec<Message>,
) -> (Server, PendingAnswer, Receiver<Value>, RootTurns) {
    let (out_tx, out_rx) = flume::unbounded();
    let (requests, requests_rx) = flume::unbounded();
    let (release, released) = flume::unbounded();
    let provider: Arc<dyn makima_providers::provider::Provider> = Arc::new(ParkedProvider {
        requests,
        release: released,
        temporary_release: None,
    });
    let prepared = Arc::clone(&provider);
    let catalog = ModelCatalog::default();
    let events = makima_lua::EventHandle::disconnected_for_test();
    let mut services = HeadlessServices::new("ACP", &catalog, events.clone());
    let params = test_params(
        spec_providers().model(&model_id(OFFLINE_SPEC)).unwrap(),
        PathBuf::from("/project"),
    );
    let mut interactive = interactive_params(&params, params.initial_wd.clone(), false);
    interactive.project_config = ProjectConfig::for_project(&params.initial_wd);
    interactive.providers = spec_providers();
    interactive.state_dir = None;
    let (compaction_entered, entered) = flume::unbounded();
    let (compaction_release, release_compaction) = flume::unbounded();
    let registry = Arc::new(ToolRegistry::new());
    registry.set_compaction_strategy(GatedStrategy {
        entered: compaction_entered,
        release: release_compaction,
    });
    interactive.registry = registry;
    let directory = Arc::new(TempDir::new().unwrap());
    let storage = StateDir::from_path(directory.path().to_path_buf());
    let mut seed = StoredSession::new(model_id(OFFLINE_SPEC), "/project");
    seed.replace_messages(history);
    let mut handle = smol::block_on(open(OpenRequest {
        params: interactive,
        durability: Durability::Persistent {
            storage: &storage,
            source: Box::new(SessionSource::New(seed)),
            explicit_model: false,
            require_matching_cwd: false,
            skip_startup_if_children_continue: true,
        },
        options: Default::default(),
        model_options: vec![model_id(FAST_SPEC), model_id(OFFLINE_SPEC)],
        prepare: Box::new(move |model| {
            Box::pin(async move {
                Ok(PreparedProvider {
                    model,
                    provider: prepared,
                })
            })
        }),
        services: &mut services,
    }))
    .unwrap();
    let root = handle.root().clone();
    let command_root = services.into_bound().unwrap().root;
    smol::block_on(handle.coordinator.close()).unwrap();
    let answer_rx = handle.answers.register(root.id());
    let turns = RootTurns {
        actor: root.actor().unwrap(),
        requests: requests_rx,
        release,
        compaction: Some(CompactionGate {
            entered,
            release: compaction_release,
        }),
        storage: Some(Arc::clone(&directory)),
    };
    let coordinator = test_coordinator_with(
        handle.session_id.id(),
        OFFLINE_SPEC,
        Default::default(),
        checkpoint,
    );
    coordinator
        .bind_permissions(Arc::clone(&handle.permissions))
        .unwrap();
    coordinator
        .bind_actor(
            root.clone(),
            Arc::new(move |spec| {
                let provider = Arc::clone(&provider);
                let model = spec_providers()
                    .model(&spec)
                    .map_err(makima_agent::config_change::unresolved_model);
                Box::pin(async move {
                    Ok(PreparedProvider {
                        model: model?,
                        provider,
                    })
                })
            }),
            Arc::new(|_| {}),
        )
        .unwrap();
    let command_registry = test_registry(&[]);
    let command_target = command_registry.bind_target_with_presentation(
        makima_agent::command::session_capabilities(),
        makima_agent::command::portable_capabilities(),
        Arc::new(
            makima_agent::command::SessionCommandHost::new(
                handle.control_tx.clone(),
                coordinator.clone(),
                spec_providers(),
            )
            .with_reset_session_guidance(NEW_SESSION_GUIDANCE),
        ),
    );
    handle.coordinator = coordinator.clone();
    let server = Server {
        out_tx: out_tx.clone(),
        catalog: ModelCatalog::default(),
        session: Some(SessionState {
            option_projection: Some(Arc::new(OptionProjection {
                out_tx: out_tx.clone(),
                session_id: SessionId::from(handle.session_id.to_string()),
                read: coordinator.read(),
                supports_boolean: false,
                emitted_version: Mutex::new(coordinator.read().options().version),
            })),
            handle,
            orchestration: None,
            pending: Arc::new(Mutex::new(Pending {
                permissions: HashMap::from([(ANSWERED_ID, answer_rx.key())]),
                ask_root: Some(command_root.target.clone()),
                ..Default::default()
            })),
            command_registry,
            command_target,
            command_root,
            command_projection_task: smol::spawn(async {}),
            event_pump: EventPump::idle(),
            option_projection_task: hold(directory),
        }),
        elicitation: false,
        supports_boolean: false,
        lua_event_handle: makima_lua::EventHandle::disconnected_for_test(),
        dispatch: None,
    };
    (server, answer_rx, out_rx, turns)
}

#[test]
fn registration_error_preserves_open_elsewhere_message() {
    let error = session_registration_error(session_lock::OPEN_ELSEWHERE_MSG.to_owned());

    assert_eq!(error.code, AcpError::internal_error().code);
    assert_eq!(
        error.data,
        Some(json_str(&session_lock::OPEN_ELSEWHERE_MSG))
    );
}

/// Its turn does not go on beside the session that is to replace it.
#[test_case(false ; "idle")]
#[test_case(true ; "in_a_turn")]
fn a_new_session_that_fails_keeps_the_active_one(in_turn: bool) {
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let state_path = cwd.path().join("not-a-directory");
        std::fs::write(&state_path, "file").unwrap();
        let params = test_params(
            spec_providers().model(&model_id(OFFLINE_SPEC)).unwrap(),
            state_path,
        );
        let (mut srv, _, _, turns) = server_awaiting_answer();
        let active = srv.session.as_ref().unwrap().handle.root().clone();
        if in_turn {
            let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
            let prompt = prompt_request(&session_id, "first", false);
            handle_prompt(&mut srv, &prompt, &RequestId::Number(41))
                .await
                .unwrap();
            turns.next().await;
        }
        let request = serde_json::json!({
            "params": { "cwd": cwd.path(), "mcpServers": [] }
        });
        let error = new_session(&mut srv, &request, &params).await.unwrap_err();
        assert_eq!(error.code, AcpError::internal_error().code);
        assert!(error.data.is_some());
        let kept = srv.session.as_ref().unwrap().handle.root();
        assert_eq!(kept.id(), active.id());
        assert!(active.is_live());
        if in_turn {
            turns.assert_cancelled(&turns.latest()).await;
        } else {
            turns.assert_untouched();
        }
        close_session(&mut srv).await;
    });
}

#[test]
fn failed_startup_checkpoint_retires_routing_on_close() {
    let (entered, entering) = flume::bounded(1);
    let (release, released) = flume::bounded(1);
    let checkpoint = Arc::new(
        move |request: makima_storage::checkpoint::CheckpointRequest<
            makima_agent::session::coordinator::SessionCheckpoint,
        >| {
            let entered = entered.clone();
            let released = released.clone();
            Box::pin(async move {
                entered.send_async(()).await.unwrap();
                released.recv_async().await.unwrap();
                Err(makima_storage::checkpoint::CheckpointError::Save {
                    session_id: request.session_id,
                    message: Arc::from(SAVE_FAILED),
                })
            }) as makima_storage::checkpoint::CheckpointFuture
        },
    );
    let (mut srv, _, _, turns) = server_awaiting_answer_with_checkpoint(checkpoint);
    smol::block_on(async {
        let tmp = TempDir::new().unwrap();
        let storage = StateDir::from_path(tmp.path().to_path_buf());
        let state = srv.session.as_mut().unwrap();
        let id = state.handle.session_id.id();
        let input = state.input_tx().clone();
        let lock = session_lock::claim(&storage, &id).unwrap().unwrap();
        let (result, ()) = smol::future::zip(
            headless::checkpoint_startup_config(state.handle.root(), state.coordinator()),
            async {
                entering.recv_async().await.unwrap();
                assert!(session_lock::claim(&storage, &id).unwrap().is_none());
                release.send_async(()).await.unwrap();
            },
        )
        .await;
        assert!(matches!(result, Err(error) if error.contains(SAVE_FAILED)));
        close_session(&mut srv).await;
        assert!(srv.session.is_none());
        assert!(SessionCoordinatorHandle::resolve(id).is_err());
        assert!(
            input
                .admit(AgentInput::new(String::new(), Vec::new()))
                .await
                .is_err()
        );
        drop(lock);
        assert!(session_lock::claim(&storage, &id).unwrap().is_some());
        turns.assert_untouched();
    });
}

#[test]
fn switching_back_to_session_preserves_intervening_append() {
    const OTHER_TITLE: &str = "title written by another owner";
    const NEW_DRAFT: &str = "draft after loading again";
    const TITLE_KIND: &str = "title";
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let mut params = test_params(
            spec_providers().model(&model_id(OFFLINE_SPEC)).unwrap(),
            cwd.path().to_path_buf(),
        );
        params.providers = spec_providers();
        let (mut srv, _, _, _) = server_awaiting_answer();
        let request = serde_json::json!({ "params": { "cwd": cwd.path(), "mcpServers": [] }});
        new_session(&mut srv, &request, &params).await.unwrap();
        let session = srv.session.as_ref().unwrap();
        let id = session.handle.session_id.id();
        save_with_post(session).await;
        new_session(&mut srv, &request, &params).await.unwrap();

        let store = params.storage.store().unwrap();
        let session_id = id.to_string();
        let lease = session_lock::claim(&params.storage, &id).unwrap().unwrap();
        let head = store.journal_head(&session_id).unwrap().unwrap();
        let title =
            serde_json::json!({"t": TITLE_KIND, "seq": head.next_seq, "title": OTHER_TITLE});
        store
            .append(
                lease.lease(),
                &session_id,
                head.next_ord,
                vec![RecordIn {
                    kind: TITLE_KIND.into(),
                    payload: title.to_string(),
                }],
            )
            .unwrap();
        lease.release().unwrap();
        let prefix = store.load_all(&session_id).unwrap();

        let load = serde_json::json!({ "params": {
            "sessionId": id.to_string(), "cwd": cwd.path(), "mcpServers": []
        }});
        load_session(&mut srv, &load, &params).await.unwrap();
        let handle = &srv.session.as_ref().unwrap().handle;
        assert_eq!(handle.projection().title(), OTHER_TITLE);
        let journal = handle.manager.journal();
        journal.set_draft(MakimaId::generate(), None, Some(NEW_DRAFT.into()), None);
        handle.drain().await.unwrap();
        close_session(&mut srv).await;

        assert!(store.load_all(&session_id).unwrap().starts_with(&prefix));
        let loaded = StoredSession::load(id, &params.storage).unwrap();
        assert_eq!(loaded.title, OTHER_TITLE);
        assert_eq!(loaded.meta.input_draft.as_deref(), Some(NEW_DRAFT));
    });
}

/// An editor keeps the id of a thread the user never prompted and loads it
/// later. The store has no such session, so the client gets it back empty.
#[test_case(false; "still_open")]
#[test_case(true; "after_a_restart")]
fn unprompted_session_loads_empty(restarted: bool) {
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let mut params = test_params(
            spec_providers().model(&model_id(OFFLINE_SPEC)).unwrap(),
            cwd.path().to_path_buf(),
        );
        params.providers = spec_providers();
        let (mut srv, _, _, _) = server_awaiting_answer();
        let request = serde_json::json!({ "params": { "cwd": cwd.path(), "mcpServers": [] }});
        new_session(&mut srv, &request, &params).await.unwrap();
        let id = srv.session.as_ref().unwrap().handle.session_id.id();
        let plan = ModeId::Plan.key();
        let set_mode =
            serde_json::json!({ "params": { "sessionId": id.to_string(), "modeId": plan }});
        handle_set_mode(&mut srv, &set_mode, &params).await.unwrap();
        if restarted {
            close_session(&mut srv).await;
        }

        let request = serde_json::json!({ "params": {
            "sessionId": id.to_string(), "cwd": cwd.path(), "mcpServers": []
        }});
        load_session(&mut srv, &request, &params).await.unwrap();

        let session = srv.session.as_ref().unwrap();
        assert_eq!(session.handle.session_id.id(), id);
        assert!(session.handle.opening_history().is_empty());
        let config = session.handle.root().effective_config().unwrap().unwrap();
        let expected = if restarted {
            AgentMode::Build.id()
        } else {
            ModeId::Plan
        };
        assert_eq!(config.mode.id(), expected);
        assert!(StoredSession::load(id, &params.storage).is_err());
        save_with_post(session).await;
        assert!(StoredSession::load(id, &params.storage).is_ok());
        close_session(&mut srv).await;
    });
}

/// An empty answer would hide that the session is gone, or that the client
/// asks the wrong makima for it.
#[test_case(false; "never_existed")]
#[test_case(true; "deleted")]
fn session_that_is_gone_does_not_load(deleted: bool) {
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let mut params = test_params(
            spec_providers().model(&model_id(OFFLINE_SPEC)).unwrap(),
            cwd.path().to_path_buf(),
        );
        params.providers = spec_providers();
        let (mut srv, _, _, _) = server_awaiting_answer();
        let request = serde_json::json!({ "params": { "cwd": cwd.path(), "mcpServers": [] }});
        new_session(&mut srv, &request, &params).await.unwrap();
        let session = srv.session.as_ref().unwrap();
        let mut id = session.handle.session_id.id();
        save_with_post(session).await;
        close_session(&mut srv).await;
        if deleted {
            StoredSession::delete(id, &params.storage).unwrap();
        } else {
            id = MakimaId::generate();
        }

        let request = serde_json::json!({ "params": {
            "sessionId": id.to_string(), "cwd": cwd.path(), "mcpServers": []
        }});
        let error = load_session(&mut srv, &request, &params).await.unwrap_err();

        assert_eq!(error.code, AcpError::resource_not_found(None).code);
        assert!(srv.session.is_none());
    });
}

#[test]
fn busy_session_load_keeps_active_session_and_same_id_can_retry() {
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let mut params = test_params(
            spec_providers().model(&model_id(OFFLINE_SPEC)).unwrap(),
            cwd.path().to_path_buf(),
        );
        params.providers = spec_providers();
        let (mut srv, _, _, turns) = server_awaiting_answer();
        let active = srv.session.as_ref().unwrap().handle.session_id.id();
        let mut seed = StoredSession::new(model_id(OFFLINE_SPEC), &cwd.path().to_string_lossy());
        seed.save(&params.storage).unwrap();
        let lock = session_lock::claim(&params.storage, &seed.id)
            .unwrap()
            .unwrap();
        let request = serde_json::json!({ "params": {
            "sessionId": seed.id.to_string(), "cwd": cwd.path(), "mcpServers": []
        }});
        let error = load_session(&mut srv, &request, &params).await.unwrap_err();
        assert_eq!(
            error.data,
            Some(json_str(&session_lock::OPEN_ELSEWHERE_MSG))
        );
        assert_eq!(srv.session.as_ref().unwrap().handle.session_id.id(), active);
        assert!(SessionCoordinatorHandle::resolve(seed.id).is_err());
        drop(lock);
        load_session(&mut srv, &request, &params).await.unwrap();
        assert_eq!(
            srv.session.as_ref().unwrap().handle.session_id.id(),
            seed.id
        );
        assert!(
            session_lock::claim(&params.storage, &seed.id)
                .unwrap()
                .is_none()
        );
        turns.assert_untouched();
        close_session(&mut srv).await;
        assert!(
            session_lock::claim(&params.storage, &seed.id)
                .unwrap()
                .is_some()
        );
    });
}

#[test]
fn close_retires_routing_with_retained_coordinator() {
    smol::block_on(async {
        let (mut srv, ..) = server_awaiting_answer();
        let id = srv.session.as_ref().unwrap().handle.session_id.id();
        let coordinator = srv.session.as_ref().unwrap().coordinator().clone();
        close_session(&mut srv).await;
        let replacement = test_coordinator(id, OFFLINE_SPEC);
        assert!(
            coordinator
                .set_option(
                    makima_agent::session::options::YOLO_OPTION_ID,
                    makima_agent::session::options::ENABLED_VALUE
                )
                .await
                .is_err()
        );
        replacement.close().await.unwrap();
    });
}

#[test]
fn close_denies_outstanding_permission_requests() {
    smol::block_on(async {
        let (mut srv, permission_rx, ..) = server_awaiting_answer();
        let pending = Arc::clone(&srv.session.as_ref().unwrap().pending);

        close_session(&mut srv).await;

        assert_eq!(
            permission_rx.try_recv().ok(),
            Some(PermissionAnswer::Deny.encode())
        );
        assert!(pending.lock().unwrap().permissions.is_empty());
    });
}

#[test]
fn operation_terminal_is_compare_and_set() {
    let pending = Arc::new(Mutex::new(Pending {
        operation: Some(PendingOperation {
            id: 7,
            request_id: RequestId::Number(41),
            kind: OperationKind::TestLocal,
            run_id: None,
            cancelling: false,
            cancel: None,
            joined: Vec::new(),
        }),
        ..Pending::default()
    }));

    assert!(take_operation(&pending, 6, OperationKind::TestLocal).is_none());
    assert!(take_operation(&pending, 7, OperationKind::PrimaryTurn).is_none());
    let operation = take_operation(&pending, 7, OperationKind::TestLocal).unwrap();
    assert_eq!(operation, RequestId::Number(41));
    assert!(take_operation(&pending, 7, OperationKind::TestLocal).is_none());
}

#[test]
fn operation_is_removed_before_response() {
    let pending = Arc::new(Mutex::new(Pending {
        operation: Some(PendingOperation {
            id: 8,
            request_id: RequestId::Number(42),
            kind: OperationKind::TestLocal,
            run_id: None,
            cancelling: true,
            cancel: None,
            joined: Vec::new(),
        }),
        ..Pending::default()
    }));

    assert!(finish_operation(
        &pending,
        8,
        OperationKind::TestLocal,
        |request_id| {
            assert_eq!(request_id, RequestId::Number(42));
            assert!(pending.try_lock().unwrap().operation.is_none());
        },
    ));
}

#[test]
fn primary_terminal_cannot_finish_local_operation() {
    let pending = Arc::new(Mutex::new(Pending {
        operation: Some(PendingOperation {
            id: 9,
            request_id: RequestId::Number(43),
            kind: OperationKind::TestLocal,
            run_id: None,
            cancelling: false,
            cancel: None,
            joined: Vec::new(),
        }),
        ..Pending::default()
    }));

    assert!(take_active_operation(&pending, OperationKind::PrimaryTurn).is_none());
    assert!(take_active_operation(&pending, OperationKind::TestLocal).is_some());
}

#[test]
fn primary_prompt_retains_pending_operation_until_terminal() {
    smol::block_on(async {
        let (mut srv, _, _, turns) = server_awaiting_answer();
        let session_id = srv.session.as_ref().unwrap().handle.session_id.id();
        let coordinator = srv.session.as_ref().unwrap().coordinator().clone();
        let request_id = RequestId::Number(41);
        handle_prompt(
            &mut srv,
            &prompt_request(&session_id.to_string(), "hello", false),
            &request_id,
        )
        .await
        .unwrap();
        assert_eq!(turns.next_text().await, "hello");

        let pending = &srv.session.as_ref().unwrap().pending;
        assert!(pending.lock().unwrap().operation.is_some());
        let operation = take_active_operation(pending, OperationKind::PrimaryTurn).unwrap();
        assert_eq!(operation, request_id);
        assert!(take_active_operation(pending, OperationKind::PrimaryTurn).is_none());
        coordinator.close().await.unwrap();
    });
}

#[test]
fn slash_update_precedes_prompt_response() {
    smol::block_on(async {
        let (mut srv, _, out_rx, _) = server_awaiting_answer();
        let session = srv.session.as_mut().unwrap();
        let coordinator = session.coordinator().clone();
        coordinator
            .set_option(makima_agent::session::options::MODEL_OPTION_ID, FAST_SPEC)
            .await
            .unwrap();
        session.option_projection = Some(Arc::new(OptionProjection {
            out_tx: srv.out_tx.clone(),
            session_id: SessionId::from(session.handle.session_id.to_string()),
            read: coordinator.read(),
            supports_boolean: srv.supports_boolean,
            emitted_version: Mutex::new(coordinator.read().options().version),
        }));
        let request_id = RequestId::Number(42);
        handle_prompt(
            &mut srv,
            &serde_json::json!({
                "params": {
                    "sessionId": coordinator.read().session_id().to_string(),
                    "prompt": [{ "type": "text", "text": "/fast" }]
                }
            }),
            &request_id,
        )
        .await
        .unwrap();

        let update = out_rx.recv_async().await.unwrap();
        assert_eq!(update["method"], "session/update");
        assert_eq!(
            update["params"]["update"]["configOptions"]
                .as_array()
                .map(Vec::len),
            Some(5)
        );
        let response = out_rx.recv_async().await.unwrap();
        assert_eq!(response["id"], 42);
        coordinator.close().await.unwrap();
    });
}

#[test_case(false, serde_json::json!(makima_agent::session::options::ENABLED_VALUE) ; "legacy_value_id")]
#[test_case(true, serde_json::json!({ "type": "boolean", "value": true }) ; "boolean_value")]
fn set_config_accepts_legacy_and_boolean_values(supports_boolean: bool, value: Value) {
    let (mut srv, _, out_rx, _) = server_awaiting_answer();
    srv.supports_boolean = supports_boolean;
    Arc::get_mut(
        srv.session
            .as_mut()
            .unwrap()
            .option_projection
            .as_mut()
            .unwrap(),
    )
    .unwrap()
    .supports_boolean = supports_boolean;
    let coordinator = srv.session.as_ref().unwrap().coordinator().clone();
    let active_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
    let mut request = serde_json::json!({
        "params": {
            "sessionId": active_id,
            "configId": makima_agent::session::options::YOLO_OPTION_ID,
        }
    });
    if supports_boolean {
        request["params"]["type"] = value["type"].clone();
        request["params"]["value"] = value["value"].clone();
    } else {
        request["params"]["value"] = value;
    }
    let response = smol::block_on(handle_set_config(&mut srv, &request)).unwrap();
    let AgentResponse::SetSessionConfigOptionResponse(response) = response else {
        panic!("expected config option response");
    };
    let wire = serde_json::to_value(&response.config_options[1]).unwrap();
    assert_eq!(
        wire["type"],
        if supports_boolean {
            "boolean"
        } else {
            "select"
        }
    );
    assert!(srv.session.as_ref().unwrap().handle.permissions.is_yolo());
    assert!(out_rx.is_empty());
    smol::block_on(coordinator.close()).unwrap();
}

#[test]
fn acp_rejected_plugin_option_does_not_mutate_or_checkpoint() {
    const OPTION_ID: &str = "choice.value";
    const REJECTED_VALUE: &str = "rejected";
    const SOURCE: &str = r#"
        makima.api.register_session_option({
            id = "choice.value",
            name = "Choice",
            description = "Test choice",
            category = "mode",
            values = {
                { value = "accepted", name = "Accepted" },
                { value = "rejected", name = "Rejected" },
            },
            initial_value = "accepted",
            validate = function(value)
                if value == "rejected" then return false, "rejected by test" end
                return true
            end,
        })
    "#;

    let (mut srv, _, out_rx, _) = server_awaiting_answer();
    let old = srv.session.as_ref().unwrap().coordinator();
    let session_id = old.read().session_id();
    smol::block_on(old.close()).unwrap();

    let host =
        makima_lua::PluginHost::new(BUNDLE, Arc::new(makima_agent::tools::ToolRegistry::new()))
            .unwrap();
    host.load_source("choice", SOURCE).unwrap();
    let lua = host.event_handle();
    let checkpoints = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let checkpoint: Arc<
        dyn makima_storage::checkpoint::CheckpointWriter<
                makima_agent::session::coordinator::SessionCheckpoint,
            >,
    > = {
        let checkpoints = Arc::clone(&checkpoints);
        Arc::new(
            move |request: makima_storage::checkpoint::CheckpointRequest<_>| {
                checkpoints.fetch_add(1, Ordering::Relaxed);
                Box::pin(async move {
                    Ok(makima_storage::checkpoint::CheckpointAck::for_request(
                        &request,
                    ))
                }) as makima_storage::checkpoint::CheckpointFuture
            },
        )
    };
    let coordinator = test_coordinator_with(
        session_id,
        OFFLINE_SPEC,
        lua.session_option_catalog(),
        checkpoint,
    );
    let before = coordinator.read().options();
    let session = srv.session.as_mut().unwrap();
    session.handle.coordinator = coordinator.clone();
    session.option_projection = Some(Arc::new(OptionProjection {
        out_tx: srv.out_tx.clone(),
        session_id: SessionId::from(session_id.to_string()),
        read: coordinator.read(),
        supports_boolean: false,
        emitted_version: Mutex::new(before.version),
    }));
    srv.lua_event_handle = lua;

    let error = smol::block_on(handle_set_config(
        &mut srv,
        &serde_json::json!({
            "params": {
                "sessionId": session_id.to_string(),
                "configId": OPTION_ID,
                "value": REJECTED_VALUE,
            }
        }),
    ))
    .unwrap_err();

    assert_eq!(error.code, AcpError::invalid_params().code);
    assert_eq!(
        error.data,
        Some(Value::String(
            "session option callback failed: rejected by test".to_owned()
        ))
    );
    assert_eq!(coordinator.read().options(), before);
    assert_eq!(checkpoints.load(Ordering::Relaxed), 0);
    assert!(out_rx.is_empty());
    smol::block_on(coordinator.close()).unwrap();
}

#[test]
fn set_config_projection_applies_host_state_before_response() {
    let (mut srv, _, out_rx, _) = server_awaiting_answer();
    let coordinator = srv.session.as_ref().unwrap().coordinator().clone();
    let active_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
    let response = smol::block_on(handle_set_config(
        &mut srv,
        &serde_json::json!({
            "params": {
                "sessionId": active_id,
                "configId": makima_agent::session::options::YOLO_OPTION_ID,
                "value": makima_agent::session::options::ENABLED_VALUE,
            }
        }),
    ))
    .unwrap();
    let AgentResponse::SetSessionConfigOptionResponse(response) = response else {
        panic!("expected config option response");
    };
    assert!(matches!(
        response.config_options[1].kind,
        agent_client_protocol_schema::SessionConfigKind::Select(ref option)
            if option.current_value.to_string() == makima_agent::session::options::ENABLED_VALUE
    ));
    assert!(srv.session.as_ref().unwrap().handle.permissions.is_yolo());
    assert!(out_rx.is_empty(), "direct config set does not emit twice");
    assert_eq!(
        coordinator
            .read()
            .options()
            .options
            .iter()
            .find(|option| {
                option.definition.id.as_ref() == makima_agent::session::options::YOLO_OPTION_ID
            })
            .unwrap()
            .current_value
            .as_ref(),
        makima_agent::session::options::ENABLED_VALUE
    );
    smol::block_on(coordinator.close()).unwrap();
}

#[test]
fn config_model_change_clears_ineligible_fast_mode() {
    let (mut srv, ..) = server_awaiting_answer();
    let coordinator = srv.session.as_ref().unwrap().coordinator().clone();
    smol::block_on(async {
        coordinator
            .set_option(makima_agent::session::options::MODEL_OPTION_ID, FAST_SPEC)
            .await
            .unwrap();
        coordinator
            .set_option(
                makima_agent::session::options::FAST_OPTION_ID,
                makima_agent::session::options::ENABLED_VALUE,
            )
            .await
            .unwrap();
    });
    let active_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
    let result = smol::block_on(handle_set_config(
        &mut srv,
        &serde_json::json!({
            "params": {
                "sessionId": active_id,
                "configId": methods::MODEL_CONFIG_ID,
                "value": OFFLINE_SPEC,
            }
        }),
    ));

    let response = result.unwrap();
    let AgentResponse::SetSessionConfigOptionResponse(response) = response else {
        panic!("expected config option response");
    };
    assert_eq!(response.config_options.len(), 5);
    let snapshot = coordinator.read().options();
    assert_eq!(snapshot.options[0].current_value.as_ref(), OFFLINE_SPEC);
    assert_eq!(
        snapshot.options[2].current_value.as_ref(),
        makima_agent::session::options::DISABLED_VALUE
    );
    smol::block_on(coordinator.close()).unwrap();
}

#[test]
fn only_the_outstanding_request_id_is_answered() {
    let (srv, answer_rx, ..) = server_awaiting_answer();

    handle_incoming_response(&srv, &allow_once(UNKNOWN_ID));
    assert!(answer_rx.is_empty(), "an unknown id is dropped");

    handle_incoming_response(&srv, &allow_once(ANSWERED_ID));
    assert_eq!(
        answer_rx.try_recv().ok(),
        Some(PermissionAnswer::AllowOnce.encode())
    );

    handle_incoming_response(&srv, &allow_once(ANSWERED_ID));
    assert!(
        answer_rx.is_empty(),
        "a replayed answer cannot land on the next request"
    );
}

const GHOST_MODE: &str = "ghost";

fn configure_test_paths() {
    makima_storage::paths::init_shared_for_test();
}

fn test_providers(models: Arc<Mutex<Vec<ModelInfo>>>) -> Arc<ProviderRegistry> {
    makima_lua::test_support::offline_registry(DISCOVERY_PROVIDER, models)
}

fn test_model(spec: &str) -> Model {
    test_providers(Arc::default())
        .model(&model_id(spec))
        .unwrap()
}

fn model_id(text: &str) -> ModelId {
    ModelId::parse(text).unwrap()
}

#[test]
fn closing_a_session_releases_its_orchestration() {
    configure_test_paths();
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let host =
            makima_lua::PluginHost::new(BUNDLE, Arc::new(makima_agent::tools::ToolRegistry::new()))
                .unwrap();
        let mut params = test_params(test_model(SPAWN_TEST_SPEC), cwd.path().to_path_buf());
        params.lua_event_handle = host.event_handle();
        let (out_tx, _out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: host.event_handle(),
            dispatch: None,
        };
        new_session(
            &mut srv,
            &serde_json::json!({ "params": { "cwd": cwd.path(), "mcpServers": [] } }),
            &params,
        )
        .await
        .unwrap();
        let orchestration = Arc::clone(
            srv.session
                .as_ref()
                .unwrap()
                .orchestration
                .as_ref()
                .unwrap(),
        );
        close_session(&mut srv).await;
        host.wait_for_worker_barrier_for_test();
        assert_eq!(Arc::strong_count(&orchestration), 1);
    });
}

/// A client brings its servers with each session, so only the merge can tell
/// whether `--disallowed-tools` names a server this session has, and names it
/// in one way.
#[test_case(&[INJECTED_SERVER], None ; "injected_server_is_known")]
#[test_case(&[], Some(UNKNOWN_SERVER_ERR) ; "unknown_server_fails_the_session")]
#[test_case(&[INJECTED_SERVER, SERVER_NAMED_MCP], Some(AMBIGUOUS_NAME_ERR) ; "server_named_mcp_fails_the_claude_code_spelling")]
fn new_session_checks_disallowed_servers_after_the_merge(servers: &[&str], error: Option<&str>) {
    configure_test_paths();
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let mut params = test_params(test_model(SPAWN_TEST_SPEC), cwd.path().to_path_buf());
        params.config.disabled_tools = vec![
            CLAUDE_CODE_INJECTED_TOOL.into(),
            BLOCKED_INJECTED_TOOL.into(),
        ];
        let servers: Vec<Value> = servers
            .iter()
            .map(|name| {
                serde_json::json!({
                    "type": "http",
                    "name": name,
                    "url": UNREACHABLE_SERVER_URL,
                    "headers": []
                })
            })
            .collect();
        let (mut srv, _, _out_rx, _) = server_awaiting_answer();
        let request = serde_json::json!({
            "params": { "cwd": cwd.path(), "mcpServers": servers }
        });
        let result = new_session(&mut srv, &request, &params).await;
        let Some(expected) = error else {
            result.unwrap();
            close_session(&mut srv).await;
            return;
        };
        let error = result.unwrap_err();
        let data = error.data.unwrap();
        let message = data.as_str().unwrap();
        assert!(message.contains(expected), "{message}");
        assert!(message.contains(BLOCKED_INJECTED_TOOL), "{message}");
    });
}

#[test_case(StateScope::Session; "session_slot")]
#[test_case(StateScope::Agent; "root_slot")]
fn new_session_replaces_state_scope_and_preserves_previous_values(scope: StateScope) {
    configure_test_paths();
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let params = test_params(test_model(SPAWN_TEST_SPEC), cwd.path().to_path_buf());
        let (mut srv, _, _out_rx, _) = server_awaiting_answer();
        let request = serde_json::json!({
            "params": { "cwd": cwd.path(), "mcpServers": [] }
        });
        new_session(&mut srv, &request, &params).await.unwrap();
        let previous = srv.session.as_ref().unwrap();
        let previous_id = previous.handle.session_id.id();
        let previous_root = previous.handle.root().clone();
        let previous_journal = previous.manager().journal();
        let spec = StateSlotSpec {
            key: RESET_STATE_KEY.into(),
            scope,
            version: 1,
        };
        let slot = previous_journal
            .register_state::<String>(spec.clone())
            .unwrap();
        let access = previous_root.state_access();
        let value = RESET_STATE_VALUE.to_owned();
        slot.set(&access, value.clone(), Some(StateRevision(0)))
            .unwrap();
        previous.handle.drain().await.unwrap();

        new_session(&mut srv, &request, &params).await.unwrap();

        let replacement = srv.session.as_ref().unwrap();
        let replacement_root = replacement.handle.root().clone();
        assert_ne!(replacement.handle.session_id.id(), previous_id);
        assert_ne!(replacement_root.id(), previous_root.id());
        let replacement_slot = replacement
            .manager()
            .journal()
            .register_state::<String>(spec)
            .unwrap();
        let fresh = replacement_slot
            .get(&replacement_root.state_access())
            .unwrap();
        assert_eq!(fresh.value, None);
        assert_eq!(fresh.revision, StateRevision(0));
        assert!(matches!(slot.get(&access), Err(StateError::StaleAccess)));
        assert!(matches!(
            slot.set(&access, value, None),
            Err(StateError::StaleAccess)
        ));
        assert!(matches!(
            slot.get(&previous_root.state_access()),
            Err(StateError::StaleAccess)
        ));
        let previous_session =
            Session::<Message, TokenUsage, ToolOutput>::load(previous_id, &params.storage).unwrap();
        let previous_state = previous_session.latest_state().unwrap();
        let agent = match scope {
            StateScope::Session => None,
            StateScope::Agent => Some(previous_root.id()),
        };
        assert_eq!(
            previous_state.scopes[&agent].plugins[RESET_STATE_KEY].value,
            Some(serde_json::json!(RESET_STATE_VALUE)),
        );
        close_session(&mut srv).await;
    });
}

#[test]
fn a_model_switch_applies_its_image_limits_to_the_stored_original() {
    /// Each model replies with the width of every image it was sent.
    const SOURCE: &str = r#"
        makima.api.register_provider({
            id = "images",
            display_name = "Images",
            models = {
                { id = "low", supports_vision = true, max_image_edge = 512, max_images = 1 },
                { id = "high", supports_vision = true, max_image_edge = 2576 },
                { id = "undeclared", supports_vision = true },
            },
            prepare = function()
                return {
                    stream = function(_, request)
                        local widths = {}
                        for _, message in ipairs(request.messages) do
                            for _, block in ipairs(message.content) do
                                if block.type == "image" then
                                    local bytes = assert(makima.base64.decode(block.source.data))
                                    widths[#widths + 1] = assert(makima.image.probe(bytes)).width
                                end
                            end
                        end
                        local text = table.concat(widths, " ")
                        return { message = { role = "assistant", content = { { type = "text", text = text } } } }
                    end,
                }
            end,
        })
    "#;
    const RECEIVED_WIDTH: u32 = 3000;
    const RECEIVED_HEIGHT: u32 = 40;
    const REPLIES: [(&str, &str); 3] = [
        ("images/low", "512"),
        ("images/high", "2576 2576"),
        ("images/undeclared", "1568 1568"),
    ];
    configure_test_paths();
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        host.load_source("images", SOURCE).unwrap();
        let providers = host
            .provider_registry(Default::default(), ModelTiers::default())
            .unwrap();
        let model = providers.model(&model_id(REPLIES[0].0)).unwrap();
        let mut params = test_params(model, cwd.path().to_path_buf());
        params.providers = providers;
        params.lua_event_handle = host.event_handle();
        let (out_tx, out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: host.event_handle(),
            dispatch: None,
        };
        new_session(
            &mut srv,
            &serde_json::json!({ "params": { "cwd": cwd.path(), "mcpServers": [] } }),
            &params,
        )
        .await
        .unwrap();
        let session = srv.session.as_ref().unwrap();
        let session_id = session.handle.session_id.id();
        let coordinator = session.coordinator().clone();

        let received = noise_image(RECEIVED_WIDTH, RECEIVED_HEIGHT);
        let image = serde_json::json!({
            "type": "image",
            "data": &*received.data,
            "mimeType": received.media_type.mime(),
        });
        let mut prompt = vec![image.clone(), image];
        for (id, (model, _)) in (1..).zip(REPLIES) {
            coordinator
                .set_model(ModelSelectionPatch::from(model_id(model)))
                .await
                .unwrap();
            prompt.push(serde_json::json!({ "type": "text", "text": model }));
            let raw = serde_json::json!({
                "params": { "sessionId": session_id.to_string(), "prompt": prompt }
            });
            handle_prompt(&mut srv, &raw, &RequestId::Number(id))
                .await
                .unwrap();
            prompt_terminal(&out_rx, id).await;
            prompt.clear();
        }
        close_session(&mut srv).await;

        let stored = StoredSession::load(session_id, &params.storage).unwrap();
        let replies: Vec<_> = stored
            .messages()
            .iter()
            .filter(|message| message.role == Role::Assistant)
            .map(text_of)
            .collect();
        assert_eq!(replies, REPLIES.map(|(_, widths)| widths));
        let images = images_of(&stored.messages()[0]);
        assert_eq!(images, [&received, &received]);
    });
}

/// A malformed permissions file fails session/new before the live
/// session is closed, so the client keeps the session it had.
#[test]
fn broken_permissions_keep_the_live_session() {
    configure_test_paths();
    smol::block_on(async {
        let (mut srv, _, _, turns) = server_awaiting_answer();
        let live = srv.session.as_ref().unwrap().handle.session_id.to_string();
        let cwd = TempDir::new().unwrap();
        let project = cwd.path().join(makima_config::PROJECT_DIR);
        std::fs::create_dir_all(&project).unwrap();
        std::fs::write(project.join("permissions.toml"), "[bash]\ndeyn = [\"x\"]\n").unwrap();
        let params = test_params(test_model(SPAWN_TEST_SPEC), cwd.path().to_path_buf());
        let error = new_session(
            &mut srv,
            &serde_json::json!({ "params": { "cwd": cwd.path(), "mcpServers": [] } }),
            &params,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, (-32603).into(), "{error:?}");
        assert_eq!(
            srv.session.as_ref().unwrap().handle.session_id.to_string(),
            live
        );
        turns.assert_untouched();
    });
}

#[test_case("plan", false ; "plan_lands_in_the_state_dir")]
#[test_case(GHOST_MODE, true ; "unknown_mode_is_invalid_params")]
fn set_mode_commits_through_the_shared_setter(mode: &str, invalid: bool) {
    configure_test_paths();
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let params = test_params(test_model(SPAWN_TEST_SPEC), cwd.path().to_path_buf());
        let (out_tx, _out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        new_session(
            &mut srv,
            &serde_json::json!({ "params": { "cwd": cwd.path(), "mcpServers": [] } }),
            &params,
        )
        .await
        .unwrap();
        let session = srv.session.as_ref().unwrap();
        let session_id = session.handle.session_id.to_string();
        let root = session.handle.root().clone();
        let result = handle_set_mode(
            &mut srv,
            &serde_json::json!({ "params": { "sessionId": session_id, "modeId": mode } }),
            &params,
        )
        .await;
        assert_eq!(
            result.as_ref().err().map(|error| error.code),
            invalid.then(|| AcpError::invalid_params().code)
        );
        let config = root.effective_config().unwrap().unwrap();
        if !invalid {
            let plan = config.mode.plan_path().unwrap();
            assert!(plan.starts_with(params.storage.path().join(makima_storage::plans::PLANS_DIR)));
            assert_eq!(
                config.mode_def,
                params
                    .lua_event_handle
                    .mode_registry()
                    .get(&makima_agent::ModeId::Plan)
            );
        } else {
            assert_eq!(config.mode, makima_agent::AgentMode::Build);
        }
        close_session(&mut srv).await;
    });
}

#[test]
fn acp_rejects_stale_session_ids_for_prompt_set_option_mode_and_cancel() {
    configure_test_paths();
    let (mut srv, answer_rx, _, turns) = server_awaiting_answer();
    let stale = MakimaId::generate().to_string();
    let prompt_error = smol::block_on(handle_prompt(
        &mut srv,
        &prompt_request(&stale, "hello", false),
        &RequestId::Number(9),
    ))
    .unwrap_err();
    assert_eq!(prompt_error.code, AcpError::resource_not_found(None).code);
    turns.assert_untouched();

    let config_error = smol::block_on(handle_set_config(
        &mut srv,
        &serde_json::json!({
            "params": {
                "sessionId": stale,
                "configId": makima_agent::session::options::YOLO_OPTION_ID,
                "value": makima_agent::session::options::ENABLED_VALUE
            }
        }),
    ))
    .unwrap_err();
    assert_eq!(config_error.code, AcpError::resource_not_found(None).code);

    let params = test_params(test_model(SPAWN_TEST_SPEC), PathBuf::new());
    let mode_error = smol::block_on(handle_set_mode(
        &mut srv,
        &serde_json::json!({
            "params": {
                "sessionId": stale,
                "modeId": "build"
            }
        }),
        &params,
    ))
    .unwrap_err();
    assert_eq!(mode_error.code, AcpError::resource_not_found(None).code);

    handle_notification(
        &srv,
        "session/cancel",
        &serde_json::json!({ "params": { "sessionId": stale } }),
    );
    handle_incoming_response(&srv, &allow_once(ANSWERED_ID));
    assert_eq!(
        answer_rx.try_recv().ok(),
        Some(PermissionAnswer::AllowOnce.encode()),
        "stale cancellation must not cancel the active session"
    );
}

#[test]
fn cancel_denies_all_outstanding_permission_requests() {
    let (srv, answer_rx, ..) = server_awaiting_answer();
    let session = srv.session.as_ref().unwrap();
    let subagent_answer_rx = session.answers().register(AgentId::generate());
    let mut pending = session.pending.lock().unwrap();
    pending
        .permissions
        .insert(ANSWERED_ID + 1, subagent_answer_rx.key());
    pending.operation = Some(PendingOperation {
        id: 1,
        request_id: RequestId::Number(41),
        kind: OperationKind::TestLocal,
        run_id: None,
        cancelling: false,
        cancel: None,
        joined: Vec::new(),
    });
    drop(pending);
    handle_notification(
        &srv,
        "session/cancel",
        &serde_json::json!({
            "params": {
                "sessionId": srv.session.as_ref().unwrap().handle.session_id.to_string()
            }
        }),
    );

    assert_eq!(
        answer_rx.try_recv().ok(),
        Some(PermissionAnswer::Deny.encode())
    );
    assert_eq!(
        subagent_answer_rx.try_recv().ok(),
        Some(PermissionAnswer::Deny.encode())
    );
    handle_incoming_response(&srv, &allow_once(ANSWERED_ID));
    assert!(answer_rx.is_empty(), "the late answer must be ignored");
}

#[test]
fn cancel_during_permission_allows_the_next_prompt() {
    smol::block_on(async {
        let (mut srv, _, out_rx, turns) = server_awaiting_answer();
        let (event_tx, event_rx) = flume::unbounded::<Envelope>();
        let session = srv.session.as_ref().unwrap();
        session.pending.lock().unwrap().permissions.clear();
        let answers = session.answers().clone();
        let agent = session.command_root.target.id();
        let answer_rx = answers.register(agent);
        start_event_pump(
            &test_event_source(event_rx),
            session.handle.session_id.clone(),
            srv.out_tx.clone(),
            Arc::clone(&session.pending),
            false,
            session.answers().clone(),
            session.coordinator().read(),
            CallUpdates::new(makima_storage::paths::home()),
            PUMP_TRUSTED,
            None,
        )
        .detach();
        let session_id = session.handle.session_id.to_string();

        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "first", false),
            &RequestId::Number(41),
        )
        .await
        .unwrap();
        assert_eq!(turns.next_text().await, "first");
        let first = turns.latest();
        event_tx
            .send_async(Envelope {
                event: AgentEvent::PermissionRequest {
                    call: "tool-1".into(),
                    ask: answer_rx.key(),
                    tool: makima_config::ToolKey::Native(Arc::from("bash")),
                    scopes: vec!["echo first".to_string()],
                    called: "tool".into(),
                    input: Default::default(),
                },
                subagent: None,
                identity: None,
            })
            .await
            .unwrap();
        let permission = out_rx.recv_async().await.unwrap();
        assert_eq!(permission["method"], "session/request_permission");
        let permission_id = permission["id"].as_i64().unwrap();

        handle_notification(
            &srv,
            "session/cancel",
            &serde_json::json!({ "params": { "sessionId": session_id } }),
        );
        assert_eq!(
            answer_rx.recv().await.unwrap(),
            PermissionAnswer::Deny.encode()
        );
        handle_incoming_response(&srv, &allow_once(permission_id));
        assert!(
            answer_rx.is_empty(),
            "the late permission answer must be dropped"
        );
        turns.assert_cancelled(&first).await;

        let stale_answer = answers.register(agent);
        event_tx
            .send_async(Envelope {
                event: AgentEvent::PermissionRequest {
                    call: "tool-stale".into(),
                    ask: stale_answer.key(),
                    tool: makima_config::ToolKey::Native(Arc::from("bash")),
                    scopes: vec!["echo stale".to_string()],
                    called: "tool".into(),
                    input: Default::default(),
                },
                subagent: None,
                identity: None,
            })
            .await
            .unwrap();
        assert_eq!(
            stale_answer.recv().await.unwrap(),
            PermissionAnswer::Deny.encode()
        );
        assert!(
            out_rx.is_empty(),
            "cancelled turn permission must be suppressed"
        );

        let second = prompt_request(&session_id, "second", false);
        let error = handle_prompt(&mut srv, &second, &RequestId::Number(42))
            .await
            .unwrap_err();
        assert_eq!(
            error.code,
            AcpError::new(CANCELLATION_IN_PROGRESS_CODE, "").code
        );
        assert_eq!(error.message, CANCELLATION_IN_PROGRESS_MESSAGE);
        assert_eq!(error.data, Some(serde_json::json!({ "retryable": true })));
        assert_eq!(
            turns.latest().turn_id(),
            first.turn_id(),
            "successor must not enter the active turn"
        );

        let pending = &srv.session.as_ref().unwrap().pending;
        event_tx
            .send_async(primary_envelope(
                pending,
                AgentEvent::ControlComplete {
                    usage: TokenUsage::default(),
                },
            ))
            .await
            .unwrap();
        let cancelled = out_rx.recv_async().await.unwrap();
        assert_eq!(cancelled["id"], 41);
        assert_eq!(cancelled["result"]["stopReason"], "end_turn");
        handle_prompt(&mut srv, &second, &RequestId::Number(43))
            .await
            .unwrap();
        assert_eq!(turns.next_text().await, "second");
    });
}

#[test]
fn new_session_response_precedes_available_commands() {
    let (srv, _, out_rx, _) = server_awaiting_answer();
    let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
    let response = methods::new_session_response(
        &session_id,
        makima_agent::ModeId::Build.key(),
        &srv.lua_event_handle.mode_registry(),
    );

    respond_request(
        &srv,
        "session/new",
        RequestId::Number(43),
        Ok(AgentResponse::NewSessionResponse(response)),
        &[],
    );

    let response = out_rx.recv().unwrap();
    assert_eq!(response["id"], 43);
    let update = out_rx.recv().unwrap();
    assert_eq!(
        update["params"]["update"]["sessionUpdate"],
        "available_commands_update"
    );
    assert!(
        update["params"]["update"]["availableCommands"]
            .as_array()
            .unwrap()
            .iter()
            .any(|command| command["name"] == "compact")
    );
}

/// A prompt the actor refuses for its size is an error with the actor's
/// reason; the session lives on, so it is not reported as ended.
#[test]
fn refused_prompt_is_an_error_not_the_end() {
    smol::block_on(async {
        let (mut srv, _, _, _) = server_awaiting_answer();
        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        let text = "a".repeat(makima_agent::actor::MAX_PENDING_INSTRUCTION_BYTES + 1);
        let error = handle_prompt(
            &mut srv,
            &prompt_request(&session_id, &text, false),
            &RequestId::Number(41),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.message,
            makima_agent::ActorError::InstructionOverflow.to_string()
        );
    });
}

#[test]
fn cancelled_prompt_rejects_follow_up_and_processes_new_session() {
    smol::block_on(async {
        let (mut srv, _, out_rx, turns) = server_awaiting_answer();
        let old_session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        let params = test_params(
            spec_providers().model(&model_id(OFFLINE_SPEC)).unwrap(),
            PathBuf::from("/project"),
        );
        handle_prompt(
            &mut srv,
            &prompt_request(&old_session_id, "first", false),
            &RequestId::Number(41),
        )
        .await
        .unwrap();
        turns.next().await;
        let first = turns.latest();

        handle_line(
            &mut srv,
            &serde_json::json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": { "sessionId": old_session_id }
            })
            .to_string(),
            &params,
        )
        .await;
        handle_line(
            &mut srv,
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 42,
                "method": "session/prompt",
                "params": {
                    "sessionId": old_session_id,
                    "prompt": [{ "type": "text", "text": "second" }]
                }
            })
            .to_string(),
            &params,
        )
        .await;
        let rejected = out_rx.recv_async().await.unwrap();
        assert_eq!(rejected["id"], 42);
        assert_eq!(rejected["error"]["code"], CANCELLATION_IN_PROGRESS_CODE);
        assert_eq!(
            rejected["error"]["message"],
            CANCELLATION_IN_PROGRESS_MESSAGE
        );
        assert_eq!(rejected["error"]["data"]["retryable"], true);
        turns.assert_cancelled(&first).await;

        let cwd = TempDir::new().unwrap();
        let mut params = test_params(
            spec_providers().model(&model_id(OFFLINE_SPEC)).unwrap(),
            cwd.path().to_owned(),
        );
        params.providers = spec_providers();
        handle_line(
            &mut srv,
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 43,
                "method": "session/new",
                "params": { "cwd": cwd.path(), "mcpServers": [] }
            })
            .to_string(),
            &params,
        )
        .await;

        let mut new_session_response = None;
        while let Ok(message) = out_rx.try_recv() {
            if message["id"] == 43 {
                new_session_response = Some(message);
                break;
            }
        }
        let response = new_session_response.expect("new session must receive a response");
        assert_eq!(response["id"], 43);
        let session = srv.session.as_ref().unwrap();
        let session_id = session.handle.session_id.to_string();
        assert_eq!(response["result"]["sessionId"], session_id);
        assert_ne!(session_id, old_session_id);
        close_session(&mut srv).await;
    });
}

#[test]
fn child_authentication_failure_does_not_fail_parent_prompt() {
    use makima_lua::ui_sink::{HeadlessUi, HostUi};
    use makima_providers::{ModelSettings, ProviderEvent, StopReason, StreamResponse};

    const CHILD_PROMPT: &str = "Check child authentication";
    const SPAWN_ID: &str = "spawn-auth-child";
    const WAIT_ID: &str = "wait-auth-child";
    const PROMPT_ID: i64 = 41;
    const FAILED: &str = "failed";

    struct ChildAuthProvider;

    impl Provider for ChildAuthProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            messages: &'a [Message],
            _: &'a str,
            _: &'a Value,
            _: &'a Sender<ProviderEvent>,
            _: ModelSettings,
            _: Option<&'a SessionRef>,
            _: &'a Invocation,
            _: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async move {
                if messages
                    .iter()
                    .any(|message| message.role == Role::User && text_of(message) == CHILD_PROMPT)
                {
                    return Err(AgentError::api(TEST_AUTH_STATUS, TEST_AUTH_ERROR));
                }

                let result = messages
                    .iter()
                    .rev()
                    .flat_map(|message| &message.content)
                    .find_map(|block| match block {
                        MsgBlock::ToolResult {
                            tool_use_id,
                            content,
                            is_error,
                        } if tool_use_id == SPAWN_ID || tool_use_id == WAIT_ID => {
                            assert!(!is_error, "{tool_use_id}: {content}");
                            let result = serde_json::from_str::<Value>(content).unwrap();
                            Some((tool_use_id.as_str(), result))
                        }
                        _ => None,
                    });
                let block = match result {
                    None => MsgBlock::tool_use(
                        SPAWN_ID,
                        "task_spawn",
                        serde_json::json!({
                            "description": CHILD_PROMPT,
                            "prompt": CHILD_PROMPT,
                            "subagent_type": "general",
                        }),
                    ),
                    Some((SPAWN_ID, spawned)) => MsgBlock::tool_use(
                        WAIT_ID,
                        "task_wait",
                        serde_json::json!({
                            "task_id": spawned["task_id"].as_str().unwrap(),
                            "turn_id": spawned["turn_id"].as_str().unwrap(),
                        }),
                    ),
                    Some((_, waited)) => {
                        assert_eq!(waited["result"]["status"], FAILED, "{waited}");
                        assert!(
                            waited["error"].as_str().unwrap().contains(TEST_AUTH_ERROR),
                            "{waited}"
                        );
                        MsgBlock::Text {
                            text: "Parent continued".into(),
                        }
                    }
                };
                let stop_reason = if matches!(block, MsgBlock::ToolUse { .. }) {
                    StopReason::ToolUse
                } else {
                    StopReason::EndTurn
                };
                Ok(StreamResponse {
                    message: Message {
                        role: Role::Assistant,
                        content: vec![block],
                        ..Default::default()
                    },
                    usage: TokenUsage::default(),
                    stop_reason: Some(stop_reason),
                })
            })
        }
    }

    let _plugins = MANAGED_PLUGIN_TEST.lock().unwrap();
    configure_test_paths();
    smol::block_on(async {
        let cwd = TempDir::new().unwrap();
        let host = PluginHost::with_jit(
            BUNDLE,
            Arc::clone(ToolRegistry::global()),
            true,
            HostUi::Sink(Box::new(HeadlessUi)),
        )
        .unwrap();
        host.load_source(
            "acp_bundled_task",
            include_str!("../../../plugins/task/init.lua"),
        )
        .unwrap();
        host.load_source("prompts", BUNDLE.file("prompts", "init.lua").unwrap())
            .unwrap();
        let providers = spawn_test_providers(Arc::new(ChildAuthProvider));
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            cwd.path().into(),
        );
        params.providers = providers;
        params.prompt_slots = host.event_handle().prompt_slot_source();
        params.lua_event_handle = host.event_handle();
        params.command_registry = host.command_registry();
        let (out_tx, out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: host.event_handle(),
            dispatch: None,
        };
        new_session(
            &mut srv,
            &serde_json::json!({ "params": { "cwd": cwd.path(), "mcpServers": [] } }),
            &params,
        )
        .await
        .unwrap();
        within(
            dispatch_prompt(
                &mut srv,
                "Run the child",
                false,
                &RequestId::Number(PROMPT_ID),
            ),
            "ACP did not admit the parent prompt",
        )
        .await
        .unwrap();
        let response = prompt_terminal(&out_rx, PROMPT_ID).await;
        assert_eq!(response["result"]["stopReason"], END_TURN, "{response}");

        let manager = srv.session.as_ref().unwrap().manager();
        let children = manager
            .list()
            .into_iter()
            .filter(|agent| agent.snapshot().unwrap().depth == 1)
            .collect::<Vec<_>>();
        let [child] = children.as_slice() else {
            panic!("expected one spawned child, got {children:?}");
        };
        let ticket = manager.latest_retained_turn_ticket(child).unwrap().unwrap();
        assert_auth_failure(&ticket).await;
        close_session(&mut srv).await;
    });
}

#[test]
fn primary_completion_with_reusable_subagent_activity_survives_cancellation_stress() {
    smol::block_on(async {
        for iteration in 0..LIFECYCLE_STRESS_ITERATIONS {
            let (mut srv, _, out_rx, turns) = server_awaiting_answer();
            let (event_tx, event_rx) = flume::unbounded::<Envelope>();
            let session = srv.session.as_ref().unwrap();
            session.pending.lock().unwrap().permissions.clear();
            start_event_pump(
                &test_event_source(event_rx),
                session.handle.session_id.clone(),
                srv.out_tx.clone(),
                Arc::clone(&session.pending),
                false,
                session.answers().clone(),
                session.coordinator().read(),
                CallUpdates::new(makima_storage::paths::home()),
                PUMP_TRUSTED,
                None,
            )
            .detach();
            let session_id = session.handle.session_id.to_string();
            let request_id = RequestId::Number(iteration as i64 + 1);

            handle_prompt(
                &mut srv,
                &prompt_request(&session_id, "primary", false),
                &request_id,
            )
            .await
            .unwrap();
            turns.next().await;
            for _ in 0..2 {
                event_tx
                    .send_async(subagent_activity(AgentEvent::ControlComplete {
                        usage: TokenUsage::default(),
                    }))
                    .await
                    .unwrap();
            }
            smol::future::yield_now().await;
            assert!(
                out_rx.is_empty(),
                "subagent completion terminated primary; iteration={iteration}; {}",
                lifecycle_state(&srv)
            );

            if iteration % 2 == 0 {
                handle_notification(
                    &srv,
                    "session/cancel",
                    &serde_json::json!({ "params": { "sessionId": session_id } }),
                );
            }
            let event = if iteration % 2 == 0 {
                AgentEvent::TurnOutcome(makima_agent::TurnOutcome::cancelled(
                    makima_agent::AgentId::generate(),
                    TurnId::generate(),
                    TokenUsage::default(),
                    1,
                    makima_agent::TurnCancellationReason::User,
                ))
            } else {
                AgentEvent::ControlComplete {
                    usage: TokenUsage::default(),
                }
            };
            let pending = &srv.session.as_ref().unwrap().pending;
            event_tx
                .send_async(primary_envelope(pending, event))
                .await
                .unwrap();
            let terminal = out_rx.recv_async().await.unwrap();
            let expected = if iteration % 2 == 0 {
                "cancelled"
            } else {
                "end_turn"
            };
            assert_eq!(
                terminal["result"]["stopReason"],
                expected,
                "iteration={iteration}; {}",
                lifecycle_state(&srv)
            );
            handle_notification(
                &srv,
                "session/cancel",
                &serde_json::json!({ "params": { "sessionId": session_id } }),
            );
            assert!(
                srv.session
                    .as_ref()
                    .unwrap()
                    .pending
                    .lock()
                    .unwrap()
                    .operation
                    .is_none(),
                "completed operation remained pending; iteration={iteration}; {}",
                lifecycle_state(&srv)
            );
            assert!(
                out_rx.is_empty(),
                "completion or late cancellation responded twice; iteration={iteration}; {}",
                lifecycle_state(&srv)
            );
            close_session(&mut srv).await;
        }
    });
}

#[test]
fn cancel_during_completed_turn_checkpoint_does_not_cancel_next_prompt() {
    smol::block_on(async {
        let (checkpoint_started_tx, checkpoint_started_rx) = flume::bounded(1);
        let (checkpoint_release_tx, checkpoint_release_rx) = flume::bounded(1);
        // Holds the test's own checkpoint; the cancelled turn's passes.
        let gated = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let checkpoint: Arc<
            dyn makima_storage::checkpoint::CheckpointWriter<
                    makima_agent::session::coordinator::SessionCheckpoint,
                >,
        > = Arc::new(
            move |request: makima_storage::checkpoint::CheckpointRequest<_>| {
                let checkpoint_started_tx = checkpoint_started_tx.clone();
                let checkpoint_release_rx = checkpoint_release_rx.clone();
                let gate = gated.swap(false, Ordering::Relaxed);
                Box::pin(async move {
                    if gate {
                        checkpoint_started_tx.send_async(()).await.unwrap();
                        checkpoint_release_rx.recv_async().await.unwrap();
                    }
                    Ok(makima_storage::checkpoint::CheckpointAck::for_request(
                        &request,
                    ))
                }) as makima_storage::checkpoint::CheckpointFuture
            },
        );
        let (mut srv, _, out_rx, turns) = server_awaiting_answer_with_checkpoint(checkpoint);
        let session = srv.session.as_ref().unwrap();
        let pending = Arc::clone(&session.pending);
        let session_id = session.handle.session_id.to_string();
        let (event_tx, event_rx) = flume::unbounded();
        start_event_pump(
            &test_event_source(event_rx),
            session.handle.session_id.clone(),
            srv.out_tx.clone(),
            Arc::clone(&pending),
            false,
            session.answers().clone(),
            session.coordinator().read(),
            CallUpdates::default(),
            PUMP_TRUSTED,
            None,
        )
        .detach();

        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "first", false),
            &RequestId::Number(41),
        )
        .await
        .unwrap();
        turns.next().await;
        let first = turns.latest();
        let coordinator = srv.session.as_ref().unwrap().coordinator().clone();
        // The pump treats a closed stream as session end and settles
        // whatever operation is active, so the sender stays alive for
        // the whole test like the session stream does in production.
        let checkpoint_events = event_tx.clone();
        let checkpoint_complete = primary_envelope(
            &pending,
            AgentEvent::ControlComplete {
                usage: TokenUsage::default(),
            },
        );
        let checkpoint_task = smol::spawn(async move {
            coordinator
                .persist_history(makima_agent::agent::HistorySnapshot::new(vec![
                    Message::user("first".into()),
                ]))
                .await
                .unwrap();
            checkpoint_events
                .send_async(checkpoint_complete)
                .await
                .unwrap();
        });
        checkpoint_started_rx.recv_async().await.unwrap();

        handle_notification(
            &srv,
            "session/cancel",
            &serde_json::json!({ "params": { "sessionId": session_id } }),
        );
        checkpoint_release_tx.send_async(()).await.unwrap();
        checkpoint_task.await;
        let terminal = out_rx.recv_async().await.unwrap();
        assert_eq!(terminal["id"], 41);
        assert_eq!(terminal["result"]["stopReason"], "end_turn");
        turns.assert_cancelled(&first).await;

        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "second", false),
            &RequestId::Number(42),
        )
        .await
        .unwrap();
        assert_eq!(turns.next_text().await, "second");
        assert!(operation_state(&pending).is_some_and(|(cancelling, _)| !cancelling));
        take_active_operation(&pending, OperationKind::PrimaryTurn).unwrap();
        assert!(out_rx.is_empty());
        drop(event_tx);
    });
}

/// Whether the active operation is cancelling and still holds a cancel.
fn operation_state(pending: &PendingState) -> Option<(bool, bool)> {
    pending
        .lock()
        .unwrap()
        .operation
        .as_ref()
        .map(|operation| (operation.cancelling, operation.cancel.is_some()))
}

/// stdin closed: the prompt in flight still runs to its end, while the
/// ask nobody can answer any more is denied and new asks are refused.
#[test]
fn input_end_waits_for_the_prompt_in_flight() {
    smol::block_on(async {
        let (mut srv, answer_rx, _, turns) = server_awaiting_answer();
        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "first", false),
            &RequestId::Number(41),
        )
        .await
        .unwrap();
        turns.next().await;
        let session = srv.session.as_ref().unwrap();
        let mut finishing = Box::pin(finish_in_flight(session, None));
        assert!(smol::future::poll_once(&mut finishing).await.is_none());
        assert_eq!(
            answer_rx.try_recv().unwrap(),
            PermissionAnswer::Deny.encode()
        );
        assert!(session.pending.lock().unwrap().refuses_asks());
        take_active_operation(&session.pending, OperationKind::PrimaryTurn).unwrap();
        assert!(
            smol::future::poll_once(&mut finishing).await.is_none(),
            "input end must wait for the root turn to settle"
        );
        turns.release();
        finishing.await;
    });
}

#[test]
fn idle_and_duplicate_cancel_do_not_poison_the_next_prompt() {
    smol::block_on(async {
        let (mut srv, _, _, turns) = server_awaiting_answer();
        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        let cancel = serde_json::json!({ "params": { "sessionId": session_id } });

        handle_notification(&srv, "session/cancel", &cancel);
        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "first", false),
            &RequestId::Number(41),
        )
        .await
        .unwrap();
        assert_eq!(turns.next_text().await, "first");
        let first = turns.latest();

        handle_notification(&srv, "session/cancel", &cancel);
        handle_notification(&srv, "session/cancel", &cancel);
        let pending = &srv.session.as_ref().unwrap().pending;
        assert_eq!(
            operation_state(pending),
            Some((true, false)),
            "active operation must be cancelled, and its cancel fired once"
        );
        turns.assert_cancelled(&first).await;
        take_active_operation(pending, OperationKind::PrimaryTurn).unwrap();

        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "second", false),
            &RequestId::Number(42),
        )
        .await
        .unwrap();
        assert_eq!(turns.next_text().await, "second");
        assert!(
            operation_state(&srv.session.as_ref().unwrap().pending)
                .is_some_and(|(cancelling, _)| !cancelling),
            "next prompt must not inherit cancellation"
        );
    });
}

/// Closing a session forwards what it already emitted: a background
/// child's last update is still in the channel when the session closes.
#[test]
fn finished_pump_forwards_queued_events() {
    const QUEUED_TEXT: &str = "late background update";
    let (event_tx, event_rx) = flume::unbounded::<Envelope>();
    let (out_tx, out_rx) = flume::unbounded::<Value>();
    let session_id = SessionRef::from(MakimaId::generate());
    let coordinator = test_coordinator(session_id.id(), OFFLINE_SPEC);
    let pump = start_event_pump(
        &test_event_source(event_rx),
        session_id,
        out_tx,
        Arc::default(),
        true,
        AnswerRouter::default(),
        coordinator.read(),
        CallUpdates::new(makima_storage::paths::home()),
        PUMP_TRUSTED,
        None,
    );
    event_tx
        .send(Envelope {
            event: AgentEvent::TextDelta {
                text: QUEUED_TEXT.into(),
            },
            subagent: None,
            identity: None,
        })
        .unwrap();
    smol::block_on(pump.finish());
    let forwarded = out_rx
        .drain()
        .map(|message| message.to_string())
        .collect::<Vec<_>>();
    assert!(
        forwarded
            .iter()
            .any(|message| message.contains(QUEUED_TEXT)),
        "{forwarded:?}"
    );
    drop(event_tx);
}

fn question_identity(agent_id: AgentId, turn_id: TurnId) -> ActorWorkIdentity {
    const QUESTION_RUN: u64 = 1;
    ActorWorkIdentity::new(
        agent_id,
        ActorWorkKind::Turn {
            operation_id: QUESTION_RUN,
            turn_id,
        },
        QUESTION_RUN,
    )
}

fn test_question(turn_id: TurnId, ask: AnswerKey) -> Envelope {
    const QUESTION_ID: &str = "question-tool";
    const QUESTION_TEXT: &str = "Continue?";
    let identity = question_identity(ask.agent_id(), turn_id);
    Envelope {
        event: AgentEvent::Question {
            call: QUESTION_ID.into(),
            ask,
            questions: serde_json::json!([{ "question": QUESTION_TEXT }]),
        },
        subagent: None,
        identity: Some(identity),
    }
}

async fn next_elicitation(out: &Receiver<Value>) -> i64 {
    within(
        async {
            loop {
                let message = out.recv_async().await.unwrap();
                if message["method"] == ELICITATION_METHOD {
                    return message["id"].as_i64().unwrap();
                }
            }
        },
        "ACP did not send an elicitation",
    )
    .await
}

async fn assert_no_ask_before_barrier(events: &EventSender, out: &Receiver<Value>) {
    events
        .send(AgentEvent::TextDelta {
            text: QUESTION_BARRIER.into(),
        })
        .unwrap();
    within(
        async {
            loop {
                let frame = out.recv_async().await.unwrap();
                assert!(
                    frame["method"] != ELICITATION_METHOD && frame["method"] != PERMISSION_METHOD,
                    "unexpected ask: {frame}"
                );
                if frame["params"]["update"]["content"]["text"] == QUESTION_BARRIER {
                    break;
                }
            }
        },
        "ACP did not drain the queued ask",
    )
    .await;
}

async fn server_with_parked_elicitation_turn() -> (Server, Receiver<Value>, RootTurns) {
    let (mut srv, _, out, turns) = server_awaiting_answer();
    attach_parked_event_pump(&mut srv);
    park_elicitation_turn(&mut srv, &turns, ELICITATION_PROMPT_ID).await;
    (srv, out, turns)
}

fn attach_parked_event_pump(srv: &mut Server) {
    let session = srv.session.as_mut().unwrap();
    session.pending.lock().unwrap().permissions.clear();
    session.event_pump = start_event_pump(
        &session.handle.events,
        session.handle.session_id.clone(),
        srv.out_tx.clone(),
        Arc::clone(&session.pending),
        true,
        session.answers().clone(),
        session.coordinator().read(),
        CallUpdates::default(),
        PUMP_TRUSTED,
        None,
    );
}

async fn park_elicitation_turn(srv: &mut Server, turns: &RootTurns, id: i64) {
    let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
    handle_prompt(
        srv,
        &prompt_request(&session_id, ELICITATION_PROMPT, false),
        &RequestId::Number(id),
    )
    .await
    .unwrap();
    turns.next().await;
}

fn parked_turn_identity(session: &SessionState, turns: &RootTurns) -> ActorWorkIdentity {
    let mut identity =
        question_identity(session.command_root.target.id(), turns.latest().turn_id());
    identity.presentation_id = session
        .pending
        .lock()
        .unwrap()
        .operation
        .as_ref()
        .unwrap()
        .run_id
        .unwrap();
    identity
}

fn parked_question(session: &SessionState, turns: &RootTurns) -> (Envelope, PendingAnswer) {
    let identity = parked_turn_identity(session, turns);
    let answer = session.answers().register(identity.agent_id);
    let mut question = test_question(turns.latest().turn_id(), answer.key());
    question.identity = Some(identity);
    (question, answer)
}

async fn request_elicitation(
    srv: &Server,
    out: &Receiver<Value>,
    turns: &RootTurns,
) -> (i64, PendingAnswer) {
    let session = srv.session.as_ref().unwrap();
    let (question, answer) = parked_question(session, turns);
    session
        .command_root
        .template
        .event_tx
        .send_envelope(question)
        .unwrap();
    (next_elicitation(out).await, answer)
}

fn cancel_elicitation_turn(srv: &Server) {
    let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
    handle_notification(
        srv,
        SESSION_CANCEL_METHOD,
        &serde_json::json!({"params": {"sessionId": session_id}}),
    );
}

fn session_elicitations_contain(srv: &Server, id: i64) -> bool {
    srv.session
        .as_ref()
        .unwrap()
        .pending
        .lock()
        .unwrap()
        .elicitations
        .contains_key(&id)
}

#[test]
fn close_dismisses_outstanding_elicitation() {
    smol::block_on(async {
        let (mut srv, out, turns) = server_with_parked_elicitation_turn().await;
        let (_, answer) = request_elicitation(&srv, &out, &turns).await;
        let session = srv.session.as_ref().unwrap();

        within(
            smol::future::zip(finish_in_flight(session, None), async {
                assert_eq!(answer.recv().await.unwrap(), elicitation::DISMISSED);
                turns.release();
            }),
            "client close did not unblock the turn",
        )
        .await;

        assert!(session.pending.lock().unwrap().elicitations.is_empty());
        assert_eq!(
            prompt_terminal(&out, ELICITATION_PROMPT_ID).await["result"]["stopReason"],
            END_TURN
        );
        close_session(&mut srv).await;
    });
}

#[test]
fn cancel_dismisses_pending_elicitation_and_rejects_late_answer() {
    smol::block_on(async {
        let (mut srv, out, turns) = server_with_parked_elicitation_turn().await;
        let (id, answer) = request_elicitation(&srv, &out, &turns).await;
        let session = srv.session.as_ref().unwrap();

        cancel_elicitation_turn(&srv);
        assert!(session.pending.lock().unwrap().elicitations.is_empty());
        assert_eq!(
            prompt_terminal(&out, ELICITATION_PROMPT_ID).await["result"]["stopReason"],
            CANCELLED
        );

        park_elicitation_turn(&mut srv, &turns, NEXT_ELICITATION_PROMPT_ID).await;
        let (next_id, next_answer) = request_elicitation(&srv, &out, &turns).await;
        handle_incoming_response(
            &srv,
            &serde_json::json!({"id": id, "result": {"action": "accept", "content": {"q1": "late answer"}}}),
        );
        assert!(
            answer.is_empty() && next_answer.is_empty(),
            "cancellation and the late reply must not enqueue an answer"
        );
        assert!(session_elicitations_contain(&srv, next_id));
        close_session(&mut srv).await;
    });
}

#[test_case(false; "question")]
#[test_case(true; "root_permission")]
fn cancelled_operation_drops_queued_ask(permission: bool) {
    smol::block_on(async {
        let (mut srv, out, turns) = server_with_parked_elicitation_turn().await;
        let session = srv.session.as_ref().unwrap();
        let (mut ask, answer) = parked_question(session, &turns);
        if permission {
            ask.event = AgentEvent::PermissionRequest {
                call: QUESTION_TOOL.into(),
                ask: answer.key(),
                tool: ToolKey::native(QUESTION_TOOL),
                scopes: Vec::new(),
                called: "tool".into(),
                input: Default::default(),
            };
        }
        let events = session.command_root.template.event_tx.clone();

        cancel_elicitation_turn(&srv);
        assert_eq!(
            prompt_terminal(&out, ELICITATION_PROMPT_ID).await["result"]["stopReason"],
            CANCELLED
        );
        park_elicitation_turn(&mut srv, &turns, NEXT_ELICITATION_PROMPT_ID).await;
        events.send_envelope(ask).unwrap();
        assert_no_ask_before_barrier(&events, &out).await;

        let pending = &srv.session.as_ref().unwrap().pending;
        {
            let pending = pending.lock().unwrap();
            assert!(pending.elicitations.is_empty());
            assert!(pending.permissions.is_empty());
        }
        assert!(answer.is_empty(), "a stale ask must not be answered");
        close_session(&mut srv).await;
    });
}

#[test]
fn expired_waiter_cannot_answer_the_next_ask_in_the_same_turn() {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(BUNDLE, Arc::clone(&registry)).unwrap();
        host.load_source(
            QUESTION_TOOL,
            &format!(
                r#"
            makima.api.register_tool({{
                name = "{QUESTION_TOOL}", description = "Ask for input",
                schema = {{ type = "object", properties = {{}} }}, audiences = {{ "main" }},
                handler = function(_, ctx)
                    local reply = assert(ctx:ask({{{{ question = "Continue?" }}}}))
                    return reply.answers[1][1]
                end,
            }})
        "#
            ),
        )
        .unwrap();
        let tool = registry.get(QUESTION_TOOL).unwrap().tool;
        let input = serde_json::json!({});
        let (mut srv, out, turns) = server_with_parked_elicitation_turn().await;
        let session = srv.session.as_ref().unwrap();
        let mut context = session.command_root.template.clone();
        context.event_tx = context
            .event_tx
            .with_identity_of(Some(parked_turn_identity(session, &turns)));
        context.call = Some(makima_agent::tools::test_support::stub_call(
            QUESTION_TOOL,
            &context.event_tx,
        ));
        context.question_mode = QuestionMode::Elicitation;

        let respond = |id, answer| {
            handle_incoming_response(
                &srv,
                &serde_json::json!({
                    "id": id, "result": { "action": "accept", "content": { "q1": answer } }
                }),
            );
        };
        let (expire, cancel) = context.cancel.child();
        let mut first_context = context.clone();
        first_context.cancel = cancel;
        let first = tool.parse(&input).unwrap();
        let (first_result, first_id) = within(
            smol::future::zip(first.execute(&first_context), async {
                let id = next_elicitation(&out).await;
                expire.cancel();
                id
            }),
            "first ask did not cancel",
        )
        .await;
        assert!(first_result.output.is_err());
        respond(first_id, LATE_ANSWER);
        assert!(!session_elicitations_contain(&srv, first_id));

        let second = tool.parse(&input).unwrap();
        let (second_result, ()) = within(
            smol::future::zip(second.execute(&context), async {
                respond(next_elicitation(&out).await, CURRENT_ANSWER);
            }),
            "second ask did not finish",
        )
        .await;
        assert_eq!(second_result.output.unwrap().as_text(), CURRENT_ANSWER);
        close_session(&mut srv).await;
    });
}

#[test_case(serde_json::json!({"action": "accept", "content": {"q1": "a", "q2": ["x", "y"]}}), r#"{"answers":[["a"],["x","y"]]}"#; "accepted")]
#[test_case(serde_json::json!({"action": "accept", "content": {"q1": "a", (elicitation::FEEDBACK_KEY): null}}), r#"{"answers":[["a"]]}"#; "null_feedback")]
#[test_case(serde_json::json!({"action": "accept", "content": {"q1": null, "q2": "b"}}), elicitation::DISMISSED; "null_answer_does_not_shift_the_next_one")]
#[test_case(serde_json::json!({"nonsense": true}), elicitation::DISMISSED; "malformed")]
fn elicitation_answer_is_routed_by_id_and_decoded(result: Value, expected: &str) {
    smol::block_on(async {
        let (mut srv, out, turns) = server_with_parked_elicitation_turn().await;
        let (id, answer) = request_elicitation(&srv, &out, &turns).await;
        let reply = |id| serde_json::json!({"id": id, "result": result});

        handle_incoming_response(&srv, &reply(id + 1));
        assert!(
            answer.is_empty(),
            "an unknown id must not answer the pending question"
        );
        let (overlapping_id, overlapping_answer) = request_elicitation(&srv, &out, &turns).await;
        handle_incoming_response(&srv, &reply(overlapping_id));
        assert_eq!(overlapping_answer.try_recv().unwrap(), expected);
        assert!(
            answer.is_empty(),
            "the overlapping reply must not answer the first ask"
        );
        handle_incoming_response(&srv, &reply(id));
        assert_eq!(answer.try_recv().unwrap(), expected);
        handle_incoming_response(&srv, &reply(id));
        assert!(answer.is_empty(), "a replayed answer must be ignored");
        close_session(&mut srv).await;
    });
}

#[test_case(false; "malformed_root_question")]
#[test_case(true; "child_question")]
fn suppressed_question_in_elicitation_mode_unblocks_the_tool(child: bool) {
    smol::block_on(async {
        let (mut srv, out, turns) = server_with_parked_elicitation_turn().await;
        let session = srv.session.as_ref().unwrap();
        let events = &session.command_root.template.event_tx;
        let (question, answer) = if child {
            let agent = AgentId::generate();
            let answer = session.answers().register(agent);
            let question = test_question(turns.latest().turn_id(), answer.key());
            let mut envelope = subagent_activity(question.event);
            envelope.subagent.as_mut().unwrap().agent_id = agent;
            envelope.identity = question.identity;
            (envelope, answer)
        } else {
            let (mut question, answer) = parked_question(session, &turns);
            if let AgentEvent::Question { questions, .. } = &mut question.event {
                *questions = Value::Null;
            }
            (question, answer)
        };
        events.send_envelope(question).unwrap();
        assert_no_ask_before_barrier(events, &out).await;
        assert_eq!(answer.try_recv().unwrap(), elicitation::DISMISSED);
        close_session(&mut srv).await;
    });
}

#[test]
fn late_checkpoint_error_cannot_terminate_next_prompt() {
    smol::block_on(async {
        const OLD_RUN_ID: u64 = 7;
        const NEXT_RUN_ID: u64 = 8;

        let (event_tx, event_rx) = flume::unbounded::<Envelope>();
        let (out_tx, out_rx) = flume::unbounded::<Value>();
        let pending = Arc::new(Mutex::new(Pending {
            operation: Some(PendingOperation {
                id: 1,
                request_id: RequestId::Number(41),
                kind: OperationKind::PrimaryTurn,
                run_id: Some(OLD_RUN_ID),
                cancelling: false,
                cancel: None,
                joined: Vec::new(),
            }),
            ..Default::default()
        }));
        let session_id = SessionRef::from(MakimaId::generate());
        let coordinator = test_coordinator(session_id.id(), OFFLINE_SPEC);
        start_event_pump(
            &test_event_source(event_rx),
            session_id,
            out_tx,
            Arc::clone(&pending),
            true,
            AnswerRouter::default(),
            coordinator.read(),
            CallUpdates::new(makima_storage::paths::home()),
            PUMP_TRUSTED,
            None,
        )
        .detach();

        let completed = |run_id| Envelope {
            event: AgentEvent::TurnOutcome(makima_agent::TurnOutcome::completed(
                makima_agent::AgentId::generate(),
                TurnId::generate(),
                TokenUsage::default(),
                1,
                makima_agent::DoneReason::EndTurn,
            )),
            subagent: None,
            identity: Some(makima_agent::ActorWorkIdentity::new(
                makima_agent::AgentId::generate(),
                makima_agent::ActorWorkKind::Control {
                    operation_id: run_id,
                },
                run_id,
            )),
        };
        event_tx.send_async(completed(OLD_RUN_ID)).await.unwrap();
        assert_eq!(out_rx.recv_async().await.unwrap()["id"], 41);

        pending.lock().unwrap().operation = Some(PendingOperation {
            id: 2,
            request_id: RequestId::Number(42),
            kind: OperationKind::PrimaryTurn,
            run_id: Some(NEXT_RUN_ID),
            cancelling: false,
            cancel: None,
            joined: Vec::new(),
        });
        event_tx
            .send_async(Envelope {
                event: AgentEvent::ControlError {
                    message: "failed to checkpoint completed turn".into(),
                },
                subagent: None,
                identity: Some(makima_agent::ActorWorkIdentity::new(
                    makima_agent::AgentId::generate(),
                    makima_agent::ActorWorkKind::Control {
                        operation_id: OLD_RUN_ID,
                    },
                    OLD_RUN_ID,
                )),
            })
            .await
            .unwrap();
        event_tx.send_async(completed(NEXT_RUN_ID)).await.unwrap();

        let second = out_rx.recv_async().await.unwrap();
        assert_eq!(second["id"], 42);
        assert_eq!(second["result"]["stopReason"], "end_turn");
        assert!(out_rx.is_empty());
        coordinator.close().await.unwrap();
    });
}

/// A standalone compaction settling ends the prompt waiting on its run
/// with its status; an in-turn compaction settling leaves the prompt to
/// its turn.
#[test_case(CompactionStatus::Completed, Some("end_turn"), None ; "completed")]
#[test_case(CompactionStatus::Cancelled, Some("cancelled"), None ; "cancelled")]
#[test_case(CompactionStatus::Failed, None, Some(STANDALONE_FAILURE) ; "failed")]
fn standalone_compaction_settlement_ends_waiting_prompt(
    status: CompactionStatus,
    stop_reason: Option<&str>,
    failure: Option<&str>,
) {
    const IN_TURN_FAILURE: &str = "in-turn compaction failed";
    const RUN_ID: u64 = 9;
    const REQUEST_ID: i64 = 43;
    smol::block_on(async {
        let (event_tx, event_rx) = flume::unbounded::<Envelope>();
        let (out_tx, out_rx) = flume::unbounded::<Value>();
        let pending = Arc::new(Mutex::new(Pending {
            operation: Some(PendingOperation {
                id: 1,
                request_id: RequestId::Number(REQUEST_ID),
                kind: OperationKind::PrimaryTurn,
                run_id: Some(RUN_ID),
                cancelling: false,
                cancel: None,
                joined: Vec::new(),
            }),
            ..Default::default()
        }));
        let session_id = SessionRef::from(MakimaId::generate());
        let coordinator = test_coordinator(session_id.id(), OFFLINE_SPEC);
        start_event_pump(
            &test_event_source(event_rx),
            session_id,
            out_tx,
            Arc::clone(&pending),
            true,
            AnswerRouter::default(),
            coordinator.read(),
            CallUpdates::new(makima_storage::paths::home()),
            PUMP_TRUSTED,
            None,
        )
        .detach();
        let settled = |kind, status, error: Option<&str>| Envelope {
            event: AgentEvent::CompactionDone {
                status,
                context_size: None,
                summary: None,
                error: error.map(str::to_owned),
                cost: None,
                reported: false,
            },
            subagent: None,
            identity: Some(makima_agent::ActorWorkIdentity::new(
                makima_agent::AgentId::generate(),
                kind,
                RUN_ID,
            )),
        };
        event_tx
            .send_async(settled(
                makima_agent::ActorWorkKind::Turn {
                    operation_id: RUN_ID,
                    turn_id: TurnId::generate(),
                },
                CompactionStatus::Failed,
                Some(IN_TURN_FAILURE),
            ))
            .await
            .unwrap();
        event_tx
            .send_async(settled(
                makima_agent::ActorWorkKind::Compact {
                    operation_id: RUN_ID,
                },
                status,
                failure,
            ))
            .await
            .unwrap();

        let response = out_rx.recv_async().await.unwrap();
        assert_eq!(response["id"], REQUEST_ID);
        assert_eq!(response["result"]["stopReason"].as_str(), stop_reason);
        assert_eq!(response["error"]["data"].as_str(), failure);
        assert!(pending.lock().unwrap().operation.is_none());
        assert!(out_rx.is_empty());
        coordinator.close().await.unwrap();
    });
}

/// A prompt still dispatching beside a running turn has no operation of
/// its own, yet a cancel or a closing session answers it cancelled, and
/// a cancelled one starts no turn once its dispatch ends.
#[test_case(false ; "cancelled")]
#[test_case(true ; "session_closed")]
fn prompt_dispatching_beside_a_turn_is_answered_cancelled(close: bool) {
    const FOLLOW_UP: &str = "follow-up";
    smol::block_on(async {
        let (mut srv, _, out_rx, turns) = server_awaiting_answer();
        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "first", false),
            &RequestId::Number(41),
        )
        .await
        .unwrap();
        assert_eq!(turns.next_text().await, "first");
        let first = turns.latest();
        start_prompt(
            &mut srv,
            &prompt_request(&session_id, FOLLOW_UP, false),
            &RequestId::Number(42),
        )
        .unwrap();
        if close {
            close_session(&mut srv).await;
        } else {
            handle_notification(
                &srv,
                "session/cancel",
                &serde_json::json!({ "params": { "sessionId": session_id } }),
            );
            let dispatched = (&mut srv.dispatch.as_mut().expect("prompt dispatch").future).await;
            finish_prompt(&mut srv, dispatched).await.unwrap();
            assert_eq!(turns.latest().turn_id(), first.turn_id());
        }
        let answered = out_rx
            .try_iter()
            .find(|message| message["id"] == 42)
            .expect("the dispatching prompt is answered");
        assert_eq!(answered["result"]["stopReason"], "cancelled", "{answered}");
    });
}

/// A prompt whose message could not join waits for the turn ahead, then
/// resolves with its own turn; a cancel reaches both.
#[test]
fn queued_prompt_takes_over_when_the_turn_ahead_ends() {
    const RUNNING: u64 = 7;
    const QUEUED: u64 = 8;
    smol::block_on(async {
        let (event_tx, event_rx) = flume::unbounded::<Envelope>();
        let (out_tx, out_rx) = flume::unbounded::<Value>();
        let primary = |request: i64, run_id: u64| PendingOperation {
            id: run_id,
            request_id: RequestId::Number(request),
            kind: OperationKind::PrimaryTurn,
            run_id: Some(run_id),
            cancelling: false,
            cancel: None,
            joined: Vec::new(),
        };
        let pending = Arc::new(Mutex::new(Pending {
            operation: Some(PendingOperation {
                joined: vec![RequestId::Number(43)],
                ..primary(41, RUNNING)
            }),
            queued: VecDeque::from([primary(42, QUEUED)]),
            ..Default::default()
        }));
        let session_id = SessionRef::from(MakimaId::generate());
        let coordinator = test_coordinator(session_id.id(), OFFLINE_SPEC);
        start_event_pump(
            &test_event_source(event_rx),
            session_id,
            out_tx,
            Arc::clone(&pending),
            false,
            AnswerRouter::default(),
            coordinator.read(),
            CallUpdates::default(),
            PUMP_TRUSTED,
            None,
        )
        .detach();
        let ended = |pending: &PendingState| {
            primary_envelope(
                pending,
                AgentEvent::TurnOutcome(makima_agent::TurnOutcome::cancelled(
                    makima_agent::AgentId::generate(),
                    TurnId::generate(),
                    TokenUsage::default(),
                    1,
                    makima_agent::TurnCancellationReason::User,
                )),
            )
        };
        {
            let mut pending = pending.lock().unwrap();
            let pending = &mut *pending;
            for operation in pending.operation.iter_mut().chain(&mut pending.queued) {
                operation.start_cancelling();
            }
        }
        event_tx.send_async(ended(&pending)).await.unwrap();
        for id in [41, 43] {
            assert_eq!(out_rx.recv_async().await.unwrap()["id"], id);
        }
        assert!(operation_state(&pending).is_some_and(|(cancelling, _)| cancelling));
        event_tx.send_async(ended(&pending)).await.unwrap();
        let queued = out_rx.recv_async().await.unwrap();
        assert_eq!(queued["id"], 42);
        assert_eq!(queued["result"]["stopReason"], "cancelled");
        assert!(pending.lock().unwrap().operation.is_none());
        coordinator.close().await.unwrap();
    });
}

#[test]
fn event_pump_projects_tool_permission_lifecycle_in_wire_order() {
    let (event_tx, event_rx) = flume::unbounded::<Envelope>();
    let (out_tx, out_rx) = flume::unbounded::<Value>();
    let answers = AnswerRouter::default();
    let answer = answers.register(AgentId::generate());
    let pending = Arc::new(Mutex::new(Pending::default()));
    let session_id = SessionRef::from(MakimaId::generate());
    let coordinator = test_coordinator(session_id.id(), OFFLINE_SPEC);
    let tool_id = "tool-1";

    start_event_pump(
        &test_event_source(event_rx),
        session_id,
        out_tx,
        pending,
        true,
        answers,
        coordinator.read(),
        CallUpdates::new(makima_storage::paths::home()),
        PUMP_TRUSTED,
        None,
    )
    .detach();

    for event in [
        AgentEvent::ToolPending {
            call: tool_id.into(),
            name: "bash".to_string(),
        },
        AgentEvent::ToolStart(Box::new(makima_agent::ToolStartEvent {
            call: tool_id.into(),
            tool: Arc::from("bash"),
            summary: "Run command".to_string(),
            render_header: None,
            annotation: None,
            input: None,
            raw_input: Some(serde_json::json!({ "command": "true" })),
            output: None,
            children: None,
        })),
        AgentEvent::PermissionRequest {
            call: tool_id.into(),
            ask: answer.key(),
            tool: makima_config::ToolKey::native("bash"),
            scopes: vec!["true".to_string()],
            called: "tool".into(),
            input: Default::default(),
        },
        AgentEvent::ToolExecutionStart {
            call: tool_id.into(),
        },
    ] {
        event_tx
            .send(Envelope {
                event,
                subagent: None,
                identity: None,
            })
            .unwrap();
    }

    smol::block_on(async {
        let pending = out_rx.recv_async().await.unwrap();
        let details = out_rx.recv_async().await.unwrap();
        let permission = out_rx.recv_async().await.unwrap();
        let executing = out_rx.recv_async().await.unwrap();

        assert_eq!(
            pending["params"]["update"]["status"], "pending",
            "{pending}"
        );
        assert_eq!(details["params"]["update"]["toolCallId"], tool_id);
        assert_eq!(details["params"]["update"]["title"], "Run command");
        assert_eq!(details["params"]["update"]["status"], "pending");
        assert_eq!(permission["method"], "session/request_permission");
        assert_eq!(permission["params"]["toolCall"]["toolCallId"], tool_id);
        assert_eq!(permission["params"]["toolCall"]["status"], "pending");
        assert_eq!(executing["params"]["update"]["toolCallId"], tool_id);
        assert_eq!(executing["params"]["update"]["status"], "in_progress");
        assert!(out_rx.is_empty());
    });
    smol::block_on(coordinator.close()).unwrap();
}

/// A standalone compaction reports its spend, which no `TurnComplete`
/// carries, at once: a completed one at the compacted size, a paid one
/// that failed at the size the last turn left.
#[test_case(CompactionStatus::Completed, Some(COMPACTED), COMPACTED ; "completed")]
#[test_case(CompactionStatus::Failed, None, LAST_USED ; "failed")]
fn event_pump_reports_standalone_compaction_usage(
    status: CompactionStatus,
    context_size: Option<u32>,
    used: u32,
) {
    const ROOT_COST: f64 = 1.0;
    const COMPACTION_COST: f64 = 0.5;
    const WINDOW: u32 = 1_000;

    let (event_tx, event_rx) = flume::unbounded::<Envelope>();
    let (out_tx, out_rx) = flume::unbounded::<Value>();
    let session_id = SessionRef::from(MakimaId::generate());
    let coordinator = test_coordinator(session_id.id(), OFFLINE_SPEC);
    start_event_pump(
        &test_event_source(event_rx),
        session_id,
        out_tx,
        PendingState::default(),
        false,
        AnswerRouter::default(),
        coordinator.read(),
        CallUpdates::default(),
        PUMP_TRUSTED,
        None,
    )
    .detach();
    event_tx
        .send(Envelope {
            event: AgentEvent::TurnComplete(Box::new(makima_agent::TurnCompleteEvent {
                message: Message::default(),
                usage: TokenUsage::default(),
                model: model_id(OFFLINE_SPEC),
                cost: Some(ROOT_COST),
                context_size: Some(LAST_USED),
                context_window: WINDOW,
            })),
            subagent: None,
            identity: None,
        })
        .unwrap();
    event_tx
        .send(Envelope {
            event: AgentEvent::CompactionDone {
                status,
                context_size,
                summary: None,
                error: None,
                cost: Some(COMPACTION_COST),
                reported: false,
            },
            subagent: None,
            identity: Some(makima_agent::ActorWorkIdentity::new(
                makima_agent::AgentId::generate(),
                makima_agent::ActorWorkKind::Compact { operation_id: 1 },
                1,
            )),
        })
        .unwrap();

    let _turn = out_rx.recv_timeout(HANG_GUARD).unwrap();
    let update = out_rx.recv_timeout(HANG_GUARD).unwrap();
    assert_eq!(update["params"]["update"]["sessionUpdate"], "usage_update");
    assert_eq!(update["params"]["update"]["used"], used);
    assert_eq!(update["params"]["update"]["size"], WINDOW);
    assert_eq!(
        update["params"]["update"]["cost"]["amount"],
        ROOT_COST + COMPACTION_COST
    );
    smol::block_on(coordinator.close()).unwrap();
}

/// The gauge after a standalone compaction uses the session's current
/// model window, not the one of the last turn, which may have used
/// another model.
#[test]
fn standalone_compaction_usage_uses_the_current_model_window() {
    let (srv, _, _, _turns) = server_awaiting_answer();
    let session = srv.session.as_ref().unwrap();
    let window = session.coordinator().read().context_window().unwrap();
    let (event_tx, event_rx) = flume::unbounded::<Envelope>();
    let (out_tx, out_rx) = flume::unbounded::<Value>();
    start_event_pump(
        &test_event_source(event_rx),
        session.handle.session_id.clone(),
        out_tx,
        PendingState::default(),
        false,
        AnswerRouter::default(),
        session.coordinator().read(),
        CallUpdates::default(),
        PUMP_TRUSTED,
        None,
    )
    .detach();
    event_tx
        .send(Envelope {
            event: AgentEvent::TurnComplete(Box::new(makima_agent::TurnCompleteEvent {
                message: Message::default(),
                usage: TokenUsage::default(),
                model: model_id(OFFLINE_SPEC),
                cost: None,
                context_size: Some(COMPACTED),
                context_window: window * 2,
            })),
            subagent: None,
            identity: None,
        })
        .unwrap();
    event_tx
        .send(Envelope {
            event: AgentEvent::CompactionDone {
                status: CompactionStatus::Completed,
                context_size: Some(COMPACTED),
                summary: None,
                error: None,
                cost: None,
                reported: false,
            },
            subagent: None,
            identity: Some(makima_agent::ActorWorkIdentity::new(
                makima_agent::AgentId::generate(),
                makima_agent::ActorWorkKind::Compact { operation_id: 1 },
                1,
            )),
        })
        .unwrap();
    let _turn = out_rx.recv_timeout(HANG_GUARD).unwrap();
    let update = out_rx.recv_timeout(HANG_GUARD).unwrap();
    assert_eq!(update["params"]["update"]["size"], window);
}

#[test]
fn event_pump_includes_subagent_cost_in_next_root_usage_update() {
    const INITIAL_COST: f64 = 0.25;
    const SUBAGENT_COST: f64 = 0.5;
    const ROOT_COST: f64 = 1.0;

    let (event_tx, event_rx) = flume::unbounded::<Envelope>();
    let (out_tx, out_rx) = flume::unbounded::<Value>();
    let session_id = SessionRef::from(MakimaId::generate());
    let coordinator = test_coordinator(session_id.id(), OFFLINE_SPEC);
    start_event_pump(
        &test_event_source(event_rx),
        session_id,
        out_tx,
        PendingState::default(),
        false,
        AnswerRouter::default(),
        coordinator.read(),
        CallUpdates::default(),
        PUMP_TRUSTED,
        Some(INITIAL_COST),
    )
    .detach();
    let turn_complete = |cost| {
        AgentEvent::TurnComplete(Box::new(makima_agent::TurnCompleteEvent {
            message: Message::default(),
            usage: TokenUsage::default(),
            model: model_id(OFFLINE_SPEC),
            cost: Some(cost),
            context_size: Some(0),
            context_window: 1,
        }))
    };

    event_tx
        .send(subagent_activity(turn_complete(SUBAGENT_COST)))
        .unwrap();
    event_tx
        .send(Envelope {
            event: turn_complete(ROOT_COST),
            subagent: None,
            identity: None,
        })
        .unwrap();

    let update = out_rx.recv_timeout(HANG_GUARD).unwrap();
    assert_eq!(update["params"]["update"]["sessionUpdate"], "usage_update");
    assert_eq!(
        update["params"]["update"]["cost"]["amount"],
        INITIAL_COST + SUBAGENT_COST + ROOT_COST
    );
    assert!(out_rx.is_empty(), "subagent completion must stay hidden");
    smol::block_on(coordinator.close()).unwrap();
}

#[test]
fn event_pump_routes_subagent_permission_answer_to_subagent() {
    let _plugins = MANAGED_PLUGIN_TEST.lock().unwrap();
    smol::block_on(async {
        let (mut srv, _, out_rx, _) = server_awaiting_answer();
        let (_host, received, _state, notices) =
            managed_test_session(&mut srv, true, true, None, None, successful_checkpoint()).await;
        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "permission root", false),
            &RequestId::Number(93),
        )
        .await
        .unwrap();
        let request = smol::future::or(
            async {
                loop {
                    let message = out_rx.recv_async().await.unwrap();
                    assert!(
                        message.get("result").is_none() && message.get("error").is_none(),
                        "early terminal: {message}"
                    );
                    if message["method"] == "session/request_permission" {
                        return message;
                    }
                }
            },
            async {
                smol::Timer::after(HANG_GUARD).await;
                panic!("managed child did not request permission");
            },
        )
        .await;
        assert_eq!(
            request["params"]["toolCall"]["toolCallId"],
            "acp_child_permission-1"
        );
        let request_id = request["id"].as_i64().unwrap();
        let session = srv.session.as_ref().unwrap();
        let agent = session.pending.lock().unwrap().permissions[&request_id].agent_id();
        assert_ne!(agent, session.command_root.target.id());
        handle_incoming_response(&srv, &allow_once(request_id));
        assert_eq!(
            prompt_terminal(&out_rx, 93).await["result"]["stopReason"],
            "end_turn"
        );
        assert_eq!(
            notices.recv_timeout(HANG_GUARD).unwrap(),
            format!("{ACP_TURN_END}{session_id}")
        );
        assert!(
            received.try_iter().count() >= 5,
            "child did not continue after the answer"
        );
        assert!(
            srv.session
                .as_ref()
                .unwrap()
                .pending
                .lock()
                .unwrap()
                .permissions
                .is_empty()
        );
        assert!(
            srv.session
                .as_ref()
                .unwrap()
                .pending
                .lock()
                .unwrap()
                .operation
                .is_none()
        );
        close_session(&mut srv).await;
    });
}

#[test]
fn event_pump_emits_thinking_separator() {
    let (event_tx, event_rx) = flume::unbounded::<Envelope>();
    let (out_tx, out_rx) = flume::unbounded::<Value>();
    let pending = Arc::new(Mutex::new(Pending::default()));
    let session_id = SessionRef::from(MakimaId::generate());
    let coordinator = test_coordinator(session_id.id(), OFFLINE_SPEC);

    let pump = start_event_pump(
        &test_event_source(event_rx),
        session_id,
        out_tx,
        Arc::clone(&pending),
        true,
        AnswerRouter::default(),
        coordinator.read(),
        CallUpdates::new(makima_storage::paths::home()),
        PUMP_TRUSTED,
        None,
    );

    event_tx
        .send(Envelope {
            event: AgentEvent::ThinkingDelta {
                text: "first".to_string(),
            },
            subagent: None,
            identity: None,
        })
        .unwrap();
    event_tx
        .send(Envelope {
            event: AgentEvent::ThinkingBlockEnd,
            subagent: None,
            identity: None,
        })
        .unwrap();

    smol::block_on(pump.finish());
    let seen: Vec<_> = out_rx.drain().collect();
    assert_eq!(seen.len(), 2);
    assert_eq!(
        seen[0]["params"]["update"]["sessionUpdate"],
        "agent_thought_chunk"
    );
    assert_eq!(seen[0]["params"]["update"]["content"]["text"], "first");
    assert_eq!(
        seen[1]["params"]["update"]["sessionUpdate"],
        "agent_thought_chunk"
    );
    assert_eq!(seen[1]["params"]["update"]["content"]["text"], "\n\n");
    smol::block_on(coordinator.close()).unwrap();
}

#[test]
fn available_command_projection_tracks_registry_generation() {
    let (srv, ..) = server_awaiting_answer();
    let session = srv.session.as_ref().unwrap();
    let coordinator = session.coordinator().clone();
    let registry = test_registry(&[]);
    let target = test_target(
        &registry,
        session.handle.control_tx.clone(),
        coordinator.clone(),
    );
    let initial = registry.snapshot_for(&target).unwrap();
    let commands = available_commands(&registry.presented_commands(&target).unwrap());
    assert_eq!(
        commands
            .iter()
            .map(|command| command.name.as_str())
            .collect::<Vec<_>>(),
        ["compact", "model", "cd", "yolo", "fast", "workflow"]
    );

    let producer = registry.create_producer(makima_commands::ProducerPrecedence::Plugin);
    producer
        .replace(vec![makima_commands::Registration {
            spec: makima_commands::CommandSpec {
                name: Arc::from("/review"),
                aliases: Arc::from([]),
                arguments: makima_commands::CommandArguments::raw(false),
                docs: makima_commands::CommandDocs {
                    summary: Arc::from("Review code"),
                    argument_hint: Some(Arc::from("<path>")),
                },
                required_capabilities: TargetCapabilities::default(),
            },
            behavior: Arc::new(CompletedCommand),
            argument_completions: Vec::new(),
        }])
        .unwrap();
    let updated = registry.snapshot_for(&target).unwrap();
    assert!(updated.generation() > initial.generation());
    let commands = available_commands(&registry.presented_commands(&target).unwrap());
    let review = commands
        .iter()
        .find(|command| command.name == "review")
        .unwrap();
    assert_eq!(review.description, "Review code");
    assert!(matches!(
        review.input,
        Some(AvailableCommandInput::Unstructured(ref input)) if input.hint == "<path>"
    ));
    smol::block_on(coordinator.close()).unwrap();
}

fn lifecycle_state(srv: &Server) -> String {
    let Some(session) = &srv.session else {
        return "session=none".to_owned();
    };
    let pending = session.pending.lock().unwrap();
    let operation = pending.operation.as_ref().map(|operation| {
        format!(
            "id={},request={:?},kind={:?},cancelling={}",
            operation.id, operation.request_id, operation.kind, operation.cancelling
        )
    });
    let permissions = pending.permissions.keys().copied().collect::<Vec<_>>();
    let elicitations = pending.elicitations.keys().copied().collect::<Vec<_>>();
    drop(pending);
    let coordinator = {
        let read = session.coordinator().read();
        let options = read.options();
        format!(
            "model={:?},cwd={:?},options_version={}",
            read.model(),
            read.cwd(),
            options.version
        )
    };
    format!(
        "session={},operation={operation:?},permissions={permissions:?},elicitations={elicitations:?},coordinator={coordinator:?}",
        session.handle.session_id
    )
}

/// {event} stamped with the running primary turn's presentation, the
/// way the actor stamps that turn's own events.
fn primary_envelope(pending: &PendingState, event: AgentEvent) -> Envelope {
    let run_id = pending
        .lock()
        .unwrap()
        .operation
        .as_ref()
        .and_then(|operation| operation.run_id)
        .unwrap();
    Envelope {
        event,
        subagent: None,
        identity: Some(makima_agent::ActorWorkIdentity::new(
            makima_agent::AgentId::generate(),
            makima_agent::ActorWorkKind::Control {
                operation_id: run_id,
            },
            run_id,
        )),
    }
}

fn subagent_activity(event: AgentEvent) -> Envelope {
    Envelope {
        event,
        subagent: Some(makima_agent::SubagentInfo {
            agent_id: makima_agent::AgentId::generate(),
            parent_agent_id: Some(makima_agent::AgentId::generate()),
            parent_tool_use_id: "task-reusable".to_owned(),
            name: "task".to_owned(),
            prompt: Some("reuse actor".to_owned()),
            model: Some(model_id(OFFLINE_SPEC)),
            opts: None,
        }),
        identity: None,
    }
}

fn prompt_request(session_id: &str, text: &str, image: bool) -> Value {
    let mut prompt = vec![serde_json::json!({ "type": "text", "text": text })];
    if image {
        prompt.push(serde_json::json!({
            "type": "image",
            "data": TINY_PNG,
            "mimeType": "image/png",
        }));
    }
    serde_json::json!({
        "params": {
            "sessionId": session_id,
            "prompt": prompt,
        }
    })
}

async fn dispatch_prompt(
    srv: &mut Server,
    text: &str,
    image: bool,
    id: &RequestId,
) -> Result<(), AcpError> {
    let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
    let raw = prompt_request(&session_id, text, image);
    handle_prompt(srv, &raw, id).await
}

fn install_registry(srv: &mut Server, registry: makima_commands::CommandRegistry) {
    let session = srv.session.as_mut().unwrap();
    session.command_target = test_target(
        &registry,
        session.handle.control_tx.clone(),
        session.coordinator().clone(),
    );
    session.command_registry = registry;
}

#[test]
fn compact_tool_progress_success_sequence() {
    smol::block_on(async {
        let (mut srv, _, out_rx, turns) = server_with_answered_history(successful_checkpoint());
        install_registry(&mut srv, test_registry(&[]));

        dispatch_prompt(&mut srv, "/compact", false, &RequestId::Number(30))
            .await
            .unwrap();
        let pending = out_rx.recv_async().await.unwrap();
        assert_eq!(pending["params"]["update"]["sessionUpdate"], "tool_call");
        assert_eq!(pending["params"]["update"]["title"], "Compact context");
        turns.compaction.as_ref().unwrap().entered().await;
        turns.compaction.as_ref().unwrap().release.send(()).unwrap();

        let started = out_rx.recv_async().await.unwrap();
        let completed = out_rx.recv_async().await.unwrap();
        let terminal = out_rx.recv_async().await.unwrap();
        assert_eq!(started["params"]["update"]["status"], "in_progress");
        assert_eq!(completed["params"]["update"]["status"], "completed");
        assert_eq!(terminal["id"], 30);
        assert_eq!(terminal["result"]["stopReason"], "end_turn");
        assert!(out_rx.is_empty(), "compaction prompt completes once");
        assert!(
            turns.actor.latest_ticket().is_none(),
            "compaction bypasses primary input"
        );
        assert!(turns.requests.is_empty(), "compaction runs the strategy");
    });
}

#[test]
fn compact_prompt_cancellation_completes_once() {
    smol::block_on(async {
        let (mut srv, _, out_rx, turns) = server_with_answered_history(successful_checkpoint());
        install_registry(&mut srv, test_registry(&[]));
        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();

        dispatch_prompt(&mut srv, "/compact", false, &RequestId::Number(33))
            .await
            .unwrap();
        let _pending = out_rx.recv_async().await.unwrap();
        let _started = out_rx.recv_async().await.unwrap();
        turns.compaction.as_ref().unwrap().entered().await;
        handle_notification(
            &srv,
            "session/cancel",
            &serde_json::json!({ "params": { "sessionId": session_id } }),
        );

        let failed = out_rx.recv_async().await.unwrap();
        let terminal = out_rx.recv_async().await.unwrap();
        assert_eq!(failed["params"]["update"]["status"], "failed");
        assert_eq!(terminal["id"], 33);
        assert_eq!(terminal["result"]["stopReason"], "cancelled");
        let _ = turns.compaction.as_ref().unwrap().release.send(());
        within(turns.actor.runtime_barrier(), "the actor never settled")
            .await
            .unwrap();
        assert!(turns.requests.is_empty(), "cancelled compaction retried");
        assert!(out_rx.is_empty(), "cancelled compaction terminated twice");
    });
}

/// What starts a turn that no prompt asked for.
#[derive(Clone, Copy, PartialEq)]
enum Unprompted {
    Report,
    /// A turn that a plugin starts after the latest one.
    FollowUp,
}

impl Unprompted {
    const TEXT: &str = "text of the turn that nobody asked for";

    fn start(self, turns: &RootTurns) {
        match self {
            Self::Report => turns.actor.receive_report(Self::TEXT).unwrap(),
            Self::FollowUp => drop(turns.actor.follow_up(Self::TEXT).unwrap()),
        }
    }
}

/// A server whose first prompt is answered, so that a follow-up can start.
async fn server_after_a_prompt() -> (Server, Receiver<Value>, RootTurns) {
    const FIRST: &str = "first prompt";
    const FIRST_ID: i64 = 50;
    const NO_ANSWER: &str = "the first prompt got no answer";
    let (mut srv, _, out, turns) = server_awaiting_answer();
    attach_parked_event_pump(&mut srv);
    dispatch_prompt(&mut srv, FIRST, false, &RequestId::Number(FIRST_ID))
        .await
        .unwrap();
    turns.next().await;
    turns.release();
    while within(out.recv_async(), NO_ANSWER).await.unwrap()["id"] != FIRST_ID {}
    within(turns.actor.runtime_barrier(), NO_ANSWER)
        .await
        .unwrap();
    (srv, out, turns)
}

/// A turn that no prompt asked for can still be joined by one. That prompt
/// gets one answer, after everything the turn says.
#[test_case(Unprompted::Report, false; "turn_of_a_report_completed")]
#[test_case(Unprompted::Report, true; "turn_of_a_report_cancelled")]
#[test_case(Unprompted::FollowUp, false; "follow_up_completed")]
#[test_case(Unprompted::FollowUp, true; "follow_up_cancelled")]
fn a_prompt_that_joins_an_unprompted_turn_is_answered_when_it_ends(
    unprompted: Unprompted,
    cancel: bool,
) {
    const PROMPT: &str = "typed while the turn works";
    const PROMPT_ID: i64 = 51;
    const NO_ANSWER: &str = "the joined prompt got no answer";
    smol::block_on(async {
        let (mut srv, out, turns) = server_after_a_prompt().await;
        unprompted.start(&turns);
        assert!(turns.next_text().await.contains(Unprompted::TEXT));
        let turn = turns.latest();

        dispatch_prompt(&mut srv, PROMPT, false, &RequestId::Number(PROMPT_ID))
            .await
            .unwrap();
        assert_eq!(turns.latest().turn_id(), turn.turn_id());
        if cancel {
            let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
            handle_notification(
                &srv,
                SESSION_CANCEL_METHOD,
                &serde_json::json!({ "params": { "sessionId": session_id } }),
            );
        } else {
            turns.release();
            assert!(turns.next_text().await.contains(PROMPT));
            turns.release();
        }

        let mut replies = 0;
        let answer = loop {
            let frame = within(out.recv_async(), NO_ANSWER).await.unwrap();
            if frame["id"] == PROMPT_ID {
                break frame;
            }
            replies += usize::from(frame["params"]["update"]["content"]["text"] == PARKED_REPLY);
        };
        let (reason, expected) = if cancel {
            ("cancelled", 0)
        } else {
            ("end_turn", 2)
        };
        assert_eq!(answer["result"]["stopReason"], reason);
        assert_eq!(replies, expected);
        let session = srv.session.as_ref().unwrap();
        assert!(session.pending.lock().unwrap().operation.is_none());
        assert!(turn.wait().await == turn.peek().unwrap());
        assert!(out.try_iter().all(|frame| frame["id"] != PROMPT_ID));
    });
}

/// The provider fails while a prompt waits for the next request of the turn.
/// The prompt gets that error as its one answer, and its text is saved, so
/// the next prompt sends it along.
#[test_case(Some(Unprompted::Report); "turn_of_a_report")]
#[test_case(Some(Unprompted::FollowUp); "follow_up")]
#[test_case(None; "turn_of_a_prompt")]
fn a_prompt_that_waits_when_the_provider_fails_is_answered_once_and_kept(
    unprompted: Option<Unprompted>,
) {
    const FIRST_ID: i64 = 60;
    const WAITING_ID: i64 = 61;
    const NEXT_ID: i64 = 62;
    const FIRST: &str = "prompt that starts a turn";
    const WAITING: &str = "prompt that waits for the next request";
    const NEXT: &str = "prompt after the failure";
    const NO_ANSWER: &str = "a prompt got no answer";
    smol::block_on(async {
        let (mut srv, out, turns) = server_after_a_prompt().await;
        let session = srv.session.as_ref().unwrap();
        let stored_id = session.handle.session_id.id();
        let journal = session.manager().journal();
        if let Some(unprompted) = unprompted {
            unprompted.start(&turns);
        } else {
            dispatch_prompt(&mut srv, FIRST, false, &RequestId::Number(FIRST_ID))
                .await
                .unwrap();
        }
        turns.next().await;
        let turn = turns.latest();
        dispatch_prompt(&mut srv, WAITING, false, &RequestId::Number(WAITING_ID))
            .await
            .unwrap();
        assert_eq!(turns.latest().turn_id(), turn.turn_id());
        turns.reject_auth();
        assert_auth_failure(&turn).await;

        dispatch_prompt(&mut srv, NEXT, false, &RequestId::Number(NEXT_ID))
            .await
            .unwrap();
        assert!(turns.next_text().await.contains(NEXT));
        turns.release();
        let mut answers = Vec::new();
        while answers.last().is_none_or(|(id, _)| *id != NEXT_ID) {
            let frame = within(out.recv_async(), NO_ANSWER).await.unwrap();
            if let Some(id) = frame["id"].as_i64() {
                answers.push((id, frame["error"].is_null()));
            }
        }
        let mut expected = vec![(WAITING_ID, false), (NEXT_ID, true)];
        if unprompted.is_none() {
            expected.insert(0, (FIRST_ID, false));
        }
        assert_eq!(answers, expected);

        within(journal.flush(), NO_ANSWER).await.unwrap();
        close_session(&mut srv).await;
        let directory = turns.storage.as_ref().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let saved = open_stored_session_for_test(&storage, stored_id).unwrap();
        let texts = saved.history_snapshot();
        let at = |text: &str| {
            let found = texts.messages.iter().enumerate();
            let found: Vec<_> = found
                .filter(|(_, message)| text_of(message).contains(text))
                .map(|(at, _)| at)
                .collect();
            assert_eq!(found.len(), 1, "{text}");
            found[0]
        };
        assert!(at(WAITING) < at(NEXT));
    });
}

/// A turn that no prompt asked for has nothing to say before it starts. A
/// prompt that joined it by then is answered all the same when it is
/// cancelled, and the session takes the next prompt.
#[test_case(Unprompted::Report; "turn_of_a_report")]
#[test_case(Unprompted::FollowUp; "follow_up")]
fn a_prompt_that_joined_a_turn_cancelled_before_it_starts_is_answered_once(unprompted: Unprompted) {
    const PROMPTS: [(i64, &str); 2] = [(52, "typed before the start"), (53, "typed after it")];
    const NO_ANSWER: &str = "a joined prompt got no answer";
    smol::block_on(async {
        let (mut srv, out, turns) = server_after_a_prompt().await;
        let (popped, start) = turns.actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        unprompted.start(&turns);
        within(popped.recv_async(), NO_ANSWER).await.unwrap();
        let turn = turns.latest();
        let [(id, prompt), (next_id, next_prompt)] = PROMPTS;
        dispatch_prompt(&mut srv, prompt, false, &RequestId::Number(id))
            .await
            .unwrap();
        assert_eq!(turns.latest().turn_id(), turn.turn_id());

        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        handle_notification(
            &srv,
            SESSION_CANCEL_METHOD,
            &serde_json::json!({ "params": { "sessionId": session_id } }),
        );
        start.send(()).unwrap();
        assert!(matches!(
            within(turn.wait(), NO_ANSWER).await,
            TurnOutcome::Cancelled { .. }
        ));
        let mut answers = Vec::new();
        let mut answer = async || loop {
            let frame = within(out.recv_async(), NO_ANSWER).await.unwrap();
            if !frame["id"].is_null() {
                let reason = frame["result"]["stopReason"].as_str().unwrap().to_owned();
                answers.push((frame["id"].as_i64().unwrap(), reason));
                break;
            }
        };
        answer().await;

        let restarts = unprompted == Unprompted::Report;
        if restarts {
            // The report was not taken, so it starts another turn.
            assert!(turns.next_text().await.contains(Unprompted::TEXT));
        }
        dispatch_prompt(&mut srv, next_prompt, false, &RequestId::Number(next_id))
            .await
            .unwrap();
        if restarts {
            turns.release();
        }
        assert!(turns.next_text().await.contains(next_prompt));
        turns.release();
        answer().await;
        assert_eq!(
            answers,
            [(id, "cancelled".into()), (next_id, "end_turn".into())]
        );
    });
}

/// `session/cancel` during a prompt's pre-turn compaction cancels only
/// that turn, and a follow-up that joined it meanwhile is not lost: the
/// turn writes the prompt and the follow-up to its history, once each,
/// and a reopen restores them.
#[test]
fn cancel_during_pre_turn_compaction_keeps_joined_prompt() {
    const OVER_THRESHOLD_CHARS: usize = 4_000_000;
    const PROMPT: &str = "prompt accepted before the compaction";
    const FOLLOW_UP: &str = "follow-up joined during the compaction";
    const PROMPT_ID: i64 = 41;
    const FOLLOW_UP_ID: i64 = 42;
    smol::block_on(async {
        let oversized = Message {
            role: Role::Assistant,
            content: vec![MsgBlock::Text {
                text: "x".repeat(OVER_THRESHOLD_CHARS),
            }],
            ..Default::default()
        };
        let (mut srv, _, _out_rx, turns) = server_with_parked_provider(
            successful_checkpoint(),
            vec![Message::user(SEEDED_QUESTION.into()), oversized],
        );
        let session = srv.session.as_ref().unwrap();
        let session_id = session.handle.session_id.to_string();
        let stored_id = session.handle.session_id.id();
        let journal = session.manager().journal();
        let gate = turns.compaction.as_ref().unwrap();

        dispatch_prompt(&mut srv, PROMPT, false, &RequestId::Number(PROMPT_ID))
            .await
            .unwrap();
        gate.entered().await;
        let ticket = turns.latest();
        dispatch_prompt(&mut srv, FOLLOW_UP, false, &RequestId::Number(FOLLOW_UP_ID))
            .await
            .unwrap();
        assert_eq!(turns.latest().turn_id(), ticket.turn_id());
        handle_notification(
            &srv,
            "session/cancel",
            &serde_json::json!({ "params": { "sessionId": session_id } }),
        );
        let _ = gate.release.send(());
        turns.assert_cancelled(&ticket).await;
        within(turns.actor.runtime_barrier(), "the actor never settled")
            .await
            .unwrap();
        assert!(turns.requests.is_empty(), "the cancelled turn was sent");

        let count = |messages: &[Message], text: &str| {
            messages
                .iter()
                .filter(|message| text_of(message).contains(text))
                .count()
        };
        let history = turns.actor.committed_history();
        assert_eq!(count(&history, PROMPT), 1);
        assert_eq!(count(&history, FOLLOW_UP), 1);
        within(journal.flush(), "the journal never flushed")
            .await
            .unwrap();
        let directory = turns.storage.as_ref().unwrap();
        close_session(&mut srv).await;
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let reopened = open_stored_session_for_test(&storage, stored_id).unwrap();
        let restored = reopened.history_snapshot();
        assert_eq!(count(&restored.messages, PROMPT), 1);
        assert_eq!(count(&restored.messages, FOLLOW_UP), 1);
    });
}

/// A `/compact` the actor cannot admit ends its tool row as failed and
/// answers with the actor's reason, not a generic one.
#[test]
fn rejected_compact_admission_fails_its_tool_row() {
    smol::block_on(async {
        let (mut srv, _, out_rx, turns) = server_awaiting_answer();
        install_registry(&mut srv, test_registry(&[]));
        let journal = srv.session.as_ref().unwrap().manager().journal();
        let agent = turns.actor.agent_id();
        let incarnation = journal.incarnation(agent);
        journal.set_incarnation(agent, incarnation.reservation.wrapping_add(1));
        let reason = makima_agent::ActorError::WorkAdmission(
            makima_agent::journal::JournalError::StaleIncarnation(agent).to_string(),
        )
        .to_string();

        let error = dispatch_prompt(&mut srv, "/compact", false, &RequestId::Number(34))
            .await
            .unwrap_err();
        assert_eq!(error.data, Some(Value::String(reason.clone())));
        let pending = out_rx.recv_async().await.unwrap();
        assert_eq!(pending["params"]["update"]["sessionUpdate"], "tool_call");
        let failed = out_rx.recv_async().await.unwrap();
        assert_eq!(failed["params"]["update"]["status"], "failed");
        assert_eq!(
            failed["params"]["update"]["content"][0]["content"]["text"],
            reason.as_str()
        );
        assert!(out_rx.is_empty(), "rejected compaction reported twice");
        assert!(
            srv.session
                .as_ref()
                .unwrap()
                .pending
                .lock()
                .unwrap()
                .operation
                .is_none()
        );
    });
}

#[test]
fn compact_tool_progress_failure_sequence() {
    smol::block_on(async {
        let checkpoint: Arc<
            dyn makima_storage::checkpoint::CheckpointWriter<
                    makima_agent::session::coordinator::SessionCheckpoint,
                >,
        > = Arc::new(
            |request: makima_storage::checkpoint::CheckpointRequest<_>| {
                Box::pin(async move {
                    Err(makima_storage::checkpoint::CheckpointError::Save {
                        session_id: request.session_id,
                        message: Arc::from(SAVE_FAILED),
                    })
                }) as makima_storage::checkpoint::CheckpointFuture
            },
        );
        let (mut srv, _, out_rx, turns) = server_with_answered_history(checkpoint);
        install_registry(&mut srv, test_registry(&[]));

        dispatch_prompt(&mut srv, "/compact", false, &RequestId::Number(32))
            .await
            .unwrap();
        let _pending = out_rx.recv_async().await.unwrap();
        let _started = out_rx.recv_async().await.unwrap();
        turns.compaction.as_ref().unwrap().entered().await;
        turns.compaction.as_ref().unwrap().release.send(()).unwrap();

        let failed = out_rx.recv_async().await.unwrap();
        let terminal = out_rx.recv_async().await.unwrap();
        assert_eq!(failed["params"]["update"]["status"], "failed");
        assert_eq!(terminal["id"], 32);
        assert!(
            terminal["error"]["data"]
                .as_str()
                .is_some_and(|error| error.contains(SAVE_FAILED)),
            "{terminal}"
        );
        assert!(out_rx.is_empty(), "failed compaction completes once");
    });
}

/// A session as the server opens it, with the bundled `/btw`.
struct BtwServer {
    srv: Server,
    out: Receiver<Value>,
    turns: RootTurns,
    storage: StateDir,
    _directory: TempDir,
    _host: PluginHost,
}

impl BtwServer {
    async fn open(temporary_release: Option<Receiver<Result<(), AgentError>>>) -> Self {
        let directory = TempDir::new().unwrap();
        let mut host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        host.load_builtin("btw");
        let (requests, received) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let providers = spawn_test_providers(Arc::new(ParkedProvider {
            requests,
            release: released,
            temporary_release,
        }));
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            directory.path().to_path_buf(),
        );
        params.providers = providers;
        params.command_registry = host.command_registry();
        params.lua_event_handle = host.event_handle();
        let (out_tx, out) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: true,
            supports_boolean: false,
            lua_event_handle: host.event_handle(),
            dispatch: None,
        };
        new_session(
            &mut srv,
            &serde_json::json!({ "params": { "cwd": directory.path(), "mcpServers": [] } }),
            &params,
        )
        .await
        .unwrap();
        let actor = srv.session.as_ref().unwrap().handle.root().actor().unwrap();
        Self {
            srv,
            out,
            turns: RootTurns {
                actor,
                requests: received,
                release,
                compaction: None,
                storage: None,
            },
            storage: params.storage,
            _directory: directory,
            _host: host,
        }
    }

    /// Dispatches {BTW_PROMPT}, and returns the question as its provider got it.
    async fn ask(&mut self, image: bool) -> Message {
        dispatch_prompt(
            &mut self.srv,
            BTW_PROMPT,
            image,
            &RequestId::Number(BTW_PROMPT_ID),
        )
        .await
        .unwrap();
        let asked = self.turns.next().await;
        assert!(text_of(&asked).ends_with(BTW_QUESTION), "{asked:?}");
        assert_eq!(images_of(&asked).len(), usize::from(image));
        asked
    }

    /// The next frame must be the finished tool call of `/btw`, which is
    /// returned.
    async fn assert_tool_call(&self, status: &str, text: &str) -> Value {
        let frame = within(self.out.recv_async(), "missing /btw tool call")
            .await
            .unwrap();
        let update = &frame["params"]["update"];
        assert_eq!(update["sessionUpdate"], "tool_call");
        assert_eq!(update["title"], format!("/btw: {BTW_QUESTION}"));
        assert_eq!(update["kind"], "think");
        assert_eq!(update["status"], status);
        assert_eq!(
            update["content"],
            serde_json::json!([
                {"type": "content", "content": {"type": "text", "text": text}}
            ])
        );
        assert!(
            update["toolCallId"]
                .as_str()
                .is_some_and(|id| !id.is_empty())
        );
        update.clone()
    }

    /// The next frame must be the response to the `/btw` prompt.
    async fn terminal(&self) -> Value {
        let terminal = within(self.out.recv_async(), "missing /btw prompt response")
            .await
            .unwrap();
        assert_eq!(terminal["id"], BTW_PROMPT_ID);
        terminal
    }

    /// Closes the session, and returns the texts of the conversation it saved.
    async fn close(mut self) -> Vec<String> {
        let id = self.srv.session.as_ref().unwrap().handle.session_id.id();
        close_session(&mut self.srv).await;
        StoredSession::load(id, &self.storage)
            .unwrap()
            .messages()
            .iter()
            .map(text_of)
            .collect()
    }
}

/// The answer comes as a tool call of its own while the turn runs, and only
/// the turn enters the conversation. It is no call of the turn, nor under one.
#[test]
fn btw_answers_with_an_image_beside_a_turn() {
    const TURN_CALL: &str = "call-of-the-turn";
    smol::block_on(async {
        let (release, released) = flume::bounded(1);
        let mut server = BtwServer::open(Some(released)).await;
        park_elicitation_turn(&mut server.srv, &server.turns, ELICITATION_PROMPT_ID).await;
        let session = server.srv.session.as_ref().unwrap();
        let pending = Envelope {
            event: AgentEvent::ToolPending {
                call: TURN_CALL.into(),
                name: "read".into(),
            },
            subagent: None,
            identity: Some(parked_turn_identity(session, &server.turns)),
        };
        let events = &session.command_root.template.event_tx;
        events.send_envelope(pending).unwrap();
        let turn_call = within(server.out.recv_async(), "missing the call of the turn")
            .await
            .unwrap();
        assert_eq!(turn_call["params"]["update"]["toolCallId"], TURN_CALL);

        server.ask(true).await;
        release.send(Ok(())).unwrap();
        let btw_call = server.assert_tool_call(COMPLETED, PARKED_REPLY).await;
        assert_ne!(btw_call["toolCallId"], TURN_CALL);
        assert!(btw_call["_meta"].is_null(), "{btw_call}");
        assert_eq!(server.terminal().await["result"]["stopReason"], END_TURN);
        assert!(server.out.is_empty());

        server.turns.release();
        let mut chunks = Vec::new();
        let terminal = within(
            async {
                loop {
                    let frame = server.out.recv_async().await.unwrap();
                    let update = &frame["params"]["update"];
                    assert_ne!(update["sessionUpdate"], "tool_call");
                    if update["sessionUpdate"] == "agent_message_chunk" {
                        chunks.push(update["content"]["text"].clone());
                    }
                    if frame["id"] == ELICITATION_PROMPT_ID {
                        return frame;
                    }
                }
            },
            "the turn never ended",
        )
        .await;
        assert_eq!(terminal["result"]["stopReason"], END_TURN);
        assert_eq!(chunks, [PARKED_REPLY]);
        assert_eq!(server.close().await, [ELICITATION_PROMPT, PARKED_REPLY]);
    });
}

#[test]
fn btw_finishes_during_later_elicitation() {
    smol::block_on(async {
        let (release, released) = flume::bounded(1);
        let mut server = BtwServer::open(Some(released)).await;
        server.ask(false).await;
        assert!(server.turns.actor.latest_ticket().is_none());
        park_elicitation_turn(&mut server.srv, &server.turns, NEXT_ELICITATION_PROMPT_ID).await;
        let (ask_id, answer) = request_elicitation(&server.srv, &server.out, &server.turns).await;

        release.send(Ok(())).unwrap();
        server.assert_tool_call(COMPLETED, PARKED_REPLY).await;
        assert_eq!(server.terminal().await["result"]["stopReason"], END_TURN);
        assert!(session_elicitations_contain(&server.srv, ask_id));
        assert!(server.out.is_empty());

        handle_incoming_response(
            &server.srv,
            &serde_json::json!({ "id": ask_id, "result": { "action": "decline" } }),
        );
        assert_eq!(
            within(answer.recv(), "later elicitation did not resolve")
                .await
                .unwrap(),
            elicitation::DISMISSED
        );
        server.turns.release();
        assert_eq!(
            prompt_terminal(&server.out, NEXT_ELICITATION_PROMPT_ID).await["result"]["stopReason"],
            END_TURN
        );
        server.close().await;
    });
}

enum BtwEnd {
    ProviderError,
    Cancel,
    Close,
}

#[test_case(BtwEnd::ProviderError ; "failure")]
#[test_case(BtwEnd::Cancel ; "cancellation")]
#[test_case(BtwEnd::Close ; "session_close")]
fn btw_unsuccessful_terminal(end: BtwEnd) {
    const PROVIDER_ERROR: &str = "side question failed";

    smol::block_on(async {
        let error = CommandError::Producer(PROVIDER_ERROR.into()).to_string();
        let mut server = BtwServer::open(None).await;
        server.ask(false).await;
        match end {
            BtwEnd::ProviderError => {
                server
                    .turns
                    .release
                    .send(Err(AgentError::Config {
                        message: PROVIDER_ERROR.into(),
                    }))
                    .unwrap();
                server.assert_tool_call(FAILED, &error).await;
                assert_eq!(server.terminal().await["error"]["data"], error);
            }
            BtwEnd::Cancel => {
                cancel_elicitation_turn(&server.srv);
                assert_eq!(server.terminal().await["result"]["stopReason"], CANCELLED);
            }
            BtwEnd::Close => {
                close_session(&mut server.srv).await;
                assert_eq!(server.terminal().await["result"]["stopReason"], CANCELLED);
            }
        }
        assert!(server.out.is_empty());
        close_session(&mut server.srv).await;
    });
}

#[test]
fn prompt_rejects_command_root_from_another_handle_before_admission() {
    smol::block_on(async {
        let (mut srv, _, _, turns) = server_awaiting_answer();
        let (mut other, _, _, other_turns) = server_awaiting_answer();
        let session = srv.session.as_mut().unwrap();
        let session_id = session.handle.session_id.to_string();
        session.command_root = other.session.as_ref().unwrap().command_root.clone();
        let error = start_prompt(
            &mut srv,
            &prompt_request(&session_id, "first", false),
            &RequestId::Number(71),
        )
        .unwrap_err();
        assert_eq!(error.message, SESSION_ENDED_MESSAGE);
        assert!(srv.dispatch.is_none());
        assert!(
            srv.session
                .as_ref()
                .unwrap()
                .pending
                .lock()
                .unwrap()
                .operation
                .is_none()
        );
        assert!(turns.actor.latest_ticket().is_none());
        assert!(other_turns.actor.latest_ticket().is_none());
        close_session(&mut srv).await;
        close_session(&mut other).await;
    });
}

#[test]
fn spawned_primary_turn_end_turn_releases_pending_operation() {
    smol::block_on(async {
        configure_test_paths();
        let storage = TempDir::new().unwrap();
        let (mut srv, _, out_rx, _) = server_awaiting_answer();
        let providers = spawn_test_providers(Arc::new(EndTurnProvider));
        let model = providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap();
        let mut params = test_params(model, storage.path().to_path_buf());
        params.providers = providers;
        let request = serde_json::json!({
            "params": { "cwd": storage.path(), "mcpServers": [] }
        });
        within(
            new_session(&mut srv, &request, &params),
            "session did not open",
        )
        .await
        .unwrap();
        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        let request_id = RequestId::Number(71);

        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "first", false),
            &request_id,
        )
        .await
        .unwrap();

        let visible_complete = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed_complete = Arc::clone(&visible_complete);
        let response = smol::future::or(
            async {
                loop {
                    let message = out_rx.recv_async().await.unwrap();
                    if matches!(
                        message["params"]["update"]["sessionUpdate"].as_str(),
                        Some("agent_message_chunk" | "usage_update")
                    ) {
                        observed_complete.store(true, Ordering::SeqCst);
                    }
                    if message["id"] == 71 {
                        break Some(message);
                    }
                }
            },
            async {
                smol::Timer::after(HANG_GUARD).await;
                None
            },
        )
        .await;
        let pending = srv
            .session
            .as_ref()
            .unwrap()
            .pending
            .lock()
            .unwrap()
            .operation
            .is_some();
        let visible_complete = visible_complete.load(Ordering::SeqCst);
        let terminal = response.unwrap_or_else(|| {
            panic!(
                "PromptResponse timed out; visible_complete={visible_complete}, pending={pending}"
            )
        });
        assert_eq!(terminal["result"]["stopReason"], "end_turn");
        assert!(
            visible_complete,
            "usage update must precede terminal response"
        );
        assert!(
            !pending,
            "terminal response must release the pending primary operation"
        );
        close_session(&mut srv).await;
    });
}

#[test_case(false, false; "protocol_option")]
#[test_case(true, false; "lua_root_option")]
#[test_case(false, true; "nested_task")]
fn acp_immediate_prompt_and_option_change(lua_root_option: bool, nested: bool) {
    let _plugins = MANAGED_PLUGIN_TEST.lock().unwrap();
    smol::block_on(async {
        let (mut srv, _, out_rx, _) = server_awaiting_answer();
        let (started_tx, started_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let checkpoint = successful_checkpoint();
        let (child_started_tx, child_started_rx) = flume::bounded(1);
        let (child_release_tx, child_release_rx) = flume::bounded(1);
        let completion: TurnCompletion = Arc::new(move |target, history| {
            let child = target.snapshot().unwrap().depth == 1;
            let started = child_started_tx.clone();
            let release = child_release_rx.clone();
            Box::pin(async move {
                if child {
                    assert!(history.messages.iter().flat_map(|message| &message.content)
                        .any(|block| matches!(block, MsgBlock::Text { text } if text == "child result")));
                    started.send_async(()).await.unwrap();
                    release.recv_async().await.unwrap();
                }
                Ok(())
            })
        });
        let (_host, received, _state, _) = managed_test_session(
            &mut srv,
            nested,
            false,
            Some(completion),
            Some((started_tx, release_rx)),
            checkpoint,
        )
        .await;
        let session = srv.session.as_ref().unwrap();
        let session_id = session.handle.session_id.to_string();
        let manager = session.manager().clone();
        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "immediate", false),
            &RequestId::Number(91),
        )
        .await
        .unwrap();
        if nested {
            smol::future::or(
                async {
                    child_started_rx.recv_async().await.unwrap();
                },
                async {
                    smol::Timer::after(HANG_GUARD).await;
                    panic!("ACP child completion policy did not start");
                },
            )
            .await;
            assert_eq!(
                received.len(),
                6,
                "root observed child result before completion policy"
            );
            assert!(
                started_rx.is_empty(),
                "task_wait observed the child before completion policy"
            );
            assert!(
                out_rx.try_iter().all(
                    |message| message.get("result").is_none() && message.get("error").is_none()
                )
            );
            child_release_tx.send_async(()).await.unwrap();
        }
        smol::future::or(
            async {
                started_rx.recv_async().await.unwrap();
            },
            async {
                smol::Timer::after(HANG_GUARD).await;
                panic!("ACP terminal checkpoint did not start");
            },
        )
        .await;
        let before = out_rx.try_iter().collect::<Vec<_>>();
        assert!(
            before
                .iter()
                .all(|message| message.get("result").is_none() && message.get("error").is_none()),
            "terminal before persistence: {before:?}"
        );
        assert!(
            srv.session
                .as_ref()
                .unwrap()
                .pending
                .lock()
                .unwrap()
                .operation
                .is_some()
        );
        if nested {
            let graph = manager.snapshot();
            assert_eq!(manager.limits().max_concurrent_agent_turns, 1);
            assert_eq!(graph.len(), 3, "{graph:?}");
            let root = graph.iter().find(|node| node.parent_id.is_none()).unwrap();
            let child = graph
                .iter()
                .find(|node| node.parent_id == Some(root.agent_id))
                .unwrap();
            assert!(
                graph
                    .iter()
                    .any(|node| node.parent_id == Some(child.agent_id))
            );
        }
        release_tx.send_async(()).await.unwrap();
        assert_eq!(
            prompt_terminal(&out_rx, 91).await["result"]["stopReason"],
            "end_turn"
        );
        assert!(
            srv.session
                .as_ref()
                .unwrap()
                .pending
                .lock()
                .unwrap()
                .operation
                .is_none()
        );
        let recorded = received.try_iter().collect::<Vec<_>>();
        assert!(!recorded.is_empty());
        assert!(
            recorded
                .iter()
                .all(|(_, model, fast)| *model == model_id(FAST_SPEC) && !fast)
        );
        let option_version = srv
            .session
            .as_ref()
            .unwrap()
            .coordinator()
            .read()
            .options()
            .version;
        if lua_root_option {
            handle_prompt(
                &mut srv,
                &prompt_request(&session_id, "/acp_fast", false),
                &RequestId::Number(93),
            )
            .await
            .unwrap();
            assert_eq!(
                prompt_terminal(&out_rx, 93).await["result"]["stopReason"],
                "end_turn"
            );
        } else {
            handle_set_config(&mut srv, &serde_json::json!({ "params": {
                "sessionId": session_id, "configId": makima_agent::session::options::FAST_OPTION_ID,
                "value": makima_agent::session::options::ENABLED_VALUE,
            }})).await.unwrap();
        }
        let session = srv.session.as_ref().unwrap();
        assert!(session.coordinator().read().options().version > option_version);
        assert!(
            session
                .command_root
                .target
                .effective_config()
                .unwrap()
                .unwrap()
                .fast
        );
        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "after option", false),
            &RequestId::Number(92),
        )
        .await
        .unwrap();
        started_rx.recv_async().await.unwrap();
        release_tx.send_async(()).await.unwrap();
        assert_eq!(
            prompt_terminal(&out_rx, 92).await["result"]["stopReason"],
            "end_turn"
        );
        assert!(
            received
                .try_iter()
                .all(|(_, model, fast)| model == model_id(FAST_SPEC) && fast)
        );
        assert!(
            out_rx
                .try_iter()
                .all(|message| message.get("result").is_none() && message.get("error").is_none())
        );
        close_session(&mut srv).await;
        assert!(srv.session.is_none());
        let graph = manager.snapshot();
        assert!(!graph.is_empty());
        assert!(graph.iter().all(|node| {
            node.residency == AgentResidency::Dormant
                && node.actor.as_ref().is_none_or(|actor| {
                    matches!(
                        actor.lifecycle,
                        ActorLifecycle::Closed | ActorLifecycle::Shutdown
                    ) && actor.status == ActorStatus::Idle
                        && actor.active_turn.is_none()
                        && actor.queued == 0
                })
                && matches!(
                    node.graph_lifecycle,
                    GraphLifecycle::Dormant | GraphLifecycle::Closed | GraphLifecycle::Removed
                )
        }));
    });
}

#[test]
fn prompt_immediately_after_new_session_is_queued() {
    smol::block_on(async {
        configure_test_paths();
        let temp = TempDir::new().unwrap();
        let cwd = temp.path().to_path_buf();
        let (mut srv, _, out_rx, _) = server_awaiting_answer();
        let (requests, received) = flume::unbounded();
        let (_release, release) = flume::unbounded();
        let providers = spawn_test_providers(Arc::new(ParkedProvider {
            requests,
            release,
            temporary_release: None,
        }));
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            cwd.clone(),
        );
        params.providers = providers;
        let request = serde_json::json!({
            "params": { "cwd": cwd, "mcpServers": [] }
        });

        handle_request(
            &mut srv,
            "session/new",
            RequestId::Number(82),
            &request,
            &params,
        )
        .await;
        let new_response = out_rx.recv_async().await.unwrap();
        assert_eq!(new_response["id"], 82);
        let session = srv.session.as_ref().unwrap();
        let session_id = session.handle.session_id.to_string();
        let next_cwd = TempDir::new().unwrap();
        let old_scope = temp
            .path()
            .join("before.txt")
            .to_string_lossy()
            .into_owned();
        let next_scope = next_cwd
            .path()
            .join("after.txt")
            .to_string_lossy()
            .into_owned();
        let write = makima_config::ToolKey::Native(Arc::from("write"));
        assert!(matches!(
            session.handle.permissions.check(&write, &old_scope, None),
            makima_agent::permissions::PermissionCheck::Allowed
        ));
        session
            .coordinator()
            .change_directory(next_cwd.path().to_path_buf())
            .await
            .unwrap();
        assert!(matches!(
            session.handle.permissions.check(&write, &old_scope, None),
            makima_agent::permissions::PermissionCheck::NeedsPrompt { .. }
        ));
        assert!(matches!(
            session.handle.permissions.check(&write, &next_scope, None),
            makima_agent::permissions::PermissionCheck::Allowed
        ));
        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "immediate prompt", false),
            &RequestId::Number(83),
        )
        .await
        .unwrap();

        let request = within(received.recv_async(), "prompt never reached the provider")
            .await
            .unwrap();
        assert_eq!(text_of(&request), "immediate prompt");
        let pending = srv
            .session
            .as_ref()
            .unwrap()
            .pending
            .lock()
            .unwrap()
            .operation
            .is_some();
        assert!(pending, "immediate prompt must remain queued");
        assert!(
            out_rx.try_iter().all(|message| message["id"] != 83),
            "queued prompt must not return a terminal response"
        );
        close_session(&mut srv).await;
    });
}

#[test]
fn discovery_reaches_the_root_its_catalog_and_the_client() {
    smol::block_on(async {
        configure_test_paths();
        let temp = TempDir::new().unwrap();
        let cwd = temp.path().to_path_buf();
        let (mut srv, _, out_rx, _) = server_awaiting_answer();
        let models = Arc::default();
        let providers = test_providers(Arc::clone(&models));
        let model = providers
            .model(&ModelId::new(DISCOVERY_PROVIDER, DISCOVERY_MODEL_ID))
            .unwrap();
        assert_ne!(model.context_window, DISCOVERED_WINDOW);
        let mut params = test_params(model, cwd.clone());
        params.providers = Arc::clone(&providers);
        srv.catalog = ModelCatalog::new(Arc::clone(&providers), Arc::default());
        handle_request(
            &mut srv,
            "session/new",
            RequestId::Number(NEW_SESSION_REQUEST),
            &serde_json::json!({ "params": { "cwd": cwd, "mcpServers": [] } }),
            &params,
        )
        .await;
        assert_eq!(
            out_rx.recv_async().await.unwrap()["id"],
            NEW_SESSION_REQUEST
        );
        let session = srv.session.as_ref().unwrap();
        let root = session.manager().root().unwrap();
        let orchestration = Arc::clone(session.orchestration.as_ref().unwrap());
        let read = session.coordinator().read();
        let actor = root.actor().unwrap();
        let commits = actor.subscribe_config_commits();
        *models.lock().unwrap() = vec![
            ModelInfo {
                context_window: Some(DISCOVERED_WINDOW),
                ..ModelInfo::id_only(DISCOVERY_MODEL_ID.into())
            },
            ModelInfo::id_only(model_id(DISCOVERED_SPEC).id.to_string()),
        ];
        providers.fetch_all(false, |_| {}).await;

        srv.catalog.apply(DISCOVERY_PROVIDER).await;

        let commit = commits.recv_async().await.unwrap();
        assert_eq!(commit.config.model.context_window, DISCOVERED_WINDOW);
        assert_eq!(
            actor.effective_config().unwrap().model.context_window,
            DISCOVERED_WINDOW
        );
        assert!(
            OrchestrationServices::available_models(&*orchestration, &root)
                .unwrap()
                .iter()
                .any(|model| model.id == model_id(DISCOVERED_SPEC))
        );
        assert!(
            updated_models(&out_rx)
                .await
                .1
                .contains(&DISCOVERED_SPEC.to_owned())
        );
        let version = read.options().version;
        srv.catalog.apply(DISCOVERY_PROVIDER).await;
        assert_eq!(read.options().version, version);
        close_session(&mut srv).await;
    });
}

/// The current model and the offered ones in a message's `configOptions`.
fn offered_models(options: &Value) -> Option<(String, Vec<String>)> {
    let model = options
        .as_array()?
        .iter()
        .find(|option| option["id"] == MODEL_OPTION_ID)?;
    let text = |value: &Value| value.as_str().unwrap().to_owned();
    let offered = model["options"].as_array()?.iter();
    Some((
        text(&model["currentValue"]),
        offered.map(|option| text(&option["value"])).collect(),
    ))
}

/// The next models the client is told about after its session opened.
async fn updated_models(out_rx: &Receiver<Value>) -> (String, Vec<String>) {
    loop {
        let update = within(out_rx.recv_async(), NO_OPTION_UPDATE).await.unwrap();
        if let Some(models) = offered_models(&update["params"]["update"]["configOptions"]) {
            return models;
        }
    }
}

/// A server whose client opened a session on [`CURRENT_SPEC`], of a provider
/// that also lists [`OTHER_SPEC`] while {auth} says it is logged in.
struct AuthSession {
    srv: Server,
    providers: Arc<ProviderRegistry>,
    out_rx: Receiver<Value>,
    /// What the `session/new` answer offered.
    offered: Vec<String>,
    params: AcpParams,
    cwd: TempDir,
}

impl AuthSession {
    async fn open(auth: &FakeAuth) -> Self {
        configure_test_paths();
        let cwd = TempDir::new().unwrap();
        let (mut srv, _, out_rx, _) = server_awaiting_answer();
        let infos = [CURRENT_SPEC, OTHER_SPEC]
            .map(|spec| ModelInfo::id_only(model_id(spec).id.to_string()));
        let providers = Arc::new(unchecked_registry(
            vec![(DISCOVERY_PROVIDER, auth.clone(), infos.to_vec())],
            ModelTiers::default(),
        ));
        let mut params = test_params(
            providers.model(&model_id(CURRENT_SPEC)).unwrap(),
            cwd.path().to_path_buf(),
        );
        params.providers = Arc::clone(&providers);
        srv.catalog = acp_catalog(&params);
        handle_request(
            &mut srv,
            "session/new",
            RequestId::Number(NEW_SESSION_REQUEST),
            &serde_json::json!({ "params": { "cwd": cwd.path(), "mcpServers": [] } }),
            &params,
        )
        .await;
        let answer = out_rx.recv_async().await.unwrap();
        assert_eq!(answer["id"], NEW_SESSION_REQUEST);
        let (current, offered) = offered_models(&answer["result"]["configOptions"]).unwrap();
        assert_eq!(current, CURRENT_SPEC);
        Self {
            srv,
            providers,
            out_rx,
            offered,
            params,
            cwd,
        }
    }

    /// What the answer to another `session/new` offers.
    async fn offered_next(&mut self) -> Vec<String> {
        handle_request(
            &mut self.srv,
            "session/new",
            RequestId::Number(NEXT_SESSION_REQUEST),
            &serde_json::json!({ "params": { "cwd": self.cwd.path(), "mcpServers": [] } }),
            &self.params,
        )
        .await;
        loop {
            let message = within(self.out_rx.recv_async(), NO_OPTION_UPDATE)
                .await
                .unwrap();
            if message["id"] == NEXT_SESSION_REQUEST {
                return offered_models(&message["result"]["configOptions"])
                    .unwrap()
                    .1;
            }
        }
    }
}

/// A switch over ACP puts the model first in the models of the next session,
/// and of the next run once the server ended.
#[test_case(true ; "config_option")]
#[test_case(false ; "model_command")]
fn a_switched_model_leads_the_models_of_the_next_session(by_option: bool) {
    smol::block_on(async {
        let auth = FakeAuth::new(AuthState::Saved);
        let mut session = AuthSession::open(&auth).await;
        assert_eq!(session.offered, [CURRENT_SPEC, OTHER_SPEC]);
        let id = session
            .srv
            .session
            .as_ref()
            .unwrap()
            .handle
            .session_id
            .to_string();

        if by_option {
            let request = serde_json::json!({
                "params": { "sessionId": id, "configId": MODEL_OPTION_ID, "value": OTHER_SPEC }
            });
            handle_set_config(&mut session.srv, &request).await.unwrap();
        } else {
            let command = format!("/model \"{OTHER_SPEC}\"");
            let request = RequestId::Number(MODEL_COMMAND_REQUEST);
            dispatch_prompt(&mut session.srv, &command, false, &request)
                .await
                .unwrap();
        }

        assert_eq!(session.offered_next().await, [OTHER_SPEC, CURRENT_SPEC]);
        close_session(&mut session.srv).await;
        flush_saves().await;
        let next_run = acp_catalog(&session.params);
        next_run.recents_loaded(HANG_GUARD).await;
        assert_eq!(next_run.ranked(), [OTHER_SPEC, CURRENT_SPEC].map(model_id));
    });
}

/// A switch over ACP puts the model first in the models of its own session:
/// in the answer to the option, and in what the client hears after a command.
#[test_case(true ; "config_option")]
#[test_case(false ; "model_command")]
fn a_switched_model_leads_the_models_of_its_own_session(by_option: bool) {
    smol::block_on(async {
        let auth = FakeAuth::new(AuthState::Saved);
        let mut session = AuthSession::open(&auth).await;
        assert_eq!(session.offered, [CURRENT_SPEC, OTHER_SPEC]);
        let id = session
            .srv
            .session
            .as_ref()
            .unwrap()
            .handle
            .session_id
            .to_string();
        let switched = (
            OTHER_SPEC.to_owned(),
            vec![OTHER_SPEC.to_owned(), CURRENT_SPEC.to_owned()],
        );

        if by_option {
            let request = serde_json::json!({
                "params": { "sessionId": id, "configId": MODEL_OPTION_ID, "value": OTHER_SPEC }
            });
            let response = handle_set_config(&mut session.srv, &request).await.unwrap();
            let AgentResponse::SetSessionConfigOptionResponse(response) = response else {
                panic!("expected config option response");
            };
            let options = serde_json::to_value(&response.config_options).unwrap();
            assert_eq!(offered_models(&options), Some(switched));
        } else {
            let command = format!("/model \"{OTHER_SPEC}\"");
            let request = RequestId::Number(MODEL_COMMAND_REQUEST);
            dispatch_prompt(&mut session.srv, &command, false, &request)
                .await
                .unwrap();
            while updated_models(&session.out_rx).await != switched {}
        }
        close_session(&mut session.srv).await;
    });
}

#[test]
fn lost_credentials_shrink_the_client_catalog() {
    smol::block_on(async {
        let auth = FakeAuth::new(AuthState::Saved);
        let mut session = AuthSession::open(&auth).await;
        assert_eq!(session.offered, [CURRENT_SPEC, OTHER_SPEC]);

        auth.set(AuthState::Missing);
        session.srv.catalog.check_auth(HANG_GUARD).await;
        assert_eq!(
            updated_models(&session.out_rx).await,
            (CURRENT_SPEC.to_owned(), vec![CURRENT_SPEC.to_owned()])
        );
        close_session(&mut session.srv).await;
    });
}

#[test]
fn a_round_publishes_changes_it_did_not_make() {
    smol::block_on(async {
        let auth = FakeAuth::new(AuthState::Missing);
        let mut session = AuthSession::open(&auth).await;
        assert_eq!(session.offered, [CURRENT_SPEC]);

        auth.set(AuthState::Saved);
        session.providers.check_auth(|| {}).await;
        session.srv.catalog.check_auth(HANG_GUARD).await;
        let (_, offered) = updated_models(&session.out_rx).await;
        assert_eq!(offered, [CURRENT_SPEC, OTHER_SPEC]);
        close_session(&mut session.srv).await;
    });
}

/// The check lands after the options were read, and perhaps before the root is
/// attached, when the round that waited for it has no session to tell.
#[test]
fn check_landing_during_the_open_reaches_the_client() {
    smol::block_on(async {
        let auth = FakeAuth::new(AuthState::Saved);
        auth.hold_until_prepare();
        let mut session = AuthSession::open(&auth).await;
        if session.offered == [CURRENT_SPEC] {
            session.offered = updated_models(&session.out_rx).await.1;
        }
        assert_eq!(session.offered, [CURRENT_SPEC, OTHER_SPEC]);
        close_session(&mut session.srv).await;
    });
}

#[test]
fn late_check_reaches_the_open_session() {
    smol::block_on(async {
        let auth = FakeAuth::new(AuthState::Saved);
        auth.hold();
        let mut session = AuthSession::open(&auth).await;
        assert_eq!(session.offered, [CURRENT_SPEC]);

        auth.release();
        let (_, offered) = updated_models(&session.out_rx).await;
        assert_eq!(offered, [CURRENT_SPEC, OTHER_SPEC]);
        close_session(&mut session.srv).await;
    });
}

#[test]
fn completed_then_cancelled_session_can_be_replaced_and_prompted() {
    smol::block_on(async {
        configure_test_paths();
        let temp = TempDir::new().unwrap();
        let cwd = temp.path().to_path_buf();
        let (mut srv, _, out_rx, turns) = server_awaiting_answer();
        let (event_tx, event_rx) = flume::unbounded::<Envelope>();
        let old = srv.session.as_ref().unwrap();
        old.pending.lock().unwrap().permissions.clear();
        start_event_pump(
            &test_event_source(event_rx),
            old.handle.session_id.clone(),
            srv.out_tx.clone(),
            Arc::clone(&old.pending),
            false,
            old.answers().clone(),
            old.coordinator().read(),
            CallUpdates::default(),
            PUMP_TRUSTED,
            None,
        )
        .detach();
        let old_id = old.handle.session_id.to_string();

        handle_prompt(
            &mut srv,
            &prompt_request(&old_id, "old primary", false),
            &RequestId::Number(81),
        )
        .await
        .unwrap();
        turns.next().await;
        event_tx
            .send_async(subagent_activity(AgentEvent::ControlComplete {
                usage: TokenUsage::default(),
            }))
            .await
            .unwrap();
        event_tx
            .send_async(primary_envelope(
                &srv.session.as_ref().unwrap().pending,
                AgentEvent::ControlComplete {
                    usage: TokenUsage::default(),
                },
            ))
            .await
            .unwrap();
        let old_terminal = out_rx.recv_async().await.unwrap();
        assert_eq!(old_terminal["id"], 81);
        assert_eq!(old_terminal["result"]["stopReason"], "end_turn");
        handle_notification(
            &srv,
            "session/cancel",
            &serde_json::json!({ "params": { "sessionId": old_id } }),
        );

        let providers = spawn_test_providers(Arc::new(EndTurnProvider));
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            cwd.clone(),
        );
        params.providers = providers;
        new_session(
            &mut srv,
            &serde_json::json!({
                "params": { "cwd": cwd, "mcpServers": [] }
            }),
            &params,
        )
        .await
        .unwrap();
        let new_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        assert_ne!(old_id, new_id);
        assert!(
            srv.session
                .as_ref()
                .unwrap()
                .pending
                .lock()
                .unwrap()
                .operation
                .is_none(),
            "new session inherited pending state; {}",
            lifecycle_state(&srv)
        );
        while out_rx.try_recv().is_ok() {}
        let prompt_result = handle_prompt(
            &mut srv,
            &prompt_request(&new_id, "new primary", false),
            &RequestId::Number(82),
        )
        .await;
        assert!(
            prompt_result.is_ok(),
            "prompt after provider initialization must be admitted; {}",
            lifecycle_state(&srv)
        );

        let started = std::time::Instant::now();
        let terminal = smol::future::or(
            async {
                loop {
                    let message = out_rx.recv_async().await.unwrap();
                    if message["id"] == 82 {
                        break Some(message);
                    }
                }
            },
            async {
                smol::Timer::after(HANG_GUARD).await;
                None
            },
        )
        .await
        .unwrap_or_else(|| {
            panic!(
                "new PromptResponse timed out after {:?}; {}",
                started.elapsed(),
                lifecycle_state(&srv)
            )
        });
        assert_eq!(terminal["result"]["stopReason"], "end_turn");
        assert!(
            srv.session
                .as_ref()
                .unwrap()
                .pending
                .lock()
                .unwrap()
                .operation
                .is_none(),
            "new prompt completed but remained pending; elapsed={:?}; {}",
            started.elapsed(),
            lifecycle_state(&srv)
        );
        close_session(&mut srv).await;
    });
}

#[test]
fn unknown_slash_prompt_is_rejected() {
    let (mut srv, _, _, turns) = server_awaiting_answer();
    let error = smol::block_on(dispatch_prompt(
        &mut srv,
        "/does-not-exist value",
        false,
        &RequestId::Number(1),
    ))
    .unwrap_err();
    assert_eq!(error.code, AcpError::invalid_params().code);
    assert_eq!(error.message, "unknown command /does-not-exist");
    turns.assert_untouched();
}

#[test]
fn escaped_slash_prompt_is_sent_literal() {
    let (mut srv, _, _, turns) = server_awaiting_answer();

    smol::block_on(dispatch_prompt(
        &mut srv,
        "//does-not-exist value",
        true,
        &RequestId::Number(2),
    ))
    .unwrap();
    let asked = smol::block_on(turns.next());
    assert_eq!(text_of(&asked), "/does-not-exist value");
    let images = images_of(&asked);
    assert_eq!(images.len(), 1);
    assert_eq!(images[0].media_type, makima_providers::ImageMediaType::Png);
    assert_eq!(images[0].data.as_ref(), TINY_PNG);
}

#[test]
fn new_and_clear_are_hidden_but_return_local_guidance() {
    smol::block_on(async {
        let (mut srv, _, out_rx, turns) = server_awaiting_answer();
        install_registry(&mut srv, test_registry(&[]));
        let target = &srv.session.as_ref().unwrap().command_target;
        let presented = srv
            .session
            .as_ref()
            .unwrap()
            .command_registry
            .presented_commands(target)
            .unwrap();
        let names: Vec<_> = presented
            .iter()
            .map(|command| command.name.as_ref())
            .collect();
        assert!(!names.contains(&"/new"));
        assert!(!names.contains(&"/clear"));

        for (index, input) in ["/new", "/clear"].into_iter().enumerate() {
            dispatch_prompt(
                &mut srv,
                input,
                false,
                &RequestId::Number(index as i64 + 10),
            )
            .await
            .unwrap();
            let message = out_rx.recv_async().await.unwrap();
            assert_eq!(
                message["params"]["update"]["sessionUpdate"],
                "agent_message_chunk"
            );
            assert_eq!(
                message["params"]["update"]["content"]["text"],
                NEW_SESSION_GUIDANCE
            );
            let response = out_rx.recv_async().await.unwrap();
            assert_eq!(response["result"]["stopReason"], "end_turn");
            turns.assert_untouched();
        }
    });
}

#[test]
fn custom_slash_prompt_dispatches_rendered_agent_input() {
    let (mut srv, _, _, turns) = server_awaiting_answer();
    let registry = test_registry(&[makima_agent::command::CustomCommand {
        name: "review".into(),
        description: "review code".into(),
        content: "Review $ARGUMENTS".into(),
        scope: makima_agent::command::CommandScope::Project,
        accepts_args: true,
        argument_hint: None,
    }]);
    install_registry(&mut srv, registry);

    smol::block_on(dispatch_prompt(
        &mut srv,
        "/project:review src",
        false,
        &RequestId::Number(2),
    ))
    .unwrap();
    assert_eq!(smol::block_on(turns.next_text()), "Review src");
}

#[test]
fn unavailable_interactive_command_is_rejected() {
    let (mut srv, _, _, turns) = server_awaiting_answer();

    let error = smol::block_on(dispatch_prompt(
        &mut srv,
        "/help",
        true,
        &RequestId::Number(3),
    ))
    .unwrap_err();
    assert_eq!(error.code, AcpError::invalid_params().code);
    assert_eq!(error.message, "unknown command /help");
    turns.assert_untouched();
}

#[test]
fn consecutive_model_errors_follow_each_prompt() {
    let (mut srv, _, _, turns) = server_awaiting_answer();

    let first = smol::block_on(dispatch_prompt(
        &mut srv,
        "/model definitely-invalid-provider/test",
        false,
        &RequestId::Number(3),
    ))
    .unwrap_err();
    let second = smol::block_on(dispatch_prompt(
        &mut srv,
        "/model codex/gpt-5.6-sol",
        false,
        &RequestId::Number(4),
    ))
    .unwrap_err();

    assert_eq!(
        first.message,
        "command failed: unsupported provider 'definitely-invalid-provider'"
    );
    assert_eq!(
        second.message,
        "command failed: unsupported provider 'codex'"
    );
    turns.assert_untouched();
}

#[test]
fn portable_model_options_commit_atomically_without_an_agent_turn() {
    smol::block_on(async {
        let (mut srv, _, _, turns) = server_awaiting_answer();
        let coordinator = srv.session.as_ref().unwrap().coordinator().clone();
        let value = |snapshot: &makima_agent::session::options::SessionOptionsSnapshot,
                     id: &str| {
            snapshot
                .options
                .iter()
                .find(|option| option.definition.id.as_ref() == id)
                .unwrap()
                .current_value
                .to_string()
        };
        let before = coordinator.read().options();
        dispatch_prompt(
            &mut srv,
            &format!("/model \"{FAST_SPEC}\" thinking=high fast=true"),
            false,
            &RequestId::Number(3),
        )
        .await
        .unwrap();
        let selected = coordinator.read().options();
        assert_eq!(selected.version, before.version + 1);
        assert_eq!(
            value(&selected, makima_agent::session::options::MODEL_OPTION_ID),
            FAST_SPEC
        );
        assert_eq!(
            value(&selected, makima_agent::session::options::FAST_OPTION_ID),
            makima_agent::session::options::ENABLED_VALUE
        );
        assert_eq!(
            value(
                &selected,
                makima_agent::session::options::THINKING_OPTION_ID
            ),
            "high"
        );
        dispatch_prompt(
            &mut srv,
            "/model thinking=off fast=false",
            false,
            &RequestId::Number(4),
        )
        .await
        .unwrap();
        let disabled = coordinator.read().options();
        assert_eq!(disabled.version, selected.version + 1);
        assert_eq!(
            value(&disabled, makima_agent::session::options::MODEL_OPTION_ID),
            FAST_SPEC
        );
        assert_eq!(
            value(&disabled, makima_agent::session::options::FAST_OPTION_ID),
            makima_agent::session::options::DISABLED_VALUE
        );
        assert_eq!(
            value(
                &disabled,
                makima_agent::session::options::THINKING_OPTION_ID
            ),
            "off"
        );
        // Repeating explicit values does not toggle either option.
        dispatch_prompt(
            &mut srv,
            "/model thinking=off fast=false",
            false,
            &RequestId::Number(5),
        )
        .await
        .unwrap();
        let repeated = coordinator.read().options();
        assert_eq!(repeated, disabled);
        assert_eq!(
            value(&repeated, makima_agent::session::options::FAST_OPTION_ID),
            makima_agent::session::options::DISABLED_VALUE
        );
        assert_eq!(
            value(
                &repeated,
                makima_agent::session::options::THINKING_OPTION_ID
            ),
            "off"
        );
        turns.assert_untouched();
        coordinator.close().await.unwrap();
    });
}

#[test_case(&format!("/model {OFFLINE_SPEC} fast=true") ; "fast_unsupported_by_model")]
#[test_case("/model fast=true fast=false" ; "duplicate_option")]
#[test_case("/model thinking=toggle" ; "thinking_toggle")]
fn portable_invalid_model_options_leave_session_options_unchanged(input: &str) {
    smol::block_on(async {
        let (mut srv, _, _, turns) = server_awaiting_answer();
        let coordinator = srv.session.as_ref().unwrap().coordinator().clone();
        let before = coordinator.read().options();
        dispatch_prompt(&mut srv, input, false, &RequestId::Number(3))
            .await
            .unwrap_err();
        assert_eq!(coordinator.read().options(), before);
        turns.assert_untouched();
        coordinator.close().await.unwrap();
    });
}

#[test]
fn portable_bare_model_returns_shared_usage_error() {
    let (mut srv, _, _, turns) = server_awaiting_answer();

    let error = smol::block_on(dispatch_prompt(
        &mut srv,
        "/model",
        false,
        &RequestId::Number(3),
    ))
    .unwrap_err();

    assert_eq!(error.code, AcpError::invalid_params().code);
    assert_eq!(
        error.message,
        format!(
            "command failed: {}",
            makima_agent::command::NONINTERACTIVE_MODEL_USAGE
        )
    );
    turns.assert_untouched();
}

#[test]
fn portable_local_builtin_rejects_non_text_content() {
    let (mut srv, _, _, turns) = server_awaiting_answer();

    let error = smol::block_on(dispatch_prompt(
        &mut srv,
        "/compact",
        true,
        &RequestId::Number(3),
    ))
    .unwrap_err();

    assert_eq!(error.code, AcpError::invalid_params().code);
    turns.assert_untouched();
}

#[test]
fn agent_turn_preserves_image_content() {
    let (mut srv, _, _, turns) = server_awaiting_answer();
    let registry = test_registry(&[makima_agent::command::CustomCommand {
        name: "review".into(),
        description: "review code".into(),
        content: "Review $ARGUMENTS".into(),
        scope: makima_agent::command::CommandScope::Project,
        accepts_args: true,
        argument_hint: None,
    }]);
    install_registry(&mut srv, registry);

    smol::block_on(dispatch_prompt(
        &mut srv,
        "/project:review src",
        true,
        &RequestId::Number(3),
    ))
    .unwrap();
    let asked = smol::block_on(turns.next());
    assert_eq!(text_of(&asked), "Review src");
    assert_eq!(images_of(&asked).len(), 1);
}

#[test]
fn custom_command_with_unsupported_content_has_exact_error() {
    let (mut srv, _, _, _) = server_awaiting_answer();
    let registry = test_registry(&[makima_agent::command::CustomCommand {
        name: "review".into(),
        description: "review code".into(),
        content: "Review $ARGUMENTS".into(),
        scope: makima_agent::command::CommandScope::Project,
        accepts_args: true,
        argument_hint: None,
    }]);
    install_registry(&mut srv, registry);
    let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
    let raw = serde_json::json!({
        "params": {
            "sessionId": session_id,
            "prompt": [
                { "type": "text", "text": "/project:review src" },
                { "type": "audio", "data": "aGVsbG8=", "mimeType": "audio/wav" }
            ]
        }
    });
    let error = smol::block_on(handle_prompt(&mut srv, &raw, &RequestId::Number(5))).unwrap_err();
    assert_eq!(error.code, AcpError::invalid_params().code);
    assert_eq!(
        error.data,
        Some(Value::String(UNSUPPORTED_CONTENT_BLOCK.to_owned()))
    );
}

struct CompletedCommand;

impl makima_commands::CommandBehavior for CompletedCommand {
    fn execute(
        &self,
        invocation: makima_commands::CommandInvocation,
    ) -> makima_commands::CommandFuture<Result<CommandOutcome, makima_commands::CommandError>> {
        let _ = invocation;
        Box::pin(async { Ok(CommandOutcome::Completed) })
    }
}

/// A command whose handler never returns.
struct StuckCommand;

impl makima_commands::CommandBehavior for StuckCommand {
    fn execute(
        &self,
        _: makima_commands::CommandInvocation,
    ) -> makima_commands::CommandFuture<Result<CommandOutcome, makima_commands::CommandError>> {
        Box::pin(std::future::pending())
    }
}

fn install_command(
    srv: &mut Server,
    name: &str,
    behavior: Arc<dyn makima_commands::CommandBehavior>,
) {
    let registry = test_registry(&[]);
    registry
        .create_producer(makima_commands::ProducerPrecedence::Plugin)
        .replace(vec![makima_commands::Registration {
            spec: makima_commands::CommandSpec {
                name: Arc::from(name),
                aliases: Arc::from([]),
                arguments: makima_commands::CommandArguments::Positional(Arc::from([])),
                docs: makima_commands::CommandDocs {
                    summary: Arc::from("a test command"),
                    argument_hint: None,
                },
                required_capabilities: TargetCapabilities::default(),
            },
            behavior,
            argument_completions: Vec::new(),
        }])
        .unwrap();
    install_registry(srv, registry);
}

/// The client is gone, so a prompt stuck behind its command's handler must
/// not keep the process alive.
#[test]
fn input_end_drops_a_stuck_dispatch_once_the_output_is_gone() {
    const STUCK_COMMAND: &str = "/stuck";
    const STUCK_PROMPT_ID: i64 = 43;
    const STILL_WAITING: &str = "the session did not end after its client was gone";
    smol::block_on(async {
        let (mut srv, _, out_rx, turns) = server_awaiting_answer();
        install_command(&mut srv, STUCK_COMMAND, Arc::new(StuckCommand));
        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        start_prompt(
            &mut srv,
            &prompt_request(&session_id, STUCK_COMMAND, false),
            &RequestId::Number(STUCK_PROMPT_ID),
        )
        .unwrap();
        let (output_open, output_closed) = flume::bounded::<()>(0);
        {
            let output_gone = async {
                let _ = output_closed.recv_async().await;
            };
            let mut finishing = Box::pin(finish(&mut srv, output_gone, None));
            assert!(
                poll_once(&mut finishing).await.is_none(),
                "input end must wait for the dispatch while the client reads"
            );
            drop(output_open);
            within(finishing, STILL_WAITING).await;
        }
        assert!(srv.session.is_none());
        turns.assert_untouched();
        assert_eq!(
            prompt_terminal(&out_rx, STUCK_PROMPT_ID).await["result"]["stopReason"],
            CANCELLED
        );
    });
}

#[derive(Clone, Copy)]
enum RunningWork {
    Turn,
    StuckDispatch,
}

/// A stop cancels what the client waits for instead of finishing it, whether
/// its input is still open or already ended, and closes the session.
#[test_case(RunningWork::Turn, true ; "turn_with_input_open")]
#[test_case(RunningWork::Turn, false ; "turn_after_input_end")]
#[test_case(RunningWork::StuckDispatch, true ; "stuck_dispatch")]
fn a_stop_answers_the_running_prompt_cancelled(running: RunningWork, input_open: bool) {
    const STUCK_COMMAND: &str = "/stuck";
    const RUNNING_PROMPT: &str = "running prompt";
    const PROMPT_ID: i64 = 44;
    const SERVED_WITHOUT_STOP: &str = "the server ended before the stop";
    const STILL_SERVING: &str = "the session did not close after a stop";
    smol::block_on(async {
        let (mut srv, _, out_rx, turns) = server_awaiting_answer();
        install_command(&mut srv, STUCK_COMMAND, Arc::new(StuckCommand));
        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        let id = RequestId::Number(PROMPT_ID);
        match running {
            RunningWork::Turn => {
                handle_prompt(
                    &mut srv,
                    &prompt_request(&session_id, RUNNING_PROMPT, false),
                    &id,
                )
                .await
                .unwrap();
                assert_eq!(turns.next_text().await, RUNNING_PROMPT);
            }
            RunningWork::StuckDispatch => {
                start_prompt(
                    &mut srv,
                    &prompt_request(&session_id, STUCK_COMMAND, false),
                    &id,
                )
                .unwrap();
            }
        }
        let params = test_params(
            spec_providers().model(&model_id(OFFLINE_SPEC)).unwrap(),
            PathBuf::from("/project"),
        );
        let (lines_tx, lines) = flume::unbounded::<String>();
        let _input = input_open.then_some(lines_tx);
        {
            let mut serving = Box::pin(serve_input(
                &mut srv,
                &lines,
                &params,
                smol::future::pending(),
            ));
            assert!(
                poll_once(&mut serving).await.is_none(),
                "{SERVED_WITHOUT_STOP}"
            );
            params.stop.request_for_test();
            within(serving, STILL_SERVING).await;
        }
        assert!(srv.session.is_none());
        assert_eq!(
            prompt_terminal(&out_rx, PROMPT_ID).await["result"]["stopReason"],
            CANCELLED
        );
    });
}

#[test]
fn completed_lua_slash_prompt_returns_without_agent_input() {
    let (mut srv, _, out_rx, turns) = server_awaiting_answer();
    install_command(&mut srv, "/lua-complete", Arc::new(CompletedCommand));

    smol::block_on(dispatch_prompt(
        &mut srv,
        "/lua-complete",
        false,
        &RequestId::Number(4),
    ))
    .unwrap();
    turns.assert_untouched();
    let response = out_rx.try_recv().unwrap();
    assert_eq!(response["result"]["stopReason"], "end_turn");
}

#[test]
fn bare_btw_is_rejected_by_registry() {
    smol::block_on(async {
        let mut server = BtwServer::open(None).await;
        let id = RequestId::Number(BTW_PROMPT_ID);
        let error = dispatch_prompt(&mut server.srv, "/btw", false, &id)
            .await
            .unwrap_err();
        assert_eq!(error.code, AcpError::invalid_params().code);
        assert_eq!(
            error.message,
            "invalid typed arguments for /btw: raw arguments are required"
        );
        server.turns.assert_untouched();
        close_session(&mut server.srv).await;
    });
}

#[test]
fn restored_cwd_overrides_client_cwd() {
    let restored = PathBuf::from("/restored/project");
    let client = PathBuf::from("/client/project");

    assert_eq!(
        effective_session_cwd(None, restored.to_str().unwrap(), &client),
        restored
    );
    assert_eq!(effective_session_cwd(None, "relative", &client), client);
}

/// A loaded session comes back in the mode and thinking it was saved
/// with, even when `always_thinking` says otherwise.
#[test_case(false; "v3")]
#[test_case(true; "v2")]
fn load_restores_saved_mode_and_thinking_over_config(legacy: bool) {
    smol::block_on(async {
        let tmp = TempDir::new().unwrap();
        configure_test_paths();
        let plan = tmp.path().join(SAVED_PLAN_FILE);
        std::fs::write(&plan, SAVED_PLAN_CONTENT).unwrap();
        let providers = test_providers(Arc::new(Mutex::new(vec![ModelInfo {
            supports_thinking: Some(true),
            ..ModelInfo::id_only(THINKING_MODEL_ID.into())
        }])));
        let thinking_model = ModelId::new(DISCOVERY_PROVIDER, THINKING_MODEL_ID);
        let mut session: Session<Message, TokenUsage, makima_agent::ToolOutput> =
            Session::new(thinking_model.clone(), &tmp.path().to_string_lossy());
        let original_root = AgentId::generate();
        session.bind_root_id(original_root).unwrap();
        session.replace_messages(vec![Message::user("planned".into())]);
        session.meta.thinking = Some(StoredThinking::Off);
        if !legacy {
            let mut definition = makima_agent::ModeDef::default_for(ModeId::Plan);
            definition.restrict_write_to = Some(plan.clone());
            session
                .resolve_legacy_mode(definition.stored_snapshot(&AgentMode::Plan(plan.clone())))
                .unwrap();
            let mut plans = PlanSlot::new();
            plans.insert(
                original_root,
                PlanEntry {
                    path: plan.clone(),
                    written: true,
                    approved: None,
                    staged_model: None,
                    model_picked: false,
                },
            );
            let seq = session
                .state()
                .iter()
                .map(|record| record.seq)
                .chain(session.agent_revisions().iter().map(|(seq, _)| *seq))
                .max()
                .unwrap_or_default()
                + 1;
            session.push_state(StoredStateRecord {
                seq,
                agent: None,
                generation: 0,
                change: StateChange::Plugin {
                    key: PLAN_STATE_KEY.into(),
                    version: PLAN_STATE_VERSION,
                    value: Some(serde_json::to_value(plans).unwrap()),
                },
            });
        }
        let storage = StateDir::from_path(tmp.path().to_path_buf());
        session.save(&storage).unwrap();
        if legacy {
            let store = storage.store().unwrap();
            let session_id = session.id.to_string();
            let mut records: Vec<Value> = store
                .load_all(&session_id)
                .unwrap()
                .iter()
                .map(|record| serde_json::from_str(&record.payload).unwrap())
                .collect();
            records.retain(|record| !matches!(record["t"].as_str(), Some("agent" | "state")));
            records[0]["v"] = Value::from(LEGACY_LOG_VERSION);
            let meta = records
                .iter_mut()
                .find(|record| record["t"] == "meta")
                .unwrap();
            meta["mode"] = Value::String("plan".into());
            meta["plan_path"] = Value::String(plan.to_string_lossy().into_owned());
            meta["plan_written"] = Value::Bool(true);
            meta["thinking"] = serde_json::to_value(StoredThinking::Off).unwrap();
            store.delete_session(&session_id, None).unwrap();
            let lease = store
                .claim(&session_id, std::process::id(), None)
                .unwrap()
                .unwrap();
            let head = NewSession {
                id: session_id,
                cwd: CwdKey::new(&session.cwd),
                parent_id: None,
                model: serde_json::to_string(&session.model).unwrap(),
                log_version: LEGACY_LOG_VERSION,
                created_at: session.created_at,
            };
            let records = records
                .iter()
                .map(|record| RecordIn {
                    kind: record["t"].as_str().unwrap().to_owned(),
                    payload: record.to_string(),
                })
                .collect();
            store.publish_session(&lease, head, 0, records).unwrap();
            store.release(&lease).unwrap();
        }
        let model = providers.model(&thinking_model).unwrap();
        assert_eq!(model.supports_thinking(), Some(true));
        let mut params = test_params(model, tmp.path().to_path_buf());
        params.providers = providers;
        params.defaults.thinking = Some(StoredThinking::Effort {
            level: Effort::High,
        });
        let (out_tx, _out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        let raw = serde_json::json!({
            "params": {
                "sessionId": session.id.to_string(),
                "cwd": tmp.path(),
                "mcpServers": []
            }
        });

        load_session(&mut srv, &raw, &params).await.unwrap();

        let root = srv.session.as_ref().unwrap().manager().root().unwrap();
        let config = root.actor().unwrap().effective_config().unwrap();
        assert_eq!(config.mode, AgentMode::Plan(plan.clone()));
        assert_eq!(config.thinking, makima_agent::ThinkingConfig::Off);
        let migrated: Session<Message, TokenUsage, makima_agent::ToolOutput> =
            Session::load(session.id, &storage).unwrap();
        let root_id = migrated.root_agent_id().unwrap();
        assert_eq!(root.id(), root_id);
        if !legacy {
            assert_eq!(root_id, original_root);
        }
        let state = migrated.latest_state().unwrap();
        let plans = makima_agent::plan_state::plan_entries(&state).unwrap();
        assert_eq!(plans[&root_id].path, plan);
        assert!(plans[&root_id].written);
        assert_eq!(std::fs::read_to_string(&plan).unwrap(), SAVED_PLAN_CONTENT);
        let stored = state.scopes[&Some(root_id)].config.as_ref().unwrap();
        assert_eq!(stored.mode.id, ModeId::Plan.key());
        assert_eq!(
            stored.mode.restrict_write_to.as_deref(),
            config.mode.plan_path()
        );
        assert_eq!(stored.thinking, Some(StoredThinking::Off));
        let mut journal_view = migrated.clone();
        srv.session
            .as_ref()
            .unwrap()
            .manager()
            .journal()
            .snapshot()
            .apply_to(&mut journal_view)
            .unwrap();
        let journal_state = journal_view.latest_state().unwrap();
        assert_eq!(
            journal_state.scopes[&Some(root_id)].config.as_ref(),
            Some(stored)
        );
        close_session(&mut srv).await;
        load_session(&mut srv, &raw, &params).await.unwrap();
        assert_eq!(
            srv.session.as_ref().unwrap().handle.root().clone().id(),
            root_id
        );
        let resumed =
            Session::<Message, TokenUsage, makima_agent::ToolOutput>::load(session.id, &storage)
                .unwrap();
        let resumed_plans =
            makima_agent::plan_state::plan_entries(&resumed.latest_state().unwrap()).unwrap();
        assert_eq!(resumed_plans[&root_id].path, plan);
        assert!(resumed_plans[&root_id].written);
        assert_eq!(std::fs::read_to_string(&plan).unwrap(), SAVED_PLAN_CONTENT);
        close_session(&mut srv).await;
    });
}

#[test]
fn failed_load_keeps_active_session_without_replaying_transcript() {
    smol::block_on(async {
        let tmp = TempDir::new().unwrap();
        let providers = spec_providers();
        let mut params = test_params(
            providers.model(&model_id(OFFLINE_SPEC)).unwrap(),
            tmp.path().to_path_buf(),
        );
        params.providers = providers;
        let mut candidate =
            StoredSession::new(model_id(OFFLINE_SPEC), &tmp.path().to_string_lossy());
        candidate.replace_messages(vec![Message::user(PARKED_THOUGHT.into())]);
        candidate.save(&params.storage).unwrap();
        let conflicting_coordinator = test_coordinator(candidate.id, OFFLINE_SPEC);
        let (out_tx, out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        new_session(
            &mut srv,
            &serde_json::json!({ "params": { "cwd": tmp.path(), "mcpServers": [] } }),
            &params,
        )
        .await
        .unwrap();
        let active = srv.session.as_ref().unwrap();
        let active_id = active.handle.session_id.to_string();
        let active_root = active.handle.root().clone();
        drop(out_rx.drain());
        let raw = serde_json::json!({
            "params": {
                "sessionId": candidate.id.to_string(),
                "cwd": tmp.path(),
                "mcpServers": []
            }
        });

        let error = load_session(&mut srv, &raw, &params).await.unwrap_err();
        assert_eq!(error.code, AcpError::internal_error().code);
        assert!(
            out_rx.is_empty(),
            "failed installation must not replay history"
        );
        let active = validate_session(&srv, &active_id).unwrap();
        assert!(active_root.is_live());
        assert_eq!(active.handle.root().clone().id(), active_root.id());
        handle_set_mode(
            &mut srv,
            &serde_json::json!({ "params": { "sessionId": active_id, "modeId": "plan" } }),
            &params,
        )
        .await
        .unwrap();
        assert!(
            session_lock::claim(&params.storage, &candidate.id)
                .unwrap()
                .is_some()
        );
        conflicting_coordinator.close().await.unwrap();
        close_session(&mut srv).await;
    });
}

#[test]
fn load_uses_explicit_model_over_folded_root_model_and_options() {
    smol::block_on(async {
        let tmp = TempDir::new().unwrap();
        let providers = spec_providers();
        let mut params = test_params(
            providers.model(&model_id(OFFLINE_SPEC)).unwrap(),
            tmp.path().to_path_buf(),
        );
        params.providers = providers;
        params.model_explicit = true;
        let mut seed = StoredSession::new(model_id(FAST_SPEC), &tmp.path().to_string_lossy());
        let root_id = AgentId::generate();
        seed.bind_root_id(root_id).unwrap();
        seed.meta
            .session_options
            .insert(MODEL_OPTION_ID.into(), FAST_SPEC.into());
        seed.resolve_legacy_mode(
            makima_agent::ModeDef::default_for(ModeId::Build).stored_snapshot(&AgentMode::Build),
        )
        .unwrap();
        seed.save(&params.storage).unwrap();
        let (out_tx, _out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::new(
                Arc::clone(&params.providers),
                Arc::clone(&params.model_policy),
            ),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        load_session(
            &mut srv,
            &serde_json::json!({ "params": { "sessionId": seed.id.to_string(), "cwd": tmp.path(), "mcpServers": [] } }),
            &params,
        )
        .await
        .unwrap();
        let active = srv.session.as_ref().unwrap();
        let root = active.handle.root().clone();
        assert_eq!(
            root.effective_config().unwrap().unwrap().model.id,
            model_id(OFFLINE_SPEC)
        );
        let saved = StoredSession::load(seed.id, &params.storage).unwrap();
        let view = saved.latest_state().unwrap();
        let config = view.scopes[&Some(root_id)].config.as_ref().unwrap();
        assert_eq!(config.model, model_id(OFFLINE_SPEC));
        assert_eq!(config.options.values[MODEL_OPTION_ID], OFFLINE_SPEC);
        close_session(&mut srv).await;
    });
}

#[test]
fn loading_a_long_session_releases_its_load_memory() {
    smol::block_on(async {
        let tmp = TempDir::new().unwrap();
        let providers = spec_providers();
        let mut params = test_params(
            providers.model(&model_id(OFFLINE_SPEC)).unwrap(),
            tmp.path().to_path_buf(),
        );
        params.providers = providers;
        let mut seed = StoredSession::new(model_id(OFFLINE_SPEC), &tmp.path().to_string_lossy());
        seed.push_message(Message::user("x".repeat(LONG_SESSION_BYTES)));
        seed.save(&params.storage).unwrap();
        let (out_tx, _out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::new(
                Arc::clone(&params.providers),
                Arc::clone(&params.model_policy),
            ),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        load_session(
            &mut srv,
            &serde_json::json!({ "params": { "sessionId": seed.id.to_string(), "cwd": tmp.path(), "mcpServers": [] } }),
            &params,
        )
        .await
        .unwrap();
        let handle = &srv.session.as_ref().unwrap().handle;
        assert_eq!(handle.opening_history().len(), 1);
        assert!(!handle.release_load_memory());
        close_session(&mut srv).await;
    });
}

/// The live session may hold the last readable copy of the conversation, so
/// it stays when the client loads it again and its log cannot be read.
#[test]
fn unreadable_log_keeps_the_live_session() {
    const UNKNOWN_CHANGE: &str = r#"{"t":"state","d":{"seq":9999,"agent":null,"generation":0,"change":{"kind":"from_later"}}}"#;
    smol::block_on(async {
        let tmp = TempDir::new().unwrap();
        let providers = spec_providers();
        let mut params = test_params(
            providers.model(&model_id(OFFLINE_SPEC)).unwrap(),
            tmp.path().to_path_buf(),
        );
        params.providers = providers;
        let mut seed = StoredSession::new(model_id(OFFLINE_SPEC), &tmp.path().to_string_lossy());
        seed.push_message(Message::user("kept".into()));
        seed.save(&params.storage).unwrap();
        let (out_tx, _out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::new(
                Arc::clone(&params.providers),
                Arc::clone(&params.model_policy),
            ),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        let request = serde_json::json!({ "params": { "sessionId": seed.id.to_string(), "cwd": tmp.path(), "mcpServers": [] } });
        load_session(&mut srv, &request, &params).await.unwrap();
        let journal = srv.session.as_ref().unwrap().handle.manager.journal();
        journal.flush().await.unwrap();
        let store = params.storage.store().unwrap();
        let id = seed.id.to_string();
        let lease = session_lock::held(&params.storage, &seed.id).unwrap();
        let head = store.journal_head(&id).unwrap().unwrap();
        let records = journal_records(UNKNOWN_CHANGE.as_bytes()).unwrap();
        store.append(&lease, &id, head.next_ord, records).unwrap();

        load_session(&mut srv, &request, &params).await.unwrap_err();
        assert!(srv.session.is_some());
        close_session(&mut srv).await;
    });
}

#[test]
fn a_saved_session_opens_on_a_refused_model_so_another_can_be_picked() {
    smol::block_on(async {
        let tmp = TempDir::new().unwrap();
        let providers = spawn_test_providers(Arc::new(EndTurnProvider));
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            tmp.path().to_path_buf(),
        );
        params.providers = providers;
        let mut seed = StoredSession::new(model_id(REFUSED_SPEC), &tmp.path().to_string_lossy());
        seed.save(&params.storage).unwrap();
        let (out_tx, out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::new(
                Arc::clone(&params.providers),
                Arc::clone(&params.model_policy),
            ),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        load_session(
            &mut srv,
            &serde_json::json!({ "params": { "sessionId": seed.id.to_string(), "cwd": tmp.path(), "mcpServers": [] } }),
            &params,
        )
        .await
        .unwrap();

        assert!(
            out_rx
                .drain()
                .any(|update| update.to_string().contains(REFUSAL)),
            "the client is told why the model cannot be used"
        );
        let session = srv.session.as_ref().unwrap();
        let root = session.handle.root().clone();
        let model = || root.effective_config().unwrap().unwrap().model.id.clone();
        assert_eq!(model(), model_id(REFUSED_SPEC));
        session
            .coordinator()
            .set_option(MODEL_OPTION_ID, SPAWN_TEST_SPEC)
            .await
            .unwrap();
        assert_eq!(model(), model_id(SPAWN_TEST_SPEC));
        close_session(&mut srv).await;
    });
}

#[test_case(false, FAST_SPEC; "saved_default")]
#[test_case(true, OFFLINE_SPEC; "explicit_model")]
fn next_new_session_starts_on_the_saved_defaults(explicit: bool, expected: &str) {
    configure_test_paths();
    smol::block_on(async {
        let tmp = TempDir::new().unwrap();
        let providers = spec_providers();
        let mut params = test_params(
            providers.model(&model_id(OFFLINE_SPEC)).unwrap(),
            tmp.path().to_path_buf(),
        );
        params.providers = providers;
        params.model_explicit = explicit;
        let (out_tx, _out_rx) = flume::unbounded();
        let mut srv = Server {
            out_tx,
            catalog: ModelCatalog::new(
                Arc::clone(&params.providers),
                Arc::clone(&params.model_policy),
            ),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        let request = serde_json::json!({
            "params": { "cwd": tmp.path(), "mcpServers": [] }
        });
        new_session(&mut srv, &request, &params).await.unwrap();
        let high = ThinkingConfig::Effort(Effort::High);
        srv.session
            .as_ref()
            .unwrap()
            .coordinator()
            .set_model(ModelSelectionPatch {
                model: model_id(FAST_SPEC).into(),
                settings: ModelSettingsPatch {
                    thinking: Some(high),
                    ..Default::default()
                },
            })
            .await
            .unwrap();
        new_session(&mut srv, &request, &params).await.unwrap();
        let config = srv
            .session
            .as_ref()
            .unwrap()
            .handle
            .root()
            .effective_config()
            .unwrap()
            .unwrap();
        assert_eq!(config.model.id, model_id(expected));
        assert_eq!(config.thinking, high);
        close_session(&mut srv).await;
    });
}

fn open_stored_session_for_test(
    storage: &StateDir,
    id: MakimaId,
) -> Result<StoredSession, AcpError> {
    let providers = spec_providers();
    let model = providers.model(&model_id(OFFLINE_SPEC)).unwrap();
    open_session(
        storage,
        SessionSource::Existing(id),
        OpenModel {
            startup: &model,
            explicit: false,
            providers: &providers,
            policy: &Default::default(),
        },
        None,
    )
    .map(|opening| opening.session)
    .map_err(|error| session_open_error(id, error))
}

#[test]
fn load_history_round_trips_stored_messages() {
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let messages = vec![
        Message::user("rename foo to bar".into()),
        Message {
            role: Role::Assistant,
            content: vec![MsgBlock::Text {
                text: "done".into(),
            }],
            display_text: None,
            ..Default::default()
        },
    ];
    let mut session: Session<Message, TokenUsage, makima_agent::ToolOutput> =
        Session::new(model_id(OFFLINE_SPEC), "/project");
    session.replace_messages(messages.clone());
    session.save(&dir).unwrap();

    let id: MakimaId = session.id;
    let history = open_stored_session_for_test(&dir, id).unwrap();
    assert_eq!(
        serde_json::to_value(history.history_snapshot().messages.as_ref()).unwrap(),
        serde_json::to_value(&messages).unwrap()
    );
}

#[test]
fn load_history_restores_folded_config_and_rules() {
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let mut session: Session<Message, TokenUsage, makima_agent::ToolOutput> =
        Session::new(model_id(OFFLINE_SPEC), "/project");
    session.meta.yolo = Some(true);
    session.meta.fast = true;
    session.meta.workflow = true;
    session
        .meta
        .session_options
        .insert("bash.auto_mode".into(), "enabled".into());
    session.bind_root_id(AgentId::generate()).unwrap();
    session
        .resolve_legacy_mode(
            makima_agent::ModeDef::default_for(ModeId::Build).stored_snapshot(&AgentMode::Build),
        )
        .unwrap();
    session.push_state(StoredStateRecord {
        seq: session
            .state()
            .iter()
            .map(|record| record.seq)
            .chain(session.agent_revisions().iter().map(|(seq, _)| *seq))
            .max()
            .unwrap_or_default()
            + 1,
        agent: None,
        generation: 0,
        change: StateChange::Rules {
            rules: Vec::new(),
            yolo: Some(true),
        },
    });
    session.save(&dir).unwrap();

    let restored = open_stored_session_for_test(&dir, session.id).unwrap();
    let state = restored.latest_state().unwrap();
    let config = state.scopes[&restored.root_agent_id()]
        .config
        .as_ref()
        .unwrap();
    assert_eq!(state.scopes[&None].yolo, Some(true));
    assert!(config.fast);
    assert!(config.workflow);
    assert_eq!(
        config
            .options
            .values
            .get("bash.auto_mode")
            .map(String::as_str),
        Some("enabled")
    );
    assert!(restored.meta.yolo.is_none());
    assert!(restored.meta.session_options.is_empty());
}

#[test]
fn load_missing_session_is_resource_not_found() {
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let err = open_stored_session_for_test(&dir, MakimaId::generate())
        .err()
        .unwrap();
    assert_eq!(err.code, AcpError::resource_not_found(None).code);
}

#[test]
fn load_rejects_session_open_elsewhere() {
    const FAKE_PID: u32 = u32::MAX - 1;
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let mut session: Session<Message, TokenUsage, makima_agent::ToolOutput> =
        Session::new(model_id(OFFLINE_SPEC), "/project");
    session.replace_messages(vec![Message::user("hi".into())]);
    session.save(&dir).unwrap();
    let id = session.id;

    let store = dir.store().unwrap();
    let lease = store
        .claim(&id.to_string(), FAKE_PID, None)
        .unwrap()
        .unwrap();
    let err = open_stored_session_for_test(&dir, id).err().unwrap();
    assert_eq!(err.code, AcpError::internal_error().code);
    assert_eq!(
        err.data,
        Some(Value::String(session_lock::OPEN_ELSEWHERE_MSG.to_owned()))
    );

    store.release(&lease).unwrap();
    assert!(open_stored_session_for_test(&dir, id).is_ok());
}

#[test]
fn converts_injected_mcp_servers() {
    let raw = serde_json::json!({
        "params": {
            "sessionId": MakimaId::generate().to_string(),
            "cwd": "/project",
            "mcpServers": [
                {
                    "type": "http",
                    "name": "kan.dev/mcp",
                    "url": "http://127.0.0.1:41012",
                    "headers": [{ "name": "Authorization", "value": "Bearer abc" }]
                },
                {
                    "name": "local",
                    "command": "/usr/bin/mcp",
                    "args": ["--stdio"],
                    "env": [{ "name": "TOKEN", "value": "t" }]
                },
                {
                    "type": "sse",
                    "name": "legacy",
                    "url": "http://127.0.0.1:41013",
                    "headers": []
                }
            ]
        }
    });

    let req: LoadSessionRequest = parse_params(&raw).unwrap();
    let servers = injected_servers(&req.mcp_servers);
    assert_eq!(servers.len(), 2, "sse is dropped, not converted");

    let (name, RawTransport::Http(http)) = &servers[0] else {
        panic!("expected http transport");
    };
    assert_eq!(name, "kan-dev-mcp", "wire names are coerced to valid ones");
    assert_eq!(http.url, "http://127.0.0.1:41012");
    assert_eq!(
        http.headers.get("Authorization").map(String::as_str),
        Some("Bearer abc")
    );

    let (name, RawTransport::Stdio(stdio)) = &servers[1] else {
        panic!("expected stdio transport");
    };
    assert_eq!(name, "local");
    assert_eq!(stdio.command, ["/usr/bin/mcp", "--stdio"]);
    assert_eq!(
        stdio.environment.get("TOKEN").map(String::as_str),
        Some("t")
    );
}

#[test]
fn provider_auth_failure_returns_auth_required_for_its_prompt() {
    const NEW_ID: i64 = 40;
    const PROMPT_ID: i64 = 41;
    const PROMPT: &str = "prompt needing credentials";

    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let cwd = directory.path();
        let (requests, received) = flume::unbounded();
        let (release, permits) = flume::unbounded();
        let providers = spawn_test_providers(Arc::new(ParkedProvider {
            requests,
            release: permits,
            temporary_release: None,
        }));
        let mut params = test_params(
            providers.model(&model_id(SPAWN_TEST_SPEC)).unwrap(),
            cwd.into(),
        );
        params.providers = providers;
        let (out_tx, out_rx) = flume::unbounded();
        let mut server = Server {
            out_tx,
            catalog: ModelCatalog::default(),
            session: None,
            elicitation: false,
            supports_boolean: false,
            lua_event_handle: params.lua_event_handle.clone(),
            dispatch: None,
        };
        within(
            handle_request(
                &mut server,
                "session/new",
                RequestId::Number(NEW_ID),
                &serde_json::json!({ "params": { "cwd": cwd, "mcpServers": [] } }),
                &params,
            ),
            "ACP session/new did not return",
        )
        .await;
        let response = prompt_terminal(&out_rx, NEW_ID).await;
        assert!(response.get("result").is_some(), "{response}");
        let root = server.session.as_ref().unwrap().handle.root().clone();
        let turns = RootTurns {
            actor: root.actor().unwrap(),
            requests: received,
            release,
            compaction: None,
            storage: None,
        };
        within(
            dispatch_prompt(&mut server, PROMPT, false, &RequestId::Number(PROMPT_ID)),
            "ACP did not admit the prompt",
        )
        .await
        .unwrap();
        assert_eq!(turns.next_text().await, PROMPT);
        turns.reject_auth();
        assert_auth_failure(&turns.latest()).await;

        let response = prompt_terminal(&out_rx, PROMPT_ID).await;
        assert_eq!(
            response["error"]["code"],
            i32::from(AcpError::auth_required().code)
        );
        assert_eq!(response["error"]["data"], AUTH_FAILED_MSG, "{response}");
        let pending = &server.session.as_ref().unwrap().pending;
        assert!(pending.lock().unwrap().operation.is_none());
        close_session(&mut server).await;
    });
}

#[test_case(Value::from(ANSWERED_ID), true ; "a_numeric_id_answers_the_ask")]
#[test_case(Value::from(ANSWERED_ID.to_string()), true ; "a_string_id_answers_the_same_ask")]
#[test_case(Value::from("not-an-id"), false ; "an_id_matching_no_ask_answers_nothing")]
fn a_response_is_delivered_whatever_shape_its_id_has(id: Value, delivered: bool) {
    let (srv, answer_rx, ..) = server_awaiting_answer();

    handle_incoming_response(
        &srv,
        &serde_json::json!({
            "id": id,
            "result": { "outcome": { "outcome": "selected", "optionId": "allow_once" } },
        }),
    );

    let answered = PermissionAnswer::AllowOnce.encode();
    assert_eq!(answer_rx.try_recv().ok(), delivered.then_some(answered));
    assert_eq!(
        srv.session
            .as_ref()
            .unwrap()
            .pending
            .lock()
            .unwrap()
            .permissions
            .contains_key(&ANSWERED_ID),
        !delivered,
        "only the ask that was answered is retired"
    );
}

#[test]
fn permission_request_carries_file_context_and_diff() {
    smol::block_on(async {
        let (mut srv, _, out_rx, turns) = server_awaiting_answer();
        let (event_tx, event_rx) = flume::unbounded::<Envelope>();
        let session = srv.session.as_ref().unwrap();
        let answer = session.answers().register(session.command_root.target.id());
        start_event_pump(
            &test_event_source(event_rx),
            session.handle.session_id.clone(),
            srv.out_tx.clone(),
            Arc::clone(&session.pending),
            false,
            session.answers().clone(),
            session.coordinator().read(),
            CallUpdates::default(),
            PUMP_TRUSTED,
            None,
        )
        .detach();
        let session_id = session.handle.session_id.to_string();

        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, "first", false),
            &RequestId::Number(41),
        )
        .await
        .unwrap();
        turns.next().await;

        event_tx
            .send_async(Envelope {
                event: AgentEvent::PermissionRequest {
                    call: "call_write".into(),
                    ask: answer.key(),
                    tool: makima_config::ToolKey::Native(Arc::from("write")),
                    scopes: vec!["/project/file.txt".to_string()],
                    called: "write".into(),
                    input: Arc::new(serde_json::json!({
                        "path": "/project/file.txt",
                        "content": "new text",
                    })),
                },
                subagent: None,
                identity: None,
            })
            .await
            .unwrap();

        let request = loop {
            let msg = out_rx.recv_async().await.unwrap();
            if msg.get("method") == Some(&Value::String("session/request_permission".into())) {
                break msg;
            }
        };
        let call = &request["params"]["toolCall"];
        assert_eq!(call["rawInput"]["content"], "new text");
    });
}

/// A request that nobody needs an answer to is cancelled. The call of a subagent
/// ends with it, since the client hears nothing else of it.
#[test_case::test_case(false ; "root")]
#[test_case::test_case(true ; "subagent")]
fn a_withdrawn_permission_request_is_cancelled(from_subagent: bool) {
    const CALL: &str = "call_bash";
    smol::block_on(async {
        let (srv, _, out_rx, _turns) = server_awaiting_answer();
        let (event_tx, event_rx) = flume::unbounded::<Envelope>();
        let session = srv.session.as_ref().unwrap();
        let answer = session.answers().register(session.command_root.target.id());
        start_event_pump(
            &test_event_source(event_rx),
            session.handle.session_id.clone(),
            srv.out_tx.clone(),
            Arc::clone(&session.pending),
            false,
            session.answers().clone(),
            session.coordinator().read(),
            CallUpdates::default(),
            PUMP_TRUSTED,
            None,
        )
        .detach();
        let withdrawn = || AgentEvent::PermissionWithdrawn {
            call: CALL.into(),
            ask: answer.key(),
        };
        let asked = AgentEvent::PermissionRequest {
            call: CALL.into(),
            ask: answer.key(),
            tool: ToolKey::native(CALL),
            scopes: Vec::new(),
            called: CALL.into(),
            input: Arc::default(),
        };
        let delta = AgentEvent::TextDelta { text: CALL.into() };
        // The second one is about a request that is gone already.
        for event in [asked, withdrawn(), withdrawn(), delta] {
            let envelope = if from_subagent {
                subagent_activity(event)
            } else {
                Envelope {
                    event,
                    subagent: None,
                    identity: None,
                }
            };
            event_tx.send(envelope).unwrap();
        }
        let next = || within(out_rx.recv_async(), "missing message");
        let request = next().await.unwrap();
        assert_eq!(request["method"], "session/request_permission");
        let cancel = next().await.unwrap();
        assert_eq!(cancel["method"], "$/cancel_request");
        assert_eq!(cancel["params"]["requestId"], request["id"]);
        if from_subagent {
            let ended = next().await.unwrap();
            assert_eq!(ended["params"]["update"]["toolCallId"], CALL);
            assert_eq!(ended["params"]["update"]["status"], "failed");
        } else {
            let text = next().await.unwrap();
            assert_eq!(text["params"]["update"]["content"]["text"], CALL);
        }
        let id = request["id"].as_i64().unwrap();
        let pending = session.pending.lock_unpoisoned();
        assert!(!pending.permissions.contains_key(&id));
    });
}

/// Refuses every write, as a pipe does once the client stopped reading.
struct ClosedOutput;

impl Write for ClosedOutput {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::ErrorKind::BrokenPipe.into())
    }
}

/// The writer ends while messages can still come and loses the client, which
/// stops the server on every system instead of serving nobody.
#[test]
fn the_writer_ends_once_the_client_stops_reading() {
    let (out_tx, out_rx) = flume::unbounded();
    out_tx.send(Value::Null).unwrap();
    let stop = StopRequest::default();
    let output_closed = spawn_writer(out_rx, ClosedOutput, stop.clone()).unwrap();
    smol::block_on(within(output_ended(&output_closed), WRITER_OUTLIVED_OUTPUT));
    assert!(stop.is_requested());
    assert!(stop.is_client_gone());
}

/// Blocks every write until the test lets it fail, as a full pipe does while
/// the client reads nothing.
struct BlockedOutput(Receiver<()>);

impl Write for BlockedOutput {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        let _ = self.0.recv();
        Err(std::io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A client that stopped reading holds a write forever, and a stop still
/// closes the session and gives up on the output after its limit.
#[test]
fn a_stop_closes_the_session_while_a_write_blocks() {
    const RUNNING_PROMPT: &str = "running prompt";
    const PROMPT_ID: i64 = 45;
    const STILL_SERVING: &str = "the session did not close while a write blocked";
    const STILL_FLUSHING: &str = "the stop waited for a blocked write";
    let (mut srv, _, out_rx, turns) = server_awaiting_answer();
    let (_unblock, blocked) = flume::bounded::<()>(0);
    let output_closed =
        spawn_writer(out_rx, BlockedOutput(blocked), StopRequest::default()).unwrap();
    smol::block_on(async {
        let session_id = srv.session.as_ref().unwrap().handle.session_id.to_string();
        handle_prompt(
            &mut srv,
            &prompt_request(&session_id, RUNNING_PROMPT, false),
            &RequestId::Number(PROMPT_ID),
        )
        .await
        .unwrap();
        assert_eq!(turns.next_text().await, RUNNING_PROMPT);
        let params = test_params(
            spec_providers().model(&model_id(OFFLINE_SPEC)).unwrap(),
            PathBuf::from("/project"),
        );
        let (_lines_tx, lines) = flume::unbounded::<String>();
        params.stop.request_for_test();
        within(
            serve_input(&mut srv, &lines, &params, output_ended(&output_closed)),
            STILL_SERVING,
        )
        .await;
        assert!(srv.session.is_none());
        within(output_flushed(&output_closed, &params.stop), STILL_FLUSHING).await;
    });
}
