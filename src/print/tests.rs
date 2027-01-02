use super::*;
use crate::BUNDLE;
use flume::{Receiver, Sender};
use makima_agent::command;
use makima_agent::session::coordinator::SessionCoordinatorHandle;
use makima_agent::test_util::{HANG_GUARD, TINY_PNG};
use makima_agent::{
    ActorLifecycle, ActorStatus, AgentError, AgentId, AgentManagerHandle, GraphLifecycle, MovedBy,
    SubagentInfo, ToolOutput, TurnCancellationReason, TurnFailure, TurnId, TurnOutcome,
    manager::AgentResidency,
    tools::{
        DescriptionContext, ExecFuture, HeaderFuture, HeaderResult, ParseError, Tool, ToolAudience,
        ToolContext, ToolInvocation, ToolRegistry, ToolSource, local_tool,
        offload::{OffloadBackend, OffloadError, OffloadStore},
    },
};
use makima_commands::{
    CommandError, CommandFuture, FrontendFeedback, TargetCapabilities, TargetCapability,
};
use makima_config::ProjectConfig;
use makima_lua::PluginHost;
use makima_lua::test_support::{EventHandleTestExt, PluginHostTestExt};
use makima_providers::ModelId;
use makima_providers::ModelTiers;
use makima_providers::PreparedProvider;
use makima_providers::ProviderRegistry;
use makima_providers::model::Model;
use makima_providers::{
    ContentBlock, FastSupport, Invocation, Message, ModelInfo, ModelSettings, ProviderEvent,
    RequestDelivery, Role, StopReason, StreamResponse, TokenUsage,
    login::AuthState,
    provider::{BoxFuture, Provider},
    test_util::{FakeAuth, unchecked_registry},
};
use makima_storage::sessions::{SESSIONS_DIR, offload_dir};
use serde_json::json;
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use test_case::test_case;

const PRINT_MODEL: &str = "anthropic/claude-opus-4-8";
const PRINT_RUNNER_AUTOCMD: &str = "PrintRunnerAutocmd";
const RUNNER_DISPATCHED: &str = "true|nil";
const MODE_AUTOCMD: &str = "PrintModeAutocmd";
const MODES_SET: &str = "plan|build";
const OUTPUT_ERROR: &str = "print output failed";
const ROOT_RESPONSE: &str = "root response";
const PRINT_NESTED_TOOL: &str = "print_nested_task";
const PRINT_PROMPT: &str = "print request";
const PRINT_RESPONSE: &str = "done";
const BACKGROUND_TOOL: &str = "print_background";
const BACKGROUND_STOP: &str = "call_stop";
const BACKGROUND_OUTPUT: &str = "output of the background call";
const BACKGROUND_STOPPED: &str = "the background call was stopped";
const FIRST_CALL: &str = "call_first";
const SECOND_CALL: &str = "call_second";
const FIRST_REPLY: &str = "the call runs";
const LAST_REPLY: &str = "the call ended";
const PRINT_SETTLEMENT_TIMEOUT: &str = "print turn did not settle";
const CHILD_PROMPT: &str = "print child request";
const GRANDCHILD_PROMPT: &str = "print grandchild request";
const CHILD_RESPONSE: &str = "print child response";
const GRANDCHILD_RESPONSE: &str = "print grandchild response";
const COMMAND_CHILD_PROMPT: &str = "print command child request";
/// Re-preparing needs a constructible native provider.
const DISCOVERY_PROVIDER: &str = "print-discovery";
const DISCOVERY_MODEL_ID: &str = "print-discovery-root";
const DISCOVERED_WINDOW: u32 = 777_000;
const STUCK_PROVIDER: &str = "print-stuck";
const MODELS_COMMAND: &str = "/print_models";

fn print_model() -> ModelId {
    ModelId::parse(PRINT_MODEL).unwrap()
}

/// The provider of [`PRINT_MODEL`], which supports fast mode.
fn print_providers() -> Arc<ProviderRegistry> {
    let model = print_model();
    Arc::new(makima_providers::test_util::offline_registry(vec![(
        &*model.provider,
        vec![makima_providers::ModelInfo {
            supports_fast: Some(FastSupport::Supported),
            supports_thinking: Some(true),
            ..makima_providers::ModelInfo::id_only(model.id.to_string())
        }],
    )]))
}

#[test_case("completed"; "completed")]
#[test_case("failed"; "failed")]
#[test_case("cancelled"; "cancelled")]
fn subagent_outcomes_preserve_print_state_until_root_outcome(status: &str) {
    let child_id = AgentId::generate();
    let turn_id = TurnId::generate();
    let child_usage = TokenUsage {
        input: 10,
        output: 20,
        ..Default::default()
    };
    let outcome = match status {
        "completed" => {
            TurnOutcome::completed(child_id, turn_id, child_usage, 2, DoneReason::MaxTurns)
        }
        "failed" => TurnOutcome::failed(
            child_id,
            turn_id,
            child_usage,
            2,
            TurnFailure::from_agent_error(&AgentError::Config {
                message: OUTPUT_ERROR.into(),
            }),
        ),
        "cancelled" => TurnOutcome::cancelled(
            child_id,
            turn_id,
            child_usage,
            2,
            TurnCancellationReason::User,
        ),
        _ => unreachable!(),
    };
    let envelope = Envelope {
        event: AgentEvent::TurnOutcome(outcome),
        subagent: Some(SubagentInfo {
            agent_id: child_id,
            parent_agent_id: None,
            parent_tool_use_id: String::new(),
            name: String::new(),
            prompt: None,
            model: None,
            opts: None,
        }),
        identity: None,
    };
    let mut state = PrintTurnState {
        result_text: ROOT_RESPONSE.into(),
        ..Default::default()
    };
    assert!(!state.accept_outcome(&envelope));
    assert_eq!(state.result_text, ROOT_RESPONSE);
    assert!(!state.is_error);
    assert_eq!(state.num_turns, 0);
    assert_eq!(state.usage, TokenUsage::default());
    assert_eq!(state.stop_reason, None);

    let root_usage = TokenUsage {
        input: 30,
        output: 40,
        ..Default::default()
    };
    assert!(state.accept_outcome(&Envelope {
        event: AgentEvent::TurnOutcome(TurnOutcome::completed(
            AgentId::generate(),
            TurnId::generate(),
            root_usage,
            3,
            DoneReason::EndTurn,
        )),
        subagent: None,
        identity: None,
    }));
    assert_eq!(state.result_text, ROOT_RESPONSE);
    assert!(!state.is_error);
    assert_eq!(state.num_turns, 3);
    assert_eq!(state.usage, root_usage);
    assert_eq!(state.stop_reason, Some(DoneReason::EndTurn));
}

struct GatedRemoval {
    persistence: Option<(Sender<()>, Receiver<()>)>,
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
    removed: Arc<AtomicBool>,
}

impl OffloadBackend for GatedRemoval {
    fn create_new(&self, _: &str, _: &[u8]) -> io::Result<bool> {
        if let Some((entered, release)) = &self.persistence {
            entered.send(()).unwrap();
            release.recv().unwrap();
        }
        Ok(true)
    }

    fn total_bytes(&self) -> io::Result<u64> {
        Ok(0)
    }

    fn remove_all(&self) -> io::Result<()> {
        self.entered.send(()).unwrap();
        self.release.recv_timeout(HANG_GUARD).unwrap();
        self.removed.store(true, Ordering::Release);
        Ok(())
    }

    fn path(&self, name: &str) -> PathBuf {
        PathBuf::from("/print-offload-test").join(name)
    }
}

struct ReleaseRemoval(flume::Sender<()>);

impl Drop for ReleaseRemoval {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

struct FailingOutput;

impl Write for FailingOutput {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::Error::other(OUTPUT_ERROR))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn print_cancellation_returns_with_persistence_still_gated() {
    let (writing, writing_rx) = flume::bounded(1);
    let (release_write, write_gate) = flume::bounded(1);
    let release_write = ReleaseRemoval(release_write);
    let (removing, removing_rx) = flume::bounded(1);
    let (release_remove, remove_gate) = flume::bounded(1);
    let release_remove = ReleaseRemoval(release_remove);
    let removed = Arc::new(AtomicBool::new(false));
    let store = Arc::new(OffloadStore::new(Box::new(GatedRemoval {
        persistence: Some((writing, write_gate)),
        entered: removing,
        release: remove_gate,
        removed: Arc::clone(&removed),
    })));
    let writer_store = Arc::clone(&store);
    let writer = std::thread::spawn(move || writer_store.put("pending output"));
    writing_rx.recv_timeout(HANG_GUARD).unwrap();
    let cleanup = OffloadCleanup::new(Arc::clone(&store));
    let observer = cleanup.clone();
    let task = smol::spawn(std::future::pending::<()>());
    let (completed, returned) = flume::bounded(1);
    let thread = std::thread::spawn(move || {
        let result = run_and_settle(
            task,
            Some(cleanup),
            &StopRequest::default(),
            async |_| {},
            || {
                FailingOutput.write_all(b"result")?;
                Ok(())
            },
        );
        completed.send(()).unwrap();
        result
    });
    returned.recv_timeout(HANG_GUARD).unwrap();
    let result = thread.join().unwrap();
    assert_eq!(result.unwrap_err().to_string(), OUTPUT_ERROR);
    assert!(matches!(
        store.put("late output"),
        Err(OffloadError::Closed)
    ));
    assert!(removing_rx.try_recv().is_err());
    assert!(!removed.load(Ordering::Acquire));
    drop(release_write);
    writer.join().unwrap().unwrap();
    removing_rx.recv_timeout(HANG_GUARD).unwrap();
    drop(release_remove);
    smol::block_on(observer.wait()).unwrap();
    assert!(removed.load(Ordering::Acquire));
}

const PRINT_RESULT_FIELDS: &[&str] = &[
    "type",
    "subtype",
    "is_error",
    "num_turns",
    "result",
    "stop_reason",
    "session_id",
    "total_cost_usd",
    "usage",
    "duration_ms",
];
const INIT_EVENT_FIELDS: &[&str] = &["type", "subtype", "cwd", "session_id", "tools", "model"];
const RETRY_EVENT_FIELDS: &[&str] = &[
    "type",
    "subtype",
    "attempt",
    "retry_delay_ms",
    "error",
    "session_id",
];

fn print_params(cwd: &Path, state_dir: Option<PathBuf>) -> InteractiveParams {
    InteractiveParams {
        state_dir,
        ..InteractiveParams::new(
            Model::from_id(print_model()),
            print_providers(),
            Arc::default(),
            EventHandle::disconnected_for_test().mode_registry(),
            ProjectConfig::for_project(cwd),
            cwd.to_path_buf(),
        )
    }
}

fn provided(provider: Arc<dyn Provider>) -> ProviderPreparation {
    Box::new(move |model| Box::pin(async move { Ok(PreparedProvider { model, provider }) }))
}

/// Starts a print session on {provider} and admits {message}.
fn spawn_started(
    params: InteractiveParams,
    message: &str,
    provider: Arc<dyn Provider>,
) -> PrintSession {
    let session = start_print_session(
        params,
        provided(provider),
        Default::default(),
        &EventHandle::disconnected_for_test(),
        &CommandRegistry::new(),
        |_, _| Discovery::idle(),
    )
    .unwrap();
    smol::block_on(session.handle.input_tx.admit(input(message))).unwrap();
    session
}

fn assert_print_graph_settled(manager: &AgentManagerHandle) {
    let graph = manager.snapshot();
    assert!(!graph.is_empty());
    assert!(!manager.journal().is_persistent());
    for node in graph {
        assert!(matches!(
            node.graph_lifecycle,
            GraphLifecycle::Closed | GraphLifecycle::Dormant
        ));
        assert_eq!(node.residency, AgentResidency::Dormant);
        assert!(manager.runner_finished(node.agent_id).unwrap());
        let retained = manager.lookup(node.agent_id).unwrap();
        assert!(!retained.is_live());
        assert!(retained.validate_live().is_err());
        assert!(retained.actor().is_err());
        assert!(retained.effective_config().is_err());
        if let Some(actor) = node.actor {
            assert!(matches!(
                actor.lifecycle,
                ActorLifecycle::Closed | ActorLifecycle::Shutdown
            ));
            assert_eq!(actor.status, ActorStatus::Idle);
            assert_eq!(actor.active_turn, None);
            assert_eq!(actor.queued, 0);
        }
    }
}

fn files_under(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .flat_map(|entry| {
            let path = entry.path();
            if path.is_dir() {
                files_under(&path)
            } else {
                vec![path]
            }
        })
        .collect()
}

fn input(message: &str) -> AgentInput {
    AgentInput {
        message: message.into(),
        images: Vec::new(),
        preamble: Vec::new(),
        prompt: None,
        resend: None,
    }
}

struct RecordingPrintProvider {
    requests: Sender<(String, String, bool)>,
    nested: Option<(Sender<()>, Receiver<()>)>,
}

impl makima_providers::provider::Provider for RecordingPrintProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [makima_providers::Message],
        system: &'a str,
        _: &'a Value,
        events: &'a flume::Sender<makima_providers::ProviderEvent>,
        options: makima_providers::ModelSettings,
        _: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_agent::AgentError>,
    > {
        Box::pin(async move {
            self.requests
                .send((model.id.to_string(), system.to_owned(), options.fast))
                .unwrap();
            let mut content = ContentBlock::Text {
                text: PRINT_RESPONSE.into(),
            };
            let mut stop_reason = StopReason::EndTurn;
            assert!(messages.iter().flat_map(|message| &message.content).any(|block| {
                matches!(block, ContentBlock::Text { text } if [PRINT_PROMPT, CHILD_PROMPT, GRANDCHILD_PROMPT, COMMAND_CHILD_PROMPT].contains(&text.as_str()))
            }));
            let command_child = messages.iter().flat_map(|message| &message.content).any(|block| {
                matches!(block, ContentBlock::Text { text } if text == COMMAND_CHILD_PROMPT)
            });
            if let Some((entered, release)) = &self.nested
                && !command_child
            {
                let prompt = messages
                    .iter()
                    .flat_map(|message| &message.content)
                    .find_map(|block| match block {
                        ContentBlock::Text { text }
                            if [PRINT_PROMPT, CHILD_PROMPT, GRANDCHILD_PROMPT]
                                .contains(&text.as_str()) =>
                        {
                            Some(text.as_str())
                        }
                        _ => None,
                    })
                    .unwrap();
                let joined = messages
                    .iter()
                    .flat_map(|message| &message.content)
                    .find_map(|block| match block {
                        ContentBlock::ToolResult {
                            content, is_error, ..
                        } => {
                            assert!(!is_error, "nested task failed: {content}");
                            Some(content.as_str())
                        }
                        _ => None,
                    });
                let text = if prompt == GRANDCHILD_PROMPT {
                    entered.send_async(()).await.unwrap();
                    release.recv_async().await.unwrap();
                    GRANDCHILD_RESPONSE
                } else if let Some(joined) = joined {
                    let expected = if prompt == CHILD_PROMPT {
                        GRANDCHILD_RESPONSE
                    } else {
                        CHILD_RESPONSE
                    };
                    assert!(joined.contains(expected), "missing joined text: {joined}");
                    if prompt == CHILD_PROMPT {
                        CHILD_RESPONSE
                    } else {
                        ROOT_RESPONSE
                    }
                } else {
                    content = ContentBlock::ToolUse {
                        id: PRINT_NESTED_TOOL.into(),
                        name: PRINT_NESTED_TOOL.into(),
                        input: serde_json::json!({ "child": prompt == CHILD_PROMPT }),
                        thought_signature: None,
                    };
                    stop_reason = StopReason::ToolUse;
                    ""
                };
                if stop_reason == StopReason::EndTurn {
                    content = ContentBlock::Text { text: text.into() };
                }
            }
            if let ContentBlock::Text { text } = &content {
                events
                    .send(ProviderEvent::TextDelta { text: text.clone() })
                    .unwrap();
            }
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![content],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(stop_reason),
            })
        })
    }
}

struct SettlementTool {
    name: &'static str,
    executed: Sender<()>,
}

impl Tool for SettlementTool {
    fn name(&self) -> &str {
        self.name
    }

    fn description(&self, _: &DescriptionContext) -> Cow<'_, str> {
        self.name.into()
    }

    fn schema(&self) -> Value {
        serde_json::json!({ "type": "object", "properties": {} })
    }

    fn parse(&self, _: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(Self {
            name: self.name,
            executed: self.executed.clone(),
        }))
    }
}

impl ToolInvocation for SettlementTool {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain(self.name.into()))
    }

    fn execute<'a>(self: Box<Self>, _: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async move {
            self.executed.send(()).unwrap();
            Ok(ToolOutput::Plain(String::new().into())).into()
        })
    }
}

struct GatedToolProvider {
    name: &'static str,
    polled: Sender<()>,
    release: Receiver<()>,
}

impl Provider for GatedToolProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            self.polled.send_async(()).await.unwrap();
            self.release.recv_async().await.unwrap();
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::ToolUse {
                        id: self.name.into(),
                        name: self.name.into(),
                        input: serde_json::json!({}),
                        thought_signature: None,
                    }],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(StopReason::ToolUse),
            })
        })
    }
}

#[test_case(false; "output_error")]
#[test_case(true; "body_panic")]
fn print_failure_cancels_pending_headless_before_next_tool(panic: bool) {
    let name = if panic {
        "print_settle_body_panic"
    } else {
        "print_settle_output_error"
    };
    let (executed, execution) = flume::bounded(1);
    ToolRegistry::global()
        .register(
            Arc::new(SettlementTool { name, executed }),
            ToolSource::Lua {
                plugin: name.into(),
            },
        )
        .unwrap();
    let (polled, polling) = flume::bounded(1);
    let (release, gate) = flume::bounded(1);
    let mut params = print_params(&std::env::temp_dir(), None);
    params.permissions_config.yolo = true;
    let session = spawn_started(
        params,
        name,
        Arc::new(GatedToolProvider {
            name,
            polled,
            release: gate,
        }),
    );
    polling.recv_timeout(HANG_GUARD).unwrap();
    let manager = session.handle.manager.clone();
    let root = session.handle.root().clone();
    let actor = root.actor().unwrap();
    let session_id = session.handle.session_id.id();
    let result = catch_unwind(AssertUnwindSafe(|| {
        with_print_session(session, &StopRequest::default(), |_| {
            if panic {
                std::panic::panic_any(OUTPUT_ERROR);
            }
            FailingOutput.write_all(b"result")?;
            Ok(())
        })
    }));
    if panic {
        assert_eq!(
            result.unwrap_err().downcast_ref::<&str>(),
            Some(&OUTPUT_ERROR)
        );
    } else {
        assert_eq!(result.unwrap().unwrap_err().to_string(), OUTPUT_ERROR);
    }
    assert_print_graph_settled(&manager);
    assert_eq!(manager.snapshot().len(), 1);
    assert_eq!(manager.snapshot()[0].agent_id, root.id());
    assert!(actor.snapshot().latest.is_none());
    assert!(
        manager.journal().snapshot().fold().unwrap().scopes[&Some(root.id())]
            .results
            .is_empty()
    );
    assert!(SessionCoordinatorHandle::resolve(session_id).is_err());
    let _ = release.send(());
    assert!(execution.try_recv().is_err());
}

enum Reply {
    /// Calls the background tool with each id.
    Calls(&'static [&'static str]),
    /// Stops a background call once the gate opens.
    Stop(&'static str, Receiver<()>),
    Text(&'static str),
    Fail,
}

struct BackgroundProvider {
    replies: Mutex<VecDeque<Reply>>,
    requests: Sender<Vec<Message>>,
}

impl Provider for BackgroundProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a Value,
        events: &'a Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            self.requests.send(messages.to_vec()).unwrap();
            let reply = self.replies.lock().unwrap().pop_front();
            let content = match reply.unwrap_or(Reply::Text(LAST_REPLY)) {
                Reply::Calls(ids) => ids
                    .iter()
                    .map(|id| ContentBlock::tool_use(*id, BACKGROUND_TOOL, json!({ "run": id })))
                    .collect(),
                Reply::Stop(id, gate) => {
                    gate.recv_async().await.unwrap();
                    vec![ContentBlock::tool_use(
                        BACKGROUND_STOP,
                        BACKGROUND_TOOL,
                        json!({ "stop": id }),
                    )]
                }
                Reply::Text(text) => {
                    let delta = ProviderEvent::TextDelta { text: text.into() };
                    events.send(delta).unwrap();
                    vec![ContentBlock::Text { text: text.into() }]
                }
                Reply::Fail => {
                    return Err(AgentError::Config {
                        message: OUTPUT_ERROR.into(),
                    });
                }
            };
            let uses_tools = !matches!(content[..], [ContentBlock::Text { .. }]);
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content,
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(if uses_tools {
                    StopReason::ToolUse
                } else {
                    StopReason::EndTurn
                }),
            })
        })
    }
}

/// Opens the next gate with each line that the run writes to it.
struct Stderr {
    text: Vec<u8>,
    gates: VecDeque<Sender<()>>,
}

impl Write for Stderr {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.text.extend(bytes);
        if bytes.contains(&b'\n') {
            self.gates.pop_front().unwrap().send(()).unwrap();
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct BackgroundRun {
    reply: PrintTurnState,
    stderr: String,
    requests: usize,
    last_request: Vec<Message>,
}

/// Runs {replies} as a print session does. The first call of the background
/// tool ends once the run says that it waits, and the second never does.
fn run_background(
    from_prompt: bool,
    replies: Vec<Reply>,
    gates: Vec<Sender<()>>,
    wait_limit: Option<Duration>,
    stop: StopRequest,
) -> BackgroundRun {
    let (end, ended) = flume::bounded(1);
    let tool = local_tool(ToolAudience::all(), move |input, ctx| {
        let ended = ended.clone();
        Box::pin(async move {
            if let Some(id) = input["stop"].as_str() {
                let turn = ctx.managed_turn.unwrap();
                turn.manager().stop_call(turn.agent_id(), id)?;
                return Ok(String::new());
            }
            ctx.call.unwrap().move_home(MovedBy::Tool).unwrap();
            let ends = async {
                if input["run"] == FIRST_CALL {
                    ended.recv_async().await.unwrap();
                } else {
                    std::future::pending().await
                }
            };
            ctx.cancel
                .race(ends)
                .await
                .map(|()| BACKGROUND_OUTPUT.into())
                .map_err(|_| BACKGROUND_STOPPED.into())
        })
    });
    let (requests, received) = flume::unbounded();
    let mut params = print_params(&std::env::temp_dir(), None);
    params.local_tools = Arc::new(HashMap::from([(BACKGROUND_TOOL.to_owned(), tool)]));
    let provider = BackgroundProvider {
        replies: Mutex::new(replies.into()),
        requests,
    };
    let session = spawn_started(params, PRINT_PROMPT, Arc::new(provider));
    let (finished, result) = flume::bounded(1);
    std::thread::spawn(move || {
        let mut stderr = Stderr {
            text: Vec::new(),
            gates: [end].into_iter().chain(gates).collect(),
        };
        let reply = with_print_session(session, &stop, |session| {
            if !from_prompt {
                let root = session.root.target.actor().unwrap();
                smol::block_on(root.latest_ticket().unwrap().wait());
            }
            collect_turns(
                session,
                &stop,
                from_prompt,
                wait_limit,
                &mut None,
                &mut stderr,
            )
        });
        finished.send((reply.unwrap().0, stderr.text)).unwrap();
    });
    let (reply, stderr) = result
        .recv_timeout(HANG_GUARD)
        .expect(PRINT_SETTLEMENT_TIMEOUT);
    let mut requests: Vec<_> = received.drain().collect();
    BackgroundRun {
        reply,
        stderr: String::from_utf8(stderr).unwrap(),
        requests: requests.len(),
        last_request: requests.pop().unwrap(),
    }
}

fn received(messages: &[Message], output: &str) -> usize {
    messages
        .iter()
        .filter(|message| message.is_observation())
        .filter_map(Message::user_text)
        .filter(|text| text.contains(output))
        .count()
}

#[test_case(true; "prompt")]
#[test_case(false; "turn_of_a_command")]
fn a_run_waits_for_its_background_call_and_replies_to_the_result(from_prompt: bool) {
    let replies = vec![Reply::Calls(&[FIRST_CALL]), Reply::Text(FIRST_REPLY)];
    let run = run_background(
        from_prompt,
        replies,
        Vec::new(),
        None,
        StopRequest::default(),
    );
    assert_eq!(
        run.stderr,
        format!(
            "waiting for background calls: {BACKGROUND_TOOL}: {BACKGROUND_TOOL} ({FIRST_CALL})\n"
        )
    );
    assert!(!run.reply.is_error);
    assert_eq!(run.reply.result_text, LAST_REPLY);
    assert_eq!(received(&run.last_request, BACKGROUND_OUTPUT), 1);
    assert_eq!(
        run.reply.num_turns as usize, run.requests,
        "every turn counts"
    );
}

/// The first result starts a turn that stops the call that never ends.
#[test]
fn a_run_ends_once_its_agent_stops_the_last_background_call() {
    let (proceed, gate) = flume::bounded(1);
    let replies = vec![
        Reply::Calls(&[FIRST_CALL, SECOND_CALL]),
        Reply::Text(FIRST_REPLY),
        Reply::Stop(SECOND_CALL, gate),
    ];
    let run = run_background(true, replies, vec![proceed], None, StopRequest::default());
    let [both, remaining] = run.stderr.lines().collect::<Vec<_>>()[..] else {
        panic!("{}", run.stderr);
    };
    assert!(both.contains(FIRST_CALL) && both.contains(SECOND_CALL));
    assert!(!remaining.contains(FIRST_CALL) && remaining.contains(SECOND_CALL));
    assert!(!run.reply.is_error);
    assert!(run.reply.result_text.ends_with(LAST_REPLY));
    for output in [BACKGROUND_OUTPUT, BACKGROUND_STOPPED] {
        assert_eq!(received(&run.last_request, output), 1);
    }
}

/// The second call never ends, so a run that waited for it would hang.
#[test_case(false, 0; "first_turn")]
#[test_case(true, 1; "turn_of_a_result")]
fn a_failed_turn_ends_the_run_at_once(succeeds_first: bool, notices: usize) {
    let mut replies = vec![Reply::Calls(&[FIRST_CALL, SECOND_CALL]), Reply::Fail];
    if succeeds_first {
        replies.insert(1, Reply::Text(FIRST_REPLY));
    }
    // The first call can end before its turn failed, so a second notice can follow.
    let (spare, _spare) = flume::bounded(1);
    let run = run_background(true, replies, vec![spare], None, StopRequest::default());
    assert!(run.reply.is_error);
    assert!(run.reply.result_text.contains(OUTPUT_ERROR));
    assert!(run.stderr.lines().count() >= notices);
    assert_eq!(run.stderr.is_empty(), notices == 0);
}

/// The second call never ends, so the limit interrupts it, without a turn
/// that would replace the reply.
#[test]
fn a_run_interrupts_the_calls_left_at_its_wait_limit() {
    let replies = vec![Reply::Calls(&[SECOND_CALL]), Reply::Text(FIRST_REPLY)];
    let (spare, _spare) = flume::bounded(1);
    let run = run_background(
        true,
        replies,
        vec![spare],
        Some(Duration::ZERO),
        StopRequest::default(),
    );
    let names = format!("{BACKGROUND_TOOL}: {BACKGROUND_TOOL} ({SECOND_CALL})");
    assert_eq!(
        run.stderr,
        format!(
            "waiting for background calls: {names}\n\
             interrupted background calls after 0s without a turn: {names}\n"
        )
    );
    assert!(!run.reply.is_error);
    assert_eq!(run.reply.result_text, FIRST_REPLY);
    assert_eq!(received(&run.last_request, BACKGROUND_STOPPED), 0);
}

/// The second call never ends and the run has no limit, so only the stop
/// request that comes once it waits for that call ends it.
#[test]
fn a_stop_request_ends_the_wait_for_background_calls() {
    let stop = StopRequest::default();
    let (waiting, waits) = flume::bounded(1);
    let requester = stop.clone();
    std::thread::spawn(move || {
        if waits.recv().is_ok() {
            requester.request_for_test();
        }
    });
    let replies = vec![
        Reply::Calls(&[FIRST_CALL, SECOND_CALL]),
        Reply::Text(FIRST_REPLY),
    ];
    let run = run_background(true, replies, vec![waiting], None, stop);
    assert!(run.reply.is_error);
    assert_eq!(run.reply.result_text, RUN_STOPPED);
    assert!(run.reply.stop_reason.is_none());
}

#[test]
fn output_to_a_client_that_stopped_reading_is_dropped() {
    write_out(FailingOutput, PRINT_RESPONSE);
}

#[test]
fn output_reaches_a_client_that_reads() {
    let mut out = Vec::new();
    write_out(&mut out, PRINT_RESPONSE);
    assert_eq!(out, PRINT_RESPONSE.as_bytes());
}

/// The run's own provider is discovered before the session is handed
/// over, so the root starts on the discovered metadata and the catalog
/// plugins read already has the provider's models.
#[test]
fn print_root_starts_on_its_discovered_provider() {
    let state = tempfile::tempdir().unwrap();
    makima_storage::paths::init_shared_for_test();
    let models = Arc::<std::sync::Mutex<Vec<ModelInfo>>>::default();
    let providers =
        makima_lua::test_support::offline_registry(DISCOVERY_PROVIDER, Arc::clone(&models));
    let discovered = ModelId::new(DISCOVERY_PROVIDER, DISCOVERY_MODEL_ID);
    let registry = CommandRegistry::new();
    let (ui, notices) = makima_lua::test_support::RecordingUi::new();
    let host = makima_lua::PluginHost::with_session_provider_preparer(
        BUNDLE,
        Arc::clone(ToolRegistry::global()),
        registry.clone(),
        true,
        Arc::new(makima_lua::test_support::InMemoryFs::new()),
        Some(state.path().to_path_buf()),
        None,
        makima_lua::ui_sink::HostUi::Sink(Box::new(ui)),
    )
    .unwrap();
    host.load_source(
        "print_models",
        &format!(
            r#"
            makima.api.register_command({{
                name = "{MODELS_COMMAND}", tui_only = false,
                handler = function(_, ctx)
                    local found = false
                    for _, model in ipairs(assert(assert(ctx:agent()):available_models(ctx))) do
                        found = found or (model.provider == "{DISCOVERY_PROVIDER}" and model.id == "{DISCOVERY_MODEL_ID}")
                    end
                    makima.notify(tostring(found))
                end,
            }})
        "#
        ),
    )
    .unwrap();
    let lua_handle = host.event_handle();
    let mut params = print_params(&std::env::temp_dir(), None);
    params.model = providers.model(&discovered).unwrap();
    params.providers = Arc::clone(&providers);
    assert_ne!(params.model.context_window, DISCOVERED_WINDOW);
    let (requests, _) = flume::unbounded();
    let session = start_print_session(
        params,
        provided(Arc::new(RecordingPrintProvider {
            requests,
            nested: None,
        })),
        lua_handle.session_option_catalog(),
        &lua_handle,
        &registry,
        |catalog, active| {
            *models.lock().unwrap() = vec![ModelInfo {
                context_window: Some(DISCOVERED_WINDOW),
                ..ModelInfo::id_only(DISCOVERY_MODEL_ID.into())
            }];
            catalog.discover(active, |_| {})
        },
    )
    .unwrap();

    with_print_session(session, &StopRequest::default(), |session| {
        let config = session.handle.root().effective_config().unwrap().unwrap();
        assert_eq!(config.model.context_window, DISCOVERED_WINDOW);
        host.wait_for_worker_barrier_for_test();
        assert!(matches!(
            smol::block_on(registry.dispatch_input(&session.commands, MODELS_COMMAND.into())),
            InputDispatch::Dispatched(CommandOutcome::Completed)
        ));
        assert_eq!(notices.recv_timeout(HANG_GUARD).unwrap(), "true");
        Ok(())
    })
    .unwrap();
}

#[test]
fn print_starts_past_a_check_that_never_finishes() {
    makima_storage::paths::init_shared_for_test();
    let stuck = FakeAuth::new(AuthState::Configured);
    stuck.hold();
    let model = print_model();
    let info = |id: &str| vec![ModelInfo::id_only(id.into())];
    let mut params = print_params(&std::env::temp_dir(), None);
    params.providers = Arc::new(unchecked_registry(
        vec![
            (STUCK_PROVIDER, stuck, info(DISCOVERY_MODEL_ID)),
            (
                &*model.provider,
                FakeAuth::new(AuthState::Configured),
                info(&model.id),
            ),
        ],
        ModelTiers::default(),
    ));
    let (requests, _) = flume::unbounded();
    let session = start_print_session(
        params,
        provided(Arc::new(RecordingPrintProvider {
            requests,
            nested: None,
        })),
        Default::default(),
        &EventHandle::disconnected_for_test(),
        &CommandRegistry::new(),
        |_, _| Discovery::idle(),
    )
    .unwrap();
    with_print_session(session, &StopRequest::default(), |session| {
        assert_eq!(session.root.template.listed_models(), [model]);
        Ok(())
    })
    .unwrap();
}

/// The `--print` path end to end: a `TurnEnd` autocmd reads its own
/// session through `ev.data.session_id`, answered from the runner's own
/// history.
#[test]
fn turn_end_autocmd_reads_its_own_print_session() {
    const AUTOCMD: &str = r#"
        makima.api.create_autocmd("TurnEnd", { callback = function(ev)
            local msgs, err = makima.session.messages({ session = ev.data.session_id })
            if err then
                makima.notify(err)
            else
                makima.notify(msgs[1].role .. "|" .. msgs[1].content[1].text)
            end
        end })
    "#;
    let state_dir = tempfile::tempdir().unwrap();
    let (requests, _received) = flume::unbounded();
    let provider: Arc<dyn Provider> = Arc::new(RecordingPrintProvider {
        requests,
        nested: None,
    });
    let registry = CommandRegistry::new();
    let (ui, notices) = makima_lua::test_support::RecordingUi::new();
    let host = makima_lua::PluginHost::with_session_provider_preparer(
        BUNDLE,
        Arc::clone(ToolRegistry::global()),
        registry.clone(),
        true,
        Arc::new(makima_lua::test_support::InMemoryFs::new()),
        Some(state_dir.path().to_path_buf()),
        None,
        makima_lua::ui_sink::HostUi::Sink(Box::new(ui)),
    )
    .unwrap();
    host.load_source("print_messages", AUTOCMD).unwrap();
    let lua_handle = host.event_handle();
    let session = start_print_session(
        print_params(&std::env::temp_dir(), Some(state_dir.path().to_path_buf())),
        provided(provider),
        lua_handle.session_option_catalog(),
        &lua_handle,
        &registry,
        |_, _| Discovery::idle(),
    )
    .unwrap();
    with_print_session(session, &StopRequest::default(), |session| {
        host.wait_for_worker_barrier_for_test();
        let ticket = smol::block_on(session.handle.input_tx.admit(input(PRINT_PROMPT)))
            .map_err(|error| eyre!(error))?;
        smol::block_on(ticket.wait());
        assert_eq!(
            notices.recv_timeout(HANG_GUARD).unwrap(),
            format!("user|{PRINT_PROMPT}")
        );
        Ok(())
    })
    .unwrap();
}

/// The provider's report is a rendezvous, so the run can't reach its
/// cleanup before the saved output below exists.
#[test]
fn print_run_removes_offload_dir() {
    let state = tempfile::tempdir().unwrap();
    let (requests, received) = flume::bounded(0);
    let session = spawn_started(
        print_params(&std::env::temp_dir(), Some(state.path().to_path_buf())),
        PRINT_PROMPT,
        Arc::new(RecordingPrintProvider {
            requests,
            nested: None,
        }),
    );
    let dir = offload_dir(
        &state.path().join(SESSIONS_DIR),
        session.handle.session_id.id(),
    );
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("saved.txt"), "output").unwrap();

    with_print_session(session, &StopRequest::default(), |_| {
        received.recv_timeout(HANG_GUARD).unwrap();
        Ok(())
    })
    .unwrap();
    assert!(!dir.exists(), "print mode must remove its offload dir");
}

#[test_case(false, "turn"; "command_turn")]
#[test_case(true, "turn"; "nested_task")]
#[test_case(false, "completed"; "completed_command")]
#[test_case(false, "unknown"; "unknown_command")]
fn print_turn_uses_initialized_config(nested: bool, outcome: &str) {
    const SYSTEM: &str = "print initialized system";
    const MODEL_IDENTITY: &str =
        "# Model identity\n- Model: claude-opus-4-8\n- Provider: anthropic";
    const COMMAND: &str = "/print_initialized";
    const COMMAND_FINISHED: &str = "print command finished";
    let registry = CommandRegistry::new();
    let _commands = StandardCommands::register(
        &registry,
        &[command::CustomCommand {
            name: "print_prompt".into(),
            description: String::new(),
            content: PRINT_PROMPT.into(),
            scope: command::CommandScope::Project,
            accepts_args: false,
            argument_hint: None,
        }],
    )
    .unwrap();
    let state_dir = tempfile::tempdir().unwrap();
    let (requests, received) = flume::unbounded();
    let (entered, entering) = flume::bounded(1);
    let (release, gate) = flume::bounded(1);
    let provider: Arc<dyn Provider> = Arc::new(RecordingPrintProvider {
        requests,
        nested: nested.then_some((entered, gate)),
    });
    let child_provider = Arc::clone(&provider);
    let (ui, notices) = makima_lua::test_support::RecordingUi::new();
    let host = makima_lua::PluginHost::with_session_provider_preparer(
        BUNDLE,
        Arc::clone(ToolRegistry::global()),
        registry.clone(),
        true,
        Arc::new(makima_lua::test_support::InMemoryFs::new()),
        Some(state_dir.path().to_path_buf()),
        Some(Arc::new(move |model| {
            Ok((model, Arc::clone(&child_provider)))
        })),
        makima_lua::ui_sink::HostUi::Sink(Box::new(ui)),
    )
    .unwrap();
    if nested {
        host.load_source(
            "print_bundled_task",
            include_str!("../../plugins/task/init.lua"),
        )
        .unwrap();
        host.load_source(PRINT_NESTED_TOOL, &format!(r#"
            makima.api.register_tool({{
                name = "{PRINT_NESTED_TOOL}", description = "Exercise nested print tasks",
                schema = {{ type = "object", properties = {{ child = {{ type = "boolean" }} }} }},
                audiences = {{ "main", "general_sub" }},
                handler = function(input, ctx)
                    local agent = assert(ctx:agent())
                    local selection = assert(agent:config(ctx)).model
                    local root_ref = assert(makima.agent.root(ctx))
                    if input.child then
                        assert(selection.provider .. "/" .. selection.id == "{PRINT_MODEL}" and selection.fast)
                    else
                        local root = assert(makima.agent.get(ctx, root_ref))
                        assert(root:id() == agent:id())
                    end
                    local prompt = input.child and "{GRANDCHILD_PROMPT}" or "{CHILD_PROMPT}"
                    local spawned, err = makima.agent.call_tool(ctx, "task_spawn", {{
                        description = prompt, prompt = prompt, subagent_type = "general",
                    }})
                    assert(not err, err)
                    local task = makima.json.decode(spawned)
                    if input.child then
                        local changed = assert(agent:set_model(ctx, {{ fast = false }}))
                        assert(not changed.fast)
                    end
                    local joined, wait_err = makima.agent.call_tool(ctx, "task_wait", {{ task_id = task.task_id, turn_id = task.turn_id }})
                    assert(not wait_err, wait_err)
                    local result = makima.json.decode(joined)
                    local expected = input.child and "{GRANDCHILD_RESPONSE}" or "{CHILD_RESPONSE}"
                    assert(result.result.text == expected, joined)
                    return result.result.text
                end,
            }})
        "#)).unwrap();
    }
    host.load_source(
        PRINT_RUNNER_AUTOCMD,
        &format!(
            r#"
            makima.api.create_autocmd("{PRINT_RUNNER_AUTOCMD}", {{
                callback = function(_, ctx)
                    local ok, err = makima.api.run_command(ctx, "/cd {cwd}")
                    makima.notify(tostring(ok) .. "|" .. tostring(err))
                end,
            }})
        "#,
            cwd = std::env::temp_dir()
                .display()
                .to_string()
                .replace('\\', "\\\\")
        ),
    )
    .unwrap();
    host.load_source(
        MODE_AUTOCMD,
        &format!(
            r#"
            makima.api.create_autocmd("{MODE_AUTOCMD}", {{
                callback = function(ev, ctx)
                    local plan, plan_err = ev.agent:set_mode(ctx, "plan")
                    local build, build_err = ev.agent:set_mode(ctx, "build")
                    makima.notify(tostring(plan or plan_err) .. "|" .. tostring(build or build_err))
                end,
            }})
        "#
        ),
    )
    .unwrap();
    host.load_source(
        "print_initialized_command",
        &format!(r#"
            makima.api.register_command({{
                name = "{COMMAND}", tui_only = false,
                handler = function(_, ctx)
                    local root = assert(ctx:agent())
                    assert(root:id() == assert(makima.agent.root(ctx)):id())
                    local selection = assert(root:config(ctx)).model
                    assert(selection.provider .. "/" .. selection.id == "{PRINT_MODEL}" and selection.fast)
                    local slow = assert(root:set_model(ctx, {{ fast = false }}))
                    assert(not slow.fast and not assert(root:config(ctx)).model.fast)
                    assert(assert(root:set_model(ctx, {{ fast = true }})).fast)
                    local view, view_err = makima.fn.winsaveview()
                    assert(view == nil and view_err == "{no_ui}", view_err)
                    assert(root:set_mode(ctx, "plan"))
                    assert(assert(root:config(ctx)).mode == "plan", assert(root:config(ctx)).mode)
                    assert(root:set_mode(ctx, "build"))
                    local set, set_err = root:set_option(ctx, "model", "{PRINT_MODEL}")
                    assert(set == nil and set_err == "{typed_setter}", set_err)
                    assert(root:set_option(ctx, "workflow", "enabled"))
                    assert(assert(root:config(ctx)).options.workflow == "enabled")
                    local child = assert(makima.agent.spawn(ctx, {{
                        inherit_provider = true, silent = true, tools = {{}},
                    }}))
                    local refused, refused_err = child:set_option(ctx, "yolo", "enabled")
                    assert(refused == nil and refused_err == "{session_level}", refused_err)
                    assert(child:set_option(ctx, "workflow", "disabled"))
                    assert(assert(child:config(ctx)).options.workflow == "disabled")
                    assert(assert(root:config(ctx)).options.workflow == "enabled")
                    local gate = makima.async.semaphore(1)
                    local held = gate:acquire()
                    local pinned, pinned_err
                    assert(child:on_turn_end(ctx, function(_, child_ctx)
                        pinned, pinned_err = makima.api.run_command(child_ctx, "/workflow")
                        held:release()
                    end))
                    assert(assert(assert(child:send(ctx, "{COMMAND_CHILD_PROMPT}", {{ when = "idle" }})):wait(ctx)).text == "{PRINT_RESPONSE}")
                    gate:acquire():release()
                    assert(pinned, pinned_err)
                    assert(assert(child:config(ctx)).options.workflow == "enabled")
                    assert(assert(root:config(ctx)).options.workflow == "enabled")
                    assert(child:close(ctx))
                    makima.notify("{COMMAND_FINISHED}")
                end,
            }})
        "#,
            typed_setter = makima_lua::agent_errors::AgentApiError::TypedOptionSetter.message(),
            session_level = makima_lua::agent_errors::AgentApiError::SessionLevelOption.message(),
            no_ui = makima_lua::ui_sink::NO_UI_ERR,
        ),
    ).unwrap();
    let moved_to = std::fs::canonicalize(state_dir.path()).unwrap();
    let literal = input(&match outcome {
        "unknown" => "/print_unknown".to_owned(),
        "completed" => format!("/cd {}", moved_to.display()),
        _ => "/project:print_prompt".to_owned(),
    });
    let cwd = std::env::temp_dir();
    let lua_handle = host.event_handle();
    let mut params = print_params(&cwd, Some(state_dir.path().to_path_buf()));
    params.config.max_concurrent_agent_turns = 1;
    params.permissions_config.yolo = true;
    params.prompt_slots = lua_handle.prompt_slot_source();
    params.system_prompt_override = Some(SYSTEM.into());
    params.defaults.fast = true;
    let session = start_print_session(
        params,
        provided(provider),
        lua_handle.session_option_catalog(),
        &lua_handle,
        &registry,
        |_, _| Discovery::idle(),
    )
    .unwrap();
    let manager = session.handle.manager.clone();
    let session_id = session.handle.session_id.id();
    let dir = offload_dir(&state_dir.path().join(SESSIONS_DIR), session_id);
    let mut ran = false;
    let result = with_print_session(session, &StopRequest::default(), |session| {
        let handle = &session.handle;
        let root = handle.root().clone();
        assert!(session.root.template.opts.fast);
        let target = &session.commands;
        assert_eq!(root.effective_config().unwrap().unwrap().context.cwd(), cwd);
        host.wait_for_worker_barrier_for_test();
        assert_eq!(manager.snapshot()[0].parent_id, None);
        assert_eq!(manager.limits().max_concurrent_agent_turns, 1);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("saved.txt"), "output").unwrap();
        for yolo in [false, true] {
            assert!(matches!(
                smol::block_on(registry.dispatch_input(target, "/yolo".into())),
                InputDispatch::Dispatched(CommandOutcome::Completed)
            ));
            assert_eq!(handle.permissions.is_yolo(), yolo);
        }
        host.event_handle()
            .fire_agent_autocmd(MODE_AUTOCMD, root.clone(), serde_json::json!({}));
        assert_eq!(notices.recv_timeout(HANG_GUARD).unwrap(), MODES_SET);
        host.event_handle().fire_agent_autocmd(
            PRINT_RUNNER_AUTOCMD,
            root.clone(),
            serde_json::json!({}),
        );
        assert_eq!(notices.recv_timeout(HANG_GUARD).unwrap(), RUNNER_DISPATCHED);
        if outcome == "turn" {
            let dispatch = smol::block_on(registry.dispatch_input(target, COMMAND.into()));
            assert!(
                matches!(
                    dispatch,
                    InputDispatch::Dispatched(CommandOutcome::Completed)
                ),
                "{dispatch:?}"
            );
            assert_eq!(
                notices.recv_timeout(HANG_GUARD).unwrap(),
                COMMAND_FINISHED,
                "initialized command did not finish"
            );
        }
        let admission =
            PinnedCommandTarget::pin(session.root.clone()).map_err(|error| eyre!(error))?;
        let work = dispatch_print(
            &registry,
            target,
            literal,
            &admission,
            &StopRequest::default(),
        )?;
        if let PrintWork::Reply(Ok(reply)) = &work {
            assert_eq!(
                root.effective_config().unwrap().unwrap().context.cwd(),
                moved_to
            );
            assert_eq!(
                *reply,
                FrontendFeedback::WorkingDirectory(moved_to.clone()).to_string()
            );
            return Ok(());
        }
        {
            {
                let PrintWork::Turn(input) = work else {
                    panic!("print prompt did not become a turn");
                };
                ran = true;
                assert_eq!(input.message, PRINT_PROMPT);
                let ticket = smol::block_on(handle.input_tx.admit(input)).unwrap();
                let child_actor = if nested {
                    entering.recv_timeout(HANG_GUARD).unwrap();
                    let graph = manager.snapshot();
                    assert_eq!(graph.len(), 4);
                    let closed_child = graph
                        .iter()
                        .find(|node| node.graph_lifecycle == GraphLifecycle::Closed)
                        .unwrap();
                    assert_eq!(closed_child.parent_id, Some(root.id()));
                    let retained = manager.lookup(closed_child.agent_id).unwrap();
                    assert!(retained.validate_live().is_err());
                    assert!(retained.actor().is_err());
                    assert!(manager.runner_finished(closed_child.agent_id).unwrap());
                    assert_eq!(
                        graph
                            .iter()
                            .filter(|node| node.graph_lifecycle == GraphLifecycle::Live)
                            .count(),
                        3
                    );
                    let grandchild = graph.iter().find(|node| node.depth == 2).unwrap();
                    let child = graph
                        .iter()
                        .find(|node| Some(node.agent_id) == grandchild.parent_id)
                        .unwrap();
                    assert_eq!(child.parent_id, Some(root.id()));
                    assert_ne!(child.agent_id, closed_child.agent_id);
                    assert_eq!((child.depth, grandchild.depth), (1, 2));
                    assert_eq!(grandchild.root_id, root.id());
                    let actor = manager.lookup(child.agent_id).unwrap().actor().unwrap();
                    assert!(root.effective_config().unwrap().unwrap().settings.fast);
                    release.send(()).unwrap();
                    Some(actor)
                } else {
                    None
                };
                let events = handle.events.subscribe();
                let state = smol::block_on(futures_lite::future::or(
                    async {
                        let mut state = PrintTurnState::default();
                        while let Some(SessionEvent::Agent(envelope)) = events.next().await {
                            if let AgentEvent::TextDelta { text } = &envelope.event
                                && envelope.subagent.is_none()
                            {
                                state.result_text.push_str(text);
                            }
                            if state.accept_outcome(&envelope) {
                                break;
                            }
                        }
                        Ok(state)
                    },
                    async {
                        smol::Timer::after(HANG_GUARD).await;
                        Err(eyre!(PRINT_SETTLEMENT_TIMEOUT))
                    },
                ))?;
                assert_eq!(
                    state.result_text,
                    if nested {
                        ROOT_RESPONSE
                    } else {
                        PRINT_RESPONSE
                    }
                );
                assert!(matches!(
                    smol::block_on(ticket.wait()),
                    TurnOutcome::Completed { .. }
                ));
                if let Some(child) = child_actor {
                    assert!(!child.effective_config().unwrap().settings.fast);
                }
                Ok(())
            }
        }
    });
    assert_eq!(ran, outcome == "turn", "{result:?}");
    if outcome == "unknown" {
        assert!(result.is_err());
    } else {
        result.unwrap();
    }
    assert_print_graph_settled(&manager);
    assert_eq!(
        manager.snapshot().len(),
        if nested {
            4
        } else if outcome == "turn" {
            2
        } else {
            1
        }
    );
    assert!(SessionCoordinatorHandle::resolve(session_id).is_err());
    assert!(!dir.exists());
    assert_eq!(files_under(state_dir.path()), Vec::<PathBuf>::new());
    let requests = received.try_iter().collect::<Vec<_>>();
    if outcome != "turn" {
        assert!(requests.is_empty());
        return;
    }
    let expected_system = format!("{SYSTEM}\n\n{MODEL_IDENTITY}");
    assert_eq!(
        requests[0],
        (PRINT_MODEL.into(), MODEL_IDENTITY.into(), true)
    );
    assert_eq!(
        requests[1],
        (PRINT_MODEL.into(), expected_system.clone(), true)
    );
    if nested {
        assert_eq!(requests.len(), 6);
        assert!(requests.iter().all(|(spec, _, _)| spec == PRINT_MODEL));
        assert!(requests[2].2);
        assert!(requests[3].2);
        assert_eq!(requests[5], (PRINT_MODEL.into(), expected_system, true));
    } else {
        assert_eq!(requests.len(), 2);
    }
}

/// Dispatches {literal} on an idle print session's command target.
fn dispatch_idle(registry: &CommandRegistry, literal: AgentInput) -> Result<PrintWork> {
    let session = start_print_session(
        print_params(&std::env::temp_dir(), None),
        provided(Arc::new(RecordingPrintProvider {
            requests: flume::unbounded().0,
            nested: None,
        })),
        Default::default(),
        &EventHandle::disconnected_for_test(),
        registry,
        |_, _| Discovery::idle(),
    )
    .unwrap();
    with_print_session(session, &StopRequest::default(), |session| {
        let admission =
            PinnedCommandTarget::pin(session.root.clone()).map_err(|error| eyre!(error))?;
        dispatch_print(
            registry,
            &session.commands,
            literal,
            &admission,
            &StopRequest::default(),
        )
    })
}

struct ReplaceAttachment;

impl makima_commands::CommandBehavior for ReplaceAttachment {
    fn execute(
        &self,
        invocation: makima_commands::CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        Box::pin(async move {
            let Some(attachment) = invocation.content.attachments.first() else {
                return Err(CommandError::Producer(Arc::from(
                    "missing command attachment",
                )));
            };
            if attachment.media_type.as_ref() != "image/png" || attachment.data.as_ref() != "AAAA" {
                return Err(CommandError::Producer(Arc::from(
                    "command attachment changed before dispatch",
                )));
            }
            Ok(CommandOutcome::AgentTurn(makima_commands::AgentTurn {
                content: CommandContent {
                    text: Arc::from("inspected"),
                    attachments: Arc::from([makima_commands::CommandAttachment {
                        media_type: Arc::from("image/jpeg"),
                        data: Arc::from("BBBB"),
                    }]),
                },
                prompt: None,
            }))
        })
    }
}

#[test]
fn command_behavior_owns_attachment_policy() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(makima_commands::ProducerPrecedence::Plugin);
    producer
        .replace(vec![makima_commands::Registration {
            spec: makima_commands::CommandSpec {
                name: Arc::from("/inspect"),
                aliases: Arc::from([]),
                arguments: makima_commands::CommandArguments::Positional(Arc::from([])),
                docs: makima_commands::CommandDocs {
                    summary: Arc::from("inspect"),
                    argument_hint: None,
                },
                required_capabilities: TargetCapabilities::from_capability(
                    TargetCapability::AgentTurns,
                ),
            },
            behavior: Arc::new(ReplaceAttachment),
            argument_completions: Vec::new(),
        }])
        .unwrap();
    let mut literal = input("/inspect");
    literal.images.push(ImageSource::new(
        makima_agent::ImageMediaType::Png,
        Arc::from("AAAA"),
    ));
    let PrintWork::Turn(received) = dispatch_idle(&registry, literal).unwrap() else {
        panic!("attachment-aware command did not return a turn");
    };
    assert_eq!(received.message, "inspected");
    assert_eq!(received.images.len(), 1);
    assert_eq!(
        received.images[0].media_type,
        makima_agent::ImageMediaType::Jpeg
    );
    assert_eq!(received.images[0].data.as_ref(), "BBBB");
}

/// The bundled `/btw` asks with the prompt's images, and what it replies is
/// the run's result.
#[test_case(Reply::Text(PRINT_RESPONSE), Ok(PRINT_RESPONSE); "answer")]
#[test_case(Reply::Fail, Err(OUTPUT_ERROR); "provider_error")]
fn btw_reply_is_the_result(reply: Reply, expected: Result<&str, &str>) {
    const QUESTION: &str = "explain this";
    let mut host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_builtin("btw");
    let registry = host.command_registry();
    let (requests, received) = flume::unbounded();
    let mut params = print_params(&std::env::temp_dir(), None);
    params.model.vision = Some(true);
    let session = start_print_session(
        params,
        provided(Arc::new(BackgroundProvider {
            replies: Mutex::new([reply].into()),
            requests,
        })),
        Default::default(),
        &host.event_handle(),
        &registry,
        |_, _| Discovery::idle(),
    )
    .unwrap();
    let mut literal = input(&format!("/btw {QUESTION}"));
    literal.images.push(ImageSource::new(
        makima_agent::ImageMediaType::Png,
        Arc::from(TINY_PNG),
    ));
    let work = with_print_session(session, &StopRequest::default(), |session| {
        let admission =
            PinnedCommandTarget::pin(session.root.clone()).map_err(|error| eyre!(error))?;
        dispatch_print(
            &registry,
            &session.commands,
            literal,
            &admission,
            &StopRequest::default(),
        )
    });
    let PrintWork::Reply(reply) = work.unwrap() else {
        panic!("/btw did not reply");
    };
    assert_eq!(
        reply,
        expected
            .map(str::to_owned)
            .map_err(|message| CommandError::Producer(message.into()).to_string())
    );
    let request = received.recv().unwrap();
    assert!(matches!(
        request.last().unwrap().content.as_slice(),
        [ContentBlock::Image { source }, ContentBlock::Text { text }]
            if source.data.as_ref() == TINY_PNG && text.ends_with(QUESTION)
    ));
}

#[test]
fn completed_command_skips_runner() {
    struct Completed;
    impl makima_commands::CommandBehavior for Completed {
        fn execute(
            &self,
            _invocation: makima_commands::CommandInvocation,
        ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
            Box::pin(async { Ok(CommandOutcome::Completed) })
        }
    }
    let registry = CommandRegistry::new();
    registry
        .create_producer(makima_commands::ProducerPrecedence::Plugin)
        .replace(vec![makima_commands::Registration {
            spec: makima_commands::CommandSpec {
                name: Arc::from("/done"),
                aliases: Arc::from([]),
                arguments: makima_commands::CommandArguments::Positional(Arc::from([])),
                docs: makima_commands::CommandDocs {
                    summary: Arc::from("done"),
                    argument_hint: None,
                },
                required_capabilities: TargetCapabilities::default(),
            },
            behavior: Arc::new(Completed),
            argument_completions: Vec::new(),
        }])
        .unwrap();
    assert!(matches!(
        dispatch_idle(&registry, input("/done")).unwrap(),
        PrintWork::Completed
    ));
}

#[test_case("/new"; "builtin")]
#[test_case("/clear"; "alias")]
fn print_rejects_session_reset(command: &str) {
    let registry = CommandRegistry::new();
    let _commands = StandardCommands::register(&registry, &[]).unwrap();
    let Err(error) = dispatch_idle(&registry, input(command)) else {
        panic!("print accepted session replacement");
    };
    assert!(matches!(
        error.downcast_ref::<CommandError>(),
        Some(CommandError::Producer(message)) if message.as_ref() == command::SESSION_RESET_UNSUPPORTED
    ));
}

#[test]
fn unknown_command_rejects_and_skips_runner() {
    let registry = CommandRegistry::new();
    let mut literal = input("/unknown literal");
    literal.images.push(ImageSource::new(
        makima_agent::ImageMediaType::Webp,
        Arc::from("AAAA"),
    ));
    assert!(
        dispatch_idle(&registry, literal).is_err(),
        "unknown slash command must be rejected"
    );
}

#[test_case("//unknown literal", "/unknown literal"; "escaped literal strips one slash")]
#[test_case("///unknown literal", "//unknown literal"; "triple slash strips one slash")]
fn escaped_slash_runs_literal_input(message: &str, expected: &str) {
    let registry = CommandRegistry::new();
    let mut literal = input(message);
    literal.images.push(ImageSource::new(
        makima_agent::ImageMediaType::Webp,
        Arc::from("AAAA"),
    ));
    let PrintWork::Turn(received) = dispatch_idle(&registry, literal).unwrap() else {
        panic!("escaped input did not become a turn");
    };
    assert_eq!(received.message, expected);
    assert_eq!(received.images.len(), 1);
    assert_eq!(
        received.images[0].media_type,
        makima_agent::ImageMediaType::Webp
    );
    assert_eq!(received.images[0].data.as_ref(), "AAAA");
}

/// The total counts every response's cost and each compaction's own,
/// which arrives on `CompactionDone`, once each.
#[test]
fn event_cost_counts_compaction_spend() {
    const TURN_COST: f64 = 0.25;
    const COMPACTION_COST: f64 = 0.5;
    let events = [
        AgentEvent::TurnComplete(Box::new(makima_agent::TurnCompleteEvent {
            message: makima_providers::Message::default(),
            usage: TokenUsage::default(),
            model: print_model(),
            cost: Some(TURN_COST),
            context_size: None,
            context_window: 0,
        })),
        AgentEvent::CompactionDone {
            status: makima_agent::CompactionStatus::Completed,
            context_size: Some(1),
            summary: None,
            error: None,
            cost: Some(COMPACTION_COST),
            reported: false,
        },
        AgentEvent::CompactionDone {
            status: makima_agent::CompactionStatus::Failed,
            context_size: None,
            summary: None,
            error: None,
            cost: Some(COMPACTION_COST),
            reported: true,
        },
        AgentEvent::CompactionStarted {
            strategy: String::new(),
            context_size: 1,
            context_window: 1,
        },
    ];
    let mut total = None;
    for event in &events {
        add_event_cost(&mut total, event);
    }
    assert_eq!(total, Some(TURN_COST + COMPACTION_COST));
}

/// A command that replied after waiting for a compaction reports the
/// spend already queued; one its own `/compact` result reported is not
/// counted again.
#[test]
fn reply_takes_the_spend_settled_before_it() {
    const COMPACTION_COST: f64 = 0.5;
    let (raw_tx, raw) = flume::unbounded();
    let events = makima_agent::session::SessionEventPump::new(raw).subscribe();
    for reported in [false, true] {
        raw_tx
            .send(Envelope {
                event: AgentEvent::CompactionDone {
                    status: makima_agent::CompactionStatus::Completed,
                    context_size: None,
                    summary: None,
                    error: None,
                    cost: Some(COMPACTION_COST),
                    reported,
                },
                subagent: None,
                identity: None,
            })
            .unwrap();
    }
    assert_eq!(settled_cost(&events), Some(COMPACTION_COST));
}

#[test]
fn wire_format_required_fields() {
    let result = PrintResult {
        result_type: "result",
        subtype: "success",
        is_error: false,
        duration_ms: 1234,
        num_turns: 2,
        result: "done".into(),
        stop_reason: Some(DoneReason::EndTurn),
        session_id: SessionRef::generate(),
        total_cost_usd: 0.003,
        usage: TokenUsage::default(),
    };
    let json: Value = serde_json::to_value(&result).unwrap();
    for field in PRINT_RESULT_FIELDS {
        assert!(json.get(field).is_some(), "PrintResult missing: {field}");
    }

    let sid = SessionRef::generate();
    let init = InitEvent {
        event_type: "system",
        subtype: "init",
        cwd: "/tmp",
        session_id: &sid,
        tools: &["bash".into(), "read".into()],
        model: "test-model",
    };
    let json: Value = serde_json::to_value(&init).unwrap();
    for field in INIT_EVENT_FIELDS {
        assert!(json.get(field).is_some(), "InitEvent missing: {field}");
    }

    let retry = RetryEvent {
        event_type: "system",
        subtype: "api_retry",
        attempt: 2,
        retry_delay_ms: 3000,
        error: "rate_limit",
        session_id: &sid,
    };
    let json: Value = serde_json::to_value(&retry).unwrap();
    for field in RETRY_EVENT_FIELDS {
        assert!(json.get(field).is_some(), "RetryEvent missing: {field}");
    }
}
