use makima_agent::SubmitWhen;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_lite::future::poll_once;
use makima_agent::actor::{ActorEvent, ActorLifecycle};
use makima_agent::calls::{CallRef, MovedBy};
use makima_agent::cancel::{CancelToken, ReasonedCancelToken};
use makima_agent::mcp::test_support::gated_session;
use makima_agent::mcp::{McpSession, wire_tool_name};
use makima_agent::model_tiers;
use makima_agent::permissions::{PermissionAnswer, PermissionError, PermissionManager};
use makima_agent::session::AnswerRouter;
use makima_agent::tools::test_support::{stub_call, stub_ctx};
use makima_agent::{
    AgentId, AgentParams, DoneReason, ToolDoneEvent, TurnCompleteEvent, TurnId, TurnOutcome,
    TurnResult, TurnTicket,
};
use makima_config::{PermissionsConfig, ProjectConfig};
use makima_domain::ModelId;
use makima_domain::id::SessionRef;
use makima_providers::login::AuthState;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::test_util::{FakeAuth, unchecked_registry};
use makima_providers::{
    AgentError, ContentBlock, Invocation, Message, Model, ModelInfo, ModelSettings, ModelTiers,
    ProviderEvent, RequestDelivery, Role, StopReason, StreamResponse, ThinkingConfig, TokenUsage,
};
use makima_storage::StateDir;
use makima_storage::session_state::StoredCall;
use mlua::UserDataRef;
use serde_json::{Value, json};

use super::*;
use crate::agent_errors::AgentApiError;
use crate::api::util::ctx::{AgentContext, LuaCtx};
use crate::api::util::pair::Pair;
use crate::runtime::lock_cell;
use crate::runtime::{TaskCell, TaskScope};
use makima_agent::actor::{
    ActorBackend, ActorHistory, AgentContextSnapshot, BackendResult, EffectiveAgentConfig,
    TurnContext, WorkKind,
};
use makima_agent::agent::compaction::{CompactionCall, CompactionOutcome};
use makima_agent::agent::compaction::{
    CompactionError, CompactionReplacement, CompactionStrategy, ContinueMessage,
    DEFAULT_REPLACE_REASON,
};
use makima_agent::agent::request_inputs::RequestAssembly;
use makima_agent::agent::{PromptSlotSource, ResolvedPromptInputs, TurnAdmissionSnapshot};
use makima_agent::cancel::CancelMap;
use makima_agent::tools::{Deadline, FileReadTracker, LocalTools, RequestTools, ToolAudience};
use makima_agent::{
    Agent, AgentActorHandle, AgentEvent, AgentInput, AgentMode, AgentRunParams, CallFeed, Envelope,
    EventSender, History, RunSettings, SubagentInfo, TurnCancellationReason,
};
use mlua::{Function, Lua, Table, Value as LuaValue};
use serde_json::Value as JsonValue;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use crate::test_support::{HANG_GUARD, block_on_bounded, bounded};
/// Never reached in a test, so only `ctx:set_deadline` narrows it.
const PROMPT_CALL_BUDGET: Duration = Duration::from_secs(600);
const PROMPT_CALL: &str = "probe";
const PROMPT_PROBE: &str = r#"
        return function()
            assert(ctx:set_deadline(1))
            return permission_prompt(ctx, { tool = "probe", scopes = { "probe" } })
        end
    "#;

#[test_case::test_case(false; "answered")]
#[test_case::test_case(true; "withdrawn_by_a_move")]
fn set_deadline_is_paused_by_permission_prompt(moves: bool) {
    let lua = Lua::new();
    let (event_tx, events) = flume::unbounded();
    let answers = AnswerRouter::default();
    let mut tctx = stub_ctx(&AgentMode::Build);
    tctx.permissions = Arc::new(PermissionManager::new(
        PermissionsConfig::default(),
        tctx.cwd.clone(),
        ProjectConfig::for_project(&tctx.cwd),
        Arc::default(),
    ));
    tctx.event_tx = EventSender::new(event_tx);
    tctx.answers = Some(answers.clone());
    tctx.execution_agent_id = Some(AgentId::generate());
    let outermost = stub_call(PROMPT_CALL, &tctx.event_tx);
    tctx.call = Some(Arc::clone(&outermost));
    tctx.call = Some(tool_dispatch::nested_call(&tctx, PROMPT_CALL, &json!({})));
    tctx.deadline = Deadline::after(PROMPT_CALL_BUDGET);
    let mut cell = TaskCell::new(CancelToken::none(), None, None);
    *cell.deadline.get_mut() = tctx.deadline.clone();
    let scope = TaskScope::new(&lua, cell);
    let mut ctx = LuaCtx::handler(&tctx);
    ctx.bind_origin(scope.handle());
    lua.globals().set("ctx", ctx).unwrap();
    let prompt = lua
        .create_async_function(|lua, (ctx, opts): (UserDataRef<LuaCtx>, LuaValue)| {
            permission_prompt(lua, ctx, opts)
        })
        .unwrap();
    lua.globals().set("permission_prompt", prompt).unwrap();
    let probe: Function = lua.load(PROMPT_PROBE).eval().unwrap();

    smol::block_on(async {
        let mut call = Box::pin(probe.call_async::<Pair<bool>>(()));
        assert!(poll_once(call.as_mut()).await.is_none());
        let ask = events
            .try_iter()
            .find_map(|envelope: Envelope| match envelope.event {
                AgentEvent::PermissionRequest { ask, .. } => Some(ask),
                _ => None,
            })
            .expect("expected permission request");
        let task_deadline = lock_cell(scope.handle()).deadline.borrow().clone();
        assert!(task_deadline.instant() < tctx.deadline.instant());
        assert!(task_deadline.is_paused());

        let expected = if moves {
            outermost.move_home(MovedBy::User).unwrap();
            (None, Some(PermissionError::Moved.to_string()))
        } else {
            answers
                .answer(ask, PermissionAnswer::AllowOnce.encode())
                .unwrap();
            (Some(true), None)
        };
        assert_eq!(call.await.unwrap(), expected);
        assert!(!task_deadline.is_paused());
    });
}

#[test_case::test_case("{}", Some(json!([])); "empty_table")]
#[test_case::test_case("{{ name = 'read' }}", Some(json!([{ "name": "read" }])); "sequence")]
#[test_case::test_case("{ name = 'read' }", None; "map_rejected")]
#[test_case::test_case("'read'", None; "scalar_rejected")]
fn request_tools_normalizes_only_sequence_tables(source: &str, expected: Option<Value>) {
    let lua = Lua::new();
    let value: LuaValue = lua.load(format!("return {source}")).eval().unwrap();
    let result =
        crate::api::util::lua_serde::from_lua::<LuaJson>(value).and_then(request_tools_json);
    match expected {
        Some(expected) => assert_eq!(result.unwrap(), expected),
        None => assert!(result.is_err()),
    }
}

fn canned_reply(text: &str) -> StreamResponse {
    canned_reply_with_usage(text, TokenUsage::default())
}

pub(super) fn canned_reply_with_usage(text: &str, usage: TokenUsage) -> StreamResponse {
    StreamResponse {
        message: Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text { text: text.into() }],
            ..Default::default()
        },
        usage,
        stop_reason: Some(StopReason::EndTurn),
    }
}

/// `inherit_provider` must select the reuse branch even when `model_spec`
/// is present, so a test-side wrapper can drive a real spawned session
/// through the parent provider instead of building one from the spec
/// (which would hit the network).
#[test]
fn inherit_provider_selects_reuse_branch_over_model_spec() {
    let ctx = stub_ctx(&AgentMode::Build);
    let parent_model = ctx.model.id.clone();
    let parent_provider = Arc::clone(&ctx.provider);
    let agent = AgentContext::from(&ctx);

    let (model, provider) = smol::block_on(build_session_provider(
        Some(&ModelId::new("anthropic", "claude-opus-4-20250514")),
        true,
        &agent,
        None,
    ))
    .unwrap();

    assert!(
        Arc::ptr_eq(&provider, &parent_provider),
        "must reuse parent provider"
    );
    assert_eq!(model.id, parent_model, "must reuse parent model");
}

#[test]
fn absent_model_spec_reuses_parent_provider() {
    let ctx = stub_ctx(&AgentMode::Build);
    let parent_provider = Arc::clone(&ctx.provider);
    let agent = AgentContext::from(&ctx);

    let (_, provider) = smol::block_on(build_session_provider(None, false, &agent, None)).unwrap();
    assert!(Arc::ptr_eq(&provider, &parent_provider));
}

fn call(src: &str, input: JsonValue) -> Result<String, String> {
    let lua = Lua::new();
    let f: Function = lua.load(src).eval().unwrap();
    let commit = Arc::new(Mutex::new(None));
    let tool = LuaLocalTool {
        lua: lua.weak(),
        handler: lua.create_registry_value(f).unwrap(),
        owner: None,
        capture_input: false,
    };
    tool.call(&input, Some(&commit))
}

#[test]
fn local_tool_handler_result_conventions() {
    let input = json!({"x": "1"});
    assert_eq!(
        call("function(v) return 'ok:' .. v.x end", input.clone()),
        Ok("ok:1".into())
    );
    assert_eq!(
        call("function() return nil, 'bad' end", input.clone()),
        Err("bad".into())
    );
    assert_eq!(
        call("function() end", input.clone()),
        Err(crate::api::util::convert::NIL_TOOL_RESULT_ERR.into())
    );
    let raised = call("function() error('boom') end", input.clone()).unwrap_err();
    assert!(raised.contains("boom"), "got: {raised}");
    let wrong = call("function() return 42 end", input).unwrap_err();
    assert!(wrong.contains("expected string"), "got: {wrong}");
}

const RUN_ID: u64 = 7;
const PARENT_ID: &str = "task-1";
const FIRST_USAGE: TokenUsage = tokens(100, 20);
const SECOND_USAGE: TokenUsage = tokens(50, 10);
const CUMULATIVE_USAGE: TokenUsage = tokens(150, 30);
const DONE_USAGE: TokenUsage = CUMULATIVE_USAGE;

const fn tokens(input: u32, output: u32) -> TokenUsage {
    TokenUsage {
        input,
        output,
        cache_creation: 0,
        cache_read: 0,
    }
}

fn envelope(event: AgentEvent) -> Envelope {
    Envelope {
        event,
        subagent: None,
        identity: None,
    }
}

fn turn(usage: TokenUsage, cost: f64) -> AgentEvent {
    AgentEvent::TurnComplete(Box::new(TurnCompleteEvent {
        message: Message::default(),
        usage,
        model: ModelId::new("test", "model"),
        cost: Some(cost),
        context_size: None,
        context_window: 0,
    }))
}

/// Replaces the history with one message, like a strategy calling
/// `replace_history` once.
struct ReplaceWith(&'static str);

impl CompactionStrategy for ReplaceWith {
    fn run<'a>(
        &'a self,
        call: CompactionCall,
    ) -> BoxFuture<'a, Result<CompactionReplacement, CompactionError>> {
        Box::pin(async move {
            call.invocation.record(CompactionReplacement {
                messages: vec![Message::user(self.0.into())],
                reason: DEFAULT_REPLACE_REASON.into(),
                continue_message: ContinueMessage::Default,
            })?;
            call.invocation.take_replacement()
        })
    }
}

#[test_case::test_case(false; "missing_policy_rejected")]
#[test_case::test_case(true; "child_history_compacted")]
fn lua_compaction_uses_common_backend(configured: bool) {
    smol::block_on(async {
        const SUMMARY: &str = "compacted child history";
        let provider = Arc::new(StreamOnceProvider::new_replies(Vec::new()));
        let (actor, state, session, _events) = session_with_provider(provider, None);
        let params = state.params.get().unwrap();
        params
            .registry
            .set_compaction_strategy(ReplaceWith(SUMMARY));
        let policy = configured.then(|| {
            Arc::new(EffectiveAgentConfig::new(
                RunSettings {
                    provider: Arc::clone(&params.provider),
                    model: params.model.clone(),
                    fast: false,
                    workflow: false,
                    thinking: Default::default(),
                },
                AgentMode::Build,
            ))
        });
        let (_, cancel_reason) = makima_agent::ReasonedCancelToken::new();
        let context = TurnContext {
            cancel_reason,
            policy,
            ..turn_context(params.agent_id)
        };
        let mut history = History::new(vec![
            Message::user("original child prompt".into()),
            Message {
                role: makima_providers::Role::Assistant,
                content: vec![makima_providers::ContentBlock::Text {
                    text: "original child answer".into(),
                }],
                ..Default::default()
            },
        ]);
        let original = serde_json::to_value(history.as_slice()).unwrap();
        let result = LuaActorBackend::new(Arc::clone(&state), None, None)
            .run_compact(ActorHistory::new(&mut history), context, None)
            .await;
        let BackendResult::Compacted(report, Some(_)) = result else {
            panic!("compaction must report on the session's events");
        };
        if configured {
            assert!(matches!(
                report.outcome,
                CompactionOutcome::Completed { .. }
            ));
            assert_eq!(history.as_slice()[0].first_text_content(), Some(SUMMARY));
        } else {
            assert_eq!(
                report.outcome,
                CompactionOutcome::failed(COMPACT_CONFIG_MISSING_ERR)
            );
            assert_eq!(serde_json::to_value(history.as_slice()).unwrap(), original);
        }
        actor.close();
        drop(session);
    });
}

/// A provider that never resolves, so a running turn parks until its
/// cancel fires. Deterministic for close/cancel tests.
pub(super) struct HangingProvider;

impl Provider for HangingProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        _tools: &'a Value,
        _event_tx: &'a flume::Sender<ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            std::future::pending::<()>().await;
            unreachable!()
        })
    }
}

pub(super) struct BackendFixture {
    pub(super) actor: Arc<AgentActorHandle>,
    pub(super) state: Arc<LuaActorState>,
}

impl BackendFixture {
    pub(super) fn close_controlled(&self) {
        self.state.notify_closed_ordered();
        self.actor.close();
    }
}

impl Drop for BackendFixture {
    fn drop(&mut self) {
        self.close_controlled();
    }
}

/// A backend fixture whose provider parks until cancellation.
fn canned_state() -> (
    Arc<AgentActorHandle>,
    Arc<LuaActorState>,
    BackendFixture,
    flume::Receiver<Envelope>,
) {
    session_with_provider(Arc::new(HangingProvider), None)
}

/// A provider whose turns answer with one canned reply.
pub(super) struct StreamOnceProvider {
    replies: Mutex<Vec<StreamResponse>>,
    tools: Mutex<Vec<Value>>,
}

impl StreamOnceProvider {
    pub(super) fn new_replies(replies: Vec<StreamResponse>) -> Self {
        Self {
            replies: Mutex::new(replies),
            tools: Mutex::default(),
        }
    }
}

impl Provider for StreamOnceProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        tools: &'a Value,
        _event_tx: &'a flume::Sender<ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            self.tools.lock().unwrap().push(tools.clone());
            let mut replies = self.replies.lock().unwrap();
            assert!(!replies.is_empty(), "no more canned replies");
            Ok(replies.remove(0))
        })
    }
}

/// Rebuild a canned state with a working provider, so an admitted turn
/// actually executes.
pub(super) fn session_with_provider(
    provider: Arc<dyn Provider>,
    relay_gate: Option<flume::Receiver<()>>,
) -> (
    Arc<AgentActorHandle>,
    Arc<LuaActorState>,
    BackendFixture,
    flume::Receiver<Envelope>,
) {
    session_with_provider_and_parent(provider, relay_gate, None)
}

pub(super) fn session_with_provider_for_agent(
    provider: Arc<dyn Provider>,
    agent_id: AgentId,
) -> (
    Arc<AgentActorHandle>,
    Arc<LuaActorState>,
    BackendFixture,
    flume::Receiver<Envelope>,
) {
    session_fixture(provider, None, None, agent_id, None)
}

fn session_with_provider_and_parent(
    provider: Arc<dyn Provider>,
    relay_gate: Option<flume::Receiver<()>>,
    parent_raw_tx: Option<flume::Sender<Envelope>>,
) -> (
    Arc<AgentActorHandle>,
    Arc<LuaActorState>,
    BackendFixture,
    flume::Receiver<Envelope>,
) {
    session_fixture(
        provider,
        relay_gate,
        parent_raw_tx,
        AgentId::generate(),
        None,
    )
}

fn session_fixture(
    provider: Arc<dyn Provider>,
    relay_gate: Option<flume::Receiver<()>>,
    parent_raw_tx: Option<flume::Sender<Envelope>>,
    agent_id: AgentId,
    mcp: Option<McpSession>,
) -> (
    Arc<AgentActorHandle>,
    Arc<LuaActorState>,
    BackendFixture,
    flume::Receiver<Envelope>,
) {
    let (fallback_tx, parent_rx) = flume::unbounded();
    let parent_raw_tx = parent_raw_tx.unwrap_or(fallback_tx);
    let (chip_raw_tx, relay) = match relay_gate {
        Some(gate) => {
            let (sub_tx, sub_rx) = flume::unbounded();
            (sub_tx, Some((sub_rx, gate)))
        }
        None => (parent_raw_tx.clone(), None),
    };
    let ui_id = "task-1".to_owned();
    let mut template = stub_ctx(&AgentMode::Build);
    template.answers = Some(AnswerRouter::default());
    template.execution_agent_id = Some(agent_id);
    let ctx = AgentContext::from(&template);
    let params = AgentParams {
        agent_id,
        provider,
        model: ctx.model.as_ref().clone(),
        config: ctx.config.clone(),
        tool_output_lines: makima_config::ToolOutputLines::default(),
        permissions: Arc::clone(&ctx.permissions),
        session_id: ctx.session_id.clone(),
        mailbox: None,
        timeouts: ctx.timeouts,
        file_tracker: FileReadTracker::fresh(),
        prompt_slots: Arc::clone(&ctx.prompt_slots),
        root_context: ctx.root_context.clone(),
        modes: Arc::clone(&ctx.modes),
        subagent_cancels: Arc::new(CancelMap::new()),
        registry: Arc::clone(makima_agent::tools::ToolRegistry::global()),
        audience: ToolAudience::GENERAL_SUB,
        question_mode: ctx.question_mode,
        interactive_reauth: ctx.interactive_reauth,
        model_policy: Arc::clone(&ctx.model_policy),
        providers: Arc::clone(&ctx.providers),
        file_write_locks: Arc::clone(&ctx.file_write_locks),
        offload: ctx.offload.clone(),
        managed_turn: None,
    };
    let state = Arc::new(LuaActorState {
        template: OnceLock::from(template),
        params: OnceLock::from(params),
        prompt_slots: PromptSlotSource::default(),
        custom_system: String::new(),
        replace_system: false,
        tools: RequestTools::default(),
        opts: makima_providers::ModelSettings {
            thinking: ThinkingConfig::Off,
            fast: false,
        },
        mcp,
        chip_event_tx: EventSender::new(chip_raw_tx),
        ui_id: ui_id.clone(),
        parent_event_tx: EventSender::with_identity(
            parent_raw_tx.clone(),
            Some(makima_agent::ActorWorkIdentity::new(
                agent_id,
                makima_agent::ActorWorkKind::Turn {
                    operation_id: 0,
                    turn_id: makima_agent::TurnId::generate(),
                },
                RUN_ID,
            )),
        ),
        parent_agent_id: None,
        auto_deliver: true,
        silent: false,
        subagent_info: Arc::new(OnceLock::new()),
        local_tools: LocalTools::default(),
        structured: None,
        name: "probe".to_owned(),
        commit: Arc::new(Mutex::new(None)),
        start: Instant::now(),
        history_relayed: std::sync::atomic::AtomicBool::new(false),
        close_notified: std::sync::atomic::AtomicBool::new(false),
        relay_snapshot: Mutex::default(),
        detached: AtomicBool::new(false),
        frozen: None,
    });
    if let Some((sub_rx, gate)) = relay {
        let relay = relay_session_events_scoped(
            sub_rx,
            EventSender::with_identity(
                parent_raw_tx.clone(),
                Some(makima_agent::ActorWorkIdentity::new(
                    agent_id,
                    makima_agent::ActorWorkKind::Turn {
                        operation_id: 0,
                        turn_id: makima_agent::TurnId::generate(),
                    },
                    RUN_ID,
                )),
            ),
            Arc::clone(&state.subagent_info),
            None,
            false,
            None,
        );
        smol::spawn(async move {
            let _ = gate.recv_async().await;
            relay.await;
        })
        .detach();
    }
    let settings = {
        let params = state.params.get().unwrap();
        RunSettings {
            provider: Arc::clone(&params.provider),
            model: params.model.clone(),
            fast: false,
            workflow: false,
            thinking: Default::default(),
        }
    };
    let (actor, task) = AgentActorHandle::spawn(
        agent_id,
        Vec::new(),
        None,
        Box::new(LuaActorBackend::new(Arc::clone(&state), None, None)),
    );
    task.detach();
    actor
        .initialize_config(
            EffectiveAgentConfig::new(settings, AgentMode::Build)
                .with_context(AgentContextSnapshot::new(ctx.cwd.clone())),
        )
        .unwrap();
    let actor = Arc::new(actor);
    let sess = BackendFixture {
        actor: Arc::clone(&actor),
        state: Arc::clone(&state),
    };
    (actor, state, sess, parent_rx)
}

fn admit(actor: &AgentActorHandle, message: &str) -> TurnTicket {
    actor
        .submit(
            AgentInput {
                message: message.to_owned(),
                images: Vec::new(),
                preamble: Vec::new(),
                prompt: None,
                resend: None,
            },
            None,
            String::new(),
            SubmitWhen::Queue.into(),
        )
        .unwrap()
}

fn turn_context(agent_id: AgentId) -> TurnContext {
    let turn_id = TurnId::generate();
    TurnContext {
        agent_id,
        turn_id: None,
        output: Default::default(),
        provenance: Default::default(),
        cancel: CancelToken::none(),
        cancel_reason: ReasonedCancelToken::none(),
        work: makima_agent::ActorWorkIdentity::new(
            agent_id,
            makima_agent::ActorWorkKind::Turn {
                operation_id: 0,
                turn_id,
            },
            0,
        ),
        generation: 0,
        policy: None,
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

struct MissingPolicyBackend(LuaActorBackend);

impl ActorBackend for MissingPolicyBackend {
    fn run_turn<'a>(
        &'a mut self,
        history: ActorHistory<'a>,
        mut context: TurnContext,
        input: AgentInput,
        work: WorkKind,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        assert!(context.managed_turn.is_some());
        context.policy = None;
        self.0.run_turn(history, context, input, work)
    }

    fn run_compact<'a>(
        &'a mut self,
        history: ActorHistory<'a>,
        context: TurnContext,
        instructions: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        self.0.run_compact(history, context, instructions)
    }
}

#[test]
fn managed_missing_policy_returns_visible_failure_without_provider_request() {
    smol::block_on(async {
        let provider: Arc<dyn Provider> = Arc::new(HangingProvider);
        let (_unused_actor, state, _session, _events) = session_with_provider(provider, None);
        let params = state.params.get().unwrap();
        let config = EffectiveAgentConfig::new(
            RunSettings {
                provider: Arc::clone(&params.provider),
                model: params.model.clone(),
                thinking: ThinkingConfig::Off,
                fast: false,
                workflow: false,
            },
            AgentMode::Build,
        );
        let manager = makima_agent::AgentManagerHandle::new(Default::default()).unwrap();
        let root = manager
            .create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<_, String>(Box::new(MissingPolicyBackend(LuaActorBackend::new(
                    Arc::clone(&state),
                    None,
                    None,
                ))) as Box<dyn ActorBackend>)
            })
            .await
            .unwrap();
        let ticket = admit(&root.actor().unwrap(), "missing policy");
        let outcome = ticket.wait().await;
        assert!(matches!(outcome, TurnOutcome::Failed { .. }));
        let result = ticket.peek_result().unwrap();
        assert!(
            matches!(&result.outcome, TurnOutcome::Failed { failure, .. }
                if failure.diagnostic == MANAGED_POLICY_MISSING_ERR)
        );
        manager.shutdown(HANG_GUARD).await;
    });
}

#[test]
fn invocation_guard_rejects_transfer_and_retirement() {
    const WRONG_INVOCATION: &str = "context belongs to another invocation";
    const EXPIRED_INVOCATION: &str = AgentApiError::InvocationExpired.message();
    let lua = Lua::new();
    let scope = crate::runtime::TaskScope::detached(&lua);
    let guard = InvocationGuard::capture(&lua).unwrap();
    {
        let _other = crate::runtime::TaskScope::detached(&lua);
        assert_eq!(guard.validate(&lua).unwrap_err(), WRONG_INVOCATION);
    }
    assert!(guard.validate(&lua).is_ok());
    drop(scope);
    assert_eq!(guard.validate(&lua).unwrap_err(), EXPIRED_INVOCATION);
}

#[test]
fn send_returns_during_policy_update() {
    smol::block_on(async {
        const MESSAGE: &str = "queued";
        const REPLY: &str = "accepted";
        let provider: Arc<dyn Provider> =
            Arc::new(StreamOnceProvider::new_replies(vec![canned_reply(REPLY)]));
        let (actor, _, _fixture, _rx) = session_with_provider(provider, None);
        let reservation = actor.reserve_prepared_operation(None).unwrap();
        let ticket = admit(&actor, MESSAGE);
        assert!(ticket.peek().is_none());
        drop(reservation);
        while actor.snapshot().latest.is_none() {
            smol::future::yield_now().await;
        }
        assert!(matches!(
            actor.snapshot().latest,
            Some(TurnOutcome::Completed { .. })
        ));
    });
}

#[test]
fn lua_prompt_runs_consecutive_turns_through_actor_backend() {
    smol::block_on(async {
        const FIRST_REPLY: &str = "first answer";
        const SECOND_REPLY: &str = "second answer";
        let provider: Arc<dyn Provider> = Arc::new(StreamOnceProvider::new_replies(vec![
            canned_reply_with_usage(FIRST_REPLY, FIRST_USAGE),
            canned_reply_with_usage(SECOND_REPLY, SECOND_USAGE),
        ]));
        let (actor, _, _fixture, _events) = session_with_provider(provider, None);
        let first = admit(&actor, "first request").wait_result().await;
        assert_eq!(first.text, FIRST_REPLY);
        assert_eq!(first.outcome.usage(), FIRST_USAGE);
        let second = admit(&actor, "follow-up request").wait_result().await;
        assert_eq!(second.text, SECOND_REPLY);
        assert_eq!(second.outcome.usage(), SECOND_USAGE);
        assert_eq!(actor.snapshot().cumulative_usage, CUMULATIVE_USAGE);
    });
}

#[test]
fn prompt_survives_policy_update() {
    smol::block_on(async {
        const MESSAGE: &str = "queued prompt";
        const REPLY: &str = "accepted";
        let provider: Arc<dyn Provider> =
            Arc::new(StreamOnceProvider::new_replies(vec![canned_reply(REPLY)]));
        let (actor, _, _fixture, _rx) = session_with_provider(provider, None);
        let reservation = actor.reserve_prepared_operation(None).unwrap();
        let ticket = admit(&actor, MESSAGE);
        let mut pending = Box::pin(ticket.wait_result());
        assert!(
            futures_lite::future::poll_once(&mut pending)
                .await
                .is_none()
        );
        drop(reservation);
        let result = pending.await;
        assert_eq!(result.text, REPLY);
        assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
    });
}

#[test]
fn close_rejects_new_admission_and_closes_actor() {
    let (actor, _, _sess, _rx) = canned_state();
    actor.close();
    assert!(matches!(actor.snapshot().lifecycle, ActorLifecycle::Closed));
    assert!(
        actor
            .submit(
                AgentInput {
                    message: "rejected".into(),
                    images: Vec::new(),
                    preamble: Vec::new(),
                    prompt: None,
                    resend: None,
                },
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .is_err()
    );
}

#[test]
fn admitted_and_closed_turn_resolves_as_cancelled() {
    let (actor, _, _sess, _rx) = canned_state();
    let ticket = admit(&actor, "waiting");
    let turn_id = ticket.turn_id();
    actor.close();
    let outcome = smol::block_on(ticket.wait());
    assert!(matches!(
        outcome,
        TurnOutcome::Cancelled { turn_id: id, reason: TurnCancellationReason::Closed, .. }
            if id == turn_id
    ));
}

#[test]
fn executed_cancelled_turn_relays_history_once() {
    struct StartedProvider(flume::Sender<()>);
    impl Provider for StartedProvider {
        fn stream_message<'a>(
            &'a self,
            _model: &'a Model,
            _messages: &'a [Message],
            _system: &'a str,
            _tools: &'a Value,
            _event_tx: &'a flume::Sender<ProviderEvent>,
            _opts: ModelSettings,
            _session_id: Option<&'a SessionRef>,
            _invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async move {
                self.0.send(()).unwrap();
                std::future::pending().await
            })
        }
    }
    let (started_tx, started_rx) = flume::bounded(1);
    let (actor, state, sess, parent_rx) =
        session_with_provider(Arc::new(StartedProvider(started_tx)), None);
    let ticket = admit(&actor, "cancel me");
    block_on_bounded(started_rx.recv_async()).unwrap();
    sess.close_controlled();
    assert!(matches!(
        block_on_bounded(ticket.wait()),
        TurnOutcome::Cancelled {
            reason: TurnCancellationReason::Closed,
            ..
        }
    ));
    block_on_bounded(async {
        loop {
            let envelope = parent_rx.recv_async().await.unwrap();
            if let AgentEvent::SubagentHistory { history_epoch, .. } = envelope.event {
                assert_eq!(history_epoch, state.relay_snapshot.lock().unwrap().epoch);
                break;
            }
        }
    });
    assert!(
        parent_rx
            .drain()
            .all(|envelope| !matches!(envelope.event, AgentEvent::SubagentHistory { .. }))
    );
    sess.close_controlled();
    assert!(
        parent_rx
            .drain()
            .all(|e| !matches!(e.event, AgentEvent::SubagentHistory { .. }))
    );
}

#[test]
fn repeated_close_and_drop_emit_subagent_closed_once() {
    let provider: Arc<dyn Provider> = Arc::new(StreamOnceProvider::new_replies(vec![
        canned_reply_with_usage("done", FIRST_USAGE),
    ]));
    let (actor, _, sess, parent_rx) = session_with_provider(provider, None);
    let ticket = admit(&actor, "run me");
    assert!(matches!(
        smol::block_on(ticket.wait()),
        TurnOutcome::Completed { .. }
    ));
    let _ = parent_rx.drain().count();

    sess.close_controlled();
    sess.close_controlled();
    drop(sess);

    assert_eq!(
        parent_rx
            .drain()
            .filter(|envelope| matches!(envelope.event, AgentEvent::SubagentClosed))
            .count(),
        1,
        "close notification must be emitted once"
    );
}

#[test]
fn normal_close_follows_completed_child_events_through_relay() {
    const REPLY: &str = "ordered reply";

    smol::block_on(async {
        let (release_tx, release_rx) = flume::bounded(1);
        let provider: Arc<dyn Provider> = Arc::new(StreamOnceProvider::new_replies(vec![
            canned_reply_with_usage(REPLY, FIRST_USAGE),
        ]));
        let (actor, _, sess, parent_rx) = session_with_provider(provider, Some(release_rx));
        let ticket = admit(&actor, "run me");

        assert!(matches!(ticket.wait().await, TurnOutcome::Completed { .. }));
        let before_close = parent_rx.drain().collect::<Vec<_>>();
        assert!(
            before_close
                .iter()
                .all(|envelope| matches!(envelope.event, AgentEvent::SubagentHistory { .. }))
        );

        sess.close_controlled();
        sess.close_controlled();
        assert!(matches!(actor.snapshot().lifecycle, ActorLifecycle::Closed));
        assert!(
            actor
                .submit(
                    AgentInput {
                        message: "rejected".into(),
                        images: Vec::new(),
                        preamble: Vec::new(),
                        prompt: None,
                        resend: None,
                    },
                    None,
                    String::new(),
                    SubmitWhen::Queue.into()
                )
                .is_err()
        );
        assert!(
            parent_rx.is_empty(),
            "normal close must not bypass the relay"
        );

        release_tx.send(()).unwrap();
        let mut forwarded = Vec::new();
        bounded(async {
            loop {
                let envelope = parent_rx.recv_async().await.unwrap();
                let closed = matches!(envelope.event, AgentEvent::SubagentClosed);
                forwarded.push(envelope);
                if closed {
                    break;
                }
            }
        })
        .await;

        let text = forwarded.iter().find_map(|envelope| match &envelope.event {
            AgentEvent::TextDelta { text } => Some(text.as_str()),
            AgentEvent::TurnComplete(turn) => turn.message.content.iter().find_map(|block| {
                if let ContentBlock::Text { text } = block {
                    Some(text.as_str())
                } else {
                    None
                }
            }),
            _ => None,
        });
        assert_eq!(text, Some(REPLY));
        assert!(forwarded.iter().any(|envelope| matches!(
            envelope.event,
            AgentEvent::TurnOutcome(TurnOutcome::Completed { .. })
        )));
        assert!(matches!(
            forwarded.last().map(|envelope| &envelope.event),
            Some(AgentEvent::SubagentClosed)
        ));
        assert_eq!(
            forwarded
                .iter()
                .filter(|envelope| matches!(envelope.event, AgentEvent::SubagentClosed))
                .count(),
            1
        );

        drop(sess);
        smol::future::yield_now().await;
        assert!(parent_rx.is_empty(), "drop must not publish a second close");
    });
}

#[test]
fn close_retires_only_its_own_cancel_slot() {
    // Two sessions share one `ui_id`; retiring ours must leave the sibling
    // registration (and its entry) untouched.
    let map = Arc::new(CancelMap::new());
    let (own_trigger, _own_token) = CancelToken::new();
    let own_slot = map.insert("task-1".to_owned(), own_trigger);
    let (sibling_trigger, sibling_token) = CancelToken::new();
    let sibling_slot = map.insert("task-1".to_owned(), sibling_trigger);

    map.retire(&"task-1".to_owned(), own_slot);
    assert!(
        !sibling_token.is_cancelled(),
        "sibling must not be cancelled by our retire"
    );
    // A later CancelSubagent under the same id must still reach the sibling.
    map.cancel_or_precancel("task-1".to_owned());
    assert!(
        sibling_token.is_cancelled(),
        "sibling must still be cancellable after our retire"
    );
    map.retire(&"task-1".to_owned(), sibling_slot);
    map.remove(&"task-1".to_owned());
}

#[test]
fn reusable_actor_retains_parent_turn_event_sender_after_end_turn() {
    let provider: Arc<dyn Provider> =
        Arc::new(StreamOnceProvider::new_replies(vec![canned_reply(
            "child done",
        )]));
    let (turn_tx, turn_rx) = flume::unbounded();
    let (actor, _, session, _relayed) =
        session_with_provider_and_parent(provider, None, Some(turn_tx.clone()));
    let ticket = admit(&actor, "run me");
    let outcome = smol::block_on(ticket.wait());
    assert!(matches!(outcome, TurnOutcome::Completed { .. }));
    assert!(matches!(actor.snapshot().lifecycle, ActorLifecycle::Open));

    let root_outcome = TurnOutcome::completed(
        AgentId::generate(),
        TurnId::generate(),
        TokenUsage::default(),
        1,
        DoneReason::EndTurn,
    );
    turn_tx
        .send(Envelope {
            event: AgentEvent::TextDelta {
                text: "visible completion".into(),
            },
            subagent: None,
            identity: None,
        })
        .unwrap();
    turn_tx
        .send(Envelope {
            event: AgentEvent::TurnOutcome(root_outcome),
            subagent: None,
            identity: None,
        })
        .unwrap();
    drop(turn_tx);

    let (visible_tx, visible_rx) = flume::unbounded();
    let mut terminal_task = smol::spawn(async move {
        let mut terminal = None;
        while let Ok(envelope) = turn_rx.recv_async().await {
            if matches!(envelope.event, AgentEvent::TurnOutcome(_)) {
                terminal = Some(envelope);
            } else {
                visible_tx.send(envelope).unwrap();
            }
        }
        terminal
    });
    smol::block_on(async {
        while !matches!(
            visible_rx.recv_async().await.unwrap(),
            Envelope {
                event: AgentEvent::TextDelta { ref text },
                subagent: None,
                identity: None,
            } if text == "visible completion"
        ) {}
        assert!(
            futures_lite::future::poll_once(&mut terminal_task)
                .await
                .is_none(),
            "sender retention must reproduce the old disconnect wait"
        );
    });
    drop(terminal_task);
    drop(session);
}

#[test]
fn executed_completed_turns_accumulate_usage() {
    let provider: Arc<dyn Provider> = Arc::new(StreamOnceProvider::new_replies(vec![
        canned_reply_with_usage("the answer", FIRST_USAGE),
        canned_reply_with_usage("the follow-up", SECOND_USAGE),
    ]));
    let (actor, _, sess, parent_rx) = session_with_provider(provider, None);
    let first = admit(&actor, "run me");
    let first_id = first.turn_id();
    let first_outcome = smol::block_on(first.wait());
    assert!(matches!(
        first_outcome,
        TurnOutcome::Completed { turn_id, .. } if turn_id == first_id
    ));
    let first_result = first.peek_result().unwrap();
    assert_eq!(first_result.text, "the answer");
    assert!(matches!(
        first_result.outcome,
        TurnOutcome::Completed { .. }
    ));

    let second = admit(&actor, "follow up");
    let second_id = second.turn_id();
    let second_outcome = smol::block_on(second.wait());
    assert!(matches!(
        second_outcome,
        TurnOutcome::Completed { turn_id, .. } if turn_id == second_id
    ));
    assert_eq!(actor.snapshot().cumulative_usage, CUMULATIVE_USAGE);
    drop(sess);
    assert!(
        parent_rx
            .drain()
            .any(|e| matches!(e.event, AgentEvent::SubagentHistory { .. })),
        "completed run must surface history"
    );
}

#[test]
fn status_stays_running_while_turn_is_active_or_queued() {
    let (actor, _, sess, _rx) = canned_state();
    assert!(actor.snapshot().active_turn.is_none());
    assert_eq!(actor.snapshot().queued, 0);

    let _active = admit(&actor, "active");
    smol::block_on(async {
        while actor.snapshot().active_turn.is_none() {
            smol::future::yield_now().await;
        }
    });
    assert_eq!(actor.snapshot().queued, 0);

    let _queued = admit(&actor, "queued");
    assert!(actor.snapshot().active_turn.is_some());
    assert_eq!(
        actor.snapshot().queued,
        1,
        "a second admission waits behind the running turn"
    );
    drop(sess);
}

const MCP_TOOL: &str = "stub.tool";

/// A subagent whose one MCP server connects once the closure runs, and the
/// admission of {input}, made before that.
fn admitted_before_mcp(
    provider: Arc<dyn Provider>,
    input: &AgentInput,
) -> (
    BackendFixture,
    Arc<EffectiveAgentConfig>,
    TurnAdmissionSnapshot,
    impl FnOnce() + use<>,
    flume::Receiver<Envelope>,
) {
    let (mcp, publish, _commands) = gated_session(&[(MCP_TOOL, "")]);
    let (actor, state, session, events) =
        session_fixture(provider, None, None, AgentId::generate(), Some(mcp));
    let config = actor.effective_config().unwrap();
    let prepare = LuaActorBackend::new(state, None, None)
        .admission_preparation()
        .unwrap();
    let mut admission = prepare(input, Some(&config));
    // The servers are all that is left to wait for.
    Arc::make_mut(admission.prompt_inputs.as_mut().unwrap()).ready = Some(ResolvedPromptInputs {
        slots: Arc::default(),
        slots_error: None,
    });
    (session, config, admission, publish, events)
}

fn has_mcp_tool(tools: &Value) -> bool {
    let wire_name = wire_tool_name(MCP_TOOL);
    tools
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["name"] == *wire_name)
}

#[test]
fn a_subagent_waits_for_the_mcp_tools() {
    block_on_bounded(async {
        let provider = Arc::new(StreamOnceProvider::new_replies(vec![canned_reply("done")]));
        let input = AgentInput::new("go".into(), Vec::new());
        let (session, config, admission, publish, _events) =
            admitted_before_mcp(provider.clone(), &input);
        let mut context = turn_context(session.actor.agent_id());
        context.policy = Some(config);
        context.admission = Some(admission);
        let mut history = History::new(Vec::new());
        let mut backend = LuaActorBackend::new(Arc::clone(&session.state), None, None);
        let mut turn = backend.run_turn(
            ActorHistory::new(&mut history),
            context,
            input,
            WorkKind::Turn,
        );
        assert!(poll_once(&mut turn).await.is_none());
        assert!(provider.tools.lock().unwrap().is_empty());
        publish();
        assert!(matches!(
            turn.await,
            BackendResult::EnteredRun(TurnOutcome::Completed { .. })
        ));
        let requests = provider.tools.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(has_mcp_tool(&requests[0]), "{requests:?}");
    });
}

#[test]
fn a_fork_of_a_subagent_waits_for_the_mcp_tools() {
    block_on_bounded(async {
        let provider = Arc::new(StreamOnceProvider::new_replies(Vec::new()));
        let input = AgentInput::new(String::new(), Vec::new());
        let (session, policy, admission, publish, _events) = admitted_before_mcp(provider, &input);
        let mut assembly = Box::pin(session.state.assemble(RequestAssembly {
            agent_id: session.actor.agent_id(),
            policy,
            admission,
            managed_turn: None,
            manager: None,
            prefix: Default::default(),
        }));
        assert!(poll_once(&mut assembly).await.is_none());
        publish();
        let request = assembly.await.unwrap();
        assert!(has_mcp_tool(&request.schemas), "{}", request.schemas);
    });
}

#[test]
fn a_subagent_keeps_the_input_of_a_cancelled_wait() {
    const FIRST: &str = "go";
    const JOINED: &str = "and this";
    block_on_bounded(async {
        let (mcp, _publish, _commands) = gated_session(&[]);
        let provider = Arc::new(StreamOnceProvider::new_replies(Vec::new()));
        let (actor, state, session, _events) =
            session_fixture(provider.clone(), None, None, AgentId::generate(), Some(mcp));
        let events = actor.subscribe_events();
        let submit = |message: &str| {
            actor
                .submit(
                    AgentInput::new(message.into(), Vec::new()),
                    None,
                    String::new(),
                    SubmitWhen::Join.into(),
                )
                .unwrap()
        };
        let ticket = submit(FIRST);
        while !matches!(events.recv_async().await.unwrap(), ActorEvent::Start { .. }) {}
        assert_eq!(submit(JOINED).turn_id(), ticket.turn_id());
        actor.cancel_turn(ticket.turn_id()).unwrap();
        assert!(matches!(ticket.wait().await, TurnOutcome::Cancelled { .. }));
        let history = state.relay_snapshot.lock().unwrap().clone();
        let shown: Vec<_> = history.messages.iter().map(Message::user_text).collect();
        assert_eq!(shown, [Some(FIRST), Some(JOINED), None]);
        assert!(provider.tools.lock().unwrap().is_empty());
        drop(session);
        actor.shutdown();
    });
}

#[test]
fn lua_backend_prepares_mode_at_admission() {
    let provider: Arc<dyn Provider> = Arc::new(StreamOnceProvider::new_replies(vec![]));
    let (actor, state, session, _events) = session_with_provider(provider, None);
    let modes = &state.params.get().unwrap().modes;
    modes
        .define(makima_agent::ModeDefSpec {
            name: "build".into(),
            system_prompt: Some("before".into()),
            ..Default::default()
        })
        .unwrap();
    let backend = LuaActorBackend::new(Arc::clone(&state), None, None);
    let prepare = backend.admission_preparation().unwrap();
    let input = AgentInput::new("queued".into(), Vec::new());
    let admitted = prepare(&input, None);
    let params = state.params.get().unwrap();
    let config = EffectiveAgentConfig::new(
        RunSettings {
            provider: Arc::clone(&params.provider),
            model: params.model.clone(),
            thinking: ThinkingConfig::Off,
            fast: false,
            workflow: false,
        },
        AgentMode::Build,
    )
    .with_mode_def(admitted.mode_def.as_deref().cloned());
    modes
        .define(makima_agent::ModeDefSpec {
            name: "build".into(),
            system_prompt: Some("after".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        prepare(&input, Some(&config)).mode_def.as_deref(),
        admitted.mode_def.as_deref(),
    );
    assert_eq!(
        admitted.mode_def.as_ref().unwrap().system_prompt.as_deref(),
        Some("before")
    );
    assert_eq!(
        prepare(&input, None)
            .mode_def
            .as_ref()
            .unwrap()
            .system_prompt
            .as_deref(),
        Some("after")
    );
    drop(session);
    actor.shutdown();
}

#[test]
fn lua_admission_pins_cwd_and_tool_inheritance() {
    let directory = tempfile::tempdir().unwrap();
    let provider: Arc<dyn Provider> = Arc::new(StreamOnceProvider::new_replies(vec![]));
    let (actor, state, session, _events) = session_with_provider(provider, None);
    let params = state.params.get().unwrap();
    let config = EffectiveAgentConfig::new(
        RunSettings {
            provider: Arc::clone(&params.provider),
            model: params.model.clone(),
            thinking: ThinkingConfig::Off,
            fast: false,
            workflow: false,
        },
        AgentMode::Build,
    )
    .with_context(AgentContextSnapshot::new(directory.path().into()));
    let input = AgentInput::new("queued".into(), Vec::new());
    let prepare = LuaActorBackend::new(Arc::clone(&state), None, None)
        .admission_preparation()
        .unwrap();
    let admitted = prepare(&input, Some(&config));
    let inputs = admitted.prompt_inputs.as_ref().unwrap();
    assert_eq!(inputs.cwd, directory.path());
    let mut history = History::new(Vec::new());
    let agent = Agent::new(
        params.clone(),
        AgentRunParams {
            history: ActorHistory::new(&mut history),
            system: String::new(),
            event_tx: state.chip_event_tx.clone(),
            tools: state.tools.clone(),
        },
    )
    .with_admission(Some(admitted.clone()));
    let inherited = AgentContext::from(&agent.tool_context().unwrap());
    assert_eq!(inherited.cwd, directory.path());
    drop(session);
    actor.shutdown();
}

#[test]
fn failed_turn_keeps_session_open_for_later_turn() {
    let fail = Arc::new(FailOnceProvider::default());
    let provider: Arc<dyn Provider> = fail.clone();
    let (actor, _, sess, parent_rx) = session_with_provider(provider, None);

    let ticket = admit(&actor, "fail this turn");
    let turn_id = ticket.turn_id();
    let failed = smol::block_on(ticket.wait());
    assert!(matches!(
        failed,
        TurnOutcome::Failed { turn_id: id, .. } if id == turn_id
    ));
    let TurnOutcome::Failed { failure, .. } = ticket.peek_result().unwrap().outcome else {
        panic!("failed turn must retain a failure outcome");
    };
    assert!(
        !failure.diagnostic.is_empty(),
        "failed turn must present an error"
    );

    let recovered = admit(&actor, "reuse the same session");
    let recovered_id = recovered.turn_id();
    let outcome = smol::block_on(recovered.wait());
    assert!(matches!(
        outcome,
        TurnOutcome::Completed { turn_id: id, .. } if id == recovered_id
    ));
    assert!(matches!(actor.snapshot().lifecycle, ActorLifecycle::Open));
    sess.close_controlled();
    assert_eq!(
        parent_rx
            .drain()
            .filter(|e| matches!(e.event, AgentEvent::SubagentHistory { .. }))
            .count(),
        2,
        "each executed turn relays history once"
    );
    sess.close_controlled();
    assert!(
        parent_rx
            .drain()
            .all(|e| !matches!(e.event, AgentEvent::SubagentHistory { .. }))
    );
}

#[test]
fn prompt_result_preserves_partial_text_and_captured_output_with_error() {
    const FAILURE: &str = "provider failed";
    const PARTIAL: &str = "partial output";
    const CALL: [&str; 3] = ["call_1", "bash", "cargo test"];
    let lua = Lua::new();
    let view = handles::projection::TurnResultView::from(&TurnResult {
        outcome: TurnOutcome::failed(
            AgentId::generate(),
            TurnId::generate(),
            TokenUsage::default(),
            1,
            makima_agent::TurnFailure {
                kind: makima_agent::TurnFailureKind::Provider,
                diagnostic: FAILURE.into(),
                user_message: FAILURE.into(),
                retryable: false,
            },
        ),
        text: PARTIAL.into(),
        output: vec![json!({ "answer": 42 })],
        provenance: Default::default(),
        duration_ms: 0,
        background_calls: vec![StoredCall {
            tool_use_id: CALL[0].into(),
            tool: CALL[1].into(),
            summary: CALL[2].into(),
        }],
    });
    let LuaValue::Table(result) = crate::api::util::lua_serde::to_lua(&lua, &view).unwrap() else {
        panic!("turn result is not a table");
    };
    assert_eq!(result.get::<String>("text").unwrap(), PARTIAL);
    assert_eq!(
        result
            .get::<Table>("captured")
            .unwrap()
            .get::<u32>("answer")
            .unwrap(),
        42
    );
    assert_eq!(result.get::<String>("status").unwrap(), "failed");
    let error = result.get::<Table>("error").unwrap();
    assert_eq!(error.get::<String>("kind").unwrap(), "provider");
    assert_eq!(error.get::<String>("message").unwrap(), FAILURE);
    let calls = result.get::<Table>("background_calls").unwrap();
    assert_eq!(calls.raw_len(), 1);
    let call = calls.get::<Table>(1).unwrap();
    assert_eq!(
        ["id", "tool", "summary"].map(|field| call.get::<String>(field).unwrap()),
        CALL
    );
}

struct FailOnceProvider {
    calls: AtomicUsize,
}

impl Default for FailOnceProvider {
    fn default() -> Self {
        Self {
            calls: AtomicUsize::new(0),
        }
    }
}

impl Provider for FailOnceProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        _tools: &'a Value,
        _event_tx: &'a flume::Sender<ProviderEvent>,
        _opts: ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(AgentError::Config {
                    message: "provider failed".into(),
                })
            } else {
                Ok(canned_reply("recovered on the same session"))
            }
        })
    }
}

#[test]
fn relay_session_events_count_the_usage_of_an_agent_on_its_call() {
    let (sub_tx, sub_rx) = flume::unbounded();
    let (parent_raw_tx, parent_rx) = flume::unbounded();
    let subagent_info = Arc::new(OnceLock::new());
    subagent_info
        .set(SubagentInfo {
            agent_id: AgentId::generate(),
            parent_agent_id: None,
            parent_tool_use_id: PARENT_ID.into(),
            name: "research".into(),
            prompt: None,
            model: None,
            opts: None,
        })
        .unwrap();
    let call = Arc::new(CallFeed::of_ended(
        PARENT_ID,
        PARENT_ID.into(),
        EventSender::unheard(),
    ));
    let outcome = TurnOutcome::completed(
        AgentId::generate(),
        TurnId::generate(),
        DONE_USAGE,
        2,
        DoneReason::EndTurn,
    );

    for event in [
        turn(tokens(100, 20), 0.25),
        AgentEvent::CompactionDone {
            status: makima_agent::CompactionStatus::Completed,
            context_size: None,
            summary: None,
            error: None,
            cost: Some(1.0),
            reported: false,
        },
        turn(tokens(50, 10), 0.5),
        AgentEvent::TurnOutcome(outcome.clone()),
    ] {
        sub_tx.send(envelope(event)).unwrap();
    }
    drop(sub_tx);

    smol::block_on(relay_session_events_scoped(
        sub_rx,
        EventSender::new(parent_raw_tx),
        subagent_info,
        Some(Arc::clone(&call)),
        false,
        None,
    ));

    let total = tokens(50, 10).format_sum_cost(Some(1.75));
    assert_eq!(call.view().usage, Some(total));

    let forwarded = parent_rx.drain().collect::<Vec<_>>();
    assert_eq!(forwarded.len(), 4);
    assert!(forwarded.iter().all(|envelope| {
        envelope
            .subagent
            .as_ref()
            .is_some_and(|info| info.parent_tool_use_id == PARENT_ID)
    }));
    assert!(matches!(
        &forwarded.last().unwrap().event,
        AgentEvent::TurnOutcome(forwarded_outcome) if forwarded_outcome == &outcome
    ));
}

/// Closing an agent cancels its background calls, so their end, and that of the
/// calls under them, comes when the agent has left. So does the news that a
/// prompt needs no answer. Nothing else gets through.
#[test]
fn relay_lets_the_background_calls_of_a_detached_agent_end() {
    const MOVED: &str = "moved";
    const OTHER: &str = "other";
    const ASKS: &str = "asks";
    let (sub_tx, sub_rx) = flume::unbounded();
    let (parent_raw_tx, parent_rx) = flume::unbounded();
    let moved = CallRef::outermost(MOVED);
    let done =
        |call: CallRef| AgentEvent::ToolDone(Box::new(ToolDoneEvent::error(call, String::new())));
    for event in [
        AgentEvent::ToolMoved {
            call: moved.clone(),
            tool: MOVED.into(),
            summary: String::new(),
        },
        done(OTHER.into()),
        done(moved.child("child".into())),
        done(moved),
        AgentEvent::PermissionWithdrawn {
            call: ASKS.into(),
            ask: AnswerRouter::default().register(AgentId::generate()).key(),
        },
        turn(tokens(1, 1), 0.0),
    ] {
        sub_tx.send(envelope(event)).unwrap();
    }
    drop(sub_tx);

    // A state that is gone reads as a detached agent.
    let gone = Some(Weak::new());
    smol::block_on(relay_session_events_scoped(
        sub_rx,
        EventSender::new(parent_raw_tx),
        Arc::default(),
        None,
        false,
        gone,
    ));

    let ended: Vec<_> = parent_rx
        .drain()
        .filter_map(|envelope| match envelope.event {
            AgentEvent::ToolDone(done) => Some(done.call.id),
            AgentEvent::PermissionWithdrawn { call, .. } => Some(call.id),
            AgentEvent::ToolMoved { .. } => None,
            other => panic!("unexpected event: {other:?}"),
        })
        .collect();
    assert_eq!(ended, ["child", MOVED, ASKS]);
}

#[test]
fn relay_session_events_preserves_nested_subagent_identity_and_history() {
    let (sub_tx, sub_rx) = flume::unbounded();
    let (parent_raw_tx, parent_rx) = flume::unbounded();
    let parent_info = Arc::new(OnceLock::new());
    parent_info
        .set(SubagentInfo {
            agent_id: AgentId::generate(),
            parent_agent_id: None,
            parent_tool_use_id: "parent".into(),
            name: "parent".into(),
            prompt: None,
            model: None,
            opts: None,
        })
        .unwrap();
    let grandchild_id = AgentId::generate();
    let grandchild_info = SubagentInfo {
        agent_id: grandchild_id,
        parent_agent_id: parent_info.get().map(|info| info.agent_id),
        parent_tool_use_id: "grandchild".into(),
        name: "grandchild".into(),
        prompt: None,
        model: None,
        opts: None,
    };
    sub_tx
        .send(Envelope {
            event: AgentEvent::SubagentHistory {
                tool_use_id: "grandchild".into(),
                history_epoch: 0,
                conversation_id: None,
                messages: Vec::new(),
            },
            subagent: Some(grandchild_info),
            identity: None,
        })
        .unwrap();
    drop(sub_tx);

    smol::block_on(relay_session_events_scoped(
        sub_rx,
        EventSender::new(parent_raw_tx),
        parent_info,
        None,
        false,
        None,
    ));

    let forwarded = parent_rx.recv().unwrap();
    assert!(matches!(
        forwarded.event,
        AgentEvent::SubagentHistory { .. }
    ));
    assert_eq!(forwarded.subagent.unwrap().agent_id, grandchild_id);
}

/// Every makima and thread is a process that loaded the tiers on its own.
#[test]
fn a_subagent_follows_a_tier_that_another_process_assigned() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let models = || {
        ["old", "new"]
            .map(|id| ModelInfo::id_only(id.into()))
            .into()
    };
    let providers = unchecked_registry(
        vec![("own", FakeAuth::new(AuthState::Failed), models())],
        model_tiers::load(&dir),
    );
    let own = Model {
        tier: ModelTier::Strong,
        ..providers.model(&ModelId::new("own", "old")).unwrap()
    };
    let policy = ModelPolicy::default();
    let chosen = ModelId::new("own", "new");
    let other = model_tiers::load(&dir);
    other.assign(chosen.clone(), ModelTier::Weak);
    // It is saved by then.
    smol::block_on(other.refresh());

    let (model, _) = smol::block_on(model_for_tier(&providers, &policy, &own, ModelTier::Weak));

    assert_eq!(model.id, chosen);
}

/// Two providers whose checks failed have a model for every tier the search
/// climbs through, and the notice names each of them once.
#[test]
fn tier_notice_names_a_passed_over_provider_once() {
    let tiered = |tier: ModelTier| ModelInfo {
        tier: Some(tier),
        ..ModelInfo::id_only(tier.to_string())
    };
    let both = || vec![tiered(ModelTier::Weak), tiered(ModelTier::Medium)];
    let failed = || FakeAuth::new(AuthState::Failed);
    let providers = unchecked_registry(
        vec![
            ("own", failed(), vec![tiered(ModelTier::Strong)]),
            ("first", failed(), both()),
            ("second", failed(), both()),
        ],
        ModelTiers::default(),
    );
    let own = providers.model(&ModelId::new("own", "strong")).unwrap();
    let policy = ModelPolicy::default();
    let (model, notice) =
        smol::block_on(model_for_tier(&providers, &policy, &own, ModelTier::Weak));
    assert_eq!(model.id, own.id);
    let notice = notice.unwrap();
    for provider in ["first:", "second:"] {
        assert_eq!(notice.matches(provider).count(), 1, "{notice}");
    }
}
