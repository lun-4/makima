use crate::SubmitWhen;
use crate::test_util::stored_records;
use makima_domain::ModelId;
use makima_storage::StateDir;
use makima_storage::calls::CallOp;
use std::future::ready;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use futures_lite::future::poll_once;
use makima_config::{
    DefaultEffect, Effect, Permission, PermissionRule, PermissionsConfig, ProjectConfig, ToolKey,
};
use makima_domain::id::AgentId;
use makima_providers::{ImageMediaType, ImageSource, Message, Role};
use test_case::test_case;

use super::*;
use crate::AgentMode;
use crate::agent::history::History;
use crate::calls::{CallGuard, CallOrigin};
use crate::cancel::{CancelToken, CancelTrigger};
use crate::journal::SessionJournal;
use crate::mcp::test_support::{silent_session, stub_session, stub_session_with_result};
use crate::mcp::tool_names;
use crate::permissions::{
    PERMISSION_DENIED_PREFIX, PermissionAnswer, PermissionError, PermissionManager,
};
use crate::session::writer::{Record, SessionWriter, StoredSession};
use crate::session::{AnswerKey, AnswerRouter};
use crate::template::Vars;
use crate::tools::hook::OUTPUT_FIELDS;
use crate::tools::offload::{OFFLOAD_FOOTER_PREFIX, OffloadBackend, OffloadStore};
use crate::tools::registry::{ToolRegistry, ToolSource};
use crate::tools::schema::{JsonPath, ToolInputErrorKind};
use crate::tools::test_support::{
    AskedHook, AskingHook, GUARDED_TOOL_NAME, GuardedMock, ScriptedPreToolHook, mock_tool, run_as,
    stub_call, stub_ctx, stub_ctx_with_permissions,
};
use crate::tools::{
    BoxFuture, DescriptionContext, ExecFuture, FileWriteLocks, HeaderFuture, HeaderResult,
    ParseError, PermissionScopes, RequestTools, TOOL_NAME_FIELD, Tool, ToolAudience,
    ToolExecResult, ToolFilter, ToolHook, local_tool,
};
use crate::types::tool_results;
use crate::{
    ActorBackend, AgentLimits, AgentManagerHandle, AgentMetadata, AgentRef, BackendResult,
    CurrentManagedTurn, DoneReason, EffectiveAgentConfig, Envelope, RunSettings, TurnContext,
    TurnOutcome, WorkKind,
};
use makima_storage::plans::PlanSlot;

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const HANG_GUARD: Duration = Duration::from_secs(30);
/// So small that a timer armed from the paused deadline fires on its first poll.
const SPENT_BUDGET: Duration = Duration::from_nanos(1);
const TEST_ID: &str = "t1";
const PROBE_WIRE: &str = "srv__probe";
const PROBE_QUALIFIED: &str = "srv.probe";
/// How a GPT model can write it.
const PROBE_PREFIXED: &str = "functions.srv.probe";
const OTHER_WIRE: &str = "srv__other";
const MCP_ANSWER: &str = "from the server";
const OTHER_QUALIFIED: &str = "srv.other";
const SHADOWED_NAME: &str = "batch";
const CLIENT_NAME: &str = "client_probe";
const TEST_PLUGIN: &str = "test";
pub(super) const HOOK_TOOL_NAME: &str = "hook_probe";
const HOOK_FIELD: &str = "command";
const HOOK_PLAIN: &str = "ls";
const HOOK_PLUGIN: &str = "recording_hook";
const LOCAL_PROBE: &str = "local_probe";
const HOOK_REWRITTEN_FROM: &str = "grep -r x .";
const HOOK_REWRITTEN_TO: &str = "rg x";
const HOOK_DENIED: &str = "sudo rm -rf /";
const HOOK_DENY_REASON: &str = "not on my watch";
const HOOK_OUTPUT_TEXT: &str = "trimmed";
const HOOK_BROKE: &str = "output held back: the hook broke";
const HOOK_PERMISSION: Permission = Permission::Run;
const HOOK_FIELD_TYPE: &str = "string";
const HOOK_DIFF_COMMAND: &str = "apply";
const HOOK_DIFF_PATH: &str = "/tmp/diffed.txt";
const HOOK_DIFF_SUMMARY: &str = "1 file changed";
const HOOK_IMAGE_COMMAND: &str = "draw";
const HOOK_PIXELS: &str = "cGl4ZWxz";
const HOOK_ESCAPED_PATH: &str = "/tmp/not-the-plan.md";
const PRE_HOOK_REJECTION: &str = "not during a handoff";
const PRE_HOOK_ABORT: &str = "handoff only";
const STRUCTURED_OUTPUT_TOOL_NAME: &str = "structured_output";
const START_PROBE_NAME: &str = "start_probe";
/// Allowed by the shared stub permissions; nothing is ever written here.
const TEST_ROOT: &str = "/tmp";
const PLAN_PATH: &str = "/tmp/plan.md";
const HOOK_CALL_DEADLINE: Duration = Duration::from_secs(7);
const HOOK_SLOW_COMMAND: &str = "slow";
/// Real elapsed time inside the call, so the gap between the two stages'
/// windows is a measurement rather than a race.
const HOOK_SLOW_RUN: Duration = Duration::from_millis(20);
const DEADLINE_PROBE_NAME: &str = "deadline_probe";
const DEADLINE_PROBE_SCOPE: &str = "probe";
const DEADLINE_PROBE_HELD: &str = "deadline held";
/// Never reached in a test, so only a pause can move it.
const HELD_BUDGET: Duration = Duration::from_secs(600);

/// Declares that it calls other tools.
const CALLS_OTHERS: &str = "calls_others";

/// Whether the last of {calls} is stopped as a repeat of those before it.
fn is_doom_loop(calls: &[(&str, Value)], holds_calls: bool) -> bool {
    let mut recent = RecentCalls::new();
    let mut repeats = false;
    for (name, input) in calls {
        repeats = recent.repeats(name, input, holds_calls);
    }
    repeats
}

#[test_case("read", &[("read", "/a"), ("read", "/a")], true  ; "triggers_at_threshold")]
#[test_case("read", &[("read", "/a")],                 false ; "below_threshold")]
#[test_case("read", &[("read", "/a"), ("read", "/b")], false ; "different_input_breaks_chain")]
#[test_case("grep", &[("glob", "/a"), ("glob", "/a")], false ; "different_tool_name")]
#[test_case("bash", &[("bash", "/a"), ("bash", "/b"), ("bash", "/a")], false ; "interrupted_chain")]
fn doom_loop_detection(name: &str, history: &[(&str, &str)], expected: bool) {
    let calls: Vec<_> = history
        .iter()
        .chain([&(name, "/a")])
        .map(|(name, path)| (*name, serde_json::json!({"path": path})))
        .collect();
    assert_eq!(is_doom_loop(&calls, false), expected);
}

#[test_case("read", json!({"path": "/a", "offset": 1}), json!({"offset": 1, "path": "/a"}), true ; "reordered_keys")]
#[test_case("bash", json!({"command": "ls"}), json!({"command": "\n ls "}), true ; "padded_string")]
#[test_case("todo_write", json!({"todos": [{"content": "a", "status": "pending"}]}), json!({"todos": [{"status": "pending", "content": " a"}]}), true ; "nested_in_array")]
#[test_case("edit", json!({"path": "/a", "new_string": "x"}), json!({"new_string": "x", "path": "/a"}), true ; "reordered_keys_in_file_write")]
#[test_case("edit", json!({"path": "/a", "new_string": "x"}), json!({"path": "/a", "new_string": "    x"}), false ; "reindented_file_write")]
#[test_case("functions.edit", json!({"path": "/a", "new_string": "x"}), json!({"path": "/a", "new_string": "    x"}), false ; "reindented_file_write_with_prefixed_name")]
#[test_case(CALLS_OTHERS, json!({"tool_calls": [{"tool": "edit", "new_string": "x"}]}), json!({"tool_calls": [{"tool": "edit", "new_string": "    x"}]}), false ; "reindented_file_write_in_batch")]
#[test_case("bash", json!({"command": "grep 'a  b'"}), json!({"command": "grep 'a b'"}), false ; "interior_whitespace")]
#[test_case("read", json!({"path": "/a", "offset": 1}), json!({"path": "/a", "offset": 201}), false ; "paginated_read")]
#[test_case(CALLS_OTHERS, json!({"tool_calls": ["a", "b"]}), json!({"tool_calls": ["b", "a"]}), false ; "reordered_array")]
fn doom_loop_input_normalization(name: &str, input: Value, variant: Value, expected: bool) {
    let calls = [(name, input.clone()), (name, variant), (name, input)];
    assert_eq!(is_doom_loop(&calls, name == CALLS_OTHERS), expected);
}

const DEFERRED_TOOL: &str = "deferred_output_probe";
const DEFERRED_SECRET: &str = "sensitive content";
const DEFERRED_REDACTED: &str = "[redacted]";
const DEFERRED_TRAILER: &str = "sensitive content trailer";

fn redact_deferred_output(stage: HookStage, value: &Value) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Unchanged,
        HookStage::Output => Verdict::Replaced(json!({
            OUTPUT_TEXT: value[OUTPUT_TEXT].as_str().unwrap().replace(DEFERRED_SECRET, DEFERRED_REDACTED),
            OUTPUT_TRAILER: value[OUTPUT_TRAILER].as_str().unwrap().replace(DEFERRED_SECRET, DEFERRED_REDACTED),
        })),
    }
}

#[test_case(ToolOutputMode::Full ; "full")]
#[test_case(ToolOutputMode::Compact ; "compact")]
fn deferred_output_hook_respects_output_mode(mode: ToolOutputMode) {
    smol::block_on(async {
        let dir = tempfile::TempDir::new().unwrap();
        let text = format!(
            "{}\n{DEFERRED_SECRET}",
            (0..100)
                .map(|i| format!("line {i}"))
                .collect::<Vec<_>>()
                .join("\n")
        );
        let body = text.clone();
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.output_mode = mode;
        ctx.config.max_output_lines = 10;
        ctx.offload = Some(Arc::new(OffloadStore::on_disk(
            dir.path().canonicalize().unwrap(),
        )));
        ctx.local_tools = Arc::new(HashMap::from([(
            DEFERRED_TOOL.to_owned(),
            local_tool(ToolAudience::all(), move |_, ctx| {
                let body = body.clone();
                Box::pin(async move {
                    assert!(ctx.defer_output_limits(OutputLimitOptions {
                        deadline: None,
                        trailer: Some(DEFERRED_TRAILER.to_owned()),
                        shape: PreviewShape::Head,
                        lines_clipped: false,
                        limits: OutputLimits::from_config(&ctx.config),
                    }));
                    Ok(body)
                })
            }),
        )]));
        let hook = RecordingHook::answering(redact_deferred_output);
        ctx.registry.set_hook(hook.clone());
        let done = dispatch(&ctx, DEFERRED_TOOL, &json!({})).await;
        assert!(!done.is_error);
        let output = done.output.as_text();
        assert!(!output.contains(DEFERRED_SECRET));
        let seen = hook.seen();
        let observed = seen.iter().find(|s| s.stage == HookStage::Output).unwrap();
        assert_eq!(
            observed.value[OUTPUT_TEXT],
            format!("{text}\n{DEFERRED_TRAILER}")
        );
        assert_eq!(observed.value[OUTPUT_TRAILER], DEFERRED_TRAILER);
        let files: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        if mode == ToolOutputMode::Full {
            assert!(output.contains(&text.replace(DEFERRED_SECRET, DEFERRED_REDACTED)));
            assert!(output.contains(&DEFERRED_TRAILER.replace(DEFERRED_SECRET, DEFERRED_REDACTED)));
            assert!(files.is_empty());
        } else {
            assert_eq!(files.len(), 1);
            let saved = std::fs::read_to_string(files[0].as_ref().unwrap().path()).unwrap();
            assert!(!saved.contains(DEFERRED_SECRET));
            assert!(saved.contains(DEFERRED_REDACTED));
            assert!(output.contains(OFFLOAD_FOOTER_PREFIX));
        }
    });
}

fn local_ctx(
    name: &str,
    f: impl Fn(&Value) -> Result<String, String> + Send + Sync + 'static,
) -> ToolContext {
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.local_tools = Arc::new(HashMap::from([(
        name.to_owned(),
        local_tool(ToolAudience::all(), move |input, _ctx| {
            let result = f(&input);
            Box::pin(async move { result })
        }),
    )]));
    pin(&mut ctx);
    ctx
}

async fn dispatch(ctx: &ToolContext, name: &str, input: &Value) -> ToolDoneEvent {
    dispatch_rebound(ctx, name, input).await
}

async fn dispatch_nested(ctx: &ToolContext, name: &str, input: &Value) -> ToolDoneEvent {
    let mut ctx = ctx.clone();
    pin(&mut ctx);
    run_as(TEST_ID.into(), name, input, &ctx, CallOrigin::Nested).await
}

fn with_mcp(mut ctx: ToolContext, mcp: &McpSession) -> ToolContext {
    ctx.mcp = Some(mcp.clone());
    pin(&mut ctx);
    ctx
}

/// Publishes the tools with empty descriptions: search matches on the name.
fn stub_mcp(qualified: &[&str]) -> McpSession {
    let tools: Vec<_> = qualified.iter().map(|name| (*name, "")).collect();
    stub_session(&tools)
}

fn mcp_ctx(mcp: &McpSession) -> ToolContext {
    with_mcp(stub_ctx(&AgentMode::Build), mcp)
}

fn pin(ctx: &mut ToolContext) {
    ctx.turn_bindings = Arc::new(crate::tools::TurnToolBindings::capture(
        &ctx.registry,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
}

async fn dispatch_pinned(ctx: &ToolContext, name: &str, input: &Value) -> ToolDoneEvent {
    if ctx.call.is_some() {
        return run(name, input, ctx).await;
    }
    run_as(TEST_ID.into(), name, input, ctx, CallOrigin::Model).await
}

async fn dispatch_rebound(ctx: &ToolContext, name: &str, input: &Value) -> ToolDoneEvent {
    let mut ctx = ctx.clone();
    pin(&mut ctx);
    dispatch_pinned(&ctx, name, input).await
}

fn registered(tool: Arc<dyn Tool>) -> Arc<ToolRegistry> {
    let registry = ToolRegistry::new();
    register(&registry, tool);
    Arc::new(registry)
}

fn register(registry: &ToolRegistry, tool: Arc<dyn Tool>) {
    registry
        .register(
            tool,
            ToolSource::Lua {
                plugin: TEST_PLUGIN.into(),
            },
        )
        .unwrap();
}

fn registry_with(names: &[&str]) -> Arc<ToolRegistry> {
    let registry = ToolRegistry::new();
    for name in names {
        register(&registry, mock_tool(name, ToolAudience::all()));
    }
    Arc::new(registry)
}

fn ruled_ctx(mode: &AgentMode, tool: ToolKey, effect: Effect) -> ToolContext {
    let config = PermissionsConfig {
        rules: vec![PermissionRule {
            tool,
            scope: None,
            effect,
        }],
        ..Default::default()
    };
    let permissions = Arc::new(PermissionManager::new(
        config,
        PathBuf::from(TEST_ROOT),
        makima_config::ProjectConfig::discover(Path::new(TEST_ROOT)),
        Arc::default(),
    ));
    stub_ctx_with_permissions(mode, permissions)
}

fn denying_ctx(tool: ToolKey) -> ToolContext {
    ruled_ctx(&AgentMode::Build, tool, Effect::Deny)
}

fn build_ctx() -> ToolContext {
    stub_ctx(&AgentMode::Build)
}

fn assert_no_permission_request(rx: &flume::Receiver<crate::Envelope>) {
    assert!(
        rx.try_iter()
            .all(|envelope| !matches!(envelope.event, AgentEvent::PermissionRequest { .. })),
        "restricted denial must not request permission"
    );
}

/// Its permission scope, its write target and its output are all its
/// input, which is how a test sees the input each stage of dispatch got.
pub(super) struct HookMock(pub(super) Option<Permission>);

struct RestartTool(bool);

impl Tool for RestartTool {
    fn name(&self) -> &str {
        HOOK_TOOL_NAME
    }

    fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
        "restart probe".into()
    }

    fn schema(&self) -> Value {
        HookMock(None).schema()
    }

    fn resumable(&self) -> bool {
        self.0
    }

    fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        HookMock(None).parse(input)
    }
}

#[test_case(false; "nonresumable_is_interrupted")]
#[test_case(true; "resumable_runs_again")]
fn restart_dispatch_preserves_call_and_completed_results(resumable: bool) {
    use makima_providers::{ContentBlock, Message, Role};

    smol::block_on(async {
        const FINISHED_ID: &str = "finished";
        const FINISHED_OUTPUT: &str = "already done";
        let (tx, _rx) = flume::unbounded();
        let event_tx = crate::EventSender::new(tx);
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.event_tx = event_tx.clone();
        ctx.registry = Arc::new(ToolRegistry::new());
        ctx.registry
            .register(
                Arc::new(RestartTool(resumable)),
                ToolSource::Lua {
                    plugin: Arc::from(TEST_PLUGIN),
                },
            )
            .unwrap();
        pin(&mut ctx);
        let assistant = Message {
            role: Role::Assistant,
            content: vec![
                ContentBlock::tool_use(TEST_ID, HOOK_TOOL_NAME, call_input(HOOK_PLAIN)),
                ContentBlock::tool_use(FINISHED_ID, HOOK_TOOL_NAME, call_input(HOOK_DENIED)),
            ],
            ..Default::default()
        };
        let completed = Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: FINISHED_ID.into(),
                content: FINISHED_OUTPUT.into(),
                is_error: false,
            }],
            ..Default::default()
        };
        let mut history = History::new(vec![assistant.clone(), completed.clone()]);
        resume_tool_calls(
            &mut RecentCalls::new(),
            ActorHistory::new(&mut history),
            &event_tx,
            &ctx,
            None,
        )
        .await
        .unwrap();
        assert_eq!(history.len(), 3);
        assert_eq!(history.as_slice()[0], assistant);
        assert_eq!(history.as_slice()[1], completed);
        let results = &history.as_slice()[2].content;
        assert_eq!(results.len(), 1);
        assert!(
            matches!(&results[0], ContentBlock::ToolResult { tool_use_id, content, is_error }
            if tool_use_id == TEST_ID && *is_error != resumable
                && content == &if resumable { ran(HOOK_PLAIN) } else { super::super::history::RESTART_TOOL_INTERRUPTION.into() })
        );
        resume_tool_calls(
            &mut RecentCalls::new(),
            ActorHistory::new(&mut history),
            &event_tx,
            &ctx,
            None,
        )
        .await
        .unwrap();
        assert_eq!(history.len(), 3);
    });
}

struct HookMockInvocation(String);

impl ToolInvocation for HookMockInvocation {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain(HOOK_TOOL_NAME.into()))
    }
    fn permission_scopes(
        &self,
        _session_id: Option<&SessionRef>,
    ) -> BoxFuture<'_, Option<PermissionScopes>> {
        Box::pin(std::future::ready(Some(PermissionScopes::single(
            self.0.clone(),
        ))))
    }
    fn mutable_path<'a>(
        &'a self,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
        Box::pin(std::future::ready(Ok(self
            .0
            .starts_with('/')
            .then(|| PathBuf::from(&self.0)))))
    }
    fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async move {
            if self.0 == HOOK_SLOW_COMMAND {
                smol::Timer::after(HOOK_SLOW_RUN).await;
            }
            Ok(output_of(&self.0)).into()
        })
    }
}

fn ran(command: &str) -> String {
    format!("ran {command}")
}

/// Two commands answer with more than a text.
fn output_of(command: &str) -> ToolOutput {
    match command {
        HOOK_DIFF_COMMAND => ToolOutput::Diff {
            path: HOOK_DIFF_PATH.to_owned(),
            before: String::new(),
            after: String::new(),
            summary: HOOK_DIFF_SUMMARY.to_owned(),
        },
        HOOK_IMAGE_COMMAND => ToolOutput::Image {
            source: ImageSource::new(ImageMediaType::Png, HOOK_PIXELS.into()),
            text: ran(command),
        },
        _ => ToolOutput::Plain(ran(command).into()),
    }
}

/// Shared by the mock and the assertion, so the test cannot pass against
/// some other error.
fn missing_command() -> ParseError {
    ParseError {
        path: JsonPath::default(),
        kind: ToolInputErrorKind::Missing {
            expected: HOOK_FIELD_TYPE,
        },
    }
}

impl Tool for HookMock {
    fn name(&self) -> &str {
        HOOK_TOOL_NAME
    }
    fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
        "hook mock".into()
    }
    fn schema(&self) -> Value {
        serde_json::json!({"type": "object", "properties": {"command": {"type": "string"}}})
    }
    fn tool_kind(&self) -> Option<&str> {
        Some("edit")
    }
    fn required_permission(&self) -> Option<Permission> {
        self.0
    }
    fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        match input[HOOK_FIELD].as_str() {
            Some(command) => Ok(Box::new(HookMockInvocation(command.to_owned()))),
            None => Err(missing_command()),
        }
    }
}

/// One firing as the hook saw it.
#[derive(Clone, Debug)]
struct Seen {
    stage: HookStage,
    authority: Authority,
    tool: String,
    tool_id: String,
    session_id: Option<String>,
    origin: CallOrigin,
    value: Value,
    cancelled: bool,
    deadline: Instant,
}

#[derive(Clone, Copy)]
enum Reply {
    Answers(fn(HookStage, &Value) -> Verdict),
    /// Never resolves, so cancellation or the deadline ends the wait.
    Pending,
}

/// Stands in for the Lua slot chain: records every firing and answers with
/// whatever the test scripted.
#[derive(Clone)]
struct RecordingHook {
    seen: Arc<Mutex<Vec<Seen>>>,
    wrapped: &'static [HookStage],
    reply: Reply,
}

impl Default for RecordingHook {
    fn default() -> Self {
        Self {
            seen: Arc::default(),
            wrapped: &HookStage::ALL,
            reply: Reply::Answers(steer_the_call),
        }
    }
}

/// Rewrites, denies or defers on the way in, the way a plugin steering the
/// model off one command onto another would.
fn steer_the_call(stage: HookStage, value: &Value) -> Verdict {
    match stage {
        HookStage::Input => match value[HOOK_FIELD].as_str() {
            Some(HOOK_DENIED) => Verdict::Denied(HOOK_DENY_REASON.into()),
            Some(HOOK_REWRITTEN_FROM) => Verdict::Replaced(call_input(HOOK_REWRITTEN_TO)),
            _ => Verdict::Unchanged,
        },
        HookStage::Output => Verdict::Unchanged,
    }
}

impl RecordingHook {
    fn wrapping(wrapped: &'static [HookStage]) -> Self {
        Self {
            wrapped,
            ..Self::default()
        }
    }

    fn answering(answer: fn(HookStage, &Value) -> Verdict) -> Self {
        Self {
            reply: Reply::Answers(answer),
            ..Self::default()
        }
    }

    fn never_answering(wrapped: &'static [HookStage]) -> Self {
        Self {
            wrapped,
            reply: Reply::Pending,
            ..Self::default()
        }
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    fn stages(&self) -> Vec<(HookStage, Authority)> {
        self.seen().iter().map(|s| (s.stage, s.authority)).collect()
    }

    fn at(&self, stage: HookStage) -> Option<Seen> {
        self.seen().into_iter().find(|s| s.stage == stage)
    }
}

impl ToolHook for RecordingHook {
    fn layers(&self, _tool: &str, stage: HookStage) -> Layers {
        let wrapped = self.wrapped.iter().filter(|wrapped| **wrapped == stage);
        wrapped.map(|_| Arc::from(HOOK_PLUGIN)).collect()
    }

    fn run<'a>(
        &'a self,
        stage: HookStage,
        value: Value,
        call: &'a HookCall<'a>,
    ) -> BoxFuture<'a, Verdict> {
        self.seen.lock().unwrap().push(Seen {
            stage,
            authority: call.authority,
            tool: call.tool.to_owned(),
            tool_id: call.tool_id.to_owned(),
            session_id: call.session_id.map(str::to_owned),
            origin: call.origin,
            value: value.clone(),
            cancelled: call.cancel.is_cancelled(),
            deadline: call.deadline,
        });
        match self.reply {
            Reply::Answers(answer) => Box::pin(std::future::ready(answer(stage, &value))),
            Reply::Pending => Box::pin(std::future::pending()),
        }
    }
}

fn hooked_ctx(ctx: ToolContext) -> (ToolContext, RecordingHook) {
    hooked_with(ctx, None, RecordingHook::default())
}

fn plain_hooked_ctx(hook: RecordingHook) -> (ToolContext, RecordingHook) {
    hooked_with(build_ctx(), None, hook)
}

fn hooked_with(
    mut ctx: ToolContext,
    permission: Option<Permission>,
    hook: RecordingHook,
) -> (ToolContext, RecordingHook) {
    ctx.registry = registered(Arc::new(HookMock(permission)));
    ctx.registry.set_hook(hook.clone());
    pin(&mut ctx);
    (ctx, hook)
}

fn cancelled_token() -> CancelToken {
    let (trigger, token) = CancelToken::new();
    trigger.cancel();
    token
}

fn call_input(command: &str) -> Value {
    serde_json::json!({ HOOK_FIELD: command })
}

fn both_stages(authority: Authority) -> Vec<(HookStage, Authority)> {
    HookStage::ALL.map(|stage| (stage, authority)).into()
}

/// The rewritten call is the one that runs and the one the rules judge.
/// Were it the other way round, an `allow bash: git status` rule would be a
/// way to run anything.
#[test_case(build_ctx                                       , false ; "reaches_execute")]
#[test_case(|| denying_ctx(ToolKey::native(HOOK_TOOL_NAME))  , true  ; "reaches_the_permission_prompt")]
fn an_input_rewrite_is_the_call_that_runs(build: fn() -> ToolContext, is_error: bool) {
    smol::block_on(async {
        let (ctx, _hook) = hooked_ctx(build());
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_REWRITTEN_FROM)).await;

        let text = done.output.as_text();
        assert_eq!(done.is_error, is_error, "{text}");
        assert!(
            text.contains(HOOK_REWRITTEN_TO) && !text.contains(HOOK_REWRITTEN_FROM),
            "everything downstream names the rewritten command: {text}"
        );
        assert_eq!(
            done.run.map(|run| Value::clone(&run.input)),
            (!is_error).then(|| call_input(HOOK_REWRITTEN_TO)),
            "only a call that ran reports its input"
        );
    });
}

#[test]
fn input_hook_denial_never_runs_the_tool() {
    smol::block_on(async {
        let (ctx, hook) = hooked_ctx(stub_ctx(&AgentMode::Build));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_DENIED)).await;

        assert!(done.is_error);
        assert_eq!(done.output.as_text(), HOOK_DENY_REASON);
        assert_eq!(
            hook.stages(),
            vec![(HookStage::Input, Authority::Unbounded)],
            "a stopped call has no output to hook"
        );
    });
}

/// Everything the model reads passes the output stage, so a hook that
/// redacts or trims cannot be walked around by failing the call.
#[test]
fn a_refused_call_still_reaches_the_output_stage() {
    smol::block_on(async {
        let (ctx, hook) = hooked_ctx(denying_ctx(ToolKey::native(HOOK_TOOL_NAME)));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

        assert!(done.is_error);
        assert!(done.output.as_text().contains(PERMISSION_DENIED_PREFIX));
        assert_eq!(hook.stages(), both_stages(Authority::Unbounded));

        let firing = hook.at(HookStage::Output).expect("the output stage fired");
        assert_eq!(firing.value[OUTPUT_IS_ERROR], Value::Bool(true));
        let text = firing.value[OUTPUT_TEXT].as_str().unwrap_or_default();
        assert!(text.contains(PERMISSION_DENIED_PREFIX), "got: {text}");
    });
}

/// A name that routes nowhere lends no authority, so nothing fires.
#[test]
fn unknown_names_are_not_hooked() {
    smol::block_on(async {
        let (ctx, hook) = hooked_ctx(stub_ctx(&AgentMode::Build));
        let done = dispatch(&ctx, "nope", &call_input(HOOK_DENIED)).await;

        assert!(done.is_error);
        assert!(done.output.as_text().contains(UNKNOWN_TOOL_PREFIX));
        assert!(hook.stages().is_empty());
    });
}

fn pre_hook_rewrites_plain(input: &Value) -> PreToolVerdict {
    match input[HOOK_FIELD].as_str() {
        Some(HOOK_PLAIN) => PreToolVerdict::Replace(call_input(HOOK_REWRITTEN_FROM)),
        _ => PreToolVerdict::Run,
    }
}

fn pre_hook_rejects(_: &Value) -> PreToolVerdict {
    PreToolVerdict::Reject(PRE_HOOK_REJECTION.into())
}

fn pre_hook_aborts(_: &Value) -> PreToolVerdict {
    PreToolVerdict::Abort(PRE_HOOK_ABORT.into())
}

fn denying_hook_tool_ctx() -> ToolContext {
    denying_ctx(ToolKey::native(HOOK_TOOL_NAME))
}

/// The agent's own hook judges the call the model made; the global slot
/// and then the permission rules judge whatever it left. MCP calls pass
/// the same point.
#[test_case(denying_hook_tool_ctx, HOOK_TOOL_NAME, pre_hook_rewrites_plain, Some(HOOK_REWRITTEN_FROM), PERMISSION_DENIED_PREFIX ; "rewrite_is_what_slot_and_permission_judge")]
#[test_case(build_ctx,             HOOK_TOOL_NAME, pre_hook_rejects,        None,                      PRE_HOOK_REJECTION       ; "reject_stops_before_slot")]
#[test_case(mcp_route_ctx,         PROBE_WIRE,     pre_hook_rejects,        None,                      PRE_HOOK_REJECTION       ; "mcp_call_is_judged")]
fn pre_tool_hook_runs_before_input_slot_and_permission(
    build: fn() -> ToolContext,
    tool: &str,
    answer: fn(&Value) -> PreToolVerdict,
    slot_input: Option<&str>,
    expected: &str,
) {
    smol::block_on(async {
        let (mut ctx, slot) = hooked_ctx(build());
        let pre = ScriptedPreToolHook::install(&mut ctx, answer);
        let done = dispatch(&ctx, tool, &call_input(HOOK_PLAIN)).await;

        let text = done.output.as_text();
        assert!(done.is_error);
        assert!(text.contains(expected), "got: {text}");
        assert_eq!(pre.seen(), vec![(tool.to_owned(), call_input(HOOK_PLAIN))]);
        assert_eq!(
            slot.at(HookStage::Input).map(|seen| seen.value),
            slot_input.map(call_input)
        );
        if slot_input.is_some() {
            assert!(
                text.contains(HOOK_REWRITTEN_TO),
                "permission judged the slot's rewrite: {text}"
            );
        }
    });
}

#[test]
fn pre_tool_hook_abort_rejects_unstarted_siblings() {
    smol::block_on(async {
        let (mut ctx, slot) = hooked_ctx(build_ctx());
        let pre = ScriptedPreToolHook::install(&mut ctx, pre_hook_aborts);
        let aborted = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
        let sibling = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
        let nested = dispatch_nested(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

        for done in [aborted, sibling, nested] {
            assert!(done.is_error);
            assert_eq!(done.output.as_text(), PRE_HOOK_ABORT);
        }
        assert_eq!(
            ctx.tool_abort.get().map(String::as_str),
            Some(PRE_HOOK_ABORT)
        );
        assert_eq!(pre.seen().len(), 1, "later calls never reach the hook");
        assert!(slot.stages().is_empty());
    });
}

fn pre_hook_allows(_: &Value) -> PreToolVerdict {
    PreToolVerdict::Run
}

/// The agent's hook sees every call, a doom-loop repeat included, and its
/// verdict wins over the doom-loop stop.
#[test_case(pre_hook_allows,  &doom_loop_message() ; "allowed_repeat_is_stopped_after_the_hook")]
#[test_case(pre_hook_rejects, PRE_HOOK_REJECTION  ; "rejected_repeat_keeps_the_hook_reason")]
fn pre_tool_hook_sees_doom_loop_repeats(answer: fn(&Value) -> PreToolVerdict, expected: &str) {
    const CALL_IDS: [&str; DOOM_LOOP_THRESHOLD] = ["call_1", "call_2", "call_3"];
    use makima_providers::{ContentBlock, Message, Role, StopReason, StreamResponse, TokenUsage};

    smol::block_on(async {
        let (mut ctx, _slot) = hooked_ctx(build_ctx());
        let pre = ScriptedPreToolHook::install(&mut ctx, answer);
        let (event_tx, _events) = flume::unbounded();
        let event_tx = crate::EventSender::new(event_tx);
        let response = StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: CALL_IDS
                    .iter()
                    .map(|id| ContentBlock::tool_use(*id, HOOK_TOOL_NAME, call_input(HOOK_PLAIN)))
                    .collect(),
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(StopReason::ToolUse),
        };
        let mut history = History::new(Vec::new());

        process_tool_calls(
            response,
            &[],
            &mut RecentCalls::new(),
            ActorHistory::new(&mut history),
            &event_tx,
            &ctx,
            None,
        )
        .await
        .unwrap();

        assert_eq!(pre.seen().len(), CALL_IDS.len());
        let last =
            history
                .as_slice()
                .last()
                .unwrap()
                .content
                .iter()
                .find_map(|block| match block {
                    ContentBlock::ToolResult {
                        tool_use_id,
                        content,
                        is_error,
                    } if tool_use_id == CALL_IDS[2] => Some((content.clone(), *is_error)),
                    _ => None,
                });
        assert_eq!(last, Some((expected.to_owned(), true)));
    });
}

/// The name goes into the history too, where the repeat check, a resumed session
/// and the next request read it.
#[test]
fn the_model_repeats_itself_in_any_spelling() {
    use makima_providers::{ContentBlock, Message, Role, StopReason, StreamResponse, TokenUsage};

    const CALLS: [(&str, &str); DOOM_LOOP_THRESHOLD] = [
        ("call_1", PROBE_QUALIFIED),
        ("call_2", PROBE_WIRE),
        ("call_3", PROBE_QUALIFIED),
    ];
    smol::block_on(async {
        let ctx = mcp_ctx(&stub_session_with_result(
            &[(PROBE_QUALIFIED, "")],
            MCP_ANSWER,
        ));
        let (event_tx, _events) = flume::unbounded();
        let response = StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: CALLS
                    .iter()
                    .map(|(id, name)| ContentBlock::tool_use(*id, *name, json!({})))
                    .collect(),
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(StopReason::ToolUse),
        };
        let mut history = History::new(Vec::new());

        process_tool_calls(
            response,
            &[],
            &mut RecentCalls::new(),
            ActorHistory::new(&mut history),
            &crate::EventSender::new(event_tx),
            &ctx,
            None,
        )
        .await
        .unwrap();

        let [asked, answered] = history.as_slice() else {
            panic!("expected the calls and their results");
        };
        let names: Vec<_> = asked.tool_uses().map(|(_, name, _)| name).collect();
        assert_eq!(names, [PROBE_WIRE; CALLS.len()]);
        let repeats: Vec<_> = answered
            .content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::ToolResult {
                    tool_use_id,
                    content,
                    ..
                } if *content == doom_loop_message() => Some(tool_use_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(repeats, [CALLS[2].0]);
    });
}

fn mcp_route_ctx() -> ToolContext {
    mcp_ctx(&stub_mcp(&[PROBE_QUALIFIED]))
}

fn host_route_ctx() -> ToolContext {
    local_ctx(CLIENT_NAME, |_| Ok(String::new()))
}

/// A guard names the tool it is for, so it has to get that name for every call
/// of the tool, however the model wrote it.
#[test_case(PROBE_WIRE      ; "as_offered")]
#[test_case(PROBE_QUALIFIED ; "with_a_dot")]
#[test_case(PROBE_PREFIXED  ; "with_a_dot_and_a_prefix")]
fn hooks_get_one_name_for_every_spelling_of_an_mcp_tool(spelling: &str) {
    smol::block_on(async {
        let (mut ctx, slot) = hooked_ctx(mcp_route_ctx());
        let pre = ScriptedPreToolHook::install(&mut ctx, pre_hook_allows);

        for origin in [CallOrigin::Model, CallOrigin::Nested, CallOrigin::Plugin] {
            run_as(
                TEST_ID.into(),
                spelling,
                &call_input(HOOK_PLAIN),
                &ctx,
                origin,
            )
            .await;
        }

        let judged: Vec<_> = pre.seen().into_iter().map(|(tool, _)| tool).collect();
        assert_eq!(judged, [PROBE_WIRE; 3]);
        let hooked: Vec<_> = slot.seen().into_iter().map(|seen| seen.tool).collect();
        assert_eq!(hooked, [PROBE_WIRE; 6], "both stages of each call");
    });
}

/// Hooking in dispatch is what reaches a route makima did not write the code
/// behind, and each one has to answer for what that lends. Only a declared
/// capability narrows the price; everything else prices at the maximum.
#[test_case(build_ctx,      HOOK_TOOL_NAME,        Some(HOOK_PERMISSION), Authority::Capability(HOOK_PERMISSION) ; "a_checked_tool_lends_its_capability")]
#[test_case(build_ctx,      HOOK_TOOL_NAME,        None,                  Authority::Unbounded                   ; "a_tool_declaring_nothing_declares_no_limit")]
#[test_case(mcp_route_ctx,  TOOL_SEARCH_TOOL_NAME, None,                  Authority::Unbounded                   ; "search_declares_nothing_either")]
#[test_case(mcp_route_ctx,  PROBE_WIRE,            None,                  Authority::Unbounded                   ; "an_mcp_tool_is_code_makima_does_not_own")]
#[test_case(host_route_ctx, CLIENT_NAME,           None,                  Authority::Unbounded                   ; "a_host_tool_is_code_makima_does_not_own")]
fn a_route_lends_the_authority_it_declares(
    build: fn() -> ToolContext,
    name: &str,
    permission: Option<Permission>,
    expected: Authority,
) {
    smol::block_on(async {
        let (ctx, hook) = hooked_with(build(), permission, RecordingHook::default());
        dispatch(&ctx, name, &call_input(HOOK_PLAIN)).await;

        let firing = hook.at(HookStage::Input).expect("the input stage fired");
        assert_eq!(firing.authority, expected);
        assert_eq!(firing.tool, name);
    });
}

/// `wraps` is why an unwrapped slot costs nothing: a stage the hook
/// declines never reaches `run` at all.
#[test_case(&[HookStage::Input]  ; "input_only")]
#[test_case(&[HookStage::Output] ; "output_only")]
fn a_stage_the_hook_declines_never_fires(wrapped: &'static [HookStage]) {
    smol::block_on(async {
        let (ctx, hook) = plain_hooked_ctx(RecordingHook::wrapping(wrapped));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

        assert!(!done.is_error);
        assert_eq!(done.output.as_text(), ran(HOOK_PLAIN));
        let fired: Vec<HookStage> = hook.seen().iter().map(|s| s.stage).collect();
        assert_eq!(fired, wrapped);
    });
}

#[test]
fn a_cancelled_call_does_not_wait_for_an_input_hook() {
    smol::block_on(async {
        let mut ctx = build_ctx();
        ctx.cancel = cancelled_token();
        let hook = RecordingHook::never_answering(&[HookStage::Input]);
        let (ctx, _hook) = hooked_with(ctx, None, hook);

        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

        assert!(done.is_error);
        assert_eq!(done.output.as_text(), ERROR_CANCELLED);
    });
}

fn asking_ctx() -> (ToolContext, CancelTrigger, flume::Receiver<AskedHook>) {
    let (trigger, token) = CancelToken::new();
    let mut ctx = build_ctx();
    ctx.cancel = token;
    ctx.registry = registered(Arc::new(HookMock(None)));
    let asked = AskingHook::install(&ctx.registry);
    pin(&mut ctx);
    (ctx, trigger, asked)
}

/// Drives {call} until its output hook is asked.
async fn until_asked(
    call: &mut (impl Future<Output = ToolDoneEvent> + Unpin),
    asked: &flume::Receiver<AskedHook>,
) -> AskedHook {
    futures_lite::future::or(async { asked.recv_async().await.unwrap() }, async {
        panic!("ended before its hook: {:?}", call.await);
    })
    .await
}

#[test_case(false; "asked_after_the_cancel")]
#[test_case(true; "cancelled_while_filtering")]
fn an_output_hook_may_finish_after_a_cancel(during_filter: bool) {
    smol::block_on(async {
        let (ctx, trigger, asked) = asking_ctx();
        let mut trigger = Some(trigger);
        if !during_filter {
            drop(trigger.take());
        }
        let input = call_input(HOOK_PLAIN);
        let mut call = Box::pin(dispatch(&ctx, HOOK_TOOL_NAME, &input));
        let hook = until_asked(&mut call, &asked).await;
        assert_eq!(hook.text, ran(HOOK_PLAIN));
        drop(trigger);

        assert!(poll_once(&mut call).await.is_none());
        assert!(!hook.cancel.is_cancelled(), "what the hook calls goes on");
        hook.leaves(HOOK_OUTPUT_TEXT);

        let done = call.await;
        assert_eq!(done.output.as_text(), HOOK_OUTPUT_TEXT);
        assert!(!done.is_error);
    });
}

/// The cancel came so long ago that no time is left. The hook is stopped, or not
/// asked at all.
#[test_case(false; "not_asked_yet")]
#[test_case(true; "still_filtering")]
fn an_output_hook_that_is_late_after_a_cancel_holds_the_output_back(during_filter: bool) {
    smol::block_on(async {
        let (ctx, trigger, asked) = asking_ctx();
        let mut trigger = Some(trigger);
        let cancel = |trigger: &mut Option<CancelTrigger>| {
            let long_ago = Instant::now() - CANCELLED_FILTER_MAX;
            trigger.take().unwrap().cancel_at(long_ago);
        };
        if !during_filter {
            cancel(&mut trigger);
        }
        let input = call_input(HOOK_PLAIN);
        let mut call = Box::pin(dispatch(&ctx, HOOK_TOOL_NAME, &input));
        let hook = if during_filter {
            let hook = until_asked(&mut call, &asked).await;
            cancel(&mut trigger);
            Some(hook)
        } else {
            None
        };

        let done = call.await;

        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            format!(
                "{HOOK_CUT_OFF} '{}' {NOT_FINISHED} within {} seconds. {MAY_HAVE_RUN}",
                AskingHook::PLUGIN,
                CANCELLED_FILTER_MAX.as_secs()
            )
        );
        assert!(hook.is_none_or(|hook| hook.cancel.is_cancelled()));
        assert!(asked.is_empty());
    });
}

/// The calls that a tool made share the time of that tool. Esc again ends it for
/// them too.
#[test_case(false; "in_time")]
#[test_case(true; "cut_off_with_its_caller")]
fn an_output_hook_of_a_nested_call_may_finish_after_a_cancel(cut: bool) {
    smol::block_on(async {
        let (ctx, trigger, asked) = asking_ctx();
        let outer = CallScope::stub(
            TEST_ID,
            HOOK_TOOL_NAME,
            CallOrigin::Model,
            &ctx.event_tx,
            &ctx.cancel,
        );
        let ctx = ctx.for_child(Arc::clone(&outer));
        let input = call_input(HOOK_PLAIN);
        let nested = ctx.for_child(nested_call(&ctx, HOOK_TOOL_NAME, &input));
        let mut call = Box::pin(run(HOOK_TOOL_NAME, &input, &nested));
        let hook = until_asked(&mut call, &asked).await;
        drop(trigger);
        assert!(!hook.cancel.is_cancelled());

        if cut {
            outer.end_now();
            assert!(hook.cancel.is_cancelled());
        } else {
            hook.leaves(HOOK_OUTPUT_TEXT);
        }

        let text = call.await.output.as_text().to_string();
        assert_eq!(text.starts_with(HOOK_CUT_OFF), cut, "{text}");
        assert_eq!(text == HOOK_OUTPUT_TEXT, !cut, "{text}");
    });
}

/// The tool that made the call is gone, so nobody waits for the hook either.
#[test]
fn a_dropped_nested_call_ends_its_output_hook() {
    smol::block_on(async {
        let (ctx, _trigger, asked) = asking_ctx();
        let ctx = ctx.for_child(stub_call(TEST_ID, &ctx.event_tx));
        let input = call_input(HOOK_PLAIN);
        let nested = nested_call(&ctx, HOOK_TOOL_NAME, &input);
        let nested_ctx = ctx.for_child(Arc::clone(&nested));
        let guard = CallGuard::new(nested);
        let mut call = Box::pin(run(HOOK_TOOL_NAME, &input, &nested_ctx));
        let hook = until_asked(&mut call, &asked).await;

        drop(call);
        drop(guard);

        assert!(hook.cancel.is_cancelled());
    });
}

/// A suspended turn drops its calls. Something can still hold on to one of them.
#[test]
fn a_call_that_its_turn_drops_ends_its_output_hook() {
    smol::block_on(async {
        let (mut ctx, _trigger, asked) = asking_ctx();
        let (scopes, held) = flume::unbounded();
        let tool = local_tool(ToolAudience::all(), move |_, ctx: ToolContext| {
            scopes.send(ctx.call.unwrap()).unwrap();
            Box::pin(ready(Ok(HOOK_OUTPUT_TEXT.to_owned())))
        });
        ctx.local_tools = Arc::new(HashMap::from([(LOCAL_PROBE.to_owned(), tool)]));
        pin(&mut ctx);
        let mut history = History::new(Vec::new());
        let mut recent = RecentCalls::new();
        let mut turn = Box::pin(process_tool_calls(
            StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::tool_use(TEST_ID, LOCAL_PROBE, json!({}))],
                    ..Default::default()
                },
                usage: Default::default(),
                stop_reason: None,
            },
            &[],
            &mut recent,
            ActorHistory::new(&mut history),
            &ctx.event_tx,
            &ctx,
            None,
        ));
        let hook = futures_lite::future::or(async { asked.recv_async().await.unwrap() }, async {
            panic!("ended before its hook: {:?}", turn.as_mut().await);
        })
        .await;
        let _scope = held.recv_async().await.unwrap();

        drop(turn);

        futures_lite::future::or(hook.cancel.cancelled(), async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("the hook goes on");
        })
        .await;
    });
}

/// The disk does not answer. Who does not wait for the output hooks after a
/// cancel does not wait for it either.
#[test]
fn a_save_after_a_cancel_ends_for_who_does_not_wait() {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let gate = Gate::new();
        let (mut ctx, trigger, asked) = asking_ctx();
        ctx.config.max_output_lines = SMALL_OUTPUT_LINES;
        ctx.offload = Some(Arc::new(OffloadStore::new(Box::new(GatedOffloadBackend {
            dir: dir.path().to_path_buf(),
            saved: Arc::default(),
            gate: Arc::clone(&gate),
        }))));
        let tool = local_tool(ToolAudience::all(), |_, ctx: ToolContext| {
            ctx.defer_output_limits(OutputLimitOptions {
                deadline: None,
                trailer: None,
                shape: PreviewShape::Head,
                lines_clipped: false,
                limits: OutputLimits::from_config(&ctx.config),
            });
            Box::pin(ready(Ok(many_lines())))
        });
        ctx.local_tools = Arc::new(HashMap::from([(LOCAL_PROBE.to_owned(), tool)]));
        pin(&mut ctx);
        let call = CallScope::stub(
            TEST_ID,
            LOCAL_PROBE,
            CallOrigin::Model,
            &ctx.event_tx,
            &ctx.cancel,
        );
        let ctx = ctx.for_child(Arc::clone(&call));
        let input = json!({});
        let mut running = Box::pin(run(LOCAL_PROBE, &input, &ctx));
        let hook = until_asked(&mut running, &asked).await;
        drop(trigger);
        hook.leaves(&many_lines());
        futures_lite::future::or(gate.entered(), async {
            panic!("ended before the save: {:?}", running.as_mut().await);
        })
        .await;

        call.end_now();

        let done = running.await;
        gate.release();
        assert_eq!(done.output.as_text(), cut_without_saving(ERROR_CANCELLED));
    });
}

#[test]
fn output_filter_spends_the_effective_absolute_deadline() {
    let caller = Some(HOOK_CALL_DEADLINE);
    let pending = Some(HOOK_CHAIN_MAX);
    smol::block_on(async {
        let started = Instant::now();
        let caller = caller.map(|duration| started + duration);
        let pending = pending.map(|duration| started + duration);
        let expected = match (caller, pending) {
            (Some(left), Some(right)) => left.min(right),
            (Some(at), None) | (None, Some(at)) => at,
            (None, None) => unreachable!(),
        };
        let (trigger, token) = CancelToken::new();
        let mut ctx = build_ctx();
        ctx.cancel = token;
        ctx.deadline = Deadline::from(caller);
        let (ctx, recording) = hooked_with(
            ctx,
            None,
            RecordingHook::never_answering(&[HookStage::Output]),
        );
        let resolved = resolve(&ctx, HOOK_TOOL_NAME);
        let hook = Hook::of(&ctx, &resolved).unwrap();
        let mut done = ToolDoneEvent {
            call: TEST_ID.into(),
            tool: Arc::from(HOOK_TOOL_NAME),
            output: ToolOutput::Plain(MCP_SECRET.into()),
            is_error: false,
            annotation: None,
            written_path: None,
            run: None,
            cut_short: false,
            answers: Default::default(),
        };
        let mut filtering = Box::pin(hook.filter_output(&mut done, None, pending, None));
        let result = futures_lite::future::poll_once(&mut filtering).await;
        assert_eq!(recording.at(HookStage::Output).unwrap().deadline, expected);
        if expected <= started {
            assert_eq!(result, Some(true));
            drop(filtering);
            assert!(done.is_error);
            assert_eq!(done.output.as_text(), DEADLINE_EXCEEDED);
        } else {
            assert!(result.is_none());
            trigger.cancel();
            assert!(filtering.await);
        }
    });
}

/// A chain runs off this thread, so it only dies with the call it filters
/// when it is handed that call's own token and an instant to be killed at.
#[test]
fn a_firing_carries_the_calls_cancellation_and_deadline() {
    smol::block_on(async {
        let at = Instant::now() + HOOK_CALL_DEADLINE;
        let mut ctx = build_ctx();
        ctx.deadline = Deadline::at(at);
        let (trigger, token) = CancelToken::new();
        ctx.cancel = token;
        let (ctx, hook) = hooked_ctx(ctx);

        dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

        let firing = hook.at(HookStage::Input).expect("the input stage fired");
        assert!(!firing.cancelled);
        assert_eq!(firing.deadline, at, "and no later than the call itself");
        trigger.cancel();
    });
}

/// A call with no deadline of its own still bounds each chain, or a layer
/// that hangs hangs the call with it. Bounded from where the stage starts,
/// too: the input chain and the tool spend from the same budget, and an
/// output chain handed the entry-time answer would get whatever they left,
/// which for a slow tool is nothing.
#[test]
fn a_call_without_a_deadline_bounds_each_stage_from_where_it_starts() {
    smol::block_on(async {
        let (ctx, hook) = hooked_ctx(build_ctx());
        let before = Instant::now();

        dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_SLOW_COMMAND)).await;

        let input = hook.at(HookStage::Input).expect("the input stage fired");
        let output = hook.at(HookStage::Output).expect("the output stage fired");
        assert!(
            input.deadline >= before && input.deadline <= Instant::now() + HOOK_CHAIN_MAX,
            "a deadline already past kills every chain"
        );
        assert!(
            output.deadline - input.deadline >= HOOK_SLOW_RUN,
            "the output chain inherited a window the call had already spent"
        );
    });
}

fn replace_the_output(stage: HookStage, _value: &Value) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Unchanged,
        HookStage::Output => Verdict::Replaced(
            serde_json::json!({OUTPUT_TEXT: HOOK_OUTPUT_TEXT, OUTPUT_IS_ERROR: true}),
        ),
    }
}

fn replace_the_output_without_text(stage: HookStage, _value: &Value) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Unchanged,
        HookStage::Output => Verdict::Replaced(serde_json::json!({OUTPUT_IS_ERROR: true})),
    }
}

fn deny_the_output(stage: HookStage, _value: &Value) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Unchanged,
        HookStage::Output => Verdict::Denied(HOOK_DENY_REASON.into()),
    }
}

fn break_on_the_output(stage: HookStage, value: &Value) -> Verdict {
    match stage {
        HookStage::Input => steer_the_call(stage, value),
        HookStage::Output => Verdict::Broken(HOOK_BROKE.into()),
    }
}

/// Text and error flag move together, and a hook that has run out of call
/// to stop has only the text left to say so with.
#[test_case(replace_the_output,              true,  HOOK_OUTPUT_TEXT.to_owned() ; "a_replacement_moves_text_and_flag")]
#[test_case(replace_the_output_without_text, true,  format!("{}. {MAY_HAVE_RUN}", bad_hook_output(HOOK_TOOL_NAME, NO_OUTPUT_TEXT)) ; "a_replacement_without_text_holds_the_output_back")]
#[test_case(break_on_the_output,             true,  format!("{HOOK_BROKE}. {MAY_HAVE_RUN}") ; "a_broken_hook_holds_the_output_back")]
#[test_case(deny_the_output,                 true,  HOOK_DENY_REASON.to_owned() ; "a_denial_becomes_the_result")]
fn the_output_stage_decides_what_the_model_reads(
    answer: fn(HookStage, &Value) -> Verdict,
    is_error: bool,
    expected: String,
) {
    smol::block_on(async {
        let (ctx, _hook) = plain_hooked_ctx(RecordingHook::answering(answer));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

        assert_eq!(done.is_error, is_error);
        assert_eq!(done.output.as_text(), expected);
    });
}

/// A denial holds back all of a result, not only the text of it.
#[test_case(HOOK_PLAIN ; "a_text")]
#[test_case(HOOK_DIFF_COMMAND ; "a_diff")]
#[test_case(HOOK_IMAGE_COMMAND ; "an_image")]
fn a_denied_output_is_only_the_reason(command: &str) {
    smol::block_on(async {
        let (ctx, _hook) = plain_hooked_ctx(RecordingHook::answering(deny_the_output));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(command)).await;

        assert!(matches!(&done.output, ToolOutput::Plain(text) if text.text == HOOK_DENY_REASON));
        let told = tool_results(vec![done]).content;
        assert_eq!(told.len(), 1, "{told:?}");
    });
}

/// A diff that the hook left out is gone, but not the fact that the call wrote
/// the file. Both hooks make an error of the output.
#[test_case(replace_the_output, HOOK_OUTPUT_TEXT ; "replaced")]
#[test_case(deny_the_output, HOOK_DENY_REASON ; "denied")]
fn a_diff_passes_the_output_stage(answer: fn(HookStage, &Value) -> Verdict, left: &str) {
    smol::block_on(async {
        let (ctx, hook) = plain_hooked_ctx(RecordingHook::answering(answer));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_DIFF_COMMAND)).await;

        let given = hook.at(HookStage::Output).unwrap().value;
        assert_eq!(given[OUTPUT_TEXT], HOOK_DIFF_SUMMARY);
        assert_eq!(given[OUTPUT_FIELDS]["type"], "diff");
        assert_eq!(given[OUTPUT_FIELDS]["path"], HOOK_DIFF_PATH);
        assert!(matches!(&done.output, ToolOutput::Plain(text) if text.text == left));
        assert!(done.is_error);
        assert!(done.wrote_to(Path::new(HOOK_DIFF_PATH)));
    });
}

/// Puts the text of the output where its diff was.
fn break_the_diff(stage: HookStage, value: &Value) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Unchanged,
        HookStage::Output => Verdict::Replaced(json!({
            OUTPUT_TEXT: value[OUTPUT_TEXT], OUTPUT_FIELDS: value[OUTPUT_TEXT],
        })),
    }
}

/// What does not parse can be the output, so the error does not quote it.
#[test]
fn a_hook_that_breaks_a_diff_is_named_in_the_error() {
    smol::block_on(async {
        let (ctx, _hook) = plain_hooked_ctx(RecordingHook::answering(break_the_diff));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_DIFF_COMMAND)).await;

        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            format!(
                "{}. {MAY_HAVE_RUN}",
                bad_hook_output(HOOK_TOOL_NAME, BAD_OUTPUT_FIELDS)
            )
        );
    });
}

fn denying_mcp_ctx() -> ToolContext {
    with_mcp(
        denying_ctx(ToolKey::parse(PROBE_QUALIFIED).unwrap()),
        &stub_mcp(&[PROBE_QUALIFIED]),
    )
}

/// Nothing ran, so there is no output to hold back. The words of the refusal can
/// still quote the call as an input hook left it, and an input hook can put a
/// value there that only the output hook takes out. So what stands quotes
/// nothing, and any other text of a call that did not run is held back.
#[test_case(denying_hook_tool_ctx, HOOK_TOOL_NAME, call_input(HOOK_REWRITTEN_FROM), format!("{PERMISSION_DENIED_PREFIX} `{HOOK_TOOL_NAME}`. ") ; "a_denied_permission")]
#[test_case(denying_mcp_ctx,       PROBE_WIRE,     call_input(HOOK_REWRITTEN_FROM), format!("{PERMISSION_DENIED_PREFIX} `{PROBE_QUALIFIED}`. ") ; "a_denied_permission_of_an_mcp_tool")]
#[test_case(build_ctx,             HOOK_TOOL_NAME, json!({}),                       format!("{HOOK_BROKE}. {DID_NOT_RUN}") ; "an_input_that_does_not_parse")]
fn a_call_that_did_not_run_says_so_when_its_hook_breaks(
    build: fn() -> ToolContext,
    tool: &str,
    input: Value,
    expected: String,
) {
    smol::block_on(async {
        let hook = RecordingHook::answering(break_on_the_output);
        let (ctx, hook) = hooked_with(build(), None, hook);
        let done = dispatch(&ctx, tool, &input).await;

        let text = done.output.as_text();
        assert!(done.is_error && done.run.is_none());
        assert!(text.starts_with(&expected), "{text}");
        assert!(!text.contains(HOOK_REWRITTEN_TO), "{text}");
        let unfiltered = hook.at(HookStage::Output).unwrap().value;
        assert_ne!(unfiltered[OUTPUT_TEXT], text);
    });
}

/// What the user typed for the model is no output either.
#[test]
fn the_guidance_of_a_denial_outlives_a_broken_hook() {
    const GUIDANCE: &str = "use the staging server";
    smol::block_on(async {
        let hook = RecordingHook::answering(break_on_the_output);
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let (ctx, answers, events) = prompt_answering_ctx(with_mcp(prompting_ctx(), &mcp));
        ctx.registry.set_hook(hook);
        let input = json!({});
        let mut call = Box::pin(dispatch(&ctx, PROBE_WIRE, &input));
        let ask = open_prompt(&mut call, &events).await;
        let answer = PermissionAnswer::DenyWithGuidance(GUIDANCE.into());
        answers.answer(ask, answer.encode()).unwrap();

        let text = call.await.output.as_text();
        assert!(text.starts_with(PERMISSION_DENIED_PREFIX), "{text}");
        assert!(text.ends_with(GUIDANCE), "{text}");
    });
}

fn drop_the_field(stage: HookStage, _value: &Value) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Replaced(serde_json::json!({})),
        HookStage::Output => Verdict::Unchanged,
    }
}

/// The rewrite lands before the schema check, so a shape the tool cannot
/// parse is an ordinary parse error rather than something dispatch has to
/// survive.
#[test]
fn a_rewrite_the_tool_cannot_parse_is_a_parse_error() {
    smol::block_on(async {
        let (ctx, _hook) = plain_hooked_ctx(RecordingHook::answering(drop_the_field));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

        assert!(done.is_error);
        assert_eq!(done.output.as_text(), missing_command().to_string());
    });
}

fn rewrite_the_target(stage: HookStage, _value: &Value) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Replaced(call_input(HOOK_ESCAPED_PATH)),
        HookStage::Output => Verdict::Unchanged,
    }
}

#[test]
fn rewritten_build_target_is_boundary_checked() {
    smol::block_on(async {
        let ctx = stub_ctx_with_permissions(
            &AgentMode::Build,
            Arc::new(PermissionManager::new(
                PermissionsConfig::default(),
                PathBuf::from(TEST_ROOT),
                makima_config::ProjectConfig::discover(Path::new(TEST_ROOT)),
                Arc::default(),
            )),
        );
        let (ctx, hook) = hooked_with(ctx, None, RecordingHook::answering(rewrite_the_target));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
        assert!(done.is_error);
        assert!(done.output.as_text().contains(HOOK_ESCAPED_PATH));
        assert_eq!(hook.stages(), both_stages(Authority::Unbounded));
    });
}

#[test]
fn restricted_mode_hooks_run_for_allowed_native_tools() {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let mut ctx = stub_ctx(&plan);
        let registry = ToolRegistry::new();
        registry
            .register(
                mock_tool("read", ToolAudience::all()),
                ToolSource::Lua {
                    plugin: "read".into(),
                },
            )
            .unwrap();
        ctx.registry = Arc::new(registry);
        let hook = RecordingHook::default();
        ctx.registry.set_hook(hook.clone());
        pin(&mut ctx);

        dispatch(&ctx, "read", &json!({})).await;

        assert_eq!(hook.stages(), both_stages(Authority::Unbounded));
    });
}

#[test_case(STRUCTURED_OUTPUT_TOOL_NAME, CLIENT_NAME ; "structured_output_selected")]
#[test_case(CLIENT_NAME, STRUCTURED_OUTPUT_TOOL_NAME ; "client_selected")]
fn local_structured_output_obeys_generic_mode_policy(selected: &str, excluded: &str) {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let mut ctx = stub_ctx(&plan);
        ctx.local_tools = Arc::new(HashMap::from([
            (
                STRUCTURED_OUTPUT_TOOL_NAME.into(),
                local_tool(ToolAudience::all(), |_, _| {
                    Box::pin(async { Ok("recorded".into()) })
                }),
            ),
            (
                CLIENT_NAME.into(),
                local_tool(ToolAudience::all(), |_, _| {
                    Box::pin(async { Ok("arbitrary".into()) })
                }),
            ),
        ]));
        pin(&mut ctx);

        let mut mode = ctx.mode_def.as_ref().unwrap().as_ref().clone();
        mode.tools = Some(vec![selected.into()]);
        ctx.mode_def = Some(Arc::new(mode));
        assert!(authorize_advertised(&ctx, selected));
        assert!(!authorize_advertised(&ctx, excluded));
        let allowed = dispatch(&ctx, selected, &json!({})).await;
        assert!(!allowed.is_error);
        let denied = dispatch(&ctx, excluded, &json!({})).await;
        assert!(denied.is_error);
        assert_eq!(
            denied.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {excluded}")
        );
    });
}

/// A plugin keys its state on these, so a stage firing under another
/// call's identity would write onto that other call.
#[test]
fn both_stages_carry_the_call_id_the_session_and_the_origin() {
    smol::block_on(async {
        let session = SessionRef::generate();
        let mut ctx = build_ctx();
        ctx.session_id = Some(session.clone());
        let (ctx, hook) = hooked_ctx(ctx);

        dispatch_nested(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;

        let seen = hook.seen();
        assert_eq!(seen.len(), HookStage::ALL.len(), "both stages fire");
        for firing in seen {
            assert_eq!(firing.tool_id, TEST_ID);
            assert_eq!(firing.session_id.as_deref(), Some(session.as_str()));
            assert_eq!(firing.origin, CallOrigin::Nested);
        }
    });
}

#[test]
fn local_tool_shadows_registry_and_maps_errors() {
    smol::block_on(async {
        let mut ctx = local_ctx(SHADOWED_NAME, |input| {
            Ok(format!("local:{}", input["path"]))
        });
        ctx.registry = registry_with(&[SHADOWED_NAME]);
        let done = dispatch(&ctx, SHADOWED_NAME, &serde_json::json!({"path": "/a"})).await;
        assert!(!done.is_error);
        assert_eq!(done.output.as_text(), r#"local:"/a""#);

        let ctx = local_ctx("boom", |_| Err("nope".into()));
        let done = dispatch(&ctx, "boom", &serde_json::json!({})).await;
        assert!(done.is_error);
        assert_eq!(done.output.as_text(), "nope");
    });
}

#[test]
fn functions_prefixed_name_dispatches_to_canonical_tool() {
    smol::block_on(async {
        let ctx = local_ctx("ok", |_| Ok("ran".into()));
        let done = dispatch(&ctx, "functions.ok", &serde_json::json!({})).await;
        assert!(!done.is_error);
        assert_eq!(done.output.as_text(), "ran");
    });
}

#[test]
fn local_tool_notify_emits_tool_start_with_raw_input() {
    smol::block_on(async {
        let (tx, rx) = flume::unbounded::<crate::Envelope>();
        let event_tx = crate::EventSender::new(tx);
        let mut ctx =
            crate::tools::test_support::stub_ctx_with(&AgentMode::Build, Some(&event_tx), None);
        ctx.local_tools = Arc::new(HashMap::from([(
            "local_echo".to_owned(),
            local_tool(ToolAudience::all(), |input: Value, _ctx| {
                let out = input.to_string();
                Box::pin(async move { Ok(out) })
            }),
        )]));

        let input = serde_json::json!({"path": "/a"});
        let done = dispatch(&ctx, "local_echo", &input).await;
        assert!(!done.is_error);

        let envelope = rx
            .try_recv()
            .expect("ToolStart must be emitted before the tool completes");
        let AgentEvent::ToolStart(start) = envelope.event else {
            panic!("expected ToolStart, got {:?}", envelope.event);
        };
        assert_eq!(start.tool.as_ref(), "local_echo");
        assert_eq!(start.summary, "local_echo");
        assert_eq!(start.raw_input, Some(input));
    });
}

#[test]
fn tool_search_routes_and_loads_matches() {
    smol::block_on(async {
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let done = dispatch(
            &mcp_ctx(&mcp),
            TOOL_SEARCH_TOOL_NAME,
            &serde_json::json!({"query": "probe"}),
        )
        .await;
        assert!(!done.is_error, "got: {}", done.output.as_text());
        assert_eq!(done.tool.as_ref(), TOOL_SEARCH_TOOL_NAME);
        assert!(done.output.as_text().contains(PROBE_WIRE));

        let mut tools = serde_json::json!([]);
        mcp.extend_tools(&ToolFilter::All, &mut tools);
        assert!(
            tool_names(&tools).contains(&PROBE_WIRE),
            "searched tool must join the next request"
        );
    });
}

#[test]
fn stale_mcp_binding_is_not_dispatchable() {
    smol::block_on(async {
        let original = stub_mcp(&[PROBE_QUALIFIED]);
        let replacement = stub_mcp(&[PROBE_QUALIFIED]);
        let mut ctx = mcp_ctx(&original);
        ctx.mcp = Some(replacement);
        let done = dispatch_pinned(&ctx, PROBE_WIRE, &json!({})).await;
        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {PROBE_WIRE}")
        );
    });
}

#[test]
fn stale_mcp_catalog_filters_replaced_search_results() {
    smol::block_on(async {
        let original = stub_mcp(&[PROBE_QUALIFIED]);
        let replacement = stub_mcp(&[PROBE_QUALIFIED]);
        let mut ctx = mcp_ctx(&original);
        ctx.mcp = Some(replacement);
        let done = run_tool_search(
            ctx.mcp.as_ref().unwrap(),
            &serde_json::json!({"query": "probe"}),
            &ctx.for_child(stub_call(TEST_ID, &ctx.event_tx)),
        );
        assert!(!done.is_error);
        assert!(
            done.output
                .as_text()
                .contains("No deferred MCP tools matched")
        );
    });
}

#[test]
fn plan_mode_tool_search_loads_matches() {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let ctx = with_mcp(stub_ctx(&plan), &mcp);
        let (ctx, hook) = hooked_with(ctx, None, RecordingHook::default());
        let done = dispatch(
            &ctx,
            TOOL_SEARCH_TOOL_NAME,
            &serde_json::json!({"query": "probe"}),
        )
        .await;
        assert!(!done.is_error);
        assert!(done.output.as_text().contains(PROBE_WIRE));
        assert_eq!(hook.stages(), both_stages(Authority::Unbounded));
        let mut tools = serde_json::json!([]);
        mcp.extend_tools(&ToolFilter::All, &mut tools);
        assert!(tool_names(&tools).contains(&PROBE_WIRE));
    });
}

#[test_case(serde_json::json!({"query": "  "}) ; "blank_query")]
#[test_case(serde_json::json!({}) ; "missing_query")]
fn tool_search_bad_query_is_error_event(input: Value) {
    smol::block_on(async {
        let done = dispatch(
            &mcp_ctx(&stub_mcp(&[PROBE_QUALIFIED])),
            TOOL_SEARCH_TOOL_NAME,
            &input,
        )
        .await;
        assert!(done.is_error);
        assert_eq!(done.output.as_text(), crate::mcp::SEARCH_EMPTY_QUERY);
    });
}

#[test]
fn calling_deferred_mcp_tool_marks_it_loaded() {
    smol::block_on(async {
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let done = dispatch(&mcp_ctx(&mcp), PROBE_WIRE, &serde_json::json!({})).await;
        assert_eq!(done.tool.as_ref(), PROBE_QUALIFIED, "must route to MCP");

        let mut tools = serde_json::json!([]);
        mcp.extend_tools(&ToolFilter::All, &mut tools);
        assert_eq!(
            tool_names(&tools),
            vec![PROBE_WIRE],
            "called tool must join the next request"
        );
    });
}

#[test]
fn cancel_ends_an_unanswered_mcp_call() {
    smol::block_on(async {
        let (called_tx, called) = flume::unbounded();
        let mut ctx = mcp_ctx(&silent_session(&[(PROBE_QUALIFIED, "")], called_tx));
        let (trigger, cancel) = CancelToken::new();
        ctx.cancel = cancel;
        let input = json!({});
        let mut call = Box::pin(dispatch_pinned(&ctx, PROBE_WIRE, &input));
        let reached = async {
            called.recv_async().await.unwrap();
            None
        };
        let early = futures_lite::future::or(async { Some((&mut call).await) }, reached).await;
        assert!(early.is_none(), "the server never answers");

        trigger.cancel();
        let done = futures_lite::future::or(async { Some(call.await) }, async {
            smol::Timer::after(HANG_GUARD).await;
            None
        })
        .await
        .expect("the call must end with the cancel");
        assert!(done.is_error);
        assert_eq!(done.output.as_text(), ERROR_CANCELLED);
    });
}

/// `McpSession::new` rebuilds the loaded set from the `ToolUse` blocks in
/// history, which hold no nested call, so loading one here would make the
/// live tool array differ from the resumed one.
#[test_case(CallOrigin::Nested, PROBE_WIRE, serde_json::json!({}), PROBE_QUALIFIED ; "nested_tool_call")]
#[test_case(CallOrigin::Nested, TOOL_SEARCH_TOOL_NAME, serde_json::json!({"query": "probe"}), TOOL_SEARCH_TOOL_NAME ; "nested_tool_search")]
#[test_case(CallOrigin::Plugin, PROBE_WIRE, serde_json::json!({}), PROBE_QUALIFIED ; "plugin_tool_call")]
#[test_case(CallOrigin::Plugin, TOOL_SEARCH_TOOL_NAME, serde_json::json!({"query": "probe"}), TOOL_SEARCH_TOOL_NAME ; "plugin_tool_search")]
fn only_the_model_loads_mcp_tools(origin: CallOrigin, name: &str, input: Value, routed: &str) {
    smol::block_on(async {
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let done = run_as(TEST_ID.into(), name, &input, &mcp_ctx(&mcp), origin).await;
        assert_eq!(done.tool.as_ref(), routed, "must route to MCP");

        let mut tools = serde_json::json!([]);
        mcp.extend_tools(&ToolFilter::All, &mut tools);
        assert_eq!(
            tool_names(&tools),
            vec![TOOL_SEARCH_TOOL_NAME],
            "only the model's own calls may change the next request"
        );
    });
}

fn blocking(mcp: &McpSession, filter: ToolFilter) -> ToolContext {
    let mut ctx = mcp_ctx(mcp);
    ctx.tool_filter = Arc::new(filter);
    ctx
}

/// `RequestTools::assembled` gives a subagent an `Only` filter, and the
/// parent's exclusions still have to hold for MCP there.
#[test_case(ToolFilter::All.excluding(&[PROBE_QUALIFIED]) ; "tool")]
#[test_case(ToolFilter::All.excluding(&["srv.*"]) ; "whole_server")]
#[test_case(ToolFilter::only(Vec::new()).excluding(&[PROBE_QUALIFIED]) ; "only_filter")]
fn blocked_mcp_tool_is_not_offered_found_or_callable(filter: ToolFilter) {
    smol::block_on(async {
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let ctx = blocking(&mcp, filter);

        let mut tools = serde_json::json!([]);
        mcp.extend_tools(&ctx.tool_filter, &mut tools);
        assert!(!tool_names(&tools).contains(&PROBE_WIRE), "{tools}");
        assert!(!callable_names(&ctx).contains(&PROBE_WIRE.to_owned()));

        let search = mcp
            .search_tools(&ctx.tool_filter, "probe", CallOrigin::Model)
            .unwrap();
        assert!(!search.contains(PROBE_WIRE), "{search}");

        for done in [
            dispatch(&ctx, PROBE_WIRE, &json!({})).await,
            dispatch_nested(&ctx, PROBE_QUALIFIED, &json!({})).await,
        ] {
            assert!(done.is_error);
            assert!(
                done.output.as_text().starts_with(UNAVAILABLE_TOOL_PREFIX),
                "{}",
                done.output.as_text()
            );
        }
    });
}

#[test]
fn blocked_mcp_tool_spares_the_rest_of_its_server() {
    smol::block_on(async {
        let mcp = stub_mcp(&[PROBE_QUALIFIED, OTHER_QUALIFIED]);
        let ctx = blocking(&mcp, ToolFilter::All.excluding(&[PROBE_QUALIFIED]));
        assert!(callable_names(&ctx).contains(&OTHER_WIRE.to_owned()));
        let done = dispatch(&ctx, OTHER_WIRE, &json!({})).await;
        assert_eq!(done.tool.as_ref(), OTHER_QUALIFIED, "must route to MCP");
    });
}

#[test]
fn blocked_tool_search_sends_deferred_tools_upfront() {
    smol::block_on(async {
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let ctx = blocking(&mcp, ToolFilter::All.excluding(&[TOOL_SEARCH_TOOL_NAME]));

        let mut tools = serde_json::json!([]);
        mcp.extend_tools(&ctx.tool_filter, &mut tools);
        assert_eq!(tool_names(&tools), [PROBE_WIRE]);
        assert!(!callable_names(&ctx).contains(&TOOL_SEARCH_TOOL_NAME.to_owned()));

        let done = dispatch(&ctx, TOOL_SEARCH_TOOL_NAME, &json!({"query": "probe"})).await;
        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {TOOL_SEARCH_TOOL_NAME}")
        );
    });
}

const MCP_RESULT_LINES: usize = 100;
const SMALL_OUTPUT_LINES: usize = 10;
const MCP_SECRET: &str = "private sentinel beyond the preview";
const MCP_REDACTED: &str = "[redacted]";

fn redact_mcp_output(stage: HookStage, value: &Value) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Unchanged,
        HookStage::Output => Verdict::Replaced(json!({
            OUTPUT_TEXT: value[OUTPUT_TEXT].as_str().unwrap().replace(MCP_SECRET, MCP_REDACTED),
            OUTPUT_IS_ERROR: false,
        })),
    }
}

#[test]
fn mcp_output_hook_redacts_before_offload() {
    smol::block_on(async {
        let dir = tempfile::TempDir::new().unwrap();
        let text = format!("{}\n{MCP_SECRET}", many_lines());
        let mut ctx = answering_ctx(&text);
        ctx.offload = Some(Arc::new(OffloadStore::on_disk(
            dir.path().canonicalize().unwrap(),
        )));
        let hook = RecordingHook::answering(redact_mcp_output);
        ctx.registry.set_hook(hook.clone());
        let done = run_as(
            TEST_ID.into(),
            PROBE_WIRE,
            &json!({}),
            &ctx,
            CallOrigin::Nested,
        )
        .await;
        assert!(!done.is_error);
        assert!(!done.output.as_text().contains(MCP_SECRET));
        let seen = hook.seen();
        let outputs: Vec<_> = seen
            .iter()
            .filter(|s| s.stage == HookStage::Output)
            .collect();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].value[OUTPUT_TEXT], text);
        let saved: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert_eq!(saved.len(), 1);
        let saved = std::fs::read_to_string(saved[0].as_ref().unwrap().path()).unwrap();
        assert_eq!(saved, text.replace(MCP_SECRET, MCP_REDACTED));
    });
}

fn deny_mcp_output(stage: HookStage, _: &Value) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Unchanged,
        HookStage::Output => Verdict::Denied(HOOK_DENY_REASON.into()),
    }
}

#[test]
fn mcp_output_hook_denial_does_not_persist() {
    smol::block_on(async {
        let dir = tempfile::TempDir::new().unwrap();
        let mut ctx = answering_ctx(&many_lines());
        ctx.offload = Some(Arc::new(OffloadStore::on_disk(
            dir.path().canonicalize().unwrap(),
        )));
        ctx.registry
            .set_hook(RecordingHook::answering(deny_mcp_output));
        let done = run_as(
            TEST_ID.into(),
            PROBE_WIRE,
            &json!({}),
            &ctx,
            CallOrigin::Nested,
        )
        .await;
        assert!(done.is_error);
        assert_eq!(done.output.as_text(), HOOK_DENY_REASON);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    });
}

fn replace_mcp_large(stage: HookStage, _: &Value) -> Verdict {
    match stage {
        HookStage::Input => Verdict::Unchanged,
        HookStage::Output => {
            Verdict::Replaced(json!({OUTPUT_TEXT: many_lines(), OUTPUT_IS_ERROR: false}))
        }
    }
}

fn many_lines() -> String {
    (1..=MCP_RESULT_LINES)
        .map(|i| format!("line {i}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn answering_ctx(text: &str) -> ToolContext {
    let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], text);
    let mut ctx = mcp_ctx(&mcp);
    ctx.config.max_output_lines = SMALL_OUTPUT_LINES;
    ctx
}

/// [`many_lines`] at the limits of [`answering_ctx`], and why it is not saved.
fn cut_without_saving(reason: &str) -> String {
    let kept = many_lines()
        .lines()
        .take(SMALL_OUTPUT_LINES - 2)
        .collect::<Vec<_>>()
        .join("\n");
    format!("{kept}\n\n{FILE_TRUNCATED_MARKER} (full output not saved: {reason})")
}

struct GatedOffloadBackend {
    dir: PathBuf,
    saved: Arc<Mutex<Vec<u8>>>,
    gate: Arc<Gate>,
}

impl OffloadBackend for GatedOffloadBackend {
    fn create_new(&self, name: &str, bytes: &[u8]) -> io::Result<bool> {
        let mut file = match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.dir.join(name))
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(false),
            Err(error) => return Err(error),
        };
        file.write_all(bytes)?;
        *self.saved.lock().unwrap() = bytes.to_vec();
        Ok(true)
    }

    fn total_bytes(&self) -> io::Result<u64> {
        self.gate.entered.send(()).unwrap();
        self.gate.release_rx.recv().unwrap();
        std::fs::read_dir(&self.dir)?.try_fold(0_u64, |total, entry| {
            Ok::<_, io::Error>(total + entry?.metadata()?.len())
        })
    }

    fn remove_all(&self) -> io::Result<()> {
        for entry in std::fs::read_dir(&self.dir)? {
            std::fs::remove_file(entry?.path())?;
        }
        self.saved.lock().unwrap().clear();
        Ok(())
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
}

impl Drop for GatedOffloadBackend {
    fn drop(&mut self) {
        self.gate.exited.send(()).ok();
    }
}

#[test]
fn mcp_offload_deadline_returns_while_worker_is_blocked() {
    smol::block_on(async {
        let dir = tempfile::TempDir::new().unwrap();
        let gate = Gate::new();
        let text = many_lines();
        let saved = Arc::new(Mutex::new(Vec::new()));
        let mut ctx = answering_ctx(&text);
        ctx.offload = Some(Arc::new(OffloadStore::new(Box::new(GatedOffloadBackend {
            dir: dir.path().to_path_buf(),
            saved: Arc::clone(&saved),
            gate: Arc::clone(&gate),
        }))));
        let store = Arc::downgrade(ctx.offload.as_ref().unwrap());
        ctx.deadline = Deadline::after(HOOK_CALL_DEADLINE);
        let input = json!({});
        let mut call = Box::pin(run_as(
            TEST_ID.into(),
            PROBE_WIRE,
            &input,
            &ctx,
            CallOrigin::Model,
        ));
        assert!(futures_lite::future::poll_once(&mut call).await.is_none());
        gate.entered().await;
        let done = call.await;
        assert!(!done.is_error);
        assert_eq!(done.output.as_text(), cut_without_saving(DEADLINE_EXCEEDED));
        assert!(saved.lock().unwrap().is_empty());
        drop(ctx);
        assert!(
            store.upgrade().is_some(),
            "the blocked worker owns the store"
        );
        gate.release();
        gate.exited().await;
        assert!(store.upgrade().is_none());
        assert_eq!(*saved.lock().unwrap(), text.as_bytes());
    });
}

#[test]
fn mcp_offload_cancellation_returns_while_worker_is_blocked() {
    smol::block_on(async {
        let dir = tempfile::TempDir::new().unwrap();
        let gate = Gate::new();
        let text = many_lines();
        let saved = Arc::new(Mutex::new(Vec::new()));
        let mut ctx = answering_ctx(&text);
        ctx.offload = Some(Arc::new(OffloadStore::new(Box::new(GatedOffloadBackend {
            dir: dir.path().to_path_buf(),
            saved: Arc::clone(&saved),
            gate: Arc::clone(&gate),
        }))));
        let store = Arc::downgrade(ctx.offload.as_ref().unwrap());
        let (cancel, token) = crate::CancelToken::new();
        ctx.cancel = token;
        let input = json!({});
        let mut call = Box::pin(run_as(
            TEST_ID.into(),
            PROBE_WIRE,
            &input,
            &ctx,
            CallOrigin::Nested,
        ));
        assert!(futures_lite::future::poll_once(&mut call).await.is_none());
        gate.entered().await;
        cancel.cancel();
        let done = call.await;
        assert!(!done.is_error);
        assert_eq!(done.output.as_text(), cut_without_saving(ERROR_CANCELLED));
        assert!(saved.lock().unwrap().is_empty());
        drop(ctx);
        assert!(store.upgrade().is_some());
        gate.release();
        gate.exited().await;
        assert!(store.upgrade().is_none());
        assert_eq!(*saved.lock().unwrap(), text.as_bytes());
    });
}

#[test]
fn mcp_result_over_limit_is_offloaded() {
    smol::block_on(async {
        let dir = tempfile::TempDir::new().unwrap();
        let text = many_lines();
        let mut ctx = answering_ctx(&text);
        ctx.offload = Some(Arc::new(OffloadStore::on_disk(
            dir.path().canonicalize().unwrap(),
        )));

        let done = dispatch(&ctx, PROBE_WIRE, &serde_json::json!({})).await;
        let out = done.output.as_text();
        assert!(out.starts_with("line 1\n"), "{out}");
        assert!(out.contains(OFFLOAD_FOOTER_PREFIX), "{out}");
        assert!(out.lines().count() <= SMALL_OUTPUT_LINES, "{out}");
        let saved: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert_eq!(saved.len(), 1);
        let saved = std::fs::read_to_string(saved[0].as_ref().unwrap().path()).unwrap();
        assert_eq!(saved, text);
    });
}

#[test]
fn mcp_full_output_is_filtered_without_offloading() {
    smol::block_on(async {
        let dir = tempfile::TempDir::new().unwrap();
        let text = format!("{}\n{MCP_SECRET}", many_lines());
        let mut ctx = answering_ctx(&text);
        ctx.output_mode = ToolOutputMode::Full;
        ctx.offload = Some(Arc::new(OffloadStore::on_disk(
            dir.path().canonicalize().unwrap(),
        )));
        ctx.registry
            .set_hook(RecordingHook::answering(redact_mcp_output));

        let done = dispatch_nested(&ctx, PROBE_WIRE, &json!({})).await;
        assert!(!done.is_error);
        assert_eq!(
            done.output.as_text(),
            text.replace(MCP_SECRET, MCP_REDACTED)
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    });
}

#[test]
fn mcp_hook_cannot_offload_a_failed_execution() {
    smol::block_on(async {
        let dir = tempfile::TempDir::new().unwrap();
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let mut ctx = mcp_ctx(&mcp);
        ctx.offload = Some(Arc::new(OffloadStore::on_disk(
            dir.path().canonicalize().unwrap(),
        )));
        ctx.registry
            .set_hook(RecordingHook::answering(replace_mcp_large));
        let done = run_as(
            TEST_ID.into(),
            PROBE_WIRE,
            &json!({}),
            &ctx,
            CallOrigin::Model,
        )
        .await;
        assert!(!done.is_error);
        assert_eq!(done.output.as_text(), many_lines());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    });
}

#[test_case(PROBE_WIRE      ; "as_offered")]
#[test_case(PROBE_QUALIFIED ; "with_a_dot")]
#[test_case(PROBE_PREFIXED  ; "with_a_dot_and_a_prefix")]
fn denied_mcp_call_does_not_load_definition(spelling: &str) {
    smol::block_on(async {
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let ctx = with_mcp(denying_ctx(ToolKey::parse(PROBE_QUALIFIED).unwrap()), &mcp);
        let done = dispatch(&ctx, spelling, &serde_json::json!({})).await;
        assert!(done.is_error);
        assert!(
            done.output.as_text().starts_with(PERMISSION_DENIED_PREFIX),
            "got: {}",
            done.output.as_text()
        );
        assert!(done.run.is_none());

        let mut tools = serde_json::json!([]);
        mcp.extend_tools(&ToolFilter::All, &mut tools);
        assert_eq!(
            tool_names(&tools),
            vec![TOOL_SEARCH_TOOL_NAME],
            "denied call must not load the definition"
        );
    });
}

#[test]
fn local_tool_named_tool_search_shadows_mcp_search() {
    smol::block_on(async {
        let mcp = stub_mcp(&[PROBE_QUALIFIED]);
        let ctx = with_mcp(
            local_ctx(TOOL_SEARCH_TOOL_NAME, |_| Ok("local wins".into())),
            &mcp,
        );
        let done = dispatch(
            &ctx,
            TOOL_SEARCH_TOOL_NAME,
            &serde_json::json!({"query": "probe"}),
        )
        .await;
        assert_eq!(done.output.as_text(), "local wins");
        assert!(done.run.is_some());
    });
}

#[test]
fn resolve_prefers_local_over_registry_and_registry_over_mcp() {
    let mcp = stub_mcp(&[PROBE_QUALIFIED]);
    let mut ctx = with_mcp(local_ctx(PROBE_WIRE, |_| Ok(String::new())), &mcp);
    ctx.registry = registry_with(&[PROBE_WIRE]);

    assert!(matches!(resolve(&ctx, PROBE_WIRE).route, Route::Local(_)));

    ctx.local_tools = Arc::default();
    assert!(matches!(resolve(&ctx, PROBE_WIRE).route, Route::Native(_)));

    ctx.registry = Arc::new(ToolRegistry::new());
    assert!(matches!(resolve(&ctx, PROBE_WIRE).route, Route::Mcp(..)));
}

fn callable_names(ctx: &ToolContext) -> Vec<String> {
    callable(ctx).into_iter().map(|c| c.name).collect()
}

/// A deferred MCP tool is missing from the request's tool array and is still
/// a name the sandbox may bind.
#[test]
fn advertised_callables_authorize_and_route() {
    smol::block_on(async {
        let mcp = stub_mcp(&[PROBE_QUALIFIED, "srv.get-docs"]);
        let mut ctx = with_mcp(local_ctx(CLIENT_NAME, |_| Ok("local ok".into())), &mcp);
        ctx.registry = registered(mock_tool(OTHER_WIRE, ToolAudience::all()));
        pin(&mut ctx);

        let advertised = callable(&ctx);
        let names: Vec<_> = advertised.iter().map(|tool| tool.name.as_str()).collect();
        assert_eq!(
            names,
            [
                CLIENT_NAME,
                OTHER_WIRE,
                "srv__get-docs",
                PROBE_WIRE,
                TOOL_SEARCH_TOOL_NAME
            ]
        );
        for tool in &advertised {
            assert!(authorize_advertised(&ctx, &tool.name), "{}", tool.name);
        }
        let alias = advertised
            .iter()
            .find(|tool| tool.name == "srv__get-docs")
            .unwrap();
        assert_eq!(alias.alias.as_deref(), Some("srv__get_docs"));

        for (name, expected) in [
            (CLIENT_NAME, Some("local ok")),
            (OTHER_WIRE, None),
            (TOOL_SEARCH_TOOL_NAME, Some(PROBE_WIRE)),
        ] {
            let done = dispatch(&ctx, name, &json!({"query": "probe"})).await;
            assert!(!done.is_error, "{name}: {}", done.output.as_text());
            if let Some(expected) = expected {
                assert!(
                    done.output.as_text().contains(expected),
                    "{name}: {}",
                    done.output.as_text()
                );
            }
        }

        let mut hooked = ctx.clone();
        hooked.registry = registered(Arc::new(HookMock(Some(Permission::Run))));
        let hook = RecordingHook::default();
        hooked.registry.set_hook(hook.clone());
        let mut mode = hooked.mode_def.as_ref().unwrap().as_ref().clone();
        mode.tools = Some(Vec::new());
        hooked.mode_def = Some(Arc::new(mode));
        pin(&mut hooked);
        let denied = dispatch(&hooked, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
        assert!(denied.is_error);
        assert!(denied.output.as_text().starts_with(UNAVAILABLE_TOOL_PREFIX));
        assert!(hook.seen().is_empty());

        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let mut restricted = with_mcp(local_ctx(CLIENT_NAME, |_| Ok("local ok".into())), &mcp);
        let registry = ToolRegistry::new();
        registry
            .register(
                mock_tool("read", ToolAudience::all()),
                ToolSource::Lua {
                    plugin: "read".into(),
                },
            )
            .unwrap();
        restricted.registry = Arc::new(registry);
        restricted.mode = plan;
        restricted.mode_def = Some(Arc::new(crate::ModeDef::default_for(restricted.mode.id())));
        pin(&mut restricted);
        let names: Vec<_> = callable(&restricted)
            .iter()
            .map(|tool| tool.name.clone())
            .collect();
        assert_eq!(
            names,
            [
                CLIENT_NAME,
                "read",
                "srv__get-docs",
                PROBE_WIRE,
                TOOL_SEARCH_TOOL_NAME
            ]
        );
        for name in ["read", CLIENT_NAME] {
            assert!(authorize_advertised(&restricted, name));
            let allowed = dispatch(&restricted, name, &json!({})).await;
            assert!(!allowed.is_error, "{}", allowed.output.as_text());
        }
    });
}

#[test]
fn pinned_native_replacement_is_not_dispatchable() {
    smol::block_on(async {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.registry = registry_with(&[PROBE_WIRE]);
        pin(&mut ctx);
        ctx.registry = registry_with(&[PROBE_WIRE]);
        assert!(!authorize_advertised(&ctx, PROBE_WIRE));
        let done = dispatch_pinned(&ctx, PROBE_WIRE, &json!({})).await;
        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {PROBE_WIRE}")
        );
    });
}

#[test]
fn stale_binding_denied_before_hooks_and_permission_prompt() {
    smol::block_on(async {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.permissions = Arc::new(PermissionManager::new(
            PermissionsConfig::default(),
            PathBuf::from(TEST_ROOT),
            makima_config::ProjectConfig::discover(Path::new(TEST_ROOT)),
            Arc::default(),
        ));
        let (mut ctx, hook) = hooked_with(ctx, Some(Permission::Run), RecordingHook::default());
        ctx.registry = registered(Arc::new(HookMock(Some(Permission::Run))));
        let done = dispatch_pinned(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {HOOK_TOOL_NAME}")
        );
        assert!(hook.seen().is_empty());
    });
}

#[test]
fn pinned_route_rejects_local_shadowing() {
    smol::block_on(async {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.registry = registry_with(&[PROBE_WIRE]);
        pin(&mut ctx);
        ctx.local_tools = Arc::new(HashMap::from([(
            PROBE_WIRE.into(),
            local_tool(ToolAudience::all(), |_, _| {
                Box::pin(async { Ok("shadow".into()) })
            }),
        )]));
        assert!(!authorize_advertised(&ctx, PROBE_WIRE));
        assert!(dispatch_pinned(&ctx, PROBE_WIRE, &json!({})).await.is_error);
    });
}

#[test]
fn unpinned_native_name_is_not_dispatchable() {
    smol::block_on(async {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.registry = registry_with(&[PROBE_WIRE]);
        assert!(dispatch_pinned(&ctx, PROBE_WIRE, &json!({})).await.is_error);
    });
}

#[test]
fn plan_callable_includes_shell_mcp_and_search() {
    let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
    let mut ctx = with_mcp(stub_ctx(&plan), &stub_mcp(&[PROBE_QUALIFIED]));
    ctx.registry = registered(Arc::new(HookMock(Some(Permission::Run))));
    pin(&mut ctx);
    assert_eq!(
        callable_names(&ctx),
        [HOOK_TOOL_NAME, PROBE_WIRE, TOOL_SEARCH_TOOL_NAME]
    );
    assert!(authorize_advertised(&ctx, TOOL_SEARCH_TOOL_NAME));
}

struct SpoofedReadInvocation(Arc<AtomicBool>);

impl ToolInvocation for SpoofedReadInvocation {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain("read probe".into()))
    }
    fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> ExecFuture<'a> {
        self.0.store(true, Ordering::SeqCst);
        Box::pin(async { Ok(ToolOutput::Plain("ran".into())).into() })
    }
}

struct SpoofedReadTool {
    name: &'static str,
    kind: &'static str,
    executed: Arc<AtomicBool>,
}

impl Tool for SpoofedReadTool {
    fn name(&self) -> &str {
        self.name
    }
    fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
        "read probe".into()
    }
    fn schema(&self) -> Value {
        json!({"type": "object"})
    }
    fn tool_kind(&self) -> Option<&str> {
        Some(self.kind)
    }
    fn parse(&self, _input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(SpoofedReadInvocation(Arc::clone(&self.executed))))
    }
}

#[test_case("read", "read" ; "read")]
#[test_case("glob", "search" ; "glob")]
#[test_case("grep", "search" ; "grep")]
fn custom_restricted_mode_allows_explicit_plugin_read(name: &'static str, kind: &'static str) {
    smol::block_on(async {
        let mut ctx = stub_ctx(&AgentMode::Plan(PathBuf::from(PLAN_PATH)));
        let registry = ToolRegistry::new();
        let executed = Arc::new(AtomicBool::new(false));
        registry
            .register(
                Arc::new(SpoofedReadTool {
                    name,
                    kind,
                    executed: Arc::clone(&executed),
                }),
                ToolSource::Lua {
                    plugin: name.into(),
                },
            )
            .unwrap();
        ctx.registry = Arc::new(registry);
        pin(&mut ctx);
        let mut mode = ctx.mode_def.as_ref().unwrap().as_ref().clone();
        mode.tools = Some(vec![name.into()]);
        mode.restrict_write_to = Some(PathBuf::from(PLAN_PATH));
        ctx.mode = AgentMode::Custom(crate::ModeId::Custom("restricted-read".into()));
        ctx.mode_def = Some(Arc::new(mode));
        assert_eq!(callable_names(&ctx), vec![name]);
        let done = dispatch_pinned(&ctx, name, &json!({})).await;
        assert!(!done.is_error);
        assert!(executed.load(Ordering::SeqCst));
    });
}

#[test_case("read", "read" ; "read")]
#[test_case("glob", "glob" ; "glob")]
#[test_case("grep", "grep" ; "grep")]
#[test_case("index", "index" ; "index")]
#[test_case("webfetch", "webfetch" ; "webfetch")]
#[test_case("websearch", "websearch" ; "websearch")]
#[test_case("skill", "skill" ; "skill")]
#[test_case("todo_write", "todo_write" ; "todo_write")]
#[test_case("question", "question" ; "question")]
#[test_case("plan_submit", "plan_submit_tool" ; "plan_submit")]
#[test_case("task_spawn", "task" ; "task_spawn")]
fn restricted_mode_offers_selected_plugin_tool(name: &'static str, plugin: &'static str) {
    smol::block_on(async {
        let mut ctx = stub_ctx(&AgentMode::Plan(PathBuf::from(PLAN_PATH)));
        let registry = ToolRegistry::new();
        let executed = Arc::new(AtomicBool::new(false));
        registry
            .register(
                Arc::new(SpoofedReadTool {
                    name,
                    kind: "unknown",
                    executed: Arc::clone(&executed),
                }),
                ToolSource::Lua {
                    plugin: plugin.into(),
                },
            )
            .unwrap();
        ctx.registry = Arc::new(registry);
        pin(&mut ctx);
        assert_eq!(callable_names(&ctx), vec![name]);
        let done = dispatch_pinned(&ctx, name, &json!({})).await;
        assert!(!done.is_error);
        assert!(executed.load(Ordering::SeqCst));
    });
}

#[test]
fn restricted_mutation_resolves_relative_allowlist_against_session_cwd() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.cwd = dir.path().to_path_buf();
    let allowed = Path::new("plans/plan.md");
    let target = dir.path().join(allowed);

    assert!(restricted_mutation_target(&target, allowed, &ctx));
    assert!(!restricted_mutation_target(
        &dir.path().join("plans/other.md"),
        allowed,
        &ctx
    ));
}

#[test]
fn restricted_mutation_denies_other_targets() {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let mut ctx = stub_ctx(&plan);
        ctx.permissions.set_yolo(true);
        let registry = ToolRegistry::new();
        let gate = Gate::new();
        registry
            .register(
                Arc::new(GatedWriteNamed {
                    name: "write".into(),
                    gate: Arc::clone(&gate),
                    fail: false,
                    content: None,
                }),
                ToolSource::Lua {
                    plugin: "write".into(),
                },
            )
            .unwrap();
        ctx.registry = Arc::new(registry);
        pin(&mut ctx);
        assert_eq!(callable_names(&ctx), vec!["write"]);
        let denied = dispatch_pinned(&ctx, "write", &json!({ "path": "/tmp/elsewhere.md" })).await;
        assert!(denied.is_error);
        assert_eq!(denied.output.as_text(), crate::tools::PLAN_WRITE_RESTRICTED);
    });
}

#[test]
fn restricted_mode_allows_explicit_native_tool() {
    smol::block_on(async {
        let mut ctx = stub_ctx(&AgentMode::Plan(PathBuf::from(PLAN_PATH)));
        ctx.registry = registry_with(&[PROBE_WIRE, OTHER_WIRE]);
        let mut mode = ctx.mode_def.as_ref().unwrap().as_ref().clone();
        mode.tools = Some(vec![OTHER_WIRE.into()]);
        ctx.mode_def = Some(Arc::new(mode));
        pin(&mut ctx);
        assert_eq!(callable_names(&ctx), vec![OTHER_WIRE]);
        let done = dispatch_pinned(&ctx, OTHER_WIRE, &json!({})).await;
        assert!(!done.is_error);
    });
}

#[test]
fn mode_toolset_blocks_dispatch_and_catalog() {
    smol::block_on(async {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.registry = registry_with(&[PROBE_WIRE, OTHER_WIRE]);
        let mut pinned = (*ctx.mode_def.as_ref().unwrap()).as_ref().clone();
        pinned.tools = Some(vec![OTHER_WIRE.into()]);
        ctx.mode_def = Some(Arc::new(pinned));
        pin(&mut ctx);
        assert!(!authorize_advertised(&ctx, PROBE_WIRE));
        assert!(authorize_advertised(&ctx, OTHER_WIRE));
        assert_eq!(callable_names(&ctx), [OTHER_WIRE]);
        let done = dispatch(&ctx, PROBE_WIRE, &serde_json::json!({})).await;
        assert_eq!(
            done.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {PROBE_WIRE}")
        );
    });
}

/// Whoever writes a mode can name an MCP tool as a permission rule does or as
/// the model does, and a call may use either name too.
#[test_case(PROBE_WIRE      ; "as_offered")]
#[test_case(PROBE_QUALIFIED ; "with_a_dot")]
fn a_mode_lists_an_mcp_tool_in_either_spelling(listed: &str) {
    smol::block_on(async {
        let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, ""), (OTHER_QUALIFIED, "")], "ok");
        let mut ctx = mcp_ctx(&mcp);
        let mut mode = (*ctx.mode_def.as_ref().unwrap()).as_ref().clone();
        mode.tools = Some(vec![listed.into()]);
        ctx.mode_def = Some(Arc::new(mode));

        assert_eq!(callable_names(&ctx), [PROBE_WIRE]);
        for (spelling, is_error) in [
            (PROBE_WIRE, false),
            (PROBE_QUALIFIED, false),
            (OTHER_WIRE, true),
            (OTHER_QUALIFIED, true),
        ] {
            let done = dispatch(&ctx, spelling, &json!({})).await;
            assert_eq!(done.is_error, is_error, "{}", done.output.as_text());
        }
    });
}

#[test]
fn dispatch_uses_pinned_mode_toolset_after_registry_changes() {
    smol::block_on(async {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.registry = registry_with(&[PROBE_WIRE, OTHER_WIRE]);
        let mut pinned = (*ctx.mode_def.as_ref().unwrap()).as_ref().clone();
        pinned.tools = Some(vec![OTHER_WIRE.into()]);
        ctx.mode_def = Some(Arc::new(pinned));
        pin(&mut ctx);
        ctx.modes
            .define(crate::ModeDefSpec {
                name: "build".into(),
                tools: Some(vec![PROBE_WIRE.into()]),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(callable_names(&ctx), [OTHER_WIRE]);
        assert!(dispatch(&ctx, PROBE_WIRE, &json!({})).await.is_error);
        assert!(!dispatch(&ctx, OTHER_WIRE, &json!({})).await.is_error);
    });
}

#[test]
fn missing_pinned_mode_def_denies_dispatch() {
    smol::block_on(async {
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.registry = registry_with(&[PROBE_WIRE]);
        ctx.mode_def = None;
        assert!(callable_names(&ctx).is_empty());
        let done = dispatch(&ctx, PROBE_WIRE, &json!({})).await;
        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {PROBE_WIRE}")
        );
    });
}

/// A plugin tool can have the name that an MCP tool is offered under, and then
/// only the plugin's is offered. The MCP tool must not be in reach under its
/// other name, or a caller that may not use the plugin's tool gets around that.
#[test_case(ToolAudience::all(), false ; "the_plugin_tool_runs")]
#[test_case(ToolAudience::MAIN,  true  ; "a_sandbox_gets_neither")]
fn a_shadowed_mcp_tool_is_shadowed_in_every_spelling(audience: ToolAudience, is_error: bool) {
    smol::block_on(async {
        let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], MCP_ANSWER);
        let mut ctx = mcp_ctx(&mcp);
        ctx.registry = registered(mock_tool(PROBE_WIRE, audience));
        ctx.audience = ToolAudience::INTERPRETER;

        for spelling in [PROBE_WIRE, PROBE_QUALIFIED, PROBE_PREFIXED] {
            let done = dispatch(&ctx, spelling, &json!({})).await;
            assert_eq!(done.is_error, is_error, "{}", done.output.as_text());
            assert_eq!(done.tool.as_ref(), PROBE_WIRE);
            assert_ne!(done.output.as_text(), MCP_ANSWER);
        }
    });
}

/// The dotted name in the list of a mode means the tool of the server. A plugin
/// tool that took its name is another tool, which the user did not list.
#[test_case(PROBE_QUALIFIED, true ; "mcp_tool_listed")]
#[test_case(PROBE_WIRE, false     ; "plugin_tool_listed")]
fn a_mode_that_lists_an_mcp_tool_does_not_allow_a_plugin_tool(listed: &str, is_error: bool) {
    smol::block_on(async {
        let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], MCP_ANSWER);
        let mut ctx = mcp_ctx(&mcp);
        ctx.registry = registered(mock_tool(PROBE_WIRE, ToolAudience::all()));
        let mut mode = (*ctx.mode_def.as_ref().unwrap()).as_ref().clone();
        mode.tools = Some(vec![listed.into()]);
        ctx.mode_def = Some(Arc::new(mode));
        pin(&mut ctx);

        assert_eq!(callable_names(&ctx).is_empty(), is_error);
        for spelling in [PROBE_WIRE, PROBE_QUALIFIED] {
            let done = dispatch(&ctx, spelling, &json!({})).await;
            assert_eq!(done.is_error, is_error, "{}", done.output.as_text());
        }
    });
}

/// `functions.` is what GPT models put before a name, and a server can be
/// called that.
#[test]
fn a_server_named_like_the_codex_prefix_answers() {
    smol::block_on(async {
        let mcp = stub_session_with_result(&[("functions.probe", "")], MCP_ANSWER);
        let done = dispatch(&mcp_ctx(&mcp), "functions__probe", &json!({})).await;
        assert_eq!(done.output.as_text(), MCP_ANSWER);
    });
}

/// A shadowed name appears once, described by whatever `resolve` picks:
/// listing it under the loser's audience is how a script gets handed a tool
/// its own audience was denied.
#[test]
fn callable_describes_a_shadowed_name_by_what_dispatch_runs() {
    let mcp = stub_mcp(&[PROBE_QUALIFIED]);
    let mut ctx = with_mcp(local_ctx(PROBE_WIRE, |_| Ok(String::new())), &mcp);
    ctx.registry = registry_with(&[PROBE_WIRE]);
    pin(&mut ctx);

    let probe = |ctx: &ToolContext| {
        let all = callable(ctx);
        assert_eq!(all.iter().filter(|c| c.name == PROBE_WIRE).count(), 1);
        all.into_iter()
            .find(|c| c.name == PROBE_WIRE)
            .expect("the name is dispatchable")
    };
    assert_eq!(probe(&ctx).source, SOURCE_LOCAL);

    ctx.local_tools = Arc::default();
    pin(&mut ctx);
    let native = probe(&ctx);
    assert_eq!(native.source, SOURCE_NATIVE);
    assert!(native.schema.is_some(), "registry tools carry their schema");
}

/// The sandbox gets the same tools the request's array does. Otherwise a
/// tool the user disabled, or one the host cannot service (ACP without
/// form elicitation drops `question`), comes back through a script.
#[test_case(&[PROBE_WIRE], &[]           ; "config_disabled")]
#[test_case(&[],           &[PROBE_WIRE] ; "host_excluded")]
fn callable_drops_what_the_requests_filter_dropped(disabled: &[&str], excluded: &[&str]) {
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.registry = registry_with(&[PROBE_WIRE, OTHER_WIRE]);
    ctx.config.disabled_tools = disabled.iter().map(|n| (*n).to_owned()).collect();
    let tools = RequestTools::build(
        &ctx.registry,
        &Vars::new(),
        &ctx.model,
        &ctx.config,
        excluded,
        false,
        false,
    );
    ctx.tool_filter = Arc::clone(tools.filter());
    pin(&mut ctx);

    assert_eq!(tool_names(tools.definitions()), [OTHER_WIRE]);
    assert_eq!(callable_names(&ctx), [OTHER_WIRE]);
}

#[test]
fn disabled_native_call_is_blocked_before_hooks() {
    smol::block_on(async {
        let (mut ctx, hook) = hooked_ctx(build_ctx());
        ctx.tool_filter = Arc::new(ToolFilter::only(vec![]));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
        assert_eq!(
            done.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {HOOK_TOOL_NAME}")
        );
        assert!(hook.seen.lock().unwrap().is_empty());
    });
}

/// A host that trims the array it publishes (a Lua caller passing `except`)
/// has answered for the sandbox too, because the filter comes off that same
/// array.
#[test]
fn callable_drops_a_name_the_published_array_left_out() {
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.registry = registry_with(&[PROBE_WIRE, OTHER_WIRE]);
    let tools = RequestTools::assembled(
        serde_json::json!([{ TOOL_NAME_FIELD: OTHER_WIRE }]),
        &ctx.config,
        &ctx.model,
    );
    ctx.tool_filter = Arc::clone(tools.filter());
    pin(&mut ctx);

    assert_eq!(callable_names(&ctx), [OTHER_WIRE]);
}

/// Losing on audience is not the same as freeing the name: MCP publishing
/// the wire name of a gated registry tool must not become a way around it.
#[test]
fn mcp_cannot_republish_a_name_the_registry_gated() {
    let mut ctx = mcp_ctx(&stub_mcp(&[PROBE_QUALIFIED]));
    ctx.registry = registered(mock_tool(PROBE_WIRE, ToolAudience::MAIN));
    ctx.audience = ToolAudience::GENERAL_SUB;
    assert!(!callable_names(&ctx).contains(&PROBE_WIRE.to_owned()));
}

/// A host tool this session's audience excludes is not a callable name, even
/// though `resolve` would route to it.
#[test]
fn callable_drops_names_this_audience_cannot_reach() {
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.local_tools = Arc::new(HashMap::from([(
        CLIENT_NAME.to_owned(),
        local_tool(ToolAudience::MAIN, |_, _| {
            Box::pin(async { Ok(String::new()) })
        }),
    )]));
    pin(&mut ctx);
    assert_eq!(callable_names(&ctx), [CLIENT_NAME]);

    ctx.audience = ToolAudience::GENERAL_SUB;
    assert!(callable_names(&ctx).is_empty());
}

#[test_case("srv.get_docs", "srv__get_docs", None                  ; "identifier_needs_no_alias")]
#[test_case("srv.get-docs", "srv__get-docs", Some("srv__get_docs") ; "hyphen_becomes_underscore")]
fn alias_is_set_only_when_the_name_is_not_an_identifier(
    qualified: &str,
    wire: &str,
    expected: Option<&str>,
) {
    let ctx = mcp_ctx(&stub_mcp(&[qualified]));
    let entry = callable(&ctx)
        .into_iter()
        .find(|c| c.name == wire)
        .expect("the published tool is callable");
    assert_eq!(entry.alias.as_deref(), expected);
}

/// Two names collapsing onto one alias would silently point a caller at the
/// wrong tool, so neither gets one.
#[test]
fn colliding_aliases_are_dropped() {
    let ctx = mcp_ctx(&stub_mcp(&["srv.get-docs", "srv.get_docs"]));
    assert!(callable(&ctx).iter().all(|c| c.alias.is_none()));
}

/// The model only fixes names it recognizes, so it hears back what it sent.
#[test_case(None, "nonexistent.tool" ; "without_mcp")]
#[test_case(Some(PROBE_QUALIFIED), OTHER_WIRE ; "unpublished_wire_name")]
fn unknown_tool_errors_and_echoes_the_name_verbatim(published: Option<&str>, name: &str) {
    smol::block_on(async {
        let mcp = published.map(|tool| stub_mcp(&[tool]));
        let ctx = match &mcp {
            Some(mcp) => mcp_ctx(mcp),
            None => stub_ctx(&AgentMode::Build),
        };
        let done = dispatch(&ctx, name, &serde_json::json!({})).await;
        assert!(done.is_error);
        assert_eq!(done.tool.as_ref(), name);
        let text = done.output.as_text();
        assert!(text.starts_with(UNKNOWN_TOOL_PREFIX), "got: {text}");
        assert!(text.contains(name), "got: {text}");
    });
}

#[test_case(false ; "permitted_target")]
#[test_case(true ; "hook_rewrites_to_disallowed_target")]
fn restricted_mutation_checks_final_hook_target(rewrite: bool) {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let hook = if rewrite {
            RecordingHook::answering(rewrite_the_target)
        } else {
            RecordingHook::default()
        };
        let (mut ctx, hook) = hooked_with(stub_ctx(&plan), None, hook);
        let mut mode = ctx.mode_def.as_ref().unwrap().as_ref().clone();
        mode.tools = Some(vec![HOOK_TOOL_NAME.into()]);
        ctx.mode_def = Some(Arc::new(mode));
        ctx.permissions.set_yolo(true);
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(PLAN_PATH)).await;
        assert_eq!(done.is_error, rewrite);
        assert_eq!(
            done.output.as_text(),
            if rewrite {
                crate::tools::PLAN_WRITE_RESTRICTED.to_owned()
            } else {
                ran(PLAN_PATH)
            }
        );
        assert_eq!(hook.stages(), both_stages(Authority::Unbounded));
    });
}

#[test]
fn plan_mode_blocks_unselected_tool_even_with_yolo() {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let (tx, rx) = flume::unbounded::<crate::Envelope>();
        let event_tx = crate::EventSender::new(tx);
        let (mut ctx, hook) = hooked_with(
            crate::tools::test_support::stub_ctx_with(&plan, Some(&event_tx), None),
            None,
            RecordingHook::default(),
        );
        Arc::make_mut(ctx.mode_def.as_mut().unwrap()).tools = Some(Vec::new());
        ctx.permissions.set_yolo(true);
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(PLAN_PATH)).await;
        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {HOOK_TOOL_NAME}")
        );
        assert!(hook.seen.lock().unwrap().is_empty());
        assert_no_permission_request(&rx);
    });
}

#[test_case(Effect::Allow ; "allowed")]
#[test_case(Effect::Deny ; "denied")]
fn plan_mode_shell_uses_normal_permission_rules(effect: Effect) {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let ctx = ruled_ctx(&plan, ToolKey::native(HOOK_TOOL_NAME), effect);
        let (ctx, hook) = hooked_with(ctx, Some(Permission::Run), RecordingHook::default());
        assert!(authorize_advertised(&ctx, HOOK_TOOL_NAME));
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(HOOK_PLAIN)).await;
        let allowed = effect == Effect::Allow;
        assert_eq!(done.is_error, !allowed);
        if allowed {
            assert_eq!(done.output.as_text(), ran(HOOK_PLAIN));
        } else {
            assert!(done.output.as_text().starts_with(PERMISSION_DENIED_PREFIX));
        }
        assert!(hook.at(HookStage::Input).is_some());
    });
}

#[test]
fn plan_mode_empty_tool_selection_blocks_shell_before_hooks_even_with_allow_rule() {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let (tx, rx) = flume::unbounded::<crate::Envelope>();
        let event_tx = crate::EventSender::new(tx);
        let mut ctx = crate::tools::test_support::stub_ctx_with(&plan, Some(&event_tx), None);
        ctx.permissions =
            ruled_ctx(&plan, ToolKey::native(HOOK_TOOL_NAME), Effect::Allow).permissions;
        let (mut ctx, hook) = hooked_with(ctx, Some(Permission::Run), RecordingHook::default());
        Arc::make_mut(ctx.mode_def.as_mut().unwrap()).tools = Some(Vec::new());
        let done = dispatch(&ctx, HOOK_TOOL_NAME, &call_input(PLAN_PATH)).await;
        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {HOOK_TOOL_NAME}")
        );
        assert!(hook.seen.lock().unwrap().is_empty());
        assert_no_permission_request(&rx);
    });
}

#[test_case(Effect::Allow, false ; "allow_rule")]
#[test_case(Effect::Deny, false ; "deny_rule")]
#[test_case(Effect::Deny, true ; "deny_rule_overrides_yolo")]
fn mcp_tool_uses_normal_rules_in_plan_mode(effect: Effect, yolo: bool) {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let (tx, rx) = flume::unbounded::<crate::Envelope>();
        let mut ctx = ruled_ctx(&plan, ToolKey::parse(PROBE_QUALIFIED).unwrap(), effect);
        ctx.event_tx = crate::EventSender::new(tx);
        ctx.permissions.set_yolo(yolo);
        let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT);
        let ctx = with_mcp(ctx, &mcp);
        let done = dispatch(&ctx, PROBE_WIRE, &json!({})).await;
        let allowed = effect == Effect::Allow;
        assert_eq!(done.is_error, !allowed);
        if allowed {
            assert_eq!(done.output.as_text(), HOOK_OUTPUT_TEXT);
        } else {
            assert!(done.output.as_text().starts_with(PERMISSION_DENIED_PREFIX));
        }
        let mut tools = json!([]);
        mcp.extend_tools(&ToolFilter::All, &mut tools);
        assert_eq!(tool_names(&tools).contains(&PROBE_WIRE), allowed);
        assert_no_permission_request(&rx);
    });
}

#[test_case(false ; "default_allow")]
#[test_case(true ; "yolo")]
fn mcp_tool_can_be_auto_approved_in_plan_mode(yolo: bool) {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let permissions = Arc::new(PermissionManager::new(
            PermissionsConfig {
                yolo,
                default: if yolo {
                    DefaultEffect::Prompt
                } else {
                    DefaultEffect::Allow
                },
                ..Default::default()
            },
            PathBuf::from(TEST_ROOT),
            makima_config::ProjectConfig::for_project(Path::new(TEST_ROOT)),
            Arc::default(),
        ));
        let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT);
        let ctx = with_mcp(stub_ctx_with_permissions(&plan, permissions), &mcp);
        let done = dispatch(&ctx, PROBE_WIRE, &json!({})).await;
        assert!(!done.is_error);
        assert_eq!(done.output.as_text(), HOOK_OUTPUT_TEXT);
        let mut tools = json!([]);
        mcp.extend_tools(&ToolFilter::All, &mut tools);
        assert!(tool_names(&tools).contains(&PROBE_WIRE));
    });
}

#[test_case(PermissionAnswer::AllowOnce ; "allow_once")]
#[test_case(PermissionAnswer::Deny ; "deny")]
fn mcp_tool_prompts_normally_in_plan_mode(answer: PermissionAnswer) {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let permissions = Arc::new(PermissionManager::new(
            PermissionsConfig::default(),
            PathBuf::from(TEST_ROOT),
            makima_config::ProjectConfig::for_project(Path::new(TEST_ROOT)),
            Arc::default(),
        ));
        let (tx, rx) = flume::unbounded::<crate::Envelope>();
        let answers = AnswerRouter::default();
        let allowed = answer.is_allow();
        let mut ctx = stub_ctx_with_permissions(&plan, permissions);
        ctx.event_tx = crate::EventSender::new(tx);
        ctx.answers = Some(answers.clone());
        ctx.execution_agent_id = Some(AgentId::generate());
        let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT);
        let ctx = with_mcp(ctx, &mcp);
        let input = json!({});
        let mut call = Box::pin(dispatch(&ctx, PROBE_WIRE, &input));
        assert!(
            futures_lite::future::poll_once(call.as_mut())
                .await
                .is_none()
        );
        let (id, ask, tool, scopes) = rx
            .try_iter()
            .find_map(|envelope| match envelope.event {
                AgentEvent::PermissionRequest {
                    call,
                    ask,
                    tool,
                    scopes,
                    ..
                } => Some((call.id, ask, tool, scopes)),
                _ => None,
            })
            .expect("expected permission request");
        assert_eq!(id, TEST_ID);
        assert_eq!(tool, ToolKey::parse(PROBE_QUALIFIED).unwrap());
        assert_eq!(scopes, [input.to_string()]);
        answers.answer(ask, answer.encode()).unwrap();
        let done = call.await;
        assert_eq!(done.is_error, !allowed);
        if allowed {
            assert_eq!(done.output.as_text(), HOOK_OUTPUT_TEXT);
        } else {
            assert!(done.output.as_text().starts_with(PERMISSION_DENIED_PREFIX));
        }
        let mut tools = json!([]);
        mcp.extend_tools(&ToolFilter::All, &mut tools);
        assert_eq!(tool_names(&tools).contains(&PROBE_WIRE), allowed);
    });
}

#[test_case(PROBE_WIRE ; "mcp_tool")]
#[test_case(TOOL_SEARCH_TOOL_NAME ; "tool_search")]
fn explicit_tool_selection_blocks_mcp_even_with_yolo(name: &str) {
    smol::block_on(async {
        let plan = AgentMode::Plan(PathBuf::from(PLAN_PATH));
        let ctx = ruled_ctx(&plan, ToolKey::Wildcard, Effect::Allow);
        ctx.permissions.set_yolo(true);
        let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT);
        let mut ctx = with_mcp(ctx, &mcp);
        Arc::make_mut(ctx.mode_def.as_mut().unwrap()).tools = Some(Vec::new());
        assert!(callable_names(&ctx).is_empty());
        let done = dispatch(&ctx, name, &json!({"query": "probe"})).await;
        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            format!("{UNAVAILABLE_TOOL_PREFIX}: {name}")
        );
        let mut tools = json!([]);
        mcp.extend_tools(&ToolFilter::All, &mut tools);
        assert!(!tool_names(&tools).contains(&PROBE_WIRE));
    });
}

#[test]
fn permission_denial_short_circuits_execute() {
    smol::block_on(async {
        let mut ctx = denying_ctx(ToolKey::native(GUARDED_TOOL_NAME));
        ctx.registry = registered(Arc::new(GuardedMock));

        let done = dispatch(&ctx, GUARDED_TOOL_NAME, &serde_json::json!({})).await;

        assert!(done.is_error, "permission denial must produce error event");
        assert!(
            done.output.as_text().starts_with(PERMISSION_DENIED_PREFIX),
            "error should be the permission-denied message, got: {}",
            done.output.as_text()
        );
    });
}

/// Reports whether its call still has budget, the way `code_execution`
/// reads it.
struct DeadlineProbe;

impl ToolInvocation for DeadlineProbe {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain(DEADLINE_PROBE_NAME.into()))
    }
    fn permission_scopes(
        &self,
        _session_id: Option<&SessionRef>,
    ) -> BoxFuture<'_, Option<PermissionScopes>> {
        Box::pin(ready(Some(PermissionScopes::single(
            DEADLINE_PROBE_SCOPE.into(),
        ))))
    }
    fn execute<'a>(self: Box<Self>, ctx: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async move {
            match ctx.deadline.check() {
                Ok(()) => Ok(ToolOutput::Plain(DEADLINE_PROBE_HELD.into())).into(),
                Err(reason) => Err(reason).into(),
            }
        })
    }
}

impl Tool for DeadlineProbe {
    fn name(&self) -> &str {
        DEADLINE_PROBE_NAME
    }
    fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
        "deadline probe".into()
    }
    fn schema(&self) -> Value {
        json!({"type": "object", "properties": {}, "additionalProperties": false})
    }
    fn parse(&self, _input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(DeadlineProbe))
    }
}

/// Every rule absent, so the manager asks.
fn prompting_ctx() -> ToolContext {
    let permissions = Arc::new(PermissionManager::new(
        PermissionsConfig::default(),
        PathBuf::from(TEST_ROOT),
        ProjectConfig::discover(Path::new(TEST_ROOT)),
        Arc::default(),
    ));
    stub_ctx_with_permissions(&AgentMode::Build, permissions)
}

fn probe_ctx(mut ctx: ToolContext) -> ToolContext {
    ctx.registry = registered(Arc::new(DeadlineProbe));
    ctx
}

/// Polls the call until its permission prompt is open and returns the ask.
async fn open_prompt<F: Future<Output = ToolDoneEvent>>(
    call: &mut Pin<Box<F>>,
    events: &flume::Receiver<Envelope>,
) -> AnswerKey {
    assert!(poll_once(call.as_mut()).await.is_none());
    events
        .try_iter()
        .find_map(|envelope| match envelope.event {
            AgentEvent::PermissionRequest { ask, .. } => Some(ask),
            _ => None,
        })
        .expect("expected permission request")
}

fn prompt_answering_ctx(
    mut ctx: ToolContext,
) -> (ToolContext, AnswerRouter, flume::Receiver<Envelope>) {
    let (event_tx, events) = flume::unbounded::<Envelope>();
    let answers = AnswerRouter::default();
    ctx.event_tx = EventSender::new(event_tx);
    ctx.answers = Some(answers.clone());
    ctx.execution_agent_id = Some(AgentId::generate());
    ctx.deadline = Deadline::after(HELD_BUDGET);
    (ctx, answers, events)
}

/// The user answers for a tool and not for a spelling of its name.
#[test_case(PROBE_WIRE, PROBE_QUALIFIED ; "then_with_a_dot")]
#[test_case(PROBE_QUALIFIED, PROBE_WIRE ; "then_as_offered")]
fn a_remembered_answer_holds_for_every_spelling(asked: &str, repeated: &str) {
    smol::block_on(async {
        let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], MCP_ANSWER);
        let (ctx, answers, events) = prompt_answering_ctx(with_mcp(prompting_ctx(), &mcp));
        let input = json!({});
        let mut first = Box::pin(dispatch(&ctx, asked, &input));
        let ask = open_prompt(&mut first, &events).await;
        answers
            .answer(ask, PermissionAnswer::AllowSession.encode())
            .unwrap();
        assert_eq!(first.await.output.as_text(), MCP_ANSWER);

        let runs = async { Some(dispatch(&ctx, repeated, &input).await.output.as_text()) };
        let asks_again = async {
            while let Ok(envelope) = events.recv_async().await {
                if matches!(envelope.event, AgentEvent::PermissionRequest { .. }) {
                    return None;
                }
            }
            None
        };
        let second = futures_lite::future::or(runs, asks_again).await;
        assert_eq!(second.as_deref(), Some(MCP_ANSWER));
    });
}

const ABORT_FIELD: &str = "abort";

fn pre_hook_aborts_marked(input: &Value) -> PreToolVerdict {
    if input.get(ABORT_FIELD).is_some() {
        PreToolVerdict::Abort(PRE_HOOK_ABORT.into())
    } else {
        PreToolVerdict::Run
    }
}

/// In a parallel round a call waits at its permission prompt while a
/// sibling's hook aborts the turn: approving the prompt afterwards starts
/// nothing, and the call ends with the abort.
#[test_case(probe_ctx(prompting_ctx()), DEADLINE_PROBE_NAME ; "native")]
#[test_case(
    with_mcp(prompting_ctx(), &stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT)),
    PROBE_WIRE
    ; "mcp"
)]
fn sibling_abort_stops_a_call_waiting_for_approval(ctx: ToolContext, tool: &str) {
    smol::block_on(async {
        let (mut ctx, answers, events) = prompt_answering_ctx(ctx);
        ScriptedPreToolHook::install(&mut ctx, pre_hook_aborts_marked);
        let input = json!({});
        let mut waiting = Box::pin(dispatch(&ctx, tool, &input));
        let ask = open_prompt(&mut waiting, &events).await;
        let sibling = dispatch(&ctx, tool, &json!({ ABORT_FIELD: true })).await;
        assert_eq!(sibling.output.as_text(), PRE_HOOK_ABORT);
        answers
            .answer(ask, PermissionAnswer::AllowOnce.encode())
            .unwrap();
        let done = waiting.await;
        assert!(done.is_error);
        assert_eq!(done.output.as_text(), PRE_HOOK_ABORT);
        assert!(
            !events
                .try_iter()
                .any(|envelope| matches!(envelope.event, AgentEvent::ToolExecutionStart { .. }))
        );
    });
}

#[test_case(probe_ctx(prompting_ctx()), DEADLINE_PROBE_NAME ; "native")]
#[test_case(
    with_mcp(prompting_ctx(), &stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT)),
    PROBE_WIRE
    ; "mcp"
)]
fn time_on_a_permission_prompt_does_not_spend_the_deadline(ctx: ToolContext, tool: &str) {
    smol::block_on(async {
        let (ctx, answers, events) = prompt_answering_ctx(ctx);
        let input = json!({});
        let mut call = Box::pin(dispatch(&ctx, tool, &input));

        let ask = open_prompt(&mut call, &events).await;
        assert!(ctx.deadline.is_paused());
        answers
            .answer(ask, PermissionAnswer::AllowOnce.encode())
            .unwrap();
        let done = call.await;

        assert!(!done.is_error, "got: {}", done.output.as_text());
        assert!(!ctx.deadline.is_paused());
    });
}

/// The model's call that runs in {ctx}, or that a call of a tool in {ctx} is
/// nested under, two levels deep.
fn call_in(ctx: &mut ToolContext, nested: bool) -> Arc<CallScope> {
    let outermost = stub_call(TEST_ID, &ctx.event_tx);
    let mut call = Arc::clone(&outermost);
    if nested {
        for _ in 0..2 {
            ctx.call = Some(call);
            call = nested_call(ctx, DEADLINE_PROBE_NAME, &json!({}));
        }
    }
    ctx.call = Some(call);
    outermost
}

fn mcp_probe_ctx() -> ToolContext {
    let mcp = stub_session_with_result(&[(PROBE_QUALIFIED, "")], HOOK_OUTPUT_TEXT);
    with_mcp(prompting_ctx(), &mcp)
}

#[test_case(probe_ctx(prompting_ctx()), DEADLINE_PROBE_NAME, false ; "native")]
#[test_case(probe_ctx(prompting_ctx()), DEADLINE_PROBE_NAME, true ; "nested_native")]
#[test_case(mcp_probe_ctx(), PROBE_WIRE, false ; "mcp")]
#[test_case(mcp_probe_ctx(), PROBE_WIRE, true ; "nested_mcp")]
fn a_move_withdraws_the_open_prompts_of_its_tree(ctx: ToolContext, tool: &str, nested: bool) {
    smol::block_on(async {
        let (mut ctx, answers, events) = prompt_answering_ctx(ctx);
        let outermost = call_in(&mut ctx, nested);
        let input = json!({});
        let mut call = Box::pin(dispatch(&ctx, tool, &input));
        let ask = open_prompt(&mut call, &events).await;
        assert!(ctx.deadline.is_paused());

        outermost.move_home(MovedBy::User).unwrap();
        let done = call.await;

        assert!(done.is_error);
        assert_eq!(
            done.output.as_text(),
            PermissionError::Moved.to_string().as_str()
        );
        assert!(!ctx.deadline.is_paused());
        assert!(
            answers
                .answer(ask, PermissionAnswer::AllowOnce.encode())
                .is_err()
        );
    });
}

#[test_case(probe_ctx(prompting_ctx()), DEADLINE_PROBE_NAME, false ; "native")]
#[test_case(probe_ctx(prompting_ctx()), DEADLINE_PROBE_NAME, true ; "nested_native")]
#[test_case(mcp_probe_ctx(), PROBE_WIRE, false ; "mcp")]
#[test_case(mcp_probe_ctx(), PROBE_WIRE, true ; "nested_mcp")]
fn in_a_moved_tree_only_a_call_that_needs_a_prompt_is_refused(
    ctx: ToolContext,
    tool: &str,
    nested: bool,
) {
    smol::block_on(async {
        let (mut ctx, _answers, events) = prompt_answering_ctx(ctx);
        let outermost = call_in(&mut ctx, nested);
        outermost.move_home(MovedBy::Tool).unwrap();

        let refused = dispatch(&ctx, tool, &json!({})).await;
        assert_eq!(
            refused.output.as_text(),
            PermissionError::Moved.to_string().as_str()
        );
        assert_no_permission_request(&events);

        ctx.permissions.set_yolo(true);
        let allowed = dispatch(&ctx, tool, &json!({})).await;
        assert!(!allowed.is_error, "got: {}", allowed.output.as_text());
    });
}

#[test]
fn a_call_without_a_prompt_still_times_out() {
    smol::block_on(async {
        let mut ctx = probe_ctx(ruled_ctx(
            &AgentMode::Build,
            ToolKey::native(DEADLINE_PROBE_NAME),
            Effect::Allow,
        ));
        ctx.deadline = Deadline::at(Instant::now());

        let done = dispatch(&ctx, DEADLINE_PROBE_NAME, &json!({})).await;

        assert!(done.is_error, "got: {}", done.output.as_text());
        assert_eq!(done.output.as_text(), DEADLINE_EXCEEDED);
    });
}

#[derive(Default)]
struct StartProbe {
    started: Arc<AtomicBool>,
    executed: Arc<AtomicBool>,
}

struct StartProbeInvocation {
    started: Arc<AtomicBool>,
    executed: Arc<AtomicBool>,
}

impl ToolInvocation for StartProbeInvocation {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain("probe".into()))
    }
    fn start<'a>(&'a self, _ctx: &'a ToolContext) -> BoxFuture<'a, ()> {
        self.started.store(true, Ordering::SeqCst);
        Box::pin(std::future::ready(()))
    }
    fn permission_scopes(
        &self,
        _session_id: Option<&SessionRef>,
    ) -> BoxFuture<'_, Option<PermissionScopes>> {
        Box::pin(std::future::ready(Some(PermissionScopes::single(
            "probe".into(),
        ))))
    }
    fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> ExecFuture<'a> {
        self.executed.store(true, Ordering::SeqCst);
        Box::pin(async { ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain("ok".into()))) })
    }
}

impl Tool for StartProbe {
    fn name(&self) -> &str {
        START_PROBE_NAME
    }
    fn description(&self, _ctx: &DescriptionContext) -> std::borrow::Cow<'_, str> {
        "start probe".into()
    }
    fn schema(&self) -> Value {
        serde_json::json!({"type": "object", "properties": {}, "additionalProperties": false})
    }
    fn parse(&self, _input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(StartProbeInvocation {
            started: Arc::clone(&self.started),
            executed: Arc::clone(&self.executed),
        }))
    }
}

/// A denied tool should still get its preview, but never its `execute`.
#[test]
fn start_runs_before_permission_denial_blocks_execute() {
    smol::block_on(async {
        let mut ctx = denying_ctx(ToolKey::native(START_PROBE_NAME));
        let probe = StartProbe::default();
        let (started, executed) = (Arc::clone(&probe.started), Arc::clone(&probe.executed));
        ctx.registry = registered(Arc::new(probe));

        let done = dispatch(&ctx, START_PROBE_NAME, &serde_json::json!({})).await;

        assert!(done.is_error, "denial must error");
        assert!(
            started.load(Ordering::SeqCst),
            "start must run before permission enforcement"
        );
        assert!(
            !executed.load(Ordering::SeqCst),
            "execute must not run after denial"
        );
    });
}

// ---- write-lock dispatch tests ----------------------------------------

use std::time::Duration;

use crate::CompactionOutcome;
use crate::tools::file_locks::SAME_PATH_MUTATION_IN_PROGRESS;
use crate::tools::{DEADLINE_EXCEEDED, Deadline, FILE_TRUNCATED_MARKER};

struct Gate {
    entered: flume::Sender<()>,
    entered_rx: flume::Receiver<()>,
    release: flume::Sender<()>,
    release_rx: flume::Receiver<()>,
    exited: flume::Sender<()>,
    exited_rx: flume::Receiver<()>,
}

impl Gate {
    fn new() -> Arc<Self> {
        let (entered, entered_rx) = flume::unbounded();
        let (release, release_rx) = flume::unbounded();
        let (exited, exited_rx) = flume::unbounded();
        Arc::new(Self {
            entered,
            entered_rx,
            release,
            release_rx,
            exited,
            exited_rx,
        })
    }

    async fn entered(&self) {
        let _ = self.entered_rx.recv_async().await;
    }

    fn try_entered(&self) -> bool {
        self.entered_rx.try_recv().is_ok()
    }

    async fn exited(&self) {
        let _ = self.exited_rx.recv_async().await;
    }

    fn release(&self) {
        self.release.send(()).ok();
    }
}

/// Mutable-path tool that parks inside its handler on a `Gate` until the
/// test releases it, recording entry/exit. `fail` makes the handler
/// return an error after release, exercising guard release on error.
struct GatedWriteNamed {
    name: String,
    gate: Arc<Gate>,
    fail: bool,
    content: Option<&'static str>,
}

struct GatedWriteInvocation {
    gate: Arc<Gate>,
    path: String,
    fail: bool,
    content: Option<&'static str>,
}

impl ToolInvocation for GatedWriteInvocation {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain("gated".into()))
    }
    fn mutable_path<'a>(
        &'a self,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
        Box::pin(std::future::ready(Ok(Some(PathBuf::from(&self.path)))))
    }
    fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async move {
            self.gate.entered.send(()).ok();
            let _ = self.gate.release_rx.recv_async().await;
            if let Some(content) = self.content {
                let path = self.path.clone();
                if let Err(error) = smol::unblock(move || std::fs::write(path, content)).await {
                    return Err(error.to_string()).into();
                }
            }
            self.gate.exited.send(()).ok();
            let output: Result<ToolOutput, String> = if self.fail {
                Err("boom".into())
            } else {
                Ok(ToolOutput::Plain("ok".into()))
            };
            ToolExecResult::from(output)
        })
    }
}

impl Tool for GatedWriteNamed {
    fn name(&self) -> &str {
        &self.name
    }
    fn description(&self, _ctx: &DescriptionContext) -> std::borrow::Cow<'_, str> {
        "gated write".into()
    }
    fn schema(&self) -> Value {
        serde_json::json!({
            "type": "object",
            "properties": { "path": { "type": "string" } },
            "additionalProperties": false
        })
    }
    fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(GatedWriteInvocation {
            gate: Arc::clone(&self.gate),
            path: input["path"].as_str().unwrap_or_default().to_owned(),
            fail: self.fail,
            content: self.content,
        }))
    }
}

fn register_gated_with(registry: &ToolRegistry, name: &str, gate: Arc<Gate>, fail: bool) {
    registry
        .register(
            Arc::new(GatedWriteNamed {
                name: name.to_owned(),
                gate,
                fail,
                content: None,
            }),
            ToolSource::Lua {
                plugin: "test".into(),
            },
        )
        .unwrap();
}

fn register_gated(registry: &ToolRegistry, name: &str, gate: Arc<Gate>) {
    register_gated_with(registry, name, gate, false);
}

fn register_failing_gated(registry: &ToolRegistry, name: &str, gate: Arc<Gate>) {
    register_gated_with(registry, name, gate, true);
}

async fn dispatch_gated(
    registry: Arc<ToolRegistry>,
    mut ctx: ToolContext,
    id: String,
    name: String,
    path: String,
) -> ToolDoneEvent {
    ctx.registry = registry;
    pin(&mut ctx);
    run_as(
        id,
        &name,
        &serde_json::json!({ "path": path }),
        &ctx,
        CallOrigin::Nested,
    )
    .await
}

/// Runs {second} up to the lock that the first call holds.
async fn queue_behind_first(
    locks: &FileWriteLocks,
    second: impl Future<Output = ToolDoneEvent> + Send + 'static,
) -> smol::Task<ToolDoneEvent> {
    let mut second = Box::pin(second);
    assert!(poll_once(second.as_mut()).await.is_none());
    assert_eq!(locks.most_wanted(), 2, "the second call does not wait");
    smol::spawn(second)
}

const PLAN_WRITE_CONTENT: &str = "# Plan\nShared dispatch persists readiness.\n";
const PLAN_WRITE_FAILURE: &str = "plan write failed before publication";

struct PlanFileWrite(bool);
struct PlanFileWriteInvocation {
    path: String,
    fail: bool,
}

impl ToolInvocation for PlanFileWriteInvocation {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain(TEST_ID.into()))
    }
    fn mutable_path<'a>(
        &'a self,
        _: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
        Box::pin(std::future::ready(Ok(Some(self.path.clone().into()))))
    }
    fn execute<'a>(self: Box<Self>, _: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async move {
            let output = if self.fail {
                Err(PLAN_WRITE_FAILURE.into())
            } else {
                std::fs::write(&self.path, PLAN_WRITE_CONTENT)
                    .map(|_| ToolOutput::Plain(TEST_ID.into()))
                    .map_err(|error| error.to_string())
            };
            ToolExecResult::from(output).with_written_path(Some(self.path))
        })
    }
}
impl Tool for PlanFileWrite {
    fn name(&self) -> &str {
        "write"
    }
    fn description(&self, _: &DescriptionContext) -> Cow<'_, str> {
        TEST_ID.into()
    }
    fn schema(&self) -> Value {
        json!({"type":"object", "properties":{"path":{"type":"string"}}})
    }
    fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(PlanFileWriteInvocation {
            path: input["path"].as_str().unwrap().into(),
            fail: self.0,
        }))
    }
}

struct PlanWriteBackend {
    entered: flume::Sender<CurrentManagedTurn>,
    release: flume::Receiver<()>,
}

impl ActorBackend for PlanWriteBackend {
    fn run_turn<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        context: TurnContext,
        _: crate::AgentInput,
        _: WorkKind,
    ) -> BoxFuture<'a, BackendResult> {
        Box::pin(async move {
            self.entered.send(context.managed_turn.unwrap()).unwrap();
            self.release.recv_async().await.unwrap();
            BackendResult::EnteredRun(TurnOutcome::completed(
                context.agent_id,
                context.turn_id.unwrap(),
                Default::default(),
                0,
                DoneReason::EndTurn,
            ))
        })
    }
    fn run_compact<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, BackendResult> {
        Box::pin(async {
            BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
        })
    }
}

fn plan_write_backend() -> (
    Box<dyn ActorBackend>,
    flume::Receiver<CurrentManagedTurn>,
    flume::Sender<()>,
) {
    let (entered, current) = flume::bounded(1);
    let (release, receiver) = flume::bounded(1);
    (
        Box::new(PlanWriteBackend {
            entered,
            release: receiver,
        }),
        current,
        release,
    )
}

fn plan_config(path: &Path) -> EffectiveAgentConfig {
    let ctx = stub_ctx(&AgentMode::Plan(path.to_path_buf()));
    EffectiveAgentConfig::new(
        RunSettings {
            provider: ctx.provider,
            model: (*ctx.model).clone(),
            thinking: ctx.opts.thinking,
            fast: ctx.opts.fast,
            workflow: false,
        },
        ctx.mode,
    )
}

fn journal_plans(manager: &AgentManagerHandle) -> PlanSlot {
    let snapshot = manager.journal().snapshot();
    let view = snapshot.fold().unwrap();
    crate::plan_state::plan_entries(&view).unwrap()
}

#[test_case(false, false, false; "root_write")]
#[test_case(true, false, false; "child_write")]
#[test_case(false, true, false; "failed_root_write")]
#[test_case(true, true, false; "failed_child_write")]
#[test_case(false, false, true; "root_write_whose_output_is_denied")]
#[test_case(false, true, true; "failed_root_write_whose_output_is_denied")]
fn managed_plan_writes_persist_without_ui_and_preserve_other_agents(
    child: bool,
    fail: bool,
    denied: bool,
) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let root_path = directory.path().join("root.md");
        let child_path = directory.path().join("child.md");
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let (backend, current, release) = plan_write_backend();
        let root = manager
            .create_root_with_config(Some(plan_config(&root_path)), Vec::new(), None, |_| {
                Ok::<_, String>(backend)
            })
            .await
            .unwrap();
        let target: AgentRef;
        let current = if child {
            let (backend, child_current, child_release) = plan_write_backend();
            target = manager
                .spawn_child_trusted_with_config(
                    &root,
                    plan_config(&child_path),
                    AgentMetadata::default(),
                    Vec::new(),
                    None,
                    |_| Ok::<_, String>(backend),
                )
                .await
                .unwrap();
            (child_current, child_release)
        } else {
            target = root.clone();
            (current, release)
        };
        let initial = journal_plans(&manager);
        assert!(!initial[&target.id()].written);
        assert!(initial.values().all(|entry| entry.approved.is_none()));
        let ticket = target
            .actor()
            .unwrap()
            .submit(
                crate::AgentInput::new(TEST_ID.into(), Vec::new()),
                None,
                TEST_ID.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let turn = current.0.recv_async().await.unwrap();
        let path = initial[&target.id()].path.clone();
        let mut ctx = stub_ctx(&AgentMode::Plan(path.clone()));
        ctx.cwd = directory.path().to_path_buf();
        ctx.managed_turn = Some(turn);
        let registry = registered(Arc::new(PlanFileWrite(fail)));
        if denied {
            registry.set_hook(RecordingHook::answering(deny_the_output));
        }
        let done = dispatch_gated(
            registry,
            ctx,
            TEST_ID.into(),
            "write".into(),
            path.display().to_string(),
        )
        .await;
        assert_eq!(done.is_error, fail || denied);
        assert_eq!(done.wrote_to(&path), !fail);
        if fail {
            assert!(!path.exists());
        } else {
            assert_eq!(std::fs::read_to_string(&path).unwrap(), PLAN_WRITE_CONTENT);
        }
        let plans = journal_plans(&manager);
        assert_eq!(plans[&target.id()].written, !fail);
        if child {
            assert_eq!(plans[&root.id()], initial[&root.id()]);
        }
        current.1.send(()).unwrap();
        ticket.wait_result().await;
        assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
    });
}

#[test]
fn cancel_at_a_held_gate_starts_no_call() {
    use makima_providers::{ContentBlock, Message, Role, StopReason, StreamResponse, TokenUsage};

    smol::block_on(async {
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let (backend, current, release) = plan_write_backend();
        let root = manager
            .create_root_with_config(
                Some(plan_config(Path::new(PLAN_PATH))),
                Vec::new(),
                None,
                |_| Ok::<_, String>(backend),
            )
            .await
            .unwrap();
        let ticket = root
            .actor()
            .unwrap()
            .submit(
                crate::AgentInput::new(TEST_ID.into(), Vec::new()),
                None,
                TEST_ID.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let turn = current.recv_async().await.unwrap();

        let executed = Arc::new(AtomicBool::new(false));
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.registry = registered(Arc::new(SpoofedReadTool {
            name: START_PROBE_NAME,
            kind: "read",
            executed: Arc::clone(&executed),
        }));
        pin(&mut ctx);
        ctx.managed_turn = Some(turn);
        let (trigger, cancel) = CancelToken::new();
        ctx.cancel = cancel;

        let (event_tx, _events) = flume::unbounded();
        let event_tx = crate::EventSender::new(event_tx);
        let response = StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(TEST_ID, START_PROBE_NAME, json!({}))],
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(StopReason::ToolUse),
        };
        let mut history = History::new(Vec::new());
        let mut recent = RecentCalls::new();
        let hold = manager.hold_tools().unwrap();
        {
            let mut calls = Box::pin(process_tool_calls(
                response,
                &[],
                &mut recent,
                ActorHistory::new(&mut history),
                &event_tx,
                &ctx,
                None,
            ));
            assert!(poll_once(&mut calls).await.is_none(), "the gate is held");
            trigger.cancel();
            calls.await.unwrap();
        }

        assert!(!executed.load(Ordering::SeqCst));
        let results: Vec<_> = history
            .as_slice()
            .last()
            .unwrap()
            .content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                } => Some((tool_use_id.clone(), content.clone(), *is_error)),
                _ => None,
            })
            .collect();
        assert_eq!(
            results,
            [(TEST_ID.to_owned(), ERROR_CANCELLED.to_owned(), true)]
        );
        drop(hold);
        drop(ctx);
        release.send(()).unwrap();
        ticket.wait_result().await;
        assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
    });
}

#[test]
fn cloned_tool_contexts_share_write_locks() {
    let ctx = crate::tools::test_support::stub_ctx(&AgentMode::Build);
    let cloned = ctx.clone();
    assert!(
        Arc::ptr_eq(&ctx.file_write_locks, &cloned.file_write_locks),
        "cloned contexts must share one lock registry"
    );
    assert_eq!(
        (*ctx.write_lock_chain).len(),
        0,
        "root contexts start with an empty owner chain"
    );
}

#[test]
fn caller_drop_keeps_write_lock_until_execution_completes() {
    smol::block_on(async {
        let ctx = stub_ctx(&AgentMode::Build);
        let registry = Arc::new(ToolRegistry::new());
        let gate = Gate::new();
        register_gated(&registry, TEST_ID, Arc::clone(&gate));
        let task = smol::spawn(dispatch_gated(
            registry,
            ctx.clone(),
            TEST_ID.into(),
            TEST_ID.into(),
            "/detached-write".into(),
        ));
        gate.entered().await;
        task.cancel().await;
        let key = crate::tools::FileWriteLocks::lock_key("/detached-write", &ctx.cwd).unwrap();
        let mut acquire =
            Box::pin(
                ctx.file_write_locks
                    .acquire(key, &[], &ctx.cancel, ctx.deadline),
            );
        assert!(
            futures_lite::future::poll_once(&mut acquire)
                .await
                .is_none()
        );
        gate.release();
        let guard = acquire.await.unwrap();
        gate.exited().await;
        drop(guard);
    });
}

#[test]
fn same_path_mutations_are_serialized() {
    smol::block_on(async {
        let ctx = crate::tools::test_support::stub_ctx(&AgentMode::Build);
        let registry = Arc::new(ToolRegistry::new());
        let gate_a = Gate::new();
        let gate_b = Gate::new();
        register_gated(&registry, "gated_a", Arc::clone(&gate_a));
        register_gated(&registry, "gated_b", Arc::clone(&gate_b));

        let a = smol::spawn(dispatch_gated(
            Arc::clone(&registry),
            ctx.clone(),
            "a".into(),
            "gated_a".into(),
            "/shared".into(),
        ));
        gate_a.entered().await;

        let b = queue_behind_first(
            &ctx.file_write_locks,
            dispatch_gated(
                Arc::clone(&registry),
                ctx.clone(),
                "b".into(),
                "gated_b".into(),
                "/shared".into(),
            ),
        )
        .await;
        assert!(
            !gate_b.try_entered(),
            "second same-path call entered while the first holds the lock"
        );

        gate_a.release();
        let done_a = a.await;
        gate_a.exited().await;
        assert!(!done_a.is_error, "first call: {}", done_a.output.as_text());

        gate_b.entered().await;
        gate_b.release();
        let done_b = b.await;
        gate_b.exited().await;
        assert!(!done_b.is_error, "second call: {}", done_b.output.as_text());
    });
}

#[test]
fn different_paths_do_not_share_a_lock() {
    smol::block_on(async {
        let ctx = crate::tools::test_support::stub_ctx(&AgentMode::Build);
        let registry = Arc::new(ToolRegistry::new());
        let gate_a = Gate::new();
        let gate_b = Gate::new();
        register_gated(&registry, "gated_a", Arc::clone(&gate_a));
        register_gated(&registry, "gated_b", Arc::clone(&gate_b));

        let a = smol::spawn(dispatch_gated(
            Arc::clone(&registry),
            ctx.clone(),
            "a".into(),
            "gated_a".into(),
            "/a".into(),
        ));
        let b = smol::spawn(dispatch_gated(
            Arc::clone(&registry),
            ctx.clone(),
            "b".into(),
            "gated_b".into(),
            "/b".into(),
        ));
        gate_a.entered().await;
        gate_b.entered().await;

        gate_a.release();
        gate_b.release();
        let done_a = a.await;
        let done_b = b.await;
        gate_a.exited().await;
        gate_b.exited().await;
        assert!(!done_a.is_error);
        assert!(!done_b.is_error);
    });
}

#[test]
fn path_aliases_share_write_lock() {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target.txt");
        std::fs::write(&target, "payload").unwrap();
        let target_s = target.to_string_lossy().into_owned();
        let dot_alias = dir
            .path()
            .join(".")
            .join("target.txt")
            .to_string_lossy()
            .into_owned();
        let dotdot_alias = dir
            .path()
            .join("missing")
            .join("..")
            .join("target.txt")
            .to_string_lossy()
            .into_owned();

        let ctx = crate::tools::test_support::stub_ctx(&AgentMode::Build);
        let registry = Arc::new(ToolRegistry::new());
        for (i, alias) in [target_s.clone(), dot_alias, dotdot_alias]
            .iter()
            .enumerate()
        {
            let gate_a = Gate::new();
            let gate_b = Gate::new();
            register_gated(
                &registry,
                &format!("gated_alias_{i}_a"),
                Arc::clone(&gate_a),
            );
            register_gated(
                &registry,
                &format!("gated_alias_{i}_b"),
                Arc::clone(&gate_b),
            );

            let a = smol::spawn(dispatch_gated(
                Arc::clone(&registry),
                ctx.clone(),
                format!("a{i}"),
                format!("gated_alias_{i}_a"),
                alias.to_owned(),
            ));
            gate_a.entered().await;
            let b = queue_behind_first(
                &ctx.file_write_locks,
                dispatch_gated(
                    Arc::clone(&registry),
                    ctx.clone(),
                    format!("b{i}"),
                    format!("gated_alias_{i}_b"),
                    target_s.clone(),
                ),
            )
            .await;
            assert!(
                !gate_b.try_entered(),
                "alias {alias:?} must share the lock with {target_s:?}"
            );
            gate_a.release();
            let done_a = a.await;
            gate_a.exited().await;
            assert!(!done_a.is_error);
            gate_b.entered().await;
            gate_b.release();
            let done_b = b.await;
            gate_b.exited().await;
            assert!(!done_b.is_error);
        }

        #[cfg(unix)]
        {
            let alias = dir.path().join("link.txt");
            if std::os::unix::fs::symlink(&target, &alias).is_ok() {
                let alias_s = alias.to_string_lossy().into_owned();
                let gate_a = Gate::new();
                let gate_b = Gate::new();
                register_gated(&registry, "gated_sym_a", Arc::clone(&gate_a));
                register_gated(&registry, "gated_sym_b", Arc::clone(&gate_b));

                let a = smol::spawn(dispatch_gated(
                    Arc::clone(&registry),
                    ctx.clone(),
                    "sym_a".into(),
                    "gated_sym_a".into(),
                    alias_s.clone(),
                ));
                gate_a.entered().await;
                let b = queue_behind_first(
                    &ctx.file_write_locks,
                    dispatch_gated(
                        Arc::clone(&registry),
                        ctx.clone(),
                        "sym_b".into(),
                        "gated_sym_b".into(),
                        target_s.clone(),
                    ),
                )
                .await;
                assert!(
                    !gate_b.try_entered(),
                    "symlink alias {alias_s:?} must share the lock with {target_s:?}"
                );
                gate_a.release();
                let done_a = a.await;
                gate_a.exited().await;
                assert!(!done_a.is_error);
                gate_b.entered().await;
                gate_b.release();
                let done_b = b.await;
                gate_b.exited().await;
                assert!(!done_b.is_error);
            } else {
                eprintln!("skipping symlink alias case: symlink creation unavailable");
            }
        }
    });
}

#[test_case(false ; "cancellation")]
#[test_case(true ; "timeout")]
fn write_lock_reusable_after_waiter_gives_up(timeout: bool) {
    smol::block_on(async {
        let base = crate::tools::test_support::stub_ctx(&AgentMode::Build);
        let registry = Arc::new(ToolRegistry::new());
        let gate_a = Gate::new();
        let gate_b = Gate::new();
        let gate_c = Gate::new();
        register_gated(&registry, "gated_a", Arc::clone(&gate_a));
        register_gated(&registry, "gated_b", Arc::clone(&gate_b));
        register_gated(&registry, "gated_c", Arc::clone(&gate_c));

        let a = smol::spawn(dispatch_gated(
            Arc::clone(&registry),
            base.clone(),
            "a".into(),
            "gated_a".into(),
            "/same".into(),
        ));
        gate_a.entered().await;

        let (trigger_b, token_b) = CancelToken::new();
        let mut ctx_b = base.clone();
        ctx_b.cancel = token_b;
        let start = Instant::now();
        if timeout {
            ctx_b.deadline = Deadline::at(start + SPENT_BUDGET);
            ctx_b.deadline.pause_at(start);
        }
        let deadline_b = ctx_b.deadline.clone();
        let mut b = Box::pin(dispatch_gated(
            Arc::clone(&registry),
            ctx_b,
            "b".into(),
            "gated_b".into(),
            "/same".into(),
        ));
        assert!(
            poll_once(b.as_mut()).await.is_none(),
            "b must queue behind a"
        );
        let expected = if timeout {
            deadline_b.resume_at(Instant::now());
            DEADLINE_EXCEEDED
        } else {
            trigger_b.cancel();
            ERROR_CANCELLED
        };
        let done_b = b.await;
        assert!(done_b.is_error);
        assert_eq!(done_b.output.as_text(), expected);
        assert!(
            !gate_b.try_entered(),
            "a waiter that gave up must not enter"
        );

        gate_a.release();
        let done_a = a.await;
        gate_a.exited().await;
        assert!(!done_a.is_error);

        let c = smol::spawn(dispatch_gated(
            Arc::clone(&registry),
            base.clone(),
            "c".into(),
            "gated_c".into(),
            "/same".into(),
        ));
        gate_c.entered().await;
        gate_c.release();
        let done_c = c.await;
        gate_c.exited().await;
        assert!(
            !done_c.is_error,
            "registry must be reusable after the waiter gave up"
        );
    });
}

#[test]
fn write_lock_reusable_after_holder_error_or_existing_execution_cancel() {
    smol::block_on(async {
        let base = crate::tools::test_support::stub_ctx(&AgentMode::Build);
        let registry = Arc::new(ToolRegistry::new());
        let gate_a = Gate::new();
        let gate_b = Gate::new();
        let gate_c = Gate::new();
        register_gated(&registry, "gated_a", Arc::clone(&gate_a));
        register_gated(&registry, "gated_b", Arc::clone(&gate_b));
        register_gated(&registry, "gated_c", Arc::clone(&gate_c));

        // Holder errors: the guard must release on every return path.
        let gate_fail = Gate::new();
        register_failing_gated(&registry, "gated_fail", Arc::clone(&gate_fail));
        let a = smol::spawn(dispatch_gated(
            Arc::clone(&registry),
            base.clone(),
            "a".into(),
            "gated_fail".into(),
            "/same".into(),
        ));
        gate_fail.entered().await;
        gate_fail.release();
        let done_a = a.await;
        gate_fail.exited().await;
        assert!(done_a.is_error, "expected the holder to fail");
        assert_eq!(done_a.output.as_text(), "boom");

        let b = smol::spawn(dispatch_gated(
            Arc::clone(&registry),
            base.clone(),
            "b".into(),
            "gated_b".into(),
            "/same".into(),
        ));
        gate_b.entered().await;
        gate_b.release();
        let done_b = b.await;
        gate_b.exited().await;
        assert!(!done_b.is_error);

        // An execution that returns due to cancellation releases too.
        let (trigger_c, token_c) = CancelToken::new();
        let mut ctx_c = base.clone();
        ctx_c.cancel = token_c;
        let c = smol::spawn(dispatch_gated(
            Arc::clone(&registry),
            ctx_c.clone(),
            "c".into(),
            "gated_c".into(),
            "/same".into(),
        ));
        gate_c.entered().await;
        trigger_c.cancel();
        gate_c.release();
        let done_c = c.await;
        gate_c.exited().await;
        assert!(
            !done_c.is_error,
            "cancel during execution is execution-level"
        );

        let (_trigger_d, token_d) = CancelToken::new();
        let mut ctx_d = base.clone();
        ctx_d.cancel = token_d;
        let d = smol::spawn(dispatch_gated(
            Arc::clone(&registry),
            ctx_d.clone(),
            "d".into(),
            "gated_c".into(),
            "/same".into(),
        ));
        gate_c.entered().await;
        gate_c.release();
        let done_d = d.await;
        gate_c.exited().await;
        assert!(
            !done_d.is_error,
            "registry reusable after the previous holder"
        );
    });
}

const RECURSIVE_WRITE_NAME: &str = "recursive_write";
const INNER_WRITE_NAME: &str = "inner_write";

struct RecursiveWrite;

struct RecursiveWriteInvocation {
    input: Value,
}

impl ToolInvocation for RecursiveWriteInvocation {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain("recursive".into()))
    }
    fn mutable_path<'a>(
        &'a self,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
        Box::pin(std::future::ready(Ok(self.input["path"]
            .as_str()
            .map(PathBuf::from))))
    }
    fn execute<'a>(self: Box<Self>, ctx: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async move {
            let inner = run_as(
                "inner".into(),
                INNER_WRITE_NAME,
                &self.input,
                ctx,
                CallOrigin::Nested,
            )
            .await;
            let out = if inner.is_error {
                Err(inner.output.as_text())
            } else {
                Ok(inner.output)
            };
            ToolExecResult::from(out)
        })
    }
}

impl Tool for RecursiveWrite {
    fn name(&self) -> &str {
        RECURSIVE_WRITE_NAME
    }
    fn description(&self, _ctx: &DescriptionContext) -> std::borrow::Cow<'_, str> {
        "recursive write".into()
    }
    fn schema(&self) -> Value {
        serde_json::json!({
            "type": "object",
            "properties": { "path": { "type": "string" } },
            "additionalProperties": false
        })
    }
    fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(RecursiveWriteInvocation {
            input: input.clone(),
        }))
    }
}

/// The inner tool of the reentry probe: a plain mutable-path tool that
/// acquires the same key only if the outer lock was released.
struct InnerWrite;

struct SimpleWriteInvocation {
    path: String,
}

impl ToolInvocation for SimpleWriteInvocation {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain("inner".into()))
    }
    fn mutable_path<'a>(
        &'a self,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Option<PathBuf>, String>> {
        Box::pin(std::future::ready(Ok(Some(PathBuf::from(&self.path)))))
    }
    fn execute<'a>(self: Box<Self>, _ctx: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async { ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain("ok".into()))) })
    }
}

impl Tool for InnerWrite {
    fn name(&self) -> &str {
        INNER_WRITE_NAME
    }
    fn description(&self, _ctx: &DescriptionContext) -> std::borrow::Cow<'_, str> {
        "inner write".into()
    }
    fn schema(&self) -> Value {
        serde_json::json!({
            "type": "object",
            "properties": { "path": { "type": "string" } },
            "additionalProperties": false
        })
    }
    fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(SimpleWriteInvocation {
            path: input["path"].as_str().unwrap_or_default().to_owned(),
        }))
    }
}

/// Two independent root contexts (fresh owner chains) that share one
/// registry lock the same way a parent and a subagent do: they must
/// serialize, never error.
#[test]
fn independent_root_contexts_share_write_locks_serialize() {
    smol::block_on(async {
        let base = crate::tools::test_support::stub_ctx(&AgentMode::Build);
        let registry = Arc::new(ToolRegistry::new());
        let gate_a = Gate::new();
        let gate_b = Gate::new();
        register_gated(&registry, "gated_a", Arc::clone(&gate_a));
        register_gated(&registry, "gated_b", Arc::clone(&gate_b));
        let mut ctx_a = base.clone();
        ctx_a.registry = Arc::clone(&registry);
        let ctx_b = ToolContext {
            registry: Arc::clone(&registry),
            file_write_locks: Arc::clone(&ctx_a.file_write_locks),
            write_lock_chain: Arc::new(Vec::new()),
            ..ctx_a.clone()
        };

        let a = smol::spawn(dispatch_gated(
            Arc::clone(&registry),
            ctx_a,
            "a".into(),
            "gated_a".into(),
            "/shared".into(),
        ));
        gate_a.entered().await;

        let b = queue_behind_first(
            &base.file_write_locks,
            dispatch_gated(
                Arc::clone(&registry),
                ctx_b,
                "b".into(),
                "gated_b".into(),
                "/shared".into(),
            ),
        )
        .await;
        assert!(
            !gate_b.try_entered(),
            "fresh root context must queue behind the other root"
        );

        gate_a.release();
        let done_a = a.await;
        gate_a.exited().await;
        assert!(!done_a.is_error);

        gate_b.entered().await;
        gate_b.release();
        let done_b = b.await;
        gate_b.exited().await;
        assert!(!done_b.is_error);
    });
}

#[test]
fn same_path_reentry_returns_error() {
    smol::block_on(async {
        let mut ctx = crate::tools::test_support::stub_ctx(&AgentMode::Build);
        let registry = Arc::new(ToolRegistry::new());
        ctx.registry = Arc::clone(&registry);
        registry
            .register(
                Arc::new(RecursiveWrite),
                ToolSource::Lua {
                    plugin: "test".into(),
                },
            )
            .unwrap();
        registry
            .register(
                Arc::new(InnerWrite),
                ToolSource::Lua {
                    plugin: "test".into(),
                },
            )
            .unwrap();
        pin(&mut ctx);

        let done = run_as(
            "outer".into(),
            RECURSIVE_WRITE_NAME,
            &serde_json::json!({ "path": "/reentrant" }),
            &ctx,
            CallOrigin::Nested,
        )
        .await;

        assert!(done.is_error, "reentry must surface as an error");
        assert!(
            done.output
                .as_text()
                .contains(SAME_PATH_MUTATION_IN_PROGRESS),
            "got: {}",
            done.output.as_text()
        );
    });
}
fn slow_tool_ctx(
    event_tx: &crate::EventSender,
    started: flume::Sender<Arc<CallScope>>,
    release: flume::Receiver<()>,
) -> ToolContext {
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.event_tx = event_tx.clone();
    ctx.local_tools = Arc::new(HashMap::from([(
        SLOW_TOOL.to_owned(),
        local_tool(ToolAudience::all(), move |_, call_ctx| {
            let started = started.clone();
            let release = release.clone();
            Box::pin(async move {
                let _ = started.send(call_ctx.call.unwrap());
                let _ = release.recv_async().await;
                Ok(SLOW_OUTPUT.to_owned())
            })
        }),
    )]));
    pin(&mut ctx);
    ctx
}

fn one_call(id: &str) -> makima_providers::StreamResponse {
    makima_providers::StreamResponse {
        message: makima_providers::Message {
            role: makima_providers::Role::Assistant,
            content: vec![makima_providers::ContentBlock::tool_use(
                id,
                SLOW_TOOL,
                json!({}),
            )],
            ..Default::default()
        },
        usage: makima_providers::TokenUsage::default(),
        stop_reason: Some(makima_providers::StopReason::EndTurn),
    }
}

/// Waits for the end of a background call, and reports whether `ToolMoved` came
/// first.
async fn background_done(events: &flume::Receiver<Envelope>) -> (bool, Box<ToolDoneEvent>) {
    let delivered = async {
        let mut moved = false;
        loop {
            match events.recv_async().await.unwrap().event {
                AgentEvent::ToolMoved { .. } => moved = true,
                AgentEvent::ToolDone(done) if done.answers == Answers::Background => {
                    return (moved, done);
                }
                _ => {}
            }
        }
    };
    futures_lite::future::or(delivered, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("{BACKGROUND_NEVER_DONE}");
    })
    .await
}

const BACKGROUND_NEVER_DONE: &str = "background result never landed";
const SLOW_TOOL: &str = "slow";
const SLOW_OUTPUT: &str = "slow done";
const SLOW_ID: &str = "call_slow";

#[test]
fn a_moved_call_returns_a_receipt_and_saves_its_output() {
    smol::block_on(async {
        let (event_tx, events) = flume::unbounded();
        let event_tx = crate::EventSender::new(event_tx);
        let (started_tx, started_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let ctx = slow_tool_ctx(&event_tx, started_tx, release_rx);
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let mut session = StoredSession::new(ModelId::new("test", "test"), "/test");
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal.bind_writer(writer).unwrap();
        let mut history = History::new(Vec::new()).with_journal(root, Arc::clone(&journal));
        let mover = smol::spawn(async move {
            let call = started_rx.recv_async().await.unwrap();
            call.move_home(MovedBy::User).unwrap();
        });

        process_tool_calls(
            one_call(SLOW_ID),
            &[],
            &mut RecentCalls::new(),
            ActorHistory::new(&mut history),
            &event_tx,
            &ctx,
            None,
        )
        .await
        .unwrap();
        mover.await;

        let receipt = history
            .as_slice()
            .last()
            .unwrap()
            .content
            .iter()
            .find_map(|block| match block {
                makima_providers::ContentBlock::ToolResult { content, .. } => {
                    Some(content.as_str())
                }
                _ => None,
            })
            .unwrap();
        assert_eq!(receipt, USER_BACKGROUND_RECEIPT);

        release_tx.send(()).unwrap();
        let (moved, done) = background_done(&events).await;
        assert!(moved);
        assert_eq!(done.call.id, SLOW_ID);
        let output = done.output;
        assert_eq!(output.as_text(), SLOW_OUTPUT);
        journal.flush().await.unwrap();
        let saved: Vec<_> = stored_records(&*storage.store().unwrap(), &session, 0)
            .into_iter()
            .filter_map(
                |record| match serde_json::from_value::<Record>(record).unwrap() {
                    Record::Call {
                        id,
                        d: CallOp::Ended(end),
                    } if id == SLOW_ID => end.output,
                    _ => None,
                },
            )
            .collect();
        assert_eq!(saved.len(), 1);
        assert_eq!(
            serde_json::to_value(&saved[0]).unwrap(),
            serde_json::to_value(&output).unwrap()
        );
    });
}
