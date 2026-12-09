use makima_lua::test_support::EventHandleTestExt;
use std::borrow::Cow;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::event::{KeyCode, KeyModifiers};
use makima_agent::agent::tool_dispatch;
use makima_agent::context::RootContext;
use makima_agent::permissions::{PERMISSION_DENIED_PREFIX, PermissionAnswer, PermissionManager};
use makima_agent::prompt::{PromptId, ResolvedSlots, Slot, SlotEntry};
use makima_agent::session::AnswerRouter;
use makima_agent::template::{Vars, env_vars_for};
use makima_agent::tools::hook::{
    HookCall, HookStage, OUTPUT_TEXT, OUTPUT_TRAILER, ToolHook, Verdict,
};
use makima_agent::tools::offload::OffloadStore;
use makima_agent::tools::truncation::LINE_CUT_PREFIX;
use makima_agent::tools::{
    BoxFuture, CallOrigin, Deadline, DescriptionContext, ExecFuture, FILE_TRUNCATED_MARKER,
    HeaderFuture, HeaderResult, ParseError, QuestionMode, Tool, ToolAudience, ToolContext,
    ToolExecResult, ToolFilter, ToolInvocation, ToolLive, ToolRegistry, ToolSource,
    TurnToolBindings, format_line_truncated_marker, test_support::stub_ctx_with,
    timeout_annotation,
};
use makima_agent::{
    AgentEvent, AgentId, AgentMode, CallScope, CancelToken, EventSender, Instructions,
    SessionMailbox, SharedBuf, ToolOutput,
};
use makima_commands::{CommandOutcome, InputDispatch, TargetCapabilities};
use makima_config::{
    AlwaysThinking, DEFAULT_AUTOCOMPLETE_HEIGHT, Effect, PermissionRule, PermissionsConfig,
    PluginsConfig, ProjectConfig, ToolKey, ToolOutputLines,
};
use makima_lua::agent_errors::AgentApiError;
use makima_lua::test_support::{InMemoryFs, InMemoryOffloadBackend, run_command};
use makima_lua::{
    MAX_INFLIGHT_TOOLS, PluginError, PluginHost, RESERVED_STRATEGY_ERROR, SessionRequest, UiAction,
    WARM_TOOL_CAP, WinCommand, WinEvent,
};
use makima_providers::Model;
use makima_storage::id::{MakimaId, SessionRef};
#[cfg(unix)]
use rustix::process::{Pid, test_kill_process_group};
use serde_json::{Value, json};
use smol::Timer;
use smol::future::{block_on, or, zip};

mod common;

const USAGE_TOOL_NAME: &str = "usage_child";
const STRATEGY_PLUGIN: &str = "pr_strategies";
const STRATEGY_PROBE: &str = "pr_strategy_probe";
const BUNDLED_STRATEGY_PLUGIN: &str = "lib";
const STRATEGY_OWNED_ERROR: &str = "already registered by plugin";
const USAGE_VALUE: &str = "12.3k↑ 456↓ $0.123";
const USAGE_OUTPUT: &str = "usage_done";
const QUESTION_ANSWERS: &str = r#"{"answers":[["a"],["x","y"]]}"#;
const QUESTION_ANSWER_TEXT: &str = "Q1: a\nQ2: x, y";
const QUESTION_DISMISSAL: &str = r#"{"dismissed":true}"#;
const QUESTION_DISMISSED_TEXT: &str = "(question dismissed by user)";
const PICKER_TITLE: &str = " Sessions ";
const PICKER_COMMAND: &str = "/sessions";
const PICKER_MATCH_TITLE: &str = "Orchid";
const PICKER_OTHER_TITLE: &str = "Birch";
const PICKER_QUERY: &str = "orch";
const PICKER_FILTER_PREFIX: &str = "❯";
const PICKER_LOADING_HINT: &str = "Loading sessions…";
const PICKER_ACTION_TIMEOUT: &str = "sessions picker did not send the expected UI action";
const PICKER_RENDER_TIMEOUT: &str = "sessions picker did not render the expected content";
const PICKER_CLOSE_TIMEOUT: &str = "sessions picker did not close";
const SHADOWED_TOOL: &str = "skill";
const REPLACEMENT_PLUGIN: &str = "my_skill";
const REPLACEMENT_DESC: &str = "took the builtin name over";
const ZERO_LINES_OPTION: &str = "max_output_lines";
const BASH_PROBE_COMMAND: &str = "printf '%s%s\\n' X Y";
const ZERO_BASH_TIMEOUT_SECS: u64 = 10;
const SHELL_PROBE_OUTPUT: &str = "Ready";
const SHELL_PROBE_ID: &str = "headless-shell-probe";
/// Only guards against hangs; generous so a loaded runner cannot trip it.
const HANG_GUARD: Duration = Duration::from_secs(30);

struct FakeCommandHost;

impl makima_commands::CommandHost for FakeCommandHost {
    fn request(
        &self,
        _request: makima_commands::HostRequest,
    ) -> makima_commands::CommandFuture<
        Result<makima_commands::HostResponse, makima_commands::CommandError>,
    > {
        Box::pin(async { Ok(makima_commands::HostResponse::Completed) })
    }
}

fn command_snapshot(host: &PluginHost) -> makima_commands::RegistrySnapshot {
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    registry.snapshot_for(&target).unwrap()
}

/// Lua tools cannot publish `ToolLive::Usage` (only the subagent relay does), so
/// a native stub stands in for one.
struct UsageTool;

impl ToolInvocation for UsageTool {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain(USAGE_TOOL_NAME.into()))
    }

    fn execute<'a>(self: Box<Self>, ctx: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async move {
            if let Some(sink) = &ctx.live_sink {
                let _ = sink.send(ToolLive::Usage(USAGE_VALUE.into()));
            }
            ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain(USAGE_OUTPUT.into())))
        })
    }
}

impl Tool for UsageTool {
    fn name(&self) -> &str {
        USAGE_TOOL_NAME
    }

    fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
        "emits usage".into()
    }

    fn schema(&self) -> Value {
        json!({"type": "object", "properties": {}, "additionalProperties": false})
    }

    fn parse(&self, _input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(UsageTool))
    }
}

fn fresh_registry() -> Arc<ToolRegistry> {
    Arc::new(ToolRegistry::new())
}

fn builtins_host_with(config: &PluginsConfig) -> (Arc<ToolRegistry>, PluginHost) {
    let reg = fresh_registry();
    let mut host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_builtins(config).unwrap();
    (reg, host)
}

fn builtins_host() -> (Arc<ToolRegistry>, PluginHost) {
    builtins_host_with(&PluginsConfig::from_plugins(HashMap::new()))
}

fn builtins_host_with_zero_output_limit(
    plugin: &str,
    option: &str,
) -> (Arc<ToolRegistry>, PluginHost) {
    let mut config = PluginsConfig::from_plugins(HashMap::new());
    config
        .opts
        .insert(plugin.to_owned(), json_obj(json!({ (option): 0 })));
    builtins_host_with(&config)
}

/// A tool can be registered and still stay invisible to the model, so this
/// goes through the definitions a real request is built from.
fn tool_description(reg: &ToolRegistry, agent: &makima_config::AgentConfig, name: &str) -> String {
    let model = Model::from_spec("anthropic/claude-opus-4-8").unwrap();
    let filter = ToolFilter::from_config(agent, &model, &[]);
    let ctx = DescriptionContext {
        filter: &filter,
        audience: ToolAudience::MAIN,
        workflow: false,
        mcp: false,
    };
    let defs = reg.definitions(&Vars::new(), &ctx, false);
    let def = defs
        .as_array()
        .expect("definitions returns an array")
        .iter()
        .find(|def| def["name"] == name)
        .unwrap_or_else(|| panic!("{name} must reach the model"));
    def["description"]
        .as_str()
        .expect("description is a string")
        .to_owned()
}

fn test_session(host: &PluginHost) -> makima_agent::session::coordinator::SessionCoordinatorHandle {
    use makima_agent::session::coordinator::{
        SessionCheckpoint, SessionCoordinatorParams, builtin_option_definitions,
    };
    use makima_storage::checkpoint::{CheckpointWriter, ClaimingWriter};

    let id = makima_storage::id::MakimaId::generate();
    let checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>> = ClaimingWriter::accept_all();
    makima_agent::session::coordinator::SessionCoordinatorHandle::register(
        SessionCoordinatorParams {
            session_id: id,
            catalog: host.event_handle().session_option_catalog(),
            definitions: builtin_option_definitions(
                "test/model",
                [Arc::from("test/model")],
                false,
                false,
                false,
                makima_agent::ThinkingConfig::Off,
            ),
            persisted_options: Default::default(),
            model_policy: Arc::default(),
            checkpoint,
            mailbox: makima_agent::SessionMailbox::new(id),
        },
    )
    .unwrap()
}

fn exec_tool(reg: &ToolRegistry, name: &str, input: serde_json::Value) -> Result<String, String> {
    exec_tool_in(reg, name, input, None)
}

fn exec_tool_in(
    reg: &ToolRegistry,
    name: &str,
    input: serde_json::Value,
    registry_override: Option<Arc<ToolRegistry>>,
) -> Result<String, String> {
    exec_output_in(reg, name, input, registry_override, None).map(|out| match out {
        makima_agent::ToolOutput::Plain(s) => s.text,
        other => panic!("unexpected output: {other:?}"),
    })
}

fn exec_tool_output(
    reg: &ToolRegistry,
    name: &str,
    input: serde_json::Value,
) -> Result<makima_agent::ToolOutput, String> {
    exec_output_in(reg, name, input, None, None)
}

fn exec_tool_in_session(
    reg: &ToolRegistry,
    name: &str,
    input: serde_json::Value,
    session: MakimaId,
) -> String {
    match exec_output_in(reg, name, input, None, Some(session)).unwrap() {
        makima_agent::ToolOutput::Plain(s) => s.text,
        other => panic!("unexpected output: {other:?}"),
    }
}

fn exec_output_in(
    reg: &ToolRegistry,
    name: &str,
    input: serde_json::Value,
    registry_override: Option<Arc<ToolRegistry>>,
    session: Option<MakimaId>,
) -> Result<makima_agent::ToolOutput, String> {
    let entry = reg
        .get(name)
        .unwrap_or_else(|| panic!("tool {name} not registered"));
    let inv = entry.tool.parse(&input).expect("parse failed");
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    ctx.providers = common::test_providers();
    if let Some(r) = registry_override {
        ctx.registry = r;
    }
    if let Some(session) = session {
        makima_agent::tools::test_support::set_session(&mut ctx, session);
    }
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &ctx.registry,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    smol::block_on(async { inv.execute(&ctx).await }).output
}

const ECHO_PLUGIN: &str = r#"
makima.api.register_tool({
    name = "echo_",
    description = "echo",
    schema = {
        type = "object",
        properties = { msg = { type = "string" } },
        required = { "msg" }
    },
    audiences = { "main" },
    handler = function(input, ctx)
        return input.msg
    end
})
"#;

const SESSION_PLUGIN: &str = r#"
makima.api.register_tool({
    name = "whoami",
    description = "reports the calling session",
    schema = { type = "object", properties = {}, additionalProperties = false },
    handler = function(_, ctx)
        local id, err = ctx:session_id()
        if err then
            return "err:" .. err
        end
        return "id:" .. tostring(id)
    end,
})
"#;

fn exec_with_ctx(
    reg: &ToolRegistry,
    name: &str,
    input: serde_json::Value,
    ctx: &ToolContext,
) -> Result<String, String> {
    let entry = reg
        .get(name)
        .unwrap_or_else(|| panic!("tool {name} not registered"));
    let inv = entry.tool.parse(&input).expect("parse failed");
    smol::block_on(async { inv.execute(ctx).await })
        .output
        .map(|out| match out {
            makima_agent::ToolOutput::Plain(s) => s.text,
            other => panic!("unexpected output: {other:?}"),
        })
}

const MINIMAL_SCHEMA: &str =
    r#"{ type = "object", properties = {}, additionalProperties = false }"#;

const STRING_FIELD_SCHEMA: &str = r#"{
    type = "object",
    properties = { url = { type = "string" } },
    required = { "url" },
}"#;

const INVALID_PERMISSION_SCOPE_ERR: &str = "not in schema properties or not type 'string'";
const BAD_NAME_SRC: &str = r#"name = "bad name!", description = "test""#;
const EMPTY_DESC_SRC: &str = r#"name = "valid_name", description = """#;
const EMPTY_AUD_SRC: &str = r#"name = "no_aud", description = "test", audiences = {}"#;
const UNKNOWN_AUD_SRC: &str =
    r#"name = "bad_aud", description = "test", audiences = { "wurkflow" }"#;
const STRING_EXAMPLES_SRC: &str = r#"name = "ex_bad", description = "test", examples = "[]""#;
const TIMEOUT_FIELD_NOT_IN_SCHEMA_SRC: &str = r#"name = "to_bad", description = "test", start_annotation = { field = "timeout", kind = "timeout" }"#;
const SCOPE_MISSING_FIELD_SRC: &str =
    r#"name = "bad_scope", description = "test", permission_scopes = "nonexistent""#;
const SCOPE_NON_STRING_FIELD_SRC: &str =
    r#"name = "bad_scope", description = "test", permission_scopes = "count""#;
const OLD_SCOPE_KEY_SRC: &str =
    r#"name = "old_key", description = "test", permission_scope = "url""#;
const WRONG_TYPE_SCOPES_SRC: &str =
    r#"name = "num_scope", description = "test", permission_scopes = 42"#;
const NON_STRING_FIELD_SCHEMA: &str = r#"{
    type = "object",
    properties = { count = { type = "integer" } },
    required = { "count" },
}"#;

const CODE_SCHEMA: &str = r#"{
    type = "object",
    properties = { code = { type = "string" } },
    required = { "code" },
}"#;

const TIMEOUT_SCHEMA: &str = r#"{
    type = "object",
    properties = { timeout = { type = "integer" } },
    required = { "timeout" },
}"#;

const ARRAY_SCHEMA: &str = r#"{
    type = "object",
    properties = { edits = { type = "array", items = { type = "integer" } } },
    required = { "edits" },
}"#;

const START_ANNOTATION_COUNT_NON_ARRAY_SRC: &str =
    r#"name = "sa_bad", description = "test", start_annotation = "name""#;
const STRING_NAME_SCHEMA: &str = r#"{
    type = "object",
    properties = { name = { type = "string" } },
    required = { "name" },
}"#;
const JOB_BAD_CWD: &str = "~/definitely/not/a/dir";
const JOB_BAD_CWD_ERR_PREFIX: &str = "cwd is not a directory: ";
const NIL_WITHOUT_JOBS_ERR: &str =
    "handler returned nil without calling ctx:finish() or starting jobs";
const FINISH_CALLED_TWICE_ERR: &str = "ctx:finish() already called";
const DEADLINE_ALREADY_SET_ERR: &str = "ctx:set_deadline() already called";
const TIMED_OUT_SUBSTR: &str = "timed out";
const ALREADY_CALLED_ERR: &str = "already called";
const UNKNOWN_FIELD_ERR: &str = "unknown field";
const PERMISSION_DENIED_MSG: &str = "permission denied";

#[test]
fn stdlib_globals_accessible() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    for global in &["os", "debug", "string", "table", "math"] {
        let source =
            format!(r#"if {global} == nil then error("stdlib missing: {global} is nil") end"#);
        host.load_source(&format!("stdlib_check_{global}"), &source)
            .unwrap_or_else(|e| panic!("stdlib check for {global} failed: {e}"));
    }
}

#[test]
fn dangerous_globals_blocked() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    for global in &["io", "package"] {
        let source =
            format!(r#"if {global} ~= nil then error("sandbox leak: {global} is not nil") end"#);
        host.load_source(&format!("sandbox_check_{global}"), &source)
            .unwrap_or_else(|e| panic!("sandbox check for {global} failed: {e}"));
    }
}

#[test]
fn register_echo_tool() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source("echo_plugin", ECHO_PLUGIN).unwrap();

    let entry = reg.get("echo_").expect("echo_ tool not registered");
    assert_eq!(entry.tool.name(), "echo_");
    assert!(
        matches!(entry.source, ToolSource::Lua { ref plugin } if plugin.as_ref() == "echo_plugin"),
    );
    assert_eq!(entry.tool.tool_kind(), None);

    let out = exec_tool(&reg, "echo_", serde_json::json!({"msg": "hello"})).unwrap();
    assert_eq!(out, "hello");
}

/// The point of the whole thing: a handler learns who called it from its ctx,
/// never from whoever is focused.
#[test]
fn handler_reads_the_calling_session() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source("session_plugin", SESSION_PLUGIN).unwrap();

    let session: SessionRef = "CNK1hV6GWoysH3KQMm5wu".parse().expect("valid session id");
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    ctx.session_id = Some(session.clone());

    let out = exec_with_ctx(&reg, "whoami", json!({}), &ctx).unwrap();
    assert_eq!(out, format!("id:{}", session.id()));
}

#[test]
fn handler_without_a_session_gets_nil_and_no_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source("session_plugin", SESSION_PLUGIN).unwrap();

    let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    assert_eq!(
        exec_with_ctx(&reg, "whoami", json!({}), &ctx).unwrap(),
        "id:nil"
    );
}

#[test]
fn unload_round_trip() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    host.load_source("unload_test", ECHO_PLUGIN).unwrap();
    assert!(reg.has("echo_"));

    host.unload("unload_test").unwrap();
    assert!(!reg.has("echo_"));
}

const PERMISSION_RULE_SRC: &str =
    r#"makima.api.register_permission_rule({ tool = "edit", scope = "/tmp/x/**" })"#;
const NO_RULE_SRC: &str = "local _ = 1";
/// A rule can only name a registered tool, and it reads the permission it needs
/// off that tool, so the rule tests have to provide one.
const EDIT_TOOL_SRC: &str = r#"makima.api.register_tool({
    name = "edit",
    description = "test edit tool",
    schema = { type = "object", properties = { path = { type = "string" } }, required = { "path" } },
    mutable_path = "path",
    permission = "fs_write",
    permission_scopes = "path",
    handler = function() return "" end,
})"#;

#[test]
fn permission_rule_lands_in_store_and_unload_clears() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    host.load_source("tool_owner", EDIT_TOOL_SRC).unwrap();
    host.load_source("perm_plugin", PERMISSION_RULE_SRC)
        .unwrap();
    let rules = host.plugin_rules().snapshot();
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].tool, ToolKey::native("edit"));
    assert_eq!(rules[0].scope.as_deref(), Some("/tmp/x/**"));
    assert_eq!(rules[0].effect, Effect::Allow);

    host.unload("perm_plugin").unwrap();
    assert!(host.plugin_rules().snapshot().is_empty());
}

#[test]
fn permission_rule_failed_load_leaves_store_empty() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    host.load_source("tool_owner", EDIT_TOOL_SRC).unwrap();
    let src = format!("{PERMISSION_RULE_SRC}\nerror('boom after rule')");
    let err = host
        .load_source("perm_broken", &src)
        .expect_err("expected lua error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(host.plugin_rules().snapshot().is_empty());
}

#[test]
fn reload_clears_stale_rules_of_that_plugin_only() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    host.load_source("tool_owner", EDIT_TOOL_SRC).unwrap();
    host.load_source("perm_a", PERMISSION_RULE_SRC).unwrap();
    host.load_source(
        "perm_b",
        r#"makima.api.register_permission_rule({ tool = "write", scope = "/tmp/y/**", effect = "deny" })"#,
    )
    .unwrap();
    assert_eq!(host.plugin_rules().snapshot().len(), 2);

    host.load_source("perm_a", NO_RULE_SRC).unwrap();
    let rules = host.plugin_rules().snapshot();
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].tool, ToolKey::native("write"));
    assert_eq!(rules[0].scope.as_deref(), Some("/tmp/y/**"));
    assert_eq!(rules[0].effect, Effect::Deny);
}

#[test]
fn permission_rule_without_capability_is_dropped() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    host.load_source("tool_owner", EDIT_TOOL_SRC).unwrap();
    host.load_source("perm_trusted", PERMISSION_RULE_SRC)
        .unwrap();
    assert_eq!(host.plugin_rules().snapshot().len(), 1);

    host.load_source_with_permissions(
        "perm_unprivileged",
        PERMISSION_RULE_SRC,
        makima_lua::PluginPermissions::denied(),
    )
    .unwrap();
    assert_eq!(host.plugin_rules().snapshot().len(), 1);
}

#[test_case::test_case(r#"{ tool = "srv.tool", scope = "/x/**" }"#, "only native tools are allowed" ; "mcp_tool")]
#[test_case::test_case(r#"{ tool = "mcp:srv", scope = "/x/**" }"#, "invalid tool name" ; "invalid_tool_chars")]
#[test_case::test_case(r#"{ tool = "*", scope = "/x/**" }"#, "only native tools are allowed" ; "wildcard_tool")]
#[test_case::test_case(r#"{ scope = "/x/**" }"#, "'tool' must be a native tool name string" ; "missing_tool")]
#[test_case::test_case(r#"{ tool = "edit" }"#, "'scope' must be a string" ; "missing_scope")]
#[test_case::test_case(r#"{ tool = "edit", scope = "" }"#, "'scope' must be non-empty" ; "empty_scope")]
#[test_case::test_case(r#"{ tool = "edit", scope = "/x/**", effect = "maybe" }"#, "invalid effect 'maybe'" ; "bad_effect")]
#[test_case::test_case(r#"{ tool = "edit", scope = "/x/**", bogus = 1 }"#, "unknown key 'bogus'" ; "unknown_key")]
fn permission_rule_validation_rejects(spec: &str, expected_err: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .load_source(
            "perm_invalid",
            &format!("makima.api.register_permission_rule({spec})"),
        )
        .expect_err("expected validation error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(err.to_string().contains(expected_err), "got: {err}");
}

#[test_case::test_case(BAD_NAME_SRC, MINIMAL_SCHEMA, "invalid name" ; "invalid_tool_name")]
#[test_case::test_case(EMPTY_DESC_SRC, MINIMAL_SCHEMA, "description must be non-empty" ; "empty_description")]
#[test_case::test_case(EMPTY_AUD_SRC, MINIMAL_SCHEMA, "audiences" ; "empty_audiences")]
#[test_case::test_case(UNKNOWN_AUD_SRC, MINIMAL_SCHEMA, "unknown audience" ; "unknown_audience")]
#[test_case::test_case(STRING_EXAMPLES_SRC, MINIMAL_SCHEMA, "'examples' must be a table" ; "string_examples")]
#[test_case::test_case(TIMEOUT_FIELD_NOT_IN_SCHEMA_SRC, MINIMAL_SCHEMA, "not type 'integer'" ; "timeout_field_not_in_schema")]
#[test_case::test_case(SCOPE_MISSING_FIELD_SRC, STRING_FIELD_SCHEMA, INVALID_PERMISSION_SCOPE_ERR ; "permission_scopes_missing_field")]
#[test_case::test_case(SCOPE_NON_STRING_FIELD_SRC, NON_STRING_FIELD_SCHEMA, INVALID_PERMISSION_SCOPE_ERR ; "permission_scopes_non_string_field")]
#[test_case::test_case(OLD_SCOPE_KEY_SRC, MINIMAL_SCHEMA, "'permission_scope' was removed" ; "old_permission_scope_key")]
#[test_case::test_case(WRONG_TYPE_SCOPES_SRC, MINIMAL_SCHEMA, "'permission_scopes' must be a string field name or a function" ; "permission_scopes_wrong_type")]
fn registration_validation_rejects(fields: &str, schema: &str, expected_err: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            {fields},
            schema = {schema},
            handler = function(input, ctx) return "" end
        }})"#,
    );
    let err = host
        .load_source("validation_test", &src)
        .expect_err("expected validation error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(err.to_string().contains(expected_err), "got: {err}");
}

#[test]
fn permission_scopes_valid_string_field_accepted() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "ok_scope",
            description = "test",
            schema = {STRING_FIELD_SCHEMA},
            permission_scopes = "url",
            handler = function() return "" end
        }})"#,
    );
    host.load_source("ok_scope_plugin", &src).unwrap();
    assert!(reg.has("ok_scope"));
}

#[test]
fn tool_kind_flows_to_trait() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "my_fetcher",
            description = "fetches things",
            schema = {MINIMAL_SCHEMA},
            kind = "fetch",
            handler = function() return "" end
        }})"#,
    );
    host.load_source("kind_plugin", &src).unwrap();
    let entry = reg.get("my_fetcher").expect("tool not registered");
    assert_eq!(entry.tool.tool_kind(), Some("fetch"));
}

/// `get_tool` handles are the boundary between plugins: they never throw
/// (errors become nil) and their returns are normalized, so a composing
/// caller like batch needs no pcall of its own.
#[test]
fn get_tool_returns_normalized_header_and_restore_handles() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"
        makima.api.register_tool({{
            name = "styled_tool",
            description = "t",
            schema = {STRING_FIELD_SCHEMA},
            handler = function() return "ok" end,
            header = function(input) return "H:" .. input.url end,
            restore = function(input)
                if input.with_body then
                    local b = makima.ui.buf()
                    b:line("body")
                    return {{ body = b }}
                end
                return {{}}
            end,
        }})
        makima.api.register_tool({{
            name = "throwing_tool",
            description = "t",
            schema = {MINIMAL_SCHEMA},
            handler = function() return "ok" end,
            header = function() error("kaboom") end,
            restore = function() error("kaboom") end,
        }})
        makima.api.register_tool({{
            name = "handle_probe",
            description = "p",
            schema = {MINIMAL_SCHEMA},
            handler = function()
                local t = makima.api.get_tool("styled_tool")
                if not t then return nil, "not found" end
                local thrower = makima.api.get_tool("throwing_tool")
                local h = t.header({{ url = "abc" }})
                return table.concat({{
                    t.name,
                    h[1][1] .. "/" .. h[1][2],
                    type(t.restore({{}}, "", false, nil)),
                    type(t.restore({{ with_body = true }}, "", false, nil)),
                    tostring(thrower.header({{}}) == nil),
                    tostring(thrower.restore({{}}, "", false, nil) == nil),
                    tostring(makima.api.get_tool("nope_tool") == nil),
                    type(makima.api.get_tool("handle_probe").header),
                }}, "|")
            end
        }})
        "#,
    );
    host.load_source("get_tool_plugin", &src).unwrap();

    let out = exec_tool(&reg, "handle_probe", serde_json::json!({})).unwrap();
    assert_eq!(
        out,
        "styled_tool|H:abc/tool|nil|userdata|true|true|true|nil"
    );
}

#[test]
fn handler_state_flows_to_tool_output_and_serde() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "stateful",
            description = "t",
            schema = {MINIMAL_SCHEMA},
            handler = function()
                return {{ llm_output = "done", state = {{ n = 3, tag = "hi" }} }}
            end
        }})"#,
    );
    host.load_source("state_plugin", &src).unwrap();

    let entry = reg.get("stateful").unwrap();
    let inv = entry.tool.parse(&serde_json::json!({})).unwrap();
    let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    let out = smol::block_on(async { inv.execute(&ctx).await })
        .output
        .unwrap();
    let expected = serde_json::json!({ "n": 3, "tag": "hi" });
    assert_eq!(out.state(), Some(&expected));

    let json = serde_json::to_string(&out).unwrap();
    let parsed: makima_agent::ToolOutput = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed.state(), Some(&expected), "state must survive serde");
}

/// Restores `tool` from `src` and returns the snapshot's concatenated text.
fn restore_snapshot_text(
    src: &str,
    tool: &str,
    clicks: Vec<usize>,
    state: Option<serde_json::Value>,
) -> String {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source("restore_plugin", src).unwrap();
    let handle = host.event_handle();
    let (tx, rx) = flume::unbounded();

    handle.request_restore(
        makima_lua::RestoreItem {
            state_target: None,
            tool: Arc::from(tool),
            tool_use_id: "restore_id".to_owned(),
            output: "ok".to_owned(),
            input: serde_json::json!({}),
            is_error: false,
            tool_output_lines: ToolOutputLines::default(),
            theme_gen: None,
            clicks,
            state,
        },
        makima_agent::EventSender::new(tx),
    );
    handle.wait_restore_complete_for_test();

    let mut text = String::new();
    for env in rx.drain() {
        if let makima_agent::AgentEvent::ToolSnapshot { snapshot, .. } = env.event {
            for line in snapshot.lines.iter() {
                for span in &line.spans {
                    text.push_str(&span.text);
                }
            }
        }
    }
    text
}

#[test_case::test_case(true, "n=3 tag=hi" ; "state_present")]
#[test_case::test_case(false, "no state" ; "state_absent_falls_back")]
fn restore_reads_persisted_state(with_state: bool, expected: &str) {
    let state = with_state.then(|| serde_json::json!({ "n": 3, "tag": "hi" }));
    let src = format!(
        r#"makima.api.register_tool({{
            name = "state_restore",
            description = "t",
            schema = {MINIMAL_SCHEMA},
            handler = function() return "ok" end,
            restore = function(input, output, is_error, rctx)
                local buf = makima.ui.buf()
                local s = rctx:state()
                if s == nil then
                    buf:line("no state")
                else
                    buf:line("n=" .. tostring(s.n) .. " tag=" .. s.tag)
                end
                return buf
            end
        }})"#,
    );
    let text = restore_snapshot_text(&src, "state_restore", Vec::new(), state);
    assert!(text.contains(expected), "expected {expected:?} in: {text}");
}

#[test]
fn restore_ctx_is_userdata_with_gated_capabilities() {
    let src = format!(
        r#"makima.api.register_tool({{
            name = "ctx_restore",
            description = "t",
            schema = {MINIMAL_SCHEMA},
            handler = function() return "ok" end,
            restore = function(input, output, is_error, rctx)
                local cfg, cfg_err = rctx:config()
                local _, fin_err = rctx:finish("x")
                local _, dl_err = rctx:set_deadline(5)
                local parts = {{
                    rctx:state().tag,
                    type(rctx:tool_output_lines()) == "table" and "tol_ok" or "tol_bad",
                    (cfg == nil and cfg_err ~= nil) and "config_err" or "config_ok",
                    fin_err ~= nil and "finish_err" or "finish_ok",
                    dl_err ~= nil and "deadline_err" or "deadline_ok",
                    rctx:cancelled() == false and "cancelled_ok" or "cancelled_bad",
                }}
                local buf = makima.ui.buf()
                buf:line(table.concat(parts, " "))
                return buf
            end
        }})"#
    );
    let text = restore_snapshot_text(
        &src,
        "ctx_restore",
        Vec::new(),
        Some(serde_json::json!({ "tag": "hi" })),
    );
    assert!(
        text.contains("hi tol_ok config_err finish_err deadline_err cancelled_ok"),
        "restore ctx capability matrix mismatch: {text}"
    );
}

#[test]
fn get_tool_restore_accepts_table_or_userdata_ctx() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"local probe
makima.api.register_tool({{
    name = "child_r",
    description = "t",
    schema = {MINIMAL_SCHEMA},
    handler = function() return "ok" end,
    restore = function(input, output, is_error, rctx)
        probe = {{ state = rctx:state(), tol = rctx:tool_output_lines() }}
        local buf = makima.ui.buf()
        buf:line("body")
        return buf
    end
}})
makima.api.register_tool({{
    name = "restore_driver",
    description = "t",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function(input, ctx)
        local t = makima.api.get_tool("child_r")
        local parts = {{}}
        local buf = t.restore({{}}, "out", false, {{ tool_output_lines = {{ bash = 42 }}, state = {{ tag = "T" }} }})
        parts[1] = buf ~= nil and "buf_ok" or "buf_nil"
        parts[2] = (probe.state and probe.state.tag == "T") and "state_ok" or "state_bad"
        parts[3] = probe.tol.bash == 42 and "tol_ok" or "tol_bad"
        probe = nil
        local buf2 = t.restore({{}}, "out", false, ctx)
        parts[4] = buf2 ~= nil and "buf2_ok" or "buf2_nil"
        parts[5] = (probe.state == nil and type(probe.tol) == "table") and "ud_ok" or "ud_bad"
        probe = nil
        local buf3 = t.restore({{}}, "out", false)
        parts[6] = (buf3 ~= nil and type(probe.tol) == "table") and "default_ok" or "default_bad"
        return table.concat(parts, " ")
    end
}})"#
    );
    host.load_source("restore_compose_plugin", &src).unwrap();
    let out = exec_tool(&reg, "restore_driver", serde_json::json!({})).unwrap();
    assert_eq!(
        out, "buf_ok state_ok tol_ok buf2_ok ud_ok default_ok",
        "wrap_restore ctx normalization mismatch"
    );
}

#[test]
fn agent_api_value_failures_return_err_pairs() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "agent_pairs_probe",
            description = "t",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local function pair_err(v, e)
                    return v == nil and type(e) == "string"
                end
                local parts = {{}}
                parts[1] = pair_err(makima.agent.system_prompt(ctx, {{ prompt_id = "nope" }})) and "prompt_err" or "prompt_ok"
                parts[2] = pair_err(makima.agent.tools(ctx, {{ audience = "nope" }})) and "tools_err" or "tools_ok"
                parts[3] = pair_err(makima.agent.resolve_model(ctx, {{ spec = "not-a-spec" }})) and "model_err" or "model_ok"
                return table.concat(parts, " ")
            end
        }})"#
    );
    host.load_source("agent_pairs_plugin", &src).unwrap();
    let out = exec_tool(&reg, "agent_pairs_probe", serde_json::json!({})).unwrap();
    assert_eq!(out, "prompt_err tools_err model_err");
}

#[test_case::test_case("true", Some("recorded project instructions"), Some("recorded project instructions"); "recorded")]
#[test_case::test_case("true", Some(""), Some(""); "recorded_empty")]
#[test_case::test_case("true", None, None; "unavailable")]
#[test_case::test_case("false", Some("recorded project instructions"), Some(""); "omitted")]
#[test_case::test_case("nil", Some("recorded project instructions"), Some(""); "default_omitted")]
#[test_case::test_case("\"explicit instructions\"", Some("recorded project instructions"), Some("explicit instructions"); "explicit_string")]
fn system_prompt_uses_admitted_instructions(
    selection: &str,
    recorded: Option<&str>,
    expected: Option<&str>,
) {
    const TOOL: &str = "recorded_prompt_probe";
    const DISK: &str = "unrecorded disk instructions must not leak";
    const UNAVAILABLE: &str = "recorded instructions are unavailable for this invocation";
    const RECORDED_SLOT: &str = "recorded prompt contribution";
    const LIVE_SLOT: &str = "live prompt contribution must not leak";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(
        TOOL,
        &format!(
            r#"
            makima.api.register_tool({{
                name = {TOOL:?}, description = "recorded prompt probe",
                schema = {MINIMAL_SCHEMA}, audiences = {{ "main" }},
                handler = function(_, ctx)
                    local prompt, err = makima.agent.system_prompt(ctx, {{
                        prompt_id = "general", instructions = {selection},
                    }})
                    if err then return err end
                    return prompt
                end,
            }})
        "#
        ),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("AGENTS.md"), DISK).unwrap();
    let (mut ctx, _events, _cancel) = common::ctx_with_canned_provider();
    ctx.cwd = dir.path().to_path_buf();
    let slots = |content: &str| {
        let mut slots = ResolvedSlots::default();
        slots.insert(
            PromptId::General,
            Slot::ToolUsage,
            SlotEntry {
                plugin: TOOL.into(),
                name: "default".into(),
                content: content.into(),
            },
        );
        Arc::new(slots)
    };
    ctx.prompt_slots = slots(LIVE_SLOT);
    let recorded_slots = slots(RECORDED_SLOT);
    ctx.root_context = recorded.map(|text| {
        Arc::new(RootContext {
            instructions: Instructions {
                text: text.into(),
                ..Default::default()
            },
            slots: Arc::clone(&recorded_slots),
        })
    });
    let output = exec_with_ctx(&reg, TOOL, json!({}), &ctx).unwrap();
    match expected {
        Some(expected) => {
            let vars = env_vars_for(&ctx.cwd);
            let prompt =
                makima_agent::prompt::assemble(PromptId::General, &recorded_slots, expected);
            assert_eq!(output, vars.apply(&prompt));
            assert!(!output.contains(DISK));
            assert!(!output.contains(LIVE_SLOT));
        }
        None => assert_eq!(output, UNAVAILABLE),
    }
}

/// `spec` must win over `tier` when both are given, proving the task plugin's
/// `model` field (forwarded as `spec`) takes precedence over `model_tier`.
#[test]
fn resolve_model_spec_takes_precedence_over_tier() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "spec_precedence_probe",
            description = "t",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local m, err = makima.agent.resolve_model(ctx, {{
                    tier = "weak",
                    spec = "anthropic/claude-opus-4-8",
                }})
                if err then return "err:" .. err end
                return m.spec
            end
        }})"#
    );
    host.load_source("spec_precedence_probe", &src).unwrap();
    let out = exec_tool(&reg, "spec_precedence_probe", serde_json::json!({})).unwrap();
    assert_eq!(
        out, "anthropic/claude-opus-4-8",
        "spec must override tier when both are set"
    );
}

/// Restore used to lose anything drawn via `makima.async.run`: those tasks
/// landed in the global spawn queue, which runs after the snapshot is
/// taken. The runtime must run them inline, after the restore fn and after
/// each replayed click.
#[test_case::test_case(Vec::new(), "restore async line" ; "restore_async_task_runs_inline")]
#[test_case::test_case(vec![0], "click async line" ; "click_replay_async_task_runs_inline")]
fn restore_snapshot_contains_async_run_content(clicks: Vec<usize>, expected: &str) {
    let src = format!(
        r#"makima.api.register_tool({{
            name = "async_restore",
            description = "t",
            schema = {MINIMAL_SCHEMA},
            handler = function() return "ok" end,
            restore = function(input, output, is_error, rctx)
                local buf = makima.ui.buf()
                buf:line("sync line")
                makima.async.run(function()
                    buf:line("restore async line")
                end)
                buf:on("click", function()
                    makima.async.run(function()
                        buf:line("click async line")
                    end)
                end)
                return buf
            end
        }})"#,
    );
    let text = restore_snapshot_text(&src, "async_restore", clicks, None);
    assert!(text.contains("sync line"), "sync content missing: {text}");
    assert!(
        text.contains(expected),
        "async content missing {expected:?}: {text}"
    );
}

#[test]
fn examples_table_flows_to_trait() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "with_examples",
            description = "test",
            schema = {STRING_FIELD_SCHEMA},
            examples = {{ {{ url = "https://example.com" }} }},
            handler = function() return "" end
        }})"#,
    );
    host.load_source("examples_plugin", &src).unwrap();
    let entry = reg.get("with_examples").expect("tool not registered");
    assert_eq!(
        entry.tool.examples(),
        Some(serde_json::json!([{"url": "https://example.com"}]))
    );
}

#[test]
fn interrupt_kills_infinite_loop_and_vm_recovers() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"
makima.api.register_tool({{
    name = "infinite_loop_",
    description = "loops forever",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function(input, ctx) while true do end end
}})
makima.api.register_tool({{
    name = "noop_after_loop",
    description = "returns ok",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function(input, ctx) return "ok" end
}})
"#,
    );
    host.load_source("loop_plugin", &src).unwrap();

    let entry = reg.get("infinite_loop_").expect("loop tool not registered");
    let inv = entry.tool.parse(&serde_json::json!({})).unwrap();
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    ctx.deadline = makima_agent::tools::Deadline::after(std::time::Duration::from_secs(5));

    let result = smol::block_on(async { inv.execute(&ctx).await });

    assert!(result.output.is_err(), "expected error from timed-out loop");

    let ok = exec_tool(&reg, "noop_after_loop", serde_json::json!({}));
    assert!(ok.is_ok(), "VM poisoned after interrupt: {ok:?}");
}

#[test]
fn failed_load_leaves_no_tools_or_commands() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"
makima.api.register_tool({{
    name = "doomed",
    description = "never registered",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function() return "" end
}})
makima.api.register_command({{
    name = "/doomed",
    tui_only = false,
    handler = function() end,
}})
error("plugin blew up after register")
"#,
    );
    let err = host
        .load_source("broken", &src)
        .expect_err("expected lua error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(!reg.has("doomed"));
    assert!(command_snapshot(&host).commands().is_empty());

    host.load_source("broken", ECHO_PLUGIN)
        .expect("retry with good source should succeed");
    assert!(reg.has("echo_"));
}

#[test]
fn is_error_propagated_as_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "returns_error",
            description = "returns is_error=true",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                return {{ llm_output = "boom", is_error = true }}
            end
        }})"#,
    );
    host.load_source("err_plugin", &src).unwrap();

    let err = exec_tool(&reg, "returns_error", serde_json::json!({})).unwrap_err();
    assert_eq!(err, "boom");
}

#[test]
fn handler_bad_return_type_is_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "bad_ret_num",
            description = "bad return",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function() return 42 end
        }})"#,
    );
    host.load_source("bad_ret", &src).unwrap();

    let err = exec_tool(&reg, "bad_ret_num", serde_json::json!({})).unwrap_err();
    assert!(err.contains("must return string"), "got: {err}");
}

#[test]
fn handler_nil_without_jobs_is_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = r#"makima.api.register_tool({
        name = "nil_no_jobs",
        description = "returns nil without starting jobs",
        schema = { type = "object", properties = {} },
        audiences = { "main" },
        handler = function() return nil end
    })"#;
    host.load_source("nil_no_jobs", src).unwrap();
    let err = exec_tool(&reg, "nil_no_jobs", serde_json::json!({})).unwrap_err();
    assert!(err.contains(NIL_WITHOUT_JOBS_ERR), "got: {err}");
}

#[test]
fn handler_lua_error_surfaces_as_tool_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "thrower",
            description = "throws on call",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function() error("intentional kaboom") end
        }})"#,
    );
    host.load_source("thrower_plugin", &src).unwrap();

    let err = exec_tool(&reg, "thrower", serde_json::json!({})).unwrap_err();
    assert!(err.contains("intentional kaboom"), "got: {err}");
}

#[test]
fn lua_tool_schema_rejects_bad_input() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = r#"
makima.api.register_tool({
    name = "needs_name",
    description = "requires a name field",
    schema = {
        type = "object",
        properties = { name = { type = "string" } },
        required = { "name" }
    },
    handler = function(input) return input.name end
})
"#;
    host.load_source("schema_test", src).unwrap();

    let entry = reg.get("needs_name").unwrap();
    let err = entry
        .tool
        .parse(&serde_json::json!({"count": 1}))
        .err()
        .expect("missing required field should fail");
    assert!(err.to_string().contains("name"));

    assert!(
        entry
            .tool
            .parse(&serde_json::json!({"name": "alice"}))
            .is_ok()
    );
}

#[test_case::test_case(true; "default")]
#[test_case::test_case(false; "disabled")]
fn goal_bundled_command_metadata_and_disable(enabled: bool) {
    let mut plugins = HashMap::new();
    if !enabled {
        plugins.insert(
            "goal".into(),
            makima_config::PluginFileConfig {
                enabled: Some(false),
                ..Default::default()
            },
        );
    }
    let (registry, host) = builtins_host_with(&PluginsConfig::from_plugins(plugins));
    let entry = registry.get("goal");
    assert_eq!(entry.is_some(), enabled);
    if let Some(entry) = entry {
        assert!(!entry.tool.enabled_by_default());
        assert!(entry.tool.has_lifecycle_controller());
    }
    let snapshot = command_snapshot(&host);
    let goal = snapshot
        .commands()
        .iter()
        .find(|command| command.spec().name.as_ref() == "/goal");
    assert_eq!(goal.is_some(), enabled);
    if let Some(goal) = goal {
        assert_eq!(
            goal.spec().arguments,
            makima_commands::CommandArguments::Raw { required: false }
        );
        assert!(
            goal.spec()
                .required_capabilities
                .contains(makima_commands::TargetCapability::InteractiveUi)
        );
    }
}

#[test]
fn bundled_commands_project_complete_metadata() {
    let (_reg, host) = builtins_host();
    let snapshot = command_snapshot(&host);
    let mut commands: Vec<_> = snapshot
        .commands()
        .iter()
        .map(|command| {
            (
                command.spec().name.to_string(),
                command.spec().docs.summary.to_string(),
                command
                    .spec()
                    .docs
                    .argument_hint
                    .as_deref()
                    .map(str::to_owned),
                command
                    .spec()
                    .arguments
                    .usage_hint()
                    .map(|hint| hint.to_string()),
                command
                    .spec()
                    .required_capabilities
                    .contains(makima_commands::TargetCapability::InteractiveUi),
            )
        })
        .collect();
    commands.sort_by(|left, right| left.0.cmp(&right.0));

    assert_eq!(
        commands,
        [
            (
                "/automode".into(),
                "Toggle bash auto mode (classifier gates every bash command)".into(),
                None,
                None,
                false
            ),
            (
                "/build".into(),
                "Switch to build mode (full tool access)".into(),
                None,
                None,
                false
            ),
            (
                "/goal".into(),
                "Show, set, pause, resume, or clear the root session goal".into(),
                Some("[<objective>|pause|resume|clear]".into()),
                None,
                true
            ),
            (
                "/memory".into(),
                "View, edit, and delete memory files".into(),
                None,
                None,
                true
            ),
            (
                "/options".into(),
                "Browse and change session options".into(),
                None,
                None,
                true
            ),
            (
                "/plan".into(),
                "Switch to plan mode (analyse and write only the plan file)".into(),
                None,
                None,
                false
            ),
            (
                "/rename".into(),
                "Rename the current session".into(),
                None,
                None,
                true
            ),
            (
                "/sessions".into(),
                "Browse and switch sessions".into(),
                None,
                Some("[query]".into()),
                true
            ),
            (
                "/splash".into(),
                "Preview and select a splash renderer".into(),
                None,
                Some("[splash]".into()),
                true
            ),
            (
                "/splash-fps".into(),
                "Toggle the splash fps overlay: live fps and per-frame render time.".into(),
                None,
                None,
                true
            ),
            (
                "/task-retire".into(),
                "Retire an accessible quiescent leaf agent, preserving its history and results."
                    .into(),
                Some("<task_or_agent_id>".into()),
                Some("<task_or_agent_id>".into()),
                false
            ),
            (
                "/thinking".into(),
                "Set thinking effort (bare opens a selector)".into(),
                None,
                Some("[effort]".into()),
                false
            ),
            (
                "/usage".into(),
                "Show provider quota and focused-session token usage".into(),
                None,
                None,
                true
            ),
        ]
    );
}

#[test]
fn init_lua_with_require_registers_tools() {
    let tmp = tempfile::TempDir::new().unwrap();
    let lua_dir = tmp.path().join("lua");
    std::fs::create_dir_all(lua_dir.join("tools")).unwrap();

    std::fs::write(
        lua_dir.join("tools/greet.lua"),
        r#"
local M = {}
function M.setup()
    makima.api.register_tool({
        name = "greet",
        description = "says hi",
        schema = { type = "object", properties = {}, additionalProperties = false },
        handler = function() return "hi" end
    })
end
return M
"#,
    )
    .unwrap();

    std::fs::write(
        tmp.path().join("init.lua"),
        r#"
local greet = require("tools.greet")
greet.setup()
"#,
    )
    .unwrap();

    let init_path = tmp.path().join("init.lua");
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_plugin_file(&init_path).unwrap();

    assert!(reg.has("greet"));
    assert_eq!(reg.names().len(), 1);
}

#[test]
fn require_caches_modules() {
    let tmp = tempfile::TempDir::new().unwrap();
    let lua_dir = tmp.path().join("lua");
    std::fs::create_dir_all(&lua_dir).unwrap();

    std::fs::write(lua_dir.join("counter.lua"), "return { value = 42 }\n").unwrap();

    std::fs::write(
        tmp.path().join("init.lua"),
        r#"
local a = require("counter")
local b = require("counter")
assert(a == b, "require should return cached module")
"#,
    )
    .unwrap();

    let init_path = tmp.path().join("init.lua");
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_plugin_file(&init_path).unwrap();
}

#[test]
fn require_sandbox_escape_blocked() {
    let tmp = tempfile::TempDir::new().unwrap();
    let lua_dir = tmp.path().join("lua");
    std::fs::create_dir_all(&lua_dir).unwrap();

    std::fs::write(tmp.path().join("init.lua"), "require(\"../../escape\")\n").unwrap();

    let init_path = tmp.path().join("init.lua");
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .load_plugin_file(&init_path)
        .expect_err("expected sandbox error");
    assert!(matches!(err, PluginError::Lua { .. }));
    let msg = err.to_string();
    assert!(
        msg.contains("sandbox") || msg.contains("outside"),
        "got: {msg}"
    );
}

#[test]
fn require_circular_returns_sentinel_and_caches_real_value() {
    let tmp = tempfile::TempDir::new().unwrap();
    let lua_dir = tmp.path().join("lua");
    std::fs::create_dir_all(&lua_dir).unwrap();

    std::fs::write(
        lua_dir.join("a.lua"),
        "local b = require(\"b\")\nreturn { name = \"a\" }\n",
    )
    .unwrap();
    std::fs::write(
        lua_dir.join("b.lua"),
        "local a = require(\"a\")\nassert(a == true, \"circular require should return sentinel\")\nreturn { name = \"b\" }\n",
    )
    .unwrap();

    std::fs::write(
        tmp.path().join("init.lua"),
        r#"
require("a")
local a2 = require("a")
assert(type(a2) == "table", "cached value should be table, got: " .. type(a2))
assert(a2.name == "a", "cached value should have name='a'")
local b2 = require("b")
assert(type(b2) == "table", "cached value should be table, got: " .. type(b2))
assert(b2.name == "b", "cached value should have name='b'")
"#,
    )
    .unwrap();

    let init_path = tmp.path().join("init.lua");
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_plugin_file(&init_path).unwrap();
}

#[test]
fn require_nonexistent_module_errors() {
    let tmp = tempfile::TempDir::new().unwrap();
    let lua_dir = tmp.path().join("lua");
    std::fs::create_dir_all(&lua_dir).unwrap();

    std::fs::write(tmp.path().join("init.lua"), "require(\"nonexistent\")\n").unwrap();

    let init_path = tmp.path().join("init.lua");
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .load_plugin_file(&init_path)
        .expect_err("expected error for missing module");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(err.to_string().contains("nonexistent"), "got: {err}");
}

#[test]
fn require_error_cleans_loading_state() {
    let tmp = tempfile::TempDir::new().unwrap();
    let lua_dir = tmp.path().join("lua");
    std::fs::create_dir_all(&lua_dir).unwrap();

    std::fs::write(lua_dir.join("bad.lua"), "error('deliberate')").unwrap();
    std::fs::write(lua_dir.join("good.lua"), "return { ok = true }").unwrap();

    std::fs::write(
        tmp.path().join("init.lua"),
        r#"
local ok, err = pcall(require, "bad")
assert(not ok, "bad module should fail")

-- second require of the same broken module must error again, not return a sentinel
local ok2, err2 = pcall(require, "bad")
assert(not ok2, "broken module should fail on retry too")

-- unrelated modules must still work
local g = require("good")
assert(type(g) == "table", "good module should load, got: " .. type(g))
assert(g.ok == true)
"#,
    )
    .unwrap();

    let init_path = tmp.path().join("init.lua");
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_plugin_file(&init_path).unwrap();
}

#[test]
fn multi_tool_plugin_registers_and_unloads_all() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"
makima.api.register_tool({{
    name = "multi_alpha",
    description = "first tool",
    schema = {MINIMAL_SCHEMA},
    handler = function() return "alpha" end
}})
makima.api.register_tool({{
    name = "multi_beta",
    description = "second tool",
    schema = {MINIMAL_SCHEMA},
    handler = function() return "beta" end
}})
"#,
    );
    host.load_source("multi", &src).unwrap();

    assert!(reg.has("multi_alpha"));
    assert!(reg.has("multi_beta"));

    host.unload("multi").unwrap();
    assert!(!reg.has("multi_alpha"));
    assert!(!reg.has("multi_beta"));
}

#[test]
fn conflict_from_different_plugin_preserves_original() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "evolving",
            description = "version 1",
            schema = {MINIMAL_SCHEMA},
            handler = function() return "v1" end
        }})"#,
    );
    host.load_source("keeper", &src).unwrap();
    assert!(reg.has("evolving"));

    let err = host
        .load_source("intruder", &src)
        .expect_err("expected conflict");
    assert!(matches!(err, PluginError::NameConflict { .. }));

    let entry = reg.get("evolving").unwrap();
    assert!(matches!(entry.source, ToolSource::Lua { ref plugin } if plugin.as_ref() == "keeper"),);
}

#[test]
fn ctx_finish_called_twice_is_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "double_finish",
            description = "calls finish twice",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                ctx:finish("first")
                ctx:finish("second")
            end
        }})"#,
    );
    host.load_source("double_finish", &src).unwrap();
    let err = exec_tool(&reg, "double_finish", serde_json::json!({})).unwrap_err();
    assert!(err.contains(FINISH_CALLED_TWICE_ERR), "got: {err}");
}

#[test]
fn ctx_finish_with_is_error_propagates() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "finish_err",
            description = "finishes with error",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                ctx:finish({{ llm_output = "async boom", is_error = true }})
            end
        }})"#,
    );
    host.load_source("finish_err", &src).unwrap();
    let err = exec_tool(&reg, "finish_err", serde_json::json!({})).unwrap_err();
    assert_eq!(err, "async boom");
}

#[test]
fn async_job_on_exit_receives_exit_code() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_exit_code",
            description = "reports exit code",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                makima.fn.jobstart("exit 42", {{
                    on_exit = function(job_id, code)
                        ctx:finish("code=" .. tostring(code))
                    end
                }})
            end
        }})"#,
    );
    host.load_source("job_exit_code", &src).unwrap();
    let out = exec_tool(&reg, "job_exit_code", serde_json::json!({})).unwrap();
    assert_eq!(out, "code=42");
}

#[test]
fn jobwait_fires_callbacks_while_waiting() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_stream",
            description = "streams lines during jobwait",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local seen = {{}}
                local exit_code
                local id = makima.fn.jobstart("echo a; echo b; exit 7", {{
                    on_stdout = function(_, line) seen[#seen + 1] = line end,
                    on_exit = function(_, code) exit_code = code end,
                }})
                local res = makima.fn.jobwait(id)
                return table.concat(seen, ",")
                    .. " exit=" .. tostring(exit_code)
                    .. " stdout=" .. (res.stdout:gsub("\n", ","))
            end
        }})"#,
    );
    host.load_source("job_stream", &src).unwrap();
    let out = exec_tool(&reg, "job_stream", serde_json::json!({})).unwrap();
    assert_eq!(out, "a,b exit=7 stdout=a,b");
}

#[test]
fn jobstart_invalid_cwd_errors_with_expanded_path() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_bad_cwd",
            description = "jobstart with missing tilde cwd",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local _, err = pcall(makima.fn.jobstart, "pwd", {{ cwd = "{JOB_BAD_CWD}" }})
                return tostring(err)
            end
        }})"#,
    );
    host.load_source("job_bad_cwd", &src).unwrap();
    let out = exec_tool(&reg, "job_bad_cwd", serde_json::json!({})).unwrap();
    let expanded = makima_storage::paths::home()
        .expect("home dir")
        .join(JOB_BAD_CWD.strip_prefix("~/").unwrap());
    let expected = format!("{JOB_BAD_CWD_ERR_PREFIX}{}", expanded.display());
    assert!(out.contains(&expected), "got: {out}");
}

#[test]
fn async_job_exits_without_finish_is_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_no_finish",
            description = "job exits but never calls finish",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                makima.fn.jobstart("echo oops", {{
                    on_exit = function(job_id, code) end
                }})
            end
        }})"#,
    );
    host.load_source("job_no_finish", &src).unwrap();
    let err = exec_tool(&reg, "job_no_finish", serde_json::json!({})).unwrap_err();
    assert!(err.contains(NIL_WITHOUT_JOBS_ERR), "got: {err}");
}

#[test]
fn async_job_callback_error_surfaces() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_cb_err",
            description = "callback throws",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                makima.fn.jobstart("echo trigger", {{
                    on_exit = function(job_id, code)
                        error("callback exploded")
                    end
                }})
            end
        }})"#,
    );
    host.load_source("job_cb_err", &src).unwrap();
    let err = exec_tool(&reg, "job_cb_err", serde_json::json!({})).unwrap_err();
    assert!(err.contains("callback exploded"), "got: {err}");
}

/// Runs `tool`, whose handler parks on `jobstart("sleep 30")` until a
/// click lands, while this thread keeps re-sending clicks until it
/// finishes. Clicks are fire-and-forget, so the loop self-corrects: only a
/// click delivered while the handler is registered can finish the tool.
fn click_until_finished(
    host: &PluginHost,
    reg: &ToolRegistry,
    tool: &str,
    click_id: &'static str,
) -> String {
    let eh = host.event_handle();
    let entry = reg.get(tool).expect("tool registered");
    let inv = entry.tool.parse(&serde_json::json!({})).expect("parse");
    let worker = std::thread::spawn(move || {
        let ctx = makima_agent::tools::test_support::stub_ctx_with(
            &makima_agent::AgentMode::Build,
            None,
            Some(click_id),
        );
        smol::block_on(inv.execute(&ctx)).output
    });
    for _ in 0..500 {
        if worker.is_finished() {
            break;
        }
        eh.request_click(click_id.to_owned(), 0);
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let out = worker.join().expect("worker thread").expect("tool output");
    match out {
        makima_agent::ToolOutput::Plain(s) => s.text,
        other => panic!("unexpected output: {other:?}"),
    }
}

#[test]
fn live_click_reaches_running_tool() {
    const LIVE_CLICK_ID: &str = "live-click-1";
    const CLICKED_MSG: &str = "clicked";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "live_click",
            description = "finishes when clicked while running",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local buf = makima.ui.buf()
                buf:on("click", function()
                    ctx:finish("{CLICKED_MSG}")
                end)
                makima.fn.jobstart("sleep 30", {{}})
            end
        }})"#,
    );
    host.load_source("live_click", &src).unwrap();
    assert_eq!(
        click_until_finished(&host, &reg, "live_click", LIVE_CLICK_ID),
        CLICKED_MSG
    );
}

/// With several bufs holding click handlers, `request_click` must reach
/// the buf passed to `ctx:live_buf` (the root), not the first-created
/// fallback.
#[test]
fn live_click_routes_to_root_buf_among_many() {
    const ROOT_CLICK_ID: &str = "root-click-1";
    const ROOT_MSG: &str = "root_clicked";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "root_click",
            description = "decoy buf registers a click first",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local decoy = makima.ui.buf()
                decoy:on("click", function() ctx:finish("decoy_clicked") end)
                local root = makima.ui.buf()
                root:on("click", function() ctx:finish("{ROOT_MSG}") end)
                ctx:live_buf(root)
                makima.fn.jobstart("sleep 30", {{}})
            end
        }})"#,
    );
    host.load_source("root_click", &src).unwrap();
    assert_eq!(
        click_until_finished(&host, &reg, "root_click", ROOT_CLICK_ID),
        ROOT_MSG
    );
}

const WARM_TOOL_NAME: &str = "warm_probe";
const WARM_INITIAL_LINE: &str = "initial";
const WARM_CLICK_LINE: &str = "warm_clicked";
const WARM_ERROR_OUTPUT: &str = "boom";
const WARM_RESTORED_LINE: &str = "restored";
const WARM_RESTORE_CLICK_LINE: &str = "restore_clicked";

/// `live_click` wires the handler-side click; restore always wires its own.
fn warm_host(is_error: bool, live_click: bool) -> (Arc<ToolRegistry>, PluginHost) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let ret = if is_error {
        format!(r#"{{ llm_output = "{WARM_ERROR_OUTPUT}", is_error = true }}"#)
    } else {
        r#""done""#.to_owned()
    };
    let on_click = if live_click {
        format!(
            r#"buf:on("click", function()
                    buf:set_lines({{ "{WARM_CLICK_LINE}" }})
                end)"#
        )
    } else {
        String::new()
    };
    let src = format!(
        r#"makima.api.register_tool({{
            name = "{WARM_TOOL_NAME}",
            description = "warm click probe",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local buf = makima.ui.buf()
                buf:set_lines({{ "{WARM_INITIAL_LINE}" }})
                {on_click}
                ctx:live_buf(buf)
                return {ret}
            end,
            restore = function(input, output, is_error, rctx)
                local buf = makima.ui.buf()
                buf:set_lines({{ "{WARM_RESTORED_LINE}" }})
                buf:on("click", function()
                    buf:set_lines({{ "{WARM_RESTORE_CLICK_LINE}" }})
                end)
                return {{ body = buf }}
            end
        }})"#,
    );
    host.load_source("warm_probe_plugin", &src).unwrap();
    (reg, host)
}

/// `load_source` waits for the request channel and the inflight gate, so
/// once it returns every click sent before it has fully run, async jobs
/// included. No sleeps needed. It also clears the warm map, so click
/// before the barrier, never after.
fn barrier(host: &PluginHost) {
    host.load_source("barrier", "").unwrap();
}

fn warm_restore_item(id: &str, clicks: Vec<usize>) -> makima_lua::RestoreItem {
    makima_lua::RestoreItem {
        state_target: None,
        tool: Arc::from(WARM_TOOL_NAME),
        tool_use_id: id.to_owned(),
        output: "done".to_owned(),
        input: serde_json::json!({}),
        is_error: false,
        tool_output_lines: ToolOutputLines::default(),
        theme_gen: None,
        clicks,
        state: None,
    }
}

fn snapshot_texts(rx: &flume::Receiver<makima_agent::Envelope>, id: &str) -> Vec<String> {
    rx.drain()
        .filter_map(|env| match env.event {
            makima_agent::AgentEvent::ToolSnapshot {
                id: got, snapshot, ..
            } if got == id => Some(
                snapshot
                    .lines
                    .iter()
                    .flat_map(|l| l.spans.iter().map(|s| s.text.clone()))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

fn warm_ctx(
    id: &str,
) -> (
    makima_agent::tools::ToolContext,
    flume::Receiver<makima_agent::Envelope>,
) {
    let (tx, rx) = flume::unbounded::<makima_agent::Envelope>();
    let event_tx = makima_agent::EventSender::new(tx);
    let ctx = makima_agent::tools::test_support::stub_ctx_with(
        &makima_agent::AgentMode::Build,
        Some(&event_tx),
        Some(id),
    );
    (ctx, rx)
}

fn exec_warm_tool(
    reg: &ToolRegistry,
    tool: &str,
    ctx: &makima_agent::tools::ToolContext,
) -> Result<makima_agent::ToolOutput, String> {
    let inv = reg
        .get(tool)
        .expect("tool registered")
        .tool
        .parse(&serde_json::json!({}))
        .expect("parse failed");
    smol::block_on(inv.execute(ctx)).output
}

/// A click on a finished tool takes the warm path: it mutates the live
/// root buf and the fallback restore stays unused. Failed tools stay
/// warm too, since people click them to see what went wrong.
#[test_case::test_case(false ; "success")]
#[test_case::test_case(true ; "error_finish")]
fn warm_click_reaches_finished_tool(is_error: bool) {
    const WARM_ID: &str = "warm-click-1";
    let (reg, host) = warm_host(is_error, true);
    let (ctx, rx) = warm_ctx(WARM_ID);
    let res = exec_warm_tool(&reg, WARM_TOOL_NAME, &ctx);
    assert_eq!(res.err(), is_error.then(|| WARM_ERROR_OUTPUT.to_owned()));
    let body = recv_live_buf(&rx, WARM_ID).expect("live buf published");

    let (fb_tx, fb_rx) = flume::unbounded();
    let eh = host.event_handle();
    eh.request_click_with_fallback(
        WARM_ID.to_owned(),
        0,
        warm_restore_item(WARM_ID, vec![0]),
        makima_agent::EventSender::new(fb_tx),
    );
    barrier(&host);

    assert_eq!(body.read()[0].spans[0].text, WARM_CLICK_LINE);
    assert!(
        snapshot_texts(&fb_rx, WARM_ID).is_empty(),
        "warm hit must not trigger the fallback restore"
    );
}

/// A click that misses both the live and warm maps restores from the
/// fallback item (replaying its recorded clicks), so an evicted or
/// desynced warm cache costs latency, never a dropped click.
#[test]
fn click_fallback_restores_when_warm_missing() {
    const GONE_ID: &str = "warm-gone-1";
    let (_reg, host) = warm_host(false, true);
    let (tx, rx) = flume::unbounded();

    let eh = host.event_handle();
    eh.request_click_with_fallback(
        GONE_ID.to_owned(),
        0,
        warm_restore_item(GONE_ID, vec![0]),
        makima_agent::EventSender::new(tx),
    );
    barrier(&host);

    assert_eq!(
        snapshot_texts(&rx, GONE_ID),
        vec![WARM_RESTORE_CLICK_LINE.to_owned()],
        "fallback restore must replay the recorded clicks"
    );
}

/// A warm hit whose root buf has no click handler must still consume
/// the fallback: some plugins wire clicks only in `restore`.
#[test]
fn click_fallback_restores_when_warm_buf_has_no_handler() {
    const WARM_ID: &str = "warm-nohandler-1";
    let (reg, host) = warm_host(false, false);
    let (ctx, rx) = warm_ctx(WARM_ID);
    exec_warm_tool(&reg, WARM_TOOL_NAME, &ctx).expect("tool output");
    recv_live_buf(&rx, WARM_ID).expect("live buf published");

    let (fb_tx, fb_rx) = flume::unbounded();
    let eh = host.event_handle();
    eh.request_click_with_fallback(
        WARM_ID.to_owned(),
        0,
        warm_restore_item(WARM_ID, vec![0]),
        makima_agent::EventSender::new(fb_tx),
    );
    barrier(&host);

    assert_eq!(
        snapshot_texts(&fb_rx, WARM_ID),
        vec![WARM_RESTORE_CLICK_LINE.to_owned()],
        "warm hit without a click handler must fall back to restore"
    );
}

/// Any restore of a tool supersedes its warm handle: the entry is
/// evicted so the stale view can never serve later clicks (e.g. with
/// old-theme content after a rebake).
#[test]
fn restore_evicts_warm_handle() {
    const WARM_ID: &str = "warm-rebaked-1";
    let (reg, host) = warm_host(false, true);
    let (ctx, rx) = warm_ctx(WARM_ID);
    exec_warm_tool(&reg, WARM_TOOL_NAME, &ctx).expect("tool output");
    let body = recv_live_buf(&rx, WARM_ID).expect("live buf published");

    let (tx, _rx) = flume::unbounded();
    let eh = host.event_handle();
    eh.request_restore(
        warm_restore_item(WARM_ID, Vec::new()),
        makima_agent::EventSender::new(tx),
    );
    eh.request_click(WARM_ID.to_owned(), 0);
    barrier(&host);

    assert_eq!(
        body.read()[0].spans[0].text,
        WARM_INITIAL_LINE,
        "bare click after restore must be a no-op on the evicted warm buf"
    );
}

/// Overfilling the cache evicts the oldest entry. Bare clicks (no
/// fallback) make eviction observable: the evicted tool's click is
/// dropped while a still-warm one lands.
#[test]
fn warm_fifo_evicts_oldest_runtime_side() {
    let (reg, host) = warm_host(false, true);
    let mut bufs = Vec::with_capacity(WARM_TOOL_CAP + 1);
    for i in 0..=WARM_TOOL_CAP {
        let id = format!("t{i}");
        let (ctx, rx) = warm_ctx(&id);
        exec_warm_tool(&reg, WARM_TOOL_NAME, &ctx).expect("tool output");
        bufs.push(recv_live_buf(&rx, &id).expect("live buf published"));
    }

    let eh = host.event_handle();
    eh.request_click("t1".to_owned(), 0);
    eh.request_click("t0".to_owned(), 0);
    barrier(&host);

    assert_eq!(
        bufs[1].read()[0].spans[0].text,
        WARM_CLICK_LINE,
        "still-warm tool must take the warm click path"
    );
    assert_eq!(
        bufs[0].read()[0].spans[0].text,
        WARM_INITIAL_LINE,
        "evicted tool's click must be ignored"
    );
}

/// After a plugin (re)load the old handlers are gone, so stale warm
/// clicks must be dropped, never run.
#[test]
fn warm_map_cleared_by_load_source() {
    const WARM_ID: &str = "warm-cleared-1";
    let (reg, host) = warm_host(false, true);
    let (ctx, rx) = warm_ctx(WARM_ID);
    exec_warm_tool(&reg, WARM_TOOL_NAME, &ctx).expect("tool output");
    let body = recv_live_buf(&rx, WARM_ID).expect("live buf published");

    barrier(&host);
    let eh = host.event_handle();
    eh.request_click(WARM_ID.to_owned(), 0);
    barrier(&host);

    assert_eq!(body.read()[0].spans[0].text, WARM_INITIAL_LINE);
}

/// LoadSource's drain barrier spawns and awaits queued async jobs, so
/// jobs a warm click enqueues land before the barrier returns.
#[test]
fn warm_click_runs_async_jobs() {
    const WARM_ID: &str = "warm-async-1";
    const ASYNC_LINE: &str = "async_appended";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "warm_async",
            description = "appends a line from an async job on click",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local buf = makima.ui.buf()
                buf:set_lines({{ "{WARM_INITIAL_LINE}" }})
                buf:on("click", function()
                    makima.async.run(function()
                        buf:line("{ASYNC_LINE}")
                    end)
                end)
                ctx:live_buf(buf)
                return "done"
            end
        }})"#,
    );
    host.load_source("warm_async_plugin", &src).unwrap();

    let (ctx, rx) = warm_ctx(WARM_ID);
    exec_warm_tool(&reg, "warm_async", &ctx).expect("tool output");
    let body = recv_live_buf(&rx, WARM_ID).expect("live buf published");

    let eh = host.event_handle();
    eh.request_click(WARM_ID.to_owned(), 0);
    barrier(&host);

    let text = body.take().text();
    assert!(text.contains(ASYNC_LINE), "async job line missing: {text}");
}

/// The warm cell gets a fresh `CancelToken::none()`: cancelling the
/// original run after it finished must not kill warm clicks.
#[test]
fn warm_click_survives_post_completion_cancel() {
    const WARM_ID: &str = "warm-cancel-1";
    let (reg, host) = warm_host(false, true);
    let (mut ctx, rx) = warm_ctx(WARM_ID);
    let (trigger, token) = makima_agent::CancelToken::new();
    ctx.cancel = token;
    exec_warm_tool(&reg, WARM_TOOL_NAME, &ctx).expect("tool output");
    let body = recv_live_buf(&rx, WARM_ID).expect("live buf published");
    trigger.cancel();

    let eh = host.event_handle();
    eh.request_click(WARM_ID.to_owned(), 0);
    barrier(&host);

    assert_eq!(body.read()[0].spans[0].text, WARM_CLICK_LINE);
}

/// `makima.agent.call_tool` returns `(text, err)` and delivers live bufs,
/// annotations (live and completion alike) and usage through the callbacks.
#[test]
fn call_tool_streams_live_buf_and_annotations() {
    let reg = fresh_registry();
    reg.register(
        Arc::new(UsageTool),
        ToolSource::Lua {
            plugin: Arc::from("usage_fixture"),
        },
    )
    .unwrap();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"
makima.api.register_tool({{
    name = "annotated_child",
    description = "returns an annotation",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function(input, ctx)
        return {{ llm_output = "child_done", annotation = "5 items" }}
    end
}})
makima.api.register_tool({{
    name = "streaming_child",
    description = "publishes a live buf then finishes",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function(input, ctx)
        local buf = makima.ui.buf()
        buf:line("streamed line")
        ctx:live_buf(buf)
        return "stream_done"
    end
}})
makima.api.register_tool({{
    name = "failing_child",
    description = "always errors",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function(input, ctx)
        return {{ llm_output = "boom", is_error = true }}
    end
}})
makima.api.register_tool({{
    name = "driver",
    description = "dispatches children via makima.agent.call_tool",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function(input, ctx)
        local ann = "nil"
        local text, err = makima.agent.call_tool(ctx, "annotated_child", {{}}, {{
            on_annotation = function(a) ann = a end,
        }})
        local live_text = "none"
        local ann2 = "nil"
        local text2 = makima.agent.call_tool(ctx, "streaming_child", {{}}, {{
            on_live_buf = function(b)
                local lines = b:get_lines()
                live_text = lines[1] and lines[1][1] and lines[1][1][1] or "empty"
            end,
            on_annotation = function(a) ann2 = a end,
        }})
        local usage = "nil"
        local text3 = makima.agent.call_tool(ctx, "{USAGE_TOOL_NAME}", {{}}, {{
            on_usage = function(value) usage = value end,
        }})
        local ann3 = "nil"
        local _, err3 = makima.agent.call_tool(ctx, "failing_child", {{}}, {{
            on_annotation = function(a) ann3 = a end,
        }})
        return tostring(text) .. "/" .. ann
            .. " " .. tostring(text2) .. "/" .. live_text .. "/" .. ann2
            .. " " .. tostring(text3) .. "/" .. usage
            .. " " .. tostring(err3) .. "/" .. ann3
    end
}})
"#,
    );
    host.load_source("call_tool_live", &src).unwrap();
    let out = exec_tool_in(
        &reg,
        "driver",
        serde_json::json!({}),
        Some(Arc::clone(&reg)),
    )
    .expect("driver ok");
    assert_eq!(
        out,
        format!(
            "child_done/5 items stream_done/streamed line/1 lines \
             {USAGE_OUTPUT}/{USAGE_VALUE} boom/nil"
        )
    );
}

#[test]
fn jobstop_kills_running_job() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_stop",
            description = "starts and immediately stops a job",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local id = makima.fn.jobstart("sleep 60", {{
                    on_exit = function(job_id, code)
                        ctx:finish("killed=" .. tostring(code ~= 0))
                    end
                }})
                makima.fn.jobstop(id)
            end
        }})"#,
    );
    host.load_source("job_stop", &src).unwrap();
    let out = exec_tool(&reg, "job_stop", serde_json::json!({})).unwrap();
    assert_eq!(out, "killed=true");
}

#[test]
fn plugin_owned_job_outlives_its_starting_tool() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"
local output = "pending"
local exit_code = "pending"
makima.api.register_tool({{
    name = "start_plugin_job",
    description = "starts a plugin-owned job",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function()
        local id = makima.fn.jobstart("sleep 0.1; printf plugin-output; exit 7", {{
            owner = "plugin",
            on_stdout = function(_, line) output = line end,
            on_exit = function(_, code) exit_code = tostring(code) end,
        }})
        return makima.fn.jobwait(id, 1) == nil and "started" or "did not time out"
    end,
}})
makima.api.register_tool({{
    name = "plugin_job_state",
    description = "reports plugin-owned job callbacks",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function()
        return output .. "/" .. exit_code
    end,
}})
"#
    );
    host.load_source("plugin_job", &src).unwrap();
    assert_eq!(
        exec_tool(&reg, "start_plugin_job", json!({})).unwrap(),
        "started"
    );

    let deadline = std::time::Instant::now() + HANG_GUARD;
    loop {
        let state = exec_tool(&reg, "plugin_job_state", json!({})).unwrap();
        if state == "plugin-output/7" {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "plugin-owned callbacks did not run: {state}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
#[test]
fn unloading_plugin_kills_its_jobs() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let pid_path = dir.path().join("job.pid");
    let src = format!(
        r#"makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{
            owner = "plugin",
        }})"#,
        pid_path.display()
    );
    host.load_source("plugin_job", &src).unwrap();

    // The shell creates the redirect target before printf writes to it,
    // so poll until the file holds a parseable pid, not until it exists.
    let deadline = std::time::Instant::now() + HANG_GUARD;
    let pid = loop {
        if let Ok(pid) = std::fs::read_to_string(&pid_path)
            .unwrap_or_default()
            .parse::<i32>()
        {
            break pid;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "plugin job did not publish its process id"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    let pid = Pid::from_raw(pid).unwrap();
    assert!(test_kill_process_group(pid).is_ok());

    host.unload("plugin_job").unwrap();

    let deadline = std::time::Instant::now() + HANG_GUARD;
    while test_kill_process_group(pid).is_ok() {
        assert!(
            std::time::Instant::now() < deadline,
            "plugin process group survived unload"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
fn process_group_pid(path: &Path) -> Pid {
    poll_until("job did not publish its process id", || {
        std::fs::read_to_string(path)
            .ok()?
            .parse::<i32>()
            .ok()
            .and_then(Pid::from_raw)
    })
}

#[cfg(unix)]
fn wait_for_process_group_exit(pid: Pid) {
    poll_until("process group survived cleanup", || {
        test_kill_process_group(pid).is_err().then_some(())
    });
}

#[cfg(unix)]
#[test]
fn failed_plugin_reload_preserves_old_job_and_kills_candidate() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let old_path = dir.path().join("old.pid");
    let candidate_path = dir.path().join("candidate.pid");

    host.load_source(
        "transactional_jobs",
        &format!(
            r#"makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{ owner = "plugin" }})"#,
            old_path.display()
        ),
    )
    .unwrap();
    let old_pid = process_group_pid(&old_path);

    let result = host.load_source(
        "transactional_jobs",
        &format!(
            r#"
            assert(makima.async.await(1, function(ready)
                makima.fn.jobstart("printf %s $$ > '{}' && printf 'ready\\n'; exec sleep 30", {{
                    owner = "plugin",
                    on_stdout = function(_, line) if line == "ready" then ready(true) end end,
                }})
            end))
            error("reject candidate")
            "#,
            candidate_path.display()
        ),
    );
    assert!(result.is_err());

    let candidate_pid = process_group_pid(&candidate_path);
    wait_for_process_group_exit(candidate_pid);
    assert!(test_kill_process_group(old_pid).is_ok());

    host.unload("transactional_jobs").unwrap();
    wait_for_process_group_exit(old_pid);
}

#[cfg(unix)]
#[test]
fn successful_plugin_reload_kills_old_job_and_keeps_candidate() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let old_path = dir.path().join("old.pid");
    let candidate_path = dir.path().join("candidate.pid");

    host.load_source(
        "transactional_jobs",
        &format!(
            r#"makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{ owner = "plugin" }})"#,
            old_path.display()
        ),
    )
    .unwrap();
    let old_pid = process_group_pid(&old_path);

    host.load_source(
        "transactional_jobs",
        &format!(
            r#"
            local id = makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{ owner = "plugin" }})
            makima.fn.jobwait(id, 100)
            makima.api.register_tool({{
                name = "stop_candidate_job",
                description = "stops the candidate job",
                schema = {MINIMAL_SCHEMA},
                audiences = {{ "main" }},
                handler = function()
                    makima.fn.jobstop(id)
                    return "stopped"
                end,
            }})
            "#,
            candidate_path.display()
        ),
    )
    .unwrap();

    let candidate_pid = process_group_pid(&candidate_path);
    wait_for_process_group_exit(old_pid);
    assert!(test_kill_process_group(candidate_pid).is_ok());
    assert_eq!(
        exec_tool(&reg, "stop_candidate_job", json!({})).unwrap(),
        "stopped"
    );
    wait_for_process_group_exit(candidate_pid);
}

#[cfg(unix)]
#[test]
fn unloading_promoted_plugin_job_kills_candidate() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let old_path = dir.path().join("old.pid");
    let candidate_path = dir.path().join("candidate.pid");

    host.load_source(
        "transactional_jobs",
        &format!(
            r#"makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{ owner = "plugin" }})"#,
            old_path.display()
        ),
    )
    .unwrap();

    host.load_source(
        "transactional_jobs",
        &format!(
            r#"
            local id = makima.fn.jobstart("printf %s $$ > '{}'; exec sleep 30", {{ owner = "plugin" }})
            makima.fn.jobwait(id, 100)
            "#,
            candidate_path.display()
        ),
    )
    .unwrap();
    let candidate_pid = process_group_pid(&candidate_path);

    host.unload("transactional_jobs").unwrap();
    wait_for_process_group_exit(candidate_pid);
}

#[test]
fn vm_recovers_after_async_job_tool() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"
makima.api.register_tool({{
    name = "async_first",
    description = "async tool",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function(input, ctx)
        makima.fn.jobstart("echo hi", {{
            on_exit = function(job_id, code) ctx:finish("ok1") end
        }})
    end
}})
makima.api.register_tool({{
    name = "sync_after",
    description = "sync tool",
    schema = {MINIMAL_SCHEMA},
    audiences = {{ "main" }},
    handler = function() return "ok2" end
}})
"#,
    );
    host.load_source("recovery", &src).unwrap();
    let out1 = exec_tool(&reg, "async_first", serde_json::json!({})).unwrap();
    assert_eq!(out1, "ok1");
    let out2 = exec_tool(&reg, "sync_after", serde_json::json!({})).unwrap();
    assert_eq!(out2, "ok2");
}

#[test]
fn setup_happy_path() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            "makima.setup({ agent = { max_output_lines = 3000 } })".to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap();
    let raw = raw.expect("expected Some(RawConfig)");
    assert_eq!(raw.agent.max_output_lines, Some(3000));
}

#[test]
fn lua_setup_accepts_autocomplete_height() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            format!(
                "makima.setup({{ ui = {{ autocomplete_height = {DEFAULT_AUTOCOMPLETE_HEIGHT} }} }})"
            ),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("expected Some(RawConfig)");
    assert_eq!(
        raw.ui.autocomplete_height,
        Some(DEFAULT_AUTOCOMPLETE_HEIGHT)
    );
}

#[test_case::test_case(
    r#"makima.setup({ agent = { compaction_buffer = 10000 } })"#,
    makima_config::CompactionBuffer::Tokens(10_000)
    ; "compaction_buffer_tokens"
)]
#[test_case::test_case(
    r#"makima.setup({ agent = { compaction_buffer = "15%" } })"#,
    makima_config::CompactionBuffer::Percent(15)
    ; "compaction_buffer_percent"
)]
fn setup_compaction_buffer(lua_src: &str, expected: makima_config::CompactionBuffer) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(lua_src.to_owned(), "test_init.lua".to_owned(), None)
        .unwrap()
        .expect("expected Some(RawConfig)");
    assert_eq!(raw.agent.compaction_buffer, Some(expected));
}

#[test_case::test_case(
    "makima.setup({ ui = { splash_animaton = false } })",
    UNKNOWN_FIELD_ERR
    ; "unknown_field"
)]
#[test_case::test_case(
    r#"makima.setup({ agent = { max_output_lines = "not a number" } })"#,
    ""
    ; "wrong_type"
)]
#[test_case::test_case(
    "makima.setup({ agent = { bash_timeout_secs = 120 } })",
    UNKNOWN_FIELD_ERR
    ; "moved_plugin_option"
)]
#[test_case::test_case(
    r#"makima.setup({ provider = { allowed_models = "anthropic/*" } })"#,
    ""
    ; "model_policy_wrong_type"
)]
fn setup_rejects_bad_input(lua_src: &str, expected_substr: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .send_run_init_lua(lua_src.to_owned(), "test_init.lua".to_owned(), None)
        .expect_err("expected error");
    assert!(matches!(err, PluginError::Lua { .. }), "got: {err}");
    if !expected_substr.is_empty() {
        assert!(err.to_string().contains(expected_substr), "got: {err}");
    }
}

#[test]
fn setup_model_policy_lists() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            r#"makima.setup({ provider = {
                allowed_models = { "anthropic/*", "openai/gpt-5" },
                excluded_models = { "*/*-preview" },
            } })"#
                .to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("expected Some(RawConfig)");
    assert_eq!(
        raw.provider.allowed_models,
        Some(vec!["anthropic/*".into(), "openai/gpt-5".into()])
    );
    assert_eq!(
        raw.provider.excluded_models,
        Some(vec!["*/*-preview".into()])
    );
}

#[test]
fn setup_double_call_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .send_run_init_lua(
            "makima.setup({})\nmakima.setup({})".to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .expect_err("expected error for double setup");
    assert!(err.to_string().contains(ALREADY_CALLED_ERR), "got: {err}");
}

#[test]
fn setup_not_called_returns_none() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            "-- no setup call".to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap();
    assert!(raw.is_none());
}

#[test]
fn setup_all_sections_at_once() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            r#"makima.setup({
                always_yolo = true,
                always_fast = true,
                always_thinking = "adaptive",
                ui = { splash_animation = false, mouse_scroll_lines = 5 },
                agent = {
                    max_output_lines = 9000,
                    compaction_instructions = "Note plan.md",
                    post_compaction_instructions = "Re-read plan.md",
                    compaction_strategy = "instruct",
                },
                provider = { default_model = "anthropic/claude-opus-4-6" },
                storage = { max_log_files = 3 },
                plugins = { bash = { enabled = true, timeout_secs = 180 }, websearch = { enabled = false } },
            })"#
            .to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("expected Some(RawConfig)");
    assert_eq!(raw.always_yolo, Some(true));
    assert_eq!(raw.always_fast, Some(true));
    assert_eq!(
        raw.always_thinking,
        Some(AlwaysThinking::Mode("adaptive".into()))
    );
    assert_eq!(raw.ui.splash_animation, Some(false));
    assert_eq!(raw.ui.mouse_scroll_lines, Some(5));
    assert_eq!(raw.agent.max_output_lines, Some(9000));
    assert_eq!(
        raw.agent.compaction_instructions.as_deref(),
        Some("Note plan.md")
    );
    assert_eq!(
        raw.agent.post_compaction_instructions.as_deref(),
        Some("Re-read plan.md")
    );
    assert_eq!(raw.agent.compaction_strategy.as_deref(), Some("instruct"));
    assert_eq!(
        raw.provider.default_model.as_deref(),
        Some("anthropic/claude-opus-4-6")
    );
    assert_eq!(raw.storage.max_log_files, Some(3));
    assert_eq!(raw.plugins["bash"].enabled, Some(true));
    assert_eq!(
        raw.plugins["bash"].opts["timeout_secs"],
        serde_json::json!(180)
    );
    assert_eq!(raw.plugins["websearch"].enabled, Some(false));
}

const OPTS_PROBE_PLUGIN: &str = r#"
local opts = makima.api.register_options({
    timeout_secs = { default = 120, min = 5, desc = "Timeout." },
    label = { type = "string", desc = "Label." },
})
makima.api.register_tool({
    name = "opts_probe",
    description = "returns merged opts",
    schema = { type = "object", properties = {}, additionalProperties = false },
    audiences = { "main" },
    handler = function(input, ctx)
        return (makima.json.encode({
            timeout_secs = opts.timeout_secs,
            label = opts.label,
        }))
    end
})
"#;

const UNKNOWN_OPTION_ERR: &str =
    "unknown option \"typo\" for plugins.opts_plugin (valid options: label, timeout_secs)";
const OPTION_TYPE_ERR: &str =
    "invalid value for plugins.opts_plugin.timeout_secs: expected integer";
const OPTION_MIN_ERR: &str =
    "invalid value for plugins.opts_plugin.timeout_secs: 1 is below minimum (5)";
const OPTION_DESC_ERR: &str = "option \"timeout_secs\": desc is required";
const OPTION_NO_TYPE_ERR: &str = "option \"bare\": type is required when there is no default";
const OPTION_SPEC_KEY_ERR: &str = "option \"timeout_secs\": unknown spec key \"mins\"";
const OPTION_DEFAULT_TYPE_ERR: &str =
    "option \"timeout_secs\": default 120 does not match type string";
const OPTION_DEFAULT_MIN_ERR: &str = "option \"timeout_secs\": default 1 is below min (5)";
const OPTION_MIN_ON_STRING_ERR: &str = "option \"label\": min is not allowed for type string";
const OPTION_RESERVED_ERR: &str = "option \"enabled\": reserved name";
const OPTION_TWICE_ERR: &str = "register_options: called more than once";
const UNDECLARED_OPTS_ERR: &str = "unknown options in plugins.bare_plugin: timeout_secs \
(this plugin declares no options via makima.api.register_options)";

fn probe_opts(reg: &ToolRegistry) -> serde_json::Value {
    let out = exec_tool(reg, "opts_probe", serde_json::json!({})).unwrap();
    serde_json::from_str(&out).unwrap()
}

fn json_obj(v: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
    v.as_object().expect("test opts must be an object").clone()
}

#[test_case::test_case(
    serde_json::json!({}),
    serde_json::json!(120), serde_json::Value::Null
    ; "defaults_without_user_opts"
)]
#[test_case::test_case(
    serde_json::json!({ "timeout_secs": 30, "label": "x" }),
    serde_json::json!(30), serde_json::json!("x")
    ; "user_opts_win"
)]
fn register_options_merges(
    opts: serde_json::Value,
    timeout_secs: serde_json::Value,
    label: serde_json::Value,
) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source_with_opts("opts_plugin", OPTS_PROBE_PLUGIN, json_obj(opts))
        .unwrap();

    let snap = probe_opts(&reg);
    assert_eq!(snap["timeout_secs"], timeout_secs);
    assert_eq!(snap["label"], label);
}

#[test_case::test_case(serde_json::json!({ "typo": 1 }), UNKNOWN_OPTION_ERR ; "unknown_key")]
#[test_case::test_case(serde_json::json!({ "timeout_secs": "abc" }), OPTION_TYPE_ERR ; "wrong_type")]
#[test_case::test_case(serde_json::json!({ "timeout_secs": 12.5 }), OPTION_TYPE_ERR ; "float_for_integer")]
#[test_case::test_case(serde_json::json!({ "timeout_secs": 1 }), OPTION_MIN_ERR ; "below_min")]
fn register_options_rejects_bad_user_opts(opts: serde_json::Value, expected: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .load_source_with_opts("opts_plugin", OPTS_PROBE_PLUGIN, json_obj(opts))
        .expect_err("plugin load should fail");
    assert!(err.to_string().contains(expected), "got: {err}");
}

#[test_case::test_case(
    r#"makima.api.register_options({ timeout_secs = { default = 120 } })"#,
    OPTION_DESC_ERR
    ; "missing_desc"
)]
#[test_case::test_case(
    r#"makima.api.register_options({ bare = { desc = "no type or default" } })"#,
    OPTION_NO_TYPE_ERR
    ; "missing_type_and_default"
)]
#[test_case::test_case(
    r#"makima.api.register_options({ timeout_secs = { default = 120, mins = 5, desc = "T." } })"#,
    OPTION_SPEC_KEY_ERR
    ; "unknown_spec_key"
)]
#[test_case::test_case(
    r#"makima.api.register_options({ timeout_secs = { type = "string", default = 120, desc = "T." } })"#,
    OPTION_DEFAULT_TYPE_ERR
    ; "default_contradicts_type"
)]
#[test_case::test_case(
    r#"makima.api.register_options({ timeout_secs = { default = 1, min = 5, desc = "T." } })"#,
    OPTION_DEFAULT_MIN_ERR
    ; "default_below_min"
)]
#[test_case::test_case(
    r#"makima.api.register_options({ label = { type = "string", min = 1, desc = "L." } })"#,
    OPTION_MIN_ON_STRING_ERR
    ; "min_on_string"
)]
#[test_case::test_case(
    r#"makima.api.register_options({ enabled = { default = true, desc = "E." } })"#,
    OPTION_RESERVED_ERR
    ; "reserved_enabled"
)]
#[test_case::test_case(
    r#"
    makima.api.register_options({ a = { default = 1, desc = "A." } })
    makima.api.register_options({ b = { default = 2, desc = "B." } })
    "#,
    OPTION_TWICE_ERR
    ; "called_twice"
)]
fn register_options_rejects_bad_spec(src: &str, expected: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .load_source("opts_plugin", src)
        .expect_err("plugin load should fail");
    assert!(err.to_string().contains(expected), "got: {err}");
}

#[test]
fn builtin_opts_flow_from_setup_plugins() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            "makima.setup({ plugins = { grep = { search_result_limit = 42 } } })".to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("expected Some(RawConfig)");
    host.load_builtins(&PluginsConfig::from_plugins(raw.plugins))
        .unwrap();

    let options = host.plugin_options().unwrap();
    let grep = options.get("grep").expect("grep options registered");
    let limit = grep
        .iter()
        .find(|o| o.name == "search_result_limit")
        .expect("search_result_limit declared");
    assert!(limit.default.is_some(), "declared default surfaces");
    assert!(limit.min.is_some(), "declared min surfaces");
    assert!(!limit.desc.is_empty(), "declared desc surfaces");
}

#[test_case::test_case(
    serde_json::json!({}),
    &["edit", "multiedit", "edit_lines"], &["insert_lines"]
    ; "defaults_on_insert_lines_opt_in"
)]
#[test_case::test_case(
    serde_json::json!({ "multiedit": false, "edit_lines": false, "insert_lines": true }),
    &["edit", "insert_lines"], &["multiedit", "edit_lines"]
    ; "toggles_flip_sub_tools"
)]
fn edit_sub_tools_follow_edit_opts(opts: serde_json::Value, on: &[&str], off: &[&str]) {
    let reg = fresh_registry();
    let mut host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let config = PluginsConfig {
        enabled: true,
        names: vec!["edit".to_owned()],
        opts: HashMap::from([("edit".to_owned(), json_obj(opts))]),
    };
    host.load_builtins(&config).unwrap();
    for tool in on {
        assert!(reg.get(tool).is_some(), "{tool} should be registered");
    }
    for tool in off {
        assert!(reg.get(tool).is_none(), "{tool} should not be registered");
    }
}

#[test]
fn undeclared_opts_fail_the_load() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .load_source_with_opts(
            "bare_plugin",
            "local x = 1",
            json_obj(serde_json::json!({ "timeout_secs": 30 })),
        )
        .expect_err("plugin load should fail");
    assert!(err.to_string().contains(UNDECLARED_OPTS_ERR), "got: {err}");
}

#[test]
fn opts_for_unknown_plugin_fail_load_builtins() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let mut config = PluginsConfig::from_plugins(HashMap::new());
    config.opts.insert(
        "bsah".to_owned(),
        json_obj(serde_json::json!({ "timeout_secs": 5 })),
    );
    let err = host
        .load_builtins(&config)
        .expect_err("load_builtins should fail");
    assert!(
        err.to_string()
            .contains("plugins.bsah sets options (timeout_secs)"),
        "got: {err}"
    );
}

#[test]
fn unknown_plugin_name_fails_load_builtins() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let mut config = PluginsConfig::from_plugins(HashMap::new());
    config.names.push("gerp".to_string());
    let err = host
        .load_builtins(&config)
        .expect_err("load_builtins should fail");
    assert!(
        err.to_string().contains("no bundled plugin named \"gerp\""),
        "got: {err}"
    );
}

fn websearch_config(provider: &str) -> PluginsConfig {
    PluginsConfig {
        enabled: true,
        names: vec!["websearch".to_owned()],
        opts: HashMap::from([(
            "websearch".to_owned(),
            json_obj(serde_json::json!({ "provider": provider })),
        )]),
    }
}

/// The backend the plugin talks to is invisible from Rust, so we read it off
/// the one thing it leaks: the description the model gets.
#[test_case::test_case("exa", "Exa AI" ; "default_backend")]
#[test_case::test_case("youcom", "You.com" ; "opt_in_backend")]
fn websearch_provider_option_selects_the_backend(provider: &str, expected: &str) {
    let (reg, _host) = builtins_host_with(&websearch_config(provider));
    let description = tool_description(&reg, &makima_config::AgentConfig::default(), "websearch");
    assert!(description.contains(expected), "got: {description}");
}

#[test]
fn websearch_unknown_provider_fails_the_load() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .load_builtins(&websearch_config("altavista"))
        .expect_err("unknown provider should fail");
    assert!(err.to_string().contains("unknown provider"), "got: {err}");
}

fn shadow_src() -> String {
    format!(
        r#"makima.api.register_tool({{
            name = "{SHADOWED_TOOL}",
            description = "{REPLACEMENT_DESC}",
            schema = {MINIMAL_SCHEMA},
            handler = function() return "replaced" end
        }})"#
    )
}

/// Turning a builtin off used to copy its name into `agent.disabled_tools`,
/// the name filter every request runs over the tool array, so a replacement
/// could load and still stay invisible to the model. That is why this walks
/// the whole path: init.lua, config, builtins, then the definitions a request
/// is built from.
#[test]
fn disabled_builtin_hands_its_tool_name_to_a_user_plugin() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            format!("makima.setup({{ plugins = {{ {SHADOWED_TOOL} = {{ enabled = false }} }} }})"),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("setup returns a config");
    let config = raw.into_config().unwrap();
    host.load_builtins(&config.plugins).unwrap();
    host.load_source(REPLACEMENT_PLUGIN, &shadow_src())
        .expect("a disabled builtin leaves its tool name free");

    let shadowed = tool_description(&reg, &config.agent, SHADOWED_TOOL);
    assert_eq!(shadowed, REPLACEMENT_DESC);
}

#[test]
fn enabled_builtin_still_rejects_a_shadowing_plugin() {
    let (_reg, host) = builtins_host();
    let err = host
        .load_source(REPLACEMENT_PLUGIN, &shadow_src())
        .expect_err("an enabled builtin owns its tool name");
    assert!(
        matches!(err, PluginError::NameConflict { .. }),
        "got: {err}"
    );
}

#[test]
fn disabled_plugin_opts_are_ignored_not_rejected() {
    let reg = fresh_registry();
    let mut host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let config = PluginsConfig {
        enabled: true,
        names: vec!["grep".to_owned()],
        opts: HashMap::from([(
            "bash".to_owned(),
            json_obj(serde_json::json!({ "timeout_secs": 180 })),
        )]),
    };
    host.load_builtins(&config).unwrap();
    assert!(reg.get("bash").is_none(), "bash stays disabled");
    assert!(reg.get("grep").is_some(), "enabled plugin still loads");
}

#[test_case::test_case("true", AlwaysThinking::Toggle(true) ; "bool")]
#[test_case::test_case("8192", AlwaysThinking::Budget(8192) ; "number")]
#[test_case::test_case("\"adaptive\"", AlwaysThinking::Mode("adaptive".into()) ; "string")]
fn setup_always_thinking_variants(lua_val: &str, expected: AlwaysThinking) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            format!("makima.setup({{ always_thinking = {lua_val} }})"),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("expected Some(RawConfig)");
    assert_eq!(raw.always_thinking, Some(expected));
}

#[test]
fn setup_no_tool_registration_in_init_env() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .send_run_init_lua(
            r#"makima.register_tool({
                name = "sneaky",
                description = "should fail",
                audiences = { "main" },
                handler = function() return "nope" end
            })"#
            .to_owned(),
            "test_init.lua".to_owned(),
            None,
        )
        .expect_err("register_tool should not be available in init.lua env");
    assert!(
        matches!(err, PluginError::Lua { .. }),
        "expected Lua error, got: {err}"
    );
}

#[test]
fn register_command_happy_path() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(
        "cmd_plugin",
        r#"
        makima.api.register_command({
            name = "/hello",
            description = "says hello",
            argument_hint = "[name]",
            tui_only = true,
            handler = function(opts) end,

        })
        "#,
    )
    .unwrap();

    let snapshot = command_snapshot(&host);
    assert_eq!(snapshot.commands().len(), 1);
    assert_eq!(snapshot.commands()[0].spec().name.as_ref(), "/hello");
    assert_eq!(
        snapshot.commands()[0].spec().docs.summary.as_ref(),
        "says hello"
    );
    assert_eq!(
        snapshot.commands()[0].spec().docs.argument_hint.as_deref(),
        Some("[name]")
    );
    assert!(
        snapshot.commands()[0]
            .spec()
            .required_capabilities
            .contains(makima_commands::TargetCapability::InteractiveUi)
    );
}

#[test]
fn register_command_typed_arguments_projects_schema() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "typed_commands",
        r#"
        makima.api.register_command({
            name = "/typed",
            tui_only = false,
            arguments = {
                { name = "mode", type = "enum", choices = { "fast", "safe" } },
                { name = "count", type = "integer", optional = true },
                { name = "paths", type = "directory", optional = true, variadic = true },
            },
            handler = function() end,
        })
        "#,
    )
    .unwrap();

    let snapshot = command_snapshot(&host);
    let arguments = &snapshot.commands()[0].spec().arguments;
    let makima_commands::CommandArguments::Positional(arguments) = arguments else {
        panic!("expected positional arguments");
    };
    assert_eq!(arguments.len(), 3);
    assert_eq!(arguments[0].name.as_ref(), "mode");
    assert_eq!(
        arguments[0].kind,
        makima_commands::ArgumentKind::Enum(Arc::from([Arc::from("fast"), Arc::from("safe"),]))
    );
    assert!(arguments[1].optional);
    assert!(arguments[2].variadic);
}

#[test]
fn register_command_model_argument_kind() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "model_cmd",
        r#"
        makima.api.register_command({
            name = "/usemodel",
            tui_only = false,
            arguments = {
                { name = "model", type = "model", variadic = true },
            },
            handler = function(opts)
                local values = opts.values.model
                local joined = type(values) == "table" and table.concat(values, "|") or tostring(values)
                makima.ui.flash(table.concat(opts.fargs, ",") .. "|" .. joined)
            end,
        })
        "#,
    )
    .unwrap();
    let snapshot = command_snapshot(&host);
    let makima_commands::CommandArguments::Positional(arguments) =
        &snapshot.commands()[0].spec().arguments
    else {
        panic!("expected positional arguments");
    };
    assert_eq!(arguments[0].kind, makima_commands::ArgumentKind::Model);
    assert!(arguments[0].variadic);
    let rx = host.ui_action_rx();
    let echoed = run_command(
        &host.command_registry(),
        "/usemodel openai/gpt-5 thinking=high",
        0,
        None,
    );
    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("model command handler did not run");
    assert!(
        matches!(action, makima_lua::UiAction::Flash(msg) if msg == "openai/gpt-5,thinking=high|openai/gpt-5|thinking=high")
    );
    assert_eq!(echoed.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
}

#[test]
fn model_kind_without_frontend_default_completes_empty() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "model_cmd",
        r#"
        makima.api.register_command({
            name = "/usemodel",
            tui_only = false,
            arguments = {
                { name = "model", type = "model", variadic = true },
            },
            handler = function() end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let command = registry.resolve_for(&target, "/usemodel").unwrap();
    let session = registry
        .open_completion_with_defaults(
            command,
            target.id(),
            makima_commands::CompletionProviders::default(),
            Arc::from(""),
        )
        .unwrap();
    let result = smol::block_on(session.complete(
        Arc::from("openai/gpt-5 "),
        Arc::from(""),
        1,
        Arc::from("insert"),
    ));
    assert!(
        matches!(result, makima_commands::CompletionResult::Items(ref items) if items.is_empty()),
        "{result:?}"
    );
}

#[test]
fn register_command_typed_arguments_registers_descriptor_completion_and_context() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "typed_completion",
        r#"
        makima.api.register_command({
            name = "/typed",
            tui_only = false,
            arguments = {
                { name = "mode", type = "enum", choices = { "fast", "safe" }, completion = {
                    mode = "replace",
                    items = {{ label = "fast", insertion = "fast" }, { label = "safe", insertion = "safe" }},
                } },
                { name = "count", type = "integer", optional = true, completion = {
                    get_items = function(ctx)
                        return {{ label = ctx.argument .. ":" .. ctx.type .. ":" .. ctx.values.mode, insertion = "2" }}
                    end,
                    on_cancel = function(ctx) makima.ui.flash("cancel:" .. ctx.argument) end,
                } },
            },
            handler = function() end,
        })
        "#,
    )
    .unwrap();
    let snapshot = command_snapshot(&host);
    let makima_commands::CommandArguments::Positional(arguments) =
        &snapshot.commands()[0].spec().arguments
    else {
        panic!("expected positional arguments");
    };
    assert_eq!(
        arguments[0].completion,
        makima_commands::CompletionPolicy::Replace
    );
    assert_eq!(
        arguments[1].completion,
        makima_commands::CompletionPolicy::Replace
    );

    let handle = host.event_handle();
    let items = handle
        .collect_command_argument_items(
            makima_lua::CommandArgumentContext {
                command: Arc::from("/typed"),
                plugin: Arc::from("typed_completion"),
                args: "fast ".into(),
                arg: "".into(),
                index: 1,
                mode: "build".into(),
                session: 1,
                generation: 1,
                command_generation: host
                    .event_handle()
                    .command_generation_for_test("typed_completion", "/typed"),
                argument_name: Some(Arc::from("count")),
                argument_kind: Some("integer".into()),
                preceding_arguments: Arc::from([makima_commands::ParsedArgument {
                    name: Arc::from("mode"),
                    values: Arc::from([makima_commands::ArgumentValue::Enum(Arc::from("fast"))]),
                    variadic: false,
                }]),
            },
            makima_agent::CancelToken::none(),
        )
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .unwrap();
    assert_eq!(items[0].label, "count:integer:fast");

    let flashes = host.ui_action_rx();
    handle.command_argument_lifecycle(
        makima_lua::CommandArgumentContext {
            command: Arc::from("/typed"),
            plugin: Arc::from("typed_completion"),
            args: "fast ".into(),
            arg: "".into(),
            index: 1,
            mode: "build".into(),
            session: 1,
            generation: 1,
            command_generation: host
                .event_handle()
                .command_generation_for_test("typed_completion", "/typed"),
            argument_name: Some(Arc::from("count")),
            argument_kind: Some("integer".into()),
            preceding_arguments: Arc::from([makima_commands::ParsedArgument {
                name: Arc::from("mode"),
                values: Arc::from([makima_commands::ArgumentValue::Enum(Arc::from("fast"))]),
                variadic: false,
            }]),
        },
        makima_lua::CommandArgumentLifecycle::Cancel,
        None,
        makima_agent::CancelToken::none(),
    );
    assert!(matches!(
        flashes.recv_timeout(HANG_GUARD).unwrap(),
        makima_lua::UiAction::Flash(message) if message == "cancel:count"
    ));
}

#[test_case::test_case("nargs = 1", "use typed descriptors in 'arguments'"; "nargs")]
#[test_case::test_case("completion = function() end", "set 'completion' on each typed descriptor in 'arguments'"; "completion")]
#[test_case::test_case("argument_completion = function() end", "set 'completion' on each typed descriptor in 'arguments'"; "argument_completion")]
#[test_case::test_case("completions = {}", "set 'completion' on each typed descriptor in 'arguments'"; "completions")]
fn register_command_removed_fields_include_migration_hint(field: &str, expected: &str) {
    let host = PluginHost::new(fresh_registry()).unwrap();
    let error = host
        .load_source(
            "typed_commands",
            &format!(
                r#"makima.api.register_command({{
                    name = "/typed", tui_only = false, {field},
                    arguments = {{{{ name = "value", type = "string" }}}},
                    handler = function() end,
                }})"#
            ),
        )
        .expect_err("expected removed field rejection");
    let error = error.to_string();
    assert!(error.contains("unsupported field"), "{error}");
    assert!(error.contains(expected), "{error}");
}

#[test_case::test_case("{ name = 'value', type = 'string', typo = true }", "unknown argument field 'typo'"; "unknown_scalar_field")]
#[test_case::test_case("{ name = 'value', type = 'model', choices = { 'x' } }", "unknown argument field 'choices'"; "choices_on_model")]
#[test_case::test_case("{ name = 'value', type = 'bogus' }", "argument 'type' must be string, integer, enum, file, directory, or model"; "unknown_type")]
#[test_case::test_case("{ name = 'value', type = 'string', choices = { 'x' } }", "unknown argument field 'choices'"; "choices_on_scalar")]
#[test_case::test_case("{ name = 'value', type = 'enum', choices = { 'x' }, typo = true }", "unknown argument field 'typo'"; "unknown_enum_field")]
#[test_case::test_case("{ name = 'value', type = 'enum', choices = { 'x', 'x' } }", "non-empty array of strings"; "duplicate_enum_choice")]
#[test_case::test_case("{ name = 'value', type = 'string', completion = { items = {}, typo = true } }", "unknown completion field 'typo'"; "unknown_completion_field")]
fn register_command_rejects_unknown_typed_argument_fields(descriptor: &str, expected: &str) {
    let host = PluginHost::new(fresh_registry()).unwrap();
    let error = host
        .load_source(
            "typed_commands",
            &format!(
                r#"makima.api.register_command({{
                    name = "/typed", tui_only = false,
                    arguments = {{ {descriptor} }},
                    handler = function() end,
                }})"#
            ),
        )
        .expect_err("expected unknown field rejection");
    assert!(error.to_string().contains(expected), "{error}");
}

#[test]
fn command_completion_static_dynamic_and_lifecycle_hooks() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "completion_plugin",
        r#"
        makima.api.register_command({
            name = "/deploy",
            tui_only = false,
            arguments = {
                {
                    name = "value",
                    type = "string",
                    completion = {
                        get_items = function(ctx)
                            return { { label = ctx.arg .. ":dynamic", insertion = "staging" } }
                        end,
                        on_highlight = function(ctx, item)
                            makima.ui.flash("highlight:" .. ctx.session .. ":" .. ctx.generation .. ":" .. item.insertion)
                        end,
                        on_accept = function(_, item) makima.ui.flash("accept:" .. item.insertion) end,
                        on_cancel = function(ctx) makima.ui.flash("cancel:" .. ctx.command) end,
                    },
                },
            },
            handler = function() end,
        })
        makima.api.register_command({
            name = "/static",
            tui_only = false,
            arguments = {
                {
                    name = "value",
                    type = "string",
                    completion = { items = { { label = "prod", insertion = "production" } } },
                },
            },
            handler = function() end,
        })
        "#,
    )
    .unwrap();
    let handle = host.event_handle();
    let context = makima_lua::CommandArgumentContext {
        command: Arc::from("/deploy"),
        plugin: Arc::from("completion_plugin"),
        args: "sta".into(),
        arg: "sta".into(),
        index: 0,
        mode: "build".into(),
        session: 4,
        generation: 6,
        command_generation: host
            .event_handle()
            .command_generation_for_test("completion_plugin", "/deploy"),
        argument_name: None,
        argument_kind: None,
        preceding_arguments: Arc::from([]),
    };
    let items = handle
        .collect_command_argument_items(context.clone(), makima_agent::CancelToken::none())
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .unwrap();
    assert_eq!(items[0].insertion, "staging");

    let item = items[0].clone();
    let flashes = host.ui_action_rx();
    let mut messages = Vec::new();
    for (event, item) in [
        (
            makima_lua::CommandArgumentLifecycle::Highlight,
            Some(item.clone()),
        ),
        (makima_lua::CommandArgumentLifecycle::Accept, Some(item)),
        (makima_lua::CommandArgumentLifecycle::Cancel, None),
    ] {
        handle.command_argument_lifecycle(
            context.clone(),
            event,
            item,
            makima_agent::CancelToken::none(),
        );
        match flashes.recv_timeout(HANG_GUARD).unwrap() {
            makima_lua::UiAction::Flash(message) => messages.push(message),
            _ => panic!("expected flash"),
        }
    }
    assert_eq!(
        messages,
        ["highlight:4:6:staging", "accept:staging", "cancel:/deploy"]
    );

    let static_items = handle
        .collect_command_argument_items(
            makima_lua::CommandArgumentContext {
                command: Arc::from("/static"),
                plugin: Arc::from("completion_plugin"),
                args: String::new(),
                arg: String::new(),
                index: 0,
                mode: "build".into(),
                session: 8,
                generation: 1,
                command_generation: host
                    .event_handle()
                    .command_generation_for_test("completion_plugin", "/static"),
                argument_name: None,
                argument_kind: None,
                preceding_arguments: Arc::from([]),
            },
            makima_agent::CancelToken::none(),
        )
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .unwrap();
    assert_eq!(static_items[0].insertion, "production");
}

#[test]
fn dropping_command_completion_session_runs_lua_cancel_hook() {
    const CANCEL_FLASH: &str = "cancelled:/deploy";
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "completion_drop_plugin",
        r#"
        makima.api.register_command({
            name = "/deploy",
            tui_only = false,
            arguments = { { name = "value", type = "string", completion = {
                get_items = function() return {{ label = "stage", insertion = "staging" }} end,
                on_cancel = function(ctx) makima.ui.flash("cancelled:" .. ctx.command) end,
            } } },
            handler = function() end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let command = registry.resolve_for(&target, "/deploy").unwrap();
    let session = registry.open_completion(command, target.id()).unwrap();
    let result =
        smol::block_on(session.complete(Arc::from("sta"), Arc::from("sta"), 0, Arc::from("build")));
    assert!(matches!(
        result,
        makima_commands::CompletionResult::Items(_)
    ));
    let flashes = host.ui_action_rx();

    drop(session);

    assert!(matches!(
        flashes.recv_timeout(HANG_GUARD).unwrap(),
        makima_lua::UiAction::Flash(message) if message == CANCEL_FLASH
    ));
}

#[test]
fn reloaded_command_does_not_receive_old_completion_cancel() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "completion_reload_plugin",
        r#"
        makima.api.register_command({
            name = "/deploy",
            tui_only = false,
            arguments = {{ name = "value", type = "string", completion = { items = {{ label = "stage", insertion = "staging" }} } }},
            handler = function() end,
        })
        "#,
    )
    .unwrap();

    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let command = registry.resolve_for(&target, "/deploy").unwrap();
    let session = registry.open_completion(command, target.id()).unwrap();
    assert!(matches!(
        smol::block_on(
            session.complete(Arc::from("sta"), Arc::from("sta"), 0, Arc::from("build"),)
        ),
        makima_commands::CompletionResult::Items(_)
    ));
    let flashes = host.ui_action_rx();

    host.load_source(
        "completion_reload_plugin",
        r#"
        makima.api.register_command({
            name = "/deploy",
            tui_only = false,
            arguments = {{ name = "value", type = "string", completion = {
                items = {{ label = "stage", insertion = "staging" }},
                on_cancel = function() makima.ui.flash("new-generation") end,
            }}},
            handler = function() end,
        })
        "#,
    )
    .unwrap();

    drop(session);
    assert!(flashes.try_recv().is_err());
}

#[test]
fn command_completion_timeout_returns_empty_and_keeps_host_live() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "slow_completion",
        r#"
        makima.api.register_command({
            name = "/slow",
            tui_only = false,
            arguments = { { name = "value", type = "string", optional = true, completion = {
                get_items = function()
                    while true do end
                end,
            } } },
            handler = function() makima.ui.flash("recovered") end,
        })
        "#,
    )
    .unwrap();
    let handle = host.event_handle();
    let items = handle
        .collect_command_argument_items(
            makima_lua::CommandArgumentContext {
                command: Arc::from("/slow"),
                plugin: Arc::from("slow_completion"),
                args: String::new(),
                arg: String::new(),
                index: 0,
                mode: "build".into(),
                session: 1,
                generation: 1,
                command_generation: host
                    .event_handle()
                    .command_generation_for_test("slow_completion", "/slow"),
                argument_name: None,
                argument_kind: None,
                preceding_arguments: Arc::from([]),
            },
            makima_agent::CancelToken::none(),
        )
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .expect("completion timeout did not reply");
    assert!(items.is_empty());

    let flashes = host.ui_action_rx();
    run_command(&host.command_registry(), "/slow", 0, None)
        .recv_timeout(HANG_GUARD)
        .expect("timed-out completion stopped the Lua host")
        .expect("command handler should succeed");
    assert!(matches!(
        flashes.recv_timeout(HANG_GUARD),
        Ok(makima_lua::UiAction::Flash(message)) if message == "recovered"
    ));
}

#[test]
fn omitted_arguments_publish_empty_typed_schema() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "empty_arguments",
        r#"makima.api.register_command({ name = "/test", tui_only = false, handler = function() end })"#,
    )
    .unwrap();

    assert!(matches!(
        &command_snapshot(&host).commands()[0].spec().arguments,
        makima_commands::CommandArguments::Positional(arguments) if arguments.is_empty()
    ));
}

#[test]
fn required_raw_arguments_reject_empty_dispatch() {
    let registry = fresh_registry();
    let host = PluginHost::new(Arc::clone(&registry)).unwrap();
    host.load_source(
        "required_raw",
        r#"makima.api.register_command({ name = "/required", tui_only = false, arguments = { raw = true, required = true }, handler = function() end })"#,
    )
    .unwrap();
    let commands = host.command_registry();
    let target = commands.bind_target(
        makima_commands::TargetCapabilities::NONE,
        Arc::new(FakeCommandHost),
    );

    let actions = host.ui_action_rx();

    let outcome = smol::block_on(commands.dispatch_input(&target, "/required".into()));

    assert!(matches!(
        outcome,
        makima_commands::InputDispatch::Dispatched(makima_commands::CommandOutcome::Failed(
            makima_commands::CommandError::TypedArguments {
                error: makima_commands::ArgumentParseError::MissingRaw,
                ..
            }
        ))
    ));
    assert!(matches!(
        actions.try_recv(),
        Err(flume::TryRecvError::Empty)
    ));
}

#[test_case::test_case("a  b c", "a  b c|nil|nil" ; "raw_text_preserves_whitespace")]
#[test_case::test_case("", "|nil|nil" ; "empty_args")]
fn command_handler_receives_raw_args_without_typed_fields(args: &str, expected_flash: &str) {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/echo",
            tui_only = false,
            arguments = { raw = true },
            handler = function(opts)
                makima.ui.flash(opts.args .. "|" .. tostring(opts.fargs) .. "|" .. tostring(opts.values))
            end,
        })
        "#,
    )
    .unwrap();
    let rx = host.ui_action_rx();
    let echoed = run_command(&host.command_registry(), &format!("/echo {args}"), 0, None);

    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("command handler did not run");
    assert!(matches!(action, makima_lua::UiAction::Flash(msg) if msg == expected_flash));
    assert_eq!(echoed.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
}

const COPY_COMMAND_PLUGIN: &str = r#"
    makima.api.register_command({
        name = "/copy",
        tui_only = false,
        arguments = {
            { name = "source", type = "file" },
            { name = "destination", type = "directory" },
            { name = "policy", type = "enum", choices = { "overwrite", "skip" }, optional = true },
        },
        handler = function(opts)
            local policy = opts.values.policy
            if type(policy) == "table" then
                policy = table.concat(policy, ",")
            end
            makima.ui.flash(opts.values.source .. "|" .. opts.values.destination .. "|" .. (policy or ""))
        end,
    })
    "#;

#[test]
fn typed_copy_command_dispatches_through_registry_and_decodes_values() {
    let tool_registry = fresh_registry();
    let host = PluginHost::new(Arc::clone(&tool_registry)).unwrap();
    host.load_source("copy", COPY_COMMAND_PLUGIN).unwrap();
    let command_registry = host.command_registry();
    let target = command_registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let actions = host.ui_action_rx();

    let outcome = smol::block_on(
        command_registry.dispatch_input(&target, "/copy src/main.rs build overwrite".into()),
    );

    assert!(matches!(
        outcome,
        makima_commands::InputDispatch::Dispatched(makima_commands::CommandOutcome::Completed)
    ));
    assert!(matches!(
        actions
            .recv_timeout(HANG_GUARD)
            .expect("copy command handler did not run"),
        makima_lua::UiAction::Flash(message)
            if message == "src/main.rs|build|overwrite"
    ));
}

const COPY_DESTINATION_PLUGIN: &str = r#"
    makima.api.register_command({
        name = "/copy",
        tui_only = false,
        arguments = {
            { name = "source", type = "file" },
            { name = "destination", type = "directory", completion = {
                mode = "replace",
                get_items = function(ctx)
                    return { { label = ctx.values.source .. ":override", insertion = "override" } }
                end,
            } },
            { name = "policy", type = "enum", choices = { "overwrite", "skip" }, optional = true },
        },
        handler = function(opts)
            makima.ui.flash("ran")
        end,
    })
    "#;

#[test]
fn copy_destination_override_provider_sees_preceding_value() {
    let tool_registry = fresh_registry();
    let host = PluginHost::new(Arc::clone(&tool_registry)).unwrap();
    host.load_source("copy", COPY_DESTINATION_PLUGIN).unwrap();
    let command_registry = host.command_registry();
    let target = command_registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );

    let command = command_registry
        .resolve_for(&target, "/copy")
        .expect("copy command registered");
    let session = command_registry
        .open_completion_with_defaults(
            command,
            target.id(),
            makima_commands::CompletionProviders::default(),
            Arc::from("/tmp"),
        )
        .unwrap();
    let result = smol::block_on(session.complete_input(makima_commands::CompletionInput {
        arguments: Arc::from("src/main.rs dest"),
        argument: Arc::from("dest"),
        argument_index: 1,
        argument_range: Some(14..18),
        mode: Arc::from("default"),
    }));
    let makima_commands::CompletionResult::Items(items) = result else {
        panic!("expected completion items");
    };
    let items: Vec<_> = items
        .into_iter()
        .map(|candidate| candidate.item().insertion.to_string())
        .collect();
    assert!(
        items.iter().any(|insertion| insertion == "override"),
        "destination override provider must expose items; got {items:?}"
    );
    assert!(
        items.iter().all(|insertion| !insertion.starts_with('/')),
        "replace policy must not extend with directory defaults; got {items:?}"
    );
}

#[test_case::test_case("/copy src/main.rs build reject" ; "invalid_enum")]
#[test_case::test_case("/copy src/main.rs" ; "missing_destination")]
fn invalid_typed_copy_input_does_not_execute(input: &str) {
    let tool_registry = fresh_registry();
    let host = PluginHost::new(Arc::clone(&tool_registry)).unwrap();
    host.load_source("copy", COPY_COMMAND_PLUGIN).unwrap();
    let command_registry = host.command_registry();
    let target = command_registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let actions = host.ui_action_rx();

    let outcome = smol::block_on(command_registry.dispatch_input(&target, input.into()));

    assert!(matches!(
        outcome,
        makima_commands::InputDispatch::Dispatched(makima_commands::CommandOutcome::Failed(
            makima_commands::CommandError::TypedArguments { .. }
        ))
    ));
    assert!(matches!(
        actions.try_recv(),
        Err(flume::TryRecvError::Empty)
    ));
}

const RUN_COMMAND_NO_ACTION: &str = "run_command did not reach the frontend runner";
const RUN_COMMAND_EVENT: &str = "RunCommandProbe";

/// An autocmd asks for `/cd ~/src` and flashes the `ok, err` pair the
/// frontend's runner gives back. A callback outside any command runs at depth
/// 0 and asks for depth 1, so a chain of aliases keeps counting toward the cap.
#[test_case::test_case(Ok(()), "true|nil" ; "dispatched")]
#[test_case::test_case(Err("unknown command".into()), "nil|unknown command" ; "rejected")]
fn run_command_goes_to_the_frontend_runner(reply: Result<(), String>, expected_flash: &str) {
    let host = PluginHost::new(fresh_registry()).unwrap();
    let (runs_tx, runs) = flume::unbounded();
    let manager = common::install_command_root(
        &host,
        Arc::new(move |cmdline, depth, _| {
            runs_tx.send((cmdline, depth)).unwrap();
            let reply = reply.clone();
            Box::pin(async move { reply })
        }),
    );
    host.load_source(
        "p",
        &format!(
            r#"
            makima.api.create_autocmd("{RUN_COMMAND_EVENT}", {{ callback = function(_, ctx)
                local ok, err = makima.api.run_command(ctx, "  //cd ~/src  ")
                makima.ui.flash(tostring(ok) .. "|" .. tostring(err))
            end }})
            "#
        ),
    )
    .unwrap();
    let rx = host.ui_action_rx();
    host.event_handle()
        .fire_agent_autocmd(RUN_COMMAND_EVENT, manager.root().unwrap(), json!({}));

    let (cmdline, depth) = runs.recv_timeout(HANG_GUARD).expect(RUN_COMMAND_NO_ACTION);
    assert_eq!((cmdline.as_str(), depth), ("/cd ~/src", 1));
    let action = rx.recv_timeout(HANG_GUARD).expect(RUN_COMMAND_NO_ACTION);
    assert!(matches!(action, makima_lua::UiAction::Flash(msg) if msg == expected_flash));
}

/// `/go` nests `makima.api.run_command(ctx, "/bogus")` from inside a real command
/// invocation (dispatched through the registry, so the handler runs with an
/// invocation context): the nested dispatch rejects the unknown command
/// without touching the UI.
#[test]
fn nested_run_command_strips_extra_leading_slashes() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/target",
            tui_only = false,
            arguments = { raw = true, required = true },
            handler = function(opts)
                makima.ui.flash("target|" .. opts.args)
            end,
        })
        makima.api.register_command({
            name = "/go",
            tui_only = false,
            handler = function(_, ctx)
                local ok, err = makima.api.run_command(ctx, "  //target value  ")
                makima.ui.flash(tostring(ok) .. "|" .. tostring(err))
            end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let rx = host.ui_action_rx();

    smol::block_on(registry.dispatch_input(&target, "/go".into()));

    let messages: Vec<String> = (0..2)
        .map(|_| {
            let action = rx
                .recv_timeout(HANG_GUARD)
                .expect("nested run_command did not finish");
            let makima_lua::UiAction::Flash(message) = action else {
                panic!("nested run_command emitted an unexpected UI action");
            };
            message
        })
        .collect();
    assert!(messages.iter().any(|message| message == "target|value"));
    assert!(messages.iter().any(|message| message == "true|nil"));
}

#[test]
fn nested_run_command_reports_recursion_limit() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/cycle",
            tui_only = false,
            handler = function(_, ctx)
                local ok, err = makima.api.run_command(ctx, "/cycle")
                if not ok then
                    makima.ui.flash(err)
                end
            end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let rx = host.ui_action_rx();

    smol::block_on(registry.dispatch_input(&target, "/cycle".into()));

    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("recursive run_command did not report an error");
    assert!(
        matches!(action, makima_lua::UiAction::Flash(msg) if msg == "maximum command recursion depth exceeded")
    );
}

#[test]
fn nested_run_command_rejects_unknown_command() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/go",
            tui_only = false,
            handler = function(_, ctx)
                local ok, err = makima.api.run_command(ctx, "/bogus")
                makima.ui.flash(tostring(ok) .. "|" .. tostring(err))
            end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let rx = host.ui_action_rx();

    smol::block_on(registry.dispatch_input(&target, "/go".into()));

    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("nested run_command did not flash its result");
    assert!(matches!(action, makima_lua::UiAction::Flash(msg) if msg == "nil|unknown command"));
}
#[test_case::test_case(
    r#"makima.api.register_command({ name = "", handler = function() end })"#,
    "non-empty" ; "empty_name"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, description = "no handler" })"#,
    "handler" ; "missing_handler"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, nargs = -1, handler = function() end })"#,
    "unsupported field 'nargs'" ; "negative_nargs"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, nargs = 2, handler = function() end })"#,
    "unsupported field 'nargs'" ; "nargs_two"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, nargs = "!", handler = function() end })"#,
    "unsupported field 'nargs'" ; "unknown_string_nargs"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", handler = function() end })"#,
    "tui_only" ; "missing_tui_only"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = "yes", handler = function() end })"#,
    "tui_only" ; "invalid_tui_only"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", argument_hint = true, handler = function() end })"#,
    "argument_hint" ; "invalid_argument_hint"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { [2] = { name = "value", type = "string" } }, handler = function() end })"#,
    "array of argument tables" ; "sparse_arguments"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { { name = "mode", type = "enum", choices = { [1] = "fast", extra = "safe" } } }, handler = function() end })"#,
    "array of strings" ; "keyed_enum_choices"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { { name = "value", type = "string" } }, argument_completion = { [2] = {} }, handler = function() end })"#,
    "unsupported field 'argument_completion'" ; "sparse_argument_completion"
)]
#[test_case::test_case(
    r#"makima.api.register_command({ name = "/test", tui_only = false, arguments = { { name = "value", type = "string", completion = { items = {} } } }, argument_completion = { {} }, handler = function() end })"#,
    "unsupported field 'argument_completion'" ; "completion_sources_conflict"
)]
fn register_command_validation_rejects(src: &str, expected_err: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let err = host
        .load_source("bad_cmd", src)
        .expect_err("expected validation error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(err.to_string().contains(expected_err), "got: {err}");
}

#[test]
fn failed_command_reregistration_preserves_previous_generation() {
    let registry = fresh_registry();
    let host = PluginHost::new(Arc::clone(&registry)).unwrap();
    host.load_source(
        "stable_cmd",
        r#"
        makima.api.register_command({
            name = "/stable",
            tui_only = false,
            handler = function() makima.ui.flash("stable") end,
        })
        local ok = pcall(makima.api.register_command, {
            name = "/stable",
            tui_only = false,
            arguments = {
                { name = "value", type = "string", completion = {
                    get_items = function() return {} end,
                    on_accept = true,
                } },
            },
            handler = function() makima.ui.flash("replacement") end,
        })
        assert(not ok)
        "#,
    )
    .unwrap();
    let commands = host.command_registry();
    let target = commands.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(FakeCommandHost),
    );
    let actions = host.ui_action_rx();

    smol::block_on(commands.dispatch_input(&target, "/stable".into()));

    assert!(matches!(
        actions.recv_timeout(HANG_GUARD).unwrap(),
        makima_lua::UiAction::Flash(message) if message == "stable"
    ));
}

#[test]
fn reload_replaces_commands() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(
        "reload_cmd",
        r#"makima.api.register_command({ name = "/v1", tui_only = false, handler = function() end })"#,
    )
    .unwrap();

    host.load_source(
        "reload_cmd",
        r#"makima.api.register_command({ name = "/v2", tui_only = false, handler = function() end })"#,
    )
    .unwrap();
    let snapshot = command_snapshot(&host);
    assert_eq!(snapshot.commands().len(), 1);
    assert_eq!(snapshot.commands()[0].spec().name.as_ref(), "/v2");
}

#[test]
fn unload_clears_commands() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(
        "cmd_only",
        r#"makima.api.register_command({ name = "/bye", tui_only = false, handler = function() end })"#,
    )
    .unwrap();
    assert_eq!(command_snapshot(&host).commands().len(), 1);

    host.unload("cmd_only").unwrap();
    assert!(command_snapshot(&host).commands().is_empty());
}

#[test]
fn sessions_plugin_registers_commands() {
    let (_reg, host) = builtins_host();
    let snapshot = command_snapshot(&host);
    let names: Vec<&str> = snapshot
        .commands()
        .iter()
        .map(|c| c.spec().name.as_ref())
        .collect();
    assert!(
        names.contains(&"/sessions"),
        "missing /sessions in {names:?}"
    );
    assert!(names.contains(&"/rename"), "missing /rename in {names:?}");
}

#[test]
fn job_callback_finishes_after_handler_returns_nil() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "job_after_return",
            description = "on_exit finishes after handler returns nil",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                makima.fn.jobstart("true", {{
                    on_exit = function(_, code)
                        ctx:finish("exit=" .. tostring(code))
                    end,
                }})
                return nil
            end
        }})"#,
    );
    host.load_source("job_after_return", &src).unwrap();
    let out = exec_tool(&reg, "job_after_return", serde_json::json!({})).unwrap();
    assert_eq!(out, "exit=0");
}

#[test]
fn ctx_set_deadline_times_out() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "deadline_test",
            description = "uses ctx:set_deadline",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                ctx:set_deadline(2)
                makima.fn.jobstart("sleep 30", {{
                    on_exit = function(_, _) ctx:finish("should-not-reach") end,
                }})
                return nil
            end
        }})"#,
    );
    host.load_source("deadline_test", &src).unwrap();
    let err = exec_tool(&reg, "deadline_test", serde_json::json!({})).unwrap_err();
    assert!(err.contains(TIMED_OUT_SUBSTR), "got: {err}");
}

#[test]
fn ctx_set_deadline_twice_errors() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "deadline_twice",
            description = "calls set_deadline twice",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                ctx:set_deadline(5)
                ctx:set_deadline(5)
            end
        }})"#,
    );
    host.load_source("deadline_twice", &src).unwrap();
    let err = exec_tool(&reg, "deadline_twice", serde_json::json!({})).unwrap_err();
    assert!(err.contains(DEADLINE_ALREADY_SET_ERR), "got: {err}");
}

/// Generous: every wait below ends on an event, never on the clock, so only
/// an already failing test pays this. Some waits also cover booting a host
/// with every builtin loaded, which a starved CI box can stretch past 30s.
const CANCEL_TEST_TIMEOUT: Duration = Duration::from_secs(120);
const CANCEL_POLL_INTERVAL: Duration = Duration::from_millis(10);

fn poll_until<T>(what: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = std::time::Instant::now() + CANCEL_TEST_TIMEOUT;
    loop {
        if let Some(got) = check() {
            return got;
        }
        assert!(std::time::Instant::now() < deadline, "{what}");
        std::thread::sleep(CANCEL_POLL_INTERVAL);
    }
}

const PARKED_DEADLINE_REPLY: &str = "partial: timeout";
const PARKED_DEADLINE_PLUGIN: &str = r#"
makima.api.register_tool({
    name = "parked_deadline",
    description = "parks past its deadline, finishing from its cancel hook",
    schema = { type = "object", properties = {}, additionalProperties = false },
    audiences = { "main" },
    handler = function(input, ctx)
        ctx:set_deadline(1)
        makima.async.on_cancel(function(reason)
            ctx:finish({ llm_output = "partial: " .. reason, is_error = true })
        end)
        makima.fn.jobwait(makima.fn.jobstart("sleep 30"))
        return "unreachable"
    end,
})
"#;

/// A handler parked in an await runs no Lua when its deadline lapses, so the
/// host is what ends it, by raising inside the await. Its cancel hooks still
/// get that last slice, and the reply they finish with beats the generic
/// timeout error. The handler that already returned nil takes a different
/// road out, unit tested in `runtime.rs`.
#[test]
fn parked_handler_reports_its_hook_finish_reply_on_deadline() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source("parked_deadline_plugin", PARKED_DEADLINE_PLUGIN)
        .unwrap();

    let result = exec_tool(&reg, "parked_deadline", json!({}));

    assert_eq!(result, Err(PARKED_DEADLINE_REPLY.to_owned()));
    drop(host);
}

const BASH_CANCEL_ID: &str = "bash-cancel-1";
/// Mirrors the cancelled marker in `plugins/lib/makima/partial.lua`, split
/// around the elapsed time.
const BASH_PARTIAL_MARKER_HEAD: &str = "[cancelled by user after ";
const BASH_PARTIAL_MARKER_TAIL: &str = ", output above is partial]";
/// Assembled by printf so the probe never appears in the command header.
const BASH_PARTIAL_PROBE: &str = "XY";
const BASH_PARTIAL_CMD: &str = "printf '%s%s\\n' X Y && sleep 30";

/// The marker carries how long the tool ran, so only its edges and a duration
/// in between are fixed.
fn assert_partial_marker(marker: &str) {
    let elapsed = marker
        .strip_prefix(BASH_PARTIAL_MARKER_HEAD)
        .and_then(|rest| rest.strip_suffix(BASH_PARTIAL_MARKER_TAIL))
        .unwrap_or_else(|| panic!("unexpected marker: {marker}"));
    assert!(
        elapsed.ends_with('s')
            && elapsed
                .chars()
                .all(|c| c.is_ascii_digit() || "dhms".contains(c)),
        "unexpected elapsed time in marker: {marker}"
    );
}

/// Esc mid-stream on a real bash run: the lines printed so far come back as
/// an error reply ending in the marker, not a bare "cancelled".
#[test]
fn cancelled_bash_keeps_streamed_output_as_partial() {
    let (tx, events) = flume::unbounded();
    let event_tx = makima_agent::EventSender::new(tx);
    let (trigger, token) = makima_agent::CancelToken::new();
    let (result_tx, result_rx) = flume::bounded(1);
    std::thread::spawn(move || {
        let (reg, host) = builtins_host();
        let session = test_session(&host);
        let mut ctx = makima_agent::tools::test_support::stub_ctx_with_session(
            &makima_agent::AgentMode::Build,
            Some(&event_tx),
            Some(BASH_CANCEL_ID),
            session.read().session_id(),
        );
        ctx.cancel = token;
        // The rtk probe costs up to two 2s job waits before the command even
        // starts: pointless here, and a flake risk under load.
        ctx.config.rtk = false;
        let input = json!({ "command": BASH_PARTIAL_CMD });
        result_tx
            .send(exec_with_ctx(&reg, "bash", input, &ctx))
            .ok();
        drop(host);
    });

    let buf = poll_until("bash must publish its live buf", || {
        if let Ok(result) = result_rx.try_recv() {
            panic!("bash settled before publishing its live buf: {result:?}");
        }
        recv_live_buf(&events, BASH_CANCEL_ID)
    });
    poll_until("bash output never reached the live buf", || {
        buf.take().text().contains(BASH_PARTIAL_PROBE).then_some(())
    });

    trigger.cancel();

    let err = result_rx
        .recv_timeout(CANCEL_TEST_TIMEOUT)
        .expect("cancelled bash must settle")
        .expect_err("a partial reply is an error reply");
    let marker = err
        .strip_prefix(&format!("{BASH_PARTIAL_PROBE}\n"))
        .expect("streamed output precedes the marker");
    assert_partial_marker(marker);
}

const BACKGROUND_CALL_ID: &str = "bash-background-1";
const BACKGROUND_PROBE_COMMAND: &str = "printf '%s%s\\n' X Y";
const BACKGROUND_PROBE_OUTPUT: &str = "XY";
const BACKGROUND_SLEEP_COMMAND: &str = "sleep 2; printf '%s%s\\n' X Y";

fn background_bash_ctx(
    host: &PluginHost,
    command: &str,
) -> (
    ToolContext,
    Arc<CallScope>,
    SessionMailbox,
    makima_agent::session::coordinator::SessionCoordinatorHandle,
) {
    let session = test_session(host);
    let session_id = session.read().session_id();
    let mailbox = SessionMailbox::open(session_id).unwrap();
    let mut ctx = makima_agent::tools::test_support::stub_ctx_with_session(
        &AgentMode::Build,
        None,
        Some(BACKGROUND_CALL_ID),
        session_id,
    );
    ctx.config.rtk = false;
    let scope = Arc::new(CallScope::new(
        BACKGROUND_CALL_ID.into(),
        Arc::from("bash"),
        command.into(),
        Some(session_id),
        None,
        &CancelToken::none(),
        None,
    ));
    ctx.call = Some(Arc::clone(&scope));
    mailbox.register_call(Arc::clone(&scope));
    (ctx, scope, mailbox, session)
}

#[test]
fn bash_background_moves_the_call_and_still_returns_its_output() {
    let (reg, host) = builtins_host();
    let (ctx, scope, _mailbox, _session) = background_bash_ctx(&host, BACKGROUND_PROBE_COMMAND);
    let output = exec_with_ctx(
        &reg,
        "bash",
        json!({ "command": BACKGROUND_PROBE_COMMAND, "background": true }),
        &ctx,
    )
    .unwrap();

    assert_eq!(output, BACKGROUND_PROBE_OUTPUT);
    assert!(scope.is_moved(), "the call must move to the background");
}

#[test]
fn task_stop_stops_a_moved_call_by_its_id() {
    let (reg, host) = builtins_host();
    let (mut ctx, scope, mailbox, _session) = background_bash_ctx(&host, "sleep 30");
    let (_invocation_cancel, cancel) = CancelToken::new();
    ctx.cancel = cancel;
    let config = common::effective_config(&ctx);
    common::bind_parked_root(&host, &reg, &mut ctx, config, Default::default());
    mailbox.move_latest().unwrap();
    assert!(scope.is_moved());

    let output = exec_with_ctx(
        &reg,
        "task_stop",
        json!({ "task_id": BACKGROUND_CALL_ID }),
        &ctx,
    )
    .unwrap();

    let reply: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(reply["ok"], true);
    assert!(scope.cancel().is_cancelled(), "stop must fire the call");
}

#[test]
fn bash_background_on_timeout_moves_the_call_instead_of_killing_it() {
    let mut config = PluginsConfig::from_plugins(HashMap::new());
    config.opts.insert(
        "bash".to_owned(),
        json_obj(json!({ "background_on_timeout": true })),
    );
    let (reg, host) = builtins_host_with(&config);
    let (ctx, scope, mailbox, _session) = background_bash_ctx(&host, BACKGROUND_SLEEP_COMMAND);
    let reg = Arc::clone(&reg);
    let (tx, rx) = flume::bounded(1);
    let worker = std::thread::spawn(move || {
        let input = json!({ "command": BACKGROUND_SLEEP_COMMAND, "timeout": 1 });
        let _ = tx.send(exec_with_ctx(&reg, "bash", input, &ctx));
    });

    poll_until("the timed-out call must move", || {
        mailbox
            .background_calls()
            .iter()
            .any(|call| call.moved)
            .then_some(())
    });

    let output = rx
        .recv_timeout(HANG_GUARD)
        .expect("timed-out bash must settle")
        .unwrap();
    worker.join().unwrap();
    assert_eq!(output, BACKGROUND_PROBE_OUTPUT);
    assert!(scope.is_moved());
}

/// A run that finishes on its own carries no marker: the elapsed time only
/// belongs on a reply the user cut.
#[test]
fn completed_bash_reports_plain_output() {
    let (reg, host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    let output =
        exec_with_ctx(&reg, "bash", json!({ "command": BASH_PROBE_COMMAND }), &ctx).unwrap();
    assert_eq!(output, BASH_PARTIAL_PROBE);
}

#[test]
fn restore_tool_async_ordering_and_delivery() {
    let (_reg, host) = builtins_host();

    let input = serde_json::json!({"command": "echo ok", "timeout": 1});

    let handle = host.event_handle();
    let (tx, rx) = flume::unbounded();
    let event_tx = makima_agent::EventSender::new(tx);

    let bash_item = |id: &str| makima_lua::RestoreItem {
        state_target: None,
        tool: Arc::from("bash"),
        tool_use_id: id.to_owned(),
        output: "tool bash timed out after 1s".to_owned(),
        input: input.clone(),
        is_error: true,
        tool_output_lines: ToolOutputLines::default(),
        theme_gen: None,
        clicks: Vec::new(),
        state: None,
    };
    let unknown_item = makima_lua::RestoreItem {
        state_target: None,
        tool: Arc::from("definitely_not_a_tool"),
        tool_use_id: "unknown_id".to_owned(),
        output: "ignored".to_owned(),
        input: serde_json::json!({}),
        is_error: false,
        tool_output_lines: ToolOutputLines::default(),
        theme_gen: None,
        clicks: Vec::new(),
        state: None,
    };

    handle.request_restore(unknown_item, event_tx.clone());
    handle.request_restore(bash_item("a"), event_tx.clone());
    handle.request_restore(bash_item("b"), event_tx.clone());

    handle.wait_restore_complete_for_test();

    let snapshots: Vec<makima_agent::Envelope> = rx.drain().collect();

    let tool_ids: Vec<&str> = snapshots
        .iter()
        .filter_map(|env| match &env.event {
            makima_agent::AgentEvent::ToolSnapshot { id, .. } => Some(id.as_str()),
            _ => None,
        })
        .collect();

    assert!(
        !tool_ids.contains(&"unknown_id"),
        "unknown tool should emit no snapshots"
    );
    assert!(
        tool_ids.contains(&"a"),
        "known tool 'a' should emit snapshot"
    );
    assert!(
        tool_ids.contains(&"b"),
        "known tool 'b' should emit snapshot"
    );
}

#[test_case::test_case(
    "write",
    serde_json::json!({"path": "/tmp/x.md", "content": "alpha\nbeta"}),
    "wrote 10 bytes to /tmp/x.md",
    &["alpha", "beta"]
    ; "write_tool_restores_file_content"
)]
#[test_case::test_case(
    "memory",
    serde_json::json!({"command": "write", "path": "n.md", "content": "gamma"}),
    "wrote n.md (1 lines)",
    &["gamma"]
    ; "memory_write_restores_saved_content"
)]
fn restore_rebuilds_body_from_input_content(
    tool: &str,
    input: serde_json::Value,
    summary: &str,
    expected: &[&str],
) {
    let (_reg, host) = builtins_host();
    let handle = host.event_handle();
    let (tx, rx) = flume::unbounded();

    handle.request_restore(
        makima_lua::RestoreItem {
            state_target: None,
            tool: Arc::from(tool),
            tool_use_id: "restore_id".to_owned(),
            output: summary.to_owned(),
            input,
            is_error: false,
            tool_output_lines: ToolOutputLines::default(),
            theme_gen: None,
            clicks: vec![0],
            state: None,
        },
        makima_agent::EventSender::new(tx),
    );
    handle.wait_restore_complete_for_test();

    let mut text = String::new();
    for env in rx.drain() {
        if let makima_agent::AgentEvent::ToolSnapshot { snapshot, .. } = env.event {
            for line in snapshot.lines.iter() {
                for span in &line.spans {
                    text.push_str(&span.text);
                }
            }
        }
    }

    for needle in expected {
        assert!(
            text.contains(needle),
            "restored body missing '{needle}', got: {text}"
        );
    }
    assert!(
        !text.contains(summary),
        "restored body should show content, not the summary: {text}"
    );
}

#[cfg_attr(not(windows), test_case::test_case("auto", "bash", "echo Ready", "echo $(echo Ready)"; "bash"))]
#[cfg_attr(windows, test_case::test_case("cmd", "cmd", "echo Ready", "if 1==1 echo Ready"; "cmd"))]
#[cfg_attr(windows, test_case::test_case("powershell", "powershell", "Write-Output Ready", "Write-Output Ready; exit 0"; "powershell"))]
fn configured_shell_is_used_when_builtins_load(
    setting: &str,
    shell: &str,
    simple: &str,
    complex: &str,
) {
    let reg = fresh_registry();
    let mut host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let raw = host
        .send_run_init_lua(
            format!("makima.setup({{ agent = {{ shell = '{setting}' }} }})"),
            "test_init.lua".to_owned(),
            None,
        )
        .unwrap()
        .expect("setup returns a config");
    let config = raw.into_config().unwrap();
    host.load_configured_builtins(&config).unwrap();

    let description = tool_description(&reg, &config.agent, "bash");
    assert!(
        description.starts_with(&format!("Execute a {shell} command.")),
        "{description}"
    );

    let entry = reg.get("bash").expect("bash registered");
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.config.rtk = false;
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    assert!(ctx.answers.is_none());

    let native_windows_shell = shell != "bash";
    let (head, _) = simple.split_once(' ').unwrap();
    let allow_head = if native_windows_shell {
        head.to_ascii_uppercase()
    } else {
        head.to_owned()
    };
    let allow_simple = format!("{allow_head} *");
    let deny_simple = format!("{allow_head} {SHELL_PROBE_OUTPUT}");
    let other_arg_case = format!("{allow_head} {}", SHELL_PROBE_OUTPUT.to_ascii_lowercase());
    let mut cases = vec![
        (simple, None, None, false, false, false),
        (
            simple,
            Some(allow_simple.as_str()),
            None,
            false,
            false,
            true,
        ),
        (
            simple,
            Some("*"),
            Some(deny_simple.as_str()),
            false,
            false,
            false,
        ),
        (
            simple,
            Some("*"),
            Some(other_arg_case.as_str()),
            false,
            false,
            true,
        ),
        (simple, None, Some(deny_simple.as_str()), false, true, false),
        (complex, Some(complex), None, true, false, false),
        (complex, None, None, true, true, true),
    ];
    const ALIAS: &str = "echo Ready";
    const BARE_TARGET: &str = "WRITE-OUTPUT *";
    const QUALIFIED_TARGET: &str = r"Microsoft.PowerShell.Utility\Write-Output Ready";
    if shell == "powershell" {
        cases.extend([
            (ALIAS, Some(ALIAS), None, false, false, true),
            (ALIAS, Some(ALIAS), Some(BARE_TARGET), false, false, false),
            (
                ALIAS,
                Some(ALIAS),
                Some(QUALIFIED_TARGET),
                false,
                false,
                false,
            ),
            (ALIAS, None, Some(QUALIFIED_TARGET), false, true, false),
            (ALIAS, Some(QUALIFIED_TARGET), None, false, false, false),
        ]);
    }
    for (command, allow, deny, force_prompt, yolo, runs) in cases {
        let input = json!({ "command": command });
        let inv = entry.tool.parse(&input).expect("parse failed");
        let scopes = smol::block_on(inv.permission_scopes(None)).expect("permission scopes");
        assert_eq!(scopes.force_prompt, force_prompt, "{command}");
        assert_eq!(scopes.scopes, [command]);

        assert_eq!(scopes.ignore_command_head_case, native_windows_shell);

        let rules = [(allow, Effect::Allow), (deny, Effect::Deny)]
            .into_iter()
            .filter_map(|(pattern, effect)| {
                pattern.map(|pattern| PermissionRule {
                    tool: ToolKey::native("bash"),
                    scope: Some(pattern.to_owned()),
                    effect,
                })
            })
            .collect();
        ctx.permissions = Arc::new(PermissionManager::new(
            PermissionsConfig {
                rules,
                yolo,
                ..Default::default()
            },
            ctx.cwd.clone(),
            ProjectConfig::for_project(&ctx.cwd),
            Arc::default(),
        ));
        let done = smol::block_on(tool_dispatch::run(
            SHELL_PROBE_ID.to_owned(),
            "bash",
            &input,
            &ctx,
            CallOrigin::Model,
        ));
        let output = done.output.as_text();
        assert_eq!(done.is_error, !runs, "{command}: {output}");
        if runs {
            assert_eq!(output.trim(), SHELL_PROBE_OUTPUT);
        } else {
            assert!(output.contains(PERMISSION_DENIED_PREFIX), "{output}");
            assert!(output.contains(command), "{output}");
        }
    }

    if shell == "powershell" {
        let session = test_session(&host);
        smol::block_on(session.set_option("bash.auto_mode", "enabled")).unwrap();
        ctx.session_id = Some(SessionRef::from(session.read().session_id()));
        ctx.permissions = Arc::new(PermissionManager::new(
            PermissionsConfig {
                rules: vec![PermissionRule {
                    tool: ToolKey::native("bash"),
                    scope: Some(QUALIFIED_TARGET.to_owned()),
                    effect: Effect::Deny,
                }],
                yolo: true,
                ..Default::default()
            },
            ctx.cwd.clone(),
            ProjectConfig::for_project(&ctx.cwd),
            Arc::default(),
        ));
        let done = smol::block_on(tool_dispatch::run(
            SHELL_PROBE_ID.to_owned(),
            "bash",
            &json!({ "command": ALIAS }),
            &ctx,
            CallOrigin::Model,
        ));
        let output = done.output.as_text();
        assert!(done.is_error, "{output}");
        assert!(output.contains(PERMISSION_DENIED_PREFIX), "{output}");
        assert!(output.contains(ALIAS), "{output}");
        smol::block_on(session.close()).unwrap();
    }
}

/// Guards the stale-cancelled-handle bug: `permission_scopes` must call
/// the plugin callback and return parsed scopes, not fall back to raw JSON.
/// A leaked `{"command":...}` scope would break allow rules.
#[test_case::test_case("git status" ; "parseable command")]
#[test_case::test_case("echo 'unterminated" ; "unparseable command")]
fn bash_permission_scopes_never_falls_back_to_json(command: &str) {
    let (reg, host) = builtins_host();
    let session = test_session(&host);

    let input = serde_json::json!({ "command": command });
    let entry = reg.get("bash").expect("bash registered");
    let inv = entry.tool.parse(&input).expect("parse failed");
    let session_ref = SessionRef::from(session.read().session_id());
    let scopes = smol::block_on(inv.permission_scopes(Some(&session_ref)))
        .expect("permission_scopes returned None (would fall back to raw JSON)");

    assert!(
        !scopes.scopes.iter().any(|s| s.contains("\"command\"")),
        "fell back to raw JSON scope: {:?}",
        scopes.scopes
    );
    smol::block_on(session.close()).unwrap();
}

#[test]
fn bash_auto_mode_skips_outer_permission_gate_for_its_session() {
    let (reg, host) = builtins_host();
    let session = test_session(&host);
    smol::block_on(session.set_option("bash.auto_mode", "enabled")).unwrap();
    let entry = reg.get("bash").expect("bash registered");
    let inv = entry
        .tool
        .parse(&serde_json::json!({ "command": "rm -rf target" }))
        .expect("parse failed");
    let session_ref = SessionRef::from(session.read().session_id());

    assert!(smol::block_on(inv.permission_scopes(Some(&session_ref))).is_none());
    smol::block_on(session.close()).unwrap();
}

/// Every command in a chain needs its own scope, otherwise one allow rule
/// covers commands nobody approved. The redirect case is the one that used to
/// slip: tree-sitter hangs a trailing `2>&1` off the whole chain, so the chain
/// arrived as a single scope starting with `cd `, and a `cd *` rule took it.
#[test_case::test_case(
    "cd /tmp && cargo check 2>&1 | tail -3",
    &["cd /tmp", "cargo check 2>&1", "tail -3"]
    ; "chain_with_redirect_and_pipe"
)]
#[test_case::test_case(
    "ls\n# a note\npwd",
    &["ls", "pwd"]
    ; "comments_are_not_scopes"
)]
#[test_case::test_case(
    "if [ -f x ]; then rm x; fi",
    &["if [ -f x ]; then rm x; fi"]
    ; "block_stays_one_scope"
)]
#[test_case::test_case(
    "cd /tmp && > log",
    &["cd /tmp", "> log"]
    ; "bodiless_redirect_is_its_own_scope"
)]
fn bash_permission_scopes_split_per_command(command: &str, expected: &[&str]) {
    let (reg, _host) = builtins_host();

    let input = serde_json::json!({ "command": command });
    let entry = reg.get("bash").expect("bash registered");
    let inv = entry.tool.parse(&input).expect("parse failed");
    let scopes =
        smol::block_on(inv.permission_scopes(None)).expect("permission_scopes returned None");

    assert!(!scopes.force_prompt, "command: {command}");
    assert_eq!(scopes.scopes, expected, "command: {command}");
}

fn exec_tool_with_perms(
    perms: makima_lua::PluginPermissions,
    src: &str,
    tool: &str,
    input: serde_json::Value,
) -> Result<String, String> {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source_with_permissions("perm_test", src, perms)
        .unwrap();
    exec_tool(&reg, tool, input)
}

fn perm_tool_src(name: &str, handler_body: &str) -> String {
    format!(
        r#"makima.api.register_tool({{
            name = "{name}",
            description = "d",
            schema = {{ type = "object", properties = {{}}, additionalProperties = false }},
            handler = function(input, ctx)
                {handler_body}
            end,
        }})"#
    )
}

#[test_case::test_case(
    "read_deny",
    r#"local ok, err = pcall(function() makima.fs.read("/etc/hostname") end)
                return tostring(err)"#,
    "fs_read"
    ; "fs_read_denied"
)]
#[test_case::test_case(
    "write_deny",
    r#"local ok, err = pcall(function() makima.fs.write("/tmp/test", "x") end)
                return tostring(err)"#,
    "fs_write"
    ; "fs_write_denied"
)]
#[test_case::test_case(
    "run_deny",
    r#"local ok, err = pcall(function() makima.fn.jobstart("echo hi") end)
                return tostring(err)"#,
    "run"
    ; "run_denied"
)]
fn denied_permission_blocks_api(tool_name: &str, handler_body: &str, expected_perm: &str) {
    let src = perm_tool_src(tool_name, handler_body);
    let result = exec_tool_with_perms(
        makima_lua::PluginPermissions::denied(),
        &src,
        tool_name,
        serde_json::json!({}),
    )
    .unwrap();
    assert!(result.contains(PERMISSION_DENIED_MSG), "got: {result}");
    assert!(result.contains(expected_perm), "got: {result}");
}

#[test]
fn user_plugin_with_fs_read_can_read_but_not_write() {
    let src = perm_tool_src(
        "rw_test",
        r#"local read_ok = pcall(function() makima.fs.read("/dev/null") end)
                local write_ok = pcall(function() makima.fs.write("/tmp/test", "x") end)
                return "read=" .. tostring(read_ok) .. ",write=" .. tostring(write_ok)"#,
    );
    let mut perms = makima_lua::PluginPermissions::denied();
    perms.set(makima_lua::Permission::FsRead, true);
    let result = exec_tool_with_perms(perms, &src, "rw_test", serde_json::json!({})).unwrap();
    assert!(result.contains("read=true"), "got: {result}");
    assert!(result.contains("write=false"), "got: {result}");
}

#[test]
fn builtin_plugin_has_all_permissions() {
    let src = perm_tool_src(
        "trusted_test",
        r#"local cwd_ok = pcall(function() makima.uv.cwd() end)
                local env_ok = pcall(function() makima.env.state_dir() end)
                return "cwd=" .. tostring(cwd_ok) .. ",env=" .. tostring(env_ok)"#,
    );
    let result = exec_tool_with_perms(
        makima_lua::PluginPermissions::trusted(),
        &src,
        "trusted_test",
        serde_json::json!({}),
    )
    .unwrap();
    assert!(result.contains("cwd=true"), "got: {result}");
    assert!(result.contains("env=true"), "got: {result}");
}

#[test]
fn env_permission_guards_uv_and_env() {
    let src = perm_tool_src(
        "env_guard_test",
        r#"local cwd_ok = pcall(function() makima.uv.cwd() end)
                local home_ok = pcall(function() makima.uv.os_homedir() end)
                local env_ok = pcall(function() makima.env.state_dir() end)
                local exec_ok = pcall(function() makima.fn.executable("ls") end)
                return "cwd=" .. tostring(cwd_ok) .. ",home=" .. tostring(home_ok) .. ",env=" .. tostring(env_ok) .. ",exec=" .. tostring(exec_ok)"#,
    );
    let result = exec_tool_with_perms(
        makima_lua::PluginPermissions::denied(),
        &src,
        "env_guard_test",
        serde_json::json!({}),
    )
    .unwrap();
    assert!(result.contains("cwd=false"), "got: {result}");
    assert!(result.contains("home=false"), "got: {result}");
    assert!(result.contains("env=false"), "got: {result}");
    assert!(result.contains("exec=false"), "got: {result}");
}

const MUTABLE_PATH_CALLBACK_ERROR: &str = "mutable path rejected";
const MUTABLE_PATH_CALLBACK_INVALID_RESULT: &str =
    "mutable_path callback must return a string or nil";
const PATH_FIELD_SCHEMA: &str = r#"{
    type = "object",
    properties = { path = { type = "string" } },
    required = { "path" },
}"#;

#[test_case::test_case(STRING_FIELD_SCHEMA, "nonexistent" ; "missing_field")]
#[test_case::test_case(NON_STRING_FIELD_SCHEMA, "count" ; "non_string_field")]
fn mutable_path_invalid_rejected(schema: &str, scope_field: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "bad_mpath",
            description = "test",
            schema = {schema},
            mutable_path = "{scope_field}",
            handler = function() return "" end
        }})"#,
    );
    let err = host
        .load_source("bad_mpath_plugin", &src)
        .expect_err("expected error for invalid mutable_path");

    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(
        err.to_string().contains("mutable_path")
            && err.to_string().contains(INVALID_PERMISSION_SCOPE_ERR),
        "got: {err}"
    );
}

#[test]
fn mutable_path_returns_path_from_input() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = format!(
        r#"makima.api.register_tool({{
            name = "mp_read",
            description = "test",
            schema = {PATH_FIELD_SCHEMA},
            mutable_path = "path",
            handler = function() return "" end
        }})"#,
    );
    host.load_source("mp_read_plugin", &src).unwrap();

    let entry = reg.get("mp_read").expect("tool not registered");
    let inv = entry
        .tool
        .parse(&serde_json::json!({ "path": "/tmp/foo.txt" }))
        .expect("parse failed");
    let ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    assert_eq!(
        smol::block_on(inv.mutable_path(&ctx)),
        Ok(Some(PathBuf::from("/tmp/foo.txt")))
    );
}

#[test_case::test_case("return nil", None; "explicit_nil")]
#[test_case::test_case("return input.path", None; "path")]
#[test_case::test_case("error('mutable path rejected')", Some(MUTABLE_PATH_CALLBACK_ERROR); "callback_error")]
#[test_case::test_case("return false", Some(MUTABLE_PATH_CALLBACK_INVALID_RESULT); "boolean")]
#[test_case::test_case("return 42", Some(MUTABLE_PATH_CALLBACK_INVALID_RESULT); "number")]
#[test_case::test_case("return {}", Some(MUTABLE_PATH_CALLBACK_INVALID_RESULT); "table")]
fn mutable_path_callback_failure_prevents_tool_side_effects(callback: &str, error: Option<&str>) {
    const TOOL: &str = "mutable_callback";
    const PROBE: &str = "mutable_probe";
    const PATH: &str = "/tmp/mutable-callback.txt";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(
        TOOL,
        &format!(
            r#"
local calls, headers, starts, permissions, handlers = 0, 0, 0, 0, 0
makima.api.register_tool({{
    name = "{TOOL}", description = "mutable callback probe", schema = {PATH_FIELD_SCHEMA},
    mutable_path = function(input)
        calls += 1
        {callback}
    end,
    header = function() headers += 1; return "header" end,
    start = function() starts += 1 end,
    permission_scopes = function() permissions += 1; return nil end,
    handler = function() handlers += 1; return "executed" end,
}})
makima.api.register_tool({{
    name = "{PROBE}", description = "read counters", schema = {{ type = "object", properties = {{}} }},
    handler = function()
        return makima.json.encode({{ calls, headers, starts, permissions, handlers }})
    end,
}})
"#
        ),
    )
    .unwrap();
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.registry = Arc::clone(&reg);
    ctx.tool_use_id = Some(TOOL.into());
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &reg,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    let done = smol::block_on(tool_dispatch::run(
        TOOL.into(),
        TOOL,
        &json!({ "path": PATH }),
        &ctx,
        CallOrigin::Nested,
    ));
    assert_eq!(done.is_error, error.is_some(), "{}", done.output.as_text());
    if let Some(error) = error {
        assert!(
            done.output.as_text().contains(error),
            "{}",
            done.output.as_text()
        );
    }
    let counters = common::exec_tool(&reg, &ctx, PROBE, json!({})).unwrap();
    assert_eq!(
        counters,
        if error.is_some() {
            json!([1, 0, 0, 0, 0])
        } else {
            json!([1, 1, 1, 1, 1])
        }
    );
}

#[test_case::test_case("return nil", false; "nil_is_cached")]
#[test_case::test_case("return input.path", false; "path_is_cached")]
#[test_case::test_case("error('mutable path rejected')", true; "error_is_cached")]
fn mutable_path_callback_result_is_cached(callback: &str, fails: bool) {
    const TOOL: &str = "cached_mutable";
    const PATH: &str = "/tmp/cached-mutable.txt";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(
        TOOL,
        &format!(
            r#"
local calls = 0
makima.api.register_tool({{
    name = "{TOOL}", description = "cached mutable path", schema = {PATH_FIELD_SCHEMA},
    mutable_path = function(input)
        calls += 1
        assert(calls == 1, "callback evaluated twice")
        {callback}
    end,
    handler = function() return tostring(calls) end,
}})
"#
        ),
    )
    .unwrap();
    let invocation = reg
        .get(TOOL)
        .unwrap()
        .tool
        .parse(&json!({ "path": PATH }))
        .unwrap();
    let ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    let first = smol::block_on(invocation.mutable_path(&ctx));
    assert_eq!(first.is_err(), fails);
    assert_eq!(smol::block_on(invocation.mutable_path(&ctx)), first);
    assert_eq!(
        common::exec_tool_text(&reg, &ctx, TOOL, json!({ "path": PATH })).unwrap(),
        "1"
    );
}

#[test]
fn mutable_path_unloaded_callback_is_an_error() {
    const TOOL: &str = "unloaded_mutable";
    const EXPECTED: &str = "mutable_path callback is unavailable";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(
        TOOL,
        &format!(
            r#"
makima.api.register_tool({{
    name = "{TOOL}", description = "unloaded callback", schema = {{ type = "object", properties = {{}} }},
    mutable_path = function() return nil end,
    handler = function() return "must not execute" end,
}})
"#
        ),
    )
    .unwrap();
    let invocation = reg.get(TOOL).unwrap().tool.parse(&json!({})).unwrap();
    host.unload(TOOL).unwrap();
    let ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    assert_eq!(
        smol::block_on(invocation.mutable_path(&ctx)),
        Err(EXPECTED.into())
    );
}

#[test_case::test_case(false; "direct")]
#[test_case::test_case(true; "nested_lua_call_tool")]
fn mutable_path_callback_dispatch_can_yield(nested: bool) {
    const TOOL: &str = "yielding_mutable";
    const WRAPPER: &str = "yielding_wrapper";
    const PATH: &str = "/tmp/yielding-mutable.txt";
    const REPLY: &str = "computed path executed";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(
        TOOL,
        &format!(
            r#"
makima.api.register_tool({{
    name = "{TOOL}", description = "computed path", schema = {PATH_FIELD_SCHEMA},
    mutable_path = function(input) return input.path end,
    handler = function() return "{REPLY}" end,
}})
makima.api.register_tool({{
    name = "{WRAPPER}", description = "nested call", schema = {PATH_FIELD_SCHEMA},
    handler = function(input, ctx)
        local result, err = makima.agent.call_tool(ctx, "{TOOL}", input)
        assert(result, err)
        return result
    end,
}})
"#
        ),
    )
    .unwrap();
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &reg,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    let name = if nested { WRAPPER } else { TOOL };
    let result = smol::block_on(common::bounded(tool_dispatch::run(
        name.into(),
        name,
        &json!({ "path": PATH }),
        &ctx,
        CallOrigin::Nested,
    )));
    assert!(!result.is_error, "{}", result.output.as_text());
    assert_eq!(result.output.as_text(), REPLY);
}

#[test]
fn mutable_path_reloaded_callback_rejects_retained_generation() {
    const TOOL: &str = "generation_mutable";
    const EXPECTED: &str = "tool binding changed: generation_mutable";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let source = format!(
        r#"
makima.api.register_tool({{
    name = "{TOOL}", description = "generation callback", schema = {{ type = "object", properties = {{}} }},
    mutable_path = function() error("replacement callback must not execute") end,
    handler = function() return "must not execute" end,
}})
"#
    );
    host.load_source(TOOL, &source).unwrap();
    let invocation = reg.get(TOOL).unwrap().tool.parse(&json!({})).unwrap();
    host.load_source(TOOL, &source).unwrap();
    let ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    assert_eq!(
        smol::block_on(invocation.mutable_path(&ctx)),
        Err(EXPECTED.into())
    );
}

#[test_case::test_case("makima.keymap.set('n', '<C-y>', function() end)"; "keymap")]
#[test_case::test_case("makima.api.create_autocmd('User', { callback = function() end })"; "autocmd")]
#[test_case::test_case("makima.api.set_slot('mutable.escape', function() end)"; "slot")]
fn mutable_path_callback_cannot_register_trusted_entrypoints(registration: &str) {
    const TOOL: &str = "authority_mutable";
    const PROBE: &str = "authority_mutable_probe";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(
        TOOL,
        &format!(
            r#"
local called, rejected = false, false
makima.api.register_tool({{
    name = "{TOOL}", description = "restricted callback", schema = {{ type = "object", properties = {{}} }},
    mutable_path = function()
        local ok, value, err = pcall(function() return {registration} end)
        local diagnostic = ok and err or value
        assert(diagnostic == {expected:?}, tostring(diagnostic))
        rejected = true
        return nil
    end,
    handler = function() called = true; return "ok" end,
}})
makima.api.register_tool({{
    name = "{PROBE}", description = "authority result", schema = {{ type = "object", properties = {{}} }},
    handler = function() return makima.json.encode({{ called, rejected }}) end,
}})
"#,
            expected = makima_lua::agent_errors::AgentApiError::DelegatedRegistration.message()
        ),
    )
    .unwrap();
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &reg,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    let done = smol::block_on(common::bounded(tool_dispatch::run(
        TOOL.into(),
        TOOL,
        &json!({}),
        &ctx,
        CallOrigin::Nested,
    )));
    assert!(!done.is_error, "{}", done.output.as_text());
    assert_eq!(
        common::exec_tool(&reg, &ctx, PROBE, json!({})).unwrap(),
        json!([true, true])
    );
}

#[test]
fn registration_rejects_fs_write_without_mutable_path() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();

    let src = r#"makima.api.register_tool({
        name = "bad_write_tool",
        description = "test write tool without mutable_path",
        schema = {
            type = "object",
            properties = { path = { type = "string" } }
        },
        permission = "fs_write",
        permission_scopes = "path",
        handler = function() return "" end
    })"#;
    let err = host
        .load_source("bad_write_plugin", src)
        .expect_err("expected error for fs_write without mutable_path");
    assert!(
        err.to_string()
            .contains("declares permission 'fs_write' but no 'mutable_path'"),
        "got: {err}"
    );
}

#[test]
fn pure_functions_not_guarded() {
    let src = perm_tool_src(
        "pure_test",
        r#"local dirname_ok = pcall(function() makima.fs.dirname("/foo/bar") end)
                local basename_ok = pcall(function() makima.fs.basename("/foo/bar") end)
                local json_ok = pcall(function() makima.json.encode({a=1}) end)
                return "dirname=" .. tostring(dirname_ok) .. ",basename=" .. tostring(basename_ok) .. ",json=" .. tostring(json_ok)"#,
    );
    let result = exec_tool_with_perms(
        makima_lua::PluginPermissions::denied(),
        &src,
        "pure_test",
        serde_json::json!({}),
    )
    .unwrap();
    assert!(result.contains("dirname=true"), "got: {result}");
    assert!(result.contains("basename=true"), "got: {result}");
    assert!(result.contains("json=true"), "got: {result}");
}

#[test]
fn runaway_allocation_hits_memory_limit_instead_of_oom() {
    const LIMITED: &str = "limited";
    let src = r#"
        local ok, err = pcall(function()
            local t = {}
            local chunk = string.rep("x", 1024 * 1024)
            while true do
                t[#t + 1] = chunk .. tostring(#t)
            end
        end)
        if ok then error("expected allocation to fail under the memory limit") end
        if not string.find(tostring(err), "memory") then
            error("expected an out-of-memory error, got: " .. tostring(err))
        end
    "#;
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source(LIMITED, src)
        .expect("plugin should hit the memory limit and recover, not crash the process");
}

#[test]
fn start_hook_publishes_live_buf_for_tool_use_id() {
    let (reg, _host) = start_hook_fixture();
    let rx = run_start(&reg, "st_tool", serde_json::json!({"code": "line1\nline2"}));
    let body = recv_live_buf(&rx, START_TOOL_USE_ID).expect("start must publish a LiveToolBuf");
    let text = body.take().text();
    assert!(text.contains("line1"), "preview must render input: {text}");
}

#[test]
fn start_hook_error_does_not_fail_tool() {
    let (reg, _host) = start_hook_fixture();
    let _rx = run_start(&reg, "st_boom", serde_json::json!({"code": "x"}));
    let out = exec_tool(&reg, "st_boom", serde_json::json!({"code": "x"})).expect("handler ok");
    assert_eq!(out, "handled");
}

#[test]
fn start_skipped_for_tool_without_start_fn() {
    let (reg, _host) = start_hook_fixture();
    let rx = run_start(&reg, "st_plain", serde_json::json!({"code": "x"}));
    assert!(
        recv_live_buf(&rx, START_TOOL_USE_ID).is_none(),
        "no start fn must mean no preview"
    );
}

/// `start` runs before permission checks, so its ctx can read and preview
/// but dispatch/finish/deadline must come back as `(nil, err)`.
#[test]
fn start_ctx_capabilities() {
    let (reg, _host) = start_hook_fixture();
    let rx = run_start(&reg, "st_probe", serde_json::json!({"code": "x"}));
    let body = recv_live_buf(&rx, START_TOOL_USE_ID).expect("probe publishes a buf");
    let text = body.take().text();
    assert_eq!(
        text,
        "call_tool_err finish_err deadline_err config_ok cancelled_ok workflow_ok audience_ok tol_ok",
        "start ctx capability matrix mismatch"
    );
}

const START_TOOL_USE_ID: &str = "start-tu-1";

fn start_hook_fixture() -> (Arc<ToolRegistry>, PluginHost) {
    let src = format!(
        r#"
local function preview(input, ctx)
    local buf = makima.ui.buf()
    buf:set_lines({{ input.code }})
    ctx:live_buf(buf)
end
makima.api.register_tool({{
    name = "st_tool",
    description = "test",
    schema = {CODE_SCHEMA},
    start = preview,
    handler = function(input, ctx) return "handled" end,
}})
makima.api.register_tool({{
    name = "st_boom",
    description = "test",
    schema = {CODE_SCHEMA},
    start = function(input, ctx) error("boom") end,
    handler = function(input, ctx) return "handled" end,
}})
makima.api.register_tool({{
    name = "st_plain",
    description = "test",
    schema = {CODE_SCHEMA},
    handler = function(input, ctx) return "handled" end,
}})
makima.api.register_tool({{
    name = "st_probe",
    description = "test",
    schema = {CODE_SCHEMA},
    start = function(input, ctx)
        local parts = {{}}
        local function pair_err(v, e)
            return v == nil and type(e) == "string"
        end
        parts[1] = pair_err(makima.agent.call_tool(ctx, "st_plain", {{ code = "x" }})) and "call_tool_err"
            or "call_tool_ok"
        parts[2] = pair_err(ctx:finish("x")) and "finish_err" or "finish_ok"
        parts[3] = pair_err(ctx:set_deadline(5)) and "deadline_err" or "deadline_ok"
        parts[4] = type(ctx:config()) == "table" and "config_ok" or "config_bad"
        parts[5] = ctx:cancelled() == false and "cancelled_ok" or "cancelled_bad"
        parts[6] = type(ctx:workflow()) == "boolean" and "workflow_ok" or "workflow_bad"
        parts[7] = type(ctx:audience()) == "string" and "audience_ok" or "audience_bad"
        parts[8] = type(ctx:tool_output_lines()) == "table" and "tol_ok" or "tol_bad"
        local buf = makima.ui.buf()
        buf:set_lines({{ table.concat(parts, " ") }})
        ctx:live_buf(buf)
    end,
    handler = function(input, ctx) return "handled" end,
}})
"#
    );
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source("start_hooks", &src).unwrap();
    (reg, host)
}

fn recv_live_buf(
    rx: &flume::Receiver<makima_agent::Envelope>,
    id: &str,
) -> Option<Arc<makima_agent::SharedBuf>> {
    rx.drain().find_map(|env| match env.event {
        makima_agent::AgentEvent::LiveToolBuf { id: got, body } if got == id => Some(body),
        _ => None,
    })
}

#[test]
fn start_annotation_timeout_happy_path() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "sa_to",
            description = "test",
            schema = {TIMEOUT_SCHEMA},
            start_annotation = {{ field = "timeout", kind = "timeout" }},
            handler = function(input, ctx) return "" end
        }})"#,
    );
    host.load_source("sa_to_plugin", &src).unwrap();
    let entry = reg.get("sa_to").expect("tool not registered");
    let inv = entry
        .tool
        .parse(&serde_json::json!({"timeout": 90}))
        .expect("parse failed");
    assert_eq!(inv.start_annotation(), Some(timeout_annotation(90)));
}
/// `start` is awaited to completion, so the returned receiver already holds
/// everything the hook emitted.
fn run_start(
    reg: &ToolRegistry,
    name: &str,
    input: serde_json::Value,
) -> flume::Receiver<makima_agent::Envelope> {
    run_start_in_mode(reg, name, input, &makima_agent::AgentMode::Build)
}

fn run_start_in_mode(
    reg: &ToolRegistry,
    name: &str,
    input: serde_json::Value,
    mode: &makima_agent::AgentMode,
) -> flume::Receiver<makima_agent::Envelope> {
    let (tx, rx) = flume::unbounded::<makima_agent::Envelope>();
    let event_tx = makima_agent::EventSender::new(tx);
    let ctx = makima_agent::tools::test_support::stub_ctx_with(
        mode,
        Some(&event_tx),
        Some(START_TOOL_USE_ID),
    );
    let inv = reg
        .get(name)
        .unwrap_or_else(|| panic!("tool {name} not registered"))
        .tool
        .parse(&input)
        .expect("parse failed");
    smol::block_on(inv.start(&ctx));
    rx
}

#[test]
fn start_annotation_count_happy_path() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "sa_ct",
            description = "test",
            schema = {ARRAY_SCHEMA},
            start_annotation = "edits",
            handler = function(input, ctx) return "" end
        }})"#,
    );
    host.load_source("sa_ct_plugin", &src).unwrap();
    let entry = reg.get("sa_ct").expect("tool not registered");
    let inv = entry
        .tool
        .parse(&serde_json::json!({"edits": [1, 2, 3]}))
        .expect("parse failed");
    assert_eq!(inv.start_annotation(), Some("3 edits".to_owned()));
}

#[test_case::test_case(START_ANNOTATION_COUNT_NON_ARRAY_SRC, STRING_NAME_SCHEMA, "not in schema properties or not type 'array'" ; "start_annotation_count_non_array")]
fn registration_with_schema_rejects(fields: &str, schema: &str, expected_err: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            {fields},
            schema = {schema},
            handler = function(input, ctx) return "" end
        }})"#,
    );
    let err = host
        .load_source("schema_val_test", &src)
        .expect_err("expected validation error");
    assert!(matches!(err, PluginError::Lua { .. }));
    assert!(err.to_string().contains(expected_err), "got: {err}");
}

#[test]
fn interpreter_on_output_streams_lines() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "interp_stream",
            description = "streams interpreter output",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local lines = {{}}
                local result, err = makima.interpreter.run("print('a')\nprint('b')", {{
                    timeout = 10,
                    max_memory_mb = 50,
                    on_output = function(line)
                        table.insert(lines, line)
                    end,
                }})
                if err then return "err: " .. err end
                return table.concat(lines, "|") .. ";stdout=" .. (result.stdout or "")
            end
        }})"#,
    );
    host.load_source("interp_stream_plugin", &src).unwrap();
    let out = exec_tool(&reg, "interp_stream", serde_json::json!({})).unwrap();
    assert_eq!(out, "a|b;stdout=a\nb");
}

fn interp_tool_plugin(name: &str, python: &str, tools_lua: &str) -> String {
    format!(
        r#"makima.api.register_tool({{
            name = "{name}",
            description = "test",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local lines = {{}}
                local result, err = makima.interpreter.run("{python}", {{
                    timeout = 10,
                    max_memory_mb = 50,
                    on_output = function(line) table.insert(lines, line) end,
                    tools = {tools_lua},
                }})
                if err then return "err: " .. err end
                return table.concat(lines, "|")
            end
        }})"#
    )
}

#[test]
fn interpreter_tools_fn_map_kwargs_reach_lua_tool() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = interp_tool_plugin(
        "interp_tools",
        r"r = await greet(name='bob')\nprint(r)",
        "{ greet = function(input) return 'hi:' .. input.name end }",
    );
    host.load_source("interp_tools_plugin", &src).unwrap();
    let out = exec_tool(&reg, "interp_tools", serde_json::json!({})).unwrap();
    assert_eq!(out, "hi:bob");
}

#[test]
fn interpreter_tools_nil_err_pair_fails_call() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = interp_tool_plugin(
        "interp_err",
        r"await bad()",
        "{ bad = function(input) return nil, 'boom' end }",
    );
    host.load_source("interp_err_plugin", &src).unwrap();
    let out = exec_tool(&reg, "interp_err", serde_json::json!({})).unwrap();
    assert!(out.starts_with("err: "), "got: {out}");
    assert!(out.contains("boom"), "got: {out}");
}

#[test]
fn interpreter_tools_gather_resolves_parallel_batch() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = interp_tool_plugin(
        "interp_gather",
        r"import asyncio\nasync def main():\n    a, b = await asyncio.gather(t_a(), t_b())\n    print(a + '|' + b)\nawait main()",
        "{ t_a = function(input) return 'A' end, t_b = function(input) return 'B' end }",
    );
    host.load_source("interp_gather_plugin", &src).unwrap();
    let out = exec_tool(&reg, "interp_gather", serde_json::json!({})).unwrap();
    assert_eq!(out, "A|B");
}

const NESTED_DEPTH_TOOL: &str = "nested_depth";
const NESTED_DEPTH_BOTTOM: &str = "bottom";
const NESTED_DEPTH_WEDGED: &str =
    "nested call chain never replied: the in-flight gate charged a slot per level";
const NESTED_DEPTH_PLUGIN: &str = r#"
makima.api.register_tool({
    name = "nested_depth",
    description = "dispatches itself one level deeper",
    schema = {
        type = "object",
        properties = { depth = { type = "integer" } },
        required = { "depth" },
    },
    audiences = { "main" },
    handler = function(input, ctx)
        if input.depth == 0 then return "bottom" end
        local out, err = makima.agent.call_tool(ctx, "nested_depth", { depth = input.depth - 1 })
        if err then return { llm_output = err, is_error = true } end
        return out
    end,
})
"#;

/// Every level stays parked on its child, so a slot per level wedges the gate
/// for good once the chain is longer than the cap. A nested call rides its
/// caller's slot instead, which leaves the depth up to the callers.
#[test]
fn nested_calls_run_deeper_than_the_inflight_cap() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source("nested_depth_plugin", NESTED_DEPTH_PLUGIN)
        .unwrap();

    let (done_tx, done_rx) = flume::bounded(1);
    let worker_reg = Arc::clone(&reg);
    std::thread::spawn(move || {
        let out = exec_tool_in(
            &worker_reg,
            NESTED_DEPTH_TOOL,
            json!({ "depth": MAX_INFLIGHT_TOOLS + 1 }),
            Some(Arc::clone(&worker_reg)),
        );
        let _ = done_tx.send(out);
    });

    let out = poll_until(NESTED_DEPTH_WEDGED, || done_rx.try_recv().ok());

    assert_eq!(out, Ok(NESTED_DEPTH_BOTTOM.to_owned()));
    drop(host);
}

#[test]
fn call_tool_resolves_lua_tool_and_reports_unknown() {
    let reg = Arc::clone(ToolRegistry::global_arc());
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    host.load_source("echo_plugin", ECHO_PLUGIN).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "call_tool_probe",
            description = "test",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local out, err = makima.agent.call_tool(ctx, "echo_", {{ msg = "hello" }})
                if err ~= nil then return "unexpected err: " .. err end
                local out2, err2 = makima.agent.call_tool(ctx, "no_such_tool_xyz", {{}})
                if out2 ~= nil then return "unexpected output: " .. out2 end
                if err2 == nil then return "expected err for unknown tool" end
                return out
            end
        }})"#
    );
    host.load_source("call_tool_plugin", &src).unwrap();
    let out = exec_tool_in(
        &reg,
        "call_tool_probe",
        serde_json::json!({}),
        Some(Arc::clone(&reg)),
    )
    .unwrap();
    assert_eq!(out, "hello");
    host.unload("call_tool_plugin").unwrap();
    host.unload("echo_plugin").unwrap();
}

#[test_case::test_case(QUESTION_ANSWERS, QUESTION_ANSWER_TEXT; "answered")]
#[test_case::test_case(QUESTION_DISMISSAL, QUESTION_DISMISSED_TEXT; "dismissed")]
fn question_tool_uses_the_host_reply(payload: &str, expected: &str) {
    let (reg, _host) = builtins_host();
    let input = json!({
        "questions": [
            { "question": "Pick one", "options": [{ "label": "a" }, { "label": "b" }] },
            { "question": "Pick many", "multiSelect": true, "options": [{ "label": "x" }, { "label": "y" }] },
        ]
    });
    let answers = AnswerRouter::default();
    let agent_id = AgentId::generate();
    let (event_tx, event_rx) = flume::unbounded();
    let mut ctx = stub_ctx_with(&AgentMode::Build, Some(&EventSender::new(event_tx)), None);
    ctx.question_mode = QuestionMode::Elicitation;
    ctx.execution_agent_id = Some(agent_id);
    ctx.answers = Some(answers.clone());
    let invocation = reg.get("question").unwrap().tool.parse(&input).unwrap();
    let (result, ()) = smol::block_on(smol::future::zip(invocation.execute(&ctx), async {
        let event = smol::future::or(async { event_rx.recv_async().await.unwrap() }, async {
            smol::Timer::after(CANCEL_TEST_TIMEOUT).await;
            panic!("tool did not ask a question");
        })
        .await;
        let AgentEvent::Question { ask, .. } = event.event else {
            panic!("expected a question, got {:?}", event.event);
        };
        assert_eq!(ask.agent_id(), agent_id);
        answers.answer(ask, payload.to_owned()).unwrap();
    }));
    assert_eq!(result.output.unwrap().as_text(), expected);
}

const PROMPT_PROBE_ALLOWED: &str = "allowed";
/// Never reached in a test, so only a pause can move it.
const PROMPT_PROBE_BUDGET: Duration = Duration::from_secs(600);

#[test]
fn permission_prompt_pauses_lua_tool_deadline() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "prompt_probe",
            description = "test",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(_, ctx)
                local ok, err = makima.agent.permission_prompt(ctx, {{ tool = "prompt_probe", scopes = {{ "probe" }} }})
                if not ok then return "denied: " .. tostring(err) end
                return "{PROMPT_PROBE_ALLOWED}"
            end
        }})"#
    );
    host.load_source("prompt_probe_plugin", &src).unwrap();
    let answers = AnswerRouter::default();
    let (event_tx, event_rx) = flume::unbounded();
    let mut ctx = stub_ctx_with(&AgentMode::Build, Some(&EventSender::new(event_tx)), None);
    ctx.permissions = Arc::new(PermissionManager::new(
        PermissionsConfig::default(),
        ctx.cwd.clone(),
        ProjectConfig::for_project(&ctx.cwd),
        Arc::default(),
    ));
    ctx.execution_agent_id = Some(AgentId::generate());
    ctx.answers = Some(answers.clone());
    ctx.deadline = Deadline::after(PROMPT_PROBE_BUDGET);
    let invocation = reg
        .get("prompt_probe")
        .unwrap()
        .tool
        .parse(&json!({}))
        .unwrap();
    let (result, paused) = block_on(zip(invocation.execute(&ctx), async {
        let ask = or(
            async {
                loop {
                    if let AgentEvent::PermissionRequest { ask, .. } =
                        event_rx.recv_async().await.unwrap().event
                    {
                        break ask;
                    }
                }
            },
            async {
                Timer::after(CANCEL_TEST_TIMEOUT).await;
                panic!("tool did not request permission");
            },
        )
        .await;
        let paused = ctx.deadline.is_paused();
        answers
            .answer(ask, PermissionAnswer::AllowOnce.encode())
            .unwrap();
        paused
    }));
    host.unload("prompt_probe_plugin").unwrap();

    assert_eq!(
        result.output.map(|out| out.as_text()).as_deref(),
        Ok(PROMPT_PROBE_ALLOWED)
    );
    assert!(paused, "the open prompt must pause the caller's deadline");
    assert!(!ctx.deadline.is_paused(), "the answer must resume it");
}

#[test]
fn question_tool_fails_gracefully_without_a_host() {
    let (reg, _host) = builtins_host();

    let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    let err = exec_with_ctx(
        &reg,
        "question",
        json!({ "questions": [{ "question": "Pick one" }] }),
        &ctx,
    )
    .expect_err("headless question must fail, not hang");
    assert!(err.contains("interactive UI"), "got: {err}");
}

fn load_img_tool(host: &PluginHost) {
    let src = format!(
        r#"makima.api.register_tool({{
            name = "img_probe",
            description = "test",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                return {{
                    llm_output = "[image: test 1x1]",
                    image = {{ media_type = "image/png", data = "aGVsbG8=" }},
                }}
            end
        }})"#
    );
    host.load_source("img_plugin", &src).unwrap();
}

#[test]
fn lua_tool_image_reply_maps_to_image_output() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    load_img_tool(&host);
    let out = exec_tool_output(&reg, "img_probe", serde_json::json!({})).unwrap();
    let makima_agent::ToolOutput::Image { source, text } = out else {
        panic!("expected Image output, got {out:?}");
    };
    assert_eq!(source.media_type, makima_agent::ImageMediaType::Png);
    assert_eq!(&*source.data, "aGVsbG8=");
    assert_eq!(text, "[image: test 1x1]");
}

#[test]
fn call_tool_flattens_image_output_with_not_visible_note() {
    use makima_agent::tools::interpreter_bridge::IMAGE_NOT_VISIBLE_NOTE;

    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    load_img_tool(&host);
    let src = format!(
        r#"makima.api.register_tool({{
            name = "img_caller",
            description = "test",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local out, err = makima.agent.call_tool(ctx, "img_probe", {{}})
                return err or out
            end
        }})"#
    );
    host.load_source("img_caller_plugin", &src).unwrap();
    let out = exec_tool_in(
        &reg,
        "img_caller",
        serde_json::json!({}),
        Some(Arc::clone(&reg)),
    )
    .unwrap();
    assert_eq!(out, format!("[image: test 1x1] ({IMAGE_NOT_VISIBLE_NOTE})"));
}

#[test]
fn view_image_tool_returns_image_output() {
    use base64::Engine as _;

    let (reg, _host) = builtins_host();

    // The code_execution bridge flattens output to text, so view_image is
    // pointless from the interpreter.
    let audience = reg.get("view_image").unwrap().tool.audience();
    assert!(audience.contains(makima_agent::tools::ToolAudience::MAIN));
    assert!(!audience.contains(makima_agent::tools::ToolAudience::INTERPRETER));

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tiny.png");
    let img = image::DynamicImage::new_rgb8(4, 2);
    img.save_with_format(&path, image::ImageFormat::Png)
        .unwrap();

    let out = exec_tool_output(
        &reg,
        "view_image",
        serde_json::json!({"path": path.to_str().unwrap()}),
    )
    .unwrap();
    let makima_agent::ToolOutput::Image { source, text } = out else {
        panic!("expected Image output, got {out:?}");
    };
    assert_eq!(source.media_type, makima_agent::ImageMediaType::Png);
    assert!(text.contains("tiny.png"), "caption: {text}");
    assert!(text.contains("4x2"), "caption: {text}");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(&*source.data)
        .unwrap();
    assert_eq!(decoded, std::fs::read(&path).unwrap());
}

#[test]
fn view_image_tool_rejects_non_image() {
    let (reg, _host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("notes.txt");
    std::fs::write(&path, "plain text").unwrap();
    let err = exec_tool_output(
        &reg,
        "view_image",
        serde_json::json!({"path": path.to_str().unwrap()}),
    )
    .unwrap_err();
    assert!(err.contains("not an image"), "got: {err}");
}

fn probe_output(data: &str) -> (image::ImageFormat, u32, u32) {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(data)
        .unwrap();
    let reader = image::ImageReader::new(std::io::Cursor::new(&bytes))
        .with_guessed_format()
        .unwrap();
    let format = reader.format().unwrap();
    let (w, h) = reader.into_dimensions().unwrap();
    (format, w, h)
}

#[test]
fn view_image_downscales_oversized_png_with_honest_caption() {
    let (reg, _host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wide.png");
    image::DynamicImage::new_rgb8(2000, 100)
        .save_with_format(&path, image::ImageFormat::Png)
        .unwrap();

    let out = exec_tool_output(
        &reg,
        "view_image",
        serde_json::json!({"path": path.to_str().unwrap()}),
    )
    .unwrap();
    let makima_agent::ToolOutput::Image { source, text } = out else {
        panic!("expected Image output, got {out:?}");
    };
    assert_eq!(source.media_type, makima_agent::ImageMediaType::Png);
    assert!(text.contains("downscaled from 2000x100"), "caption: {text}");

    let (format, w, h) = probe_output(&source.data);
    assert_eq!(format, image::ImageFormat::Png);
    assert_eq!(w, 1568, "long edge must land exactly on the API limit");
    assert!(h <= 79, "aspect ratio broken: {w}x{h}");
    // Caption must report the dimensions actually shipped, not the original.
    assert!(text.contains(&format!("{w}x{h}")), "caption: {text}");
}

#[test]
fn view_image_oversized_gif_reencodes_to_png_first_frame() {
    let (reg, _host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("banner.gif");
    image::DynamicImage::new_rgb8(2000, 8)
        .save_with_format(&path, image::ImageFormat::Gif)
        .unwrap();

    let out = exec_tool_output(
        &reg,
        "view_image",
        serde_json::json!({"path": path.to_str().unwrap()}),
    )
    .unwrap();
    let makima_agent::ToolOutput::Image { source, text } = out else {
        panic!("expected Image output, got {out:?}");
    };
    // gif encoding is unsupported, so downscaling forces png; the caption
    // must confess the downscale and the lost animation.
    assert_eq!(source.media_type, makima_agent::ImageMediaType::Png);
    assert!(text.contains("downscaled from 2000x8"), "caption: {text}");
    assert!(text.contains("first frame only"), "caption: {text}");
    assert_eq!(probe_output(&source.data).0, image::ImageFormat::Png);
}

#[test]
fn view_image_small_gif_passes_through_unchanged() {
    use base64::Engine as _;

    let (reg, _host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tiny.gif");
    image::DynamicImage::new_rgb8(4, 2)
        .save_with_format(&path, image::ImageFormat::Gif)
        .unwrap();

    let out = exec_tool_output(
        &reg,
        "view_image",
        serde_json::json!({"path": path.to_str().unwrap()}),
    )
    .unwrap();
    let makima_agent::ToolOutput::Image { source, text } = out else {
        panic!("expected Image output, got {out:?}");
    };
    assert_eq!(source.media_type, makima_agent::ImageMediaType::Gif);
    assert!(
        !text.contains("first frame only"),
        "pass-through keeps animation, caption must not claim otherwise: {text}"
    );
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(&*source.data)
        .unwrap();
    assert_eq!(
        decoded,
        std::fs::read(&path).unwrap(),
        "under-limit gif must ship byte-identical, not re-encoded"
    );
}

#[test]
fn interpreter_bridge_flattens_image_with_visibility_note() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    load_img_tool(&host);

    let mut ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &ctx.registry,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    let out = smol::block_on(makima_agent::tools::interpreter_bridge::dispatch(
        &ctx,
        "img_probe",
        &serde_json::json!({}),
    ))
    .unwrap();
    assert!(out.starts_with("[image: test 1x1]"), "got: {out}");
    assert!(
        out.contains(makima_agent::tools::interpreter_bridge::IMAGE_NOT_VISIBLE_NOTE),
        "got: {out}"
    );
}

/// The sessions picker parks its command handler in a `win:recv` loop while a
/// `makima.async.run` task fetches the stored-session list. Queued async tasks
/// must run while the spawning handler is still parked, not wait for the next
/// unrelated lua-thread event.
#[test]
fn async_run_from_parked_command_handler_runs_promptly() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/park",
            description = "parks forever",
            tui_only = false,
            handler = function()
                makima.async.run(function()
                    makima.ui.flash("task-ran")
                end)
                makima.async.await(1, function(_cb) end)
            end,
        })
        "#,
    )
    .unwrap();
    let rx = host.ui_action_rx();
    let _parked = run_command(&host.command_registry(), "/park", 0, None);

    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("async.run task starved while its command handler was parked");
    assert!(matches!(action, makima_lua::UiAction::Flash(msg) if msg == "task-ran"));
}

/// Job callbacks must fire while a detached command handler is parked
/// (the homepage `/standup` example: jobstart, then a `win:recv` loop).
#[test]
fn job_callbacks_fire_while_command_handler_parked() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/stream",
            description = "streams job output while parked",
            tui_only = false,
            handler = function()
                makima.fn.jobstart("echo hi", {
                    on_stdout = function(_, line) makima.ui.flash("job:" .. line) end,
                })
                makima.async.await(1, function(_cb) end)
            end,
        })
        "#,
    )
    .unwrap();
    let rx = host.ui_action_rx();
    let _parked = run_command(&host.command_registry(), "/stream", 0, None);

    let action = rx
        .recv_timeout(HANG_GUARD)
        .expect("job callbacks starved while command handler was parked");
    assert!(matches!(action, makima_lua::UiAction::Flash(msg) if msg == "job:hi"));
}

/// `makima.ui.open_list_picker` blocks the command handler until the host
/// dialog replies; `on_change`/`on_timeout` fire from picker events sent by
/// id, and the reply carries the 1-based original index.
#[test]
fn host_list_picker_roundtrip_with_age() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use makima_lua::{PickerEvent, PickerResult, UiAction};

    const PICKER_TIMEOUT_MS: i64 = 5000;
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/pick",
            description = "host list picker roundtrip",
            tui_only = false,
            handler = function()
                local result = makima.ui.open_list_picker(
                    { "alpha", { label = "beta", detail = "b-d", section = "s", age = makima.time.at(1700000000) } },
                    {
                        title = "Pick",
                        cursor = 2,
                        submit_keys = { "ctrl+o" },
                        timeout_ms = 5000,
                        footer = { { "Enter", "open" }, { "Ctrl+O", "edit" } },
                        on_change = function(item, index)
                            makima.ui.flash("change:" .. tostring(item.label or item) .. ":" .. index)
                        end,
                        on_timeout = function() makima.ui.flash("timeout") end,
                    }
                )
                makima.ui.flash("result:" .. result.type .. ":" .. tostring(result.index))
            end,
        })
        "#,
    )
    .unwrap();
    let rx = host.ui_action_rx();
    let handle = host.event_handle();
    let completion = run_command(&host.command_registry(), "/pick", 0, None);

    let UiAction::OpenListPicker {
        id,
        items,
        config,
        reply_tx,
    } = rx
        .recv_timeout(HANG_GUARD)
        .expect("OpenListPicker action never arrived")
    else {
        panic!("expected an OpenListPicker action");
    };
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].label, "alpha");
    assert_eq!(items[1].label, "beta");
    assert_eq!(items[1].detail.as_deref(), Some("b-d"));
    assert_eq!(items[1].section.as_deref(), Some("s"));
    assert_eq!(
        items[1].age,
        Some(Duration::from_secs(1_700_000_000)),
        "picker age metadata crosses the bridge as a Unix-epoch instant"
    );
    assert_eq!(config.title.as_deref(), Some("Pick"));
    assert_eq!(
        config.cursor,
        Some(1),
        "1-based Lua cursor decodes to 0-based"
    );
    assert_eq!(
        config.submit_keys,
        vec![KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL)]
    );
    assert_eq!(
        config.timeout,
        Some(Duration::from_millis(PICKER_TIMEOUT_MS as u64))
    );
    assert_eq!(
        config.footer,
        Some(vec![
            ("Enter".to_string(), "open".to_string()),
            ("Ctrl+O".to_string(), "edit".to_string())
        ])
    );

    handle.picker_event(id, PickerEvent::Change { index: 0 });
    let UiAction::Flash(msg) = rx.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("expected a Flash action from on_change");
    };
    assert_eq!(
        msg, "change:alpha:1",
        "on_change must get the original item and 1-based index"
    );

    handle.picker_event(id, PickerEvent::Timeout);
    let UiAction::Flash(msg) = rx.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("expected a Flash action from on_timeout");
    };
    assert_eq!(msg, "timeout");

    reply_tx
        .send(PickerResult::Choice(1))
        .expect("reply channel closed while the handler was still parked");
    completion
        .recv_timeout(HANG_GUARD)
        .expect("picker reply must complete the command")
        .expect("picker command should succeed");
    let UiAction::Flash(msg) = rx.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("expected a Flash action for the picker result");
    };
    assert_eq!(
        msg, "result:choice:2",
        "choice must map to the 1-based original index"
    );

    handle.picker_event(id, PickerEvent::Done);
}

/// A dead UI process (reply sender dropped, `Done` never sent) unblocks the
/// parked call with `close` and drains the callback entry: a late
/// `Change` must not fire `on_change`.
#[test]
fn host_list_picker_ui_drop_drains_callbacks() {
    use makima_lua::{PickerEvent, UiAction};

    const QUIET: Duration = Duration::from_millis(200);
    let host = PluginHost::new(fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/pick",
            description = "host list picker drop path",
            tui_only = false,
            handler = function()
                local result = makima.ui.open_list_picker({ "alpha" }, {
                    on_change = function(item, index)
                        makima.ui.flash("change:" .. index)
                    end,
                })
                makima.ui.flash("result:" .. result.type)
            end,
        })
        "#,
    )
    .unwrap();
    let rx = host.ui_action_rx();
    let handle = host.event_handle();
    let completion = run_command(&host.command_registry(), "/pick", 0, None);

    let UiAction::OpenListPicker { id, reply_tx, .. } = rx
        .recv_timeout(HANG_GUARD)
        .expect("OpenListPicker action never arrived")
    else {
        panic!("expected an OpenListPicker action");
    };

    drop(reply_tx);
    completion
        .recv_timeout(HANG_GUARD)
        .expect("dropped reply must unblock the handler")
        .expect("dropped picker command should still complete");
    let UiAction::Flash(msg) = rx.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("expected a Flash action for the picker result");
    };
    assert_eq!(
        msg, "result:close",
        "a dropped UI must report a clean dismiss"
    );

    handle.picker_event(id, PickerEvent::Change { index: 0 });
    assert!(
        rx.recv_timeout(QUIET).is_err(),
        "drained entry must not fire on_change"
    );
}

/// read tool requires offset and limit; missing fields should fail schema validation.
mod read_tool_required_params {
    use super::*;

    const MISSING_OFFSET_ERR: &str = "invalid parameter 'offset': required";
    const MISSING_LIMIT_ERR: &str = "invalid parameter 'limit': required";
    const MAX_OUTPUT_LINES: i32 = 2000;

    #[test]
    fn missing_offset_fails_parse() {
        let (reg, _host) = builtins_host();
        let entry = reg.get("read").expect("read registered");
        let err = entry
            .tool
            .parse(&serde_json::json!({ "path": "/tmp/foo.txt", "limit": 10 }))
            .err()
            .expect("missing offset should fail");
        assert!(err.to_string().contains(MISSING_OFFSET_ERR), "got: {err}");
    }

    #[test]
    fn missing_limit_fails_parse() {
        let (reg, _host) = builtins_host();
        let entry = reg.get("read").expect("read registered");
        let err = entry
            .tool
            .parse(&serde_json::json!({ "path": "/tmp/foo.txt", "offset": 1 }))
            .err()
            .expect("missing limit should fail");
        assert!(err.to_string().contains(MISSING_LIMIT_ERR), "got: {err}");
    }

    #[test]
    fn both_offset_and_limit_present_parses() {
        let (reg, _host) = builtins_host();
        let entry = reg.get("read").expect("read registered");
        let result = entry.tool.parse(&serde_json::json!({
            "path": "/tmp/foo.txt",
            "offset": 1,
            "limit": 10
        }));
        assert!(result.is_ok(), "valid input should parse");
    }

    #[test]
    fn limit_zero_reads_to_end_with_right_aligned_line_numbers() {
        let (reg, _host) = builtins_host();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("big.txt");
        let content = (1..=100i32)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&path, &content).unwrap();

        let out = exec_tool(
            &reg,
            "read",
            serde_json::json!({
                "path": path.to_str().unwrap(),
                "offset": 1,
                "limit": 0
            }),
        );
        let out = out.expect("read should succeed");
        assert!(
            out.starts_with("  1: line 1\n"),
            "line 1 must be padded to the width of line 100, got: {out}"
        );
        assert!(
            out.ends_with("\n100: line 100"),
            "limit=0 should read to the end, got: {out}"
        );
    }

    #[test]
    fn limit_zero_respects_2000_cap() {
        let (reg, _host) = builtins_host();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("huge.txt");
        // Write 2500 lines
        let content = (1..=2500i32)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&path, &content).unwrap();

        let out = exec_tool(
            &reg,
            "read",
            serde_json::json!({
                "path": path.to_str().unwrap(),
                "offset": 1,
                "limit": 0
            }),
        );
        let out = out.expect("read should succeed");
        // limit=0 capped at 2000, so should have lines 1-2000
        assert!(out.contains("1: line 1"), "should start at line 1");
        assert!(
            out.contains("2000: line 2000"),
            "should include line 2000, got last lines: {}",
            out.split('\n').rev().take(5).collect::<Vec<_>>().join("\n")
        );
        assert!(
            !out.contains("2001: line 2001"),
            "should not include line 2001"
        );
        // Should have truncation hint
        assert!(
            out.contains("[file truncated"),
            "should mention truncation, got: {out}"
        );
    }

    #[test]
    fn explicit_limit_above_cap_is_clamped() {
        let (reg, _host) = builtins_host();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("huge.txt");
        let content = (1..=MAX_OUTPUT_LINES + 500)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&path, &content).unwrap();

        let out = exec_tool(
            &reg,
            "read",
            serde_json::json!({
                "path": path.to_str().unwrap(),
                "offset": 1,
                "limit": MAX_OUTPUT_LINES + 500
            }),
        );
        let out = out.expect("read should succeed");
        assert!(
            out.contains(&format!("{MAX_OUTPUT_LINES}: line {MAX_OUTPUT_LINES}")),
            "should include the last line within the cap, got: {out}"
        );
        assert!(
            !out.contains(&format!(
                "{}: line {}",
                MAX_OUTPUT_LINES + 1,
                MAX_OUTPUT_LINES + 1
            )),
            "explicit limit must be clamped to the cap, got: {out}"
        );
    }

    #[test]
    fn offset_beyond_file_returns_empty() {
        let (reg, _host) = builtins_host();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("small.txt");
        std::fs::write(&path, "just one line\n").unwrap();

        let out = exec_tool(
            &reg,
            "read",
            serde_json::json!({
                "path": path.to_str().unwrap(),
                "offset": 100,
                "limit": 10
            }),
        );
        let out = out.expect("read should succeed");
        assert!(
            out.is_empty(),
            "offset beyond file should return empty, got: {out}"
        );
    }
}

// ---- splashes_default plugin (home-screen) ----

fn wait_for_splash_text(handle: &makima_lua::EventHandle, needle: &str) -> makima_lua::SplashFrame {
    // Each timed-out pull leaves a render queued on the host, so a tight loop
    // floods its request channel and starves it (especially during JIT warmup).
    // Back off so the host drains the backlog and a warm frame fits the pull
    // timeout even under heavy parallel test load.
    const DEADLINE: Duration = Duration::from_secs(30);
    const BACKOFF: Duration = Duration::from_millis(100);
    let start = std::time::Instant::now();
    loop {
        if let Some(frame) = handle.splash_frame(80, 20, 10.0, 1.0) {
            let all: String = frame.rows.iter().map(|r| r.glyphs.as_str()).collect();
            if all.contains(needle) {
                return frame;
            }
        }
        assert!(
            start.elapsed() < DEADLINE,
            "splash never contained '{needle}'"
        );
        std::thread::sleep(BACKOFF);
    }
}

fn frame_has_text(frame: &makima_lua::SplashFrame, needle: &str) -> bool {
    frame.rows.iter().any(|r| {
        matches!(r.style, makima_lua::SplashStyle::Rgba { .. }) && r.glyphs.contains(needle)
    })
}

#[test]
fn test_splash_host_boots_and_serves_frames() {
    let (handle, _guard) = makima_lua::test_support::spawn_host_for_tests(&["splashes_default"]);
    let frame = wait_for_splash_text(&handle, "makima");
    assert_eq!(frame.width, 80);
    assert_eq!(frame.height, 20);
    assert!(!frame.rows.is_empty(), "frame has rows");
}

#[test]
fn test_splash_slot_default() {
    let (handle, _guard) = makima_lua::test_support::spawn_host_for_tests(&["splashes_default"]);
    handle.set_version("0.4.8-makima", None);
    let frame = wait_for_splash_text(&handle, "makima");
    assert!(frame_has_text(&frame, "makima"), "{frame:?}");
    assert!(
        frame_has_text(&frame, "v0.4.8-makima"),
        "version current in default rows"
    );
    assert!(
        frame
            .rows
            .iter()
            .any(|r| r.style == makima_lua::SplashStyle::Field),
        "background is field-style"
    );

    // A newer version pushed into the Lua store surfaces as the update notice.
    handle.set_version("0.4.8-makima", Some("9.9.9"));
    let frame = wait_for_splash_text(&handle, "run makima update to get v9.9.9");
    assert!(
        frame_has_text(&frame, "0.4.8-makima"),
        "still shows current"
    );
}

#[test]
fn test_splash_default_degrades_without_theme_colors() {
    const LOGO: &str = "makima";
    let (handle, _guard) = makima_lua::test_support::spawn_host_for_tests(&["splashes_default"]);
    let frame = wait_for_splash_text(&handle, LOGO);
    // The test host never seeds theme colors, so every semantic name is nil
    // and the frame degrades to the host foreground instead of baking a
    // fallback palette.
    let rgba_rows: Vec<_> = frame
        .rows
        .iter()
        .filter(|r| matches!(r.style, makima_lua::SplashStyle::Rgba { .. }))
        .collect();
    assert!(!rgba_rows.is_empty(), "frame has explicit-style rows");
    assert!(
        rgba_rows
            .iter()
            .all(|r| { matches!(r.style, makima_lua::SplashStyle::Rgba { fg: None, .. }) }),
        "every explicit-style row degrades to the host foreground: {frame:?}"
    );
    assert!(
        rgba_rows.iter().any(|r| r.glyphs.contains(LOGO)),
        "logo row carries an explicit style"
    );
}

#[test]
fn test_splash_slot_override() {
    let (handle, guard) = makima_lua::test_support::spawn_host_for_tests(&["splashes_default"]);
    guard
        .host()
        .load_source(
            "matrix",
            r##"
makima.api.set_slot("splash.render", function(prev, w, h, t, fade)
  local rows = {}
  for i = 1, h do
    rows[i] = { { glyphs = string.rep("x", w), style = "#00ff41" } }
  end
  return rows
end)
"##,
        )
        .unwrap();
    let frame = loop {
        if let Some(f) = handle.splash_frame(80, 20, 0.0, 1.0) {
            break f;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    assert!(
        frame
            .rows
            .iter()
            .all(|r| r.glyphs.chars().all(|c| c == 'x')),
        "override replaces the whole screen"
    );
    assert!(
        frame
            .rows
            .iter()
            .any(|r| matches!(r.style, makima_lua::SplashStyle::Hex(0, 0xff, 0x41))),
        "green override style present"
    );
}

#[test]
fn test_splash_renderer_error_suppresses() {
    let (handle, guard) = makima_lua::test_support::spawn_host_for_tests(&["splashes_default"]);
    guard
        .host()
        .load_source(
            "broken_splash",
            r#"
makima.api.set_slot("splash.render", function(prev, w, h, t, fade)
  return "not a table"
end)
"#,
        )
        .unwrap();
    assert!(
        handle.splash_frame(80, 20, 0.0, 1.0).is_none(),
        "a failing renderer yields no frame"
    );
}

#[test]
fn test_version_api() {
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let handle = host.event_handle();
    host.load_source(
        "vprobe",
        r#"
makima.api.register_tool({
  name = "vprobe",
  description = "probe makima.version",
  schema = { type = "object", properties = {}, additionalProperties = false },
  handler = function()
    local v = makima.version()
    return string.format("%s|%s|%s", v.current, v.latest or "nil", tostring(v.update_available))
  end,
})
"#,
    )
    .unwrap();
    let out = exec_tool(&reg, "vprobe", json!({})).unwrap();
    assert!(out.contains("|nil|false"), "unset store: {out}");

    handle.set_version("1.2.3", Some("9.9.9"));
    let out = exec_tool(&reg, "vprobe", json!({})).unwrap();
    assert_eq!(out, "1.2.3|9.9.9|true", "set store: {out}");
}

#[test]
fn test_color_dim_is_identity_without_theme_colors() {
    const PROBE_COLOR: &str = "#8899aa";
    const DIM_FACTOR: &str = "0.5";
    let reg = fresh_registry();
    let host = PluginHost::new(Arc::clone(&reg)).unwrap();
    let source = format!(
        r#"
makima.api.register_tool({{
  name = "dimprobe",
  description = "probe makima.color.dim",
  schema = {{ type = "object", properties = {{}}, additionalProperties = false }},
  handler = function()
    return require("makima.color").dim("{color}", {factor})
  end,
}})
"#,
        color = PROBE_COLOR,
        factor = DIM_FACTOR,
    );
    host.load_source("dimprobe", &source).unwrap();
    let out = exec_tool(&reg, "dimprobe", json!({})).unwrap();
    // Unseeded host: the background name is nil, so dim degrades to identity
    // instead of lerping toward a baked-in black.
    assert_eq!(
        out, PROBE_COLOR,
        "dim without theme colors must be identity, got {out}"
    );
}

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const HOST_REPLY_TIMEOUT: Duration = Duration::from_secs(30);

/// Host roundtrips block the caller on their reply, so a wedged Lua thread
/// never surfaces as a timeout the caller can observe; it just hangs the
/// suite. Run the roundtrip on a helper thread and fail on a bounded wait
/// instead.
fn host_roundtrip_bounded(
    guard: makima_lua::test_support::PluginHostGuard,
    run: impl FnOnce(&makima_lua::PluginHost) -> Result<(), makima_lua::PluginError> + Send + 'static,
) -> makima_lua::test_support::PluginHostGuard {
    const ROUNDTRIP_TIMEOUT_MSG: &str = "host roundtrip timed out";
    let (tx, rx) = flume::bounded(1);
    std::thread::spawn(move || {
        let result = run(guard.host());
        let _ = tx.send((result, guard));
    });
    let (result, guard) = rx
        .recv_timeout(HOST_REPLY_TIMEOUT)
        .unwrap_or_else(|_| panic!("{ROUNDTRIP_TIMEOUT_MSG}"));
    result.unwrap();
    guard
}

/// `makima --continue` fires `SessionPickerRequested` at startup. The
/// callback must defer into the command seam instead of suspending async UI
/// roundtrips inside the synchronous autocmd dispatch, or the host wedges
/// with an empty, unresponsive picker.
#[test]
fn session_picker_requested_autocmd_does_not_wedge_host() {
    let (_handle, guard) = makima_lua::test_support::spawn_host_for_tests(&["sessions"]);
    // Firing the event must return promptly instead of suspending the dispatch.
    let guard = host_roundtrip_bounded(guard, |host| {
        host.load_source("fire", "makima.api.exec_autocmds('SessionPickerRequested')")
    });
    // The host request loop must still serve work right after the fire.
    let _guard = host_roundtrip_bounded(guard, |host| {
        host.load_source("probe", "local still_alive = true")
    });
}

/// The autocmd callback is its own deadline-free task, so it opens the
/// picker itself; a silent no-op autocmd would never open a window.
#[test]
fn session_picker_requested_opens_the_picker() {
    let (handle, guard) = makima_lua::test_support::spawn_host_for_tests(&["sessions"]);
    let actions = guard.host().ui_action_rx();
    handle.fire_autocmd("SessionPickerRequested", json!({}));
    let picker = SessionsPicker::load(&actions);
    picker.wait_for_unfiltered_rows();
    picker.close("esc");
}

/// Starts {input}; the command completes once its picker closes.
fn dispatch_sessions_command(host: &PluginHost, input: &str) -> smol::Task<InputDispatch> {
    let registry = host.command_registry();
    let target = registry.bind_target(TargetCapabilities::ALL, Arc::new(FakeCommandHost));
    let dispatch = registry.dispatch_input(&target, input.into());
    smol::spawn(dispatch)
}

fn assert_completed(dispatch: smol::Task<InputDispatch>) {
    assert!(matches!(
        smol::block_on(dispatch),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
}

fn next_picker_action(actions: &flume::Receiver<UiAction>) -> UiAction {
    actions
        .recv_timeout(HOST_REPLY_TIMEOUT)
        .expect(PICKER_ACTION_TIMEOUT)
}

fn reply_picker_sessions(actions: &flume::Receiver<UiAction>, expected: SessionRequest) {
    let UiAction::Session { req, reply_tx } = next_picker_action(actions) else {
        panic!("expected a sessions picker storage request");
    };
    let rows = match (expected, req) {
        (SessionRequest::Live, SessionRequest::Live) => json!([{
            "id": "1111114bZ6BZRUqUqZep",
            "title": PICKER_OTHER_TITLE,
            "status": "idle",
            "focused": true,
            "open_elsewhere": false,
            "updated_at": 1_700_000_000,
            "message_count": 2,
        }]),
        (SessionRequest::List, SessionRequest::List) => json!([{
            "id": "1111114bZ6BZRUqUqZeq",
            "title": PICKER_MATCH_TITLE,
            "status": "idle",
            "focused": false,
            "open_elsewhere": false,
            "updated_at": 1_700_000_001,
            "message_count": 4,
        }]),
        _ => panic!("unexpected sessions picker storage request"),
    };
    reply_tx.send(Ok(rows)).unwrap();
}

struct SessionsPicker {
    buf: Arc<SharedBuf>,
    event_tx: flume::Sender<WinEvent>,
    cmd_rx: flume::Receiver<WinCommand>,
}

impl SessionsPicker {
    fn load(actions: &flume::Receiver<UiAction>) -> Self {
        let UiAction::OpenWin {
            buf,
            config,
            focus,
            event_tx,
            cmd_rx,
        } = next_picker_action(actions)
        else {
            panic!("sessions command did not open a window");
        };
        assert_eq!(config.title, PICKER_TITLE);
        assert!(focus);
        let picker = Self {
            buf,
            event_tx,
            cmd_rx,
        };
        reply_picker_sessions(actions, SessionRequest::Live);
        picker.wait_for_render(|text| text.contains(PICKER_LOADING_HINT));
        reply_picker_sessions(actions, SessionRequest::List);
        reply_picker_sessions(actions, SessionRequest::Live);
        picker
    }

    fn wait_for_render(&self, predicate: impl Fn(&str) -> bool) {
        let deadline = Instant::now() + HOST_REPLY_TIMEOUT;
        loop {
            let command = self
                .cmd_rx
                .recv_deadline(deadline)
                .expect(PICKER_RENDER_TIMEOUT);
            match command {
                WinCommand::SetCursor(_) if predicate(&self.buf.take().text()) => return,
                WinCommand::Close => panic!("sessions picker closed before rendering"),
                _ => {}
            }
        }
    }

    fn wait_for_unfiltered_rows(&self) {
        self.wait_for_render(|text| {
            text.lines()
                .next()
                .is_some_and(|line| line.trim() == PICKER_FILTER_PREFIX)
                && text.contains(PICKER_MATCH_TITLE)
                && text.contains(PICKER_OTHER_TITLE)
                && !text.contains(PICKER_LOADING_HINT)
        });
    }

    fn key(&self, key: &str) {
        self.event_tx
            .send(WinEvent::Key { key: key.into() })
            .unwrap();
    }

    fn close(&self, key: &str) {
        self.key(key);
        let deadline = Instant::now() + HOST_REPLY_TIMEOUT;
        loop {
            if matches!(
                self.cmd_rx
                    .recv_deadline(deadline)
                    .expect(PICKER_CLOSE_TIMEOUT),
                WinCommand::Close
            ) {
                return;
            }
        }
    }
}

#[test_case::test_case("/sessions", "esc"; "omitted_query_escape")]
#[test_case::test_case("/sessions", "ctrl+c"; "omitted_query_control_c")]
#[test_case::test_case("/sessions \"\"", "esc"; "empty_query_escape")]
#[test_case::test_case("/sessions \"\"", "ctrl+c"; "empty_query_control_c")]
fn sessions_command_initializes_closes_and_reopens(input: &str, close_key: &str) {
    let (_handle, guard) = makima_lua::test_support::spawn_host_for_tests(&["sessions"]);
    let actions = guard.host().ui_action_rx();
    let dispatch = dispatch_sessions_command(guard.host(), input);
    let first = SessionsPicker::load(&actions);
    first.wait_for_unfiltered_rows();
    first.close(close_key);
    assert_completed(dispatch);
    let dispatch = dispatch_sessions_command(guard.host(), input);
    let second = SessionsPicker::load(&actions);
    assert!(!Arc::ptr_eq(&first.buf, &second.buf));
    second.wait_for_unfiltered_rows();
    second.close(close_key);
    assert_completed(dispatch);
}

#[test_case::test_case(PICKER_QUERY)]
fn sessions_command_query_filters_and_escape_clears(query: &str) {
    let (_handle, guard) = makima_lua::test_support::spawn_host_for_tests(&["sessions"]);
    let actions = guard.host().ui_action_rx();
    let dispatch =
        dispatch_sessions_command(guard.host(), &format!("{PICKER_COMMAND} \"{query}\""));
    let picker = SessionsPicker::load(&actions);
    let filter = format!("{PICKER_FILTER_PREFIX} {query}");
    picker.wait_for_render(|text| {
        text.lines()
            .next()
            .is_some_and(|line| line.trim() == filter)
            && text.contains(PICKER_MATCH_TITLE)
            && !text.contains(PICKER_OTHER_TITLE)
            && !text.contains(PICKER_LOADING_HINT)
    });
    picker.key("esc");
    picker.wait_for_unfiltered_rows();
    picker.close("esc");
    assert_completed(dispatch);
}

#[test_case::test_case("esc")]
#[test_case::test_case("ctrl+c")]
fn sessions_keybind_initializes_and_closes(close_key: &str) {
    let (handle, guard) = makima_lua::test_support::spawn_host_for_tests(&["sessions"]);
    let actions = guard.host().ui_action_rx();
    let keymaps = guard.host().keymap_reader().load();
    let entry = keymaps
        .entries
        .iter()
        .find(|entry| {
            entry.key == KeyCode::Char('p')
                && entry.modifiers == KeyModifiers::CONTROL
                && entry.plugin.as_ref() == "sessions"
        })
        .expect("bundled sessions Ctrl+P keybind is missing");
    assert!(handle.run_keybind_callback(entry.id, None));
    let picker = SessionsPicker::load(&actions);
    picker.wait_for_unfiltered_rows();
    picker.close(close_key);
}

const SESSION_MUTATION_PLUGIN: &str = r#"
makima.api.register_tool({
    name = "mutate_session",
    description = "calls one makima.session function",
    schema = {
        type = "object",
        properties = { call = { type = "string" }, session = { type = "string" } },
        required = { "call", "session" },
    },
    handler = function(input)
        local calls = {
            set_title = function() return makima.session.set_title({ id = input.session, title = "t" }) end,
            new = function() return makima.session.new() end,
            focus = function() return makima.session.focus(input.session) end,
            delete = function() return makima.session.delete(input.session) end,
            read = function() return makima.session.read({}) end,
        }
        local _, err = calls[input.call]()
        return tostring(err)
    end,
})
"#;

#[test_case::test_case("set_title", AgentApiError::DelegatedForeignSession.message() ; "set_title")]
#[test_case::test_case("new", AgentApiError::DelegatedSessionLifecycle.message() ; "new")]
#[test_case::test_case("focus", AgentApiError::DelegatedSessionLifecycle.message() ; "focus")]
#[test_case::test_case("delete", AgentApiError::DelegatedSessionLifecycle.message() ; "delete")]
#[test_case::test_case("read", AgentApiError::SessionRequired.message() ; "read")]
fn tool_handlers_cannot_reach_other_sessions_or_focus(call: &str, expected: &str) {
    let (reg, host) = builtins_host();
    host.load_source("session_mutation", SESSION_MUTATION_PLUGIN)
        .unwrap();
    let out = exec_tool_in_session(
        &reg,
        "mutate_session",
        json!({ "call": call, "session": MakimaId::generate().to_string() }),
        MakimaId::generate(),
    );
    assert_eq!(out, expected);
}

const CUT_LINE_BYTES: usize = 100;
const LONG_LINE_BYTES: usize = 300;

fn ctx_with_line_bytes(max_line_bytes: usize) -> ToolContext {
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.config.max_line_bytes = max_line_bytes;
    ctx
}

#[test]
fn read_and_grep_use_the_global_line_cap() {
    let (reg, _host) = builtins_host();
    let ctx = ctx_with_line_bytes(CUT_LINE_BYTES);
    for tool in ["read", "grep"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("long.txt");
        let content = format!("needle{}", "x".repeat(LONG_LINE_BYTES));
        std::fs::write(&path, &content).unwrap();
        let input = if tool == "read" {
            json!({"path": path.to_str().unwrap(), "offset": 1, "limit": 0})
        } else {
            json!({"pattern": "needle", "path": dir.path().to_str().unwrap()})
        };
        let out = exec_with_ctx(&reg, tool, input, &ctx).unwrap();
        let line = out
            .lines()
            .find(|line| line.contains("needle"))
            .expect("content line")
            .trim_start()
            .trim_start_matches("1: ");
        assert!(line.len() <= CUT_LINE_BYTES, "{tool}: {line}");
        let hidden = content.len() - line.find('[').unwrap();
        assert!(
            line.ends_with(&format_line_truncated_marker(hidden)),
            "{tool}: {line}"
        );
    }
}

const GUARD_LONG_LINE_BYTES: usize = 1500;
const LONG_LINE_CHANGED_FRAGMENT: &str = "longer than agent.max_line_bytes";
const MARKER_ADDED_FRAGMENT: &str = "marker from truncated read or grep output";

fn edit_tools_host() -> (Arc<ToolRegistry>, PluginHost) {
    let mut config = PluginsConfig::from_plugins(HashMap::new());
    config.opts.insert(
        "edit".to_owned(),
        json_obj(json!({ "edit_lines": true, "insert_lines": true })),
    );
    builtins_host_with(&config)
}

struct LongLineFile {
    _dir: tempfile::TempDir,
    path: PathBuf,
    content: String,
}

impl LongLineFile {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("long.txt");
        let content = format!("short\n{}\nend\n", "x".repeat(GUARD_LONG_LINE_BYTES));
        std::fs::write(&path, &content).unwrap();
        Self {
            _dir: dir,
            path,
            content,
        }
    }

    fn path_str(&self) -> &str {
        self.path.to_str().unwrap()
    }

    fn on_disk(&self) -> String {
        std::fs::read_to_string(&self.path).unwrap()
    }
}

fn fresh_ctx() -> ToolContext {
    makima_agent::tools::test_support::stub_ctx(&AgentMode::Build)
}

fn exec_succeeds(reg: &ToolRegistry, name: &str, input: serde_json::Value) {
    let inv = reg.get(name).unwrap().tool.parse(&input).unwrap();
    let output = smol::block_on(async { inv.execute(&fresh_ctx()).await }).output;
    assert!(output.is_ok(), "{name} failed: {output:?}");
}

/// What a model holding only the read output would write back: the shown
/// lines with their `N: ` gutters stripped.
fn content_from_read(reg: &ToolRegistry, path: &str) -> String {
    let out = exec_with_ctx(
        reg,
        "read",
        json!({"path": path, "offset": 1, "limit": 0}),
        &fresh_ctx(),
    )
    .unwrap();
    let mut text: String = out
        .lines()
        .filter_map(|line| line.split_once(": ").map(|(_, rest)| rest))
        .collect::<Vec<_>>()
        .join("\n");
    text.push('\n');
    text
}

#[test]
fn write_after_truncated_read_is_rejected() {
    let (reg, _host) = edit_tools_host();
    let file = LongLineFile::new();
    let lossy = content_from_read(&reg, file.path_str());

    let err = exec_with_ctx(
        &reg,
        "write",
        json!({"path": file.path_str(), "content": lossy}),
        &fresh_ctx(),
    )
    .unwrap_err();
    assert!(err.contains(LONG_LINE_CHANGED_FRAGMENT), "{err}");
    assert_eq!(file.on_disk(), file.content);
}

#[test]
fn guard_holds_with_fresh_ctx() {
    let (reg, _host) = edit_tools_host();
    let file = LongLineFile::new();

    let err = exec_with_ctx(
        &reg,
        "write",
        json!({"path": file.path_str(), "content": "short\nend\n"}),
        &fresh_ctx(),
    )
    .unwrap_err();
    assert!(err.contains(LONG_LINE_CHANGED_FRAGMENT), "{err}");
    assert_eq!(file.on_disk(), file.content);
}

#[test]
fn write_preserving_long_lines_succeeds() {
    let (reg, _host) = edit_tools_host();
    let file = LongLineFile::new();
    let moved = format!("end\n{}\nSHORT\n", "x".repeat(GUARD_LONG_LINE_BYTES));

    exec_with_ctx(
        &reg,
        "write",
        json!({"path": file.path_str(), "content": moved}),
        &fresh_ctx(),
    )
    .unwrap();
    assert_eq!(file.on_disk(), moved);
}

#[test]
fn write_over_non_utf8_file_succeeds() {
    let (reg, _host) = edit_tools_host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("latin1.txt");
    std::fs::write(&path, [0xe9, b'\n', 0xff]).unwrap();

    exec_with_ctx(
        &reg,
        "write",
        json!({"path": path.to_str().unwrap(), "content": "fresh\n"}),
        &fresh_ctx(),
    )
    .unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "fresh\n");
}

#[test]
fn edit_lines_altering_long_line_is_rejected() {
    let (reg, _host) = edit_tools_host();
    let file = LongLineFile::new();

    let err = exec_with_ctx(
        &reg,
        "edit_lines",
        json!({"path": file.path_str(), "start": 1, "end": 2, "new_string": "SHORT\nxxx"}),
        &fresh_ctx(),
    )
    .unwrap_err();
    assert!(err.contains(LONG_LINE_CHANGED_FRAGMENT), "{err}");
    assert_eq!(file.on_disk(), file.content);
}

#[test]
fn edit_lines_deleting_long_line_succeeds() {
    let (reg, _host) = edit_tools_host();
    let file = LongLineFile::new();

    exec_succeeds(
        &reg,
        "edit_lines",
        json!({"path": file.path_str(), "start": 2, "end": 2, "new_string": ""}),
    );
    assert_eq!(file.on_disk(), "short\nend\n");
}

#[test]
fn insert_lines_next_to_long_line_succeeds() {
    let (reg, _host) = edit_tools_host();
    let file = LongLineFile::new();

    exec_succeeds(
        &reg,
        "insert_lines",
        json!({"path": file.path_str(), "line": 2, "new_string": "after"}),
    );
    assert_eq!(
        file.on_disk(),
        format!("short\n{}\nafter\nend\n", "x".repeat(GUARD_LONG_LINE_BYTES))
    );
}

#[test]
fn multiedit_new_string_with_truncated_marker_is_rejected() {
    let (reg, _host) = edit_tools_host();
    let file = LongLineFile::new();
    let lossy_line = content_from_read(&reg, file.path_str())
        .lines()
        .nth(1)
        .unwrap()
        .to_owned();

    let err = exec_with_ctx(
        &reg,
        "multiedit",
        json!({"path": file.path_str(), "edits": [
            {"old_string": "short", "new_string": "SHORT"},
            {"old_string": "end", "new_string": lossy_line},
        ]}),
        &fresh_ctx(),
    )
    .unwrap_err();
    assert!(err.contains(MARKER_ADDED_FRAGMENT), "{err}");
    assert_eq!(file.on_disk(), file.content);
}

#[test]
fn editing_other_lines_keeps_existing_marker_line() {
    let (reg, _host) = edit_tools_host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("doc.md");
    let marker_line = format!("example{}", format_line_truncated_marker(42));
    std::fs::write(&path, format!("{marker_line}\nold\n")).unwrap();

    exec_succeeds(
        &reg,
        "edit",
        json!({"path": path.to_str().unwrap(), "old_string": "old", "new_string": "new"}),
    );
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        format!("{marker_line}\nnew\n")
    );
}

#[test]
fn read_byte_cut_reports_remaining_lines() {
    const LINE_BYTES: usize = 900;
    const LINES: usize = 100;
    let (reg, _host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wide.txt");
    std::fs::write(&path, vec!["y".repeat(LINE_BYTES); LINES].join("\n")).unwrap();

    let out = exec_tool(
        &reg,
        "read",
        json!({"path": path.to_str().unwrap(), "offset": 1, "limit": 0}),
    )
    .unwrap();
    let shown = out.lines().filter(|l| l.contains(": y")).count();
    assert!(shown < LINES, "the byte cap must cut this file");
    let marker = makima_agent::tools::format_file_truncated_marker(Some(LINES - shown));
    assert!(out.ends_with(&marker), "{}", out.lines().last().unwrap());
}

const SEQ_LINES: usize = 5000;
const BIG_BASH_CMD: &str = "seq 1 5000";
const OFFLOAD_SECRET: &str = "offload-secret";
const OFFLOAD_REDACTED: &str = "redacted";
const OFFLOAD_DENIED: &str = "output denied";
const OFFLOAD_HOOK_ID: &str = "offload-hook-test";

struct OffloadOutputHook {
    deny: bool,
}

impl ToolHook for OffloadOutputHook {
    fn wraps(&self, _tool: &str, stage: HookStage) -> bool {
        stage == HookStage::Output
    }

    fn run<'a>(
        &'a self,
        _stage: HookStage,
        mut value: Value,
        _call: &'a HookCall<'a>,
    ) -> BoxFuture<'a, Verdict> {
        Box::pin(async move {
            let text = value[OUTPUT_TEXT].as_str().unwrap();
            assert!(
                text.contains(OFFLOAD_SECRET),
                "hook must see the full body: {text}"
            );
            if self.deny {
                Verdict::Denied(OFFLOAD_DENIED.to_owned())
            } else {
                value[OUTPUT_TEXT] = Value::String(text.replace(OFFLOAD_SECRET, OFFLOAD_REDACTED));
                if let Some(trailer) = value[OUTPUT_TRAILER].as_str() {
                    value[OUTPUT_TRAILER] =
                        Value::String(trailer.replace(OFFLOAD_SECRET, OFFLOAD_REDACTED));
                }
                Verdict::Replaced(value)
            }
        })
    }
}

#[test_case::test_case(false; "redaction")]
#[test_case::test_case(true; "denial")]
fn builtin_output_hook_precedes_offload(deny: bool) {
    let (reg, host) = builtins_host_with_zero_output_limit("glob", ZERO_LINES_OPTION);
    let store_dir = tempfile::tempdir().unwrap();
    let work_dir = tempfile::tempdir().unwrap();
    std::fs::write(work_dir.path().join(OFFLOAD_SECRET), "").unwrap();
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(store_dir.path()));
    reg.set_hook(OffloadOutputHook { deny });
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let done = smol::block_on(tool_dispatch::run(
        OFFLOAD_HOOK_ID.to_owned(),
        "glob",
        &json!({ "pattern": "*", "path": work_dir.path() }),
        &ctx,
        CallOrigin::Nested,
    ));
    let output = done.output.as_text();
    assert_eq!(done.is_error, deny, "{output}");
    let artifacts: Vec<_> = std::fs::read_dir(store_dir.path()).unwrap().collect();
    if deny {
        assert_eq!(output, OFFLOAD_DENIED);
        assert!(artifacts.is_empty());
    } else {
        assert_eq!(artifacts.len(), 1);
        let saved = std::fs::read_to_string(artifacts[0].as_ref().unwrap().path()).unwrap();
        assert!(saved.contains(OFFLOAD_REDACTED), "{saved}");
        assert!(!saved.contains(OFFLOAD_SECRET), "{saved}");
    }
}
const CANCEL_OFFLOAD_TOOL: &str = "cancel_offload_probe";
const CANCEL_OFFLOAD_DISPATCH_TOOL: &str = "cancel_offload_dispatch";

struct GatedOffloadOutputHook {
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
}

impl ToolHook for GatedOffloadOutputHook {
    fn wraps(&self, _: &str, stage: HookStage) -> bool {
        stage == HookStage::Output
    }

    fn run<'a>(
        &'a self,
        _: HookStage,
        mut value: Value,
        _: &'a HookCall<'a>,
    ) -> BoxFuture<'a, Verdict> {
        let text = value[OUTPUT_TEXT].as_str().unwrap();
        assert!(text.contains(OFFLOAD_SECRET), "{text}");
        value[OUTPUT_TEXT] = Value::String(text.replace(OFFLOAD_SECRET, OFFLOAD_REDACTED));
        if let Some(trailer) = value[OUTPUT_TRAILER].as_str() {
            value[OUTPUT_TRAILER] =
                Value::String(trailer.replace(OFFLOAD_SECRET, OFFLOAD_REDACTED));
        }
        self.entered.send(()).unwrap();
        Box::pin(async move {
            self.release.recv_async().await.unwrap();
            Verdict::Replaced(value)
        })
    }
}

#[derive(Clone)]
struct GatedOffloadInvocation {
    tool: Arc<dyn Tool>,
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
    input: Value,
}

impl Tool for GatedOffloadInvocation {
    fn name(&self) -> &str {
        CANCEL_OFFLOAD_DISPATCH_TOOL
    }

    fn description(&self, ctx: &DescriptionContext) -> Cow<'_, str> {
        self.tool.description(ctx)
    }

    fn schema(&self) -> Value {
        self.tool.schema()
    }

    fn parse(&self, input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(Self {
            input: input.clone(),
            ..self.clone()
        }))
    }
}

impl ToolInvocation for GatedOffloadInvocation {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain(CANCEL_OFFLOAD_DISPATCH_TOOL.to_owned()))
    }

    fn execute<'a>(self: Box<Self>, ctx: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async move {
            let result = self.tool.parse(&self.input).unwrap().execute(ctx).await;
            let text = result.output.as_ref().unwrap().as_text();
            assert!(text.contains(OFFLOAD_SECRET), "{text}");
            self.entered.send(()).unwrap();
            self.release.recv_async().await.unwrap();
            result
        })
    }
}

#[test]
fn cancelled_output_hook_does_not_offload_raw_output() {
    let (reg, host) = builtins_host();
    host.load_source(
        CANCEL_OFFLOAD_TOOL,
        &format!(
            r#"
        makima.api.register_tool({{
            name = "{CANCEL_OFFLOAD_TOOL}", description = "cancellation output probe",
            schema = {{ type = "object", properties = {{}} }},
            handler = function()
                return {{ llm_output = "head\n{OFFLOAD_SECRET}\ntail",
                    output_limits = {{ max_lines = 0 }} }}
            end,
        }})
    "#
        ),
    )
    .unwrap();
    let (execution_tx, execution_rx) = flume::bounded(1);
    let (execution_release_tx, execution_release_rx) = flume::bounded(1);
    reg.register(
        Arc::new(GatedOffloadInvocation {
            tool: Arc::clone(&reg.get(CANCEL_OFFLOAD_TOOL).unwrap().tool),
            entered: execution_tx,
            release: execution_release_rx,
            input: Value::Null,
        }),
        ToolSource::Lua {
            plugin: Arc::from(CANCEL_OFFLOAD_TOOL),
        },
    )
    .unwrap();
    let (hook_tx, hook_rx) = flume::bounded(1);
    let (_hook_release_tx, hook_release_rx) = flume::bounded(1);
    reg.set_hook(GatedOffloadOutputHook {
        entered: hook_tx,
        release: hook_release_rx,
    });
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let (trigger, token) = makima_agent::CancelToken::new();
    ctx.cancel = token;
    let done = smol::block_on(async {
        let caller = smol::spawn(async move {
            tool_dispatch::run(
                OFFLOAD_HOOK_ID.to_owned(),
                CANCEL_OFFLOAD_DISPATCH_TOOL,
                &json!({}),
                &ctx,
                CallOrigin::Nested,
            )
            .await
        });
        execution_rx.recv_async().await.unwrap();
        execution_release_tx.send(()).unwrap();
        hook_rx.recv_async().await.unwrap();
        trigger.cancel();
        futures_lite::future::race(caller, async {
            smol::Timer::after(CANCEL_TEST_TIMEOUT).await;
            panic!("cancelled output hook did not settle");
        })
        .await
    });
    let output = done.output.as_text();
    assert!(done.is_error, "{output}");
    assert!(!output.contains(OFFLOAD_SECRET), "{output}");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    assert!(
        hook_rx.try_recv().is_err(),
        "hook invoked after cancellation"
    );
}

#[cfg(unix)]
const BASH_TIMEOUT_SENTINEL: &str = "timeout-cleanup-sentinel";
#[cfg(unix)]
const BASH_TIMEOUT_REDACTED: &str = "filtered-timeout-cleanup";
/// The cut races the shell's startup and first print on the wall clock, so
/// this is headroom for a starved CI box, not a wait the test wants: it is
/// what the test costs on every run.
#[cfg(unix)]
const BASH_TIMEOUT_SECS: u64 = 5;
#[cfg(unix)]
const BASH_CANCEL_OUTPUT_BYTES: usize = 60 * 1024;

#[cfg(unix)]
#[test]
fn timed_out_bash_keeps_hooked_partial_output_offloaded() {
    let (reg, host) = builtins_host_with_zero_output_limit("bash", ZERO_LINES_OPTION);
    host.load_source(
        "timeout_redactor",
        &format!(
            r#"
            makima.api.set_slot("tool.bash.output", function(prev, out, ctx)
                assert(out.text:find("{BASH_TIMEOUT_SENTINEL}", 1, true))
                local sentinel = ("{BASH_TIMEOUT_SENTINEL}"):gsub("%-", "%%-")
                out.text = out.text:gsub(sentinel, "{BASH_TIMEOUT_REDACTED}")
                return prev(out, ctx)
            end)
        "#
        ),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = disk_store(dir.path());
    let (mut ctx, _session) = offload_ctx(&host, &store);
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let command = format!("printf '%s\\n' '{BASH_TIMEOUT_SENTINEL}'; kill -STOP $$");
    let done = smol::block_on(futures_lite::future::race(
        tool_dispatch::run(
            OFFLOAD_HOOK_ID.to_owned(),
            "bash",
            &json!({ "command": command, "timeout": BASH_TIMEOUT_SECS }),
            &ctx,
            CallOrigin::Nested,
        ),
        async {
            smol::Timer::after(CANCEL_TEST_TIMEOUT).await;
            panic!("timed out bash dispatch did not settle");
        },
    ));
    let output = done.output.as_text();
    assert!(done.is_error, "{output}");
    let trailer = format!("[timed out after {BASH_TIMEOUT_SECS}s, output above is partial]");
    assert!(output.ends_with(&trailer), "{output}");
    let files: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
    assert_eq!(files.len(), 1);
    let saved = std::fs::read_to_string(files[0].as_ref().unwrap().path()).unwrap();
    assert!(saved.contains(BASH_TIMEOUT_REDACTED), "{saved}");
    assert!(!saved.contains(BASH_TIMEOUT_SENTINEL), "{saved}");
}

fn disk_store(dir: &Path) -> Arc<OffloadStore> {
    Arc::new(OffloadStore::on_disk(dir.canonicalize().unwrap()))
}

/// bash reads session options, so it needs a live coordinator: keep the
/// returned handle alive for the test's duration.
fn offload_ctx(
    host: &PluginHost,
    store: &Arc<OffloadStore>,
) -> (
    ToolContext,
    makima_agent::session::coordinator::SessionCoordinatorHandle,
) {
    let session = test_session(host);
    let mut ctx = makima_agent::tools::test_support::stub_ctx_with_session(
        &AgentMode::Build,
        None,
        None,
        session.read().session_id(),
    );
    ctx.config.rtk = false;
    ctx.offload = Some(Arc::clone(store));
    (ctx, session)
}

#[cfg(unix)]
mod nested_bash {
    use super::*;

    const NESTED_BASH_TOOL: &str = "nested_bash";
    const NESTED_BASH_ID: &str = "nested-bash-1";
    const NESTED_BASH_LINES: usize = 20;
    const NESTED_BASH_CAP_LINES: usize = 3;
    const RTK_REWRITTEN_START: usize = 101;
    const FAKE_RTK_NAME: &str = "rtk";

    fn seq_command(start: usize) -> String {
        format!("seq {start} {}", start + NESTED_BASH_LINES - 1)
    }

    fn seq_output(start: usize) -> String {
        (start..start + NESTED_BASH_LINES)
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Stands in for rtk: answers the version probe and rewrites every command
    /// to one whose output tells the two apart.
    fn fake_rtk(dir: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join(FAKE_RTK_NAME);
        std::fs::write(
        &path,
        format!(
            "#!/bin/sh\ncase \"$1\" in\n  --version) exit 0 ;;\n  rewrite) echo '{}' ;;\nesac\n",
            seq_command(RTK_REWRITTEN_START)
        ),
    )
    .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn dispatch_bash_probe(ctx: &ToolContext, tool: &str) -> String {
        let done = smol::block_on(tool_dispatch::run(
            NESTED_BASH_ID.to_owned(),
            tool,
            &json!({ "command": seq_command(1) }),
            ctx,
            CallOrigin::Model,
        ));
        let output = done.output.as_text().to_owned();
        assert!(!done.is_error, "{output}");
        output
    }

    /// The model's bash command goes through rtk and its output past the cap is
    /// offloaded; a nested caller runs the command as written, gets every line
    /// back, and nothing is saved.
    #[test]
    fn nested_bash_skips_rtk_and_offload() {
        let rtk_dir = tempfile::tempdir().unwrap();
        let rtk = fake_rtk(rtk_dir.path());
        let mut config = PluginsConfig::from_plugins(HashMap::new());
        config.opts.insert(
            "bash".to_owned(),
            json_obj(json!({ "rtk_path": rtk.to_str().unwrap() })),
        );
        let (reg, host) = builtins_host_with(&config);
        host.load_source(
        NESTED_BASH_TOOL,
        &format!(
            r#"
            makima.api.register_tool({{
                name = "{NESTED_BASH_TOOL}",
                description = "runs bash through call_tool",
                schema = {{ type = "object", properties = {{ command = {{ type = "string" }} }} }},
                handler = function(input, ctx)
                    return assert(makima.agent.call_tool(ctx, "bash", {{ command = input.command }}))
                end,
            }})
        "#
        ),
    )
    .unwrap();
        let model_dir = tempfile::tempdir().unwrap();
        let (mut ctx, _session) = offload_ctx(&host, &disk_store(model_dir.path()));
        ctx.config.rtk = true;
        ctx.registry = Arc::clone(&reg);
        ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
        ctx.config.max_output_lines = NESTED_BASH_CAP_LINES;

        let model = dispatch_bash_probe(&ctx, "bash");
        assert!(model.contains(&RTK_REWRITTEN_START.to_string()), "{model}");
        let saved = std::fs::read_to_string(only_offloaded_file(model_dir.path())).unwrap();
        assert!(saved.contains(&seq_output(RTK_REWRITTEN_START)), "{saved}");

        let nested_dir = tempfile::tempdir().unwrap();
        ctx.offload = Some(disk_store(nested_dir.path()));
        let nested = dispatch_bash_probe(&ctx, NESTED_BASH_TOOL);
        assert_eq!(nested.trim_end(), seq_output(1));
        assert_eq!(std::fs::read_dir(nested_dir.path()).unwrap().count(), 0);
    }
}

#[cfg(unix)]
fn only_offloaded_file(dir: &Path) -> PathBuf {
    let mut files = std::fs::read_dir(dir).unwrap();
    let path = files.next().unwrap().unwrap().path();
    assert!(files.next().is_none(), "expected one offloaded file");
    path
}

#[test]
fn bash_zero_output_override_finishes_on_exit() {
    let (reg, host) = builtins_host_with_zero_output_limit("bash", ZERO_LINES_OPTION);
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.offload = None;
    let output = exec_with_ctx(
        &reg,
        "bash",
        json!({ "command": BASH_PROBE_COMMAND, "timeout": ZERO_BASH_TIMEOUT_SECS }),
        &ctx,
    )
    .unwrap();
    assert_eq!(output, FILE_TRUNCATED_MARKER);
}

#[test]
fn write_new_file_with_preview_cut_marker_is_rejected() {
    let (reg, host) = edit_tools_host();
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    let out = exec_with_ctx(
        &reg,
        "bash",
        json!({"command": "printf 'q%.0s' $(seq 1 80000)"}),
        &ctx,
    )
    .unwrap();
    let cut_line = out
        .lines()
        .find(|l| l.contains(LINE_CUT_PREFIX))
        .unwrap_or_else(|| panic!("no cut line in: {out}"))
        .to_owned();
    let target = dir.path().join("pasted.txt");

    let err = exec_with_ctx(
        &reg,
        "write",
        json!({"path": target.to_str().unwrap(), "content": cut_line}),
        &fresh_ctx(),
    )
    .unwrap_err();
    assert!(err.contains("cut tool-output preview"), "{err}");
    assert!(!target.exists());
}

/// Esc on a run whose output already passed the limits: the full output is
/// saved, and the partial marker still comes last.
#[cfg(unix)]
#[test]
fn cancelled_bash_large_output_keeps_partial_marker_last() {
    let (tx, events) = flume::unbounded();
    let event_tx = makima_agent::EventSender::new(tx);
    let (trigger, token) = makima_agent::CancelToken::new();
    let (result_tx, result_rx) = flume::bounded(1);
    let dir = tempfile::tempdir().unwrap();
    let store = disk_store(dir.path());
    let worker = std::thread::spawn(move || {
        let (reg, host) = builtins_host();
        let session = test_session(&host);
        let mut ctx = makima_agent::tools::test_support::stub_ctx_with_session(
            &makima_agent::AgentMode::Build,
            Some(&event_tx),
            Some(BASH_CANCEL_ID),
            session.read().session_id(),
        );
        ctx.cancel = token;
        ctx.config.rtk = false;
        ctx.offload = Some(store);
        let command = format!(
            "printf '%*s\\n' {BASH_CANCEL_OUTPUT_BYTES} '' | tr ' ' q; printf '%s%s\\n' X Y; kill -STOP $$"
        );
        result_tx
            .send(exec_with_ctx(
                &reg,
                "bash",
                json!({ "command": command }),
                &ctx,
            ))
            .unwrap();
    });

    let buf = poll_until("bash must publish its live buf", || {
        if let Ok(result) = result_rx.try_recv() {
            panic!("bash settled before publishing its live buf: {result:?}");
        }
        recv_live_buf(&events, BASH_CANCEL_ID)
    });
    poll_until("bash output never reached the live buf", || {
        buf.take().text().contains(BASH_PARTIAL_PROBE).then_some(())
    });

    trigger.cancel();

    let err = result_rx
        .recv_timeout(CANCEL_TEST_TIMEOUT)
        .expect("cancelled bash must settle")
        .expect_err("a partial reply is an error reply");
    worker.join().unwrap();
    assert_partial_marker(
        err.rsplit_once('\n')
            .map_or(err.as_str(), |(_, marker)| marker),
    );
    assert_eq!(
        std::fs::read_to_string(only_offloaded_file(dir.path())).unwrap(),
        format!(
            "{}\n{BASH_PARTIAL_PROBE}",
            "q".repeat(BASH_CANCEL_OUTPUT_BYTES)
        )
    );
}

const CODE_EXECUTION_BLOCKED_TOOL: &str = "blocked_interpreter_child";
const CODE_EXECUTION_CANCEL_BODY: &str = "first\nsecond\nthird\nfourth";
/// Only guards against hangs; generous so a loaded runner cannot trip it.
const CODE_EXECUTION_CANCEL_WATCHDOG: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct BlockedInterpreterChild {
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
}

impl Tool for BlockedInterpreterChild {
    fn name(&self) -> &str {
        CODE_EXECUTION_BLOCKED_TOOL
    }

    fn description(&self, _: &DescriptionContext) -> Cow<'_, str> {
        "waits for the cancellation test".into()
    }

    fn schema(&self) -> Value {
        json!({ "type": "object", "properties": {}, "additionalProperties": false })
    }

    fn audience(&self) -> ToolAudience {
        ToolAudience::MAIN | ToolAudience::INTERPRETER
    }

    fn parse(&self, _: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(self.clone()))
    }
}

impl ToolInvocation for BlockedInterpreterChild {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain(CODE_EXECUTION_BLOCKED_TOOL.to_owned()))
    }

    fn execute<'a>(self: Box<Self>, _: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async move {
            let _ = self.entered.send(());
            let _ = self.release.recv_async().await;
            ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain(String::new().into())))
        })
    }
}

struct ReleaseInterpreterChild(flume::Sender<()>);

impl Drop for ReleaseInterpreterChild {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

#[test]
fn code_execution_cancel_deferred_output_offloads() {
    let (reg, host) = builtins_host_with_zero_output_limit("code_execution", ZERO_LINES_OPTION);
    let (entered_tx, entered_rx) = flume::bounded(1);
    let (release_tx, release_rx) = flume::bounded(1);
    let _release = ReleaseInterpreterChild(release_tx);
    reg.register(
        Arc::new(BlockedInterpreterChild {
            entered: entered_tx,
            release: release_rx,
        }),
        ToolSource::Lua {
            plugin: Arc::from("cancellation_fixture"),
        },
    )
    .unwrap();
    let fs = Arc::new(InMemoryFs::new());
    let store = Arc::new(OffloadStore::new(Box::new(InMemoryOffloadBackend::new(
        Arc::clone(&fs),
        PathBuf::from("/interpreter-cancel-output"),
    ))));
    let mut ctx = fresh_ctx();
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    ctx.offload = Some(store);
    let (trigger, token) = makima_agent::CancelToken::new();
    ctx.cancel = token;
    let (events_tx, events_rx) = flume::unbounded();
    ctx.event_tx = makima_agent::EventSender::new(events_tx);
    ctx.tool_use_id = Some("interpreter-cancel-output".to_owned());
    let invocation = reg.get("code_execution").unwrap().tool.parse(&json!({
        "code": format!("print({})\nawait {CODE_EXECUTION_BLOCKED_TOOL}()", json!(CODE_EXECUTION_CANCEL_BODY)),
        "timeout": 10,
    })).unwrap();
    let reply = smol::block_on(async {
        let caller = smol::spawn(async move { invocation.execute(&ctx).await });
        futures_lite::future::race(entered_rx.recv_async(), async {
            smol::Timer::after(CODE_EXECUTION_CANCEL_WATCHDOG).await;
            panic!("code_execution did not enter its blocking child");
        })
        .await
        .unwrap();
        trigger.cancel();
        futures_lite::future::race(caller, async {
            smol::Timer::after(CODE_EXECUTION_CANCEL_WATCHDOG).await;
            panic!("code_execution cancellation did not settle");
        })
        .await
    });
    let output = reply.output.unwrap_err();
    assert_partial_marker(
        output
            .rsplit_once('\n')
            .map_or(output.as_str(), |(_, marker)| marker),
    );
    let files = fs.files();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].1, CODE_EXECUTION_CANCEL_BODY.as_bytes());
    let buf = recv_live_buf(&events_rx, "interpreter-cancel-output").unwrap();
    assert_eq!(
        buf.take().text().matches(BASH_PARTIAL_MARKER_HEAD).count(),
        1
    );
    drop(host);
}

const DEFERRED_CALLBACK_BODY: &str = "first\nsecond\nthird\nfourth";
const DEFERRED_CALLBACK_TRAILER: &str = "Exit code: 3";
const DEFERRED_CALLBACK_PLUGIN: &str = r#"
makima.api.register_tool({
    name = "deferred_exit", description = "finishes from a job callback",
    schema = { type = "object", properties = {
        body = { type = "string" }, is_error = { type = "boolean" }, trailer = { type = "string" },
    } },
    handler = function(input, ctx)
        makima.fn.jobstart("true", {
            on_exit = function()
                ctx:finish({
                    llm_output = input.body, is_error = input.is_error,
                    output_limits = { max_lines = 0, trailer = input.trailer },
                })
            end,
        })
        return nil
    end,
})
makima.api.register_tool({
    name = "memoized_partial", description = "closes partial output once",
    schema = { type = "object", properties = { body = { type = "string" } } },
    handler = function(input)
        local partial = require("makima.partial")
        local paints, closes = 0, 0
        local view = {
            append = function() paints = paints + 1 end,
            finish = function() closes = closes + 1 end,
            clear = function() end,
        }
        local limits = { max_lines = 0 }
        local reply = partial.cut(view, input.body, "cancelled", 10, os.time() - 3, limits)
        local repeated = partial.cut(view, "changed", "timeout", 10, os.time(), limits)
        assert(reply == repeated and paints == 1 and closes == 1)
        assert(reply.llm_output == input.body and limits.trailer == nil)
        return reply
    end,
})
"#;

#[test_case::test_case(false; "success")]
#[test_case::test_case(true; "error")]
fn job_exit_callback_uses_deferred_output_limits(is_error: bool) {
    let (reg, host) = builtins_host();
    host.load_source("deferred_callbacks", DEFERRED_CALLBACK_PLUGIN)
        .unwrap();
    let fs = Arc::new(InMemoryFs::new());
    let store = Arc::new(OffloadStore::new(Box::new(InMemoryOffloadBackend::new(
        Arc::clone(&fs),
        PathBuf::from("/deferred-callback-output"),
    ))));
    let mut ctx = fresh_ctx();
    ctx.offload = Some(store);
    let result = exec_with_ctx(
        &reg,
        "deferred_exit",
        json!({
            "body": DEFERRED_CALLBACK_BODY, "is_error": is_error,
            "trailer": DEFERRED_CALLBACK_TRAILER,
        }),
        &ctx,
    );
    assert_eq!(result.is_err(), is_error);
    let output = match result {
        Ok(output) | Err(output) => output,
    };
    assert!(output.ends_with(DEFERRED_CALLBACK_TRAILER), "{output}");
    let files = fs.files();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].1, DEFERRED_CALLBACK_BODY.as_bytes());
}

#[test]
fn partial_cut_memoizes_raw_reply_and_paints_marker_once() {
    let (reg, host) = builtins_host();
    host.load_source("deferred_callbacks", DEFERRED_CALLBACK_PLUGIN)
        .unwrap();
    let fs = Arc::new(InMemoryFs::new());
    let store = Arc::new(OffloadStore::new(Box::new(InMemoryOffloadBackend::new(
        Arc::clone(&fs),
        PathBuf::from("/partial-callback-output"),
    ))));
    let mut ctx = fresh_ctx();
    ctx.offload = Some(store);
    let output = exec_with_ctx(
        &reg,
        "memoized_partial",
        json!({
            "body": DEFERRED_CALLBACK_BODY,
        }),
        &ctx,
    )
    .unwrap_err();
    assert_partial_marker(
        output
            .rsplit_once('\n')
            .map_or(output.as_str(), |(_, marker)| marker),
    );
    let files = fs.files();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].1, DEFERRED_CALLBACK_BODY.as_bytes());
}

/// The store is the host's choice: with an in-memory backend the offloaded
/// output lands in the in-memory map and nowhere on disk.
#[test]
fn bash_large_output_offloads_into_in_memory_store() {
    let (reg, host) = builtins_host();
    let fs = Arc::new(InMemoryFs::new());
    let store_dir = PathBuf::from("/makima-test-state/sessions/offload/s");
    let store = Arc::new(OffloadStore::new(Box::new(InMemoryOffloadBackend::new(
        Arc::clone(&fs),
        store_dir.clone(),
    ))));
    let (ctx, _session) = offload_ctx(&host, &store);

    let err = exec_with_ctx(
        &reg,
        "bash",
        json!({"command": format!("{BIG_BASH_CMD}; exit 3")}),
        &ctx,
    )
    .unwrap_err();
    assert!(err.contains("Exit code: 3"), "{err}");
    let expected: String = (1..=SEQ_LINES).map(|i| format!("{i}\n")).collect();
    let files = fs.files();
    assert_eq!(files.len(), 1);
    let saved = &files[0].0;
    assert!(saved.starts_with(&store_dir), "{}", saved.display());
    assert!(!saved.exists(), "nothing may reach the disk");
    assert_eq!(
        String::from_utf8(files[0].1.clone()).unwrap(),
        expected.trim_end()
    );
}

#[test]
fn compaction_strategies_reserve_names_and_follow_plugin_generations() {
    let host = PluginHost::new(fresh_registry()).unwrap();
    let probe = |check: &str| host.load_source(STRATEGY_PROBE, check);
    let reserved = host
        .load_source(
            STRATEGY_PLUGIN,
            r#"makima.compaction.register("summary", function() end)"#,
        )
        .unwrap_err();
    assert!(
        reserved.to_string().contains(RESERVED_STRATEGY_ERROR),
        "{reserved}"
    );
    host.load_source(
        BUNDLED_STRATEGY_PLUGIN,
        r#"makima.compaction.register("summary", function() return "bundled" end)"#,
    )
    .unwrap();
    host.load_source(
        STRATEGY_PLUGIN,
        r#"makima.compaction.register("pr_first", function() end)"#,
    )
    .unwrap();
    probe(
        r#"
        assert(makima.compaction.get("summary")() == "bundled")
        assert(makima.compaction.get("pr_first") and not makima.compaction.get("pr_second"))
    "#,
    )
    .unwrap();
    let owned = probe(r#"makima.compaction.register("pr_first", function() end)"#).unwrap_err();
    assert!(owned.to_string().contains(STRATEGY_OWNED_ERROR), "{owned}");
    host.load_source(
        STRATEGY_PLUGIN,
        r#"makima.compaction.register("pr_second", function() end)"#,
    )
    .unwrap();
    probe(
        r#"assert(not makima.compaction.get("pr_first") and makima.compaction.get("pr_second"))"#,
    )
    .unwrap();
    host.unload(STRATEGY_PLUGIN).unwrap();
    probe(r#"assert(not makima.compaction.get("pr_second") and makima.compaction.get("summary"))"#)
        .unwrap();
}
