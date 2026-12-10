use crate::support;
use crate::support::BUNDLE;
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
use makima_domain::id::{MakimaId, SessionRef};
use makima_lua::agent_errors::AgentApiError;
use makima_lua::test_support::EventHandleTestExt;
use makima_lua::test_support::bounded;
use makima_lua::test_support::{HANG_GUARD, poll_until_within};
use makima_lua::test_support::{InMemoryFs, InMemoryOffloadBackend, run_command, wait_for_buf};
use makima_lua::test_support::{MAX_INFLIGHT_TOOLS, RESERVED_STRATEGY_ERROR};
use makima_lua::{
    PluginError, PluginHost, SessionRequest, UiAction, WARM_TOOL_CAP, WinCommand, WinEvent,
};
use makima_providers::Model;
#[cfg(unix)]
use rustix::process::{Pid, test_kill_process_group};
use serde_json::{Value, json};
use smol::Timer;
use smol::future::{block_on, or, zip};
use std::borrow::Cow;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

const BASH_PROBE_COMMAND: &str = "printf '%s%s\\n' X Y";

const SHELL_PROBE_OUTPUT: &str = "Ready";

const SHELL_PROBE_ID: &str = "headless-shell-probe";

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

fn fresh_registry() -> Arc<ToolRegistry> {
    Arc::new(ToolRegistry::new())
}

fn builtins_host_with(config: &PluginsConfig) -> (Arc<ToolRegistry>, PluginHost) {
    let reg = fresh_registry();
    let mut host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_builtins(config).unwrap();
    (reg, host)
}

fn builtins_host() -> (Arc<ToolRegistry>, PluginHost) {
    builtins_host_with(&PluginsConfig::from_plugins(HashMap::new()))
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

    let id = makima_domain::id::MakimaId::generate();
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
    ctx.providers = support::test_providers();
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

const NON_STRING_FIELD_SCHEMA: &str = r#"{
    type = "object",
    properties = { count = { type = "integer" } },
    required = { "count" },
}"#;

const PERMISSION_RULE_SRC: &str =
    r#"makima.api.register_permission_rule({ tool = "edit", scope = "/tmp/x/**" })"#;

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

fn json_obj(v: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
    v.as_object().expect("test opts must be an object").clone()
}

/// Generous: every wait below ends on an event, never on the clock, so only
/// an already failing test pays this. Some waits also cover booting a host
/// with every builtin loaded, which a starved CI box can stretch past 30s.
const CANCEL_TEST_TIMEOUT: Duration = Duration::from_secs(120);

/// Assembled by printf so the probe never appears in the command header.
const BASH_PARTIAL_PROBE: &str = "XY";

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
    let mut host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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

fn exec_tool_with_perms(
    perms: makima_lua::PluginPermissions,
    src: &str,
    tool: &str,
    input: serde_json::Value,
) -> Result<String, String> {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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

fn recv_live_buf(
    rx: &flume::Receiver<makima_agent::Envelope>,
    id: &str,
) -> Option<Arc<makima_agent::SharedBuf>> {
    rx.drain().find_map(|env| match env.event {
        makima_agent::AgentEvent::LiveToolBuf { id: got, body } if got == id => Some(body),
        _ => None,
    })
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

mod bash;
mod capabilities;
mod clicks;
mod commands;
mod dispatch;
mod in_memory_host;
mod jobs;
mod output_limits;
mod registration;
mod sandbox;
mod setup;
mod tool_handlers;
mod ui;
