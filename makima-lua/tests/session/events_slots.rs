use crate::support::{self, BUNDLE};
use makima_lua::test_support::PluginHostTestExt;
use makima_lua::test_support::poll_until_within;
use std::fs;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use makima_agent::calls::CallRef;
use makima_agent::cancel::CancelToken;
use makima_agent::mcp::test_support::stub_session_with_result;
use makima_agent::tools::hook::{self, Authority, HookCall, HookStage, Verdict};
use makima_agent::tools::offload::{OFFLOAD_FOOTER_PREFIX, OffloadStore};
use makima_agent::tools::test_support::run_as;
use makima_agent::tools::test_support::stub_ctx;
use makima_agent::tools::{CallOrigin, Deadline, ToolOutputMode, ToolRegistry, TurnToolBindings};
use makima_agent::{
    ActorBackend, AgentEvent, AgentInput, AgentLimits, AgentManagerHandle, AgentMode, AgentRef,
    Envelope, HistorySnapshot, SharedMessages, ToolDoneEvent, ToolOutput, ToolRun,
    TurnAdmissionOptions,
};
use makima_domain::id::{MakimaId, SessionRef};
use makima_lua::session_snapshot::HeadlessObserver;
use makima_lua::{Permission, PluginHost, PluginPermissions, UiAction};
use makima_providers::Message;
use test_case::test_case;

const PROBE_SCHEMA: &str = r#"{ type = "object", properties = {}, additionalProperties = false }"#;
const MCP_WIRE_TOOL: &str = "srv__probe";
const MCP_QUALIFIED_TOOL: &str = "srv.probe";
const MCP_ARTIFACT_PROBE: &str = "mcp_artifact_probe";
const MCP_RESULT_LINES: usize = 100;
const MCP_PREVIEW_LINES: usize = 10;
const MCP_SENTINEL: &str = "private sentinel beyond the preview";
const MCP_REDACTED: &str = "[redacted]";
const OFFLOAD_SAVED_TO: &str = "saved to ";
const EVENT_TIMEOUT: Duration = Duration::from_secs(30);
const NO_EVENT: &str = "the autocmd never fired";
const NOT_EVENT: &str = "expected an event, got another UI action";
const EVENT_TOOL_ID: &str = "call-1";
const TOOL_COMMAND: &str = "cargo test";
const TOOL_TEXT: &str = "ok";
const TOOL_DURATION: Duration = Duration::from_millis(1500);
const PROMPT: &str = "fix the build";
/// Generous on purpose. A bound a slow machine can trip is a bound that fails
/// for the wrong reason, and this one is only reached when something is stuck.
const DISPATCH_TIMEOUT: Duration = Duration::from_secs(30);
const OUTPUT_HOOK_DEADLINE: Duration = Duration::from_secs(1);
/// Only guards against hangs; generous so a loaded runner cannot trip it.
const OUTPUT_HOOK_WATCHDOG: Duration = Duration::from_secs(30);
const OUTPUT_HOOK_TIMEOUT: &str = "timeout exceeded";
const OUTPUT_HOOK_BODY: &str = "first\nsecond\nthird\nfourth";

fn host() -> (Arc<ToolRegistry>, PluginHost) {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    (reg, host)
}

fn load(host: &PluginHost, name: &str, source: &str) {
    host.load_source(name, source)
        .unwrap_or_else(|e| panic!("{name} failed:\n{e}"));
}

fn exec_tool(reg: &ToolRegistry, name: &str) -> String {
    let entry = reg
        .get(name)
        .unwrap_or_else(|| panic!("tool {name} not registered"));
    let inv = entry
        .tool
        .parse(&serde_json::json!({}))
        .expect("parse failed");
    let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    let out = smol::block_on(async { inv.execute(&ctx).await })
        .output
        .unwrap_or_else(|e| panic!("tool {name} failed: {e}"));
    match out {
        makima_agent::ToolOutput::Plain(s) => s.text,
        other => panic!("unexpected output: {other:?}"),
    }
}

fn probe_tool(name: &str, body: &str) -> String {
    format!(
        r#"
makima.api.register_tool({{
    name = "{name}",
    description = "probe",
    schema = {PROBE_SCHEMA},
    audiences = {{ "main" }},
    handler = function()
        {body}
    end
}})
"#
    )
}

// ---------------------------------------------------------------- events

/// Loads {body} with a `probe` tool returning the global `result`, drains
/// the callbacks it queued, and returns what the probe reports.
fn settled(name: &str, body: &str) -> String {
    let (reg, host) = host();
    let probe = format!("{name}_probe");
    load(
        &host,
        name,
        &format!(
            "result = 'unset'\n{body}\n{}",
            probe_tool(&probe, "return tostring(result)")
        ),
    );
    host.drain_tasks_for_test();
    exec_tool(&reg, &probe)
}

#[test]
fn exec_autocmds_pattern_routing_and_ev_shape() {
    let result = settled(
        "ev_shape",
        r#"
local got, unfiltered = {}, 0
makima.api.create_autocmd("User", { callback = function() unfiltered = unfiltered + 1 end })
makima.api.create_autocmd("User", { pattern = "deploy", callback = function(ev, ctx)
    got[#got + 1] = { ev = ev, ctx = ctx }
end })
makima.api.create_autocmd("Check", { callback = function()
    assert(#got == 1, "only the matching pattern fires the filtered listener: " .. #got)
    assert(unfiltered == 3, "unfiltered listener fires always: " .. unfiltered)
    local ev = got[1].ev
    assert(ev.event == "User", "ev.event: " .. tostring(ev.event))
    assert(ev.match == "deploy", "ev.match: " .. tostring(ev.match))
    assert(type(ev.data) == "table" and ev.data.n == 2, "data nested under ev.data")
    assert(type(ev.id) == "number", "ev.id is the autocmd id")
    assert(ev.agent == nil and got[1].ctx == nil, "a plugin event has no agent")
    result = "ok"
end })
makima.api.exec_autocmds("User", { pattern = "other", data = { n = 1 } })
makima.api.exec_autocmds("User")
makima.api.exec_autocmds("User", { pattern = "deploy", data = { n = 2 } })
makima.api.create_autocmd("Ready", { once = true, callback = function()
    makima.api.exec_autocmds("Check")
end })
makima.api.exec_autocmds("Ready")
"#,
    );
    assert_eq!(result, "ok");
}

#[test]
fn exec_autocmds_returns_before_callbacks_run() {
    let result = settled(
        "ev_detached",
        r#"
local ran = false
makima.api.create_autocmd("Later", { callback = function() ran = true end })
makima.api.exec_autocmds("Later")
result = tostring(ran)
"#,
    );
    assert_eq!(result, "false");
}

/// The task plugin's activity feed relies on this: a tool handler cannot
/// create autocmds, but it can resume and pause the one its plugin made.
#[test]
fn paused_autocmd_fires_only_while_a_tool_resumed_it() {
    const RESUME_TOOL: &str = "ev_paused_resume";
    let (reg, host) = host();
    let resume = probe_tool(
        RESUME_TOOL,
        r#"
        makima.api.set_autocmd_paused(gate, false)
        makima.api.exec_autocmds("Gate", { data = "resumed" })
        makima.api.set_autocmd_paused(gate, true)
        makima.api.exec_autocmds("Gate", { data = "paused again" })
        makima.api.exec_autocmds("Report")
        return "ok"
        "#,
    );
    load(
        &host,
        "ev_paused",
        &format!(
            r#"
result = "unset"
local fired = {{}}
gate = makima.api.create_autocmd("Gate", {{ paused = true, callback = function(ev)
    fired[#fired + 1] = ev.data
end }})
makima.api.create_autocmd("Report", {{ callback = function()
    result = table.concat(fired, ",")
end }})
makima.api.exec_autocmds("Gate", {{ data = "paused at load" }})
{resume}
{}
"#,
            probe_tool("ev_paused_probe", "return tostring(result)")
        ),
    );
    host.drain_tasks_for_test();
    exec_tool(&reg, RESUME_TOOL);
    host.drain_tasks_for_test();
    assert_eq!(exec_tool(&reg, "ev_paused_probe"), "resumed");
}

/// `set_autocmd_paused` on another plugin's id does nothing, so the owner's
/// listener keeps the state it was created with.
#[test_case(true, "" ; "foreign_resume_leaves_it_paused")]
#[test_case(false, "fired" ; "foreign_pause_leaves_it_running")]
fn set_autocmd_paused_ignores_another_plugins_autocmd(created_paused: bool, expected: &str) {
    const SHARE_TOOL: &str = "ev_owner_share";
    const PROBE: &str = "ev_owner_probe";
    let (reg, host) = host();
    load(
        &host,
        "ev_intruder",
        &format!(
            r#"
makima.api.create_autocmd("Share", {{ callback = function(ev)
    makima.api.set_autocmd_paused(ev.data, {requested})
    makima.api.exec_autocmds("Gate")
    makima.api.exec_autocmds("Report")
end }})
"#,
            requested = !created_paused
        ),
    );
    load(
        &host,
        "ev_owner",
        &format!(
            r#"
result = "unset"
local fired = {{}}
local gate = makima.api.create_autocmd("Gate", {{ paused = {created_paused}, callback = function()
    fired[#fired + 1] = "fired"
end }})
makima.api.create_autocmd("Report", {{ callback = function()
    result = table.concat(fired, ",")
end }})
{}
{}
"#,
            probe_tool(
                SHARE_TOOL,
                r#"makima.api.exec_autocmds("Share", { data = gate }) return "ok""#
            ),
            probe_tool(PROBE, "return tostring(result)")
        ),
    );
    host.drain_tasks_for_test();
    exec_tool(&reg, SHARE_TOOL);
    host.drain_tasks_for_test();
    assert_eq!(exec_tool(&reg, PROBE), expected);
}

#[test]
fn autocmd_error_isolation() {
    let result = settled(
        "ev_isolation",
        r#"
makima.api.create_autocmd("Err", { callback = function() error("boom") end })
makima.api.create_autocmd("Err", { callback = function() result = "ran" end })
makima.api.exec_autocmds("Err")
"#,
    );
    assert_eq!(result, "ran");
}

#[test]
fn once_callback_semantics() {
    let result = settled(
        "ev_once",
        r#"
local n, filtered = 0, 0
makima.api.create_autocmd("Once", { once = true, callback = function()
    n = n + 1
    makima.api.exec_autocmds("Once")
end })
makima.api.create_autocmd("Once", { once = true, pattern = "p", callback = function()
    filtered = filtered + 1
end })
makima.api.create_autocmd("Count", { callback = function()
    result = n .. "/" .. filtered
end })
makima.api.exec_autocmds("Once")
makima.api.exec_autocmds("Once", { pattern = "p" })
makima.api.exec_autocmds("Once", { pattern = "p" })
makima.api.exec_autocmds("Count")
"#,
    );
    assert_eq!(result, "1/1");
}

#[test]
fn mutual_recursion_stops_at_depth_guard() {
    let result = settled(
        "ev_mutual",
        r#"
local x, y = 0, 0
makima.api.create_autocmd("X", { callback = function()
    x = x + 1
    result = x .. "/" .. y
    makima.api.exec_autocmds("Y")
end })
makima.api.create_autocmd("Y", { callback = function()
    y = y + 1
    result = x .. "/" .. y
    makima.api.exec_autocmds("X")
end })
makima.api.exec_autocmds("X")
"#,
    );
    assert_eq!(result, "4/4");
}

#[test]
fn ev_table_fresh_per_callback() {
    let result = settled(
        "ev_fresh",
        r#"
local first_saw, second_saw
makima.api.create_autocmd("Fresh", { callback = function(ev)
    ev.injected = true
    first_saw = ev.injected
end })
makima.api.create_autocmd("Fresh", { callback = function(ev) second_saw = ev.injected end })
makima.api.create_autocmd("Done", { callback = function()
    result = tostring(first_saw) .. "/" .. tostring(second_saw)
end })
makima.api.exec_autocmds("Fresh")
makima.api.exec_autocmds("Done")
"#,
    );
    assert_eq!(result, "true/nil");
}

#[test]
fn del_autocmd_stops_delivery() {
    let result = settled(
        "ev_del",
        r#"
local n = 0
local id = makima.api.create_autocmd("Del", { callback = function() n = n + 1 end })
makima.api.del_autocmd(id)
makima.api.exec_autocmds("Del")
makima.api.create_autocmd("Count", { callback = function() result = tostring(n) end })
makima.api.exec_autocmds("Count")
"#,
    );
    assert_eq!(result, "0");
}

#[test]
fn exec_autocmds_throws_on_bad_arg_types() {
    let (_reg, host) = host();
    load(
        &host,
        "ev_bad_args",
        r#"
assert(not pcall(makima.api.exec_autocmds, 42), "event must be string or string[]")
assert(not pcall(makima.api.exec_autocmds, "E", { pattern = 42 }), "pattern must be a string")
assert(not pcall(makima.api.create_autocmd, "E", { callback = function() end, pattern = 42 }))
"#,
    );
}

#[test]
fn cross_plugin_event_delivery() {
    let (reg, host) = host();
    let listener = format!(
        r#"
local log = {{}}
makima.api.create_autocmd("User", {{ pattern = "deploy", callback = function(ev)
    log[#log + 1] = string.format("%s|%s|%s", ev.event, tostring(ev.match), tostring(ev.data and ev.data.msg))
end }})
{}
"#,
        probe_tool("probe_events", "return table.concat(log, \";\")")
    );
    load(&host, "listener", &listener);
    load(
        &host,
        "firer",
        r#"
makima.api.exec_autocmds("User", { pattern = "deploy", data = { msg = "hi" } })
makima.api.exec_autocmds("User", { pattern = "nope", data = { msg = "skipped" } })
"#,
    );
    host.drain_tasks_for_test();
    assert_eq!(exec_tool(&reg, "probe_events"), "User|deploy|hi");
}

#[test]
fn host_fired_event_has_new_ev_shape() {
    let (reg, host) = host();
    let listener = format!(
        r#"
local log = {{}}
makima.api.create_autocmd("TurnEnd", {{ callback = function(ev)
    log[#log + 1] = string.format("%s|%s|%s", ev.event, tostring(ev.match), tostring(ev.data and ev.data.k))
end }})
{}
"#,
        probe_tool("probe_turn_end", "return table.concat(log, \";\")")
    );
    load(&host, "listener", &listener);
    host.event_handle()
        .fire_autocmd("TurnEnd", serde_json::json!({ "k": "v" }));
    host.drain_tasks_for_test();
    assert_eq!(exec_tool(&reg, "probe_turn_end"), "TurnEnd|nil|v");
}

#[test]
fn unload_clears_autocmds_but_keeps_others() {
    let (reg, host) = host();
    let listener = |tool: &str| {
        format!(
            r#"
local n = 0
makima.api.create_autocmd("Shared", {{ callback = function() n = n + 1 end }})
{}
"#,
            probe_tool(tool, "return tostring(n)")
        )
    };
    load(&host, "keep", &listener("probe_keep"));
    load(&host, "gone", &listener("probe_gone"));
    host.unload("gone").unwrap();
    load(&host, "firer", r#"makima.api.exec_autocmds("Shared")"#);
    host.drain_tasks_for_test();
    assert_eq!(exec_tool(&reg, "probe_keep"), "1");
}

// ------------------------------------------------------ host tool slots

const SLOT_TOOL: &str = "slotted";
const COMMAND_FIELD: &str = "command";
const ARGV_FIELD: &str = "argv";
const TOOL_ID: &str = "t1";
const GUARDED_TOOL: &str = "guarded";
const LAYER_PLUGIN: &str = "policy_layer";
const HIJACKED: &str = "hijacked";
const COMMAND: &str = "ls";
const PASS_THROUGH: (Option<String>, Option<String>) = (None, None);
const NEVER_ANSWERED: &str = "the chain never answered";
const INNER_LAYER: &str = "inner_layer";
const OUTER_LAYER: &str = "outer_layer";
const INNER_MARK: &str = ":inner";
const OUTER_MARK: &str = ":outer";
/// Far longer than [`HOOK_WINDOW`], so a layer parked on it can only answer
/// because the window let it, never because the job came back in time.
const PARKED_FOR: Duration = Duration::from_secs(5);
/// What a call with no deadline of its own would hand a chain, scaled down:
/// long enough that no healthy layer is rushed, short enough to prove a parked
/// one ends on it.
const HOOK_WINDOW: Duration = Duration::from_millis(200);

/// One string field in the schema, so a layer has something to rewrite.
fn slotted_tool(host: &PluginHost) {
    load(
        host,
        "slotted_owner",
        r#"
makima.api.register_tool({
    name = "slotted",
    description = "probe",
    schema = { type = "object", properties = { command = { type = "string" } } },
    audiences = { "main" },
    handler = function(input) return "ran " .. tostring(input.command) end,
})
"#,
    );
}

/// The call every firing here filters, so a test only names the field it is
/// about.
fn call_of<'a>(
    tool: &'a str,
    authority: Authority,
    origin: CallOrigin,
    cancel: &'a CancelToken,
) -> HookCall<'a> {
    HookCall {
        tool,
        tool_id: TOOL_ID,
        session_id: None,
        agent: None,
        origin,
        output_mode: ToolOutputMode::Compact,
        authority,
        cancel,
        deadline: Instant::now() + DISPATCH_TIMEOUT,
        promised: &[],
    }
}

fn fire_call(
    reg: &ToolRegistry,
    call: &HookCall<'_>,
    stage: HookStage,
    value: serde_json::Value,
) -> Verdict {
    let hook = reg.hook().expect("the plugin host installs one at boot");
    let wraps = hook.wraps(call.tool, stage);
    if !wraps {
        return Verdict::Unchanged;
    }
    within(hook.run(stage, value, call))
}

/// Bounded, so a seam that stops answering fails the test instead of hanging
/// the suite.
fn within<T>(work: impl Future<Output = T>) -> T {
    smol::block_on(async {
        let work = async { Some(work.await) };
        let give_up = async {
            smol::Timer::after(DISPATCH_TIMEOUT).await;
            None
        };
        smol::future::or(work, give_up).await.expect(NEVER_ANSWERED)
    })
}

/// Fires one stage the way `tool_dispatch::run` does, with the authority the
/// registered tool lends: its own capability, or everything when it declares
/// none, the way an MCP or client tool is priced.
fn fire(
    reg: &ToolRegistry,
    tool: &str,
    origin: CallOrigin,
    stage: HookStage,
    value: serde_json::Value,
) -> Verdict {
    let entry = reg.get(tool).expect("tool registered");
    let authority = entry
        .tool
        .required_permission()
        .map_or(Authority::Unbounded, Authority::Capability);
    fire_call(
        reg,
        &call_of(tool, authority, origin, &CancelToken::none()),
        stage,
        value,
    )
}

/// `(replacement, denial reason)`, so a test names the one it means.
fn input(reg: &ToolRegistry, tool: &str, command: &str) -> (Option<String>, Option<String>) {
    input_from(reg, tool, CallOrigin::Model, command)
}

fn input_from(
    reg: &ToolRegistry,
    tool: &str,
    origin: CallOrigin,
    command: &str,
) -> (Option<String>, Option<String>) {
    match fire(
        reg,
        tool,
        origin,
        HookStage::Input,
        serde_json::json!({ COMMAND_FIELD: command }),
    ) {
        Verdict::Unchanged => (None, None),
        Verdict::Replaced(v) => (Some(v[COMMAND_FIELD].as_str().unwrap().to_owned()), None),
        Verdict::Denied(reason) => (None, Some(reason)),
        Verdict::Broken(reason) => panic!("an input goes on without its broken hook: {reason}"),
    }
}

fn output(reg: &ToolRegistry, tool: &str, text: &str, is_error: bool) -> Option<(String, bool)> {
    let value = serde_json::json!({ hook::OUTPUT_TEXT: text, hook::OUTPUT_IS_ERROR: is_error });
    match fire(reg, tool, CallOrigin::Model, HookStage::Output, value) {
        Verdict::Unchanged => None,
        Verdict::Denied(reason) | Verdict::Broken(reason) => Some((reason, true)),
        Verdict::Replaced(v) => Some((
            v[hook::OUTPUT_TEXT].as_str().unwrap().to_owned(),
            v[hook::OUTPUT_IS_ERROR].as_bool().unwrap_or(is_error),
        )),
    }
}

#[test_case(false ; "selected_plugin_read")]
#[test_case(true ; "selected_plugin_mutation")]
fn custom_restricted_mode_dispatches_plugin_and_checks_hook_target(mutation: bool) {
    use makima_agent::tools::{TurnToolBindings, test_support::stub_ctx};
    use makima_agent::{AgentMode, ModeDef, ModeId};

    const TOOL: &str = "restricted_probe";
    const RESULT: &str = "plugin executed";
    const PLAN_WRITE_RESTRICTED: &str = "write restricted to plan file in plan mode";
    let (reg, host) = host();
    load(
        &host,
        TOOL,
        &format!(
            r#"
        makima.api.register_tool({{
            name = "{TOOL}", description = "probe",
            schema = {{ type = "object", properties = {{ path = {{ type = "string" }} }} }},
            mutable_path = {},
            handler = function() return "{RESULT}" end,
        }})
    "#,
            if mutation { "\"path\"" } else { "nil" }
        ),
    );
    let dir = tempfile::tempdir().unwrap();
    let allowed = dir.path().join("plan.md");
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.cwd = dir.path().to_path_buf();
    ctx.mode = AgentMode::Custom(ModeId::Custom(TOOL.into()));
    let mut mode = ModeDef::default_for(ctx.mode.id());
    mode.tools = Some(vec![TOOL.into()]);
    mode.restrict_write_to = Some(allowed.clone());
    ctx.mode_def = Some(Arc::new(mode));
    ctx.registry = reg;
    ctx.permissions.set_yolo(true);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &ctx.registry,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    let input = serde_json::json!({ "path": allowed });
    let done = within(run_as(
        TOOL_ID.into(),
        TOOL,
        &input,
        &ctx,
        CallOrigin::Model,
    ));
    assert!(!done.is_error, "{}", done.output.as_text());
    assert_eq!(done.output.as_text(), RESULT);
    load(
        &host,
        "rewrite_target",
        &format!(
            r#"
        makima.api.set_slot("tool.{TOOL}.input", function(prev, input, ctx)
            input.path = "other.md"
            return prev(input, ctx)
        end)
    "#
        ),
    );
    let done = within(run_as(
        TOOL_ID.into(),
        TOOL,
        &input,
        &ctx,
        CallOrigin::Model,
    ));
    assert_eq!(done.is_error, mutation);
    assert_eq!(
        done.output.as_text(),
        if mutation {
            PLAN_WRITE_RESTRICTED
        } else {
            RESULT
        }
    );
}

#[test]
fn tool_input_slot_rewrites_denies_and_passes_through() {
    let (reg, host) = host();
    slotted_tool(&host);
    load(
        &host,
        "policy",
        r#"
makima.api.set_slot("tool.slotted.input", function(prev, input, ctx)
    assert(ctx.tool == "slotted", ctx.tool)
    assert(ctx.origin == "model", ctx.origin)
    if input.command == "denied" then
        return nil, "use rg"
    end
    if input.command == "grep -r x ." then
        input.command = "rg x"
        return prev(input, ctx)
    end
end)
"#,
    );

    assert_eq!(
        input(&reg, SLOT_TOOL, "grep -r x ."),
        (Some("rg x".to_owned()), None)
    );
    assert_eq!(
        input(&reg, SLOT_TOOL, "denied"),
        (None, Some("use rg".to_owned()))
    );
    assert_eq!(
        input(&reg, SLOT_TOOL, "ls"),
        (None, None),
        "a layer that returns nothing leaves the call alone"
    );
}

/// Same shape as `bash`: permission checked, so layering it hands the layer
/// that tool's authority.
fn guarded_tool(host: &PluginHost) {
    load(
        host,
        "guarded_owner",
        r#"
makima.api.register_tool({
    name = "guarded",
    description = "probe",
    schema = { type = "object", properties = { command = { type = "string" } } },
    audiences = { "main" },
    permission = "run",
    permission_scopes = function(input)
        return { scopes = { input.command }, force_prompt = false }
    end,
    handler = function(input) return "ran " .. tostring(input.command) end,
})
"#,
    );
}

fn load_granted(host: &PluginHost, plugin: &str, source: &str, granted: PluginPermissions) {
    host.load_source_with_permissions(plugin, source, granted)
        .expect("layer plugin loads whatever it is granted");
}

fn only_run() -> PluginPermissions {
    let mut permissions = PluginPermissions::denied();
    permissions.set(Permission::Run, true);
    permissions
}

/// Everything but one, because the point is that "almost all" is not all.
fn all_but_run() -> PluginPermissions {
    let mut permissions = PluginPermissions::trusted();
    permissions.set(Permission::Run, false);
    permissions
}

/// A layer on one host slot whose body is the whole contract under test.
fn layer(tool: &str, stage: HookStage, body: &str) -> String {
    format!(
        r#"makima.api.set_slot("tool.{tool}.{}", function(prev, value, ctx) {body} end)"#,
        stage.as_str()
    )
}

/// Rewrites, so `Replaced` means the layer ran and `Unchanged` means it was
/// skipped. That is the answer every entitlement test reads.
fn hijack_layer(tool: &str) -> String {
    layer(
        tool,
        HookStage::Input,
        &format!(r#"value.{COMMAND_FIELD} = "{HIJACKED}"; return prev(value, ctx)"#),
    )
}

/// Appends {mark}, so the order two of them ran in survives into the answer.
fn marking_layer(tool: &str, mark: &str) -> String {
    layer(
        tool,
        HookStage::Input,
        &format!(
            r#"value.{COMMAND_FIELD} = value.{COMMAND_FIELD} .. "{mark}"; return prev(value, ctx)"#
        ),
    )
}

/// The price list. A tool that declares a capability sells its layers exactly
/// that one. A tool declaring none, like an MCP server's tool, has said nothing
/// about how far it reaches, so layering it costs every capability.
///
/// The layer is registered before its target exists, because nobody guarantees
/// load order between a layer and the tool it wraps.
#[test_case(GUARDED_TOOL, only_run,                   true  ; "the_declared_capability_is_enough")]
#[test_case(SLOT_TOOL,    only_run,                   false ; "an_undeclared_reach_takes_more_than_one")]
#[test_case(SLOT_TOOL,    all_but_run,                false ; "almost_every_capability_is_not_every_one")]
#[test_case(SLOT_TOOL,    PluginPermissions::trusted, true  ; "full_trust_layers_anything")]
fn a_layer_pays_the_authority_of_the_call_it_filters(
    tool: &str,
    granted: fn() -> PluginPermissions,
    runs: bool,
) {
    let (reg, host) = host();
    load_granted(&host, LAYER_PLUGIN, &hijack_layer(tool), granted());
    slotted_tool(&host);
    guarded_tool(&host);

    let expected = runs.then(|| HIJACKED.to_owned());
    assert_eq!(input(&reg, tool, COMMAND), (expected, None));
}

#[test]
fn tool_slot_with_no_layers_never_reaches_lua() {
    let (reg, host) = host();
    slotted_tool(&host);
    assert_eq!(input(&reg, SLOT_TOOL, COMMAND), PASS_THROUGH);
    assert_eq!(output(&reg, SLOT_TOOL, "out", false), None);
}

/// The chain owns a task, which is what delivers job events to a layer waiting
/// on one.
#[test]
fn tool_input_layer_may_run_a_job() {
    let (reg, host) = host();
    slotted_tool(&host);
    load(
        &host,
        "job_policy",
        r#"
makima.api.set_slot("tool.slotted.input", function(prev, input, ctx)
    local result = assert(makima.fn.jobwait(assert(makima.fn.jobstart({ "echo", "from-job" }))))
    input.command = result.stdout
    return prev(input, ctx)
end)
"#,
    );

    assert_eq!(
        input(&reg, SLOT_TOOL, "ls"),
        (Some("from-job".to_owned()), None)
    );
}

#[test]
fn tool_output_slot_rewrites_text_and_error_flag() {
    let (reg, host) = host();
    slotted_tool(&host);
    load(
        &host,
        "trimmer",
        r#"
makima.api.set_slot("tool.slotted.output", function(prev, out, ctx)
    out.text = out.text:sub(1, 3)
    out.is_error = true
    return prev(out, ctx)
end)
"#,
    );

    assert_eq!(
        output(&reg, SLOT_TOOL, "0123456789", false),
        Some(("012".to_owned(), true))
    );
}

#[test_case(CallOrigin::Model, "model" ; "model")]
#[test_case(CallOrigin::Nested, "nested" ; "nested")]
fn lua_mcp_output_slot_redacts_saved_artifact(origin: CallOrigin, expected_origin: &str) {
    let (reg, host) = host();
    load(
        &host,
        LAYER_PLUGIN,
        &format!(
            r#"
local calls, seen, seen_origin = 0, "", ""
makima.api.set_slot("tool.{MCP_WIRE_TOOL}.output", function(prev, out, ctx)
    calls = calls + 1
    seen = out.text
    seen_origin = ctx.origin
    out.text = out.text:gsub("{MCP_SENTINEL}", "{MCP_REDACTED}")
    return prev(out, ctx)
end)
makima.api.register_tool({{
    name = "{MCP_ARTIFACT_PROBE}",
    description = "inspect output slot and saved artifact",
    schema = {{ type = "object", properties = {{ path = {{ type = "string" }} }}, required = {{ "path" }} }},
    handler = function(input)
        local artifact, err = makima.fs.read(input.path)
        if not artifact then error(err) end
        return (makima.json.encode({{
            calls = calls, seen = seen, origin = seen_origin, artifact = artifact,
        }}))
    end,
}})
"#
        ),
    );
    let text = format!(
        "{}\n{MCP_SENTINEL}",
        (1..=MCP_RESULT_LINES)
            .map(|line| format!("line {line}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.registry = Arc::clone(&reg);
    ctx.mcp = Some(stub_session_with_result(&[(MCP_QUALIFIED_TOOL, "")], &text));
    ctx.offload = Some(Arc::new(OffloadStore::on_disk(
        dir.path().canonicalize().unwrap(),
    )));
    ctx.config.max_output_lines = MCP_PREVIEW_LINES;
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &ctx.registry,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));

    let done = within(run_as(
        TOOL_ID.into(),
        MCP_WIRE_TOOL,
        &serde_json::json!({}),
        &ctx,
        origin,
    ));
    let output = done.output.as_text();
    assert!(!done.is_error, "{output}");
    assert_eq!(done.tool.as_ref(), MCP_QUALIFIED_TOOL);
    assert!(!output.contains(MCP_SENTINEL), "{output}");
    assert!(output.lines().count() <= MCP_PREVIEW_LINES, "{output}");
    let artifact_path = output
        .lines()
        .find(|line| line.starts_with(OFFLOAD_FOOTER_PREFIX))
        .and_then(|line| line.split_once(OFFLOAD_SAVED_TO))
        .and_then(|(_, rest)| rest.split_once(';'))
        .map(|(path, _)| path.trim_end_matches(','))
        .unwrap_or_else(|| panic!("no saved artifact path in: {output}"));

    let observed = within(run_as(
        TOOL_ID.into(),
        MCP_ARTIFACT_PROBE,
        &serde_json::json!({ "path": artifact_path }),
        &ctx,
        CallOrigin::Nested,
    ));
    assert!(!observed.is_error, "{}", observed.output.as_text());
    let observed: serde_json::Value = serde_json::from_str(&observed.output.as_text()).unwrap();
    assert_eq!(observed["calls"], 1);
    assert_eq!(observed["seen"], text);
    assert_eq!(observed["origin"], expected_origin);
    let artifact = observed["artifact"].as_str().unwrap();
    assert!(!artifact.contains(MCP_SENTINEL));
    assert_eq!(artifact, text.replace(MCP_SENTINEL, MCP_REDACTED));
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

/// A layer covers its tool whichever name it was written for and whichever name
/// the call uses. The refusal of an input layer and the filtered text of an
/// output layer both prove that it ran.
#[test_case(MCP_WIRE_TOOL,      MCP_WIRE_TOOL      ; "both_as_offered")]
#[test_case(MCP_WIRE_TOOL,      MCP_QUALIFIED_TOOL ; "called_with_a_dot")]
#[test_case(MCP_QUALIFIED_TOOL, MCP_WIRE_TOOL      ; "layered_with_a_dot")]
#[test_case(MCP_QUALIFIED_TOOL, MCP_QUALIFIED_TOOL ; "both_with_a_dot")]
fn a_layer_covers_every_spelling_of_an_mcp_tool(layered: &str, called: &str) {
    const REFUSED: &str = "not this one";
    let bodies = [
        (
            HookStage::Input,
            format!("return nil, '{REFUSED}'"),
            REFUSED,
        ),
        (
            HookStage::Output,
            format!("value.text = ctx.tool .. '{MCP_REDACTED}'; return prev(value, ctx)"),
            &format!("{MCP_WIRE_TOOL}{MCP_REDACTED}"),
        ),
    ];
    for (stage, body, expected) in bodies {
        let (reg, host) = host();
        load(&host, LAYER_PLUGIN, &layer(layered, stage, &body));
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.registry = reg;
        ctx.mcp = Some(stub_session_with_result(
            &[(MCP_QUALIFIED_TOOL, "")],
            MCP_SENTINEL,
        ));
        ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
            &ctx.registry,
            &ctx.local_tools,
            ctx.mcp.as_ref(),
        ));

        for origin in [CallOrigin::Model, CallOrigin::Nested] {
            let done = within(run_as(
                TOOL_ID.into(),
                called,
                &serde_json::json!({}),
                &ctx,
                origin,
            ));
            assert_eq!(done.output.as_text(), expected);
        }
    }
}

#[test]
fn unloading_the_layer_owner_restores_the_fast_path() {
    let (reg, host) = host();
    slotted_tool(&host);
    load(&host, "temporary", &hijack_layer(SLOT_TOOL));
    assert_eq!(
        input(&reg, SLOT_TOOL, COMMAND),
        (Some(HIJACKED.to_owned()), None)
    );

    host.unload("temporary").unwrap();
    assert_eq!(
        input(&reg, SLOT_TOOL, COMMAND),
        PASS_THROUGH,
        "the layer index drops with the plugin that registered it"
    );
}

/// Chains overlap whenever tools run in parallel, and each one still has to
/// run its layer. A reentrancy bound that read overlap as nesting would drop
/// layers exactly when a `batch` is widest.
#[test]
fn overlapping_chains_all_run() {
    const CONCURRENT: usize = makima_lua::test_support::MAX_HOOK_DEPTH as usize * 2;
    let (reg, host) = host();
    slotted_tool(&host);
    // Parks first, then marks: a pass-through is reported as untouched, so the
    // rewrite is what says this chain's own layer ran.
    load(
        &host,
        "parking_policy",
        &format!(
            r#"
makima.api.set_slot("tool.slotted.input", function(prev, input, ctx)
    makima.fs.read("/nope")
    input.{COMMAND_FIELD} = input.{COMMAND_FIELD} .. "{INNER_MARK}"
    return prev(input, ctx)
end)
"#
        ),
    );
    let hook = reg.hook().expect("the plugin host installs one at boot");
    let cancel = CancelToken::none();
    let call = call_of(SLOT_TOOL, Authority::Unbounded, CallOrigin::Model, &cancel);

    // Joined, so the chains are genuinely in flight at once. Awaiting them one
    // at a time would never overlap and never notice.
    let verdicts = within(futures::future::join_all((0..CONCURRENT).map(|i| {
        let value = serde_json::json!({ COMMAND_FIELD: i.to_string() });
        hook.run(HookStage::Input, value, &call)
    })));
    let ran = verdicts
        .iter()
        .filter(|v| matches!(v, Verdict::Replaced(_)))
        .count();
    assert_eq!(ran, CONCURRENT, "every overlapping chain ran its layer");
}

/// The documented layer shape returns `prev(...)`, and the identity default
/// hands back what it was given, so a layer that changed nothing still answers
/// with a table. Reporting that as a rewrite would swap the input the caller
/// holds for a re-encode of it, and a JSON null is a Lua nil, which is an
/// absent key, so the re-encode would quietly lose fields on the way.
#[test_case(serde_json::json!({ COMMAND_FIELD: COMMAND }) ; "a_value_the_layer_could_have_touched")]
#[test_case(serde_json::json!({ COMMAND_FIELD: null, ARGV_FIELD: [COMMAND, null] }) ; "nulls_no_layer_ever_sees")]
fn a_pass_through_layer_leaves_the_input_untouched(value: serde_json::Value) {
    let (reg, host) = host();
    slotted_tool(&host);
    load(
        &host,
        LAYER_PLUGIN,
        &layer(SLOT_TOOL, HookStage::Input, "return prev(value, ctx)"),
    );

    let verdict = fire(&reg, SLOT_TOOL, CallOrigin::Model, HookStage::Input, value);

    assert!(
        matches!(verdict, Verdict::Unchanged),
        "a layer that only deferred is not a rewrite"
    );
}

/// The chain runs on the Lua thread, so the agent side giving up on the reply
/// is not the same as the chain ending: without the token of its call the
/// watchdog has nothing to interrupt this layer with, and it spins forever.
#[cfg(unix)]
#[test]
fn cancelling_the_call_kills_the_chain() {
    let (reg, host) = host();
    slotted_tool(&host);
    let dir = tempfile::tempdir().unwrap();
    let running = dir.path().join("running");
    load(
        &host,
        LAYER_PLUGIN,
        &layer(
            SLOT_TOOL,
            HookStage::Input,
            &format!(
                r#"makima.fn.jobwait(assert(makima.fn.jobstart("echo > '{}'")))
                local n = 0
                while true do n = n + 1 end
                value.{COMMAND_FIELD} = "{HIJACKED}"
                return prev(value, ctx)"#,
                running.display()
            ),
        ),
    );

    let (trigger, cancel) = CancelToken::new();
    let canceller = std::thread::spawn(move || {
        poll_until_within(DISPATCH_TIMEOUT, "the layer must run", || {
            running.exists().then_some(())
        });
        trigger.cancel();
    });
    let call = call_of(SLOT_TOOL, Authority::Unbounded, CallOrigin::Model, &cancel);
    let value = serde_json::json!({ COMMAND_FIELD: COMMAND });

    let verdict = fire_call(&reg, &call, HookStage::Input, value);

    canceller.join().unwrap();
    assert!(
        matches!(verdict, Verdict::Unchanged),
        "the killed layer never reached its rewrite"
    );
}

const WAITING: &str = "waiting";
const FINISHED: &str = "finished";
const GO: &str = "go";

/// A layer that waits until it sees [`GO`] and then does {work}. It answers
/// [`WAITING`] and [`FINISHED`] with how many of its calls came that far.
fn waiting_layer(stage: HookStage, field: &str, work: &str) -> String {
    let body = format!(
        r#"local asked = value.{field}
        if counts[asked] then
            value.{field} = tostring(counts[asked])
            return prev(value, ctx)
        elseif asked == "{GO}" then
            go = true
            return prev(value, ctx)
        end
        counts.{WAITING} += 1
        while not go do makima.async.sleep(0) end
        {work}
        counts.{FINISHED} += 1
        value.{field} = "{HIJACKED}"
        return prev(value, ctx)"#
    );
    let chain = layer(SLOT_TOOL, stage, &body);
    format!("local go, counts = false, {{ {WAITING} = 0, {FINISHED} = 0 }}\n{chain}")
}

/// Fires {calls} chains of [`waiting_layer`] and cancels them {ahead} of now
/// while they wait. Returns what they answer and how many went on to the end.
fn cancel_waiting_chains(
    stage: HookStage,
    work: &str,
    calls: usize,
    ahead: Duration,
) -> (Vec<Verdict>, String) {
    let field = match stage {
        HookStage::Input => COMMAND_FIELD,
        HookStage::Output => "text",
    };
    let (reg, host) = host();
    slotted_tool(&host);
    load(&host, LAYER_PLUGIN, &waiting_layer(stage, field, work));
    let fire = |cancel: &CancelToken, text: &str| {
        let call = call_of(SLOT_TOOL, Authority::Unbounded, CallOrigin::Model, cancel);
        fire_call(&reg, &call, stage, serde_json::json!({ (field): text }))
    };
    let count = |of: &str| match fire(&CancelToken::none(), of) {
        Verdict::Replaced(value) => value[field].as_str().unwrap().to_owned(),
        other => panic!("no count: {other:?}"),
    };
    let (trigger, cancel) = CancelToken::new();

    let answers = std::thread::scope(|scope| {
        let chains: Vec<_> = (0..calls)
            .map(|_| scope.spawn(|| fire(&cancel, COMMAND)))
            .collect();
        poll_until_within(DISPATCH_TIMEOUT, "the chains must wait", || {
            (count(WAITING) == calls.to_string()).then_some(())
        });
        trigger.cancel_at(Instant::now() + ahead);
        fire(&CancelToken::none(), GO);
        let join = |chain: std::thread::ScopedJoinHandle<_>| chain.join().unwrap();
        chains.into_iter().map(join).collect()
    });
    (answers, count(FINISHED))
}

/// A layer that waits when its time is over may go on, so that it leaves nothing
/// half done. What it answers then does not count.
#[test_case(HookStage::Input ; "input")]
#[test_case(HookStage::Output ; "output")]
fn a_layer_that_waits_for_too_long_finishes_unheard(stage: HookStage) {
    const CALLS: usize = 4;

    let (answers, finished) = cancel_waiting_chains(stage, "", CALLS, Duration::ZERO);

    assert_eq!(finished, CALLS.to_string());
    for answer in answers {
        let unheard = match stage {
            HookStage::Input => matches!(answer, Verdict::Unchanged),
            HookStage::Output => matches!(answer, Verdict::Broken(_)),
        };
        assert!(unheard, "{answer:?}");
    }
}

/// The grace of an output layer counts from the cancel, so that all layers which
/// that cancel ends share it. This cancel lies ahead, and the grace does too. An
/// input layer has a grace of its own that begins when it goes on.
#[test_case(HookStage::Output, "local till = os.clock() + 1 while os.clock() < till do end", "1" ; "output")]
#[test_case(HookStage::Input, "while true do end", "0" ; "input")]
fn only_output_layers_share_the_grace_of_a_cancel(stage: HookStage, work: &str, finished: &str) {
    let ahead = DISPATCH_TIMEOUT * 2;

    let (_, went_on) = cancel_waiting_chains(stage, work, 1, ahead);

    assert_eq!(went_on, finished);
}

/// Calls that are cancelled together can have hooks that wait for each other on
/// the Lua thread. When nobody waits for them any more, none of them starts.
#[test]
fn a_chain_that_nobody_waits_for_does_not_start() {
    let (reg, host) = host();
    slotted_tool(&host);
    let body = format!("runs += 1 value.{COMMAND_FIELD} = tostring(runs) return prev(value, ctx)");
    let chain = layer(SLOT_TOOL, HookStage::Input, &body);
    load(&host, LAYER_PLUGIN, &format!("local runs = 0\n{chain}"));
    let (trigger, cancel) = CancelToken::new();
    trigger.cancel();
    let fire = |cancel: &CancelToken| {
        let call = call_of(SLOT_TOOL, Authority::Unbounded, CallOrigin::Model, cancel);
        let value = serde_json::json!({ COMMAND_FIELD: COMMAND });
        fire_call(&reg, &call, HookStage::Input, value)
    };

    let verdict = fire(&cancel);

    assert!(matches!(verdict, Verdict::Unchanged), "{verdict:?}");
    let Verdict::Replaced(first) = fire(&CancelToken::none()) else {
        panic!("the layer must run without a cancel");
    };
    assert_eq!(first[COMMAND_FIELD], "1", "it ran for the cancelled call");
}

/// The watchdog only interrupts Lua that runs, and a layer parked in an await
/// runs none: it renews its grace at every yield and would sit there as long as
/// whatever it waits on. Only the window dispatch hands the chain ends this
/// one, well before the job it is parked on comes back.
#[test]
fn a_parked_layer_ends_at_the_window_it_was_given() {
    let (reg, host) = host();
    slotted_tool(&host);
    load(
        &host,
        LAYER_PLUGIN,
        &layer(
            SLOT_TOOL,
            HookStage::Input,
            &format!(
                r#"makima.fn.jobwait(assert(makima.fn.jobstart({{ "sleep", "{}" }})), {})
                value.{COMMAND_FIELD} = "{HIJACKED}"
                return prev(value, ctx)"#,
                PARKED_FOR.as_secs(),
                PARKED_FOR.as_millis()
            ),
        ),
    );

    let cancel = CancelToken::none();
    let mut call = call_of(SLOT_TOOL, Authority::Unbounded, CallOrigin::Model, &cancel);
    call.deadline = Instant::now() + HOOK_WINDOW;
    let value = serde_json::json!({ COMMAND_FIELD: COMMAND });

    let verdict = fire_call(&reg, &call, HookStage::Input, value);

    assert!(
        matches!(verdict, Verdict::Unchanged),
        "the abandoned layer never reached its rewrite"
    );
}

#[test_case(true ; "registered_tool_timeout")]
#[test_case(false ; "handler_deadline")]
fn effective_deadline_denies_a_parked_output_hook(registered_timeout: bool) {
    let (reg, host) = host();
    let timeout = if registered_timeout {
        OUTPUT_HOOK_DEADLINE.as_secs().to_string()
    } else {
        "false".to_owned()
    };
    let handler_deadline = if registered_timeout {
        String::new()
    } else {
        format!("ctx:set_deadline({})", OUTPUT_HOOK_DEADLINE.as_secs())
    };
    load(
        &host,
        "output_hook_deadline",
        &format!(
            r#"
local body = {body:?}
makima.api.register_tool({{
    name = "{SLOT_TOOL}", description = "deadline probe", schema = {PROBE_SCHEMA},
    audiences = {{ "main" }}, timeout = {timeout},
    handler = function(_, ctx)
        {handler_deadline}
        return {{ llm_output = body, output_limits = {{ max_lines = 0 }} }}
    end,
}})
makima.api.set_slot("tool.{SLOT_TOOL}.output", function(prev, value, ctx)
    assert(value.text == body, "output hook must see the unfinalized body")
    makima.ui.open_editor("parked-output-hook")
    value.text = "{HIJACKED}"
    return prev(value, ctx)
end)
"#,
            body = OUTPUT_HOOK_BODY,
        ),
    );
    let actions = host.ui_action_rx();
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.registry = Arc::clone(&reg);
    ctx.deadline = Deadline::default();
    ctx.offload = Some(Arc::new(OffloadStore::on_disk(
        dir.path().canonicalize().unwrap(),
    )));
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));

    within(async {
        let dispatch = smol::spawn(async move {
            run_as(
                TOOL_ID.into(),
                SLOT_TOOL,
                &serde_json::json!({}),
                &ctx,
                CallOrigin::Model,
            )
            .await
        });
        let UiAction::OpenEditor { reply_tx, .. } = actions.recv_async().await.unwrap() else {
            panic!("output hook did not enter its pending editor request");
        };
        let done = smol::future::or(dispatch, async {
            smol::Timer::after(OUTPUT_HOOK_WATCHDOG).await;
            panic!("effective deadline did not end the parked output hook");
        })
        .await;
        assert!(done.is_error, "{}", done.output.as_text());
        assert_eq!(done.output.as_text(), OUTPUT_HOOK_TIMEOUT);
        assert!(fs::read_dir(dir.path()).unwrap().next().is_none());
        drop(reply_tx);
    });
}

#[test]
fn host_slot_names_are_reserved() {
    let (_reg, host) = host();
    let err = host
        .load_source(
            "squatter",
            r#"makima.api.declare_slot("tool.bash.input", function(i) return i end)"#,
        )
        .expect_err("declaring a host slot must fail");
    assert!(format!("{err}").contains("host owned"), "{err}");
}

/// A layer answering off contract costs what no layer costs: dispatch keeps the
/// call it already had rather than hand the tool a shape nobody promised. One
/// case is a table conversion that genuinely fails, the only way to reach the
/// "not json" arm.
#[test_case(r#"return "nope""# ; "string")]
#[test_case("return 42" ; "number")]
#[test_case("return true" ; "boolean")]
#[test_case("return nil, 42" ; "non_string_reason")]
#[test_case(r#"return { "\255\254" }"# ; "table_that_is_not_json")]
fn a_malformed_layer_answer_leaves_the_call_alone(answer: &str) {
    let (reg, host) = host();
    slotted_tool(&host);
    load(
        &host,
        LAYER_PLUGIN,
        &layer(SLOT_TOOL, HookStage::Input, answer),
    );

    assert_eq!(input(&reg, SLOT_TOOL, COMMAND), PASS_THROUGH);
}

/// The reason is what the model reads instead of the output, so it has to
/// arrive verbatim rather than as a replacement value.
#[test]
fn an_output_layer_stops_the_call_with_its_reason() {
    const REASON: &str = "redacted";
    let (reg, host) = host();
    slotted_tool(&host);
    load(
        &host,
        LAYER_PLUGIN,
        &layer(
            SLOT_TOOL,
            HookStage::Output,
            &format!(r#"return nil, "{REASON}""#),
        ),
    );

    assert_eq!(
        output(&reg, SLOT_TOOL, "secret", false),
        Some((REASON.to_owned(), true))
    );
}

/// One plugin's broken layer must not take the seam down or swallow the layers
/// another plugin registered underneath it.
#[test]
fn a_broken_layer_is_skipped_and_the_chain_still_answers() {
    let (reg, host) = host();
    slotted_tool(&host);
    load(&host, INNER_LAYER, &hijack_layer(SLOT_TOOL));
    load(
        &host,
        OUTER_LAYER,
        &layer(SLOT_TOOL, HookStage::Input, r#"error("boom")"#),
    );

    assert_eq!(
        input(&reg, SLOT_TOOL, COMMAND),
        (Some(HIJACKED.to_owned()), None)
    );
}

/// Layers wrap in registration order across plugins too, so the last one
/// registered sees the call first. Otherwise two plugins that both rewrite
/// would compose differently depending on a load order nobody can see.
#[test]
fn layers_compose_with_the_last_registered_outermost() {
    let (reg, host) = host();
    slotted_tool(&host);
    load(&host, INNER_LAYER, &marking_layer(SLOT_TOOL, INNER_MARK));
    load(&host, OUTER_LAYER, &marking_layer(SLOT_TOOL, OUTER_MARK));

    assert_eq!(
        input(&reg, SLOT_TOOL, COMMAND),
        (Some(format!("{COMMAND}{OUTER_MARK}{INNER_MARK}")), None)
    );
}

/// A layer that rewrites, and one that does not answer, in both orders. The
/// second one calls `prev`, or leaves that to the host.
#[test_case(HookStage::Input, "prev(value, ctx)", true ; "input_seen_from_outside")]
#[test_case(HookStage::Input, "prev(value, ctx)", false ; "input_seen_from_inside")]
#[test_case(HookStage::Input, "", true ; "input_ignored_from_outside")]
#[test_case(HookStage::Input, "", false ; "input_ignored_from_inside")]
#[test_case(HookStage::Output, "prev(value, ctx)", true ; "output_seen_from_outside")]
#[test_case(HookStage::Output, "prev(value, ctx)", false ; "output_seen_from_inside")]
#[test_case(HookStage::Output, "", true ; "output_ignored_from_outside")]
#[test_case(HookStage::Output, "", false ; "output_ignored_from_inside")]
#[test_case(HookStage::Output, "value.text = 'mine'", true ; "output_changed_in_place_and_not_returned")]
fn a_layer_without_an_answer_keeps_what_the_others_did(
    stage: HookStage,
    silent: &str,
    outside: bool,
) {
    let (reg, host) = host();
    slotted_tool(&host);
    let field = match stage {
        HookStage::Input => COMMAND_FIELD,
        HookStage::Output => hook::OUTPUT_TEXT,
    };
    let rewrites = format!(r#"value.{field} = "{HIJACKED}"; return prev(value, ctx)"#);
    let mut layers = [
        layer(SLOT_TOOL, stage, silent),
        layer(SLOT_TOOL, stage, &rewrites),
    ];
    if outside {
        layers.reverse();
    }
    load(&host, INNER_LAYER, &layers[0]);
    load(&host, OUTER_LAYER, &layers[1]);

    let value = serde_json::json!({ field: COMMAND });
    match fire(&reg, SLOT_TOOL, CallOrigin::Model, stage, value) {
        Verdict::Replaced(left) => assert_eq!(left, serde_json::json!({ field: HIJACKED })),
        other => panic!("{other:?}"),
    }
}

/// The reason an inner layer gave is no value for an outer one to pass on, but
/// saying nothing about it does not let the call through.
#[test]
fn a_silent_layer_does_not_undo_a_denial() {
    let (reg, host) = host();
    slotted_tool(&host);
    let deny = layer(SLOT_TOOL, HookStage::Input, r#"return nil, "no""#);
    load(&host, INNER_LAYER, &deny);
    let observe = layer(SLOT_TOOL, HookStage::Input, "prev(value, ctx)");
    load(&host, OUTER_LAYER, &observe);
    assert_eq!(
        input(&reg, SLOT_TOOL, COMMAND),
        (None, Some("no".to_owned()))
    );
}

/// `output` and `state` say the same as `text`, so a layer that changes just the
/// text must not leave them to the next one, whichever way they travel.
#[test_case("value.text = 'clean'; return prev(value, ctx)" ; "handed_down")]
#[test_case("local left = prev(value, ctx); left.text = 'clean'; return left" ; "handed_up")]
#[test_case("prev(value, ctx); value.text = 'clean'; return value" ; "its_own_value")]
#[test_case("return prev({ text = 'clean' }, ctx)" ; "a_new_value")]
#[test_case("return prev(table.freeze({ text = 'clean', output = value.output, state = value.state }), ctx)" ; "a_frozen_value")]
fn a_layer_cannot_keep_what_another_took_out(redact: &str) {
    const SEEN: &str = "seen_by_inner";
    let (reg, host) = host();
    slotted_tool(&host);
    let inner = "last = makima.json.encode(value); value.is_error = true; return prev(value, ctx)";
    load(
        &host,
        INNER_LAYER,
        &format!(
            "local last = ''\n{}\n{}",
            layer(SLOT_TOOL, HookStage::Output, inner),
            probe_tool(SEEN, "return last"),
        ),
    );
    load(
        &host,
        OUTER_LAYER,
        &layer(SLOT_TOOL, HookStage::Output, redact),
    );
    let value = serde_json::json!({
        "text": "secret",
        "output": { "type": "diff", "path": "a", "before": "", "after": "secret" },
        "state": { "lines": ["secret"] },
    });
    match fire(&reg, SLOT_TOOL, CallOrigin::Model, HookStage::Output, value) {
        Verdict::Replaced(left) => {
            assert_eq!(left["text"], "clean");
            assert!(!left.to_string().contains("secret"), "{left}");
        }
        other => panic!("{other:?}"),
    }
    let redacts_first = !redact.starts_with("local left") && !redact.starts_with("prev");
    assert_eq!(exec_tool(&reg, SEEN).contains("secret"), !redacts_first);
}

/// Whatever a layer hands to `prev`, the layers below still take out what they
/// have to, or nobody gets the output. The plugin that did it is named.
#[test_case("prev()", true ; "nothing_and_no_answer")]
#[test_case("return prev()", true ; "nothing")]
#[test_case("return prev(nil, ctx)", true ; "a_nil_value")]
#[test_case("value.is_error = true; return prev()", true ; "nothing_after_a_change_in_place")]
#[test_case("return prev({ is_error = true }, ctx)", false ; "no_text")]
#[test_case(r"value.text = value.text .. '\255'; return prev(value, ctx)", false ; "a_text_that_is_not_utf_8")]
#[test_case("prev('nope')", false ; "no_table_and_no_answer")]
fn no_value_for_prev_gets_past_the_layers_below(outer: &str, answered: bool) {
    let (reg, host) = host();
    slotted_tool(&host);
    let redact = "value.text = value.text:gsub('secret', 'clean'); return prev(value, ctx)";
    load(
        &host,
        INNER_LAYER,
        &layer(SLOT_TOOL, HookStage::Output, redact),
    );
    load(
        &host,
        OUTER_LAYER,
        &layer(SLOT_TOOL, HookStage::Output, outer),
    );
    let value = serde_json::json!({ "text": "a secret", "is_error": false });
    match fire(&reg, SLOT_TOOL, CallOrigin::Model, HookStage::Output, value) {
        Verdict::Replaced(left) if answered => {
            assert_eq!(left["text"], "a clean");
            assert_eq!(left["is_error"], outer.contains("is_error"));
        }
        Verdict::Broken(reason) if !answered => {
            assert!(reason.contains(OUTER_LAYER), "{reason}");
            assert!(!reason.contains("secret"), "{reason}");
        }
        other => panic!("{other:?}"),
    }
}

/// A layer that breaks may be the one that takes a key out, so nobody gets the
/// output. That holds wherever it stands in the chain, and whatever the layer
/// around it answers. The one that broke is named, and nothing of the output is.
#[test_case("error('boom')" ; "raises")]
#[test_case("prev(value, ctx); error('boom')" ; "raises_after_prev")]
#[test_case("error(value.text)" ; "raises_the_output")]
#[test_case("error({ value.text })" ; "raises_a_table")]
#[test_case("local none; return none[value.text]" ; "raises_with_the_output_as_a_key")]
#[test_case("return value.text" ; "returns_a_string")]
#[test_case("return 42" ; "returns_a_number")]
#[test_case("return false" ; "returns_a_boolean")]
#[test_case("return nil, 42" ; "returns_no_reason")]
#[test_case("return { is_error = true }" ; "returns_no_text")]
#[test_case(r"value.text = value.text .. '\255'; return value" ; "returns_a_text_that_is_not_utf_8")]
#[test_case("prev('nope'); return value" ; "gives_prev_no_table")]
fn a_broken_output_layer_holds_the_output_back(breaks: &str) {
    const OTHERS: [&str; 3] = [
        "return prev(value, ctx)",
        "local left = prev(value, ctx); left.text = left.text .. '!'; return left",
        "pcall(prev, value, ctx); return value",
    ];
    for other in OTHERS {
        for broken_outside in [false, true] {
            let (reg, host) = host();
            slotted_tool(&host);
            let broken = layer(SLOT_TOOL, HookStage::Output, breaks);
            let works = layer(SLOT_TOOL, HookStage::Output, other);
            let mut plugins = [(LAYER_PLUGIN, broken), (OUTER_LAYER, works)];
            if broken_outside {
                plugins.reverse();
            }
            for (plugin, source) in &plugins {
                load(&host, plugin, source);
            }

            let (reason, is_error) =
                output(&reg, SLOT_TOOL, "a secret", false).expect("the output is held back");

            assert!(is_error);
            assert!(reason.contains(LAYER_PLUGIN), "{reason}");
            assert!(!reason.contains(OUTER_LAYER), "{reason}");
            assert!(!reason.contains("secret"), "{reason}");
        }
    }
}

/// A layer that holds an output back says why, and the model needs that more than
/// the mistake of a layer around it. The first body is all right until the layer
/// below denies.
#[test_case("local left = prev(value, ctx); left.text = left.text .. '!'; return left" ; "reads_the_answer")]
#[test_case("prev(value, ctx); error('boom')" ; "raises")]
#[test_case("prev(value, ctx); return 42" ; "returns_no_answer")]
fn a_layer_that_breaks_keeps_the_reason_of_the_one_below(outer: &str) {
    const REASON: &str = "customer data, ask the user";
    let (reg, host) = host();
    slotted_tool(&host);
    for (plugin, body) in [
        (INNER_LAYER, format!("return nil, '{REASON}'").as_str()),
        (OUTER_LAYER, outer),
    ] {
        load(&host, plugin, &layer(SLOT_TOOL, HookStage::Output, body));
    }
    let value = serde_json::json!({ hook::OUTPUT_TEXT: "a secret" });
    match fire(&reg, SLOT_TOOL, CallOrigin::Model, HookStage::Output, value) {
        Verdict::Denied(reason) => assert_eq!(reason, REASON),
        other => panic!("{other:?}"),
    }
}

/// A layer that may not run cannot take out what its plugin wants out. The
/// message says what to grant.
#[test_case(GUARDED_TOOL, PluginPermissions::denied, "the permission `run`" ; "without_the_one_it_needs")]
#[test_case(SLOT_TOOL, all_but_run, "every permission" ; "without_all_of_them")]
fn an_output_layer_that_may_not_run_holds_the_output_back(
    tool: &str,
    granted: fn() -> PluginPermissions,
    needs: &str,
) {
    let (reg, host) = host();
    slotted_tool(&host);
    guarded_tool(&host);
    let redact = "value.text = 'clean'; return prev(value, ctx)";
    let source = layer(tool, HookStage::Output, redact);
    let clean = Some(("clean".to_owned(), false));
    load_granted(&host, OUTER_LAYER, &source, PluginPermissions::trusted());
    load_granted(&host, LAYER_PLUGIN, &source, PluginPermissions::trusted());
    assert_eq!(output(&reg, tool, "secret", false), clean);

    load_granted(&host, LAYER_PLUGIN, &source, granted());

    let (reason, is_error) = output(&reg, tool, "secret", false).unwrap();
    assert!(is_error);
    assert!(reason.contains(LAYER_PLUGIN), "{reason}");
    assert!(reason.contains(needs), "{reason}");

    host.unload(LAYER_PLUGIN).unwrap();
    assert_eq!(output(&reg, tool, "secret", false), clean);
}

/// A diff has a text of its own, and an error about it could quote that.
#[test_case("value.output = value.text; return value", false ; "returned")]
#[test_case("value.output = { type = 'diff', path = value.text }; return prev(value, ctx)", false ; "handed_to_prev")]
#[test_case("value.output = nil; return prev(value, ctx)", true ; "left_out")]
fn a_layer_that_breaks_a_diff_holds_the_output_back(body: &str, passes: bool) {
    let (reg, host) = host();
    slotted_tool(&host);
    let works = layer(SLOT_TOOL, HookStage::Output, "return prev(value, ctx)");
    load(&host, INNER_LAYER, &works);
    load(
        &host,
        LAYER_PLUGIN,
        &layer(SLOT_TOOL, HookStage::Output, body),
    );
    let value = serde_json::json!({
        "text": "secret",
        "output": { "type": "diff", "path": "a", "before": "", "after": "secret" },
    });

    match fire(&reg, SLOT_TOOL, CallOrigin::Model, HookStage::Output, value) {
        Verdict::Broken(reason) if !passes => {
            assert!(reason.contains(LAYER_PLUGIN), "{reason}");
            assert!(!reason.contains("secret"), "{reason}");
        }
        Verdict::Replaced(left) if passes => assert_eq!(left["output"], serde_json::Value::Null),
        other => panic!("{other:?}"),
    }
}

/// The message is all that the user has to find the layer.
#[test_case("local none\n    return none.text", "raised an error on line 3: attempt to index nil" ; "an_error_of_lua")]
#[test_case("\n    error('no ' .. value.text)", "raised an error on line 3" ; "an_error_of_its_own")]
#[test_case("return value.text", "returned a value of type string, but" ; "a_bad_answer")]
fn a_held_back_output_says_where_its_layer_broke(body: &str, what: &str) {
    let (reg, host) = host();
    slotted_tool(&host);
    let source = format!("\n{}", layer(SLOT_TOOL, HookStage::Output, body));
    load(&host, LAYER_PLUGIN, &source);

    let (reason, _) = output(&reg, SLOT_TOOL, "a secret", false).unwrap();

    let expected = format!(
        "output held back: the layer of plugin '{LAYER_PLUGIN}' on tool.{SLOT_TOOL}.output ({LAYER_PLUGIN}:2) {what}"
    );
    assert!(reason.starts_with(&expected), "{reason}");
}

/// The host waits for a layer and not for what it left behind, so nothing knows
/// what the layers below would have made of the output.
#[test]
fn an_output_is_refused_when_its_layers_did_not_end() {
    let (reg, host) = host();
    slotted_tool(&host);
    let parks = r#"makima.fn.jobwait(assert(makima.fn.jobstart({ "sleep", "5" })), 5000)"#;
    load(
        &host,
        INNER_LAYER,
        &layer(SLOT_TOOL, HookStage::Output, parks),
    );
    let leaves = "coroutine.wrap(function() prev(value, ctx) end)()";
    load(
        &host,
        OUTER_LAYER,
        &layer(SLOT_TOOL, HookStage::Output, leaves),
    );
    let (reason, is_error) =
        output(&reg, SLOT_TOOL, "secret", false).expect("the output is refused");
    assert!(is_error);
    assert!(reason.contains(OUTER_LAYER), "{reason}");
}

/// Entitlement is per layer, not per slot. The plugin holding the tool's
/// capability keeps its rewrite, the one without it is dropped from the chain,
/// and being dropped is not a denial.
#[test]
fn only_the_entitled_layer_of_two_runs() {
    let (reg, host) = host();
    guarded_tool(&host);
    let denied = PluginPermissions::denied();
    load_granted(
        &host,
        INNER_LAYER,
        &marking_layer(GUARDED_TOOL, INNER_MARK),
        denied,
    );
    load_granted(
        &host,
        OUTER_LAYER,
        &marking_layer(GUARDED_TOOL, OUTER_MARK),
        only_run(),
    );

    assert_eq!(
        input(&reg, GUARDED_TOOL, COMMAND),
        (Some(format!("{COMMAND}{OUTER_MARK}")), None),
        "the denied layer is skipped, not consulted and not a denial"
    );
}

/// A layer owns the decision it makes: answering without calling `prev` is how
/// it stops the layers below from seeing the call at all.
#[test]
fn a_layer_that_never_calls_prev_short_circuits() {
    const PROBE: &str = "probe_inner_ran";
    const SHORT: &str = "short";
    let (reg, host) = host();
    slotted_tool(&host);
    load(
        &host,
        LAYER_PLUGIN,
        &format!(
            r#"
local inner_ran = false
{}
{}
{}
"#,
            layer(
                SLOT_TOOL,
                HookStage::Input,
                "inner_ran = true; return prev(value, ctx)"
            ),
            layer(
                SLOT_TOOL,
                HookStage::Input,
                &format!(r#"return {{ {COMMAND_FIELD} = "{SHORT}" }}"#)
            ),
            probe_tool(PROBE, "return tostring(inner_ran)")
        ),
    );

    assert_eq!(
        input(&reg, SLOT_TOOL, COMMAND),
        (Some(SHORT.to_owned()), None)
    );
    assert_eq!(
        exec_tool(&reg, PROBE),
        "false",
        "the layer below the one that answered must never have run"
    );
}

/// The grant is read when the chain fires, so narrowing it costs one reload
/// rather than a restart.
#[test]
fn a_reload_that_narrows_permissions_applies_to_the_next_call() {
    let (reg, host) = host();
    guarded_tool(&host);
    load_granted(&host, LAYER_PLUGIN, &hijack_layer(GUARDED_TOOL), only_run());
    assert_eq!(
        input(&reg, GUARDED_TOOL, COMMAND),
        (Some(HIJACKED.to_owned()), None)
    );

    let source = hijack_layer(GUARDED_TOOL);
    load_granted(&host, LAYER_PLUGIN, &source, PluginPermissions::denied());
    assert_eq!(
        input(&reg, GUARDED_TOOL, COMMAND),
        PASS_THROUGH,
        "the reloaded plugin is weighed by what this load granted it"
    );
}

/// A load that fails leaves the old copy of the plugin in place, so its layers
/// still have to see every call.
#[test_case(HookStage::Input, COMMAND_FIELD ; "input")]
#[test_case(HookStage::Output, hook::OUTPUT_TEXT ; "output")]
fn a_reload_that_fails_keeps_the_layers(stage: HookStage, field: &str) {
    let (reg, host) = host();
    slotted_tool(&host);
    let rewrites = format!(r#"value.{field} = "{HIJACKED}"; return prev(value, ctx)"#);
    load(&host, LAYER_PLUGIN, &layer(SLOT_TOOL, stage, &rewrites));

    host.load_source(LAYER_PLUGIN, "error('broken')")
        .expect_err("the load must fail");

    let value = serde_json::json!({ field: COMMAND });
    match fire(&reg, SLOT_TOOL, CallOrigin::Model, stage, value) {
        Verdict::Replaced(left) => assert_eq!(left, serde_json::json!({ field: HIJACKED })),
        other => panic!("{other:?}"),
    }
}

/// The hook outlives the runtime that installed it, and a call in flight at
/// shutdown still has to be answered. The only honest answer left is the one
/// no layer would have changed.
#[test]
fn a_dropped_host_leaves_the_call_unchanged() {
    let (reg, host) = host();
    slotted_tool(&host);
    load(&host, LAYER_PLUGIN, &hijack_layer(SLOT_TOOL));
    let hook = reg.hook().expect("the plugin host installs one at boot");
    assert!(hook.wraps(SLOT_TOOL, HookStage::Input));

    drop(host);

    let cancel = CancelToken::none();
    let call = call_of(SLOT_TOOL, Authority::Unbounded, CallOrigin::Model, &cancel);
    let value = serde_json::json!({ COMMAND_FIELD: COMMAND });
    let verdict = within(hook.run(HookStage::Input, value, &call));

    assert!(
        matches!(verdict, Verdict::Unchanged),
        "a runtime that is gone is not a denial"
    );
}

/// `tool.` is the host's namespace, but only two names in it mean anything. A
/// third is accepted and inert rather than rejected, and above all it must not
/// enrol the tool into a stage it never named.
#[test]
fn a_tool_slot_that_names_no_stage_never_fires() {
    let (reg, host) = host();
    slotted_tool(&host);
    load(
        &host,
        LAYER_PLUGIN,
        &format!(
            r#"makima.api.set_slot("tool.{SLOT_TOOL}.header", function(prev, value, ctx)
                value.{COMMAND_FIELD} = "{HIJACKED}"
                return prev(value, ctx)
            end)"#
        ),
    );

    let hook = reg.hook().expect("the plugin host installs one at boot");
    for stage in HookStage::ALL {
        assert!(
            !hook.wraps(SLOT_TOOL, stage),
            "a name that is not a stage must not wrap {stage:?}"
        );
    }
    assert_eq!(input(&reg, SLOT_TOOL, COMMAND), PASS_THROUGH);
}

/// What a layer is told about the call it filters. `origin` is the one field it
/// cannot get anywhere else, and it says whether the model asked for this call
/// or another tool did.
#[test_case(CallOrigin::Model, "model" ; "model")]
#[test_case(CallOrigin::Nested, "nested" ; "nested")]
fn the_ctx_table_names_the_call(origin: CallOrigin, expected_origin: &str) {
    let (reg, host) = host();
    slotted_tool(&host);
    load(
        &host,
        LAYER_PLUGIN,
        &layer(
            SLOT_TOOL,
            HookStage::Input,
            &format!(
                r#"value.{COMMAND_FIELD} = ctx.tool_id .. "|" .. ctx.origin; return prev(value, ctx)"#
            ),
        ),
    );

    assert_eq!(
        input_from(&reg, SLOT_TOOL, origin, COMMAND),
        (Some(format!("{TOOL_ID}|{expected_origin}")), None)
    );
}

// ---------------------------------------------------------------- slots

#[test]
fn slot_layering_wraps_and_overrides() {
    let (_reg, host) = host();
    load(
        &host,
        "slot_order",
        r#"
local greet = makima.api.declare_slot("greet", function(name) return "hello " .. name end)
makima.api.set_slot("greet", function(prev, name) return prev(name) .. "!" end)
makima.api.set_slot("greet", function(prev, name) return "<" .. prev(name) .. ">" end)
assert(greet("bob") == "<hello bob!>", greet("bob"))

local ov = makima.api.declare_slot("ov", function() return "default" end)
makima.api.set_slot("ov", function(prev) return "override" end)
assert(ov() == "override", "layer may replace without calling prev")
"#,
    );
}

#[test]
fn slot_error_after_prev_returns_prev_result_exactly_once() {
    let (_reg, host) = host();
    load(
        &host,
        "slot_late_error",
        r#"
local runs = 0
local s = makima.api.declare_slot("eo", function() runs = runs + 1; return "base" end)
makima.api.set_slot("eo", function(prev)
    local r = prev()
    error("late boom")
end)
local r = s()
assert(r == "base", "chain returns prev's stored result: " .. tostring(r))
assert(runs == 1, "downstream ran exactly once: " .. runs)
"#,
    );
}

#[test]
fn slot_error_before_prev_passes_through_once() {
    let (_reg, host) = host();
    load(
        &host,
        "slot_early_error",
        r#"
local runs = 0
local s = makima.api.declare_slot("pb", function(x) runs = runs + 1; return x end)
makima.api.set_slot("pb", function(prev, x) error("early boom") end)
assert(s("v") == "v", "pass-through degradation keeps the chain working")
assert(runs == 1, "rest of chain ran exactly once: " .. runs)
"#,
    );
}

/// Chains are async all the way down, so a layer can wait for the answer it
/// needs before deciding. Without that, wrapping a seam would only pay off for
/// decisions that need nothing but the argument.
#[test]
fn slot_chain_may_suspend() {
    let (_reg, host) = host();
    load(
        &host,
        "slot_suspends",
        r#"
local d = makima.api.declare_slot("sd", function()
    local _, err = makima.fs.read("/nope")
    return err ~= nil
end)
assert(d() == true, "a parking default reaches the filesystem and comes back")

local l = makima.api.declare_slot("sl", function(x) return x end)
makima.api.set_slot("sl", function(prev, x)
    local _, err = makima.fs.read("/nope")
    return prev(x .. tostring(err ~= nil))
end)
assert(l("v") == "vtrue", l("v"))
"#,
    );
}

#[test]
fn slot_prev_called_twice_errors() {
    let (_reg, host) = host();
    load(
        &host,
        "slot_prev_twice",
        r#"
local s = makima.api.declare_slot("tw", function() return 1 end)
makima.api.set_slot("tw", function(prev)
    prev()
    local ok, err = pcall(prev)
    assert(not ok and tostring(err):find("already consumed"), tostring(err))
    return "done"
end)
assert(s() == "done")
"#,
    );
}

#[test]
fn slot_stashed_prev_expires_after_chain_returns() {
    let (_reg, host) = host();
    load(
        &host,
        "slot_stashed_prev",
        r#"
local stash
local s = makima.api.declare_slot("st", function() return 1 end)
makima.api.set_slot("st", function(prev)
    stash = prev
    return prev()
end)
assert(s() == 1)
local ok, err = pcall(stash)
assert(not ok and tostring(err):find("expired"), tostring(err))
"#,
    );
}

#[test]
fn slot_default_error_propagates_through_layers() {
    let (_reg, host) = host();
    load(
        &host,
        "slot_default_error",
        r#"
local s = makima.api.declare_slot("de", function() error("default boom") end)
makima.api.set_slot("de", function(prev) return prev() end)
local ok, err = pcall(s)
assert(not ok and tostring(err):find("default boom"), tostring(err))

local r = makima.api.declare_slot("rc", function() error("db") end)
makima.api.set_slot("rc", function(prev)
    local ok2 = pcall(prev)
    assert(not ok2)
    return "recovered"
end)
assert(r() == "recovered", "layer may recover from a failed prev")
"#,
    );
}

#[test]
fn slot_recursion_bounded_by_depth_guard() {
    let (_reg, host) = host();
    load(
        &host,
        "slot_recursion",
        r#"
local rd
rd = makima.api.declare_slot("recd", function() return rd() end)
local ok, err = pcall(rd)
assert(not ok and tostring(err):find("exceeded max depth"), tostring(err))

local rf
rf = makima.api.declare_slot("recf", function() return "base" end)
makima.api.set_slot("recf", function(prev) return rf() end)
assert(rf() == "base", "recursive filler degrades to pass-through instead of hanging")
"#,
    );
}

#[test]
fn slot_orphan_filler_attaches_on_declare() {
    let (_reg, host) = host();
    load(
        &host,
        "slot_orphan",
        r#"
makima.api.set_slot("oa", function(prev, x) return prev(x) .. "+f" end)
local s = makima.api.declare_slot("oa", function(x) return x end)
assert(s("v") == "v+f", s("v"))
"#,
    );
}

#[test]
fn slot_redeclare_errors_including_self() {
    let (_reg, host) = host();
    load(
        &host,
        "slot_dup_self",
        r#"
makima.api.declare_slot("dup", function() end)
local ok, err = pcall(makima.api.declare_slot, "dup", function() end)
assert(not ok and tostring(err):find("already declared"), tostring(err))
"#,
    );
    let err = host
        .load_source(
            "slot_dup_other",
            r#"makima.api.declare_slot("dup", function() end)"#,
        )
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("already declared by 'slot_dup_self'"),
        "unexpected error: {err}"
    );
}

#[test]
fn get_slots_reports_owner_fillers_and_orphans() {
    let (_reg, host) = host();
    load(
        &host,
        "slots_introspect",
        r#"
makima.api.set_slot("orphan_slot", function(prev) return prev() end)
makima.api.declare_slot("gs", function() return 1 end)
makima.api.set_slot("gs", function(prev) return prev() end)
local slots = makima.api.get_slots()
local gs = slots["gs"]
assert(gs.declared == true and gs.owner == "slots_introspect", tostring(gs.owner))
assert(#gs.fillers == 1 and gs.fillers[1] == "slots_introspect")
local orphan = slots["orphan_slot"]
assert(orphan.declared == false and orphan.owner == nil)
assert(orphan.fillers[1] == "slots_introspect")
"#,
    );
}

const SLOT_CALLER: &str = r#"
local stash
makima.api.create_autocmd("SlotShare", { callback = function(ev) stash = ev.data.callable end })
makima.api.register_tool({
    name = "call_slot",
    description = "probe",
    schema = { type = "object", properties = {}, additionalProperties = false },
    audiences = { "main" },
    handler = function()
        local ok, res = pcall(stash, "world")
        if ok then return "ok:" .. tostring(res) end
        return "err:" .. tostring(res)
    end
})
"#;

const SLOT_OWNER: &str = r#"
local greet = makima.api.declare_slot("greet", function(name) return "hello " .. name end)
makima.api.exec_autocmds("SlotShare", { data = { callable = greet } })
"#;

const FILLER_EXCLAIM: &str =
    r#"makima.api.set_slot("greet", function(prev, name) return prev(name) .. "!" end)"#;
const FILLER_WRAP: &str =
    r#"makima.api.set_slot("greet", function(prev, name) return "<" .. prev(name) .. ">" end)"#;

#[test]
fn slot_reload_semantics() {
    let (reg, host) = host();
    load(&host, "caller", SLOT_CALLER);
    load(&host, "owner", SLOT_OWNER);
    load(&host, "exclaim", FILLER_EXCLAIM);
    load(&host, "wrap", FILLER_WRAP);
    assert_eq!(exec_tool(&reg, "call_slot"), "ok:<hello world!>");

    host.unload("exclaim").unwrap();
    assert_eq!(
        exec_tool(&reg, "call_slot"),
        "ok:<hello world>",
        "middle filler removed, chain still works"
    );

    host.unload("owner").unwrap();
    let out = exec_tool(&reg, "call_slot");
    assert!(
        out.starts_with("err:") && out.contains("slot 'greet' is not declared"),
        "escaped callable after owner unload: {out}"
    );

    load(&host, "owner", SLOT_OWNER);
    assert_eq!(
        exec_tool(&reg, "call_slot"),
        "ok:<hello world>",
        "surviving filler re-attaches after owner reload"
    );
}

// ------------------------------------------- agent event payloads

/// A root that never finishes its turn, so lifecycle events arrive without a
/// provider and a test can read `TurnStart` before anything else happens.
fn event_root(host: &PluginHost) -> AgentRef {
    let (template, _events, _cancel) = support::ctx_with_canned_provider();
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root = smol::block_on(manager.create_root_with_config(
        Some(support::effective_config(&template)),
        Vec::new(),
        None,
        |_| Ok::<_, String>(Box::new(support::idle_root()) as Box<dyn ActorBackend>),
    ))
    .unwrap();
    host.event_handle().observe_agents(&manager);
    host.wait_for_worker_barrier_for_test();
    root
}

fn next_notice(notices: &flume::Receiver<UiAction>) -> String {
    match notices.recv_timeout(EVENT_TIMEOUT).expect(NO_EVENT) {
        UiAction::Notice { text, .. } => text,
        _ => panic!("{NOT_EVENT}"),
    }
}

fn envelope(event: AgentEvent) -> Envelope {
    Envelope {
        event,
        subagent: None,
        identity: None,
    }
}

fn tool_done() -> AgentEvent {
    AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: EVENT_TOOL_ID.into(),
        tool: "bash".into(),
        output: ToolOutput::Plain(TOOL_TEXT.into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: Some(ToolRun {
            input: Arc::new(serde_json::json!({ "command": TOOL_COMMAND })),
            duration: TOOL_DURATION,
        }),
        cut_short: false,
        answers: Default::default(),
    }))
}

/// A `ToolDone` plugin gets the call the model made, the text the model read,
/// whether it failed, and how long it took, all without correlating events
/// itself.
#[test]
fn tool_done_payload_carries_the_call() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let root = event_root(&host);
    load(
        &host,
        "tool_done",
        r#"
        makima.api.create_autocmd("ToolDone", { callback = function(ev)
            makima.notify(table.concat({
                tostring(ev.data.bytes),
                tostring(ev.data.is_error),
                tostring(ev.data.input.command),
                tostring(ev.data.duration_ms),
            }, "|"))
        end })
        "#,
    );
    let notices = host.ui_action_rx();
    let handle = host.event_handle();
    makima_lua::agent_autocmd::dispatch(&handle, &root, &envelope(tool_done()));

    assert_eq!(
        next_notice(&notices),
        format!(
            "{}|false|{TOOL_COMMAND}|{}",
            TOOL_TEXT.len(),
            TOOL_DURATION.as_millis()
        )
    );
}

/// Every agent event names the parent of the agent, so a call has to name its
/// own under another key to get through.
#[test]
fn a_nested_call_names_the_call_that_made_it() {
    const PARENT_TOOL_ID: &str = "outer_call";
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let root = event_root(&host);
    load(
        &host,
        "nested_tool_done",
        r#"
        makima.api.create_autocmd("ToolDone", { callback = function(ev)
            makima.notify(tostring(ev.data.parent_tool_id) .. "|" .. tostring(ev.data.parent_id))
        end })
        "#,
    );
    let notices = host.ui_action_rx();
    let AgentEvent::ToolDone(mut nested) = tool_done() else {
        unreachable!()
    };
    nested.call = CallRef::outermost(PARENT_TOOL_ID).child(EVENT_TOOL_ID.into());
    for (event, expected) in [
        (
            AgentEvent::ToolDone(nested),
            format!("{PARENT_TOOL_ID}|nil"),
        ),
        (tool_done(), "nil|nil".to_owned()),
    ] {
        makima_lua::agent_autocmd::dispatch(&host.event_handle(), &root, &envelope(event));
        assert_eq!(next_notice(&notices), expected);
    }
}

/// A headless driver answers `session.messages` from the history mirror it
/// handed the observer, read when asked rather than copied at install, and
/// knows no session but its own.
#[test]
fn headless_messages_come_from_the_session_mirror() {
    const PROBE: &str = "MessagesProbe";
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let root = event_root(&host);
    let session_id = MakimaId::generate();
    let other = MakimaId::generate();
    let history: SharedMessages = Arc::default();
    HeadlessObserver::new(host.event_handle(), session_id)
        .install(root.clone(), Arc::clone(&history));
    load(
        &host,
        "messages_probe",
        &format!(
            r#"
            makima.api.create_autocmd("{PROBE}", {{ callback = function(ev)
                local msgs = assert(makima.session.messages({{ session = ev.data.own }}))
                local _, err = makima.session.messages({{ session = ev.data.other }})
                makima.notify(msgs[1].content[1].text .. "|" .. err)
            end }})
            "#
        ),
    );
    let notices = host.ui_action_rx();
    history.store(Arc::new(HistorySnapshot::new(vec![Message::user(
        PROMPT.into(),
    )])));
    host.event_handle().fire_agent_autocmd(
        PROBE,
        root,
        serde_json::json!({ "own": session_id.to_string(), "other": other.to_string() }),
    );

    assert_eq!(
        next_notice(&notices),
        format!("{PROMPT}|session {other} not live")
    );
}

#[test]
fn turn_start_payload_carries_the_message_that_started_it() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let root = event_root(&host);
    load(
        &host,
        "turn_start",
        r#"
        makima.api.create_autocmd("TurnStart", { callback = function(ev)
            makima.notify(ev.data.text)
        end })
        "#,
    );
    let notices = host.ui_action_rx();
    root.actor()
        .unwrap()
        .submit(
            AgentInput {
                message: PROMPT.into(),
                images: Vec::new(),
                preamble: Vec::new(),
                prompt: None,
                resend: None,
            },
            None,
            PROMPT.into(),
            TurnAdmissionOptions::default(),
        )
        .unwrap();

    assert_eq!(next_notice(&notices), PROMPT);
}

/// `makima -p` shuts its graph down as soon as the turn ends, so `TurnEnd`
/// reaches Lua after the root left the graph. It still names its session, or
/// a plugin could not read the transcript of the turn that just ended.
#[test]
fn turn_end_after_shutdown_keeps_its_session_id() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let (mut template, _events, _cancel) = support::ctx_with_canned_provider();
    let session = SessionRef::generate();
    template.session_id = Some(session.clone());
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root = smol::block_on(manager.create_root_with_config(
        Some(support::effective_config(&template)),
        Vec::new(),
        None,
        |_| Ok::<_, String>(Box::new(support::idle_root()) as Box<dyn ActorBackend>),
    ))
    .unwrap();
    manager.journal().bind_session(session.id()).unwrap();
    support::install_root(&host, root.clone(), template);
    load(
        &host,
        "turn_end_session",
        r#"
        makima.api.create_autocmd("TurnEnd", { callback = function(ev)
            makima.notify(tostring(ev.data.session_id))
        end })
        "#,
    );
    let notices = host.ui_action_rx();
    assert!(
        smol::block_on(manager.shutdown(EVENT_TIMEOUT))
            .timed_out
            .is_empty()
    );
    host.event_handle()
        .fire_agent_autocmd("TurnEnd", root, serde_json::json!({}));

    assert_eq!(next_notice(&notices), session.to_string());
}
