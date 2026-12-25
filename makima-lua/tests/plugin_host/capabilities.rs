use super::*;
use crate::support::BUNDLE;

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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    ctx.call = Some(makima_agent::tools::test_support::stub_call(
        TOOL,
        &ctx.event_tx,
    ));
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &reg,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    let done = smol::block_on(run_as(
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
    let counters = support::exec_tool(&reg, &ctx, PROBE, json!({})).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
        support::exec_tool_text(&reg, &ctx, TOOL, json!({ "path": PATH })).unwrap(),
        "1"
    );
}

#[test]
fn mutable_path_unloaded_callback_is_an_error() {
    const TOOL: &str = "unloaded_mutable";
    const EXPECTED: &str = "mutable_path callback is unavailable";
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let result = smol::block_on(bounded(run_as(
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let done = smol::block_on(bounded(run_as(
        TOOL.into(),
        TOOL,
        &json!({}),
        &ctx,
        CallOrigin::Nested,
    )));
    assert!(!done.is_error, "{}", done.output.as_text());
    assert_eq!(
        support::exec_tool(&reg, &ctx, PROBE, json!({})).unwrap(),
        json!([true, true])
    );
}

#[test]
fn registration_rejects_fs_write_without_mutable_path() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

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
