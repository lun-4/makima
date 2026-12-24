use super::*;
use crate::support::BUNDLE;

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

const FINISH_CALLED_TWICE_ERR: &str = "ctx:finish() already called";

const DEADLINE_ALREADY_SET_ERR: &str = "ctx:set_deadline() already called";

const TIMED_OUT_SUBSTR: &str = "timed out";

const PERMISSION_DENIED_MSG: &str = "permission denied";

/// The point of the whole thing: a handler learns who called it from its ctx,
/// never from whoever is focused.
#[test]
fn handler_reads_the_calling_session() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source("session_plugin", SESSION_PLUGIN).unwrap();

    let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    assert_eq!(
        exec_with_ctx(&reg, "whoami", json!({}), &ctx).unwrap(),
        "id:nil"
    );
}

const NO_RULE_SRC: &str = "local _ = 1";

#[test]
fn reload_clears_stale_rules_of_that_plugin_only() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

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

/// `get_tool` handles are the boundary between plugins: they never throw
/// (errors become nil) and their returns are normalized, so a composing
/// caller like batch needs no pcall of its own.
#[test]
fn get_tool_returns_normalized_header_and_restore_handles() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source("restore_plugin", src).unwrap();
    let handle = host.event_handle();
    let (tx, rx) = flume::unbounded();

    handle.request_restore(
        makima_lua::RestoreItem {
            state_target: None,
            header_only: false,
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
                parts[3] = pair_err(makima.agent.resolve_model(ctx, {{ model = "not-a-spec" }})) and "model_err" or "model_ok"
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let (mut ctx, _events, _cancel) = support::ctx_with_canned_provider();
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
                makima_agent::prompt::assemble(PromptId::General, &recorded_slots, expected, &vars);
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
fn resolve_model_model_takes_precedence_over_tier() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "spec_precedence_probe",
            description = "t",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                local m, err = makima.agent.resolve_model(ctx, {{
                    tier = "weak",
                    model = {{ provider = "anthropic", id = "claude-opus-4-8" }},
                }})
                if err then return "err:" .. err end
                return m.provider .. "/" .. m.id
            end
        }})"#
    );
    host.load_source("spec_precedence_probe", &src).unwrap();
    let out = exec_tool(&reg, "spec_precedence_probe", serde_json::json!({})).unwrap();
    assert_eq!(
        out, "anthropic/claude-opus-4-8",
        "model must override tier when both are set"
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
fn is_error_propagated_as_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
fn handler_lua_error_surfaces_as_tool_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();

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
fn ctx_finish_called_twice_is_error() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
fn ctx_set_deadline_times_out() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "deadline_test",
            description = "uses ctx:set_deadline",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(input, ctx)
                ctx:set_deadline(2)
                assert(makima.fn.jobstart("sleep 30", {{
                    on_exit = function(_, _) ctx:finish("should-not-reach") end,
                }}))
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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

#[test]
fn restore_tool_async_ordering_and_delivery() {
    let (_reg, host) = builtins_host();

    let input = serde_json::json!({"command": "echo ok", "timeout": 1});

    let handle = host.event_handle();
    let (tx, rx) = flume::unbounded();
    let event_tx = makima_agent::EventSender::new(tx);

    let bash_item = |id: &str| makima_lua::RestoreItem {
        state_target: None,
        header_only: false,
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
        header_only: false,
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
            makima_agent::AgentEvent::ToolSnapshot { call, .. } => Some(call.id.as_str()),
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
            header_only: false,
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source("start_hooks", &src).unwrap();
    (reg, host)
}

#[test]
fn start_annotation_timeout_happy_path() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
