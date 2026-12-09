use super::command::register_command_from_lua;
use super::reply::{
    LUA_FORMAT_MARKDOWN, LUA_FORMAT_PLAIN, OUTPUT_PREVIEW_HEAD_TAIL, coerce_tool_result,
    extract_format,
};
use super::*;
use crate::api::util::command::CommandHandlerMap;
use makima_agent::tools::offload::PreviewShape;

#[test_case::test_case(false; "request_disconnected")]
#[test_case::test_case(true; "reply_disconnected")]
fn mutable_path_transport_failure_is_cached(reply_disconnected: bool) {
    let (tx, rx) = flume::unbounded();
    let invocation = LuaToolInvocation {
        tx,
        mutable_path: Some(MutablePathKind::Callback),
        ..invocation(json!({}))
    };
    let worker = if reply_disconnected {
        Some(std::thread::spawn(move || {
            let Request::MutablePath { reply, .. } = rx.recv().unwrap() else {
                panic!("expected mutable path request");
            };
            drop(reply);
            assert!(rx.recv().is_err());
        }))
    } else {
        drop(rx);
        None
    };
    let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    let result = smol::block_on(invocation.mutable_path(&ctx));
    assert_eq!(result, Err(MUTABLE_PATH_DISCONNECTED.into()));
    assert_eq!(smol::block_on(invocation.mutable_path(&ctx)), result);
    drop(invocation);
    if let Some(worker) = worker {
        worker.join().unwrap();
    }
}

#[test]
fn mutable_path_reply_timeout_is_an_error() {
    let (tx, rx) = flume::unbounded();
    let invocation = LuaToolInvocation {
        tx,
        mutable_path: Some(MutablePathKind::Callback),
        ..invocation(json!({}))
    };
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    ctx.deadline = Deadline::at(Instant::now());
    assert_eq!(
        smol::block_on(invocation.mutable_path(&ctx)),
        Err(MUTABLE_PATH_TIMED_OUT.into())
    );
    drop(rx);
}

#[test_case::test_case(None, Some(Duration::from_millis(1900)), Some(Duration::from_millis(1900)); "fractional_inherited")]
#[test_case::test_case(Some(Duration::from_secs(1)), Some(Duration::from_millis(1900)), Some(Duration::from_secs(1)); "tool_timeout_caps_inherited")]
#[test_case::test_case(Some(Duration::from_secs(2)), Some(Duration::from_millis(1900)), Some(Duration::from_millis(1900)); "inherited_caps_tool_timeout")]
#[test_case::test_case(Some(Duration::from_secs(2)), None, Some(Duration::from_secs(2)); "tool_timeout_only")]
#[test_case::test_case(None, None, None; "unbounded")]
fn invocation_preserves_exact_deadline(
    timeout: Option<Duration>,
    inherited: Option<Duration>,
    expected: Option<Duration>,
) {
    let now = Instant::now();
    let inherited = Deadline::from(inherited.map(|duration| now + duration));
    assert_eq!(
        invocation_deadline(&inherited, timeout, now).instant(),
        expected.map(|duration| now + duration)
    );
}

fn collect_twice(lua: &Lua) {
    lua.gc_collect().unwrap();
    lua.gc_collect().unwrap();
}

#[test]
fn failed_completion_hook_validation_releases_callback_capture() {
    let lua = Lua::new();
    lua.set_app_data(CommandHandlerMap::new());
    let captured = Arc::new(());
    {
        let held = Arc::clone(&captured);
        let get_items = lua
            .create_function(move |lua, ()| {
                let _ = &held;
                lua.create_table()
            })
            .unwrap();
        let completion = lua.create_table().unwrap();
        completion.set("get_items", get_items).unwrap();
        completion.set("on_accept", true).unwrap();
        let descriptor = lua.create_table().unwrap();
        descriptor.set("name", "value").unwrap();
        descriptor.set("type", "string").unwrap();
        descriptor.set("completion", completion).unwrap();
        let arguments = lua.create_table().unwrap();
        arguments.raw_set(1, descriptor).unwrap();
        let spec = lua.create_table().unwrap();
        spec.set("name", "/test").unwrap();
        spec.set("tui_only", false).unwrap();
        spec.set("arguments", arguments).unwrap();
        spec.set("handler", lua.create_function(|_, ()| Ok(())).unwrap())
            .unwrap();
        register_command_from_lua(&lua, &spec, Arc::from("test"), Arc::default())
            .expect_err("invalid completion hook");
    }
    collect_twice(&lua);
    assert_eq!(Arc::strong_count(&captured), 1);
}

#[test_case::test_case(true, "replace"; "conflicting_mode_and_policy")]
#[test_case::test_case(false, "invalid"; "invalid_policy")]
fn failed_completion_policy_validation_releases_callback_capture(include_mode: bool, policy: &str) {
    let lua = Lua::new();
    lua.set_app_data(CommandHandlerMap::new());
    let captured = Arc::new(());
    {
        let held = Arc::clone(&captured);
        let get_items = lua
            .create_function(move |lua, ()| {
                let _ = &held;
                lua.create_table()
            })
            .unwrap();
        let completion = lua.create_table().unwrap();
        completion.set("get_items", get_items).unwrap();
        completion.set("policy", policy).unwrap();
        if include_mode {
            completion.set("mode", "replace").unwrap();
        }
        let descriptor = lua.create_table().unwrap();
        descriptor.set("name", "value").unwrap();
        descriptor.set("type", "string").unwrap();
        descriptor.set("completion", completion).unwrap();
        let arguments = lua.create_table().unwrap();
        arguments.raw_set(1, descriptor).unwrap();
        let spec = lua.create_table().unwrap();
        spec.set("name", "/test").unwrap();
        spec.set("tui_only", false).unwrap();
        spec.set("arguments", arguments).unwrap();
        spec.set("handler", lua.create_function(|_, ()| Ok(())).unwrap())
            .unwrap();
        register_command_from_lua(&lua, &spec, Arc::from("test"), Arc::default())
            .expect_err("invalid completion policy");
    }
    collect_twice(&lua);
    assert_eq!(Arc::strong_count(&captured), 1);
}

#[test]
fn missing_handler_releases_parsed_completion_capture() {
    let lua = Lua::new();
    lua.set_app_data(CommandHandlerMap::new());
    let captured = Arc::new(());
    {
        let held = Arc::clone(&captured);
        let get_items = lua
            .create_function(move |lua, ()| {
                let _ = &held;
                lua.create_table()
            })
            .unwrap();
        let completion = lua.create_table().unwrap();
        completion.set("get_items", get_items).unwrap();
        let descriptor = lua.create_table().unwrap();
        descriptor.set("name", "value").unwrap();
        descriptor.set("type", "string").unwrap();
        descriptor.set("completion", completion).unwrap();
        let arguments = lua.create_table().unwrap();
        arguments.raw_set(1, descriptor).unwrap();
        let spec = lua.create_table().unwrap();
        spec.set("name", "/test").unwrap();
        spec.set("tui_only", false).unwrap();
        spec.set("arguments", arguments).unwrap();
        register_command_from_lua(&lua, &spec, Arc::from("test"), Arc::default())
            .expect_err("missing handler");
    }
    collect_twice(&lua);
    assert_eq!(Arc::strong_count(&captured), 1);
}

#[test]
fn local_callbacks_release_captured_runtime_before_thread_teardown() {
    let runtime = Arc::new(());
    let weak = Arc::downgrade(&runtime);
    let describe_runtime = Arc::clone(&runtime);
    let handles_runtime = Arc::clone(&runtime);
    let callbacks = LocalCallbacks::install(
        move |_, _, _| Some(format!("{describe_runtime:?}")),
        move |_| Some(handles_runtime.as_ref()).map(|()| (None, None)),
    );
    drop(runtime);

    assert!(weak.upgrade().is_some());
    drop(callbacks);
    assert!(weak.upgrade().is_none());
}

#[test_case::test_case("echo", true ; "simple_name")]
#[test_case::test_case("tool123", true ; "trailing_digits")]
#[test_case::test_case("_leading", true ; "leading_underscore")]
#[test_case::test_case("_", true ; "single_underscore")]
#[test_case::test_case("snake_case_123", true ; "snake_with_digits")]
#[test_case::test_case(&"a".repeat(TOOL_NAME_MAX), true ; "max_length_ok")]
#[test_case::test_case("", false ; "empty")]
#[test_case::test_case("../../bash", false ; "path_traversal")]
#[test_case::test_case("foo bar", false ; "space")]
#[test_case::test_case("1foo", false ; "leading_digit")]
#[test_case::test_case("foo-bar", false ; "hyphen")]
#[test_case::test_case("foo.bar", false ; "dot")]
#[test_case::test_case("foo@bar", false ; "at_sign")]
#[test_case::test_case("café", false ; "non_ascii")]
#[test_case::test_case(&"a".repeat(TOOL_NAME_MAX + 1), false ; "too_long")]
fn tool_name_validation(name: &str, expected: bool) {
    assert_eq!(is_valid_tool_name(name), expected);
}

#[test_case::test_case(
        r#"{ llm_output = "c", image = { data = "aGVsbG8=" } }"#,
        "missing 'media_type'" ; "missing_media_type")]
#[test_case::test_case(
        r#"{ llm_output = "c", image = { media_type = "image/png" } }"#,
        "missing base64 'data'" ; "missing_data")]
#[test_case::test_case(
        r#"{ llm_output = "c", image = { media_type = "image/png", data = "" } }"#,
        "'data' is empty" ; "empty_data")]
#[test_case::test_case(
        r#"{ llm_output = "c", image = "nope" }"#,
        "must be a table" ; "image_not_a_table")]
#[test_case::test_case(
        r#"{ llm_output = "c", image = { media_type = "image/bmp", data = "aGVsbG8=" } }"#,
        "unsupported tool image media_type" ; "unsupported_media_type")]
#[test_case::test_case(
        r#"{ llm_output = "c", image = { media_type = "image/png", data = "!!!not base64!!!" } }"#,
        "not valid base64" ; "data_not_base64")]
fn malformed_image_reply_fails_the_call(src: &str, expected: &str) {
    let lua = Lua::new();
    let val: LuaValue = lua.load(format!("return {src}")).eval().unwrap();
    let reply = ToolCallReply::from_lua_value(&lua, &val);
    assert!(reply.image.is_none());
    let err = reply.result.expect_err("malformed image must error");
    assert!(err.contains(expected), "got: {err}");
}

fn invocation(input: Value) -> LuaToolInvocation {
    let (tx, _rx) = flume::unbounded();
    LuaToolInvocation {
        tool: Arc::from("test_tool"),
        plugin: Arc::from("test"),
        generation: 1,
        has_header_fn: false,
        input,
        tx,
        permission_state: PermissionState::Ready(None),
        mutable_path: None,
        mutable_path_once: OnceCell::new(),
        nested: crate::runtime::under_inflight_slot(),
        timeout: Some(Duration::from_secs(60)),
        start_annotation: None,
        has_start_fn: false,
    }
}

#[test_case::test_case(serde_json::json!({"timeout": 90}), Some(timeout_annotation(90)) ; "present")]
#[test_case::test_case(serde_json::json!({}),              None                        ; "absent")]
fn start_annotation_timeout(input: Value, expected: Option<String>) {
    let inv = LuaToolInvocation {
        start_annotation: Some(StartAnnotation::Timeout(Arc::from("timeout"))),
        ..invocation(input)
    };
    assert_eq!(inv.start_annotation(), expected);
}

#[test]
fn describe_falls_back_to_static_description_when_runtime_unavailable() {
    use makima_agent::tools::ToolFilter;

    let mut tool = make_lua_tool(None);
    tool.has_describe_fn = true;
    let ctx = DescriptionContext {
        filter: &ToolFilter::All,
        audience: ToolAudience::MAIN,
        workflow: false,
        mcp: false,
    };
    assert_eq!(tool.description(&ctx), "test");
}

#[test_case::test_case(None, false; "defaults_to_not_resumable")]
#[test_case::test_case(Some(false), false; "explicit_not_resumable")]
#[test_case::test_case(Some(true), true; "opt_in_resumable")]
fn register_tool_parses_resumable(value: Option<bool>, expected: bool) {
    let lua = Lua::new();
    let spec: Table = lua
        .load(
            r#"{
            name = "restart_probe", description = "Restart probe", schema = {},
            handler = function() return "done" end,
        }"#,
        )
        .eval()
        .unwrap();
    if let Some(value) = value {
        spec.set("resumable", value).unwrap();
    }
    let pending = Arc::new(Mutex::new(Vec::new()));
    register_tool_from_lua(&lua, &spec, Arc::clone(&pending)).unwrap();
    let tools = pending.lock().unwrap();
    assert_eq!(tools[0].resumable, expected);
    let tool = LuaTool {
        resumable: tools[0].resumable,
        ..make_lua_tool(None)
    };
    assert_eq!(tool.resumable(), expected);
}

#[test_case::test_case("\"true\""; "string")]
#[test_case::test_case("1"; "number")]
#[test_case::test_case("{}"; "table")]
fn register_tool_rejects_non_boolean_resumable(value: &str) {
    let lua = Lua::new();
    let spec: Table = lua
        .load(
            r#"{
            name = "restart_probe", description = "Restart probe", schema = {},
            handler = function() return "done" end,
        }"#,
        )
        .eval()
        .unwrap();
    spec.set("resumable", lua.load(value).eval::<LuaValue>().unwrap())
        .unwrap();
    let pending = Arc::new(Mutex::new(Vec::new()));
    let error = register_tool_from_lua(&lua, &spec, Arc::clone(&pending)).unwrap_err();
    assert!(
        matches!(&error, mlua::Error::RuntimeError(message) if message == RESUMABLE_PARSE_ERR),
        "{error:#}"
    );
    assert!(pending.lock().unwrap().is_empty());
}

fn make_lua_tool(permission_scope_kind: Option<PermissionScopeKind>) -> LuaTool {
    let schema = try_from_json(&serde_json::json!({
        "type": "object",
        "properties": {
            "url": { "type": "string" },
            "format": { "type": "string" },
            "count": { "type": "integer" },
        },
        "required": ["url"],
    }))
    .unwrap();
    let (tx, _rx) = flume::unbounded();
    LuaTool {
        name: Arc::from("test_tool"),
        description: "test".into(),
        schema,
        enabled_by_default: true,
        audience: ToolAudience::default(),
        resumable: false,
        kind: None,
        tx,
        plugin: Arc::from("test"),
        generation: 1,
        has_header_fn: false,
        permission_scope_kind,
        permission: None,
        mutable_path: None,
        timeout: Some(Duration::from_secs(60)),
        start_annotation: None,
        has_start_fn: false,
        examples: None,
        has_describe_fn: false,
        has_lifecycle_controller: false,
    }
}

#[test]
fn parsed_nested_tool_keeps_its_slot_after_execution_moves() {
    const URL: &str = "https://example.com";
    let (tx, rx) = flume::unbounded();
    let tool = LuaTool {
        tx,
        ..make_lua_tool(None)
    };
    let invocation = smol::block_on(crate::runtime::test_util::covered_outside_gate(async {
        tool.parse(&json!({ "url": URL })).unwrap()
    }));
    assert!(!crate::runtime::under_inflight_slot());
    let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    smol::block_on(async {
        let mut execution = invocation.execute(&ctx);
        assert!(
            futures_lite::future::poll_once(execution.as_mut())
                .await
                .is_none()
        );
        let Request::CallTool { nested, reply, .. } = rx.recv_async().await.unwrap() else {
            panic!("expected tool execution request");
        };
        assert!(nested);
        reply
            .send(ToolCallReply::err(crate::runtime::CANCELLED_MSG))
            .unwrap();
        execution.await;
    });
}

#[test]
fn permission_scope_extracted_at_parse_time() {
    let tool = make_lua_tool(Some(PermissionScopeKind::Field(Arc::from("url"))));
    let inv = tool
        .parse(&serde_json::json!({"url": "https://example.com"}))
        .unwrap();
    let scopes = smol::block_on(inv.permission_scopes(None));
    assert_eq!(
        scopes.unwrap().scopes,
        vec!["https://example.com".to_string()]
    );
}

#[test_case::test_case("format" ; "absent_field")]
#[test_case::test_case("count" ; "non_string_field")]
fn permission_scope_field_invalid_forces_prompt(field: &str) {
    let input = serde_json::json!({"url": "https://example.com", "count": 42});
    let inv = make_lua_tool(Some(PermissionScopeKind::Field(Arc::from(field))))
        .parse(&input)
        .unwrap();
    let scopes = smol::block_on(inv.permission_scopes(None)).expect("should fail closed");
    assert!(scopes.force_prompt);
    assert_eq!(scopes.scopes, vec![input.to_string()]);
}

#[test]
fn permission_scope_none_when_unconfigured() {
    let unconfigured = make_lua_tool(None)
        .parse(&serde_json::json!({"url": "https://example.com"}))
        .unwrap();
    assert!(smol::block_on(unconfigured.permission_scopes(None)).is_none());
}

#[test]
fn coerce_string_returns_ok() {
    let lua = Lua::new();
    let val = LuaValue::String(lua.create_string("hello").unwrap());
    assert_eq!(coerce_tool_result(&val), Ok("hello".to_string()));
}

#[test]
fn coerce_table_with_is_error_true() {
    let lua = Lua::new();
    let t = lua.create_table().unwrap();
    t.set("llm_output", "boom").unwrap();
    t.set("is_error", true).unwrap();
    assert_eq!(
        coerce_tool_result(&LuaValue::Table(t)),
        Err("boom".to_string())
    );
}

#[test]
fn coerce_error_paths() {
    let lua = Lua::new();
    assert_eq!(
        coerce_tool_result(&LuaValue::Nil),
        Err(TOOL_HANDLER_RETURN_ERR.to_string())
    );
    assert_eq!(
        coerce_tool_result(&LuaValue::Boolean(true)),
        Err(TOOL_HANDLER_RETURN_ERR.to_string())
    );
    assert!(coerce_tool_result(&LuaValue::Table(lua.create_table().unwrap())).is_err());
}

#[test_case::test_case(LUA_FORMAT_MARKDOWN, LuaOutputFormat::Markdown ; "markdown")]
#[test_case::test_case(LUA_FORMAT_PLAIN,    LuaOutputFormat::Plain    ; "plain")]
#[test_case::test_case("unknown",           LuaOutputFormat::Plain    ; "unknown_defaults_to_plain")]
fn extract_format_known_values(value: &str, expected: LuaOutputFormat) {
    let lua = Lua::new();
    let t = lua.create_table().unwrap();
    t.set("format", value).unwrap();
    assert_eq!(extract_format(&t), expected);
}

#[test]
fn extract_format_missing_defaults_to_plain() {
    let lua = Lua::new();
    let t = lua.create_table().unwrap();
    assert_eq!(extract_format(&t), LuaOutputFormat::Plain);
}

#[test]
fn needs_compute_fallback_on_failure() {
    // Closed channel → fallback to force_prompt
    let (tx, rx) = flume::bounded(0);
    drop(rx);
    let inv = LuaToolInvocation {
        tool: Arc::from("bash"),
        plugin: Arc::from("test"),
        generation: 1,
        has_header_fn: false,
        input: serde_json::json!({"command": "ls"}),
        tx,
        permission_state: PermissionState::NeedsCompute,
        mutable_path: None,
        mutable_path_once: OnceCell::new(),
        nested: crate::runtime::under_inflight_slot(),
        timeout: None,
        start_annotation: None,
        has_start_fn: false,
    };
    let scopes = smol::block_on(inv.permission_scopes(None)).expect("should fallback");
    assert!(scopes.force_prompt);
    assert!(!scopes.scopes.is_empty());

    // Callback returns None → nothing to enforce: skip the gate
    let (tx2, rx2) = flume::bounded(1);
    let inv2 = LuaToolInvocation {
        tool: Arc::from("bash"),
        plugin: Arc::from("test"),
        generation: 1,
        has_header_fn: false,
        input: serde_json::json!({"command": "echo hi"}),
        tx: tx2,
        permission_state: PermissionState::NeedsCompute,
        mutable_path: None,
        mutable_path_once: OnceCell::new(),
        nested: crate::runtime::under_inflight_slot(),
        timeout: None,
        start_annotation: None,
        has_start_fn: false,
    };
    std::thread::spawn(move || {
        if let Ok(Request::ComputePermissionScopes { reply, .. }) = rx2.recv() {
            let _ = reply.send(None);
        }
    });
    let scopes2 = smol::block_on(inv2.permission_scopes(None));
    assert!(scopes2.is_none(), "nil/empty scopes must skip enforcement");
}

#[test]
fn needs_compute_returns_callback_result() {
    let (tx, rx) = flume::bounded(1);
    let inv = LuaToolInvocation {
        tool: Arc::from("bash"),
        plugin: Arc::from("test"),
        generation: 1,
        has_header_fn: false,
        input: serde_json::json!({"command": "cargo test"}),
        tx,
        permission_state: PermissionState::NeedsCompute,
        mutable_path: None,
        mutable_path_once: OnceCell::new(),
        nested: crate::runtime::under_inflight_slot(),
        timeout: None,
        start_annotation: None,
        has_start_fn: false,
    };
    std::thread::spawn(move || {
        if let Ok(Request::ComputePermissionScopes { reply, .. }) = rx.recv() {
            let _ = reply.send(Some(PermissionScopes {
                scopes: vec!["cargo".into(), "test".into()],
                deny_scopes: Vec::new(),
                force_prompt: false,
                ignore_command_head_case: false,
            }));
        }
    });
    let result = smol::block_on(inv.permission_scopes(None));
    let scopes = result.unwrap();
    assert_eq!(scopes.scopes, vec!["cargo", "test"]);
    assert!(!scopes.force_prompt);
}

fn timeout_spec(lua: &Lua, value: LuaValue) -> Table {
    let t = lua.create_table().unwrap();
    if !matches!(value, LuaValue::Nil) {
        t.set("timeout", value).unwrap();
    }
    t
}

fn timeout_ok(lua: &Lua, value: LuaValue) -> Option<Duration> {
    parse_timeout(&timeout_spec(lua, value)).unwrap()
}

fn timeout_err(lua: &Lua, value: LuaValue) {
    let err = parse_timeout(&timeout_spec(lua, value)).unwrap_err();
    assert!(err.to_string().contains(TIMEOUT_PARSE_ERR));
}

#[test]
fn timeout_parsing_none_means_infinite() {
    let lua = Lua::new();
    assert_eq!(timeout_ok(&lua, LuaValue::Nil), None);
    assert_eq!(timeout_ok(&lua, LuaValue::Boolean(false)), None);
    assert_eq!(timeout_ok(&lua, LuaValue::Integer(0)), None);
    assert_eq!(timeout_ok(&lua, LuaValue::Number(0.0)), None);
}

#[test]
fn timeout_parsing_valid_values() {
    let lua = Lua::new();
    assert_eq!(
        timeout_ok(&lua, LuaValue::Integer(30)),
        Some(Duration::from_secs(30))
    );
    let big: f64 = 1e10;
    assert_eq!(
        timeout_ok(&lua, LuaValue::Number(big)),
        Some(Duration::from_secs(big as u64))
    );
    assert_eq!(
        timeout_ok(&lua, LuaValue::Number(0.5)),
        Some(Duration::from_secs(0))
    );
}

#[test]
fn timeout_parsing_invalid_rejected() {
    let lua = Lua::new();
    timeout_err(&lua, LuaValue::Integer(-1));
    timeout_err(&lua, LuaValue::Number(-1.5));
    timeout_err(&lua, LuaValue::Boolean(true));
    timeout_err(&lua, LuaValue::Number(f64::INFINITY));
    timeout_err(&lua, LuaValue::Number(f64::NEG_INFINITY));
    timeout_err(&lua, LuaValue::Number(f64::NAN));
    let s = lua.create_string("forever").unwrap();
    timeout_err(&lua, LuaValue::String(s));
}

fn reply_table(lua: &Lua, output: &str, format: Option<&str>, is_error: bool) -> LuaValue {
    let t = lua.create_table().unwrap();
    t.set("llm_output", output).unwrap();
    if is_error {
        t.set("is_error", true).unwrap();
    }
    if let Some(f) = format {
        t.set("format", f).unwrap();
    }
    LuaValue::Table(t)
}

#[test]
fn output_limits_parse_preview_and_zero_per_tool_limits() {
    let lua = Lua::new();
    let reply = lua.create_table().unwrap();
    reply.set("llm_output", "body").unwrap();
    let options = lua.create_table().unwrap();
    options.set("preview", OUTPUT_PREVIEW_HEAD_TAIL).unwrap();
    options.set("trailer", "Exit code: 0").unwrap();
    options.set("lines_clipped", true).unwrap();
    options.set("max_lines", 0).unwrap();
    options.set("max_bytes", 0).unwrap();
    reply.set("output_limits", options).unwrap();

    let parsed = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(reply));
    let options = parsed.output_limits.expect("limits should be parsed");
    assert_eq!(options.deadline, None);
    assert_eq!(options.trailer.as_deref(), Some("Exit code: 0"));
    assert_eq!(options.shape, PreviewShape::HeadTail);
    assert!(options.lines_clipped);
    assert_eq!(options.limits.max_lines, 0);
    assert_eq!(options.limits.max_bytes, 0);
}

#[test]
fn output_limits_require_plain_llm_text_without_sidecar_fields() {
    let lua = Lua::new();
    let cases = [
        (
            "format",
            LuaValue::String(lua.create_string(LUA_FORMAT_MARKDOWN).unwrap()),
        ),
        ("state", LuaValue::Boolean(true)),
        ("instructions", LuaValue::Boolean(true)),
        ("image", LuaValue::Boolean(true)),
        (
            "diff_path",
            LuaValue::String(lua.create_string("file.rs").unwrap()),
        ),
    ];
    for (field, value) in cases {
        let reply = lua.create_table().unwrap();
        reply.set("llm_output", "body").unwrap();
        reply
            .set("output_limits", lua.create_table().unwrap())
            .unwrap();
        reply.set(field, value).unwrap();
        let parsed = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(reply));
        assert!(
            parsed.result.is_err(),
            "output_limits accepted incompatible field {field}"
        );
        assert!(parsed.output_limits.is_none());
    }

    let reply = lua.create_table().unwrap();
    reply
        .set("llm_output", lua.create_string(&[0xff][..]).unwrap())
        .unwrap();
    reply
        .set("output_limits", lua.create_table().unwrap())
        .unwrap();
    let parsed = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(reply));
    assert!(
        parsed.result.is_err(),
        "invalid UTF-8 must not satisfy llm_output"
    );

    let reply = lua.create_table().unwrap();
    reply.set("llm_output", "body").unwrap();
    let options = lua.create_table().unwrap();
    options.set("preview", "middle").unwrap();
    reply.set("output_limits", options).unwrap();
    let parsed = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(reply));
    assert!(
        parsed.result.is_err(),
        "unsupported preview shape must be rejected"
    );
}

#[test]
fn from_lua_value_table_with_markdown_format_ok() {
    let lua = Lua::new();
    let val = reply_table(&lua, "hi", Some(LUA_FORMAT_MARKDOWN), false);
    let reply = ToolCallReply::from_lua_value(&lua, &val);
    assert_eq!(reply.result, Ok("hi".to_string()));
    assert_eq!(reply.format, LuaOutputFormat::Markdown);
}

#[test]
fn from_lua_value_table_with_markdown_format_and_is_error_captures_format() {
    // The format field is read on its own, separate from is_error, so a
    // handler that fails can still ask for its error message to be rendered
    // as markdown.
    let lua = Lua::new();
    let val = reply_table(&lua, "boom", Some(LUA_FORMAT_MARKDOWN), true);
    let reply = ToolCallReply::from_lua_value(&lua, &val);
    assert_eq!(reply.result, Err("boom".to_string()));
    assert_eq!(reply.format, LuaOutputFormat::Markdown);
}

#[test]
fn from_lua_value_table_without_format_defaults_to_plain() {
    let lua = Lua::new();
    let val = reply_table(&lua, "hi", None, false);
    let reply = ToolCallReply::from_lua_value(&lua, &val);
    assert_eq!(reply.result, Ok("hi".to_string()));
    assert_eq!(reply.format, LuaOutputFormat::Plain);
}

#[test]
fn from_lua_value_non_table_defaults_to_plain() {
    let lua = Lua::new();
    let string_val = LuaValue::String(lua.create_string("hello").unwrap());
    let reply = ToolCallReply::from_lua_value(&lua, &string_val);
    assert_eq!(reply.result, Ok("hello".to_string()));
    assert_eq!(reply.format, LuaOutputFormat::Plain);

    let bool_reply = ToolCallReply::from_lua_value(&lua, &LuaValue::Boolean(true));
    assert_eq!(bool_reply.result, Err(TOOL_HANDLER_RETURN_ERR.to_string()));
    assert_eq!(bool_reply.format, LuaOutputFormat::Plain);
}

#[test]
fn from_lua_value_extracts_instructions() {
    let lua = Lua::new();
    let t = lua.create_table().unwrap();
    t.set("llm_output", "file contents").unwrap();

    let inst1 = lua.create_table().unwrap();
    inst1.set("path", "AGENTS.md").unwrap();
    inst1.set("content", "be nice").unwrap();

    let instructions = lua.create_table().unwrap();
    instructions.set(1, inst1).unwrap();
    t.set("instructions", instructions).unwrap();

    let reply = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(t));
    assert_eq!(reply.result, Ok("file contents".to_string()));
    let blocks = reply.instructions.expect("instructions should be Some");
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].path, "AGENTS.md");
    assert_eq!(blocks[0].content, "be nice");
}

#[test]
fn from_lua_value_extracts_diff_fields() {
    let lua = Lua::new();

    let t = lua.create_table().unwrap();
    t.set("llm_output", "edited file.rs").unwrap();
    t.set("diff_path", "/tmp/file.rs").unwrap();
    t.set("diff_before", "old content").unwrap();
    t.set("diff_after", "new content").unwrap();
    let diff = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(t))
        .diff
        .expect("diff should be Some");
    assert_eq!(diff.path, "/tmp/file.rs");
    assert_eq!(diff.before, "old content");
    assert_eq!(diff.after, "new content");

    let partial = lua.create_table().unwrap();
    partial.set("llm_output", "patched").unwrap();
    partial.set("diff_path", "/tmp/file.rs").unwrap();
    let d = ToolCallReply::from_lua_value(&lua, &LuaValue::Table(partial))
        .diff
        .unwrap();
    assert_eq!(d.before, "");
    assert_eq!(d.after, "");
}

#[test]
fn start_annotation_returns_none_for_non_array_or_missing() {
    let no_field = invocation(serde_json::json!({"edits": [1, 2]}));
    assert_eq!(no_field.start_annotation(), None);

    let not_array = LuaToolInvocation {
        start_annotation: Some(StartAnnotation::Count(Arc::from("edit"))),
        ..invocation(serde_json::json!({"edit": "not an array"}))
    };
    assert_eq!(not_array.start_annotation(), None);

    let wrong_key = LuaToolInvocation {
        start_annotation: Some(StartAnnotation::Count(Arc::from("edit"))),
        ..invocation(serde_json::json!({"other_field": [1, 2]}))
    };
    assert_eq!(wrong_key.start_annotation(), None);
}

#[test_case::test_case("edits", serde_json::json!({"edits": [1]}),      Some("1 edit")   ; "singular")]
#[test_case::test_case("edits", serde_json::json!({"edits": [1, 2, 3]}), Some("3 edits")  ; "plural")]
#[test_case::test_case("item",  serde_json::json!({"item": [1, 2]}),     Some("2 items")  ; "field_without_trailing_s")]
#[test_case::test_case("edits", serde_json::json!({"edits": []}),        Some("0 edits")  ; "empty_array")]
fn start_annotation_count(field: &str, input: Value, expected: Option<&str>) {
    let inv = LuaToolInvocation {
        start_annotation: Some(StartAnnotation::Count(Arc::from(field))),
        ..invocation(input)
    };
    assert_eq!(inv.start_annotation(), expected.map(String::from));
}

#[test]
fn start_without_tool_use_id_is_noop() {
    let inv = LuaToolInvocation {
        has_start_fn: true,
        ..invocation(serde_json::json!({"code": "x"}))
    };
    let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    smol::block_on(inv.start(&ctx));
}
