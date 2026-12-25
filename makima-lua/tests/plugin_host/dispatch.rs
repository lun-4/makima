use std::fs;
use std::num::NonZeroU32;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use image::{DynamicImage, load_from_memory};
use makima_providers::{
    ContentBlock, ImageMediaType, ImageSource, Message, ModelInfo, ModelTiers,
    adapt_images_for_model,
};
use test_case::test_case;

use super::*;
use crate::support::BUNDLE;

const QUESTION_ANSWERS: &str = r#"{"answers":[["a"],["x","y"]]}"#;

const QUESTION_ANSWER_TEXT: &str = "Q1: a\nQ2: x, y";

const QUESTION_ANSWERS_WITH_FEEDBACK: &str =
    r#"{"answers":[["a"],["x","y"]],"feedback":"Do not start yet"}"#;

const QUESTION_FEEDBACK_TEXT: &str =
    "Q1: a\nQ2: x, y\n\nThe user sent this message along with the answers:\nDo not start yet";

const QUESTION_DISMISSAL: &str = r#"{"dismissed":true}"#;

const QUESTION_DISMISSED_TEXT: &str = "(question dismissed by user)";

fn exec_tool_output(
    reg: &ToolRegistry,
    name: &str,
    input: serde_json::Value,
) -> Result<makima_agent::ToolOutput, String> {
    exec_output_in(reg, name, input, None, None)
}

#[test]
fn interpreter_on_output_streams_lines() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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

    let out = done_rx
        .recv_timeout(CANCEL_TEST_TIMEOUT)
        .expect(NESTED_DEPTH_WEDGED);

    assert_eq!(out, Ok(NESTED_DEPTH_BOTTOM.to_owned()));
    drop(host);
}

#[test]
fn call_tool_resolves_lua_tool_and_reports_unknown() {
    let reg = Arc::clone(ToolRegistry::global());
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
#[test_case::test_case(QUESTION_ANSWERS_WITH_FEEDBACK, QUESTION_FEEDBACK_TEXT; "answered_with_feedback")]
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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

/// What `view_image` returns for a black {file} of {width} by {height}, and the
/// bytes of that file.
fn view_image(file: &str, width: u32, height: u32) -> (ImageSource, String, Vec<u8>) {
    let (reg, _host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(file);
    DynamicImage::new_rgb8(width, height).save(&path).unwrap();
    let out =
        exec_tool_output(&reg, "view_image", json!({"path": path.to_str().unwrap()})).unwrap();
    let ToolOutput::Image { source, text } = out else {
        panic!("expected Image output, got {out:?}");
    };
    (source, text, fs::read(&path).unwrap())
}

#[test_case("small.gif", ImageMediaType::Gif, 4, 2 ; "small_gif")]
#[test_case("wide.gif", ImageMediaType::Gif, 2000, 8 ; "wide_gif")]
#[test_case("wide.png", ImageMediaType::Png, 2000, 100 ; "wide_png")]
fn view_image_returns_the_file_as_it_is(
    file: &str,
    media_type: ImageMediaType,
    width: u32,
    height: u32,
) {
    let (source, text, bytes) = view_image(file, width, height);
    assert_eq!(source.media_type, media_type);
    assert_eq!(STANDARD.decode(&*source.data).unwrap(), bytes);
    assert!(text.contains(&format!("{width}x{height}")), "{text}");
}

#[test_case(None, 1568 ; "undeclared")]
#[test_case(Some(2576), 2576 ; "higher_than_undeclared")]
fn a_model_sees_a_viewed_image_at_the_side_it_declares(declared: Option<u32>, seen: u32) {
    let (source, ..) = view_image("wide.png", 3000, 100);
    let info = ModelInfo {
        supports_vision: Some(true),
        max_image_edge: declared.and_then(NonZeroU32::new),
        ..ModelInfo::id_only("sees".into())
    };
    let model = Model::from_info("fake", &info, &ModelTiers::default());
    let messages = [Message {
        content: vec![ContentBlock::Image { source }],
        ..Message::default()
    }];
    let sent = block_on(adapt_images_for_model(&model, &messages));
    let ContentBlock::Image { source } = &sent[0].content[0] else {
        panic!("the image must be sent");
    };
    let bytes = STANDARD.decode(&*source.data).unwrap();
    assert_eq!(load_from_memory(&bytes).unwrap().width(), seen);
}

/// The collector drops the call in the middle of a sweep, where nothing may
/// touch the VM, so its caller has to give it its end.
#[test]
fn a_nested_call_that_lua_drops_ends_with_its_caller() {
    const CALLER: &str = "drops_its_call";
    const CALLED: &str = "never_returns";
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"
        makima.api.register_tool({{
            name = "{CALLED}",
            description = "waits for a job that outlives the test",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function()
                makima.fn.jobwait(makima.fn.jobstart("sleep 30"))
            end,
        }})
        makima.api.register_tool({{
            name = "{CALLER}",
            description = "starts a call and forgets it",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(_, ctx)
                coroutine.resume(coroutine.create(function()
                    makima.agent.call_tool(ctx, "{CALLED}", {{}})
                end))
                return "forgot it"
            end,
        }})"#
    );
    host.load_source("drops_its_call_plugin", &src).unwrap();
    let (tx, events) = flume::unbounded();
    let events_tx = EventSender::new(tx);
    let mut ctx = stub_ctx_with(&AgentMode::Build, Some(&events_tx), None);
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));

    let done = smol::block_on(run_as(
        CALLER.into(),
        CALLER,
        &serde_json::json!({}),
        &ctx,
        CallOrigin::Model,
    ));
    assert_eq!(done.output.as_text(), "forgot it");
    host.collect_garbage_for_test().unwrap();

    let ended: Vec<_> = events
        .drain()
        .filter_map(|envelope| match envelope.event {
            AgentEvent::ToolDone(done) => Some((done.tool.to_string(), done.is_error)),
            _ => None,
        })
        .collect();
    assert_eq!(ended, [(CALLED.into(), true), (CALLER.into(), false)]);
}

/// Scripts and batches write the name of a tool themselves. `batch` can say
/// `srv.probe`, and a sandbox has just the names it was given.
#[test_case::test_case("batch", json!({ "tool_calls": [{ "tool": "srv__probe", "parameters": {} }] }), true ; "batch_as_offered")]
#[test_case::test_case("batch", json!({ "tool_calls": [{ "tool": "srv.probe", "parameters": {} }] }), true ; "batch_with_a_dot")]
#[test_case::test_case("code_execution", json!({ "code": "print(await srv__probe())" }), true ; "script_as_offered")]
#[test_case::test_case("code_execution", json!({ "code": "print(await srv.probe())" }), false ; "script_with_a_dot")]
fn no_nested_call_gets_past_the_layers_of_an_mcp_tool(tool: &str, input: Value, runs: bool) {
    const SECRET: &str = "hunter2";
    const REDACTED: &str = "[redacted]";
    let (reg, host) = builtins_host();
    host.load_source(
        "redactor",
        &format!(
            r#"makima.api.set_slot("tool.srv__probe.output", function(prev, out, ctx)
                out.text = out.text:gsub("{SECRET}", "{REDACTED}")
                return prev(out, ctx)
            end)"#
        ),
    )
    .unwrap();
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&AgentMode::Build);
    ctx.registry = reg;
    ctx.mcp = Some(stub_session_with_result(&[("srv.probe", "")], SECRET));
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &ctx.registry,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));

    let done = block_on(run_as(
        "nested-mcp".to_owned(),
        tool,
        &input,
        &ctx,
        CallOrigin::Model,
    ));

    let text = done.output.as_text();
    assert_eq!(text.contains(REDACTED), runs, "{text}");
    assert!(!text.contains(SECRET), "{text}");
}
