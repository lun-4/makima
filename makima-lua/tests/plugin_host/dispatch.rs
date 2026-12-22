use super::*;
use crate::support::BUNDLE;

const QUESTION_ANSWERS: &str = r#"{"answers":[["a"],["x","y"]]}"#;

const QUESTION_ANSWER_TEXT: &str = "Q1: a\nQ2: x, y";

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
