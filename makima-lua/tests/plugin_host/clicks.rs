use super::*;
use crate::support::BUNDLE;
use makima_agent::agent::tool_dispatch;

const USAGE_TOOL_NAME: &str = "usage_child";

const USAGE_VALUE: &str = "12.3k↑ 456↓ $0.123";

const USAGE_OUTPUT: &str = "usage_done";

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

/// Flashed by a click test's handler once its click handler is wired.
const CLICK_ARMED: &str = "click armed";

/// Runs `tool`, whose handler flashes [`CLICK_ARMED`] once its click handler
/// is wired and then parks on `jobstart("sleep 30")`, and clicks it once.
fn click_when_armed(
    host: &PluginHost,
    reg: &ToolRegistry,
    tool: &str,
    click_id: &'static str,
) -> String {
    let actions = host.ui_action_rx();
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
    loop {
        match actions
            .recv_timeout(HANG_GUARD)
            .expect("handler never armed")
        {
            UiAction::Notice { text: message, .. } if message == CLICK_ARMED => break,
            _ => {}
        }
    }
    host.event_handle().request_click(click_id.to_owned(), 0);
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
                makima.notify("{CLICK_ARMED}")
            end
        }})"#,
    );
    host.load_source("live_click", &src).unwrap();
    assert_eq!(
        click_when_armed(&host, &reg, "live_click", LIVE_CLICK_ID),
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
                makima.notify("{CLICK_ARMED}")
            end
        }})"#,
    );
    host.load_source("root_click", &src).unwrap();
    assert_eq!(
        click_when_armed(&host, &reg, "root_click", ROOT_CLICK_ID),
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
            makima_agent::AgentEvent::ToolSnapshot { call, snapshot, .. } if call.id == id => Some(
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

/// One script can make more calls than the cache holds, so its calls stay out
/// of it and are restored on a click.
#[test]
fn nested_calls_do_not_push_out_the_calls_of_the_model() {
    const WARM_ID: &str = "warm-model-call";
    let (reg, host) = warm_host(false, true);
    let (ctx, rx) = warm_ctx(WARM_ID);
    exec_warm_tool(&reg, WARM_TOOL_NAME, &ctx).expect("tool output");
    let body = recv_live_buf(&rx, WARM_ID).expect("live buf published");
    for _ in 0..=WARM_TOOL_CAP {
        let call = tool_dispatch::nested_call(&ctx, WARM_TOOL_NAME, &serde_json::json!({}));
        exec_warm_tool(&reg, WARM_TOOL_NAME, &ctx.for_child(call)).expect("tool output");
    }

    host.event_handle().request_click(WARM_ID.to_owned(), 0);
    barrier(&host);

    assert_eq!(body.read()[0].spans[0].text, WARM_CLICK_LINE);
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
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
