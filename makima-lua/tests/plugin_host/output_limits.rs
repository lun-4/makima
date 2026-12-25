use super::*;
#[cfg(unix)]
use makima_agent::Envelope;
use makima_agent::test_util::poll_until;
#[cfg(unix)]
use makima_agent::tools::{local_tool, offload::OffloadBackend};
#[cfg(unix)]
use std::{io, sync::Mutex};

const ZERO_LINES_OPTION: &str = "max_output_lines";

const ZERO_BASH_TIMEOUT_SECS: u64 = 10;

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

const BASH_CANCEL_ID: &str = "bash-cancel-1";

/// Mirrors the cancelled marker in `plugins/lib/makima/partial.lua`, split
/// around the elapsed time.
const BASH_PARTIAL_MARKER_HEAD: &str = "[cancelled by user after ";

const BASH_PARTIAL_MARKER_TAIL: &str = ", output above is partial]";

const BASH_PARTIAL_CMD: &str = "printf '%s_%s\\n' partial probe && sleep 30";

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

    let buf = await_live_buf(&events, &result_rx, BASH_CANCEL_ID);
    wait_for_partial_output(&buf);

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

fn wait_for_partial_output(buf: &makima_agent::SharedBuf) {
    block_on(poll_until(CANCEL_TEST_TIMEOUT, || {
        buf.take().text().contains(BASH_PARTIAL_PROBE).then_some(())
    }))
    .expect("bash output never reached the live buf");
}

/// The live buf {id} publishes, failing if its call settles first.
fn await_live_buf<T: std::fmt::Debug>(
    events: &flume::Receiver<makima_agent::Envelope>,
    result: &flume::Receiver<T>,
    id: &str,
) -> Arc<makima_agent::SharedBuf> {
    let deadline = std::time::Instant::now() + CANCEL_TEST_TIMEOUT;
    loop {
        let published = flume::Selector::new()
            .recv(events, |env| match env.expect("event sender alive").event {
                makima_agent::AgentEvent::LiveToolBuf { call, body } if call.id == id => Some(body),
                _ => None,
            })
            .recv(result, |settled| {
                panic!("call settled before publishing its live buf: {settled:?}")
            })
            .wait_deadline(deadline)
            .expect("call never published its live buf");
        if let Some(buf) = published {
            return buf;
        }
    }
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
const HOOK_PLUGIN: &str = "output_hook";
#[cfg(unix)]
const SMALL_OUTPUT_LINES: usize = 5;

struct OffloadOutputHook {
    deny: bool,
}

impl ToolHook for OffloadOutputHook {
    fn layers(&self, _tool: &str, stage: HookStage) -> Layers {
        (stage == HookStage::Output)
            .then(|| Arc::from(HOOK_PLUGIN))
            .into_iter()
            .collect()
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
    let done = smol::block_on(run_as(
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
    fn layers(&self, _: &str, stage: HookStage) -> Layers {
        (stage == HookStage::Output)
            .then(|| Arc::from(HOOK_PLUGIN))
            .into_iter()
            .collect()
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
            run_as(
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
        trigger.cancel_at(Instant::now() - A_MINUTE);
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

/// Only the text the hook returned is saved. A hook that threw would leave
/// the sentinel in it.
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
        run_as(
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
    let saved = only_offloaded(dir.path());
    assert!(saved.contains(BASH_TIMEOUT_REDACTED), "{saved}");
    assert!(!saved.contains(BASH_TIMEOUT_SENTINEL), "{saved}");
}

/// What a frontend that follows {events} shows of the bodies in the end.
#[cfg(unix)]
fn bodies_left(events: &flume::Receiver<Envelope>, shown: &mut HashMap<String, String>) {
    for envelope in events.drain() {
        match envelope.event {
            AgentEvent::LiveToolBuf { call, body } => {
                shown.insert(call.id, body.take().text());
            }
            AgentEvent::ToolSnapshot { call, snapshot, .. } => {
                shown.insert(call.id, snapshot.text());
            }
            AgentEvent::ToolBodyCleared { call } => {
                shown.remove(&call.id);
            }
            _ => {}
        }
    }
}

/// A call whose command has printed the probe and does not end by itself.
#[cfg(unix)]
struct Printing {
    call: smol::Task<makima_agent::ToolDoneEvent>,
    trigger: makima_agent::cancel::CancelTrigger,
    events: flume::Receiver<Envelope>,
    bufs: HashMap<String, Arc<makima_agent::SharedBuf>>,
    dir: tempfile::TempDir,
    _session: makima_agent::session::coordinator::SessionCoordinatorHandle,
}

#[cfg(unix)]
fn prints_the_probe(text: &str) -> bool {
    text.contains(BASH_PARTIAL_PROBE)
}

#[cfg(unix)]
impl Printing {
    /// Waits for {ended} calls under this one too.
    fn start(
        reg: &Arc<ToolRegistry>,
        host: &PluginHost,
        tool: &'static str,
        input: fn(&str) -> Value,
        ended: usize,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (mut ctx, session) = offload_ctx(host, &disk_store(dir.path()));
        ctx.config.max_output_lines = SMALL_OUTPUT_LINES;
        ctx.registry = Arc::clone(reg);
        ctx.turn_bindings = Arc::new(TurnToolBindings::capture(reg, &ctx.local_tools, None));
        let (trigger, token) = CancelToken::new();
        ctx.cancel = token;
        let (events_tx, events) = flume::unbounded();
        ctx.event_tx = EventSender::new(events_tx);
        let lines = SMALL_OUTPUT_LINES * 2;
        let input = input(&format!(
            "for i in $(seq {lines}); do {BASH_PROBE_COMMAND}; done; kill -STOP $$"
        ));
        let call = smol::spawn(async move {
            run_as(
                OFFLOAD_HOOK_ID.to_owned(),
                tool,
                &input,
                &ctx,
                CallOrigin::Model,
            )
            .await
        });
        let mut bufs: HashMap<_, Arc<makima_agent::SharedBuf>> = HashMap::new();
        let mut done = 0;
        poll_until_within(CANCEL_TEST_TIMEOUT, "bash must print", || {
            for envelope in events.try_iter() {
                match envelope.event {
                    AgentEvent::LiveToolBuf { call, body } => drop(bufs.insert(call.id, body)),
                    AgentEvent::ToolBodyCleared { call } => drop(bufs.remove(&call.id)),
                    AgentEvent::ToolDone(_) => done += 1,
                    _ => {}
                }
            }
            let mut texts = bufs.values().map(|buf| buf.take().text());
            (done == ended && texts.any(|text| prints_the_probe(&text))).then_some(())
        });
        Self {
            call,
            trigger,
            events,
            bufs,
            dir,
            _session: session,
        }
    }

    /// Cancels the call as if that had been {at}, and returns what it answers
    /// and the files it saved. The probe is in neither, nor on the screen.
    fn cancel_at(self, at: Instant) -> (String, Vec<String>) {
        self.trigger.cancel_at(at);
        let done = block_on(self.call);
        let mut shown = self
            .bufs
            .iter()
            .map(|(id, buf)| (id.clone(), buf.take().text()))
            .collect();
        bodies_left(&self.events, &mut shown);
        let files = std::fs::read_dir(self.dir.path()).unwrap();
        let saved: Vec<_> = files
            .map(|file| std::fs::read_to_string(file.unwrap().path()).unwrap())
            .collect();
        let output = done.output.as_text().to_string();
        for text in shown.values().chain(&saved).chain([&output]) {
            assert!(!prints_the_probe(text), "{text}");
        }
        (output, saved)
    }
}

/// Longer than an output hook gets after a cancel, by far. A Windows machine that
/// has just started has no instant long before.
const A_MINUTE: Duration = Duration::from_secs(60);

#[cfg(unix)]
const PROBE_HIDDEN: &str = "[hidden]";

/// Takes the probe out of what {tools} print, after it ran {before}.
#[cfg(unix)]
fn load_probe_filter(host: &PluginHost, tools: &[&str], before: &str) {
    let source = format!(
        r#"for _, name in ipairs({{ "{}" }}) do
            makima.api.set_slot("tool." .. name .. ".output", function(prev, out, ctx)
                {before}
                out.text = out.text:gsub("{BASH_PARTIAL_PROBE}", "{PROBE_HIDDEN}")
                return prev(out, ctx)
            end)
        end"#,
        tools.join("\", \"")
    );
    host.load_source(HOOK_PLUGIN, &source).unwrap();
}

#[cfg(unix)]
fn probes_in_a_batch(command: &str) -> Value {
    json!({ "tool_calls": [
        { "tool": "bash", "parameters": { "command": BASH_PROBE_COMMAND } },
        { "tool": "bash", "parameters": { "command": command } },
    ] })
}

#[cfg(unix)]
const WAIT_FOR_A_JOB: &str = r#"assert(makima.fn.jobwait(assert(makima.fn.jobstart("true"))))"#;

/// Esc while a command runs. Its lines are on the screen before a hook can see
/// them, and must not stay there. What the hook leaves of them is the partial
/// output that the model reads, and all that is saved.
///
/// The host waits 5 seconds for a batch to come back after Esc, so a slow machine
/// can lose the output of a call that ends in that time. One of the calls has
/// ended before.
#[cfg(unix)]
#[test_case::test_case("bash", &["bash"], "", 0, |command| json!({ "command": command }) ; "bash")]
#[test_case::test_case("bash", &["bash"], WAIT_FOR_A_JOB, 0, |command| json!({ "command": command }) ; "a_hook_that_waits")]
#[test_case::test_case("batch", &["bash"], "", 1, probes_in_a_batch ; "calls_in_a_batch")]
#[test_case::test_case("batch", &["bash", "batch"], "", 1, probes_in_a_batch ; "the_batch_too")]
#[test_case::test_case("code_execution", &["bash", "code_execution"], "", 0, |command| json!({ "code": format!("print('partial' + '_probe')\nawait bash(command={})", json!(command)) }) ; "a_script")]
fn esc_leaves_what_the_output_hook_leaves(
    tool: &'static str,
    hooked: &[&str],
    before: &str,
    ended: usize,
    input: fn(&str) -> Value,
) {
    let (reg, host) = builtins_host();
    load_probe_filter(&host, hooked, before);

    let printing = Printing::start(&reg, &host, tool, input, ended);
    // However slow the machine is, the hook has the time it needs.
    let (output, saved) = printing.cancel_at(Instant::now() + A_MINUTE);

    assert!(output.contains(PROBE_HIDDEN), "{output}");
    assert!(output.contains("cancelled by user"), "{output}");
    if tool == "bash" {
        assert_eq!(saved.len(), 1, "{output}");
        assert!(saved[0].contains(PROBE_HIDDEN), "{saved:?}");
    }
}

/// Only guards against hangs, but ends before the window of an output hook does.
#[cfg(unix)]
const LUA_THREAD_WATCHDOG: Duration = Duration::from_secs(30);

/// Esc while the hook itself loops for ever. The output is held back, and the
/// plugins get their thread back.
#[cfg(unix)]
#[test_case::test_case("bash", |command| json!({ "command": command }) ; "bash")]
#[test_case::test_case("batch", |command| json!({ "tool_calls": [{ "tool": "bash", "parameters": { "command": command } }] }) ; "batch")]
fn esc_ends_an_output_hook_that_never_does(tool: &'static str, input: fn(&str) -> Value) {
    let (reg, host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let asked = dir.path().join("asked");
    let hangs = format!(
        r#"makima.fn.jobwait(makima.fn.jobstart("echo > '{}'")) while true do end"#,
        asked.display()
    );
    load_probe_filter(&host, &["bash"], &hangs);
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let next_ctx = ctx.clone();
    let (trigger, token) = CancelToken::new();
    ctx.cancel = token;
    let input = input(BASH_PROBE_COMMAND);
    let id = OFFLOAD_HOOK_ID.to_owned();
    let call = smol::spawn(async move { run_as(id, tool, &input, &ctx, CallOrigin::Model).await });
    poll_until_within(CANCEL_TEST_TIMEOUT, "the hook must run", || {
        asked.exists().then_some(())
    });

    trigger.cancel_at(Instant::now() - A_MINUTE);

    let settled = async {
        let output = call.await.output.as_text().to_string();
        let input = json!({ "pattern": "*", "path": dir.path() });
        let id = OFFLOAD_HOOK_ID.to_owned();
        let next = run_as(id, "glob", &input, &next_ctx, CallOrigin::Model).await;
        (output, next)
    };
    let (output, next) = smol::block_on(futures_lite::future::or(settled, async {
        smol::Timer::after(LUA_THREAD_WATCHDOG).await;
        panic!("the hook still holds the Lua thread");
    }));
    assert!(!prints_the_probe(&output), "{output}");
    let why = format!("the output hook of plugin '{HOOK_PLUGIN}' did not finish within 2 seconds");
    // The host may have given up on a batch by now.
    if tool == "bash" {
        assert!(output.contains(&why), "{output}");
    }
    assert!(!next.is_error, "{}", next.output.as_text());
}

#[cfg(unix)]
#[test]
fn a_hook_that_changes_nothing_leaves_the_body() {
    let (reg, host) = builtins_host();
    host.load_source(
        "probe_pass",
        r#"makima.api.set_slot("tool.bash.output", function(prev, out, ctx)
            return prev(out, ctx)
        end)"#,
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let (events_tx, events) = flume::unbounded();
    ctx.event_tx = EventSender::new(events_tx);

    let done = block_on(run_as(
        OFFLOAD_HOOK_ID.to_owned(),
        "bash",
        &json!({ "command": BASH_PROBE_COMMAND }),
        &ctx,
        CallOrigin::Model,
    ));

    let mut shown = HashMap::new();
    bodies_left(&events, &mut shown);
    assert!(done.output.as_text().contains(BASH_PARTIAL_PROBE));
    assert!(
        shown.values().any(|text| text.contains(BASH_PARTIAL_PROBE)),
        "{shown:?}"
    );
}

/// A hook that breaks and quotes the output in its error. Nothing of the output
/// is left in the reply, in a file or on the screen.
#[cfg(unix)]
#[test_case::test_case("bash", |command| json!({ "command": command }) ; "bash")]
#[test_case::test_case("batch", |command| json!({ "tool_calls": [{ "tool": "bash", "parameters": { "command": command } }] }) ; "batch")]
#[test_case::test_case("code_execution", |command| json!({ "code": format!("print(await bash(command={}))", json!(command)) }) ; "code_execution")]
fn a_broken_hook_leaves_nothing_of_the_output(tool: &'static str, input: fn(&str) -> Value) {
    let (reg, host) = builtins_host();
    host.load_source(
        HOOK_PLUGIN,
        r#"makima.api.set_slot("tool.bash.output", function(prev, out, ctx)
            error("cannot read " .. out.text)
        end)"#,
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.config.max_output_lines = SMALL_OUTPUT_LINES;
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let (events_tx, events) = flume::unbounded();
    ctx.event_tx = EventSender::new(events_tx);
    let lines = SMALL_OUTPUT_LINES * 2;

    let done = block_on(run_as(
        OFFLOAD_HOOK_ID.to_owned(),
        tool,
        &input(&format!(
            "for i in $(seq {lines}); do {BASH_PROBE_COMMAND}; done"
        )),
        &ctx,
        CallOrigin::Model,
    ));

    let mut shown = HashMap::new();
    bodies_left(&events, &mut shown);
    let reply = done.output.as_text();
    assert!(reply.contains(HOOK_PLUGIN), "{reply}");
    assert!(!reply.contains(BASH_PARTIAL_PROBE), "{reply}");
    assert!(
        !shown.values().any(|text| text.contains(BASH_PARTIAL_PROBE)),
        "{shown:?}"
    );
    for file in std::fs::read_dir(dir.path()).unwrap() {
        let saved = std::fs::read_to_string(file.unwrap().path()).unwrap();
        assert!(!saved.contains(BASH_PARTIAL_PROBE), "{saved}");
    }
}

#[cfg(unix)]
const HOOK_NEEDLE: &str = "needle-in-the-middle";
#[cfg(unix)]
const HOOK_FOUND: &str = "the hook found it";
#[cfg(unix)]
const HOOK_MISSED: &str = "the hook missed it";

/// The limits apply to what an output hook returns, so the hook itself gets
/// every line whole, and none of the raw output is saved on the way.
#[cfg(unix)]
#[test_case::test_case("bash", json!({ "command": format!("seq 1 {SEQ_LINES}; echo {HOOK_NEEDLE}; seq 1 {SEQ_LINES}") }) ; "bash_middle_line")]
#[test_case::test_case("bash", json!({ "command": format!("head -c 2000000 /dev/zero | tr '\\0' x; echo {HOOK_NEEDLE}") }) ; "bash_end_of_a_long_line")]
#[test_case::test_case("code_execution", json!({ "code": format!("for half in range(2):\n    for i in range({SEQ_LINES}):\n        print(i)\n    print('{HOOK_NEEDLE}' if half == 0 else 'end')") }) ; "code_execution_middle_line")]
fn output_hook_gets_the_whole_output(tool: &str, input: Value) {
    let (reg, host) = builtins_host();
    host.load_source(
        "needle_hook",
        &format!(
            r#"
            makima.api.set_slot("tool.{tool}.output", function(prev, out, ctx)
                local found = out.text:find("{HOOK_NEEDLE}", 1, true)
                out.text = found and "{HOOK_FOUND}" or "{HOOK_MISSED}"
                return prev(out, ctx)
            end)
        "#
        ),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));

    let done = block_on(run_as(
        OFFLOAD_HOOK_ID.to_owned(),
        tool,
        &input,
        &ctx,
        CallOrigin::Nested,
    ));

    assert_eq!(done.output.as_text(), HOOK_FOUND);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

const HOOK_PROBE_TOOL: &str = "hook_probe";
const HOOK_PROBE_LAYER: &str = r#"
    makima.api.set_slot("tool.hook_probe.output", function(prev, out, ctx)
        return prev(out, ctx)
    end)
"#;

#[test_case::test_case("", "false, nil" ; "unhooked")]
#[test_case::test_case(HOOK_PROBE_LAYER, &format!("true, {OUTPUT_HOOKED_MSG}") ; "hooked")]
fn a_call_knows_its_output_hook_and_may_not_log_past_it(layer: &str, expected: &str) {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let src = format!(
        r#"makima.api.register_tool({{
            name = "{HOOK_PROBE_TOOL}",
            description = "reports its output hook",
            schema = {MINIMAL_SCHEMA},
            audiences = {{ "main" }},
            handler = function(_, ctx)
                local _, err = ctx:offload_log()
                return tostring(ctx:output_hooked()) .. ", " .. tostring(err)
            end,
        }})
        {layer}"#
    );
    host.load_source("hook_probe", &src).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));

    let done = block_on(run_as(
        OFFLOAD_HOOK_ID.to_owned(),
        HOOK_PROBE_TOOL,
        &json!({}),
        &ctx,
        CallOrigin::Nested,
    ));

    assert_eq!(done.output.as_text(), expected);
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
    let probe_bytes = BASH_PARTIAL_PROBE.len();
    assert_eq!(
        output,
        format!(
            "[truncated 1 lines, {probe_bytes} bytes; full output not saved: {NO_OFFLOAD_STORE_MSG}]"
        )
    );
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
#[test_case::test_case(disk_store ; "on_disk")]
#[test_case::test_case(|dir| Arc::new(OffloadStore::new(Box::new(SlowBackend(dir.to_path_buf())))) ; "on_a_slow_disk")]
fn cancelled_bash_large_output_keeps_partial_marker_last(open: fn(&Path) -> Arc<OffloadStore>) {
    let (tx, events) = flume::unbounded();
    let event_tx = makima_agent::EventSender::new(tx);
    let (trigger, token) = makima_agent::CancelToken::new();
    let (result_tx, result_rx) = flume::bounded(1);
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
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
            "printf '%*s\\n' {BASH_CANCEL_OUTPUT_BYTES} '' | tr ' ' q; {BASH_PROBE_COMMAND}; kill -STOP $$"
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

    let buf = await_live_buf(&events, &result_rx, BASH_CANCEL_ID);
    wait_for_partial_output(&buf);

    std::thread::sleep(BEFORE_ESC);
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
    let expected = format!(
        "{}\n{BASH_PARTIAL_PROBE}\n",
        "q".repeat(BASH_CANCEL_OUTPUT_BYTES)
    );
    assert_eq!(only_offloaded(dir.path()), expected);
}

/// Longer than Lua may run on after a cancel, as a busy or a slow disk needs.
#[cfg(unix)]
const SLOW_WRITE: Duration = Duration::from_secs(1);
/// Nobody presses Esc within a few milliseconds of the last line, and the
/// watchdog needs some to look at Lua again.
#[cfg(unix)]
const BEFORE_ESC: Duration = Duration::from_millis(200);

#[cfg(unix)]
struct SlowBackend(PathBuf);

#[cfg(unix)]
struct SlowWriter(std::fs::File);

#[cfg(unix)]
impl std::io::Write for SlowWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        std::thread::sleep(SLOW_WRITE);
        self.0.write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

#[cfg(unix)]
impl OffloadBackend for SlowBackend {
    fn create_new(&self, _: &str, _: &[u8]) -> std::io::Result<bool> {
        unreachable!("bash saves its output in a log")
    }

    fn create_writer(&self, name: &str) -> std::io::Result<Box<dyn std::io::Write + Send>> {
        let file = std::fs::File::create_new(self.path(name))?;
        Ok(Box::new(SlowWriter(file)))
    }

    fn total_bytes(&self) -> std::io::Result<u64> {
        Ok(0)
    }

    fn remove_all(&self) -> std::io::Result<()> {
        Ok(())
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

/// Esc on a batch cancels the calls in it, and what they printed until then is
/// part of its reply.
#[cfg(unix)]
#[test]
fn cancelled_batch_keeps_the_partial_output_of_its_bash() {
    let (reg, host) = builtins_host();
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let (trigger, token) = makima_agent::CancelToken::new();
    ctx.cancel = token;
    let command =
        format!("printf '%*s\\n' {BASH_CANCEL_OUTPUT_BYTES} '' | tr ' ' q; kill -STOP $$");
    let input = json!({ "tool_calls": [
        { "tool": "bash", "parameters": { "command": command } },
    ] });
    let batch = smol::spawn(async move {
        run_as(
            BASH_CANCEL_ID.to_owned(),
            "batch",
            &input,
            &ctx,
            CallOrigin::Model,
        )
        .await
    });
    // bash opens its log when Lua has more output than a reply may hold.
    poll_until_within(CANCEL_TEST_TIMEOUT, "bash must print", || {
        std::fs::read_dir(dir.path()).unwrap().next().map(drop)
    });

    trigger.cancel();

    let output = block_on(batch).output.as_text().to_string();
    assert!(output.contains("qqqq"), "{output}");
    let marker = output
        .lines()
        .find(|line| line.starts_with(BASH_PARTIAL_MARKER_HEAD))
        .unwrap_or_else(|| panic!("no partial marker: {output}"));
    assert_partial_marker(marker);
}

const CODE_EXECUTION_BLOCKED_TOOL: &str = "blocked_interpreter_child";

const CODE_EXECUTION_CANCEL_BODY: &str = "first\nsecond\nthird\nfourth";

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const CODE_EXECUTION_CANCEL_WATCHDOG: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct BlockedInterpreterChild {
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
    output: &'static str,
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
            ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain(
                self.output.to_owned().into(),
            )))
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
            output: "",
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
    ctx.call = Some(makima_agent::tools::test_support::stub_call(
        "interpreter-cancel-output",
        &ctx.event_tx,
    ));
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
    let (_, saved) = only_in_memory_offload(&fs);
    assert_eq!(saved, format!("{CODE_EXECUTION_CANCEL_BODY}\n").as_bytes());
    let buf = recv_live_buf(&events_rx, "interpreter-cancel-output").unwrap();
    assert_eq!(
        buf.take().text().matches(BASH_PARTIAL_MARKER_HEAD).count(),
        1
    );
    drop(host);
}

const TWO_SECRETS: &str = "alpha-key and beta-key";
const FILTERS: [&str; 2] = ["alpha", "beta"];

fn filter(key: &str) -> String {
    format!(
        r#"makima.api.set_slot("tool.{CODE_EXECUTION_BLOCKED_TOOL}.output", function(prev, out, ctx)
            out.text = out.text:gsub("{key}%-key", "{key} hidden")
            return prev(out, ctx)
        end)"#
    )
}

fn load_filter(host: &PluginHost, key: &str) {
    host.load_source(key, &filter(key)).unwrap();
}

/// The layer that hides alpha comes back broken.
fn load_broken_filter(host: &PluginHost) {
    let broken = format!(
        r#"makima.api.set_slot("tool.{CODE_EXECUTION_BLOCKED_TOOL}.output", function() error("no") end)"#
    );
    host.load_source(FILTERS[0], &broken).unwrap();
}

/// The layer that hides alpha comes back without the permission to run.
fn load_filter_without_permission(host: &PluginHost) {
    let denied = PluginPermissions::denied();
    host.load_source_with_permissions(FILTERS[0], &filter(FILTERS[0]), denied)
        .unwrap();
}

/// A call that starts under a layer is filtered by it or held back, whatever
/// becomes of the layer while the tool runs. The message names it each time.
#[test_case::test_case(|_| (), None ; "both_stay")]
#[test_case::test_case(|host| load_filter(host, FILTERS[0]), None ; "one_reloads")]
#[test_case::test_case(|host| host.unload(FILTERS[0]).unwrap(), Some("went away while the call ran") ; "one_goes")]
#[test_case::test_case(|host| FILTERS.iter().for_each(|key| host.unload(key).unwrap()), Some("went away while the call ran") ; "both_go")]
#[test_case::test_case(load_broken_filter, Some("raised an error on line 1") ; "one_breaks")]
#[test_case::test_case(load_filter_without_permission, Some("cannot run without every permission") ; "one_loses_its_permission")]
fn output_never_passes_a_layer_that_is_gone(meanwhile: fn(&PluginHost), broke: Option<&str>) {
    let (reg, host) = builtins_host();
    FILTERS.iter().for_each(|key| load_filter(&host, key));
    let (entered_tx, entered) = flume::bounded(1);
    let (release, release_rx) = flume::bounded(1);
    reg.register(
        Arc::new(BlockedInterpreterChild {
            entered: entered_tx,
            release: release_rx,
            output: TWO_SECRETS,
        }),
        ToolSource::Lua {
            plugin: Arc::from("two_secrets"),
        },
    )
    .unwrap();
    let mut ctx = fresh_ctx();
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let call = smol::spawn(async move {
        run_as(
            OFFLOAD_HOOK_ID.to_owned(),
            CODE_EXECUTION_BLOCKED_TOOL,
            &json!({}),
            &ctx,
            CallOrigin::Nested,
        )
        .await
    });
    entered.recv_timeout(CANCEL_TEST_TIMEOUT).unwrap();

    meanwhile(&host);
    release.send(()).unwrap();

    let done = block_on(call);
    let output = done.output.as_text();
    assert_eq!(done.is_error, broke.is_some(), "{output}");
    match broke {
        None => assert_eq!(output, "alpha hidden and beta hidden"),
        Some(what) => {
            let named = format!(
                "{OUTPUT_HELD_BACK} '{}' on tool.{CODE_EXECUTION_BLOCKED_TOOL}.output",
                FILTERS[0]
            );
            assert!(output.starts_with(&named), "{output}");
            assert!(output.contains(what), "{output}");
        }
    }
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
        assert(makima.fn.jobstart("true", {
            on_exit = function()
                ctx:finish({
                    llm_output = input.body, is_error = input.is_error,
                    output_limits = { max_lines = 0, trailer = input.trailer },
                })
            end,
        }))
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
    let (saved, content) = only_in_memory_offload(&fs);
    assert!(content == expected.as_bytes(), "the log lost lines");
    assert!(saved.starts_with(&store_dir), "{}", saved.display());
    assert!(!saved.exists(), "nothing may reach the disk");
    assert!(err.contains(&saved.display().to_string()), "{err}");
}

#[cfg(unix)]
const FAILING_LOCAL_TOOL: &str = "failing_local_tool";
#[cfg(unix)]
const LOGGED_FAILURE: &str = "tool failed";
/// What the failing tools say, in two parts so that no command contains it.
#[cfg(unix)]
const FAILURE: [&str; 2] = ["unfiltered-", "output"];

#[cfg(unix)]
#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

#[cfg(unix)]
impl io::Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The log has the reason of a failure, but not when a hook may still take
/// something out of it.
#[cfg(unix)]
#[test_case::test_case("bash", false ; "bash_without_a_hook")]
#[test_case::test_case("bash", true ; "bash")]
#[test_case::test_case(FAILING_LOCAL_TOOL, false ; "a_local_tool_without_a_hook")]
#[test_case::test_case(FAILING_LOCAL_TOOL, true ; "a_local_tool")]
fn the_log_of_a_failed_call_has_no_output_that_a_hook_filters(tool: &str, hooked: bool) {
    let (reg, host) = builtins_host();
    if hooked {
        let layer = format!(
            r#"makima.api.set_slot("tool.{tool}.output", function() return {{ text = "" }} end)"#
        );
        host.load_source(HOOK_PLUGIN, &layer).unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let (mut ctx, _session) = offload_ctx(&host, &disk_store(dir.path()));
    ctx.registry = Arc::clone(&reg);
    ctx.local_tools = Arc::new(HashMap::from([(
        FAILING_LOCAL_TOOL.to_owned(),
        local_tool(ToolAudience::MODEL, |_, _| {
            Box::pin(async { Err(FAILURE.concat()) })
        }),
    )]));
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let log = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer({
            let log = log.clone();
            move || log.clone()
        })
        .finish();

    let done = tracing::subscriber::with_default(subscriber, || {
        block_on(run_as(
            OFFLOAD_HOOK_ID.to_owned(),
            tool,
            &json!({ "command": format!("printf '%s%s' {}; exit 1", FAILURE.join(" ")) }),
            &ctx,
            CallOrigin::Model,
        ))
    });

    assert!(done.is_error);
    let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert!(log.contains(LOGGED_FAILURE), "{log}");
    assert_eq!(log.contains(&FAILURE.concat()), !hooked, "{log}");
}
