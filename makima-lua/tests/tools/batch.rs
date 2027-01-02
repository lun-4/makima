//! Tests the batch plugin's policy end-to-end: real plugin source, real
//! `makima.async.gather`, with tool dispatch replaced by a scriptable Lua stub.

use std::sync::Arc;
use std::time::Duration;

use makima_agent::cancel::CancelToken;
use makima_agent::tools::test_support::{run_as, stub_ctx};
use makima_agent::tools::{CallOrigin, Deadline, ToolContext, ToolRegistry, TurnToolBindings};
use makima_agent::{AgentEvent, AgentMode, EventSender, ToolOutput};
use makima_domain::calls::ChildCalls;
use makima_lua::{PluginHost, UiAction};
use serde_json::{Value, json};
use test_case::test_case;

use crate::support::BUNDLE;

const BATCH_PLUGIN_SRC: &str = include_str!("../../../plugins/batch/init.lua");

// Mirrors of the plugin's format contracts.
const MAX_BATCH_SIZE: usize = 25;
const ERROR_PREFIX: &str = "[ERROR] ";
const EMPTY_ERROR: &str = "provide at least one tool call";
const NESTED_ERROR: &str = "cannot nest batch inside batch";
const DISCARDED_ERROR: &str = "maximum of 25 tools per batch";
const CANCELLED_ERROR: &str = "cancelled";
const TIMEOUT_ERROR: &str = "timeout";
const SUMMARY_ALL_OK_FMT: &str = "All {} tools executed successfully.";
const SUMMARY_MIXED_FMT: &str = "Executed {}/{} successfully. {} failed.";
const CANCELLED_BY_USER: &str = "cancelled by user";
const TIMED_OUT: &str = "timed out";

const BATCH_TOOL: &str = "batch";
const PROBE_TOOL: &str = "probe";
const OK_TOOL: &str = "ok";
const PARKJOB_TOOL: &str = "parkjob";
const PARKJOB_OUTPUT: &str = "parkjob_done";
const BOOM_TOOL: &str = "boom";
const BOOM_ERR: &str = "stub tool exploded";
const PARTIAL_TOOL: &str = "partial";
const PARTIAL_ERR: &str = "half the output [cancelled by user after 3s, output above is partial]";
const CUT_TOOL: &str = "cut";
const STUCK_TOOL: &str = "stuck";
const SPIN_TOOL: &str = "spin";
/// How long a `parkjob` child sits in an await that ignores the token, like a
/// child tool mid-request. It only has to outlast the cancel that follows its
/// start, and stay well inside the host's 5s abandon window.
const PARK_SECS: f32 = 2.0;
/// How often a child told to park until a file exists looks for it.
const RELEASE_POLL_SECS: f32 = 0.05;
/// The file the test creates to end the park of such a child.
const RELEASE_FILE: &str = "released";
/// Ends a batch while its `parkjob` child still parks.
const SHORT_DEADLINE: Duration = Duration::from_millis(200);
/// Deliberately generous: no assertion here is a race against the clock,
/// so a slow machine costs time only when a test is already failing.
const START_TIMEOUT: Duration = Duration::from_secs(30);
/// Only a batch that never settles waits this long.
const BATCH_RESULT_TIMEOUT: Duration = Duration::from_secs(30);
/// What the stub notifies when a child that parks or spins has started.
const STARTED: &str = "started ";

/// `makima.agent.call_tool` and `refuse_call` are stubbed; `makima.async.gather` and the semaphore
/// stay real, so the park/release pair proves children genuinely overlap.
const STUB_PRELUDE: &str = r#"
recorder = { calls = {}, refused = {} }
local sem = makima.async.semaphore(1)
local held = sem:acquire()

-- Sleeps, or with `release` waits until that file exists, so that a test
-- ends the park when it wants rather than against the clock.
local function park_command(input)
  if input.release then
    return "while [ ! -e '" .. input.release .. "' ]; do sleep @RELEASE_POLL_SECS@; done"
  end
  return "sleep @PARK_SECS@"
end

makima.agent.call_tool = function(ctx, name, input, opts)
  recorder.calls[#recorder.calls + 1] = { tool = name, params = input }
  if name == "ok" then
    return "ok:" .. tostring(input.tag or "?")
  elseif name == "park" then
    -- Deadlocks unless a sibling runs concurrently and releases.
    local p = sem:acquire()
    p:release()
    return "parked_done"
  elseif name == "release" then
    held:release()
    return "released_done"
  elseif name == "boom" then
    return nil, "@BOOM_ERR@"
  elseif name == "parkjob" then
    -- Parks in an await that ignores the token, like a real child tool
    -- waiting on a request.
    makima.notify("@STARTED@" .. name)
    makima.fn.jobwait(assert(makima.fn.jobstart(park_command(input))))
    return "@PARKJOB_OUTPUT@"
  elseif name == "partial" then
    -- Parks past the sweep, then comes back with more than "cancelled".
    makima.notify("@STARTED@" .. name)
    makima.fn.jobwait(assert(makima.fn.jobstart(park_command(input))))
    return nil, "@PARTIAL_ERR@"
  elseif name == "cut" then
    -- Comes back once the cancel reaches it, as bash does.
    makima.notify("@STARTED@" .. name)
    return nil, makima.async.await(1, function(done)
      makima.async.on_cancel(function()
        done("@PARTIAL_ERR@")
      end)
    end)
  elseif name == "stuck" then
    makima.notify("@STARTED@" .. name)
    makima.async.await(1, function() end)
  elseif name == "spin" then
    -- Never yields, so nothing but the watchdog can end it.
    makima.notify("@STARTED@" .. name)
    while true do end
  end
  return nil, "unknown tool: " .. name
end

makima.agent.refuse_call = function(ctx, name, input, reason)
  recorder.refused[#recorder.refused + 1] = { tool = name, reason = reason }
  return true
end

makima.api.register_tool({
  name = "probe",
  description = "recorder snapshot",
  schema = { type = "object", properties = {}, additionalProperties = false },
  audiences = { "main" },
  handler = function(input, ctx)
    return (makima.json.encode(recorder))
  end,
})

"#;

fn load_batch_host() -> (Arc<ToolRegistry>, PluginHost) {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let prelude = STUB_PRELUDE
        .replace("@BOOM_ERR@", BOOM_ERR)
        .replace("@STARTED@", STARTED)
        .replace("@PARKJOB_OUTPUT@", PARKJOB_OUTPUT)
        .replace("@PARTIAL_ERR@", PARTIAL_ERR)
        .replace("@PARK_SECS@", &PARK_SECS.to_string())
        .replace("@RELEASE_POLL_SECS@", &RELEASE_POLL_SECS.to_string());
    host.load_source("batch_policy", &format!("{prelude}\n{BATCH_PLUGIN_SRC}"))
        .unwrap();
    (reg, host)
}

fn output_text(out: ToolOutput) -> String {
    match out {
        ToolOutput::Plain(s) | ToolOutput::Markdown(s) => s.text,
        other => panic!("unexpected output: {other:?}"),
    }
}

fn exec_with_ctx(
    reg: &ToolRegistry,
    name: &str,
    input: Value,
    ctx: &ToolContext,
) -> Result<ToolOutput, String> {
    let entry = reg
        .get(name)
        .unwrap_or_else(|| panic!("tool {name} not registered"));
    let inv = entry.tool.parse(&input).expect("parse failed");
    smol::block_on(async { inv.execute(ctx).await }).output
}

fn exec_tool(reg: &ToolRegistry, name: &str, input: Value) -> Result<String, String> {
    exec_with_ctx(reg, name, input, &stub_ctx(&AgentMode::Build)).map(output_text)
}

fn batch_input(tool_calls: Value) -> Value {
    json!({ "tool_calls": tool_calls })
}

/// Same as [`run_batch`], but the run's token is tripped before a single
/// child starts, standing in for esc pressed while the batch is in flight.
fn run_cancelled_batch(reg: &ToolRegistry, tool_calls: Value) -> Result<String, String> {
    let mut ctx = stub_ctx(&AgentMode::Build);
    let (trigger, token) = CancelToken::new();
    trigger.cancel();
    ctx.cancel = token;
    exec_with_ctx(reg, BATCH_TOOL, batch_input(tool_calls), &ctx).map(output_text)
}

fn run_batch(reg: &ToolRegistry, tool_calls: Value) -> Result<String, String> {
    exec_tool(reg, BATCH_TOOL, batch_input(tool_calls))
}

fn recorder(reg: &ToolRegistry) -> Value {
    let out = exec_tool(reg, PROBE_TOOL, json!({})).expect("probe failed");
    serde_json::from_str(&out).expect("probe returned invalid json")
}

fn recorded_calls(reg: &ToolRegistry) -> Vec<Value> {
    recorder(reg)["calls"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn recorded_refusals(reg: &ToolRegistry) -> Vec<Value> {
    recorder(reg)["refused"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn section(tool: &str, body: &str) -> String {
    format!("## {tool}\n{body}\n\n")
}

fn summary_all_ok(total: usize) -> String {
    SUMMARY_ALL_OK_FMT.replacen("{}", &total.to_string(), 1)
}

fn cut_short(how: &str, finished: usize, total: usize) -> String {
    format!("[batch {how}, {finished} of {total} calls had finished]")
}

fn summary_mixed(ok: usize, total: usize, failed: usize) -> String {
    SUMMARY_MIXED_FMT
        .replacen("{}", &ok.to_string(), 1)
        .replacen("{}", &total.to_string(), 1)
        .replacen("{}", &failed.to_string(), 1)
}

#[test]
fn all_success_exact_llm_output() {
    let (reg, _host) = load_batch_host();
    let out = run_batch(
        &reg,
        json!([
            { "tool": "ok", "parameters": { "tag": "a" } },
            { "tool": "ok", "parameters": { "tag": "b" } },
        ]),
    )
    .expect("batch failed");
    let expected = format!(
        "{}{}{}",
        section("ok", "ok:a"),
        section("ok", "ok:b"),
        summary_all_ok(2)
    );
    assert_eq!(out, expected);
}

/// The grace is a budget, not a licence to hang: a child that never yields
/// still gets shot, so esc hands the session back instead of wedging it
/// until the outer backstop timeout. The kill lands inside the child, so
/// the batch survives and reports it cancelled like any other child. The
/// batch is cancelled either way: whether its cancel hook ran before it
/// returned depends on the clock, and must not decide the reply.
#[test]
fn runaway_child_under_cancel_still_terminates() {
    let batch = start_batch(json!([{ "tool": SPIN_TOOL, "parameters": {} }]));
    batch.wait_for(&[SPIN_TOOL]);

    batch.trigger.cancel();

    let outcome = batch
        .result
        .recv_timeout(BATCH_RESULT_TIMEOUT)
        .expect("a never-yielding child must be killed, not run forever");
    let expected = format!(
        "{}{}",
        section(SPIN_TOOL, &format!("{ERROR_PREFIX}{CANCELLED_ERROR}")),
        cut_short(CANCELLED_BY_USER, 0, 1)
    );
    assert_eq!(outcome, Err(expected));
}

/// A batch running on its own thread, with what a cancel test needs to press
/// esc at a chosen moment: what its children say, the trigger, and where its
/// result lands.
struct RunningBatch {
    trigger: makima_agent::cancel::CancelTrigger,
    actions: flume::Receiver<UiAction>,
    result: flume::Receiver<Result<String, String>>,
}

impl RunningBatch {
    /// Waits until each of {tools} has started.
    fn wait_for(&self, tools: &[&str]) {
        let mut waiting = tools.to_vec();
        while !waiting.is_empty() {
            let action = self.actions.recv_timeout(START_TIMEOUT);
            if let UiAction::Notice { text, .. } = action.expect("a child never started")
                && let Some(tool) = text.strip_prefix(STARTED)
            {
                waiting.retain(|name| *name != tool);
            }
        }
    }
}

fn start_batch(tool_calls: Value) -> RunningBatch {
    let (trigger, token) = CancelToken::new();
    let (reg, host) = load_batch_host();
    let actions = host.ui_action_rx();
    let (result_tx, result) = flume::bounded(1);
    std::thread::spawn(move || {
        let _host = host;
        let mut ctx = stub_ctx(&AgentMode::Build);
        ctx.cancel = token;
        let input = batch_input(tool_calls);
        result_tx
            .send(exec_with_ctx(&reg, BATCH_TOOL, input, &ctx).map(output_text))
            .ok();
    });
    RunningBatch {
        trigger,
        actions,
        result,
    }
}

/// Children that already finished keep their own status and output. One whose
/// call ends after the sweep trades the placeholder for how it ended: the model
/// must not read "cancelled" about work that was done. The parked ones end
/// when the test says, well inside the host's abandon window however busy
/// the machine is.
#[test]
fn cancel_mid_flight_reports_every_call_as_it_ended() {
    let folder = tempfile::tempdir().unwrap();
    let release = folder.path().join(RELEASE_FILE);
    let parked = json!({ "release": release });
    let batch = start_batch(json!([
        { "tool": OK_TOOL, "parameters": { "tag": "a" } },
        { "tool": PARKJOB_TOOL, "parameters": parked },
        { "tool": PARTIAL_TOOL, "parameters": parked },
        { "tool": BOOM_TOOL, "parameters": {} },
    ]));
    batch.wait_for(&[PARKJOB_TOOL, PARTIAL_TOOL]);

    batch.trigger.cancel();
    std::fs::write(&release, "").unwrap();

    let expected = format!(
        "{}{}{}{}{}",
        section(OK_TOOL, "ok:a"),
        section(PARKJOB_TOOL, PARKJOB_OUTPUT),
        section(PARTIAL_TOOL, &format!("{ERROR_PREFIX}{PARTIAL_ERR}")),
        section(BOOM_TOOL, &format!("{ERROR_PREFIX}{BOOM_ERR}")),
        cut_short(CANCELLED_BY_USER, 3, 4)
    );
    let settled = batch
        .result
        .recv_timeout(BATCH_RESULT_TIMEOUT)
        .expect("batch must settle instead of hanging on its cancelled children");
    assert_eq!(settled, Err(expected));
}

/// Every call can end well after the cancel. The batch still says that the user
/// wanted it to stop.
#[test]
fn a_cancelled_batch_never_reads_as_a_success() {
    let batch = start_batch(json!([{ "tool": PARKJOB_TOOL, "parameters": {} }]));
    batch.wait_for(&[PARKJOB_TOOL]);

    batch.trigger.cancel();

    let expected = format!(
        "{}{}",
        section(PARKJOB_TOOL, PARKJOB_OUTPUT),
        cut_short(CANCELLED_BY_USER, 1, 1)
    );
    let settled = batch.result.recv_timeout(BATCH_RESULT_TIMEOUT).unwrap();
    assert_eq!(settled, Err(expected));
}

/// The host stops waiting for a call that ignores the cancel. What the other
/// calls brought until then must not go with it.
#[test]
fn a_call_that_never_ends_does_not_take_the_output_of_the_others() {
    let batch = start_batch(json!([
        { "tool": CUT_TOOL, "parameters": {} },
        { "tool": STUCK_TOOL, "parameters": {} },
    ]));
    batch.wait_for(&[CUT_TOOL, STUCK_TOOL]);

    batch.trigger.cancel();

    let expected = format!(
        "{}{}{}",
        section(CUT_TOOL, &format!("{ERROR_PREFIX}{PARTIAL_ERR}")),
        section(STUCK_TOOL, &format!("{ERROR_PREFIX}{CANCELLED_ERROR}")),
        cut_short(CANCELLED_BY_USER, 0, 2)
    );
    let settled = batch
        .result
        .recv_timeout(BATCH_RESULT_TIMEOUT)
        .expect("the host must give up on a call that never ends");
    assert_eq!(settled, Err(expected));
}

/// A deadline must not read as an Esc, or the model does not know that it can
/// try again with more time.
#[test]
fn a_deadline_names_itself_as_the_reason() {
    let (reg, _host) = load_batch_host();
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.deadline = Deadline::after(SHORT_DEADLINE);
    let tool_calls = json!([
        { "tool": OK_TOOL, "parameters": { "tag": "a" } },
        { "tool": PARKJOB_TOOL, "parameters": {} },
    ]);
    let out = exec_with_ctx(&reg, BATCH_TOOL, batch_input(tool_calls), &ctx).map(output_text);
    let expected = format!(
        "{}{}{}",
        section(OK_TOOL, "ok:a"),
        section(PARKJOB_TOOL, &format!("{ERROR_PREFIX}{TIMEOUT_ERROR}")),
        cut_short(TIMED_OUT, 1, 2)
    );
    assert_eq!(out, Err(expected));
}

/// Esc pressed before the batch is even dispatched: the handler still runs
/// (only `makima.async.run` spawns are skipped on a cancelled token) and
/// `gather` runs every fun it was handed, so only the batch itself can stop a
/// swept child from executing anyway. A child born terminal keeps its own
/// error, so the two sweeps never settle the same child twice.
#[test]
fn cancelled_batch_dispatches_nothing_and_keeps_born_terminal_errors() {
    let (reg, _host) = load_batch_host();
    let out = run_cancelled_batch(
        &reg,
        json!([
            { "tool": BATCH_TOOL, "parameters": { "tool_calls": [] } },
            { "tool": OK_TOOL, "parameters": { "tag": "a" } },
        ]),
    )
    .expect_err("a cancelled batch is an error reply");
    let expected = format!(
        "{}{}{}",
        section(BATCH_TOOL, &format!("{ERROR_PREFIX}{NESTED_ERROR}")),
        section(OK_TOOL, &format!("{ERROR_PREFIX}{CANCELLED_ERROR}")),
        cut_short(CANCELLED_BY_USER, 0, 2)
    );
    assert_eq!(out, expected);
    assert!(
        recorded_calls(&reg).is_empty(),
        "a batch cancelled before it starts must dispatch nothing"
    );
}

#[test]
fn flat_nested_and_merged_params_normalize_identically() {
    let (reg, _host) = load_batch_host();
    run_batch(
        &reg,
        json!([
            { "tool": "ok", "tag": "flat", "n": 1 },
            { "tool": "ok", "parameters": { "tag": "nested", "n": 1 } },
            { "tool": "ok", "parameters": { "tag": "merged" }, "n": 1 },
        ]),
    )
    .expect("batch failed");

    let mut calls = recorded_calls(&reg);
    assert_eq!(calls.len(), 3);
    calls.sort_by_key(|c| c["params"]["tag"].as_str().unwrap_or("").to_owned());
    assert_eq!(calls[0]["params"], json!({ "tag": "flat", "n": 1 }));
    assert_eq!(calls[1]["params"], json!({ "tag": "merged", "n": 1 }));
    assert_eq!(calls[2]["params"], json!({ "tag": "nested", "n": 1 }));
}

/// The batch plugin strips GPT's `functions.` prefix in Lua so child
/// lookups and the nested-batch guard key on the canonical name.
#[test]
fn functions_prefix_stripped_from_child_tool_names() {
    let (reg, _host) = load_batch_host();
    let out = run_batch(
        &reg,
        json!([
            { "tool": "functions.ok", "parameters": { "tag": "a" } },
            { "tool": "functions.batch", "parameters": { "tool_calls": [] } },
        ]),
    )
    .expect("batch failed");
    let expected = format!(
        "{}{}{}",
        section("ok", "ok:a"),
        section("batch", &format!("{ERROR_PREFIX}{NESTED_ERROR}")),
        summary_mixed(1, 2, 1)
    );
    assert_eq!(out, expected);
    let calls = recorded_calls(&reg);
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["tool"], json!("ok"));
}

#[test_case(json!([]), EMPTY_ERROR ; "empty_list")]
#[test_case(json!([{ "tool": "ok", "parameters": { "tag": "x" }, "tag": "y" }]), "duplicate parameter 'tag'" ; "duplicate_key")]
fn invalid_input_errors_without_dispatch(tool_calls: Value, expected_err: &str) {
    let (reg, _host) = load_batch_host();
    let err = run_batch(&reg, tool_calls).unwrap_err();
    assert!(err.contains(expected_err), "got: {err}");
    assert!(
        recorded_calls(&reg).is_empty(),
        "nothing must be dispatched"
    );
}

#[test]
fn nested_batch_rejected_without_dispatch() {
    let (reg, _host) = load_batch_host();
    let out = run_batch(
        &reg,
        json!([
            { "tool": "batch", "parameters": { "tool_calls": [] } },
            { "tool": "ok", "parameters": { "tag": "a" } },
        ]),
    )
    .expect("batch failed");
    let expected = format!(
        "{}{}{}",
        section("batch", &format!("{ERROR_PREFIX}{NESTED_ERROR}")),
        section("ok", "ok:a"),
        summary_mixed(1, 2, 1)
    );
    assert_eq!(out, expected);
    let calls = recorded_calls(&reg);
    assert_eq!(calls.len(), 1, "nested batch must not be dispatched");
    assert_eq!(calls[0]["tool"], json!("ok"));
    let refused = json!([{ "tool": "batch", "reason": NESTED_ERROR }]);
    assert_eq!(json!(recorded_refusals(&reg)), refused);
}

#[test]
fn overflow_entries_discarded_with_section() {
    let (reg, _host) = load_batch_host();
    let entries: Vec<Value> = (0..MAX_BATCH_SIZE + 1)
        .map(|i| json!({ "tool": "ok", "parameters": { "tag": i.to_string() } }))
        .collect();
    let out = run_batch(&reg, json!(entries)).expect("batch failed");
    assert!(
        out.contains(&format!("{ERROR_PREFIX}{DISCARDED_ERROR}")),
        "got: {out}"
    );
    assert!(
        out.ends_with(&summary_mixed(MAX_BATCH_SIZE, MAX_BATCH_SIZE + 1, 1)),
        "got: {out}"
    );
    assert_eq!(
        recorded_calls(&reg).len(),
        MAX_BATCH_SIZE,
        "only the first {MAX_BATCH_SIZE} entries may dispatch"
    );
    let refused = json!([{ "tool": "ok", "reason": DISCARDED_ERROR }]);
    assert_eq!(json!(recorded_refusals(&reg)), refused);
}

/// One exact-string assertion pins the llm output contract: success
/// sections, error sections (child failure and unknown tool), input order,
/// and the mixed summary line.
#[test]
fn mixed_success_and_error_keeps_input_order() {
    let (reg, _host) = load_batch_host();
    let out = run_batch(
        &reg,
        json!([
            { "tool": "ok", "parameters": { "tag": "a" } },
            { "tool": "boom", "parameters": {} },
            { "tool": "nope", "parameters": {} },
            { "tool": "ok", "parameters": { "tag": "b" } },
        ]),
    )
    .expect("batch failed");
    let expected = format!(
        "{}{}{}{}{}",
        section("ok", "ok:a"),
        section("boom", &format!("{ERROR_PREFIX}{BOOM_ERR}")),
        section("nope", &format!("{ERROR_PREFIX}unknown tool: nope")),
        section("ok", "ok:b"),
        summary_mixed(2, 4, 2)
    );
    assert_eq!(out, expected);
}

/// `park` blocks until `release` runs: completion order is release-first,
/// yet sections must come out in input order. Also proves real overlap
/// (serial execution would deadlock this test).
#[test]
fn children_overlap_and_output_keeps_input_order() {
    let (reg, _host) = load_batch_host();
    let out = run_batch(
        &reg,
        json!([
            { "tool": "park", "parameters": {} },
            { "tool": "release", "parameters": {} },
        ]),
    )
    .expect("batch failed");
    let expected = format!(
        "{}{}{}",
        section("park", "parked_done"),
        section("release", "released_done"),
        summary_all_ok(2)
    );
    assert_eq!(out, expected);
}

const CHILDREN_SRC: &str = r#"
for name, reply in pairs({
  passes = "passed",
  fails = { llm_output = "failed", is_error = true },
}) do
  makima.api.register_tool({
    name = name,
    description = "answers at once",
    schema = { type = "object", properties = {}, additionalProperties = false },
    audiences = { "main" },
    handler = function() return reply end,
  })
end
"#;

/// Everything `batch` does comes from what it registers, so a copy under another
/// name does the same, down to refusing to nest itself.
#[test_case(BATCH_TOOL ; "as_bundled")]
#[test_case("bundle" ; "under_another_name")]
fn each_entry_becomes_a_call_under_the_batch(name: &str) {
    let reg = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let declared = format!("local NAME = \"{BATCH_TOOL}\"");
    assert!(BATCH_PLUGIN_SRC.contains(&declared));
    let source = BATCH_PLUGIN_SRC.replace(&declared, &format!("local NAME = \"{name}\""));
    host.load_source("batch_copy", &format!("{CHILDREN_SRC}\n{source}"))
        .unwrap();
    let children = reg.get(name).unwrap().tool.children();
    assert_eq!(children, Some(ChildCalls::Result));

    let (tx, events) = flume::unbounded();
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.event_tx = EventSender::new(tx);
    ctx.registry = Arc::clone(&reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(&reg, &ctx.local_tools, None));
    let input = batch_input(json!([
        { "tool": "passes", "parameters": {} },
        { "tool": "fails", "parameters": {} },
        { "tool": name, "parameters": { "tool_calls": [] } },
    ]));
    let done = smol::block_on(run_as(name.into(), name, &input, &ctx, CallOrigin::Model));
    assert!(done.output.as_text().contains(&summary_mixed(1, 3, 2)));

    let mut made = Vec::new();
    let mut ended = Vec::new();
    for envelope in events.drain() {
        match envelope.event {
            AgentEvent::ToolPending { call, name: tool } => {
                assert_eq!(call.parent.as_deref(), Some(name));
                made.push(tool);
            }
            AgentEvent::ToolDone(done) if done.call.is_nested() => {
                ended.push((done.tool.to_string(), done.is_error));
            }
            _ => {}
        }
    }
    assert_eq!(made, ["passes", "fails", name]);
    ended.sort();
    let mut expected = vec![
        ("fails".to_owned(), true),
        ("passes".to_owned(), false),
        (name.to_owned(), true),
    ];
    expected.sort();
    assert_eq!(ended, expected);
}
