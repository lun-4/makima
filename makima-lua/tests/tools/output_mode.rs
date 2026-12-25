//! Nested calls receive complete tool text; the model and its batch children
//! keep the presentation limits.

use crate::support::BUNDLE;
use std::sync::Arc;

use makima_agent::tools::hook::{HookCall, HookStage, Layers, ToolHook, Verdict};
use makima_agent::tools::test_support::run_as;
use makima_agent::tools::test_support::stub_ctx;
use makima_agent::tools::{
    BoxFuture, CallOrigin, FILE_TRUNCATED_MARKER, ToolContext, ToolOutputMode, ToolRegistry,
    TurnToolBindings,
};
use makima_agent::{AgentMode, ToolDoneEvent};
use makima_lua::PluginHost;
use serde_json::{Value, json};
use test_case::test_case;

const READ_SRC: &str = include_str!("../../../plugins/read/init.lua");
const BATCH_SRC: &str = include_str!("../../../plugins/batch/init.lua");
const GLOB_SRC: &str = include_str!("../../../plugins/glob/init.lua");
const GREP_SRC: &str = include_str!("../../../plugins/grep/init.lua");
const WRITE_SRC: &str = include_str!("../../../plugins/write/init.lua");
const EDIT_SRC: &str = include_str!("../../../plugins/edit/init.lua");
const TRAILER_BODY: &str = "a\nb\nc\nd\ne";
const TRAILER: &str = "TRAILER";
const NESTED_TOOL: &str = "nested";
const MODE_PROBE_TOOL: &str = "mode_probe";
const TRAILER_PROBE_TOOL: &str = "trailer_probe";
const HOOK_MODE_SEPARATOR: &str = ":";
const FILE_LINES: usize = 8;
const MODEL_CAP_LINES: usize = 3;
const RECORD_PREFIX: &str = "record-";
const LAST_RECORD: &str = "record-7";
const TRUNCATED_MARKER: &str = "lines remaining";
const DISPATCH_ID: &str = "output-mode-1";
const REDACT_TARGET: char = 'a';
const REDACTED: &str = "REDACTED";
const NEEDLE: &str = "needle";
const UNKNOWN_OUTPUT_MODE: &str = "bogus";
const OUTPUT_MODE_ERR: &str = "output_mode must be 'full' or 'compact'";
const LONG_LINE_CAP: usize = 16;
const LONG_LINE_GUARD: &str = "longer than agent.max_line_bytes";
const SHORT_LINE: &str = "short";

fn fixture_src() -> String {
    format!(
        r#"
makima.api.register_tool({{
  name = "{NESTED_TOOL}",
  description = "calls one tool through makima.agent.call_tool",
  schema = {{
    type = "object",
    properties = {{
      tool = {{ type = "string" }},
      params = {{ type = "object", properties = {{}}, additionalProperties = true }},
      output_mode = {{ type = "string" }},
    }},
  }},
  handler = function(input, ctx)
    local opts = input.output_mode and {{ output_mode = input.output_mode }} or nil
    local text, err = makima.agent.call_tool(ctx, input.tool, input.params, opts)
    if err then
      return {{ llm_output = err, is_error = true }}
    end
    return text
  end,
}})

makima.api.register_tool({{
  name = "{TRAILER_PROBE_TOOL}",
  description = "trailer fixture",
  schema = {{ type = "object", properties = {{}}, additionalProperties = false }},
  handler = function()
    return {{
      llm_output = "{body}",
      output_limits = {{ trailer = "{TRAILER}", max_lines = 2, max_bytes = 4096 }},
    }}
  end,
}})

makima.api.register_tool({{
  name = "{MODE_PROBE_TOOL}",
  description = "reports the handler's output mode",
  schema = {{ type = "object", properties = {{}}, additionalProperties = false }},
  handler = function(_, ctx)
    return ctx:output_mode()
  end,
}})
"#,
        body = TRAILER_BODY.replace('\n', "\\n"),
    )
}

fn host() -> (Arc<ToolRegistry>, PluginHost) {
    let registry = Arc::new(ToolRegistry::new());
    let host = PluginHost::new(BUNDLE, Arc::clone(&registry)).unwrap();
    host.load_source("read", READ_SRC).unwrap();
    host.load_source("batch", BATCH_SRC).unwrap();
    host.load_source("glob", GLOB_SRC).unwrap();
    host.load_source("grep", GREP_SRC).unwrap();
    host.load_source("write", WRITE_SRC).unwrap();
    host.load_source("edit", EDIT_SRC).unwrap();
    host.load_source("output_mode_fixture", &fixture_src())
        .unwrap();
    (registry, host)
}

fn model_ctx(registry: &Arc<ToolRegistry>) -> ToolContext {
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.registry = Arc::clone(registry);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(registry, &ctx.local_tools, None));
    ctx.config.max_output_lines = MODEL_CAP_LINES;
    ctx
}

fn dispatch_done(ctx: &ToolContext, name: &str, input: Value) -> ToolDoneEvent {
    smol::block_on(run_as(
        DISPATCH_ID.to_owned(),
        name,
        &input,
        ctx,
        CallOrigin::Model,
    ))
}

fn dispatch(ctx: &ToolContext, name: &str, input: Value) -> String {
    dispatch_done(ctx, name, input).output.as_text().to_owned()
}

fn nested(tool: &str, params: Value) -> Value {
    json!({ "tool": tool, "params": params })
}

fn read_input(path: &str) -> Value {
    json!({ "path": path, "offset": 1, "limit": 0 })
}

fn record(i: usize) -> String {
    format!("{RECORD_PREFIX}{i}")
}

fn write_records() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("records.txt");
    let body: Vec<String> = (0..FILE_LINES).map(record).collect();
    std::fs::write(&path, body.join("\n")).unwrap();
    let path = path.to_str().unwrap().to_owned();
    (dir, path)
}

fn assert_all_records(out: &str) {
    for line in 0..FILE_LINES {
        assert!(out.contains(&record(line)), "{out}");
    }
    assert!(!out.contains(TRUNCATED_MARKER), "{out}");
}

fn assert_model_truncated(out: &str) {
    assert!(out.contains(&record(0)), "{out}");
    assert!(!out.contains(LAST_RECORD), "{out}");
    assert!(out.contains(TRUNCATED_MARKER), "{out}");
}

#[test]
fn model_read_keeps_presentation_limits() {
    let (registry, _host) = host();
    let (_dir, path) = write_records();

    assert_model_truncated(&dispatch(&model_ctx(&registry), "read", read_input(&path)));
}

#[test]
fn nested_call_tool_returns_full_output() {
    let (registry, _host) = host();
    let (_dir, path) = write_records();

    assert_all_records(&dispatch(
        &model_ctx(&registry),
        NESTED_TOOL,
        nested("read", read_input(&path)),
    ));
}

#[test]
fn call_tool_rejects_unknown_output_mode() {
    let (registry, _host) = host();
    let (_dir, path) = write_records();
    let mut input = nested("read", read_input(&path));
    input["output_mode"] = json!(UNKNOWN_OUTPUT_MODE);

    let done = dispatch_done(&model_ctx(&registry), NESTED_TOOL, input);

    assert!(done.is_error);
    assert_eq!(done.output.as_text(), OUTPUT_MODE_ERR);
}

fn batch_of_read(path: &str) -> Value {
    json!({ "tool_calls": [{ "tool": "read", "parameters": read_input(path) }] })
}

#[test]
fn batch_children_stay_compact_for_the_model() {
    let (registry, _host) = host();
    let (_dir, path) = write_records();

    assert_model_truncated(&dispatch(
        &model_ctx(&registry),
        "batch",
        batch_of_read(&path),
    ));
}

#[test]
fn nested_batch_children_inherit_full_mode() {
    let (registry, _host) = host();
    let (_dir, path) = write_records();

    assert_all_records(&dispatch(
        &model_ctx(&registry),
        NESTED_TOOL,
        nested("batch", batch_of_read(&path)),
    ));
}

fn write_globs() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    for i in 0..FILE_LINES {
        std::fs::write(dir.path().join(format!("{}.txt", record(i))), "x").unwrap();
    }
    let path = dir.path().to_str().unwrap().to_owned();
    (dir, path)
}

#[test]
fn grep_full_mode_respects_only_explicit_limits() {
    const MATCHES: usize = 1200;
    const EXPLICIT_LIMIT: usize = 1100;
    const COMPACT_LIMIT: usize = 100;
    let (registry, _host) = host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("matches.txt");
    std::fs::write(&path, format!("{NEEDLE}\n").repeat(MATCHES)).unwrap();
    let input = json!({ "pattern": NEEDLE, "path": path });
    let mut ctx = model_ctx(&registry);
    ctx.config.max_output_lines = MATCHES * 2;
    ctx.config.max_output_bytes = 1024 * 1024;

    let compact = dispatch(&ctx, "grep", input.clone());
    assert_eq!(compact.matches(NEEDLE).count(), COMPACT_LIMIT);

    ctx.output_mode = ToolOutputMode::Full;
    let full = dispatch(&ctx, "grep", input.clone());
    assert_eq!(full.matches(NEEDLE).count(), MATCHES);

    let mut limited_input = input;
    limited_input["limit"] = json!(EXPLICIT_LIMIT);
    let limited = dispatch(&ctx, "grep", limited_input);
    assert_eq!(limited.matches(NEEDLE).count(), EXPLICIT_LIMIT);
}

#[test]
fn nested_call_tool_skips_host_presentation_limits() {
    let (registry, _host) = host();
    let (_dir, path) = write_globs();
    let input = json!({ "pattern": "*.txt", "path": path });

    let model = dispatch(&model_ctx(&registry), "glob", input.clone());
    assert!(model.contains(FILE_TRUNCATED_MARKER), "{model}");
    assert!(
        model.matches(RECORD_PREFIX).count() <= MODEL_CAP_LINES,
        "{model}"
    );

    let nested_out = dispatch(&model_ctx(&registry), NESTED_TOOL, nested("glob", input));
    for file in 0..FILE_LINES {
        assert!(
            nested_out.contains(&format!("{}.txt", record(file))),
            "{nested_out}"
        );
    }
    assert!(!nested_out.contains(FILE_TRUNCATED_MARKER), "{nested_out}");
}

#[test]
fn empty_read_has_no_truncation_marker_in_either_mode() {
    let (registry, _host) = host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty.txt");
    std::fs::write(&path, "").unwrap();
    let path = path.to_str().unwrap().to_owned();
    let ctx = model_ctx(&registry);

    let model = dispatch(&ctx, "read", read_input(&path));
    assert!(!model.contains(TRUNCATED_MARKER), "{model}");
    let full = dispatch(&ctx, NESTED_TOOL, nested("read", read_input(&path)));
    assert!(!full.contains(TRUNCATED_MARKER), "{full}");
}

/// A long line the model may only have seen cut is guarded in compact mode;
/// a nested caller got it whole, so the guard does not apply.
#[test_case("write", json!({ "content": SHORT_LINE }) ; "write")]
#[test_case("edit_lines", json!({ "start": 1, "end": 2, "new_string": SHORT_LINE }) ; "edit_lines")]
fn full_mode_write_and_edit_lines_skip_long_line_guard(tool: &str, params: Value) {
    let (registry, _host) = host();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("long.txt");
    let original = format!("{SHORT_LINE}\n{}\n", "x".repeat(LONG_LINE_CAP * 2));
    std::fs::write(&path, &original).unwrap();
    let mut params = params;
    params["path"] = json!(path);
    let mut ctx = model_ctx(&registry);
    ctx.config.max_line_bytes = LONG_LINE_CAP;

    let compact = dispatch_done(&ctx, tool, params.clone());
    assert!(compact.is_error, "{}", compact.output.as_text());
    assert!(
        compact.output.as_text().contains(LONG_LINE_GUARD),
        "{}",
        compact.output.as_text()
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), original);

    let full = dispatch_done(&ctx, NESTED_TOOL, nested(tool, params));
    assert!(!full.is_error, "{}", full.output.as_text());
    assert!(
        !std::fs::read_to_string(&path)
            .unwrap()
            .contains(&"x".repeat(LONG_LINE_CAP))
    );
}

#[test]
fn full_mode_keeps_the_trailer_without_the_limits() {
    let (registry, _host) = host();

    let model = dispatch(&model_ctx(&registry), TRAILER_PROBE_TOOL, json!({}));
    assert!(model.contains(FILE_TRUNCATED_MARKER), "{model}");
    assert!(model.ends_with(TRAILER), "{model}");

    let mut ctx = model_ctx(&registry);
    ctx.output_mode = ToolOutputMode::Full;
    let full = dispatch(&ctx, TRAILER_PROBE_TOOL, json!({}));
    assert!(!full.contains(FILE_TRUNCATED_MARKER), "{full}");
    assert!(full.contains(TRAILER_BODY), "{full}");
    assert!(full.ends_with(TRAILER), "{full}");
}

const HOOK_PLUGIN: &str = "output_hook";

struct OutputModeHook;

impl ToolHook for OutputModeHook {
    fn layers(&self, tool: &str, stage: HookStage) -> Layers {
        (tool == TRAILER_PROBE_TOOL && stage == HookStage::Output)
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
            value["text"] = value["text"]
                .as_str()
                .unwrap()
                .replace(REDACT_TARGET, REDACTED)
                .into();
            Verdict::Replaced(value)
        })
    }
}

#[test]
fn output_hook_filters_full_output_before_mode_specific_finalization() {
    let (registry, _host) = host();
    registry.set_hook(OutputModeHook);

    let mut ctx = model_ctx(&registry);
    let compact = dispatch(&ctx, TRAILER_PROBE_TOOL, json!({}));
    assert!(compact.contains(FILE_TRUNCATED_MARKER), "{compact}");
    assert!(compact.ends_with(TRAILER), "{compact}");

    ctx.output_mode = ToolOutputMode::Full;
    let full = dispatch(&ctx, TRAILER_PROBE_TOOL, json!({}));
    let redacted_body = TRAILER_BODY.replace(REDACT_TARGET, REDACTED);
    assert_eq!(full, format!("{redacted_body}\n{TRAILER}"));
}

#[test]
fn handlers_see_the_dispatch_output_mode() {
    let (registry, _host) = host();
    let mut ctx = model_ctx(&registry);

    assert_eq!(
        dispatch(&ctx, MODE_PROBE_TOOL, json!({})),
        ToolOutputMode::Compact.as_str()
    );
    ctx.output_mode = ToolOutputMode::Full;
    assert_eq!(
        dispatch(&ctx, MODE_PROBE_TOOL, json!({})),
        ToolOutputMode::Full.as_str()
    );
}

#[test_case(ToolOutputMode::Compact ; "compact")]
#[test_case(ToolOutputMode::Full ; "full")]
fn lua_output_slot_receives_the_output_mode(mode: ToolOutputMode) {
    let (registry, host) = host();
    host.load_source(
        "output_mode_slot",
        &format!(
            r#"
            makima.api.set_slot("tool.{MODE_PROBE_TOOL}.output", function(prev, out, ctx)
                out.text = out.text .. "{HOOK_MODE_SEPARATOR}" .. ctx.output_mode
                return prev(out, ctx)
            end)
        "#
        ),
    )
    .unwrap();
    let mut ctx = model_ctx(&registry);
    ctx.output_mode = mode;

    assert_eq!(
        dispatch(&ctx, MODE_PROBE_TOOL, json!({})),
        format!("{}{HOOK_MODE_SEPARATOR}{}", mode.as_str(), mode.as_str())
    );
}
