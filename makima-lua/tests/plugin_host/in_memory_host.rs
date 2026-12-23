//! Hermetic real-host tests: a full `PluginHost` (background Lua thread,
//! real builtins) booted on the in-memory FS backend. The `TEST_STATE_DIR`
//! assertions prove the whole host ran disk-free: nothing may create that
//! path on the real filesystem.

use crate::support::BUNDLE;
use makima_lua::test_support::EventHandleTestExt;
use std::sync::Arc;

use makima_agent::agent::tool_dispatch;
use makima_agent::cancel::CancelToken;
use makima_agent::tools::test_support::stub_ctx;
use makima_agent::tools::{CallOrigin, ToolRegistry, TurnToolBindings};
use makima_agent::{AgentMode, ToolDoneEvent};
use makima_lua::test_support::{HANG_GUARD, PluginHostTestExt, poll_until};
use makima_lua::test_support::{InMemoryFs, run_command};
use makima_lua::{CommandArgumentContext, CommandArgumentItem, CommandArgumentLifecycle};
use serde_json::{Value, json};
use test_case::test_case;

const NOTE_PATH: &str = "note.md";
const NOTE_BODY: &str = "hello-makima";
const WROTE_PREFIX: &str = "wrote note.md";
const DELETED_NOTE: &str = "deleted note.md";
const PROJECTS_DIR: &str = "projects";
const MEMORY_TOOL: &str = "memory";
const NOTE_PLACEHOLDER: &str = "<name>";
const EDIT_HINT: &str = "use the `edit` tool on ";

fn exec(reg: &Arc<ToolRegistry>, tool: &str, input: serde_json::Value) -> String {
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.registry = Arc::clone(reg);
    let inv = reg
        .get(tool)
        .unwrap_or_else(|| panic!("tool {tool} not registered"))
        .tool
        .parse(&input)
        .expect("parse failed");
    let result = smol::block_on(inv.execute(&ctx));
    match result.output.expect("tool output") {
        makima_agent::ToolOutput::Plain(s) | makima_agent::ToolOutput::Markdown(s) => s.text,
        other => panic!("unexpected output: {other:?}"),
    }
}

#[test]
fn memory_write_read_roundtrip_stays_in_memory() {
    let state = makima_lua::test_support::test_state_path("");
    assert!(
        !state.exists(),
        "precondition: TEST_STATE_DIR must not exist on disk"
    );

    let (_handle, guard) = makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["memory"]);
    let reg = guard.host().registry();

    let wrote = exec(
        &reg,
        "memory",
        serde_json::json!({
            "command": "write",
            "path": NOTE_PATH,
            "content": NOTE_BODY,
            "tags": ["t"],
        }),
    );
    assert!(wrote.contains(WROTE_PREFIX), "got: {wrote}");

    let read = exec(
        &reg,
        "memory",
        serde_json::json!({ "command": "read", "path": NOTE_PATH }),
    );
    assert!(read.contains(NOTE_BODY), "got: {read}");

    // The note landed in the in-memory backend, not on disk.
    let notes: Vec<_> = guard
        .backend()
        .files()
        .into_iter()
        .filter(|(p, _)| p.starts_with(makima_lua::test_support::test_state_path(PROJECTS_DIR)))
        .collect();
    assert_eq!(notes.len(), 1, "exactly one note file in the backend");
    let (path, bytes) = &notes[0];
    let content = String::from_utf8(bytes.clone()).unwrap();
    assert!(
        path.file_name().is_some_and(|n| n == NOTE_PATH),
        "unexpected note path: {path:?}"
    );
    assert!(
        content.starts_with("---\n"),
        "frontmatter missing: {content}"
    );
    assert!(content.contains(NOTE_BODY), "body missing: {content}");

    assert!(
        !state.exists(),
        "the round-trip must not touch the real disk"
    );
}

/// Runs a memory call the way a model's call runs, schema validation included.
fn dispatch_memory(reg: &Arc<ToolRegistry>, input: &Value) -> ToolDoneEvent {
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.registry = Arc::clone(reg);
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &ctx.registry,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    smol::block_on(tool_dispatch::run(
        MEMORY_TOOL.into(),
        MEMORY_TOOL,
        input,
        &ctx,
        CallOrigin::Model,
    ))
}

#[test_case(json!({ "command": "edit", "path": NOTE_PATH }), NOTE_PATH ; "note_path")]
#[test_case(json!({ "command": "str_replace" }), NOTE_PLACEHOLDER ; "no_path")]
#[test_case(json!({ "command": "edit", "path": "../escape.md" }), NOTE_PLACEHOLDER ; "path_outside_the_notes")]
fn memory_edit_command_points_at_the_edit_tool(input: Value, file_name: &str) {
    let (_handle, guard) = makima_lua::test_support::spawn_host_for_tests(BUNDLE, &[MEMORY_TOOL]);
    let reg = guard.host().registry();
    let wrote = dispatch_memory(
        &reg,
        &json!({ "command": "write", "path": NOTE_PATH, "content": NOTE_BODY }),
    );
    assert!(!wrote.is_error, "got: {}", wrote.output.as_text());
    let (note, _) = guard
        .backend()
        .files()
        .into_iter()
        .find(|(path, _)| path.ends_with(NOTE_PATH))
        .expect("note in the backend");

    let done = dispatch_memory(&reg, &input);

    let error = done.output.as_text();
    assert!(done.is_error, "got: {error}");
    let hint = format!("{EDIT_HINT}{}", note.with_file_name(file_name).display());
    assert!(error.ends_with(&hint), "expected '{hint}', got: {error}");
}

#[test]
fn memory_runs_every_valid_command() {
    let (_handle, guard) = makima_lua::test_support::spawn_host_for_tests(BUNDLE, &[MEMORY_TOOL]);
    let reg = guard.host().registry();

    for (input, expected) in [
        (
            json!({ "command": "write", "path": NOTE_PATH, "content": NOTE_BODY }),
            WROTE_PREFIX,
        ),
        (json!({ "command": "list" }), NOTE_PATH),
        (json!({ "command": "read", "path": NOTE_PATH }), NOTE_BODY),
        (
            json!({ "command": "delete", "path": NOTE_PATH }),
            DELETED_NOTE,
        ),
    ] {
        let done = dispatch_memory(&reg, &input);
        let output = done.output.as_text();
        assert!(!done.is_error, "{input} failed: {output}");
        assert!(output.contains(expected), "{input} returned: {output}");
    }
}

#[test]
fn splash_host_boots_disk_free() {
    let state = makima_lua::test_support::test_state_path("");
    assert!(
        !state.exists(),
        "precondition: TEST_STATE_DIR must not exist on disk"
    );

    let (handle, _guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    let frame = handle.wait_for_splash_frame(None);
    assert!(!frame.is_empty(), "rows must be non-empty");

    assert!(
        !state.exists(),
        "the frame pull must not touch the real disk"
    );
}

// ---- splashes picker lifecycle (in-memory state) ----

const SELECTION_REL: &str = "splashes/selection.json";
const SELECTION_STALE: &str = r#"{"name":"vortex"}"#;
const SELECTION_MATRIX_JSON: &str = r#"{"name":"matrix"}"#;
const SELECTION_INVALID: &[u8] = &[0xff, 0xfe, 0x00];
const SELECTION_DEFAULT: &str = "default";
const SELECTION_MATRIX: &str = "matrix";
const SELECTION_VORTEX: &str = "vortex";

const WRAPPER_SOURCE: &str = r##"
makima.api.set_slot("splash.render", function(prev, w, h, t, fade)
  local rows = {}
  for i = 1, h do
    rows[i] = { { glyphs = string.rep("w", w), style = "#00ff41" } }
  end
  return rows
end)
"##;

const CONTRIBUTION_SOURCE: &str = r##"
local M = {}
function M.render(w, h, t, fade)
  local rows = {}
  for i = 1, h do
    rows[i] = { { glyphs = string.rep("s", w), style = "#00ff41" } }
  end
  return rows
end

makima.store.register("splash", "vortex", {
  label = "vortex",
  description = "test splash",
  renderer = M.render,
})
"##;

fn selection_path() -> std::path::PathBuf {
    makima_lua::test_support::test_state_path(SELECTION_REL)
}

fn selection_content(guard: &makima_lua::test_support::PluginHostGuard) -> Option<String> {
    let path = selection_path();
    guard
        .backend()
        .files()
        .into_iter()
        .find(|(p, _)| p.as_path() == path.as_path())
        .map(|(_, bytes)| String::from_utf8(bytes).unwrap())
}

fn wait_for_selection(guard: &makima_lua::test_support::PluginHostGuard, needle: &str) -> String {
    guard
        .backend()
        .wait_for_file(&selection_path(), HANG_GUARD, |bytes| {
            let content = String::from_utf8(bytes.to_vec()).unwrap();
            content.contains(needle).then_some(content)
        })
        .unwrap_or_else(|| panic!("selection file never contained '{needle}'"))
}

fn frame_text(frame: &makima_lua::SplashFrame) -> String {
    frame.rows.iter().map(|r| r.glyphs.as_str()).collect()
}

fn lifecycle_ctx(host: &makima_lua::test_support::PluginHostGuard) -> CommandArgumentContext {
    CommandArgumentContext {
        command: Arc::from("/splash"),
        plugin: Arc::from("splashes"),
        args: SELECTION_VORTEX.into(),
        arg: SELECTION_VORTEX.into(),
        index: 0,
        mode: "build".into(),
        session: 1,
        generation: 1,
        command_generation: host
            .host()
            .event_handle()
            .command_generation_for_test("splashes", "/splash"),
        argument_name: None,
        argument_kind: None,
        preceding_arguments: Arc::from([]),
    }
}

fn lifecycle_item() -> CommandArgumentItem {
    CommandArgumentItem {
        label: SELECTION_VORTEX.into(),
        insertion: SELECTION_VORTEX.into(),
        description: None,
    }
}

#[test]
fn splash_picker_repairs_unknown_selection() {
    let state = makima_lua::test_support::test_state_path("");
    assert!(
        !state.exists(),
        "precondition: TEST_STATE_DIR must not exist on disk"
    );

    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&selection_path(), SELECTION_STALE.as_bytes().to_vec());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        None,
    );

    // The first frame rolls the stale selection back to the fallback and
    // serves it, then the repair task rewrites the file.
    let frame = handle.wait_for_splash_frame(Some("makima"));
    assert!(!frame.rows.is_empty(), "fallback frame has rows");
    let content = wait_for_selection(&guard, SELECTION_DEFAULT);
    assert!(content.contains("name"), "repaired file: {content}");
    assert!(!state.exists(), "the repair must not touch the real disk");
}

#[test]
fn splash_picker_repairs_malformed_selection() {
    let fs = Arc::new(InMemoryFs::new());
    // Non-UTF8: the load-time read fails on a file that exists, so it is invalid.
    fs.seed(&selection_path(), SELECTION_INVALID.to_vec());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        None,
    );

    let frame = handle.wait_for_splash_frame(Some("makima"));
    assert!(!frame.rows.is_empty());
    let content = wait_for_selection(&guard, SELECTION_DEFAULT);
    assert!(content.contains("name"), "repaired file: {content}");
}

#[test]
fn splash_picker_default_runs_chain_below() {
    // The user layer loads before the builtins, so its slot layer sits below
    // the picker's: the picker must delegate the committed default to the
    // chain, or the frame would show the starfield instead.
    let fs = Arc::new(InMemoryFs::new());
    let (handle, _guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        fs,
        Some(WRAPPER_SOURCE),
    );

    let frame = handle.wait_for_splash_frame(Some("www"));
    assert!(
        !frame_text(&frame).contains("makima"),
        "picker must not bypass the chain below it"
    );
}

#[test]
fn splash_picker_renders_user_contribution() {
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&selection_path(), SELECTION_STALE.as_bytes().to_vec());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        Some(CONTRIBUTION_SOURCE),
    );

    let frame = handle.wait_for_splash_frame(Some("sss"));
    assert!(
        !frame_text(&frame).contains("makima"),
        "the contributed splash draws the screen"
    );
    assert!(
        selection_content(&guard).unwrap().contains("vortex"),
        "a valid contribution must not roll back"
    );
}

/// A bundled splash that failed would roll back to the fallback, so its
/// frame must differ from the one the fallback draws.
#[test_case("aurora")]
#[test_case("caustics")]
#[test_case("kaleidoscope")]
#[test_case("matrix")]
#[test_case("metaballs")]
#[test_case("voronoi")]
fn bundled_splash_renders_its_own_frame(name: &str) {
    let fallback = {
        let (handle, _guard) = makima_lua::test_support::spawn_host_for_tests(
            BUNDLE,
            &["splashes", "splashes_default"],
        );
        frame_text(&handle.wait_for_splash_frame(None))
    };
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(
        &selection_path(),
        format!(r#"{{"name":"{name}"}}"#).into_bytes(),
    );
    let (handle, _guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        fs,
        None,
    );

    let frame = handle.wait_for_splash_frame(None);

    assert!(!frame.rows.is_empty(), "{name} served no rows");
    assert_ne!(
        frame_text(&frame),
        fallback,
        "{name} fell back to the default splash"
    );
}

#[test]
fn splash_picker_command_persists_selection() {
    let fs = Arc::new(InMemoryFs::new());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        None,
    );

    let switched = run_command(&guard.host().command_registry(), "/splash matrix", 0, None);
    let content = wait_for_selection(&guard, SELECTION_MATRIX);
    assert!(content.contains("name"), "persisted file: {content}");
    assert_eq!(switched.recv_timeout(HANG_GUARD).unwrap(), Ok(()));

    let frame = handle.wait_for_splash_frame(None);
    assert!(!frame.rows.is_empty(), "committed splash serves frames");
    assert!(
        selection_content(&guard)
            .unwrap()
            .contains(SELECTION_MATRIX),
        "selection must survive the first frame"
    );
}

#[test]
fn splash_picker_accept_survives_late_highlight() {
    let state = makima_lua::test_support::test_state_path("");
    assert!(
        !state.exists(),
        "precondition: TEST_STATE_DIR must not exist on disk"
    );

    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&selection_path(), SELECTION_MATRIX_JSON.as_bytes().to_vec());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        Some(CONTRIBUTION_SOURCE),
    );

    // The seeded matrix serves the first frame, so a frame pull can be in
    // flight when the lifecycle events arrive.
    let frame = handle.wait_for_splash_frame(None);
    assert!(
        !frame.rows.is_empty(),
        "seeded splash serves the first frame"
    );

    // Enter in the popup submits an Accept; the next keystroke re-triggers
    // completion and submits a Highlight for the new popup session while the
    // Accept is still in flight. The late Highlight must not coalesce the
    // Accept away, or the selection save is silently lost.
    handle.command_argument_lifecycle(
        lifecycle_ctx(&guard),
        CommandArgumentLifecycle::Accept,
        Some(lifecycle_item()),
        CancelToken::none(),
    );
    handle.command_argument_lifecycle(
        lifecycle_ctx(&guard),
        CommandArgumentLifecycle::Highlight,
        Some(lifecycle_item()),
        CancelToken::none(),
    );

    let content = wait_for_selection(&guard, SELECTION_VORTEX);
    assert!(content.contains("name"), "persisted file: {content}");
    assert!(!state.exists(), "the save must not touch the real disk");
}

#[test]
fn splash_picker_command_switches_to_default() {
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&selection_path(), SELECTION_MATRIX_JSON.as_bytes().to_vec());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        None,
    );

    // Negative marker: the rain alphabet (A-Z, 0-9) and the corner version
    // text cannot spell the starfield logo.
    let frame = handle.wait_for_splash_frame(None);
    assert!(
        !frame_text(&frame).contains("makima"),
        "the committed matrix splash serves frames before the switch"
    );

    let switched = run_command(&guard.host().command_registry(), "/splash default", 0, None);
    assert_eq!(switched.recv_timeout(HANG_GUARD).unwrap(), Ok(()));

    // The fallback path must serve the starfield through the chain below the
    // picker; a failing delegation rolls the selection back to matrix.
    let frame = handle.wait_for_splash_frame(Some("makima"));
    assert!(!frame.rows.is_empty(), "the default splash serves frames");
    let content = wait_for_selection(&guard, SELECTION_DEFAULT);
    assert!(
        !content.contains(SELECTION_MATRIX),
        "the switch must not roll the file back to matrix: {content}"
    );
}

#[test]
fn splash_picker_keeps_selection_when_render_is_killed_at_deadline() {
    const SOURCE: &str = r##"
local killed = false
makima.store.register("splash", "vortex", {
  renderer = function(w, h, t)
    if t > 0 and not killed then
      killed = true
      while true do end
    end
    return { { { glyphs = "sss", style = "field" } } }
  end,
})
"##;
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&selection_path(), SELECTION_STALE.as_bytes().to_vec());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        fs,
        Some(SOURCE),
    );

    handle.wait_for_splash_frame(Some("sss"));
    assert!(
        selection_content(&guard)
            .unwrap()
            .contains(SELECTION_VORTEX),
        "a render the host killed must not roll the selection back"
    );
}

#[test]
fn splash_picker_default_recovers_after_transient_render_error() {
    const SOURCE: &str = r##"
local calls = 0
local function render_default(w, h)
  calls = calls + 1
  assert(calls ~= 1, "transient default render failure")
  return { { { glyphs = "makima", style = "field" } } }
end
makima.api.declare_slot("splash.render", render_default)
makima.store.register("splash", "default", { renderer = render_default })
makima.store.register("splash", "matrix", {
  renderer = function()
    return { { { glyphs = "matrix", style = "field" } } }
  end,
})
"##;
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&selection_path(), SELECTION_MATRIX_JSON.as_bytes().to_vec());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes"],
        fs,
        Some(SOURCE),
    );
    handle.wait_for_splash_frame(Some(SELECTION_MATRIX));
    let switched = run_command(&guard.host().command_registry(), "/splash default", 0, None);
    assert_eq!(switched.recv_timeout(HANG_GUARD).unwrap(), Ok(()));

    let frame = handle
        .request_splash_frame(80, 20, 10.0, 1.0)
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .unwrap();
    assert!(
        frame.is_none(),
        "a failed default render must drop the frame"
    );
    assert!(
        selection_content(&guard)
            .unwrap()
            .contains(SELECTION_DEFAULT)
    );
    handle.wait_for_splash_frame(Some("makima"));
    assert!(
        selection_content(&guard)
            .unwrap()
            .contains(SELECTION_DEFAULT)
    );
}

const SECOND_SOURCE: &str = r##"
local M = {}
function M.render(w, h, t, fade)
  local rows = {}
  for i = 1, h do
    rows[i] = { { glyphs = string.rep("o", w), style = "#00ff41" } }
  end
  return rows
end

makima.store.register("splash", "other", {
  label = "other",
  description = "test splash",
  renderer = M.render,
})
"##;

const RELOAD_SOURCE: &str = r##"
local M = {}
function M.render(w, h, t, fade)
  local rows = {}
  for i = 1, h do
    rows[i] = { { glyphs = string.rep("n", w), style = "#00ff41" } }
  end
  return rows
end

makima.store.register("splash", "vortex", {
  label = "vortex",
  description = "test splash",
  renderer = M.render,
})
"##;

#[test]
fn splash_picker_rollback_serves_reloaded_contribution() {
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&selection_path(), SELECTION_STALE.as_bytes().to_vec());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        Some(CONTRIBUTION_SOURCE),
    );

    // Load the second plugin before the first frame so the commit runs
    // undirty: the previous selection must keep its cached renderer until
    // the registry changes again.
    guard.host().load_source("second", SECOND_SOURCE).unwrap();
    let frame = handle.wait_for_splash_frame(Some("sss"));
    assert!(
        !frame.rows.is_empty(),
        "the committed vortex splash serves before the switch"
    );
    let switched = run_command(&guard.host().command_registry(), "/splash other", 0, None);
    let content = wait_for_selection(&guard, "other");
    assert!(content.contains("name"), "persisted file: {content}");
    assert_eq!(switched.recv_timeout(HANG_GUARD).unwrap(), Ok(()));

    // Reload vortex with a fresh closure ("n") and drop the committed
    // splash: the rollback must re-resolve the previous selection, not serve
    // the first load's cached renderer.
    guard.host().unload("user_init").unwrap();
    guard
        .host()
        .load_source("user_init", RELOAD_SOURCE)
        .unwrap();
    guard.host().unload("second").unwrap();

    let frame = handle.wait_for_splash_frame(Some("nnn"));
    assert!(!frame.rows.is_empty(), "the reloaded vortex splash serves");
    let content = wait_for_selection(&guard, SELECTION_STALE);
    assert!(content.contains("name"), "repaired file: {content}");
}

const LATE_SOURCE: &str = r##"
local M = {}
function M.render(w, h, t, fade)
  local rows = {}
  for i = 1, h do
    rows[i] = { { glyphs = string.rep("l", w), style = "#00ff41" } }
  end
  return rows
end

makima.store.register("splash", "late", {
  label = "late",
  description = "test splash",
  renderer = M.render,
})
"##;

#[test]
fn splash_picker_sees_contribution_loaded_after_picker() {
    let fs = Arc::new(InMemoryFs::new());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        fs,
        None,
    );

    // Loaded after the picker booted: the picker learns about it from the
    // StoreChanged event, not from polling.
    guard.host().load_source("late", LATE_SOURCE).unwrap();

    let switched = run_command(&guard.host().command_registry(), "/splash late", 0, None);
    let content = wait_for_selection(&guard, "late");
    assert!(content.contains("name"), "persisted file: {content}");
    assert_eq!(switched.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
    let frame = handle.wait_for_splash_frame(Some("lll"));
    assert!(
        !frame.rows.is_empty(),
        "the late contribution serves frames"
    );
}

#[test]
fn splash_picker_re_resolves_after_contribution_unloads() {
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&selection_path(), SELECTION_STALE.as_bytes().to_vec());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        Some(CONTRIBUTION_SOURCE),
    );

    // The seeded selection is the user contribution; the first frame serves it.
    let frame = handle.wait_for_splash_frame(Some("sss"));
    assert!(
        !frame_text(&frame).contains("makima"),
        "the committed contribution draws"
    );

    guard.host().unload("user_init").unwrap();

    // The picker must drop the stale renderer, find the name unknown, roll
    // back to the fallback, and repair the persisted selection.
    let frame = handle.wait_for_splash_frame(Some("makima"));
    assert!(!frame.rows.is_empty(), "fallback frame after unload");
    let content = wait_for_selection(&guard, SELECTION_DEFAULT);
    assert!(content.contains("name"), "repaired file: {content}");
}

fn splash_opts(
    splash: &str,
) -> std::collections::HashMap<String, serde_json::Map<String, serde_json::Value>> {
    let mut opts = std::collections::HashMap::new();
    opts.insert(
        "splashes".to_string(),
        serde_json::json!({ "splash": splash })
            .as_object()
            .unwrap()
            .clone(),
    );
    opts
}

#[test]
fn splash_picker_startup_option_selects_load_time_contribution() {
    let fs = Arc::new(InMemoryFs::new());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_and_opts_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        Some(CONTRIBUTION_SOURCE),
        splash_opts("vortex"),
    );

    let frame = handle.wait_for_splash_frame(Some("sss"));
    assert!(
        !frame.rows.is_empty(),
        "the load-time contribution serves before the first frame"
    );
    let content = wait_for_selection(&guard, "vortex");
    assert!(content.contains("name"), "persisted file: {content}");
}

#[test]
fn splash_picker_startup_option_typo_keeps_fallback() {
    let fs = Arc::new(InMemoryFs::new());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_and_opts_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        None,
        splash_opts("nope"),
    );

    let frame = handle.wait_for_splash_frame(Some("makima"));
    assert!(!frame.rows.is_empty(), "the fallback splash serves frames");
    assert!(
        selection_content(&guard).is_none(),
        "an unresolvable startup selection must not persist a file"
    );
}

#[test]
fn splash_picker_splash_select_commits_and_persists() {
    let fs = Arc::new(InMemoryFs::new());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        None,
    );

    handle.fire_autocmd("SplashSelect", serde_json::json!({ "name": "matrix" }));
    let content = wait_for_selection(&guard, SELECTION_MATRIX);
    assert!(content.contains("name"), "persisted file: {content}");
    let frame = handle.wait_for_splash_frame(None);
    assert!(
        !frame_text(&frame).contains("makima"),
        "the selected splash serves frames"
    );
}

#[test]
fn splash_picker_splash_select_transient_keeps_file() {
    let fs = Arc::new(InMemoryFs::new());
    fs.seed(&selection_path(), SELECTION_MATRIX_JSON.as_bytes().to_vec());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        None,
    );

    // matrix (persisted) is committed from the seeded file.
    let frame = handle.wait_for_splash_frame(None);
    assert!(
        !frame_text(&frame).contains("makima"),
        "the seeded selection draws before the switch"
    );

    handle.fire_autocmd(
        "SplashSelect",
        serde_json::json!({ "name": "voronoi", "persist": false }),
    );
    let frame = handle.wait_for_splash_frame(None);
    assert!(
        !frame_text(&frame).contains("makima"),
        "the transient selection serves frames"
    );
    let content = wait_for_selection(&guard, SELECTION_MATRIX);
    assert!(
        content.contains(SELECTION_MATRIX),
        "the transient switch must not rewrite the file: {content}"
    );
}

#[test]
fn splash_picker_splash_select_rejects_bad_data() {
    let fs = Arc::new(InMemoryFs::new());
    let (handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &["splashes", "splashes_default"],
        Arc::clone(&fs),
        None,
    );

    handle.fire_autocmd("SplashSelect", serde_json::json!({}));
    let frame = handle.wait_for_splash_frame(Some("makima"));
    assert!(!frame.rows.is_empty(), "the fallback splash serves frames");
    assert!(
        selection_content(&guard).is_none(),
        "bad data must not persist a selection"
    );
}

const TIMER_TICKS_REL: &str = "timer_ticks";
const TIMER_FOREVER_REL: &str = "timer_forever";

const TIMER_SELF_STOP_SOURCE: &str = r##"
local base = makima.env.state_dir()
assert(base, "state dir missing in test host")
local ok, err = makima.fs.mkdir(base, { parents = true })
assert(ok, "mkdir failed: " .. tostring(err))
local path = makima.fs.joinpath(base, "timer_ticks")
local n = 0
makima.timer.set(0.05, function(id)
  n = n + 1
  if n >= 3 then
    makima.timer.del(id)
  end
  local ok, err = makima.fs.atomic_write(path, tostring(n))
  assert(ok, "timer tick write failed: " .. tostring(err))
end)
"##;

const TIMER_FOREVER_SOURCE: &str = r##"
local base = makima.env.state_dir()
local ok, err = makima.fs.mkdir(base, { parents = true })
assert(ok, "mkdir failed: " .. tostring(err))
local path = makima.fs.joinpath(base, "timer_forever")
local n = 0
makima.timer.set(0.05, function()
  n = n + 1
  local ok, err = makima.fs.atomic_write(path, tostring(n))
  assert(ok, "timer tick write failed: " .. tostring(err))
end)
"##;

const TIMER_CONFIG_SOURCE: &str = r##"
local base = makima.env.state_dir()
local ok, err = makima.fs.mkdir(base, { parents = true })
assert(ok, "mkdir failed: " .. tostring(err))
local path = makima.fs.joinpath(base, "timer_ticks")
local n = 0
makima.timer.set(0.05, function()
  n = n + 1
  local ok, err = makima.fs.atomic_write(path, tostring(n))
  assert(ok, "timer tick write failed: " .. tostring(err))
end)
"##;

fn ticks_file(guard: &makima_lua::test_support::PluginHostGuard, rel: &str) -> Option<u64> {
    let path = makima_lua::test_support::test_state_path(rel);
    guard
        .backend()
        .files()
        .into_iter()
        .find(|(p, _)| p.as_path() == path.as_path())
        .and_then(|(_, bytes)| String::from_utf8(bytes).ok()?.parse().ok())
}

fn wait_for_ticks(guard: &makima_lua::test_support::PluginHostGuard, rel: &str, n: u64) {
    let path = makima_lua::test_support::test_state_path(rel);
    guard
        .backend()
        .wait_for_file(&path, HANG_GUARD, |bytes| {
            let ticks: u64 = std::str::from_utf8(bytes).ok()?.parse().ok()?;
            (ticks >= n).then_some(())
        })
        .unwrap_or_else(|| panic!("timer never reached tick {n}"));
}

#[test]
fn timer_fires_repeatedly_until_deleted() {
    let fs = Arc::new(InMemoryFs::new());
    let (_handle, guard) =
        makima_lua::test_support::spawn_host_with_fs_for_tests(BUNDLE, &[], Arc::clone(&fs), None);

    guard
        .host()
        .load_source("tick", TIMER_SELF_STOP_SOURCE)
        .unwrap();
    wait_for_ticks(&guard, TIMER_TICKS_REL, 3);
    assert!(
        !guard.host().timers_scheduled_for_test(),
        "del must drop the schedule"
    );
    assert_eq!(
        ticks_file(&guard, TIMER_TICKS_REL),
        Some(3),
        "no fires after del"
    );
}

#[test]
fn timer_unload_drops_schedules() {
    let fs = Arc::new(InMemoryFs::new());
    let (_handle, guard) =
        makima_lua::test_support::spawn_host_with_fs_for_tests(BUNDLE, &[], Arc::clone(&fs), None);

    guard
        .host()
        .load_source("tick", TIMER_FOREVER_SOURCE)
        .unwrap();
    wait_for_ticks(&guard, TIMER_FOREVER_REL, 2);
    guard.host().unload("tick").unwrap();

    assert!(
        !guard.host().timers_scheduled_for_test(),
        "unload must drop the schedule"
    );
    let frozen = ticks_file(&guard, TIMER_FOREVER_REL).unwrap();
    assert_eq!(
        ticks_file(&guard, TIMER_FOREVER_REL),
        Some(frozen),
        "unload must drop the schedule"
    );
}

#[test]
fn timer_registered_from_config_does_not_block_boot() {
    let fs = Arc::new(InMemoryFs::new());
    let (_handle, guard) = makima_lua::test_support::spawn_host_with_fs_for_tests(
        BUNDLE,
        &[],
        Arc::clone(&fs),
        Some(TIMER_CONFIG_SOURCE),
    );

    // Boot (config + every builtin) has already returned: a timer registered
    // during config load must not stall the load barrier, and it must fire
    // on the pump once the loop is running.
    wait_for_ticks(&guard, TIMER_TICKS_REL, 1);
}

const SPLASH_FPS_PREFIX: &str = "splash ";

fn hint_text(reader: &makima_lua::HintReader) -> Option<String> {
    reader
        .load_full()
        .entries
        .iter()
        .flat_map(|(_, pairs)| pairs.iter().map(|(text, _)| text.as_str()))
        .find(|text| text.starts_with(SPLASH_FPS_PREFIX))
        .map(str::to_owned)
}

/// The readout repaints on the perf plugin's wall-clock timer and the hint
/// store has no change signal, so this polls.
fn wait_for_hint(reader: &makima_lua::HintReader, want: bool) -> Option<String> {
    let what = if want {
        "fps readout to appear"
    } else {
        "fps readout to clear"
    };
    poll_until(what, || {
        let text = hint_text(reader);
        (text.is_some() == want).then_some(text)
    })
}

#[test]
fn splash_fps_overlay_toggles_through_store_and_readout() {
    let (handle, guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["perf", "splashes_default"]);
    let hints = guard.host().hint_reader();
    assert_eq!(hint_text(&hints), None, "overlay starts off");

    // Drive real renders through the host before toggling: timings must see
    // them, or the readout would show a dead pipeline (regression: PerfInfo
    // was never seeded, so fps stayed 0 no matter what the splash did).
    for _ in 0..3 {
        handle.wait_for_splash_frame(None);
    }
    guard
        .host()
        .load_source(
            "perf-probe",
            r#"local t = makima.perf.timings()
               assert(t.render_ms > 0, "host records splash render timings")"#,
        )
        .expect("timings reflect real renders");

    let toggle = || {
        let toggled = run_command(&guard.host().command_registry(), "/splash-fps", 0, None);
        assert_eq!(toggled.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
    };

    toggle();
    let text = wait_for_hint(&hints, true).expect("readout after enable");
    assert!(text.contains("fps"), "readout text: {text}");

    let store_state = guard.host().load_source(
        "perf-probe-flag",
        r#"assert(makima.store.collect("perf").fps_overlay == true, "store flag not set")"#,
    );
    store_state.expect("enable flag lands in the store");

    toggle();
    wait_for_hint(&hints, false);
    guard
        .host()
        .load_source(
            "perf-probe-clear",
            r#"assert(makima.store.collect("perf").fps_overlay == false, "store flag not cleared")"#,
        )
        .expect("disable flag lands in the store");
}
