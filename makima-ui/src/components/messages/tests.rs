mod tree;

use super::*;
use crate::BUNDLE;
use crate::components::scrollbar::SCROLLBAR_THUMB;
use crate::components::tool_display::CHIP_SEPARATOR;
use crate::markdown::PAINTED;
use crate::repaint::expect::{OWED, QUIET};
use crate::selection::{Selection, SelectionZone};
use crate::theme::InMemoryThemesProvider;
use makima_agent::EventSender;
use makima_agent::mcp::MCP_SERVERS_NOT_READY;
use makima_agent::message_labels::ConfigSeq;
use makima_agent::session::SessionEventPump;
use makima_agent::test_util::MockBackend;
use makima_agent::tools::{BASH_TOOL_NAME, GREP_TOOL_NAME, TASK_SPAWN_TOOL_NAME, ToolRegistry};
use makima_agent::{
    AgentEvent, AgentLimits, AgentManagerHandle, GrepFileEntry, GrepMatchGroup, SnapshotLine,
    SnapshotSpan, SpanStyle, ToolInput, ToolOutput,
};
use makima_lua::test_support::{EventHandleTestExt, HANG_GUARD};
use makima_lua::{PluginHost, RestoreItem, SessionSource};
use makima_providers::{ContentBlock, Message, Role};
use ratatui::backend::TestBackend;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::Duration;
use test_case::test_case;
use unicode_width::UnicodeWidthStr;

const NO_INPUT: &str = "the call has an input to save";

fn snap_line(text: &str) -> SnapshotLine {
    SnapshotLine {
        spans: vec![SnapshotSpan {
            text: text.into(),
            style: SpanStyle::Default,
        }],
    }
}

fn start(id: &str, tool: &str) -> ToolStartEvent {
    ToolStartEvent {
        call: id.into(),
        tool: tool.into(),
        summary: id.into(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
        children: None,
    }
}

fn panel_with_tools(ids: &[(&str, &'static str)]) -> MessagesPanel {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    for &(id, tool) in ids {
        panel.tool_start(start(id, tool));
    }
    panel
}

fn done(id: &str) -> ToolDoneEvent {
    ToolDoneEvent {
        call: id.into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain("output".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    }
}

fn finish_with_live_buf(
    panel: &mut MessagesPanel,
    id: &str,
    text: &str,
    is_error: bool,
) -> Arc<makima_agent::SharedBuf> {
    let buf = Arc::new(makima_agent::SharedBuf::new());
    buf.set_lines(vec![snap_line(text)]);
    let mut ev = start(id, BASH_TOOL_NAME);
    ev.raw_input = Some(serde_json::json!({ "command": "true" }));
    panel.tool_start(ev.clone());
    panel.register_live_buf(id.into(), Arc::clone(&buf));
    finish(
        panel,
        ev,
        ToolDoneEvent {
            is_error,
            ..done(id)
        },
    );
    buf
}

/// Runs a call that a session of the host has saved, so the host can draw the
/// body again.
fn finish(panel: &mut MessagesPanel, start: ToolStartEvent, done: ToolDoneEvent) {
    let input = start.raw_input.clone().expect(NO_INPUT);
    let history = vec![
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use(
                start.call.id.as_str(),
                &*start.tool,
                input,
            )],
            ..Default::default()
        },
        Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: done.call.id.clone(),
                content: done.output.as_text(),
                is_error: done.is_error,
            }],
            ..Default::default()
        },
    ];
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root =
        smol::block_on(manager.create_root(history, None, Box::new(MockBackend::STRICT))).unwrap();
    let (_stream, raw) = flume::unbounded();
    panel
        .lua_event_handle
        .as_ref()
        .unwrap()
        .sessions_for_test()
        .serve(
            start.call.id.clone(),
            SessionSource::new(root, &SessionEventPump::new(raw)),
        );
    panel.tool_start(start);
    panel.tool_done(done);
}

#[test]
fn a_running_tool_hints_the_background_key_until_it_moves() {
    const HINT: &str = "Ctrl+B to background";
    let mut panel = panel_with_tools(&[("t1", BASH_TOOL_NAME)]);
    let text = buffer_text(&render(&mut panel, 80, 10));
    assert!(text.contains(HINT), "{text}");

    panel.mark_backgrounded("t1");
    let text = buffer_text(&render(&mut panel, 80, 10));
    assert!(!text.contains(HINT), "{text}");

    panel.tool_done(done("t1"));
    let text = buffer_text(&render(&mut panel, 80, 10));
    assert!(!text.contains(HINT), "{text}");
}

#[test_case(false, ToolStatus::Success ; "success_updates_start_to_success")]
#[test_case(true,  ToolStatus::Error   ; "error_updates_start_to_error")]
fn tool_done_updates_start_status(is_error: bool, expected: ToolStatus) {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", "bash"));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "bash".into(),
        output: ToolOutput::Plain("output".into()),
        is_error,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });

    assert_eq!(panel.messages.len(), 1);
    assert!(matches!(&panel.messages[0].role, DisplayRole::Tool(t) if t.status == expected));
    assert!(panel.messages[0].text.contains("output"));
}

#[test_case(
    "grep",
    grep_output(2),
    Some("2 matches in 2 files")
    ; "grep_files"
)]
fn tool_done_sets_annotation(tool: &'static str, output: ToolOutput, expected: Option<&str>) {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", tool));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: tool.into(),
        output,
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    assert_eq!(panel.messages[0].annotation.as_deref(), expected);
}

#[test_case("line\n".repeat(200).as_str(), Some("2m timeout · 200 lines") ; "merges_start_and_output_annotations")]
#[test_case("ok",                           Some("2m timeout · 1 lines") ; "merges_start_and_short_output")]
fn tool_done_annotation_merge(output: &str, expected: Option<&str>) {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    let mut event = start("t1", BASH_TOOL_NAME);
    event.annotation = Some("2m timeout".into());
    panel.tool_start(event);
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain(output.into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    assert_eq!(panel.messages[0].annotation.as_deref(), expected);
}

fn grep_output(n_files: usize) -> ToolOutput {
    ToolOutput::GrepResult {
        entries: (0..n_files)
            .map(|i| GrepFileEntry {
                path: format!("{i}.rs"),
                groups: vec![GrepMatchGroup::single(1, "")],
            })
            .collect(),
    }
}

#[test]
fn tool_done_grep_shows_matches() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", GREP_TOOL_NAME));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: GREP_TOOL_NAME.into(),
        output: grep_output(2),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    let text = &panel.messages[0].text;
    assert!(!text.contains('\n'), "grep body should not be in msg.text");
    assert!(panel.messages[0].tool_output.is_some());
}

#[test]
fn tool_start_flushes_streaming_text() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.streaming_text.set_buffer("partial response");

    panel.tool_start(start("t1", "read"));

    assert!(panel.streaming_text.is_empty());
    assert_eq!(panel.messages[0].role, DisplayRole::Assistant);
    assert!(matches!(panel.messages[1].role, DisplayRole::Tool(_)));
}

#[test]
fn thinking_delta_separate_from_text() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.thinking_delta("reasoning");
    assert_eq!(panel.streaming_thinking, "reasoning");
    assert!(panel.streaming_text.is_empty());

    panel.text_delta("output");
    assert!(panel.streaming_thinking.is_empty());
    assert_eq!(panel.streaming_text, "output");
    assert_eq!(panel.messages[0].role, DisplayRole::Thinking);
    assert_eq!(panel.messages[0].text, "reasoning");
}

#[test]
fn thinking_block_end_starts_new_block() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.thinking_delta("first");
    panel.end_thinking_block();
    panel.thinking_delta("second");
    panel.flush();

    assert_eq!(panel.messages.len(), 2);
    assert_eq!(panel.messages[0].role, DisplayRole::Thinking);
    assert_eq!(panel.messages[0].text, "first");
    assert_eq!(panel.messages[1].role, DisplayRole::Thinking);
    assert_eq!(panel.messages[1].text, "second");
}

#[test]
fn scroll_up_pins_viewport_during_streaming() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.streaming_text.set_buffer(&"a\n".repeat(30));
    render(&mut panel, 80, 10);

    panel.scroll(1);
    panel.scroll(1);
    render(&mut panel, 80, 10);
    let pinned = panel.scroll_top;

    panel.text_delta("b\nb\nb\n");
    render(&mut panel, 80, 10);

    assert!(!panel.auto_scroll);
    assert_eq!(panel.scroll_top, pinned);
}

fn render_sel(
    panel: &mut MessagesPanel,
    width: u16,
    height: u16,
    has_selection: bool,
) -> ratatui::Terminal<TestBackend> {
    let backend = TestBackend::new(width, height);
    let mut terminal = ratatui::Terminal::new(backend).unwrap();
    terminal
        .draw(|f| {
            panel.view(f, f.area(), has_selection, true);
        })
        .unwrap();
    terminal
}

fn render(panel: &mut MessagesPanel, width: u16, height: u16) -> ratatui::Terminal<TestBackend> {
    render_sel(panel, width, height, false)
}

fn rebuild(panel: &mut MessagesPanel) {
    render(panel, 80, 24);
}

#[test_case(false ; "plain_post")]
#[test_case(true ; "linked_post")]
fn agent_link_target_follows_wrapping_and_scroll(linked: bool) {
    let agent_id = AgentId::generate();
    const POST_TEXT: &str = "reviewer started checking the pending changes";
    const WIDTH: u16 = 16;
    const HEIGHT: u16 = 2;
    const SCROLL_ROW: u32 = 1;
    let mut panel = panel_with_tools(&[]);
    let mut post = DisplayMessage::new(
        DisplayRole::Post(makima_agent::PostLevel::Info),
        POST_TEXT.into(),
    );
    post.agent_link = linked.then_some(agent_id);
    panel.push(post);
    render(&mut panel, WIDTH, HEIGHT);
    panel.set_scroll_top(SCROLL_ROW);
    let terminal = render(&mut panel, WIDTH, HEIGHT);
    assert_eq!(panel.scroll_top(), SCROLL_ROW);
    let area = Rect::new(0, 0, WIDTH, HEIGHT);
    let expected = linked.then_some(agent_id);
    for row in 0..HEIGHT {
        assert_eq!(panel.agent_link_at(row, area), expected);
        let cell = &terminal.backend().buffer()[(GUTTER, row)];
        assert_eq!(cell.modifier.contains(AGENT_LINK), linked);
    }
    assert_eq!(panel.agent_link_at(HEIGHT, area), None);
}

#[test_case(false ; "plain_tool")]
#[test_case(true ; "linked_tool")]
fn tool_agent_link_only_on_header_row(linked: bool) {
    const TOOL_ID: &str = "t1";
    const WIDTH: u16 = 40;
    const HEIGHT: u16 = 6;
    const BODY_ONE: &str = "body one";
    const BODY_TWO: &str = "body two";
    let agent_id = AgentId::generate();
    let link = linked.then_some(agent_id);
    let mut panel = panel_with_tools(&[(TOOL_ID, TASK_SPAWN_TOOL_NAME)]);
    panel.tool_snapshot(
        TOOL_ID,
        BufferSnapshot::from_arc(Arc::new(vec![snap_line(BODY_ONE), snap_line(BODY_TWO)])),
        None,
    );
    panel.tool_header_snapshot(TOOL_ID, rendered_snapshot(), None, link);
    let terminal = render(&mut panel, WIDTH, HEIGHT);
    let area = Rect::new(0, 0, WIDTH, HEIGHT);
    let buffer = terminal.backend().buffer();
    let row_of = |text: &str| {
        (0..HEIGHT)
            .find(|&row| {
                (0..WIDTH)
                    .map(|col| buffer[(col, row)].symbol())
                    .collect::<String>()
                    .contains(text)
            })
            .expect("row is visible")
    };
    let underlined =
        |row: u16| (0..WIDTH).any(|col| buffer[(col, row)].modifier.contains(AGENT_LINK));
    let header_row = row_of("rendered");
    assert_eq!(panel.agent_link_at(header_row, area), link);
    assert_eq!(underlined(header_row), linked);
    for body in [BODY_ONE, BODY_TWO] {
        let body_row = row_of(body);
        assert_eq!(panel.agent_link_at(body_row, area), None);
        assert!(!underlined(body_row));
    }
}

/// The body {tool}'s own plugin draws for a call that finished earlier.
fn restored_body(
    host: &PluginHost,
    tool: &str,
    input: Value,
    output: &str,
    state: Option<Value>,
) -> BufferSnapshot {
    let (tx, rx) = flume::unbounded();
    let handle = host.event_handle();
    handle.request_restore(
        RestoreItem {
            tool: tool.into(),
            tool_use_id: "restored".into(),
            output: output.into(),
            input,
            is_error: false,
            tool_output_lines: ToolOutputLines::DEFAULT,
            theme_gen: None,
            clicks: Vec::new(),
            state,
            state_target: None,
            header_only: false,
        },
        EventSender::new(tx),
    );
    handle.wait_restore_complete_for_test();
    rx.drain()
        .find_map(|envelope| match envelope.event {
            AgentEvent::ToolSnapshot { snapshot, .. } => Some(snapshot),
            _ => None,
        })
        .expect("restore draws a body")
}

#[test]
fn ctrl_d_to_bottom_re_enables_auto_scroll() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.streaming_text.set_buffer(&"a\n".repeat(30));
    render(&mut panel, 80, 10);
    assert!(panel.auto_scroll);

    let half = panel.half_page();
    panel.scroll(half);
    render(&mut panel, 80, 10);
    assert!(!panel.auto_scroll);

    panel.scroll(-half);
    render(&mut panel, 80, 10);
    assert!(panel.auto_scroll);
}

#[test]
fn unknown_tool_id_is_noop() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_output("ghost", "data");
    panel.tool_done(ToolDoneEvent {
        call: "orphan".into(),
        tool: "bash".into(),
        output: ToolOutput::Plain("output".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    assert!(panel.messages.is_empty());
}

#[test]
fn fail_in_progress_except_preserves_excluded_tool() {
    let mut panel = panel_with_tools(&[("agent", TASK_SPAWN_TOOL_NAME), ("shell", "bash")]);
    let excluded = HashSet::from(["shell".to_string()]);

    panel.fail_in_progress_except("missing completion".into(), &excluded);

    assert_eq!(panel.in_progress_count(), 1);
    assert_eq!(msg_status(&panel, "agent"), ToolStatus::Error);
    assert_eq!(msg_status(&panel, "shell"), ToolStatus::InProgress);
    assert!(panel.messages[0].text.contains("missing completion"));
}

#[test]
fn in_progress_tracking() {
    let mut panel = panel_with_tools(&[("t1", "bash"), ("t2", "read")]);
    assert_eq!(panel.in_progress_count(), 2);

    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "bash".into(),
        output: ToolOutput::Plain("ok".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    assert_eq!(panel.in_progress_count(), 1);

    panel.tool_done(ToolDoneEvent {
        call: "t2".into(),
        tool: "read".into(),
        output: ToolOutput::Plain("ok".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    assert_eq!(panel.in_progress_count(), 0);
}

fn has_scrollbar_thumb(terminal: &ratatui::Terminal<TestBackend>) -> bool {
    let buf = terminal.backend().buffer();
    (0..buf.area.height).any(|y| {
        buf.cell((buf.area.width - 1, y))
            .is_some_and(|c: &ratatui::buffer::Cell| c.symbol() == SCROLLBAR_THUMB)
    })
}

#[test_case(40, true  ; "rendered_when_content_overflows")]
#[test_case(1,  false ; "hidden_when_content_fits")]
fn scrollbar_visibility(line_count: usize, expected: bool) {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel
        .streaming_text
        .set_buffer(&"line\n".repeat(line_count));
    let terminal = render(&mut panel, 80, 10);
    assert_eq!(has_scrollbar_thumb(&terminal), expected);
}

fn call_row(id: &str) -> RowName {
    RowName::Call(id.to_owned())
}

fn instructions_row(id: &str) -> RowName {
    RowName::Instructions(id.to_owned())
}

fn seg_text(panel: &MessagesPanel, tool_id: &str) -> String {
    panel
        .cache
        .segments()
        .iter()
        .find(|s| s.name == Some(call_row(tool_id)))
        .unwrap()
        .lines()
        .iter()
        .flat_map(|l| l.spans.iter().map(|s| s.content.as_ref()))
        .collect()
}

fn msg_status(panel: &MessagesPanel, tool_id: &str) -> ToolStatus {
    panel
        .messages
        .iter()
        .rfind(|m| matches!(&m.role, DisplayRole::Tool(t) if t.id == tool_id))
        .map(|m| match &m.role {
            DisplayRole::Tool(t) => t.status,
            _ => unreachable!(),
        })
        .unwrap()
}

fn has_seg(panel: &MessagesPanel, tool_id: &str) -> bool {
    panel
        .cache
        .segments()
        .iter()
        .any(|s| s.name == Some(call_row(tool_id)))
}

#[test]
fn events_before_cache_built_render_correctly() {
    let mut panel = panel_with_tools(&[("t1", "bash"), ("t2", "bash")]);
    panel.tool_output("t1", "early output");
    panel.tool_done(ToolDoneEvent {
        call: "t2".into(),
        tool: "bash".into(),
        output: ToolOutput::Plain("result".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    rebuild(&mut panel);
    assert!(seg_text(&panel, "t1").contains("early output"));
    assert_eq!(msg_status(&panel, "t2"), ToolStatus::Success);
    assert!(seg_text(&panel, "t2").contains("result"));
}

fn bash_code_start(panel: &mut MessagesPanel, id: &str, code: &str) {
    panel.tool_start(ToolStartEvent {
        call: id.into(),
        tool: BASH_TOOL_NAME.into(),
        summary: code.into(),
        annotation: None,
        input: Some(ToolInput::Code {
            language: "bash".into(),
            code: code.into(),
        }),
        raw_input: None,
        output: None,
        render_header: None,
        children: None,
    });
}

#[test]
fn bash_live_output_with_code_input() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    bash_code_start(&mut panel, "t1", "echo hello");
    rebuild(&mut panel);

    panel.tool_output("t1", "streaming");
    assert!(seg_text(&panel, "t1").contains("streaming"));

    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain("done".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    let text = seg_text(&panel, "t1");
    assert!(text.contains("echo hello") && text.contains("done"));
    assert_eq!(msg_status(&panel, "t1"), ToolStatus::Success);
}

#[test_case(true  ; "after_cache_built")]
#[test_case(false ; "before_cache_built")]
fn cancel_in_progress_marks_pending_as_error(cache_built: bool) {
    let mut panel = panel_with_tools(&[("t1", "bash"), ("t2", "read")]);
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "bash".into(),
        output: ToolOutput::Plain("ok".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    if cache_built {
        rebuild(&mut panel);
    }

    panel.cancel_in_progress();

    assert_eq!(panel.in_progress_count(), 0);
    assert_eq!(panel.cadence(), Cadence::IDLE);
    assert_eq!(msg_status(&panel, "t1"), ToolStatus::Success);
    assert_eq!(msg_status(&panel, "t2"), ToolStatus::Error);
}

const THINKING_TEXT: &str = "a long chain of reasoning";
const HIGHLIGHTED_CODE: &str = "fn main() {}";
/// The first job pays for loading the `SyntaxSet` and compiling the syntax's
/// regexes on the one highlight thread, which a box running 64 test processes
/// on 3 cores can stretch by orders of magnitude. Only a hang guard.
const HIGHLIGHT_DEADLINE: Duration = Duration::from_secs(60);

#[test_case(-1 => Cadence::SMOOTH ; "expanded_thinking_reveals")]
#[test_case(3 => Cadence::SMOOTH ; "tail_thinking_reveals")]
#[test_case(0 => Cadence::SPINNER ; "header_only_just_spins")]
fn thinking_animates_only_while_it_is_on_screen(thinking_lines: i64) -> Cadence {
    let config = UiConfig {
        thinking_lines,
        ..UiConfig::default()
    };
    let mut panel = MessagesPanel::new(
        config,
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );

    panel.thinking_delta(THINKING_TEXT);

    assert!(
        panel.streaming_thinking.is_animating(),
        "the typewriter is mid-reveal, it just has nowhere to draw"
    );
    panel.cadence()
}

/// A waiting tool used to claim the whole screen was animating, which is what
/// pinned the loop at full frame rate. It draws one spinner glyph, so the
/// glyph rate is all it may ask for. Text arriving beside it earns the smooth
/// budget.
#[test_case(false => Cadence::SPINNER ; "waiting_tool_only_spins")]
#[test_case(true  => Cadence::SMOOTH  ; "streaming_text_beside_it_wins")]
fn cadence_while_a_tool_is_in_progress(text_streaming: bool) -> Cadence {
    let mut panel = panel_with_tools(&[("t1", BASH_TOOL_NAME)]);
    if text_streaming {
        panel.text_delta("an answer arriving while the tool still runs");
    }
    assert_eq!(
        panel.in_progress_count(),
        1,
        "the spinner source has to be live or this proves nothing"
    );
    panel.cadence()
}

/// Without the `show_idle_splash` gate the splash keeps asking for smooth
/// frames for the rest of the session, long after the first message pushed it
/// off screen.
#[test]
fn splash_stops_driving_cadence_once_a_message_exists() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    assert_eq!(
        panel.cadence(),
        Cadence::SMOOTH,
        "the starfield drifts while the splash is the only thing drawn"
    );

    panel.tool_start(start("t1", BASH_TOOL_NAME));
    panel.tool_done(done("t1"));

    assert_eq!(panel.cadence(), Cadence::IDLE, "the splash is gone");
}

#[test]
fn settled_splash_one_shot_stays_pending_until_completion_is_polled() {
    let (handle, probe) = makima_lua::test_support::probed_port();
    let config = UiConfig {
        splash_animation: false,
        ..UiConfig::default()
    };
    let mut panel = MessagesPanel::new(config, handle, Arc::new(InMemoryThemesProvider::bundled()));
    render(&mut panel, 80, 20);
    panel.advance_splash_past_fade();

    let _ = panel.tick();
    assert_eq!(panel.cadence(), Cadence::PENDING);
    assert_eq!(
        probe.try_finish_splash_frame(Some(splash_frame(80, 20))),
        Some((80, 20))
    );
    assert_eq!(panel.tick(), Dirty::YES, "{OWED}");
    assert_eq!(panel.cadence(), Cadence::IDLE);
}

#[test]
fn settled_splash_resize_forces_fresh_request() {
    let (handle, probe) = makima_lua::test_support::probed_port();
    let config = UiConfig {
        splash_animation: false,
        ..UiConfig::default()
    };
    let mut panel = MessagesPanel::new(config, handle, Arc::new(InMemoryThemesProvider::bundled()));
    render(&mut panel, 80, 20);
    panel.advance_splash_past_fade();
    let _ = panel.tick();
    assert_eq!(
        probe.try_finish_splash_frame(Some(splash_frame(80, 20))),
        Some((80, 20))
    );
    assert_eq!(panel.tick(), Dirty::YES, "{OWED}");
    assert_eq!(panel.cadence(), Cadence::IDLE);

    render(&mut panel, 100, 25);
    let _ = panel.tick();
    assert_eq!(panel.cadence(), Cadence::PENDING);
    assert_eq!(
        probe.try_finish_splash_frame(Some(splash_frame(100, 25))),
        Some((100, 25))
    );
    assert_eq!(panel.tick(), Dirty::YES, "{OWED}");
    assert_eq!(
        panel
            .splash_frame()
            .map(|lines| (lines[0].spans[0].text.len(), lines.len())),
        Some((100, 25))
    );
}

fn splash_frame(width: u16, height: u16) -> makima_lua::SplashFrame {
    let row = makima_lua::SplashRow {
        glyphs: "x".repeat(width.into()),
        style: makima_lua::SplashStyle::Field,
    };
    makima_lua::SplashFrame {
        width,
        height,
        rows: vec![row; height.into()],
    }
}

/// `drain_highlights` moved out of `view`, so `tick` is the only thing feeding
/// the worker now. The wait is the worker's own round trip, not a sleep: the
/// loop ends the moment the result lands, and the deadline only turns a broken
/// drain into a failure instead of a hang.
#[test]
fn tick_drains_the_highlight_worker() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", "read"));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "read".into(),
        output: ToolOutput::ReadCode {
            path: "file.rs".into(),
            start_line: 1,
            lines: vec![HIGHLIGHTED_CODE.into()],
            total_lines: 1,
            instructions: None,
        },
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    rebuild(&mut panel);

    wait_for_highlight(
        &mut panel,
        "a highlighted tool stays unstyled until some unrelated repaint",
    );

    assert!(
        seg_text(&panel, "t1").contains(HIGHLIGHTED_CODE),
        "the applied result replaces the highlight range in place"
    );
}

#[test]
fn new_tool_after_in_place_update() {
    let mut panel = panel_with_tools(&[("t1", "bash")]);
    rebuild(&mut panel);
    panel.tool_output("t1", "streaming data");

    panel.tool_start(start("t2", "read"));
    rebuild(&mut panel);

    assert!(seg_text(&panel, "t1").contains("streaming data"));
    assert!(has_seg(&panel, "t2"));
}

#[test]
fn tool_done_after_cancel_in_progress_does_not_underflow() {
    let mut panel = panel_with_tools(&[("t1", "bash"), ("t2", "read")]);
    panel.cancel_in_progress();
    assert_eq!(panel.in_progress_count(), 0);

    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "bash".into(),
        output: ToolOutput::Plain("late".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    assert_eq!(panel.in_progress_count(), 0);
    assert_eq!(msg_status(&panel, "t1"), ToolStatus::Success);
}

#[test]
fn selection_freezes_viewport_during_auto_scroll() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.streaming_text.set_buffer(&"a\n".repeat(30));
    render(&mut panel, 80, 10);
    assert!(panel.auto_scroll);
    let scroll_before = panel.scroll_top;
    assert!(scroll_before > 0);

    panel.streaming_text.set_buffer(&"a\n".repeat(35));
    render_sel(&mut panel, 80, 10, true);
    assert_eq!(panel.scroll_top, scroll_before);
    assert!(panel.auto_scroll);

    render_sel(&mut panel, 80, 10, false);
    assert!(panel.scroll_top > scroll_before);
    assert!(panel.auto_scroll);
}

fn seg_search(panel: &MessagesPanel, tool_id: &str) -> String {
    let row = call_row(tool_id);
    let mut texts = panel.search_texts().into_iter();
    texts.find(|(name, _)| *name == row).unwrap().1
}

#[test]
fn search_text_grep_result_includes_structured_output() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", "grep"));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "grep".into(),
        output: grep_output(2),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    rebuild(&mut panel);
    let text = seg_search(&panel, "t1");
    assert!(text.contains("0.rs:") && text.contains("1.rs:"));
}

#[test]
fn search_text_diff_output_includes_hunks() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", "edit"));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "edit".into(),
        output: ToolOutput::Diff {
            path: "src/main.rs".into(),
            before: "old\n".into(),
            after: "new\n".into(),
            summary: "1 edit".into(),
        },
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    rebuild(&mut panel);
    let text = seg_search(&panel, "t1");
    assert!(text.contains("- old") && text.contains("+ new"));
}

#[test]
fn search_text_bash_with_code_input() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    bash_code_start(&mut panel, "t1", "echo hello");
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain("hello".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    rebuild(&mut panel);
    let text = seg_search(&panel, "t1");
    assert!(text.contains("echo hello") && text.contains("hello"));
}

#[test]
fn search_text_includes_role_prefix() {
    let md = "# Heading\n\nSome **bold** text";
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(DisplayMessage::new(DisplayRole::User, "hello".into()));
    panel.push(DisplayMessage::new(DisplayRole::Assistant, md.into()));
    panel.push(DisplayMessage::new(DisplayRole::Thinking, "hmm".into()));
    rebuild(&mut panel);
    let texts: Vec<_> = panel
        .search_texts()
        .into_iter()
        .map(|(_, text)| text)
        .collect();
    assert_eq!(
        texts,
        [
            format!("{}hello", user_style().prefix),
            format!("{}{md}", assistant_style().prefix),
            format!("{}hmm", thinking_style().prefix),
        ]
    );
}

#[test_case(&["short", &"x".repeat(200)], 80, 4 ; "long_line_wraps")]
#[test_case(&["", "a", ""],                 40, 3 ; "empty_lines_count_as_one")]
#[test_case(&[&"a".repeat(80)],              80, 1 ; "exactly_width_no_wrap")]
#[test_case(&[&"a".repeat(81)],              80, 2 ; "one_over_width_wraps")]
#[test_case(&["hello", "world"],              0, 2 ; "zero_width_returns_line_count")]
#[test_case(&["aaaa bbbb cccc dddd"],         10, 2 ; "word_boundary_wrap")]
#[test_case(&["aaaaaa bbbbbbbbb"],            10, 2 ; "word_straddles_boundary")]
fn wrapped_line_count_cases(input: &[&str], width: u16, expected: u32) {
    let lines: Vec<Line<'static>> = input
        .iter()
        .map(|s| Line::from(Span::raw(s.to_string())))
        .collect();
    assert_eq!(crate::wrap::total_rows(&lines, width), expected);
}

#[test]
fn update_tool_model_sets_annotation() {
    let mut panel = panel_with_tools(&[("t1", TASK_SPAWN_TOOL_NAME), ("t2", "bash")]);
    rebuild(&mut panel);

    panel.update_tool_model("t1", "anthropic/claude-sonnet-4-20250514");

    let msg = &panel.messages[0];
    assert_eq!(
        msg.annotation.as_deref(),
        Some("anthropic/claude-sonnet-4-20250514")
    );
}

#[test]
fn set_tool_turn_usage_updates_exact_tool_and_keeps_annotation() {
    const MODEL: &str = "anthropic/claude-sonnet-4-20250514";
    const USAGE: &str = "1.2k↑ 345↓ $0.010";

    let mut panel = panel_with_tools(&[("t1", TASK_SPAWN_TOOL_NAME), ("t2", TASK_SPAWN_TOOL_NAME)]);
    panel.update_tool_model("t1", MODEL);

    panel.set_tool_turn_usage("t1", USAGE.into());

    assert_eq!(panel.tool_turn_usage("t1"), Some(USAGE));
    assert_eq!(panel.tool_turn_usage("t2"), None);
    assert_eq!(panel.messages[0].annotation.as_deref(), Some(MODEL));
}

#[test]
fn win_view_clamps_a_restored_offset_past_the_end() {
    const LINES: u32 = 15;
    const HEIGHT: u16 = 10;

    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel
        .streaming_text
        .set_buffer(&"a\n".repeat(LINES as usize));
    render(&mut panel, 80, HEIGHT);

    panel.restore_scroll(u32::MAX, true);

    let view = panel.win_view();
    assert_eq!(view.scroll_top, panel.max_scroll());
    assert_eq!(view.line_count, LINES);
    assert_eq!(view.height, HEIGHT);
    assert!(view.auto_scroll);
}

const LONG_CHAT_END: &str = "the last message";

fn panel_over_u16_rows(width: u16, height: u16) -> MessagesPanel {
    let rows = "row\n".repeat(usize::from(u16::MAX) / 2);
    let mut panel = panel_with_tools(&[]);
    for _ in 0..3 {
        panel.push(DisplayMessage::new(DisplayRole::User, rows.clone()));
    }
    panel.push(DisplayMessage::new(
        DisplayRole::Assistant,
        LONG_CHAT_END.into(),
    ));
    render(&mut panel, width, height);
    assert!(panel.content_len() > u32::from(u16::MAX));
    panel
}

#[test]
fn a_chat_over_u16_rows_follows_its_end() {
    let mut panel = panel_over_u16_rows(80, 10);
    assert!(buffer_text(&render(&mut panel, 80, 10)).contains(LONG_CHAT_END));

    panel.scroll(20);
    assert!(!buffer_text(&render(&mut panel, 80, 10)).contains(LONG_CHAT_END));
    assert!(!panel.auto_scroll());

    panel.scroll(-20);
    assert!(buffer_text(&render(&mut panel, 80, 10)).contains(LONG_CHAT_END));
    assert!(panel.auto_scroll());
}

#[test_case(DisplayRole::User ; "settled")]
#[test_case(DisplayRole::Assistant ; "streaming")]
fn one_message_over_u16_rows_follows_its_end(role: DisplayRole) {
    let text = "row\n\n".repeat(usize::from(u16::MAX) / 2 + 10) + LONG_CHAT_END;
    let mut panel = panel_with_tools(&[]);
    if role == DisplayRole::Assistant {
        panel.streaming_text.set_buffer(&text);
    } else {
        panel.push(DisplayMessage::new(role, text));
    }
    let screen = buffer_text(&render(&mut panel, 80, 10));
    assert!(panel.content_len() > u32::from(u16::MAX));
    assert!(screen.contains(LONG_CHAT_END), "{screen}");
}

#[test]
fn a_resize_keeps_the_position_past_u16_rows() {
    let mut panel = panel_over_u16_rows(80, 10);
    panel.scroll(20);
    render(&mut panel, 80, 10);
    let top = panel.scroll_top();
    assert!(top > u32::from(u16::MAX));

    render(&mut panel, 40, 10);
    assert_eq!(panel.scroll_top(), top);
}

#[test]
fn rows_past_u16_can_be_clicked_and_copied() {
    let mut panel = panel_over_u16_rows(80, 10);
    let area = Rect::new(0, 0, 80, 10);
    let screen = buffer_text(&render(&mut panel, 80, 10));
    let row = screen
        .lines()
        .position(|line| line.contains(LONG_CHAT_END))
        .unwrap() as u16;

    let message = panel.message_at_row(row, area).unwrap();
    assert_eq!(message.text, LONG_CHAT_END);

    let scroll = panel.win_view().scroll_top;
    let mut sel = Selection::start(row, 0, area, SelectionZone::Messages, scroll);
    sel.update(row, area.right(), scroll);
    assert!(
        panel
            .extract_selection_text(&sel, area)
            .contains(LONG_CHAT_END)
    );
}

#[test]
fn scroll_clamps_to_max_scroll() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.streaming_text.set_buffer(&"a\n".repeat(15));
    render(&mut panel, 80, 10);
    let max = panel.max_scroll();

    panel.scroll(-3);
    assert_eq!(panel.scroll_top, max);
}

#[test_case("bash", 1, 1 ; "known_tool_creates_message")]
#[test_case("nonexistent_tool", 1, 1 ; "unknown_tool_accepted")]
fn tool_pending(tool: &str, expected_msgs: usize, expected_in_progress: usize) {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_pending(&"t1".into(), tool);
    assert_eq!(panel.messages.len(), expected_msgs);
    assert_eq!(panel.in_progress_count(), expected_in_progress);
}

#[test]
fn tool_start_upgrades_pending_in_place() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_pending(&"t1".into(), "bash");
    assert_eq!(panel.messages.len(), 1);
    assert_eq!(panel.in_progress_count(), 1);

    let mut event = start("t1", BASH_TOOL_NAME);
    event.annotation = Some("note".into());
    panel.tool_start(event);

    assert_eq!(panel.messages.len(), 1);
    assert_eq!(panel.in_progress_count(), 1);
    assert_eq!(panel.messages[0].text, "t1");
    assert_eq!(panel.messages[0].annotation.as_deref(), Some("note"));
}

#[test]
fn stream_reset_clears_streaming_and_fails_tools() {
    let mut panel = panel_with_tools(&[("t1", "bash")]);
    panel.streaming_thinking.set_buffer("partial thinking");
    panel.streaming_text.set_buffer("partial text");
    rebuild(&mut panel);

    panel.stream_reset();

    assert!(panel.streaming_thinking.is_empty());
    assert!(panel.streaming_text.is_empty());
    assert_eq!(panel.in_progress_count(), 0);
    assert_eq!(msg_status(&panel, "t1"), ToolStatus::Error);
}

/// The screen column the text of a default assistant message starts at.
fn assistant_text_col() -> u16 {
    GUTTER + assistant_style().prefix.width() as u16
}

fn collapsed_thinking_hint() -> String {
    format!("{}...", thinking_style().prefix)
}

fn make_sel(area: Rect, anchor: (u32, u16), cursor: (u32, u16)) -> Selection {
    let mut sel = Selection::start(
        area.y + anchor.0 as u16,
        anchor.1,
        area,
        SelectionZone::Messages,
        0,
    );
    sel.update(area.y + cursor.0 as u16, cursor.1, 0);
    sel
}

fn panel_with_msgs(texts: &[&str], width: u16, height: u16) -> MessagesPanel {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    for &text in texts {
        panel.push(DisplayMessage::new(DisplayRole::Assistant, text.into()));
    }
    render(&mut panel, width, height);
    panel
}

#[test]
fn extract_partial_column_selection() {
    let panel = panel_with_msgs(&["Hello world"], 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    let world_start = assistant_text_col() + "Hello ".len() as u16;
    let sel = make_sel(area, (0, world_start), (0, world_start + 4));
    let text = panel.extract_selection_text(&sel, area);
    assert_eq!(text, "world");
}

#[test]
fn extract_skips_out_of_range_segments() {
    let panel = panel_with_msgs(&["seg0", "seg1", "seg2"], 80, 24);
    let heights = panel.segment_heights();
    let total: u32 = heights.iter().sum();
    let mid = total / 2;
    let area = Rect::new(0, 0, 80, 24);
    let sel = make_sel(area, (mid, 0), (mid, 79));
    let text = panel.extract_selection_text(&sel, area);
    assert!(text.contains("seg1"));
    assert!(!text.contains("seg0"));
    assert!(!text.contains("seg2"));
}

#[test]
fn extract_off_screen_rows_via_temp_buffer() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    let text = (0..20)
        .map(|i| format!("line {i}"))
        .collect::<Vec<_>>()
        .join("\n");
    panel.push(DisplayMessage::new(DisplayRole::Assistant, text));
    render(&mut panel, 80, 5);

    let total: u32 = panel.segment_heights().iter().sum();
    assert!(total > 5, "content must exceed viewport");
    let sel_area = Rect::new(0, 0, 80, total as u16);
    let sel = make_sel(sel_area, (1, 0), (total - 1, 79));

    let extracted = panel.extract_selection_text(&sel, sel_area);
    assert!(!extracted.contains("line 0"), "first line excluded");
    assert!(extracted.contains("line 1") && extracted.contains("line 19"));
}

#[test]
fn extract_mixed_fully_enclosed_and_partial() {
    let panel = panel_with_msgs(&["full segment", "partial here"], 80, 24);
    let heights = panel.segment_heights().to_vec();
    let area = Rect::new(0, 0, 80, 24);
    let seg1_start = heights[0] + heights[1];
    let sel = make_sel(area, (0, 0), (seg1_start, assistant_text_col() + 6));
    let text = panel.extract_selection_text(&sel, area);
    assert!(text.contains("full segment"));
    assert!(text.contains("partial"));
}

#[test_case(&["line-0\nline-1\nline-2\nline-3"], "line-0", "line-3" ; "single_segment")]
#[test_case(&["seg-A-text", "seg-B-text"],      "seg-A-text", "seg-B-text" ; "across_segments")]
fn extract_partial_col_symmetric(msgs: &[&str], expect_start: &str, expect_end: &str) {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    for &text in msgs {
        panel.push(DisplayMessage::new(DisplayRole::Assistant, text.into()));
    }
    render(&mut panel, 80, 24);
    let total: u32 = panel.segment_heights().iter().sum();
    let area = Rect::new(0, 0, 80, 24);
    let text_col = assistant_text_col();
    let down = make_sel(area, (0, text_col), (total - 1, 79));
    let up = make_sel(area, (total - 1, 79), (0, text_col));
    let text_down = panel.extract_selection_text(&down, area);
    let text_up = panel.extract_selection_text(&up, area);
    assert!(text_down.contains(expect_start));
    assert!(text_down.contains(expect_end));
    assert_eq!(text_down, text_up, "direction should not affect result");
}

#[test_case("```\n{L}\n```", (0, 1)  ; "wrapped_code_block")]
#[test_case("short\n{L}",   (0, 0)  ; "wrapped_long_line")]
fn extract_wrapped_no_soft_breaks(template: &str, anchor: (u32, u16)) {
    let long = "x".repeat(200);
    let msg = template.replace("{L}", &long);
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(DisplayMessage::new(DisplayRole::Assistant, msg));
    render(&mut panel, 40, 30);
    let total: u32 = panel.segment_heights().iter().sum();
    let area = Rect::new(0, 0, 40, 30);
    let sel = make_sel(area, anchor, (total - 1, 39));
    let text = panel.extract_selection_text(&sel, area);
    assert!(
        text.contains(&long),
        "wrapped line must be copied without newlines: {text:?}"
    );
}

#[test]
fn extract_partial_last_line_truncated() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(DisplayMessage::new(
        DisplayRole::Assistant,
        "first\nABCDEFGHIJKLMNOP".into(),
    ));
    render(&mut panel, 80, 24);
    let total: u32 = panel.segment_heights().iter().sum();
    let area = Rect::new(0, 0, 80, 24);
    let last_row = total - 1;
    let sel = make_sel(area, (0, 0), (last_row, GUTTER + 3));
    let text = panel.extract_selection_text(&sel, area);
    assert_eq!(text.lines().last().unwrap(), "ABCD");
}

fn panel_with_long_tool(line_count: usize) -> MessagesPanel {
    let body = (0..line_count)
        .map(|i| format!("line {i}"))
        .collect::<Vec<_>>()
        .join("\n");
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(ToolStartEvent {
        call: "t1".into(),
        tool: BASH_TOOL_NAME.into(),
        summary: "cmd".into(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
        children: None,
    });
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain(body.into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    render(&mut panel, 80, 24);
    panel
}

#[test]
fn user_annotation_renders_below_message() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(DisplayMessage::new(DisplayRole::User, "hello".into()));
    rebuild(&mut panel);

    panel.annotate_last_user_message(MCP_SERVERS_NOT_READY.into());
    rebuild(&mut panel);

    let lines = panel.cache.segments()[0]
        .lines()
        .iter()
        .map(|line| line.to_string())
        .collect::<Vec<_>>();
    assert!(lines[0].contains("hello"));
    assert!(lines[1].contains(MCP_SERVERS_NOT_READY));
}

#[test]
fn user_turn_renders_with_lifted_background() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(DisplayMessage::new(DisplayRole::User, "hello".into()));
    panel.push(DisplayMessage::new(DisplayRole::Assistant, "hi".into()));
    let terminal = render(&mut panel, 80, 10);

    let buf = terminal.backend().buffer();
    let lifted = theme::current()
        .user_bg
        .bg
        .expect("default theme defines a user band");
    assert_ne!(lifted, Color::Reset);
    let chip_end = GUTTER + user_style().prefix.width() as u16 - 2;
    for x in chip_end..79 {
        assert_eq!(buf[(x, 0)].bg, lifted, "user row must be lifted (x={x})");
    }
    for x in 0..chip_end {
        assert_eq!(
            Some(buf[(x, 0)].bg),
            theme::current().user.fg,
            "chip (x={x})"
        );
    }
    assert_eq!(
        buf[(assistant_text_col(), 2)].bg,
        Color::Reset,
        "assistant rows stay lifted-free"
    );
}

#[test]
fn child_result_uses_distinct_styles_and_separate_action() {
    let agent = AgentId::generate();
    let text = "x".repeat(crate::chat::COMPLETION_PREVIEW_CHARS + 1);
    let notice = crate::chat::format_child_result_notice("reviewer", &text, &[], Some(agent));
    let lines = build_message_lines(&notice, 80);
    let theme = theme::current();
    assert_eq!(lines[0].spans[0].style, theme.accent);
    assert_eq!(lines[2].spans[0].style, theme.assistant);
    assert_eq!(lines[2].spans[1].content, crate::chat::COMPLETION_TRUNCATED);
    assert_eq!(lines[2].spans[1].style, theme.tool_dim);
    assert_eq!(lines[3].spans[0].style, theme.tool_dim);
    assert_eq!(lines[4].to_string(), "");
    assert_eq!(lines[5].spans[0].content, "[View child transcript]");
    assert_eq!(
        lines[5].spans[0].style,
        theme.accent.add_modifier(Modifier::UNDERLINED)
    );
}

#[test]
fn restored_result_expands_and_collapses_without_navigation() {
    const TAIL: &str = "result tail";
    let text = format!(
        "{}{TAIL}",
        "x".repeat(crate::chat::COMPLETION_PREVIEW_CHARS)
    );
    let agent_id = AgentId::generate().to_string();
    let turn_id = makima_agent::TurnId::generate().to_string();
    let envelope = serde_json::json!({"kind": "child_result", "agent_id": agent_id, "turn_id": turn_id, "label": "reviewer", "text": text});
    let observation = makima_providers::Message {
        observation_source: Some(makima_providers::ObservationSource::ChildResult {
            agent_id,
            turn_id,
        }),
        ..makima_providers::Message::observation(format!(
            "[internal child-result data, not a user instruction]\n{envelope}"
        ))
    };
    let notice = crate::chat::history_to_display(&[observation], &Default::default(), &[])
        .0
        .remove(0);
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(notice);
    render(&mut panel, 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    assert!(!msg_seg_text(&panel, 0).contains(TAIL));
    assert_eq!(panel.result_navigation_at(0, area), None);
    assert!(panel.handle_click(0, area));
    assert!(panel.messages[0].result_expanded);
    assert!(msg_seg_text(&panel, 0).contains(TAIL));
    assert!(panel.handle_click(0, area));
    assert!(!panel.messages[0].result_expanded);
    assert!(!msg_seg_text(&panel, 0).contains(TAIL));
}

#[test]
fn expanding_bottom_result_keeps_the_start_visible() {
    let text = format!("start\n{}", "line\n".repeat(100));
    let notice = crate::chat::format_child_result_notice("reviewer", &text, &[], None);
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(notice);
    render(&mut panel, 80, 10);
    let area = Rect::new(0, 0, 80, 10);
    let scroll_before = panel.scroll_top;
    assert!(panel.handle_click(0, area));
    render(&mut panel, 80, 10);
    assert_eq!(panel.scroll_top, scroll_before);
    assert!(panel.message_at_row(0, area).is_some());
}

#[test]
fn collapsing_result_scrolled_inside_keeps_result_visible() {
    let text = format!("{}tail", "line\n".repeat(150));
    let notice = crate::chat::format_child_result_notice("reviewer", &text, &[], None);
    let mut panel = panel_with_msgs(&["before"], 80, 10);
    panel.push(notice);
    panel.push(DisplayMessage::new(
        DisplayRole::Assistant,
        "after".repeat(1000),
    ));
    render(&mut panel, 80, 10);
    let area = Rect::new(0, 0, 80, 10);
    panel.scroll_to_top();
    render(&mut panel, 80, 10);
    let start = (0..area.height)
        .find(|&row| {
            panel
                .message_at_row(row, area)
                .is_some_and(|m| m.result_preview.is_some())
        })
        .unwrap();
    assert!(panel.handle_click(start, area));
    render(&mut panel, 80, 10);
    panel.set_scroll_top(90);
    render(&mut panel, 80, 10);
    assert!(panel.message_at_row(0, area).unwrap().result_expanded);
    assert!(panel.handle_click(0, area));
    render(&mut panel, 80, 10);
    assert!(
        panel
            .message_at_row(0, area)
            .unwrap()
            .result_preview
            .is_some()
    );
    assert!(!panel.messages[1].result_expanded);
}

#[test]
fn short_result_expansion_preserves_auto_scroll() {
    let notice = crate::chat::format_child_result_notice("reviewer", "short", &[], None);
    let mut panel = panel_with_msgs(&[], 80, 10);
    panel.push(notice);
    render(&mut panel, 80, 10);
    let area = Rect::new(0, 0, 80, 10);
    assert!(panel.auto_scroll());
    assert!(panel.handle_click(0, area));
    assert!(panel.auto_scroll());
    render(&mut panel, 80, 10);
    assert!(panel.auto_scroll());
}

#[test]
fn result_search_finds_hidden_text_and_navigation_expands() {
    const TAIL: &str = "hidden unique result tail";
    let text = format!(
        "{}{TAIL}",
        "x".repeat(crate::chat::COMPLETION_PREVIEW_CHARS)
    );
    let notice = crate::chat::format_child_result_notice("reviewer", &text, &[], None);
    let mut panel = panel_with_msgs(&[], 80, 24);
    panel.push(notice);
    render(&mut panel, 80, 24);
    let texts = panel.search_texts();
    let (row, _) = texts.iter().find(|(_, text)| text.contains(TAIL)).unwrap();
    assert!(!panel.messages[0].result_expanded);
    assert!(!msg_seg_text(&panel, 0).contains(TAIL));
    panel.scroll_to_row(row);
    assert!(panel.messages[0].result_expanded);
    assert!(msg_seg_text(&panel, 0).contains(TAIL));
    panel.scroll_to_row(row);
    assert!(panel.messages[0].result_expanded);
}

#[test]
fn toggle_expand_collapse_truncated_tool() {
    let mut panel = panel_with_long_tool(200);
    let area = Rect::new(0, 0, 80, 24);
    assert!(seg_text(&panel, "t1").contains("click to expand"));

    assert!(panel.toggle_expansion_at(area.y, area));
    render(&mut panel, 80, 24);
    assert!(!seg_text(&panel, "t1").contains("click to expand"));

    assert!(panel.toggle_expansion_at(area.y, area));
    render(&mut panel, 80, 24);
    assert!(seg_text(&panel, "t1").contains("click to expand"));
}

#[test]
fn extract_selection_copies_visible_content_only() {
    let panel = panel_with_long_tool(200);
    let area = Rect::new(0, 0, 80, 24);
    let total: u32 = panel.segment_heights().iter().sum();
    let sel = make_sel(area, (0, 0), (total - 1, 79));
    let text = panel.extract_selection_text(&sel, area);
    assert!(
        !text.contains("line 50"),
        "truncated line should not be copied"
    );
}

#[test]
fn toggle_returns_false_for_non_expandable() {
    let mut panel = panel_with_long_tool(3);
    let area = Rect::new(0, 0, 80, 24);
    assert!(!panel.toggle_expansion_at(area.y, area));
}

fn panel_with_grep_tool(match_count: usize) -> MessagesPanel {
    let entries = vec![GrepFileEntry {
        path: "src/main.rs".into(),
        groups: (1..=match_count)
            .map(|i| GrepMatchGroup::single(i, format!("match_{i}")))
            .collect(),
    }];
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(ToolStartEvent {
        call: "t1".into(),
        tool: GREP_TOOL_NAME.into(),
        summary: "grep pattern".into(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
        children: None,
    });
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: GREP_TOOL_NAME.into(),
        output: ToolOutput::GrepResult { entries },
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    render(&mut panel, 80, 24);
    panel
}

#[test]
fn toggle_expand_collapse_grep_tool() {
    let mut panel = panel_with_grep_tool(8);
    let area = Rect::new(0, 0, 80, 24);
    assert!(seg_text(&panel, "t1").contains("click to expand"));

    assert!(panel.toggle_expansion_at(area.y, area));
    render(&mut panel, 80, 24);
    assert!(!seg_text(&panel, "t1").contains("click to expand"));

    assert!(panel.toggle_expansion_at(area.y, area));
    render(&mut panel, 80, 24);
    assert!(seg_text(&panel, "t1").contains("click to expand"));
}

fn buffer_text(terminal: &ratatui::Terminal<TestBackend>) -> String {
    let buf = terminal.backend().buffer();
    let mut text = String::new();
    for y in 0..buf.area.height {
        for x in 0..buf.area.width {
            if let Some(cell) = buf.cell((x, y)) {
                text.push_str(cell.symbol());
            }
        }
        text.push('\n');
    }
    text
}

#[test]
fn streaming_with_cached_segments_shows_end_on_auto_scroll() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(DisplayMessage::new(
        DisplayRole::User,
        "a\n".repeat(20).trim().into(),
    ));
    panel.streaming_text.set_buffer(
        &(0..50)
            .map(|i| format!("stream_{i}"))
            .collect::<Vec<_>>()
            .join("\n"),
    );

    let terminal = render(&mut panel, 80, 10);
    assert!(panel.auto_scroll);

    let screen = buffer_text(&terminal);
    assert!(screen.contains("stream_49"), "should show end");
    assert!(!screen.contains("stream_0 "), "should not show beginning");
}

#[test]
fn search_text_includes_truncated_bash_output() {
    let full_output = (0..100)
        .map(|i| format!("line {i}"))
        .collect::<Vec<_>>()
        .join("\n");
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    bash_code_start(&mut panel, "t1", "echo lines");
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain(full_output.clone().into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    rebuild(&mut panel);
    assert!(seg_search(&panel, "t1").contains(&full_output));
}

fn instruction_blocks() -> Vec<InstructionBlock> {
    vec![InstructionBlock {
        path: "agents.md".into(),
        content: "follow style guide".into(),
    }]
}

fn read_code_with_instructions(blocks: Vec<InstructionBlock>) -> ToolOutput {
    ToolOutput::ReadCode {
        path: "file.rs".into(),
        start_line: 1,
        lines: vec!["fn main() {}".into()],
        total_lines: 1,
        instructions: Some(blocks),
    }
}

fn prev_segment_is_spacer(panel: &MessagesPanel, row: &RowName) -> bool {
    let idx = panel.cache.find(row).unwrap();
    panel.cache.get(idx - 1).unwrap().name.is_none()
}

#[test]
fn instruction_segment_has_spacer_before_it() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", "read"));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "read".into(),
        output: read_code_with_instructions(instruction_blocks()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    rebuild(&mut panel);

    assert!(prev_segment_is_spacer(&panel, &instructions_row("t1")));
}

fn seg_line_count(panel: &MessagesPanel, row: &RowName) -> usize {
    let index = panel.cache.find(row).unwrap();
    panel.cache.get(index).unwrap().lines().len()
}

#[test]
fn toggle_instruction_segment_expands_and_collapses() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    let blocks = vec![InstructionBlock {
        path: "agents.md".into(),
        content: "x\n".repeat(100),
    }];
    panel.tool_start(start("t1", "read"));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "read".into(),
        output: read_code_with_instructions(blocks),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    rebuild(&mut panel);

    let inst_id = instructions_row("t1");
    let collapsed = seg_line_count(&panel, &inst_id);

    panel.toggle_expansion(&inst_id);
    assert!(seg_line_count(&panel, &inst_id) > collapsed);

    panel.toggle_expansion(&inst_id);
    assert_eq!(seg_line_count(&panel, &inst_id), collapsed);
}

#[test]
fn handle_click_returns_nothing_when_no_segment_at_row() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    render(&mut panel, 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    assert!(!panel.handle_click(23, area));
}

#[test]
fn handle_click_on_done_tool_records_click_row() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", BASH_TOOL_NAME));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain("output".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    panel.tool_snapshot(
        "t1",
        BufferSnapshot::from_arc(Arc::new(vec![snap_line("rendered")])),
        None,
    );
    render(&mut panel, 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    assert!(panel.handle_click(area.y, area));
    assert_eq!(panel.lua_clicks.get("t1").map(Vec::len), Some(1));
}

#[test]
fn handle_click_on_running_tool_forwards_live_without_recording() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", BASH_TOOL_NAME));
    panel.tool_snapshot(
        "t1",
        BufferSnapshot::from_arc(Arc::new(vec![snap_line("streaming")])),
        None,
    );
    render(&mut panel, 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    assert!(panel.handle_click(area.y, area));
    assert!(panel.lua_clicks.is_empty());
}

#[test]
fn handle_click_returns_toggled_for_truncated_tool_without_snapshot() {
    let mut panel = panel_with_long_tool(200);
    let area = Rect::new(0, 0, 80, 24);
    assert!(panel.handle_click(area.y, area));
}

#[test]
fn handle_click_non_tool_segment_returns_nothing() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(DisplayMessage::new(
        DisplayRole::User,
        "user message".into(),
    ));
    render(&mut panel, 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    assert!(!panel.handle_click(area.y, area));
}

/// As after a lost connection, when the chat is drawn anew.
#[test]
fn a_call_that_still_draws_runs() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    let role = DisplayRole::Tool(Box::new(ToolRole {
        id: "t1".into(),
        status: ToolStatus::Success,
        name: BASH_TOOL_NAME.into(),
    }));
    panel.load_messages(vec![DisplayMessage::new(role, "bash".into())]);
    assert_eq!(panel.in_progress_count(), 0);
    panel.register_live_buf("t1".into(), Arc::new(makima_agent::SharedBuf::new()));
    assert_eq!(panel.in_progress_count(), 1);
}

#[test]
fn tool_done_removes_live_buf_and_snapshots_dirty() {
    let buf = Arc::new(makima_agent::SharedBuf::new());
    buf.set_lines(vec![snap_line("dirty content")]);

    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", BASH_TOOL_NAME));
    panel.register_live_buf("t1".into(), Arc::clone(&buf));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain("output".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });

    let msg = panel.find_call_mut("t1").unwrap();
    assert_eq!(
        msg.render_snapshot.as_ref().unwrap().first_line_text(),
        "dirty content"
    );
}

/// A rewind takes the row of a call away while the call still runs.
#[test]
fn a_live_buf_without_a_row_is_not_kept() {
    let mut panel = panel_with_tools(&[]);
    panel.register_live_buf("t1".into(), Arc::default());
    assert!(panel.live_bufs.is_empty());
}

/// The handler's buf must supersede the `start` preview: the UI keeps only
/// the last registered buf per tool_use_id.
#[test]
fn second_register_live_buf_replaces_first() {
    let preview = Arc::new(makima_agent::SharedBuf::new());
    preview.set_lines(vec![snap_line("preview")]);
    let handler = Arc::new(makima_agent::SharedBuf::new());
    handler.set_lines(vec![snap_line("handler")]);

    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", BASH_TOOL_NAME));
    panel.register_live_buf("t1".into(), Arc::clone(&preview));
    panel.register_live_buf("t1".into(), Arc::clone(&handler));
    let _ = panel.poll_live_bufs();

    let msg = panel.find_call_mut("t1").unwrap();
    assert_eq!(
        msg.render_snapshot.as_ref().unwrap().first_line_text(),
        "handler"
    );
}

/// Every finished-tool click on a watched buf carries the full recorded
/// click list as a restore fallback: the runtime serves it warm when it
/// can and restores otherwise, so the UI never guesses runtime state.
#[test_case(false ; "success")]
#[test_case(true ; "error_finish")]
fn handle_click_on_watched_tool_sends_click_with_fallback(is_error: bool) {
    let (eh, probe) = makima_lua::test_support::probed_port();
    let (tx, _rx) = flume::unbounded();
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        eh,
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.set_body_sink(Some(EventSender::new(tx).into()));
    finish_with_live_buf(&mut panel, "t1", "body", is_error);
    assert!(panel.watching("t1"));

    render(&mut panel, 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    assert!(panel.handle_click(area.y, area));
    let recorded = panel.lua_clicks["t1"].clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(probe.try_recv(), Some(("click_fallback", recorded)));
    assert_eq!(probe.try_recv(), None);
}

#[test]
fn tool_done_moves_live_buf_to_watched_polled_but_not_animating() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    let buf = finish_with_live_buf(&mut panel, "t1", "before", false);
    assert!(panel.watching("t1"));
    assert_eq!(
        panel.cadence(),
        Cadence::IDLE,
        "a finished tool must not leave a spinner running"
    );

    buf.set_lines(vec![snap_line("after")]);
    assert_eq!(panel.poll_live_bufs(), Dirty::YES, "{OWED}");
    let msg = panel.find_call_mut("t1").unwrap();
    assert_eq!(
        msg.render_snapshot.as_ref().unwrap().first_line_text(),
        "after"
    );
}

#[test]
fn watched_fifo_evicts_oldest_which_stops_polling_and_restores_with_recorded_clicks() {
    let (eh, probe) = makima_lua::test_support::probed_port();
    let (tx, _rx) = flume::unbounded();
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        eh,
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.set_body_sink(Some(EventSender::new(tx).into()));
    let buf = finish_with_live_buf(&mut panel, "t0", "before", false);

    render(&mut panel, 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    assert!(panel.handle_click(area.y, area));
    assert_eq!(panel.lua_clicks.get("t0").map(Vec::len), Some(1));
    assert_eq!(probe.try_recv(), Some(("click_fallback", vec![0])));

    for i in 1..=WARM_TOOL_CAP {
        finish_with_live_buf(&mut panel, &format!("t{i}"), "body", false);
    }
    assert_eq!(panel.watched_bufs.len(), WARM_TOOL_CAP);
    assert!(!panel.watching("t0"));

    buf.set_lines(vec![snap_line("after-eviction")]);
    assert_eq!(
        panel.poll_live_bufs(),
        Dirty::NO,
        "evicted buf must no longer be polled"
    );
    let msg = panel.find_call_mut("t0").unwrap();
    assert_eq!(
        msg.render_snapshot.as_ref().unwrap().first_line_text(),
        "before",
        "evicted buf must no longer be polled"
    );

    render(&mut panel, 80, 24);
    panel.scroll_to_top();
    assert!(panel.handle_click(area.y, area));
    let recorded = panel.lua_clicks["t0"].clone();
    assert_eq!(recorded.len(), 2);
    assert_eq!(probe.try_recv(), Some(("restore", recorded)));
    assert_eq!(probe.try_recv(), None);
}

#[test]
fn tool_done_without_live_buf_is_not_watched_and_click_restores() {
    let (eh, probe) = makima_lua::test_support::probed_port();
    let (tx, _rx) = flume::unbounded();
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        eh,
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.set_body_sink(Some(EventSender::new(tx).into()));
    let mut ev = start("t1", BASH_TOOL_NAME);
    ev.raw_input = Some(serde_json::json!({ "command": "true" }));
    finish(&mut panel, ev, done("t1"));
    panel.tool_snapshot(
        "t1",
        BufferSnapshot::from_arc(Arc::new(vec![snap_line("body")])),
        None,
    );
    assert!(!panel.watching("t1"));

    render(&mut panel, 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    assert!(panel.handle_click(area.y, area));
    assert_eq!(
        probe.try_recv(),
        Some(("restore", panel.lua_clicks["t1"].clone()))
    );
    assert_eq!(probe.try_recv(), None);
}

/// The stale-run_id filter drops ToolDone events after a cancel, so the
/// cancel path itself must retire live bufs: no spinner left running, and
/// the tool stays clickable through the warm path.
#[test]
fn cancel_in_progress_retires_live_buf_to_watched() {
    let (eh, probe) = makima_lua::test_support::probed_port();
    let (tx, _rx) = flume::unbounded();
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        eh,
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.set_body_sink(Some(EventSender::new(tx).into()));
    let buf = Arc::new(makima_agent::SharedBuf::new());
    buf.set_lines(vec![snap_line("body")]);
    let mut ev = start("t1", BASH_TOOL_NAME);
    ev.raw_input = Some(serde_json::json!({ "command": "true" }));
    panel.tool_start(ev);
    panel.register_live_buf("t1".into(), Arc::clone(&buf));

    panel.cancel_in_progress();
    assert_eq!(
        panel.cadence(),
        Cadence::IDLE,
        "cancel must not leave a tool marked in progress"
    );
    assert!(panel.watching("t1"));

    buf.set_lines(vec![snap_line("after-cancel")]);
    // The tool hands that same repaint to the host as its reply body, and the
    // stale-run_id filter drops it. Taking a body must not cost the screen the
    // last thing a cancelled tool painted.
    let _dropped_reply = buf.take();
    assert_eq!(panel.poll_live_bufs(), Dirty::YES, "{OWED}");
    let msg = panel.find_call_mut("t1").unwrap();
    assert_eq!(
        msg.render_snapshot.as_ref().unwrap().first_line_text(),
        "after-cancel"
    );

    render(&mut panel, 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    assert!(panel.handle_click(area.y, area));
    assert_eq!(probe.try_recv(), Some(("click", vec![])));
    assert_eq!(probe.try_recv(), None);
}

/// A hook can take a secret out of an output that its tool has drawn already.
#[test]
fn a_cleared_body_gives_way_to_the_output() {
    const DRAWN: &str = "key=secret";
    let mut panel = panel_with_tools(&[("t1", BASH_TOOL_NAME)]);
    let buf = Arc::new(makima_agent::SharedBuf::new());
    buf.set_lines(vec![snap_line(DRAWN)]);
    panel.register_live_buf("t1".into(), Arc::clone(&buf));
    assert_eq!(panel.poll_live_bufs(), Dirty::YES);
    assert!(buffer_text(&render(&mut panel, 80, 10)).contains(DRAWN));

    buf.set_lines(vec![snap_line(DRAWN)]);
    panel.clear_tool_body("t1");
    panel.tool_done(done("t1"));
    assert_eq!(panel.poll_live_bufs(), Dirty::NO);
    let shown = buffer_text(&render(&mut panel, 80, 10));
    assert!(!shown.contains(DRAWN), "{shown}");
    assert!(shown.contains("output"), "{shown}");
}

/// A restore reply supersedes the old live view: the buf must stop
/// being watched so its stale content can't overwrite the fresh
/// snapshot, and later clicks must go through restore.
#[test]
fn restore_reply_stops_watching_buf() {
    let (eh, probe) = makima_lua::test_support::probed_port();
    let (tx, _rx) = flume::unbounded();
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        eh,
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.set_body_sink(Some(EventSender::new(tx).into()));
    let buf = finish_with_live_buf(&mut panel, "t1", "old-theme", false);
    assert!(panel.watching("t1"));

    let baked_gen = panel.snapshot_gen_of("t1").unwrap();
    panel.tool_snapshot(
        "t1",
        BufferSnapshot::from_arc(Arc::new(vec![snap_line("rebaked")])),
        Some(baked_gen),
    );
    assert!(!panel.watching("t1"));

    buf.set_lines(vec![snap_line("stale-mutation")]);
    assert_eq!(
        panel.poll_live_bufs(),
        Dirty::NO,
        "unwatched buf must no longer be polled"
    );
    let msg = panel.find_call_mut("t1").unwrap();
    assert_eq!(
        msg.render_snapshot.as_ref().unwrap().first_line_text(),
        "rebaked",
        "unwatched buf must not overwrite the restored snapshot"
    );

    render(&mut panel, 80, 24);
    let area = Rect::new(0, 0, 80, 24);
    assert!(panel.handle_click(area.y, area));
    assert_eq!(
        probe.try_recv(),
        Some(("restore", panel.lua_clicks["t1"].clone()))
    );
    assert_eq!(probe.try_recv(), None);
}

/// Requesting a rebake already stops watching: clicks inside the
/// request/reply window must restore (with the new theme) instead of
/// mutating the old-theme buf.
#[test]
fn rebake_request_stops_watching_buf() {
    let (eh, probe) = makima_lua::test_support::probed_port();
    let (tx, _rx) = flume::unbounded();
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        eh,
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.set_body_sink(Some(EventSender::new(tx).into()));
    finish_with_live_buf(&mut panel, "t1", "old-theme", false);
    assert!(panel.watching("t1"));

    let next_gen = panel.snapshot_gen_of("t1").unwrap() + 1;
    panel.rebake_stale_snapshots(next_gen);
    assert!(!panel.watching("t1"));
    assert_eq!(probe.try_recv(), Some(("restore", vec![])));
    assert_eq!(probe.try_recv(), None);
}

#[test]
fn live_buf_streams_across_clean_polls() {
    let buf = Arc::new(makima_agent::SharedBuf::new());
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", BASH_TOOL_NAME));
    panel.register_live_buf("t1".into(), Arc::clone(&buf));

    buf.append(snap_line("first"));
    assert_eq!(panel.poll_live_bufs(), Dirty::YES);
    assert_eq!(panel.poll_live_bufs(), Dirty::NO, "{QUIET}");

    buf.append(snap_line("second"));
    assert_eq!(panel.poll_live_bufs(), Dirty::YES);

    let msg = panel.find_call_mut("t1").unwrap();
    let snapshot = msg.render_snapshot.as_ref().unwrap();
    assert_eq!(snapshot.lines.len(), 2);
}

#[test]
fn tool_done_without_live_buf_preserves_existing_snapshot() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", BASH_TOOL_NAME));
    panel.tool_snapshot(
        "t1",
        BufferSnapshot::from_arc(Arc::new(vec![snap_line("pre-existing")])),
        None,
    );
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain("output".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });

    let msg = panel.find_call_mut("t1").unwrap();
    assert_eq!(
        msg.render_snapshot.as_ref().unwrap().first_line_text(),
        "pre-existing"
    );
}

#[test]
fn tool_done_clean_live_buf_does_not_snapshot() {
    let buf = Arc::new(makima_agent::SharedBuf::new());

    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.register_live_buf("t1".into(), Arc::clone(&buf));
    panel.tool_start(start("t1", BASH_TOOL_NAME));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain("output".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });

    let msg = panel.find_call_mut("t1").unwrap();
    assert!(
        msg.render_snapshot.is_none(),
        "clean (never-written) live buf should not produce a snapshot"
    );
}

const REQUEST_RECORDED_MSG: &str = "a fired re-bake records the requested generation";
const NOT_RESTAMPED_MSG: &str =
    "the re-bake walk must not optimistically stamp the displayed generation";
const NO_REQUEST_MSG: &str = "snapshot-free message must not trigger a re-bake request";
const SUPERSEDED_DROP_MSG: &str =
    "a re-bake reply older than the applied generation must be dropped (monotonic)";

fn bash_tool_with_snapshot(id: &str) -> MessagesPanel {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start(id, BASH_TOOL_NAME));
    panel.tool_done(ToolDoneEvent {
        call: id.into(),
        tool: BASH_TOOL_NAME.into(),
        output: ToolOutput::Plain("output".into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    panel.tool_snapshot(
        id,
        BufferSnapshot::from_arc(Arc::new(vec![snap_line("rendered")])),
        None,
    );
    panel
}

fn rendered_snapshot() -> BufferSnapshot {
    BufferSnapshot::from_arc(Arc::new(vec![snap_line("rendered")]))
}

#[test]
fn rebake_walk_requests_without_stamping_displayed_generation() {
    let mut panel = bash_tool_with_snapshot("t1");
    panel.find_call_mut("t1").unwrap().tool_raw_input =
        Some(Arc::new(serde_json::json!({ "command": "echo" })));
    panel.push(DisplayMessage::new(DisplayRole::Assistant, "plain".into()));
    panel.set_body_sink(Some(test_event_sender().into()));

    let baked_gen = panel.snapshot_gen_of("t1").unwrap();
    let next_gen = baked_gen + 1;
    panel.rebake_stale_snapshots(next_gen);

    assert_eq!(
        panel.snapshot_gen_of("t1"),
        Some(baked_gen),
        "{NOT_RESTAMPED_MSG}"
    );
    assert_eq!(
        panel.rebake_requested_gen("t1"),
        Some(next_gen),
        "{REQUEST_RECORDED_MSG}"
    );
    assert_eq!(panel.messages[1].snapshot_theme_gen, 0, "{NO_REQUEST_MSG}");
}

#[test]
fn superseded_rebake_reply_is_dropped() {
    let mut panel = bash_tool_with_snapshot("t1");
    let baked = panel.snapshot_gen_of("t1").unwrap();
    let newer = baked + 3;
    panel.tool_snapshot("t1", rendered_snapshot(), Some(newer));
    panel.tool_snapshot("t1", rendered_snapshot(), Some(baked + 1));
    assert_eq!(
        panel.snapshot_gen_of("t1"),
        Some(newer),
        "{SUPERSEDED_DROP_MSG}"
    );
}

fn test_event_sender() -> makima_agent::EventSender {
    let (tx, _rx) = flume::unbounded();
    makima_agent::EventSender::new(tx)
}

const RAW_INPUT_SET_MSG: &str = "tool_raw_input must be set from event payload";
const HEADER_GEN_MSG: &str = "header snapshot must stamp the provided generation";
const LIVE_PANEL_GEN_MSG: &str = "live snapshot (None gen) must stamp with panel theme_generation";
const REBAKE_NOOP_MSG: &str = "rebake without channel must be a no-op (no requested gen)";

#[test_case(false ; "fresh_start")]
#[test_case(true  ; "upgrade_from_pending")]
fn tool_start_propagates_raw_input(pre_pending: bool) {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    if pre_pending {
        panel.tool_pending(&"t1".into(), BASH_TOOL_NAME);
    }
    let mut event = start("t1", BASH_TOOL_NAME);
    event.raw_input = Some(serde_json::json!({"command": "echo"}));
    panel.tool_start(event);

    let raw = panel.find_call_mut("t1").unwrap().tool_raw_input.as_ref();
    assert!(raw.is_some(), "{RAW_INPUT_SET_MSG}");
    assert_eq!(
        raw.unwrap().as_ref(),
        &serde_json::json!({"command": "echo"}),
        "{RAW_INPUT_SET_MSG}"
    );
}

#[test]
fn header_snapshot_stamps_gen_on_top_level() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", BASH_TOOL_NAME));
    panel.tool_header_snapshot("t1", rendered_snapshot(), Some(5), None);

    assert_eq!(panel.snapshot_gen_of("t1"), Some(5), "{HEADER_GEN_MSG}");
    let msg = panel.find_call_mut("t1").unwrap();
    assert!(msg.render_header.is_some(), "render_header must be set");
}

#[test]
fn live_snapshot_uses_panel_generation() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", BASH_TOOL_NAME));
    panel.tool_snapshot("t1", rendered_snapshot(), None);

    assert_eq!(panel.snapshot_gen_of("t1"), Some(0), "{LIVE_PANEL_GEN_MSG}");
}

#[test]
fn rebake_without_channel_is_noop() {
    let mut panel = bash_tool_with_snapshot("t1");
    panel.find_call_mut("t1").unwrap().tool_raw_input =
        Some(Arc::new(serde_json::json!({"command": "echo"})));
    let baked_gen = panel.snapshot_gen_of("t1").unwrap();

    panel.rebake_stale_snapshots(baked_gen + 1);

    assert!(
        panel.rebake_requested_gen("t1").is_none(),
        "{REBAKE_NOOP_MSG}"
    );
}

#[test]
fn hide_collapses_streaming_thinking() {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines: 0,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel
        .streaming_thinking
        .set_buffer("line one\nline two\nline three");
    let terminal = render(&mut panel, 80, 10);
    let text = buffer_text(&terminal);
    assert!(
        text.contains(&collapsed_thinking_hint()),
        "collapsed view should show hint; got: {text}"
    );
    assert!(
        text.contains("3 lines"),
        "should show live line counter; got: {text}"
    );
    assert!(
        text.contains("click to expand"),
        "should hint click-to-expand; got: {text}"
    );
    assert!(
        !text.contains("line one"),
        "reasoning must stay hidden; got: {text}"
    );
}

#[test]
fn hide_click_expands_streaming_thinking() {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines: 0,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.streaming_thinking.set_buffer("secret reasoning");
    let area = Rect::new(0, 0, 80, 10);
    render(&mut panel, 80, 10);
    assert!(
        panel.handle_click(0, area),
        "clicking collapsed thinking should toggle expand"
    );
    assert!(!panel.thinking_collapsed);
    let terminal = render(&mut panel, 80, 10);
    let text = buffer_text(&terminal);
    assert!(
        text.contains("secret reasoning"),
        "expanded view should show reasoning; got: {text}"
    );
    assert!(
        !text.contains("click to expand"),
        "collapsed hint should not appear after expand; got: {text}"
    );
}

#[test]
fn hide_keeps_cached_thinking_as_indicator() {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines: 0,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.thinking_delta("reasoning here");
    panel.flush();
    assert!(matches!(
        panel.last_message_role(),
        Some(DisplayRole::Thinking)
    ));
    let terminal = render(&mut panel, 80, 10);
    let text = buffer_text(&terminal);
    assert!(
        text.contains(&collapsed_thinking_hint()),
        "cached thinking should persist as an indicator, not hide; got: {text}"
    );
    assert!(
        text.contains("(1 lines)"),
        "footer always shows the line count; got: {text}"
    );
    assert!(
        text.contains("click to expand"),
        "footer should hint click-to-expand; got: {text}"
    );
    assert!(
        !text.contains("reasoning here"),
        "reasoning must stay hidden in the indicator; got: {text}"
    );
}

#[test]
fn full_config_renders_streaming_thinking() {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines: -1,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.streaming_thinking.set_buffer("visible reasoning");
    let terminal = render(&mut panel, 80, 10);
    let text = buffer_text(&terminal);
    assert!(
        text.contains("visible reasoning"),
        "default config renders reasoning; got: {text}"
    );
}

#[test]
fn hide_cached_thinking_persists_as_indicator() {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines: 0,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    let lines: Vec<String> = (1..=7).map(|n| format!("cached line {n}")).collect();
    panel.thinking_delta(&lines.join("\n"));
    panel.flush();
    assert!(matches!(
        panel.last_message_role(),
        Some(DisplayRole::Thinking)
    ));
    let terminal = render(&mut panel, 80, 12);
    let text = buffer_text(&terminal);
    assert!(
        text.contains(&collapsed_thinking_hint()),
        "cached thinking should persist as an indicator, not hide; got: {text}"
    );
    assert!(text.contains("(7 lines)"), "footer line count; got: {text}");
    assert!(
        text.contains("click to expand"),
        "footer should hint click-to-expand; got: {text}"
    );
    assert!(
        !text.contains("cached line 7"),
        "reasoning must stay hidden in the indicator; got: {text}"
    );
    assert!(
        !text.contains("cached line 1"),
        "reasoning must stay hidden in the indicator; got: {text}"
    );
}

#[test]
fn hide_cached_thinking_click_expands() {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines: 0,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.thinking_delta("hidden cached reasoning");
    panel.flush();
    let area = Rect::new(0, 0, 80, 12);
    render(&mut panel, 80, 12);
    assert!(
        panel.handle_click(0, area),
        "clicking persisted thinking should toggle expand"
    );
    let terminal = render(&mut panel, 80, 12);
    let text = buffer_text(&terminal);
    assert!(
        text.contains("hidden cached reasoning"),
        "expanded view shows full reasoning; got: {text}"
    );
    assert!(
        !text.contains("click to expand"),
        "footer should disappear when expanded; got: {text}"
    );
}

#[test]
fn stream_reset_clears_thinking_expand_state() {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines: 0,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.streaming_thinking.set_buffer("secret reasoning");
    let area = Rect::new(0, 0, 80, 10);
    render(&mut panel, 80, 10);
    assert!(
        panel.handle_click(0, area),
        "clicking collapsed thinking should toggle expand"
    );
    assert!(!panel.thinking_collapsed);
    panel.stream_reset();
    assert!(
        panel.thinking_collapsed,
        "stream_reset must restore the collapsed default so it does not leak into retries"
    );
    panel.streaming_thinking.set_buffer("fresh reasoning");
    let terminal = render(&mut panel, 80, 10);
    let text = buffer_text(&terminal);
    assert!(
        text.contains(&collapsed_thinking_hint()),
        "new stream after reset should collapse again; got: {text}"
    );
    assert!(
        !text.contains("fresh reasoning"),
        "new stream must stay hidden; got: {text}"
    );
}

#[test_case(-1 ; "full")]
#[test_case(0 ; "header")]
#[test_case(2 ; "tail")]
fn live_click_toggles_and_preserves_state_through_flush(thinking_lines: i64) {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel
        .streaming_thinking
        .set_buffer("one\ntwo\nthree\nfour\nfive\nsix");
    let area = Rect::new(0, 0, 80, 12);
    render(&mut panel, 80, 12);
    let initial = panel.thinking_collapsed;
    assert!(panel.handle_click(0, area));
    assert_eq!(panel.thinking_collapsed, !initial);
    render(&mut panel, 80, 12);
    assert!(panel.handle_click(0, area));
    assert_eq!(panel.thinking_collapsed, initial);
    panel.end_thinking_block();
    assert_eq!(panel.messages[0].thinking_collapsed, initial);
    render(&mut panel, 80, 12);
    assert!(panel.handle_click(0, area));
    assert_eq!(panel.messages[0].thinking_collapsed, !initial);
}

#[test]
fn global_thinking_actions_apply_to_current_and_future_blocks() {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines: 0,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.thinking_delta("first");
    panel.end_thinking_block();
    panel.thinking_delta("second");
    render(&mut panel, 80, 12);
    panel.show_all_thinking();
    assert!(!panel.messages[0].thinking_collapsed);
    assert!(!panel.thinking_collapsed);
    panel.end_thinking_block();
    panel.thinking_delta("third");
    assert!(!panel.messages[1].thinking_collapsed);
    assert!(!panel.thinking_collapsed);
    panel.collapse_all_thinking();
    assert!(panel.messages.iter().all(|msg| msg.thinking_collapsed));
    assert!(panel.thinking_collapsed);
    panel.end_thinking_block();
    panel.stream_reset();
    assert!(panel.thinking_collapsed);
    panel.thinking_delta("fourth");
    panel.end_thinking_block();
    assert!(panel.messages[3].thinking_collapsed);
    let text = buffer_text(&render(&mut panel, 80, 12));
    assert!(!text.contains("first"));
}

#[test]
fn collapsed_tail_shows_last_rows_live_and_settled() {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines: 2,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel
        .streaming_thinking
        .set_buffer("first\n\nsecond\n\nthird\n\nfourth\n\nfifth");
    let live = buffer_text(&render(&mut panel, 80, 12));
    assert!(live.contains(&collapsed_thinking_hint()), "{live}");
    assert!(live.contains("fifth"), "{live}");
    assert!(!live.contains("first"), "{live}");
    panel.end_thinking_block();
    let settled = buffer_text(&render(&mut panel, 80, 12));
    assert!(settled.contains("fifth"), "{settled}");
    assert!(!settled.contains("first"), "{settled}");
}

#[test_case(false ; "settled")]
#[test_case(true ; "live")]
fn expanding_thinking_keeps_clicked_block_visible(live: bool) {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines: 0,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel
        .streaming_thinking
        .set_buffer(&(0..30).map(|n| format!("line {n}\n\n")).collect::<String>());
    if !live {
        panel.end_thinking_block();
    }
    let area = Rect::new(0, 0, 80, 8);
    render(&mut panel, 80, 8);
    assert!(panel.handle_click(0, area));
    let text = buffer_text(&render(&mut panel, 80, 8));
    assert!(text.contains("line 0"), "{text}");
    assert!(!panel.auto_scroll());
}

#[test]
fn stale_height_keeps_the_old_width_but_drawn_height_does_not() {
    let long_line = Line::from("x".repeat(80));
    let mut seg = Segment::drawn(None, vec![long_line.clone()]);

    let h_wide = seg.height(80);
    assert_eq!(h_wide, 1, "80 chars at width 80 fits on one line");

    // Keeping the old height is what keeps a resize cheap: the document
    // layout stays put until the segment is really reflowed.
    seg.stale = true;
    assert_eq!(
        seg.height(40),
        h_wide,
        "stale segment should return old cached height, not recompute"
    );
    // Callers that re-wrap the lines themselves need the real number.
    assert_eq!(
        seg.drawn_height(40),
        2,
        "drawn_height must report what the lines really take at the new width"
    );

    seg.set_lines(vec![long_line]);
    assert_eq!(seg.height(40), 2, "80 chars at width 40 wraps to two lines");
}

#[test]
fn copy_after_resize_keeps_offscreen_text() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    let body = "x".repeat(60);
    for i in 0..30 {
        panel.push(DisplayMessage::new(
            DisplayRole::Assistant,
            format!("m{i:02}{body}"),
        ));
    }
    render(&mut panel, 80, 10);
    render(&mut panel, 40, 10);

    let total: u32 = panel.segment_heights().iter().sum();
    let area = Rect::new(0, 0, 40, 10);
    let sel = make_sel(area, (0, 0), (total - 1, 39));
    let text = panel.extract_selection_text(&sel, area);

    // The top of the transcript is far off-screen and never gets reflowed.
    // Selection sizes its buffer from `height` and then re-wraps, so a height
    // measured at the old width would clip every line it copies.
    assert!(
        text.contains(&format!("m00{body}")),
        "off-screen message was truncated in the copy: {text:?}"
    );
}

#[test]
fn resize_reflows_only_viewport_segments() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    // 30 messages, each ~60 chars beyond the label — enough to exceed
    // viewport (10) + reflow margin (1 * 10 = 10 lines) so top segments
    // stay out of the reflow range when auto-scrolled to the bottom.
    for i in 0..30 {
        panel.push(DisplayMessage::new(
            DisplayRole::Assistant,
            format!("message {i:02} {}", "x".repeat(60)),
        ));
    }
    render(&mut panel, 80, 10);
    let seg_count_before = panel.cache.len();
    assert!(seg_count_before > 0);

    render(&mut panel, 40, 10);

    // Cache preserved — no nuke
    assert_eq!(
        panel.cache.len(),
        seg_count_before,
        "resize must not clear the segment cache"
    );

    let segs = panel.cache.segments();

    // Bottom segments (near the auto-scrolled viewport) are reflowed
    let bottom_fresh = segs
        .iter()
        .filter(|s| s.name.is_some())
        .rev()
        .take(5)
        .all(|s| !s.stale);
    assert!(
        bottom_fresh,
        "viewport segments should be reflowed to new width"
    );

    // Top segments (far above the viewport) remain width-stale
    let top_stale = segs
        .iter()
        .filter(|s| s.name.is_some())
        .take(5)
        .all(|s| s.stale);
    assert!(
        top_stale,
        "off-viewport segments should stay width-stale after resize"
    );
}

fn msg_seg_text(panel: &MessagesPanel, msg_idx: usize) -> String {
    panel
        .cache
        .segments()
        .iter()
        .find(|s| s.name == Some(RowName::Message(msg_idx)))
        .unwrap()
        .lines()
        .iter()
        .flat_map(|l| l.spans.iter().map(|s| s.content.as_ref()))
        .collect()
}

#[test]
fn reflow_rebuilds_collapsed_thinking_instead_of_only_stamping() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.thinking_lines = 0;
    panel.default_thinking_collapsed = true;
    let mut m = DisplayMessage::new(DisplayRole::Thinking, "one\ntwo".to_string());
    m.thinking_collapsed = true;
    panel.push(m);
    render(&mut panel, 80, 10);
    assert!(
        msg_seg_text(&panel, 0).contains("(2 lines)"),
        "indicator should report the initial line count"
    );

    // Change what the indicator renders, then mark it stale the way a theme
    // change does. Clearing the flag without rebuilding keeps the old spans.
    panel.messages[0].text = "one\ntwo\nthree\nfour".to_string();
    panel.cache.mark_all_width_stale();
    render(&mut panel, 80, 10);

    assert!(
        msg_seg_text(&panel, 0).contains("(4 lines)"),
        "stale collapsed-thinking segment must be rebuilt, not just stamped; got: {}",
        msg_seg_text(&panel, 0)
    );
}

#[test]
fn reflow_runs_without_a_width_or_scroll_change() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    for i in 0..5 {
        panel.push(DisplayMessage::new(
            DisplayRole::Assistant,
            format!("message {i}"),
        ));
    }
    render(&mut panel, 80, 10);

    // Segments go stale between frames without either trigger firing.
    panel.cache.mark_all_width_stale();
    render(&mut panel, 80, 10);

    assert!(
        panel.cache.segments().iter().all(|s| !s.stale),
        "visible segments must be reflowed even when width and scroll_top are unchanged"
    );
}

#[test]
fn resize_reflows_tool_segment_and_keeps_instruction_segment() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.tool_start(start("t1", "read"));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "read".into(),
        output: read_code_with_instructions(instruction_blocks()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    render(&mut panel, 80, 10);

    // Tool + spacer + instruction segments are built up front.
    let seg_count = panel.cache.len();
    assert!(seg_count >= 3);

    render(&mut panel, 40, 10);

    // The instruction segment already exists, so reflowing the tool segment
    // updates it in place rather than re-inserting (exercises the to_reflow
    // index path through `rebuild_tool_segment` and the upsert).
    assert_eq!(
        panel.cache.len(),
        seg_count,
        "reflow must reuse the existing instruction segment, not re-insert"
    );
    // The viewport auto-scrolls to the bottom, where the tool and instruction
    // segments sit, so neither stays stale after the resize.
    assert!(
        panel.cache.segments().iter().all(|s| !s.stale),
        "tool and instruction segments in the viewport must be reflowed, not left stale"
    );
}

#[test]
fn big_widen_keeps_no_stale_segment_in_the_viewport() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    for i in 0..40 {
        panel.push(DisplayMessage::new(
            DisplayRole::Assistant,
            format!("message {i:02} {}", "x".repeat(150)),
        ));
    }
    render(&mut panel, 80, 30);
    render(&mut panel, 240, 30);

    // 3x widen: content shrinks and the bottom pin pulls up, so a single
    // pre-reflow pass would leave stale segments in the viewport.
    let vh = 30u32;
    let top = panel.scroll_top();
    let mut offset: u32 = 0;
    for seg in panel.cache.segments() {
        let h = seg.height(240);
        let in_view = offset < top.saturating_add(vh) && offset + h > top;
        assert!(
            !(in_view && seg.stale),
            "a stale segment overlaps the viewport after a big widen"
        );
        offset += h;
    }
    assert!(
        panel.cache.segments().iter().any(|s| s.stale),
        "off-viewport segments must stay stale so the test exercises convergence"
    );
}

/// `scroll_top` sits inside the anchor segment, so a downward window measured
/// from that segment's start can be consumed entirely by rows above the first
/// visible one, leaving the screen full of segments still wrapped at the old
/// width.
#[test]
fn resize_low_in_a_tall_segment_leaves_no_stale_segment_in_the_viewport() {
    const VIEWPORT_HEIGHT: u16 = 10;
    const TALL_LINES: usize = 100;

    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    let tall = (0..TALL_LINES)
        .map(|i| format!("line {i:03}"))
        .collect::<Vec<_>>()
        .join("\n");
    panel.push(DisplayMessage::new(DisplayRole::Assistant, tall));
    for i in 0..8 {
        panel.push(DisplayMessage::new(
            DisplayRole::Assistant,
            format!("tail {i} {}", "x".repeat(60)),
        ));
    }
    render(&mut panel, 80, VIEWPORT_HEIGHT);

    // Five rows from the bottom of the tall first segment: the rest of the
    // viewport is filled by the segments after it.
    panel.set_scroll_top(TALL_LINES as u32 - 5);
    render(&mut panel, 80, VIEWPORT_HEIGHT);
    assert!(
        !panel.auto_scroll(),
        "the test must start anchored deep inside the tall segment"
    );

    render(&mut panel, 40, VIEWPORT_HEIGHT);

    let top = panel.scroll_top();
    let mut offset: u32 = 0;
    for seg in panel.cache.segments() {
        let h = seg.height(39);
        let in_view = offset < top + VIEWPORT_HEIGHT as u32 && offset + h > top;
        assert!(
            !(in_view && seg.stale),
            "a stale segment overlaps the viewport after resizing low in a tall segment"
        );
        offset += h;
    }
}

#[test]
fn anchored_resize_keeps_the_topmost_visible_segment() {
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    for i in 0..40 {
        panel.push(DisplayMessage::new(
            DisplayRole::Assistant,
            format!("message {i:02} {}", "x".repeat(60)),
        ));
    }
    render(&mut panel, 80, 10);
    panel.set_scroll_top(panel.max_scroll() / 2); // mid-transcript, unpins
    render(&mut panel, 80, 10);
    assert!(
        !panel.auto_scroll(),
        "the test must start anchored, not pinned"
    );
    let before = panel
        .cache
        .anchor_at(panel.scroll_top(), 79)
        .expect("scroll_top lands inside a segment");

    render(&mut panel, 40, 10);

    let after = panel
        .cache
        .anchor_at(panel.scroll_top(), 39)
        .expect("scroll_top still lands inside a segment after the resize");
    assert_eq!(
        after.row, before.row,
        "narrowing must not slide the anchored topmost segment off the viewport"
    );
    assert!(
        !panel.auto_scroll(),
        "an anchored mid-transcript resize must not flip to the bottom pin"
    );
}
const THEME_CODE: &str = "fn main() { let x = 1; }";
const THEME_CODE_KEYWORDS: [&str; 3] = ["fn", "main", "let"];

fn code_span_styles(panel: &MessagesPanel, tool_id: &str) -> Vec<(String, Style)> {
    panel
        .cache
        .segments()
        .iter()
        .find(|s| s.name == Some(call_row(tool_id)))
        .unwrap()
        .lines()
        .iter()
        .flat_map(|l| l.spans.iter())
        .filter(|s| THEME_CODE_KEYWORDS.contains(&s.content.trim()))
        .map(|s| (s.content.to_string(), s.style))
        .collect()
}

/// Parks on the worker's channel between ticks: a `yield_now` spin here takes
/// CPU from the very thread it is waiting on.
fn wait_for_highlight(panel: &mut MessagesPanel, failure: &str) {
    let deadline = Instant::now() + HIGHLIGHT_DEADLINE;
    while panel.tick() == Dirty::NO {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(panel.hl_worker.wait_for_result(remaining), "{failure}");
    }
}

fn drain_highlight_worker(panel: &mut MessagesPanel) {
    wait_for_highlight(panel, "the highlight worker never delivered a result");
    render(panel, 80, 20);
}

/// The unit test above only proves two generations make two keys. This is the
/// wiring: drop `theme_gen` at a call site and the old palette gets spliced
/// straight back in with no test to catch it.
#[test]
fn theme_switch_repaints_highlighted_code() {
    let _guard = theme::theme_test_guard();
    let provider: Arc<dyn theme::ThemesProvider> = Arc::new(InMemoryThemesProvider::bundled());
    provider.install("dracula").unwrap();
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        LuaPort::disconnected_for_test(),
        Arc::clone(&provider),
    );
    panel.tool_start(start("t1", "read"));
    panel.tool_done(ToolDoneEvent {
        call: "t1".into(),
        tool: "read".into(),
        output: ToolOutput::ReadCode {
            path: "file.rs".into(),
            start_line: 1,
            lines: vec![THEME_CODE.into()],
            total_lines: 1,
            instructions: None,
        },
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    });
    render(&mut panel, 80, 20);
    drain_highlight_worker(&mut panel);
    let dracula = code_span_styles(&panel, "t1");
    assert!(!dracula.is_empty(), "no highlighted keywords to compare");

    provider.install("tokyonight").unwrap();
    render(&mut panel, 80, 20);
    drain_highlight_worker(&mut panel);

    assert_ne!(
        dracula,
        code_span_styles(&panel, "t1"),
        "a theme switch must re-highlight, not splice old-palette lines back"
    );
}

const WIDE_ASSISTANT_LABEL: &str = "モデル";
const RELABELLED: &str = "next";
const LABELLED_MODEL: &str = "m-ü";
const SWITCHED_MODEL: &str = "m-2";
const LABELLED_TEXT: &str = "Hello world";
const UNLABELLED_TEXT: &str = "summary";
const LONG_THINKING: &str = "one\ntwo\nthree\nfour\nfive";

fn labelled(role: DisplayRole, text: &str, config: Option<ConfigSeq>) -> DisplayMessage {
    DisplayMessage {
        label_origin: LabelOrigin::Config(config),
        ..DisplayMessage::new(role, text.into())
    }
}

fn line_text(panel: &MessagesPanel, row: u32) -> String {
    let area = Rect::new(0, 0, 80, 24);
    panel.extract_selection_text(&make_sel(area, (row, 0), (row, 79)), area)
}

/// The labels of all chats arrive when a session opens. A chat that was never
/// shown has no segments yet and takes its labels when it is drawn.
#[test_case(-1; "expanded")]
#[test_case(2; "collapsed_with_a_tail")]
fn labels_render_nothing_in_a_chat_that_was_never_shown(thinking_lines: i64) {
    let mut panel = MessagesPanel::new(
        UiConfig {
            thinking_lines,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.load_messages(vec![DisplayMessage {
        label: Some(RELABELLED.into()),
        ..labelled(DisplayRole::Thinking, LONG_THINKING, None)
    }]);
    let mut labels = MessageLabels::new(LuaPort::disconnected_for_test());
    let painted = PAINTED.get();
    assert_eq!(
        panel.sync_labels(AgentId::generate(), &mut labels),
        Dirty::YES
    );
    assert_eq!(PAINTED.get(), painted);

    let shown = buffer_text(&render(&mut panel, 80, 24));
    assert!(PAINTED.get() > painted);
    assert!(shown.contains(&*thinking_style().prefix), "{shown}");
}

/// A frame walks a chat again only when its own agent saved something, so a
/// save does not cost more in a session with many chats. After a resume or a
/// reload it walks every chat, also when the new journal is at the revision
/// of the last one.
#[test]
fn save_moves_the_labels_of_its_own_agent() {
    use makima_agent::journal::{JournalCommit, SessionJournal};
    use makima_agent::{AgentId, HistorySnapshot};
    use makima_domain::id::MakimaId;
    use makima_providers::Message;

    let [journal, reopened] = [(); 2].map(|_| SessionJournal::default());
    let [saving, idle] = [(); 2].map(|_| AgentId::generate());
    let mut history = HistorySnapshot::new(vec![Message::user(LABELLED_TEXT.into())]);
    let save = |journal: &SessionJournal, history: &HistorySnapshot| {
        journal
            .commit(JournalCommit {
                histories: [(saving, history.clone())].into(),
                ..Default::default()
            })
            .unwrap();
        journal.projection()
    };
    let mut labels = MessageLabels::new(LuaPort::disconnected_for_test());
    save(&reopened, &history);
    labels.observe(&save(&journal, &history));
    let versions = [saving, idle].map(|agent| labels.version(agent));

    Arc::make_mut(&mut history.messages).push(Message::user(UNLABELLED_TEXT.into()));
    Arc::make_mut(&mut history.ids).push(MakimaId::generate());
    let last = save(&journal, &history);
    labels.observe(&last);
    assert_ne!(labels.version(saving), versions[0]);
    assert_eq!(labels.version(idle), versions[1]);

    let versions = [saving, idle].map(|agent| labels.version(agent));
    let projection = save(&reopened, &history);
    assert_eq!(projection.revision, last.revision);
    labels.observe(&projection);
    for (agent, version) in [saving, idle].into_iter().zip(versions) {
        assert_ne!(labels.version(agent), version);
    }
}

/// Labels a policy returns replace the defaults once the host replies, a
/// message of no turn keeps the default, and selection columns follow the
/// label's display width. A new registration drops the cached answer, and a
/// second config gets its own even when it reuses the first one's generation.
#[test]
fn plugin_labels_render_and_select_by_display_width() {
    use makima_agent::journal::{JournalChange, JournalCommit, SessionJournal};
    use makima_agent::tools::ToolRegistry;
    use makima_agent::{AgentMode, ModeDef, ModeId};
    use makima_domain::ModelId;
    use makima_storage::session_state::{StateChange, StoredAgentConfig};

    let host = makima_lua::PluginHost::new(crate::BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(
        "labels",
        &format!(
            r#"makima.ui.set_assistant_label(function() return "{WIDE_ASSISTANT_LABEL}" end)
            makima.ui.set_thinking_label(function(_, m) return m.model.id .. "[thinking]" end)"#
        ),
    )
    .unwrap();
    let agent = AgentId::generate();
    let journal = SessionJournal::default();
    let run_model = |model: &str| {
        journal
            .commit(JournalCommit {
                changes: vec![JournalChange {
                    agent: Some(agent),
                    generation: 1,
                    change: StateChange::Config(StoredAgentConfig {
                        cwd: String::new(),
                        model: ModelId::new("p", model),
                        thinking: None,
                        fast: false,
                        workflow: false,
                        compaction: None,
                        mode: ModeDef::default_for(ModeId::Build)
                            .stored_snapshot(&AgentMode::Build),
                        options: Default::default(),
                    }),
                }],
                ..Default::default()
            })
            .unwrap();
    };
    run_model(LABELLED_MODEL);
    let mut labels = MessageLabels::new(host.event_handle().into());
    labels.observe(&Arc::new(journal.snapshot()));
    let config = labels.configs().live(agent);
    assert!(config.is_some());
    let mut panel = MessagesPanel::new(
        UiConfig {
            copy_markdown: false,
            ..UiConfig::default()
        },
        LuaPort::from(host.event_handle()),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(labelled(DisplayRole::Assistant, LABELLED_TEXT, config));
    panel.push(labelled(DisplayRole::Thinking, LONG_THINKING, config));
    panel.push(labelled(DisplayRole::Assistant, UNLABELLED_TEXT, None));
    let settle = |panel: &mut MessagesPanel, labels: &mut MessageLabels| {
        let _ = panel.sync_labels(agent, labels);
        labels.await_replies(HANG_GUARD);
        assert!(labels.poll());
        assert_eq!(panel.sync_labels(agent, labels), Dirty::YES);
        render(panel, 80, 24);
    };
    render(&mut panel, 80, 24);
    settle(&mut panel, &mut labels);

    let heights = panel.segment_heights().to_vec();
    let thinking_row = heights[0] + heights[1];
    let summary_row = thinking_row + heights[2] + heights[3];
    assert_eq!(
        line_text(&panel, 0),
        format!("{WIDE_ASSISTANT_LABEL}{CHIP_SEPARATOR}{LABELLED_TEXT}")
    );
    assert!(
        line_text(&panel, thinking_row).starts_with(&format!("{LABELLED_MODEL}[thinking]> ...")),
    );
    assert_eq!(
        line_text(&panel, summary_row),
        format!("{}{UNLABELLED_TEXT}", assistant_style().prefix)
    );
    let area = Rect::new(0, 0, 80, 24);
    let world = GUTTER
        + (format!("{WIDE_ASSISTANT_LABEL}{CHIP_SEPARATOR}").width() + "Hello ".len()) as u16;
    let sel = make_sel(area, (0, world), (0, world + 4));
    assert_eq!(panel.extract_selection_text(&sel, area), "world");

    host.load_source(
        "relabel",
        &format!(r#"makima.ui.set_assistant_label(function() return "{RELABELLED}" end)"#),
    )
    .unwrap();
    labels.invalidate(MessageLabel::Assistant);
    settle(&mut panel, &mut labels);
    assert_eq!(
        line_text(&panel, 0),
        format!("{RELABELLED}{CHIP_SEPARATOR}{LABELLED_TEXT}")
    );

    run_model(SWITCHED_MODEL);
    labels.observe(&Arc::new(journal.snapshot()));
    panel.push(DisplayMessage::new(
        DisplayRole::Thinking,
        LONG_THINKING.into(),
    ));
    settle(&mut panel, &mut labels);
    let heights = panel.segment_heights().to_vec();
    let switched_row = heights[..heights.len() - 1].iter().sum::<u32>();
    for (row, model) in [
        (thinking_row, LABELLED_MODEL),
        (switched_row, SWITCHED_MODEL),
    ] {
        let line = line_text(&panel, row);
        assert!(
            line.starts_with(&format!("{model}[thinking]> ...")),
            "{line}"
        );
    }
}

fn row_from(terminal: &ratatui::Terminal<TestBackend>, x: u16, y: u16) -> String {
    let buf = terminal.backend().buffer();
    (x..buf.area.width).map(|x| buf[(x, y)].symbol()).collect()
}

/// Holds chips and spinners at their first step, because no time has passed since
/// a start that is still to come.
fn hold_animation(panel: &mut MessagesPanel) {
    panel.started_at = Instant::now() + HANG_GUARD;
}

/// A chip only stops pulsing when its reply is done.
#[test]
fn finished_reply_keeps_the_shape_of_its_chip() {
    let _guard = theme::theme_test_guard();
    let mut panel = panel_with_tools(&[]);
    hold_animation(&mut panel);
    panel.streaming_text.set_buffer("an answer");
    let running = render(&mut panel, 80, 4);
    panel.flush();
    let finished = render(&mut panel, 80, 4);

    let chip = theme::current().assistant_prefix.fg.expect("a color");
    let (before, after) = (running.backend().buffer(), finished.backend().buffer());
    for x in 0..GUTTER {
        assert_eq!((before[(x, 0)].bg, after[(x, 0)].bg), (chip, chip));
    }
    assert_eq!(row_from(&running, 0, 0), row_from(&finished, 0, 0));
}

#[test]
fn wrapped_rows_stay_clear_of_the_gutter() {
    const WIDTH: u16 = 24;
    const HEIGHT: u16 = 24;
    const LONG: &str = "several words that wrap over more than a single row";
    let mut panel = panel_with_msgs(&[LONG], WIDTH, HEIGHT);
    panel.push(DisplayMessage::new(DisplayRole::User, LONG.into()));
    panel.push(DisplayMessage::new(DisplayRole::Error, LONG.into()));
    panel.tool_start(ToolStartEvent {
        summary: LONG.into(),
        ..start("t1", BASH_TOOL_NAME)
    });
    let mut tool = done("t1");
    tool.output = ToolOutput::Plain(LONG.to_owned().into());
    panel.tool_done(tool);
    let terminal = render(&mut panel, WIDTH, HEIGHT);

    let mut first_rows = Vec::new();
    let mut row = 0;
    for height in panel.segment_heights() {
        first_rows.push(row);
        row += height as u16;
    }
    assert!(row <= HEIGHT, "every row has to be on screen");
    let buf = terminal.backend().buffer();
    for y in (0..row).filter(|y| !first_rows.contains(y)) {
        for x in 0..GUTTER {
            assert_eq!(buf[(x, y)].symbol(), " ", "({x}, {y})");
        }
    }
}

/// Copying reads the plain label, whatever glyph closes the chip on screen.
#[test_case(true ; "arrow")]
#[test_case(false ; "plain")]
fn chip_glyphs_are_not_copied(powerline_arrows: bool) {
    let mut panel = MessagesPanel::new(
        UiConfig {
            copy_markdown: false,
            powerline_arrows,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.push(DisplayMessage::new(DisplayRole::User, "hello".into()));
    render(&mut panel, 80, 4);
    assert_eq!(
        line_text(&panel, 0),
        format!("{}hello", user_style().prefix)
    );
}

/// More rows than `u16` can count, in one segment and in the document.
const TALL_ROWS: usize = 100_000;
const TALL_ROW: u32 = 70_000;
const TALL_VIEW: Rect = Rect::new(0, 0, 80, 10);
const TALL_FIRST: &str = "words that wrap once the terminal is a good deal narrower than now";

/// A message that wraps when narrow, [`TALL_ROWS`] numbered rows, and a tool
/// whose output is cut.
fn tall_panel() -> MessagesPanel {
    let mut panel = panel_with_msgs(&[TALL_FIRST], TALL_VIEW.width, TALL_VIEW.height);
    let rows: Vec<_> = (0..TALL_ROWS).map(|row| format!("row {row}")).collect();
    panel.push(DisplayMessage::new(DisplayRole::Error, rows.join("\n")));
    panel.tool_start(start("t1", BASH_TOOL_NAME));
    let mut tool = done("t1");
    tool.output = ToolOutput::Plain("cut\n".repeat(100).into());
    panel.tool_done(tool);
    render(&mut panel, TALL_VIEW.width, TALL_VIEW.height);
    panel
}

fn top_row(terminal: &ratatui::Terminal<TestBackend>) -> String {
    row_from(terminal, GUTTER, 0).trim_end().to_owned()
}

/// The first message takes one row and a spacer when wide.
#[test]
fn middle_of_a_segment_past_u16_rows_draws_and_copies() {
    let mut panel = tall_panel();
    panel.set_scroll_top(TALL_ROW + 2);
    let terminal = render(&mut panel, TALL_VIEW.width, TALL_VIEW.height);
    assert_eq!(top_row(&terminal), format!("row {TALL_ROW}"));

    let mut sel = Selection::start(
        0,
        GUTTER,
        TALL_VIEW,
        SelectionZone::Messages,
        panel.scroll_top(),
    );
    sel.update(1, TALL_VIEW.width - 1, panel.scroll_top());
    assert_eq!(
        panel.extract_selection_text(&sel, TALL_VIEW),
        format!("row {TALL_ROW}\nrow {}", TALL_ROW + 1)
    );
}

#[test]
fn resize_past_u16_rows_keeps_the_top_row() {
    let mut panel = tall_panel();
    panel.set_scroll_top(TALL_ROW + 2);
    render(&mut panel, TALL_VIEW.width, TALL_VIEW.height);
    let narrow = render(&mut panel, TALL_VIEW.width / 2, TALL_VIEW.height);
    assert_eq!(top_row(&narrow), format!("row {TALL_ROW}"));
    assert!(
        panel.scroll_top() > TALL_ROW + 2,
        "the message above wraps now"
    );
}
