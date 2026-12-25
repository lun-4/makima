//! The calls that a call made, as rows of their own under it.

use super::*;
use crate::call_rows::{CallRows, ToolUse};
use crate::chat::ToolHeadings;
use crate::components::messages::rows::INDENT;
use crate::components::tool_display::status_style;
use makima_domain::calls::ChildCalls;
use makima_lua::ToolHeader;
use makima_lua::test_support::{RequestProbe, probed_port};
use makima_storage::calls::{CallEnd, CallOp, CallStart, SavedCalls};
use test_case::test_case;

const OUTER: &str = "outer";
const OUTER_TOOL: &str = "outer_tool";
const OUTER_OUTPUT: &str = "what the model reads";
const VIEW: Rect = Rect::new(0, 0, 60, 24);
const SCRIPT_CALLS: usize = 1_000;

fn under(parent: &str, id: &str) -> CallRef {
    CallRef {
        id: id.into(),
        parent: Some(parent.into()),
        root: OUTER.into(),
    }
}

fn start_outer(panel: &mut MessagesPanel, children: ChildCalls) {
    panel.tool_start(ToolStartEvent {
        children: Some(children),
        summary: OUTER_TOOL.into(),
        raw_input: Some(json!({})),
        ..start(OUTER, OUTER_TOOL)
    });
}

fn panel_with_outer(children: ChildCalls) -> MessagesPanel {
    let mut panel = panel_with_tools(&[]);
    start_outer(&mut panel, children);
    panel
}

/// A panel whose requests to the plugins can be read, and which asks for them.
/// Its session has saved the calls {saved}.
fn probed_panel(children: ChildCalls, saved: &[&str]) -> (MessagesPanel, RequestProbe) {
    let (port, probe) = probed_port();
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root = smol::block_on(manager.create_root(Vec::new(), None, Box::new(MockBackend::STRICT)))
        .unwrap();
    for id in saved {
        let start = CallStart {
            parent: Some(OUTER.into()),
            tool: BASH_TOOL_NAME.into(),
            input: Some(json!({ "command": id })),
            ..CallStart::default()
        };
        let journal = manager.journal();
        journal.record_call_for_test(id, CallOp::Opened(start));
        let end = CallEnd::of(ToolOutput::Plain(String::new().into()));
        journal.record_call_for_test(id, CallOp::Ended(end));
    }
    let (_stream, raw) = flume::unbounded();
    let source = SessionSource::new(root, &SessionEventPump::new(raw));
    port.sessions_for_test().serve(OUTER.into(), source);
    let mut panel = MessagesPanel::new(
        UiConfig::default(),
        port,
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    panel.set_body_sink(Some(test_event_sender().into()));
    start_outer(&mut panel, children);
    (panel, probe)
}

fn start_call(panel: &mut MessagesPanel, parent: &str, id: &str) {
    panel.tool_start(ToolStartEvent {
        call: under(parent, id),
        raw_input: Some(json!({ "command": id })),
        ..start(id, BASH_TOOL_NAME)
    });
}

fn end_call(panel: &mut MessagesPanel, id: &str, output: &str, is_error: bool) {
    panel.tool_done(ToolDoneEvent {
        output: ToolOutput::Plain(output.to_owned().into()),
        is_error,
        ..done(id)
    });
}

fn add_call(panel: &mut MessagesPanel, parent: &str, id: &str, output: &str) {
    start_call(panel, parent, id);
    end_call(panel, id, output, false);
}

/// A finished script that made [`SCRIPT_CALLS`] calls, of which the first
/// failed.
fn panel_with_script() -> MessagesPanel {
    let mut panel = panel_with_outer(ChildCalls::Steps);
    for index in 0..SCRIPT_CALLS {
        let id = step_id(index);
        start_call(&mut panel, OUTER, &id);
        end_call(&mut panel, &id, &step_output(index), index == 0);
    }
    end_call(&mut panel, OUTER, OUTER_OUTPUT, false);
    panel
}

fn step_id(index: usize) -> String {
    format!("step{index}")
}

fn step_output(index: usize) -> String {
    format!("answer of {index}.")
}

fn screen(panel: &mut MessagesPanel) -> String {
    buffer_text(&render(panel, VIEW.width, VIEW.height))
}

/// The screen row that has {text} on it.
fn row_of(screen: &str, text: &str) -> u16 {
    let row = screen.lines().position(|line| line.contains(text));
    row.unwrap_or_else(|| panic!("no {text:?} in:\n{screen}")) as u16
}

fn click_on(panel: &mut MessagesPanel, text: &str) {
    let row = row_of(&screen(panel), text);
    assert!(panel.handle_click(row, VIEW));
}

#[test]
fn a_call_wears_its_own_status_at_its_own_depth() {
    let _guard = theme::theme_test_guard();
    let theme = theme::current();
    let mut panel = panel_with_outer(ChildCalls::Result);
    hold_animation(&mut panel);
    add_call(&mut panel, OUTER, "passed", "");
    start_call(&mut panel, OUTER, "failed");
    end_call(&mut panel, "failed", "", true);
    panel.tool_start(ToolStartEvent {
        call: under(OUTER, "running"),
        children: Some(ChildCalls::Result),
        ..start("running", BASH_TOOL_NAME)
    });
    add_call(&mut panel, "running", "deep", "");
    let terminal = render(&mut panel, VIEW.width, VIEW.height);

    let text = buffer_text(&terminal);
    let buf = terminal.backend().buffer();
    for (id, indent, style) in [
        ("passed", INDENT, theme.tool_success),
        ("failed", INDENT, theme.tool_error),
        ("running", INDENT, status_style(ToolStatus::InProgress)),
        ("deep", INDENT * 2, theme.tool_success),
    ] {
        let color = style.fg.expect("a color");
        let row = row_of(&text, id);
        let label = format!("{BASH_TOOL_NAME} ");
        let chip_end = indent + GUTTER + label.len() as u16;
        assert_ne!(buf[(indent - 1, row)].bg, color, "{id} left of its chip");
        for x in indent..chip_end {
            assert_eq!(buf[(x, row)].bg, color, "{id} (x={x})");
        }
        assert_eq!(buf[(chip_end, row)].fg, color, "{id} arrow");
    }
}

#[test_case(false, false, true ; "no_calls_were_made")]
#[test_case(true, false, false ; "its_calls_say_it")]
#[test_case(true, true, true ; "the_host_cut_in")]
fn outer_text_shows_when_its_calls_do_not_say_it(made_a_call: bool, cut_short: bool, shown: bool) {
    let mut panel = panel_with_outer(ChildCalls::Result);
    if made_a_call {
        add_call(&mut panel, OUTER, "one", "");
    }
    panel.tool_done(ToolDoneEvent {
        output: ToolOutput::Plain(OUTER_OUTPUT.into()),
        cut_short,
        ..done(OUTER)
    });
    assert_eq!(screen(&mut panel).contains(OUTER_OUTPUT), shown);
}

/// The script's own output stays, and its calls take one line.
#[test]
fn steps_fold_into_a_line_and_open_one_by_one() {
    let mut panel = panel_with_script();
    let folded = screen(&mut panel);
    assert!(folded.contains(OUTER_OUTPUT), "{folded}");
    assert!(folded.contains("▸ 1000 calls, 1 failed"), "{folded}");
    assert_eq!(panel.cache.len(), 2, "no row exists for a folded step");

    click_on(&mut panel, "1000 calls");
    let open = screen(&mut panel);
    assert!(open.contains("▾ 1000 calls"), "{open}");
    assert_eq!(panel.cache.len(), 2 + SCRIPT_CALLS);
    assert!(!open.contains(&step_output(3)), "{open}");

    click_on(&mut panel, &step_id(3));
    let step = screen(&mut panel);
    assert!(step.contains(&step_output(3)), "{step}");
    assert!(!step.contains(&step_output(4)), "{step}");

    click_on(&mut panel, &step_id(3));
    assert_eq!(screen(&mut panel), open);
    click_on(&mut panel, "1000 calls");
    assert_eq!(screen(&mut panel), folded);
}

#[test]
fn search_finds_and_opens_a_folded_step() {
    const INDEX: usize = 700;
    let mut panel = panel_with_script();
    screen(&mut panel);
    let texts = panel.search_texts();
    assert_eq!(texts.len(), 1 + SCRIPT_CALLS);
    let (row, _) = texts
        .into_iter()
        .find(|(_, text)| text.contains(&step_output(INDEX)))
        .unwrap();
    assert_eq!(row, call_row(&step_id(INDEX)));

    panel.scroll_to_row(&row);
    let shown = screen(&mut panel);
    assert_eq!(row_of(&shown, &step_id(INDEX)), 0, "{shown}");
    assert!(shown.contains(&step_output(INDEX)), "{shown}");
}

/// A preview opens the list that hides its match, which can stand above what
/// was on the screen.
#[test_case(50, "line 140" ; "in_the_middle")]
#[test_case(0, "line 190" ; "at_the_end")]
fn leaving_the_search_returns_to_what_was_read(scrolled: i32, read: &str) {
    let mut panel = panel_with_script();
    let below: Vec<_> = (0..200).map(|line| format!("line {line}")).collect();
    panel.push(DisplayMessage::new(DisplayRole::Error, below.join("\n")));
    screen(&mut panel);
    panel.scroll(scrolled);
    let before = row_of(&screen(&mut panel), read);
    let pinned = panel.auto_scroll();
    assert_eq!(pinned, scrolled == 0);

    let place = panel.scroll_place();
    panel.scroll_to_row(&call_row(&step_id(700)));
    assert!(screen(&mut panel).contains(&step_output(700)));
    panel.return_to(place);
    assert_eq!(row_of(&screen(&mut panel), read), before);
    assert_eq!(panel.auto_scroll(), pinned);
}

/// The way to a call can lead through more than one list of steps.
#[test]
fn search_opens_every_list_on_the_way() {
    let mut panel = panel_with_outer(ChildCalls::Steps);
    start_call(&mut panel, OUTER, "script");
    add_call(&mut panel, "script", "deep", "needle");
    screen(&mut panel);
    panel.scroll_to_row(&call_row("deep"));
    let shown = screen(&mut panel);
    assert!(shown.contains("needle"), "{shown}");
}

#[test]
fn copied_calls_leave_the_indent_out() {
    let mut panel = MessagesPanel::new(
        UiConfig {
            copy_markdown: false,
            ..UiConfig::default()
        },
        LuaPort::disconnected_for_test(),
        Arc::new(InMemoryThemesProvider::bundled()),
    );
    start_outer(&mut panel, ChildCalls::Result);
    add_call(&mut panel, OUTER, "one", "first\nsecond");
    let shown = screen(&mut panel);
    let from = row_of(&shown, "first");
    let sel = make_sel(
        VIEW,
        (from.into(), 0),
        (row_of(&shown, "second").into(), VIEW.width - 1),
    );
    assert_eq!(panel.extract_selection_text(&sel, VIEW), "first\nsecond");
}

/// Eight calls, each with one long line that wraps on a narrow screen.
fn panel_with_wrapping_calls() -> MessagesPanel {
    let mut panel = panel_with_outer(ChildCalls::Result);
    for index in 0..8 {
        add_call(&mut panel, OUTER, &step_id(index), &"word ".repeat(10));
    }
    panel
}

const SHORT_VIEW: u16 = 4;

fn top_line(panel: &mut MessagesPanel, width: u16) -> String {
    row_from(&render(panel, width, SHORT_VIEW), 0, 0)
}

#[test]
fn resize_inside_a_call_keeps_its_row_on_top() {
    let mut panel = panel_with_wrapping_calls();
    render(&mut panel, VIEW.width, SHORT_VIEW);
    panel.scroll_to_row(&call_row(&step_id(5)));
    assert!(top_line(&mut panel, VIEW.width).contains(&step_id(5)));
    let before = panel.scroll_top();

    assert!(top_line(&mut panel, VIEW.width / 2).contains(&step_id(5)));
    assert!(panel.scroll_top() > before, "the calls above wrap now");
}

/// A call in the background goes on while the transcript is read further down.
#[test]
fn a_call_that_arrives_above_does_not_move_the_view() {
    let mut panel = panel_with_wrapping_calls();
    let below: Vec<_> = (0..20).map(|line| format!("line {line}")).collect();
    panel.push(DisplayMessage::new(DisplayRole::Error, below.join("\n")));
    render(&mut panel, VIEW.width, SHORT_VIEW);
    panel.scroll(5);
    let top = top_line(&mut panel, VIEW.width);
    let before = panel.scroll_top();

    add_call(&mut panel, OUTER, "late", "late output");
    assert_eq!(top_line(&mut panel, VIEW.width), top);
    assert!(panel.scroll_top() > before);
}

#[test]
fn click_reaches_the_innermost_call() {
    let (mut panel, probe) = probed_panel(ChildCalls::Result, &["deep", "beside"]);
    panel.tool_start(ToolStartEvent {
        call: under(OUTER, "middle"),
        children: Some(ChildCalls::Result),
        ..start("middle", BASH_TOOL_NAME)
    });
    for id in ["deep", "beside"] {
        add_call(&mut panel, "middle", id, "");
        let body = BufferSnapshot::from_arc(Arc::new(vec![snap_line(&format!("body of {id}"))]));
        panel.tool_snapshot(id, body, None);
    }
    click_on(&mut panel, "body of deep");
    assert_eq!(probe.try_recv(), Some(("restore", vec![1])));
    assert_eq!(panel.lua_clicks.keys().collect::<Vec<_>>(), ["deep"]);
}

/// A step that is not on screen is left alone by a new theme, and is redrawn
/// when its list is opened.
#[test_case(ChildCalls::Result, false, 2 ; "shown_calls")]
#[test_case(ChildCalls::Steps, false, 0 ; "folded_calls")]
#[test_case(ChildCalls::Steps, true, 2 ; "listed_calls")]
fn a_new_theme_redraws_the_rows_on_screen(children: ChildCalls, listed: bool, redrawn: usize) {
    let (mut panel, probe) = probed_panel(children, &["one", "two"]);
    for id in ["one", "two"] {
        add_call(&mut panel, OUTER, id, "");
        panel.tool_snapshot(id, rendered_snapshot(), None);
    }
    screen(&mut panel);
    let restores = || std::iter::from_fn(|| probe.try_recv()).count();
    if listed {
        click_on(&mut panel, "2 calls");
        restores();
    }
    assert_eq!(restores(), 0);

    let next_gen = panel.theme_generation + 1;
    panel.rebake_stale_snapshots(next_gen);
    assert_eq!(restores(), redrawn);
}

#[test]
fn a_step_is_drawn_by_its_tool_once_it_is_opened() {
    let (mut panel, probe) = probed_panel(ChildCalls::Steps, &["one"]);
    add_call(&mut panel, OUTER, "one", "");
    screen(&mut panel);
    assert_eq!(probe.try_recv(), None);
    click_on(&mut panel, "1 call");
    assert_eq!(probe.try_recv(), Some(("restore", vec![])), "its header");
    click_on(&mut panel, "one");
    assert_eq!(probe.try_recv(), Some(("restore", vec![])), "its body");

    panel.tool_snapshot("one", rendered_snapshot(), Some(panel.theme_generation));
    click_on(&mut panel, "one");
    click_on(&mut panel, "one");
    assert_eq!(probe.try_recv(), None, "it is drawn already");
}

/// The end of a call can arrive after that of the one that made it, or not at
/// all.
#[test]
fn the_end_of_a_call_ends_those_it_made() {
    let mut panel = panel_with_outer(ChildCalls::Result);
    start_call(&mut panel, OUTER, "late");
    start_call(&mut panel, OUTER, "missing");
    end_call(&mut panel, OUTER, OUTER_OUTPUT, false);
    let status = |panel: &MessagesPanel, id| panel.find_call(id).unwrap().role.tool_status();
    assert_eq!(status(&panel, "late"), Some(ToolStatus::Error));

    end_call(&mut panel, "late", "", false);
    assert_eq!(status(&panel, "late"), Some(ToolStatus::Success));
    assert_eq!(status(&panel, "missing"), Some(ToolStatus::Error));
}

#[test]
fn a_call_that_runs_again_drops_what_its_last_run_showed() {
    let mut panel = panel_with_outer(ChildCalls::Result);
    add_call(&mut panel, OUTER, "first_run", "");
    end_call(&mut panel, OUTER, OUTER_OUTPUT, true);

    panel.tool_pending(&OUTER.into(), OUTER_TOOL);
    start_outer(&mut panel, ChildCalls::Result);
    add_call(&mut panel, OUTER, "second_run", "");
    let shown = screen(&mut panel);
    assert!(!shown.contains("first_run"), "{shown}");
    assert!(shown.contains("second_run"), "{shown}");
    assert_eq!(panel.message_count(), 1);
}

#[test]
fn a_nested_call_leaves_the_streaming_reply_alone() {
    let mut panel = panel_with_outer(ChildCalls::Result);
    panel.mark_backgrounded(OUTER);
    panel.text_delta("half a repl");
    add_call(&mut panel, OUTER, "one", "");
    assert_eq!(panel.message_count(), 1);
    assert!(!panel.streaming_text_is_empty());
}

#[test_case(true, ToolStatus::InProgress ; "in_the_background")]
#[test_case(false, ToolStatus::Error ; "in_its_turn")]
fn a_stream_retry_ends_the_calls_of_the_turn(background: bool, expected: ToolStatus) {
    let mut panel = panel_with_outer(ChildCalls::Result);
    start_call(&mut panel, OUTER, "one");
    if background {
        panel.mark_backgrounded(OUTER);
    }
    panel.stream_reset();
    for id in [OUTER, "one"] {
        let call = panel.find_call(id).unwrap();
        assert_eq!(call.role.tool_status(), Some(expected), "{id}");
    }
}

/// A tool can note the size of the input when a call starts, and that of the
/// output comes after it.
#[test]
fn a_saved_call_has_its_notes_in_the_order_they_came() {
    const SIZE: &str = "2 lines";
    const NOTED: &str = "noted";
    const PLUGIN: &str = r#"makima.api.register_tool({
        name = "noted",
        description = "probe",
        schema = {
            type = "object",
            properties = { edits = { type = "array", items = { type = "string" } } },
        },
        start_annotation = "edits",
        handler = function() end,
    })"#;
    let registry = ToolRegistry::global();
    let host = PluginHost::new(BUNDLE, Arc::clone(registry)).unwrap();
    host.load_source(NOTED, PLUGIN).unwrap();
    let input = json!({ "edits": ["one", "two"] });
    let call = registry.get(NOTED).unwrap().try_parse(&input);
    let edits = call.unwrap().start_annotation();
    assert!(edits.is_some());
    let mut live = panel_with_tools(&[]);
    live.tool_start(ToolStartEvent {
        annotation: edits.clone(),
        ..start(OUTER, NOTED)
    });
    live.tool_done(ToolDoneEvent {
        annotation: Some(SIZE.into()),
        ..done(OUTER)
    });

    let mut saved = SavedCalls::default();
    saved.apply(OUTER, CallOp::Opened(CallStart::default()));
    let end = CallEnd {
        annotation: Some(SIZE.into()),
        ..CallEnd::of(done(OUTER).output)
    };
    saved.apply(OUTER, CallOp::Ended(end));
    // As the worker heads it.
    let mut headings = ToolHeadings::default();
    headings.extend(vec![ToolHeader {
        id: OUTER.into(),
        text: NOTED.into(),
        annotation: edits,
    }]);
    let rows = CallRows {
        headings: &headings,
        ..CallRows::finished(&saved)
    };
    let restored = rows.of_history(ToolUse {
        id: OUTER,
        tool: NOTED,
        input: &input,
        result: None,
    });
    assert_eq!(restored.annotation, live.messages[0].annotation);
}

/// Whether the events of a call or the record of a session built it, a row is
/// the same.
#[test_case(ChildCalls::Result ; "shown")]
#[test_case(ChildCalls::Steps ; "folded")]
fn live_and_saved_calls_look_the_same(children: ChildCalls) {
    let calls = [
        (OUTER, "passed", "out", false),
        (OUTER, "failed", "no such file", true),
        ("failed", "deep", "deep output", false),
    ];
    let mut live = panel_with_outer(children);
    let mut saved = SavedCalls::default();
    let open = |parent: Option<&str>, tool: &str, summary: &str| {
        CallOp::Opened(CallStart {
            parent: parent.map(str::to_owned),
            tool: tool.into(),
            summary: summary.into(),
            children: parent.is_none().then_some(children),
            ..CallStart::default()
        })
    };
    saved.apply(OUTER, open(None, OUTER_TOOL, OUTER_TOOL));
    for (parent, id, output, is_error) in calls {
        start_call(&mut live, parent, id);
        end_call(&mut live, id, output, is_error);
        saved.apply(id, open(Some(parent), BASH_TOOL_NAME, id));
        saved.apply(
            id,
            CallOp::Ended(CallEnd {
                is_error,
                ..CallEnd::of(ToolOutput::Plain(output.into()))
            }),
        );
    }
    end_call(&mut live, OUTER, OUTER_OUTPUT, false);
    let ended = CallEnd::of(ToolOutput::Plain(OUTER_OUTPUT.into()));
    saved.apply(OUTER, CallOp::Ended(ended));
    // Only a live call knows when it was made.
    live.messages[0].timestamp = None;
    live.redraw_call(OUTER);

    let mut restored = panel_with_tools(&[]);
    restored.load_messages(vec![CallRows::finished(&saved).of_history(ToolUse {
        id: OUTER,
        tool: OUTER_TOOL,
        input: &json!({}),
        result: Some((false, OUTER_OUTPUT)),
    })]);

    let same = |live: &mut MessagesPanel, restored: &mut MessagesPanel| {
        let live = render(live, VIEW.width, VIEW.height);
        let restored = render(restored, VIEW.width, VIEW.height);
        assert_eq!(live.backend().buffer(), restored.backend().buffer());
        buffer_text(&live)
    };
    same(&mut live, &mut restored);
    for panel in [&mut live, &mut restored] {
        panel.scroll_to_row(&call_row("deep"));
    }
    let opened = same(&mut live, &mut restored);
    assert!(opened.contains("deep output"), "{opened}");
}

/// A table laid out wider than its body wraps its right border onto the next
/// row. Draws the same call as the model's own and as the deepest row there is,
/// whose body is the narrowest.
#[test_case("task_wait" ; "report")]
#[test_case("task_send" ; "quoted_message")]
fn task_markdown_table_fits_at_every_depth(tool: &str) {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let source = BUNDLE.file("task", "init.lua").unwrap();
    let (cols, rows) = (VIEW.width, VIEW.height);
    host.load_source(
        "task",
        &format!(
            "makima.ui.terminal_size = function() return {{ cols = {cols}, rows = {rows} }} end\n{source}"
        ),
    )
    .unwrap();
    let table = format!("| a | b |\n|---|---|\n| {} | c |", "word ".repeat(40));
    let input = json!({ "task_id": "task", "message": table });
    let output = json!({ "status": "done", "result": { "text": table } }).to_string();
    let body = restored_body(&host, tool, input, &output, None);

    let mut parent = OUTER.to_owned();
    let mut panel = panel_with_tools(&[("own", BASH_TOOL_NAME)]);
    start_outer(&mut panel, ChildCalls::Result);
    for id in ["one", "two", "three"] {
        panel.tool_start(ToolStartEvent {
            call: under(&parent, id),
            children: Some(ChildCalls::Result),
            ..start(id, tool)
        });
        parent = id.to_owned();
    }
    for id in ["own", "three"] {
        panel.tool_snapshot(id, body.clone(), None);
        end_call(&mut panel, id, &output, false);
        panel.scroll_to_row(&call_row(id));
        let shown = screen(&mut panel);
        let border = shown.lines().find(|row| row.contains('╭')).expect(&shown);
        assert!(border.contains('╮'), "{shown}");
    }
}

/// The rows of a call past the last one that `u16` can count.
#[test]
fn nested_rows_open_and_copy_past_u16_rows() {
    let rows = vec!["row"; TALL_ROWS].join("\n");
    let mut panel = panel_with_tools(&[]);
    panel.push(DisplayMessage::new(DisplayRole::Error, rows));
    start_outer(&mut panel, ChildCalls::Steps);
    add_call(&mut panel, OUTER, "one", "first\nsecond");
    screen(&mut panel);
    assert!(panel.scroll_top() > u16::MAX.into());

    click_on(&mut panel, "1 call");
    screen(&mut panel);
    panel.enable_auto_scroll();
    click_on(&mut panel, "one");
    screen(&mut panel);
    panel.enable_auto_scroll();
    let shown = screen(&mut panel);
    let top = panel.scroll_top();
    let mut sel = Selection::start(
        row_of(&shown, "first"),
        0,
        VIEW,
        SelectionZone::Messages,
        top,
    );
    sel.update(row_of(&shown, "second"), VIEW.width - 1, top);
    let copied = panel.extract_selection_text(&sel, VIEW);
    assert_eq!(copied, "first\nsecond");
}
