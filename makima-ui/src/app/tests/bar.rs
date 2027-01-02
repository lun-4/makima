use super::*;
use crate::components::menu::MenuKind;
use crate::components::split_layout::MIN_CHAT_ROWS;
use makima_agent::SpanStyle;
use makima_agent::actor::{ConfigChange, ConfigPatch};
use makima_domain::ThinkingLevels;
use makima_lua::test_support::{BarWriterHandle, RequestProbe, bar_writer_pair, probed_port};
use makima_lua::{BarEntry, BarItem, BarRow, BarScope, BarSide, BarSpan, BarSpanKind};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::style::Modifier;
use test_case::test_case;

const FRAME_WIDTH: u16 = 100;
const FRAME_HEIGHT: u16 = 40;
const PLUGIN: &str = "bars";
const CLICKABLE: u32 = 7;
const PLAIN: u32 = 8;
const HIDDEN: u32 = 9;
const OTHER_SESSION: &str = "another-session";
const GLOBAL_TEXT: &str = "GLOBAL";
const ROOT_TEXT: &str = "ROOTONLY";
const TASK_TEXT: &str = "TASKONLY";
const SESSION_TEXT: &str = "MYSESSION";
const OTHER_SESSION_TEXT: &str = "ELSEWHERE";
const SUBAGENT_NAME: &str = "research";
/// Too short for the top bar to take a row.
const SHORT_HEIGHT: u16 = MIN_CHAT_ROWS;
/// Fills the bottom bar from edge to edge.
const FILL_WIDTH: usize = FRAME_WIDTH as usize;
const FILL_CELL: &str = "=";
const CURRENT_MARK: &str = "\u{2022}";
/// One column short of [`FILL_WIDTH`].
const SHY_WIDTH: u16 = FRAME_WIDTH - 1;
const SEPARATOR: &str = " > ";
/// The targets of [`segments`].
const FIRST_SEGMENT: ClickTarget = ClickTarget::BarSpan {
    handle: CLICKABLE,
    span: 0,
};
const LAST_SEGMENT: ClickTarget = ClickTarget::BarSpan {
    handle: CLICKABLE,
    span: 2,
};

fn span(text: &str) -> BarSpan {
    BarSpan {
        kind: BarSpanKind::Text(text.into()),
        style: SpanStyle::Default,
        bold: false,
        dim: false,
        id: None,
    }
}

pub(super) fn entry(handle: u32, content: &str, scope: BarScope) -> BarEntry {
    BarEntry {
        handle,
        plugin: PLUGIN.into(),
        id: content.into(),
        clickable: false,
        item: BarItem {
            bar: BarRow::Bottom,
            side: BarSide::Left,
            order: i64::from(handle),
            content: vec![span(content)],
            shorter: Vec::new(),
            priority: 0,
            truncate: None,
            min_width: 0,
            joined: false,
            pinned: false,
            over_tasks: false,
            scope,
            provider_scoped: false,
        },
    }
}

fn spinner(scope: BarScope) -> BarEntry {
    let mut entry = entry(PLAIN, "", scope);
    entry.item.content[0].kind = BarSpanKind::Spinner;
    entry
}

pub(super) fn show_bar(app: &mut App, items: Vec<BarEntry>) -> BarWriterHandle {
    let (writer, reader) = bar_writer_pair();
    writer.publish(items);
    app.bar_reader = reader;
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    writer
}

/// The plugins of the worker went with it, and cannot take an item away any more.
#[test]
fn nothing_turns_in_the_bars_of_a_tab_whose_worker_was_lost() {
    let mut app = app_without_splash();
    let items = vec![
        entry(CLICKABLE, GLOBAL_TEXT, BarScope::Global),
        spinner(BarScope::Global),
    ];
    let _writer = show_bar(&mut app, items);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    assert_eq!(owed_frame(&app), Cadence::SPINNER.paint());
    app.worker_lost();
    let _ = app.tick();
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    assert!(rendered(&mut app).contains(GLOBAL_TEXT));
    assert_eq!(owed_frame(&app), Cadence::IDLE.paint());
}

fn clickable(handle: u32, content: &str, scope: BarScope) -> BarEntry {
    BarEntry {
        clickable: true,
        ..entry(handle, content, scope)
    }
}

/// An app that reports bar clicks to the probe, showing {items}.
fn probed_bar_app(items: Vec<BarEntry>) -> (App, RequestProbe) {
    let (handle, probe) = probed_port();
    let mut app = build_app_with_handle(StateDir::from_path(env::temp_dir()), None, handle);
    bind_root(&mut app, parked_root());
    show_bar(&mut app, items);
    (app, probe)
}

/// A clickable global item on the top bar, so a menu hangs below it, far
/// from the bottom-left fallback, and a clickable item that is published but
/// hidden because it belongs to another session.
fn anchored_app() -> (App, RequestProbe) {
    let mut anchor = clickable(CLICKABLE, GLOBAL_TEXT, BarScope::Global);
    anchor.item.bar = BarRow::Top;
    let (mut app, probe) = probed_bar_app(vec![
        anchor,
        clickable(
            HIDDEN,
            OTHER_SESSION_TEXT,
            BarScope::Session(OTHER_SESSION.into()),
        ),
    ]);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    (app, probe)
}

fn menu_area(app: &mut App) -> Rect {
    render_app(app, FRAME_WIDTH, FRAME_HEIGHT);
    app.screen.menu.area().expect("the menu is drawn")
}

fn bottom_row(app: &mut App) -> String {
    rendered_rows(app, FRAME_WIDTH, FRAME_HEIGHT)
        .pop()
        .expect("the frame has rows")
}

fn render_buffer(app: &mut App) -> Buffer {
    let mut terminal = Terminal::new(TestBackend::new(FRAME_WIDTH, FRAME_HEIGHT)).unwrap();
    terminal.draw(|frame| app.view(frame)).unwrap();
    terminal.backend().buffer().clone()
}

fn underlined(buf: &Buffer, rect: Rect) -> bool {
    (rect.x..rect.right()).all(|x| buf[(x, rect.y)].modifier.contains(Modifier::UNDERLINED))
}

#[test]
fn bar_scope_follows_render_chat_and_focused_session() {
    let mut app = app_with_subagent();
    let root = app.chats[0].agent_id.expect("root chat has an agent");
    let task = app.chats[1].agent_id.expect("task chat has an agent");
    let session = app.state.id.to_string();
    show_bar(
        &mut app,
        vec![
            entry(1, GLOBAL_TEXT, BarScope::Global),
            entry(2, ROOT_TEXT, BarScope::Agent(root)),
            entry(3, TASK_TEXT, BarScope::Agent(task)),
            entry(4, SESSION_TEXT, BarScope::Session(session)),
            entry(
                5,
                OTHER_SESSION_TEXT,
                BarScope::Session(OTHER_SESSION.into()),
            ),
        ],
    );
    let shown = |row: &str| {
        [
            GLOBAL_TEXT,
            ROOT_TEXT,
            TASK_TEXT,
            SESSION_TEXT,
            OTHER_SESSION_TEXT,
        ]
        .into_iter()
        .filter(|text| row.contains(text))
        .collect::<Vec<_>>()
    };

    assert_eq!(
        shown(&bottom_row(&mut app)),
        [GLOBAL_TEXT, ROOT_TEXT, SESSION_TEXT]
    );

    app.open_tasks();
    app.task_picker
        .select_item_by(|entry| entry.name == SUBAGENT_NAME);
    assert_eq!(app.resolve_render_chat(), 1, "the picker previews the task");
    assert_eq!(
        shown(&bottom_row(&mut app)),
        [GLOBAL_TEXT, TASK_TEXT, SESSION_TEXT]
    );
}

#[test]
fn bar_item_click_dispatches_callback() {
    let (mut app, probe) = probed_bar_app(vec![
        clickable(CLICKABLE, GLOBAL_TEXT, BarScope::Global),
        entry(PLAIN, ROOT_TEXT, BarScope::Global),
    ]);

    click_target(&mut app, ClickTarget::BarItem(CLICKABLE));
    assert_eq!(probe.try_recv_bar_click(), Some((CLICKABLE, None)));
    assert_eq!(
        app.screen.pointer.hits.rect_of(ClickTarget::BarItem(PLAIN)),
        None
    );
}

/// A top bar item of two segments, `GLOBAL > ROOTONLY`, at the left edge.
fn segments(over_tasks: bool) -> BarEntry {
    let segment = |text: &str| BarSpan {
        id: Some(text.into()),
        ..span(text)
    };
    let mut entry = clickable(CLICKABLE, "", BarScope::Global);
    entry.item.bar = BarRow::Top;
    entry.item.over_tasks = over_tasks;
    entry.item.content = vec![segment(GLOBAL_TEXT), span(SEPARATOR), segment(ROOT_TEXT)];
    entry
}

/// How soon the app owes a frame. Its whole cadence also covers the command
/// matcher, which can still be running after a tick and owes none.
fn owed_frame(app: &App) -> Option<Duration> {
    app.cadence().paint()
}

fn click_top_row(app: &mut App, x: u16) {
    render_app(app, FRAME_WIDTH, FRAME_HEIGHT);
    for kind in [MouseEventKind::Down, MouseEventKind::Up] {
        app.update(mouse_event(kind(MouseButton::Left), x, 0));
    }
}

#[test_case(FIRST_SEGMENT, GLOBAL_TEXT ; "first")]
#[test_case(LAST_SEGMENT, ROOT_TEXT ; "last")]
fn segment_click_names_the_segment(target: ClickTarget, id: &str) {
    let (mut app, probe) = probed_bar_app(vec![segments(false)]);
    click_target(&mut app, target);
    assert_eq!(
        probe.try_recv_bar_click(),
        Some((CLICKABLE, Some(id.into())))
    );
}

/// A click goes to what the frame shows, though a newer snapshot has already
/// put another segment in its place.
#[test]
fn segment_click_goes_to_the_segment_drawn() {
    let (mut app, probe) = probed_bar_app(Vec::new());
    let writer = show_bar(&mut app, vec![segments(false)]);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    let mut replaced = segments(false);
    replaced.item.content[0].id = Some(TASK_TEXT.into());
    writer.publish(vec![replaced]);
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");

    for kind in [MouseEventKind::Down, MouseEventKind::Up] {
        app.update(mouse_event(kind(MouseButton::Left), 0, 0));
    }
    assert_eq!(
        probe.try_recv_bar_click(),
        Some((CLICKABLE, Some(GLOBAL_TEXT.into())))
    );
}

/// A frame drawn between the press and the release can renumber the
/// segments. The click counts only if the same one is still under the
/// pointer.
#[test_case(GLOBAL_TEXT, true ; "same_segment")]
#[test_case(TASK_TEXT, false ; "another_segment")]
fn segment_click_survives_a_redraw(released_on: &str, clicks: bool) {
    let (mut app, probe) = probed_bar_app(Vec::new());
    let writer = show_bar(&mut app, vec![segments(false)]);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 1, 0));

    let mut redrawn = segments(false);
    redrawn.item.content[0].id = Some(released_on.into());
    redrawn.item.content.insert(0, span(" "));
    writer.publish(vec![redrawn]);
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    app.update(mouse_event(MouseEventKind::Up(MouseButton::Left), 1, 0));

    let expected = clicks.then(|| (CLICKABLE, Some(released_on.to_owned())));
    assert_eq!(probe.try_recv_bar_click(), expected);
}

#[test]
fn over_tasks_item_stays_live_beside_the_switcher() {
    let (mut app, probe) = probed_bar_app(vec![segments(true)]);
    app.open_tasks();

    click_target(&mut app, LAST_SEGMENT);
    assert_eq!(
        probe.try_recv_bar_click(),
        Some((CLICKABLE, Some(ROOT_TEXT.into())))
    );
    click_top_row(&mut app, GLOBAL_TEXT.len() as u16);
    assert_eq!(probe.try_recv_bar_click(), None);
    assert!(
        app.task_picker.is_open(),
        "a press between the segments does not dismiss the switcher"
    );
}

#[test]
fn other_items_still_dismiss_the_switcher() {
    let (mut app, probe) = probed_bar_app(vec![segments(false)]);
    app.open_tasks();
    click_top_row(&mut app, 0);
    assert_eq!(probe.try_recv_bar_click(), None);
    assert!(!app.task_picker.is_open());
}

#[test]
fn switching_to_an_agent_settles_the_switcher() {
    let mut app = app_with_subagent();
    let root = app.chats[0].agent_id.expect("root chat has an agent");
    app.active_chat = 1;
    app.open_tasks();

    app.open_agent_chat(root);
    assert!(!app.task_picker.is_open());
    assert_eq!((app.resolve_render_chat(), app.active_chat), (0, 0));
}

#[test]
fn bar_item_hover_underlines() {
    let mut app = app_without_splash();
    show_bar(
        &mut app,
        vec![
            clickable(CLICKABLE, GLOBAL_TEXT, BarScope::Global),
            clickable(PLAIN, ROOT_TEXT, BarScope::Global),
        ],
    );
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    let hovered = app
        .screen
        .pointer
        .hits
        .rect_of(ClickTarget::BarItem(CLICKABLE))
        .unwrap();
    let plain = app
        .screen
        .pointer
        .hits
        .rect_of(ClickTarget::BarItem(PLAIN))
        .unwrap();
    assert!(!underlined(&render_buffer(&mut app), hovered));

    app.update(mouse_event(MouseEventKind::Moved, hovered.x, hovered.y));
    let buf = render_buffer(&mut app);
    assert!(underlined(&buf, hovered));
    assert!(!underlined(&buf, plain));
}

/// The top bar takes a row only once it has items, and then one row however
/// many subagents run.
#[test]
fn top_row_appears_with_top_items_and_stays_one_row() {
    let area = Rect::new(0, 0, FRAME_WIDTH, FRAME_HEIGHT);
    let mut app = app_with_subagent();
    assert_eq!(app.top_bar_rect(area).height, 0, "no top items, no row");

    let mut top = entry(PLAIN, GLOBAL_TEXT, BarScope::Global);
    top.item.bar = BarRow::Top;
    show_bar(&mut app, vec![top]);
    assert_eq!(app.top_bar_rect(area).height, 1);
    for i in 2..=6 {
        app.update(subagent_msg(
            AgentEvent::TextDelta { text: "x".into() },
            &format!("task{i}"),
            Some("name"),
        ));
    }
    assert_eq!(
        app.top_bar_rect(area).height,
        1,
        "the top bar stays one row"
    );
}

#[test]
fn spinner_claims_cadence_only_when_visible() {
    let mut app = app_without_splash();
    let root = app.chats[0].agent_id.expect("root chat has an agent");
    let writer = show_bar(
        &mut app,
        vec![spinner(BarScope::Agent(AgentId::generate()))],
    );
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    assert_eq!(
        owed_frame(&app),
        Cadence::IDLE.paint(),
        "another chat's spinner"
    );

    writer.publish(vec![spinner(BarScope::Agent(root))]);
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    assert_eq!(owed_frame(&app), Cadence::SPINNER.paint());

    let mut provider_scoped = spinner(BarScope::Global);
    provider_scoped.item.provider_scoped = true;
    writer.publish_stale(vec![provider_scoped.clone()]);
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    assert_eq!(
        owed_frame(&app),
        Cadence::IDLE.paint(),
        "a suppressed spinner"
    );
    writer.publish(vec![provider_scoped]);
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    assert_eq!(owed_frame(&app), Cadence::SPINNER.paint());
}

/// A spinner the frame leaves out, hidden by the fit or in a top bar
/// without a row, requests no frames.
#[test_case(BarRow::Bottom, FRAME_HEIGHT ; "hidden_by_fit")]
#[test_case(BarRow::Top, SHORT_HEIGHT ; "top_bar_without_row")]
fn hidden_spinner_requests_no_frames(bar: BarRow, height: u16) {
    let mut app = app_without_splash();
    let mut fill = entry(CLICKABLE, &FILL_CELL.repeat(FILL_WIDTH), BarScope::Global);
    fill.item.priority = 1;
    let mut spinner = spinner(BarScope::Global);
    spinner.item.bar = bar;
    show_bar(&mut app, vec![fill, spinner]);

    render_app(&mut app, FRAME_WIDTH, height);
    assert_eq!(
        app.screen.pointer.bar_item_rect(PLAIN),
        None,
        "the spinner is left out"
    );
    assert!(
        app.screen.pointer.bar_item_rect(CLICKABLE).is_some(),
        "the fill shows"
    );
    assert_eq!(owed_frame(&app), Cadence::IDLE.paint());
}

/// A spinner in the `shorter` contents turns while the bar shows them.
#[test_case(FRAME_WIDTH, Cadence::IDLE ; "content_fits")]
#[test_case(SHY_WIDTH, Cadence::SPINNER ; "shorter_shown")]
fn spinner_in_shorter_contents_turns_only_when_shown(width: u16, expected: Cadence) {
    let mut app = app_without_splash();
    let mut busy = entry(PLAIN, &FILL_CELL.repeat(FILL_WIDTH), BarScope::Global);
    busy.item.shorter = vec![spinner(BarScope::Global).item.content];
    show_bar(&mut app, vec![busy]);

    render_app(&mut app, width, FRAME_HEIGHT);
    assert_eq!(owed_frame(&app), expected.paint());
}

#[test]
fn idle_bar_requests_no_frames() {
    let mut app = app_without_splash();
    show_bar(&mut app, vec![entry(PLAIN, GLOBAL_TEXT, BarScope::Global)]);
    assert!(bottom_row(&mut app).contains(GLOBAL_TEXT));
    assert_eq!(owed_frame(&app), Cadence::IDLE.paint());
    assert_eq!(app.tick(), Dirty::NO, "{QUIET}");
}

#[test_case(BuiltinAction::ModeMenu, MenuKind::Mode ; "mode")]
#[test_case(BuiltinAction::ThinkingMenu, MenuKind::Thinking ; "thinking")]
#[test_case(BuiltinAction::PermissionMenu, MenuKind::Permission ; "permission")]
fn bar_action_opens_anchored_menu(action: BuiltinAction, kind: MenuKind) {
    let (mut app, _probe) = anchored_app();
    let anchor = app
        .screen
        .pointer
        .hits
        .rect_of(ClickTarget::BarItem(CLICKABLE))
        .unwrap();
    assert!(app.run_anchored_builtin(action, Some(CLICKABLE)).is_empty());
    assert_eq!(app.screen.menu.kind(), Some(kind));
    let area = menu_area(&mut app);
    assert_eq!(
        (area.x, area.y),
        (anchor.x, anchor.bottom()),
        "below the item"
    );
}

/// Names low and high, has no adaptive mode and cannot turn thinking off.
fn low_and_high() -> ThinkingLevels {
    let low = ThinkingConfig::Effort(Effort::Low);
    let high = ThinkingConfig::Effort(Effort::High);
    ThinkingLevels {
        off: ThinkingConfig::Adaptive,
        adaptive: high,
        minimal: low,
        low,
        medium: low,
        high,
        xhigh: high,
        max: high,
        max_budget: None,
    }
}

/// Takes low as a token count, and nothing else.
fn low_as_tokens() -> ThinkingLevels {
    ThinkingLevels {
        low: ThinkingConfig::Budget(6_400),
        max: ThinkingConfig::Budget(32_000),
        ..ThinkingLevels::default()
    }
}

/// The thinking menu of a root that holds {held} on a model with {levels},
/// and what the screen shows.
fn thinking_menu(levels: ThinkingLevels, held: ThinkingConfig) -> (App, String) {
    let mut model = test_model();
    model.thinking_levels = Some(levels);
    let mut app = app_without_splash();
    commit_root_model(&mut app, model);
    commit_config(
        &root_actor(&app),
        ConfigChange::Patch(ConfigPatch {
            thinking: Some(held),
            ..Default::default()
        }),
    );
    app.hear_until_now();
    app.run_anchored_builtin(BuiltinAction::ThinkingMenu, None);
    let screen = rendered_rows(&mut app, FRAME_WIDTH, FRAME_HEIGHT).join("\n");
    (app, screen)
}

fn chosen_thinking(actions: &[Action]) -> Option<ThinkingConfig> {
    match actions {
        [Action::SelectModel { selection, .. }] => selection.settings.thinking,
        _ => None,
    }
}

#[test_case(low_and_high(), ThinkingConfig::Effort(Effort::High), "high" ; "a_level_of_the_model")]
#[test_case(low_and_high(), ThinkingConfig::Effort(Effort::Max), "max (sent as high)" ; "a_level_the_model_lacks")]
#[test_case(low_and_high(), ThinkingConfig::Off, "off (sent as adaptive)" ; "off_on_a_model_that_must_think")]
#[test_case(low_as_tokens(), ThinkingConfig::Effort(Effort::Low), "low (6400 tokens)" ; "a_level_sent_as_tokens")]
#[test_case(low_as_tokens(), ThinkingConfig::Budget(8_192), "8192" ; "a_token_budget")]
fn enter_on_an_untouched_thinking_menu_keeps_the_setting(
    levels: ThinkingLevels,
    held: ThinkingConfig,
    label: &str,
) {
    let (mut app, screen) = thinking_menu(levels, held);
    assert!(
        screen.contains(&format!("{CURRENT_MARK} {label}")),
        "{screen}"
    );
    assert!(!screen.contains("medium"), "{screen}");
    let actions = app.update(Msg::Key(key(KeyCode::Enter)));
    assert_eq!(chosen_thinking(&actions), Some(held), "{screen}");
}

#[test]
fn a_thinking_menu_row_sets_the_level_it_names() {
    let held = ThinkingConfig::Effort(Effort::Max);
    let (mut app, screen) = thinking_menu(low_and_high(), held);
    let actions = click_target(&mut app, ClickTarget::MenuRow(1));
    assert_eq!(
        chosen_thinking(&actions),
        Some(ThinkingConfig::Effort(Effort::High)),
        "{screen}"
    );
}

#[test_case(BuiltinAction::ModeMenu ; "mode")]
#[test_case(BuiltinAction::ThinkingMenu ; "thinking")]
#[test_case(BuiltinAction::PermissionMenu ; "permission")]
fn second_press_on_anchor_closes_menu(action: BuiltinAction) {
    let (mut app, probe) = anchored_app();
    app.run_anchored_builtin(action, Some(CLICKABLE));
    click_target(&mut app, ClickTarget::BarItem(CLICKABLE));
    assert!(!app.screen.menu.is_open());
    assert_eq!(probe.try_recv_bar_click(), None, "the press only closes");

    click_target(&mut app, ClickTarget::BarItem(CLICKABLE));
    assert_eq!(probe.try_recv_bar_click(), Some((CLICKABLE, None)));
}

#[test_case(None ; "no_anchor")]
#[test_case(Some(HIDDEN) ; "anchor_off_screen")]
fn missing_anchor_falls_back(anchor: Option<u32>) {
    let (mut app, _probe) = anchored_app();
    app.run_anchored_builtin(BuiltinAction::ModeMenu, anchor);
    assert_eq!(app.screen.menu.kind(), Some(MenuKind::Mode));
    let area = menu_area(&mut app);
    assert_eq!(
        (area.x, area.bottom()),
        (0, FRAME_HEIGHT - 1),
        "bottom left, above the bottom bar row"
    );
}

#[test]
fn anchor_on_non_clickable_item_opens_at_item() {
    let mut anchor = entry(PLAIN, GLOBAL_TEXT, BarScope::Global);
    anchor.item.bar = BarRow::Top;
    let (mut app, _probe) = probed_bar_app(vec![anchor]);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    assert_eq!(
        app.screen.pointer.hits.rect_of(ClickTarget::BarItem(PLAIN)),
        None,
        "the item takes no clicks"
    );
    let item = app
        .screen
        .pointer
        .bar_item_rect(PLAIN)
        .expect("the item is placed");

    app.run_anchored_builtin(BuiltinAction::ModeMenu, Some(PLAIN));
    let area = menu_area(&mut app);
    assert_eq!((area.x, area.y), (item.x, item.bottom()), "below the item");
}

#[test]
fn resume_auto_scroll_action() {
    let (mut app, _probe) = anchored_app();
    app.update(Msg::Key(kb::SCROLL_TOP.to_key_event()));
    assert!(!app.chats[0].auto_scroll());
    assert!(
        app.run_anchored_builtin(BuiltinAction::ResumeAutoScroll, Some(CLICKABLE))
            .is_empty()
    );
    assert!(app.chats[0].auto_scroll());
}

#[test]
fn tasks_action_opens_picker() {
    let (mut app, _probe) = anchored_app();
    app.run_anchored_builtin(BuiltinAction::Tasks, Some(CLICKABLE));
    assert!(app.task_picker.is_open());
}
