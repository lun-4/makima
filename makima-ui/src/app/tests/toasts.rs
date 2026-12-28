use super::bar::{entry, show_bar};
use super::*;
use crate::components::toasts::{
    BORDERS, CLOSE_MARK, CUT_MARK, MAX_BODY_ROWS, MIN_WIDTH, NARROW_MARGIN,
};
use crate::theme;
use makima_agent::SnapshotLine;
use makima_lua::test_support::{RequestProbe, ToastWriterHandle, probed_port, toast_writer_pair};
use makima_lua::{BarRow, BarScope, NoticeLevel, ToastEntry, ToastEvent, ToastScope, ToastSpec};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::{Buffer, Cell};
use ratatui::style::{Modifier, Style};
use ratatui::symbols::border::ROUNDED;
use test_case::test_case;

const FRAME_WIDTH: u16 = 100;
const NARROW_FRAME_WIDTH: u16 = 40;
const FRAME_HEIGHT: u16 = 40;
const TOP_BAR_ITEM: u32 = 1;
const BOTTOM_BAR_ITEM: u32 = 2;
const TOP_BAR_TEXT: &str = "TOPBAR";
const BOTTOM_BAR_TEXT: &str = "BOTTOMBAR";
const OLDER: u32 = 1;
const NEWER: u32 = 2;
const OTHER: u32 = 3;
const OLDER_BODY: &str = "first notice";
const NEWER_BODY: &str = "second notice";
const SHORT_BODY: &str = "ok";
const FITTING_BODY: &str = "a notice that fits in one row";
const TITLE: &str = "Build";
const OTHER_SESSION: &str = "another-session";
const WORD: &str = "word ";
const WIDE_WORD: &str = "日本語 ";
const UNBROKEN: &str = "x";
const LONG_REPEAT: usize = 200;
const CROWD: u32 = 30;
const TRANSCRIPT: &str = "transcript row\n";
const TRANSCRIPT_ROWS: usize = 60;
const DRAG_SPAN: u16 = 3;

fn toast(id: u32, body: &str) -> ToastEntry {
    ToastEntry {
        id,
        epoch: 0,
        spec: ToastSpec {
            level: NoticeLevel::Info,
            title: None,
            body: SnapshotLine::plain(body.into()),
            timeout: None,
            dismissible: true,
            scope: ToastScope::Global,
        },
    }
}

fn scoped(id: u32, session: &str) -> ToastEntry {
    let mut entry = toast(id, SHORT_BODY);
    entry.spec.scope = ToastScope::Session(session.into());
    entry
}

fn show_toasts(app: &mut App, entries: Vec<ToastEntry>) -> ToastWriterHandle {
    let (writer, reader) = toast_writer_pair();
    writer.publish(entries);
    app.toast_reader = reader;
    assert_eq!(app.tick(), Dirty::YES);
    writer
}

fn probed_app() -> (App, RequestProbe) {
    let (handle, probe) = probed_port();
    let mut app = build_app_with_handle(StateDir::from_path(env::temp_dir()), None, handle);
    bind_root(&mut app, parked_root());
    (app, probe)
}

fn render_buffer(app: &mut App, width: u16) -> Buffer {
    let mut terminal = Terminal::new(TestBackend::new(width, FRAME_HEIGHT)).unwrap();
    terminal.draw(|frame| app.view(frame)).unwrap();
    terminal.backend().buffer().clone()
}

fn toast_rect(app: &App, id: u32) -> Rect {
    app.screen
        .pointer
        .hits
        .rect_of(ClickTarget::Toast(id))
        .expect("toast is drawn")
}

/// The text between the side borders on {row} of {rect}.
fn inner_text(buf: &Buffer, rect: Rect, row: u16) -> String {
    (rect.x + 1..rect.right() - 1)
        .map(|x| buf[(x, row)].symbol())
        .collect()
}

fn assert_styled(cell: &Cell, style: Style) {
    if let Some(fg) = style.fg {
        assert_eq!(cell.fg, fg);
    }
    assert!(cell.modifier.contains(style.add_modifier));
}

/// Toasts hang below the top bar row and stop above the bottom one, or use
/// the whole frame when there are no bars.
#[test_case(true ; "between_the_bars")]
#[test_case(false ; "without_bars")]
fn toasts_stack_top_right_newest_first(bars: bool) {
    let mut app = app_without_splash();
    let bar_rows = u16::from(bars);
    if bars {
        let mut top = entry(TOP_BAR_ITEM, TOP_BAR_TEXT, BarScope::Global);
        top.item.bar = BarRow::Top;
        let bottom = entry(BOTTOM_BAR_ITEM, BOTTOM_BAR_TEXT, BarScope::Global);
        show_bar(&mut app, vec![top, bottom]);
    }
    let writer = show_toasts(
        &mut app,
        vec![toast(OLDER, OLDER_BODY), toast(NEWER, NEWER_BODY)],
    );
    let buf = render_buffer(&mut app, FRAME_WIDTH);
    let newer = toast_rect(&app, NEWER);
    let older = toast_rect(&app, OLDER);
    assert_eq!(newer.y, bar_rows);
    assert_eq!(older.y, newer.bottom());
    assert_eq!((newer.right(), older.right()), (FRAME_WIDTH, FRAME_WIDTH));
    assert!(inner_text(&buf, newer, newer.y + 1).contains(NEWER_BODY));
    assert!(inner_text(&buf, older, older.y + 1).contains(OLDER_BODY));

    writer.publish((1..=CROWD).map(|id| toast(id, SHORT_BODY)).collect());
    assert_eq!(app.tick(), Dirty::YES);
    render_buffer(&mut app, FRAME_WIDTH);
    let shown: Vec<u32> = app.screen.pointer.hits.toasts().collect();
    assert!(shown.len() < CROWD as usize);
    assert_eq!(shown[0], CROWD, "the newest stays on top");
    let lowest = toast_rect(&app, *shown.last().unwrap());
    assert!(lowest.bottom() <= FRAME_HEIGHT - bar_rows);
}

#[test_case(WORD, LONG_REPEAT, MAX_BODY_ROWS, true ; "ascii_cut")]
#[test_case(WIDE_WORD, LONG_REPEAT, MAX_BODY_ROWS, true ; "wide_cut")]
#[test_case(SHORT_BODY, 1, 1, false ; "fits")]
fn toast_wraps_to_five_lines_with_ellipsis(unit: &str, repeat: usize, rows: usize, cut: bool) {
    let mut app = app_without_splash();
    show_toasts(&mut app, vec![toast(NEWER, &unit.repeat(repeat))]);
    let buf = render_buffer(&mut app, FRAME_WIDTH);
    let rect = toast_rect(&app, NEWER);
    assert_eq!(usize::from(rect.height - BORDERS), rows);
    let last = inner_text(&buf, rect, rect.bottom() - 2);
    assert_eq!(last.trim_end().ends_with(CUT_MARK), cut, "{last:?}");
    let first = inner_text(&buf, rect, rect.y + 1);
    assert!(!first.trim_end().ends_with(CUT_MARK) || rows == 1);
}

#[test_case(FRAME_WIDTH, SHORT_BODY, MIN_WIDTH ; "short_body_gets_the_minimum")]
#[test_case(FRAME_WIDTH, FITTING_BODY, FITTING_BODY.len() as u16 + BORDERS ; "fits_its_text")]
#[test_case(FRAME_WIDTH, &UNBROKEN.repeat(LONG_REPEAT), FRAME_WIDTH / 2 ; "capped_at_half_the_frame")]
#[test_case(NARROW_FRAME_WIDTH, SHORT_BODY, NARROW_FRAME_WIDTH - NARROW_MARGIN ; "narrow_frame_spans_it")]
fn toast_width_caps_and_narrow_fallback(frame_width: u16, body: &str, width: u16) {
    let mut app = app_without_splash();
    show_toasts(&mut app, vec![toast(NEWER, body)]);
    render_buffer(&mut app, frame_width);
    let rect = toast_rect(&app, NEWER);
    assert_eq!(rect.width, width);
    assert_eq!(rect.right(), frame_width);
}

#[test_case(NoticeLevel::Info, "status_dim", true ; "info")]
#[test_case(NoticeLevel::Warn, "warning", true ; "warn")]
#[test_case(NoticeLevel::Error, "error", false ; "error_not_dismissible")]
fn toast_level_styles_and_close_button(level: NoticeLevel, style_name: &str, dismissible: bool) {
    let _guard = theme::theme_test_guard();
    let mut app = app_without_splash();
    let mut entry = toast(NEWER, SHORT_BODY);
    entry.spec.level = level;
    entry.spec.title = Some(TITLE.into());
    entry.spec.dismissible = dismissible;
    show_toasts(&mut app, vec![entry]);
    let buf = render_buffer(&mut app, FRAME_WIDTH);
    let rect = toast_rect(&app, NEWER);
    let style = theme::style_by_name(style_name);
    assert_styled(&buf[(rect.x, rect.y)], style);
    let title: String = (rect.x..rect.right())
        .map(|x| buf[(x, rect.y)].symbol())
        .collect();
    let title_x = rect.x + u16::try_from(title.find(TITLE).unwrap()).unwrap();
    assert_styled(&buf[(title_x, rect.y)], style);
    let corner = &buf[(rect.right() - 1, rect.y)];
    let close = app
        .screen
        .pointer
        .hits
        .rect_of(ClickTarget::ToastClose(NEWER));
    if dismissible {
        assert_eq!(corner.symbol(), CLOSE_MARK);
        assert_styled(corner, style);
        assert_eq!(close, Some(Rect::new(rect.right() - 1, rect.y, 1, 1)));
    } else {
        assert_eq!(corner.symbol(), ROUNDED.top_right);
        assert_eq!(close, None);
    }
}

#[test]
fn toast_close_with_modal_open_keeps_modal() {
    let (mut app, probe) = probed_app();
    app.help_modal.toggle();
    show_toasts(&mut app, vec![toast(NEWER, NEWER_BODY)]);
    click_target(&mut app, ClickTarget::ToastClose(NEWER));
    assert_eq!(
        probe.try_recv_toast_event(),
        Some((NEWER, ToastEvent::Dismissed))
    );
    assert!(app.help_modal.is_open());
}

#[test]
fn toast_close_with_menu_open_keeps_menu() {
    let (mut app, probe) = probed_app();
    show_toasts(&mut app, vec![toast(NEWER, NEWER_BODY)]);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    app.run_builtin(BuiltinAction::PermissionMenu);
    assert!(app.screen.menu.is_open());
    click_target(&mut app, ClickTarget::ToastClose(NEWER));
    assert_eq!(
        probe.try_recv_toast_event(),
        Some((NEWER, ToastEvent::Dismissed))
    );
    assert!(app.screen.menu.is_open());
}

#[test]
fn toast_body_press_starts_no_selection() {
    let (mut app, probe) = probed_app();
    app.main_chat()
        .push_user_message(TRANSCRIPT.repeat(TRANSCRIPT_ROWS));
    show_toasts(&mut app, vec![toast(NEWER, NEWER_BODY)]);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    let (x, y) = hit_center(&app, ClickTarget::Toast(NEWER));
    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), x, y));
    assert!(app.screen.pointer.selection.is_none());
    let (to_x, to_y) = (x - DRAG_SPAN, y + DRAG_SPAN);
    app.update(mouse_event(
        MouseEventKind::Drag(MouseButton::Left),
        to_x,
        to_y,
    ));
    assert!(app.screen.pointer.selection.is_none());
    let actions = app.update(mouse_event(
        MouseEventKind::Up(MouseButton::Left),
        to_x,
        to_y,
    ));
    assert!(actions.is_empty());
    assert!(app.screen.pointer.selection.is_none());
    assert!(app.screen.pointer.pressed.is_none());
    assert_eq!(probe.try_recv_toast_event(), None);
}

/// A narrow toast under a wide one leaves the transcript beside it
/// selectable.
#[test]
fn press_beside_a_narrower_toast_selects_messages() {
    let mut app = app_without_splash();
    app.main_chat()
        .push_user_message(TRANSCRIPT.repeat(TRANSCRIPT_ROWS));
    show_toasts(
        &mut app,
        vec![toast(OLDER, SHORT_BODY), toast(NEWER, FITTING_BODY)],
    );
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    let (wide, narrow) = (toast_rect(&app, NEWER), toast_rect(&app, OLDER));
    let (x, y) = (narrow.x - 1, narrow.y + 1);
    assert!(x >= wide.x, "the press lands under the wide toast's span");
    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), x, y));
    app.update(mouse_event(
        MouseEventKind::Drag(MouseButton::Left),
        x - DRAG_SPAN,
        y,
    ));
    let state = app
        .screen
        .pointer
        .selection
        .as_ref()
        .expect("selection started");
    assert_eq!(state.sel().zone, SelectionZone::Messages);
}

#[test]
fn selection_highlight_skips_toasts() {
    let mut app = app_without_splash();
    app.main_chat()
        .push_user_message(TRANSCRIPT.repeat(TRANSCRIPT_ROWS));
    show_toasts(&mut app, vec![toast(NEWER, NEWER_BODY)]);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    let rect = toast_rect(&app, NEWER);
    let messages = app
        .screen
        .pointer
        .zones
        .find(SelectionZone::Messages)
        .unwrap()
        .area;
    app.update(mouse_event(
        MouseEventKind::Down(MouseButton::Left),
        messages.x,
        rect.y,
    ));
    app.update(mouse_event(
        MouseEventKind::Drag(MouseButton::Left),
        messages.right() - 1,
        rect.bottom(),
    ));
    assert!(app.screen.pointer.selection.is_some());
    let buf = render_buffer(&mut app, FRAME_WIDTH);
    let highlighted = |x: u16, y: u16| buf[(x, y)].modifier.contains(Modifier::REVERSED);
    assert!(highlighted(messages.x, rect.y + 1));
    for y in rect.y..rect.bottom() {
        for x in rect.x..rect.right() {
            assert!(!highlighted(x, y), "highlight at ({x}, {y})");
        }
    }
}

#[test]
fn toasts_filtered_by_focused_session() {
    let mut app = app_without_splash();
    let session = app.state.projection.id.to_string();
    show_toasts(
        &mut app,
        vec![
            toast(OLDER, SHORT_BODY),
            scoped(NEWER, &session),
            scoped(OTHER, OTHER_SESSION),
        ],
    );
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    let shown: Vec<u32> = app.shown_toasts().map(|entry| entry.id).collect();
    assert_eq!(shown, [NEWER, OLDER]);
}

#[test]
fn close_button_sends_dismissed() {
    let (mut app, probe) = probed_app();
    show_toasts(&mut app, vec![toast(NEWER, NEWER_BODY)]);
    click_target(&mut app, ClickTarget::Toast(NEWER));
    assert_eq!(probe.try_recv_toast_event(), None);
    click_target(&mut app, ClickTarget::ToastClose(NEWER));
    assert_eq!(
        probe.try_recv_toast_event(),
        Some((NEWER, ToastEvent::Dismissed))
    );
    assert_eq!(probe.try_recv_toast_event(), None);
}

#[test]
fn hover_recomputed_after_render() {
    let mut app = app_without_splash();
    let writer = show_toasts(&mut app, vec![toast(OLDER, OLDER_BODY)]);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    let (x, y) = hit_center(&app, ClickTarget::Toast(OLDER));
    app.update(mouse_event(MouseEventKind::Moved, x, y));
    assert_eq!(app.screen.pointer.hovered_toast(), Some(OLDER));

    writer.publish(vec![toast(OLDER, OLDER_BODY), toast(NEWER, NEWER_BODY)]);
    assert_eq!(app.tick(), Dirty::YES);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    assert_eq!(app.screen.pointer.hovered_toast(), Some(NEWER));

    writer.publish(Vec::new());
    assert_eq!(app.tick(), Dirty::YES);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    assert_eq!(app.screen.pointer.hovered_toast(), None);
}

#[test]
fn focus_lost_clears_hover_and_pointer() {
    let mut app = app_without_splash();
    show_toasts(&mut app, vec![toast(NEWER, NEWER_BODY)]);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    let (x, y) = hit_center(&app, ClickTarget::Toast(NEWER));
    app.update(mouse_event(MouseEventKind::Moved, x, y));
    assert_eq!(app.screen.pointer.hovered_toast(), Some(NEWER));

    assert_eq!(app.screen.pointer.forget(), Dirty::YES);
    assert_eq!(app.screen.pointer.hovered_toast(), None);
    assert_eq!(app.screen.pointer.at, None);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    assert_eq!(app.screen.pointer.hovered_toast(), None);
}

/// The worker of another tab says it to everybody. It hears of the end, under
/// the id that it knows, and what every worker says is there once.
#[test]
fn a_global_toast_of_another_tab_shows_here_and_ends_there() {
    let (mut app, own) = probed_app();
    let (port, theirs) = probed_port();
    let _writer = show_toasts(&mut app, vec![toast(NEWER, "everybody says so")]);
    let other = |id: u32, text: &str| OtherToast {
        tab: "another".to_owned(),
        entry: Arc::new(toast(id, text)),
        port: port.clone(),
    };
    let others = || {
        vec![
            other(OLDER, "the build failed"),
            other(9, "everybody says so"),
        ]
    };
    assert_eq!(app.share_toasts(others()), Dirty::YES);
    assert_eq!(app.share_toasts(others()), Dirty::NO);
    let _ = render_buffer(&mut app, FRAME_WIDTH);
    let shown: Vec<_> = app.shown_toasts().map(|entry| entry.id).collect();
    let foreign = shown.iter().find(|id| **id != NEWER).copied().unwrap();
    assert_eq!(shown.len(), 2);
    app.toast_event(foreign, ToastEvent::Dismissed);
    let dismissed = |id: u32| Some((id, ToastEvent::Dismissed));
    assert_eq!(theirs.try_recv_toast_event(), dismissed(OLDER));
    assert_eq!(own.try_recv_toast_event(), None);
    app.toast_event(NEWER, ToastEvent::Dismissed);
    assert_eq!(theirs.try_recv_toast_event(), dismissed(9));
    assert_eq!(own.try_recv_toast_event(), dismissed(NEWER));
}
