use super::*;
use makima_agent::SpanStyle;
use makima_lua::test_support::{BarWriterHandle, bar_writer_pair, probed_event_handle};
use makima_lua::{BarEntry, BarItem, BarRow, BarScope, BarSide, BarSpan, BarSpanKind};
use ratatui::buffer::Buffer;
use ratatui::style::Modifier;

const FRAME_WIDTH: u16 = 100;
const FRAME_HEIGHT: u16 = 40;
const PLUGIN: &str = "bars";
const CLICKABLE: u32 = 7;
const PLAIN: u32 = 8;
const OTHER_SESSION: &str = "another-session";
const GLOBAL_TEXT: &str = "GLOBAL";
const ROOT_TEXT: &str = "ROOTONLY";
const TASK_TEXT: &str = "TASKONLY";
const SESSION_TEXT: &str = "MYSESSION";
const OTHER_SESSION_TEXT: &str = "ELSEWHERE";
const SUBAGENT_NAME: &str = "research";

fn entry(handle: u32, content: &str, scope: BarScope) -> BarEntry {
    BarEntry {
        handle,
        plugin: PLUGIN.into(),
        id: content.into(),
        clickable: false,
        item: BarItem {
            bar: BarRow::Bottom,
            side: BarSide::Left,
            order: i64::from(handle),
            content: vec![BarSpan {
                kind: BarSpanKind::Text(content.into()),
                style: SpanStyle::Default,
            }],
            priority: 0,
            truncate: None,
            min_width: 0,
            pinned: false,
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

fn show_bar(app: &mut App, items: Vec<BarEntry>) -> BarWriterHandle {
    let (writer, reader) = bar_writer_pair();
    writer.publish(items);
    app.bar_reader = reader;
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    writer
}

fn bottom_row(app: &mut App) -> String {
    rendered_rows(app, FRAME_WIDTH, FRAME_HEIGHT)
        .pop()
        .expect("the frame has rows")
}

fn render_buffer(app: &mut App) -> Buffer {
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(
        FRAME_WIDTH,
        FRAME_HEIGHT,
    ))
    .unwrap();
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
    let session = app.state.projection.id.to_string();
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
    let (handle, probe) = probed_event_handle();
    let mut app = build_app_with_handle(StateDir::from_path(env::temp_dir()), None, handle);
    bind_root(&mut app, parked_root());
    let mut clickable = entry(CLICKABLE, GLOBAL_TEXT, BarScope::Global);
    clickable.clickable = true;
    show_bar(
        &mut app,
        vec![clickable, entry(PLAIN, ROOT_TEXT, BarScope::Global)],
    );

    click_target(&mut app, ClickTarget::BarItem(CLICKABLE));
    assert_eq!(probe.try_recv_bar_click(), Some(CLICKABLE));
    assert_eq!(app.hits.rect_of(ClickTarget::BarItem(PLAIN)), None);
}

#[test]
fn bar_item_hover_underlines() {
    let mut app = app_without_splash();
    let mut clickable = entry(CLICKABLE, GLOBAL_TEXT, BarScope::Global);
    clickable.clickable = true;
    let mut other = entry(PLAIN, ROOT_TEXT, BarScope::Global);
    other.clickable = true;
    show_bar(&mut app, vec![clickable, other]);
    render_app(&mut app, FRAME_WIDTH, FRAME_HEIGHT);
    let hovered = app.hits.rect_of(ClickTarget::BarItem(CLICKABLE)).unwrap();
    let plain = app.hits.rect_of(ClickTarget::BarItem(PLAIN)).unwrap();
    assert!(!underlined(&render_buffer(&mut app), hovered));

    app.update(mouse_event(MouseEventKind::Moved, hovered.x, hovered.y));
    let buf = render_buffer(&mut app);
    assert!(underlined(&buf, hovered));
    assert!(!underlined(&buf, plain));
}

#[test]
fn spinner_claims_cadence_only_when_visible() {
    let mut app = app_without_splash();
    let root = app.chats[0].agent_id.expect("root chat has an agent");
    let writer = show_bar(
        &mut app,
        vec![spinner(BarScope::Agent(AgentId::generate()))],
    );
    assert_eq!(app.cadence(), Cadence::IDLE, "another chat's spinner");

    writer.publish(vec![spinner(BarScope::Agent(root))]);
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    assert_eq!(app.cadence(), Cadence::SPINNER);

    let mut provider_scoped = spinner(BarScope::Global);
    provider_scoped.item.provider_scoped = true;
    writer.publish(vec![provider_scoped]);
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    app.suppress_provider_items.store(true, Ordering::Release);
    assert_eq!(app.cadence(), Cadence::IDLE, "a suppressed spinner");
    app.suppress_provider_items.store(false, Ordering::Release);
    assert_eq!(app.cadence(), Cadence::SPINNER);
}

#[test]
fn idle_bar_requests_no_frames() {
    let mut app = app_without_splash();
    show_bar(&mut app, vec![entry(PLAIN, GLOBAL_TEXT, BarScope::Global)]);
    assert!(bottom_row(&mut app).contains(GLOBAL_TEXT));
    assert_eq!(app.cadence(), Cadence::IDLE);
    assert_eq!(app.tick(), Dirty::NO, "{QUIET}");
}
