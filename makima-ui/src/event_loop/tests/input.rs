use super::*;
#[cfg(not(windows))]
use crate::event_loop::input::{terminal_focus_event, terminal_input_proves_focus};
#[cfg(not(windows))]
use crossterm::event::KeyEventKind;
use test_case::test_case;

const MIDDLE_SCROLL_STEP: Duration = Duration::from_millis(100);

const MIDDLE_SCROLL_CADENCE: Duration = Duration::from_millis(25);

const MIDDLE_SCROLL_START: u32 = 60;

const MIDDLE_SCROLL_LINES: u32 = 12;

const MIDDLE_SCROLL_WIDTH: u16 = 80;

const MIDDLE_SCROLL_HEIGHT: u16 = 60;

fn middle_scroll_app() -> App {
    let mut app = crate::app::tests::test_app();
    app.main_chat()
        .push_user_message("transcript row\n".repeat(200));
    let mut terminal =
        Terminal::new(TestBackend::new(MIDDLE_SCROLL_WIDTH, MIDDLE_SCROLL_HEIGHT)).unwrap();
    terminal.draw(|frame| app.view(frame)).unwrap();
    app.set_scroll_top(MIDDLE_SCROLL_START);
    app
}

fn activate_middle_scroll(app: &mut App) -> Instant {
    let area = app
        .screen
        .pointer
        .zones
        .find(SelectionZone::Messages)
        .unwrap()
        .area;
    let anchor = area.bottom() - 2;
    for (kind, row) in [
        (MouseEventKind::Down(MouseButton::Middle), anchor),
        (MouseEventKind::Up(MouseButton::Middle), anchor),
        (MouseEventKind::Moved, area.y),
    ] {
        app.update(Msg::Mouse(CtMouseEvent {
            kind,
            column: area.x + 2,
            row,
            modifiers: KeyModifiers::NONE,
        }));
    }
    assert_eq!(app.cadence().frame(), Some(MIDDLE_SCROLL_CADENCE));
    Instant::now()
}

#[test_case(Event::FocusLost ; "focus_loss")]
#[test_case(Event::Resize(MIDDLE_SCROLL_WIDTH, MIDDLE_SCROLL_HEIGHT) ; "resize")]
fn middle_scroll_lifecycle_routing(event: Event) {
    let mut outgoing = middle_scroll_app();
    let now = activate_middle_scroll(&mut outgoing);
    route_terminal_lifecycle(&mut outgoing, &event);
    route_terminal_lifecycle(&mut outgoing, &Event::FocusGained);
    let _ = tick_session(&mut outgoing, true, now + MIDDLE_SCROLL_STEP);
    assert_eq!(outgoing.main_chat().scroll_top(), MIDDLE_SCROLL_START);
    assert_eq!(outgoing.screen.pointer.cancel_middle(), Dirty::NO);

    let now = activate_middle_scroll(&mut outgoing);
    let mut focused = 0;
    assign_session_focus(&mut outgoing, &mut focused, 0);
    assert_eq!(outgoing.cadence().frame(), Some(MIDDLE_SCROLL_CADENCE));
    assign_session_focus(&mut outgoing, &mut focused, 1);
    assert_eq!(focused, 1);
    let mut incoming = middle_scroll_app();
    assign_session_focus(&mut incoming, &mut focused, 0);
    let _ = tick_session(&mut outgoing, true, now + MIDDLE_SCROLL_STEP);
    assert_eq!(outgoing.main_chat().scroll_top(), MIDDLE_SCROLL_START);
    assert_eq!(outgoing.screen.pointer.cancel_middle(), Dirty::NO);

    let now = activate_middle_scroll(&mut outgoing);
    activate_middle_scroll(&mut incoming);
    let mut terminal_focused = true;
    prepare_terminal_handoff([&mut outgoing, &mut incoming], &mut terminal_focused);
    assert!(!terminal_focused);
    for app in [&mut outgoing, &mut incoming] {
        route_terminal_lifecycle(app, &Event::FocusGained);
        let _ = tick_session(app, true, now + MIDDLE_SCROLL_STEP);
        assert_eq!(app.main_chat().scroll_top(), MIDDLE_SCROLL_START);
        assert_eq!(app.screen.pointer.cancel_middle(), Dirty::NO);
    }
}

#[test]
fn middle_scroll_cadence_and_focus() {
    let mut focused = middle_scroll_app();
    let mut background = middle_scroll_app();
    let baseline = focused.cadence();
    assert_ne!(baseline.frame(), Some(MIDDLE_SCROLL_CADENCE));
    activate_middle_scroll(&mut focused);
    let now = activate_middle_scroll(&mut background);
    let next = now + MIDDLE_SCROLL_STEP;
    let (dirty, _) = tick_session(&mut focused, true, next);
    let _ = tick_session(&mut background, false, next);
    assert_eq!(dirty, Dirty::YES);
    assert_eq!(
        focused.main_chat().scroll_top(),
        MIDDLE_SCROLL_START - MIDDLE_SCROLL_LINES
    );
    assert_eq!(background.main_chat().scroll_top(), MIDDLE_SCROLL_START);
    let _ = tick_session(&mut focused, true, next);
    assert_eq!(
        focused.main_chat().scroll_top(),
        MIDDLE_SCROLL_START - MIDDLE_SCROLL_LINES
    );
    let _ = tick_session(&mut focused, true, next + MIDDLE_SCROLL_STEP);
    assert_eq!(
        focused.main_chat().scroll_top(),
        MIDDLE_SCROLL_START - 2 * MIDDLE_SCROLL_LINES
    );
    route_terminal_lifecycle(&mut focused, &Event::FocusLost);
    assert_eq!(focused.cadence(), baseline);
    let _ = tick_session(&mut focused, true, next + 2 * MIDDLE_SCROLL_STEP);
    assert_eq!(
        focused.main_chat().scroll_top(),
        MIDDLE_SCROLL_START - 2 * MIDDLE_SCROLL_LINES
    );
}

#[cfg(not(windows))]
#[test]
fn focus_events_map_to_terminal_focus_state() {
    assert_eq!(terminal_focus_event(&Event::FocusGained), Some(true));
    assert_eq!(terminal_focus_event(&Event::FocusLost), Some(false));
    assert_eq!(terminal_focus_event(&Event::Resize(80, 24)), None);
}

#[cfg(not(windows))]
#[test]
fn interactive_input_proves_terminal_focus() {
    let release = crossterm::event::KeyEvent {
        code: crossterm::event::KeyCode::Enter,
        modifiers: crossterm::event::KeyModifiers::NONE,
        kind: KeyEventKind::Release,
        state: crossterm::event::KeyEventState::NONE,
    };

    assert!(terminal_input_proves_focus(&Event::Key(
        crate::components::key(crossterm::event::KeyCode::Enter)
    )));
    assert!(terminal_input_proves_focus(&Event::Paste("text".into())));
    assert!(!terminal_input_proves_focus(&Event::Key(release)));
    assert!(!terminal_input_proves_focus(&Event::Resize(80, 24)));
}
