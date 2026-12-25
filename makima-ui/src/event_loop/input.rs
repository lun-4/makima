use std::time::{Duration, Instant};

use crossterm::event::{
    Event, KeyCode, KeyEventKind, MouseButton, MouseEvent as CtMouseEvent, MouseEventKind,
};
use makima_domain::id::MakimaId;

use crate::app::{App, Msg};

use crate::terminal;

use super::EventLoop;

/// How long a tab and its chat must have been in front before an Enter answers
/// a question there. An Enter before that was likely a second press of the one
/// that switched.
pub(super) const ENTER_PAUSE: Duration = Duration::from_millis(500);

pub(super) fn assign_session_focus(outgoing: &mut App, focused: &mut usize, next: usize) {
    if *focused != next {
        let dirty = outgoing.cancel_middle_scroll();
        outgoing.pending_dirty |= dirty;
        *focused = next;
    }
}

pub(super) fn prepare_terminal_handoff<'a>(
    apps: impl IntoIterator<Item = &'a mut App>,
    terminal_focused: &mut bool,
) {
    for app in apps {
        let dirty = app.cancel_middle_scroll();
        app.pending_dirty |= dirty;
    }
    *terminal_focused = false;
}

#[cfg(not(windows))]
pub(super) fn terminal_focus_event(event: &Event) -> Option<bool> {
    match event {
        Event::FocusGained => Some(true),
        Event::FocusLost => Some(false),
        _ => None,
    }
}

#[cfg(windows)]
pub(super) fn terminal_focus_event(_event: &Event) -> Option<bool> {
    None
}

#[cfg(not(windows))]
pub(super) fn terminal_input_proves_focus(event: &Event) -> bool {
    match event {
        Event::Key(key) => key.kind == KeyEventKind::Press,
        Event::Paste(_) | Event::Mouse(_) => true,
        _ => false,
    }
}

#[cfg(windows)]
pub(super) fn terminal_input_proves_focus(_event: &Event) -> bool {
    false
}

pub(super) fn route_terminal_lifecycle(app: &mut App, event: &Event) {
    if matches!(event, Event::FocusLost | Event::Resize(..)) {
        let dirty = app.cancel_middle_scroll();
        app.pending_dirty |= dirty;
    }
    if matches!(event, Event::FocusLost) {
        let dirty = app.forget_pointer();
        app.pending_dirty |= dirty;
    }
}

pub(super) fn scroll_delta(kind: MouseEventKind, lines: u32) -> i32 {
    if kind == MouseEventKind::ScrollUp {
        lines as i32
    } else {
        -(lines as i32)
    }
}

impl EventLoop<'_> {
    /// Handles one input event plus any leftover produced while coalescing
    /// bursts of scroll/drag events.
    pub(super) fn handle_input(&mut self, raw: Event) {
        let mut pending = Some(raw);
        while let Some(ev) = pending.take() {
            self.sync_orchestration();
            let (msg, leftover) = self.translate(ev);
            if let Some(msg) = msg
                && !self.ignores_early_enter(&msg)
            {
                let actions = self.sessions[self.focused].update(msg);
                self.dispatch(self.focused, actions);
                if self.sessions[self.focused].app.take_pending_bell() {
                    terminal::ring_bell();
                }
            }
            pending = leftover;
        }
    }

    fn front_chat(&self) -> (MakimaId, usize) {
        let runtime = &self.sessions[self.focused];
        (runtime.id(), runtime.app.active_chat)
    }

    /// Called after each frame, which is the one place that every way to
    /// another tab or chat leads to. A slow first frame does not use up the
    /// pause this way.
    pub(super) fn note_drawn_chat(&mut self) {
        let front = self.front_chat();
        if self.drawn_chat.is_none_or(|(drawn, _)| drawn != front) {
            self.drawn_chat = Some((front, Instant::now()));
        }
    }

    /// Whether {msg} is an Enter for a question less than [`ENTER_PAUSE`] after
    /// a switch to another tab or chat. Such an Enter starts the pause again, or the
    /// repeats of a held key would answer as soon as it is over. A key whose
    /// first repeat comes later than that looks like a new press.
    fn ignores_early_enter(&mut self, msg: &Msg) -> bool {
        let is_enter = matches!(
            msg,
            Msg::Key(key) if key.code == KeyCode::Enter && key.modifiers.is_empty()
        );
        if !is_enter || !self.focused_app().question_has_keys() {
            return false;
        }
        let front = self.front_chat();
        let ignored = self
            .drawn_chat
            .is_none_or(|(drawn, since)| drawn != front || since.elapsed() < ENTER_PAUSE);
        if ignored {
            self.drawn_chat = None;
        }
        ignored
    }

    pub(super) fn translate(&mut self, raw: Event) -> (Option<Msg>, Option<Event>) {
        route_terminal_lifecycle(self.focused_app(), &raw);
        let supports_focus_reporting = self
            .notifier
            .as_ref()
            .is_some_and(terminal::TerminalNotifier::supports_focus_reporting);
        if let Some(focused) = terminal_focus_event(&raw) {
            if supports_focus_reporting {
                self.terminal_focused = focused;
                crate::theme::set_cursor_focused(focused);
            }
            return (None, None);
        }
        if supports_focus_reporting && terminal_input_proves_focus(&raw) {
            self.terminal_focused = true;
        }
        match raw {
            Event::Key(key) if key.kind == KeyEventKind::Press => (Some(Msg::Key(key)), None),
            Event::Key(_) => (None, None),
            Event::Paste(text) => (Some(Msg::Paste(text)), None),
            Event::Mouse(mouse) => self.translate_mouse(mouse),
            _ => (None, None),
        }
    }

    pub(super) fn translate_mouse(&mut self, mouse: CtMouseEvent) -> (Option<Msg>, Option<Event>) {
        match mouse.kind {
            MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                let scroll_lines = self.focused_app().ui_config.mouse_scroll_lines;
                let (msg, leftover) = self.aggregate_scroll(mouse, scroll_lines);
                (Some(msg), leftover)
            }
            MouseEventKind::Drag(MouseButton::Left) => {
                let (drag, leftover) = self.coalesce_drag(mouse);
                (Some(Msg::Mouse(drag)), leftover)
            }
            _ => (Some(Msg::Mouse(mouse)), None),
        }
    }

    /// Sums queued scroll events into one delta; the first non-scroll event
    /// drained along the way is returned so it isn't lost.
    pub(super) fn aggregate_scroll(
        &self,
        first: CtMouseEvent,
        scroll_lines: u32,
    ) -> (Msg, Option<Event>) {
        let mut delta = scroll_delta(first.kind, scroll_lines);
        let mut leftover = None;
        while let Ok(next) = self.input.receiver().try_recv() {
            match next {
                Event::Mouse(m)
                    if matches!(
                        m.kind,
                        MouseEventKind::ScrollUp | MouseEventKind::ScrollDown
                    ) =>
                {
                    delta += scroll_delta(m.kind, scroll_lines);
                }
                other => {
                    leftover = Some(other);
                    break;
                }
            }
        }
        (
            Msg::Scroll {
                column: first.column,
                row: first.row,
                delta,
            },
            leftover,
        )
    }

    /// Keeps only the newest queued drag position; the first non-drag event
    /// drained along the way is returned so it isn't lost.
    pub(super) fn coalesce_drag(&self, mut latest: CtMouseEvent) -> (CtMouseEvent, Option<Event>) {
        let mut leftover = None;
        while let Ok(next) = self.input.receiver().try_recv() {
            match next {
                Event::Mouse(m) if matches!(m.kind, MouseEventKind::Drag(MouseButton::Left)) => {
                    latest = m;
                }
                other => {
                    leftover = Some(other);
                    break;
                }
            }
        }
        (latest, leftover)
    }
}
