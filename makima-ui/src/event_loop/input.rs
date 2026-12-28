use crossterm::event::{
    Event, KeyEventKind, KeyModifiers, MouseButton, MouseEvent as CtMouseEvent, MouseEventKind,
};

use crate::app::{App, Msg};

use crate::terminal;

use super::EventLoop;

pub(super) fn assign_session_focus(outgoing: &mut App, focused: &mut usize, next: usize) {
    if *focused != next {
        let dirty = outgoing.screen.pointer.cancel_middle();
        outgoing.pending_dirty |= dirty;
        outgoing.hide_splash();
        *focused = next;
    }
}

pub(super) fn prepare_terminal_handoff<'a>(
    apps: impl IntoIterator<Item = &'a mut App>,
    terminal_focused: &mut bool,
) {
    for app in apps {
        let dirty = app.screen.pointer.cancel_middle();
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
        let dirty = app.screen.pointer.cancel_middle();
        app.pending_dirty |= dirty;
    }
    if matches!(event, Event::FocusLost) {
        let dirty = app.screen.pointer.forget();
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

fn is_sideways(mouse: &CtMouseEvent) -> bool {
    mouse.modifiers.contains(KeyModifiers::SHIFT)
}

impl EventLoop<'_> {
    /// Handles one input event plus any leftover produced while coalescing
    /// bursts of scroll/drag events.
    pub(super) fn handle_input(&mut self, raw: Event) {
        let mut pending = Some(raw);
        while let Some(ev) = pending.take() {
            self.sync_plan_forms();
            self.sync_front();
            let (msg, leftover) = self.translate(ev);
            if let Some(msg) = msg {
                let typed_in = self.focused;
                let generation = self.sessions[typed_in].generation;
                let actions = self.sessions[typed_in].update(msg);
                self.dispatch(typed_in, actions);
                // The next key is for what the user sees after this one.
                if let Some(idx) = self.runtime_position(generation)
                    && self.sessions[idx].app.has_heard()
                {
                    self.go_on(idx);
                }
                if self.sessions[self.focused].app.take_pending_bell() {
                    terminal::ring_bell();
                }
            }
            pending = leftover;
        }
    }

    /// Tells each tab whether it is on screen.
    pub(super) fn sync_front(&mut self) {
        for (index, runtime) in self.sessions.iter_mut().enumerate() {
            runtime.app.set_behind(index != self.focused);
        }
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
            // Few devices scroll sideways themselves.
            MouseEventKind::ScrollUp | MouseEventKind::ScrollDown if is_sideways(&mouse) => {
                let kind = match mouse.kind {
                    MouseEventKind::ScrollUp => MouseEventKind::ScrollLeft,
                    _ => MouseEventKind::ScrollRight,
                };
                (Some(Msg::Mouse(CtMouseEvent { kind, ..mouse })), None)
            }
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
                    ) && !is_sideways(&m) =>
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
