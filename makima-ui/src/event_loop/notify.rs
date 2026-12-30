use std::mem;

use makima_agent::{AgentEvent, Envelope};
use makima_lua::session_snapshot::{STATUS_IDLE, STATUS_NEEDS_INPUT, STATUS_WORKING};
use makima_providers::Message;
use serde_json::json;
use tracing::warn;

use crate::app::{App, Notification, turn_response};
use crate::components::Status;

use super::EventLoop;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SessionStatus {
    Working,
    NeedsInput,
    Idle,
}

pub(super) enum PendingCompletion {
    WaitingForQueueDrain(Notification),
    Due(Notification),
}

#[derive(Default)]
pub(super) struct RunNotificationState {
    pub(super) response_candidate: Option<String>,
    pub(super) pending_completion: Option<PendingCompletion>,
    pub(super) last_attention: Option<Notification>,
}

impl RunNotificationState {
    pub(super) fn reset(&mut self) {
        *self = Self::default();
    }

    /// The run is over with an error.
    pub(super) fn fail(&mut self) {
        *self = Self {
            pending_completion: Some(PendingCompletion::Due(Notification::error_completion())),
            ..Self::default()
        };
    }

    pub(super) fn on_queue_item_consumed(&mut self) {
        self.response_candidate = None;
        self.pending_completion = None;
    }

    pub(super) fn on_turn_complete(&mut self, message: &Message) {
        self.response_candidate = turn_response(message);
    }

    pub(super) fn on_done(&mut self, event: &AgentEvent) {
        let notification = match event {
            AgentEvent::TurnOutcome(makima_agent::TurnOutcome::Completed { .. })
            | AgentEvent::TurnOutcome(makima_agent::TurnOutcome::Cancelled { .. }) => {
                Notification::TurnComplete {
                    response: self.response_candidate.take(),
                }
            }
            AgentEvent::TurnOutcome(makima_agent::TurnOutcome::Failed { .. })
            | AgentEvent::ControlError { .. } => {
                self.response_candidate = None;
                Notification::error_completion()
            }
            _ => return,
        };
        self.pending_completion = Some(PendingCompletion::WaitingForQueueDrain(notification));
    }

    pub(super) fn on_drain(&mut self) {
        self.pending_completion = match self.pending_completion.take() {
            Some(PendingCompletion::WaitingForQueueDrain(notification)) => {
                Some(PendingCompletion::Due(notification))
            }
            pending => pending,
        };
    }

    pub(super) fn on_manual_exit(&mut self) {
        self.pending_completion = None;
    }

    /// True between `Done`/`Error` and the run's `QueueSettled`. An exit must
    /// not fire in that window: a queued follow-up may still start a new run.
    pub(super) fn waiting_for_drain(&self) -> bool {
        matches!(
            self.pending_completion,
            Some(PendingCompletion::WaitingForQueueDrain(_))
        )
    }

    pub(super) fn reconcile(
        &mut self,
        attention: Option<Notification>,
        status: SessionStatus,
        queue_empty: bool,
        terminal_focused: bool,
    ) -> Option<Notification> {
        let settled = attention.is_none() && status == SessionStatus::Idle && queue_empty;
        let prompt = (attention != self.last_attention)
            .then(|| attention.clone())
            .flatten();
        self.last_attention = attention;

        // A due completion is decided on its first reconcile: fire if the
        // session settled, otherwise drop it for good.
        let completion = match self.pending_completion.take() {
            Some(PendingCompletion::Due(notification)) => settled.then_some(notification),
            waiting => {
                self.pending_completion = waiting;
                None
            }
        };
        (!terminal_focused).then(|| prompt.or(completion)).flatten()
    }
}

impl SessionStatus {
    /// What the user is told. An agent that waits in a plugin window of a tab
    /// in the background waits for a user who cannot see it.
    pub(super) fn shown(app: &App, focused: bool) -> Self {
        if !focused && app.plugin_window_awaited() {
            Self::NeedsInput
        } else {
            Self::of(app)
        }
    }

    pub(super) fn of(app: &App) -> Self {
        if app.awaiting_input() {
            Self::NeedsInput
        } else if app.status == Status::Streaming {
            Self::Working
        } else {
            Self::Idle
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Working => STATUS_WORKING,
            Self::NeedsInput => STATUS_NEEDS_INPUT,
            Self::Idle => STATUS_IDLE,
        }
    }
}

pub(super) fn is_current_top_level(current_run_id: u64, envelope: &Envelope) -> bool {
    envelope.presentation() == Some(current_run_id) && envelope.subagent.is_none()
}

pub(super) fn select_notification(
    selected: Option<Notification>,
    candidate: Option<Notification>,
) -> Option<Notification> {
    match (selected, candidate) {
        (Some(current), Some(candidate)) if candidate.is_urgent() && !current.is_urgent() => {
            Some(candidate)
        }
        (selected @ Some(_), _) => selected,
        (None, candidate) => candidate,
    }
}

impl EventLoop<'_> {
    pub(super) fn emit_status_changes(&mut self) {
        // One worker alone hears of it, or a plugin would act on it once per tab.
        let handle = self.sessions[self.focused].app.lua_event_handle.clone();
        for (i, rt) in self.sessions.iter_mut().enumerate() {
            let status = SessionStatus::shown(&rt.app, i == self.focused);
            if status == rt.last_status {
                continue;
            }
            let previous = mem::replace(&mut rt.last_status, status);
            handle.fire_autocmd(
                "SessionStatusChanged",
                json!({
                    "session_id": rt.id(),
                    "title": rt.app.title(),
                    "status": status.as_str(),
                    "previous": previous.as_str(),
                    "focused": i == self.focused,
                }),
            );
        }
    }

    pub(super) fn emit_notifications(&mut self) {
        let Some(notifier) = &self.notifier else {
            return;
        };
        let mut selected = None;
        for rt in &mut self.sessions {
            let queue_empty = rt.queue_is_empty();
            let candidate = rt.notifications.reconcile(
                rt.app.attention(),
                SessionStatus::of(&rt.app),
                queue_empty,
                self.terminal_focused,
            );
            selected = select_notification(selected, candidate);
        }
        if let Some(notification) = selected
            && let Err(error) = notifier.notify(&notification.message())
        {
            warn!(notifier = ?notifier.notifier(), %error, "terminal notifications disabled after write failure");
            self.notifier = None;
        }
    }

    pub(super) fn emit_focus_change(&mut self) {
        let id = self.sessions[self.focused].id();
        if self.last_focused == Some(id) {
            return;
        }
        let mut data = json!({ "session_id": id });
        if let Some(previous) = self.last_focused {
            data["previous_session_id"] = json!(previous.to_string());
        }
        self.last_focused = Some(id);
        self.sessions[self.focused]
            .app
            .lua_event_handle
            .fire_autocmd("SessionFocusChanged", data);
    }
}
