use makima_lua::SessionEnd;
use tracing::{error, warn};

use crate::app::{Notice, Phase};
use crate::components::ExitRequest;

use super::{SessionRuntime, SessionStatus};

pub(super) const LOCK_LOST_MSG: &str =
    "Session lock lost to another process; stopping without saving";
pub(super) const SESSION_DELETED_MSG: &str =
    "Session was deleted in another makima; stopping without saving";

impl SessionRuntime {
    /// Leaves once the worker stopped the session: nothing of it is saved any
    /// more. True when that is news.
    pub(super) fn follow_end(&mut self) -> bool {
        if self.app.phase == Phase::Ended {
            return false;
        }
        let state = self.handles.events.state();
        let Some(end) = &state.ended else {
            return false;
        };
        let notice = match end {
            SessionEnd::LockLost => LOCK_LOST_MSG,
            SessionEnd::Deleted => SESSION_DELETED_MSG,
        };
        self.app.phase = Phase::Ended;
        self.end_plan_approval();
        self.app.notify(Notice::error(notice));
        self.app.exit_request = ExitRequest::Error;
        warn!(id = %self.id(), ?end, "the session stopped; leaving without saving");
        true
    }

    /// Tells the user once the tab's worker is gone. The worker draws notices,
    /// so this goes to the transcript. True when it is news.
    pub(super) fn follow_worker(&mut self) -> bool {
        if matches!(self.app.phase, Phase::WorkerLost { .. }) {
            return false;
        }
        if !self.ctx.worker.is_gone(&self.app.lua_event_handle) {
            return false;
        }
        self.ctx.worker.state().is_lost = true;
        self.pending_approval = None;
        match SessionStatus::of(&self.app) {
            SessionStatus::Idle => self.notifications.reset(),
            SessionStatus::Working | SessionStatus::NeedsInput => self.notifications.fail(),
        }
        // It did not finish, which a change to idle would say.
        self.last_status = SessionStatus::Idle;
        // The client is on its way out, and the user knows why.
        if self.app.phase == Phase::Ended {
            return false;
        }
        error!(id = %self.id(), "the session worker is gone");
        self.app.worker_lost();
        if self.app.exit_on_done {
            self.app.exit_request = ExitRequest::Error;
        }
        true
    }
}
