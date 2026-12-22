use makima_lua::SessionEnd;
use tracing::{error, warn};

use crate::app::Notice;
use crate::components::ExitRequest;

use super::SessionRuntime;

pub(super) const LOCK_LOST_MSG: &str =
    "Session lock lost to another process; stopping without saving";
pub(super) const SESSION_DELETED_MSG: &str =
    "Session was deleted in another makima; stopping without saving";
pub(super) const LOCK_LOST_ERR: &str = "session lock was lost; replacement is disabled";

impl SessionRuntime {
    /// Leaves once the worker stopped the session: nothing of it is saved any
    /// more. True when that is news.
    pub(super) fn follow_end(&mut self) -> bool {
        if self.lock_lost {
            return false;
        }
        let state = self.handles.events.state();
        let Some(end) = &state.ended else {
            return false;
        };
        let notice = match end {
            SessionEnd::LockLost => LOCK_LOST_MSG,
            SessionEnd::Deleted => SESSION_DELETED_MSG,
            SessionEnd::Failed { message } => message,
        };
        self.lock_lost = true;
        self.end_plan_approval();
        self.app.notify(Notice::error(notice));
        self.app.exit_request = ExitRequest::Error;
        warn!(id = %self.id(), ?end, "the session stopped; leaving without saving");
        true
    }

    /// Tells the user once the tab's worker is gone. The worker draws notices,
    /// so this goes to the transcript. True when it is news.
    pub(super) fn follow_worker(&mut self) -> bool {
        if self.worker_lost {
            return false;
        }
        let Some(reason) = self.ctx.worker.lost(&self.app.lua_event_handle) else {
            return false;
        };
        error!(id = %self.id(), reason, "the session worker is gone");
        self.worker_lost = true;
        self.pending_approval = None;
        self.notifications.reset();
        self.app.worker_lost(&reason);
        if self.app.exit_on_done {
            self.app.exit_request = ExitRequest::Error;
        }
        true
    }
}
