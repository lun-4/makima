//! Tool calls, whoever makes them: their life from the first event to their
//! outcome, their move to the background, and the child processes they must not
//! outlive. Also the session mailbox for what plugins tell the main agent.

mod call_feed;
mod call_ids;
mod call_saver;
mod call_scope;
mod child_guard;
mod gate;
mod mailbox;
mod running;
mod saved_end;

pub use call_feed::{Answers, CallFeed, CallRef, CallStatus, CallView};
pub(crate) use call_feed::{StartedCall, pending};
pub(crate) use call_ids::{CallIdSource, CallIds, uses_call_id};
pub use call_saver::CallSaver;
pub(crate) use call_scope::CALL_CANCELLED;
pub use call_scope::{
    CallGuard, CallHome, CallOrigin, CallScope, CallSpec, ModelCall, MoveError, MovedBy,
};
pub use child_guard::ChildGuard;
pub(crate) use gate::ToolPass;
pub use gate::{ToolGate, ToolHold};
pub use mailbox::{MailboxError, PreparedSessionMailbox, SessionMailbox};
pub use running::{RunningCall, RunningCalls};
pub use saved_end::{INTERRUPTED_TEXT, NOT_SAVED_TEXT, saved_end};
