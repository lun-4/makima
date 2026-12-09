//! A tool call's life outside the turn: its cancel scope and move to the
//! background, the session mailbox its result lands in, and the child
//! processes it must not outlive.

mod call_scope;
mod child_guard;
mod mailbox;

pub use call_scope::{CallGuard, CallHome, CallScope, MoveError, MovedBy};
pub use child_guard::ChildGuard;
pub use mailbox::{
    BackgroundCallInfo, BackgroundMoveError, MailboxError, PreparedSessionMailbox, SessionMailbox,
};
