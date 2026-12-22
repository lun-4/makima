//! A tool call's life outside the turn: its cancel scope and move to the
//! background, the child processes it must not outlive, and the session mailbox
//! for what plugins tell the main agent.

mod call_ids;
mod call_scope;
mod child_guard;
mod mailbox;

pub(crate) use call_ids::{CallIdSource, CallIds, uses_call_id};
pub use call_scope::{CallGuard, CallHome, CallOrigin, CallScope, MoveError, MovedBy};
pub use child_guard::ChildGuard;
pub use mailbox::{MailboxError, PreparedSessionMailbox, SessionMailbox};
