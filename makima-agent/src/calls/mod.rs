//! A tool call's life outside the turn: its cancel scope and move to the
//! background, the child processes it must not outlive, and the session mailbox
//! for what plugins tell the main agent.

mod call_scope;
mod child_guard;
mod gate;
mod mailbox;

pub use call_scope::{CallGuard, CallHome, CallScope, MoveError, MovedBy};
pub use child_guard::ChildGuard;
pub(crate) use gate::ToolPass;
pub use gate::{ToolGate, ToolHold};
pub use mailbox::{MailboxError, PreparedSessionMailbox, SessionMailbox};
