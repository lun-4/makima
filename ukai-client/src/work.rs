//! What the question before a copy is removed says of what only the copy has. Removing goes on
//! whatever it says.

use std::fmt::Display;

use ukai_protocol::WORK_NOT_KNOWN;

/// Why {why} the machine with the copy cannot say.
pub fn work_not_known(why: impl Display) -> String {
    format!("{WORK_NOT_KNOWN}: {why}.")
}

/// The answer to [`ukai_protocol::ask::LookAtCopy`], or why there is none, as from a daemon too old
/// to know it.
pub fn work_in_copy(looked: Result<String, impl Display>) -> String {
    looked.unwrap_or_else(work_not_known)
}
