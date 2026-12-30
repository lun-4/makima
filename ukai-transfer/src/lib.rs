//! Copies a project folder from one machine to another over any byte stream.
//!
//! The sender lists what git would keep, streams it as tar and zstd, and commits only if the
//! repository held still. The receiver unpacks next to the final place and moves the folder there
//! once it has the commit.

mod files;
mod folders;
mod frames;
mod receive;
mod send;

pub use self::{
    files::{BORROWED, BORROWS, CUT_OFF, INSIDE_REPOSITORY, NO_GIT, Plan, WORKTREE, is_worktree},
    folders::{clean, incoming_folder, leaving_folder, remove},
    receive::{Incoming, ReceiveError},
    send::{KEPT_CHANGING, SendError, Source, refuse},
};
