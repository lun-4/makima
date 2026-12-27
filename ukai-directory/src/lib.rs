//! What every ukai node knows about the others: nodes, projects, copies and revocations.
//!
//! Entries are signed by the node that wrote them. A directory keeps the newest entry of every
//! author for every key and works out which one counts when it is read, so any two directories
//! that saw the same entries agree, whatever the order.

mod clock;
mod directory;
mod entry;
mod renewal;
mod revocation;

pub use self::{
    clock::Stamp,
    directory::{Choices, Digest, Directory, Impact},
    entry::{Body, Copy, Entry, EntryError, Key, Location, Node, NodeId, Project, SignedEntry},
    renewal::{Renewal, renew},
};
