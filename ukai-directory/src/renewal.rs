//! What becomes of a directory from before entries were signed with a prefix.

use ed25519_dalek::SigningKey;

use crate::{
    directory::Directory,
    entry::{Body, Copy, Entry, EntryError, Key, NodeId, Project, SignedEntry},
};

/// What a node keeps of an old directory: its projects and its own copies. Whom it trusted has to
/// enroll again, as nobody can check any more what the others signed.
#[derive(Debug, Default)]
pub struct Renewal {
    /// Written anew by the node, with the stamps that they had: of machines that do this one after the
    /// other, the one that knew the latest still has the last word.
    pub entries: Vec<SignedEntry>,
    /// Folders of this machine that ukai made, by the word of this machine.
    pub made_folders: Vec<String>,
    /// Who was trusted, besides the node itself.
    pub others: Vec<NodeId>,
}

/// `None` when none of the `stored` entries is an old one.
pub fn renew(stored: &[SignedEntry], author: &SigningKey) -> Result<Option<Renewal>, EntryError> {
    let owner = NodeId::of(author);
    let mut directory = Directory::new(owner);
    let mut is_old = false;
    for signed in stored {
        if let Ok(entry) = signed.verify_old() {
            is_old = true;
            directory.hold(entry, signed.clone());
        }
    }
    if !is_old {
        return Ok(None);
    }
    directory.settle();
    let mut renewal = Renewal {
        others: directory.trusted().filter(|node| *node != owner).collect(),
        ..Renewal::default()
    };
    for entry in directory.counting() {
        let is_own = match &entry.key {
            Key::Project { .. } => true,
            Key::Copy { machine, .. } => *machine == owner,
            Key::Node { .. } | Key::Revocation { .. } | Key::Anchor { .. } => false,
        };
        if !is_own {
            continue;
        }
        let made = made_folder(entry, owner).filter(|_| entry.author == owner);
        renewal.made_folders.extend(made.map(str::to_owned));
        let entry = Entry {
            author: owner,
            ..entry.clone()
        };
        renewal.entries.push(SignedEntry::sign(&entry, author)?);
    }
    Ok(Some(renewal))
}

fn made_folder(entry: &Entry, owner: NodeId) -> Option<&str> {
    match &entry.body {
        Body::Copy(Copy {
            path,
            created_by_ukai: true,
            ..
        }) => Some(path),
        Body::Project(Project {
            primary,
            primary_created_by_ukai: true,
            ..
        }) if primary.machine == owner => Some(&primary.path),
        _ => None,
    }
}
