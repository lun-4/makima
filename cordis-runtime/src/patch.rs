//! Changes a user makes to the default composition.

use thiserror::Error;

use crate::{
    composition::{Body, Entry, PATH_SEPARATOR},
    narrowing::Layer,
};

/// Entries are addressed by path, as in `sandboxing/audit-log`.
#[derive(Clone, Debug, PartialEq)]
pub enum Patch<P, C> {
    Enable(String),
    Disable(String),
    Configure {
        entry: String,
        config: C,
    },
    /// Runs another package in place of an entry, which stays as its fallback.
    Replace {
        entry: String,
        package: P,
        config: C,
    },
    Narrow {
        entry: String,
        contract: String,
        layer: Layer,
    },
    Insert(Entry<P, C>),
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PatchError {
    #[error("no entry '{0}' in the composition")]
    UnknownEntry(String),
    #[error("'{0}' is a group, which has no package or config of its own")]
    NotAPlugin(String),
}

pub fn apply<P, C>(
    mut entries: Vec<Entry<P, C>>,
    patches: Vec<Patch<P, C>>,
) -> Result<Vec<Entry<P, C>>, PatchError> {
    for patch in patches {
        match patch {
            Patch::Enable(path) => find(&mut entries, &path)?.disabled = false,
            Patch::Disable(path) => find(&mut entries, &path)?.disabled = true,
            Patch::Configure { entry, config: new } => {
                let Body::Plugin { config, .. } = &mut find(&mut entries, &entry)?.body else {
                    return Err(PatchError::NotAPlugin(entry));
                };
                *config = new;
            }
            Patch::Replace {
                entry,
                package,
                config,
            } => {
                let found = find(&mut entries, &entry)?;
                let replacement = Body::Plugin {
                    package,
                    config,
                    fallback: None,
                };
                match std::mem::replace(&mut found.body, replacement) {
                    Body::Plugin {
                        package,
                        config,
                        fallback: displaced,
                    } => {
                        if let Body::Plugin { fallback, .. } = &mut found.body {
                            *fallback = displaced.or(Some((package, config)));
                        }
                    }
                    Body::Group { .. } | Body::Include { .. } => {
                        return Err(PatchError::NotAPlugin(entry));
                    }
                }
            }
            Patch::Narrow {
                entry,
                contract,
                layer,
            } => {
                // Beside what the entry says itself: a limit never takes another one away.
                let narrow = &mut find(&mut entries, &entry)?.narrow;
                narrow.entry(contract).or_default().push(layer);
            }
            Patch::Insert(entry) => entries.push(entry),
        }
    }
    Ok(entries)
}

fn find<'a, P, C>(
    entries: &'a mut [Entry<P, C>],
    path: &str,
) -> Result<&'a mut Entry<P, C>, PatchError> {
    let unknown = || PatchError::UnknownEntry(path.to_owned());
    let mut segments = path.split(PATH_SEPARATOR);
    let first = segments.next().ok_or_else(unknown)?;
    let mut found = entries
        .iter_mut()
        .find(|entry| entry.id == first)
        .ok_or_else(unknown)?;
    for segment in segments {
        let Body::Group { entries, .. } = &mut found.body else {
            return Err(unknown());
        };
        found = entries
            .iter_mut()
            .find(|entry| entry.id == segment)
            .ok_or_else(unknown)?;
    }
    Ok(found)
}
