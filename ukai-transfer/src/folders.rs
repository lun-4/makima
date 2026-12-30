//! Folders on their way in or out.

use std::{
    fs, io,
    path::{Path, PathBuf},
};

const INCOMING: &str = ".incoming-";
const REMOVING: &str = ".removing-";

/// Where an unfinished copy with this id is.
#[must_use]
pub fn incoming_folder(root: &Path, id: &str) -> PathBuf {
    root.join(format!("{INCOMING}{id}"))
}

/// Where a folder is while it is deleted.
#[must_use]
pub fn leaving_folder(folder: &Path, id: &str) -> PathBuf {
    folder.with_file_name(format!("{REMOVING}{id}"))
}

/// Deletes an unfinished copy or an unfinished removal that a daemon left when it died. Only the
/// caller can know that the folder is one: a user may have named another one like it.
pub fn clean(folder: &Path) -> io::Result<()> {
    let has_our_name = folder.file_name().is_some_and(|name| {
        let name = name.as_encoded_bytes();
        [INCOMING, REMOVING]
            .iter()
            .any(|prefix| name.starts_with(prefix.as_bytes()))
    });
    match fs::symlink_metadata(folder) {
        Ok(found) if has_our_name && found.is_dir() => remove_tree(folder),
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        Ok(_) | Err(_) => Ok(()),
    }
}

/// Deletes a folder. It leaves its place in one step first, so half of it never passes for a copy.
/// `id` must be unique among the removals next to it.
pub fn remove(folder: &Path, id: &str) -> io::Result<()> {
    if !fs::symlink_metadata(folder)?.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    let leaving = leaving_folder(folder, id);
    // A rename would replace an empty folder.
    if fs::symlink_metadata(&leaving).is_ok() {
        return Err(io::ErrorKind::AlreadyExists.into());
    }
    fs::rename(folder, &leaving)?;
    remove_tree(&leaving)
}

/// A new folder in `root` that only its owner can look into.
pub(crate) fn create_incoming(root: &Path, id: &str) -> io::Result<PathBuf> {
    let folder = incoming_folder(root, id);
    #[cfg_attr(not(unix), expect(unused_mut))]
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(OWNER_ONLY);
    }
    builder.create(&folder)?;
    Ok(folder)
}

/// Copies keep their modes, so some folders in them may not be writable.
pub(crate) fn remove_tree(folder: &Path) -> io::Result<()> {
    match fs::remove_dir_all(folder) {
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            unlock(folder)?;
            fs::remove_dir_all(folder)
        }
        outcome => outcome,
    }
}

#[cfg(unix)]
const OWNER_ONLY: u32 = 0o700;

#[cfg(unix)]
fn unlock(folder: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(folder, fs::Permissions::from_mode(OWNER_ONLY))?;
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            unlock(&entry.path())?;
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn unlock(_folder: &Path) -> io::Result<()> {
    Ok(())
}
