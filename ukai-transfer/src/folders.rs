//! Folders on their way in or out.

use std::{
    fs, io,
    path::{Path, PathBuf},
};

const INCOMING: &str = ".incoming-";
const REMOVING: &str = ".removing-";

/// Removes what a daemon that died left in `root`: unfinished copies and unfinished removals.
pub fn clean(root: &Path) -> io::Result<()> {
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let left_over = [INCOMING, REMOVING]
            .iter()
            .any(|prefix| name.as_encoded_bytes().starts_with(prefix.as_bytes()));
        if left_over && entry.file_type()?.is_dir() {
            remove_tree(&entry.path())?;
        }
    }
    Ok(())
}

/// Deletes a folder. It leaves its place in one step first, so half of it never passes for a copy.
/// `id` must be unique among the removals next to it.
pub fn remove(folder: &Path, id: &str) -> io::Result<()> {
    if !fs::symlink_metadata(folder)?.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    let leaving = folder.with_file_name(format!("{REMOVING}{id}"));
    fs::rename(folder, &leaving)?;
    remove_tree(&leaving)
}

/// A new folder in `root` that only its owner can look into.
pub(crate) fn create_incoming(root: &Path, id: &str) -> io::Result<PathBuf> {
    let folder = root.join(format!("{INCOMING}{id}"));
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
