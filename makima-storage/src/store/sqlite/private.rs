//! Databases that only their owner may read, also those that other crates know the tables of.

use std::fs::{self, Metadata, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::Path;

use rusqlite::Connection;
#[cfg(unix)]
use tracing::warn;

use super::connection::{Role, open, set_durable};
use super::migrations::{Migration, migrate};
use crate::store::StoreError;

/// Opens or creates the database {file} in {root}, a directory of its own, and brings it to the last
/// of the {migrations}. Every commit is on disk before it returns.
pub fn open_private(
    root: &Path,
    file: &str,
    migrations: &[Migration],
) -> Result<Connection, StoreError> {
    create_private_dir(root)?;
    let path = root.join(file);
    create_private_file(&path)?;
    // Before SQLite opens its other files, which get the mode of the database.
    keep_private(root, file)?;
    let mut conn = open(&path, Role::Read)?;
    migrate(&mut conn, migrations)?;
    set_durable(&conn, true)?;
    Ok(conn)
}

#[cfg(unix)]
/// Creates {root} for nobody but its owner.
pub fn create_private_dir(root: &Path) -> Result<(), StoreError> {
    use std::os::unix::fs::DirBuilderExt;
    const OWNER_ONLY: u32 = 0o700;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(OWNER_ONLY)
        .create(root)?;
    Ok(())
}

#[cfg(not(unix))]
/// Creates {root} for nobody but its owner.
pub fn create_private_dir(root: &Path) -> Result<(), StoreError> {
    Ok(fs::create_dir_all(root)?)
}

/// SQLite gives its WAL files the mode of the database.
pub(super) fn create_private_file(path: &Path) -> Result<(), StoreError> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        const OWNER_ONLY: u32 = 0o600;
        options.mode(OWNER_ONLY);
    }
    match options.open(path) {
        Err(error) if error.kind() != ErrorKind::AlreadyExists => Err(error.into()),
        _ => Ok(()),
    }
}

/// Takes away what others may do with the folder and the files of the database. A restored backup
/// may have come back readable for everybody.
fn keep_private(root: &Path, file: &str) -> Result<(), StoreError> {
    // The folder may be elsewhere.
    close_to_others(root, fs::metadata(root))?;
    keep_files_private(&root.join(file))
}

pub(super) fn keep_files_private(database: &Path) -> Result<(), StoreError> {
    for suffix in ["", "-wal", "-shm"] {
        let mut path = database.as_os_str().to_owned();
        path.push(suffix);
        let path = Path::new(&path);
        close_to_others(path, fs::symlink_metadata(path))?;
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn close_to_others(
    path: &Path,
    metadata: io::Result<Metadata>,
) -> Result<(), StoreError> {
    use std::os::unix::fs::PermissionsExt;
    const OTHERS: u32 = 0o077;
    let mode = match metadata {
        // It leads to something that is not ours to change.
        Ok(metadata) if metadata.is_symlink() => {
            warn!(path = %path.display(), "this is a link, and who may read what it leads to stays as it is");
            return Ok(());
        }
        Ok(metadata) => metadata.permissions().mode(),
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if mode & OTHERS == 0 {
        return Ok(());
    }
    warn!(path = %path.display(), "others could read what only you may, closing it");
    fs::set_permissions(path, fs::Permissions::from_mode(mode & !OTHERS)).map_err(|error| {
        StoreError::Io(format!(
            "{} is open to other users, and that cannot be changed: {error}",
            path.display()
        ))
    })
}

#[cfg(not(unix))]
pub(super) fn close_to_others(
    _path: &Path,
    _metadata: io::Result<Metadata>,
) -> Result<(), StoreError> {
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    const FILE: &str = "some.db";

    #[test]
    fn a_link_does_not_change_what_it_leads_to() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir().unwrap();
        let (root, other) = (dir.path().join("database"), dir.path().join("other"));
        fs::create_dir(&root).unwrap();
        fs::write(&other, "").unwrap();
        fs::set_permissions(&other, fs::Permissions::from_mode(0o644)).unwrap();
        symlink(&other, root.join(FILE)).unwrap();
        keep_private(&root, FILE).unwrap();
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!((mode(&root), mode(&other)), (0o700, 0o644));
    }
}
