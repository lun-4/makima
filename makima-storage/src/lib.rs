//! Persistent storage. `atomic_write` writes to a `tempfile` in the same
//! directory then persists (atomic rename) for crash safety.
//! `atomic_write_owner_only` also forces the mode to 0600 (for auth keys).

#[cfg(test)]
mod atomic_test_hook;
pub mod auth;
pub mod calls;
pub mod checkpoint;
pub mod client_sessions;
pub mod defaults;
pub mod halt;
pub mod input_history;
pub mod lock;
pub mod log;
pub mod model;
mod offload_cleanup;
pub mod ordered_saves;
pub mod paths;
pub mod plans;
pub mod plugin_session;
mod resources;
pub mod session_lock;
pub mod session_state;
pub mod sessions;
pub mod spending;
pub mod store;
#[cfg(debug_assertions)]
pub mod test_util;
pub mod theme;
pub mod trusted_folders;
pub mod version;
#[cfg(windows)]
#[doc(hidden)]
pub mod windows_offload;

use std::fs;
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
#[cfg(windows)]
use std::thread;
#[cfg(windows)]
use std::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::NamedTempFile;
use tracing::warn;

pub use offload_cleanup::remove_offload_dir_from;
use paths::{state_dir, state_path};
pub use resources::RootResource;

#[cfg(unix)]
const OWNER_ONLY_MODE: u32 = 0o600;

#[cfg(windows)]
const RENAME_ATTEMPTS: usize = 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateDir(PathBuf);

impl StateDir {
    pub fn resolve() -> Result<Self, StorageError> {
        Ok(Self::from_path(state_dir()?))
    }

    /// The state dir without creating it, for a command that only reads.
    pub fn locate() -> Result<Self, StorageError> {
        Ok(Self::from_path(state_path()?))
    }

    /// Anchored stores walk below this root without following symlinks, so the
    /// symlinks that already exist on the way to it are resolved once here.
    pub fn from_path(path: PathBuf) -> Self {
        #[cfg(unix)]
        let path = paths::canonical_key(&path);
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    pub fn ensure_subdir(&self, name: &str) -> Result<PathBuf, StorageError> {
        let dir = self.0.join(name);
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("home directory not found")]
    HomeNotSet,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("slug collision after max attempts")]
    SlugCollision,
    #[error(transparent)]
    Store(#[from] store::StoreError),
}

impl StorageError {
    /// The error of the store, when that is what failed.
    pub fn store(&self) -> Option<&store::StoreError> {
        match self {
            Self::Store(error) => Some(error),
            _ => None,
        }
    }
}

pub fn atomic_write(path: &Path, data: &[u8]) -> Result<(), StorageError> {
    atomic_write_at(&atomic_destination(path)?, data)
}

fn atomic_destination(path: &Path) -> Result<PathBuf, StorageError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => Ok(fs::canonicalize(path)?),
        Ok(_) => Ok(path.to_owned()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(path.to_owned()),
        Err(error) => Err(error.into()),
    }
}

fn atomic_write_at(path: &Path, data: &[u8]) -> Result<(), StorageError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut tmp = NamedTempFile::new_in(parent)?;
    tmp.write_all(data)?;
    if let Ok(metadata) = fs::metadata(path) {
        fs::set_permissions(tmp.path(), metadata.permissions())?;
    }
    tmp.as_file().sync_data()?;
    #[cfg(test)]
    atomic_test_hook::wait_at_replacement_boundary(path);
    persist(tmp, path)
}

pub fn atomic_write_owner_only(path: &Path, data: &[u8]) -> Result<(), StorageError> {
    let path = atomic_destination(path)?;
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut tmp = NamedTempFile::new_in(parent)?;
    tmp.write_all(data)?;
    #[cfg(unix)]
    fs::set_permissions(tmp.path(), fs::Permissions::from_mode(OWNER_ONLY_MODE))?;
    tmp.as_file().sync_all()?;
    persist(tmp, &path)
}

/// `into_parts` drops the auto-cleanup-on-drop guarantee, but we need the
/// File handle closed (Windows can't rename an open file) and tempfile's
/// `persist()` doesn't support the fibonacci backoff retry that Windows
/// virus scanners require. On failure, we manually clean up the temp file.
pub(crate) fn persist(tmp: NamedTempFile, path: &Path) -> Result<(), StorageError> {
    let (_, tmp_path) = tmp.into_parts();
    retry_rename(&tmp_path, path).map_err(|e| {
        let _ = fs::remove_file(&tmp_path);
        StorageError::Io(e)
    })?;
    if let Some(dir) = path.parent()
        && let Err(error) = sync_directory(dir)
    {
        warn!(dir = %dir.display(), %error, "directory sync after atomic write failed");
    }
    Ok(())
}

#[cfg(unix)]
pub fn sync_directory(path: &Path) -> io::Result<()> {
    fs::File::open(path)?.sync_all()
}

#[cfg(not(unix))]
pub fn sync_directory(_path: &Path) -> io::Result<()> {
    // Windows does not document FlushFileBuffers for directory handles. Callers still flush the files they write.
    Ok(())
}

/// Rename with fibonacci backoff to handle transient `PermissionDenied` from
/// virus scanners on Windows. 20 steps from 1ms sums to ~18 seconds.
/// Matches the pattern used by juliaup and rustup.
///
/// On non-Windows platforms, `PermissionDenied` from rename is a real
/// permissions problem (different user, immutable flag, etc.) that
/// retrying will not fix, so we just call rename once.
#[cfg(windows)]
pub(crate) fn retry_rename(src: &Path, dest: &Path) -> std::io::Result<()> {
    let mut a: u64 = 0;
    let mut b: u64 = 1;
    for _ in 0..RENAME_ATTEMPTS {
        match fs::rename(src, dest) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                thread::sleep(Duration::from_millis(b));
                let next = a.saturating_add(b);
                a = b;
                b = next;
            }
            Err(e) => return Err(e),
        }
    }
    fs::rename(src, dest)
}

#[cfg(not(windows))]
pub(crate) fn retry_rename(src: &Path, dest: &Path) -> std::io::Result<()> {
    fs::rename(src, dest)
}

pub fn now_epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORIGINAL: &[u8] = b"original";
    const REPLACEMENT: &[u8] = b"replacement";
    #[cfg(unix)]
    const FILE_MODE_MASK: u32 = 0o777;

    #[test]
    fn atomic_write_replaces_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");
        fs::write(&path, ORIGINAL).unwrap();

        atomic_write(&path, REPLACEMENT).unwrap();

        assert_eq!(fs::read(path).unwrap(), REPLACEMENT);
    }

    #[test]
    fn atomic_write_owner_only_replaces_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");
        fs::write(&path, ORIGINAL).unwrap();

        atomic_write_owner_only(&path, REPLACEMENT).unwrap();

        assert_eq!(fs::read(path).unwrap(), REPLACEMENT);
    }

    #[cfg(unix)]
    #[test]
    fn atomic_write_creates_owner_only_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");

        atomic_write(&path, ORIGINAL).unwrap();

        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & FILE_MODE_MASK,
            OWNER_ONLY_MODE
        );
    }

    #[cfg(unix)]
    #[test]
    fn atomic_write_supports_symlinked_parent() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        let link = dir.path().join("link");
        fs::create_dir(&target).unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let path = link.join("plan.md");

        atomic_write(&path, REPLACEMENT).unwrap();

        assert_eq!(fs::read(target.join("plan.md")).unwrap(), REPLACEMENT);
    }

    #[cfg(unix)]
    #[test]
    fn atomic_write_preserves_destination_permissions() {
        const MODE: u32 = 0o640;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");
        fs::write(&path, ORIGINAL).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(MODE)).unwrap();

        atomic_write(&path, REPLACEMENT).unwrap();

        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & FILE_MODE_MASK,
            MODE
        );
    }

    #[cfg(unix)]
    #[test]
    fn atomic_write_cleans_up_temp_after_replacement_failure() {
        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("destination");
        fs::create_dir(&destination).unwrap();

        assert!(atomic_write(&destination, REPLACEMENT).is_err());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    /// Readers racing the replace boundary observe either the complete old
    /// payload or the complete new one, never a torn mix. The writer parks
    /// right before rename with the temp file fully prepared.
    #[test]
    fn real_atomic_replacement_has_no_torn_reads() {
        use std::thread;

        const BIG: usize = 1 << 18;
        const READS: usize = 64;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");
        let old = vec![b'a'; BIG];
        let new = vec![b'b'; BIG];
        fs::write(&path, &old).unwrap();

        let reached_rx = atomic_test_hook::arm(&path);
        let path_writer = path.clone();
        let new_writer = new.clone();
        let writer = thread::spawn(move || {
            atomic_write(&path_writer, &new_writer).expect("atomic write");
        });

        // The temp file is complete and the rename is about to happen.
        reached_rx.recv().expect("writer reached the boundary");

        let mut observations = std::collections::HashSet::new();
        for _ in 0..READS {
            observations.insert(fs::read(&path).expect("read"));
        }
        atomic_test_hook::disarm();
        writer.join().expect("writer finished");

        observations.insert(fs::read(&path).expect("final read"));
        assert_eq!(
            observations,
            std::collections::HashSet::from([old, new]),
            "readers must see only complete old or new payloads"
        );
    }
}
