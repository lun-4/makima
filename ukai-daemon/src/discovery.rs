//! `daemon.json`: how the daemon announces itself. `ukai-client` reads it.

use std::{fs, io, path::PathBuf, time::Duration};

use makima_storage::{
    StateDir, StorageError, atomic_write_owner_only,
    lock::{Lock, LockError},
};
use makima_store_remote::protocol::generate_token;
use ukai_client::{DAEMON_FILE, DaemonFile, LOCK_FILE};

const TOKEN_FILE: &str = "daemon.token";
/// Someone probing the lock holds it for a moment.
const LOCK_WAIT: Duration = Duration::from_secs(1);
const LOCK_POLL: Duration = Duration::from_millis(20);
const MIN_TOKEN_CHARS: usize = 32;

/// The announced daemon. Dropping it removes the file, then frees the lock.
pub(crate) struct Announcement {
    file: Option<PathBuf>,
    _lock: Lock,
}

impl Announcement {
    pub(crate) fn lock(dir: &StateDir) -> Result<Self, LockError> {
        Ok(Self {
            file: None,
            _lock: Lock::acquire_within(&dir.path().join(LOCK_FILE), LOCK_WAIT, LOCK_POLL)?,
        })
    }

    pub(crate) fn publish(
        &mut self,
        dir: &StateDir,
        file: &DaemonFile,
    ) -> Result<(), StorageError> {
        let path = dir.path().join(DAEMON_FILE);
        atomic_write_owner_only(&path, &serde_json::to_vec_pretty(file)?)?;
        self.file = Some(path);
        Ok(())
    }
}

impl Drop for Announcement {
    fn drop(&mut self) {
        if let Some(path) = &self.file
            && let Err(error) = fs::remove_file(path)
        {
            tracing::warn!(%error, "daemon file not removed");
        }
    }
}

/// Kept across restarts; deleting the file rotates it.
pub(crate) fn token(dir: &StateDir) -> Result<String, StorageError> {
    let path = dir.path().join(TOKEN_FILE);
    match fs::read_to_string(&path) {
        Ok(token) if token.trim().len() >= MIN_TOKEN_CHARS => return Ok(token.trim().to_owned()),
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
        Ok(_) | Err(_) => {}
    }
    let token = generate_token();
    atomic_write_owner_only(&path, token.as_bytes())?;
    Ok(token)
}
