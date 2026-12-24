//! How a server that is the only one of its kind on a state dir says that it
//! runs: a lock for its whole life, a file that names it, and a token that
//! outlives it.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use makima_storage::lock::{Lock, LockError};
use makima_storage::{StorageError, atomic_write_owner_only};
use serde::Serialize;
use tracing::warn;

use crate::protocol::{TOKEN_BYTES, generate_token};

/// Someone probing the lock holds it for a moment; wait that out instead of
/// calling it a second server.
const LOCK_WAIT: Duration = Duration::from_secs(1);
const LOCK_POLL: Duration = Duration::from_millis(20);

/// Dropping it removes the file, then frees the lock.
pub struct Announcement {
    file: Option<PathBuf>,
    _lock: Lock,
}

impl Announcement {
    pub fn lock(path: &Path) -> Result<Self, LockError> {
        Ok(Self {
            file: None,
            _lock: Lock::acquire_within(path, LOCK_WAIT, LOCK_POLL)?,
        })
    }

    /// Readable by the owner only: the file holds the server's token.
    pub fn publish(&mut self, path: PathBuf, file: &impl Serialize) -> Result<(), StorageError> {
        atomic_write_owner_only(&path, &serde_json::to_vec_pretty(file)?)?;
        self.file = Some(path);
        Ok(())
    }
}

impl Drop for Announcement {
    fn drop(&mut self) {
        if let Some(path) = &self.file
            && let Err(error) = fs::remove_file(path)
            && error.kind() != io::ErrorKind::NotFound
        {
            warn!(path = %path.display(), %error, "server file not removed");
        }
    }
}

/// The same token on every start, so clients still connected to a restarted
/// server reconnect with the token they already hold. Deleting the file
/// rotates it.
pub fn kept_token(path: &Path) -> Result<String, StorageError> {
    match fs::read_to_string(path) {
        Ok(stored) if is_token(stored.trim()) => return Ok(stored.trim().to_owned()),
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let token = generate_token();
    atomic_write_owner_only(path, token.as_bytes())?;
    Ok(token)
}

fn is_token(candidate: &str) -> bool {
    candidate.len() == TOKEN_BYTES * 2 && candidate.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOCK_FILE: &str = "server.lock";
    const SERVER_FILE: &str = "server.json";
    const TOKEN_FILE: &str = "server.token";

    #[test]
    fn server_token_is_stable_until_deleted() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join(TOKEN_FILE);
        let first = kept_token(&path).unwrap();

        assert_eq!(kept_token(&path).unwrap(), first);

        fs::write(&path, "not a token").unwrap();
        let replaced = kept_token(&path).unwrap();
        assert_ne!(replaced, first);
        assert!(is_token(&replaced));

        fs::remove_file(&path).unwrap();
        assert_ne!(kept_token(&path).unwrap(), replaced);
    }

    #[test]
    fn dropping_an_announcement_removes_the_file_and_frees_the_lock() {
        let tmp = tempfile::tempdir().unwrap();
        let lock = tmp.path().join(LOCK_FILE);
        let file = tmp.path().join(SERVER_FILE);
        let mut announcement = Announcement::lock(&lock).unwrap();
        announcement.publish(file.clone(), &"here").unwrap();
        assert!(file.exists());
        assert!(matches!(Lock::acquire(&lock), Err(LockError::Held { .. })));

        drop(announcement);

        assert!(!file.exists());
        Lock::acquire(&lock).unwrap();
    }
}
