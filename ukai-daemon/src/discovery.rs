//! `daemon.json`: how local processes find the running daemon.

use std::{fs, io, path::PathBuf, time::Duration};

use makima_storage::{
    StateDir, StorageError, atomic_write_owner_only,
    lock::{Lock, LockError},
};
use makima_store_remote::{discovery::HostId, protocol::generate_token};
use serde::{Deserialize, Serialize};

const DAEMON_FILE: &str = "daemon.json";
const TOKEN_FILE: &str = "daemon.token";
/// Held by the daemon for its whole life. The kernel frees it when the daemon dies, so it tells a
/// live file from a stale one better than a pid, which another process may have by now.
const LOCK_FILE: &str = "daemon.lock";
/// Someone probing the lock holds it for a moment.
const LOCK_WAIT: Duration = Duration::from_secs(1);
const LOCK_POLL: Duration = Duration::from_millis(20);
const MIN_TOKEN_CHARS: usize = 32;

pub const NO_DAEMON: &str = "no ukai daemon runs on this machine; start one with `makima daemon`";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DaemonFile {
    pub port: u16,
    pub pid: u32,
    pub makima_version: String,
    pub protocol_version: u32,
    pub worker_protocol_version: u32,
    pub host_id: HostId,
    pub token: String,
}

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

/// The daemon of this machine, or `None` when the file is missing, was left by a dead daemon, or
/// was written by another machine that shares the state directory.
pub fn find(dir: &StateDir) -> io::Result<Option<DaemonFile>> {
    let text = match fs::read(dir.path().join(DAEMON_FILE)) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let file: DaemonFile = serde_json::from_slice(&text)?;
    if file.host_id.hostname != HostId::current()?.hostname {
        return Ok(None);
    }
    let running = matches!(
        Lock::acquire(&dir.path().join(LOCK_FILE)),
        Err(LockError::Held { .. })
    );
    Ok(running.then_some(file))
}
