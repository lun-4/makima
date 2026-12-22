//! `daemon.json`: how local processes find the running daemon.

use std::{fs, io};

use makima_storage::{
    StateDir,
    lock::{Lock, LockError},
};
use makima_store_remote::discovery::HostId;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const DAEMON_FILE: &str = "daemon.json";
/// Held by the daemon for its whole life. The kernel frees it when the daemon dies, so it tells a
/// live file from a stale one better than a pid, which another process may have by now.
pub const LOCK_FILE: &str = "daemon.lock";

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

/// Why there is no daemon to talk to.
#[derive(Debug, Error)]
pub enum NoDaemon {
    #[error("{NO_DAEMON}")]
    None,
    #[error("the ukai daemon of this machine is gone; start it again with `makima daemon`")]
    Stale,
    #[error("the ukai daemon of this state directory runs on {0}, and not on this machine")]
    OtherHost(String),
    #[error("cannot look for the ukai daemon: {0}")]
    Io(#[from] io::Error),
}

/// The daemon of this machine.
pub fn find(dir: &StateDir) -> Result<DaemonFile, NoDaemon> {
    let text = match fs::read(dir.path().join(DAEMON_FILE)) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Err(NoDaemon::None),
        Err(error) => return Err(error.into()),
    };
    let file: DaemonFile = serde_json::from_slice(&text).map_err(io::Error::from)?;
    if file.host_id.hostname != HostId::current()?.hostname {
        return Err(NoDaemon::OtherHost(file.host_id.hostname));
    }
    let running = matches!(
        Lock::acquire(&dir.path().join(LOCK_FILE)),
        Err(LockError::Held { .. })
    );
    running.then_some(file).ok_or(NoDaemon::Stale)
}
