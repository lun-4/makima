//! `daemon.json`: how local processes find the running daemon.

use std::{
    cmp::Ordering,
    fmt::{self, Display, Formatter},
    fs, io,
};

use makima_protocol::hello::PROTOCOL_VERSION as WORKER_PROTOCOL_VERSION;
use makima_storage::{
    StateDir,
    lock::{Lock, LockError},
};
use makima_store_remote::discovery::HostId;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use ukai_protocol::PROTOCOL_VERSION;

use crate::dirs;

pub const DAEMON_FILE: &str = "daemon.json";
/// Held by the daemon for its whole life. The kernel frees it when the daemon dies, so it tells a
/// live file from a stale one better than a pid, which another process may have by now.
pub const LOCK_FILE: &str = "daemon.lock";

pub const NO_DAEMON: &str =
    "no ukai daemon runs on this machine; start one with `makima ukai daemon`";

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

/// The daemon and this program do not understand each other.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum OtherVersion {
    #[error(
        "the ukai daemon is older than this makima ({0}); stop it and start it again with `makima ukai daemon`"
    )]
    Older(Versions),
    #[error("the ukai daemon is newer than this makima ({0}); update this one")]
    Newer(Versions),
}

/// Of a daemon.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Versions {
    makima: String,
    /// That of the ukai protocol, then that of the worker protocol.
    protocols: [u32; 2],
}

const OWN_PROTOCOLS: [u32; 2] = [PROTOCOL_VERSION, WORKER_PROTOCOL_VERSION];

impl Display for Versions {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let Self {
            makima,
            protocols: [ukai, worker],
        } = self;
        let [own_ukai, own_worker] = OWN_PROTOCOLS;
        write!(
            formatter,
            "it is makima {makima} with protocol {ukai}.{worker}, and this one has {own_ukai}.{own_worker}"
        )
    }
}

impl DaemonFile {
    /// Clients speak the worker protocol too, with the threads that they follow.
    pub fn check_version(&self) -> Result<(), OtherVersion> {
        let versions = Versions {
            makima: self.makima_version.clone(),
            protocols: [self.protocol_version, self.worker_protocol_version],
        };
        match versions.protocols.cmp(&OWN_PROTOCOLS) {
            Ordering::Less => Err(OtherVersion::Older(versions)),
            Ordering::Equal => Ok(()),
            Ordering::Greater => Err(OtherVersion::Newer(versions)),
        }
    }
}

/// Why there is no daemon to talk to.
#[derive(Debug, Error)]
pub enum NoDaemon {
    #[error("{NO_DAEMON}")]
    None,
    #[error("the ukai daemon of this machine is gone; start it again with `makima ukai daemon`")]
    Stale,
    #[error(
        "the ukai daemon that shares this state directory runs on {0}, and not on this machine"
    )]
    OtherHost(String),
    #[error("cannot look for the ukai daemon: {0}")]
    Io(#[from] io::Error),
}

/// The daemon of this machine, by the state directory of makima.
pub fn find(state: &StateDir) -> Result<DaemonFile, NoDaemon> {
    let dir = dirs::state_dir(state);
    let text = match fs::read(dir.join(DAEMON_FILE)) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Err(NoDaemon::None),
        Err(error) => return Err(error.into()),
    };
    let file: DaemonFile = serde_json::from_slice(&text).map_err(io::Error::from)?;
    let here = HostId::current()?;
    // The name may change while the daemon runs.
    let is_same_boot = !here.boot_id.is_empty() && file.host_id.boot_id == here.boot_id;
    if file.host_id.hostname != here.hostname && !is_same_boot {
        return Err(NoDaemon::OtherHost(file.host_id.hostname));
    }
    let running = matches!(
        Lock::acquire(&dir.join(LOCK_FILE)),
        Err(LockError::Held { .. })
    );
    running.then_some(file).ok_or(NoDaemon::Stale)
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const DAEMONS: &str = "9.9.9";

    #[test_case(0, 0, None ; "the same")]
    #[test_case(-1, 0, Some("older") ; "an old daemon")]
    #[test_case(1, -1, Some("newer") ; "a new daemon")]
    #[test_case(0, -1, Some("older") ; "old workers")]
    #[test_case(0, 1, Some("newer") ; "new workers")]
    fn a_daemon_of_another_version_is_named(ukai: i32, worker: i32, expected: Option<&str>) {
        let file = DaemonFile {
            port: 0,
            pid: 0,
            makima_version: DAEMONS.to_owned(),
            protocol_version: PROTOCOL_VERSION.checked_add_signed(ukai).unwrap(),
            worker_protocol_version: WORKER_PROTOCOL_VERSION.checked_add_signed(worker).unwrap(),
            host_id: HostId::current().unwrap(),
            token: String::new(),
        };
        let told = file.check_version().err().map(|other| other.to_string());
        assert_eq!(told.is_some(), expected.is_some());
        if let Some((told, expected)) = told.zip(expected) {
            assert!(told.contains(expected) && told.contains(DAEMONS), "{told}");
        }
    }
}
