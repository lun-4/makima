//! What a worker prints for whoever launched it, one JSON message per line.
//! A plugin may print too while it loads, so lines that are no message are
//! skipped.

use serde::{Deserialize, Serialize};

use crate::hello::{PROTOCOL_VERSION, WorkerToken};

/// The command that runs a worker, and the flag right behind it with the [`program_version`] of whoever
/// starts it.
pub const WORKER_COMMAND: &str = "worker";
pub const STARTED_BY_FLAG: &str = "--started-by";

/// Of the program that this is a part of. A worker is told that of whoever starts it, and is to be the
/// same: after an update the file may be another one, which would open the store in its own way.
pub fn program_version() -> String {
    format!("{}/{PROTOCOL_VERSION}", env!("CARGO_PKG_VERSION"))
}

/// The end of a launch, as far as every launcher reads it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Launched {
    Ready(Started),
    /// Why it did not start, the outermost cause first.
    Failed {
        chain: Vec<String>,
    },
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Started {
    #[serde(flatten)]
    pub listening: Listening,
    /// What the user should know of the start, as that the folder is not trusted.
    #[serde(default)]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Listening {
    pub port: u16,
    pub token: WorkerToken,
    /// No provider is configured, so no turn can run.
    pub needs_login: bool,
}
