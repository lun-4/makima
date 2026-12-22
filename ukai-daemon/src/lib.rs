//! `makima daemon`: one per machine. It owns the directory of nodes and projects and answers ukai
//! clients on loopback.

mod client;
mod discovery;
mod projects;
mod server;
mod state;

pub use self::{
    client::{Client, ClientError},
    discovery::{DaemonFile, NO_DAEMON, find},
    projects::ProjectError,
    server::{Daemon, Options, StartError},
};
