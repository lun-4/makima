//! `makima daemon`: one per machine. It owns the directory of nodes and projects and answers ukai
//! clients on loopback.

mod client;
mod copies;
mod discovery;
mod mesh;
mod projects;
mod server;
mod state;

pub use self::{
    client::{Client, ClientError},
    copies::{CopyError, LOST_CONTACT},
    discovery::{DaemonFile, NO_DAEMON, find},
    mesh::{BAD_SECRET, MeshError, NOT_ENROLLED, REVOKED, TICKET_LIFETIME},
    projects::ProjectError,
    server::{Daemon, Network, Options, StartError},
    state::{Now, now_ms},
};
pub use ukai_net::{Address, Relay};
