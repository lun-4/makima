//! `makima daemon`: one per machine. It owns the directory of nodes and projects, runs the threads
//! of this machine in workers of its own, and answers ukai clients on loopback.

mod activity;
mod client;
mod copies;
mod discovery;
mod handover;
mod launch;
mod mesh;
mod plugins;
mod process;
mod projects;
mod server;
mod state;
mod threads;
mod worker;

pub use self::{
    client::{Client, ClientError},
    copies::{CopyError, LOST_CONTACT},
    discovery::{DaemonFile, NO_DAEMON, NoDaemon, find},
    handover::{AdoptError, HandoverError, Offer, Offered},
    launch::{LaunchRequest, LaunchSpec, Mount, NativeSpawner, NetworkAccess, Spawner, SpecError},
    mesh::{BAD_SECRET, MeshError, NOT_ENROLLED, REVOKED, TICKET_LIFETIME},
    plugins::{
        Clock, NO_PUSH, NOT_REMOTE, PLUGINS_GONE, PLUGINS_STUCK, PluginLimits, PluginOptions,
    },
    process::detach,
    projects::ProjectError,
    server::{Daemon, Network, Options, StartError},
    state::{Now, now_ms},
    threads::{
        Attachment, IDLE_LIMIT, MODELS_LIFETIME, NO_PROVIDER, NewThread, SHUTTING_DOWN,
        ThreadError, ThreadInfo, ThreadState, Threads, WorkerOptions,
    },
    worker::WorkerError,
};
pub use ukai_net::{Address, Relay};
