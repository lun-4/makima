//! `makima ukai daemon`: one per machine. It owns the directory of nodes and projects, runs the threads
//! of this machine in workers of its own, and answers ukai clients on loopback.

mod activity;
mod asks;
mod channel;
mod copies;
mod fleet;
mod folders;
mod launch;
mod mesh;
mod plugins;
mod process;
mod projects;
mod qr;
mod server;
mod starting;
mod state;
mod threads;
mod web;
mod work;
mod worker;

pub use self::{
    copies::{CopyError, LOST_CONTACT},
    folders::{IsThere, NotKnown, is_there},
    launch::{
        Access, LaunchRequest, LaunchSpec, Mount, NativeSpawner, NetworkAccess, Spawner, SpecError,
    },
    mesh::{
        BAD_SECRET, MACHINE_TICKET, MeshError, NEW_KEY, NO_KIND, NO_MACHINE, NOT_ENROLLED,
        PHONE_TICKET, REVOKED, TICKET_LIFETIME, TOO_OLD,
    },
    plugins::{Clock, PLUGINS_GONE, PLUGINS_STUCK, PluginLimits, PluginOptions},
    projects::{NoAnswer, ProjectError},
    server::{Daemon, NOT_FROM_ELSEWHERE, Network, OWNER_ONLY, Options, StartError, Web},
    state::{CUT_OFF, Now},
    threads::{
        Attachment, BUSY, IDLE_LIMIT, MODELS_LIFETIME, NO_PROVIDER, NewThread, RECOVERY_PAUSE,
        RESTS, SHUTTING_DOWN, ThreadError, ThreadInfo, ThreadState, Threads, WorkerOptions,
    },
    web::{CONTENT_POLICY, LOGIN_LIFETIME, SERVER, WRONG_HOST, WRONG_ORIGIN},
    worker::{PATIENCE, STUCK, WorkerError},
};
pub use starting::{BROKEN_OFF, INTERRUPTED, NOT_STARTED, STILL_COPYING, TOO_MANY_PROMPTS};
pub use ukai_client::{Client, ClientError, DaemonFile, NO_DAEMON, NoDaemon, find};
pub use ukai_net::{Address, Relay};
pub use work::in_words;
