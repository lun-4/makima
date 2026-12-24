//! What a client of ukai's daemon needs, without a screen and without the network between nodes:
//! finding the daemon, requests, events, and channels to threads ([`Client`]).

mod client;
mod discovery;
mod failure;
mod sessions;

pub use self::{
    client::{Client, ClientError},
    discovery::{
        DAEMON_FILE, DaemonFile, LOCK_FILE, NO_DAEMON, NoDaemon, OtherVersion, Versions, find,
    },
    failure::Failure,
    sessions::{
        NOT_FOR_CLIENTS, answer_session, find as find_thread, has_worker, held_by_daemon,
        status_of, threads_here,
    },
};
pub use ukai_protocol::mentions;
