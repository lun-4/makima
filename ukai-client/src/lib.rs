//! What a client of ukai's daemon needs, without a screen and without the network between nodes:
//! finding the daemon, requests, events, and channels to threads ([`Client`]).

mod client;
pub mod dirs;
mod discovery;
mod failure;
pub mod halt;

pub use self::{
    client::{Client, ClientError},
    discovery::{
        DAEMON_FILE, DaemonFile, LOCK_FILE, NO_DAEMON, NoDaemon, OtherVersion, Versions, find,
    },
    failure::Failure,
};
pub use ukai_protocol::mentions;
