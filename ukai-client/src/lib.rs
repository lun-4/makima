//! What a client of ukai's daemon needs, without a screen and without the network between nodes:
//! finding the daemon, requests and events ([`Client`]), and threads that outlive a lost link
//! ([`Thread`]).

mod client;
mod discovery;
mod sessions;
mod thread;

pub use self::{
    client::{Client, ClientError},
    discovery::{
        DAEMON_FILE, DaemonFile, LOCK_FILE, NO_DAEMON, NoDaemon, OtherVersion, Versions, find,
    },
    sessions::{NOT_FOR_CLIENTS, answer_session},
    thread::{Door, LocalDoor, News, Thread},
};
pub use ukai_protocol::mentions;
