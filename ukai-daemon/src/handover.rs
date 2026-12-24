//! A worker's side of `/rc`: finds the daemon of this machine and offers it the worker's session.

use std::{
    process,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use makima_protocol::hello::PROTOCOL_VERSION as WORKER_PROTOCOL_VERSION;
use makima_storage::{StateDir, halt::halt_at, store::LeaseToken};
use makima_store_remote::{ConnectError, RemoteStore};
use serde_json::Value;
use thiserror::Error;
use ukai_client::{Client, ClientError, Failure, NO_DAEMON, find};
use ukai_protocol::{OfferedThread, Request, Takeover, ask};

const CLIENT_NAME: &str = "makima worker";
/// The daemon only writes one row meanwhile, and says hello to the worker.
const ADOPTION_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Error)]
pub enum HandoverError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(
        "the daemon speaks worker protocol {daemon} and this makima {ours}; update one of them, and restart it"
    )]
    WorkerProtocol { daemon: u32, ours: u32 },
    #[error(transparent)]
    Store(#[from] ConnectError),
}

/// Where the worker takes clients.
pub struct Offer {
    pub state: StateDir,
    pub port: u16,
    pub token: String,
}

/// A session that the daemon would take.
pub struct Offered {
    client: Mutex<Client>,
    store: Arc<RemoteStore>,
    session: String,
    port: u16,
    token: String,
}

/// Why the daemon does not have the session, or may not.
#[derive(Debug)]
pub enum AdoptError {
    /// It never will from this offer.
    Refused(String),
    Unknown(String),
}

impl Offer {
    /// Asks the daemon whether it would take `session`, and connects to its store. Blocks.
    pub fn make(&self, session: &str) -> Result<Offered, HandoverError> {
        let file = find(&self.state).map_err(ClientError::from)?;
        // First: the daemon says itself when it does not speak this ukai protocol.
        let mut client = Client::connect(&self.state, CLIENT_NAME)?;
        if file.worker_protocol_version != WORKER_PROTOCOL_VERSION {
            return Err(HandoverError::WorkerProtocol {
                daemon: file.worker_protocol_version,
                ours: WORKER_PROTOCOL_VERSION,
            });
        }
        let Takeover {
            store_url,
            store_token,
        } = client.request(ask::OfferThread {
            session: session.to_owned(),
        })?;
        Ok(Offered {
            client: Mutex::new(client),
            // Never looked for again: a worker that got back would write to a session that another
            // one continues by then.
            store: Arc::new(RemoteStore::connect_once(&store_url, &store_token)?),
            session: session.to_owned(),
            port: self.port,
            token: self.token.clone(),
        })
    }
}

impl Offered {
    /// makima.db as the daemon serves it.
    #[must_use]
    pub fn store(&self) -> &Arc<RemoteStore> {
        &self.store
    }

    /// Tells the daemon the lease. From then on it may have the session, unless it says that it
    /// does not. Blocks.
    pub fn adopt(&self, lease: &LeaseToken, cwd: &str) -> Result<(), AdoptError> {
        let mut client = self.client.lock().unwrap_or_else(PoisonError::into_inner);
        let request = Request::AdoptThread {
            thread: Box::new(OfferedThread {
                session: self.session.clone(),
                cwd: cwd.to_owned(),
                pid: process::id(),
                port: self.port,
                token: self.token.clone(),
                lease_token: lease.token.clone(),
                lease_pid: lease.pid,
            }),
        };
        client
            .wait_at_most(ADOPTION_TIMEOUT)
            .map_err(|error| AdoptError::Refused(error.to_string()))?;
        if !client.is_connected() {
            return Err(AdoptError::Refused(NO_DAEMON.to_owned()));
        }
        let sent = client.send_request(&request);
        halt_at("sent");
        outcome(sent.and_then(|id| client.answer(&id)))
    }
}

/// Only one answer says for sure that the daemon does not have the session.
fn outcome(answer: Result<Value, ClientError>) -> Result<(), AdoptError> {
    match answer {
        Ok(_) => Ok(()),
        Err(ClientError::Daemon(error)) if Failure::of(&error) == Some(Failure::NotAdopted) => {
            Err(AdoptError::Refused(error.message))
        }
        Err(error) => Err(AdoptError::Unknown(error.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use makima_protocol::rpc::RpcError;
    use test_case::test_case;
    use ukai_protocol::{FAILED_CODE, NOT_ADOPTED_CODE};

    use super::*;

    #[test_case(ClientError::Daemon(RpcError::new(NOT_ADOPTED_CODE, "")), true ; "it_said_no")]
    #[test_case(ClientError::Daemon(RpcError::new(FAILED_CODE, "")), false ; "it_failed")]
    #[test_case(ClientError::Closed, false ; "it_hung_up")]
    fn only_a_refusal_leaves_the_session_here(answer: ClientError, refused: bool) {
        let outcome = outcome(Err(answer));
        assert_eq!(matches!(outcome, Err(AdoptError::Refused(_))), refused);
        assert_eq!(matches!(outcome, Err(AdoptError::Unknown(_))), !refused);
    }
}
