//! A worker's side of `/rc`: finds the daemon of this machine and offers it the worker's session.

use std::{process, sync::Arc, time::Duration};

use makima_protocol::hello::PROTOCOL_VERSION as WORKER_PROTOCOL_VERSION;
use makima_storage::{StateDir, halt::halt_at, store::LeaseToken};
use makima_store_remote::{ConnectError, RemoteStore};
use serde_json::Value;
use thiserror::Error;
use ukai_client::{Client, ClientError, Failure, find};
use ukai_protocol::{OfferedThread, Request, Takeover, ask};

const CLIENT_NAME: &str = "makima worker";
/// The daemon only writes one row meanwhile, and says hello to the worker.
pub const ADOPTION_TIMEOUT: Duration = Duration::from_secs(10);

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
    /// Of its command line, those that every worker of the session has to have.
    pub flags: Vec<String>,
}

/// A session that the daemon would take. It may wait for long until it is handed over, and keeps no
/// connection meanwhile: nobody would read what the daemon tells its clients, so that it hangs up.
pub struct Offered {
    state: StateDir,
    store: Arc<RemoteStore>,
    session: String,
    port: u16,
    token: String,
    flags: Vec<String>,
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
            state: self.state.clone(),
            // Never looked for again: a worker that got back would write to a session that another
            // one continues by then.
            store: Arc::new(RemoteStore::connect_once(&store_url, &store_token)?),
            session: session.to_owned(),
            port: self.port,
            token: self.token.clone(),
            flags: self.flags.clone(),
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
        let refused = |error: ClientError| AdoptError::Refused(error.to_string());
        let mut client = Client::connect(&self.state, CLIENT_NAME).map_err(refused)?;
        let request = Request::AdoptThread {
            thread: Box::new(OfferedThread {
                session: self.session.clone(),
                cwd: cwd.to_owned(),
                pid: process::id(),
                port: self.port,
                token: self.token.clone(),
                lease_token: lease.token.clone(),
                lease_pid: lease.pid,
                flags: self.flags.clone(),
            }),
        };
        client
            .wait_at_most(ADOPTION_TIMEOUT)
            .map_err(|error| refused(error.into()))?;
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
    use std::{
        fs,
        future::pending,
        io::{BufRead, BufReader, Write},
        net::{Ipv4Addr, TcpListener, TcpStream},
        thread,
    };

    use makima_protocol::rpc::{Message, Notification, Response, RpcError};
    use makima_storage::{lock::Lock, store::SqliteStore};
    use makima_store_remote::{discovery::HostId, protocol::STORE_PATH, server::serve_blocking};
    use serde_json::json;
    use test_case::test_case;
    use ukai_client::{DAEMON_FILE, DaemonFile, LOCK_FILE};
    use ukai_protocol::{EVENT, Event, FAILED_CODE, NOT_ADOPTED_CODE, PROTOCOL_VERSION, Welcome};

    use super::*;

    const TOKEN: &str = "token";
    const SESSION: &str = "CiH9VbhdECTNHWhseYhXf";

    #[test_case(ClientError::Daemon(RpcError::new(NOT_ADOPTED_CODE, "")), true ; "it_said_no")]
    #[test_case(ClientError::Daemon(RpcError::new(FAILED_CODE, "")), false ; "it_failed")]
    #[test_case(ClientError::Closed, false ; "it_hung_up")]
    fn only_a_refusal_leaves_the_session_here(answer: ClientError, refused: bool) {
        let outcome = outcome(Err(answer));
        assert_eq!(matches!(outcome, Err(AdoptError::Refused(_))), refused);
        assert_eq!(matches!(outcome, Err(AdoptError::Unknown(_))), !refused);
    }

    /// Takes the next client and answers a request of it with each of `answers`.
    fn attend(listener: &TcpListener, answers: &[Value]) -> TcpStream {
        let (mut stream, _) = listener.accept().unwrap();
        let requests = BufReader::new(stream.try_clone().unwrap()).lines();
        // Not the other way round, which would wait for one more request.
        for (answer, line) in answers.iter().zip(requests) {
            let Ok(Message::Request(request)) = Message::decode(&line.unwrap()) else {
                panic!("not a request");
            };
            let response = Message::Response(Response::result(request.id, answer).unwrap());
            stream
                .write_all(response.encode().unwrap().as_bytes())
                .unwrap();
        }
        stream
    }

    /// The daemon drops clients that do not read, and what it told them is still on its way here.
    #[test]
    fn a_daemon_that_hung_up_while_the_session_waited_still_takes_it() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(dir.path().to_path_buf());
        let served = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let store_url = format!("ws://{}{STORE_PATH}", served.local_addr().unwrap());
        let sessions = Arc::new(SqliteStore::open(dir.path()).unwrap());
        thread::spawn(move || serve_blocking(sessions, served, TOKEN.to_owned(), pending()));
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let file = DaemonFile {
            port: listener.local_addr().unwrap().port(),
            pid: process::id(),
            makima_version: String::new(),
            protocol_version: PROTOCOL_VERSION,
            worker_protocol_version: WORKER_PROTOCOL_VERSION,
            host_id: HostId::current().unwrap(),
            token: TOKEN.to_owned(),
        };
        let file = serde_json::to_vec(&file).unwrap();
        fs::write(dir.path().join(DAEMON_FILE), file).unwrap();
        let _running = Lock::acquire(&dir.path().join(LOCK_FILE)).unwrap();
        let (hang_up, hung_up) = flume::bounded::<()>(0);
        thread::spawn(move || {
            let welcome = json!(Welcome {
                protocol_version: PROTOCOL_VERSION,
                makima_version: String::new(),
                node: String::new(),
                device_token: None,
            });
            let takeover = json!(Takeover {
                store_url,
                store_token: TOKEN.to_owned(),
            });
            let mut waiting = attend(&listener, &[welcome.clone(), takeover]);
            let news = Notification::new(EVENT, &Event::ThreadsChanged).unwrap();
            let news = Message::Notification(news).encode().unwrap();
            // Nobody may be there to hear it.
            let _ = waiting.write_all(news.as_bytes());
            drop(waiting);
            drop(hang_up);
            attend(&listener, &[welcome, Value::Null]);
        });

        let offer = Offer {
            state,
            port: 1,
            token: TOKEN.to_owned(),
            flags: Vec::new(),
        };
        let offered = offer.make(SESSION).unwrap();
        let _ = hung_up.recv();
        let lease = LeaseToken {
            session_id: SESSION.to_owned(),
            token: TOKEN.to_owned(),
            pid: process::id(),
        };
        offered.adopt(&lease, "/").unwrap();
    }
}
