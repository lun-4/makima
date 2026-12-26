//! The sessions that the daemon of this machine has, as tabs of makima. Such a
//! tab is what one is after `/rc`: the thread goes on without it, and when the
//! daemon is gone, the tab says so.

use std::collections::HashSet;
use std::convert::Infallible;
use std::io::BufReader;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_lua::{Frontend, Passage};
use makima_storage::StateDir;
use makima_storage::session_lock;
use ukai_client::{Client, ClientError, NoDaemon, has_worker, threads_here};

use crate::workers::TabWorker;

use super::daemon::{Elsewhere, setup};

/// What the other clients of a thread call makima.
const CLIENT_NAME: &str = "tui";

#[derive(Clone)]
pub struct LocalDaemon(StateDir);

/// A thread that a tab can show.
pub struct DaemonThread {
    pub worker: TabWorker,
    /// Where it began.
    pub cwd: PathBuf,
}

impl LocalDaemon {
    pub fn new(state: StateDir) -> Self {
        Self(state)
    }

    /// Connects to the worker of {session}, which the daemon starts if there is
    /// none. `None` when the session is not the daemon's, so that it can be
    /// opened here: whether that works is up to its lease. Blocks.
    pub fn attach(&self, session: MakimaId) -> Result<Option<DaemonThread>, String> {
        let id = session.to_string();
        let threads = match threads_here(&self.0, CLIENT_NAME) {
            Ok(threads) => threads,
            Err(ClientError::NoDaemon(none)) => {
                // Its workers are gone too, and did not release their leases.
                if matches!(none, NoDaemon::Stale) {
                    session_lock::await_stale(&self.0, &session, None)
                        .map_err(|error| error.to_string())?;
                }
                return Ok(None);
            }
            // It may be the one that has the session.
            Err(error) => {
                let held = session_lock::open_elsewhere(&self.0, &session);
                return match held.map_err(|error| error.to_string())? {
                    true => Err(format!("{}: {error}", session_lock::OPEN_ELSEWHERE_MSG)),
                    false => Ok(None),
                };
            }
        };
        let Some(thread) = threads.into_iter().find(|thread| thread.id == id) else {
            return Ok(None);
        };
        let (here, gone) = flume::bounded(0);
        let way = Way {
            state: self.0.clone(),
            machine: thread.machine,
            thread: id,
            here: Mutex::new(Some(here)),
            was_asked: AtomicBool::new(false),
        };
        let frontend = Frontend::through(Arc::new(way), gone).map_err(|error| error.to_string())?;
        Ok(Some(DaemonThread {
            worker: TabWorker {
                frontend,
                setup: setup(),
                process: Arc::new(Elsewhere),
            },
            cwd: thread.cwd.into(),
        }))
    }

    /// The sessions that workers of the daemon have now. Blocks.
    pub(crate) fn running(&self) -> HashSet<String> {
        let threads = threads_here(&self.0, CLIENT_NAME).unwrap_or_default();
        let running = threads.into_iter().filter(has_worker);
        running.map(|thread| thread.id).collect()
    }
}

/// To a thread, until the daemon does not let the tab through once.
struct Way {
    state: StateDir,
    machine: String,
    thread: String,
    here: Mutex<Option<flume::Sender<Infallible>>>,
    /// The user opens a thread once. After that the tab comes back by itself.
    was_asked: AtomicBool,
}

impl Passage for Way {
    fn open(&self) -> Result<(BufReader<TcpStream>, TcpStream), String> {
        Client::connect(&self.state, CLIENT_NAME)
            .and_then(|client| {
                let by_user = !self.was_asked.swap(true, Ordering::AcqRel);
                client.open(&self.machine, &self.thread, by_user)
            })
            .map_err(|error| {
                self.here.lock_unpoisoned().take();
                error.to_string()
            })
    }
}
