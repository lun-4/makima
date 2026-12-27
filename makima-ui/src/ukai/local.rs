//! The sessions that the daemon of this machine has, as tabs of makima. Such a
//! tab is what one is after `/rc`: the thread goes on without it, and when the
//! daemon is gone, the tab says so.

use std::collections::HashSet;
use std::convert::Infallible;
use std::io::BufReader;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_lua::{Frontend, Passage};
use makima_storage::StateDir;
use makima_storage::halt::halt_at;
use makima_storage::session_lock;
use ukai_client::{Client, ClientError, Given, NoDaemon, give, has_worker, may_give, threads_here};
use ukai_protocol::{FirstRun, GivenThread};

use crate::workers::TabWorker;

use super::daemon::setup;

/// What the other clients of a thread call makima.
const CLIENT_NAME: &str = "tui";
const ENDS_WITH: &str =
    "ends with the first worker that it starts for the session, and /yolo stays";

/// The daemon of this machine. Clones share what goes to it with a session.
#[derive(Clone)]
pub struct LocalDaemon {
    state: StateDir,
    run: Arc<RunFlags>,
}

/// How the user started makima, for the workers of a session that goes to the
/// daemon.
#[derive(Default)]
pub struct RunFlags {
    /// For every worker of it.
    pub lasting: Vec<String>,
    /// For the first one alone, as the environment.
    pub first: FirstRun,
}

/// A thread that a tab can show.
pub struct DaemonThread {
    pub worker: TabWorker,
    /// Where it began.
    pub cwd: PathBuf,
}

impl LocalDaemon {
    pub fn new(state: StateDir, run: RunFlags) -> Self {
        Self {
            state,
            run: Arc::new(run),
        }
    }

    /// What ends with the first worker that the daemon has for a session.
    pub(crate) fn ends_with(&self) -> Option<String> {
        let flags = &self.run.first.flags;
        (!flags.is_empty()).then(|| format!("{} {ENDS_WITH}", flags.join(" and ")))
    }

    /// Whether the daemon would take {session}. Blocks.
    pub(crate) fn would_take(&self, session: MakimaId) -> Result<(), String> {
        may_give(&self.state, CLIENT_NAME, &session.to_string()).map_err(|error| error.to_string())
    }

    /// Has the daemon open {session}, which is saved and released. Blocks until
    /// it did.
    pub(crate) fn hand_over(&self, session: MakimaId, cwd: String) -> Given {
        let RunFlags { lasting, first } = &*self.run;
        let thread = GivenThread {
            session: session.to_string(),
            cwd,
            flags: lasting.clone(),
            first: first.clone(),
        };
        halt_at("given");
        give(&self.state, CLIENT_NAME, thread)
    }

    /// Connects to the worker of {session}, which the daemon starts if there is
    /// none. `None` when the session is not the daemon's, so that it can be
    /// opened here: whether that works is up to its lease. Blocks.
    pub fn attach(&self, session: MakimaId) -> Result<Option<DaemonThread>, String> {
        let id = session.to_string();
        let threads = match threads_here(&self.state, CLIENT_NAME) {
            Ok(threads) => threads,
            Err(ClientError::NoDaemon(none)) => {
                // Its workers are gone too, and did not release their leases.
                if matches!(none, NoDaemon::Stale) {
                    session_lock::await_stale(&self.state, &session, None)
                        .map_err(|error| error.to_string())?;
                }
                return Ok(None);
            }
            // It may be the one that has the session, or be about to end.
            Err(error) => {
                let held = session_lock::await_stale(&self.state, &session, None)
                    .and_then(|()| session_lock::open_elsewhere(&self.state, &session));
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
            state: self.state.clone(),
            machine: thread.machine,
            thread: id,
            here: Mutex::new(Some(here)),
        };
        let frontend = Frontend::through(Arc::new(way), gone).map_err(|error| error.to_string())?;
        Ok(Some(DaemonThread {
            worker: TabWorker {
                frontend,
                setup: setup(),
            },
            cwd: thread.cwd.into(),
        }))
    }

    /// The sessions that workers of the daemon have now. Blocks.
    pub(crate) fn running(&self) -> HashSet<String> {
        let threads = threads_here(&self.state, CLIENT_NAME).unwrap_or_default();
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
}

impl Passage for Way {
    fn open(&self) -> Result<(BufReader<TcpStream>, TcpStream), String> {
        Client::connect(&self.state, CLIENT_NAME)
            .and_then(|client| client.open(&self.machine, &self.thread))
            .map_err(|error| {
                self.here.lock_unpoisoned().take();
                error.to_string()
            })
    }
}
