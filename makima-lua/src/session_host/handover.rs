//! `/rc`: the session of this worker goes on under the daemon of this machine.
//! The process stays the same. What changes is whose it is, and that it saves
//! through the daemon.
//!
//! Until the daemon hears of the lease, everything can go back. Once it may
//! have the lease, the worker belongs to it or leaves: two never go on with one
//! session.

use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use futures_lite::future::{or, pending};
use makima_agent::session::SessionPersistence;
use makima_agent::{CancelToken, ToolHold};
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_protocol::ui::NoticeLevel;
use makima_storage::halt::halt_at;
use makima_storage::session_lock::{self, HEARTBEAT_INTERVAL};
use makima_storage::store::{LeaseToken, Store, StoreError, StoreStatus, SwapStore};
use tracing::{error, info, warn};

use super::custody::{Asking, Custody};
use super::{HostTasks, SessionHost};

pub const NOT_HERE: &str = "only a session of the makima TUI can go to the daemon";
pub const DAEMONS_ALREADY: &str = "the ukai daemon runs this session already";
pub const TOO_LATE: &str = "the ukai daemon is taking the session over right now";
pub const SHARED_WORKER: &str =
    "another tab shares the worker of this session; close that tab first, then run /rc again";
pub const HANDED_OVER: &str =
    "the ukai daemon runs this session now; it goes on when you leave makima";
pub const CALLED_OFF: &str = "the session stays with this makima";
pub const NOT_HANDED_OVER: &str = "the session was not handed over";
pub const DAEMON_LEFT: &str = "the ukai daemon is gone";
const SESSION_LEFT: &str = "it is not open any more";
pub(super) const NOT_SAVED: &str = "it could not be saved";
const STORE_BUSY: &str = "its storage did not come to rest";
const LEASE_GONE: &str = "another makima has it";
const CLAIM_LATE: &str = "the daemon did not answer in time";
const OTHER_SESSION: &str = "another session that opens or closes";
const HANDOVER_LOST: &str = "nobody knows whether the daemon has the session, leaving it to it";
/// How often a tab looks again for what no event tells of.
const RECHECK: Duration = Duration::from_millis(200);
#[cfg(not(test))]
const SAVE_LIMIT: Duration = Duration::from_secs(10);
#[cfg(test)]
const SAVE_LIMIT: Duration = Duration::from_millis(200);
/// Together these stay below the time after which a lease looks stale.
const HOLD_LIMIT: Duration = Duration::from_secs(2);
const CLAIM_LIMIT: Duration = Duration::from_secs(2);

/// The way to the daemon of this machine. Every method blocks.
pub trait DaemonDoor: Send + Sync {
    /// Finds the daemon, and asks whether it would take {session}.
    fn knock(&self, session: &str) -> Result<Box<dyn Successor>, String>;
}

/// A daemon that would take the session.
pub trait Successor: Send + Sync {
    /// makima.db as the daemon serves it.
    fn store(&self) -> Arc<dyn Store>;
    /// Tells the daemon the lease, so that it can take the session over.
    fn adopt(&self, adoption: &Adoption) -> Result<(), NotAdopted>;
}

pub struct Adoption {
    pub lease: LeaseToken,
    pub cwd: String,
}

#[derive(Debug)]
pub enum NotAdopted {
    /// The daemon does not have the session, for sure.
    Refused(String),
    /// It may have the session, or get it when it starts again.
    Unknown(String),
}

/// What a worker process knows of daemons.
pub struct DaemonLink {
    pub custody: Arc<Custody>,
    pub door: Arc<dyn DaemonDoor>,
    /// Has the worker leave with the given reason.
    pub leave: Box<dyn Fn(&'static str) + Send + Sync>,
    /// Has the worker leave once the given store, the daemon's, is gone.
    pub leave_with: Box<dyn Fn(Arc<dyn Store>) + Send + Sync>,
}

/// How a switch ended.
enum Switched {
    /// The daemon has the session. Holds the store from before.
    Over(Arc<dyn Store>),
    Back(String),
    /// The daemon may have it.
    Lost(String),
}

enum NotReady {
    Waiting(Vec<String>),
    Never(&'static str),
}

/// Everything of the session that has to come to rest.
struct AtRest {
    tools: ToolHold,
    writer: SessionPersistence,
    adoption: Adoption,
}

impl SessionHost {
    /// Once, before clients come.
    pub fn link_daemon(&self, link: DaemonLink) {
        let _ = self.0.daemon.set(link);
    }

    pub(crate) fn custody(&self) -> Option<&Arc<Custody>> {
        self.0.daemon.get().map(|link| &link.custody)
    }

    /// Hands the session of this worker to the daemon, or calls that off when it
    /// is under way. The outcome follows as a notice.
    pub(crate) fn toggle_handover(&self) -> Result<(), String> {
        let custody = self.custody().ok_or(NOT_HERE)?;
        let session = {
            let runtimes = self.0.runtimes.lock_unpoisoned();
            let mut ids = runtimes.keys().copied();
            match (ids.next(), ids.next()) {
                (Some(only), None) => only,
                (Some(_), Some(_)) => return Err(SHARED_WORKER.to_owned()),
                (None, _) => return Err(format!("{NOT_HANDED_OVER}: {SESSION_LEFT}")),
            }
        };
        match custody.ask() {
            Asking::Asked(cancelled) => {
                let host = self.clone();
                smol::spawn(async move { host.hand_over(session, cancelled).await }).detach();
                Ok(())
            }
            // Its own task tells the user.
            Asking::CalledOff => Ok(()),
            Asking::TooLate => Err(TOO_LATE.to_owned()),
            Asking::Daemons => Err(DAEMONS_ALREADY.to_owned()),
        }
    }

    async fn hand_over(&self, session: MakimaId, cancelled: CancelToken) {
        // What it answers with the switch comes before the trigger, which goes
        // when the switch begins.
        let handing = async { Some(self.try_hand_over(session).await) };
        let outcome = or(handing, async {
            cancelled.cancelled().await;
            None
        })
        .await;
        match outcome {
            Some(Ok(switching)) => switching.await,
            Some(Err(reason)) => {
                let link = self.0.daemon.get();
                if link.is_some_and(|link| link.custody.call_off()) {
                    warn!(%session, reason, "{NOT_HANDED_OVER}");
                    let text = format!("{NOT_HANDED_OVER}: {reason}");
                    self.tell(Some(session), NoticeLevel::Error, text);
                }
            }
            None => self.tell(Some(session), NoticeLevel::Info, CALLED_OFF.to_owned()),
        }
    }

    /// Gets as far as nothing has to be undone for. The task that comes out
    /// switches, and tells the user.
    async fn try_hand_over(&self, session: MakimaId) -> Result<smol::Task<()>, String> {
        let host = self.clone();
        let name = session.to_string();
        let successor = smol::unblock(move || {
            let link = host.0.daemon.get().ok_or(NOT_HERE)?;
            link.door.knock(&name)
        })
        .await?;
        halt_at("asked");
        let AtRest {
            tools,
            writer,
            adoption,
        } = or(self.at_rest(session), async {
            gone(successor.store()).await;
            Err(DAEMON_LEFT.to_owned())
        })
        .await?;
        halt_at("quiet");
        let saved = or(
            async { writer.settle().await.map_err(|error| error.to_string()) },
            async {
                smol::Timer::after(SAVE_LIMIT).await;
                Err(NOT_SAVED.to_owned())
            },
        );
        saved.await?;
        halt_at("saved");
        if !self.begin_switch()? {
            // Called off, which ends this.
            return pending().await;
        }
        let host = self.clone();
        Ok(smol::unblock(move || {
            host.switch(session, &*successor, &adoption, tools);
        }))
    }

    /// False when it was called off. No session opens from here on.
    fn begin_switch(&self) -> Result<bool, String> {
        let tasks = self.0.tasks.lock_unpoisoned();
        let alone = self.0.runtimes.lock_unpoisoned().len() == 1;
        if tasks.shut_down || is_opening(&tasks) || !alone {
            return Err(OTHER_SESSION.to_owned());
        }
        Ok(self.custody().is_some_and(|custody| custody.begin()))
    }

    /// Waits for the first moment without a tool call under way anywhere, and
    /// keeps it that way.
    async fn at_rest(&self, session: MakimaId) -> Result<AtRest, String> {
        loop {
            let changed = {
                let runtimes = self.0.runtimes.lock_unpoisoned();
                let runtime = runtimes.get(&session).ok_or(SESSION_LEFT)?;
                runtime.session.manager.tools_changed()
            };
            match self.rest(session) {
                Ok(at_rest) => return Ok(at_rest),
                Err(NotReady::Never(reason)) => return Err(reason.to_owned()),
                Err(NotReady::Waiting(calls)) => {
                    if let Some(custody) = self.custody() {
                        custody.show_waiting(calls);
                    }
                }
            }
            or(changed, async {
                smol::Timer::after(RECHECK).await;
            })
            .await;
        }
    }

    fn rest(&self, session: MakimaId) -> Result<AtRest, NotReady> {
        let tasks = self.0.tasks.lock_unpoisoned();
        if tasks.shut_down {
            return Err(NotReady::Never(SESSION_LEFT));
        }
        let busy = is_opening(&tasks) || tasks.retiring.iter().any(|(task, _)| !task.is_finished());
        let runtimes = self.0.runtimes.lock_unpoisoned();
        let runtime = runtimes
            .get(&session)
            .filter(|runtime| !runtime.has_ended())
            .ok_or(NotReady::Never(SESSION_LEFT))?;
        if busy || runtimes.len() > 1 {
            return Err(NotReady::Waiting(vec![OTHER_SESSION.to_owned()]));
        }
        let storage = &self
            .0
            .ctx
            .as_ref()
            .ok_or(NotReady::Never(NOT_HERE))?
            .storage;
        let lease = session_lock::held(storage, &session).ok_or(NotReady::Never(LEASE_GONE))?;
        let tools = runtime
            .session
            .manager
            .hold_tools()
            .map_err(NotReady::Waiting)?;
        // The daemon opens it from the store, also one without a message.
        runtime.session.manager.journal().save_held();
        Ok(AtRest {
            tools,
            writer: runtime.checkpoint.clone(),
            adoption: Adoption {
                lease,
                cwd: runtime.projection().cwd().to_owned(),
            },
        })
    }

    /// Blocks. The user hears how it went.
    fn switch(
        &self,
        session: MakimaId,
        successor: &dyn Successor,
        adoption: &Adoption,
        tools: ToolHold,
    ) {
        let (Some(link), Some(ctx)) = (self.0.daemon.get(), &self.0.ctx) else {
            return;
        };
        let started = Instant::now();
        let switched = match ctx.storage.swap_store() {
            Ok(store) => switch(&store, successor, adoption, &link.custody),
            Err(error) => {
                link.custody.settle(false);
                Switched::Back(error.to_string())
            }
        };
        let elapsed_ms = started.elapsed().as_millis() as u64;
        match switched {
            Switched::Over(before) => {
                info!(%session, elapsed_ms, "the daemon has the session");
                (link.leave_with)(successor.store());
                // Closes makima.db here.
                drop(before);
                drop(tools);
                halt_at("released");
                self.tell(Some(session), NoticeLevel::Info, HANDED_OVER.to_owned());
            }
            Switched::Back(reason) => {
                warn!(%session, elapsed_ms, reason, "{NOT_HANDED_OVER}");
                drop(tools);
                let text = format!("{NOT_HANDED_OVER}: {reason}");
                self.tell(Some(session), NoticeLevel::Error, text);
            }
            Switched::Lost(reason) => {
                error!(%session, elapsed_ms, reason, "{HANDOVER_LOST}");
                // No tool starts in a session that may be somebody else's.
                std::mem::forget(tools);
                (link.leave)(DAEMON_LEFT);
            }
        }
    }
}

fn is_opening(tasks: &HostTasks) -> bool {
    tasks.openings.iter().any(|task| !task.is_finished())
}

/// Resolves once {store} is out of reach.
async fn gone(store: Arc<dyn Store>) {
    loop {
        let changed = store.subscribe_status();
        if matches!(store.status(), StoreStatus::Disconnected { .. }) {
            return;
        }
        changed.await;
    }
}

/// Moves the lease to the daemon, and everybody in this process to its store.
/// Nobody reaches any store meanwhile. The custody is settled before they do.
fn switch(
    store: &SwapStore,
    successor: &dyn Successor,
    adoption: &Adoption,
    custody: &Custody,
) -> Switched {
    let Some(hold) = store.hold(HOLD_LIMIT) else {
        custody.settle(false);
        return Switched::Back(STORE_BUSY.to_owned());
    };
    halt_at("held");
    let (old, new, lease) = (hold.store(), successor.store(), &adoption.lease);
    let back = |reason: String| {
        // Before the daemon loses its connection, and with that lets go of what
        // was claimed over it.
        match old.claim(&lease.session_id, lease.pid, Some(lease)) {
            Ok(Some(_)) => {}
            Ok(None) => error!(session = lease.session_id, "{LEASE_GONE}"),
            Err(error) => error!(session = lease.session_id, %error, "lease not taken back yet"),
        }
        custody.settle(false);
        Switched::Back(reason)
    };
    match claim_in_time(&new, lease) {
        Ok(true) => {}
        Ok(false) => return back(LEASE_GONE.to_owned()),
        Err(reason) => return back(reason),
    }
    halt_at("claimed");
    let adopted = beating(&*new, lease, || successor.adopt(adoption));
    let switched = match adopted {
        Ok(()) => {
            halt_at("adopted");
            Switched::Over(hold.swap(new))
        }
        Err(NotAdopted::Refused(reason)) => return back(reason),
        Err(NotAdopted::Unknown(reason)) => {
            hold.swap(new);
            Switched::Lost(reason)
        }
    };
    let left = custody.settle(true);
    // The daemon may have died after it said yes, and tools wait for what comes out of this.
    let died = || {
        matches!(
            successor.store().schema_version(),
            Err(StoreError::Disconnected)
        )
    };
    if matches!(switched, Switched::Over(_)) && (left || died()) {
        return Switched::Lost(DAEMON_LEFT.to_owned());
    }
    switched
}

/// Whether {store} has the lease for its connection now. An answer that comes
/// late is no use: the lease would look stale by then.
fn claim_in_time(store: &Arc<dyn Store>, lease: &LeaseToken) -> Result<bool, String> {
    let (reply, claimed) = mpsc::sync_channel(1);
    let (store, lease) = (Arc::clone(store), lease.clone());
    thread::spawn(move || {
        let _ = reply.send(store.claim(&lease.session_id, lease.pid, Some(&lease)));
    });
    match claimed.recv_timeout(CLAIM_LIMIT) {
        Ok(Ok(won)) => Ok(won.is_some()),
        Ok(Err(StoreError::Disconnected)) => Err(DAEMON_LEFT.to_owned()),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err(CLAIM_LATE.to_owned()),
    }
}

/// Keeps {lease} fresh on {store} while {work} runs.
fn beating<T: Send>(store: &dyn Store, lease: &LeaseToken, work: impl FnOnce() -> T + Send) -> T {
    thread::scope(|scope| {
        let (working, done) = mpsc::channel::<()>();
        scope.spawn(move || {
            while done.recv_timeout(HEARTBEAT_INTERVAL) == Err(mpsc::RecvTimeoutError::Timeout) {
                if let Err(error) = store.heartbeat(lease) {
                    warn!(%error, "session lease heartbeat failed during the handover");
                }
            }
        });
        let result = work();
        drop(working);
        result
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use makima_storage::StateDir;
    use makima_storage::store::fault::FaultStore;
    use makima_storage::store::{SqliteStore, install};
    use tempfile::TempDir;

    use super::*;

    const SESSION: &str = "CiH9VbhdECTNHWhseYhXf";
    const PID: u32 = 7;
    const REASON: &str = "no room";
    const DAEMON: &str = "daemon";

    /// The daemon's connection, which holds leases under a name of its own.
    struct Fake {
        store: Arc<dyn Store>,
        answer: Mutex<Option<Result<(), NotAdopted>>>,
        /// Looks at the worker while it waits for the answer.
        meanwhile: Box<dyn Fn() + Send + Sync>,
    }

    impl Successor for Fake {
        fn store(&self) -> Arc<dyn Store> {
            Arc::clone(&self.store)
        }

        fn adopt(&self, _: &Adoption) -> Result<(), NotAdopted> {
            (self.meanwhile)();
            self.answer.lock_unpoisoned().take().expect("asked once")
        }
    }

    struct Fixture {
        _dir: TempDir,
        state: StateDir,
        old: Arc<dyn Store>,
        new: Arc<dyn Store>,
        lease: LeaseToken,
        custody: Arc<Custody>,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let open = || Arc::new(SqliteStore::open(dir.path()).unwrap()) as Arc<dyn Store>;
            let (old, new) = (open(), open());
            let state = StateDir::from_path(dir.path().to_path_buf());
            install(&state, Arc::clone(&old));
            let lease = old.claim(SESSION, PID, None).unwrap().unwrap();
            let custody = Arc::<Custody>::default();
            assert!(matches!(custody.ask(), Asking::Asked(_)));
            assert!(custody.begin());
            Self {
                _dir: dir,
                state,
                old,
                new,
                lease,
                custody,
            }
        }

        fn switch(
            &self,
            answer: Result<(), NotAdopted>,
            meanwhile: impl Fn() + Send + Sync + 'static,
        ) -> Switched {
            let fake = Fake {
                store: Arc::clone(&self.new),
                answer: Mutex::new(Some(answer)),
                meanwhile: Box::new(meanwhile),
            };
            let adoption = Adoption {
                lease: self.lease.clone(),
                cwd: String::new(),
            };
            let store = self.state.swap_store().unwrap();
            switch(&store, &fake, &adoption, &self.custody)
        }

        fn is_on(&self, store: &Arc<dyn Store>) -> bool {
            let swap = self.state.swap_store().unwrap();
            Arc::ptr_eq(&swap.hold(HOLD_LIMIT).unwrap().store(), store)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            makima_storage::store::uninstall(&self.state);
        }
    }

    #[test]
    fn nobody_writes_before_the_daemon_answered() {
        let fixture = Fixture::new();
        let store = fixture.state.swap_store().unwrap();
        let custody = Arc::clone(&fixture.custody);
        let switched = fixture.switch(Ok(()), move || {
            assert!(store.hold(Duration::ZERO).is_none(), "calls get through");
            assert!(custody.is_deciding());
        });
        assert!(matches!(switched, Switched::Over(old) if Arc::ptr_eq(&old, &fixture.old)));
        assert!(fixture.is_on(&fixture.new));
        assert!(fixture.custody.is_daemons());
    }

    #[test]
    fn a_refusal_puts_everything_back() {
        let fixture = Fixture::new();
        let refused = Err(NotAdopted::Refused(REASON.to_owned()));
        let switched = fixture.switch(refused, || {});
        assert!(matches!(switched, Switched::Back(reason) if reason == REASON));
        assert!(fixture.is_on(&fixture.old));
        assert!(!fixture.custody.is_daemons() && !fixture.custody.is_deciding());
    }

    /// The server lets go of what a connection that ended had claimed.
    #[test]
    fn a_refused_lease_is_not_the_daemons_any_more() {
        let dir = tempfile::tempdir().unwrap();
        let old = Arc::new(SqliteStore::open(dir.path()).unwrap());
        let lease = old.claim(SESSION, PID, None).unwrap().unwrap();
        let store = {
            let state = StateDir::from_path(dir.path().to_path_buf());
            install(&state, Arc::clone(&old) as Arc<dyn Store>);
            state
        };
        old.claim_as(SESSION, PID, Some(&lease), DAEMON).unwrap();
        let custody = Custody::default();
        assert!(matches!(custody.ask(), Asking::Asked(_)) && custody.begin());
        let fake = Fake {
            store: Arc::clone(&old) as Arc<dyn Store>,
            answer: Mutex::new(Some(Err(NotAdopted::Refused(REASON.to_owned())))),
            meanwhile: Box::new({
                let (old, lease) = (Arc::clone(&old), lease.clone());
                move || {
                    old.claim_as(SESSION, PID, Some(&lease), DAEMON).unwrap();
                }
            }),
        };
        let adoption = Adoption {
            lease: lease.clone(),
            cwd: String::new(),
        };
        switch(&store.swap_store().unwrap(), &fake, &adoption, &custody);
        old.release_as(&lease, DAEMON).unwrap();
        assert!(
            old.open_elsewhere(SESSION, None).unwrap(),
            "it is still held"
        );
        makima_storage::store::uninstall(&store);
    }

    /// It may be the daemon's by now, so nothing goes back.
    #[test]
    fn without_an_answer_the_worker_is_the_daemons() {
        let fixture = Fixture::new();
        let unknown = Err(NotAdopted::Unknown(REASON.to_owned()));
        assert!(matches!(fixture.switch(unknown, || {}), Switched::Lost(_)));
        assert!(fixture.is_on(&fixture.new));
        assert!(fixture.custody.is_daemons());
    }

    #[test]
    fn a_daemon_that_left_before_it_was_over_has_the_worker_leave() {
        let fixture = Fixture::new();
        let custody = Arc::clone(&fixture.custody);
        let switched = fixture.switch(Ok(()), move || {
            custody.owner_came();
            assert!(!custody.owner_left());
        });
        assert!(matches!(switched, Switched::Lost(_)));
    }

    /// The worker did not notice yet that the owner's connection is gone. A tool that waits would
    /// start the moment this says that all went well.
    #[test]
    fn a_daemon_that_died_after_it_said_yes_has_the_worker_leave() {
        let fixture = Fixture::new();
        let daemons = Arc::new(FaultStore::new(Arc::clone(&fixture.new)));
        let fake = Fake {
            store: Arc::clone(&daemons) as Arc<dyn Store>,
            answer: Mutex::new(Some(Ok(()))),
            meanwhile: Box::new(move || daemons.fail_reads(Some(StoreError::Disconnected))),
        };
        let adoption = Adoption {
            lease: fixture.lease.clone(),
            cwd: String::new(),
        };
        let store = fixture.state.swap_store().unwrap();
        let switched = switch(&store, &fake, &adoption, &fixture.custody);
        assert!(matches!(switched, Switched::Lost(reason) if reason == DAEMON_LEFT));
    }

    #[test]
    fn a_session_that_somebody_took_stays_where_it_is() {
        let fixture = Fixture::new();
        fixture.old.release(&fixture.lease).unwrap();
        let other = fixture.old.claim(SESSION, PID + 1, None).unwrap().unwrap();
        let switched = fixture.switch(Ok(()), || {
            panic!("the daemon hears of a lease that is gone")
        });
        assert!(matches!(switched, Switched::Back(reason) if reason == LEASE_GONE));
        assert!(fixture.is_on(&fixture.old));
        fixture.old.release(&other).unwrap();
    }
}
