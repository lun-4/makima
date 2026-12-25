//! When a session may go over to a daemon, and what stays out meanwhile. The
//! switch itself is tested next to it, and all of it in `tests/daemon_workers`.

use std::sync::Arc;

use makima_protocol::session::{OpenParams, OpenReason, OpenSession};
use makima_storage::store::fault::FaultStore;
use makima_storage::store::{SqliteStore, Store, StoreError, install};

use super::Fixture;
use crate::session_host::custody::Asking;
use crate::session_host::handover::NOT_SAVED;
use crate::session_host::{
    Adoption, Custody, DAEMON_LEFT, DaemonDoor, DaemonLink, NOT_HERE, NotAdopted, SHARED_WORKER,
    Successor, TOO_LATE,
};
use crate::test_support::{HANG_GUARD, block_on_bounded};

pub(super) struct NoDaemon;

impl DaemonDoor for NoDaemon {
    fn knock(&self, _: &str) -> Result<Box<dyn Successor>, String> {
        Err(NOT_HERE.to_owned())
    }
}

/// A daemon whose answer to the lease is known.
#[derive(Clone)]
struct Answers {
    store: Arc<dyn Store>,
    adopts: bool,
}

impl DaemonDoor for Answers {
    fn knock(&self, _: &str) -> Result<Box<dyn Successor>, String> {
        Ok(Box::new(self.clone()))
    }
}

impl Successor for Answers {
    fn store(&self) -> Arc<dyn Store> {
        Arc::clone(&self.store)
    }

    fn adopt(&self, _: &Adoption) -> Result<(), NotAdopted> {
        match self.adopts {
            true => Ok(()),
            false => Err(NotAdopted::Unknown(DAEMON_LEFT.to_owned())),
        }
    }
}

fn linked() -> (Fixture, Arc<Custody>) {
    let fixture = Fixture::new();
    let custody = link(&fixture, Arc::new(NoDaemon), |_| {});
    (fixture, custody)
}

pub(super) fn link(
    fixture: &Fixture,
    door: Arc<dyn DaemonDoor>,
    leave: impl Fn(&'static str) + Send + Sync + 'static,
) -> Arc<Custody> {
    let custody = Arc::<Custody>::default();
    fixture.host.link_daemon(DaemonLink {
        custody: Arc::clone(&custody),
        door,
        leave: Box::new(leave),
        leave_with: Box::new(|_| {}),
    });
    custody
}

/// They would be lost with a worker that has to leave.
#[test]
fn records_that_are_not_saved_keep_the_session_here() {
    let fixture = Fixture::new();
    let broken = Arc::new(FaultStore::new(fixture.storage.store().unwrap()));
    install(&fixture.storage, Arc::clone(&broken) as Arc<dyn Store>);
    let daemons = Arc::new(SqliteStore::open(fixture.storage.path()).unwrap());
    let door = Answers {
        store: daemons,
        adopts: true,
    };
    let custody = link(&fixture, Arc::new(door), |_| {});
    let id = fixture.open(fixture.saved_blank());
    broken.fail_writes(Some(StoreError::Io(NOT_SAVED.to_owned())));
    fixture.live(id, |runtime| {
        runtime
            .session
            .manager
            .journal()
            .set_title(NOT_SAVED.to_owned());
    });

    fixture.host.toggle_handover().unwrap();

    let told = block_on_bounded(fixture.host.notice());
    assert!(told.text.contains(NOT_SAVED), "{}", told.text);
    assert!(!custody.is_daemons());
    broken.fail_writes(None);
}

#[test]
fn only_a_worker_process_hands_its_session_over() {
    let fixture = Fixture::new();
    fixture.open(fixture.blank());
    assert_eq!(fixture.host.toggle_handover(), Err(NOT_HERE.to_owned()));
}

/// The other one would go along, though nobody asked for it.
#[test]
fn a_worker_with_two_sessions_keeps_both() {
    let (fixture, _custody) = linked();
    fixture.open(fixture.blank());
    fixture.open(fixture.blank());
    assert_eq!(
        fixture.host.toggle_handover(),
        Err(SHARED_WORKER.to_owned())
    );
}

/// The daemon may go on with the session in another worker by then.
#[test]
fn no_tool_starts_in_a_worker_that_has_to_leave() {
    let fixture = Fixture::new();
    let store = Arc::new(SqliteStore::open(fixture.storage.path()).unwrap());
    let (leaving, left) = flume::bounded(1);
    let door = Answers {
        store,
        adopts: false,
    };
    link(&fixture, Arc::new(door), move |_| leaving.send(()).unwrap());
    let id = fixture.open(fixture.blank());

    fixture.host.toggle_handover().unwrap();

    left.recv_timeout(HANG_GUARD).unwrap();
    let held = fixture.live(id, |runtime| runtime.session.manager.hold_tools().is_err());
    assert!(held, "a tool could start");
}

#[test]
fn no_session_opens_while_it_is_decided_whose_the_worker_is() {
    let (fixture, custody) = linked();
    fixture.open(fixture.blank());
    assert!(matches!(custody.ask(), Asking::Asked(_)) && custody.begin());
    let open = || {
        block_on_bounded(fixture.host.open(OpenParams {
            session: OpenSession::New {
                model: None,
                id: None,
            },
            reason: OpenReason::Startup,
            in_place_of: None,
            beside: None,
            previous: None,
        }))
    };
    assert_eq!(open().unwrap_err().message, TOO_LATE);
    custody.settle(false);
    assert!(open().is_ok());
}
