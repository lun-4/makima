//! Sessions as a client has them: by id, over either route.

use std::sync::Arc;
use std::thread;

use makima_agent::session::writer::StoredSession;
use makima_domain::id::MakimaId;
use makima_protocol::session::{
    CloseReason, OpenParams, OpenReason, OpenSession, OpenedSession, SessionEnd,
};
use makima_providers::Message;
use makima_storage::StateDir;
use makima_storage::session_lock;
use makima_storage::store::fault::FaultStore;
use makima_storage::store::{StoreError, StoreStatus, install};
use test_case::test_case;

use super::{HostEnd, Loopback, LuaPort, UNKNOWN_SESSION};
use crate::session_host::Refusal;
use crate::session_host::tests::{Fixture, hold_next_claim};
use crate::test_support::{HANG_GUARD, block_on_bounded, poll_until};

const PROMPT: &str = "kept";
const DRAFT: &str = "typed, not sent";
const TITLE: &str = "another title";

fn new_session() -> OpenParams {
    OpenParams {
        session: OpenSession::New { model: None },
        reason: OpenReason::Tab,
        in_place_of: None,
        beside: None,
    }
}

fn stored(id: MakimaId) -> OpenParams {
    OpenParams {
        session: OpenSession::Stored { id },
        ..new_session()
    }
}

/// A client of a worker with real sessions.
struct Connected {
    port: LuaPort,
    loopback: Option<Loopback>,
    worker: Fixture,
}

impl Connected {
    fn over(wire: bool) -> Self {
        let worker = Fixture::new();
        let loopback = wire.then(|| {
            let end = HostEnd::from(&worker.plugins).with_sessions(worker.host.clone());
            Loopback::spawn(end).unwrap()
        });
        let port = loopback.as_ref().map_or_else(
            || LuaPort::direct_on(worker.plugins.event_handle(), worker.host.clone()),
            Loopback::port,
        );
        Self {
            port,
            loopback,
            worker,
        }
    }

    fn open(&self, params: OpenParams) -> Result<OpenedSession, Refusal> {
        block_on_bounded(self.port.open_session(params))
    }

    fn close(&self, id: MakimaId, reason: CloseReason) -> Result<(), Refusal> {
        block_on_bounded(self.port.close_session(id, reason))
    }

    fn subscribe(&self, id: MakimaId) -> Result<super::SessionClient, String> {
        block_on_bounded(self.port.subscribe(id.to_string()))
    }

    /// A stored session with one message.
    fn saved(&self) -> MakimaId {
        let mut session = self.worker.blank();
        session.push_message(Message::user(PROMPT.into()));
        self.worker.host.rooted_for_test(session).id
    }

    fn runs(&self, id: MakimaId) -> bool {
        self.worker
            .live(id, |runtime| !runtime.session.runner_start_is_pending())
    }
}

fn is_free(storage: &StateDir, id: MakimaId) -> bool {
    session_lock::claim(storage, &id).unwrap().is_some()
}

#[test_case(false; "direct")]
#[test_case(true; "wire")]
fn session_opens_runs_closes_and_opens_again_by_id(wire: bool) {
    let client = Connected::over(wire);
    let id = client.saved();

    let opened = client.open(stored(id)).unwrap();

    assert_eq!(opened.session_id, id);
    assert!(opened.resumed);
    let session = client.subscribe(id).unwrap();
    let projection = session.projection().unwrap();
    assert_eq!(projection.root_agent_id(), Some(opened.root));
    let messages = &projection.root_history().unwrap().messages;
    assert_eq!(messages[0].user_text(), Some(PROMPT));
    assert!(!client.runs(id));
    client.port.activate_session(id.to_string());
    poll_until("the agents run", || client.runs(id).then_some(()));

    session.set_draft(Some(DRAFT.into()));
    client.close(id, CloseReason::Parked).unwrap();

    assert!(is_free(&client.worker.storage, id));
    let saved = client.worker.load(id);
    assert_eq!(saved.meta.input_draft.as_deref(), Some(DRAFT));
    assert_eq!(client.subscribe(id).err().unwrap(), UNKNOWN_SESSION);
    assert!(client.close(id, CloseReason::Parked).is_err());
    let again = client.open(stored(id)).unwrap();
    assert_eq!(again.root, opened.root);
}

#[test_case(false; "direct")]
#[test_case(true; "wire")]
fn unused_new_session_leaves_nothing_behind(wire: bool) {
    let client = Connected::over(wire);
    let opened = client.open(new_session()).unwrap();
    assert!(!opened.resumed);

    client
        .close(opened.session_id, CloseReason::Unused)
        .unwrap();

    let storage = &client.worker.storage;
    assert!(StoredSession::load(opened.session_id, storage).is_err());
    assert!(is_free(storage, opened.session_id));
}

#[test_case(false, true; "direct_open")]
#[test_case(false, false; "direct_stored")]
#[test_case(true, true; "wire_open")]
#[test_case(true, false; "wire_stored")]
fn session_is_deleted_by_id(wire: bool, open: bool) {
    let client = Connected::over(wire);
    let id = client.saved();
    if open {
        client.open(stored(id)).unwrap();
    }

    block_on_bounded(client.port.delete_session(id)).unwrap();

    assert!(StoredSession::load(id, &client.worker.storage).is_err());
    assert_eq!(client.subscribe(id).err().unwrap(), UNKNOWN_SESSION);
    assert!(client.open(stored(id)).is_err());
}

#[test_case(false; "direct")]
#[test_case(true; "wire")]
fn stored_sessions_are_listed_and_retitled(wire: bool) {
    let client = Connected::over(wire);
    let id = client.saved();

    let retitled = client.port.retitle_session(id, TITLE.into());
    block_on_bounded(retitled).unwrap();

    let rows = block_on_bounded(client.port.list_sessions(false)).unwrap();
    let rows: Vec<_> = rows
        .iter()
        .map(|row| (row.id, row.title.as_str()))
        .collect();
    assert_eq!(rows, [(id, TITLE)]);
}

#[test_case(false; "direct")]
#[test_case(true; "wire")]
fn unknown_session_has_nothing_to_follow(wire: bool) {
    let client = Connected::over(wire);
    let id = MakimaId::generate();
    assert_eq!(client.subscribe(id).err().unwrap(), UNKNOWN_SESSION);
    assert!(client.open(stored(id)).is_err());
}

/// The client words an outage itself, so it has to know one from a refusal.
#[test_case(false; "direct")]
#[test_case(true; "wire")]
fn refusal_tells_an_outage_apart(wire: bool) {
    let client = Connected::over(wire);
    let id = client.saved();
    let storage = &client.worker.storage;
    let foreign = session_lock::claim(storage, &id).unwrap().unwrap();
    let busy = client.open(stored(id)).unwrap_err();
    assert!(!busy.disconnected, "{busy:?}");
    foreign.release().unwrap();
    let fault = Arc::new(FaultStore::new(storage.store().unwrap()));
    install(storage, fault.clone());
    fault.set_status(Some(StoreStatus::Disconnected { since_ms: 1 }));
    fault.fail_reads(Some(StoreError::Disconnected));

    let refusal = client.open(stored(id)).unwrap_err();

    assert!(refusal.disconnected, "{refusal:?}");
    fault.fail_reads(None);
    fault.set_status(None);
}

/// A session that ends by itself says so to whoever follows it.
#[test_case(false; "direct")]
#[test_case(true; "wire")]
fn client_hears_why_a_session_stopped(wire: bool) {
    let client = Connected::over(wire);
    let id = client.saved();
    client.open(stored(id)).unwrap();
    let session = client.subscribe(id).unwrap();

    client.worker.host.lose_lease_for_test(id, false);

    let ended = poll_until("the client hears the end", || session.state().ended.clone());
    assert_eq!(ended, SessionEnd::LockLost);
}

/// Whoever followed the session before it was reopened in its own place hears
/// nothing of it any more, and what it still asks is answered.
#[test]
fn late_answer_for_a_replaced_session_does_not_reach_the_new_one() {
    let client = Connected::over(true);
    let id = client.saved();
    client.open(stored(id)).unwrap();
    client.port.activate_session(id.to_string());
    let old = client.subscribe(id).unwrap();
    let in_its_place = OpenParams {
        in_place_of: Some(id),
        ..stored(id)
    };

    let opened = client.open(in_its_place).unwrap();
    let new = client.subscribe(id).unwrap();
    let late = old.sync();
    old.set_title(TITLE.into());

    assert!(late.recv_timeout(HANG_GUARD).is_ok() || late.is_disconnected());
    new.sync().recv_timeout(HANG_GUARD).unwrap();
    let projection = new.projection().unwrap();
    assert_eq!(projection.root_agent_id(), Some(opened.root));
    assert_ne!(projection.title(), TITLE);
    assert!(new.is_empty());
}

/// Nobody is left to close what opens for a client that went away.
#[test]
fn session_that_opens_for_a_vanished_client_is_closed_again() {
    let mut client = Connected::over(true);
    let (entered, claim) = hold_next_claim(&client.worker.storage);
    let opened = client.port.open_session(new_session());
    let id = entered.recv_timeout(HANG_GUARD).unwrap();
    let loopback = client.loopback.take();

    let vanishing = thread::spawn(move || drop(loopback));
    claim.send(()).unwrap();
    vanishing.join().unwrap();

    assert!(block_on_bounded(opened).is_err());
    let storage = &client.worker.storage;
    assert!(StoredSession::load(id, storage).is_err());
    assert!(is_free(storage, id));
}

/// A client that goes without a word loses nothing it sent.
#[test]
fn sessions_of_a_vanished_client_are_saved_and_released() {
    let mut client = Connected::over(true);
    let id = client.saved();
    client.open(stored(id)).unwrap();
    client.port.activate_session(id.to_string());
    let session = client.subscribe(id).unwrap();
    session.set_draft(Some(DRAFT.into()));

    drop(client.loopback.take());

    let saved = client.worker.load(id);
    assert_eq!(saved.meta.input_draft.as_deref(), Some(DRAFT));
    assert!(is_free(&client.worker.storage, id));
}

#[test_case(false; "direct")]
#[test_case(true; "wire")]
fn shutdown_answers_once_everything_is_saved(wire: bool) {
    let client = Connected::over(wire);
    let id = client.saved();
    client.open(stored(id)).unwrap();
    let session = client.subscribe(id).unwrap();
    session.set_draft(Some(DRAFT.into()));

    let report = block_on_bounded(client.port.shutdown()).unwrap();

    assert!(report.unsaved.is_empty(), "{report:?}");
    let saved = client.worker.load(id);
    assert_eq!(saved.meta.input_draft.as_deref(), Some(DRAFT));
    assert!(is_free(&client.worker.storage, id));
    assert!(client.open(stored(id)).is_err());
}
