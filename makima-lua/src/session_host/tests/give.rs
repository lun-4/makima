//! When a session is given up for another process. What becomes of it there is
//! tested in `ukai-tests/tests/daemon_workers`.

use std::collections::HashMap;
use std::sync::Arc;

use makima_agent::mcp::config::{
    McpConfig, McpServerStatus, RawServerConfig, RawStdioFields, RawTransport,
};
use makima_agent::mcp::start_with_config;
use makima_domain::id::MakimaId;
use makima_protocol::session::{GiveParams, Given};
use makima_storage::session_lock;
use makima_storage::store::fault::FaultStore;
use makima_storage::store::{Store, StoreError, install};

use super::Fixture;
use crate::session_host::{DAEMONS_ALREADY, NOT_LIVE_ERR, Refusal};
use crate::test_support::block_on_bounded;

const BROKEN: &str = "disk full";
const MISSING_PROGRAM: &str = "no-such-mcp-server";
const START_TIMEOUT_MS: u64 = 30_000;

fn give(fixture: &Fixture, session_id: MakimaId, now: bool) -> Result<Given, Refusal> {
    let params = GiveParams {
        session_id,
        stops_jobs: false,
        now,
    };
    block_on_bounded(fixture.host.give(params, async {}))
}

/// Another one opens it from the store, so it is there without a message too.
#[test]
fn a_blank_session_is_saved_and_released_and_the_others_go_on() {
    let fixture = Fixture::new();
    let id = fixture.open(fixture.blank());
    let other = fixture.open(fixture.blank());

    assert_eq!(give(&fixture, id, false), Ok(Given::default()));
    assert!(fixture.host.source(&id.to_string()).is_some());

    assert!(give(&fixture, id, true).unwrap().is_given);
    assert!(fixture.host.source(&id.to_string()).is_none());
    assert!(!fixture.payloads(id).is_empty());
    assert!(!session_lock::open_elsewhere(&fixture.storage, &id).unwrap());
    assert!(
        session_lock::claim(&fixture.storage, &id)
            .unwrap()
            .is_some()
    );
    fixture.live(other, |_| {});
    assert_eq!(give(&fixture, id, true).unwrap_err().message, NOT_LIVE_ERR);
}

#[test]
fn a_session_that_cannot_be_saved_stays_open() {
    let fixture = Fixture::new();
    let broken = Arc::new(FaultStore::new(fixture.storage.store().unwrap()));
    install(&fixture.storage, Arc::clone(&broken) as Arc<dyn Store>);
    let id = fixture.open(fixture.saved_blank());
    broken.fail_writes(Some(StoreError::Io(BROKEN.to_owned())));
    fixture.live(id, |runtime| {
        let journal = runtime.session.manager.journal();
        journal.set_title(BROKEN.to_owned());
    });

    let refusal = give(&fixture, id, true).unwrap_err();
    assert!(refusal.message.contains(BROKEN), "{}", refusal.message);

    fixture.live(id, |_| {});
    broken.fail_writes(None);
}

#[test]
fn a_worker_of_the_daemon_gives_nothing() {
    let fixture = Fixture::with(|ctx| ctx.is_daemons = true);
    let id = fixture.open(fixture.blank());
    assert_eq!(
        give(&fixture, id, true).unwrap_err().message,
        DAEMONS_ALREADY
    );
    fixture.live(id, |_| {});
}

/// Some can only run once, and the next owner of the session starts its own.
#[test]
fn servers_rest_while_no_session_is_open() {
    let transport = RawTransport::Stdio(RawStdioFields {
        command: vec![MISSING_PROGRAM.to_owned()],
        environment: HashMap::new(),
    });
    let server = RawServerConfig {
        enabled: true,
        timeout: START_TIMEOUT_MS,
        always_load: false,
        transport,
    };
    let config = McpConfig {
        mcp: HashMap::from([("server".to_owned(), server)]),
        ..McpConfig::default()
    };
    let servers = start_with_config(config).unwrap();
    let of_host = servers.clone();
    let fixture = Fixture::with(|ctx| ctx.mcp_handle = Some(of_host));
    let rests = || servers.reader().load().infos[0].status == McpServerStatus::Connecting;
    let (one, other) = (fixture.open(fixture.blank()), fixture.open(fixture.blank()));
    block_on_bounded(servers.ready());

    assert!(give(&fixture, one, true).unwrap().is_given);
    assert!(!rests(), "the other session has them");
    assert!(give(&fixture, other, true).unwrap().is_given);
    assert!(rests());

    fixture.open(fixture.blank());
    block_on_bounded(servers.ready());
    assert!(!rests());
}
