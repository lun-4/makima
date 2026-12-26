//! What the worker remembers for its clients.

use makima_protocol::state::StateGetParams;
use makima_storage::store::fault::FaultStore;
use makima_storage::store::{StoreError, install};

use super::*;

#[test]
fn prompts_of_a_store_that_is_away_are_refused_and_not_empty() {
    let fixture = Fixture::new();
    let fault = Arc::new(FaultStore::new(fixture.storage.store().unwrap()));
    install(&fixture.storage, fault.clone());
    fault.fail_reads(Some(StoreError::Disconnected));
    let read = fixture
        .host
        .state_get(StateGetParams::InputHistory { limit: 1 });
    let refusal = block_on_bounded(read).unwrap_err();
    assert_eq!(refusal.message, StoreError::Disconnected.to_string());
}
