//! Whether a stored log can be loaded, without keeping its history.

use serde::de::DeserializeOwned;

use super::{LOG_FORMAT_VERSION, SessionError, load_records, session_error};
use crate::session_state::SessionStateView;
use crate::store::{LOAD_PAGE_BYTES, Store, StoredRecord};

/// Loads each page on its own, behind the header record, and drops it. `false`
/// when only a full load can tell: a page alone does not load, as with a
/// rewind to a message of an earlier page, or the log has an older format.
pub(super) fn pages_load<M, U, T>(store: &dyn Store, id: &str) -> Result<bool, SessionError>
where
    M: DeserializeOwned,
    U: DeserializeOwned + Default,
    T: DeserializeOwned,
{
    let mut header: Option<StoredRecord> = None;
    let mut state = Vec::new();
    let mut agent_revisions = Vec::new();
    let mut after = None;
    loop {
        let page = store
            .records(id, after, LOAD_PAGE_BYTES)
            .map_err(session_error)?;
        if page.log_version != LOG_FORMAT_VERSION {
            return Ok(false);
        }
        let lines = header.iter().chain(&page.records);
        let lines = lines.map(|record| record.payload.as_bytes());
        let Ok(session) = load_records::<M, U, T>(lines, id) else {
            return Ok(false);
        };
        state.extend(session.state);
        agent_revisions.extend(session.agent_revisions);
        header = header.or_else(|| page.records.into_iter().next());
        after = page.next_after;
        if after.is_none() {
            return Ok(SessionStateView::fold(&state, &agent_revisions).is_ok());
        }
    }
}
