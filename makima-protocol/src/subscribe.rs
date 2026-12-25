//! Journal replay, then live records. Everything about one session arrives in
//! one order: a record the worker installed before an event is sent before it.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribeParams {
    pub session_id: String,
    /// The last record the client has; absent replays from the start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_ord: Option<u64>,
    /// The version `after_ord` counts in. With another one the journal was
    /// rewritten, and the replay starts over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_version: Option<u32>,
    /// The client holds the session's tools back already, as with
    /// [`SESSION_HOLD`](crate::method::SESSION_HOLD).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub held: bool,
}

/// Sent once the client has every record up to the live ones. Both fields are
/// absent for a session without a store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribeResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_version: Option<u32>,
    /// The ord the first live record gets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_ord: Option<u64>,
}

/// The replay goes on after `after_ord`. Without it the replay starts over,
/// also in the middle of one, and voids what the client has.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalStart {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_ord: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JournalEvent<R = Value> {
    pub session_id: String,
    /// Absent on a live record: it is on its way to the store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ord: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub live: bool,
    pub record: R,
}

/// The client got every record up to `ord`, and all of them are saved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalSaved {
    pub session_id: String,
    pub ord: u64,
    /// Live records sent after `ord`. The next one has the ord
    /// `ord + 1 + later`.
    pub later: u64,
}

/// Names a session in [`UNSUBSCRIBE`](crate::method::UNSUBSCRIBE) and
/// [`SESSION_SYNC`](crate::method::SESSION_SYNC).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionParams {
    pub session_id: String,
}
