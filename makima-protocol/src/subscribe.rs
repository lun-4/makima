//! Journal replay, then live records.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribeParams {
    /// The last record the client has; absent replays from the start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_ord: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribeResult {
    /// Another version than the client saw before means the journal was
    /// rewritten, so its cursor is void and it subscribes from the start.
    pub log_version: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JournalEvent {
    pub ord: u64,
    pub record: Value,
}
