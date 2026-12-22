//! Messages and compactions waiting for the running turn.

use makima_domain::id::{AgentId, TurnId};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueListParams {
    pub session_id: String,
    pub agent: AgentId,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueList {
    pub entries: Vec<QueueEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueEntry {
    pub id: QueueEntryId,
    #[serde(flatten)]
    pub kind: QueueEntryKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueEntryId {
    Submission(u64),
    Operation(u64),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum QueueEntryKind {
    Message {
        turn_id: TurnId,
        text: String,
        /// The client that sent it drew it already.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        already_displayed: bool,
    },
    Compact {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        instructions: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueRemoveParams {
    pub session_id: String,
    pub agent: AgentId,
    pub id: QueueEntryId,
}

/// The removed entry, for a client that puts its text back in the input.
/// Absent when the entry already ran.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueRemoveResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed: Option<QueueEntry>,
}
