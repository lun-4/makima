//! What the worker remembers for its clients: input history, recent models
//! and trusted folders. Requests are performed in the order
//! they were sent, so a client reads what it wrote.

use makima_domain::ModelId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StateGetParams {
    InputHistory { limit: usize },
    RecentModels,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StateValue {
    /// Oldest first.
    InputHistory { entries: Vec<HistoryEntry> },
    /// Newest first.
    RecentModels { models: Vec<ModelId> },
}

/// A prompt that the user sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub id: u64,
    pub text: String,
    /// Absent for one from a makima that kept no times.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent_at_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StateSetParams {
    PushInputHistory {
        entry: String,
        /// How many entries are kept.
        limit: usize,
    },
    RemoveInputHistory {
        id: u64,
    },
    PushRecentModel {
        model: ModelId,
    },
    /// The user trusts `folder` with the kinds of gated `files` it was asked
    /// about.
    Trust {
        /// Canonical, as it was shown.
        folder: String,
        files: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StateStored {
    Done,
    /// The prompt is in the history under this id.
    Prompt {
        id: u64,
    },
    /// Whether there was such a prompt.
    Removed {
        found: bool,
    },
}
