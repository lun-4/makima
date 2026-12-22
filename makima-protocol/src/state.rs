//! What the worker remembers for its clients: input history, recent models,
//! the picked theme and trusted folders. Requests are performed in the order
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
    InputHistory { entries: Vec<String> },
    /// Newest first.
    RecentModels { models: Vec<ModelId> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StateSetParams {
    PushInputHistory {
        entry: String,
        /// How many entries are kept.
        limit: usize,
    },
    PushRecentModel {
        model: ModelId,
    },
    /// The theme that the client starts with next time.
    Theme {
        name: String,
    },
    /// The user trusts `folder` with the kinds of gated `files` it was asked
    /// about.
    Trust {
        /// Canonical, as it was shown.
        folder: String,
        files: Vec<String>,
    },
}
