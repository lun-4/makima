//! Client state the worker persists: settings, input history, recent models.

use makima_domain::ModelId;
use serde::{Deserialize, Serialize};

/// `value` is JSON text; absent stands for a key that is not set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Setting {
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StateGetParams {
    Settings { keys: Vec<String> },
    InputHistory { limit: usize },
    RecentModels { limit: usize },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StateValue {
    Settings {
        settings: Vec<Setting>,
    },
    /// Oldest first.
    InputHistory {
        entries: Vec<String>,
    },
    /// Newest first.
    RecentModels {
        models: Vec<ModelId>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StateSetParams {
    /// Writes only while every `expected` entry still holds.
    Settings {
        expected: Vec<Setting>,
        writes: Vec<Setting>,
    },
    PushInputHistory {
        entry: String,
    },
    PushRecentModel {
        model: ModelId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateSetResult {
    /// False when an `expected` setting no longer held.
    pub applied: bool,
}
