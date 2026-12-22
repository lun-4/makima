//! Slash commands and their argument completion.

use std::ops::Range;

use makima_domain::id::AgentId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandInfo {
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub argument_hint: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandList {
    pub commands: Vec<CommandInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandRunParams {
    pub agent: AgentId,
    pub name: String,
    pub arguments: String,
    /// Uris from [`AttachResult`](crate::files::AttachResult).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<String>,
}

/// A failed command answers with an error instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CommandOutcome {
    Completed,
    /// The command started a turn or a compaction, which reports through the
    /// journal.
    Started,
    Text {
        text: String,
    },
    WorkingDirectory {
        path: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompleteParams {
    /// Chosen by the client. Asking again with the same one replaces the
    /// question, as when the user types on.
    pub completion: u64,
    pub agent: AgentId,
    pub name: String,
    pub arguments: String,
    /// Byte offset into `arguments`.
    pub cursor: usize,
}

/// The candidates known so far. While `finished` is false, updates follow and
/// each replaces the one before.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionSnapshot {
    pub completion: u64,
    pub revision: u64,
    pub finished: bool,
    pub items: Vec<CompletionItem>,
    /// Bytes of `arguments` that an accepted item replaces.
    pub range: Range<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionItem {
    pub label: String,
    pub insertion: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Accepting it completes inside it, as with a directory.
    #[serde(default)]
    pub descend: bool,
}

/// Lets a command preview what is highlighted, as a theme picker does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CompletionEvent {
    Highlight { item: CompletionItem },
    Accept { item: CompletionItem },
    Cancel,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionEventParams {
    pub completion: u64,
    pub event: CompletionEvent,
}
