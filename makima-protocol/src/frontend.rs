//! What a client tells the worker's plugins about itself, and what it asks
//! them to draw its transcript.

use makima_domain::ModelSelection;
use makima_domain::id::{AgentId, MakimaId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ui::{MessageLabel, NoticeLevel};

/// A notice of the client's own, for the plugin that shows notices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientNotice {
    pub session_id: String,
    pub text: String,
    pub level: NoticeLevel,
    /// A later notice with the same key replaces this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// The turn the notice is about.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// Zero keeps the notice until it is dismissed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

/// Something the user should hear from the worker itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerNotice {
    /// Absent goes to the session the user looks at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<MakimaId>,
    pub level: NoticeLevel,
    pub text: String,
}

/// The client shows what a session had saved, so its plugins may resume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRestored {
    pub session_id: String,
}

/// The client closed a session and the chats of its agents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionClosed {
    pub session_id: String,
    pub agents: Vec<AgentId>,
}

/// The client closed one chat in a session that stays open.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatClosed {
    pub agent: AgentId,
}

/// An event of the client's own, for the plugins that listen for it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Autocmd {
    pub event: String,
    #[serde(default)]
    pub data: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionInfo {
    pub current: String,
    /// Absent until the client knows it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClockFormat {
    #[serde(rename = "12h")]
    Hour12,
    #[serde(rename = "24h")]
    Hour24,
    #[serde(rename = "system")]
    System,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockFormatParams {
    pub format: ClockFormat,
}

/// Asks how to label an agent's messages of one config generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelParams {
    pub label: MessageLabel,
    pub agent: LabelAgent,
    pub model: ModelSelection,
    pub mode: String,
    pub generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelAgent {
    pub id: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<AgentId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelResult {
    /// Absent keeps the client's default label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}
