//! Questions and permissions. Every client gets the ask and the first answer
//! wins.

use std::fmt;

use makima_domain::id::{AgentId, MakimaId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AnswerKey {
    pub agent_id: AgentId,
    pub ask_id: MakimaId,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuestionParams {
    pub ask: AnswerKey,
    /// Tool call id.
    pub id: String,
    /// The `question` tool's own JSON, passed through.
    pub questions: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuestionResult {
    /// The JSON the `question` tool reads back, passed through.
    pub answer: Value,
}

/// Tells the other clients who answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Answered {
    pub ask: AnswerKey,
    /// The name that client gave in its hello.
    pub client: String,
}

impl fmt::Display for Answered {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "answered on {}", self.client)
    }
}

/// Sent in the `_meta` of an ACP permission request, whose own fields cannot
/// carry the answer key or the scopes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermissionMeta {
    pub ask: AnswerKey,
    pub scopes: Vec<String>,
}

/// Sent in the `_meta` of an ACP permission response, whose option ids cannot
/// carry the guidance text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PermissionAnswer {
    AllowOnce,
    AllowSession,
    AllowAlwaysProject,
    AllowAlwaysLocal,
    AllowAlwaysGlobal,
    Deny,
    DenyWithGuidance { guidance: String },
    DenyAlwaysProject,
    DenyAlwaysLocal,
    DenyAlwaysGlobal,
}
