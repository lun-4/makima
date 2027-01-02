//! Questions and permissions. Every client gets the ask and the first answer
//! wins.

use std::fmt;

use makima_domain::id::{AgentId, MakimaId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::event::Subagent;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AnswerKey {
    pub agent_id: AgentId,
    pub ask_id: MakimaId,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuestionParams {
    pub session_id: String,
    pub ask: AnswerKey,
    /// Absent when the root agent asks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent: Option<Box<Subagent>>,
    /// Tool call id.
    pub id: String,
    /// The `question` tool's own JSON, passed through. A question may carry
    /// `"draft"`, the labels it was answered with when the same questions were
    /// dismissed last, and the first one `"draft_feedback"`, to begin with.
    pub questions: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuestionResult {
    /// The JSON object the `question` tool reads back, passed through:
    /// `{"answers": [["label"], ...]}` with one array per question, or
    /// `{"dismissed": true}`. A `"feedback"` next to the answers is what the
    /// user said on the form as a whole. It is trimmed, and absent when blank.
    /// A dismissal may carry the answers and the feedback entered by then,
    /// which the tool keeps as a draft. Without `"answers"` an earlier draft
    /// stays, and with nothing entered it is dropped.
    pub answer: Value,
}

/// The provider refused the login of an agent, which waits until the user
/// renewed it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuthRequiredParams {
    pub session_id: String,
    pub ask: AnswerKey,
    /// Absent when the root agent asks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent: Option<Box<Subagent>>,
}

/// Tells the other clients who answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Answered {
    pub session_id: String,
    pub ask: AnswerKey,
    /// The name that client gave in its hello.
    pub client: String,
}

impl fmt::Display for Answered {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "answered on {}", self.client)
    }
}

/// The session no longer waits for an answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Withdrawn {
    pub session_id: String,
    pub ask: AnswerKey,
}

/// Sent in the `_meta` of an ACP permission request, whose own fields cannot
/// carry it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PermissionMeta {
    pub ask: AnswerKey,
    pub tool: String,
    pub scopes: Vec<String>,
    /// Absent when the root agent asks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent: Option<Box<Subagent>>,
}

/// Sent in the `_meta` of an ACP permission response, whose option ids cannot
/// tell every answer apart.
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
