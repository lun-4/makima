//! The standard ACP messages a worker takes, as far as makima reads them, with
//! what ACP has no field for in `_meta`.

use std::collections::HashMap;

use makima_domain::id::AgentId;
use serde::{Deserialize, Serialize};

use crate::ask::{PermissionAnswer, PermissionMeta};
use crate::input::Incarnation;
use crate::method::methods;

methods! {
    /// Answered once the turn that took the prompt ends. [`SESSION_ADMITTED`]
    /// tells at once whether it was taken.
    ///
    /// [`SESSION_ADMITTED`]: crate::method::SESSION_ADMITTED
    "session/prompt" => SESSION_PROMPT: ToSession(PromptParams) -> PromptResult, ByUser;
    /// [`SESSION_CANCELLED`] tells when it is done.
    ///
    /// [`SESSION_CANCELLED`]: crate::method::SESSION_CANCELLED
    "session/cancel" => SESSION_CANCEL: ToSession(CancelParams), ByUser;
    /// To every client.
    "session/request_permission" => SESSION_REQUEST_PERMISSION: FromSession(PermissionParams) -> PermissionResult;
}

/// The code of the error that answers a refused prompt.
pub const PROMPT_REFUSED_CODE: i64 = -32013;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptParams {
    pub session_id: String,
    pub prompt: Vec<ContentBlock>,
    #[serde(default, rename = "_meta")]
    pub meta: PromptMeta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentBlock {
    Text {
        text: String,
    },
    #[serde(rename_all = "camelCase")]
    Image {
        /// Base64.
        data: String,
        mime_type: String,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PromptMeta {
    /// Absent for the root agent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    /// Refuses the prompt when another activation of the agent took over.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<Incarnation>,
    pub when: PromptWhen,
    pub origin: PromptOrigin,
    /// The last presentation the client showed, from a client that shows no
    /// run now. The prompt can then start one, which the admission tells.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shown: Option<u64>,
    /// The client draws a prompt that starts a run by itself.
    pub draws: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp_prompt: Option<McpPrompt>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptWhen {
    /// Joins the running turn, or starts one that later prompts can join.
    #[default]
    Join,
    /// Its own turn, after everything that waits.
    Queue,
    /// Its own turn, refused unless the agent is idle.
    Idle,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptOrigin {
    #[default]
    User,
    /// Not typed by anybody, so held input does not hold it back.
    Internal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpPrompt {
    pub name: String,
    pub arguments: HashMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptResult {
    pub stop_reason: StopReason,
    #[serde(default, rename = "_meta", skip_serializing_if = "Option::is_none")]
    pub meta: Option<PromptResultMeta>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromptResultMeta {
    /// A stop or a rewind threw the prompt away while it waited. The agent never
    /// had it, and nobody but the client has its text.
    pub dropped: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    EndTurn,
    MaxTokens,
    MaxTurnRequests,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelParams {
    pub session_id: String,
    #[serde(default, rename = "_meta")]
    pub meta: CancelMeta,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CancelMeta {
    /// Absent for the root agent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    /// The last presentation the client showed, which the fence goes past.
    pub displayed: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionParams {
    pub session_id: String,
    pub tool_call: PermissionToolCall,
    pub options: Vec<PermissionOption>,
    #[serde(rename = "_meta")]
    pub meta: PermissionMeta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionToolCall {
    pub tool_call_id: String,
    pub title: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionOption {
    pub option_id: PermissionOptionKind,
    pub name: String,
    pub kind: PermissionOptionKind,
}

/// makima offers one option of each ACP kind, and names it after the kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionOptionKind {
    AllowOnce,
    AllowAlways,
    RejectOnce,
    RejectAlways,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermissionResult {
    pub outcome: PermissionOutcome,
    #[serde(default, rename = "_meta")]
    pub meta: PermissionResultMeta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PermissionOutcome {
    Cancelled,
    #[serde(rename_all = "camelCase")]
    Selected {
        option_id: PermissionOptionKind,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PermissionResultMeta {
    /// Goes before the option, which is the closest that ACP has.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub answer: Option<PermissionAnswer>,
}
