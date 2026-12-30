//! Tool output: live buffers, finished bodies and clicks on them.

use std::collections::BTreeMap;

use makima_domain::id::AgentId;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::buffer::{BufferSnapshot, BufferUpdate};
use crate::key::is_false;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolPart {
    Header,
    Body,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolBufUpdate {
    pub session_id: String,
    /// Tool call id.
    pub id: String,
    /// Whose call it is, absent for the root agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    pub part: ToolPart,
    pub update: BufferUpdate,
}

/// Asks for a snapshot of the buffer a [`ToolBufUpdate`] did not fit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolBufResync {
    pub session_id: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolBodyParams {
    /// Tool call id.
    pub id: String,
    /// Whose call it is: a fork shares its call ids with the original.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    /// Clicks to replay on the fresh body, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clicks: Vec<ToolClickTarget>,
    /// Leaves the body out, for a call that is shown on one line.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub header_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolBody {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<BufferSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<BufferSnapshot>,
    /// Durable id of the agent the header links to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolClickTarget {
    Header,
    /// 1-based line of the body buffer.
    Body(usize),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolClick {
    /// Tool call id.
    pub id: String,
    pub target: ToolClickTarget,
    /// Whose call it is, as in [`ToolBodyParams`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    /// Every click since the call finished, this one last. The worker replays
    /// them on a fresh body when it no longer keeps the call's own buffer.
    /// Empty while the call runs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clicks: Vec<ToolClickTarget>,
    /// The client no longer follows the call's own buffer, so only a fresh
    /// body can show what the click did.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub detached: bool,
    /// The client's theme generation, sent back in [`ToolRedrawn`].
    #[serde(default)]
    pub theme: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolRedrawn {
    /// Tool call id.
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    /// From the [`ToolClick`] that asked for it.
    pub theme: u64,
    #[serde(flatten)]
    pub body: ToolBody,
}

/// What a worker has to know of its client to draw finished bodies: their
/// colours are fixed when they are drawn.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Appearance {
    /// The syntax theme, in syntect's own JSON form.
    pub syntax: Value,
    /// Every named colour, those of the syntax theme included.
    pub colors: BTreeMap<String, (u8, u8, u8)>,
    /// How many lines each kind of tool shows before it is expanded.
    pub output_lines: BTreeMap<String, usize>,
}

/// Asks how the finished calls of a transcript are headed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolHeadersParams {
    pub session_id: String,
    /// Absent asks for every call that the session has saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ids: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolHeaders {
    pub headers: Vec<ToolHeader>,
}

/// Calls that the session does not have are left out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolHeader {
    pub id: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotation: Option<String>,
    /// No plugin headed it yet, so the text only names the tool. Asking again may bring more.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_late: bool,
}
