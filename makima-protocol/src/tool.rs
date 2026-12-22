//! Tool output: live buffers, finished bodies and clicks on them.

use serde::{Deserialize, Serialize};

use crate::buffer::{BufferSnapshot, BufferUpdate};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolPart {
    Header,
    Body,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolBufUpdate {
    /// Tool call id.
    pub id: String,
    pub part: ToolPart,
    pub update: BufferUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolBodyParams {
    /// Tool call id.
    pub id: String,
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
}
