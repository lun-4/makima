//! The MCP servers of a worker, which all its sessions share.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpList {
    pub servers: Vec<McpServer>,
    /// What is wrong with the configuration files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServer {
    pub name: String,
    pub transport: String,
    pub tools: usize,
    pub prompts: usize,
    pub status: McpStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum McpStatus {
    Connecting,
    Running,
    Disabled,
    Failed { message: String },
    NeedsAuth,
}

impl McpStatus {
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Running | Self::Connecting)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpToggle {
    pub server: String,
    pub enabled: bool,
}
