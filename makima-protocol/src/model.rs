//! The models a session can switch to.

use makima_domain::id::AgentId;
use makima_domain::{ModelId, ThinkingLevels};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelTier {
    Weak,
    Medium,
    Strong,
    Compaction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingSupport {
    No,
    Yes,
    Required,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FastSupport {
    /// The provider has not answered yet.
    Pending,
    Supported,
    Unsupported,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelEntry {
    pub model: ModelId,
    pub provider_name: String,
    /// Absent when the provider does not describe the model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<ModelTier>,
    #[serde(default)]
    pub free: bool,
    #[serde(default)]
    pub vision: bool,
    /// The user switched a session to it lately. Recent models come first in
    /// the list, the latest on top.
    #[serde(default)]
    pub recent: bool,
}

/// The user chose the model for a tier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TierAssignment {
    pub tier: ModelTier,
    pub model: ModelId,
}

/// The only models that one agent may use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentModels {
    pub agent: AgentId,
    pub models: Vec<ModelId>,
}

/// Takes the place of the list before it, and of all capabilities that were
/// answered until then.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelList {
    pub session_id: String,
    pub models: Vec<ModelEntry>,
    /// For agents that may not use all of them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub limits: Vec<AgentModels>,
    /// Also for models that are not listed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assigned: Vec<TierAssignment>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssignTierParams {
    pub session_id: String,
    pub assignment: TierAssignment,
    /// False takes the assignment back.
    pub assigned: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilitiesParams {
    pub session_id: String,
    pub model: ModelId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelCapabilities {
    pub thinking: ThinkingSupport,
    /// What goes out for each setting. Absent when the provider does not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_levels: Option<ThinkingLevels>,
    pub fast: bool,
}
