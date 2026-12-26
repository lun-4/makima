//! What each agent of a session runs with.

use makima_domain::id::AgentId;
use makima_domain::{ModelId, ModelSelectionPatch, ModelSettings, ThinkingLevels};
use serde::{Deserialize, Serialize};

use crate::input::Incarnation;
use crate::model::{FastSupport, ThinkingSupport};

/// Sent for each agent after a subscription, then whenever it changed, before
/// the event or answer that goes with the change and after the records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigState {
    pub session_id: String,
    pub agent: AgentId,
    /// Absent for an agent that does not run now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<AgentConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentConfig {
    /// Grows with every change the user or a plugin made.
    pub generation: u64,
    pub model: ConfiguredModel,
    pub settings: ModelSettings,
    pub workflow: bool,
    pub mode: Mode,
    pub cwd: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfiguredModel {
    pub id: ModelId,
    pub context_window: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking: Option<ThinkingSupport>,
    /// What goes out for each setting. Absent when the provider does not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_levels: Option<ThinkingLevels>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fast: Option<FastSupport>,
    pub vision: bool,
    /// Absent for the limits of a model that declares none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_limits: Option<ImageLimits>,
}

/// What the model takes in a request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageLimits {
    /// Longest side of an image, in pixels.
    pub max_image_edge: u32,
    /// Size of an image, in bytes before base64.
    pub max_image_bytes: usize,
    pub max_images: usize,
    /// Size of all images in a request together, in base64.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_request_image_bytes: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mode {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// The only file the agent writes, in plan mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_path: Option<String>,
    /// Absent when the mode does not narrow the tools down.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<String>>,
}

/// Changes of one agent happen in the order they were asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigureParams {
    pub session_id: String,
    pub agent: AgentId,
    /// Refuses the change when another activation of the agent took over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<Incarnation>,
    pub change: ConfigureChange,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ConfigureChange {
    /// Model, thinking and fast mode change together.
    Model {
        selection: ModelSelectionPatch,
        #[serde(default)]
        save: SaveDefaults,
    },
    /// Prepares the provider of the current model again, after a login.
    RefreshModel,
    /// After a login with `provider`: prepares the root's model again when it
    /// is one of that provider's, or switches the agent to one of them.
    UseProvider {
        provider: String,
    },
    Mode {
        id: String,
    },
    ToggleFast,
    ToggleWorkflow,
    /// The session's own, whichever agent is named. Absent flips it.
    Yolo {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        enabled: Option<bool>,
    },
    /// Relative to where the agent works once the changes before are done.
    Cwd {
        path: String,
    },
    ReloadContext,
}

/// What a model change on the root saves as the defaults for new sessions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SaveDefaults {
    /// Nothing: the user did not make this change.
    #[default]
    Nothing,
    /// The fields the selection names.
    Named,
    /// Those and the model, which the user picked even when the selection
    /// names none because it is the current one.
    WithModel,
}

/// What the change came to, where the request does not say.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Configured {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
}
