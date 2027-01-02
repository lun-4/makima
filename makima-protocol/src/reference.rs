//! `@prefix:value` references that plugins offer and expand. Plain `@path`
//! references are [`files`](crate::files).

use makima_domain::ModelId;
use serde::{Deserialize, Serialize};

/// A plugin refused the text; the error message is for the user.
pub const EXPANSION_REFUSED_CODE: i64 = -32017;

/// Where the user types the text that holds the references. A plugin may
/// offer or expand its references in some of them only.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InputSurface {
    /// The field where messages are written.
    #[default]
    Prompt,
    /// An answer of the user's own, or the feedback, in a form that the question tool shows.
    Question,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceListParams {
    pub mode: String,
    pub models: Vec<ModelId>,
    #[serde(default)]
    pub surface: InputSurface,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceList {
    pub items: Vec<ReferenceItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceItem {
    pub label: String,
    /// Names the item's look in the client's theme.
    pub kind: String,
    /// Replaces the whole token, `@` included.
    pub insertion: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpandParams {
    pub text: String,
    #[serde(default)]
    pub surface: InputSurface,
}

/// A refusal is an error response with [`EXPANSION_REFUSED_CODE`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Expansion {
    pub text: String,
}
