//! Session management a plugin asks the client for.

use makima_domain::id::MakimaId;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The client understood a [`SessionRequest`] and said no; the error message
/// is for the plugin.
pub const SESSION_REFUSED_CODE: i64 = -32011;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionRequest {
    List,
    ListAll,
    Live,
    Read {
        id: MakimaId,
    },
    /// The newest `last` messages of a live session, all without `last`.
    Messages {
        id: MakimaId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last: Option<usize>,
    },
    New {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prompt: Option<String>,
        focus: bool,
    },
    Focus {
        id: String,
    },
    Delete {
        id: String,
    },
    SetTitle {
        id: String,
        title: String,
    },
}

/// The JSON Lua gets back. A refusal is an error response with
/// [`SESSION_REFUSED_CODE`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionReply(pub Value);
