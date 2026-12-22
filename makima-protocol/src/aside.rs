//! A question next to the conversation, which never gets into its history.

use makima_domain::id::AgentId;
use serde::{Deserialize, Serialize};

use crate::acp::ContentBlock;
use crate::input::Incarnation;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsideParams {
    pub session_id: String,
    /// The client picks it, to tell its questions apart.
    pub aside: u64,
    pub agent: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<Incarnation>,
    pub question: Vec<ContentBlock>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsideCancel {
    pub session_id: String,
    pub aside: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsideNewsParams {
    pub session_id: String,
    pub aside: u64,
    pub news: AsideNews,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AsideNews {
    /// Goes on with the answer so far.
    Text {
        text: String,
    },
    /// The answer starts over.
    Discard,
    Done,
    Error {
        message: String,
    },
}

impl AsideNews {
    /// Whether nothing more comes.
    pub fn is_over(&self) -> bool {
        match self {
            Self::Text { .. } | Self::Discard => false,
            Self::Done | Self::Error { .. } => true,
        }
    }
}
