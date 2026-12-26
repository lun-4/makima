//! Logging in with a provider. The worker runs the login and asks the client
//! that started it.

use std::fmt;

use makima_domain::ModelId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoginParams {
    pub session_id: String,
    /// The client picks it, to tell its logins apart.
    pub login: u64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoginAnswer {
    pub session_id: String,
    pub login: u64,
    pub question: u64,
    /// The text, or the id of the option.
    pub answer: String,
}

/// The answer may be a secret.
impl fmt::Debug for LoginAnswer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LoginAnswer")
            .field("session_id", &self.session_id)
            .field("login", &self.login)
            .field("question", &self.question)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoginNewsParams {
    pub session_id: String,
    pub login: u64,
    pub news: LoginNews,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LoginNews {
    /// The login waits for the answer.
    Asked {
        question: u64,
        prompt: LoginPrompt,
    },
    Told {
        notice: LoginNotice,
    },
    Done {
        provider: String,
        display_name: String,
        /// The one that new sessions start on now.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<ModelId>,
    },
    Cancelled,
    Failed {
        message: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LoginPrompt {
    Input {
        prompt: String,
        /// Not to be shown while it is typed.
        #[serde(default)]
        secret: bool,
        /// Offered for editing.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default: Option<String>,
    },
    Choice {
        prompt: String,
        options: Vec<LoginOption>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoginOption {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LoginNotice {
    Instructions {
        text: String,
    },
    DeviceCode {
        url: String,
        code: String,
    },
    /// The client opens the URL in a browser and shows it, in case the
    /// browser does not open.
    OpenBrowser {
        url: String,
    },
}

impl LoginNews {
    /// Whether nothing more comes.
    pub fn is_over(&self) -> bool {
        match self {
            Self::Asked { .. } | Self::Told { .. } => false,
            Self::Done { .. } | Self::Cancelled | Self::Failed { .. } => true,
        }
    }
}
