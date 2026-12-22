//! What a provider declares about logging in, and the `InteractionService`
//! its login talks to the user through.

use serde::Deserialize;

use crate::error::AgentError;
use crate::provider::BoxFuture;

#[derive(Debug, Clone, PartialEq)]
pub enum InteractionRequest {
    /// Answered with the entered text. {default} is offered for editing.
    Input {
        prompt: String,
        secret: bool,
        default: Option<String>,
    },
    /// Answered with the chosen option's id.
    Choice {
        prompt: String,
        options: Vec<ChoiceOption>,
    },
    /// The notices below are answered at once, without waiting for the user.
    Instructions(String),
    DeviceCode {
        url: String,
        code: String,
    },
    /// The frontend opens the URL in a browser and shows it, in case the
    /// browser does not open.
    OpenBrowser(String),
    /// Answered once the program {argv} exited successfully after running on
    /// the user's terminal with its input and output. A frontend that cannot
    /// hand over its terminal fails it.
    Terminal(Vec<String>),
}

pub trait InteractionService: Send + Sync {
    /// The user's answer, empty for a notice. A user who backs out is
    /// `AgentError::Cancelled`.
    fn interact(&self, request: InteractionRequest) -> BoxFuture<'_, Result<String, AgentError>>;
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChoiceOption {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub detail: Option<String>,
    #[serde(default)]
    pub section: Option<String>,
}

#[derive(Clone, Default)]
pub struct AuthSpec {
    pub methods: Vec<AuthMethod>,
    pub aliases: Vec<LoginAlias>,
    pub config: Vec<ConfigField>,
    /// The login picker heading, after the providers without one.
    pub section: Option<String>,
}

/// Decoded from a table that also holds the `login` function.
#[derive(Clone, Deserialize)]
pub struct AuthMethod {
    pub id: String,
    pub label: String,
}

/// A name that logs in to a provider with a preset method.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoginAlias {
    pub id: String,
    pub label: String,
    pub method: String,
}

/// A `providers.toml` field prompted before login.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigField {
    pub key: String,
    pub prompt: String,
    #[serde(default)]
    pub default: Option<String>,
    #[serde(default)]
    pub secret: bool,
    #[serde(default)]
    pub optional: bool,
    #[serde(default)]
    pub choices: Vec<ChoiceOption>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthState {
    Saved,
    Env,
    Configured,
    Missing,
    Failed,
}

impl AuthState {
    /// Whether a provider in this state can serve a request, which decides
    /// whether its models are listed.
    pub fn is_usable(self) -> bool {
        !matches!(self, Self::Missing | Self::Failed)
    }

    pub fn label(self) -> Option<&'static str> {
        match self {
            Self::Saved => Some("saved"),
            Self::Env => Some("env"),
            Self::Configured => Some("configured"),
            Self::Failed => Some("error"),
            Self::Missing => None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct AuthStatus {
    pub state: AuthState,
    #[serde(default)]
    pub detail: Option<String>,
}
