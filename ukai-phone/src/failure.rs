use makima_protocol::rpc::RpcError;
use thiserror::Error;
use ukai_protocol::REFUSED_CODE;

use crate::{REVOKED, api::CoreError};

/// Why something came to nothing. The text is for the user.
#[derive(Clone, Debug, Error)]
pub(crate) enum Failure {
    /// Trying again does not help.
    #[error("{0}")]
    Refused(String),
    #[error("not connected")]
    Stopped,
    /// The other end answered with an error.
    #[error("{0}")]
    Answer(#[from] RpcError),
    #[error("{0}")]
    Other(String),
}

impl Failure {
    pub(crate) fn other(error: impl ToString) -> Self {
        Self::Other(error.to_string())
    }

    /// What another node said instead of a welcome.
    pub(crate) fn refusal(reason: String) -> Self {
        if reason == REVOKED {
            Self::Refused(reason)
        } else {
            Self::Other(reason)
        }
    }

    pub(crate) fn code(&self) -> Option<i64> {
        match self {
            Self::Answer(error) => Some(error.code),
            Self::Refused(_) | Self::Stopped | Self::Other(_) => None,
        }
    }

    pub(crate) fn is_final(&self) -> bool {
        matches!(self, Self::Refused(_)) || self.code() == Some(REFUSED_CODE)
    }
}

impl From<Failure> for CoreError {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Refused(reason) => Self::Refused(reason),
            Failure::Stopped => Self::NotConnected,
            Failure::Answer(_) | Failure::Other(_) => Self::Failed(failure.to_string()),
        }
    }
}
