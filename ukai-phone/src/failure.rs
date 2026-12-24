use makima_protocol::rpc::RpcError;
use thiserror::Error;
use ukai_net::NetError;
use ukai_protocol::REFUSED_CODE;

use crate::{REVOKED, api::CoreError};

const NO_ANSWER: &str = "Your machine does not answer";
const NOBODY_ANSWERS: &str = "None of your machines answers";
const BROKEN: &str = "The connection broke";

/// Why something came to nothing. The text is for the user.
#[derive(Clone, Debug, Error)]
pub(crate) enum Failure {
    /// Trying again does not help.
    #[error("{0}")]
    Refused(String),
    #[error("not connected")]
    Stopped,
    /// None of these machines answered, by id.
    #[error("the machine does not answer")]
    Silent(Vec<String>),
    #[error("the connection broke")]
    HungUp,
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

    pub(crate) fn dialing(error: NetError, machine: &str) -> Self {
        match error {
            NetError::Unreachable(reason) => {
                tracing::info!(machine, reason, "a machine does not answer");
                Self::Silent(vec![machine.to_owned()])
            }
            other => Self::other(other),
        }
    }

    /// As a sentence without its full stop. `name_of` knows machines by their id.
    pub(crate) fn sentence(&self, name_of: impl Fn(&str) -> Option<String>) -> String {
        match self {
            Self::Silent(machines) => match machines.as_slice() {
                [machine] => match name_of(machine) {
                    Some(name) => format!("{name} does not answer"),
                    None => NO_ANSWER.to_owned(),
                },
                [] => NO_ANSWER.to_owned(),
                _ => NOBODY_ANSWERS.to_owned(),
            },
            Self::HungUp => BROKEN.to_owned(),
            other => other.to_string(),
        }
    }

    pub(crate) fn code(&self) -> Option<i64> {
        match self {
            Self::Answer(error) => Some(error.code),
            Self::Refused(_) | Self::Stopped | Self::Silent(_) | Self::HungUp | Self::Other(_) => {
                None
            }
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
            Failure::Silent(_) | Failure::HungUp | Failure::Answer(_) | Failure::Other(_) => {
                Self::Failed(failure.to_string())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case(&["1"], "kotys does not answer" ; "one_that_is_known")]
    #[test_case(&["2"], NO_ANSWER ; "one_without_a_name")]
    #[test_case(&["1", "2"], NOBODY_ANSWERS ; "all")]
    fn it_says_who_does_not_answer(machines: &[&str], expected: &str) {
        let silent = Failure::Silent(machines.iter().map(ToString::to_string).collect());
        let name_of = |id: &str| (id == "1").then(|| "kotys".to_owned());
        assert_eq!(silent.sentence(name_of), expected);
    }
}
