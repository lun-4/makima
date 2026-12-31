//! Failures of a request that a client can do something about.

use makima_protocol::rpc::RpcError;
use serde_json::{from_value, json};
use ukai_protocol::{
    CONFIRM_CODE, CopyInfo, CopyPlan, NOT_SENT_CODE, NOT_TAKEN_CODE, PRIMARY_OFFLINE_CODE,
};

/// What the code and the data of an [`RpcError`] say.
#[derive(Clone, Debug, PartialEq)]
pub enum Failure {
    /// Another copy may serve as the source. For a thread, one of these.
    PrimaryOffline(Option<Vec<CopyInfo>>),
    /// The user has to agree to this copy first.
    Confirm(Box<CopyPlan>),
    /// The daemon does not have the session.
    NotTaken,
    /// The message did not reach its thread.
    NotSent,
}

impl Failure {
    /// `None` for one that only has a message.
    #[must_use]
    pub fn of(error: &RpcError) -> Option<Self> {
        let data = || error.data.clone().unwrap_or_default();
        match error.code {
            PRIMARY_OFFLINE_CODE => Some(Self::PrimaryOffline(from_value(data()).ok())),
            CONFIRM_CODE => from_value(data()).ok().map(Self::Confirm),
            NOT_TAKEN_CODE => Some(Self::NotTaken),
            NOT_SENT_CODE => Some(Self::NotSent),
            _ => None,
        }
    }

    #[must_use]
    pub fn into_error(self, message: impl Into<String>) -> RpcError {
        let (code, data) = match self {
            Self::PrimaryOffline(copies) => {
                (PRIMARY_OFFLINE_CODE, copies.map(|copies| json!(copies)))
            }
            Self::Confirm(plan) => (CONFIRM_CODE, Some(json!(plan))),
            Self::NotTaken => (NOT_TAKEN_CODE, None),
            Self::NotSent => (NOT_SENT_CODE, None),
        };
        RpcError {
            data,
            ..RpcError::new(code, message)
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;
    use ukai_protocol::FAILED_CODE;

    use super::{CopyPlan, Failure, RpcError};

    fn plan() -> Box<CopyPlan> {
        Box::new(CopyPlan {
            from: "n".to_owned(),
            path: "/p".to_owned(),
            files: 1,
            bytes: 2,
            warnings: Vec::new(),
            confirm: None,
        })
    }

    #[test_case(Failure::PrimaryOffline(None) ; "of a copy")]
    #[test_case(Failure::PrimaryOffline(Some(Vec::new())) ; "of a thread")]
    #[test_case(Failure::Confirm(plan()))]
    #[test_case(Failure::NotTaken)]
    #[test_case(Failure::NotSent)]
    fn a_client_reads_what_the_daemon_wrote(failure: Failure) {
        assert_eq!(Failure::of(&failure.clone().into_error("")), Some(failure));
    }

    #[test]
    fn any_other_failure_is_only_a_message() {
        assert_eq!(Failure::of(&RpcError::new(FAILED_CODE, "no")), None);
    }
}
