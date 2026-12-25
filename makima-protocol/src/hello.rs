//! The handshake that opens every worker connection.

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::json;
use thiserror::Error;

use crate::rpc::RpcError;

/// Both ends have to have the same one, or no thread of a daemon that was not
/// restarted opens any more. So it is raised only for what the other end would
/// misunderstand:
///
/// - Raise it when a method or a field goes, or means something else, and when an
///   end relies on a new one that the other does not know.
/// - Leave it for a new method, a new field with a default, and a new variant of
///   what a worker tells: a client skips the message that it cannot read. The
///   client must be right without it, then.
///
/// A new record of the journal needs neither: clients read records as they are.
pub const PROTOCOL_VERSION: u32 = 1;

pub const WRONG_TOKEN: &str = "wrong worker token";
pub const UNSUPPORTED_PROTOCOL_VERSION: &str = "unsupported worker protocol version";
pub const HELLO_REQUIRED: &str = "the first message must be a hello";

pub const WRONG_TOKEN_CODE: i64 = -32001;
pub const UNSUPPORTED_PROTOCOL_VERSION_CODE: i64 = -32002;
pub const HELLO_REQUIRED_CODE: i64 = -32003;

/// A longer first line is not a hello. Until its hello is accepted a peer can
/// make the worker keep no more than this.
pub const MAX_HELLO_BYTES: usize = 4 << 10;

const REDACTED_TOKEN: &str = "WorkerToken(..)";

/// The per-worker secret. `Debug` hides it, so a logged hello leaks nothing.
#[derive(Clone, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WorkerToken(pub String);

/// Takes a time that depends only on the length, which is no secret.
impl PartialEq for WorkerToken {
    fn eq(&self, other: &Self) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .bytes()
                .zip(other.0.bytes())
                .fold(0, |differs, (ours, theirs)| differs | (ours ^ theirs))
                == 0
    }
}

impl fmt::Debug for WorkerToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(REDACTED_TOKEN)
    }
}

/// One client connection, numbered by the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ClientId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloParams {
    pub protocol_version: u32,
    pub token: WorkerToken,
    /// What other clients call this one, as in "answered on phone".
    pub client: String,
    /// The daemon that the worker belongs to. From here on the worker goes
    /// with this client, not with whoever launched it. It only watches: nobody
    /// sits at it, so nothing is drawn there and no plugin asks it anything.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub owner: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloResult {
    pub protocol_version: u32,
    pub client: ClientId,
}

/// Who is connected to a worker besides its owner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientsParams {
    pub clients: Vec<ClientId>,
}

/// Why a worker turns a connection away.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum HelloRefusal {
    #[error("{WRONG_TOKEN}")]
    WrongToken,
    #[error("{UNSUPPORTED_PROTOCOL_VERSION}")]
    UnsupportedProtocolVersion,
    #[error("{HELLO_REQUIRED}")]
    HelloRequired,
}

impl From<HelloRefusal> for RpcError {
    fn from(refusal: HelloRefusal) -> Self {
        let code = match refusal {
            HelloRefusal::WrongToken => WRONG_TOKEN_CODE,
            HelloRefusal::UnsupportedProtocolVersion => UNSUPPORTED_PROTOCOL_VERSION_CODE,
            HelloRefusal::HelloRequired => HELLO_REQUIRED_CODE,
        };
        Self {
            data: (refusal == HelloRefusal::UnsupportedProtocolVersion)
                .then(|| json!({ "supported": PROTOCOL_VERSION })),
            ..Self::new(code, refusal.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, from_str, from_value};
    use test_case::test_case;

    use super::{HelloParams, WorkerToken};
    use crate::method::HELLO;
    use crate::rpc::{Message, Request, RequestId};

    const TOKEN: &str = "s3cret";
    const GOLDEN: &str = r#"{"jsonrpc":"2.0","id":1,"method":"_makima/hello","params":{"client":"tui","protocol_version":1,"token":"s3cret"}}"#;
    const FROM_A_NEWER_CLIENT: &str = r#"{"jsonrpc":"2.0","id":1,"trace":"x","method":"_makima/hello","params":{"client":"tui","locale":"pt","protocol_version":1,"token":"s3cret"}}"#;

    fn hello() -> HelloParams {
        HelloParams {
            protocol_version: 1,
            token: WorkerToken(TOKEN.into()),
            client: "tui".into(),
            owner: false,
        }
    }

    #[test]
    fn hello_wire_form_is_stable() {
        let request = Request::new(RequestId::Number(1), HELLO, &hello()).unwrap();
        let line = Message::Request(request).encode().unwrap();
        assert_eq!(
            from_str::<Value>(&line).unwrap(),
            from_str::<Value>(GOLDEN).unwrap()
        );
    }

    #[test]
    fn unknown_fields_are_ignored() {
        let Message::Request(request) = Message::decode(FROM_A_NEWER_CLIENT).unwrap() else {
            panic!("a hello is a request");
        };
        assert_eq!(from_value::<HelloParams>(request.params).unwrap(), hello());
    }

    #[test_case(TOKEN, true ; "the_token")]
    #[test_case("s3creT", false ; "another_end")]
    #[test_case("S3cret", false ; "another_start")]
    #[test_case("s3cre", false ; "a_prefix")]
    #[test_case("s3cret!", false ; "longer")]
    #[test_case("", false ; "empty")]
    fn only_the_whole_token_matches(given: &str, matches: bool) {
        let token = WorkerToken(TOKEN.into());
        assert_eq!(token == WorkerToken(given.into()), matches);
    }

    #[test]
    fn debug_hides_the_token() {
        assert!(!format!("{:?}", hello()).contains(TOKEN));
    }
}
