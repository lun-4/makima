//! The handshake that opens every worker connection.

use std::fmt;

use makima_domain::id::MakimaId;
use serde::{Deserialize, Serialize};
use serde_json::json;
use thiserror::Error;

use crate::rpc::RpcError;

pub const PROTOCOL_VERSION: u32 = 1;

pub const WRONG_TOKEN: &str = "wrong worker token";
pub const UNSUPPORTED_PROTOCOL_VERSION: &str = "unsupported worker protocol version";
pub const HELLO_REQUIRED: &str = "the first message must be a hello";

pub const WRONG_TOKEN_CODE: i64 = -32001;
pub const UNSUPPORTED_PROTOCOL_VERSION_CODE: i64 = -32002;
pub const HELLO_REQUIRED_CODE: i64 = -32003;

const REDACTED_TOKEN: &str = "WorkerToken(..)";

/// The per-worker secret. `Debug` hides it, so a logged hello leaks nothing.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WorkerToken(pub String);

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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloResult {
    pub protocol_version: u32,
    pub client: ClientId,
    pub session_id: MakimaId,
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

    #[test]
    fn debug_hides_the_token() {
        assert!(!format!("{:?}", hello()).contains(TOKEN));
    }
}
