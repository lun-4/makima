//! The JSON-RPC 2.0 envelope and its newline-delimited framing.

use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use thiserror::Error;

pub const JSONRPC_VERSION: &str = "2.0";

pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;
pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INVALID_PARAMS: i64 = -32602;
pub const INTERNAL_ERROR: i64 = -32603;
pub const NO_CLIENT_ATTACHED_CODE: i64 = -32010;

/// The answer to a request that needs one client while none is attached.
pub const NO_CLIENT_ATTACHED: &str = "no client attached";

pub const RESULT_AND_ERROR: &str = "a response has either a result or an error, not both";
pub const NOT_A_MESSAGE: &str = "neither a request, a notification nor a response";
pub const LINE_END: char = '\n';
/// The longest line either end sends or reads. Any record that the store
/// protocol carries fits twice.
pub const MAX_FRAME_BYTES: usize = 128 << 20;
/// How a notification begins that this crate writes.
const NOTIFICATION_START: &str = r#"{"jsonrpc":"2.0","method":""#;

#[derive(Debug, Error)]
#[error("malformed worker protocol message: {0}")]
pub struct CodecError(#[from] serde_json::Error);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JsonRpc;

impl Serialize for JsonRpc {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(JSONRPC_VERSION)
    }
}

impl<'de> Deserialize<'de> for JsonRpc {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let version = String::deserialize(deserializer)?;
        if version == JSONRPC_VERSION {
            Ok(Self)
        } else {
            Err(D::Error::custom(format!(
                "unsupported jsonrpc version {version:?}, expected {JSONRPC_VERSION:?}"
            )))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RequestId {
    Number(i64),
    Text(String),
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Request {
    pub jsonrpc: JsonRpc,
    pub id: RequestId,
    pub method: String,
    #[serde(skip_serializing_if = "Value::is_null")]
    pub params: Value,
}

impl Request {
    pub fn new(
        id: RequestId,
        method: &str,
        params: &impl Serialize,
    ) -> Result<Self, serde_json::Error> {
        Ok(Self {
            jsonrpc: JsonRpc,
            id,
            method: method.to_owned(),
            params: serde_json::to_value(params)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Notification {
    pub jsonrpc: JsonRpc,
    pub method: String,
    #[serde(skip_serializing_if = "Value::is_null")]
    pub params: Value,
}

impl Notification {
    pub fn new(method: &str, params: &impl Serialize) -> Result<Self, serde_json::Error> {
        Ok(Self {
            jsonrpc: JsonRpc,
            method: method.to_owned(),
            params: serde_json::to_value(params)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Response {
    pub jsonrpc: JsonRpc,
    /// `None` only in an error about a request whose id could not be read.
    pub id: Option<RequestId>,
    #[serde(flatten)]
    pub outcome: Outcome,
}

impl Response {
    pub fn result(id: RequestId, result: &impl Serialize) -> Result<Self, serde_json::Error> {
        Ok(Self {
            jsonrpc: JsonRpc,
            id: Some(id),
            outcome: Outcome::Result(serde_json::to_value(result)?),
        })
    }

    pub fn error(id: Option<RequestId>, error: RpcError) -> Self {
        Self {
            jsonrpc: JsonRpc,
            id,
            outcome: Outcome::Error(error),
        }
    }

    pub fn into_result<T: DeserializeOwned>(self) -> Result<T, RpcError> {
        match self.outcome {
            Outcome::Result(value) => serde_json::from_value(value)
                .map_err(|error| RpcError::new(INTERNAL_ERROR, error.to_string())),
            Outcome::Error(error) => Err(error),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Result(Value),
    Error(RpcError),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Error)]
#[error("{message}")]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl RpcError {
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    pub fn no_client_attached() -> Self {
        Self::new(NO_CLIENT_ATTACHED_CODE, NO_CLIENT_ATTACHED)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Message {
    Request(Request),
    Notification(Notification),
    Response(Response),
}

#[derive(Serialize)]
struct BorrowedNotification<'a, P> {
    jsonrpc: JsonRpc,
    method: &'a str,
    params: &'a P,
}

/// A notification as one line, without building its JSON tree first.
pub fn encode_notification(method: &str, params: &impl Serialize) -> Result<String, CodecError> {
    let mut line = serde_json::to_string(&BorrowedNotification {
        jsonrpc: JsonRpc,
        method,
        params,
    })?;
    line.push(LINE_END);
    Ok(line)
}

impl Message {
    /// The message as one line, line end included.
    pub fn encode(&self) -> Result<String, CodecError> {
        let mut line = serde_json::to_string(self)?;
        line.push(LINE_END);
        Ok(line)
    }

    pub fn decode(line: &str) -> Result<Self, CodecError> {
        Ok(serde_json::from_str(line)?)
    }
}

/// The method of a notification as this crate writes it, without reading the rest of the line. `None`
/// for any other line, which [`Message::decode`] still reads.
pub fn method_of(line: &str) -> Option<&str> {
    let rest = line.strip_prefix(NOTIFICATION_START)?;
    let method = &rest[..rest.find('"')?];
    (!method.contains('\\')).then_some(method)
}

/// What a line is about that is no [`Message`] for this end, as when it is nested too deeply to be read.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct Outline {
    pub id: Option<RequestId>,
    pub method: Option<String>,
    params: OutlineParams,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct OutlineParams {
    session_id: Option<String>,
}

impl Outline {
    pub fn of(line: &str) -> Result<Self, CodecError> {
        Ok(serde_json::from_str(line)?)
    }

    pub fn session_id(&self) -> Option<&str> {
        self.params.session_id.as_deref()
    }
}

#[derive(Deserialize)]
struct RawMessage {
    jsonrpc: JsonRpc,
    #[serde(default)]
    id: Option<RequestId>,
    #[serde(default)]
    method: Option<String>,
    #[serde(default)]
    params: Value,
    #[serde(default, deserialize_with = "present")]
    result: Option<Value>,
    #[serde(default)]
    error: Option<RpcError>,
}

/// Keeps `"result": null`, a valid result, apart from an absent one.
fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

impl<'de> Deserialize<'de> for Message {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let RawMessage {
            jsonrpc,
            id,
            method,
            params,
            result,
            error,
        } = RawMessage::deserialize(deserializer)?;
        let (id, outcome) = match (method, id, result, error) {
            (Some(method), Some(id), None, None) => {
                return Ok(Self::Request(Request {
                    jsonrpc,
                    id,
                    method,
                    params,
                }));
            }
            (Some(method), None, None, None) => {
                return Ok(Self::Notification(Notification {
                    jsonrpc,
                    method,
                    params,
                }));
            }
            (None, _, Some(_), Some(_)) => return Err(D::Error::custom(RESULT_AND_ERROR)),
            (None, Some(id), Some(result), None) => (Some(id), Outcome::Result(result)),
            (None, id, None, Some(error)) => (id, Outcome::Error(error)),
            _ => return Err(D::Error::custom(NOT_A_MESSAGE)),
        };
        Ok(Self::Response(Response {
            jsonrpc,
            id,
            outcome,
        }))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::{
        INVALID_REQUEST, LINE_END, Message, NOT_A_MESSAGE, Notification, Outline, RESULT_AND_ERROR,
        Request, RequestId, Response, RpcError, encode_notification, method_of,
    };

    const METHOD: &str = "_makima/test";
    const MULTILINE: &str = "one\ntwo";

    fn request() -> Message {
        let id = RequestId::Text("a".into());
        Message::Request(Request::new(id, METHOD, &json!({ "text": MULTILINE })).unwrap())
    }

    fn notification() -> Message {
        Message::Notification(Notification::new(METHOD, &()).unwrap())
    }

    fn null_result() -> Message {
        Message::Response(Response::result(RequestId::Number(1), &()).unwrap())
    }

    fn unidentified_error() -> Message {
        Message::Response(Response::error(
            None,
            RpcError::new(INVALID_REQUEST, METHOD),
        ))
    }

    #[test_case(notification().encode().unwrap() ; "a_message")]
    #[test_case(encode_notification(METHOD, &json!({ "a": 1 })).unwrap() ; "one_encoded_at_once")]
    fn the_method_of_a_notification_is_known_before_it_is_read(line: String) {
        assert_eq!(method_of(&line), Some(METHOD));
    }

    #[test_case(&request().encode().unwrap() ; "a_request")]
    #[test_case(r#"{"method":"_makima/test","jsonrpc":"2.0"}"# ; "another_order")]
    #[test_case(r#"{"jsonrpc":"2.0","method":"_makima/\"test"}"# ; "an_escaped_method")]
    fn any_other_line_is_left_to_be_read(line: &str) {
        assert_eq!(method_of(line), None);
    }

    #[test]
    fn a_line_that_is_nested_too_deeply_still_says_what_it_is_about() {
        const DEPTH: usize = 1000;
        let deep = format!("{}{}", "[".repeat(DEPTH), "]".repeat(DEPTH));
        let line = format!(
            r#"{{"jsonrpc":"2.0","id":7,"method":"{METHOD}","params":{{"a":{deep},"session_id":"s"}}}}"#
        );
        assert!(Message::decode(&line).is_err());
        let outline = Outline::of(&line).unwrap();
        assert_eq!(outline.id, Some(RequestId::Number(7)));
        assert_eq!(outline.method.as_deref(), Some(METHOD));
        assert_eq!(outline.session_id(), Some("s"));
    }

    #[test_case(request() ; "request_with_a_line_end_in_its_text")]
    #[test_case(notification() ; "notification_without_params")]
    #[test_case(null_result() ; "null_is_a_result")]
    #[test_case(unidentified_error() ; "error_without_id")]
    #[test_case(Message::Response(Response::error(Some(RequestId::Number(1)), RpcError::no_client_attached())) ; "error")]
    fn a_message_is_one_line_and_round_trips(message: Message) {
        let line = message.encode().unwrap();
        assert_eq!(line.find(LINE_END), Some(line.len() - 1));
        assert_eq!(Message::decode(&line).unwrap(), message);
    }

    #[test_case(r#"{"jsonrpc":"2.0","id":1,"result":1,"error":{"code":1,"message":""}}"#, RESULT_AND_ERROR ; "result_and_error")]
    #[test_case(r#"{"jsonrpc":"2.0","id":1}"#, NOT_A_MESSAGE ; "bare_id")]
    #[test_case(r#"{"jsonrpc":"2.0","result":1}"#, NOT_A_MESSAGE ; "result_without_id")]
    #[test_case(r#"{"jsonrpc":"1.0","id":1,"method":"m"}"#, "unsupported jsonrpc version" ; "wrong_version")]
    fn malformed_messages_are_refused(line: &str, expected: &str) {
        let error = Message::decode(line).unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
    }
}
