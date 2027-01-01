//! The wire format between `RemoteStore` and `storage serve`: JSON-RPC 2.0
//! text frames on one WebSocket at [`STORE_PATH`]. The first frame must be a
//! [`Request::Hello`]; every other request mirrors one `Store` method, with
//! the trait's serde types as params and results.

use std::time::Duration;

use async_tungstenite::tungstenite::protocol::WebSocketConfig;
use makima_storage::store::{
    CwdKey, LeaseToken, ListFilter, MAX_RECORD_BYTES, NewSession, RecordIn, Setting, StoreError,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const PROTOCOL_VERSION: u32 = 3;
pub const MAKIMA_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const STORE_PATH: &str = "/v1/store";
pub const MAX_MESSAGE_BYTES: usize = 64 << 20;
/// Room for what a message carries around its records.
const ENVELOPE_BYTES: usize = 1 << 20;
const _: () = assert!(MAX_RECORD_BYTES + ENVELOPE_BYTES <= MAX_MESSAGE_BYTES);
pub const HELLO_ID: u64 = 0;
/// Both ends ping this often and drop a peer that leaves
/// [`MAX_MISSED_PONGS`] pings unanswered.
pub const PING_INTERVAL: Duration = Duration::from_secs(10);
pub const MAX_MISSED_PONGS: u32 = 2;
const JSONRPC: &str = "2.0";
pub(crate) const TOKEN_BYTES: usize = 32;

/// A store call failed; `data` carries the `StoreError` itself.
pub const STORE_ERROR: i64 = -32000;
pub const UNAUTHORIZED: i64 = -32001;
pub const PROTOCOL_MISMATCH: i64 = -32002;
/// A call arrived before a successful hello.
pub const NOT_READY: i64 = -32003;
pub const INVALID_REQUEST: i64 = -32600;

pub const UNAUTHORIZED_MSG: &str = "storage server rejected the token";
pub const NOT_READY_MSG: &str = "the first request must be hello";

pub fn mismatch_message(
    server_version: &str,
    server_protocol: u32,
    client_version: &str,
    client_protocol: u32,
) -> String {
    format!(
        "storage server runs makima {server_version} (protocol {server_protocol}), this makima is {client_version} (protocol {client_protocol}); update one of them"
    )
}

pub fn ws_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE_BYTES))
        .max_frame_size(Some(MAX_MESSAGE_BYTES))
}

/// A fresh 256-bit token, hex encoded.
pub fn generate_token() -> String {
    let mut bytes = [0u8; TOKEN_BYTES];
    getrandom::fill(&mut bytes).expect("os random source failed");
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Compares in time that depends only on the length, which is public.
pub fn token_matches(expected: &str, given: &str) -> bool {
    expected.len() == given.len()
        && expected
            .bytes()
            .zip(given.bytes())
            .fold(0u8, |diff, (a, b)| diff | (a ^ b))
            == 0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Welcome {
    pub protocol_version: u32,
    pub makima_version: String,
}

impl Default for Welcome {
    fn default() -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            makima_version: MAKIMA_VERSION.to_owned(),
        }
    }
}

macro_rules! requests {
    ($($method:literal => $variant:ident { $($field:ident: $ty:ty),* $(,)? }),* $(,)?) => {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(tag = "method", content = "params")]
        pub enum Request {
            $(
                #[serde(rename = $method)]
                $variant { $($field: $ty),* },
            )*
        }

        impl Request {
            pub fn method(&self) -> &'static str {
                match self {
                    $(Self::$variant { .. } => $method,)*
                }
            }
        }
    };
}

requests! {
    "hello" => Hello { token: String, protocol_version: u32, makima_version: String },
    "session.publish" => PublishSession { lease: LeaseToken, head: NewSession, staged: u64, records: Vec<RecordIn> },
    "session.publish_stage" => PublishStage {
        lease: LeaseToken,
        session_id: String,
        base_ord: u64,
        records: Vec<RecordIn>,
    },
    "session.append" => Append { lease: LeaseToken, session_id: String, base_ord: u64, records: Vec<RecordIn> },
    "session.rewrite_legacy_stage" => RewriteLegacyStage {
        lease: LeaseToken,
        session_id: String,
        base_ord: u64,
        records: Vec<RecordIn>,
    },
    "session.rewrite_legacy_commit" => RewriteLegacyCommit {
        lease: LeaseToken,
        session_id: String,
        expected_log_version: u32,
        expected_next_ord: u64,
        staged_count: u64,
    },
    "session.head" => JournalHead { session_id: String },
    "session.records" => Records { session_id: String, after_ord: Option<u64>, limit_bytes: usize },
    "session.list" => List { filter: ListFilter },
    "session.latest" => Latest { cwd: CwdKey },
    "schema_version" => SchemaVersion {},
    "session.delete" => DeleteSession { session_id: String, own: Option<LeaseToken> },
    "lease.claim" => Claim { session_id: String, pid: u32, previous: Option<LeaseToken> },
    "lease.heartbeat" => Heartbeat { lease: LeaseToken },
    "lease.release" => Release { lease: LeaseToken },
    "lease.open_elsewhere" => OpenElsewhere { session_id: String, own: Option<LeaseToken> },
    "state.settings" => Settings { keys: Vec<String> },
    "state.put_settings" => PutSettings { expected: Vec<Setting>, writes: Vec<Setting> },
    "state.push_recent_model" => PushRecentModel { model: String, max: usize },
    "state.recent_models" => RecentModels { limit: usize },
    "state.push_input_history" => PushInputHistory { entry: String, cap: usize },
    "state.input_history" => InputHistory { limit: usize },
    "state.remove_input_history" => RemoveInputHistory { id: u64 },
    "state.trusted_folders" => TrustedFolders {},
    "state.trust_folder" => TrustFolder { path: String, files: Vec<String> },
    "state.cover_trusted_file" => CoverTrustedFile { path: String, file: String },
    "state.reject_folder" => RejectFolder { path: String },
    "state.forget_folder" => ForgetFolder { candidates: Vec<String> },
    "state.plugin_get" => PluginStateGet { lease: LeaseToken, plugin: String, key: String },
    "state.plugin_put" => PluginStatePut { lease: LeaseToken, plugin: String, key: String, value: String },
    "state.plugin_delete" => PluginStateDelete { lease: LeaseToken, plugin: String, key: String },
}

impl Request {
    pub fn hello(token: &str) -> Self {
        Self::Hello {
            token: token.to_owned(),
            protocol_version: PROTOCOL_VERSION,
            makima_version: MAKIMA_VERSION.to_owned(),
        }
    }

    /// The session a call concerns, for logs.
    pub fn session_id(&self) -> Option<&str> {
        match self {
            Self::PublishSession { lease, .. }
            | Self::Heartbeat { lease }
            | Self::Release { lease }
            | Self::PluginStateGet { lease, .. }
            | Self::PluginStatePut { lease, .. }
            | Self::PluginStateDelete { lease, .. } => Some(&lease.session_id),
            Self::Append { session_id, .. }
            | Self::PublishStage { session_id, .. }
            | Self::RewriteLegacyStage { session_id, .. }
            | Self::RewriteLegacyCommit { session_id, .. }
            | Self::JournalHead { session_id }
            | Self::Records { session_id, .. }
            | Self::DeleteSession { session_id, .. }
            | Self::Claim { session_id, .. }
            | Self::OpenElsewhere { session_id, .. } => Some(session_id),
            _ => None,
        }
    }

    /// The bulk bytes a call carries. Its frame holds every one of them, so
    /// past the message limit the call is too large without encoding it.
    pub fn payload_bytes(&self) -> usize {
        match self {
            Self::PublishSession { records, .. }
            | Self::PublishStage { records, .. }
            | Self::Append { records, .. }
            | Self::RewriteLegacyStage { records, .. } => records
                .iter()
                .map(|record| record.kind.len() + record.payload.len())
                .sum(),
            Self::PluginStatePut { value, .. } => value.len(),
            _ => 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RpcRequest {
    pub jsonrpc: String,
    pub id: u64,
    #[serde(flatten)]
    pub request: Request,
}

impl RpcRequest {
    pub fn new(id: u64, request: Request) -> Self {
        Self {
            jsonrpc: JSONRPC.to_owned(),
            id,
            request,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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

    /// The `StoreError` this error carries, or a protocol error naming it.
    pub fn into_store_error(self) -> StoreError {
        self.data
            .filter(|_| self.code == STORE_ERROR)
            .and_then(|data| serde_json::from_value(data).ok())
            .unwrap_or(StoreError::Protocol(self.message))
    }
}

impl From<&StoreError> for RpcError {
    fn from(error: &StoreError) -> Self {
        Self {
            code: STORE_ERROR,
            message: error.to_string(),
            data: serde_json::to_value(error).ok(),
        }
    }
}

/// `id` is `None` only when the request was too broken to read one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RpcResponse {
    pub jsonrpc: String,
    pub id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

impl RpcResponse {
    pub fn new(id: Option<u64>, outcome: Result<Value, RpcError>) -> Self {
        let (result, error) = match outcome {
            Ok(result) => (Some(result), None),
            Err(error) => (None, Some(error)),
        };
        Self {
            jsonrpc: JSONRPC.to_owned(),
            id,
            result,
            error,
        }
    }

    pub fn into_outcome(self) -> Result<Value, RpcError> {
        match self.error {
            Some(error) => Err(error),
            None => Ok(self.result.unwrap_or(Value::Null)),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::*;

    #[test_case("abcd", "abcd", true; "equal")]
    #[test_case("abcd", "abce", false; "last_byte_differs")]
    #[test_case("abcd", "abc", false; "shorter")]
    #[test_case("abcd", "abcde", false; "longer")]
    #[test_case("", "", true; "both_empty")]
    fn token_matches_cases(expected: &str, given: &str, matches: bool) {
        assert_eq!(token_matches(expected, given), matches);
    }

    #[test]
    fn generated_tokens_are_256_bit_hex() {
        let token = generate_token();
        assert_eq!(token.len(), TOKEN_BYTES * 2);
        assert!(token.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert_ne!(token, generate_token());
    }

    #[test]
    fn request_frame_is_json_rpc() {
        let frame = RpcRequest::new(
            7,
            Request::Release {
                lease: LeaseToken {
                    session_id: "s".into(),
                    token: "t".into(),
                    pid: 1,
                },
            },
        );

        let value = serde_json::to_value(&frame).unwrap();

        assert_eq!(value["jsonrpc"], JSONRPC);
        assert_eq!(value["id"], 7);
        assert_eq!(value["method"], "lease.release");
        assert_eq!(value["params"]["lease"]["session_id"], "s");
        assert_eq!(serde_json::from_value::<RpcRequest>(value).unwrap(), frame);
    }

    #[test_case(StoreError::Disconnected; "unit_variant")]
    #[test_case(StoreError::LeaseLost { session_id: "s".into() }; "struct_variant")]
    #[test_case(StoreError::NotFound("s".into()); "tuple_variant")]
    fn store_error_round_trips_through_rpc_error(error: StoreError) {
        let wire: RpcError =
            serde_json::from_str(&serde_json::to_string(&RpcError::from(&error)).unwrap()).unwrap();

        assert_eq!(wire.code, STORE_ERROR);
        assert_eq!(wire.message, error.to_string());
        assert_eq!(wire.into_store_error(), error);
    }

    /// Makimas of other versions have these.
    #[test_case(StoreError::Sqlite("e".into()), "makima.db: e", json!({"Sqlite": "e"}))]
    #[test_case(StoreError::Busy, "makima.db is busy: another makima kept it locked", json!("Busy"))]
    #[test_case(StoreError::Io("e".into()), "storage: e", json!({"Io": "e"}))]
    #[test_case(StoreError::SchemaTooNew { found: 3, supported: 2 }, "makima.db was upgraded by a newer makima (schema 3, this build supports 2); update makima", json!({"SchemaTooNew": {"found": 3, "supported": 2}}))]
    #[test_case(StoreError::SchemaRetired { found: 7 }, "the file has schema 7 of an older makima, which this build no longer reads", json!({"SchemaRetired": {"found": 7}}))]
    #[test_case(StoreError::NoSpace { path: "p".into(), needed: 1 << 20, free: 0 }, "p has to be upgraded, which needs about 1 MiB of free disk space, and 0 MiB are free; nothing was changed. Free some space and start makima again", json!({"NoSpace": {"path": "p", "needed": 1 << 20, "free": 0}}))]
    #[test_case(StoreError::LeaseLost { session_id: "s".into() }, "session s lease is held by another makima", json!({"LeaseLost": {"session_id": "s"}}))]
    #[test_case(StoreError::OpenElsewhere, "session is open in another terminal; close it there first", json!("OpenElsewhere"))]
    #[test_case(StoreError::AppendConflict { session_id: "s".into(), ord: 4 }, "session s journal conflicts at record 4", json!({"AppendConflict": {"session_id": "s", "ord": 4}}))]
    #[test_case(StoreError::NotFound("s".into()), "session s not found", json!({"NotFound": "s"}))]
    #[test_case(StoreError::InvalidSessionId("s".into()), "\"s\" is not a makima session id", json!({"InvalidSessionId": "s"}))]
    #[test_case(StoreError::Disconnected, "storage disconnected", json!("Disconnected"))]
    #[test_case(StoreError::Timeout, "storage call timed out; its outcome is unknown", json!("Timeout"))]
    #[test_case(StoreError::Protocol("e".into()), "storage protocol: e", json!({"Protocol": "e"}))]
    #[test_case(StoreError::TooLarge { bytes: 2, limit: 1 }, "a 2 byte storage message exceeds the 1 byte limit", json!({"TooLarge": {"bytes": 2, "limit": 1}}))]
    #[test_case(StoreError::NetworkFilesystem { path: "p".into(), fstype: "nfs".into() }, "state dir p is on a shared mount (nfs); run `makima storage serve` on the host so this makima connects to it, or keep the state dir on a local disk", json!({"NetworkFilesystem": {"path": "p", "fstype": "nfs"}}))]
    fn a_store_error_is_written_as_it_always_was(error: StoreError, message: &str, data: Value) {
        let frame = RpcResponse::new(Some(7), Err(RpcError::from(&error)));
        assert_eq!(
            serde_json::to_value(frame).unwrap(),
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "error": {"code": -32000, "message": message, "data": data},
            })
        );
    }

    #[test]
    fn foreign_error_becomes_protocol_error() {
        let error = RpcError::new(UNAUTHORIZED, UNAUTHORIZED_MSG);

        assert_eq!(
            error.into_store_error(),
            StoreError::Protocol(UNAUTHORIZED_MSG.to_owned())
        );
    }
}
