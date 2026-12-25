//! Claude Code's SDK stream-json wire format: the messages makima writes and
//! reads, the tool names Claude Code knows, and the stream events it expects.
//!
//! Per-message wire ids (`uuid`, assistant `message.id`) use UUIDv7 in the
//! hyphenated-hex shape Claude Code SDK consumers expect, rather than makima's
//! base58 `MakimaId` form.

use makima_domain::id::SessionRef;
use makima_providers::{ImageSource, StopReason, TokenUsage};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

pub(super) const TOOL_NAME_MAP: &[(&str, &str)] = &[
    ("bash", "Bash"),
    ("read", "Read"),
    ("edit", "Edit"),
    ("write", "Write"),
    ("grep", "Grep"),
    ("glob", "Glob"),
    ("todo_write", "TodoWrite"),
    ("webfetch", "WebFetch"),
    ("websearch", "WebSearch"),
    ("task_spawn", "Task"),
    ("multiedit", "MultiEdit"),
    ("code_execution", "CodeExecution"),
    ("index", "Index"),
    ("memory", "Memory"),
    ("question", "Question"),
    ("skill", "Skill"),
];

/// Emits a hyphenated-hex UUIDv7 string for Claude Code SDK wire ids
/// (message.id, assistant message.id, control request IDs).
#[allow(clippy::disallowed_methods)]
pub(super) fn wire_uuid() -> String {
    uuid::Uuid::now_v7().to_string()
}

#[derive(Serialize)]
pub(super) struct WireMessage {
    #[serde(flatten)]
    pub(super) inner: WireInner,
    pub(super) session_id: SessionRef,
    pub(super) uuid: String,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum WireInner {
    System(SystemPayload),
    Assistant(AssistantPayload),
    User(UserPayload),
    ToolCall(ToolCallPayload),
    Result(ResultPayload),
    StreamEvent(StreamEventPayload),
    ControlResponse(ControlResponsePayload),
    ControlRequest(ControlRequestPayload),
    ControlCancelRequest(ControlCancelRequestPayload),
}

#[derive(Serialize)]
pub(super) struct SystemPayload {
    pub(super) subtype: &'static str,
    #[serde(flatten)]
    pub(super) extra: Value,
}

#[derive(Serialize)]
pub(super) struct AssistantPayload {
    pub(super) message: AssistantMessage,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) parent_tool_use_id: Option<String>,
}

#[derive(Serialize)]
pub(super) struct AssistantMessage {
    pub(super) id: String,
    pub(super) model: String,
    pub(super) role: &'static str,
    pub(super) content: Value,
    pub(super) stop_reason: Option<StopReason>,
    pub(super) usage: TokenUsage,
}

#[derive(Serialize)]
pub(super) struct UserPayload {
    pub(super) message: UserMessage,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) parent_tool_use_id: Option<String>,
}

#[derive(Serialize)]
pub(super) struct UserMessage {
    pub(super) role: &'static str,
    pub(super) content: Value,
}

/// How far a tool call got. Sent for every call, those that another call made
/// included, next to the messages of Claude Code, which know nothing of those.
#[derive(Serialize)]
pub(super) struct ToolCallPayload {
    pub(super) id: String,
    /// The call that made this one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) parent_id: Option<String>,
    /// The name it is registered under.
    pub(super) tool: String,
    /// What sort of tool it says it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) kind: Option<String>,
    pub(super) status: ToolCallStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) input: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) output: Option<String>,
    /// Missing for a call that never ran, such as a denied one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) duration_ms: Option<u128>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) parent_tool_use_id: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ToolCallStatus {
    /// The input is still to come.
    Pending,
    /// It can still wait for a permission.
    Started,
    Completed,
    Failed,
}

#[derive(Serialize)]
pub(super) struct ResultPayload {
    pub(super) subtype: &'static str,
    pub(super) is_error: bool,
    pub(super) duration_ms: u128,
    pub(super) duration_api_ms: u128,
    pub(super) num_turns: u32,
    pub(super) result: String,
    pub(super) total_cost_usd: f64,
    pub(super) usage: TokenUsage,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) permission_denials: Vec<Value>,
}

#[derive(Serialize)]
pub(super) struct StreamEventPayload {
    pub(super) event: Value,
}

#[derive(Serialize)]
pub(super) struct ControlResponsePayload {
    pub(super) response: ControlResponseInner,
}

#[derive(Serialize)]
pub(super) struct ControlResponseInner {
    pub(super) subtype: &'static str,
    pub(super) request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) response: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) error: Option<String>,
}

#[derive(Serialize)]
pub(super) struct ControlRequestPayload {
    pub(super) request_id: String,
    pub(super) request: ControlRequestInner,
}

/// The answer to the request {request_id} is not needed anymore.
#[derive(Serialize)]
pub(super) struct ControlCancelRequestPayload {
    pub(super) request_id: String,
}

#[derive(Serialize)]
pub(super) struct ControlRequestInner {
    pub(super) subtype: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) tool_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) input: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) tool_use_id: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum InboundMessageType {
    User,
    ControlRequest,
    ControlResponse,
    ControlCancelRequest,
    Unknown(String),
}

impl<'de> Deserialize<'de> for InboundMessageType {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Ok(match value.as_str() {
            "user" => Self::User,
            "control_request" => Self::ControlRequest,
            "control_response" => Self::ControlResponse,
            "control_cancel_request" => Self::ControlCancelRequest,
            _ => Self::Unknown(value),
        })
    }
}

#[derive(Deserialize)]
pub(super) struct InboundMessage {
    #[serde(rename = "type")]
    pub(super) msg_type: InboundMessageType,
    #[serde(flatten)]
    pub(super) payload: Value,
}

#[derive(serde::Deserialize)]
pub(super) struct InboundUser {
    pub(super) message: InboundUserMessage,
}

#[derive(serde::Deserialize)]
pub(super) struct InboundUserMessage {
    pub(super) content: Value,
}

#[derive(serde::Deserialize)]
pub(super) struct InboundControlRequest {
    pub(super) request_id: String,
    pub(super) request: InboundControlRequestInner,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum InboundControlRequestType {
    Initialize,
    Interrupt,
    SetPermissionMode,
    SetModel,
    Unknown(String),
}

impl<'de> Deserialize<'de> for InboundControlRequestType {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Ok(match value.as_str() {
            "initialize" => Self::Initialize,
            "interrupt" => Self::Interrupt,
            "set_permission_mode" => Self::SetPermissionMode,
            "set_model" => Self::SetModel,
            _ => Self::Unknown(value),
        })
    }
}

#[derive(Deserialize)]
pub(super) struct InboundControlRequestInner {
    pub(super) subtype: InboundControlRequestType,
    #[serde(flatten)]
    pub(super) extra: Value,
}

#[derive(serde::Deserialize)]
pub(super) struct InboundControlResponse {
    pub(super) response: Value,
}

#[derive(serde::Deserialize)]
pub(super) struct InboundControlCancelRequest {
    pub(super) request_id: String,
}

// StreamSynth owns all Anthropic stream state. Each method returns every wire
// event the transition needs (closing the old block, opening a new message, ...)
// so callers never have to track block lifecycle themselves.

#[derive(Clone, Copy, PartialEq)]
pub(super) enum BlockKind {
    Text,
    Thinking,
}

pub(super) struct StreamSynth {
    pub(super) block_index: i32,
    pub(super) started: bool,
    pub(super) current_block: Option<BlockKind>,
}

impl StreamSynth {
    pub(super) fn new() -> Self {
        Self {
            block_index: -1,
            started: false,
            current_block: None,
        }
    }

    pub(super) fn reset(&mut self) {
        *self = Self::new();
    }

    pub(super) fn text_delta(&mut self, model: &str, text: &str) -> Vec<Value> {
        let mut events = self.ensure_block(model, BlockKind::Text);
        events.push(serde_json::json!({
            "type": "content_block_delta",
            "index": self.block_index,
            "delta": {"type": "text_delta", "text": text}
        }));
        events
    }

    pub(super) fn thinking_delta(&mut self, model: &str, text: &str) -> Vec<Value> {
        let mut events = self.ensure_block(model, BlockKind::Thinking);
        events.push(serde_json::json!({
            "type": "content_block_delta",
            "index": self.block_index,
            "delta": {"type": "thinking_delta", "thinking": text}
        }));
        events
    }

    pub(super) fn tool_use(
        &mut self,
        model: &str,
        id: &str,
        name: &str,
        input_json: &str,
    ) -> Vec<Value> {
        let mut events = self.ensure_started(model);
        events.extend(self.close_block());
        self.block_index += 1;
        events.push(serde_json::json!({
            "type": "content_block_start",
            "index": self.block_index,
            "content_block": {"type": "tool_use", "id": id, "name": name, "input": {}}
        }));
        events.push(serde_json::json!({
            "type": "content_block_delta",
            "index": self.block_index,
            "delta": {"type": "input_json_delta", "partial_json": input_json}
        }));
        events.push(self.block_stop());
        events
    }

    pub(super) fn finish_message(&mut self, usage: &TokenUsage) -> Vec<Value> {
        if !self.started {
            return Vec::new();
        }
        let mut events: Vec<Value> = self.close_block().into_iter().collect();
        events.push(serde_json::json!({
            "type": "message_delta",
            "delta": {"stop_reason": null},
            "usage": {"output_tokens": usage.output}
        }));
        events.push(serde_json::json!({"type": "message_stop"}));
        self.reset();
        events
    }

    pub(super) fn ensure_started(&mut self, model: &str) -> Vec<Value> {
        if self.started {
            return Vec::new();
        }
        self.started = true;
        vec![serde_json::json!({
            "type": "message_start",
            "message": {
                "id": wire_uuid(),
                "type": "message",
                "role": "assistant",
                "content": [],
                "model": model,
                "stop_reason": null,
                "usage": {"input_tokens": 0, "output_tokens": 0}
            }
        })]
    }

    pub(super) fn ensure_block(&mut self, model: &str, kind: BlockKind) -> Vec<Value> {
        let mut events = self.ensure_started(model);
        if self.current_block == Some(kind) {
            return events;
        }
        events.extend(self.close_block());
        self.block_index += 1;
        self.current_block = Some(kind);
        let content_block = match kind {
            BlockKind::Text => serde_json::json!({"type": "text", "text": ""}),
            BlockKind::Thinking => serde_json::json!({"type": "thinking", "thinking": ""}),
        };
        events.push(serde_json::json!({
            "type": "content_block_start",
            "index": self.block_index,
            "content_block": content_block
        }));
        events
    }

    pub(super) fn close_block(&mut self) -> Option<Value> {
        self.current_block.take().map(|_| self.block_stop())
    }

    pub(super) fn thinking_block_end(&mut self) -> Vec<Value> {
        if self.current_block == Some(BlockKind::Thinking) {
            self.close_block().into_iter().collect()
        } else {
            Vec::new()
        }
    }

    pub(super) fn block_stop(&self) -> Value {
        serde_json::json!({
            "type": "content_block_stop",
            "index": self.block_index,
        })
    }
}

pub(super) fn makima_to_claude_tool_name(name: &str) -> &str {
    TOOL_NAME_MAP
        .iter()
        .find(|(m, _)| *m == name)
        .map(|(_, c)| *c)
        .unwrap_or(name)
}

pub(super) fn content_text(content: &Value) -> Option<String> {
    match content {
        Value::String(s) => Some(s.clone()),
        Value::Array(blocks) => Some(
            blocks
                .iter()
                .filter_map(|b| {
                    (b.get("type").and_then(Value::as_str) == Some("text"))
                        .then(|| b.get("text").and_then(Value::as_str))
                        .flatten()
                })
                .collect::<Vec<_>>()
                .join("\n"),
        ),
        _ => None,
    }
}

// Claude Code stream-json block shape:
// {"type":"image","source":{"type":"base64","media_type":"image/png","data":"..."}}
// `source` deserializes straight into ImageSource; malformed blocks are skipped.
pub(super) fn content_images(content: &Value) -> Vec<ImageSource> {
    let Value::Array(blocks) = content else {
        return Vec::new();
    };
    blocks
        .iter()
        .filter(|b| b.get("type").and_then(Value::as_str) == Some("image"))
        .filter_map(|b| serde_json::from_value::<ImageSource>(b.get("source")?.clone()).ok())
        .collect()
}

pub(super) fn map_tool_names_in_content(content: &Value) -> Value {
    match content {
        Value::Array(blocks) => {
            let mapped: Vec<Value> = blocks
                .iter()
                .map(|block| {
                    if block.get("type").and_then(Value::as_str) == Some("tool_use")
                        && let Some(name) = block.get("name").and_then(Value::as_str)
                    {
                        let mut b = block.clone();
                        b["name"] = Value::String(makima_to_claude_tool_name(name).to_string());
                        return b;
                    }
                    block.clone()
                })
                .collect();
            Value::Array(mapped)
        }
        other => other.clone(),
    }
}
