use makima_agent::{
    EffectiveAgentConfig, TurnFailureKind, TurnOrigin, TurnOutcome, TurnProvenance, TurnResult,
};
use makima_providers::{Model, ModelReport, ModelSettings, TokenUsage};
use serde::Serialize;
use serde_json::{Value as JsonValue, json};

use crate::api::util::lua_serde::{LuaJson, into_lua_serde};

const CANCELLED_ERROR_KIND: &str = "cancelled";
const COMPLETED_STATUS: &str = "completed";
const FAILED_STATUS: &str = "failed";
const CANCELLED_STATUS: &str = "cancelled";

/// The model a live agent runs on: its prepared model always resolves.
pub(crate) fn model_report(config: &EffectiveAgentConfig) -> ModelReport {
    let settings = ModelSettings {
        thinking: config.thinking,
        fast: config.fast,
    };
    ModelReport::Resolved(Box::new(Model::clone(&config.model).resolve(settings)))
}

pub(crate) fn selection_json(config: &EffectiveAgentConfig) -> JsonValue {
    json!(model_report(config))
}

/// Who admitted a turn; provenance only.
#[derive(Serialize)]
struct TurnOriginView {
    kind: &'static str,
    plugin: Option<String>,
    plugin_generation: Option<u64>,
    source_agent: Option<String>,
    source_turn: Option<String>,
}

impl From<&TurnProvenance> for TurnOriginView {
    fn from(origin: &TurnProvenance) -> Self {
        Self {
            kind: match origin.origin {
                TurnOrigin::Internal => "internal",
                TurnOrigin::User => "user",
                TurnOrigin::Plugin => "plugin",
            },
            plugin: origin.plugin.clone(),
            plugin_generation: origin.plugin_generation,
            source_agent: origin.source_agent.map(|id| id.to_string()),
            source_turn: origin.source_turn.map(|id| id.to_string()),
        }
    }
}

pub(crate) fn origin_json(origin: &TurnProvenance) -> JsonValue {
    json!(TurnOriginView::from(origin))
}

fn error_kind(kind: TurnFailureKind) -> &'static str {
    match kind {
        TurnFailureKind::ContextOverflow => "context_overflow",
        TurnFailureKind::Aborted => "aborted",
        TurnFailureKind::Provider | TurnFailureKind::Authentication | TurnFailureKind::Timeout => {
            "provider"
        }
        TurnFailureKind::Tool => "tool",
        TurnFailureKind::Compaction => "compaction",
        TurnFailureKind::Transport
        | TurnFailureKind::InvalidResponse
        | TurnFailureKind::Internal => "internal",
    }
}

/// A background call that still ran when its turn ended.
#[derive(Serialize)]
struct BackgroundCallView {
    id: String,
    tool: String,
    summary: String,
}

#[derive(Serialize)]
struct TurnErrorView {
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

/// A settled turn as `AgentTurn:result` and `TurnEnd` report it.
#[derive(Serialize)]
pub(in crate::api::agent) struct TurnResultView {
    agent_id: String,
    turn_id: String,
    status: &'static str,
    text: String,
    usage: TokenUsage,
    output: Vec<LuaJson>,
    origin: TurnOriginView,
    duration_ms: u64,
    input_tokens: u32,
    output_tokens: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<TurnErrorView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retryable: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cancellation_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    captured: Option<LuaJson>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    background_calls: Vec<BackgroundCallView>,
}

into_lua_serde!(TurnResultView);

impl From<&TurnResult> for TurnResultView {
    fn from(result: &TurnResult) -> Self {
        let outcome = &result.outcome;
        let usage = outcome.usage();
        let mut view = Self {
            agent_id: outcome.agent_id().to_string(),
            turn_id: outcome.turn_id().to_string(),
            status: COMPLETED_STATUS,
            text: result.text.clone(),
            usage,
            output: result.output.iter().cloned().map(LuaJson).collect(),
            origin: TurnOriginView::from(&result.provenance),
            duration_ms: result.duration_ms,
            input_tokens: usage.total_input(),
            output_tokens: usage.output,
            reason: None,
            error: None,
            user_message: None,
            retryable: None,
            cancellation_reason: None,
            captured: result.output.last().cloned().map(LuaJson),
            background_calls: result
                .background_calls
                .iter()
                .map(|call| BackgroundCallView {
                    id: call.tool_use_id.clone(),
                    tool: call.tool.clone(),
                    summary: call.summary.clone(),
                })
                .collect(),
        };
        match outcome {
            TurnOutcome::Completed { reason, .. } => view.reason = Some(reason.to_string()),
            TurnOutcome::Failed { failure, .. } => {
                view.status = FAILED_STATUS;
                view.error = Some(TurnErrorView {
                    kind: error_kind(failure.kind),
                    message: Some(failure.diagnostic.clone()),
                });
                view.user_message = Some(failure.user_message.clone());
                view.retryable = Some(failure.retryable);
            }
            TurnOutcome::Cancelled { reason, .. } => {
                view.status = CANCELLED_STATUS;
                view.error = Some(TurnErrorView {
                    kind: CANCELLED_ERROR_KIND,
                    message: None,
                });
                view.cancellation_reason = Some(reason.to_string());
            }
        }
        view
    }
}

pub(crate) fn result_json(result: &TurnResult) -> JsonValue {
    json!(TurnResultView::from(result))
}
