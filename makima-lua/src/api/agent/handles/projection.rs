use makima_agent::{
    EffectiveAgentConfig, TurnFailureKind, TurnOrigin, TurnOutcome, TurnProvenance, TurnResult,
};
use makima_providers::{Model, ModelReport, ModelSettings};
use mlua::{Lua, LuaSerdeExt, Table, Value as LuaValue};
use serde_json::{Value as JsonValue, json};

use crate::api::util::convert::json_to_lua;
use crate::provider::serialize_options;

const TURN_RESULT_NOT_TABLE: &str = "turn result projection is not a table";
const CANCELLED_ERROR_KIND: &str = "cancelled";

fn expect_table(value: LuaValue, error: &'static str) -> mlua::Result<Table> {
    match value {
        LuaValue::Table(table) => Ok(table),
        _ => Err(mlua::Error::runtime(error)),
    }
}

/// The model a live agent runs on: its prepared model always resolves.
pub(crate) fn model_report(config: &EffectiveAgentConfig) -> ModelReport {
    ModelReport::Resolved(Model::clone(&config.model).resolve(ModelSettings {
        thinking: config.thinking,
        fast: config.fast,
    }))
}

pub(super) fn report_value(lua: &Lua, report: &ModelReport) -> mlua::Result<LuaValue> {
    lua.to_value_with(report, serialize_options())
}

pub(in crate::api::agent) fn result_table(lua: &Lua, result: &TurnResult) -> mlua::Result<Table> {
    expect_table(
        json_to_lua(lua, &result_json(result))?,
        TURN_RESULT_NOT_TABLE,
    )
}

pub(crate) fn selection_json(config: &EffectiveAgentConfig) -> JsonValue {
    json!(model_report(config))
}

pub(crate) fn origin_json(origin: &TurnProvenance) -> JsonValue {
    let kind = match origin.origin {
        TurnOrigin::Internal => "internal",
        TurnOrigin::User => "user",
        TurnOrigin::Plugin => "plugin",
    };
    json!({
        "kind": kind,
        "plugin": origin.plugin,
        "plugin_generation": origin.plugin_generation,
        "source_agent": origin.source_agent.map(|id| id.to_string()),
        "source_turn": origin.source_turn.map(|id| id.to_string()),
    })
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

pub(crate) fn result_json(result: &TurnResult) -> JsonValue {
    let outcome = &result.outcome;
    let usage = outcome.usage();
    let mut value = json!({
        "agent_id": outcome.agent_id().to_string(),
        "turn_id": outcome.turn_id().to_string(),
        "text": result.text,
        "usage": usage,
        "output": result.output,
        "origin": origin_json(&result.provenance),
        "duration_ms": result.duration_ms,
        "input_tokens": usage.total_input(),
        "output_tokens": usage.output,
    });
    let status = match outcome {
        TurnOutcome::Completed { reason, .. } => {
            value["reason"] = reason.to_string().into();
            "completed"
        }
        TurnOutcome::Failed { failure, .. } => {
            value["error"] = json!({
                "kind": error_kind(failure.kind),
                "message": failure.diagnostic,
            });
            value["user_message"] = failure.user_message.clone().into();
            value["retryable"] = failure.retryable.into();
            "failed"
        }
        TurnOutcome::Cancelled { reason, .. } => {
            value["error"] = json!({ "kind": CANCELLED_ERROR_KIND });
            value["cancellation_reason"] = reason.to_string().into();
            "cancelled"
        }
    };
    value["status"] = status.into();
    if let Some(output) = result.output.last() {
        value["captured"] = output.clone();
    }
    value
}
