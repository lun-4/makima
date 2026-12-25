//! `makima.model`: model catalog reads that address no agent. Reading or
//! changing an agent's model goes through its `Agent` handle.

use makima_lua_macro::{lua_fn, lua_table};
use std::sync::Arc;

use makima_domain::selection::optional_thinking;
use makima_domain::{ThinkingLevels, ThinkingRow};
use makima_providers::{ModelId, ProviderRegistry, ThinkingConfig};
use mlua::{Lua, Result as LuaResult, Value};
use serde::{Deserialize, Serialize};

use crate::api::util::lua_serde::{error_text, from_lua, to_lua};
use crate::api::util::pair::{Pair, err_pair, pair, try_pair};
use crate::api::util::selection::model_id_from_lua;

const REGISTRY_UNAVAILABLE: &str = "provider registry unavailable";

/// The part of a reported model that [`resolve_thinking`] reads.
#[derive(Deserialize)]
struct HeldThinking {
    #[serde(default, with = "optional_thinking")]
    thinking: Option<ThinkingConfig>,
    thinking_levels: Option<ThinkingLevels>,
}

#[derive(Serialize)]
struct ResolvedThinking {
    level: Option<&'static str>,
    #[serde(with = "optional_thinking")]
    sends: Option<ThinkingConfig>,
    levels: Vec<ThinkingRow>,
}

impl From<HeldThinking> for ResolvedThinking {
    fn from(held: HeldThinking) -> Self {
        let declared = held.thinking_levels.as_ref();
        let levels = ThinkingRow::offered(declared);
        Self {
            level: held
                .thinking
                .and_then(|thinking| ThinkingRow::effective(&levels, thinking, declared))
                .map(|row| row.name),
            sends: held
                .thinking
                .zip(declared)
                .map(|(thinking, declared)| declared.sends(thinking)),
            levels,
        }
    }
}

/// Describes a model without addressing any agent. Unknown providers return
/// an error.
///
/// @param model table|string The model's `{provider, id}`, or any table that
///   carries them (a model or a selection); or its `"provider/model-id"` text.
/// @return (table|nil, string|nil) The model: `{provider, id, tier,
///   thinking_support, thinking_levels, vision, max_image_edge,
///   max_image_bytes, max_images, max_request_image_bytes, fast_support,
///   tool_examples, pricing, pricing_schedule, context_window,
///   max_output_tokens, free}`, or nil and an error. `thinking_support` is
///   `"no"`, `"yes"` or `"required"`; `makima.model.resolve_thinking` reads
///   `thinking_levels`; `fast_support` is a boolean or `"pending"`. Fields the
///   provider leaves unknown are nil. `pricing` is `{input, output,
///   cache_write, cache_read, fast}` in USD per million tokens.
/// @example
/// local info = assert(makima.model.info({ provider = "anthropic", id = "claude-sonnet-4-20250514" }))
#[lua_fn]
fn info(lua: &Lua, model: Value) -> LuaResult<Pair<Value>> {
    let Some(providers) = lua.app_data_ref::<Arc<ProviderRegistry>>() else {
        return Ok(err_pair(REGISTRY_UNAVAILABLE));
    };
    let model = match model_id_from_lua(model) {
        Ok(model) => model,
        Err(error) => return Ok(err_pair(error)),
    };
    match providers.model(&model) {
        Ok(model) => Ok((Some(to_lua(lua, &model)?), None)),
        Err(error) => Ok(err_pair(error.to_string())),
    }
}

/// Formats a model as its canonical `"provider/model-id"` text, the form used
/// for display and config. Inverse of `makima.model.parse`.
///
/// @param model table|string The model's `{provider, id}`, or any table that
///   carries them (a model, a selection or a report; other keys are ignored);
///   or its `"provider/model-id"` text.
/// @return (string|nil, string|nil) The text, or nil and an error when the
///   model is malformed.
/// @example
/// local text = assert(makima.model.format({ provider = "anthropic", id = "claude-sonnet-4-20250514" }))
#[lua_fn]
fn format(_lua: &Lua, model: Value) -> LuaResult<Pair<String>> {
    Ok(pair(
        model_id_from_lua(model).map(|model| model.to_string()),
    ))
}

/// Reads the canonical `"provider/model-id"` text, splitting on the first
/// `/` so the id may contain more. Inverse of `makima.model.format`.
///
/// @param text string The model text.
/// @return (table|nil, string|nil) `{provider, id}`, or nil and an error when
///   the text has no `/` or an empty half.
/// @example
/// local model = assert(makima.model.parse("synthetic/hf:zai-org/GLM-4.7-Flash"))
#[lua_fn]
fn parse(lua: &Lua, text: String) -> LuaResult<Pair<Value>> {
    match ModelId::parse(&text) {
        Ok(model) => Ok((Some(to_lua(lua, &model)?), None)),
        Err(error) => Ok(err_pair(error)),
    }
}

/// Lists the thinking levels a selection accepts on any model, from `off` to
/// `max`. A token budget is also accepted. `makima.model.resolve_thinking`
/// lists the ones a model has.
///
/// @return table Array of thinking level names.
/// @example
/// local levels = makima.model.thinking_levels()
#[lua_fn]
fn thinking_levels(_lua: &Lua) -> LuaResult<Vec<&'static str>> {
    Ok(ThinkingConfig::options().to_vec())
}

/// Resolves the thinking setting a model holds to what its requests carry,
/// and lists the levels the model has.
///
/// @param model table A model as `makima.model.info` reports it, or a selection
///   as `Agent:config` reports it, whose `thinking` is the setting to resolve.
/// @return (table|nil, string|nil) `{levels, level, sends}`, or nil and an
///   error when a field is malformed. `levels` is an array of `{name, sends}`,
///   from `off` to `max`. `level` names the one `thinking` takes effect as,
///   nil for a budget none of them matches. `sends` is what a request
///   carries: `"off"`, `"adaptive"` (the model decides), a level or a token
///   count. A model whose provider declares no levels has every level and no
///   `sends`.
/// @example
/// local model = assert(agent:config(ctx)).model
/// local thinking = assert(makima.model.resolve_thinking(model))
/// for _, level in ipairs(thinking.levels) do print(level.name, level.sends) end
#[lua_fn]
fn resolve_thinking(lua: &Lua, model: Value) -> LuaResult<Pair<Value>> {
    let held = try_pair!(from_lua::<HeldThinking>(model).map_err(|error| error_text(&error)));
    Ok((Some(to_lua(lua, &ResolvedThinking::from(held))?), None))
}

lua_table! {
    /// Model catalog reads that address no agent. `Agent:config`,
    /// `Agent:set_model` and `Agent:available_models` act on an agent.
    "makima.model" => pub(crate) fn create_model_table(),
    DOCS [info, format, parse, thinking_levels, resolve_thinking]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::util::convert::lua_to_json;
    use crate::api::util::selection::MODEL_ARG_ERR;
    use makima_domain::THINKING_OPTIONS;
    use makima_providers::test_util::offline_registry;
    use makima_providers::{FastSupport, ModelId, ModelIdError, ModelInfo, ModelPricing};
    use mlua::Table;
    use serde_json::{Value as JsonValue, json};
    use test_case::test_case;

    const PROVIDER: &str = "priced";
    const MODEL: &str = "model";
    const CONTEXT_WINDOW: u32 = 42_000;
    const INPUT_RATE: f64 = 5.0;
    const CACHE_READ_RATE: f64 = 0.5;
    const NESTED_ID: &str = "hf:zai-org/GLM-4.7-Flash";
    const NESTED_PROVIDER: &str = "synthetic";

    fn model_table(lua: &Lua) -> Table {
        let model = create_model_table(lua).unwrap();
        lua.globals().set("model", &model).unwrap();
        model
    }

    fn eval_pair(lua: &Lua, chunk: &str) -> (Value, Option<String>) {
        model_table(lua);
        smol::block_on(lua.load(chunk).eval_async()).unwrap()
    }

    #[test]
    fn info_without_registry_reports_it_unavailable() {
        let lua = Lua::new();
        lua.globals()
            .set("model", create_model_table(&lua).unwrap())
            .unwrap();
        let (info, err): (Value, Option<String>) = smol::block_on(
            lua.load(format!(
                "return model.info({{ provider = {PROVIDER:?}, id = {MODEL:?} }})"
            ))
            .eval_async(),
        )
        .unwrap();
        assert!(info.is_nil());
        assert_eq!(err.as_deref(), Some(REGISTRY_UNAVAILABLE));
    }

    #[test]
    fn info_describes_the_model_registry_entry() {
        let lua = Lua::new();
        let registry = offline_registry(vec![(
            PROVIDER,
            vec![ModelInfo {
                context_window: Some(CONTEXT_WINDOW),
                supports_fast: Some(FastSupport::Supported),
                pricing: Some(ModelPricing {
                    input: INPUT_RATE,
                    cache_read: CACHE_READ_RATE,
                    ..ModelPricing::ZERO
                }),
                ..ModelInfo::id_only(MODEL.into())
            }],
        )]);
        let model = registry.model(&ModelId::new(PROVIDER, MODEL)).unwrap();
        lua.set_app_data(Arc::new(registry));
        lua.globals()
            .set("model", create_model_table(&lua).unwrap())
            .unwrap();
        let (info, err): (Value, Option<String>) = smol::block_on(
            lua.load(format!(
                "local reported = model.info({{ provider = {PROVIDER:?}, id = {MODEL:?} }})\n\
                 return model.info(reported)"
            ))
            .eval_async(),
        )
        .unwrap();
        let info = lua_to_json(&lua, &info).unwrap();
        assert_eq!(err, None);
        assert_eq!(info["context_window"], model.context_window);
        assert_eq!(info["pricing"]["input"], model.pricing.input);
        assert_eq!(info["pricing"]["cache_read"], model.pricing.cache_read);
        assert_eq!(info["provider"], PROVIDER);
        assert_eq!(info["id"], MODEL);
        assert_eq!(info["fast_support"], true);
        assert!(info.get("max_output_tokens").is_none());
    }

    /// Low and high by name, without an adaptive mode.
    fn low_and_high() -> JsonValue {
        json!({
            "off": "off", "adaptive": "high", "minimal": "low", "low": "low",
            "medium": "low", "high": "high", "xhigh": "high", "max": "high",
        })
    }

    /// [`low_and_high`] with an adaptive mode.
    fn with_adaptive_mode() -> JsonValue {
        let mut levels = low_and_high();
        levels["adaptive"] = json!("adaptive");
        levels
    }

    /// One level, taken as a token count.
    fn one_token_count() -> JsonValue {
        json!({
            "off": "off", "adaptive": "off", "minimal": "off", "low": "off",
            "medium": "off", "high": "off", "xhigh": "off", "max": 32_000,
        })
    }

    #[test_case(low_and_high(), "\"max\"", json!({
        "level": "high",
        "sends": "high",
        "levels": [
            { "name": "off", "sends": "off" },
            { "name": "low", "sends": "low" },
            { "name": "high", "sends": "high" },
        ],
    }); "standard")]
    #[test_case(with_adaptive_mode(), "\"adaptive\"", json!({
        "level": "adaptive",
        "sends": "adaptive",
        "levels": [
            { "name": "off", "sends": "off" },
            { "name": "adaptive", "sends": "adaptive" },
            { "name": "low", "sends": "low" },
            { "name": "high", "sends": "high" },
        ],
    }); "adaptive")]
    #[test_case(one_token_count(), "8192", json!({
        "sends": 8_192,
        "levels": [{ "name": "off", "sends": "off" }, { "name": "max", "sends": 32_000 }],
    }); "token_budget")]
    #[test_case(JsonValue::Null, "\"max\"", json!({
        "level": "max",
        "levels": THINKING_OPTIONS.map(|name| json!({ "name": name })),
    }); "undeclared")]
    fn resolve_thinking_reads_a_reported_model(
        levels: JsonValue,
        thinking: &str,
        expected: JsonValue,
    ) {
        let lua = Lua::new();
        lua.set_app_data(Arc::new(offline_registry(vec![(
            PROVIDER,
            vec![ModelInfo {
                supports_thinking: Some(true),
                thinking_levels: serde_json::from_value(levels).unwrap(),
                ..ModelInfo::id_only(MODEL.into())
            }],
        )])));
        let (resolved, err) = eval_pair(
            &lua,
            &format!(
                "local reported = model.info(\"{PROVIDER}/{MODEL}\")\n\
                 reported.thinking = {thinking}\n\
                 return model.resolve_thinking(reported)"
            ),
        );
        assert_eq!(err, None);
        assert_eq!(lua_to_json(&lua, &resolved).unwrap(), expected);
    }

    #[test]
    fn resolve_thinking_rejects_a_malformed_setting() {
        let lua = Lua::new();
        let (resolved, err) = eval_pair(
            &lua,
            "return model.resolve_thinking({ thinking = \"deeply\" })",
        );
        assert!(resolved.is_nil());
        assert!(err.unwrap().contains("deeply"));
    }

    #[test_case("{ provider = \"priced\", id = \"model\" }", "priced/model"; "plain_table")]
    #[test_case("{ provider = \"priced\", id = \"model\", tier = \"strong\", vision = true }", "priced/model"; "model_shaped")]
    #[test_case("{ provider = \"priced\", id = \"model\", thinking = \"high\", fast = true }", "priced/model"; "selection_with_extras")]
    #[test_case("{ provider = \"synthetic\", id = \"hf:zai-org/GLM-4.7-Flash\" }", "synthetic/hf:zai-org/GLM-4.7-Flash"; "multi_slash_id")]
    fn format_writes_provider_slash_id(table: &str, expected: &str) {
        let lua = Lua::new();
        let (text, err) = eval_pair(&lua, &format!("return model.format({table})"));
        assert_eq!(err, None);
        assert_eq!(text.to_string().unwrap(), expected);
    }

    #[test_case("{ provider = \"priced\" }"; "missing_id")]
    #[test_case("{ id = \"model\" }"; "missing_provider")]
    #[test_case("{ provider = 1, id = \"model\" }"; "wrong_type")]
    #[test_case("{ provider = \"\", id = \"model\" }"; "empty_provider")]
    #[test_case("42"; "number")]
    fn format_rejects_malformed_models(input: &str) {
        let lua = Lua::new();
        let (text, err) = eval_pair(&lua, &format!("return model.format({input})"));
        assert!(text.is_nil());
        assert_eq!(err.as_deref(), Some(MODEL_ARG_ERR));
    }

    #[test_case(PROVIDER, MODEL; "simple")]
    #[test_case(NESTED_PROVIDER, NESTED_ID; "multi_slash_id")]
    fn parse_inverts_format(provider: &str, id: &str) {
        let lua = Lua::new();
        let (parsed, err) = eval_pair(
            &lua,
            &format!(
                "local text = model.format({{ provider = {provider:?}, id = {id:?} }})\n\
                 return model.parse(text)"
            ),
        );
        let parsed = lua_to_json(&lua, &parsed).unwrap();
        assert_eq!(err, None);
        assert_eq!(parsed["provider"], provider);
        assert_eq!(parsed["id"], id);
    }

    #[test_case("noslash"; "no_slash")]
    #[test_case("/model"; "empty_provider")]
    #[test_case("provider/"; "empty_id")]
    #[test_case(""; "empty_text")]
    fn parse_rejects_malformed_text(text: &str) {
        let lua = Lua::new();
        let (parsed, err) = eval_pair(&lua, &format!("return model.parse({text:?})"));
        assert!(parsed.is_nil());
        assert_eq!(err, Some(ModelIdError::InvalidFormat.to_string()));
    }
}
