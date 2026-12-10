//! `makima.model`: model catalog reads that address no agent. Reading or
//! changing an agent's model goes through its `Agent` handle.

use makima_lua_macro::{lua_fn, lua_table};
use std::sync::Arc;

use makima_providers::{Model, ProviderRegistry, ThinkingConfig};
use mlua::{Lua, LuaSerdeExt, Result as LuaResult, Table, Value};

use crate::api::util::pair::{Pair, err_pair};
use crate::api::util::selection::model_id_from_lua;
use crate::provider::serialize_options;

const REGISTRY_UNAVAILABLE: &str = "provider registry unavailable";

/// Describes a model without addressing any agent. Unknown providers return
/// an error.
///
/// @param model table|string The model's `{provider, id}`, or any table that
///   carries them (a model or a selection); or its `"provider/model-id"` text.
/// @return (table|nil, string|nil) The model: `{provider, id, tier,
///   thinking_support, vision, fast_support, tool_examples, pricing,
///   pricing_schedule, context_window, max_output_tokens, free}`, or nil and
///   an error. `thinking_support` is `"no"`, `"yes"` or `"required"`;
///   `fast_support` is a boolean or `"pending"`. Fields the provider leaves
///   unknown are nil. `pricing` is `{input, output, cache_write, cache_read,
///   fast}` in USD per million tokens.
/// @example
/// local info = assert(makima.model.info({ provider = "anthropic", id = "claude-sonnet-4-20250514" }))
#[lua_fn]
fn info(lua: &Lua, model: Value) -> LuaResult<Pair<Value>> {
    let Some(providers) = lua.app_data_ref::<Arc<ProviderRegistry>>() else {
        return Ok(err_pair(REGISTRY_UNAVAILABLE));
    };
    let model = match model_id_from_lua(lua, model) {
        Ok(model) => model,
        Err(error) => return Ok(err_pair(error)),
    };
    match providers.model(&model) {
        Ok(model) => Ok((Some(model_value(lua, &model)?), None)),
        Err(error) => Ok(err_pair(error.to_string())),
    }
}

/// A model as Lua sees it, shared by every API that reports one.
pub(crate) fn model_value(lua: &Lua, model: &Model) -> LuaResult<Value> {
    lua.to_value_with(model, serialize_options())
}

/// Lists the thinking levels a selection accepts, from `off` to `max`. A
/// token budget is also accepted.
///
/// @return table Array of thinking level names.
/// @example
/// local levels = makima.model.thinking_levels()
#[lua_fn]
fn thinking_levels(lua: &Lua) -> LuaResult<Table> {
    lua.create_sequence_from(ThinkingConfig::options().iter().copied())
}

lua_table! {
    /// Model catalog reads that address no agent. `Agent:config`,
    /// `Agent:set_model` and `Agent:available_models` act on an agent.
    "makima.model" => pub(crate) fn create_model_table(),
    DOCS [info, thinking_levels]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::util::convert::lua_to_json;
    use makima_providers::test_util::offline_registry;
    use makima_providers::{FastSupport, ModelId, ModelInfo, ModelPricing};

    const PROVIDER: &str = "priced";
    const MODEL: &str = "model";
    const CONTEXT_WINDOW: u32 = 42_000;
    const INPUT_RATE: f64 = 5.0;
    const CACHE_READ_RATE: f64 = 0.5;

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
}
