//! Lua input for model addresses and selections. A table is the structured
//! form: any value carrying `provider` and `id`, such as a model, a reported
//! selection or a patch, passes through with its other keys ignored. A string
//! is the `provider/model-id` text a human types.

use makima_providers::{ModelId, ModelSelectionPatch};
use mlua::{Error, Lua, LuaSerdeExt, Value};
use serde::Deserialize;

pub(crate) const SELECTION_ARG_ERR: &str =
    "model selection must be a table or `provider/model-id` text";
pub(crate) const MODEL_ARG_ERR: &str = "model must be a table or `provider/model-id` text";

fn deserialize_error(error: Error) -> String {
    match error {
        Error::DeserializeError(message) => message,
        other => other.to_string(),
    }
}

/// A model named by a table or by its text.
#[derive(Deserialize)]
#[serde(untagged)]
pub(crate) enum ModelAddress {
    Id(ModelId),
    Text(String),
}

impl ModelAddress {
    pub(crate) fn into_id(self) -> Result<ModelId, String> {
        match self {
            Self::Id(model) => Ok(model),
            Self::Text(text) => ModelId::parse(&text).map_err(|error| error.to_string()),
        }
    }
}

pub(crate) fn model_id_from_lua(lua: &Lua, value: Value) -> Result<ModelId, String> {
    match value {
        Value::String(_) | Value::Table(_) => lua
            .from_value::<ModelAddress>(value)
            .map_err(|_| MODEL_ARG_ERR.to_owned())?
            .into_id(),
        _ => Err(MODEL_ARG_ERR.into()),
    }
}

pub(crate) fn selection_from_lua(lua: &Lua, value: Value) -> Result<ModelSelectionPatch, String> {
    match value {
        Value::String(text) => ModelId::parse(&text.to_str().map_err(|error| error.to_string())?)
            .map(ModelSelectionPatch::from)
            .map_err(|error| error.to_string()),
        Value::Table(_) => lua.from_value(value).map_err(deserialize_error),
        _ => Err(SELECTION_ARG_ERR.into()),
    }
}
