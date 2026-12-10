//! Lua input for model addresses and selections. A table is the structured
//! form: any value carrying `provider` and `id`, such as a model, a reported
//! selection or a patch, passes through with its other keys ignored. A string
//! is the `provider/model-id` text a human types.

use std::fmt;

use makima_providers::{ModelId, ModelSelectionPatch};
use mlua::Value;
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};

use crate::api::util::lua_serde::{error_text, from_lua};

pub(crate) const SELECTION_ARG_ERR: &str =
    "model selection must be a table or `provider/model-id` text";
pub(crate) const MODEL_ARG_ERR: &str = "model must be a table or `provider/model-id` text";

/// A model named by a table or by its text.
pub(crate) struct ModelAddress(pub(crate) ModelId);

/// A selection given as a table or as the text of a model with no overrides.
pub(crate) struct SelectionArg(pub(crate) ModelSelectionPatch);

struct TextOrTable<T> {
    expecting: &'static str,
    from_text: fn(ModelId) -> T,
}

impl<'de, T: Deserialize<'de>> Visitor<'de> for TextOrTable<T> {
    type Value = T;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(self.expecting)
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<T, E> {
        ModelId::parse(text).map(self.from_text).map_err(E::custom)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
        T::deserialize(MapAccessDeserializer::new(map))
    }
}

impl<'de> Deserialize<'de> for ModelAddress {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_any(TextOrTable {
                expecting: MODEL_ARG_ERR,
                from_text: |model| model,
            })
            .map(Self)
    }
}

impl<'de> Deserialize<'de> for SelectionArg {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_any(TextOrTable {
                expecting: SELECTION_ARG_ERR,
                from_text: ModelSelectionPatch::from,
            })
            .map(Self)
    }
}

/// Reads a model argument, reporting a malformed one as text for a `(nil, err)` pair.
pub(crate) fn model_id_from_lua(value: Value) -> Result<ModelId, String> {
    from_lua::<ModelAddress>(value)
        .map(|address| address.0)
        .map_err(|_| MODEL_ARG_ERR.to_owned())
}

/// Reads a selection argument, reporting a malformed one as text for a `(nil, err)` pair.
pub(crate) fn selection_from_lua(value: Value) -> Result<ModelSelectionPatch, String> {
    if !(value.is_string() || value.is_table()) {
        return Err(SELECTION_ARG_ERR.into());
    }
    from_lua::<SelectionArg>(value)
        .map(|selection| selection.0)
        .map_err(|error| error_text(&error))
}
