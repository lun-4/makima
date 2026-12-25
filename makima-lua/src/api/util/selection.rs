//! Lua input for model addresses and selections. A table is the structured
//! form: any value carrying `provider` and `id`, such as a model, a reported
//! selection or a patch, passes through with its other keys ignored. A string
//! is the `provider/model-id` text a human types.

use std::cell::Cell;
use std::fmt;

use makima_providers::{ModelId, ModelSelectionPatch};
use mlua::Value;
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, DeserializeSeed, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};

use crate::api::util::lua_serde::{error_text, from_lua};

pub(crate) const SELECTION_ARG_ERR: &str =
    "model selection must be a table or `provider/model-id` text";
pub(crate) const MODEL_ARG_ERR: &str = "model must be a table or `provider/model-id` text";
const SPEC_KEY: &str = "spec";
pub(crate) const SPEC_REMOVED_ERR: &str = "model tables no longer take `spec`: give `provider` and `id`, or turn text into a table with makima.model.parse(text)";

/// A model named by a table or by its text.
pub(crate) struct ModelAddress(pub(crate) ModelId);

/// A selection given as a table or as the text of a model with no overrides.
pub(crate) struct SelectionArg(pub(crate) ModelSelectionPatch);

/// Reads a model table's entries through, noting whether a `spec` key went by.
struct SpecProbe<'a, A> {
    map: A,
    spec_seen: &'a Cell<bool>,
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for SpecProbe<'_, A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, A::Error> {
        self.map.next_key_seed(KeySeed {
            seed,
            spec_seen: self.spec_seen,
        })
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, A::Error> {
        self.map.next_value_seed(seed)
    }
}

struct KeySeed<'a, K> {
    seed: K,
    spec_seen: &'a Cell<bool>,
}

impl<'de, K: DeserializeSeed<'de>> DeserializeSeed<'de> for KeySeed<'_, K> {
    type Value = K::Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<K::Value, D::Error> {
        self.seed.deserialize(KeyProbe {
            deserializer,
            spec_seen: self.spec_seen,
        })
    }
}

struct KeyProbe<'a, D> {
    deserializer: D,
    spec_seen: &'a Cell<bool>,
}

impl<'de, D: Deserializer<'de>> Deserializer<'de> for KeyProbe<'_, D> {
    type Error = D::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, D::Error> {
        self.deserializer.deserialize_any(KeyVisitor {
            visitor,
            spec_seen: self.spec_seen,
        })
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf
        option unit unit_struct newtype_struct seq tuple tuple_struct map struct enum
        identifier ignored_any
    }
}

struct KeyVisitor<'a, V> {
    visitor: V,
    spec_seen: &'a Cell<bool>,
}

macro_rules! forward_key_visits {
    ($($method:ident($value:ty)),+ $(,)?) => {$(
        fn $method<E: de::Error>(self, value: $value) -> Result<V::Value, E> {
            self.visitor.$method(value)
        }
    )+};
}

impl<'de, V: Visitor<'de>> Visitor<'de> for KeyVisitor<'_, V> {
    type Value = V::Value;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        self.visitor.expecting(formatter)
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<V::Value, E> {
        self.spec_seen
            .set(self.spec_seen.get() || value == SPEC_KEY);
        self.visitor.visit_str(value)
    }

    fn visit_borrowed_str<E: de::Error>(self, value: &'de str) -> Result<V::Value, E> {
        self.spec_seen
            .set(self.spec_seen.get() || value == SPEC_KEY);
        self.visitor.visit_borrowed_str(value)
    }

    fn visit_string<E: de::Error>(self, value: String) -> Result<V::Value, E> {
        self.spec_seen
            .set(self.spec_seen.get() || value == SPEC_KEY);
        self.visitor.visit_string(value)
    }

    forward_key_visits! {
        visit_bool(bool), visit_i64(i64), visit_u64(u64), visit_f64(f64),
        visit_bytes(&[u8]), visit_borrowed_bytes(&'de [u8]), visit_byte_buf(Vec<u8>),
    }
}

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
        let spec_seen = Cell::new(false);
        let fields = T::deserialize(MapAccessDeserializer::new(SpecProbe {
            map,
            spec_seen: &spec_seen,
        }));
        if spec_seen.get() {
            return Err(de::Error::custom(SPEC_REMOVED_ERR));
        }
        fields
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
        .map_err(|error| {
            let text = error_text(&error);
            if text.contains(SPEC_REMOVED_ERR) {
                text
            } else {
                MODEL_ARG_ERR.to_owned()
            }
        })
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::util::lua_serde::to_lua;
    use makima_providers::test_util::offline_registry;
    use makima_providers::{Model, ModelInfo, ModelReport, ModelSettings};
    use mlua::Lua;
    use test_case::test_case;

    const PROVIDER: &str = "priced";
    const MODEL: &str = "model";

    fn model() -> Model {
        offline_registry(vec![(PROVIDER, vec![ModelInfo::id_only(MODEL.into())])])
            .model(&ModelId::new(PROVIDER, MODEL))
            .unwrap()
    }

    fn eval(lua: &Lua, chunk: &str) -> Value {
        lua.load(chunk).eval().unwrap()
    }

    #[test_case("{ spec = \"a/b\" }"; "spec_only")]
    #[test_case("{ spec = \"a/b\", provider = \"a\", id = \"b\" }"; "spec_beside_provider_and_id")]
    fn spec_tables_are_rejected_with_a_migration_hint(table: &str) {
        let lua = Lua::new();
        let model_error = model_id_from_lua(eval(&lua, table)).unwrap_err();
        let selection_error = selection_from_lua(eval(&lua, table)).unwrap_err();
        assert!(model_error.contains(SPEC_REMOVED_ERR), "{model_error}");
        assert!(
            selection_error.contains(SPEC_REMOVED_ERR),
            "{selection_error}"
        );
    }

    #[test]
    fn unknown_keys_are_still_ignored() {
        let lua = Lua::new();
        let table = "{ provider = \"a\", id = \"b\", thinkng = \"high\" }";
        assert_eq!(
            model_id_from_lua(eval(&lua, table)).unwrap(),
            ModelId::new("a", "b")
        );
        assert!(selection_from_lua(eval(&lua, table)).is_ok());
    }

    #[test]
    fn model_and_report_tables_pass_through() {
        let lua = Lua::new();
        let model = model();
        let expected = ModelId::new(PROVIDER, MODEL);
        let report =
            ModelReport::Resolved(Box::new(model.clone().resolve(ModelSettings::default())));
        for value in [
            to_lua(&lua, &model).unwrap(),
            to_lua(&lua, &report).unwrap(),
        ] {
            assert_eq!(model_id_from_lua(value.clone()).unwrap(), expected);
            assert_eq!(
                selection_from_lua(value).unwrap().model.provider.as_deref(),
                Some(PROVIDER)
            );
        }
    }
}
