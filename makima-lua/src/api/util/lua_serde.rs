//! The one way structured values cross the Lua boundary: a serde type, read
//! with [`from_lua`] (or [`from_lua_data`] next to callbacks) and written with
//! [`to_lua`]. See "Structured values" in `api/AGENTS.md`.

use std::collections::HashMap;
use std::fmt;
use std::marker::PhantomData;

use mlua::serde::Deserializer as LuaDeserializer;
use mlua::{
    DeserializeOptions, FromLua, IntoLua, Lua, LuaSerdeExt, Result as LuaResult, SerializeOptions,
    Value,
};
use serde::de::value::{BoolDeserializer, F64Deserializer, I64Deserializer, StrDeserializer};
use serde::de::{self, DeserializeOwned, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::ser::{SerializeMap, SerializeSeq};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map as JsonMap, Number as JsonNumber, Value as JsonValue};

use crate::api::util::convert::{bytes_arg, json_to_lua, lua_to_json_strict};

const TABLE_EXPECTED: &str = "expected a table";
const BYTES_WHAT: &str = "bytes";
const BYTES_EXPECTED: &str = "a string or buffer";
const JSON_EXPECTED: &str = "a JSON-compatible value";
const JSON_KEY_EXPECTED: &str = "a string, number or boolean key";
const NON_FINITE_ERR: &str = "JSON value cannot hold a non-finite number";
const NON_UTF8_ERR: &str = "JSON value cannot hold non-UTF-8 bytes";
const ONE_OR_MANY_EXPECTED: &str = "a value or a list of values";
const NO_CALLBACKS_NOTE: &str = "this spec takes no callbacks";
const CALLBACKS_NOTE: &str = "callbacks are";
const STRINGISH_EXPECTED: &str = "a string or a number";
const LUA_FIXED_POINT_MIN: i32 = -5;
const LUA_FIXED_POINT_MAX: i32 = 21;

/// Absent `Option` fields become `nil` (no key) rather than mlua's null sentinel.
pub(crate) fn serialize_options() -> SerializeOptions {
    SerializeOptions::new().serialize_none_to_null(false)
}

pub(crate) fn to_lua<T: Serialize + ?Sized>(lua: &Lua, value: &T) -> LuaResult<Value> {
    lua.to_value_with(value, serialize_options())
}

/// Decodes a value that holds only data; a function or userdata anywhere in it
/// is an error. Errors name the field path, e.g. `border.style: unknown variant`.
pub(crate) fn from_lua<T: DeserializeOwned>(value: Value) -> LuaResult<T> {
    decode(value, DeserializeOptions::new())
}

/// [`from_lua`] for the data half of a table that also carries functions or
/// userdata: those entries are skipped, and the type's own `FromLua` reads them.
pub(crate) fn from_lua_data<T: DeserializeOwned>(value: Value) -> LuaResult<T> {
    decode(
        value,
        DeserializeOptions::new().deny_unsupported_types(false),
    )
}

/// The first key holding a function or userdata that the spec does not declare
/// as a callback. [`from_lua_data`] drops such values before serde sees them,
/// so `deny_unknown_fields` cannot catch a misspelled callback key.
pub(crate) fn unknown_callback_key(
    entries: impl Iterator<Item = LuaResult<(Value, Value)>>,
    declared: &[&str],
) -> LuaResult<Option<String>> {
    for entry in entries {
        let (key, value) = entry?;
        let is_callback = matches!(
            value,
            Value::Function(_) | Value::UserData(_) | Value::LightUserData(_) | Value::Thread(_)
        );
        if !is_callback {
            continue;
        }
        let name = key.to_string()?;
        if !declared.contains(&name.as_str()) {
            return Ok(Some(name));
        }
    }
    Ok(None)
}

/// Errors like serde's `deny_unknown_fields` for a function or userdata key
/// that the spec does not declare in `declared`.
pub(crate) fn reject_unknown_callbacks(
    entries: impl Iterator<Item = LuaResult<(Value, Value)>>,
    declared: &[&str],
) -> LuaResult<()> {
    match unknown_callback_key(entries, declared)? {
        None => Ok(()),
        Some(key) => {
            let note = if declared.is_empty() {
                NO_CALLBACKS_NOTE.to_owned()
            } else {
                let names: Vec<_> = declared.iter().map(|name| format!("`{name}`")).collect();
                format!("{CALLBACKS_NOTE} {}", names.join(", "))
            };
            Err(mlua::Error::runtime(format!(
                "unknown field `{key}`, {note}"
            )))
        }
    }
}

fn decode<T: DeserializeOwned>(value: Value, options: DeserializeOptions) -> LuaResult<T> {
    serde_path_to_error::deserialize(LuaDeserializer::new_with_options(value, options)).map_err(
        |error| {
            let path = error.path().to_string();
            let at_root = error.path().iter().next().is_none();
            let message = match error.into_inner() {
                mlua::Error::DeserializeError(message) => message,
                other => other.to_string(),
            };
            mlua::Error::runtime(if at_root {
                message
            } else {
                format!("{path}: {message}")
            })
        },
    )
}

/// The error a manual `FromLua` raises when its value is not a table.
pub(crate) fn table_expected(value: &Value, to: &str) -> mlua::Error {
    mlua::Error::FromLuaConversionError {
        from: value.type_name(),
        to: to.to_owned(),
        message: Some(TABLE_EXPECTED.to_owned()),
    }
}

/// The text of an error without mlua's `runtime error: ` prefix, for callers
/// that put their own context in front of a decode error.
pub(crate) fn error_text(error: &mlua::Error) -> String {
    match error {
        mlua::Error::RuntimeError(message) => message.clone(),
        other => other.to_string(),
    }
}

/// `FromLua` through [`from_lua`] for serde types that hold only data.
macro_rules! from_lua_serde {
    ($($ty:ty),+ $(,)?) => {$(
        impl mlua::FromLua for $ty {
            fn from_lua(value: mlua::Value, _: &mlua::Lua) -> mlua::Result<Self> {
                $crate::api::util::lua_serde::from_lua(value)
            }
        }
    )+};
}

/// `IntoLua` through [`to_lua`] for serde types.
macro_rules! into_lua_serde {
    ($($ty:ty),+ $(,)?) => {$(
        impl mlua::IntoLua for $ty {
            fn into_lua(self, lua: &mlua::Lua) -> mlua::Result<mlua::Value> {
                $crate::api::util::lua_serde::to_lua(lua, &self)
            }
        }
    )+};
}

pub(crate) use {from_lua_serde, into_lua_serde};

/// A free-form JSON document (tool schema, messages, event data).
///
/// Never hand a `serde_json::Value` to mlua's serde: the workspace enables
/// serde_json's `arbitrary_precision`, so a number serializes as a tagged
/// table. This type writes numbers as numbers either way:
/// - as a whole value, `FromLua`/`IntoLua` use `lua_to_json_strict`/`json_to_lua`;
/// - as a field of a serde struct, its own `Serialize`/`Deserialize` mirror them,
///   except that mlua reads a table with a non-zero length as an array and drops
///   its other keys, where `lua_to_json_strict` keeps them as an object.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct LuaJson(pub(crate) JsonValue);

impl FromLua for LuaJson {
    fn from_lua(value: Value, lua: &Lua) -> LuaResult<Self> {
        lua_to_json_strict(lua, &value).map(Self)
    }
}

impl IntoLua for LuaJson {
    fn into_lua(self, lua: &Lua) -> LuaResult<Value> {
        json_to_lua(lua, &self.0)
    }
}

impl Serialize for LuaJson {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        JsonRef(&self.0).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for LuaJson {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(JsonVisitor).map(Self)
    }
}

struct JsonRef<'a>(&'a JsonValue);

impl Serialize for JsonRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            JsonValue::Null => serializer.serialize_none(),
            JsonValue::Bool(value) => serializer.serialize_bool(*value),
            JsonValue::Number(number) => {
                if let Some(value) = number.as_i64() {
                    serializer.serialize_i64(value)
                } else if let Some(value) = number.as_u64() {
                    serializer.serialize_u64(value)
                } else if let Some(value) = number.as_f64() {
                    serializer.serialize_f64(value)
                } else {
                    serializer.serialize_none()
                }
            }
            JsonValue::String(value) => serializer.serialize_str(value),
            JsonValue::Array(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(&JsonRef(item))?;
                }
                seq.end()
            }
            JsonValue::Object(entries) => {
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (key, value) in entries {
                    map.serialize_entry(key, &JsonRef(value))?;
                }
                map.end()
            }
        }
    }
}

struct JsonVisitor;

impl<'de> Visitor<'de> for JsonVisitor {
    type Value = JsonValue;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(JSON_EXPECTED)
    }

    fn visit_unit<E>(self) -> Result<JsonValue, E> {
        Ok(JsonValue::Null)
    }

    fn visit_none<E>(self) -> Result<JsonValue, E> {
        Ok(JsonValue::Null)
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<JsonValue, D::Error> {
        deserializer.deserialize_any(self)
    }

    fn visit_bool<E>(self, value: bool) -> Result<JsonValue, E> {
        Ok(JsonValue::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<JsonValue, E> {
        Ok(JsonValue::Number(value.into()))
    }

    fn visit_u64<E>(self, value: u64) -> Result<JsonValue, E> {
        Ok(JsonValue::Number(value.into()))
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<JsonValue, E> {
        JsonNumber::from_f64(value)
            .map(JsonValue::Number)
            .ok_or_else(|| E::custom(NON_FINITE_ERR))
    }

    fn visit_str<E>(self, value: &str) -> Result<JsonValue, E> {
        Ok(JsonValue::String(value.to_owned()))
    }

    fn visit_bytes<E: de::Error>(self, value: &[u8]) -> Result<JsonValue, E> {
        std::str::from_utf8(value)
            .map(|value| JsonValue::String(value.to_owned()))
            .map_err(|_| E::custom(NON_UTF8_ERR))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<JsonValue, A::Error> {
        let mut items = Vec::with_capacity(seq.size_hint().unwrap_or_default());
        while let Some(LuaJson(item)) = seq.next_element()? {
            items.push(item);
        }
        Ok(JsonValue::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<JsonValue, A::Error> {
        let mut entries = JsonMap::new();
        while let Some(JsonKey(key)) = map.next_key()? {
            let LuaJson(value) = map.next_value()?;
            if entries.insert(key.clone(), value).is_some() {
                return Err(de::Error::custom(format!(
                    "JSON value cannot hold two Lua keys that both read {key:?}"
                )));
            }
        }
        Ok(JsonValue::Object(entries))
    }
}

/// An object key the way `lua_to_json_strict` spells it.
struct JsonKey(String);

impl<'de> Deserialize<'de> for JsonKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(JsonKeyVisitor).map(Self)
    }
}

struct JsonKeyVisitor;

impl Visitor<'_> for JsonKeyVisitor {
    type Value = String;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(JSON_KEY_EXPECTED)
    }

    fn visit_bool<E>(self, value: bool) -> Result<String, E> {
        Ok(value.to_string())
    }

    fn visit_i64<E>(self, value: i64) -> Result<String, E> {
        Ok(value.to_string())
    }

    fn visit_u64<E>(self, value: u64) -> Result<String, E> {
        Ok(value.to_string())
    }

    fn visit_f64<E>(self, value: f64) -> Result<String, E> {
        Ok(value.to_string())
    }

    fn visit_str<E>(self, value: &str) -> Result<String, E> {
        Ok(value.to_owned())
    }

    fn visit_bytes<E: de::Error>(self, value: &[u8]) -> Result<String, E> {
        String::from_utf8(value.to_vec()).map_err(|_| E::custom(NON_UTF8_ERR))
    }
}

/// A string, or a number written as Lua's `tostring` would (integers without
/// `.0`), as Neovim accepts for argv entries, environment values and headers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LuaStringish(pub(crate) String);

impl From<LuaStringish> for String {
    fn from(value: LuaStringish) -> Self {
        value.0
    }
}

impl<'de> Deserialize<'de> for LuaStringish {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(StringishVisitor)
    }
}

struct StringishVisitor;

impl Visitor<'_> for StringishVisitor {
    type Value = LuaStringish;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(STRINGISH_EXPECTED)
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<LuaStringish, E> {
        Ok(LuaStringish(value.to_owned()))
    }

    fn visit_bytes<E: de::Error>(self, value: &[u8]) -> Result<LuaStringish, E> {
        std::str::from_utf8(value)
            .map(|text| LuaStringish(text.to_owned()))
            .map_err(|_| de::Error::invalid_value(de::Unexpected::Bytes(value), &self))
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<LuaStringish, E> {
        Ok(LuaStringish(value.to_string()))
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<LuaStringish, E> {
        Ok(LuaStringish(value.to_string()))
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<LuaStringish, E> {
        Ok(LuaStringish(lua_number_text(value)))
    }
}

/// Luau's `tostring` for a float: the shortest digits that round-trip, in fixed
/// point while the decimal point sits within 5 places before and 21 after the
/// digits, else scientific with a signed exponent of at least two digits.
fn lua_number_text(number: f64) -> String {
    if number.is_nan() {
        return "nan".to_owned();
    }
    let sign = if number.is_sign_negative() { "-" } else { "" };
    if number.is_infinite() {
        return format!("{sign}inf");
    }
    if number == 0.0 {
        return format!("{sign}0");
    }
    let scientific = format!("{:e}", number.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let digits = mantissa.replace('.', "");
    let exponent: i32 = exponent.parse().unwrap_or_default();
    let point = exponent + 1;
    let body = if (LUA_FIXED_POINT_MIN..=LUA_FIXED_POINT_MAX).contains(&point) {
        let leading = usize::try_from(point).unwrap_or_default();
        if point <= 0 {
            format!("0.{}{digits}", "0".repeat(point.unsigned_abs() as usize))
        } else if leading >= digits.len() {
            format!("{digits}{}", "0".repeat(leading - digits.len()))
        } else {
            format!("{}.{}", &digits[..leading], &digits[leading..])
        }
    } else {
        let (first, rest) = digits.split_at(1);
        let fraction = if rest.is_empty() {
            String::new()
        } else {
            format!(".{rest}")
        };
        let exponent_sign = if exponent < 0 { '-' } else { '+' };
        format!(
            "{first}{fraction}e{exponent_sign}{:02}",
            exponent.unsigned_abs()
        )
    };
    format!("{sign}{body}")
}

fn plain_strings(entries: HashMap<String, LuaStringish>) -> HashMap<String, String> {
    entries
        .into_iter()
        .map(|(key, value)| (key, value.0))
        .collect()
}

/// `deserialize_with` for `HashMap<String, String>` fields that accept number values.
pub(crate) fn stringish_map<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<HashMap<String, String>, D::Error> {
    HashMap::deserialize(deserializer).map(plain_strings)
}

/// `deserialize_with` for `Option<HashMap<String, String>>` fields that accept number values.
pub(crate) fn optional_stringish_map<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<HashMap<String, String>>, D::Error> {
    Option::deserialize(deserializer).map(|entries| entries.map(plain_strings))
}

/// A list a plugin may also write as its single element: `"a"` or `{ "a", "b" }`.
/// An empty table reads as an empty list.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OneOrMany<T>(pub(crate) Vec<T>);

impl<T: Serialize> Serialize for OneOrMany<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for OneOrMany<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_any(OneOrManyVisitor(PhantomData))
            .map(Self)
    }
}

struct OneOrManyVisitor<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for OneOrManyVisitor<T> {
    type Value = Vec<T>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(ONE_OR_MANY_EXPECTED)
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Vec<T>, E> {
        T::deserialize(BoolDeserializer::new(value)).map(|item| vec![item])
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Vec<T>, E> {
        T::deserialize(I64Deserializer::new(value)).map(|item| vec![item])
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Vec<T>, E> {
        T::deserialize(F64Deserializer::new(value)).map(|item| vec![item])
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<Vec<T>, E> {
        T::deserialize(StrDeserializer::new(value)).map(|item| vec![item])
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<T>, A::Error> {
        let mut items = Vec::with_capacity(seq.size_hint().unwrap_or_default());
        while let Some(item) = seq.next_element()? {
            items.push(item);
        }
        Ok(items)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Vec<T>, A::Error> {
        match map.next_key::<IgnoredAny>()? {
            None => Ok(Vec::new()),
            Some(_) => Err(de::Error::invalid_type(de::Unexpected::Map, &self)),
        }
    }
}

/// Raw bytes that Lua passes as a string or a buffer and gets back as a string.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LuaBytes(pub(crate) Vec<u8>);

impl FromLua for LuaBytes {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        bytes_arg(&value, BYTES_WHAT).map(Self)
    }
}

impl IntoLua for LuaBytes {
    fn into_lua(self, lua: &Lua) -> LuaResult<Value> {
        lua.create_string(&self.0).map(Value::String)
    }
}

impl Serialize for LuaBytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for LuaBytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_byte_buf(BytesVisitor).map(Self)
    }
}

struct BytesVisitor;

impl Visitor<'_> for BytesVisitor {
    type Value = Vec<u8>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(BYTES_EXPECTED)
    }

    fn visit_str<E>(self, value: &str) -> Result<Vec<u8>, E> {
        Ok(value.as_bytes().to_vec())
    }

    fn visit_bytes<E>(self, value: &[u8]) -> Result<Vec<u8>, E> {
        Ok(value.to_vec())
    }

    fn visit_byte_buf<E>(self, value: Vec<u8>) -> Result<Vec<u8>, E> {
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use test_case::test_case;

    const UNKNOWN_FIELD: &str = "unknown field `colour`";
    const FUNCTION_REJECTED: &str = "unsupported value type `function`";
    const MISSPELLED_CALLBACK: &str = "unknown field `validator`, callbacks are `validate`";
    const COUNT_PATH: &str = "inner.count";
    const FLOAT_FOR_INTEGER: &str = "invalid type: floating point `1.5`, expected u32";

    #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
    struct Inner {
        count: Option<u32>,
        ratio: Option<f64>,
    }

    #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
    struct Outer {
        name: Option<String>,
        #[serde(default)]
        enabled: bool,
        #[serde(default)]
        inner: Inner,
        data: Option<LuaJson>,
        body: Option<LuaBytes>,
    }

    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Strict {
        name: Option<String>,
    }

    fn eval(lua: &Lua, chunk: &str) -> Value {
        lua.load(chunk).eval().unwrap()
    }

    fn decode_err<T: DeserializeOwned + fmt::Debug>(chunk: &str) -> String {
        let lua = Lua::new();
        from_lua::<T>(eval(&lua, chunk)).unwrap_err().to_string()
    }

    #[test]
    fn none_fields_serialize_to_absent_keys() {
        let lua = Lua::new();
        lua.globals()
            .set("value", to_lua(&lua, &Outer::default()).unwrap())
            .unwrap();
        let (name_absent, keys): (bool, i64) = lua
            .load(
                "local n = 0 for _ in pairs(value.inner) do n += 1 end \
                 return rawequal(value.name, nil), n",
            )
            .eval()
            .unwrap();
        assert!(name_absent);
        assert_eq!(keys, 0);
    }

    #[test_case("{}", Outer::default() ; "absent_fields_default")]
    #[test_case("{ inner = { count = 3, ratio = 2 } }", Outer { inner: Inner { count: Some(3), ratio: Some(2.0) }, ..Outer::default() } ; "integer_reads_as_float")]
    #[test_case("{ name = 'x', colour = 'red' }", Outer { name: Some("x".into()), ..Outer::default() } ; "unknown_keys_ignored")]
    #[test_case("{ enabled = true, data = { list = { 1, 2.5 }, nested = { ok = true } } }", Outer { enabled: true, data: Some(LuaJson(json!({ "list": [1, 2.5], "nested": { "ok": true } }))), ..Outer::default() } ; "json_field")]
    #[test_case("{ body = 'raw' }", Outer { body: Some(LuaBytes(b"raw".to_vec())), ..Outer::default() } ; "bytes_field_from_string")]
    #[test_case("{ body = buffer.fromstring('raw') }", Outer { body: Some(LuaBytes(b"raw".to_vec())), ..Outer::default() } ; "bytes_field_from_buffer")]
    fn decodes_data(chunk: &str, expected: Outer) {
        let lua = Lua::new();
        assert_eq!(from_lua::<Outer>(eval(&lua, chunk)).unwrap(), expected);
    }

    #[test_case("{ inner = { count = 1.5 } }", COUNT_PATH ; "path_names_the_field")]
    #[test_case("{ inner = { count = 1.5 } }", FLOAT_FOR_INTEGER ; "float_for_integer")]
    #[test_case("{ name = function() end }", FUNCTION_REJECTED ; "function_rejected")]
    fn rejects_data(chunk: &str, expected: &str) {
        let err = decode_err::<Outer>(chunk);
        assert!(err.contains(expected), "{err}");
    }

    #[test]
    fn deny_unknown_fields_rejects_unknown_keys() {
        let lua = Lua::new();
        let known: Strict = from_lua(eval(&lua, "{ name = 'x' }")).unwrap();
        assert_eq!(known.name.as_deref(), Some("x"));
        let err = decode_err::<Strict>("{ colour = 'red' }");
        assert!(err.contains(UNKNOWN_FIELD), "{err}");
    }

    #[test]
    fn data_decode_skips_functions() {
        let lua = Lua::new();
        let value = eval(&lua, "{ name = 'x', on_done = function() end }");
        let decoded: Outer = from_lua_data(value).unwrap();
        assert_eq!(decoded.name.as_deref(), Some("x"));
    }

    #[test_case("{ validate = function() end }", None ; "declared_callback")]
    #[test_case("{ name = 'x', limit = 3 }", None ; "data_only")]
    #[test_case("{ validate = function() end, validator = function() end }", Some("validator") ; "misspelled_function")]
    #[test_case("{ handle = io }", None ; "table_value")]
    fn unknown_callback_keys_are_found(chunk: &str, expected: Option<&str>) {
        let lua = Lua::new();
        let Value::Table(table) = eval(&lua, chunk) else {
            panic!("expected a table");
        };
        let found = unknown_callback_key(table.pairs(), &["validate"]).unwrap();
        assert_eq!(found.as_deref(), expected);
    }

    #[test]
    fn rejection_names_the_key_and_the_declared_callbacks() {
        let lua = Lua::new();
        let Value::Table(table) = eval(&lua, "{ validator = function() end }") else {
            panic!("expected a table");
        };
        let err = reject_unknown_callbacks(table.pairs(), &["validate"]).unwrap_err();
        assert!(err.to_string().contains(MISSPELLED_CALLBACK), "{err}");
        let err = reject_unknown_callbacks(table.pairs(), &[]).unwrap_err();
        assert!(err.to_string().contains(NO_CALLBACKS_NOTE), "{err}");
    }

    #[test]
    fn stringish_numbers_read_as_lua_tostring_writes_them() {
        let lua = Lua::new();
        let chunk = "{ 1, -7, 1.5, 1/3, 100/3, 2^53, 1e20, 1e21, 1e15, 1.5e-7, 1e-5, 1e-6, 0.0001, 12345678901234.5, 123456.789e10, 'text' }";
        let value = eval(&lua, chunk);
        let expected: Vec<String> = lua
            .load(format!("local out = {{}} for i, v in ipairs({chunk}) do out[i] = tostring(v) end return out"))
            .eval()
            .unwrap();
        let decoded: Vec<LuaStringish> = from_lua(value).unwrap();
        let decoded: Vec<String> = decoded.into_iter().map(String::from).collect();
        assert_eq!(decoded, expected);
    }

    #[test_case("{ true }" ; "boolean")]
    #[test_case("{ { 1 } }" ; "table")]
    fn stringish_rejects_other_types(chunk: &str) {
        let err = decode_err::<Vec<LuaStringish>>(chunk);
        assert!(err.contains(STRINGISH_EXPECTED), "{err}");
    }

    #[test]
    fn serialized_numbers_keep_integer_and_float() {
        let lua = Lua::new();
        let outer = Outer {
            inner: Inner {
                count: Some(3),
                ratio: Some(0.5),
            },
            data: Some(LuaJson(json!({ "int": 7, "float": 1.25 }))),
            ..Outer::default()
        };
        let Value::Table(table) = to_lua(&lua, &outer).unwrap() else {
            panic!("expected a table");
        };
        let inner: mlua::Table = table.get("inner").unwrap();
        let data: mlua::Table = table.get("data").unwrap();
        assert_eq!(inner.get::<Value>("count").unwrap(), Value::Integer(3));
        assert_eq!(inner.get::<Value>("ratio").unwrap(), Value::Number(0.5));
        assert_eq!(data.get::<Value>("int").unwrap(), Value::Integer(7));
        assert_eq!(data.get::<Value>("float").unwrap(), Value::Number(1.25));
    }

    #[test_case(json!({ "a": [1, 2.5, "x"], "b": { "c": true } }) ; "nested")]
    #[test_case(json!([]) ; "empty_array")]
    #[test_case(json!(-3) ; "negative_integer")]
    fn json_round_trips_as_field_and_whole(value: JsonValue) {
        let lua = Lua::new();
        let whole = LuaJson(value.clone()).into_lua(&lua).unwrap();
        assert_eq!(LuaJson::from_lua(whole, &lua).unwrap().0, value);
        let field = to_lua(&lua, &LuaJson(value.clone())).unwrap();
        assert_eq!(from_lua::<LuaJson>(field).unwrap().0, value);
    }

    #[test_case("0/0" ; "nan")]
    #[test_case("{ [1.5] = 'a', ['1.5'] = 'b' }" ; "colliding_keys")]
    fn json_field_rejects(chunk: &str) {
        let lua = Lua::new();
        assert!(from_lua::<LuaJson>(eval(&lua, chunk)).is_err());
    }

    #[test_case("'a'", Ok(vec!["a".into()]) ; "single")]
    #[test_case("{ 'a', 'b' }", Ok(vec!["a".into(), "b".into()]) ; "list")]
    #[test_case("{}", Ok(Vec::new()) ; "empty_table")]
    #[test_case("{ a = 'b' }", Err(ONE_OR_MANY_EXPECTED) ; "map")]
    fn one_or_many(chunk: &str, expected: Result<Vec<String>, &str>) {
        let lua = Lua::new();
        match (from_lua::<OneOrMany<String>>(eval(&lua, chunk)), expected) {
            (Ok(OneOrMany(items)), Ok(expected)) => assert_eq!(items, expected),
            (Err(err), Err(expected)) => assert!(err.to_string().contains(expected), "{err}"),
            (actual, expected) => panic!("{actual:?} != {expected:?}"),
        }
    }

    #[test_case("'text'", Some(b"text".as_slice()) ; "string")]
    #[test_case("buffer.fromstring('buf')", Some(b"buf".as_slice()) ; "buffer")]
    #[test_case("42", None ; "number")]
    fn bytes_from_lua(chunk: &str, expected: Option<&[u8]>) {
        let lua = Lua::new();
        let bytes = LuaBytes::from_lua(eval(&lua, chunk), &lua).ok();
        assert_eq!(bytes.as_ref().map(|bytes| bytes.0.as_slice()), expected);
    }
}
