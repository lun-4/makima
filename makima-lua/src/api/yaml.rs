use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, LuaSerdeExt, Result as LuaResult, String as LuaString, Value};
use serde_saphyr::NonFiniteFloatPolicy;

use super::util::pair::{Pair, pair, try_pair};

/// Turn a Lua value into a YAML string. Most Lua types work, but
/// circular references will return an error.
///
/// @param value any Lua value to encode.
/// @return (string?, string?) YAML string, or nil plus an error.
/// @example
/// local s, err = makima.yaml.encode({ name = "makima", tags = { "ai", "agent" } })
/// print(s)
#[lua_fn]
fn encode(_lua: &Lua, value: Value) -> LuaResult<Pair<String>> {
    Ok(pair(serde_saphyr::to_string(&value)))
}

/// Parse a YAML string into a Lua value. Mappings become tables and
/// sequences become 1-indexed arrays.
///
/// @param str string YAML string to decode.
/// @return (any?, string?) Decoded value, or nil plus an error.
/// @example
/// local t, err = makima.yaml.decode("name: makima\nversion: 1")
/// print(t.name) -- makima
#[lua_fn]
fn decode(lua: &Lua, str: LuaString) -> LuaResult<Pair<Value>> {
    // The YAML 1.2 core schema: `yes` stays a string and `.inf` is a float.
    let options = serde_saphyr::options! {
        strict_booleans: true,
        non_finite_float_policy: NonFiniteFloatPolicy::PassThrough,
    };
    let value: serde_value::Value = try_pair!(serde_saphyr::from_slice_with_options(
        &str.as_bytes(),
        options
    ));
    Ok((Some(lua.to_value(&value)?), None))
}

lua_table! {
    /// YAML encoding and decoding. Works the same way as `makima.json`,
    /// but for YAML formatted strings.
    ///
    /// ```lua
    /// local t = makima.yaml.decode("greeting: hello")
    /// print(t.greeting)
    /// ```
    "makima.yaml" => pub(crate) fn create_yaml_table(), DOCS [
        encode, decode,
    ]
}

#[cfg(test)]
mod tests {
    use mlua::{Lua, Value};
    use test_case::test_case;

    fn lua_with_yaml() -> Lua {
        let lua = Lua::new();
        let yaml = super::create_yaml_table(&lua).unwrap();
        lua.globals().set("yaml", yaml).unwrap();
        lua
    }

    #[test_case("yaml.decode('x: 42').x", "42" ; "decode_mapping")]
    #[test_case("type(yaml.decode('x: yes').x)", "string" ; "yaml_1_1_boolean_stays_string")]
    #[test_case("type(yaml.decode('x: true').x)", "boolean" ; "yaml_1_2_boolean")]
    #[test_case("type(yaml.decode('x: .inf').x)", "number" ; "infinity_is_a_float")]
    #[test_case("yaml.decode('200: ok')[200]", "ok" ; "decode_keeps_integer_keys")]
    fn evaluates_to(expr: &str, expected: &str) {
        let result: String = lua_with_yaml()
            .load(format!("return tostring({expr})"))
            .eval()
            .unwrap();
        assert_eq!(result, expected);
    }

    #[test_case(r#"yaml.decode(":\n  - :\n  bad")"# ; "decode_invalid")]
    #[test_case("yaml.encode((function() local bad = {}; bad.self_ref = bad; return bad end)())" ; "encode_cycle")]
    fn failure_returns_nil_and_message(call: &str) {
        let (value, err): (Value, Option<String>) = lua_with_yaml()
            .load(format!("return {call}"))
            .eval()
            .unwrap();
        assert!(value.is_nil());
        assert!(err.is_some());
    }
}
