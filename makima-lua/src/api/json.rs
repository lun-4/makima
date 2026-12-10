use makima_lua_macro::{lua_fn, lua_table};
use mlua::{AnyUserData, Lua, Result as LuaResult, UserData, UserDataMethods, Value};

use super::util::convert::{json_to_lua, lua_to_json};
use super::util::pair::{Pair, pair, try_pair};

pub(crate) const VALIDATOR_DOCS: crate::docs::ModuleDoc = crate::docs::ModuleDoc {
    name: "makima.json.SchemaValidator",
    kind: crate::docs::DocKind::Class,
    desc: "A compiled JSON Schema validator. Create one with \
`makima.json.schema_validator()` and reuse it to validate many values \
without recompiling the schema each time.",
    fns: &[crate::docs::FnDoc {
        name: "validate",
        args: "{value}",
        desc: "Check {value} against the compiled schema. Returns nil \
when the value is valid. When validation fails, returns a list of \
human-readable error strings.",
        params: &[crate::docs::ParamDoc {
            name: "{value}",
            ty: "any",
            desc: "The Lua value to validate.",
        }],
        returns: "(table?) Array of error strings, or nil if valid.",
        guard: None,
        example: "local errs = validator:validate({ name = 123 })\n\
if errs then\n\
  for _, msg in ipairs(errs) do print(msg) end\n\
end",
    }],
};

/// Schema compile errors surface at creation time, before spending any tokens.
struct LuaSchemaValidator {
    validator: jsonschema::Validator,
}

impl UserData for LuaSchemaValidator {
    fn add_methods<M: UserDataMethods<Self>>(methods: &mut M) {
        methods.add_method("validate", |lua, this, value: Value| {
            let json = lua_to_json(lua, &value)?;
            let errors: Vec<String> = this
                .validator
                .iter_errors(&json)
                .map(|e| {
                    let path = e.instance_path.to_string();
                    if path.is_empty() {
                        e.to_string()
                    } else {
                        format!("at {path}: {e}")
                    }
                })
                .collect();
            if errors.is_empty() {
                return Ok(Value::Nil);
            }
            let tbl = lua.create_table()?;
            for (i, err) in errors.into_iter().enumerate() {
                tbl.set(i + 1, err)?;
            }
            Ok(Value::Table(tbl))
        });
    }
}

/// Turn a Lua value into a JSON string. Tables, strings, numbers,
/// booleans, and nil all work. Functions and userdata cannot be
/// serialized.
///
/// @param value any Lua value to encode.
/// @return (string?, string?) JSON string, or nil plus an error.
/// @example
/// local s, err = makima.json.encode({ name = "makima", version = 1 })
/// print(s) -- {"name":"makima","version":1}
#[lua_fn]
fn encode(_lua: &Lua, value: Value) -> LuaResult<Pair<String>> {
    Ok(pair(serde_json::to_string(
        &value.to_serializable().sort_keys(true),
    )))
}

/// Parse a JSON string into a Lua value. Objects become tables and
/// arrays become 1-indexed sequences.
///
/// @param str string JSON string to decode.
/// @return (any?, string?) Decoded value, or nil plus an error.
/// @example
/// local t, err = makima.json.decode('{"x": 42}')
/// print(t.x) -- 42
#[lua_fn]
fn decode(lua: &Lua, str: String) -> LuaResult<Pair<Value>> {
    let value = try_pair!(serde_json::from_str::<serde_json::Value>(&str));
    Ok((Some(json_to_lua(lua, &value)?), None))
}

/// Compile a JSON Schema into a reusable validator object. Supports
/// draft-07, 2019-09, and 2020-12. Schema errors show up right away so
/// you catch mistakes before doing any real work.
///
/// @param schema table JSON Schema as a Lua table.
/// @return (makima.json.SchemaValidator?, string?) Validator, or nil plus an error.
/// @example
/// local v, err = makima.json.schema_validator({
///   type = "object",
///   properties = { name = { type = "string" } },
///   required = { "name" },
/// })
/// local errs = v:validate({ name = "makima" })
/// assert(errs == nil)
#[lua_fn]
fn schema_validator(lua: &Lua, schema: Value) -> LuaResult<Pair<AnyUserData>> {
    let schema_json = try_pair!(lua_to_json(lua, &schema));
    let validator = try_pair!(jsonschema::validator_for(&schema_json));
    Ok((
        Some(lua.create_userdata(LuaSchemaValidator { validator })?),
        None,
    ))
}

lua_table! {
    /// JSON encoding, decoding, and schema validation. Encode Lua
    /// tables to JSON strings, decode JSON back into tables, and
    /// optionally validate data against a JSON Schema.
    ///
    /// ```lua
    /// local s = makima.json.encode({ ok = true })
    /// local t = makima.json.decode(s)
    /// ```
    "makima.json" => pub(crate) fn create_json_table(), DOCS [
        encode, decode, schema_validator,
    ]
}

#[cfg(test)]
mod tests {
    use mlua::{Lua, Value};
    use test_case::test_case;

    fn lua_with_json() -> Lua {
        let lua = Lua::new();
        let json = super::create_json_table(&lua).unwrap();
        lua.globals().set("json", json).unwrap();
        lua
    }

    // mtime: a file mtime in seconds; the default float parser misreads it by
    // one ulp, so a cache keyed on it would never hit.
    #[test_case("json.encode({a = 1})", r#"{"a":1}"# ; "encode_table")]
    #[test_case(r#"json.encode({ b = 1, a = { 2, 3.5 }, c = {}, d = json.decode("[]") })"#, r#"{"a":[2,3.5],"b":1,"c":{},"d":[]}"# ; "encode_sorts_keys_and_keeps_arrays_and_numbers")]
    #[test_case(r#"json.decode('{"x":42}').x"#, "42" ; "decode_object")]
    #[test_case("#json.decode('[10,20,30]')", "3" ; "decode_array")]
    #[test_case("json.encode(json.decode('[]'))", "[]" ; "empty_array_roundtrips")]
    #[test_case(r#"json.decode(json.encode(json.decode('{"a":null,"b":1}'))).b"#, "1" ; "null_roundtrips")]
    #[test_case("json.decode(json.encode({ mtime = 1762000000.0246913 })).mtime == 1762000000.0246913", "true" ; "float_roundtrips_exactly")]
    fn evaluates_to(expr: &str, expected: &str) {
        let result: String = lua_with_json()
            .load(format!("return tostring({expr})"))
            .eval()
            .unwrap();
        assert_eq!(result, expected);
    }

    #[test_case("json.encode(json.encode)" ; "encode_function")]
    #[test_case(r#"json.decode("{invalid}")"# ; "decode_invalid")]
    fn failure_returns_nil_and_message(call: &str) {
        let (value, err): (Value, Option<String>) = lua_with_json()
            .load(format!("return {call}"))
            .eval()
            .unwrap();
        assert!(value.is_nil());
        assert!(err.is_some());
    }

    #[test]
    fn schema_validator_reports_mismatches_and_bad_schemas() {
        let lua = lua_with_json();
        let (matches, mismatch_errors, bad_schema_err): (bool, usize, bool) = lua
            .load(
                r#"
                local validator = json.schema_validator({
                    type = "object",
                    properties = { answer = { type = "string" } },
                    required = { "answer" },
                })
                local bad, err = json.schema_validator({ type = 42 })
                return validator:validate({ answer = "42" }) == nil,
                    #validator:validate({ answer = 42 }),
                    bad == nil and err ~= nil
                "#,
            )
            .eval()
            .unwrap();
        assert!(matches);
        assert!(mismatch_errors > 0);
        assert!(bad_schema_err);
    }
}
