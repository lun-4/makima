//! Base64 encoding and decoding, modelled after `vim.base64`.
//! Accepts both strings and Luau buffers, so you can pipe
//! `makima.fs.read_bytes` output straight into `encode`.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, Result as LuaResult, Value as LuaValue};

use crate::api::util::convert::bytes_arg;
use crate::api::util::pair::{Pair, try_pair};

/// Encode {data} to standard Base64. Like `vim.base64.encode`.
/// Accepts both strings and Luau buffers.
///
/// @param data string|buffer Data to encode.
/// @return (string) Base64-encoded string.
/// @example
/// makima.base64.encode("hello") -- "aGVsbG8="
#[lua_fn]
fn encode(_lua: &Lua, data: LuaValue) -> LuaResult<String> {
    let bytes = bytes_arg(&data, "base64.encode")?;
    Ok(BASE64.encode(bytes))
}

/// Decode a Base64-encoded {str} back to its original bytes. Like `vim.base64.decode`,
/// but invalid Base64 returns nil plus an error instead of throwing.
///
/// @param str string|buffer Base64-encoded text.
/// @return (string?, string?) Decoded bytes as a string, or nil plus an error.
/// @example
/// local bytes, err = makima.base64.decode("aGVsbG8=")
/// print(bytes) -- hello
#[lua_fn]
fn decode(lua: &Lua, str: LuaValue) -> LuaResult<Pair<mlua::String>> {
    let encoded = bytes_arg(&str, "base64.decode")?;
    let decoded = try_pair!(BASE64.decode(encoded));
    Ok((Some(lua.create_string(decoded)?), None))
}

lua_table! {
    /// Base64 encoding and decoding, modelled after `vim.base64`.
    ///
    /// Both functions accept strings and Luau buffers, so you can round-trip
    /// binary data read with `makima.fs.read_bytes`.
    ///
    /// ```lua
    /// local encoded = makima.base64.encode("hello")
    /// local decoded = makima.base64.decode(encoded)
    /// ```
    "makima.base64" => pub(crate) fn create_base64_table(), DOCS [
        encode, decode,
    ]
}

#[cfg(test)]
mod tests {
    use mlua::Function;
    use test_case::test_case;

    use super::*;

    fn decode_fn(lua: &Lua) -> Function {
        create_base64_table(lua).unwrap().get("decode").unwrap()
    }

    #[test]
    fn roundtrip_binary_is_byte_safe() {
        let lua = Lua::new();
        let t = create_base64_table(&lua).unwrap();
        let encode: Function = t.get("encode").unwrap();
        let decode: Function = t.get("decode").unwrap();

        // Non-UTF8 bytes; "AJ+Slg==" pins the standard (not url-safe) alphabet.
        let bytes = [0u8, 159, 146, 150];
        let encoded: String = encode.call(lua.create_string(bytes).unwrap()).unwrap();
        assert_eq!(encoded, "AJ+Slg==");
        let decoded: mlua::String = decode.call(encoded).unwrap();
        assert_eq!(&*decoded.as_bytes(), &bytes);
    }

    #[test_case("!!!not base64!!!" ; "invalid_symbol")]
    #[test_case("aGVsbG8" ; "missing_padding")]
    fn decode_invalid_returns_nil_and_message(encoded: &str) {
        let lua = Lua::new();
        let (decoded, err): (Option<mlua::String>, Option<String>) =
            decode_fn(&lua).call(encoded).unwrap();
        assert!(decoded.is_none());
        assert!(err.is_some());
    }

    #[test_case(LuaValue::Nil ; "nil")]
    #[test_case(LuaValue::Integer(42) ; "number")]
    fn decode_non_string_throws(arg: LuaValue) {
        let lua = Lua::new();
        assert!(decode_fn(&lua).call::<LuaValue>(arg).is_err());
    }
}
