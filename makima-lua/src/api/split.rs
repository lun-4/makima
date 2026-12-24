use std::ops::Range;

use makima_lua_macro::lua_fn;
use mlua::{FromLua, Function, Lua, Result as LuaResult, Table, Value};
use serde::Deserialize;

use crate::api::util::lua_serde::from_lua;

const OPTS_TYPE_MSG: &str = "split: opts must be a table or boolean";
const INFINITE_LOOP_MSG: &str = "split: separator matched an empty string (infinite loop)";

/// Split {s} at each occurrence of {sep} and return the pieces as a
/// list. Mirrors Neovim's `vim.split`, so code using it can be copied
/// between Neovim and makima. {sep} is a Lua pattern unless `plain` is
/// set; an empty {sep} splits into single characters.
///
/// @param s string String to split.
/// @param sep string Separator: a Lua pattern, or literal text with `plain`.
/// @param opts table? Optional settings:
///   `plain` (boolean?) treat {sep} as literal text instead of a pattern.
///   `trimempty` (boolean?) drop empty pieces from the start and end of the result.
/// @return (table) List of split pieces.
/// @example
/// makima.split("a,b,c", ",")                   -- { "a", "b", "c" }
/// makima.split("x*y*z", "*", { plain = true }) -- { "x", "y", "z" }
/// makima.split("\nhello\nworld\n", "\n", { trimempty = true }) -- { "hello", "world" }
#[lua_fn]
fn split(
    lua: &Lua,
    s: mlua::String,
    sep: mlua::String,
    opts: Option<SplitOpts>,
) -> LuaResult<Table> {
    let SplitOpts { plain, trimempty } = opts.unwrap_or_default();
    let bytes = s.as_bytes();
    let mut pieces: Vec<Range<usize>> = Vec::new();

    if sep.as_bytes().is_empty() {
        pieces.extend((0..bytes.len()).map(|at| at..at + 1));
    } else {
        let find: Function = lua.globals().get::<Table>("string")?.get("find")?;
        let mut start = 1i64;
        while let (Some(i), Some(j)) =
            find.call::<(Option<i64>, Option<i64>)>((&s, &sep, start, plain))?
        {
            if j < start {
                return Err(mlua::Error::runtime(INFINITE_LOOP_MSG));
            }
            pieces.push(start as usize - 1..i as usize - 1);
            start = j + 1;
        }
        pieces.push(start as usize - 1..bytes.len());
    }

    if trimempty {
        while pieces.last().is_some_and(Range::is_empty) {
            pieces.pop();
        }
        let leading = pieces.iter().take_while(|piece| piece.is_empty()).count();
        pieces.drain(..leading);
    }
    // One string at a time: mlua panics when about a million are held at once.
    let list = lua.create_table_with_capacity(pieces.len(), 0)?;
    for (index, piece) in pieces.into_iter().enumerate() {
        list.raw_set(index + 1, lua.create_string(&bytes[piece])?)?;
    }
    Ok(list)
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct SplitOpts {
    plain: bool,
    trimempty: bool,
}

/// Neovim also takes a bare boolean as `{ plain = <boolean> }`.
impl FromLua for SplitOpts {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        match value {
            Value::Boolean(plain) => Ok(Self {
                plain,
                trimempty: false,
            }),
            Value::Table(_) => from_lua(value),
            _ => Err(mlua::Error::runtime(OPTS_TYPE_MSG)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    fn eval(chunk: &str) -> mlua::Result<Vec<String>> {
        let lua = Lua::new();
        let makima = lua.create_table().unwrap();
        split__register(&makima, &lua).unwrap();
        lua.globals().set("makima", makima).unwrap();
        lua.load(chunk).eval()
    }

    #[test_case(r#"makima.split("a,b,c", ",")"#, &["a", "b", "c"] ; "basic")]
    #[test_case(r#"makima.split(":aa::b:", ":")"#, &["", "aa", "", "b", ""] ; "keeps_empty_pieces")]
    #[test_case(r#"makima.split(":aa::b:", ":", { trimempty = true })"#, &["aa", "", "b"] ; "trimempty_only_trims_ends")]
    #[test_case(r#"makima.split("x*y*z", "*", { plain = true })"#, &["x", "y", "z"] ; "plain_disables_patterns")]
    #[test_case(r#"makima.split("|x|y|z|", "|", true)"#, &["", "x", "y", "z", ""] ; "legacy_boolean_plain")]
    #[test_case(r#"makima.split("a1b22c333", "%d+")"#, &["a", "b", "c", ""] ; "pattern_separator")]
    #[test_case(r#"makima.split("abc", "")"#, &["a", "b", "c"] ; "empty_sep_splits_chars")]
    #[test_case(r#"makima.split("", ",")"#, &[""] ; "empty_string_one_piece")]
    #[test_case(r#"makima.split("", "")"#, &[] ; "empty_string_empty_sep")]
    #[test_case(r#"makima.split("a\nb", "\n")"#, &["a", "b"] ; "newline_no_trailing")]
    #[test_case(r#"makima.split("a\nb\n", "\n")"#, &["a", "b", ""] ; "newline_trailing_empty")]
    fn split_matches_vim_split(chunk: &str, expected: &[&str]) {
        assert_eq!(eval(chunk).unwrap(), expected);
    }

    /// mlua can hold about a million references at once.
    #[test]
    fn splits_into_more_pieces_than_mlua_holds_references() {
        const PIECES: usize = 1_100_000;
        let lua = Lua::new();
        let makima = lua.create_table().unwrap();
        split__register(&makima, &lua).unwrap();
        let split: Function = makima.get("split").unwrap();
        let pieces: Table = split.call(("x".repeat(PIECES), "")).unwrap();
        assert_eq!(pieces.raw_len(), PIECES);
    }

    #[test_case(r#"makima.split("ab", "x*")"#, INFINITE_LOOP_MSG ; "empty_match_pattern")]
    #[test_case(r#"makima.split("a", ",", 5)"#, OPTS_TYPE_MSG ; "bad_opts_type")]
    fn split_rejects(chunk: &str, expected_err: &str) {
        let err = eval(chunk).unwrap_err().to_string();
        assert!(err.contains(expected_err), "got: {err}");
    }
}
