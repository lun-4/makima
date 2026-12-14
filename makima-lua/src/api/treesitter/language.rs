use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, Table, Value as LuaValue};
use serde::{Deserialize, Serialize};

use crate::api::util::lua_serde::{OneOrMany, from_lua, from_lua_serde, into_lua_serde};
use crate::language::Language;

const CUSTOM_PATH_UNSUPPORTED: &str = "custom grammar paths not supported yet";
const REGISTER_FILETYPE_ERR: &str = "register: expected string or table";

#[derive(Deserialize)]
struct AddOpts {
    path: Option<String>,
}

/// What `inspect` reports about a grammar.
#[derive(Serialize)]
struct LanguageInfo {
    abi_version: usize,
    node_types: Vec<&'static str>,
    fields: Vec<&'static str>,
}

from_lua_serde!(AddOpts);
into_lua_serde!(LanguageInfo);

struct LangRegistry {
    lang_to_filetypes: HashMap<String, Vec<String>>,
    filetype_to_lang: HashMap<String, String>,
}

/// Registers {lang} for use with tree-sitter.
/// Call this to confirm a language grammar is available. Throws if {lang} is unknown.
/// Custom grammar paths are not yet supported.
///
/// @param lang string Language name, e.g. `"rust"`.
/// @param opts table? Options table (the `path` key is not yet supported).
/// @example
/// makima.treesitter.language.add("lua")
#[lua_fn]
fn add(_lua: &Lua, lang: String, opts: Option<AddOpts>) -> mlua::Result<()> {
    if opts.is_some_and(|opts| opts.path.is_some()) {
        return Err(mlua::Error::runtime(CUSTOM_PATH_UNSUPPORTED));
    }
    if Language::from_name(&lang).is_none() {
        return Err(mlua::Error::runtime(format!("language not found: {lang}")));
    }
    Ok(())
}

/// Associates {lang} with one or more filetypes, so you can look up the right
/// parser language for a given filetype later with `get_lang()`.
///
/// @param lang string Language name.
/// @param filetype string|table A single filetype string or an array of filetype strings.
/// @example
/// makima.treesitter.language.register("tsx", { "tsx", "jsx" })
#[lua_fn]
fn register(
    _lua: &Lua,
    #[ctx] reg: Arc<Mutex<LangRegistry>>,
    lang: String,
    filetype: LuaValue,
) -> mlua::Result<()> {
    let OneOrMany(filetypes) = from_lua::<OneOrMany<String>>(filetype)
        .map_err(|e| mlua::Error::runtime(format!("{REGISTER_FILETYPE_ERR}: {e}")))?;
    let mut reg = reg
        .lock()
        .map_err(|_| mlua::Error::runtime("language registry lock poisoned"))?;
    for ft in &filetypes {
        reg.filetype_to_lang.insert(ft.clone(), lang.clone());
    }
    let existing = reg.lang_to_filetypes.entry(lang.clone()).or_default();
    for ft in filetypes {
        if !existing.contains(&ft) {
            existing.push(ft);
        }
    }
    Ok(())
}

/// Looks up the tree-sitter language name for {filetype}.
/// Returns the registered language, or falls back to {filetype} itself if
/// a grammar with that name exists. Returns nil when nothing matches.
///
/// @param filetype string Filetype to look up, e.g. `"ts"`.
/// @return (string|nil) Language name, or nil.
/// @example
/// makima.treesitter.language.register("tsx", { "tsx", "jsx" })
/// local lang = makima.treesitter.language.get_lang("jsx") -- "tsx"
#[lua_fn]
fn get_lang(
    _lua: &Lua,
    #[ctx] reg: Arc<Mutex<LangRegistry>>,
    filetype: String,
) -> mlua::Result<Option<String>> {
    let guard = reg
        .lock()
        .map_err(|_| mlua::Error::runtime("language registry lock poisoned"))?;
    if let Some(lang) = guard.filetype_to_lang.get(&filetype) {
        return Ok(Some(lang.clone()));
    }
    drop(guard);
    if Language::from_name(&filetype).is_some() {
        return Ok(Some(filetype));
    }
    Ok(None)
}

/// Returns all filetypes that have been registered for {lang}.
///
/// @param lang string Language name.
/// @return (table) Array of filetype strings.
/// @example
/// makima.treesitter.language.register("tsx", { "tsx", "jsx" })
/// local fts = makima.treesitter.language.get_filetypes("tsx") -- { "tsx", "jsx" }
#[lua_fn]
fn get_filetypes(
    lua: &Lua,
    #[ctx] reg: Arc<Mutex<LangRegistry>>,
    lang: String,
) -> mlua::Result<Table> {
    let guard = reg
        .lock()
        .map_err(|_| mlua::Error::runtime("language registry lock poisoned"))?;
    let tbl = lua.create_table()?;
    if let Some(fts) = guard.lang_to_filetypes.get(&lang) {
        for (i, ft) in fts.iter().enumerate() {
            tbl.raw_set(i + 1, ft.as_str())?;
        }
    }
    Ok(tbl)
}

/// Returns metadata about the grammar for {lang}.
/// Useful for debugging or discovering which node types and fields a grammar defines.
///
/// @param lang string Language name.
/// @return (table) Table with keys `abi_version` (integer), `node_types` (string[]), `fields` (string[]).
/// @example
/// local info = makima.treesitter.language.inspect("lua")
/// print("ABI: " .. info.abi_version)
/// for _, nt in ipairs(info.node_types) do print(nt) end
#[lua_fn]
fn inspect(_lua: &Lua, lang: String) -> mlua::Result<LanguageInfo> {
    let language = Language::from_name(&lang)
        .ok_or_else(|| mlua::Error::runtime(format!("language not found: {lang}")))?
        .ts_language();
    Ok(LanguageInfo {
        abi_version: language.abi_version(),
        node_types: (0..language.node_kind_count() as u16)
            .filter_map(|id| language.node_kind_for_id(id))
            .collect(),
        fields: (1..=language.field_count() as u16)
            .filter_map(|id| language.field_name_for_id(id))
            .collect(),
    })
}

lua_table! {
    /// Language registry for tree-sitter grammars.
    ///
    /// Mirrors `vim.treesitter.language`. Use these functions to register grammars,
    /// map filetypes to languages, and inspect available node types.
    ///
    /// ```lua
    /// makima.treesitter.language.add("lua")
    /// makima.treesitter.language.register("lua", "luau")
    /// ```
    extend "makima.treesitter.language" => fn language_fns(reg: Arc<Mutex<LangRegistry>>), DOCS [
        add, register(reg), get_lang(reg), get_filetypes(reg), inspect,
    ]
}

pub(crate) fn create_language_module(lua: &Lua) -> mlua::Result<Table> {
    let reg = Arc::new(Mutex::new(LangRegistry {
        lang_to_filetypes: HashMap::new(),
        filetype_to_lang: HashMap::new(),
    }));
    let t = lua.create_table()?;
    language_fns(&t, lua, reg)?;
    Ok(t)
}
