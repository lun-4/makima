//! `makima.api` completion sources and submit-time expanders.
//!
//! Plugins own the non-file `@`-reference story end to end. A *completion
//! source* feeds the popup (`@`-token candidates shown as the user types); an
//! *expander* rewrites a recognized `@prefix:value` token in-place at submit.
//! Both are keyed by prefix and live in `Lua::app_data` stores, so they share
//! `Lua`'s lifetime and are dropped with the owning plugin on unload — the same
//! pattern as commands and keymaps. The UI reads them through blocking
//! requests on `LuaPort` (see `collect_completion_items` /
//! `expand_text`), never touching `Lua` directly.

use makima_domain::LockExt;
use std::collections::{BTreeMap, HashMap};
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};

use makima_commands::PositionalArgument;
use makima_lua_macro::{lua_fn, lua_table};
use makima_protocol::reference::InputSurface;
use makima_providers::ModelId;
use mlua::{FromLua, Function, Lua, MultiValue, Result as LuaResult, Value};
use serde::de::value::Error as NameError;
use serde::de::{IgnoredAny, IntoDeserializer};
use serde::{Deserialize, Serialize};

use crate::agent_errors::AgentApiError;
use crate::api::registry::{InUnloadOrder, PluginRegistry};
use crate::api::util::command::{
    ArgumentScalar, ArgumentValues, CommandArgumentItem, CommandCompletionCallbacks,
    CommandHandlerMap,
};
use crate::api::util::lua_serde::{
    error_text, from_lua, from_lua_data, reject_unknown_callbacks, table_expected, to_lua,
};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::runtime::{
    CommandArgumentContext, CommandArgumentLifecycle, CommandArgumentLifecycleRequest,
};
const SOURCE_SPEC_TYPE: &str = "completion source spec";
const GET_ITEMS_KEY: &str = "get_items";
const TRAILING_PUNCTUATION: &[char] = &[
    ',', '.', '!', '?', ')', ']', '}', '"', '\'', '\u{ff0c}', '\u{ff0e}', '\u{3002}', '\u{ff01}',
    '\u{ff1f}', '\u{ff09}', '\u{ff3d}', '\u{ff5d}', '\u{ff02}', '\u{ff07}',
];

/// An `@` at `at_byte` begins a token only if it starts the text or the byte
/// immediately before it is whitespace. Shared by the popup (via `makima-ui`)
/// and the expander parser so both agree on what counts as a reference.
pub(crate) fn at_is_token_start(text: &str, at_byte: usize) -> bool {
    text[..at_byte]
        .chars()
        .next_back()
        .is_none_or(char::is_whitespace)
}

/// One candidate offered by a completion source.
#[derive(Debug, Clone, Deserialize)]
pub struct ItemSpec {
    /// Fuzzy-match target and display text, usually including `prefix:value`.
    pub label: String,
    /// Rendering kind, looked up in `Theme::completion_kinds`.
    pub kind: String,
    /// Text that replaces the whole `@`-token, including its leading `@`.
    pub insertion: String,
    /// Optional text shown beside the label in the completion popup.
    #[serde(default)]
    pub description: Option<String>,
}

/// Context handed to a source's `get_items` at popup-open time. `mode` is the
/// active mode id ("build"/"plan"/custom); `models` is the available-models
/// list the caller already loaded; `surface` is where the user types. All are
/// passed in by value so sources stay synchronous and never wait on the agent.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct CompletionCtx {
    pub mode: String,
    pub models: Vec<ModelId>,
    pub surface: InputSurface,
}

/// The input surfaces a registration serves: `None` serves every one.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct SurfaceSet(Option<Vec<InputSurface>>);

impl SurfaceSet {
    fn named(names: Option<Vec<String>>) -> Result<Self, String> {
        let Some(names) = names else {
            return Ok(Self(None));
        };
        let surfaces = names
            .into_iter()
            .map(surface_named)
            .collect::<Result<_, _>>()?;
        Ok(Self(Some(surfaces)))
    }

    fn serve(&self, surface: InputSurface) -> bool {
        self.0
            .as_ref()
            .is_none_or(|surfaces| surfaces.contains(&surface))
    }
}

fn surface_named(name: String) -> Result<InputSurface, String> {
    InputSurface::deserialize(name.into_deserializer())
        .map_err(|error: NameError| format!("surface: {error}"))
}

/// A source's `get_items` or an expander, with where it applies.
pub(crate) struct PrefixFn {
    f: Function,
    surfaces: SurfaceSet,
}

pub(crate) struct Sources;
pub(crate) struct Expanders;

/// `plugin -> prefix -> fn`; re-registering a prefix drops the previous
/// function. {K} gives sources and expanders their own `app_data` slot.
pub(crate) struct PrefixFns<K>(
    pub(crate) HashMap<Arc<str>, HashMap<String, PrefixFn>>,
    PhantomData<K>,
);

impl<K> Default for PrefixFns<K> {
    fn default() -> Self {
        Self(HashMap::new(), PhantomData)
    }
}

impl<K: 'static> PluginRegistry for PrefixFns<K>
where
    Self: InUnloadOrder,
{
    type Released = Option<HashMap<String, PrefixFn>>;

    fn clear_plugin(&mut self, plugin: &str) -> Self::Released {
        self.0.remove(plugin)
    }
}

/// `get_items` functions by prefix.
pub(crate) type CompletionStore = PrefixFns<Sources>;
/// Expanders by prefix; aliases are separate prefix entries.
pub(crate) type ExpanderStore = PrefixFns<Expanders>;
pub(crate) type PendingPrefixFns = Arc<Mutex<HashMap<String, PrefixFn>>>;

/// `register_completion_source` spec: `{ get_items = function(ctx), surfaces = {...}? }`.
struct CompletionSourceSpec {
    get_items: Function,
    /// Where the source is offered, or what is wrong with the rest of the spec.
    surfaces: Result<SurfaceSet, String>,
}

/// The data half of [`CompletionSourceSpec`], and the options of an expander.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SurfaceNames {
    surfaces: Option<Vec<String>>,
}

impl SurfaceNames {
    fn into_set(self) -> Result<SurfaceSet, String> {
        SurfaceSet::named(self.surfaces)
    }
}

impl FromLua for CompletionSourceSpec {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        let Value::Table(spec) = &value else {
            return Err(table_expected(&value, SOURCE_SPEC_TYPE));
        };
        let get_items = spec.get(GET_ITEMS_KEY)?;
        let surfaces = reject_unknown_callbacks(spec.pairs(), &[GET_ITEMS_KEY])
            .and_then(|()| from_lua_data::<SurfaceNames>(value))
            .map_err(|error| error_text(&error))
            .and_then(SurfaceNames::into_set);
        Ok(Self {
            get_items,
            surfaces,
        })
    }
}

/// `makima.api.expand_references` options.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExpandOpts {
    surface: Option<String>,
}

/// What an expander receives for one `@prefix:value` token.
#[derive(Serialize)]
struct ExpanderRef<'a> {
    value: &'a str,
}

fn install_store<T: Default + Send + Sync + 'static>(lua: &Lua) {
    if lua.app_data_ref::<T>().is_none() {
        lua.set_app_data(T::default());
    }
}

/// Register a completion source for `prefix`. The source's `get_items(ctx)` is
/// called once when the `@` popup opens; `ctx` is
/// `{ mode = "...", models = {...}, surface = "prompt" | "question" }`.
/// Returns candidates as `{ label, kind, insertion, description? }`. `insertion`
/// is a logical `@` reference. The UI adds quotes when its value contains
/// whitespace or trailing sentence punctuation.
///
/// `surfaces` names the input surfaces where the source is offered: `"prompt"`
/// (the message field) and `"question"` (an answer of the user's own, or the
/// feedback, in the question tool's form). Without it the source is offered
/// in every surface.
///
/// @param prefix string The prefix this source owns (e.g. "skill"); labels typically carry the prefix (`skill:review`) so the fuzzy filter narrows by kind as the user types.
/// @param spec table `{ get_items = function(ctx) -> { {label, kind, insertion, description?} }, surfaces = { string }? }`.
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler, or when `spec` has a key it does not know or `surfaces` names an unknown surface.
/// @example
/// makima.api.register_completion_source("skill", {
///   get_items = function(ctx)
///     return { { label = "skill:review", kind = "skill", insertion = "@skill:review" } }
///   end,
///   surfaces = { "prompt" },
/// })
#[lua_fn]
fn register_completion_source(
    lua: &Lua,
    #[ctx] plugin: Arc<str>,
    #[ctx] pending: PendingPrefixFns,
    prefix: String,
    spec: CompletionSourceSpec,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let source = PrefixFn {
        f: spec.get_items,
        surfaces: try_pair!(spec.surfaces),
    };
    register_prefix_fn::<Sources>(lua, plugin, &pending, prefix, source)?;
    Ok((Some(true), None))
}

fn register_prefix_fn<S: 'static>(
    lua: &Lua,
    plugin: Arc<str>,
    pending: &PendingPrefixFns,
    prefix: String,
    registered: PrefixFn,
) -> LuaResult<()> {
    let mut store = lua
        .app_data_mut::<PrefixFns<S>>()
        .ok_or_else(|| mlua::Error::runtime("completion store not available"))?;
    if crate::runtime::loading_plugin_is(lua, &plugin) {
        pending.lock_unpoisoned().insert(prefix, registered);
    } else {
        store
            .0
            .entry(plugin)
            .or_default()
            .insert(prefix, registered);
    }
    Ok(())
}

/// Register a submit-time expander for `prefix`. Called with `{ value = "..." }`
/// (the decoded part after `prefix:`) for each `@prefix:value` token; quoted
/// values may contain whitespace and punctuation. Returns `(string, nil)` to
/// splice that string in place of the token, or `(nil, err)` to flash `err` and
/// abort the run. Unknown prefixes pass through verbatim, so register an
/// expander under every alias you accept (e.g. both `"skill"` and `"s"`).
///
/// `opts.surfaces` names the input surfaces where the expander applies, as on
/// `register_completion_source`. Without it the expander applies in every
/// surface; elsewhere its tokens stay as they were typed.
///
/// @param prefix string The prefix this expander owns (e.g. "skill" or "s").
/// @param f function `{ value = string } -> (string, string|nil)`.
/// @param opts table? `{ surfaces = { string }? }`.
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler, or when `opts` has a key it does not know or `surfaces` names an unknown surface.
/// @example
/// makima.api.register_expander("skill", function(ref)
///   return "<skill:" .. ref.value .. ">", nil
/// end)
/// makima.api.register_expander("s", function(ref)
///   return "<skill:" .. ref.value .. ">", nil
/// end, { surfaces = { "prompt" } })
#[lua_fn]
fn register_expander(
    lua: &Lua,
    #[ctx] plugin: Arc<str>,
    #[ctx] pending: PendingPrefixFns,
    prefix: String,
    f: Function,
    opts: Option<Value>,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let surfaces = match opts {
        Some(opts) => from_lua::<SurfaceNames>(opts)
            .map_err(|error| error_text(&error))
            .and_then(SurfaceNames::into_set),
        None => Ok(SurfaceSet::default()),
    };
    let expander = PrefixFn {
        f,
        surfaces: try_pair!(surfaces),
    };
    register_prefix_fn::<Expanders>(lua, plugin, &pending, prefix, expander)?;
    Ok((Some(true), None))
}

/// Rewrites the `@prefix:value` references in `text` with the expanders that
/// apply in `opts.surface` (`"prompt"` when not given), as a message is
/// rewritten when it is sent. A plugin that reads text the user typed
/// somewhere else calls it to give references the same meaning there.
///
/// @param text string The text as the user typed it.
/// @param opts table? `{ surface = string? }`.
/// @return (string|nil, string|nil) The rewritten text, or nil and the error of the expander that refused it, of an unknown surface, or of a key in `opts` it does not know.
/// @example
/// local text, err = makima.api.expand_references(answer, { surface = "question" })
/// if err then makima.notify(err, "error") end
#[lua_fn]
async fn expand_references(lua: Lua, text: String, opts: Option<Value>) -> LuaResult<Pair<String>> {
    let opts = match opts {
        Some(opts) => try_pair!(from_lua::<ExpandOpts>(opts).map_err(|error| error_text(&error))),
        None => ExpandOpts::default(),
    };
    let surface = opts
        .surface
        .map_or(Ok(InputSurface::default()), surface_named);
    let surface = try_pair!(surface);
    Ok(match expand_text(&lua, &text, surface).await {
        Ok(text) => (Some(text), None),
        Err(error) => (None, Some(error)),
    })
}

lua_table! {
    /// `@`-reference completion. Plugins register sources (popup candidates)
    /// and expanders (submit-time token replacement) keyed by prefix. The
    /// built-in `skill`, `task`, and `model` plugins provide the defaults; you
    /// can add your own kinds the same way.
    extend "makima.api" => pub(crate) fn add_completion_fns(plugin: Arc<str>, pending_sources: PendingPrefixFns, pending_expanders: PendingPrefixFns), DOCS [
        register_completion_source(plugin, pending_sources), register_expander(plugin, pending_expanders),
        expand_references,
    ]
}

/// Whether an `@` token is ready to be submitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AtTokenStatus {
    /// The token has a non-empty value and valid delimiters.
    Complete,
    /// The token is still being typed or has malformed quoting.
    Incomplete,
}

/// The status-bearing token shared by completion and submit-time parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveAtToken {
    /// Lowercase prefix, or empty for a file reference such as `@src/main.rs`.
    pub prefix: String,
    /// Decoded value, without a tagged prefix or surrounding quotes.
    pub value: String,
    /// Byte range in the source text, including `@` and any quote delimiters.
    pub range: std::ops::Range<usize>,
    pub quote: Option<char>,
    pub status: AtTokenStatus,
}

/// A complete `@` reference passed to expanders and renderers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AtToken {
    /// Lowercase prefix, or empty for a file reference such as `@src/main.rs`.
    pub prefix: String,
    /// Decoded value, without a tagged prefix or surrounding quotes.
    pub value: String,
    /// Byte range in the source text, including `@` and any quote delimiters.
    pub range: std::ops::Range<usize>,
}

impl ActiveAtToken {
    fn into_submit_token(self) -> Option<AtToken> {
        (self.status == AtTokenStatus::Complete && !self.value.is_empty()).then_some(AtToken {
            prefix: self.prefix,
            value: self.value,
            range: self.range,
        })
    }
}

struct ScannedAtToken {
    token: ActiveAtToken,
    scan_end: usize,
}

pub fn is_trailing_at_token_punctuation(c: char) -> bool {
    TRAILING_PUNCTUATION.contains(&c)
}

fn decode_quoted_value(value: &str, quote: char) -> String {
    let mut decoded = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some(next) if next == quote || next == '\\' => decoded.push(next),
                Some(next) => {
                    decoded.push('\\');
                    decoded.push(next);
                }
                None => decoded.push('\\'),
            }
        } else {
            decoded.push(c);
        }
    }
    decoded
}

fn quoted_value_end(text: &str, value_start: usize, limit: usize, quote: char) -> (usize, bool) {
    let mut escaped = false;
    for (offset, c) in text[value_start..limit].char_indices() {
        if escaped {
            escaped = false;
        } else if c == '\\' {
            escaped = true;
        } else if c == quote {
            return (value_start + offset, true);
        }
    }
    (limit, false)
}

fn raw_token_end(text: &str, start: usize, limit: usize) -> usize {
    let mut end = start;
    while end < limit {
        let c = text[end..limit].chars().next().unwrap();
        if c.is_whitespace() {
            break;
        }
        end += c.len_utf8();
    }
    end
}

/// Matches the drive prefix of an absolute Windows path.
fn is_drive_letter(text: &str, start: usize, colon: usize) -> bool {
    colon == start + 2
        && text.as_bytes()[start + 1].is_ascii_alphabetic()
        && text[colon + 1..].starts_with(&['/', '\\'][..])
}

/// Scan one token with `limit` as the exclusive visible end. Passing the full
/// text makes this the submit scanner; passing a cursor byte makes it the
/// completion scanner for the same state machine.
fn scan_at_token(text: &str, start: usize, limit: usize) -> Option<ScannedAtToken> {
    if start >= limit || !text.get(start..)?.starts_with('@') || !at_is_token_start(text, start) {
        return None;
    }

    let mut cursor = start + 1;
    let first = text[start + 1..limit].chars().next();
    let (prefix, value_start, quote) = if matches!(first, Some('\'') | Some('"')) {
        (None, cursor, first)
    } else {
        let mut colon = None;
        while cursor < limit {
            let c = text[cursor..limit].chars().next().unwrap();
            if c.is_whitespace() {
                break;
            }
            if c == ':' {
                colon = Some(cursor);
                break;
            }
            cursor += c.len_utf8();
        }
        match colon {
            Some(colon) if is_drive_letter(text, start, colon) => (None, start + 1, None),
            Some(colon) => {
                let value_start = colon + 1;
                let quote = text[value_start..limit]
                    .chars()
                    .next()
                    .filter(|c| matches!(c, '\'' | '"'));
                (Some(text[start + 1..colon].to_owned()), value_start, quote)
            }
            None => (None, start + 1, None),
        }
    };
    let prefix = prefix.unwrap_or_default().to_ascii_lowercase();

    if let Some(quote) = quote {
        let value_start = value_start + quote.len_utf8();
        let (value_end, closed) = quoted_value_end(text, value_start, limit, quote);
        let value = decode_quoted_value(&text[value_start..value_end], quote);
        if !closed {
            return Some(ScannedAtToken {
                token: ActiveAtToken {
                    prefix,
                    value,
                    range: start..limit,
                    quote: Some(quote),
                    status: AtTokenStatus::Incomplete,
                },
                scan_end: limit,
            });
        }

        let token_end = value_end + quote.len_utf8();
        let raw_end = raw_token_end(text, token_end, limit);
        let malformed = text[token_end..raw_end]
            .chars()
            .any(|c| !is_trailing_at_token_punctuation(c));
        return Some(ScannedAtToken {
            token: ActiveAtToken {
                prefix,
                value: value.clone(),
                range: start..if malformed { raw_end } else { token_end },
                quote: Some(quote),
                status: if malformed || value.is_empty() {
                    AtTokenStatus::Incomplete
                } else {
                    AtTokenStatus::Complete
                },
            },
            scan_end: raw_end,
        });
    }

    let raw_end = raw_token_end(text, value_start, limit);
    let mut token_end = raw_end;
    while token_end > value_start {
        let c = text[..token_end].chars().next_back().unwrap();
        if !is_trailing_at_token_punctuation(c) {
            break;
        }
        token_end -= c.len_utf8();
    }
    let value = text[value_start..token_end].to_owned();
    let status = if value.is_empty() {
        AtTokenStatus::Incomplete
    } else {
        AtTokenStatus::Complete
    };
    Some(ScannedAtToken {
        token: ActiveAtToken {
            prefix,
            value,
            range: start..if status == AtTokenStatus::Complete {
                token_end
            } else {
                raw_end
            },
            quote: None,
            status,
        },
        scan_end: raw_end,
    })
}

/// Return the `@` token under a byte cursor. The returned range is suitable
/// for replacing the active text, and `Incomplete` covers empty, unfinished,
/// or malformed quoted input while retaining its decoded value and delimiter.
pub fn active_at_token(text: &str, cursor_byte: usize) -> Option<ActiveAtToken> {
    if cursor_byte > text.len() || !text.is_char_boundary(cursor_byte) || cursor_byte == 0 {
        return None;
    }

    let mut i = 0;
    let mut active = None;
    while i < cursor_byte {
        let c = text[i..cursor_byte].chars().next().unwrap();
        if c == '@' && at_is_token_start(text, i) {
            let scanned = scan_at_token(text, i, cursor_byte)?;
            if scanned.scan_end >= cursor_byte {
                active = Some(scanned.token);
            }
            i = scanned.scan_end.max(i + c.len_utf8());
        } else {
            i += c.len_utf8();
        }
    }
    active
}

fn scan_at_tokens(text: &str) -> Vec<ActiveAtToken> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < text.len() {
        let c = text[i..].chars().next().unwrap();
        if c == '@' && at_is_token_start(text, i) {
            if let Some(scanned) = scan_at_token(text, i, text.len()) {
                i = scanned.scan_end.max(i + c.len_utf8());
                out.push(scanned.token);
            } else {
                i += c.len_utf8();
            }
        } else {
            i += c.len_utf8();
        }
    }
    out
}

/// Scan `text` for complete references beginning at token boundaries.
///
/// A tagged reference is `@prefix:value`; its prefix is case-insensitive and
/// its value ends at whitespace or trailing sentence punctuation. A colonless
/// reference is a file value. Quotes preserve spaces and punctuation, and only
/// an escaped matching quote or backslash is decoded. Incomplete or malformed
/// tokens are omitted and consume their protected spans, so nested `@`
/// markers are not parsed separately.
pub fn parse_at_tokens(text: &str) -> Vec<AtToken> {
    scan_at_tokens(text)
        .into_iter()
        .filter_map(ActiveAtToken::into_submit_token)
        .collect()
}

/// Look up the expander `Function` for `prefix` that applies in `surface`,
/// across all plugins. Re-registration by the same plugin replaces in place; a
/// prefix owned by two different plugins resolves nondeterministically (map
/// iteration order).
fn expander_for<'a>(
    store: &'a ExpanderStore,
    prefix: &str,
    surface: InputSurface,
) -> Option<&'a Function> {
    let expanders = store.0.values().flat_map(|m| m.get(prefix));
    expanders
        .filter(|expander| expander.surfaces.serve(surface))
        .map(|expander| &expander.f)
        .next()
}

/// Coerce a Lua `(value, err)` multi-return into the project pair shape.
fn pair_from_multivalue(mv: MultiValue) -> Pair<String> {
    let mut iter = mv.into_iter();
    let value = match iter.next() {
        Some(Value::String(s)) => Some(s.to_string_lossy()),
        Some(Value::Nil) | None => None,
        _ => None,
    };
    let err = match iter.next() {
        Some(Value::String(s)) => Some(s.to_string_lossy()),
        _ => None,
    };
    (value, err)
}

/// Rewrite `text` by dispatching each `@` reference token to the expander
/// registered for its prefix in `surface`. Recognized tokens are replaced in
/// place with the returned string; unknown prefixes, expanders that do not
/// apply in `surface` and file references (empty prefix) pass through
/// verbatim. The first expander `Err` aborts and is surfaced to the user as a
/// flash. Async because expanders may call yield-bridged FFI (e.g.
/// `makima.fs`); callers must be a Lua task scope.
pub(crate) async fn expand_text(
    lua: &Lua,
    text: &str,
    surface: InputSurface,
) -> Result<String, String> {
    let tokens = parse_at_tokens(text);
    if tokens.is_empty() {
        return Ok(text.to_string());
    }
    let mut out = String::with_capacity(text.len());
    let mut last_end = 0;
    for tok in &tokens {
        out.push_str(&text[last_end..tok.range.start]);
        // Resolve (clone) the expander before the await: the app_data borrow
        // must not outlive the call, or the task-scope TaskHandle swap below
        // cannot mutably borrow the container.
        let f: Option<Function> = lua
            .app_data_ref::<ExpanderStore>()
            .as_ref()
            .and_then(|s| expander_for(s, &tok.prefix, surface))
            .cloned();
        match f {
            Some(f) => {
                let ctx = to_lua(
                    lua,
                    &ExpanderRef {
                        value: tok.value.as_str(),
                    },
                )
                .map_err(|e| format!("expander ctx failed: {e}"))?;
                let mv: MultiValue = f.call_async(ctx).await.map_err(|e| {
                    format!("expander for '@{}:{}' failed: {e}", tok.prefix, tok.value)
                })?;
                match pair_from_multivalue(mv) {
                    (Some(replacement), None) => out.push_str(&replacement),
                    (_, Some(err)) => return Err(err),
                    (None, None) => {
                        return Err(format!(
                            "expander for '@{}:{}' returned no replacement string",
                            tok.prefix, tok.value
                        ));
                    }
                }
            }
            None => out.push_str(&text[tok.range.start..tok.range.end]),
        }
        last_end = tok.range.end;
    }
    out.push_str(&text[last_end..]);
    Ok(out)
}

/// Gather candidates from every registered source that serves `ctx.surface`,
/// passing `ctx` to each `get_items`. A source that errors is skipped with a warning rather than
/// aborting the popup. Async because sources may call yield-bridged FFI
/// (e.g. `makima.fs`); callers must be a Lua task scope.
pub(crate) async fn collect_completion_items(lua: &Lua, ctx: &CompletionCtx) -> Vec<ItemSpec> {
    // Resolve (clone) all sources up front: the app_data borrow must not
    // outlive the awaits, or the task-scope TaskHandle swap cannot mutably
    // borrow the container.
    let fns: Vec<Function> = lua
        .app_data_ref::<CompletionStore>()
        .map(|store| {
            let sources = store.0.values().flat_map(HashMap::values);
            sources
                .filter(|source| source.surfaces.serve(ctx.surface))
                .map(|source| source.f.clone())
                .collect()
        })
        .unwrap_or_default();
    if fns.is_empty() {
        return Vec::new();
    }
    let lua_ctx = match to_lua(lua, ctx) {
        Ok(value) => value,
        Err(e) => {
            tracing::warn!(error = %e, "completion ctx build failed");
            return Vec::new();
        }
    };
    let mut out = Vec::new();
    for f in fns {
        let result = match f.call_async::<Value>(lua_ctx.clone()).await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(error = %e, "completion source get_items failed");
                continue;
            }
        };
        match from_lua::<Vec<ItemSpec>>(result) {
            Ok(items) => out.extend(items),
            Err(e) => tracing::warn!(error = %e, "completion source items malformed"),
        }
    }
    out
}

/// The `ctx` a command argument completion or lifecycle hook receives.
#[derive(Serialize)]
struct CommandArgumentCtx<'a> {
    command: &'a str,
    args: &'a str,
    arg: &'a str,
    index: usize,
    mode: &'a str,
    session: u64,
    generation: u64,
    argument: Option<&'a str>,
    #[serde(rename = "type")]
    kind: Option<&'a str>,
    values: BTreeMap<&'a str, ArgumentValues>,
}

fn command_argument_ctx<'a>(
    context: &'a CommandArgumentContext,
    schema: Option<&[PositionalArgument]>,
) -> CommandArgumentCtx<'a> {
    let values = schema
        .is_some()
        .then(|| {
            context.preceding_arguments.iter().filter_map(|argument| {
                let values = if argument.variadic {
                    ArgumentValues::Many(argument.values.iter().map(ArgumentScalar::from).collect())
                } else {
                    ArgumentValues::One(argument.values.first()?.into())
                };
                Some((argument.name.as_ref(), values))
            })
        })
        .into_iter()
        .flatten()
        .collect();
    CommandArgumentCtx {
        command: &context.command,
        args: &context.args,
        arg: &context.arg,
        index: context.index,
        mode: &context.mode,
        session: context.session,
        generation: context.generation,
        argument: context.argument_name.as_deref(),
        kind: context.argument_kind.as_deref(),
        values,
    }
}

/// One entry a command argument completion returns. Malformed entries are
/// skipped rather than failing the whole list.
#[derive(Deserialize)]
#[serde(untagged)]
enum ArgumentItemEntry {
    Item {
        label: String,
        insertion: String,
        description: Option<String>,
    },
    Malformed(IgnoredAny),
}

pub(crate) async fn collect_command_argument_items(
    lua: &Lua,
    context: &CommandArgumentContext,
    callbacks: Option<&CommandCompletionCallbacks>,
) -> Vec<CommandArgumentItem> {
    let (value, schema) = if let Some(callbacks) = callbacks {
        (
            lua.registry_value::<Value>(&callbacks.completion).ok(),
            callbacks.argument_schema.clone(),
        )
    } else if let Some((value, schema)) = lua.app_data_ref::<CommandHandlerMap>().and_then(|map| {
        map.get(&context.plugin)
            .and_then(|commands| commands.get(&context.command))
            .filter(|entry| entry.generation == context.command_generation)
            .and_then(|entry| {
                let schema = entry.arguments.positional()?.to_vec().into();
                let completion = entry.argument_completions.get(context.index)?.as_ref()?;
                Some((
                    lua.registry_value::<Value>(&completion.completion).ok()?,
                    Some(schema),
                ))
            })
    }) {
        (Some(value), schema)
    } else {
        (None, None)
    };
    let Some(value) = value else {
        return Vec::new();
    };
    let items = match value {
        Value::Function(function) => {
            match to_lua(lua, &command_argument_ctx(context, schema.as_deref())) {
                Ok(ctx) => function.call_async::<Value>(ctx).await,
                Err(error) => Err(error),
            }
        }
        items => Ok(items),
    }
    .and_then(from_lua_data::<Vec<ArgumentItemEntry>>);
    let items = match items {
        Ok(items) => items,
        Err(error) => {
            tracing::warn!(plugin = %context.plugin, command = %context.command, error = %error, "command completion get_items failed");
            return Vec::new();
        }
    };
    items
        .into_iter()
        .filter_map(|item| match item {
            ArgumentItemEntry::Item {
                label,
                insertion,
                description,
            } => Some(CommandArgumentItem {
                label,
                insertion,
                description,
            }),
            ArgumentItemEntry::Malformed(_) => None,
        })
        .collect()
}

fn lifecycle_function(
    lua: &Lua,
    callbacks: Option<&CommandCompletionCallbacks>,
    commands: Option<&HashMap<Arc<str>, crate::api::util::command::CommandEntry>>,
    request: &CommandArgumentLifecycleRequest,
) -> Option<Function> {
    if let Some(callbacks) = callbacks {
        let key = match request.event {
            CommandArgumentLifecycle::Highlight => callbacks.on_highlight.as_ref(),
            CommandArgumentLifecycle::Accept => callbacks.on_accept.as_ref(),
            CommandArgumentLifecycle::Cancel => callbacks.on_cancel.as_ref(),
        }?;
        return lua.registry_value::<Function>(key).ok();
    }
    let entry = commands?
        .get(&request.context.command)
        .filter(|entry| entry.generation == request.context.command_generation)?;
    let completion = entry
        .argument_completions
        .get(request.context.index)?
        .as_ref()?;
    let key = match request.event {
        CommandArgumentLifecycle::Highlight => completion.on_highlight.as_ref(),
        CommandArgumentLifecycle::Accept => completion.on_accept.as_ref(),
        CommandArgumentLifecycle::Cancel => completion.on_cancel.as_ref(),
    }?;
    lua.registry_value::<Function>(key).ok()
}

pub(crate) async fn run_command_argument_lifecycle(
    lua: &Lua,
    request: &CommandArgumentLifecycleRequest,
) {
    let function = if let Some(callbacks) = request.callbacks.as_deref() {
        lifecycle_function(lua, Some(callbacks), None, request)
    } else {
        lua.app_data_ref::<CommandHandlerMap>().and_then(|map| {
            lifecycle_function(lua, None, map.get(&request.context.plugin), request)
        })
    };
    let Some(function) = function else { return };
    let ctx = match to_lua(
        lua,
        &command_argument_ctx(
            &request.context,
            request
                .callbacks
                .as_deref()
                .and_then(|callbacks| callbacks.argument_schema.as_deref()),
        ),
    ) {
        Ok(ctx) => ctx,
        Err(error) => {
            tracing::warn!(plugin = %request.context.plugin, command = %request.context.command, hook = ?request.event, error = %error, "command completion hook context failed");
            return;
        }
    };
    let result = if let Some(item) = &request.item {
        let item = match to_lua(lua, item) {
            Ok(item) => item,
            Err(error) => {
                tracing::warn!(plugin = %request.context.plugin, command = %request.context.command, hook = ?request.event, error = %error, "command completion hook item failed");
                return;
            }
        };
        function.call_async::<()>((ctx, item)).await
    } else {
        function.call_async::<()>(ctx).await
    };
    if let Err(error) = result {
        tracing::warn!(plugin = %request.context.plugin, command = %request.context.command, hook = ?request.event, error = %error, "command completion hook failed");
    }
}

/// Ensure the stores exist before plugins load. Idempotent.
pub(crate) fn install(lua: &Lua) {
    install_store::<CompletionStore>(lua);
    install_store::<ExpanderStore>(lua);
}

#[cfg(test)]
mod tests {
    use makima_commands::{ArgumentKind, CommandArguments};
    use mlua::Table;

    use test_case::test_case;

    use super::*;
    use crate::api::util::pair::Pair;

    const UNKNOWN_SURFACE: &str = "sidebar";
    const EVERYWHERE: &str = "model:glm";
    const PROMPT_ONLY: &str = "skill:rev";
    const TYPED: &str = "@model:glm @skill:rev";

    fn prompt_only() -> SurfaceSet {
        SurfaceSet(Some(vec![InputSurface::Prompt]))
    }

    fn lua_with_stores() -> Lua {
        let lua = Lua::new();
        install(&lua);
        lua
    }

    #[test]
    fn command_argument_values_preserve_names_after_invalid_prefixes() {
        let lua = Lua::new();
        let schema = [
            makima_commands::PositionalArgument::required(
                "count",
                makima_commands::ArgumentKind::Integer,
            ),
            makima_commands::PositionalArgument::required(
                "source",
                makima_commands::ArgumentKind::String,
            ),
            makima_commands::PositionalArgument {
                name: Arc::from("paths"),
                kind: makima_commands::ArgumentKind::String,
                optional: false,
                variadic: true,
                completion: makima_commands::CompletionPolicy::Default,
            },
        ];
        let preceding_values = makima_commands::parse_completion_prefix_arguments(
            "invalid source.txt first second target",
            &schema,
            2,
            Some(&(32..38)),
        );
        let context = CommandArgumentContext {
            command: Arc::from("/copy"),
            plugin: Arc::from("test"),
            args: "invalid source.txt first second target".into(),
            arg: "target".into(),
            index: 2,
            mode: "insert".into(),
            session: 1,
            generation: 1,
            command_generation: 1,
            argument_name: Some(Arc::from("paths")),
            argument_kind: Some("string".into()),
            preceding_arguments: preceding_values,
        };

        let ctx = to_lua(&lua, &command_argument_ctx(&context, Some(&schema))).unwrap();
        let values: Table = ctx.as_table().unwrap().get("values").unwrap();
        assert_eq!(values.get::<Value>("count").unwrap(), Value::Nil);
        assert_eq!(values.get::<String>("source").unwrap(), "source.txt");
        let paths: Table = values.get("paths").unwrap();
        assert_eq!(
            paths
                .sequence_values::<String>()
                .collect::<LuaResult<Vec<_>>>()
                .unwrap(),
            ["first", "second"]
        );
    }

    fn register_source(lua: &Lua, prefix: &str, items: &[(&str, &str, &str)]) {
        register_source_in(lua, prefix, items, SurfaceSet::default());
    }

    fn register_source_in(
        lua: &Lua,
        prefix: &str,
        items: &[(&str, &str, &str)],
        surfaces: SurfaceSet,
    ) {
        let items_lua = lua.create_table().unwrap();
        for (i, (label, kind, insertion)) in items.iter().enumerate() {
            let row = lua.create_table().unwrap();
            row.set("label", *label).unwrap();
            row.set("kind", *kind).unwrap();
            row.set("insertion", *insertion).unwrap();
            items_lua.set(i + 1, row).unwrap();
        }
        let get_items = lua
            .create_function(move |_lua, _ctx: mlua::Value| Ok(items_lua.clone()))
            .unwrap();
        lua.app_data_mut::<CompletionStore>()
            .unwrap()
            .0
            .entry(Arc::from("test"))
            .or_default()
            .insert(
                prefix.to_string(),
                PrefixFn {
                    f: get_items,
                    surfaces,
                },
            );
    }

    fn register_expander(
        lua: &Lua,
        prefix: &str,
        f: impl Fn(&str) -> Pair<String> + Send + 'static,
    ) {
        register_expander_in(lua, prefix, f, SurfaceSet::default());
    }

    fn register_expander_in(
        lua: &Lua,
        prefix: &str,
        f: impl Fn(&str) -> Pair<String> + Send + 'static,
        surfaces: SurfaceSet,
    ) {
        let lua_fn = lua
            .create_function(move |_lua, ctx: Table| {
                let value: String = ctx.get("value")?;
                Ok(f(&value))
            })
            .unwrap();
        lua.app_data_mut::<ExpanderStore>()
            .unwrap()
            .0
            .entry(Arc::from("test"))
            .or_default()
            .insert(
                prefix.to_string(),
                PrefixFn {
                    f: lua_fn,
                    surfaces,
                },
            );
    }

    #[test]
    fn at_is_token_start_basics() {
        assert!(at_is_token_start("@x", 0));
        assert!(at_is_token_start(" @x", 1));
        assert!(!at_is_token_start("a@x", 1));
    }

    #[test]
    fn parse_skips_unknown_and_mid_word_at() {
        let tokens = parse_at_tokens("foo@bar @skill:rev @nothing:x @skill:");
        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens[0].prefix, "skill");
        assert_eq!(tokens[0].value, "rev");
        assert_eq!(tokens[1].prefix, "nothing");
        assert_eq!(tokens[1].value, "x");
    }

    #[test]
    fn parse_prefix_is_case_insensitive() {
        let tokens = parse_at_tokens("@SKILL:Rev");
        assert_eq!(tokens[0].prefix, "skill");
        assert_eq!(tokens[0].value, "Rev");
    }

    #[test]
    fn parse_unquoted_value_stops_before_trailing_punctuation() {
        let tokens = parse_at_tokens(
            "@skill:pdf, @skill:pdf. @skill:pdf! @skill:pdf? @skill:pdf) @skill:pdf] @skill:pdf}",
        );
        assert_eq!(tokens.len(), 7);
        assert!(tokens.iter().all(|token| token.value == "pdf"));
        assert_eq!(tokens[0].range, 0..10);
        assert_eq!(tokens[1].range, 12..22);
    }

    #[test]
    fn parse_punctuation_inside_unquoted_value_is_preserved() {
        let tokens = parse_at_tokens("@model:zai/glm-5-v2 @skill:release/review");
        assert_eq!(tokens[0].value, "zai/glm-5-v2");
        assert_eq!(tokens[1].value, "release/review");
    }

    #[test]
    fn parse_full_width_trailing_punctuation() {
        let tokens = parse_at_tokens("@skill:pdf， @skill:pdf。 @skill:pdf！ @skill:pdf？");
        assert_eq!(tokens.len(), 4);
        assert!(tokens.iter().all(|token| token.value == "pdf"));
    }

    #[test]
    fn parse_quoted_file_reference_preserves_spaces_and_punctuation() {
        let tokens = parse_at_tokens("read @\"docs/release notes.md\". then @'next?.md'");
        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens[0].prefix, "");
        assert_eq!(tokens[0].value, "docs/release notes.md");
        assert_eq!(tokens[0].range, 5..29);
        assert_eq!(tokens[1].prefix, "");
        assert_eq!(tokens[1].value, "next?.md");
        assert_eq!(tokens[1].range, 36..47);
    }

    #[test]
    fn parse_quoted_tagged_reference_preserves_spaces_and_punctuation() {
        let tokens = parse_at_tokens("@SKILL:\"release review!\", @s:'next step?'");
        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens[0].prefix, "skill");
        assert_eq!(tokens[0].value, "release review!");
        assert_eq!(tokens[0].range, 0..24);
        assert_eq!(tokens[1].prefix, "s");
        assert_eq!(tokens[1].value, "next step?");
    }

    #[test]
    fn parse_quoted_value_decodes_only_quote_and_backslash_escapes() {
        let tokens = parse_at_tokens(r#"@skill:"release\ review" @skill:'it\'s' @skill:"a\nb""#);
        assert_eq!(tokens.len(), 3);
        assert_eq!(tokens[0].value, "release\\ review");
        assert_eq!(tokens[1].value, "it's");
        assert_eq!(tokens[2].value, "a\\nb");
    }

    #[test]
    fn scan_unfinished_quoted_value_is_incomplete_and_parse_skips_it() {
        let text = "use @skill:\"release review now";
        let tokens = scan_at_tokens(text);
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].prefix, "skill");
        assert_eq!(tokens[0].value, "release review now");
        assert_eq!(tokens[0].range, 4..text.len());
        assert_eq!(tokens[0].quote, Some('"'));
        assert_eq!(tokens[0].status, AtTokenStatus::Incomplete);
        assert!(parse_at_tokens(text).is_empty());
    }

    #[test]
    fn malformed_quoted_value_consumes_nested_at_without_submitting() {
        let text = r#"use @skill:"release @model:zai/glm-5"#;
        let tokens = scan_at_tokens(text);
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].range, 4..text.len());
        assert_eq!(tokens[0].status, AtTokenStatus::Incomplete);
        assert_eq!(tokens[0].value, "release @model:zai/glm-5");
        assert!(parse_at_tokens(text).is_empty());
    }

    #[test]
    fn malformed_closed_quote_consumes_nested_at_without_submitting() {
        let text = r#"use @skill:"release"broken@model:zai/glm-5"#;
        let tokens = scan_at_tokens(text);
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].range, 4..text.len());
        assert_eq!(tokens[0].status, AtTokenStatus::Incomplete);
        assert_eq!(tokens[0].value, "release");
        assert!(parse_at_tokens(text).is_empty());
    }

    #[test]
    fn active_at_token_uses_shared_scanner_state() {
        let text = "go @SKILL:\"release review\", now";
        let active = active_at_token(text, 26).unwrap();
        assert_eq!(active.prefix, "skill");
        assert_eq!(active.value, "release review");
        assert_eq!(active.range, 3..26);
        assert_eq!(active.quote, Some('"'));
        assert_eq!(active.status, AtTokenStatus::Complete);
    }

    #[test]
    fn active_at_token_reports_incomplete_quote_and_protects_nested_at() {
        let text = r#"go @skill:"release @model:zai/glm-5"#;
        let active = active_at_token(text, text.len()).unwrap();
        assert_eq!(active.prefix, "skill");
        assert_eq!(active.value, "release @model:zai/glm-5");
        assert_eq!(active.range, 3..text.len());
        assert_eq!(active.quote, Some('"'));
        assert_eq!(active.status, AtTokenStatus::Incomplete);
    }

    #[test]
    fn parse_empty_tagged_values_are_skipped() {
        let tokens = parse_at_tokens("@skill: @skill:\"\" @skill:' '");
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].prefix, "skill");
        assert_eq!(tokens[0].value, " ");
    }

    #[test]
    fn a_drive_path_survives_active_at_token() {
        let path = r"C:\Users\me\Temp\note";
        let text = format!("read @{path}");
        let token = active_at_token(&text, text.len()).unwrap();
        assert_eq!(token.prefix, "");
        assert_eq!(token.value, path);
    }

    #[test]
    fn a_drive_letter_is_a_file_reference_not_a_tag_prefix() {
        for text in [r"open @C:\Users\me\notes.md", "open @C:/Users/me/notes.md"] {
            let tokens = parse_at_tokens(text);
            assert_eq!(tokens.len(), 1, "{text}");
            assert_eq!(tokens[0].prefix, "", "{text}");
            assert!(tokens[0].value.starts_with("C:"), "{text}");
        }
    }

    #[test]
    fn parse_punctuation_only_unprefixed_value_is_incomplete() {
        let text = "@...";
        let token = active_at_token(text, text.len()).unwrap();
        assert_eq!(token.prefix, "");
        assert_eq!(token.value, "");
        assert_eq!(token.range, 0..text.len());
        assert_eq!(token.quote, None);
        assert_eq!(token.status, AtTokenStatus::Incomplete);
        assert!(parse_at_tokens(text).is_empty());
    }

    #[test]
    fn parse_file_reference_has_empty_prefix() {
        let tokens = parse_at_tokens("read @src/main.rs and @/abs/path ok");
        assert_eq!(tokens.len(), 2);
        assert_eq!(tokens[0].prefix, "");
        assert_eq!(tokens[0].value, "src/main.rs");
        assert_eq!(tokens[0].range, 5..17);
        assert_eq!(tokens[1].prefix, "");
        assert_eq!(tokens[1].value, "/abs/path");
    }

    #[test]
    fn expand_in_place_replacement() {
        let lua = lua_with_stores();
        register_expander(&lua, "subagent", |v| {
            (Some(format!("<subagent:{v}>")), None)
        });
        register_expander(&lua, "a", |v| (Some(format!("<subagent:{v}>")), None));
        assert_eq!(
            smol::block_on(expand_text(
                &lua,
                "@subagent:research do x",
                InputSurface::Prompt
            ))
            .unwrap(),
            "<subagent:research> do x"
        );
        assert_eq!(
            smol::block_on(expand_text(&lua, "@a:general run", InputSurface::Prompt)).unwrap(),
            "<subagent:general> run"
        );
    }

    #[test]
    fn expand_quoted_value_decodes_before_dispatch() {
        let lua = lua_with_stores();
        register_expander(&lua, "skill", |v| (Some(format!("<{v}>")), None));
        assert_eq!(
            smol::block_on(expand_text(
                &lua,
                r#"use @skill:"release review" now"#,
                InputSurface::Prompt
            ))
            .unwrap(),
            "use <release review> now"
        );
        assert_eq!(
            smol::block_on(expand_text(
                &lua,
                r#"use @skill:"release\"review" now"#,
                InputSurface::Prompt
            ))
            .unwrap(),
            "use <release\"review> now"
        );
    }

    #[test]
    fn expand_unknown_prefix_passes_through() {
        let lua = lua_with_stores();
        register_expander(&lua, "skill", |v| (Some(format!("<skill:{v}>")), None));
        assert_eq!(
            smol::block_on(expand_text(
                &lua,
                "foo@bar @nothing:whatever fix it",
                InputSurface::Prompt
            ))
            .unwrap(),
            "foo@bar @nothing:whatever fix it"
        );
    }

    #[test]
    fn expand_file_reference_passes_through() {
        let lua = lua_with_stores();
        register_expander(&lua, "skill", |v| (Some(format!("<skill:{v}>")), None));
        assert_eq!(
            smol::block_on(expand_text(
                &lua,
                "@src/main.rs @skill:rev",
                InputSurface::Prompt
            ))
            .unwrap(),
            "@src/main.rs <skill:rev>"
        );
        assert_eq!(
            smol::block_on(expand_text(
                &lua,
                r#"@"docs/release notes.md"."#,
                InputSurface::Prompt
            ))
            .unwrap(),
            r#"@"docs/release notes.md"."#
        );
    }

    #[test]
    fn expand_err_propagates() {
        let lua = lua_with_stores();
        register_expander(&lua, "skill", |_| (None, Some("unknown skill".to_string())));
        assert_eq!(
            smol::block_on(expand_text(&lua, "@skill:nope do x", InputSurface::Prompt)),
            Err("unknown skill".to_string())
        );
    }

    #[test]
    fn expand_no_tokens_returns_text_unchanged() {
        let lua = lua_with_stores();
        assert_eq!(
            smol::block_on(expand_text(
                &lua,
                "just a plain prompt",
                InputSurface::Prompt
            ))
            .unwrap(),
            "just a plain prompt"
        );
    }

    #[test]
    fn collect_gathers_from_sources() {
        let lua = lua_with_stores();
        register_source(&lua, "skill", &[("skill:rev", "skill", "@skill:rev")]);
        register_source(
            &lua,
            "subagent",
            &[("subagent:research", "subagent", "@subagent:research ")],
        );
        let items = smol::block_on(collect_completion_items(
            &lua,
            &CompletionCtx {
                mode: "build".into(),
                models: vec![],
                surface: InputSurface::Prompt,
            },
        ));
        let labels: Vec<&str> = items.iter().map(|i| i.label.as_str()).collect();
        assert!(labels.contains(&"skill:rev"));
        assert!(labels.contains(&"subagent:research"));
    }

    #[test]
    fn command_argument_completion_receives_raw_args_context() {
        let lua = lua_with_stores();
        let observed = Arc::new(std::sync::Mutex::new(None));
        let observed_ctx = Arc::clone(&observed);
        let completion = lua
            .create_function(move |lua, ctx: Table| {
                *observed_ctx.lock().unwrap() = Some((
                    ctx.get::<String>("command")?,
                    ctx.get::<String>("args")?,
                    ctx.get::<String>("arg")?,
                    ctx.get::<usize>("index")?,
                    ctx.get::<String>("mode")?,
                ));
                lua.create_table()
            })
            .unwrap();
        let key = lua.create_registry_value(completion).unwrap();
        lua.set_app_data(crate::api::util::command::CommandHandlerMap::from([(
            Arc::from("test"),
            HashMap::from([(
                Arc::from("/deploy"),
                crate::api::util::command::CommandEntry {
                    generation: 0,
                    handler: lua
                        .create_registry_value(lua.create_function(|_, ()| Ok(())).unwrap())
                        .unwrap(),
                    description: Arc::from("deploy"),
                    arguments: CommandArguments::Positional(Arc::from([
                        PositionalArgument::required("environment", ArgumentKind::String),
                    ])),
                    tui_only: false,
                    images: false,
                    background: false,
                    wakes_agent: false,
                    argument_completions: vec![Some(
                        crate::api::util::command::ArgumentCompletion {
                            completion: key,
                            on_highlight: None,
                            on_accept: None,
                            on_cancel: None,
                            navigation: None,
                        },
                    )],
                },
            )]),
        )]));

        let items = smol::block_on(collect_command_argument_items(
            &lua,
            &CommandArgumentContext {
                command: Arc::from("/deploy"),
                plugin: Arc::from("test"),
                args: " staging ".into(),
                arg: "staging".into(),
                index: 0,
                mode: "build".into(),
                session: 7,
                generation: 9,
                command_generation: 0,
                argument_name: None,
                argument_kind: None,
                preceding_arguments: Arc::from([]),
            },
            None,
        ));

        assert!(items.is_empty());
        assert_eq!(
            observed.lock().unwrap().as_ref(),
            Some(&(
                "/deploy".to_string(),
                " staging ".to_string(),
                "staging".to_string(),
                0,
                "build".to_string(),
            ))
        );
    }

    #[test]
    fn clear_plugin_drops_registrations() {
        let lua = lua_with_stores();
        register_source(&lua, "skill", &[("skill:rev", "skill", "@skill:rev")]);
        register_expander(&lua, "skill", |v| (Some(format!("<skill:{v}>")), None));
        assert!(
            !smol::block_on(collect_completion_items(&lua, &CompletionCtx::default())).is_empty()
        );
        crate::api::registry::unload_plugin(&lua, "test");
        assert!(
            smol::block_on(collect_completion_items(&lua, &CompletionCtx::default())).is_empty()
        );
        assert_eq!(
            smol::block_on(expand_text(&lua, "@skill:rev x", InputSurface::Prompt)).unwrap(),
            "@skill:rev x"
        );
    }

    #[test_case(InputSurface::Prompt, &[EVERYWHERE, PROMPT_ONLY]; "prompt")]
    #[test_case(InputSurface::Question, &[EVERYWHERE]; "question")]
    fn sources_are_asked_only_where_they_serve(surface: InputSurface, expected: &[&str]) {
        let lua = lua_with_stores();
        register_source(&lua, "model", &[(EVERYWHERE, "model", "@model:glm")]);
        register_source_in(
            &lua,
            "skill",
            &[(PROMPT_ONLY, "skill", "@skill:rev")],
            prompt_only(),
        );
        let ctx = CompletionCtx {
            surface,
            ..CompletionCtx::default()
        };
        let items = smol::block_on(collect_completion_items(&lua, &ctx));
        let mut labels: Vec<&str> = items.iter().map(|item| item.label.as_str()).collect();
        labels.sort_unstable();
        assert_eq!(labels, expected);
    }

    #[test_case(InputSurface::Prompt, "<model:glm> <skill:rev>"; "prompt")]
    #[test_case(InputSurface::Question, "<model:glm> @skill:rev"; "question")]
    fn expanders_apply_only_where_they_serve(surface: InputSurface, expected: &str) {
        let lua = lua_with_stores();
        register_expander(&lua, "model", |v| (Some(format!("<model:{v}>")), None));
        register_expander_in(
            &lua,
            "skill",
            |v| (Some(format!("<skill:{v}>")), None),
            prompt_only(),
        );
        assert_eq!(
            smol::block_on(expand_text(&lua, TYPED, surface)).unwrap(),
            expected
        );
    }

    #[test]
    fn an_unknown_surface_names_the_known_ones() {
        let error = SurfaceSet::named(Some(vec![UNKNOWN_SURFACE.to_owned()])).unwrap_err();
        assert!(error.contains(UNKNOWN_SURFACE), "{error}");
        assert!(
            error.contains("prompt") && error.contains("question"),
            "{error}"
        );
    }

    #[test]
    fn no_surfaces_serve_every_surface() {
        let surfaces = SurfaceSet::named(None).unwrap();
        assert!(surfaces.serve(InputSurface::Prompt) && surfaces.serve(InputSurface::Question));
    }
}
