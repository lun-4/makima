//! `makima.ui.bar`: plugins describe status bar items as data, and the
//! frontend lays them out, truncates them, animates them and reports clicks.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fmt;
use std::mem;
use std::sync::Arc;

use arc_swap::ArcSwap;
use makima_agent::{AgentId, SpanStyle};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{FromLua, Function, Lua, RegistryKey, Result as LuaResult, Value as LuaValue};
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};

use super::buf::LuaStyle;
use super::toast::registering_copy;
use crate::api::agent::LuaAgentRef;
use crate::api::registry::{PluginRegistry, release_keys};
use crate::api::timer::require_trusted_bar_authority;
use crate::api::util::lua_serde::{
    error_text, from_lua, from_lua_data, reject_unknown_callbacks, table_expected,
};
use crate::api::util::pair::{Pair, err_pair, try_pair};

pub(crate) const ON_CLICK_TYPE_ERR: &str = "on_click: expected a function";
pub(crate) const AGENT_SCOPE_ERR: &str =
    "scope.agent: expected an AgentRef, from agent:ref() or makima.agent.root(ctx)";
pub(crate) const AGENT_SCOPE_KEYS_ERR: &str = "scope: an agent scope takes only `agent`";
const DYNAMIC_SPAN_ERR: &str =
    "a span table needs exactly one of `spinner = true`, `countdown_to` or `elapsed_since`";
const CONTENT_EXPECTED: &str = "a string or a list of spans";
const SPAN_EXPECTED: &str =
    "a span {text, style?} or {spinner = true | countdown_to = ms | elapsed_since = ms, style?}";
const SCOPE_PREFIX: &str = "scope";
const STORE_MISSING: &str = "bar store unavailable";
const ITEM_TYPE: &str = "bar item";
const BATCH_TYPE: &str = "bar batch";
const ON_CLICK_KEY: &str = "on_click";
const SCOPE_KEY: &str = "scope";
const AGENT_KEY: &str = "agent";
const CALLBACK_KEYS: [&str; 1] = [ON_CLICK_KEY];

/// The bar an item sits in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BarRow {
    Top,
    Bottom,
}

/// The end of the bar an item grows from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BarSide {
    Left,
    Right,
}

/// Which end of an item's text survives when it has to shrink: `Start`
/// cuts the start and keeps the tail, `End` cuts the end and keeps the head.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BarTruncate {
    Start,
    End,
}

/// Where an item shows: everywhere, only while a session is focused, or
/// only while an agent's chat is the one on screen.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum BarScope {
    #[default]
    Global,
    Session(String),
    Agent(AgentId),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BarSpanKind {
    Text(String),
    /// One cell of the frontend's spinner.
    Spinner,
    /// Whole seconds left until this unix time in milliseconds.
    CountdownTo(u64),
    /// Time passed since this unix time in milliseconds.
    ElapsedSince(u64),
}

/// One piece of an item's content. A span without its own style already
/// carries the item's default.
#[derive(Clone, Debug, PartialEq)]
pub struct BarSpan {
    pub kind: BarSpanKind,
    pub style: SpanStyle,
}

/// What a plugin asked a bar item to be.
#[derive(Clone, Debug, PartialEq)]
pub struct BarItem {
    pub bar: BarRow,
    pub side: BarSide,
    pub order: i64,
    pub content: Vec<BarSpan>,
    /// Higher keeps its room longer when the bar is too narrow.
    pub priority: i64,
    /// `None` shows the item whole or not at all.
    pub truncate: Option<BarTruncate>,
    pub min_width: u16,
    pub pinned: bool,
    pub scope: BarScope,
    /// Hidden while the host waits for plugins to catch up with a provider
    /// change.
    pub provider_scoped: bool,
}

/// One live item. `handle` stays the same for as long as the plugin keeps
/// the item, and names it in clicks.
#[derive(Clone, Debug, PartialEq)]
pub struct BarEntry {
    pub handle: u32,
    pub plugin: Arc<str>,
    pub id: String,
    pub clickable: bool,
    pub item: BarItem,
}

/// Every live item, ordered by plugin and then id.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BarSnapshot {
    pub items: Vec<Arc<BarEntry>>,
    pub generation: u64,
}

/// The frontend's end of the bar items.
#[derive(Clone)]
pub struct BarReader(Arc<ArcSwap<BarSnapshot>>);

impl BarReader {
    pub fn empty() -> Self {
        BarWriter::new().1
    }

    /// Full `Arc` rather than a `Guard`, so the frontend can keep the last
    /// snapshot and notice a publish by identity.
    pub fn load_full(&self) -> Arc<BarSnapshot> {
        self.0.load_full()
    }
}

/// Publishing end of the bar items, owned by the Lua thread.
pub(crate) struct BarWriter(Arc<ArcSwap<BarSnapshot>>);

impl BarWriter {
    pub(crate) fn new() -> (Self, BarReader) {
        let snapshot = Arc::new(ArcSwap::from_pointee(BarSnapshot::default()));
        (Self(Arc::clone(&snapshot)), BarReader(snapshot))
    }

    fn generation(&self) -> u64 {
        self.0.load().generation
    }

    pub(crate) fn publish(&self, items: Vec<Arc<BarEntry>>) {
        let generation = self.generation() + 1;
        self.0.store(Arc::new(BarSnapshot { items, generation }));
    }
}

/// `generation` is the load generation of the plugin copy that last set
/// the item, so a reload can drop what the old copy left behind.
struct StoredItem {
    generation: Option<u64>,
    on_click: Option<RegistryKey>,
    entry: Arc<BarEntry>,
}

/// A change to one item: its new content and click callback, or `None` to
/// remove it.
type Change<T> = (String, Option<(BarItem, Option<T>)>);

/// Every live item by owner and id. Each mutation that changes something
/// publishes once before it returns, and hands back the click callbacks
/// nobody needs any more.
pub(crate) struct BarStore {
    next_handle: u32,
    items: BTreeMap<(Arc<str>, String), StoredItem>,
    writer: BarWriter,
}

impl BarStore {
    pub(crate) fn new(writer: BarWriter) -> Self {
        Self {
            next_handle: 0,
            items: BTreeMap::new(),
            writer,
        }
    }

    fn publish(&self) {
        self.writer.publish(
            self.items
                .values()
                .map(|stored| Arc::clone(&stored.entry))
                .collect(),
        );
    }

    fn apply(
        &mut self,
        plugin: &Arc<str>,
        generation: Option<u64>,
        changes: Vec<Change<RegistryKey>>,
    ) -> Vec<RegistryKey> {
        let mut released = Vec::new();
        let mut changed = false;
        for (id, change) in changes {
            let key = (Arc::clone(plugin), id);
            let Some((item, on_click)) = change else {
                if let Some(stored) = self.items.remove(&key) {
                    released.extend(stored.on_click);
                    changed = true;
                }
                continue;
            };
            let clickable = on_click.is_some();
            let entry = |handle, id: &String| BarEntry {
                handle,
                plugin: Arc::clone(plugin),
                id: id.clone(),
                clickable,
                item,
            };
            match self.items.entry(key) {
                Entry::Occupied(mut slot) => {
                    let entry = entry(slot.get().entry.handle, &slot.key().1);
                    let stored = slot.get_mut();
                    stored.generation = generation;
                    released.extend(mem::replace(&mut stored.on_click, on_click));
                    if *stored.entry != entry {
                        stored.entry = Arc::new(entry);
                        changed = true;
                    }
                }
                Entry::Vacant(slot) => {
                    self.next_handle += 1;
                    let entry = Arc::new(entry(self.next_handle, &slot.key().1));
                    slot.insert(StoredItem {
                        generation,
                        on_click,
                        entry,
                    });
                    changed = true;
                }
            }
        }
        if changed {
            self.publish();
        }
        released
    }

    fn remove_where(&mut self, doomed: impl Fn(&StoredItem) -> bool) -> Vec<RegistryKey> {
        let removed: Vec<StoredItem> = self
            .items
            .extract_if(.., |_, stored| doomed(stored))
            .map(|(_, stored)| stored)
            .collect();
        if !removed.is_empty() {
            self.publish();
        }
        removed
            .into_iter()
            .filter_map(|stored| stored.on_click)
            .collect()
    }
}

impl PluginRegistry for BarStore {
    type Released = Vec<RegistryKey>;

    fn clear_plugin(&mut self, plugin: &str) -> Vec<RegistryKey> {
        self.remove_where(|stored| stored.entry.plugin.as_ref() == plugin)
    }

    fn settle(lua: &Lua, keys: Vec<RegistryKey>) {
        release_keys(lua, keys);
    }
}

fn with_store<T>(lua: &Lua, f: impl FnOnce(&mut BarStore) -> T) -> LuaResult<T> {
    let mut store = lua
        .app_data_mut::<BarStore>()
        .ok_or_else(|| mlua::Error::runtime(STORE_MISSING))?;
    Ok(f(&mut store))
}

/// The generation of the last published snapshot.
pub(crate) fn generation(lua: &Lua) -> u64 {
    lua.app_data_ref::<BarStore>()
        .map(|store| store.writer.generation())
        .unwrap_or_default()
}

/// Drops the items scoped to {agent}, which can never show again.
pub(crate) fn drop_agent(lua: &Lua, agent: AgentId) {
    let keys = lua
        .app_data_mut::<BarStore>()
        .map(|mut store| {
            store.remove_where(|stored| stored.entry.item.scope == BarScope::Agent(agent))
        })
        .unwrap_or_default();
    release_keys(lua, keys);
}

/// Drops the items of {plugin} that a copy older than the one committing at
/// {generation} set, so a reload keeps only what the new copy shows.
pub(crate) fn retire_older_copies(lua: &Lua, plugin: &str, generation: u64) {
    let keys = lua
        .app_data_mut::<BarStore>()
        .map(|mut store| {
            store.remove_where(|stored| {
                stored.entry.plugin.as_ref() == plugin && stored.generation != Some(generation)
            })
        })
        .unwrap_or_default();
    release_keys(lua, keys);
}

/// The handle of {plugin}'s item {id}, while it shows.
pub(crate) fn handle_of(lua: &Lua, plugin: &Arc<str>, id: &str) -> Option<u32> {
    let store = lua.app_data_ref::<BarStore>()?;
    Some(
        store
            .items
            .get(&(Arc::clone(plugin), id.to_owned()))?
            .entry
            .handle,
    )
}

/// The `on_click` of the item with {handle}.
pub(crate) fn click_callback(lua: &Lua, handle: u32) -> Option<Function> {
    let store = lua.app_data_ref::<BarStore>()?;
    let key = store
        .items
        .values()
        .find(|stored| stored.entry.handle == handle)?
        .on_click
        .as_ref()?;
    lua.registry_value(key).ok()
}

/// `content`: a plain string, or a list of spans.
struct BarContent(Vec<BarSpan>);

impl<'de> Deserialize<'de> for BarContent {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(ContentVisitor).map(Self)
    }
}

struct ContentVisitor;

impl<'de> Visitor<'de> for ContentVisitor {
    type Value = Vec<BarSpan>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(CONTENT_EXPECTED)
    }

    fn visit_str<E>(self, text: &str) -> Result<Vec<BarSpan>, E> {
        Ok(vec![BarSpan {
            kind: BarSpanKind::Text(text.to_owned()),
            style: SpanStyle::Default,
        }])
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<BarSpan>, A::Error> {
        let mut spans = Vec::with_capacity(seq.size_hint().unwrap_or_default());
        while let Some(RawSpan(span)) = seq.next_element()? {
            spans.push(span);
        }
        Ok(spans)
    }

    /// mlua reads an empty table as a map.
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Vec<BarSpan>, A::Error> {
        if map.next_key::<IgnoredAny>()?.is_some() {
            return Err(de::Error::invalid_type(de::Unexpected::Map, &self));
        }
        Ok(Vec::new())
    }
}

/// A span as Lua writes it. Its style stays `Default` when absent, so the
/// item's style can fill it in.
struct RawSpan(BarSpan);

impl<'de> Deserialize<'de> for RawSpan {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(SpanVisitor).map(Self)
    }
}

struct SpanVisitor;

impl<'de> Visitor<'de> for SpanVisitor {
    type Value = BarSpan;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(SPAN_EXPECTED)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<BarSpan, A::Error> {
        let text = seq
            .next_element()?
            .ok_or_else(|| de::Error::invalid_length(0, &self))?;
        let style = seq.next_element::<Option<LuaStyle>>()?.flatten();
        Ok(BarSpan {
            kind: BarSpanKind::Text(text),
            style: style.map_or(SpanStyle::Default, |LuaStyle(style)| style),
        })
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<BarSpan, A::Error> {
        let span = DynamicSpan::deserialize(MapAccessDeserializer::new(map))?;
        let kind = match (span.spinner, span.countdown_to, span.elapsed_since) {
            (true, None, None) => BarSpanKind::Spinner,
            (false, Some(unix_ms), None) => BarSpanKind::CountdownTo(unix_ms),
            (false, None, Some(unix_ms)) => BarSpanKind::ElapsedSince(unix_ms),
            _ => return Err(de::Error::custom(DYNAMIC_SPAN_ERR)),
        };
        Ok(BarSpan {
            kind,
            style: span
                .style
                .map_or(SpanStyle::Default, |LuaStyle(style)| style),
        })
    }
}

/// `{spinner = true | countdown_to = ms | elapsed_since = ms, style?}`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DynamicSpan {
    #[serde(default)]
    spinner: bool,
    countdown_to: Option<u64>,
    elapsed_since: Option<u64>,
    style: Option<LuaStyle>,
}

/// The data fields of an item; `on_click` and `scope` are read by hand,
/// since they can hold a function or an `AgentRef`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BarItemFields {
    bar: BarRow,
    side: BarSide,
    order: i64,
    content: BarContent,
    style: Option<LuaStyle>,
    #[serde(default)]
    priority: i64,
    truncate: Option<BarTruncate>,
    #[serde(default)]
    min_width: u16,
    #[serde(default)]
    pinned: bool,
    #[serde(rename = "scope")]
    _scope: Option<IgnoredAny>,
    #[serde(default)]
    provider_scoped: bool,
}

impl BarItemFields {
    fn into_item(self, scope: BarScope) -> BarItem {
        let BarContent(mut content) = self.content;
        if let Some(LuaStyle(style)) = self.style {
            for span in &mut content {
                if span.style == SpanStyle::Default {
                    span.style = style.clone();
                }
            }
        }
        BarItem {
            bar: self.bar,
            side: self.side,
            order: self.order,
            content,
            priority: self.priority,
            truncate: self.truncate,
            min_width: self.min_width,
            pinned: self.pinned,
            scope,
            provider_scoped: self.provider_scoped,
        }
    }
}

/// `"global"`, `{ session = id }` or `{ agent = AgentRef }`.
struct BarScopeInput(BarScope);

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum ScopeData {
    Global,
    Session(String),
}

impl FromLua for BarScopeInput {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        if let LuaValue::Table(scope) = &value
            && scope.contains_key(AGENT_KEY)?
        {
            if scope.pairs::<LuaValue, LuaValue>().count() != 1 {
                return Err(mlua::Error::runtime(AGENT_SCOPE_KEYS_ERR));
            }
            let LuaValue::UserData(agent) = scope.get::<LuaValue>(AGENT_KEY)? else {
                return Err(mlua::Error::runtime(AGENT_SCOPE_ERR));
            };
            let agent = agent
                .borrow::<LuaAgentRef>()
                .map_err(|_| mlua::Error::runtime(AGENT_SCOPE_ERR))?;
            return Ok(Self(BarScope::Agent(agent.agent_id())));
        }
        let scope = match value {
            LuaValue::Nil => BarScope::Global,
            value => match from_lua(value) {
                Ok(ScopeData::Global) => BarScope::Global,
                Ok(ScopeData::Session(session)) => BarScope::Session(session),
                Err(error) => {
                    return Err(mlua::Error::runtime(format!(
                        "{SCOPE_PREFIX}: {}",
                        error_text(&error)
                    )));
                }
            },
        };
        Ok(Self(scope))
    }
}

/// An item as Lua writes it.
struct BarItemInput {
    item: BarItem,
    on_click: Option<Function>,
}

impl FromLua for BarItemInput {
    fn from_lua(value: LuaValue, lua: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(item) = &value else {
            return Err(table_expected(&value, ITEM_TYPE));
        };
        let on_click = match item.get::<LuaValue>(ON_CLICK_KEY)? {
            LuaValue::Nil => None,
            LuaValue::Function(on_click) => Some(on_click),
            _ => return Err(mlua::Error::runtime(ON_CLICK_TYPE_ERR)),
        };
        let BarScopeInput(scope) = BarScopeInput::from_lua(item.get::<LuaValue>(SCOPE_KEY)?, lua)?;
        reject_unknown_callbacks(item.pairs(), &CALLBACK_KEYS)?;
        let fields: BarItemFields = from_lua_data(value)?;
        Ok(Self {
            item: fields.into_item(scope),
            on_click,
        })
    }
}

/// `{ [id] = item | false }`. Each item decodes on its own, so `update` can
/// name the one that failed instead of raising.
struct BarBatch(Vec<(String, Result<Option<BarItemInput>, String>)>);

impl FromLua for BarBatch {
    fn from_lua(value: LuaValue, lua: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(batch) = &value else {
            return Err(table_expected(&value, BATCH_TYPE));
        };
        let mut changes = Vec::new();
        for pair in batch.pairs::<String, LuaValue>() {
            let (id, item) = pair?;
            let change = match item {
                LuaValue::Boolean(false) => Ok(None),
                item => BarItemInput::from_lua(item, lua)
                    .map(Some)
                    .map_err(|error| error_text(&error)),
            };
            changes.push((id, change));
        }
        changes.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        Ok(Self(changes))
    }
}

fn apply(lua: &Lua, plugin: &Arc<str>, changes: Vec<Change<Function>>) -> LuaResult<Pair<bool>> {
    let mut registered = Vec::with_capacity(changes.len());
    for (id, change) in changes {
        let change = match change {
            Some((item, on_click)) => Some((
                item,
                on_click
                    .map(|on_click| lua.create_registry_value(on_click))
                    .transpose()?,
            )),
            None => None,
        };
        registered.push((id, change));
    }
    let generation = registering_copy(lua, plugin);
    let released = with_store(lua, |store| store.apply(plugin, generation, registered))?;
    release_keys(lua, released);
    Ok((Some(true), None))
}

/// Show an item in a status bar, or replace the one your plugin already
/// shows under {id}. You describe it as data. The frontend places it,
/// shrinks or hides it when the bar is too narrow, animates its spinner
/// and timers, and runs `on_click` when the user clicks it. Items belong to
/// your plugin: another plugin can use the same id, unloading your plugin
/// removes yours, and a reload keeps only the ones the new copy sets.
///
/// Delegated tool handlers cannot show items. An item scoped to an agent
/// goes away when that agent closes.
///
/// @param id string Your name for the item.
/// @param item table Item fields:
///   - bar (string): "top" or "bottom".
///   - side (string): "left" or "right".
///   - order (integer): where it sits among the items on its side, which run left to right in ascending order.
///   - content (string|table): plain text, or a list of spans. A span is `{text, style?}`, `{spinner = true, style?}`, `{countdown_to = unix_ms, style?}` (seconds left) or `{elapsed_since = unix_ms, style?}` (time passed). A style is a theme name or a `#rrggbb` color.
///   - style (string?): the style of spans that name none.
///   - priority (integer): higher keeps its room longer when the bar is narrow. Default 0.
///   - truncate (string?): "start" keeps the tail, "end" keeps the head. Absent shows the item whole or not at all.
///   - min_width (integer): the narrowest a truncated item gets before it hides. Default 0.
///   - pinned (boolean): a top item that moves to the bottom bar when the top bar has no room. Default false.
///   - scope (string|table): "global" (default) shows it everywhere, `{ session = id }` only while that session is focused, `{ agent = AgentRef }` only while that agent's chat is on screen.
///   - provider_scoped (boolean): hide it after a provider change until the usage callbacks have run. Default false.
///   - on_click (function?): called when the user clicks the item.
/// Any other key is an error.
/// @return (boolean|nil, string|nil) true, or nil and an error that names the bad field.
/// @example
/// makima.ui.bar.set("build", {
///   bar = "bottom",
///   side = "right",
///   order = 10,
///   content = { { spinner = true, style = "accent" }, { " building" } },
///   on_click = function()
///     makima.notify("still building")
///   end,
/// })
#[lua_fn]
fn set(lua: &Lua, #[ctx] plugin: Arc<str>, id: String, item: LuaValue) -> LuaResult<Pair<bool>> {
    try_pair!(require_trusted_bar_authority(lua));
    let BarItemInput { item, on_click } =
        try_pair!(BarItemInput::from_lua(item, lua).map_err(|error| error_text(&error)));
    apply(lua, &plugin, vec![(id, Some((item, on_click)))])
}

/// Set or clear several of your items at once. The bar changes once, so
/// the user never sees half of the batch. If any item is invalid, nothing
/// changes and the error names that item.
///
/// @param batch table `{ [id] = item | false }`: an item as `set` takes it, or false to clear that id.
/// @return (boolean|nil, string|nil) true, or nil and an error.
/// @example
/// makima.ui.bar.update({
///   model = { bar = "bottom", side = "left", order = 1, content = "opus" },
///   retry = false,
/// })
#[lua_fn]
fn update(lua: &Lua, #[ctx] plugin: Arc<str>, batch: BarBatch) -> LuaResult<Pair<bool>> {
    try_pair!(require_trusted_bar_authority(lua));
    let mut changes = Vec::with_capacity(batch.0.len());
    for (id, input) in batch.0 {
        match input {
            Ok(input) => changes.push((id, input.map(|input| (input.item, input.on_click)))),
            Err(error) => return Ok(err_pair(format!("{id}: {error}"))),
        }
    }
    apply(lua, &plugin, changes)
}

/// Remove one of your items, or all of them when you pass no id.
///
/// @param id string? The item to remove.
/// @return (boolean|nil, string|nil) true, or nil and an error.
/// @example
/// makima.ui.bar.clear("build")
#[lua_fn]
fn clear(lua: &Lua, #[ctx] plugin: Arc<str>, id: Option<String>) -> LuaResult<Pair<bool>> {
    try_pair!(require_trusted_bar_authority(lua));
    let released = with_store(lua, |store| match id {
        Some(id) => store.apply(&plugin, None, vec![(id, None)]),
        None => store.clear_plugin(&plugin),
    })?;
    release_keys(lua, released);
    Ok((Some(true), None))
}

lua_table! {
    /// Status bar items. A plugin describes each item as data, and the
    /// frontend lays the bars out.
    ///
    /// ```lua
    /// makima.ui.bar.set("hello", { bar = "bottom", side = "left", order = 5, content = "hi" })
    /// makima.ui.bar.clear("hello")
    /// ```
    "makima.ui.bar" => pub(crate) fn create_bar_table(plugin: Arc<str>),
    DOCS [set(plugin), update(plugin), clear(plugin)]
}

#[cfg(test)]
mod tests;
