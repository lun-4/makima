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
use crate::runtime::committed_plugin_generation;

pub(crate) const ON_CLICK_TYPE_ERR: &str = "on_click: expected a function";
pub(crate) const AGENT_SCOPE_ERR: &str =
    "scope.agent: expected an AgentRef, from agent:ref() or makima.agent.root(ctx)";
pub(crate) const AGENT_SCOPE_KEYS_ERR: &str = "scope: an agent scope takes only `agent`";
const SPAN_KIND_ERR: &str =
    "a span table needs exactly one of `text`, `spinner = true`, `countdown_to` or `elapsed_since`";
const CONTENT_EXPECTED: &str = "a string or a list of spans";
const SPAN_EXPECTED: &str = "a span {text, style?} or {text = string | spinner = true | countdown_to = ms | elapsed_since = ms, style?, bold?, dim?, id?}";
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
    pub bold: bool,
    pub dim: bool,
    /// Makes the span a click target of its own, which `on_click` gets by
    /// this name.
    pub id: Option<String>,
}

/// What a plugin asked a bar item to be.
#[derive(Clone, Debug, PartialEq)]
pub struct BarItem {
    pub bar: BarRow,
    pub side: BarSide,
    pub order: i64,
    pub content: Vec<BarSpan>,
    /// What to show instead when `content` is too wide, in order of
    /// preference.
    pub shorter: Vec<Vec<BarSpan>>,
    /// Higher keeps its room longer when the bar is too narrow.
    pub priority: i64,
    /// When the item shrinks, if not at its `priority`.
    pub shrink_priority: Option<i64>,
    /// `None` shows the item whole or not at all.
    pub truncate: Option<BarTruncate>,
    pub min_width: u16,
    pub pinned: bool,
    /// Keeps its clicks while the task switcher is open.
    pub over_tasks: bool,
    pub scope: BarScope,
    /// Hidden while the host waits for plugins to catch up with a provider
    /// change.
    pub provider_scoped: bool,
}

impl BarItem {
    /// The span at {index}, counting through `content` and then each of the
    /// `shorter` contents.
    pub fn span(&self, index: usize) -> Option<&BarSpan> {
        self.content
            .iter()
            .chain(self.shorter.iter().flatten())
            .nth(index)
    }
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

/// An item's owner and id.
type ItemKey = (Arc<str>, String);

/// Every live item by owner and id. Each mutation that changes something
/// publishes once before it returns, and hands back the click callbacks
/// nobody needs any more.
///
/// While a copy of a plugin loads, the items of the live copy it replaces or
/// removes wait in `displaced`: a failed load puts them back, a committed
/// one releases them.
pub(crate) struct BarStore {
    next_handle: u32,
    items: BTreeMap<ItemKey, StoredItem>,
    /// The load generation of each plugin copy that is loading.
    loading: BTreeMap<Arc<str>, u64>,
    displaced: BTreeMap<ItemKey, StoredItem>,
    writer: BarWriter,
}

/// The click key of {stored}, which leaves the store, unless a loading copy
/// at {loading} replaces an item of another copy: then {stored} waits in
/// {displaced} for the load to settle.
fn retire(
    displaced: &mut BTreeMap<ItemKey, StoredItem>,
    key: &ItemKey,
    stored: StoredItem,
    loading: Option<u64>,
) -> Option<RegistryKey> {
    if loading.is_some_and(|generation| stored.generation != Some(generation))
        && !displaced.contains_key(key)
    {
        displaced.insert(key.clone(), stored);
        return None;
    }
    stored.on_click
}

impl BarStore {
    pub(crate) fn new(writer: BarWriter) -> Self {
        Self {
            next_handle: 0,
            items: BTreeMap::new(),
            loading: BTreeMap::new(),
            displaced: BTreeMap::new(),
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
        let loading = generation.filter(|generation| self.loading.get(plugin) == Some(generation));
        let mut released = Vec::new();
        let mut changed = false;
        for (id, change) in changes {
            let key = (Arc::clone(plugin), id);
            if loading.is_none() {
                released.extend(
                    self.displaced
                        .remove(&key)
                        .and_then(|stored| stored.on_click),
                );
            }
            let Some((item, on_click)) = change else {
                if let Some((key, stored)) = self.items.remove_entry(&key) {
                    released.extend(retire(&mut self.displaced, &key, stored, loading));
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
                    let entry = if *slot.get().entry == entry {
                        Arc::clone(&slot.get().entry)
                    } else {
                        changed = true;
                        Arc::new(entry)
                    };
                    let replaced = mem::replace(
                        slot.get_mut(),
                        StoredItem {
                            generation,
                            on_click,
                            entry,
                        },
                    );
                    released.extend(retire(&mut self.displaced, slot.key(), replaced, loading));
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

    /// Removes the items {doomed} picks, displaced ones included, and
    /// publishes if a live one went.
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
            .chain(
                self.displaced
                    .extract_if(.., |_, stored| doomed(stored))
                    .map(|(_, stored)| stored),
            )
            .filter_map(|stored| stored.on_click)
            .collect()
    }

    /// The ids {plugin} holds, displaced ones included.
    fn ids_of(&self, plugin: &str) -> Vec<String> {
        let mut ids: Vec<String> = self
            .items
            .keys()
            .chain(self.displaced.keys())
            .filter(|(owner, _)| owner.as_ref() == plugin)
            .map(|(_, id)| id.clone())
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Drops what the copy of {plugin} at load {generation} set and puts back
    /// the live copy's items it replaced or removed.
    fn abort_load(&mut self, plugin: &str, generation: u64) -> Vec<RegistryKey> {
        self.loading.remove(plugin);
        let failed: Vec<StoredItem> = self
            .items
            .extract_if(.., |(owner, _), stored| {
                owner.as_ref() == plugin && stored.generation == Some(generation)
            })
            .map(|(_, stored)| stored)
            .collect();
        let mut changed = !failed.is_empty();
        let mut released: Vec<RegistryKey> = failed
            .into_iter()
            .filter_map(|stored| stored.on_click)
            .collect();
        let restored: Vec<(ItemKey, StoredItem)> = self
            .displaced
            .extract_if(.., |(owner, _), _| owner.as_ref() == plugin)
            .collect();
        for (key, stored) in restored {
            match self.items.entry(key) {
                Entry::Vacant(slot) => {
                    slot.insert(stored);
                    changed = true;
                }
                Entry::Occupied(_) => released.extend(stored.on_click),
            }
        }
        if changed {
            self.publish();
        }
        released
    }

    /// Keeps only what the copy of {plugin} committing at {generation} set.
    fn commit_load(&mut self, plugin: &str, generation: u64) -> Vec<RegistryKey> {
        self.loading.remove(plugin);
        self.remove_where(|stored| {
            stored.entry.plugin.as_ref() == plugin && stored.generation != Some(generation)
        })
    }
}

impl PluginRegistry for BarStore {
    type Released = Vec<RegistryKey>;

    fn clear_plugin(&mut self, plugin: &str) -> Vec<RegistryKey> {
        self.loading.remove(plugin);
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

/// Runs {f} on the store and releases the click keys it takes out.
fn release_taken(lua: &Lua, f: impl FnOnce(&mut BarStore) -> Vec<RegistryKey>) {
    let keys = lua
        .app_data_mut::<BarStore>()
        .map(|mut store| f(&mut store))
        .unwrap_or_default();
    release_keys(lua, keys);
}

/// Drops the items scoped to {agent}, whose chat closed.
pub(crate) fn drop_chat(lua: &Lua, agent: AgentId) {
    release_taken(lua, |store| {
        store.remove_where(|stored| stored.entry.item.scope == BarScope::Agent(agent))
    });
}

/// Drops the items scoped to {session} or to the chat of one of its
/// {agents}: the session closed.
pub(crate) fn drop_session(lua: &Lua, session: &str, agents: &[AgentId]) {
    release_taken(lua, |store| {
        store.remove_where(|stored| match &stored.entry.item.scope {
            BarScope::Global => false,
            BarScope::Session(id) => id == session,
            BarScope::Agent(agent) => agents.contains(agent),
        })
    });
}

/// Starts tracking what the copy of {plugin} at load {generation} changes,
/// so a failed load can be undone.
pub(crate) fn begin_load(lua: &Lua, plugin: &Arc<str>, generation: u64) {
    if let Some(mut store) = lua.app_data_mut::<BarStore>() {
        store.loading.insert(Arc::clone(plugin), generation);
    }
}

/// Undoes what the failed copy of {plugin} at load {generation} did to the
/// bar: its items go, with their click keys, and the live copy's come back.
pub(crate) fn abort_load(lua: &Lua, plugin: &str, generation: u64) {
    release_taken(lua, |store| store.abort_load(plugin, generation));
}

/// Drops the items of {plugin} that a copy older than the one committing at
/// {generation} set, so a reload keeps only what the new copy shows.
pub(crate) fn retire_older_copies(lua: &Lua, plugin: &str, generation: u64) {
    release_taken(lua, |store| store.commit_load(plugin, generation));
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

/// The `on_click` of the item with {handle} and the plugin that set it,
/// while the copy of that plugin that set it is the committed one.
pub(crate) fn click_callback(lua: &Lua, handle: u32) -> Option<(Function, Arc<str>)> {
    let store = lua.app_data_ref::<BarStore>()?;
    let stored = store
        .items
        .values()
        .find(|stored| stored.entry.handle == handle)?;
    if stored.generation != committed_plugin_generation(lua, &stored.entry.plugin) {
        return None;
    }
    let func = lua.registry_value(stored.on_click.as_ref()?).ok()?;
    Some((func, Arc::clone(&stored.entry.plugin)))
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
            kind: one_line_text(text),
            style: SpanStyle::Default,
            bold: false,
            dim: false,
            id: None,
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

/// {text} with a space for each control character, which takes a column when
/// measured but none when drawn.
fn one_line_text(text: &str) -> BarSpanKind {
    BarSpanKind::Text(text.replace(char::is_control, " "))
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
        let text: String = seq
            .next_element()?
            .ok_or_else(|| de::Error::invalid_length(0, &self))?;
        let style = seq.next_element::<Option<LuaStyle>>()?.flatten();
        Ok(BarSpan {
            kind: one_line_text(&text),
            style: style.map_or(SpanStyle::Default, |LuaStyle(style)| style),
            bold: false,
            dim: false,
            id: None,
        })
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<BarSpan, A::Error> {
        let span = SpanFields::deserialize(MapAccessDeserializer::new(map))?;
        let kind = match (
            span.text,
            span.spinner,
            span.countdown_to,
            span.elapsed_since,
        ) {
            (Some(text), false, None, None) => one_line_text(&text),
            (None, true, None, None) => BarSpanKind::Spinner,
            (None, false, Some(unix_ms), None) => BarSpanKind::CountdownTo(unix_ms),
            (None, false, None, Some(unix_ms)) => BarSpanKind::ElapsedSince(unix_ms),
            _ => return Err(de::Error::custom(SPAN_KIND_ERR)),
        };
        Ok(BarSpan {
            kind,
            style: span
                .style
                .map_or(SpanStyle::Default, |LuaStyle(style)| style),
            bold: span.bold,
            dim: span.dim,
            id: span.id,
        })
    }
}

/// `{text = string | spinner = true | countdown_to = ms | elapsed_since = ms, style?, bold?, dim?, id?}`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SpanFields {
    text: Option<String>,
    #[serde(default)]
    spinner: bool,
    countdown_to: Option<u64>,
    elapsed_since: Option<u64>,
    style: Option<LuaStyle>,
    #[serde(default)]
    bold: bool,
    #[serde(default)]
    dim: bool,
    id: Option<String>,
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
    #[serde(default)]
    shorter: Vec<BarContent>,
    style: Option<LuaStyle>,
    #[serde(default)]
    priority: i64,
    shrink_priority: Option<i64>,
    truncate: Option<BarTruncate>,
    #[serde(default)]
    min_width: u16,
    #[serde(default)]
    pinned: bool,
    #[serde(default)]
    over_tasks: bool,
    #[serde(rename = "scope")]
    _scope: Option<IgnoredAny>,
    #[serde(default)]
    provider_scoped: bool,
}

impl BarItemFields {
    fn into_item(self, scope: BarScope) -> BarItem {
        let BarContent(mut content) = self.content;
        let mut shorter: Vec<_> = self.shorter.into_iter().map(|content| content.0).collect();
        if let Some(LuaStyle(style)) = self.style {
            for span in content.iter_mut().chain(shorter.iter_mut().flatten()) {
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
            shorter,
            priority: self.priority,
            shrink_priority: self.shrink_priority,
            truncate: self.truncate,
            min_width: self.min_width,
            pinned: self.pinned,
            over_tasks: self.over_tasks,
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
/// removes yours, and a reload keeps only the ones the new copy sets. A
/// load that fails leaves the bar as it was before the load.
///
/// Delegated tool handlers cannot show items. An item scoped to an agent
/// goes away when that agent's chat closes (a stopped agent's chat stays,
/// and so do its items), and one scoped to a session when that session
/// closes.
///
/// @param id string Your name for the item.
/// @param item table Item fields:
///   - bar (string): "top" or "bottom".
///   - side (string): "left" or "right".
///   - order (integer): where it sits among the items on its side, which run left to right in ascending order.
///   - content (string|table): plain text, or a list of spans. A span is `{text, style?}`, `{spinner = true, style?}`, `{countdown_to = unix_ms, style?}` (seconds left) or `{elapsed_since = unix_ms, style?}` (time passed). A style is a theme name or a `#rrggbb` color. The keyed form also takes `bold`, `dim` and an `id`, and writes text as `{text = "...", id = "..."}`. Once a span has an id, only the spans with one are clickable. Control characters show as spaces.
///   - shorter (table?): a list of contents to show instead when `content` is too wide. The first one that fits wins, so put the ones you prefer first.
///   - style (string?): the style of spans that name none.
///   - priority (integer): higher keeps its room longer when the bar is narrow. Default 0.
///   - shrink_priority (integer?): the priority at which an item with `shorter` or `truncate` shrinks, when that should come before it hides. Default `priority`.
///   - truncate (string?): "start" keeps the tail, "end" keeps the head. Absent shows the item whole or not at all.
///   - min_width (integer): the narrowest a truncated item gets before it hides. Default 0.
///   - pinned (boolean): a top item that moves to the bottom bar when the top bar has no room. Default false.
///   - over_tasks (boolean): keep it clickable while the task switcher is open. Default false.
///   - scope (string|table): "global" (default) shows it everywhere, `{ session = id }` only while that session is focused, `{ agent = AgentRef }` only while that agent's chat is on screen.
///   - provider_scoped (boolean): hide it after a provider change until the usage callbacks have run. Default false.
///   - on_click (function?): called when the user clicks the item, with the `id` of the clicked span if it has one.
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
    let generation = registering_copy(lua, &plugin);
    let released = with_store(lua, |store| {
        let ids = match id {
            Some(id) => vec![id],
            None => store.ids_of(&plugin),
        };
        store.apply(
            &plugin,
            generation,
            ids.into_iter().map(|id| (id, None)).collect(),
        )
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
