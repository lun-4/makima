//! `makima.ui.toast`: plugins describe toasts as data, and the frontend lays
//! them out, runs their timers and reports dismissals back.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use makima_agent::SnapshotLine;
use makima_lua_macro::{lua_class, lua_fn};
use mlua::{FromLua, Function, Lua, RegistryKey, Result as LuaResult, Value as LuaValue};
use serde::Deserialize;

use super::buf::LuaLine;
use crate::api::registry::{PluginRegistry, release_keys};
use crate::api::top::NoticeLevel;
use crate::api::util::command::NO_UI_ERR;
use crate::api::util::lua_serde::{from_lua_data, reject_unknown_callbacks, table_expected};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::orchestration::plugin_authority;
use crate::published::Published;
use crate::runtime::{
    committed_plugin_generation, current_plugin, enqueue_close_callback, loading_plugin,
    loading_plugin_generation, validate_plugin_effect,
};

pub(crate) const TOAST_CLOSED: &str = "toast closed";
pub(crate) const TOAST_NOT_OWNED: &str = "toast belongs to another plugin";
pub(super) const BODY_REQUIRED: &str = "'body' is required";
pub(super) const ON_CLOSE_TYPE_ERR: &str = "'on_close' must be a function";
const STORE_MISSING: &str = "toast store unavailable";
const SPEC_TYPE: &str = "toast spec";
const ON_CLOSE_KEY: &str = "on_close";
const CALLBACK_KEYS: [&str; 1] = [ON_CLOSE_KEY];
const REASON_CLOSED: &str = "closed";
const REASON_DISMISSED: &str = "dismissed";
const REASON_TIMEOUT: &str = "timeout";

/// Where a toast shows: in every session, or only while one is focused.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToastScope {
    #[default]
    Global,
    Session(String),
}

/// What a toast shows.
#[derive(Clone, Debug, PartialEq)]
pub struct ToastSpec {
    pub level: NoticeLevel,
    pub title: Option<String>,
    pub body: SnapshotLine,
    /// `None` keeps the toast open until it is dismissed or closed.
    pub timeout: Option<Duration>,
    pub dismissible: bool,
    pub scope: ToastScope,
}

/// One open toast. Every update bumps `epoch`, so an expiry armed for older
/// content can be told apart from one for what is shown now.
#[derive(Clone, Debug, PartialEq)]
pub struct ToastEntry {
    pub id: u32,
    pub epoch: u32,
    pub spec: ToastSpec,
}

/// The open toasts in the order they opened.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToastSnapshot {
    pub entries: Vec<Arc<ToastEntry>>,
    pub generation: u64,
}

/// What the frontend reports about a toast.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToastEvent {
    /// The user closed it, whatever content it showed.
    Dismissed,
    /// Its timer ran out for the content at `epoch`.
    Expired { epoch: u32 },
}

/// The frontend's end of the open toasts.
#[derive(Clone)]
pub struct ToastReader {
    pub(crate) snapshot: Arc<Published<ToastSnapshot>>,
    attached: Arc<AtomicBool>,
}

impl ToastReader {
    pub fn empty() -> Self {
        ToastWriter::new().1
    }

    /// Full `Arc` rather than a `Guard`, so the frontend can keep the last
    /// snapshot and notice a publish by identity.
    pub fn load_full(&self) -> Arc<ToastSnapshot> {
        self.snapshot.load_full()
    }

    pub(crate) fn attach(&self) {
        self.attached.store(true, Ordering::Release);
    }

    pub(crate) fn detach(&self) {
        self.attached.store(false, Ordering::Release);
    }
}

/// Publishing end of the toasts, owned by the Lua thread. Until a frontend
/// attaches, nothing would show a toast, so `makima.ui.toast` refuses.
pub(crate) struct ToastWriter {
    snapshot: Arc<Published<ToastSnapshot>>,
    attached: Arc<AtomicBool>,
}

impl ToastWriter {
    pub(crate) fn new() -> (Self, ToastReader) {
        let snapshot = Arc::<Published<_>>::default();
        let attached = Arc::new(AtomicBool::new(false));
        let reader = ToastReader {
            snapshot: Arc::clone(&snapshot),
            attached: Arc::clone(&attached),
        };
        (Self { snapshot, attached }, reader)
    }

    pub(crate) fn publish(&self, entries: Vec<Arc<ToastEntry>>) {
        let generation = self.snapshot.load().generation + 1;
        self.snapshot.store(ToastSnapshot {
            entries,
            generation,
        });
    }
}

/// An `on_close` and the load generation of the owner's copy that gave it,
/// so the callback never runs in another copy.
struct OnClose {
    key: RegistryKey,
    generation: u64,
}

/// `generation` is the load generation of the owner's copy that opened the
/// toast, so a failed load or a reload can close what that copy left open.
struct StoredToast {
    owner: Arc<str>,
    generation: Option<u64>,
    on_close: Option<OnClose>,
    entry: Arc<ToastEntry>,
}

/// Every open toast by id. Ids only grow, so id order is opening order.
/// Each mutation publishes before it returns.
pub(crate) struct ToastStore {
    next_id: u32,
    toasts: BTreeMap<u32, StoredToast>,
    writer: ToastWriter,
}

impl ToastStore {
    pub(crate) fn new(writer: ToastWriter) -> Self {
        Self {
            next_id: 0,
            toasts: BTreeMap::new(),
            writer,
        }
    }

    fn renderer_attached(&self) -> bool {
        self.writer.attached.load(Ordering::Acquire)
    }

    fn publish(&self) {
        self.writer.publish(
            self.toasts
                .values()
                .map(|toast| Arc::clone(&toast.entry))
                .collect(),
        );
    }

    fn open(
        &mut self,
        owner: Arc<str>,
        generation: Option<u64>,
        spec: ToastSpec,
        on_close: Option<OnClose>,
    ) -> u32 {
        self.next_id += 1;
        let id = self.next_id;
        let entry = Arc::new(ToastEntry { id, epoch: 0, spec });
        self.toasts.insert(
            id,
            StoredToast {
                owner,
                generation,
                on_close,
                entry,
            },
        );
        self.publish();
        id
    }

    /// Applies {fields} to toast {id} and bumps its epoch. Answers the
    /// callback nobody needs any more: the replaced `on_close`, or
    /// {on_close} itself as the error when the toast is gone.
    fn update(
        &mut self,
        id: u32,
        fields: ToastFields,
        on_close: Option<OnClose>,
    ) -> Result<Option<OnClose>, Option<OnClose>> {
        let Some(toast) = self.toasts.get_mut(&id) else {
            return Err(on_close);
        };
        let entry = Arc::make_mut(&mut toast.entry);
        entry.epoch = entry.epoch.wrapping_add(1);
        fields.apply(&mut entry.spec);
        let replaced = on_close.and_then(|on_close| toast.on_close.replace(on_close));
        self.publish();
        Ok(replaced)
    }

    fn remove(&mut self, id: u32) -> Option<StoredToast> {
        let toast = self.toasts.remove(&id)?;
        self.publish();
        Some(toast)
    }

    fn epoch(&self, id: u32) -> Option<u32> {
        self.toasts.get(&id).map(|toast| toast.entry.epoch)
    }

    fn owner(&self, id: u32) -> Option<Arc<str>> {
        self.toasts.get(&id).map(|toast| Arc::clone(&toast.owner))
    }

    /// Takes the callbacks {plugin}'s copy at load {generation} registered.
    fn take_callbacks(&mut self, plugin: &str, generation: u64) -> Vec<RegistryKey> {
        self.toasts
            .values_mut()
            .filter(|toast| toast.owner.as_ref() == plugin)
            .filter_map(|toast| {
                toast
                    .on_close
                    .take_if(|on_close| on_close.generation == generation)
            })
            .map(|on_close| on_close.key)
            .collect()
    }

    /// Removes the toasts {doomed} picks, publishing if any went.
    fn remove_where(&mut self, doomed: impl Fn(&StoredToast) -> bool) -> Vec<StoredToast> {
        let removed: Vec<StoredToast> = self
            .toasts
            .extract_if(.., |_, toast| doomed(toast))
            .map(|(_, toast)| toast)
            .collect();
        if !removed.is_empty() {
            self.publish();
        }
        removed
    }

    /// Closes the toasts {doomed} picks without running their `on_close`.
    fn close_silently(&mut self, doomed: impl Fn(&StoredToast) -> bool) -> Vec<RegistryKey> {
        self.remove_where(doomed)
            .into_iter()
            .filter_map(|toast| toast.on_close.map(|on_close| on_close.key))
            .collect()
    }
}

/// Unload drops the plugin's toasts without their `on_close`: the callbacks
/// would run in an env that is going away.
impl PluginRegistry for ToastStore {
    type Released = Vec<RegistryKey>;

    fn clear_plugin(&mut self, plugin: &str) -> Vec<RegistryKey> {
        self.close_silently(|toast| toast.owner.as_ref() == plugin)
    }

    fn settle(lua: &Lua, keys: Vec<RegistryKey>) {
        release_keys(lua, keys);
    }
}

fn with_store<T>(lua: &Lua, f: impl FnOnce(&mut ToastStore) -> T) -> LuaResult<T> {
    let mut store = lua
        .app_data_mut::<ToastStore>()
        .ok_or_else(|| mlua::Error::runtime(STORE_MISSING))?;
    Ok(f(&mut store))
}

/// The data fields of a toast spec or update; `on_close` is read by hand.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToastFields {
    level: Option<NoticeLevel>,
    title: Option<String>,
    body: Option<LuaLine>,
    timeout_ms: Option<u64>,
    dismissible: Option<bool>,
    scope: Option<ToastScope>,
}

impl ToastFields {
    fn into_spec(mut self) -> LuaResult<ToastSpec> {
        let LuaLine(body) = self
            .body
            .take()
            .ok_or_else(|| mlua::Error::runtime(BODY_REQUIRED))?;
        let mut spec = ToastSpec {
            level: NoticeLevel::default(),
            title: None,
            body,
            timeout: None,
            dismissible: true,
            scope: ToastScope::default(),
        };
        self.apply(&mut spec);
        Ok(spec)
    }

    fn apply(self, spec: &mut ToastSpec) {
        spec.level = self.level.unwrap_or(spec.level);
        if self.title.is_some() {
            spec.title = self.title;
        }
        if let Some(LuaLine(body)) = self.body {
            spec.body = body;
        }
        if let Some(ms) = self.timeout_ms {
            spec.timeout = (ms > 0).then(|| Duration::from_millis(ms));
        }
        spec.dismissible = self.dismissible.unwrap_or(spec.dismissible);
        if let Some(scope) = self.scope {
            spec.scope = scope;
        }
    }
}

/// A toast spec or update as Lua writes it.
pub(crate) struct ToastInput {
    fields: ToastFields,
    on_close: Option<Function>,
}

impl FromLua for ToastInput {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(spec) = &value else {
            return Err(table_expected(&value, SPEC_TYPE));
        };
        let on_close = match spec.get::<LuaValue>(ON_CLOSE_KEY)? {
            LuaValue::Nil => None,
            LuaValue::Function(on_close) => Some(on_close),
            _ => return Err(mlua::Error::runtime(ON_CLOSE_TYPE_ERR)),
        };
        reject_unknown_callbacks(spec.pairs(), &CALLBACK_KEYS)?;
        Ok(Self {
            fields: from_lua_data(value)?,
            on_close,
        })
    }
}

/// Runs {f} on the store and releases the callbacks it takes out.
fn release_taken(lua: &Lua, f: impl FnOnce(&mut ToastStore) -> Vec<RegistryKey>) {
    let keys = lua
        .app_data_mut::<ToastStore>()
        .map(|mut store| f(&mut store))
        .unwrap_or_default();
    release_keys(lua, keys);
}

/// A failed load's copy never goes live, and the next attempt reuses its
/// generation, so the toasts it opened close now, and its callbacks go
/// without running.
pub(crate) fn abort_load(lua: &Lua, plugin: &str, generation: u64) {
    release_taken(lua, |store| {
        let mut keys = store.close_silently(|toast| {
            toast.owner.as_ref() == plugin && toast.generation == Some(generation)
        });
        keys.extend(store.take_callbacks(plugin, generation));
        keys
    });
}

/// Closes the toasts of {plugin} that a copy older than the one committing
/// at {generation} opened, without their `on_close`, so a reload keeps only
/// what the new copy shows.
pub(crate) fn retire_older_copies(lua: &Lua, plugin: &str, generation: u64) {
    release_taken(lua, |store| {
        store.close_silently(|toast| {
            toast.owner.as_ref() == plugin && toast.generation != Some(generation)
        })
    });
}

/// Closes the toasts scoped to {session}, which closed, and queues their
/// `on_close` with "closed".
pub(crate) fn drop_session(lua: &Lua, session: &str) {
    let closed = lua
        .app_data_mut::<ToastStore>()
        .map(|mut store| {
            store.remove_where(
                |toast| matches!(&toast.entry.spec.scope, ToastScope::Session(id) if id == session),
            )
        })
        .unwrap_or_default();
    for toast in closed {
        queue_on_close(lua, toast, REASON_CLOSED);
    }
}

/// The load generation of the copy of {owner} whose code runs now: the one
/// the task is bound to, else the one loading, else the committed one.
/// `None` when that copy is already gone.
pub(crate) fn registering_copy(lua: &Lua, owner: &Arc<str>) -> Option<u64> {
    let live = plugin_authority(lua, Arc::clone(owner));
    let committed = || {
        live.is_alive()
            .then(|| committed_plugin_generation(lua, owner))
            .flatten()
    };
    match current_plugin(lua) {
        Some((plugin, generation)) if plugin == *owner => {
            (live.generation() == generation).then(committed).flatten()
        }
        _ => loading_plugin_generation(lua, owner).or_else(committed),
    }
}

fn register_on_close(
    lua: &Lua,
    owner: &Arc<str>,
    on_close: Option<Function>,
) -> LuaResult<Option<OnClose>> {
    let (Some(func), Some(generation)) = (on_close, registering_copy(lua, owner)) else {
        return Ok(None);
    };
    Ok(Some(OnClose {
        key: lua.create_registry_value(func)?,
        generation,
    }))
}

fn queue_on_close(lua: &Lua, toast: StoredToast, reason: &'static str) {
    if let Some(OnClose { key, generation }) = toast.on_close {
        enqueue_close_callback(lua, key, toast.owner, generation, reason);
    }
}

/// Removes toast {id} and queues its `on_close` with {reason}. False when
/// the toast is already gone.
fn close_toast(lua: &Lua, id: u32, reason: &'static str) -> bool {
    let Some(toast) = lua
        .app_data_mut::<ToastStore>()
        .and_then(|mut store| store.remove(id))
    else {
        return false;
    };
    queue_on_close(lua, toast, reason);
    true
}

/// The plugin whose code runs now: the one the task is bound to, else the
/// one loading. `None` when neither says.
fn calling_plugin(lua: &Lua) -> Option<Arc<str>> {
    current_plugin(lua)
        .map(|(plugin, _)| plugin)
        .or_else(|| loading_plugin(lua))
}

/// Answers why the caller may not change toast {id}: it is gone, or a
/// known plugin other than its owner calls.
fn require_owner(lua: &Lua, id: u32) -> LuaResult<Result<Arc<str>, &'static str>> {
    let Some(owner) = with_store(lua, |store| store.owner(id))? else {
        return Ok(Err(TOAST_CLOSED));
    };
    if calling_plugin(lua).is_some_and(|caller| caller != owner) {
        return Ok(Err(TOAST_NOT_OWNED));
    }
    Ok(Ok(owner))
}

/// Applies what the frontend reports about toast {id}. An event for a gone
/// toast, or an expiry armed for older content, changes nothing.
pub(crate) fn deliver_event(lua: &Lua, id: u32, event: ToastEvent) {
    let reason = match event {
        ToastEvent::Dismissed => REASON_DISMISSED,
        ToastEvent::Expired { epoch } => {
            let current = lua
                .app_data_ref::<ToastStore>()
                .and_then(|store| store.epoch(id));
            if current != Some(epoch) {
                return;
            }
            REASON_TIMEOUT
        }
    };
    close_toast(lua, id, reason);
}

/// Open a toast: a short notice that the frontend stacks in a corner of the
/// screen. You describe it as data. The frontend lays it out, wraps the
/// body, and closes it when its timer runs out or the user dismisses it.
/// A toast needs a renderer, so without an interactive UI (for example
/// `makima --print`) the call answers nil and an error, and you can fall
/// back to something else.
///
/// The handle you get back works until the toast closes. Dropping it leaves
/// the toast open. `on_close` runs once, as its own task after the toast is
/// gone, with the reason: "closed" (from `toast:close()`, or because the
/// toast's session closed), "dismissed" (the user closed it) or "timeout".
/// A toast and its `on_close` belong to the copy of your plugin that opened
/// it: unloading or reloading that copy, or a load of it that fails, closes
/// the toast without running `on_close`.
///
/// @param spec table Toast fields:
///   - body (string|table): required. Plain text, or a list of `{text, style?}` spans. A style is a theme name or a `#rrggbb` color.
///   - level (string): "info" (default), "warn" or "error".
///   - title (string?): text shown in the top border.
///   - timeout_ms (integer?): close the toast after this long once it is shown. Absent or 0 keeps it open until it is dismissed or closed.
///   - dismissible (boolean): whether the user can close it. Default true.
///   - scope (string|table): "global" (default) shows it in every session; `{ session = id }` shows it only while that session is focused.
///   - on_close (function?): `on_close(reason)`, called once the toast is gone.
/// Any other key is an error.
/// @return (Toast|nil, string|nil) The toast handle, or nil and an error.
/// @example
/// local toast, err = makima.ui.toast({
///   level = "warn",
///   title = "build",
///   body = { { "3 warnings", "warning" } },
///   timeout_ms = 4000,
///   on_close = function(reason)
///     makima.log.info("build toast closed: " .. reason)
///   end,
/// })
#[lua_fn]
fn toast(lua: &Lua, #[ctx] plugin: Arc<str>, spec: ToastInput) -> LuaResult<Pair<ToastHandle>> {
    let ToastInput { fields, on_close } = spec;
    let spec = fields.into_spec()?;
    let attached = lua
        .app_data_ref::<ToastStore>()
        .is_some_and(|store| store.renderer_attached());
    if !attached {
        return Ok(err_pair(NO_UI_ERR));
    }
    try_pair!(validate_plugin_effect(lua));
    let on_close = register_on_close(lua, &plugin, on_close)?;
    let generation = registering_copy(lua, &plugin);
    let id = with_store(lua, |store| store.open(plugin, generation, spec, on_close))?;
    Ok((Some(ToastHandle { id }), None))
}

/// Handle returned by `makima.ui.toast`. It holds only the toast's id.
pub(crate) struct ToastHandle {
    id: u32,
}

/// Change the toast in place. Only the fields you pass change, and
/// `on_close` replaces the callback when you give one. Every update counts
/// as new content, so the frontend restarts the toast's timer. Only the
/// plugin that opened the toast can change it.
///
/// @param fields table Any of the fields `makima.ui.toast` takes.
/// @return (boolean|nil, string|nil) true, or nil and "toast closed" or "toast belongs to another plugin".
/// @example
/// toast:update({ body = "indexed 120 files", timeout_ms = 3000 })
#[lua_fn]
fn update(lua: &Lua, this: &ToastHandle, fields: ToastInput) -> LuaResult<Pair<bool>> {
    let ToastInput { fields, on_close } = fields;
    try_pair!(validate_plugin_effect(lua));
    let owner = try_pair!(require_owner(lua, this.id)?);
    let on_close = register_on_close(lua, &owner, on_close)?;
    let (result, unused) = match with_store(lua, |store| store.update(this.id, fields, on_close))? {
        Ok(replaced) => ((Some(true), None), replaced),
        Err(unused) => (err_pair(TOAST_CLOSED), unused),
    };
    release_keys(lua, unused.map(|on_close| on_close.key));
    Ok(result)
}

/// Close the toast. Its `on_close` runs afterwards with "closed". Only the
/// plugin that opened the toast can close it.
///
/// @return (boolean|nil, string|nil) true, or nil and "toast closed" or "toast belongs to another plugin".
/// @example
/// toast:close()
#[lua_fn]
fn close(lua: &Lua, this: &ToastHandle) -> LuaResult<Pair<bool>> {
    try_pair!(validate_plugin_effect(lua));
    try_pair!(require_owner(lua, this.id)?);
    if !close_toast(lua, this.id, REASON_CLOSED) {
        return Ok(err_pair(TOAST_CLOSED));
    }
    Ok((Some(true), None))
}

/// The toast's id, which stays the same for its whole life.
///
/// @return (integer) The id.
/// @example
/// local id = toast:id()
#[lua_fn]
fn id(_lua: &Lua, this: &ToastHandle) -> LuaResult<u32> {
    Ok(this.id)
}

lua_class! {
    /// Handle to an open toast, returned by `makima.ui.toast`. Dropping it
    /// leaves the toast open. Once the toast has closed, `update` and
    /// `close` answer nil and "toast closed".
    ///
    /// ```lua
    /// local toast = assert(makima.ui.toast({ body = "indexing..." }))
    /// toast:update({ body = "indexed 120 files", timeout_ms = 3000 })
    /// ```
    "makima.ui.Toast" => ToastHandle, DOCS [update, close, id]
}
