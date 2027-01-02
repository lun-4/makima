use makima_domain::LockExt;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use makima_agent::cancel::{CancelToken, CancelTrigger};
use makima_agent::{AgentId, AgentManagerHandle, AgentRef};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{
    AnyUserData, FromLua, Function, IntoLua, Lua, Result as LuaResult, UserData, UserDataRef, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::agent_autocmd::{AGENT_CLOSED_EVENT, TOOL_DONE_EVENT, TOOL_START_EVENT};
use crate::agent_errors::AgentApiError;
use crate::api::agent::{LuaAgent, lookup_agent};
use crate::api::registry::PluginRegistry;
use crate::api::util::convert::json_to_lua;
use crate::api::util::dispatch::MAX_HOOK_DEPTH;
use crate::api::util::lua_serde::{
    OneOrMany, error_text, from_lua, from_lua_data, table_expected, to_lua,
};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::orchestration::{self, TrustedTarget};
use crate::runtime::{enqueue_callback, event_depth, tool_call_agent};

static NEXT_AUTOCMD_ID: AtomicU64 = AtomicU64::new(1);

const WILDCARD_PATTERN: &str = "*";
const CREATE_OPTS_TYPE: &str = "autocmd options";
const EXEC_OPTS_TYPE: &str = "exec_autocmds options";
const CALLBACK_KEY: &str = "callback";
const AGENT_KEY: &str = "agent";
const PATTERN_KEY: &str = "pattern";
const DATA_KEY: &str = "data";
const CALLBACK_WRAPPER: &str = r#"
local callback, ev, keep = ...
return function(ctx)
    local _ = keep
    return callback(ev, ctx)
end
"#;

struct RevocationKeepalive {
    _revocation: Revocation,
}

impl UserData for RevocationKeepalive {}

/// The one agent an autocmd listens to, named by its graph's generation so
/// the filter does not keep that graph alive.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct AgentFilter {
    manager: u64,
    agent: AgentId,
}

impl AgentFilter {
    pub(crate) fn new(manager: &AgentManagerHandle, agent: AgentId) -> Self {
        Self {
            manager: manager.generation(),
            agent,
        }
    }

    fn of(agent: &AgentRef) -> Self {
        Self::new(&agent.manager(), agent.id())
    }
}

#[derive(Clone)]
pub(crate) struct AutocmdEntry {
    pub id: u64,
    pub callback: Function,
    pub plugin: Arc<str>,
    pub once: bool,
    pub patterns: Option<Vec<String>>,
    pub agent: Option<AgentFilter>,
    /// Shared by the clones registered under each of the entry's events.
    paused: Arc<AtomicBool>,
    cancel: CancelToken,
    revocation: Revocation,
}

/// Taken by `del_autocmd` and plugin unload to cancel running callbacks.
/// Each callback holds a clone, so an entry leaving the store on its own
/// (`once`, or its agent closing) never cuts short a callback it started.
type Revocation = Arc<RevocationSlot>;
type RevocationSlot = Mutex<Option<CancelTrigger>>;

fn revoke_now(revocation: &Revocation) {
    revocation.lock_unpoisoned().take();
}

impl AutocmdEntry {
    pub(crate) fn new(
        id: u64,
        callback: Function,
        plugin: Arc<str>,
        once: bool,
        patterns: Option<Vec<String>>,
        agent: Option<AgentFilter>,
    ) -> Self {
        let (trigger, cancel) = CancelToken::new();
        Self {
            id,
            callback,
            plugin,
            once,
            patterns,
            agent,
            paused: Arc::default(),
            cancel,
            revocation: Arc::new(Mutex::new(Some(trigger))),
        }
    }

    fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    fn set_paused(&self, paused: bool) {
        self.paused.store(paused, Ordering::Relaxed);
    }
}

pub(crate) fn next_autocmd_id() -> u64 {
    NEXT_AUTOCMD_ID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Clone, Default)]
pub(crate) struct AutocmdStore {
    pub(crate) listeners: HashMap<String, Vec<AutocmdEntry>>,
    /// Entries that left on their own while callbacks they started may still
    /// run, by plugin, so unloading the plugin still cancels those callbacks.
    retired: Vec<(Arc<str>, Weak<RevocationSlot>)>,
}

pub(crate) type PendingAutocmdStore = Arc<Mutex<AutocmdStore>>;

impl AutocmdStore {
    pub fn register(&mut self, event: String, entry: AutocmdEntry) {
        self.listeners.entry(event).or_default().push(entry);
    }

    pub fn remove(&mut self, id: u64) {
        self.revoke(|e| e.id == id);
    }

    fn set_paused(&self, plugin: &str, id: u64, paused: bool) {
        if let Some(entry) = self
            .listeners
            .values()
            .flatten()
            .find(|e| e.id == id && e.plugin.as_ref() == plugin)
        {
            entry.set_paused(paused);
        }
    }

    /// Unload or replacement: also cancels the plugin's running callbacks,
    /// those of entries that already left included.
    pub fn revoke_plugin(&mut self, plugin: &str) {
        self.revoke(|e| e.plugin.as_ref() == plugin);
        self.retired.retain(|(owner, revocation)| {
            if owner.as_ref() != plugin {
                return true;
            }
            if let Some(revocation) = revocation.upgrade() {
                revoke_now(&revocation);
            }
            false
        });
    }

    fn retire(&mut self, entry: &AutocmdEntry) {
        self.retired
            .retain(|(_, revocation)| revocation.strong_count() > 0);
        self.retired
            .push((entry.plugin.clone(), Arc::downgrade(&entry.revocation)));
    }

    /// {agent} closed, so the entries listening to it leave.
    fn retire_agent(&mut self, agent: AgentFilter) {
        let mut retired = Vec::new();
        self.retain(|entry| {
            let keep = entry.agent != Some(agent);
            if !keep {
                retired.push(entry.clone());
            }
            keep
        });
        for entry in &retired {
            self.retire(entry);
        }
    }

    fn revoke(&mut self, revoked: impl Fn(&AutocmdEntry) -> bool) {
        self.retain(|entry| {
            let keep = !revoked(entry);
            if !keep {
                revoke_now(&entry.revocation);
            }
            keep
        });
    }

    fn retain(&mut self, mut keep: impl FnMut(&AutocmdEntry) -> bool) {
        for entries in self.listeners.values_mut() {
            entries.retain(&mut keep);
        }
        self.listeners.retain(|_, entries| !entries.is_empty());
    }

    pub fn replace_plugin(&mut self, plugin: &str, mut candidate: Self) {
        self.clear_plugin(plugin);
        for (event, entries) in candidate.listeners.drain() {
            self.listeners.entry(event).or_default().extend(
                entries
                    .into_iter()
                    .filter(|entry| entry.plugin.as_ref() == plugin),
            );
        }
    }
}

impl PluginRegistry for AutocmdStore {
    type Released = ();

    fn clear_plugin(&mut self, plugin: &str) {
        self.retain(|e| e.plugin.as_ref() != plugin);
    }
}

fn pattern_matches(patterns: Option<&[String]>, fired: Option<&str>) -> bool {
    match patterns {
        None => true,
        Some(ps) => {
            ps.iter().any(|p| p == WILDCARD_PATTERN)
                || fired.is_some_and(|f| ps.iter().any(|p| p == f))
        }
    }
}

/// One dispatch path for host-fired and plugin-fired events. Never throws.
/// Each matching callback runs as its own task, so none of them blocks the
/// event that fired it or the callbacks after it.
///
/// `data` is shared across callbacks (nvim does the same), but each callback
/// gets its own `ev` table, so one plugin's mutation cannot leak into the
/// next.
pub(crate) fn dispatch(
    lua: &Lua,
    event: &str,
    pattern: Option<&str>,
    data: EventData<'_>,
    agent: Option<&AgentRef>,
) {
    let snapshot = {
        let Some(mut store) = lua.app_data_mut::<AutocmdStore>() else {
            return;
        };
        let snapshot = snapshot(&mut store, event, pattern, agent);
        if let Some(agent) = agent
            && event == AGENT_CLOSED_EVENT
        {
            store.retire_agent(AgentFilter::of(agent));
        }
        snapshot
    };
    if let Err(error) = dispatch_snapshot(lua, event, pattern, data, agent, snapshot) {
        tracing::warn!(event, %error, "autocmd dispatch failed");
    }
}

fn snapshot(
    store: &mut AutocmdStore,
    event: &str,
    pattern: Option<&str>,
    agent: Option<&AgentRef>,
) -> Vec<AutocmdEntry> {
    let Some(entries) = store.listeners.get_mut(event) else {
        return Vec::new();
    };
    let fired_agent = agent.map(AgentFilter::of);
    let mut snapshot = Vec::new();
    // Drop `once` entries now, at snapshot time: if a callback refires
    // the same event they are already gone, so they stay exactly-once.
    entries.retain(|e| {
        let fires = !e.is_paused()
            && pattern_matches(e.patterns.as_deref(), pattern)
            && e.agent.is_none_or(|filter| Some(filter) == fired_agent);
        if fires {
            snapshot.push(e.clone());
        }
        !(fires && e.once)
    });
    for entry in snapshot.iter().filter(|entry| entry.once) {
        store.retire(entry);
    }
    snapshot
}

/// The trusted target an agent event's callbacks act from: the agent itself
/// while it is live, else pinned to it with its root's template, so a
/// callback for a closed agent can still reach the rest of the graph.
fn event_target(lua: &Lua, agent: &AgentRef) -> Option<TrustedTarget> {
    let services = orchestration::services(lua)?;
    let template = services.template(agent).ok().or_else(|| {
        let root = agent.manager().root().ok()?;
        services.template(&root).ok()
    })?;
    Some(TrustedTarget {
        target: agent.clone(),
        template,
    })
}

/// An event's `ev.data`: a host event's JSON document, or whatever Lua value
/// a plugin passed to `exec_autocmds`.
pub(crate) enum EventData<'a> {
    Host(&'a JsonValue),
    Plugin(Value),
}

/// The ids every agent event adds to its `data`; `None` clears the key.
#[derive(Serialize)]
struct AgentEventIds {
    agent_id: String,
    parent_id: Option<String>,
    session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cwd: Option<String>,
}

impl EventData<'_> {
    fn into_lua_for(
        self,
        lua: &Lua,
        event: &str,
        agent: Option<&AgentRef>,
        target: Option<&TrustedTarget>,
    ) -> LuaResult<Value> {
        let json = match self {
            Self::Plugin(value) => return Ok(value),
            Self::Host(json) => json,
        };
        let Some(agent) = agent else {
            return json_to_lua(lua, json);
        };
        let JsonValue::Object(fields) = json else {
            return json_to_lua(lua, json);
        };
        let ids = AgentEventIds {
            agent_id: agent.id().to_string(),
            parent_id: agent
                .snapshot()
                .ok()
                .and_then(|node| node.parent_id)
                .map(|id| id.to_string()),
            session_id: target
                .and_then(|target| target.template.session_id.as_ref())
                .map(ToString::to_string)
                .or_else(|| {
                    let id = agent.manager().journal().session_id()?;
                    Some(id.to_string())
                }),
            cwd: target
                .filter(|_| matches!(event, TOOL_START_EVENT | TOOL_DONE_EVENT))
                .map(|target| target.template.cwd.to_string_lossy().into_owned()),
        };
        let mut fields = fields.clone();
        if let JsonValue::Object(ids) = serde_json::to_value(ids).map_err(mlua::Error::external)? {
            fields.extend(ids);
        }
        json_to_lua(lua, &JsonValue::Object(fields))
    }
}

#[derive(Serialize)]
struct AutocmdEventFields<'a> {
    id: u64,
    event: &'a str,
    #[serde(rename = "match")]
    pattern: Option<&'a str>,
}

/// The `ev` a callback receives: `{ id, event, match, data, agent }`. `data`
/// is any Lua value and `agent` a handle, so both are set by hand.
struct AutocmdEvent<'a> {
    fields: AutocmdEventFields<'a>,
    data: Value,
    agent: Option<AnyUserData>,
}

impl IntoLua for AutocmdEvent<'_> {
    fn into_lua(self, lua: &Lua) -> LuaResult<Value> {
        let value = to_lua(lua, &self.fields)?;
        if let Value::Table(ev) = &value {
            ev.set(DATA_KEY, self.data)?;
            ev.set(AGENT_KEY, self.agent)?;
        }
        Ok(value)
    }
}

fn dispatch_snapshot(
    lua: &Lua,
    event: &str,
    pattern: Option<&str>,
    data: EventData<'_>,
    agent: Option<&AgentRef>,
    snapshot: Vec<AutocmdEntry>,
) -> LuaResult<()> {
    if snapshot.is_empty() {
        return Ok(());
    }
    if event_depth(lua) >= MAX_HOOK_DEPTH {
        tracing::warn!(
            event,
            "autocmd callbacks fired each other past the depth bound, skipping"
        );
        return Ok(());
    }
    let target = agent.and_then(|agent| event_target(lua, agent));
    let caller = match (agent, &data) {
        (None, EventData::Plugin(_)) => tool_call_agent(lua),
        _ => agent.cloned(),
    };
    let handle = match agent {
        Some(agent) => lookup_agent(agent.manager(), agent.id(), lua)
            .ok()
            .map(|handle| lua.create_userdata(handle))
            .transpose()?,
        None => None,
    };
    let data = data.into_lua_for(lua, event, agent, target.as_ref())?;
    for entry in snapshot {
        let ev = AutocmdEvent {
            fields: AutocmdEventFields {
                id: entry.id,
                event,
                pattern,
            },
            data: data.clone(),
            agent: handle.clone(),
        };
        let keep = RevocationKeepalive {
            _revocation: entry.revocation,
        };
        let work = lua
            .load(CALLBACK_WRAPPER)
            .set_name("=autocmd_callback")
            .call::<Function>((entry.callback, ev, keep))?;
        enqueue_callback(
            lua,
            work,
            entry.plugin,
            event,
            entry.cancel,
            target.clone(),
            caller.clone(),
        )?;
    }
    Ok(())
}

fn event_names(value: Value) -> LuaResult<Vec<String>> {
    from_lua::<OneOrMany<String>>(value).map(|OneOrMany(names)| names)
}

#[derive(Deserialize)]
struct AutocmdFields {
    #[serde(default)]
    once: bool,
    #[serde(default)]
    paused: bool,
    pattern: Option<OneOrMany<String>>,
}

/// `create_autocmd` options; `callback` and `agent` are read by hand.
struct AutocmdOpts {
    callback: Function,
    agent: Option<UserDataRef<LuaAgent>>,
    once: bool,
    paused: bool,
    patterns: Option<Vec<String>>,
}

impl FromLua for AutocmdOpts {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        let Value::Table(opts) = &value else {
            return Err(table_expected(&value, CREATE_OPTS_TYPE));
        };
        let callback = opts.get(CALLBACK_KEY)?;
        let agent = opts.get(AGENT_KEY)?;
        let fields: AutocmdFields = from_lua_data(value)?;
        Ok(Self {
            callback,
            agent,
            once: fields.once,
            paused: fields.paused,
            patterns: fields.pattern.map(|OneOrMany(patterns)| patterns),
        })
    }
}

/// `exec_autocmds` options. `data` is any Lua value and is passed on as is,
/// so neither key goes through a whole-table decode.
#[derive(Default)]
struct ExecOpts {
    pattern: Option<String>,
    data: Value,
}

impl FromLua for ExecOpts {
    fn from_lua(value: Value, _: &Lua) -> LuaResult<Self> {
        let Value::Table(opts) = &value else {
            return Err(table_expected(&value, EXEC_OPTS_TYPE));
        };
        let pattern = from_lua(opts.get(PATTERN_KEY)?).map_err(|error| {
            mlua::Error::runtime(format!("{PATTERN_KEY}: {}", error_text(&error)))
        })?;
        Ok(Self {
            pattern,
            data: opts.get(DATA_KEY)?,
        })
    }
}

/// Listen for one or more events. Returns an id you can pass to
/// `del_autocmd` later to remove the listener.
///
/// Every callback runs as its own task, called as `callback(ev, ctx)`: it
/// can await, and it never blocks the event that fired it. `ev` is
/// `{ id, event, match, data, agent }`.
///
/// Agent events fire for every agent, children included: `"TurnStart"`,
/// `"TurnEnd"`, `"AgentIdle"`, `"ConfigChanged"`, `"AgentClosed"`,
/// `"ToolStart"`, `"ToolDone"`, `"CompactionStarted"` and `"CompactionDone"`.
/// Their `ev.agent` is the agent's handle (nil once it has left the graph),
/// `ctx` is a trusted context pinned to it, and `ev.data` carries `agent_id`,
/// `session_id` and `parent_id` (nil for a root, so `if ev.data.parent_id then
/// return end` keeps a listener on roots). `"TurnStart"` adds `turn_id`,
/// `text` (the message that started the turn, empty when child results or the
/// mailbox started it), `origin` and `selection`; `"TurnEnd"` carries the same fields as
/// `AgentTurn:result` plus `reason`, `cost`, `list_cost`, `context_size`,
/// `context_window`, `num_turns` and `started`, which is false for a turn that
/// ended before it ran, like a queued message the user deleted. Such a turn
/// had no `"TurnStart"`; `"AgentIdle"` fires once work (a turn,
/// a compaction) settled, not after a config change alone, and adds `settled`;
/// `"ConfigChanged"` adds `generation`, `selection` and `mode` (a `selection`
/// is the model as `Agent:config` reports it);
/// `"AgentClosed"` adds `lifecycle`. Tool events add `tool_id`, `tool`, `cwd` (the
/// agent's working directory, against which its tools resolve relative paths),
/// and `parent_tool_id` for a call that another call made, such as one in a `batch`
/// (so `if ev.data.parent_tool_id then return end` keeps a listener on the calls
/// of the model);
/// `"ToolStart"` adds `summary`, the tool's header summary, which may span
/// several lines (a one-line header takes the first);
/// `"ToolDone"` adds `is_error` and `bytes`, the size of the text the model
/// reads, or for a call that another call made, of the text that frontends show. A call that ran also has `input` (the input the tool received) and
/// `duration_ms` (the execution alone, without the wait for a permission or a
/// file lock). A call that never started, like a denied one, has neither.
/// `background` is true for a call that ended in the background, after its turn
/// went on without it. The calls that it made have only their `parent_tool_id`.
/// A call that a cancel interrupts in the TUI fires no `"ToolDone"`.
/// `"CompactionStarted"` fires when any compaction begins (manual, automatic
/// or before a turn; it replaces `"AutoCompacting"`) and adds `strategy`,
/// `context_size` and `context_window`.
/// `"CompactionDone"` adds `status` (`"completed"`, `"failed"` or
/// `"cancelled"`). A completed one adds `context_size` and `messages`, the
/// history the compaction installed, in the shape `Agent:history` returns; a
/// failed one adds `error`.
/// `"AgentViewChanged"` comes from the interactive frontend, once for each
/// change to what a chat shows. Its `ev.data` is the view itself, as
/// `makima.ui.agent_view` returns it in `view`; a chat that goes away fires
/// once more with `closed = true`.
///
/// Host events with no agent, where `ctx` is nil: `"SessionReset"`,
/// `"SessionFocusChanged"`, `"SessionStatusChanged"`, `"SessionViewChanged"`,
/// `"SessionCwdChanged"`, `"ProviderChanged"`,
/// `"SessionPickerRequested"`, `"SplashShown"`, `"SplashHidden"`,
/// `"StoreChanged"` and `"PluginsLoaded"`. `"SessionReset"` and `"SessionFocusChanged"` carry
/// `data.session_id`: the session left behind, and the one now focused, which
/// also has `data.previous_session_id` except on initial startup.
/// `"SessionStatusChanged"` carries `data.session_id`, `data.title`,
/// `data.focused`, and `data.status` and `data.previous` (`"working"`,
/// `"needs_input"` or `"idle"`). In a ukai thread `"SessionFocusChanged"` fires whenever a
/// client opens the thread or comes back to it, and no other event tells of a
/// change of its status: `"SessionStatusChanged"`, `"SessionReset"`,
/// `"SessionCwdChanged"`, `"SplashShown"` and `"SplashHidden"` come from the
/// makima TUI alone. `"TurnEnd"` fires everywhere. `"SessionViewChanged"` fires once
/// for each change to what the interactive frontend shows for a session, and its `ev.data` is the view,
/// as `makima.ui.session_view` returns it; a session that closes fires once
/// more with `closed = true`, after its chats' closed views.
/// `"SessionCwdChanged"` carries `data.cwd`, the session's new working
/// directory, after `/cd` moves it. `"StoreChanged"` carries `data.registry`
/// and, for registrations, `data.key`. `"PluginsLoaded"` fires once after
/// every `init.lua` and bundled plugin has loaded (again after each config
/// reload, which loads them again) and carries `data.plugins`, the names of
/// the bundled plugins loaded. Init files run before bundled plugins, so a
/// registration where the last one wins is overridden by the bundled plugin
/// unless it is made in a `"PluginsLoaded"` callback, as with the bundled
/// `model_labels` plugin's `makima.ui.set_assistant_label` policy. Plugins can fire their own events with
/// `exec_autocmds`.
///
/// @param event string|string[] Event name or list of names.
/// @param opts table Options:
///   `callback` (function) called as `callback(ev, ctx)`.
///   `agent` (Agent) only fire for this agent's events.
///   `once` (boolean) remove the handler after it fires once (default false).
///   `pattern` (string|string[]) only fire when the pattern matches. `"*"` matches everything. Omit to match all.
///   `paused` (boolean) start paused, see `set_autocmd_paused` (default false).
/// @return (integer|nil, string|nil) Autocmd id. Returns nil and an error when called from a delegated tool handler.
/// @example
/// makima.api.create_autocmd("TurnEnd", {
///   callback = function(ev, ctx)
///     if ev.data.parent_id then
///       return
///     end
///     makima.log.info("root turn ended: " .. ev.data.status)
///   end,
/// })
#[lua_fn]
fn create_autocmd(
    lua: &Lua,
    #[ctx] pending: PendingAutocmdStore,
    #[ctx] plugin: Arc<str>,
    event: Value,
    opts: AutocmdOpts,
) -> LuaResult<Pair<u64>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let events = event_names(event)?;
    let entry = AutocmdEntry::new(
        next_autocmd_id(),
        opts.callback,
        Arc::clone(&plugin),
        opts.once,
        opts.patterns,
        opts.agent.map(|agent| agent.listen(lua)),
    );
    entry.set_paused(opts.paused);
    let id = entry.id;
    let register = |store: &mut AutocmdStore| {
        for event in events {
            store.register(event, entry.clone());
        }
    };
    if crate::runtime::loading_plugin_is(lua, &plugin) {
        register(&mut pending.lock_unpoisoned());
    } else {
        register(
            &mut *lua
                .app_data_mut::<AutocmdStore>()
                .ok_or_else(|| mlua::Error::runtime("autocmd store not initialized"))?,
        );
    }
    Ok((Some(id), None))
}

/// Remove a previously registered autocmd and cancel its running callbacks.
/// Does nothing if the {id} does not exist.
///
/// @param id integer Id returned by `create_autocmd`.
/// @return
/// @example
/// makima.api.del_autocmd(id)
#[lua_fn]
fn del_autocmd(
    lua: &Lua,
    #[ctx] pending: PendingAutocmdStore,
    #[ctx] plugin: Arc<str>,
    id: u64,
) -> LuaResult<()> {
    if crate::runtime::loading_plugin_is(lua, &plugin) {
        pending.lock_unpoisoned().remove(id);
    } else if let Some(mut store) = lua.app_data_mut::<AutocmdStore>() {
        store.remove(id);
    }
    Ok(())
}

/// Pause or resume one of the plugin's autocmds. A paused autocmd stays
/// registered but never fires, so the host builds no `ev` and starts no
/// callback for it. Tool handlers cannot create autocmds, but they can
/// pause and resume the ones their plugin made, so a listener needed only
/// while a tool runs can be made paused at load and resumed by the tool.
/// Does nothing if the {id} does not exist or belongs to another plugin.
///
/// @param id integer Id returned by `create_autocmd`.
/// @param paused boolean True to pause, false to resume.
/// @return
/// @example
/// local id = makima.api.create_autocmd("ToolDone", { paused = true, callback = on_done })
/// makima.api.set_autocmd_paused(id, false)
#[lua_fn]
fn set_autocmd_paused(
    lua: &Lua,
    #[ctx] pending: PendingAutocmdStore,
    #[ctx] plugin: Arc<str>,
    id: u64,
    paused: bool,
) -> LuaResult<()> {
    if crate::runtime::loading_plugin_is(lua, &plugin) {
        pending.lock_unpoisoned().set_paused(&plugin, id, paused);
    } else if let Some(store) = lua.app_data_ref::<AutocmdStore>() {
        store.set_paused(&plugin, id, paused);
    }
    Ok(())
}

/// Fire one or more events manually. Each matching callback starts as its
/// own task; none has run yet when this function returns.
///
/// @param event string|string[] Event name or list of names to fire.
/// @param opts table? Options:
///   `pattern` (string) passed to callbacks as `ev.match`.
///   `data` (any) arbitrary value passed as `ev.data`.
/// @return
/// @example
/// makima.api.exec_autocmds("MyEvent", {
///   pattern = "init",
///   data = { msg = "hello" },
/// })
#[lua_fn]
fn exec_autocmds(
    lua: &Lua,
    #[ctx] pending: PendingAutocmdStore,
    #[ctx] plugin: Arc<str>,
    event: Value,
    opts: Option<ExecOpts>,
) -> LuaResult<()> {
    let events = event_names(event)?;
    let ExecOpts { pattern, data } = opts.unwrap_or_default();
    for event in events {
        if crate::runtime::loading_plugin_is(lua, &plugin) {
            let snapshot = {
                let mut store = pending.lock_unpoisoned();
                snapshot(&mut store, &event, pattern.as_deref(), None)
            };
            dispatch_snapshot(
                lua,
                &event,
                pattern.as_deref(),
                EventData::Plugin(data.clone()),
                None,
                snapshot,
            )?;
        } else {
            dispatch(
                lua,
                &event,
                pattern.as_deref(),
                EventData::Plugin(data.clone()),
                None,
            );
        }
    }
    Ok(())
}

lua_table! {
    extend "makima.api" => pub(crate) fn add_autocmd_methods(pending: PendingAutocmdStore, plugin: Arc<str>), DOCS [
        create_autocmd(pending, plugin), del_autocmd(pending, plugin),
        set_autocmd_paused(pending, plugin), exec_autocmds(pending, plugin),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::util::command::UiAction;
    use crate::bundle::BUNDLE;
    use crate::orchestration::OrchestrationServices;
    use crate::test_support::{HANG_GUARD, block_on_bounded, spawn_host_for_tests};
    use makima_agent::actor::EffectiveAgentConfig;
    use makima_agent::agent::RunSettings;
    use makima_agent::manager::ResidentAgent;
    use makima_agent::test_util::MockBackend;
    use makima_agent::tools::ToolContext;
    use makima_agent::tools::test_support::stub_ctx;
    use makima_agent::{ActorBackend, AgentMode, ManagerError};
    use makima_commands::CommandInvocation;
    use std::path::PathBuf;
    use test_case::test_case;

    const PLUGIN: &str = "owner";
    const EVENT: &str = "TurnEnd";
    const OBSERVER: &str = "independent-observer";
    const CALLBACK_GATE: &str = "/callback-gate";
    const STALE_REJECTED: &str = "stale callback rejected";
    const FRESH_CLOSED: &str = "fresh callback closed replacement";

    struct CallbackTarget(TrustedTarget);

    impl OrchestrationServices for CallbackTarget {
        fn resolve_target(
            &self,
            _: Option<&CommandInvocation>,
        ) -> Result<Option<TrustedTarget>, String> {
            Ok(Some(self.0.clone()))
        }

        fn template(&self, target: &AgentRef) -> Result<ToolContext, String> {
            assert!(self.0.target.same_manager(target));
            assert_eq!(self.0.target.id(), target.id());
            Ok(self.0.template.clone())
        }
    }

    #[test_case(EVENT; "turn_end")]
    fn queued_callback_cannot_close_replacement_but_fresh_invocation_can(event: &str) {
        block_on_bounded(async {
            let template = stub_ctx(&AgentMode::Build);
            let config = EffectiveAgentConfig::new(
                RunSettings {
                    provider: Arc::clone(&template.provider),
                    model: (*template.model).clone(),
                    thinking: template.opts.thinking,
                    fast: template.opts.fast,
                    workflow: false,
                },
                AgentMode::Build,
            )
            .with_mode_def(Some(template.modes.current(&AgentMode::Build)));
            let manager = AgentManagerHandle::new(Default::default()).unwrap();
            let agent = manager
                .create_root_with_config(Some(config.clone()), Vec::new(), None, |_| {
                    Ok::<Box<dyn ActorBackend>, String>(Box::new(MockBackend::STRICT))
                })
                .await
                .unwrap();
            let old = agent.incarnation().unwrap();
            let (events, host) = spawn_host_for_tests(BUNDLE, &[]);
            events.install_orchestration_services(Arc::new(CallbackTarget(TrustedTarget {
                target: agent.clone(),
                template,
            })));
            host.host().load_source(PLUGIN, "").unwrap();
            host.host()
                .load_source(
                    OBSERVER,
                    &format!(
                        r#"
                local durable
                assert(makima.api.create_autocmd({event:?}, {{
                    callback = function(ev, ctx)
                        assert(ctx ~= nil)
                        if ev.data.fresh then
                            assert(durable:id() == ev.agent:id())
                            assert(durable:close(ctx))
                            makima.notify({FRESH_CLOSED:?})
                            return
                        end
                        durable = ev.agent
                        assert(durable ~= nil)
                        assert(makima.ui.open_editor({CALLBACK_GATE:?}) == 0)
                        local closed, err = durable:close(ctx)
                        assert(closed == nil and err == ev.data.expected_error, err)
                        makima.notify({STALE_REJECTED:?})
                    end,
                }}))
            "#,
                    ),
                )
                .unwrap();
            let actions = host.host().ui_action_rx();
            events.fire_agent_autocmd(
                event,
                agent.clone(),
                serde_json::json!({
                    "expected_error": ManagerError::StaleIncarnation(agent.id()).to_string(),
                }),
            );
            let UiAction::OpenEditor {
                target,
                path,
                reply_tx: release,
            } = actions.recv_timeout(HANG_GUARD).unwrap()
            else {
                panic!("callback did not reach its suspension gate");
            };
            assert_eq!(target.unwrap().id(), agent.id());
            assert_eq!(path, PathBuf::from(CALLBACK_GATE));
            host.host().unload(PLUGIN).unwrap();
            manager.detach_incarnation(&old).unwrap();
            let replacement = manager
                .ensure_resident_with(agent.id(), |_| async {
                    Ok(ResidentAgent {
                        backend: Box::new(MockBackend::STRICT),
                        config,
                        shared_messages: None,
                        start: None,
                        initialize: None,
                    })
                })
                .await
                .unwrap();
            let before = manager.journal().checkpoint_snapshot().unwrap();
            release.send(0).unwrap();
            assert!(matches!(
                actions.recv_timeout(HANG_GUARD).unwrap(),
                UiAction::Notice { text: message, .. } if message == STALE_REJECTED
            ));
            replacement.validate_live().unwrap();
            let after = manager.journal().checkpoint_snapshot().unwrap();
            assert_eq!(after.revision, before.revision);
            assert_eq!(after.seq, before.seq);
            assert_eq!(after.state, before.state);
            assert_eq!(after.agent_revisions, before.agent_revisions);

            events.fire_agent_autocmd(event, agent.clone(), serde_json::json!({ "fresh": true }));
            assert!(matches!(
                actions.recv_timeout(HANG_GUARD).unwrap(),
                UiAction::Notice { text: message, .. } if message == FRESH_CLOSED
            ));
            assert!(!manager.is_live(agent.id()));
            assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
        });
    }

    /// A `once` entry fired, or an agent-filtered one whose agent closed,
    /// leaves the store while its callback still runs; unloading its plugin
    /// still cancels that callback.
    #[test_case(true ; "once_entry")]
    #[test_case(false ; "closed_agent_entry")]
    fn unload_cancels_callbacks_of_entries_that_left(once: bool) {
        let lua = Lua::new();
        let agent = AgentFilter {
            manager: 0,
            agent: AgentId::generate(),
        };
        let entry = AutocmdEntry::new(
            next_autocmd_id(),
            lua.create_function(|_, ()| Ok(())).unwrap(),
            Arc::from(PLUGIN),
            once,
            None,
            (!once).then_some(agent),
        );
        let running = entry.cancel.clone();
        let mut store = AutocmdStore::default();
        store.register(EVENT.into(), entry);
        let started = if once {
            snapshot(&mut store, EVENT, None, None)
        } else {
            let started = store.listeners[EVENT].clone();
            store.retire_agent(agent);
            started
        };
        assert!(store.listeners.values().all(Vec::is_empty));
        store.revoke_plugin(PLUGIN);
        assert!(running.is_cancelled());
        drop(started);
    }

    #[test_case(None, None => true ; "no_patterns_no_fired")]
    #[test_case(None, Some("x") => true ; "no_patterns_with_fired")]
    #[test_case(Some(&["*"]), None => true ; "wildcard_no_fired")]
    #[test_case(Some(&["a", "*"]), Some("z") => true ; "wildcard_among_others")]
    #[test_case(Some(&["a", "b"]), Some("b") => true ; "fired_in_patterns")]
    #[test_case(Some(&["a", "b"]), Some("c") => false ; "fired_not_in_patterns")]
    #[test_case(Some(&["a"]), None => false ; "patterns_but_no_fired")]
    fn match_rule(patterns: Option<&[&str]>, fired: Option<&str>) -> bool {
        let owned = patterns.map(|ps| ps.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>());
        pattern_matches(owned.as_deref(), fired)
    }
}
