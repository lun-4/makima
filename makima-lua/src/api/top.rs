//! Top-level entries directly on the `makima` global: `defer_fn` (a
//! UI-scoped timer for "run this after N ms, not tied to my task") and
//! `notify` (a one-line notice whose default any plugin can swap via
//! `makima.set_notify_handler`).

use makima_domain::LockExt;
use std::collections::BTreeMap;
use std::fmt;
use std::mem;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use makima_agent::AgentRef;
use makima_domain::id::MakimaId;
use makima_lua_macro::{lua_class, lua_fn, lua_table};
use mlua::{Function, Lua, RegistryKey, Result as LuaResult, Value};
use serde::de::{self, Unexpected, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::agent_errors::AgentApiError;
use crate::api::registry::{LiveDuringLoad, release_keys};
use crate::api::timer::require_trusted_authority;
use crate::api::ui::toast::registering_copy;
use crate::api::util::command::{UiAction, ui_send};
use crate::api::util::lua_serde::{LuaJson, from_lua_serde, into_lua_serde};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::orchestration::plugin_authority;
use crate::runtime::{
    DeferQueue, DeferredCallback, TaskScope, bind_plugin_owner, calling_agent,
    committed_plugin_generation, deny_delegated_registration, in_delegated_tool,
    loading_plugin_generation, lock_cell, validate_plugin_effect,
};

const HOST_NOTICE_SOURCE: &str = "makima";
/// Neovim's `vim.log.levels`.
const LOG_TRACE: u64 = 0;
const LOG_INFO: u64 = 2;
const LOG_WARN: u64 = 3;
const LOG_ERROR: u64 = 4;
const LOG_OFF: u64 = 5;
const LEVEL_TRACE: &str = "trace";
const LEVEL_DEBUG: &str = "debug";
const LEVEL_INFO: &str = "info";
const LEVEL_WARN: &str = "warn";
const LEVEL_ERROR: &str = "error";
const LEVEL_NAMES: &[&str] = &[
    LEVEL_TRACE,
    LEVEL_DEBUG,
    LEVEL_INFO,
    LEVEL_WARN,
    LEVEL_ERROR,
];
const LEVEL_EXPECTED: &str = "a level name or a vim.log.levels number from 0 to 5";

/// The one `makima.notify` override for the whole process. `create_makima_global`
/// runs per plugin load, so an override stored on the `makima` table itself would
/// only ever reach the plugin that installed it. The owner's name and load
/// generation ride along so [`clear_notify_handler`] can hand the slot back
/// when that plugin is unloaded, and a reload keeps only the committed copy's
/// handler, instead of leaving everyone calling into a dead env.
#[derive(Default)]
pub(crate) struct NotifyHandler(Mutex<NotifySlot>);

#[derive(Default)]
struct NotifySlot {
    current: Option<InstalledHandler>,
    /// What a loading copy's first change to the slot replaced: a failed
    /// load puts it back, a committed one releases it.
    displaced: Option<DisplacedHandler>,
}

struct InstalledHandler {
    plugin: Arc<str>,
    generation: Option<u64>,
    key: RegistryKey,
}

struct DisplacedHandler {
    plugin: Arc<str>,
    generation: u64,
    handler: Option<InstalledHandler>,
}

impl DisplacedHandler {
    fn is_load(&self, plugin: &str, generation: u64) -> bool {
        &*self.plugin == plugin && self.generation == generation
    }
}

/// How serious a notice is. A notice without one is `Info`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NoticeLevel {
    #[default]
    Info,
    Warn,
    Error,
}

impl NoticeLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Info => LEVEL_INFO,
            Self::Warn => LEVEL_WARN,
            Self::Error => LEVEL_ERROR,
        }
    }
}

from_lua_serde!(NoticeLevel);
into_lua_serde!(NoticeLevel);

/// The level `makima.notify` takes: a name, or a number from Neovim's
/// `vim.log.levels`, so `vim.notify` calls carry over. Trace and debug show
/// as info; `None` is OFF, which drops the notice.
struct NotifyLevel(Option<NoticeLevel>);

impl<'de> Deserialize<'de> for NotifyLevel {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(NotifyLevelVisitor)
    }
}

struct NotifyLevelVisitor;

impl Visitor<'_> for NotifyLevelVisitor {
    type Value = NotifyLevel;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(LEVEL_EXPECTED)
    }

    fn visit_u64<E: de::Error>(self, level: u64) -> Result<NotifyLevel, E> {
        let level = match level {
            LOG_TRACE..=LOG_INFO => NoticeLevel::Info,
            LOG_WARN => NoticeLevel::Warn,
            LOG_ERROR => NoticeLevel::Error,
            LOG_OFF => return Ok(NotifyLevel(None)),
            _ => return Err(E::invalid_value(Unexpected::Unsigned(level), &self)),
        };
        Ok(NotifyLevel(Some(level)))
    }

    fn visit_i64<E: de::Error>(self, level: i64) -> Result<NotifyLevel, E> {
        match u64::try_from(level) {
            Ok(level) => self.visit_u64(level),
            Err(_) => Err(E::invalid_value(Unexpected::Signed(level), &self)),
        }
    }

    fn visit_str<E: de::Error>(self, name: &str) -> Result<NotifyLevel, E> {
        let level = match name {
            LEVEL_TRACE | LEVEL_DEBUG | LEVEL_INFO => NoticeLevel::Info,
            LEVEL_WARN => NoticeLevel::Warn,
            LEVEL_ERROR => NoticeLevel::Error,
            _ => return Err(E::unknown_variant(name, LEVEL_NAMES)),
        };
        Ok(NotifyLevel(Some(level)))
    }
}

from_lua_serde!(NotifyLevel);

/// `makima.notify` options: `title` labels the notice, the rest reaches the
/// handler untouched.
#[derive(Serialize, Deserialize)]
struct NotifyOpts {
    title: Option<String>,
    key: Option<String>,
    timeout_ms: Option<u64>,
    session_id: Option<String>,
    agent_id: Option<String>,
    turn_id: Option<String>,
    #[serde(flatten)]
    extra: BTreeMap<String, LuaJson>,
}

from_lua_serde!(NotifyOpts);
into_lua_serde!(NotifyOpts);

/// A notice the host raises itself. It reaches `makima.notify` from plugin
/// `makima`, with its fields and the session it is about in the opts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostNotice {
    pub text: String,
    pub level: NoticeLevel,
    pub key: Option<String>,
    pub agent_id: Option<String>,
    /// The turn the notice is about.
    pub turn_id: Option<String>,
    pub timeout_ms: Option<u64>,
}

/// Run {callback} after {ms} milliseconds, on the Lua thread and outside
/// any task scope. The timer does not hang off the caller's cancel token
/// or the 60 second `async.run` deadline, so the callback still fires
/// once the tool call that scheduled it is over. That is what a window
/// needs to close itself, and the difference from `makima.async.sleep`.
///
/// You get back a handle. Its `:stop()` cancels a callback that has not
/// fired yet, which is how you debounce: schedule, then stop and
/// reschedule on every new event. An error raised by the callback is
/// logged and dropped, since nobody is waiting for a result. Delegated tool
/// tasks, including their async children, cannot schedule deferred callbacks.
///
/// @param callback function Called with no arguments.
/// @param ms integer Delay in milliseconds. Zero fires on the next tick.
/// @return makima.Timer|nil Handle with `:stop()` to cancel before it fires.
/// @return string|nil Error on failure.
/// @example
/// -- A window that closes itself 4 seconds later:
/// local buf = makima.ui.buf({ scratch = true })
/// buf:line("copied!")
/// local win = makima.ui.open_win(buf, { split = "right", width = 20, height = 3 })
/// makima.defer_fn(function() win:close() end, 4000)
///
/// -- Repaint only after the user has stopped typing for half a second:
/// local pending
/// local function repaint_soon()
///   if pending then
///     pending:stop()
///   end
///   pending = makima.defer_fn(repaint, 500)
/// end
#[lua_fn]
fn defer_fn(
    lua: &Lua,
    #[ctx] plugin: Arc<str>,
    callback: Function,
    ms: u64,
) -> LuaResult<Pair<Timer>> {
    try_pair!(require_trusted_authority(lua));
    let queue = try_pair!(
        lua.app_data_ref::<DeferQueue>()
            .ok_or("defer queue not initialized")
    );
    let func = try_pair!(lua.create_registry_value(callback));
    let cancel = Arc::new(AtomicBool::new(false));
    if let Err(rejected) = queue.push(DeferredCallback {
        func,
        delay: Duration::from_millis(ms),
        plugin,
        cancel: Arc::clone(&cancel),
    }) {
        // Reclaim the registry slot, the runtime never got the callback.
        release_keys(lua, [rejected.func]);
        return Ok(err_pair("defer queue closed"));
    }
    Ok((Some(Timer { cancel }), None))
}

/// Handle returned by `makima.defer_fn`. The runtime reads the flag once the
/// timer goes off, so flipping it before then skips the callback entirely.
pub(crate) struct Timer {
    cancel: Arc<AtomicBool>,
}

/// Cancel the pending callback. Safe to call more than once, and does
/// nothing once the callback has already run.
///
/// @return
/// @example
/// local h = makima.defer_fn(function() rebuild() end, 300)
/// h:stop()
#[lua_fn]
fn stop(_lua: &Lua, this: &Timer) -> LuaResult<()> {
    this.cancel.store(true, Ordering::Release);
    Ok(())
}

lua_class! {
    /// Handle returned by `makima.defer_fn`. Its `:stop()` cancels the
    /// callback before it fires, which is what debouncing is built on.
    "makima.Timer" => Timer, TIMER_DOCS [stop]
}

/// Show a one line notice. By default the notice goes to the frontend,
/// with `{opts.title}` in front of the message when you pass one: the TUI
/// logs it, and a run with no UI, such as `makima --print` or the sdk,
/// writes it to stderr.
///
/// There is one handler for the whole process. Once a plugin calls
/// `makima.set_notify_handler`, notices from every plugin go through it,
/// and so do the TUI's own, with `session_id` naming their session.
/// That is how a UI plugin turns notices into stacked toasts without
/// any of the callers knowing about it.
///
/// The level also takes Neovim's `vim.log.levels` numbers, so a
/// `vim.notify` call works as is: 0 (TRACE), 1 (DEBUG) and 2 (INFO) show as
/// info, 3 as warn and 4 as error. 5 (OFF) drops the notice.
///
/// @param msg string Notice text.
/// @param level string|integer? Optional. "info" (the default), "warn" or "error"; "trace" and "debug" show as info. Or a `vim.log.levels` number from 0 to 5. Any other value raises an error.
/// @param opts table? Optional. `title` (string) labels the notice. `key` (string), `timeout_ms` (integer), `session_id` (string), `agent_id` (string) and `turn_id` (string) are hints for the handler. Other keys reach the handler untouched.
/// @return (boolean|nil, string|nil) true, or nil and an error when the calling invocation has expired.
/// @example
/// makima.notify("saved!")
/// makima.notify("build failed", "error", { title = "make" })
#[lua_fn]
fn notify(
    lua: &Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    #[ctx] plugin: Arc<str>,
    msg: String,
    level: Option<NotifyLevel>,
    opts: Option<NotifyOpts>,
) -> LuaResult<Pair<bool>> {
    try_pair!(validate_plugin_effect(lua));
    let Some(level) = level.map_or(Some(NoticeLevel::default()), |NotifyLevel(level)| level) else {
        return Ok((Some(true), None));
    };
    let caller = calling_agent(lua);
    try_pair!(deliver_notice(
        lua,
        tx.as_ref(),
        &plugin,
        caller,
        msg,
        level,
        opts
    ));
    Ok((Some(true), None))
}

/// A host warning, delivered like `makima.notify` from the host itself.
pub(crate) fn warn_host(lua: &Lua, msg: String) {
    tracing::warn!("{msg}");
    deliver_host(lua, msg, NoticeLevel::Warn, None);
}

/// [`warn_host`] about one session. It replaces only an open notice with the
/// same {key}.
pub(crate) fn warn_session(lua: &Lua, session_id: Option<MakimaId>, key: &str, text: String) {
    let Some(session_id) = session_id else {
        return warn_host(lua, text);
    };
    tracing::warn!("{text}");
    let notice = HostNotice {
        text,
        level: NoticeLevel::Warn,
        key: Some(key.to_owned()),
        agent_id: None,
        turn_id: None,
        timeout_ms: None,
    };
    deliver_host_notice(lua, session_id.to_string(), notice);
}

/// Delivers a frontend's {notice} about session {session_id}.
pub(crate) fn deliver_host_notice(lua: &Lua, session_id: String, notice: HostNotice) {
    let opts = NotifyOpts {
        title: None,
        key: notice.key,
        timeout_ms: notice.timeout_ms,
        session_id: Some(session_id),
        agent_id: notice.agent_id,
        turn_id: notice.turn_id,
        extra: BTreeMap::new(),
    };
    deliver_host(lua, notice.text, notice.level, Some(opts));
}

fn deliver_host(lua: &Lua, msg: String, level: NoticeLevel, opts: Option<NotifyOpts>) {
    let tx = lua
        .app_data_ref::<flume::Sender<UiAction>>()
        .map(|tx| tx.clone());
    if let Err(error) = deliver_notice(lua, tx.as_ref(), HOST_NOTICE_SOURCE, None, msg, level, opts)
    {
        tracing::warn!(%error, "host notice failed");
    }
}

fn deliver_notice(
    lua: &Lua,
    tx: Option<&flume::Sender<UiAction>>,
    plugin: &str,
    caller: Option<AgentRef>,
    msg: String,
    level: NoticeLevel,
    opts: Option<NotifyOpts>,
) -> LuaResult<()> {
    let title = opts.as_ref().and_then(|opts| opts.title.clone());
    let handler_fn = lua.app_data_ref::<NotifyHandler>().and_then(|slot| {
        let guard = locked(&slot);
        let installed = guard.current.as_ref()?;
        Some((
            Arc::clone(&installed.plugin),
            installed.generation,
            lua.registry_value::<Function>(&installed.key).ok()?,
        ))
    });
    if let Some((owner_plugin, generation, func)) = handler_fn {
        // Trusted plugin code installed the handler, so it keeps that
        // authority when a delegated tool notifies; its own timers must work.
        // A handler from a copy still loading runs unbound, so what it
        // registers belongs to that copy and goes if its load fails.
        let scope = TaskScope::detached(lua);
        lock_cell(scope.handle()).caller = caller;
        let owner = plugin_authority(lua, owner_plugin.clone());
        if owner.is_alive() && generation == committed_plugin_generation(lua, &owner_plugin) {
            bind_plugin_owner(lua, owner_plugin, owner)?;
        }
        // A handler that declines with `false`, or a broken one, must not
        // swallow the message, so both fall through to the default.
        match func.call::<Value>((msg.clone(), level, opts)) {
            Ok(Value::Boolean(false)) => {}
            Ok(_) => return Ok(()),
            Err(e) => {
                tracing::warn!(error = %e, "makima.notify handler failed; falling through to the default");
            }
        }
    }
    let text = match title {
        Some(title) => format!("{title}: {msg}"),
        None => msg,
    };
    if ui_send(
        tx,
        UiAction::Notice {
            text: text.clone(),
            level,
        },
    )
    .is_err()
    {
        tracing::info!(plugin = %plugin, level = level.as_str(), "{text}");
    }
    Ok(())
}

/// Install the handler that every `makima.notify` call in the process goes
/// through, in place of the default notice. Pass `nil` to put the default
/// back.
///
/// The handler gets the message, the level name ("info" when the caller
/// gave none) and the caller's opts. It runs on the Lua thread, so keep it
/// short and hand real work to `makima.async.run`. A handler that returns
/// `false` declines the notice, and the default sends it to the frontend
/// instead; any other return value means the handler took it. If the
/// handler raises an error, the error is logged and the default runs too,
/// so the user still sees the notice. Unloading the plugin that installed
/// the handler also restores the default.
///
/// The handler runs for the agent whose code gave the notice, so a window it
/// opens goes to the tab of that agent, or nowhere if the tab is closed. Use
/// `makima.ui.toast` to show a notice whichever tab is on screen.
///
/// @param handler function|nil Handler `function(msg, level, opts?)`, or nil. Return `false` from it to decline a notice.
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler.
/// @example
/// makima.set_notify_handler(function(msg, level, opts)
///   local toast = makima.ui.toast({ body = msg, level = level, title = opts and opts.title })
///   if not toast then
///     return false
///   end
/// end)
#[lua_fn]
fn set_notify_handler(lua: &Lua, #[ctx] plugin: Arc<str>, handler: Value) -> LuaResult<Pair<bool>> {
    if in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(validate_plugin_effect(lua));
    install_notify_handler(lua, plugin, handler)?;
    Ok((Some(true), None))
}

/// Install a `makima.notify` override into the shared slot. Reached both by
/// `set_notify_handler` and by the `makima.notify = fn` sugar that the `makima`
/// global's `__newindex` routes here.
/// The assignment form can only report errors by raising, so a delegated
/// caller gets a raised error here rather than a `(nil, err)` pair.
pub(crate) fn install_notify_handler(lua: &Lua, plugin: Arc<str>, handler: Value) -> LuaResult<()> {
    deny_delegated_registration(lua)?;
    // Validate the argument before touching the slot: a wrong-typed
    // handler must not silently clear a previously installed one.
    let loading = loading_plugin_generation(lua, &plugin);
    let installed = match handler {
        Value::Nil => None,
        Value::Function(f) => Some(InstalledHandler {
            generation: registering_copy(lua, &plugin),
            key: lua.create_registry_value(f)?,
            plugin: Arc::clone(&plugin),
        }),
        _ => {
            return Err(mlua::Error::runtime(
                "set_notify_handler expects a function or nil",
            ));
        }
    };
    let slot = lua
        .app_data_ref::<NotifyHandler>()
        .ok_or_else(|| mlua::Error::runtime("notify handler slot not initialized"))?;
    let mut guard = locked(&slot);
    let old = mem::replace(&mut guard.current, installed);
    let released = match loading {
        Some(generation) if guard.displaced.is_none() => {
            guard.displaced = Some(DisplacedHandler {
                plugin,
                generation,
                handler: old,
            });
            None
        }
        _ => old,
    };
    drop(guard);
    drop(slot);
    release_keys(lua, released.map(|handler| handler.key));
    Ok(())
}

fn locked(slot: &NotifyHandler) -> MutexGuard<'_, NotifySlot> {
    slot.0.lock_unpoisoned()
}

/// Hand the slot back when {plugin} is unloaded. Its handler closes over an
/// env that is going away, and nobody else knows to clean up after it.
pub(crate) fn clear_notify_handler(lua: &Lua, plugin: &str) {
    let taken = lua.app_data_mut::<NotifyHandler>().map(|mut handler| {
        let slot = handler.slot_mut();
        let displaced = slot
            .displaced
            .take_if(|displaced| &*displaced.plugin == plugin)
            .and_then(|displaced| displaced.handler);
        let current = slot.current.take_if(|current| &*current.plugin == plugin);
        [displaced, current]
    });
    release_keys(
        lua,
        taken
            .into_iter()
            .flatten()
            .flatten()
            .map(|handler| handler.key),
    );
}

impl NotifyHandler {
    fn slot_mut(&mut self) -> &mut NotifySlot {
        self.0.get_mut().unwrap_or_else(PoisonError::into_inner)
    }
}

impl LiveDuringLoad for NotifyHandler {
    /// Puts back the handler the failed load replaced, and drops the one it
    /// installed. A handler another plugin installed since then stays.
    fn abort_load(&mut self, plugin: &str, generation: u64) -> Vec<RegistryKey> {
        let slot = self.slot_mut();
        let Some(displaced) = slot
            .displaced
            .take_if(|displaced| displaced.is_load(plugin, generation))
        else {
            return Vec::new();
        };
        let candidate_holds = slot.current.as_ref().is_none_or(|current| {
            &*current.plugin == plugin && current.generation == Some(generation)
        });
        let dropped = if candidate_holds {
            mem::replace(&mut slot.current, displaced.handler)
        } else {
            displaced.handler
        };
        dropped.into_iter().map(|handler| handler.key).collect()
    }

    /// Drops the handler an older copy installed, and the one the committing
    /// load replaced.
    fn commit_load(&mut self, plugin: &str, generation: u64) -> Vec<RegistryKey> {
        let slot = self.slot_mut();
        let displaced = slot
            .displaced
            .take_if(|displaced| displaced.is_load(plugin, generation))
            .and_then(|displaced| displaced.handler);
        let retired = slot.current.take_if(|current| {
            &*current.plugin == plugin && current.generation != Some(generation)
        });
        displaced
            .into_iter()
            .chain(retired)
            .map(|handler| handler.key)
            .collect()
    }
}

lua_table! {
    extend "makima" => pub(crate) fn add_top_methods(
        plugin: Arc<str>,
    ), DOCS [
        defer_fn(plugin), manual notify, set_notify_handler(plugin),
    ]
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use mlua::Table;

    use super::*;

    const BY_FUNCTION: &str = "makima.set_notify_handler(function(msg) seen = msg end)";
    const EXPIRED_INVOCATION: &str = AgentApiError::InvocationExpired.message();
    const NOTICE: &str = "hi";
    const EXTENDED_OPTS_SEEN: &str = "hi|info|make|build|1500|session-1|agent-1|kept";
    const UNKNOWN_LEVEL_ERR: &str = "unknown variant `fatal`";
    const BY_ASSIGNMENT: &str = "makima.notify = function(msg) seen = msg end";

    /// Builds one plugin's `makima` table under the global {plugin}, wired the
    /// way `create_makima_global` wires it: `notify` on the metatable's
    /// `__index` so `makima.notify = fn` hits `__newindex` and lands in the
    /// shared slot instead of shadowing it.
    fn install(lua: &Lua, tx: Option<flume::Sender<UiAction>>, plugin: &str) {
        if lua.app_data_ref::<NotifyHandler>().is_none() {
            lua.set_app_data(NotifyHandler::default());
        }
        let makima = lua.create_table().unwrap();
        let owner: Arc<str> = Arc::from(plugin);
        add_top_methods(&makima, lua, Arc::clone(&owner)).unwrap();
        let index = lua.create_table().unwrap();
        notify__register(&index, lua, tx, Arc::clone(&owner)).unwrap();
        let router = lua
            .create_function(
                move |lua, (t, k, v): (Table, String, Value)| match k.as_str() {
                    "notify" => install_notify_handler(lua, Arc::clone(&owner), v),
                    _ => t.raw_set(k, v),
                },
            )
            .unwrap();
        let meta = lua.create_table().unwrap();
        meta.set("__index", index).unwrap();
        meta.set("__newindex", router).unwrap();
        makima.set_metatable(Some(meta)).unwrap();
        lua.globals().set(plugin, makima).unwrap();
    }

    fn try_notice(rx: &flume::Receiver<UiAction>) -> Option<(String, NoticeLevel)> {
        match rx.try_recv().ok()? {
            UiAction::Notice { text, level } => Some((text, level)),
            _ => panic!("expected Notice"),
        }
    }

    fn noticed(rx: &flume::Receiver<UiAction>) -> String {
        try_notice(rx).expect("a notice").0
    }

    #[test_case("" ; "no handler installed")]
    #[test_case("makima.set_notify_handler(function() end) makima.set_notify_handler(nil)" ; "handler removed again")]
    fn notify_falls_back_to_the_default(prelude: &str) {
        let lua = Lua::new();
        let (tx, rx) = flume::unbounded();
        install(&lua, Some(tx), "makima");
        lua.load(format!(r#"{prelude} makima.notify("hi")"#))
            .exec()
            .unwrap();
        assert_eq!(noticed(&rx), "hi");
    }

    #[test]
    fn notify_title_labels_the_notice() {
        let lua = Lua::new();
        let (tx, rx) = flume::unbounded();
        install(&lua, Some(tx), "makima");
        lua.load(r#"makima.notify("hi", nil, { title = "make" })"#)
            .exec()
            .unwrap();
        assert_eq!(noticed(&rx), "make: hi");
    }

    /// Headless runs (`makima --print`, sdk) have no UI to show it, and a plugin
    /// should not have to care.
    #[test]
    fn notify_without_a_ui_is_not_an_error() {
        let lua = Lua::new();
        install(&lua, None, "makima");
        lua.load(r#"makima.notify("hi", "warn")"#).exec().unwrap();
    }

    /// Both spellings of "override notify" have to reach notify calls made
    /// through *any* plugin's `makima`, not just the installer's. That is the
    /// whole point of a shared slot.
    #[test_case(BY_FUNCTION ; "set_notify_handler")]
    #[test_case(BY_ASSIGNMENT ; "assignment")]
    fn override_reroutes_every_plugins_notify(install_handler: &str) {
        let lua = Lua::new();
        let (tx, _rx) = flume::unbounded();
        install(&lua, Some(tx.clone()), "makima");
        install(&lua, Some(tx), "makima_b");

        let seen: String = lua
            .load(format!(
                r#"
                seen = ""
                {install_handler}
                makima_b.notify("from the other plugin")
                return seen
            "#
            ))
            .eval()
            .unwrap();
        assert_eq!(seen, "from the other plugin");
    }

    /// The handler closes over an env that dies with its plugin, so unloading
    /// has to hand the slot back rather than leave everyone calling into it.
    #[test]
    fn unloading_the_installer_restores_the_default() {
        let lua = Lua::new();
        let (tx, rx) = flume::unbounded();
        install(&lua, Some(tx.clone()), "makima");
        install(&lua, Some(tx), "makima_b");
        lua.load(r#"seen = "" makima_b.set_notify_handler(function(msg) seen = msg end)"#)
            .exec()
            .unwrap();

        clear_notify_handler(&lua, "makima");
        lua.load(r#"makima.notify("still routed")"#).exec().unwrap();
        assert_eq!(lua.globals().get::<String>("seen").unwrap(), "still routed");
        assert!(
            rx.try_recv().is_err(),
            "the handler took it, not the default"
        );

        clear_notify_handler(&lua, "makima_b");
        lua.load(r#"makima.notify("back to default")"#)
            .exec()
            .unwrap();
        assert_eq!(noticed(&rx), "back to default");
    }

    #[test]
    fn notify_expired_invocation_returns_error_pair() {
        let lua = Lua::new();
        let (tx, rx) = flume::unbounded();
        install(&lua, Some(tx), "makima");
        let scope = crate::runtime::TaskScope::detached(&lua);
        crate::runtime::lock_cell(scope.handle()).scope_alive = false;
        let (ok, err): (Option<bool>, Option<String>) = lua
            .load(format!(r#"return makima.notify("{NOTICE}")"#))
            .eval()
            .unwrap();
        assert_eq!(ok, None);
        assert_eq!(err.as_deref(), Some(EXPIRED_INVOCATION));
        assert!(try_notice(&rx).is_none());
    }

    #[test_case("return false", true ; "declined with false")]
    #[test_case("error('broken handler')", true ; "raised an error")]
    #[test_case("return nil", false ; "returned nil")]
    #[test_case("return true", false ; "returned true")]
    fn notify_handler_false_or_error_falls_through(handler_body: &str, falls_through: bool) {
        let lua = Lua::new();
        let (tx, rx) = flume::unbounded();
        install(&lua, Some(tx), "makima");
        let (ok, err): (Option<bool>, Option<String>) = lua
            .load(format!(
                r#"
                makima.set_notify_handler(function() {handler_body} end)
                return makima.notify("{NOTICE}", "warn")
            "#
            ))
            .eval()
            .unwrap();
        assert_eq!((ok, err), (Some(true), None));
        let expected = falls_through.then(|| (NOTICE.to_owned(), NoticeLevel::Warn));
        assert_eq!(try_notice(&rx), expected);
    }

    #[test]
    fn notify_handler_receives_extended_opts() {
        let lua = Lua::new();
        let (tx, _rx) = flume::unbounded();
        install(&lua, Some(tx), "makima");
        let seen: String = lua
            .load(format!(
                r#"
                local seen
                makima.set_notify_handler(function(msg, level, opts)
                    seen = table.concat({{
                        msg, level, opts.title, opts.key, tostring(opts.timeout_ms),
                        opts.session_id, opts.agent_id, opts.custom,
                    }}, "|")
                end)
                makima.notify("{NOTICE}", nil, {{
                    title = "make", key = "build", timeout_ms = 1500,
                    session_id = "session-1", agent_id = "agent-1", custom = "kept",
                }})
                return seen
            "#
            ))
            .eval()
            .unwrap();
        assert_eq!(seen, EXTENDED_OPTS_SEEN);
    }

    #[test_case("'fatal'", UNKNOWN_LEVEL_ERR ; "unknown_name")]
    #[test_case("6", LEVEL_EXPECTED ; "number_above_off")]
    #[test_case("-1", LEVEL_EXPECTED ; "negative_number")]
    #[test_case("2.5", LEVEL_EXPECTED ; "fractional_number")]
    fn notify_rejects_an_unknown_level(level: &str, expected: &str) {
        let lua = Lua::new();
        install(&lua, None, "makima");
        let err = lua
            .load(format!(r#"makima.notify("{NOTICE}", {level})"#))
            .exec()
            .expect_err("an unknown level is a programmer error");
        assert!(format!("{err}").contains(expected), "{err}");
    }

    #[test_case("nil", Some(NoticeLevel::Info) ; "default")]
    #[test_case("0", Some(NoticeLevel::Info) ; "trace_number")]
    #[test_case("1", Some(NoticeLevel::Info) ; "debug_number")]
    #[test_case("2", Some(NoticeLevel::Info) ; "info_number")]
    #[test_case("3", Some(NoticeLevel::Warn) ; "warn_number")]
    #[test_case("4", Some(NoticeLevel::Error) ; "error_number")]
    #[test_case("5", None ; "off_drops_the_notice")]
    #[test_case("'trace'", Some(NoticeLevel::Info) ; "trace_name")]
    #[test_case("'debug'", Some(NoticeLevel::Info) ; "debug_name")]
    #[test_case("'info'", Some(NoticeLevel::Info) ; "info_name")]
    #[test_case("'warn'", Some(NoticeLevel::Warn) ; "warn_name")]
    #[test_case("'error'", Some(NoticeLevel::Error) ; "error_name")]
    fn notify_accepts_vim_log_levels(level: &str, expected: Option<NoticeLevel>) {
        let lua = Lua::new();
        let (tx, rx) = flume::unbounded();
        install(&lua, Some(tx), "makima");
        let result: (Option<bool>, Option<String>) = lua
            .load(format!(r#"return makima.notify("{NOTICE}", {level})"#))
            .eval()
            .unwrap();
        assert_eq!(result, (Some(true), None));
        assert_eq!(
            try_notice(&rx),
            expected.map(|level| (NOTICE.to_owned(), level))
        );
    }

    #[test]
    fn notify_handler_keeps_installer_authority_in_delegated_tools() {
        let lua = Lua::new();
        let (tx, _rx) = flume::unbounded();
        install(&lua, Some(tx), "makima");
        let delegated = lua
            .create_function(|lua, ()| Ok(crate::runtime::in_delegated_tool(lua)))
            .unwrap();
        lua.globals().set("delegated", delegated).unwrap();
        lua.load(r#"makima.set_notify_handler(function() seen = delegated() end)"#)
            .exec()
            .unwrap();
        let scope = crate::runtime::TaskScope::detached(&lua);
        crate::runtime::lock_cell(scope.handle()).delegated_tool = Some(Default::default());
        lua.load(r#"makima.notify("from a tool")"#).exec().unwrap();
        assert!(!lua.globals().get::<bool>("seen").unwrap());
        assert!(crate::runtime::in_delegated_tool(&lua));
    }

    #[test]
    fn notify_assignment_rejects_non_function() {
        let lua = Lua::new();
        let (tx, _rx) = flume::unbounded();
        install(&lua, Some(tx), "makima");
        let err = lua
            .load(r#"makima.notify = 42"#)
            .exec()
            .expect_err("assigning a non-function to makima.notify must fail");
        let msg = format!("{err}");
        assert!(
            msg.contains("function or nil"),
            "expected type error, got: {msg}"
        );
    }

    /// The sleep-and-dispatch half lives in the runtime, so this only pins
    /// the contract between the handle and the flag the runtime reads.
    #[test]
    fn defer_handle_stop_marks_cancel_flag() {
        let lua = Lua::new();
        lua.set_app_data(DeferQueue::new());
        install(&lua, None, "makima");
        lua.load(r#"H = makima.defer_fn(function() end, 5000)"#)
            .exec()
            .unwrap();
        let cancel = {
            let queue = lua.app_data_ref::<DeferQueue>().unwrap();
            let cb = queue.rx.try_recv().expect("callback queued");
            Arc::clone(&cb.cancel)
        };
        assert!(!cancel.load(Ordering::Acquire));
        lua.load(r#"H:stop()"#).exec().unwrap();
        assert!(cancel.load(Ordering::Acquire));
    }
}
