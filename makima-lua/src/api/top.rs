//! Top-level entries directly on the `makima` global: `defer_fn` (a
//! UI-scoped timer for "run this after N ms, not tied to my task") and
//! `notify` (a one-line notice whose default any plugin can swap via
//! `makima.set_notify_handler`).

use makima_domain::LockExt;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use makima_lua_macro::{lua_class, lua_fn, lua_table};
use mlua::{Function, Lua, RegistryKey, Result as LuaResult, Value};
use serde::{Deserialize, Serialize};

use crate::agent_errors::AgentApiError;
use crate::api::registry::release_keys;
use crate::api::timer::require_trusted_authority;
use crate::api::util::command::{UiAction, ui_send};
use crate::api::util::lua_serde::{LuaJson, from_lua_serde, into_lua_serde};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::runtime::{DeferQueue, DeferredCallback};

const HOST_NOTICE_SOURCE: &str = "makima";
const WARN_LEVEL: &str = "warn";

/// The one `makima.notify` override for the whole process. `create_makima_global`
/// runs per plugin load, so an override stored on the `makima` table itself would
/// only ever reach the plugin that installed it. The owner's name rides along
/// so [`clear_notify_handler`] can hand the slot back when that plugin is
/// unloaded, instead of leaving everyone calling into a dead env.
#[derive(Default)]
pub(crate) struct NotifyHandler(pub(crate) Mutex<Option<(Arc<str>, RegistryKey)>>);

/// `makima.notify` options: `title` labels the notice, the rest reaches the
/// handler untouched.
#[derive(Serialize, Deserialize)]
struct NotifyOpts {
    title: Option<String>,
    #[serde(flatten)]
    extra: BTreeMap<String, LuaJson>,
}

from_lua_serde!(NotifyOpts);
into_lua_serde!(NotifyOpts);

/// Run {callback} after {ms} milliseconds, on the Lua thread and outside
/// any task scope. The timer does not hang off the caller's cancel token
/// or the 60 second `async.run` deadline, so the callback still fires
/// once the tool call that scheduled it is over. That is what a toast
/// needs to dismiss itself, and the difference from `makima.async.sleep`.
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
/// -- A toast that dismisses itself 4 seconds later:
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

/// Show a one line notice. By default it goes to `makima.ui.flash`, with
/// `{opts.title}` in front of the message when you pass one. A run with
/// no UI, such as `makima --print` or the sdk, logs the notice instead of
/// dropping it.
///
/// There is one handler for the whole process. Once a plugin calls
/// `makima.set_notify_handler`, notices from every plugin go through it.
/// That is how a UI plugin turns flashes into stacked toasts without
/// any of the callers knowing about it.
///
/// {level} reaches the handler untouched, and the default ignores it.
///
/// @param msg string Notice text.
/// @param level string? Optional. Severity name such as "info", "warn" or "error".
/// @param opts table? Optional. `title` (string) labels the notice. Free form otherwise.
/// @return
/// @example
/// makima.notify("saved!")
/// makima.notify("build failed", "error", { title = "make" })
#[lua_fn]
fn notify(
    lua: &Lua,
    #[ctx] tx: Option<flume::Sender<UiAction>>,
    #[ctx] plugin: Arc<str>,
    msg: String,
    level: Option<String>,
    opts: Option<NotifyOpts>,
) -> LuaResult<()> {
    crate::runtime::validate_plugin_effect(lua).map_err(mlua::Error::runtime)?;
    deliver_notice(lua, tx.as_ref(), &plugin, msg, level, opts)
}

/// A host notice, delivered like `makima.notify` from the host itself.
pub(crate) fn warn_host(lua: &Lua, msg: String) {
    tracing::warn!("{msg}");
    let tx = lua
        .app_data_ref::<flume::Sender<UiAction>>()
        .map(|tx| tx.clone());
    if let Err(error) = deliver_notice(
        lua,
        tx.as_ref(),
        HOST_NOTICE_SOURCE,
        msg,
        Some(WARN_LEVEL.into()),
        None,
    ) {
        tracing::warn!(%error, "host notice failed");
    }
}

fn deliver_notice(
    lua: &Lua,
    tx: Option<&flume::Sender<UiAction>>,
    plugin: &str,
    msg: String,
    level: Option<String>,
    opts: Option<NotifyOpts>,
) -> LuaResult<()> {
    let title = opts.as_ref().and_then(|opts| opts.title.clone());
    let handler_fn = lua.app_data_ref::<NotifyHandler>().and_then(|slot| {
        let guard = locked(&slot);
        let (plugin, key) = guard.as_ref()?;
        Some((plugin.clone(), lua.registry_value::<Function>(key).ok()?))
    });
    if let Some((owner_plugin, func)) = handler_fn {
        // Trusted plugin code installed the handler, so it keeps that
        // authority when a delegated tool notifies; its own timers must work.
        let _scope = crate::runtime::TaskScope::detached(lua);
        let owner = crate::orchestration::plugin_authority(lua, owner_plugin.clone());
        if owner.is_alive() {
            crate::runtime::bind_plugin_owner(lua, owner_plugin, owner)?;
        }
        // A broken override must not swallow the message, so fall through.
        match func.call::<()>((msg.clone(), level.clone(), opts)) {
            Ok(()) => return Ok(()),
            Err(e) => {
                tracing::warn!(error = %e, "makima.notify handler failed; falling through to flash");
            }
        }
    }
    let text = match title {
        Some(title) => format!("{title}: {msg}"),
        None => msg,
    };
    if ui_send(tx, UiAction::Flash(text.clone())).is_err() {
        tracing::info!(plugin = %plugin, level = level.as_deref(), "{text}");
    }
    Ok(())
}

/// Install the handler that every `makima.notify` call in the process goes
/// through, in place of the default flash. Pass `nil` to put the default
/// back.
///
/// The handler runs on the Lua thread, so keep it short and hand real
/// work to `makima.async.run`. If it raises an error, the error is logged
/// and the notice falls back to `makima.ui.flash`, so the user still sees
/// it. Unloading the plugin that installed the handler also restores the
/// default.
///
/// @param handler function|nil Handler `function(msg, level?, opts?)`, or nil.
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler.
/// @example
/// local Toast = require("makima.toast")
/// makima.set_notify_handler(function(msg, level, opts)
///   Toast.show(msg, { title = opts and opts.title, level = level })
/// end)
#[lua_fn]
fn set_notify_handler(lua: &Lua, #[ctx] plugin: Arc<str>, handler: Value) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    install_notify_handler(lua, plugin, handler)?;
    Ok((Some(true), None))
}

/// Install a `makima.notify` override into the shared slot. Reached both by
/// `set_notify_handler` and by the `makima.notify = fn` sugar that the `makima`
/// global's `__newindex` routes here.
/// The assignment form can only report errors by raising, so a delegated
/// caller gets a raised error here rather than a `(nil, err)` pair.
pub(crate) fn install_notify_handler(lua: &Lua, plugin: Arc<str>, handler: Value) -> LuaResult<()> {
    crate::runtime::deny_delegated_registration(lua)?;
    // Validate the argument before touching the slot: a wrong-typed
    // handler must not silently clear a previously installed one.
    let new_key = match handler {
        Value::Nil => None,
        Value::Function(f) => Some((plugin, lua.create_registry_value(f)?)),
        _ => {
            return Err(mlua::Error::runtime(
                "set_notify_handler expects a function or nil",
            ));
        }
    };
    let slot = lua
        .app_data_ref::<NotifyHandler>()
        .ok_or_else(|| mlua::Error::runtime("notify handler slot not initialized"))?;
    let old = std::mem::replace(&mut *locked(&slot), new_key);
    if let Some((_, key)) = old {
        release_keys(lua, [key]);
    }
    Ok(())
}

fn locked(slot: &NotifyHandler) -> std::sync::MutexGuard<'_, Option<(Arc<str>, RegistryKey)>> {
    slot.0.lock_unpoisoned()
}

/// Hand the slot back when {plugin} is unloaded. Its handler closes over an
/// env that is going away, and nobody else knows to clean up after it.
pub(crate) fn clear_notify_handler(lua: &Lua, plugin: &str) {
    let Some(slot) = lua.app_data_ref::<NotifyHandler>() else {
        return;
    };
    if let Some((_, key)) = locked(&slot).take_if(|(owner, _)| &**owner == plugin) {
        release_keys(lua, [key]);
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

    fn flashed(rx: &flume::Receiver<UiAction>) -> String {
        match rx.try_recv().expect("a flash") {
            UiAction::Flash(msg) => msg,
            _ => panic!("expected Flash"),
        }
    }

    #[test_case("" ; "no handler installed")]
    #[test_case("makima.set_notify_handler(function() end) makima.set_notify_handler(nil)" ; "handler removed again")]
    fn notify_falls_back_to_flash(prelude: &str) {
        let lua = Lua::new();
        let (tx, rx) = flume::unbounded();
        install(&lua, Some(tx), "makima");
        lua.load(format!(r#"{prelude} makima.notify("hi")"#))
            .exec()
            .unwrap();
        assert_eq!(flashed(&rx), "hi");
    }

    #[test]
    fn notify_title_labels_the_flash() {
        let lua = Lua::new();
        let (tx, rx) = flume::unbounded();
        install(&lua, Some(tx), "makima");
        lua.load(r#"makima.notify("hi", nil, { title = "make" })"#)
            .exec()
            .unwrap();
        assert_eq!(flashed(&rx), "make: hi");
    }

    /// Headless runs (`makima --print`, sdk) have no UI to flash to, and a plugin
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
        assert!(rx.try_recv().is_err(), "the handler took it, not the flash");

        clear_notify_handler(&lua, "makima_b");
        lua.load(r#"makima.notify("back to flash")"#)
            .exec()
            .unwrap();
        assert_eq!(flashed(&rx), "back to flash");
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
