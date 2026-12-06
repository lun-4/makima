use makima_domain::LockExt;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use flume::Sender;
use makima_agent::AgentId;
use makima_agent::agent::compaction::{
    COMPACTION_CANCELLED_ERROR, CompactionCall, CompactionError, CompactionReplacement,
    CompactionStrategy,
};
use makima_agent::tools::registry::BoxFuture;
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Function, Lua, Result as LuaResult};

use crate::runtime::{Request, loading_plugin_is, require_plugin_load};

pub const RESERVED_STRATEGY_ERROR: &str =
    "is a reserved compaction strategy name; only bundled plugins may register it";
pub const UNKNOWN_STRATEGY_ERROR: &str = "unknown compaction strategy";
const BLANK_STRATEGY_ERROR: &str = "compaction strategy name must not be blank";
const RESERVED_STRATEGIES: [&str; 3] = ["summary", "instruct", "auto"];
const INDEX_METAMETHOD: &str = "__index";
/// What an agent whose strategy is gone compacts with.
pub const FALLBACK_STRATEGY: &str = "summary";

/// Raised by every agent-API call made with the ctx of a cancelled compaction.
#[derive(Debug, thiserror::Error)]
#[error("{}", COMPACTION_CANCELLED_ERROR)]
pub(crate) struct CompactionCancelled;

/// Rust callbacks can only raise error userdata, so agent-API entry points go
/// through a Lua wrapper that turns [`CompactionCancelled`] into the error
/// value `{ kind = "cancelled" }`. Yielding across `pcall` is fine in Luau.
const CANCELLED_ERRORS: &str = r#"
local is_cancelled = ...
local pack, unpack = table.pack, table.unpack
local function rethrow(results)
    if results[1] then
        return unpack(results, 2, results.n)
    end
    if is_cancelled(results[2]) then
        error({ kind = "cancelled" }, 0)
    end
    error(results[2], 0)
end
local cache = setmetatable({}, { __mode = "k" })
local function wrap(f)
    local wrapped = cache[f]
    if wrapped == nil then
        wrapped = function(...)
            return rethrow(pack(pcall(f, ...)))
        end
        cache[f] = wrapped
    end
    return wrapped
end
local function patch(methods)
    for name, method in pairs(methods) do
        if type(method) == "function" then
            methods[name] = wrap(method)
        end
    end
end
return wrap, patch
"#;

/// The wrappers of [`CANCELLED_ERRORS`] and the method tables they already
/// patched.
pub(crate) struct CancelledErrors {
    wrap: Function,
    patch: Function,
    patched: HashSet<usize>,
}

fn is_cancelled(error: &mlua::Error) -> bool {
    match error {
        mlua::Error::CallbackError { cause, .. } | mlua::Error::WithContext { cause, .. } => {
            is_cancelled(cause)
        }
        other => other.downcast_ref::<CompactionCancelled>().is_some(),
    }
}

fn cancelled_errors(lua: &Lua) -> LuaResult<mlua::AppDataRefMut<'_, CancelledErrors>> {
    if lua.app_data_ref::<CancelledErrors>().is_none() {
        let detect = lua.create_function(|_, value: mlua::Value| {
            Ok(matches!(&value, mlua::Value::Error(error) if is_cancelled(error)))
        })?;
        let (wrap, patch) = lua
            .load(CANCELLED_ERRORS)
            .set_name("=compaction_cancelled_errors")
            .call::<(Function, Function)>(detect)?;
        lua.set_app_data(CancelledErrors {
            wrap,
            patch,
            patched: HashSet::new(),
        });
    }
    lua.app_data_mut::<CancelledErrors>()
        .ok_or_else(|| mlua::Error::runtime("cancelled error wrappers are unavailable"))
}

/// Makes every method of {handle}'s class raise `{ kind = "cancelled" }` for
/// a cancelled compaction ctx, by patching the class's method table in
/// place (mlua caches `__index` itself). Patches each class once.
pub(crate) fn raise_cancelled_as_table(lua: &Lua, handle: &mlua::AnyUserData) -> LuaResult<()> {
    let methods: mlua::Table = handle.metatable()?.get(INDEX_METAMETHOD)?;
    let key = methods.to_pointer() as usize;
    let mut errors = cancelled_errors(lua)?;
    if errors.patched.insert(key) {
        errors.patch.call::<()>(methods)?;
    }
    Ok(())
}

/// [`raise_cancelled_as_table`] for only the methods {names} of
/// {handle}'s class.
pub(crate) fn raise_cancelled_for_methods(
    lua: &Lua,
    handle: &mlua::AnyUserData,
    names: &[&str],
) -> LuaResult<()> {
    let methods: mlua::Table = handle.metatable()?.get(INDEX_METAMETHOD)?;
    let fresh = cancelled_errors(lua)?
        .patched
        .insert(methods.to_pointer() as usize);
    if fresh {
        wrap_cancelled_functions(lua, &methods, names)?;
    }
    Ok(())
}

/// [`raise_cancelled_as_table`] for the functions {names} of {table}.
pub(crate) fn wrap_cancelled_functions(
    lua: &Lua,
    table: &mlua::Table,
    names: &[&str],
) -> LuaResult<()> {
    let wrap = cancelled_errors(lua)?.wrap.clone();
    for name in names {
        let function: Function = table.get(*name)?;
        table.set(*name, wrap.call::<Function>(function)?)?;
    }
    Ok(())
}

/// Agents already warned that their strategy is unknown, so each hears once.
#[derive(Default)]
pub(crate) struct StrategyWarnings(HashSet<AgentId>);

/// Hands every compaction to the Lua thread, where the agent's strategy runs.
pub(crate) struct CompactionBridge {
    pub(crate) tx: Sender<Request>,
}

impl CompactionStrategy for CompactionBridge {
    fn run<'a>(
        &'a self,
        call: CompactionCall,
    ) -> BoxFuture<'a, Result<CompactionReplacement, CompactionError>> {
        let (reply, answer) = flume::bounded(1);
        Box::pin(async move {
            if self
                .tx
                .send_async(Request::RunCompaction { call, reply })
                .await
                .is_err()
            {
                return Err(CompactionError::NoStrategy);
            }
            answer
                .recv_async()
                .await
                .unwrap_or(Err(CompactionError::NoStrategy))
        })
    }

    fn resolves<'a>(&'a self, agent: AgentId, name: &'a str) -> BoxFuture<'a, bool> {
        let (reply, answer) = flume::bounded(1);
        Box::pin(async move {
            let request = Request::ResolveCompaction {
                agent,
                name: name.to_owned(),
                reply,
            };
            self.tx.send_async(request).await.is_ok() && answer.recv_async().await.unwrap_or(false)
        })
    }
}

/// The function and owning plugin of {name}. An unknown name resolves to
/// [`FALLBACK_STRATEGY`] and warns once per agent; `None` when that is
/// missing too.
pub(crate) fn resolve_strategy(
    lua: &Lua,
    agent: AgentId,
    name: &str,
) -> Option<(Function, Arc<str>)> {
    let store = lua.app_data_ref::<StrategyStore>()?;
    let found = |name: &str| {
        store
            .0
            .get(name)
            .map(|strategy| (strategy.run.clone(), Arc::clone(&strategy.owner)))
    };
    if let Some(found) = found(name) {
        return Some(found);
    }
    let fallback = found(FALLBACK_STRATEGY);
    drop(store);
    let first = lua
        .app_data_mut::<StrategyWarnings>()
        .is_none_or(|mut warned| warned.0.insert(agent));
    if first {
        crate::api::top::warn_host(
            lua,
            format!("{UNKNOWN_STRATEGY_ERROR} {name:?}; compacting with {FALLBACK_STRATEGY:?}"),
        );
    }
    fallback
}

struct Strategy {
    owner: Arc<str>,
    run: Function,
}

/// Committed strategies of every successfully loaded plugin, by name.
#[derive(Default)]
pub(crate) struct StrategyStore(HashMap<String, Strategy>);

pub(crate) type PendingStrategies = Arc<Mutex<StrategyStore>>;

impl StrategyStore {
    pub(crate) fn clear_plugin(&mut self, plugin: &str) {
        self.0.retain(|_, strategy| *strategy.owner != *plugin);
    }

    fn foreign_owner(&self, name: &str, plugin: &str) -> Option<Arc<str>> {
        self.0
            .get(name)
            .filter(|strategy| *strategy.owner != *plugin)
            .map(|strategy| Arc::clone(&strategy.owner))
    }
}

/// Replaces {plugin}'s committed strategies with the ones its load registered.
pub(crate) fn commit_pending(lua: &Lua, plugin: &str, pending: &PendingStrategies) {
    let registered = std::mem::take(&mut pending.lock_unpoisoned().0);
    if let Some(mut store) = lua.app_data_mut::<StrategyStore>() {
        store.clear_plugin(plugin);
        store.0.extend(registered);
    }
}

/// Fails unless {name} is a committed strategy, so an agent never selects a
/// name nothing implements.
pub(crate) fn validate_strategy(lua: &Lua, name: &str) -> Result<(), String> {
    let known = lua
        .app_data_ref::<StrategyStore>()
        .is_some_and(|store| store.0.contains_key(name));
    if known {
        Ok(())
    } else {
        Err(format!("{UNKNOWN_STRATEGY_ERROR}: {name:?}"))
    }
}

/// Register compaction strategy {name}. An agent selects a strategy by name
/// with its `compaction` option (`Agent:set_option`, the `compaction` spawn
/// option, or `agent.compaction_strategy` in config); an agent whose strategy
/// is gone uses `summary`, with one warning per agent. The host decides when
/// to compact (the context threshold, `/compact`, `Agent:compact`) and runs
/// the strategy as `run(agent, ctx, opts)`, as the plugin that registered it,
/// with `opts = { instructions?, context_size, context_window? }`.
/// `instructions` joins the configured `compaction_instructions` and the
/// ones of this request.
///
/// The strategy succeeds by calling `agent:replace_history(ctx, messages)`
/// exactly once; its return value is ignored. Returning without calling it,
/// raising, or calling it twice (even when the second error is caught) fails
/// the compaction and keeps the history. The host installs the replacement
/// with the message that follows it in one commit: inside a turn the
/// continue message (`replace_history`'s `continue` option), between turns
/// only `post_compaction_instructions`.
///
/// `ctx` belongs to the compaction: `agent:history(ctx)` returns the history
/// as it stood when the compaction started, `agent:fork(ctx)` forks from it
/// with the agent's request inputs, and agents it spawns run under the
/// compaction's lease and charge their spend to the compaction. Sending to
/// or compacting `agent` itself raises. When the strategy returns or the
/// compaction is cancelled, its temporary agents close and every later call
/// with `ctx` (an `AgentTurn:wait` included) raises the error value
/// `{ kind = "cancelled" }`, so a strategy that catches it cannot keep the
/// compaction alive and a kept `ctx` cannot outlive it.
///
/// `summary`, `instruct` and `auto` are reserved for bundled plugins. A
/// plugin's strategies are replaced when it reloads and removed when it
/// unloads. This function is only available while the calling plugin is
/// loading.
///
/// @param name string Strategy name.
/// @param run function Strategy, called as `run(agent, ctx, opts)`.
/// @return
/// @example
/// makima.compaction.register("keep_last", function(agent, ctx, opts)
///   local history = assert(agent:history(ctx))
///   assert(agent:replace_history(ctx, { history[#history] }))
/// end)
#[lua_fn]
fn register(
    lua: &Lua,
    #[ctx] pending: PendingStrategies,
    #[ctx] plugin: Arc<str>,
    name: String,
    run: Function,
) -> LuaResult<()> {
    require_plugin_load(lua, &plugin, "makima.compaction.register")?;
    if name.trim().is_empty() {
        return Err(mlua::Error::runtime(BLANK_STRATEGY_ERROR));
    }
    if RESERVED_STRATEGIES.contains(&name.as_str()) && !crate::loader::is_bundled(&plugin) {
        return Err(mlua::Error::runtime(format!(
            "{name:?} {RESERVED_STRATEGY_ERROR}"
        )));
    }
    let mut pending = pending.lock_unpoisoned();
    let owner = lua
        .app_data_ref::<StrategyStore>()
        .and_then(|store| store.foreign_owner(&name, &plugin))
        .or_else(|| pending.0.contains_key(&name).then(|| Arc::clone(&plugin)));
    if let Some(owner) = owner {
        return Err(mlua::Error::runtime(format!(
            "compaction strategy {name:?} is already registered by plugin {owner:?}"
        )));
    }
    pending.0.insert(name, Strategy { owner: plugin, run });
    Ok(())
}

/// Look up compaction strategy {name}, for example to run one strategy from
/// another. While a plugin loads, its own strategies registered so far are
/// visible to it.
///
/// @param name string Strategy name.
/// @return function? The strategy, or nil when no plugin registered {name}.
/// @example
/// local summary = makima.compaction.get("summary")
#[lua_fn]
fn get(
    lua: &Lua,
    #[ctx] pending: PendingStrategies,
    #[ctx] plugin: Arc<str>,
    name: String,
) -> LuaResult<Option<Function>> {
    if loading_plugin_is(lua, &plugin)
        && let Some(strategy) = pending.lock_unpoisoned().0.get(&name)
    {
        return Ok(Some(strategy.run.clone()));
    }
    Ok(lua
        .app_data_ref::<StrategyStore>()
        .and_then(|store| store.0.get(&name).map(|strategy| strategy.run.clone())))
}

lua_table! {
    /// Named compaction strategies. The host decides when an agent's context
    /// is compacted; the strategy the agent selected decides how.
    "makima.compaction" => pub(crate) fn create_compaction_table(pending: PendingStrategies, plugin: Arc<str>), DOCS [
        register(pending, plugin), get(pending, plugin),
    ]
}
