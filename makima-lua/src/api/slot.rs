use makima_domain::LockExt;
use std::collections::HashMap;
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use arc_swap::ArcSwap;
use makima_agent::mcp::wire_tool_name;
use makima_agent::tools::HookStage;
use makima_agent::tools::hook::{Layers, OUTPUT_TEXT, stale_fields};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Function, Lua, MultiValue, Result as LuaResult, Value};
use serde::Serialize;
use serde_json::Value as JsonValue;

use crate::agent_errors::AgentApiError;
use crate::api::registry::PluginRegistry;
use crate::api::util::convert::{json_to_lua, lua_to_json_within};
use crate::api::util::dispatch::{DepthGuard, call_swallowing};
use crate::api::util::lua_serde::to_lua;
use crate::api::util::pair::{Pair, err_pair, try_pair};

/// Slot names the host fires itself. A plugin declaring one would shadow a
/// point whose firing order dispatch guarantees, so the namespace is closed.
pub(crate) const HOST_PREFIX: &str = "tool.";

const SEAM: &str = "slot";
const LAYER_GONE: &str = "the call began under a layer that is gone, of plugin";
const BAD_ANSWER: &str =
    "it must return a table, nil, or nil plus a reason, and the table of an output needs a text";
const BAD_PREV: &str = "gave prev a value that no layer can read: it must be a table, and that of an output needs a text";

#[derive(Clone)]
pub(crate) struct SlotLayer {
    pub plugin: Arc<str>,
    pub func: Function,
}

/// `owner: None` means orphan fillers: `set_slot` ran before the owner's
/// `declare_slot`. They wait here and attach once the owner declares.
#[derive(Clone, Default)]
pub(crate) struct SlotEntry {
    pub owner: Option<Arc<str>>,
    pub default: Option<Function>,
    pub layers: Vec<SlotLayer>,
}

#[derive(Clone)]
pub(crate) struct SlotStore {
    pub slots: HashMap<String, SlotEntry>,
    /// The published view of `slots`, for the one reader that cannot take the
    /// Lua state: a tool call on the agent's thread.
    layered: Arc<LayeredTools>,
}

pub(crate) type PendingSlotStore = Arc<Mutex<SlotStore>>;

impl SlotStore {
    pub fn new(layered: Arc<LayeredTools>) -> Self {
        Self {
            slots: HashMap::new(),
            layered,
        }
    }

    pub fn replace_plugin(&mut self, plugin: &str, candidate: Self) {
        self.clear_plugin(plugin);
        for (name, entry) in candidate.slots {
            let default = (entry.owner.as_deref() == Some(plugin))
                .then_some(entry.default)
                .flatten();
            let layers: Vec<_> = entry
                .layers
                .into_iter()
                .filter(|layer| layer.plugin.as_ref() == plugin)
                .collect();
            if default.is_some() || !layers.is_empty() {
                let live = self.slots.entry(name).or_default();
                if let Some(default) = default {
                    live.owner = Some(Arc::from(plugin));
                    live.default = Some(default);
                }
                live.layers.extend(layers);
            }
        }
        self.publish();
    }

    /// Rebuilds the published index from `slots`, which stays the only thing
    /// anyone writes. Every mutation ends here, so a tool call never reads a
    /// layer a reload took away, or misses one it just added.
    pub fn publish(&self) {
        let mut stages = StageLayers::default();
        for (name, entry) in &self.slots {
            if entry.layers.is_empty() {
                continue;
            }
            if let Some((tool, stage)) = host_slot_target(name) {
                let plugins = entry.layers.iter().map(|layer| Arc::clone(&layer.plugin));
                stages[stage as usize].insert(Arc::from(tool), plugins.collect());
            }
        }
        self.layered.0.store(Arc::new(stages));
    }
}

impl PluginRegistry for SlotStore {
    type Released = ();

    fn clear_plugin(&mut self, plugin: &str) {
        for entry in self.slots.values_mut() {
            entry.layers.retain(|l| l.plugin.as_ref() != plugin);
            if entry.owner.as_deref() == Some(plugin) {
                entry.owner = None;
                entry.default = None;
            }
        }
        self.slots
            .retain(|_, e| e.owner.is_some() || !e.layers.is_empty());
        self.publish();
    }
}

impl Default for SlotStore {
    fn default() -> Self {
        Self::new(Arc::default())
    }
}

type StageLayers = [HashMap<Arc<str>, Layers>; HookStage::ALL.len()];

/// Who has a layer on which stage of a tool, keyed by tool rather than by slot
/// name so the check every tool call makes costs one atomic load and one
/// lookup, with nothing formatted and nothing allocated.
///
/// Owned by the runtime that created the [`SlotStore`], so two plugin hosts in
/// one process each answer for their own layers.
#[derive(Default)]
pub struct LayeredTools(ArcSwap<StageLayers>);

impl LayeredTools {
    pub fn layers(&self, tool: &str, stage: HookStage) -> Layers {
        let stages = self.0.load();
        stages[stage as usize]
            .get(&*wire_tool_name(tool))
            .cloned()
            .unwrap_or_default()
    }
}

/// Each layer gets a fresh single-shot `prev`. Calling it twice, or after
/// the layer already returned, throws instead of running the rest of the
/// chain again: the states make double execution impossible by shape.
enum PrevState {
    /// With the arguments of the layer.
    Armed(MultiValue),
    Running,
    /// With what a host slot had come to when `prev` returned.
    Done(LuaResult<MultiValue>, Option<JsonValue>),
    Expired,
}

type PrevCell = Arc<Mutex<PrevState>>;

fn take_state(cell: &PrevCell, next: PrevState) -> PrevState {
    mem::replace(&mut cell.lock().expect("prev state poisoned"), next)
}

fn set_state(cell: &PrevCell, state: PrevState) {
    *cell.lock().expect("prev state poisoned") = state;
}

fn slot_snapshot(
    lua: &Lua,
    plugin: Option<&str>,
    name: &str,
) -> Option<(Option<Function>, Arc<[SlotLayer]>)> {
    let snapshot =
        |entry: &SlotEntry| Some((entry.default.clone(), entry.layers.as_slice().into()));
    if plugin.is_some_and(|plugin| crate::runtime::loading_plugin_is(lua, plugin))
        && let Some(pending) = lua.app_data_ref::<PendingSlotStore>()
    {
        let pending = pending.lock_unpoisoned();
        return pending.slots.get(name).and_then(snapshot);
    }
    let store = lua.app_data_ref::<SlotStore>()?;
    store.slots.get(name).and_then(snapshot)
}

fn with_slot_store<T>(
    lua: &Lua,
    plugin: &str,
    f: impl FnOnce(&mut SlotStore) -> LuaResult<T>,
) -> LuaResult<T> {
    if crate::runtime::loading_plugin_is(lua, plugin)
        && let Some(pending) = lua.app_data_ref::<PendingSlotStore>()
    {
        return f(&mut pending.lock_unpoisoned());
    }
    let mut store = lua
        .app_data_mut::<SlotStore>()
        .ok_or_else(|| mlua::Error::runtime("slot store not initialized"))?;
    let res = f(&mut store)?;
    store.publish();
    Ok(res)
}

/// The innermost call of a host-fired chain: no plugin owns those slots, so
/// the arguments fall through unchanged when every layer defers.
fn identity_default(lua: &Lua) -> LuaResult<Function> {
    lua.create_function(|_, args: MultiValue| Ok(args))
}

/// What a chain that the host fires asks of its layers. A plugin's own slot has
/// no such rules, because just its owner knows what the values mean.
struct HostSlot {
    stage: HookStage,
    /// What the chain started from. It has the nulls that Lua cannot hold.
    original: JsonValue,
}

impl HostSlot {
    fn read(&self, lua: &Lua, value: Option<&Value>) -> Option<JsonValue> {
        lua_to_json_within(lua, value?, &self.original).ok()
    }

    /// Whether a layer that returned {values} replaced the value or stopped the
    /// call. Any other layer leaves the value as it stands.
    fn is_answer(&self, lua: &Lua, values: &MultiValue) -> bool {
        let Some(value) = self.read(lua, values.front()) else {
            return false;
        };
        match value {
            JsonValue::Null => matches!(values.get(1), Some(Value::String(_))),
            value => self.is_value(&value),
        }
    }

    fn is_value(&self, value: &JsonValue) -> bool {
        is_table(value) && (self.stage != HookStage::Output || value[OUTPUT_TEXT].is_string())
    }

    /// Whether the layers below can do their work on {args}, from a layer that
    /// got {given}.
    fn can_pass(&self, lua: &Lua, args: &MultiValue, given: Option<&JsonValue>) -> bool {
        self.read(lua, args.front())
            .is_some_and(|value| self.is_value(&value) || Some(&value) == given)
    }

    /// Drops from the value in {values} what a layer changed the text of but
    /// left as {before} has it.
    fn drop_stale(&self, lua: &Lua, before: &JsonValue, values: &mut MultiValue) -> LuaResult<()> {
        if self.stage != HookStage::Output {
            return Ok(());
        }
        let Some(mut after) = self.read(lua, values.front()) else {
            return Ok(());
        };
        let stale: Vec<_> = stale_fields(before, &after).collect();
        for field in &stale {
            after[*field].take();
        }
        if !stale.is_empty()
            && let Some(value) = values.front_mut()
        {
            *value = json_to_lua(lua, &after)?;
        }
        Ok(())
    }
}

/// {values} as they were when the value was {read}, whatever a layer did to the
/// table in place since.
fn restored(lua: &Lua, mut values: MultiValue, read: Option<&JsonValue>) -> LuaResult<MultiValue> {
    if let Some(read) = read.filter(|read| is_table(read))
        && let Some(value) = values.front_mut()
    {
        *value = json_to_lua(lua, read)?;
    }
    Ok(values)
}

fn is_table(value: &JsonValue) -> bool {
    value.is_object() || value.is_array()
}

/// Everything a chain needs except its position in it. Bundled because
/// `create_async_function` wants an owned copy per call, and the alternative is
/// cloning four captures by hand at every hop. It holds no `Lua`: `prev` is a
/// closure in the VM, which would then keep the VM it lives in alive.
#[derive(Clone)]
struct Chain {
    name: Arc<str>,
    default: Function,
    layers: Arc<[SlotLayer]>,
    host: Option<Arc<HostSlot>>,
}

/// {given} is the value that the layer itself got.
///
/// In a host slot the layers below always get a value, or what they take out of
/// an output would stay in it. The one of the layer itself stands in for a
/// missing one, and an unreadable one stops the call, like a layer that denies.
fn make_prev(
    lua: &Lua,
    chain: &Chain,
    rest: usize,
    state: &PrevCell,
    given: Option<Arc<JsonValue>>,
) -> LuaResult<Function> {
    let owned = chain.clone();
    let state = Arc::clone(state);
    lua.create_async_function(move |lua, args: MultiValue| {
        let chain = owned.clone();
        let state = Arc::clone(&state);
        let given = given.clone();
        async move {
            match take_state(&state, PrevState::Running) {
                PrevState::Armed(own) => {
                    let host = chain.host.clone();
                    let mut args = args;
                    if let Some(host) = &host {
                        if args.front().is_none_or(Value::is_nil) {
                            args = own;
                        }
                        if !host.can_pass(&lua, &args, given.as_deref()) {
                            let refusal = refusal(&lua, &chain, &chain.layers[rest])?;
                            set_state(&state, PrevState::Done(Ok(refusal.clone()), None));
                            return Ok(refusal);
                        }
                        if let Some(given) = &given {
                            host.drop_stale(&lua, given, &mut args)?;
                        }
                    }
                    let r = invoke_chain(lua.clone(), chain, rest, args).await;
                    let left = host.zip(r.as_ref().ok());
                    let left = left.and_then(|(host, values)| host.read(&lua, values.front()));
                    set_state(&state, PrevState::Done(r.clone(), left));
                    r
                }
                prior => {
                    let what = match prior {
                        PrevState::Expired => "expired",
                        _ => "already consumed",
                    };
                    set_state(&state, prior);
                    Err(mlua::Error::runtime(format!(
                        "prev for slot '{}' {what}",
                        chain.name
                    )))
                }
            }
        }
    })
}

/// What {layer} gets from a `prev` that it gave a bad value.
fn refusal(lua: &Lua, chain: &Chain, layer: &SlotLayer) -> LuaResult<MultiValue> {
    let (slot, plugin) = (&chain.name, &layer.plugin);
    tracing::warn!(slot = &**slot, plugin = &**plugin, "slot layer {BAD_PREV}");
    let reason = format!("{slot}: the layer of plugin '{plugin}' {BAD_PREV}");
    let reason = Value::String(lua.create_string(reason)?);
    Ok(MultiValue::from_vec(vec![Value::Nil, reason]))
}

/// Runs the chain so everything below a layer executes exactly once.
///
/// `idx` is the number of layers left; layer `idx - 1` runs with a fresh
/// single-shot `prev` that continues the chain. The `(default, layers)`
/// snapshot cannot race an unload: all Lua runs on the runtime thread and
/// unloads arrive through the request channel.
///
/// Layers may park, which is what lets one shell out or read a file before it
/// decides. They run in the caller's task ([`call_swallowing`]), so the
/// caller's cancellation and deadline reach the layers producing its answer.
///
/// When a layer errors, its `prev` state tells us how far it got:
/// - never called `prev`: skip the broken layer, run the rest with the
///   layer's own input
/// - called `prev`: the rest already ran, so return the stored outcome
///   rather than re-running it
///
/// A layer of a host slot that returns nothing leaves the value as it stands,
/// like one that failed. A layer that just looks on can therefore not undo what
/// the others did.
///
/// Errors from the default propagate unwrapped: the default is the owner's
/// own function, same as any local call.
fn invoke_chain(
    lua: Lua,
    chain: Chain,
    idx: usize,
    args: MultiValue,
) -> Pin<Box<dyn Future<Output = LuaResult<MultiValue>> + Send>> {
    Box::pin(async move {
        let Some(layer) = idx.checked_sub(1).map(|i| chain.layers[i].clone()) else {
            return chain.default.call_async(args).await;
        };
        let state: PrevCell = Arc::new(Mutex::new(PrevState::Armed(args.clone())));
        let host = chain.host.clone();
        let given = host.as_ref().and_then(|host| host.read(&lua, args.front()));
        let given = given.map(Arc::new);
        let prev = make_prev(&lua, &chain, idx - 1, &state, given.clone())?;
        let mut layer_args = args;
        layer_args.push_front(Value::Function(prev));
        let result =
            call_swallowing::<MultiValue>(&layer.func, layer_args, &chain.name, &layer.plugin)
                .await;
        let answer = result.filter(|values| {
            let answers = host
                .as_ref()
                .is_none_or(|host| host.is_answer(&lua, values));
            if !answers && !values.iter().all(Value::is_nil) {
                tracing::warn!(
                    slot = &*chain.name,
                    plugin = &*layer.plugin,
                    "slot layer ignored: {BAD_ANSWER}"
                );
            }
            answers
        });
        match (answer, take_state(&state, PrevState::Expired)) {
            (Some(mut values), state) => {
                let left = match &state {
                    PrevState::Done(_, left) => left.as_ref(),
                    _ => None,
                };
                if let Some(host) = host {
                    for before in given.as_deref().into_iter().chain(left) {
                        host.drop_stale(&lua, before, &mut values)?;
                    }
                }
                Ok(values)
            }
            (None, PrevState::Done(values, left)) => restored(&lua, values?, left.as_ref()),
            (None, PrevState::Armed(args)) => {
                let args = restored(&lua, args, given.as_deref())?;
                invoke_chain(lua, chain, idx - 1, args).await
            }
            (None, PrevState::Running | PrevState::Expired) => Err(mlua::Error::runtime(format!(
                "prev for slot '{}' left in inconsistent state",
                chain.name
            ))),
        }
    })
}

/// The one way into [`invoke_chain`], so no caller can start a chain without
/// the depth bound that stops a layer from re-entering its own seam forever.
async fn run_chain(
    lua: &Lua,
    name: Arc<str>,
    default: Function,
    layers: Arc<[SlotLayer]>,
    host: Option<HostSlot>,
    args: MultiValue,
) -> LuaResult<MultiValue> {
    let _guard = DepthGuard::enter(lua, SEAM, &name).map_err(|_| {
        mlua::Error::runtime(format!(
            "slot '{name}' exceeded max depth (recursive filler? call prev instead)"
        ))
    })?;
    let depth = layers.len();
    let chain = Chain {
        name,
        default,
        layers,
        host: host.map(Arc::new),
    };
    invoke_chain(lua.clone(), chain, depth, args).await
}

/// The slot a stage of a tool call fires: `("bash", Input)` -> `tool.bash.input`.
/// An MCP tool has one slot, under the name without a dot.
pub(crate) fn host_slot_name(tool: &str, stage: HookStage) -> String {
    format!("{HOST_PREFIX}{}.{}", wire_tool_name(tool), stage.as_str())
}

/// The inverse of [`host_slot_name`]. `None` for any other name, including a
/// `tool.` name whose suffix names no stage.
pub(crate) fn host_slot_target(slot: &str) -> Option<(&str, HookStage)> {
    let (tool, suffix) = slot.strip_prefix(HOST_PREFIX)?.rsplit_once('.')?;
    let stage = HookStage::ALL.into_iter().find(|s| s.as_str() == suffix)?;
    Some((tool, stage))
}

/// Fires a host-owned slot: same layer contract as a declared one, with an
/// identity default nobody can replace, and the rules of [`HostSlot`] for the
/// {value} that {args} start with. `allow_layer` says which plugins'
/// layers may see it, and living in the caller keeps slots ignorant of tools
/// and permissions.
///
/// `None` means nothing ran, which the identity default handing back `args`
/// would not say: the caller has to leave the value alone rather than report a
/// rewrite. A plugin in {promised} that has no layer by now is an error, since
/// nobody else knows what it would have taken out.
pub(crate) async fn run_host_chain(
    lua: &Lua,
    name: &str,
    value: &JsonValue,
    args: MultiValue,
    promised: &[Arc<str>],
    allow_layer: &dyn Fn(&str) -> bool,
) -> LuaResult<Option<MultiValue>> {
    let layers = slot_snapshot(lua, None, name).map_or_else(Arc::default, |(_, layers)| layers);
    let has_layer = |plugin: &&Arc<str>| layers.iter().any(|layer| layer.plugin == **plugin);
    if let Some(plugin) = promised.iter().find(|plugin| !has_layer(plugin)) {
        return Err(mlua::Error::runtime(format!("{LAYER_GONE} '{plugin}'")));
    }
    let layers: Arc<[SlotLayer]> = layers
        .iter()
        .filter(|layer| allow_layer(&layer.plugin))
        .cloned()
        .collect();
    if layers.is_empty() {
        return Ok(None);
    }
    let host = host_slot_target(name).map(|(_, stage)| HostSlot {
        stage,
        original: value.clone(),
    });
    run_chain(
        lua,
        Arc::from(name),
        identity_default(lua)?,
        layers,
        host,
        args,
    )
    .await
    .map(Some)
}

/// The callable closes over `name` only and reads the store on every call,
/// so a handle given out before a reload keeps working after it.
fn make_callable(lua: &Lua, plugin: Option<Arc<str>>, name: String) -> LuaResult<Function> {
    let name: Arc<str> = Arc::from(name.as_str());
    lua.create_async_function(move |lua, args: MultiValue| {
        let name = Arc::clone(&name);
        let plugin = plugin.clone();
        async move {
            let (default, layers) = slot_snapshot(&lua, plugin.as_deref(), &name)
                .and_then(|(default, layers)| Some((default?, layers)))
                .ok_or_else(|| mlua::Error::runtime(format!("slot '{name}' is not declared")))?;
            run_chain(&lua, name, default, layers, None, args).await
        }
    })
}

pub(crate) async fn invoke_slot_from_host(
    lua: &Lua,
    name: &str,
    args: MultiValue,
) -> LuaResult<MultiValue> {
    let func = make_callable(lua, None, name.to_owned())?;
    func.call_async(args).await
}

/// Create a named extension point owned by your plugin. You provide a
/// {default} function, and other plugins can wrap it with layers using
/// `set_slot`. The returned callable runs the full chain: outermost
/// layer first, then inward, ending at {default}.
///
/// Throws if another plugin already owns a slot with the same {name}, or
/// if {name} starts with `"tool."`, which the host fires itself.
///
/// The chain is async: the default and every layer may park (`makima.fs.*`,
/// `makima.fn.jobwait`, `makima.agent.call_tool`, ...), and so does the
/// returned callable. Call it from a tool handler, a command, or an
/// autocmd, rather than from a `header` or `restore` function, which
/// cannot wait. The chain runs in your task, so cancelling the caller
/// cancels the layers it is waiting on.
///
/// @param name string Unique slot name, e.g. `"myplugin.render"`.
/// @param default function Default implementation, called when no layers wrap it.
/// @return (function) Callable that dispatches through all layers.
/// @example
/// local render = makima.api.declare_slot("myplugin.render", function(text)
///   return text:upper()
/// end)
/// print(render("hello")) -- HELLO
#[lua_fn]
fn declare_slot(
    lua: &Lua,
    #[ctx] plugin: Arc<str>,
    name: String,
    default: Function,
) -> LuaResult<Function> {
    crate::runtime::deny_delegated_registration(lua)?;
    if name.starts_with(HOST_PREFIX) {
        return Err(mlua::Error::runtime(format!(
            "slot '{name}' is host owned: '{HOST_PREFIX}' names are fired by makima itself, \
             use set_slot to wrap one"
        )));
    }
    with_slot_store(lua, &plugin, |store| {
        let entry = store.slots.entry(name.clone()).or_default();
        if let Some(owner) = &entry.owner {
            return Err(mlua::Error::runtime(format!(
                "slot '{name}' already declared by '{owner}'"
            )));
        }
        entry.owner = Some(Arc::clone(&plugin));
        entry.default = Some(default);
        Ok(())
    })?;
    make_callable(lua, Some(plugin), name)
}

/// Add a layer around an existing (or future) slot. Layers wrap the
/// default from the outside in. Each layer receives `prev` as its
/// first argument. Call `prev(...)` to continue down the chain.
/// Calling `prev` more than once throws.
///
/// You can call this before the owner runs `declare_slot`. The layer
/// is queued and attached when the slot is declared.
///
/// A layer may park, and one that throws is skipped: the chain continues
/// as if it had returned `prev(...)` untouched, so a broken layer never
/// takes the seam down with it.
///
/// Layers wrap in registration order, so the last one registered runs
/// first and sees the value before the others do.
///
/// Makima fires two slots per tool itself: `tool.<name>.input` before
/// permissions look at the call, and `tool.<name>.output` on what it
/// produced. Both take `function(prev, value, ctx)` and answer with a
/// table to replace the value, nothing to leave it as the other layers have
/// it, or `nil, reason` to stop the call. Wrapping one costs the capability the
/// tool declares, and a tool declaring none costs every permission. An MCP tool
/// is named as the model sees it, `tool.<server>__<tool>.output`. See
/// [Hooks](/docs/hooks/).
///
/// @param name string Slot name to wrap.
/// @param wrapper function Layer: `function(prev, ...)`. Call `prev(...)` to continue.
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler.
/// @example
/// makima.api.set_slot("myplugin.render", function(prev, text)
///   return prev("[" .. text .. "]")
/// end)
#[lua_fn]
fn set_slot(
    lua: &Lua,
    #[ctx] plugin: Arc<str>,
    name: String,
    wrapper: Function,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let name = match host_slot_target(&name) {
        Some((tool, stage)) => host_slot_name(tool, stage),
        None => name,
    };
    let registered = || -> LuaResult<()> {
        with_slot_store(lua, &plugin, |store| {
            store.slots.entry(name).or_default().layers.push(SlotLayer {
                plugin: Arc::clone(&plugin),
                func: wrapper,
            });
            Ok(())
        })
    };
    registered()?;
    Ok((Some(true), None))
}

#[derive(Serialize)]
struct SlotInfo<'a> {
    owner: Option<&'a str>,
    declared: bool,
    fillers: Vec<&'a str>,
}

/// List all known slots and their current state. Useful for debugging
/// which plugins own or wrap each slot.
///
/// @return table<string, { owner: string?, has_default: boolean, layers: { plugin: string }[] }>
#[lua_fn]
fn get_slots(lua: &Lua) -> LuaResult<Value> {
    let pending = lua.app_data_ref::<PendingSlotStore>();
    let store_guard = lua.app_data_ref::<SlotStore>();
    let pending_guard = pending.as_ref().map(|p| p.lock_unpoisoned());
    let slots_map: Option<&HashMap<String, SlotEntry>> = if let Some(p) = pending_guard.as_ref() {
        Some(&p.slots)
    } else {
        store_guard.as_ref().map(|s| &s.slots)
    };
    let slots: HashMap<&str, SlotInfo<'_>> = slots_map
        .into_iter()
        .flatten()
        .map(|(name, entry)| {
            let info = SlotInfo {
                owner: entry.owner.as_deref(),
                declared: entry.default.is_some(),
                fillers: entry
                    .layers
                    .iter()
                    .map(|layer| layer.plugin.as_ref())
                    .collect(),
            };
            (name.as_str(), info)
        })
        .collect();
    to_lua(lua, &slots)
}

lua_table! {
    extend "makima.api" => pub(crate) fn add_slot_methods(plugin: Arc<str>), DOCS [
        declare_slot(plugin), set_slot(plugin), get_slots,
    ]
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    fn noop(lua: &Lua) -> Function {
        lua.create_function(|_, ()| Ok(())).unwrap()
    }

    fn entry(lua: &Lua, owner: &str, layers: &[&str]) -> SlotEntry {
        SlotEntry {
            owner: Some(Arc::from(owner)),
            default: Some(noop(lua)),
            layers: layers
                .iter()
                .map(|p| SlotLayer {
                    plugin: Arc::from(*p),
                    func: noop(lua),
                })
                .collect(),
        }
    }

    #[test_case("tool.bash.input", Some(("bash", HookStage::Input)); "input")]
    #[test_case("tool.bash.output", Some(("bash", HookStage::Output)); "output")]
    #[test_case("tool.mcp__srv__do.input", Some(("mcp__srv__do", HookStage::Input)); "underscored_name")]
    #[test_case("tool.srv.do.input", Some(("srv.do", HookStage::Input)); "dotted_name")]
    #[test_case("tool.bash.header", None; "unknown_suffix")]
    #[test_case("tool.bash", None; "no_suffix")]
    #[test_case("myplugin.render", None; "not_host_owned")]
    fn host_slot_target_reads_the_wrapped_tool(slot: &str, target: Option<(&str, HookStage)>) {
        assert_eq!(host_slot_target(slot), target);
    }

    /// The two directions have to stay each other's inverse, since dispatch
    /// builds the name it fires and `publish` parses the names it was given.
    #[test_case("bash", HookStage::Input ; "input")]
    #[test_case("srv__do", HookStage::Output ; "mcp_output")]
    fn host_slot_names_round_trip(tool: &str, stage: HookStage) {
        let name = host_slot_name(tool, stage);
        assert_eq!(host_slot_target(&name), Some((tool, stage)));
    }

    #[test]
    fn clear_plugin_semantics() {
        let lua = Lua::new();
        let mut store = SlotStore::default();
        store
            .slots
            .insert("s".into(), entry(&lua, "owner", &["a", "b"]));
        store.clear_plugin("a");
        assert_eq!(store.slots["s"].layers.len(), 1);
        assert_eq!(store.slots["s"].layers[0].plugin.as_ref(), "b");

        store.clear_plugin("owner");
        assert!(store.slots["s"].owner.is_none());
        assert!(store.slots["s"].default.is_none());
        assert_eq!(
            store.slots["s"].layers.len(),
            1,
            "layers survive owner clear"
        );

        store.clear_plugin("b");
        assert!(
            !store.slots.contains_key("s"),
            "fully-cleared entry is dropped"
        );
    }

    /// The published index is derived, never written to directly, so an unload
    /// can only narrow it.
    #[test]
    fn publishing_follows_the_layers() {
        let lua = Lua::new();
        let layered: Arc<LayeredTools> = Arc::default();
        let mut store = SlotStore::new(Arc::clone(&layered));
        store.slots.insert(
            host_slot_name("bash", HookStage::Input),
            entry(&lua, "owner", &["a"]),
        );
        store
            .slots
            .insert("myplugin.render".into(), entry(&lua, "owner", &["a"]));
        store.publish();
        assert_eq!(*layered.layers("bash", HookStage::Input), [Arc::from("a")]);
        assert!(layered.layers("bash", HookStage::Output).is_empty());
        assert!(
            layered
                .layers("myplugin.render", HookStage::Input)
                .is_empty()
        );

        store.clear_plugin("a");
        assert!(
            layered.layers("bash", HookStage::Input).is_empty(),
            "the index drops with the plugin that registered the layer"
        );
    }
}
