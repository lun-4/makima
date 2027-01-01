use makima_domain::LockExt;
use std::collections::HashMap;
use std::future::Future;
use std::iter;
use std::mem;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};

use arc_swap::ArcSwap;
use makima_agent::mcp::wire_tool_name;
use makima_agent::tools::hook::{Layers, OUTPUT_TEXT, stale_fields};
use makima_agent::tools::{HookStage, fields_are_whole};
use makima_lua_macro::{lua_fn, lua_table};
use makima_storage::paths::expand_tilde;
use mlua::{Function, Lua, MultiValue, Result as LuaResult, Value};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::agent_errors::AgentApiError;
use crate::api::registry::PluginRegistry;
use crate::api::util::convert::{json_to_lua, lua_to_json_within};
use crate::api::util::dispatch::{DepthGuard, call_swallowing};
use crate::api::util::lua_serde::{from_lua_serde, to_lua};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::plugin_permissions::{Permission, PluginPermissions};
use crate::runtime::{LUA_MEMORY_LIMIT, LUA_TRACEBACK_MARKER, RUNTIME_ERROR_PREFIX};

/// Slot names the host fires itself. A plugin declaring one would shadow a
/// point whose firing order dispatch guarantees, so the namespace is closed.
pub(crate) const HOST_PREFIX: &str = "tool.";

const SEAM: &str = "slot";
const LAYER_GONE: &str = "went away while the call ran";
const BAD_ANSWER: &str = "it must return a table, nil, or nil plus a reason";
const BAD_OUTPUT: &str = "but an output layer returns nothing, nil and a reason, or a table with a text in valid UTF-8 and, if it keeps `output`, a whole diff";
const NOT_GRANTED: &str = "cannot run without";
const PREV_STILL_RUNS: &str = "returned before its prev did";
pub const OUTPUT_HELD_BACK: &str = "output held back: the layer of plugin";
const UNTIL_FIXED: &str = "This can happen to every output of the tool until the layer is fixed or removed and makima is reloaded with /reload";
const SHORTER_MAY_PASS: &str = "A shorter output may pass";
const MIB: usize = 1024 * 1024;
/// How Lua names a chunk in an error and in a traceback.
const CHUNK_START: &str = "[string \"";
const CHUNK_END: &str = "\"]";
/// How the errors of Lua itself begin, up to where they can quote a value.
const LUA_ERRORS: [&str; 10] = [
    "attempt to index nil",
    "attempt to call a nil value",
    "attempt to perform arithmetic",
    "attempt to concatenate",
    "attempt to compare",
    "attempt to get length",
    "attempt to iterate over",
    "invalid argument",
    "missing argument",
    "bad argument",
];
const BAD_PREV: &str = "gave prev a value that no layer can read: it must be a table, and that of an output needs a text in valid UTF-8 and, if it keeps `output`, a whole diff";

#[derive(Clone)]
pub(crate) struct SlotLayer {
    pub plugin: Arc<str>,
    pub func: Function,
    /// What the plugin held when it set the layer.
    pub granted: PluginPermissions,
}

/// `owner: None` means orphan fillers: `set_slot` ran before the owner's
/// `declare_slot`. They wait here and attach once the owner declares.
#[derive(Clone, Default)]
pub(crate) struct SlotEntry {
    pub owner: Option<Arc<str>>,
    pub default: Option<Function>,
    /// What a layer has to hold to run, as its owner declared.
    pub requires: Option<Permission>,
    pub layers: Vec<SlotLayer>,
}

/// Not `Clone`: a copy would publish its layers in the place of the live ones.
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

    /// A copy to load a plugin into. It publishes to nobody, so tool calls see
    /// the live layers until the load succeeds, and after one that failed.
    pub fn candidate(&self) -> Self {
        Self {
            slots: self.slots.clone(),
            layered: Arc::default(),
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
                    live.requires = entry.requires;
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
                entry.requires = None;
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
    let snapshot = |entry: &SlotEntry| {
        let layers = entry.layers.iter().filter(|layer| {
            entry
                .requires
                .is_none_or(|required| layer.granted.is_allowed(required))
        });
        Some((entry.default.clone(), layers.cloned().collect()))
    };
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
    /// Why nobody gets the output: the first layer that broke. It outlives what
    /// the layers around that one answer.
    held_back: OnceLock<String>,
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

    /// What {layer} did wrong, if {result} is no way to answer for an output, and
    /// what to do about it.
    fn breakage(
        &self,
        lua: &Lua,
        layer: &SlotLayer,
        result: &LuaResult<MultiValue>,
    ) -> Option<(String, &'static str)> {
        match result {
            Err(error) => Some(raised(layer, error)),
            Ok(values) if is_silent(values) || self.is_answer(lua, values) => None,
            Ok(values) => {
                let kind = values.front()?.type_name();
                let what = format!("returned a value of type {kind}, {BAD_OUTPUT}");
                Some((what, UNTIL_FIXED))
            }
        }
    }

    /// Holds the output back because {plugin} could not filter it, and returns
    /// why. {what} must quote nothing a layer said, since that can repeat the
    /// output.
    fn hold_back(&self, slot: &str, plugin: &str, what: &str) -> &str {
        self.held_back.get_or_init(|| {
            tracing::warn!(slot, plugin, what, "output held back");
            format!("{OUTPUT_HELD_BACK} '{plugin}' on {slot} {what}")
        })
    }

    /// [`Self::hold_back`] for a {layer} that is there and broke, with where to
    /// find it and the {advice} on what to do.
    fn hold_back_broken(&self, slot: &str, layer: &SlotLayer, what: &str, advice: &str) -> &str {
        let info = layer.func.info();
        let at = info.source.zip(info.line_defined);
        let at = at.map(|(source, line)| {
            let source = source.trim_start_matches(['=', '@']);
            format!("({source}:{line}) ")
        });
        let what = format!("{}{what}. {advice}", at.unwrap_or_default());
        self.hold_back(slot, &layer.plugin, &what)
    }

    fn is_value(&self, value: &JsonValue) -> bool {
        is_table(value)
            && (self.stage != HookStage::Output
                || value[OUTPUT_TEXT].is_string() && fields_are_whole(&self.original, value))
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

/// Whether a layer only looked on.
fn is_silent(values: &MultiValue) -> bool {
    values.iter().all(Value::is_nil)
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

impl Chain {
    /// Set for the output of a tool, where a layer that breaks may be the one
    /// that takes a key out.
    fn output(&self) -> Option<&HostSlot> {
        let host = self.host.as_deref()?;
        (host.stage == HookStage::Output).then_some(host)
    }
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

fn denial(lua: &Lua, reason: &str) -> LuaResult<MultiValue> {
    let reason = Value::String(lua.create_string(reason)?);
    Ok(MultiValue::from_vec(vec![Value::Nil, reason]))
}

/// Whether {values} hold an output back, or stop a call, with a reason.
fn is_denial(values: &MultiValue) -> bool {
    matches!(
        (values.front(), values.get(1)),
        (Some(Value::Nil), Some(Value::String(_)))
    )
}

/// That {layer} raised {error}, and what to do about it, without the text of the
/// error: it can quote the output, whole or in part. Left are the place and the
/// errors of Lua itself.
fn raised(layer: &SlotLayer, error: &mlua::Error) -> (String, &'static str) {
    let causes = iter::successors(Some(error), |error| match error {
        mlua::Error::CallbackError { cause, .. } => Some(&**cause),
        _ => None,
    });
    let (mut tracebacks, mut text) = (Vec::new(), String::new());
    for cause in causes {
        match cause {
            mlua::Error::CallbackError { traceback, .. } => tracebacks.push(traceback.clone()),
            mlua::Error::MemoryError(_) => {
                let what = format!(
                    "ran into the memory limit of {} MiB that all plugins share",
                    LUA_MEMORY_LIMIT / MIB
                );
                return (what, SHORTER_MAY_PASS);
            }
            cause => text = cause.to_string(),
        }
    }
    // Lua puts its traceback last, whatever the text before it holds.
    if let Some((_, traceback)) = text.rsplit_once(LUA_TRACEBACK_MARKER) {
        tracebacks.push(traceback.to_owned());
    }
    let own = layer.func.info().short_src.unwrap_or_default();
    let own = own
        .strip_prefix(CHUNK_START)
        .map_or(&*own, |own| own.trim_end_matches(CHUNK_END));
    let place = tracebacks
        .iter()
        .rev()
        .flat_map(|traceback| traceback.lines())
        .filter_map(|frame| placed(frame.trim_start()))
        .find(|(chunk, ..)| *chunk == own || is_file(chunk));
    let place = match place {
        Some((chunk, line, _)) if chunk == own => format!(" on line {line}"),
        Some((chunk, line, _)) => format!(" on line {line} of {chunk}"),
        None => String::new(),
    };
    let text = text.strip_prefix(RUNTIME_ERROR_PREFIX).unwrap_or(&text);
    let text = placed(text).map_or(text, |(.., text)| text.trim_start());
    let known = LUA_ERRORS.iter().find(|known| text.starts_with(**known));
    let known = known.map(|known| format!(": {known}")).unwrap_or_default();
    (format!("raised an error{place}{known}"), UNTIL_FIXED)
}

/// The chunk and the line that {text} begins with, and the rest of it.
fn placed(text: &str) -> Option<(&str, usize, &str)> {
    let (chunk, text) = match text.strip_prefix(CHUNK_START) {
        Some(text) => text.split_once(CHUNK_END)?,
        None => text.split_at(text.find(':')?),
    };
    let (line, text) = text.strip_prefix(':')?.split_once(':')?;
    Some((chunk, line.parse().ok()?, text))
}

/// Whether {chunk} is a file of the user, and not a module of makima or
/// something that an error quoted.
fn is_file(chunk: &str) -> bool {
    let path = expand_tilde(Path::new(chunk));
    path.is_absolute() && path.is_file()
}

/// What {layer} gets from a `prev` that it gave a bad value.
fn refusal(lua: &Lua, chain: &Chain, layer: &SlotLayer) -> LuaResult<MultiValue> {
    let (slot, plugin) = (&chain.name, &layer.plugin);
    if let Some(host) = chain.output() {
        let reason = host.hold_back_broken(slot, layer, BAD_PREV, UNTIL_FIXED);
        return denial(lua, reason);
    }
    tracing::warn!(slot = &**slot, plugin = &**plugin, "slot layer {BAD_PREV}");
    denial(
        lua,
        &format!("{slot}: the layer of plugin '{plugin}' {BAD_PREV}"),
    )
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
/// On the output of a tool, a layer that breaks holds the output back
/// ([`HostSlot::hold_back_broken`]), unless a layer below already did and said
/// why. When a layer errors anywhere else, its `prev` state tells us how far it
/// got:
/// - never called `prev`: skip the broken layer, run the rest with the
///   layer's own input
/// - called `prev`: the rest already ran, so return the stored outcome
///   rather than re-running it
///
/// A layer of a host slot that returns nothing leaves the value as it stands. A
/// layer that just looks on can therefore not undo what the others did.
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
        let answer = match chain.output() {
            None => call_swallowing(&layer.func, layer_args, &chain.name, &layer.plugin)
                .await
                .filter(|values: &MultiValue| {
                    let answers = host
                        .as_ref()
                        .is_none_or(|host| host.is_answer(&lua, values));
                    if !answers && !is_silent(values) {
                        tracing::warn!(
                            slot = &*chain.name,
                            plugin = &*layer.plugin,
                            "slot layer ignored: {BAD_ANSWER}"
                        );
                    }
                    answers
                }),
            Some(host) => {
                let result = layer.func.call_async(layer_args).await;
                if let Some((what, advice)) = host.breakage(&lua, &layer, &result) {
                    if let PrevState::Done(Ok(values), _) = take_state(&state, PrevState::Expired)
                        && is_denial(&values)
                    {
                        tracing::warn!(
                            slot = &*chain.name,
                            plugin = &*layer.plugin,
                            what,
                            "layer broke on an output that was held back already"
                        );
                        return Ok(values);
                    }
                    let reason = host.hold_back_broken(&chain.name, &layer, &what, advice);
                    return denial(&lua, reason);
                }
                result.ok().filter(|values| !is_silent(values))
            }
        };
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
            (None, PrevState::Running | PrevState::Expired) => match chain.output() {
                Some(host) => {
                    let what = PREV_STILL_RUNS;
                    let reason = host.hold_back_broken(&chain.name, &layer, what, UNTIL_FIXED);
                    denial(&lua, reason)
                }
                None => Err(mlua::Error::runtime(format!(
                    "prev for slot '{}' left in inconsistent state",
                    chain.name
                ))),
            },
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
    host: Option<Arc<HostSlot>>,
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
        host,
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

/// What a chain that the host fired came to.
pub(crate) enum HostAnswer {
    /// No layer ran, which the identity default handing back the arguments would
    /// not say: the caller has to leave the value alone rather than report a
    /// rewrite.
    Untouched,
    Values(MultiValue),
    /// Nobody gets the output, because a layer broke in the way this says.
    Broken(String),
}

/// Fires a host-owned slot: same layer contract as a declared one, with an
/// identity default nobody can replace, and the rules of [`HostSlot`] for the
/// {value} that {args} start with. `allow_layer` says which plugins'
/// layers may see it, or what they lack, and living in the caller keeps slots
/// ignorant of tools and permissions. A layer that may not see an output cannot
/// take anything out of it, so nobody gets that output. A plugin in {promised}
/// that has no layer by now holds the output back too, since nobody else knows
/// what it would have taken out.
pub(crate) async fn run_host_chain(
    lua: &Lua,
    name: &str,
    value: &JsonValue,
    args: MultiValue,
    promised: &[Arc<str>],
    allow_layer: &dyn Fn(&str) -> Result<(), String>,
) -> LuaResult<HostAnswer> {
    let layers = slot_snapshot(lua, None, name).map_or_else(Arc::default, |(_, layers)| layers);
    let host = host_slot_target(name).map(|(_, stage)| {
        Arc::new(HostSlot {
            stage,
            original: value.clone(),
            held_back: OnceLock::new(),
        })
    });
    let has_layer = |plugin: &&Arc<str>| layers.iter().any(|layer| layer.plugin == **plugin);
    if let Some(host) = &host
        && let Some(plugin) = promised.iter().find(|plugin| !has_layer(plugin))
    {
        let reason = host.hold_back(name, plugin, LAYER_GONE);
        return Ok(HostAnswer::Broken(reason.to_owned()));
    }
    let mut allowed = Vec::with_capacity(layers.len());
    for layer in layers.iter() {
        match (allow_layer(&layer.plugin), &host) {
            (Ok(()), _) => allowed.push(layer.clone()),
            (Err(lacks), Some(host)) if host.stage == HookStage::Output => {
                let what = format!("{NOT_GRANTED} {lacks}");
                let reason = host.hold_back_broken(name, layer, &what, UNTIL_FIXED);
                return Ok(HostAnswer::Broken(reason.to_owned()));
            }
            (Err(_), _) => {}
        }
    }
    if allowed.is_empty() {
        return Ok(HostAnswer::Untouched);
    }
    let left = run_chain(
        lua,
        Arc::from(name),
        identity_default(lua)?,
        allowed.into(),
        host.clone(),
        args,
    )
    .await;
    match host.as_ref().and_then(|host| host.held_back.get()) {
        Some(reason) => Ok(HostAnswer::Broken(reason.clone())),
        None => left.map(HostAnswer::Values),
    }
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeclareOpts {
    requires: Option<String>,
}

from_lua_serde!(DeclareOpts);

/// Create a named extension point owned by your plugin. You provide a
/// {default} function, and other plugins can wrap it with layers using
/// `set_slot`. The returned callable runs the full chain: outermost
/// layer first, then inward, ending at {default}.
///
/// Throws if another plugin already owns a slot with the same {name}, or
/// if {name} starts with `"tool."`, which the host fires itself.
///
/// A layer can make the slot do anything its default could. When that takes a
/// permission, name it in {opts}.`requires`: the layers of plugins that do not
/// hold it are left out, and the chain runs as if they were not there.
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
/// @param opts table? `{ requires? }`, the permission a layer must hold, named as in `plugin.toml` (`"run"`).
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
    opts: Option<DeclareOpts>,
) -> LuaResult<Function> {
    crate::runtime::deny_delegated_registration(lua)?;
    let requires = match opts.and_then(|opts| opts.requires) {
        Some(key) => Some(Permission::from_key(&key).ok_or_else(|| {
            mlua::Error::runtime(format!(
                "slot '{name}': `requires` names no permission: '{key}'"
            ))
        })?),
        None => None,
    };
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
        entry.requires = requires;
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
/// takes the seam down with it. Only on the output of a tool a broken layer
/// [holds the output back](/docs/hooks/#broken-output-layers).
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
    #[ctx] granted: PluginPermissions,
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
                granted,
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
    extend "makima.api" => pub(crate) fn add_slot_methods(plugin: Arc<str>, granted: PluginPermissions), DOCS [
        declare_slot(plugin), set_slot(plugin, granted), get_slots,
    ]
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write};

    use serde_json::json;
    use test_case::test_case;
    use tracing_subscriber::filter::LevelFilter;

    use super::*;

    fn noop(lua: &Lua) -> Function {
        lua.create_function(|_, ()| Ok(())).unwrap()
    }

    fn entry(lua: &Lua, owner: &str, layers: &[&str]) -> SlotEntry {
        SlotEntry {
            owner: Some(Arc::from(owner)),
            default: Some(noop(lua)),
            requires: None,
            layers: layers
                .iter()
                .map(|p| SlotLayer {
                    plugin: Arc::from(*p),
                    func: noop(lua),
                    granted: PluginPermissions::trusted(),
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

    /// The kinds are matched by how Lua words them, and a wrong one would just
    /// never show up.
    #[test_case("local none; return none.text", "attempt to index nil" ; "index_nil")]
    #[test_case("local none; return none()", "attempt to call a nil value" ; "call_nil")]
    #[test_case("return {} + 1", "attempt to perform arithmetic" ; "arithmetic")]
    #[test_case("return {} .. 'a'", "attempt to concatenate" ; "concatenate")]
    #[test_case("return {} < 1", "attempt to compare" ; "compare")]
    #[test_case("local none; return #none", "attempt to get length" ; "length")]
    #[test_case("for _ in 5 do end", "attempt to iterate over" ; "iterate")]
    #[test_case("return ('a'):rep({})", "invalid argument" ; "invalid_argument")]
    #[test_case("return ('a'):rep()", "missing argument" ; "missing_argument")]
    #[test_case("error('hunter2')", "on line 1" ; "an_error_of_its_own")]
    fn an_error_of_a_layer_keeps_its_line_and_kind(body: &str, left: &str) {
        let lua = Lua::new();
        let source = format!("return function() {body} end");
        let layer = SlotLayer {
            plugin: Arc::from("a"),
            granted: PluginPermissions::trusted(),
            func: lua.load(source).set_name("a").eval().unwrap(),
        };
        let error = layer.func.call::<()>(()).unwrap_err();
        let (text, advice) = raised(&layer, &error);
        assert!(text.starts_with("raised an error on line 1"), "{text}");
        assert!(text.ends_with(left), "{text} of {error}");
        assert_eq!(advice, UNTIL_FIXED);
    }

    /// The error of a function of makima has no line, and an error can hold the
    /// traceback of another. The line comes from the traceback of the error.
    #[test_case("\n host({})", "raised an error on line 2: bad argument" ; "a_bad_argument")]
    #[test_case("\n host('hunter2')", "raised an error on line 2" ; "an_error_of_the_host")]
    #[test_case("\n\n error([[no\nstack traceback:\n\t[string \"a\"]:1: in hunter2]])", "raised an error on line 3" ; "an_error_with_a_traceback_in_it")]
    #[test_case("\n error([[[string \"a\"]:7: attempt to index nil with 'hunter2']], 0)", "raised an error on line 2: attempt to index nil" ; "an_error_that_looks_like_one_of_lua")]
    fn the_line_of_an_error_comes_from_its_traceback(body: &str, expected: &str) {
        let lua = Lua::new();
        let host = lua
            .create_function(|_, text: String| Err::<(), _>(mlua::Error::runtime(text)))
            .unwrap();
        lua.globals().set("host", host).unwrap();
        for name in ["a", "=(loadstring)", &"long/".repeat(100)] {
            let layer = SlotLayer {
                plugin: Arc::from("a"),
                granted: PluginPermissions::trusted(),
                func: lua
                    .load(format!("return function() {body} end"))
                    .set_name(name)
                    .eval()
                    .unwrap(),
            };
            let error = layer.func.call::<()>(()).unwrap_err();
            assert_eq!(raised(&layer, &error).0, expected, "{error:?}");
        }
    }

    /// The layer can be right and the output too large for it.
    #[test]
    fn a_layer_out_of_memory_is_not_told_to_be_broken() {
        const TOO_LARGE: usize = 8 * MIB;
        let lua = Lua::new();
        let layer = SlotLayer {
            plugin: Arc::from("a"),
            granted: PluginPermissions::trusted(),
            func: lua
                .load("return function(size) return ('x'):rep(size) end")
                .eval()
                .unwrap(),
        };
        lua.set_memory_limit(lua.used_memory() + MIB).unwrap();
        let error = layer.func.call::<()>(TOO_LARGE).unwrap_err();
        let (text, advice) = raised(&layer, &error);
        assert_eq!(
            text,
            "ran into the memory limit of 512 MiB that all plugins share"
        );
        assert_eq!(advice, SHORTER_MAY_PASS);
    }

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl Write for Log {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock_unpoisoned().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// The log is a file too.
    #[test]
    fn the_log_names_a_broken_output_layer_and_not_the_output() {
        const SECRET: &str = "hunter2";
        let lua = Lua::new();
        let slot = host_slot_name("bash", HookStage::Output);
        let raises = "function(prev, out) error('cannot read ' .. out.text) end";
        let mut entry = entry(&lua, "owner", &["redactor"]);
        entry.layers[0].func = lua.load(raises).eval().unwrap();
        let mut store = SlotStore::default();
        store.slots.insert(slot.clone(), entry);
        lua.set_app_data(store);
        let value = json!({ OUTPUT_TEXT: SECRET });
        let args = MultiValue::from_vec(vec![json_to_lua(&lua, &value).unwrap()]);
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(LevelFilter::TRACE)
            .with_writer(move || writer.clone())
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            smol::block_on(run_host_chain(&lua, &slot, &value, args, &[], &|_| Ok(()))).unwrap()
        });

        let log = String::from_utf8(log.0.lock_unpoisoned().clone()).unwrap();
        assert!(log.contains("redactor"), "{log}");
        assert!(!log.contains(SECRET), "{log}");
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
