//! Carries out runtime steps in Lua, on the thread that owns the VM.
//!
//! Lua callbacks reach the shared state through a weak reference and never while it is locked, so
//! a plugin may register effects from `init` and dispose of them from an inverse.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::{Future, poll_fn},
    pin::pin,
    sync::{Arc, Mutex, MutexGuard, Weak, atomic::AtomicBool},
    time::{Duration, Instant},
};

use cordis_runtime::{
    ActivationId, Binding, Body, Composition, CompositionError, ContractKey, Declaration, EffectId,
    EffectKind, Entry, Event, InstanceId, Limits, ResolveError, Runtime, RuntimeError, Step,
};
use futures::{
    future::{AbortHandle, Abortable, LocalBoxFuture},
    stream::{FuturesUnordered, StreamExt},
};
use luau_host::{
    HostConfig, HostError, INTERRUPT_DEADLINE_MSG, InterruptCheck, LuauHost, Watchdog,
};
use mlua::{Function, IntoLuaMulti, Lua, LuaSerdeExt, MultiValue, Table, Value};
use serde_json::Value as Json;
use thiserror::Error;

use crate::{
    modules::{Modules, SharedModules, SourceTree, load},
    native::{Caller, NativeEntry},
};

const HOST_GONE: &str = "the plugin host is gone";
const ACTIVATION_ENDED: &str = "the activation has ended";
const NOTHING_PUBLISHED: &str = "init returned without publishing, and no task is left to do it";

#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub limits: Limits,
    /// How long Lua may run without yielding.
    pub lua_slice: Duration,
    pub memory_limit: usize,
}

/// What an entry runs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Package {
    Native(String),
    Luau { module: String, revision: u64 },
}

impl Package {
    #[must_use]
    pub fn luau(module: impl Into<String>) -> Self {
        Self::Luau {
            module: module.into(),
            revision: 0,
        }
    }
}

#[derive(Debug, Error)]
pub enum ComposeError {
    #[error(transparent)]
    Composition(#[from] CompositionError),
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
}

#[derive(Debug, Error)]
pub enum CallError {
    #[error(transparent)]
    Unserved(#[from] ResolveError),
    #[error("{contract} has no method '{method}'")]
    NoMethod {
        contract: ContractKey,
        method: String,
    },
    #[error(transparent)]
    Lua(#[from] mlua::Error),
}

#[derive(Clone)]
struct Definition {
    declaration: Declaration,
    parse: Function,
    start: Function,
}

#[derive(Clone)]
enum Service {
    Luau(Value),
    Native(NativeEntry),
}

struct Activation {
    /// Contracts still to be published before the load counts as done.
    unpublished: BTreeSet<String>,
    services: BTreeMap<String, Service>,
    bindings: Vec<Binding>,
    initialising: bool,
    loading: bool,
    tasks: BTreeMap<EffectId, AbortHandle>,
}

struct State {
    runtime: Runtime<Package, Json>,
    natives: BTreeMap<String, NativeEntry>,
    definitions: BTreeMap<(String, u64), Definition>,
    children: BTreeMap<InstanceId, Definition>,
    activations: BTreeMap<u64, (ActivationId, Activation)>,
    effects: BTreeMap<(ActivationId, EffectId), Function>,
    spawned: Vec<(ActivationId, EffectId, Function)>,
}

type Shared = Arc<Mutex<State>>;

fn lock(state: &Shared) -> MutexGuard<'_, State> {
    state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn upgrade(state: &Weak<Mutex<State>>) -> mlua::Result<Shared> {
    state
        .upgrade()
        .ok_or_else(|| mlua::Error::runtime(HOST_GONE))
}

impl State {
    fn activation(&mut self, raw: u64) -> mlua::Result<(ActivationId, &mut Activation)> {
        self.activations
            .get_mut(&raw)
            .map(|(id, activation)| (*id, activation))
            .ok_or_else(|| mlua::Error::runtime(ACTIVATION_ENDED))
    }

    fn definition(&self, instance: InstanceId) -> Option<Definition> {
        if let Some(child) = self.children.get(&instance) {
            return Some(child.clone());
        }
        match &self.runtime.spec_of(instance)?.package {
            Package::Native(_) => None,
            Package::Luau { module, revision } => {
                self.definitions.get(&(module.clone(), *revision)).cloned()
            }
        }
    }
}

struct SliceDeadline(Mutex<Option<Instant>>);

/// Bounds Lua that never yields. Nested calls share the outermost slice.
struct Slice<'a> {
    lua: &'a Lua,
    outermost: bool,
}

impl<'a> Slice<'a> {
    fn begin(lua: &'a Lua, length: Duration) -> Self {
        let outermost = lua.app_data_ref::<SliceDeadline>().is_some_and(|slice| {
            let mut deadline = slice
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let free = deadline.is_none();
            if free {
                *deadline = Some(Instant::now() + length);
            }
            free
        });
        Self { lua, outermost }
    }
}

impl Drop for Slice<'_> {
    fn drop(&mut self) {
        if self.outermost
            && let Some(slice) = self.lua.app_data_ref::<SliceDeadline>()
        {
            *slice
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
        }
    }
}

fn slice_expired(lua: &Lua) -> Option<&'static str> {
    let slice = lua.app_data_ref::<SliceDeadline>()?;
    let deadline = *slice
        .0
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    deadline
        .is_some_and(|deadline| Instant::now() >= deadline)
        .then_some(INTERRUPT_DEADLINE_MSG)
}

/// Gives every poll of a Lua future a slice of its own.
async fn sliced<T>(lua: &Lua, length: Duration, future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    poll_fn(|context| {
        let _slice = Slice::begin(lua, length);
        future.as_mut().poll(context)
    })
    .await
}

enum TaskDone {
    Effect(ActivationId, EffectId, Result<(), String>),
    Spawned(ActivationId, EffectId, Result<(), String>),
    Cancelled,
}

pub struct Host {
    state: Shared,
    modules: SharedModules,
    revisions: BTreeMap<String, u64>,
    tasks: FuturesUnordered<LocalBoxFuture<'static, TaskDone>>,
    options: Options,
    lua: Lua,
    _watchdog: Watchdog,
}

impl Host {
    pub fn new(
        options: Options,
        sources: SourceTree,
        natives: BTreeMap<String, NativeEntry>,
    ) -> Result<Self, HostError> {
        let LuauHost { lua, watchdog, .. } = LuauHost::new(HostConfig {
            jit: true,
            memory_limit: options.memory_limit,
            shutdown: Arc::new(AtomicBool::new(false)),
            interrupt_check: InterruptCheck::new(slice_expired),
            explicit_type_instantiation: true,
        })?;
        lua.set_app_data(SliceDeadline(Mutex::new(None)));
        let state = Arc::new(Mutex::new(State {
            runtime: Runtime::new(options.limits),
            natives,
            definitions: BTreeMap::new(),
            children: BTreeMap::new(),
            activations: BTreeMap::new(),
            effects: BTreeMap::new(),
            spawned: Vec::new(),
        }));
        let native = native_table(&lua, &Arc::downgrade(&state))?;
        Ok(Self {
            modules: Modules::new(sources, native),
            state,
            revisions: BTreeMap::new(),
            tasks: FuturesUnordered::new(),
            options,
            lua,
            _watchdog: watchdog,
        })
    }

    /// Checks a composition and starts moving to it. An error changes nothing.
    pub fn compose(&mut self, entries: &[Entry<Package, Json>]) -> Result<(), ComposeError> {
        let mut entries = entries.to_vec();
        stamp(&mut entries, &self.revisions);
        let previous = lock(&self.state).runtime.composition().clone();
        let mut evaluated = BTreeMap::new();
        let next = Composition::preflight(&entries, &previous, &mut |package, config| {
            self.declare(package, config, &mut evaluated)
        })?;
        let mut state = lock(&self.state);
        state.definitions.extend(evaluated);
        state.runtime.reconcile(next)?;
        Ok(())
    }

    /// Takes new module sources and restarts the entries that import a changed one. An error, such
    /// as one that does not parse, keeps the old sources and changes nothing.
    pub fn reload(
        &mut self,
        sources: SourceTree,
        entries: &[Entry<Package, Json>],
    ) -> Result<(), ComposeError> {
        let (affected, previous) = lock_modules(&self.modules).update(sources);
        let revisions = self.revisions.clone();
        for module in affected {
            *self.revisions.entry(module).or_default() += 1;
        }
        let composed = self.compose(entries);
        if composed.is_err() {
            lock_modules(&self.modules).restore(previous);
            self.revisions = revisions;
        }
        composed
    }

    fn declare(
        &self,
        package: &Package,
        config: &Json,
        evaluated: &mut BTreeMap<(String, u64), Definition>,
    ) -> Result<Declaration, String> {
        let (module, revision) = match package {
            Package::Native(name) => {
                let state = lock(&self.state);
                let native = state
                    .natives
                    .get(name)
                    .ok_or_else(|| format!("no native entry '{name}'"))?;
                return Ok(Declaration {
                    provides: vec![native.contract.clone()],
                    ..Declaration::default()
                });
            }
            Package::Luau { module, revision } => (module, *revision),
        };
        let key = (module.clone(), revision);
        let known = lock(&self.state).definitions.get(&key).cloned();
        let definition = match known.or_else(|| evaluated.get(&key).cloned()) {
            Some(definition) => definition,
            None => {
                let _slice = Slice::begin(&self.lua, self.options.lua_slice);
                let definition = load(&self.lua, &self.modules, module)
                    .and_then(|value| read_definition(&value))
                    .map_err(|error| error.to_string())?;
                evaluated.insert(key, definition.clone());
                definition
            }
        };
        self.settings(&definition, config)
            .map_err(|error| error.to_string())?;
        Ok(definition.declaration)
    }

    fn settings(&self, definition: &Definition, config: &Json) -> mlua::Result<Value> {
        let _slice = Slice::begin(&self.lua, self.options.lua_slice);
        definition.parse.call(self.lua.to_value(config)?)
    }

    /// Runs steps until only awaited work is left.
    pub fn settle(&mut self, now: Instant) -> Result<(), RuntimeError> {
        loop {
            self.start_spawned();
            let step = lock(&self.state).runtime.next_step(now)?;
            let Some(step) = step else {
                self.start_spawned();
                return Ok(());
            };
            self.run(step, now)?;
        }
    }

    /// When [`Self::settle`] has to run again even if no task finishes.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        lock(&self.state).runtime.next_deadline()
    }

    /// Waits for one drain or task to finish. `false` means none was running.
    pub async fn wait_for_task(&mut self, now: impl Fn() -> Instant) -> Result<bool, RuntimeError> {
        self.start_spawned();
        let Some(done) = self.tasks.next().await else {
            return Ok(false);
        };
        match done {
            TaskDone::Cancelled => {}
            TaskDone::Effect(activation, effect, result) => {
                lock(&self.state)
                    .runtime
                    .finish_effect(activation, effect, result)
                    .or_else(ignore_ended)?;
            }
            TaskDone::Spawned(activation, effect, result) => {
                self.finish_spawned(activation, effect, result, now())?;
            }
        }
        Ok(true)
    }

    fn start_spawned(&mut self) {
        let spawned = std::mem::take(&mut lock(&self.state).spawned);
        for (activation, effect, task) in spawned {
            let (abort, registration) = AbortHandle::new_pair();
            {
                let mut state = lock(&self.state);
                let Ok((_, live)) = state.activation(activation.raw()) else {
                    continue;
                };
                live.tasks.insert(effect, abort);
            }
            let (lua, slice) = (self.lua.clone(), self.options.lua_slice);
            self.tasks.push(Box::pin(async move {
                let call = sliced(&lua, slice, task.call_async::<()>(()));
                match Abortable::new(call, registration).await {
                    Ok(result) => TaskDone::Spawned(
                        activation,
                        effect,
                        result.map_err(|error| error.to_string()),
                    ),
                    Err(_) => TaskDone::Cancelled,
                }
            }));
        }
    }

    fn finish_spawned(
        &mut self,
        id: ActivationId,
        effect: EffectId,
        result: Result<(), String>,
        now: Instant,
    ) -> Result<(), RuntimeError> {
        {
            let mut state = lock(&self.state);
            state.runtime.take_effect(id, effect);
            let Ok((_, live)) = state.activation(id.raw()) else {
                return Ok(());
            };
            live.tasks.remove(&effect);
            if !live.loading {
                return Ok(());
            }
        }
        match result {
            Err(reason) => self.finish_load(id, Err(reason), now),
            Ok(()) => self.finish_if_published(id, now),
        }
    }

    fn finish_if_published(&mut self, id: ActivationId, now: Instant) -> Result<(), RuntimeError> {
        let outcome = {
            let mut state = lock(&self.state);
            let queued = state.spawned.iter().any(|(owner, ..)| *owner == id);
            let Ok((_, live)) = state.activation(id.raw()) else {
                return Ok(());
            };
            if !live.loading || live.initialising {
                return Ok(());
            }
            if live.unpublished.is_empty() {
                Ok(())
            } else if live.tasks.is_empty() && !queued {
                Err(NOTHING_PUBLISHED.to_owned())
            } else {
                return Ok(());
            }
        };
        self.finish_load(id, outcome, now)
    }

    fn finish_load(
        &mut self,
        id: ActivationId,
        result: Result<(), String>,
        now: Instant,
    ) -> Result<(), RuntimeError> {
        let mut state = lock(&self.state);
        if let Ok((_, live)) = state.activation(id.raw()) {
            live.loading = false;
        }
        state
            .runtime
            .finish_load(id, result, now)
            .or_else(ignore_ended)
    }

    fn run(&mut self, step: Step, now: Instant) -> Result<(), RuntimeError> {
        match step {
            Step::Load {
                instance,
                activation,
                bindings,
            } => self.load(instance, activation, bindings, now),
            Step::CancelLoad { activation } => {
                if let Ok((_, live)) = lock(&self.state).activation(activation.raw()) {
                    live.loading = false;
                }
                Ok(())
            }
            Step::Rebind {
                activation,
                bindings,
                ..
            } => {
                if let Ok((_, live)) = lock(&self.state).activation(activation.raw()) {
                    live.bindings = bindings;
                }
                Ok(())
            }
            Step::Drain { activation, effect } => {
                let Some(finish) = self.take(activation, effect) else {
                    return self.effect_done(activation, effect, Ok(()));
                };
                let (lua, slice) = (self.lua.clone(), self.options.lua_slice);
                let (abort, registration) = AbortHandle::new_pair();
                if let Ok((_, live)) = lock(&self.state).activation(activation.raw()) {
                    live.tasks.insert(effect, abort);
                }
                self.tasks.push(Box::pin(async move {
                    let call = sliced(&lua, slice, finish.call_async::<()>(()));
                    match Abortable::new(call, registration).await {
                        Ok(result) => TaskDone::Effect(
                            activation,
                            effect,
                            result.map_err(|error| error.to_string()),
                        ),
                        Err(_) => TaskDone::Cancelled,
                    }
                }));
                Ok(())
            }
            Step::CancelDrain { activation, effect } => {
                if let Ok((_, live)) = lock(&self.state).activation(activation.raw())
                    && let Some(task) = live.tasks.remove(&effect)
                {
                    task.abort();
                }
                Ok(())
            }
            Step::Invert { activation, effect } => {
                let task = lock(&self.state)
                    .activation(activation.raw())
                    .ok()
                    .and_then(|(_, live)| live.tasks.remove(&effect));
                if let Some(task) = task {
                    task.abort();
                }
                let result = match self.take(activation, effect) {
                    Some(inverse) => {
                        let _slice = Slice::begin(&self.lua, self.options.lua_slice);
                        inverse.call::<()>(()).map_err(|error| error.to_string())
                    }
                    None => Ok(()),
                };
                self.effect_done(activation, effect, result)
            }
        }
    }

    fn take(&self, activation: ActivationId, effect: EffectId) -> Option<Function> {
        lock(&self.state).effects.remove(&(activation, effect))
    }

    fn effect_done(
        &self,
        activation: ActivationId,
        effect: EffectId,
        result: Result<(), String>,
    ) -> Result<(), RuntimeError> {
        lock(&self.state)
            .runtime
            .finish_effect(activation, effect, result)
    }

    fn load(
        &mut self,
        instance: InstanceId,
        id: ActivationId,
        bindings: Vec<Binding>,
        now: Instant,
    ) -> Result<(), RuntimeError> {
        self.forget_ended();
        let (definition, native, config) = {
            let mut state = lock(&self.state);
            let definition = state.definition(instance);
            let spec = state.runtime.spec_of(instance);
            let native = spec.and_then(|spec| match &spec.package {
                Package::Native(name) => state.natives.get(name).cloned(),
                Package::Luau { .. } => None,
            });
            let config = spec.map(|spec| spec.config.clone()).unwrap_or_default();
            let unpublished = definition
                .iter()
                .flat_map(|definition| &definition.declaration.provides)
                .map(ToString::to_string)
                .collect();
            let services = native
                .iter()
                .map(|native| (native.contract.to_string(), Service::Native(native.clone())))
                .collect();
            state.activations.insert(
                id.raw(),
                (
                    id,
                    Activation {
                        unpublished,
                        services,
                        bindings,
                        initialising: true,
                        loading: true,
                        tasks: BTreeMap::new(),
                    },
                ),
            );
            (definition, native, config)
        };
        let started = match (definition, native) {
            (Some(definition), _) => self.settings(&definition, &config).and_then(|settings| {
                let _slice = Slice::begin(&self.lua, self.options.lua_slice);
                definition.start.call::<()>((id.raw(), settings))
            }),
            (None, Some(_)) => Ok(()),
            (None, None) => Err(mlua::Error::runtime("the entry has no definition")),
        };
        if let Ok((_, live)) = lock(&self.state).activation(id.raw()) {
            live.initialising = false;
        }
        match started {
            Ok(()) => self.finish_if_published(id, now),
            Err(error) => self.finish_load(id, Err(error.to_string()), now),
        }
    }

    /// Lets go of what ended activations held. Runs between steps, never from a Lua destructor.
    fn forget_ended(&mut self) {
        let mut state = lock(&self.state);
        let State {
            runtime,
            activations,
            effects,
            children,
            ..
        } = &mut *state;
        activations.retain(|_, (id, _)| runtime.is_live(*id));
        let live: BTreeSet<ActivationId> = activations.values().map(|(id, _)| *id).collect();
        effects.retain(|(id, _), _| live.contains(id));
        children.retain(|instance, _| runtime.knows(*instance));
    }

    /// Calls a method of whatever serves `contract` for `project`, as the daemon itself.
    pub async fn call(
        &self,
        contract: &ContractKey,
        project: Option<&str>,
        method: &str,
        argument: &Json,
    ) -> Result<Json, CallError> {
        let service = {
            let mut state = lock(&self.state);
            let id = state.runtime.resolve(contract, project)?;
            let (_, live) = state.activation(id.raw())?;
            live.services.get(&contract.to_string()).cloned()
        };
        let missing = || CallError::NoMethod {
            contract: contract.clone(),
            method: method.to_owned(),
        };
        let Some(Service::Luau(service)) = service else {
            return Err(missing());
        };
        let Some(function) = service
            .as_table()
            .and_then(|table| table.get::<Option<Function>>(method).ok().flatten())
        else {
            return Err(missing());
        };
        let argument = self.lua.to_value(argument)?;
        let call = function.call_async::<Value>((service, argument));
        let result = sliced(&self.lua, self.options.lua_slice, call).await?;
        Ok(self.lua.from_value(result)?)
    }

    pub fn force_release(&mut self, entry: &str) -> Result<(), RuntimeError> {
        lock(&self.state).runtime.force_release(entry)
    }

    pub fn restart(&mut self, entry: &str) -> Result<(), RuntimeError> {
        lock(&self.state).runtime.reload(entry)
    }

    pub fn shutdown(&mut self) -> Result<(), RuntimeError> {
        lock(&self.state).runtime.shutdown()
    }

    pub fn take_events(&mut self) -> Vec<Event> {
        lock(&self.state).runtime.take_events()
    }
}

fn lock_modules(modules: &SharedModules) -> MutexGuard<'_, Modules> {
    modules
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A task can outlive the activation it reports about.
fn ignore_ended(error: RuntimeError) -> Result<(), RuntimeError> {
    match error {
        RuntimeError::ActivationEnded => Ok(()),
        error => Err(error),
    }
}

fn stamp(entries: &mut [Entry<Package, Json>], revisions: &BTreeMap<String, u64>) {
    let current = |package: &mut Package| {
        if let Package::Luau { module, revision } = package {
            *revision = revisions.get(module).copied().unwrap_or_default();
        }
    };
    for entry in entries {
        match &mut entry.body {
            Body::Plugin {
                package, fallback, ..
            } => {
                current(package);
                if let Some((package, _)) = fallback {
                    current(package);
                }
            }
            Body::Group { entries, .. } => stamp(entries, revisions),
            Body::Include { .. } => {}
        }
    }
}

fn read_definition(value: &Value) -> mlua::Result<Definition> {
    let table = value
        .as_table()
        .ok_or_else(|| mlua::Error::runtime("the module does not return a plugin definition"))?;
    let contracts = |field: &str| -> mlua::Result<Vec<ContractKey>> {
        table
            .get::<Vec<Table>>(field)?
            .into_iter()
            .map(|contract| {
                Ok(ContractKey::new(
                    contract.get::<String>("name")?,
                    contract.get("version")?,
                ))
            })
            .collect()
    };
    Ok(Definition {
        declaration: Declaration {
            requires: contracts("requires")?,
            provides: contracts("provides")?,
            exclusive: table.get("exclusive")?,
        },
        parse: table.get("parse")?,
        start: table.get("start")?,
    })
}

fn native_table(lua: &Lua, state: &Weak<Mutex<State>>) -> mlua::Result<Table> {
    let table = lua.create_table()?;
    let shared = Weak::clone(state);
    table.set(
        "check",
        lua.create_function(move |_, raw: u64| {
            let state = upgrade(&shared)?;
            let mut state = lock(&state);
            let (id, _) = state.activation(raw)?;
            state.runtime.check(id).map_err(mlua::Error::external)
        })?,
    )?;
    let shared = Weak::clone(state);
    table.set(
        "active",
        lua.create_function(move |_, raw: u64| {
            let state = upgrade(&shared)?;
            let mut state = lock(&state);
            let id = state.activation(raw).map(|(id, _)| id);
            Ok(id.is_ok_and(|id| state.runtime.check(id).is_ok()))
        })?,
    )?;
    let shared = Weak::clone(state);
    table.set(
        "effect",
        lua.create_function(move |_, (raw, kind, run): (u64, String, Function)| {
            let state = upgrade(&shared)?;
            let mut state = lock(&state);
            let (id, _) = state.activation(raw)?;
            let kind = if kind == "drain" {
                EffectKind::Drain
            } else {
                EffectKind::Inverse
            };
            let effect = state
                .runtime
                .add_effect(id, kind)
                .map_err(mlua::Error::external)?;
            state.effects.insert((id, effect), run);
            Ok(effect.raw())
        })?,
    )?;
    let shared = Weak::clone(state);
    table.set(
        "take",
        lua.create_function(move |_, (raw, effect): (u64, u64)| {
            let state = upgrade(&shared)?;
            let mut state = lock(&state);
            let effect = EffectId::from_raw(effect);
            let Ok((id, _)) = state.activation(raw) else {
                return Ok(None);
            };
            if !state.runtime.take_effect(id, effect) {
                return Ok(None);
            }
            state.spawned.retain(|(_, queued, _)| *queued != effect);
            if let Ok((_, live)) = state.activation(raw)
                && let Some(task) = live.tasks.remove(&effect)
            {
                task.abort();
            }
            Ok(state.effects.remove(&(id, effect)))
        })?,
    )?;
    let shared = Weak::clone(state);
    table.set(
        "spawn",
        lua.create_function(move |_, (raw, task): (u64, Function)| {
            let state = upgrade(&shared)?;
            let mut state = lock(&state);
            let (id, _) = state.activation(raw)?;
            let effect = state
                .runtime
                .add_effect(id, EffectKind::Inverse)
                .map_err(mlua::Error::external)?;
            state.spawned.push((id, effect, task));
            Ok(effect.raw())
        })?,
    )?;
    let shared = Weak::clone(state);
    table.set(
        "publish",
        lua.create_function(move |_, (raw, contract, service): (u64, String, Value)| {
            let state = upgrade(&shared)?;
            let mut state = lock(&state);
            let (_, live) = state.activation(raw)?;
            if !live.loading {
                return Err(mlua::Error::runtime(ACTIVATION_ENDED));
            }
            if !live.unpublished.remove(&contract) {
                return Err(mlua::Error::runtime(format!(
                    "publish: {contract} is not declared in provides, or was published already"
                )));
            }
            live.services.insert(contract, Service::Luau(service));
            Ok(())
        })?,
    )?;
    let shared = Weak::clone(state);
    table.set(
        "read",
        lua.create_function(move |lua, (raw, contract, field): (u64, String, Value)| {
            read_service(lua, &shared, raw, &contract, field)
        })?,
    )?;
    let shared = Weak::clone(state);
    table.set(
        "child",
        lua.create_function(move |_, (raw, definition): (u64, Table)| {
            let name: String = definition.get("name")?;
            let definition = read_definition(&Value::Table(definition))?;
            let state = upgrade(&shared)?;
            let mut state = lock(&state);
            let (id, _) = state.activation(raw)?;
            let instance = state
                .runtime
                .install_child(id, &name, definition.declaration.clone())
                .map_err(mlua::Error::external)?;
            state.children.insert(instance, definition);
            Ok(())
        })?,
    )?;
    table.set_readonly(true);
    Ok(table)
}

fn read_service(
    lua: &Lua,
    shared: &Weak<Mutex<State>>,
    raw: u64,
    contract: &str,
    field: Value,
) -> mlua::Result<Value> {
    let service = {
        let state = upgrade(shared)?;
        let mut state = lock(&state);
        let (_, live) = state.activation(raw)?;
        let provider = live
            .bindings
            .iter()
            .find(|binding| binding.slot.contract.to_string() == contract)
            .map(|binding| binding.generation.activation())
            .ok_or_else(|| mlua::Error::runtime(format!("{contract} is not bound")))?;
        // Not `check`: a provider about to stop still serves the cleanup of its consumers.
        if !state.runtime.is_live(provider) {
            return Err(mlua::Error::runtime(format!(
                "service {contract} is gone: its provider has stopped"
            )));
        }
        let (_, provider) = state.activation(provider.raw())?;
        provider.services.get(contract).cloned()
    };
    match service {
        Some(Service::Luau(Value::Table(service))) => service.get(field),
        Some(Service::Native(native)) => {
            let name = field.to_string()?;
            let Some(method) = native.methods.get(&name).cloned() else {
                return Ok(Value::Nil);
            };
            let (shared, contract) = (Weak::clone(shared), native.contract.name().to_owned());
            lua.create_function(move |lua, mut arguments: MultiValue| {
                arguments.pop_front();
                let caller = {
                    let state = upgrade(&shared)?;
                    let mut state = lock(&state);
                    let (activation, _) = state.activation(raw)?;
                    Caller {
                        activation,
                        narrowing: state.runtime.narrowing(activation, &contract),
                    }
                };
                method(lua, &caller, arguments)?.into_lua_multi(lua)
            })
            .map(Value::Function)
        }
        Some(Service::Luau(_)) | None => Err(mlua::Error::runtime(format!(
            "service {contract} has no fields"
        ))),
    }
}
