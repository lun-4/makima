//! Carries out runtime steps in Lua, on the thread that owns the VM.
//!
//! Lua callbacks reach the shared state through a weak reference and never while it is locked, so
//! a plugin may register effects from `init` and dispose of them from an inverse.

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::{Future, poll_fn},
    pin::pin,
    sync::{Arc, Mutex, MutexGuard, Weak, atomic::AtomicBool},
    task::Poll,
    time::{Duration, Instant},
};

use cordis_runtime::{
    ActivationId, Binding, Body, Composition, CompositionError, ContractKey, Declaration, EffectId,
    EffectKind, Entry, EntryStatus, Event, InstanceId, Limits, ResolveError, Resolved, Runtime,
    RuntimeError, Slot, Step,
};
use futures::{
    FutureExt,
    future::{AbortHandle, Abortable, LocalBoxFuture, ready},
    stream::{FuturesUnordered, StreamExt},
};
use luau_host::{
    HostConfig, HostError, INTERRUPT_DEADLINE_MSG, InterruptCheck, LuauHost, Watchdog,
};
use mlua::{Function, IntoLuaMulti, Lua, LuaSerdeExt, MultiValue, SerializeOptions, Table, Value};
use serde_json::Value as Json;
use thiserror::Error;

use crate::{
    modules::{Modules, SharedModules, SourceTree, evaluate, load},
    native::{Caller, Cancellation, METHODS, NativeEntry, NativeMethod, TaskId},
};

const HOST_GONE: &str = "the plugin host is gone";
const ACTIVATION_ENDED: &str = "the activation has ended";
const HANDLER_GONE: &str = "the handler is gone";
const NEEDS_OWNER: &str = "the first argument is the owner of a context";
const OWNERS: &str = "ukai_owners";
/// What starts each definition.
const STARTS: &str = "ukai_starts";
pub const NOT_A_DEFINITION: &str = "not a plugin definition, which is what `plugin.define`, `plugin.provider` and `plugin.consumer` return";
/// Tells the handlers of a registry apart.
const NAME_FIELD: &str = "name";
pub const NOT_GRANTED: &str = "not granted";
pub const NOT_DECLARED: &str = "its entry does not declare";
pub const NARROWING_UNKNOWN: &str = "narrows something that does not exist";
const NOTHING_PUBLISHED: &str = "init returned without publishing, and no task is left to do it";

#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub limits: Limits,
    /// How long Lua may run without yielding.
    pub lua_slice: Duration,
    pub memory_limit: usize,
    pub guard: Guard,
}

/// Which contracts need a grant, and which modules get them without one.
#[derive(Clone, Copy, Debug)]
pub struct Guard {
    /// What the names of guarded contracts begin with.
    pub contracts: &'static str,
    /// What the names of trusted modules begin with.
    pub trusted: &'static str,
    /// Contracts that decide what is allowed. An entry that uses or serves one runs what the
    /// composition names or an older source of that, and never another package instead.
    pub exact: &'static [&'static str],
}

impl Guard {
    /// Whether a package came with the program.
    #[must_use]
    pub fn trusts(&self, package: &Package) -> bool {
        match package {
            Package::Native(_) => true,
            Package::Luau { module, .. } => module.starts_with(self.trusted),
        }
    }

    pub fn is_exact<'a>(&self, contracts: impl IntoIterator<Item = &'a ContractKey>) -> bool {
        let mut contracts = contracts.into_iter();
        contracts.any(|contract| self.exact.contains(&contract.name()))
    }

    fn lineage(&self, package: &Package, declaration: &Declaration) -> Option<String> {
        let contracts = declaration.requires.iter().chain(&declaration.provides);
        self.is_exact(contracts).then(|| match package {
            Package::Native(name) => format!("native {name}"),
            Package::Luau { module, .. } => module.clone(),
        })
    }
}

/// Contracts that the user granted, by entry.
pub type Grants = BTreeMap<String, BTreeSet<String>>;

/// Everything a composition consists of.
#[derive(Clone, Debug, Default)]
pub struct Plan {
    pub entries: Vec<Entry<Package, Json>>,
    pub grants: Grants,
    /// Entries that may not run, and why.
    pub refused: BTreeMap<String, String>,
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
    Composition(CompositionError),
    #[error("groups '{first}' and '{second}' both select project '{project}'")]
    DuplicateProject {
        project: String,
        first: String,
        second: String,
    },
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    #[error("entry '{entry}' {NARROWING_UNKNOWN}: {what}")]
    Narrowing { entry: String, what: String },
    /// The composition could not be worked out.
    #[error("{0}")]
    Evaluation(String),
}

impl From<CompositionError> for ComposeError {
    /// ukai selects a realm by project, which is a word of its users.
    fn from(error: CompositionError) -> Self {
        match error {
            CompositionError::DuplicateSelector {
                selector,
                first,
                second,
            } => Self::DuplicateProject {
                project: selector,
                first,
                second,
            },
            error => Self::Composition(error),
        }
    }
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
    #[error("{0}")]
    Native(String),
    #[error(transparent)]
    Lua(#[from] mlua::Error),
}

/// Something a plugin registered with a native contract.
#[derive(Clone, Debug)]
pub struct Handler {
    pub entry: String,
    /// The strings that its registry asks for.
    pub fields: BTreeMap<String, String>,
    key: (ActivationId, EffectId),
}

struct Registration {
    registry: &'static str,
    contract: String,
    caller: ActivationId,
    /// Whose narrowing applies, also once another source of it runs than the caller.
    entry: String,
    /// How messages name the caller.
    label: String,
    fields: BTreeMap<String, String>,
    value: Value,
    /// Why its last run failed.
    failure: Option<String>,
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

/// What an entry may, which its children and theirs may at most.
#[derive(Clone, Default)]
struct Bounds {
    /// `None` for an entry that needs no grants.
    granted: Option<BTreeSet<String>>,
    requires: BTreeSet<ContractKey>,
    provides: BTreeSet<ContractKey>,
}

impl Bounds {
    fn of(entry: &Resolved<Package, Json>) -> Self {
        let contracts = |slots: &[Slot]| slots.iter().map(|slot| slot.contract.clone()).collect();
        Self {
            granted: entry.authority.clone(),
            requires: contracts(&entry.requires),
            provides: contracts(&entry.provides),
        }
    }

    /// Why a child may not run. What the composition says about who decides, and who serves what,
    /// it says about entries, so nothing of that may first turn up in a child.
    fn refuse(&self, guard: Guard, child: &Declaration) -> Option<String> {
        let granted = self.granted.as_ref();
        if let Some(missing) = granted.and_then(|has| ungranted(guard, has, &child.requires)) {
            return Some(missing);
        }
        let is_guarded = |contract: &&ContractKey| contract.name().starts_with(guard.contracts);
        let used = child
            .requires
            .iter()
            .filter(|contract| guard.is_exact([*contract]));
        let used = used.filter(|contract| !self.requires.contains(contract));
        let served = child.provides.iter().filter(is_guarded);
        let served = served.filter(|contract| !self.provides.contains(contract));
        let undeclared: Vec<String> = used.chain(served).map(ToString::to_string).collect();
        (!undeclared.is_empty()).then(|| format!("{NOT_DECLARED} {}", undeclared.join(", ")))
    }
}

struct Activation {
    /// Contracts still to be published before the load counts as done.
    unpublished: BTreeSet<String>,
    services: BTreeMap<String, Service>,
    bindings: Vec<Binding>,
    initialising: bool,
    loading: bool,
    tasks: BTreeMap<EffectId, AbortHandle>,
    bounds: Bounds,
    /// Dropped with this, which cancels what it asked for.
    _ends: flume::Sender<Infallible>,
    cancellation: Cancellation,
}

struct State {
    runtime: Runtime<Package, Json>,
    natives: BTreeMap<String, NativeEntry>,
    definitions: BTreeMap<(String, u64), Definition>,
    children: BTreeMap<InstanceId, (Definition, Bounds)>,
    registrations: BTreeMap<(ActivationId, EffectId), Registration>,
    /// Entries that could not have a name of a registry, as another one had it.
    losers: BTreeMap<String, (&'static str, String)>,
    /// Those of them whose name is free now.
    lucky: BTreeSet<String>,
    activations: BTreeMap<u64, (ActivationId, Activation)>,
    effects: BTreeMap<(ActivationId, EffectId), Function>,
    spawned: Vec<(ActivationId, EffectId, Function)>,
    last_task: u64,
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

    fn let_go(&mut self, key: (ActivationId, EffectId)) {
        let Some(gone) = self.registrations.remove(&key) else {
            return;
        };
        let name = gone.fields.get(NAME_FIELD);
        let lucky = self.losers.extract_if(.., |entry, (registry, lost)| {
            *registry == gone.registry && Some(&*lost) == name && *entry != gone.entry
        });
        self.lucky.extend(lucky.map(|(entry, _)| entry));
    }

    /// An activation that published everything and still counts as loading.
    fn published(&self) -> Option<ActivationId> {
        self.activations.values().find_map(|(id, live)| {
            (live.loading && !live.initialising && live.unpublished.is_empty()).then_some(*id)
        })
    }

    fn next_task(&mut self) -> TaskId {
        self.last_task += 1;
        TaskId(self.last_task)
    }

    fn definition(&self, instance: InstanceId) -> Option<Definition> {
        if let Some((child, _)) = self.children.get(&instance) {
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

/// Checks the grants of an entry or a child against what it requires.
fn ungranted(guard: Guard, granted: &BTreeSet<String>, requires: &[ContractKey]) -> Option<String> {
    let missing: Vec<&str> = requires
        .iter()
        .map(ContractKey::name)
        .filter(|name| name.starts_with(guard.contracts) && !granted.contains(*name))
        .collect();
    (!missing.is_empty()).then(|| format!("{NOT_GRANTED}: {}", missing.join(", ")))
}

/// Absent values are `nil` for plugins, not a null of their own.
fn to_lua(lua: &Lua, value: &Json) -> mlua::Result<Value> {
    let options = SerializeOptions::new()
        .serialize_none_to_null(false)
        .serialize_unit_to_null(false);
    lua.to_value_with(value, options)
}

/// Plain data on its way to Lua. An async native method returns it so that its future holds no VM.
struct Data(Json);

impl IntoLuaMulti for Data {
    fn into_lua_multi(self, lua: &Lua) -> mlua::Result<MultiValue> {
        to_lua(lua, &self.0)?.into_lua_multi(lua)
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
            introspection: false,
        })?;
        lua.set_app_data(SliceDeadline(Mutex::new(None)));
        let state = Arc::new(Mutex::new(State {
            runtime: Runtime::new(options.limits),
            natives,
            definitions: BTreeMap::new(),
            children: BTreeMap::new(),
            registrations: BTreeMap::new(),
            losers: BTreeMap::new(),
            lucky: BTreeSet::new(),
            activations: BTreeMap::new(),
            effects: BTreeMap::new(),
            spawned: Vec::new(),
            last_task: 0,
        }));
        let native = native_table(&lua, &Arc::downgrade(&state), options.guard)?;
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
    pub fn compose(&mut self, plan: &Plan) -> Result<(), ComposeError> {
        let mut entries = plan.entries.clone();
        stamp(&mut entries, &self.revisions);
        let previous = lock(&self.state).runtime.composition().clone();
        let mut evaluated = BTreeMap::new();
        let next = Composition::preflight(&entries, &previous, &mut |path, package, config| {
            self.declare(plan, path, package, config, &mut evaluated)
        })?;
        let mut state = lock(&self.state);
        check_narrowing(&next, &state.natives)?;
        state.definitions.extend(evaluated);
        state.runtime.reconcile(next)?;
        Ok(())
    }

    /// Takes new module sources, asks `plan` for the composition, and restarts the entries that
    /// import a changed module. An error, such as one that does not parse, keeps the old sources
    /// and changes nothing.
    pub fn reload(
        &mut self,
        sources: SourceTree,
        plan: impl FnOnce(&Self) -> Result<Plan, ComposeError>,
    ) -> Result<(), ComposeError> {
        let (affected, previous) = lock_modules(&self.modules).update(sources);
        let revisions = self.revisions.clone();
        for module in affected {
            *self.revisions.entry(module).or_default() += 1;
        }
        let composed = plan(self).and_then(|plan| self.compose(&plan));
        if composed.is_err() {
            lock_modules(&self.modules).restore(previous);
            self.revisions = revisions;
        }
        composed
    }

    /// Runs a file that only returns data, such as `ukai.luau`. It has what a plugin module has,
    /// which is no way to cause anything.
    pub fn evaluate(&self, name: &str, source: &str) -> Result<Json, String> {
        let _slice = Slice::begin(&self.lua, self.options.lua_slice);
        evaluate(&self.lua, &self.modules, name, source)
            .and_then(|value| self.lua.from_value(value))
            .map_err(|error| error.to_string())
    }

    fn declare(
        &self,
        plan: &Plan,
        path: &str,
        package: &Package,
        config: &Json,
        evaluated: &mut BTreeMap<(String, u64), Definition>,
    ) -> Result<Declaration, String> {
        let mut declaration = self.declared(plan, path, package, config, evaluated)?;
        declaration.lineage = self.options.guard.lineage(package, &declaration);
        Ok(declaration)
    }

    fn declared(
        &self,
        plan: &Plan,
        path: &str,
        package: &Package,
        config: &Json,
        evaluated: &mut BTreeMap<(String, u64), Definition>,
    ) -> Result<Declaration, String> {
        let refused = plan.refused.get(path).cloned();
        let (module, revision) = match package {
            Package::Native(name) => {
                let state = lock(&self.state);
                let native = state
                    .natives
                    .get(name)
                    .ok_or_else(|| format!("no native entry '{name}'"))?;
                (native.validate)(config)?;
                return Ok(Declaration {
                    provides: vec![native.contract.clone()],
                    refused,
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
                    .and_then(|value| read_definition(&self.lua, &value))
                    .map_err(|error| error.to_string())?;
                evaluated.insert(key, definition.clone());
                definition
            }
        };
        self.settings(&definition, config)
            .map_err(|error| error.to_string())?;
        let mut declaration = definition.declaration;
        declaration.refused = refused;
        if !self.options.guard.trusts(package) {
            let granted = plan.grants.get(path).cloned().unwrap_or_default();
            let missing = ungranted(self.options.guard, &granted, &declaration.requires);
            declaration.refused = declaration.refused.or(missing);
            declaration.authority = Some(granted);
        }
        Ok(declaration)
    }

    fn settings(&self, definition: &Definition, config: &Json) -> mlua::Result<Value> {
        let _slice = Slice::begin(&self.lua, self.options.lua_slice);
        definition.parse.call(to_lua(&self.lua, config)?)
    }

    /// Runs steps until only awaited work is left.
    pub fn settle(&mut self, now: Instant) -> Result<(), RuntimeError> {
        loop {
            self.finish_published(now)?;
            self.start_spawned();
            let step = lock(&self.state).runtime.next_step(now)?;
            let Some(step) = step else {
                self.start_spawned();
                self.forget_ended();
                if self.retry_lucky()? {
                    continue;
                }
                return Ok(());
            };
            self.run(step, now)?;
        }
    }

    /// Starts what lost a name that is free now. False if there is nothing like that yet.
    fn retry_lucky(&self) -> Result<bool, RuntimeError> {
        let mut state = lock(&self.state);
        if state.lucky.is_empty() || state.runtime.is_moving() {
            return Ok(false);
        }
        for entry in std::mem::take(&mut state.lucky) {
            state.runtime.retry(&entry)?;
        }
        Ok(true)
    }

    /// Tries everything again that failed, whatever the reason was.
    pub fn retry_failed(&mut self) -> Result<(), RuntimeError> {
        lock(&self.state).runtime.retry_failed()
    }

    /// When [`Self::settle`] has to run again even if no task finishes.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        lock(&self.state).runtime.next_deadline()
    }

    /// Waits for one drain or task to finish, or to publish the last contract of its activation.
    /// `false` means none was running.
    pub async fn wait_for_task(&mut self, now: impl Fn() -> Instant) -> Result<bool, RuntimeError> {
        self.start_spawned();
        let done = poll_fn(|context| match self.tasks.poll_next_unpin(context) {
            Poll::Pending if lock(&self.state).published().is_some() => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
            Poll::Ready(done) => Poll::Ready(Some(done)),
        })
        .await;
        let done = match done {
            None => return Ok(true),
            Some(None) => return Ok(false),
            Some(Some(done)) => done,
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
                // One that ends takes it back, and it never ran.
                if state.runtime.check(activation).is_err() {
                    continue;
                }
                let Ok((_, live)) = state.activation(activation.raw()) else {
                    continue;
                };
                live.tasks.insert(effect, abort);
            }
            let (lua, slice) = (self.lua.clone(), self.options.lua_slice);
            let value = self.call_value(activation);
            self.tasks.push(Box::pin(async move {
                let call = async { sliced(&lua, slice, task.call_async::<()>(value?)).await };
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
                if let Err(reason) = result {
                    state.runtime.task_failed(id, reason);
                }
                return Ok(());
            }
        }
        match result {
            Err(reason) => self.finish_load(id, Err(reason), now),
            Ok(()) => self.finish_if_published(id, now),
        }
    }

    /// A task may go on after it published, so this does not wait for its end.
    fn finish_published(&mut self, now: Instant) -> Result<(), RuntimeError> {
        loop {
            let published = lock(&self.state).published();
            let Some(id) = published else {
                return Ok(());
            };
            self.finish_load(id, Ok(()), now)?;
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
            let bounds = match state.children.get(&instance) {
                Some((_, bounds)) => bounds.clone(),
                None => spec.map(Bounds::of).unwrap_or_default(),
            };
            let unpublished = definition
                .iter()
                .flat_map(|definition| &definition.declaration.provides)
                .map(ToString::to_string)
                .collect();
            let services = native
                .iter()
                .map(|native| (native.contract.to_string(), Service::Native(native.clone())))
                .collect();
            let (ends, ended) = flume::bounded(0);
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
                        bounds,
                        _ends: ends,
                        cancellation: Cancellation(Some(ended)),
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
    fn forget_ended(&self) {
        let mut state = lock(&self.state);
        let State {
            runtime,
            activations,
            effects,
            children,
            registrations,
            definitions,
            ..
        } = &mut *state;
        // Every reload of a module gives it another revision.
        let needed: BTreeSet<(&str, u64)> = runtime
            .specs()
            .filter_map(|spec| match &spec.package {
                Package::Native(_) => None,
                Package::Luau { module, revision } => Some((module.as_str(), *revision)),
            })
            .collect();
        definitions.retain(|(module, revision), _| needed.contains(&(module.as_str(), *revision)));
        activations.retain(|_, (id, _)| runtime.is_live(*id));
        let live: BTreeSet<ActivationId> = activations.values().map(|(id, _)| *id).collect();
        effects.retain(|(id, _), _| live.contains(id));
        registrations.retain(|(id, _), _| live.contains(id));
        children.retain(|instance, _| runtime.knows(*instance));
    }

    /// Calls a method of whatever serves `contract` for `project`, as the daemon itself. The future
    /// stands on its own, so calls run beside each other and beside tasks. Whoever polls it bounds
    /// it as a whole.
    pub fn call(
        &self,
        contract: &ContractKey,
        project: Option<&str>,
        method: &str,
        argument: &Json,
    ) -> LocalBoxFuture<'static, Result<Json, CallError>> {
        self.start_call(contract, project, method, argument)
            .unwrap_or_else(|error| ready(Err(error)).boxed_local())
    }

    fn start_call(
        &self,
        contract: &ContractKey,
        project: Option<&str>,
        method: &str,
        argument: &Json,
    ) -> Result<LocalBoxFuture<'static, Result<Json, CallError>>, CallError> {
        let (provider, service) = {
            let mut state = lock(&self.state);
            let id = state.runtime.resolve(contract, project)?;
            let (_, live) = state.activation(id.raw())?;
            (id, live.services.get(&contract.to_string()).cloned())
        };
        let missing = || CallError::NoMethod {
            contract: contract.clone(),
            method: method.to_owned(),
        };
        let service = match service.ok_or_else(missing)? {
            Service::Luau(service) => service,
            Service::Native(native) => {
                let arguments = vec![argument.clone()];
                let caller = Caller::host(lock(&self.state).next_task());
                return match native.methods.get(method) {
                    Some(NativeMethod::Sync(method)) => {
                        let result = method(&caller, arguments).map_err(CallError::Native);
                        Ok(ready(result).boxed_local())
                    }
                    Some(NativeMethod::Async(method)) => {
                        let result = method(caller, arguments);
                        Ok(result
                            .map(|result| result.map_err(CallError::Native))
                            .boxed_local())
                    }
                    Some(NativeMethod::Register { .. }) | None => Err(missing()),
                };
            }
        };
        let function = match service.as_table() {
            Some(table) => self.function_of(table, method)?,
            None => None,
        };
        let function = function.ok_or_else(missing)?;
        let argument = to_lua(&self.lua, argument)?;
        let call = self.run_function(function, (service, argument, self.call_value(provider)?));
        Ok(call.map(|result| Ok(result?)).boxed_local())
    }

    /// A function that a plugin's table has. A metatable may have a say in that, which is Lua that
    /// runs.
    fn function_of(&self, table: &Table, name: &str) -> mlua::Result<Option<Function>> {
        let _slice = Slice::begin(&self.lua, self.options.lua_slice);
        Ok(match table.get(name)? {
            Value::Function(function) => Some(function),
            _ => None,
        })
    }

    fn run_function(
        &self,
        function: Function,
        arguments: impl IntoLuaMulti + 'static,
    ) -> LocalBoxFuture<'static, mlua::Result<Json>> {
        let (lua, slice) = (self.lua.clone(), self.options.lua_slice);
        async move {
            let call = function.call_async::<Value>(arguments);
            let result = sliced(&lua, slice, call).await?;
            lua.from_value(result)
        }
        .boxed_local()
    }

    /// What Lua gets last when it runs for somebody. It is the only way to learn about the run,
    /// since a run that waited cannot rely on anything that is set beside it.
    fn call_value(&self, id: ActivationId) -> mlua::Result<Table> {
        let task = lock(&self.state).next_task();
        let table = self.lua.create_table()?;
        table.raw_set("task", task.0)?;
        let shared = Arc::downgrade(&self.state);
        table.raw_set(
            "cancelled",
            self.lua.create_function(move |_, _call: Value| {
                let state = upgrade(&shared)?;
                let state = lock(&state);
                Ok(state.runtime.check(id).is_err())
            })?,
        )?;
        let shared = Arc::downgrade(&self.state);
        table.raw_set(
            "permits",
            self.lua.create_function(
                move |_, (_call, contract, dimension, value): (Value, Table, String, String)| {
                    let name: String = contract.get("name")?;
                    let state = upgrade(&shared)?;
                    let mut state = lock(&state);
                    let Ok((_, live)) = state.activation(id.raw()) else {
                        return Ok(false);
                    };
                    let mut bindings = live.bindings.iter();
                    let is_bound = bindings.any(|binding| binding.slot.contract.name() == name);
                    let narrowing = state.runtime.narrowing(id, &name);
                    Ok(is_bound && narrowing.permits(&dimension, |allowed| allowed == value))
                },
            )?,
        )?;
        table.set_readonly(true);
        Ok(table)
    }

    /// The entry that serves `contract` for `project` right now.
    pub fn provider(
        &self,
        contract: &ContractKey,
        project: Option<&str>,
    ) -> Result<String, ResolveError> {
        let state = lock(&self.state);
        let provider = state.runtime.resolve(contract, project)?;
        Ok(state.runtime.owner(provider).unwrap_or_default().to_owned())
    }

    /// Whether something starts or stops.
    #[must_use]
    pub fn is_moving(&self) -> bool {
        lock(&self.state).runtime.is_moving()
    }

    #[must_use]
    pub fn entries(&self) -> Vec<EntryStatus<Package>> {
        let state = lock(&self.state);
        let mut entries = state.runtime.entries();
        for entry in &mut entries {
            let failure = || {
                state.registrations.iter().find_map(|((owner, _), it)| {
                    let failure = it.failure.as_ref()?;
                    let is_its_own = it.entry == entry.path;
                    let counts = is_its_own && state.runtime.check(*owner).is_ok();
                    counts.then(|| match it.label == it.entry {
                        true => failure.clone(),
                        false => format!("'{}': {failure}", it.label),
                    })
                })
            };
            entry.diagnostic = entry.diagnostic.take().or_else(failure);
        }
        entries
    }

    /// Removed entries that could not be cleaned up and hold on to their contracts.
    #[must_use]
    pub fn stuck(&self) -> Vec<String> {
        let state = lock(&self.state);
        state
            .runtime
            .stuck()
            .into_iter()
            .map(str::to_owned)
            .collect()
    }

    /// The settings that the composition has for an entry.
    #[must_use]
    pub fn settings_of(&self, entry: &str) -> Option<Json> {
        let state = lock(&self.state);
        let entries = state.runtime.composition().entries();
        let found = entries.iter().find(|resolved| resolved.path == entry)?;
        Some(found.config.clone())
    }

    /// What is registered in `registry`, oldest first, without entries that are narrowed to other
    /// values of the `about` dimensions.
    #[must_use]
    pub fn handlers(&self, registry: &str, about: &[(&str, &str)]) -> Vec<Handler> {
        let state = lock(&self.state);
        let mut handlers: Vec<Handler> = state
            .registrations
            .iter()
            .filter(|((owner, _), registration)| {
                let narrowing = state
                    .runtime
                    .narrowing_of(&registration.entry, &registration.contract);
                registration.registry == registry
                    && state.runtime.check(*owner).is_ok()
                    && about.iter().all(|(dimension, value)| {
                        narrowing.permits(dimension, |allowed| allowed == *value)
                    })
            })
            .map(|(key, registration)| Handler {
                entry: registration.label.clone(),
                fields: registration.fields.clone(),
                key: *key,
            })
            .collect();
        handlers.sort_by_key(|handler| handler.key.1);
        handlers
    }

    /// Whether an entry, or a child of it, has a handler in `registry`.
    #[must_use]
    pub fn has_handler(&self, registry: &str, entry: &str) -> bool {
        let state = lock(&self.state);
        state.registrations.iter().any(|((owner, _), it)| {
            it.registry == registry && it.entry == entry && state.runtime.check(*owner).is_ok()
        })
    }

    /// What is wrong with a child or a task of an entry that runs.
    #[must_use]
    pub fn trouble(&self, entry: &str) -> Option<String> {
        lock(&self.state).runtime.trouble(entry)
    }

    /// Runs a handler: the function `field` of a table, or the handler itself. `None` when a table
    /// has no such field. Bounded by whoever polls it.
    pub fn handle(
        &self,
        handler: &Handler,
        field: &str,
        argument: &Json,
    ) -> LocalBoxFuture<'static, Result<Option<Json>, String>> {
        let value = lock(&self.state)
            .registrations
            .get(&handler.key)
            .map(|registration| (registration.value.clone(), registration.caller));
        let started = value
            .ok_or_else(|| mlua::Error::runtime(HANDLER_GONE))
            .and_then(|(value, caller)| {
                let argument = to_lua(&self.lua, argument)?;
                let call = self.call_value(caller)?;
                Ok(match value {
                    Value::Function(function) => {
                        Some(self.run_function(function, (argument, call)))
                    }
                    Value::Table(table) => self
                        .function_of(&table, field)?
                        .map(|function| self.run_function(function, (table, argument, call))),
                    _ => None,
                })
            });
        async move {
            let Some(call) = started.map_err(|error| error.to_string())? else {
                return Ok(None);
            };
            call.await.map(Some).map_err(|error| error.to_string())
        }
        .boxed_local()
    }

    /// Remembers how the last run of a handler ended, which [`Self::entries`] shows. Returns whether
    /// that is news.
    pub fn handled(&self, handler: &Handler, failure: Option<String>) -> bool {
        let mut state = lock(&self.state);
        let registration = state.registrations.get_mut(&handler.key);
        registration.is_some_and(|registration| {
            let is_news = registration.failure != failure;
            registration.failure = failure;
            is_news
        })
    }

    pub fn force_release(&mut self, entry: &str) -> Result<(), RuntimeError> {
        lock(&self.state).runtime.force_release(entry)
    }

    pub fn shutdown(&mut self) -> Result<(), RuntimeError> {
        lock(&self.state).runtime.shutdown()
    }

    /// Whether everything stopped after [`Self::shutdown`].
    #[must_use]
    pub fn is_empty(&self) -> bool {
        lock(&self.state).runtime.is_empty()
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

/// A limit on something that does not exist would limit nothing, without anybody noticing.
fn check_narrowing(
    composition: &Composition<Package, Json>,
    natives: &BTreeMap<String, NativeEntry>,
) -> Result<(), ComposeError> {
    let entries = composition.entries();
    let mut contracts: BTreeMap<&str, &[&str]> = entries
        .iter()
        .flat_map(|entry| entry.requires.iter().chain(&entry.provides))
        .map(|slot| (slot.contract.name(), &[][..]))
        .collect();
    contracts.extend(
        natives
            .values()
            .map(|native| (native.contract.name(), native.dimensions)),
    );
    for entry in entries {
        for (contract, narrowing) in &entry.narrowing {
            let unknown = |what: String| ComposeError::Narrowing {
                entry: entry.path.clone(),
                what,
            };
            let dimensions = contracts
                .get(contract.as_str())
                .ok_or_else(|| unknown(contract.clone()))?;
            let mut limited = narrowing.dimensions();
            if let Some(dimension) =
                limited.find(|limited| *limited != METHODS && !dimensions.contains(limited))
            {
                return Err(unknown(format!("{dimension} of {contract}")));
            }
        }
    }
    Ok(())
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

fn read_definition(lua: &Lua, value: &Value) -> mlua::Result<Definition> {
    let starts: Table = lua.named_registry_value(STARTS)?;
    let start = starts.raw_get::<Option<Function>>(value)?;
    let (Some(table), Some(start)) = (value.as_table(), start) else {
        return Err(mlua::Error::runtime(NOT_A_DEFINITION));
    };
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
            ..Declaration::default()
        },
        parse: table.get("parse")?,
        start,
    })
}

/// Forgets a key that nothing else holds.
fn weak_table(lua: &Lua) -> mlua::Result<Table> {
    let (table, weak) = (lua.create_table()?, lua.create_table()?);
    weak.raw_set("__mode", "k")?;
    table.set_metatable(Some(weak))?;
    Ok(table)
}

fn native_table(lua: &Lua, state: &Weak<Mutex<State>>, guard: Guard) -> mlua::Result<Table> {
    let table = lua.create_table()?;
    for name in [OWNERS, STARTS] {
        lua.set_named_registry_value(name, weak_table(lua)?)?;
    }
    table.set(
        "own",
        lua.create_function(|lua, (raw, owner): (u64, Table)| {
            lua.named_registry_value::<Table>(OWNERS)?
                .raw_set(owner, raw)
        })?,
    )?;
    table.set(
        "define",
        lua.create_function(|lua, (definition, start): (Table, Function)| {
            lua.named_registry_value::<Table>(STARTS)?
                .raw_set(definition, start)
        })?,
    )?;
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
        lua.create_function(move |lua, (raw, table): (u64, Table)| {
            let name: String = table.get("name")?;
            let definition = read_definition(lua, &Value::Table(table))?;
            let state = upgrade(&shared)?;
            let mut state = lock(&state);
            let (id, live) = state.activation(raw)?;
            let bounds = live.bounds.clone();
            if let Some(refusal) = bounds.refuse(guard, &definition.declaration) {
                return Err(mlua::Error::runtime(format!("child: {refusal}")));
            }
            let instance = state
                .runtime
                .install_child(id, &name, definition.declaration.clone())
                .map_err(mlua::Error::external)?;
            state.children.insert(instance, (definition, bounds));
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
    let name = field.to_string()?;
    let service = {
        let state = upgrade(shared)?;
        let mut state = lock(&state);
        let (caller, live) = state.activation(raw)?;
        let slot = live
            .bindings
            .iter()
            .find(|binding| binding.slot.contract.to_string() == contract)
            .cloned()
            .ok_or_else(|| mlua::Error::runtime(format!("{contract} is not bound")))?;
        let provider = slot.generation.activation();
        // Not `check`: a provider about to stop still serves the cleanup of its consumers.
        if !state.runtime.is_live(provider) {
            return Err(mlua::Error::runtime(format!(
                "service {contract} is gone: its provider has stopped"
            )));
        }
        let narrowing = state.runtime.narrowing(caller, slot.slot.contract.name());
        if !narrowing.permits(METHODS, |allowed| allowed == name) {
            return Err(mlua::Error::runtime(format!(
                "{contract} is narrowed, and '{name}' is not in its {METHODS}"
            )));
        }
        let (_, provider) = state.activation(provider.raw())?;
        provider.services.get(contract).cloned()
    };
    match service {
        Some(Service::Luau(Value::Table(service))) => service.get(field),
        Some(Service::Native(native)) => match native.methods.get(&name) {
            Some(method) => {
                native_function(lua, shared, raw, native.contract.name(), method.clone())
                    .map(Value::Function)
            }
            None => Ok(Value::Nil),
        },
        Some(Service::Luau(_)) | None => Err(mlua::Error::runtime(format!(
            "service {contract} has no fields"
        ))),
    }
}

fn caller(shared: &Weak<Mutex<State>>, raw: u64, contract: &str) -> mlua::Result<Caller> {
    let state = upgrade(shared)?;
    let mut state = lock(&state);
    let (activation, live) = state.activation(raw)?;
    let cancellation = live.cancellation.clone();
    Ok(Caller {
        task: state.next_task(),
        cancellation,
        activation: Some(activation),
        entry: state
            .runtime
            .owner(activation)
            .unwrap_or_default()
            .to_owned(),
        narrowing: state.runtime.narrowing(activation, contract),
    })
}

/// A method for Lua. The service itself comes first, as in `service:method()`.
fn native_function(
    lua: &Lua,
    shared: &Weak<Mutex<State>>,
    raw: u64,
    contract: &str,
    method: NativeMethod,
) -> mlua::Result<Function> {
    let (shared, contract) = (Weak::clone(shared), contract.to_owned());
    let plain = |lua: &Lua, arguments: MultiValue| -> mlua::Result<Vec<Json>> {
        arguments
            .into_iter()
            .skip(1)
            .map(|argument| lua.from_value(argument))
            .collect()
    };
    match method {
        NativeMethod::Sync(method) => lua.create_function(move |lua, arguments: MultiValue| {
            let caller = caller(&shared, raw, &contract)?;
            method(&caller, plain(lua, arguments)?)
                .map(Data)
                .map_err(mlua::Error::runtime)
        }),
        NativeMethod::Async(method) => {
            lua.create_async_function(move |lua, arguments: MultiValue| {
                // Nothing of the VM goes into the future, which the collector may drop.
                let started = caller(&shared, raw, &contract)
                    .and_then(|caller| Ok(method(caller, plain(&lua, arguments)?)));
                drop(lua);
                async move { started?.await.map(Data).map_err(mlua::Error::runtime) }
            })
        }
        NativeMethod::Register {
            registry,
            fields,
            hooks,
        } => lua.create_function(
            move |lua, (_service, owner, value): (Value, Table, Value)| {
                let owners: Table = lua.named_registry_value(OWNERS)?;
                let owner = owners
                    .raw_get::<Option<u64>>(owner)?
                    .ok_or_else(|| mlua::Error::runtime(NEEDS_OWNER))?;
                let fields = handler_fields(&value, fields)?;
                check_hooks(&value, hooks)?;
                register(
                    lua,
                    &shared,
                    (raw, owner),
                    registry,
                    &contract,
                    fields,
                    value,
                )
            },
        ),
    }
}

fn handler_fields(handler: &Value, names: &[&str]) -> mlua::Result<BTreeMap<String, String>> {
    match handler {
        Value::Function(_) if names.is_empty() => Ok(BTreeMap::new()),
        Value::Table(table) => names
            .iter()
            .map(|name| {
                let text = table
                    .get::<Option<String>>(*name)?
                    .ok_or_else(|| mlua::Error::runtime(format!("the handler has no '{name}'")))?;
                Ok(((*name).to_owned(), text))
            })
            .collect(),
        _ => Err(mlua::Error::runtime(format!(
            "a handler is no {}",
            handler.type_name()
        ))),
    }
}

/// A misspelled hook would never be asked, without anybody noticing.
fn check_hooks(handler: &Value, hooks: &[&str]) -> mlua::Result<()> {
    if hooks.is_empty() {
        return Ok(());
    }
    let refused = |what: String| {
        let hooks = hooks.join("' and '");
        mlua::Error::runtime(format!("{what}, and its functions can be '{hooks}'"))
    };
    let table = handler
        .as_table()
        .ok_or_else(|| refused("the handler is not a table".to_owned()))?;
    for pair in table.pairs::<Value, Value>() {
        let (name, value) = pair?;
        let name = name.to_string()?;
        if value.is_function() && !hooks.contains(&name.as_str()) {
            return Err(refused(format!("the handler has a function '{name}'")));
        }
    }
    let mut is_asked = false;
    for hook in hooks {
        match table.get::<Value>(*hook)? {
            Value::Nil => {}
            Value::Function(_) => is_asked = true,
            _ => return Err(refused(format!("'{hook}' of the handler is no function"))),
        }
    }
    if !is_asked {
        return Err(refused("the handler has no function".to_owned()));
    }
    Ok(())
}

fn register(
    lua: &Lua,
    shared: &Weak<Mutex<State>>,
    (raw, owner): (u64, u64),
    registry: &'static str,
    contract: &str,
    fields: BTreeMap<String, String>,
    value: Value,
) -> mlua::Result<()> {
    let state = upgrade(shared)?;
    let mut state = lock(&state);
    let (caller, _) = state.activation(raw)?;
    // A replacement starts before the one it replaces stops, and brings the same names.
    let entry = state.runtime.owner(caller).unwrap_or_default().to_owned();
    let label = state.runtime.entry_name(caller).unwrap_or_default();
    let taken = fields.contains_key(NAME_FIELD)
        && state.registrations.values().any(|other| {
            other.registry == registry
                && other.fields.get(NAME_FIELD) == fields.get(NAME_FIELD)
                && other.entry != entry
        });
    let (owner, _) = state.activation(owner)?;
    if taken {
        let name = fields.get(NAME_FIELD).cloned().unwrap_or_default();
        let refusal = format!("'{name}' is registered already");
        let loser = state.runtime.owner(owner).unwrap_or_default().to_owned();
        state.losers.insert(loser, (registry, name));
        return Err(mlua::Error::runtime(refusal));
    }
    let effect = state
        .runtime
        .add_effect(owner, EffectKind::Inverse)
        .map_err(mlua::Error::external)?;
    let key = (owner, effect);
    let registered = Weak::clone(shared);
    let inverse = lua.create_function(move |_, ()| {
        let state = upgrade(&registered)?;
        lock(&state).let_go(key);
        Ok(())
    })?;
    state.effects.insert(key, inverse);
    let registration = Registration {
        registry,
        contract: contract.to_owned(),
        caller,
        entry,
        label,
        fields,
        value,
        failure: None,
    };
    state.registrations.insert(key, registration);
    Ok(())
}
