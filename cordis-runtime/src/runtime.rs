//! Fibers: entries in motion, the effects they hold, and the steps the host runs for them.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::{Duration, Instant},
};

use cordis_graph::{
    Action, ActivationId, Binding, ContractKey, Diagnostic, Graph, GraphError, InstanceId, Intent,
    LifecycleState, LoadOutcome, LoadResolution, Severity, Slot,
};
use thiserror::Error;

use crate::{
    composition::{Composition, Declaration, IdleReason, Realms, Resolved, slots},
    narrowing::Narrowing,
};

const LOAD_TIMED_OUT: &str = "setup did not finish before its deadline";
const DRAIN_TIMED_OUT: &str = "a drain did not finish before its deadline";
const OLD_SOURCE_RUNS: &str = "its previous source still runs";
const RELEASED: &str =
    "it was force-released, and stays idle until its source or the composition changes";

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub load: Duration,
    pub drain: Duration,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct EffectId(u64);

impl EffectId {
    #[must_use]
    pub const fn raw(self) -> u64 {
        self.0
    }

    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EffectKind {
    /// Awaited work that ends before any inverse runs.
    Drain,
    /// Undoes one acquisition, synchronously, newest first.
    Inverse,
}

/// Work for the host. It runs a step without holding the runtime and reports the result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Step {
    /// Run `init`, then call [`Runtime::finish_load`], at once or when async setup ends.
    Load {
        instance: InstanceId,
        activation: ActivationId,
        bindings: Vec<Binding>,
    },
    /// Stop async setup. Nothing more is expected from this load.
    CancelLoad { activation: ActivationId },
    /// Point the activation's services at these providers, or call [`Runtime::reload`].
    Rebind {
        instance: InstanceId,
        activation: ActivationId,
        bindings: Vec<Binding>,
    },
    /// Start a drain, then call [`Runtime::finish_effect`].
    Drain {
        activation: ActivationId,
        effect: EffectId,
    },
    /// Stop a drain that missed its deadline. Nothing more is expected from it.
    CancelDrain {
        activation: ActivationId,
        effect: EffectId,
    },
    /// Run an inverse, then call [`Runtime::finish_effect`].
    Invert {
        activation: ActivationId,
        effect: EffectId,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Event {
    Active {
        entry: String,
    },
    Stopped {
        entry: String,
    },
    LoadFailed {
        entry: String,
        reason: String,
        /// The entry keeps running, or goes back to, its previous source.
        fell_back: bool,
    },
    CleanupFailed {
        entry: String,
        reason: String,
    },
    Blocked {
        entry: String,
        reason: String,
    },
    /// Work beside an activation raised. The entry keeps running.
    TaskFailed {
        entry: String,
        reason: String,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EntryState {
    pub instance: InstanceId,
    pub state: LifecycleState,
    /// Force-released, and idle until its source or place in the composition changes.
    pub released: bool,
}

/// How an entry of the composition is doing, for the user.
#[derive(Clone, Debug, PartialEq)]
pub struct EntryStatus<P> {
    pub path: String,
    /// What runs, which is not what the composition names while a replacement starts or after a
    /// force-release.
    pub package: P,
    /// `None` for an entry that is not to run.
    pub state: Option<LifecycleState>,
    pub released: bool,
    pub requires: Vec<Slot>,
    pub provides: Vec<Slot>,
    pub diagnostic: Option<String>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RuntimeError {
    #[error("no entry '{0}' is running")]
    UnknownEntry(String),
    #[error("the activation has ended")]
    ActivationEnded,
    #[error(transparent)]
    Graph(#[from] GraphError),
}

#[derive(Debug, Error, PartialEq, Eq)]
#[error("{contract} has no active provider in {realm}{}", .cause.as_ref().map(|cause| format!(": {cause}")).unwrap_or_default())]
pub struct ResolveError {
    pub contract: ContractKey,
    pub realm: String,
    pub cause: Option<String>,
}

#[derive(Debug)]
struct Fiber<P, C> {
    /// What the composition asks for.
    wanted: Resolved<P, C>,
    /// What runs, or what a replacement falls back to.
    current: Installed<P, C>,
    successor: Option<Installed<P, C>>,
    released: bool,
    last_error: Option<String>,
}

#[derive(Clone, Debug)]
struct Installed<P, C> {
    instance: InstanceId,
    spec: Resolved<P, C>,
    /// Started in turn if this one fails and nothing else serves the entry.
    previous: Option<Box<Resolved<P, C>>>,
}

impl<P, C> Installed<P, C> {
    fn specs(&self) -> impl Iterator<Item = &Resolved<P, C>> {
        let previous = self.previous.iter().flat_map(|spec| spec.with_fallback());
        self.spec.with_fallback().chain(previous)
    }
}

#[derive(Clone, Debug)]
struct Other {
    label: String,
    /// The path of the entry that it belongs to, however many parents are between them.
    entry: String,
    realms: Realms,
    /// Only of a child. The rest say it in their entry.
    last_error: Option<String>,
}

impl Other {
    fn is_child(&self) -> bool {
        self.label != self.entry
    }

    fn leaving(entry: &str) -> Self {
        Self {
            label: entry.to_owned(),
            entry: entry.to_owned(),
            realms: Realms::new(),
            last_error: None,
        }
    }
}

#[derive(Debug)]
struct Activation {
    instance: InstanceId,
    effects: BTreeMap<EffectId, EffectKind>,
    phase: Phase,
    /// Why the last task that failed did.
    task_error: Option<String>,
}

#[derive(Debug)]
enum Phase {
    Loading { deadline: Instant },
    Active,
    Ending(Ending),
}

#[derive(Debug)]
struct Ending {
    outcome: Outcome,
    draining: BTreeSet<EffectId>,
    deadline: Instant,
    inverting: Option<EffectId>,
    failed: bool,
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
    Unload,
    Rollback(LoadOutcome),
}

#[derive(Debug)]
pub struct Runtime<P, C> {
    graph: Graph,
    composition: Composition<P, C>,
    fibers: BTreeMap<String, Fiber<P, C>>,
    /// Instances that are not an entry's own: children, and activations on their way out.
    others: BTreeMap<InstanceId, Other>,
    /// The limits of entries that left the composition and are still cleaning up.
    left: BTreeMap<String, BTreeMap<String, Narrowing>>,
    /// Installed instances whose contracts another entry has yet to give up.
    waiting: BTreeSet<InstanceId>,
    activations: BTreeMap<ActivationId, Activation>,
    steps: VecDeque<Step>,
    events: Vec<Event>,
    limits: Limits,
    next_effect: u64,
}

impl<P: Clone + PartialEq, C: Clone + PartialEq> Runtime<P, C> {
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            graph: Graph::new(),
            composition: Composition::default(),
            fibers: BTreeMap::new(),
            others: BTreeMap::new(),
            left: BTreeMap::new(),
            waiting: BTreeSet::new(),
            activations: BTreeMap::new(),
            steps: VecDeque::new(),
            events: Vec::new(),
            limits,
            next_effect: 0,
        }
    }

    #[must_use]
    pub const fn composition(&self) -> &Composition<P, C> {
        &self.composition
    }

    /// Moves to a composition that passed preflight, touching only the entries that differ.
    pub fn reconcile(&mut self, next: Composition<P, C>) -> Result<(), RuntimeError> {
        let kept: BTreeSet<&str> = next
            .entries
            .iter()
            .map(|entry| entry.path.as_str())
            .collect();
        let removed: Vec<String> = self
            .fibers
            .keys()
            .filter(|path| !kept.contains(path.as_str()))
            .cloned()
            .collect();
        for path in removed {
            if let Some(fiber) = self.fibers.remove(&path) {
                self.left.insert(path.clone(), fiber.wanted.narrowing);
                for installed in [Some(fiber.current), fiber.successor].into_iter().flatten() {
                    self.others
                        .insert(installed.instance, Other::leaving(&path));
                    self.retire(installed.instance)?;
                }
            }
        }
        let entries = next.entries.clone();
        self.composition = next;
        for spec in entries {
            self.place(spec)?;
        }
        Ok(())
    }

    fn place(&mut self, spec: Resolved<P, C>) -> Result<(), RuntimeError> {
        let Some(fiber) = self.fibers.get_mut(&spec.path) else {
            let current = self.install(spec.clone(), None)?;
            self.waiting.insert(current.instance);
            self.fibers.insert(
                spec.path.clone(),
                Fiber {
                    wanted: spec,
                    current,
                    successor: None,
                    released: false,
                    last_error: None,
                },
            );
            return Ok(());
        };
        let unchanged =
            fiber.wanted.same_activation(&spec) && fiber.wanted.fallback == spec.fallback;
        fiber.wanted = spec.clone();
        if unchanged {
            return Ok(());
        }
        fiber.released = false;
        self.replace(spec)
    }

    /// Starts `spec` in place of whatever serves its entry now.
    fn replace(&mut self, spec: Resolved<P, C>) -> Result<(), RuntimeError> {
        let path = spec.path.clone();
        let Some(abandoned) = self
            .fibers
            .get_mut(&path)
            .map(|fiber| fiber.successor.take())
        else {
            return Err(RuntimeError::UnknownEntry(path));
        };
        if let Some(abandoned) = abandoned {
            self.others
                .insert(abandoned.instance, Other::leaving(&path));
            self.retire(abandoned.instance)?;
        }
        let Some(fiber) = self.fibers.get(&path) else {
            return Err(RuntimeError::UnknownEntry(path));
        };
        if fiber.current.spec.same_activation(&spec) && self.serves(fiber.current.instance) {
            if let Some(fiber) = self.fibers.get_mut(&path) {
                fiber.last_error = None;
            }
            return Ok(());
        }
        if !spec.accepts(&fiber.current.spec) {
            return self.supersede(&path, spec);
        }
        let old = fiber.current.instance;
        // One that never ran has nothing to hand over, and the graph may have dropped it already.
        if !matches!(
            self.graph.state(old),
            Ok(LifecycleState::Active | LifecycleState::Unloading | LifecycleState::Quarantined)
        ) {
            return self.supersede(&path, spec);
        }
        let previous = self
            .serves(old)
            .then(|| Box::new(fiber.current.spec.clone()));
        let new = self.install(spec, previous)?;
        let instance = new.instance;
        if let Some(fiber) = self.fibers.get_mut(&path) {
            fiber.successor = Some(new);
        }
        match self.graph.request(self.start_of(instance)) {
            Ok(()) => return Ok(()),
            Err(GraphError::ContractQuarantined { .. }) => {}
            Err(GraphError::ContractConflict { .. } | GraphError::Quarantined(_)) => {
                self.retire(old)?;
            }
            Err(error) => return Err(error.into()),
        }
        self.waiting.insert(instance);
        Ok(())
    }

    /// A successor takes over from what the entry runs, as long as that is to run at all.
    fn start_of(&self, instance: InstanceId) -> Intent {
        let handover = self.fibers.values().find_map(|fiber| {
            let new = fiber.successor.as_ref()?;
            let old = &fiber.current;
            (new.instance == instance && self.is_wanted(old.instance)).then_some(Intent::Replace {
                old: old.instance,
                new: instance,
                overlap: !new.spec.exclusive && !old.spec.exclusive,
            })
        });
        handover.unwrap_or(Intent::Enable(instance))
    }

    /// Ends what runs in an entry before `spec` starts, with no way back to it.
    fn supersede(&mut self, entry: &str, spec: Resolved<P, C>) -> Result<(), RuntimeError> {
        let new = self.install(spec, None)?;
        self.waiting.insert(new.instance);
        let Some(fiber) = self.fibers.get_mut(entry) else {
            return Err(RuntimeError::UnknownEntry(entry.to_owned()));
        };
        fiber.last_error = None;
        let old = std::mem::replace(&mut fiber.current, new).instance;
        self.others.insert(old, Other::leaving(entry));
        self.retire(old)
    }

    fn serves(&self, instance: InstanceId) -> bool {
        self.graph.state(instance) == Ok(LifecycleState::Active) && self.is_wanted(instance)
    }

    /// Whether it runs whenever what it requires is there.
    fn is_wanted(&self, instance: InstanceId) -> bool {
        self.graph
            .intent(instance)
            .is_ok_and(|intent| intent.enabled && !intent.retired)
    }

    fn install(
        &mut self,
        spec: Resolved<P, C>,
        previous: Option<Box<Resolved<P, C>>>,
    ) -> Result<Installed<P, C>, RuntimeError> {
        let instance = self
            .graph
            .install(spec.requires.clone(), spec.provides.clone(), None)?;
        Ok(Installed {
            instance,
            spec,
            previous,
        })
    }

    fn retire(&mut self, instance: InstanceId) -> Result<(), RuntimeError> {
        self.waiting.remove(&instance);
        match self.graph.request(Intent::Dispose(instance)) {
            Ok(()) | Err(GraphError::UnknownInstance(_)) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Starts a child of a live activation. It ends before its parent does.
    pub fn install_child(
        &mut self,
        parent: ActivationId,
        name: &str,
        declaration: Declaration,
    ) -> Result<InstanceId, RuntimeError> {
        let owner = self.live_instance(parent)?;
        let label = format!("{}.{name}", self.entry_of(owner));
        let (entry, realms) = match (self.spec_of(owner), self.others.get(&owner)) {
            (Some(spec), _) => (spec.path.clone(), spec.realms.clone()),
            (None, Some(other)) => (other.entry.clone(), other.realms.clone()),
            (None, None) => return Err(RuntimeError::ActivationEnded),
        };
        let instance = self.graph.install(
            slots(&realms, declaration.requires),
            slots(&realms, declaration.provides),
            Some(owner),
        )?;
        self.others.insert(
            instance,
            Other {
                label,
                entry,
                realms,
                last_error: None,
            },
        );
        self.waiting.insert(instance);
        Ok(instance)
    }

    /// Records an effect of a live activation. Its inverse or drain runs when the activation ends.
    pub fn add_effect(
        &mut self,
        activation: ActivationId,
        kind: EffectKind,
    ) -> Result<EffectId, RuntimeError> {
        self.live_instance(activation)?;
        let effect = EffectId(self.next_effect);
        self.next_effect += 1;
        self.activation_mut(activation)?
            .effects
            .insert(effect, kind);
        Ok(effect)
    }

    /// Takes an effect the plugin disposes of early, also while its activation is ending.
    ///
    /// Returns whether the caller must run it now. `false` means it already ran or is running.
    pub fn take_effect(&mut self, activation: ActivationId, effect: EffectId) -> bool {
        self.activations.get_mut(&activation).is_some_and(|live| {
            let running = matches!(&live.phase, Phase::Ending(ending)
                if ending.inverting == Some(effect) || ending.draining.contains(&effect));
            !running && live.effects.remove(&effect).is_some()
        })
    }

    /// Whether an activation may still acquire things and serve others.
    pub fn check(&self, activation: ActivationId) -> Result<(), RuntimeError> {
        self.live_instance(activation).map(|_| ())
    }

    /// Whether an activation still exists, also while it is ending.
    #[must_use]
    pub fn is_live(&self, activation: ActivationId) -> bool {
        self.activations.contains_key(&activation)
    }

    #[must_use]
    pub fn knows(&self, instance: InstanceId) -> bool {
        self.graph.state(instance).is_ok()
    }

    /// Fails for an activation that ended or is about to, was cancelled, or is no longer wanted.
    fn live_instance(&self, activation: ActivationId) -> Result<InstanceId, RuntimeError> {
        let live = self
            .activations
            .get(&activation)
            .ok_or(RuntimeError::ActivationEnded)?;
        // The graph hears of a load that failed only once it is undone.
        let is_ending = matches!(live.phase, Phase::Ending(_));
        if !is_ending && self.graph.activation_is_valid(live.instance, activation)? {
            Ok(live.instance)
        } else {
            Err(RuntimeError::ActivationEnded)
        }
    }

    fn activation_mut(
        &mut self,
        activation: ActivationId,
    ) -> Result<&mut Activation, RuntimeError> {
        self.activations
            .get_mut(&activation)
            .ok_or(RuntimeError::ActivationEnded)
    }

    /// The next piece of work, or `None` until a report, a request or [`Self::next_deadline`].
    pub fn next_step(&mut self, now: Instant) -> Result<Option<Step>, RuntimeError> {
        loop {
            if let Some(step) = self.steps.pop_front() {
                return Ok(Some(step));
            }
            if self.expire(now)? {
                continue;
            }
            let action = self.graph.next_action();
            self.report_diagnostics();
            match action {
                Some(action) => self.start(action, now)?,
                None if self.enable_waiting()? => {}
                None => {
                    self.forget_removed();
                    return Ok(None);
                }
            }
        }
    }

    /// When [`Self::next_step`] has to run again even if nothing is reported.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.activations
            .values()
            .filter_map(|activation| match &activation.phase {
                Phase::Loading { deadline } => Some(*deadline),
                Phase::Ending(ending) if !ending.draining.is_empty() => Some(ending.deadline),
                Phase::Active | Phase::Ending(_) => None,
            })
            .min()
    }

    fn expire_load(&mut self, activation: ActivationId, now: Instant) -> Result<(), RuntimeError> {
        let instance = self.activation_mut(activation)?.instance;
        self.graph.expire_load(instance, activation)?;
        self.steps.push_back(Step::CancelLoad { activation });
        self.end(
            activation,
            Outcome::Rollback(LoadOutcome::Failed),
            now,
            Some(LOAD_TIMED_OUT.to_owned()),
        )
    }

    fn expire(&mut self, now: Instant) -> Result<bool, RuntimeError> {
        let expired =
            self.activations
                .iter()
                .find_map(|(id, activation)| match &activation.phase {
                    Phase::Loading { deadline } if *deadline <= now => Some((*id, true)),
                    Phase::Ending(ending)
                        if !ending.draining.is_empty() && ending.deadline <= now =>
                    {
                        Some((*id, false))
                    }
                    _ => None,
                });
        let Some((activation, loading)) = expired else {
            return Ok(false);
        };
        if loading {
            self.expire_load(activation, now)?;
            return Ok(true);
        }
        let live = self.activation_mut(activation)?;
        let late = match &mut live.phase {
            Phase::Ending(ending) => std::mem::take(&mut ending.draining),
            Phase::Loading { .. } | Phase::Active => BTreeSet::new(),
        };
        live.effects.retain(|effect, _| !late.contains(effect));
        self.steps.extend(
            late.into_iter()
                .map(|effect| Step::CancelDrain { activation, effect }),
        );
        self.cleanup_failed(activation, DRAIN_TIMED_OUT.to_owned())?;
        self.advance(activation)?;
        Ok(true)
    }

    fn start(&mut self, action: Action, now: Instant) -> Result<(), RuntimeError> {
        match action {
            Action::BeginLoad {
                instance,
                activation,
            } => {
                let bindings = self
                    .graph
                    .live(instance, activation)
                    .map(|(_, bindings)| bindings.to_vec())
                    .unwrap_or_default();
                self.activations.insert(
                    activation,
                    Activation {
                        instance,
                        effects: BTreeMap::new(),
                        phase: Phase::Loading {
                            deadline: now + self.limits.load,
                        },
                        task_error: None,
                    },
                );
                self.steps.push_back(Step::Load {
                    instance,
                    activation,
                    bindings,
                });
            }
            Action::CancelLoad { activation, .. } => {
                if matches!(
                    self.activation_mut(activation)?.phase,
                    Phase::Loading { .. }
                ) {
                    self.steps.push_back(Step::CancelLoad { activation });
                    self.end(
                        activation,
                        Outcome::Rollback(LoadOutcome::Cancelled),
                        now,
                        None,
                    )?;
                }
            }
            Action::Rebind {
                instance,
                activation,
                bindings,
            } => self.steps.push_back(Step::Rebind {
                instance,
                activation,
                bindings,
            }),
            Action::BeginUnload { activation, .. } => {
                self.end(activation, Outcome::Unload, now, None)?;
            }
        }
        Ok(())
    }

    /// Reports `init`. A result for a load that was cancelled or timed out is refused.
    pub fn finish_load(
        &mut self,
        activation: ActivationId,
        result: Result<(), String>,
        now: Instant,
    ) -> Result<(), RuntimeError> {
        let live = self.activation_mut(activation)?;
        let instance = live.instance;
        let Phase::Loading { deadline } = live.phase else {
            return Err(RuntimeError::ActivationEnded);
        };
        if result.is_ok() && deadline <= now {
            return self.expire_load(activation, now);
        }
        if let Err(reason) = result {
            return self.end(
                activation,
                Outcome::Rollback(LoadOutcome::Failed),
                now,
                Some(reason),
            );
        }
        match self
            .graph
            .complete_load(instance, activation, LoadOutcome::Success)?
        {
            LoadResolution::Published(_) => {
                self.activation_mut(activation)?.phase = Phase::Active;
                self.published(instance);
            }
            LoadResolution::Rejected => {
                self.end(
                    activation,
                    Outcome::Rollback(LoadOutcome::Cancelled),
                    now,
                    None,
                )?;
            }
            LoadResolution::Ended(_) => {
                self.activations.remove(&activation);
            }
        }
        Ok(())
    }

    fn published(&mut self, instance: InstanceId) {
        let entry = self.entry_of(instance);
        let other = self.others.get_mut(&instance);
        if let Some(child) = other.filter(|other| other.is_child()) {
            child.last_error = None;
        } else if let Some(fiber) = self.fibers.get_mut(&entry) {
            if let Some(successor) = fiber
                .successor
                .take_if(|successor| successor.instance == instance)
            {
                self.others
                    .insert(fiber.current.instance, Other::leaving(&entry));
                fiber.current = successor;
            }
            fiber.current.previous = None;
            // An older source that is back does not make up for the one that failed.
            if fiber.released || fiber.current.spec.same_activation(&fiber.wanted) {
                fiber.last_error = None;
            }
        }
        self.events.push(Event::Active { entry });
    }

    /// Reports a drain or an inverse.
    pub fn finish_effect(
        &mut self,
        activation: ActivationId,
        effect: EffectId,
        result: Result<(), String>,
    ) -> Result<(), RuntimeError> {
        let live = self.activation_mut(activation)?;
        let Phase::Ending(ending) = &mut live.phase else {
            return Err(RuntimeError::ActivationEnded);
        };
        if ending.inverting == Some(effect) {
            ending.inverting = None;
        } else if !ending.draining.remove(&effect) {
            return Err(RuntimeError::ActivationEnded);
        }
        live.effects.remove(&effect);
        if let Err(reason) = result {
            self.cleanup_failed(activation, reason)?;
        }
        self.advance(activation)
    }

    fn cleanup_failed(
        &mut self,
        activation: ActivationId,
        reason: String,
    ) -> Result<(), RuntimeError> {
        let live = self.activation_mut(activation)?;
        let instance = live.instance;
        if let Phase::Ending(ending) = &mut live.phase {
            ending.failed = true;
        }
        self.graph.mark_cleanup_failed(instance, activation)?;
        if let Some(last_error) = self.last_error(instance) {
            *last_error = Some(reason.clone());
        }
        let entry = self.entry_of(instance);
        self.events.push(Event::CleanupFailed { entry, reason });
        Ok(())
    }

    /// Where an instance says what is wrong with it.
    fn last_error(&mut self, instance: InstanceId) -> Option<&mut Option<String>> {
        let entry = self.entry_of(instance);
        match self.others.get_mut(&instance) {
            Some(other) if other.is_child() => Some(&mut other.last_error),
            _ => {
                let fiber = self.fibers.get_mut(&entry)?;
                Some(&mut fiber.last_error)
            }
        }
    }

    fn end(
        &mut self,
        activation: ActivationId,
        outcome: Outcome,
        now: Instant,
        failure: Option<String>,
    ) -> Result<(), RuntimeError> {
        let deadline = now + self.limits.drain;
        let live = self.activation_mut(activation)?;
        let instance = live.instance;
        let draining: BTreeSet<EffectId> = live
            .effects
            .iter()
            .filter_map(|(effect, kind)| (*kind == EffectKind::Drain).then_some(*effect))
            .collect();
        let drains: Vec<Step> = draining
            .iter()
            .map(|effect| Step::Drain {
                activation,
                effect: *effect,
            })
            .collect();
        live.phase = Phase::Ending(Ending {
            outcome,
            draining,
            deadline,
            inverting: None,
            failed: false,
        });
        self.steps.extend(drains);
        if let Some(reason) = failure {
            self.load_failed(instance, reason);
        }
        self.advance(activation)
    }

    /// Runs the newest remaining inverse, or tells the graph the activation is gone.
    ///
    /// Effects stay in the ledger until their turn, so an inverse can dispose of another one.
    fn advance(&mut self, activation: ActivationId) -> Result<(), RuntimeError> {
        let live = self.activation_mut(activation)?;
        let Phase::Ending(ending) = &mut live.phase else {
            return Ok(());
        };
        if !ending.draining.is_empty() || ending.inverting.is_some() {
            return Ok(());
        }
        if let Some(effect) = live.effects.keys().next_back().copied() {
            ending.inverting = Some(effect);
            self.steps.push_back(Step::Invert { activation, effect });
            return Ok(());
        }
        let (outcome, failed, instance) = (ending.outcome, ending.failed, live.instance);
        self.activations.remove(&activation);
        let entry = self.entry_of(instance);
        match outcome {
            Outcome::Unload => {
                self.graph.complete_unload(instance, activation, !failed)?;
                self.events.push(Event::Stopped { entry });
            }
            Outcome::Rollback(outcome) => {
                self.graph.complete_load(instance, activation, outcome)?;
                self.settle_failed(&entry, instance)?;
            }
        }
        Ok(())
    }

    fn load_failed(&mut self, instance: InstanceId, reason: String) {
        if let Some(last_error) = self.last_error(instance) {
            *last_error = Some(reason.clone());
        }
        let entry = self.entry_of(instance);
        let fell_back = self.fibers.get(&entry).is_some_and(|fiber| {
            [Some(&fiber.current), fiber.successor.as_ref()]
                .into_iter()
                .flatten()
                .any(|installed| installed.instance == instance && installed.previous.is_some())
        });
        self.events.push(Event::LoadFailed {
            entry,
            reason,
            fell_back,
        });
    }

    /// Gives up on a replacement that failed: the old instance keeps its place, or its source runs
    /// again. One without either is what the entry runs from then on, to be tried again.
    fn settle_failed(&mut self, entry: &str, instance: InstanceId) -> Result<(), RuntimeError> {
        let failed = matches!(
            self.graph.state(instance),
            Ok(LifecycleState::Failed | LifecycleState::Quarantined)
        );
        let Some(fiber) = self.fibers.get_mut(entry) else {
            return Ok(());
        };
        if !failed {
            return Ok(());
        }
        let old = fiber.current.instance;
        let is_old_wanted = self
            .graph
            .intent(old)
            .is_ok_and(|intent| intent.enabled && !intent.retired);
        let Some(mut successor) = fiber.successor.take_if(|successor| {
            successor.instance == instance && (successor.previous.is_some() || !is_old_wanted)
        }) else {
            return Ok(());
        };
        let Some(previous) = successor.previous.take() else {
            fiber.current = successor;
            self.others.insert(old, Other::leaving(entry));
            return Ok(());
        };
        if is_old_wanted {
            self.others.insert(instance, Other::leaving(entry));
            return self.retire(instance);
        }
        self.others.insert(instance, Other::leaving(entry));
        self.others.insert(old, Other::leaving(entry));
        self.retire(instance)?;
        let current = self.install(*previous, None)?;
        self.waiting.insert(current.instance);
        if let Some(fiber) = self.fibers.get_mut(entry) {
            fiber.current = current;
        }
        Ok(())
    }

    /// Enables installed instances once nothing else reserves their contracts.
    fn enable_waiting(&mut self) -> Result<bool, RuntimeError> {
        let mut progressed = false;
        for instance in self.waiting.clone() {
            let start = self.start_of(instance);
            match (self.graph.request(start), start) {
                (Ok(()), _) => {
                    self.waiting.remove(&instance);
                    progressed = true;
                }
                (
                    Err(GraphError::ContractConflict { .. } | GraphError::Quarantined(_)),
                    Intent::Replace { old, .. },
                ) => {
                    self.retire(old)?;
                    progressed = true;
                }
                (Err(GraphError::ContractConflict { .. }), _) => {}
                (Err(error @ GraphError::ContractQuarantined { .. }), _) => {
                    self.blocked(instance, error.to_string());
                }
                (Err(GraphError::UnknownInstance(_) | GraphError::Retired(_)), _) => {
                    self.waiting.remove(&instance);
                }
                (Err(GraphError::ShuttingDown), _) => {
                    self.waiting.clear();
                    return Ok(false);
                }
                (Err(error), _) => return Err(error.into()),
            }
        }
        Ok(progressed)
    }

    fn report_diagnostics(&mut self) {
        for Diagnostic { instance, kind } in self.graph.take_diagnostics() {
            let reason = kind.describe(&|id| self.entry_of(id));
            match self.others.get_mut(&instance) {
                // It may wait for good, which is what an optional dependency is for.
                Some(child) if child.is_child() && kind.severity() == Severity::Waiting => {
                    child.last_error = None;
                    let entry = self.entry_of(instance);
                    self.events.push(Event::Blocked { entry, reason });
                }
                _ => self.blocked(instance, reason),
            }
        }
    }

    fn blocked(&mut self, instance: InstanceId, reason: String) {
        if let Some(last_error) = self.last_error(instance) {
            if last_error.as_ref() == Some(&reason) {
                return;
            }
            *last_error = Some(reason.clone());
        }
        let entry = self.entry_of(instance);
        self.events.push(Event::Blocked { entry, reason });
    }

    fn forget_removed(&mut self) {
        let graph = &self.graph;
        self.others
            .retain(|instance, _| graph.state(*instance).is_ok());
        let others = &self.others;
        self.left
            .retain(|entry, _| others.values().any(|other| other.entry == *entry));
    }

    /// Restarts an entry's activation from its current source.
    pub fn reload(&mut self, entry: &str) -> Result<(), RuntimeError> {
        let instance = self.fiber(entry)?.current.instance;
        Ok(self.graph.request(Intent::Reload(instance))?)
    }

    /// Tries again what an entry and its children are to run, where that failed. Whatever runs as it
    /// is asked for goes on.
    pub fn retry(&mut self, entry: &str) -> Result<(), RuntimeError> {
        let Some(fiber) = self.fibers.get(entry) else {
            return Ok(());
        };
        if fiber.released || fiber.successor.is_some() {
            return Ok(());
        }
        let current = &fiber.current;
        let is_older = !current.spec.same_activation(&fiber.wanted);
        if is_older && self.graph.state(current.instance) != Ok(LifecycleState::Quarantined) {
            self.replace(fiber.wanted.clone())?;
        }
        let own = self.fiber(entry)?.current.instance;
        let children = self
            .others
            .iter()
            .filter(|(_, other)| other.is_child() && other.entry == entry)
            .map(|(instance, _)| *instance);
        let failed: Vec<InstanceId> = children
            .chain([own])
            .filter(|instance| {
                self.is_wanted(*instance)
                    && self.graph.state(*instance) == Ok(LifecycleState::Failed)
            })
            .collect();
        for instance in failed {
            match self.graph.request(Intent::Reload(instance)) {
                Ok(()) => {}
                Err(
                    GraphError::ContractConflict { .. } | GraphError::ContractQuarantined { .. },
                ) => {
                    self.waiting.insert(instance);
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// [`Self::retry`] for every entry. One that cannot be tried does not keep the others.
    pub fn retry_failed(&mut self) -> Result<(), RuntimeError> {
        let entries: Vec<String> = self.fibers.keys().cloned().collect();
        let tried = entries.iter().map(|entry| self.retry(entry));
        tried.fold(Ok(()), Result::and)
    }

    /// Clears a quarantined entry. It stays idle until its source or the composition changes, and
    /// the entry it displaced serves again, if that may run in its place.
    pub fn force_release(&mut self, entry: &str) -> Result<(), RuntimeError> {
        if !self.fibers.contains_key(entry) {
            return self.release_removed(entry);
        }
        let fiber = self.fiber(entry)?;
        let stuck = [fiber.successor.as_ref(), Some(&fiber.current)]
            .into_iter()
            .flatten()
            .map(|installed| installed.instance)
            .chain(
                self.others
                    .iter()
                    .filter_map(|(instance, other)| (other.entry == entry).then_some(*instance)),
            )
            .find(|instance| self.graph.state(*instance) == Ok(LifecycleState::Quarantined))
            .unwrap_or(fiber.current.instance);
        let fallback = fiber.wanted.fallback.as_deref().cloned();
        let idle = stuck == fiber.current.instance && fiber.successor.is_none();
        self.graph.request(Intent::ForceRelease(stuck))?;
        if let Some(last_error) = self.last_error(stuck) {
            *last_error = None;
        }
        if let Some(fiber) = self.fibers.get_mut(entry)
            && idle
        {
            fiber.released = true;
        }
        match fallback {
            Some(spec) if idle => self.supersede(entry, spec),
            _ => Ok(()),
        }
    }

    /// An entry that left the composition may still hold its contracts.
    fn release_removed(&mut self, entry: &str) -> Result<(), RuntimeError> {
        let stuck = self.others.iter().find_map(|(instance, other)| {
            let quarantined = self.graph.state(*instance) == Ok(LifecycleState::Quarantined);
            (other.entry == entry && quarantined).then_some(*instance)
        });
        let stuck = stuck.ok_or_else(|| RuntimeError::UnknownEntry(entry.to_owned()))?;
        self.graph.request(Intent::ForceRelease(stuck))?;
        self.retire(stuck)
    }

    /// Stops everything. The runtime is done when [`Self::next_step`] returns `None` and
    /// [`Self::is_empty`] holds.
    pub fn shutdown(&mut self) -> Result<(), RuntimeError> {
        self.waiting.clear();
        Ok(self.graph.request(Intent::Shutdown)?)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.graph.is_empty()
    }

    /// The activation that serves `contract` for `selector`. It never looks outside the selector's
    /// realm.
    pub fn resolve(
        &self,
        contract: &ContractKey,
        selector: Option<&str>,
    ) -> Result<ActivationId, ResolveError> {
        let realm = self.composition.realm_of(selector, contract.name());
        let slot = Slot::new(realm, contract.clone());
        self.graph
            .active_provider(&slot)
            .map(|(_, generation)| generation.activation())
            .ok_or_else(|| ResolveError {
                contract: contract.clone(),
                realm: self.composition.describe_realm(&slot.realm),
                cause: self
                    .fibers
                    .values()
                    .find(|fiber| fiber.wanted.provides.contains(&slot))
                    .map(|fiber| match &fiber.last_error {
                        Some(error) => format!("'{}': {error}", fiber.wanted.path),
                        None if fiber.released => format!("'{}': {RELEASED}", fiber.wanted.path),
                        None => format!("'{}' is not running", fiber.wanted.path),
                    })
                    .or_else(|| self.refusal(&slot)),
            })
    }

    fn refusal(&self, slot: &Slot) -> Option<String> {
        self.composition
            .idle
            .iter()
            .find_map(|idle| match &idle.reason {
                IdleReason::Refused(reason) if idle.provides.contains(slot) => {
                    Some(format!("'{}': {reason}", idle.path))
                }
                _ => None,
            })
    }

    /// Whether something starts or stops, after which contracts may be served that are not now.
    #[must_use]
    pub fn is_moving(&self) -> bool {
        self.activations
            .values()
            .any(|activation| !matches!(activation.phase, Phase::Active))
    }

    /// Every plugin entry of the composition.
    #[must_use]
    pub fn entries(&self) -> Vec<EntryStatus<P>> {
        let running = self.fibers.values().map(|fiber| {
            let spec = &fiber.current.spec;
            EntryStatus {
                path: fiber.wanted.path.clone(),
                package: spec.package.clone(),
                state: self.graph.state(fiber.current.instance).ok(),
                released: fiber.released,
                requires: fiber.wanted.requires.clone(),
                provides: fiber.wanted.provides.clone(),
                diagnostic: self.diagnostic(fiber),
            }
        });
        let idle = self.composition.idle.iter().map(|idle| EntryStatus {
            path: idle.path.clone(),
            package: idle.package.clone(),
            state: None,
            released: false,
            requires: idle.requires.clone(),
            provides: idle.provides.clone(),
            diagnostic: match &idle.reason {
                IdleReason::Disabled => None,
                IdleReason::Refused(reason) => Some(reason.clone()),
            },
        });
        let mut entries: Vec<_> = running.chain(idle).collect();
        entries.sort_by(|one, other| one.path.cmp(&other.path));
        entries
    }

    fn diagnostic(&self, fiber: &Fiber<P, C>) -> Option<String> {
        let Some(error) = &fiber.last_error else {
            return self.trouble(&fiber.wanted.path);
        };
        let older = !fiber.current.spec.same_activation(&fiber.wanted);
        Some(if older && self.serves(fiber.current.instance) {
            format!("{error}; {OLD_SOURCE_RUNS}")
        } else {
            error.clone()
        })
    }

    /// What is wrong in an entry beside its own setup: with a child, or with a task.
    #[must_use]
    pub fn trouble(&self, entry: &str) -> Option<String> {
        let mut children = self.others.values().filter(|other| other.entry == entry);
        let child = children.find_map(|child| {
            let error = child.last_error.as_ref()?;
            Some(format!("'{}': {error}", child.label))
        });
        child.or_else(|| {
            self.activations.iter().find_map(|(id, live)| {
                let error = live.task_error.as_ref()?;
                self.belongs(*id, entry).then(|| self.attribute(*id, error))
            })
        })
    }

    /// Whether an activation is one of an entry or its children, and not on its way out.
    fn belongs(&self, activation: ActivationId, entry: &str) -> bool {
        self.owner(activation) == Some(entry) && self.check(activation).is_ok()
    }

    /// Says which child of an entry an error is from.
    fn attribute(&self, activation: ActivationId, error: &str) -> String {
        match self.entry_name(activation) {
            Some(name) if self.owner(activation) != Some(&name) => format!("'{name}': {error}"),
            _ => error.to_owned(),
        }
    }

    /// Instances outside the composition that hold on to their contracts, by entry.
    #[must_use]
    pub fn stuck(&self) -> BTreeSet<&str> {
        self.others
            .iter()
            .filter(|(instance, _)| self.graph.state(**instance) == Ok(LifecycleState::Quarantined))
            .map(|(_, other)| other.entry.as_str())
            .collect()
    }

    /// The path of the entry that an activation belongs to, also for a child.
    #[must_use]
    pub fn owner(&self, activation: ActivationId) -> Option<&str> {
        let instance = self.activations.get(&activation)?.instance;
        self.spec_of(instance)
            .map(|spec| spec.path.as_str())
            .or_else(|| {
                let other = self.others.get(&instance)?;
                Some(other.entry.as_str())
            })
    }

    /// How messages name what an activation runs, which tells a child from its entry.
    #[must_use]
    pub fn entry_name(&self, activation: ActivationId) -> Option<String> {
        self.activations
            .get(&activation)
            .map(|live| self.entry_of(live.instance))
    }

    /// The limits on an activation's use of a contract, as the composition states them now.
    #[must_use]
    pub fn narrowing(&self, activation: ActivationId, contract: &str) -> Narrowing {
        self.owner(activation)
            .map(|entry| self.narrowing_of(entry, contract))
            .unwrap_or_default()
    }

    /// The same for an entry, which goes on when one of its activations ends.
    #[must_use]
    pub fn narrowing_of(&self, entry: &str, contract: &str) -> Narrowing {
        let present = self.fibers.get(entry).map(|fiber| &fiber.wanted.narrowing);
        present
            .or_else(|| self.left.get(entry))
            .and_then(|limits| limits.get(contract).cloned())
            .unwrap_or_default()
    }

    /// Everything that an entry runs, is to run, or may go back to. What is not among them is never
    /// started again.
    pub fn specs(&self) -> impl Iterator<Item = &Resolved<P, C>> {
        self.fibers.values().flat_map(|fiber| {
            let installed = [Some(&fiber.current), fiber.successor.as_ref()];
            let installed = installed.into_iter().flatten().flat_map(Installed::specs);
            installed.chain(fiber.wanted.with_fallback())
        })
    }

    /// The source and settings an instance runs.
    #[must_use]
    pub fn spec_of(&self, instance: InstanceId) -> Option<&Resolved<P, C>> {
        self.fibers
            .values()
            .flat_map(|fiber| [Some(&fiber.current), fiber.successor.as_ref()])
            .flatten()
            .find_map(|installed| (installed.instance == instance).then_some(&installed.spec))
    }

    pub fn entry_state(&self, entry: &str) -> Result<EntryState, RuntimeError> {
        let fiber = self.fiber(entry)?;
        let instance = fiber.current.instance;
        Ok(EntryState {
            instance,
            state: self.graph.state(instance)?,
            released: fiber.released,
        })
    }

    /// Reports work of a live activation that raised. One that is ending breaks its own tasks, so
    /// those are not reported.
    pub fn task_failed(&mut self, activation: ActivationId, reason: String) {
        if let Ok(instance) = self.live_instance(activation) {
            if let Some(live) = self.activations.get_mut(&activation) {
                live.task_error = Some(reason.clone());
            }
            let entry = self.entry_of(instance);
            self.events.push(Event::TaskFailed { entry, reason });
        }
    }

    pub fn take_events(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.events)
    }

    fn fiber(&self, entry: &str) -> Result<&Fiber<P, C>, RuntimeError> {
        self.fibers
            .get(entry)
            .ok_or_else(|| RuntimeError::UnknownEntry(entry.to_owned()))
    }

    fn entry_of(&self, instance: InstanceId) -> String {
        self.spec_of(instance)
            .map(|spec| spec.path.clone())
            .or_else(|| self.others.get(&instance).map(|other| other.label.clone()))
            .unwrap_or_else(|| instance.to_string())
    }
}
