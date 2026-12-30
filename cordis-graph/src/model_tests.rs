//! Property tests check lifecycle graph invariants across generated operation sequences.
//! The model checks graph structure after each operation and each shutdown unload, then
//! verifies that a quiescent graph activates exactly the satisfiable set.

#![expect(
    clippy::unwrap_used,
    reason = "the model reports a failed graph operation by panicking, which proptest shrinks"
)]

use std::collections::{BTreeMap, BTreeSet};

use proptest::{
    prelude::*,
    test_runner::{Config, RngSeed},
};

use super::{tests::live_allocation, *};

#[derive(Clone, Debug)]
enum Op {
    Install {
        required: Vec<(u8, u8)>,
        provided: Vec<(u8, u8)>,
        parent: Option<u8>,
        enable: bool,
    },
    Intent {
        kind: u8,
        target: u8,
    },
    MarkFailure(u8),
    Replace {
        old: u8,
        new: u8,
        overlap: bool,
    },
    /// Installs an instance with the declarations of `old` and replaces `old` with it.
    Succeed {
        old: u8,
        overlap: bool,
    },
    Expire(u8),
    /// Takes the next action and leaves it in flight.
    Begin {
        child: bool,
    },
    /// Completes any action in flight, in any order.
    Finish(Finish),
}

#[derive(Clone, Copy, Debug)]
struct Finish {
    pick: u8,
    outcome: u8,
    cleanup_ok: bool,
}

const SUCCESS: Finish = Finish {
    pick: 0,
    outcome: u8::MAX,
    cleanup_ok: true,
};

#[derive(Clone, Copy, Debug)]
enum InFlight {
    Load(InstanceId, ActivationId),
    Unload(InstanceId, ActivationId),
}

#[derive(Clone, Debug)]
struct Declared {
    required: Vec<Slot>,
    provided: Vec<Slot>,
    parent: Option<InstanceId>,
}

fn key((name, scope): (u8, u8)) -> Slot {
    let (realm, schema) = match scope {
        3 => (Realm::Named("isolated".to_owned()), 1),
        schema => (Realm::Root, u32::from(schema)),
    };
    Slot::new(realm, ContractKey::new(format!("k{name}"), schema))
}

fn keys() -> impl Strategy<Value = Vec<(u8, u8)>> {
    prop::collection::vec((0u8..3, 1u8..4), 0..3)
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (keys(), keys(), prop::option::weighted(0.3, 0u8..8), prop::bool::weighted(0.8))
            .prop_map(|(required, provided, parent, enable)| Op::Install {
                required,
                provided,
                parent,
                enable,
            }),
        3 => (0u8..8, prop::bool::weighted(0.9))
            .prop_map(|(old, overlap)| Op::Succeed { old, overlap }),
        4 => (0u8..5, 0u8..8).prop_map(|(kind, target)| Op::Intent { kind, target }),
        1 => (0u8..8, 0u8..8, prop::bool::weighted(0.8))
            .prop_map(|(old, new, overlap)| Op::Replace { old, new, overlap }),
        1 => (0u8..8).prop_map(Op::MarkFailure),
        1 => (0u8..8).prop_map(Op::Expire),
        6 => prop::bool::weighted(0.2).prop_map(|child| Op::Begin { child }),
        6 => (0u8..8, 0u8..10, prop::bool::weighted(0.9)).prop_map(|(pick, outcome, cleanup_ok)| {
            Op::Finish(Finish { pick, outcome, cleanup_ok })
        }),
    ]
}

struct Model {
    graph: Graph,
    ids: Vec<InstanceId>,
    declared: BTreeMap<InstanceId, Declared>,
    in_flight: Vec<InFlight>,
    cancelled: BTreeSet<ActivationId>,
    expired: BTreeSet<ActivationId>,
}

impl Model {
    fn pick(&self, index: u8) -> Option<InstanceId> {
        (!self.ids.is_empty()).then(|| self.ids[usize::from(index) % self.ids.len()])
    }

    fn install(&mut self, declared: Declared) -> Option<InstanceId> {
        let id = self
            .graph
            .install(
                declared.required.clone(),
                declared.provided.clone(),
                declared.parent,
            )
            .ok()?;
        self.ids.push(id);
        self.declared.insert(id, declared);
        Some(id)
    }

    fn install_enabled(&mut self, declared: Declared) {
        if let Some(id) = self.install(declared) {
            let _rejected = self.graph.request(Intent::Enable(id));
        }
    }

    fn succeed(&mut self, old: u8, overlap: bool) {
        let Some(old) = self.pick(old) else {
            return;
        };
        let declared = self.declared[&old].clone();
        if let Some(new) = self.install(declared) {
            let _rejected = self.graph.request(Intent::Replace { old, new, overlap });
        }
    }

    fn intent(&mut self, kind: u8, target: u8) {
        let Some(id) = self.pick(target) else {
            return;
        };
        let intent = match kind {
            0 => Intent::Enable(id),
            1 => Intent::Disable(id),
            2 => Intent::Reload(id),
            3 => Intent::Dispose(id),
            _ => Intent::ForceRelease(id),
        };
        // Rejections are part of the model; they must leave the graph valid.
        let _rejected = self.graph.request(intent);
    }

    fn replace(&mut self, old: u8, new: u8, overlap: bool) {
        if let (Some(old), Some(new)) = (self.pick(old), self.pick(new)) {
            let _rejected = self.graph.request(Intent::Replace { old, new, overlap });
        }
    }

    fn expire(&mut self, pick: u8) {
        if let Some(InFlight::Load(instance, activation)) = self.pick_in_flight(pick) {
            self.graph.expire_load(instance, activation).unwrap();
            self.expired.insert(activation);
        }
    }

    fn pick_in_flight(&self, pick: u8) -> Option<InFlight> {
        (!self.in_flight.is_empty())
            .then(|| self.in_flight[usize::from(pick) % self.in_flight.len()])
    }

    /// Starts the next action. Returns whether there was one.
    fn begin(&mut self, child: bool) -> Result<bool, TestCaseError> {
        let serving_consumers = self.superseded_with_consumers();
        let action = self.graph.next_action();
        for old in serving_consumers {
            prop_assert!(
                self.graph.intent(old).is_ok_and(|intent| !intent.retired),
                "{old} retired before its consumers moved"
            );
        }
        match action {
            Some(Action::BeginLoad {
                instance,
                activation,
            }) => {
                self.in_flight.push(InFlight::Load(instance, activation));
                if child {
                    self.install_enabled(Declared {
                        required: Vec::new(),
                        provided: vec![key((7, 1))],
                        parent: Some(instance),
                    });
                }
            }
            Some(Action::BeginUnload {
                instance,
                activation,
            }) => self.in_flight.push(InFlight::Unload(instance, activation)),
            Some(Action::CancelLoad {
                instance,
                activation,
            }) => {
                prop_assert!(
                    self.in_flight.iter().any(|action| matches!(
                        action,
                        InFlight::Load(id, current) if (*id, *current) == (instance, activation)
                    )),
                    "cancelled a load that is not in flight"
                );
                prop_assert!(self.cancelled.insert(activation), "cancelled a load twice");
            }
            Some(Action::Rebind { bindings, .. }) => {
                for binding in &bindings {
                    prop_assert!(self.graph.binding_is_current(binding));
                }
            }
            None => {
                for action in &self.in_flight {
                    if let InFlight::Load(instance, activation) = *action {
                        prop_assert!(
                            self.cancelled.contains(&activation)
                                || self
                                    .graph
                                    .activation_is_valid(instance, activation)
                                    .unwrap(),
                            "{instance} keeps loading although its result is unwanted"
                        );
                    }
                }
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Root instances whose published successor still has consumers to take over.
    fn superseded_with_consumers(&self) -> Vec<InstanceId> {
        self.live()
            .filter(|old| {
                let node = self.graph.node(*old).unwrap();
                node.parent.is_none()
                    && !node.intent.retired
                    && node.superseded_by.is_some_and(|new| {
                        let serves = live_allocation(&self.graph, new).is_some_and(|(_, held)| {
                            self.graph
                                .activation_is_valid(new, held.activation)
                                .unwrap()
                        });
                        serves && self.bound_through(*old, &self.declared[&new].provided)
                    })
            })
            .collect()
    }

    fn bound_through(&self, provider: InstanceId, slots: &[Slot]) -> bool {
        self.live().any(|id| {
            live_allocation(&self.graph, id).is_some_and(|(stage, held)| {
                stage != Stage::Unloading
                    && held.bindings.iter().any(|binding| {
                        binding.provider == provider && slots.contains(&binding.slot)
                    })
            })
        })
    }

    /// Whether a quarantined instance reserves a slot that `instance` provides.
    fn blocked_by_quarantine(&self, instance: InstanceId) -> bool {
        self.live().any(|other| {
            other != instance
                && self.graph.cleanup_failed(other).unwrap()
                && !self.overlaps(other, instance)
                && self.declared[&other]
                    .provided
                    .iter()
                    .any(|slot| self.declared[&instance].provided.contains(slot))
        })
    }

    fn finish(&mut self, finish: Finish) {
        if self.in_flight.is_empty() {
            return;
        }
        let index = usize::from(finish.pick) % self.in_flight.len();
        match self.in_flight.remove(index) {
            InFlight::Load(instance, activation) => {
                let outcome = match finish.outcome {
                    0 => LoadOutcome::Failed,
                    1 => LoadOutcome::Cancelled,
                    _ => LoadOutcome::Success,
                };
                let publishable = self
                    .graph
                    .activation_is_valid(instance, activation)
                    .unwrap()
                    && !self.blocked_by_quarantine(instance);
                let resolution = self
                    .graph
                    .complete_load(instance, activation, outcome)
                    .unwrap();
                if outcome == LoadOutcome::Success {
                    let published = matches!(resolution, LoadResolution::Published(_));
                    assert_eq!(published, publishable, "{instance} publication");
                    assert!(
                        !(published && self.expired.contains(&activation)),
                        "{instance} published after its deadline"
                    );
                }
                if resolution == LoadResolution::Rejected {
                    if !finish.cleanup_ok {
                        self.graph
                            .mark_cleanup_failed(instance, activation)
                            .unwrap();
                    }
                    let ended = self
                        .graph
                        .complete_load(instance, activation, LoadOutcome::Cancelled)
                        .unwrap();
                    assert!(matches!(ended, LoadResolution::Ended(_)));
                }
                assert!(
                    self.graph
                        .complete_load(instance, activation, LoadOutcome::Success)
                        .is_err(),
                    "a late completion was accepted"
                );
            }
            InFlight::Unload(instance, activation) => self
                .graph
                .complete_unload(instance, activation, finish.cleanup_ok)
                .unwrap(),
        }
    }

    /// Whether a replacement lets both instances hold a slot.
    fn overlaps(&self, left: InstanceId, right: InstanceId) -> bool {
        let follows = |new: InstanceId, old: InstanceId| {
            let new_node = self.graph.node(new).unwrap();
            new_node.replaces == Some(old)
                || self.graph.node(old).unwrap().superseded_by == Some(new)
                || new_node
                    .phase
                    .allocation()
                    .is_some_and(|allocation| allocation.succeeds == Some(old))
        };
        follows(left, right) || follows(right, left)
    }

    fn mark_failure(&mut self, target: u8) {
        let Some(id) = self.pick(target) else {
            return;
        };
        if let Some((Stage::Active(_), allocation)) = live_allocation(&self.graph, id) {
            let activation = allocation.activation;
            self.graph.mark_cleanup_failed(id, activation).unwrap();
        }
    }

    fn loads_started(&self) -> usize {
        self.in_flight
            .iter()
            .filter(|action| matches!(action, InFlight::Load(..)))
            .count()
    }

    fn live(&self) -> impl Iterator<Item = InstanceId> + '_ {
        self.ids
            .iter()
            .copied()
            .filter(|id| self.graph.state(*id).is_ok())
    }

    fn check(&self) -> Result<(), TestCaseError> {
        prop_assert_eq!(self.graph.snapshot(), self.graph.snapshot_reference());
        let mut holders: BTreeMap<Slot, InstanceId> = BTreeMap::new();
        let mut claimants: BTreeMap<Slot, InstanceId> = BTreeMap::new();
        for id in self.live() {
            let declared = &self.declared[&id];
            let state = self.graph.state(id).unwrap();
            let intent = self.graph.node(id).unwrap().intent;
            let view = live_allocation(&self.graph, id);
            if let Some((_, allocation)) = view {
                for binding in &allocation.bindings {
                    prop_assert!(
                        matches!(
                            live_allocation(&self.graph, binding.provider),
                            Some((Stage::Active(generation), _)) if generation == binding.generation
                        ),
                        "{id} ({state:?}) is bound to {} which is not active at {}",
                        binding.provider,
                        binding.generation
                    );
                }
                for key in &declared.provided {
                    if let Some(other) = holders.insert(key.clone(), id) {
                        prop_assert!(self.overlaps(other, id), "{other} and {id} both hold {key}");
                    }
                }
            }
            if intent.enabled && !intent.retired && state != LifecycleState::Quarantined {
                for key in &declared.provided {
                    if let Some(other) = claimants.insert(key.clone(), id) {
                        prop_assert!(
                            self.overlaps(other, id),
                            "enabled {other} and {id} both reserve {key}"
                        );
                    }
                }
            }
            if view.is_some()
                && let Some(new) = self.graph.node(id).unwrap().superseded_by
                && self.graph.state(new) == Ok(LifecycleState::Active)
            {
                for slot in &self.declared[&new].provided {
                    prop_assert!(
                        self.graph
                            .active_provider(slot)
                            .is_none_or(|(provider, _)| provider != id),
                        "superseded {id} still serves {slot}"
                    );
                }
            }
            let is_leaving = !intent.enabled || intent.retired;
            let serves = view.is_some_and(|(stage, allocation)| {
                matches!(stage, Stage::Active(_))
                    && self.graph.node(id).unwrap().superseded_by.is_none()
                    && self
                        .graph
                        .activation_is_valid(id, allocation.activation)
                        .unwrap()
            });
            for slot in &declared.provided {
                let provider = self.graph.active_provider(slot);
                let is_found = provider.is_some_and(|(provider, _)| provider == id);
                prop_assert!(
                    !(is_found && is_leaving),
                    "{id} is leaving and serves {slot}"
                );
                prop_assert!(is_found || !serves, "{id} is not found for {slot}");
            }
            if let Some(parent) = declared.parent {
                prop_assert!(
                    self.graph.state(parent).is_ok(),
                    "{id} outlived parent {parent}"
                );
                let parent_view = live_allocation(&self.graph, parent);
                if view.is_some() {
                    prop_assert!(
                        matches!(parent_view, Some((Stage::Active(_), _))),
                        "{id} is attached under a parent that is not active"
                    );
                }
                if parent_view.is_none() {
                    prop_assert!(intent.retired, "{id} is an orphan of an ended activation");
                }
            }
        }
        Ok(())
    }

    /// The instances that a quiescent graph must have active: enabled, not
    /// failed or quarantined, under a satisfiable parent, with every
    /// requirement provided by a satisfiable instance and no provided
    /// contract held by a quarantined instance.
    ///
    /// A successor still waiting to take over is not expected to be active. With `takeover`, the
    /// set is computed as if that successor had already taken over.
    fn satisfiable(&self, takeover: Option<InstanceId>) -> BTreeSet<InstanceId> {
        let replaced = takeover.and_then(|new| self.graph.node(new).unwrap().replaces);
        let waits = |id: InstanceId| {
            Some(id) == replaced
                || (Some(id) != takeover
                    && self.graph.node(id).unwrap().replaces.is_some()
                    && self.graph.state(id).unwrap() == LifecycleState::Inactive)
        };
        let live: Vec<InstanceId> = self.live().filter(|id| !waits(*id)).collect();
        let quarantined: BTreeSet<InstanceId> = live
            .iter()
            .copied()
            .filter(|id| self.graph.state(*id).unwrap() == LifecycleState::Quarantined)
            .collect();
        let quarantined_provides = |key: &Slot| {
            quarantined
                .iter()
                .any(|id| self.declared[id].provided.contains(key))
        };
        let mut satisfiable = BTreeSet::new();
        loop {
            let before = satisfiable.len();
            for id in &live {
                if satisfiable.contains(id) {
                    continue;
                }
                let declared = &self.declared[id];
                let intent = self.graph.node(*id).unwrap().intent;
                let state = self.graph.state(*id).unwrap();
                let eligible = intent.enabled
                    && !intent.retired
                    && !matches!(state, LifecycleState::Failed | LifecycleState::Quarantined)
                    && declared
                        .parent
                        .is_none_or(|parent| satisfiable.contains(&parent))
                    && (state == LifecycleState::Active
                        || !declared.provided.iter().any(&quarantined_provides))
                    && declared.required.iter().all(|key| {
                        satisfiable.iter().any(|provider| {
                            provider != id && self.declared[provider].provided.contains(key)
                        })
                    });
                if eligible {
                    satisfiable.insert(*id);
                }
            }
            if satisfiable.len() == before {
                return satisfiable;
            }
        }
    }

    fn quiesce(&mut self) -> Result<(), TestCaseError> {
        let bound = self.ids.len() * 16 + 32;
        for _ in 0..bound {
            if !self.begin(false)? {
                if self.in_flight.is_empty() {
                    return self.check_quiescent();
                }
                self.finish(SUCCESS);
            }
            self.check()?;
        }
        Err(TestCaseError::fail("the graph did not quiesce"))
    }

    fn check_quiescent(&self) -> Result<(), TestCaseError> {
        for id in self.live() {
            prop_assert!(
                self.graph.node(id).unwrap().superseded_by.is_none()
                    || live_allocation(&self.graph, id).is_none(),
                "{id} never finished its handover"
            );
        }
        let active: BTreeSet<InstanceId> = self
            .live()
            .filter(|id| self.graph.state(*id).unwrap() == LifecycleState::Active)
            .collect();
        let satisfiable = self.satisfiable(None);
        prop_assert_eq!(
            &active,
            &satisfiable,
            "the active set is not the satisfiable enabled set"
        );
        for id in self.live() {
            if self.graph.node(id).unwrap().replaces.is_some() {
                prop_assert!(
                    !self.satisfiable(Some(id)).contains(&id),
                    "{id} could take over but never loaded"
                );
            }
        }
        Ok(())
    }

    fn shutdown(&mut self, failures: &[bool]) -> Result<(), TestCaseError> {
        self.graph.request(Intent::Shutdown).unwrap();
        self.check()?;
        let mut failures = failures.iter().copied();
        for _ in 0..self.ids.len() * 4 + 8 {
            let loads = self.loads_started();
            if !self.begin(false)? {
                if self.in_flight.is_empty() {
                    break;
                }
                self.finish(Finish {
                    cleanup_ok: !failures.next().unwrap_or(false),
                    ..SUCCESS
                });
            }
            prop_assert!(
                self.loads_started() <= loads,
                "a load started during shutdown"
            );
            self.check()?;
        }
        prop_assert!(
            self.graph.shutdown_requested && self.graph.instances.is_empty(),
            "shutdown did not complete"
        );
        self.check()
    }
}

/// The seed is fixed, so a run covers the same sequences every time. Each case checks every
/// operation against the quadratic reference snapshot, which makes a larger count cost more than
/// it explores.
fn config() -> Config {
    Config {
        cases: 2048,
        failure_persistence: None,
        rng_seed: RngSeed::Fixed(0x006c_756e_6574_7465),
        ..Config::default()
    }
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn graph_model(
        ops in prop::collection::vec(op(), 1..64),
        failures in prop::collection::vec(prop::bool::weighted(0.2), 0..16),
        drain_first in prop::bool::weighted(0.8),
    ) {
        let mut model = Model {
            graph: Graph::new(),
            ids: Vec::new(),
            declared: BTreeMap::new(),
            in_flight: Vec::new(),
            cancelled: BTreeSet::new(),
            expired: BTreeSet::new(),
        };
        for op in ops {
            match op {
                Op::Install { required, provided, parent, enable } => {
                    let parent = parent.and_then(|index| model.pick(index));
                    let declared = Declared {
                        required: required.into_iter().map(key).collect(),
                        provided: provided.into_iter().map(key).collect(),
                        parent,
                    };
                    if enable {
                        model.install_enabled(declared);
                    } else {
                        model.install(declared);
                    }
                }
                Op::Succeed { old, overlap } => model.succeed(old, overlap),
                Op::Intent { kind, target } => model.intent(kind, target),
                Op::MarkFailure(target) => model.mark_failure(target),
                Op::Replace { old, new, overlap } => model.replace(old, new, overlap),
                Op::Expire(pick) => model.expire(pick),
                Op::Begin { child } => {
                    model.begin(child)?;
                }
                Op::Finish(finish) => model.finish(finish),
            }
            model.check()?;
        }
        if drain_first {
            model.quiesce()?;
        }
        model.shutdown(&failures)?;
    }
}
