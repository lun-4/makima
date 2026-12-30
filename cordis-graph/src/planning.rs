//! Plans lifecycle transitions and diagnostics for enabled instances.

use std::collections::BTreeSet;

use crate::{
    Action, Binding, DiagnosticKind, Graph, InstanceId, Slot,
    lifecycle::{Phase, Stage},
};

impl Graph {
    /// Returns the next coordinator action. Cancellations and rebinds come first, unloads precede loads, and dependents and children unload before
    /// providers and parents.
    pub fn next_action(&mut self) -> Option<Action> {
        self.retire_children_of_ending_parents();
        self.finish_handovers();
        self.remove_retired();
        if let Some(action) = self.plan_cancel().or_else(|| self.plan_rebind()) {
            return Some(action);
        }
        if let Some(action) = self.plan_unload() {
            return Some(action);
        }
        if self.shutdown_requested {
            self.finish_shutdown();
            return None;
        }
        self.plan_load()
    }

    /// Reports whether the allocation of `instance` must end: the instance is disabled, retired, reloaded, or shut
    /// down, its parent will unload, or a bound provider will unload or has published a different generation.
    pub(super) fn must_unload(&self, instance: InstanceId) -> bool {
        self.must_unload_with_seen(instance, &mut BTreeSet::new())
    }

    fn must_unload_with_seen(&self, instance: InstanceId, seen: &mut BTreeSet<InstanceId>) -> bool {
        if !seen.insert(instance) {
            return false;
        }
        let Some(node) = self.instances.get(&instance) else {
            return true;
        };
        let Some(allocation) = node.phase.allocation() else {
            return true;
        };
        self.shutdown_requested
            || !node.intent.enabled
            || node.intent.retired
            || allocation.replace
            || node
                .parent
                .is_some_and(|parent| self.will_unload_with_seen(parent, seen))
            || allocation.bindings.iter().any(|binding| {
                !self.binding_is_current(binding)
                    || self.will_unload_with_seen(binding.provider, seen)
            })
    }

    fn will_unload(&self, instance: InstanceId) -> bool {
        self.will_unload_with_seen(instance, &mut BTreeSet::new())
    }

    fn will_unload_with_seen(&self, instance: InstanceId, seen: &mut BTreeSet<InstanceId>) -> bool {
        let active = self.instances.get(&instance).is_some_and(|node| {
            matches!(
                node.phase,
                Phase::Live {
                    stage: Stage::Active(_),
                    ..
                }
            )
        });
        !active || self.must_unload_with_seen(instance, seen)
    }

    /// Retires child instances while their parent allocation remains active.
    fn retire_children_of_ending_parents(&mut self) {
        let ending: Vec<InstanceId> = self
            .instances
            .iter()
            .filter(|(id, node)| node.phase.allocation().is_some() && self.must_unload(**id))
            .map(|(id, _)| *id)
            .collect();
        for parent in ending {
            self.retire_children(parent);
        }
    }

    /// Retires superseded instances once no consumer is left to rebind, or at once when the
    /// successor is ending too.
    fn finish_handovers(&mut self) {
        let finished: Vec<InstanceId> = self
            .instances
            .iter()
            .filter(|(id, node)| {
                !node.intent.retired
                    && node.superseded_by.is_some_and(|new| {
                        self.will_unload(new) || !self.has_consumer_to_move(**id, new)
                    })
            })
            .map(|(id, _)| *id)
            .collect();
        for instance in finished {
            self.retire_subtree(instance);
        }
    }

    fn has_consumer_to_move(&self, old: InstanceId, new: InstanceId) -> bool {
        self.instances.values().any(|node| {
            matches!(&node.phase, Phase::Live { stage, allocation }
                if *stage != Stage::Unloading
                    && allocation
                        .bindings
                        .iter()
                        .any(|binding| self.moves(binding, old, new)))
        })
    }

    fn moves(&self, binding: &Binding, old: InstanceId, new: InstanceId) -> bool {
        binding.provider == old
            && self
                .instances
                .get(&new)
                .is_some_and(|node| node.provided.contains(&binding.slot))
    }

    fn plan_cancel(&mut self) -> Option<Action> {
        let instance = self.instances.iter().find_map(|(id, node)| {
            matches!(&node.phase, Phase::Live { stage: Stage::Loading, allocation }
                if !allocation.cancel_issued
                    && (allocation.rejection.is_some() || self.must_unload(*id)))
            .then_some(*id)
        })?;
        let Phase::Live { allocation, .. } = &mut self.instances.get_mut(&instance)?.phase else {
            return None;
        };
        allocation.cancel_issued = true;
        Some(Action::CancelLoad {
            instance,
            activation: allocation.activation,
        })
    }

    fn plan_rebind(&mut self) -> Option<Action> {
        let (instance, bindings) = self.instances.iter().find_map(|(id, node)| {
            let Phase::Live {
                stage: Stage::Active(_),
                allocation,
            } = &node.phase
            else {
                return None;
            };
            if self.must_unload(*id) {
                return None;
            }
            let mut bindings = allocation.bindings.clone();
            let mut moved = false;
            for binding in &mut bindings {
                let Some(new) = self
                    .instances
                    .get(&binding.provider)
                    .and_then(|provider| provider.superseded_by)
                else {
                    continue;
                };
                if self.moves(binding, binding.provider, new)
                    && let Some((provider, generation)) = self.published_provider(&binding.slot)
                {
                    binding.provider = provider;
                    binding.generation = generation;
                    moved = true;
                }
            }
            moved.then_some((*id, bindings))
        })?;
        let Phase::Live { allocation, .. } = &mut self.instances.get_mut(&instance)?.phase else {
            return None;
        };
        allocation.bindings.clone_from(&bindings);
        Some(Action::Rebind {
            instance,
            activation: allocation.activation,
            bindings,
        })
    }

    fn plan_unload(&mut self) -> Option<Action> {
        let instance = self.instances.iter().find_map(|(id, node)| {
            (matches!(
                node.phase,
                Phase::Live {
                    stage: Stage::Active(_),
                    ..
                }
            ) && self.must_unload(*id)
                && self.can_unload_now(*id))
            .then_some(*id)
        })?;
        self.begin_unload(instance)
    }

    /// Keeps providers and parents active until dependent and child allocations end.
    fn can_unload_now(&self, instance: InstanceId) -> bool {
        !self.instances.values().any(|node| {
            node.phase.allocation().is_some_and(|allocation| {
                node.parent == Some(instance)
                    || allocation
                        .bindings
                        .iter()
                        .any(|binding| binding.provider == instance)
            })
        })
    }

    fn plan_load(&mut self) -> Option<Action> {
        let candidates: Vec<InstanceId> = self
            .instances
            .iter()
            .filter(|(_, node)| {
                node.intent.enabled
                    && !node.intent.retired
                    && node.superseded_by.is_none()
                    && matches!(node.phase, Phase::Inactive | Phase::Failed { .. })
            })
            .map(|(id, _)| *id)
            .collect();
        for instance in candidates {
            if let Some(action) = self.plan_instance_load(instance) {
                return Some(action);
            }
        }
        None
    }

    fn plan_instance_load(&mut self, instance: InstanceId) -> Option<Action> {
        let node = self.instances.get(&instance)?;
        if node.parent.is_some_and(|parent| self.will_unload(parent)) {
            return None;
        }
        match self.own_contract_blocker(instance) {
            Some(OwnBlocker::Held) => return None,
            Some(OwnBlocker::Quarantined(kind)) => {
                self.record_diagnostic(instance, kind);
                return None;
            }
            None => {}
        }
        match self.resolve(instance) {
            Resolution::Bound(bindings) => {
                let node = self.instances.get(&instance)?;
                if let Phase::Failed { against } = &node.phase
                    && *against == bindings
                {
                    return None;
                }
                self.begin_load(instance, bindings)
            }
            Resolution::Waiting => None,
            Resolution::Blocked(kind) => {
                self.record_diagnostic(instance, kind);
                None
            }
        }
    }

    /// Finds a conflicting instance that still holds a provided contract.
    fn own_contract_blocker(&self, instance: InstanceId) -> Option<OwnBlocker> {
        let node = self.instances.get(&instance)?;
        // Quarantined rivals block first. Other rivals hold the contract through a pending
        // quarantine, an allocation, or a claim until they drain or yield.
        let mut held = false;
        for (key, owner, other) in self.rivals(instance, node) {
            if node.replaces == Some(owner) {
                continue;
            }
            if matches!(other.phase, Phase::Quarantined) {
                return Some(OwnBlocker::Quarantined(
                    DiagnosticKind::ContractQuarantined {
                        key: key.clone(),
                        owner,
                    },
                ));
            }
            held |= other.phase.allocation().is_some()
                || (other.claims() && other.replaces != Some(instance));
        }
        held.then_some(OwnBlocker::Held)
    }

    fn resolve(&self, instance: InstanceId) -> Resolution {
        let Some(node) = self.instances.get(&instance) else {
            return Resolution::Waiting;
        };
        let mut bindings = Vec::with_capacity(node.required.len());
        let mut problem = None;
        let mut pending = false;
        for required in &node.required {
            match self.resolve_requirement(instance, required) {
                RequirementResolution::Bound(binding) => bindings.push(binding),
                RequirementResolution::Pending => pending = true,
                RequirementResolution::Blocked(kind) => {
                    problem.get_or_insert(kind);
                }
            }
        }
        if problem.is_none() && !pending {
            return match self.takeover_cycle(instance, &bindings) {
                Some(instances) => {
                    Resolution::Blocked(DiagnosticKind::DependencyCycle { instances })
                }
                None => Resolution::Bound(bindings),
            };
        }
        if let Some(instances) = self.declared_cycle(instance) {
            return Resolution::Blocked(DiagnosticKind::DependencyCycle { instances });
        }
        problem.map_or(Resolution::Waiting, Resolution::Blocked)
    }

    /// Finds the cycle a successor would close by taking its predecessor's consumers over.
    ///
    /// The successor binds while its predecessor still serves, so every requirement can resolve
    /// even though one of them leads back to the successor. Bindings that other loading
    /// successors will take over are followed to both providers.
    fn takeover_cycle(
        &self,
        instance: InstanceId,
        bindings: &[Binding],
    ) -> Option<Vec<InstanceId>> {
        let successor = self.instances.get(&instance)?;
        let old = successor.replaces?;
        let mut visited = BTreeSet::new();
        let mut pending: Vec<(InstanceId, Vec<InstanceId>)> = Vec::new();
        let mut held = bindings;
        let mut path = vec![instance];
        loop {
            for binding in held {
                if binding.provider == old && successor.provided.contains(&binding.slot) {
                    return Some(canonical_cycle(&path));
                }
                pending.push((binding.provider, path.clone()));
                if let Some(new) = self.successor_of(binding.provider)
                    && new != instance
                    && self.moves(binding, binding.provider, new)
                {
                    pending.push((new, path.clone()));
                }
            }
            let (provider, parents) = loop {
                let next = pending.pop()?;
                if visited.insert(next.0) {
                    break next;
                }
            };
            held = self
                .instances
                .get(&provider)
                .and_then(|node| node.phase.allocation())
                .map_or(&[], |allocation| allocation.bindings.as_slice());
            path = parents;
            path.push(provider);
        }
    }

    fn resolve_requirement(&self, instance: InstanceId, required: &Slot) -> RequirementResolution {
        let blocked = RequirementResolution::Blocked;
        match self.provider_for(required) {
            Lookup::Claimant(provider) if provider == instance => {
                blocked(DiagnosticKind::DependencyCycle {
                    instances: vec![instance, instance],
                })
            }
            Lookup::Claimant(provider) => {
                let generation = self
                    .instances
                    .get(&provider)
                    .and_then(|node| match node.phase {
                        Phase::Live {
                            stage: Stage::Active(generation),
                            ..
                        } => Some(generation),
                        _ => None,
                    });
                match generation {
                    Some(generation) if !self.will_unload(provider) => {
                        RequirementResolution::Bound(Binding {
                            slot: required.clone(),
                            provider,
                            generation,
                        })
                    }
                    _ => RequirementResolution::Pending,
                }
            }
            Lookup::Quarantined(provider) => blocked(DiagnosticKind::ProviderQuarantined {
                required: required.clone(),
                provider,
            }),
            Lookup::Disabled(provider) => blocked(DiagnosticKind::ProviderDisabled {
                required: required.clone(),
                provider,
            }),
            Lookup::Mismatch { provider, provided } => blocked(DiagnosticKind::SchemaMismatch {
                required: required.clone(),
                provided,
                provider,
            }),
            Lookup::Missing => blocked(DiagnosticKind::MissingProvider {
                required: required.clone(),
            }),
        }
    }

    /// Finds the instance that serves, or would serve, an exact requirement.
    fn provider_for(&self, required: &Slot) -> Lookup {
        let exact = || {
            self.instances
                .iter()
                .filter(|(_, node)| node.provided.contains(required))
        };
        if let Some((provider, _)) = self.published_provider(required) {
            return Lookup::Claimant(provider);
        }
        if let Some((provider, _)) =
            exact().find(|(_, node)| matches!(node.phase, Phase::Quarantined))
        {
            return Lookup::Quarantined(*provider);
        }
        if let Some((provider, _)) = exact().find(|(_, node)| node.claims()) {
            return Lookup::Claimant(*provider);
        }
        if let Some((provider, _)) = exact().find(|(_, node)| !node.intent.retired) {
            return Lookup::Disabled(*provider);
        }
        self.instances
            .iter()
            .filter(|(_, node)| !node.intent.retired)
            .find_map(|(provider, node)| {
                node.provided
                    .iter()
                    .find(|slot| {
                        slot.realm == required.realm
                            && slot.contract.name() == required.contract.name()
                    })
                    .map(|key| Lookup::Mismatch {
                        provider: *provider,
                        provided: key.clone(),
                    })
            })
            .unwrap_or(Lookup::Missing)
    }

    /// Finds a cycle reachable from an instance through its declarations, not
    /// through what is loaded, so a cycle through a disabled member is reported.
    fn declared_cycle(&self, start: InstanceId) -> Option<Vec<InstanceId>> {
        self.visit_declarations(start, &mut Vec::new(), &mut BTreeSet::new())
    }

    fn visit_declarations(
        &self,
        current: InstanceId,
        path: &mut Vec<InstanceId>,
        visited: &mut BTreeSet<InstanceId>,
    ) -> Option<Vec<InstanceId>> {
        if let Some(position) = path.iter().position(|id| *id == current) {
            return Some(canonical_cycle(&path[position..]));
        }
        if !visited.insert(current) {
            return None;
        }
        let node = self.instances.get(&current)?;
        path.push(current);
        let mut next = BTreeSet::new();
        for required in &node.required {
            let exact: Vec<_> = self
                .instances
                .iter()
                .filter(|(_, candidate)| {
                    candidate.provided.contains(required) && !candidate.intent.retired
                })
                .collect();
            let claimants: Vec<InstanceId> = exact
                .iter()
                .filter(|(_, candidate)| candidate.claims())
                .map(|(id, _)| **id)
                .collect();
            if claimants.is_empty() {
                next.extend(exact.iter().map(|(id, _)| **id));
            } else {
                next.extend(claimants);
            }
        }
        next.extend(node.parent);
        for provider in next {
            if let Some(cycle) = self.visit_declarations(provider, path, visited) {
                return Some(cycle);
            }
        }
        path.pop();
        None
    }
}

enum OwnBlocker {
    Held,
    Quarantined(DiagnosticKind),
}

enum Resolution {
    Bound(Vec<Binding>),
    Waiting,
    Blocked(DiagnosticKind),
}

enum RequirementResolution {
    Bound(Binding),
    Pending,
    Blocked(DiagnosticKind),
}

enum Lookup {
    Claimant(InstanceId),
    Quarantined(InstanceId),
    Disabled(InstanceId),
    Mismatch {
        provider: InstanceId,
        provided: Slot,
    },
    Missing,
}

/// Rotates a cycle to start at its smallest identity and closes it.
fn canonical_cycle(cycle: &[InstanceId]) -> Vec<InstanceId> {
    let mut cycle = cycle.to_vec();
    if let Some((offset, _)) = cycle.iter().enumerate().min_by_key(|(_, id)| **id) {
        cycle.rotate_left(offset);
    }
    if let Some(first) = cycle.first().copied() {
        cycle.push(first);
    }
    cycle
}
