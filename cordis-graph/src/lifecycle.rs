//! Pure plugin lifecycle state and transition reports.

use std::collections::BTreeMap;

use crate::{
    ActivationId, Binding, Diagnostic, DiagnosticKind, GraphError, InstanceId, ProviderGeneration,
    Slot,
};

/// The lifecycle phase of an instance.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LifecycleState {
    /// The instance has no live attachment.
    Inactive,
    /// The coordinator is loading the instance for the recorded activation.
    Loading,
    /// The instance is published and may serve its provided contracts.
    Active,
    /// The coordinator is cleaning up the recorded activation.
    Unloading,
    /// The last load failed. The graph retries it when the providers it would
    /// bind differ from the ones it failed against, or on an explicit enable or
    /// reload.
    Failed,
    /// An inverse failed. The instance retains contract reservations until shutdown and
    /// cannot load again.
    Quarantined,
}

/// The persistent intent attached to an instance.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IntentState {
    /// Whether the instance should be active when its prerequisites permit it.
    pub enabled: bool,
    /// Whether the instance is permanently retired and removed after its allocation ends.
    pub retired: bool,
}

/// A request applied to the graph. Intents take effect immediately as state;
/// the transitions they imply are returned by [`Graph::next_action`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Intent {
    /// Enables an instance and reserves its provided contracts. A failed load is retried.
    Enable(InstanceId),
    /// Disables an instance without retiring it. Its contracts are released after unload.
    Disable(InstanceId),
    /// Unloads a live attachment and enables its replacement.
    Reload(InstanceId),
    /// Disables and retires an instance and its children.
    Dispose(InstanceId),
    /// Hands the contracts of `old` to `new`, an installed instance that is not live.
    ///
    /// With `overlap`, `old` serves until `new` publishes. Consumers then rebind and `old` retires,
    /// and a failed load of `new` leaves `old` as it was. Without it, or when `old` is not active,
    /// `old` retires first.
    Replace {
        old: InstanceId,
        new: InstanceId,
        overlap: bool,
    },
    /// Returns a quarantined instance to inactive, disabled, and drops its reservations.
    ForceRelease(InstanceId),
    /// Stop all new loads and drain every live attachment.
    Shutdown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    /// Load the instance using the exact provider bindings retained in its graph allocation.
    BeginLoad {
        instance: InstanceId,
        activation: ActivationId,
    },
    /// Cancel a load whose result is no longer wanted, then report its outcome. Issued once per activation.
    CancelLoad {
        instance: InstanceId,
        activation: ActivationId,
    },
    /// Point an active consumer at these bindings before the next graph call. The graph already
    /// uses them. A consumer that cannot follow must be reloaded.
    Rebind {
        instance: InstanceId,
        activation: ActivationId,
        bindings: Vec<Binding>,
    },
    /// Clean up the instance's current attachment.
    BeginUnload {
        instance: InstanceId,
        activation: ActivationId,
    },
}

/// The result of a load callback.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LoadOutcome {
    /// The callback succeeded. The graph validates publication before exposing services.
    Success,
    /// The coordinator cancelled and rolled back the load.
    Cancelled,
    /// The callback failed, and the coordinator rolled back the load.
    Failed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LoadResolution {
    /// Published at the allocated provider generation.
    Published(ProviderGeneration),
    /// The load succeeded but may not be published. The allocation is kept so
    /// the coordinator can roll it back and report [`LoadOutcome::Cancelled`].
    Rejected,
    /// The allocation ended, and the instance is now in this state.
    Ended(LifecycleState),
}

/// Deterministic lifecycle state for plugin instances.
///
/// Publication requires [`Graph::complete_load`] to recheck intent and provider
/// generations, including after reentrant disable or reload requests.
#[derive(Debug, Default)]
pub struct Graph {
    pub(super) instances: BTreeMap<InstanceId, Instance>,
    pub(super) shutdown_requested: bool,
    next_instance: u64,
    pub(super) next_activation: u64,
    pub(super) diagnostics: Vec<Diagnostic>,
}

impl Graph {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Installs a descriptor without enabling it.
    ///
    /// A parent must have a loading or active attachment. The child retires when
    /// that activation ends.
    pub fn install(
        &mut self,
        mut required: Vec<Slot>,
        mut provided: Vec<Slot>,
        parent: Option<InstanceId>,
    ) -> Result<InstanceId, GraphError> {
        if self.shutdown_requested {
            return Err(GraphError::ShuttingDown);
        }
        if let Some(parent_id) = parent {
            let parent_node = self
                .instances
                .get(&parent_id)
                .ok_or(GraphError::UnknownInstance(parent_id))?;
            if parent_node.intent.retired {
                return Err(GraphError::Retired(parent_id));
            }
            if !matches!(
                parent_node.phase,
                Phase::Live {
                    stage: Stage::Loading | Stage::Active(_),
                    ..
                }
            ) {
                return Err(GraphError::ParentInactive(parent_id));
            }
        }
        required.sort();
        required.dedup();
        provided.sort();
        if let Some(pair) = provided.windows(2).find(|pair| pair[0] == pair[1]) {
            return Err(GraphError::DuplicateProvided {
                key: pair[0].clone(),
            });
        }
        let instance = self.allocate_instance()?;
        self.instances.insert(
            instance,
            Instance {
                required,
                provided,
                parent,
                phase: Phase::Inactive,
                intent: IntentState {
                    enabled: false,
                    retired: false,
                },
                last_diagnostic: None,
                replaces: None,
                superseded_by: None,
            },
        );
        Ok(instance)
    }

    /// Applies an intent immediately.
    ///
    /// Enable and reload reserve provided contracts and fail on conflicts,
    /// retired instances, or quarantined instances. Disable, reload, and dispose
    /// end a live attachment. A later enable starts a new activation.
    pub fn request(&mut self, intent: Intent) -> Result<(), GraphError> {
        let instance = match intent {
            Intent::Shutdown => {
                self.shutdown_requested = true;
                return Ok(());
            }
            Intent::Enable(instance)
            | Intent::Disable(instance)
            | Intent::Reload(instance)
            | Intent::Dispose(instance)
            | Intent::ForceRelease(instance)
            | Intent::Replace { old: instance, .. } => instance,
        };
        if self.shutdown_requested {
            return Err(GraphError::ShuttingDown);
        }
        let node = self
            .instances
            .get(&instance)
            .ok_or(GraphError::UnknownInstance(instance))?;
        match intent {
            Intent::Enable(_) | Intent::Reload(_) => {
                self.check_enable(instance, node, None)?;
                let reload = matches!(intent, Intent::Reload(_));
                let node = self.node_mut(instance)?;
                node.intent.enabled = true;
                node.last_diagnostic = None;
                match &mut node.phase {
                    Phase::Failed { .. } => node.phase = Phase::Inactive,
                    Phase::Live { allocation, stage } if reload && *stage != Stage::Unloading => {
                        allocation.replace = true;
                    }
                    _ => {}
                }
            }
            Intent::Disable(_) => {
                let node = self.node_mut(instance)?;
                node.intent.enabled = false;
                node.replaces = None;
                node.last_diagnostic = None;
                if let Phase::Live { allocation, .. } = &mut node.phase {
                    allocation.replace = true;
                }
            }
            Intent::Dispose(_) => self.retire_subtree(instance),
            Intent::Replace { old, new, overlap } => self.replace(old, new, overlap)?,
            Intent::ForceRelease(_) => {
                let node = self.node_mut(instance)?;
                if !matches!(node.phase, Phase::Quarantined) {
                    return Err(GraphError::NotQuarantined(instance));
                }
                node.phase = Phase::Inactive;
                node.intent.enabled = false;
                node.last_diagnostic = None;
            }
            Intent::Shutdown => {}
        }
        Ok(())
    }

    fn replace(
        &mut self,
        old: InstanceId,
        new: InstanceId,
        overlap: bool,
    ) -> Result<(), GraphError> {
        let predecessor = self.node(old)?;
        let successor = self.node(new)?;
        if self.successor_of(old).is_some() {
            return Err(GraphError::BeingReplaced(old));
        }
        if old == new
            || successor.replaces.is_some()
            || !matches!(successor.phase, Phase::Inactive | Phase::Failed { .. })
        {
            return Err(GraphError::InvalidSuccessor(new));
        }
        if predecessor.is_quarantined() {
            return Err(GraphError::Quarantined(old));
        }
        self.check_enable(new, successor, Some(old))?;
        let hand_over = overlap && predecessor.is_active() && !self.must_unload(old);
        let successor = self.node_mut(new)?;
        successor.intent.enabled = true;
        successor.last_diagnostic = None;
        successor.phase = Phase::Inactive;
        if hand_over {
            successor.replaces = Some(old);
        } else {
            self.retire_subtree(old);
        }
        Ok(())
    }

    /// The instance that replaces `instance` or has already taken its contracts over.
    pub(super) fn successor_of(&self, instance: InstanceId) -> Option<InstanceId> {
        self.instances
            .get(&instance)
            .and_then(|node| node.superseded_by)
            .or_else(|| {
                self.instances
                    .iter()
                    .find_map(|(id, node)| (node.replaces == Some(instance)).then_some(*id))
            })
    }

    /// Whether a replacement lets both instances hold the same slot for a while.
    fn overlaps(&self, left: InstanceId, right: InstanceId) -> bool {
        let follows = |new: InstanceId, old: InstanceId| {
            self.instances.get(&new).is_some_and(|node| {
                node.replaces == Some(old)
                    || node
                        .phase
                        .allocation()
                        .is_some_and(|allocation| allocation.succeeds == Some(old))
            })
        };
        follows(left, right) || follows(right, left)
    }

    /// Marks a load as past its deadline. The host keeps the clock. The graph answers with
    /// [`Action::CancelLoad`], and the load ends as failed.
    pub fn expire_load(
        &mut self,
        instance: InstanceId,
        activation: ActivationId,
    ) -> Result<(), GraphError> {
        if self
            .loading_allocation(instance, activation)?
            .rejection
            .is_some()
        {
            return Ok(());
        }
        self.record_diagnostic(instance, DiagnosticKind::LoadTimedOut);
        if let Phase::Live { allocation, .. } = &mut self.node_mut(instance)?.phase {
            allocation.rejection = Some(DiagnosticKind::LoadTimedOut);
        }
        Ok(())
    }

    /// Records that the host already rolls this load back, so no cancellation follows.
    fn stop_load(
        &mut self,
        instance: InstanceId,
        rejection: Option<DiagnosticKind>,
    ) -> Result<(), GraphError> {
        if let Phase::Live { allocation, .. } = &mut self.node_mut(instance)?.phase {
            allocation.cancel_issued = true;
            allocation.rejection = rejection.or(allocation.rejection.take());
        }
        Ok(())
    }

    /// Reports the outcome of the current load action.
    ///
    /// The coordinator rolls back failed and cancelled loads, then reports their outcomes.
    /// A rejected success retains its allocation until rollback reports
    /// [`LoadOutcome::Cancelled`].
    pub fn complete_load(
        &mut self,
        instance: InstanceId,
        activation: ActivationId,
        outcome: LoadOutcome,
    ) -> Result<LoadResolution, GraphError> {
        let allocation = self.loading_allocation(instance, activation)?;
        match outcome {
            LoadOutcome::Failed => Ok(self.end_load(instance, true)),
            LoadOutcome::Cancelled => {
                let failed = allocation.rejection.is_some();
                Ok(self.end_load(instance, failed))
            }
            LoadOutcome::Success => {
                if allocation.quarantine_pending
                    || allocation.rejection.is_some()
                    || self.must_unload(instance)
                {
                    self.stop_load(instance, None)?;
                    return Ok(LoadResolution::Rejected);
                }
                if let Some(conflict) = self.publish_conflict(instance) {
                    self.record_diagnostic(instance, conflict.clone());
                    self.stop_load(instance, Some(conflict))?;
                    return Ok(LoadResolution::Rejected);
                }
                let generation = ProviderGeneration::from_activation(activation);
                let node = self.node_mut(instance)?;
                if let Phase::Live { stage, allocation } = &mut node.phase {
                    *stage = Stage::Active(generation);
                    allocation.published_generation = Some(generation);
                }
                node.last_diagnostic = None;
                if let Some(old) = node.replaces.take()
                    && let Some(predecessor) = self.instances.get_mut(&old)
                {
                    predecessor.superseded_by = Some(instance);
                }
                Ok(LoadResolution::Published(generation))
            }
        }
    }

    /// Records an inverse failure for a live allocation.
    ///
    /// The instance enters quarantine when its allocation ends. It retains contract
    /// reservations until shutdown and cannot load again. Repeated marks have no effect.
    pub fn mark_cleanup_failed(
        &mut self,
        instance: InstanceId,
        activation: ActivationId,
    ) -> Result<(), GraphError> {
        let node = self.node_mut(instance)?;
        let Phase::Live { allocation, .. } = &mut node.phase else {
            return Err(GraphError::InvalidAction);
        };
        if allocation.activation != activation {
            return Err(GraphError::StaleAction);
        }
        allocation.quarantine_pending = true;
        Ok(())
    }

    /// Reports completion after the coordinator attempts every inverse.
    ///
    /// A failed inverse quarantines the instance. A clean unload removes a retired
    /// instance after its children are removed.
    pub fn complete_unload(
        &mut self,
        instance: InstanceId,
        activation: ActivationId,
        cleanup_success: bool,
    ) -> Result<(), GraphError> {
        let node = self.node_mut(instance)?;
        let Phase::Live { allocation, stage } = &node.phase else {
            return Err(GraphError::InvalidAction);
        };
        if *stage != Stage::Unloading || allocation.activation != activation {
            return Err(GraphError::StaleAction);
        }
        let quarantined = !cleanup_success || allocation.quarantine_pending;
        node.phase = if quarantined {
            Phase::Quarantined
        } else {
            Phase::Inactive
        };
        self.retire_children(instance);
        self.remove_retired();
        Ok(())
    }

    pub fn state(&self, instance: InstanceId) -> Result<LifecycleState, GraphError> {
        self.node(instance).map(|node| node.phase.state())
    }

    /// Returns the requested enabled and retirement state without planning lifecycle work.
    pub fn intent(&self, instance: InstanceId) -> Result<IntentState, GraphError> {
        self.node(instance).map(|node| node.intent)
    }

    /// Finds the active instance that serves a slot. During a handover this is the successor. One
    /// that is about to unload serves only whoever is bound to it.
    #[must_use]
    pub fn active_provider(&self, slot: &Slot) -> Option<(InstanceId, ProviderGeneration)> {
        self.published_provider(slot)
            .filter(|(id, _)| !self.must_unload(*id))
    }

    /// As [`Self::active_provider`], also when that instance is about to unload.
    pub(super) fn published_provider(
        &self,
        slot: &Slot,
    ) -> Option<(InstanceId, ProviderGeneration)> {
        self.instances
            .iter()
            .filter(|(_, node)| node.provided.contains(slot))
            .filter_map(|(id, node)| match node.phase {
                Phase::Live {
                    stage: Stage::Active(generation),
                    ..
                } => Some((node.superseded_by.is_some(), *id, generation)),
                _ => None,
            })
            .min_by_key(|(superseded, id, _)| (*superseded, *id))
            .map(|(_, id, generation)| (id, generation))
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.instances.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.instances.is_empty()
    }

    /// Returns the stage and the exact provider bindings of the instance's
    /// loading, active, or unloading allocation, when that allocation belongs
    /// to `activation`.
    #[must_use]
    pub fn live(
        &self,
        instance: InstanceId,
        activation: ActivationId,
    ) -> Option<(Stage, &[Binding])> {
        let Phase::Live { stage, allocation } = &self.instances.get(&instance)?.phase else {
            return None;
        };
        (allocation.activation == activation).then_some((*stage, allocation.bindings.as_slice()))
    }

    /// Checks whether an exact allocation may acquire resources or publish services.
    ///
    /// The allocation must be loading or active and not condemned, directly or
    /// through a provider or parent.
    pub fn activation_is_valid(
        &self,
        instance: InstanceId,
        activation: ActivationId,
    ) -> Result<bool, GraphError> {
        let node = self.node(instance)?;
        let Phase::Live { stage, allocation } = &node.phase else {
            return Ok(false);
        };
        Ok(allocation.activation == activation
            && match stage {
                Stage::Loading => !allocation.quarantine_pending && allocation.rejection.is_none(),
                Stage::Active(_) => true,
                Stage::Unloading => false,
            }
            && !self.must_unload(instance))
    }

    /// Reports whether the instance is quarantined, or will be when its live
    /// allocation ends.
    pub fn cleanup_failed(&self, instance: InstanceId) -> Result<bool, GraphError> {
        self.node(instance).map(Instance::is_quarantined)
    }

    /// Reports whether a binding still names its provider's published generation.
    #[must_use]
    pub fn binding_is_current(&self, binding: &Binding) -> bool {
        self.instances.get(&binding.provider).is_some_and(|node| {
            matches!(
                node.phase,
                Phase::Live { stage: Stage::Active(generation), .. }
                    if generation == binding.generation
            )
        })
    }

    /// Returns and clears diagnostics accumulated while planning transitions.
    ///
    /// An instance's diagnostic is recorded once until its blocking condition
    /// or its intent changes, so repeated polling does not duplicate it.
    pub fn take_diagnostics(&mut self) -> Vec<Diagnostic> {
        std::mem::take(&mut self.diagnostics)
    }

    pub(super) fn node(&self, instance: InstanceId) -> Result<&Instance, GraphError> {
        self.instances
            .get(&instance)
            .ok_or(GraphError::UnknownInstance(instance))
    }

    pub(super) fn node_mut(&mut self, instance: InstanceId) -> Result<&mut Instance, GraphError> {
        self.instances
            .get_mut(&instance)
            .ok_or(GraphError::UnknownInstance(instance))
    }

    fn allocate_instance(&mut self) -> Result<InstanceId, GraphError> {
        let id = self
            .next_instance
            .checked_add(1)
            .ok_or(GraphError::IdExhausted)?;
        self.next_instance = id;
        Ok(InstanceId::from_raw(id))
    }

    pub(super) fn allocate_activation(&mut self) -> Result<ActivationId, GraphError> {
        let id = self
            .next_activation
            .checked_add(1)
            .ok_or(GraphError::IdExhausted)?;
        self.next_activation = id;
        Ok(ActivationId::from_raw(id))
    }

    /// Rejects an enable or reload that cannot hold the instance's reservations.
    ///
    /// `predecessor` is the instance whose reservations this request takes over.
    fn check_enable(
        &self,
        instance: InstanceId,
        node: &Instance,
        predecessor: Option<InstanceId>,
    ) -> Result<(), GraphError> {
        if self.successor_of(instance).is_some() {
            return Err(GraphError::BeingReplaced(instance));
        }
        if node.is_quarantined() {
            return Err(GraphError::Quarantined(instance));
        }
        if node.intent.retired {
            return Err(GraphError::Retired(instance));
        }
        // A quarantined rival or a rival that reserves the contract by intent rejects the
        // request.
        for (key, owner, other) in self.rivals(instance, node) {
            if predecessor.or(node.replaces) == Some(owner) {
                continue;
            }
            if other.is_quarantined() {
                return Err(GraphError::ContractQuarantined {
                    key: key.clone(),
                    owner,
                });
            }
            if other.claims() && other.superseded_by != Some(instance) {
                return Err(GraphError::ContractConflict {
                    key: key.clone(),
                    owner,
                });
            }
        }
        Ok(())
    }

    /// Iterates the other instances that provide a contract `node` provides,
    /// each with the contract they share, contract by contract.
    pub(super) fn rivals<'a>(
        &'a self,
        instance: InstanceId,
        node: &'a Instance,
    ) -> impl Iterator<Item = (&'a Slot, InstanceId, &'a Instance)> {
        node.provided.iter().flat_map(move |key| {
            self.instances
                .iter()
                .filter(move |(other, other_node)| {
                    **other != instance && other_node.provided.contains(key)
                })
                .map(move |(other, other_node)| (key, *other, other_node))
        })
    }

    fn loading_allocation(
        &self,
        instance: InstanceId,
        activation: ActivationId,
    ) -> Result<&Allocation, GraphError> {
        let node = self.node(instance)?;
        let Phase::Live { stage, allocation } = &node.phase else {
            return Err(GraphError::InvalidAction);
        };
        if *stage != Stage::Loading || allocation.activation != activation {
            return Err(GraphError::StaleAction);
        }
        Ok(allocation)
    }

    /// Ends a loading allocation that will not be published.
    fn end_load(&mut self, instance: InstanceId, failed: bool) -> LoadResolution {
        let Some(node) = self.instances.get_mut(&instance) else {
            return LoadResolution::Ended(LifecycleState::Inactive);
        };
        let Phase::Live { allocation, .. } = &node.phase else {
            return LoadResolution::Ended(node.phase.state());
        };
        let next = if allocation.quarantine_pending {
            Phase::Quarantined
        } else if failed {
            Phase::Failed {
                against: allocation.bindings.clone(),
            }
        } else {
            Phase::Inactive
        };
        node.phase = next;
        let state = node.phase.state();
        if state != LifecycleState::Inactive {
            self.keep_predecessor(instance);
        }
        self.retire_children(instance);
        self.remove_retired();
        LoadResolution::Ended(state)
    }

    /// Abandons a replacement whose successor failed. A predecessor that still wants its
    /// contracts keeps them.
    fn keep_predecessor(&mut self, successor: InstanceId) {
        let Some(old) = self
            .instances
            .get_mut(&successor)
            .and_then(|node| node.replaces.take())
        else {
            return;
        };
        let claimed = self.instances.get(&old).is_some_and(Instance::claims);
        if claimed && let Some(node) = self.instances.get_mut(&successor) {
            node.intent.enabled = false;
        }
    }

    fn publish_conflict(&self, instance: InstanceId) -> Option<DiagnosticKind> {
        let node = self.instances.get(&instance)?;
        // Only a rival that holds an allocation or is quarantined conflicts
        // here. A claim alone does not: the claimant has not loaded.
        self.rivals(instance, node).find_map(|(key, owner, other)| {
            (!self.overlaps(instance, owner)
                && (other.phase.allocation().is_some() || other.is_quarantined()))
            .then(|| DiagnosticKind::PublishConflict {
                key: key.clone(),
                owner,
            })
        })
    }

    pub(super) fn retire_children(&mut self, parent: InstanceId) {
        let children: Vec<_> = self
            .instances
            .iter()
            .filter_map(|(id, node)| (node.parent == Some(parent)).then_some(*id))
            .collect();
        for child in children {
            self.retire_subtree(child);
        }
    }

    pub(super) fn retire_subtree(&mut self, root: InstanceId) {
        if let Some(node) = self.instances.get_mut(&root) {
            node.intent.enabled = false;
            node.intent.retired = true;
            node.replaces = None;
            node.last_diagnostic = None;
            if let Phase::Live { allocation, .. } = &mut node.phase {
                allocation.replace = true;
            }
        }
        self.retire_children(root);
    }

    /// Removes retired instances after their attachments and children end.
    ///
    /// Child identifiers exceed their parent identifiers, so descending order
    /// removes each retired subtree in one pass.
    pub(super) fn remove_retired(&mut self) {
        let candidates: Vec<InstanceId> = self.instances.keys().rev().copied().collect();
        for instance in candidates {
            let removable = self.instances.get(&instance).is_some_and(|node| {
                node.intent.retired && matches!(node.phase, Phase::Inactive | Phase::Failed { .. })
            }) && !self
                .instances
                .values()
                .any(|node| node.parent == Some(instance));
            if removable {
                self.instances.remove(&instance);
            }
        }
    }

    pub(super) fn finish_shutdown(&mut self) {
        if self
            .instances
            .values()
            .any(|node| node.phase.allocation().is_some())
        {
            return;
        }
        self.instances.clear();
    }

    pub(super) fn begin_load(
        &mut self,
        instance: InstanceId,
        bindings: Vec<Binding>,
    ) -> Option<Action> {
        // The planner reports identifier exhaustion as a load diagnostic.
        let Ok(activation) = self.allocate_activation() else {
            self.record_diagnostic(instance, DiagnosticKind::ActivationsExhausted);
            return None;
        };
        let node = self.instances.get_mut(&instance)?;
        node.phase = Phase::Live {
            stage: Stage::Loading,
            allocation: Allocation {
                activation,
                bindings,
                published_generation: None,
                replace: false,
                quarantine_pending: false,
                rejection: None,
                succeeds: node.replaces,
                cancel_issued: false,
            },
        };
        node.last_diagnostic = None;
        Some(Action::BeginLoad {
            instance,
            activation,
        })
    }

    pub(super) fn begin_unload(&mut self, instance: InstanceId) -> Option<Action> {
        let node = self.instances.get_mut(&instance)?;
        let Phase::Live { stage, allocation } = &mut node.phase else {
            return None;
        };
        *stage = Stage::Unloading;
        Some(Action::BeginUnload {
            instance,
            activation: allocation.activation,
        })
    }

    pub(super) fn record_diagnostic(&mut self, instance: InstanceId, kind: DiagnosticKind) {
        let Some(node) = self.instances.get_mut(&instance) else {
            return;
        };
        if node.last_diagnostic.as_ref() != Some(&kind) {
            node.last_diagnostic = Some(kind.clone());
            self.diagnostics.push(Diagnostic { instance, kind });
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct Instance {
    pub(super) required: Vec<Slot>,
    pub(super) provided: Vec<Slot>,
    pub(super) parent: Option<InstanceId>,
    pub(super) phase: Phase,
    pub(super) intent: IntentState,
    pub(super) last_diagnostic: Option<DiagnosticKind>,
    /// The instance this one takes over from when it publishes.
    pub(super) replaces: Option<InstanceId>,
    /// The published instance that took over. This instance retires once its consumers rebind.
    pub(super) superseded_by: Option<InstanceId>,
}

impl Instance {
    /// Whether the instance reserves its provided contracts through enabled intent or quarantine.
    pub(super) fn claims(&self) -> bool {
        self.is_quarantined() || (self.intent.enabled && !self.intent.retired)
    }

    pub(super) const fn is_active(&self) -> bool {
        matches!(
            self.phase,
            Phase::Live {
                stage: Stage::Active(_),
                ..
            }
        )
    }

    /// Whether the instance is quarantined, or will be when its live allocation ends.
    pub(super) fn is_quarantined(&self) -> bool {
        match &self.phase {
            Phase::Quarantined => true,
            Phase::Live { allocation, .. } => allocation.quarantine_pending,
            Phase::Inactive | Phase::Failed { .. } => false,
        }
    }
}

/// An instance's lifecycle phase together with the data each phase owns.
#[derive(Clone, Debug)]
pub(super) enum Phase {
    Inactive,
    Failed {
        /// Bindings used by the failed load. The graph retries with different bindings.
        against: Vec<Binding>,
    },
    Quarantined,
    Live {
        stage: Stage,
        allocation: Allocation,
    },
}

impl Phase {
    pub(super) const fn state(&self) -> LifecycleState {
        match self {
            Self::Inactive => LifecycleState::Inactive,
            Self::Failed { .. } => LifecycleState::Failed,
            Self::Quarantined => LifecycleState::Quarantined,
            Self::Live { stage, .. } => match stage {
                Stage::Loading => LifecycleState::Loading,
                Stage::Active(_) => LifecycleState::Active,
                Stage::Unloading => LifecycleState::Unloading,
            },
        }
    }

    pub(super) const fn allocation(&self) -> Option<&Allocation> {
        match self {
            Self::Live { allocation, .. } => Some(allocation),
            Self::Inactive | Self::Failed { .. } | Self::Quarantined => None,
        }
    }
}

/// The stage of a live allocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stage {
    Loading,
    /// The allocation is published at this provider generation.
    Active(ProviderGeneration),
    Unloading,
}

#[derive(Clone, Debug)]
pub(super) struct Allocation {
    pub(super) activation: ActivationId,
    pub(super) bindings: Vec<Binding>,
    pub(super) published_generation: Option<ProviderGeneration>,
    /// The allocation ends after disable, reload, or retirement.
    pub(super) replace: bool,
    /// An inverse failed, so the instance is quarantined when the allocation ends.
    pub(super) quarantine_pending: bool,
    /// The load cannot publish and must end in failure.
    pub(super) rejection: Option<DiagnosticKind>,
    /// The instance this activation may overlap with.
    pub(super) succeeds: Option<InstanceId>,
    pub(super) cancel_issued: bool,
}
