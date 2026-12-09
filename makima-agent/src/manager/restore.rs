use super::manager_error::ManagerError;
use super::types::{AgentLimits, AgentMetadata, AgentResidency, GraphLifecycle};
use super::{AgentManagerHandle, Node};
use crate::actor::delivery::{ChildDelivery, DeliveryRejection};
use crate::actor::{TurnProvenance, TurnResult};
use crate::journal::{JournalChange, JournalCommit, SessionJournal};
use crate::{
    AgentId, HistorySnapshot, TurnCancellationReason, TurnFailure, TurnFailureKind, TurnId,
    TurnOutcome,
};
use makima_domain::LockExt;
use makima_providers::TokenUsage;
use makima_storage::session_state::{
    SessionStateView, StateChange, StoredAgentLifecycle, StoredDeliveryOp,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tracing::warn;

impl AgentManagerHandle {
    pub fn restore_graph(
        limits: AgentLimits,
        journal: Arc<SessionJournal>,
        view: SessionStateView,
        histories: impl IntoIterator<Item = (AgentId, HistorySnapshot)>,
    ) -> Result<Self, ManagerError> {
        let histories: BTreeMap<_, _> = histories.into_iter().collect();
        let snapshot = journal
            .checkpoint_snapshot()
            .map_err(ManagerError::InvalidGraph)?;
        let folded = snapshot
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        if folded != view
            || histories.len() != snapshot.histories.len()
            || histories.iter().any(|(id, history)| {
                snapshot.histories.get(id).is_none_or(|saved| {
                    saved.epoch != history.epoch
                        || saved.compacted != history.compacted
                        || saved.conversation != history.conversation
                        || saved.messages != history.messages
                })
            })
        {
            return Err(ManagerError::InvalidGraph(
                "recovery inputs do not match the journal checkpoint".into(),
            ));
        }
        let roots: Vec<_> = view
            .agents
            .values()
            .filter(|record| record.parent.is_none())
            .collect();
        if roots.len() != 1 {
            return Err(ManagerError::InvalidGraph(
                "recovered graph must have exactly one root".into(),
            ));
        }
        let root_id = roots[0].id;
        if roots[0].depth != 0 {
            return Err(ManagerError::InvalidGraph("root depth must be zero".into()));
        }
        let manager = Self::new_with_journal(limits, journal)?;
        let mut nodes = HashMap::new();
        for record in view.agents.values() {
            let mut cursor = record;
            let mut ancestry = HashSet::new();
            while let Some(parent) = cursor.parent {
                if !ancestry.insert(cursor.id) {
                    return Err(ManagerError::InvalidGraph(
                        "agent ancestry contains a cycle".into(),
                    ));
                }
                let parent = view
                    .agents
                    .get(&parent)
                    .ok_or_else(|| ManagerError::InvalidGraph("agent parent is missing".into()))?;
                if parent.depth.checked_add(1) != Some(cursor.depth) {
                    return Err(ManagerError::InvalidGraph(
                        "agent depth does not match its parent".into(),
                    ));
                }
                cursor = parent;
            }
            if cursor.id != root_id || !histories.contains_key(&record.id) {
                return Err(ManagerError::InvalidGraph(
                    "agent has no root or transcript snapshot".into(),
                ));
            }
            nodes.insert(
                record.id,
                Node {
                    parent_id: record.parent,
                    root_id,
                    depth: record.depth as usize,
                    children: Vec::new(),
                    lifecycle: match record.lifecycle {
                        StoredAgentLifecycle::Open => GraphLifecycle::Dormant,
                        StoredAgentLifecycle::Closed => GraphLifecycle::Closed,
                        StoredAgentLifecycle::Retired => GraphLifecycle::Retired,
                    },
                    residency: AgentResidency::Dormant,
                    activation: None,
                    activation_finishing: false,
                    revision_pending: false,
                    actor: None,
                    task: None,
                    metadata: AgentMetadata {
                        label: record.label.clone(),
                        spawned_by_tool_use_id: record.spawned_by_tool_use_id.clone(),
                        transcript_key: record.parent.map(|_| record.transcript_key.clone()),
                    },
                    reservation: 0,
                    reservation_pending: false,
                    detach_pending: false,
                    cancel_on_commit: false,
                    turn_owner: None,
                    terminal: Arc::new(Mutex::new(None)),
                    temporary: None,
                    last_request: None,
                },
            );
        }
        for record in view.agents.values() {
            if let Some(parent) = record.parent {
                nodes
                    .get_mut(&parent)
                    .ok_or_else(|| ManagerError::InvalidGraph("agent parent is missing".into()))?
                    .children
                    .push(record.id);
            }
        }
        for record in view.agents.values() {
            manager.0.journal.set_incarnation(record.id, 0);
            manager.0.work.register(record.id, record.parent, 0, false);
            if let Some(spec) = &record.spec {
                manager
                    .0
                    .work
                    .set_reporting(record.id, spec.auto_deliver && !spec.silent)?;
            }
        }
        for (scope, state) in &view.scopes {
            let Some(parent) = scope else {
                continue;
            };
            for (&(source, turn), delivery) in &state.deliveries {
                if matches!(delivery, StoredDeliveryOp::Queued(_)) {
                    let mut work = manager.0.work.restore_hold(source)?;
                    let work = work.take_report().ok_or_else(|| {
                        ManagerError::InvalidGraph(
                            "delivery source has no parent work reservation".into(),
                        )
                    })?;
                    if work.agent_id() != *parent {
                        return Err(ManagerError::InvalidGraph(
                            "delivery recipient is not its source parent".into(),
                        ));
                    }
                    manager
                        .0
                        .restored_delivery_work
                        .lock_unpoisoned()
                        .insert((*parent, source, turn), vec![work]);
                }
            }
        }
        {
            let mut graph = manager.lock_graph();
            graph.root_id = Some(root_id);
            graph.nodes = nodes;
        }
        Ok(manager)
    }

    pub fn pending_continuation_agents(&self) -> Result<Vec<AgentId>, ManagerError> {
        let view = self
            .0
            .journal
            .snapshot()
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        let graph = self.lock_graph();
        Ok(view
            .scopes
            .iter()
            .filter_map(|(agent, scope)| {
                let agent = (*agent)?;
                (scope.has_pending_continuation()
                    && graph.nodes.get(&agent).is_some_and(|node| {
                        node.lifecycle == GraphLifecycle::Dormant
                            && node.residency == AgentResidency::Dormant
                    }))
                .then_some(agent)
            })
            .collect())
    }

    pub fn pending_continuation_count(&self) -> Result<usize, ManagerError> {
        let view = self
            .0
            .journal
            .snapshot()
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        Ok(view
            .scopes
            .values()
            .map(|scope| {
                scope
                    .admitted
                    .values()
                    .filter(|origin| !scope.holds_input(origin))
                    .count()
            })
            .sum())
    }

    pub fn suppress_root_continuations(&self) -> Result<usize, ManagerError> {
        self.fail_pending_continuations(self.root_id()?, TurnCancellationReason::Interrupted)
    }

    pub fn fail_pending_continuations(
        &self,
        agent_id: AgentId,
        reason: TurnCancellationReason,
    ) -> Result<usize, ManagerError> {
        self.settle_pending_continuations(agent_id, |turn| {
            TurnOutcome::cancelled(agent_id, turn, TokenUsage::default(), 0, reason)
        })
    }

    pub async fn fail_restored_turns(
        &self,
        agent_id: AgentId,
        diagnostic: String,
    ) -> Result<usize, ManagerError> {
        self.settle_pending_continuations(agent_id, |turn| {
            TurnOutcome::failed(
                agent_id,
                turn,
                TokenUsage::default(),
                0,
                TurnFailure {
                    kind: TurnFailureKind::Internal,
                    user_message: diagnostic.clone(),
                    diagnostic: diagnostic.clone(),
                    retryable: false,
                },
            )
        })
    }

    pub(super) fn settle_pending_continuations(
        &self,
        agent_id: AgentId,
        outcome: impl Fn(TurnId) -> TurnOutcome,
    ) -> Result<usize, ManagerError> {
        let graph = self.lock_graph();
        let node = graph
            .nodes
            .get(&agent_id)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if node.actor.is_some() || node.reservation_pending {
            return Err(ManagerError::BusySubtree(agent_id));
        }
        let snapshot = self.0.journal.snapshot();
        let view = snapshot
            .fold()
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))?;
        let Some(scope) = view.scopes.get(&Some(agent_id)) else {
            return Ok(0);
        };
        let parent = view.agents.get(&agent_id).and_then(|record| {
            record
                .spec
                .as_ref()
                .filter(|spec| spec.auto_deliver && !spec.silent)?;
            let parent = record.parent?;
            (view.agents.get(&parent)?.lifecycle == StoredAgentLifecycle::Open)
                .then_some((parent, record.label.as_ref()))
        });
        let mut count = 0;
        for (&turn, origin) in &scope.admitted {
            if scope.holds_input(origin) {
                continue;
            }
            let result = TurnResult {
                outcome: outcome(turn),
                text: String::new(),
                output: Vec::new(),
                provenance: TurnProvenance {
                    origin: origin.clone().into(),
                    ..Default::default()
                },
                duration_ms: 0,
            };
            let report = parent
                .map(|(parent, label)| {
                    let work = self
                        .0
                        .work
                        .restore_hold(agent_id)?
                        .take_report()
                        .ok_or_else(|| {
                            ManagerError::InvalidGraph(
                                "delivery source has no parent work reservation".into(),
                            )
                        })?;
                    Ok::<_, ManagerError>((parent, label, work))
                })
                .transpose()?;
            let terminal = self
                .0
                .journal
                .stage_terminal(None, result.clone(), None, scope.generation)
                .map_err(|error| ManagerError::Persistence(error.to_string()))?;
            if let Some((parent, label, work)) = report {
                let delivery = Arc::new(ChildDelivery {
                    label: label.cloned(),
                    result,
                });
                match self.deliver_locked(&graph, parent, delivery, vec![work], None) {
                    Ok(()) => (),
                    Err(DeliveryRejection::Journal(error)) => {
                        return Err(ManagerError::Persistence(error));
                    }
                    Err(reason) => {
                        warn!(%agent_id, %parent, %turn, ?reason, "recovery report rejected")
                    }
                }
            }
            drop(terminal);
            count += 1;
        }
        if !scope.compacts.is_empty() {
            self.0
                .journal
                .commit(JournalCommit {
                    changes: scope
                        .compacts
                        .keys()
                        .map(|&id| JournalChange {
                            agent: Some(agent_id),
                            generation: scope.generation,
                            change: StateChange::CompactSettled { id },
                        })
                        .collect(),
                    ..Default::default()
                })
                .map_err(|error| ManagerError::Persistence(error.to_string()))?;
        }
        if count != 0 {
            self.0.reaped.notify(usize::MAX);
        }
        Ok(count)
    }
}
