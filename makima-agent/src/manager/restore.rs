use super::manager_error::ManagerError;
use super::types::{AgentLimits, AgentMetadata, AgentResidency, GraphLifecycle};
use super::{AgentManagerHandle, Node};
use crate::actor::delivery::{ChildDelivery, DeliveryRejection};
use crate::actor::{TurnProvenance, TurnResult};
use crate::agent::saved_answer;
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
use std::sync::Arc;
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
                Node::new(
                    record.parent,
                    root_id,
                    record.depth as usize,
                    match record.lifecycle {
                        StoredAgentLifecycle::Open => GraphLifecycle::Dormant,
                        StoredAgentLifecycle::Closed => GraphLifecycle::Closed,
                        StoredAgentLifecycle::Retired => GraphLifecycle::Retired,
                    },
                    AgentResidency::Dormant,
                    AgentMetadata {
                        label: record.label.clone(),
                        spawned_by_tool_use_id: record.spawned_by_tool_use_id.clone(),
                        transcript_key: record.parent.map(|_| record.transcript_key.clone()),
                    },
                    0,
                ),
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

    pub fn interrupted_call_count(&self) -> Result<usize, ManagerError> {
        self.0
            .journal
            .snapshot()
            .fold()
            .map(|view| view.interrupted_calls())
            .map_err(|error| ManagerError::InvalidGraph(error.to_string()))
    }

    /// Settles the root's started turns as interrupted. Input that none of them
    /// took is held, so it waits for the user.
    pub fn suppress_root_continuations(&self) -> Result<usize, ManagerError> {
        let root = self.root_id()?;
        self.settle_pending_continuations(root, true, |turn| {
            TurnOutcome::cancelled(
                root,
                turn,
                TokenUsage::default(),
                0,
                TurnCancellationReason::Interrupted,
            )
        })
    }

    pub async fn fail_restored_turns(
        &self,
        agent_id: AgentId,
        diagnostic: String,
    ) -> Result<usize, ManagerError> {
        self.settle_pending_continuations(agent_id, false, |turn| {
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

    /// Waits until recovery has reactivated those of {children} that report
    /// to their parent and have an unfinished turn, or has failed that turn.
    /// Until then such a child has no ticket that its parent could wait for.
    /// Held input does not count: it waits for the user, and recovery does not
    /// fail it when the child cannot come back.
    pub(crate) async fn wait_for_restored_children(&self, children: &[AgentId]) {
        for (child, turn) in self.restoring_children(children) {
            let target = self.reference(child);
            let restored = self.wait_for_restored_turn(&target, turn, |reference| {
                self.resolve_result_payload(reference)
            });
            if let Err(error) = restored.await {
                warn!(agent_id = %child, %turn, %error, "restored child could not be waited for");
            }
        }
    }

    fn restoring_children(&self, children: &[AgentId]) -> Vec<(AgentId, TurnId)> {
        let dormant: Vec<_> = {
            let graph = self.lock_graph();
            children
                .iter()
                .filter(|child| {
                    graph
                        .nodes
                        .get(child)
                        .is_some_and(|node| node.lifecycle == GraphLifecycle::Dormant)
                })
                .collect()
        };
        if dormant.is_empty() {
            return Vec::new();
        }
        let view = match self.0.journal.snapshot().fold() {
            Ok(view) => view,
            Err(error) => {
                warn!(%error, "restored children could not be read");
                return Vec::new();
            }
        };
        dormant
            .into_iter()
            .filter(|child| {
                view.agents
                    .get(child)
                    .and_then(|record| record.spec.as_ref())
                    .is_some_and(|spec| spec.auto_deliver && !spec.silent)
            })
            .filter_map(|child| {
                let scope = view.scopes.get(&Some(*child))?;
                let mut admitted = scope.admitted.iter();
                let (turn, _) = admitted.rfind(|(_, origin)| !scope.holds_input(origin))?;
                Some((*child, *turn))
            })
            .collect()
    }

    pub(super) fn settle_pending_continuations(
        &self,
        agent_id: AgentId,
        hold_unstarted: bool,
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
        let child = view.is_child(agent_id);
        let history = snapshot.histories.get(&agent_id);
        let mut held = false;
        let mut count = 0;
        for (&turn, origin) in &scope.admitted {
            if scope.holds_input(origin) && !scope.was_stopped(&turn) {
                continue;
            }
            if hold_unstarted
                && scope.turn_inputs.contains_key(&turn)
                && origin.waits_on_input_hold(child)
            {
                held = true;
                continue;
            }
            let result = TurnResult {
                outcome: outcome(turn),
                text: history
                    .and_then(|history| saved_answer(history, &self.0.journal, turn))
                    .unwrap_or_default(),
                output: Vec::new(),
                provenance: TurnProvenance {
                    origin: origin.clone().into(),
                    ..Default::default()
                },
                duration_ms: 0,
                background_calls: Vec::new(),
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
            let messages = if hold_unstarted {
                scope.hold_joined_input(&turn)
            } else {
                Vec::new()
            };
            let messages = messages
                .into_iter()
                .map(|change| JournalChange {
                    agent: Some(agent_id),
                    generation: scope.generation,
                    change,
                })
                .collect();
            let terminal = self
                .0
                .journal
                .stage_terminal(
                    None,
                    result.clone(),
                    self.0.result_store.lock_unpoisoned().clone(),
                    scope.generation,
                    messages,
                )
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
        if !scope.compacts.is_empty() || held {
            self.0
                .journal
                .commit(JournalCommit {
                    changes: scope
                        .compacts
                        .keys()
                        .map(|&id| StateChange::CompactSettled { id })
                        .chain(held.then_some(StateChange::InputHold {
                            held: true,
                            every_origin: child,
                        }))
                        .map(|change| JournalChange {
                            agent: Some(agent_id),
                            generation: scope.generation,
                            change,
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
