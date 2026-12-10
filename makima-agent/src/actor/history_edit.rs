use makima_domain::LockExt;
use std::sync::Arc;

use makima_providers::{ConversationEnd, Message};
use makima_storage::sessions::HistorySnapshot;

use super::prepared::{CancelPublication, PreparedOperation};
use super::{
    ActorError, ActorIdleGuard, ActorLifecycle, AgentActorHandle, PreparedCommit,
    PreparedOperationTicket, PreparedTransaction,
};
use crate::{AgentId, History, end_conversation_detached};

#[derive(Clone)]
pub struct HistoryChange {
    pub agent_id: AgentId,
    pub epoch: u64,
    pub messages: Arc<Vec<Message>>,
    pub draft: Message,
}

pub struct HistoryEditWork {
    owner: Arc<()>,
    action: HistoryEditAction,
}

type PreparedEditResult =
    Result<(ActorIdleGuard, PreparedCommit, Option<HistoryChange>), ActorError>;

type ReplaceResult = Result<(), ActorError>;

pub(super) enum HistoryEditCompletion {
    Prepared(flume::Sender<PreparedEditResult>, Box<PreparedEditResult>),
    Replaced(flume::Sender<ReplaceResult>, ReplaceResult),
}

impl HistoryEditCompletion {
    pub(super) fn deliver(self) {
        match self {
            Self::Prepared(sender, result) => {
                let _ = sender.send(*result);
            }
            Self::Replaced(sender, result) => {
                let _ = sender.send(result);
            }
        }
    }
}

enum HistoryEditAction {
    Prepared(Box<PreparedEdit>),
    Replace(HistoryReplacement),
}

struct PreparedEdit {
    operation: Box<PreparedOperation>,
    replacement: Option<HistorySnapshot<Message>>,
    transaction: PreparedTransaction,
    completion: flume::Sender<PreparedEditResult>,
}

struct HistoryReplacement {
    messages: Vec<Message>,
    reason: String,
    completion: flume::Sender<ReplaceResult>,
}

impl ActorIdleGuard {
    pub async fn commit_prepared_transaction_held(
        mut self,
        operation: PreparedOperationTicket,
        replacement: Option<HistorySnapshot<Message>>,
        transaction: PreparedTransaction,
    ) -> PreparedEditResult {
        if !operation.belongs_to(&self.actor) || transaction.publication.is_cancelled() {
            return Err(ActorError::PolicyCancelled);
        }
        let publication = transaction.publication.clone();
        let _cancellation = CancelPublication(publication.clone());
        let (completion, response) = flume::bounded(1);
        let actor = self.actor.clone();
        {
            let mut state = actor.inner.state.lock_unpoisoned();
            if state.lifecycle != ActorLifecycle::Open {
                return Err(super::lifecycle_error(state.lifecycle));
            }
            state
                .owned_idle(&self.owner)
                .filter(|reservation| {
                    reservation.permission.is_none() && reservation.edit.is_none()
                })
                .ok_or(ActorError::Busy)?;
            let pending = operation.take_ready_locked(&mut state)?;
            state.begin_prepared_publication(&pending, publication.clone());
            state.owned_idle(&self.owner).unwrap().committing = true;
            state.owned_idle(&self.owner).unwrap().edit = Some(HistoryEditWork {
                owner: Arc::clone(&self.owner),
                action: HistoryEditAction::Prepared(Box::new(PreparedEdit {
                    operation: Box::new(pending),
                    replacement,
                    transaction,
                    completion,
                })),
            });
            self.release = false;
            actor.inner.queue.notify();
        }
        {
            let result = futures_lite::future::or(
                async {
                    publication.cancelled().await;
                    let edit = {
                        let mut state = actor.inner.state.lock_unpoisoned();
                        let edit = state
                            .owned_idle(&self.owner)
                            .and_then(|idle| idle.edit.take());
                        if edit.is_some() {
                            state.end_prepared_publication(operation.operation_id());
                        }
                        edit
                    };
                    if let Some(edit) = edit {
                        edit.fail(ActorError::PolicyCancelled);
                        self.release = true;
                    }
                    None
                },
                async { Some(response.recv_async().await) },
            )
            .await;
            if let Some(result) = result {
                return result.map_err(|_| ActorError::Closed)?;
            }
        }
        response
            .recv_async()
            .await
            .map_err(|_| ActorError::Closed)?
    }

    /// Replaces the reserved idle history with `messages` as a compaction
    /// that journals `reason`. The runner owns the history, so the guard hands
    /// the edit to it and releases the reservation once it is applied.
    pub async fn replace_history(
        mut self,
        messages: Vec<Message>,
        reason: String,
    ) -> Result<(), ActorError> {
        let (completion, response) = flume::bounded(1);
        {
            let mut state = self.actor.inner.state.lock_unpoisoned();
            if state.lifecycle != ActorLifecycle::Open {
                return Err(super::lifecycle_error(state.lifecycle));
            }
            let reservation = state
                .owned_idle(&self.owner)
                .filter(|reservation| {
                    !reservation.committing
                        && reservation.permission.is_none()
                        && reservation.edit.is_none()
                })
                .ok_or(ActorError::Busy)?;
            reservation.edit = Some(HistoryEditWork {
                owner: Arc::clone(&self.owner),
                action: HistoryEditAction::Replace(HistoryReplacement {
                    messages,
                    reason,
                    completion,
                }),
            });
            self.release = false;
            self.actor.inner.queue.notify();
        }
        response
            .recv_async()
            .await
            .map_err(|_| ActorError::Closed)?
    }
}

impl HistoryEditWork {
    pub(super) fn prepared_id(&self) -> Option<u64> {
        match &self.action {
            HistoryEditAction::Prepared(edit) => Some(edit.operation.id),
            HistoryEditAction::Replace(_) => None,
        }
    }

    pub(super) fn fail(self, error: ActorError) {
        match self.action {
            HistoryEditAction::Prepared(edit) => {
                let PreparedEdit {
                    operation,
                    completion,
                    ..
                } = *edit;
                (*operation).fail(error.clone());
                let _ = completion.send(Err(error));
            }
            HistoryEditAction::Replace(HistoryReplacement { completion, .. }) => {
                let _ = completion.send(Err(error));
            }
        }
    }

    pub(super) async fn execute(
        self,
        actor: &AgentActorHandle,
        history: &mut History,
    ) -> HistoryEditCompletion {
        history.synchronize_prepared_mirror();
        let mut guard = ActorIdleGuard {
            actor: actor.clone(),
            owner: Arc::clone(&self.owner),
            release: true,
        };
        let PreparedEdit {
            operation,
            replacement,
            transaction,
            completion,
        } = match self.action {
            HistoryEditAction::Prepared(edit) => *edit,
            HistoryEditAction::Replace(replacement) => {
                let result =
                    replace(actor, history, replacement.messages, replacement.reason).await;
                drop(guard);
                return HistoryEditCompletion::Replaced(replacement.completion, result);
            }
        };
        let snapshot = replacement
            .clone()
            .unwrap_or_else(|| (*actor.inner.history.load_full()).clone());
        let snapshot = {
            let state = actor.inner.state.lock_unpoisoned();
            operation.transaction_snapshot(&actor.inner, &state, snapshot)
        };
        let result = transaction.publish(snapshot).await;
        let id = operation.id;
        let result = match result {
            Err(error) => {
                (*operation).fail(error.clone());
                let mut state = actor.inner.state.lock_unpoisoned();
                state.end_prepared_publication(id);
                super::drive_operations(&actor.inner, &mut state);
                Err(error)
            }
            Ok((finalize, publication_error)) => {
                let mut state = actor.inner.state.lock_unpoisoned();
                let change = replacement.map(|snapshot| {
                    state.stop_tools("history rewound");
                    history.adopt_prepared_snapshot(snapshot.clone());
                    // Nothing kept is a fresh start, not a rewind to build on.
                    let (ended, reason) = if history.is_empty() {
                        (history.restart_conversation(), ConversationEnd::Closed)
                    } else {
                        (
                            history.continue_conversation(false),
                            ConversationEnd::Rewound,
                        )
                    };
                    if let Some(policy) = &state.policy
                        && let Some(ended) = ended
                    {
                        end_conversation_detached(&policy.settings.provider, ended, reason);
                    }
                    HistoryChange {
                        agent_id: actor.agent_id(),
                        epoch: snapshot.epoch,
                        messages: snapshot.messages,
                        draft: Message::user(String::new()),
                    }
                });
                let committed = (*operation).commit_locked(&actor.inner, &mut state, finalize);
                state.end_prepared_publication(id);
                if committed.is_ok()
                    && let Some(reservation) = state.owned_idle(&self.owner)
                {
                    reservation.committing = false;
                    guard.release = false;
                }
                super::drive_operations(&actor.inner, &mut state);
                committed
                    .and_then(|committed| publication_error.map_or(Ok((committed, change)), Err))
            }
        };
        if let Ok((committed, _)) = &result
            && let Some(ticket) = &committed.ticket
        {
            let cancelled = {
                let state = actor.inner.state.lock_unpoisoned();
                let reason = match state.lifecycle {
                    ActorLifecycle::Open => None,
                    ActorLifecycle::Closed => Some(crate::TurnCancellationReason::Closed),
                    ActorLifecycle::Shutdown => Some(crate::TurnCancellationReason::Shutdown),
                };
                if let Some(reason) = reason {
                    actor
                        .inner
                        .queue
                        .remove_turn(ticket.turn_id())
                        .zip(Some(reason))
                } else {
                    None
                }
            };
            if let Some((admission, reason)) = cancelled {
                super::terminalize_work(
                    &actor.inner,
                    vec![super::ActorWork::Turn(Box::new(admission))],
                    reason,
                );
            }
        }
        let result = result.map(|(commit, history)| {
            let idle = ActorIdleGuard {
                actor: actor.clone(),
                owner: Arc::clone(&self.owner),
                release: true,
            };
            (idle, commit, history)
        });
        drop(guard);
        HistoryEditCompletion::Prepared(completion, Box::new(result))
    }
}

async fn replace(
    actor: &AgentActorHandle,
    history: &mut History,
    messages: Vec<Message>,
    reason: String,
) -> Result<(), ActorError> {
    let ended = {
        let _permit = history.publication_permit().await;
        history
            .replace_compacted_with_reason(messages, &[], Some(reason))
            .map_err(|error| ActorError::InvalidConfig(error.to_string()))?
    };
    if let Some(ended) = ended
        && let Some(policy) = &actor.inner.state.lock_unpoisoned().policy
    {
        end_conversation_detached(&policy.settings.provider, ended, ConversationEnd::Compacted);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
