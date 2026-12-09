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
    Prepared(PreparedEdit),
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
                action: HistoryEditAction::Prepared(PreparedEdit {
                    operation: Box::new(pending),
                    replacement,
                    transaction,
                    completion,
                }),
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
            HistoryEditAction::Prepared(PreparedEdit {
                operation,
                completion,
                ..
            }) => {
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
            HistoryEditAction::Prepared(edit) => edit,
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
mod tests {
    use crate::CompactionOutcome;
    use crate::actor::ActorCheckpoint;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use arc_swap::ArcSwap;
    use futures_lite::future;
    use makima_providers::provider::{BoxFuture, Provider};
    use makima_providers::{
        AgentError, ConversationEnd, Invocation, Message, Model, ProviderEvent, RequestDelivery,
        RequestOptions, Role, StreamResponse, TokenUsage,
    };
    use makima_storage::checkpoint::CheckpointPublication;
    use makima_storage::conversation::ConversationState;
    use makima_storage::id::SessionRef;
    use makima_storage::sessions::HistorySnapshot;
    use serde_json::Value;
    use test_case::test_case;

    use super::HistoryChange;
    use crate::actor::tests::{ScriptedBackend, input, policy};
    use crate::actor::{
        ActorBackend, ActorError, ActorHistory, AgentActorHandle, BackendResult, ChildDelivery,
        ConfigChange, ConfigPatch, ControlWork, EffectiveAgentConfig, PreparedPublication,
        PreparedTransaction, PreparedTurn, TurnContext, TurnResult, WorkKind,
    };
    use crate::{
        AgentId, AgentInput, AgentMode, DoneReason, TurnCancellationReason, TurnId, TurnOutcome,
    };

    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const HANG_GUARD: Duration = Duration::from_secs(30);
    const CHECKPOINT_ERROR: &str = "checkpoint unavailable";

    fn idle_actor(messages: Vec<Message>) -> (AgentActorHandle, smol::Task<()>) {
        let (actor, runner) =
            AgentActorHandle::spawn(AgentId::generate(), messages, None, Box::new(IdleBackend));
        actor
            .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
            .unwrap();
        (actor, runner)
    }

    fn published() -> PreparedPublication {
        Box::new(|_, publication| {
            Box::pin(async move {
                assert!(publication.try_publish());
                Ok(())
            })
        })
    }

    async fn replace_history(
        actor: &AgentActorHandle,
        keep: usize,
        publish: PreparedPublication,
    ) -> Result<HistoryChange, ActorError> {
        let guard = actor.prepare_idle()?;
        let history = actor.inner.history.load_full();
        let mut replacement = HistorySnapshot::new(history.messages[..keep].to_vec());
        replacement.compacted = history.compacted;
        let operation = guard.reserve_prepared_operation(None)?;
        operation.resolve(None)?;
        operation.wait_ready().await?;
        let transaction = PreparedTransaction {
            state_edits: Vec::new(),
            options: None,
            history_changed: true,
            publication: CheckpointPublication::default(),
            publish,
            finalize: Box::new(|_| {}),
        };
        let (_, _, change) = guard
            .commit_prepared_transaction_held(operation, Some(replacement), transaction)
            .await?;
        Ok(change.expect("replacement changes history"))
    }

    #[test]
    fn approval_receipt_round_trips_recovery() {
        use crate::{
            AgentContextSnapshot, AgentManagerHandle, ModeRegistry, ToolOutput, plan_state,
            session::checkpoint::stored_agent_config, session::recovery::RecoveryCandidate,
        };
        use makima_providers::ModelSelection;
        use makima_storage::plans::PlanSlot;
        use makima_storage::session_state::StateChange;
        use makima_storage::sessions::Session;
        smol::block_on(async {
            const PLAN: &str = "# Approved implementation plan\n";
            const TEXT: &str = "planning conversation";
            const LATER: &str = "later conversation";
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("approved.md");
            std::fs::write(&path, PLAN).unwrap();
            let mode = AgentMode::Plan(path.clone());
            let config = EffectiveAgentConfig::new(policy(false), mode.clone())
                .with_context(AgentContextSnapshot::new(directory.path().to_path_buf()))
                .with_mode_def(Some(ModeRegistry::builtin().current(&mode)));
            let manager = AgentManagerHandle::new(Default::default()).unwrap();
            let root = manager
                .create_root_with_config(
                    Some(config),
                    vec![Message::user(TEXT.into())],
                    None,
                    |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(IdleBackend)),
                )
                .await
                .unwrap();
            let journal = manager.journal();
            let actor = root.actor().unwrap();
            let original = actor.committed_history_snapshot();
            let saved_config =
                stored_agent_config(&actor.effective_config().unwrap(), Default::default())
                    .unwrap();
            let selection = ModelSelection {
                spec: Some(saved_config.model.clone().into()),
                ..Default::default()
            };
            let edit =
                plan_state::approval_edit(&root, &path, PLAN.into(), selection.clone()).unwrap();
            let operation = actor.reserve_prepared_operation(None).unwrap();
            operation.resolve(None).unwrap();
            operation.wait_ready().await.unwrap();
            let committed = operation
                .commit_durable(PreparedTransaction {
                    publication: CheckpointPublication::default(),
                    options: None,
                    state_edits: vec![edit],
                    history_changed: false,
                    publish: published(),
                    finalize: Box::new(|_| {}),
                })
                .await
                .unwrap();
            assert!(committed.ticket.is_none());
            assert_eq!(committed.config.config.mode, mode);
            let later_config = stored_agent_config(
                &EffectiveAgentConfig::new(policy(false), AgentMode::Build)
                    .normalize_initial_mode(),
                Default::default(),
            )
            .unwrap();
            let mut later_history = original.clone();
            Arc::make_mut(&mut later_history.messages).push(Message::user(LATER.into()));
            journal
                .commit(crate::journal::JournalCommit {
                    changes: vec![crate::journal::JournalChange {
                        agent: Some(root.id()),
                        generation: 1,
                        change: StateChange::Config(later_config),
                    }],
                    histories: [(root.id(), later_history)].into(),
                    ..Default::default()
                })
                .unwrap();
            let mut session = Session::<Message, TokenUsage, ToolOutput>::new(
                &saved_config.model,
                &directory.path().to_string_lossy(),
            );
            journal.snapshot().apply_to(&mut session).unwrap();
            session.save_to(directory.path()).unwrap();
            let session = Session::load_from(session.id, directory.path()).unwrap();
            let recovered = RecoveryCandidate::prepare(session)
                .unwrap()
                .finalize_after_publication();
            let snapshot = recovered.journal().snapshot();
            let view = snapshot.fold().unwrap();
            let plans: PlanSlot = serde_json::from_value(
                view.scopes[&None].plugins[makima_storage::plans::PLAN_STATE_KEY]
                    .value
                    .clone()
                    .unwrap(),
            )
            .unwrap();
            let plan = &plans[&root.id()];
            assert_eq!(plan.path, path);
            assert_eq!(plan.approved.as_ref().unwrap().content, PLAN);
            assert_eq!(plan.staged_model.as_ref(), Some(&selection));
            actor.shutdown();
        });
    }

    #[test_case(false, false; "state_only_published")]
    #[test_case(false, true; "state_only_cancelled")]
    #[test_case(true, false; "approval_state_published")]
    #[test_case(true, true; "approval_state_cancelled")]
    fn prepared_state_edit_matches_atomic_publication(with_edit: bool, cancel: bool) {
        smol::block_on(async {
            use crate::{
                AgentManagerHandle, ModeDef, StateScope, StateSlotSpec, journal::SessionJournal,
            };
            use makima_storage::session_state::StateChange;

            const SLOT_KEY: &str = "fixture/approval";
            const TEXT: &str = "unchanged history";
            let journal = Arc::new(SessionJournal::default());
            let manager =
                AgentManagerHandle::new_with_journal(Default::default(), Arc::clone(&journal))
                    .unwrap();
            let config = EffectiveAgentConfig::new(policy(false), AgentMode::Build)
                .with_mode_def(Some(ModeDef::default_for(AgentMode::Build.id())));
            let root = manager
                .create_root_with_config(
                    Some(config),
                    vec![Message::user(TEXT.into())],
                    None,
                    |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(IdleBackend)),
                )
                .await
                .unwrap();
            let actor = root.actor().unwrap();
            let before_config = actor.config_snapshot().unwrap();
            let before_history = actor.committed_history_snapshot();
            let before_journal = journal.snapshot();
            let observer = actor.subscribe_config_commits();
            while observer.try_recv().is_ok() {}
            let slot = journal
                .register_state::<Value>(StateSlotSpec {
                    key: SLOT_KEY.into(),
                    scope: StateScope::Session,
                    version: 1,
                })
                .unwrap();
            let access = root.state_access();
            let state_edits = if with_edit {
                vec![slot.edit(&access, Some(Value::Bool(true)), None).unwrap()]
            } else {
                Vec::new()
            };
            let (captured, capture) = flume::bounded(1);
            let (finalized, finalization) = flume::bounded(1);
            let callback_journal = Arc::clone(&journal);
            let callback_before = before_journal.clone();
            let final_slot = slot.clone();
            let operation = actor.reserve_prepared_operation(None).unwrap();
            operation.resolve(None).unwrap();
            operation.wait_ready().await.unwrap();
            let result = operation
                .commit_durable(PreparedTransaction {
                    state_edits,
                    options: None,
                    history_changed: false,
                    publication: CheckpointPublication::default(),
                    publish: Box::new(move |snapshot, publication| {
                        Box::pin(async move {
                            let candidate = snapshot.journal.unwrap();
                            assert_eq!(callback_journal.snapshot().state, callback_before.state);
                            assert!(
                                candidate
                                    .state
                                    .iter()
                                    .take(callback_before.state.iter().len())
                                    .eq(callback_before.state.iter())
                            );
                            let changes: Vec<_> = candidate
                                .state
                                .iter()
                                .skip(callback_before.state.iter().len())
                                .collect();
                            assert_eq!(changes.len(), usize::from(with_edit));
                            if with_edit {
                                assert!(matches!(
                                    &changes[0].change,
                                    StateChange::Plugin { key, value: Some(Value::Bool(true)), .. }
                                        if key == SLOT_KEY
                                ));
                            }
                            for (id, history) in callback_before.histories.iter() {
                                let candidate_history = &candidate.histories[id];
                                assert_eq!(candidate_history.epoch, history.epoch);
                                assert_eq!(candidate_history.compacted, history.compacted);
                                assert_eq!(candidate_history.conversation, history.conversation);
                                assert!(Arc::ptr_eq(
                                    &candidate_history.messages,
                                    &history.messages
                                ));
                            }
                            captured.send(candidate.state).unwrap();
                            if cancel {
                                assert!(publication.cancel());
                            } else {
                                assert!(publication.try_publish());
                            }
                            Ok(())
                        })
                    }),
                    finalize: Box::new(move |commit| {
                        assert_eq!(
                            final_slot.get(&access).unwrap().value,
                            with_edit.then_some(Value::Bool(true))
                        );
                        finalized.send(commit.generation).unwrap();
                    }),
                })
                .await;
            let candidate_state = capture.recv().unwrap();
            if cancel {
                assert!(matches!(result, Err(ActorError::PolicyCancelled)));
                assert_eq!(journal.snapshot().state, before_journal.state);
                assert_eq!(slot.get(&root.state_access()).unwrap().value, None);
                assert!(finalization.try_recv().is_err());
            } else {
                let committed = result.unwrap();
                assert!(committed.ticket.is_none());
                assert_eq!(committed.config.generation, before_config.generation);
                assert_eq!(journal.snapshot().state, candidate_state);
                assert_eq!(finalization.recv().unwrap(), before_config.generation);
                assert_eq!(
                    slot.get(&root.state_access()).unwrap().value,
                    with_edit.then_some(Value::Bool(true))
                );
                let operation = actor.reserve_prepared_operation(None).unwrap();
                operation.resolve(None).unwrap();
                operation.wait_ready().await.unwrap();
                let committed = operation
                    .commit_durable(PreparedTransaction {
                        state_edits: Vec::new(),
                        options: None,
                        history_changed: false,
                        publication: CheckpointPublication::default(),
                        publish: Box::new(|_snapshot, publication| {
                            Box::pin(async move {
                                assert!(publication.try_publish());
                                Ok(())
                            })
                        }),
                        finalize: Box::new(|_| {}),
                    })
                    .await
                    .unwrap();
                assert!(committed.ticket.is_none());
                assert_eq!(journal.snapshot().state, candidate_state);
            }
            let after_config = actor.config_snapshot().unwrap();
            assert_eq!(after_config.generation, before_config.generation);
            assert!(Arc::ptr_eq(&after_config.config, &before_config.config));
            let after_history = actor.committed_history_snapshot();
            assert_eq!(after_history.epoch, before_history.epoch);
            assert_eq!(after_history.compacted, before_history.compacted);
            assert_eq!(after_history.conversation, before_history.conversation);
            assert!(Arc::ptr_eq(
                &after_history.messages,
                &before_history.messages
            ));
            assert!(observer.try_recv().is_err());
            manager.shutdown(HANG_GUARD).await;
        });
    }

    #[test_case(false; "published")]
    #[test_case(true; "publication_failed")]
    fn nonpersistent_prepared_state_installs_only_after_publication(fail: bool) {
        smol::block_on(async {
            use crate::{AgentManagerHandle, StateScope, StateSlotSpec, journal::SessionJournal};
            use makima_storage::session_state::StateChange;

            const SLOT_KEY: &str = "fixture/runtime-state";
            let journal = Arc::new(SessionJournal::nonpersistent());
            let manager =
                AgentManagerHandle::new_with_journal(Default::default(), Arc::clone(&journal))
                    .unwrap();
            let root = manager
                .create_root_with_config(
                    Some(EffectiveAgentConfig::new(policy(false), AgentMode::Build)),
                    Vec::new(),
                    None,
                    |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(IdleBackend)),
                )
                .await
                .unwrap();
            let actor = root.actor().unwrap();
            assert!(actor.inner.journal.is_none());
            let access = root.state_access();
            let slot = journal
                .register_state::<Value>(StateSlotSpec {
                    key: SLOT_KEY.into(),
                    scope: StateScope::Agent,
                    version: 1,
                })
                .unwrap();
            let edit = slot.edit(&access, Some(Value::Bool(true)), None).unwrap();
            let operation = actor.reserve_prepared_operation(None).unwrap();
            operation
                .resolve(Some(ConfigChange::Patch(ConfigPatch {
                    fast: Some(true),
                    ..Default::default()
                })))
                .unwrap();
            operation.wait_ready().await.unwrap();
            let result = operation
                .commit_durable(PreparedTransaction {
                    state_edits: vec![edit],
                    options: None,
                    history_changed: false,
                    publication: CheckpointPublication::default(),
                    publish: Box::new(move |snapshot, publication| {
                        Box::pin(async move {
                            assert!(snapshot.journal.is_none());
                            if fail {
                                return Err(CHECKPOINT_ERROR.into());
                            }
                            assert!(publication.try_publish());
                            Ok(())
                        })
                    }),
                    finalize: Box::new(|_| {}),
                })
                .await;
            assert_eq!(result.is_ok(), !fail);
            assert_eq!(actor.config_snapshot().unwrap().config.fast, !fail);
            assert_eq!(
                slot.get(&access).unwrap().value,
                (!fail).then_some(Value::Bool(true))
            );
            slot.set(&access, Value::Bool(false), None).unwrap();
            assert!(!journal.snapshot().state.iter().any(|record| matches!(
                record.change,
                StateChange::Turn { .. } | StateChange::Delivery { .. }
            )));
            manager.shutdown(HANG_GUARD).await;
        });
    }

    #[test_case(false; "installed")]
    #[test_case(true; "publication_failed")]
    fn nonpersistent_prepared_identical_history_fences_without_state_edit(fail: bool) {
        smol::block_on(async {
            use crate::{
                AgentManagerHandle, StateError, StateScope, StateSlotSpec, journal::SessionJournal,
            };

            const SLOT_KEY: &str = "fixture/runtime-history";
            let journal = Arc::new(SessionJournal::nonpersistent());
            let manager =
                AgentManagerHandle::new_with_journal(Default::default(), Arc::clone(&journal))
                    .unwrap();
            let root = manager
                .create_root_with_config(
                    Some(EffectiveAgentConfig::new(policy(false), AgentMode::Build)),
                    Vec::new(),
                    None,
                    |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(IdleBackend)),
                )
                .await
                .unwrap();
            let actor = root.actor().unwrap();
            assert!(actor.inner.journal.is_none());
            let slot = journal
                .register_state::<Value>(StateSlotSpec {
                    key: SLOT_KEY.into(),
                    scope: StateScope::Agent,
                    version: 1,
                })
                .unwrap();
            let old = root.state_access();
            slot.set(&old, Value::Bool(true), None).unwrap();
            let before = journal.snapshot().state;
            let guard = actor.prepare_idle().unwrap();
            let operation = guard.reserve_prepared_operation(None).unwrap();
            operation.resolve(None).unwrap();
            operation.wait_ready().await.unwrap();
            let snapshot = actor.committed_history_snapshot();
            let result = guard
                .commit_prepared_transaction_held(
                    operation,
                    Some(snapshot),
                    PreparedTransaction {
                        state_edits: Vec::new(),
                        options: None,
                        history_changed: true,
                        publication: CheckpointPublication::default(),
                        publish: Box::new(move |snapshot, publication| {
                            Box::pin(async move {
                                assert!(snapshot.journal.is_none());
                                if fail {
                                    return Err(CHECKPOINT_ERROR.into());
                                }
                                assert!(publication.try_publish());
                                Ok(())
                            })
                        }),
                        finalize: Box::new(|_| {}),
                    },
                )
                .await;
            assert_eq!(result.is_ok(), !fail);
            drop(result);
            assert_eq!(journal.snapshot().state, before);
            if fail {
                slot.set(&old, Value::Bool(false), None).unwrap();
            } else {
                assert!(matches!(
                    slot.set(&old, Value::Bool(false), None),
                    Err(StateError::StaleAccess)
                ));
            }
            slot.set(&root.state_access(), Value::Bool(false), None)
                .unwrap();
            manager.shutdown(HANG_GUARD).await;
        });
    }

    #[test_case(false; "close")]
    #[test_case(true; "shutdown")]
    fn queued_history_edit_resolves_when_actor_closes(shutdown: bool) {
        smol::block_on(async {
            const TEXT: &str = "draft";
            let (_start, rx) = flume::bounded(1);
            let (actor, runner) = AgentActorHandle::spawn_inner(
                AgentId::generate(),
                vec![Message::user(TEXT.into())],
                None,
                Box::new(IdleBackend),
                None,
                None,
                Some(rx),
            );
            actor
                .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
                .unwrap();
            let guard = actor.prepare_idle().unwrap();
            let operation = guard.reserve_prepared_operation(None).unwrap();
            operation.resolve(None).unwrap();
            operation.wait_ready().await.unwrap();
            let transaction = PreparedTransaction {
                state_edits: Vec::new(),
                options: None,
                history_changed: true,
                publication: CheckpointPublication::default(),
                publish: Box::new(|_, _| panic!("closed edit must not publish")),
                finalize: Box::new(|_| panic!("closed edit must not finalize")),
            };
            let edit = async move {
                guard
                    .commit_prepared_transaction_held(
                        operation,
                        Some(HistorySnapshot::new(Vec::new())),
                        transaction,
                    )
                    .await
                    .map(|(held, _, _)| drop(held))
            };
            let mut edit = Box::pin(edit);
            assert!(future::poll_once(&mut edit).await.is_none());
            if shutdown {
                actor.shutdown();
            } else {
                actor.close();
            }
            runner.await;
            let result = future::poll_once(edit)
                .await
                .expect("queued edit must resolve after close");
            assert!(matches!(
                (shutdown, result),
                (false, Err(ActorError::Closed)) | (true, Err(ActorError::Shutdown))
            ));
        });
    }

    #[test]
    fn edit_response_waits_for_runner_cleanup() {
        smol::block_on(async {
            const DRAFT: &str = "draft";
            let (actor, runner) = AgentActorHandle::spawn(
                AgentId::generate(),
                vec![Message::user(DRAFT.into())],
                None,
                Box::new(IdleBackend),
            );
            actor
                .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
                .unwrap();
            let (executed, execution) = flume::bounded(1);
            let (release, released) = flume::bounded(1);
            actor
                .checkpoints()
                .pause_with(ActorCheckpoint::AfterWorkExecution, executed, released);
            let guard = actor.prepare_idle().unwrap();
            let operation = guard.reserve_prepared_operation(None).unwrap();
            operation.resolve(None).unwrap();
            operation.wait_ready().await.unwrap();
            let transaction = PreparedTransaction {
                state_edits: Vec::new(),
                options: None,
                history_changed: true,
                publication: CheckpointPublication::default(),
                publish: Box::new(|snapshot, publication| {
                    Box::pin(async move {
                        assert_eq!(snapshot.history.messages.len(), 1);
                        assert!(publication.try_publish());
                        Ok(())
                    })
                }),
                finalize: Box::new(|_| {}),
            };
            let mut edit = Box::pin(async move {
                guard
                    .commit_prepared_transaction_held(operation, None, transaction)
                    .await
                    .map(|(held, _, _)| drop(held))
            });
            assert!(future::poll_once(&mut edit).await.is_none());
            execution.recv_async().await.unwrap();
            let premature = future::poll_once(&mut edit).await;
            let premature_idle = premature.as_ref().map(|_| actor.prepare_idle().is_ok());
            release.send(()).unwrap();
            if premature.is_none() {
                edit.await.unwrap();
            }
            let idle = actor.prepare_idle();
            let idle_after_response = idle.is_ok();
            drop(idle);
            actor.close();
            runner.await;
            assert!(
                premature.is_none(),
                "edit response must not precede runner cleanup: idle acquisition was {premature_idle:?}"
            );
            assert!(idle_after_response);
        });
    }

    #[test]
    fn held_prepared_commit_waits_for_presentation_permission() {
        smol::block_on(async {
            const IMPLEMENT: &str = "implement after presentation";
            let (actor, runner) = AgentActorHandle::spawn(
                AgentId::generate(),
                Vec::new(),
                None,
                Box::new(ScriptedBackend::new()),
            );
            actor
                .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
                .unwrap();
            let idle = actor.prepare_idle().unwrap();
            let operation = idle
                .reserve_prepared_operation(Some(PreparedTurn {
                    input: input(IMPLEMENT),
                    event_sender: None,
                    correlation: IMPLEMENT.into(),
                }))
                .unwrap();
            operation.resolve(None).unwrap();
            operation.wait_ready().await.unwrap();
            let (published, publication) = flume::bounded(1);
            let transaction = PreparedTransaction {
                state_edits: Vec::new(),
                options: None,
                history_changed: true,
                publication: CheckpointPublication::default(),
                publish: Box::new(move |snapshot, token| {
                    Box::pin(async move {
                        assert!(snapshot.history.messages.is_empty());
                        assert!(token.try_publish());
                        published.send(()).unwrap();
                        Ok(())
                    })
                }),
                finalize: Box::new(move |_| publication.try_recv().unwrap()),
            };
            let (guard, committed, history) = idle
                .commit_prepared_transaction_held(operation, None, transaction)
                .await
                .unwrap();
            let ticket = committed.ticket.unwrap();
            assert!(history.is_none());
            actor.runtime_barrier().await.unwrap();
            assert!(ticket.peek_result().is_none());
            assert_eq!(actor.committed_message_count(), 0);
            guard.allow_turn(&ticket).unwrap();
            assert!(matches!(
                ticket.wait().await,
                crate::TurnOutcome::Completed { .. }
            ));
            assert_eq!(actor.committed_message_count(), 1);
            drop(guard);
            actor.close();
            runner.await;
        });
    }

    struct IdleBackend;

    impl ActorBackend for IdleBackend {
        fn run_turn<'a>(
            &'a mut self,
            mut history: ActorHistory<'a>,
            context: TurnContext,
            _: AgentInput,
            _: WorkKind,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            Box::pin(async move {
                let inbox = context.inbox.unwrap();
                inbox.commit_completions(&mut |message| history.push_observation(message).unwrap());
                assert!(inbox.finish());
                BackendResult::EnteredRun(TurnOutcome::completed(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    TokenUsage::default(),
                    0,
                    DoneReason::EndTurn,
                ))
            })
        }

        fn run_control<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: &'a ControlWork,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            Box::pin(async { unreachable!() })
        }

        fn run_compact<'a>(
            &'a mut self,
            mut history: ActorHistory<'a>,
            _: TurnContext,
            _: Option<&'a str>,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            Box::pin(async move {
                history
                    .replace_compacted(history.as_slice().to_vec())
                    .await
                    .unwrap();
                BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
            })
        }
    }

    #[test_case(false, false; "preserve_history")]
    #[test_case(true, false; "clear_history")]
    #[test_case(true, true; "clear_empty_history")]
    fn prepared_commit_preserves_identity(clear: bool, empty: bool) {
        smol::block_on(async {
            let messages = if empty {
                Vec::new()
            } else {
                vec![Message::user("draft".into())]
            };
            let (actor, runner) =
                AgentActorHandle::spawn(AgentId::generate(), messages, None, Box::new(IdleBackend));
            actor
                .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
                .unwrap();
            let epoch = actor.inner.history.load().epoch;
            let earlier = actor.reserve_prepared_operation(None).unwrap();
            assert!(matches!(actor.prepare_idle(), Err(ActorError::Busy)));
            earlier
                .commit_when_ready(Some(ConfigChange::ToggleFast))
                .await
                .unwrap();
            let guard = actor.prepare_idle().unwrap();
            let source = guard.source_snapshot().unwrap();
            assert!(matches!(
                actor.reserve_prepared_operation(None),
                Err(ActorError::Busy)
            ));
            assert!(Arc::ptr_eq(
                &source.config.config,
                &guard.source_snapshot().unwrap().config.config
            ));
            drop(guard);
            let original = actor.config_snapshot().unwrap();
            let guard = actor.prepare_idle().unwrap();
            let source = guard.source_snapshot().unwrap();
            let operation = guard.reserve_prepared_operation(None).unwrap();
            operation.resolve(None).unwrap();
            operation.wait_ready().await.unwrap();
            assert!(matches!(
                actor.reserve_prepared_operation(None),
                Err(ActorError::Busy)
            ));
            assert!(Arc::ptr_eq(
                &source.config.config,
                &guard.source_snapshot().unwrap().config.config
            ));
            let (saved, checkpointed) = flume::bounded(1);
            let transaction = PreparedTransaction {
                state_edits: Vec::new(),
                options: None,
                history_changed: true,
                publication: CheckpointPublication::default(),
                publish: Box::new(move |snapshot, publication| {
                    Box::pin(async move {
                        assert_eq!(snapshot.history.messages.is_empty(), clear || empty);
                        assert!(publication.try_publish());
                        saved.send(snapshot.history).unwrap();
                        Ok(())
                    })
                }),
                finalize: Box::new(|_| {}),
            };
            let replacement = clear.then(|| {
                let mut snapshot = HistorySnapshot::new(Vec::new());
                snapshot.compacted = actor.inner.history.load().compacted;
                snapshot
            });
            let (held, commit, change) = guard
                .commit_prepared_transaction_held(operation, replacement, transaction)
                .await
                .unwrap();
            assert!(Arc::ptr_eq(
                &source.config.config,
                &held.source_snapshot().unwrap().config.config
            ));
            drop(held);
            assert!(Arc::ptr_eq(&original.identity, &commit.config.identity));
            assert_eq!(original.generation, commit.config.generation);
            assert_eq!(change.is_some(), clear);
            if let Some(change) = change {
                let snapshot = checkpointed.recv().unwrap();
                assert_eq!(change.epoch, snapshot.epoch);
                assert!(Arc::ptr_eq(&change.messages, &snapshot.messages));
                let published = actor.inner.history.load();
                assert_eq!(published.epoch, snapshot.epoch);
                assert_eq!(published.compacted, snapshot.compacted);
                assert!(Arc::ptr_eq(&published.messages, &snapshot.messages));
                assert_eq!(change.agent_id, actor.agent_id());
                assert_ne!(change.epoch, epoch);
                assert!(change.messages.is_empty());
                assert!(matches!(change.draft.role, Role::User));
            } else {
                assert_eq!(actor.inner.history.load().epoch, epoch);
            }
            actor.runtime_barrier().await.unwrap();
            assert!(actor.prepare_idle().is_ok());
            actor.close();
            runner.await;
        });
    }

    #[test]
    fn prepared_commit_rejects_another_actor() {
        smol::block_on(async {
            let (actor, runner) = AgentActorHandle::spawn(
                AgentId::generate(),
                Vec::new(),
                None,
                Box::new(IdleBackend),
            );
            let (other, other_runner) = AgentActorHandle::spawn(
                AgentId::generate(),
                Vec::new(),
                None,
                Box::new(IdleBackend),
            );
            let operation = other.reserve_prepared_operation(None).unwrap();
            let transaction = PreparedTransaction {
                state_edits: Vec::new(),
                options: None,
                history_changed: true,
                publication: CheckpointPublication::default(),
                publish: Box::new(|_, _| panic!("foreign operation must not publish")),
                finalize: Box::new(|_| panic!("foreign operation must not finalize")),
            };
            let result = actor
                .prepare_idle()
                .unwrap()
                .commit_prepared_transaction_held(
                    operation,
                    Some(HistorySnapshot::new(Vec::new())),
                    transaction,
                )
                .await;
            assert!(matches!(result, Err(ActorError::PolicyCancelled)));
            assert!(actor.prepare_idle().is_ok());
            assert!(other.prepare_idle().is_ok());
            actor.close();
            other.close();
            runner.await;
            other_runner.await;
        });
    }

    #[test_case(false, false; "local_cancel")]
    #[test_case(true, false; "local_cancel_and_close")]
    #[test_case(false, true; "local_cancel_and_shutdown")]
    fn prepared_checkpoint_survives_cancel_and_close(close: bool, shutdown: bool) {
        smol::block_on(async {
            let (actor, runner) = AgentActorHandle::spawn(
                AgentId::generate(),
                vec![Message::user("draft".into())],
                None,
                Box::new(IdleBackend),
            );
            actor
                .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
                .unwrap();
            let guard = actor.prepare_idle().unwrap();
            let turn = (close || shutdown).then(|| PreparedTurn {
                input: AgentInput {
                    message: String::new(),
                    images: Vec::new(),
                    preamble: Vec::new(),
                    prompt: None,
                },
                event_sender: None,
                correlation: "prepared-close".into(),
            });
            let operation = guard.reserve_prepared_operation(turn).unwrap();
            operation.resolve(Some(ConfigChange::ToggleFast)).unwrap();
            operation.wait_ready().await.unwrap();
            let (entered, entry) = flume::bounded(1);
            let (release, released) = flume::bounded(1);
            let transaction = PreparedTransaction {
                state_edits: Vec::new(),
                options: None,
                history_changed: true,
                publication: CheckpointPublication::default(),
                publish: Box::new(move |snapshot, publication| {
                    Box::pin(async move {
                        assert!(snapshot.config.fast);
                        assert!(snapshot.history.messages.is_empty());
                        assert!(publication.try_publish());
                        entered.send(()).unwrap();
                        released.recv_async().await.unwrap();
                        Ok(())
                    })
                }),
                finalize: Box::new(|commit| assert!(commit.config.fast)),
            };
            let commit = smol::spawn(guard.commit_prepared_transaction_held(
                operation,
                Some(HistorySnapshot::new(Vec::new())),
                transaction,
            ));
            entry.recv_async().await.unwrap();
            assert!(!actor.effective_config().unwrap().fast);
            assert_eq!(actor.inner.history.load().messages.len(), 1);
            assert!(matches!(actor.prepare_idle(), Err(ActorError::Busy)));
            actor.cancel_local(0);
            if shutdown {
                actor.shutdown();
            } else if close {
                actor.close();
            }
            release.send(()).unwrap();
            let (held, committed, change) = commit.await.unwrap();
            drop(held);
            assert!(committed.config.config.fast);
            assert!(actor.effective_config().unwrap().fast);
            assert!(change.unwrap().messages.is_empty());
            assert!(actor.inner.history.load().messages.is_empty());
            if let Some(ticket) = committed.ticket {
                assert!(ticket.peek_result().is_some());
                ticket.wait().await;
                assert!(actor.inner.queue.remove_turn(ticket.turn_id()).is_none());
            }
            actor.close();
            runner.await;
        });
    }

    #[test_case(true, true; "cancel_before_checkpoint")]
    #[test_case(true, false; "cancel_gated_checkpoint")]
    #[test_case(false, true; "cancel_before_keep_checkpoint")]
    #[test_case(false, false; "cancel_gated_keep_checkpoint")]
    fn cancellable_prepared_commit_releases_reservation(clear_history: bool, cancel_before: bool) {
        smol::block_on(async {
            let (actor, runner) = AgentActorHandle::spawn(
                AgentId::generate(),
                vec![Message::user(CHECKPOINT_ERROR.into())],
                None,
                Box::new(IdleBackend),
            );
            actor
                .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
                .unwrap();
            let history = actor.inner.history.load_full();
            let guard = actor.prepare_idle().unwrap();
            let operation = guard.reserve_prepared_operation(None).unwrap();
            operation.resolve(Some(ConfigChange::ToggleFast)).unwrap();
            operation.wait_ready().await.unwrap();
            let publication = CheckpointPublication::default();
            if cancel_before {
                assert!(publication.cancel());
            }
            let (entered, entry) = flume::bounded(1);
            let transaction = PreparedTransaction {
                state_edits: Vec::new(),
                options: None,
                history_changed: true,
                publication: publication.clone(),
                publish: Box::new(move |snapshot, publication| {
                    Box::pin(async move {
                        assert!(snapshot.config.fast);
                        assert_eq!(snapshot.history.messages.is_empty(), clear_history);
                        entered.send(()).unwrap();
                        publication.cancelled().await;
                        Err(CHECKPOINT_ERROR.into())
                    })
                }),
                finalize: Box::new(|_| panic!("cancelled transaction must not finalize")),
            };
            let replacement = clear_history.then(|| HistorySnapshot::new(Vec::new()));
            let commit = smol::spawn(guard.commit_prepared_transaction_held(
                operation,
                replacement,
                transaction,
            ));
            if !cancel_before {
                entry.recv_async().await.unwrap();
                assert!(publication.cancel());
            }
            assert!(matches!(
                commit.await,
                Err(ActorError::PolicyCancelled | ActorError::HistoryCheckpoint(_))
            ));
            drop(actor.prepare_idle().expect(CHECKPOINT_ERROR));
            assert!(!actor.effective_config().unwrap().fast);
            assert!(Arc::ptr_eq(
                &history.messages,
                &actor.inner.history.load().messages
            ));
            assert_eq!(actor.inner.state.lock().unwrap().pending_publications, 0);
            actor.close();
            runner.await;
        });
    }

    #[test_case(false; "published_while_runner_gated")]
    #[test_case(true; "cancelled_while_runner_gated")]
    fn cancellable_prepared_commit_does_not_need_runner(cancel: bool) {
        smol::block_on(async {
            let (start, gate) = flume::bounded(1);
            let (actor, runner) = AgentActorHandle::spawn_inner(
                AgentId::generate(),
                vec![Message::user(CHECKPOINT_ERROR.into())],
                None,
                Box::new(IdleBackend),
                None,
                None,
                Some(gate),
            );
            actor
                .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
                .unwrap();
            let operation = actor.reserve_prepared_operation(None).unwrap();
            operation.resolve(Some(ConfigChange::ToggleFast)).unwrap();
            operation.wait_ready().await.unwrap();
            let transaction = PreparedTransaction {
                state_edits: Vec::new(),
                options: None,
                history_changed: true,
                publication: CheckpointPublication::default(),
                publish: Box::new(move |snapshot, publication| {
                    Box::pin(async move {
                        assert!(snapshot.config.fast);
                        assert_eq!(snapshot.history.messages.len(), 1);
                        if cancel {
                            assert!(publication.cancel());
                            return Err(CHECKPOINT_ERROR.into());
                        }
                        assert!(publication.try_publish());
                        Ok(())
                    })
                }),
                finalize: Box::new(|commit| assert!(commit.config.fast)),
            };
            let result = operation.commit_durable(transaction).await;
            assert_eq!(result.is_ok(), !cancel);
            assert_eq!(actor.effective_config().unwrap().fast, !cancel);
            assert_eq!(actor.inner.history.load().messages.len(), 1);
            assert_eq!(actor.inner.state.lock().unwrap().pending_publications, 0);
            start.send(()).unwrap();
            actor.close();
            runner.await;
        });
    }

    #[test_case(false, false, "cancel", false; "config_survives_turn_cancel_preclaim")]
    #[test_case(false, true, "cancel", false; "config_survives_turn_cancel_postclaim")]
    #[test_case(false, false, "cancel_all", false; "config_survives_cancel_all_preclaim")]
    #[test_case(false, false, "close", false; "config_close_preclaim")]
    #[test_case(false, true, "close", false; "config_close_postclaim")]
    #[test_case(false, false, "drop", false; "config_drop_preclaim")]
    #[test_case(false, true, "drop", false; "config_drop_postclaim")]
    #[test_case(false, true, "close", true; "config_claimed_storage_failure")]
    #[test_case(false, false, "unclaimed", false; "config_rejects_unclaimed_success")]
    #[test_case(true, false, "cancel", false; "history_survives_turn_cancel_preclaim")]
    #[test_case(true, true, "cancel", false; "history_survives_turn_cancel_postclaim")]
    #[test_case(true, false, "cancel_all", false; "history_survives_cancel_all_preclaim")]
    #[test_case(true, false, "close", false; "history_close_preclaim")]
    #[test_case(true, true, "close", false; "history_close_postclaim")]
    #[test_case(true, false, "drop", false; "history_drop_preclaim")]
    #[test_case(true, true, "drop", false; "history_drop_postclaim")]
    #[test_case(true, true, "close", true; "history_claimed_storage_failure")]
    fn cancellable_prepared_commit_observes_publication(
        replace_history: bool,
        claimed: bool,
        invalidation: &str,
        fail: bool,
    ) {
        smol::block_on(async {
            let (actor, runner) = AgentActorHandle::spawn(
                AgentId::generate(),
                vec![Message::user(CHECKPOINT_ERROR.into())],
                None,
                Box::new(IdleBackend),
            );
            actor
                .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
                .unwrap();
            let events = actor.subscribe_events();
            let commits = actor.subscribe_config_commits();
            let history = actor.inner.history.load_full();
            let initial = actor.config_snapshot().unwrap();
            let staged_commit = Arc::new(Mutex::new(None));
            let published_commit = Arc::clone(&staged_commit);
            let guard = replace_history.then(|| actor.prepare_idle().unwrap());
            let operation = match &guard {
                Some(guard) => guard.reserve_prepared_operation(None),
                None => actor.reserve_prepared_operation(None),
            }
            .unwrap();
            operation.resolve(Some(ConfigChange::ToggleFast)).unwrap();
            operation.wait_ready().await.unwrap();
            let publication = CheckpointPublication::default();
            let (entered, entry) = flume::bounded(1);
            let (release, released) = flume::bounded(1);
            let unclaimed = invalidation == "unclaimed";
            let (settled, settlement) = flume::bounded(1);
            let (finalized, finalization) = flume::bounded(1);
            let transaction = PreparedTransaction {
                state_edits: Vec::new(),
                options: None,
                history_changed: true,
                publication: publication.clone(),
                publish: Box::new(move |snapshot, publication| {
                    Box::pin(async move {
                        assert!(snapshot.config.fast);
                        assert_eq!(snapshot.history.messages.is_empty(), replace_history);
                        assert_eq!(
                            snapshot.commit.generation,
                            initial.generation.wrapping_add(1)
                        );
                        assert!(Arc::ptr_eq(&snapshot.commit.identity, &initial.identity));
                        assert!(snapshot.commit.config.fast);
                        *published_commit.lock().unwrap() = Some(snapshot.commit);
                        if claimed {
                            assert!(publication.try_publish());
                        }
                        entered.send(()).unwrap();
                        released.recv_async().await.unwrap();
                        settled.send(()).unwrap();
                        if fail || (!claimed && !unclaimed && !publication.try_publish()) {
                            Err(CHECKPOINT_ERROR.into())
                        } else {
                            Ok(())
                        }
                    })
                }),
                finalize: Box::new(move |commit| {
                    assert!(commit.config.fast);
                    assert!(commits.is_empty());
                    finalized.send(()).unwrap();
                }),
            };
            let mut commit = Some(Box::pin(async move {
                if let Some(guard) = guard {
                    guard
                        .commit_prepared_transaction_held(
                            operation,
                            Some(HistorySnapshot::new(Vec::new())),
                            transaction,
                        )
                        .await
                        .map(|(guard, _, _)| drop(guard))
                } else {
                    operation.commit_durable(transaction).await.map(|_| ())
                }
            }));
            assert!(
                future::poll_once(commit.as_mut().unwrap().as_mut())
                    .await
                    .is_none()
            );
            entry.recv_async().await.unwrap();
            let later = if replace_history {
                assert!(matches!(
                    actor.reserve_prepared_operation(None),
                    Err(ActorError::Busy)
                ));
                None
            } else {
                Some(actor.reserve_prepared_operation(None).unwrap())
            };
            let mut predecessor = later
                .as_ref()
                .map(|later| Box::pin(later.wait_predecessor()));
            if let (Some(later), Some(predecessor)) = (&later, &mut predecessor) {
                assert!(future::poll_once(predecessor).await.is_none());
                later.resolve(None).unwrap();
                assert!(matches!(
                    later.ready_config(),
                    Err(ActorError::PolicyPending)
                ));
            }
            assert_eq!(actor.inner.state.lock().unwrap().pending_publications, 1);
            assert!(!actor.effective_config().unwrap().fast);
            match invalidation {
                "cancel" => actor.cancel_local(0),
                "cancel_all" => {
                    actor.cancel_existing();
                    (None, 0)
                }
                "close" => {
                    actor.close();
                    (None, 0)
                }
                "drop" => {
                    drop(commit.take());
                    (None, 0)
                }
                "unclaimed" => (None, 0),
                _ => unreachable!(),
            };
            assert_eq!(
                publication.is_cancelled(),
                !claimed && matches!(invalidation, "close" | "drop")
            );
            assert!(
                !events
                    .try_iter()
                    .any(|event| matches!(event, crate::actor::ActorEvent::Close { .. }))
            );
            assert_eq!(actor.inner.state.lock().unwrap().pending_publications, 1);
            release.send(()).unwrap();
            settlement.recv_async().await.unwrap();
            let succeeds = !fail && (claimed || invalidation.starts_with("cancel"));
            if let Some(commit) = commit {
                let result = commit.await;
                assert_eq!(result.is_ok(), succeeds);
                if fail {
                    assert!(matches!(result, Err(ActorError::HistoryCheckpoint(_))));
                }
            }
            loop {
                let listener = actor.inner.policy_changed.listen();
                if actor.inner.state.lock().unwrap().pending_publications == 0 {
                    break;
                }
                listener.await;
            }
            assert_eq!(finalization.try_recv().is_ok(), succeeds);
            assert_eq!(actor.effective_config().unwrap().fast, succeeds);
            if succeeds {
                let staged_commit = staged_commit.lock().unwrap().take().unwrap();
                let committed = actor.config_snapshot().unwrap();
                assert_eq!(staged_commit.generation, committed.generation);
                assert!(Arc::ptr_eq(&staged_commit.config, &committed.config));
            }
            if succeeds && replace_history {
                assert!(actor.inner.history.load().messages.is_empty());
            } else {
                assert!(Arc::ptr_eq(
                    &history.messages,
                    &actor.inner.history.load().messages
                ));
            }
            if let (Some(later), Some(predecessor)) = (&later, predecessor) {
                let predecessor = predecessor.await;
                if invalidation == "close" {
                    assert!(matches!(predecessor, Err(ActorError::Closed)));
                } else {
                    let predecessor = predecessor.unwrap();
                    assert_eq!(predecessor.fast, succeeds);
                    assert!(Arc::ptr_eq(
                        &predecessor,
                        &actor.config_snapshot().unwrap().config
                    ));
                    later.wait_ready().await.unwrap();
                    assert_eq!(later.ready_config().unwrap().fast, succeeds);
                }
            }
            if let Some(later) = later
                && invalidation != "close"
            {
                later.commit().unwrap();
            }
            actor.close();
            runner.await;
        });
    }

    #[test]
    fn prepared_checkpoint_failure_preserves_config_and_history() {
        smol::block_on(async {
            let (actor, runner) = AgentActorHandle::spawn(
                AgentId::generate(),
                vec![Message::user("draft".into())],
                None,
                Box::new(IdleBackend),
            );
            actor
                .initialize_config(EffectiveAgentConfig::new(policy(false), AgentMode::Build))
                .unwrap();
            let original = actor.config_snapshot().unwrap();
            let epoch = actor.inner.history.load().epoch;
            let guard = actor.prepare_idle().unwrap();
            let operation = guard.reserve_prepared_operation(None).unwrap();
            operation
                .resolve(Some(ConfigChange::Patch(ConfigPatch {
                    fast: Some(true),
                    ..Default::default()
                })))
                .unwrap();
            operation.wait_ready().await.unwrap();
            let transaction = PreparedTransaction {
                state_edits: Vec::new(),
                options: None,
                history_changed: true,
                publication: CheckpointPublication::default(),
                publish: Box::new(|snapshot, _| {
                    Box::pin(async move {
                        assert!(snapshot.config.fast);
                        assert!(snapshot.history.messages.is_empty());
                        Err(CHECKPOINT_ERROR.into())
                    })
                }),
                finalize: Box::new(|_| panic!("failed checkpoint must not finalize")),
            };
            let result = guard
                .commit_prepared_transaction_held(
                    operation,
                    Some(HistorySnapshot::new(Vec::new())),
                    transaction,
                )
                .await;
            assert!(
                matches!(result, Err(ActorError::HistoryCheckpoint(error)) if error == CHECKPOINT_ERROR)
            );
            assert_eq!(
                actor.config_snapshot().unwrap().generation,
                original.generation
            );
            assert!(!actor.effective_config().unwrap().fast);
            assert_eq!(actor.inner.history.load().epoch, epoch);
            assert_eq!(actor.inner.history.load().messages.len(), 1);
            actor.runtime_barrier().await.unwrap();
            assert!(actor.prepare_idle().is_ok());
            actor.close();
            runner.await;
        });
    }

    #[test]
    fn history_replacement_serializes_concurrent_child_report() {
        smol::block_on(async {
            let (actor, runner) = idle_actor(vec![Message::user("draft".into())]);
            let (entered, entry) = flume::bounded(1);
            let (release, released) = flume::bounded(1);
            let publish: PreparedPublication = Box::new(move |_, publication| {
                Box::pin(async move {
                    entered.send(()).unwrap();
                    released.recv_async().await.unwrap();
                    assert!(publication.try_publish());
                    Ok(())
                })
            });
            let rewound = actor.clone();
            let edit = smol::spawn(async move { replace_history(&rewound, 0, publish).await });
            entry.recv_async().await.unwrap();
            let turn_id = TurnId::generate();
            let report = ChildDelivery {
                label: None,
                result: TurnResult {
                    outcome: TurnOutcome::cancelled(
                        AgentId::generate(),
                        turn_id,
                        TokenUsage::default(),
                        0,
                        TurnCancellationReason::User,
                    ),
                    text: "child report".into(),
                    output: Vec::new(),
                    provenance: Default::default(),
                    duration_ms: 0,
                },
            };
            super::super::delivery::admit_delivery(&actor.inner, Arc::new(report)).unwrap();
            {
                let mut state = actor.inner.state.lock().unwrap();
                super::super::delivery::schedule(&actor.inner, &mut state);
                assert!(state.deliveries.contains_key(&turn_id));
                assert!(state.pop_work(&actor.inner.queue).is_none());
            }
            assert_eq!(actor.inner.history.load().messages.len(), 1);
            release.send(()).unwrap();
            assert!(edit.await.unwrap().messages.is_empty());
            actor.runtime_barrier().await.unwrap();
            assert_eq!(actor.committed_message_count(), 1);
            assert!(
                actor.inner.history.load().messages[0]
                    .first_text_content()
                    .unwrap()
                    .contains("child report")
            );
            assert!(!actor.withdraw_child_delivery(turn_id));
            actor.close();
            runner.await;
        });
    }

    #[test]
    fn history_replacement_callback_panic_releases_reservation_without_publication() {
        smol::block_on(async {
            let (actor, runner) = idle_actor(vec![Message::user("draft".into())]);
            let epoch = actor.inner.history.load().epoch;
            let result =
                replace_history(&actor, 0, Box::new(|_, _| panic!("callback panic"))).await;
            assert!(matches!(result, Err(ActorError::HistoryCheckpoint(_))));
            assert_eq!(actor.inner.history.load().epoch, epoch);
            assert_eq!(actor.inner.history.load().messages.len(), 1);
            assert!(actor.prepare_idle().is_ok());
            actor.close();
            runner.await;
        });
    }

    #[test]
    fn history_replacement_checkpoint_failure_restores_history() {
        smol::block_on(async {
            let (actor, runner) = idle_actor(vec![
                Message::user("first".into()),
                Message::user("draft".into()),
            ]);
            let original = actor.inner.history.load_full();
            let result = replace_history(
                &actor,
                1,
                Box::new(|_, _| Box::pin(async { Err(CHECKPOINT_ERROR.to_owned()) })),
            )
            .await;
            assert!(matches!(result, Err(ActorError::HistoryCheckpoint(_))));
            assert_eq!(actor.inner.history.load().epoch, original.epoch);
            assert_eq!(actor.inner.history.load().messages.len(), 2);
            let changed = replace_history(&actor, 1, published()).await.unwrap();
            assert_eq!(changed.messages.len(), 1);
            assert_ne!(changed.epoch, original.epoch);
            actor.close();
            runner.await;
        });
    }

    struct EndRecorder(flume::Sender<(Arc<str>, ConversationEnd)>);

    impl Provider for EndRecorder {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: RequestOptions,
            _: Option<&'a SessionRef>,
            _: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async { unreachable!() })
        }

        fn end_conversation(
            &self,
            conversation_id: &str,
            reason: ConversationEnd,
        ) -> BoxFuture<'_, ()> {
            let _ = self.0.send((conversation_id.into(), reason));
            Box::pin(async {})
        }
    }

    #[test_case(1, Some(ConversationEnd::Rewound) ; "keeping_messages_rewinds")]
    #[test_case(0, Some(ConversationEnd::Closed) ; "keeping_nothing_closes")]
    #[test_case(1, None ; "undelivered_is_not_ended")]
    fn history_replacement_ends_the_outgoing_conversation_and_close_keeps_the_new_one(
        keep: usize,
        expected: Option<ConversationEnd>,
    ) {
        smol::block_on(async {
            let (ended_tx, ended_rx) = flume::unbounded();
            let messages = vec![Message::user("first".into()), Message::user("draft".into())];
            let mut seed = HistorySnapshot::new(messages.clone());
            seed.conversation = Some(ConversationState {
                sent: expected.map(|_| messages.len()),
                ..ConversationState::fresh(None)
            });
            let (actor, runner) = AgentActorHandle::spawn(
                AgentId::generate(),
                messages,
                Some(Arc::new(ArcSwap::from_pointee(seed))),
                Box::new(IdleBackend),
            );
            let settings = crate::RunSettings {
                provider: Arc::new(EndRecorder(ended_tx)),
                ..policy(false)
            };
            actor
                .initialize_config(EffectiveAgentConfig::new(settings, AgentMode::Build))
                .unwrap();
            replace_history(&actor, keep, published()).await.unwrap();
            actor.close();
            runner.await;
            drop(actor);
            // Once the actor is gone only a detached end call still holds the
            // provider, and with it the sender.
            let mut reasons = Vec::new();
            while let Ok((_, reason)) = ended_rx.recv_async().await {
                reasons.push(reason);
            }
            assert_eq!(reasons, Vec::from_iter(expected));
        });
    }
}
