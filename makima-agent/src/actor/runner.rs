//! The actor's scheduler loop: drains the FIFO queue, executes work through
//! the backend, and wakes on pushes and lifecycle changes.

use makima_domain::LockExt;
use std::mem;
use std::sync::Arc;

use futures_lite::future::{self};
use makima_providers::TokenUsage;
use tracing::{debug, info, warn};

use super::queue::{ActorQueue, InterruptQueue};
use super::types::{ActorStatus, BackendResult, ControlWork, TurnContext, WorkKind};
use super::{
    ActiveCancel, ActorHistory, ActorInner, ActorWork, CompactionStatus, ProcessingWork,
    TurnAdmission, cancelled_outcome, settle_and_finalize_turn,
};
use crate::agent::compaction::{CompactionOutcome, CompactionReport};
use crate::types::{ActorWorkIdentity, TurnCancellationReason, TurnOutcome};
use crate::{ActorBackend, ActorLifecycle, EventSender, History, InterruptSource};
use makima_storage::id::MakimaId;

#[cfg(test)]
fn take_after_pop_hook(inner: &ActorInner) -> Option<(flume::Sender<()>, flume::Receiver<()>)> {
    inner.after_pop.lock_unpoisoned().take()
}

const UNEXPECTED_COMPACT_RESULT: &str = "compaction backend returned no compaction result";

/// One popped standalone compaction.
struct StandaloneCompact<'a> {
    operation_id: u64,
    run_id: u64,
    journal_id: MakimaId,
    instructions: Option<&'a str>,
    generation: u64,
    policy: Option<Arc<super::EffectiveAgentConfig>>,
    work: ActorWorkIdentity,
}

enum Step {
    /// Queue drained; wait for the next wake.
    Waiting,
    /// Lifecycle went terminal; exit the loop.
    Exit,
}

/// A shared wake flag the handle raises on close/shutdown so a runner
/// blocked on the queue's notify channel breaks out and exits.
pub(super) struct WakeFlag {
    flag: std::sync::atomic::AtomicBool,
    event: event_listener::Event,
}

impl WakeFlag {
    pub(super) fn new() -> Self {
        Self {
            flag: std::sync::atomic::AtomicBool::new(false),
            event: event_listener::Event::new(),
        }
    }

    async fn wait(&self) {
        loop {
            if self.flag.swap(false, std::sync::atomic::Ordering::AcqRel) {
                return;
            }
            let listener = self.event.listen();
            if self.flag.swap(false, std::sync::atomic::Ordering::AcqRel) {
                return;
            }
            listener.await;
        }
    }

    #[cfg(test)]
    pub(super) fn consume(&self) {
        self.flag.store(false, std::sync::atomic::Ordering::Release);
    }

    pub(super) fn wake(&self) {
        self.flag.store(true, std::sync::atomic::Ordering::Release);
        self.event.notify(usize::MAX);
    }
}

pub(super) struct Runner {
    inner: Arc<ActorInner>,
    history: History,
    backend: Box<dyn ActorBackend>,
    queue: Arc<ActorQueue>,
    notify: flume::Receiver<()>,
    wake: Arc<WakeFlag>,
}

impl Runner {
    pub(super) fn new(
        inner: Arc<ActorInner>,
        history: History,
        backend: Box<dyn ActorBackend>,
        wake: Arc<WakeFlag>,
    ) -> Self {
        let queue = Arc::clone(&inner.queue);
        let notify = queue.take_notify_rx();
        Self {
            inner,
            history,
            backend,
            queue,
            notify,
            wake,
        }
    }

    pub(super) async fn run(mut self) {
        loop {
            match self.step().await {
                Step::Waiting => {}
                Step::Exit => {
                    info!(agent_id = %self.inner.agent_id, "actor runner exited");
                    return;
                }
            }
        }
    }

    /// Drains every queued item, then waits for a wake (a push or a
    /// lifecycle change).
    async fn step(&mut self) -> Step {
        loop {
            let popped = {
                let mut state = self.inner.state.lock_unpoisoned();
                super::delivery::schedule(&self.inner, &mut state);
                let guarded = state.idle.is_some();
                let work = if self.inner.terminal_checkpoint.is_some()
                    && state.pending_terminal_publications != 0
                {
                    None
                } else {
                    state.pop_work(&self.queue)
                };
                if guarded && state.idle.is_none() {
                    self.inner.policy_changed.notify(usize::MAX);
                }
                if let Some(work) = &work {
                    state.idle_pending = true;
                    state.runner_busy = true;
                    state.retire_superseded_precancels(work);
                }
                state.processing = work.as_ref().map(|work| {
                    let mut processing = ProcessingWork::new(work);
                    if let Some(inbox) = processing
                        .turn_id
                        .and_then(|turn_id| state.instructions.get(&turn_id))
                    {
                        processing
                            .correlations
                            .extend(inbox.correlations.iter().cloned());
                    }
                    processing
                });
                work.map(|work| (work, state.cancellation_generation))
            };
            let Some((work, cancellation_generation)) = popped else {
                break;
            };
            // Controls and compacts retire no turn, so they record their
            // settlement here once they finish; turns record theirs on retire.
            let settles = work.identity();
            #[cfg(test)]
            if let Some((popped, release)) = take_after_pop_hook(&self.inner) {
                let _ = popped.send(());
                let _ = release.recv_async().await;
            }
            let completion = self.process(work, cancellation_generation).await;
            #[cfg(test)]
            {
                let hook = self.inner.after_work_execution.lock().unwrap().take();
                if let Some((executed, release)) = hook {
                    let _ = executed.send(());
                    let _ = release.recv_async().await;
                }
            }
            let mut state = self.inner.state.lock_unpoisoned();
            state.processing = None;
            if let Some(identity) = settles {
                state.settled = Some(identity);
            }
            state.finish_close(&self.inner);
            state.publish_idle(&self.inner);
            drop(state);
            if let Some(completion) = completion {
                completion.deliver();
            }
        }
        debug!(agent_id = %self.inner.agent_id, "actor queue drained");
        let can_exit = {
            let mut state = self.inner.state.lock_unpoisoned();
            state.runner_busy = false;
            #[cfg(any(test, feature = "test-util"))]
            {
                let probe = super::ActorRuntimeProbe {
                    operations: state.operations.len(),
                    queued: if state.input_held {
                        self.queue.unheld_len()
                    } else {
                        self.queue.len()
                    },
                    deliveries: if state.input_held {
                        0
                    } else {
                        state.deliveries.len()
                    },
                    pending_publications: state.pending_publications,
                    retained_results: state.retained_order.len(),
                    processing: state.processing.is_some()
                        || state.active.is_some()
                        || state.preparing.is_some(),
                };
                for observer in self.inner.runtime_probes.lock_unpoisoned().drain(..) {
                    let _ = observer.send(probe.clone());
                }
            }
            state.lifecycle != ActorLifecycle::Open && state.pending_publications == 0
        };
        self.inner.drained.notify(usize::MAX);
        if can_exit {
            return Step::Exit;
        }

        future::or(
            async {
                let _ = self.notify.recv_async().await;
            },
            async { self.wake.wait().await },
        )
        .await;

        let state = self.inner.state.lock_unpoisoned();
        if state.lifecycle != ActorLifecycle::Open && state.pending_publications == 0 {
            Step::Exit
        } else {
            Step::Waiting
        }
    }

    async fn process(
        &mut self,
        work: ActorWork,
        cancellation_generation: u64,
    ) -> Option<super::history_edit::HistoryEditCompletion> {
        self.history.synchronize_prepared_mirror();
        match work {
            ActorWork::Turn(admission) => self.run_turn(*admission, cancellation_generation).await,
            ActorWork::Control(control) => self.run_control(control).await,
            ActorWork::HistoryEdit(edit) => {
                let actor = super::AgentActorHandle {
                    inner: Arc::clone(&self.inner),
                    wake: Arc::clone(&self.wake),
                };
                return Some(edit.execute(&actor, &mut self.history).await);
            }
            ActorWork::Compact {
                operation_id,
                run_id,
                instructions,
                generation,
                policy,
                work,
                journal_id,
            } => {
                self.history
                    .compact_settlements()
                    .lock_unpoisoned()
                    .push((journal_id, generation));
                let rolled_back = self
                    .run_compact(StandaloneCompact {
                        operation_id,
                        run_id,
                        journal_id,
                        instructions: instructions.as_deref(),
                        generation,
                        policy,
                        work,
                    })
                    .await;
                if rolled_back {
                    self.inner
                        .requeue_rolled_back_compact(journal_id, instructions);
                }
                self.settle_unfinished_compacts();
            }
        }
        None
    }

    /// Settles compact requests whose compaction did not complete; a
    /// completed one was settled with the compacted history.
    fn settle_unfinished_compacts(&self) {
        let unfinished = mem::take(&mut *self.history.compact_settlements().lock_unpoisoned());
        self.inner
            .settle_compacts(unfinished.into_iter().map(|(id, _)| id));
    }

    /// Runs one admitted turn. Strictly serial: the runner never starts the
    /// next turn until this one settles, so only one active cancellation
    /// wiring exists at a time.
    async fn run_turn(&mut self, mut admission: TurnAdmission, popped_generation: u64) {
        let turn_id = admission.turn_id;
        let agent_id = self.inner.agent_id;
        let correlation = admission.correlation.clone();
        let (active, plain, reasoned) = ActiveCancel::new(Some(correlation.clone()));
        {
            let mut state = self.inner.state.lock_unpoisoned();
            if state
                .delivery_runs
                .get(&turn_id)
                .is_some_and(|batch| batch.iter().all(|id| !state.deliveries.contains_key(id)))
            {
                state.delivery_runs.remove(&turn_id);
                drop(state);
                self.settle_turn(
                    &admission,
                    Some(cancelled_outcome(
                        agent_id,
                        turn_id,
                        TurnCancellationReason::Withdrawn,
                    )),
                    false,
                );
                return;
            }
            // A reusable cancellation cut may have landed after this work was
            // popped but before active installation. It owns that popped work.
            if state.cancellation_generation != popped_generation {
                drop(state);
                let outcome = cancelled_outcome(agent_id, turn_id, TurnCancellationReason::User);
                self.settle_turn(&admission, Some(outcome), true);
                return;
            }
            // A concurrent close may have terminalized the actor; do not
            // start a run into it.
            if state.lifecycle != ActorLifecycle::Open {
                let outcome = Some(cancelled_outcome(
                    agent_id,
                    turn_id,
                    match state.lifecycle {
                        ActorLifecycle::Closed => TurnCancellationReason::Closed,
                        ActorLifecycle::Shutdown => TurnCancellationReason::Shutdown,
                        ActorLifecycle::Open => unreachable!(),
                    },
                ));
                drop(state);
                self.settle_turn(&admission, outcome, true);
                return;
            }
            if let Some(reason) = state
                .processing
                .as_ref()
                .and_then(|processing| processing.cancellation_reason)
            {
                drop(state);
                let outcome = Some(cancelled_outcome(agent_id, turn_id, reason));
                self.settle_turn(&admission, outcome, true);
                return;
            }
            state.active = Some(active);
            state.status = ActorStatus::Running(turn_id);
            state.turn_base = Some(self.inner.history.load_full());
        }

        // A cancellation that landed between admission and this check (from a
        // racing cancel_all) is a setup cancellation: synthesize one Cancelled
        // outcome and deliver it once.
        if plain.is_cancelled() {
            let reason = reasoned.reason().unwrap_or(TurnCancellationReason::User);
            let outcome = cancelled_outcome(agent_id, turn_id, reason);
            self.settle_turn(&admission, Some(outcome), true);
            return;
        }

        let (managed_guard, managed_turn) = match &self.inner.managed_admission {
            Some(managed) => match crate::manager::enter_managed_turn(
                &managed.manager,
                managed.agent_id,
                turn_id,
                &reasoned,
            )
            .await
            {
                Ok((guard, mut current)) => {
                    current.policy = admission
                        .policy
                        .as_ref()
                        .map(|config| Arc::new(config.settings.clone()));
                    current.context = admission
                        .policy
                        .as_ref()
                        .map(|config| config.context.clone());
                    current.mode = admission.policy.as_ref().map(|config| config.mode.clone());
                    current.mode_def = admission
                        .policy
                        .as_ref()
                        .and_then(|config| config.mode_def.clone());
                    current.compaction = admission
                        .policy
                        .as_ref()
                        .and_then(|config| config.compaction.clone());
                    (Some(guard), Some(current))
                }
                Err(reason) => {
                    let outcome = cancelled_outcome(agent_id, turn_id, reason);
                    self.settle_turn(&admission, Some(outcome), true);
                    return;
                }
            },
            None => (None, None),
        };
        {
            let mut state = self.inner.state.lock_unpoisoned();
            if state.lifecycle != ActorLifecycle::Open || plain.is_cancelled() {
                drop(state);
                let reason = reasoned.reason().unwrap_or(TurnCancellationReason::Closed);
                self.settle_turn(
                    &admission,
                    Some(cancelled_outcome(agent_id, turn_id, reason)),
                    true,
                );
                return;
            }

            if state
                .delivery_runs
                .get(&turn_id)
                .is_some_and(|batch| batch.iter().all(|id| !state.deliveries.contains_key(id)))
            {
                state.delivery_runs.remove(&turn_id);
                drop(state);
                self.settle_turn(
                    &admission,
                    Some(cancelled_outcome(
                        agent_id,
                        turn_id,
                        TurnCancellationReason::Withdrawn,
                    )),
                    false,
                );
                return;
            }
            admission.ticket.mark_started();
            state.emit(super::ActorEvent::Start {
                agent_id,
                turn_id,
                provenance: admission.ticket.provenance().clone(),
                config: admission.policy.as_ref().map(|config| super::ConfigCommit {
                    identity: Arc::clone(&self.inner.identity),
                    generation: admission.generation,
                    config: Arc::clone(config),
                }),
            });
        }
        let settlements = self.history.compact_settlements();
        let backend = self.backend.run_turn(
            ActorHistory::new(&mut self.history),
            TurnContext {
                agent_id,
                turn_id: Some(turn_id),
                work: admission.work,
                output: admission.ticket.output(),
                provenance: admission.ticket.provenance().clone(),
                cancel: plain.clone(),
                cancel_reason: reasoned.clone(),
                generation: admission.generation,
                policy: admission.policy.clone(),
                interrupt: Some(Arc::new(InterruptQueue::new(
                    Arc::clone(&self.inner),
                    popped_generation,
                    admission.generation,
                    Arc::clone(&settlements),
                    plain.clone(),
                )) as Arc<dyn InterruptSource>),
                inbox: Some(super::inbox::ActorTurnInbox::source(
                    &self.inner,
                    turn_id,
                    managed_turn.clone(),
                )),
                managed_turn: managed_turn.clone(),
                admission: admission.admission.clone(),
                compactions: Some(super::CompactionSettler {
                    inner: Arc::clone(&self.inner),
                    settlements,
                }),
                measurement: *self.inner.measurement.lock_unpoisoned(),
                request_inputs: None,
            },
            admission.input.take().expect("turn input taken once"),
            WorkKind::Turn,
        );
        let result = match (managed_guard, managed_turn) {
            (Some(guard), Some(current)) => {
                crate::manager::manage_execution(backend, guard, current.lease.inner, reasoned)
                    .await
            }
            (None, None) => backend.await,
            _ => unreachable!("managed guard and context are created together"),
        };
        self.settle_unfinished_compacts();
        let history_ready = matches!(&result, BackendResult::EnteredRun(_));
        let outcome = match result {
            BackendResult::EnteredRun(outcome) => outcome,
            // A setup failure never entered a run: synthesize one Failed
            // outcome and attempt its single delivery.
            BackendResult::SetupFailed(failure) => TurnOutcome::failed(
                agent_id,
                turn_id,
                TokenUsage::default(),
                0,
                failure.unwrap_or_else(|| crate::types::TurnFailure {
                    kind: crate::types::TurnFailureKind::Internal,
                    diagnostic: "actor setup failed".to_string(),
                    user_message: "The agent could not start this turn.".to_string(),
                    retryable: true,
                }),
            ),
            other => {
                warn!(%turn_id, ?other, "turn backend returned non-turn result");
                self.settle_turn(&admission, None, false);
                return;
            }
        };
        settle_and_finalize_turn(&self.inner, &admission, outcome, true, history_ready);
        self.wake.wake();
    }

    /// Runs a standalone control. Never carries a [`crate::TurnId`] and never
    /// produces a [`TurnOutcome`].
    async fn run_control(&mut self, control: ControlWork) {
        let correlation = control.correlation.clone();
        let (active, plain, reasoned) = ActiveCancel::new(Some(correlation.clone()));
        let policy = {
            let mut state = self.inner.state.lock_unpoisoned();
            if state.lifecycle != ActorLifecycle::Open
                || self.inner.validate_effect_admission().is_err()
                || state
                    .processing
                    .as_ref()
                    .is_some_and(|processing| processing.cancellation_reason.is_some())
            {
                return;
            }
            state.active = Some(active);
            state.policy.clone()
        };
        if plain.is_cancelled() {
            let mut state = self.inner.state.lock_unpoisoned();
            state.active = None;
            return;
        }
        let result = self
            .backend
            .run_control(
                ActorHistory::new(&mut self.history),
                TurnContext {
                    agent_id: self.inner.agent_id,
                    turn_id: None,
                    work: control.work,
                    output: super::TurnOutput::default(),
                    provenance: super::TurnProvenance::default(),
                    cancel: plain,
                    cancel_reason: reasoned,
                    generation: 0,
                    policy,
                    interrupt: None,
                    inbox: None,
                    managed_turn: None,
                    admission: None,
                    compactions: None,
                    measurement: None,
                    request_inputs: None,
                },
                &control,
            )
            .await;
        self.inner.state.lock_unpoisoned().active = None;
        match result {
            BackendResult::ControlDone => {}
            BackendResult::ControlFailed => {
                warn!(control = %control.name, "control failed");
            }
            other => warn!(control = %control.name, ?other, "control returned unexpected result"),
        }
    }

    /// Runs a standalone compaction and settles it; returns whether its
    /// replacement was committed and then rolled back.
    async fn run_compact(&mut self, compact: StandaloneCompact<'_>) -> bool {
        let StandaloneCompact {
            operation_id,
            run_id,
            journal_id,
            instructions,
            generation,
            policy,
            work,
        } = compact;
        let cancelled = || CompactionReport::unrun(CompactionOutcome::Cancelled);
        let reported = self
            .inner
            .context_event_sender
            .as_ref()
            .map(|events| events.for_work(work));
        let (active, plain, reasoned) = ActiveCancel::new(Some(super::run_correlation(run_id)));
        let stopped = {
            let mut state = self.inner.state.lock_unpoisoned();
            let reason = state
                .processing
                .as_ref()
                .and_then(|processing| processing.cancellation_reason);
            let stopped = state.lifecycle != ActorLifecycle::Open
                || self.inner.validate_effect_admission().is_err()
                || reason.is_some();
            if !stopped {
                state.active = Some(active);
                state.status = ActorStatus::Compacting(operation_id);
            }
            stopped.then_some(state.suspended && reason == Some(TurnCancellationReason::Shutdown))
        };
        if let Some(interrupted) = stopped {
            return self
                .settle_standalone(journal_id, cancelled(), reported.as_ref(), interrupted)
                .await;
        }
        let lease = match &self.inner.managed_admission {
            Some(managed) if !plain.is_cancelled() => crate::manager::enter_managed_compaction(
                &managed.manager,
                managed.agent_id,
                operation_id,
                &reasoned,
            )
            .await
            .ok(),
            _ => None,
        };
        if plain.is_cancelled() || (self.inner.managed_admission.is_some() && lease.is_none()) {
            let interrupted = self.suspension_stopped();
            return self
                .settle_standalone(journal_id, cancelled(), reported.as_ref(), interrupted)
                .await;
        }
        if let Some(handle) = self
            .inner
            .state
            .lock_unpoisoned()
            .compactions
            .get(&journal_id)
        {
            handle.mark_started();
        }
        let managed_turn = lease.as_ref().map(|(_, current)| current.clone());
        let request_inputs = plain
            .race(super::assemble_request_inputs(
                &self.inner,
                managed_turn.clone(),
                policy.clone(),
            ))
            .await
            .ok()
            .and_then(Result::ok);
        let backend = self.backend.run_compact(
            ActorHistory::new(&mut self.history),
            TurnContext {
                agent_id: self.inner.agent_id,
                turn_id: None,
                work,
                output: super::TurnOutput::default(),
                provenance: super::TurnProvenance::default(),
                cancel: plain.clone(),
                cancel_reason: reasoned.clone(),
                generation,
                policy,
                interrupt: None,
                inbox: None,
                managed_turn,
                admission: None,
                compactions: None,
                measurement: None,
                request_inputs,
            },
            instructions,
        );
        let result = match lease {
            Some((guard, current)) => {
                crate::manager::manage_execution(
                    backend,
                    guard,
                    current.lease.inner,
                    reasoned.clone(),
                )
                .await
            }
            None => backend.await,
        };
        let (mut report, events) = match result {
            // The backend's own stream carries the compaction under this
            // operation's identity, not one it inherited from its creator.
            BackendResult::Compacted(report, events) => (
                report,
                events.map(|events| events.for_work(work)).or(reported),
            ),
            other => {
                warn!(?other, "compact returned unexpected result");
                (
                    CompactionReport::unrun(CompactionOutcome::failed(UNEXPECTED_COMPACT_RESULT)),
                    reported,
                )
            }
        };
        if plain.is_cancelled() && !matches!(report.outcome, CompactionOutcome::Completed { .. }) {
            report.outcome = CompactionOutcome::Cancelled;
        }
        let interrupted =
            matches!(report.outcome, CompactionOutcome::Cancelled) && self.suspension_stopped();
        self.settle_standalone(journal_id, report, events.as_ref(), interrupted)
            .await
    }

    /// Whether suspension stopped the work being processed: its cut records
    /// `Shutdown` as the reason unless a cancel recorded its own first.
    fn suspension_stopped(&self) -> bool {
        let state = self.inner.state.lock_unpoisoned();
        state.suspended
            && state
                .processing
                .as_ref()
                .and_then(|processing| processing.cancellation_reason)
                == Some(TurnCancellationReason::Shutdown)
    }

    /// Settles a standalone compaction. A request its replacement did not
    /// already settle is on disk as settled before the result is reported,
    /// so a caller that saw it never sees the request run again after a
    /// crash; one {interrupted} by suspension stays queued for after
    /// restart. Returns whether the replacement was committed, settling the
    /// request with it, and then rolled back by that suspension, so the
    /// request has to be queued again.
    async fn settle_standalone(
        &mut self,
        journal_id: MakimaId,
        mut report: CompactionReport,
        events: Option<&EventSender>,
        interrupted: bool,
    ) -> bool {
        let completed = matches!(report.outcome, CompactionOutcome::Completed { .. });
        let pending = super::persist_compact_settlement(
            &self.inner,
            &self.history.compact_settlements(),
            journal_id,
            &mut report,
            interrupted,
        )
        .await;
        let mut state = self.inner.state.lock_unpoisoned();
        state.settle_runner();
        if report.outcome.status() == CompactionStatus::Failed {
            state.hold_queued_input(&self.inner, None);
        }
        state.settle_compaction(&self.inner, Some(journal_id), report, events, None);
        !completed && !pending && interrupted
    }

    /// Clears the active-turn slot together with retaining the turn's outcome,
    /// then delivers it at most once and wakes the next runner step. Always
    /// clears state even when no outcome exists, so a misbehaving backend
    /// cannot strand the actor in a running state.
    fn settle_turn(
        &mut self,
        admission: &TurnAdmission,
        outcome: Option<TurnOutcome>,
        deliver: bool,
    ) {
        match outcome {
            Some(outcome) => {
                settle_and_finalize_turn(&self.inner, admission, outcome, deliver, false)
            }
            None => settle_and_finalize_turn(
                &self.inner,
                admission,
                crate::TurnOutcome::failed(
                    self.inner.agent_id,
                    admission.turn_id,
                    TokenUsage::default(),
                    0,
                    crate::types::TurnFailure {
                        kind: crate::types::TurnFailureKind::Internal,
                        diagnostic: "turn backend returned non-turn result".into(),
                        user_message: "The agent could not finish this turn.".into(),
                        retryable: true,
                    },
                ),
                deliver,
                false,
            ),
        }
        self.wake.wake();
    }
}
