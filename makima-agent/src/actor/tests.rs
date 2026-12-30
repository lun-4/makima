//! Deterministic actor-core tests. No sleeps: every test drives the actor
//! through a scripted backend and waits on exact outcome tickets, which
//! resolve the moment the actor retains the outcome.

#[path = "config_tests.rs"]
mod config_tests;
#[path = "follow_up_tests.rs"]
mod follow_up_tests;
#[path = "removal_tests.rs"]
mod removal_tests;

use crate::SubmitWhen;
use crate::test_util::HANG_GUARD;
use makima_domain::ModelId;
use makima_providers::PreparedProvider;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use makima_domain::id::SessionRef;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    ContentBlock, ImageMediaType, ImageSource, Invocation, Message, Model, ModelSettings,
    ProviderEvent, RequestDelivery, Role, StreamResponse, TokenUsage,
};
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::session_state::{
    MAX_INLINE_TURN_RESULT_BYTES, MAX_STORED_TURN_RESULTS, StateChange, StoredScopeState,
    StoredTurnOrigin, StoredTurnProvenance,
};
use serde_json::Value;
use test_case::test_case;

fn test_image() -> ImageSource {
    ImageSource::new(ImageMediaType::Png, Arc::from("dGVzdA=="))
}

use super::queue::QueueProjection;
use super::types::{ActorLifecycle, ActorStatus, BackendResult, TurnContext, WorkKind};
use super::{
    ActorBackend, ActorError, ActorEvent, ActorWork, AgentActorHandle, ChildDelivery,
    CompactionStatus, DeliveryStatus, TurnOrigin, TurnProvenance, run_correlation,
};
use crate::actor::ActorCheckpoint;
use crate::agent::compaction::{CompactionOutcome, CompactionReport};
use crate::journal::{JournalCheckpoint, JournalError, SessionJournal};
use crate::test_util::poll_until;
use crate::tools::DescriptionContext;
use crate::tools::{
    ExecFuture, HeaderFuture, HeaderResult, ParseError, Tool, ToolAudience, ToolInvocation,
    ToolSource,
};
use crate::types::{
    AgentId, DoneReason, Envelope, EventSender, RetryInfo, TurnCancellationReason, TurnFailure,
    TurnFailureKind, TurnId, TurnOutcome,
};
use crate::{AgentEvent, AgentInput, AgentManagerHandle, AgentMode, RunLedger, SharedMessages};
use std::borrow::Cow;
const CONDITION_TIMEOUT: &str = "condition never became true";
const BILLED_RESPONSE: &str = "billed response";
const COMPACTED: &str = "compacted summary";
const COMPACT_FAILURE: &str = "scripted compaction failure";
const BILLED_COMPACTION_COST: f64 = 0.25;
const COMPACTED_CONTEXT: u32 = 42;
const COMPACT_USAGE: TokenUsage = TokenUsage {
    input: 11,
    output: 5,
    cache_read: 0,
    cache_creation: 0,
};
const SETUP_ERROR: &str = "configuration unavailable";
const BILLED_COST: f64 = 0.007;
const BILLED_LIST_COST: f64 = 0.009;

struct PolicyTestProvider;

impl Provider for PolicyTestProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, makima_providers::AgentError>> {
        Box::pin(async { unreachable!() })
    }
}

fn fast_change(fast: bool) -> super::ConfigChange {
    super::ConfigChange::Patch(super::ConfigPatch {
        fast: Some(fast),
        ..Default::default()
    })
}

pub(super) fn policy(fast: bool) -> crate::RunSettings {
    let mut model = Model::from_id(ModelId::new("anthropic", "claude-sonnet-4-20250514"));
    model.fast_support = Some(makima_providers::model::FastSupport::Supported);
    crate::RunSettings {
        provider: Arc::new(PolicyTestProvider),
        model,
        fast,
        workflow: false,
        thinking: Default::default(),
    }
}

/// Shared observations the scripted backend records for the test to assert.
#[derive(Default)]
struct ScriptedState {
    runs: Mutex<Vec<(WorkKind, String)>>,
    folds: Mutex<Vec<String>>,
    compacts: AtomicU32,
    compact_fails: std::sync::atomic::AtomicBool,
    compact_replaces: std::sync::atomic::AtomicBool,
    compact_rolls_back: std::sync::atomic::AtomicBool,
    /// `Some(replaces)` makes a turn extract a queued compact after its gate
    /// and, when `replaces`, compact the history for it.
    interrupt_compaction: Mutex<Option<bool>>,
    /// The extracted compact waits for its own cancellation instead of
    /// compacting, and reports it was extracted.
    interrupt_awaits_cancel: Mutex<Option<flume::Sender<()>>>,
    compact_policies: Mutex<Vec<(Option<bool>, u64)>>,
    compact_modes: Mutex<Vec<Option<AgentMode>>>,
    entered: AtomicU32,
    policies: Mutex<Vec<(String, Option<bool>, u64)>>,
    modes: Mutex<Vec<(String, Option<AgentMode>)>>,
    admissions: Mutex<Vec<(String, Option<String>, bool)>>,
}

/// A report whose strategy rewrote the history, whether or not it got
/// installed.
fn rewritten(outcome: CompactionOutcome) -> CompactionReport {
    CompactionReport {
        messages: Some(Arc::new(vec![Message::user(COMPACTED.into())])),
        ..CompactionReport::unrun(outcome)
    }
}

/// Scripted backend with an optional gate and a scripted outcome sequence.
/// `run_turn` always polls the interrupt source exactly once (before the
/// gate), which makes the root-fold and interrupt-extraction tests
/// deterministic.
pub(super) struct ScriptedBackend {
    state: Arc<ScriptedState>,
    gate: Option<Arc<Gate>>,
    /// Holds a turn before it does anything, journal writes included.
    entry_gate: Option<Arc<Gate>>,
    compact_entry_gate: Option<Arc<Gate>>,
    compact_gate: Option<Arc<Gate>>,
    outcomes: Mutex<Vec<BackendResult>>,
    preparation: Option<super::AdmissionPreparation>,
    readiness: Option<super::PreparedReadiness>,
    terminal_checkpoint: Option<super::TerminalCheckpoint>,
    persist_turn_results: bool,
    hold_input: bool,
    /// Takes the turn's initial submission as `Agent::run` does when it
    /// takes the turn's input.
    takes_input: bool,
}

struct Gate {
    opened: std::sync::atomic::AtomicBool,
    event: event_listener::Event,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            opened: std::sync::atomic::AtomicBool::new(false),
            event: event_listener::Event::new(),
        })
    }

    async fn wait(&self) {
        loop {
            if self.opened.load(Ordering::Acquire) {
                return;
            }
            let listener = self.event.listen();
            if self.opened.load(Ordering::Acquire) {
                return;
            }
            listener.await;
        }
    }

    fn open(&self) {
        self.opened.store(true, Ordering::Release);
        self.event.notify(usize::MAX);
    }
}

impl ScriptedBackend {
    pub(super) fn new() -> Self {
        Self {
            state: Arc::new(ScriptedState::default()),
            gate: None,
            entry_gate: None,
            compact_entry_gate: None,
            compact_gate: None,
            outcomes: Mutex::new(Vec::new()),
            preparation: None,
            readiness: None,
            terminal_checkpoint: None,
            persist_turn_results: true,
            hold_input: false,
            takes_input: false,
        }
    }

    fn gated(gate: Arc<Gate>) -> Self {
        Self {
            gate: Some(gate),
            ..Self::new()
        }
    }

    fn failing_setup() -> Self {
        let backend = Self::new();
        *backend.outcomes.lock().unwrap() = vec![BackendResult::SetupFailed(None)];
        backend
    }

    fn completed(context: &TurnContext, usage: TokenUsage) -> BackendResult {
        BackendResult::EnteredRun(TurnOutcome::completed(
            context.agent_id,
            context.turn_id.unwrap(),
            usage,
            1,
            DoneReason::EndTurn,
        ))
    }
}

#[test]
fn history_batch_waits_for_prepared_publication() {
    smol::block_on(async {
        const TEXT: &str = "boundary input";
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let history = crate::HistorySnapshot::new(Vec::new());
        let mut history =
            crate::History::restored_snapshot(history).with_journal(agent, Arc::clone(&journal));
        let mut prepared = journal
            .prepare(crate::journal::JournalCommit {
                changes: vec![crate::journal::JournalChange {
                    agent: Some(agent),
                    generation: 0,
                    change: StateChange::Admitted {
                        turn: TurnId::generate(),
                        origin: StoredTurnOrigin::User,
                    },
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        let mut facade = super::ActorHistory::new(&mut history);
        let mut batch = Box::pin(facade.input_batch());
        assert!(futures_lite::future::poll_once(&mut batch).await.is_none());
        prepared.install().unwrap();
        assert!(futures_lite::future::poll_once(&mut batch).await.is_none());
        drop(prepared);
        let mut batch = batch.await;
        batch.push(Message::user(TEXT.into()));
        drop(batch);
        assert_eq!(facade.len(), 1);
        let snapshot = journal.snapshot();
        assert_eq!(snapshot.histories[&agent].messages.len(), 1);
        assert!(matches!(
            snapshot.state.iter().next_back().unwrap().change,
            StateChange::Admitted { .. }
        ));
    });
}

#[test_case::test_case(false; "abort_keeps_old_state_before_boundary")]
#[test_case::test_case(true; "install_orders_new_state_before_boundary")]
fn prepared_config_allows_observations_but_fences_user_boundaries(install: bool) {
    smol::block_on(async {
        const INITIAL: &str = "before config";
        const STREAMED: &str = "streamed while publishing";
        const NEXT: &str = "after config";
        const SLOT: &str = "test/config-state";
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let mut history = crate::History::new(Vec::new()).with_journal(agent, Arc::clone(&journal));
        let mut facade = super::ActorHistory::new(&mut history);
        facade.push(Message::user(INITIAL.into())).await.unwrap();
        let captured = facade.snapshot().clone();
        let mut token = journal
            .prepare(crate::journal::JournalCommit {
                changes: vec![crate::journal::JournalChange {
                    agent: Some(agent),
                    generation: 1,
                    change: StateChange::Plugin {
                        key: SLOT.into(),
                        version: 1,
                        value: Some(Value::Bool(true)),
                    },
                }],
                histories: [(agent, captured)].into(),
                ..Default::default()
            })
            .await
            .unwrap();
        facade
            .push_observation(Message::observation(STREAMED.into()))
            .unwrap();
        assert_eq!(facade.len(), 2);
        let mut push = Box::pin(facade.push(Message::user(NEXT.into())));
        assert!(futures_lite::future::poll_once(&mut push).await.is_none());
        if install {
            token.install().unwrap();
        }
        assert!(futures_lite::future::poll_once(&mut push).await.is_none());
        drop(token);
        push.await.unwrap();
        let snapshot = journal.snapshot();
        assert_eq!(snapshot.histories[&agent].messages.len(), 3);
        assert_eq!(
            snapshot.histories[&agent].messages[1].first_text_content(),
            Some(STREAMED)
        );
        assert_eq!(
            snapshot
                .fold()
                .unwrap()
                .scopes
                .get(&Some(agent))
                .is_some_and(|scope| scope.plugins.contains_key(SLOT)),
            install
        );
    });
}

#[test_case::test_case(false; "close_before_claim")]
#[test_case::test_case(true; "close_after_claim")]
fn unmanaged_actor_publication_registration_observes_close(claimed: bool) {
    smol::block_on(async {
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            None,
        );
        let publication = CheckpointPublication::default();
        let registrations = actor.register_publication(&publication).unwrap();
        if claimed {
            assert!(publication.try_publish());
        }
        actor.close();
        assert_eq!(publication.is_cancelled(), !claimed);
        assert!(actor.register_publication(&publication).is_err());
        drop(registrations);
        assert_eq!(publication.is_cancelled(), !claimed);
        task.await;
    });
}

#[test]
fn config_publication_pins_committed_policy_and_resumes_unresolved_operation() {
    smol::block_on(async {
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            Some(Arc::new(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))),
            None,
        );
        let pending = actor.reserve_prepared_operation(None).unwrap();
        let committed = actor.effective_config().unwrap();
        let guard = actor.reserve_config_publication().unwrap();
        assert!(Arc::ptr_eq(&committed, &actor.effective_config().unwrap()));
        pending
            .resolve(Some(super::ConfigChange::ToggleWorkflow))
            .unwrap();
        let mut ready = Box::pin(pending.wait_ready());
        assert!(
            futures_lite::future::poll_once(ready.as_mut())
                .await
                .is_none()
        );
        assert!(!actor.effective_config().unwrap().workflow);
        drop(guard);
        futures_lite::future::or(async { ready.await.unwrap() }, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{CONDITION_TIMEOUT}");
        })
        .await;
        let commit = pending.commit().unwrap();
        assert!(commit.config.config.workflow);
        assert!(
            actor
                .inner
                .state
                .lock()
                .unwrap()
                .config_publication
                .is_none()
        );
        actor.shutdown();
        task.await;
    });
}

#[test_case::test_case(false; "initial_install")]
#[test_case::test_case(true; "fresh_spawn")]
fn builtin_initial_config_has_resolved_mode_definition(spawn: bool) {
    smol::block_on(async {
        let config = super::EffectiveAgentConfig::new(policy(false), AgentMode::Build);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            spawn.then(|| Arc::new(config.clone())),
            None,
        );
        if !spawn {
            actor.initialize_config(config).unwrap();
        }
        let config = actor.effective_config().unwrap();
        assert_eq!(
            config.mode_def,
            Some(crate::ModeDef::default_for(crate::ModeId::Build))
        );
        assert!(
            crate::session::checkpoint::stored_agent_config(&config, Default::default()).is_ok()
        );
        actor.shutdown();
        task.await;
    });
}

#[test_case::test_case(false; "exact_admission")]
#[test_case::test_case(true; "batchable_submission")]
fn work_admission_rejects_before_mutation_and_queued_turns_share_capacity(submit: bool) {
    smol::block_on(async {
        const CORRELATION: &str = "reserved work";
        let ledger = crate::manager::WorkLedger::new(crate::AgentLimits {
            max_active_agents: 1,
            ..Default::default()
        });
        let other = ledger.register(AgentId::generate(), None, 0, true);
        let held = other.try_reserve().unwrap();
        let agent_id = AgentId::generate();
        let mut managed = super::ManagedTurnAdmission::new(Default::default(), agent_id);
        managed.work = Some(ledger.register(agent_id, None, 0, true));
        let (start, ready) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_managed(
            agent_id,
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            managed,
            None,
            Some(ready),
        );
        let admit = || {
            if submit {
                actor.submit(
                    input(CORRELATION),
                    None,
                    CORRELATION.into(),
                    Default::default(),
                )
            } else {
                actor.submit(
                    input(CORRELATION),
                    None,
                    CORRELATION.into(),
                    SubmitWhen::Queue.into(),
                )
            }
        };
        assert!(matches!(admit(), Err(ActorError::WorkAdmission(_))));
        assert_eq!(actor.snapshot().queued, 0);
        {
            let state = actor.inner.state.lock().unwrap();
            assert!(state.instructions.is_empty());
            assert!(state.turn_work.is_empty());
        }
        drop(held);
        let first = admit().unwrap();
        let second = actor
            .submit(
                input(CORRELATION),
                None,
                CORRELATION.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert_ne!(first.turn_id(), second.turn_id());
        assert_eq!(ledger.active_agents(), 1);
        assert_eq!(actor.inner.state.lock().unwrap().turn_work.len(), 2);
        actor.shutdown();
        drop(start);
        task.await;
        assert!(first.peek().is_some());
        assert!(second.peek().is_some());
        assert_eq!(ledger.active_agents(), 0);
    });
}

#[test_case::test_case(false; "detached")]
#[test_case::test_case(true; "replaced")]
fn compact_rejects_inactive_incarnations_before_mutation(replaced: bool) {
    const REPLACEMENT: u64 = 1;
    smol::block_on(async {
        let ledger = crate::manager::WorkLedger::new(Default::default());
        let agent_id = AgentId::generate();
        let mut managed = super::ManagedTurnAdmission::new(Default::default(), agent_id);
        managed.work = Some(ledger.register(agent_id, None, 0, true));
        let (start, ready) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_managed(
            agent_id,
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            managed,
            None,
            Some(ready),
        );
        if replaced {
            ledger.bind_incarnation(agent_id, REPLACEMENT).unwrap();
        } else {
            ledger.set_open_for_incarnation(agent_id, 0, false).unwrap();
        }
        let before = actor.presentation_id();
        let error = actor.push_compact(before, None).map(drop).unwrap_err();
        assert!(matches!(error, ActorError::WorkAdmission(_)));
        assert_eq!(actor.presentation_id(), before);
        assert_eq!(actor.snapshot().queued, 0);
        assert!(actor.inner.state.lock().unwrap().operations.is_empty());
        actor.shutdown();
        drop(start);
        task.await;
    });
}

#[test_case::test_case(false; "detached")]
#[test_case::test_case(true; "replaced")]
fn queued_compact_rechecks_incarnation_before_backend_entry(replaced: bool) {
    const REPLACEMENT: u64 = 1;
    smol::block_on(async {
        let ledger = crate::manager::WorkLedger::new(Default::default());
        let agent_id = AgentId::generate();
        let mut managed = super::ManagedTurnAdmission::new(Default::default(), agent_id);
        managed.work = Some(ledger.register(agent_id, None, 0, true));
        let backend = ScriptedBackend::new();
        let observations = Arc::clone(&backend.state);
        let (actor, task) = AgentActorHandle::spawn_managed(
            agent_id,
            Vec::new(),
            None,
            Box::new(backend),
            managed,
            None,
            None,
        );
        let (popped, release) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        actor.push_compact(actor.presentation_id(), None).unwrap();
        futures_lite::future::or(async { popped.recv_async().await.unwrap() }, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("queued compact did not reach execution gate");
        })
        .await;
        if replaced {
            ledger.bind_incarnation(agent_id, REPLACEMENT).unwrap();
        } else {
            ledger.set_open_for_incarnation(agent_id, 0, false).unwrap();
        }
        let settled = actor.next_drain();
        release.send(()).unwrap();
        futures_lite::future::or(async { settled.recv_async().await.unwrap() }, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("inactive compact did not settle");
        })
        .await;
        assert_eq!(observations.compacts.load(Ordering::SeqCst), 0);
        assert!(actor.committed_history().is_empty());
        actor.shutdown();
        task.await;
    });
}

#[test_case::test_case(false; "detached")]
#[test_case::test_case(true; "replaced")]
fn joined_submission_rejects_inactive_incarnation_before_inbox_mutation(replaced: bool) {
    const INITIAL: &str = "initial instruction";
    const JOINED: &str = "stale joined instruction";
    const REPLACEMENT: u64 = 1;
    smol::block_on(async {
        let ledger = crate::manager::WorkLedger::new(Default::default());
        let agent_id = AgentId::generate();
        let mut managed = super::ManagedTurnAdmission::new(Default::default(), agent_id);
        managed.work = Some(ledger.register(agent_id, None, 0, true));
        let (start, ready) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_managed(
            agent_id,
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            managed,
            None,
            Some(ready),
        );
        actor
            .submit(input(INITIAL), None, INITIAL.into(), Default::default())
            .unwrap();
        let before = actor.pending_submissions();
        let presentation = actor.presentation_id();
        if replaced {
            ledger.bind_incarnation(agent_id, REPLACEMENT).unwrap();
        } else {
            ledger.set_open_for_incarnation(agent_id, 0, false).unwrap();
        }
        assert!(matches!(
            actor.submit(input(JOINED), None, JOINED.into(), Default::default()),
            Err(ActorError::WorkAdmission(_))
        ));
        let after = actor.pending_submissions();
        assert_eq!(after.len(), before.len());
        assert_eq!(after[0].id, before[0].id);
        assert_eq!(after[0].text, INITIAL);
        assert_eq!(actor.presentation_id(), presentation);
        actor.shutdown();
        drop(start);
        task.await;
    });
}

#[test]
fn prepared_work_reservation_is_released_on_abort_before_publication() {
    smol::block_on(async {
        const CORRELATION: &str = "prepared work";
        let ledger = crate::manager::WorkLedger::new(Default::default());
        let agent_id = AgentId::generate();
        let mut managed = super::ManagedTurnAdmission::new(Default::default(), agent_id);
        managed.work = Some(ledger.register(agent_id, None, 0, true));
        let (actor, task) = AgentActorHandle::spawn_managed(
            agent_id,
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            managed,
            None,
            None,
        );
        let prepared = actor
            .reserve_prepared_operation(Some(super::PreparedTurn {
                input: input(CORRELATION),
                event_sender: None,
                correlation: CORRELATION.into(),
            }))
            .unwrap();
        assert_eq!(ledger.active_agents(), 1);
        drop(prepared);
        assert_eq!(ledger.active_agents(), 0);
        assert!(actor.inner.state.lock().unwrap().turn_work.is_empty());
        actor.shutdown();
        task.await;
    });
}

/// A prepared turn, such as an approved plan's implementation, runs on an
/// actor whose input hold keeps every origin waiting, as a restored child's
/// does, and ends that hold, as a user submit does.
#[test]
fn prepared_turn_runs_and_releases_a_hold_on_every_origin() {
    smol::block_on(async {
        const PREPARED: &str = "prepared under a hold";
        const NEVER_RAN: &str = "the prepared turn stayed held";
        let backend = ScriptedBackend::new();
        let runs = Arc::clone(&backend.state);
        let (manager, actor) = managed_actor(backend, None).await;
        actor.inner.state.lock().unwrap().input_held = true;
        actor.inner.queue.set_holds_every_turn(true);
        let ticket = actor
            .reserve_prepared_operation(Some(super::PreparedTurn {
                input: input(PREPARED),
                event_sender: None,
                correlation: PREPARED.into(),
            }))
            .unwrap()
            .commit_when_ready(None)
            .await
            .unwrap()
            .ticket
            .unwrap();

        let result = futures_lite::future::or(ticket.wait_result(), async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{NEVER_RAN}");
        })
        .await;
        assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
        assert!(!actor.input_held());
        let ran: Vec<String> = runs
            .runs
            .lock()
            .unwrap()
            .iter()
            .map(|(_, text)| text.clone())
            .collect();
        assert_eq!(ran, [PREPARED]);
        manager.shutdown(HANG_GUARD).await;
    });
}

#[test]
fn restored_actor_hydrates_exact_history_and_tickets_before_start() {
    smol::block_on(async {
        const TEXT: &str = "restored terminal";
        const GENERATION: u64 = 9;
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let agent = AgentId::generate();
        let history = crate::HistorySnapshot::new(vec![Message::user(TEXT.into())]);
        let turn = TurnId::generate();
        let result = super::TurnResult {
            outcome: TurnOutcome::completed(
                agent,
                turn,
                TokenUsage::default(),
                1,
                DoneReason::EndTurn,
            ),
            text: TEXT.into(),
            output: Vec::new(),
            provenance: Default::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        };
        let pending_turn = TurnId::generate();
        let seen_turn = TurnId::generate();
        let mut pending_result = result.clone();
        pending_result.outcome = TurnOutcome::completed(
            AgentId::generate(),
            pending_turn,
            TokenUsage::default(),
            1,
            DoneReason::EndTurn,
        );
        let pending_delivery = Arc::new(ChildDelivery {
            label: None,
            result: pending_result,
        });
        let backend = ScriptedBackend::new();
        let runs = Arc::clone(&backend.state);
        let (start, ready) = flume::bounded(1);
        let mut admission = manager.delivery_admission_for_test(agent, AgentId::generate());
        admission.parent_delivery = None;
        let before = manager.journal().snapshot().revision;
        let (actor, task) = AgentActorHandle::spawn_managed_restored(
            agent,
            super::ActorRestoration {
                input_held: false,
                hold_every_origin: false,
                preambles: Vec::new(),
                admitted: Vec::new(),
                compacts: Vec::new(),
                history: history.clone(),
                results: vec![result.clone()],
                last_request: None,
                deliveries: vec![pending_delivery],
                delivery_seen: vec![seen_turn],
                usage: TokenUsage::default(),
                generation: GENERATION,
                measurement: None,
            },
            None,
            Box::new(backend),
            admission,
            super::EffectiveAgentConfig::new(policy(false), AgentMode::Build),
            ready,
        );
        let snapshot = actor.committed_history_snapshot();
        assert_eq!(snapshot.epoch, history.epoch);
        assert_eq!(snapshot.conversation, history.conversation);
        assert!(Arc::ptr_eq(&snapshot.messages, &history.messages));
        assert_eq!(manager.journal().snapshot().revision, before);
        let ticket = actor.turn_ticket(turn).unwrap();
        assert!(actor.owns_ticket(&ticket));
        assert_eq!(ticket.wait_result().await.text, TEXT);
        assert_eq!(actor.wait_outcome(turn).await.unwrap(), result.outcome);
        assert_eq!(actor.config_snapshot().unwrap().generation, GENERATION);
        assert!(runs.runs.lock().unwrap().is_empty());
        assert!(actor.subscribe_events().is_empty());
        {
            let state = actor.inner.state.lock().unwrap();
            assert!(state.delivery_runs.is_empty());
            assert!(state.turn_work.is_empty());
            assert_eq!(
                state.delivery_order.iter().copied().collect::<Vec<_>>(),
                vec![pending_turn.makima_id()]
            );
            assert!(state.deliveries.contains_key(&pending_turn.makima_id()));
            assert!(state.delivery_seen.contains(&seen_turn));
            assert!(state.delivery_seen.contains(&pending_turn));
        }
        actor.shutdown();
        drop(start);
        task.await;
    });
}

#[test]
fn restored_actor_shuts_down_when_start_gate_drops_unfired() {
    smol::block_on(async {
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let agent = AgentId::generate();
        let delivery = Arc::new(ChildDelivery {
            label: None,
            result: super::TurnResult {
                outcome: TurnOutcome::completed(
                    AgentId::generate(),
                    TurnId::generate(),
                    TokenUsage::default(),
                    1,
                    DoneReason::EndTurn,
                ),
                text: String::new(),
                output: Vec::new(),
                provenance: Default::default(),
                duration_ms: 0,
                background_calls: Vec::new(),
            },
        });
        let (start, ready) = flume::bounded(1);
        let mut admission = manager.delivery_admission_for_test(agent, AgentId::generate());
        admission.parent_delivery = None;
        let (actor, task) = AgentActorHandle::spawn_managed_restored(
            agent,
            super::ActorRestoration {
                input_held: false,
                hold_every_origin: false,
                preambles: Vec::new(),
                admitted: Vec::new(),
                compacts: Vec::new(),
                history: crate::HistorySnapshot::default(),
                results: Vec::new(),
                last_request: None,
                deliveries: vec![delivery],
                delivery_seen: Vec::new(),
                usage: TokenUsage::default(),
                generation: 0,
                measurement: None,
            },
            None,
            Box::new(ScriptedBackend::new()),
            admission,
            super::EffectiveAgentConfig::new(policy(false), AgentMode::Build),
            ready,
        );
        drop(start);
        task.await;
        assert_eq!(actor.lifecycle(), ActorLifecycle::Shutdown);
    });
}

#[test_case::test_case(false, false; "success_while_open")]
#[test_case::test_case(true, false; "failure_while_open")]
#[test_case::test_case(false, true; "success_during_shutdown")]
#[test_case::test_case(true, true; "failure_during_shutdown")]
fn terminal_checkpoint_holds_exact_wait_settlement_and_runner_exit(fail: bool, shutdown: bool) {
    smol::block_on(async {
        const CHECKPOINT_ERROR: &str = "terminal checkpoint unavailable";
        let gate = Gate::new();
        let (entered, checkpoint_entered) = flume::bounded(1);
        let mut backend = ScriptedBackend::new();
        let checkpoint_gate = Arc::clone(&gate);
        backend.terminal_checkpoint = Some(Arc::new(move |_| {
            let gate = Arc::clone(&checkpoint_gate);
            let entered = entered.clone();
            Box::pin(async move {
                entered.send(()).unwrap();
                gate.wait().await;
                if fail {
                    Err(CHECKPOINT_ERROR.into())
                } else {
                    Ok(())
                }
            })
        }));
        let (actor, task) = AgentActorHandle::spawn(
            crate::AgentId::generate(),
            Vec::new(),
            None,
            Box::new(backend),
        );
        let ticket = actor
            .submit(
                input("checkpoint"),
                None,
                "checkpoint".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        checkpoint_entered.recv_async().await.unwrap();
        assert!(ticket.peek().is_none());
        assert!(!actor.is_settled());
        let mut exact = Box::pin(actor.wait_outcome(ticket.turn_id()));
        assert!(futures_lite::future::poll_once(&mut exact).await.is_none());
        let probe_receiver = actor.next_drain();
        if shutdown {
            actor.shutdown();
        }
        actor.inner.queue.notify();
        let probe = probe_receiver.recv_async().await.unwrap();
        assert_eq!(probe.pending_publications, 1);
        assert!(!actor.is_settled());
        assert!(!task.is_finished());
        gate.open();
        let outcome = exact.await.unwrap();
        if fail {
            assert!(
                matches!(&outcome, TurnOutcome::Failed { failure, .. } if failure.diagnostic == CHECKPOINT_ERROR)
            );
        } else {
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        }
        assert_eq!(ticket.peek(), Some(outcome.clone()));
        assert_eq!(ticket.peek_result().unwrap().outcome, outcome);
        assert_eq!(actor.outcome(ticket.turn_id()), Some(outcome));
        if !shutdown {
            actor.shutdown();
        }
        task.await;
        assert!(actor.is_settled());
    });
}

fn default_completed(context: &TurnContext) -> BackendResult {
    ScriptedBackend::completed(
        context,
        TokenUsage {
            input: 10,
            output: 5,
            cache_creation: 0,
            cache_read: 0,
        },
    )
}

impl ActorBackend for ScriptedBackend {
    fn hold_input_after_failure(&self) -> bool {
        self.hold_input
    }

    fn terminal_checkpoint(&self) -> Option<super::TerminalCheckpoint> {
        self.terminal_checkpoint.clone()
    }

    fn persist_turn_results(&self) -> bool {
        self.persist_turn_results
    }

    fn prepared_readiness(&self) -> Option<super::PreparedReadiness> {
        self.readiness.clone()
    }

    fn admission_preparation(&self) -> Option<super::AdmissionPreparation> {
        self.preparation.clone()
    }

    fn run_turn<'a>(
        &'a mut self,
        mut history: super::ActorHistory<'a>,
        context: TurnContext,
        input: crate::AgentInput,
        work: WorkKind,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            if let Some(gate) = &self.entry_gate {
                gate.wait().await;
            }
            self.state
                .runs
                .lock()
                .unwrap()
                .push((work.clone(), input.message.clone()));
            self.state.policies.lock().unwrap().push((
                input.message.clone(),
                context.policy.as_ref().map(|policy| policy.fast),
                context.generation,
            ));
            self.state.modes.lock().unwrap().push((
                input.message.clone(),
                context.policy.as_ref().map(|config| config.mode.clone()),
            ));
            self.state.admissions.lock().unwrap().push((
                input.message.clone(),
                context
                    .admission
                    .as_ref()
                    .and_then(|snapshot| snapshot.mode_def.as_ref())
                    .and_then(|def| def.system_prompt.clone()),
                context
                    .admission
                    .as_ref()
                    .is_some_and(|snapshot| snapshot.bindings.get("queued_tool").is_some()),
            ));
            if self.takes_input
                && let Some(inbox) = &context.inbox
            {
                inbox.take_initial_submission();
            }
            self.state.entered.fetch_add(1, Ordering::SeqCst);
            for message in input.preamble {
                history.push(message).await.unwrap();
            }
            if !input.message.is_empty() {
                history.push(Message::user(input.message)).await.unwrap();
            }

            if let Some(gate) = &self.gate {
                gate.wait().await;
            }
            let interrupt_compaction = *self.state.interrupt_compaction.lock().unwrap();
            if let Some(replaces) = interrupt_compaction
                && let Some(crate::ExtractedCommand::Compact { op, cancel, .. }) =
                    context.interrupt.as_ref().and_then(|source| source.poll())
                && replaces
            {
                let awaits_cancel = self.state.interrupt_awaits_cancel.lock().unwrap().take();
                let outcome = match (awaits_cancel, cancel) {
                    (Some(extracted), Some(cancel)) => {
                        extracted.send(()).unwrap();
                        cancel.cancelled().await;
                        CompactionOutcome::Cancelled
                    }
                    _ => {
                        history
                            .replace_compacted(vec![Message::user(COMPACTED.into())])
                            .await
                            .unwrap();
                        CompactionOutcome::Completed { context_size: 0 }
                    }
                };
                if let Some(compactions) = &context.compactions {
                    compactions
                        .settle(
                            op,
                            rewritten(outcome),
                            false,
                            &EventSender::new(flume::unbounded().0),
                            &RunLedger::default(),
                        )
                        .await;
                }
            }
            if let Some(inbox) = &context.inbox {
                let mut batch = history.input_batch().await;
                inbox.take_initial_submission();
                for input in inbox.drain_instructions() {
                    self.state.folds.lock().unwrap().push(input.message.clone());
                    for message in input.preamble {
                        batch.push(message);
                    }
                    batch.push(Message::user(input.message));
                }
                for message in inbox.drain_completions() {
                    batch.push(message);
                }
                inbox.instructions_submitted();
                assert!(inbox.finish());
            }
            self.outcomes
                .lock()
                .unwrap()
                .pop()
                .unwrap_or_else(|| default_completed(&context))
        })
    }

    fn run_compact<'a>(
        &'a mut self,
        mut history: super::ActorHistory<'a>,
        context: TurnContext,
        _instructions: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            let previous = history.snapshot().clone();
            self.state.compacts.fetch_add(1, Ordering::SeqCst);
            self.state.compact_policies.lock().unwrap().push((
                context.policy.as_ref().map(|policy| policy.fast),
                context.generation,
            ));
            self.state
                .compact_modes
                .lock()
                .unwrap()
                .push(context.policy.as_ref().map(|policy| policy.mode.clone()));
            if let Some(gate) = &self.compact_entry_gate {
                gate.wait().await;
            }
            if self.state.compact_replaces.load(Ordering::SeqCst) {
                history
                    .replace_compacted(vec![Message::user(COMPACTED.into())])
                    .await
                    .unwrap();
            } else {
                history
                    .push(Message::user("compact".to_owned()))
                    .await
                    .unwrap();
            }
            if let Some(gate) = &self.compact_gate {
                gate.wait().await;
            }
            if self.state.compact_rolls_back.load(Ordering::SeqCst) {
                history.replace_snapshot(previous).await;
                return BackendResult::compacted(CompactionOutcome::failed(COMPACT_FAILURE));
            }
            if self.state.compact_fails.load(Ordering::SeqCst) {
                let usage = Arc::new(RunLedger::default());
                usage.add(COMPACT_USAGE, None, None);
                BackendResult::Compacted(
                    CompactionReport {
                        outcome: CompactionOutcome::failed(COMPACT_FAILURE),
                        usage,
                        summary: None,
                        messages: None,
                    },
                    None,
                )
            } else {
                BackendResult::Compacted(
                    rewritten(CompactionOutcome::Completed { context_size: 0 }),
                    None,
                )
            }
        })
    }
}

/// Backend whose first turn blocks until cancelled and then returns the
/// cancellation (the reason `Agent::run` would read) as its outcome. Later
/// turns complete normally so the actor's reuse is testable.
struct CancellableBackend {
    state: Arc<ScriptedState>,
    block_first: std::sync::atomic::AtomicU32,
    after_cancel: Option<Arc<Gate>>,
    billed_request: Option<(TokenUsage, EventSender)>,
}

impl CancellableBackend {
    fn new() -> Self {
        Self {
            state: Arc::new(ScriptedState::default()),
            block_first: std::sync::atomic::AtomicU32::new(0),
            after_cancel: None,
            billed_request: None,
        }
    }
}

impl ActorBackend for CancellableBackend {
    fn run_turn<'a>(
        &'a mut self,
        mut history: super::ActorHistory<'a>,
        context: TurnContext,
        input: crate::AgentInput,
        _work: WorkKind,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            history.push(Message::user(input.message)).await.unwrap();
            if self.billed_request.is_some() {
                context.output.append_text(BILLED_RESPONSE);
                history
                    .push(Message {
                        role: Role::Assistant,
                        content: vec![ContentBlock::Text {
                            text: BILLED_RESPONSE.into(),
                        }],
                        ..Default::default()
                    })
                    .await
                    .unwrap();
            }
            self.state.entered.fetch_add(1, Ordering::SeqCst);
            if self.block_first.fetch_add(1, Ordering::SeqCst) == 0 {
                let reason = context.cancel_reason.cancelled().await;
                if let Some(gate) = &self.after_cancel {
                    gate.wait().await;
                }
                let mut outcome = TurnOutcome::cancelled(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    self.billed_request
                        .as_ref()
                        .map_or(TokenUsage::default(), |(usage, _)| *usage),
                    u32::from(self.billed_request.is_some()),
                    reason,
                );
                if let Some((_, sender)) = &self.billed_request {
                    if let TurnOutcome::Cancelled {
                        cost, list_cost, ..
                    } = &mut outcome
                    {
                        *cost = Some(BILLED_COST);
                        *list_cost = Some(BILLED_LIST_COST);
                    }
                    context.output.set_terminal_sender(sender.clone());
                }
                return BackendResult::EnteredRun(outcome);
            }
            default_completed(&context)
        })
    }

    fn run_compact<'a>(
        &'a mut self,
        mut history: super::ActorHistory<'a>,
        _context: TurnContext,
        _instructions: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            history
                .push(Message::user("compact".to_owned()))
                .await
                .unwrap();
            BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
        })
    }
}

pub(super) fn input(message: &str) -> AgentInput {
    AgentInput {
        message: message.to_owned(),
        images: Vec::new(),
        preamble: Vec::new(),
        prompt: None,
        resend: None,
    }
}

struct QueuedTool;
struct QueuedInvocation;

impl ToolInvocation for QueuedInvocation {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain("queued".into()))
    }

    fn execute<'a>(self: Box<Self>, _ctx: &'a crate::tools::ToolContext) -> ExecFuture<'a> {
        Box::pin(async {
            crate::tools::ToolExecResult {
                output: Ok(crate::ToolOutput::Plain("queued".into())),
                annotation: None,
                written_path: None,
            }
        })
    }
}

impl Tool for QueuedTool {
    fn name(&self) -> &str {
        "queued_tool"
    }
    fn description(&self, _ctx: &DescriptionContext) -> Cow<'_, str> {
        "queued".into()
    }
    fn schema(&self) -> Value {
        serde_json::json!({"type": "object"})
    }
    fn audience(&self) -> ToolAudience {
        ToolAudience::MAIN
    }
    fn parse(&self, _input: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(QueuedInvocation))
    }
}

#[test_case::test_case(false; "queued_cancel_during_active_history")]
#[test_case::test_case(true; "close_queued_during_active_history")]
fn synthetic_settlement_has_unavailable_history_boundary(close: bool) {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let active = actor
            .submit(
                input("active"),
                None,
                "active".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        active.output().append_text("partial");
        let settled = actor
            .submit(
                input("queued"),
                None,
                "queued".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        if close {
            actor.close();
        } else {
            actor.cancel_turn(settled.turn_id()).unwrap();
        }
        settled.wait().await;
        let request = super::TranscriptRequest {
            through_turn: Some(settled.turn_id()),
            last_messages: 10,
            max_bytes: 1024,
        };
        assert!(
            matches!(actor.transcript(request.clone()), Err(ActorError::UnavailableTurnHistory(id)) if id == settled.turn_id())
        );
        gate.open();
        active.wait().await;
        actor.close();
        task.await;
        assert!(matches!(
            actor.transcript(request),
            Err(ActorError::UnavailableTurnHistory(_))
        ));
    });
}

#[test_case::test_case(None ; "generic_failure")]
#[test_case::test_case(Some(SETUP_ERROR) ; "backend_failure")]
fn setup_failure_settles_without_turn_history(error: Option<&str>) {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        *backend.outcomes.lock().unwrap() =
            vec![BackendResult::SetupFailed(error.map(|error| TurnFailure {
                kind: TurnFailureKind::Internal,
                diagnostic: error.into(),
                user_message: error.into(),
                retryable: true,
            }))];
        let (actor, task) = spawn(backend);
        let ticket = actor
            .submit(
                input("setup"),
                None,
                "setup".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let TurnOutcome::Failed { failure, .. } = ticket.wait().await else {
            panic!("setup failure must settle as Failed");
        };
        if let Some(error) = error {
            assert_eq!(failure.user_message, error);
        }
        let request = super::TranscriptRequest {
            through_turn: Some(ticket.turn_id()),
            last_messages: 10,
            max_bytes: 1024,
        };
        assert!(
            matches!(actor.transcript(request), Err(ActorError::UnavailableTurnHistory(id)) if id == ticket.turn_id())
        );
        actor.close();
        task.await;
    });
}

#[test]
fn root_setup_failure_resolves_started_ticket_and_emits_end() {
    smol::block_on(async {
        let gate = Gate::new();
        let mut backend = ScriptedBackend::failing_setup();
        backend.gate = Some(Arc::clone(&gate));
        let (actor, task) = spawn(backend);
        let events = actor.subscribe_events();
        actor
            .submit(
                input("root"),
                None,
                "root".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        let turn_id = loop {
            if let ActorEvent::Start { turn_id, .. } = events.recv_async().await.unwrap() {
                break turn_id;
            }
        };
        let ticket = actor.turn_ticket(turn_id).unwrap();
        gate.open();
        assert!(matches!(ticket.wait().await, TurnOutcome::Failed { .. }));
        until(|| events.drain().any(|event| matches!(event, ActorEvent::End { result, .. } if result.outcome.turn_id() == turn_id))).await;
        actor.close();
        task.await;
    });
}

#[test]
fn typed_actor_events_are_ordered_future_only_and_broadcast() {
    smol::block_on(async {
        let gate = Gate::new();
        let (actor, task) = spawn(ScriptedBackend::gated(Arc::clone(&gate)));
        let first = actor.subscribe_events();
        actor
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        assert!(
            matches!(first.recv_async().await.unwrap(), super::ActorEvent::Config(commit) if !commit.config.fast)
        );
        let second = actor.subscribe_events();
        assert!(second.is_empty());
        let update = actor.reserve_prepared_operation(None).unwrap();
        update
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        for events in [&first, &second] {
            assert!(
                matches!(events.recv_async().await.unwrap(), super::ActorEvent::Config(commit) if commit.config.fast)
            );
            assert!(matches!(
                events.recv_async().await.unwrap(),
                super::ActorEvent::Idle { .. }
            ));
        }
        let ticket = actor
            .submit(
                input("events"),
                None,
                "events".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        for events in [&first, &second] {
            assert!(
                matches!(events.recv_async().await.unwrap(), super::ActorEvent::Start { turn_id, config: Some(config), .. } if turn_id == ticket.turn_id() && config.config.fast)
            );
        }
        let late = actor.subscribe_events();
        assert!(late.is_empty());
        gate.open();
        ticket.wait().await;
        for events in [&first, &second, &late] {
            assert!(matches!(
                events.recv_async().await.unwrap(),
                super::ActorEvent::SubmissionConsumed(_)
            ));
            assert!(
                matches!(events.recv_async().await.unwrap(), super::ActorEvent::End { result, .. } if result.outcome.turn_id() == ticket.turn_id())
            );
            assert!(
                matches!(events.recv_async().await.unwrap(), super::ActorEvent::Idle { agent_id, .. } if agent_id == actor.agent_id())
            );
            assert!(events.is_empty());
        }
        actor.close();
        actor.close();
        for events in [&first, &second, &late] {
            assert!(matches!(
                events.recv_async().await.unwrap(),
                super::ActorEvent::Close {
                    lifecycle: ActorLifecycle::Closed,
                    ..
                }
            ));
            assert!(events.is_empty());
        }
        let closed_subscription = actor.subscribe_events();
        assert!(closed_subscription.is_empty());
        task.await;
    });
}

#[test_case::test_case(true; "streamed_response")]
#[test_case::test_case(false; "response_without_deltas")]
fn text_attempt_retry_and_reconcile_returns_last_response(streamed: bool) {
    const PRIOR: &str = "prior";
    const FAILED: &str = "failed";
    const FINAL: &str = "final";
    const LATE: &str = "late";
    let retry = || RetryInfo::new(1, FAILED.into(), Duration::ZERO);
    let ticket = super::TurnTicket::new(
        crate::TurnId::generate(),
        crate::actor::ActorIdentity::default(),
    );
    let output = ticket.output();
    output.append_text(PRIOR);
    output.begin_text_attempt();
    output.append_text(FAILED);
    output.begin_retry(retry());
    if streamed {
        output.append_text(FINAL);
    }
    output.reconcile_text_attempt(FINAL);
    let outcome = super::cancelled_outcome(
        AgentId::generate(),
        ticket.turn_id(),
        TurnCancellationReason::Closed,
    );
    ticket.resolve(outcome.clone());
    output.begin_retry(retry());
    output.begin_text_attempt();
    output.reconcile_text_attempt(LATE);
    output.append_text(LATE);
    ticket.resolve(outcome);
    assert_eq!(ticket.peek_result().unwrap().text, FINAL);
}

#[test]
fn turn_start_carries_the_admitted_message() {
    const PROMPT: &str = "fix the build";
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        let events = actor.subscribe_events();
        actor
            .submit(
                input(PROMPT),
                None,
                PROMPT.into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        let text = loop {
            if let ActorEvent::Start { text, .. } = events.recv_async().await.unwrap() {
                break text;
            }
        };
        assert_eq!(text, PROMPT);
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false; "complete")]
#[test_case::test_case(true; "close")]
fn idle_admission_frozen_result_and_future_events(close: bool) {
    smol::block_on(async {
        const PARTIAL: &str = "partial";
        const LATE: &str = "late";
        let gate = Gate::new();
        let (actor, task) = spawn(ScriptedBackend::gated(Arc::clone(&gate)));
        let events = actor.subscribe_events();
        let other_events = actor.subscribe_events();
        let ticket = actor
            .submit(
                input("first"),
                None,
                "first".into(),
                SubmitWhen::Idle.into(),
            )
            .unwrap();
        let output = ticket.output();
        output.append_text(PARTIAL);
        assert!(matches!(
            actor.submit(
                input("second"),
                None,
                "second".into(),
                SubmitWhen::Idle.into()
            ),
            Err(ActorError::Busy)
        ));
        assert!(
            matches!(events.recv_async().await.unwrap(), super::ActorEvent::Start { turn_id, .. } if turn_id == ticket.turn_id())
        );
        assert!(
            matches!(other_events.recv_async().await.unwrap(), super::ActorEvent::Start { turn_id, .. } if turn_id == ticket.turn_id())
        );
        if close {
            actor.close();
            assert!(ticket.peek_result().is_none());
        }
        gate.open();
        let first = ticket.wait_result().await;
        output.append_text(LATE);
        assert_eq!(ticket.wait_result().await.text, PARTIAL);
        assert_eq!(ticket.peek_result().unwrap().outcome, first.outcome);
        assert_eq!(
            actor
                .turn_ticket(ticket.turn_id())
                .unwrap()
                .peek_result()
                .unwrap()
                .text,
            PARTIAL
        );
        if !close {
            until(|| !actor.has_pending_work()).await;
            assert!(matches!(
                actor.submit(
                    input("stale"),
                    None,
                    "stale".into(),
                    SubmitWhen::After {
                        turn: crate::TurnId::generate(),
                        tool_fence: None
                    }
                    .into()
                ),
                Err(ActorError::StaleTurn)
            ));
            let second = actor
                .submit(
                    input("next"),
                    None,
                    "next".into(),
                    SubmitWhen::After {
                        turn: ticket.turn_id(),
                        tool_fence: None,
                    }
                    .into(),
                )
                .unwrap();
            second.wait().await;
            actor.close();
        }
        gate.open();
        task.await;
    });
}

#[test_case::test_case(0, 1024; "zero_messages")]
#[test_case::test_case(1001, 1024; "message_cap")]
#[test_case::test_case(10, 0; "zero_bytes")]
#[test_case::test_case(10, 1; "cannot_encode_empty_array")]
#[test_case::test_case(10, 1048577; "byte_cap")]
fn transcript_rejects_invalid_caps(last_messages: usize, max_bytes: usize) {
    let (actor, task) = spawn(ScriptedBackend::new());
    assert!(matches!(
        actor.transcript(super::TranscriptRequest {
            through_turn: None,
            last_messages,
            max_bytes
        }),
        Err(ActorError::InvalidTranscriptCaps)
    ));
    actor.close();
    smol::block_on(task);
}

#[test_case::test_case(1, 1024, 0; "count_cannot_split_group")]
#[test_case::test_case(2, 1024, 2; "whole_group")]
#[test_case::test_case(2, 2, 0; "byte_cannot_split_group")]
fn transcript_keeps_tool_groups(last_messages: usize, max_bytes: usize, expected: usize) {
    const TOOL_ID: &str = "tool-id";
    const TOOL_NAME: &str = "test-tool";
    let messages = vec![
        Message {
            content: vec![ContentBlock::ToolUse {
                id: TOOL_ID.into(),
                name: TOOL_NAME.into(),
                input: serde_json::json!({}),
                thought_signature: None,
            }],
            ..Default::default()
        },
        Message {
            content: vec![ContentBlock::ToolResult {
                tool_use_id: TOOL_ID.into(),
                content: String::new(),
                is_error: false,
            }],
            ..Default::default()
        },
    ];
    let (actor, task) = AgentActorHandle::spawn(
        AgentId::generate(),
        Vec::new(),
        None,
        Box::new(ScriptedBackend::new()),
    );
    actor
        .inner
        .history
        .store(Arc::new(crate::HistorySnapshot::new(messages)));
    let turn_id = crate::TurnId::generate();
    let outcome = super::cancelled_outcome(actor.agent_id(), turn_id, TurnCancellationReason::User);
    super::finalize::retire_and_publish(
        &actor.inner,
        turn_id,
        outcome,
        &bare_admission(&actor, turn_id, 0),
        false,
        false,
        true,
    );
    let snapshot = actor
        .transcript(super::TranscriptRequest {
            through_turn: None,
            last_messages,
            max_bytes,
        })
        .unwrap();
    assert_eq!(snapshot.messages.as_array().unwrap().len(), expected);
    assert!(snapshot.bytes <= max_bytes);
    assert_eq!(
        snapshot.bytes,
        serde_json::to_string(&snapshot.messages).unwrap().len()
    );
    actor.close();
    smol::block_on(task);
}

#[test]
fn default_transcript_excludes_first_active_and_later_active_history() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let request = super::TranscriptRequest {
            through_turn: None,
            last_messages: 10,
            max_bytes: 1024,
        };
        let first = actor
            .submit(
                input("first"),
                None,
                "first".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let empty = actor.transcript(request.clone()).unwrap();
        assert_eq!(empty.through_turn, None);
        assert_eq!(empty.total_messages, 0);
        assert_eq!(empty.messages, serde_json::json!([]));
        gate.open();
        first.wait().await;
        until(|| !actor.has_pending_work()).await;
        gate.opened.store(false, Ordering::Release);
        let second = actor
            .submit(
                input("second"),
                None,
                "second".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 2).await;
        let bounded = actor.transcript(request).unwrap();
        assert_eq!(bounded.through_turn, Some(first.turn_id()));
        assert_eq!(bounded.total_messages, 1);
        assert_eq!(bounded.messages[0]["content"][0]["text"], "first");
        gate.open();
        second.wait().await;
        actor.close();
        task.await;
    });
}

#[test]
fn transcript_releases_locks_before_encoding_while_turn_settles() {
    const FIRST: &str = "first";
    const SECOND: &str = "second";
    const MAX_BYTES: usize = 1024;
    const LAST_MESSAGES: usize = 10;

    std::thread::scope(|scope| {
        smol::block_on(async {
            let gate = Gate::new();
            let backend = ScriptedBackend::gated(Arc::clone(&gate));
            let state = Arc::clone(&backend.state);
            let (actor, task) = spawn(backend);
            let first = actor
                .submit(input(FIRST), None, FIRST.into(), SubmitWhen::Queue.into())
                .unwrap();
            gate.open();
            first.wait().await;
            until(|| !actor.has_pending_work()).await;
            gate.opened.store(false, Ordering::Release);
            let second = actor
                .submit(input(SECOND), None, SECOND.into(), SubmitWhen::Queue.into())
                .unwrap();
            until(|| state.entered.load(Ordering::SeqCst) == 2).await;
            let epoch = actor.inner.history.load().epoch;
            let request = super::TranscriptRequest {
                through_turn: None,
                last_messages: LAST_MESSAGES,
                max_bytes: MAX_BYTES,
            };
            let (captured_rx, release_tx) = actor
                .checkpoints()
                .pause(ActorCheckpoint::AfterTranscriptSnapshot);
            let reader = actor.clone();
            let reader_request = request.clone();
            let transcript = scope.spawn(move || reader.transcript(reader_request).unwrap());
            captured_rx.recv().unwrap();
            gate.open();
            second.wait().await;
            let latest = actor.transcript(request.clone()).unwrap();
            assert_eq!(latest.through_turn, Some(second.turn_id()));
            assert_eq!(latest.total_messages, 2);
            actor
                .inner
                .history
                .store(Arc::new(crate::HistorySnapshot::new(Vec::new())));
            release_tx.send(()).unwrap();
            let snapshot = transcript.join().unwrap();
            assert_eq!(snapshot.through_turn, Some(first.turn_id()));
            assert_eq!(snapshot.epoch, epoch);
            assert_eq!(snapshot.total_messages, 1);
            assert_eq!(snapshot.omitted_messages, 0);
            assert!(!snapshot.truncated);
            assert_eq!(snapshot.messages[0]["content"][0]["text"], FIRST);
            assert_eq!(
                snapshot.bytes,
                serde_json::to_string(&snapshot.messages).unwrap().len()
            );
            assert!(snapshot.bytes <= MAX_BYTES);
            assert!(matches!(
                actor.transcript(request),
                Err(ActorError::CompactedTurn(id)) if id == second.turn_id()
            ));
            actor.close();
            task.await;
        });
    });
}

#[test]
fn terminal_runner_exits_without_requiring_another_wake() {
    smol::block_on(async {
        const CORRELATION: &str = "terminal runner";
        let (actor, task) = spawn(ScriptedBackend::new());
        let (popped, release) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        let ticket = actor
            .submit(
                input(CORRELATION),
                None,
                CORRELATION.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        popped.recv_async().await.unwrap();
        actor.close();
        actor.wake.consume();
        release.send(()).unwrap();
        ticket.wait().await;
        futures_lite::future::or(task, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("terminal runner waited for another wake");
        })
        .await;
    });
}

#[test_case::test_case(false; "queued_cancel_zero")]
#[test_case::test_case(true; "started_duration_frozen")]
fn ticket_duration_is_measured_once_at_settlement(started: bool) {
    let ticket = super::TurnTicket::new(
        crate::TurnId::generate(),
        crate::actor::ActorIdentity::default(),
    );
    if started {
        ticket.mark_started();
    }
    ticket.resolve(super::cancelled_outcome(
        AgentId::generate(),
        ticket.turn_id(),
        TurnCancellationReason::User,
    ));
    let duration = ticket.peek_result().unwrap().duration_ms;
    if !started {
        assert_eq!(duration, 0);
    }
    ticket.mark_started();
    assert_eq!(ticket.peek_result().unwrap().duration_ms, duration);
}

#[test_case::test_case(false; "constraint_rejection")]
#[test_case::test_case(true; "preparation_panic")]
fn failed_admission_delivers_fifo_predecessor_before_backend(preparation_panic: bool) {
    smol::block_on(async {
        const DENIED: &str = "admitted configuration exceeds captured ceiling";
        const PANIC_DIAGNOSTIC: &str = "admission preparation panicked";
        const CORRELATION: &str = "constrained turn";
        const MODEL: &str = "anthropic/claude-opus-4-20250514";
        const MODE: &str = "review";
        let (_parent_start, parent_rx) = flume::bounded(1);
        let (parent, parent_task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(parent_rx),
        );
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        manager.register_delivery_actor_for_test(&parent);
        let managed = manager.delivery_admission_for_test(AgentId::generate(), parent.agent_id());
        let mut backend = ScriptedBackend::new();
        if preparation_panic {
            backend.preparation = Some(Arc::new(|_, _| panic!("{PANIC_DIAGNOSTIC}")));
        }
        let state = Arc::clone(&backend.state);
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            managed.agent_id,
            Vec::new(),
            None,
            Box::new(backend),
            Some(managed),
            Some(Arc::new(crate::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))),
            Some(rx),
        );
        actor.configure_parent_delivery(true).unwrap();
        let events = parent.subscribe_events();
        let barrier = actor.reserve_prepared_operation(None).unwrap();
        let constraint_actor = actor.clone();
        let ticket = actor
            .submit(
                input(CORRELATION),
                None,
                CORRELATION.into(),
                super::TurnAdmissionOptions {
                    when: SubmitWhen::Queue,
                    policy_constraint: Some(Arc::new(move |config| {
                        let deadline = Instant::now() + HANG_GUARD;
                        while constraint_actor.inner.state.try_lock().is_err() {
                            assert!(Instant::now() < deadline, "{CONDITION_TIMEOUT}");
                            std::thread::yield_now();
                        }
                        assert_eq!(config.model.id.to_string(), MODEL);
                        assert_eq!(config.mode.id().key(), MODE);
                        assert!(config.fast && config.workflow);
                        if preparation_panic {
                            Ok(())
                        } else {
                            Err(DENIED.into())
                        }
                    })),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(ticket.peek().is_none());
        let mut model = Model::from_id(ModelId::parse(MODEL).unwrap());
        model.fast_support = Some(makima_providers::model::FastSupport::Supported);
        barrier
            .commit_when_ready(Some(super::ConfigChange::PatchAndMode {
                patch: super::ConfigPatch {
                    model: Some(PreparedProvider {
                        provider: Arc::new(PolicyTestProvider),
                        model,
                    }),
                    fast: Some(true),
                    workflow: Some(true),
                    ..Default::default()
                },
                mode: AgentMode::Custom(crate::modes::ModeId::parse(MODE)),
                mode_def: crate::ModeDef::default_for(crate::modes::ModeId::parse(MODE)),
            }))
            .await
            .unwrap();
        let outcome = ticket.wait().await;
        let diagnostic = if preparation_panic {
            PANIC_DIAGNOSTIC
        } else {
            DENIED
        };
        assert!(matches!(outcome, TurnOutcome::Failed { failure, .. }
            if failure.diagnostic == diagnostic && failure.retryable == preparation_panic));
        assert_eq!(state.entered.load(Ordering::SeqCst), 0);
        assert!(actor.effective_config().unwrap().fast);
        let envelope = loop {
            if let super::ActorEvent::Delivery(event) = events.recv_async().await.unwrap() {
                break event.delivery;
            }
        };
        assert_eq!(envelope.result.outcome.turn_id(), ticket.turn_id());
        assert_eq!(envelope.result.outcome.agent_id(), actor.agent_id());
        let result = ticket.wait_result().await;
        assert_eq!(envelope.result.outcome, result.outcome);
        assert_eq!(envelope.result.text, result.text);
        assert_eq!(envelope.result.output, result.output);
        assert_eq!(envelope.result.provenance, result.provenance);
        assert_eq!(envelope.result.duration_ms, result.duration_ms);
        actor.close();
        parent.close();
        task.await;
        parent_task.await;
    });
}

#[test]
fn presentation_counter_is_actor_owned_and_cancel_fences_late_allocation() {
    smol::block_on(async {
        const CORRELATION: &str = "presentation";
        let gate = Gate::new();
        let (actor, task) = spawn(ScriptedBackend::gated(Arc::clone(&gate)));
        assert_eq!(actor.reserve_presentation(4), 5);
        actor.observe_presentation(9);
        assert_eq!(actor.presentation_id(), 9);
        let ticket = actor
            .submit(
                input(CORRELATION),
                None,
                CORRELATION.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        // Admission stamps the work with its own presentation, so a later
        // allocation only moves past it rather than reusing the displayed id.
        let admitted = actor.presentation_id();
        assert!(admitted > 9, "{admitted}");
        until(|| actor.processing_turn_id() == Some(ticket.turn_id())).await;
        assert_eq!(
            actor
                .allocate_processing_presentation(ticket.turn_id(), Some(admitted))
                .unwrap(),
            admitted,
            "a caller already displaying the current presentation keeps it"
        );
        let (turn, fence) = actor.cancel_local(admitted);
        assert_eq!(turn, Some(ticket.turn_id()));
        assert_eq!(fence, admitted + 1);
        // The cut cancels the run, which may settle before this call; either
        // way the late allocation is refused.
        let refused = actor.allocate_processing_presentation(ticket.turn_id(), None);
        assert!(
            matches!(refused, Err(ActorError::PolicyCancelled))
                || matches!(refused, Err(ActorError::UnknownTurn(id)) if id == ticket.turn_id()),
            "{refused:?}"
        );
        gate.open();
        ticket.wait().await;
        actor.close();
        task.await;
    });
}

#[test]
fn retained_results_evict_without_invalidating_held_tickets() {
    smol::block_on(async {
        const TEXT: &str = "retained";
        let (actor, task) = spawn(ScriptedBackend::new());
        let first = actor
            .submit(input(TEXT), None, TEXT.into(), SubmitWhen::Queue.into())
            .unwrap();
        first.wait().await;
        for _ in 0..MAX_STORED_TURN_RESULTS {
            actor
                .submit(input(TEXT), None, TEXT.into(), SubmitWhen::Queue.into())
                .unwrap()
                .wait()
                .await;
        }
        assert!(actor.turn_ticket(first.turn_id()).is_none());
        assert!(actor.outcome(first.turn_id()).is_none());
        assert_eq!(
            actor.inner.outcomes.lock().unwrap().len(),
            MAX_STORED_TURN_RESULTS
        );
        assert_eq!(
            actor.inner.retained_tickets.lock().unwrap().len(),
            MAX_STORED_TURN_RESULTS
        );
        assert_eq!(
            actor.inner.coverage.lock().unwrap().len(),
            MAX_STORED_TURN_RESULTS
        );
        assert!(first.peek_result().is_some());
        actor.close();
        task.await;
        assert!(first.peek_result().is_some());
    });
}

#[test]
fn default_transcript_ignores_cancelled_queued_turn() {
    smol::block_on(async {
        const TEXT: &str = "terminal history";
        let (actor, task) = spawn(ScriptedBackend::new());
        let first = actor
            .submit(input(TEXT), None, TEXT.into(), SubmitWhen::Queue.into())
            .unwrap();
        first.wait().await;
        let barrier = actor.reserve_prepared_operation(None).unwrap();
        for _ in 0..=MAX_STORED_TURN_RESULTS {
            let queued = actor
                .submit(input(TEXT), None, TEXT.into(), SubmitWhen::Queue.into())
                .unwrap();
            actor.cancel_turn(queued.turn_id()).unwrap();
            queued.wait().await;
        }
        assert!(actor.turn_ticket(first.turn_id()).is_none());
        assert!(
            !actor
                .inner
                .coverage
                .lock()
                .unwrap()
                .contains_key(&first.turn_id())
        );
        let snapshot = actor
            .transcript(super::TranscriptRequest {
                through_turn: None,
                last_messages: 10,
                max_bytes: 1024,
            })
            .unwrap();
        assert_eq!(snapshot.through_turn, Some(first.turn_id()));
        assert_eq!(snapshot.messages[0]["content"][0]["text"], TEXT);
        drop(barrier);
        actor.close();
        task.await;
    });
}

#[test]
fn failed_turn_keeps_partial_last_assistant_message() {
    const NARRATION: &str = "earlier narration";
    const PARTIAL: &str = "partial final answer";
    let ticket = super::TurnTicket::new(
        crate::TurnId::generate(),
        crate::actor::ActorIdentity::default(),
    );
    let output = ticket.output();
    output.reconcile_text_attempt(NARRATION);
    output.begin_text_attempt();
    output.append_text(PARTIAL);
    ticket.resolve(super::cancelled_outcome(
        AgentId::generate(),
        ticket.turn_id(),
        TurnCancellationReason::User,
    ));
    assert_eq!(ticket.peek_result().unwrap().text, PARTIAL);
}

#[test]
fn transcript_exact_boundary_pending_unknown_and_rewrite() {
    smol::block_on(async {
        let gate = Gate::new();
        let (actor, task) = spawn(ScriptedBackend::gated(Arc::clone(&gate)));
        let ticket = actor
            .submit(
                input("first"),
                None,
                "first".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let request = super::TranscriptRequest {
            through_turn: Some(ticket.turn_id()),
            last_messages: 10,
            max_bytes: 1024,
        };
        assert!(matches!(
            actor.transcript(request.clone()),
            Err(ActorError::PendingTurn(_))
        ));
        assert!(matches!(
            actor.transcript(super::TranscriptRequest {
                through_turn: Some(crate::TurnId::generate()),
                ..request.clone()
            }),
            Err(ActorError::UnknownTurn(_))
        ));
        gate.open();
        ticket.wait().await;
        let snapshot = actor.transcript(request.clone()).unwrap();
        assert_eq!(snapshot.total_messages, 1);
        assert_eq!(snapshot.messages[0]["content"][0]["text"], "first");
        let second = actor
            .submit(
                input("second"),
                None,
                "second".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        second.wait().await;
        assert_eq!(actor.transcript(request.clone()).unwrap().total_messages, 1);
        let current = actor.inner.history.load_full();
        actor
            .inner
            .history
            .store(Arc::new(crate::HistorySnapshot::new(
                (*current.messages).clone(),
            )));
        assert!(matches!(
            actor.transcript(request),
            Err(ActorError::CompactedTurn(_))
        ));
        actor.close();
        task.await;
    });
}

#[test]
fn busy_parent_consumes_delivery_without_reordering_config_fifo() {
    smol::block_on(async {
        const ACTIVE: &str = "active parent";
        const BEFORE: &str = "queued before config";
        const AFTER: &str = "queued after delivery";
        const CHILD: &str = "child response";
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (parent, task) = spawn(backend);
        parent
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let events = parent.subscribe_events();
        let active = parent
            .submit(input(ACTIVE), None, ACTIVE.into(), SubmitWhen::Queue.into())
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let before = parent
            .submit(input(BEFORE), None, BEFORE.into(), SubmitWhen::Queue.into())
            .unwrap();
        let config = parent.reserve_prepared_operation(None).unwrap();
        let source_agent = AgentId::generate();
        let source_turn = crate::TurnId::generate();
        let envelope = Arc::new(super::ChildDelivery {
            label: None,
            result: super::TurnResult {
                outcome: TurnOutcome::cancelled(
                    source_agent,
                    source_turn,
                    TokenUsage::default(),
                    0,
                    TurnCancellationReason::User,
                ),
                text: CHILD.into(),
                output: Vec::new(),
                provenance: super::TurnProvenance::default(),
                duration_ms: 0,
                background_calls: Vec::new(),
            },
        });
        super::delivery::admit_delivery(&parent.inner, envelope).unwrap();
        let after = parent
            .submit(input(AFTER), None, AFTER.into(), SubmitWhen::Queue.into())
            .unwrap();
        let config = smol::spawn(config.commit_when_ready(Some(fast_change(true))));
        assert_eq!(state.entered.load(Ordering::SeqCst), 1);
        gate.open();
        active.wait().await;
        before.wait().await;
        config.await.unwrap();
        after.wait().await;
        assert_eq!(
            *state.policies.lock().unwrap(),
            vec![
                (ACTIVE.into(), Some(false), 0),
                (BEFORE.into(), Some(false), 0),
                (AFTER.into(), Some(true), 1),
            ]
        );
        let history = parent.inner.history.load_full();
        let observation = history
            .messages
            .iter()
            .find(|message| message.is_observation())
            .unwrap();
        assert_eq!(
            observation.observation_source,
            Some(makima_providers::ObservationSource::ChildResult {
                agent_id: source_agent.to_string(),
                turn_id: source_turn.to_string(),
            })
        );
        let restored: Message =
            serde_json::from_value(serde_json::to_value(observation).unwrap()).unwrap();
        assert_eq!(restored.observation_source, observation.observation_source);
        let statuses: Vec<_> = events
            .try_iter()
            .filter_map(|event| match event {
                super::ActorEvent::Delivery(event) => Some(event.status),
                _ => None,
            })
            .collect();
        assert_eq!(
            statuses,
            vec![
                super::DeliveryStatus::Accepted,
                super::DeliveryStatus::Executed {
                    parent_turn_id: active.turn_id()
                },
            ]
        );
        parent.close();
        task.await;
    });
}

#[test]
fn parent_delivery_policy_is_creation_time_only() {
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        actor.configure_parent_delivery(true).unwrap();
        assert!(matches!(
            actor.configure_parent_delivery(false),
            Err(ActorError::Busy)
        ));
        let ticket = actor
            .submit(
                input("first"),
                None,
                "first".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        ticket.wait().await;
        assert!(matches!(
            actor.configure_parent_delivery(false),
            Err(ActorError::Busy)
        ));
        actor.close();
        assert!(matches!(
            actor.configure_parent_delivery(false),
            Err(ActorError::Closed)
        ));
        task.await;
    });
}

fn spawn(backend: impl ActorBackend + 'static) -> (AgentActorHandle, smol::Task<()>) {
    AgentActorHandle::spawn(AgentId::generate(), Vec::new(), None, Box::new(backend))
}

async fn until(cond: impl Fn() -> bool) {
    poll_until(HANG_GUARD, || cond().then_some(()))
        .await
        .expect(CONDITION_TIMEOUT);
}

#[test]
fn admission_preparation_does_not_hold_actor_state_lock() {
    let (entered_tx, entered_rx) = flume::bounded(1);
    let (release_tx, release_rx) = flume::bounded(1);
    let mut backend = ScriptedBackend::new();
    backend.preparation = Some(Arc::new(move |_, _| {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        crate::agent::TurnAdmissionSnapshot {
            mode_def: None,
            prompt_inputs: None,
            bindings: Arc::default(),
        }
    }));
    let (handle, task) = spawn(backend);
    let actor = handle.clone();
    let admission = std::thread::spawn(move || {
        actor.submit(input("work"), None, "work".into(), SubmitWhen::Queue.into())
    });
    entered_rx.recv().unwrap();
    handle.close();
    release_tx.send(()).unwrap();
    let ticket = admission.join().unwrap().unwrap();
    assert!(matches!(
        smol::block_on(ticket.wait()),
        TurnOutcome::Cancelled { .. }
    ));
    smol::block_on(task);
}

#[test_case::test_case(false, false, false; "cancel_pending")]
#[test_case::test_case(true, false, false; "clear_pending_batch")]
#[test_case::test_case(false, true, false; "cancel_pending_then_close")]
#[test_case::test_case(true, true, false; "clear_pending_batch_then_close")]
#[test_case::test_case(false, false, true; "remove_pending_at_index")]
#[test_case::test_case(false, true, true; "remove_pending_at_index_then_close")]
fn pending_cancellation_publishes_end_before_single_idle(
    clear: bool,
    close: bool,
    remove_index: bool,
) {
    smol::block_on(async {
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let mut backend = ScriptedBackend::new();
        let observations = Arc::clone(&backend.state);
        backend.preparation = Some(Arc::new(move |_, _| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            crate::agent::TurnAdmissionSnapshot {
                mode_def: None,
                prompt_inputs: None,
                bindings: Arc::default(),
            }
        }));
        let (handle, task) = spawn(backend);
        let events = handle.subscribe_events();
        let (presentation_tx, presentation) = flume::unbounded();
        let ticket = handle
            .submit(
                input("pending"),
                Some(EventSender::new(presentation_tx)),
                "pending".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        entered_rx.recv_async().await.unwrap();
        let second = clear.then(|| {
            handle
                .submit(
                    input("second"),
                    None,
                    "second".into(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap()
        });
        let stale_rx = handle
            .checkpoints()
            .signal(ActorCheckpoint::StalePreparation);
        let (retired, publish) = handle
            .checkpoints()
            .pause(ActorCheckpoint::AfterFinalizationRetire);
        let actor = handle.clone();
        let turn_id = ticket.turn_id();
        let cancellation = std::thread::spawn(move || {
            if clear {
                assert_eq!(actor.clear(), 2);
            } else if remove_index {
                actor.remove(turn_id).unwrap();
            } else {
                actor.cancel_turn(turn_id).unwrap();
            }
        });
        retired.recv_async().await.unwrap();
        assert!(ticket.peek_result().is_none());
        assert!(presentation.is_empty());
        assert!(events.is_empty());
        if close {
            handle.close();
        } else {
            assert_eq!(handle.clear(), 0);
        }
        assert!(events.is_empty());
        publish.send(()).unwrap();
        cancellation.join().unwrap();
        let outcome = ticket.wait().await;
        assert!(matches!(
            outcome,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert!(matches!(
            presentation.try_recv().unwrap().event,
            AgentEvent::TurnOutcome(delivered) if delivered == outcome
        ));
        assert!(presentation.is_empty());
        assert!(matches!(
            events.try_recv().unwrap(),
            super::ActorEvent::End { result, .. } if result.outcome == outcome
        ));
        if let Some(second) = second {
            let second_outcome = second.wait().await;
            assert!(matches!(
                second_outcome,
                TurnOutcome::Cancelled {
                    reason: TurnCancellationReason::User,
                    ..
                }
            ));
            assert!(
                matches!(events.try_recv().unwrap(), super::ActorEvent::End { result, .. }
                if result.outcome == second_outcome)
            );
        }
        let transition = events.try_recv().unwrap();
        if close {
            assert!(matches!(transition, super::ActorEvent::Close { .. }));
        } else {
            assert!(
                matches!(transition, super::ActorEvent::Idle { agent_id, .. } if agent_id == handle.agent_id())
            );
        }
        assert!(events.is_empty());
        release_tx.send(()).unwrap();
        stale_rx.recv_async().await.unwrap();
        assert_eq!(observations.entered.load(Ordering::SeqCst), 0);
        assert!(events.is_empty());
        if !close {
            handle.cancel_existing();
            assert_eq!(handle.clear(), 0);
            assert!(events.is_empty());
            handle.close();
            assert!(matches!(
                events.try_recv().unwrap(),
                super::ActorEvent::Close { .. }
            ));
        }
        task.await;
        assert!(events.is_empty());
    });
}

#[test]
fn clearing_pending_work_waits_for_processing_before_idle() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let observations = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let events = handle.subscribe_events();
        let (popped, release) = handle.checkpoints().pause(ActorCheckpoint::AfterPop);
        assert_eq!(handle.processing_turn_id(), None);
        let active = handle
            .submit(
                input("active"),
                None,
                "active".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        popped.recv_async().await.unwrap();
        assert_eq!(handle.processing_turn_id(), Some(active.turn_id()));
        let pending = handle
            .submit(
                input("pending"),
                None,
                "pending".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert_eq!(handle.clear(), 1);
        assert!(matches!(
            pending.wait().await,
            TurnOutcome::Cancelled { .. }
        ));
        assert!(
            matches!(events.try_recv().unwrap(), super::ActorEvent::End { result, .. } if result.outcome.turn_id() == pending.turn_id())
        );
        assert!(events.is_empty());
        release.send(()).unwrap();
        until(|| observations.entered.load(Ordering::SeqCst) == 1).await;
        assert_eq!(handle.processing_turn_id(), Some(active.turn_id()));
        assert!(matches!(
            events.try_recv().unwrap(),
            super::ActorEvent::Start { .. }
        ));
        assert_eq!(handle.clear(), 0);
        assert!(events.is_empty());
        gate.open();
        assert!(matches!(active.wait().await, TurnOutcome::Completed { .. }));
        assert!(matches!(
            events.recv_async().await.unwrap(),
            super::ActorEvent::SubmissionConsumed(_)
        ));
        assert!(matches!(
            events.recv_async().await.unwrap(),
            super::ActorEvent::End { .. }
        ));
        assert!(matches!(
            events.recv_async().await.unwrap(),
            super::ActorEvent::Idle { .. }
        ));
        assert_eq!(handle.processing_turn_id(), None);
        handle.close();
        task.await;
        assert!(matches!(
            events.try_recv().unwrap(),
            super::ActorEvent::Close { .. }
        ));
        assert!(events.is_empty());
    });
}

#[test]
fn queued_turn_keeps_admitted_mode_and_tool_binding() {
    smol::block_on(async {
        let modes = Arc::new(crate::modes::ModeRegistry::builtin());
        let registry = Arc::new(crate::tools::ToolRegistry::new());
        modes
            .define(crate::modes::ModeDefSpec {
                name: "build".into(),
                system_prompt: Some("before".into()),
                ..Default::default()
            })
            .unwrap();
        registry
            .register(
                Arc::new(QueuedTool),
                ToolSource::Lua {
                    plugin: "queued".into(),
                },
            )
            .unwrap();
        let gate = Gate::new();
        let mut backend = ScriptedBackend::gated(Arc::clone(&gate));
        let observations = Arc::clone(&backend.state);
        backend.preparation = Some(Arc::new({
            let modes = Arc::clone(&modes);
            let registry = Arc::clone(&registry);
            move |_, _| crate::agent::TurnAdmissionSnapshot {
                mode_def: Some(Arc::new(modes.current(&AgentMode::Build))),
                prompt_inputs: None,
                bindings: Arc::new(crate::tools::TurnToolBindings::capture(
                    &registry,
                    &crate::tools::LocalTools::default(),
                    None,
                )),
            }
        }));
        let (handle, task) = spawn(backend);
        let first = handle
            .submit(
                input("first"),
                None,
                "first".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| observations.entered.load(Ordering::SeqCst) == 1).await;
        let second = handle
            .submit(
                input("second"),
                None,
                "second".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let barrier = handle.reserve_prepared_operation(None).unwrap();
        assert!(barrier.commit_when_ready(None).await.is_err());
        modes
            .define(crate::modes::ModeDefSpec {
                name: "build".into(),
                system_prompt: Some("after".into()),
                ..Default::default()
            })
            .unwrap();
        registry.clear_plugin("queued");
        gate.open();
        assert!(matches!(first.wait().await, TurnOutcome::Completed { .. }));
        assert!(matches!(second.wait().await, TurnOutcome::Completed { .. }));
        assert_eq!(
            observations.admissions.lock().unwrap().as_slice(),
            &[
                ("first".into(), Some("before".into()), true),
                ("second".into(), Some("before".into()), true),
            ]
        );
        handle.shutdown();
        task.await;
    });
}

#[test]
fn fifo_order_is_strict() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let a = handle
            .submit(input("first"), None, "a".into(), SubmitWhen::Queue.into())
            .unwrap();
        let b = handle
            .submit(input("second"), None, "b".into(), SubmitWhen::Queue.into())
            .unwrap();
        let c = handle
            .submit(input("third"), None, "c".into(), SubmitWhen::Queue.into())
            .unwrap();
        assert_eq!(a.wait().await.turn_id(), a.turn_id());
        assert_eq!(b.wait().await.turn_id(), b.turn_id());
        assert_eq!(c.wait().await.turn_id(), c.turn_id());
        let messages: Vec<String> = state
            .runs
            .lock()
            .unwrap()
            .iter()
            .map(|(_, m)| m.clone())
            .collect();
        assert_eq!(messages, ["first", "second", "third"]);
        handle.close();
        task.await;
    });
}

#[test]
fn exact_wait_and_lookup() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let (handle, task) = spawn(backend);
        let ticket = handle
            .submit(input("work"), None, "w".into(), SubmitWhen::Queue.into())
            .unwrap();
        let outcome = ticket.wait().await;
        assert_eq!(outcome.turn_id(), ticket.turn_id());
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));

        // Lookup by id and exact wait by id agree.
        assert_eq!(handle.outcome(ticket.turn_id()), Some(outcome.clone()));
        assert_eq!(
            handle.wait_outcome(ticket.turn_id()).await.unwrap(),
            outcome
        );

        // Waiting a turn that never existed errors instead of stranding.
        assert!(matches!(
            handle.wait_outcome(crate::types::TurnId::generate()).await,
            Err(ActorError::UnknownTurn(_))
        ));
        handle.close();
        task.await;
    });
}

#[test]
fn subscriptions_after_close_are_disconnected() {
    smol::block_on(async {
        let (handle, task) = spawn(ScriptedBackend::new());
        handle.close();
        task.await;
        assert!(handle.subscribe_events().recv_async().await.is_err());
        assert!(
            handle
                .subscribe_config_commits()
                .recv_async()
                .await
                .is_err()
        );
    });
}

#[test_case::test_case(false, false; "headless_drains")]
#[test_case::test_case(true, false; "submit_releases_fifo")]
#[test_case::test_case(true, true; "cancel_discards")]
fn queued_input_after_failure(hold_input: bool, cancel: bool) {
    const FIRST: &str = "first";
    const SECOND: &str = "second";
    const THIRD: &str = "third";
    const NEXT: &str = "next";
    smol::block_on(async {
        let gate = Gate::new();
        let mut backend = ScriptedBackend::failing_setup();
        backend.gate = Some(Arc::clone(&gate));
        backend.hold_input = hold_input;
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let admit = |text| {
            actor
                .submit(
                    input(text),
                    None,
                    String::new(),
                    super::TurnAdmissionOptions {
                        when: SubmitWhen::Queue,
                        provenance: TurnProvenance {
                            origin: TurnOrigin::User,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .unwrap()
        };
        let first = admit(FIRST);
        let queued = [admit(SECOND), admit(THIRD)];
        gate.open();
        assert!(matches!(first.wait().await, TurnOutcome::Failed { .. }));
        if hold_input {
            assert!(actor.input_held());
            assert!(actor.runtime_barrier().await.unwrap().is_quiescent());
            assert_eq!(actor.snapshot().queued, queued.len());
            assert!(
                queued
                    .iter()
                    .all(|ticket| actor.outcome(ticket.turn_id()).is_none())
            );
        }
        if cancel {
            actor.cancel_local(0);
            for ticket in queued {
                assert!(matches!(
                    ticket.wait().await,
                    TurnOutcome::Cancelled {
                        reason: TurnCancellationReason::User,
                        ..
                    }
                ));
            }
            assert_eq!(state.runs.lock().unwrap().len(), 1);
        } else {
            let next = admit(NEXT);
            for ticket in queued.into_iter().chain([next]) {
                assert!(matches!(ticket.wait().await, TurnOutcome::Completed { .. }));
            }
            let runs = state.runs.lock().unwrap();
            assert_eq!(
                runs.iter()
                    .map(|(_, text)| text.as_str())
                    .collect::<Vec<_>>(),
                [FIRST, SECOND, THIRD, NEXT]
            );
        }
        assert!(!actor.input_held());
        actor.close();
        task.await;
    });
}

#[test]
fn failed_actor_is_reusable() {
    smol::block_on(async {
        let backend = ScriptedBackend::failing_setup();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let (sink, delivered) = flume::unbounded();
        let a = handle
            .submit(
                input("one"),
                Some(EventSender::new(sink)),
                "a".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        // The actor synthesizes and delivers exactly one Failed outcome,
        // stamped with the admitted work so frontends can fence on it.
        let outcome = a.wait().await;
        assert!(matches!(outcome, TurnOutcome::Failed { num_turns: 0, .. }));
        let terminals: Vec<_> = delivered.try_iter().collect();
        assert!(matches!(
            terminals.as_slice(),
            [Envelope { event: AgentEvent::TurnOutcome(TurnOutcome::Failed { .. }), identity: Some(identity), .. }]
                if identity.turn_id() == Some(a.turn_id())
        ));

        // Reuse: the second turn succeeds.
        let b = handle
            .submit(input("two"), None, "b".into(), SubmitWhen::Queue.into())
            .unwrap();
        assert!(matches!(b.wait().await, TurnOutcome::Completed { .. }));
        assert_eq!(state.runs.lock().unwrap().len(), 2);
        handle.close();
        task.await;
    });
}

#[test]
fn close_drains_queued_turns_and_cancels_active_with_closed_reason() {
    smol::block_on(async {
        let backend = CancellableBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let t1 = handle
            .submit(
                input("running"),
                None,
                "t1".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let t2 = handle
            .submit(input("queued"), None, "t2".into(), SubmitWhen::Queue.into())
            .unwrap();
        let (tx, rx) = flume::unbounded();
        let t3 = handle
            .submit(
                input("queued-with-sink"),
                Some(EventSender::new(tx)),
                "t3".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();

        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        handle.close();

        // Queued turns terminalize with the Closed reason and their tickets
        // resolve; the one with a sink gets exactly one delivery.
        assert!(matches!(
            t2.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::Closed,
                ..
            }
        ));
        assert!(matches!(
            t3.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::Closed,
                ..
            }
        ));
        let events: Vec<_> = rx.drain().collect();
        assert_eq!(
            events.len(),
            1,
            "each queued turn delivers its outcome exactly once"
        );

        // The active run was cancelled with Closed (reason-before-abort).
        assert!(matches!(
            t1.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::Closed,
                ..
            }
        ));
        assert_eq!(handle.snapshot().queued, 0);
        task.await;
    });
}

#[test]
fn cancel_all_is_reusable() {
    smol::block_on(async {
        let backend = CancellableBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let t1 = handle
            .submit(
                input("running"),
                None,
                "t1".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        // Status leaves Idle at pop; only the backend entering guarantees
        // t1, not t3, is the run that blocks until cancelled.
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;

        handle
            .submit(
                input("root"),
                None,
                "r1".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        let t2 = handle
            .submit(input("queued"), None, "t2".into(), SubmitWhen::Queue.into())
            .unwrap();

        handle.cancel_existing();

        // Queued admitted turn terminalized with User; root dropped silently.
        assert!(matches!(
            t2.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert_eq!(handle.snapshot().queued, 0);

        // The active run reads the User reason from its reasoned token.
        assert!(matches!(
            t1.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert_eq!(
            handle.snapshot().lifecycle,
            ActorLifecycle::Open,
            "cancel_all keeps the actor open"
        );

        // The actor stayed open: a new turn runs normally.
        let t3 = handle
            .submit(input("after"), None, "t3".into(), SubmitWhen::Queue.into())
            .unwrap();
        assert!(matches!(t3.wait().await, TurnOutcome::Completed { .. }));
        handle.close();
        task.await;
    });
}

#[test]
fn cancel_existing_catches_turn_between_pop_and_active_install() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let (popped, release) = handle.checkpoints().pause(ActorCheckpoint::AfterPop);
        let cancelled = handle
            .submit(
                input("cancelled"),
                None,
                "cancelled".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();

        popped.recv_async().await.unwrap();
        handle.cancel_existing();
        release.send(()).unwrap();

        assert!(matches!(
            cancelled.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert_eq!(state.entered.load(Ordering::SeqCst), 0);

        let surviving = handle
            .submit(
                input("surviving"),
                None,
                "surviving".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert!(matches!(
            surviving.wait().await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(state.entered.load(Ordering::SeqCst), 1);
        handle.close();
        task.await;
    });
}

#[test]
fn compact_keeps_admitted_policy() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        handle.push_compact(1, None).unwrap();
        let change = handle.reserve_prepared_operation(None).unwrap();
        change
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        until(|| state.compact_policies.lock().unwrap().len() == 1).await;
        assert_eq!(
            state.compact_policies.lock().unwrap().as_slice(),
            &[(Some(false), 0)]
        );
        handle.shutdown();
        task.await;
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CompactPath {
    IdleCompleted,
    IdleFailed,
    EarlyCancel,
    Drain,
    Removal,
    Precancel,
    Extraction,
    ExtractionCancelled,
}

/// Every way a queued compaction ends settles it exactly once: one
/// `CompactionDone` with the status its handle resolves to, a completed one
/// only after its replacement is published, and a failed one's spend charged
/// once to the actor.
#[test_case::test_case(CompactPath::IdleCompleted, CompactionStatus::Completed; "idle")]
#[test_case::test_case(CompactPath::IdleFailed, CompactionStatus::Failed; "failed_compaction_usage_rolled_up_once")]
#[test_case::test_case(CompactPath::EarlyCancel, CompactionStatus::Cancelled; "early_cancel")]
#[test_case::test_case(CompactPath::Drain, CompactionStatus::Cancelled; "drain")]
#[test_case::test_case(CompactPath::Removal, CompactionStatus::Cancelled; "removal")]
#[test_case::test_case(CompactPath::Precancel, CompactionStatus::Cancelled; "precancel")]
#[test_case::test_case(CompactPath::Extraction, CompactionStatus::Completed; "extraction")]
#[test_case::test_case(CompactPath::ExtractionCancelled, CompactionStatus::Cancelled; "extracted_compact_cancels_alone")]
fn compaction_done_emitted_once_per_path(path: CompactPath, expected: CompactionStatus) {
    const RUN: u64 = 1;
    const RUNNING: &str = "running";
    smol::block_on(async {
        let gate = Gate::new();
        let busy = matches!(
            path,
            CompactPath::Drain
                | CompactPath::Removal
                | CompactPath::Extraction
                | CompactPath::ExtractionCancelled
        );
        let backend = if busy {
            ScriptedBackend::gated(Arc::clone(&gate))
        } else {
            ScriptedBackend::new()
        };
        backend.state.compact_replaces.store(true, Ordering::SeqCst);
        backend
            .state
            .compact_fails
            .store(path == CompactPath::IdleFailed, Ordering::SeqCst);
        *backend.state.interrupt_compaction.lock().unwrap() = matches!(
            path,
            CompactPath::Extraction | CompactPath::ExtractionCancelled
        )
        .then_some(true);
        let (extracted, was_extracted) = flume::bounded(1);
        if path == CompactPath::ExtractionCancelled {
            *backend.state.interrupt_awaits_cancel.lock().unwrap() = Some(extracted);
        }
        let (actor, task) = spawn(backend);
        let events = actor.subscribe_events();
        let running = busy.then(|| {
            actor
                .submit(
                    input(RUNNING),
                    None,
                    RUNNING.into(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap()
        });
        if busy {
            until(|| turn_popped(&actor)).await;
        }
        if path == CompactPath::Precancel {
            actor.cancel_correlation(&run_correlation(RUN), TurnCancellationReason::User);
        }
        let paused = (path == CompactPath::EarlyCancel)
            .then(|| actor.checkpoints().pause(ActorCheckpoint::AfterPop));
        let handle = actor.push_compact(RUN, None).unwrap();
        match path {
            CompactPath::EarlyCancel => {
                let (popped, release) = paused.unwrap();
                popped.recv_async().await.unwrap();
                actor.cancel_existing();
                release.send(()).unwrap();
            }
            CompactPath::Drain => actor.cancel_existing(),
            CompactPath::Removal => {
                assert!(
                    actor
                        .remove_pending_compact(handle.operation_id())
                        .is_some()
                );
            }
            CompactPath::Extraction => gate.open(),
            CompactPath::ExtractionCancelled => {
                gate.open();
                was_extracted.recv_async().await.unwrap();
                actor.cancel_compaction(&handle);
            }
            _ => {}
        }
        let outcome = handle.wait().await;
        assert_eq!(outcome.status(), expected);
        if expected == CompactionStatus::Completed {
            assert_eq!(
                actor
                    .committed_history()
                    .last()
                    .unwrap()
                    .first_text_content(),
                Some(COMPACTED)
            );
        }
        gate.open();
        if let Some(running) = running {
            let outcome = running.wait().await;
            if path == CompactPath::ExtractionCancelled {
                assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            }
        }
        actor.runtime_barrier().await.unwrap();
        let settled: Vec<_> = events
            .try_iter()
            .filter_map(|event| match event {
                ActorEvent::CompactionDone {
                    status, messages, ..
                } => Some((status, messages)),
                _ => None,
            })
            .collect();
        let installed = (expected == CompactionStatus::Completed)
            .then(|| Arc::new(vec![Message::user(COMPACTED.into())]));
        assert_eq!(settled, [(expected, installed)]);
        if !busy {
            let spent = if path == CompactPath::IdleFailed {
                COMPACT_USAGE
            } else {
                TokenUsage::default()
            };
            assert_eq!(actor.snapshot().cumulative_usage, spent);
        }
        actor.shutdown();
        task.await;
    });
}

#[test]
fn cancel_existing_catches_compact_between_pop_and_backend_entry() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let events = handle.subscribe_events();
        let (popped, release) = handle.checkpoints().pause(ActorCheckpoint::AfterPop);
        handle.push_compact(1, None).unwrap();

        popped.recv_async().await.unwrap();
        handle.cancel_existing();
        release.send(()).unwrap();
        until(|| handle.snapshot().queued == 0).await;
        assert_eq!(state.compacts.load(Ordering::SeqCst), 0);
        let ended = loop {
            if let ActorEvent::CompactionDone { status, .. } = events.recv_async().await.unwrap() {
                break status;
            }
        };
        assert_eq!(ended, CompactionStatus::Cancelled);

        handle.push_compact(2, None).unwrap();
        until(|| state.compacts.load(Ordering::SeqCst) == 1).await;
        handle.close();
        task.await;
    });
}

#[test]
fn cancel_turn_catches_exact_turn_between_pop_and_active_install() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        assert!(matches!(
            handle.cancel_turn(crate::types::TurnId::generate()),
            Err(ActorError::UnknownTurn(_))
        ));

        let (popped, release) = handle.checkpoints().pause(ActorCheckpoint::AfterPop);
        let cancelled = handle
            .submit(
                input("cancelled"),
                None,
                "same-correlation".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let cancelled_id = cancelled.turn_id();
        popped.recv_async().await.unwrap();
        handle.cancel_turn(cancelled_id).unwrap();
        release.send(()).unwrap();

        assert!(matches!(
            cancelled.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert_eq!(state.entered.load(Ordering::SeqCst), 0);
        assert!(matches!(
            handle.cancel_turn(cancelled_id),
            Err(ActorError::UnknownTurn(id)) if id == cancelled_id
        ));

        let surviving = handle
            .submit(
                input("surviving"),
                None,
                "same-correlation".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert!(matches!(
            surviving.wait().await,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(state.entered.load(Ordering::SeqCst), 1);
        handle.close();
        task.await;
    });
}

#[test]
fn cancel_turn_terminalizes_only_the_queued_exact_ticket() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let events = handle.subscribe_events();
        let first = handle
            .submit(
                input("first"),
                None,
                "shared".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let second = handle
            .submit(
                input("second"),
                None,
                "shared".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();

        handle.cancel_turn(second.turn_id()).unwrap();
        assert!(matches!(
            second.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert_eq!(state.entered.load(Ordering::SeqCst), 1);
        // The queued turn never popped. Settlement must name the work that was
        // finalized, not the turn still running.
        let settled = handle
            .inner
            .state
            .lock_unpoisoned()
            .settled
            .expect("the cancelled turn settled as work");
        assert_eq!(
            settled.turn_id(),
            Some(second.turn_id()),
            "settlement names the cancelled queued turn"
        );
        gate.open();
        assert!(matches!(first.wait().await, TurnOutcome::Completed { .. }));

        handle.close();
        task.await;
        drop(events);
    });
}

#[test_case::test_case(false, true; "entered_run_closed")]
#[test_case::test_case(true, true; "setup_failure_closed")]
#[test_case::test_case(false, false; "entered_run_idle")]
#[test_case::test_case(true, false; "setup_failure_idle")]
fn terminal_ticket_is_retired_before_notification(setup_failure: bool, close_before_publish: bool) {
    smol::block_on(async {
        let backend = if setup_failure {
            ScriptedBackend::failing_setup()
        } else {
            ScriptedBackend::new()
        };
        let (handle, task) = spawn(backend);
        let (retired, release) = handle
            .checkpoints()
            .pause(ActorCheckpoint::AfterFinalizationRetire);
        let (tx, rx) = flume::unbounded();
        let ticket = handle
            .submit(
                input("work"),
                Some(EventSender::new(tx)),
                "work".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let turn_id = ticket.turn_id();

        let cancel_handle = handle.clone();
        let pending_ticket = ticket.clone();
        let events = handle.subscribe_events();
        let cancel = std::thread::spawn(move || {
            retired.recv().unwrap();
            let result = cancel_handle.cancel_turn(turn_id);
            let pending = pending_ticket.peek_result().is_none();
            let retained = cancel_handle.outcome(turn_id).is_some();
            let presentation_pending = rx.is_empty();
            let idle = cancel_handle.snapshot().status == ActorStatus::Idle;
            if close_before_publish {
                cancel_handle.close();
            }
            let close_pending = !cancel_handle.close_emitted()
                && !events
                    .drain()
                    .any(|event| matches!(event, super::ActorEvent::Close { .. }));
            release.send(()).unwrap();
            assert!(pending && retained && presentation_pending && close_pending && idle);
            (result, rx, events)
        });

        let outcome = ticket.wait().await;
        if setup_failure {
            assert!(matches!(outcome, TurnOutcome::Failed { .. }));
        } else {
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        }
        let (cancel_result, presentation, events) = cancel.join().unwrap();
        assert!(matches!(cancel_result, Err(ActorError::UnknownTurn(id)) if id == turn_id));
        assert!(
            matches!(presentation.recv_async().await.unwrap().event, AgentEvent::TurnOutcome(delivered) if delivered == outcome)
        );
        assert!(presentation.is_empty());
        assert!(
            matches!(events.recv_async().await.unwrap(), super::ActorEvent::End { result, .. } if result.outcome == outcome)
        );
        if close_before_publish {
            task.await;
            assert!(handle.close_emitted());
            assert!(matches!(
                events.try_recv().unwrap(),
                super::ActorEvent::Close { .. }
            ));
            assert!(events.is_empty());
        } else {
            assert_eq!(handle.snapshot().status, ActorStatus::Idle);
            assert!(matches!(
                events.recv_async().await.unwrap(),
                super::ActorEvent::Idle { .. }
            ));
            const NEXT: &str = "next idle turn";
            handle
                .submit(input(NEXT), None, NEXT.into(), SubmitWhen::Idle.into())
                .unwrap()
                .wait()
                .await;
            assert_eq!(ticket.peek().unwrap(), outcome);
            handle.close();
            task.await;
        }
    });
}

#[test_case::test_case(false, false; "completed")]
#[test_case::test_case(true, false; "setup_failure")]
#[test_case::test_case(false, true; "queued_cancel")]
fn ui_terminal_observes_sealed_immutable_result(setup_failure: bool, cancel: bool) {
    smol::block_on(async {
        let backend = if setup_failure {
            ScriptedBackend::failing_setup()
        } else {
            ScriptedBackend::new()
        };
        let (start, ready) = flume::bounded(1);
        let (handle, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(backend),
            None,
            None,
            Some(ready),
        );
        let observed_ticket = Arc::new(Mutex::new(None::<super::TurnTicket>));
        let ticket_slot = Arc::clone(&observed_ticket);
        let observed = Arc::new(AtomicUsize::new(0));
        let observed_count = Arc::clone(&observed);
        let (tx, rx) = flume::unbounded();
        let sender = EventSender::new(tx).with_observer(move |event| {
            if let AgentEvent::TurnOutcome(outcome) = event {
                let ticket = ticket_slot.lock().unwrap().clone().unwrap();
                let sealed = ticket.peek_result().expect("UI terminal preceded sealing");
                assert_eq!(&sealed.outcome, outcome);
                ticket.output().append_text("late text");
                ticket
                    .output()
                    .append_output(Value::String("late output".into()));
                let unchanged = ticket.peek_result().unwrap();
                assert_eq!(unchanged.text, sealed.text);
                assert_eq!(unchanged.output, sealed.output);
                observed_count.fetch_add(1, Ordering::SeqCst);
            }
        });
        let ticket = handle
            .submit(
                input("work"),
                Some(sender),
                "work".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        *observed_ticket.lock().unwrap() = Some(ticket.clone());
        if cancel {
            handle.cancel_turn(ticket.turn_id()).unwrap();
        }
        start.send(()).unwrap();
        ticket.wait().await;
        assert_eq!(observed.load(Ordering::SeqCst), 1);
        assert_eq!(rx.drain().count(), 1);
        handle.close();
        task.await;
    });
}

#[test]
fn entered_run_is_never_emitted_twice() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let (handle, task) = spawn(backend);
        let (tx, rx) = flume::unbounded();
        let ticket = handle
            .submit(
                input("work"),
                Some(EventSender::new(tx)),
                "w".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        ticket.wait().await;
        assert!(matches!(
            rx.try_recv().unwrap().event,
            AgentEvent::TurnOutcome(_)
        ));
        assert!(rx.is_empty());
        assert!(handle.outcome(ticket.turn_id()).is_some());

        // Close after completion does not re-emit either.
        handle.close();
        assert_eq!(rx.drain().count(), 0);
        task.await;
    });
}

#[test]
fn event_sink_failure_still_retains() {
    smol::block_on(async {
        let backend = ScriptedBackend::failing_setup();
        let (handle, task) = spawn(backend);
        let (tx, rx) = flume::unbounded();
        drop(rx); // receiver dropped before admission so delivery fails
        let ticket = handle
            .submit(
                input("work"),
                Some(EventSender::new(tx)),
                "w".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let outcome = ticket.wait().await;
        assert!(matches!(outcome, TurnOutcome::Failed { .. }));
        assert!(
            handle.outcome(ticket.turn_id()).is_some(),
            "outcome retained despite sink failure"
        );
        handle.close();
        task.await;
    });
}

async fn managed_actor(
    backend: ScriptedBackend,
    start: Option<flume::Receiver<()>>,
) -> (AgentManagerHandle, AgentActorHandle) {
    let manager = AgentManagerHandle::new(Default::default()).unwrap();
    let config = Some(super::EffectiveAgentConfig::new(
        policy(false),
        AgentMode::Build,
    ));
    let factory = |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(backend));
    let root = match start {
        Some(start) => {
            manager
                .create_root_deferred_with_config(config, Vec::new(), None, factory, start)
                .await
        }
        None => {
            manager
                .create_root_with_config(config, Vec::new(), None, factory)
                .await
        }
    }
    .unwrap();
    (manager, root.actor().unwrap())
}

fn admission_scope(
    journal: &SessionJournal,
    agent: AgentId,
    expected: &[(TurnId, StoredTurnOrigin)],
) -> StoredScopeState {
    let snapshot = journal.snapshot();
    let admissions: Vec<_> = snapshot
        .state
        .iter()
        .filter(|record| record.agent == Some(agent))
        .filter_map(|record| match &record.change {
            StateChange::Admitted { turn, origin } => Some((*turn, origin.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(admissions, expected);
    snapshot
        .fold()
        .unwrap()
        .scopes
        .remove(&Some(agent))
        .unwrap()
}

#[test_case::test_case(TurnOrigin::User, false; "user_submission")]
#[test_case::test_case(TurnOrigin::Plugin, false; "plugin_submission")]
#[test_case::test_case(TurnOrigin::Internal, false; "internal_submission")]
#[test_case::test_case(TurnOrigin::User, true; "user_admission")]
#[test_case::test_case(TurnOrigin::Plugin, true; "plugin_admission")]
#[test_case::test_case(TurnOrigin::Internal, true; "internal_admission")]
fn managed_ticket_journals_origin_once_and_join_adds_no_admission(
    origin: TurnOrigin,
    direct: bool,
) {
    smol::block_on(async {
        const INITIAL: &str = "initial journaled input";
        const JOINED: &str = "joined journaled input";
        const PLUGIN: &str = "admission-plugin";
        const GENERATION: u64 = 7;
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (manager, actor) = managed_actor(backend, None).await;
        let journal = manager.journal();
        let provenance = TurnProvenance {
            plugin: (origin == TurnOrigin::Plugin).then(|| PLUGIN.into()),
            plugin_generation: (origin == TurnOrigin::Plugin).then_some(GENERATION),
            origin: origin.clone(),
            source_agent: Some(AgentId::generate()),
            source_turn: Some(TurnId::generate()),
        };
        let options = super::TurnAdmissionOptions {
            when: if direct {
                SubmitWhen::Queue
            } else {
                SubmitWhen::Join
            },
            provenance: provenance.clone(),
            ..Default::default()
        };
        let ticket = actor
            .submit(input(INITIAL), None, INITIAL.into(), options)
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let expected = [(ticket.turn_id(), StoredTurnOrigin::from(origin))];
        let admitted = admission_scope(&journal, actor.agent_id(), &expected);
        assert_eq!(admitted.admitted, expected.clone().into());
        assert!(admitted.results.is_empty());
        if !direct {
            let joined = actor
                .submit(input(JOINED), None, JOINED.into(), Default::default())
                .unwrap();
            assert_eq!(joined.turn_id(), ticket.turn_id());
            assert_eq!(joined.provenance(), &provenance);
            let after_join = admission_scope(&journal, actor.agent_id(), &expected);
            assert_eq!(after_join.admitted, admitted.admitted);
            assert_eq!(after_join.results, admitted.results);
        }
        gate.open();
        let result = ticket.wait_result().await;
        assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
        assert_eq!(result.provenance, provenance);
        journal
            .wait_terminal_conversion(actor.agent_id(), ticket.turn_id())
            .await
            .unwrap();
        let settled = admission_scope(&journal, actor.agent_id(), &expected);
        assert!(settled.admitted.is_empty());
        assert_eq!(settled.results.len(), 1);
        assert_eq!(settled.results[0].0, ticket.turn_id());
        assert_eq!(
            settled.results[0].1.provenance,
            StoredTurnProvenance::from(provenance)
        );
        assert_eq!(state.runs.lock().unwrap().len(), 1);
        let folds = state.folds.lock().unwrap().clone();
        assert_eq!(
            folds,
            if direct {
                Vec::new()
            } else {
                vec![JOINED.to_owned()]
            }
        );
        manager.shutdown(HANG_GUARD).await;
        admission_scope(&journal, actor.agent_id(), &expected);
    });
}

#[test_case::test_case(TurnOrigin::User; "user")]
#[test_case::test_case(TurnOrigin::Plugin; "plugin")]
#[test_case::test_case(TurnOrigin::Internal; "internal")]
fn managed_queued_cancellation_keeps_admission_and_terminal_origin(origin: TurnOrigin) {
    smol::block_on(async {
        const QUEUED: &str = "cancel before execution";
        let (start, wait) = flume::bounded(1);
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (manager, actor) = managed_actor(backend, Some(wait)).await;
        let journal = manager.journal();
        let provenance = TurnProvenance {
            origin: origin.clone(),
            ..Default::default()
        };
        let ticket = actor
            .submit(
                input(QUEUED),
                None,
                QUEUED.into(),
                super::TurnAdmissionOptions {
                    when: SubmitWhen::Queue,
                    provenance: provenance.clone(),
                    ..Default::default()
                },
            )
            .unwrap();
        let expected = [(ticket.turn_id(), StoredTurnOrigin::from(origin))];
        let admitted = admission_scope(&journal, actor.agent_id(), &expected);
        assert_eq!(admitted.admitted, expected.clone().into());
        assert!(admitted.results.is_empty());
        assert_eq!(actor.snapshot().queued, 1);
        actor.cancel_turn(ticket.turn_id()).unwrap();
        let result = ticket.wait_result().await;
        assert!(matches!(
            result.outcome,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert_eq!(result.provenance, provenance);
        journal
            .wait_terminal_conversion(actor.agent_id(), ticket.turn_id())
            .await
            .unwrap();
        let settled = admission_scope(&journal, actor.agent_id(), &expected);
        assert!(settled.admitted.is_empty());
        assert_eq!(settled.results.len(), 1);
        assert_eq!(settled.results[0].0, ticket.turn_id());
        assert_eq!(
            settled.results[0].1.provenance,
            StoredTurnProvenance::from(provenance)
        );
        start.send(()).unwrap();
        manager.shutdown(HANG_GUARD).await;
        assert_eq!(state.entered.load(Ordering::SeqCst), 0);
        assert!(state.runs.lock().unwrap().is_empty());
        admission_scope(&journal, actor.agent_id(), &expected);
    });
}

#[test]
fn managed_prepared_turn_journals_internal_admission_only_at_commit() {
    smol::block_on(async {
        const PREPARED: &str = "prepared journaled input";
        let (start, wait) = flume::bounded(1);
        let (manager, actor) = managed_actor(ScriptedBackend::new(), Some(wait)).await;
        let journal = manager.journal();
        let operation = actor
            .reserve_prepared_operation(Some(super::PreparedTurn {
                input: input(PREPARED),
                event_sender: None,
                correlation: PREPARED.into(),
            }))
            .unwrap();
        let reserved = admission_scope(&journal, actor.agent_id(), &[]);
        assert!(reserved.admitted.is_empty());
        assert!(reserved.results.is_empty());
        let ticket = operation
            .commit_when_ready(None)
            .await
            .unwrap()
            .ticket
            .unwrap();
        let expected = [(ticket.turn_id(), StoredTurnOrigin::Internal)];
        let admitted = admission_scope(&journal, actor.agent_id(), &expected);
        assert_eq!(admitted.admitted, expected.clone().into());
        assert!(admitted.results.is_empty());
        assert_eq!(ticket.provenance(), &TurnProvenance::default());
        start.send(()).unwrap();
        let result = ticket.wait_result().await;
        assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
        assert_eq!(result.provenance, TurnProvenance::default());
        journal
            .wait_terminal_conversion(actor.agent_id(), ticket.turn_id())
            .await
            .unwrap();
        let settled = admission_scope(&journal, actor.agent_id(), &expected);
        assert!(settled.admitted.is_empty());
        assert_eq!(settled.results.len(), 1);
        assert_eq!(settled.results[0].0, ticket.turn_id());
        assert_eq!(
            settled.results[0].1.provenance,
            StoredTurnProvenance::from(result.provenance)
        );
        manager.shutdown(HANG_GUARD).await;
        admission_scope(&journal, actor.agent_id(), &expected);
    });
}

#[test]
fn managed_child_result_continuation_journals_one_internal_admission() {
    smol::block_on(async {
        const CHILD: &str = "child result for journaled continuation";
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (manager, actor) = managed_actor(backend, None).await;
        let journal = manager.journal();
        let events = actor.subscribe_events();
        let child_turn = TurnId::generate();
        manager
            .deliver(
                actor.agent_id(),
                Arc::new(ChildDelivery {
                    label: None,
                    result: super::TurnResult {
                        outcome: TurnOutcome::cancelled(
                            AgentId::generate(),
                            child_turn,
                            TokenUsage::default(),
                            0,
                            TurnCancellationReason::User,
                        ),
                        text: CHILD.into(),
                        output: Vec::new(),
                        provenance: TurnProvenance {
                            origin: TurnOrigin::Plugin,
                            ..Default::default()
                        },
                        duration_ms: 0,
                        background_calls: Vec::new(),
                    },
                }),
            )
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let turn = actor.snapshot().active_turn.unwrap();
        assert_ne!(turn, child_turn);
        let ticket = actor.turn_ticket(turn).unwrap();
        let expected = [(turn, StoredTurnOrigin::Internal)];
        until(|| journal.pending_revision().is_none()).await;
        let admitted = admission_scope(&journal, actor.agent_id(), &expected);
        assert_eq!(admitted.admitted, expected.clone().into());
        assert!(admitted.results.is_empty());
        assert_eq!(ticket.provenance(), &TurnProvenance::default());
        gate.open();
        let result = ticket.wait_result().await;
        assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
        assert_eq!(result.provenance, TurnProvenance::default());
        journal
            .wait_terminal_conversion(actor.agent_id(), turn)
            .await
            .unwrap();
        let settled = admission_scope(&journal, actor.agent_id(), &expected);
        assert!(settled.admitted.is_empty());
        assert_eq!(settled.results.len(), 1);
        assert_eq!(settled.results[0].0, turn);
        assert_eq!(
            settled.results[0].1.provenance,
            StoredTurnProvenance::from(result.provenance)
        );
        assert_eq!(
            delivery_statuses(&events),
            vec![
                DeliveryStatus::Accepted,
                DeliveryStatus::Executed {
                    parent_turn_id: turn
                }
            ]
        );
        assert_eq!(state.entered.load(Ordering::SeqCst), 1);
        manager.shutdown(HANG_GUARD).await;
        admission_scope(&journal, actor.agent_id(), &expected);
    });
}

#[test_case::test_case(false, false; "matching_plugin")]
#[test_case::test_case(true, false; "different_origin")]
#[test_case::test_case(false, true; "reloaded_plugin")]
fn shared_submission_retains_execution_provenance(
    origin_boundary: bool,
    generation_boundary: bool,
) {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let provenance = super::TurnProvenance {
            origin: super::TurnOrigin::Plugin,
            plugin: Some("plugin".into()),
            plugin_generation: Some(1),
            ..Default::default()
        };
        let ticket = actor
            .submit(
                input("active"),
                None,
                "active".into(),
                super::TurnAdmissionOptions {
                    provenance: provenance.clone(),
                    ..Default::default()
                },
            )
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let mut queued = provenance.clone();
        if origin_boundary {
            queued.origin = super::TurnOrigin::User;
        }
        if generation_boundary {
            queued.plugin_generation = Some(2);
        }
        actor
            .submit(
                input("queued"),
                None,
                "queued".into(),
                super::TurnAdmissionOptions {
                    provenance: queued.clone(),
                    ..Default::default()
                },
            )
            .unwrap();
        gate.open();
        ticket.wait().await;
        until(|| !actor.has_pending_work()).await;
        assert_eq!(state.runs.lock().unwrap().len(), 1);
        assert_eq!(state.folds.lock().unwrap().as_slice(), ["queued"]);
        assert_eq!(ticket.provenance(), &provenance);
        actor.close();
        task.await;
    });
}

#[test]
fn root_folds_into_active_turn_with_no_orphan() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let main = handle
            .submit(
                input("main"),
                None,
                "m".into(),
                super::TurnAdmissionOptions {
                    provenance: super::TurnProvenance {
                        origin: super::TurnOrigin::User,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
        // The backend drains accepted instructions only after the gate opens.
        until(|| state.entered.load(Ordering::SeqCst) > 0).await;
        handle
            .submit(
                input("fold-me"),
                None,
                "r1".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        gate.open();
        main.wait().await;

        let runs: Vec<_> = state.runs.lock().unwrap().clone();
        assert_eq!(runs.len(), 1, "root folded, never started as its own turn");
        assert_eq!(runs[0].0, WorkKind::Turn);
        let folds = state.folds.lock().unwrap().clone();
        assert_eq!(folds, ["fold-me"]);

        let snapshot = handle.snapshot();
        assert_eq!(snapshot.queued, 0);
        assert_eq!(
            snapshot.latest.as_ref().map(|o| o.turn_id()),
            Some(main.turn_id())
        );
        assert_eq!(snapshot.status, ActorStatus::Idle);
        handle.close();
        task.await;
    });
}

#[test]
fn permitted_idle_turn_folds_interrupts_like_any_turn() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let guard = handle.prepare_idle().unwrap();
        let approved = handle
            .submit(
                input("approved"),
                None,
                "approved".into(),
                super::TurnAdmissionOptions {
                    provenance: super::TurnProvenance {
                        origin: super::TurnOrigin::User,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
        guard.allow_turn(&approved).unwrap();
        until(|| state.entered.load(Ordering::SeqCst) > 0).await;
        handle
            .submit(
                input("fold-me"),
                None,
                "r1".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        gate.open();
        approved.wait().await;
        assert_eq!(state.folds.lock().unwrap().as_slice(), ["fold-me"]);
        assert_eq!(state.runs.lock().unwrap().len(), 1);
        drop(guard);
        handle.close();
        task.await;
    });
}

#[test]
fn permitted_idle_turn_with_invalid_backend_result_settles_and_releases_actor() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        *backend.outcomes.lock().unwrap() =
            vec![BackendResult::compacted(CompactionOutcome::Completed {
                context_size: 0,
            })];
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let events = handle.subscribe_events();
        let guard = handle.prepare_idle().unwrap();
        let approved = handle
            .submit(
                input("approved"),
                None,
                "approved".into(),
                super::TurnAdmissionOptions {
                    when: SubmitWhen::Queue,
                    provenance: super::TurnProvenance {
                        origin: super::TurnOrigin::User,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
        let later = handle
            .submit(
                input("later"),
                None,
                "later".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        guard.allow_turn(&approved).unwrap();
        assert!(matches!(later.wait().await, TurnOutcome::Completed { .. }));
        let result = approved.wait_result().await;
        assert!(matches!(result.outcome, TurnOutcome::Failed { .. }));
        assert_eq!(handle.outcome(approved.turn_id()), Some(result.outcome));
        assert_eq!(events.drain().filter(|event| matches!(event, super::ActorEvent::End { result, .. } if result.outcome.turn_id() == approved.turn_id())).count(), 1);
        assert_eq!(state.entered.load(Ordering::SeqCst), 2);
        drop(guard);
        handle.close();
        task.await;
    });
}

#[test]
fn permitted_idle_turn_runs_ahead_of_earlier_queued_turn() {
    smol::block_on(async {
        const EARLIER: &str = "earlier";
        const APPROVED: &str = "approved";
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let guard = handle.prepare_idle().unwrap();
        let earlier = handle
            .submit(
                input(EARLIER),
                None,
                EARLIER.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let approved = handle
            .submit(
                input(APPROVED),
                None,
                APPROVED.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        guard.allow_turn(&approved).unwrap();
        earlier.wait().await;
        let order: Vec<_> = state
            .policies
            .lock()
            .unwrap()
            .iter()
            .map(|(message, _, _)| message.clone())
            .collect();
        assert_eq!(order, [APPROVED, EARLIER]);
        drop(guard);
        handle.close();
        task.await;
    });
}

#[test]
fn compact_produces_no_outcome() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let events = handle.subscribe_events();
        handle.push_compact(1, None).unwrap();
        until(|| state.compacts.load(Ordering::SeqCst) == 1).await;
        let snapshot = handle.snapshot();
        assert_eq!(snapshot.latest, None, "compact must not produce an outcome");
        loop {
            match events.recv_async().await.unwrap() {
                super::ActorEvent::Idle {
                    settled: Some(settled),
                    ..
                } => {
                    assert!(
                        matches!(settled.kind, super::ActorWorkKind::Compact { .. }),
                        "the compact settlement names the compact"
                    );
                    break;
                }
                super::ActorEvent::Idle { settled: None, .. } => {
                    panic!("the compact settlement must carry its identity");
                }
                _ => {}
            }
        }
        handle.close();
        task.await;
    });
}

#[test]
fn compact_settles_after_a_turn_cancelled_while_it_ran() {
    smol::block_on(async {
        let (handle, task) = spawn(ScriptedBackend::new());
        let events = handle.subscribe_events();
        let (popped, release) = handle.checkpoints().pause(ActorCheckpoint::AfterPop);
        handle.push_compact(1, None).unwrap();
        popped.recv_async().await.unwrap();
        let queued = handle
            .submit(input("queued"), None, "q".into(), SubmitWhen::Queue.into())
            .unwrap();
        handle.cancel_turn(queued.turn_id()).unwrap();
        assert!(matches!(queued.wait().await, TurnOutcome::Cancelled { .. }));
        release.send(()).unwrap();
        let settled = loop {
            if let super::ActorEvent::Idle { settled, .. } = events.recv_async().await.unwrap() {
                break settled;
            }
        };
        assert!(
            settled.is_some_and(|settled| matches!(
                settled.kind,
                super::ActorWorkKind::Compact { .. }
            )),
            "the last work to settle was the compact: {settled:?}"
        );
        handle.close();
        task.await;
    });
}

fn bare_admission(
    actor: &AgentActorHandle,
    turn_id: TurnId,
    presentation: u64,
) -> super::TurnAdmission {
    super::TurnAdmission {
        turn_id,
        input: None,
        event_sender: None,
        correlation: String::new(),
        work: crate::ActorWorkIdentity::new(
            actor.agent_id(),
            crate::ActorWorkKind::Turn {
                operation_id: presentation,
                turn_id,
            },
            presentation,
        ),
        generation: 0,
        policy: None,
        ticket: crate::TurnTicket::new(turn_id, actor.identity()),
        admission: None,
    }
}

#[test]
fn duplicate_finalize_keeps_the_first_settled_identity() {
    let (actor, task) = AgentActorHandle::spawn(
        AgentId::generate(),
        Vec::new(),
        None,
        Box::new(ScriptedBackend::new()),
    );
    let events = actor.subscribe_events();
    let settle = |turn_id: TurnId, presentation: u64| {
        super::finalize::retire_and_publish(
            &actor.inner,
            turn_id,
            super::cancelled_outcome(actor.agent_id(), turn_id, TurnCancellationReason::User),
            &bare_admission(&actor, turn_id, presentation),
            false,
            false,
            true,
        );
    };
    let reconciled = TurnId::generate();
    settle(reconciled, 1);
    // A repeated finalize of already-retired work publishes nothing, so it must
    // not move the settled identity either.
    settle(reconciled, 2);
    let settled: Vec<_> = {
        // The starting runner may report idle in the meantime.
        let state = actor.inner.state.lock_unpoisoned();
        let reported = events.drain().filter_map(|event| match event {
            ActorEvent::Idle { settled, .. } => settled,
            _ => None,
        });
        reported
            .chain(state.settled)
            .map(|settled| settled.presentation_id)
            .collect()
    };
    assert_eq!(
        settled,
        [1],
        "a duplicate finalize keeps the identity that actually settled"
    );
    actor.close();
    smol::block_on(task);
}

#[test_case::test_case("all"; "cancel_all_before_close")]
#[test_case::test_case("turn"; "cancel_turn_before_close")]
#[test_case::test_case("correlation"; "cancel_correlation_before_close")]
fn first_reason_wins_across_sources(source: &str) {
    smol::block_on(async {
        let gate = Gate::new();
        let mut backend = CancellableBackend::new();
        backend.after_cancel = Some(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let ticket = handle
            .submit(input("work"), None, "w".into(), SubmitWhen::Queue.into())
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) > 0).await;
        match source {
            "turn" => handle.cancel_turn(ticket.turn_id()).unwrap(),
            "all" => {
                handle.cancel_existing();
            }
            "correlation" => {
                handle.cancel_correlation("w", TurnCancellationReason::User);
            }
            _ => unreachable!(),
        }
        handle.close();
        assert!(ticket.peek_result().is_none());
        gate.open();
        let outcome = ticket.wait().await;
        assert!(matches!(
            outcome,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        task.await;
    });
}

#[test_case::test_case(false, false; "close")]
#[test_case::test_case(true, false; "shutdown")]
#[test_case::test_case(false, true; "user_cancel_then_close")]
#[test_case::test_case(true, true; "user_cancel_then_shutdown")]
fn close_retains_billed_request_after_active_backend_unwinds(shutdown: bool, user_cancel: bool) {
    smol::block_on(async {
        const USAGE: TokenUsage = TokenUsage {
            input: 23,
            output: 11,
            cache_creation: 7,
            cache_read: 5,
        };
        let gate = Gate::new();
        let (tx, presentation) = flume::unbounded();
        let sender = EventSender::new(tx);
        let mut backend = CancellableBackend::new();
        backend.after_cancel = Some(Arc::clone(&gate));
        backend.billed_request = Some((USAGE, sender.clone()));
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let events = actor.subscribe_events();
        let ticket = actor
            .submit(
                input("active"),
                Some(sender),
                "active".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        assert!(matches!(
            events.try_recv().unwrap(),
            super::ActorEvent::Start { .. }
        ));
        let queued = actor
            .submit(
                input("queued"),
                None,
                "queued".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        if user_cancel {
            actor.cancel_turn(ticket.turn_id()).unwrap();
        }
        let (lifecycle, reason, error) = if shutdown {
            actor.shutdown();
            (
                ActorLifecycle::Shutdown,
                TurnCancellationReason::Shutdown,
                ActorError::Shutdown,
            )
        } else {
            actor.close();
            (
                ActorLifecycle::Closed,
                TurnCancellationReason::Closed,
                ActorError::Closed,
            )
        };
        actor.close();
        actor.shutdown();
        assert_eq!(actor.snapshot().lifecycle, lifecycle);
        assert_eq!(actor.snapshot().active_turn, Some(ticket.turn_id()));
        assert_eq!(
            actor
                .submit(input("late"), None, "late".into(), SubmitWhen::Queue.into())
                .err(),
            Some(error)
        );
        assert!(ticket.peek_result().is_none());
        assert!(
            actor
                .turn_ticket(ticket.turn_id())
                .unwrap()
                .peek_result()
                .is_none()
        );
        assert!(actor.outcome(ticket.turn_id()).is_none());
        assert!(presentation.is_empty());
        let queued_outcome = queued.peek_result().unwrap().outcome;
        assert_eq!(queued_outcome.usage(), TokenUsage::default());
        assert_eq!(queued_outcome.num_turns(), 0);
        assert!(
            matches!(queued_outcome, TurnOutcome::Cancelled { reason: actual, .. } if actual == reason)
        );
        assert!(
            matches!(events.try_recv().unwrap(), super::ActorEvent::End { result, .. } if result.outcome.turn_id() == queued.turn_id())
        );
        let closing_events = actor.subscribe_events();
        assert!(closing_events.is_empty());
        assert!(events.is_empty());
        gate.open();
        let result = ticket.wait_result().await;
        task.await;
        let expected_reason = if user_cancel {
            TurnCancellationReason::User
        } else {
            reason
        };
        assert!(
            matches!(result.outcome, TurnOutcome::Cancelled { reason: actual, .. } if actual == expected_reason)
        );
        assert_eq!(result.outcome.usage(), USAGE);
        assert_eq!(result.outcome.num_turns(), 1);
        assert_eq!(result.outcome.cost(), Some(BILLED_COST));
        assert_eq!(result.outcome.list_cost(), Some(BILLED_LIST_COST));
        assert_eq!(result.text, BILLED_RESPONSE);
        assert_eq!(
            actor.wait_outcome(ticket.turn_id()).await.unwrap(),
            result.outcome
        );
        assert_eq!(
            actor
                .turn_ticket(ticket.turn_id())
                .unwrap()
                .wait_result()
                .await
                .outcome,
            result.outcome
        );
        let snapshot = actor.snapshot();
        assert_eq!(snapshot.lifecycle, lifecycle);
        assert_eq!(snapshot.status, ActorStatus::Idle);
        assert_eq!(snapshot.cumulative_usage, USAGE);
        assert_eq!(snapshot.latest, Some(result.outcome.clone()));
        assert!(
            matches!(presentation.try_recv().unwrap().event, AgentEvent::TurnOutcome(outcome) if outcome == result.outcome)
        );
        assert!(presentation.is_empty());
        for observer in [&events, &closing_events] {
            assert!(
                matches!(observer.try_recv().unwrap(), super::ActorEvent::End { result: end, .. } if end.outcome == result.outcome && end.text == result.text)
            );
            assert!(
                matches!(observer.try_recv().unwrap(), super::ActorEvent::Close { lifecycle: actual, .. } if actual == lifecycle)
            );
            assert!(observer.is_empty());
        }
        assert_eq!(state.entered.load(Ordering::SeqCst), 1);
        assert!(actor.inner.tickets.lock().unwrap().is_empty());
        assert_eq!(actor.inner.outcomes.lock().unwrap().len(), 2);
        assert_eq!(
            actor
                .transcript(super::TranscriptRequest {
                    through_turn: Some(ticket.turn_id()),
                    last_messages: 10,
                    max_bytes: 1024,
                })
                .unwrap()
                .total_messages,
            2
        );
    });
}

#[test]
fn close_rejects_new_admissions() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let (handle, task) = spawn(backend);
        handle.close();
        assert!(matches!(
            handle.submit(input("late"), None, "late".into(), SubmitWhen::Queue.into()),
            Err(ActorError::Closed)
        ));
        assert_eq!(handle.snapshot().lifecycle, ActorLifecycle::Closed);
        task.await;
    });
}

#[test]
fn no_op_policy_update_keeps_generation() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let (handle, task) = spawn(backend);
        let unchanged = policy(false);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                unchanged,
                AgentMode::Build,
            ))
            .unwrap();
        let before = handle.inner.state.lock().unwrap().policy_generation;
        let reservation = handle.reserve_prepared_operation(None).unwrap();
        reservation
            .commit_when_ready(Some(super::ConfigChange::Patch(
                super::ConfigPatch::default(),
            )))
            .await
            .unwrap();
        assert_eq!(handle.inner.state.lock().unwrap().policy_generation, before);
        handle.close();
        task.await;
    });
}

#[test]
fn reserved_policy_orders_admissions_and_failed_updates() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let a = handle
            .submit(input("a"), None, "a".into(), SubmitWhen::Queue.into())
            .unwrap();
        until(|| turn_popped(&handle)).await;
        let options = handle.reserve_prepared_operation(None).unwrap();
        let reservation = handle.reserve_prepared_operation(None).unwrap();
        let next = handle.clone();
        let b = next
            .submit(input("b"), None, "b".into(), SubmitWhen::Queue.into())
            .unwrap();
        assert!(handle.effective_config().is_some_and(|p| !p.fast));
        let options = smol::spawn(options.commit_when_ready(Some(fast_change(true))));
        let reservation = smol::spawn(
            reservation.commit_when_ready(Some(super::ConfigChange::Mode {
                mode: AgentMode::Plan("plan.md".into()),
                mode_def: Some(
                    crate::modes::ModeRegistry::builtin()
                        .current(&AgentMode::Plan("plan.md".into())),
                ),
            })),
        );
        options.await.unwrap();
        reservation.await.unwrap();
        gate.open();
        a.wait().await;
        b.wait().await;
        assert_eq!(
            *state.policies.lock().unwrap(),
            vec![("a".into(), Some(false), 0), ("b".into(), Some(true), 2)]
        );
        assert_eq!(
            handle.effective_config().unwrap().mode,
            AgentMode::Plan("plan.md".into())
        );
        assert_eq!(
            state.modes.lock().unwrap().as_slice(),
            &[
                ("a".into(), Some(AgentMode::Build)),
                ("b".into(), Some(AgentMode::Plan("plan.md".into())))
            ]
        );

        let failed = handle.reserve_prepared_operation(None).unwrap();
        let c = handle
            .submit(input("c"), None, "c".into(), SubmitWhen::Queue.into())
            .unwrap();
        assert!(matches!(
            failed
                .commit_when_ready(Some(super::ConfigChange::Patch(super::ConfigPatch {
                    thinking: Some(makima_providers::ThinkingConfig::Off),
                    toggle_thinking: true,
                    ..Default::default()
                })))
                .await,
            Err(ActorError::InvalidConfig(_))
        ));
        c.wait().await;
        assert_eq!(
            state.policies.lock().unwrap()[2],
            ("c".into(), Some(true), 2)
        );
        handle.close();
        task.await;
    });
}

#[test]
fn compact_uses_fifo_config() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(true),
                AgentMode::Build,
            ))
            .unwrap();
        let reservation = handle.reserve_prepared_operation(None).unwrap();
        handle.push_compact(7, Some("compact".into())).unwrap();
        let snapshot = handle.snapshot();
        assert_eq!(snapshot.queued, 1);
        assert_eq!(
            snapshot.queue,
            [QueueProjection::Compact(Some("compact".into()))]
        );
        reservation
            .commit_when_ready(Some(super::ConfigChange::Mode {
                mode: AgentMode::Plan("pinned-plan.md".into()),
                mode_def: Some(
                    crate::modes::ModeRegistry::builtin()
                        .current(&AgentMode::Plan("pinned-plan.md".into())),
                ),
            }))
            .await
            .unwrap();
        until(|| observed.compacts.load(Ordering::SeqCst) == 1).await;
        assert_eq!(
            observed.compact_policies.lock().unwrap().as_slice(),
            &[(Some(true), 1)]
        );
        assert_eq!(
            observed.compact_modes.lock().unwrap().as_slice(),
            &[Some(AgentMode::Plan("pinned-plan.md".into()))]
        );
        handle.close();
        task.await;
    });
}

#[test]
fn overlapping_reservations_commit_fifo_and_cancel_preserves_pending_policy() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let first = handle.reserve_prepared_operation(None).unwrap();
        let second = handle.reserve_prepared_operation(None).unwrap();
        let second =
            smol::spawn(
                second.commit_when_ready(Some(super::ConfigChange::Mode {
                    mode: AgentMode::Plan("plan.md".into()),
                    mode_def: Some(
                        crate::modes::ModeRegistry::builtin()
                            .current(&AgentMode::Plan("plan.md".into())),
                    ),
                })),
            );
        assert!(!handle.effective_config().unwrap().fast);
        let after = handle
            .submit(
                input("after"),
                None,
                "after".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        first
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        second.await.unwrap();
        after.wait().await;
        assert_eq!(
            state.policies.lock().unwrap()[0],
            ("after".into(), Some(true), 2)
        );
        assert_eq!(
            handle.effective_config().unwrap().mode,
            AgentMode::Plan("plan.md".into())
        );
        let pending = handle.reserve_prepared_operation(None).unwrap();
        let cancelled = handle
            .submit(
                input("cancelled"),
                None,
                "cancelled".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        handle.cancel_existing();
        pending
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        assert!(matches!(
            cancelled.wait().await,
            TurnOutcome::Cancelled { .. }
        ));
        let after_cancel = handle
            .submit(
                input("cancelled"),
                None,
                "cancelled".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert_eq!(after_cancel.wait().await.agent_id(), handle.agent_id());
        handle.close();
        task.await;
    });
}

#[test]
fn cancel_all_preserves_config_changes() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let pending = handle.reserve_prepared_operation(None).unwrap();
        let gate = Gate::new();
        let setter_gate = Arc::clone(&gate);
        let setter = smol::spawn(async move {
            setter_gate.wait().await;
            pending.commit_when_ready(Some(fast_change(true))).await
        });
        let deferred = handle
            .submit(
                input("deferred"),
                None,
                "deferred".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();

        handle.cancel_existing();
        assert!(matches!(
            deferred.wait().await,
            TurnOutcome::Cancelled { .. }
        ));
        assert!(handle.effective_config().is_some_and(|policy| !policy.fast));

        gate.open();
        setter.await.unwrap();
        assert!(handle.effective_config().is_some_and(|policy| policy.fast));

        let next = handle
            .submit(input("next"), None, "next".into(), SubmitWhen::Queue.into())
            .unwrap();
        next.wait().await;
        assert_eq!(
            state.policies.lock().unwrap()[0],
            ("next".into(), Some(true), 1)
        );
        handle.close();
        task.await;
    });
}

#[test]
fn admissions_between_setters_keep_their_fifo_policy() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let first = handle.reserve_prepared_operation(None).unwrap();
        let b = handle
            .submit(input("b"), None, "b".into(), SubmitWhen::Queue.into())
            .unwrap();
        let second = handle.reserve_prepared_operation(None).unwrap();
        let c = handle
            .submit(input("c"), None, "c".into(), SubmitWhen::Queue.into())
            .unwrap();
        let second = smol::spawn(second.commit_when_ready(Some(fast_change(false))));
        assert!(b.peek().is_none());
        first
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        b.wait().await;
        second.await.unwrap();
        c.wait().await;
        assert_eq!(
            *observed.policies.lock().unwrap(),
            vec![("b".into(), Some(true), 1), ("c".into(), Some(false), 2)]
        );
        handle.close();
        task.await;
    });
}

#[test]
fn first_setter_releases_b_while_second_still_blocks_c() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let first = handle.reserve_prepared_operation(None).unwrap();
        let b = handle
            .submit(input("b"), None, "b".into(), SubmitWhen::Queue.into())
            .unwrap();
        let second = handle.reserve_prepared_operation(None).unwrap();
        let c = handle
            .submit(input("c"), None, "c".into(), SubmitWhen::Queue.into())
            .unwrap();
        first
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        b.wait().await;
        assert!(c.peek().is_none());
        assert_eq!(
            *observed.policies.lock().unwrap(),
            vec![("b".into(), Some(true), 1)]
        );
        second
            .commit_when_ready(Some(fast_change(false)))
            .await
            .unwrap();
        c.wait().await;
        assert_eq!(
            *observed.policies.lock().unwrap(),
            vec![("b".into(), Some(true), 1), ("c".into(), Some(false), 2)]
        );
        handle.close();
        task.await;
    });
}

#[test]
fn deferred_work_projects_and_removes_without_orphan_tickets() {
    smol::block_on(async {
        let (handle, task) = spawn(ScriptedBackend::new());
        let reservation = handle.reserve_prepared_operation(None).unwrap();
        let removed = handle
            .submit(
                input("removed"),
                None,
                "removed".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let cleared = handle
            .submit(
                input("cleared"),
                None,
                "cleared".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        handle
            .submit(
                input("root"),
                None,
                "root".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        let snapshot = handle.snapshot();
        assert_eq!(snapshot.queued, snapshot.queue.len());
        assert!(
            snapshot
                .queue
                .contains(&QueueProjection::Turn("removed".into()))
        );
        assert_eq!(
            handle
                .pending_submissions()
                .iter()
                .map(|entry| entry.text.as_str())
                .collect::<Vec<_>>(),
            ["removed", "cleared", "root"]
        );
        handle.remove(removed.turn_id()).unwrap();
        assert!(matches!(
            removed.wait().await,
            TurnOutcome::Cancelled { .. }
        ));
        let submission = handle.pending_submissions().pop().unwrap();
        assert_eq!(
            handle.remove_submission(submission.id).unwrap().text,
            "root"
        );
        assert_eq!(handle.clear(), 1);
        assert!(matches!(
            cleared.wait().await,
            TurnOutcome::Cancelled { .. }
        ));
        assert!(handle.inner.tickets.lock().unwrap().is_empty());
        drop(reservation);
        handle.close();
        task.await;
    });
}

#[test]
fn root_batch_and_interrupt_respect_policy_generation() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let observed = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let active = handle
            .submit(
                input("active"),
                None,
                "active".into(),
                super::TurnAdmissionOptions {
                    provenance: super::TurnProvenance {
                        origin: super::TurnOrigin::User,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
        until(|| observed.entered.load(Ordering::SeqCst) == 1).await;
        for message in ["old", "old too"] {
            handle
                .submit(
                    input(message),
                    None,
                    message.into(),
                    super::TurnAdmissionOptions::default(),
                )
                .unwrap();
        }
        let reservation = handle.reserve_prepared_operation(None).unwrap();
        let reservation = smol::spawn(reservation.commit_when_ready(Some(fast_change(true))));
        handle
            .submit(
                input("new"),
                None,
                "new".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        gate.open();
        active.wait().await;
        reservation.await.unwrap();
        until(|| observed.entered.load(Ordering::SeqCst) == 2).await;
        assert_eq!(
            observed.folds.lock().unwrap().as_slice(),
            &["old", "old too"]
        );
        assert_eq!(observed.policies.lock().unwrap()[0].2, 0);
        assert_eq!(observed.policies.lock().unwrap()[1].2, 1);
        assert_eq!(observed.runs.lock().unwrap()[1].1, "new");
        handle.close();
        task.await;
    });
}

#[test]
fn deferred_roots_keep_setter_order() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let first = handle.reserve_prepared_operation(None).unwrap();
        handle
            .submit(
                input("b"),
                None,
                "b".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        let second = handle.reserve_prepared_operation(None).unwrap();
        handle
            .submit(
                input("c"),
                None,
                "c".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        let second = smol::spawn(second.commit_when_ready(Some(fast_change(false))));
        first
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        second.await.unwrap();
        until(|| observed.entered.load(Ordering::SeqCst) == 2).await;
        assert_eq!(
            *observed.policies.lock().unwrap(),
            vec![("b".into(), Some(true), 1), ("c".into(), Some(false), 2)]
        );
        handle.close();
        task.await;
    });
}

#[test]
fn targeted_cancel_settles_deferred_turn_before_policy_commit() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let reservation = handle.reserve_prepared_operation(None).unwrap();
        let cancelled = handle
            .submit(
                input("cancelled"),
                None,
                "cancelled".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        handle.cancel_turn(cancelled.turn_id()).unwrap();
        assert!(matches!(
            cancelled.wait().await,
            TurnOutcome::Cancelled { .. }
        ));
        reservation
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        assert!(observed.policies.lock().unwrap().is_empty());
        handle.close();
        task.await;
    });
}

#[test]
fn precancelled_deferred_turn_is_cancelled_after_policy_commit() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let reservation = handle.reserve_prepared_operation(None).unwrap();
        handle.cancel_correlation("deferred", TurnCancellationReason::User);
        let ticket = handle
            .submit(
                input("cancelled"),
                None,
                "deferred".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        reservation
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        assert!(matches!(ticket.wait().await, TurnOutcome::Cancelled { .. }));
        assert!(observed.policies.lock().unwrap().is_empty());
        handle.close();
        task.await;
    });
}

#[test]
fn dropped_reservation_releases_async_admission() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let observed = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        handle
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let reservation = handle.reserve_prepared_operation(None).unwrap();
        let ticket = handle
            .submit(
                input("after"),
                None,
                "after".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert!(ticket.peek().is_none());
        drop(reservation);
        ticket.wait().await;
        assert_eq!(
            observed.policies.lock().unwrap()[0],
            ("after".into(), Some(false), 0)
        );
        handle.close();
        task.await;
    });
}

#[test]
fn close_wakes_policy_waiter() {
    smol::block_on(async {
        let (handle, task) = spawn(ScriptedBackend::new());
        let reservation = handle.reserve_prepared_operation(None).unwrap();
        let ticket = handle
            .submit(
                input("after"),
                None,
                "after".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        handle.close();
        let outcome = ticket.wait().await;
        assert!(matches!(
            outcome,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::Closed,
                ..
            }
        ));
        assert_eq!(handle.outcome(ticket.turn_id()), Some(outcome));
        drop(reservation);
        assert!(handle.inner.state.lock().unwrap().operations.is_empty());
        assert!(handle.effective_config().is_none());
        assert!(matches!(
            handle.submit(
                input("after close"),
                None,
                "after close".into(),
                SubmitWhen::Queue.into()
            ),
            Err(ActorError::Closed)
        ));
        task.await;
    });
}

#[test]
fn cancelled_running_turn_does_not_fold_next_generation() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let running = handle
            .submit(
                input("running"),
                None,
                "running".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        handle.cancel_existing();
        handle
            .submit(
                input("new"),
                None,
                "new".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        gate.open();
        running.wait().await;
        until(|| state.entered.load(Ordering::SeqCst) == 2).await;
        assert!(state.folds.lock().unwrap().is_empty());
        assert_eq!(state.runs.lock().unwrap().len(), 2);
        handle.close();
        task.await;
    });
}

#[test]
fn restored_mirror_is_synchronous() {
    smol::block_on(async {
        let mirror = SharedMessages::default();
        let backend = ScriptedBackend::new();
        let (handle, task) = AgentActorHandle::spawn(
            AgentId::generate(),
            vec![Message::user("restored".to_owned())],
            Some(mirror.clone()),
            Box::new(backend),
        );
        // The mirror already contains the restored history before the handle
        // escapes: no yield needed.
        let snapshot = mirror.load_full();
        assert_eq!(snapshot.messages.len(), 1);
        assert!(matches!(
            snapshot.messages[0].content[0],
            ContentBlock::Text { .. }
        ));
        handle.close();
        task.await;
    });
}

#[test]
fn remove_terminalizes_instead_of_stranding() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let (handle, task) = spawn(backend);
        let t1 = handle
            .submit(
                input("running"),
                None,
                "t1".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| turn_popped(&handle)).await;
        let t2 = handle
            .submit(input("queued"), None, "t2".into(), SubmitWhen::Queue.into())
            .unwrap();
        let t3 = handle
            .submit(
                input("also-queued"),
                None,
                "t3".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();

        let removed = handle.remove(t2.turn_id()).unwrap();
        assert!(matches!(
            removed,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert!(matches!(
            t2.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert_eq!(handle.snapshot().queued, 1, "only t3 remains");

        gate.open();
        t1.wait().await;
        t3.wait().await;
        handle.close();
        task.await;
    });
}

/// The runner popped a turn. Its backend may not have entered yet, so a
/// cancel issued now can settle the turn before it runs.
fn turn_popped(handle: &AgentActorHandle) -> bool {
    handle.snapshot().status != ActorStatus::Idle
}

#[test]
fn targeted_cancel_matching_queued_correlation_and_reuse() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let (handle, task) = spawn(backend);
        let t1 = handle
            .submit(input("one"), None, "keep".into(), SubmitWhen::Queue.into())
            .unwrap();
        until(|| turn_popped(&handle)).await;
        let t2 = handle
            .submit(input("two"), None, "drop".into(), SubmitWhen::Queue.into())
            .unwrap();
        let t3 = handle
            .submit(
                input("three"),
                None,
                "keep".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        // Queue root work sharing the "drop" correlation, behind the turns.
        handle
            .submit(
                input("root-drop"),
                None,
                "drop".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();

        handle.cancel_correlation("drop", TurnCancellationReason::User);

        // The matching queued turn is terminalized exactly once with the
        // reason; unrelated turns run normally.
        assert!(matches!(
            t2.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        // The matching root was dropped; t1 is active and only t3 remains queued.
        assert_eq!(handle.snapshot().queued, 1);
        gate.open();
        assert!(matches!(t1.wait().await, TurnOutcome::Completed { .. }));
        assert!(matches!(t3.wait().await, TurnOutcome::Completed { .. }));
        // The actor stays reusable.
        let t4 = handle
            .submit(input("four"), None, "new".into(), SubmitWhen::Queue.into())
            .unwrap();
        assert!(matches!(t4.wait().await, TurnOutcome::Completed { .. }));
        handle.close();
        task.await;
    });
}

#[test]
fn targeted_cancel_matching_active_run() {
    smol::block_on(async {
        let backend = CancellableBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        let running = handle
            .submit(
                input("running"),
                None,
                "run-a".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) > 0).await;
        handle.cancel_correlation("run-a", TurnCancellationReason::User);
        assert!(matches!(
            running.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        // Unrelated correlation left the actor reusable.
        let later = handle
            .submit(
                input("later"),
                None,
                "run-b".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert!(matches!(later.wait().await, TurnOutcome::Completed { .. }));
        handle.close();
        task.await;
    });
}

#[test]
fn started_run_retires_superseded_precancel_marks() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let (handle, task) = spawn(backend);
        // Cancel r2 while nothing with that correlation exists, so its mark
        // only shields later pushes with r2.
        handle.cancel_correlation("r2", TurnCancellationReason::User);
        let first = handle
            .submit(input("first"), None, "r1".into(), SubmitWhen::Queue.into())
            .unwrap();
        assert!(matches!(first.wait().await, TurnOutcome::Completed { .. }));
        // Starting r1 retires the r2 mark: run-id pushes always stamp the
        // latest run, so the mark could never match again.
        let retried = handle
            .submit(
                input("retried"),
                None,
                "r2".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert!(matches!(
            retried.wait().await,
            TurnOutcome::Completed { .. }
        ));
        handle.close();
        task.await;
    });
}

#[test]
fn precancel_marks_match_and_do_not_poison() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let (handle, task) = spawn(backend);
        // Cancel before any work with this correlation exists.
        handle.cancel_correlation("run-5", TurnCancellationReason::User);
        // Precancelled turn admission is terminalized immediately and exactly
        // once, without executing or stranding.
        let (tx, rx) = flume::unbounded();
        let ticket = handle
            .submit(
                input("late"),
                Some(EventSender::new(tx)),
                "run-5".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert!(matches!(
            ticket.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        let events: Vec<_> = rx.drain().collect();
        assert_eq!(events.len(), 1, "precancelled admission delivered once");
        // Precancelled root is dropped without executing.
        handle
            .submit(
                input("late-root"),
                None,
                "run-5".into(),
                super::TurnAdmissionOptions::default(),
            )
            .unwrap();
        assert_eq!(handle.snapshot().queued, 0);
        // The mark is retired: a later unrelated correlation runs fine.
        let ok = handle
            .submit(
                input("other"),
                None,
                "other".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert!(matches!(ok.wait().await, TurnOutcome::Completed { .. }));
        handle.close();
        task.await;
    });
}

#[test]
fn remove_turn_terminalizes_exact_queued_turn() {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let (handle, task) = spawn(backend);
        let t1 = handle
            .submit(
                input("running"),
                None,
                "r1".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| turn_popped(&handle)).await;

        let t2 = handle
            .submit(input("queued"), None, "r2".into(), SubmitWhen::Queue.into())
            .unwrap();
        let t3 = handle
            .submit(
                input("queued2"),
                None,
                "r3".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();

        assert!(matches!(
            handle.remove(t2.turn_id()).unwrap(),
            TurnOutcome::Cancelled { .. }
        ));
        assert!(matches!(
            t2.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        let snapshot = handle.snapshot();
        assert_eq!(snapshot.queued, 1);
        assert_eq!(snapshot.queue, vec![QueueProjection::Turn("r3".into())]);
        gate.open();
        t1.wait().await;
        t3.wait().await;
        handle.close();
        task.await;
    });
}

#[test]
fn remove_unknown_turn_is_rejected() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let (handle, task) = spawn(backend);
        let turn_id = TurnId::generate();
        assert_eq!(
            handle.remove(turn_id),
            Err(ActorError::UnknownTurn(turn_id))
        );
        handle.close();
        task.await;
    });
}

#[test]
fn cancel_r7_precancels_and_drops_compact_7_but_not_8() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        let state = Arc::clone(&backend.state);
        let (handle, task) = spawn(backend);
        task.detach();

        // Precancel r7 before any work with that correlation exists. Compact 7
        // queued afterwards is dropped; compact 8 is unrelated and runs.
        handle.cancel_correlation("r7", TurnCancellationReason::User);
        handle.push_compact(7, None).unwrap();
        handle.push_compact(8, None).unwrap();
        until(|| state.compacts.load(Ordering::SeqCst) >= 1).await;
        assert_eq!(
            state.compacts.load(Ordering::SeqCst),
            1,
            "compact 7 dropped, only compact 8 ran"
        );

        // Targeted queued cancellation removes compact 7 while compact 8
        // survives: park the runner in a gated turn so the compacts stay
        // queued, then cancel r7.
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let (handle, task) = spawn(backend);
        let running = handle
            .submit(
                input("running"),
                None,
                "run-1".into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| turn_popped(&handle)).await;
        handle.push_compact(7, None).unwrap();
        handle.push_compact(8, None).unwrap();
        assert_eq!(handle.snapshot().queued, 2);

        handle.cancel_correlation("r7", TurnCancellationReason::User);
        let queue = handle.snapshot().queue;
        assert_eq!(queue.len(), 1, "compact 7 removed, compact 8 survives");
        assert!(matches!(queue[0], QueueProjection::Compact(_)));

        gate.open();
        assert!(matches!(
            running.wait().await,
            TurnOutcome::Completed { .. }
        ));
        handle.close();
        task.await;
    });
}

#[test_case::test_case(false; "close")]
#[test_case::test_case(true; "shutdown")]
fn close_cut_wins_over_completed_backend_with_joined_input(shutdown: bool) {
    smol::block_on(async {
        const FIRST: &str = "initial task";
        const JOINED: &str = "joined instruction";
        let gate = Gate::new();
        let backend = ScriptedBackend {
            takes_input: true,
            ..ScriptedBackend::gated(Arc::clone(&gate))
        };
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let first = actor
            .submit(input(FIRST), None, FIRST.into(), Default::default())
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let joined = actor
            .submit(input(JOINED), None, JOINED.into(), Default::default())
            .unwrap();
        assert_eq!(first.turn_id(), joined.turn_id());
        let (captured, cut) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        actor
            .checkpoints()
            .pause_with(ActorCheckpoint::AfterCloseCut, captured, released);
        let closing = actor.clone();
        let thread = std::thread::spawn(move || {
            if shutdown {
                closing.shutdown()
            } else {
                closing.close()
            }
        });
        cut.recv_async().await.unwrap();
        gate.open();
        let outcome = first.wait().await;
        release.send(()).unwrap();
        thread.join().unwrap();
        task.await;
        let reason = if shutdown {
            TurnCancellationReason::Shutdown
        } else {
            TurnCancellationReason::Closed
        };
        assert!(state.folds.lock().unwrap().is_empty());
        assert!(
            matches!(outcome, TurnOutcome::Cancelled { reason: actual, .. } if actual == reason)
        );
        assert!(
            matches!(joined.wait().await, TurnOutcome::Cancelled { reason: actual, .. } if actual == reason)
        );
    });
}

/// A compaction still queued when the close cut lands reports its
/// settlement before `Close`, even when the active turn finishes between
/// the cut and the drain of the runner queue.
#[test]
fn close_reports_queued_compaction_before_close() {
    smol::block_on(async {
        const FIRST: &str = "initial task";
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let events = actor.subscribe_events();
        let first = actor
            .submit(input(FIRST), None, FIRST.into(), Default::default())
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let compaction = actor.push_compact(1, None).unwrap();
        let (captured, cut) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        actor
            .checkpoints()
            .pause_with(ActorCheckpoint::AfterCloseCut, captured, released);
        let closing = actor.clone();
        let thread = std::thread::spawn(move || closing.close());
        cut.recv_async().await.unwrap();
        gate.open();
        first.wait().await;
        release.send(()).unwrap();
        thread.join().unwrap();
        task.await;
        assert_eq!(compaction.wait().await, CompactionOutcome::Cancelled);
        let order: Vec<_> = events
            .try_iter()
            .filter_map(|event| match event {
                ActorEvent::CompactionDone { .. } => Some(false),
                ActorEvent::Close { .. } => Some(true),
                _ => None,
            })
            .collect();
        assert_eq!(order, [false, true]);
    });
}

/// A compaction report with {BILLED_COMPACTION_COST} of spend.
fn billed_compaction() -> CompactionReport {
    let usage = Arc::new(RunLedger::default());
    usage.add(TokenUsage::default(), Some(BILLED_COMPACTION_COST), None);
    CompactionReport {
        outcome: CompactionOutcome::Completed {
            context_size: COMPACTED_CONTEXT,
        },
        usage,
        summary: None,
        messages: None,
    }
}

/// Completes each compaction with [`billed_compaction`], reporting on its
/// own stream: standalone, or taken over by a turn once the gate opens.
struct BilledCompactionBackend(EventSender, Arc<Gate>);

impl ActorBackend for BilledCompactionBackend {
    fn run_turn<'a>(
        &'a mut self,
        _: super::ActorHistory<'a>,
        context: TurnContext,
        _: AgentInput,
        _: WorkKind,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            self.1.wait().await;
            if let Some(crate::ExtractedCommand::Compact { op, .. }) =
                context.interrupt.as_ref().and_then(|source| source.poll())
                && let Some(compactions) = &context.compactions
            {
                compactions
                    .settle(
                        op,
                        billed_compaction(),
                        false,
                        &self.0,
                        &RunLedger::default(),
                    )
                    .await;
            }
            default_completed(&context)
        })
    }

    fn run_compact<'a>(
        &'a mut self,
        _: super::ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async { BackendResult::Compacted(billed_compaction(), None) })
    }

    fn context_event_sender(&self) -> Option<EventSender> {
        Some(self.0.clone())
    }
}

/// Neither a compaction's own requests nor its helpers' reach a
/// `TurnComplete` a frontend sees, so its `CompactionDone` carries its
/// spend, standalone or inside a turn, with the compacted context size.
#[test_case(false ; "standalone")]
#[test_case(true ; "in_turn")]
fn compaction_reports_its_spend(in_turn: bool) {
    smol::block_on(async {
        let (events, received) = flume::unbounded();
        let gate = Gate::new();
        let (actor, task) = spawn(BilledCompactionBackend(
            EventSender::new(events),
            Arc::clone(&gate),
        ));
        let turn = in_turn.then(|| {
            actor
                .submit(input("busy"), None, "busy".into(), SubmitWhen::Queue.into())
                .unwrap()
        });
        let compaction = actor.push_compact(1, None).unwrap();
        gate.open();
        compaction.wait().await;
        if let Some(turn) = turn {
            turn.wait().await;
        }
        let done = received
            .try_iter()
            .find_map(|envelope| match envelope.event {
                AgentEvent::CompactionDone {
                    context_size, cost, ..
                } => Some((context_size, cost)),
                _ => None,
            });
        assert_eq!(
            done,
            Some((Some(COMPACTED_CONTEXT), Some(BILLED_COMPACTION_COST)))
        );
        actor.close();
        task.await;
    });
}

/// Compacts at the start of its turn, adds the turn's input, then holds
/// the turn at its gate.
struct CompactingTurn(Arc<Gate>);

impl ActorBackend for CompactingTurn {
    fn run_turn<'a>(
        &'a mut self,
        mut history: super::ActorHistory<'a>,
        context: TurnContext,
        input: AgentInput,
        _: WorkKind,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            history
                .replace_compacted(vec![Message::user(COMPACTED.into())])
                .await
                .unwrap();
            history.push(Message::user(input.message)).await.unwrap();
            self.0.wait().await;
            default_completed(&context)
        })
    }

    fn run_compact<'a>(
        &'a mut self,
        _: super::ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async {
            BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
        })
    }
}

/// A reader outside a running turn sees only what was committed before
/// the turn started, also after the turn compacted the history.
#[test]
fn outside_history_stays_committed_after_the_turn_compacts() {
    smol::block_on(async {
        const COMMITTED: &str = "committed before the turn";
        const PROMPT: &str = "the running turn's input";
        let gate = Gate::new();
        let (actor, task) = AgentActorHandle::spawn(
            AgentId::generate(),
            vec![Message::user(COMMITTED.into())],
            None,
            Box::new(CompactingTurn(Arc::clone(&gate))),
        );
        let turn = actor
            .submit(input(PROMPT), None, PROMPT.into(), SubmitWhen::Queue.into())
            .unwrap();
        until(|| {
            actor
                .full_history(true)
                .iter()
                .any(|message| message.first_text_content() == Some(PROMPT))
        })
        .await;
        let outside: Vec<_> = actor
            .full_history(false)
            .iter()
            .map(|message| message.first_text_content().map(str::to_owned))
            .collect();
        assert_eq!(outside, [Some(COMMITTED.to_owned())]);
        gate.open();
        turn.wait().await;
        actor.close();
        task.await;
    });
}

/// Reports, as `fast`, the policy request assembly and the standalone
/// compaction each got.
struct PolicyProbe {
    seen: flume::Sender<bool>,
}

impl ActorBackend for PolicyProbe {
    fn run_turn<'a>(
        &'a mut self,
        _: super::ActorHistory<'a>,
        context: TurnContext,
        _: AgentInput,
        _: WorkKind,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move { default_completed(&context) })
    }

    fn run_compact<'a>(
        &'a mut self,
        _: super::ActorHistory<'a>,
        context: TurnContext,
        _: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        let _ = self
            .seen
            .send(context.policy.is_some_and(|policy| policy.settings.fast));
        Box::pin(async {
            BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
        })
    }

    fn request_assembler(&self) -> Option<crate::agent::request_inputs::RequestAssembler> {
        let seen = self.seen.clone();
        Some(Arc::new(move |assembly| {
            let _ = seen.send(assembly.policy.settings.fast);
            Box::pin(async { Err(makima_providers::AgentError::Cancelled) })
        }))
    }

    fn admission_preparation(&self) -> Option<super::AdmissionPreparation> {
        Some(Arc::new(|_, _| crate::agent::TurnAdmissionSnapshot {
            mode_def: None,
            prompt_inputs: None,
            bindings: Arc::default(),
        }))
    }
}

/// Waits on the pause {popped} armed until the runner takes a standalone
/// compaction off the queue, letting other work pass, and returns what
/// releases it.
async fn pause_at_popped_compaction(
    actor: &AgentActorHandle,
    (mut popped, mut release): (flume::Receiver<()>, flume::Sender<()>),
) -> flume::Sender<()> {
    loop {
        popped.recv_async().await.unwrap();
        let compact = actor
            .inner
            .state
            .lock()
            .unwrap()
            .processing
            .as_ref()
            .is_some_and(|processing| processing.compact);
        if compact {
            return release;
        }
        let (next_popped, next_release) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        release.send(()).unwrap();
        (popped, release) = (next_popped, next_release);
    }
}

/// A standalone compaction assembles its request under the policy it runs
/// under, even when the agent's policy changes after the runner took it.
#[test]
fn standalone_compaction_assembles_under_its_pinned_policy() {
    smol::block_on(async {
        let (seen, observed) = flume::unbounded();
        let (actor, task) = spawn(PolicyProbe { seen });
        actor
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let pause = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        let compaction = actor.push_compact(1, None).unwrap();
        let release = pause_at_popped_compaction(&actor, pause).await;
        actor.inner.state.lock().unwrap().policy = Some(Arc::new(
            super::EffectiveAgentConfig::new(policy(true), AgentMode::Build),
        ));
        release.send(()).unwrap();
        compaction.wait().await;
        assert_eq!(observed.try_iter().collect::<Vec<_>>(), [false, false]);
        actor.close();
        task.await;
    });
}

/// A local cancel stops a standalone compaction the runner already took
/// from the queue but has not started: it settles cancelled and never runs.
#[test]
fn local_cancel_stops_popped_compaction_before_it_starts() {
    smol::block_on(async {
        let (actor, task) = spawn(ScriptedBackend::new());
        let pause = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        let compaction = actor.push_compact(1, None).unwrap();
        let release = pause_at_popped_compaction(&actor, pause).await;
        actor.cancel_local(0);
        release.send(()).unwrap();
        assert_eq!(compaction.wait().await, CompactionOutcome::Cancelled);
        assert!(
            actor
                .committed_history()
                .iter()
                .all(|message| message.first_text_content() != Some("compact"))
        );
        actor.close();
        task.await;
    });
}

#[test_case::test_case(TurnOrigin::User; "of_the_user")]
#[test_case::test_case(TurnOrigin::Plugin; "of_a_plugin")]
fn a_stop_holds_what_waits_until_somebody_writes_again(origin: TurnOrigin) {
    const FIRST: &str = "first";
    const WAITS: &str = "waits";
    const NEXT: &str = "next";
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend {
            takes_input: true,
            ..ScriptedBackend::gated(Arc::clone(&gate))
        };
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let admit = |text, origin| {
            let options = super::TurnAdmissionOptions {
                when: SubmitWhen::Queue,
                provenance: TurnProvenance {
                    origin,
                    ..Default::default()
                },
                ..Default::default()
            };
            actor
                .submit(input(text), None, String::new(), options)
                .unwrap()
        };
        let first = admit(FIRST, TurnOrigin::User);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let waits = admit(WAITS, origin);
        actor.stop_turn();
        gate.open();
        assert!(matches!(
            first.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert!(actor.runtime_barrier().await.unwrap().is_quiescent());
        assert!(actor.input_held());
        assert!(actor.outcome(waits.turn_id()).is_none());

        let next = admit(NEXT, TurnOrigin::User);
        for ticket in [waits, next] {
            assert!(matches!(ticket.wait().await, TurnOutcome::Completed { .. }));
        }
        assert!(!actor.input_held());
        actor.close();
        task.await;
    });
}

#[test]
fn local_cancel_cut_wins_over_completed_backend_with_joined_input() {
    smol::block_on(async {
        const FIRST: &str = "initial task";
        const JOINED: &str = "joined instruction";
        let gate = Gate::new();
        let backend = ScriptedBackend {
            takes_input: true,
            ..ScriptedBackend::gated(Arc::clone(&gate))
        };
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let first = actor
            .submit(input(FIRST), None, FIRST.into(), Default::default())
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let joined = actor
            .submit(input(JOINED), None, JOINED.into(), Default::default())
            .unwrap();
        assert_eq!(first.turn_id(), joined.turn_id());
        let cut = {
            let mut state = actor.inner.state.lock().unwrap();
            actor.capture_local_cancel(&mut state, 0)
        };
        gate.open();
        let outcome = first.wait().await;
        actor.settle_local_cancel(cut);
        actor.close();
        task.await;
        assert!(state.folds.lock().unwrap().is_empty());
        assert!(matches!(
            outcome,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert!(matches!(joined.wait().await, TurnOutcome::Cancelled { .. }));
    });
}

#[test_case::test_case(false; "unresolved")]
#[test_case::test_case(true; "ready")]
fn local_cancel_discards_reserved_prepared_turn(ready: bool) {
    smol::block_on(async {
        const TEXT: &str = "implementation";
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let operation = actor
            .reserve_prepared_operation(Some(super::PreparedTurn {
                input: input(TEXT),
                event_sender: None,
                correlation: TEXT.into(),
            }))
            .unwrap();
        if ready {
            operation.resolve(None).unwrap();
            operation.wait_ready().await.unwrap();
        }
        actor.cancel_local(0);
        let result = operation.resolve(None);
        actor.close();
        task.await;
        assert!(matches!(result, Err(ActorError::PolicyCancelled)));
    });
}

#[test_case::test_case(false; "cancelled")]
#[test_case::test_case(true; "equivalent_commit")]
fn steering_resumes_after_reserved_config_disappears(commit: bool) {
    smol::block_on(async {
        const TEXT: &str = "instruction";
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        actor
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let first = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let config = actor.reserve_prepared_operation(None).unwrap();
        if commit {
            config
                .commit_when_ready(Some(fast_change(false)))
                .await
                .unwrap();
        } else {
            drop(config);
        }
        let joined = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        gate.open();
        first.wait().await;
        joined.wait().await;
        actor.close();
        task.await;
        assert_eq!(first.turn_id(), joined.turn_id());
    });
}

#[test]
fn shared_submission_preserves_large_images_and_preamble() {
    smol::block_on(async {
        const TEXT: &str = "image instruction";
        const PREAMBLE: &str = "shell output";
        let (start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(rx),
        );
        let mut request = input(TEXT);
        request.images = vec![ImageSource::new(
            ImageMediaType::Png,
            Arc::from("a".repeat(super::MAX_PENDING_INSTRUCTION_BYTES + 1)),
        )];
        request.preamble = vec![Message::user(PREAMBLE.into())];
        let images = request.images.clone();
        let ticket = actor.submit(request, None, TEXT.into(), Default::default());
        if let Ok(ticket) = &ticket {
            let state = actor.inner.state.lock().unwrap();
            let inbox = &state.instructions[&ticket.turn_id()];
            assert_eq!(inbox.initial.as_ref().unwrap().images, images);
        }
        start.send(()).unwrap();
        ticket.unwrap().wait().await;
        let history = actor.inner.history.load_full();
        assert_eq!(
            history
                .messages
                .iter()
                .filter_map(Message::first_text_content)
                .collect::<Vec<_>>(),
            vec![PREAMBLE, TEXT]
        );
        actor.close();
        task.await;
    });
}

#[test]
fn task_submit_busy_and_idle_turn_ids() {
    smol::block_on(async {
        const FIRST: &str = "initial task";
        const NEXT: &str = "steering instruction";
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let first = actor
            .submit(input(FIRST), None, FIRST.into(), Default::default())
            .unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        let provenance = super::TurnProvenance {
            source_turn: Some(crate::TurnId::generate()),
            ..Default::default()
        };
        let joined = actor
            .submit(
                input(NEXT),
                None,
                NEXT.into(),
                super::TurnAdmissionOptions {
                    provenance: provenance.clone(),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(first.turn_id(), joined.turn_id());
        assert_ne!(joined.provenance(), &provenance);
        let exact = actor
            .submit(input(NEXT), None, NEXT.into(), SubmitWhen::Queue.into())
            .unwrap();
        assert_ne!(exact.turn_id(), first.turn_id());
        gate.open();
        first.wait().await;
        exact.wait().await;
        let history = actor.inner.history.load_full();
        let messages: Vec<_> = history
            .messages
            .iter()
            .filter_map(Message::first_text_content)
            .collect();
        assert_eq!(messages, vec![FIRST, NEXT, NEXT]);
        let successor = actor
            .submit(input(FIRST), None, FIRST.into(), Default::default())
            .unwrap();
        assert_ne!(first.turn_id(), successor.turn_id());
        successor.wait().await;
        actor.close();
        task.await;
    });
}

#[test]
fn submit_races_finish_on_both_sides() {
    smol::block_on(async {
        const FIRST: &str = "first instruction";
        const NEXT: &str = "next instruction";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(rx),
        );
        let first = actor
            .submit(input(FIRST), None, FIRST.into(), Default::default())
            .unwrap();
        let source = super::inbox::ActorTurnInbox::source(&actor.inner, first.turn_id(), None);
        let joined = actor
            .submit(input(NEXT), None, NEXT.into(), Default::default())
            .unwrap();
        assert_eq!(first.turn_id(), joined.turn_id());
        assert!(!source.finish());
        assert_eq!(source.drain_instructions()[0].message, NEXT);
        assert!(!source.finish());
        assert!(source.has_unsubmitted_instructions());
        source.instructions_submitted();
        assert!(source.finish());
        let successor = actor
            .submit(input(NEXT), None, NEXT.into(), Default::default())
            .unwrap();
        assert_ne!(first.turn_id(), successor.turn_id());
        assert!(!source.has_unsubmitted_instructions());
        actor.close();
        task.await;
    });
}

#[test]
fn existing_only_submit_rejects_successor_without_admitting_work() {
    smol::block_on(async {
        const TEXT: &str = "instruction";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(rx),
        );
        let first = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        let existing_only = || super::TurnAdmissionOptions {
            when: SubmitWhen::Existing,
            ..Default::default()
        };
        assert_eq!(
            actor
                .submit(input(TEXT), None, TEXT.into(), existing_only())
                .unwrap()
                .turn_id(),
            first.turn_id()
        );
        let source = super::inbox::ActorTurnInbox::source(&actor.inner, first.turn_id(), None);
        assert_eq!(source.drain_instructions().len(), 1);
        source.instructions_submitted();
        assert!(source.finish());
        let admission_state = || {
            let state = actor.inner.state.lock().unwrap();
            (
                state.next_operation_id,
                state.instructions.len(),
                state.operations.len(),
                actor.inner.tickets.lock().unwrap().len(),
            )
        };
        let before = admission_state();
        assert!(matches!(
            actor.submit(input(TEXT), None, TEXT.into(), existing_only()),
            Err(ActorError::Busy)
        ));
        assert_eq!(admission_state(), before);
        assert_eq!(actor.latest_ticket().unwrap().turn_id(), first.turn_id());
        assert!(source.drain_instructions().is_empty());
        let successor = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        assert_ne!(first.turn_id(), successor.turn_id());
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false; "count")]
#[test_case::test_case(true; "utf8_bytes")]
fn instruction_inbox_limits_are_nonfatal(bytes: bool) {
    smol::block_on(async {
        const TEXT: &str = "instruction";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(rx),
        );
        let first = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        if bytes {
            let initial = input(TEXT);
            let overhead = serde_json::to_vec(&initial.preamble).unwrap().len();
            let text = "é".repeat(
                (super::MAX_PENDING_INSTRUCTION_BYTES - TEXT.len() - 2 * overhead) / "é".len(),
            );
            assert_eq!(
                actor
                    .submit(input(&text), None, TEXT.into(), Default::default())
                    .unwrap()
                    .turn_id(),
                first.turn_id()
            );
        } else {
            for _ in 1..super::MAX_PENDING_INSTRUCTIONS {
                assert_eq!(
                    actor
                        .submit(input(TEXT), None, TEXT.into(), Default::default())
                        .unwrap()
                        .turn_id(),
                    first.turn_id()
                );
            }
        }
        assert!(matches!(
            actor.submit(input(TEXT), None, TEXT.into(), Default::default()),
            Err(ActorError::InstructionOverflow)
        ));
        assert_eq!(actor.snapshot().lifecycle, ActorLifecycle::Open);
        let source = super::inbox::ActorTurnInbox::source(&actor.inner, first.turn_id(), None);
        assert!(!source.drain_instructions().is_empty());
        source.instructions_submitted();
        assert_eq!(
            actor
                .submit(input(TEXT), None, TEXT.into(), Default::default())
                .unwrap()
                .turn_id(),
            first.turn_id()
        );
        actor.cancel_turn(first.turn_id()).unwrap();
        assert!(source.drain_instructions().is_empty());
        let successor = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        assert_ne!(first.turn_id(), successor.turn_id());
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false; "materialized")]
#[test_case::test_case(true; "reserved")]
fn compact_removal_uses_unique_operation_id(reserved: bool) {
    smol::block_on(async {
        const RUN: u64 = 19;
        const FIRST: &str = "first compact";
        const SECOND: &str = "second compact";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(rx),
        );
        let reservation = reserved.then(|| actor.reserve_prepared_operation(None).unwrap());
        actor.push_compact(RUN, Some(FIRST.into())).unwrap();
        actor.push_compact(RUN, Some(SECOND.into())).unwrap();
        let entries = actor.pending_queue();
        let ids: Vec<_> = entries
            .iter()
            .filter_map(|entry| match entry {
                super::PendingQueueEntry::Compact { operation_id, .. } => Some(*operation_id),
                _ => None,
            })
            .collect();
        assert_eq!(ids.len(), 2);
        assert_ne!(ids[0], ids[1]);
        assert!(
            matches!(actor.remove_pending_compact(ids[1]), Some(super::PendingQueueEntry::Compact { instructions: Some(text), .. }) if text == SECOND)
        );
        assert!(actor.remove_pending_compact(ids[1]).is_none());
        assert!(
            matches!(&actor.pending_queue()[..], [super::PendingQueueEntry::Compact { instructions: Some(text), .. }] if text == FIRST)
        );
        drop(reservation);
        actor.close();
        task.await;
    });
}

#[test]
fn committed_message_count_tracks_live_history() {
    smol::block_on(async {
        const TEXT: &str = "initial task";
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let (actor, task) = spawn(backend);
        assert_eq!(actor.committed_message_count(), 0);
        let ticket = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        until(|| {
            actor
                .inner
                .history
                .load()
                .messages
                .first()
                .and_then(Message::first_text_content)
                == Some(TEXT)
        })
        .await;
        assert!(ticket.peek_result().is_none());
        assert_eq!(actor.committed_message_count(), 1);
        gate.open();
        ticket.wait().await;
        assert_eq!(actor.committed_message_count(), 1);
        actor.close();
        task.await;
    });
}

#[test]
fn pending_queue_preserves_compaction_boundary_order() {
    smol::block_on(async {
        const FIRST: &str = "first";
        const NEXT: &str = "next";
        const RUN: u64 = 19;
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(rx),
        );
        actor
            .submit(input(FIRST), None, FIRST.into(), Default::default())
            .unwrap();
        actor.push_compact(RUN, None).unwrap();
        actor
            .submit(input(NEXT), None, NEXT.into(), Default::default())
            .unwrap();
        let entries = actor.pending_queue();
        assert!(
            matches!(&entries[..], [super::PendingQueueEntry::Message(first), super::PendingQueueEntry::Compact {run_id: RUN, ..}, super::PendingQueueEntry::Message(next)] if first.text == FIRST && next.text == NEXT)
        );
        let super::PendingQueueEntry::Compact { operation_id, .. } = entries[1] else {
            unreachable!()
        };
        assert!(actor.remove_pending_compact(operation_id).is_some());
        assert!(actor.remove_pending_compact(operation_id).is_none());
        actor.close();
        task.await;
    });
}

#[test_case::test_case(false; "accepted")]
#[test_case::test_case(true; "rejected")]
fn constrained_join_waits_for_ordered_policy(reject: bool) {
    smol::block_on(async {
        const FIRST: &str = "pending first";
        const NEXT: &str = "pending constrained next";
        const DENIED: &str = "ordered policy rejected";
        let (_start, rx) = flume::bounded(1);
        let backend = ScriptedBackend::new();
        let observations = Arc::clone(&backend.state);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(backend),
            None,
            Some(Arc::new(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))),
            Some(rx),
        );
        let boundary = actor.reserve_prepared_operation(None).unwrap();
        let first = actor
            .submit(input(FIRST), None, FIRST.into(), Default::default())
            .unwrap();
        let constraint_actor = actor.clone();
        let calls = Arc::new(AtomicU32::new(0));
        let constraint_calls = Arc::clone(&calls);
        let joined = actor
            .submit(
                input(NEXT),
                None,
                NEXT.into(),
                super::TurnAdmissionOptions {
                    policy_constraint: Some(Arc::new(move |config| {
                        let _state = constraint_actor.inner.state.lock().unwrap();
                        assert!(config.fast);
                        constraint_calls.fetch_add(1, Ordering::SeqCst);
                        if reject { Err(DENIED.into()) } else { Ok(()) }
                    })),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(joined.turn_id(), first.turn_id());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(actor.pending_submissions().len(), 2);
        boundary
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        if reject {
            assert!(
                matches!(joined.wait().await, TurnOutcome::Failed { failure, .. }
                if failure.diagnostic == DENIED)
            );
            assert!(matches!(first.wait().await, TurnOutcome::Failed { .. }));
            assert!(actor.pending_submissions().is_empty());
            assert!(observations.runs.lock().unwrap().is_empty());
        } else {
            until(|| !actor.inner.queue.is_empty()).await;
            let pending = actor.pending_submissions();
            assert_eq!(pending.len(), 2);
            assert_eq!(pending[0].text, FIRST);
            assert_eq!(pending[1].text, NEXT);
            assert!(joined.peek().is_none());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        actor.close();
        task.await;
    });
}

#[test]
fn constrained_join_uses_the_reserved_policy_and_outlives_the_prepared_initial_submission() {
    smol::block_on(async {
        const FIRST: &str = "prepared first";
        const NEXT: &str = "constrained next";
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let mut backend = ScriptedBackend::new();
        backend.preparation = Some(Arc::new(move |_, _| {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            crate::agent::TurnAdmissionSnapshot {
                mode_def: None,
                prompt_inputs: None,
                bindings: Arc::default(),
            }
        }));
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(backend),
            None,
            Some(Arc::new(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))),
            Some(rx),
        );
        let first = actor
            .submit(input(FIRST), None, FIRST.into(), Default::default())
            .unwrap();
        entered_rx.recv_async().await.unwrap();
        let constraint_actor = actor.clone();
        let joined = actor
            .submit(
                input(NEXT),
                None,
                NEXT.into(),
                super::TurnAdmissionOptions {
                    policy_constraint: Some(Arc::new(move |config| {
                        let _state = constraint_actor.inner.state.lock().unwrap();
                        assert_eq!(config.mode, AgentMode::Build);
                        Ok(())
                    })),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(joined.turn_id(), first.turn_id());
        let initial = actor.pending_submissions()[0].clone();
        release_tx.send(()).unwrap();
        until(|| actor.inner.queue.contains_turn(first.turn_id())).await;
        assert_eq!(actor.remove_submission(initial.id).unwrap().text, FIRST);
        let [next] = &actor.pending_submissions()[..] else {
            panic!("the constrained message must stay queued");
        };
        assert_eq!(next.text, NEXT);
        assert_eq!(next.turn_id, joined.turn_id());
        assert!(joined.peek().is_none());
        assert!(actor.remove_submission(next.id).is_some());
        assert!(matches!(joined.wait().await, TurnOutcome::Cancelled { .. }));
        actor.close();
        task.await;
    });
}

#[test]
fn stable_submission_removal_preserves_promoted_input_and_metadata() {
    smol::block_on(async {
        const FIRST: &str = "first";
        const NEXT: &str = "next";
        const LAST: &str = "last";
        const PREAMBLE: &str = "context";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(rx),
        );
        let first = actor
            .submit(input(FIRST), None, FIRST.into(), Default::default())
            .unwrap();
        let mut next = input(NEXT);
        next.images = vec![test_image()];
        next.preamble = vec![Message::user(PREAMBLE.into())];
        let joined = actor
            .submit(
                next,
                None,
                NEXT.into(),
                super::TurnAdmissionOptions {
                    presentation: super::SubmissionPresentation {
                        already_displayed: true,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
        actor
            .submit(input(LAST), None, LAST.into(), Default::default())
            .unwrap();
        assert_eq!(first.turn_id(), joined.turn_id());
        let pending = actor.pending_submissions();
        assert_eq!(pending.len(), 3);
        assert_eq!(actor.remove_submission(pending[0].id).unwrap().text, FIRST);
        assert!(actor.remove_submission(pending[0].id).is_none());
        assert_eq!(actor.remove_submission(pending[2].id).unwrap().text, LAST);
        let remaining = actor.pending_submissions().pop().unwrap();
        assert_eq!(remaining.id, pending[1].id);
        assert_eq!(remaining.turn_id, first.turn_id());
        assert_eq!(remaining.text, NEXT);
        assert_eq!(remaining.images, vec![test_image()]);
        assert!(remaining.already_displayed);
        let source = super::inbox::ActorTurnInbox::source(&actor.inner, first.turn_id(), None);
        let events = actor.subscribe_events();
        let consumed = source.take_initial_submission().unwrap();
        assert_eq!(consumed.id, remaining.id);
        assert!(events.drain().any(|event| matches!(event,
            ActorEvent::SubmissionConsumed(entry) if entry.id == remaining.id)));
        assert!(source.take_initial_submission().is_none());
        let promoted = match actor.inner.queue.pop().unwrap() {
            ActorWork::Turn(mut admission) => admission.input.take().unwrap(),
            _ => panic!("expected promoted turn"),
        };
        assert_eq!(promoted.message, NEXT);
        assert_eq!(promoted.images, vec![test_image()]);
        assert_eq!(
            serde_json::to_value(promoted.preamble).unwrap(),
            serde_json::to_value(vec![Message::user(PREAMBLE.into())]).unwrap()
        );
        actor.close();
        task.await;
    });
}

#[test_case("", Vec::new(), true ; "without_content")]
#[test_case("", vec![test_image()], false ; "with_an_image")]
#[test_case("text", Vec::new(), false ; "with_text")]
fn a_submission_without_content_is_not_shown(text: &str, images: Vec<ImageSource>, hidden: bool) {
    smol::block_on(async {
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(rx),
        );
        let mut input = input(text);
        input.images = images;
        actor
            .submit(input, None, text.into(), Default::default())
            .unwrap();
        assert_eq!(actor.pending_submissions()[0].already_displayed, hidden);
        actor.close();
        task.await;
    });
}

#[test]
fn queued_submissions_do_not_cross_compact_boundary() {
    smol::block_on(async {
        const TEXT: &str = "instruction";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(rx),
        );
        let first = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        actor.push_compact(1, None).unwrap();
        let next = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        let joined = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        assert_ne!(first.turn_id(), next.turn_id());
        assert_eq!(next.turn_id(), joined.turn_id());
        let pending = actor.pending_submissions();
        assert_eq!(
            pending
                .iter()
                .map(|entry| entry.turn_id)
                .collect::<Vec<_>>(),
            vec![first.turn_id(), next.turn_id(), next.turn_id()]
        );
        actor.close();
        task.await;
    });
}

#[test]
fn local_cancellation_preserves_pending_configuration_and_advances_fence() {
    smol::block_on(async {
        const TEXT: &str = "instruction";
        const DISPLAYED: u64 = 7;
        let (actor, task) = spawn(ScriptedBackend::new());
        actor
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let config = actor.reserve_prepared_operation(None).unwrap();
        let ticket = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        let (active, fence) = actor.cancel_local(DISPLAYED);
        assert_eq!(active, None);
        assert_eq!(fence, DISPLAYED + 1);
        assert!(actor.pending_submissions().is_empty());
        assert!(matches!(
            ticket.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        config
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        assert!(actor.effective_config().unwrap().fast);
        let next = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        assert!(matches!(next.wait().await, TurnOutcome::Completed { .. }));
        assert!(actor.effective_config().unwrap().fast);
        actor.close();
        task.await;
    });
}

#[test]
fn submit_pending_work_and_configuration_boundaries() {
    smol::block_on(async {
        const TEXT: &str = "instruction";
        let (_start, rx) = flume::bounded(1);
        let (actor, task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            None,
            None,
            Some(rx),
        );
        let first = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        let exact = actor
            .submit(input(TEXT), None, TEXT.into(), SubmitWhen::Queue.into())
            .unwrap();
        let next = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        assert_ne!(first.turn_id(), next.turn_id());
        assert_ne!(exact.turn_id(), next.turn_id());
        assert_eq!(
            next.turn_id(),
            actor
                .submit(input(TEXT), None, TEXT.into(), Default::default())
                .unwrap()
                .turn_id()
        );
        let config = actor.reserve_prepared_operation(None).unwrap();
        let after = actor
            .submit(input(TEXT), None, TEXT.into(), Default::default())
            .unwrap();
        assert_ne!(next.turn_id(), after.turn_id());
        drop(config);
        actor.close();
        task.await;
    });
}

/// A cancel that lands while the backend runs settles the compaction as
/// cancelled, unless the backend already committed its replacement: then it
/// settles as the completion it is.
#[test_case(CompactionOutcome::failed(COMPACT_FAILURE), CompactionOutcome::Cancelled ; "cancel_active_compact_cancels_cleanly_without_panic")]
#[test_case(CompactionOutcome::Completed { context_size: 0 }, CompactionOutcome::Completed { context_size: 0 } ; "committed_compaction_settles_completed_despite_late_cancel")]
fn cancel_active_compact(reported: CompactionOutcome, settled: CompactionOutcome) {
    smol::block_on(async {
        let (started_tx, started_rx) = flume::bounded(1);
        struct BlockingCompactBackend {
            state: Arc<ScriptedState>,
            started_tx: flume::Sender<()>,
            reported: CompactionOutcome,
        }
        impl ActorBackend for BlockingCompactBackend {
            fn run_turn<'a>(
                &'a mut self,
                _history: super::ActorHistory<'a>,
                context: TurnContext,
                _input: crate::AgentInput,
                _work: WorkKind,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>>
            {
                Box::pin(async move { default_completed(&context) })
            }
            fn run_compact<'a>(
                &'a mut self,
                _history: super::ActorHistory<'a>,
                context: TurnContext,
                _instructions: Option<&'a str>,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>>
            {
                Box::pin(async move {
                    self.state.compacts.fetch_add(1, Ordering::SeqCst);
                    let _ = self.started_tx.send(());
                    context.cancel.cancelled().await;
                    BackendResult::compacted(self.reported.clone())
                })
            }
        }
        let state = Arc::new(ScriptedState::default());
        let backend = BlockingCompactBackend {
            state: Arc::clone(&state),
            started_tx,
            reported,
        };
        let (handle, task) = spawn(backend);
        let compaction = handle.push_compact(7, None).unwrap();
        started_rx.recv_async().await.unwrap();
        handle.cancel_correlation("r7", TurnCancellationReason::User);
        assert_eq!(compaction.wait().await, settled);
        handle.close();
        task.await;
        assert_eq!(state.compacts.load(Ordering::SeqCst), 1);
    });
}

fn delivery_statuses(events: &flume::Receiver<ActorEvent>) -> Vec<DeliveryStatus> {
    events
        .try_iter()
        .filter_map(|event| match event {
            ActorEvent::Delivery(event) => Some(event.status),
            _ => None,
        })
        .collect()
}

#[test]
fn nonpersistent_graph_descendants_deliver_oversized_results_without_journaling() {
    smol::block_on(async {
        const TOOL: &str = "print-child";
        let journal = Arc::new(SessionJournal::nonpersistent());
        let manager =
            crate::AgentManagerHandle::new_with_journal(Default::default(), Arc::clone(&journal))
                .unwrap();
        let root = manager
            .create_root(Vec::new(), None, Box::new(ScriptedBackend::new()))
            .await
            .unwrap();
        let child = manager
            .spawn_child_trusted_with_config(
                &root,
                super::EffectiveAgentConfig::new(policy(false), crate::AgentMode::Build),
                crate::AgentMetadata::default(),
                Vec::new(),
                None,
                |_| Ok::<_, String>(Box::new(ScriptedBackend::new()) as Box<dyn ActorBackend>),
            )
            .await
            .unwrap();
        let descendant = manager
            .spawn_child_trusted_with_config(
                &child,
                super::EffectiveAgentConfig::new(policy(false), crate::AgentMode::Build),
                crate::AgentMetadata::default(),
                Vec::new(),
                None,
                |_| Ok::<_, String>(Box::new(ScriptedBackend::new()) as Box<dyn ActorBackend>),
            )
            .await
            .unwrap();
        for agent in [&root, &child, &descendant] {
            assert!(agent.actor().unwrap().inner.journal.is_none());
        }
        let actor = descendant.actor().unwrap();
        let (retired, release) = actor
            .checkpoints()
            .pause(ActorCheckpoint::AfterFinalizationRetire);
        let ticket = actor
            .submit(input(TOOL), None, TOOL.into(), SubmitWhen::Queue.into())
            .unwrap();
        smol::unblock(move || retired.recv().unwrap()).await;
        let text = TOOL.repeat(MAX_INLINE_TURN_RESULT_BYTES);
        ticket.output().append_text(&text);
        release.send(()).unwrap();
        let result = ticket.wait_result().await;
        assert_eq!(result.text, text);
        let parent = child.actor().unwrap();
        let parent_idle = parent.prepare_idle().unwrap();
        manager
            .deliver(
                child.id(),
                Arc::new(ChildDelivery {
                    label: None,
                    result,
                }),
            )
            .unwrap();
        assert_eq!(parent.inner.state.lock().unwrap().deliveries.len(), 1);
        parent.clear();
        drop(parent_idle);
        parent.runtime_barrier().await.unwrap();
        assert!(journal.pending_revision().is_none());
        assert!(journal.persistence_error().is_none());
        assert!(!journal.snapshot().state.iter().any(|record| matches!(
            record.change,
            StateChange::Turn { .. } | StateChange::Delivery { .. }
        )));
        assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
    });
}

#[derive(Clone, Copy)]
enum Claim {
    WaitFirst,
    AutomaticFirst,
}

#[test_case::test_case(Claim::WaitFirst; "wait_first")]
#[test_case::test_case(Claim::AutomaticFirst; "automatic_first")]
fn wait_and_automatic_delivery_claim_race(first: Claim) {
    smol::block_on(async {
        const CHILD: &str = "child work";
        let backend = ScriptedBackend::new();
        let scripted = Arc::clone(&backend.state);
        let (parent_start, parent_rx) = flume::bounded(1);
        let (parent, parent_task) = AgentActorHandle::spawn_inner(
            AgentId::generate(),
            Vec::new(),
            None,
            Box::new(backend),
            None,
            None,
            Some(parent_rx),
        );
        let manager = crate::AgentManagerHandle::new(Default::default()).unwrap();
        manager.register_delivery_actor_for_test(&parent);
        let managed = manager.delivery_admission_for_test(AgentId::generate(), parent.agent_id());
        let (_child_start, child_rx) = flume::bounded(1);
        let (child, child_task) = AgentActorHandle::spawn_inner(
            managed.agent_id,
            Vec::new(),
            None,
            Box::new(ScriptedBackend::new()),
            Some(managed),
            None,
            Some(child_rx),
        );
        child.configure_parent_delivery(true).unwrap();
        let events = parent.subscribe_events();
        let child_turn = child
            .submit(input(CHILD), None, CHILD.into(), SubmitWhen::Queue.into())
            .unwrap()
            .turn_id();
        child.cancel_turn(child_turn).unwrap();
        let continuation = {
            let mut state = parent.inner.state.lock().unwrap();
            super::delivery::schedule(&parent.inner, &mut state);
            let (&continuation, batch) = state.delivery_runs.iter().next().unwrap();
            assert_eq!(batch, &vec![child_turn.makima_id()]);
            continuation
        };
        let continuation_ticket = parent.latest_ticket().unwrap();
        assert_eq!(continuation_ticket.turn_id(), continuation);
        assert!(continuation_ticket.peek_result().is_none());
        let waiter_ticket = continuation_ticket.clone();
        let continuation_waiter = smol::spawn(async move { waiter_ticket.wait_result().await });
        let claimed = match first {
            Claim::WaitFirst => {
                assert!(parent.withdraw_child_delivery(child_turn));
                assert!(super::delivery::drain(&parent.inner, continuation).is_empty());
                DeliveryStatus::Discarded(TurnCancellationReason::Withdrawn)
            }
            Claim::AutomaticFirst => {
                assert_eq!(super::delivery::drain(&parent.inner, continuation).len(), 1);
                assert!(!parent.withdraw_child_delivery(child_turn));
                assert!(super::delivery::drain(&parent.inner, continuation).is_empty());
                DeliveryStatus::Executed {
                    parent_turn_id: continuation,
                }
            }
        };
        assert_eq!(
            delivery_statuses(&events),
            vec![DeliveryStatus::Accepted, claimed]
        );
        let retained = child
            .turn_ticket(child_turn)
            .and_then(|ticket| ticket.peek_result())
            .unwrap();
        assert_eq!(retained.outcome.turn_id(), child_turn);
        assert_eq!(child.outcome(child_turn), Some(retained.outcome));

        parent_start.send(()).unwrap();
        let result = futures_lite::future::or(continuation_waiter, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{CONDITION_TIMEOUT}");
        })
        .await;
        assert_eq!(
            result.outcome,
            super::cancelled_outcome(
                parent.agent_id(),
                continuation,
                TurnCancellationReason::Withdrawn,
            )
        );
        assert_eq!(result.duration_ms, 0);
        assert!(parent.inner.state.lock().unwrap().delivery_runs.is_empty());
        assert_eq!(scripted.entered.load(Ordering::SeqCst), 0);
        assert_eq!(
            parent.turn_ticket(continuation).unwrap().peek_result(),
            Some(result.clone())
        );
        assert!(
            !parent
                .inner
                .tickets
                .lock()
                .unwrap()
                .contains_key(&continuation)
        );
        assert!(
            events
                .try_iter()
                .all(|event| !matches!(event, ActorEvent::Start { .. }))
        );
        parent.close();
        child.close();
        parent_task.await;
        child_task.await;
        let retained_result = continuation_ticket.wait_result().await;
        assert_eq!(retained_result.outcome, result.outcome);
        assert_eq!(retained_result.duration_ms, result.duration_ms);
    });
}

#[test]
fn delivery_arrival_during_finalization() {
    smol::block_on(async {
        const ACTIVE: &str = "finishing parent turn";
        const LATER: &str = "later parent turn";
        const CHILD: &str = "late child result";
        let backend = ScriptedBackend::new();
        let scripted = Arc::clone(&backend.state);
        let (parent, task) = spawn(backend);
        let events = parent.subscribe_events();
        let (retired, release_retire) = parent
            .checkpoints()
            .pause(ActorCheckpoint::AfterFinalizationRetire);
        let finished = parent
            .submit(input(ACTIVE), None, ACTIVE.into(), SubmitWhen::Queue.into())
            .unwrap();
        retired.recv_async().await.unwrap();
        assert!(finished.peek_result().is_none());
        assert!(
            !parent
                .inner
                .state
                .lock()
                .unwrap()
                .instructions
                .contains_key(&finished.turn_id())
        );

        let child_turn = TurnId::generate();
        let envelope = Arc::new(ChildDelivery {
            label: None,
            result: super::TurnResult {
                outcome: TurnOutcome::cancelled(
                    AgentId::generate(),
                    child_turn,
                    TokenUsage::default(),
                    0,
                    TurnCancellationReason::User,
                ),
                text: CHILD.into(),
                output: Vec::new(),
                provenance: super::TurnProvenance::default(),
                duration_ms: 0,
                background_calls: Vec::new(),
            },
        });
        super::delivery::admit_delivery(&parent.inner, envelope).unwrap();
        {
            let state = parent.inner.state.lock().unwrap();
            assert!(state.deliveries.contains_key(&child_turn.makima_id()));
            assert!(state.delivery_runs.is_empty());
        }

        let (popped, release_pop) = parent.checkpoints().pause(ActorCheckpoint::AfterPop);
        release_retire.send(()).unwrap();
        assert!(matches!(
            finished.wait().await,
            TurnOutcome::Completed { .. }
        ));
        until(|| !popped.is_empty()).await;
        let continuation = {
            let state = parent.inner.state.lock().unwrap();
            assert_eq!(state.delivery_runs.len(), 1);
            let (&continuation, batch) = state.delivery_runs.iter().next().unwrap();
            assert_eq!(batch, &vec![child_turn.makima_id()]);
            assert!(state.deliveries.contains_key(&child_turn.makima_id()));
            continuation
        };
        assert_ne!(continuation, finished.turn_id());
        release_pop.send(()).unwrap();
        let continuation_ticket = parent.turn_ticket(continuation).unwrap();
        until(|| continuation_ticket.peek().is_some()).await;
        assert!(matches!(
            continuation_ticket.peek(),
            Some(TurnOutcome::Completed { .. })
        ));

        let later = parent
            .submit(input(LATER), None, LATER.into(), SubmitWhen::Queue.into())
            .unwrap();
        until(|| later.peek().is_some()).await;
        let mut started = Vec::new();
        let mut statuses = Vec::new();
        for event in events.try_iter() {
            match event {
                ActorEvent::Start { turn_id, .. } => started.push(turn_id),
                ActorEvent::Delivery(event) => statuses.push(event.status),
                _ => {}
            }
        }
        assert_eq!(
            started,
            vec![finished.turn_id(), continuation, later.turn_id()]
        );
        assert_eq!(
            statuses,
            vec![
                DeliveryStatus::Accepted,
                DeliveryStatus::Executed {
                    parent_turn_id: continuation
                },
            ]
        );
        assert_eq!(scripted.entered.load(Ordering::SeqCst), 3);
        {
            let state = parent.inner.state.lock().unwrap();
            assert!(state.deliveries.is_empty());
            assert!(state.delivery_runs.is_empty());
        }
        parent.close();
        task.await;
    });
}

#[test]
fn unjournaled_admission_is_refused() {
    const PROMPT: &str = "lost after restart";
    smol::block_on(async {
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let agent = manager
            .create_root(Vec::new(), None, Box::new(ScriptedBackend::new()))
            .await
            .unwrap();
        let actor = agent.actor().unwrap();
        actor
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let journal = manager.journal();
        let incarnation = journal.incarnation(agent.id());
        journal.set_incarnation(agent.id(), incarnation.reservation.wrapping_add(1));
        let before = journal.snapshot().state;
        let result = actor.submit(input(PROMPT), None, PROMPT.into(), SubmitWhen::Queue.into());
        assert!(matches!(result, Err(ActorError::WorkAdmission(error))
            if error == JournalError::StaleIncarnation(agent.id()).to_string()));
        assert!(actor.latest_ticket().is_none());
        assert_eq!(journal.snapshot().state, before);
        actor.shutdown();
    });
}

#[test_case(false; "journaled_with_config")]
#[test_case(true; "refused_when_unjournaled")]
fn prepared_turn_admission_commits_with_its_config(stale: bool) {
    const PROMPT: &str = "implement the approved plan";
    smol::block_on(async {
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let started = Gate::new();
        let backend = ScriptedBackend {
            entry_gate: Some(Arc::clone(&started)),
            ..ScriptedBackend::new()
        };
        let agent = manager
            .create_root(Vec::new(), None, Box::new(backend))
            .await
            .unwrap();
        let actor = agent.actor().unwrap();
        actor
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let reservation = actor
            .reserve_prepared_operation(Some(super::PreparedTurn {
                input: input(PROMPT),
                event_sender: None,
                correlation: PROMPT.into(),
            }))
            .unwrap();
        reservation
            .resolve(Some(super::ConfigChange::ToggleWorkflow))
            .unwrap();
        reservation.wait_ready().await.unwrap();
        let journal = manager.journal();
        if stale {
            let incarnation = journal.incarnation(agent.id());
            journal.set_incarnation(agent.id(), incarnation.reservation.wrapping_add(1));
        }
        let before = journal.snapshot();
        let committed = reservation.commit();
        let after = journal.snapshot();
        if stale {
            assert!(
                matches!(committed, Err(ActorError::HistoryCheckpoint(error))
                if error == JournalError::StaleIncarnation(agent.id()).to_string())
            );
            assert!(actor.latest_ticket().is_none());
            assert_eq!(actor.snapshot().queued, 0);
            assert_eq!(after.state, before.state);
        } else {
            let ticket = committed.unwrap().ticket.unwrap();
            assert_eq!(after.revision, before.revision + 1);
            let changes: Vec<_> = after
                .state
                .iter()
                .skip(before.state.iter().len())
                .map(|record| &record.change)
                .collect();
            assert!(matches!(
                changes.as_slice(),
                [
                    StateChange::Config(_),
                    StateChange::Admitted { turn, .. },
                    StateChange::TurnInput { input: Some(_), .. },
                ] if *turn == ticket.turn_id()
            ));
            started.open();
            ticket.wait().await;
        }
        actor.shutdown();
    });
}

#[test]
fn queued_compacts_are_journaled_until_removed_or_run() {
    const RUNNING: &str = "running";
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        let state = Arc::clone(&backend.state);
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let agent = manager
            .create_root(Vec::new(), None, Box::new(backend))
            .await
            .unwrap();
        let actor = agent.actor().unwrap();
        actor
            .initialize_config(super::EffectiveAgentConfig::new(
                policy(false),
                AgentMode::Build,
            ))
            .unwrap();
        let journal = manager.journal();
        let queued = || {
            journal
                .snapshot()
                .fold()
                .unwrap()
                .scopes
                .get(&Some(agent.id()))
                .map_or(0, |scope| scope.compacts.len())
        };
        let running = actor
            .submit(
                input(RUNNING),
                None,
                RUNNING.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| turn_popped(&actor)).await;
        actor.push_compact(7, None).unwrap();
        actor.push_compact(8, None).unwrap();
        assert_eq!(queued(), 2);
        let removed = actor
            .pending_queue()
            .into_iter()
            .find_map(|entry| match entry {
                super::PendingQueueEntry::Compact {
                    operation_id,
                    run_id: 7,
                    ..
                } => Some(operation_id),
                _ => None,
            })
            .unwrap();
        assert!(actor.remove_pending_compact(removed).is_some());
        assert_eq!(queued(), 1);
        gate.open();
        assert!(matches!(
            running.wait().await,
            TurnOutcome::Completed { .. }
        ));
        until(|| state.compacts.load(Ordering::SeqCst) == 1).await;
        until(|| queued() == 0).await;
        actor.shutdown();
    });
}

fn compact_scope(journal: &SessionJournal, agent: AgentId) -> StoredScopeState {
    journal
        .snapshot()
        .fold()
        .unwrap()
        .scopes
        .get(&Some(agent))
        .cloned()
        .unwrap_or_default()
}

fn settled_with_compaction(journal: &SessionJournal) -> bool {
    let snapshot = journal.snapshot();
    snapshot
        .state
        .iter()
        .zip(snapshot.state.iter().skip(1))
        .any(|(compaction, settled)| {
            matches!(
                (&compaction.change, &settled.change),
                (
                    StateChange::Compaction { .. },
                    StateChange::CompactSettled { .. }
                )
            )
        })
}

fn pending_compacts(actor: &AgentActorHandle) -> Vec<u64> {
    actor
        .pending_queue()
        .into_iter()
        .filter_map(|entry| match entry {
            super::PendingQueueEntry::Compact { operation_id, .. } => Some(operation_id),
            _ => None,
        })
        .collect()
}

/// A standalone compaction cancelled before it ran records its settlement
/// before its handle resolves, so a crash right after the caller saw the
/// result cannot bring the request back.
#[test]
fn cancelled_standalone_compaction_journals_before_it_resolves() {
    smol::block_on(async {
        let (_manager, actor, journal) = journaled_root(ScriptedBackend::new()).await;
        let (popped, release) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        let compaction = actor.push_compact(1, None).unwrap();
        popped.recv_async().await.unwrap();
        actor.cancel_existing();
        let (resolved_tx, resolved) = flume::bounded(1);
        let probed = compaction.clone();
        journal
            .checkpoints
            .probe(JournalCheckpoint::Commit, move || {
                resolved_tx.send(probed.peek().is_some()).unwrap();
            });
        release.send(()).unwrap();
        assert_eq!(
            compaction.wait().await.status(),
            CompactionStatus::Cancelled
        );
        assert!(!resolved.recv_async().await.unwrap());
        actor.shutdown();
    });
}

/// A standalone compaction's spend, paid even when it fails, is charged to
/// the agent once and kept in its record, so the restored total has it.
#[test]
fn standalone_compaction_spend_survives_reactivation() {
    smol::block_on(async {
        let backend = ScriptedBackend::new();
        backend.state.compact_fails.store(true, Ordering::SeqCst);
        let (manager, actor, journal) = journaled_root(backend).await;
        let compaction = actor.push_compact(1, None).unwrap();
        assert_eq!(compaction.wait().await.status(), CompactionStatus::Failed);
        assert_eq!(actor.snapshot().cumulative_usage, COMPACT_USAGE);
        assert_eq!(
            AgentManagerHandle::restored_usage(
                &journal.snapshot(),
                &journal.agent(actor.agent_id()).unwrap()
            ),
            COMPACT_USAGE
        );
        manager.shutdown(HANG_GUARD).await;
    });
}

async fn journaled_root(
    backend: ScriptedBackend,
) -> (AgentManagerHandle, AgentActorHandle, Arc<SessionJournal>) {
    let manager = AgentManagerHandle::new(Default::default()).unwrap();
    let agent = manager
        .create_root(Vec::new(), None, Box::new(backend))
        .await
        .unwrap();
    let actor = agent.actor().unwrap();
    actor
        .initialize_config(super::EffectiveAgentConfig::new(
            policy(false),
            AgentMode::Build,
        ))
        .unwrap();
    let journal = manager.journal();
    (manager, actor, journal)
}

#[test_case(true; "completed_with_its_compaction")]
#[test_case(false; "unfinished_after_the_run")]
fn standalone_compact_settlement(replaces: bool) {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend {
            compact_gate: Some(Arc::clone(&gate)),
            ..ScriptedBackend::new()
        };
        backend
            .state
            .compact_replaces
            .store(replaces, Ordering::SeqCst);
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        let agent = actor.agent_id();
        actor.push_compact(1, None).unwrap();
        until(|| state.compacts.load(Ordering::SeqCst) == 1).await;
        if replaces {
            until(|| compact_scope(&journal, agent).compacts.is_empty()).await;
        } else {
            assert_eq!(compact_scope(&journal, agent).compacts.len(), 1);
        }
        gate.open();
        until(|| compact_scope(&journal, agent).compacts.is_empty()).await;
        assert_eq!(settled_with_compaction(&journal), replaces);
        actor.shutdown();
    });
}

#[test_case(true; "compacted")]
#[test_case(false; "extracted_without_compacting")]
fn interrupt_compact_settles_with_its_turn(replaces: bool) {
    const RUNNING: &str = "running";
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend::gated(Arc::clone(&gate));
        *backend.state.interrupt_compaction.lock().unwrap() = Some(replaces);
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        let agent = actor.agent_id();
        let running = actor
            .submit(
                input(RUNNING),
                None,
                RUNNING.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| turn_popped(&actor)).await;
        actor.push_compact(1, None).unwrap();
        assert_eq!(compact_scope(&journal, agent).compacts.len(), 1);
        gate.open();
        assert!(matches!(
            running.wait().await,
            TurnOutcome::Completed { .. }
        ));
        until(|| compact_scope(&journal, agent).compacts.is_empty()).await;
        assert_eq!(state.compacts.load(Ordering::SeqCst), 0);
        assert_eq!(settled_with_compaction(&journal), replaces);
        actor.shutdown();
    });
}

#[test]
fn prepared_turn_orders_before_compact_queued_behind_it() {
    const PREPARED: &str = "prepared before compact";
    smol::block_on(async {
        let (start, wait) = flume::bounded(1);
        let (manager, actor) = managed_actor(ScriptedBackend::new(), Some(wait)).await;
        let journal = manager.journal();
        let operation = actor
            .reserve_prepared_operation(Some(super::PreparedTurn {
                input: input(PREPARED),
                event_sender: None,
                correlation: PREPARED.into(),
            }))
            .unwrap();
        actor.push_compact(1, None).unwrap();
        let ticket = operation
            .commit_when_ready(None)
            .await
            .unwrap()
            .ticket
            .unwrap();
        let scope = compact_scope(&journal, actor.agent_id());
        assert!(scope.admitted.contains_key(&ticket.turn_id()));
        let [compact] = scope.compacts.keys().copied().collect::<Vec<_>>()[..] else {
            panic!("one compact must stay queued behind the prepared turn");
        };
        assert!(ticket.turn_id().makima_id() < compact);
        start.send(()).unwrap();
        manager.shutdown(HANG_GUARD).await;
    });
}

#[test]
fn compact_records_keep_the_policy_generation() {
    const RUNNING: &str = "running";
    smol::block_on(async {
        let gate = Gate::new();
        let (_manager, actor, journal) =
            journaled_root(ScriptedBackend::gated(Arc::clone(&gate))).await;
        let agent = actor.agent_id();
        actor
            .reserve_prepared_operation(None)
            .unwrap()
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        let generation = actor.config_snapshot().unwrap().generation;
        assert_ne!(generation, 0);
        let running = actor
            .submit(
                input(RUNNING),
                None,
                RUNNING.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| turn_popped(&actor)).await;
        actor.push_compact(1, None).unwrap();
        assert_eq!(compact_scope(&journal, agent).generation, generation);
        let [operation_id] = pending_compacts(&actor)[..] else {
            panic!("one compact must be queued");
        };
        assert!(actor.remove_pending_compact(operation_id).is_some());
        let scope = compact_scope(&journal, agent);
        assert!(scope.compacts.is_empty());
        assert_eq!(scope.generation, generation);
        gate.open();
        running.wait().await;
        actor.shutdown();
    });
}

#[test]
fn unjournaled_compact_removal_keeps_the_request_queued() {
    const RUNNING: &str = "running";
    smol::block_on(async {
        let gate = Gate::new();
        let (_manager, actor, journal) =
            journaled_root(ScriptedBackend::gated(Arc::clone(&gate))).await;
        let agent = actor.agent_id();
        let running = actor
            .submit(
                input(RUNNING),
                None,
                RUNNING.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| turn_popped(&actor)).await;
        let handle = actor.push_compact(1, None).unwrap();
        let [operation_id] = pending_compacts(&actor)[..] else {
            panic!("one compact must be queued");
        };
        let incarnation = journal.incarnation(agent);
        journal.set_incarnation(agent, incarnation.reservation.wrapping_add(1));
        assert!(actor.remove_pending_compact(operation_id).is_none());
        assert_eq!(pending_compacts(&actor), vec![operation_id]);
        assert_eq!(compact_scope(&journal, agent).compacts.len(), 1);
        assert!(handle.peek().is_none());
        journal.set_incarnation(agent, incarnation.reservation);
        assert!(actor.remove_pending_compact(operation_id).is_some());
        assert!(compact_scope(&journal, agent).compacts.is_empty());
        assert_eq!(handle.peek(), Some(CompactionOutcome::Cancelled));
        gate.open();
        running.wait().await;
        actor.shutdown();
    });
}

#[test]
fn compaction_finishing_after_a_config_change_keeps_the_new_generation() {
    smol::block_on(async {
        let entry = Gate::new();
        let backend = ScriptedBackend {
            compact_entry_gate: Some(Arc::clone(&entry)),
            ..ScriptedBackend::new()
        };
        backend.state.compact_replaces.store(true, Ordering::SeqCst);
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        let agent = actor.agent_id();
        actor.push_compact(1, None).unwrap();
        until(|| state.compacts.load(Ordering::SeqCst) == 1).await;
        actor
            .reserve_prepared_operation(None)
            .unwrap()
            .commit_when_ready(Some(fast_change(true)))
            .await
            .unwrap();
        let generation = actor.config_snapshot().unwrap().generation;
        assert_ne!(state.compact_policies.lock().unwrap()[0].1, generation);
        entry.open();
        until(|| compact_scope(&journal, agent).compacts.is_empty()).await;
        assert!(settled_with_compaction(&journal));
        assert_eq!(compact_scope(&journal, agent).generation, generation);
        actor.shutdown();
    });
}

#[test_case(true; "journaled")]
#[test_case(false; "journal_refused")]
fn bulk_cancel_settles_drained_compacts(journaled: bool) {
    const RUNNING: &str = "running";
    smol::block_on(async {
        let gate = Gate::new();
        let (_manager, actor, journal) =
            journaled_root(ScriptedBackend::gated(Arc::clone(&gate))).await;
        let agent = actor.agent_id();
        let running = actor
            .submit(
                input(RUNNING),
                None,
                RUNNING.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| turn_popped(&actor)).await;
        actor.push_compact(1, None).unwrap();
        actor.push_compact(2, None).unwrap();
        let incarnation = journal.incarnation(agent);
        if !journaled {
            journal.set_incarnation(agent, incarnation.reservation.wrapping_add(1));
        }
        actor.cancel_existing();
        assert!(pending_compacts(&actor).is_empty());
        assert_eq!(
            compact_scope(&journal, agent).compacts.len(),
            if journaled { 0 } else { 2 }
        );
        journal.set_incarnation(agent, incarnation.reservation);
        let cut = actor.capture_suspend().unwrap();
        actor.settle_close(cut);
        assert_eq!(
            compact_scope(&journal, agent).compacts.len(),
            if journaled { 0 } else { 2 }
        );
        gate.open();
        running.wait().await;
    });
}

#[test]
fn compact_removed_while_suspension_drains_stays_removed() {
    const RUNNING: &str = "running";
    smol::block_on(async {
        let gate = Gate::new();
        let (_manager, actor, journal) =
            journaled_root(ScriptedBackend::gated(Arc::clone(&gate))).await;
        let agent = actor.agent_id();
        actor
            .submit(
                input(RUNNING),
                None,
                RUNNING.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| turn_popped(&actor)).await;
        actor.push_compact(1, None).unwrap();
        actor.push_compact(2, None).unwrap();
        let [removed, _] = pending_compacts(&actor)[..] else {
            panic!("two compacts must be queued");
        };
        let (captured, cut) = flume::bounded(1);
        let (release, released) = flume::bounded(1);
        actor
            .checkpoints()
            .pause_with(ActorCheckpoint::AfterCloseCut, captured, released);
        let suspending = actor.clone();
        let thread = std::thread::spawn(move || {
            if let Some(cut) = suspending.capture_suspend() {
                suspending.settle_close(cut);
            }
        });
        cut.recv_async().await.unwrap();
        assert!(actor.remove_pending_compact(removed).is_some());
        release.send(()).unwrap();
        thread.join().unwrap();
        assert!(pending_compacts(&actor).is_empty());
        assert_eq!(compact_scope(&journal, agent).compacts.len(), 1);
        gate.open();
    });
}

#[derive(Clone, Copy, PartialEq)]
enum TerminalStaging {
    Staged,
    Refused,
    Skipped,
}

#[test_case(TerminalStaging::Staged; "terminal_staged")]
#[test_case(TerminalStaging::Refused; "terminal_refused")]
#[test_case(TerminalStaging::Skipped; "terminal_not_persisted")]
fn admission_warning_clears_only_with_a_staged_terminal(staging: TerminalStaging) {
    const RUNNING: &str = "running without a journaled admission";
    const ADMISSION_ERROR: &str = "admission was not journaled";
    smol::block_on(async {
        let gate = Gate::new();
        let mut backend = ScriptedBackend::gated(Arc::clone(&gate));
        backend.persist_turn_results = staging != TerminalStaging::Skipped;
        backend.terminal_checkpoint = Some(Arc::new(move |snapshot| {
            Box::pin(async move {
                match snapshot.journal {
                    Some(journal) if staging == TerminalStaging::Staged => {
                        journal
                            .wait_terminal_conversion(
                                snapshot.result.outcome.agent_id(),
                                snapshot.result.outcome.turn_id(),
                            )
                            .await
                    }
                    _ => Ok(()),
                }
            })
        }));
        let (_manager, actor, journal) = journaled_root(backend).await;
        let agent = actor.agent_id();
        let running = actor
            .submit(
                input(RUNNING),
                None,
                RUNNING.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        until(|| turn_popped(&actor)).await;
        journal.set_admission_error(agent, running.turn_id(), ADMISSION_ERROR.into());
        let incarnation = journal.incarnation(agent);
        if staging == TerminalStaging::Refused {
            journal.set_incarnation(agent, incarnation.reservation.wrapping_add(1));
        }
        gate.open();
        running.wait().await;
        assert_eq!(
            journal.persistence_error(),
            (staging != TerminalStaging::Staged).then(|| ADMISSION_ERROR.to_owned())
        );
        journal.set_incarnation(agent, incarnation.reservation);
        actor.shutdown();
    });
}

#[test_case(true; "suspending")]
#[test_case(false; "open")]
fn rolled_back_compaction_requeues_only_while_suspending(suspending: bool) {
    const INSTRUCTIONS: &str = "keep the rollback notes";
    const NEXT: &str = "after the rollback";
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend {
            compact_gate: Some(Arc::clone(&gate)),
            ..ScriptedBackend::new()
        };
        backend.state.compact_replaces.store(true, Ordering::SeqCst);
        backend
            .state
            .compact_rolls_back
            .store(true, Ordering::SeqCst);
        let (_manager, actor, journal) = journaled_root(backend).await;
        let agent = actor.agent_id();
        actor.push_compact(1, Some(INSTRUCTIONS.into())).unwrap();
        let id = journal
            .snapshot()
            .state
            .iter()
            .find_map(|record| match record.change {
                StateChange::CompactQueued { id, .. } => Some(id),
                _ => None,
            })
            .unwrap();
        until(|| compact_scope(&journal, agent).compacts.is_empty()).await;
        assert!(settled_with_compaction(&journal));
        if suspending {
            let cut = actor.capture_suspend().unwrap();
            actor.settle_close(cut);
            gate.open();
            until(|| !compact_scope(&journal, agent).compacts.is_empty()).await;
            assert_eq!(
                compact_scope(&journal, agent)
                    .compacts
                    .into_iter()
                    .collect::<Vec<_>>(),
                vec![(id, Some(INSTRUCTIONS.to_owned()))]
            );
        } else {
            gate.open();
            actor
                .submit(input(NEXT), None, NEXT.into(), SubmitWhen::Queue.into())
                .unwrap()
                .wait()
                .await;
            assert!(compact_scope(&journal, agent).compacts.is_empty());
            actor.shutdown();
        }
    });
}
