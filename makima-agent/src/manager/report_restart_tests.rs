use super::{
    AgentLimits, AgentManagerHandle, AgentResidency, ManagerError, ReactivationError, ResidentAgent,
};
use crate::CompactionOutcome;
use crate::test_util::HANG_GUARD;
use crate::{
    ActorBackend, AgentActorHandle, AgentId, AgentInput, AgentMode, BackendResult, DoneReason,
    History, ModeDef, ModeId, RunSettings, SubmitWhen, ToolOutput, TurnAdmissionOptions,
    TurnContext, TurnId, TurnOutcome, WorkKind,
    actor::{
        ActorHistory, ChildDelivery, EffectiveAgentConfig, MAX_DELIVERY_PREVIEW_BYTES,
        MAX_PENDING_DELIVERIES, MAX_PENDING_PREVIEW_BYTES, TurnOrigin, TurnProvenance, TurnResult,
        calls::change,
    },
    journal::{JournalChange, JournalCommit, SessionJournal},
    session::recovery::{
        CONTINUATION_DISABLED, RecoveredSession, RecoveryCandidate, tests::for_each_durable_prefix,
    },
    session::writer::{SessionWriter, forget},
    test_util::MockBackend,
};
use futures_lite::future::or;
use makima_domain::{ModelId, id::MakimaId};
use makima_providers::{Message, Model, ObservationSource, TokenUsage, provider::unconfigured};
use makima_storage::{
    StateDir,
    checkpoint::CheckpointPublication,
    session_state::{
        StateChange, StoredAgentConfig, StoredAgentLifecycle, StoredAgentRecord, StoredAgentSpec,
        StoredCall, StoredCallOp, StoredCallResult, StoredCallStatus, StoredDeliveryOp,
        StoredModeCeiling, StoredTurnOrigin, StoredTurnStatus,
    },
    sessions::Session,
    test_util::test_record,
};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tempfile::TempDir;
use test_case::test_case;
const MODEL: &str = "test/restart-model";
const INITIAL: &str = "retained history before report";
const REPORT: &str = "disk-backed child report";
const JOINED: &str = "message that joined the turn";
const FINISHED: &str = "turn that finished";
const FOLLOW_UP: &str = "follow-up of a plugin";
const REACTIVATION_FAILURE: &str = "restored model is unavailable";
const SUMMARY: &str = "compacted retained history";
const CHILD_KEY: &str = "restart-child";
const CALL: &str = "call";
const CALL_OUTPUT: &str = "output of a background call";
const UNPUBLISHED: &str = "unpublished-after-checkpoint";
const PLUGIN_VERSION: u32 = 1;
const PRESENTATION_ID: u64 = 71;
/// Only guards against hangs; generous so a loaded runner cannot trip it.
const FAILURE_REPORT_TIMEOUT: &str = "restored child failure report did not settle";
const FAILURE_REPORT_MISSING: &str = "restored child failure report did not execute";
const QUEUED_RECORD_MISSING: &str = "recovery report record is missing from the log";
const PUBLICATION_REJECTED: &str = "recovery publication rejected";

type StoredSession = Session<Message, TokenUsage, ToolOutput>;

#[derive(Debug, PartialEq, Eq)]
enum Progress {
    Turn(TurnId),
    Compacted,
    Dropped,
}
struct ReportBackend {
    executions: Arc<AtomicUsize>,
    progress: flume::Sender<Progress>,
    expected_failure: Option<&'static str>,
}
impl Drop for ReportBackend {
    fn drop(&mut self) {
        let _ = self.progress.send(Progress::Dropped);
    }
}
impl ActorBackend for ReportBackend {
    fn run_turn<'a>(
        &'a mut self,
        mut history: ActorHistory<'a>,
        context: TurnContext,
        _: AgentInput,
        _: WorkKind,
    ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            self.executions.fetch_add(1, Ordering::SeqCst);
            let inbox = context.inbox.unwrap();
            let mut consumed = 0;
            inbox.commit_completions(&mut |message| {
                let (_, envelope) = message
                    .first_text_content()
                    .unwrap()
                    .split_once('\n')
                    .unwrap();
                let envelope: serde_json::Value = serde_json::from_str(envelope).unwrap();
                if let Some(diagnostic) = self.expected_failure {
                    let outcome: TurnOutcome =
                        serde_json::from_value(envelope["outcome"].clone()).unwrap();
                    let TurnOutcome::Failed { failure, .. } = outcome else {
                        panic!("expected restored child failure");
                    };
                    assert_eq!(failure.diagnostic, diagnostic);
                    assert_eq!(
                        context
                            .managed_turn
                            .as_ref()
                            .unwrap()
                            .manager()
                            .active_child_count(context.agent_id),
                        1,
                    );
                } else {
                    assert_eq!(envelope["text"].as_str(), Some(REPORT));
                }
                history.push_observation(message).unwrap();
                consumed += 1;
            });
            assert_eq!(consumed, 1);
            inbox.instructions_submitted();
            assert!(inbox.finish());
            let turn = context.turn_id.unwrap();
            self.progress.send(Progress::Turn(turn)).unwrap();
            BackendResult::EnteredRun(TurnOutcome::completed(
                context.agent_id,
                turn,
                TokenUsage::default(),
                0,
                DoneReason::EndTurn,
            ))
        })
    }
    fn run_compact<'a>(
        &'a mut self,
        mut history: ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            history
                .replace_compacted(vec![Message::observation(SUMMARY.into())])
                .await
                .unwrap();
            self.progress.send(Progress::Compacted).unwrap();
            BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
        })
    }
}
fn seed() -> (StoredSession, Arc<SessionJournal>, Arc<ChildDelivery>) {
    let root = AgentId::generate();
    let child = AgentId::generate();
    let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), ".");
    session.bind_root_id(root).unwrap();
    let journal = Arc::new(SessionJournal::default());
    let records: Vec<_> = [(root, None), (child, Some(root))]
        .into_iter()
        .map(|(id, parent)| StoredAgentRecord {
            transcript_key: parent.map_or_else(String::new, |_| CHILD_KEY.into()),
            lifecycle: if parent.is_some() {
                StoredAgentLifecycle::Closed
            } else {
                StoredAgentLifecycle::Open
            },
            ..test_record(id, parent)
        })
        .collect();
    let config = StoredAgentConfig {
        cwd: ".".into(),
        model: ModelId::parse(MODEL).unwrap(),
        thinking: None,
        fast: true,
        workflow: false,
        compaction: None,
        mode: ModeDef::default_for(ModeId::Build).stored_snapshot(&AgentMode::Build),
        options: Default::default(),
    };
    let history = History::new(vec![Message::user(INITIAL.into())]);
    let delivery = Arc::new(ChildDelivery {
        label: None,
        result: TurnResult {
            outcome: TurnOutcome::completed(
                child,
                TurnId::generate(),
                TokenUsage::default(),
                0,
                DoneReason::EndTurn,
            ),
            text: REPORT.into(),
            output: Vec::new(),
            provenance: TurnProvenance::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        },
    });
    let mut changes: Vec<_> = records
        .iter()
        .map(|record| JournalChange {
            agent: Some(record.id),
            generation: 0,
            change: StateChange::Config(config.clone()),
        })
        .collect();
    changes.push(JournalChange {
        agent: Some(child),
        generation: 0,
        change: StateChange::Turn {
            turn: delivery.result.outcome.turn_id(),
            result: delivery
                .result
                .to_stored(journal.snapshot().epoch, None)
                .unwrap(),
        },
    });
    journal
        .commit(JournalCommit {
            histories: records
                .iter()
                .map(|record| (record.id, history.snapshot().clone()))
                .collect(),
            managed_histories: records.iter().map(|record| record.id).collect(),
            agents: records,
            changes,
            ..Default::default()
        })
        .unwrap();
    (session, journal, delivery)
}
fn restore(journal: &Arc<SessionJournal>) -> AgentManagerHandle {
    let snapshot = journal.checkpoint_snapshot().unwrap();
    let view = snapshot.fold().unwrap();
    AgentManagerHandle::restore_graph(
        AgentLimits::default(),
        Arc::clone(journal),
        view,
        snapshot.histories,
    )
    .unwrap()
}
async fn activate(
    manager: &AgentManagerHandle,
    parent: AgentId,
    executions: &Arc<AtomicUsize>,
    progress: &flume::Sender<Progress>,
    expected_failure: Option<&'static str>,
) -> (AgentActorHandle, flume::Sender<()>) {
    let (start, wait) = flume::bounded(1);
    let backend = ReportBackend {
        executions: Arc::clone(executions),
        progress: progress.clone(),
        expected_failure,
    };
    let agent = manager
        .ensure_resident_with(parent, |_| async move {
            Ok(resident_agent(backend, Some(wait)))
        })
        .await
        .unwrap();
    (agent.actor().unwrap(), start)
}

fn resident_agent(
    backend: impl ActorBackend + 'static,
    start: Option<flume::Receiver<()>>,
) -> ResidentAgent {
    ResidentAgent {
        backend: Box::new(backend),
        config: EffectiveAgentConfig::new(
            RunSettings {
                provider: unconfigured(),
                model: Model::from_id(ModelId::parse(MODEL).unwrap()),
                fast: true,
                workflow: false,
                thinking: Default::default(),
            },
            AgentMode::Build,
        )
        .with_mode_def(Some(ModeDef::default_for(ModeId::Build))),
        shared_messages: None,
        start,
        initialize: None,
    }
}

async fn publish(
    journal: &SessionJournal,
    session: &mut StoredSession,
    state: &StateDir,
) -> StoredSession {
    let checkpoint = journal.capture_checkpoint().await.unwrap();
    checkpoint.snapshot().apply_to(session).unwrap();
    session.save(state).unwrap();
    journal.acknowledge(checkpoint.snapshot()).unwrap();
    StoredSession::load(session.id, state).unwrap()
}
async fn crash(manager: AgentManagerHandle, events: &flume::Receiver<Progress>, resident: bool) {
    let tasks: Vec<_> = manager
        .lock_graph()
        .nodes
        .values_mut()
        .filter_map(|node| node.task.take())
        .collect();
    for task in tasks {
        task.cancel().await;
    }
    if resident {
        assert_eq!(events.recv_async().await.unwrap(), Progress::Dropped);
    }
    drop(manager);
}
fn report_count(session: &StoredSession, child: AgentId, turn: TurnId) -> usize {
    let source = ObservationSource::ChildResult {
        agent_id: child.to_string(),
        turn_id: turn.to_string(),
    };
    session
        .messages()
        .iter()
        .filter(|message| message.observation_source.as_ref() == Some(&source))
        .count()
}
#[test_case(false, false; "dormant_consumed")]
#[test_case(true, false; "resident_consumed")]
#[test_case(false, true; "dormant_withdrawn")]
#[test_case(true, true; "resident_withdrawn")]
fn report_restart_preserves_published_prefix_and_terminal_dedup(resident: bool, withdraw: bool) {
    smol::block_on(or(scenario(resident, withdraw), async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("disk-backed report restart did not settle");
    }));
}
async fn scenario(resident: bool, withdraw: bool) {
    let directory = TempDir::new().unwrap();
    let state = StateDir::from_path(directory.path().to_path_buf());
    let (mut session, journal, delivery) = seed();
    let parent = session.root_agent_id().unwrap();
    let identity = (
        delivery.result.outcome.agent_id(),
        delivery.result.outcome.turn_id(),
    );
    let session_id = session.id;
    let executions = Arc::new(AtomicUsize::new(0));
    let (progress, events) = flume::unbounded();
    let manager = restore(&journal);
    assert_eq!(
        manager.node(parent).unwrap().residency,
        AgentResidency::Dormant
    );
    let parked = if resident {
        Some(activate(&manager, parent, &executions, &progress, None).await)
    } else {
        None
    };
    manager.deliver(parent, Arc::clone(&delivery)).unwrap();
    let saved = publish(&journal, &mut session, &state).await;
    let queued = saved.latest_state().unwrap();
    assert!(matches!(
        &queued.scopes[&Some(parent)].deliveries[&identity],
        StoredDeliveryOp::Queued(_)
    ));
    assert_eq!(report_count(&saved, identity.0, identity.1), 0);
    journal
        .commit(JournalCommit {
            changes: vec![JournalChange {
                agent: Some(parent),
                generation: 0,
                change: StateChange::Plugin {
                    key: UNPUBLISHED.into(),
                    version: PLUGIN_VERSION,
                    value: Some(true.into()),
                },
            }],
            ..Default::default()
        })
        .unwrap();
    assert!(journal.snapshot().seq > saved.state().last().unwrap().seq);
    crash(manager, &events, resident).await;
    drop(parked);
    drop(journal);
    drop(session);
    drop(saved);
    let mut session = StoredSession::load(session_id, &state).unwrap();
    assert_eq!(session.id, session_id);
    assert_eq!(session.root_agent_id(), Some(parent));
    assert!(
        !session.latest_state().unwrap().scopes[&Some(parent)]
            .plugins
            .contains_key(UNPUBLISHED)
    );
    let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
    let manager = restore(&journal);
    let (actor, start) = activate(&manager, parent, &executions, &progress, None).await;
    assert_eq!(actor.inner.state.lock().unwrap().deliveries.len(), 1);
    if withdraw {
        assert!(actor.withdraw_child_delivery(identity.1));
    }
    start.send(()).unwrap();
    if !withdraw {
        let Progress::Turn(turn) = events.recv_async().await.unwrap() else {
            panic!("report did not execute")
        };
        journal
            .wait_terminal_conversion(parent, turn)
            .await
            .unwrap();
    }
    manager.wait_settled().await;
    let terminal = if withdraw {
        StoredDeliveryOp::Withdrawn
    } else {
        StoredDeliveryOp::Consumed
    };
    let expected = usize::from(!withdraw);
    let saved = publish(&journal, &mut session, &state).await;
    assert_eq!(
        saved.latest_state().unwrap().scopes[&Some(parent)].deliveries[&identity],
        terminal
    );
    assert_eq!(report_count(&saved, identity.0, identity.1), expected);
    assert_eq!(executions.load(Ordering::SeqCst), expected);
    drop(actor);
    crash(manager, &events, true).await;
    drop(journal);
    drop(session);
    drop(saved);
    for compact in [true, false] {
        let mut session = StoredSession::load(session_id, &state).unwrap();
        assert_eq!(
            session.latest_state().unwrap().scopes[&Some(parent)].deliveries[&identity],
            terminal
        );
        assert_eq!(
            report_count(&session, identity.0, identity.1),
            if compact { expected } else { 0 }
        );
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        let manager = restore(&journal);
        manager.deliver(parent, Arc::clone(&delivery)).unwrap();
        let (actor, start) = activate(&manager, parent, &executions, &progress, None).await;
        manager.deliver(parent, Arc::clone(&delivery)).unwrap();
        assert!(actor.inner.state.lock().unwrap().deliveries.is_empty());
        let drained = actor.next_drain();
        start.send(()).unwrap();
        drained.recv_async().await.unwrap();
        manager.wait_settled().await;
        if compact {
            let epoch = journal.snapshot().histories[&parent].epoch;
            actor.push_compact(PRESENTATION_ID, None).unwrap();
            assert_eq!(events.recv_async().await.unwrap(), Progress::Compacted);
            manager.wait_settled().await;
            assert_ne!(journal.snapshot().histories[&parent].epoch, epoch);
            let saved = publish(&journal, &mut session, &state).await;
            assert!(saved.history_snapshot().compacted);
            assert_eq!(saved.messages()[0].first_text_content(), Some(SUMMARY));
            assert_eq!(report_count(&saved, identity.0, identity.1), 0);
            assert_eq!(
                saved.latest_state().unwrap().scopes[&Some(parent)].deliveries[&identity],
                terminal
            );
        }
        assert_eq!(executions.load(Ordering::SeqCst), expected);
        assert!(events.is_empty());
        drop(actor);
        crash(manager, &events, true).await;
    }
}

#[test_case(true; "resident")]
#[test_case(false; "dormant")]
fn restored_child_failure_reaches_parent_exactly_once(resident: bool) {
    smol::block_on(or(restored_child_failure_scenario(resident), async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("{FAILURE_REPORT_TIMEOUT}");
    }));
}

#[test_case(None; "child_completion")]
#[test_case(Some(CONTINUATION_DISABLED); "disabled_continuation")]
fn child_report_survives_every_durable_prefix(failure: Option<&'static str>) {
    let directory = TempDir::new().unwrap();
    let state = StateDir::from_path(directory.path().to_path_buf());
    let (session, child, turn) =
        smol::block_on(or(write_consumed_report(&state, failure), async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{FAILURE_REPORT_TIMEOUT}");
        }));
    let parent = session.root_agent_id().unwrap();
    let mut saw_admitted = false;
    let mut saw_queued = false;
    let mut saw_consumed = false;
    for_each_durable_prefix(&state, session.id, true, |candidate| {
        let view = candidate.session.latest_state().unwrap();
        let delivery = view
            .scopes
            .get(&Some(parent))
            .and_then(|scope| scope.deliveries.get(&(child, turn)));
        let child_scope = view.scopes.get(&Some(child));
        let terminal = child_scope.and_then(|scope| {
            scope
                .results
                .iter()
                .find_map(|(id, result)| (*id == turn).then_some(result))
        });
        let admitted = child_scope.is_some_and(|scope| scope.admitted.contains_key(&turn));
        let consumed = matches!(delivery, Some(StoredDeliveryOp::Consumed));
        assert_eq!(
            report_count(&candidate.session, child, turn),
            usize::from(consumed)
        );
        assert_eq!(terminal.is_some(), delivery.is_some());
        assert_eq!(
            candidate
                .session
                .state()
                .iter()
                .filter(|record| {
                    record.agent == Some(child)
                        && matches!(record.change, StateChange::Turn { turn: id, .. } if id == turn)
                })
                .count(),
            usize::from(terminal.is_some()),
        );
        if let Some(terminal) = terminal {
            assert!(!admitted);
            match (&terminal.outcome.status, failure) {
                (StoredTurnStatus::Completed { .. }, None) => (),
                (StoredTurnStatus::Failed { failure }, Some(expected)) => {
                    assert_eq!(failure.diagnostic, expected);
                }
                _ => panic!("unexpected child terminal outcome"),
            }
        }
        match delivery {
            Some(StoredDeliveryOp::Queued(report)) => {
                assert_eq!(Some(&report.result), terminal);
                saw_queued = true;
            }
            Some(StoredDeliveryOp::Consumed) => {
                saw_consumed = true;
                if !view.scopes[&Some(parent)].admitted.is_empty() {
                    return;
                }
            }
            None if admitted => saw_admitted = true,
            None => return,
            _ => panic!("unexpected child delivery state"),
        }
        smol::block_on(or(
            async {
                let candidate = if admitted && failure.is_some() {
                    RecoveryCandidate::prepare_with_continuation(candidate.session, false).unwrap()
                } else {
                    candidate
                };
                let journal = candidate.journal;
                let mut replayed = candidate.session;
                let manager = restore(&journal);
                if admitted && failure.is_none() {
                    complete_child(&manager, child, turn).await;
                }
                let executions = Arc::new(AtomicUsize::new(0));
                let (progress, events) = flume::unbounded();
                let (actor, start) =
                    activate(&manager, parent, &executions, &progress, failure).await;
                let drained = actor.next_drain();
                start.send(()).unwrap();
                if consumed {
                    drained.recv_async().await.unwrap();
                } else {
                    wait_for_report(&journal, parent, &events).await;
                }
                manager.wait_settled().await;
                assert_eq!(executions.load(Ordering::SeqCst), usize::from(!consumed));
                journal
                    .checkpoint_snapshot()
                    .unwrap()
                    .apply_to(&mut replayed)
                    .unwrap();
                assert_eq!(report_count(&replayed, child, turn), 1);
                let view = replayed.latest_state().unwrap();
                assert_eq!(
                    view.scopes[&Some(parent)].deliveries[&(child, turn)],
                    StoredDeliveryOp::Consumed,
                );
                let child_scope = &view.scopes[&Some(child)];
                assert!(!child_scope.admitted.contains_key(&turn));
                assert_eq!(
                    replayed
                        .state()
                        .iter()
                        .filter(|record| {
                            record.agent == Some(parent)
                                && matches!(record.change, StateChange::Delivery {
                                id, op: StoredDeliveryOp::Consumed,
                            } if id == (child, turn))
                        })
                        .count(),
                    1
                );
                drop(actor);
                crash(manager, &events, true).await;
            },
            async {
                smol::Timer::after(HANG_GUARD).await;
                panic!("{FAILURE_REPORT_TIMEOUT}");
            },
        ));
    });
    assert!(saw_admitted && saw_queued && saw_consumed);
}

/// The result of a call from before the restart starts no turn, but it neither
/// delays a report that does nor changes their order in the log.
#[test_case(true; "result_first")]
#[test_case(false; "report_first")]
fn a_report_starts_the_turn_that_a_waiting_call_result_joins(result_first: bool) {
    smol::block_on(async {
        let (session, journal, delivery) = seed();
        let parent = session.root_agent_id().unwrap();
        let call = MakimaId::generate();
        let moved = StoredCallOp::Moved {
            call: StoredCall {
                tool_use_id: CALL.into(),
                tool: CALL.into(),
                summary: CALL.into(),
            },
        };
        let finished = StoredCallOp::Finished {
            result: StoredCallResult {
                status: StoredCallStatus::Finished,
                text: CALL_OUTPUT.into(),
            },
        };
        let record = |op| {
            journal
                .commit(JournalCommit {
                    changes: vec![change(parent, call, op)],
                    ..Default::default()
                })
                .unwrap()
        };
        let manager = restore(&journal);
        record(moved);
        if result_first {
            record(finished);
            manager.deliver(parent, Arc::clone(&delivery)).unwrap();
        } else {
            manager.deliver(parent, Arc::clone(&delivery)).unwrap();
            record(finished);
        }

        let (delivered, texts) = flume::unbounded();
        let backend = MockBackend::STRICT.with_turn(move |_, context, _, _| {
            let delivered = delivered.clone();
            Box::pin(async move {
                let messages = context.inbox.unwrap().drain_completions();
                let texts = messages.iter().filter_map(Message::user_text);
                delivered
                    .send(texts.map(str::to_owned).collect::<Vec<_>>())
                    .unwrap();
                BackendResult::EnteredRun(TurnOutcome::completed(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    TokenUsage::default(),
                    0,
                    DoneReason::EndTurn,
                ))
            })
        });
        manager
            .ensure_resident_with(parent, |_| async { Ok(resident_agent(backend, None)) })
            .await
            .unwrap();
        manager.wait_settled().await;
        let turns: Vec<_> = texts.drain().collect();
        let [turn] = &turns[..] else {
            panic!("{turns:?}");
        };
        let mut expected = [CALL_OUTPUT, REPORT];
        if !result_first {
            expected.reverse();
        }
        assert_eq!(turn.len(), expected.len());
        assert!(
            turn.iter()
                .zip(expected)
                .all(|(text, part)| text.contains(part)),
            "{turn:?}"
        );
        assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
    });
}

/// Saves the turn of a report that a message joined, crashes before or after
/// the turn {took} both, and runs the restored session.
#[test_case(false; "before_the_turn_took_them")]
#[test_case(true; "after_the_turn_took_them")]
fn a_crash_keeps_a_report_and_the_message_that_joined_its_turn(took: bool) {
    let scenario = async {
        let directory = TempDir::new().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        let (mut session, journal, delivery) = seed();
        let parent = session.root_agent_id().unwrap();
        let (child, child_turn) = (
            delivery.result.outcome.agent_id(),
            delivery.result.outcome.turn_id(),
        );
        let (entered, running) = flume::unbounded();
        let (release, released) = flume::unbounded::<()>();
        let backend = move |hang: bool| {
            let (entered, released) = (entered.clone(), released.clone());
            MockBackend::STRICT.with_turn(move |mut history, context, input, _| {
                let (entered, released) = (entered.clone(), released.clone());
                Box::pin(async move {
                    assert!(input.message.is_empty());
                    let turn = context.turn_id.unwrap();
                    entered.send(turn).unwrap();
                    if hang {
                        released.recv_async().await.unwrap();
                    }
                    let inbox = context.inbox.unwrap();
                    let mut batch = history.input_batch().await;
                    for (submission, input) in inbox.drain_presented_instructions() {
                        batch.append_joined_input(
                            turn,
                            submission.journal_id.unwrap(),
                            vec![Message::user(input.message)],
                        );
                    }
                    inbox.commit_completions(&mut |message| {
                        batch.push_observation(message).unwrap();
                    });
                    inbox.instructions_submitted();
                    drop(batch);
                    if hang {
                        entered.send(turn).unwrap();
                        std::future::pending::<()>().await;
                    }
                    BackendResult::EnteredRun(TurnOutcome::completed(
                        context.agent_id,
                        turn,
                        TokenUsage::default(),
                        0,
                        DoneReason::EndTurn,
                    ))
                })
            })
        };

        let manager = restore(&journal);
        let hanging = backend(true);
        let agent = manager
            .ensure_resident_with(parent, |_| async { Ok(resident_agent(hanging, None)) })
            .await
            .unwrap();
        manager.deliver(parent, delivery).unwrap();
        let turn = running.recv_async().await.unwrap();
        let ticket = agent
            .actor()
            .unwrap()
            .submit(
                AgentInput::new(JOINED.into(), Vec::new()),
                None,
                JOINED.into(),
                Default::default(),
            )
            .unwrap();
        assert_eq!(ticket.turn_id(), turn);
        if took {
            release.send(()).unwrap();
            assert_eq!(running.recv_async().await.unwrap(), turn);
        }
        let mut session = publish(&journal, &mut session, &state).await;
        drop((agent, ticket));
        crash(manager, &flume::unbounded().1, false).await;

        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        let manager = restore(&journal);
        let resumed = backend(false);
        manager
            .ensure_resident_with(parent, |_| async { Ok(resident_agent(resumed, None)) })
            .await
            .unwrap();
        assert_eq!(running.recv_async().await.unwrap(), turn);
        journal
            .wait_terminal_conversion(parent, turn)
            .await
            .unwrap();
        manager.wait_settled().await;

        let saved = publish(&journal, &mut session, &state).await;
        let messages = saved.messages();
        let joined = messages
            .iter()
            .filter(|message| message.user_text() == Some(JOINED))
            .count();
        assert_eq!(joined, 1);
        assert_eq!(report_count(&saved, child, child_turn), 1);
        assert!(messages.iter().all(|message| !message.content.is_empty()));
        let view = saved.latest_state().unwrap();
        let scope = &view.scopes[&Some(parent)];
        assert!(scope.admitted.is_empty());
        assert!(scope.joined_inputs.is_empty());
        assert_eq!(
            scope.deliveries[&(child, child_turn)],
            StoredDeliveryOp::Consumed
        );
        assert!(running.is_empty(), "one turn takes both");
        assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
    };
    smol::block_on(or(scenario, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("the joined continuation did not settle after the crash");
    }));
}

/// What a restart with continuation off does to a turn that messages joined
/// and that had not taken them yet.
#[derive(Clone, Copy, PartialEq)]
enum Off {
    /// `MAKIMA_CONTINUE_ALL_AGENTS=0`
    Setting,
    /// The saved mode is gone, so the root falls back to read-only.
    ReadOnlyFallback,
}

/// What started the turn that messages joined.
#[derive(Clone, Copy, PartialEq)]
enum Joined {
    Report,
    User,
    FollowUp,
}

/// Runs a turn and starts a follow-up of a plugin after it.
async fn follow_up(actor: &AgentActorHandle) {
    let first = AgentInput::new(FINISHED.into(), Vec::new());
    let first = actor
        .submit(first, None, FINISHED.into(), Default::default())
        .unwrap();
    first.wait().await;
    actor.runtime_barrier().await.unwrap();
    actor.follow_up(FOLLOW_UP).unwrap();
}

#[test_case(Off::Setting, Joined::Report; "setting_turn_of_a_report")]
#[test_case(Off::Setting, Joined::User; "setting_turn_of_a_user")]
#[test_case(Off::Setting, Joined::FollowUp; "setting_follow_up_of_a_plugin")]
#[test_case(Off::ReadOnlyFallback, Joined::Report; "fallback_turn_of_a_report")]
#[test_case(Off::ReadOnlyFallback, Joined::User; "fallback_turn_of_a_user")]
#[test_case(Off::ReadOnlyFallback, Joined::FollowUp; "fallback_follow_up_of_a_plugin")]
fn a_restart_with_continuation_off_holds_the_messages_that_joined(off: Off, joined: Joined) {
    const FIRST: &str = "message that started the turn";
    const LAST: &str = "message behind the turn";
    let scenario = async {
        let directory = TempDir::new().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        let (mut session, journal, delivery) = seed();
        let parent = session.root_agent_id().unwrap();
        let (entered, running) = flume::unbounded();
        let hanging = MockBackend::STRICT.with_turn(move |mut history, context, input, _| {
            let entered = entered.clone();
            Box::pin(async move {
                let turn = context.turn_id.unwrap();
                let finished = input.message == FINISHED;
                let taken = vec![Message::user(input.message)];
                history.input_batch().await.append_turn_input(turn, taken);
                if finished {
                    return BackendResult::EnteredRun(TurnOutcome::completed(
                        context.agent_id,
                        turn,
                        TokenUsage::default(),
                        0,
                        DoneReason::EndTurn,
                    ));
                }
                entered.send(turn).unwrap();
                std::future::pending::<BackendResult>().await
            })
        });
        let manager = restore(&journal);
        let agent = manager
            .ensure_resident_with(parent, |_| async { Ok(resident_agent(hanging, None)) })
            .await
            .unwrap();
        let actor = agent.actor().unwrap();
        let say = |text: &str, when| {
            let options = TurnAdmissionOptions {
                when,
                provenance: TurnProvenance {
                    origin: TurnOrigin::User,
                    ..Default::default()
                },
                ..Default::default()
            };
            let input = AgentInput::new(text.into(), Vec::new());
            actor.submit(input, None, text.into(), options).unwrap()
        };
        match joined {
            Joined::Report => manager.deliver(parent, delivery).unwrap(),
            Joined::User => drop(say(FIRST, SubmitWhen::Join)),
            Joined::FollowUp => follow_up(&actor).await,
        }
        let turn = running.recv_async().await.unwrap();
        assert_eq!(say(JOINED, SubmitWhen::Join).turn_id(), turn);
        assert_eq!(say(REPORT, SubmitWhen::Join).turn_id(), turn);
        say(LAST, SubmitWhen::Queue);
        let session = publish(&journal, &mut session, &state).await;
        drop((actor, agent));
        crash(manager, &flume::unbounded().1, false).await;

        let journal = if off == Off::Setting {
            recover(&state, session, false).await.journal()
        } else {
            Arc::new(SessionJournal::from_session(&session).unwrap())
        };
        let manager = restore(&journal);
        if off == Off::ReadOnlyFallback {
            manager.suppress_root_continuations().unwrap();
        }
        let view = journal.snapshot().fold().unwrap();
        let scope = &view.scopes[&Some(parent)];
        assert!(scope.input_held);
        assert!(!scope.admitted.contains_key(&turn));
        assert!(
            scope
                .admitted
                .values()
                .all(|origin| scope.holds_input(origin))
        );

        let (seen, messages) = flume::unbounded();
        let resumed = MockBackend::STRICT.with_turn(move |_, context, input, _| {
            let seen = seen.clone();
            Box::pin(async move {
                let inbox = context.inbox.unwrap();
                inbox.take_initial_submission();
                let joined = inbox.drain_instructions().into_iter();
                for message in [input].into_iter().chain(joined).map(|input| input.message) {
                    seen.send(message).unwrap();
                }
                inbox.drain_completions();
                inbox.instructions_submitted();
                inbox.close();
                BackendResult::EnteredRun(TurnOutcome::completed(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    TokenUsage::default(),
                    0,
                    DoneReason::EndTurn,
                ))
            })
        });
        let agent = manager
            .ensure_resident_with(parent, |_| async { Ok(resident_agent(resumed, None)) })
            .await
            .unwrap();
        let actor = agent.actor().unwrap();
        let waiting: Vec<_> = actor
            .pending_submissions()
            .into_iter()
            .filter(|entry| !entry.already_displayed)
            .map(|entry| entry.text)
            .collect();
        assert_eq!(waiting, [JOINED, REPORT, LAST]);
        let release = actor
            .submit(
                AgentInput::new(FIRST.into(), Vec::new()),
                None,
                FIRST.into(),
                TurnAdmissionOptions {
                    provenance: TurnProvenance {
                        origin: TurnOrigin::User,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
        release.wait().await;
        let said: Vec<_> = messages
            .try_iter()
            .filter(|message| !message.is_empty())
            .collect();
        assert_eq!(said, [JOINED, REPORT, LAST, FIRST]);
        assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
    };
    smol::block_on(or(scenario, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("the held messages did not run");
    }));
}

async fn write_consumed_report(
    state: &StateDir,
    failure: Option<&'static str>,
) -> (StoredSession, AgentId, TurnId) {
    let (session, child, turn) = seed_recovery_failure(state).await;
    let parent = session.root_agent_id().unwrap();
    let journal = if failure.is_some() {
        recover(state, session.clone(), false).await.journal()
    } else {
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal
            .bind_writer(SessionWriter::open_session(state, &session).unwrap())
            .unwrap();
        journal
    };
    let manager = restore(&journal);
    if failure.is_none() {
        complete_child(&manager, child, turn).await;
    }
    let executions = Arc::new(AtomicUsize::new(0));
    let (progress, events) = flume::unbounded();
    let (actor, start) = activate(&manager, parent, &executions, &progress, failure).await;
    start.send(()).unwrap();
    wait_for_report(&journal, parent, &events).await;
    manager.wait_settled().await;
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    journal.flush().await.unwrap();
    drop(actor);
    crash(manager, &events, true).await;
    forget(state, session.id).unwrap();
    (session, child, turn)
}

async fn complete_child(manager: &AgentManagerHandle, child: AgentId, turn: TurnId) {
    let (start, wait) = flume::bounded(1);
    let agent = manager
        .ensure_resident_with(child, |_| async move {
            let backend = MockBackend::STRICT.with_turn(move |_, context, _, _| {
                Box::pin(async move {
                    assert_eq!(context.turn_id, Some(turn));
                    context.output.append_text(REPORT);
                    BackendResult::EnteredRun(TurnOutcome::completed(
                        child,
                        turn,
                        TokenUsage::default(),
                        0,
                        DoneReason::EndTurn,
                    ))
                })
            });
            let mut resident = resident_agent(backend, Some(wait));
            resident.initialize = Some(Box::new(|input| {
                Box::pin(async move {
                    input
                        .configure_parent_delivery(true)
                        .map_err(|error| ReactivationError::Initialization(error.to_string()))
                })
            }));
            Ok(resident)
        })
        .await
        .unwrap();
    let ticket = agent.actor().unwrap().turn_ticket(turn).unwrap();
    start.send(()).unwrap();
    assert!(matches!(ticket.wait().await, TurnOutcome::Completed { .. }));
}

async fn seed_recovery_failure(state: &StateDir) -> (StoredSession, AgentId, TurnId) {
    let (mut session, journal, delivery) = seed();
    let child = delivery.result.outcome.agent_id();
    let turn = TurnId::generate();
    let mut record = journal.agent(child).unwrap();
    record.lifecycle = StoredAgentLifecycle::Open;
    record.spec = Some(StoredAgentSpec {
        model: Default::default(),
        system: String::new(),
        replace_system: false,
        tools: Vec::new(),
        audience: "general_sub".into(),
        mcp: false,
        output_schema: None,
        name: None,
        silent: false,
        auto_deliver: true,
        inherit_provider: false,
        mode_ceiling: StoredModeCeiling {
            restrict_write_to: None,
            tools: None,
        },
        plugin: None,
        fork: None,
    });
    journal
        .commit(JournalCommit {
            agents: vec![record],
            changes: vec![JournalChange {
                agent: Some(child),
                generation: 0,
                change: StateChange::Admitted {
                    turn,
                    origin: StoredTurnOrigin::Internal,
                },
            }],
            ..Default::default()
        })
        .unwrap();
    let session = publish(&journal, &mut session, state).await;
    (session, child, turn)
}

async fn recover(
    state: &StateDir,
    session: StoredSession,
    continue_turns: bool,
) -> RecoveredSession {
    let writer = SessionWriter::open_session(state, &session).unwrap();
    RecoveryCandidate::prepare_with_continuation(session, continue_turns)
        .unwrap()
        .publish(
            &writer,
            CheckpointPublication::default(),
            Arc::new(|publication| {
                publication
                    .try_publish()
                    .then_some(())
                    .ok_or_else(|| Arc::from(PUBLICATION_REJECTED))
            }),
        )
        .await
        .unwrap()
}

async fn wait_for_report(
    journal: &SessionJournal,
    parent: AgentId,
    events: &flume::Receiver<Progress>,
) {
    let Progress::Turn(parent_turn) = events.recv_async().await.unwrap() else {
        panic!("{FAILURE_REPORT_MISSING}");
    };
    journal
        .wait_terminal_conversion(parent, parent_turn)
        .await
        .unwrap();
}

async fn restored_child_failure_scenario(resident: bool) {
    let directory = TempDir::new().unwrap();
    let state = &StateDir::from_path(directory.path().to_path_buf());
    let (mut session, child, turn) = seed_recovery_failure(state).await;
    let parent = session.root_agent_id().unwrap();
    let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
    let manager = restore(&journal);
    let executions = Arc::new(AtomicUsize::new(0));
    let (progress, events) = flume::unbounded();
    let activate_parent = async |manager: &AgentManagerHandle| {
        activate(
            manager,
            parent,
            &executions,
            &progress,
            Some(REACTIVATION_FAILURE),
        )
        .await
    };
    let actor = if resident {
        let (actor, start) = activate_parent(&manager).await;
        start.send(()).unwrap();
        manager.wait_settled().await;
        Some(actor)
    } else {
        None
    };
    let error = manager
        .ensure_resident_with(child, |_| async {
            Err(ReactivationError::ModelUnavailable {
                model: ModelId::parse(MODEL).unwrap(),
                reason: REACTIVATION_FAILURE.into(),
            })
        })
        .await;
    assert!(matches!(
        error,
        Err(ManagerError::Reactivation(
            ReactivationError::ModelUnavailable { .. }
        ))
    ));
    assert_eq!(
        manager
            .fail_restored_turns(child, REACTIVATION_FAILURE.into())
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        manager
            .fail_restored_turns(child, REACTIVATION_FAILURE.into())
            .await
            .unwrap(),
        0
    );
    let actor = if let Some(actor) = actor {
        actor
    } else {
        assert_eq!(manager.active_child_count(parent), 1);
        let (actor, start) = activate_parent(&manager).await;
        start.send(()).unwrap();
        actor
    };
    wait_for_report(&journal, parent, &events).await;
    let ticket = manager
        .retained_turn_ticket(&manager.reference(child), turn)
        .unwrap();
    let delivery = Arc::new(ChildDelivery {
        label: None,
        result: ticket.peek_result().unwrap(),
    });
    manager.deliver(parent, Arc::clone(&delivery)).unwrap();
    manager.wait_settled().await;
    assert_eq!(manager.active_child_count(parent), 0);
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    let saved = publish(&journal, &mut session, state).await;
    let view = saved.latest_state().unwrap();
    assert!(view.scopes[&Some(child)].admitted.is_empty());
    assert_eq!(
        view.scopes[&Some(parent)].deliveries[&(child, turn)],
        StoredDeliveryOp::Consumed
    );
    assert_eq!(report_count(&saved, child, turn), 1);
    drop(actor);
    crash(manager, &events, true).await;
}

fn inbox_delivery(child: AgentId, text: String) -> ChildDelivery {
    ChildDelivery {
        label: None,
        result: TurnResult {
            outcome: TurnOutcome::completed(
                child,
                TurnId::generate(),
                TokenUsage::default(),
                0,
                DoneReason::EndTurn,
            ),
            text,
            output: Vec::new(),
            provenance: TurnProvenance::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        },
    }
}

#[test_case(false; "count_limit")]
#[test_case(true; "byte_limit")]
fn disabled_continuation_does_not_overflow_parent_inbox(byte_limit: bool) {
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let state = &StateDir::from_path(directory.path().to_path_buf());
        let (mut session, child, turn) = seed_recovery_failure(state).await;
        let id = session.id;
        let parent = session.root_agent_id().unwrap();
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        let manager = restore(&journal);
        let target_bytes = MAX_DELIVERY_PREVIEW_BYTES / 2;
        let count = if byte_limit {
            MAX_PENDING_PREVIEW_BYTES / target_bytes
        } else {
            MAX_PENDING_DELIVERIES
        };
        for _ in 0..count {
            let mut delivery = inbox_delivery(child, String::new());
            delivery.result.text = if byte_limit {
                let overhead = delivery.input().preamble[0]
                    .first_text_content()
                    .unwrap()
                    .len();
                "x".repeat(target_bytes - overhead)
            } else {
                REPORT.into()
            };
            manager.deliver(parent, Arc::new(delivery)).unwrap();
        }
        let session = publish(&journal, &mut session, state).await;
        let view = session.latest_state().unwrap();
        let original_inbox = &view.scopes[&Some(parent)].deliveries;
        assert_eq!(original_inbox.len(), count);
        if byte_limit {
            let bytes: usize = original_inbox
                .values()
                .map(|op| {
                    let StoredDeliveryOp::Queued(delivery) = op else {
                        panic!("{QUEUED_RECORD_MISSING}");
                    };
                    delivery.preview_bytes.unwrap()
                })
                .sum();
            assert_eq!(bytes, MAX_PENDING_PREVIEW_BYTES);
        }
        drop(manager);
        drop(journal);
        let recovered = recover(state, session, false).await;
        let saved = StoredSession::load(id, state).unwrap();
        let view = saved.latest_state().unwrap();
        assert_eq!(&view.scopes[&Some(parent)].deliveries, original_inbox);
        let scope = &view.scopes[&Some(child)];
        assert!(!scope.admitted.contains_key(&turn));
        assert!(scope.results.iter().any(|(id, result)| {
            *id == turn
                && matches!(&result.outcome.status, StoredTurnStatus::Failed { failure }
                if failure.diagnostic == CONTINUATION_DISABLED)
        }));
        drop(recovered);
        forget(state, id).unwrap();
    });
}

#[test_case(true; "resident")]
#[test_case(false; "dormant")]
fn restored_child_failure_does_not_overflow_parent_inbox(resident: bool) {
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        let (session, child, turn) = seed_recovery_failure(&state).await;
        let parent = session.root_agent_id().unwrap();
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        let manager = restore(&journal);
        let (progress, events) = flume::unbounded();
        let executions = Arc::new(AtomicUsize::new(0));
        let parked = if resident {
            Some(activate(&manager, parent, &executions, &progress, None).await)
        } else {
            None
        };
        for _ in 0..MAX_PENDING_DELIVERIES {
            manager
                .deliver(parent, Arc::new(inbox_delivery(child, REPORT.into())))
                .unwrap();
        }
        assert_eq!(
            manager
                .fail_restored_turns(child, REACTIVATION_FAILURE.into())
                .await
                .unwrap(),
            1
        );
        let view = journal
            .capture_checkpoint()
            .await
            .unwrap()
            .snapshot()
            .fold()
            .unwrap();
        let inbox = &view.scopes[&Some(parent)].deliveries;
        assert_eq!(inbox.len(), MAX_PENDING_DELIVERIES);
        assert!(!inbox.contains_key(&(child, turn)));
        let scope = &view.scopes[&Some(child)];
        assert!(!scope.admitted.contains_key(&turn));
        let ticket = manager
            .retained_turn_ticket(&manager.reference(child), turn)
            .unwrap();
        let TurnOutcome::Failed { failure, .. } = ticket.peek_result().unwrap().outcome else {
            panic!("expected restored child failure");
        };
        assert_eq!(failure.diagnostic, REACTIVATION_FAILURE);
        if let Some((actor, _start)) = parked {
            assert_eq!(
                actor.inner.state.lock().unwrap().deliveries.len(),
                MAX_PENDING_DELIVERIES
            );
        }
        crash(manager, &events, resident).await;
    });
}
