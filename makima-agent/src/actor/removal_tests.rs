//! Removing queued messages whose turns the actor has prepared, as every real
//! backend makes it do.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use makima_domain::{LockExt, ModelId};
use makima_providers::Message;
use makima_storage::session_state::StateChange;
use test_case::test_case;

use super::{
    Gate, QueuedTool, ScriptedBackend, compact_scope, input, journaled_root, policy, spawn,
    test_image, until,
};
use crate::actor::{
    ActorBackend, ActorCheckpoint, ActorError, ActorEvent, AgentActorHandle, BackendResult,
    ConfigChange, DeliveryStatus, EffectiveAgentConfig, PendingQueueEntry, PendingSubmission,
    SubmitWhen, ToolMailbox, TurnAdmissionOptions, TurnOrigin, TurnProvenance, TurnTicket,
};
use crate::agent::TurnAdmissionSnapshot;
use crate::journal::SessionJournal;
use crate::modes::ModeRegistry;
use crate::session::writer::StoredSession;
use crate::test_util::{GateCall, HANG_GUARD, gated_writer};
use crate::tools::{RegisteredTool, ToolSource};
use crate::{
    AgentInput, AgentManagerHandle, AgentMode, CancelToken, ModeDef, TurnCancellationReason,
    TurnId, TurnOutcome,
};

const RUNNING: &str = "running";
const REMOVED: &str = "removed";
const NEXT: &str = "next";
const LAST: &str = "last";
const PREAMBLE: &str = "own preamble";
const SHELL_OUTPUT: &str = "I ran: $ ls";
const PLAN_FILE: &str = "plan.md";
const COMPACT_RUN: u64 = 1;
const CORRELATION: &str = "message";
const PLUGIN: &str = "goal";

/// Counts how often the actor prepares a turn.
fn preparing(backend: ScriptedBackend) -> (ScriptedBackend, Arc<AtomicUsize>) {
    let prepared = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&prepared);
    let preparation = move |_: &AgentInput, _: Option<&_>| {
        count.fetch_add(1, Ordering::SeqCst);
        TurnAdmissionSnapshot {
            mode_def: None,
            prompt_inputs: None,
            bindings: Arc::default(),
        }
    };
    let backend = ScriptedBackend {
        preparation: Some(Arc::new(preparation)),
        takes_input: true,
        ..backend
    };
    (backend, prepared)
}

fn plan_mode() -> (AgentMode, ModeDef) {
    let mode = AgentMode::Plan(PLAN_FILE.into());
    let mode_def = ModeRegistry::builtin().current(&mode);
    (mode, mode_def)
}

async fn switch_to_plan(actor: &AgentActorHandle) {
    let (mode, mode_def) = plan_mode();
    actor
        .reserve_prepared_operation(None)
        .unwrap()
        .commit_when_ready(Some(ConfigChange::Mode {
            mode,
            mode_def: Some(mode_def),
        }))
        .await
        .unwrap();
}

fn try_submit(
    actor: &AgentActorHandle,
    input: AgentInput,
    origin: TurnOrigin,
    when: SubmitWhen,
) -> Result<TurnTicket, ActorError> {
    actor.submit(
        input,
        None,
        CORRELATION.into(),
        TurnAdmissionOptions {
            when,
            provenance: TurnProvenance {
                origin,
                ..Default::default()
            },
            ..Default::default()
        },
    )
}

fn submit_input(actor: &AgentActorHandle, input: AgentInput) -> TurnTicket {
    try_submit(actor, input, TurnOrigin::User, SubmitWhen::Join).unwrap()
}

fn submit(actor: &AgentActorHandle, text: &str) -> TurnTicket {
    submit_input(actor, input(text))
}

fn submit_from_parent(actor: &AgentActorHandle, text: &str) -> TurnTicket {
    try_submit(actor, input(text), TurnOrigin::Plugin, SubmitWhen::Join).unwrap()
}

/// A turn enters the queue once it is prepared.
async fn until_prepared(actor: &AgentActorHandle, ticket: &TurnTicket) {
    until(|| actor.inner.queue.contains_turn(ticket.turn_id())).await;
}

async fn submit_prepared(actor: &AgentActorHandle, text: &str) -> TurnTicket {
    let ticket = submit(actor, text);
    until_prepared(actor, &ticket).await;
    ticket
}

fn queued(actor: &AgentActorHandle) -> Vec<PendingSubmission> {
    actor
        .pending_queue()
        .into_iter()
        .filter_map(|entry| match entry {
            PendingQueueEntry::Message(message) => Some(message),
            PendingQueueEntry::Compact { .. } => None,
        })
        .collect()
}

fn queued_texts(actor: &AgentActorHandle) -> Vec<String> {
    queued(actor).into_iter().map(|entry| entry.text).collect()
}

fn remove(actor: &AgentActorHandle, text: &str) -> Option<PendingSubmission> {
    let entry = queued(actor).into_iter().find(|entry| entry.text == text);
    actor.remove_submission(entry.expect("the message is queued").id)
}

fn history_texts(actor: &AgentActorHandle) -> Vec<String> {
    actor
        .inner
        .history
        .load()
        .messages
        .iter()
        .filter_map(Message::first_text_content)
        .map(str::to_owned)
        .collect()
}

fn ran(backend: &super::ScriptedState) -> Vec<String> {
    let runs = backend.runs.lock().unwrap();
    runs.iter().map(|(_, text)| text.clone()).collect()
}

/// Whether {turn} had started, for each time it ended.
fn ends(events: &flume::Receiver<ActorEvent>, turn: TurnId) -> Vec<bool> {
    events
        .drain()
        .filter_map(|event| match event {
            ActorEvent::End { result, started } if result.outcome.turn_id() == turn => {
                Some(started)
            }
            _ => None,
        })
        .collect()
}

/// The turn the next idle event names.
async fn next_idle(events: &flume::Receiver<ActorEvent>) -> Option<TurnId> {
    loop {
        if let ActorEvent::Idle { settled, .. } = events.recv_async().await.unwrap() {
            break settled.and_then(|settled| settled.turn_id());
        }
    }
}

fn waiting_outputs(actor: &AgentActorHandle) -> Vec<String> {
    let state = actor.inner.state.lock().unwrap();
    let texts = state.preambles.iter().map(|(_, text)| text.clone());
    texts.collect()
}

fn cancelled_by_user(outcome: &TurnOutcome) -> bool {
    matches!(
        outcome,
        TurnOutcome::Cancelled {
            reason: TurnCancellationReason::User,
            ..
        }
    )
}

#[test_case(false; "behind_a_turn_in_another_mode")]
#[test_case(true; "behind_a_compaction")]
fn a_prepared_message_can_be_removed(compacting: bool) {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend {
            compact_gate: Some(Arc::clone(&gate)),
            ..ScriptedBackend::gated(Arc::clone(&gate))
        });
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        let events = actor.subscribe_events();
        if compacting {
            actor.push_compact(COMPACT_RUN, None).unwrap();
            until(|| state.compacts.load(Ordering::SeqCst) == 1).await;
        } else {
            submit(&actor, RUNNING);
            until(|| state.entered.load(Ordering::SeqCst) == 1).await;
            switch_to_plan(&actor).await;
        }
        let config = actor.config_snapshot().unwrap();
        let removed = submit_prepared(&actor, REMOVED).await;

        let entry = remove(&actor, REMOVED).unwrap();
        assert_eq!(entry.text, REMOVED);
        assert!(actor.remove_submission(entry.id).is_none());
        assert!(queued(&actor).is_empty());
        assert!(cancelled_by_user(&removed.wait().await));
        let kept = actor.config_snapshot().unwrap();
        assert_eq!(kept.generation, config.generation);
        assert_eq!(kept.config.mode, config.config.mode);
        {
            let state = actor.inner.state.lock().unwrap();
            assert!(!state.turn_work.contains_key(&removed.turn_id()));
            assert!(!state.instructions.contains_key(&removed.turn_id()));
        }
        let scope = compact_scope(&journal, actor.agent_id());
        assert!(!scope.admitted.contains_key(&removed.turn_id()));
        assert!(!scope.turn_inputs.contains_key(&removed.turn_id()));

        let next = submit(&actor, NEXT);
        gate.open();
        assert!(matches!(next.wait().await, TurnOutcome::Completed { .. }));
        assert!(!ran(&state).contains(&REMOVED.to_owned()));
        assert!(!history_texts(&actor).contains(&REMOVED.to_owned()));
        assert_eq!(ends(&events, removed.turn_id()), [false]);
        actor.shutdown();
    });
}

/// The turn is prepared once: nothing in its preparation comes from the
/// message, so the next one takes it over.
#[test_case(false; "prepared")]
#[test_case(true; "still_preparing")]
fn the_next_joined_message_takes_over_the_preparation(still_preparing: bool) {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, prepared) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let count = backend.preparation.clone().unwrap();
        let (entered_tx, entered) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let backend = ScriptedBackend {
            preparation: Some(Arc::new(move |input, config| {
                entered_tx.send(()).unwrap();
                released.recv().unwrap();
                count(input, config)
            })),
            ..backend
        };
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        release.send(()).unwrap();
        submit(&actor, RUNNING);
        entered.recv_async().await.unwrap();
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        switch_to_plan(&actor).await;

        let removed = submit(&actor, REMOVED);
        entered.recv_async().await.unwrap();
        let next = submit_input(
            &actor,
            AgentInput {
                images: vec![test_image()],
                preamble: vec![Message::user(PREAMBLE.into())],
                ..input(NEXT)
            },
        );
        submit(&actor, LAST);
        assert_eq!(removed.turn_id(), next.turn_id());
        if !still_preparing {
            release.send(()).unwrap();
            until_prepared(&actor, &next).await;
        }
        assert!(remove(&actor, REMOVED).is_some());
        if still_preparing {
            release.send(()).unwrap();
            until_prepared(&actor, &next).await;
        }

        assert_eq!(queued_texts(&actor), [NEXT, LAST]);
        assert_eq!(queued(&actor)[0].images, [test_image()]);
        assert!(next.peek().is_none());
        let scope = compact_scope(&journal, actor.agent_id());
        let saved: AgentInput =
            serde_json::from_value(scope.turn_inputs[&next.turn_id()].clone()).unwrap();
        assert_eq!(saved.message, NEXT);
        assert_eq!(saved.images, [test_image()]);
        assert_eq!(scope.joined_inputs[&next.turn_id()].len(), 1);

        gate.open();
        assert!(matches!(next.wait().await, TurnOutcome::Completed { .. }));
        assert_eq!(ran(&state), [RUNNING, NEXT]);
        assert_eq!(history_texts(&actor), [RUNNING, PREAMBLE, NEXT, LAST]);
        assert_eq!(prepared.load(Ordering::SeqCst), 2);
        let (_, prompt, _) = state.admissions.lock().unwrap().pop().unwrap();
        assert_eq!(prompt, plan_mode().1.system_prompt);
        actor.shutdown();
    });
}

#[test]
fn removing_every_joined_message_frees_the_prepared_turn() {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (actor, task) = spawn(backend);
        let running = submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        actor.push_compact(COMPACT_RUN, None).unwrap();
        actor.record_preamble(SHELL_OUTPUT.into()).unwrap();
        let removed = submit_prepared(&actor, REMOVED).await;
        assert_eq!(submit(&actor, NEXT).turn_id(), removed.turn_id());

        assert!(remove(&actor, REMOVED).is_some());
        assert!(removed.peek().is_none());
        assert!(remove(&actor, NEXT).is_some());
        assert!(cancelled_by_user(&removed.wait().await));
        assert_eq!(waiting_outputs(&actor), [SHELL_OUTPUT]);
        gate.open();
        running.wait().await;
        assert!(actor.runtime_barrier().await.unwrap().is_quiescent());
        assert_eq!(ran(&state), [RUNNING]);
        actor.close();
        task.await;
    });
}

/// Stops the runner by hand on both sides of the step that takes the turn.
#[test_case(true; "removal_wins")]
#[test_case(false; "start_wins")]
fn a_turn_is_either_removed_or_started(removal_first: bool) {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (_manager, actor, _) = journaled_root(backend).await;
        let events = actor.subscribe_events();
        let running = submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        switch_to_plan(&actor).await;
        let raced = submit_prepared(&actor, REMOVED).await;
        let (reached, release) = actor.checkpoints().pause(if removal_first {
            ActorCheckpoint::AfterWorkExecution
        } else {
            ActorCheckpoint::AfterPop
        });
        gate.open();
        reached.recv_async().await.unwrap();
        assert!(matches!(
            running.wait().await,
            TurnOutcome::Completed { .. }
        ));

        assert_eq!(remove(&actor, REMOVED).is_some(), removal_first);
        release.send(()).unwrap();
        let outcome = raced.wait().await;
        assert!(actor.runtime_barrier().await.unwrap().is_quiescent());
        if removal_first {
            assert!(cancelled_by_user(&outcome));
            assert_eq!(ran(&state), [RUNNING]);
        } else {
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            assert_eq!(ran(&state), [RUNNING, REMOVED]);
        }
        assert_eq!(ends(&events, raced.turn_id()), [!removal_first]);
        actor.shutdown();
    });
}

#[test]
fn a_message_held_after_a_failure_can_be_removed() {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend {
            hold_input: true,
            outcomes: vec![BackendResult::SetupFailed(None)].into(),
            ..ScriptedBackend::gated(Arc::clone(&gate))
        });
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        let events = actor.subscribe_events();
        let failed = submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        switch_to_plan(&actor).await;
        let held = submit_prepared(&actor, REMOVED).await;
        gate.open();
        assert!(matches!(failed.wait().await, TurnOutcome::Failed { .. }));
        assert!(actor.input_held());

        assert!(remove(&actor, REMOVED).is_some());
        assert!(cancelled_by_user(&held.wait().await));
        until(|| !actor.input_held()).await;
        assert!(!compact_scope(&journal, actor.agent_id()).input_held);
        assert_eq!(next_idle(&events).await, Some(failed.turn_id()));
        assert_eq!(ran(&state), [RUNNING]);
        actor.shutdown();
    });
}

/// The user has to see that a turn could not start, also when a failed run
/// still waits to be named.
#[test]
fn idle_names_a_turn_that_could_not_start_before_older_work() {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend {
            hold_input: true,
            outcomes: vec![BackendResult::SetupFailed(None)].into(),
            ..ScriptedBackend::gated(Arc::clone(&gate))
        });
        let prepare = backend.preparation.clone().unwrap();
        let backend = ScriptedBackend {
            preparation: Some(Arc::new(move |input, config| {
                assert_ne!(input.message, NEXT);
                prepare(input, config)
            })),
            ..backend
        };
        let state = Arc::clone(&backend.state);
        let (_manager, actor, _) = journaled_root(backend).await;
        let events = actor.subscribe_events();
        let failed = submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        switch_to_plan(&actor).await;
        submit_prepared(&actor, REMOVED).await;
        gate.open();
        failed.wait().await;
        let unstarted = submit_from_parent(&actor, NEXT);
        assert!(matches!(unstarted.wait().await, TurnOutcome::Failed { .. }));

        assert!(remove(&actor, REMOVED).is_some());
        assert_eq!(next_idle(&events).await, Some(unstarted.turn_id()));
        actor.shutdown();
    });
}

/// `!` output waits for the user's next message. Removing the message that
/// took it lets it wait again.
#[test_case(false; "alone")]
#[test_case(true; "with_a_joined_message")]
fn shell_output_outlives_the_removed_message(joined: bool) {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        actor.record_preamble(SHELL_OUTPUT.into()).unwrap();
        submit_prepared(&actor, REMOVED).await;
        let waiting = || compact_scope(&journal, actor.agent_id()).preambles.len();
        assert_eq!(waiting(), 0);
        let mut expected = vec![RUNNING];
        if joined {
            submit(&actor, NEXT);
            expected.push(NEXT);
        }
        assert!(remove(&actor, REMOVED).is_some());
        assert_eq!(waiting(), 1);
        let last = submit(&actor, LAST);
        assert_eq!(waiting(), 0);
        gate.open();
        last.wait().await;
        expected.extend([SHELL_OUTPUT, LAST]);
        assert_eq!(history_texts(&actor), expected);
        actor.shutdown();
    });
}

/// `/goal` goes on only after the turn that is still the latest work.
#[test_case(true; "removed")]
#[test_case(false; "cancelled")]
fn a_turn_that_never_ran_is_not_the_latest_work(removal: bool) {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend {
            compact_gate: Some(Arc::clone(&gate)),
            ..ScriptedBackend::new()
        });
        let state = Arc::clone(&backend.state);
        let (_manager, actor, _) = journaled_root(backend).await;
        let ran = submit(&actor, RUNNING);
        ran.wait().await;
        actor.push_compact(COMPACT_RUN, None).unwrap();
        until(|| state.compacts.load(Ordering::SeqCst) == 1).await;
        let waiting = submit_prepared(&actor, REMOVED).await;
        if removal {
            assert!(remove(&actor, REMOVED).is_some());
        } else {
            actor.cancel_turn(waiting.turn_id()).unwrap();
        }
        assert!(cancelled_by_user(&waiting.wait().await));
        gate.open();
        until(|| !actor.has_pending_work()).await;

        let latest = actor.snapshot().latest.unwrap();
        assert_eq!(latest.turn_id(), ran.turn_id());
        let after = SubmitWhen::After {
            turn: ran.turn_id(),
            tool_fence: None,
        };
        let next = try_submit(&actor, input(NEXT), TurnOrigin::Plugin, after).unwrap();
        assert!(matches!(next.wait().await, TurnOutcome::Completed { .. }));
        actor.shutdown();
    });
}

/// Every idle event names work that settled since the last one.
#[test_case(true; "removed")]
#[test_case(false; "cancelled")]
fn idle_names_a_waiting_turn_when_nothing_else_settled(removal: bool) {
    smol::block_on(async {
        let (backend, _) = preparing(ScriptedBackend::new());
        let prepare = backend.preparation.clone().unwrap();
        let (release, released) = flume::unbounded();
        let backend = ScriptedBackend {
            preparation: Some(Arc::new(move |input, config| {
                released.recv().unwrap();
                prepare(input, config)
            })),
            ..backend
        };
        let (_manager, actor, _) = journaled_root(backend).await;
        let events = actor.subscribe_events();
        release.send(()).unwrap();
        let ran = submit(&actor, RUNNING);
        assert_eq!(next_idle(&events).await, Some(ran.turn_id()));

        let waiting = submit(&actor, REMOVED);
        if removal {
            assert!(remove(&actor, REMOVED).is_some());
        } else {
            actor.cancel_turn(waiting.turn_id()).unwrap();
        }
        release.send(()).unwrap();
        assert_eq!(next_idle(&events).await, Some(waiting.turn_id()));

        switch_to_plan(&actor).await;
        assert_eq!(next_idle(&events).await, None);
        actor.shutdown();
    });
}

fn cancel_turn(actor: &AgentActorHandle, turn: TurnId, reason: TurnCancellationReason) {
    let mut state = actor.inner.state.lock_unpoisoned();
    let cut = actor.capture_turn_cancel(&mut state, turn, reason).unwrap();
    drop(state);
    actor.settle_turn_cancel(cut, reason);
}

/// How often the end of a turn was saved.
fn saved_ends(journal: &SessionJournal) -> usize {
    let changes = &journal.snapshot().state;
    let ends = changes
        .iter()
        .filter(|record| matches!(record.change, StateChange::Turn { .. }));
    ends.count()
}

async fn child_that_reports(
    backend: ScriptedBackend,
) -> (AgentManagerHandle, AgentActorHandle, AgentActorHandle) {
    let (manager, parent, _) = journaled_root(ScriptedBackend::new()).await;
    let child = manager
        .spawn_child_trusted_with_config(
            &manager.root().unwrap(),
            EffectiveAgentConfig::new(policy(false), AgentMode::Build),
            Default::default(),
            Vec::new(),
            None,
            |_| Ok::<_, String>(Box::new(backend) as Box<dyn ActorBackend>),
        )
        .await
        .unwrap()
        .actor()
        .unwrap();
    child.configure_parent_delivery(true).unwrap();
    (manager, parent, child)
}

/// A crash must not bring back a turn that the user cancelled and that still winds
/// down, however often. Some cases are left as they were. A turn that has not taken
/// its input would lose it, a parent has to hear of the end of its task, and what
/// was not the user's wish can go on after a restart.
#[test_case(|actor, _| { actor.cancel_local(0); }, true, false, true; "esc")]
#[test_case(|actor, turn| cancel_turn(actor, turn, TurnCancellationReason::User), true, false, true; "the_turn")]
#[test_case(|actor, turn| cancel_turn(actor, turn, TurnCancellationReason::Shutdown), true, false, false; "the_turn_by_a_shutdown")]
#[test_case(|actor, _| actor.cancel_existing(), true, false, true; "all_work")]
#[test_case(|actor, _| actor.cancel_correlation(CORRELATION, TurnCancellationReason::User), true, false, true; "a_correlation")]
#[test_case(|actor, _| actor.cancel_correlation(CORRELATION, TurnCancellationReason::Shutdown), true, false, false; "a_correlation_by_a_shutdown")]
#[test_case(|actor, _| { actor.cancel_local(0); }, false, false, false; "before_its_input")]
#[test_case(|actor, _| { actor.cancel_local(0); }, true, true, false; "of_a_subagent")]
fn a_cancel_is_saved_while_the_turn_winds_down(
    cancel: fn(&AgentActorHandle, TurnId),
    takes_input: bool,
    child: bool,
    saved: bool,
) {
    smol::block_on(async {
        let gate = Gate::new();
        let backend = ScriptedBackend {
            takes_input,
            ..ScriptedBackend::gated(Arc::clone(&gate))
        };
        let state = Arc::clone(&backend.state);
        let (manager, actor) = if child {
            let (manager, _, child) = child_that_reports(backend).await;
            (manager, child)
        } else {
            let (manager, root, _) = journaled_root(backend).await;
            (manager, root)
        };
        let directory = tempfile::tempdir().unwrap();
        let session = StoredSession::new(ModelId::new("test", "test"), "/");
        let (writer, _) = gated_writer(directory.path(), &session, |_| Ok(()));
        let journal = manager.journal();
        journal.bind_writer(writer).unwrap();
        let turn = submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;

        cancel(&actor, turn.turn_id());
        cancel(&actor, turn.turn_id());

        let scope = compact_scope(&journal, actor.agent_id());
        assert_eq!(!scope.admitted.contains_key(&turn.turn_id()), saved);
        assert_eq!(saved_ends(&journal), usize::from(saved));
        gate.open();
        assert!(matches!(turn.wait().await, TurnOutcome::Cancelled { .. }));
        let scope = compact_scope(&journal, actor.agent_id());
        let ends: Vec<_> = scope.results.iter().map(|(turn, _)| *turn).collect();
        assert_eq!(ends, [turn.turn_id()]);
        manager.shutdown(HANG_GUARD).await;
    });
}

/// The turns the parent got a report about.
fn reports(events: &flume::Receiver<ActorEvent>) -> Vec<TurnId> {
    events
        .drain()
        .filter_map(|event| match event {
            ActorEvent::Delivery(event) if event.status == DeliveryStatus::Accepted => {
                Some(event.delivery.result.outcome.turn_id())
            }
            _ => None,
        })
        .collect()
}

#[test_case(&[TurnOrigin::User], false; "of_the_user")]
#[test_case(&[TurnOrigin::Plugin], true; "of_the_parent")]
#[test_case(&[TurnOrigin::User, TurnOrigin::Plugin], true; "of_the_parent_that_joined_one_of_the_user")]
fn a_parent_hears_of_a_removed_message(origins: &[TurnOrigin], reported: bool) {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (_manager, parent, child) = child_that_reports(backend).await;
        let events = parent.subscribe_events();
        let task = submit_from_parent(&child, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        switch_to_plan(&child).await;
        let tickets: Vec<_> = origins
            .iter()
            .map(|origin| {
                try_submit(&child, input(REMOVED), origin.clone(), SubmitWhen::Join).unwrap()
            })
            .collect();
        for entry in queued(&child) {
            assert!(child.remove_submission(entry.id).is_some());
        }
        let removed = tickets[0].turn_id();
        for ticket in &tickets {
            assert_eq!(ticket.turn_id(), removed);
            assert!(cancelled_by_user(&ticket.wait().await));
        }

        let (reports_so_far, latest) = if reported {
            (vec![removed], removed)
        } else {
            (Vec::new(), task.turn_id())
        };
        assert_eq!(reports(&events), reports_so_far);
        assert_eq!(child.latest_ticket().unwrap().turn_id(), latest);
        gate.open();
        task.wait().await;
        assert_eq!(reports(&events), [task.turn_id()]);
        child.shutdown();
        parent.shutdown();
    });
}

#[test]
fn the_parents_cancelled_message_stays_the_latest_after_a_deletion() {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (_manager, parent, child) = child_that_reports(backend).await;
        submit_from_parent(&child, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        switch_to_plan(&child).await;
        let cancelled = submit_from_parent(&child, NEXT);
        child.cancel_turn(cancelled.turn_id()).unwrap();
        cancelled.wait().await;
        for message in [REMOVED, LAST] {
            submit(&child, message);
            assert!(remove(&child, message).is_some());
            let latest = child.latest_ticket().unwrap();
            assert_eq!(latest.turn_id(), cancelled.turn_id());
        }
        child.shutdown();
        parent.shutdown();
    });
}

#[test]
fn esc_reports_the_running_task_and_not_what_the_user_had_queued() {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (_manager, parent, child) = child_that_reports(backend).await;
        let events = parent.subscribe_events();
        let task = submit_from_parent(&child, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        switch_to_plan(&child).await;
        let waiting = submit_prepared(&child, REMOVED).await;
        child.cancel_local(0);
        assert!(cancelled_by_user(&waiting.wait().await));
        gate.open();
        assert!(cancelled_by_user(&task.wait().await));
        assert_eq!(reports(&events), [task.turn_id()]);
        assert_eq!(child.latest_ticket().unwrap().turn_id(), task.turn_id());
        child.shutdown();
        parent.shutdown();
    });
}

#[test_case([REMOVED, NEXT]; "older_message_first")]
#[test_case([NEXT, REMOVED]; "newer_message_first")]
fn returned_shell_output_keeps_its_order(removals: [&str; 2]) {
    const OUTPUTS: [&str; 3] = ["first output", "second output", "third output"];
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        for (output, message) in OUTPUTS.into_iter().zip([REMOVED, NEXT]) {
            actor.record_preamble(output.into()).unwrap();
            try_submit(&actor, input(message), TurnOrigin::User, SubmitWhen::Queue).unwrap();
        }
        actor.record_preamble(OUTPUTS[2].into()).unwrap();
        for message in removals {
            assert!(remove(&actor, message).is_some());
        }
        assert_eq!(waiting_outputs(&actor), OUTPUTS);
        let saved = compact_scope(&journal, actor.agent_id()).preambles;
        let saved: Vec<_> = saved.into_iter().map(|(_, text)| text).collect();
        assert_eq!(saved, OUTPUTS);
        actor.shutdown();
    });
}

/// A crash keeps or loses a record as a whole. Split over two, the output
/// could wait for the next message and still be part of the removed one.
#[test_case(false; "alone")]
#[test_case(true; "with_a_joined_message")]
fn one_record_returns_shell_output_and_takes_the_message_away(joined: bool) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let session = StoredSession::new(ModelId::new("test", "test"), "/");
        let (payloads_tx, payloads) = flume::unbounded();
        let (writer, _) = gated_writer(directory.path(), &session, move |call| {
            if let GateCall::Append(records) = call {
                for record in records {
                    payloads_tx.send(record.payload.clone()).unwrap();
                }
            }
            Ok(())
        });
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        journal.bind_writer(writer).unwrap();
        submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        actor.record_preamble(SHELL_OUTPUT.into()).unwrap();
        let removed = submit_prepared(&actor, REMOVED).await;
        if joined {
            submit(&actor, NEXT);
        }
        journal.flush().await.unwrap();
        payloads.drain();
        assert!(remove(&actor, REMOVED).is_some());
        journal.flush().await.unwrap();

        let turn = removed.turn_id().to_string();
        let written: Vec<_> = payloads
            .drain()
            .filter(|payload| payload.contains(SHELL_OUTPUT) || payload.contains(&turn))
            .collect();
        let [record] = &written[..] else {
            panic!("the removal must write one record: {written:?}");
        };
        assert!(record.contains(SHELL_OUTPUT) && record.contains(&turn));
        let scope = compact_scope(&journal, actor.agent_id());
        assert_eq!(scope.turn_inputs.contains_key(&removed.turn_id()), joined);
        assert_eq!(scope.preambles.len(), 1);
        actor.shutdown();
    });
}

#[test_case(false; "alone")]
#[test_case(true; "with_a_joined_message")]
fn a_removal_the_journal_refuses_changes_nothing(joined: bool) {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        actor.record_preamble(SHELL_OUTPUT.into()).unwrap();
        let waiting = submit_prepared(&actor, REMOVED).await;
        if joined {
            submit(&actor, NEXT);
        }
        let messages = queued_texts(&actor);
        let agent = actor.agent_id();
        let reservation = journal.incarnation(agent).reservation;
        journal.set_incarnation(agent, reservation.wrapping_add(1));
        assert!(remove(&actor, REMOVED).is_none());
        journal.set_incarnation(agent, reservation);

        assert_eq!(queued_texts(&actor), messages);
        assert!(waiting_outputs(&actor).is_empty());
        gate.open();
        assert!(matches!(
            waiting.wait().await,
            TurnOutcome::Completed { .. }
        ));
        let mut expected = vec![RUNNING, SHELL_OUTPUT];
        expected.extend(messages.iter().map(String::as_str));
        assert_eq!(history_texts(&actor), expected);
        actor.shutdown();
    });
}

#[test]
fn a_removed_message_takes_its_admission_error_away() {
    const ADMISSION_ERROR: &str = "admission was not journaled";
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let session = StoredSession::new(ModelId::new("test", "test"), "/");
        let (writer, _) = gated_writer(directory.path(), &session, |_| Ok(()));
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (_manager, actor, journal) = journaled_root(backend).await;
        journal.bind_writer(writer).unwrap();
        submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        switch_to_plan(&actor).await;
        let removed = submit(&actor, REMOVED);
        journal.set_admission_error(actor.agent_id(), removed.turn_id(), ADMISSION_ERROR.into());
        assert!(remove(&actor, REMOVED).is_some());
        removed.wait().await;
        assert_eq!(journal.persistence_error(), None);
        actor.shutdown();
    });
}

#[test]
fn a_removed_message_frees_its_place_in_the_queue() {
    smol::block_on(async {
        let gate = Gate::new();
        let (backend, _) = preparing(ScriptedBackend::gated(Arc::clone(&gate)));
        let state = Arc::clone(&backend.state);
        let (_manager, actor, _) = journaled_root(backend).await;
        submit(&actor, RUNNING);
        until(|| state.entered.load(Ordering::SeqCst) == 1).await;
        switch_to_plan(&actor).await;
        submit(&actor, REMOVED);
        let join = || try_submit(&actor, input(NEXT), TurnOrigin::User, SubmitWhen::Join);
        while join().is_ok() {}
        assert!(remove(&actor, REMOVED).is_some());
        assert!(join().is_ok());
        assert!(matches!(join(), Err(ActorError::InstructionOverflow)));
        actor.shutdown();
    });
}

/// A controller like `/goal` pauses when a turn is cancelled.
#[test]
fn tool_controllers_do_not_hear_of_a_turn_that_never_ran() {
    smol::block_on(async {
        let (_manager, actor, _) = journaled_root(ScriptedBackend::new()).await;
        let (_trigger, owner) = CancelToken::new();
        let entry = RegisteredTool {
            tool: Arc::new(QueuedTool),
            source: ToolSource::Lua {
                plugin: PLUGIN.into(),
            },
        };
        let name = entry.name().to_owned();
        let mailbox = ToolMailbox::new(entry, owner);
        {
            let mut state = actor.inner.state.lock().unwrap();
            state.tool_mailboxes.insert(name.clone(), mailbox);
        }
        let (popped, release) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        let turn = submit_from_parent(&actor, REMOVED);
        popped.recv_async().await.unwrap();
        actor.cancel_correlation(CORRELATION, TurnCancellationReason::Interrupted);
        release.send(()).unwrap();
        assert!(matches!(turn.wait().await, TurnOutcome::Cancelled { .. }));
        {
            let state = actor.inner.state.lock().unwrap();
            assert!(state.tool_mailboxes[&name].facts.is_empty());
        }
        actor.shutdown();
    });
}
