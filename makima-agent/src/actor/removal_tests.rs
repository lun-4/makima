//! Removing queued messages whose turns the actor has prepared, as every real
//! backend makes it do.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use makima_providers::Message;
use test_case::test_case;

use super::{
    Gate, ScriptedBackend, compact_scope, input, journaled_root, spawn, test_image, until,
};
use crate::actor::{
    ActorCheckpoint, ActorEvent, AgentActorHandle, BackendResult, ConfigChange, PendingQueueEntry,
    PendingSubmission, TurnAdmissionOptions, TurnOrigin, TurnProvenance, TurnTicket,
};
use crate::agent::TurnAdmissionSnapshot;
use crate::modes::ModeRegistry;
use crate::{AgentInput, AgentMode, ModeDef, TurnCancellationReason, TurnId, TurnOutcome};

const RUNNING: &str = "running";
const REMOVED: &str = "removed";
const NEXT: &str = "next";
const LAST: &str = "last";
const PREAMBLE: &str = "own preamble";
const SHELL_OUTPUT: &str = "I ran: $ ls";
const PLAN_FILE: &str = "plan.md";
const COMPACT_RUN: u64 = 1;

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

fn submit_input(actor: &AgentActorHandle, input: AgentInput) -> TurnTicket {
    actor
        .submit(
            input,
            None,
            String::new(),
            TurnAdmissionOptions {
                provenance: TurnProvenance {
                    origin: TurnOrigin::User,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap()
}

fn submit(actor: &AgentActorHandle, text: &str) -> TurnTicket {
    submit_input(actor, input(text))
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

fn ends(events: &flume::Receiver<ActorEvent>, turn: TurnId) -> usize {
    events
        .drain()
        .filter(
            |event| matches!(event, ActorEvent::End(result) if result.outcome.turn_id() == turn),
        )
        .count()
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
        assert_eq!(ends(&events, removed.turn_id()), 1);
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
        let removed = submit_prepared(&actor, REMOVED).await;
        assert_eq!(submit(&actor, NEXT).turn_id(), removed.turn_id());

        assert!(remove(&actor, REMOVED).is_some());
        assert!(removed.peek().is_none());
        assert!(remove(&actor, NEXT).is_some());
        assert!(cancelled_by_user(&removed.wait().await));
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
        assert_eq!(ends(&events, raced.turn_id()), 1);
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
        let settled = events.drain().find_map(|event| match event {
            ActorEvent::Idle { settled, .. } => settled,
            _ => None,
        });
        assert_eq!(settled.unwrap().turn_id(), Some(failed.turn_id()));
        assert_eq!(ran(&state), [RUNNING]);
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
