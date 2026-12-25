//! Messages during a turn that `SubmitWhen::After` starts, as `/goal` starts
//! its follow-ups.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use makima_domain::LockExt;
use test_case::test_case;

use super::{
    Gate, ScriptedBackend, ScriptedState, compact_scope, fast_change, input, journaled_root,
    test_image, until,
};
use crate::actor::{
    ActorCheckpoint, ActorError, ActorEvent, AgentActorHandle, SubmitWhen, TurnAdmissionOptions,
    TurnOrigin, TurnProvenance, TurnTicket,
};
use crate::agent::TurnAdmissionSnapshot;
use crate::journal::SessionJournal;
use crate::{AgentInput, AgentManagerHandle, McpPromptRef, TurnCancellationReason, TurnOutcome};

const FIRST: &str = "first turn";
const FOLLOW_UP: &str = "continue toward the goal";
const MESSAGE: &str = "typed during the follow-up";
const NEXT: &str = "typed later";
const PROMPT: &str = "server/prompt";
const COMPACT_RUN: u64 = 1;

/// How far the follow-up got when the message arrives.
#[derive(Clone, Copy, PartialEq)]
enum Stage {
    /// Admitted, and its preparation runs.
    Preparing,
    /// Taken by the runner, but not started. It can wait here for a turn slot.
    Waiting,
    Working,
}

struct Setup {
    _manager: AgentManagerHandle,
    actor: AgentActorHandle,
    journal: Arc<SessionJournal>,
    state: Arc<ScriptedState>,
    prepare: flume::Sender<()>,
    gate: Arc<Gate>,
}

/// An idle root that ran {FIRST}. Every later turn waits for {prepare}, and
/// for {gate} once it took its input.
async fn idle_root() -> Setup {
    let (prepare, prepared) = flume::unbounded::<()>();
    let gate = Gate::new();
    let backend = ScriptedBackend {
        preparation: Some(Arc::new(move |_, _| {
            prepared.recv().unwrap();
            TurnAdmissionSnapshot {
                mode_def: None,
                prompt_inputs: None,
                bindings: Arc::default(),
            }
        })),
        takes_input: true,
        ..ScriptedBackend::gated(Arc::clone(&gate))
    };
    let state = Arc::clone(&backend.state);
    let (_manager, actor, journal) = journaled_root(backend).await;
    prepare.send(()).unwrap();
    gate.open();
    say(&actor, FIRST).wait().await;
    until(|| !actor.has_pending_work()).await;
    gate.opened.store(false, Ordering::Release);
    Setup {
        _manager,
        actor,
        journal,
        state,
        prepare,
        gate,
    }
}

impl Setup {
    /// Starts a follow-up that stops at {stage}. The second value lets it go
    /// on to {Stage::Working}.
    async fn follow_up(&self, stage: Stage) -> (TurnTicket, flume::Sender<()>) {
        let (popped, start) = self.actor.checkpoints().pause(ActorCheckpoint::AfterPop);
        let turn = self.actor.follow_up(FOLLOW_UP).unwrap();
        if stage != Stage::Preparing {
            self.prepare.send(()).unwrap();
            popped.recv_async().await.unwrap();
        }
        if stage == Stage::Working {
            start.send(()).unwrap();
            until(|| self.state.entered.load(Ordering::SeqCst) == 2).await;
        }
        (turn, start)
    }

    /// Lets everything run that waits.
    fn go_on(&self, start: &flume::Sender<()>) {
        let _ = start.send(());
        self.gate.open();
        for _ in 0..2 {
            self.prepare.send(()).unwrap();
        }
    }

    fn ran(&self) -> Vec<String> {
        let runs = self.state.runs.lock().unwrap();
        runs.iter().map(|(_, text)| text.clone()).collect()
    }

    fn joined(&self) -> Vec<String> {
        self.state.folds.lock().unwrap().clone()
    }
}

fn send(
    actor: &AgentActorHandle,
    input: AgentInput,
    origin: TurnOrigin,
    when: SubmitWhen,
) -> Result<TurnTicket, ActorError> {
    actor.submit(
        input,
        None,
        String::new(),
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

fn say(actor: &AgentActorHandle, text: &str) -> TurnTicket {
    send(actor, input(text), TurnOrigin::User, SubmitWhen::Join).unwrap()
}

fn remove(actor: &AgentActorHandle, text: &str) -> bool {
    let pending = actor.pending_submissions();
    let entry = pending.into_iter().find(|entry| entry.text == text);
    actor.remove_submission(entry.unwrap().id).is_some()
}

fn completed(outcome: &TurnOutcome) -> bool {
    matches!(outcome, TurnOutcome::Completed { .. })
}

#[test_case(Stage::Preparing; "right_after_the_admission")]
#[test_case(Stage::Waiting; "before_the_start")]
#[test_case(Stage::Working; "while_it_works")]
fn a_message_joins_a_follow_up(stage: Stage) {
    smol::block_on(async {
        let setup = idle_root().await;
        let (turn, start) = setup.follow_up(stage).await;
        let message = AgentInput {
            images: vec![test_image()],
            ..input(MESSAGE)
        };
        let message = send(&setup.actor, message, TurnOrigin::User, SubmitWhen::Join).unwrap();
        assert_eq!(message.turn_id(), turn.turn_id());
        assert_eq!(turn.provenance().origin, TurnOrigin::Plugin);

        setup.go_on(&start);
        assert!(completed(&message.wait().await));
        assert_eq!(setup.ran(), [FIRST, FOLLOW_UP]);
        assert_eq!(setup.joined(), [MESSAGE]);
        setup.actor.shutdown();
    });
}

#[test_case(SubmitWhen::Queue; "queue")]
#[test_case(SubmitWhen::Idle; "idle")]
fn a_distinct_turn_takes_no_messages(when: SubmitWhen) {
    smol::block_on(async {
        let setup = idle_root().await;
        let turn = send(&setup.actor, input(FOLLOW_UP), TurnOrigin::Plugin, when).unwrap();
        assert_ne!(say(&setup.actor, MESSAGE).turn_id(), turn.turn_id());
        setup.prepare.send(()).unwrap();
        until(|| setup.state.entered.load(Ordering::SeqCst) == 2).await;
        assert_ne!(say(&setup.actor, NEXT).turn_id(), turn.turn_id());
        setup.actor.shutdown();
        setup.go_on(&setup.prepare);
    });
}

/// What keeps a message out of a follow-up, as out of any other turn.
#[derive(Clone, Copy)]
enum Between {
    McpPrompt,
    Compaction,
    ConfigChange,
}

#[test_case(Between::McpPrompt, Stage::Preparing; "mcp_prompt_right_after_the_admission")]
#[test_case(Between::McpPrompt, Stage::Working; "mcp_prompt_while_it_works")]
#[test_case(Between::Compaction, Stage::Preparing; "compaction_right_after_the_admission")]
#[test_case(Between::Compaction, Stage::Working; "compaction_while_it_works")]
#[test_case(Between::ConfigChange, Stage::Preparing; "config_change_right_after_the_admission")]
#[test_case(Between::ConfigChange, Stage::Working; "config_change_while_it_works")]
fn a_message_that_cannot_share_a_follow_up_gets_its_own_turn(between: Between, stage: Stage) {
    smol::block_on(async {
        let setup = idle_root().await;
        let (turn, start) = setup.follow_up(stage).await;
        let mut message = input(MESSAGE);
        let mut change = None;
        match between {
            Between::McpPrompt => {
                message.prompt = Some(Box::new(McpPromptRef {
                    qualified_name: PROMPT.into(),
                    arguments: Default::default(),
                }));
            }
            Between::Compaction => {
                setup.actor.push_compact(COMPACT_RUN, None).unwrap();
            }
            Between::ConfigChange => {
                change = Some(setup.actor.reserve_prepared_operation(None).unwrap());
            }
        }
        let own = send(&setup.actor, message, TurnOrigin::User, SubmitWhen::Join).unwrap();
        assert_ne!(own.turn_id(), turn.turn_id());
        setup.go_on(&start);
        assert!(completed(&turn.wait().await));
        if let Some(change) = change {
            let fast = Some(fast_change(true));
            change.commit_when_ready(fast).await.unwrap();
        }
        assert!(completed(&own.wait().await));
        assert_eq!(setup.ran(), [FIRST, FOLLOW_UP, MESSAGE]);
        setup.actor.shutdown();
    });
}

/// `Esc` ends the follow-up together with the message, once. A message after
/// it runs in a turn of its own.
#[test_case(Stage::Preparing; "right_after_the_admission")]
#[test_case(Stage::Waiting; "before_the_start")]
#[test_case(Stage::Working; "while_it_works")]
fn a_cancel_ends_a_joined_follow_up_once(stage: Stage) {
    smol::block_on(async {
        let setup = idle_root().await;
        let (turn, start) = setup.follow_up(stage).await;
        let events = setup.actor.subscribe_events();
        assert_eq!(say(&setup.actor, MESSAGE).turn_id(), turn.turn_id());

        setup.actor.cancel_local(0);
        let next = say(&setup.actor, NEXT);
        assert_ne!(next.turn_id(), turn.turn_id());
        setup.go_on(&start);

        assert!(matches!(
            turn.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        assert!(completed(&next.wait().await));
        let ends = events.drain().filter(|event| {
            matches!(event, ActorEvent::End { result, .. }
                if result.outcome.turn_id() == turn.turn_id())
        });
        assert_eq!(ends.count(), 1);
        assert_eq!(setup.ran().last().unwrap(), NEXT);
        let scope = compact_scope(&setup.journal, setup.actor.agent_id());
        assert!(scope.admitted.is_empty() && scope.joined_inputs.is_empty());
        setup.actor.shutdown();
    });
}

#[test_case(MESSAGE, FOLLOW_UP; "the_message")]
#[test_case(FOLLOW_UP, MESSAGE; "the_prompt_of_the_plugin")]
fn removing_one_message_keeps_the_follow_up_for_the_other(removed: &str, kept: &str) {
    smol::block_on(async {
        let setup = idle_root().await;
        let (turn, start) = setup.follow_up(Stage::Preparing).await;
        assert_eq!(say(&setup.actor, MESSAGE).turn_id(), turn.turn_id());

        assert!(remove(&setup.actor, removed));

        setup.go_on(&start);
        assert!(completed(&turn.wait().await));
        assert_eq!(setup.ran(), [FIRST, kept]);
        assert!(setup.joined().is_empty());
        setup.actor.shutdown();
    });
}

/// The user cancelled the follow-up before its admission. A message between
/// that and its end does not go down with it.
#[test]
fn a_message_does_not_join_a_follow_up_that_was_cancelled_before() {
    const CANCELLED: &str = "cancelled before it was sent";
    smol::block_on(async {
        let setup = idle_root().await;
        let actor = &setup.actor;
        actor.cancel_correlation(CANCELLED, TurnCancellationReason::User);
        let options = TurnAdmissionOptions {
            when: SubmitWhen::After {
                turn: actor.snapshot().latest.unwrap().turn_id(),
                tool_fence: None,
            },
            ..Default::default()
        };
        // The end of a turn takes this lock first, so it waits here.
        let ending = actor.inner.outcomes.lock_unpoisoned();
        let admission = std::thread::spawn({
            let actor = actor.clone();
            move || actor.submit(input(FOLLOW_UP), None, CANCELLED.into(), options)
        });
        while actor.inner.tickets.lock_unpoisoned().is_empty() {
            std::thread::yield_now();
        }
        let message = say(actor, MESSAGE);
        drop(ending);

        let turn = admission.join().unwrap().unwrap();
        assert!(matches!(turn.wait().await, TurnOutcome::Cancelled { .. }));
        setup.prepare.send(()).unwrap();
        setup.gate.opened.store(true, Ordering::Release);
        setup.gate.open();
        assert!(completed(&message.wait().await));
        assert_eq!(setup.ran(), [FIRST, MESSAGE]);
        actor.shutdown();
    });
}
