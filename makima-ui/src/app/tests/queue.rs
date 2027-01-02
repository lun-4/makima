use super::*;
use crate::app::queue::Removal;
use makima_agent::agent::{PromptSlotSource, TurnSetup};
use makima_lua::{FIELD_IN_USE, RAN_ALREADY};
use makima_protocol::acp::SESSION_PROMPT;
use makima_protocol::method::REFERENCES_EXPAND;
use serde_json::json;
use std::thread;
use test_case::test_case;

const RUNNING_PROMPT: &str = "long task";
const DELETED_PROMPT: &str = "delete me";
const KEPT_PROMPT: &str = "keep me";
const COMPACTION: &str = "compaction";

/// A host turn can start before the app hears of it. Typed input that folds
/// into that turn must follow its presentation, not the one reserved for a
/// fresh start, or the turn's output is fenced off as stale.
#[test]
fn starting_submit_follows_the_turn_it_folds_into() {
    let (tx, rx) = flume::unbounded();
    let root = smol::block_on(
        AgentManagerHandle::new(Default::default())
            .unwrap()
            .create_root_with_config(Some(root_config()), Vec::new(), None, |_| {
                Ok::<_, String>(Box::new(FocusedInputBackend(tx)) as Box<dyn ActorBackend>)
            }),
    )
    .unwrap();
    let mut app = app_with_root(root.clone());
    let (_, host) = root
        .actor()
        .unwrap()
        .submit_presented(
            AgentInput::new(RUNNING_TURN_TEXT.into(), Vec::new()),
            None,
            String::new(),
            Default::default(),
        )
        .unwrap();
    rx.recv_timeout(SETTLE_TIMEOUT).unwrap();
    assert_ne!(app.status, Status::Streaming);
    app.submit_prompt(queued_msg(FOLDED_TEXT));
    let since = Instant::now();
    while app.is_sending() && since.elapsed() < SETTLE_TIMEOUT {
        app.hear_lines();
        thread::yield_now();
    }
    assert_eq!((app.run_id, &app.status), (host, &Status::Streaming));
}

/// A prompt submitted while a `/compact` waits waits behind it, so the
/// compaction keeps the displayed presentation and its failure, which holds
/// the prompt, is shown.
#[test]
fn prompt_queued_behind_compaction_keeps_its_failure_visible() {
    const QUEUED_PROMPT: &str = "run the tests next";
    let (started_tx, started) = flume::bounded(1);
    let root = smol::block_on(
        AgentManagerHandle::new(Default::default())
            .unwrap()
            .create_root_with_config(Some(root_config()), Vec::new(), None, |_| {
                Ok::<_, String>(Box::new(CompactingBackend(started_tx)) as Box<dyn ActorBackend>)
            }),
    )
    .unwrap();
    let agent_id = root.id();
    let actor = root.actor().unwrap();
    let mut app = app_with_root(root.clone());
    follow_agents(&mut app);
    let run_id = actor.reserve_presentation(app.run_id);
    actor.push_compact(run_id, None).unwrap();
    started.recv_timeout(SETTLE_TIMEOUT).unwrap();
    app.hear_until_now();
    app.submit_prompt(queued_msg(QUEUED_PROMPT));
    let compact = |event| {
        Msg::Agent(Box::new(Envelope {
            event,
            subagent: None,
            identity: Some(makima_agent::ActorWorkIdentity::new(
                agent_id,
                makima_agent::ActorWorkKind::Compact { operation_id: 1 },
                run_id,
            )),
        }))
    };
    app.update(compact(compaction_started()));
    app.update(compact(compaction_done(
        CompactionStatus::Failed,
        Some(STRATEGY_FAILURE),
    )));
    let (screen, _) = compaction_screen(&mut app);
    assert!(screen.contains(STRATEGY_FAILED_ROW), "{screen}");
}

#[test]
fn submit_during_streaming_queues_message() {
    let mut app = test_app();
    app.update(Msg::Key(key(KeyCode::Char('a'))));
    app.press_enter();
    assert_eq!(app.status, Status::Streaming);

    app.update(Msg::Key(key(KeyCode::Char('b'))));
    let actions = app.press_enter();
    assert!(actions.is_empty());
    assert_eq!(app.queue.len(), 1);
}

#[test]
fn queue_item_consumed_pushes_deferred_user_message() {
    let mut app = test_app();
    type_and_submit(&mut app, "first");
    assert_eq!(app.main_chat().message_count(), 1);

    app.queue_and_notify(queued_msg("queued"));
    assert_eq!(
        app.main_chat().message_count(),
        1,
        "queueing while streaming must not render the bubble yet",
    );

    app.update(agent_msg_with_run_id(
        AgentEvent::QueueItemConsumed {
            text: "queued".into(),
            images: Vec::new(),
            mcp_startup_notice: None,
            already_displayed: false,
        },
        app.run_id,
    ));

    assert_eq!(app.main_chat().message_count(), 2);
    assert_eq!(app.main_chat().last_message_text(), "queued");
    assert_eq!(
        app.main_chat().last_message_role(),
        Some(&DisplayRole::User),
    );
}

#[test]
fn queue_item_consumed_shows_mcp_startup_notice() {
    let mut app = test_app();
    type_and_submit(&mut app, "first");

    app.update(agent_msg_with_run_id(
        AgentEvent::QueueItemConsumed {
            text: "queued".into(),
            images: Vec::new(),
            mcp_startup_notice: Some(2),
            already_displayed: false,
        },
        app.run_id,
    ));

    assert_eq!(
        app.main_chat().message_at(1).unwrap().annotation,
        Some(format!("2 {MCP_SERVERS_NOT_READY}"))
    );
}

#[test]
fn queue_item_consumed_marks_agent_streaming() {
    let mut app = test_app();
    assert_eq!(app.status, Status::Idle);

    app.update(agent_msg_with_run_id(
        AgentEvent::QueueItemConsumed {
            text: "restored".into(),
            images: Vec::new(),
            mcp_startup_notice: None,
            already_displayed: false,
        },
        app.run_id,
    ));

    assert_eq!(app.status, Status::Streaming);
}

#[test]
fn cancel_clears_queue() {
    let mut app = app_with_queued_message();
    cancel_app(&mut app);
    assert!(app.queue.is_empty());
}

/// Nobody else has its text.
#[test]
fn a_message_that_a_cancel_dropped_is_in_the_input_again() {
    let mut app = streaming_app();
    bind_root(&mut app, parked_root());
    app.submit_prompt(queued_msg("queued"));
    app.input_box.set_input("typed since".into());
    cancel_app(&mut app);
    let session = app.queue.session().cloned().unwrap();
    app.hear_command(&session, |app| {
        app.input_box.buffer.value().contains("queued")
    });
    assert_eq!(app.input_box.buffer.value(), "typed since\nqueued");
}

/// `|` is the caret, and the user goes on with `more`. In the input of an agent that is not in front, too.
#[test_case("|", &["a"], "a [Image 1]\n|", "a [Image 1]\nmore" ; "to_an_empty_input")]
#[test_case("|", &["a", "b"], "a [Image 1]\nb [Image 2]\n|", "a [Image 1]\nb [Image 2]\nmore" ; "two_to_an_empty_input")]
#[test_case("|", &["a", ""], "a [Image 1] [Image 2]\n|", "a [Image 1] [Image 2]\nmore" ; "one_that_was_only_an_image")]
#[test_case("|", &[""], "[Image 1]\n|", "[Image 1]\nmore" ; "only_an_image")]
#[test_case("typ|ed", &["a", "b"], "typ|ed\na [Image 1]\nb [Image 2]", "typmoreed\na [Image 1]\nb [Image 2]" ; "below_a_text")]
#[test_case("typed|", &["a"], "typed|\na [Image 1]", "typedmore\na [Image 1]" ; "below_a_text_with_the_caret_at_its_end")]
#[test_case("é\nty|", &["a"], "é\nty|\na [Image 1]", "é\ntymore\na [Image 1]" ; "below_two_lines")]
fn what_waited_when_the_user_stopped(typed: &str, waited: &[&str], shown: &str, sent: &str) {
    let (before, after) = typed.split_once('|').unwrap();
    for in_front in [true, false] {
        let mut app = streaming_app();
        app.input_box.set_input(format!("{before}{after}"));
        app.input_box.buffer.set_cursor_byte_offset(before.len());
        let chat = if in_front {
            app.loaded_chat
        } else {
            let mut parked = ParkedInput::new(Submission::default());
            app.input_box.swap(&mut parked);
            let child = Some(AgentId::generate());
            app.parked_inputs.insert(child, parked);
            child
        };
        for text in waited {
            let dropped = Submission {
                text: (*text).to_owned(),
                images: vec![ImageSource::new(ImageMediaType::Png, "aW1n".into())],
            };
            app.take_back_dropped(chat, dropped);
        }
        if !in_front {
            assert!(app.input_box.is_empty());
            let mut parked = app.parked_inputs.remove(&chat).unwrap();
            app.input_box.swap(&mut parked);
        }
        let input = &mut app.input_box;
        let mut found = input.buffer.value();
        found.insert(input.buffer.cursor_byte_offset(), '|');
        assert_eq!(found, shown);
        // Nothing that was added goes to the model.
        let as_it_is = input.current_submission().unwrap();
        assert_eq!(as_it_is.text, shown.replace('|', "").trim());
        assert_eq!(as_it_is.images.len(), waited.len());
        input.buffer.insert_text("more");
        assert_eq!(input.current_submission().unwrap().text, sent);
    }
}

#[test]
fn what_waited_goes_below_a_draft_under_an_earlier_prompt() {
    let mut app = test_app();
    app.input_box.set_input("earlier".into());
    app.input_box.submit().unwrap();
    app.input_box.set_input("typed".into());
    app.input_box.history_up();
    assert_eq!(app.input_box.buffer.value(), "earlier");
    let dropped = Submission {
        text: "a".to_owned(),
        ..Submission::default()
    };
    app.take_back_dropped(app.loaded_chat, dropped);
    assert_eq!(app.input_box.buffer.value(), "typed\na");
}

/// Plugins replace the references of the first one meanwhile.
#[test]
fn a_message_does_not_overtake_the_one_before() {
    const TEXTS: [&str; 2] = ["@skill:first", "second"];
    let mut app = streaming_app();
    let mut worker = app.far_end();
    let agent = app.agent_in(None);
    let asked = TEXTS.map(|text| {
        app.submit_text(agent, text.to_owned()).unwrap();
        worker.asked(REFERENCES_EXPAND).unwrap()
    });
    let mut sent = Vec::new();
    for (request, text) in asked.into_iter().zip(TEXTS) {
        worker.answers(request, &json!({ "text": text }));
        assert!(app.hear_lines());
        sent.push(worker.asked(SESSION_PROMPT).unwrap());
    }
    assert!(sent[0] < sent[1]);
    worker.breaks();
    app.hear_lines();
    let told = app.main_chat().last_message_text().to_owned();
    assert!(
        app.input_box.buffer.value().contains(TEXTS[1]) && told.contains(TEXTS[0]),
        "{told}"
    );
}

#[test]
fn submit_prompt_queues_while_streaming() {
    let mut app = streaming_app();
    assert!(matches!(
        app.submit_prompt(queued_msg("hi")),
        SubmitOutcome::Queued
    ));
    assert_eq!(app.queue.len(), 1);
}

#[test_case(true  ; "non_empty")]
#[test_case(false ; "empty")]
fn queue_command_sets_focus(has_queue: bool) {
    let mut app = if has_queue {
        app_with_queued_message()
    } else {
        test_app()
    };
    app.execute_command(cmd("/queue"));
    assert_eq!(app.queue.focus().is_some(), has_queue);
}

#[test]
fn queue_boundary_clamps() {
    let mut app = app_with_queued_message();
    app.queue_and_notify(queued_msg("second"));
    app.queue.set_focus_at(0);
    app.update(Msg::Key(key(KeyCode::Up)));
    assert_eq!(app.queue.focus(), Some(0), "up at top clamps");
    app.queue.set_focus_at(1);
    app.update(Msg::Key(key(KeyCode::Down)));
    assert_eq!(app.queue.focus(), Some(1), "down at bottom clamps");
}

#[test]
fn queue_enter_removes_selected() {
    let mut app = app_with_queued_message();
    app.queue_and_notify(queued_msg("second"));
    app.queue.set_focus_at(0);

    app.press_enter();
    assert_eq!(app.queue.len(), 1);
    assert_eq!(app.queue.panel_entries()[0].text, "second");
    assert_eq!(app.queue.focus(), Some(0));
}

#[test]
fn queue_enter_deletes_last_unfocuses() {
    let mut app = app_with_queued_message();
    app.queue.set_focus_at(0);

    app.press_enter();
    assert!(app.queue.is_empty());
    assert!(app.queue.focus().is_none());
}

#[test]
fn queue_esc_unfocuses_without_removing() {
    let mut app = app_with_queued_message();
    app.queue.set_focus_at(0);

    app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(app.queue.focus().is_none());
    assert_eq!(app.queue.len(), 1);
}

#[test]
fn clears_queue_focus_on_terminate() {
    let mut app = app_with_queued_message();
    app.queue.set_focus_at(0);
    cancel_app(&mut app);
    assert!(app.queue.focus().is_none());
}

#[test]
fn stale_done_does_not_drain_queue() {
    let mut app = streaming_app();

    cancel_app(&mut app);
    app.queue_and_notify(queued_msg("next"));

    app.update(agent_msg_with_run_id(done(), 1));
    assert_eq!(app.queue.len(), 1);
    assert_eq!(app.status, Status::Idle);
}

#[test]
fn focused_queue_removes_the_selected_compact_with_a_shared_run_id() {
    const FIRST: &str = "first compact";
    const SECOND: &str = "second compact";
    let (mut app, rx) = app_with_subagent_actor(TASK_ID);
    type_and_submit(&mut app, "active");
    received_input(&rx);
    let actor = selected_agent(&app).actor().unwrap();
    actor.push_compact(app.run_id, Some(FIRST.into())).unwrap();
    actor.push_compact(app.run_id, Some(SECOND.into())).unwrap();
    app.hear_until_now();
    app.sync_focused_queue();
    app.queue.set_focus_at(1);
    app.remove_focused_queued(Removal::Delete);
    let entries = actor.pending_queue();
    assert_eq!(entries.len(), 1);
    assert!(
        matches!(&entries[0], makima_agent::actor::PendingQueueEntry::Compact { instructions: Some(text), .. } if text == FIRST)
    );
}

#[test]
fn focused_queue_preserves_compact_and_stale_removal_identity() {
    let (mut app, rx) = app_with_subagent_actor(TASK_ID);
    type_and_submit(&mut app, "active");
    received_input(&rx);
    type_and_submit(&mut app, "first queued");
    let actor = selected_agent(&app).actor().unwrap();
    actor
        .push_compact(1, Some(COMPACT_GUIDANCE.into()))
        .unwrap();
    type_and_submit(&mut app, "after compact");
    app.hear_until_now();
    app.sync_focused_queue();
    assert_eq!(app.queue.len(), 3);
    assert_eq!(app.queue.panel_entries()[1].text, COMPACT_WITH_GUIDANCE);
    app.queue.set_focus_at(0);
    let first = actor
        .pending_submissions()
        .into_iter()
        .find(|entry| entry.text == "first queued")
        .unwrap();
    actor.remove_submission(first.id).unwrap();
    app.hear_until_now();
    assert_eq!(app.queue.focus(), None);
    app.remove_focused_queued(Removal::Delete);
    assert_eq!(app.queue.len(), 2);
    assert_eq!(app.queue.panel_entries()[0].text, COMPACT_WITH_GUIDANCE);
    app.queue.set_focus_at(0);
    app.remove_focused_queued(Removal::Delete);
    assert_eq!(app.queue.len(), 1);
    assert_eq!(app.queue.panel_entries()[0].text, "after compact");
}

#[test]
fn queue_edit_takes_the_message_back_into_the_input() {
    let mut app = app_with_queued_message();
    app.queue.set_focus_at(0);
    app.input_box.set_input("unsent".into());
    app.update(Msg::Key(key(KeyCode::Char('e'))));
    assert_eq!(app.queue.len(), 1, "it would replace what is typed");
    assert_eq!(app.last_notice().unwrap(), FIELD_IN_USE);

    app.input_box.set_input(String::new());
    app.update(Msg::Key(key(KeyCode::Char('e'))));
    assert!(app.queue.is_empty());
    assert_eq!(app.input_box.buffer.value(), "queued");
}

#[test_case(KeyCode::Enter; "delete")]
#[test_case(KeyCode::Char('e'); "edit")]
fn queue_says_so_when_the_focused_message_went_in(code: KeyCode) {
    let (mut app, rx) = app_with_subagent_actor(TASK_ID);
    type_and_submit(&mut app, "active");
    received_input(&rx);
    type_and_submit(&mut app, "waits");
    app.sync_focused_queue();
    app.queue.set_focus_at(0);
    let actor = selected_agent(&app).actor().unwrap();
    let entry = actor.pending_submissions().remove(0);
    actor.remove_submission(entry.id).unwrap();
    app.hear_until_now();
    app.input_box.set_input("a draft".into());
    app.update(Msg::Key(key(code)));
    assert_eq!(app.last_notice().unwrap(), RAN_ALREADY);
    assert_eq!(app.input_box.buffer.value(), "a draft");
}

/// Prepares its turns as every real backend does, and holds each turn and
/// compaction before it takes any input until {release} sends.
struct PreparingBackend {
    entered: flume::Sender<String>,
    release: flume::Receiver<()>,
}

impl ActorBackend for PreparingBackend {
    fn admission_preparation(&self) -> Option<makima_agent::actor::AdmissionPreparation> {
        let setup = TurnSetup {
            registry: Arc::new(ToolRegistry::new()),
            local_tools: Arc::default(),
            mcp: None,
            slots: PromptSlotSource::default(),
            modes: Arc::new(ModeRegistry::builtin()),
            instructions: false,
        };
        Some(setup.preparation())
    }

    fn run_turn<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        context: TurnContext,
        input: AgentInput,
        _: makima_agent::WorkKind,
    ) -> BoxFuture<'a, BackendResult> {
        Box::pin(async move {
            self.entered.send_async(input.message).await.unwrap();
            self.release.recv_async().await.unwrap();
            context.inbox.unwrap().take_initial_submission();
            BackendResult::EnteredRun(TurnOutcome::completed(
                context.agent_id,
                context.turn_id.unwrap(),
                TokenUsage::default(),
                1,
                DoneReason::EndTurn,
            ))
        })
    }

    fn run_compact<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, BackendResult> {
        Box::pin(async move {
            self.entered.send_async(COMPACTION.into()).await.unwrap();
            self.release.recv_async().await.unwrap();
            BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
        })
    }
}

fn preparing_app() -> (App, flume::Receiver<String>, flume::Sender<()>) {
    let (entered_tx, entered) = flume::unbounded();
    let (release, released) = flume::unbounded();
    let backend = PreparingBackend {
        entered: entered_tx,
        release: released,
    };
    let root = smol::block_on(
        AgentManagerHandle::new(Default::default())
            .unwrap()
            .create_root_with_config(Some(root_config()), Vec::new(), None, |_| {
                Ok::<_, String>(Box::new(backend) as Box<dyn ActorBackend>)
            }),
    )
    .unwrap();
    (app_with_root(root), entered, release)
}

#[test_case(false, false; "pop_behind_a_turn_in_another_mode")]
#[test_case(false, true; "enter_behind_a_turn_in_another_mode")]
#[test_case(true, false; "pop_behind_a_compaction")]
#[test_case(true, true; "enter_behind_a_compaction")]
fn a_queued_message_with_its_own_turn_is_deleted(compacting: bool, focused: bool) {
    let (mut app, entered, release) = preparing_app();
    let running = if compacting {
        let actor = root_actor(&app);
        actor.push_compact(app.run_id, None).unwrap();
        COMPACTION
    } else {
        type_and_submit(&mut app, RUNNING_PROMPT);
        RUNNING_PROMPT
    };
    assert_eq!(wait_for_receiver(&entered, "the first work"), running);
    app.hear_until_now();
    if !compacting {
        set_root_mode(&mut app, Mode::Plan);
    }
    let mode = app.root_mode();
    type_and_submit(&mut app, DELETED_PROMPT);
    assert_eq!(app.queue.text_messages(), [DELETED_PROMPT]);

    if focused {
        app.queue.set_focus_at(0);
        app.update(Msg::Key(key(KeyCode::Enter)));
    } else {
        app.update(Msg::Key(kb::POP_QUEUE.to_key_event()));
    }
    assert!(app.queue.is_empty());
    assert_eq!(app.last_notice(), None);
    assert_eq!(app.root_mode(), mode);

    type_and_submit(&mut app, KEPT_PROMPT);
    release.send(()).unwrap();
    assert_eq!(wait_for_receiver(&entered, "the next turn"), KEPT_PROMPT);
}

/// A started turn holds its message until its setup is done, for example while
/// an MCP server connects. The queue still lists it then.
#[test_case(false; "pop")]
#[test_case(true; "enter")]
fn a_refused_deletion_is_reported(focused: bool) {
    let (mut app, entered, release) = preparing_app();
    type_and_submit(&mut app, RUNNING_PROMPT);
    wait_for_receiver(&entered, "the first turn");
    set_root_mode(&mut app, Mode::Plan);
    type_and_submit(&mut app, KEPT_PROMPT);
    release.send(()).unwrap();
    assert_eq!(wait_for_receiver(&entered, "the queued turn"), KEPT_PROMPT);

    if focused {
        app.queue.set_focus_at(0);
        app.update(Msg::Key(key(KeyCode::Enter)));
    } else {
        app.update(Msg::Key(kb::POP_QUEUE.to_key_event()));
    }
    assert_eq!(app.last_notice(), Some(RAN_ALREADY));
    assert_eq!(app.queue.text_messages(), [KEPT_PROMPT]);
}

/// The journal refuses a `/compact` removal here, which leaves the entry.
#[test_case(false; "pop")]
#[test_case(true; "enter")]
fn a_refused_compact_deletion_is_reported(focused: bool) {
    let (mut app, entered, _release) = preparing_app();
    type_and_submit(&mut app, RUNNING_PROMPT);
    wait_for_receiver(&entered, "the first turn");
    let actor = root_actor(&app);
    actor.push_compact(app.run_id, None).unwrap();
    app.hear_until_now();
    let journal = selected_agent(&app).manager().journal();
    let reservation = journal.incarnation(actor.agent_id()).reservation;
    journal.set_incarnation(actor.agent_id(), reservation.wrapping_add(1));

    if focused {
        app.queue.set_focus_at(0);
        app.update(Msg::Key(key(KeyCode::Enter)));
    } else {
        app.update(Msg::Key(kb::POP_QUEUE.to_key_event()));
    }
    assert_eq!(app.last_notice(), Some(RAN_ALREADY));
    assert_eq!(app.queue.len(), 1);
}

#[test]
fn deleting_from_an_empty_queue_says_nothing() {
    let (mut app, _entered, _release) = preparing_app();
    app.update(Msg::Key(kb::POP_QUEUE.to_key_event()));
    assert_eq!(app.last_notice(), None);
}
