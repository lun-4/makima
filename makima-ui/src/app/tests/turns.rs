use super::*;
use makima_agent::tools::BATCH_TOOL_NAME;
use makima_agent::{CallRef, SnapshotLine};
use makima_domain::calls::ChildCalls;
use test_case::test_case;

const FIRST: &str = "first";
const JOINED: &str = "joined";
const NEXT: &str = "next";

#[test]
fn typing_and_submit() {
    let mut app = test_app();
    app.update(Msg::Key(key(KeyCode::Char('h'))));
    app.update(Msg::Key(key(KeyCode::Char('i'))));

    assert!(app.press_enter().is_empty());
    assert_eq!(root_submissions(&app), ["hi"]);
    assert_eq!(app.status, Status::Streaming);
    // Regression check: the bubble has to be on screen the same frame we
    // submit, otherwise it briefly sits one row too high before snapping down.
    assert_eq!(
        app.main_chat().last_message_role(),
        Some(&DisplayRole::User),
    );
    assert_eq!(app.main_chat().last_message_text(), "hi");
}

#[test]
fn mailbox_wake_starts_without_an_empty_user_bubble() {
    const RUN_ID: u64 = 7;
    let mut app = test_app();
    observe_root_presentation(&mut app, RUN_ID);
    app.update(agent_msg_with_run_id(
        AgentEvent::QueueItemConsumed {
            text: String::new(),
            images: Vec::new(),
            mcp_startup_notice: None,
            already_displayed: true,
        },
        RUN_ID,
    ));

    assert_eq!(app.run_id, RUN_ID);
    assert_eq!(app.status, Status::Streaming);
    assert!(app.main_chat().panel_mut().search_texts().is_empty());
}

#[test_case(with_text as fn(&mut App)  ; "clears_text")]
#[test_case(with_image as fn(&mut App) ; "clears_image")]
fn ctrl_c_clears_nonempty_input(setup: fn(&mut App)) {
    let mut app = test_app();
    setup(&mut app);
    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert!(actions.is_empty());
    assert_eq!(app.exit_request, ExitRequest::None);
    assert!(app.input_box.is_empty());
}

/// A selection makes `Ctrl+C` copy first, and copying drops it, so the presses
/// after it clear and then quit or cancel just as they do without one.
#[test_case(idle_app, quits ; "idle_quits")]
#[test_case(streaming_app, cancels ; "streaming_cancels")]
fn ctrl_c_copies_then_clears_then_quits_or_cancels(
    setup: fn() -> App,
    last_press: fn(&App, &[Action]) -> bool,
) {
    let mut app = setup();
    with_text(&mut app);
    select_input(&mut app);
    assert_eq!(app.input_box.buffer.selected_text().as_deref(), Some("hi"));

    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert!(actions.is_empty());
    assert_eq!(app.input_box.buffer.value(), "hi", "a copy leaves the text");
    assert!(!app.input_box.buffer.has_selection());
    assert_eq!(app.exit_request, ExitRequest::None);

    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert!(actions.is_empty());
    assert!(app.input_box.is_empty(), "the second press clears");
    assert_eq!(app.exit_request, ExitRequest::None);

    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert!(last_press(&app, &actions));
}

#[test]
fn undo_goes_back_through_new_words_to_a_text_cleared_by_ctrl_c() {
    let mut app = test_app();
    app.update(Msg::Paste("long prompt\nin two lines".into()));
    app.update(Msg::Key(key(KeyCode::Home)));
    with_image(&mut app);
    app.update(Msg::Key(kb::QUIT.to_key_event()));
    for c in "new words".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }

    for expected in ["new ", "", "long prompt\n[Image 1] in two lines"] {
        app.update(Msg::Key(kb::UNDO.to_key_event()));
        assert_eq!(app.input_box.buffer.value(), expected);
    }
    let behind_the_marker = "[Image 1] ".len();
    assert_eq!(
        (app.input_box.buffer.y(), app.input_box.buffer.x()),
        (1, behind_the_marker)
    );
    assert_eq!(app.input_box.take_pending_images().len(), 1);

    app.update(Msg::Key(kb::UNDO.to_key_event()));
    assert_eq!(
        app.input_box.buffer.value(),
        "long prompt\nin two lines",
        "before the image"
    );
    app.update(Msg::Key(kb::UNDO.to_key_event()));
    assert!(app.input_box.is_empty(), "the paste before the clear");
}

#[test]
fn ctrl_c_quits_when_input_empty() {
    let mut app = test_app();
    app.status = Status::Idle;
    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert_eq!(app.exit_request, ExitRequest::Success);
    assert!(matches!(actions.as_slice(), [Action::ManualExit]));
}

#[test_case(done(), ExitRequest::Success ; "done_exits_success")]
#[test_case(AgentEvent::ControlError { message: "boom".into() }, ExitRequest::Error ; "error_exits_error")]
fn exit_on_done_flag_triggers_exit(event: AgentEvent, expected: ExitRequest) {
    let mut app = test_app();
    app.exit_on_done = true;
    app.status = Status::Streaming;
    app.run_id = 1;
    app.update(agent_msg(event));
    assert_eq!(app.exit_request, expected);
}

/// A standalone compaction ends its run on `CompactionDone`: completed and
/// cancelled return to idle, a failure shows why; one inside a turn leaves
/// the turn running.
#[test_case(true, CompactionStatus::Completed, None ; "standalone_completed")]
#[test_case(true, CompactionStatus::Cancelled, None ; "standalone_cancelled")]
#[test_case(true, CompactionStatus::Failed, Some(STRATEGY_FAILURE) ; "compaction_failed_status_renders_error")]
#[test_case(false, CompactionStatus::Failed, Some(STRATEGY_FAILURE) ; "in_turn_failure_waits_for_turn_outcome")]
fn compaction_done_settles_standalone_runs(
    standalone: bool,
    status: CompactionStatus,
    error: Option<&str>,
) {
    let mut app = test_app();
    app.exit_on_done = true;
    app.status = Status::Streaming;
    app.run_id = 1;
    let kind = if standalone {
        makima_agent::ActorWorkKind::Compact { operation_id: 1 }
    } else {
        makima_agent::ActorWorkKind::Turn {
            operation_id: 1,
            turn_id: makima_agent::TurnId::generate(),
        }
    };
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::CompactionDone {
            status,
            context_size: None,
            summary: None,
            error: error.map(str::to_owned),
            cost: None,
            reported: false,
        },
        subagent: None,
        identity: Some(makima_agent::ActorWorkIdentity::new(
            AgentId::generate(),
            kind,
            1,
        )),
    })));
    assert_eq!(app.exit_request, ExitRequest::None);
    match (standalone, error) {
        (false, _) => assert_eq!(app.status, Status::Streaming),
        (true, None) => assert_eq!(app.status, Status::Idle),
        (true, Some(error)) => {
            assert!(
                matches!(app.status, Status::Error { .. }),
                "{:?}",
                app.status
            );
            let notice = &app.notices()[0];
            assert_eq!(notice.text, format!("{COMPACTION_FAILED}: {error}"));
            assert_eq!(
                (notice.level, notice.key, notice.sticky),
                (NoticeLevel::Error, Some(RUN_ERROR_KEY), true)
            );
            return;
        }
    }
    assert!(app.notices().is_empty(), "{:?}", app.notices());
}

/// A completed standalone compaction moves the context gauge to the
/// compacted size and adds its spend, which no `TurnComplete` reports. One
/// whose run the user cancelled is stale for the screen, but its spend still
/// counts.
#[test_case(1, true ; "current_run")]
#[test_case(2, false ; "cancelled_run")]
fn standalone_compaction_updates_context_and_cost(run_id: u64, current: bool) {
    const COMPACTED: u32 = 1_234;
    const COST: f64 = 0.5;
    let mut app = test_app();
    app.run_id = run_id;
    app.main_chat().context_size = COMPACTED * 10;
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::CompactionDone {
            status: CompactionStatus::Completed,
            context_size: Some(COMPACTED),
            summary: None,
            error: None,
            cost: Some(COST),
            reported: false,
        },
        subagent: None,
        identity: Some(makima_agent::ActorWorkIdentity::new(
            AgentId::generate(),
            makima_agent::ActorWorkKind::Compact { operation_id: 1 },
            1,
        )),
    })));
    assert_eq!(app.main_chat().context_size == COMPACTED, current);
    assert_eq!(app.main_chat().cost, Some(COST));
}

/// A standalone `/compact` on an idle root shows a spinning row and reports
/// the chat as streaming while it runs, then the row says how it ended; the
/// conversation before it stays on screen.
#[test_case(CompactionStatus::Completed, None, COMPACTED_ROW ; "completed")]
#[test_case(CompactionStatus::Cancelled, None, COMPACTION_CANCELLED ; "cancelled")]
#[test_case(CompactionStatus::Failed, Some(STRATEGY_FAILURE), STRATEGY_FAILED_ROW ; "failed")]
fn root_standalone_compaction_shows_its_row(
    status: CompactionStatus,
    error: Option<&str>,
    settled: &str,
) {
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
    show_old_conversation(app.main_chat());
    let run_id = actor.reserve_presentation(app.run_id);
    actor.push_compact(run_id, None).unwrap();
    started.recv_timeout(SETTLE_TIMEOUT).unwrap();
    app.hear_until_now();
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
    let (screen, spinning) = compaction_screen(&mut app);
    assert!(screen.contains(COMPACTING_ROW), "{screen}");
    assert!(
        !screen.contains(kb::BACKGROUND.label),
        "a compaction is no call to background:\n{screen}"
    );
    assert!(spinning, "the chat must stream while compacting");
    assert!(screen.contains(OLD_QUESTION) && screen.contains(OLD_ANSWER));

    app.update(compact(compaction_done(status, error)));
    assert_settled_row(&compaction_screen(&mut app).0, status, settled);
}

/// Automatic compaction in a turn and deferred compaction before its first
/// request show the same row, and the turn goes on.
#[test_case(true ; "mid_turn")]
#[test_case(false ; "before_turn")]
fn in_turn_compaction_shows_its_row(streamed: bool) {
    const STREAMED: &str = "reading the parser";
    let mut app = streaming_app();
    show_old_conversation(app.main_chat());
    if streamed {
        app.update(agent_msg(AgentEvent::TextDelta {
            text: STREAMED.into(),
        }));
    }
    app.update(agent_msg(compaction_started()));
    let (screen, spinning) = compaction_screen(&mut app);
    assert!(screen.contains(COMPACTING_ROW), "{screen}");
    assert!(spinning);
    assert_eq!(screen.contains(STREAMED), streamed);

    app.update(agent_msg(compaction_done(
        CompactionStatus::Completed,
        None,
    )));
    let (screen, spinning) = compaction_screen(&mut app);
    assert_settled_row(&screen, CompactionStatus::Completed, COMPACTED_ROW);
    assert!(spinning, "the turn is still running");
    assert_eq!(app.status, Status::Streaming);
}

#[test]
fn altgr_chars_not_swallowed_by_ctrl_handler() {
    let mut app = test_app();
    let altgr_backslash = KeyEvent {
        code: KeyCode::Char('\\'),
        modifiers: KeyModifiers::CONTROL | KeyModifiers::ALT,
        kind: crossterm::event::KeyEventKind::Press,
        state: crossterm::event::KeyEventState::NONE,
    };
    app.update(Msg::Key(key(KeyCode::Char('h'))));
    app.update(Msg::Key(key(KeyCode::Char('i'))));
    app.update(Msg::Key(altgr_backslash));
    assert_eq!(app.input_box.buffer.value(), "hi\\");
}

/// Restored queue items start runs without `start_run`, so the consumed
/// event is the only signal that the agent went busy: it must flip status
/// or the busy-guard and esc-to-cancel stay off during the whole run.
#[test_case(false; "backend_outruns_ui")]
#[test_case(true; "cancel_fences_buffered_presentations")]
fn buffered_mixed_fifo_presentations_preserve_prior_bubbles_and_cancel_fence(cancel: bool) {
    const FIRST_RUN: u64 = 7;
    const SECOND_RUN: u64 = 8;
    let mut app = test_app();
    app.run_id = FIRST_RUN - 1;
    observe_root_presentation(&mut app, SECOND_RUN);
    let mut buffered = Vec::new();
    for (run_id, input, response) in [
        (FIRST_RUN, "input a", "response a"),
        (SECOND_RUN, "input b", "response b"),
    ] {
        buffered.push(agent_msg_with_run_id(
            AgentEvent::QueueItemConsumed {
                text: input.into(),
                images: Vec::new(),
                mcp_startup_notice: None,
                already_displayed: false,
            },
            run_id,
        ));
        buffered.push(agent_msg_with_run_id(
            AgentEvent::TextDelta {
                text: response.into(),
            },
            run_id,
        ));
        buffered.push(agent_msg_with_run_id(done(), run_id));
        buffered.push(agent_msg_with_run_id(AgentEvent::QueueSettled, run_id));
    }
    buffered.insert(
        4,
        agent_msg_with_run_id(
            AgentEvent::QueueItemConsumed {
                text: "earlier deferred input".into(),
                images: Vec::new(),
                mcp_startup_notice: None,
                already_displayed: false,
            },
            SECOND_RUN,
        ),
    );
    let before = app.main_chat().message_count();
    if cancel {
        stop_before_the_records(&mut app, SECOND_RUN);
    }
    for message in buffered {
        app.update(message);
    }
    if cancel {
        assert_eq!(
            shown_from(&mut app, before),
            [
                "input a",
                "earlier deferred input",
                "input b",
                CANCELLED_TEXT
            ]
        );
        assert_eq!(app.status, Status::Idle);
        assert_eq!(app.run_id, SECOND_RUN + 1);
    } else {
        assert_eq!(app.run_id, SECOND_RUN);
        assert_eq!(app.main_chat().message_count(), before + 5);
        assert_eq!(app.main_chat().last_message_text(), "response b");
        assert_eq!(app.status, Status::Idle);
    }
}

/// What the turn took in is saved only after the stop was answered.
fn stop_before_the_records(app: &mut App, last_run: u64) {
    app.stopped(last_run + 1, true);
}

fn shown_from(app: &mut App, start: usize) -> Vec<String> {
    let chat = app.main_chat();
    (start..chat.message_count())
        .map(|index| chat.message_at(index).unwrap().text.clone())
        .collect()
}

/// The cancelled run reports a message that had joined it only after the
/// cancel, when the next prompt may be on screen already.
#[test_case(false, &[FIRST, JOINED, CANCELLED_TEXT, NEXT]; "above_the_notice")]
#[test_case(true, &[FIRST, JOINED]; "not_twice_after_a_reload")]
fn a_message_that_joined_a_cancelled_run_is_shown(reloaded: bool, expected: &[&str]) {
    const RUN_ID: u64 = 7;
    let mut app = test_app();
    observe_root_presentation(&mut app, RUN_ID);
    let consumed = |text: &str, already_displayed| {
        agent_msg_with_run_id(
            AgentEvent::QueueItemConsumed {
                text: text.into(),
                images: Vec::new(),
                mcp_startup_notice: None,
                already_displayed,
            },
            RUN_ID,
        )
    };
    app.run_id = RUN_ID;
    let before = app.main_chat().message_count();
    app.main_chat().show_sent(FIRST.into(), Vec::new(), 1);
    app.update(consumed(FIRST, true));
    stop_before_the_records(&mut app, RUN_ID);
    app.main_chat().show_sent(NEXT.into(), Vec::new(), 1);
    if reloaded {
        app.redraw_session();
    }

    app.update(consumed(JOINED, false));

    assert_eq!(
        shown_from(&mut app, if reloaded { 0 } else { before }),
        expected
    );
    assert_eq!(app.status, Status::Idle);
}

#[test_case(false; "complete")]
#[test_case(true; "cancel")]
fn explicit_root_presentation_after_prior_ui_turn(cancel: bool) {
    const RUN_ID: u64 = 7;
    const RESPONSE: &str = "explicit response";
    let mut app = test_app();
    app.run_id = RUN_ID - 1;
    observe_root_presentation(&mut app, RUN_ID);
    app.status = Status::Idle;
    app.update(agent_msg_with_run_id(
        AgentEvent::QueueItemConsumed {
            text: "explicit input".into(),
            images: Vec::new(),
            mcp_startup_notice: None,
            already_displayed: false,
        },
        RUN_ID,
    ));
    assert_eq!(app.status, Status::Streaming);
    app.update(agent_msg_with_run_id(
        AgentEvent::TextDelta {
            text: RESPONSE.into(),
        },
        RUN_ID,
    ));
    if cancel {
        let actions = app.handle_cancel();
        assert!(
            actions
                .iter()
                .any(|action| matches!(action, Action::CancelAgent))
        );
        let agent = app.selected_agent_id().unwrap();
        hear_the_stop(&mut app, agent);
        app.stand_in_stops();
        assert_eq!(app.queue.current_run_id(), Some(RUN_ID + 1));
        observe_root_presentation(&mut app, RUN_ID + 2);
        app.update(agent_msg_with_run_id(
            AgentEvent::QueueItemConsumed {
                text: "after cancel".into(),
                images: Vec::new(),
                mcp_startup_notice: None,
                already_displayed: false,
            },
            RUN_ID + 2,
        ));
        assert_eq!(app.run_id, RUN_ID + 2);
        assert_eq!(app.status, Status::Streaming);
        app.update(agent_msg_with_run_id(
            AgentEvent::TextDelta {
                text: RESPONSE.into(),
            },
            RUN_ID + 2,
        ));
        app.update(agent_msg_with_run_id(done(), RUN_ID + 2));
        assert_eq!(app.status, Status::Idle);
        assert_eq!(app.main_chat().last_message_text(), RESPONSE);
    } else {
        app.update(agent_msg_with_run_id(done(), RUN_ID));
        assert_eq!(app.status, Status::Idle);
        assert_eq!(app.main_chat().last_message_text(), RESPONSE);
    }
}

#[test_case("/compact" ; "slash_command")]
#[test_case("exit" ; "exit_keyword")]
#[test_case("!ls" ; "shell_prefix")]
fn submit_prompt_never_interprets_text(text: &str) {
    let mut app = test_app();
    assert!(
        matches!(app.submit_prompt(queued_msg(text)), SubmitOutcome::Started),
        "raw prompt must start the agent"
    );
    assert_eq!(root_submissions(&app), [text]);
}

#[test_case(test_app as fn() -> App, "   ", crate::app::queue::EMPTY_PROMPT_ERR ; "blank_text")]
fn submit_prompt_rejects(mk: fn() -> App, text: &str, expected: &str) {
    let mut app = mk();
    match app.submit_prompt(queued_msg(text)) {
        SubmitOutcome::Rejected(e) => assert_eq!(e, expected),
        _ => panic!("expected rejection"),
    }
}

#[test_case(open_tasks_picker as fn(&mut App) ; "task_picker")]
#[test_case(open_help                         ; "help_modal")]
#[test_case(open_search                       ; "search_modal")]
#[test_case(focus_queue                       ; "queue_focus")]
fn overlay_blocks_ctrl_shortcuts(setup: fn(&mut App)) {
    let mut app = app_with_subagent();
    setup(&mut app);
    let before = app.active_chat;
    let scroll_before = app.chats[app.active_chat].scroll_top();

    for k in OVERLAY_BLOCKED_KEYS {
        app.update(Msg::Key(*k));
    }

    assert_eq!(
        app.active_chat, before,
        "active_chat changed through overlay"
    );
    assert_eq!(
        app.chats[app.active_chat].scroll_top(),
        scroll_before,
        "scroll changed through overlay"
    );
}

#[test]
fn cancel_clears_pending_input() {
    let mut app = streaming_app();
    let answer = register_root_answer(&mut app);
    ask(
        &mut app,
        AgentEvent::AuthRequired { ask: answer.key() },
        None,
    );
    cancel_app(&mut app);
    assert_eq!(answer_of(&app, &answer), None);
    give_up(&mut app, answer);
    assert!(app.pending_auth.is_empty());
}

#[test]
fn ctrl_c_while_streaming_cancels_instead_of_quitting() {
    let mut app = streaming_app();
    let cancelled_run = app.run_id;

    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert!(matches!(&actions[0], Action::CancelAgent));
    let agent = app.selected_agent_id().unwrap();
    hear_the_stop(&mut app, agent);
    assert!(app.run_id > cancelled_run);
    assert_eq!(app.status, Status::Idle);
    assert_ne!(app.exit_request, ExitRequest::Success);
}

#[test]
fn ctrl_q_pops_newest_visible_item() {
    let mut app = app_with_queued_message();
    app.queue_and_notify(queued_msg("second"));
    app.queue_and_notify(queued_msg("third"));
    app.queue.set_focus_at(1);

    app.update(Msg::Key(kb::POP_QUEUE.to_key_event()));

    assert_eq!(app.queue.len(), 2);
    assert_eq!(
        app.queue
            .panel_entries()
            .iter()
            .map(|entry| entry.text.as_str())
            .collect::<Vec<_>>(),
        ["queued", "second"]
    );
    assert_eq!(
        app.queue.focus(),
        Some(1),
        "focus follows the retained newest item"
    );
}

#[test]
fn stale_events_ignored_after_run_id_increment() {
    let mut app = streaming_app();

    cancel_app(&mut app);
    let current_run = app.run_id;
    type_and_submit(&mut app, "new prompt");
    let active_run = app.run_id;

    app.update(agent_msg_with_run_id(
        AgentEvent::TextDelta {
            text: "stale text".into(),
        },
        current_run,
    ));
    assert_eq!(app.chats[0].last_message_text(), "new prompt");

    app.update(agent_msg_with_run_id(
        AgentEvent::TextDelta {
            text: "new text".into(),
        },
        active_run,
    ));
    app.chats[0].settle();
    assert_eq!(app.chats[0].last_message_text(), "new text");
}

#[test_case(
    |_: &mut App| {},
    &[KeybindContext::General, KeybindContext::Editing],
    &[KeybindContext::Streaming]
    ; "idle"
)]
#[test_case(
    |app: &mut App| { *app = streaming_app(); },
    &[KeybindContext::General, KeybindContext::Streaming, KeybindContext::Editing],
    &[]
    ; "streaming"
)]
#[test_case(
    |app: &mut App| { set_root_mode(app, Mode::Plan); app.state.plan = PlanState::Drafting("test-plan.md".into()); app.plan_form.on_plan_ready(); },
    &[KeybindContext::FormInput],
    &[KeybindContext::Editing]
    ; "plan_form"
)]
#[test_case(
    |app: &mut App| { app.status = Status::Streaming; app.run_id = 1; app.queue_and_notify(queued_msg("q")); app.queue.set_focus_at(0); },
    &[KeybindContext::QueueFocus],
    &[KeybindContext::Editing]
    ; "queue_focus"
)]
#[test_case(
    |app: &mut App| { open_tasks_picker(app); },
    &[KeybindContext::TaskPicker],
    &[KeybindContext::Editing]
    ; "task_picker"
)]
fn active_contexts(setup: fn(&mut App), expected: &[KeybindContext], absent: &[KeybindContext]) {
    let mut app = test_app();
    setup(&mut app);
    let contexts = app.active_keybind_contexts();
    for ctx in expected {
        assert!(contexts.contains(ctx), "{ctx:?} should be present");
    }
    for ctx in absent {
        assert!(!contexts.contains(ctx), "{ctx:?} should be absent");
    }
}

#[test]
fn submit_exit_quits() {
    let mut app = test_app();
    let actions = app.handle_submit(Submission {
        text: "exit".into(),
        images: vec![],
    });
    assert_eq!(app.exit_request, ExitRequest::Success);
    assert!(matches!(actions.as_slice(), [Action::ManualExit]));
}

#[test_case(false ; "main")]
#[test_case(true ; "child")]
fn focused_retry_tracks_only_target_until_request_progress(child: bool) {
    let mut app = streaming_app();
    let target = if child {
        let (target, _) = spawn_input_child(&mut app, TASK_ID, "research");
        app.active_chat = 1;
        bind_actor_target(&app, target.clone());
        Some(target)
    } else {
        None
    };
    let info = target
        .as_ref()
        .map(|target| subagent_info_for_agent(target.id(), TASK_ID, "research"));
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::Retry {
            attempt: 1,
            message: RETRY_MESSAGE.into(),
            delay_ms: RETRY_DELAY.as_millis() as u64,
        },
        subagent: info.clone(),
        identity: Some(work_identity(app.run_id)),
    })));
    assert_eq!(
        app.chats[app.active_chat]
            .retry_info
            .as_ref()
            .unwrap()
            .message,
        RETRY_MESSAGE
    );
    if child {
        assert!(app.chats[0].retry_info.is_none());
    }
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TextDelta {
            text: "request resumed".into(),
        },
        subagent: info,
        identity: Some(work_identity(app.run_id)),
    })));
    assert!(app.chats[app.active_chat].retry_info.is_none());
}

#[test]
fn retry_clears_in_progress_tools() {
    let mut app = streaming_app();
    app.update(agent_msg(AgentEvent::ToolPending {
        call: "t1".into(),
        name: "bash".into(),
    }));
    assert_eq!(app.chats[0].in_progress_count(), 1);

    app.update(agent_msg(AgentEvent::Retry {
        attempt: 1,
        message: "overloaded".into(),
        delay_ms: 1000,
    }));
    assert_eq!(app.chats[0].in_progress_count(), 0);
    assert!(app.chats[0].retry_info.is_some());
}

/// What was typed is a message for later, which nobody got yet.
#[test_case("" ; "bare_enter")]
#[test_case("typed" ; "typed_text_then_enter")]
fn auth_retry_sends_empty_answer(typed: &str) {
    let mut app = streaming_app();
    let answer = register_root_answer(&mut app);
    ask(
        &mut app,
        AgentEvent::AuthRequired { ask: answer.key() },
        None,
    );
    assert_eq!(app.pending_auth.front(), Some(&shown_key(&answer)));

    let actions = type_and_submit(&mut app, typed);
    assert!(actions.is_empty());
    assert!(app.pending_auth.is_empty());
    assert_eq!(answer_of(&app, &answer).unwrap(), "");
    assert_eq!(app.input_box.buffer.value(), typed);
}

#[test]
fn concurrent_auth_retries_route_distinct_keys_in_order() {
    let mut app = app_with_subagent_id("sub1");
    let root = register_root_answer(&mut app);
    let child_id = app.chats[1].agent_id.unwrap();
    let child = register_answer(&app, child_id);
    let other_child_ask = register_answer(&app, child_id);
    let info = subagent_info("sub1", "research");
    ask(
        &mut app,
        AgentEvent::AuthRequired { ask: child.key() },
        Some(info.clone()),
    );

    assert_eq!(app.chats[1].last_message_text(), AUTH_EXPIRED_MSG);
    assert_eq!(app.chats[0].last_message_text(), AUTH_EXPIRED_MSG);
    ask(&mut app, AgentEvent::AuthRequired { ask: root.key() }, None);
    for key in [child.key(), other_child_ask.key()] {
        let event = AgentEvent::AuthRequired { ask: key };
        ask(&mut app, event, Some(info.clone()));
    }

    for answer in [&child, &root, &other_child_ask] {
        assert!(app.awaiting_input());
        assert!(app.press_enter().is_empty());
        assert_eq!(answer_of(&app, answer).unwrap(), "");
    }
    assert!(!app.awaiting_input());
}

/// Whether an agent still waits decides, not the run on screen.
#[test_case(true ; "still_waiting")]
#[test_case(false ; "given_up")]
fn an_ask_of_an_earlier_run_shows_while_its_agent_waits(waiting: bool) {
    let mut app = test_app();
    app.status = Status::Streaming;
    app.run_id = 2;
    let answer = register_root_answer(&mut app);
    let event = AgentEvent::AuthRequired { ask: answer.key() };
    let answer = waiting.then_some(answer);
    let count_before = app.chats[0].message_count();
    ask(&mut app, event, None);
    assert_eq!(app.pending_auth.len(), usize::from(waiting));
    assert_eq!(app.chats[0].message_count() > count_before, waiting);
    assert!(answer.is_none_or(|answer| answer.is_empty()));
}

/// Output that mutates a segment already on screen, rather than appending a
/// new one, still has to be searchable. A `!` shell command does exactly this
/// and never sets `Status::Streaming`, so the status is no guide to staleness.
#[test]
fn search_reaches_output_that_lands_in_an_existing_segment() {
    const LATE_TEXT: &str = "zzarrived";

    let mut app = test_app();
    app.run_id = 1;
    app.update(agent_msg(tool_start("tool-1", "bash")));
    rendered(&mut app);
    app.update(Msg::Key(kb::SEARCH.to_key_event()));

    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: "tool-1".into(),
        tool: "bash".into(),
        output: ToolOutput::Plain(LATE_TEXT.into()),
        is_error: false,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    }))));
    rendered(&mut app);
    for c in LATE_TEXT.chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }

    assert!(
        app.screen.search.current_row().is_some(),
        "search must see output that landed in a segment opened before it"
    );
}

/// The messages that close a turn out land after the status has already left
/// `Streaming`, so both statuses have to reach a freshly appended segment.
#[test_case(Status::Streaming ; "mid_turn")]
#[test_case(Status::Idle      ; "after_the_turn_ended")]
fn search_reaches_output_that_lands_while_the_modal_is_open(status: Status) {
    // Nothing else in the transcript holds this string, so a hit can only come
    // from a corpus rebuilt after the modal opened.
    const LATE_TEXT: &str = "zzarrived";

    let mut app = test_app();
    app.status = status;
    app.update(Msg::Key(kb::SEARCH.to_key_event()));

    app.active_chat().push(DisplayMessage::new(
        DisplayRole::Assistant,
        LATE_TEXT.into(),
    ));
    rendered(&mut app);
    for c in LATE_TEXT.chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }

    assert!(
        app.screen.search.current_row().is_some(),
        "search must see the message that arrived after the modal opened"
    );
}

/// What a hook made of the output comes after the cancel, when the run it is about
/// is over. It takes the place of what the call drew. Without a hook that stays above it.
#[test_case(false, true; "outermost")]
#[test_case(true, true; "in_a_batch")]
#[test_case(false, false; "without_a_hook")]
fn what_a_hook_left_after_the_cancel_replaces_the_body(nested: bool, hooked: bool) {
    const LEFT: &str = "key=[hidden]";
    let mut app = streaming_app();
    let run = app.run_id;
    let outer = CallRef::outermost("outer");
    let call = if nested {
        let batch = tool_start_with(&outer, BATCH_TOOL_NAME, Some(ChildCalls::Result));
        app.update(agent_msg_with_run_id(batch, run));
        outer.child("inner".into())
    } else {
        outer
    };
    let (body, events) = secret_drawn_by(&call);
    for event in events {
        app.update(agent_msg_with_run_id(event, run));
    }
    let _ = app.tick_at(Instant::now());
    assert!(rendered(&mut app).contains(DRAWN_SECRET));

    cancel_app(&mut app);
    if hooked {
        let cleared = AgentEvent::ToolBodyCleared { call: call.clone() };
        app.update(agent_msg_with_run_id(cleared, run));
        body.append(SnapshotLine::plain(DRAWN_SECRET.into()));
    }
    let done = ToolDoneEvent::failed(call, BASH_TOOL_NAME, LEFT);
    app.update(agent_msg_with_run_id(
        AgentEvent::ToolDone(Box::new(done)),
        run,
    ));
    let _ = app.tick_at(Instant::now());

    let screen = rendered(&mut app);
    assert_eq!(screen.contains(DRAWN_SECRET), !hooked, "{screen}");
    assert!(screen.contains(LEFT), "{screen}");
}

/// How it ended is news of the run that the user stopped.
#[test]
fn a_call_draws_its_end_after_the_cancel() {
    const PRINTED: &str = "printed";
    const CUT: &str = "cut short";
    let mut app = streaming_app();
    let run = app.run_id;
    let call = CallRef::outermost("call");
    app.update(agent_msg_with_run_id(
        tool_start_with(&call, BASH_TOOL_NAME, None),
        run,
    ));
    let snapshot = |lines: &[&str]| AgentEvent::ToolSnapshot {
        call: call.clone(),
        snapshot: BufferSnapshot::plain_text(lines.join("\n")),
        theme_gen: None,
    };
    app.update(agent_msg_with_run_id(snapshot(&[PRINTED]), run));
    cancel_app(&mut app);
    app.update(agent_msg_with_run_id(snapshot(&[PRINTED, CUT]), run));
    let done = ToolDoneEvent::failed(call.clone(), BASH_TOOL_NAME, format!("{PRINTED}\n{CUT}"));
    app.update(agent_msg_with_run_id(
        AgentEvent::ToolDone(Box::new(done)),
        run,
    ));
    let screen = rendered(&mut app);
    assert_eq!(screen.matches(PRINTED).count(), 1, "{screen}");
    assert_eq!(screen.matches(CUT).count(), 1, "{screen}");
}

#[test_case(done(); "stale_done")]
#[test_case(AgentEvent::ControlError { message: "timeout".into() }; "stale_error")]
fn stale_terminal_does_not_change_cancelled_turn_projection(event: AgentEvent) {
    let mut app = streaming_app_with_history();
    let before = app.typed_journal();
    let old_run_id = app.run_id;
    cancel_app(&mut app);
    assert_ne!(app.run_id, old_run_id);

    app.update(agent_msg_with_run_id(event, old_run_id));
    app.follow_saved();
    assert!(Arc::ptr_eq(&before, &app.typed_journal()));
    assert_eq!(before.root_history().unwrap().messages.len(), 2);
}

/// The projection has the message once it is whole, so its beginning may not
/// stay behind when everything is drawn anew.
#[test]
fn text_that_streamed_in_before_a_redraw_does_not_come_again() {
    const BEGINNING: &str = "cut off in the middle";
    let mut app = streaming_app();
    app.update(agent_msg(AgentEvent::TextDelta {
        text: BEGINNING.into(),
    }));
    app.redraw_session();
    app.stand_in_answers(&assistant_text(BEGINNING));
    let chat = app.main_chat();
    chat.settle();
    let shown = chat.messages().iter();
    let shown = shown.filter(|message| message.text.contains(BEGINNING));
    assert_eq!(shown.count(), 1);
}

const HALF: &str = "half an ans";

fn writes_half() -> App {
    let mut app = streaming_app();
    app.update(agent_msg(AgentEvent::TextDelta { text: HALF.into() }));
    app
}

/// Nobody goes on with it, so it is a row, and nothing has to be painted again and again.
#[test]
fn half_an_answer_stands_above_the_reason_why_it_ended() {
    let mut app = writes_half();
    app.worker_lost();
    let rows = app.chats[0].messages();
    assert_eq!(rows[rows.len() - 2].text, HALF);
    assert_eq!(rows.last().unwrap().role, DisplayRole::Error);
    assert!(app.chats[0].streaming_text_is_empty());
    assert_eq!(app.chats[0].cadence(), Cadence::IDLE);
}

/// A compaction leaves none, nor does a turn that ended before the worker heard of the stop.
#[test_case(TurnStatus::Compacting ; "at_once")]
#[test_case(TurnStatus::Running ; "once_the_agent_rests")]
fn a_stop_without_a_record_stays_in_front_of_what_comes_later(status: TurnStatus) {
    let mut app = streaming_app();
    app.update(agent_msg(AgentEvent::QueueItemConsumed {
        text: HALF.into(),
        images: Vec::new(),
        mcp_startup_notice: None,
        already_displayed: false,
    }));
    app.stand_in_stands(status, app.run_id);
    cancel_app(&mut app);
    assert_eq!(app.chats[0].last_message_text(), CANCELLED_TEXT);
    if status == TurnStatus::Running {
        app.stand_in_stands(TurnStatus::Idle, app.run_id);
    }
    const LATER: &str = "comes later";
    app.update(agent_msg(AgentEvent::Post(Post {
        text: LATER.into(),
        level: PostLevel::Info,
        agent: None,
    })));
    assert_eq!(app.chats[0].last_message_text(), LATER);
}

#[test]
fn a_call_that_ends_before_its_record_comes_is_drawn_once() {
    let mut app = streaming_app();
    let call = CallRef::outermost("call");
    app.stand_in_is_late();
    app.update(agent_msg(tool_start_with(&call, BASH_TOOL_NAME, None)));
    let done = ToolDoneEvent::failed(call, BASH_TOOL_NAME, HALF);
    app.update(agent_msg(AgentEvent::ToolDone(Box::new(done))));
    app.stand_in_catches_up();
    assert_eq!(app.chats[0].in_progress_count(), 0);
    let screen = rendered(&mut app);
    assert_eq!(screen.matches(HALF).count(), 1, "{screen}");
}

#[test_case(cancel_app ; "stop")]
#[test_case(error_app ; "failure")]
fn nothing_is_processed_any_more_after_a(ends: fn(&mut App)) {
    const PROCESSING: &str = "Processing";
    let mut app = writes_half();
    app.update(agent_msg(AgentEvent::PromptProgress {
        processed: 40,
        total: 100,
        cache: 0,
    }));
    assert!(rendered(&mut app).contains(PROCESSING));
    ends(&mut app);
    assert!(!rendered(&mut app).contains(PROCESSING));
}

/// The last that was heard of the agent is that it works.
#[test]
fn a_tab_whose_worker_was_lost_in_a_turn_can_be_left() {
    let mut app = streaming_app();
    app.stand_in_stands(TurnStatus::Running, app.run_id);
    app.worker_lost();
    assert!(!app.chat_streaming(0), "nothing spins any more");
    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert!(
        matches!(actions[..], [Action::ManualExit]),
        "{:?}",
        app.exit_request
    );
}

/// The same with the chat of a subagent in front, which works too.
#[test]
fn a_lost_tab_with_a_subagent_in_front_can_be_left() {
    let mut app = streaming_app();
    app.stand_in_stands(TurnStatus::Running, app.run_id);
    let mut app = with_subagent(app, TASK_ID);
    app.run_builtin(BuiltinAction::NextChat);
    assert_eq!(app.active_chat, 1);
    app.worker_lost();
    let actions = app.update(Msg::Key(kb::QUIT.to_key_event()));
    assert!(
        matches!(actions[..], [Action::ManualExit]),
        "{:?}",
        app.exit_request
    );
}
