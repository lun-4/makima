use super::*;
use crate::app::DRAFT_CARRIED;
use crate::app::{Msg, Phase, REPLACEMENT_IN_PROGRESS};
use crate::components::input::Submission;
use crate::event_loop::lifecycle::RUNTIME_GONE_ERR;
use crate::event_loop::lock::{LOCK_LOST_MSG, SESSION_DELETED_MSG};
use crate::model_id;
use crate::text_buffer::markers::with_all_markers;
use makima_agent::journal::Draft;
use makima_agent::{ImageMediaType, ImageSource};
use test_case::test_case;

#[test]
fn a_blank_tab_prepares_its_saved_model_without_blocking_the_loop() {
    with_event_loop(|event_loop| {
        let (prepare, started, release) = gated_preparer(Arc::new(StubProvider));
        set_preparer(&event_loop.ctx, prepare);
        DefaultsStore::shared(&event_loop.ctx.storage)
            .record(Some(&model_id(PREPARED_MODEL)), None);
        guard_store(&event_loop.ctx.storage);
        let (reply_tx, reply_rx) = flume::bounded(1);
        let _ui = ForbidStoreCalls::on_this_thread();
        event_loop.handle_session_request(
            event_loop.focused,
            SessionRequest::New {
                prompt: None,
                focus: true,
            },
            reply_tx,
        );
        pump_until(event_loop, |_| !started.is_empty());
        started.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        let _ = event_loop.tick();
        assert!(reply_rx.is_empty());
        assert_eq!(event_loop.sessions.len(), 1);

        release.send(()).unwrap();
        pump_until(event_loop, |_| !reply_rx.is_empty());
        reply_rx.try_recv().unwrap().unwrap();
        assert_eq!(event_loop.sessions.len(), 2);
        assert_eq!(event_loop.focused, 1);
        assert_eq!(
            event_loop.sessions[1].app.root_config().model.id,
            model_id(PREPARED_MODEL)
        );
    });
}

#[test]
fn deleting_the_last_tab_prepares_its_replacement_without_blocking_the_loop() {
    with_event_loop(|event_loop| {
        let (prepare, started, release) = gated_preparer(Arc::new(StubProvider));
        set_preparer(&event_loop.ctx, prepare);
        DefaultsStore::shared(&event_loop.ctx.storage)
            .record(Some(&model_id(PREPARED_MODEL)), None);
        let deleted = event_loop.sessions[0].id();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(
            event_loop.focused,
            SessionRequest::Delete {
                id: deleted.to_string(),
            },
            reply_tx,
        );
        pump_until(event_loop, |_| !started.is_empty());
        started.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        let _ = event_loop.tick();
        assert!(reply_rx.is_empty());
        assert_eq!(event_loop.sessions[0].id(), deleted);

        release.send(()).unwrap();
        pump_until(event_loop, |_| !reply_rx.is_empty());
        reply_rx.try_recv().unwrap().unwrap();
        assert_eq!(event_loop.sessions.len(), 1);
        assert_ne!(event_loop.sessions[0].id(), deleted);
        assert_eq!(
            event_loop.sessions[0].app.root_config().model.id,
            model_id(PREPARED_MODEL)
        );
    });
}

/// Returns once nobody holds the lease of {id}: it closed.
fn wait_until_free(storage: &StateDir, id: MakimaId) {
    const NEVER_CLOSED: &str = "the session was not closed";
    smol::block_on(poll_until(HANG_GUARD, || {
        session_lock::claim(storage, &id).unwrap()
    }))
    .expect(NEVER_CLOSED);
}

/// Shutdown hands back a line for each session whose records were not
/// saved, open or still retiring, to print once the terminal is restored.
#[test_case(false; "open_tab")]
#[test_case(true; "retiring_tab")]
fn shutdown_reports_unsaved_records_for_after_the_tui(retiring: bool) {
    let (_unstick, stuck) = flume::bounded::<()>(0);
    let mut harness = RuntimeHarness::new();
    let runtime = harness.runtime(harness.session_with_message());
    let old = runtime.id();
    harness.ctx().host().stick_writer_for_test(old, stuck);
    let notice = format!("of session {old} were not saved");
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    if retiring {
        let new = event_loop
            .ctx
            .spawn_runtime(blank(&event_loop), None)
            .unwrap();
        replace_runtime(&mut event_loop, 0, new);
    }

    let report = event_loop.shutdown();

    assert_eq!(report.unsaved.len(), 1, "{:?}", report.unsaved);
    assert!(report.unsaved[0].contains(&notice), "{:?}", report.unsaved);
}

/// Checks that {runtime} says {notice}, takes no more work and leaves with an
/// error.
fn assert_stopped(runtime: &mut SessionRuntime, notice: &str) {
    const PROMPT: &str = "must not be admitted";
    let heard = poll_until(HANG_GUARD, || {
        runtime.app.hear_unshown();
        runtime.follow_end().then_some(())
    });
    assert!(smol::block_on(heard).is_some());
    assert_eq!(runtime.app.notices().last(), Some(&Notice::error(notice)));
    assert_eq!(runtime.app.exit_request, ExitRequest::Error);
    assert!(!runtime.quiescent());
    assert!(runtime.submit_text(PROMPT.into()).is_err());
}

/// A lease lost because another makima deleted the session says so, and
/// the exit offers no resume of it; one another process took over keeps the
/// lock-lost notice and the resume hint.
#[test_case(true; "deleted")]
#[test_case(false; "taken_over")]
fn lost_session_says_why_and_is_resumable_only_if_it_exists(deleted: bool) {
    let mut harness = RuntimeHarness::new();
    let storage = harness.ctx().storage.clone();
    let mut session = harness.session();
    session.push_message(Message::user("kept".into()));
    session.save(&storage).unwrap();
    let mut runtime = harness.runtime(session);
    let id = runtime.id();
    let other = SqliteStore::open(storage.path()).unwrap();
    let deleter = other.take_over_lease(&id.to_string(), FAKE_PID).unwrap();
    if deleted {
        other
            .delete_session(&id.to_string(), Some(&deleter))
            .unwrap();
    }

    harness.ctx().host().beat_for_test(id, |mut lease| {
        let beat = lease.heartbeat();
        (lease, beat)
    });

    let notice = if deleted {
        SESSION_DELETED_MSG
    } else {
        LOCK_LOST_MSG
    };
    assert_stopped(&mut runtime, notice);
    let mut terminal = test_tty();
    let report = event_loop_on(&mut harness, runtime, &mut terminal).shutdown();
    let resumable = report.resumable().map(|(session, _)| session);
    assert_eq!(resumable, (!deleted).then_some(id));
}

/// Holds the first lease claim made after it is installed, so a session
/// opening off the loop stays in flight; hands back that session's id once
/// the claim is entered, and a sender that lets the claim go on.
fn hold_next_claim(storage: &StateDir) -> (flume::Receiver<MakimaId>, flume::Sender<()>) {
    let (entered_tx, entered) = flume::bounded(1);
    let (release, released) = flume::bounded::<()>(1);
    let mut held = false;
    let store = GateStore::new(storage.store().unwrap(), move |call| {
        if let GateCall::Claim(id) = call
            && !held
        {
            held = true;
            entered_tx.send(id.parse().unwrap()).unwrap();
            released.recv().unwrap();
        }
        Ok(())
    });
    makima_storage::store::install(storage, Arc::new(store));
    (entered, release)
}

/// The target that puts a session in tab {idx}.
fn in_place(
    event_loop: &EventLoop<'_>,
    idx: usize,
    kind: Option<SessionReplacementKind>,
) -> (RuntimeTarget, flume::Receiver<UiReply>) {
    let (reply, replies) = flume::bounded(1);
    let runtime = event_loop.sessions[idx].generation;
    let target = RuntimeTarget {
        place: kind.map_or(Place::Blank(runtime), |kind| Place::Of(runtime, kind)),
        reply: Some(reply),
    };
    (target, replies)
}

fn new_tab(reply: flume::Sender<UiReply>) -> RuntimeTarget {
    RuntimeTarget {
        place: Place::NewTab,
        reply: Some(reply),
    }
}

fn saved_blank(event_loop: &EventLoop<'_>) -> MakimaId {
    let mut session = blank(event_loop);
    session.save(&event_loop.ctx.storage).unwrap();
    session.id
}

/// Opens, for the tab at {idx}, a new session with {draft} as an approved plan
/// does, and holds it at its lease claim.
fn open_held_implementation(
    event_loop: &mut EventLoop<'_>,
    idx: usize,
    draft: Option<&str>,
) -> (MakimaId, flume::Sender<()>, flume::Receiver<UiReply>) {
    let (entered, release) = hold_next_claim(&event_loop.ctx.storage);
    let mut session = blank(event_loop);
    if let Some(draft) = draft {
        session.meta.input_draft = Some(draft.into());
        session.set_parent(Some(ParentLink {
            session: event_loop.sessions[idx].id(),
            message: None,
        }));
    }
    let id = session.id;
    let provider = PreparedProvider {
        model: event_loop.ctx.model_slot.load().model.clone(),
        provider: Arc::new(StubProvider),
    };
    event_loop
        .ctx
        .host()
        .keep_linked_for_test(session, provider);
    let kind = SessionReplacementKind::Linked {
        id,
        draft: draft.unwrap_or_default().into(),
    };
    let (target, replies) = in_place(event_loop, idx, Some(kind));
    let params = OpenParams {
        session: OpenSession::Linked { id },
        ..stored(id)
    };
    event_loop.open_at(target, params);
    pump_until(event_loop, |_| !entered.is_empty());
    assert_eq!(entered.try_recv(), Ok(id));
    (id, release, replies)
}

/// A session opened to replace one whose tab closed meanwhile is closed
/// again, and nothing of it is left.
#[test]
fn replacement_opened_after_its_tab_closed_is_deleted() {
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let idx = push_blank(event_loop);
        let (opening, release, replies) = open_held_implementation(event_loop, idx, None);
        release_runtime(event_loop.remove_runtime(idx));
        release.send(()).unwrap();

        pump_until(event_loop, |_| !replies.is_empty());
        assert_eq!(replies.try_recv().unwrap(), Err(RUNTIME_GONE_ERR.into()));
        wait_until_free(&storage, opening);
        assert!(AppSession::load(opening, &storage).is_err());
    });
}

/// A session that was only to take a tab because it was blank opens as a tab
/// of its own when that one closed meanwhile.
#[test]
fn session_opened_after_its_blank_tab_closed_gets_a_tab() {
    with_event_loop(|event_loop| {
        let idx = push_blank(event_loop);
        let opening = saved_blank(event_loop);
        let (entered, release) = hold_next_claim(&event_loop.ctx.storage);
        let (target, replies) = in_place(event_loop, idx, None);
        event_loop.open_at(target, stored(opening));
        pump_until(event_loop, |_| !entered.is_empty());
        release_runtime(event_loop.remove_runtime(idx));
        release.send(()).unwrap();

        pump_until(event_loop, |_| !replies.is_empty());
        assert_eq!(replies.try_recv().unwrap(), Ok(json!(true)));
        assert_eq!(event_loop.position(opening), Some(event_loop.focused));
    });
}

/// A blank tab another replacement is already on its way to is not blank.
#[test]
fn tab_with_a_replacement_pending_is_not_blank() {
    with_event_loop(|event_loop| {
        assert!(event_loop.blank_and_idle(0));
        event_loop.sessions[0].app.phase.replace();
        assert!(!event_loop.blank_and_idle(0));
    });
}

/// A tab whose replacement joined an open already in flight takes input
/// again once that open lands elsewhere.
#[test]
fn replacement_joining_an_open_ends_its_hold_when_it_lands() {
    with_event_loop(|event_loop| {
        let id = saved_blank(event_loop);
        let (entered, release) = hold_next_claim(&event_loop.ctx.storage);
        let (reply, opened) = flume::bounded(1);
        event_loop.open_at(new_tab(reply), stored(id));
        pump_until(event_loop, |_| !entered.is_empty());
        event_loop.request_replacement(0, SessionReplacementKind::Planning { id });
        assert_ne!(event_loop.sessions[0].app.phase, Phase::Live);
        release.send(()).unwrap();

        pump_until(event_loop, |_| !opened.is_empty());
        assert_eq!(opened.try_recv().unwrap(), Ok(json!(true)));
        assert_eq!(event_loop.sessions[0].app.phase, Phase::Live);
    });
}

/// A replacement by a session another tab already shows focuses that tab
/// instead of opening the session twice.
#[test]
fn replacement_by_a_session_open_in_another_tab_focuses_it() {
    with_event_loop(|event_loop| {
        let idx = push_blank(event_loop);
        let id = event_loop.sessions[0].id();
        event_loop.set_focused(idx);

        event_loop.request_replacement(idx, SessionReplacementKind::Planning { id });

        assert_eq!(event_loop.focused, 0);
        assert!(event_loop.opening_sessions.is_empty());
        assert_eq!(event_loop.sessions[idx].app.phase, Phase::Live);
        assert_eq!(event_loop.sessions.len(), 2);
    });
}

/// A blank tab taken over by a session the user asked to focus is focused
/// once the session lands, even if the user moved away meanwhile.
#[test]
fn blank_tab_taken_by_a_focus_request_is_focused() {
    with_event_loop(|event_loop| {
        let idx = push_blank(event_loop);
        let opening = saved_blank(event_loop);
        let (entered, release) = hold_next_claim(&event_loop.ctx.storage);
        event_loop.set_focused(idx);
        let (reply, replies) = flume::bounded(1);
        event_loop.request_focus(opening, reply);
        pump_until(event_loop, |_| !entered.is_empty());
        event_loop.set_focused(0);
        release.send(()).unwrap();

        pump_until(event_loop, |_| !replies.is_empty());
        assert_eq!(replies.try_recv().unwrap(), Ok(json!(true)));
        assert_eq!(event_loop.position(opening), Some(idx));
        assert_eq!(event_loop.focused, idx);
    });
}

#[test]
fn second_open_of_a_session_in_flight_focuses_it() {
    with_event_loop(|event_loop| {
        let id = saved_blank(event_loop);
        let (entered, release) = hold_next_claim(&event_loop.ctx.storage);
        let [first, second] = [(); 2].map(|()| {
            let (reply, opened) = flume::bounded(1);
            event_loop.open_at(new_tab(reply), stored(id));
            pump_until(event_loop, |event_loop| {
                event_loop.opening_sessions.contains_key(&id)
            });
            opened
        });
        entered.recv_timeout(HANG_GUARD).unwrap();
        release.send(()).unwrap();

        pump_until(event_loop, |_| !first.is_empty() && !second.is_empty());
        assert_eq!(first.try_recv().unwrap(), Ok(json!(true)));
        assert_eq!(second.try_recv().unwrap(), Ok(json!(true)));
        let shown = event_loop.sessions.iter().filter(|rt| rt.id() == id);
        assert_eq!(shown.count(), 1);
        assert_eq!(event_loop.sessions[event_loop.focused].id(), id);
    });
}

/// A session that does not open can be asked for again, and its tab takes
/// input.
#[test]
fn refused_open_releases_its_session_and_tab() {
    with_event_loop(|event_loop| {
        let id = MakimaId::generate();
        event_loop.request_replacement(0, SessionReplacementKind::Planning { id });
        assert!(event_loop.opening_sessions.contains_key(&id));

        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.last_notice().is_some()
        });
        assert_eq!(event_loop.sessions[0].app.phase, Phase::Live);
        assert!(event_loop.opening_sessions.is_empty());
    });
}

/// A second reset while the first one opens is refused, and no empty session
/// is left behind.
#[test]
fn double_reset_leaves_no_orphan_session() {
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let cwd = event_loop.ctx.workspace_cwd.clone();
        let ended = event_loop.sessions[0].id();
        let (entered, release) = hold_next_claim(&storage);
        event_loop.request_replacement(0, SessionReplacementKind::Reset);
        event_loop.request_replacement(0, SessionReplacementKind::Reset);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.last_notice() == Some(REPLACEMENT_IN_PROGRESS)
        });
        pump_until(event_loop, |_| !entered.is_empty());
        release.send(()).unwrap();

        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].id() != ended
        });
        wait_until_free(&storage, ended);
        assert!(AppSession::list(&cwd, &storage).unwrap().is_empty());
    });
}

/// A prompt typed while the tab opens another session in its place is
/// refused and kept, then moves to the new session.
#[test]
fn prompt_typed_during_a_replacement_moves_to_the_new_session() {
    const DRAFT: &str = "typed while the tab was being replaced";
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let ended = event_loop.sessions[0].id();
        let (entered, release) = hold_next_claim(&storage);
        event_loop.request_replacement(0, SessionReplacementKind::Reset);
        pump_until(event_loop, |_| !entered.is_empty());
        let runtime = &mut event_loop.sessions[0];
        runtime.app.input_box.set_input(DRAFT.into());
        runtime.update(Msg::Key(crate::components::key(KeyCode::Enter)));
        assert_eq!(runtime.app.last_notice(), Some(REPLACEMENT_IN_PROGRESS));
        assert_eq!(runtime.app.input_box.buffer.value(), DRAFT);
        assert_eq!(
            runtime.submit_text(DRAFT.into()).err().as_deref(),
            Some(REPLACEMENT_IN_PROGRESS)
        );
        release.send(()).unwrap();

        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].id() != ended
        });
        let app = &event_loop.sessions[0].app;
        assert_eq!(app.input_box.buffer.value(), DRAFT);
        assert_eq!(app.last_notice(), Some(DRAFT_CARRIED));
    });
}

const SENT_BEFORE: &str = "a prompt sent before";
const TYPED: &str = "typed, not sent";

/// Puts {draft} in the input of the first tab, under the last sent prompt
/// when {recalled}, and replaces the session.
fn replace_over_draft(event_loop: &mut EventLoop<'_>, draft: Submission, recalled: bool) {
    let ended = event_loop.sessions[0].id();
    let input = &mut event_loop.sessions[0].app.input_box;
    input.record_and_discard(SENT_BEFORE.into());
    input.set_input(draft.text);
    input.buffer.move_to_end();
    draft
        .images
        .into_iter()
        .for_each(|image| input.attach_image(image));
    if recalled {
        input.history_up();
        assert!(input.buffer.value().starts_with(SENT_BEFORE));
    }
    event_loop.request_replacement(0, SessionReplacementKind::Reset);
    pump_until(event_loop, |event_loop| {
        event_loop.sessions[0].id() != ended
            && session_lock::held(&event_loop.ctx.storage, &ended).is_none()
    });
}

/// The history still has the prompt. The draft under it is what the old
/// session saves, and what moves to the new one.
#[test_case(TYPED ; "over_a_draft")]
#[test_case("" ; "over_an_empty_input")]
fn a_recalled_prompt_does_not_move_to_the_new_session(typed: &str) {
    with_event_loop(|event_loop| {
        let (old, _) = event_loop.sessions[0].handles.manager_and_root();
        let draft = Submission {
            text: typed.into(),
            images: Vec::new(),
        };

        replace_over_draft(event_loop, draft, true);

        let app = &event_loop.sessions[0].app;
        assert_eq!(app.input_box.buffer.value(), typed);
        assert_eq!(app.last_notice() == Some(DRAFT_CARRIED), !typed.is_empty());
        let saved = old.journal().projection();
        assert_eq!(saved.draft(None).map_or("", Draft::text), typed);
    });
}

/// No session saves the images of a draft, so one left behind is lost.
#[test_case(TYPED, false ; "with_text")]
#[test_case("", false ; "without_text")]
#[test_case(TYPED, true ; "under_a_recalled_prompt")]
#[test_case("", true ; "attached_for_a_recalled_prompt")]
fn the_images_of_a_draft_move_to_the_new_session(typed: &str, recalled: bool) {
    with_event_loop(|event_loop| {
        let draft = Submission {
            text: typed.into(),
            images: vec![ImageSource::new(ImageMediaType::Png, "image".into())],
        };

        replace_over_draft(event_loop, draft.clone(), recalled);

        let app = &event_loop.sessions[0].app;
        assert_eq!(app.last_notice(), Some(DRAFT_CARRIED));
        let marked = Submission {
            text: with_all_markers(draft.text, draft.images.len()),
            ..draft
        };
        assert!(app.input_box.current_submission() == Some(marked));
    });
}

/// The hold starts as soon as `/new` is accepted: Enter before the saved
/// defaults are even read keeps the prompt for the new session and starts
/// no turn in the one being replaced.
#[test]
fn enter_right_after_new_is_held_before_defaults_load() {
    const DRAFT: &str = "typed right after /new";
    with_event_loop(|event_loop| {
        let ended = event_loop.sessions[0].id();
        event_loop.request_replacement(0, SessionReplacementKind::Reset);
        let runtime = &mut event_loop.sessions[0];
        runtime.app.input_box.set_input(DRAFT.into());
        runtime.update(Msg::Key(crate::components::key(KeyCode::Enter)));
        assert_eq!(runtime.app.last_notice(), Some(REPLACEMENT_IN_PROGRESS));
        let (manager, root) = runtime.handles.manager_and_root();
        let snapshot = manager.actor(root).unwrap().snapshot();
        assert!(snapshot.active_turn.is_none());
        assert_eq!(snapshot.queued, 0);

        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].id() != ended
        });
        assert_eq!(event_loop.sessions[0].app.input_box.buffer.value(), DRAFT);
    });
}

/// The keys come in one write, as when the user types ahead while makima hangs.
#[test_case("/new", false ; "new")]
#[test_case("/clear", false ; "clear")]
#[test_case("/new", true ; "a_pasted_message")]
fn a_message_in_one_write_with_new_is_for_the_new_session(command: &str, is_pasted: bool) {
    const DRAFT: &str = "typed right behind it";
    with_event_loop(|event_loop| {
        let ended = event_loop.sessions[0].id();
        let press = |code| Event::Key(crate::components::key(code));
        let typed = |text: &str| -> Vec<Event> {
            let letters = text.chars().map(KeyCode::Char);
            letters.map(press).collect()
        };
        let message = match is_pasted {
            true => vec![Event::Paste(DRAFT.into())],
            false => typed(DRAFT),
        };
        let enter = || vec![press(KeyCode::Enter)];
        for event in [typed(command), enter(), message, enter()].concat() {
            event_loop.handle_input(event);
        }
        let runtime = &event_loop.sessions[0];
        assert_eq!(runtime.app.input_box.buffer.value(), DRAFT);
        let (manager, root) = runtime.handles.manager_and_root();
        let (actor, storage) = (manager.actor(root).unwrap(), event_loop.ctx.storage.clone());

        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].id() != ended
        });
        assert_eq!(event_loop.sessions[0].app.input_box.buffer.value(), DRAFT);
        let snapshot = actor.snapshot();
        assert!(snapshot.active_turn.is_none() && snapshot.queued == 0);
        drop((actor, manager));
        wait_until_free(&storage, ended);
        let saved = AppSession::list(&event_loop.ctx.workspace_cwd, &storage);
        assert!(saved.unwrap().is_empty(), "nothing was sent");
    });
}

#[derive(Clone, Copy)]
enum Interruption {
    Quit,
    TabClosed,
    LeaseLost,
}

/// A session carrying an approved plan's prompt is never deleted when its
/// open cannot finish: it is parked with its prompt and stays in the session
/// list.
#[test_case(Interruption::Quit; "quit")]
#[test_case(Interruption::TabClosed; "tab_closed")]
#[test_case(Interruption::LeaseLost; "lease_lost")]
fn opening_session_with_a_prompt_is_parked_not_deleted(interruption: Interruption) {
    const PROMPT: &str = "implement the approved plan";
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let idx = push_blank(event_loop);
        let (opening, release, replies) = open_held_implementation(event_loop, idx, Some(PROMPT));
        match interruption {
            Interruption::Quit => {}
            Interruption::TabClosed => release_runtime(event_loop.remove_runtime(idx)),
            Interruption::LeaseLost => {
                let runtime = &mut event_loop.sessions[idx];
                runtime.host.lose_lease_for_test(runtime.id(), false);
                assert_stopped(runtime, LOCK_LOST_MSG);
            }
        }
        release.send(()).unwrap();

        match interruption {
            Interruption::Quit => {
                smol::block_on(event_loop.ctx.lua_event_handle.shutdown()).unwrap();
            }
            Interruption::TabClosed | Interruption::LeaseLost => {
                pump_until(event_loop, |_| !replies.is_empty());
                assert!(replies.try_recv().unwrap().is_err());
            }
        }
        wait_until_free(&storage, opening);

        let parked = AppSession::load(opening, &storage).unwrap();
        assert_eq!(parked.meta.input_draft.as_deref(), Some(PROMPT));
    });
}
