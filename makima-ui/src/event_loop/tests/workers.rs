//! Which worker a tab gets, what a lost one costs, and what a tab draws after
//! it missed events.

use std::convert::Infallible;

use makima_lua::session_host::Custody;
use makima_lua::{CloseReason, Frontend, Handover, Leaving, ServedWorker, Unanswered};
use test_case::test_case;

use super::views::spawn_child_chat;
use super::*;
use crate::app::late::Sent;
use crate::components::{Action, DisplayRole};
use crate::workers::WorkerProcess;
use crossterm::event::{KeyCode, KeyEvent};

const DRAFT: &str = "not sent yet";
const SENT: &str = "sent, and nobody has it";
const KILLED: &str = "killed by signal 9";
const NO_WORKER: &str = "init.lua is broken";
const MISSED: &str = "posted while the client was away";

/// Counts the workers that are started, with the model each is to fall back
/// on.
fn count_workers(event_loop: &mut EventLoop<'_>) -> flume::Receiver<Option<ModelId>> {
    let (started, workers) = flume::unbounded();
    let start = start_same_worker(&event_loop.ctx);
    event_loop.start_worker = Arc::new(move |beside| {
        started.send(beside.clone()).unwrap();
        start(beside)
    });
    workers
}

fn ask(event_loop: &mut EventLoop<'_>, request: SessionRequest) -> UiReply {
    let (reply_tx, reply) = flume::bounded(1);
    event_loop.handle_session_request(event_loop.focused, request, reply_tx);
    pump_until(event_loop, |_| !reply.is_empty());
    reply.recv().unwrap()
}

fn send_late(event_loop: &mut EventLoop<'_>, tab: usize) -> flume::Sender<Result<(), String>> {
    let (reply, late) = Unanswered::late_for_test();
    let sent = Sent {
        text: SENT.to_owned(),
        images: Vec::new(),
        is_delivered: false,
        chat: None,
    };
    let app = &mut event_loop.sessions[tab].app;
    app.once_taken(Err(late), sent, |_, _: Result<(), String>| {});
    reply
}

#[test]
fn leaving_waits_a_moment_for_what_was_sent() {
    with_event_loop(|event_loop| {
        assert!(!event_loop.is_still_sending());
        let reply = send_late(event_loop, 0);
        assert!(event_loop.is_still_sending());
        let notices = event_loop.sessions[0].app.notices();
        let says = |notice: &Notice| notice.text.contains(STILL_SENDING);
        assert!(notices.iter().any(says), "the user sees why");
        let until = event_loop.leaving_by.unwrap();
        assert!(until <= Instant::now() + SEND_TIMEOUT);
        // The worker never answers.
        event_loop.leaving_by = Some(Instant::now());
        assert!(!event_loop.is_still_sending());

        event_loop.leaving_by = None;
        reply.send(Ok(())).unwrap();
        assert!(event_loop.sessions[0].app.take_late_answers());
        assert!(!event_loop.is_still_sending());
    });
}

#[test]
fn a_stop_waits_the_same_moment_for_what_was_sent() {
    const REST_OF_THE_MOMENT: Duration = Duration::from_millis(100);
    with_event_loop(|event_loop| {
        let _reply = send_late(event_loop, 0);
        let until = Instant::now() + REST_OF_THE_MOMENT;
        event_loop.leaving_by = Some(until);
        let (_keys, input) = flume::unbounded();
        event_loop.input = InputReader::from_receiver(input);
        event_loop.stop.request_for_test();
        event_loop.run_until_exit().unwrap();
        assert!(Instant::now() >= until);
    });
}

/// The tab goes, and what was sent from it is in the other one.
#[test]
fn a_closed_tab_tells_what_it_did_not_send() {
    with_event_loop(|event_loop| {
        let _reply = send_late(event_loop, 0);
        assert!(!event_loop.blank_and_idle(0), "nothing takes this tab");
        let other = test_runtime(model_named("other-model"));
        let other = event_loop.push_runtime(other);
        event_loop.set_focused(other);
        let old = event_loop.remove_runtime(0);
        event_loop.close(old, CloseReason::Parked);
        let told = event_loop.sessions[0].app.last_notice().unwrap();
        assert!(told.contains(SENT), "{told}");
    });
}

#[test]
fn each_new_tab_has_a_worker_of_its_own() {
    with_event_loop(|event_loop| {
        let workers = count_workers(event_loop);
        let beside = event_loop.sessions[0].app.root_config().model.id.clone();

        let request = SessionRequest::New {
            prompt: None,
            focus: true,
        };
        ask(event_loop, request).unwrap();

        assert_eq!(event_loop.sessions.len(), 2);
        assert_eq!(workers.try_iter().collect::<Vec<_>>(), [Some(beside)]);
    });
}

/// What takes the place of a tab's session is opened by the worker that the
/// tab has.
#[test]
fn a_replaced_session_stays_in_its_worker() {
    with_event_loop(|event_loop| {
        let workers = count_workers(event_loop);
        let before = event_loop.sessions[0].id();

        event_loop.request_replacement(0, SessionReplacementKind::Reset);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].id() != before
        });

        assert!(workers.is_empty());
    });
}

/// It runs that session alone, and goes on with it.
#[test]
fn a_daemon_keeps_the_worker_of_a_replaced_session() {
    with_event_loop(|event_loop| {
        let workers = count_workers(event_loop);
        event_loop.sessions[0].ctx.worker.state().handover = Handover::Done;
        let before = event_loop.sessions[0].id();

        event_loop.request_replacement(0, SessionReplacementKind::Reset);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].id() != before
        });

        assert_eq!(workers.len(), 1);
    });
}

#[test]
fn a_session_of_a_daemon_is_neither_reloaded_nor_deleted() {
    with_event_loop(|event_loop| {
        let workers = count_workers(event_loop);
        event_loop.sessions[0].ctx.worker.state().handover = Handover::Done;
        event_loop.sessions[0].app.exit_request = ExitRequest::Reload;
        let id = event_loop.sessions[0].id().to_string();

        assert_eq!(event_loop.follow_reload(0), Reload::Refused);
        assert!(ask(event_loop, SessionRequest::Delete { id }).is_err());

        assert_eq!(event_loop.sessions[0].app.exit_request, ExitRequest::None);
        assert_eq!(event_loop.sessions.len(), 1);
        assert!(workers.is_empty());
    });
}

#[test]
fn a_tab_whose_worker_does_not_start_is_refused() {
    with_event_loop(|event_loop| {
        event_loop.start_worker = Arc::new(|_| Err(NO_WORKER.into()));
        let request = SessionRequest::New {
            prompt: None,
            focus: true,
        };
        assert_eq!(ask(event_loop, request), Err(NO_WORKER.into()));
        assert_eq!(event_loop.sessions.len(), 1);
    });
}

fn finish_reload(event_loop: &mut EventLoop<'_>, asked: usize) -> Reload {
    smol::block_on(poll_until(HANG_GUARD, || {
        let reload = event_loop.follow_reload(asked);
        (reload != Reload::Starting).then_some(reload)
    }))
    .unwrap()
}

/// The loop draws and reads keys meanwhile, however long a plugin takes to load.
#[test]
fn a_reload_does_not_hold_up_the_loop() {
    with_event_loop(|event_loop| {
        let start = start_same_worker(&event_loop.ctx);
        let (go, gate) = flume::bounded::<()>(0);
        event_loop.start_worker = Arc::new(move |beside| {
            let _ = gate.recv();
            start(beside)
        });

        assert_eq!(event_loop.follow_reload(0), Reload::Starting);
        assert_eq!(event_loop.follow_reload(0), Reload::Starting);
        // Another tab needs a worker too, so it starts over.
        push_blank(event_loop);
        assert_eq!(event_loop.follow_reload(0), Reload::Starting);
        drop(go);

        assert_eq!(finish_reload(event_loop, 0), Reload::Ready);
        assert_eq!(event_loop.reloaded.tabs.len(), 2);
    });
}

/// The config may have changed again by the next one.
#[test]
fn a_reload_that_was_called_off_starts_over() {
    with_event_loop(|event_loop| {
        let workers = count_workers(event_loop);
        event_loop.sessions[0].app.exit_request = ExitRequest::Reload;
        assert_eq!(event_loop.follow_reload(0), Reload::Starting);
        event_loop.forget_reload();
        assert_eq!(finish_reload(event_loop, 0), Reload::Ready);
        assert_eq!(workers.len(), 1);

        assert_eq!(event_loop.follow_reload(0), Reload::Starting);
        event_loop.sessions[0].app.clear_exit_request();
        event_loop.forget_reload();
        assert_eq!(finish_reload(event_loop, 0), Reload::Ready);
        assert_eq!(workers.len(), 3);
    });
}

/// A config that does not load any more leaves the running sessions alone.
#[test]
fn a_reload_without_new_workers_keeps_the_old_ones() {
    with_event_loop(|event_loop| {
        event_loop.start_worker = Arc::new(|_| Err(NO_WORKER.into()));
        event_loop.sessions[0].app.exit_request = ExitRequest::Reload;

        assert_eq!(finish_reload(event_loop, 0), Reload::Refused);

        let app = &event_loop.sessions[0].app;
        assert_eq!(app.exit_request, ExitRequest::None);
        assert!(app.last_notice().unwrap().contains(NO_WORKER));
        assert!(event_loop.sessions[0].quiescent());
    });
}

#[test]
fn a_reload_starts_a_worker_for_every_tab() {
    with_event_loop(|event_loop| {
        push_blank(event_loop);
        event_loop.focused = 1;
        let workers = count_workers(event_loop);

        assert_eq!(finish_reload(event_loop, 1), Reload::Ready);

        assert_eq!(workers.len(), 2);
        let ids: Vec<_> = event_loop.sessions.iter().map(SessionRuntime::id).collect();
        let Reloaded { tabs, focused } = &event_loop.reloaded;
        assert!(tabs.iter().map(|(shown, ..)| shown.id).eq(ids));
        assert_eq!(*focused, 1);
    });
}

/// A process that is over as soon as its worker let go of its clients.
struct Killed;

impl WorkerProcess for Killed {
    fn ended(&self) -> Option<String> {
        Some(KILLED.to_owned())
    }

    fn end(&self, _: Instant) -> bool {
        true
    }

    fn release(&self) {}
}

fn post(manager: &makima_agent::AgentManagerHandle, root: AgentId) {
    let post = makima_agent::Post {
        text: MISSED.into(),
        level: Default::default(),
        agent: None,
    };
    manager.journal().record_post(root, post);
}

/// The client is leaving by then, and goes on doing so.
#[test]
fn a_worker_that_goes_after_its_session_ended_is_no_news() {
    with_lost_worker(false, |event_loop| {
        let runtime = &mut event_loop.sessions[0];
        runtime.app.phase = Phase::Ended;
        runtime.ctx.worker.state().is_lost = false;
        assert!(!runtime.follow_worker());
        assert!(runtime.ctx.worker.state().is_lost);
        assert_eq!(runtime.app.phase, Phase::Ended);
    });
}

/// Puts a worker of its own behind the tabs of {harness}, which goes once {now}
/// closes. {gone} tells its client that the process is over.
fn serve(
    harness: &mut RuntimeHarness,
    custody: Arc<Custody>,
    now: flume::Receiver<Infallible>,
    gone: Option<flume::Receiver<Infallible>>,
) -> ServedWorker {
    let ctx = harness.ctx.as_mut().unwrap();
    let end = HostEnd::from(&harness._host).with_sessions(ctx.host().clone());
    let leaving = Leaving {
        alone_for: HANG_GUARD,
        now,
        custody,
    };
    let served = ServedWorker::start_until(end, leaving).unwrap();
    let frontend = Frontend::connect(served.address().clone(), "test", gone).unwrap();
    let port = frontend.port();
    ctx.lua_event_handle = port.knowing(harness._host.event_handle(), ctx.host().clone());
    ctx.worker = WorkerLink::new(frontend, Arc::new(Killed));
    served
}

#[test]
fn a_tab_is_resumable_although_a_daemon_keeps_one_of_the_same_title() {
    let mut daemons = RuntimeHarness::new();
    let custody = Arc::<Custody>::default();
    custody.owner_came();
    let (alive, now) = flume::bounded(0);
    let _served = serve(&mut daemons, custody, now, None);
    let kept = daemons.runtime(daemons.session());
    let title = kept.app.title();

    let own = RuntimeHarness::new();
    let mut session = own.session();
    session.push_message(Message::user("still here".into()));
    session.save(&own.ctx().storage).unwrap();
    let focused = own.runtime(session);
    let id = focused.id();
    assert_eq!(focused.app.title(), title);

    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut daemons, kept, &mut terminal);
    event_loop.focused = event_loop.push_runtime(focused);
    let report = event_loop.shutdown();
    drop(alive);

    assert_eq!(report.kept, [title]);
    assert_eq!(report.resumable().map(|(session, _)| session), Some(id));
}

/// Runs {test} on a tab whose worker was lost. Its session holds something.
fn with_lost_worker(exit_on_done: bool, test: impl FnOnce(&mut EventLoop<'_>)) {
    let mut harness = RuntimeHarness::new();
    let (alive, now) = flume::bounded(0);
    let (running, gone) = flume::bounded(0);
    let _served = serve(&mut harness, Arc::default(), now, Some(gone));
    let runtime = *smol::block_on(harness.ctx().open(OpenParams {
        session: OpenSession::New {
            model: None,
            id: None,
        },
        reason: OpenReason::Startup,
        in_place_of: None,
        beside: None,
        previous: None,
    }))
    .map_err(|refusal| refusal.message)
    .unwrap();
    let (manager, root) = runtime.handles.manager_and_root();
    post(&manager, root);
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    event_loop.sessions[0].app.exit_on_done = exit_on_done;
    let stored = poll_until(HANG_GUARD, || {
        let app = &mut event_loop.sessions[0].app;
        app.refresh_session_projection();
        app.state.projection.has_content().then_some(())
    });
    assert!(smol::block_on(stored).is_some());
    let _ = event_loop.tick();
    assert_eq!(event_loop.sessions[0].app.phase, Phase::Live);

    drop((running, alive));
    let lost = poll_until(HANG_GUARD, || {
        let _ = event_loop.tick();
        matches!(event_loop.sessions[0].app.phase, Phase::WorkerLost { .. }).then_some(())
    });
    assert!(smol::block_on(lost).is_some(), "nobody noticed");
    test(&mut event_loop);
}

#[test_case(""; "nothing typed")]
#[test_case(DRAFT; "with a draft")]
fn a_lost_worker_is_told_and_replaced_only_on_request(typed: &str) {
    with_lost_worker(false, |event_loop| {
        let app = &mut event_loop.sessions[0].app;
        assert!(app.chats[0].last_message_text().contains(KILLED));
        assert_eq!(app.chats[0].last_message_role(), Some(&DisplayRole::Error));
        assert_eq!(app.exit_request, ExitRequest::None);
        let workers = count_workers(event_loop);
        let _ = event_loop.tick();
        assert!(workers.is_empty(), "nothing starts by itself");

        let app = &mut event_loop.sessions[0].app;
        let enter = KeyEvent::from(KeyCode::Enter);
        app.input_box.set_input(typed.into());
        let actions = app.update(Msg::Key(enter));
        assert!(matches!(actions[..], [Action::RestartWorker]));
        assert_eq!(app.input_box.buffer.value(), typed);
        event_loop.dispatch(0, actions);
        assert!(workers.recv_timeout(HANG_GUARD).is_ok());
    });
}

/// It would stay in the transcript, one more row for each press.
#[test]
fn a_hint_is_not_written_down_when_the_worker_is_gone() {
    const PROBLEM: &str = "the disk is full";
    with_lost_worker(false, |event_loop| {
        let app = &mut event_loop.sessions[0].app;
        app.update(Msg::Key(KeyEvent::from(KeyCode::Esc)));
        assert!(app.chats[0].last_message_text().contains(KILLED));
        app.notify(Notice::error(PROBLEM));
        assert!(app.chats[0].last_message_text().contains(PROBLEM));
    });
}

/// No worker is there that could draw a toast.
#[test]
fn a_restart_that_fails_says_so_in_the_transcript() {
    with_lost_worker(false, |event_loop| {
        event_loop.start_worker = Arc::new(|_| Err(NO_WORKER.into()));
        let app = &mut event_loop.sessions[0].app;
        let actions = app.update(Msg::Key(KeyEvent::from(KeyCode::Enter)));
        event_loop.dispatch(0, actions);
        pump_until(event_loop, |event_loop| {
            let chat = &event_loop.sessions[0].app.chats[0];
            chat.last_message_text().contains(NO_WORKER)
        });
    });
}

/// The worker saved a post, and was gone before the tab heard of it.
#[test]
fn a_restarted_tab_that_looks_blank_goes_on_with_its_session() {
    with_event_loop(|event_loop| {
        let runtime = &event_loop.sessions[0];
        let (before, id) = (runtime.generation, runtime.id());
        let (manager, root) = runtime.handles.manager_and_root();
        post(&manager, root);
        assert!(!runtime.app.state.projection.has_content());

        event_loop.request_replacement(0, SessionReplacementKind::Restarted);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].generation != before
        });

        let runtime = &event_loop.sessions[0];
        assert_eq!(runtime.id(), id);
        assert!(runtime.app.state.projection.has_content());
    });
}

/// No store has a session without content, so the client brings it along.
#[test]
fn a_restarted_tab_that_was_never_saved_goes_on_as_it_was() {
    with_event_loop(|event_loop| {
        let runtime = &mut event_loop.sessions[0];
        let (before, id) = (runtime.generation, runtime.id());
        runtime.app.input_box.set_input(DRAFT.into());
        runtime.app.persist_input();
        let kept = poll_until(HANG_GUARD, || {
            runtime.app.refresh_session_projection();
            runtime.app.state.projection.has_drafts().then_some(())
        });
        assert!(smol::block_on(kept).is_some());
        runtime.host.release_for_test(id);

        event_loop.request_replacement(0, SessionReplacementKind::Restarted);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].generation != before
        });

        let runtime = &event_loop.sessions[0];
        assert_eq!(runtime.id(), id);
        assert_eq!(runtime.app.input_box.buffer.value(), DRAFT);
        assert!(AppSession::load(id, &event_loop.ctx.storage).is_err());
    });
}

/// Nobody is there to press a key.
#[test]
fn a_lost_worker_ends_an_exit_on_done_run_with_an_error() {
    with_lost_worker(true, |event_loop| {
        let app = &event_loop.sessions[0].app;
        assert_eq!(app.exit_request, ExitRequest::Error);
    });
}

/// Events that got lost with a connection are never sent again, so the tab
/// draws what the session holds. What the user typed and looks at stays.
#[test_case(false; "main chat")]
#[test_case(true; "child chat")]
fn a_tab_that_missed_events_draws_its_session_again(child: bool) {
    with_event_loop(|event_loop| {
        let shown = child.then(|| spawn_child_chat(event_loop));
        let chat = event_loop.sessions[0].app.active_chat;
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        post(&manager, root);
        let runtime = &mut event_loop.sessions[0];
        while runtime.handles.events.try_next().is_some() {}
        runtime.app.input_box.set_input(DRAFT.into());
        let posts = |app: &App| {
            let chat = &app.chats[0];
            let messages = (0..chat.message_count()).filter_map(|index| chat.message_at(index));
            messages
                .filter(|message| message.text.contains(MISSED))
                .count()
        };
        assert_eq!(posts(&runtime.app), 0);
        runtime.app.refresh_session_projection();

        for _ in 0..2 {
            event_loop
                .handle_wake(Wake::Resumed(0, Box::default()))
                .unwrap();
            let app = &event_loop.sessions[0].app;
            assert_eq!(posts(app), 1);
            assert_eq!(app.input_box.buffer.value(), DRAFT);
            assert_eq!(app.active_chat, chat);
            assert_eq!(app.chats[chat].agent_id, Some(shown.unwrap_or(root)));
        }
    });
}
