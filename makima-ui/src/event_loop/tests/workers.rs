//! Which host a tab gets, what a lost one costs, and what a tab draws after it
//! missed events.

use std::convert::Infallible;

use makima_agent::BufferSnapshot;
use makima_lua::{CloseReason, Frontend, Leaving, Passed, ServedWorker};
use makima_protocol::acp::SESSION_PROMPT;
use makima_protocol::method::{SESSION_INPUT, SESSION_STATE};
use test_case::test_case;

use super::views::spawn_child_chat;
use super::*;
use crate::app::outbox::MOST_AT_ONCE;
use crate::app::outbox::test_support::FarEnd;
use crate::components::{Action, DisplayRole};
use crate::event_loop::TAB_STOPPED;
use crossterm::event::{KeyCode, KeyEvent};

const DRAFT: &str = "not sent yet";
const SENT: &str = "sent, and nobody has it";
const FAULT: &str = "stopped unexpectedly";
const NO_WORKER: &str = "init.lua is broken";
const MISSED: &str = "posted while the client was away";

/// Counts the hosts that are started, with the model each is to fall back on.
/// None runs yet.
fn count_workers(event_loop: &mut EventLoop<'_>) -> flume::Receiver<Option<ModelId>> {
    let (started, workers) = flume::unbounded();
    let start = start_same_worker(&event_loop.ctx);
    start_with(event_loop, move |beside| {
        started.send(beside.clone()).unwrap();
        start(beside)
    });
    workers
}

fn start_with(
    event_loop: &mut EventLoop<'_>,
    start: impl Fn(Option<ModelId>) -> Result<(TabCtx, Greeting), String> + Send + Sync + 'static,
) {
    event_loop.own = OwnWorker::new(Arc::new(start), None);
}

fn ask(event_loop: &mut EventLoop<'_>, request: SessionRequest) -> UiReply {
    let (reply_tx, reply) = flume::bounded(1);
    event_loop.handle_session_request(event_loop.focused, request, reply_tx);
    pump_until(event_loop, |_| !reply.is_empty());
    reply.recv().unwrap()
}

/// Something is on its way to a worker that does not answer.
fn send_late(event_loop: &mut EventLoop<'_>, tab: usize) -> FarEnd {
    let app = &mut event_loop.sessions[tab].app;
    let far_end = app.far_end();
    app.submit_text(app.agent_in(None), SENT.to_owned())
        .unwrap();
    far_end
}

#[test]
fn leaving_waits_a_moment_for_what_was_sent() {
    with_event_loop(|event_loop| {
        assert!(!event_loop.is_still_sending());
        let worker = send_late(event_loop, 0);
        let agent = event_loop.sessions[0].app.agent_in(None);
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
        worker.admits(worker.asked(SESSION_PROMPT).unwrap(), agent);
        assert!(event_loop.sessions[0].app.hear_lines());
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

/// One set of plugins and MCP servers, however many tabs there are. It starts
/// with the first that needs it: a makima that shows a thread of the daemon runs
/// nothing before.
#[test]
fn own_tabs_share_one_host_that_starts_with_the_first() {
    with_event_loop(|event_loop| {
        let workers = count_workers(event_loop);
        let beside = event_loop.sessions[0].app.root_config().model.id.clone();
        for tabs in 2..=3 {
            let request = SessionRequest::New {
                prompt: None,
                focus: true,
            };
            ask(event_loop, request).unwrap();
            assert_eq!(event_loop.sessions.len(), tabs);
        }
        let before = event_loop.sessions[0].id();
        event_loop.request_replacement(0, SessionReplacementKind::Reset);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].id() != before
        });
        assert_eq!(workers.try_iter().collect::<Vec<_>>(), [Some(beside)]);
    });
}

/// It runs that session alone, and goes on with it.
#[test]
fn a_daemon_keeps_the_worker_of_a_replaced_session() {
    with_event_loop(|event_loop| {
        let workers = count_workers(event_loop);
        event_loop.sessions[0].ctx.worker.state().is_daemons = true;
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
        event_loop.sessions[0].ctx.worker.state().is_daemons = true;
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
        start_with(event_loop, |_| Err(NO_WORKER.into()));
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
        start_with(event_loop, move |beside| {
            let _ = gate.recv();
            start(beside)
        });

        assert_eq!(event_loop.follow_reload(0), Reload::Starting);
        // The new host is for this tab too.
        push_blank(event_loop);
        assert_eq!(event_loop.follow_reload(0), Reload::Starting);
        drop(go);

        assert_eq!(finish_reload(event_loop, 0), Reload::Ready);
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
        start_with(event_loop, |_| Err(NO_WORKER.into()));
        event_loop.sessions[0].app.exit_request = ExitRequest::Reload;

        assert_eq!(finish_reload(event_loop, 0), Reload::Refused);

        let app = &event_loop.sessions[0].app;
        assert_eq!(app.exit_request, ExitRequest::None);
        assert!(app.last_notice().unwrap().contains(NO_WORKER));
        assert!(event_loop.sessions[0].quiescent());
    });
}

#[test]
fn a_reload_starts_one_host_for_all_tabs() {
    let mut harness = RuntimeHarness::new();
    let runtime = harness.runtime(harness.session());
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    push_blank(&mut event_loop);
    event_loop.focused = 1;
    let workers = count_workers(&mut event_loop);

    assert_eq!(finish_reload(&mut event_loop, 1), Reload::Ready);

    assert_eq!(workers.len(), 1);
    let ids: Vec<_> = event_loop.sessions.iter().map(SessionRuntime::id).collect();
    let Reloaded {
        host,
        tabs,
        focused,
    } = event_loop.shutdown().reloaded;
    assert!(host.is_some());
    assert!(tabs.iter().map(|shown| shown.id).eq(ids));
    assert_eq!(focused, 1);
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
    now: flume::Receiver<Infallible>,
    gone: Option<flume::Receiver<Infallible>>,
) -> ServedWorker {
    let ctx = harness.ctx.as_mut().unwrap();
    let end = HostEnd::from(&harness._host).with_sessions(ctx.host().clone());
    let leaving = Leaving {
        alone_for: HANG_GUARD,
        now,
    };
    let served = ServedWorker::start_until(end, leaving).unwrap();
    let frontend = Frontend::connect(served.address().clone(), "test", gone).unwrap();
    let port = frontend.port();
    ctx.lua_event_handle = port.knowing(harness._host.event_handle(), ctx.host().clone());
    ctx.worker = WorkerLink::new(frontend);
    served
}

#[test]
fn a_tab_is_resumable_although_a_daemon_keeps_one_of_the_same_title() {
    let mut daemons = RuntimeHarness::new();
    daemons.change_host(|ctx| ctx.is_daemons = true);
    let (alive, now) = flume::bounded(0);
    let _served = serve(&mut daemons, now, None);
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
    with_worker_lost_after(
        |event_loop| event_loop.sessions[0].app.exit_on_done = exit_on_done,
        test,
    );
}

fn with_worker_lost_after(
    prepare: impl FnOnce(&mut EventLoop<'_>),
    test: impl FnOnce(&mut EventLoop<'_>),
) {
    let mut harness = RuntimeHarness::new();
    let (alive, now) = flume::bounded(0);
    let (running, gone) = flume::bounded(0);
    let _served = serve(&mut harness, now, Some(gone));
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
    prepare(&mut event_loop);
    let stored = poll_until(HANG_GUARD, || {
        let app = &mut event_loop.sessions[0].app;
        app.hear_saved();
        app.saved().has_content().then_some(())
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
        assert!(app.chats[0].last_message_text().contains(FAULT));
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

#[test_case("exit"; "the word")]
#[test_case("/exit"; "the command")]
fn a_tab_without_its_worker_leaves(typed: &str) {
    with_lost_worker(false, |event_loop| {
        let app = &mut event_loop.sessions[0].app;
        app.input_box.set_input(typed.into());
        let actions = app.update(Msg::Key(KeyEvent::from(KeyCode::Enter)));
        assert!(matches!(actions[..], [Action::ManualExit]));
        assert_eq!(app.exit_request, ExitRequest::Success);
    });
}

/// The reason is in a transcript that nobody looks at.
#[test]
fn a_tab_that_stopped_is_told_on_screen() {
    with_worker_lost_after(
        |event_loop| {
            let other = event_loop.push_runtime(test_runtime(model_named("other-model")));
            event_loop.set_focused(other);
        },
        |event_loop| {
            let notices = event_loop.sessions[1].app.notices();
            assert!(
                notices
                    .iter()
                    .any(|notice| notice.text.contains(TAB_STOPPED)),
                "{notices:?}"
            );
        },
    );
}

/// The status of the tab goes from working to idle, as at the end of a turn.
#[test]
fn a_tab_that_stopped_in_a_turn_has_not_finished() {
    with_worker_lost_after(
        |event_loop| {
            let other = event_loop.push_runtime(test_runtime(model_named("other-model")));
            event_loop.set_focused(other);
            event_loop.sessions[0].app.status = Status::Streaming;
            event_loop.emit_status_changes();
        },
        |event_loop| {
            let lost = &mut event_loop.sessions[0];
            let status = SessionStatus::shown(&lost.app, false);
            assert!(status == SessionStatus::Idle);
            assert!(status == lost.last_status, "plugins hear that it finished");
            let is_queue_empty = lost.queue_is_empty();
            let told = lost
                .notifications
                .reconcile(None, status, is_queue_empty, false);
            assert_eq!(told, Some(Notification::error_completion()));
        },
    );
}

/// It would stay in the transcript, one more row for each press.
#[test]
fn a_hint_is_not_written_down_when_the_worker_is_gone() {
    const PROBLEM: &str = "the disk is full";
    with_lost_worker(false, |event_loop| {
        let app = &mut event_loop.sessions[0].app;
        app.update(Msg::Key(KeyEvent::from(KeyCode::Esc)));
        assert!(app.chats[0].last_message_text().contains(FAULT));
        app.notify(Notice::error(PROBLEM));
        assert!(app.chats[0].last_message_text().contains(PROBLEM));
    });
}

/// No worker is there that could draw a toast.
#[test]
fn a_restart_that_fails_says_so_in_the_transcript() {
    with_lost_worker(false, |event_loop| {
        start_with(event_loop, |_| Err(NO_WORKER.into()));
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
        assert!(!runtime.app.saved().has_content());

        event_loop.request_replacement(0, SessionReplacementKind::Restarted);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].generation != before
        });

        let runtime = &event_loop.sessions[0];
        assert_eq!(runtime.id(), id);
        assert!(runtime.app.saved().has_content());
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
            runtime.app.hear_saved();
            let saved = runtime.app.saved();
            saved.draft(None).is_some().then_some(())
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

/// What it came to is in the conversation. As ever, nobody rings a bell for it, as the user may have seen
/// it elsewhere.
#[test]
fn a_run_that_ended_while_the_link_was_away_is_over_and_rings_no_bell() {
    with_event_loop(|event_loop| {
        let runtime = &mut event_loop.sessions[0];
        while runtime.handles.events.try_line().is_ok() {}
        runtime.app.status = Status::Streaming;
        let root = runtime.handles.root;
        let input = (*runtime.app.queue.input(root).unwrap()).clone();
        // The worker tells again how its agents stand.
        let line = json!({ "jsonrpc": "2.0", "method": SESSION_INPUT, "params": input });
        let stands = Passed::Line(line.to_string());
        for passed in [Passed::Lost, Passed::Back(1), stands, Passed::Resumed] {
            event_loop.handle_wake(Wake::Line(0, passed)).unwrap();
        }
        let runtime = &mut event_loop.sessions[0];
        assert_eq!(runtime.app.status, Status::Idle);
        assert!(runtime.notifications.pending_completion.is_none());
        assert!(!runtime.app.take_pending_bell());
    });
}

/// Nothing wakes the loop again, so a tab that looked before it heard would take input until something does.
#[test]
fn a_tab_stops_in_the_turn_in_which_it_hears_that_its_session_ended() {
    with_event_loop(|event_loop| {
        while event_loop.go_on(0) {}
        let runtime = &event_loop.sessions[0];
        let state =
            json!({ "session_id": runtime.id(), "yolo": false, "ended": { "type": "deleted" } });
        let line = json!({ "jsonrpc": "2.0", "method": SESSION_STATE, "params": state });
        let events = &runtime.handles.events;
        events.pass_for_test(Passed::Line(line.to_string()));
        let _ = event_loop.tick();
        assert_eq!(event_loop.sessions[0].app.phase, Phase::Ended);
    });
}

fn posted(event_loop: &EventLoop<'_>, text: &str) -> Passed {
    let event = json!({
        "session_id": event_loop.sessions[0].id(),
        "event": { "type": "post", "text": text, "level": "info" },
    });
    Passed::Event(Box::new(serde_json::from_value(event).unwrap()))
}

/// Nor the keys, the screen and the other tabs.
#[test]
fn a_burst_does_not_keep_the_loop() {
    const TURNS: usize = 4;
    with_event_loop(|event_loop| {
        while event_loop.go_on(0) {}
        let events = event_loop.sessions[0].handles.events.clone();
        for _ in 0..TURNS * 2 * MOST_AT_ONCE {
            events.pass_for_test(posted(event_loop, SENT));
        }
        let mut turns = 0;
        loop {
            event_loop.sessions[0].app.follow_saved();
            // Without the prints and the input, which would wait for a terminal.
            if let Ok(line) = events.try_line() {
                event_loop.handle_wake(Wake::Line(0, line)).unwrap();
            }
            let _ = event_loop.tick();
            if !event_loop.sessions[0].app.has_heard() && events.is_quiet() {
                break;
            }
            assert!(
                turns > 0 || !events.is_quiet(),
                "all was looked at in one turn"
            );
            turns += 1;
        }
        assert!(turns >= TURNS - 1, "all was heard in {turns}");
    });
}

/// Only then the memory that loading took is given back.
#[test]
fn a_session_is_loaded_once_its_bodies_are_drawn() {
    with_event_loop(|event_loop| {
        while event_loop.go_on(0) {}
        assert!(event_loop.sessions[0].is_loaded());
        let drawn = AgentEvent::ToolSnapshot {
            call: "call".into(),
            snapshot: BufferSnapshot::plain_text("drawn".into()),
            theme_gen: None,
        };
        let events = &event_loop.sessions[0].handles.events;
        events.pass_for_test(Passed::Drawn(Box::new(drawn)));
        assert!(!event_loop.sessions[0].is_loaded());
        while event_loop.go_on(0) {}
        assert!(event_loop.sessions[0].is_loaded());
    });
}

/// Each turn of the loop paints, so a call that prints a lot would be painted as often as it prints.
#[test]
fn what_a_call_prints_wakes_nobody() {
    with_event_loop(|event_loop| {
        let (_input_tx, input_rx) = flume::unbounded();
        event_loop.input = InputReader::from_receiver(input_rx);
        while let Some(wake) = event_loop.next_wake(Duration::ZERO) {
            event_loop.handle_wake(wake).unwrap();
        }
        let runtime = &mut event_loop.sessions[0];
        let print = AgentEvent::ToolSnapshot {
            call: "call".into(),
            snapshot: BufferSnapshot::plain_text("drawn".into()),
            theme_gen: None,
        };
        let update = json!({
            "session_id": runtime.id(),
            "id": "call",
            "part": "body",
            "update": { "type": "snapshot", "version": 1, "lines": [] },
        });
        let events = &runtime.handles.events;
        events.pass_for_test(Passed::Buffer(Box::new(
            serde_json::from_value(update).unwrap(),
        )));
        assert!(event_loop.next_wake(Duration::ZERO).is_none());
        let events = &event_loop.sessions[0].handles.events;
        events.pass_for_test(Passed::Drawn(Box::new(print)));
        assert!(event_loop.next_wake(Duration::ZERO).is_some());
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
        runtime.app.input_box.set_input(DRAFT.into());
        let posts = |app: &App| {
            let chat = &app.chats[0];
            let messages = (0..chat.message_count()).filter_map(|index| chat.message_at(index));
            messages
                .filter(|message| message.text.contains(MISSED))
                .count()
        };
        assert_eq!(posts(&runtime.app), 0);
        runtime.app.hear_saved();

        for _ in 0..2 {
            event_loop
                .handle_wake(Wake::Line(0, Passed::Resumed))
                .unwrap();
            let app = &event_loop.sessions[0].app;
            assert_eq!(posts(app), 1);
            assert_eq!(app.input_box.buffer.value(), DRAFT);
            assert_eq!(app.active_chat, chat);
            assert_eq!(app.chats[chat].agent_id, Some(shown.unwrap_or(root)));
        }
    });
}
