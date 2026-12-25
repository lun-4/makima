use super::*;
use crate::app::{Msg, REPLACEMENT_IN_PROGRESS};
use crate::components::input::Submission;
use crate::event_loop::lifecycle::{DRAFT_CARRIED, OPEN_PANICKED, Opening, RUNTIME_GONE_ERR};
use crate::event_loop::lock::{SESSION_DELETED_MSG, mark_runtime_lock_lost};
use crate::event_loop::{drain_writers, unsaved_notice};
use crate::model_id;
use makima_agent::{ImageMediaType, ImageSource};
use makima_storage::plugin_session::PluginSession;
use makima_storage::store::fault::FaultStore;
use makima_storage::store::sqlite::DB_FILE;
use std::cell::OnceCell;
use std::sync::atomic::AtomicBool;
use test_case::test_case;

const STORE_COMPANION_SUFFIXES: [&str; 2] = ["-wal", "-shm"];
const IMPORT_LOCK_FILE: &str = "import.lock";
const LOCK_FILE_SUFFIXES: [&str; 3] = [".lock", ".lock.owner", ".jsonl"];

#[test]
fn a_blank_tab_prepares_its_saved_model_without_blocking_the_loop() {
    with_event_loop(|event_loop| {
        let (prepare, started, release) = gated_preparer(Arc::new(StubProvider));
        event_loop.ctx.prepare_provider = prepare;
        DefaultsStore::shared(&event_loop.ctx.storage)
            .record(Some(&model_id(PREPARED_MODEL)), None);
        guard_store(&event_loop.ctx.storage);
        let (reply_tx, reply_rx) = flume::bounded(1);
        let _ui = ForbidStoreCalls::on_this_thread();
        event_loop.handle_session_request(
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
        event_loop.ctx.prepare_provider = prepare;
        DefaultsStore::shared(&event_loop.ctx.storage)
            .record(Some(&model_id(PREPARED_MODEL)), None);
        let deleted = event_loop.sessions[0].id();
        let (reply_tx, reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(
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

#[test]
fn lost_session_lock_stops_without_saving() {
    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session());
    hand_lease_to_another_process(&harness.ctx().storage, &runtime.id());

    let lease = match runtime.session_lock.take().unwrap() {
        SessionLockState::Held(mut lease) => {
            assert_eq!(lease.heartbeat().unwrap(), session_lock::LockBeat::Lost);
            lease
        }
        SessionLockState::InFlight(_) => {
            panic!("heartbeat was already in flight")
        }
    };
    apply_heartbeat_completion(
        &mut runtime,
        HeartbeatCompletion {
            result: Ok(session_lock::LockBeat::Lost),
            lease: Some(lease),
            deleted: false,
        },
    );

    assert!(runtime.lock_lost);
    assert!(runtime.lifetime_cancel.is_cancelled());
    assert!(runtime.session_lock.is_none());
    assert_eq!(runtime.app.exit_request, ExitRequest::Error);
    release_runtime(runtime);
}

#[test]
fn prepared_replacement_cannot_reset_lock_lost_or_save() {
    let harness = RuntimeHarness::new();
    let mut session = harness.session();
    let id = session.id;
    session.push_message(Message::user("kept".into()));
    session.push_message(Message::user("truncated".into()));
    session.save(&harness.ctx().storage).unwrap();
    let stored_before = AppSession::load(id, &harness.ctx().storage).unwrap();
    let mut runtime = harness.runtime(session.clone());
    let lease = match runtime.session_lock.take().unwrap() {
        SessionLockState::Held(lease) => lease,
        SessionLockState::InFlight(_) => {
            panic!("heartbeat was already in flight")
        }
    };
    hand_lease_to_another_process(&harness.ctx().storage, &id);
    runtime.lock_lost = true;
    session.truncate_messages(1);
    session.model = runtime.app.root_config().model.id.clone();
    let error = harness
        .ctx()
        .prepare_replacement_runtime(session, None, &runtime)
        .err()
        .expect("lost lease rejects preparation");
    assert_eq!(error, LOCK_LOST_REPLACEMENT_ERR);
    assert!(runtime.lock_lost);
    assert!(runtime.session_lock.is_none());
    assert_eq!(
        serde_json::to_value(
            AppSession::load(id, &harness.ctx().storage)
                .unwrap()
                .messages()
        )
        .unwrap(),
        serde_json::to_value(stored_before.messages()).unwrap()
    );
    lease.release().unwrap();
    release_runtime(runtime);
}

#[test]
fn heartbeat_tick_then_delayed_notification_keeps_lock_held() {
    with_event_loop(|event_loop| {
        let id = event_loop.sessions[0].id();
        let generation = event_loop.sessions[0].generation;
        let (entered, entry) = flume::bounded(1);
        let (release, gate) = flume::bounded(1);
        start_runtime_heartbeat_with(
            &mut event_loop.sessions[0],
            &event_loop.internal_tx,
            move |lease| {
                entered.send(()).unwrap();
                gate.recv().unwrap();
                (lease, Ok(session_lock::LockBeat::Held))
            },
        );
        entry.recv_timeout(HANG_GUARD).unwrap();
        release.send(()).unwrap();
        let event = event_loop.internal_rx.recv_timeout(HANG_GUARD).unwrap();
        assert!(matches!(event, InternalEvent::SessionHeartbeat(value) if value == generation));
        event_loop.last_heartbeat = Instant::now();
        let _ = event_loop.tick();
        assert!(matches!(
            event_loop.sessions[0].session_lock,
            Some(SessionLockState::Held(_))
        ));
        assert!(
            session_lock::claim(&event_loop.ctx.storage, &id)
                .unwrap()
                .is_none()
        );
        event_loop.handle_internal(event);
        event_loop.handle_internal(InternalEvent::SessionHeartbeat(generation));
        assert!(matches!(
            event_loop.sessions[0].session_lock,
            Some(SessionLockState::Held(_))
        ));
        assert!(!event_loop.sessions[0].lock_lost);
        assert!(
            session_lock::claim(&event_loop.ctx.storage, &id)
                .unwrap()
                .is_none()
        );
    });
}

#[test]
fn heartbeat_runs_off_thread_and_only_one_is_in_flight() {
    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session());
    let (internal_tx, internal_rx) = flume::unbounded();
    let (entered_tx, entered_rx) = flume::bounded(1);
    let (release_tx, release_rx) = flume::bounded(1);

    start_runtime_heartbeat_with(&mut runtime, &internal_tx, move |lease| {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        (lease, Ok(session_lock::LockBeat::Held))
    });
    entered_rx.recv().unwrap();
    assert!(matches!(
        runtime.session_lock,
        Some(SessionLockState::InFlight(_))
    ));

    let second_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let second_probe = Arc::clone(&second_ran);
    start_runtime_heartbeat_with(&mut runtime, &internal_tx, move |lease| {
        second_probe.store(true, Ordering::SeqCst);
        (lease, Ok(session_lock::LockBeat::Held))
    });
    assert!(!second_ran.load(Ordering::SeqCst));

    release_tx.send(()).unwrap();
    let InternalEvent::SessionHeartbeat(generation) = internal_rx.recv().unwrap() else {
        panic!("expected heartbeat completion");
    };
    assert_eq!(generation, runtime.generation);
    let Some(SessionLockState::InFlight(task)) = runtime.session_lock.take() else {
        panic!("expected in-flight heartbeat task");
    };
    let completion = collect_heartbeat(task, None).unwrap();
    apply_heartbeat_completion(&mut runtime, completion);
    assert!(matches!(
        runtime.session_lock,
        Some(SessionLockState::Held(_))
    ));
    release_runtime(runtime);
}

#[test]
fn graceful_cleanup_joins_in_flight_heartbeat_and_releases_lock() {
    let harness = RuntimeHarness::new();
    let session = harness.session();
    let id = session.id;
    let mut runtime = harness.runtime(session.clone());
    let (internal_tx, _internal_rx) = flume::unbounded();
    let (entered_tx, entered_rx) = flume::bounded(1);
    let (release_tx, release_rx) = flume::bounded(1);
    start_runtime_heartbeat_with(&mut runtime, &internal_tx, move |lease| {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        (lease, Ok(session_lock::LockBeat::Held))
    });
    entered_rx.recv().unwrap();

    let error = harness
        .ctx()
        .prepare_replacement_runtime(session, None, &runtime)
        .err()
        .expect("in-flight lease rejects preparation");
    assert_eq!(error, LOCK_UNAVAILABLE_REPLACEMENT_ERR);
    assert!(matches!(
        runtime.session_lock,
        Some(SessionLockState::InFlight(_))
    ));

    let state = runtime.session_lock.take();
    let (cleanup_started_tx, cleanup_started_rx) = flume::bounded(1);
    let (cleanup_done_tx, cleanup_done_rx) = flume::bounded(1);
    let cleanup = std::thread::spawn(move || {
        cleanup_started_tx.send(()).unwrap();
        let result = settle_lock_state(state, HANG_GUARD);
        cleanup_done_tx.send(result).unwrap();
    });
    cleanup_started_rx.recv().unwrap();
    assert!(cleanup_done_rx.try_recv().is_err());

    release_tx.send(()).unwrap();
    let LockSettlement::Held(lease) = cleanup_done_rx.recv().unwrap() else {
        panic!("heartbeat cleanup did not retain held lease");
    };
    cleanup.join().unwrap();
    assert!(
        session_lock::claim(&harness.ctx().storage, &id)
            .unwrap()
            .is_none(),
        "settlement released the held lease"
    );
    lease.release().unwrap();
    assert!(!session_lock::open_elsewhere(&harness.ctx().storage, &id).unwrap());
    session_lock::claim(&harness.ctx().storage, &id)
        .unwrap()
        .unwrap()
        .release()
        .unwrap();
    release_runtime(runtime);
}

/// A runtime whose writer never confirms another append, so draining it
/// waits out its whole bound.
fn runtime_with_stuck_drain(
    harness: &RuntimeHarness,
    stuck: flume::Receiver<()>,
) -> SessionRuntime {
    const STUCK_PROMPT: &str = "never confirmed";

    let mut session = harness.session();
    session.push_message(Message::user(STUCK_PROMPT.into()));
    let ctx = harness.ctx();
    let prepared = ctx.prepare_runtime(session).unwrap();
    let mut runtime = prepared.activate(&ctx.model_slot, None).unwrap();
    let stored = AppSession::load(runtime.id(), &ctx.storage).unwrap();
    let store = GateStore::new(ctx.storage.store().unwrap(), move |call| {
        if let GateCall::Append(_) = call {
            let _ = stuck.recv();
        }
        Ok(())
    });
    let writer = SessionWriter::with_store(Arc::new(store), &stored);
    writer.bind_publication_guard(runtime.session_lock.as_ref().unwrap().publication_guard());
    drop(writer.append(vec![SessionRecord::Title {
        title: STUCK_PROMPT.into(),
    }]));
    runtime.checkpoint = SessionPersistence::from_writer(Arc::new(writer.clone()));
    runtime
        .handles
        .session
        .manager
        .journal()
        .replace_writer_for_test(writer);
    runtime
}

#[test]
fn shutdown_releases_the_lease_of_a_runtime_still_retiring() {
    let (_unstick, stuck) = flume::bounded::<()>(0);
    let mut harness = RuntimeHarness::new();
    let old = runtime_with_stuck_drain(&harness, stuck);
    let prepared = harness.prepare();
    let ids = [old.id(), prepared.app.session_id()];
    let storage = harness.ctx().storage.clone();
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, old, &mut terminal);

    event_loop.replace_prepared_runtime(0, prepared).unwrap();
    event_loop.shutdown();

    let store = storage.store().unwrap();
    for id in ids {
        assert!(!store.open_elsewhere(&id.to_string(), None).unwrap());
        assert!(session_lock::held(&storage, &id).is_none());
    }
}

/// The plugin host keeps the orchestration beyond the shutdown. So the session
/// only ends here if the task that stops it ran to its end. The coordinator can
/// hold it for a moment after it has answered.
#[test]
fn shutdown_waits_until_a_replaced_session_has_ended() {
    let (unstick, stuck) = flume::bounded::<()>(0);
    let mut harness = RuntimeHarness::new();
    let old = runtime_with_stuck_drain(&harness, stuck);
    let prepared = harness.prepare();
    let storage = harness.ctx().storage.clone();
    let id = old.id();
    let journal = Arc::downgrade(&old.handles.manager_and_root().0.journal());
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, old, &mut terminal);
    let _host_keeps = Arc::clone(&event_loop.orchestration);
    event_loop.sync_orchestration();
    event_loop.replace_prepared_runtime(0, prepared).unwrap();
    let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
    let on_screen = manager.reference(root);
    drop(manager);
    let unsticks = std::thread::spawn(move || {
        let shutting_down = || on_screen.validate_live().is_err().then_some(());
        let seen = smol::block_on(poll_until(HANG_GUARD, shutting_down));
        drop(unstick);
        seen
    });

    event_loop.shutdown();

    assert!(session_lock::held(&storage, &id).is_none());
    assert!(unsticks.join().unwrap().is_some());
    let ended = || (journal.strong_count() == 0).then_some(());
    assert!(smol::block_on(poll_until(HANG_GUARD, ended)).is_some());
}

/// Shutdown keeps each held lease beating until the writers drained and the
/// saves flushed, and a writer that never drains takes no time from the
/// saves: this one lands only after the lease beat twice.
#[test]
fn shutdown_beats_leases_through_the_storage_drain() {
    const BEATS_BEFORE_SAVE: usize = 2;
    let mut harness = RuntimeHarness::new();
    let storage = harness.ctx().storage.clone();
    let (beat_tx, beats) = flume::unbounded();
    let store = GateStore::new(storage.store().unwrap(), move |call| {
        if let GateCall::Heartbeat(_) = call {
            let _ = beat_tx.send(());
        }
        Ok(())
    });
    makima_storage::store::install(&storage, Arc::new(store));
    let (_unstick, stuck) = flume::bounded::<()>(0);
    let runtime = runtime_with_stuck_drain(&harness, stuck);
    let saves = OrderedSaves::default();
    let saved = Arc::new(AtomicBool::new(false));
    let save = Arc::clone(&saved);
    saves.queue(move || {
        for _ in 0..BEATS_BEFORE_SAVE {
            beats.recv_timeout(HANG_GUARD).unwrap();
        }
        save.store(true, Ordering::SeqCst);
    });
    let mut terminal = test_tty();
    let event_loop = event_loop_on(&mut harness, runtime, &mut terminal);

    event_loop.shutdown();

    assert!(saved.load(Ordering::SeqCst));
}

/// A quit neither waits for the executor to save, nor for longer than its
/// limit when the store hangs too.
#[test_case(false; "saves_the_records")]
#[test_case(true; "ends_at_the_limit_when_the_store_hangs")]
fn a_blocked_executor_does_not_hold_up_the_storage_drain(store_hangs: bool) {
    const LIMIT: Duration = Duration::from_millis(50);
    let (unstick, stuck) = flume::bounded::<()>(0);
    let harness = RuntimeHarness::new();
    let runtime = runtime_with_stuck_drain(&harness, stuck);
    let writer = runtime.checkpoint.clone();
    let _unstick = store_hangs.then_some(unstick);
    let (entered, blocked) = flume::bounded(1);
    let (_unblock, end) = flume::bounded::<()>(0);
    smol::spawn(async move {
        entered.send(()).unwrap();
        let _ = end.recv();
    })
    .detach();
    blocked.recv().unwrap();
    let limit = if store_hangs { LIMIT } else { HANG_GUARD * 2 };
    let (drained, done) = flume::bounded(1);
    let writers = vec![writer.clone()];
    std::thread::spawn(move || {
        drain_writers(&writers, limit);
        let _ = drained.send(());
    });

    assert_eq!(done.recv_timeout(HANG_GUARD), Ok(()));
    assert_eq!(unsaved_notice(&writer).is_some(), store_hangs);
}

/// Shutdown hands back a line for each session whose records were not
/// saved, open or still retiring, to print once the terminal is restored.
#[test_case(false; "open_tab")]
#[test_case(true; "retiring_tab")]
fn shutdown_reports_unsaved_records_for_after_the_tui(retiring: bool) {
    let (_unstick, stuck) = flume::bounded::<()>(0);
    let mut harness = RuntimeHarness::new();
    let runtime = runtime_with_stuck_drain(&harness, stuck);
    let notice = format!("of session {} were not saved", runtime.id());
    let prepared = retiring.then(|| harness.prepare());
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    if let Some(prepared) = prepared {
        event_loop.replace_prepared_runtime(0, prepared).unwrap();
    }

    let report = event_loop.shutdown();

    assert_eq!(report.unsaved.len(), 1, "{:?}", report.unsaved);
    assert!(report.unsaved[0].contains(&notice), "{:?}", report.unsaved);
}

/// After a `/reload` nothing else holds a stop request back while a writer
/// still retries what the shutdown could not save.
#[test]
fn a_stop_waits_for_a_writer_that_outlives_the_shutdown() {
    let (unstick, stuck) = flume::bounded::<()>(0);
    let mut harness = RuntimeHarness::new();
    let runtime = runtime_with_stuck_drain(&harness, stuck);
    let mut terminal = test_tty();
    let event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    let stop = event_loop.stop.clone();

    event_loop.shutdown();

    assert!(stop.is_deferred());
    drop(unstick);
    let deadline = Instant::now() + HANG_GUARD;
    while stop.is_deferred() && Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert!(!stop.is_deferred());
}

#[test]
fn shutdown_retains_held_lock_through_storage_drain() {
    const FINAL_MESSAGE: &str = "final checkpoint";

    let mut harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session_with_message());
    let id = runtime.id();
    runtime.app.input_box.set_input(FINAL_MESSAGE.into());
    let LockSettlement::Held(lease) =
        settle_lock_state(runtime.session_lock.take(), RUNTIME_SHUTDOWN_TIMEOUT)
    else {
        panic!("runtime must retain its held lease");
    };
    runtime.app.persist_input();

    let writer = runtime.checkpoint.clone();
    let manager = runtime.handles.manager_and_root().0;
    drop(runtime);
    shutdown_manager(&manager);
    let ctx = harness.ctx.take().unwrap();
    let storage = ctx.storage.clone();
    drop(ctx);
    assert!(
        session_lock::claim(&storage, &id).unwrap().is_none(),
        "lock released before storage drain"
    );
    smol::block_on(writer.drain()).ok();
    assert!(
        session_lock::claim(&storage, &id).unwrap().is_none(),
        "lock released by storage drain"
    );

    lease.release().unwrap();
    let claimed = session_lock::claim(&storage, &id)
        .unwrap()
        .expect("lock claim succeeds after release");
    claimed.release().unwrap();
    let stored = AppSession::load(id, &storage).unwrap();
    assert_eq!(stored.meta.input_draft.as_deref(), Some(FINAL_MESSAGE));
}

#[test]
fn shutdown_does_not_checkpoint_after_in_flight_heartbeat_loses_lock() {
    const BASELINE: &str = "stored before heartbeat";
    const UNSAVED: &str = "must not reach storage";

    let mut harness = RuntimeHarness::new();
    let mut session = harness.session();
    let id = session.id;
    session.push_message(Message::user(BASELINE.into()));
    session.save(&harness.ctx().storage).unwrap();
    let mut runtime = harness.runtime(session);
    runtime.app.input_box.set_input(UNSAVED.into());
    let (internal_tx, _internal_rx) = flume::unbounded();
    let (entered_tx, entered_rx) = flume::bounded(1);
    let (heartbeat_release_tx, heartbeat_release_rx) = flume::bounded(1);
    start_runtime_heartbeat_with(&mut runtime, &internal_tx, move |lease| {
        entered_tx.send(()).unwrap();
        heartbeat_release_rx.recv().unwrap();
        (lease, Ok(session_lock::LockBeat::Lost))
    });
    entered_rx.recv().unwrap();

    let state = runtime.session_lock.take();
    let (cleanup_done_tx, cleanup_done_rx) = flume::bounded(1);
    let cleanup = std::thread::spawn(move || {
        cleanup_done_tx
            .send(settle_lock_state(state, HANG_GUARD))
            .unwrap();
    });
    assert!(cleanup_done_rx.try_recv().is_err());
    heartbeat_release_tx.send(()).unwrap();
    assert!(matches!(
        cleanup_done_rx.recv().unwrap(),
        LockSettlement::Lost
    ));
    cleanup.join().unwrap();

    let writer = runtime.checkpoint.clone();
    let manager = runtime.handles.manager_and_root().0;
    drop(runtime);
    shutdown_manager(&manager);
    let ctx = harness.ctx.take().unwrap();
    let storage = ctx.storage.clone();
    drop(ctx);
    smol::block_on(writer.drain()).ok();

    let stored = AppSession::load(id, &storage).unwrap();
    assert_eq!(stored.messages().len(), 1);
    assert_eq!(stored.messages()[0].user_text(), Some(BASELINE));
    assert!(stored.meta.input_draft.is_none());
}

#[test]
fn shutdown_does_not_checkpoint_when_in_flight_heartbeat_times_out() {
    const BASELINE: &str = "stored before heartbeat";
    const UNSAVED: &str = "must not reach storage";

    let mut harness = RuntimeHarness::new();
    let mut session = harness.session();
    let id = session.id;
    session.push_message(Message::user(BASELINE.into()));
    session.save(&harness.ctx().storage).unwrap();
    let mut runtime = harness.runtime(session);
    runtime.app.input_box.set_input(UNSAVED.into());
    let (internal_tx, _internal_rx) = flume::unbounded();
    let (entered_tx, entered_rx) = flume::bounded(1);
    let (heartbeat_release_tx, heartbeat_release_rx) = flume::bounded(1);
    start_runtime_heartbeat_with(&mut runtime, &internal_tx, move |lease| {
        entered_tx.send(()).unwrap();
        heartbeat_release_rx.recv().unwrap();
        (lease, Ok(session_lock::LockBeat::Held))
    });
    entered_rx.recv().unwrap();

    let outcome = settle_lock_state(runtime.session_lock.take(), Duration::ZERO);
    assert!(matches!(&outcome, LockSettlement::TimedOut));
    heartbeat_release_tx.send(()).unwrap();
    smol::block_on(futures_lite::future::race(
        async {
            while session_lock::held(&harness.ctx().storage, &id).is_some() {
                smol::future::yield_now().await;
            }
        },
        async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("the released heartbeat never dropped the session lock");
        },
    ));

    let writer = runtime.checkpoint.clone();
    let manager = runtime.handles.manager_and_root().0;
    drop(runtime);
    shutdown_manager(&manager);
    let ctx = harness.ctx.take().unwrap();
    let storage = ctx.storage.clone();
    drop(ctx);
    smol::block_on(writer.drain()).ok();

    let stored = AppSession::load(id, &storage).unwrap();
    assert_eq!(stored.messages().len(), 1);
    assert_eq!(stored.messages()[0].user_text(), Some(BASELINE));
    assert!(stored.meta.input_draft.is_none());
}

#[test]
fn stale_heartbeat_signal_cannot_poison_replacement() {
    let harness = RuntimeHarness::new();
    let stale = harness.runtime(harness.session());
    let stale_generation = stale.generation;
    let replacement = harness.runtime(harness.session());
    let replacement_generation = replacement.generation;
    let replacement_id = replacement.id();
    let mut runtimes = vec![replacement];

    assert!(
        runtimes
            .iter_mut()
            .find(|runtime| runtime.generation == stale_generation)
            .is_none()
    );
    assert_eq!(runtimes[0].generation, replacement_generation);
    assert_eq!(runtimes[0].id(), replacement_id);
    assert!(!runtimes[0].lock_lost);
    assert!(matches!(
        runtimes[0].session_lock,
        Some(SessionLockState::Held(_))
    ));
    release_runtime(stale);
    release_runtime(runtimes.pop().unwrap());
}

#[test]
fn startup_rollback_releases_previously_claimed_locks() {
    let harness = RuntimeHarness::new();
    let first = harness.runtime(harness.session());
    let second = harness.runtime(harness.session());
    let first_id = first.id();
    let second_id = second.id();

    rollback_startup_runtimes(vec![first, second]);

    for id in [first_id, second_id] {
        assert!(session_lock::held(&harness.ctx().storage, &id).is_none());
        claim_as_another_process(&harness.ctx().storage, &id);
    }
}

#[test]
fn same_id_replacement_transfers_the_exact_lock_without_io() {
    let harness = RuntimeHarness::new();
    let session = harness.session();
    let id = session.id;
    let mut runtime = harness.runtime(session.clone());
    let owner_before = session_lock::held(&harness.ctx().storage, &id).unwrap();
    let prepared = harness
        .ctx()
        .prepare_replacement_runtime(session, None, &runtime)
        .unwrap();

    let old = replace_and_activate(&mut runtime, prepared, &harness.ctx().model_slot).unwrap();

    assert!(old.session_lock.is_none());
    assert!(runtime.session_lock.is_some());
    assert_eq!(
        session_lock::held(&harness.ctx().storage, &id),
        Some(owner_before)
    );
    release_runtime(old);
    release_runtime(runtime);
}

#[test]
fn different_id_activation_releases_old_lock_only_after_swap() {
    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session());
    let old_id = runtime.id();
    let target = harness.session();
    let target_id = target.id;
    let storage = &harness.ctx().storage;
    let prepared = harness.ctx().prepare_runtime(target).unwrap();

    let mut old = replace_and_activate(&mut runtime, prepared, &harness.ctx().model_slot).unwrap();

    assert_eq!(runtime.id(), target_id);
    assert!(runtime.session_lock.is_some());
    assert!(session_lock::held(storage, &target_id).is_some());
    assert!(old.session_lock.is_some());
    assert!(session_lock::held(storage, &old_id).is_some());
    release_lock_state(old.session_lock.take()).unwrap();
    assert!(!session_lock::open_elsewhere(storage, &old_id).unwrap());
    assert!(session_lock::claim(storage, &old_id).unwrap().is_some());
    assert!(session_lock::held(storage, &target_id).is_some());
    release_runtime(old);
    release_runtime(runtime);
}

#[test]
fn different_id_claim_failure_preserves_the_complete_runtime() {
    let harness = RuntimeHarness::new();
    let runtime = harness.runtime(harness.session());
    let old_id = runtime.id();
    let old_target = runtime.app.command_target.id();
    let (old_manager, old_root) = runtime.handles.manager_and_root();
    let old_provider = harness.ctx().model_slot.load().provider.identity();
    let old_target_count = harness.target_count();
    let storage = &harness.ctx().storage;
    let old_owner = session_lock::held(storage, &old_id).unwrap();
    let target = harness.session();
    let target_id = target.id;
    let foreign = claim_as_another_process(storage, &target_id);
    let error = harness
        .ctx()
        .prepare_runtime(target)
        .err()
        .expect("foreign target lock must reject preparation")
        .to_string();
    assert!(error.contains(session_lock::OPEN_ELSEWHERE_MSG));
    assert_eq!(runtime.id(), old_id);
    assert_eq!(runtime.app.command_target.id(), old_target);
    assert_eq!(
        runtime.handles.manager_and_root().0.generation(),
        old_manager.generation()
    );
    assert_eq!(runtime.handles.manager_and_root().1, old_root);
    assert_eq!(
        harness.ctx().model_slot.load().provider.identity(),
        old_provider
    );
    assert_eq!(harness.target_count(), old_target_count);
    assert_eq!(session_lock::held(storage, &old_id), Some(old_owner));
    assert!(session_lock::open_elsewhere(storage, &target_id).unwrap());
    storage.store().unwrap().release(&foreign).unwrap();
    release_runtime(runtime);
}

fn is_store_file(name: &str) -> bool {
    name == DB_FILE
        || name == IMPORT_LOCK_FILE
        || STORE_COMPANION_SUFFIXES
            .iter()
            .any(|suffix| name.strip_suffix(suffix) == Some(DB_FILE))
}

fn files_under(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .map(|entry| entry.unwrap().path())
        .flat_map(|path| {
            if path.is_dir() {
                files_under(&path)
            } else {
                vec![path]
            }
        })
        .collect()
}

#[test]
fn claim_lock_creates_no_files() {
    let temp_dir = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(temp_dir.path().to_path_buf());
    let lease = claim_lock(&storage, &MakimaId::generate()).unwrap();

    let stray: Vec<_> = fs::read_dir(temp_dir.path())
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().unwrap().is_file())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| !is_store_file(name))
        .collect();
    assert!(stray.is_empty(), "{stray:?}");
    let lock_files: Vec<_> = files_under(&temp_dir.path().join(SESSIONS_DIR))
        .into_iter()
        .filter(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            LOCK_FILE_SUFFIXES
                .iter()
                .any(|suffix| name.ends_with(suffix))
        })
        .collect();
    assert!(lock_files.is_empty(), "{lock_files:?}");
    lease.release().unwrap();
}

#[test]
fn park_releases_the_lease_off_the_calling_thread() {
    let harness = RuntimeHarness::new();
    let storage = harness.ctx().storage.clone();
    guard_store(&storage);
    let runtime = harness.runtime(harness.session());
    let id = runtime.id();
    {
        let _executor = ForbidStoreCalls::on_this_thread();
        smol::block_on(runtime.park());
    }
    assert!(session_lock::claim(&storage, &id).unwrap().is_some());
}

#[test]
fn abandoned_heartbeat_releases_its_lease_off_the_calling_thread() {
    const NEVER_RELEASED: &str = "the abandoned heartbeat kept its lease";
    let tmp = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    guard_store(&storage);
    let id = MakimaId::generate();
    let lease = session_lock::claim(&storage, &id).unwrap().unwrap();
    {
        let _ui = ForbidStoreCalls::on_this_thread();
        drop(HeartbeatCompletion {
            result: Ok(session_lock::LockBeat::Held),
            lease: Some(lease),
            deleted: false,
        });
    }
    smol::block_on(poll_until(HANG_GUARD, || {
        session_lock::claim(&storage, &id).unwrap()
    }))
    .expect(NEVER_RELEASED);
}

/// A retirement that ends with records its writer could not save keeps the
/// writer, so the writer retries them and shutdown reports them.
#[test]
fn retired_writer_with_unsaved_records_stays_until_shutdown() {
    const UNSAVED: &str = "never saved";
    const RETIREMENT_NEVER_ENDED: &str = "the retirement task never finished";
    with_event_loop(|event_loop| {
        let session = event_loop.sessions[0].app.session_fixture();
        let store = GateStore::new(event_loop.ctx.storage.store().unwrap(), |call| match call {
            GateCall::Append(_) => Err(StoreError::Io(UNSAVED.into())),
            _ => Ok(()),
        });
        let writer = SessionWriter::with_store(Arc::new(store), &session);
        assert!(
            smol::block_on(writer.append(vec![SessionRecord::Title {
                title: UNSAVED.into(),
            }]))
            .is_err()
        );
        let writer = SessionPersistence::from_writer(Arc::new(writer));
        event_loop.retire_in_background(Some(writer), async {});
        smol::block_on(poll_until(HANG_GUARD, || {
            event_loop.retiring[0].0.is_finished().then_some(())
        }))
        .expect(RETIREMENT_NEVER_ENDED);

        event_loop.retire_in_background(None, async {});

        assert!(
            event_loop
                .retiring
                .iter()
                .flat_map(|(_, writer)| writer)
                .any(|writer| writer.status().unsaved_records == 1)
        );
    });
}

/// A tab parked while the store is unreachable keeps its lease beating and
/// its writer's unsaved records: they land once the store is back, or
/// shutdown reports them.
#[test_case(true; "store_comes_back")]
#[test_case(false; "shutdown_while_disconnected")]
fn parked_tab_keeps_unsaved_records_through_an_outage(reconnects: bool) {
    const UNSAVED: &str = "written while disconnected";
    const NEVER_HELD: &str = "the retirement neither held its lease nor ended";
    const NEVER_LANDED: &str = "the parked tab's records never landed";
    let installed = OnceCell::new();
    let runtime = |harness: &mut RuntimeHarness| {
        let storage = harness.ctx().storage.clone();
        let fault = Arc::new(FaultStore::new(storage.store().unwrap()));
        let beaten = Arc::new(AtomicBool::new(false));
        let beat = Arc::clone(&beaten);
        let store = GateStore::new(Arc::clone(&fault) as Arc<dyn Store>, move |call| {
            if let GateCall::Heartbeat(_) = call {
                beat.store(true, Ordering::SeqCst);
            }
            Ok(())
        });
        makima_storage::store::install(&storage, Arc::new(store));
        installed.set((fault, beaten)).ok().unwrap();
        harness.runtime(harness.session())
    };
    with_event_loop_runtime(runtime, |event_loop| {
        let (fault, beaten) = installed.get().unwrap();
        let storage = event_loop.ctx.storage.clone();
        let id = event_loop.sessions[0].id();
        let session = event_loop.sessions[0].app.session_fixture();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let spare = event_loop
            .ctx
            .spawn_runtime(event_loop.blank_seed(None).0, None)
            .unwrap();
        event_loop.push_runtime(spare);
        fault.fail_writes(Some(StoreError::Disconnected));
        fault.set_status(Some(StoreStatus::Disconnected { since_ms: 0 }));
        let title = SessionRecord::Title {
            title: UNSAVED.into(),
        };
        assert!(smol::block_on(writer.append(vec![title])).is_err());

        let parked = event_loop.remove_runtime(0);
        let persistence = parked.checkpoint.clone();
        event_loop.retire_in_background(Some(persistence.clone()), parked.park());
        smol::block_on(poll_until(HANG_GUARD, || {
            (beaten.load(Ordering::SeqCst) || event_loop.retiring[0].0.is_finished()).then_some(())
        }))
        .expect(NEVER_HELD);
        assert!(!event_loop.retiring[0].0.is_finished());
        assert_eq!(persistence.status().unsaved_records, 1);

        if !reconnects {
            event_loop.join_retiring(Instant::now());
            assert_eq!(persistence.status().unsaved_records, 1);
        }
        fault.fail_writes(None);
        fault.set_status(None);
        if !reconnects {
            return;
        }
        smol::block_on(poll_until(HANG_GUARD, || {
            event_loop.retiring[0].0.is_finished().then_some(())
        }))
        .expect(NEVER_LANDED);
        let landed = stored_payloads(&storage, &id)
            .iter()
            .filter(|payload| payload.contains(UNSAVED))
            .count();
        assert_eq!(landed, 1);
        assert_eq!(persistence.status().unsaved_records, 0);
        assert!(session_lock::claim(&storage, &id).unwrap().is_some());
    });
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
    let (internal_tx, internal_rx) = flume::unbounded();

    start_runtime_heartbeat(&mut runtime, &internal_tx);
    internal_rx.recv_timeout(HANG_GUARD).unwrap();
    complete_runtime_heartbeat(&mut runtime);

    let notice = if deleted {
        SESSION_DELETED_MSG
    } else {
        LOCK_LOST_MSG
    };
    assert_eq!(runtime.app.notices().last(), Some(&Notice::error(notice)));
    let mut terminal = test_tty();
    let report = event_loop_on(&mut harness, runtime, &mut terminal).shutdown();
    let resumable = report.resumable().map(|(session, _)| session);
    assert_eq!(resumable, (!deleted).then_some(id));
}

/// The exit line counts every record a writer could not save, once, and
/// gives the reason without the writer's own retry bookkeeping.
#[test]
fn unsaved_notice_counts_every_unsaved_record_once() {
    const UNSAVED: usize = 2;
    let harness = RuntimeHarness::new();
    let session = harness.session();
    let store = GateStore::new(harness.ctx().storage.store().unwrap(), |call| match call {
        GateCall::Append(_) => Err(StoreError::Disconnected),
        _ => Ok(()),
    });
    let writer = SessionWriter::with_store(Arc::new(store), &session);
    let title = || {
        vec![SessionRecord::Title {
            title: "never saved".into(),
        }]
    };
    assert!(smol::block_on(writer.append(title())).is_err());
    drop(writer.append(title()));
    let writer = SessionPersistence::from_writer(Arc::new(writer));

    assert_eq!(
        unsaved_notice(&writer),
        Some(format!(
            "{UNSAVED} records of session {} were not saved ({})",
            session.id,
            StoreError::Disconnected
        ))
    );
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

#[test]
fn shutdown_parks_a_runtime_still_opening() {
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let (entered, release) = hold_next_claim(&storage);
        let (reply_tx, _reply_rx) = flume::bounded(1);
        event_loop.handle_session_request(
            SessionRequest::New {
                prompt: None,
                focus: true,
            },
            reply_tx,
        );
        pump_until(event_loop, |_| !entered.is_empty());
        let opening = entered.try_recv().unwrap();
        release.send(()).unwrap();

        event_loop.settle_openings(Instant::now() + RETIREMENT_TIMEOUT);
        event_loop.join_retiring(Instant::now() + RETIREMENT_TIMEOUT);

        assert!(session_lock::claim(&storage, &opening).unwrap().is_some());
    });
}

/// A runtime opened for a tab that closed meanwhile is parked, unless it
/// was only to take that tab because it was blank: then it opens as a tab
/// of its own.
#[test_case(Some(SessionReplacementKind::Linked); "replacement_is_parked")]
#[test_case(None; "blank_tab_reuse_opens_a_tab")]
fn runtime_opened_after_its_tab_closed(kind: Option<SessionReplacementKind>) {
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let spare = event_loop
            .ctx
            .spawn_runtime(event_loop.blank_seed(None).0, None)
            .unwrap();
        let idx = event_loop.push_runtime(spare);
        let (entered, release) = hold_next_claim(&storage);
        let (reply_tx, reply_rx) = flume::bounded(1);
        let parks = kind.is_some();
        let target = RuntimeTarget::Replace {
            runtime: event_loop.sessions[idx].handles.identity(),
            kind,
            reply: Some(reply_tx),
            saved_thinking: None,
        };
        let session = AppSession::new(
            event_loop.ctx.model_slot.load().model.id.clone(),
            &event_loop.ctx.workspace_cwd,
        );
        event_loop.place_runtime(target, session, None);
        pump_until(event_loop, |_| !entered.is_empty());
        let opening = entered.try_recv().unwrap();
        release_runtime(event_loop.remove_runtime(idx));
        release.send(()).unwrap();

        pump_until(event_loop, |_| !reply_rx.is_empty());
        let reply = reply_rx.try_recv().unwrap();
        if !parks {
            assert_eq!(reply, Ok(json!(true)));
            let opened = event_loop.position(opening).unwrap();
            assert_eq!(event_loop.focused, opened);
            return;
        }
        assert_eq!(reply, Err(RUNTIME_GONE_ERR.into()));
        event_loop.join_retiring(Instant::now() + RETIREMENT_TIMEOUT);
        assert!(AppSession::load(opening, &storage).is_err());
        assert!(session_lock::claim(&storage, &opening).unwrap().is_some());
    });
}

/// A blank tab another replacement is already on its way to is not blank.
#[test]
fn tab_with_a_replacement_pending_is_not_blank() {
    with_event_loop(|event_loop| {
        assert!(event_loop.blank_and_idle(0));
        event_loop.sessions[0].app.replacement_pending = true;
        assert!(!event_loop.blank_and_idle(0));
    });
}

/// A tab whose replacement joined an open already in flight takes input
/// again once that open lands elsewhere.
#[test]
fn replacement_joining_an_open_ends_its_hold_when_it_lands() {
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let (entered, release) = hold_next_claim(&storage);
        let session = AppSession::new(
            event_loop.ctx.model_slot.load().model.id.clone(),
            &event_loop.ctx.workspace_cwd,
        );
        let (open_tx, open_rx) = flume::bounded(1);
        event_loop.place_runtime(
            RuntimeTarget::Open { reply: open_tx },
            session.clone(),
            None,
        );
        pump_until(event_loop, |_| !entered.is_empty());
        let (replace_tx, replace_rx) = flume::bounded(1);
        event_loop.sessions[0].app.replacement_pending = true;
        let target = RuntimeTarget::Replace {
            runtime: event_loop.sessions[0].handles.identity(),
            kind: Some(SessionReplacementKind::Planning),
            reply: Some(replace_tx),
            saved_thinking: None,
        };
        event_loop.place_runtime(target, session, None);
        release.send(()).unwrap();

        pump_until(event_loop, |_| {
            !open_rx.is_empty() && !replace_rx.is_empty()
        });
        assert_eq!(replace_rx.try_recv().unwrap(), Ok(json!(true)));
        assert!(!event_loop.sessions[0].app.replacement_pending);
    });
}

/// A replacement by a session another tab already shows focuses that tab
/// instead of opening the session twice.
#[test]
fn replacement_by_a_session_open_in_another_tab_focuses_it() {
    with_event_loop(|event_loop| {
        let spare = event_loop
            .ctx
            .spawn_runtime(event_loop.blank_seed(None).0, None)
            .unwrap();
        let idx = event_loop.push_runtime(spare);
        let session = event_loop.sessions[0].app.session_fixture();
        event_loop.set_focused(idx);
        event_loop.sessions[idx].app.replacement_pending = true;
        let (reply_tx, reply_rx) = flume::bounded(1);
        let target = RuntimeTarget::Replace {
            runtime: event_loop.sessions[idx].handles.identity(),
            kind: Some(SessionReplacementKind::Planning),
            reply: Some(reply_tx),
            saved_thinking: None,
        };

        event_loop.place_runtime(target, session, None);

        assert_eq!(reply_rx.try_recv().unwrap(), Ok(json!(true)));
        assert_eq!(event_loop.focused, 0);
        assert!(event_loop.opening_sessions.is_empty());
        assert!(!event_loop.sessions[idx].app.replacement_pending);
        assert_eq!(event_loop.sessions.len(), 2);
    });
}

/// A blank tab taken over by a session the user asked to focus is focused
/// once the session lands, even if the user moved away meanwhile.
#[test]
fn blank_tab_taken_by_a_focus_request_is_focused() {
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let spare = event_loop
            .ctx
            .spawn_runtime(event_loop.blank_seed(None).0, None)
            .unwrap();
        let idx = event_loop.push_runtime(spare);
        let (entered, release) = hold_next_claim(&storage);
        let (reply_tx, reply_rx) = flume::bounded(1);
        let target = RuntimeTarget::Replace {
            runtime: event_loop.sessions[idx].handles.identity(),
            kind: None,
            reply: Some(reply_tx),
            saved_thinking: None,
        };
        let session = AppSession::new(
            event_loop.ctx.model_slot.load().model.id.clone(),
            &event_loop.ctx.workspace_cwd,
        );
        event_loop.place_runtime(target, session, None);
        pump_until(event_loop, |_| !entered.is_empty());
        let opening = entered.try_recv().unwrap();
        event_loop.set_focused(0);
        release.send(()).unwrap();

        pump_until(event_loop, |_| !reply_rx.is_empty());
        assert_eq!(reply_rx.try_recv().unwrap(), Ok(json!(true)));
        assert_eq!(event_loop.position(opening), Some(idx));
        assert_eq!(event_loop.focused, idx);
    });
}

/// Closing a tab retires its plugin session on the loop thread; a plugin
/// write stuck on the store must not hold that up, and no write starts
/// after it.
#[test]
fn retiring_a_plugin_session_does_not_wait_for_a_stuck_write() {
    const PLUGIN: &str = "owner";
    const KEY: &str = "record";
    const RETIRE_WAITED: &str = "retire waited for the stuck plugin write";
    let tmp = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    let (entered_tx, entered) = flume::bounded(1);
    let (release, released) = flume::bounded::<()>(1);
    let mut stuck = false;
    let store = GateStore::new(storage.store().unwrap(), move |call| {
        if let GateCall::PluginState = call
            && !stuck
        {
            stuck = true;
            entered_tx.send(()).unwrap();
            released.recv().unwrap();
        }
        Ok(())
    });
    makima_storage::store::install(&storage, Arc::new(store));
    let id = MakimaId::generate();
    let lease = session_lock::claim(&storage, &id).unwrap().unwrap();
    let session = PluginSession::new(id, lease.publication_guard()).unwrap();
    let record = serde_json::Map::new();
    let writing = std::thread::spawn({
        let (session, record) = (session.clone(), record.clone());
        move || session.write(PLUGIN, KEY, &record)
    });
    entered.recv_timeout(HANG_GUARD).unwrap();

    let (retired_tx, retired) = flume::bounded(1);
    std::thread::spawn({
        let session = session.clone();
        move || {
            let _ui = ForbidStoreCalls::on_this_thread();
            session.retire();
            retired_tx.send(()).unwrap();
        }
    });
    let waited = retired.recv_timeout(HANG_GUARD).is_err();
    release.send(()).unwrap();
    assert!(!waited, "{RETIRE_WAITED}");

    assert_eq!(writing.join().unwrap(), Ok(()));
    assert!(session.write(PLUGIN, KEY, &record).is_err());
}

#[test]
fn second_open_of_a_session_in_flight_focuses_it() {
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let mut session = AppSession::new(
            event_loop.ctx.model_slot.load().model.id.clone(),
            &event_loop.ctx.workspace_cwd,
        );
        session.save(&storage).unwrap();
        let (entered, release) = hold_next_claim(&storage);
        let ctx = event_loop.ctx.clone();
        let (first_tx, first) = flume::bounded(1);
        let (second_tx, second) = flume::bounded(1);
        event_loop.open_runtime(
            &ctx,
            RuntimeTarget::Open { reply: first_tx },
            session.clone(),
            None,
        );
        pump_until(event_loop, |_| !entered.is_empty());
        event_loop.open_runtime(
            &ctx,
            RuntimeTarget::Open { reply: second_tx },
            session.clone(),
            None,
        );
        release.send(()).unwrap();

        pump_until(event_loop, |_| !first.is_empty() && !second.is_empty());
        assert_eq!(first.try_recv().unwrap(), Ok(json!(true)));
        assert_eq!(second.try_recv().unwrap(), Ok(json!(true)));
        let opened = event_loop
            .sessions
            .iter()
            .filter(|rt| rt.id() == session.id);
        assert_eq!(opened.count(), 1);
        assert_eq!(event_loop.sessions[event_loop.focused].id(), session.id);
    });
}

pub(super) fn reset_request(event_loop: &EventLoop<'_>) -> SessionReplacementRequest {
    SessionReplacementRequest {
        session: AppSession::new(
            event_loop.ctx.model_slot.load().model.id.clone(),
            &event_loop.ctx.workspace_cwd,
        ),
        kind: SessionReplacementKind::Reset {
            ended_id: event_loop.sessions[0].id(),
        },
        provider: None,
    }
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
        event_loop.request_replacement(0, reset_request(event_loop));
        event_loop.request_replacement(0, reset_request(event_loop));
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.last_notice() == Some(REPLACEMENT_IN_PROGRESS)
        });
        pump_until(event_loop, |_| !entered.is_empty());
        release.send(()).unwrap();

        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].id() != ended
        });
        event_loop.join_retiring(Instant::now() + RETIREMENT_TIMEOUT);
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
        event_loop.request_replacement(0, reset_request(event_loop));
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
    draft
        .images
        .into_iter()
        .for_each(|image| input.attach_image(image));
    if recalled {
        input.history_up();
        assert_eq!(input.buffer.value(), SENT_BEFORE);
    }
    event_loop.request_replacement(0, reset_request(event_loop));
    pump_until(event_loop, |event_loop| {
        event_loop.sessions[0].id() != ended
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
        assert_eq!(saved.draft(None).unwrap_or_default(), typed);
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
        assert!(app.input_box.current_submission() == Some(draft));
    });
}

/// An open that panics still answers, so the session is not left opening
/// and its tab not left refusing input.
#[test]
fn panicking_open_releases_its_session_and_tab() {
    const OPEN_BUG: &str = "open bug";
    with_event_loop(|event_loop| {
        let session = MakimaId::generate();
        let (reply_tx, reply_rx) = flume::bounded(1);
        let target = RuntimeTarget::Replace {
            runtime: event_loop.sessions[0].handles.identity(),
            kind: Some(SessionReplacementKind::Planning),
            reply: Some(reply_tx),
            saved_thinking: None,
        };
        event_loop.sessions[0].app.replacement_pending = true;
        event_loop.opening_sessions.insert(session, Vec::new());
        let ctx = event_loop.ctx.clone();
        event_loop.open_off_loop(
            &ctx,
            Opening::Placed {
                session,
                target,
                implementation: None,
                replace: true,
            },
            |_| panic!("{OPEN_BUG}"),
        );

        pump_until(event_loop, |_| !reply_rx.is_empty());
        assert_eq!(reply_rx.try_recv().unwrap(), Err(OPEN_PANICKED.into()));
        assert!(!event_loop.sessions[0].app.replacement_pending);
        assert!(!event_loop.opening_sessions.contains_key(&session));
        event_loop.settle_openings(Instant::now() + RETIREMENT_TIMEOUT);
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
        event_loop.request_replacement(0, reset_request(event_loop));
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

const IMPLEMENTATION_PROMPT: &str = "implement the approved plan";

/// Opens, for the tab at {idx}, a new session carrying an implementation
/// prompt, as an approved plan does, and holds it at its lease claim.
fn open_held_implementation(
    event_loop: &mut EventLoop<'_>,
    idx: usize,
) -> (MakimaId, flume::Sender<()>, flume::Receiver<UiReply>) {
    let storage = event_loop.ctx.storage.clone();
    let (entered, release) = hold_next_claim(&storage);
    let mut session = AppSession::new(
        event_loop.ctx.model_slot.load().model.id.clone(),
        &event_loop.ctx.workspace_cwd,
    );
    session.meta.input_draft = Some(IMPLEMENTATION_PROMPT.into());
    session.set_parent(Some(ParentLink {
        session: event_loop.sessions[idx].id(),
        message: None,
    }));
    let (reply_tx, reply_rx) = flume::bounded(1);
    let target = RuntimeTarget::Replace {
        runtime: event_loop.sessions[idx].handles.identity(),
        kind: Some(SessionReplacementKind::Linked),
        reply: Some(reply_tx),
        saved_thinking: None,
    };
    event_loop.place_runtime(target, session, None);
    pump_until(event_loop, |_| !entered.is_empty());
    (entered.try_recv().unwrap(), release, reply_rx)
}

#[derive(Clone, Copy)]
enum Interruption {
    Quit,
    TabClosed,
    LeaseLost,
}

/// A session carrying an approved plan's prompt is never deleted when its
/// open cannot finish: it is parked and stays in the session list.
#[test_case(Interruption::Quit; "quit")]
#[test_case(Interruption::TabClosed; "tab_closed")]
#[test_case(Interruption::LeaseLost; "lease_lost")]
fn opening_session_with_a_prompt_is_parked_not_deleted(interruption: Interruption) {
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let spare = event_loop
            .ctx
            .spawn_runtime(event_loop.blank_seed(None).0, None)
            .unwrap();
        let idx = event_loop.push_runtime(spare);
        let (opening, release, reply_rx) = open_held_implementation(event_loop, idx);
        match interruption {
            Interruption::Quit => {}
            Interruption::TabClosed => release_runtime(event_loop.remove_runtime(idx)),
            Interruption::LeaseLost => mark_runtime_lock_lost(&mut event_loop.sessions[idx], false),
        }
        release.send(()).unwrap();

        match interruption {
            Interruption::Quit => event_loop.settle_openings(Instant::now() + RETIREMENT_TIMEOUT),
            Interruption::TabClosed | Interruption::LeaseLost => {
                pump_until(event_loop, |_| !reply_rx.is_empty());
                assert!(reply_rx.try_recv().unwrap().is_err());
            }
        }
        event_loop.join_retiring(Instant::now() + RETIREMENT_TIMEOUT);

        let parked = AppSession::load(opening, &storage).unwrap();
        assert_eq!(
            parked.meta.input_draft.as_deref(),
            Some(IMPLEMENTATION_PROMPT)
        );
    });
}
