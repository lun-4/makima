//! Who may write a session: the lease is held as long as anything of it is
//! left to save, and nothing is saved without it.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use std::{fs, mem, thread};

use makima_agent::session::SessionPersistence;
use makima_agent::session::writer::{Record, SessionWriter, StoredSession};
use makima_agent::test_util::{ForbidStoreCalls, GateCall, GateStore};
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_protocol::session::{CloseReason, OpenParams, OpenReason, OpenSession, SessionEnd};
use makima_providers::Message;
use makima_storage::StateDir;
use makima_storage::ordered_saves::OrderedSaves;
use makima_storage::plugin_session::PluginSession;
use makima_storage::session_lock::{self, LockBeat};
use makima_storage::sessions::{SESSIONS_DIR, SessionRecord};
use makima_storage::store::fault::FaultStore;
use makima_storage::store::sqlite::DB_FILE;
use makima_storage::store::{Store, StoreError, StoreStatus, install};
use test_case::test_case;

use super::super::lock::{
    HeartbeatCompletion, LockSettlement, SessionLockState, apply_heartbeat_completion, claim_lock,
    settle_lock_state,
};
use super::super::runtime::SessionRuntime;
use super::super::shutdown::{drain_writers, unsaved_notice};
use super::{
    Fixture, claim_as_another_process, current_seed, hand_lease_to_another_process,
    hold_next_claim, release, shut_down,
};
use crate::test_support::{HANG_GUARD, PluginHostTestExt, block_on_bounded, poll_until};

const STORE_COMPANION_SUFFIXES: [&str; 2] = ["-wal", "-shm"];
const IMPORT_LOCK_FILE: &str = "import.lock";
const LOCK_FILE_SUFFIXES: [&str; 3] = [".lock", ".lock.owner", ".jsonl"];
const UNSAVED: &str = "never saved";

fn title(text: &str) -> Vec<Record> {
    vec![SessionRecord::Title { title: text.into() }]
}

fn is_held(runtime: &SessionRuntime) -> bool {
    matches!(runtime.session_lock, Some(SessionLockState::Held(_)))
}

fn is_free(storage: &StateDir, id: MakimaId) -> bool {
    session_lock::claim(storage, &id).unwrap().is_some()
}

/// Starts a beat of {id}'s lease that ends as {beat} once the sender sends.
fn hold_beat(fixture: &Fixture, id: MakimaId, beat: LockBeat) -> flume::Sender<()> {
    let (entered, entry) = flume::bounded(1);
    let (release, gate) = flume::bounded(1);
    fixture.host.beat_for_test(id, move |lease| {
        entered.send(()).unwrap();
        gate.recv().unwrap();
        (lease, Ok(beat))
    });
    entry.recv_timeout(HANG_GUARD).unwrap();
    release
}

#[test]
fn lost_session_lock_stops_without_saving() {
    let fixture = Fixture::new();
    let mut runtime = fixture.runtime(fixture.blank());
    hand_lease_to_another_process(&fixture.storage, runtime.id());
    let lifetime = runtime.source.services.control.clone().unwrap().lifetime;
    let Some(SessionLockState::Held(mut lease)) = runtime.session_lock.take() else {
        panic!("heartbeat was already in flight")
    };
    assert_eq!(lease.heartbeat().unwrap(), LockBeat::Lost);

    apply_heartbeat_completion(
        &mut runtime,
        HeartbeatCompletion {
            result: Ok(LockBeat::Lost),
            lease: Some(lease),
            deleted: false,
        },
    );

    assert_eq!(runtime.ended.get(), Some(SessionEnd::LockLost));
    assert!(lifetime.is_cancelled());
    assert!(runtime.session_lock.is_none());
    release(runtime);
}

#[test]
fn late_heartbeat_signals_keep_the_lock_held() {
    let fixture = Fixture::new();
    let id = fixture.open(fixture.blank());
    let generation = fixture.live(id, |runtime| runtime.generation);
    let beat = hold_beat(&fixture, id, LockBeat::Held);
    assert!(!fixture.live(id, |runtime| is_held(runtime)));

    beat.send(()).unwrap();
    poll_until("the beat ends", || {
        fixture.live(id, |runtime| is_held(runtime)).then_some(())
    });
    for generation in [generation, generation] {
        fixture.host.complete_heartbeat(id, generation);
    }

    assert!(fixture.live(id, |runtime| is_held(runtime) && !runtime.has_ended()));
    assert!(!is_free(&fixture.storage, id));
}

#[test]
fn only_one_heartbeat_is_in_flight() {
    let fixture = Fixture::new();
    let id = fixture.open(fixture.blank());
    let beat = hold_beat(&fixture, id, LockBeat::Held);
    let second_ran = Arc::new(AtomicBool::new(false));
    let probe = Arc::clone(&second_ran);

    fixture.host.beat_for_test(id, move |lease| {
        probe.store(true, Ordering::SeqCst);
        (lease, Ok(LockBeat::Held))
    });
    beat.send(()).unwrap();
    poll_until("the beat ends", || {
        fixture.live(id, |runtime| is_held(runtime)).then_some(())
    });

    assert!(!second_ran.load(Ordering::SeqCst));
}

/// A beat can end while its session is away from the others to be reopened.
/// Nobody hears of it then, and the lease must not wait for that for good.
#[test]
fn heartbeat_that_ended_unheard_is_collected_by_the_next_beat() {
    let fixture = Fixture::new();
    let id = fixture.open(fixture.blank());
    let beat = hold_beat(&fixture, id, LockBeat::Held);
    let away = fixture.host.0.runtimes.lock_unpoisoned().remove(&id);
    let away = away.unwrap();
    let Some(SessionLockState::InFlight(ended)) = &away.session_lock else {
        panic!("the beat is in flight");
    };
    let ended = ended.clone();
    beat.send(()).unwrap();
    poll_until("the beat ends", || (!ended.is_empty()).then_some(()));
    // The signal looks the session up, so it has to be over by now.
    fixture.host.complete_heartbeat(id, away.generation);
    fixture.host.0.runtimes.lock_unpoisoned().insert(id, away);

    fixture.host.beat();

    poll_until("the lease beats on", || {
        fixture.live(id, |runtime| is_held(runtime)).then_some(())
    });
}

#[test]
fn settling_joins_an_in_flight_heartbeat_and_keeps_the_lock() {
    let fixture = Fixture::new();
    let id = fixture.open(fixture.blank());
    let beat = hold_beat(&fixture, id, LockBeat::Held);
    let state = fixture.live(id, |runtime| runtime.session_lock.take());
    let (settled_tx, settled) = flume::bounded(1);
    let settling = std::thread::spawn(move || {
        settled_tx
            .send(settle_lock_state(state, HANG_GUARD))
            .unwrap();
    });
    assert!(settled.try_recv().is_err());

    beat.send(()).unwrap();

    let LockSettlement::Held(lease) = settled.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("settling did not keep the held lease");
    };
    settling.join().unwrap();
    assert!(!is_free(&fixture.storage, id));
    lease.release().unwrap();
    assert!(!session_lock::open_elsewhere(&fixture.storage, &id).unwrap());
    assert!(is_free(&fixture.storage, id));
}

#[test]
fn shutdown_releases_the_lease_of_a_session_still_retiring() {
    let (_unstick, stuck) = flume::bounded::<()>(0);
    let fixture = Fixture::new();
    let ids = [
        fixture.open(fixture.saved_blank()),
        fixture.open(fixture.saved_blank()),
    ];
    fixture.host.stick_writer_for_test(ids[0], stuck);

    drop(fixture.host.close(ids[0], CloseReason::Replaced, async {}));
    shut_down(&fixture.host);

    let store = fixture.storage.store().unwrap();
    for id in ids {
        assert!(!store.open_elsewhere(&id.to_string(), None).unwrap());
        assert!(session_lock::held(&fixture.storage, &id).is_none());
    }
}

/// The plugin host keeps the orchestration beyond the shutdown. So the session
/// only ends here if the task that stops it ran to its end. The coordinator can
/// hold it for a moment after it has answered.
#[test]
fn shutdown_waits_until_a_replaced_session_has_ended() {
    let (unstick, stuck) = flume::bounded::<()>(0);
    let fixture = Fixture::new();
    let [old, new] = [(); 2].map(|()| fixture.open(fixture.saved_blank()));
    fixture.host.stick_writer_for_test(old, stuck);
    let journal = fixture.live(old, |runtime| {
        Arc::downgrade(&runtime.session.manager.journal())
    });
    let shown = fixture.live(new, |runtime| runtime.session.root().clone());
    drop(fixture.host.close(old, CloseReason::Replaced, async {}));
    let unsticks = thread::spawn(move || {
        poll_until("the shutdown to begin", || {
            shown.validate_live().is_err().then_some(())
        });
        drop(unstick);
    });

    shut_down(&fixture.host);

    assert!(session_lock::held(&fixture.storage, &old).is_none());
    unsticks.join().unwrap();
    poll_until("the old session to end", || {
        (journal.strong_count() == 0).then_some(())
    });
}

/// The old session is still live when its client leaves it, so what is
/// registered for it goes once it has stopped, and not only at the next change.
#[test_case(CloseReason::Replaced)]
#[test_case(CloseReason::Reset)]
#[test_case(CloseReason::Parked)]
fn a_session_ends_without_another_change_of_tabs(reason: CloseReason) {
    let fixture = Fixture::new();
    let [old, _new] = [(); 2].map(|()| fixture.open(fixture.saved_blank()));
    let journal = fixture.live(old, |runtime| {
        Arc::downgrade(&runtime.session.manager.journal())
    });
    block_on_bounded(fixture.host.close(old, reason, async {})).unwrap();
    fixture.plugins.collect_garbage_for_test().unwrap();
    poll_until("the old session to end", || {
        (journal.strong_count() == 0).then_some(())
    });
}

/// A quit neither waits for the executor to save, nor for longer than its
/// limit when the store hangs too.
#[test_case(false; "saves_the_records")]
#[test_case(true; "ends_at_the_limit_when_the_store_hangs")]
fn a_blocked_executor_does_not_hold_up_the_storage_drain(store_hangs: bool) {
    const LIMIT: Duration = Duration::from_millis(50);
    let (unstick, stuck) = flume::bounded::<()>(0);
    let fixture = Fixture::new();
    let id = fixture.open(fixture.saved_blank());
    fixture.host.stick_writer_for_test(id, stuck);
    let writer = fixture.live(id, |runtime| runtime.checkpoint.clone());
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
    thread::spawn(move || {
        drain_writers(&writers, limit);
        let _ = drained.send(());
    });

    assert_eq!(done.recv_timeout(HANG_GUARD), Ok(()));
    assert_eq!(unsaved_notice(&writer).is_some(), store_hangs);
}

/// Shutdown keeps each held lease beating until the writers drained and the
/// saves flushed, and a writer that never drains takes no time from the
/// saves: this one lands only after the lease beat twice.
#[test]
fn shutdown_beats_leases_through_the_storage_drain() {
    const BEATS_BEFORE_SAVE: usize = 2;
    let fixture = Fixture::new();
    let (beat_tx, beats) = flume::unbounded();
    let store = GateStore::new(fixture.storage.store().unwrap(), move |call| {
        if let GateCall::Heartbeat(_) = call {
            let _ = beat_tx.send(());
        }
        Ok(())
    });
    install(&fixture.storage, Arc::new(store));
    let (_unstick, stuck) = flume::bounded::<()>(0);
    let id = fixture.open(fixture.saved_blank());
    fixture.host.stick_writer_for_test(id, stuck);
    let saves = OrderedSaves::default();
    let saved = Arc::new(AtomicBool::new(false));
    let save = Arc::clone(&saved);
    saves.queue(move || {
        for _ in 0..BEATS_BEFORE_SAVE {
            beats.recv_timeout(HANG_GUARD).unwrap();
        }
        save.store(true, Ordering::SeqCst);
    });

    shut_down(&fixture.host);

    assert!(saved.load(Ordering::SeqCst));
}

#[test]
fn draining_the_writer_keeps_the_lock_until_it_is_released() {
    const FINAL_DRAFT: &str = "final checkpoint";
    let fixture = Fixture::new();
    let mut runtime = fixture.runtime(fixture.saved_blank());
    let id = runtime.id();
    let settled = settle_lock_state(runtime.session_lock.take(), HANG_GUARD);
    let LockSettlement::Held(lease) = settled else {
        panic!("runtime must retain its held lease");
    };
    let journal = runtime.session.manager.journal();
    journal.set_draft(MakimaId::generate(), None, Some(FINAL_DRAFT.into()), None);
    let writer = runtime.checkpoint.clone();

    release(runtime);
    assert!(!is_free(&fixture.storage, id));
    block_on_bounded(writer.drain()).unwrap();
    assert!(!is_free(&fixture.storage, id));

    lease.release().unwrap();
    assert!(is_free(&fixture.storage, id));
    let stored = fixture.load(id);
    assert_eq!(stored.meta.input_draft.as_deref(), Some(FINAL_DRAFT));
}

/// A beat that found the lease gone, or that shutdown gave up on, leaves
/// nothing that may still be saved.
#[test_case(LockBeat::Lost, HANG_GUARD; "loses_the_lock")]
#[test_case(LockBeat::Held, Duration::ZERO; "times_out")]
fn nothing_is_saved_after_an_in_flight_heartbeat(beat: LockBeat, timeout: Duration) {
    const BASELINE: &str = "stored before heartbeat";
    let fixture = Fixture::new();
    let mut session = fixture.blank();
    session.push_message(Message::user(BASELINE.into()));
    session.save(&fixture.storage).unwrap();
    let id = fixture.open(session);
    let lost = beat == LockBeat::Lost;
    let gate = hold_beat(&fixture, id, beat);
    let state = fixture.live(id, |runtime| runtime.session_lock.take());
    if lost {
        gate.send(()).unwrap();
    }
    let outcome = settle_lock_state(state, timeout);
    if lost {
        assert!(matches!(outcome, LockSettlement::Lost));
    } else {
        assert!(matches!(outcome, LockSettlement::TimedOut));
        gate.send(()).unwrap();
    }
    poll_until("the abandoned lease is released", || {
        session_lock::held(&fixture.storage, &id)
            .is_none()
            .then_some(())
    });

    let writer = fixture.live(id, |runtime| {
        let journal = runtime.session.manager.journal();
        journal.set_draft(MakimaId::generate(), None, Some(UNSAVED.into()), None);
        runtime.checkpoint.clone()
    });
    shut_down(&fixture.host);
    let _ = block_on_bounded(writer.drain());

    let stored = fixture.load(id);
    assert_eq!(stored.messages().len(), 1);
    assert_eq!(stored.messages()[0].user_text(), Some(BASELINE));
    assert!(stored.meta.input_draft.is_none());
}

#[test]
fn stale_heartbeat_signal_cannot_poison_a_reopened_session() {
    let fixture = Fixture::new();
    let id = fixture.open(fixture.blank());
    let (stale, seed) = fixture.live(id, |runtime| (runtime.generation, current_seed(runtime)));
    fixture.host.release_for_test(id);
    fixture.host.open_seed_for_test(seed, None).unwrap();
    let beat = hold_beat(&fixture, id, LockBeat::Held);

    fixture.host.complete_heartbeat(id, stale);

    fixture.live(id, |runtime| {
        assert_ne!(runtime.generation, stale);
        assert!(!runtime.has_ended());
        assert!(matches!(
            runtime.session_lock,
            Some(SessionLockState::InFlight(_))
        ));
    });
    beat.send(()).unwrap();
    poll_until("the beat ends", || {
        fixture.live(id, |runtime| is_held(runtime)).then_some(())
    });
}

/// A client that fails to start never runs the sessions it opened before.
#[test]
fn shutdown_releases_the_leases_of_sessions_that_never_ran() {
    let fixture = Fixture::new();
    let ids = [(); 2].map(|()| {
        let opened = fixture.host.open_seed_for_test(fixture.blank(), None);
        opened.unwrap().session_id
    });

    shut_down(&fixture.host);

    for id in ids {
        assert!(session_lock::held(&fixture.storage, &id).is_none());
        claim_as_another_process(&fixture.storage, id);
    }
}

#[test]
fn another_session_leaves_the_lock_of_the_one_it_replaces_until_that_closes() {
    let fixture = Fixture::new();
    let old = fixture.open(fixture.blank());

    let new = fixture.open(fixture.blank());

    assert!(session_lock::held(&fixture.storage, &old).is_some());
    let closed = fixture.host.close(old, CloseReason::Replaced, async {});
    block_on_bounded(closed).unwrap();
    assert!(is_free(&fixture.storage, old));
    assert!(session_lock::held(&fixture.storage, &new).is_some());
}

#[test]
fn session_open_elsewhere_is_refused_and_leaves_the_others_alone() {
    let fixture = Fixture::new();
    let id = fixture.open(fixture.blank());
    let look = |runtime: &mut SessionRuntime| {
        let (manager, root) = runtime.manager_and_root();
        let target = runtime.commands.target_for_test().id();
        (runtime.generation, manager.generation(), root, target)
    };
    let before = fixture.live(id, look);
    let provider = fixture.model_slot.load().provider.identity();
    let targets = fixture.commands.target_count();
    let owner = session_lock::held(&fixture.storage, &id);
    let target = fixture.blank();
    let foreign = claim_as_another_process(&fixture.storage, target.id);

    let refused = fixture.host.open_seed_for_test(target.clone(), None);

    let error = refused.unwrap_err().message;
    assert!(error.contains(session_lock::OPEN_ELSEWHERE_MSG), "{error}");
    assert_eq!(fixture.live(id, look), before);
    assert_eq!(fixture.model_slot.load().provider.identity(), provider);
    assert_eq!(fixture.commands.target_count(), targets);
    assert_eq!(session_lock::held(&fixture.storage, &id), owner);
    assert!(session_lock::open_elsewhere(&fixture.storage, &target.id).unwrap());
    fixture.storage.store().unwrap().release(&foreign).unwrap();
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
    let dir = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(dir.path().to_path_buf());
    let lease = claim_lock(&storage, &MakimaId::generate()).unwrap();

    let stray: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_type().unwrap().is_file())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| !is_store_file(name))
        .collect();
    assert!(stray.is_empty(), "{stray:?}");
    let lock_files: Vec<_> = files_under(&dir.path().join(SESSIONS_DIR))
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
fn parking_releases_the_lease_off_the_calling_thread() {
    let fixture = Fixture::new();
    let store = GateStore::new(fixture.storage.store().unwrap(), |_| Ok(()));
    install(&fixture.storage, Arc::new(store));
    let id = fixture.open(fixture.blank());
    {
        let _executor = ForbidStoreCalls::on_this_thread();
        let parked = fixture.host.close(id, CloseReason::Parked, async {});
        block_on_bounded(parked).unwrap();
    }
    assert!(is_free(&fixture.storage, id));
}

#[test]
fn abandoned_heartbeat_releases_its_lease_off_the_calling_thread() {
    let dir = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(dir.path().to_path_buf());
    let store = GateStore::new(storage.store().unwrap(), |_| Ok(()));
    install(&storage, Arc::new(store));
    let id = MakimaId::generate();
    let lease = session_lock::claim(&storage, &id).unwrap().unwrap();
    {
        let _loop = ForbidStoreCalls::on_this_thread();
        drop(HeartbeatCompletion {
            result: Ok(LockBeat::Held),
            lease: Some(lease),
            deleted: false,
        });
    }
    poll_until("the abandoned heartbeat releases its lease", || {
        session_lock::claim(&storage, &id).unwrap()
    });
}

/// A retirement that ends with records its writer could not save keeps the
/// writer, so the writer retries them and shutdown reports them.
#[test]
fn retired_writer_with_unsaved_records_stays_until_shutdown() {
    let fixture = Fixture::new();
    let id = fixture.open(fixture.saved_blank());
    let store = GateStore::new(fixture.storage.store().unwrap(), |call| match call {
        GateCall::Append(_) => Err(StoreError::Io(UNSAVED.into())),
        _ => Ok(()),
    });
    let writer = SessionWriter::with_store(Arc::new(store), &fixture.load(id));
    assert!(block_on_bounded(writer.append(title(UNSAVED))).is_err());
    let writer = SessionPersistence::from_writer(Arc::new(writer));
    let host = &fixture.host;
    block_on_bounded(host.retire_in_background(Some(writer), async { Ok(()) })).unwrap();
    poll_until("the retirement ends", || {
        let tasks = host.0.tasks.lock_unpoisoned();
        tasks.retiring[0].0.is_finished().then_some(())
    });

    block_on_bounded(host.retire_in_background(None, async { Ok(()) })).unwrap();

    let unsaved = shut_down(host).unsaved;
    assert_eq!(unsaved.len(), 1, "{unsaved:?}");
}

/// A session parked while the store is unreachable keeps its lease beating
/// and its writer's unsaved records: they land once the store is back, or
/// shutdown reports them.
#[test_case(true; "store_comes_back")]
#[test_case(false; "shutdown_while_disconnected")]
fn parked_session_keeps_unsaved_records_through_an_outage(reconnects: bool) {
    let fixture = Fixture::new();
    let storage = &fixture.storage;
    let fault = Arc::new(FaultStore::new(storage.store().unwrap()));
    let beaten = Arc::new(AtomicBool::new(false));
    let beat = Arc::clone(&beaten);
    let store = GateStore::new(Arc::clone(&fault) as Arc<dyn Store>, move |call| {
        if let GateCall::Heartbeat(_) = call {
            beat.store(true, Ordering::SeqCst);
        }
        Ok(())
    });
    install(storage, Arc::new(store));
    let id = fixture.open(fixture.saved_blank());
    let writer = SessionWriter::open_session(storage, &fixture.load(id)).unwrap();
    let persistence = fixture.live(id, |runtime| runtime.checkpoint.clone());
    fault.fail_writes(Some(StoreError::Disconnected));
    fault.set_status(Some(StoreStatus::Disconnected { since_ms: 0 }));
    assert!(block_on_bounded(writer.append(title(UNSAVED))).is_err());

    let parked = fixture.host.close(id, CloseReason::Parked, async {});
    let finished = || {
        let tasks = fixture.host.0.tasks.lock_unpoisoned();
        tasks.retiring.iter().all(|(task, _)| task.is_finished())
    };
    poll_until("the parked session holds its lease", || {
        (beaten.load(Ordering::SeqCst) || finished()).then_some(())
    });
    assert!(!finished());
    assert_eq!(persistence.status().unsaved_records, 1);

    if !reconnects {
        let deadline = Instant::now();
        let retiring = mem::take(&mut fixture.host.0.tasks.lock_unpoisoned().retiring);
        let unsaved = fixture.host.settle_retiring(Vec::new(), retiring, deadline);
        assert_eq!(unsaved.len(), 1, "{unsaved:?}");
    }
    fault.fail_writes(None);
    fault.set_status(None);
    if !reconnects {
        return;
    }
    block_on_bounded(parked).unwrap();
    let payloads = fixture.payloads(id);
    let landed = payloads.iter().filter(|line| line.contains(UNSAVED));
    assert_eq!(landed.count(), 1);
    assert_eq!(persistence.status().unsaved_records, 0);
    assert!(is_free(storage, id));
}

/// The exit line counts every record a writer could not save, once, and gives
/// the reason without the writer's own retry bookkeeping.
#[test]
fn unsaved_notice_counts_every_unsaved_record_once() {
    const COUNT: usize = 2;
    let fixture = Fixture::new();
    let session = fixture.blank();
    let store = GateStore::new(fixture.storage.store().unwrap(), |call| match call {
        GateCall::Append(_) => Err(StoreError::Disconnected),
        _ => Ok(()),
    });
    let writer = SessionWriter::with_store(Arc::new(store), &session);
    assert!(block_on_bounded(writer.append(title(UNSAVED))).is_err());
    drop(writer.append(title(UNSAVED)));
    let writer = SessionPersistence::from_writer(Arc::new(writer));

    assert_eq!(
        unsaved_notice(&writer),
        Some(format!(
            "{COUNT} records of session {} were not saved ({})",
            session.id,
            StoreError::Disconnected
        ))
    );
}

#[test]
fn shutdown_closes_a_session_still_opening() {
    let fixture = Fixture::new();
    let (entered, claim) = hold_next_claim(&fixture.storage);
    let _opened = fixture.host.open(OpenParams {
        session: OpenSession::New {
            model: None,
            id: None,
        },
        reason: OpenReason::Tab,
        in_place_of: None,
        beside: None,
        previous: None,
    });
    let opening = entered.recv_timeout(HANG_GUARD).unwrap();
    claim.send(()).unwrap();

    shut_down(&fixture.host);

    assert!(is_free(&fixture.storage, opening));
    assert!(StoredSession::load(opening, &fixture.storage).is_err());
}

/// Closing a session retires its plugin session; a plugin write stuck on the
/// store must not hold that up, and no write starts after it.
#[test]
fn retiring_a_plugin_session_does_not_wait_for_a_stuck_write() {
    const PLUGIN: &str = "owner";
    const KEY: &str = "record";
    const RETIRE_WAITED: &str = "retire waited for the stuck plugin write";
    let dir = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(dir.path().to_path_buf());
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
    install(&storage, Arc::new(store));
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
            let _loop = ForbidStoreCalls::on_this_thread();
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
