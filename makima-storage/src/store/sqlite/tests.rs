use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Barrier};
use std::thread;

use makima_domain::id::MakimaId;
use test_case::test_case;

use super::*;
use crate::session_lock::STALE_AFTER;
use crate::sessions::LOG_FORMAT_VERSION;
use crate::store::contract::{ContractStore, ManualClock, history_texts};
use crate::store::sqlite::checkpointer::WalFrames;
use crate::store::sqlite::connection::{AUTOCHECKPOINT_OFF, BULK_CHECKPOINT_PAGES};

const PID: u32 = 7;
const CWD: &str = "/work/project";
const PLUGIN: &str = "plugin";
const PLUGIN_KEY: &str = "slot";
const PLUGIN_VALUE: &str = "{}";
const VACUUM_RECORDS: usize = 64;
const VACUUM_RECORD_BYTES: usize = 16 * 1024;
const HISTORY_CAP: usize = 10;
const HISTORY_GAP: Duration = Duration::from_millis(1);
const IMPORTED_SHA: &str = "imported-log-digest";
const BEAT_STEP: Duration = Duration::from_secs(1);
const LEGACY_VERSION: u32 = 2;
const OLD_HOLDER: &str = "remote:old";
const NEW_HOLDER: &str = "remote:new";
const HISTORY_ENTRY: &str = "entry";
const SETTING_KEY: &str = "key";
const SETTING_VALUE: &str = "\"value\"";
const CHECKPOINT_WAIT: Duration = Duration::from_secs(10);
const SYNCHRONOUS_NORMAL: i64 = 1;
const SYNCHRONOUS_FULL: i64 = 2;
const PAST_STALE: Duration = Duration::from_secs(STALE_AFTER.as_secs() + 1);
const PAST_ORPHANED: Duration = Duration::from_secs(ORPHANED_AFTER.as_secs() + 1);
const NESTED_DIR: &str = "a/b";
const KEPT_FILE: &str = "file";
const ONE_ROW: ChunkLimits = ChunkLimits {
    bytes: usize::MAX,
    rows: 1,
};

thread_local! {
    /// The connection holding the write lock and the clock to move once a
    /// store connection waits for it.
    static BLOCKER: RefCell<Option<(Connection, ManualClock)>> = const { RefCell::new(None) };
    /// The reader a FULL checkpoint waits for, and the connection that runs
    /// a PASSIVE checkpoint meanwhile.
    static CHECKPOINT_RACE: RefCell<Option<(Connection, Connection)>> = const { RefCell::new(None) };
    static RACED: RefCell<Option<Option<WalFrames>>> = const { RefCell::new(None) };
}

fn sqlite_store(clock: Clock) -> ContractStore {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open_with_clock(dir.path(), clock).unwrap();
    ContractStore {
        store: Arc::new(store),
        root: dir.path().to_path_buf(),
        keep: Box::new(dir),
    }
}

crate::store_contract_tests!(sqlite_store);

fn msg(seq: usize, text: &str) -> RecordIn {
    RecordIn {
        kind: "msg".to_owned(),
        payload: format!(r#"{{"t":"msg","d":{{"text":"{text}"}},"seq":{seq}}}"#),
    }
}

fn published(store: &SqliteStore, records: Vec<RecordIn>) -> (String, LeaseToken) {
    published_as(store, records, LOG_FORMAT_VERSION)
}

fn published_as(
    store: &SqliteStore,
    records: Vec<RecordIn>,
    log_version: u32,
) -> (String, LeaseToken) {
    let id = MakimaId::generate().to_string();
    let lease = store.claim(&id, PID, None).unwrap().unwrap();
    store
        .publish_session(&lease, new_session(&id, log_version), 0, records)
        .unwrap();
    (id, lease)
}

fn new_session(id: &str, log_version: u32) -> NewSession {
    NewSession {
        id: id.to_owned(),
        cwd: CwdKey::new(CWD),
        parent_id: None,
        model: "{}".to_owned(),
        log_version,
        created_at: 1,
    }
}

fn set_phase(store: &SqliteStore, session_id: &str, phase: &str, at: SystemTime) {
    store
        .write
        .lock_unpoisoned()
        .execute(
            "UPDATE sessions SET phase = ?2, phase_at_ms = ?3 WHERE id = ?1",
            params![session_id, phase, epoch_ms(at)],
        )
        .unwrap();
}

fn count(store: &SqliteStore, sql: &str, session_id: &str) -> u64 {
    store
        .read()
        .unwrap()
        .query_row(sql, [session_id], |row| row.get(0))
        .unwrap()
}

fn session_rows(store: &SqliteStore, session_id: &str) -> u64 {
    count(
        store,
        "SELECT COUNT(*) FROM sessions WHERE id = ?1",
        session_id,
    )
}

fn plugin_rows(store: &SqliteStore, session_id: &str) -> u64 {
    count(
        store,
        "SELECT COUNT(*) FROM plugin_state WHERE session_id = ?1",
        session_id,
    )
}

fn beat_at(store: &SqliteStore, session_id: &str) -> u64 {
    count(
        store,
        "SELECT heartbeat_at_ms FROM session_leases WHERE session_id = ?1",
        session_id,
    )
}

fn archive(root: &Path, session_id: &str) -> PathBuf {
    root.join(SESSIONS_DIR).join(ARCHIVE_DIR).join(session_id)
}

#[test_case(IMPORTING; "importing")]
#[test_case(DELETING; "deleting")]
fn non_live_sessions_are_hidden(phase: &str) {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (id, lease) = published(&store, vec![msg(0, "a")]);
    set_phase(&store, &id, phase, clock.clock()());

    assert!(store.list(&ListFilter::default()).unwrap().is_empty());
    assert_eq!(store.latest(&CwdKey::new(CWD)).unwrap(), None);
    assert_eq!(store.journal_head(&id).unwrap(), None);
    assert_eq!(
        store.records(&id, None, usize::MAX),
        Err(StoreError::NotFound(id.clone()))
    );
    assert_eq!(store.claim(&id, PID, Some(&lease)).unwrap(), None);
    assert_eq!(
        store.append(&lease, &id, 1, vec![msg(1, "b")]),
        Err(StoreError::NotFound(id.clone()))
    );
}

#[cfg(unix)]
#[test]
fn nobody_else_reads_the_sessions() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let mode = |name: &str| {
        let metadata = fs::metadata(dir.path().join(name)).unwrap();
        metadata.permissions().mode() & 0o777
    };
    let store = SqliteStore::open(dir.path()).unwrap();
    assert_eq!(mode(DB_FILE), 0o600);
    assert_eq!(mode(&format!("{DB_FILE}-wal")), 0o600);
    drop(store);
    let archive = format!("{SESSIONS_DIR}/{ARCHIVE_DIR}");
    let snapshot = format!("{DB_FILE}.schema-0");
    fs::create_dir_all(dir.path().join(&archive)).unwrap();
    fs::write(dir.path().join(&snapshot), "").unwrap();
    for (name, open) in [(DB_FILE, 0o644), (&archive, 0o755), (&snapshot, 0o644)] {
        let permissions = fs::Permissions::from_mode(open);
        fs::set_permissions(dir.path().join(name), permissions).unwrap();
    }
    let _store = SqliteStore::open(dir.path()).unwrap();
    assert_eq!(mode(DB_FILE), 0o600);
    assert_eq!((mode(&archive), mode(&snapshot)), (0o700, 0o600));
}

#[test]
fn rewriting_session_is_hidden_until_its_head_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (id, lease) = published(&store, vec![msg(0, "a")]);
    set_phase(&store, &id, REWRITING, clock.clock()());

    assert!(store.list(&ListFilter::default()).unwrap().is_empty());
    assert_eq!(store.latest(&CwdKey::new(CWD)).unwrap(), None);
    assert_eq!(
        store.append(&lease, &id, 1, vec![msg(1, "b")]),
        Err(StoreError::NotFound(id.clone()))
    );
    assert!(store.journal_head(&id).unwrap().is_some());
    assert_eq!(store.list(&ListFilter::default()).unwrap().len(), 1);
}

enum AbandonedRewriteOp {
    Latest,
    Records,
    Delete,
}

/// A writer that died mid-rewrite leaves the session `rewriting`; a
/// long-lived store must not hide it from these until someone lists.
#[test_case(AbandonedRewriteOp::Latest; "latest_finds_it")]
#[test_case(AbandonedRewriteOp::Records; "records_reads_it")]
#[test_case(AbandonedRewriteOp::Delete; "delete_removes_it")]
fn abandoned_rewrite_is_finished_by(op: AbandonedRewriteOp) {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (id, lease) = published(&store, vec![msg(0, "a")]);
    set_phase(&store, &id, REWRITING, clock.clock()());
    clock.advance(ABANDONED_AFTER + BEAT_STEP);

    match op {
        AbandonedRewriteOp::Latest => {
            assert_eq!(store.latest(&CwdKey::new(CWD)).unwrap(), Some(id));
        }
        AbandonedRewriteOp::Records => {
            assert_eq!(
                store.records(&id, None, usize::MAX).unwrap().records.len(),
                1
            );
        }
        AbandonedRewriteOp::Delete => {
            store.delete_session(&id, Some(&lease)).unwrap();
            assert_eq!(session_rows(&store, &id), 0);
        }
    }
}

fn open(root: &Path, clock: &ManualClock) -> SqliteStore {
    SqliteStore::open_with_clock(root, clock.clock()).unwrap()
}

fn page_count(store: &SqliteStore) -> u64 {
    store
        .read()
        .unwrap()
        .pragma_query_value(None, "page_count", |row| row.get(0))
        .unwrap()
}

#[test]
fn delete_shrinks_file_after_incremental_vacuum() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), &ManualClock::default());
    let text = "x".repeat(VACUUM_RECORD_BYTES);
    let (id, lease) = published(
        &store,
        (0..VACUUM_RECORDS).map(|seq| msg(seq, &text)).collect(),
    );
    let before = page_count(&store);

    store.delete_session(&id, Some(&lease)).unwrap();

    assert!(page_count(&store) < before);
}

#[test]
fn input_history_concurrent_pushes_keep_both() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let stores = [open(dir.path(), &clock), open(dir.path(), &clock)];
    let barrier = Barrier::new(stores.len());

    thread::scope(|scope| {
        for (index, store) in stores.iter().enumerate() {
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                store
                    .push_input_history(&index.to_string(), HISTORY_CAP)
                    .unwrap();
            });
        }
    });

    let mut entries = history_texts(&stores[0], HISTORY_CAP);
    entries.sort();
    assert_eq!(entries, ["0", "1"]);
}

/// The import of makima 0.7.0 stamped every entry of the old file with the
/// time it ran.
#[test]
fn input_history_time_of_an_old_import_is_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    for entry in ["first", "second"] {
        store.push_input_history(entry, HISTORY_CAP).unwrap();
    }
    clock.advance(HISTORY_GAP);
    store.push_input_history("sent", HISTORY_CAP).unwrap();

    let times: Vec<_> = store
        .input_history(HISTORY_CAP)
        .unwrap()
        .into_iter()
        .map(|entry| entry.sent_at_ms)
        .collect();

    assert_eq!(times, [None, None, Some(epoch_ms(clock.clock()()))]);
}

#[test_case(|store, first| { store.remove_input_history(first).unwrap(); } ; "after_a_delete")]
#[test_case(|store, _| { store.push_input_history("sent", 2).unwrap(); } ; "after_a_trim")]
fn input_history_last_entry_of_an_old_import_has_no_time(lose_first: fn(&SqliteStore, u64)) {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let first = store.push_input_history("first", HISTORY_CAP).unwrap();
    store.push_input_history("second", HISTORY_CAP).unwrap();
    clock.advance(HISTORY_GAP);

    lose_first(&store, first);

    let oldest = store.input_history(HISTORY_CAP).unwrap().remove(0);
    assert_eq!((oldest.text.as_str(), oldest.sent_at_ms), ("second", None));
}

#[test]
fn heartbeat_busy_reports_held() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), &ManualClock::default());
    let lease = store
        .claim(&MakimaId::generate().to_string(), PID, None)
        .unwrap()
        .unwrap();
    store
        .heartbeat
        .lock_unpoisoned()
        .busy_timeout(Duration::ZERO)
        .unwrap();
    let mut blocker = connection::open(&dir.path().join(DB_FILE), Role::Write).unwrap();
    let busy = Transaction::new(&mut blocker, TransactionBehavior::Immediate).unwrap();
    busy.execute("DELETE FROM session_leases", []).unwrap();

    assert_eq!(store.heartbeat(&lease).unwrap(), LockBeat::Held);
    busy.rollback().unwrap();
    assert_eq!(store.heartbeat(&lease).unwrap(), LockBeat::Held);
}

#[test]
fn heartbeat_commits_between_delete_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let beating = open(dir.path(), &clock);
    let (id, lease) = published(
        &store,
        (0..=DELETE_CHUNK_ROWS).map(|seq| msg(seq, "a")).collect(),
    );
    let other = beating
        .claim(&MakimaId::generate().to_string(), PID, None)
        .unwrap()
        .unwrap();
    let (beats_tx, beats_rx) = mpsc::channel();
    let hook_clock = clock.clone();
    *store.chunk_hook.lock_unpoisoned() = Some(Box::new(move || {
        hook_clock.advance(BEAT_STEP);
        let beat = beating.heartbeat(&other).unwrap();
        let landed = beat_at(&beating, &other.session_id) == epoch_ms(hook_clock.clock()());
        beats_tx.send((beat, landed)).unwrap();
    }));

    store.delete_session(&id, Some(&lease)).unwrap();
    drop(store.chunk_hook.lock_unpoisoned().take());

    let beats: Vec<_> = beats_rx.iter().collect();
    assert_eq!(beats, [(LockBeat::Held, true), (LockBeat::Held, true)]);
}

fn plugin_state_for(store: &SqliteStore, session_id: &str) -> LeaseToken {
    let lease = store.claim(session_id, PID, None).unwrap().unwrap();
    store
        .plugin_state_put(&lease, PLUGIN, PLUGIN_KEY, PLUGIN_VALUE)
        .unwrap();
    lease
}

#[test]
fn open_sweeps_orphans_and_unfinished_phases() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (importing, _) = published(&store, vec![msg(0, "a")]);
    let (deleting, _) = published(&store, vec![msg(0, "a")]);
    set_phase(&store, &importing, IMPORTING, clock.clock()());
    set_phase(&store, &deleting, DELETING, clock.clock()());
    for id in [&importing, &deleting] {
        fs::create_dir_all(archive(dir.path(), id)).unwrap();
    }
    let unpublished = MakimaId::generate().to_string();
    let released = plugin_state_for(&store, &unpublished);
    store.release(&released).unwrap();
    clock.advance(ABANDONED_AFTER + BEAT_STEP);
    let claimed = MakimaId::generate().to_string();
    plugin_state_for(&store, &claimed);

    let reopened = open(dir.path(), &clock);

    assert_eq!(session_rows(&reopened, &importing), 0);
    assert_eq!(session_rows(&reopened, &deleting), 0);
    assert!(archive(dir.path(), &importing).exists());
    assert!(!archive(dir.path(), &deleting).exists());
    assert_eq!(plugin_rows(&reopened, &unpublished), 0);
    assert_eq!(plugin_rows(&reopened, &claimed), 1);
}

#[test]
fn sweep_keeps_leases_beaten_while_it_works() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let beating = open(dir.path(), &clock);
    let (importing, _) = published(&store, vec![msg(0, "a")]);
    set_phase(&store, &importing, IMPORTING, clock.clock()());
    let unpublished = MakimaId::generate().to_string();
    let lease = plugin_state_for(&beating, &unpublished);
    let hook_clock = clock.clone();
    *store.chunk_hook.lock_unpoisoned() = Some(Box::new(move || {
        hook_clock.advance(PAST_ORPHANED);
        assert_eq!(beating.heartbeat(&lease).unwrap(), LockBeat::Held);
    }));

    store.sweep();
    drop(store.chunk_hook.lock_unpoisoned().take());

    assert_eq!(plugin_rows(&store, &unpublished), 1);
    assert_eq!(
        count(
            &store,
            "SELECT COUNT(*) FROM session_leases WHERE session_id = ?1",
            &unpublished
        ),
        1
    );
}

#[test_case(Duration::ZERO, 1; "sweep_leaves_recent_delete_alone")]
#[test_case(ABANDONED_AFTER + BEAT_STEP, 0; "sweep_finishes_abandoned_deleting_row")]
fn sweep_deleting_row(age: Duration, rows_left: u64) {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (id, _) = published(&store, vec![msg(0, "a")]);
    set_phase(&store, &id, DELETING, clock.clock()());
    clock.advance(age);

    let reopened = open(dir.path(), &clock);

    assert_eq!(session_rows(&reopened, &id), rows_left);
}

/// A session whose cleanup fails on every try, as on a failing disk, is
/// logged and left; the store still opens and lists the rest.
#[test_case(REWRITING; "rewrite")]
#[test_case(IMPORTING; "import")]
fn failing_sweep_row_does_not_fail_open(phase: &str) {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (other, _) = published(&store, vec![msg(0, "a")]);
    let (stuck, _) = published(&store, vec![msg(0, "b")]);
    set_phase(&store, &stuck, phase, clock.clock()());
    drop(store);
    Connection::open(dir.path().join(DB_FILE))
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER stuck BEFORE UPDATE ON sessions WHEN OLD.id = '{stuck}'
             BEGIN SELECT RAISE(ABORT, 'stuck'); END"
        ))
        .unwrap();

    let reopened = SqliteStore::open_with_clock(dir.path(), clock.clock()).unwrap();

    let listed: Vec<String> = reopened
        .list(&ListFilter::default())
        .unwrap()
        .into_iter()
        .map(|summary| summary.id.to_string())
        .collect();
    assert_eq!(listed, [other]);
}

#[test]
fn sweep_skips_rows_owned_by_running_import() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (id, _) = published(&store, vec![msg(0, "a")]);
    set_phase(&store, &id, IMPORTING, clock.clock()());
    let _import = Lock::acquire(&dir.path().join(IMPORT_LOCK_FILE)).unwrap();

    let reopened = open(dir.path(), &clock);

    assert_eq!(session_rows(&reopened, &id), 1);
}

fn staged_rewrite(store: &SqliteStore) -> (String, LeaseToken) {
    let (id, lease) = published_as(store, vec![msg(0, "old")], LEGACY_VERSION);
    store
        .rewrite_legacy_stage(&lease, &id, 0, vec![msg(0, "new")])
        .unwrap();
    (id, lease)
}

fn staged_rows(store: &SqliteStore, session_id: &str) -> u64 {
    count(
        store,
        "SELECT COUNT(*) FROM legacy_rewrites WHERE session_id = ?1",
        session_id,
    )
}

#[test_case(false, Duration::ZERO, 1; "sweep_keeps_staged_rewrite_of_fresh_lease")]
#[test_case(false, PAST_STALE, 1; "sweep_keeps_staged_rewrite_of_stale_lease")]
#[test_case(false, PAST_ORPHANED, 0; "sweep_drops_staged_rewrite_of_orphaned_lease")]
#[test_case(true, Duration::ZERO, 0; "sweep_drops_staged_rewrite_without_lease")]
fn sweep_staged_rewrite(released: bool, age: Duration, rows_left: u64) {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (id, lease) = staged_rewrite(&store);
    if released {
        store.release(&lease).unwrap();
    }
    clock.advance(age);

    let reopened = open(dir.path(), &clock);

    assert_eq!(staged_rows(&reopened, &id), rows_left);
}

#[test]
fn delete_drops_staged_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), &ManualClock::default());
    let (id, lease) = staged_rewrite(&store);

    store
        .write(|tx| {
            tx.execute(
                "INSERT INTO imported_logs (session_id, sha256) VALUES (?1, ?2)",
                [id.as_str(), IMPORTED_SHA],
            )?;
            Ok(())
        })
        .unwrap();

    store.delete_session(&id, Some(&lease)).unwrap();

    assert_eq!(staged_rows(&store, &id), 0);
    assert_eq!(
        count(
            &store,
            "SELECT COUNT(*) FROM imported_logs WHERE session_id = ?1",
            &id
        ),
        0
    );
}

/// What a session that never published leaves is kept while its owner may
/// come back, and a cleanup with nothing to drop needs no write lock: it is
/// done while another connection holds one.
#[test_case(|store| store.sweep(); "sweep")]
#[test_case(|store| assert!(store.list(&ListFilter::default()).unwrap().is_empty()); "list")]
fn cleanup_with_nothing_to_drop_takes_no_write_lock(clean_up: fn(&SqliteStore)) {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let unpublished = MakimaId::generate().to_string();
    let lease = plugin_state_for(&store, &unpublished);
    store
        .publish_stage(&lease, &unpublished, 0, vec![msg(0, "staged")])
        .unwrap();
    clock.advance(PAST_STALE);
    static WAITED_FOR_WRITE: AtomicBool = AtomicBool::new(false);
    fn record_wait(_attempts: i32) -> bool {
        WAITED_FOR_WRITE.store(true, Ordering::SeqCst);
        false
    }
    store
        .write
        .lock_unpoisoned()
        .busy_handler(Some(record_wait))
        .unwrap();
    let mut blocker = connection::open(&dir.path().join(DB_FILE), Role::Write).unwrap();
    let busy = Transaction::new(&mut blocker, TransactionBehavior::Immediate).unwrap();
    busy.execute("DELETE FROM input_history", []).unwrap();

    clean_up(&store);
    busy.rollback().unwrap();
    assert!(!WAITED_FOR_WRITE.load(Ordering::SeqCst));
}

#[test_case(false; "reclaimed")]
#[test_case(true; "beaten")]
fn release_as_spares_lease_another_holder_took(beat: bool) {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), &ManualClock::default());
    let id = MakimaId::generate().to_string();
    let lease = store.claim_as(&id, PID, None, OLD_HOLDER).unwrap().unwrap();
    if beat {
        assert_eq!(
            store.heartbeat_as(&lease, NEW_HOLDER).unwrap(),
            LockBeat::Held
        );
    } else {
        store
            .claim_as(&id, PID, Some(&lease), NEW_HOLDER)
            .unwrap()
            .unwrap();
    }

    store.release_as(&lease, OLD_HOLDER).unwrap();
    assert!(store.open_elsewhere(&id, None).unwrap());
    store.release_as(&lease, NEW_HOLDER).unwrap();
    assert!(!store.open_elsewhere(&id, None).unwrap());
}

fn write_pragma(store: &SqliteStore, name: &str) -> i64 {
    store
        .write
        .lock_unpoisoned()
        .pragma_query_value(None, name, |row| row.get(0))
        .unwrap()
}

fn pragma(conn: &Mutex<Connection>, name: &str) -> i64 {
    conn.lock_unpoisoned()
        .pragma_query_value(None, name, |row| row.get(0))
        .unwrap()
}

#[test]
fn store_connections_commit_without_fsync_or_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open(dir.path()).unwrap();

    for conn in [&store.write, &store.heartbeat] {
        assert_eq!(pragma(conn, "synchronous"), SYNCHRONOUS_NORMAL);
        assert_eq!(pragma(conn, "wal_autocheckpoint"), AUTOCHECKPOINT_OFF);
    }
}

#[test_case(false, false, 0; "idle")]
#[test_case(true, false, 1; "after_commit")]
#[test_case(true, true, 0; "paused")]
fn background_checkpoints(commit: bool, paused: bool, expected: usize) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteStore::open(dir.path()).unwrap();
    store.checkpointer.set_paused(paused);
    if commit {
        store
            .push_input_history(HISTORY_ENTRY, HISTORY_CAP)
            .unwrap();
    }

    if expected > 0 {
        store.checkpointer.wait_for(expected, CHECKPOINT_WAIT);
    }
    store.checkpointer.stop();

    let ran = store.checkpointer.ran();
    assert_eq!(ran.len(), expected);
    for frames in ran {
        let (log, backfilled) = frames.unwrap();
        assert!(log > 0);
        assert_eq!(backfilled, log);
    }
}

#[test]
fn checkpoint_a_reader_blocks_is_retried_after_it_leaves() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open(dir.path()).unwrap();
    let reader = store.read().unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let _: i64 = reader
        .query_row("SELECT count(*) FROM sessions", [], |row| row.get(0))
        .unwrap();
    store
        .push_input_history(HISTORY_ENTRY, HISTORY_CAP)
        .unwrap();

    let blocked = store.checkpointer.wait_for(1, CHECKPOINT_WAIT);
    assert!(!blocked[0].is_some_and(|(log, backfilled)| backfilled >= log));
    reader.execute_batch("COMMIT").unwrap();

    let ran = store.checkpointer.wait_until(CHECKPOINT_WAIT, |ran| {
        ran.last().is_some_and(|frames| {
            frames.is_some_and(|(log, backfilled)| log > 0 && backfilled == log)
        })
    });
    assert!(ran.len() > 1);
}

#[test]
fn bulk_import_pauses_the_checkpointer() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open(dir.path()).unwrap();

    let bulk = store.bulk_import().unwrap();
    assert_eq!(
        write_pragma(&store, "wal_autocheckpoint"),
        BULK_CHECKPOINT_PAGES
    );
    assert!(store.checkpointer.is_paused());
    store
        .push_input_history(HISTORY_ENTRY, HISTORY_CAP)
        .unwrap();
    drop(bulk);

    assert_eq!(
        write_pragma(&store, "wal_autocheckpoint"),
        AUTOCHECKPOINT_OFF
    );
    assert!(!store.checkpointer.is_paused());
    assert_eq!(store.checkpointer.wait_for(1, CHECKPOINT_WAIT).len(), 1);
}

#[test]
fn write_state_rolls_back_everything_when_it_fails() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open(dir.path()).unwrap();

    let result = store.write_state(|state| {
        state.put_setting(SETTING_KEY, Some(SETTING_VALUE.to_owned()))?;
        state.push_input_history(HISTORY_ENTRY, HISTORY_CAP)?;
        Err::<(), _>(StoreError::NotFound(SETTING_KEY.to_owned()))
    });

    assert_eq!(result, Err(StoreError::NotFound(SETTING_KEY.to_owned())));
    assert_eq!(
        store.settings(&[SETTING_KEY.to_owned()]).unwrap()[0].value,
        None
    );
    assert!(store.input_history(HISTORY_CAP).unwrap().is_empty());
}

#[derive(Clone, Copy)]
enum DurableOp {
    ImportCommit,
    Delete,
    WriteState,
}

#[test_case(DurableOp::ImportCommit; "import_commit")]
#[test_case(DurableOp::Delete; "delete")]
#[test_case(DurableOp::WriteState; "write_state")]
fn durable_ops_commit_once_with_full_sync(op: DurableOp) {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), &ManualClock::default());
    let (id, lease) = published(&store, vec![msg(0, "durable")]);

    match op {
        DurableOp::ImportCommit => store
            .import_commit(&[ImportedLog {
                session_id: &id,
                fingerprint: None,
            }])
            .unwrap(),
        DurableOp::Delete => store.delete_session(&id, Some(&lease)).unwrap(),
        DurableOp::WriteState => store
            .write_state(|state| state.put_setting(SETTING_KEY, Some(SETTING_VALUE.to_owned())))
            .unwrap(),
    }

    assert_eq!(*store.durable_commits.lock_unpoisoned(), [SYNCHRONOUS_FULL]);
    assert_eq!(write_pragma(&store, "synchronous"), SYNCHRONOUS_NORMAL);
}

fn payloads(store: &SqliteStore, session_id: &str) -> Vec<String> {
    store
        .records(session_id, None, usize::MAX)
        .unwrap()
        .records
        .into_iter()
        .map(|record| record.payload)
        .collect()
}

fn texts(records: &[RecordIn]) -> Vec<String> {
    records
        .iter()
        .map(|record| record.payload.clone())
        .collect()
}

#[test]
fn heartbeat_commits_between_rewrite_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let beating = open(dir.path(), &clock);
    let (id, lease) = published_as(
        &store,
        vec![msg(0, "old"), msg(1, "old"), msg(2, "old")],
        LEGACY_VERSION,
    );
    let text = "x".repeat(WRITE_CHUNK_BYTES);
    let upgraded = vec![msg(0, &text), msg(1, &text)];
    store
        .rewrite_legacy_stage(&lease, &id, 0, upgraded.clone())
        .unwrap();
    let other = beating
        .claim(&MakimaId::generate().to_string(), PID, None)
        .unwrap()
        .unwrap();
    let (beats_tx, beats_rx) = mpsc::channel();
    let hook_clock = clock.clone();
    let hidden_id = id.clone();
    *store.chunk_hook.lock_unpoisoned() = Some(Box::new(move || {
        hook_clock.advance(BEAT_STEP);
        let beat = beating.heartbeat(&other).unwrap();
        let landed = beat_at(&beating, &other.session_id) == epoch_ms(hook_clock.clock()());
        let hidden = beating
            .snapshot(|tx| journal::records(tx, &hidden_id, LIVE, None, usize::MAX))
            .is_err();
        beats_tx.send((beat, landed, hidden)).unwrap();
    }));

    let ack = store
        .rewrite_legacy_commit(&lease, &id, LEGACY_VERSION, 3, 2)
        .unwrap();
    drop(store.chunk_hook.lock_unpoisoned().take());

    let beats: Vec<_> = beats_rx.iter().collect();
    assert_eq!(beats, [(LockBeat::Held, true, true); 3]);
    assert_eq!(ack.next_ord, 2);
    assert_eq!(payloads(&store, &id), texts(&upgraded));
    assert_eq!(
        store.journal_head(&id).unwrap().unwrap().log_version,
        LOG_FORMAT_VERSION
    );
}

/// A process that died mid-rewrite leaves the session hidden; once no one
/// has stepped it for `ABANDONED_AFTER`, the next list or claim on the same
/// long-lived store finishes it, while a fresh one is left to its writer.
#[test_case(BEAT_STEP, false; "fresh_rewrite_stays_hidden")]
#[test_case(ABANDONED_AFTER + BEAT_STEP, true; "stale_rewrite_rolls_forward")]
fn list_finishes_stale_rewrite(age: Duration, finished: bool) {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (id, lease) = published_as(&store, vec![msg(0, "old"), msg(1, "old")], LEGACY_VERSION);
    let upgraded = vec![msg(0, "new")];
    store
        .rewrite_legacy_stage(&lease, &id, 0, upgraded.clone())
        .unwrap();
    let expected = RewriteExpectation {
        log_version: LEGACY_VERSION,
        next_ord: 2,
        staged_count: 1,
    };
    store
        .write(|tx| journal::rewrite_begin(tx, &lease, &id, expected, clock.clock()()))
        .unwrap();
    clock.advance(age);

    let listed = store.list(&ListFilter::default()).unwrap();

    assert_eq!(listed.len(), usize::from(finished));
    if finished {
        assert_eq!(payloads(&store, &id), texts(&upgraded));
        assert_eq!(staged_rows(&store, &id), 0);
    }
}

#[test]
fn open_finishes_interrupted_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (id, lease) = published_as(
        &store,
        vec![msg(0, "old"), msg(1, "old"), msg(2, "old")],
        LEGACY_VERSION,
    );
    let upgraded = vec![msg(0, "new"), msg(1, "new")];
    store
        .rewrite_legacy_stage(&lease, &id, 0, upgraded.clone())
        .unwrap();
    let expected = RewriteExpectation {
        log_version: LEGACY_VERSION,
        next_ord: 3,
        staged_count: 2,
    };
    store
        .write(|tx| journal::rewrite_begin(tx, &lease, &id, expected, clock.clock()()))
        .unwrap();
    store
        .write(|tx| journal::rewrite_step(tx, &id, &ONE_ROW, clock.clock()()))
        .unwrap();
    drop(store);

    let reopened = open(dir.path(), &clock);

    assert_eq!(payloads(&reopened, &id), texts(&upgraded));
    assert_eq!(staged_rows(&reopened, &id), 0);
    let head = reopened.journal_head(&id).unwrap().unwrap();
    assert_eq!((head.log_version, head.next_ord), (LOG_FORMAT_VERSION, 2));
}

#[test]
fn failing_abandoned_rewrite_leaves_listing_and_claims_working() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (other, _) = published(&store, vec![msg(0, "a")]);
    let (id, lease) = published_as(&store, vec![msg(0, "old")], LEGACY_VERSION);
    store
        .rewrite_legacy_stage(&lease, &id, 0, vec![msg(0, "new")])
        .unwrap();
    let expected = RewriteExpectation {
        log_version: LEGACY_VERSION,
        next_ord: 1,
        staged_count: 1,
    };
    store
        .write(|tx| journal::rewrite_begin(tx, &lease, &id, expected, clock.clock()()))
        .unwrap();
    store.fail_rewrite_steps(Some(StoreError::Busy));
    clock.advance(ABANDONED_AFTER + BEAT_STEP);

    let listed: Vec<String> = store
        .list(&ListFilter::default())
        .unwrap()
        .into_iter()
        .map(|summary| summary.id.to_string())
        .collect();

    assert_eq!(listed, [other]);
    assert!(
        store
            .claim(&MakimaId::generate().to_string(), PID, None)
            .unwrap()
            .is_some()
    );
}

#[test_case(false; "on_open")]
#[test_case(true; "on_list")]
fn orphaned_lease_of_unpublished_session_is_dropped(on_list: bool) {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let orphaned = MakimaId::generate().to_string();
    plugin_state_for(&store, &orphaned);
    clock.advance(PAST_ORPHANED);
    let fresh = MakimaId::generate().to_string();
    store.claim(&fresh, PID, None).unwrap().unwrap();

    let store = if on_list {
        store.list(&ListFilter::default()).unwrap();
        store
    } else {
        drop(store);
        open(dir.path(), &clock)
    };

    let leases = |id: &str| {
        count(
            &store,
            "SELECT COUNT(*) FROM session_leases WHERE session_id = ?1",
            id,
        )
    };
    assert_eq!((leases(&orphaned), leases(&fresh)), (0, 1));
    let store = open(dir.path(), &clock);
    assert_eq!(plugin_rows(&store, &orphaned), 0);
}

/// An owner that stalls past staleness before its first write, as on a
/// suspended laptop, keeps its lease and all it wrote while nobody takes the
/// session over, whatever other makimas open or list meanwhile.
#[test]
fn stalled_owner_still_publishes_after_another_store_cleans_up() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let id = MakimaId::generate().to_string();
    let lease = plugin_state_for(&store, &id);
    store
        .publish_stage(&lease, &id, 0, vec![msg(0, "staged")])
        .unwrap();
    clock.advance(PAST_STALE);

    let other = open(dir.path(), &clock);
    other.list(&ListFilter::default()).unwrap();

    let ack = store
        .publish_session(
            &lease,
            new_session(&id, LOG_FORMAT_VERSION),
            1,
            vec![msg(1, "rest")],
        )
        .unwrap();
    assert_eq!(ack.next_ord, 2);
    assert_eq!(plugin_rows(&store, &id), 1);
}

#[test]
fn a_stale_lease_is_there_until_it_is_released() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let (id, lease) = published(&store, vec![msg(0, "a")]);
    clock.advance(PAST_STALE);
    assert!(store.has_lease(&id).unwrap());
    store.release(&lease).unwrap();
    assert!(!store.has_lease(&id).unwrap());
}

#[test]
fn heartbeat_commits_between_vacuum_steps() {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let beating = open(dir.path(), &clock);
    let text = "x".repeat(WRITE_CHUNK_BYTES * 3 / 4);
    let (id, lease) = published(&store, (0..2).map(|seq| msg(seq, &text)).collect());
    let other = beating
        .claim(&MakimaId::generate().to_string(), PID, None)
        .unwrap()
        .unwrap();
    let (beats_tx, beats_rx) = mpsc::channel();
    let hook_clock = clock.clone();
    *store.chunk_hook.lock_unpoisoned() = Some(Box::new(move || {
        hook_clock.advance(BEAT_STEP);
        beats_tx.send(beating.heartbeat(&other).unwrap()).unwrap();
    }));

    store.delete_session(&id, Some(&lease)).unwrap();
    drop(store.chunk_hook.lock_unpoisoned().take());

    let delete_chunk_and_vacuum_step = [LockBeat::Held; 2];
    assert_eq!(
        beats_rx.iter().collect::<Vec<_>>(),
        delete_chunk_and_vacuum_step
    );
    let free: i64 = store
        .read()
        .unwrap()
        .pragma_query_value(None, "freelist_count", |row| row.get(0))
        .unwrap();
    assert_eq!(free, 0);
}

/// Busy handler: lets the blocked connection through only after the clock
/// moved, so a time read before the wait is the old one.
fn release_blocker(_attempt: i32) -> bool {
    BLOCKER.with_borrow_mut(|blocker| {
        if let Some((connection, clock)) = blocker.take() {
            clock.advance(BEAT_STEP);
            drop(connection);
        }
    });
    true
}

enum LeaseOp {
    Claim,
    Heartbeat,
}

#[test_case(LeaseOp::Claim; "claim")]
#[test_case(LeaseOp::Heartbeat; "heartbeat")]
fn lease_time_is_read_after_the_lock(op: LeaseOp) {
    let dir = tempfile::tempdir().unwrap();
    let clock = ManualClock::default();
    let store = open(dir.path(), &clock);
    let id = MakimaId::generate().to_string();
    let lease =
        matches!(op, LeaseOp::Heartbeat).then(|| store.claim(&id, PID, None).unwrap().unwrap());
    let blocker = connection::open(&dir.path().join(DB_FILE), Role::Write).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    BLOCKER.set(Some((blocker, clock.clone())));
    let waiting = match op {
        LeaseOp::Claim => &store.write,
        LeaseOp::Heartbeat => &store.heartbeat,
    };
    waiting
        .lock_unpoisoned()
        .busy_handler(Some(release_blocker))
        .unwrap();

    match &lease {
        Some(lease) => assert_eq!(store.heartbeat(lease).unwrap(), LockBeat::Held),
        None => assert!(store.claim(&id, PID, None).unwrap().is_some()),
    }

    assert!(BLOCKER.with_borrow(Option::is_none));
    assert_eq!(beat_at(&store, &id), epoch_ms(clock.clock()()));
}

/// Busy handler of a FULL checkpoint waiting for a reader, so it holds the
/// checkpoint lock: runs a PASSIVE one, then lets the reader go.
fn passive_checkpoint_during_full(_attempt: i32) -> bool {
    CHECKPOINT_RACE.with_borrow_mut(|race| {
        if let Some((reader, passive)) = race.take() {
            RACED.set(Some(checkpoint(&passive)));
            drop(reader);
        }
    });
    true
}

#[test]
fn checkpoint_that_found_another_running_is_incomplete() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), &ManualClock::default());
    store.checkpointer.set_paused(true);
    let path = dir.path().join(DB_FILE);
    published(&store, vec![msg(0, "a")]);
    let reader = connection::open(&path, Role::Read).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let _: i64 = reader
        .query_row("SELECT COUNT(*) FROM sessions", [], |row| row.get(0))
        .unwrap();
    published(&store, vec![msg(0, "b")]);
    let mut full = connection::open(&path, Role::Write).unwrap();
    full.busy_handler(Some(passive_checkpoint_during_full))
        .unwrap();
    CHECKPOINT_RACE.set(Some((reader, connection::open(&path, Role::Read).unwrap())));

    full.query_row("PRAGMA wal_checkpoint(FULL)", [], |_| Ok(()))
        .unwrap();

    let raced = RACED
        .take()
        .expect("the FULL checkpoint waited for the reader");
    assert_eq!(raced, None);
}

/// A release leaves the row free, so the old owner's next beat claims it
/// back; a takeover replaces the owner at once, so that beat finds it lost.
#[test_case(false => LockBeat::Claimed; "release_lets_the_old_beat_reclaim")]
#[test_case(true => LockBeat::Lost; "takeover_sticks")]
fn old_owner_beat_after_handover(take_over: bool) -> LockBeat {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), &ManualClock::default());
    let (id, lease) = published(&store, vec![msg(0, "a")]);
    if take_over {
        store.take_over_lease(&id, PID + 1).unwrap();
    } else {
        store.release(&lease).unwrap();
    }
    store.heartbeat(&lease).unwrap()
}

/// Below the id checks of every write: a path that is no single plain
/// component never reaches the session trees.
#[test_case("."; "current_dir")]
#[test_case(""; "empty")]
#[test_case("a/b"; "nested")]
fn session_files_survive_a_non_id(session_id: &str) {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path(), &ManualClock::default());
    let sessions = dir.path().join(SESSIONS_DIR);
    let kept = [OFFLOAD_DIR, ARCHIVE_DIR, PLUGIN_STATE_DIR]
        .map(|tree| sessions.join(tree).join(NESTED_DIR).join(KEPT_FILE));
    for file in &kept {
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, "data").unwrap();
    }

    store.remove_session_files(session_id);

    for file in &kept {
        assert!(file.exists(), "{} was removed", file.display());
    }
}

#[test]
fn an_open_store_notices_a_newer_makima_migrating_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open(dir.path()).unwrap();
    assert_eq!(store.schema_version(), Ok(supported_schema()));
    let newer = connection::open(&dir.path().join(DB_FILE), Role::Write).unwrap();
    newer
        .pragma_update(None, "user_version", supported_schema() + 1)
        .unwrap();
    assert_eq!(store.schema_version(), Ok(supported_schema() + 1));
}
