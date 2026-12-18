use std::io::Write;
use std::sync::{Barrier, mpsc};
use std::thread;

use rusqlite::Connection;
use test_case::test_case;

use super::*;
use crate::session_lock::STALE_AFTER;
use crate::store::clock::epoch_ms;
use crate::store::contract::ManualClock;
use crate::store::sqlite::DB_FILE;
use crate::store::{LeaseToken, ListFilter, LockBeat};

const CWD: &str = "/work/project";
const HANG_GUARD: Duration = Duration::from_secs(30);
const PID: u32 = 7;
const TITLE: &str = "Imported title";
const UPDATED_AT: u64 = 5;
const NEXT_SEQ: u64 = 3;
const LEGACY_PID: &str = "4242";
const RELEASED: &str = "released";
const TORN_TAIL: &str = r#"{"t":"msg","d":{"te"#;
const PLUGIN: &str = "plugin";
const PLUGIN_KEY: &str = "slot";
const PLUGIN_VALUE: &str = r#"{"n":1}"#;
/// The log format v0.7.4, the last release before the store, still writes.
const OLDER_RELEASE_LOG_VERSION: u32 = 3;
const NEWER_PLUGIN_VALUE: &str = r#"{"n":2}"#;
const NOT_JSON: &str = "not json";
const FUTURE_FEATURE: &str = "future";
const FEATURE_HEADER: &str =
    r#"{"t":"header","v":4,"id":"x","model":"m","cwd":"/p","created_at":1,"features":["future"]}"#;
const UNKNOWN_VERSION: u32 = 9;
const UNKNOWN_VERSION_HEADER: &str =
    r#"{"t":"header","v":9,"id":"x","model":"m","cwd":"/p","created_at":1}"#;
const TAMPERED: &str = "tampered";
const RACING_SESSIONS: usize = 3;
const STAGED_SESSIONS: usize = 3;
const BEAT_STEP: Duration = Duration::from_secs(1);
const PAST_STALE: Duration = Duration::from_secs(STALE_AFTER.as_secs() + 1);

/// Fields drop in order: the store closes before its directory goes.
struct Fixture {
    store: SqliteStore,
    clock: ManualClock,
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let clock = ManualClock::default();
        let store = SqliteStore::open_with_clock(dir.path(), clock.clock()).unwrap();
        fs::create_dir_all(dir.path().join(SESSIONS_DIR)).unwrap();
        Self { store, clock, dir }
    }

    fn reopen(&self) -> SqliteStore {
        SqliteStore::open_with_clock(self.dir.path(), self.clock.clock()).unwrap()
    }

    fn state(&self) -> StateDir {
        StateDir::from_path(self.dir.path().to_path_buf())
    }

    fn sessions(&self) -> PathBuf {
        self.dir.path().join(SESSIONS_DIR)
    }

    fn log(&self, id: &str) -> PathBuf {
        self.sessions().join(format!("{id}.{LOG_EXTENSION}"))
    }

    fn lock(&self, id: &str, suffix: &str) -> PathBuf {
        self.sessions().join(format!("{id}{suffix}"))
    }

    fn archive(&self, id: &str) -> PathBuf {
        self.sessions().join(ARCHIVE_DIR).join(id)
    }

    fn archived_log(&self, id: &str, version: u32) -> PathBuf {
        self.archive(id).join(format!("v{version}.{LOG_EXTENSION}"))
    }

    fn import(&self) -> ImportSummary {
        import_legacy(&self.store, &self.state(), &mut |_| {}).unwrap()
    }

    fn write_log(&self, id: &str, lines: &[String], tail: &str) -> Vec<u8> {
        let mut bytes = lines.iter().fold(String::new(), |mut log, line| {
            log.push_str(line);
            log.push('\n');
            log
        });
        bytes.push_str(tail);
        fs::write(self.log(id), &bytes).unwrap();
        bytes.into_bytes()
    }

    fn payloads(&self, id: &str) -> Vec<String> {
        self.store
            .load_all(id)
            .unwrap()
            .into_iter()
            .map(|record| record.payload)
            .collect()
    }

    fn db(&self) -> Connection {
        Connection::open(self.dir.path().join(DB_FILE)).unwrap()
    }
}

fn new_id() -> String {
    MakimaId::generate().to_string()
}

fn header(id: &str, version: u32) -> String {
    format!(
        r#"{{"t":"header","v":{version},"id":"{id}","model":"anthropic/claude","cwd":"{CWD}","created_at":1}}"#
    )
}

/// A log in the shape each version wrote, summarized as one message titled
/// `TITLE`, updated at `UPDATED_AT`, with `NEXT_SEQ` as the next seq.
fn log_lines(id: &str, version: u32) -> Vec<String> {
    let by_version = match version {
        2 => r#"{"t":"queued","messages":[],"seq":1}"#,
        3 => r#"{"t":"agent","seq":1,"journal_seq":1,"d":{}}"#,
        _ => r#"{"t":"draft","text":"wip","seq":1}"#,
    };
    vec![
        header(id, version),
        r#"{"t":"msg","d":{"role":"user","content":"hi"},"seq":0}"#.to_owned(),
        by_version.to_owned(),
        format!(
            r#"{{"t":"meta","title":"{TITLE}","updated_at":{UPDATED_AT},"token_usage":{{}},"seq":2}}"#
        ),
    ]
}

fn imported(count: usize) -> ImportSummary {
    ImportSummary {
        imported: count,
        ..ImportSummary::default()
    }
}

fn set_mtime(path: &Path, at: SystemTime) {
    File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(at)
        .unwrap();
}

#[test_case(2; "v2")]
#[test_case(3; "v3")]
#[test_case(4; "v4")]
fn import_v2_v3_v4_logs(version: u32) {
    let fx = Fixture::new();
    let id = new_id();
    let lines = log_lines(&id, version);
    let source = fx.write_log(&id, &lines, "");

    assert_eq!(fx.import(), imported(1));

    assert_eq!(fx.payloads(&id), lines);
    let head = fx.store.journal_head(&id).unwrap().unwrap();
    assert_eq!(
        (head.log_version, head.next_ord, head.next_seq),
        (version, lines.len() as u64, NEXT_SEQ)
    );
    let listed = fx.store.list(&ListFilter::default()).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        (
            listed[0].title.as_str(),
            listed[0].message_count,
            listed[0].updated_at
        ),
        (TITLE, 1, UPDATED_AT)
    );
    assert_eq!(fs::read(fx.archived_log(&id, version)).unwrap(), source);
    assert!(!fx.log(&id).exists());
}

#[test]
fn import_cuts_torn_tail() {
    let fx = Fixture::new();
    let id = new_id();
    let lines = log_lines(&id, LOG_FORMAT_VERSION);
    let source = fx.write_log(&id, &lines, TORN_TAIL);

    assert_eq!(fx.import(), imported(1));

    assert_eq!(fx.payloads(&id), lines);
    assert_eq!(
        fs::read(fx.archived_log(&id, LOG_FORMAT_VERSION)).unwrap(),
        source
    );
}

#[test_case(NOT_JSON, ImportError::Header(serde_json::from_str::<LegacyHeader>(NOT_JSON).err().unwrap()); "corrupt_header")]
#[test_case(FEATURE_HEADER, ImportError::Features(BTreeSet::from([FUTURE_FEATURE.to_owned()])); "feature_log")]
#[test_case(UNKNOWN_VERSION_HEADER, ImportError::Version(UNKNOWN_VERSION); "unknown_version")]
fn import_leaves_corrupt_and_feature_logs(first_line: &str, expected: ImportError) {
    let fx = Fixture::new();
    let bad = new_id();
    let good = new_id();
    let source = fx.write_log(&bad, &[first_line.to_owned()], "");
    fx.write_log(&good, &log_lines(&good, LOG_FORMAT_VERSION), "");

    let summary = fx.import();

    assert_eq!(summary.imported, 1);
    assert_eq!(
        summary.failed,
        [ImportFailure {
            session_id: bad.clone(),
            error: expected.to_string(),
        }]
    );
    assert_eq!(fs::read(fx.log(&bad)).unwrap(), source);
    assert_eq!(fx.store.journal_head(&bad).unwrap(), None);
    assert!(!fx.archive(&bad).exists());
}

/// A failed import removes the lock file it created, and keeps one it found.
#[test_case(false; "created")]
#[test_case(true; "found")]
fn failed_import_removes_only_a_lock_file_it_created(found: bool) {
    let fx = Fixture::new();
    let id = new_id();
    fx.write_log(&id, &[NOT_JSON.to_owned()], "");
    let lock = fx.lock(&id, LOCK_SUFFIX);
    if found {
        fs::write(&lock, RELEASED).unwrap();
    }

    let summary = fx.import();

    assert_eq!(summary.failed.len(), 1);
    assert_eq!(lock.exists(), found);
}

#[test_case(LEGACY_PID, PAST_STALE; "stale_lease")]
#[test_case(RELEASED, Duration::ZERO; "released_lease")]
fn import_removes_legacy_lock_files(record: &str, age: Duration) {
    let fx = Fixture::new();
    let id = new_id();
    fx.write_log(&id, &log_lines(&id, LOG_FORMAT_VERSION), "");
    let lock = fx.lock(&id, LOCK_SUFFIX);
    fs::write(&lock, record).unwrap();
    fs::write(fx.lock(&id, OWNER_SUFFIX), format!("{record} token")).unwrap();
    set_mtime(&lock, fx.clock.clock()() - age);

    assert_eq!(fx.import(), imported(1));

    assert!(!lock.exists());
    assert!(!fx.lock(&id, OWNER_SUFFIX).exists());
}

#[test]
fn import_removes_orphaned_legacy_locks_unless_held() {
    let fx = Fixture::new();
    let (stale, owner_only, held) = (new_id(), new_id(), new_id());
    let stale_lock = fx.lock(&stale, LOCK_SUFFIX);
    fs::write(&stale_lock, LEGACY_PID).unwrap();
    fs::write(fx.lock(&stale, OWNER_SUFFIX), format!("{LEGACY_PID} token")).unwrap();
    set_mtime(&stale_lock, fx.clock.clock()() - PAST_STALE);
    fs::write(
        fx.lock(&owner_only, OWNER_SUFFIX),
        format!("{LEGACY_PID} token"),
    )
    .unwrap();
    let held_lock = fx.lock(&held, LOCK_SUFFIX);
    fs::write(&held_lock, LEGACY_PID).unwrap();
    set_mtime(&held_lock, fx.clock.clock()());

    assert_eq!(fx.import(), ImportSummary::default());

    assert!(!stale_lock.exists());
    assert!(!fx.lock(&stale, OWNER_SUFFIX).exists());
    assert!(!fx.lock(&owner_only, OWNER_SUFFIX).exists());
    assert!(held_lock.exists());
}

#[test]
fn import_skips_fresh_legacy_lock_then_imports_later() {
    let fx = Fixture::new();
    let id = new_id();
    let lines = log_lines(&id, LOG_FORMAT_VERSION);
    fx.write_log(&id, &lines, "");
    let lock = fx.lock(&id, LOCK_SUFFIX);
    fs::write(&lock, LEGACY_PID).unwrap();
    set_mtime(&lock, fx.clock.clock()());

    assert_eq!(
        fx.import(),
        ImportSummary {
            skipped: vec![id.clone()],
            ..ImportSummary::default()
        }
    );
    assert!(fx.log(&id).exists());
    assert!(lock.exists());
    assert_eq!(fx.store.journal_head(&id).unwrap(), None);

    fx.clock.advance(PAST_STALE);

    assert_eq!(fx.import(), imported(1));
    assert_eq!(fx.payloads(&id), lines);
    assert!(!lock.exists());
}

#[test]
fn import_skips_log_whose_legacy_lock_is_held() {
    let fx = Fixture::new();
    let id = new_id();
    fx.write_log(&id, &log_lines(&id, LOG_FORMAT_VERSION), "");
    let held = File::create(fx.lock(&id, LOCK_SUFFIX)).unwrap();
    held.try_lock().unwrap();

    assert_eq!(fx.import().skipped, [id]);

    drop(held);
    assert_eq!(fx.import(), imported(1));
}

#[test_case(true; "restored_by_move")]
#[test_case(false; "restored_by_copy")]
fn import_is_idempotent_after_crash_before_move(moved_back: bool) {
    let fx = Fixture::new();
    let id = new_id();
    let lines = log_lines(&id, LOG_FORMAT_VERSION);
    let source = fx.write_log(&id, &lines, TORN_TAIL);
    assert_eq!(fx.import(), imported(1));
    let archived = fx.archived_log(&id, LOG_FORMAT_VERSION);
    if moved_back {
        fs::rename(&archived, fx.log(&id)).unwrap();
    } else {
        fs::copy(&archived, fx.log(&id)).unwrap();
    }

    assert_eq!(fx.import(), imported(1));

    assert_eq!(fx.payloads(&id), lines);
    assert_eq!(fs::read(&archived).unwrap(), source);
    assert!(!fx.log(&id).exists());
}

#[test]
fn import_reports_conflict_with_different_stored_journal() {
    let fx = Fixture::new();
    let id = new_id();
    let lines = log_lines(&id, LOG_FORMAT_VERSION);
    fx.write_log(&id, &lines, "");
    fx.import();
    fs::remove_file(fx.archived_log(&id, LOG_FORMAT_VERSION)).unwrap();
    let source = fx.write_log(&id, &[lines[0].clone(), resumed_msg(TAMPERED)], "");

    let summary = fx.import();

    assert_eq!(
        summary.failed,
        [ImportFailure {
            session_id: id.clone(),
            error: ImportError::StoredJournalDiffers.to_string(),
        }]
    );
    assert_eq!(fs::read(fx.log(&id)).unwrap(), source);
    assert_eq!(fx.payloads(&id), lines);
}

fn resumed_msg(text: &str) -> String {
    format!(r#"{{"t":"msg","d":{{"role":"user","content":"{text}"}},"seq":9}}"#)
}

fn record(payload: String) -> RecordIn {
    RecordIn {
        kind: kind_of(&payload),
        payload,
    }
}

/// Imports a log, then leaves it in place as if moving it to the archive
/// failed, and resumes the session: a v2 log is upgraded first.
fn resume_unarchived(fx: &Fixture, id: &str, version: u32) -> (Vec<u8>, LeaseToken) {
    let lines = log_lines(id, version);
    let source = fx.write_log(id, &lines, "");
    assert_eq!(fx.import(), imported(1));
    fs::rename(fx.archived_log(id, version), fx.log(id)).unwrap();
    let lease = fx.store.claim(id, PID, None).unwrap().unwrap();
    let mut next_ord = lines.len() as u64;
    if version < LOG_FORMAT_VERSION {
        let upgraded: Vec<RecordIn> = log_lines(id, LOG_FORMAT_VERSION)
            .into_iter()
            .map(record)
            .collect();
        let staged = upgraded.len() as u64;
        fx.store
            .rewrite_legacy_stage(&lease, id, 0, upgraded)
            .unwrap();
        next_ord = fx
            .store
            .rewrite_legacy_commit(&lease, id, version, next_ord, staged)
            .unwrap()
            .next_ord;
    }
    fx.store
        .append(&lease, id, next_ord, vec![record(resumed_msg("later"))])
        .unwrap();
    (source, lease)
}

#[test_case(2; "upgraded_v2")]
#[test_case(OLDER_RELEASE_LOG_VERSION; "upgraded_v3")]
#[test_case(LOG_FORMAT_VERSION; "grown_v4")]
fn import_archives_log_of_session_resumed_before_its_move(version: u32) {
    let fx = Fixture::new();
    let id = new_id();
    let (source, _) = resume_unarchived(&fx, &id, version);
    let stored = fx.payloads(&id);

    assert_eq!(fx.import(), imported(1));

    assert!(!fx.log(&id).exists());
    assert_eq!(fs::read(fx.archived_log(&id, version)).unwrap(), source);
    assert_eq!(fx.payloads(&id), stored);
}

#[test]
fn import_refuses_log_an_older_makima_appended_to_after_the_upgrade() {
    let fx = Fixture::new();
    let id = new_id();
    resume_unarchived(&fx, &id, OLDER_RELEASE_LOG_VERSION);
    let mut log = File::options().append(true).open(fx.log(&id)).unwrap();
    writeln!(log, "{}", resumed_msg("written by the older makima")).unwrap();
    let source = fs::read(fx.log(&id)).unwrap();

    let summary = fx.import();

    assert_eq!(
        summary.failed,
        [ImportFailure {
            session_id: id.clone(),
            error: ImportError::StoredJournalDiffers.to_string(),
        }]
    );
    assert_eq!(fs::read(fx.log(&id)).unwrap(), source);
    assert!(!fx.archived_log(&id, OLDER_RELEASE_LOG_VERSION).exists());
}

#[test]
fn import_keeps_plugin_state_a_resumed_session_wrote() {
    let fx = Fixture::new();
    let id = new_id();
    let (_, lease) = resume_unarchived(&fx, &id, LOG_FORMAT_VERSION);
    let plugin_dir = fx.sessions().join(PLUGIN_STATE_DIR).join(&id);
    fs::create_dir_all(plugin_dir.join(PLUGIN)).unwrap();
    let file = Path::new(PLUGIN).join(format!("{PLUGIN_KEY}.{PLUGIN_RECORD_EXTENSION}"));
    fs::write(plugin_dir.join(file), PLUGIN_VALUE).unwrap();
    fx.store
        .plugin_state_put(&lease, PLUGIN, PLUGIN_KEY, NEWER_PLUGIN_VALUE)
        .unwrap();

    assert_eq!(fx.import(), imported(1));

    assert_eq!(
        fx.store
            .plugin_state_get(&lease, PLUGIN, PLUGIN_KEY)
            .unwrap()
            .as_deref(),
        Some(NEWER_PLUGIN_VALUE)
    );
}

#[test]
fn import_verification_mismatch_rolls_back() {
    let fx = Fixture::new();
    let id = new_id();
    let source = fx.write_log(&id, &log_lines(&id, LOG_FORMAT_VERSION), "");
    let mut tamper = Some(fx.db());
    fx.store.set_chunk_hook(Some(Box::new(move || {
        if let Some(db) = tamper.take() {
            db.execute("UPDATE records SET payload = ?1 WHERE ord = 0", [TAMPERED])
                .unwrap();
        }
    })));

    let summary = fx.import();
    fx.store.set_chunk_hook(None);

    assert_eq!(
        summary.failed,
        [ImportFailure {
            session_id: id.clone(),
            error: ImportError::VerificationFailed.to_string(),
        }]
    );
    let rows: u64 = fx
        .db()
        .query_row("SELECT COUNT(*) FROM records", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 0);
    assert_eq!(fx.store.journal_head(&id).unwrap(), None);
    assert_eq!(fs::read(fx.log(&id)).unwrap(), source);
    assert!(!fx.archive(&id).exists());
}

#[test]
fn heartbeat_commits_between_import_chunks() {
    let fx = Fixture::new();
    let id = new_id();
    let text = "x".repeat(WRITE_CHUNK_BYTES / 2);
    let lines: Vec<String> = [header(&id, LOG_FORMAT_VERSION)]
        .into_iter()
        .chain((0..2).map(|seq| format!(r#"{{"t":"msg","d":{{"text":"{text}"}},"seq":{seq}}}"#)))
        .collect();
    fx.write_log(&id, &lines, "");
    let beating = fx.reopen();
    let other = beating.claim(&new_id(), PID, None).unwrap().unwrap();
    let db = fx.db();
    let clock = fx.clock.clone();
    let (beats_tx, beats_rx) = mpsc::channel();
    fx.store.set_chunk_hook(Some(Box::new(move || {
        clock.advance(BEAT_STEP);
        let beat = beating.heartbeat(&other).unwrap();
        let at: u64 = db
            .query_row(
                "SELECT heartbeat_at_ms FROM session_leases WHERE session_id = ?1",
                [&other.session_id],
                |row| row.get(0),
            )
            .unwrap();
        beats_tx
            .send((beat, at == epoch_ms(clock.clock()())))
            .unwrap();
    })));

    let summary = fx.import();
    fx.store.set_chunk_hook(None);

    assert_eq!(summary, imported(1));
    let beats: Vec<_> = beats_rx.iter().collect();
    assert_eq!(beats, [(LockBeat::Held, true), (LockBeat::Held, true)]);
    assert_eq!(fx.payloads(&id), lines);
}

#[test]
fn import_two_processes_race() {
    let fx = Fixture::new();
    let logs: Vec<(String, Vec<String>)> = (0..RACING_SESSIONS)
        .map(|_| {
            let id = new_id();
            let lines = log_lines(&id, LOG_FORMAT_VERSION);
            fx.write_log(&id, &lines, "");
            (id, lines)
        })
        .collect();
    let stores = [fx.reopen(), fx.reopen()];
    let barrier = Barrier::new(stores.len());
    let state = fx.state();

    let summaries: Vec<ImportSummary> = thread::scope(|scope| {
        let racers: Vec<_> = stores
            .iter()
            .map(|store| {
                let (barrier, state) = (&barrier, &state);
                scope.spawn(move || {
                    barrier.wait();
                    import_legacy(store, state, &mut |_| {}).unwrap()
                })
            })
            .collect();
        racers
            .into_iter()
            .map(|racer| racer.join().unwrap())
            .collect()
    });

    assert_eq!(
        summaries
            .iter()
            .map(|summary| summary.imported)
            .sum::<usize>(),
        RACING_SESSIONS
    );
    assert!(summaries.iter().all(|summary| summary.failed.is_empty()));
    assert_eq!(
        fx.store.list(&ListFilter::default()).unwrap().len(),
        RACING_SESSIONS
    );
    for (id, lines) in &logs {
        assert_eq!(&fx.payloads(id), lines);
        assert!(!fx.log(id).exists());
        assert!(fx.archived_log(id, LOG_FORMAT_VERSION).exists());
    }
}

#[test]
fn import_waits_for_running_import() {
    let fx = Fixture::new();
    let id = new_id();
    fx.write_log(&id, &log_lines(&id, LOG_FORMAT_VERSION), "");
    let held = Lock::acquire(&fx.dir.path().join(IMPORT_LOCK_FILE)).unwrap();
    let (events_tx, events_rx) = mpsc::channel();
    let state = fx.state();

    let summary = thread::scope(|scope| {
        let waiting = scope.spawn(|| {
            import_legacy(&fx.store, &state, &mut |event| {
                events_tx.send(event).unwrap();
            })
            .unwrap()
        });
        assert_eq!(events_rx.recv().unwrap(), ImportEvent::Waiting);
        drop(held);
        waiting.join().unwrap()
    });

    assert_eq!(summary.imported, 1);
}

/// With nothing left to import, a makima that finds the import lock held
/// neither waits nor says it is waiting: scripts read stderr.
#[test]
fn held_import_lock_with_nothing_to_import_is_not_waited_for() {
    const WAITED: &str = "the import waited for a lock with nothing to import";
    let fx = Fixture::new();
    let held = Lock::acquire(&fx.dir.path().join(IMPORT_LOCK_FILE)).unwrap();
    let state = fx.state();
    let (done_tx, done) = mpsc::channel();

    let (summary, events) = thread::scope(|scope| {
        scope.spawn(|| {
            let mut events = Vec::new();
            let summary = import_legacy(&fx.store, &state, &mut |event| events.push(event));
            done_tx.send((summary.unwrap(), events)).unwrap();
        });
        let finished = done.recv_timeout(HANG_GUARD);
        drop(held);
        finished.expect(WAITED)
    });

    assert_eq!(summary, ImportSummary::default());
    assert!(events.is_empty());
}

/// An import that moved nothing syncs no directory, so a state dir without
/// `sessions/` logs no failed sync.
#[test]
fn nothing_moved_syncs_no_directory() {
    let missing = Path::new("/nonexistent").join(SESSIONS_DIR);
    assert!(archive_sync_dirs(&missing, &[]).is_empty());
}

#[test]
fn import_moves_plugin_state() {
    let fx = Fixture::new();
    let id = new_id();
    fx.write_log(&id, &log_lines(&id, LOG_FORMAT_VERSION), "");
    let plugin_dir = fx.sessions().join(PLUGIN_STATE_DIR).join(&id);
    fs::create_dir_all(plugin_dir.join(PLUGIN)).unwrap();
    let record = Path::new(PLUGIN).join(format!("{PLUGIN_KEY}.{PLUGIN_RECORD_EXTENSION}"));
    fs::write(plugin_dir.join(&record), PLUGIN_VALUE).unwrap();

    assert_eq!(fx.import(), imported(1));

    let lease = fx.store.claim(&id, PID, None).unwrap().unwrap();
    assert_eq!(
        fx.store
            .plugin_state_get(&lease, PLUGIN, PLUGIN_KEY)
            .unwrap()
            .as_deref(),
        Some(PLUGIN_VALUE)
    );
    assert!(!plugin_dir.exists());
    assert_eq!(
        fs::read_to_string(fx.archive(&id).join(PLUGIN_STATE_DIR).join(record)).unwrap(),
        PLUGIN_VALUE
    );
}

#[test_case(false, true; "archived_once_no_log_remains")]
#[test_case(true, false; "kept_while_a_log_remains")]
fn import_archives_legacy_indexes(leave_failed_log: bool, archived: bool) {
    let fx = Fixture::new();
    let id = new_id();
    fx.write_log(&id, &log_lines(&id, LOG_FORMAT_VERSION), "");
    if leave_failed_log {
        let bad = new_id();
        fx.write_log(&bad, &[NOT_JSON.to_owned()], "");
    }
    for name in LEGACY_INDEX_FILES {
        fs::write(fx.sessions().join(name), "{}").unwrap();
    }

    fx.import();

    let state_archive = fx.sessions().join(ARCHIVE_DIR).join(ARCHIVE_STATE_DIR);
    for name in LEGACY_INDEX_FILES {
        assert_eq!(fx.sessions().join(name).exists(), !archived);
        assert_eq!(state_archive.join(name).exists(), archived);
    }
}

#[test_case(ImportEvent::Waiting, WAITING_MSG; "waiting")]
#[test_case(ImportEvent::Started { total: 12 }, "migrating 12 sessions to makima.db..."; "started")]
#[test_case(ImportEvent::Progress { index: 3, total: 12, session_id: "abc".into() }, "[3/12] abc"; "progress")]
fn import_event_lines(event: ImportEvent, line: &str) {
    assert_eq!(event.line(), line);
}

fn failure(session_id: &str) -> ImportFailure {
    ImportFailure {
        session_id: session_id.to_owned(),
        error: ImportError::NotHeader.to_string(),
    }
}

#[test_case(ImportSummary::default(), &[]; "nothing_to_import")]
#[test_case(imported(3), &["migrated 3, 0 failed (see warnings)"]; "all_imported")]
#[test_case(ImportSummary { skipped: vec!["a".into()], ..ImportSummary::default() }, &[]; "only_skipped")]
#[test_case(
    ImportSummary { imported: 1, skipped: vec!["a".into(), "b".into()], failed: vec![failure("c")], state: Vec::new() },
    &["migrated 1, 1 failed (see warnings)"];
    "mixed_outcomes"
)]
fn import_report_lines(summary: ImportSummary, lines: &[&str]) {
    assert_eq!(crate::store::import::import_report_lines(&summary), lines);
}

#[test]
fn failed_durable_commit_moves_no_log_until_next_import() {
    let fx = Fixture::new();
    let mut ids: Vec<String> = (0..STAGED_SESSIONS).map(|_| new_id()).collect();
    ids.sort();
    for id in &ids {
        fx.write_log(id, &log_lines(id, LOG_FORMAT_VERSION), "");
    }
    let db = fx.db();
    fx.store.set_durable_hook(Some(Box::new(move || {
        db.execute_batch("DELETE FROM records; DELETE FROM sessions;")
            .unwrap();
    })));

    let summary = fx.import();
    fx.store.set_durable_hook(None);

    let mut failed: Vec<String> = summary
        .failed
        .into_iter()
        .map(|failure| failure.session_id)
        .collect();
    failed.sort();
    assert_eq!(failed, ids);
    for id in &ids {
        assert!(fx.log(id).exists());
        assert!(!fx.archive(id).exists());
    }
    assert_eq!(fx.import(), imported(ids.len()));
    for id in &ids {
        assert!(!fx.log(id).exists());
        assert_eq!(fx.payloads(id), log_lines(id, LOG_FORMAT_VERSION));
    }
}

/// The copy is verified and shown in one durable commit: until then no other
/// makima can claim it, append, and have an aborted import drop its records.
#[test]
fn imported_session_cannot_be_claimed_before_the_durable_commit() {
    let fx = Fixture::new();
    let id = new_id();
    fx.write_log(&id, &log_lines(&id, LOG_FORMAT_VERSION), "");
    let other = fx.reopen();
    let (claims_tx, claims_rx) = mpsc::channel();
    let hook_id = id.clone();
    fx.store.set_durable_hook(Some(Box::new(move || {
        claims_tx
            .send(other.claim(&hook_id, PID, None).unwrap())
            .unwrap();
    })));

    let summary = fx.import();
    fx.store.set_durable_hook(None);

    assert_eq!(summary, imported(1));
    assert_eq!(claims_rx.iter().collect::<Vec<_>>(), [None]);
    assert!(fx.store.claim(&id, PID, None).unwrap().is_some());
}

/// Deleting a session the batch stored in an earlier run fails neither the
/// batch nor brings the deleted session back on the next start.
#[test]
fn deleting_a_staged_session_mid_import_keeps_the_batch() {
    let fx = Fixture::new();
    let mut ids = [new_id(), new_id()];
    ids.sort();
    let [fresh, deleted] = ids;
    let (_, lease) = resume_unarchived(&fx, &deleted, LOG_FORMAT_VERSION);
    fx.write_log(&fresh, &log_lines(&fresh, LOG_FORMAT_VERSION), "");
    let mut deleter = Some((fx.reopen(), deleted.clone(), lease));
    fx.store.set_durable_hook(Some(Box::new(move || {
        if let Some((store, id, lease)) = deleter.take() {
            store.delete_session(&id, Some(&lease)).unwrap();
        }
    })));

    let summary = fx.import();
    fx.store.set_durable_hook(None);

    assert_eq!(summary, imported(2));
    assert!(!fx.log(&fresh).exists());
    assert!(!fx.log(&deleted).exists());
    assert_eq!(fx.payloads(&fresh), log_lines(&fresh, LOG_FORMAT_VERSION));
    assert_eq!(fx.import(), imported(0));
    assert_eq!(fx.store.journal_head(&deleted).unwrap(), None);
}

#[test]
fn log_of_a_deleted_session_is_archived_not_imported() {
    let fx = Fixture::new();
    let id = new_id();
    let source = fx.write_log(&id, &log_lines(&id, LOG_FORMAT_VERSION), "");
    assert_eq!(fx.import(), imported(1));
    fx.store.delete_session(&id, None).unwrap();
    fs::write(fx.log(&id), &source).unwrap();

    fx.import();

    assert_eq!(fx.store.journal_head(&id).unwrap(), None);
    assert!(!fx.log(&id).exists());
    assert_eq!(
        fs::read(fx.archived_log(&id, LOG_FORMAT_VERSION)).unwrap(),
        source
    );
}

#[test]
fn import_spanning_several_batches_archives_every_log() {
    let fx = Fixture::new();
    let ids: Vec<String> = (0..=BATCH_SESSIONS).map(|_| new_id()).collect();
    for id in &ids {
        fx.write_log(id, &log_lines(id, LOG_FORMAT_VERSION), "");
    }

    assert_eq!(fx.import(), imported(ids.len()));

    for id in &ids {
        assert!(!fx.log(id).exists());
        assert_eq!(fx.payloads(id), log_lines(id, LOG_FORMAT_VERSION));
    }
}
