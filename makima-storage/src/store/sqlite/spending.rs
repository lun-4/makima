//! Reads what every session spent without opening the store: no migration, no
//! sweep, no lease and no new file. A report can so run next to a makima, and
//! on a database this build has yet to upgrade.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, SystemTime};

use makima_domain::id::MakimaId;
use rusqlite::{Connection, OpenFlags, OptionalExtension, Params, params};
use tracing::warn;
use url::Url;

use super::connection::{BUSY_TIMEOUT_MS, DB_FILE};
use super::journal::{DELETING, LIVE};
use super::migrations::{MIGRATIONS, refuse_newer, user_version, version_after};
use crate::sessions::LOG_FORMAT_VERSION;
use crate::spending::{JournalSpending, SessionSpending, Spending};
use crate::store::StoreError;

/// Next to a database some process has open, or left behind by a crash.
const WAL_SUFFIXES: [&str; 2] = ["-wal", "-shm"];
const UNREADABLE_PATH_ERR: &str = "not an absolute path";
/// More readers gain little: a cold disk is busy with these, and a warm cache
/// serves them faster than the rows are decoded.
const MAX_READERS: usize = 4;
/// How often a database that keeps changing is read again.
const READ_ATTEMPTS: usize = 3;

const SESSIONS: &str = "SELECT id, title, cwd, phase FROM sessions ORDER BY created_at, id";
const LOG_VERSION: &str = "SELECT log_version FROM sessions WHERE id = ?1 AND phase = ?2";
const USAGE_ROWS: &str = "SELECT ord, payload FROM records
    WHERE session_id = ?1 AND kind IN ('header', 'usage', 'meta') ORDER BY ord";
/// With every record that names a model, since usage in an old log does not
/// say its provider.
const LEGACY_USAGE_ROWS: &str = "SELECT ord, payload FROM records
    WHERE session_id = ?1
      AND kind IN ('header', 'usage', 'meta', 'state', 'agent', 'input', 'group') ORDER BY ord";
const STATE_ROWS_BEFORE: &str = "SELECT ord, payload FROM records
    WHERE session_id = ?1 AND ord < ?2 AND kind = 'state' ORDER BY ord";
const HISTORY_ROWS_AFTER: &str = "SELECT ord, payload FROM records
    WHERE session_id = ?1 AND ord > ?2
      AND kind IN ('msg', 'group', 'input', 'compaction', 'fork') ORDER BY ord";
const HISTORY_ROWS_BETWEEN: &str = "SELECT ord, payload FROM records
    WHERE session_id = ?1 AND ord > ?2 AND ord < ?3
      AND kind IN ('msg', 'group', 'input', 'compaction', 'fork') ORDER BY ord DESC";

#[derive(Clone, Copy, PartialEq)]
enum Access {
    /// Through the write-ahead log, next to other processes.
    Shared,
    /// Of a file nobody has open. SQLite would create the log files for a
    /// plain read, even for a read-only connection.
    Unshared,
}

/// What the makima.db under {root} says every session spent. A state dir
/// without one has spent nothing.
pub fn read_spending(root: &Path) -> Result<Spending, StoreError> {
    let path = root.join(DB_FILE);
    for _ in 0..READ_ATTEMPTS {
        let Some(before) = stamp(&path)? else {
            return Ok(Spending::default());
        };
        if is_shared(&path) {
            return read(&path, Access::Shared);
        }
        let spending = read(&path, Access::Unshared);
        // A makima that started meanwhile may have moved pages under us.
        if !is_shared(&path) && stamp(&path)? == Some(before) {
            return spending;
        }
    }
    Err(StoreError::Busy)
}

fn stamp(path: &Path) -> Result<Option<(u64, SystemTime)>, StoreError> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(Some((metadata.len(), metadata.modified()?))),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn is_shared(path: &Path) -> bool {
    WAL_SUFFIXES.iter().any(|suffix| {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name).exists()
    })
}

fn open(path: &Path, access: Access) -> Result<Connection, StoreError> {
    let mut url = Url::from_file_path(path)
        .map_err(|()| StoreError::Io(format!("{}: {UNREADABLE_PATH_ERR}", path.display())))?;
    if access == Access::Unshared {
        url.set_query(Some("immutable=1"));
    }
    let conn = Connection::open_with_flags(
        url.as_str(),
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_millis(BUSY_TIMEOUT_MS))?;
    Ok(conn)
}

struct Listed {
    id: MakimaId,
    title: String,
    cwd: String,
}

fn read(path: &Path, access: Access) -> Result<Spending, StoreError> {
    let conn = open(path, access)?;
    let version = user_version(&conn)?;
    refuse_newer(version, version_after(MIGRATIONS))?;
    if version == 0 {
        return Ok(Spending::default());
    }
    let (sessions, mut unavailable) = list(&conn)?;
    let readers = thread::available_parallelism()
        .map_or(1, usize::from)
        .min(MAX_READERS);
    let next = AtomicUsize::new(0);
    let read_some = || -> Result<Vec<_>, StoreError> {
        let conn = open(path, access)?;
        let mut journals = Vec::new();
        loop {
            let index = next.fetch_add(1, Ordering::Relaxed);
            let Some(session) = sessions.get(index) else {
                return Ok(journals);
            };
            let journal = read_journal(&conn, &session.id.to_string())?;
            journals.push((index, journal.map(JournalSpending::finish)));
        }
    };
    let journals = thread::scope(|scope| {
        let readers: Vec<_> = (0..readers).map(|_| scope.spawn(read_some)).collect();
        readers
            .into_iter()
            .map(|reader| reader.join().expect("a reader does not panic"))
            .collect::<Result<Vec<_>, _>>()
    })?;
    let mut journals: Vec<_> = journals.into_iter().flatten().collect();
    journals.sort_unstable_by_key(|(index, _)| *index);
    let mut spending = Vec::with_capacity(sessions.len());
    for (session, (_, journal)) in sessions.into_iter().zip(journals) {
        let Some((spends, settlements)) = journal else {
            unavailable += 1;
            continue;
        };
        spending.push(SessionSpending {
            id: session.id,
            title: session.title,
            cwd: session.cwd,
            spends,
            settlements,
        });
    }
    Ok(Spending {
        sessions: spending,
        unavailable,
    })
}

/// The sessions to read, and how many others are there but not readable yet.
fn list(conn: &Connection) -> Result<(Vec<Listed>, usize), StoreError> {
    let mut statement = conn.prepare(SESSIONS)?;
    let mut rows = statement.query([])?;
    let mut sessions = Vec::new();
    let mut unavailable = 0;
    while let Some(row) = rows.next()? {
        let (id, phase): (String, String) = (row.get(0)?, row.get(3)?);
        match id.parse() {
            Ok(id) if phase == LIVE => sessions.push(Listed {
                id,
                title: row.get(1)?,
                cwd: row.get(2)?,
            }),
            Ok(_) if phase == DELETING => {}
            Ok(_) => unavailable += 1,
            Err(_) => warn!(session_id = id, "stored session id unparseable, skipping"),
        }
    }
    Ok((sessions, unavailable))
}

/// `None` for a session that stopped being readable since it was listed. One
/// transaction, so a rewrite cannot mix two journals.
fn read_journal(
    conn: &Connection,
    session_id: &str,
) -> Result<Option<JournalSpending>, StoreError> {
    let tx = conn.unchecked_transaction()?;
    let log_version: Option<u32> = tx
        .prepare_cached(LOG_VERSION)?
        .query_row(params![session_id, LIVE], |row| row.get(0))
        .optional()?;
    let Some(log_version) = log_version else {
        return Ok(None);
    };
    let mut journal = JournalSpending::default();
    let usage_rows = match log_version {
        LOG_FORMAT_VERSION => USAGE_ROWS,
        _ => LEGACY_USAGE_ROWS,
    };
    each_row(&tx, usage_rows, [session_id], |ord, payload| {
        journal.push_usage(ord, payload);
        false
    })?;
    if let Some(lump) = journal.lump_ord() {
        let before = params![session_id, lump];
        each_row(&tx, STATE_ROWS_BEFORE, before, |ord, payload| {
            journal.push(ord, payload);
            false
        })?;
    }
    for ord in journal.undated() {
        let after = params![session_id, ord];
        if push_until_dated(&tx, &mut journal, HISTORY_ROWS_AFTER, after)? != Some(ord + 1) {
            let between = params![session_id, journal.dated_before(ord), ord];
            push_until_dated(&tx, &mut journal, HISTORY_ROWS_BETWEEN, between)?;
        }
    }
    Ok(Some(journal))
}

/// Pushes rows up to the first one with a time, and returns its `ord`.
fn push_until_dated(
    conn: &Connection,
    journal: &mut JournalSpending,
    sql: &str,
    params: impl Params,
) -> Result<Option<u64>, StoreError> {
    each_row(conn, sql, params, |ord, payload| {
        journal.push(ord, payload);
        journal.is_dated(ord)
    })
}

/// Reads rows of `ord` and `payload` until {done} says so, and returns the
/// `ord` of the row it stopped at.
fn each_row(
    conn: &Connection,
    sql: &str,
    params: impl Params,
    mut done: impl FnMut(u64, &str) -> bool,
) -> Result<Option<u64>, StoreError> {
    let mut statement = conn.prepare_cached(sql)?;
    let mut rows = statement.query(params)?;
    while let Some(row) = rows.next()? {
        let ord = row.get(0)?;
        let payload = row.get_ref(1)?.as_str().map_err(rusqlite::Error::from)?;
        if done(ord, payload) {
            return Ok(Some(ord));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use makima_domain::ModelId;
    use serde_json::{Value, json};
    use tempfile::TempDir;
    use test_case::test_case;

    use super::*;
    use crate::sessions::{SESSIONS_DIR, encode_records, journal_records};
    use crate::spending::read_store;
    use crate::store::sqlite::journal::{IMPORTING, REWRITING};
    use crate::store::{CwdKey, NewSession, SqliteStore, Store};
    use crate::test_util::id_at;

    const PID: u32 = 7;
    const CWD: &str = "/work/project";
    const START_MS: u64 = 1_790_000_000_000;
    const START_SECS: u64 = START_MS / 1000;
    const DAY_MS: u64 = 86_400_000;
    const LEGACY_VERSION: u32 = 3;
    const OLD_SCHEMA: u32 = 1;
    const NEW_SCHEMA: u32 = 99;

    fn header(v: u32) -> Value {
        let model = match v {
            LOG_FORMAT_VERSION => json!({"provider": "acme", "id": "large"}),
            _ => json!("acme/large"),
        };
        json!({"t": "header", "v": v, "id": id_at(START_MS), "model": model, "cwd": CWD, "created_at": START_SECS})
    }

    fn msg(at_ms: u64) -> Value {
        json!({"t": "msg", "d": {"role": "assistant"}, "id": id_at(at_ms), "agent": id_at(START_MS)})
    }

    fn usage(input: u32) -> Value {
        json!({"t": "usage", "token_usage": {}, "usage_by_model": [
            {"provider": "acme", "id": "large", "input": input, "cost": f64::from(input)},
        ]})
    }

    fn meta(updated_at: u64, usage_by_model: Value) -> Value {
        json!({"t": "meta", "title": "Title", "token_usage": {}, "updated_at": updated_at, "usage_by_model": usage_by_model})
    }

    fn turn(at_ms: u64) -> Value {
        json!({"t": "state", "d": {"change": {"kind": "turn", "turn": id_at(at_ms),
            "result": {"outcome": {"usage": {"input": 1}}}}}})
    }

    fn publish(store: &SqliteStore, log_version: u32, records: &[Value]) -> String {
        let id = MakimaId::generate().to_string();
        let lease = store.claim(&id, PID, None).unwrap().unwrap();
        let head = NewSession {
            id: id.clone(),
            cwd: CwdKey::new(CWD),
            parent_id: None,
            model: "{}".to_owned(),
            log_version,
            created_at: START_SECS,
        };
        let records = journal_records(&encode_records(records).unwrap()).unwrap();
        store.publish_session(&lease, head, 0, records).unwrap();
        id
    }

    fn publish_current(store: &SqliteStore) -> String {
        let records = [
            header(LOG_FORMAT_VERSION),
            meta(START_SECS, json!([])),
            msg(START_MS),
            json!({"t": "state", "d": {"change": {"kind": "admitted"}}}),
            usage(10),
            json!({"t": "group", "records": [msg(START_MS + DAY_MS)]}),
            msg(START_MS + DAY_MS),
            usage(15),
        ];
        publish(store, LOG_FORMAT_VERSION, &records)
    }

    /// The name and content of every file under {root}.
    fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        let entries = fs::read_dir(root)
            .unwrap()
            .map(|entry| entry.unwrap().path());
        entries
            .filter(|path| path.is_file())
            .map(|path| (path.clone(), fs::read(path).unwrap()))
            .collect()
    }

    fn days_and_tokens(spending: &Spending) -> Vec<(u64, u64)> {
        let spends = spending.sessions.iter().flat_map(|session| &session.spends);
        spends
            .map(|spend| ((spend.at_ms - START_MS) / DAY_MS, spend.tokens.total()))
            .collect()
    }

    /// The rows the reader picks say the same as the whole journals.
    #[test]
    fn picked_rows_agree_with_whole_journals() {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::open(dir.path()).unwrap();
        publish_current(&store);
        let lump = json!([{"provider": "acme", "id": "large", "input": 9}]);
        let rewritten = [
            header(LOG_FORMAT_VERSION),
            turn(START_MS),
            turn(START_MS + DAY_MS),
            turn(START_MS + 2 * DAY_MS),
            meta(START_SECS, lump),
        ];
        publish(&store, LOG_FORMAT_VERSION, &rewritten);
        let legacy = [
            header(LEGACY_VERSION),
            json!({"t": "usage", "token_usage": {}, "usage_by_model": {"large": {"input": 5}}}),
            msg(START_MS),
            json!({"t": "state", "d": {"change": {"kind": "config", "model": "zenith/large"}}}),
            json!({"t": "usage", "token_usage": {}, "usage_by_model": {"large": {"input": 8}}}),
            msg(START_MS + DAY_MS),
        ];
        publish(&store, LEGACY_VERSION, &legacy);
        let total = |tokens: u32, by_model: Value| {
            let mut row = meta(START_SECS + 5 * DAY_MS / 1000, by_model);
            row["token_usage"] = json!({"input_tokens": tokens});
            row
        };
        let split_later = [
            header(LEGACY_VERSION),
            total(7, json!({})),
            turn(START_MS + 3 * DAY_MS),
            total(9, json!({"large": {"input": 2}})),
        ];
        publish(&store, LEGACY_VERSION, &split_later);

        let picked = read_spending(dir.path()).unwrap();
        let mut whole = read_store(&store).unwrap();
        whole.sessions.sort_by_key(|session| session.id);

        assert_eq!(picked, whole);
        assert_eq!(
            days_and_tokens(&picked),
            [
                (1, 10),
                (1, 5),
                (0, 3),
                (1, 3),
                (2, 3),
                (0, 5),
                (1, 3),
                (5, 7),
                (3, 2)
            ]
        );
        let last = picked.sessions[2].spends.last().unwrap();
        assert_eq!(last.model, ModelId::new("zenith", "large"));
        assert_eq!(picked.sessions[0].cwd, CWD);
    }

    #[test]
    fn a_state_dir_without_a_database_stays_untouched() {
        let dir = TempDir::new().unwrap();
        let unused = dir.path().join("state");
        assert_eq!(read_spending(&unused).unwrap(), Spending::default());
        assert!(!unused.exists());
    }

    #[test]
    fn reading_a_closed_database_changes_no_file() {
        let dir = TempDir::new().unwrap();
        publish_current(&SqliteStore::open(dir.path()).unwrap());
        let before = files(dir.path());
        assert_eq!(before.len(), 2, "{:?}", before.keys());

        let spending = read_spending(dir.path()).unwrap();

        assert_eq!(days_and_tokens(&spending), [(1, 10), (1, 5)]);
        assert_eq!(files(dir.path()), before);
    }

    /// What only the write-ahead log holds counts too, whether its makima
    /// still runs or crashed.
    #[test_case(false ; "running")]
    #[test_case(true ; "crashed")]
    fn the_write_ahead_log_is_read(crashed: bool) {
        let dir = TempDir::new().unwrap();
        let mut store = SqliteStore::open(dir.path()).unwrap();
        // It would move the log into the database while the test compares them.
        store.checkpointer.stop();
        publish_current(&store);
        let crash = TempDir::new().unwrap();
        let root = if crashed {
            for (path, bytes) in files(dir.path()) {
                fs::write(crash.path().join(path.file_name().unwrap()), bytes).unwrap();
            }
            crash.path()
        } else {
            dir.path()
        };
        let before = files(root);

        let spending = read_spending(root).unwrap();

        assert_eq!(days_and_tokens(&spending), [(1, 10), (1, 5)]);
        let after = files(root);
        assert!(after.keys().eq(before.keys()));
        let index = |path: &Path| path.extension().is_some_and(|ext| ext == "db-shm");
        for (path, bytes) in before.iter().filter(|(path, _)| !index(path)) {
            assert!(after[path] == *bytes, "{} changed", path.display());
        }
        if !crashed {
            publish_current(&store);
            assert_eq!(read_spending(root).unwrap().sessions.len(), 2);
        }
    }

    fn set_schema(root: &Path, version: u32) {
        let conn = Connection::open(root.join(DB_FILE)).unwrap();
        conn.pragma_update(None, "user_version", version).unwrap();
    }

    #[test]
    fn an_older_schema_is_read_without_migrating_it() {
        let dir = TempDir::new().unwrap();
        publish_current(&SqliteStore::open(dir.path()).unwrap());
        set_schema(dir.path(), OLD_SCHEMA);
        let before = files(dir.path());

        assert_eq!(read_spending(dir.path()).unwrap().sessions.len(), 1);
        assert_eq!(files(dir.path()), before);
    }

    #[test]
    fn a_newer_schema_is_refused() {
        let dir = TempDir::new().unwrap();
        publish_current(&SqliteStore::open(dir.path()).unwrap());
        set_schema(dir.path(), NEW_SCHEMA);
        assert!(matches!(
            read_spending(dir.path()),
            Err(StoreError::SchemaTooNew {
                found: NEW_SCHEMA,
                ..
            })
        ));
    }

    #[test_case(IMPORTING, 1 ; "importing")]
    #[test_case(REWRITING, 1 ; "rewriting")]
    #[test_case(DELETING, 0 ; "deleting")]
    fn a_session_in_another_phase_is_left_out(phase: &str, unavailable: usize) {
        let dir = TempDir::new().unwrap();
        let store = SqliteStore::open(dir.path()).unwrap();
        publish_current(&store);
        let hidden = publish_current(&store);
        let conn = Connection::open(dir.path().join(DB_FILE)).unwrap();
        conn.execute(
            "UPDATE sessions SET phase = ?2 WHERE id = ?1",
            params![hidden, phase],
        )
        .unwrap();

        let spending = read_spending(dir.path()).unwrap();

        assert_eq!(spending.sessions.len(), 1);
        assert_eq!(spending.unavailable, unavailable);
        assert!(!dir.path().join(SESSIONS_DIR).exists());
    }

    #[test]
    fn a_path_with_url_characters_opens() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("50% off?#1");
        publish_current(&SqliteStore::open(&root).unwrap());
        assert_eq!(read_spending(&root).unwrap().sessions.len(), 1);
    }
}
