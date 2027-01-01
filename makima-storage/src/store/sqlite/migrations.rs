use rusqlite::{Connection, Transaction, TransactionBehavior};

use super::connection::prepare_file;
use super::upgrade::{Disk, check_space, snapshot};
use crate::store::StoreError;

type Change = fn(&Transaction) -> rusqlite::Result<()>;

/// One step of a schema. `user_version` counts those that a database had.
pub struct Migration {
    /// `None` for a step of a format that no build reads any more: a new file passes it, and one
    /// that stands before it is refused.
    pub(super) run: Option<Change>,
    /// The table that is written anew, which can take as much disk space again.
    pub(super) rewrites: Option<&'static str>,
}

impl Migration {
    pub const fn new(run: Change) -> Self {
        Self {
            run: Some(run),
            rewrites: None,
        }
    }

    pub const fn rewriting(table: &'static str, run: Change) -> Self {
        Self {
            run: Some(run),
            rewrites: Some(table),
        }
    }

    pub const fn retired() -> Self {
        Self {
            run: None,
            rewrites: None,
        }
    }
}

/// `MIGRATIONS[i]` moves `user_version` from `i` to `i + 1`.
pub(super) const MIGRATIONS: &[Migration] = &[
    Migration::new(initial_schema),
    Migration::rewriting("sessions", rewriting_phase),
    Migration::new(imported_logs),
    Migration::new(deleted_sessions),
    Migration::new(deleted_by),
];

const INITIAL_SCHEMA: &str = "
CREATE TABLE sessions (
  id TEXT PRIMARY KEY,
  cwd TEXT NOT NULL,
  cwd_canonical TEXT NOT NULL,
  parent_id TEXT,
  model TEXT NOT NULL,
  log_version INTEGER NOT NULL,
  title TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  message_count INTEGER NOT NULL,
  phase TEXT NOT NULL CHECK (phase IN ('importing', 'live', 'deleting')),
  phase_at_ms INTEGER NOT NULL,
  next_ord INTEGER NOT NULL,
  next_seq INTEGER NOT NULL
) STRICT;
CREATE INDEX sessions_by_cwd ON sessions(cwd_canonical, updated_at DESC, created_at DESC, id DESC);
CREATE INDEX sessions_by_updated ON sessions(updated_at DESC, created_at DESC, id DESC);

CREATE TABLE records (
  session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
  ord INTEGER NOT NULL,
  kind TEXT NOT NULL,
  payload TEXT NOT NULL,
  UNIQUE (session_id, ord)
) STRICT;

CREATE TABLE legacy_rewrites (
  session_id TEXT NOT NULL,
  ord INTEGER NOT NULL,
  kind TEXT NOT NULL,
  payload TEXT NOT NULL,
  PRIMARY KEY (session_id, ord)
) STRICT;

CREATE TABLE session_leases (
  session_id TEXT PRIMARY KEY,
  owner_token TEXT NOT NULL,
  pid INTEGER NOT NULL,
  holder TEXT NOT NULL,
  heartbeat_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE settings (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
) STRICT;

CREATE TABLE recent_models (
  model TEXT PRIMARY KEY,
  used_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE input_history (
  id INTEGER PRIMARY KEY,
  entry TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE trusted_folders (
  path TEXT PRIMARY KEY,
  decision TEXT NOT NULL CHECK (decision IN ('trusted', 'rejected')),
  files TEXT NOT NULL
) STRICT;

CREATE TABLE plugin_state (
  session_id TEXT NOT NULL,
  plugin TEXT NOT NULL,
  key TEXT NOT NULL,
  value TEXT NOT NULL,
  PRIMARY KEY (session_id, plugin, key)
) STRICT;
";

/// The `rewriting` phase and the fingerprints of imported logs. SQLite
/// cannot alter a CHECK constraint, so `sessions` is rebuilt; the caller
/// turns foreign keys off, or dropping it would cascade to `records`.
const REWRITING_PHASE: &str = "
CREATE TABLE sessions_next (
  id TEXT PRIMARY KEY,
  cwd TEXT NOT NULL,
  cwd_canonical TEXT NOT NULL,
  parent_id TEXT,
  model TEXT NOT NULL,
  log_version INTEGER NOT NULL,
  title TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  message_count INTEGER NOT NULL,
  phase TEXT NOT NULL CHECK (phase IN ('importing', 'live', 'deleting', 'rewriting')),
  phase_at_ms INTEGER NOT NULL,
  next_ord INTEGER NOT NULL,
  next_seq INTEGER NOT NULL
) STRICT;
INSERT INTO sessions_next SELECT * FROM sessions;
DROP TABLE sessions;
ALTER TABLE sessions_next RENAME TO sessions;
CREATE INDEX sessions_by_cwd ON sessions(cwd_canonical, updated_at DESC, created_at DESC, id DESC);
CREATE INDEX sessions_by_updated ON sessions(updated_at DESC, created_at DESC, id DESC);

CREATE TABLE imported_logs (
  session_id TEXT PRIMARY KEY,
  sha256 TEXT NOT NULL
) STRICT;
";

/// Earlier builds of migration 2 lacked `imported_logs`; a database they
/// left at version 2 gets it here, and one that has it is left alone.
const IMPORTED_LOGS: &str = "
CREATE TABLE IF NOT EXISTS imported_logs (
  session_id TEXT PRIMARY KEY,
  sha256 TEXT NOT NULL
) STRICT;
";

/// Sessions deleted and not published again since, so a late beat of an
/// earlier owner cannot claim the id back as if it were a session not yet
/// published. Migration 5 renames `revoked_token`.
const DELETED_SESSIONS: &str = "
CREATE TABLE deleted_sessions (
  session_id TEXT PRIMARY KEY,
  revoked_token TEXT
) STRICT;
";

/// `deleted_by` is the lease the delete ran under, the only one that may
/// claim the id again (to publish it anew); a stalled owner's lease is not,
/// even when the deleter took it over first. Tokens the old column revoked
/// mean nothing now.
const DELETED_BY: &str = "
ALTER TABLE deleted_sessions RENAME COLUMN revoked_token TO deleted_by;
UPDATE deleted_sessions SET deleted_by = NULL;
";

fn initial_schema(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch(INITIAL_SCHEMA)
}

fn rewriting_phase(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch(REWRITING_PHASE)
}

fn imported_logs(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch(IMPORTED_LOGS)
}

fn deleted_sessions(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch(DELETED_SESSIONS)
}

fn deleted_by(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch(DELETED_BY)
}

pub(super) fn user_version(conn: &Connection) -> rusqlite::Result<u32> {
    conn.pragma_query_value(None, "user_version", |row| row.get(0))
}

pub(super) fn version_after(migrations: &[Migration]) -> u32 {
    migrations.len() as u32
}

pub(super) fn refuse_newer(found: u32, supported: u32) -> Result<(), StoreError> {
    if found > supported {
        return Err(StoreError::SchemaTooNew { found, supported });
    }
    Ok(())
}

/// Brings the file to this build's schema. A file from a newer makima is
/// refused before anything in it changes.
pub fn migrate(conn: &mut Connection, migrations: &[Migration]) -> Result<(), StoreError> {
    migrate_on(conn, migrations, &Disk::REAL)
}

pub(super) fn migrate_on(
    conn: &mut Connection,
    migrations: &[Migration],
    disk: &Disk,
) -> Result<(), StoreError> {
    let supported = version_after(migrations);
    let current = user_version(conn)?;
    refuse_newer(current, supported)?;
    if current == supported {
        return Ok(());
    }
    if current == 0 {
        prepare_file(conn)?;
    }
    conn.pragma_update(None, "foreign_keys", false)?;
    let migrated = run_migrations(conn, migrations, disk);
    conn.pragma_update(None, "foreign_keys", true)?;
    migrated
}

fn run_migrations(
    conn: &mut Connection,
    migrations: &[Migration],
    disk: &Disk,
) -> Result<(), StoreError> {
    let supported = version_after(migrations);
    let tx = Transaction::new(conn, TransactionBehavior::Immediate)?;
    let found = user_version(&tx)?;
    refuse_newer(found, supported)?;
    let pending = &migrations[found as usize..];
    if found > 0 && pending.iter().any(|migration| migration.run.is_none()) {
        return Err(StoreError::SchemaRetired { found });
    }
    // Nobody else writes from here on, so the file is as the snapshot has it.
    if found > 0 && !pending.is_empty() {
        check_space(&tx, pending, disk)?;
        snapshot(&tx, found, disk);
    }
    for run in pending.iter().filter_map(|migration| migration.run) {
        run(&tx)?;
    }
    tx.pragma_update(None, "user_version", supported)?;
    Ok(tx.commit()?)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use test_case::test_case;

    use super::*;
    use crate::store::Store;
    use crate::store::sqlite::SqliteStore;
    use crate::store::sqlite::connection::{DB_FILE, PAGE_SIZE_BYTES, Role, open};

    const TABLES: &[&str] = &[
        "deleted_sessions",
        "imported_logs",
        "input_history",
        "legacy_rewrites",
        "plugin_state",
        "recent_models",
        "records",
        "session_leases",
        "sessions",
        "settings",
        "trusted_folders",
    ];
    const AUTO_VACUUM_INCREMENTAL: i64 = 2;
    const STORED_SESSION: &str = "CNK1hV6GWoysH3KQMm5wu";
    const SESSION_WITH_RECORD: &str = "
        INSERT INTO sessions VALUES ('CNK1hV6GWoysH3KQMm5wu', '/w', '/w', NULL, '{}', 4, 't', 1, 1, 1, 'live', 1, 1, 1);
        INSERT INTO records VALUES ('CNK1hV6GWoysH3KQMm5wu', 0, 'msg', '{}');
    ";

    fn table_names(conn: &Connection) -> Vec<String> {
        let mut statement = conn
            .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn strict_tables(conn: &Connection) -> Vec<String> {
        let mut statement = conn
            .prepare("SELECT name FROM pragma_table_list WHERE strict = 1 AND schema = 'main' ORDER BY name")
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[test]
    fn fresh_db_has_expected_pragmas_and_schema() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = open(&dir.path().join(DB_FILE), Role::Write).unwrap();
        migrate(&mut conn, MIGRATIONS).unwrap();

        let journal_mode: String = conn
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .unwrap();
        let auto_vacuum: i64 = conn
            .pragma_query_value(None, "auto_vacuum", |row| row.get(0))
            .unwrap();
        assert_eq!(journal_mode, "wal");
        assert_eq!(auto_vacuum, AUTO_VACUUM_INCREMENTAL);
        let page_size: i64 = conn
            .pragma_query_value(None, "page_size", |row| row.get(0))
            .unwrap();
        assert_eq!(page_size, PAGE_SIZE_BYTES);
        assert_eq!(user_version(&conn).unwrap(), version_after(MIGRATIONS));
        assert_eq!(table_names(&conn), TABLES);
        assert_eq!(strict_tables(&conn), TABLES);
    }

    fn create_at_version(path: &Path, version: u32, rows: &str) {
        let mut conn = open(path, Role::Write).unwrap();
        prepare_file(&conn).unwrap();
        let tx = Transaction::new(&mut conn, TransactionBehavior::Immediate).unwrap();
        let steps = MIGRATIONS[..version as usize].iter();
        for run in steps.filter_map(|migration| migration.run) {
            run(&tx).unwrap();
        }
        tx.execute_batch(rows).unwrap();
        tx.pragma_update(None, "user_version", version).unwrap();
        tx.commit().unwrap();
    }

    #[test_case(0; "from_empty")]
    #[test_case(1; "from_initial_schema")]
    #[test_case(2; "from_rewriting_phase")]
    #[test_case(3; "from_imported_logs")]
    fn migrates_from_every_prior_version(from: u32) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DB_FILE);
        create_at_version(&path, from, "");
        let mut conn = open(&path, Role::Write).unwrap();
        migrate(&mut conn, MIGRATIONS).unwrap();
        assert_eq!(user_version(&conn).unwrap(), version_after(MIGRATIONS));
        assert_eq!(table_names(&conn), TABLES);
        assert_eq!(strict_tables(&conn), TABLES);
    }

    /// A database an earlier build left at version 2 without
    /// `imported_logs` migrates, and deleting and import lookups work.
    #[test]
    fn version_two_without_imported_logs_gets_the_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DB_FILE);
        create_at_version(&path, 2, SESSION_WITH_RECORD);
        open(&path, Role::Write)
            .unwrap()
            .execute_batch("DROP TABLE imported_logs")
            .unwrap();

        let store = SqliteStore::open(dir.path()).unwrap();

        assert_eq!(store.imported_fingerprint(STORED_SESSION).unwrap(), None);
        store.delete_session(STORED_SESSION, None).unwrap();
        assert_eq!(store.journal_head(STORED_SESSION).unwrap(), None);
    }

    #[test]
    fn rewriting_phase_migration_keeps_records() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DB_FILE);
        create_at_version(&path, 1, SESSION_WITH_RECORD);
        let mut conn = open(&path, Role::Write).unwrap();

        migrate(&mut conn, MIGRATIONS).unwrap();

        let records: i64 = conn
            .query_row("SELECT COUNT(*) FROM records", [], |row| row.get(0))
            .unwrap();
        assert_eq!(records, 1);
        let foreign_keys: i64 = conn
            .pragma_query_value(None, "foreign_keys", |row| row.get(0))
            .unwrap();
        assert_eq!(foreign_keys, 1);
        conn.execute("UPDATE sessions SET phase = 'rewriting'", [])
            .unwrap();
    }

    #[test]
    fn current_schema_opens_without_writing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DB_FILE);
        migrate(&mut open(&path, Role::Write).unwrap(), MIGRATIONS).unwrap();
        let mut conn = open(&path, Role::Write).unwrap();
        let data_version = |conn: &Connection| -> i64 {
            conn.pragma_query_value(None, "data_version", |row| row.get(0))
                .unwrap()
        };
        let observer = open(&path, Role::Read).unwrap();
        let before = data_version(&observer);

        migrate(&mut conn, MIGRATIONS).unwrap();

        assert_eq!(data_version(&observer), before);
    }

    #[test]
    fn refuses_newer_schema_without_writing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DB_FILE);
        let newer = version_after(MIGRATIONS) + 1;
        {
            let conn = Connection::open(&path).unwrap();
            conn.pragma_update(None, "user_version", newer).unwrap();
        }
        let before = fs::read(&path).unwrap();

        let mut conn = open(&path, Role::Write).unwrap();
        let error = migrate(&mut conn, MIGRATIONS).unwrap_err();
        drop(conn);

        assert_eq!(
            error,
            StoreError::SchemaTooNew {
                found: newer,
                supported: version_after(MIGRATIONS),
            }
        );
        assert_eq!(
            error.to_string(),
            format!(
                "makima.db was upgraded by a newer makima (schema {newer}, this build supports {}); update makima",
                version_after(MIGRATIONS)
            )
        );
        assert_eq!(fs::read(&path).unwrap(), before);
    }
}
