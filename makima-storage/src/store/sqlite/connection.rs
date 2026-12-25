use std::path::Path;
use std::time::Duration;

use rusqlite::{Connection, ErrorCode};

pub const DB_FILE: &str = "makima.db";
pub(super) const BUSY_TIMEOUT_MS: u64 = 5000;
const CACHE_SIZE_KIB: i64 = 6000;
const JOURNAL_SIZE_LIMIT_BYTES: i64 = 64 << 20;
/// Records average kilobytes and reach megabytes: bigger pages mean fewer
/// overflow pages and syscalls per record.
pub(super) const PAGE_SIZE_BYTES: i64 = 16 << 10;
const UNLIMITED: i64 = -1;
/// Pages one vacuum transaction frees: the same 8 MiB a write chunk holds.
pub(super) const VACUUM_STEP_PAGES: i64 = (8 << 20) / PAGE_SIZE_BYTES;
/// Commits leave checkpoints to the store's checkpointer.
pub(super) const AUTOCHECKPOINT_OFF: i64 = 0;
/// Lets a bulk import grow the WAL to 256 MiB between checkpoints, each of
/// which costs an fsync of both files.
pub(super) const BULK_CHECKPOINT_PAGES: i64 = (256 << 20) / PAGE_SIZE_BYTES;
/// Commits skip the fsync; the checkpointer's next checkpoint syncs them.
const SYNCHRONOUS: &str = "NORMAL";
const SYNCHRONOUS_DURABLE: &str = "FULL";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    /// Commits, so it never checkpoints inline.
    Write,
    Read,
}

/// Opens a connection with the pragmas every connection shares. Persistent
/// file settings are applied separately by [`prepare_file`], once the schema
/// version says the file is ours to change.
pub(super) fn open(path: &Path, role: Role) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_millis(BUSY_TIMEOUT_MS))?;
    conn.pragma_update(None, "foreign_keys", true)?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    conn.pragma_update(None, "cache_size", -CACHE_SIZE_KIB)?;
    conn.pragma_update(None, "journal_size_limit", JOURNAL_SIZE_LIMIT_BYTES)?;
    conn.pragma_update(None, "synchronous", SYNCHRONOUS)?;
    if role == Role::Write {
        conn.pragma_update(None, "wal_autocheckpoint", AUTOCHECKPOINT_OFF)?;
    }
    Ok(conn)
}

/// `auto_vacuum` only takes effect before the first table exists, so it is
/// set ahead of the migrations; on a file that already has tables it is a
/// no-op, as is switching a WAL file to WAL.
pub(super) fn prepare_file(conn: &Connection) -> rusqlite::Result<()> {
    conn.pragma_update(None, "page_size", PAGE_SIZE_BYTES)?;
    conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
    switch_to_wal(conn)
}

/// The switch turns a read lock into a write lock, and SQLite answers that
/// with Busy at once when another connection writes, whatever the busy
/// timeout. So wait for that connection by taking a lock that does honour the
/// timeout, then try again.
fn switch_to_wal(conn: &Connection) -> rusqlite::Result<()> {
    loop {
        match conn.pragma_update(None, "journal_mode", "WAL") {
            Err(error) if error.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) => {
                conn.execute_batch("BEGIN EXCLUSIVE; ROLLBACK")?;
            }
            switched => return switched,
        }
    }
}

/// A durable commit fsyncs the WAL, and with it every commit before it.
pub(super) fn set_durable(conn: &Connection, durable: bool) -> rusqlite::Result<()> {
    let synchronous = if durable {
        SYNCHRONOUS_DURABLE
    } else {
        SYNCHRONOUS
    };
    conn.pragma_update(None, "synchronous", synchronous)
}

/// Rarer checkpoints, and no WAL truncation after each: shrinking a large
/// WAL costs more than reusing it. Leaving bulk mode truncates it once.
pub(super) fn set_bulk_checkpoints(conn: &Connection, bulk: bool) -> rusqlite::Result<()> {
    let (pages, size_limit) = if bulk {
        (BULK_CHECKPOINT_PAGES, UNLIMITED)
    } else {
        (AUTOCHECKPOINT_OFF, JOURNAL_SIZE_LIMIT_BYTES)
    };
    conn.pragma_update(None, "wal_autocheckpoint", pages)?;
    conn.pragma_update(None, "journal_size_limit", size_limit)?;
    if !bulk {
        conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
    }
    Ok(())
}

/// Frees at most one chunk of pages in its own transaction; `true` while
/// free pages remain and the step freed some. Every result row of
/// `incremental_vacuum` frees one page, so it runs to the end. A database
/// whose `auto_vacuum` is not incremental frees none, which ends the loop.
pub(super) fn incremental_vacuum_step(conn: &Connection) -> rusqlite::Result<bool> {
    let mut statement = conn.prepare(&format!("PRAGMA incremental_vacuum({VACUUM_STEP_PAGES})"))?;
    let mut rows = statement.query([])?;
    let mut freed = 0;
    while rows.next()?.is_some() {
        freed += 1;
    }
    drop(rows);
    let free: i64 = conn.pragma_query_value(None, "freelist_count", |row| row.get(0))?;
    Ok(freed > 0 && free > 0)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use test_case::test_case;

    use super::*;

    const SYNCHRONOUS_NORMAL: i64 = 1;
    const DEFAULT_AUTOCHECKPOINT: i64 = 1000;

    fn pragma(conn: &Connection, name: &str) -> i64 {
        conn.pragma_query_value(None, name, |row| row.get(0))
            .unwrap()
    }

    /// A database made outside `prepare_file` keeps `auto_vacuum` off, where
    /// a step frees nothing: the vacuum must stop instead of looping.
    #[test]
    fn vacuum_step_on_a_non_incremental_database_reports_done() {
        const ROWS: usize = 200;
        const ROW: &str = "free me";
        let conn = Connection::open_in_memory().unwrap();
        assert_eq!(pragma(&conn, "auto_vacuum"), 0);
        conn.execute_batch("CREATE TABLE filler (data TEXT)")
            .unwrap();
        for _ in 0..ROWS {
            conn.execute("INSERT INTO filler VALUES (?1)", [ROW.repeat(ROWS)])
                .unwrap();
        }
        conn.execute_batch("DELETE FROM filler").unwrap();
        assert!(pragma(&conn, "freelist_count") > 0);

        assert!(!incremental_vacuum_step(&conn).unwrap());
    }

    thread_local! {
        static LOCK_HOLDER: Cell<Option<Connection>> = const { Cell::new(None) };
    }

    /// Several makimas may start on a new state dir at once. The lock is held
    /// until SQLite waits for it, so a switch that does not wait fails.
    #[test]
    fn switch_to_wal_waits_for_another_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(DB_FILE);
        let holder = open(&path, Role::Write).unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();
        LOCK_HOLDER.set(Some(holder));
        let mut conn = open(&path, Role::Write).unwrap();
        conn.busy_handler(Some(|_| LOCK_HOLDER.take().is_some()))
            .unwrap();

        switch_to_wal(&conn).unwrap();

        let journal_mode: String = conn
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .unwrap();
        assert_eq!(journal_mode, "wal");
    }

    #[test_case(Role::Write, AUTOCHECKPOINT_OFF; "write")]
    #[test_case(Role::Read, DEFAULT_AUTOCHECKPOINT; "read")]
    fn connection_pragmas(role: Role, autocheckpoint: i64) {
        let dir = tempfile::tempdir().unwrap();
        let conn = open(&dir.path().join(DB_FILE), role).unwrap();
        assert_eq!(pragma(&conn, "foreign_keys"), 1);
        assert_eq!(pragma(&conn, "busy_timeout"), BUSY_TIMEOUT_MS as i64);
        assert_eq!(pragma(&conn, "cache_size"), -CACHE_SIZE_KIB);
        assert_eq!(
            pragma(&conn, "journal_size_limit"),
            JOURNAL_SIZE_LIMIT_BYTES
        );
        assert_eq!(pragma(&conn, "synchronous"), SYNCHRONOUS_NORMAL);
        assert_eq!(pragma(&conn, "wal_autocheckpoint"), autocheckpoint);
    }
}
