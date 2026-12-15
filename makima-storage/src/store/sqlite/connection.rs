use std::path::Path;
use std::time::Duration;

use rusqlite::Connection;

pub const DB_FILE: &str = "makima.db";
const BUSY_TIMEOUT_MS: u64 = 5000;
const CACHE_SIZE_KIB: i64 = 6000;
const JOURNAL_SIZE_LIMIT_BYTES: i64 = 64 << 20;
/// Records average kilobytes and reach megabytes: bigger pages mean fewer
/// overflow pages and syscalls per record.
pub(super) const PAGE_SIZE_BYTES: i64 = 16 << 10;
const UNLIMITED: i64 = -1;
pub(super) const DEFAULT_CHECKPOINT_PAGES: i64 = 1000;
/// Lets a bulk import grow the WAL to 256 MiB between checkpoints, each of
/// which costs an fsync of both files.
pub(super) const BULK_CHECKPOINT_PAGES: i64 = (256 << 20) / PAGE_SIZE_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    Write,
    Read,
    /// Beats are not worth an fsync: a beat lost to power loss only makes a
    /// lease stale, which it is after a reboot anyway.
    Heartbeat,
}

impl Role {
    fn synchronous(self) -> &'static str {
        match self {
            Self::Write | Self::Read => "FULL",
            Self::Heartbeat => "NORMAL",
        }
    }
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
    conn.pragma_update(None, "synchronous", role.synchronous())?;
    Ok(conn)
}

/// `auto_vacuum` only takes effect before the first table exists, so it is
/// set ahead of the migrations; on a file that already has tables it is a
/// no-op, as is switching a WAL file to WAL.
pub(super) fn prepare_file(conn: &Connection) -> rusqlite::Result<()> {
    conn.pragma_update(None, "page_size", PAGE_SIZE_BYTES)?;
    conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
    conn.pragma_update(None, "journal_mode", "WAL")
}

/// Every step of `incremental_vacuum` frees one page, so it runs to the end.
/// `relaxed` commits skip the fsync (`synchronous = NORMAL`); a later full
/// commit makes them durable, since it syncs every WAL frame before it.
pub(super) fn set_relaxed(conn: &Connection, relaxed: bool) -> rusqlite::Result<()> {
    let synchronous = if relaxed {
        "NORMAL"
    } else {
        Role::Write.synchronous()
    };
    conn.pragma_update(None, "synchronous", synchronous)
}

/// Rarer checkpoints, and no WAL truncation after each: shrinking a large
/// WAL costs more than reusing it. Leaving bulk mode truncates it once.
pub(super) fn set_bulk_checkpoints(conn: &Connection, bulk: bool) -> rusqlite::Result<()> {
    let (pages, size_limit) = if bulk {
        (BULK_CHECKPOINT_PAGES, UNLIMITED)
    } else {
        (DEFAULT_CHECKPOINT_PAGES, JOURNAL_SIZE_LIMIT_BYTES)
    };
    conn.pragma_update(None, "wal_autocheckpoint", pages)?;
    conn.pragma_update(None, "journal_size_limit", size_limit)?;
    if !bulk {
        conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
    }
    Ok(())
}

pub(super) fn incremental_vacuum(conn: &Connection) -> rusqlite::Result<()> {
    let mut statement = conn.prepare("PRAGMA incremental_vacuum")?;
    let mut rows = statement.query([])?;
    while rows.next()?.is_some() {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const SYNCHRONOUS_FULL: i64 = 2;
    const SYNCHRONOUS_NORMAL: i64 = 1;

    fn pragma(conn: &Connection, name: &str) -> i64 {
        conn.pragma_query_value(None, name, |row| row.get(0))
            .unwrap()
    }

    #[test_case(Role::Write, SYNCHRONOUS_FULL; "write")]
    #[test_case(Role::Read, SYNCHRONOUS_FULL; "read")]
    #[test_case(Role::Heartbeat, SYNCHRONOUS_NORMAL; "heartbeat")]
    fn connection_pragmas(role: Role, synchronous: i64) {
        let dir = tempfile::tempdir().unwrap();
        let conn = open(&dir.path().join(DB_FILE), role).unwrap();
        assert_eq!(pragma(&conn, "foreign_keys"), 1);
        assert_eq!(pragma(&conn, "busy_timeout"), BUSY_TIMEOUT_MS as i64);
        assert_eq!(pragma(&conn, "cache_size"), -CACHE_SIZE_KIB);
        assert_eq!(
            pragma(&conn, "journal_size_limit"),
            JOURNAL_SIZE_LIMIT_BYTES
        );
        assert_eq!(pragma(&conn, "synchronous"), synchronous);
    }
}
