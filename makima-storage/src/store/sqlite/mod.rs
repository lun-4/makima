//! The local [`Store`] on `<state>/makima.db`, and how a SQLite database is
//! opened. One write connection, one heartbeat connection and the
//! checkpointer live as long as the store; every read opens its own
//! short-lived connection.

mod bulk;
mod checkpointer;
mod connection;
mod journal;
mod migrations;
mod private;
mod spending;
mod state;
mod upgrade;

use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use event_listener::{Event, EventListener};
use makima_domain::LockExt;
use rusqlite::{Connection, ErrorCode, Transaction, TransactionBehavior, params};
use tracing::warn;

pub(crate) use self::bulk::{ImportedLog, PluginEntry, WRITE_CHUNK_BYTES};
use self::checkpointer::{Checkpointer, checkpoint};
pub use self::connection::DB_FILE;
use self::connection::{Role, incremental_vacuum_step};
use self::journal::{
    ChunkLimits, DELETING, IMPORTING, LIVE, REWRITING, RewriteExpectation, RewriteStep,
};
pub use self::migrations::{Migration, migrate};
pub use self::private::{create_private_dir, open_private};
pub use self::spending::read_spending;
pub(crate) use self::state::StateTx;
use crate::lock::Lock;
use crate::offload_cleanup::Root;
use crate::plugin_session::PLUGIN_STATE_DIR;
use crate::sessions::{ARCHIVE_DIR, OFFLOAD_DIR, SESSIONS_DIR, SessionSummary};
use crate::store::clock::{Clock, epoch_ms, from_epoch_ms, is_within, system_clock};
use crate::store::{
    AppendAck, CwdKey, HistoryEntry, JournalHead, LeaseToken, ListFilter, LockBeat, NewSession,
    RecordIn, RecordPage, Setting, Store, StoreError, StoreStatus, TrustedFolder,
};

/// Held by an import for its whole run; the open-time sweep only runs while
/// it can take it.
pub(crate) const IMPORT_LOCK_FILE: &str = "import.lock";
pub const LOCAL_HOLDER: &str = "local";
/// Rows per delete transaction, so a heartbeat never waits for a whole session.
const DELETE_CHUNK_ROWS: usize = 5000;
/// A delete refreshes its row every chunk; one this quiet was interrupted.
const ABANDONED_AFTER: Duration = Duration::from_secs(60);
/// A lease this quiet has no owner left to come back. Staleness only lets
/// another owner take a lease over: a stalled owner (a suspended laptop, a
/// slow disk) still writes under it, so cleanup waits far longer.
const ORPHANED_AFTER: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const REWRITE_CHUNK: ChunkLimits = ChunkLimits {
    bytes: WRITE_CHUNK_BYTES,
    rows: DELETE_CHUNK_ROWS,
};

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        match error.sqlite_error_code() {
            Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => Self::Busy,
            _ => Self::Sqlite(error.to_string()),
        }
    }
}

/// Runs {f} in a transaction that has the write lock from the start.
pub fn commit<T, E: From<StoreError>>(
    conn: &mut Connection,
    f: impl FnOnce(&Transaction) -> Result<T, E>,
) -> Result<T, E> {
    let tx = Transaction::new(conn, TransactionBehavior::Immediate).map_err(StoreError::from)?;
    let value = f(&tx)?;
    tx.commit().map_err(StoreError::from)?;
    Ok(value)
}

/// The clock is read once the write lock is ours: a beat stamped before a
/// long wait would land already stale.
fn beat(
    conn: &mut Connection,
    lease: &LeaseToken,
    holder: &str,
    clock: &Clock,
) -> Result<LockBeat, StoreError> {
    let tx = Transaction::new(conn, TransactionBehavior::Immediate)?;
    let now = clock();
    let beat = if journal::refresh(&tx, lease, holder, now)? {
        LockBeat::Held
    } else {
        journal::reclaimed(journal::claim(
            &tx,
            &lease.session_id,
            lease.pid,
            Some(lease),
            holder,
            now,
        )?)
    };
    tx.commit()?;
    Ok(beat)
}

/// Per-session rows that outlive their session unless a lease that is not
/// orphaned still writes them.
#[derive(Clone, Copy)]
enum SessionRows {
    PluginState,
    /// Staged rewrites, kept only while their session is being rewritten.
    LegacyRewrites,
    Leases,
}

impl SessionRows {
    fn table(self) -> &'static str {
        match self {
            Self::PluginState => "plugin_state",
            Self::LegacyRewrites => "legacy_rewrites",
            Self::Leases => "session_leases",
        }
    }

    /// The phase their session must be in to keep them; `None` is any.
    fn kept_in(self) -> Option<&'static str> {
        match self {
            Self::LegacyRewrites => Some(REWRITING),
            Self::PluginState | Self::Leases => None,
        }
    }
}

fn is_orphaned(heartbeat_at_ms: u64, now: SystemTime) -> bool {
    !is_within(from_epoch_ms(heartbeat_at_ms), now, ORPHANED_AFTER)
}

/// The sessions whose `rows` nobody is left to use: they are gone (or not in
/// the phase that keeps the rows) and have no lease, or an orphaned one.
fn unleased(
    tx: &Transaction,
    rows: SessionRows,
    now: SystemTime,
) -> Result<Vec<String>, StoreError> {
    let mut statement = tx.prepare(&format!(
        "SELECT DISTINCT t.session_id, l.heartbeat_at_ms FROM {} t
         LEFT JOIN session_leases l ON l.session_id = t.session_id
         WHERE t.session_id NOT IN (SELECT id FROM sessions WHERE ?1 IS NULL OR phase = ?1)",
        rows.table()
    ))?;
    let candidates: Vec<(String, Option<u64>)> = statement
        .query_map([rows.kept_in()], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    Ok(candidates
        .into_iter()
        .filter(|(_, beat)| beat.is_none_or(|at| is_orphaned(at, now)))
        .map(|(session_id, _)| session_id)
        .collect())
}

/// Runs after every chunk transaction of an import or a delete commits.
#[cfg(test)]
pub(crate) type ChunkHook = Box<dyn FnMut() + Send>;

/// The newest `makima.db` schema this build can use.
pub fn supported_schema() -> u32 {
    migrations::version_after(migrations::MIGRATIONS)
}

pub struct SqliteStore {
    root: PathBuf,
    clock: Clock,
    write: Mutex<Connection>,
    heartbeat: Mutex<Connection>,
    status: Event,
    checkpointer: Checkpointer,
    #[cfg(test)]
    chunk_hook: Mutex<Option<ChunkHook>>,
    /// Fails every rewrite step while set, as a failing disk would.
    #[cfg(any(test, feature = "test-support"))]
    rewrite_fault: Mutex<Option<StoreError>>,
    #[cfg(any(test, feature = "test-support"))]
    claim_fault: Mutex<Option<StoreError>>,
    #[cfg(test)]
    durable_hook: Mutex<Option<ChunkHook>>,
    /// The `synchronous` level each durable commit ran at.
    #[cfg(test)]
    durable_commits: Mutex<Vec<i64>>,
}

/// The database, what it was before an upgrade, and what was imported into it.
fn keep_sessions_private(root: &Path, database: &Path) -> Result<(), StoreError> {
    private::keep_files_private(database)?;
    let archive = root.join(SESSIONS_DIR).join(ARCHIVE_DIR);
    let paths = upgrade::snapshots(database).into_iter().chain([archive]);
    paths.into_iter().try_for_each(|path| {
        let metadata = fs::symlink_metadata(&path);
        private::close_to_others(&path, metadata)
    })
}

impl SqliteStore {
    pub fn open(root: &Path) -> Result<Self, StoreError> {
        Self::open_with_clock(root, system_clock())
    }

    /// Marks the file as migrated by a newer makima.
    #[cfg(any(test, feature = "test-support"))]
    pub fn pretend_newer_schema(&self) -> Result<(), StoreError> {
        let conn = self.write.lock_unpoisoned();
        Ok(conn.pragma_update(None, "user_version", supported_schema() + 1)?)
    }

    /// Opens or creates `makima.db` under `root`, brings it to this build's
    /// schema, and finishes what interrupted imports and deletes left behind.
    pub fn open_with_clock(root: &Path, clock: Clock) -> Result<Self, StoreError> {
        fs::create_dir_all(root)?;
        let path = root.join(DB_FILE);
        private::create_private_file(&path)?;
        // Everything that was ever said is in there, and what tools printed.
        if let Err(error) = keep_sessions_private(root, &path) {
            warn!(%error, "other users may read the sessions");
        }
        let mut write = connection::open(&path, Role::Write)?;
        migrations::migrate(&mut write, migrations::MIGRATIONS)?;
        let store = Self {
            root: root.to_path_buf(),
            clock,
            write: Mutex::new(write),
            heartbeat: Mutex::new(connection::open(&path, Role::Write)?),
            status: Event::new(),
            checkpointer: Checkpointer::spawn(connection::open(&path, Role::Read)?)?,
            #[cfg(test)]
            chunk_hook: Mutex::new(None),
            #[cfg(any(test, feature = "test-support"))]
            rewrite_fault: Mutex::new(None),
            #[cfg(any(test, feature = "test-support"))]
            claim_fault: Mutex::new(None),
            #[cfg(test)]
            durable_hook: Mutex::new(None),
            #[cfg(test)]
            durable_commits: Mutex::new(Vec::new()),
        };
        store.sweep();
        Ok(store)
    }

    pub(crate) fn now(&self) -> SystemTime {
        (self.clock)()
    }

    fn read(&self) -> Result<Connection, StoreError> {
        Ok(connection::open(&self.root.join(DB_FILE), Role::Read)?)
    }

    fn write<T>(
        &self,
        f: impl FnOnce(&Transaction) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let value = commit(&mut self.write.lock_unpoisoned(), f)?;
        self.checkpointer.committed();
        Ok(value)
    }

    /// A commit that survives power loss, and with it every commit before:
    /// for rows something outside the database is about to depend on.
    fn write_durable<T, E: From<StoreError>>(
        &self,
        f: impl FnOnce(&Transaction) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut conn = self.write.lock_unpoisoned();
        connection::set_durable(&conn, true).map_err(StoreError::from)?;
        let result = commit(&mut conn, |tx| {
            #[cfg(test)]
            self.durable_commits.lock_unpoisoned().push(
                tx.pragma_query_value(None, "synchronous", |row| row.get(0))
                    .map_err(StoreError::from)?,
            );
            f(tx)
        });
        if let Err(error) = connection::set_durable(&conn, false) {
            warn!(%error, "makima.db writer stays at synchronous=FULL");
        }
        result.inspect(|_| self.checkpointer.committed())
    }

    /// Runs `f` in one durable commit; an error from `f` rolls all of it
    /// back.
    pub(crate) fn write_state<T, E: From<StoreError>>(
        &self,
        f: impl FnOnce(&StateTx) -> Result<T, E>,
    ) -> Result<T, E> {
        let now = self.now();
        self.write_durable(|tx| f(&StateTx::new(tx, now)))
    }

    /// A snapshot read: every query in `f` sees the same commit.
    fn snapshot<T>(
        &self,
        f: impl FnOnce(&Transaction) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let mut conn = self.read()?;
        let tx = conn.transaction()?;
        f(&tx)
    }

    /// `claim` for a holder other than this process, such as a remote client;
    /// `holder` only names it in diagnostics.
    pub fn claim_as(
        &self,
        session_id: &str,
        pid: u32,
        previous: Option<&LeaseToken>,
        holder: &str,
    ) -> Result<Option<LeaseToken>, StoreError> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(error) = self.claim_fault.lock_unpoisoned().clone() {
            return Err(error);
        }
        self.finish_if_rewriting(session_id)?;
        self.write(|tx| journal::claim(tx, session_id, pid, previous, holder, self.now()))
    }

    /// Gives the lease on `session_id` to a new owner in one transaction, as
    /// another process taking over would, so no beat of the old owner can
    /// reclaim it in between, as it may after a plain release.
    #[cfg(any(test, feature = "test-support"))]
    pub fn take_over_lease(&self, session_id: &str, pid: u32) -> Result<LeaseToken, StoreError> {
        self.write(|tx| {
            tx.execute(
                "DELETE FROM session_leases WHERE session_id = ?1",
                [session_id],
            )?;
            journal::claim(tx, session_id, pid, None, LOCAL_HOLDER, self.now())?
                .ok_or(StoreError::OpenElsewhere)
        })
    }

    /// Whether nobody released the session, however old its lease is.
    #[cfg(any(test, feature = "test-support"))]
    pub fn has_lease(&self, session_id: &str) -> Result<bool, StoreError> {
        Ok(journal::lease_row(&self.read()?, session_id)?.is_some())
    }

    /// `release` of a lease only while `holder` claimed it last.
    pub fn release_as(&self, lease: &LeaseToken, holder: &str) -> Result<(), StoreError> {
        self.write(|tx| journal::release(tx, lease, Some(holder)))
    }

    /// Beats on its own connection, so a beat never queues behind this
    /// process's writes. A busy database is a missed beat, not a lost lease:
    /// whoever holds the write lock cannot take the lease while we wait.
    pub fn heartbeat_as(&self, lease: &LeaseToken, holder: &str) -> Result<LockBeat, StoreError> {
        match beat(
            &mut self.heartbeat.lock_unpoisoned(),
            lease,
            holder,
            &self.clock,
        ) {
            Ok(beat) => {
                self.checkpointer.committed();
                Ok(beat)
            }
            Err(StoreError::Busy) => Ok(LockBeat::Held),
            Err(error) => Err(error),
        }
    }

    fn delete_chunks(&self, session_id: &str) -> Result<(), StoreError> {
        loop {
            let now = epoch_ms(self.now());
            let deleted = self.write(|tx| {
                let deleted = tx.execute(
                    "DELETE FROM records WHERE rowid IN
                       (SELECT rowid FROM records WHERE session_id = ?1 LIMIT ?2)",
                    params![session_id, DELETE_CHUNK_ROWS],
                )?;
                tx.execute(
                    "UPDATE sessions SET phase_at_ms = ?2 WHERE id = ?1",
                    params![session_id, now],
                )?;
                Ok(deleted)
            })?;
            self.chunk_committed();
            if deleted < DELETE_CHUNK_ROWS {
                break;
            }
        }
        // Durable, since callers remove the session's files next: a delete
        // lost to power loss would bring the session back without them.
        self.write_durable(|tx| {
            tx.execute(
                "DELETE FROM session_leases WHERE session_id = ?1",
                [session_id],
            )?;
            tx.execute(
                "DELETE FROM legacy_rewrites WHERE session_id = ?1",
                [session_id],
            )?;
            tx.execute(
                "DELETE FROM imported_logs WHERE session_id = ?1",
                [session_id],
            )?;
            tx.execute("DELETE FROM sessions WHERE id = ?1", [session_id])?;
            Ok(())
        })
    }

    fn chunk_committed(&self) {
        #[cfg(test)]
        if let Some(hook) = self.chunk_hook.lock_unpoisoned().as_mut() {
            hook();
        }
    }

    /// Backups and offloaded output go with the session; failing to sweep
    /// them must not fail a delete whose journal is already gone. Only an id
    /// that is one plain path component names a session's own directory.
    fn remove_session_files(&self, session_id: &str) {
        let mut parts = Path::new(session_id).components();
        let single = matches!(
            (parts.next(), parts.next()),
            (Some(Component::Normal(part)), None) if part == session_id
        );
        if !single {
            warn!(session_id, "session files not removed: not a session id");
            return;
        }
        let sessions =
            match Root::open(&self.root).and_then(|root| root.directory(Path::new(SESSIONS_DIR))) {
                Ok(sessions) => sessions,
                Err(error) if error.kind() == ErrorKind::NotFound => return,
                Err(error) => {
                    warn!(%error, session_id, "session files remain after delete");
                    return;
                }
            };
        for dir in [OFFLOAD_DIR, ARCHIVE_DIR, PLUGIN_STATE_DIR] {
            if let Err(error) = sessions.remove(&Path::new(dir).join(session_id)) {
                warn!(%error, session_id, dir, "session files remain after delete");
            }
        }
    }

    /// Frees pages in steps of one chunk, each its own transaction.
    fn vacuum(&self) {
        loop {
            let step = incremental_vacuum_step(&self.write.lock_unpoisoned());
            match step {
                Ok(more) => {
                    self.checkpointer.committed();
                    if !more {
                        return;
                    }
                    self.chunk_committed();
                }
                Err(error) => {
                    warn!(%error, "makima.db incremental vacuum failed");
                    return;
                }
            }
        }
    }

    /// Rolls forward rewrites no process has stepped for `ABANDONED_AFTER`
    /// (a live one refreshes `phase_at_ms` every step). A process that died
    /// mid-rewrite would otherwise hide the session until the next store
    /// open, which a long-lived `storage serve` may not do for weeks.
    /// A rewrite that keeps failing is logged and left for the next call, so
    /// it cannot fail every listing.
    fn finish_stale_rewrites(&self) -> Result<(), StoreError> {
        let stale_before = epoch_ms(
            self.now()
                .checked_sub(ABANDONED_AFTER)
                .unwrap_or(UNIX_EPOCH),
        );
        let stale: Vec<String> = self.snapshot(|tx| {
            let mut statement =
                tx.prepare("SELECT id FROM sessions WHERE phase = ?1 AND phase_at_ms < ?2")?;
            let rows = statement
                .query_map(params![REWRITING, stale_before], |row| row.get(0))?
                .collect::<Result<_, _>>()?;
            Ok(rows)
        })?;
        for session_id in &stale {
            if let Err(error) = self.finish_rewrite(session_id) {
                warn!(%error, session_id, "finishing an abandoned legacy rewrite failed");
            }
        }
        Ok(())
    }

    /// Drops the [`unleased`] `rows`, taking the write lock only when there
    /// are any. A failure is logged and left for the next call.
    fn drop_unleased(&self, rows: SessionRows) {
        let table = rows.table();
        let dropped = self
            .snapshot(|tx| unleased(tx, rows, self.now()))
            .and_then(|found| {
                if found.is_empty() {
                    return Ok(());
                }
                self.write(|tx| {
                    let mut delete =
                        tx.prepare(&format!("DELETE FROM {table} WHERE session_id = ?1"))?;
                    for session_id in unleased(tx, rows, self.now())? {
                        delete.execute([&session_id])?;
                    }
                    Ok(())
                })
            });
        if let Err(error) = dropped {
            warn!(%error, table, "dropping rows of sessions without an owner failed");
        }
    }

    /// A session caught mid-rewrite (its writer failed or timed out between
    /// steps) is rolled forward before anyone reads or claims it, so the
    /// retry sees the finished v4 journal instead of no session at all.
    fn finish_if_rewriting(&self, session_id: &str) -> Result<(), StoreError> {
        let rewriting = self.snapshot(|tx| {
            Ok(journal::head(tx, session_id)?.is_some_and(|head| head.phase == REWRITING))
        })?;
        if rewriting {
            self.finish_rewrite(session_id)?;
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fail_rewrite_steps(&self, error: Option<StoreError>) {
        *self.rewrite_fault.lock_unpoisoned() = error;
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fail_claims(&self, error: Option<StoreError>) {
        *self.claim_fault.lock_unpoisoned() = error;
    }

    /// Whether every attempt to save a record with `text` fails from now on, whoever makes it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fail_saving(&self, text: &str, fails: bool) -> Result<(), StoreError> {
        let sql = match fails {
            true => format!(
                "CREATE TRIGGER out_of_order BEFORE INSERT ON records
                 WHEN instr(NEW.payload, '{text}')
                 BEGIN SELECT RAISE(ABORT, 'out of order'); END"
            ),
            false => "DROP TRIGGER out_of_order".to_owned(),
        };
        self.write(|tx| Ok(tx.execute_batch(&sql)?))
    }

    /// Runs a begun rewrite to its end in chunk transactions.
    fn finish_rewrite(&self, session_id: &str) -> Result<AppendAck, StoreError> {
        loop {
            #[cfg(any(test, feature = "test-support"))]
            if let Some(error) = self.rewrite_fault.lock_unpoisoned().clone() {
                return Err(error);
            }
            let step =
                self.write(|tx| journal::rewrite_step(tx, session_id, &REWRITE_CHUNK, self.now()))?;
            match step {
                RewriteStep::More => self.chunk_committed(),
                RewriteStep::Done(ack) => return Ok(ack),
            }
        }
    }

    /// Finishes deletes and rewrites that stopped, drops imports that never
    /// finished,
    /// plus plugin state of sessions that were claimed but never published
    /// and staged rewrites, once no lease or only an orphaned one is left.
    /// Runs only while no import holds the import lock, since an import's rows
    /// are in those phases while it works. Each drop reads the clock inside
    /// its own transaction, so a beat stamped during the work before it is
    /// never judged against an earlier `now`.
    /// Cleanup that fails is logged and left for the next open, so one row
    /// that keeps failing never keeps the store from opening.
    fn sweep(&self) {
        let Ok(_import) = Lock::acquire(&self.root.join(IMPORT_LOCK_FILE)) else {
            return;
        };
        let unfinished = self.unfinished().unwrap_or_else(|error| {
            warn!(%error, "listing unfinished sessions to sweep failed");
            Vec::new()
        });
        for (session_id, phase) in &unfinished {
            if let Err(error) = self.finish_unfinished(session_id, phase) {
                warn!(%error, session_id, phase, "sweeping an unfinished session failed");
            }
        }
        for rows in [
            SessionRows::PluginState,
            SessionRows::LegacyRewrites,
            SessionRows::Leases,
        ] {
            self.drop_unleased(rows);
        }
        if !unfinished.is_empty() {
            self.vacuum();
        }
    }

    /// Sessions an import, delete or rewrite left behind.
    fn unfinished(&self) -> Result<Vec<(String, String)>, StoreError> {
        let abandoned_before = epoch_ms(
            self.now()
                .checked_sub(ABANDONED_AFTER)
                .unwrap_or(UNIX_EPOCH),
        );
        self.snapshot(|tx| {
            let mut statement = tx.prepare(
                "SELECT id, phase FROM sessions
                 WHERE phase IN (?1, ?4) OR (phase = ?2 AND phase_at_ms < ?3)",
            )?;
            let rows = statement
                .query_map(
                    params![IMPORTING, DELETING, abandoned_before, REWRITING],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?
                .collect::<Result<_, _>>()?;
            Ok(rows)
        })
    }

    fn finish_unfinished(&self, session_id: &str, phase: &str) -> Result<(), StoreError> {
        if phase == REWRITING {
            return self.finish_rewrite(session_id).map(drop);
        }
        self.delete_chunks(session_id)?;
        if phase == DELETING {
            self.remove_session_files(session_id);
        }
        Ok(())
    }
}

impl Drop for SqliteStore {
    fn drop(&mut self) {
        self.checkpointer.stop();
        let conn = self.write.lock_unpoisoned();
        if let Err(error) = conn.execute_batch("PRAGMA optimize") {
            warn!(%error, "makima.db optimize on close failed");
        }
        checkpoint(&conn);
    }
}

impl Store for SqliteStore {
    fn publish_session(
        &self,
        lease: &LeaseToken,
        head: NewSession,
        staged: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        let now = self.now();
        self.write(|tx| journal::publish(tx, lease, &head, staged, &records, now))
    }

    fn append(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError> {
        self.write(|tx| journal::append(tx, lease, session_id, base_ord, &records))
    }

    fn publish_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        self.write(|tx| journal::publish_stage(tx, lease, session_id, base_ord, &records))
    }

    fn rewrite_legacy_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError> {
        self.write(|tx| journal::rewrite_stage(tx, lease, session_id, base_ord, &records))
    }

    fn rewrite_legacy_commit(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        expected_log_version: u32,
        expected_next_ord: u64,
        staged_count: u64,
    ) -> Result<AppendAck, StoreError> {
        let expected = RewriteExpectation {
            log_version: expected_log_version,
            next_ord: expected_next_ord,
            staged_count,
        };
        let begun =
            self.write(|tx| journal::rewrite_begin(tx, lease, session_id, expected, self.now()))?;
        if let Some(ack) = begun {
            return Ok(ack);
        }
        self.chunk_committed();
        let ack = self.finish_rewrite(session_id)?;
        if ack.next_ord != staged_count {
            return Err(StoreError::AppendConflict {
                session_id: session_id.to_owned(),
                ord: ack.next_ord,
            });
        }
        Ok(ack)
    }

    fn journal_head(&self, session_id: &str) -> Result<Option<JournalHead>, StoreError> {
        self.finish_if_rewriting(session_id)?;
        journal::journal_head(&self.read()?, session_id)
    }

    fn records(
        &self,
        session_id: &str,
        after_ord: Option<u64>,
        limit_bytes: usize,
    ) -> Result<RecordPage, StoreError> {
        self.finish_if_rewriting(session_id)?;
        self.snapshot(|tx| journal::records(tx, session_id, LIVE, after_ord, limit_bytes))
    }

    fn list(&self, filter: &ListFilter) -> Result<Vec<SessionSummary>, StoreError> {
        self.finish_stale_rewrites()?;
        self.drop_unleased(SessionRows::Leases);
        journal::list(&self.read()?, filter, self.now())
    }

    fn latest(&self, cwd: &CwdKey) -> Result<Option<String>, StoreError> {
        self.finish_stale_rewrites()?;
        journal::latest(&self.read()?, cwd)
    }

    fn schema_version(&self) -> Result<u32, StoreError> {
        Ok(migrations::user_version(&self.read()?)?)
    }

    fn delete_session(&self, session_id: &str, own: Option<&LeaseToken>) -> Result<(), StoreError> {
        journal::check_session_id(session_id)?;
        self.finish_if_rewriting(session_id)?;
        self.write(|tx| {
            let now = self.now();
            match journal::head(tx, session_id)? {
                Some(head) if head.phase == LIVE || head.phase == DELETING => {}
                _ => return Err(StoreError::NotFound(session_id.to_owned())),
            }
            if journal::held_elsewhere(tx, session_id, own, now)? {
                return Err(StoreError::OpenElsewhere);
            }
            tx.execute(
                "UPDATE sessions SET phase = ?2, phase_at_ms = ?3 WHERE id = ?1",
                params![session_id, DELETING, epoch_ms(now)],
            )?;
            journal::mark_deleted(tx, session_id, own)?;
            tx.execute(
                "DELETE FROM session_leases WHERE session_id = ?1",
                [session_id],
            )?;
            tx.execute(
                "DELETE FROM plugin_state WHERE session_id = ?1",
                [session_id],
            )?;
            Ok(())
        })?;
        self.delete_chunks(session_id)?;
        self.remove_session_files(session_id);
        self.vacuum();
        Ok(())
    }

    fn claim(
        &self,
        session_id: &str,
        pid: u32,
        previous: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, StoreError> {
        self.claim_as(session_id, pid, previous, LOCAL_HOLDER)
    }

    fn heartbeat(&self, lease: &LeaseToken) -> Result<LockBeat, StoreError> {
        self.heartbeat_as(lease, LOCAL_HOLDER)
    }

    fn release(&self, lease: &LeaseToken) -> Result<(), StoreError> {
        self.write(|tx| journal::release(tx, lease, None))
    }

    fn open_elsewhere(
        &self,
        session_id: &str,
        own: Option<&LeaseToken>,
    ) -> Result<bool, StoreError> {
        journal::held_elsewhere(&self.read()?, session_id, own, self.now())
    }

    fn settings(&self, keys: &[String]) -> Result<Vec<Setting>, StoreError> {
        self.snapshot(|tx| state::settings(tx, keys))
    }

    fn put_settings(&self, expected: &[Setting], writes: &[Setting]) -> Result<bool, StoreError> {
        self.write(|tx| state::put_settings(tx, expected, writes))
    }

    fn push_recent_model(&self, model: &str, max: usize) -> Result<Vec<String>, StoreError> {
        let now = self.now();
        self.write(|tx| state::push_recent_model(tx, model, max, now))
    }

    fn recent_models(&self, limit: usize) -> Result<Vec<String>, StoreError> {
        state::recent_models(&self.read()?, limit)
    }

    fn push_input_history(&self, entry: &str, cap: usize) -> Result<u64, StoreError> {
        let now = self.now();
        self.write(|tx| state::push_input_history(tx, entry, cap, now))
    }

    fn input_history(&self, limit: usize) -> Result<Vec<HistoryEntry>, StoreError> {
        state::input_history(&self.read()?, limit)
    }

    fn remove_input_history(&self, id: u64) -> Result<bool, StoreError> {
        self.write(|tx| state::remove_input_history(tx, id))
    }

    fn trusted_folders(&self) -> Result<Vec<TrustedFolder>, StoreError> {
        state::trusted_folders(&self.read()?)
    }

    fn trust_folder(&self, path: &str, files: &[String]) -> Result<bool, StoreError> {
        self.write(|tx| state::trust_folder(tx, path, files))
    }

    fn cover_trusted_file(&self, path: &str, file: &str) -> Result<bool, StoreError> {
        self.write(|tx| state::cover_trusted_file(tx, path, file))
    }

    fn reject_folder(&self, path: &str) -> Result<bool, StoreError> {
        self.write(|tx| state::reject_folder(tx, path))
    }

    fn forget_folder(&self, candidates: &[String]) -> Result<bool, StoreError> {
        self.write(|tx| state::forget_folder(tx, candidates))
    }

    fn plugin_state_get(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<Option<String>, StoreError> {
        self.snapshot(|tx| state::plugin_state_get(tx, lease, plugin, key))
    }

    fn plugin_state_put(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
        value: &str,
    ) -> Result<(), StoreError> {
        self.write(|tx| state::plugin_state_put(tx, lease, plugin, key, value))
    }

    fn plugin_state_delete(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<(), StoreError> {
        self.write(|tx| state::plugin_state_delete(tx, lease, plugin, key))
    }

    fn status(&self) -> StoreStatus {
        StoreStatus::Connected
    }

    fn subscribe_status(&self) -> EventListener {
        self.status.listen()
    }
}

#[cfg(test)]
mod tests;
