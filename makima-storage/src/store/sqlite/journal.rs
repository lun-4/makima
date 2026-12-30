//! Sessions, their append-only records, and the leases that fence writes.

use std::time::SystemTime;

use makima_domain::id::MakimaId;
use rusqlite::{Connection, OptionalExtension, params};
use tracing::warn;

use crate::sessions::{DEFAULT_TITLE, LOG_FORMAT_VERSION, SessionSummary};
use crate::store::clock::{epoch_ms, from_epoch_ms, is_fresh};
use crate::store::summary::SummaryFold;
use crate::store::{
    AppendAck, CwdKey, JournalHead, LeaseToken, ListFilter, LockBeat, NewSession, RecordIn,
    RecordPage, StoreError, StoredRecord,
};

pub(super) const LIVE: &str = "live";
pub(super) const IMPORTING: &str = "importing";
pub(super) const DELETING: &str = "deleting";
pub(super) const REWRITING: &str = "rewriting";
const TOKEN_BYTES: usize = 16;

pub(super) struct RewriteExpectation {
    pub log_version: u32,
    pub next_ord: u64,
    pub staged_count: u64,
}

/// What one chunk transaction may write at most.
pub(super) struct ChunkLimits {
    pub bytes: usize,
    pub rows: usize,
}

pub(super) enum RewriteStep {
    More,
    Done(AppendAck),
}

pub(super) struct Head {
    pub phase: String,
    next_ord: u64,
    next_seq: u64,
    log_version: u32,
    title: String,
    updated_at: u64,
    message_count: usize,
}

impl Head {
    fn ack(&self) -> AppendAck {
        AppendAck {
            next_ord: self.next_ord,
            next_seq: self.next_seq,
        }
    }

    fn fold(&self) -> SummaryFold {
        SummaryFold::resume(
            self.title.clone(),
            self.updated_at,
            self.message_count,
            self.next_seq,
        )
    }
}

pub(super) fn head(conn: &Connection, session_id: &str) -> Result<Option<Head>, StoreError> {
    Ok(conn
        .query_row(
            "SELECT phase, next_ord, next_seq, log_version, title, updated_at, message_count
             FROM sessions WHERE id = ?1",
            [session_id],
            |row| {
                Ok(Head {
                    phase: row.get(0)?,
                    next_ord: row.get(1)?,
                    next_seq: row.get(2)?,
                    log_version: row.get(3)?,
                    title: row.get(4)?,
                    updated_at: row.get(5)?,
                    message_count: row.get(6)?,
                })
            },
        )
        .optional()?)
}

fn live_head(conn: &Connection, session_id: &str) -> Result<Head, StoreError> {
    match head(conn, session_id)? {
        Some(head) if head.phase == LIVE => Ok(head),
        _ => Err(StoreError::NotFound(session_id.to_owned())),
    }
}

pub(super) fn lease_row(
    conn: &Connection,
    session_id: &str,
) -> Result<Option<(String, u64)>, StoreError> {
    Ok(conn
        .query_row(
            "SELECT owner_token, heartbeat_at_ms FROM session_leases WHERE session_id = ?1",
            [session_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

/// A session id names directories under `sessions/`, so only a real one may
/// create rows or reach the files: `.` or `` would name the whole tree.
pub(super) fn check_session_id(session_id: &str) -> Result<(), StoreError> {
    match session_id.parse::<MakimaId>() {
        Ok(_) => Ok(()),
        Err(_) => Err(StoreError::InvalidSessionId(session_id.to_owned())),
    }
}

/// Ownership, not freshness: a lease whose beats lapsed still writes until
/// another owner actually takes the session.
pub(super) fn fence(
    conn: &Connection,
    lease: &LeaseToken,
    session_id: &str,
) -> Result<(), StoreError> {
    check_session_id(session_id)?;
    let owned = lease.session_id == session_id
        && lease_row(conn, session_id)?.is_some_and(|(token, _)| token == lease.token);
    if owned {
        Ok(())
    } else {
        Err(StoreError::LeaseLost {
            session_id: session_id.to_owned(),
        })
    }
}

/// True when another owner holds a fresh lease on the session.
pub(super) fn held_elsewhere(
    conn: &Connection,
    session_id: &str,
    own: Option<&LeaseToken>,
    now: SystemTime,
) -> Result<bool, StoreError> {
    Ok(lease_row(conn, session_id)?.is_some_and(|(token, at)| {
        own.is_none_or(|own| own.token != token) && is_fresh(from_epoch_ms(at), now)
    }))
}

fn conflict(session_id: &str, ord: u64) -> StoreError {
    StoreError::AppendConflict {
        session_id: session_id.to_owned(),
        ord,
    }
}

fn batch_end(session_id: &str, base_ord: u64, records: &[RecordIn]) -> Result<u64, StoreError> {
    u64::try_from(records.len())
        .ok()
        .and_then(|len| base_ord.checked_add(len))
        .ok_or_else(|| conflict(session_id, base_ord))
}

fn stored_equal(
    conn: &Connection,
    session_id: &str,
    base_ord: u64,
    records: &[RecordIn],
) -> Result<bool, StoreError> {
    let mut statement = conn.prepare(
        "SELECT payload FROM records WHERE session_id = ?1 AND ord >= ?2 ORDER BY ord LIMIT ?3",
    )?;
    let stored = statement.query_map(params![session_id, base_ord, records.len()], |row| {
        row.get::<_, String>(0)
    })?;
    let mut expected = records.iter();
    for payload in stored {
        let payload = payload?;
        if expected
            .next()
            .is_none_or(|record| record.payload != payload)
        {
            return Ok(false);
        }
    }
    Ok(expected.next().is_none())
}

pub(super) fn insert_records(
    conn: &Connection,
    session_id: &str,
    base_ord: u64,
    records: &[RecordIn],
    fold: &mut SummaryFold,
) -> Result<(), StoreError> {
    let mut statement = conn.prepare_cached(
        "INSERT INTO records (session_id, ord, kind, payload) VALUES (?1, ?2, ?3, ?4)",
    )?;
    for (ord, record) in (base_ord..).zip(records) {
        statement.execute(params![session_id, ord, record.kind, record.payload])?;
        fold.push(record.payload.as_bytes());
    }
    Ok(())
}

pub(super) fn write_summary(
    conn: &Connection,
    session_id: &str,
    fold: &SummaryFold,
    next_ord: u64,
) -> Result<AppendAck, StoreError> {
    conn.execute(
        "UPDATE sessions SET title = ?2, updated_at = ?3, message_count = ?4, next_ord = ?5, next_seq = ?6
         WHERE id = ?1",
        params![
            session_id,
            fold.title(),
            fold.updated_at,
            fold.message_count,
            next_ord,
            fold.next_seq
        ],
    )?;
    Ok(AppendAck {
        next_ord,
        next_seq: fold.next_seq,
    })
}

/// The order matters: a batch that already committed acks even after a
/// takeover, so a retry whose first attempt landed is never `LeaseLost`.
pub(super) fn append(
    conn: &Connection,
    lease: &LeaseToken,
    session_id: &str,
    base_ord: u64,
    records: &[RecordIn],
) -> Result<AppendAck, StoreError> {
    let head = live_head(conn, session_id)?;
    let end = batch_end(session_id, base_ord, records)?;
    if end <= head.next_ord {
        return if stored_equal(conn, session_id, base_ord, records)? {
            Ok(head.ack())
        } else {
            Err(conflict(session_id, base_ord))
        };
    }
    fence(conn, lease, session_id)?;
    if base_ord != head.next_ord {
        return Err(conflict(session_id, head.next_ord));
    }
    let mut fold = head.fold();
    insert_records(conn, session_id, base_ord, records, &mut fold)?;
    write_summary(conn, session_id, &fold, end)
}

pub(super) fn publish(
    conn: &Connection,
    lease: &LeaseToken,
    session: &NewSession,
    staged: u64,
    records: &[RecordIn],
    now: SystemTime,
) -> Result<AppendAck, StoreError> {
    match head(conn, &session.id)? {
        Some(head) if head.phase == LIVE => {
            return append(conn, lease, &session.id, staged, records);
        }
        Some(_) => return Err(conflict(&session.id, 0)),
        None => {}
    }
    fence(conn, lease, &session.id)?;
    conn.execute(
        "DELETE FROM deleted_sessions WHERE session_id = ?1",
        [&session.id],
    )?;
    insert_session(conn, session, LIVE, now)?;
    let mut fold = SummaryFold::default();
    move_staged(conn, &session.id, staged, &mut fold)?;
    insert_records(conn, &session.id, staged, records, &mut fold)?;
    write_summary(
        conn,
        &session.id,
        &fold,
        batch_end(&session.id, staged, records)?,
    )
}

/// Staging shares `legacy_rewrites` with the legacy rewrite: only a
/// published session is rewritten, so a session never has both.
pub(super) fn publish_stage(
    conn: &Connection,
    lease: &LeaseToken,
    session_id: &str,
    base_ord: u64,
    records: &[RecordIn],
) -> Result<(), StoreError> {
    if head(conn, session_id)?.is_some() {
        return Err(conflict(session_id, base_ord));
    }
    fence(conn, lease, session_id)?;
    batch_end(session_id, base_ord, records)?;
    stage(conn, session_id, base_ord, records)
}

fn stage(
    conn: &Connection,
    session_id: &str,
    base_ord: u64,
    records: &[RecordIn],
) -> Result<(), StoreError> {
    conn.execute(
        "DELETE FROM legacy_rewrites WHERE session_id = ?1 AND ord >= ?2",
        params![session_id, base_ord],
    )?;
    let mut statement = conn.prepare_cached(
        "INSERT INTO legacy_rewrites (session_id, ord, kind, payload) VALUES (?1, ?2, ?3, ?4)",
    )?;
    for (ord, record) in (base_ord..).zip(records) {
        statement.execute(params![session_id, ord, record.kind, record.payload])?;
    }
    Ok(())
}

/// Moves the `count` records [`publish_stage`] staged into the journal, and
/// drops any others.
fn move_staged(
    conn: &Connection,
    session_id: &str,
    count: u64,
    fold: &mut SummaryFold,
) -> Result<(), StoreError> {
    let mut staged = conn.prepare(
        "SELECT ord, kind, payload FROM legacy_rewrites
         WHERE session_id = ?1 AND ord < ?2 ORDER BY ord",
    )?;
    let mut rows = staged.query(params![session_id, count])?;
    let mut insert = conn.prepare_cached(
        "INSERT INTO records (session_id, ord, kind, payload) VALUES (?1, ?2, ?3, ?4)",
    )?;
    let mut next_ord = 0;
    while let Some(row) = rows.next()? {
        if row.get::<_, u64>(0)? != next_ord {
            return Err(conflict(session_id, next_ord));
        }
        let (kind, payload): (String, String) = (row.get(1)?, row.get(2)?);
        insert.execute(params![session_id, next_ord, kind, payload])?;
        fold.push(payload.as_bytes());
        next_ord += 1;
    }
    drop(rows);
    if next_ord != count {
        return Err(conflict(session_id, next_ord));
    }
    conn.execute(
        "DELETE FROM legacy_rewrites WHERE session_id = ?1",
        [session_id],
    )?;
    Ok(())
}

/// An empty journal: the summary columns start at the defaults the first
/// `write_summary` replaces.
pub(super) fn insert_session(
    conn: &Connection,
    session: &NewSession,
    phase: &str,
    now: SystemTime,
) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO sessions (id, cwd, cwd_canonical, parent_id, model, log_version, title,
           created_at, updated_at, message_count, phase, phase_at_ms, next_ord, next_seq)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 0, 0, ?9, ?10, 0, 0)",
        params![
            session.id,
            session.cwd.cwd,
            session.cwd.canonical,
            session.parent_id,
            session.model,
            session.log_version,
            DEFAULT_TITLE,
            session.created_at,
            phase,
            epoch_ms(now)
        ],
    )?;
    Ok(())
}

/// Like an append, a stage that already landed acks even after a takeover.
pub(super) fn rewrite_stage(
    conn: &Connection,
    lease: &LeaseToken,
    session_id: &str,
    base_ord: u64,
    records: &[RecordIn],
) -> Result<(), StoreError> {
    let head = live_head(conn, session_id)?;
    let end = batch_end(session_id, base_ord, records)?;
    if head.log_version == LOG_FORMAT_VERSION
        && end <= head.next_ord
        && stored_equal(conn, session_id, base_ord, records)?
    {
        return Ok(());
    }
    fence(conn, lease, session_id)?;
    if head.log_version >= LOG_FORMAT_VERSION {
        return Err(conflict(session_id, base_ord));
    }
    stage(conn, session_id, base_ord, records)
}

/// Checks the staged rewrite and hides the session while it is swapped in,
/// so no reader sees old and new records mixed. `Some` when the rewrite
/// already landed.
pub(super) fn rewrite_begin(
    conn: &Connection,
    lease: &LeaseToken,
    session_id: &str,
    expected: RewriteExpectation,
    now: SystemTime,
) -> Result<Option<AppendAck>, StoreError> {
    let head = match head(conn, session_id)? {
        Some(head) if head.phase == REWRITING => return Ok(None),
        Some(head) if head.phase == LIVE => head,
        _ => return Err(StoreError::NotFound(session_id.to_owned())),
    };
    if head.log_version == LOG_FORMAT_VERSION && head.next_ord == expected.staged_count {
        return Ok(Some(head.ack()));
    }
    fence(conn, lease, session_id)?;
    if head.log_version >= LOG_FORMAT_VERSION
        || head.log_version != expected.log_version
        || head.next_ord != expected.next_ord
    {
        return Err(conflict(session_id, head.next_ord));
    }
    let (count, end): (u64, u64) = conn.query_row(
        "SELECT COUNT(*), COALESCE(MAX(ord) + 1, 0) FROM legacy_rewrites WHERE session_id = ?1",
        [session_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if count != expected.staged_count || end != expected.staged_count {
        return Err(conflict(session_id, count));
    }
    let fold = SummaryFold::default();
    conn.execute(
        "UPDATE sessions SET phase = ?2, phase_at_ms = ?3, log_version = ?4, title = ?5,
           updated_at = ?6, message_count = ?7, next_ord = 0, next_seq = ?8
         WHERE id = ?1",
        params![
            session_id,
            REWRITING,
            epoch_ms(now),
            LOG_FORMAT_VERSION,
            fold.title(),
            fold.updated_at,
            fold.message_count,
            fold.next_seq
        ],
    )?;
    Ok(None)
}

/// One short step of a begun rewrite: it moves the next staged records over
/// the old ones, then drops the old records past the new end, then shows the
/// session again. Every step reads its progress from the tables, so any
/// process can resume a rewrite a crash interrupted.
pub(super) fn rewrite_step(
    conn: &Connection,
    session_id: &str,
    limits: &ChunkLimits,
    now: SystemTime,
) -> Result<RewriteStep, StoreError> {
    let head = match head(conn, session_id)? {
        Some(head) if head.phase == REWRITING => head,
        Some(head) if head.phase == LIVE => return Ok(RewriteStep::Done(head.ack())),
        _ => return Err(StoreError::NotFound(session_id.to_owned())),
    };
    conn.execute(
        "UPDATE sessions SET phase_at_ms = ?2 WHERE id = ?1",
        params![session_id, epoch_ms(now)],
    )?;
    let staged = staged_chunk(conn, session_id, limits)?;
    if let Some((last, _)) = staged.last() {
        let next_ord = last + 1;
        let mut fold = head.fold();
        let mut upsert = conn.prepare_cached(
            "INSERT INTO records (session_id, ord, kind, payload) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (session_id, ord) DO UPDATE SET kind = excluded.kind, payload = excluded.payload",
        )?;
        for (ord, record) in &staged {
            upsert.execute(params![session_id, ord, record.kind, record.payload])?;
            fold.push(record.payload.as_bytes());
        }
        conn.execute(
            "DELETE FROM legacy_rewrites WHERE session_id = ?1 AND ord < ?2",
            params![session_id, next_ord],
        )?;
        write_summary(conn, session_id, &fold, next_ord)?;
        return Ok(RewriteStep::More);
    }
    let trimmed = conn.execute(
        "DELETE FROM records WHERE rowid IN
           (SELECT rowid FROM records WHERE session_id = ?1 AND ord >= ?2 LIMIT ?3)",
        params![session_id, head.next_ord, limits.rows],
    )?;
    if trimmed == limits.rows {
        return Ok(RewriteStep::More);
    }
    conn.execute(
        "UPDATE sessions SET phase = ?2 WHERE id = ?1",
        params![session_id, LIVE],
    )?;
    Ok(RewriteStep::Done(head.ack()))
}

fn staged_chunk(
    conn: &Connection,
    session_id: &str,
    limits: &ChunkLimits,
) -> Result<Vec<(u64, RecordIn)>, StoreError> {
    let mut statement = conn.prepare(
        "SELECT ord, kind, payload FROM legacy_rewrites WHERE session_id = ?1 ORDER BY ord LIMIT ?2",
    )?;
    let mut rows = statement.query(params![session_id, limits.rows])?;
    let mut chunk = Vec::new();
    let mut bytes = 0;
    while bytes < limits.bytes
        && let Some(row) = rows.next()?
    {
        let record = RecordIn {
            kind: row.get(1)?,
            payload: row.get(2)?,
        };
        bytes += record.payload.len();
        chunk.push((row.get(0)?, record));
    }
    Ok(chunk)
}

pub(super) fn journal_head(
    conn: &Connection,
    session_id: &str,
) -> Result<Option<JournalHead>, StoreError> {
    Ok(head(conn, session_id)?
        .filter(|head| head.phase == LIVE)
        .map(|head| JournalHead {
            next_ord: head.next_ord,
            next_seq: head.next_seq,
            log_version: head.log_version,
        }))
}

/// A page of a session in `phase`; any other phase is `NotFound`.
pub(super) fn records(
    conn: &Connection,
    session_id: &str,
    phase: &str,
    after_ord: Option<u64>,
    limit_bytes: usize,
) -> Result<RecordPage, StoreError> {
    let log_version = match head(conn, session_id)? {
        Some(head) if head.phase == phase => head.log_version,
        _ => return Err(StoreError::NotFound(session_id.to_owned())),
    };
    let mut statement = conn.prepare(
        "SELECT ord, payload FROM records WHERE session_id = ?1 AND (?2 IS NULL OR ord > ?2)
         ORDER BY ord",
    )?;
    let mut rows = statement.query(params![session_id, after_ord])?;
    let mut records: Vec<StoredRecord> = Vec::new();
    let mut bytes = 0;
    while let Some(row) = rows.next()? {
        let payload: String = row.get(1)?;
        if !records.is_empty() && bytes + payload.len() > limit_bytes {
            let next_after = records.last().map(|record| record.ord);
            return Ok(RecordPage {
                records,
                next_after,
                log_version,
            });
        }
        bytes += payload.len();
        records.push(StoredRecord {
            ord: row.get(0)?,
            payload,
        });
    }
    Ok(RecordPage {
        records,
        next_after: None,
        log_version,
    })
}

pub(super) fn list(
    conn: &Connection,
    filter: &ListFilter,
    now: SystemTime,
) -> Result<Vec<SessionSummary>, StoreError> {
    let (cwd, canonical) = filter
        .cwd
        .as_ref()
        .map(|key| (key.cwd.as_str(), key.canonical.as_str()))
        .unzip();
    let mut statement = conn.prepare(
        "SELECT s.id, s.title, s.updated_at, s.cwd, s.message_count, l.owner_token, l.heartbeat_at_ms
         FROM sessions s LEFT JOIN session_leases l ON l.session_id = s.id
         WHERE s.phase = ?1 AND (?2 IS NULL OR s.cwd = ?2 OR s.cwd_canonical = ?3)
         ORDER BY s.updated_at DESC, s.created_at DESC, s.id DESC",
    )?;
    let mut rows = statement.query(params![LIVE, cwd, canonical])?;
    let mut summaries = Vec::new();
    while let Some(row) = rows.next()? {
        let raw_id: String = row.get(0)?;
        let Ok(id) = raw_id.parse::<MakimaId>() else {
            warn!(
                session_id = raw_id,
                "stored session id unparseable, skipping"
            );
            continue;
        };
        let lease: Option<(String, u64)> = row.get::<_, Option<String>>(5)?.zip(row.get(6)?);
        summaries.push(SessionSummary {
            id,
            title: row.get(1)?,
            updated_at: row.get(2)?,
            cwd: row.get(3)?,
            message_count: row.get(4)?,
            open_elsewhere: lease.is_some_and(|(token, at)| {
                !filter.own_tokens.contains(&token) && is_fresh(from_epoch_ms(at), now)
            }),
        });
    }
    Ok(summaries)
}

pub(super) fn latest(conn: &Connection, cwd: &CwdKey) -> Result<Option<String>, StoreError> {
    Ok(conn
        .query_row(
            "SELECT id FROM sessions WHERE phase = ?1 AND (cwd = ?2 OR cwd_canonical = ?3)
             ORDER BY updated_at DESC, created_at DESC, id DESC LIMIT 1",
            params![LIVE, cwd.cwd, cwd.canonical],
            |row| row.get(0),
        )
        .optional()?)
}

fn new_token() -> Result<String, StoreError> {
    let mut token = [0_u8; TOKEN_BYTES];
    getrandom::fill(&mut token)
        .map_err(|error| StoreError::Io(format!("generate lease token: {error}")))?;
    Ok(token.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// `None` while the session was not deleted since it was last published;
/// otherwise the token of the lease the delete ran under, if any.
pub(super) fn deleted(
    conn: &Connection,
    session_id: &str,
) -> Result<Option<Option<String>>, StoreError> {
    Ok(conn
        .query_row(
            "SELECT deleted_by FROM deleted_sessions WHERE session_id = ?1",
            [session_id],
            |row| row.get(0),
        )
        .optional()?)
}

/// Records a delete run under `own`.
pub(super) fn mark_deleted(
    conn: &Connection,
    session_id: &str,
    own: Option<&LeaseToken>,
) -> Result<(), StoreError> {
    conn.execute(
        "INSERT OR REPLACE INTO deleted_sessions (session_id, deleted_by) VALUES (?1, ?2)",
        params![session_id, own.map(|own| &own.token)],
    )?;
    Ok(())
}

/// Takes the lease when it is absent, stale, or already `previous`'s, which
/// then keeps its token. Sessions being imported or deleted cannot be
/// claimed, nor can a deleted one with any earlier lease but the one its
/// delete ran under: a stalled owner's beat would otherwise take it back as
/// if it were a session not yet published, even when the deleter took the
/// stale lease over first. A session taken over before it was published
/// starts without the plugin state of its last owner.
pub(super) fn claim(
    conn: &Connection,
    session_id: &str,
    pid: u32,
    previous: Option<&LeaseToken>,
    holder: &str,
    now: SystemTime,
) -> Result<Option<LeaseToken>, StoreError> {
    check_session_id(session_id)?;
    let head = head(conn, session_id)?;
    if head.as_ref().is_some_and(|head| head.phase != LIVE) {
        return Ok(None);
    }
    if let Some(previous) = previous
        && let Some(deleted_by) = deleted(conn, session_id)?
        && deleted_by.as_ref() != Some(&previous.token)
    {
        return Ok(None);
    }
    let kept = previous
        .filter(|previous| previous.session_id == session_id)
        .map(|previous| previous.token.as_str());
    let other = lease_row(conn, session_id)?.filter(|(token, _)| kept != Some(token.as_str()));
    if let Some((_, at)) = other {
        if is_fresh(from_epoch_ms(at), now) {
            return Ok(None);
        }
        if head.is_none() {
            conn.execute(
                "DELETE FROM plugin_state WHERE session_id = ?1",
                [session_id],
            )?;
        }
    }
    let token = match kept {
        Some(token) => token.to_owned(),
        None => new_token()?,
    };
    conn.execute(
        "INSERT INTO session_leases (session_id, owner_token, pid, holder, heartbeat_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (session_id) DO UPDATE SET owner_token = excluded.owner_token,
           pid = excluded.pid, holder = excluded.holder, heartbeat_at_ms = excluded.heartbeat_at_ms",
        params![session_id, token, pid, holder, epoch_ms(now)],
    )?;
    Ok(Some(LeaseToken {
        session_id: session_id.to_owned(),
        token,
        pid,
    }))
}

/// `true` when the beat refreshed a lease still ours. The lease moves to
/// `holder`, so a holder that reconnected owns what it beats.
pub(super) fn refresh(
    conn: &Connection,
    lease: &LeaseToken,
    holder: &str,
    now: SystemTime,
) -> Result<bool, StoreError> {
    Ok(conn.execute(
        "UPDATE session_leases SET heartbeat_at_ms = ?3, holder = ?4
         WHERE session_id = ?1 AND owner_token = ?2",
        params![lease.session_id, lease.token, epoch_ms(now), holder],
    )? == 1)
}

pub(super) fn reclaimed(lease: Option<LeaseToken>) -> LockBeat {
    match lease {
        Some(_) => LockBeat::Claimed,
        None => LockBeat::Lost,
    }
}

/// With `holder`, only a lease that holder claimed last goes: the same token
/// reclaimed by another holder stays.
pub(super) fn release(
    conn: &Connection,
    lease: &LeaseToken,
    holder: Option<&str>,
) -> Result<(), StoreError> {
    conn.execute(
        "DELETE FROM session_leases WHERE session_id = ?1 AND owner_token = ?2
           AND (?3 IS NULL OR holder = ?3)",
        params![lease.session_id, lease.token, holder],
    )?;
    Ok(())
}
