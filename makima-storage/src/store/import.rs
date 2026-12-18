//! One-time import of legacy `sessions/<id>.jsonl` logs into `makima.db`.
//! Every log of every readable version is copied verbatim, one record per
//! line, checked byte for byte against its source, and only then moved to
//! `archive/<id>/v{v}.jsonl`. Nothing is deleted except the legacy lock files
//! of a session that made it in; whatever fails stays where it was and is
//! tried again on the next start.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, ErrorKind, Read};
use std::mem;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use makima_domain::id::MakimaId;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tracing::{info, warn};

use crate::lock::{Lock, LockError};
use crate::plugin_session::PLUGIN_STATE_DIR;
use crate::sessions::{ARCHIVE_DIR, LEGACY_LOG_FORMAT_VERSION, LOG_FORMAT_VERSION, SESSIONS_DIR};
use crate::store::clock::is_fresh;
use crate::store::import_state::{StateImportOutcome, import_state_files, pending_state_files};
use crate::store::sqlite::{IMPORT_LOCK_FILE, ImportedLog, PluginEntry, WRITE_CHUNK_BYTES};
use crate::store::summary::SummaryFold;
use crate::store::{
    CwdKey, LOAD_PAGE_BYTES, NewSession, RecordIn, RecordPage, SqliteStore, Store, StoreError,
};
use crate::{StateDir, retry_rename, sync_directory};

pub const WAITING_MSG: &str = "waiting for another makima to finish migrating...";
/// Under `sessions/archive/`: the legacy state files the store replaced.
pub(crate) const ARCHIVE_STATE_DIR: &str = "state";
const LEGACY_INDEX_FILES: [&str; 2] = ["scan_cache.json", "cwd_latest.json"];
const LOG_EXTENSION: &str = "jsonl";
const PLUGIN_RECORD_EXTENSION: &str = "json";
const LOCK_SUFFIX: &str = ".lock";
const OWNER_SUFFIX: &str = ".lock.owner";
const HEADER_TAG: &str = "header";
const IMPORT_LOCK_POLL: Duration = Duration::from_millis(200);
const COMPARE_BLOCK_BYTES: u64 = 1 << 20;
const READ_BUFFER_BYTES: usize = 1 << 20;
/// Staged logs per durable commit: one fsync covers the whole batch.
const BATCH_SESSIONS: usize = 64;
const BATCH_BYTES: u64 = 256 << 20;

/// Progress while the import runs, for a terminal line each.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportEvent {
    /// Another makima holds the import lock; this one waits for it.
    Waiting,
    Started {
        total: usize,
    },
    Progress {
        index: usize,
        total: usize,
        session_id: String,
    },
}

impl ImportEvent {
    pub fn line(&self) -> String {
        match self {
            Self::Waiting => WAITING_MSG.to_owned(),
            Self::Started { total } => format!("migrating {total} sessions to makima.db..."),
            Self::Progress {
                index,
                total,
                session_id,
            } => format!("[{index}/{total}] {session_id}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportFailure {
    pub session_id: String,
    pub error: String,
}

/// `skipped` are sessions another makima still had open; they are imported
/// on a later start. `state` has one outcome per legacy state file found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImportSummary {
    pub imported: usize,
    pub skipped: Vec<String>,
    pub failed: Vec<ImportFailure>,
    pub state: Vec<StateImportOutcome>,
}

/// The closing report; empty when there was nothing to import.
pub fn import_report_lines(summary: &ImportSummary) -> Vec<String> {
    if summary.imported == 0 && summary.failed.is_empty() {
        return Vec::new();
    }
    vec![format!(
        "migrated {}, {} failed (see warnings)",
        summary.imported,
        summary.failed.len()
    )]
}

#[derive(Debug, thiserror::Error)]
enum ImportError {
    #[error("file name is not a session id")]
    NotSessionId,
    #[error("log is empty")]
    Empty,
    #[error("unreadable header: {0}")]
    Header(serde_json::Error),
    #[error("first record is not a header")]
    NotHeader,
    #[error("log format v{0} cannot be imported")]
    Version(u32),
    #[error("log requires unsupported features: {0:?}")]
    Features(BTreeSet<String>),
    #[error("header names session {0}, not the one in the file name")]
    IdMismatch(String),
    #[error("line {0} is not UTF-8")]
    NotUtf8(u64),
    #[error("makima.db already holds a different journal for this session")]
    StoredJournalDiffers,
    #[error("the archive already holds a different log of this version")]
    ArchiveDiffers,
    #[error("the archive already holds plugin state for this session")]
    PluginArchiveExists,
    #[error("imported records differ from the log; the import was rolled back")]
    VerificationFailed,
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// A log copied into the store whose rows await the next durable commit.
struct Staged {
    session_id: String,
    log: PathBuf,
    bytes: u64,
    records: u64,
    /// Set when this run copied the log, which then awaits being shown.
    fingerprint: Option<String>,
    archive: PathBuf,
    archived_log: PathBuf,
    already_archived: bool,
    plugin_dirs: Option<(PathBuf, PathBuf)>,
    lock: LegacyLock,
}

#[derive(Deserialize)]
struct LegacyHeader {
    t: String,
    v: u32,
    id: String,
    model: serde_json::Value,
    cwd: String,
    created_at: u64,
    #[serde(default)]
    parent: Option<LegacyParent>,
    #[serde(default)]
    features: BTreeSet<String>,
}

#[derive(Deserialize)]
struct LegacyParent {
    session: String,
}

#[derive(Deserialize)]
struct Tagged<'a> {
    #[serde(borrow)]
    t: Cow<'a, str>,
}

/// The complete, non-empty lines of a log without their newline. A torn last
/// line, one a crash cut before its newline, is not part of the log.
struct LogLines {
    reader: BufReader<File>,
    line: u64,
}

impl LogLines {
    fn open(path: &Path) -> io::Result<Self> {
        Ok(Self {
            reader: BufReader::with_capacity(READ_BUFFER_BYTES, File::open(path)?),
            line: 0,
        })
    }
}

impl Iterator for LogLines {
    type Item = Result<String, ImportError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let mut bytes = Vec::new();
            if let Err(error) = self.reader.read_until(b'\n', &mut bytes) {
                return Some(Err(error.into()));
            }
            if bytes.pop() != Some(b'\n') {
                return None;
            }
            self.line += 1;
            if !bytes.is_empty() {
                let line = self.line;
                return Some(String::from_utf8(bytes).map_err(|_| ImportError::NotUtf8(line)));
            }
        }
    }
}

/// The legacy `<id>.lock`, held through the import of one log so an older
/// makima can neither claim the session nor publish to its log meanwhile.
/// Dropping it releases the lock, and removes the file when the import
/// created it, so an import that fails leaves no lock file behind.
struct LegacyLock {
    file: Option<File>,
    created: Option<PathBuf>,
}

impl Drop for LegacyLock {
    fn drop(&mut self) {
        // Closed first: Windows refuses to delete a file still open.
        drop(self.file.take());
        if let Some(path) = &self.created
            && let Err(error) = fs::remove_file(path)
            && error.kind() != ErrorKind::NotFound
        {
            warn!(path = %path.display(), %error, "legacy session lock file remains");
        }
    }
}

/// `None` while another makima holds the lock or keeps its lease fresh: a
/// pid record with a recent mtime, exactly what older binaries honor.
fn claim_legacy_lock(path: &Path, now: SystemTime) -> io::Result<Option<LegacyLock>> {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    let (file, created) = match options.clone().create_new(true).open(path) {
        Ok(file) => (file, Some(path.to_path_buf())),
        Err(error) if error.kind() == ErrorKind::AlreadyExists => (options.open(path)?, None),
        Err(error) => return Err(error),
    };
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(None),
        Err(TryLockError::Error(error)) => return Err(error),
    }
    let mut record = String::new();
    (&file).read_to_string(&mut record)?;
    let held = record.trim().parse::<u32>().is_ok()
        && file
            .metadata()?
            .modified()
            .is_ok_and(|mtime| is_fresh(mtime, now));
    let lock = LegacyLock {
        file: Some(file),
        created,
    };
    Ok((!held).then_some(lock))
}

/// Only after the lock is released: Windows refuses to delete a file this
/// process still holds open.
fn remove_legacy_lock_files(sessions: &Path, session_id: &str) {
    for suffix in [LOCK_SUFFIX, OWNER_SUFFIX] {
        let path = sessions.join(format!("{session_id}{suffix}"));
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => warn!(path = %path.display(), %error, "legacy session lock file remains"),
        }
    }
}

/// Older makimas left `<id>.lock` files behind for sessions whose log is long
/// gone. Each one that no running makima holds is removed; a log still waiting
/// for import keeps its lock.
fn remove_orphan_legacy_locks(sessions: &Path, now: SystemTime) -> io::Result<()> {
    let entries = match fs::read_dir(sessions) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let mut orphans = BTreeSet::new();
    for entry in entries {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else { continue };
        let id = name
            .strip_suffix(OWNER_SUFFIX)
            .or_else(|| name.strip_suffix(LOCK_SUFFIX));
        if let Some(id) = id
            && !exists(&sessions.join(format!("{id}.{LOG_EXTENSION}")))?
        {
            orphans.insert(id.to_owned());
        }
    }
    for id in orphans {
        let lock = sessions.join(format!("{id}{LOCK_SUFFIX}"));
        if exists(&lock)? && claim_legacy_lock(&lock, now)?.is_none() {
            continue;
        }
        remove_legacy_lock_files(sessions, &id);
    }
    Ok(())
}

/// The import lock, or `None` when another makima holds it and nothing is
/// left to import: then there is nothing to wait for, and nothing to say.
fn acquire_import_lock(
    path: &Path,
    pending: impl Fn() -> io::Result<bool>,
    report: &mut dyn FnMut(ImportEvent),
) -> Result<Option<Lock>, StoreError> {
    let mut wait = Duration::ZERO;
    loop {
        match Lock::acquire_within(path, wait, IMPORT_LOCK_POLL) {
            Ok(lock) => return Ok(Some(lock)),
            Err(LockError::Held { .. }) if wait.is_zero() => {
                if !pending()? {
                    return Ok(None);
                }
                report(ImportEvent::Waiting);
                wait = IMPORT_LOCK_POLL;
            }
            Err(LockError::Held { .. }) => {}
            Err(error) => return Err(StoreError::Io(error.to_string())),
        }
    }
}

fn legacy_logs(sessions: &Path) -> io::Result<Vec<(String, PathBuf)>> {
    let entries = match fs::read_dir(sessions) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut logs = Vec::new();
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if !entry.file_type()?.is_file() || path.extension() != Some(OsStr::new(LOG_EXTENSION)) {
            continue;
        }
        if let Some(id) = path.file_stem().and_then(OsStr::to_str) {
            logs.push((id.to_owned(), path));
        }
    }
    logs.sort();
    Ok(logs)
}

fn read_header(log: &Path, session_id: &str) -> Result<NewSession, ImportError> {
    let first = LogLines::open(log)?.next().ok_or(ImportError::Empty)??;
    let header: LegacyHeader = serde_json::from_str(&first).map_err(ImportError::Header)?;
    if header.t != HEADER_TAG {
        return Err(ImportError::NotHeader);
    }
    if !(LEGACY_LOG_FORMAT_VERSION..=LOG_FORMAT_VERSION).contains(&header.v) {
        return Err(ImportError::Version(header.v));
    }
    if !header.features.is_empty() {
        return Err(ImportError::Features(header.features));
    }
    if header.id != session_id {
        return Err(ImportError::IdMismatch(header.id));
    }
    Ok(NewSession {
        id: header.id,
        cwd: CwdKey::new(&header.cwd),
        parent_id: header.parent.map(|parent| parent.session),
        model: header.model.to_string(),
        log_version: header.v,
        created_at: header.created_at,
    })
}

/// The `t` tag, or empty for a line that is not a tagged record: such a line
/// is kept verbatim and fails when the session is opened, as it did before.
fn kind_of(line: &str) -> String {
    serde_json::from_str::<Tagged>(line)
        .map(|tagged| tagged.t.into_owned())
        .unwrap_or_default()
}

/// The records stored and the fingerprint of the lines they came from.
fn insert_log(
    store: &SqliteStore,
    session_id: &str,
    log: &Path,
) -> Result<(u64, String), ImportError> {
    let mut fold = SummaryFold::default();
    let mut chunk = Vec::new();
    let mut chunk_bytes = 0;
    let mut next_ord = 0;
    let mut flush = |chunk: &mut Vec<RecordIn>, next_ord: &mut u64| {
        store.import_chunk(session_id, *next_ord, chunk, &mut fold)?;
        *next_ord += chunk.len() as u64;
        chunk.clear();
        Ok::<_, StoreError>(())
    };
    let mut fingerprint = Fingerprint::default();
    for line in LogLines::open(log)? {
        let line = line?;
        fingerprint.push(&line);
        if !chunk.is_empty() && chunk_bytes + line.len() > WRITE_CHUNK_BYTES {
            flush(&mut chunk, &mut next_ord)?;
            chunk_bytes = 0;
        }
        chunk_bytes += line.len();
        chunk.push(RecordIn {
            kind: kind_of(&line),
            payload: line,
        });
    }
    if !chunk.is_empty() {
        flush(&mut chunk, &mut next_ord)?;
    }
    store.import_finish(session_id, &fold, next_ord)?;
    Ok((next_ord, fingerprint.finish()))
}

/// A hash of the lines an import stored, so a log met again later counts as
/// imported only while an older makima has not appended to it since.
#[derive(Default)]
struct Fingerprint(Sha256);

impl Fingerprint {
    fn push(&mut self, line: &str) {
        self.0.update(line.as_bytes());
        self.0.update(b"\n");
    }

    fn finish(self) -> String {
        format!("{:x}", self.0.finalize())
    }

    fn of(log: &Path) -> Result<String, ImportError> {
        let mut fingerprint = Self::default();
        for line in LogLines::open(log)? {
            fingerprint.push(&line?);
        }
        Ok(fingerprint.finish())
    }
}

enum Overlap {
    Same,
    /// The stored journal holds the whole log and more: the session was
    /// imported, then resumed before its log moved to the archive.
    LogIsPrefix,
    Differs,
}

/// Pages through the stored journal, read by `page`, and the log side by
/// side.
fn compare_journal(
    mut page: impl FnMut(Option<u64>) -> Result<RecordPage, StoreError>,
    log: &Path,
) -> Result<Overlap, ImportError> {
    let mut lines = LogLines::open(log)?;
    let mut after = None;
    loop {
        let page = page(after)?;
        for record in page.records {
            match lines.next().transpose()? {
                None => return Ok(Overlap::LogIsPrefix),
                Some(line) if line != record.payload => return Ok(Overlap::Differs),
                Some(_) => {}
            }
        }
        match page.next_after {
            Some(next) => after = Some(next),
            None if lines.next().transpose()?.is_none() => return Ok(Overlap::Same),
            None => return Ok(Overlap::Differs),
        }
    }
}

/// Inserts the log under a hidden row, then verifies it while the row is
/// still hidden, so no other makima can claim it and append meanwhile; any
/// failure on the way drops the rows again.
fn copy_log(
    store: &SqliteStore,
    session: &NewSession,
    log: &Path,
) -> Result<(u64, String), ImportError> {
    store.import_begin(session)?;
    let copied = insert_log(store, &session.id, log).and_then(|copied| {
        let page = |after| store.import_records(&session.id, after, LOAD_PAGE_BYTES);
        if matches!(compare_journal(page, log)?, Overlap::Same) {
            Ok(copied)
        } else {
            Err(ImportError::VerificationFailed)
        }
    });
    if copied.is_err()
        && let Err(error) = store.import_abort(&session.id)
    {
        warn!(session_id = session.id, %error, "rolling back a failed import failed; the next start clears it");
    }
    copied
}

fn next_block(file: &mut File, block: &mut Vec<u8>) -> io::Result<()> {
    block.clear();
    file.by_ref().take(COMPARE_BLOCK_BYTES).read_to_end(block)?;
    Ok(())
}

fn same_bytes(left: &Path, right: &Path) -> io::Result<bool> {
    if fs::metadata(left)?.len() != fs::metadata(right)?.len() {
        return Ok(false);
    }
    let (mut left, mut right) = (File::open(left)?, File::open(right)?);
    let (mut left_block, mut right_block) = (Vec::new(), Vec::new());
    loop {
        next_block(&mut left, &mut left_block)?;
        next_block(&mut right, &mut right_block)?;
        if left_block != right_block {
            return Ok(false);
        }
        if left_block.is_empty() {
            return Ok(true);
        }
    }
}

fn exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// `true` when an earlier run already left this exact log in the archive.
fn already_archived(log: &Path, archived: &Path) -> Result<bool, ImportError> {
    if !exists(archived)? {
        return Ok(false);
    }
    if same_bytes(log, archived)? {
        Ok(true)
    } else {
        Err(ImportError::ArchiveDiffers)
    }
}

fn read_plugin_state(dir: &Path) -> io::Result<Vec<PluginEntry>> {
    let mut entries = Vec::new();
    for plugin in fs::read_dir(dir)? {
        let plugin = plugin?;
        let Ok(name) = plugin.file_name().into_string() else {
            continue;
        };
        if !plugin.file_type()?.is_dir() {
            continue;
        }
        for record in fs::read_dir(plugin.path())? {
            let record = record?;
            let path = record.path();
            if !record.file_type()?.is_file()
                || path.extension() != Some(OsStr::new(PLUGIN_RECORD_EXTENSION))
            {
                continue;
            }
            if let Some(key) = path.file_stem().and_then(OsStr::to_str) {
                entries.push(PluginEntry {
                    plugin: name.clone(),
                    key: key.to_owned(),
                    value: fs::read_to_string(&path)?,
                });
            }
        }
    }
    Ok(entries)
}

fn sync_best_effort(dir: &Path) {
    if let Err(error) = sync_directory(dir) {
        warn!(dir = %dir.display(), %error, "directory sync after import move failed");
    }
}

/// Archive moves are synced once, after the whole import: the session is
/// durable in the store before its log moves, and a move a crash undoes only
/// leaves the log for the next start, which finds it stored and archives it.
fn sync_archive_moves(sessions: &Path, archives: &[PathBuf]) {
    archive_sync_dirs(sessions, archives)
        .iter()
        .for_each(|dir| sync_best_effort(dir));
}

/// The dirs an import's archive moves changed: none when nothing moved, so
/// a state dir that never had `sessions/` is left alone.
fn archive_sync_dirs(sessions: &Path, archives: &[PathBuf]) -> Vec<PathBuf> {
    if archives.is_empty() {
        return Vec::new();
    }
    archives
        .iter()
        .cloned()
        .chain([sessions.join(ARCHIVE_DIR), sessions.to_path_buf()])
        .collect()
}

/// Copies the log into the store without making it durable yet, keeping the
/// legacy lock until [`archive_session`] moves the log away.
fn stage_session(
    store: &SqliteStore,
    sessions: &Path,
    session_id: &str,
    log: &Path,
) -> Result<Option<Staged>, ImportError> {
    if session_id.parse::<MakimaId>().is_err() {
        return Err(ImportError::NotSessionId);
    }
    let lock_path = sessions.join(format!("{session_id}{LOCK_SUFFIX}"));
    let Some(lock) = claim_legacy_lock(&lock_path, store.now())? else {
        return Ok(None);
    };
    let session = read_header(log, session_id)?;
    let archive = sessions.join(ARCHIVE_DIR).join(session_id);
    let archived_log = archive.join(format!("v{}.{LOG_EXTENSION}", session.log_version));
    let already_archived = already_archived(log, &archived_log)?;
    let plugin_dir = sessions.join(PLUGIN_STATE_DIR).join(session_id);
    let archived_plugin_dir = archive.join(PLUGIN_STATE_DIR);
    let has_plugin_state = exists(&plugin_dir)?;
    if has_plugin_state && exists(&archived_plugin_dir)? {
        return Err(ImportError::PluginArchiveExists);
    }

    // A stored journal that no longer holds the log (it was upgraded to v4
    // since) still owns it while the log is byte for byte what was imported.
    // A log an older makima appended to since is never archived silently.
    // The log of a session the user deleted is archived as it is.
    let deleted = store.deleted(session_id)?;
    let page = |after| store.records(session_id, after, LOAD_PAGE_BYTES);
    let (records, fingerprint) = match store.journal_head(session_id)? {
        _ if deleted => (0, None),
        Some(head) => match compare_journal(page, log)? {
            Overlap::Same | Overlap::LogIsPrefix => (head.next_ord, None),
            Overlap::Differs
                if store.imported_fingerprint(session_id)? == Some(Fingerprint::of(log)?) =>
            {
                (head.next_ord, None)
            }
            Overlap::Differs => return Err(ImportError::StoredJournalDiffers),
        },
        None => {
            let (records, fingerprint) = copy_log(store, &session, log)?;
            (records, Some(fingerprint))
        }
    };
    if has_plugin_state && !deleted {
        store.import_plugin_state(session_id, &read_plugin_state(&plugin_dir)?)?;
    }
    Ok(Some(Staged {
        session_id: session_id.to_owned(),
        log: log.to_path_buf(),
        bytes: fs::metadata(log)?.len(),
        records,
        fingerprint,
        archive,
        archived_log,
        already_archived,
        plugin_dirs: has_plugin_state.then_some((plugin_dir, archived_plugin_dir)),
        lock,
    }))
}

/// Moves a staged log and its plugin state into the archive. Only after the
/// store made the staged rows durable.
fn archive_session(sessions: &Path, staged: Staged) -> Result<(), ImportError> {
    fs::create_dir_all(&staged.archive)?;
    if let Some((plugin_dir, archived_plugin_dir)) = &staged.plugin_dirs {
        retry_rename(plugin_dir, archived_plugin_dir)?;
    }
    if staged.already_archived {
        fs::remove_file(&staged.log)?;
    } else {
        retry_rename(&staged.log, &staged.archived_log)?;
    }
    drop(staged.lock);
    remove_legacy_lock_files(sessions, &staged.session_id);
    Ok(())
}

/// Logs staged since the last durable commit.
#[derive(Default)]
struct Batch {
    staged: Vec<Staged>,
    bytes: u64,
}

impl Batch {
    fn is_full(&self) -> bool {
        self.staged.len() >= BATCH_SESSIONS || self.bytes >= BATCH_BYTES
    }

    /// One durable commit for the whole batch, then the moves it allows. If
    /// that commit fails no log moves: the next start finds each one stored
    /// and archives it then.
    fn archive(
        &mut self,
        store: &SqliteStore,
        sessions: &Path,
        summary: &mut ImportSummary,
        archives: &mut Vec<PathBuf>,
    ) {
        self.bytes = 0;
        let staged = mem::take(&mut self.staged);
        let logs: Vec<ImportedLog<'_>> = staged
            .iter()
            .map(|staged| ImportedLog {
                session_id: &staged.session_id,
                fingerprint: staged.fingerprint.as_deref(),
            })
            .collect();
        if !logs.is_empty()
            && let Err(error) = store.import_commit(&logs)
        {
            let error = ImportError::from(error);
            for staged in staged {
                summary.fail(staged.session_id, &error);
            }
            return;
        }
        for staged in staged {
            let (session_id, bytes, records) =
                (staged.session_id.clone(), staged.bytes, staged.records);
            let archive = staged.archive.clone();
            match archive_session(sessions, staged) {
                Ok(()) => {
                    info!(
                        session_id,
                        bytes,
                        records,
                        outcome = "imported",
                        "legacy session import"
                    );
                    archives.push(archive);
                    summary.imported += 1;
                }
                Err(error) => summary.fail(session_id, &error),
            }
        }
    }
}

impl ImportSummary {
    fn fail(&mut self, session_id: String, error: &ImportError) {
        warn!(session_id, outcome = "failed", %error, "legacy session import");
        self.failed.push(ImportFailure {
            session_id,
            error: error.to_string(),
        });
    }
}

/// The scan cache and cwd index only describe JSONL logs, so they go once
/// no log is left to describe.
fn archive_legacy_indexes(sessions: &Path) -> io::Result<()> {
    if !legacy_logs(sessions)?.is_empty() {
        return Ok(());
    }
    let target = sessions.join(ARCHIVE_DIR).join(ARCHIVE_STATE_DIR);
    for name in LEGACY_INDEX_FILES {
        let source = sessions.join(name);
        if exists(&source)? {
            fs::create_dir_all(&target)?;
            retry_rename(&source, &target.join(name))?;
        }
    }
    Ok(())
}

/// Imports every legacy log and then the legacy state files under `dir`,
/// holding the import lock throughout so concurrent makimas import each once. Per-session problems end
/// up in the summary; only failing to start at all is an error.
pub fn import_legacy(
    store: &SqliteStore,
    dir: &StateDir,
    report: &mut dyn FnMut(ImportEvent),
) -> Result<ImportSummary, StoreError> {
    let sessions = dir.path().join(SESSIONS_DIR);
    let pending = || Ok(!legacy_logs(&sessions)?.is_empty() || pending_state_files(dir));
    let Some(_import) = acquire_import_lock(&dir.path().join(IMPORT_LOCK_FILE), pending, report)?
    else {
        return Ok(ImportSummary::default());
    };
    let logs = legacy_logs(&sessions)?;
    let _bulk = (!logs.is_empty())
        .then(|| store.bulk_import())
        .transpose()?;
    let total = logs.len();
    let mut summary = ImportSummary::default();
    let mut archives = Vec::new();
    let mut batch = Batch::default();
    if total > 0 {
        report(ImportEvent::Started { total });
    }
    for (index, (session_id, log)) in logs.into_iter().enumerate() {
        report(ImportEvent::Progress {
            index: index + 1,
            total,
            session_id: session_id.clone(),
        });
        match stage_session(store, &sessions, &session_id, &log) {
            Ok(Some(staged)) => {
                batch.bytes += staged.bytes;
                batch.staged.push(staged);
                if batch.is_full() {
                    batch.archive(store, &sessions, &mut summary, &mut archives);
                }
            }
            Ok(None) => {
                info!(session_id, outcome = "skipped", "legacy session import");
                summary.skipped.push(session_id);
            }
            Err(error) => summary.fail(session_id, &error),
        }
    }
    batch.archive(store, &sessions, &mut summary, &mut archives);
    sync_archive_moves(&sessions, &archives);
    if let Err(error) = archive_legacy_indexes(&sessions) {
        warn!(%error, "legacy session indexes remain");
    }
    if let Err(error) = remove_orphan_legacy_locks(&sessions, store.now()) {
        warn!(%error, "orphaned legacy session locks remain");
    }
    summary.state = import_state_files(store, dir);
    Ok(summary)
}

#[cfg(test)]
mod tests;
