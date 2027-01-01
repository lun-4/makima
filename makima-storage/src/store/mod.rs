//! Every persistent session and machine-state operation goes through
//! [`Store`]. [`SqliteStore`] is the local implementation on `makima.db`; a
//! remote implementation serializes each call as one request, which is why
//! every argument and result is a serde value.
//!
//! Every method may block on disk or network. Call it from a blocking thread
//! (`smol::unblock` or a dedicated thread), never from an async executor or
//! the UI loop.

pub mod clock;
#[cfg(any(test, feature = "test-support"))]
pub mod contract;
#[cfg(any(test, feature = "test-support"))]
pub mod fault;
pub mod import;
pub mod import_state;
mod methods;
pub mod netfs;
mod registry;
pub mod settings;
pub mod sqlite;
pub mod summary;

use std::path::Path;

use event_listener::EventListener;
use serde::{Deserialize, Serialize};

use crate::paths::canonicalize_clean;
pub use crate::session_lock::LockBeat;
pub use crate::sessions::SessionSummary;
pub(crate) use registry::key as root_key;
#[cfg(any(test, feature = "test-support"))]
pub use registry::uninstall;
pub use registry::{install, local};
pub use sqlite::SqliteStore;

pub const LOAD_PAGE_BYTES: usize = 4 << 20;
/// A journal is rewritten at most once (to v4), so a second restart of a
/// load means something keeps changing it.
const LOAD_ATTEMPTS: usize = 3;
const MIB: u64 = 1 << 20;
/// Payload bytes one journal write call carries at most, so a remote request
/// stays far below its message cap even when JSON escaping doubles it.
pub const WRITE_BATCH_BYTES: usize = 8 << 20;
/// Bytes the records of one write may have in any store, as the JSON of the
/// `RecordIn`s: a message to a storage server escapes their payloads once more.
/// The local store could hold far more, but a session saved there is also read
/// through a server, and one record has to fit in its reply.
pub const MAX_RECORD_BYTES: usize = 63 << 20;

/// Identity of one claimed session lease. Appends and plugin state writes
/// carry it, and the store refuses them once another owner holds the session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseToken {
    pub session_id: String,
    pub token: String,
    pub pid: u32,
}

/// A working directory as given and canonicalized by the caller, so a VM path
/// and a host path for the same project match like `paths::dirs_equal`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CwdKey {
    pub cwd: String,
    pub canonical: String,
}

impl CwdKey {
    pub fn new(cwd: &str) -> Self {
        Self {
            cwd: cwd.to_owned(),
            canonical: canonicalize_clean(Path::new(cwd))
                .to_string_lossy()
                .into_owned(),
        }
    }
}

/// One journal line: `payload` is the exact JSON without the newline, `kind`
/// its `t` tag, kept only for SQL inspection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordIn {
    pub kind: String,
    pub payload: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRecord {
    pub ord: u64,
    pub payload: String,
}

/// `next_after` is the cursor for the next page, `None` once the journal ends.
/// `log_version` is the journal's when the page was read: a page of another
/// version than the one before means the journal was rewritten in between.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordPage {
    pub records: Vec<StoredRecord>,
    pub next_after: Option<u64>,
    pub log_version: u32,
}

/// The journal head after a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendAck {
    pub next_ord: u64,
    pub next_seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalHead {
    pub next_ord: u64,
    pub next_seq: u64,
    pub log_version: u32,
}

/// The header fields a session is listed by. `model` is the header's JSON
/// `ModelId`; `log_version` its `v`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewSession {
    pub id: String,
    pub cwd: CwdKey,
    pub parent_id: Option<String>,
    pub model: String,
    pub log_version: u32,
    pub created_at: u64,
}

/// `own_tokens` are leases the caller holds: a session held by one of them is
/// not reported as open elsewhere.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListFilter {
    pub cwd: Option<CwdKey>,
    pub own_tokens: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreStatus {
    Connected,
    Disconnected { since_ms: u64 },
}

/// A settings entry; `value` is JSON, and `None` stands for an absent key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Setting {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FolderDecision {
    Trusted,
    Rejected,
}

/// `files` are the gated file kinds a trusted folder's answer covers; a
/// rejected folder covers none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrustedFolder {
    pub path: String,
    pub decision: FolderDecision,
    pub files: Vec<String>,
}

/// A prompt the user sent. `sent_at_ms` is `None` for one out of the history
/// file of an older makima, which kept no times.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub id: u64,
    pub text: String,
    pub sent_at_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
pub enum StoreError {
    #[error("makima.db: {0}")]
    Sqlite(String),
    #[error("makima.db is busy: another makima kept it locked")]
    Busy,
    #[error("storage: {0}")]
    Io(String),
    #[error(
        "makima.db was upgraded by a newer makima (schema {found}, this build supports {supported}); update makima"
    )]
    SchemaTooNew { found: u32, supported: u32 },
    #[error("the file has schema {found} of an older makima, which this build no longer reads")]
    SchemaRetired { found: u32 },
    #[error(
        "{path} has to be upgraded, which needs about {} MiB of free disk space, and {} MiB are free; nothing was changed. Free some space and start makima again",
        needed.div_ceil(MIB),
        free / MIB
    )]
    NoSpace {
        path: String,
        needed: u64,
        free: u64,
    },
    #[error("session {session_id} lease is held by another makima")]
    LeaseLost { session_id: String },
    #[error("{}", crate::session_lock::OPEN_ELSEWHERE_MSG)]
    OpenElsewhere,
    #[error("session {session_id} journal conflicts at record {ord}")]
    AppendConflict { session_id: String, ord: u64 },
    #[error("session {0} not found")]
    NotFound(String),
    #[error("{0:?} is not a makima session id")]
    InvalidSessionId(String),
    #[error("storage disconnected")]
    Disconnected,
    #[error("storage call timed out; its outcome is unknown")]
    Timeout,
    #[error("storage protocol: {0}")]
    Protocol(String),
    /// Retrying cannot help: the same message is always too large.
    #[error("a {bytes} byte storage message exceeds the {limit} byte limit")]
    TooLarge { bytes: usize, limit: usize },
    #[error(
        "state dir {path} is on a shared mount ({fstype}); run `makima storage serve` on the host so this makima connects to it, or keep the state dir on a local disk"
    )]
    NetworkFilesystem { path: String, fstype: String },
}

impl StoreError {
    /// Whether the same call may go through later: the store could not be
    /// reached, did not answer or stayed locked.
    pub fn is_passing(&self) -> bool {
        matches!(self, Self::Disconnected | Self::Timeout | Self::Busy)
    }
}

impl From<std::io::Error> for StoreError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error.to_string())
    }
}

pub trait Store: Send + Sync {
    /// Creates the session from the `staged` records [`Self::publish_stage`]
    /// staged for it, followed by `records`, in one step. Fewer staged records
    /// are a conflict, and any others, which an owner that never published
    /// left behind, are dropped. Publishing an existing session with identical
    /// records is a no-op.
    fn publish_session(
        &self,
        lease: &LeaseToken,
        head: NewSession,
        staged: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError>;
    /// Stages `records` of a session not yet published at `base_ord`,
    /// dropping whatever was staged from there on, so a session too large
    /// for one call is published whole or not at all.
    fn publish_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError>;
    /// Appends `records` at `base_ord`. A retry of a batch that already
    /// committed acks without writing, even after the lease moved on.
    fn append(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<AppendAck, StoreError>;
    /// The most one journal write should carry, counted as
    /// [`MAX_RECORD_BYTES`] is. It is the same for every store, so whatever
    /// one saves another can read.
    fn max_write_bytes(&self) -> usize {
        MAX_RECORD_BYTES
    }
    /// Stages `records` of a v4 rewrite of a v2 or v3 journal at `base_ord`,
    /// dropping whatever was staged from there on. Against a journal that
    /// already holds these records as v4 it acks without writing.
    fn rewrite_legacy_stage(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        base_ord: u64,
        records: Vec<RecordIn>,
    ) -> Result<(), StoreError>;
    /// Replaces the journal with the `staged_count` staged records: the one
    /// write that is not an append. Refused unless the journal still has the
    /// expected version and length and exactly that many records are staged.
    /// A v4 journal of that length acks, since every stage of it matched.
    fn rewrite_legacy_commit(
        &self,
        lease: &LeaseToken,
        session_id: &str,
        expected_log_version: u32,
        expected_next_ord: u64,
        staged_count: u64,
    ) -> Result<AppendAck, StoreError>;
    fn journal_head(&self, session_id: &str) -> Result<Option<JournalHead>, StoreError>;
    /// Always returns at least one record while any remain past `after_ord`.
    fn records(
        &self,
        session_id: &str,
        after_ord: Option<u64>,
        limit_bytes: usize,
    ) -> Result<RecordPage, StoreError>;
    /// Newest first.
    fn list(&self, filter: &ListFilter) -> Result<Vec<SessionSummary>, StoreError>;
    fn latest(&self, cwd: &CwdKey) -> Result<Option<String>, StoreError>;
    /// The schema the database has now. It passes what this build knows once
    /// a newer makima opened the file.
    fn schema_version(&self) -> Result<u32, StoreError>;
    /// Refused while a fresh lease other than `own` holds the session.
    fn delete_session(&self, session_id: &str, own: Option<&LeaseToken>) -> Result<(), StoreError>;

    /// `None` while a fresh lease of another owner holds the session. With
    /// `previous`, a won lease keeps its token. Taking an unpublished session
    /// over from another owner drops that owner's plugin state.
    fn claim(
        &self,
        session_id: &str,
        pid: u32,
        previous: Option<&LeaseToken>,
    ) -> Result<Option<LeaseToken>, StoreError>;
    fn heartbeat(&self, lease: &LeaseToken) -> Result<LockBeat, StoreError>;
    fn release(&self, lease: &LeaseToken) -> Result<(), StoreError>;
    fn open_elsewhere(
        &self,
        session_id: &str,
        own: Option<&LeaseToken>,
    ) -> Result<bool, StoreError>;

    /// One snapshot of `keys`, in order.
    fn settings(&self, keys: &[String]) -> Result<Vec<Setting>, StoreError>;
    /// Applies `writes` only while every `expected` entry still holds,
    /// answering whether it did.
    fn put_settings(&self, expected: &[Setting], writes: &[Setting]) -> Result<bool, StoreError>;
    /// Moves `model` to the front and keeps the newest `max`, newest first.
    fn push_recent_model(&self, model: &str, max: usize) -> Result<Vec<String>, StoreError>;
    fn recent_models(&self, limit: usize) -> Result<Vec<String>, StoreError>;
    /// Skips an entry equal to the newest one and keeps the newest `cap`.
    /// Answers the entry's id, which is the newest one's when it was skipped.
    fn push_input_history(&self, entry: &str, cap: usize) -> Result<u64, StoreError>;
    /// The newest `limit` entries, oldest first.
    fn input_history(&self, limit: usize) -> Result<Vec<HistoryEntry>, StoreError>;
    /// Whether an entry had `id`. No later entry gets the id again.
    fn remove_input_history(&self, id: u64) -> Result<bool, StoreError>;
    /// Sorted by path.
    fn trusted_folders(&self) -> Result<Vec<TrustedFolder>, StoreError>;
    /// Trusts `path` for `files` plus whatever it already covered.
    fn trust_folder(&self, path: &str, files: &[String]) -> Result<bool, StoreError>;
    /// Adds `file` to an already trusted folder; an unknown folder stays so.
    fn cover_trusted_file(&self, path: &str, file: &str) -> Result<bool, StoreError>;
    fn reject_folder(&self, path: &str) -> Result<bool, StoreError>;
    /// Removes every entry naming the first candidate any entry names, with
    /// stored paths normalized so a hand-edited spelling still matches.
    fn forget_folder(&self, candidates: &[String]) -> Result<bool, StoreError>;
    fn plugin_state_get(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<Option<String>, StoreError>;
    fn plugin_state_put(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
        value: &str,
    ) -> Result<(), StoreError>;
    fn plugin_state_delete(
        &self,
        lease: &LeaseToken,
        plugin: &str,
        key: &str,
    ) -> Result<(), StoreError>;

    fn status(&self) -> StoreStatus;
    /// Notified on every `status` or `refusal` change.
    fn subscribe_status(&self) -> EventListener;
    /// While disconnected, why the server turns this makima away (a rotated
    /// token, another protocol version); `None` when it is just unreachable.
    fn refusal(&self) -> Option<String> {
        None
    }

    fn load_all(&self, session_id: &str) -> Result<Vec<StoredRecord>, StoreError> {
        load_pages(|after| self.records(session_id, after, LOAD_PAGE_BYTES))
    }
}

/// Every page from the start, restarting when the journal was rewritten
/// between two pages, so records of two versions are never mixed.
fn load_pages(
    mut page: impl FnMut(Option<u64>) -> Result<RecordPage, StoreError>,
) -> Result<Vec<StoredRecord>, StoreError> {
    'attempt: for _ in 0..LOAD_ATTEMPTS {
        let first = page(None)?;
        let log_version = first.log_version;
        let mut records = first.records;
        let mut after = first.next_after;
        while let Some(next) = after {
            let page = page(Some(next))?;
            if page.log_version != log_version {
                continue 'attempt;
            }
            records.extend(page.records);
            after = page.next_after;
        }
        return Ok(records);
    }
    Err(StoreError::Busy)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;
    use crate::sessions::SessionError;

    const LEGACY_VERSION: u32 = 3;
    const CURRENT_VERSION: u32 = 4;

    fn page(ords: &[u64], next_after: Option<u64>, log_version: u32) -> RecordPage {
        RecordPage {
            records: ords
                .iter()
                .map(|ord| StoredRecord {
                    ord: *ord,
                    payload: format!("v{log_version}:{ord}"),
                })
                .collect(),
            next_after,
            log_version,
        }
    }

    fn scripted(
        pages: Vec<RecordPage>,
    ) -> impl FnMut(Option<u64>) -> Result<RecordPage, StoreError> {
        let mut pages = VecDeque::from(pages);
        move |_| {
            Ok(pages
                .pop_front()
                .expect("load asked for an unscripted page"))
        }
    }

    #[test]
    fn load_restarts_when_the_journal_is_rewritten_between_pages() {
        let pages = vec![
            page(&[0], Some(0), LEGACY_VERSION),
            page(&[1], None, CURRENT_VERSION),
            page(&[0], Some(0), CURRENT_VERSION),
            page(&[1], None, CURRENT_VERSION),
        ];

        let records = load_pages(scripted(pages)).unwrap();

        assert_eq!(records, page(&[0, 1], None, CURRENT_VERSION).records);
    }

    #[test]
    fn load_gives_up_on_a_journal_that_keeps_changing() {
        let pages = (0..LOAD_ATTEMPTS)
            .flat_map(|_| {
                [
                    page(&[0], Some(0), LEGACY_VERSION),
                    page(&[1], None, CURRENT_VERSION),
                ]
            })
            .collect();

        assert_eq!(load_pages(scripted(pages)), Err(StoreError::Busy));
    }

    #[test]
    fn session_error_wraps_store_error() {
        let store = StoreError::Disconnected;
        let session = SessionError::from(store.clone());
        assert!(matches!(&session, SessionError::Store(inner) if *inner == store));
        assert_eq!(session.to_string(), store.to_string());
    }
}
