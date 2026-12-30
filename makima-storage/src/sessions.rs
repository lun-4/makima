//! Session persistence as an append-only journal of JSON records.
//!
//! Each session is a run of records in the store, one JSON record each, the
//! same lines a JSONL log holds. Complete records, including replaced
//! contexts, remain in the journal.

#[cfg(any(test, feature = "test-support"))]
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::{self, ErrorKind, Write};
use std::mem;
use std::ops::Index;
use std::path::{Path, PathBuf};
use std::slice;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tracing::warn;

use crate::calls::{self, CallOp, SavedCalls};
use crate::plans::{PLAN_STATE_KEY, PLAN_STATE_VERSION, PlanEntry, PlanSlot};
use crate::session_state::{
    ParentLink, SessionStateView, StateChange, StateFoldError, StoredAgentConfig,
    StoredAgentLifecycle, StoredAgentRecord, StoredDeliveryOp, StoredModeSnapshot, StoredOptions,
    StoredStateRecord, StoredTurnResult,
};
use crate::store::{
    AppendAck, CwdKey, JournalHead, LeaseToken, ListFilter, NewSession, RecordIn, Store,
    StoreError, WRITE_BATCH_BYTES, settings,
};
use imbl::{OrdMap, Vector};
use makima_domain::conversation::ConversationState;
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_domain::title::normalize_title;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use makima_domain::{ModelId, Post, StoredThinking, StoredTokenUsage};

use crate::{StateDir, StorageError, client_sessions, now_epoch, session_lock};

pub(crate) const LOG_FORMAT_VERSION: u32 = 4;
/// The oldest log format this build reads.
pub(crate) const LEGACY_LOG_FORMAT_VERSION: u32 = 2;
/// Names models by `provider/model-id` text; see [`legacy_models`].
const SPEC_LOG_FORMAT_VERSION: u32 = 3;
const READABLE_LOG_FORMAT_VERSIONS: [u32; 3] = [
    LEGACY_LOG_FORMAT_VERSION,
    SPEC_LOG_FORMAT_VERSION,
    LOG_FORMAT_VERSION,
];
const LEGACY_CHILD_UNRESTORABLE: &str = "legacy child has no stored spawn specification";
const LEGACY_PLAN_SLOT: &str = "makima.plan";
const HEADER_ONLY: &str = "the history of this session was not loaded";
pub const SESSIONS_DIR: &str = "sessions";
pub const DEFAULT_TITLE: &str = "New session";
/// How a store journal is named where a log path used to be.
const DB_SESSION_PREFIX: &str = "makima.db session ";
const RECORD_TAG_PREFIX: &str = "{\"t\":\"";
/// Original logs retained by the one-time import into the store.
pub const ARCHIVE_DIR: &str = "archive";
/// Full tool output saved instead of being cut, as `offload/<id>/`. It goes
/// with the session, so references to it in the history stay valid.
pub const OFFLOAD_DIR: &str = "offload";

/// Hands out the token that tags one append-only run of a message list.
/// Process wide, so two runs never pick the same number.
static EPOCH: AtomicU64 = AtomicU64::new(1);

pub fn next_epoch() -> u64 {
    EPOCH.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("incompatible session version {found} (expected {expected})")]
    VersionMismatch { found: u32, expected: u32 },
    #[error("session requires unsupported features: {features:?}")]
    UnsupportedFeatures { features: BTreeSet<String> },
    #[error(transparent)]
    InvalidState(#[from] StateFoldError),
    #[error("session root ID mismatch: stored {stored_id}, got {given_id}")]
    RootIdMismatch {
        stored_id: AgentId,
        given_id: AgentId,
    },
    #[error("session ID mismatch: log owns {log_id}, got {given_id}")]
    IdMismatch {
        log_id: MakimaId,
        given_id: MakimaId,
    },
    #[error("session log {path} has no valid header")]
    MissingHeader { path: String },
    #[error("session log diverged ({reason}); rewrite required")]
    LogDiverged { reason: &'static str },
    #[error("fork target {target} is not an earlier message of the forked agent")]
    InvalidForkTarget { target: MakimaId },
    #[error("session is open in another terminal; close it there first")]
    OpenElsewhere,
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(
        "session log {path} line {line} holds a record this makima cannot read ({reason}); \
         the session is not loaded so that saving it cannot drop that record"
    )]
    UnreadableRecord {
        path: String,
        line: usize,
        reason: String,
    },
    #[error(
        "session {session_id} still holds queued prompts from its legacy log; \
         they must be recorded as root input before the log is rewritten"
    )]
    LegacyQueueNotAdopted { session_id: MakimaId },
    /// Nothing is published yet, so the next attempt stages everything again.
    #[error("the records staged for new session {session_id} were lost or replaced")]
    PublicationConflict { session_id: MakimaId },
}

impl SessionError {
    /// The error of the store, whichever way it came.
    pub fn store(&self) -> Option<&StoreError> {
        match self {
            Self::Store(error) => Some(error),
            Self::Storage(error) => error.store(),
            _ => None,
        }
    }

    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::Storage(StorageError::NotFound(_)))
            || matches!(self.store(), Some(StoreError::NotFound(_)))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SessionMeta {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub compacted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation: Option<ConversationState>,
    #[serde(default, skip_serializing)]
    pub mode: Option<StoredMode>,
    #[serde(default, skip_serializing)]
    pub session_rules: Vec<StoredRule>,
    #[serde(default)]
    pub context_size: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_draft: Option<String>,
    /// The images of `input_draft`, as the frontend wrote them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub draft_images: Vec<serde_json::Value>,
    /// Drafts of the subagent chats. The main chat's is `input_draft`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub child_drafts: BTreeMap<AgentId, String>,
    /// The images of those drafts, as `draft_images`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub child_draft_images: BTreeMap<AgentId, Vec<serde_json::Value>>,
    #[serde(default, skip_serializing)]
    pub thinking: Option<StoredThinking>,
    #[serde(default, skip_serializing)]
    pub fast: bool,
    #[serde(default, skip_serializing)]
    pub workflow: bool,
    /// `None` when the user never set yolo for this session, which is what
    /// makes `--yolo` a property of the invocation rather than of the log.
    #[serde(default, skip_serializing)]
    pub yolo: Option<bool>,
    #[serde(default, skip_serializing)]
    pub session_options: BTreeMap<String, String>,
}

impl SessionMeta {
    /// `chat` is `None` for the main chat.
    fn set_draft(&mut self, chat: Option<AgentId>, draft: Option<String>) {
        match (chat, draft) {
            (None, draft) => self.input_draft = draft,
            (Some(agent), Some(draft)) => {
                self.child_drafts.insert(agent, draft);
            }
            (Some(agent), None) => {
                self.child_drafts.remove(&agent);
            }
        }
    }

    /// `chat` is `None` for the main chat.
    fn set_draft_images(&mut self, chat: Option<AgentId>, images: Vec<serde_json::Value>) {
        match chat {
            None => self.draft_images = images,
            Some(agent) if images.is_empty() => {
                self.child_draft_images.remove(&agent);
            }
            Some(agent) => {
                self.child_draft_images.insert(agent, images);
            }
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct LegacyPlan {
    #[serde(default, skip_serializing)]
    plan_path: Option<PathBuf>,
    #[serde(default, skip_serializing)]
    plan_written: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LegacyConfig {
    mode: Option<StoredMode>,
    thinking: Option<StoredThinking>,
    fast: bool,
    workflow: bool,
    session_options: BTreeMap<String, String>,
    session_rules: Vec<StoredRule>,
    yolo: Option<bool>,
}

impl LegacyConfig {
    fn from_meta(meta: &SessionMeta) -> Self {
        Self {
            mode: meta.mode.clone(),
            thinking: meta.thinking,
            fast: meta.fast,
            workflow: meta.workflow,
            session_options: meta.session_options.clone(),
            session_rules: meta.session_rules.clone(),
            yolo: meta.yolo,
        }
    }

    fn restore(&self, meta: &mut SessionMeta) {
        meta.mode = self.mode.clone();
        meta.thinking = self.thinking;
        meta.fast = self.fast;
        meta.workflow = self.workflow;
        meta.session_options = self.session_options.clone();
        meta.session_rules = self.session_rules.clone();
        meta.yolo = self.yolo;
    }
}

/// A message a compaction carried over verbatim: the copy's id and the id of
/// the message it copies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetainedMessage {
    pub id: MakimaId,
    pub origin: MakimaId,
}

/// Messages plus the token of the run they belong to. Comparing tokens tells
/// an append from a rewrite, with no need to diff the lists.
#[derive(Debug, Clone)]
pub struct HistorySnapshot<M> {
    pub epoch: u64,
    pub compacted: bool,
    pub conversation: Option<ConversationState>,
    pub messages: Arc<Vec<M>>,
    pub ids: Arc<Vec<MakimaId>>,
    pub covered: Option<MakimaId>,
    /// The messages the compaction that started this epoch carried over.
    pub retained: Arc<Vec<RetainedMessage>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryIdentity {
    epoch: u64,
    len: usize,
}

impl<M: DeserializeOwned> HistorySnapshot<M> {
    /// What a rewind leaves of {agent}'s history. Its fork is the last of
    /// {events}.
    pub fn forked(
        events: &ContextEvents,
        agent: AgentId,
        conversation: ConversationState,
    ) -> Result<Self, SessionError> {
        let (ids, messages) = context_messages(events, agent)?;
        Ok(Self {
            epoch: next_epoch(),
            compacted: false,
            conversation: Some(conversation),
            messages: Arc::new(messages),
            ids: Arc::new(ids),
            covered: None,
            retained: Arc::default(),
        })
    }
}

impl<M> HistorySnapshot<M> {
    pub fn new(messages: Vec<M>) -> Self {
        Self {
            epoch: next_epoch(),
            compacted: false,
            conversation: None,
            ids: Arc::new(messages.iter().map(|_| MakimaId::generate()).collect()),
            covered: None,
            retained: Arc::default(),
            messages: Arc::new(messages),
        }
    }
}

impl<M> Default for HistorySnapshot<M> {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

/// Active context projections and retained append-only session events.
#[derive(Debug, Clone)]
pub struct Session<M, U, T> {
    pub id: MakimaId,
    pub title: String,
    title_set: bool,
    pub cwd: String,
    pub model: ModelId,
    messages: Arc<Vec<M>>,
    message_ids: Vec<MakimaId>,
    context_events: ContextEvents,
    history_error: Option<String>,
    pub token_usage: U,
    calls: SavedCalls<T>,
    subagent_messages: HashMap<String, Arc<Vec<M>>>,
    subagent_history_epochs: HashMap<String, u64>,
    posts: Vec<StoredPost>,
    state: Vec<StoredStateRecord>,
    sequence_high_water: Option<u64>,
    agent_revisions: Vec<(u64, StoredAgentRecord)>,
    agents: BTreeMap<AgentId, StoredAgentRecord>,
    legacy_root_unpublished: bool,
    legacy_config: Option<LegacyConfig>,
    /// Prompts a v2 or v3 log queued for the root, which no v4 record holds.
    legacy_queue: Vec<String>,
    parent: Option<ParentLink>,
    features: BTreeSet<String>,
    usage_by_model: HashMap<ModelId, StoredTokenUsage>,
    pub meta: SessionMeta,
    pub created_at: u64,
    pub updated_at: u64,
    /// Bumped by every mutation, so a checkpoint knows if there is anything
    /// to write.
    revision: u64,
    /// Bumped by every mutation except `meta`, so a checkpoint can tell a tool
    /// result, which has to reach disk now, from a keystroke in the draft,
    /// which can wait for the keystrokes behind it.
    content_revision: u64,
    /// Transient producer lineage used to reject stale history projections.
    epoch: u64,
    rewrites: u64,
    checkpoint_required: Arc<AtomicBool>,
    header_only: bool,
    /// Size of the records that were loaded to make this session.
    pub loaded_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSummary {
    pub id: MakimaId,
    pub title: String,
    pub updated_at: u64,
    pub cwd: String,
    pub message_count: usize,
    pub open_elsewhere: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StoredEffect {
    Allow,
    Deny,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StoredMode {
    Build,
    Plan,
    Custom(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRule {
    pub tool: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub effect: StoredEffect,
}

/// Global user preferences persisted across sessions, distinct from per-session
/// meta. The default thinking overlay lets `/thinking <mode>` at runtime pin a
/// global default without editing `init.lua`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Prefs {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_thinking: Option<StoredThinking>,
}

pub(crate) const PREFS_FILE: &str = "prefs.json";

pub fn read_prefs(state_dir: &StateDir) -> Prefs {
    state_dir
        .store()
        .and_then(|store| settings::read_json(store.as_ref(), settings::PREFS))
        .unwrap_or_else(|error| {
            warn!(%error, "preferences unreadable, using defaults");
            None
        })
        .unwrap_or_default()
}

pub fn write_prefs(state_dir: &StateDir, prefs: &Prefs) -> Result<(), StorageError> {
    Ok(settings::write_json(
        state_dir.store()?.as_ref(),
        settings::PREFS,
        prefs,
    )?)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredPost {
    /// Destination agent. `None` addresses the root chat.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentId>,
    #[serde(default)]
    pub after_message: Option<MakimaId>,
    pub post: Post,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum SessionRecord<M, U, T> {
    #[serde(rename = "group")]
    Group { records: Vec<Self> },
    #[serde(rename = "header")]
    Header {
        v: u32,
        id: MakimaId,
        model: ModelId,
        cwd: String,
        created_at: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<ParentLink>,
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        features: BTreeSet<String>,
    },
    #[serde(rename = "state")]
    State { d: StoredStateRecord },
    #[serde(rename = "agent")]
    Agent { seq: u64, d: StoredAgentRecord },
    #[serde(rename = "msg")]
    Msg {
        #[serde(default = "MakimaId::generate")]
        id: MakimaId,
        #[serde(default = "AgentId::generate")]
        agent: AgentId,
        d: M,
    },
    #[serde(rename = "input")]
    Input {
        d: StoredStateRecord,
        messages: Vec<(MakimaId, M)>,
    },
    #[serde(rename = "compaction")]
    Compaction {
        agent: AgentId,
        messages: Vec<M>,
        #[serde(default)]
        ids: Vec<MakimaId>,
        #[serde(default)]
        covered: Option<MakimaId>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        retained: Vec<RetainedMessage>,
    },
    #[serde(rename = "fork")]
    Fork {
        agent: AgentId,
        target: Option<MakimaId>,
        note_id: MakimaId,
        note: String,
        conversation: ConversationState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_draft: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        cleared_turns: Vec<TurnId>,
    },
    #[serde(rename = "history")]
    History {
        agent: AgentId,
        compacted: bool,
        conversation: Option<ConversationState>,
    },
    /// The output of a call, from before calls had records of their own.
    #[serde(rename = "out")]
    Out { id: String, d: T },
    #[serde(rename = "call")]
    Call { id: String, d: CallOp<T> },
    #[serde(rename = "post")]
    Post { d: StoredPost },
    #[serde(rename = "draft")]
    Draft {
        /// Whose chat it was typed in. Builds with one draft for all chats
        /// wrote none, see `shared_draft` in the loader.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<AgentId>,
        text: Option<String>,
        /// Absent for none, as in records from before there were any.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<serde_json::Value>,
        /// They are the ones that this chat has already, which are not
        /// written again.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        keeps_images: bool,
    },
    #[serde(rename = "title")]
    Title { title: String },
    #[serde(rename = "usage")]
    Usage {
        token_usage: U,
        #[serde(with = "usage_entries")]
        usage_by_model: HashMap<ModelId, StoredTokenUsage>,
    },
    #[serde(rename = "meta")]
    Meta {
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<ParentLink>,
        #[serde(default)]
        parent_recorded: bool,
        #[serde(default)]
        message_count: usize,
        token_usage: U,
        updated_at: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sequence_high_water: Option<u64>,
        #[serde(default, skip_serializing)]
        history_epochs: BTreeMap<AgentId, u64>,
        #[serde(
            default,
            skip_serializing_if = "HashMap::is_empty",
            with = "usage_entries"
        )]
        usage_by_model: HashMap<ModelId, StoredTokenUsage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        legacy_config: Option<LegacyConfig>,
        #[serde(flatten)]
        meta: Box<SessionMeta>,
        #[serde(flatten)]
        legacy_plan: LegacyPlan,
    },
}

impl<M, U, T> SessionRecord<M, U, T> {
    pub fn group(mut records: Vec<Self>) -> Option<Self> {
        match records.len() {
            0 => None,
            1 => records.pop(),
            _ => Some(Self::Group { records }),
        }
    }
}

/// Brings the store's journal for `session` up to date before appending: a
/// new session is published whole, and a v2 or v3 journal is replaced by its
/// v4 rewrite of the loaded `session`. A current journal only gets the root
/// that `session` was bound to since it was loaded, so a new session never
/// shows up half published. `fit` brings a record the store could not take
/// under its limit.
pub fn initialize_session<M: Serialize, U: Serialize, T: Serialize>(
    store: &dyn Store,
    lease: &LeaseToken,
    session: &Session<M, U, T>,
    fit: impl Fn(&mut RecordIn) -> Result<(), SessionError>,
) -> Result<AppendAck, SessionError> {
    if !session.legacy_queue.is_empty() {
        return Err(SessionError::LegacyQueueNotAdopted {
            session_id: session.id,
        });
    }
    let id = session.id.to_string();
    let head = store.journal_head(&id)?;
    if let Some(head) = &head
        && head.log_version >= LOG_FORMAT_VERSION
    {
        let ack = AppendAck {
            next_ord: head.next_ord,
            next_seq: head.next_seq,
        };
        let Some(root) = session.root_bound_since(head.next_seq) else {
            return Ok(ack);
        };
        let mut bytes = Vec::new();
        append_journal_records(&mut bytes, &[], slice::from_ref(root))?;
        return Ok(store.append(lease, &id, head.next_ord, journal_records(&bytes)?)?);
    }
    let mut bytes = Vec::new();
    write_full_session(&mut bytes, session)?;
    let mut records = journal_records(&bytes)?;
    records.iter_mut().try_for_each(fit)?;
    Ok(match head {
        Some(head) => rewrite_legacy(store, lease, &id, head, records)?,
        None => {
            publish_new_session(store, lease, new_session(session)?, records).map_err(|error| {
                match error {
                    StoreError::AppendConflict { .. } => SessionError::PublicationConflict {
                        session_id: session.id,
                    },
                    error => error.into(),
                }
            })?
        }
    })
}

/// Stages all but the last `WRITE_BATCH_BYTES` of payload, then publishes
/// the session with that last part in one call, so no call outgrows a
/// remote message and the session appears complete or not at all.
pub fn publish_new_session(
    store: &dyn Store,
    lease: &LeaseToken,
    head: NewSession,
    records: Vec<RecordIn>,
) -> Result<AppendAck, StoreError> {
    let mut chunks = byte_chunks(records, WRITE_BATCH_BYTES);
    let last = chunks.pop().unwrap_or_default();
    let mut staged = 0;
    for chunk in chunks {
        let len = chunk.len() as u64;
        store.publish_stage(lease, &head.id, staged, chunk)?;
        staged += len;
    }
    store.publish_session(lease, head, staged, last)
}

/// Stages the rewrite in calls of at most `WRITE_BATCH_BYTES` of payload,
/// then swaps it in at once.
fn rewrite_legacy(
    store: &dyn Store,
    lease: &LeaseToken,
    id: &str,
    head: JournalHead,
    records: Vec<RecordIn>,
) -> Result<AppendAck, StoreError> {
    let mut staged = 0;
    for chunk in byte_chunks(records, WRITE_BATCH_BYTES) {
        let len = chunk.len() as u64;
        store.rewrite_legacy_stage(lease, id, staged, chunk)?;
        staged += len;
    }
    store.rewrite_legacy_commit(lease, id, head.log_version, head.next_ord, staged)
}

/// Splits `records` into runs of at most `budget` payload bytes; a record
/// larger than that runs alone.
fn byte_chunks(records: Vec<RecordIn>, budget: usize) -> Vec<Vec<RecordIn>> {
    let mut chunks = Vec::new();
    let mut chunk: Vec<RecordIn> = Vec::new();
    let mut bytes = 0;
    for record in records {
        if !chunk.is_empty() && bytes + record.payload.len() > budget {
            chunks.push(mem::take(&mut chunk));
            bytes = 0;
        }
        bytes += record.payload.len();
        chunk.push(record);
    }
    if !chunk.is_empty() {
        chunks.push(chunk);
    }
    chunks
}

fn new_session<M, U, T>(session: &Session<M, U, T>) -> Result<NewSession, SessionError> {
    let (model, cwd) = session.header_cache()?;
    Ok(NewSession {
        id: session.id.to_string(),
        cwd: CwdKey::new(&cwd),
        parent_id: session
            .parent
            .as_ref()
            .map(|parent| parent.session.to_string()),
        model: serde_json::to_string(&model).map_err(StorageError::from)?,
        log_version: LOG_FORMAT_VERSION,
        created_at: session.created_at,
    })
}

/// The `t` tag of an encoded record, which `append_record` writes first.
pub(crate) fn record_kind(line: &str) -> &str {
    line.strip_prefix(RECORD_TAG_PREFIX)
        .and_then(|rest| rest.split_once('"'))
        .map_or("", |(kind, _)| kind)
}

/// Splits newline-terminated encoded records into store records.
pub fn journal_records(bytes: &[u8]) -> Result<Vec<RecordIn>, SessionError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| StorageError::Io(io::Error::new(ErrorKind::InvalidData, error)))?;
    Ok(text
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| RecordIn {
            kind: record_kind(line).to_owned(),
            payload: line.to_owned(),
        })
        .collect())
}

/// Maps the store's answers onto the errors session callers already handle.
fn session_error(error: StoreError) -> SessionError {
    match error {
        StoreError::NotFound(id) => StorageError::NotFound(id).into(),
        StoreError::OpenElsewhere => SessionError::OpenElsewhere,
        error => SessionError::Store(error),
    }
}

fn complete_prefix(data: &[u8]) -> &[u8] {
    &data[..data
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |index| index + 1)]
}

/// Encodes a newline-terminated record for the session writer.
pub fn encode_record<R: Serialize>(record: &R) -> Result<Vec<u8>, SessionError> {
    let mut bytes = Vec::new();
    append_record(&mut bytes, record)?;
    Ok(bytes)
}

pub fn encode_records<R: Serialize>(records: &[R]) -> Result<Vec<u8>, SessionError> {
    let mut bytes = Vec::new();
    for record in records {
        append_record(&mut bytes, record)?;
    }
    Ok(bytes)
}

/// The conversation records of a session in log order. Clones share the
/// events and the list nodes, so an append beside a held clone costs the same
/// in a session of any length.
///
/// The records of each agent are also listed on their own. What is done for
/// every agent, as when a session opens, has to read them with [`Self::of`]: a
/// walk over the whole log for each agent costs agents times messages.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ContextEvents {
    log: Vector<Arc<serde_json::Value>>,
    by_agent: OrdMap<AgentId, Vector<Arc<serde_json::Value>>>,
}

impl ContextEvents {
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Arc<serde_json::Value>> {
        self.log.iter().inspect(|_| count_event_read())
    }

    /// The events of {agent} alone, in log order.
    pub fn of(&self, agent: AgentId) -> impl DoubleEndedIterator<Item = &Arc<serde_json::Value>> {
        self.by_agent
            .get(&agent)
            .into_iter()
            .flatten()
            .inspect(|_| count_event_read())
    }

    pub fn entries(&self, agent: AgentId) -> Result<Vec<ContextEntry<'_>>, SessionError> {
        context_entries(self.of(agent), agent)
    }

    fn message_ids(&self, agent: AgentId) -> Vec<MakimaId> {
        self.entries(agent)
            .map(|entries| entries.iter().map(ContextEntry::id).collect())
            .unwrap_or_default()
    }

    pub fn len(&self) -> usize {
        self.log.len()
    }

    pub fn is_empty(&self) -> bool {
        self.log.is_empty()
    }

    pub fn push_back(&mut self, event: Arc<serde_json::Value>) {
        if let Some(agent) = event["agent"].as_str().and_then(|agent| agent.parse().ok()) {
            self.by_agent
                .entry(agent)
                .or_default()
                .push_back(Arc::clone(&event));
        }
        self.log.push_back(event);
    }

    fn rewrite(&mut self, mut edit: impl FnMut(&mut Arc<serde_json::Value>)) {
        self.by_agent = OrdMap::new();
        for mut event in mem::take(&mut self.log) {
            edit(&mut event);
            self.push_back(event);
        }
    }
}

impl Index<usize> for ContextEvents {
    type Output = Arc<serde_json::Value>;

    fn index(&self, index: usize) -> &Self::Output {
        count_event_read();
        &self.log[index]
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static EVENTS_READ: Cell<usize> = const { Cell::new(0) };
}

/// How many context events this thread has read so far. Tests compare it with
/// the length of the log, to see that no agent makes the others be read again.
#[cfg(any(test, feature = "test-support"))]
pub fn context_events_read() -> usize {
    EVENTS_READ.get()
}

fn count_event_read() {
    #[cfg(any(test, feature = "test-support"))]
    EVENTS_READ.set(EVENTS_READ.get() + 1);
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ContextEntry<'a> {
    Message {
        id: MakimaId,
        d: &'a serde_json::Value,
    },
    Note {
        id: MakimaId,
        note: &'a str,
    },
}

impl ContextEntry<'_> {
    pub fn id(&self) -> MakimaId {
        match self {
            Self::Message { id, .. } | Self::Note { id, .. } => *id,
        }
    }

    fn into_message<M: DeserializeOwned>(self) -> Result<M, serde_json::Error> {
        match self {
            Self::Message { d, .. } => M::deserialize(d),
            Self::Note { note, .. } => serde_json::from_value(serde_json::json!({
                "role": "user",
                "kind": "observation",
                "content": [{"type": "text", "text": note}],
            })),
        }
    }
}

/// Replays an agent's events, retaining the historical line at each message for redo.
pub fn context_entries<'a>(
    events: impl IntoIterator<Item = &'a Arc<serde_json::Value>>,
    agent: AgentId,
) -> Result<Vec<ContextEntry<'a>>, SessionError> {
    let agent = serde_json::json!(agent);
    let mut nodes: Vec<(Option<usize>, ContextEntry)> = Vec::new();
    let mut head = None;
    let mut lines = HashMap::new();
    for event in events {
        if event["agent"] != agent {
            continue;
        }
        if event["t"] == "fork" {
            let target =
                Option::<MakimaId>::deserialize(&event["target"]).map_err(StorageError::from)?;
            head = target
                .map(|target| {
                    lines
                        .get(&target)
                        .copied()
                        .ok_or(SessionError::InvalidForkTarget { target })
                })
                .transpose()?;
            let id = MakimaId::deserialize(&event["note_id"]).map_err(StorageError::from)?;
            let note = Deserialize::deserialize(&event["note"]).map_err(StorageError::from)?;
            nodes.push((head, ContextEntry::Note { id, note }));
            head = Some(nodes.len() - 1);
            lines.insert(id, nodes.len() - 1);
            continue;
        }
        match event["t"].as_str() {
            Some("msg") => {
                let id = MakimaId::deserialize(&event["id"]).map_err(StorageError::from)?;
                nodes.push((head, ContextEntry::Message { id, d: &event["d"] }));
                head = Some(nodes.len() - 1);
                lines.insert(id, nodes.len() - 1);
            }
            Some("compaction") => {
                head = None;
                let ids =
                    Vec::<MakimaId>::deserialize(&event["ids"]).map_err(StorageError::from)?;
                if let Some(messages) = event["messages"].as_array() {
                    for (id, d) in ids.into_iter().zip(messages) {
                        // The note of a rewind stays one while its id does.
                        let entry = lines
                            .get(&id)
                            .map(|line| nodes[*line].1)
                            .filter(|entry| matches!(entry, ContextEntry::Note { .. }))
                            .unwrap_or(ContextEntry::Message { id, d });
                        nodes.push((head, entry));
                        head = Some(nodes.len() - 1);
                        lines.insert(id, nodes.len() - 1);
                    }
                }
            }
            _ => {}
        }
    }
    let mut entries = Vec::new();
    while let Some(index) = head {
        let (previous, entry) = nodes[index];
        entries.push(entry);
        head = previous;
    }
    entries.reverse();
    Ok(entries)
}

/// The history that {events} leave {agent}, a note standing in it as an
/// observation.
fn context_messages<M: DeserializeOwned>(
    events: &ContextEvents,
    agent: AgentId,
) -> Result<(Vec<MakimaId>, Vec<M>), SessionError> {
    events
        .entries(agent)?
        .into_iter()
        .map(|entry| {
            Ok((
                entry.id(),
                entry.into_message().map_err(StorageError::from)?,
            ))
        })
        .collect()
}

/// The {ids} of a compaction's messages, or new ones when they do not match.
pub fn compaction_ids(ids: Vec<MakimaId>, messages: usize) -> Vec<MakimaId> {
    if ids.len() == messages {
        return ids;
    }
    (0..messages).map(|_| MakimaId::generate()).collect()
}

/// Takes the turns that a rewind cleared out of {state}, as if nobody had asked
/// for them. Context that was sent with one is used up nevertheless.
pub fn clear_turns(
    state: &mut Vec<StoredStateRecord>,
    cleared: &HashSet<(Option<AgentId>, TurnId)>,
) {
    if cleared.is_empty() {
        return;
    }
    state.retain_mut(|record| {
        let agent = record.agent;
        match &mut record.change {
            StateChange::TurnInput {
                turn,
                input,
                preambles,
                ..
            } if !preambles.is_empty() && cleared.contains(&(agent, *turn)) => {
                *input = None;
                true
            }
            StateChange::Admitted { turn, .. }
            | StateChange::TurnInput { turn, .. }
            | StateChange::JoinedInput { turn, .. } => !cleared.contains(&(agent, *turn)),
            _ => true,
        }
    });
}

fn meta_record<M, U, T>(session: &Session<M, U, T>) -> Result<Vec<u8>, SessionError>
where
    M: Serialize,
    U: Serialize,
    T: Serialize,
{
    let history_epochs = BTreeMap::new();
    let mut buf = Vec::new();
    append_record(
        &mut buf,
        &SessionRecord::<&M, &U, &T>::Meta {
            title: session.title.clone(),
            parent: session.parent.clone(),
            parent_recorded: true,
            message_count: session.messages.len(),
            token_usage: &session.token_usage,
            updated_at: session.updated_at,
            sequence_high_water: session.sequence_high_water(),
            history_epochs,
            usage_by_model: session.usage_by_model.clone(),
            legacy_config: if session.root_config()?.is_none() {
                session.legacy_config.clone()
            } else {
                None
            },
            meta: Box::new(session.meta.clone()),
            legacy_plan: LegacyPlan::default(),
        },
    )?;
    Ok(buf)
}

fn write_full_session<M, U, T>(
    file: &mut impl Write,
    session: &Session<M, U, T>,
) -> Result<(), SessionError>
where
    M: Serialize,
    U: Serialize,
    T: Serialize,
{
    if session.header_only {
        return Err(StorageError::Io(io::Error::other(HEADER_ONLY)).into());
    }
    if let Some(error) = &session.history_error {
        return Err(StorageError::Io(io::Error::other(error.clone())).into());
    }
    session.latest_state()?;
    let (model, cwd) = session.header_cache()?;
    let mut buf = Vec::new();
    append_record(
        &mut buf,
        &SessionRecord::<&M, &U, &T>::Header {
            v: LOG_FORMAT_VERSION,
            id: session.id,
            model,
            cwd,
            created_at: session.created_at,
            parent: session.parent.clone(),
            features: session.features.clone(),
        },
    )?;
    if session.context_events.is_empty() {
        for (index, msg) in session.messages.iter().enumerate() {
            append_record(
                &mut buf,
                &SessionRecord::<&M, &U, &T>::Msg {
                    id: session
                        .message_ids
                        .get(index)
                        .copied()
                        .unwrap_or_else(MakimaId::generate),
                    agent: session.message_agent(),
                    d: msg,
                },
            )?;
        }
    } else {
        for event in session.context_events.iter() {
            append_record(&mut buf, event)?;
        }
    }
    for (id, call) in session.calls.iter() {
        if call.start.is_none()
            && let Some(output) = call.output()
        {
            let id = id.to_owned();
            append_record(
                &mut buf,
                &SessionRecord::<&M, &U, &T>::Out { id, d: output },
            )?;
            continue;
        }
        for d in calls::ops(call) {
            let id = id.to_owned();
            append_record(&mut buf, &SessionRecord::<&M, &U, &T>::Call { id, d })?;
        }
    }
    for post in &session.posts {
        append_record(
            &mut buf,
            &SessionRecord::<&M, &U, &T>::Post { d: post.clone() },
        )?;
    }
    append_journal_records(&mut buf, &session.state, &session.agent_revisions)?;
    append_record(
        &mut buf,
        &SessionRecord::<&M, &U, &T>::History {
            agent: session.message_agent(),
            compacted: session.meta.compacted,
            conversation: session.meta.conversation.clone(),
        },
    )?;
    buf.extend_from_slice(&meta_record(session)?);
    if session.title_set && session.title == DEFAULT_TITLE {
        append_record(
            &mut buf,
            &SessionRecord::<&M, &U, &T>::Title {
                title: session.title.clone(),
            },
        )?;
    }
    file.write_all(&buf).map_err(StorageError::from)?;
    Ok(())
}

fn append_journal_records(
    buf: &mut Vec<u8>,
    state: &[StoredStateRecord],
    agents: &[(u64, StoredAgentRecord)],
) -> Result<(), SessionError> {
    let mut records: Vec<_> = state
        .iter()
        .map(|record| {
            (
                record.seq,
                SessionRecord::<(), (), ()>::State { d: record.clone() },
            )
        })
        .chain(agents.iter().map(|(seq, record)| {
            (
                *seq,
                SessionRecord::<(), (), ()>::Agent {
                    seq: *seq,
                    d: record.clone(),
                },
            )
        }))
        .collect();
    records.sort_by_key(|(seq, _)| *seq);
    for (_, record) in records {
        append_record(buf, &record)?;
    }
    Ok(())
}

fn rekey_result(result: &mut StoredTurnResult, previous: AgentId, id: AgentId) {
    if result.outcome.agent_id == previous {
        result.outcome.agent_id = id;
    }
    if result.provenance.source_agent == Some(previous) {
        result.provenance.source_agent = Some(id);
    }
}

fn root_record(id: AgentId, seq: u64) -> StoredAgentRecord {
    StoredAgentRecord {
        id,
        parent: None,
        depth: 0,
        transcript_key: String::new(),
        lifecycle: StoredAgentLifecycle::Open,
        ancestry_unknown: false,
        label: None,
        spawned_by_tool_use_id: None,
        spec: None,
        restorable: Ok(()),
        usage: StoredTokenUsage::default(),
        created_seq: seq,
        updated_seq: seq,
        legacy: false,
    }
}

/// How drafts name the chat of `agent`: the main chat goes without an id.
fn chat_key(revisions: &[(u64, StoredAgentRecord)], agent: AgentId) -> Option<AgentId> {
    revisions
        .iter()
        .any(|(_, record)| record.id == agent && record.parent.is_some())
        .then_some(agent)
}

fn latest_agents(revisions: &[(u64, StoredAgentRecord)]) -> BTreeMap<AgentId, StoredAgentRecord> {
    let mut ordered: Vec<_> = revisions.iter().collect();
    ordered.sort_by_key(|(seq, _)| *seq);
    ordered
        .into_iter()
        .map(|(_, record)| (record.id, record.clone()))
        .collect()
}

pub fn append_record<R: Serialize>(buf: &mut Vec<u8>, record: &R) -> Result<(), SessionError> {
    let value = serde_json::to_value(record).map_err(StorageError::from)?;
    if let serde_json::Value::Object(mut object) = value {
        if let Some(tag) = object.remove("t") {
            buf.extend_from_slice(b"{\"t\":");
            serde_json::to_writer(&mut *buf, &tag).map_err(StorageError::from)?;
            for (key, value) in object {
                buf.push(b',');
                serde_json::to_writer(&mut *buf, &key).map_err(StorageError::from)?;
                buf.push(b':');
                serde_json::to_writer(&mut *buf, &value).map_err(StorageError::from)?;
            }
            buf.push(b'}');
        } else {
            serde_json::to_writer(&mut *buf, &object).map_err(StorageError::from)?;
        }
    } else {
        serde_json::to_writer(&mut *buf, &value).map_err(StorageError::from)?;
    }
    buf.push(b'\n');
    Ok(())
}

/// A blank queued prompt is no prompt: it would run as an empty turn.
fn non_empty(messages: Vec<String>) -> Vec<String> {
    messages
        .into_iter()
        .filter(|message| !message.trim().is_empty())
        .collect()
}

/// Undoes what the session writer changes in a record to store it.
pub fn decode_log_record(mut record: serde_json::Value) -> serde_json::Value {
    let is_agent = record["t"] == "agent";
    if let Some(object) = record.as_object_mut() {
        if is_agent {
            if let Some(journal_seq) = object.remove("journal_seq") {
                object.insert("seq".into(), journal_seq);
            }
        } else {
            object.remove("seq");
        }
    }
    record
}

pub fn append_context_events(events: &mut ContextEvents, event: serde_json::Value) {
    match event["t"].as_str() {
        Some("msg" | "compaction" | "history" | "fork") => events.push_back(Arc::new(event)),
        Some("input") => {
            if let Some(messages) = event["messages"].as_array() {
                for message in messages {
                    events.push_back(Arc::new(serde_json::json!({
                        "t": "msg", "agent": event["d"]["agent"], "id": message[0], "d": message[1],
                    })));
                }
            }
        }
        _ => {}
    }
}

#[derive(Default, Deserialize)]
struct LegacyChildren {
    #[serde(default)]
    subagents: Vec<LegacyChild>,
    #[serde(default)]
    subagent_conversations: HashMap<String, Arc<str>>,
}

#[derive(Deserialize)]
struct LegacyQueueMeta {
    #[serde(default)]
    queued_messages: Vec<String>,
}

#[derive(Deserialize)]
struct LegacyQueuedRecord {
    messages: Vec<String>,
}

#[derive(Deserialize)]
struct LegacyChild {
    tool_use_id: String,
    #[serde(default)]
    agent_id: Option<String>,
    #[serde(default)]
    ambiguous: bool,
    name: String,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    thinking: Option<StoredThinking>,
    #[serde(default)]
    fast: bool,
}

#[derive(Deserialize)]
struct LegacyChildMessage<M> {
    sub: String,
    #[serde(rename = "d")]
    message: M,
}

#[derive(Deserialize)]
struct LegacyPost {
    chat: Option<String>,
    after_message: Option<LegacyPostAnchor>,
    #[serde(flatten)]
    post: Post,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum LegacyPostAnchor {
    Id(MakimaId),
    Position(usize),
}

/// Loads a session from JSONL bytes, ignoring an incomplete last line.
pub fn load_jsonl<M, U, T>(
    data: &[u8],
    display_path: &str,
) -> Result<Session<M, U, T>, SessionError>
where
    M: DeserializeOwned,
    U: DeserializeOwned + Default,
    T: DeserializeOwned,
{
    load_records(complete_prefix(data).split(|&b| b == b'\n'), display_path)
}

/// Replays journal lines in order. A bad line before the header is skipped;
/// after it, any unreadable line refuses the whole load.
fn load_records<'a, M, U, T>(
    lines: impl Iterator<Item = &'a [u8]>,
    display_path: &str,
) -> Result<Session<M, U, T>, SessionError>
where
    M: DeserializeOwned,
    U: DeserializeOwned + Default,
    T: DeserializeOwned,
{
    let records = lines.map(|line| (!line.is_empty()).then(|| serde_json::from_slice(line)));
    load_parsed(records, display_path)
}

/// Loads a session from its records, already parsed, in journal order.
pub fn load_values<M, U, T>(
    records: impl IntoIterator<Item = serde_json::Value>,
    display_path: &str,
) -> Result<Session<M, U, T>, SessionError>
where
    M: DeserializeOwned,
    U: DeserializeOwned + Default,
    T: DeserializeOwned,
{
    load_parsed(
        records.into_iter().map(|record| Some(Ok(record))),
        display_path,
    )
}

/// The records a new journal of {session} would hold.
pub fn full_records<M: Serialize, U: Serialize, T: Serialize>(
    session: &Session<M, U, T>,
) -> Result<Vec<RecordIn>, SessionError> {
    let mut bytes = Vec::new();
    write_full_session(&mut bytes, session)?;
    journal_records(&bytes)
}

/// `None` stands for an empty line.
fn load_parsed<M, U, T>(
    lines: impl Iterator<Item = Option<serde_json::Result<serde_json::Value>>>,
    display_path: &str,
) -> Result<Session<M, U, T>, SessionError>
where
    M: DeserializeOwned,
    U: DeserializeOwned + Default,
    T: DeserializeOwned,
{
    let mut line_count = 0usize;

    let mut id: Option<MakimaId> = None;
    let mut model = None;
    let mut legacy_resolver = None;
    let mut cwd = String::new();
    let mut created_at = 0u64;
    let mut messages: Vec<M> = Vec::new();
    let mut message_ids = Vec::new();
    let mut context_events = ContextEvents::default();
    let mut cleared_turns = HashSet::new();
    let mut forked_agents = BTreeSet::new();
    let mut agent_messages: BTreeMap<AgentId, Vec<M>> = BTreeMap::new();
    let mut agent_message_ids: BTreeMap<AgentId, Vec<MakimaId>> = BTreeMap::new();
    let mut calls = SavedCalls::default();
    let mut legacy_children = LegacyChildren::default();
    let mut legacy_queue = Vec::new();
    let mut legacy_child_messages = Vec::new();
    let mut title = DEFAULT_TITLE.to_string();
    let mut title_set = false;
    let mut token_usage = U::default();
    let mut updated_at = 0u64;
    let mut posts = Vec::new();
    let mut legacy_posts = Vec::new();
    let mut usage_by_model = HashMap::new();
    let mut meta = SessionMeta::default();
    let mut legacy_config = None;
    let mut legacy_plan = LegacyPlan::default();
    let mut version = LOG_FORMAT_VERSION;
    let mut parent = None;
    let mut features = BTreeSet::new();
    let mut state = Vec::new();
    let mut agent_revisions = Vec::new();
    // The chat of the draft written last. A build with one draft for all chats
    // shows that one, so its records replace it and leave the others alone.
    let mut shared_draft = None;
    let mut sequence_high_water = None;
    let mut history_epochs = BTreeMap::new();
    for line in lines {
        line_count += 1;
        let Some(mut physical) = line else {
            continue;
        };
        if id.is_none()
            && let Ok(value) = &physical
            && let Ok(header) = HeaderCompatibility::deserialize(value)
            && header.t == "header"
        {
            if !READABLE_LOG_FORMAT_VERSIONS.contains(&header.v) {
                return Err(SessionError::VersionMismatch {
                    found: header.v,
                    expected: LOG_FORMAT_VERSION,
                });
            }
            if !header.features.is_empty() {
                return Err(SessionError::UnsupportedFeatures {
                    features: header.features,
                });
            }
        }
        let unreadable = |reason| SessionError::UnreadableRecord {
            path: display_path.to_owned(),
            line: line_count,
            reason,
        };
        let grouped = if let Ok(value) = &mut physical {
            sequence_high_water = sequence_high_water.max(value["seq"].as_u64());
            if value["t"] == "group" {
                let records = value["records"].take();
                match records {
                    serde_json::Value::Array(records) if !records.is_empty() => Some(records),
                    _ => {
                        return Err(unreadable(
                            "group requires a non-empty records array".into(),
                        ));
                    }
                }
            } else {
                None
            }
        } else {
            None
        };
        let in_group = grouped.is_some();
        let records = (!in_group)
            .then_some(physical)
            .into_iter()
            .chain(grouped.into_iter().flatten().map(Ok));
        for value in records {
            let (record, unified): (SessionRecord<M, U, T>, bool) = match value.and_then(|value| {
                if in_group && matches!(value["t"].as_str(), Some("group" | "header")) {
                    return Err(serde::de::Error::custom(
                        "group cannot contain a group or header",
                    ));
                }
                let unified = value.get("agent").is_some();
                let mut value = decode_log_record(value);
                if value["t"] == "header" {
                    if value["v"].as_u64() < Some(LOG_FORMAT_VERSION.into()) {
                        legacy_resolver = Some(legacy_models::upgrade_header(&mut value)?);
                    }
                } else if let Some(models) = &mut legacy_resolver {
                    models.upgrade_record(&mut value)?;
                }
                if version != LOG_FORMAT_VERSION {
                    match value["t"].as_str() {
                        Some("queued") => {
                            legacy_queue = non_empty(
                                serde_json::from_value::<LegacyQueuedRecord>(value)?.messages,
                            );
                            return Ok(None);
                        }
                        Some("meta") => {
                            legacy_queue = non_empty(
                                serde_json::from_value::<LegacyQueueMeta>(value.clone())?
                                    .queued_messages,
                            );
                        }
                        _ => {}
                    }
                }
                if version == LEGACY_LOG_FORMAT_VERSION {
                    match value["t"].as_str() {
                        Some("sub_msg") => {
                            let message =
                                serde_json::from_value::<LegacyChildMessage<M>>(value.clone())?;
                            legacy_child_messages.push((message, value["d"].clone()));
                            return Ok(None);
                        }
                        Some("post") => {
                            legacy_posts.push(serde_json::from_value(value["d"].take())?);
                            return Ok(None);
                        }
                        Some("meta") => {
                            legacy_children = serde_json::from_value(value.clone())?;
                        }
                        _ => {}
                    }
                }
                let record = serde_json::from_value(value.clone())?;
                append_context_events(&mut context_events, value);
                Ok(Some((record, unified)))
            }) {
                Ok(Some(record)) => record,
                Ok(None) => continue,
                Err(e) if id.is_some() || in_group => return Err(unreadable(e.to_string())),
                Err(e) => {
                    warn!(
                        path = display_path,
                        error = %e,
                        line = line_count,
                        "skipping torn JSONL record",
                    );
                    continue;
                }
            };
            match record {
                SessionRecord::Group { .. } => return Err(unreadable("unexpected group".into())),
                SessionRecord::Input { d, messages } => {
                    let agent = d
                        .agent
                        .ok_or_else(|| unreadable("input record has no agent".into()))?;
                    for (id, message) in messages {
                        agent_messages.entry(agent).or_default().push(message);
                        agent_message_ids.entry(agent).or_default().push(id);
                    }
                    state.push(d);
                }
                SessionRecord::Header {
                    v,
                    id: h_id,
                    model: h_model,
                    cwd: h_cwd,
                    created_at: h_created,
                    parent: h_parent,
                    features: h_features,
                } => {
                    if !READABLE_LOG_FORMAT_VERSIONS.contains(&v) {
                        return Err(SessionError::VersionMismatch {
                            found: v,
                            expected: LOG_FORMAT_VERSION,
                        });
                    }
                    if !h_features.is_empty() {
                        return Err(SessionError::UnsupportedFeatures {
                            features: h_features,
                        });
                    }
                    version = v;
                    parent = h_parent;
                    features = h_features;
                    id = Some(h_id);
                    model = Some(h_model);
                    cwd = h_cwd;
                    created_at = h_created;
                }
                SessionRecord::State { d } => state.push(d),
                SessionRecord::Agent { seq, d } => agent_revisions.push((seq, d)),
                SessionRecord::Msg {
                    id: message_id,
                    agent,
                    d,
                } => {
                    if unified {
                        agent_messages.entry(agent).or_default().push(d);
                        agent_message_ids.entry(agent).or_default().push(message_id);
                    } else {
                        if version != LEGACY_LOG_FORMAT_VERSION {
                            let root = latest_agents(&agent_revisions)
                                .values()
                                .find(|agent| agent.parent.is_none())
                                .map(|agent| agent.id)
                                .or_else(|| id.and_then(|id| id.to_string().parse().ok()))
                                .unwrap_or(agent);
                            agent_messages.entry(root).or_default().push(d);
                            agent_message_ids.entry(root).or_default().push(message_id);
                        } else {
                            messages.push(d);
                            message_ids.push(message_id);
                        }
                    }
                }
                SessionRecord::Compaction {
                    agent,
                    messages: summary,
                    ids,
                    ..
                } => {
                    agent_message_ids.insert(agent, compaction_ids(ids, summary.len()));
                    agent_messages.insert(agent, summary);
                }
                SessionRecord::History { .. } => {}
                SessionRecord::Fork {
                    agent,
                    input_draft,
                    cleared_turns: turns,
                    ..
                } => {
                    forked_agents.insert(agent);
                    cleared_turns.extend(turns.into_iter().map(|turn| (Some(agent), turn)));
                    if let Some(draft) = input_draft {
                        let draft = (!draft.is_empty()).then_some(draft);
                        let chat = chat_key(&agent_revisions, agent);
                        shared_draft = chat.filter(|_| draft.is_some());
                        meta.set_draft(chat, draft);
                        meta.set_draft_images(chat, Vec::new());
                        if !legacy_queue.is_empty() {
                            let root = agent_revisions
                                .iter()
                                .find(|(_, record)| record.parent.is_none())
                                .map(|(_, record)| record.id)
                                .or_else(|| id.and_then(|id| id.to_string().parse().ok()));
                            if root == Some(agent) {
                                legacy_queue.clear();
                            }
                        }
                    }
                }
                SessionRecord::Out { id, d } => calls.insert_output(&id, d),
                SessionRecord::Call { id, d } => calls.apply(&id, d),
                SessionRecord::Post { d } => posts.push(d),
                SessionRecord::Draft {
                    agent,
                    text,
                    images,
                    keeps_images,
                } => {
                    let chat =
                        agent.map_or(shared_draft, |agent| chat_key(&agent_revisions, agent));
                    shared_draft = chat.filter(|_| text.is_some());
                    meta.set_draft(chat, text);
                    if !keeps_images {
                        meta.set_draft_images(chat, images);
                    }
                }
                SessionRecord::Title { title: next_title } => {
                    title = next_title;
                    title_set = true;
                }
                SessionRecord::Usage {
                    token_usage: usage,
                    usage_by_model: by_model,
                } => {
                    token_usage = usage;
                    usage_by_model = by_model;
                }
                SessionRecord::Meta {
                    title: m_title,
                    parent: m_parent,
                    parent_recorded,
                    message_count: _,
                    token_usage: m_usage,
                    updated_at: m_updated,
                    sequence_high_water: m_sequence_high_water,
                    history_epochs: m_history_epochs,
                    usage_by_model: m_usage_by_model,
                    meta: m_meta,
                    legacy_config: m_legacy_config,
                    legacy_plan: m_legacy_plan,
                } => {
                    title = m_title;
                    title_set = false;
                    if parent_recorded {
                        parent = m_parent;
                    }
                    token_usage = m_usage;
                    updated_at = m_updated;
                    sequence_high_water = sequence_high_water.max(m_sequence_high_water);
                    history_epochs = m_history_epochs;
                    usage_by_model = m_usage_by_model;
                    meta = *m_meta;
                    shared_draft = None;
                    legacy_config = m_legacy_config;
                    legacy_plan = m_legacy_plan;
                }
            }
        }
    }

    let (Some(id), Some(model)) = (id, model) else {
        return Err(SessionError::MissingHeader {
            path: display_path.to_string(),
        });
    };

    let agents = latest_agents(&agent_revisions);
    let root = agents
        .values()
        .find(|agent| agent.parent.is_none())
        .map(|agent| agent.id)
        .or_else(|| {
            (version == LEGACY_LOG_FORMAT_VERSION)
                .then(|| {
                    context_events.iter().find_map(|event| {
                        event["agent"].as_str().and_then(|agent| agent.parse().ok())
                    })
                })
                .flatten()
        })
        .unwrap_or_else(|| id.to_string().parse().expect("matching id representation"));
    clear_turns(&mut state, &cleared_turns);
    for agent in forked_agents {
        let (ids, rebuilt) = context_messages(&context_events, agent)?;
        agent_message_ids.insert(agent, ids);
        agent_messages.insert(agent, rebuilt);
    }
    if let Some(root_messages) = agent_messages.remove(&root) {
        messages = root_messages;
        message_ids = agent_message_ids.remove(&root).unwrap_or_default();
    }
    let root_value = serde_json::json!(root);
    for event in context_events.iter() {
        match event["t"].as_str() {
            Some("fork") if event["agent"] == root_value => {
                meta.compacted = false;
                meta.conversation = Some(
                    serde_json::from_value(event["conversation"].clone())
                        .map_err(StorageError::from)?,
                );
            }
            Some("history") if event["agent"] == root_value => {
                meta.compacted = event["compacted"].as_bool().unwrap_or_default();
                meta.conversation = serde_json::from_value(event["conversation"].clone())
                    .map_err(StorageError::from)?;
            }
            _ => {}
        }
    }
    let mut child_messages: HashMap<_, Vec<_>> = HashMap::new();
    for agent in agents.values().filter(|agent| agent.parent.is_some()) {
        child_messages
            .entry(agent.transcript_key.clone())
            .or_default()
            .extend(agent_messages.remove(&agent.id).unwrap_or_default());
    }
    let mut session = Session {
        id,
        title,
        title_set,
        cwd,
        model,
        messages: Arc::new(messages),
        message_ids,
        context_events,
        history_error: None,
        token_usage,
        calls,
        subagent_messages: child_messages
            .into_iter()
            .map(|(key, messages)| (key, Arc::new(messages)))
            .collect(),
        subagent_history_epochs: HashMap::new(),
        posts,
        state,
        sequence_high_water,
        agents,
        legacy_root_unpublished: version == LEGACY_LOG_FORMAT_VERSION,
        legacy_config,
        legacy_queue,
        agent_revisions,
        parent,
        features,
        usage_by_model,
        meta,
        created_at,
        updated_at,
        revision: 0,
        content_revision: 0,
        epoch: next_epoch(),
        rewrites: 0,
        checkpoint_required: Arc::new(AtomicBool::new(true)),
        header_only: false,
        loaded_bytes: 0,
    };
    if version == LEGACY_LOG_FORMAT_VERSION {
        session.legacy_config = Some(LegacyConfig::from_meta(&session.meta));
        session.migrate_legacy_children(legacy_children, legacy_child_messages, legacy_posts);
        session.ensure_child_histories();
    }
    session.migrate_legacy_plan(legacy_plan)?;
    if session.root_config()?.is_none() {
        if let Some(legacy) = &session.legacy_config {
            legacy.restore(&mut session.meta);
        }
    } else {
        session.legacy_config = None;
    }
    if version == LEGACY_LOG_FORMAT_VERSION {
        let migrated_root = session.message_agent();
        let old_root = root;
        let root = migrated_root;
        let mut root_index = 0;
        session.context_events.rewrite(|event| {
            let event = Arc::make_mut(event);
            if event["agent"] == serde_json::json!(old_root) {
                event["agent"] = serde_json::json!(root);
            }
            if event["t"] == "msg" && event.get("agent").is_none() {
                event["id"] = serde_json::json!(session.message_ids[root_index]);
                event["agent"] = serde_json::json!(root);
                root_index += 1;
            }
        });
    }
    session.restore_loaded_history_epochs(&history_epochs);
    (session.model, session.cwd) = session.header_cache()?;
    Ok(session)
}

#[cfg(test)]
fn remap_loaded_history_epochs(
    state: &mut [StoredStateRecord],
    canonical: &mut BTreeMap<AgentId, u64>,
    mut allocate: impl FnMut() -> u64,
) {
    let mut saved = BTreeSet::new();
    visit_history_epochs(state, canonical, &mut |epoch| {
        saved.insert(epoch);
        epoch
    });
    let mapping: BTreeMap<_, _> = saved.into_iter().map(|epoch| (epoch, allocate())).collect();
    visit_history_epochs(state, canonical, &mut |epoch| mapping[&epoch]);
}

#[cfg(test)]
fn visit_history_epochs(
    state: &mut [StoredStateRecord],
    canonical: &mut BTreeMap<AgentId, u64>,
    visit: &mut impl FnMut(u64) -> u64,
) {
    for epoch in canonical.values_mut() {
        *epoch = visit(*epoch);
    }
    for record in state {
        if let StateChange::Compaction { epoch, .. } = &mut record.change {
            *epoch = visit(*epoch);
        }
    }
}

pub fn offload_dir(sessions_dir: &Path, id: MakimaId) -> PathBuf {
    sessions_dir.join(OFFLOAD_DIR).join(id.to_string())
}

#[derive(Deserialize)]
struct HeaderCompatibility {
    t: String,
    v: u32,
    #[serde(default)]
    features: BTreeSet<String>,
}

impl<M, U, T> Session<M, U, T> {
    fn child_agent(&self, key: &str) -> Option<AgentId> {
        self.agents
            .values()
            .find(|agent| agent.parent.is_some() && agent.transcript_key == key)
            .map(|agent| agent.id)
    }

    fn ensure_child_histories(&mut self) {
        for agent in self.agents.values().filter(|agent| agent.parent.is_some()) {
            self.subagent_messages
                .entry(agent.transcript_key.clone())
                .or_default();
        }
    }

    fn message_agent(&self) -> AgentId {
        self.root_agent_id().unwrap_or_else(|| {
            self.id
                .to_string()
                .parse()
                .expect("matching id representation")
        })
    }

    pub fn message_id(&self, index: usize) -> Option<MakimaId> {
        self.message_ids.get(index).copied()
    }
    pub fn last_message_id(&self) -> Option<MakimaId> {
        self.message_ids.last().copied()
    }
    pub fn chat_message_ids(&self, chat: Option<&str>) -> Vec<MakimaId> {
        let Some(key) = chat else {
            return self.message_ids.clone();
        };
        let Some(agent) = self.child_agent(key) else {
            return Vec::new();
        };
        self.context_events.message_ids(agent)
    }

    pub fn context_events(&self) -> &ContextEvents {
        &self.context_events
    }

    pub fn replace_context_events(&mut self, events: ContextEvents) {
        self.context_events = events;
    }

    #[cfg(test)]
    fn canonical_history_epochs(&self) -> BTreeMap<AgentId, u64> {
        self.agents
            .values()
            .filter_map(|agent| {
                let epoch = if agent.transcript_key.is_empty() {
                    self.epoch
                } else {
                    if !self.subagent_messages.contains_key(&agent.transcript_key) {
                        return None;
                    }
                    self.subagent_history_epochs
                        .get(&agent.transcript_key)
                        .copied()
                        .unwrap_or_default()
                };
                Some((agent.id, epoch))
            })
            .collect()
    }

    fn restore_loaded_history_epochs(&mut self, saved: &BTreeMap<AgentId, u64>) {
        for agent in self.agents.values() {
            if agent.transcript_key.is_empty() {
                if let Some(epoch) = saved.get(&agent.id) {
                    self.epoch = *epoch;
                }
            } else {
                let epoch = saved.get(&agent.id).copied().unwrap_or_else(next_epoch);
                self.subagent_history_epochs
                    .insert(agent.transcript_key.clone(), epoch);
                if saved.contains_key(&agent.id) {
                    self.subagent_messages
                        .entry(agent.transcript_key.clone())
                        .or_default();
                }
            }
        }
    }

    pub fn sequence_high_water(&self) -> Option<u64> {
        self.state
            .iter()
            .map(|record| record.seq)
            .chain(self.agent_revisions.iter().map(|(seq, _)| *seq))
            .chain(self.sequence_high_water)
            .max()
    }

    pub fn next_state_seq(&self) -> u64 {
        self.sequence_high_water()
            .map_or(0, |seq| seq.saturating_add(1))
    }

    pub fn root_agent_id(&self) -> Option<AgentId> {
        self.agents
            .values()
            .find(|agent| agent.parent.is_none())
            .map(|agent| agent.id)
    }

    /// The root to bind a session to that may have none yet. What such a
    /// session said is stored under an id that every load finds again.
    pub fn root_or_new(&self) -> AgentId {
        match self.root_agent_id() {
            Some(root) => root,
            None if self.context_events.is_empty() => AgentId::generate(),
            None => self.message_agent(),
        }
    }

    /// The record of the root, unless a journal at {next_seq} has it.
    fn root_bound_since(&self, next_seq: u64) -> Option<&(u64, StoredAgentRecord)> {
        let root = self.root_agent_id()?;
        self.agent_revisions
            .iter()
            .find(|(_, agent)| agent.id == root)
            .filter(|(seq, _)| *seq >= next_seq)
    }

    fn root_config(&self) -> Result<Option<StoredAgentConfig>, SessionError> {
        let mut view = self.latest_state()?;
        Ok(self.root_agent_id().and_then(|root| {
            view.scopes
                .remove(&Some(root))
                .and_then(|scope| scope.config)
        }))
    }

    fn header_cache(&self) -> Result<(ModelId, String), SessionError> {
        Ok(self.root_config()?.map_or_else(
            || (self.model.clone(), self.cwd.clone()),
            |config| (config.model, config.cwd),
        ))
    }

    fn seed_root_and_rules(&mut self) -> AgentId {
        let root = AgentId::generate();
        let seq = self.next_state_seq();
        self.agent_revisions.push((seq, root_record(root, seq)));
        self.state.push(StoredStateRecord {
            seq: seq + 1,
            agent: None,
            generation: 0,
            change: StateChange::Rules {
                rules: self.meta.session_rules.clone(),
                yolo: self.meta.yolo,
            },
        });
        self.agents = latest_agents(&self.agent_revisions);
        root
    }

    fn migrate_legacy_children(
        &mut self,
        LegacyChildren {
            subagents,
            subagent_conversations,
        }: LegacyChildren,
        messages: Vec<(LegacyChildMessage<M>, serde_json::Value)>,
        posts: Vec<LegacyPost>,
    ) {
        let root = self.seed_root_and_rules();
        let mut seq = self.next_state_seq();
        let mut keys = HashMap::new();
        let mut ids = HashMap::new();
        for child in &subagents {
            *keys.entry(child.tool_use_id.as_str()).or_insert(0usize) += 1;
            if let Some(id) = child.agent_id.as_deref() {
                *ids.entry(id).or_insert(0usize) += 1;
            }
        }
        let mut unavailable = HashSet::new();
        for (key, child) in subagents
            .iter()
            .map(|child| (child.tool_use_id.as_str(), Some(child)))
            .chain(
                messages
                    .iter()
                    .map(|(message, _)| message.sub.as_str())
                    .filter(|key| !keys.contains_key(key))
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .map(|key| (key, None)),
            )
        {
            let id = AgentId::generate();
            if child.is_some_and(|child| {
                child.ambiguous
                    || keys[key] > 1
                    || child.agent_id.as_deref().is_some_and(|id| ids[id] > 1)
            }) {
                unavailable.insert(key.to_owned());
            }
            self.agent_revisions.push((
                seq,
                StoredAgentRecord {
                    id,
                    parent: Some(root),
                    depth: 1,
                    transcript_key: key.to_owned(),
                    lifecycle: StoredAgentLifecycle::Closed,
                    ancestry_unknown: true,
                    label: child.map(|child| child.name.clone()),
                    spawned_by_tool_use_id: child.map(|child| child.tool_use_id.clone()),
                    spec: None,
                    restorable: Err(LEGACY_CHILD_UNRESTORABLE.to_owned()),
                    usage: StoredTokenUsage::default(),
                    created_seq: seq,
                    updated_seq: seq,
                    legacy: true,
                },
            ));
            seq += 1;
            if let Some(child) = child
                && let Some(model) = child
                    .model
                    .as_deref()
                    .and_then(|text| legacy_models::parse(text).ok())
            {
                self.state.push(StoredStateRecord {
                    seq,
                    agent: Some(id),
                    generation: 0,
                    change: StateChange::Config(StoredAgentConfig {
                        cwd: self.cwd.clone(),
                        model,
                        thinking: child.thinking,
                        fast: child.fast,
                        workflow: false,
                        compaction: None,
                        options: StoredOptions::default(),
                        mode: StoredModeSnapshot {
                            id: "build".into(),
                            label: "Build".into(),
                            system_prompt: None,
                            restrict_write_to: None,
                            tools: None,
                        },
                    }),
                });
                seq += 1;
            }
        }
        self.agents = latest_agents(&self.agent_revisions);
        let mut agents = HashMap::new();
        for record in self
            .agents
            .values()
            .filter(|record| record.parent == Some(root))
        {
            agents
                .entry(record.transcript_key.as_str())
                .or_insert(record.id);
        }
        let mut projected: HashMap<String, Vec<M>> = HashMap::new();
        for (message, data) in messages {
            let agent = agents[message.sub.as_str()];
            self.context_events.push_back(Arc::new(serde_json::json!({
                "t": "msg", "agent": agent, "id": MakimaId::generate(), "d": data,
            })));
            projected
                .entry(message.sub)
                .or_default()
                .push(message.message);
        }
        self.subagent_messages.extend(
            projected
                .into_iter()
                .map(|(key, messages)| (key, Arc::new(messages))),
        );
        for (key, conversation) in subagent_conversations {
            if let Some(agent) = agents.get(key.as_str()) {
                self.context_events.push_back(Arc::new(serde_json::json!({
                    "t": "history", "agent": agent, "compacted": false,
                    "conversation": ConversationState::new(conversation),
                })));
            }
        }
        for LegacyPost {
            chat,
            after_message,
            mut post,
        } in posts
        {
            let agent = match chat.as_deref() {
                None => None,
                Some(key) => {
                    let Some(&agent) = agents.get(key) else {
                        continue;
                    };
                    Some(agent)
                }
            };
            let after_message = match after_message {
                Some(LegacyPostAnchor::Id(id)) => Some(id),
                Some(LegacyPostAnchor::Position(position)) => {
                    position.checked_sub(1).and_then(|index| match agent {
                        None => self.message_id(index),
                        Some(agent) => self.context_events.message_ids(agent).get(index).copied(),
                    })
                }
                None => None,
            };
            post.agent = post
                .agent
                .as_deref()
                .filter(|key| !unavailable.contains(*key))
                .and_then(|key| agents.get(key))
                .map(ToString::to_string);
            self.posts.push(StoredPost {
                agent,
                after_message,
                post,
            });
        }
    }

    fn migrate_legacy_plan(&mut self, legacy: LegacyPlan) -> Result<(), SessionError> {
        let view = self.latest_state()?;
        let plugins = view.scopes.get(&None).map(|scope| &scope.plugins);
        if plugins.is_some_and(|plugins| plugins.contains_key(PLAN_STATE_KEY)) {
            return Ok(());
        }
        let entry = match plugins.and_then(|plugins| plugins.get(LEGACY_PLAN_SLOT)) {
            Some(stored) => stored.value.as_ref().and_then(|value| {
                let path = value.get("path")?.as_str()?;
                Some(PlanEntry {
                    path: PathBuf::from(path),
                    written: value
                        .get("written")
                        .and_then(serde_json::Value::as_bool)
                        .unwrap_or(false),
                    approved: None,
                    staged_model: None,
                    model_picked: false,
                })
            }),
            None => legacy.plan_path.map(|path| PlanEntry {
                path,
                written: legacy.plan_written,
                approved: None,
                staged_model: None,
                model_picked: false,
            }),
        };
        let Some(entry) = entry else {
            return Ok(());
        };
        let root = match self.root_agent_id() {
            Some(root) => root,
            None => {
                let root = AgentId::generate();
                let seq = self.next_state_seq();
                self.agent_revisions.push((seq, root_record(root, seq)));
                self.agents = latest_agents(&self.agent_revisions);
                self.legacy_root_unpublished = true;
                root
            }
        };
        let value =
            serde_json::to_value(PlanSlot::from([(root, entry)])).map_err(StorageError::from)?;
        self.state.push(StoredStateRecord {
            seq: self.next_state_seq(),
            agent: None,
            generation: 0,
            change: StateChange::Plugin {
                key: PLAN_STATE_KEY.to_owned(),
                version: PLAN_STATE_VERSION,
                value: Some(value),
            },
        });
        self.latest_state()?;
        Ok(())
    }

    pub fn state(&self) -> &[StoredStateRecord] {
        &self.state
    }

    pub fn agent_revisions(&self) -> &[(u64, StoredAgentRecord)] {
        &self.agent_revisions
    }

    pub fn agents(&self) -> &BTreeMap<AgentId, StoredAgentRecord> {
        &self.agents
    }

    pub fn parent(&self) -> Option<&ParentLink> {
        self.parent.as_ref()
    }

    pub fn latest_state(&self) -> Result<SessionStateView, SessionError> {
        SessionStateView::fold(&self.state, &self.agent_revisions)
            .map_err(SessionError::InvalidState)
    }
}

impl<M, U, T> Session<M, U, T>
where
    M: Serialize + DeserializeOwned + Clone,
    U: Serialize + DeserializeOwned + Default,
    T: Serialize + DeserializeOwned,
{
    pub fn new(model: ModelId, cwd: &str) -> Self {
        let now = now_epoch();
        Self {
            id: MakimaId::generate(),
            title: DEFAULT_TITLE.into(),
            title_set: false,
            cwd: cwd.into(),
            model,
            messages: Arc::default(),
            message_ids: Vec::new(),
            context_events: ContextEvents::default(),
            history_error: None,
            token_usage: U::default(),
            calls: SavedCalls::default(),
            subagent_messages: HashMap::new(),
            subagent_history_epochs: HashMap::new(),
            posts: Vec::new(),
            state: Vec::new(),
            sequence_high_water: None,
            agent_revisions: Vec::new(),
            agents: BTreeMap::new(),
            legacy_root_unpublished: false,
            legacy_config: None,
            legacy_queue: Vec::new(),
            parent: None,
            features: BTreeSet::new(),
            usage_by_model: HashMap::new(),
            meta: SessionMeta {
                mode: Some(StoredMode::Build),
                ..Default::default()
            },
            created_at: now,
            updated_at: now,
            revision: 0,
            content_revision: 0,
            epoch: next_epoch(),
            rewrites: 0,
            checkpoint_required: Arc::new(AtomicBool::new(false)),
            header_only: false,
            loaded_bytes: 0,
        }
    }

    pub fn checkpoint_required(&self) -> bool {
        self.checkpoint_required.load(Ordering::Acquire)
    }

    fn rebind_message_agent(&mut self, id: AgentId) {
        let previous = self.message_agent();
        let previous_value = serde_json::json!(previous);
        self.context_events.rewrite(|event| {
            if event["agent"] == previous_value {
                Arc::make_mut(event)["agent"] = serde_json::json!(id);
            }
        });
        for stored in &mut self.posts {
            if stored.agent == Some(previous) {
                stored.agent = Some(id);
            }
        }
    }

    pub fn bind_root_id(&mut self, id: AgentId) -> Result<(), SessionError> {
        let Some(previous) = self.root_agent_id() else {
            self.rebind_message_agent(id);
            self.push_agent_revision(
                self.next_state_seq(),
                root_record(id, self.next_state_seq()),
            );
            self.legacy_root_unpublished = false;
            return Ok(());
        };
        if previous == id {
            return Ok(());
        }
        if !self.legacy_root_unpublished
            || self.agents.contains_key(&id)
            || self
                .agent_revisions
                .iter()
                .any(|(_, agent)| agent.id == previous && agent.spec.is_some())
        {
            return Err(SessionError::RootIdMismatch {
                stored_id: previous,
                given_id: id,
            });
        }
        self.latest_state()?;
        self.rebind_message_agent(id);
        for (_, agent) in &mut self.agent_revisions {
            if agent.id == previous {
                agent.id = id;
            }
            if agent.parent == Some(previous) {
                agent.parent = Some(id);
            }
        }
        for record in &mut self.state {
            if record.agent == Some(previous) {
                record.agent = Some(id);
            }
            match &mut record.change {
                StateChange::Plugin {
                    key,
                    value: Some(serde_json::Value::Object(entries)),
                    ..
                } if record.agent.is_none() && key == PLAN_STATE_KEY => {
                    if let Some(entry) = entries.remove(&previous.to_string()) {
                        entries.insert(id.to_string(), entry);
                    }
                }
                StateChange::Turn { result, .. } => rekey_result(result, previous, id),
                StateChange::Delivery {
                    id: delivery_id,
                    op,
                } => {
                    if delivery_id.0 == previous {
                        delivery_id.0 = id;
                    }
                    if let StoredDeliveryOp::Queued(delivery) = op {
                        rekey_result(&mut delivery.result, previous, id);
                    }
                }
                _ => {}
            }
        }
        self.agents = latest_agents(&self.agent_revisions);
        self.legacy_root_unpublished = false;
        self.rewrite();
        Ok(())
    }

    /// The root's queued prompts a v2 or v3 log kept, oldest first. They stay
    /// until taken: the caller records them as state before the log is
    /// rewritten, since the rewrite carries no queue of its own.
    pub fn take_legacy_queue(&mut self) -> Vec<String> {
        mem::take(&mut self.legacy_queue)
    }

    pub fn legacy_queue(&self) -> &[String] {
        &self.legacy_queue
    }

    pub fn resolve_legacy_mode(
        &mut self,
        snapshot: StoredModeSnapshot,
    ) -> Result<(), SessionError> {
        let legacy = self
            .legacy_config
            .clone()
            .unwrap_or_else(|| LegacyConfig::from_meta(&self.meta));
        let mut values = legacy.session_options;
        self.resolve_legacy_config(StoredAgentConfig {
            cwd: self.cwd.clone(),
            model: self.model.clone(),
            thinking: legacy.thinking,
            fast: legacy.fast,
            workflow: legacy.workflow,
            compaction: None,
            mode: snapshot,
            options: StoredOptions {
                pending_fast_model: values
                    .remove(legacy_models::PENDING_FAST_MODEL_OPTION)
                    .and_then(|text| legacy_models::parse(&text).ok()),
                values,
            },
        })
    }

    pub fn resolve_legacy_config(&mut self, config: StoredAgentConfig) -> Result<(), SessionError> {
        let view = self.latest_state()?;
        if self.root_agent_id().is_some_and(|root| {
            view.scopes
                .get(&Some(root))
                .is_some_and(|scope| scope.config.is_some())
        }) {
            return Ok(());
        }
        if self.root_agent_id().is_none() {
            self.seed_root_and_rules();
        }
        let root = self.root_agent_id();
        self.push_state(StoredStateRecord {
            seq: self.next_state_seq(),
            agent: root,
            generation: 0,
            change: StateChange::Config(config),
        });
        Ok(())
    }

    pub fn replace_authoritative(&mut self, mut replacement: Self) -> Result<(), SessionError> {
        if self.id != replacement.id {
            return Err(SessionError::IdMismatch {
                log_id: self.id,
                given_id: replacement.id,
            });
        }
        replacement.latest_state()?;
        if replacement.checkpoint_required() {
            self.checkpoint_required.store(true, Ordering::Release);
        }
        replacement.checkpoint_required = Arc::clone(&self.checkpoint_required);
        replacement.sequence_high_water = self
            .sequence_high_water()
            .max(replacement.sequence_high_water());
        replacement.revision = self.revision;
        replacement.content_revision = self.content_revision;
        replacement.rewrites = self.rewrites;
        let removed_keys: BTreeSet<_> = self
            .subagent_history_epochs
            .keys()
            .chain(self.subagent_messages.keys())
            .chain(replacement.subagent_history_epochs.keys())
            .filter(|key| !replacement.subagent_messages.contains_key(*key))
            .cloned()
            .collect();
        for key in removed_keys {
            replacement
                .subagent_history_epochs
                .insert(key, next_epoch());
        }
        replacement.created_at = self.created_at;
        replacement.rewrite();
        *self = replacement;
        Ok(())
    }

    pub fn push_state(&mut self, record: StoredStateRecord) {
        let reorders = self
            .state
            .iter()
            .map(|record| record.seq)
            .chain(self.agent_revisions.iter().map(|(seq, _)| *seq))
            .any(|seq| seq >= record.seq);
        self.state.push(record);
        if reorders {
            self.rewrite();
        } else {
            self.touch();
        }
    }

    pub fn replace_state(&mut self, state: Vec<StoredStateRecord>) {
        self.sequence_high_water = self.sequence_high_water();
        if self.state != state {
            self.state = state;
            self.rewrite();
        }
    }

    pub fn push_agent_revision(&mut self, seq: u64, record: StoredAgentRecord) {
        let reorders = self.state.iter().any(|record| record.seq >= seq)
            || self.agent_revisions.iter().any(|(saved, _)| *saved >= seq);
        self.agent_revisions.push((seq, record));
        self.agents = latest_agents(&self.agent_revisions);
        self.ensure_child_histories();
        if reorders {
            self.rewrite();
        } else {
            self.touch();
        }
    }

    pub fn replace_agent_revisions(&mut self, revisions: Vec<(u64, StoredAgentRecord)>) {
        self.sequence_high_water = self.sequence_high_water();
        if self.agent_revisions != revisions {
            self.agents = latest_agents(&revisions);
            let keys: HashSet<_> = self
                .agents
                .values()
                .filter(|agent| agent.parent.is_some())
                .map(|agent| agent.transcript_key.as_str())
                .collect();
            self.subagent_messages
                .retain(|key, _| keys.contains(key.as_str()));
            self.ensure_child_histories();
            self.agent_revisions = revisions;
            self.rewrite();
        }
    }

    pub fn set_parent(&mut self, parent: Option<ParentLink>) {
        if self.parent != parent {
            self.parent = parent;
            self.rewrite();
        }
    }

    pub fn messages(&self) -> &[M] {
        &self.messages
    }

    pub fn history_identity(&self) -> HistoryIdentity {
        HistoryIdentity {
            epoch: self.epoch,
            len: self.messages.len(),
        }
    }

    pub fn history_snapshot(&self) -> HistorySnapshot<M> {
        HistorySnapshot {
            epoch: self.epoch,
            compacted: self.meta.compacted,
            conversation: self.meta.conversation.clone(),
            messages: Arc::clone(&self.messages),
            ids: Arc::new(self.message_ids.clone()),
            covered: None,
            retained: Arc::default(),
        }
    }

    pub fn calls(&self) -> &SavedCalls<T> {
        &self.calls
    }

    pub fn subagent_messages(&self) -> &HashMap<String, Arc<Vec<M>>> {
        &self.subagent_messages
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn content_revision(&self) -> u64 {
        self.content_revision
    }

    fn touch(&mut self) {
        self.content_revision += 1;
        self.updated_at = now_epoch();
        self.revision += 1;
    }

    fn rewrite(&mut self) {
        self.rewrites += 1;
        self.touch();
    }

    fn rewrite_messages(&mut self) {
        self.epoch = next_epoch();
        self.rewrite();
    }

    fn record_history(&mut self, messages: &[M]) {
        let previous = self
            .messages
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<_>, _>>();
        let next = messages
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<_>, _>>();
        let (previous, next) = match (previous, next) {
            (Ok(previous), Ok(next)) => (previous, next),
            (Err(error), _) | (_, Err(error)) => {
                self.history_error = Some(error.to_string());
                return;
            }
        };
        let prefix = previous.len() <= next.len() && previous == next[..previous.len()];
        if prefix {
            for value in &next[previous.len()..] {
                let id = MakimaId::generate();
                self.message_ids.push(id);
                self.context_events.push_back(Arc::new(serde_json::json!({"t":"msg", "id": id, "agent":self.message_agent(), "d":value})));
            }
        } else {
            let covered = self.last_message_id();
            self.message_ids = next.iter().map(|_| MakimaId::generate()).collect();
            self.context_events.push_back(Arc::new(serde_json::json!({"t":"compaction", "agent":self.message_agent(), "messages": next, "ids": self.message_ids, "covered": covered})));
        }
    }

    pub fn fork(&mut self, target: Option<MakimaId>, note: String) -> Result<(), SessionError> {
        let conversation = ConversationState::fresh(None);
        let event = serde_json::to_value(SessionRecord::<M, U, T>::Fork {
            agent: self.message_agent(),
            target,
            note_id: MakimaId::generate(),
            note,
            conversation: conversation.clone(),
            input_draft: None,
            cleared_turns: Vec::new(),
        })
        .map_err(StorageError::from)?;
        let mut events = self.context_events.clone();
        events.push_back(Arc::new(event));
        let (ids, messages) = context_messages(&events, self.message_agent())?;
        self.context_events = events;
        self.message_ids = ids;
        self.messages = Arc::new(messages);
        self.meta.compacted = false;
        self.meta.conversation = Some(conversation);
        self.rewrite_messages();
        Ok(())
    }

    pub fn push_message(&mut self, msg: M) {
        let id = MakimaId::generate();
        match serde_json::to_value(&msg) {
            Ok(d) => self.context_events.push_back(Arc::new(
                serde_json::json!({"t":"msg", "id":id, "agent":self.message_agent(), "d":d}),
            )),
            Err(error) => self.history_error = Some(error.to_string()),
        }
        self.message_ids.push(id);
        Arc::make_mut(&mut self.messages).push(msg);
        self.touch();
    }

    pub fn replace_messages(&mut self, messages: Vec<M>) {
        self.replace_shared_messages(Arc::new(messages));
    }

    pub fn replace_shared_messages(&mut self, messages: Arc<Vec<M>>) {
        self.record_history(&messages);
        self.messages = messages;
        self.rewrite_messages();
    }

    pub fn truncate_messages(&mut self, len: usize) {
        if len >= self.messages.len() {
            return;
        }
        let messages = self.messages[..len].to_vec();
        self.record_history(&messages);
        Arc::make_mut(&mut self.messages).truncate(len);
        self.rewrite_messages();
    }

    /// Adopting a producer's snapshot inherits its run token, so the log's
    /// cursors survive exactly when the snapshot was an append.
    pub fn adopt_history(&mut self, snapshot: &HistorySnapshot<M>) {
        let agent = self.message_agent();
        let previous = self.message_ids.clone();
        self.record_snapshot(agent, &previous, self.epoch == snapshot.epoch, snapshot);
        self.message_ids = snapshot.ids.as_ref().clone();
        self.messages = Arc::clone(&snapshot.messages);
        self.epoch = snapshot.epoch;
        self.meta.compacted = snapshot.compacted;
        self.meta.conversation = snapshot.conversation.clone();
        self.touch();
    }

    pub fn apply_call(&mut self, id: &str, op: CallOp<T>) {
        self.calls.apply(id, op);
        self.touch();
    }

    /// Applies the journal's calls to the in-memory projection.
    pub fn replace_calls(&mut self, calls: SavedCalls<T>) {
        self.calls = calls;
    }

    pub fn subagent_history_snapshot(&self, id: &str) -> Option<HistorySnapshot<M>> {
        self.subagent_messages.get(id).map(|messages| {
            let agent = self.child_agent(id);
            let history = agent.and_then(|agent| {
                self.context_events
                    .of(agent)
                    .rfind(|event| matches!(event["t"].as_str(), Some("history" | "fork")))
            });
            HistorySnapshot {
                epoch: self
                    .subagent_history_epochs
                    .get(id)
                    .copied()
                    .unwrap_or_default(),
                compacted: history
                    .is_some_and(|event| event["compacted"].as_bool().unwrap_or_default()),
                conversation: history.and_then(|event| {
                    serde_json::from_value(event["conversation"].clone())
                        .ok()
                        .flatten()
                }),
                messages: Arc::clone(messages),
                ids: Arc::new(self.chat_message_ids(Some(id))),
                covered: None,
                retained: Arc::default(),
            }
        })
    }

    /// Projects history only for registered children, rejecting superseded epochs.
    pub fn adopt_subagent_history(&mut self, id: String, snapshot: &HistorySnapshot<M>) -> bool {
        if self
            .subagent_history_epochs
            .get(&id)
            .is_some_and(|epoch| *epoch > snapshot.epoch)
        {
            return false;
        }
        let Some(agent) = self.child_agent(&id) else {
            return false;
        };
        let previous = self.context_events.message_ids(agent);
        let same_epoch = self.subagent_history_epochs.get(&id) == Some(&snapshot.epoch);
        self.record_snapshot(agent, &previous, same_epoch, snapshot);
        self.subagent_history_epochs
            .insert(id.clone(), snapshot.epoch);
        if self
            .subagent_messages
            .insert(id, Arc::clone(&snapshot.messages))
            .is_some()
        {
            self.rewrite();
        } else {
            self.touch();
        }
        true
    }

    pub fn replace_journal_histories(&mut self, histories: &BTreeMap<AgentId, HistorySnapshot<M>>) {
        let epoch = next_epoch();
        self.epoch = epoch;
        self.subagent_history_epochs
            .values_mut()
            .for_each(|saved| *saved = epoch);
        for key in self.subagent_messages.keys() {
            self.subagent_history_epochs.insert(key.clone(), epoch);
        }
        self.meta.compacted = false;
        self.meta.conversation = None;
        for (agent, history) in histories {
            let Some(record) = self.agents.get(agent).cloned() else {
                continue;
            };
            if record.transcript_key.is_empty() {
                self.adopt_history(history);
            } else {
                let key = record.transcript_key.clone();
                self.subagent_history_epochs
                    .insert(key.clone(), history.epoch);
                self.adopt_subagent_history(key, history);
            }
        }
        self.rewrite();
    }

    fn record_snapshot(
        &mut self,
        agent: AgentId,
        previous: &[MakimaId],
        same_epoch: bool,
        snapshot: &HistorySnapshot<M>,
    ) {
        let append = same_epoch && snapshot.ids.starts_with(previous);
        let result = if append {
            snapshot
                .messages
                .iter()
                .zip(snapshot.ids.iter())
                .skip(previous.len())
                .map(|(message, id)| {
                    serde_json::to_value(SessionRecord::<&M, U, T>::Msg {
                        id: *id,
                        agent,
                        d: message,
                    })
                })
                .collect::<Result<Vec<_>, _>>()
        } else {
            serde_json::to_value(SessionRecord::<&M, U, T>::Compaction {
                agent,
                messages: snapshot.messages.iter().collect(),
                ids: snapshot.ids.as_ref().clone(),
                covered: snapshot.covered.or_else(|| previous.last().copied()),
                retained: snapshot.retained.as_ref().clone(),
            })
            .map(|record| vec![record])
        };
        match result {
            Ok(records) => {
                for record in records {
                    self.context_events.push_back(Arc::new(record));
                }
                match serde_json::to_value(SessionRecord::<M, U, T>::History {
                    agent,
                    compacted: snapshot.compacted,
                    conversation: snapshot.conversation.clone(),
                }) {
                    Ok(record) => self.context_events.push_back(Arc::new(record)),
                    Err(error) => self.history_error = Some(error.to_string()),
                }
            }
            Err(error) => self.history_error = Some(error.to_string()),
        }
    }

    #[cfg(test)]
    fn set_subagent_messages(&mut self, id: String, messages: Vec<M>)
    where
        M: PartialEq,
    {
        let mut snapshot = HistorySnapshot::new(messages);
        if let Some(previous) = self.subagent_history_snapshot(&id)
            && snapshot.messages.starts_with(&previous.messages)
        {
            snapshot.epoch = previous.epoch;
            Arc::make_mut(&mut snapshot.ids)[..previous.ids.len()].copy_from_slice(&previous.ids);
        }
        assert!(self.adopt_subagent_history(id, &snapshot));
    }

    pub fn posts(&self) -> &[StoredPost] {
        &self.posts
    }

    pub fn push_post(&mut self, post: StoredPost) {
        self.posts.push(post);
        self.touch();
    }

    /// Applies the journal's posts to the in-memory projection.
    pub fn replace_posts(&mut self, posts: Vec<StoredPost>) {
        self.posts = posts;
    }

    pub fn usage_by_model(&self) -> &HashMap<ModelId, StoredTokenUsage> {
        &self.usage_by_model
    }

    /// For settling costs on load; every other write goes through
    /// [`Self::add_model_usage`].
    pub fn usage_by_model_mut(&mut self) -> &mut HashMap<ModelId, StoredTokenUsage> {
        self.touch();
        &mut self.usage_by_model
    }

    pub fn title_is_default(&self) -> bool {
        !self.title_set && self.title == DEFAULT_TITLE
    }

    pub fn set_title(&mut self, title: String) {
        if self.title == title && !self.title_is_default() {
            return;
        }
        self.title = title;
        self.title_set = true;
        self.touch();
    }

    pub fn set_cwd(&mut self, cwd: String) {
        if self.cwd == cwd {
            return;
        }
        self.cwd = cwd;
        self.rewrite();
    }

    pub fn set_model(&mut self, model: ModelId) {
        if self.model == model {
            return;
        }
        self.model = model;
        self.rewrite();
    }

    pub fn add_model_usage(&mut self, model: &ModelId, usage: StoredTokenUsage) {
        *self.usage_by_model.entry(model.clone()).or_default() += usage;
        self.touch();
    }

    /// Writes a complete fixture, replacing what the store holds for this
    /// session. Runtime persistence uses the agent's session writer.
    #[cfg(debug_assertions)]
    pub fn save(&mut self, dir: &StateDir) -> Result<(), SessionError> {
        let mut bytes = Vec::new();
        write_full_session(&mut bytes, self)?;
        let records = journal_records(&bytes)?;
        let head = new_session(self)?;
        let store = dir.store()?;
        let id = self.id.to_string();
        let replace = |lease: &LeaseToken| -> Result<(), StoreError> {
            if store.journal_head(&id)?.is_some() {
                store.delete_session(&id, Some(lease))?;
                store.claim(&id, lease.pid, Some(lease))?;
            }
            store.publish_session(lease, head, 0, records).map(drop)
        };
        match session_lock::held(dir, &self.id) {
            Some(lease) => replace(&lease)?,
            None => {
                let lease = store
                    .claim(&id, std::process::id(), None)?
                    .ok_or(SessionError::OpenElsewhere)?;
                let replaced = replace(&lease);
                store.release(&lease)?;
                replaced?;
            }
        }
        self.checkpoint_required.store(true, Ordering::Release);
        Ok(())
    }

    /// Blocks on the store.
    pub fn load(id: MakimaId, dir: &StateDir) -> Result<Self, SessionError> {
        let records = dir
            .store()?
            .load_all(&id.to_string())
            .map_err(session_error)?;
        // Decodes the same image payload once per record that mentions it.
        let _intern = makima_domain::intern::Scope::enter();
        let mut session: Self = load_records(
            records.iter().map(|record| record.payload.as_bytes()),
            &format!("{DB_SESSION_PREFIX}{id}"),
        )?;
        session.title = normalize_title(&session.title);
        session.loaded_bytes = records.iter().map(|record| record.payload.len()).sum();
        Ok(session)
    }

    /// Stands for the stored session where only its id, model and working
    /// directory matter, with those three as a full load sets them and
    /// nothing else. Opening it loads the session under its lease; it is
    /// never written. Blocks on the store.
    pub fn load_header(id: MakimaId, dir: &StateDir) -> Result<Self, SessionError> {
        let Some(header) = header::read(&*dir.store()?, &id.to_string())? else {
            return Self::load(id, dir);
        };
        let mut session = Self::new(header.model, &header.cwd);
        session.id = id;
        session.header_only = true;
        session.checkpoint_required.store(true, Ordering::Release);
        Ok(session)
    }

    /// Fails as the full load of a session from [`Self::load_header`] would,
    /// for a caller that must know before it opens the session. Holds one page
    /// of the log at a time, unless only a full load can tell. Blocks on the
    /// store.
    pub fn check(&self, dir: &StateDir) -> Result<(), SessionError> {
        if !self.header_only || check::pages_load::<M, U, T>(&*dir.store()?, &self.id.to_string())?
        {
            return Ok(());
        }
        Self::load(self.id, dir).map(drop)
    }

    /// Whether this came from [`Self::load_header`], without its history.
    pub fn is_header_only(&self) -> bool {
        self.header_only
    }

    /// Newest first. Blocks on the store.
    pub fn list(cwd: &str, dir: &StateDir) -> Result<Vec<SessionSummary>, SessionError> {
        Self::list_where(Some(CwdKey::new(cwd)), dir)
    }

    /// Newest first. Blocks on the store.
    pub fn list_all(dir: &StateDir) -> Result<Vec<SessionSummary>, SessionError> {
        Self::list_where(None, dir)
    }

    fn list_where(
        cwd: Option<CwdKey>,
        dir: &StateDir,
    ) -> Result<Vec<SessionSummary>, SessionError> {
        let filter = ListFilter {
            cwd,
            own_tokens: session_lock::held_tokens(dir),
        };
        dir.store()?.list(&filter).map_err(session_error)
    }

    /// Blocks on the store.
    pub fn latest_id(cwd: &str, dir: &StateDir) -> Result<Option<MakimaId>, SessionError> {
        let Some(id) = dir.store()?.latest(&CwdKey::new(cwd))? else {
            return Ok(None);
        };
        Ok(Some(id.parse().map_err(|error| {
            StorageError::NotFound(format!("{id}: {error}"))
        })?))
    }

    /// Refused while another owner holds the session. Blocks on the store.
    pub fn delete(id: MakimaId, dir: &StateDir) -> Result<(), SessionError> {
        dir.store()?
            .delete_session(&id.to_string(), session_lock::held(dir, &id).as_ref())
            .map_err(session_error)?;
        if let Err(error) = client_sessions::forget(dir, id) {
            warn!(%id, %error, "a client that kept the deleted session will find it empty");
        }
        Ok(())
    }
}

/// Usage per model, written as a list because a [`ModelId`] is no map key.
mod usage_entries {
    use super::{HashMap, ModelId, StoredTokenUsage};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize)]
    struct EntryRef<'a> {
        #[serde(flatten)]
        model: &'a ModelId,
        #[serde(flatten)]
        usage: &'a StoredTokenUsage,
    }

    #[derive(Deserialize)]
    struct Entry {
        #[serde(flatten)]
        model: ModelId,
        #[serde(flatten)]
        usage: StoredTokenUsage,
    }

    pub(super) fn serialize<S: Serializer>(
        by_model: &HashMap<ModelId, StoredTokenUsage>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut entries: Vec<_> = by_model
            .iter()
            .map(|(model, usage)| EntryRef { model, usage })
            .collect();
        entries.sort_by(|left, right| left.model.cmp(right.model));
        entries.serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<HashMap<ModelId, StoredTokenUsage>, D::Error> {
        Ok(Vec::<Entry>::deserialize(deserializer)?
            .into_iter()
            .map(|entry| (entry.model, entry.usage))
            .collect())
    }
}

mod check;
mod header;
pub(crate) mod legacy_models;
#[cfg(test)]
mod tests;
