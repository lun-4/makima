//! Session persistence with append-only JSONL log format.
//!
//! Each session is stored as `{id}.jsonl`, one JSON record per line. An incomplete
//! final line is ignored on load and truncated before append. Complete records,
//! including replaced contexts, remain in the log.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, ErrorKind, Write};
#[cfg(windows)]
use std::os::windows::{fs::MetadataExt, io::AsRawHandle};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::UNIX_EPOCH;

use tempfile::NamedTempFile;
use tracing::warn;
#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_TEMPORARY, FILE_BASIC_INFO, FileBasicInfo,
    SetFileInformationByHandle,
};

use crate::conversation::ConversationState;
use crate::id::{AgentId, MakimaId, TurnId};
use crate::offload_cleanup::Root;
use crate::plans::{PLAN_STATE_KEY, PLAN_STATE_VERSION, PlanEntry, PlanSlot};
use crate::session_state::{
    ParentLink, SessionStateView, StateChange, StateFoldError, StoredAgentConfig,
    StoredAgentLifecycle, StoredAgentRecord, StoredDeliveryOp, StoredModeSnapshot,
    StoredStateRecord, StoredTurnResult,
};
use makima_domain::TokenUsage;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use makima_domain::{Post, StoredThinking};

use crate::{
    StateDir, StorageError, atomic_destination, atomic_write, now_epoch, session_lock,
    sync_directory,
};

const LOG_FORMAT_VERSION: u32 = 3;
const LEGACY_LOG_FORMAT_VERSION: u32 = 2;
const LEGACY_CHILD_UNRESTORABLE: &str = "legacy child has no stored spawn specification";
const LEGACY_PLAN_SLOT: &str = "makima.plan";
pub const SESSIONS_DIR: &str = "sessions";
const CWD_INDEX_FILE: &str = "cwd_latest.json";
const SCAN_CACHE_FILE: &str = "scan_cache.json";
const SCAN_CACHE_VERSION: u32 = 4;
#[cfg(test)]
const TAIL_BUF: u64 = 4096;
pub const DEFAULT_TITLE: &str = "New session";
const MAX_TITLE_LEN: usize = 60;
const FILE_CHANGED_UNDERNEATH: &str = "file changed underneath";
/// Original v2 logs retained during one-time migration.
const ARCHIVE_DIR: &str = "archive";
/// Full tool output saved instead of being cut, as `offload/<id>/`. It goes
/// with the session, so references to it in the history stay valid.
pub const OFFLOAD_DIR: &str = "offload";
const MSG_PREFIX: &[u8] = br#"{"t":"msg""#;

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
    #[error(
        "session log {path} line {line} holds a record this makima cannot read ({reason}); \
         the session is not loaded so that saving it cannot drop that record"
    )]
    UnreadableRecord {
        path: String,
        line: usize,
        reason: String,
    },
}

/// Per-model token breakdown entry. Mirrors the four usage counters tracked by
/// the active provider; kept storage-local to avoid a circular dependency on
/// `makima-providers`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct StoredTokenUsage {
    #[serde(default)]
    pub input: u32,
    #[serde(default)]
    pub output: u32,
    #[serde(default)]
    pub cache_creation: u32,
    #[serde(default)]
    pub cache_read: u32,
    /// What the turns billed, in USD. Prices move (some providers by the hour),
    /// so re-pricing these counters later would be fiction. `None` on unpriced
    /// models, and on entries written before we recorded it until the next load
    /// settles an estimate into them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
}

impl StoredTokenUsage {
    pub fn total_input(&self) -> u32 {
        self.input
            .saturating_add(self.cache_read)
            .saturating_add(self.cache_creation)
    }

    pub fn total(&self) -> u32 {
        self.total_input().saturating_add(self.output)
    }
}

impl std::ops::AddAssign for StoredTokenUsage {
    fn add_assign(&mut self, rhs: Self) {
        self.input = self.input.saturating_add(rhs.input);
        self.output = self.output.saturating_add(rhs.output);
        self.cache_creation = self.cache_creation.saturating_add(rhs.cache_creation);
        self.cache_read = self.cache_read.saturating_add(rhs.cache_read);
        add_cost(&mut self.cost, rhs.cost);
    }
}

/// The one way costs are summed, re-exported by `makima-providers` so every
/// running total agrees: `None` until the first priced turn shows up, and from
/// there it only grows.
pub fn add_cost(total: &mut Option<f64>, addend: Option<f64>) {
    if let Some(addend) = addend {
        *total = Some(total.unwrap_or_default() + addend);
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
    pub model: String,
    messages: Arc<Vec<M>>,
    message_ids: Vec<MakimaId>,
    context_events: Vec<serde_json::Value>,
    history_error: Option<String>,
    pub token_usage: U,
    tool_outputs: HashMap<String, Arc<T>>,
    subagent_messages: HashMap<String, Arc<Vec<M>>>,
    subagent_history_epochs: HashMap<String, u64>,
    posts: Vec<StoredPost>,
    state: Vec<StoredStateRecord>,
    sequence_high_water: Option<u64>,
    agent_revisions: Vec<(u64, StoredAgentRecord)>,
    agents: BTreeMap<AgentId, StoredAgentRecord>,
    legacy_root_unpublished: bool,
    legacy_config: Option<LegacyConfig>,
    parent: Option<ParentLink>,
    features: BTreeSet<String>,
    usage_by_model: HashMap<String, StoredTokenUsage>,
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
}

#[derive(Serialize)]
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

pub const PREFS_FILE: &str = "prefs.json";

pub fn read_prefs(state_dir: &StateDir) -> Prefs {
    let path = state_dir.path().join(PREFS_FILE);
    fs::read_to_string(&path)
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default()
}

pub fn write_prefs(state_dir: &StateDir, prefs: &Prefs) -> Result<(), StorageError> {
    let path = state_dir.path().join(PREFS_FILE);
    atomic_write(&path, &serde_json::to_vec_pretty(prefs)?)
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

pub trait TitleSource {
    fn first_user_text(&self) -> Option<&str>;
}

/// A pasted code block bakes `\n` into a title and skews width-based padding
/// in single-line UI like the picker, so every title entry point calls this.
pub fn normalize_title(title: &str) -> String {
    title.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn generate_title<M: TitleSource>(messages: &[M]) -> Option<String> {
    let text = messages
        .iter()
        .filter_map(|message| message.first_user_text().map(str::trim))
        .find(|text| !text.is_empty())?;
    let text = normalize_title(text);
    if text.len() <= MAX_TITLE_LEN {
        return Some(text);
    }

    let boundary = text.floor_char_boundary(MAX_TITLE_LEN);
    let truncated = &text[..boundary];
    Some(match truncated.rfind(' ') {
        Some(pos) if pos > MAX_TITLE_LEN / 2 => format!("{}…", &truncated[..pos]),
        _ => format!("{truncated}…"),
    })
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
        model: String,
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
    #[serde(rename = "out")]
    Out { id: String, d: T },
    #[serde(rename = "post")]
    Post { d: StoredPost },
    #[serde(rename = "draft")]
    Draft { text: Option<String> },
    #[serde(rename = "title")]
    Title { title: String },
    #[serde(rename = "usage")]
    Usage {
        token_usage: U,
        usage_by_model: HashMap<String, StoredTokenUsage>,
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
        #[serde(default, skip_serializing_if = "HashMap::is_empty")]
        usage_by_model: HashMap<String, StoredTokenUsage>,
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

fn sync_dir_and_ancestors(path: &Path) -> Result<(), StorageError> {
    for directory in path.ancestors().take(3) {
        sync_directory(directory)?;
    }
    Ok(())
}

/// Initializes a new log or migrates v2. Existing v3 logs are never changed here.
pub fn initialize_session_log<M: Serialize, U: Serialize, T: Serialize>(
    directory: &Path,
    session: &Session<M, U, T>,
) -> Result<(), SessionError> {
    let path = jsonl_path(directory, session.id);
    match fs::metadata(&path) {
        Ok(metadata) if metadata.len() > 0 => migrate_v2_before_append(directory, session),
        Ok(_) => initialize_empty_log(directory, session),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            initialize_empty_log(directory, session)
        }
        Err(error) => Err(StorageError::from(error).into()),
    }
}

fn initialize_empty_log<M: Serialize, U: Serialize, T: Serialize>(
    directory: &Path,
    session: &Session<M, U, T>,
) -> Result<(), SessionError> {
    fs::create_dir_all(directory).map_err(StorageError::from)?;
    let mut bytes = Vec::new();
    write_full_session(&mut bytes, session)?;
    update_cwd_index(directory, &session.cwd, session.id)?;
    publish_once(&jsonl_path(directory, session.id), &bytes)?;
    sync_dir_and_ancestors(directory)?;
    Ok(())
}

/// Performs the only supported full rewrite, archiving an existing v2 log first.
pub fn migrate_v2_before_append<M: Serialize, U: Serialize, T: Serialize>(
    directory: &Path,
    session: &Session<M, U, T>,
) -> Result<(), SessionError> {
    let path = jsonl_path(directory, session.id);
    let existing = match fs::read(&path) {
        Ok(existing) => existing,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(StorageError::from(error).into()),
    };
    let legacy = complete_prefix(&existing)
        .split(|byte| *byte == b'\n')
        .next()
        .and_then(|line| serde_json::from_slice::<serde_json::Value>(line).ok())
        .is_some_and(|header| header["v"] == LEGACY_LOG_FORMAT_VERSION);
    if !legacy {
        return Ok(());
    }
    let archive = directory.join(ARCHIVE_DIR).join(session.id.to_string());
    fs::create_dir_all(&archive).map_err(StorageError::from)?;
    let archive_path = archive.join("v2.jsonl");
    match fs::read(&archive_path) {
        Ok(archived) if archived == existing => {}
        Ok(_) => {
            return Err(SessionError::LogDiverged {
                reason: FILE_CHANGED_UNDERNEATH,
            });
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            stage_log(&archive_path, &existing)?
                .into_temp_path()
                .persist_noclobber(&archive_path)
                .map_err(|error| StorageError::from(error.error))?;
        }
        Err(error) => return Err(StorageError::from(error).into()),
    }
    sync_dir_and_ancestors(&archive)?;
    let mut bytes = Vec::new();
    write_full_session(&mut bytes, session)?;
    publish_once(&path, &bytes)?;
    sync_dir_and_ancestors(directory)?;
    Ok(())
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

#[derive(Debug, Clone, PartialEq)]
pub enum ContextEntry {
    Message { id: MakimaId, d: serde_json::Value },
    Note { id: MakimaId, note: String },
}

impl ContextEntry {
    pub fn id(&self) -> MakimaId {
        match self {
            Self::Message { id, .. } | Self::Note { id, .. } => *id,
        }
    }

    fn into_message<M: DeserializeOwned>(self) -> Result<M, serde_json::Error> {
        serde_json::from_value(match self {
            Self::Message { d, .. } => d,
            Self::Note { note, .. } => serde_json::json!({
                "role": "user",
                "kind": "observation",
                "content": [{"type": "text", "text": note}],
            }),
        })
    }
}

/// Replays an agent's events, retaining the historical line at each message for redo.
pub fn context_entries(
    events: &[serde_json::Value],
    agent: AgentId,
) -> Result<Vec<ContextEntry>, SessionError> {
    let agent = serde_json::json!(agent);
    let mut nodes: Vec<(Option<usize>, ContextEntry)> = Vec::new();
    let mut head = None;
    let mut lines = HashMap::new();
    for event in events {
        if event["agent"] != agent {
            continue;
        }
        if event["t"] == "fork" {
            let target: Option<MakimaId> =
                serde_json::from_value(event["target"].clone()).map_err(StorageError::from)?;
            head = target
                .map(|target| {
                    lines
                        .get(&target)
                        .copied()
                        .ok_or(SessionError::InvalidForkTarget { target })
                })
                .transpose()?;
            let id =
                serde_json::from_value(event["note_id"].clone()).map_err(StorageError::from)?;
            let note = serde_json::from_value(event["note"].clone()).map_err(StorageError::from)?;
            nodes.push((head, ContextEntry::Note { id, note }));
            head = Some(nodes.len() - 1);
            lines.insert(id, nodes.len() - 1);
            continue;
        }
        match event["t"].as_str() {
            Some("msg") => {
                let id = serde_json::from_value(event["id"].clone()).map_err(StorageError::from)?;
                nodes.push((
                    head,
                    ContextEntry::Message {
                        id,
                        d: event["d"].clone(),
                    },
                ));
                head = Some(nodes.len() - 1);
                lines.insert(id, nodes.len() - 1);
            }
            Some("compaction") => {
                head = None;
                let ids: Vec<MakimaId> =
                    serde_json::from_value(event["ids"].clone()).map_err(StorageError::from)?;
                if let Some(messages) = event["messages"].as_array() {
                    for (id, d) in ids.into_iter().zip(messages) {
                        nodes.push((head, ContextEntry::Message { id, d: d.clone() }));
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
        let (previous, entry) = &nodes[index];
        entries.push(entry.clone());
        head = *previous;
    }
    entries.reverse();
    Ok(entries)
}

pub fn context_message_ids(events: &[serde_json::Value], agent: AgentId) -> Vec<MakimaId> {
    context_entries(events, agent)
        .map(|entries| entries.iter().map(ContextEntry::id).collect())
        .unwrap_or_default()
}

fn stage_log(path: &Path, bytes: &[u8]) -> Result<NamedTempFile, StorageError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut temporary = NamedTempFile::new_in(parent)?;
    temporary.write_all(bytes)?;
    if let Ok(metadata) = fs::metadata(path) {
        fs::set_permissions(temporary.path(), metadata.permissions())?;
    }
    #[cfg(windows)]
    clear_temporary_attribute(temporary.as_file())?;
    temporary.as_file().sync_all()?;
    Ok(temporary)
}

// Close the temporary handle before rename. The writer retries outside the lease lock.
fn publish_once(path: &Path, bytes: &[u8]) -> Result<(), StorageError> {
    let path = atomic_destination(path)?;
    let mut temporary = stage_log(&path, bytes)?.into_temp_path();
    fs::rename(&temporary, &path)?;
    temporary.disable_cleanup(true);
    if let Some(parent) = path.parent() {
        sync_directory(parent)?;
    }
    Ok(())
}

#[cfg(windows)]
fn clear_temporary_attribute(file: &File) -> io::Result<()> {
    let attributes = file.metadata()?.file_attributes();
    if attributes & FILE_ATTRIBUTE_TEMPORARY == 0 {
        return Ok(());
    }
    let remaining = attributes & !FILE_ATTRIBUTE_TEMPORARY;
    let info = FILE_BASIC_INFO {
        FileAttributes: if remaining == 0 {
            FILE_ATTRIBUTE_NORMAL
        } else {
            remaining
        },
        ..Default::default()
    };
    let success = unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileBasicInfo,
            (&raw const info).cast(),
            size_of::<FILE_BASIC_INFO>() as u32,
        )
    };
    if success == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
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
        for event in &session.context_events {
            append_record(&mut buf, event)?;
        }
    }
    for (id, output) in &session.tool_outputs {
        append_record(
            &mut buf,
            &SessionRecord::<&M, &U, &T>::Out {
                id: id.clone(),
                d: output,
            },
        )?;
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
        usage: TokenUsage::default(),
        created_seq: seq,
        updated_seq: seq,
        legacy: false,
    }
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

fn decode_log_record(mut record: serde_json::Value) -> serde_json::Value {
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

pub fn append_context_events(events: &mut Vec<serde_json::Value>, event: serde_json::Value) {
    match event["t"].as_str() {
        Some("msg" | "compaction" | "history" | "fork") => events.push(event),
        Some("input") => {
            if let Some(messages) = event["messages"].as_array() {
                for message in messages {
                    events.push(serde_json::json!({
                        "t": "msg", "agent": event["d"]["agent"], "id": message[0], "d": message[1],
                    }));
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

fn load_jsonl<M, U, T>(data: &[u8], display_path: &str) -> Result<Session<M, U, T>, SessionError>
where
    M: DeserializeOwned,
    U: DeserializeOwned + Default,
    T: DeserializeOwned,
{
    let mut line_count = 0usize;

    let mut id: Option<MakimaId> = None;
    let mut model = String::new();
    let mut cwd = String::new();
    let mut created_at = 0u64;
    let mut messages: Vec<M> = Vec::new();
    let mut message_ids = Vec::new();
    let mut context_events = Vec::new();
    let mut cleared_turns = HashSet::new();
    let mut forked_agents = BTreeSet::new();
    let mut agent_messages: BTreeMap<AgentId, Vec<M>> = BTreeMap::new();
    let mut agent_message_ids: BTreeMap<AgentId, Vec<MakimaId>> = BTreeMap::new();
    let mut tool_outputs = HashMap::new();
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
    let mut sequence_high_water = None;
    let mut history_epochs = BTreeMap::new();
    for line in complete_prefix(data).split(|&b| b == b'\n') {
        line_count += 1;
        if line.is_empty() {
            continue;
        }
        if id.is_none()
            && let Ok(header) = serde_json::from_slice::<HeaderCompatibility>(line)
            && header.t == "header"
        {
            if !matches!(header.v, LEGACY_LOG_FORMAT_VERSION | LOG_FORMAT_VERSION) {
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
        let mut physical = serde_json::from_slice::<serde_json::Value>(line);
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
                        Some("queued") => {
                            legacy_queue =
                                serde_json::from_value::<LegacyQueuedRecord>(value)?.messages;
                            return Ok(None);
                        }
                        Some("meta") => {
                            legacy_children = serde_json::from_value(value.clone())?;
                            legacy_queue =
                                serde_json::from_value::<LegacyQueueMeta>(value.clone())?
                                    .queued_messages;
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
                    if !matches!(v, LEGACY_LOG_FORMAT_VERSION | LOG_FORMAT_VERSION) {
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
                    model = h_model;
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
                        if version == LOG_FORMAT_VERSION {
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
                    agent_message_ids.insert(
                        agent,
                        if ids.len() == summary.len() {
                            ids
                        } else {
                            summary.iter().map(|_| MakimaId::generate()).collect()
                        },
                    );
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
                        meta.input_draft = (!draft.is_empty()).then_some(draft);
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
                SessionRecord::Out { id: out_id, d } => {
                    tool_outputs.insert(out_id, Arc::new(d));
                }
                SessionRecord::Post { d } => posts.push(d),
                SessionRecord::Draft { text } => meta.input_draft = text,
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
                    legacy_config = m_legacy_config;
                    legacy_plan = m_legacy_plan;
                }
            }
        }
    }

    let id = id.ok_or_else(|| SessionError::MissingHeader {
        path: display_path.to_string(),
    })?;

    if version == LEGACY_LOG_FORMAT_VERSION {
        for queued in legacy_queue {
            let draft = meta.input_draft.get_or_insert_with(String::new);
            if !draft.is_empty() {
                draft.push_str("\n\n");
            }
            draft.push_str(&queued);
        }
    }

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
    if !cleared_turns.is_empty() {
        state.retain_mut(|record| {
            if let StateChange::TurnInput { turn, input, preambles, .. } = &mut record.change
                && !preambles.is_empty()
                && cleared_turns.contains(&(record.agent, *turn))
            {
                *input = None;
                return true;
            }
            !matches!(record.change,
                StateChange::Admitted { turn, .. } | StateChange::TurnInput { turn, .. }
                    | StateChange::JoinedInput { turn, .. } if cleared_turns.contains(&(record.agent, turn)))
        });
    }
    for agent in forked_agents {
        let entries = context_entries(&context_events, agent)?;
        if agent == root {
            agent_message_ids.insert(agent, entries.iter().map(ContextEntry::id).collect());
        }
        let rebuilt = entries
            .into_iter()
            .map(ContextEntry::into_message)
            .collect::<Result<_, _>>()
            .map_err(StorageError::from)?;
        agent_messages.insert(agent, rebuilt);
    }
    if let Some(root_messages) = agent_messages.remove(&root) {
        messages = root_messages;
        message_ids = agent_message_ids.remove(&root).unwrap_or_default();
    }
    let root_value = serde_json::json!(root);
    for event in &context_events {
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
        tool_outputs,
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
        for event in &mut session.context_events {
            if event["agent"] == serde_json::json!(old_root) {
                event["agent"] = serde_json::json!(root);
            }
            if event["t"] == "msg" && event.get("agent").is_none() {
                event["id"] = serde_json::json!(session.message_ids[root_index]);
                event["agent"] = serde_json::json!(root);
                root_index += 1;
            }
        }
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

fn load_cwd_index(dir: &Path) -> HashMap<String, String> {
    fs::read(dir.join(CWD_INDEX_FILE))
        .ok()
        .and_then(|data| serde_json::from_slice(&data).ok())
        .unwrap_or_default()
}

fn update_cwd_index(dir: &Path, cwd: &str, session_id: MakimaId) -> Result<(), StorageError> {
    let mut index = load_cwd_index(dir);
    let id_str = session_id.to_string();
    if index.get(cwd).is_some_and(|v| *v == id_str)
        && !index
            .iter()
            .any(|(key, value)| key != cwd && *value == id_str)
    {
        return Ok(());
    }
    index.retain(|key, value| key == cwd || *value != id_str);
    index.insert(cwd.to_string(), id_str);
    publish_once(&dir.join(CWD_INDEX_FILE), &serde_json::to_vec(&index)?)
}

pub fn offload_dir(sessions_dir: &Path, id: MakimaId) -> PathBuf {
    sessions_dir.join(OFFLOAD_DIR).join(id.to_string())
}

fn jsonl_path(dir: &Path, id: MakimaId) -> PathBuf {
    dir.join(format!("{id}.jsonl"))
}

fn is_jsonl(path: &Path) -> bool {
    path.extension().is_some_and(|e| e == "jsonl")
}

fn try_remove(path: &Path) -> Result<bool, StorageError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

fn remove_from_cwd_index(dir: &Path, session_id: MakimaId) -> Result<(), StorageError> {
    let mut index = load_cwd_index(dir);
    let before = index.len();
    let id = session_id.to_string();
    index.retain(|_, v| *v != id);
    if index.len() != before {
        atomic_write(&dir.join(CWD_INDEX_FILE), &serde_json::to_vec(&index)?)?;
    }
    Ok(())
}

#[derive(Deserialize)]
struct HeaderCompatibility {
    t: String,
    v: u32,
    #[serde(default)]
    features: BTreeSet<String>,
}

#[derive(Deserialize)]
struct JsonlHeader {
    v: u32,
    id: MakimaId,
    cwd: String,
    #[serde(default)]
    parent: Option<ParentLink>,
    #[serde(default)]
    features: BTreeSet<String>,
}

#[derive(Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
enum ScanRecord {
    Group {
        records: Vec<Self>,
    },
    Msg,
    Input {
        messages: Vec<serde::de::IgnoredAny>,
    },
    Title {
        title: String,
    },
    Meta {
        title: String,
        updated_at: u64,
        #[serde(default)]
        message_count: Option<usize>,
    },
    #[serde(other)]
    Other,
}

/// Cached scan result for one session file, keyed by file name and validated
/// by (size, mtime): stale entries are rescanned, deleted files pruned.
/// `header: None` marks files that failed to scan (wrong version, foreign
/// format), so they are not re-read on every list either.
#[derive(Serialize, Deserialize)]
struct ScanCacheEntry {
    size: u64,
    mtime_ms: u64,
    header: Option<ScannedHeader>,
}

#[derive(Serialize, Deserialize)]
struct ScanCacheFile {
    version: u32,
    entries: ScanCache,
}

#[derive(Serialize, Deserialize)]
struct ScannedHeader {
    id: MakimaId,
    parent: Option<ParentLink>,
    cwd: String,
    title: String,
    updated_at: u64,
    message_count: usize,
}

impl ScannedHeader {
    fn apply(&mut self, record: ScanRecord) {
        match record {
            ScanRecord::Group { records } => {
                for record in records {
                    self.apply(record);
                }
            }
            ScanRecord::Msg => self.message_count += 1,
            ScanRecord::Input { messages } => self.message_count += messages.len(),
            ScanRecord::Title { title } => self.title = normalize_title(&title),
            ScanRecord::Meta {
                title,
                updated_at,
                message_count,
            } => {
                self.title = title;
                self.updated_at = updated_at;
                if let Some(count) = message_count {
                    self.message_count = count;
                }
            }
            ScanRecord::Other => {}
        }
    }
}

type ScanCache = HashMap<String, ScanCacheEntry>;

fn load_scan_cache(dir: &Path) -> (ScanCache, bool) {
    let path = dir.join(SCAN_CACHE_FILE);
    let data = match fs::read(&path) {
        Ok(data) => data,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return (ScanCache::new(), false);
        }
        Err(error) => {
            warn!(path = %path.display(), %error, "session scan cache unreadable, rebuilding");
            return (ScanCache::new(), true);
        }
    };
    match serde_json::from_slice::<ScanCacheFile>(&data) {
        Ok(cache) if cache.version == SCAN_CACHE_VERSION => (cache.entries, false),
        Ok(_) => (ScanCache::new(), true),
        Err(error) => {
            warn!(path = %path.display(), %error, "session scan cache corrupt, rebuilding");
            (ScanCache::new(), true)
        }
    }
}

/// `None` for a file that is gone by the time it is looked at.
fn file_signature(path: &Path) -> Option<(u64, u64)> {
    let meta = match fs::metadata(path) {
        Ok(meta) => meta,
        Err(error) => {
            if error.kind() != io::ErrorKind::NotFound {
                warn!(path = %path.display(), %error, "session file metadata unreadable, skipping");
            }
            return None;
        }
    };
    let mtime_ms = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as u64)?;
    Some((meta.len(), mtime_ms))
}

fn scan_headers(cwd: Option<&str>, dir: &Path) -> Result<Vec<SessionSummary>, StorageError> {
    let (mut cache, cache_needs_rewrite) = load_scan_cache(dir);
    let mut fresh = ScanCache::new();
    let mut dirty = cache_needs_rewrite;
    let mut out = Vec::new();
    for path in session_entries(dir)? {
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some((size, mtime_ms)) = file_signature(&path) else {
            continue;
        };
        let entry = match cache.remove(name) {
            Some(e) if e.size == size && e.mtime_ms == mtime_ms => e,
            _ => {
                dirty = true;
                ScanCacheEntry {
                    size,
                    mtime_ms,
                    header: scan_jsonl_header(&path),
                }
            }
        };
        if let Some(h) = &entry.header
            && cwd.is_none_or(|c| crate::paths::dirs_equal(&h.cwd, c))
        {
            out.push(SessionSummary {
                id: h.id,
                title: normalize_title(&h.title),
                updated_at: h.updated_at,
                cwd: h.cwd.clone(),
                // Recomputed from the lock file on every scan: the summary
                // cache must not pin a stale open-elsewhere flag.
                message_count: h.message_count,
                open_elsewhere: session_lock::open_elsewhere(dir, &h.id),
            });
        }
        fresh.insert(name.to_owned(), entry);
    }
    // Leftover cache entries belong to deleted files; rewriting prunes them.
    if (dirty || !cache.is_empty())
        && let Ok(data) = serde_json::to_vec(&ScanCacheFile {
            version: SCAN_CACHE_VERSION,
            entries: fresh,
        })
        && let Err(e) = atomic_write(&dir.join(SCAN_CACHE_FILE), &data)
    {
        warn!(error = %e, "failed to write session scan cache");
    }
    Ok(out)
}

fn scan_jsonl_header(path: &Path) -> Option<ScannedHeader> {
    let unreadable = |error: io::Error| {
        if error.kind() != io::ErrorKind::NotFound {
            warn!(path = %path.display(), %error, "session file unreadable, skipping");
        }
    };
    let mut reader = match File::open(path) {
        Ok(file) => BufReader::new(file),
        Err(error) => {
            unreadable(error);
            return None;
        }
    };
    let mut line = Vec::new();
    if let Err(error) = reader.read_until(b'\n', &mut line) {
        unreadable(error);
        return None;
    }
    let header: JsonlHeader = serde_json::from_slice(line.trim_ascii_end()).ok()?;
    if !matches!(header.v, LEGACY_LOG_FORMAT_VERSION | LOG_FORMAT_VERSION)
        || !header.features.is_empty()
    {
        return None;
    }

    let mut summary = ScannedHeader {
        id: header.id,
        parent: header.parent,
        cwd: header.cwd,
        title: DEFAULT_TITLE.to_string(),
        updated_at: 0,
        message_count: 0,
    };
    loop {
        line.clear();
        match reader.read_until(b'\n', &mut line) {
            Ok(0) => break,
            Ok(_) => {}
            // A partial read would cache a wrong count and a stale title, so
            // an unreadable file fails the scan: the session is left unlisted
            // rather than appearing with a bogus count.
            Err(error) => {
                unreadable(error);
                return None;
            }
        }
        if !line.ends_with(b"\n") {
            break;
        }
        if line.starts_with(MSG_PREFIX) {
            summary.message_count += 1;
        } else if let Ok(record) = serde_json::from_slice::<ScanRecord>(&line) {
            summary.apply(record);
        }
    }

    Some(summary)
}

fn session_entries(dir: &Path) -> Result<Vec<PathBuf>, StorageError> {
    Ok(fs::read_dir(dir)?
        .map(|e| e.map(|e| e.path()))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|p| is_jsonl(p))
        .collect())
}

fn load_session_at<M, U, T>(path: &Path) -> Result<Session<M, U, T>, SessionError>
where
    M: DeserializeOwned,
    U: DeserializeOwned + Default,
    T: DeserializeOwned,
{
    let data = fs::read(path).map_err(StorageError::from)?;
    // Decodes the same image payload once per record that mentions it.
    let _intern = crate::intern::Scope::enter();
    let mut session: Session<M, U, T> = load_jsonl(&data, &path.display().to_string())?;
    session.title = normalize_title(&session.title);
    Ok(session)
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
        context_message_ids(&self.context_events, agent)
    }

    pub fn context_events(&self) -> &[serde_json::Value] {
        &self.context_events
    }

    pub fn replace_context_events(&mut self, events: Vec<serde_json::Value>) {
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

    fn root_config(&self) -> Result<Option<StoredAgentConfig>, SessionError> {
        let mut view = self.latest_state()?;
        Ok(self.root_agent_id().and_then(|root| {
            view.scopes
                .remove(&Some(root))
                .and_then(|scope| scope.config)
        }))
    }

    fn header_cache(&self) -> Result<(String, String), SessionError> {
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
                    usage: TokenUsage::default(),
                    created_seq: seq,
                    updated_seq: seq,
                    legacy: true,
                },
            ));
            seq += 1;
            if let Some(child) = child
                && let Some(model) = &child.model
            {
                self.state.push(StoredStateRecord {
                    seq,
                    agent: Some(id),
                    generation: 0,
                    change: StateChange::Config(StoredAgentConfig {
                        cwd: self.cwd.clone(),
                        model: model.clone(),
                        thinking: child.thinking,
                        fast: child.fast,
                        workflow: false,
                        compaction: None,
                        options: BTreeMap::new(),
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
            self.context_events.push(serde_json::json!({
                "t": "msg", "agent": agent, "id": MakimaId::generate(), "d": data,
            }));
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
                self.context_events.push(serde_json::json!({
                    "t": "history", "agent": agent, "compacted": false,
                    "conversation": ConversationState::new(conversation),
                }));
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
                        Some(agent) => context_message_ids(&self.context_events, agent)
                            .get(index)
                            .copied(),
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
                })
            }),
            None => legacy.plan_path.map(|path| PlanEntry {
                path,
                written: legacy.plan_written,
                approved: None,
                staged_model: None,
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
    M: Serialize + DeserializeOwned + TitleSource + Clone,
    U: Serialize + DeserializeOwned + Default,
    T: Serialize + DeserializeOwned,
{
    pub fn new(model: &str, cwd: &str) -> Self {
        let now = now_epoch();
        Self {
            id: MakimaId::generate(),
            title: DEFAULT_TITLE.into(),
            title_set: false,
            cwd: cwd.into(),
            model: model.into(),
            messages: Arc::default(),
            message_ids: Vec::new(),
            context_events: Vec::new(),
            history_error: None,
            token_usage: U::default(),
            tool_outputs: HashMap::new(),
            subagent_messages: HashMap::new(),
            subagent_history_epochs: HashMap::new(),
            posts: Vec::new(),
            state: Vec::new(),
            sequence_high_water: None,
            agent_revisions: Vec::new(),
            agents: BTreeMap::new(),
            legacy_root_unpublished: false,
            legacy_config: None,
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
        }
    }

    pub fn checkpoint_required(&self) -> bool {
        self.checkpoint_required.load(Ordering::Acquire)
    }

    fn rebind_message_agent(&mut self, id: AgentId) {
        let previous = self.message_agent();
        let previous_value = serde_json::json!(previous);
        for event in &mut self.context_events {
            if event["agent"] == previous_value {
                event["agent"] = serde_json::json!(id);
            }
        }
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

    pub fn resolve_legacy_mode(
        &mut self,
        snapshot: StoredModeSnapshot,
    ) -> Result<(), SessionError> {
        let legacy = self
            .legacy_config
            .clone()
            .unwrap_or_else(|| LegacyConfig::from_meta(&self.meta));
        self.resolve_legacy_config(StoredAgentConfig {
            cwd: self.cwd.clone(),
            model: self.model.clone(),
            thinking: legacy.thinking,
            fast: legacy.fast,
            workflow: legacy.workflow,
            compaction: None,
            mode: snapshot,
            options: legacy.session_options,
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

    pub fn tool_outputs(&self) -> &HashMap<String, Arc<T>> {
        &self.tool_outputs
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
                self.context_events.push(serde_json::json!({"t":"msg", "id": id, "agent":self.message_agent(), "d":value}));
            }
        } else {
            let covered = self.last_message_id();
            self.message_ids = next.iter().map(|_| MakimaId::generate()).collect();
            self.context_events.push(serde_json::json!({"t":"compaction", "agent":self.message_agent(), "messages": next, "ids": self.message_ids, "covered": covered}));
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
        self.context_events.push(event);
        let rebuilt =
            context_entries(&self.context_events, self.message_agent()).and_then(|entries| {
                let ids = entries.iter().map(ContextEntry::id).collect();
                let messages = entries
                    .into_iter()
                    .map(ContextEntry::into_message)
                    .collect::<Result<Vec<M>, _>>()
                    .map_err(StorageError::from)?;
                Ok((ids, messages))
            });
        let (ids, messages) = match rebuilt {
            Ok(context) => context,
            Err(error) => {
                self.context_events.pop();
                return Err(error);
            }
        };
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
            Ok(d) => self
                .context_events
                .push(serde_json::json!({"t":"msg", "id":id, "agent":self.message_agent(), "d":d})),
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

    /// A change under an existing id is not expressible as an append, so it
    /// voids the cursors; a new id is a pure append.
    pub fn insert_tool_output(&mut self, id: String, output: T) {
        if self.tool_outputs.insert(id, Arc::new(output)).is_some() {
            self.rewrite();
        } else {
            self.touch();
        }
    }

    /// Applies the journal's tool outputs to the in-memory projection.
    pub fn replace_tool_outputs(&mut self, outputs: HashMap<String, Arc<T>>) {
        self.tool_outputs = outputs;
    }

    pub fn subagent_history_snapshot(&self, id: &str) -> Option<HistorySnapshot<M>> {
        self.subagent_messages.get(id).map(|messages| {
            let agent = self.child_agent(id);
            let history = agent.and_then(|agent| {
                let agent = serde_json::json!(agent);
                self.context_events.iter().rev().find(|event| {
                    event["agent"] == agent
                        && matches!(event["t"].as_str(), Some("history" | "fork"))
                })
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
        let previous = context_message_ids(&self.context_events, agent);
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
                self.context_events.extend(records);
                match serde_json::to_value(SessionRecord::<M, U, T>::History {
                    agent,
                    compacted: snapshot.compacted,
                    conversation: snapshot.conversation.clone(),
                }) {
                    Ok(record) => self.context_events.push(record),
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

    pub fn usage_by_model(&self) -> &HashMap<String, StoredTokenUsage> {
        &self.usage_by_model
    }

    /// For settling costs on load; every other write goes through
    /// [`Self::add_model_usage`].
    pub fn usage_by_model_mut(&mut self) -> &mut HashMap<String, StoredTokenUsage> {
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

    pub fn set_model(&mut self, model: String) {
        if self.model == model {
            return;
        }
        self.model = model;
        self.rewrite();
    }

    pub fn add_model_usage(&mut self, model: &str, usage: StoredTokenUsage) {
        *self.usage_by_model.entry(model.to_owned()).or_default() += usage;
        self.touch();
    }

    /// Removes state unreachable from the main history, its posts, or live
    /// children. Child messages and posts can retain further descendants.
    /// Call only for explicit history edits, not compaction.
    pub fn prune_orphans(&mut self, tool_ids: impl Fn(&M) -> Vec<String>) {
        self.prune_orphans_preserving(tool_ids, &[]);
    }

    pub fn prune_orphans_preserving(
        &mut self,
        tool_ids: impl Fn(&M) -> Vec<String>,
        live_ids: &[String],
    ) {
        let previous_counts = (
            self.subagent_messages.len(),
            self.subagent_history_epochs.len(),
            self.posts.len(),
            self.tool_outputs.len(),
        );
        let root = self.message_agent();
        let mut post_agents: HashMap<Option<&str>, Vec<&str>> = HashMap::new();
        for stored in &self.posts {
            let chat = match stored.agent {
                None => None,
                Some(agent) if agent == root => None,
                Some(agent) => {
                    let Some(record) = self.agents.get(&agent) else {
                        continue;
                    };
                    Some(record.transcript_key.as_str())
                }
            };
            if let Some(subject) = stored.post.agent.as_deref() {
                let transcript_key = subject
                    .parse::<AgentId>()
                    .ok()
                    .and_then(|id| self.agents.get(&id))
                    .map_or(subject, |record| record.transcript_key.as_str());
                post_agents.entry(chat).or_default().push(transcript_key);
            }
        }
        let mut pending: Vec<String> = self
            .messages
            .iter()
            .flat_map(&tool_ids)
            .chain(live_ids.iter().cloned())
            .chain(
                post_agents
                    .get(&None)
                    .into_iter()
                    .flatten()
                    .map(|id| (*id).to_owned()),
            )
            .collect();
        let mut reachable = HashSet::new();
        while let Some(id) = pending.pop() {
            if !reachable.insert(id.clone()) {
                continue;
            }
            if let Some(messages) = self.subagent_messages.get(&id) {
                pending.extend(messages.iter().flat_map(&tool_ids));
            }
            if let Some(agents) = post_agents.get(&Some(id.as_str())) {
                pending.extend(agents.iter().map(|id| (*id).to_owned()));
            }
        }
        self.subagent_messages
            .retain(|id, _| reachable.contains(id));
        self.posts.retain(|stored| {
            let agent = stored.agent.unwrap_or(root);
            agent == root
                || self
                    .agents
                    .get(&agent)
                    .is_some_and(|record| reachable.contains(&record.transcript_key))
        });
        self.tool_outputs.retain(|id, _| reachable.contains(id));
        if previous_counts
            != (
                self.subagent_messages.len(),
                self.subagent_history_epochs.len(),
                self.posts.len(),
                self.tool_outputs.len(),
            )
        {
            self.rewrite();
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn save(&mut self, dir: &StateDir) -> Result<(), SessionError> {
        let sessions_dir = dir.ensure_subdir(SESSIONS_DIR)?;
        self.save_to(&sessions_dir)
    }

    /// Writes a complete fixture. Runtime persistence uses the agent's session writer.
    #[cfg(any(test, feature = "test-util"))]
    pub fn save_to(&mut self, dir: &Path) -> Result<(), SessionError> {
        fs::create_dir_all(dir).map_err(StorageError::from)?;
        let mut bytes = Vec::new();
        write_full_session(&mut bytes, self)?;
        atomic_write(&jsonl_path(dir, self.id), &bytes)?;
        update_cwd_index(dir, &self.cwd, self.id)?;
        self.checkpoint_required.store(true, Ordering::Release);
        Ok(())
    }

    pub fn load(id: MakimaId, dir: &StateDir) -> Result<Self, SessionError> {
        let sessions_dir = dir.ensure_subdir(SESSIONS_DIR)?;
        Self::load_from(id, &sessions_dir)
    }

    pub fn load_from(id: MakimaId, dir: &Path) -> Result<Self, SessionError> {
        let path = jsonl_path(dir, id);
        if !path.exists() {
            return Err(StorageError::NotFound(id.to_string()).into());
        }
        load_session_at::<M, U, T>(&path)
    }

    pub fn list(cwd: &str, dir: &StateDir) -> Result<Vec<SessionSummary>, SessionError> {
        let sessions_dir = dir.ensure_subdir(SESSIONS_DIR)?;
        Self::list_in(cwd, &sessions_dir)
    }

    pub fn list_in(cwd: &str, dir: &Path) -> Result<Vec<SessionSummary>, SessionError> {
        let mut summaries = scan_headers(Some(cwd), dir)?;
        summaries.sort_unstable_by_key(|s| Reverse(s.updated_at));
        Ok(summaries)
    }

    pub fn list_all(dir: &StateDir) -> Result<Vec<SessionSummary>, SessionError> {
        let sessions_dir = dir.ensure_subdir(SESSIONS_DIR)?;
        Self::list_all_in(&sessions_dir)
    }

    pub fn list_all_in(dir: &Path) -> Result<Vec<SessionSummary>, SessionError> {
        let mut summaries = scan_headers(None, dir)?;
        summaries.sort_unstable_by_key(|s| Reverse(s.updated_at));
        Ok(summaries)
    }

    pub fn latest(cwd: &str, dir: &StateDir) -> Result<Option<Self>, SessionError> {
        let sessions_dir = dir.ensure_subdir(SESSIONS_DIR)?;
        Self::latest_in(cwd, &sessions_dir)
    }

    pub fn latest_in(cwd: &str, dir: &Path) -> Result<Option<Self>, SessionError> {
        let cached = load_cwd_index(dir)
            .remove(cwd)
            .and_then(|s| match s.parse::<MakimaId>() {
                Ok(id) => Some(id),
                Err(e) => {
                    warn!(error = %e, cwd, "indexed session id unparseable; rescanning");
                    None
                }
            });
        if let Some(id) = cached {
            match Self::load_from(id, dir) {
                Ok(s) if crate::paths::dirs_equal(&s.cwd, cwd) => return Ok(Some(s)),
                Ok(_) => {}
                Err(e) => warn!(error = %e, cwd, "indexed session missing on disk; rescanning"),
            }
        }

        scan_headers(Some(cwd), dir)?
            .into_iter()
            .max_by_key(|s| s.updated_at)
            .map(|s| Self::load_from(s.id, dir).map(Some))
            .unwrap_or(Ok(None))
    }

    pub fn delete(id: MakimaId, dir: &StateDir) -> Result<(), SessionError> {
        fs::create_dir_all(dir.path()).map_err(StorageError::from)?;
        let state_root = fs::canonicalize(dir.path()).map_err(StorageError::from)?;
        let root = Root::open(&state_root).map_err(StorageError::from)?;
        let cleanup_root = match root.directory(Path::new(SESSIONS_DIR)) {
            Ok(root) => Ok(root),
            Err(error) if error.kind() == ErrorKind::NotFound => Err(error),
            Err(error) => return Err(StorageError::from(error).into()),
        };
        Self::delete_from_with_cleanup(id, &state_root.join(SESSIONS_DIR), cleanup_root)
    }

    pub fn delete_from(id: MakimaId, dir: &Path) -> Result<(), SessionError> {
        Self::delete_from_with_cleanup(id, dir, Root::open(dir))
    }

    fn delete_from_with_cleanup(
        id: MakimaId,
        dir: &Path,
        cleanup_root: io::Result<Root>,
    ) -> Result<(), SessionError> {
        if session_lock::open_elsewhere(dir, &id) {
            return Err(SessionError::OpenElsewhere);
        }
        let removed = try_remove(&jsonl_path(dir, id))?;
        // Backups, not the session: failing to sweep them must not fail a
        // delete whose log is already gone, and their presence alone does not
        // make a session exist.
        let session_id = id.to_string();
        let paths = [
            (Path::new(ARCHIVE_DIR).join(&session_id), "archives"),
            (
                Path::new(crate::plugin_session::PLUGIN_STATE_DIR).join(&session_id),
                "plugin sidecars",
            ),
            (
                Path::new(OFFLOAD_DIR).join(&session_id),
                "offloaded tool output",
            ),
        ];
        match &cleanup_root {
            Ok(root) => {
                for (path, what) in paths {
                    if let Err(error) = root.remove(&path)
                        && error.kind() != ErrorKind::NotFound
                    {
                        warn!(error = %error, session_id = %id, what, "session data remains after delete");
                    }
                }
            }
            Err(error) if error.kind() != ErrorKind::NotFound => {
                for (_, what) in paths {
                    warn!(error = %error, session_id = %id, what, "session data remains after delete");
                }
            }
            Err(_) => {}
        }
        if !removed {
            return Err(StorageError::NotFound(id.to_string()).into());
        }
        remove_from_cwd_index(dir, id)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
