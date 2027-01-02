use makima_domain::LockExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::mem::take;
use std::slice::from_ref;
use std::sync::{
    Arc, Mutex, MutexGuard,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use async_lock::{RwLock, RwLockReadGuardArc, RwLockWriteGuardArc};
use event_listener::{Event, EventListener};
use imbl::{OrdMap, OrdSet};
use makima_domain::add_cost;
use makima_domain::conversation::ConversationState;
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_domain::title::{generate_title, normalize_title};
use makima_domain::{ModelId, StoredTokenUsage};
use makima_providers::{Message, TokenUsage};
use makima_storage::calls::{CallOp, CallStart, SavedCalls};
use makima_storage::now_epoch;
use makima_storage::plans::PLAN_STATE_KEY;
use makima_storage::session_state::StoredOptions;
use makima_storage::session_state::{
    ParentLink, SessionStateReducer, SessionStateView, StateChange, StateFoldError,
    StoredAgentConfig, StoredAgentRecord, StoredBackgroundCall, StoredDelivery, StoredDeliveryOp,
    StoredPayload, StoredPluginValue, StoredStateRecord, StoredTurnFailure, StoredTurnFailureKind,
    StoredTurnOutcome, StoredTurnResult, StoredTurnStatus,
};
use makima_storage::sessions::{
    ContextEvents, DEFAULT_TITLE, Session, SessionMeta, SessionRecord, StoredPost, StoredRule,
    append_context_events, clear_turns,
};
use thiserror::Error;

use crate::actor::{
    ChildDelivery, DeliveryRejection, MAX_DELIVERY_PREVIEW_BYTES, MAX_PENDING_DELIVERIES,
    MAX_PENDING_PREVIEW_BYTES, StoredTurnProgress, TurnResult, TurnResultStorageError,
};
use crate::calls::{CallIds, uses_call_id};
use crate::context::{CONTEXT_MANIFEST, ContextUpdate, manifest_hash};
use crate::session::writer::{AppendAck, Receipt, SessionWriter, WriterError};
use crate::state::{
    StateChangeEvent, StateChangeReason, StateEdit, StateError, StateRevision, StateRuntime,
    StateScope, read_slot, validate_access, validate_record,
};
#[cfg(test)]
use crate::test_util::Checkpoints;
use crate::tools::offload::OffloadStore;
use crate::{HistorySnapshot, Post, ToolOutput, TurnOutcome};

mod feed;
mod records;
mod replica;
pub use feed::{Cursor, Head, JournalMessage, JournalSubscription, Pace, SubscribeError};
pub use records::{JournalRecord, JournalRecords};
pub use replica::{JournalPlace, JournalReplica, ReplicaError};
#[cfg(test)]
mod replica_tests;

/// Longest that a crash can take the record of a call inside another with it.
pub(crate) const NESTED_CALL_DELAY: Duration = Duration::from_millis(100);
const CONVERSION_RETRY_DELAYS: [Duration; 2] =
    [Duration::from_millis(100), Duration::from_millis(200)];
/// Clients that never come back leave them behind.
const MOST_GIVEN_IMAGES: usize = 8;
const CONVERSION_FAILED: &str = "turn result could not be saved: ";

fn context_address(source: &str) -> String {
    format!("\0context:{source}")
}

thread_local! {
    static HISTORY_CHANGES: RefCell<Vec<JournalChange>> = const { RefCell::new(Vec::new()) };
}

pub(crate) fn with_history_changes<T>(
    changes: Vec<JournalChange>,
    commit: impl FnOnce() -> T,
) -> T {
    struct Reset(Vec<JournalChange>);
    impl Drop for Reset {
        fn drop(&mut self) {
            HISTORY_CHANGES.with(|slot| {
                slot.replace(take(&mut self.0));
            });
        }
    }
    let _reset = Reset(HISTORY_CHANGES.with(|slot| slot.replace(changes)));
    commit()
}

pub(crate) fn take_history_changes() -> Vec<JournalChange> {
    HISTORY_CHANGES.with(|slot| slot.take())
}

#[derive(Default)]
pub(crate) struct DeliveryInboxUsage {
    count: usize,
    bytes: usize,
}

impl DeliveryInboxUsage {
    pub(crate) fn from_sizes(sizes: impl IntoIterator<Item = usize>) -> Self {
        let mut usage = Self::default();
        for bytes in sizes {
            usage.add(bytes);
        }
        usage
    }

    fn add(&mut self, bytes: usize) {
        self.count += 1;
        self.bytes = self.bytes.saturating_add(bytes);
    }

    pub(crate) fn admit(&mut self, bytes: usize) -> Result<(), DeliveryRejection> {
        if bytes > MAX_DELIVERY_PREVIEW_BYTES
            || self.count >= MAX_PENDING_DELIVERIES
            || self.bytes.saturating_add(bytes) > MAX_PENDING_PREVIEW_BYTES
        {
            return Err(DeliveryRejection::Overflow);
        }
        self.add(bytes);
        Ok(())
    }
}

pub(crate) fn restored_preview_bytes(delivery: &StoredDelivery) -> usize {
    if let Some(bytes) = delivery.preview_bytes {
        return bytes;
    }
    let StoredPayload::Inline(text) = &delivery.result.text else {
        return MAX_DELIVERY_PREVIEW_BYTES;
    };
    let offloaded_output = matches!(&delivery.result.output, StoredPayload::Offloaded(_));
    let output = match &delivery.result.output {
        StoredPayload::Inline(output) => output.clone(),
        StoredPayload::Offloaded(_) => Vec::new(),
    };
    let delivery = ChildDelivery {
        label: delivery.label.clone(),
        result: TurnResult {
            outcome: delivery.result.outcome.clone().into(),
            text: text.clone(),
            output,
            provenance: delivery.result.provenance.clone().into(),
            duration_ms: delivery.result.duration_ms,
            background_calls: delivery.result.background_calls.clone(),
        },
    };
    let preview = if offloaded_output {
        delivery.truncated_preview(None, "")
    } else {
        delivery.preview(None)
    };
    preview.input().preamble[0]
        .first_text_content()
        .map_or(0, str::len)
}

pub(crate) type StoredSession = Session<Message, TokenUsage, ToolOutput>;
type JournalSessionRecord = SessionRecord<Message, TokenUsage, ToolOutput>;
type PendingDeliveryEnvelope = (u64, AgentId, TurnId, Option<Arc<ChildDelivery>>);

#[derive(Debug, Error)]
pub enum JournalError {
    #[error(transparent)]
    InvalidState(#[from] StateFoldError),
    #[error("session journal sequence {0} conflicts with the checkpoint")]
    Diverged(u64),
    #[error("session journal sequence exhausted")]
    SequenceExhausted,
    #[error("journal checkpoint belongs to another incarnation or a future revision")]
    StaleCheckpoint,
    #[error("stale actor incarnation for agent {0}")]
    StaleIncarnation(AgentId),
    #[error("journal preparation failed: {0}")]
    Preparation(String),
    #[error("cannot publish agent revision while an earlier journal change is pending")]
    AgentPublicationPending,
    #[error(transparent)]
    Writer(#[from] WriterError),
    #[error("prepared journal commits cannot add agent identities")]
    PreparedAgents,
    #[error("pending journal conversion does not match its reserved records")]
    InvalidPending,
    #[error("the terminal record of turn {0} cannot carry other changes")]
    TerminalChanges(TurnId),
    #[error(transparent)]
    State(#[from] StateError),
}

#[derive(Debug, Clone)]
pub struct JournalChange {
    pub agent: Option<AgentId>,
    pub generation: u64,
    pub change: StateChange,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalIncarnation {
    pub agent: AgentId,
    pub reservation: u64,
}

#[derive(Debug, Clone, Default)]
pub struct JournalCommit {
    pub state_edits: Vec<StateEdit>,
    pub context_updates: Vec<ContextUpdate>,
    pub state_epoch_agents: BTreeSet<AgentId>,
    pub incarnations: Vec<JournalIncarnation>,
    pub agents: Vec<StoredAgentRecord>,
    pub changes: Vec<JournalChange>,
    pub histories: BTreeMap<AgentId, HistorySnapshot>,
    pub managed_histories: BTreeSet<AgentId>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SessionUsage {
    pub tokens: TokenUsage,
    pub cost: Option<f64>,
    pub by_model: HashMap<ModelId, StoredTokenUsage>,
}

impl SessionUsage {
    fn from_session(session: &StoredSession) -> Self {
        Self::new(session.token_usage, session.usage_by_model().clone())
    }

    fn new(tokens: TokenUsage, by_model: HashMap<ModelId, StoredTokenUsage>) -> Self {
        Self {
            tokens,
            cost: by_model
                .values()
                .filter_map(|usage| usage.cost)
                .reduce(|a, b| a + b),
            by_model,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SessionJournalSnapshot {
    pub id: MakimaId,
    pub updated_at: u64,
    pub epoch: MakimaId,
    pub revision: u64,
    pub seq: u64,
    pub state: JournalRecords<StoredStateRecord>,
    pub agent_revisions: JournalRecords<(u64, StoredAgentRecord)>,
    pub histories: OrdMap<AgentId, HistorySnapshot>,
    pub managed_histories: OrdSet<AgentId>,
    pub authoritative: bool,
    pub calls: SavedCalls<ToolOutput>,
    pub posts: Arc<Vec<StoredPost>>,
    title: Option<Arc<str>>,
    cwd: Arc<str>,
    model: Option<ModelId>,
    parent: Option<ParentLink>,
    root: Option<AgentId>,
    rootless_history: Option<HistorySnapshot>,
    context_events: ContextEvents,
    seed_meta: Arc<SessionMeta>,
    drafts: OrdMap<Option<AgentId>, Draft>,
    drafts_changed: bool,
    usage: Arc<SessionUsage>,
    reducer: Option<ReducerCache>,
    prepared_installed: Option<Arc<AtomicBool>>,
}

/// The images that somebody gave to a draft of theirs. They are large, and the
/// text changes with every key, so they are only named after that.
#[derive(Clone)]
struct GivenImages {
    draft: MakimaId,
    agent: Option<AgentId>,
    images: Arc<[serde_json::Value]>,
}

/// A message that the user has not sent. It may be nothing but images.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Draft {
    text: Arc<str>,
    images: Arc<[serde_json::Value]>,
}

impl Draft {
    fn new(text: Option<&str>, images: &[serde_json::Value]) -> Self {
        Self {
            text: text.unwrap_or_default().into(),
            images: images.into(),
        }
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    /// What the user attached, as the frontend wrote it.
    pub fn images(&self) -> &[serde_json::Value] {
        &self.images
    }

    fn is_empty(&self) -> bool {
        self.text.is_empty() && self.images.is_empty()
    }

    /// {images} is `None` when they stay as they are.
    fn change(&mut self, text: Option<&str>, images: Option<Arc<[serde_json::Value]>>) {
        self.text = text.unwrap_or_default().into();
        if let Some(images) = images {
            self.images = images;
        }
    }
}

fn stored_drafts(meta: &SessionMeta) -> OrdMap<Option<AgentId>, Draft> {
    let children = meta
        .child_drafts
        .keys()
        .chain(meta.child_draft_images.keys());
    let child = |agent: &AgentId| {
        let images = meta.child_draft_images.get(agent);
        let text = meta.child_drafts.get(agent).map(String::as_str);
        Draft::new(text, images.map_or(&[], Vec::as_slice))
    };
    let main = Draft::new(meta.input_draft.as_deref(), &meta.draft_images);
    children
        .map(|agent| (Some(*agent), child(agent)))
        .chain([(None, main)])
        .filter(|(_, draft)| !draft.is_empty())
        .collect()
}

#[derive(Debug, Clone)]
struct ReducerCache {
    state: JournalRecords<StoredStateRecord>,
    agents: JournalRecords<(u64, StoredAgentRecord)>,
    reduced: SessionStateReducer,
}

impl SessionJournalSnapshot {
    pub fn title(&self) -> &str {
        self.title.as_deref().unwrap_or(DEFAULT_TITLE)
    }

    pub fn cwd(&self) -> &str {
        &self.cwd
    }

    pub fn model(&self) -> Option<&ModelId> {
        self.model.as_ref()
    }

    pub fn parent(&self) -> Option<&ParentLink> {
        self.parent.as_ref()
    }

    pub fn root_agent_id(&self) -> Option<AgentId> {
        self.root
    }

    pub fn root_history(&self) -> Option<&HistorySnapshot> {
        self.root
            .and_then(|root| self.histories.get(&root))
            .or(self.rootless_history.as_ref())
    }

    pub fn context_events(&self) -> &ContextEvents {
        &self.context_events
    }

    pub fn seed_meta(&self) -> &SessionMeta {
        &self.seed_meta
    }

    /// The message not sent yet in the chat of `agent`, `None` for the main
    /// chat. There is none without both text and images.
    pub fn draft(&self, agent: Option<AgentId>) -> Option<&Draft> {
        self.drafts.get(&agent)
    }

    /// Whether any chat has a message not sent yet.
    pub fn has_drafts(&self) -> bool {
        !self.drafts.is_empty()
    }

    fn update_draft(
        &mut self,
        agent: Option<AgentId>,
        text: Option<&str>,
        images: Option<Arc<[serde_json::Value]>>,
    ) {
        let mut draft = self.drafts.get(&agent).cloned().unwrap_or_default();
        draft.change(text, images);
        if draft.is_empty() {
            self.drafts.remove(&agent);
        } else {
            self.drafts.insert(agent, draft);
        }
        self.drafts_changed = true;
    }

    fn write_drafts(&self, meta: &mut SessionMeta) {
        let text = |draft: &Draft| (!draft.text.is_empty()).then(|| draft.text.to_string());
        let images = |draft: &Draft| draft.images.to_vec();
        let main = self.draft(None);
        meta.input_draft = main.and_then(text);
        meta.draft_images = main.map(images).unwrap_or_default();
        let children = || {
            self.drafts
                .iter()
                .filter_map(|(agent, draft)| Some(((*agent)?, draft)))
        };
        meta.child_drafts = children()
            .filter_map(|(agent, draft)| Some((agent, text(draft)?)))
            .collect();
        meta.child_draft_images = children()
            .filter(|(_, draft)| !draft.images.is_empty())
            .map(|(agent, draft)| (agent, images(draft)))
            .collect();
    }

    /// How posts name the chat of `agent`, and the key of its draft: the main
    /// chat goes without an id.
    fn chat_id(&self, agent: AgentId) -> Option<AgentId> {
        self.latest_agent(agent)
            .and_then(|record| record.parent.map(|_| agent))
    }

    pub fn usage(&self) -> &SessionUsage {
        &self.usage
    }

    /// Whether the session holds something its user could not simply enter
    /// again, which is what makes it worth saving. A draft, the mode and other
    /// settings do not count. A prompt that was sent does, also while it waits
    /// for its turn, and so does the note of a rewind, as the log still holds
    /// the messages it cut off. State that does not fold counts too, as it
    /// could be anything.
    pub fn has_content(&self) -> bool {
        self.parent.is_some()
            || !self.posts.is_empty()
            || self
                .histories
                .values()
                .chain(self.rootless_history.as_ref())
                .any(|history| !history.ids.is_empty())
            || self.fold().map_or(true, |view| {
                view.agents.values().any(|agent| agent.parent.is_some())
                    || view.scopes.values().any(|scope| {
                        !scope.admitted.is_empty()
                            || !scope.preambles.is_empty()
                            || scope.plugins.iter().any(|(key, stored)| {
                                key != PLAN_STATE_KEY && stored.value.is_some()
                            })
                    })
            })
    }

    /// The session as one to open again, unless it has content. One without
    /// need not be in the store to load from there.
    pub fn unsaved_session(&self) -> Result<Option<StoredSession>, JournalError> {
        let Some(model) = self.model().filter(|_| !self.has_content()) else {
            return Ok(None);
        };
        let mut session = StoredSession::new(model.clone(), self.cwd());
        session.id = self.id;
        session.meta = self.seed_meta().clone();
        self.apply_to(&mut session)?;
        Ok(Some(session))
    }

    fn seed_session_fields(&mut self, session: &StoredSession) {
        self.id = session.id;
        self.updated_at = session.updated_at;
        self.title = (!session.title_is_default()).then(|| Arc::from(session.title.as_str()));
        self.cwd = Arc::from(session.cwd.as_str());
        self.model = Some(session.model.clone());
        self.parent = session.parent().cloned();
        self.root = session.root_agent_id();
        self.rootless_history = self.root.is_none().then(|| session.history_snapshot());
        self.context_events = session.context_events().clone();
        self.seed_meta = Arc::new(session.meta.clone());
        self.drafts = stored_drafts(&session.meta);
        self.drafts_changed = false;
        self.usage = Arc::new(SessionUsage::from_session(session));
        self.calls = session.calls().clone();
        self.posts = Arc::new(session.posts().to_vec());
        self.refresh_root_header();
    }

    fn refresh_root_header(&mut self) {
        let Some(root) = self.root else { return };
        if let Some(config) = self
            .state
            .iter()
            .rev()
            .find_map(|record| match &record.change {
                StateChange::Config(config) if record.agent == Some(root) => Some(config),
                _ => None,
            })
        {
            self.cwd = Arc::from(config.cwd.as_str());
            self.model = Some(config.model.clone());
        }
    }

    fn set_root_header(&mut self, config: &StoredAgentConfig) {
        self.cwd = Arc::from(config.cwd.as_str());
        self.model = Some(config.model.clone());
    }

    pub(crate) fn reduced(&self) -> Result<SessionStateReducer, StateFoldError> {
        if let Some(cache) = &self.reducer
            && self.state.same_root(&cache.state)
            && self.agent_revisions.same_root(&cache.agents)
        {
            return Ok(cache.reduced.clone());
        }
        SessionStateReducer::from_ordered(&self.state.to_vec(), &self.agent_revisions.to_vec())
    }

    fn cache_reducer(&mut self, reduced: SessionStateReducer) {
        self.reducer = Some(ReducerCache {
            state: self.state.clone(),
            agents: self.agent_revisions.clone(),
            reduced,
        });
    }

    /// What a rewind of {agent} does to the {turns} that waited. Each still
    /// ends by a record of its own, unless the worker dies before it.
    fn clear_turns(&mut self, agent: AgentId, turns: &[TurnId]) -> Result<(), StateFoldError> {
        if turns.is_empty() {
            return Ok(());
        }
        let mut state = self.state.to_vec();
        let cleared = turns.iter().map(|turn| (Some(agent), *turn)).collect();
        clear_turns(&mut state, &cleared);
        self.state = JournalRecords::try_from_ordered(state, "state")?;
        self.cache_reducer(self.reduced()?);
        Ok(())
    }

    pub fn fold(&self) -> Result<SessionStateView, StateFoldError> {
        Ok(self.reduced()?.materialize())
    }

    pub(crate) fn plugin(&self, agent: Option<AgentId>, key: &str) -> Option<StoredPluginValue> {
        if let Some(cache) = &self.reducer
            && self.state.same_root(&cache.state)
            && self.agent_revisions.same_root(&cache.agents)
        {
            return cache.reduced.plugin(agent, key).cloned();
        }
        self.state
            .iter()
            .rev()
            .find_map(|record| match &record.change {
                StateChange::Plugin {
                    key: saved,
                    version,
                    value,
                } if record.agent == agent && saved == key => Some(StoredPluginValue {
                    revision: record.seq,
                    version: *version,
                    value: value.clone(),
                }),
                _ => None,
            })
    }

    /// The newest record of {agent}.
    pub fn agent_record(&self, agent: AgentId) -> Option<&StoredAgentRecord> {
        self.agent_revisions
            .iter()
            .rev()
            .find_map(|(_, record)| (record.id == agent).then_some(record))
    }

    pub(crate) fn latest_agent(&self, agent: AgentId) -> Option<StoredAgentRecord> {
        if let Some(cache) = &self.reducer
            && self.state.same_root(&cache.state)
            && self.agent_revisions.same_root(&cache.agents)
        {
            return cache
                .reduced
                .agents
                .get(&agent)
                .map(|record| record.as_ref().clone());
        }
        self.agent_revisions
            .iter()
            .rev()
            .find(|(_, record)| record.id == agent)
            .map(|(_, record)| record.clone())
    }

    fn empty() -> Self {
        let epoch = MakimaId::generate();
        Self {
            id: epoch,
            updated_at: now_epoch(),
            epoch,
            revision: 0,
            seq: 0,
            state: JournalRecords::default(),
            agent_revisions: JournalRecords::default(),
            histories: OrdMap::new(),
            managed_histories: OrdSet::new(),
            authoritative: false,
            calls: SavedCalls::default(),
            posts: Arc::default(),
            title: None,
            cwd: Arc::default(),
            model: None,
            parent: None,
            root: None,
            rootless_history: None,
            context_events: ContextEvents::default(),
            seed_meta: Arc::default(),
            drafts: OrdMap::new(),
            drafts_changed: false,
            usage: Arc::default(),
            reducer: None,
            prepared_installed: None,
        }
    }

    pub fn apply_to(&self, session: &mut StoredSession) -> Result<(), JournalError> {
        if self.authoritative {
            self.fold()?;
            self.apply_session_fields(session);
            session.replace_state(self.state.to_vec());
            session.replace_agent_revisions(self.agent_revisions.to_vec());
            session.replace_journal_histories(
                &self
                    .histories
                    .iter()
                    .map(|(agent, history)| (*agent, history.clone()))
                    .collect(),
            );
            return Ok(());
        }
        SessionStateReducer::validate_structure(session.state(), session.agent_revisions())?;
        let mut state: BTreeMap<_, _> = session
            .state()
            .iter()
            .cloned()
            .map(|record| (record.seq, record))
            .collect();
        let mut agents: BTreeMap<_, _> = session.agent_revisions().iter().cloned().collect();
        for record in self.state.iter() {
            if agents.contains_key(&record.seq)
                || state.get(&record.seq).is_some_and(|saved| saved != record)
            {
                return Err(JournalError::Diverged(record.seq));
            }
            state.insert(record.seq, record.clone());
        }
        for (seq, record) in self.agent_revisions.iter() {
            if state.contains_key(seq) || agents.get(seq).is_some_and(|saved| saved != record) {
                return Err(JournalError::Diverged(*seq));
            }
            agents.insert(*seq, record.clone());
        }
        let state: Vec<_> = state.into_values().collect();
        let agents: Vec<_> = agents.into_iter().collect();
        let view = SessionStateView::fold(&state, &agents)?;
        self.apply_session_fields(session);
        session.replace_state(state);
        session.replace_agent_revisions(agents);
        for (agent, history) in &self.histories {
            let Some(record) = view.agents.get(agent) else {
                continue;
            };
            if self.managed_histories.contains(agent) {
                if record.transcript_key.is_empty() {
                    session.adopt_history(history);
                } else {
                    session.adopt_subagent_history(record.transcript_key.clone(), history);
                }
            } else if !record.transcript_key.is_empty()
                && !session
                    .subagent_messages()
                    .contains_key(&record.transcript_key)
            {
                session.adopt_subagent_history(record.transcript_key.clone(), history);
            }
        }
        Ok(())
    }

    fn apply_session_fields(&self, session: &mut StoredSession) {
        session.replace_calls(self.calls.clone());
        session.replace_posts(self.posts.as_ref().clone());
        if session.token_usage != self.usage.tokens
            || session.usage_by_model() != &self.usage.by_model
        {
            session.token_usage = self.usage.tokens;
            session
                .usage_by_model_mut()
                .clone_from(&self.usage.by_model);
        }
        if let Some(title) = &self.title {
            session.set_title(title.to_string());
        }
        if self.drafts_changed {
            self.write_drafts(&mut session.meta);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalPending {
    epoch: MakimaId,
    revision: u64,
    first_seq: u64,
    count: usize,
}

pub(crate) struct AgentRevision {
    pending: JournalPending,
    candidate: SessionJournalSnapshot,
    commit: JournalCommit,
}

#[derive(Clone)]
struct StagedCommit {
    snapshot: SessionJournalSnapshot,
    pending: Option<JournalPending>,
    histories: BTreeSet<AgentId>,
}

#[derive(Clone)]
struct EmittedHistory {
    epoch: u64,
    len: usize,
    compacted: bool,
    conversation: Option<ConversationState>,
}

struct RuntimeResult {
    result: TurnResult,
    progress: StoredTurnProgress,
    stored: Option<StoredTurnResult>,
    store: Option<Arc<OffloadStore>>,
}

#[derive(Clone)]
struct PendingResult {
    conversion: Arc<Mutex<RuntimeResult>>,
    pending: JournalPending,
    terminal_generation: Option<u64>,
    delivery: Option<(AgentId, Option<String>, usize)>,
    released: bool,
    outcome: Option<TurnOutcome>,
    incarnation: Option<JournalIncarnation>,
}

#[derive(Clone)]
pub(crate) struct JournalState {
    pub(crate) snapshot: SessionJournalSnapshot,
    pub(crate) plugin_state: StateRuntime,
    ready: Arc<SessionJournalSnapshot>,
    staged: VecDeque<StagedCommit>,
    published_revision: u64,
    session_id: Option<MakimaId>,
    results: BTreeMap<(AgentId, TurnId), PendingResult>,
    delivery_bytes: BTreeMap<(AgentId, AgentId, TurnId), usize>,
    delivery_envelopes: BTreeMap<(AgentId, AgentId, TurnId), (u64, Arc<ChildDelivery>)>,
    checkpoint_error: Option<String>,
    admission_errors: BTreeMap<(AgentId, TurnId), String>,
    conversion_errors: BTreeMap<(AgentId, TurnId), String>,
    last_failed_conversion: Option<((AgentId, TurnId), String)>,
    incarnations: BTreeMap<AgentId, u64>,
    writer: Option<SessionWriter>,
    unwritten: Vec<JournalSessionRecord>,
    emitted_histories: BTreeMap<AgentId, EmittedHistory>,
    captured_unwritten: usize,
    compaction_watchers: Vec<flume::Sender<HistorySnapshot>>,
    feeds: Vec<flume::Sender<Arc<JournalSessionRecord>>>,
    /// Of the drafts that were written last, by whichever client.
    given_images: VecDeque<GivenImages>,
    /// US dollars spent since this process opened the session. The usage in
    /// the snapshot also has what earlier runs spent.
    run_cost: f64,
    /// The store does not have this session, and gets it, with everything in
    /// `unwritten`, once it has content.
    held: bool,
}

/// An owned publication lane, acquired before reading runtime state that the
/// prepared journal candidate must publish and finalize without an ordinary checkpoint.
pub struct JournalPublication {
    journal: Arc<SessionJournal>,
    publication: RwLockWriteGuardArc<()>,
}

impl JournalPublication {
    pub async fn prepare(self, commit: JournalCommit) -> Result<JournalPrepared, JournalError> {
        self.prepare_with(|_| commit).await
    }

    pub async fn prepare_with(
        self,
        build: impl FnOnce(&SessionJournalSnapshot) -> JournalCommit,
    ) -> Result<JournalPrepared, JournalError> {
        self.journal.prepare_reserved(self.publication, build).await
    }
}

pub struct JournalPrepared {
    journal: Arc<SessionJournal>,
    pending: Option<JournalPending>,
    commit: JournalCommit,
    candidate: SessionJournalSnapshot,
    fork: Option<(AgentId, Arc<serde_json::Value>)>,
    _boundary: RwLockWriteGuardArc<()>,
    _publication: RwLockWriteGuardArc<()>,
}

impl JournalPrepared {
    pub fn commit(mut self) -> Result<u64, JournalError> {
        self.install()
    }

    pub(crate) fn install_fork(
        mut self,
        agent: AgentId,
        event: Arc<serde_json::Value>,
    ) -> Result<u64, JournalError> {
        self.fork = Some((agent, event));
        self.install()
    }

    pub fn is_persistent(&self) -> bool {
        self.journal.is_persistent()
    }

    pub fn snapshot(&self) -> &SessionJournalSnapshot {
        &self.candidate
    }

    pub fn install(&mut self) -> Result<u64, JournalError> {
        Self::install_batch(&mut [&mut *self])?;
        Ok(self.candidate.revision)
    }

    pub fn install_batch(tokens: &mut [&mut Self]) -> Result<(), JournalError> {
        let mut order = (0..tokens.len()).collect::<Vec<_>>();
        order.sort_unstable_by_key(|index| Arc::as_ptr(&tokens[*index].journal));
        if order
            .windows(2)
            .any(|pair| Arc::ptr_eq(&tokens[pair[0]].journal, &tokens[pair[1]].journal))
        {
            return Err(JournalError::InvalidPending);
        }
        let journals = order
            .iter()
            .map(|index| Arc::clone(&tokens[*index].journal))
            .collect::<Vec<_>>();
        let mut guards = journals
            .iter()
            .map(|journal| journal.lock())
            .collect::<Vec<_>>();
        let mut candidates = guards
            .iter()
            .map(|state| (**state).clone())
            .collect::<Vec<_>>();
        for (index, state) in order.iter().zip(&mut candidates) {
            tokens[*index].install_locked(state)?;
        }
        for (guard, candidate) in guards.iter_mut().zip(candidates) {
            **guard = candidate;
            SessionJournal::emit_unwritten(guard);
        }
        for token in tokens.iter_mut() {
            if token.pending.take().is_none() {
                continue;
            }
            if let Some(installed) = &token.candidate.prepared_installed {
                installed.store(true, Ordering::Release);
            }
        }
        drop(guards);
        for token in tokens {
            token.journal.conversion_changed.notify(usize::MAX);
            token.journal.drain_state_notices();
        }
        Ok(())
    }

    fn install_locked(&self, state: &mut JournalState) -> Result<u64, JournalError> {
        if self.pending.is_none() {
            return Ok(self.candidate.revision);
        }
        SessionJournal::validate_incarnations(state, &self.commit.incarnations)?;
        for update in &self.commit.context_updates {
            validate_access(
                &state.plugin_state,
                &state.snapshot,
                &update.access,
                StateScope::Agent,
                true,
                None,
            )?;
            if manifest_hash(&state.snapshot, update.access.target) != update.expected {
                return Err(StateError::Conflict.into());
            }
        }
        let pending = self
            .pending
            .as_ref()
            .ok_or(JournalError::InvalidPending)?
            .clone();
        let index = state
            .staged
            .iter()
            .position(|entry| entry.pending.as_ref() == Some(&pending))
            .ok_or(JournalError::InvalidPending)?;
        if self.candidate.epoch != state.snapshot.epoch {
            return Err(JournalError::StaleCheckpoint);
        }
        let history_epochs = SessionJournal::changed_history_epochs(&state.snapshot, &self.commit);
        SessionJournal::complete_locked(state, pending, self.commit.changes.clone())?;
        let history_changes: BTreeMap<_, _> = self
            .commit
            .histories
            .iter()
            .filter(|(agent, history)| {
                state.staged[index]
                    .snapshot
                    .histories
                    .get(*agent)
                    .is_none_or(|before| {
                        before.epoch != history.epoch
                            || before.compacted != history.compacted
                            || before.conversation != history.conversation
                            || !Arc::ptr_eq(&before.messages, &history.messages)
                    })
            })
            .map(|(agent, history)| (*agent, history.clone()))
            .collect();
        state.staged[index]
            .histories
            .extend(history_changes.keys().copied());
        for entry in state.staged.iter_mut().skip(index) {
            entry.snapshot.histories.extend(history_changes.clone());
            entry
                .snapshot
                .managed_histories
                .extend(self.commit.managed_histories.clone());
        }
        state.snapshot.histories.extend(history_changes);
        state
            .snapshot
            .managed_histories
            .extend(self.commit.managed_histories.clone());
        for agent in history_epochs {
            state
                .plugin_state
                .agent_epochs
                .insert(agent, MakimaId::generate());
        }
        for address in SessionJournal::state_addresses(&self.commit) {
            state.plugin_state.reservations.remove(&address);
        }
        if let Some((agent, event)) = &self.fork {
            let turns: Vec<TurnId> =
                serde_json::from_value(event["cleared_turns"].clone()).unwrap_or_default();
            state.snapshot.clear_turns(*agent, &turns)?;
            for entry in state.staged.iter_mut().skip(index) {
                entry.snapshot.clear_turns(*agent, &turns)?;
            }
            SessionJournal::feed_fork(state, event);
            let history = &self.commit.histories[agent];
            let snapshot = Arc::make_mut(&mut state.ready);
            snapshot.context_events.push_back(Arc::clone(event));
            if let Some(draft) = event["input_draft"].as_str() {
                let chat = snapshot.chat_id(*agent);
                snapshot.update_draft(chat, Some(draft), Some(Arc::default()));
            }
            state.staged[index].histories.remove(agent);
            state.emitted_histories.insert(
                *agent,
                EmittedHistory {
                    epoch: history.epoch,
                    len: history.messages.len(),
                    compacted: history.compacted,
                    conversation: history.conversation.clone(),
                },
            );
        }
        SessionJournal::collect_ready(state);
        state.published_revision = state.published_revision.max(self.candidate.revision);
        state
            .plugin_state
            .enqueue_notices(SessionJournal::state_events(
                &self.candidate,
                &self.commit.changes,
            ));
        Ok(self.candidate.revision)
    }
}

impl Drop for JournalPrepared {
    fn drop(&mut self) {
        let Some(pending) = self.pending.take() else {
            return;
        };
        let mut state = self.journal.lock();
        if let Some(index) = state
            .staged
            .iter()
            .position(|entry| entry.pending.as_ref() == Some(&pending))
        {
            state.staged.remove(index);
        }
        for address in SessionJournal::state_addresses(&self.commit) {
            state.plugin_state.reservations.remove(&address);
        }
        SessionJournal::advance_ready(&mut state);
        self.journal.conversion_changed.notify(usize::MAX);
    }
}

#[must_use]
pub struct TerminalGuard {
    journal: Arc<SessionJournal>,
    key: (AgentId, TurnId),
    revision: u64,
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        self.journal.release_terminal(self.key, self.revision);
    }
}

pub struct SessionJournal {
    boundaries: Arc<RwLock<()>>,
    publication: Arc<RwLock<()>>,
    persistent: bool,
    state: Mutex<JournalState>,
    writer_error: Mutex<Option<String>>,
    call_ids: CallIds,
    conversion_changed: Event,
    #[cfg(test)]
    pub(crate) checkpoints: Checkpoints<JournalCheckpoint>,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum JournalCheckpoint {
    /// Inside a commit, before the journal lock is taken.
    Commit,
    /// Before a state-change notice is sent to its subscribers.
    NoticeDispatch,
}

impl Default for SessionJournal {
    fn default() -> Self {
        let snapshot = SessionJournalSnapshot::empty();
        Self {
            persistent: true,
            boundaries: Arc::new(RwLock::new(())),
            publication: Arc::new(RwLock::new(())),
            state: Mutex::new(JournalState {
                snapshot: snapshot.clone(),
                plugin_state: StateRuntime::default(),
                ready: Arc::new(snapshot),
                staged: VecDeque::new(),
                published_revision: 0,
                session_id: None,
                results: BTreeMap::new(),
                delivery_bytes: BTreeMap::new(),
                delivery_envelopes: BTreeMap::new(),
                checkpoint_error: None,
                admission_errors: BTreeMap::new(),
                conversion_errors: BTreeMap::new(),
                last_failed_conversion: None,
                incarnations: BTreeMap::new(),
                writer: None,
                unwritten: Vec::new(),
                emitted_histories: BTreeMap::new(),
                captured_unwritten: 0,
                compaction_watchers: Vec::new(),
                feeds: Vec::new(),
                given_images: VecDeque::new(),
                run_cost: 0.0,
                held: false,
            }),
            writer_error: Mutex::default(),
            call_ids: CallIds::default(),
            conversion_changed: Event::new(),
            #[cfg(test)]
            checkpoints: Checkpoints::default(),
        }
    }
}

impl SessionJournal {
    pub fn nonpersistent() -> Self {
        Self {
            persistent: false,
            ..Self::default()
        }
    }

    /// Makes checkpoints fail as a lost turn-result conversion does.
    #[cfg(test)]
    pub(crate) fn set_conversion_fault(&self, fault: Option<String>) {
        let mut state = self.lock();
        match fault {
            Some(fault) => {
                state
                    .conversion_errors
                    .insert((AgentId::generate(), TurnId::generate()), fault);
            }
            None => state.conversion_errors.clear(),
        }
    }

    #[cfg(test)]
    pub(crate) fn into_nonpersistent(mut self) -> Self {
        self.persistent = false;
        self
    }

    pub fn is_persistent(&self) -> bool {
        self.persistent
    }

    pub fn from_session(session: &StoredSession) -> Result<Self, JournalError> {
        let journal = Self::default();
        {
            let mut state = journal.lock();
            let snapshot = &mut state.snapshot;
            snapshot.state =
                JournalRecords::try_from_ordered(session.state().iter().cloned(), "state")?;
            snapshot.agent_revisions = JournalRecords::try_from_ordered(
                session.agent_revisions().iter().cloned(),
                "agent",
            )?;
            snapshot.cache_reducer(snapshot.reduced()?);
            snapshot.seq = snapshot
                .state
                .iter()
                .map(|record| record.seq)
                .chain(snapshot.agent_revisions.iter().map(|(seq, _)| *seq))
                .chain(session.sequence_high_water())
                .max()
                .unwrap_or(0);
            for record in session.agents().values() {
                let history = if record.transcript_key.is_empty() {
                    session.history_snapshot()
                } else {
                    session
                        .subagent_history_snapshot(&record.transcript_key)
                        .unwrap_or_default()
                };
                snapshot.histories.insert(record.id, history);
            }
            snapshot.seed_session_fields(session);
            state.emitted_histories = Self::history_baseline(&state.snapshot);
            state.ready = Arc::new(state.snapshot.clone());
            state.session_id = Some(session.id);
        }
        Ok(journal)
    }

    #[cfg(test)]
    pub(crate) fn from_exact_snapshot(
        session: &StoredSession,
        mut snapshot: SessionJournalSnapshot,
    ) -> Result<Self, JournalError> {
        let view = snapshot.fold()?;
        if !session.state().iter().eq(snapshot.state.iter())
            || !session
                .agent_revisions()
                .iter()
                .eq(snapshot.agent_revisions.iter())
            || session
                .sequence_high_water()
                .is_some_and(|seq| seq > snapshot.seq)
            || view
                .agents
                .keys()
                .any(|agent| !snapshot.histories.contains_key(agent))
            || snapshot
                .histories
                .keys()
                .any(|agent| !view.agents.contains_key(agent))
        {
            return Err(JournalError::Preparation(
                "exact runtime candidate does not match session state".into(),
            ));
        }
        for (agent, history) in &snapshot.histories {
            let record = &view.agents[agent];
            let saved = if record.transcript_key.is_empty() {
                session.history_snapshot()
            } else {
                session
                    .subagent_history_snapshot(&record.transcript_key)
                    .ok_or_else(|| {
                        JournalError::Preparation(
                            "exact runtime candidate has no stored history".into(),
                        )
                    })?
            };
            if saved.messages != history.messages
                || saved.compacted != history.compacted
                || saved.conversation != history.conversation
            {
                return Err(JournalError::Preparation(
                    "exact runtime history differs from published candidate".into(),
                ));
            }
        }
        let journal = Self::default();
        {
            let mut state = journal.lock();
            snapshot.seed_session_fields(session);
            state.emitted_histories = Self::history_baseline(&snapshot);
            state.snapshot = snapshot.clone();
            state.ready = Arc::new(snapshot);
            state.session_id = Some(session.id);
        }
        Ok(journal)
    }

    pub fn set_incarnation(&self, agent: AgentId, reservation: u64) {
        let mut state = self.lock();
        if state.incarnations.get(&agent) != Some(&reservation) {
            state
                .plugin_state
                .active_turns
                .retain(|(id, _), _| *id != agent);
        }
        state.incarnations.insert(agent, reservation);
        let stale: Vec<_> = state
            .results
            .iter()
            .filter(|(_, result)| {
                result.incarnation.as_ref().is_some_and(|binding| {
                    binding.agent == agent && binding.reservation != reservation
                })
            })
            .map(|(key, _)| *key)
            .collect();
        for key in stale {
            if let Some(result) = state.results.remove(&key) {
                state
                    .delivery_envelopes
                    .retain(|(_, child, turn), _| (*child, *turn) != key);
                state
                    .delivery_bytes
                    .retain(|(_, child, turn), _| (*child, *turn) != key);
                state
                    .staged
                    .retain(|entry| entry.pending.as_ref() != Some(&result.pending));
                state.conversion_errors.remove(&key);
            }
        }
        Self::advance_ready(&mut state);
        self.conversion_changed.notify(usize::MAX);
    }

    pub fn incarnation(&self, agent: AgentId) -> JournalIncarnation {
        JournalIncarnation {
            agent,
            reservation: self.lock().incarnations.get(&agent).copied().unwrap_or(0),
        }
    }

    fn validate_incarnations(
        state: &JournalState,
        bindings: &[JournalIncarnation],
    ) -> Result<(), JournalError> {
        for binding in bindings {
            if state.incarnations.get(&binding.agent).copied().unwrap_or(0) != binding.reservation {
                return Err(JournalError::StaleIncarnation(binding.agent));
            }
        }
        Ok(())
    }

    pub fn commit_for(
        &self,
        binding: JournalIncarnation,
        mut commit: JournalCommit,
    ) -> Result<u64, JournalError> {
        commit.incarnations.push(binding);
        self.commit(commit)
    }

    pub fn bind_session(&self, session: MakimaId) -> Result<(), JournalError> {
        let mut state = self.lock();
        if state.session_id.is_some_and(|id| id != session) {
            return Err(JournalError::StaleCheckpoint);
        }
        Self::set_session_id(&mut state, session);
        Ok(())
    }

    pub(crate) fn take_unwritten(&self) -> Vec<JournalSessionRecord> {
        let mut state = self.lock();
        Self::emit_unwritten(&mut state);
        state.captured_unwritten = 0;
        take(&mut state.unwritten)
    }

    /// Keeps {records}, taken by [`Self::take_unwritten`], and all later ones
    /// back until the session has content, as it is not worth saving before.
    pub(crate) fn hold(&self, mut records: Vec<JournalSessionRecord>) {
        let mut state = self.lock();
        state.captured_unwritten += records.len();
        records.append(&mut state.unwritten);
        state.unwritten = records;
        state.held = true;
    }

    /// Saves the session from now on, although it has no content yet: somebody
    /// counts on finding it in the store.
    pub fn save_held(&self) {
        let mut state = self.lock();
        state.held = false;
        Self::emit_unwritten(&mut state);
        drop(state);
        self.conversion_changed.notify(usize::MAX);
    }

    pub fn bind_writer(&self, writer: SessionWriter) -> Result<(), JournalError> {
        let mut state = self.lock();
        if state.session_id.is_some_and(|id| id != writer.session_id()) {
            return Err(JournalError::StaleCheckpoint);
        }
        Self::set_session_id(&mut state, writer.session_id());
        state.writer.get_or_insert(writer);
        Self::emit_unwritten(&mut state);
        Ok(())
    }

    #[cfg(debug_assertions)]
    pub fn record_call_for_test(&self, id: &str, op: CallOp<ToolOutput>) {
        self.record_call(id, op);
    }

    #[doc(hidden)]
    pub fn replace_writer_for_test(&self, writer: SessionWriter) {
        self.lock().writer = Some(writer);
    }

    fn set_session_id(state: &mut JournalState, id: MakimaId) {
        if state.session_id.is_none() {
            state.session_id = Some(id);
            state.snapshot.id = id;
            Arc::make_mut(&mut state.ready).id = id;
        }
    }

    pub fn has_writer(&self) -> bool {
        self.lock().writer.is_some()
    }

    /// Resolves once every change so far is saved, or with the error of a write that fails, also
    /// while its retry waits.
    pub async fn flush(&self) -> Result<(), String> {
        self.write_out(SessionWriter::drained).await
    }

    /// Like [`Self::flush`], but waits for the retries, and fails only once the writer gave up.
    pub async fn settle(&self) -> Result<(), String> {
        self.write_out(SessionWriter::mark).await
    }

    /// Resolves once a write takes too long, as one that never returns does.
    /// Cancel-safe.
    pub(crate) async fn stalled(&self) {
        loop {
            let progress = self.listen_for_progress();
            let writer = self.lock().writer.clone();
            if writer.is_some_and(|writer| writer.status().is_stalled) {
                return;
            }
            progress.await;
        }
    }

    async fn write_out(&self, saved: fn(&SessionWriter) -> Receipt) -> Result<(), String> {
        if !self.persistent {
            return Ok(());
        }
        let target = self.lock().snapshot.revision;
        loop {
            let listener = self.conversion_changed.listen();
            let ready = {
                let mut state = self.lock();
                if let Some(error) = state.conversion_errors.values().next() {
                    return Err(error.clone());
                }
                if state
                    .staged
                    .iter()
                    .all(|entry| entry.snapshot.revision > target)
                {
                    Self::emit_unwritten(&mut state);
                    Some(state.writer.as_ref().map(saved))
                } else {
                    None
                }
            };
            let Some(receipt) = ready else {
                listener.await;
                continue;
            };
            let receipt = receipt.ok_or_else(|| "session journal has no writer".to_owned())?;
            receipt.await.map_err(|error| error.to_string())?;
            let mut state = self.lock();
            state.published_revision = state.published_revision.max(target);
            return Ok(());
        }
    }

    fn history_baseline(snapshot: &SessionJournalSnapshot) -> BTreeMap<AgentId, EmittedHistory> {
        snapshot
            .histories
            .iter()
            .map(|(agent, history)| {
                (
                    *agent,
                    EmittedHistory {
                        epoch: history.epoch,
                        len: history.messages.len(),
                        compacted: history.compacted,
                        conversation: history.conversation.clone(),
                    },
                )
            })
            .collect()
    }

    pub fn context_events(&self) -> ContextEvents {
        self.projection().context_events().clone()
    }

    pub(crate) fn writer(&self) -> Option<SessionWriter> {
        self.lock().writer.clone()
    }

    pub fn session_id(&self) -> Option<MakimaId> {
        self.lock().session_id
    }

    pub fn title(&self) -> String {
        self.projection().title().to_owned()
    }

    pub fn set_title(&self, title: String) {
        let title = normalize_title(&title);
        let mut state = self.lock();
        if state.ready.title.as_deref() != Some(&title) {
            let snapshot = Arc::make_mut(&mut state.ready);
            snapshot.title = Some(Arc::from(title.as_str()));
            snapshot.updated_at = now_epoch();
            state.unwritten.push(SessionRecord::Title { title });
            Self::emit_unwritten(&mut state);
        }
    }

    /// Puts the draft {id} of one client in place of whichever there is in the
    /// chat of {agent}, `None` for the main chat. {images} is `None` for those
    /// that were given to {id} last, and never means the ones of another draft:
    /// when they are not known any more, there are none.
    pub fn set_draft(
        &self,
        id: MakimaId,
        agent: Option<AgentId>,
        text: Option<String>,
        images: Option<Vec<serde_json::Value>>,
    ) {
        let text = text.filter(|text| !text.is_empty());
        let mut state = self.lock();
        let JournalState {
            given_images: given,
            ready,
            ..
        } = &mut *state;
        let known = given.iter().position(|given| given.draft == id);
        let known = known.and_then(|at| given.remove(at));
        let images: Arc<[serde_json::Value]> = match images {
            Some(images) => images.into(),
            None => known.map_or_else(Arc::default, |known| known.images),
        };
        if !images.is_empty() {
            // Whoever wrote the draft that a chat has goes on to count on them.
            let is_current = |given: &GivenImages| {
                let draft = ready.draft(given.agent);
                draft.is_some_and(|draft| draft.images == given.images)
            };
            if given.len() >= MOST_GIVEN_IMAGES
                && let Some(oldest) = given.iter().position(|given| !is_current(given))
            {
                given.remove(oldest);
            }
            given.push_back(GivenImages {
                draft: id,
                agent,
                images: Arc::clone(&images),
            });
        }
        let before = state.ready.draft(agent).cloned().unwrap_or_default();
        let keeps_images = !images.is_empty() && before.images == images;
        let changed = (!keeps_images).then_some(images);
        let mut draft = before.clone();
        draft.change(text.as_deref(), changed.clone());
        if before == draft {
            return;
        }
        let snapshot = Arc::make_mut(&mut state.ready);
        snapshot.update_draft(agent, text.as_deref(), changed.clone());
        snapshot.updated_at = now_epoch();
        // The record of the main chat names the root: one without an agent is
        // how older builds wrote the one draft they had.
        let agent = agent.or(snapshot.root);
        self.push_draft(
            &mut state,
            SessionRecord::Draft {
                agent,
                text,
                images: changed.map(|images| images.to_vec()).unwrap_or_default(),
                keeps_images,
            },
        );
    }

    pub fn usage(&self) -> SessionUsage {
        self.lock().ready.usage.as_ref().clone()
    }

    pub fn cost(&self) -> Option<f64> {
        self.lock().ready.usage.cost
    }

    pub(crate) fn run_cost(&self) -> f64 {
        self.lock().run_cost
    }

    pub(crate) fn record_usage(&self, model: &ModelId, tokens: TokenUsage, cost: Option<f64>) {
        let mut state = self.lock();
        state.run_cost += cost.unwrap_or_default();
        let snapshot = Arc::make_mut(&mut state.ready);
        snapshot.updated_at = now_epoch();
        let usage = Arc::make_mut(&mut snapshot.usage);
        usage.tokens += tokens;
        add_cost(&mut usage.cost, cost);
        *usage.by_model.entry(model.clone()).or_default() += tokens.billed(cost);
        let record = SessionRecord::Usage {
            token_usage: usage.tokens,
            usage_by_model: usage.by_model.clone(),
        };
        self.push_record(&mut state, record);
    }

    /// An id for a tool call that no other call of the session has, `id` itself
    /// when it is free.
    pub(crate) fn claim_call_id(&self, id: &str) -> String {
        let projection = self.projection();
        self.call_ids.claim(id, |id| {
            projection.calls.contains(id)
                || projection
                    .histories
                    .values()
                    .any(|history| uses_call_id(&history.messages, id))
        })
    }

    pub(crate) fn record_call(&self, id: &str, op: CallOp<ToolOutput>) {
        self.record_calls(id, None, |_| [op]);
    }

    /// Like [`Self::record_call`] for a call that another call made. A script
    /// can make thousands, and each write of its own rewrites several pages of
    /// the database, so the record waits a moment for others.
    pub(crate) fn record_nested_call(&self, id: &str, op: CallOp<ToolOutput>) {
        let due = Instant::now() + NESTED_CALL_DELAY;
        self.record_calls(id, Some(due), |_| [op]);
    }

    /// Records that the model was told {text} in place of a result of the call
    /// {id} to {tool}, whatever the call came to.
    pub(crate) fn cut_call_short(&self, id: &str, tool: &str, text: &str) {
        let output = ToolOutput::Plain(text.into());
        let start = || CallStart {
            tool: tool.to_owned(),
            summary: tool.to_owned(),
            ..CallStart::default()
        };
        self.record_calls(id, None, |calls| {
            calls.cut_short(id, start, output).collect::<Vec<_>>()
        });
    }

    fn record_calls<Ops: IntoIterator<Item = CallOp<ToolOutput>>>(
        &self,
        id: &str,
        due: Option<Instant>,
        ops: impl FnOnce(&SavedCalls<ToolOutput>) -> Ops,
    ) {
        let mut state = self.lock();
        let ops = ops(&state.ready.calls);
        let snapshot = Arc::make_mut(&mut state.ready);
        snapshot.updated_at = now_epoch();
        let mut records = Vec::new();
        for op in ops {
            records.push(SessionRecord::Call {
                id: id.to_owned(),
                d: op.clone(),
            });
            snapshot.calls.apply(id, op);
        }
        self.push_records(&mut state, records, due);
    }

    pub fn record_post(&self, target: AgentId, post: Post) {
        let mut state = self.lock();
        let agent = state.ready.chat_id(target);
        let after_message = state
            .ready
            .histories
            .get(&target)
            .and_then(|history| history.ids.last().copied());
        let stored = StoredPost {
            agent,
            after_message,
            post,
        };
        let snapshot = Arc::make_mut(&mut state.ready);
        snapshot.updated_at = now_epoch();
        Arc::make_mut(&mut snapshot.posts).push(stored.clone());
        self.push_record(&mut state, SessionRecord::Post { d: stored });
    }

    /// Receives each history a compaction replaces from now on.
    pub fn watch_compactions(&self) -> flume::Receiver<HistorySnapshot> {
        let (watcher, dropped) = flume::unbounded();
        self.lock().compaction_watchers.push(watcher);
        dropped
    }

    pub fn projection(&self) -> Arc<SessionJournalSnapshot> {
        Arc::clone(&self.lock().ready)
    }

    pub fn snapshot(&self) -> SessionJournalSnapshot {
        self.projection().as_ref().clone()
    }

    /// The hash of {agent}'s last context record from {source}.
    pub(crate) fn recorded_context(&self, agent: AgentId, source: &str) -> Option<String> {
        self.projection()
            .state
            .iter()
            .rev()
            .find_map(|record| match &record.change {
                StateChange::Context {
                    source: recorded,
                    hash,
                    ..
                } if record.agent == Some(agent) && recorded == source => Some(hash.clone()),
                _ => None,
            })
    }

    pub(crate) fn admitted_input_turns(&self, agent: AgentId) -> Result<Vec<TurnId>, JournalError> {
        let snapshot = self.lock().snapshot.clone();
        let view = snapshot.fold()?;
        Ok(view
            .scopes
            .get(&Some(agent))
            .map_or_else(Vec::new, |scope| {
                scope
                    .admitted
                    .keys()
                    .filter(|turn| scope.turn_inputs.contains_key(turn))
                    .copied()
                    .collect()
            }))
    }

    /// The last message before {turn} took its input, or `None` while it has
    /// not. A turn that goes on after a restart records its input again, so
    /// the oldest record counts.
    pub(crate) fn message_before_turn(&self, turn: TurnId) -> Option<Option<MakimaId>> {
        self.projection()
            .state
            .iter()
            .rev()
            .take_while(|record| record.change.admitted_turn() != Some(turn))
            .filter_map(|record| match &record.change {
                StateChange::TurnInput {
                    turn: started,
                    input: None,
                    after_message,
                    ..
                } if *started == turn => Some(*after_message),
                _ => None,
            })
            .last()
    }

    pub fn checkpoint_snapshot(&self) -> Result<SessionJournalSnapshot, String> {
        let state = self.lock();
        if let Some(error) = state.conversion_errors.values().next() {
            return Err(error.clone());
        }
        Ok(state.ready.as_ref().clone())
    }

    pub fn persistence_error(&self) -> Option<String> {
        let state = self.lock();
        state
            .conversion_errors
            .values()
            .next()
            .cloned()
            .or_else(|| {
                state
                    .writer
                    .as_ref()
                    .and_then(|writer| writer.status().error.map(|error| error.to_string()))
            })
            .or_else(|| self.writer_error.lock_unpoisoned().clone())
            .or_else(|| state.checkpoint_error.clone())
            .or_else(|| state.admission_errors.values().next().cloned())
            .or_else(|| {
                state
                    .last_failed_conversion
                    .as_ref()
                    .map(|(_, error)| error.clone())
            })
    }

    /// Resolves once [`Self::persistence_error`] is not {known} any more.
    /// Cancel-safe.
    pub async fn persistence_error_changed(&self, known: Option<&str>) {
        loop {
            let changed = self.conversion_changed.listen();
            if self.persistence_error().as_deref() != known {
                return;
            }
            changed.await;
        }
    }

    pub(crate) fn set_writer_error(&self, error: Option<String>) {
        *self.writer_error.lock_unpoisoned() = error;
        self.conversion_changed.notify(usize::MAX);
    }

    pub fn set_checkpoint_error(&self, error: Option<String>) {
        self.lock().checkpoint_error = error;
        self.conversion_changed.notify(usize::MAX);
    }

    /// Reports a turn that runs without its admission journaled, until that
    /// turn's terminal checkpoint saves it.
    pub(crate) fn set_admission_error(&self, agent: AgentId, turn: TurnId, error: String) {
        self.lock().admission_errors.insert((agent, turn), error);
        self.conversion_changed.notify(usize::MAX);
    }

    /// Whether this turn's terminal record reached the published prefix.
    pub(crate) fn terminal_published(&self, agent: AgentId, turn: TurnId) -> bool {
        self.lock().ready.state.iter().rev().any(|record| {
            record.agent == Some(agent)
                && matches!(&record.change, StateChange::Turn { turn: saved, .. } if *saved == turn)
        })
    }

    pub(crate) fn clear_admission_error(&self, agent: AgentId, turn: TurnId) {
        self.lock().admission_errors.remove(&(agent, turn));
        self.conversion_changed.notify(usize::MAX);
    }

    pub(crate) fn listen_for_progress(&self) -> EventListener {
        self.conversion_changed.listen()
    }

    pub(crate) fn incarnation_terminals_ready(&self, agent: AgentId, reservation: u64) -> bool {
        let state = self.lock();
        let binding = JournalIncarnation { agent, reservation };
        // Reactivation reads the ready prefix, which can still lag converted results.
        !state
            .results
            .values()
            .any(|result| result.incarnation.as_ref() == Some(&binding))
            && !state.snapshot.state.after(state.ready.seq).any(|record| {
                record.agent == Some(agent) && matches!(record.change, StateChange::Turn { .. })
            })
    }

    pub async fn wait_terminal_conversion(
        &self,
        agent: AgentId,
        turn: TurnId,
    ) -> Result<(), String> {
        loop {
            let listener = self.conversion_changed.listen();
            {
                let state = self.lock();
                if let Some(error) = state.conversion_errors.get(&(agent, turn)) {
                    return Err(error.clone());
                }
                if let Some((key, error)) = &state.last_failed_conversion
                    && *key == (agent, turn)
                    && !state.results.contains_key(key)
                {
                    return Err(error.clone());
                }
                if !state.results.contains_key(&(agent, turn))
                    && let Some(result) =
                        state
                            .ready
                            .state
                            .iter()
                            .rev()
                            .find_map(|record| match &record.change {
                                StateChange::Turn {
                                    turn: saved,
                                    result,
                                } if *saved == turn && record.agent == Some(agent) => Some(result),
                                _ => None,
                            })
                {
                    return Self::failed_conversion(result)
                        .map_or(Ok(()), |error| Err(error.into()));
                }
                if let Some(error) = state.conversion_errors.values().next() {
                    return Err(error.clone());
                }
            }
            listener.await;
        }
    }

    pub fn transcript_key_in_use(&self, key: &str, except: Option<AgentId>) -> bool {
        self.lock()
            .snapshot
            .agent_revisions
            .iter()
            .any(|(_, record)| Some(record.id) != except && record.transcript_key == key)
    }

    pub fn agent(&self, id: AgentId) -> Option<StoredAgentRecord> {
        self.lock().snapshot.latest_agent(id)
    }

    /// Adds what {agent} spent outside any stored turn, such as a temporary
    /// helper charged to it, to its record; reactivation adds the record's
    /// usage to the turn totals.
    pub(crate) fn record_agent_usage(
        &self,
        agent: AgentId,
        usage: TokenUsage,
        cost: Option<f64>,
    ) -> Result<(), JournalError> {
        self.commit_with_apply(
            |snapshot| JournalCommit {
                agents: snapshot
                    .latest_agent(agent)
                    .map(|mut record| {
                        record.usage += StoredTokenUsage {
                            input: usage.input,
                            output: usage.output,
                            cache_creation: usage.cache_creation,
                            cache_read: usage.cache_read,
                            cost,
                        };
                        record
                    })
                    .into_iter()
                    .collect(),
                ..Default::default()
            },
            || {},
        )
        .map(|_| ())
    }

    pub fn replace_terminal_outcome_for(
        &self,
        incarnation: Option<JournalIncarnation>,
        outcome: &TurnOutcome,
    ) -> Result<(), JournalError> {
        let mut state = self.lock();
        Self::validate_incarnations(&state, &incarnation.into_iter().collect::<Vec<_>>())?;
        let key = (outcome.agent_id(), outcome.turn_id());
        if let Some(pending) = state.results.get_mut(&key) {
            pending.outcome = Some(outcome.clone());
            return Ok(());
        }
        let result = state
            .snapshot
            .state
            .iter()
            .rev()
            .find_map(|record| match &record.change {
                StateChange::Turn { turn, result }
                    if record.agent == Some(key.0) && *turn == key.1 =>
                {
                    Some(result.clone())
                }
                _ => None,
            });
        let Some(mut result) = result else {
            return Err(JournalError::InvalidPending);
        };
        if Self::failed_conversion(&result).is_some() {
            return Ok(());
        }
        result.outcome = outcome.clone().into();
        let candidate = Self::apply_commit(
            &state.snapshot,
            JournalCommit {
                changes: vec![JournalChange {
                    agent: Some(key.0),
                    generation: 0,
                    change: StateChange::Turn {
                        turn: key.1,
                        result,
                    },
                }],
                ..Default::default()
            },
        )?;
        state.snapshot = candidate.clone();
        state.staged.push_back(StagedCommit {
            snapshot: candidate,
            pending: None,
            histories: BTreeSet::new(),
        });
        Self::advance_ready(&mut state);
        Ok(())
    }

    pub fn record_terminal(
        self: &Arc<Self>,
        result: TurnResult,
        store: Option<Arc<OffloadStore>>,
    ) -> Result<Option<TerminalGuard>, JournalError> {
        self.record_terminal_for(None, result, store)
    }

    pub fn record_terminal_for(
        self: &Arc<Self>,
        incarnation: Option<JournalIncarnation>,
        result: TurnResult,
        store: Option<Arc<OffloadStore>>,
    ) -> Result<Option<TerminalGuard>, JournalError> {
        self.stage_terminal(incarnation, result, store, 0, Vec::new())
    }

    /// Stages the record that ends a turn, with {changes} in the same commit.
    /// While the record is held, a second call returns another guard for it.
    /// {changes} that no new record would carry are an error.
    pub(crate) fn stage_terminal(
        self: &Arc<Self>,
        incarnation: Option<JournalIncarnation>,
        result: TurnResult,
        store: Option<Arc<OffloadStore>>,
        generation: u64,
        changes: Vec<JournalChange>,
    ) -> Result<Option<TerminalGuard>, JournalError> {
        let key = (result.outcome.agent_id(), result.outcome.turn_id());
        let mut state = self.lock();
        if !changes.is_empty() && (!self.persistent || state.results.contains_key(&key)) {
            return Err(JournalError::TerminalChanges(key.1));
        }
        if !self.persistent {
            return Ok(None);
        }
        Self::validate_incarnations(&state, &incarnation.clone().into_iter().collect::<Vec<_>>())?;
        if let Some(staged) = state.results.get(&key) {
            return Ok((!staged.released).then(|| TerminalGuard {
                journal: Arc::clone(self),
                key,
                revision: staged.pending.revision,
            }));
        }
        let history = state.snapshot.histories.get(&key.0).cloned();
        let pending = Self::stage_locked(
            &mut state,
            JournalCommit {
                changes,
                histories: history
                    .map(|history| (key.0, history))
                    .into_iter()
                    .collect(),
                managed_histories: [key.0].into(),
                ..Default::default()
            },
            2,
        )?;
        let revision = pending.revision;
        state.results.insert(
            key,
            PendingResult {
                conversion: Arc::new(Mutex::new(RuntimeResult {
                    result,
                    progress: StoredTurnProgress::default(),
                    stored: None,
                    store,
                })),
                pending,
                terminal_generation: Some(generation),
                delivery: None,
                released: false,
                outcome: None,
                incarnation,
            },
        );
        Ok(Some(TerminalGuard {
            journal: Arc::clone(self),
            key,
            revision,
        }))
    }

    fn release_terminal(self: &Arc<Self>, key: (AgentId, TurnId), revision: u64) {
        let mut state = self.lock();
        let Some(result) = state.results.get_mut(&key) else {
            return;
        };
        if result.released || result.pending.revision != revision {
            return;
        }
        result.released = true;
        drop(state);
        self.spawn_conversion(key);
    }

    pub(crate) fn pending_deliveries(
        &self,
        parent: AgentId,
    ) -> Result<Vec<PendingDeliveryEnvelope>, String> {
        let state = self.lock();
        let reduced = state
            .snapshot
            .reduced()
            .map_err(|error| error.to_string())?;
        let mut deliveries = Vec::new();
        for (id, op, sequence) in reduced.deliveries(parent) {
            if !matches!(op, StoredDeliveryOp::Queued(_)) {
                continue;
            }
            let envelope = state
                .delivery_envelopes
                .get(&(parent, id.0, id.1))
                .map(|(_, delivery)| Arc::clone(delivery));
            deliveries.push((sequence, id.0, id.1, envelope));
        }
        for ((target, child, turn), (sequence, delivery)) in &state.delivery_envelopes {
            if *target == parent && reduced.delivery(parent, (*child, *turn)).is_none() {
                deliveries.push((*sequence, *child, *turn, Some(Arc::clone(delivery))));
            }
        }
        deliveries.sort_by_key(|(sequence, _, _, _)| *sequence);
        Ok(deliveries)
    }

    /// The background calls of {agent} whose results it has not received.
    pub(crate) fn background_calls(
        &self,
        agent: AgentId,
    ) -> Result<Vec<(MakimaId, StoredBackgroundCall)>, String> {
        let state = self.lock();
        let reduced = state
            .snapshot
            .reduced()
            .map_err(|error| error.to_string())?;
        Ok(reduced
            .background_calls(agent)
            .map(|(id, call)| (id, call.clone()))
            .collect())
    }

    pub fn queue_delivery_for(
        self: &Arc<Self>,
        parent: AgentId,
        delivery: Arc<ChildDelivery>,
        preview_bytes: usize,
        incarnations: &[JournalIncarnation],
    ) -> Result<bool, DeliveryRejection> {
        if !self.persistent {
            return Err(DeliveryRejection::ParentUnavailable);
        }
        let child = delivery.result.outcome.agent_id();
        let turn = delivery.result.outcome.turn_id();
        let key = (child, turn);
        let mut state = self.lock();
        Self::validate_incarnations(&state, incarnations)
            .map_err(|error| DeliveryRejection::Journal(error.to_string()))?;
        let reduced = state
            .snapshot
            .reduced()
            .map_err(|_| DeliveryRejection::ParentUnavailable)?;
        if state.delivery_bytes.contains_key(&(parent, child, turn))
            || reduced.delivery(parent, key).is_some()
        {
            return Ok(false);
        }
        let mut sizes: BTreeMap<_, _> = state
            .delivery_bytes
            .iter()
            .filter(|((owner, _, _), _)| *owner == parent)
            .map(|(key, size)| (*key, *size))
            .collect();
        for ((child, turn), op, _) in reduced.deliveries(parent) {
            if let StoredDeliveryOp::Queued(delivery) = op {
                sizes
                    .entry((parent, child, turn))
                    .or_insert_with(|| restored_preview_bytes(delivery));
            }
        }
        DeliveryInboxUsage::from_sizes(sizes.into_iter().filter_map(|((_, source, id), size)| {
            matches!(
                reduced.delivery(parent, (source, id)),
                None | Some(StoredDeliveryOp::Queued(_))
            )
            .then_some(size)
        }))
        .admit(preview_bytes)?;
        let target = (parent, delivery.label.clone(), preview_bytes);
        let (spawn, sequence) = if let Some(result) = state.results.get_mut(&key) {
            if result.delivery.is_some() {
                return Err(DeliveryRejection::ParentUnavailable);
            }
            result.delivery = Some(target);
            (false, result.pending.first_seq + 1)
        } else {
            let stored = reduced.result(child, turn).cloned();
            let pending = Self::stage_locked(&mut state, JournalCommit::default(), 1)
                .map_err(|_| DeliveryRejection::ParentUnavailable)?;
            let sequence = pending.first_seq;
            state.results.insert(
                key,
                PendingResult {
                    conversion: Arc::new(Mutex::new(RuntimeResult {
                        result: delivery.result.clone(),
                        progress: StoredTurnProgress::default(),
                        stored,
                        store: None,
                    })),
                    pending,
                    terminal_generation: None,
                    delivery: Some(target),
                    released: true,
                    outcome: None,
                    incarnation: None,
                },
            );
            (true, sequence)
        };
        state
            .delivery_bytes
            .insert((parent, child, turn), preview_bytes);
        state
            .delivery_envelopes
            .insert((parent, child, turn), (sequence, delivery));
        drop(state);
        if spawn {
            self.spawn_conversion(key);
        }
        Ok(true)
    }

    fn failed_conversion(result: &StoredTurnResult) -> Option<&str> {
        match &result.outcome.status {
            StoredTurnStatus::Failed { failure }
                if failure.diagnostic.starts_with(CONVERSION_FAILED) =>
            {
                Some(&failure.diagnostic)
            }
            _ => None,
        }
    }

    fn spawn_conversion(self: &Arc<Self>, key: (AgentId, TurnId)) {
        let Some(conversion) = self
            .lock()
            .results
            .get(&key)
            .map(|result| Arc::clone(&result.conversion))
        else {
            return;
        };
        let inline = {
            let mut runtime = conversion.lock_unpoisoned();
            if runtime.stored.is_none() {
                runtime.stored = runtime.result.to_stored(MakimaId::generate(), None).ok();
            }
            runtime.stored.clone()
        };
        if let Some(stored) = inline
            && self.complete_conversion(key, &conversion, stored).is_ok()
        {
            return;
        }

        let journal = Arc::clone(self);
        smol::spawn(async move {
            for retry in CONVERSION_RETRY_DELAYS.into_iter().map(Some).chain([None]) {
                let (session, inline_session) = {
                    let state = journal.lock();
                    if state.results.get(&key).is_none_or(|result| {
                        !Arc::ptr_eq(&result.conversion, &conversion)
                    }) {
                        return;
                    }
                    (state.session_id, state.snapshot.epoch)
                };
                let expected = Arc::clone(&conversion);
                let converted = smol::unblock(move || {
                    let mut runtime = expected.lock_unpoisoned();
                    if let Some(stored) = &runtime.stored {
                        return Ok(stored.clone());
                    }
                    let RuntimeResult { result, progress, store, .. } = &mut *runtime;
                    let stored = result.to_stored_with_progress(
                        progress, session.unwrap_or(inline_session), session.and(store.as_deref()),
                    )?;
                    runtime.stored = Some(stored.clone());
                    Ok::<_, TurnResultStorageError>(stored)
                }).await;
                let error = match converted {
                    Ok(stored) => match journal.complete_conversion(key, &conversion, stored) {
                        Ok(()) => return,
                        Err(error) => error.to_string(),
                    },
                    Err(error) => error.to_string(),
                };
                if let Some(delay) = retry {
                    if !journal.record_conversion_error(key, &conversion, error.clone()) {
                        return;
                    }
                    tracing::warn!(%error, agent_id = %key.0, turn_id = %key.1, "turn result is unsaved; persistence will retry");
                    smol::Timer::after(delay).await;
                } else {
                    journal.fail_conversion(key, &conversion, error);
                }
            }
        }).detach();
    }

    fn fail_conversion(
        &self,
        key: (AgentId, TurnId),
        expected: &Arc<Mutex<RuntimeResult>>,
        error: String,
    ) {
        let (mut outcome, provenance, duration_ms, background_calls) = {
            let runtime = expected.lock_unpoisoned();
            (
                StoredTurnOutcome::from(runtime.result.outcome.clone()),
                runtime.result.provenance.clone().into(),
                runtime.result.duration_ms,
                runtime.result.background_calls.clone(),
            )
        };
        let diagnostic = format!("{CONVERSION_FAILED}{error}");
        outcome.status = StoredTurnStatus::Failed {
            failure: StoredTurnFailure {
                kind: StoredTurnFailureKind::Internal,
                diagnostic: diagnostic.clone(),
                user_message: diagnostic.clone(),
                retryable: false,
            },
        };
        // A terminal record clears the admission on replay even though the payload was lost.
        let stored = StoredTurnResult {
            outcome,
            text: StoredPayload::Inline(String::new()),
            output: StoredPayload::Inline(Vec::new()),
            provenance,
            duration_ms,
            background_calls,
        };
        let mut state = self.lock();
        if state
            .results
            .get(&key)
            .is_none_or(|result| !Arc::ptr_eq(&result.conversion, expected))
        {
            return;
        }
        tracing::error!(%error, agent_id = %key.0, turn_id = %key.1, "turn result persistence retries exhausted");
        state.last_failed_conversion = Some((key, diagnostic));
        if let Err(error) = self.complete_conversion_locked(&mut state, key, stored) {
            tracing::error!(%error, agent_id = %key.0, turn_id = %key.1, "failed to install terminal failure record");
            if let Some(result) = state.results.remove(&key)
                && let Some(entry) = state
                    .staged
                    .iter_mut()
                    .find(|entry| entry.pending.as_ref() == Some(&result.pending))
            {
                entry.pending = None;
            }
            state
                .delivery_envelopes
                .retain(|(_, child, turn), _| (*child, *turn) != key);
            state
                .delivery_bytes
                .retain(|(_, child, turn), _| (*child, *turn) != key);
            state.conversion_errors.remove(&key);
            Self::advance_ready(&mut state);
            self.conversion_changed.notify(usize::MAX);
        }
    }

    fn record_conversion_error(
        &self,
        key: (AgentId, TurnId),
        expected: &Arc<Mutex<RuntimeResult>>,
        error: String,
    ) -> bool {
        let mut state = self.lock();
        if state
            .results
            .get(&key)
            .is_none_or(|result| !Arc::ptr_eq(&result.conversion, expected))
        {
            return false;
        }
        state.conversion_errors.insert(key, error);
        self.conversion_changed.notify(usize::MAX);
        true
    }

    fn complete_conversion(
        &self,
        key: (AgentId, TurnId),
        expected: &Arc<Mutex<RuntimeResult>>,
        stored: StoredTurnResult,
    ) -> Result<(), JournalError> {
        let mut state = self.lock();
        let Some(result) = state.results.get(&key) else {
            return Ok(());
        };
        if !Arc::ptr_eq(&result.conversion, expected) {
            return Ok(());
        }
        self.complete_conversion_locked(&mut state, key, stored)
    }

    fn complete_conversion_locked(
        &self,
        state: &mut JournalState,
        key: (AgentId, TurnId),
        mut stored: StoredTurnResult,
    ) -> Result<(), JournalError> {
        let result = &state.results[&key];
        if let Some(binding) = &result.incarnation {
            Self::validate_incarnations(state, from_ref(binding))?;
        }
        let failed = Self::failed_conversion(&stored).is_some();
        if !failed && let Some(outcome) = &result.outcome {
            stored.outcome = outcome.clone().into();
        }
        let mut changes = Vec::with_capacity(result.pending.count);
        if let Some(generation) = result.terminal_generation {
            changes.push(JournalChange {
                agent: Some(key.0),
                generation,
                change: StateChange::Turn {
                    turn: key.1,
                    result: stored.clone(),
                },
            });
        }
        if let Some((parent, label, preview_bytes)) = &result.delivery {
            changes.push(JournalChange {
                agent: Some(*parent),
                generation: 0,
                change: StateChange::Delivery {
                    id: key,
                    op: StoredDeliveryOp::Queued(Box::new(StoredDelivery {
                        label: label.clone(),
                        preview_bytes: Some(*preview_bytes),
                        held: false,
                        result: stored,
                    })),
                },
            });
        }
        if let Err(error) = Self::complete_locked(state, result.pending.clone(), changes) {
            tracing::warn!(%error, agent_id = %key.0, turn_id = %key.1, "terminal journal conversion could not commit");
            state.conversion_errors.insert(key, error.to_string());
            self.conversion_changed.notify(usize::MAX);
            return Err(error);
        }
        if failed {
            state
                .delivery_envelopes
                .retain(|(_, child, turn), _| (*child, *turn) != key);
        }
        state.results.remove(&key);
        state.conversion_errors.remove(&key);
        Self::advance_ready(state);
        self.conversion_changed.notify(usize::MAX);
        Ok(())
    }

    pub fn try_publication_read(&self) -> Option<RwLockReadGuardArc<()>> {
        self.publication.try_read_arc()
    }

    pub async fn publication_read(&self) -> RwLockReadGuardArc<()> {
        self.publication.read_arc().await
    }

    pub async fn boundary_read(&self) -> RwLockReadGuardArc<()> {
        self.boundaries.read_arc().await
    }

    pub async fn prepare(
        self: &Arc<Self>,
        commit: JournalCommit,
    ) -> Result<JournalPrepared, JournalError> {
        self.prepare_with(|_| commit).await
    }

    pub async fn reserve_publication(self: &Arc<Self>) -> JournalPublication {
        JournalPublication {
            journal: Arc::clone(self),
            publication: self.publication.write_arc().await,
        }
    }

    pub async fn prepare_with(
        self: &Arc<Self>,
        build: impl FnOnce(&SessionJournalSnapshot) -> JournalCommit,
    ) -> Result<JournalPrepared, JournalError> {
        self.reserve_publication().await.prepare_with(build).await
    }

    async fn prepare_reserved(
        self: &Arc<Self>,
        publication: RwLockWriteGuardArc<()>,
        build: impl FnOnce(&SessionJournalSnapshot) -> JournalCommit,
    ) -> Result<JournalPrepared, JournalError> {
        let mut build = Some(build);
        let boundary = self.boundaries.write_arc().await;
        loop {
            let listener = self.conversion_changed.listen();
            {
                let mut state = self.lock();
                if let Some(error) = state.conversion_errors.values().next() {
                    return Err(JournalError::Preparation(error.clone()));
                }
                if state.staged.is_empty() {
                    let builder = build.take().ok_or(JournalError::InvalidPending)?;
                    let mut commit = builder(&state.snapshot);
                    if commit.changes.is_empty()
                        && commit.state_edits.is_empty()
                        && commit.context_updates.is_empty()
                        && commit.histories.is_empty()
                        && commit.state_epoch_agents.is_empty()
                        && commit.managed_histories.is_empty()
                    {
                        return Err(JournalError::InvalidPending);
                    }
                    if !commit.agents.is_empty() {
                        return Err(JournalError::PreparedAgents);
                    }
                    Self::validate_incarnations(&state, &commit.incarnations)?;
                    self.resolve_state_edits(&mut state, &mut commit)?;
                    let mut candidate = Self::apply_commit(&state.snapshot, commit.clone())?;
                    candidate.calls = state.ready.calls.clone();
                    candidate.posts = Arc::clone(&state.ready.posts);
                    candidate.prepared_installed = Some(Arc::new(AtomicBool::new(false)));
                    let pending = if commit.changes.is_empty() {
                        let mut staged = state.snapshot.clone();
                        staged.revision = candidate.revision;
                        let pending = JournalPending {
                            epoch: staged.epoch,
                            revision: staged.revision,
                            first_seq: staged.seq,
                            count: 0,
                        };
                        state.snapshot = staged.clone();
                        state.staged.push_back(StagedCommit {
                            snapshot: staged,
                            pending: Some(pending.clone()),
                            histories: BTreeSet::new(),
                        });
                        pending
                    } else {
                        Self::stage_locked(
                            &mut state,
                            JournalCommit::default(),
                            commit.changes.len(),
                        )?
                    };
                    state.plugin_state.reservations.extend(
                        Self::state_addresses(&commit)
                            .into_iter()
                            .map(|address| (address, pending.revision)),
                    );
                    return Ok(JournalPrepared {
                        journal: Arc::clone(self),
                        pending: Some(pending),
                        commit,
                        candidate,
                        fork: None,
                        _boundary: boundary,
                        _publication: publication,
                    });
                }
            }
            listener.await;
        }
    }

    /// Records the config with `admission`, the changes that admit the turn
    /// it was prepared for, in one commit, so neither lands without the other.
    pub(crate) fn record_config_with_context_for(
        &self,
        incarnation: JournalIncarnation,
        generation: u64,
        config: StoredAgentConfig,
        options: Option<StoredOptions>,
        context_updates: Vec<ContextUpdate>,
        admission: Vec<JournalChange>,
    ) -> Result<u64, JournalError> {
        self.record_config_bound(
            Some(incarnation.clone()),
            incarnation.agent,
            generation,
            config,
            options,
            context_updates,
            admission,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn record_config_bound(
        &self,
        incarnation: Option<JournalIncarnation>,
        agent: AgentId,
        generation: u64,
        mut config: StoredAgentConfig,
        options: Option<StoredOptions>,
        context_updates: Vec<ContextUpdate>,
        admission: Vec<JournalChange>,
    ) -> Result<u64, JournalError> {
        self.commit_with(|snapshot| {
            let latest = snapshot
                .state
                .iter()
                .rev()
                .find_map(|record| match &record.change {
                    StateChange::Config(config) if record.agent == Some(agent) => Some(config),
                    _ => None,
                });
            config.options = options.unwrap_or_else(|| {
                latest
                    .map(|config| config.options.clone())
                    .unwrap_or(config.options.clone())
            });
            let config = (latest != Some(&config)).then_some(JournalChange {
                agent: Some(agent),
                generation,
                change: StateChange::Config(config),
            });
            JournalCommit {
                incarnations: incarnation.into_iter().collect(),
                context_updates,
                changes: config.into_iter().chain(admission).collect(),
                ..Default::default()
            }
        })
    }

    pub(crate) fn record_rules_with_apply(
        &self,
        incarnation: Option<JournalIncarnation>,
        rules: Vec<StoredRule>,
        yolo: Option<bool>,
        apply: impl FnOnce(),
    ) -> Result<u64, JournalError> {
        self.commit_with_apply(
            |snapshot| {
                let latest = snapshot
                    .state
                    .iter()
                    .rev()
                    .find_map(|record| match &record.change {
                        StateChange::Rules { rules, yolo } if record.agent.is_none() => {
                            Some((rules, *yolo))
                        }
                        _ => None,
                    });
                let unchanged = latest == Some((&rules, yolo));
                JournalCommit {
                    incarnations: incarnation.into_iter().collect(),
                    changes: if unchanged {
                        Vec::new()
                    } else {
                        vec![JournalChange {
                            agent: None,
                            generation: 0,
                            change: StateChange::Rules { rules, yolo },
                        }]
                    },
                    ..Default::default()
                }
            },
            apply,
        )
    }

    pub fn commit(&self, commit: JournalCommit) -> Result<u64, JournalError> {
        self.commit_with(|_| commit)
    }

    pub fn commit_with(
        &self,
        build: impl FnOnce(&SessionJournalSnapshot) -> JournalCommit,
    ) -> Result<u64, JournalError> {
        self.commit_with_apply(build, || ())
    }

    pub(crate) fn commit_with_apply(
        &self,
        build: impl FnOnce(&SessionJournalSnapshot) -> JournalCommit,
        apply: impl FnOnce(),
    ) -> Result<u64, JournalError> {
        self.commit_with_receipts(build, apply)
            .map(|(revision, _)| revision)
    }

    pub(crate) fn agent_revision_blocked(&self) -> bool {
        let state = self.lock();
        state.writer.is_some() && !state.staged.is_empty()
    }

    pub(crate) fn begin_agent_revision(
        &self,
        mut commit: JournalCommit,
    ) -> Result<Option<(AgentRevision, Receipt)>, JournalError> {
        let mut state = self.lock();
        let Some(writer) = state.writer.clone() else {
            let (_, events) = self.commit_locked(&mut state, commit)?;
            state.plugin_state.enqueue_notices(events);
            drop(state);
            self.drain_state_notices();
            return Ok(None);
        };
        if !state.staged.is_empty() {
            return Err(JournalError::AgentPublicationPending);
        }
        self.resolve_state_edits(&mut state, &mut commit)?;
        let candidate = Self::apply_commit(&state.snapshot, commit.clone())?;
        // The writer gets the revision directly, so what was held goes first.
        state.held = false;
        Self::emit_unwritten(&mut state);
        let mut persisted = state.clone();
        Self::collect_entry(
            &mut persisted,
            StagedCommit {
                snapshot: candidate.clone(),
                pending: None,
                histories: commit.histories.keys().copied().collect(),
            },
        );
        let record = persisted
            .unwritten
            .pop()
            .ok_or(JournalError::InvalidPending)?;
        let pending = JournalPending {
            epoch: candidate.epoch,
            revision: candidate.revision,
            first_seq: state.snapshot.seq + 1,
            count: 0,
        };
        // Reserve the sequence range without making the agent visible. Later commits
        // can stage behind this entry; only the writer can publish the reserved range.
        state.snapshot.revision = candidate.revision;
        state.snapshot.seq = candidate.seq;
        let snapshot = state.snapshot.clone();
        state.staged.push_back(StagedCommit {
            snapshot,
            pending: Some(pending.clone()),
            histories: BTreeSet::new(),
        });
        state.plugin_state.reservations.extend(
            Self::state_addresses(&commit)
                .into_iter()
                .map(|address| (address, pending.revision)),
        );
        Ok(Some((
            AgentRevision {
                pending,
                candidate,
                commit,
            },
            writer.append_agent_revision(record),
        )))
    }

    pub(crate) fn finish_agent_revision(
        &self,
        revision: AgentRevision,
        ack: Result<AppendAck, WriterError>,
    ) -> Result<(), JournalError> {
        let AgentRevision {
            pending,
            candidate,
            commit,
        } = revision;
        let mut state = self.lock();
        let entry = state.staged.pop_front().expect("reserved agent revision");
        debug_assert_eq!(entry.pending.as_ref(), Some(&pending));
        for address in Self::state_addresses(&commit) {
            state.plugin_state.reservations.remove(&address);
        }
        if ack.is_ok() {
            let histories = commit.histories.keys().copied().collect();
            let history_epochs = Self::changed_history_epochs(&entry.snapshot, &commit);
            let merge = |snapshot: &mut SessionJournalSnapshot| {
                snapshot
                    .state
                    .extend(candidate.state.after(pending.first_seq - 1).cloned());
                snapshot.agent_revisions.extend(
                    candidate
                        .agent_revisions
                        .after(pending.first_seq - 1)
                        .cloned(),
                );
                snapshot.histories.extend(commit.histories.clone());
                snapshot.reducer = None;
            };
            merge(&mut state.snapshot);
            for entry in &mut state.staged {
                merge(&mut entry.snapshot);
            }
            for agent in history_epochs {
                state
                    .plugin_state
                    .agent_epochs
                    .insert(agent, MakimaId::generate());
            }
            let later = take(&mut state.unwritten);
            let captured = take(&mut state.captured_unwritten);
            Self::collect_entry(
                &mut state,
                StagedCommit {
                    snapshot: candidate.clone(),
                    pending: None,
                    histories,
                },
            );
            Self::capture_unwritten(&mut state);
            state.unwritten = later;
            state.captured_unwritten = captured;
            state.published_revision = pending.revision;
            state
                .plugin_state
                .enqueue_notices(Self::state_events(&candidate, &commit.changes));
        }
        Self::advance_ready(&mut state);
        drop(state);
        self.conversion_changed.notify(usize::MAX);
        ack.map(|_| ()).map_err(Into::into)
    }

    pub(crate) fn commit_state_edit(&self, edit: StateEdit) -> Result<StateRevision, JournalError> {
        let (_, events) = self.commit_with_receipts(
            |_| JournalCommit {
                state_edits: vec![edit],
                ..Default::default()
            },
            || (),
        )?;
        events
            .first()
            .map(|event| event.revision)
            .ok_or(JournalError::InvalidPending)
    }

    fn commit_with_receipts(
        &self,
        build: impl FnOnce(&SessionJournalSnapshot) -> JournalCommit,
        apply: impl FnOnce(),
    ) -> Result<(u64, Vec<StateChangeEvent>), JournalError> {
        #[cfg(test)]
        self.checkpoints.hit(JournalCheckpoint::Commit);
        let mut state = self.lock();
        let commit = build(&state.snapshot);
        let (revision, events) = self.commit_locked(&mut state, commit)?;
        apply();
        state.plugin_state.enqueue_notices(events.clone());
        drop(state);
        self.drain_state_notices();
        Ok((revision, events))
    }

    fn commit_locked(
        &self,
        state: &mut JournalState,
        mut commit: JournalCommit,
    ) -> Result<(u64, Vec<StateChangeEvent>), JournalError> {
        Self::validate_incarnations(state, &commit.incarnations)?;
        self.resolve_state_edits(state, &mut commit)?;
        let history_epochs = Self::changed_history_epochs(&state.snapshot, &commit);
        let changes = commit.changes.clone();
        let retired_deliveries: Vec<_> = commit
            .changes
            .iter()
            .filter_map(|change| {
                if let StateChange::Delivery {
                    id: (child, turn),
                    op,
                } = &change.change
                    && !matches!(op, StoredDeliveryOp::Queued(_))
                {
                    change.agent.map(|parent| (parent, *child, *turn))
                } else {
                    None
                }
            })
            .collect();
        let histories = commit.histories.keys().copied().collect();
        let candidate = Self::apply_commit(&state.snapshot, commit)?;
        for key in retired_deliveries {
            state.delivery_bytes.remove(&key);
            state.delivery_envelopes.remove(&key);
        }
        if candidate.revision == state.snapshot.revision {
            return Ok((candidate.revision, Vec::new()));
        }
        let revision = candidate.revision;
        let events = Self::state_events(&candidate, &changes);
        for agent in history_epochs {
            state
                .plugin_state
                .agent_epochs
                .insert(agent, MakimaId::generate());
        }
        state.snapshot = candidate.clone();
        state.staged.push_back(StagedCommit {
            snapshot: candidate,
            pending: None,
            histories,
        });
        Self::advance_ready(state);
        Ok((revision, events))
    }

    fn resolve_context_updates(
        &self,
        state: &JournalState,
        commit: &mut JournalCommit,
    ) -> Result<(), JournalError> {
        let mut roots = BTreeSet::new();
        for update in &commit.context_updates {
            if !std::ptr::eq(self, update.access.journal.as_ref()) {
                return Err(StateError::StaleAccess.into());
            }
            validate_access(
                &state.plugin_state,
                &state.snapshot,
                &update.access,
                StateScope::Agent,
                true,
                None,
            )?;
            if !roots.insert(update.access.target)
                || state.plugin_state.reservations.contains_key(&(
                    Some(update.access.target),
                    context_address(CONTEXT_MANIFEST),
                ))
                || manifest_hash(&state.snapshot, update.access.target) != update.expected
            {
                return Err(StateError::Conflict.into());
            }
        }
        let mut addresses = BTreeSet::new();
        for change in commit.changes.iter().chain(
            commit
                .context_updates
                .iter()
                .flat_map(|update| &update.changes),
        ) {
            if let StateChange::Context { source, .. } = &change.change {
                let address = (change.agent, context_address(source.as_str()));
                if !addresses.insert(address.clone())
                    || state.plugin_state.reservations.contains_key(&address)
                {
                    return Err(StateError::Conflict.into());
                }
            }
        }
        for update in &commit.context_updates {
            let generation = commit
                .changes
                .iter()
                .rev()
                .find(|change| change.agent == Some(update.access.target))
                .map(|change| change.generation)
                .or_else(|| {
                    state
                        .snapshot
                        .state
                        .iter()
                        .rev()
                        .find(|record| record.agent == Some(update.access.target))
                        .map(|record| record.generation)
                })
                .unwrap_or_default();
            commit
                .changes
                .extend(update.changes.iter().cloned().map(|mut change| {
                    change.generation = generation;
                    change
                }));
        }
        Ok(())
    }

    fn resolve_state_edits(
        &self,
        state: &mut JournalState,
        commit: &mut JournalCommit,
    ) -> Result<(), JournalError> {
        self.resolve_context_updates(state, commit)?;
        let mut addresses = BTreeSet::new();
        for change in &commit.changes {
            if let StateChange::Plugin { key, .. } = &change.change {
                if state
                    .plugin_state
                    .reservations
                    .contains_key(&(change.agent, key.clone()))
                {
                    return Err(StateError::Conflict.into());
                }
                if !addresses.insert((change.agent, key.clone())) {
                    return Err(StateError::Conflict.into());
                }
                validate_record(change, 1)?;
            }
        }
        for edit in &commit.state_edits {
            if !std::ptr::eq(self, edit.access.journal.as_ref()) {
                return Err(StateError::StaleAccess.into());
            }
            validate_access(
                &state.plugin_state,
                &state.snapshot,
                &edit.access,
                edit.spec.scope,
                true,
                commit
                    .agents
                    .iter()
                    .rev()
                    .find(|record| record.id == edit.access.target),
            )?;
            let address = edit.address();
            if !addresses.insert(address.clone())
                || state.plugin_state.reservations.contains_key(&address)
            {
                return Err(StateError::Conflict.into());
            }
            let current = read_slot(&state.snapshot, address.0, &address.1, edit.spec.version);
            if edit
                .expect
                .is_some_and(|expected| expected != current.revision)
            {
                return Err(StateError::Conflict.into());
            }
            if current.version > edit.spec.version {
                return Err(StateError::NewerVersion {
                    stored: current.version,
                    registered: edit.spec.version,
                }
                .into());
            }
            let change = edit.change();
            validate_record(&change, 1)?;
            commit.changes.push(change);
        }
        Ok(())
    }

    fn state_addresses(commit: &JournalCommit) -> BTreeSet<(Option<AgentId>, String)> {
        commit
            .changes
            .iter()
            .filter_map(|change| match &change.change {
                StateChange::Plugin { key, .. } => Some((change.agent, key.clone())),
                StateChange::Context { source, .. } => {
                    Some((change.agent, context_address(source.as_str())))
                }
                _ => None,
            })
            .chain(commit.context_updates.iter().map(|update| {
                (
                    Some(update.access.target),
                    context_address(CONTEXT_MANIFEST),
                )
            }))
            .collect()
    }

    fn changed_history_epochs(
        snapshot: &SessionJournalSnapshot,
        commit: &JournalCommit,
    ) -> BTreeSet<AgentId> {
        let mut agents = commit.state_epoch_agents.clone();
        agents.extend(commit.histories.iter().filter_map(|(agent, history)| {
            snapshot
                .histories
                .get(agent)
                .filter(|before| {
                    before.epoch != history.epoch || before.compacted != history.compacted
                })
                .map(|_| *agent)
        }));
        agents
    }

    fn state_events(
        snapshot: &SessionJournalSnapshot,
        changes: &[JournalChange],
    ) -> Vec<StateChangeEvent> {
        changes
            .iter()
            .filter_map(|change| match &change.change {
                StateChange::Plugin { key, version, .. } => Some(StateChangeEvent {
                    key: key.clone(),
                    agent: change.agent,
                    revision: read_slot(snapshot, change.agent, key, *version).revision,
                    reason: StateChangeReason::Commit,
                }),
                _ => None,
            })
            .collect()
    }

    pub fn stage(
        &self,
        commit: JournalCommit,
        pending_change_count: usize,
    ) -> Result<JournalPending, JournalError> {
        let mut state = self.lock();
        Self::stage_locked(&mut state, commit, pending_change_count)
    }

    fn stage_locked(
        state: &mut JournalState,
        commit: JournalCommit,
        pending_change_count: usize,
    ) -> Result<JournalPending, JournalError> {
        Self::validate_incarnations(state, &commit.incarnations)?;
        if !commit.state_edits.is_empty() || !commit.context_updates.is_empty() {
            return Err(JournalError::InvalidPending);
        }
        for address in Self::state_addresses(&commit) {
            if state.plugin_state.reservations.contains_key(&address) {
                return Err(StateError::Conflict.into());
            }
        }
        for change in &commit.changes {
            if let StateChange::Plugin { .. } = &change.change {
                validate_record(change, 1)?;
            }
        }
        if pending_change_count == 0 {
            return Err(JournalError::InvalidPending);
        }
        let history_epochs = Self::changed_history_epochs(&state.snapshot, &commit);
        let histories = commit.histories.keys().copied().collect();
        let mut candidate = Self::apply_commit(&state.snapshot, commit)?;
        if candidate.revision == state.snapshot.revision {
            candidate.revision = candidate
                .revision
                .checked_add(1)
                .ok_or(JournalError::SequenceExhausted)?;
        }
        let first_seq = candidate
            .seq
            .checked_add(1)
            .ok_or(JournalError::SequenceExhausted)?;
        candidate.seq = candidate
            .seq
            .checked_add(
                u64::try_from(pending_change_count).map_err(|_| JournalError::SequenceExhausted)?,
            )
            .ok_or(JournalError::SequenceExhausted)?;
        let pending = JournalPending {
            epoch: candidate.epoch,
            revision: candidate.revision,
            first_seq,
            count: pending_change_count,
        };
        for agent in history_epochs {
            state
                .plugin_state
                .agent_epochs
                .insert(agent, MakimaId::generate());
        }
        state.snapshot = candidate.clone();
        state.staged.push_back(StagedCommit {
            snapshot: candidate,
            pending: Some(pending.clone()),
            histories,
        });
        Ok(pending)
    }

    pub fn complete(
        &self,
        pending: JournalPending,
        changes: Vec<JournalChange>,
    ) -> Result<(), JournalError> {
        if changes.len() != pending.count {
            return Err(JournalError::InvalidPending);
        }
        let mut state = self.lock();
        Self::complete_locked(&mut state, pending, changes)?;
        Self::advance_ready(&mut state);
        self.conversion_changed.notify(usize::MAX);
        Ok(())
    }

    fn complete_locked(
        state: &mut JournalState,
        pending: JournalPending,
        changes: Vec<JournalChange>,
    ) -> Result<(), JournalError> {
        let index = state
            .staged
            .iter()
            .position(|entry| entry.pending.as_ref() == Some(&pending))
            .ok_or(JournalError::InvalidPending)?;
        if pending.epoch != state.snapshot.epoch || changes.len() > pending.count {
            return Err(JournalError::InvalidPending);
        }
        for change in &changes {
            let address = match &change.change {
                StateChange::Plugin { key, .. } => Some((change.agent, key.clone())),
                StateChange::Context { source, .. } => {
                    Some((change.agent, context_address(source)))
                }
                _ => None,
            };
            if address.as_ref().is_some_and(|address| {
                state
                    .plugin_state
                    .reservations
                    .get(address)
                    .is_some_and(|revision| *revision != pending.revision)
            }) {
                return Err(StateError::Conflict.into());
            }
            if matches!(&change.change, StateChange::Plugin { .. }) {
                validate_record(change, pending.first_seq)?;
            }
        }
        let records: Vec<_> = changes
            .into_iter()
            .enumerate()
            .map(|(offset, change)| StoredStateRecord {
                seq: pending.first_seq + offset as u64,
                agent: change.agent,
                generation: change.generation,
                change: change.change,
            })
            .collect();
        let mut reduced = state.staged[index].snapshot.reduced()?;
        for record in &records {
            reduced.apply_record(record)?;
        }
        let mut through = state.staged[index].snapshot.seq;
        let mut snapshots = Vec::with_capacity(state.staged.len() - index);
        for entry in state.staged.iter().skip(index) {
            let mut snapshot = entry.snapshot.clone();
            let mut suffix: Vec<_> = snapshot
                .state
                .after(through)
                .map(|record| (record.seq, Some(record), None))
                .chain(
                    snapshot
                        .agent_revisions
                        .after(through)
                        .map(|(seq, agent)| (*seq, None, Some(agent))),
                )
                .collect();
            suffix.sort_by_key(|(seq, _, _)| *seq);
            for (seq, record, agent) in suffix {
                if let Some(record) = record {
                    reduced.apply_record(record)?;
                }
                if let Some(agent) = agent {
                    reduced.apply_agent(seq, agent)?;
                }
            }
            through = snapshot.seq;
            snapshot.state.extend(records.iter().cloned());
            snapshot.cache_reducer(reduced.clone());
            snapshots.push(snapshot);
        }
        let mut logical = state.snapshot.clone();
        logical.state.extend(records.iter().cloned());
        logical.cache_reducer(reduced);
        for (entry, snapshot) in state.staged.iter_mut().skip(index).zip(snapshots) {
            entry.snapshot = snapshot;
        }
        state.staged[index].pending = None;
        state.snapshot = logical;
        Ok(())
    }

    fn advance_ready(state: &mut JournalState) {
        Self::collect_ready(state);
        Self::emit_unwritten(state);
    }

    fn emit_unwritten(state: &mut JournalState) {
        Self::emit_unwritten_by(state, None);
    }

    fn emit_unwritten_by(state: &mut JournalState, due: Option<Instant>) {
        Self::capture_unwritten(state);
        state.held = state.held && !state.ready.has_content();
        if !state.held
            && let Some(writer) = &state.writer
            && !state.unwritten.is_empty()
        {
            let records = take(&mut state.unwritten);
            drop(match due {
                Some(due) => writer.append_by(records, due),
                None => writer.append(records),
            });
            state.captured_unwritten = 0;
        }
    }

    fn capture_unwritten(state: &mut JournalState) {
        Self::feed_unwritten(state);
        for record in &state.unwritten[state.captured_unwritten.min(state.unwritten.len())..] {
            let records = match record {
                SessionRecord::Group { records } => records.as_slice(),
                _ => from_ref(record),
            };
            for record in records {
                if matches!(
                    record,
                    SessionRecord::Msg { .. }
                        | SessionRecord::Compaction { .. }
                        | SessionRecord::History { .. }
                ) && let Ok(event) = serde_json::to_value(record)
                {
                    let snapshot = Arc::make_mut(&mut state.ready);
                    append_context_events(&mut snapshot.context_events, event);
                }
            }
        }
        state.captured_unwritten = state.unwritten.len();
    }

    fn collect_ready(state: &mut JournalState) {
        while state
            .staged
            .front()
            .is_some_and(|entry| entry.pending.is_none())
        {
            if let Some(entry) = state.staged.pop_front() {
                Self::collect_entry(state, entry);
            }
        }
    }

    fn collect_entry(state: &mut JournalState, mut entry: StagedCommit) {
        entry.snapshot.id = state.ready.id;
        entry.snapshot.updated_at = now_epoch();
        entry.snapshot.drafts = state.ready.drafts.clone();
        entry.snapshot.drafts_changed = state.ready.drafts_changed;
        entry.snapshot.context_events = state.ready.context_events.clone();
        entry.snapshot.title = state.ready.title.clone();
        entry.snapshot.cwd = Arc::clone(&state.ready.cwd);
        entry.snapshot.model = state.ready.model.clone();
        entry.snapshot.root = state.ready.root;
        entry.snapshot.usage = Arc::clone(&state.ready.usage);
        entry.snapshot.calls = state.ready.calls.clone();
        entry.snapshot.posts = Arc::clone(&state.ready.posts);
        let mut records: Vec<_> = entry
            .snapshot
            .state
            .after(state.ready.seq)
            .map(|record| (record.seq, SessionRecord::State { d: record.clone() }))
            .chain(
                entry
                    .snapshot
                    .agent_revisions
                    .after(state.ready.seq)
                    .map(|(seq, agent)| {
                        (
                            *seq,
                            SessionRecord::Agent {
                                seq: *seq,
                                d: agent.clone(),
                            },
                        )
                    }),
            )
            .collect();
        records.sort_by_key(|(seq, _)| *seq);
        if let Some(root) = records.iter().rev().find_map(|(_, record)| match record {
            SessionRecord::Agent { d, .. } if d.parent.is_none() => Some(d.id),
            _ => None,
        }) && Some(root) != entry.snapshot.root
        {
            entry.snapshot.root = Some(root);
            entry.snapshot.refresh_root_header();
        } else if let Some(config) = records.iter().rev().find_map(|(_, record)| match record {
            SessionRecord::State { d } if d.agent.is_some() && d.agent == entry.snapshot.root => {
                match &d.change {
                    StateChange::Config(config) => Some(config),
                    _ => None,
                }
            }
            _ => None,
        }) {
            entry.snapshot.set_root_header(config);
        }
        let mut records: Vec<_> = records.into_iter().map(|(_, record)| record).collect();
        for agent in entry.histories {
            let Some(history) = entry.snapshot.histories.get(&agent) else {
                continue;
            };
            let previous = state.emitted_histories.get(&agent);
            let appended = previous.is_none_or(|previous| {
                previous.epoch == history.epoch && previous.len <= history.messages.len()
            });
            if appended {
                let start = previous.map_or(0, |previous| previous.len);
                let messages = history.ids.iter().zip(history.messages.iter()).skip(start);
                records.extend(messages.map(|(id, message)| SessionRecord::Msg {
                    id: *id,
                    agent,
                    d: message.clone(),
                }));
            } else {
                if history.compacted
                    && let Some(dropped) = state.ready.histories.get(&agent)
                {
                    state
                        .compaction_watchers
                        .retain(|watcher| watcher.send(dropped.clone()).is_ok());
                }
                records.push(SessionRecord::Compaction {
                    agent,
                    messages: history.messages.as_ref().clone(),
                    ids: history.ids.as_ref().clone(),
                    covered: history.covered,
                    retained: history.retained.as_ref().clone(),
                });
            }
            if previous.is_none_or(|previous| {
                previous.compacted != history.compacted
                    || previous.conversation != history.conversation
            }) {
                records.push(SessionRecord::History {
                    agent,
                    compacted: history.compacted,
                    conversation: history.conversation.clone(),
                });
            }
            if entry.snapshot.title.is_none()
                && entry
                    .snapshot
                    .latest_agent(agent)
                    .is_some_and(|record| record.parent.is_none())
                && let Some(title) = generate_title(&history.messages)
            {
                entry.snapshot.title = Some(Arc::from(title.as_str()));
                records.push(SessionRecord::Title { title });
            }
            state.emitted_histories.insert(
                agent,
                EmittedHistory {
                    epoch: history.epoch,
                    len: history.messages.len(),
                    compacted: history.compacted,
                    conversation: history.conversation.clone(),
                },
            );
        }
        state.unwritten.extend(SessionRecord::group(records));
        state.ready = Arc::new(entry.snapshot);
    }

    fn apply_commit(
        snapshot: &SessionJournalSnapshot,
        commit: JournalCommit,
    ) -> Result<SessionJournalSnapshot, JournalError> {
        if commit.agents.is_empty()
            && commit.changes.is_empty()
            && commit.histories.is_empty()
            && commit.state_epoch_agents.is_empty()
            && commit.managed_histories.is_empty()
        {
            return Ok(snapshot.clone());
        }
        let mut reduced = snapshot.reduced()?;
        let mut candidate = snapshot.clone();
        candidate.revision = candidate
            .revision
            .checked_add(1)
            .ok_or(JournalError::SequenceExhausted)?;
        for mut record in commit.agents {
            candidate.seq = candidate
                .seq
                .checked_add(1)
                .ok_or(JournalError::SequenceExhausted)?;
            record.created_seq = reduced
                .agents
                .get(&record.id)
                .map_or(candidate.seq, |saved| saved.created_seq);
            record.updated_seq = candidate.seq;
            reduced.apply_agent(candidate.seq, &record)?;
            candidate.agent_revisions.push((candidate.seq, record));
        }
        for change in commit.changes {
            candidate.seq = candidate
                .seq
                .checked_add(1)
                .ok_or(JournalError::SequenceExhausted)?;
            let record = StoredStateRecord {
                seq: candidate.seq,
                agent: change.agent,
                generation: change.generation,
                change: change.change,
            };
            reduced.apply_record(&record)?;
            candidate.state.push(record);
        }
        candidate.histories.extend(commit.histories);
        candidate.managed_histories.extend(commit.managed_histories);
        candidate.cache_reducer(reduced);
        Ok(candidate)
    }

    pub fn acknowledge(&self, snapshot: &SessionJournalSnapshot) -> Result<(), JournalError> {
        let mut state = self.lock();
        if snapshot.epoch != state.ready.epoch
            || snapshot.revision > state.ready.revision
            || snapshot
                .prepared_installed
                .as_ref()
                .is_some_and(|installed| !installed.load(Ordering::Acquire))
        {
            return Err(JournalError::StaleCheckpoint);
        }
        state.published_revision = state.published_revision.max(snapshot.revision);
        Ok(())
    }

    pub fn published_revision(&self) -> u64 {
        self.lock().published_revision
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, JournalState> {
        self.state.lock_unpoisoned()
    }
}

#[cfg(test)]
mod tests;
