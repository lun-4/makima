//! A client's copy of a journal projection, kept up from the records alone.
//!
//! It starts from the loader a reopened session goes through, then takes one
//! record at a time through the same reducer and history types as the journal.

use std::sync::{Arc, LazyLock};

use imbl::ordmap::Entry;
use makima_domain::ModelId;
use makima_domain::id::{AgentId, MakimaId};
use makima_providers::Message;
use makima_storage::now_epoch;
use makima_storage::session_state::{StateChange, StateFoldError, StoredStateRecord};
use makima_storage::sessions::{
    SessionError, SessionRecord, append_context_events, compaction_ids, decode_log_record,
    load_values, next_epoch,
};
use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;

use super::{
    Cursor, Head, JournalError, JournalMessage, SessionJournal, SessionJournalSnapshot,
    SessionUsage, StoredSession,
};
use crate::HistorySnapshot;
use crate::session::writer::Record;

const REPLAY_NAME: &str = "session replay";
const UNKNOWN_MODEL: &str = "unknown";

static RELEASED: LazyLock<Arc<SessionJournalSnapshot>> =
    LazyLock::new(|| Arc::new(SessionJournalSnapshot::empty()));

#[derive(Debug, Error)]
pub enum ReplicaError {
    #[error(transparent)]
    Load(#[from] SessionError),
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error(transparent)]
    State(#[from] StateFoldError),
    #[error("journal record does not decode: {0}")]
    Record(#[from] serde_json::Error),
    #[error("the journal was not loaded: {0}")]
    NotLoaded(String),
    #[error("a journal starts with its header, and only there")]
    MisplacedHeader,
}

/// A record and the JSON it came as, which the context events keep.
struct ReplicaRecord {
    record: Record,
    event: Value,
}

impl ReplicaRecord {
    fn decode(event: Value) -> Result<Self, ReplicaError> {
        Ok(Self {
            record: Record::deserialize(&event)?,
            event,
        })
    }
}

/// Where a client is in the journal that the worker tells.
#[derive(Default)]
pub struct JournalPlace {
    /// A whole journal is on its way.
    is_replaying: bool,
    log_version: Option<u32>,
    /// The ord of the next record, `None` without a store.
    next_ord: Option<u64>,
    saved: Option<u64>,
}

impl JournalPlace {
    pub fn follow<R, S>(&mut self, message: &JournalMessage<R, S>) {
        match message {
            JournalMessage::Start { after_ord } => {
                self.saved = *after_ord;
                self.next_ord = after_ord.map(|ord| ord + 1);
                self.is_replaying = after_ord.is_none();
            }
            JournalMessage::Stored { ord, .. } => {
                self.saved = *ord;
                self.next_ord = ord.map(|ord| ord + 1);
            }
            JournalMessage::CaughtUp(Head {
                log_version,
                next_ord,
            }) => {
                self.is_replaying = false;
                self.log_version = *log_version;
                self.next_ord = *next_ord;
            }
            JournalMessage::Live(_) => self.next_ord = self.next_ord.map(|ord| ord + 1),
            JournalMessage::Saved { ord, later } => {
                self.saved = Some(*ord);
                self.next_ord = Some(ord + 1 + later);
            }
        }
    }

    /// Where to go on after the connection was lost. `None` starts over: a
    /// record that was not saved may never be, or land under another ord.
    pub fn cursor(&self) -> Option<Cursor> {
        let after_ord = self.saved?;
        (!self.is_replaying && self.next_ord == Some(after_ord + 1)).then_some(Cursor {
            after_ord,
            log_version: self.log_version,
        })
    }
}

pub struct JournalReplica {
    snapshot: Arc<SessionJournalSnapshot>,
    /// Whether nobody was shown `snapshot` yet.
    fresh: bool,
    /// The records so far while a whole journal is replayed.
    replay: Option<Vec<Value>>,
    /// Received, and applied once somebody looks.
    pending: Vec<ReplicaRecord>,
}

impl Default for JournalReplica {
    fn default() -> Self {
        Self {
            snapshot: Arc::clone(&RELEASED),
            fresh: false,
            replay: None,
            pending: Vec::new(),
        }
    }
}

impl JournalReplica {
    pub fn receive(&mut self, message: JournalMessage<Value, Value>) -> Result<(), ReplicaError> {
        match message {
            JournalMessage::Start { after_ord } => {
                if after_ord.is_none() {
                    self.replay = Some(Vec::new());
                    self.pending.clear();
                }
            }
            JournalMessage::Stored { ord: _, record } => match &mut self.replay {
                Some(replay) => replay.push(record),
                None => self
                    .pending
                    .push(ReplicaRecord::decode(decode_log_record(record))?),
            },
            JournalMessage::CaughtUp(_) => {
                if let Some(records) = self.replay.take() {
                    let session: StoredSession = load_values(records, REPLAY_NAME)?;
                    self.snapshot = SessionJournal::from_session(&session)?.projection();
                    // The log has numbers of commits too, and the journal may still
                    // give the last of those to a record. Whoever looks for what is
                    // new after this one would miss that record.
                    let snapshot = Arc::make_mut(&mut self.snapshot);
                    let state = snapshot.state.iter().map(|record| record.seq);
                    let agents = snapshot.agent_revisions.iter().map(|(seq, _)| *seq);
                    snapshot.seq = state.chain(agents).max().unwrap_or_default();
                    self.fresh = true;
                }
            }
            JournalMessage::Live(record) => self.pending.push(ReplicaRecord::decode(record)?),
            JournalMessage::Saved { .. } => {}
        }
        Ok(())
    }

    pub fn projection(&mut self) -> Result<Arc<SessionJournalSnapshot>, ReplicaError> {
        let mut shown = Arc::clone(&RELEASED);
        self.fresh = true;
        self.refresh(&mut shown)?;
        Ok(shown)
    }

    /// Brings {shown} up to date and tells whether it changed. It lets go of
    /// what {shown} held first: nobody else holding that, the histories grow
    /// in place instead of being copied.
    pub fn refresh(
        &mut self,
        shown: &mut Arc<SessionJournalSnapshot>,
    ) -> Result<bool, ReplicaError> {
        if self.pending.is_empty() && !self.fresh {
            return Ok(false);
        }
        self.fresh = false;
        *shown = Arc::clone(&RELEASED);
        let applied = self.apply_pending();
        *shown = Arc::clone(&self.snapshot);
        applied.map(|()| true)
    }

    fn apply_pending(&mut self) -> Result<(), ReplicaError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let snapshot = Arc::make_mut(&mut self.snapshot);
        snapshot.updated_at = now_epoch();
        self.pending
            .drain(..)
            .try_for_each(|record| snapshot.apply(record))
    }
}

impl SessionJournalSnapshot {
    /// A session whose full journal replays to this snapshot, for a journal
    /// without a store.
    pub fn to_session(&self) -> StoredSession {
        let model = self
            .model
            .clone()
            .unwrap_or_else(|| ModelId::new(UNKNOWN_MODEL, UNKNOWN_MODEL));
        let mut session = StoredSession::new(model, &self.cwd);
        session.id = self.id;
        session.updated_at = self.updated_at;
        session.meta = self.seed_meta.as_ref().clone();
        session.set_parent(self.parent.clone());
        session.replace_agent_revisions(self.agent_revisions.to_vec());
        session.replace_state(self.state.to_vec());
        if let Some(history) = self.root_history() {
            session.adopt_history(history);
        }
        session.replace_context_events(self.context_events.clone());
        self.apply_session_fields(&mut session);
        self.write_drafts(&mut session.meta);
        session
    }

    fn apply(&mut self, record: ReplicaRecord) -> Result<(), ReplicaError> {
        let ReplicaRecord { record, mut event } = record;
        let SessionRecord::Group { records } = record else {
            return self.apply_record(record, event);
        };
        let Value::Array(events) = event["records"].take() else {
            return Ok(());
        };
        records
            .into_iter()
            .zip(events)
            .try_for_each(|(record, event)| self.apply_record(record, event))
    }

    fn apply_record(&mut self, record: Record, event: Value) -> Result<(), ReplicaError> {
        match record {
            SessionRecord::Group { .. } | SessionRecord::Header { .. } => {
                return Err(ReplicaError::MisplacedHeader);
            }
            SessionRecord::State { d } => {
                self.apply_state(d)?;
            }
            SessionRecord::Agent { seq, d } => {
                let mut reduced = self.reduced()?;
                reduced.apply_agent(seq, &d)?;
                let new_root = d.parent.is_none() && self.root != Some(d.id);
                if new_root {
                    self.root = Some(d.id);
                }
                self.agent_revisions.push((seq, d));
                self.cache_reducer(reduced);
                self.moved_to(seq);
                if new_root {
                    self.refresh_root_header();
                }
            }
            SessionRecord::Msg { id, agent, d } => {
                self.append_messages(agent, [(id, d)]);
                self.append_event(event);
            }
            SessionRecord::Input { d, messages } => {
                if let Some(agent) = d.agent {
                    self.append_messages(agent, messages);
                }
                self.apply_state(d)?;
                self.append_event(event);
            }
            SessionRecord::Compaction {
                agent,
                messages,
                ids,
                covered,
                retained,
            } => {
                let ids = compaction_ids(ids, messages.len());
                self.edit_history(agent, |history| {
                    history.epoch = next_epoch();
                    history.messages = Arc::new(messages);
                    history.ids = Arc::new(ids);
                    history.covered = covered;
                    history.retained = Arc::new(retained);
                });
                self.append_event(event);
            }
            SessionRecord::History {
                agent,
                compacted,
                conversation,
            } => {
                self.edit_history(agent, |history| {
                    history.compacted = compacted;
                    history.conversation = conversation;
                });
                self.append_event(event);
            }
            SessionRecord::Fork {
                agent,
                target: _,
                note_id: _,
                note: _,
                conversation,
                input_draft,
                cleared_turns,
            } => {
                self.append_event(event);
                let history = HistorySnapshot::forked(&self.context_events, agent, conversation)?;
                self.edit_history(agent, |before| *before = history);
                self.clear_turns(agent, &cleared_turns)?;
                if let Some(draft) = input_draft {
                    let chat = self.chat_id(agent);
                    self.update_draft(chat, Some(&draft), Some(Arc::default()));
                }
            }
            SessionRecord::Out { id, d } => {
                self.calls.insert_output(&id, d);
            }
            SessionRecord::Call { id, d } => self.calls.apply(&id, d),
            SessionRecord::Post { d } => Arc::make_mut(&mut self.posts).push(d),
            SessionRecord::Draft {
                agent,
                text,
                images,
                keeps_images,
            } => {
                let changed = (!keeps_images).then(|| images.into());
                let chat = agent.and_then(|agent| self.chat_id(agent));
                self.update_draft(chat, text.as_deref(), changed);
            }
            SessionRecord::Title { title } => self.title = Some(Arc::from(title)),
            SessionRecord::Usage {
                token_usage,
                usage_by_model,
            } => self.usage = Arc::new(SessionUsage::new(token_usage, usage_by_model)),
            SessionRecord::Meta { .. } => return Err(ReplicaError::MisplacedHeader),
        }
        Ok(())
    }

    fn apply_state(&mut self, record: StoredStateRecord) -> Result<(), ReplicaError> {
        let mut reduced = self.reduced()?;
        reduced.apply_record(&record)?;
        if let StateChange::Config(config) = &record.change
            && record.agent.is_some()
            && record.agent == self.root
        {
            self.set_root_header(config);
        }
        let seq = record.seq;
        self.state.push(record);
        self.cache_reducer(reduced);
        self.moved_to(seq);
        Ok(())
    }

    fn moved_to(&mut self, seq: u64) {
        self.seq = self.seq.max(seq);
        self.revision += 1;
    }

    fn append_event(&mut self, event: Value) {
        append_context_events(&mut self.context_events, event);
    }

    fn append_messages(
        &mut self,
        agent: AgentId,
        messages: impl IntoIterator<Item = (MakimaId, Message)>,
    ) {
        self.edit_history(agent, |history| {
            let (ids, contents) = (
                Arc::make_mut(&mut history.ids),
                Arc::make_mut(&mut history.messages),
            );
            for (id, message) in messages {
                ids.push(id);
                contents.push(message);
            }
        });
    }

    fn edit_history(&mut self, agent: AgentId, edit: impl FnOnce(&mut HistorySnapshot)) {
        match self.histories.entry(agent) {
            Entry::Occupied(mut history) => edit(history.get_mut()),
            Entry::Vacant(slot) => edit(slot.insert(HistorySnapshot::default())),
        }
        self.revision += 1;
    }
}
