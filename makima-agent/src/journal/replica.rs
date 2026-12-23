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
    ContextEntry, SessionError, SessionRecord, append_context_events, context_entries,
    decode_log_record, load_values, next_epoch,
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

pub struct JournalReplica {
    snapshot: Arc<SessionJournalSnapshot>,
    /// Whether nobody was shown `snapshot` yet.
    fresh: bool,
    /// The records so far while a whole journal is replayed.
    replay: Option<Vec<Value>>,
    /// Received, and applied once somebody looks.
    pending: Vec<ReplicaRecord>,
    log_version: Option<u32>,
    /// The ord of the next record, `None` without a store.
    next_ord: Option<u64>,
    saved: Option<u64>,
}

impl Default for JournalReplica {
    fn default() -> Self {
        Self {
            snapshot: Arc::clone(&RELEASED),
            fresh: false,
            replay: None,
            pending: Vec::new(),
            log_version: None,
            next_ord: None,
            saved: None,
        }
    }
}

impl JournalReplica {
    pub fn receive(&mut self, message: JournalMessage<Value, Value>) -> Result<(), ReplicaError> {
        match message {
            JournalMessage::Start { after_ord } => {
                self.saved = after_ord;
                self.next_ord = after_ord.map(|ord| ord + 1);
                if after_ord.is_none() {
                    self.replay = Some(Vec::new());
                    self.pending.clear();
                }
            }
            JournalMessage::Stored { ord, record } => {
                self.saved = ord;
                self.next_ord = ord.map(|ord| ord + 1);
                match &mut self.replay {
                    Some(replay) => replay.push(record),
                    None => self
                        .pending
                        .push(ReplicaRecord::decode(decode_log_record(record))?),
                }
            }
            JournalMessage::CaughtUp(Head {
                log_version,
                next_ord,
            }) => {
                if let Some(records) = self.replay.take() {
                    let session: StoredSession = load_values(records, REPLAY_NAME)?;
                    self.snapshot = SessionJournal::from_session(&session)?.projection();
                    self.fresh = true;
                }
                self.log_version = log_version;
                self.next_ord = next_ord;
            }
            JournalMessage::Live(record) => {
                self.next_ord = self.next_ord.map(|ord| ord + 1);
                self.pending.push(ReplicaRecord::decode(record)?);
            }
            JournalMessage::Saved { ord } => self.saved = Some(ord),
        }
        Ok(())
    }

    /// Where to go on after the connection was lost. `None` starts over: a
    /// record that was not saved may never be, or land under another ord.
    pub fn cursor(&self) -> Option<Cursor> {
        let after_ord = self.saved?;
        (self.replay.is_none() && self.next_ord == Some(after_ord + 1)).then_some(Cursor {
            after_ord,
            log_version: self.log_version,
        })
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
        session.replace_context_events(self.context_events.to_vec());
        self.apply_session_fields(&mut session);
        session.meta.input_draft = self.draft().map(str::to_owned);
        session.meta.draft_images = self.draft_images.to_vec();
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
                let ids = if ids.len() == messages.len() {
                    ids
                } else {
                    messages.iter().map(|_| MakimaId::generate()).collect()
                };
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
                cleared_turns: _,
            } => {
                self.append_event(event);
                let (ids, messages) = forked(context_entries(&self.context_events, agent)?)?;
                self.edit_history(agent, |history| {
                    *history = HistorySnapshot {
                        epoch: next_epoch(),
                        compacted: false,
                        conversation: Some(conversation),
                        messages: Arc::new(messages),
                        ids: Arc::new(ids),
                        covered: None,
                        retained: Arc::default(),
                    };
                });
                if let Some(draft) = input_draft {
                    self.update_draft(
                        Some(draft.as_str()).filter(|draft| !draft.is_empty()),
                        Vec::new(),
                    );
                }
            }
            SessionRecord::Out { id, d } => {
                Arc::make_mut(&mut self.tool_outputs).insert(id, Arc::new(d));
            }
            SessionRecord::Post { d } => Arc::make_mut(&mut self.posts).push(d),
            SessionRecord::Draft { text, images } => self.update_draft(text.as_deref(), images),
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
        append_context_events(Arc::make_mut(&mut self.context_events), event);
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

pub(super) fn forked(
    entries: Vec<ContextEntry>,
) -> Result<(Vec<MakimaId>, Vec<Message>), ReplicaError> {
    entries
        .into_iter()
        .map(|entry| {
            Ok((
                entry.id(),
                match entry {
                    ContextEntry::Message { d, .. } => serde_json::from_value(d)?,
                    ContextEntry::Note { note, .. } => Message::observation(note),
                },
            ))
        })
        .collect()
}
