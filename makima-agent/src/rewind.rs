use crate::{
    AgentRef, History, HistorySnapshot, ToolOutput,
    actor::{ActorError, ActorIdleGuard},
    journal::{JournalCommit, JournalError, SessionJournal, SessionJournalSnapshot},
    session::writer::WriterError,
    subagents::format_subagents,
};
use makima_domain::{
    conversation::ConversationState,
    id::{AgentId, MakimaId},
};
use makima_providers::{Message, TokenUsage};
use makima_storage::{
    session_state::ParentLink, sessions::ContextEntry, sessions::RetainedMessage,
    sessions::SessionRecord, sessions::context_entries, sessions::next_epoch,
};
use std::{collections::HashSet, sync::Arc};
use thiserror::Error;
use tracing::warn;

const REWIND_NOTE: &str = "This conversation was rewound.";
const FILE_WARNING: &str = "Files may differ from what the conversation says. Files, tasks, mode, and session state have not been restored.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RewindTargetId {
    Message(MakimaId),
    PlanningSession,
}

#[derive(Debug, Clone)]
pub struct RewindTarget {
    pub id: RewindTargetId,
    pub prompt: Option<Message>,
    pub cut_off: bool,
}

#[derive(Debug, Error)]
pub enum RewindError {
    #[error("the agent is not idle; interrupt its turn before rewinding")]
    Busy,
    #[error("the rewind target is not available")]
    InvalidTarget,
    #[error(transparent)]
    Actor(#[from] ActorError),
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error("rewind context: {0}")]
    Context(String),
    #[error("rewind could not be saved: {0}")]
    Persistence(String),
}

pub enum RewindOutcome {
    Fork {
        history: HistorySnapshot,
        draft: String,
        warning: Option<WriterError>,
    },
    PlanningSession(ParentLink),
}

pub struct RewindGuard {
    agent: AgentRef,
    idle: ActorIdleGuard,
    journal: Arc<SessionJournal>,
    projection: Arc<SessionJournalSnapshot>,
    targets: Vec<RewindTarget>,
    parent: Option<ParentLink>,
}

impl AgentRef {
    pub fn begin_rewind(&self) -> Result<RewindGuard, RewindError> {
        let journal = self.manager().journal();
        let actor = self
            .actor()
            .map_err(|error| RewindError::Context(error.to_string()))?;
        let idle = actor.prepare_rewind().map_err(|error| match error {
            ActorError::Busy => RewindError::Busy,
            error => RewindError::Actor(error),
        })?;
        let projection = journal.projection();
        let events = projection.context_events();
        let active = context_entries(events, self.id())
            .map_err(|error| RewindError::Context(error.to_string()))?;
        let active: HashSet<_> = active.iter().map(ContextEntry::id).collect();
        let mut targets = Vec::new();
        let mut seen = HashSet::new();
        // Each prompt's message and every copy compactions made of it, in
        // journal order.
        let mut copies: Vec<Vec<MakimaId>> = Vec::new();
        for event in events {
            if event["agent"] != serde_json::json!(self.id()) {
                continue;
            }
            match event["t"].as_str() {
                Some("msg") => {
                    let Ok(prompt) = serde_json::from_value::<Message>(event["d"].clone()) else {
                        continue;
                    };
                    if !History::is_user_input_message(&prompt) {
                        continue;
                    }
                    let id = serde_json::from_value(event["id"].clone())
                        .map_err(|error| RewindError::Context(error.to_string()))?;
                    if seen.insert(id) {
                        targets.push(RewindTarget {
                            id: RewindTargetId::Message(id),
                            prompt: Some(prompt),
                            cut_off: !active.contains(&id),
                        });
                        copies.push(vec![id]);
                    }
                }
                Some("compaction") => {
                    let retained: Vec<RetainedMessage> =
                        serde_json::from_value(event["retained"].clone()).unwrap_or_default();
                    for RetainedMessage { id, origin } in retained {
                        if let Some(ids) = copies.iter_mut().find(|ids| ids.contains(&origin)) {
                            ids.push(id);
                        }
                    }
                }
                _ => {}
            }
        }
        // A prompt targets its copy on the active branch, so a rewind cuts the
        // branch the user is on; one cut off everywhere targets its latest.
        for (target, ids) in targets.iter_mut().zip(&copies) {
            let id = ids
                .iter()
                .rev()
                .find(|id| active.contains(id))
                .or(ids.last())
                .copied();
            if let Some(id) = id {
                target.id = RewindTargetId::Message(id);
                target.cut_off = !active.contains(&id);
            }
        }
        let parent = (projection.root_agent_id() == Some(self.id()))
            .then(|| projection.parent().cloned())
            .flatten();
        if parent.is_some() {
            targets.push(RewindTarget {
                id: RewindTargetId::PlanningSession,
                prompt: None,
                cut_off: false,
            });
        }
        Ok(RewindGuard {
            agent: self.clone(),
            idle,
            journal,
            projection,
            targets,
            parent,
        })
    }
}

impl RewindGuard {
    pub fn agent_id(&self) -> AgentId {
        self.agent.id()
    }

    pub fn targets(&self) -> &[RewindTarget] {
        &self.targets
    }

    pub async fn commit(self, target: RewindTargetId) -> Result<RewindOutcome, RewindError> {
        let selected = self
            .targets
            .iter()
            .find(|entry| entry.id == target)
            .ok_or(RewindError::InvalidTarget)?;
        let RewindTargetId::Message(prompt_id) = target else {
            return self
                .parent
                .clone()
                .map(RewindOutcome::PlanningSession)
                .ok_or(RewindError::InvalidTarget);
        };
        let draft = selected
            .prompt
            .as_ref()
            .ok_or(RewindError::InvalidTarget)?
            .user_text()
            .unwrap_or_default()
            .to_owned();
        let agent = self.agent.id();
        let agent_value = serde_json::json!(agent);
        let events = self.projection.context_events();
        let prompt_value = serde_json::json!(prompt_id);
        let position = events
            .iter()
            .position(|event| {
                event["agent"] == agent_value
                    && (event["id"] == prompt_value
                        || event["ids"]
                            .as_array()
                            .is_some_and(|ids| ids.contains(&prompt_value)))
            })
            .ok_or(RewindError::InvalidTarget)?;
        let through = context_entries(&events[..=position], agent)
            .map_err(|error| RewindError::Context(error.to_string()))?;
        let at = through
            .iter()
            .position(|entry| entry.id() == prompt_id)
            .ok_or(RewindError::InvalidTarget)?;
        let predecessor = at.checked_sub(1).map(|index| through[index].id());
        let actor = self
            .agent
            .actor()
            .map_err(|error| RewindError::Context(error.to_string()))?;
        let mode = actor
            .effective_config()
            .map(|config| config.mode.id().to_string())
            .unwrap_or_else(|| "build".into());
        let subagents = format_subagents(&self.agent.manager(), agent);
        let note = format!(
            "{REWIND_NOTE} Current mode: {mode}.\n{FILE_WARNING}\n\nExisting subagents:\n{subagents}"
        );
        let conversation = ConversationState::fresh(None);
        let cleared_turns = self.idle.cut_rewind_queue(&self.journal)?;
        let record: SessionRecord<Message, TokenUsage, ToolOutput> = SessionRecord::Fork {
            agent,
            target: predecessor,
            note_id: MakimaId::generate(),
            note,
            conversation: conversation.clone(),
            input_draft: Some(draft.clone()),
            cleared_turns: cleared_turns.clone(),
        };
        let event = serde_json::to_value(&record)
            .map_err(|error| RewindError::Context(error.to_string()))?;
        let mut events = self.journal.projection().context_events().to_vec();
        events.push(event.clone());
        let entries = context_entries(&events, agent)
            .map_err(|error| RewindError::Context(error.to_string()))?;
        let mut messages = Vec::new();
        let mut ids = Vec::new();
        for entry in entries {
            ids.push(entry.id());
            messages.push(match entry {
                ContextEntry::Message { d, .. } => serde_json::from_value(d)
                    .map_err(|error| RewindError::Context(error.to_string()))?,
                ContextEntry::Note { note, .. } => Message::observation(note),
            });
        }
        let mut history = self.idle.rewind_history();
        history.epoch = next_epoch();
        history.messages = Arc::new(messages);
        history.ids = Arc::new(ids);
        history.compacted = false;
        history.covered = None;
        history.retained = Arc::default();
        history.conversation = Some(conversation);
        let prepared = self
            .journal
            .prepare(JournalCommit {
                incarnations: vec![self.journal.incarnation(agent)],
                histories: [(agent, history.clone())].into(),
                managed_histories: [agent].into(),
                ..Default::default()
            })
            .await?;
        let warning = if let Some(writer) = self.journal.writer() {
            writer
                .append_fork(record)
                .await
                .map_err(|error| RewindError::Persistence(error.to_string()))?
                .warning
        } else if prepared.is_persistent() {
            return Err(RewindError::Persistence(
                "session journal has no writer".into(),
            ));
        } else {
            None
        };
        prepared.install_fork(agent, event)?;
        self.idle.install_rewind(history.clone());
        for turn in cleared_turns {
            if let Err(error) = actor.remove(turn) {
                warn!(%turn, %error, "rewind could not remove a cleared turn");
            }
        }
        Ok(RewindOutcome::Fork {
            history,
            draft,
            warning,
        })
    }
}

#[cfg(test)]
mod tests;
