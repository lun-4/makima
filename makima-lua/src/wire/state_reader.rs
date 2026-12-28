//! The state of a session that its makima keeps typed: the messages of each agent, the outputs of calls,
//! the records of agents, and what each runs with. A client feeds it from the same queue as its
//! `makima_client::Session`, so there are no locks and nothing is asked twice.
//!
//! It is for what is drawn from types and for what plugins get. What is sent, queued, asked or stopped, and
//! which rows a conversation has, is up to the `Session`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use makima_agent::AgentId;
use makima_agent::journal::ReplicaError;
use makima_agent::journal::{Head, JournalMessage, JournalReplica, SessionJournalSnapshot};
use makima_protocol::config::ConfigState;
use makima_protocol::input::{AgentLifecycle, InputState};
use makima_protocol::session::SessionState;
use makima_protocol::subscribe::SubscribeResult;
use serde_json::Value;

use super::config::ShownConfig;
use crate::orchestration::ModelListing;

const UNREAD: &str = "a record could not be read";

/// What a line says of that state.
pub enum StateNews {
    Journal(JournalMessage<Value, Value>),
    /// There was a record that nobody could read.
    Unread,
    /// Every record is here up to the live ones.
    CaughtUp(SubscribeResult),
    Input(Box<InputState>),
    Config(Box<ConfigState>),
    Session(Arc<SessionState>),
    Models(Arc<ModelListing>),
}

#[derive(Default)]
pub struct StateReader {
    replica: JournalReplica,
    /// Why the last replay gave nothing.
    not_loaded: Option<String>,
    /// It is without a record.
    has_gap: bool,
    inputs: HashMap<AgentId, Arc<InputState>>,
    configs: HashMap<AgentId, Arc<ShownConfig>>,
    session: Arc<SessionState>,
    models: Option<Arc<ModelListing>>,
    /// Agents that were known when the link was lost, and that the worker did not tell of since.
    unconfirmed: Option<Unconfirmed>,
}

struct Unconfirmed {
    inputs: HashSet<AgentId>,
    configs: HashSet<AgentId>,
}

impl StateReader {
    /// Fails if a record does not fit. Then the journal is needed from its beginning, unless it was the end of
    /// a replay, which would fail again.
    pub fn hear(&mut self, news: StateNews) -> Result<(), ReplicaError> {
        match news {
            StateNews::Journal(message) => {
                self.has_gap &= !matches!(message, JournalMessage::Start { after_ord: None });
                return self.replica.receive(message);
            }
            StateNews::Unread => {
                self.has_gap = true;
                self.not_loaded = Some(UNREAD.to_owned());
            }
            StateNews::CaughtUp(SubscribeResult {
                log_version,
                next_ord,
            }) => {
                let loaded = self.replica.receive(JournalMessage::CaughtUp(Head {
                    log_version,
                    next_ord,
                }));
                let error = loaded.as_ref().err().map(ToString::to_string);
                self.not_loaded = error.or_else(|| self.has_gap.then(|| UNREAD.to_owned()));
                return loaded;
            }
            StateNews::Input(input) => {
                if let Some(unconfirmed) = &mut self.unconfirmed {
                    unconfirmed.inputs.remove(&input.agent);
                }
                match input.lifecycle {
                    AgentLifecycle::Removed => self.inputs.remove(&input.agent),
                    _ => self.inputs.insert(input.agent, Arc::from(input)),
                };
            }
            StateNews::Config(news) => {
                let ConfigState { agent, config, .. } = *news;
                if let Some(unconfirmed) = &mut self.unconfirmed {
                    unconfirmed.configs.remove(&agent);
                }
                match config {
                    Some(config) => self.configs.insert(agent, Arc::new(config.into())),
                    None => self.configs.remove(&agent),
                };
            }
            StateNews::Session(session) => self.session = session,
            StateNews::Models(models) => self.models = Some(models),
        }
        Ok(())
    }

    /// The link is gone. What is known stays until it [is back](Self::resumed).
    pub fn lost(&mut self) {
        self.unconfirmed = Some(Unconfirmed {
            inputs: self.inputs.keys().copied().collect(),
            configs: self.configs.keys().copied().collect(),
        });
    }

    /// The worker told all that it knows again.
    pub fn resumed(&mut self) {
        if let Some(Unconfirmed { inputs, configs }) = self.unconfirmed.take() {
            self.inputs.retain(|agent, _| !inputs.contains(agent));
            self.configs.retain(|agent, _| !configs.contains(agent));
        }
    }

    /// Whether the last journal that came whole could be read. If not, the state goes on from the one before,
    /// which later records may not fit.
    pub fn is_loaded(&self) -> bool {
        self.not_loaded.is_none()
    }

    /// Brings `shown` up to date, and tells whether it changed.
    pub fn refresh(
        &mut self,
        shown: &mut Arc<SessionJournalSnapshot>,
    ) -> Result<bool, ReplicaError> {
        self.replica.refresh(shown)
    }

    pub fn projection(&mut self) -> Result<Arc<SessionJournalSnapshot>, ReplicaError> {
        if let Some(error) = &self.not_loaded {
            return Err(ReplicaError::NotLoaded(error.clone()));
        }
        self.replica.projection()
    }

    /// How an agent stands towards new input.
    pub fn input(&self, agent: AgentId) -> Option<Arc<InputState>> {
        self.inputs.get(&agent).cloned()
    }

    /// What an agent runs with, if it does. The same `Arc` comes back until it changes.
    pub fn config(&self, agent: AgentId) -> Option<Arc<ShownConfig>> {
        self.configs.get(&agent).cloned()
    }

    pub fn session(&self) -> Arc<SessionState> {
        Arc::clone(&self.session)
    }

    /// `None` until the worker said so.
    pub fn models(&self) -> Option<&Arc<ModelListing>> {
        self.models.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use makima_agent::session::writer::StoredSession;
    use makima_providers::ModelId;
    use makima_storage::sessions::full_records;
    use serde_json::json;

    use super::*;

    const HEAD: SubscribeResult = SubscribeResult {
        log_version: None,
        next_ord: None,
    };

    /// An empty session in its place would look as if all was gone.
    #[test]
    fn a_journal_that_does_not_load_is_no_empty_session() {
        let mut state = StateReader::default();
        let start = || StateNews::Journal(JournalMessage::Start { after_ord: None });
        state.hear(start()).unwrap();
        let record = json!({ "t": "nothing" });
        let stored = JournalMessage::Stored { ord: None, record };
        state.hear(StateNews::Journal(stored)).unwrap();
        assert!(state.hear(StateNews::CaughtUp(HEAD)).is_err());
        for _ in 0..2 {
            let shown = state.projection();
            assert!(matches!(shown, Err(ReplicaError::NotLoaded(_))));
        }
    }

    /// What comes after it may well fit, and the session would be behind without a word.
    #[test]
    fn a_journal_with_a_gap_is_not_loaded_until_all_of_it_is_there() {
        let mut state = StateReader::default();
        let start = |after_ord| StateNews::Journal(JournalMessage::Start { after_ord });
        let session = StoredSession::new(ModelId::new("mock", "model"), "/");
        let records = full_records(&session).unwrap();
        state.hear(StateNews::Unread).unwrap();
        assert!(!state.is_loaded());
        for (after_ord, is_loaded) in [(Some(1), false), (None, true)] {
            state.hear(start(after_ord)).unwrap();
            for record in records.iter().filter(|_| after_ord.is_none()) {
                let record = serde_json::from_str(&record.payload).unwrap();
                let stored = JournalMessage::Stored { ord: None, record };
                state.hear(StateNews::Journal(stored)).unwrap();
            }
            state.hear(StateNews::CaughtUp(HEAD)).unwrap();
            assert_eq!(state.is_loaded(), is_loaded);
        }
    }
}
