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

/// What a line says of that state.
#[expect(clippy::large_enum_variant, reason = "it travels in a box")]
pub enum StateNews {
    Journal(JournalMessage<Value, Value>),
    /// Every record is here up to the live ones.
    CaughtUp(SubscribeResult),
    Input(InputState),
    Config(ConfigState),
    Session(SessionState),
    Models(Arc<ModelListing>),
}

#[derive(Default)]
pub struct StateReader {
    replica: JournalReplica,
    /// Why the last replay gave nothing.
    not_loaded: Option<String>,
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
            StateNews::Journal(message) => return self.replica.receive(message),
            StateNews::CaughtUp(SubscribeResult {
                log_version,
                next_ord,
            }) => {
                let loaded = self.replica.receive(JournalMessage::CaughtUp(Head {
                    log_version,
                    next_ord,
                }));
                self.not_loaded = loaded.as_ref().err().map(ToString::to_string);
                return loaded;
            }
            StateNews::Input(input) => {
                if let Some(unconfirmed) = &mut self.unconfirmed {
                    unconfirmed.inputs.remove(&input.agent);
                }
                match input.lifecycle {
                    AgentLifecycle::Removed => self.inputs.remove(&input.agent),
                    _ => self.inputs.insert(input.agent, Arc::new(input)),
                };
            }
            StateNews::Config(ConfigState { agent, config, .. }) => {
                if let Some(unconfirmed) = &mut self.unconfirmed {
                    unconfirmed.configs.remove(&agent);
                }
                match config {
                    Some(config) => self.configs.insert(agent, Arc::new(config.into())),
                    None => self.configs.remove(&agent),
                };
            }
            StateNews::Session(session) => self.session = Arc::new(session),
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
}
