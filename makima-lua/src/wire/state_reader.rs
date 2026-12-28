//! What the agents of a session run with, how they stand towards new input, and what the session shares,
//! typed, for tests of the worker.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use makima_agent::AgentId;
use makima_protocol::config::ConfigState;
use makima_protocol::input::{AgentLifecycle, InputState};
use makima_protocol::method::{MODELS_LIST, SESSION_CONFIG, SESSION_INPUT, SESSION_STATE, read};
use makima_protocol::session::SessionState;
use serde_json::Value;

use super::config::ShownConfig;
use super::convert::model::model_listing;
use crate::orchestration::ModelListing;

#[derive(Default)]
pub struct StateReader {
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
    /// Tells whether that was about any of it.
    pub fn hears(&mut self, method: &str, params: Value) -> bool {
        match method {
            SESSION_INPUT => {
                let input = read::<SESSION_INPUT>(params).unwrap();
                if let Some(unconfirmed) = &mut self.unconfirmed {
                    unconfirmed.inputs.remove(&input.agent);
                }
                match input.lifecycle {
                    AgentLifecycle::Removed => self.inputs.remove(&input.agent),
                    _ => self.inputs.insert(input.agent, Arc::new(input)),
                };
            }
            SESSION_CONFIG => {
                let ConfigState { agent, config, .. } = read::<SESSION_CONFIG>(params).unwrap();
                if let Some(unconfirmed) = &mut self.unconfirmed {
                    unconfirmed.configs.remove(&agent);
                }
                match config {
                    Some(config) => self.configs.insert(agent, Arc::new(config.into())),
                    None => self.configs.remove(&agent),
                };
            }
            SESSION_STATE => self.session = Arc::new(read::<SESSION_STATE>(params).unwrap()),
            MODELS_LIST => {
                let models = model_listing(read::<MODELS_LIST>(params).unwrap());
                self.models = Some(Arc::new(models));
            }
            _ => return false,
        }
        true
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
