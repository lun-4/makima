//! What the worker said last of agents and the session, in types of makima. The session keeps it as it came,
//! and each is read once.

use std::collections::HashMap;
use std::sync::Arc;

use makima_client::{Latest, Session};
use makima_domain::id::AgentId;
use makima_lua::orchestration::ModelListing;
use makima_lua::{InputState, SessionState, ShownConfig, read_config, read_models};
use serde_json::{Result, from_str};

/// With the version that it was read from. `None` if it could not be.
type Read<T> = Option<(u64, Option<Arc<T>>)>;

#[derive(Default)]
pub(super) struct Typed {
    inputs: HashMap<AgentId, Read<InputState>>,
    configs: HashMap<AgentId, Read<ShownConfig>>,
    shared: Read<SessionState>,
    models: Read<ModelListing>,
}

/// The same `Arc` comes back until the worker says something else.
fn read<T>(
    known: &mut Read<T>,
    latest: Option<Latest<'_>>,
    from_json: impl FnOnce(&str) -> Result<T>,
) -> Option<Arc<T>> {
    let Some(Latest { version, raw }) = latest else {
        *known = None;
        return None;
    };
    if let Some((_, read)) = known.as_ref().filter(|(of, _)| *of == version) {
        return read.clone();
    }
    let read = from_json(raw.text())
        .inspect_err(|error| tracing::warn!(%error, "what the worker says is not readable"));
    let read = read.ok().map(Arc::new);
    *known = Some((version, read.clone()));
    read
}

impl Typed {
    pub(super) fn input(&mut self, session: &Session, agent: AgentId) -> Option<Arc<InputState>> {
        let known = self.inputs.entry(agent).or_default();
        read(known, session.input(&agent.to_string()), |json| {
            from_str(json)
        })
    }

    pub(super) fn config(&mut self, session: &Session, agent: AgentId) -> Option<Arc<ShownConfig>> {
        let known = self.configs.entry(agent).or_default();
        read(known, session.config(&agent.to_string()), read_config)
    }

    pub(super) fn shared(&mut self, session: &Session) -> Option<Arc<SessionState>> {
        read(&mut self.shared, session.shared(), |json| from_str(json))
    }

    pub(super) fn models(&mut self, session: &Session) -> Option<Arc<ModelListing>> {
        read(&mut self.models, session.models(), read_models)
    }
}
