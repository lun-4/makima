//! What a session has saved, in the types of makima. The `makima_client::Session` of the tab keeps it as the
//! worker wrote it, and this file reads out of that what is drawn or given to plugins.

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

use makima_agent::ToolOutput;
#[cfg(test)]
use makima_agent::journal::SessionJournalSnapshot;
#[cfg(test)]
use makima_client::Out;
use makima_client::{Draft, Raw, Saved, Session};
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_lua::OpenSession;
use makima_storage::calls::{CallEnd, CallOp, SavedCall};
use makima_storage::plans::PLAN_STATE_KEY;
use makima_storage::session_state::{
    SessionStateView, StateChange, StoredAgentLifecycle, StoredAgentRecord, StoredPluginValue,
    StoredScopeState,
};
use makima_storage::sessions::DEFAULT_TITLE;
#[cfg(test)]
use makima_storage::sessions::full_records;
use serde::Deserialize;
use serde::de::DeserializeOwned;

/// Of a session that is not open yet.
static NOTHING: LazyLock<Saved> = LazyLock::new(Saved::default);

#[derive(Clone, Copy)]
pub(crate) struct SavedSession<'a>(&'a Saved);

#[derive(Deserialize)]
struct Life {
    lifecycle: StoredAgentLifecycle,
}

#[derive(Deserialize)]
struct Label {
    label: Option<String>,
}

fn read<T: DeserializeOwned>(raw: &Raw) -> Option<T> {
    serde_json::from_str(raw.text())
        .inspect_err(|error| tracing::warn!(%error, "a part of a record is not readable"))
        .ok()
}

fn read_op(raw: &Raw) -> Option<CallOp<ToolOutput>> {
    read(raw)
}

/// What a session with this journal has saved.
#[cfg(test)]
pub(crate) fn saved_in(projection: &SessionJournalSnapshot) -> Saved {
    let records = full_records(&projection.to_session()).unwrap();
    saved_of(records.iter().map(|record| record.payload.as_str()))
}

/// Of these records, in the order of the journal.
#[cfg(test)]
pub(crate) fn saved_of<'a>(records: impl Iterator<Item = &'a str>) -> Saved {
    let mut saved = Saved::default();
    for record in records {
        saved.read(&mut Out::default(), serde_json::from_str(record).unwrap());
    }
    saved
}

impl Default for SavedSession<'_> {
    fn default() -> Self {
        Self(&NOTHING)
    }
}

impl<'a> From<&'a Saved> for SavedSession<'a> {
    fn from(saved: &'a Saved) -> Self {
        Self(saved)
    }
}

impl<'a> SavedSession<'a> {
    pub(crate) fn of(session: &'a Session) -> Self {
        session.saved().map(Self).unwrap_or_default()
    }

    /// Goes up with every record.
    pub(crate) fn version(self) -> u64 {
        self.0.version()
    }

    /// The same, for records of agents, what they run with and what plugins keep.
    pub(crate) fn state_version(self) -> u64 {
        self.0.state_version()
    }

    pub(crate) fn is_unread(self) -> bool {
        self.0.is_unread()
    }

    pub(crate) fn root(self) -> Option<AgentId> {
        self.0.root()?.parse().ok()
    }

    pub(crate) fn title(self) -> &'a str {
        self.0.title().unwrap_or(DEFAULT_TITLE)
    }

    pub(crate) fn cwd(self) -> &'a str {
        self.0.cwd()
    }

    pub(crate) fn cost(self) -> Option<f64> {
        self.0.transcript().cost()
    }

    /// In the shape of `usage` in `makima.session.read`.
    pub(crate) fn usage(self) -> serde_json::Value {
        serde_json::from_str(&self.0.transcript().usage()).unwrap_or_default()
    }

    pub(crate) fn written_at(self) -> u64 {
        self.0.updated_at()
    }

    /// Whether there is something that its user could not simply enter again.
    pub(crate) fn has_content(self) -> bool {
        self.0.has_content(PLAN_STATE_KEY)
    }

    /// `None` is the main chat.
    pub(crate) fn draft(self, chat: Option<AgentId>) -> Option<&'a Draft> {
        self.0.draft(chat.map(|agent| agent.to_string()).as_deref())
    }

    /// Of the main agent as well while no record names it.
    pub(crate) fn context_size(self, agent: Option<AgentId>) -> u32 {
        let agent = agent.map(|agent| agent.to_string());
        self.0.context_size(&agent.unwrap_or_default())
    }

    pub(crate) fn last_turn(self, agent: AgentId) -> Option<TurnId> {
        self.0.last_turn(&agent.to_string())?.parse().ok()
    }

    pub(crate) fn lifecycle(self, agent: AgentId) -> Option<StoredAgentLifecycle> {
        let life: Life = read(self.0.agent(&agent.to_string())?)?;
        Some(life.lifecycle)
    }

    /// The name of an agent that has a record.
    pub(crate) fn name_of(self, agent: AgentId) -> Option<String> {
        let Label { label } = read(self.0.agent(&agent.to_string())?)?;
        Some(label.unwrap_or_else(|| agent.to_string()))
    }

    /// The agents, what each was set up with last, and their plans. Nothing else is in it.
    pub(crate) fn view(self) -> SessionStateView {
        let agents = self.0.agents().filter_map(read::<StoredAgentRecord>);
        let agents = agents.map(|record| (record.id, record)).collect();
        let configs = self.0.configs().filter_map(|(agent, raw)| {
            let StateChange::Config(config) = read(raw)? else {
                return None;
            };
            let scope = StoredScopeState {
                config: Some(config),
                ..StoredScopeState::default()
            };
            Some((Some(agent.parse().ok()?), scope))
        });
        let mut scopes: BTreeMap<_, _> = configs.collect();
        if let Some(StateChange::Plugin {
            key,
            version,
            value,
        }) = self.0.plugin(PLAN_STATE_KEY).and_then(read)
        {
            let plans = StoredPluginValue {
                revision: self.state_version(),
                version,
                value,
            };
            let scope = StoredScopeState {
                plugins: BTreeMap::from([(key, plans)]),
                ..StoredScopeState::default()
            };
            scopes.insert(None, scope);
        }
        SessionStateView {
            agents,
            scopes,
            ..SessionStateView::default()
        }
    }

    pub(crate) fn has_call(self, id: &str) -> bool {
        self.0.call(id).is_some()
    }

    pub(crate) fn call(self, id: &str) -> Option<SavedCall<ToolOutput>> {
        let call = self.0.call(id)?;
        let start = match call.start.as_ref().and_then(read_op) {
            Some(CallOp::Opened(start)) => Some(start),
            _ => None,
        };
        let end = match call.end.as_ref().and_then(read_op) {
            Some(CallOp::Ended(end)) => Some(end),
            _ => call.output.as_ref().and_then(read).map(CallEnd::of),
        };
        Some(SavedCall {
            start,
            end: end.map(|end| end.map(Arc::new)),
        })
    }

    /// The calls that {id} made, in the order it made them.
    pub(crate) fn made_by(self, id: &str) -> impl Iterator<Item = &'a str> + use<'a> {
        self.0.made_by(id)
    }

    /// What the model of the main agent gets, the newest {last}, as plugins read it.
    pub(crate) fn messages(self, last: Option<usize>) -> serde_json::Value {
        let last = last.and_then(|last| u64::try_from(last).ok());
        serde_json::from_str(&self.0.transcript().messages(last)).unwrap_or_default()
    }

    pub(crate) fn message_count(self) -> usize {
        let transcript = self.0.transcript();
        transcript
            .root()
            .map_or(0, |root| transcript.of_agent(root).len())
    }

    /// How to open the session once more. The store need not have one that has no content yet.
    pub(crate) fn reopen(self, id: MakimaId) -> OpenSession {
        let records = self.0.records();
        if records.is_empty() || self.has_content() {
            return OpenSession::Stored { id };
        }
        let records = records.iter().map(|record| record.text().to_owned());
        OpenSession::Unsaved {
            id,
            records: records.collect(),
        }
    }
}
