use crate::{
    AgentId, TurnId,
    journal::{JournalChange, JournalError, SessionJournal, SessionJournalSnapshot},
};
use makima_storage::{
    id::MakimaId,
    session_state::{StateChange, StoredAgentLifecycle, StoredAgentRecord, validate_plugin_value},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    marker::PhantomData,
    sync::Arc,
};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateScope {
    Agent,
    Session,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateSlotSpec {
    pub key: String,
    pub scope: StateScope,
    pub version: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StateRevision(pub u64);

#[derive(Debug, Clone, PartialEq)]
pub struct StateSnapshot<T> {
    pub value: Option<T>,
    pub revision: StateRevision,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RawStateSnapshot {
    pub value: Option<Value>,
    pub revision: StateRevision,
    pub version: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateChangeReason {
    Commit,
    Resume,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateChangeEvent {
    pub key: String,
    pub agent: Option<AgentId>,
    pub revision: StateRevision,
    pub reason: StateChangeReason,
}

#[derive(Debug, Error)]
pub enum StateError {
    #[error("state_conflict")]
    Conflict,
    #[error("state_stale_access")]
    StaleAccess,
    #[error("state_read_only")]
    ReadOnly,
    #[error("state_invalid_registration: {0}")]
    Registration(String),
    #[error("state_newer_version: stored {stored}, registered {registered}")]
    NewerVersion { stored: u32, registered: u32 },
    #[error("state_migration_required: stored {stored}, registered {registered}")]
    MigrationRequired { stored: u32, registered: u32 },
    #[error("state_invalid_value: {0}")]
    InvalidValue(String),
    #[error("state_journal: {0}")]
    Journal(String),
}

#[derive(Clone)]
pub struct StateAccess {
    pub(crate) journal: Arc<SessionJournal>,
    pub(crate) target: AgentId,
    pub(crate) session_epoch: MakimaId,
    pub(crate) agent_epoch: MakimaId,
    pub(crate) turn: Option<(TurnId, u64)>,
    pub(crate) writable: bool,
}

impl fmt::Debug for StateAccess {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StateAccess")
            .field("target", &self.target)
            .field("turn", &self.turn)
            .finish_non_exhaustive()
    }
}

impl StateAccess {
    pub fn target(&self) -> AgentId {
        self.target
    }
    pub fn read_only(mut self) -> Self {
        self.writable = false;
        self
    }
    pub fn is_read_only(&self) -> bool {
        !self.writable
    }
    pub fn journal(&self) -> Arc<SessionJournal> {
        Arc::clone(&self.journal)
    }
}

pub struct StateSlot<T> {
    journal: Arc<SessionJournal>,
    spec: StateSlotSpec,
    marker: PhantomData<fn() -> T>,
}

impl<T> Clone for StateSlot<T> {
    fn clone(&self) -> Self {
        Self {
            journal: Arc::clone(&self.journal),
            spec: self.spec.clone(),
            marker: PhantomData,
        }
    }
}

#[derive(Debug, Clone)]
pub struct StateEdit {
    pub(crate) access: StateAccess,
    pub(crate) spec: StateSlotSpec,
    pub(crate) value: Option<Value>,
    pub(crate) expect: Option<StateRevision>,
}

impl StateEdit {
    pub(crate) fn address(&self) -> (Option<AgentId>, String) {
        (
            self.spec.scope.agent(self.access.target),
            self.spec.key.clone(),
        )
    }
    pub(crate) fn change(&self) -> JournalChange {
        JournalChange {
            agent: self.address().0,
            generation: 0,
            change: StateChange::Plugin {
                key: self.spec.key.clone(),
                version: self.spec.version,
                value: self.value.clone(),
            },
        }
    }
}

impl StateScope {
    fn agent(self, target: AgentId) -> Option<AgentId> {
        match self {
            Self::Agent => Some(target),
            Self::Session => None,
        }
    }
}

#[derive(Clone)]
struct StateNotice {
    event: StateChangeEvent,
    subscribers: Vec<flume::Sender<StateChangeEvent>>,
}

#[derive(Clone)]
pub(crate) struct StateRuntime {
    pub(crate) session_epoch: MakimaId,
    pub(crate) agent_epochs: BTreeMap<AgentId, MakimaId>,
    pub(crate) active_turns: BTreeMap<(AgentId, TurnId), u64>,
    pub(crate) registrations: BTreeMap<String, StateSlotSpec>,
    pub(crate) reservations: BTreeMap<(Option<AgentId>, String), u64>,
    pub(crate) subscribers: Vec<flume::Sender<StateChangeEvent>>,
    notices: VecDeque<StateNotice>,
    draining_notices: bool,
    #[cfg(test)]
    dispatch_gate: Option<(flume::Sender<()>, flume::Receiver<()>)>,
    pub(crate) valid: bool,
}

impl Default for StateRuntime {
    fn default() -> Self {
        Self {
            session_epoch: MakimaId::generate(),
            agent_epochs: BTreeMap::new(),
            active_turns: BTreeMap::new(),
            registrations: BTreeMap::new(),
            reservations: BTreeMap::new(),
            subscribers: Vec::new(),
            notices: VecDeque::new(),
            draining_notices: false,
            #[cfg(test)]
            dispatch_gate: None,
            valid: true,
        }
    }
}

impl StateRuntime {
    pub(crate) fn enqueue_notices(&mut self, events: impl IntoIterator<Item = StateChangeEvent>) {
        self.subscribers.retain(|sender| !sender.is_disconnected());
        self.notices
            .extend(events.into_iter().map(|event| StateNotice {
                event,
                subscribers: self.subscribers.clone(),
            }));
    }
}

impl<T> StateSlot<T> {
    pub fn get_raw(&self, access: &StateAccess) -> Result<RawStateSnapshot, StateError> {
        if !Arc::ptr_eq(&self.journal, &access.journal) {
            return Err(StateError::StaleAccess);
        }
        let state = self.journal.lock();
        validate_access(
            &state.plugin_state,
            &state.snapshot,
            access,
            self.spec.scope,
            false,
            None,
        )?;
        Ok(read_slot(
            &state.snapshot,
            self.spec.scope.agent(access.target),
            &self.spec.key,
            self.spec.version,
        ))
    }
    pub fn edit_json(
        &self,
        access: &StateAccess,
        value: Option<Value>,
        expect: Option<StateRevision>,
    ) -> Result<StateEdit, StateError> {
        if !Arc::ptr_eq(&self.journal, &access.journal) {
            return Err(StateError::StaleAccess);
        }
        if let Some(value) = &value {
            validate_plugin_value(value, 1)
                .map_err(|error| StateError::InvalidValue(error.to_string()))?;
        }
        Ok(StateEdit {
            access: access.clone(),
            spec: self.spec.clone(),
            value,
            expect,
        })
    }
    pub fn delete(
        &self,
        access: &StateAccess,
        expect: Option<StateRevision>,
    ) -> Result<StateRevision, StateError> {
        self.set_json(access, None, expect)
    }
    pub fn set_json(
        &self,
        access: &StateAccess,
        value: Option<Value>,
        expect: Option<StateRevision>,
    ) -> Result<StateRevision, StateError> {
        self.commit(self.edit_json(access, value, expect)?)
    }
    fn commit(&self, edit: StateEdit) -> Result<StateRevision, StateError> {
        self.journal
            .commit_state_edit(edit)
            .map_err(|error| match error {
                JournalError::State(error) => error,
                error => StateError::Journal(error.to_string()),
            })
    }
}

impl<T: Serialize + DeserializeOwned> StateSlot<T> {
    pub fn get(&self, access: &StateAccess) -> Result<StateSnapshot<T>, StateError> {
        self.get_migrated(access, |version, _| {
            Err(StateError::MigrationRequired {
                stored: version,
                registered: self.spec.version,
            })
        })
    }
    pub fn get_migrated(
        &self,
        access: &StateAccess,
        migrate: impl FnOnce(u32, Value) -> Result<Value, StateError>,
    ) -> Result<StateSnapshot<T>, StateError> {
        let raw = self.get_raw(access)?;
        if raw.version > self.spec.version {
            return Err(StateError::NewerVersion {
                stored: raw.version,
                registered: self.spec.version,
            });
        }
        let mut revision = raw.revision;
        let value = if raw.version < self.spec.version {
            match raw.value {
                Some(value) => {
                    let value = migrate(raw.version, value)?;
                    let decoded = serde_json::from_value(value.clone())
                        .map_err(|error| StateError::InvalidValue(error.to_string()))?;
                    let edit = self.edit_json(access, Some(value), Some(revision))?;
                    if !access.is_read_only() {
                        revision = self.commit(edit)?;
                    }
                    Some(decoded)
                }
                None => None,
            }
        } else {
            raw.value
                .map(serde_json::from_value)
                .transpose()
                .map_err(|error| StateError::InvalidValue(error.to_string()))?
        };
        Ok(StateSnapshot { value, revision })
    }
    pub fn edit(
        &self,
        access: &StateAccess,
        value: Option<T>,
        expect: Option<StateRevision>,
    ) -> Result<StateEdit, StateError> {
        self.edit_json(
            access,
            value
                .map(serde_json::to_value)
                .transpose()
                .map_err(|error| StateError::InvalidValue(error.to_string()))?,
            expect,
        )
    }
    pub fn set(
        &self,
        access: &StateAccess,
        value: T,
        expect: Option<StateRevision>,
    ) -> Result<StateRevision, StateError> {
        self.commit(self.edit(access, Some(value), expect)?)
    }
    pub fn update(
        &self,
        access: &StateAccess,
        update: impl FnOnce(Option<T>) -> Result<Option<T>, StateError>,
    ) -> Result<StateSnapshot<T>, StateError> {
        let current = self.get(access)?;
        let value = update(current.value)?;
        let edit = self.edit_json(
            access,
            value
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|error| StateError::InvalidValue(error.to_string()))?,
            Some(current.revision),
        )?;
        let revision = self.commit(edit)?;
        Ok(StateSnapshot { value, revision })
    }
}

pub(crate) fn read_slot(
    snapshot: &SessionJournalSnapshot,
    agent: Option<AgentId>,
    key: &str,
    version: u32,
) -> RawStateSnapshot {
    snapshot.plugin(agent, key).map_or(
        RawStateSnapshot {
            value: None,
            revision: StateRevision(0),
            version,
        },
        |stored| RawStateSnapshot {
            value: stored.value,
            revision: StateRevision(stored.revision),
            version: stored.version,
        },
    )
}

pub(crate) fn validate_record(change: &JournalChange, seq: u64) -> Result<(), StateError> {
    if let StateChange::Plugin {
        value: Some(value), ..
    } = &change.change
    {
        validate_plugin_value(value, seq)
            .map_err(|error| StateError::InvalidValue(error.to_string()))?;
    }
    Ok(())
}

pub(crate) fn validate_access(
    runtime: &StateRuntime,
    snapshot: &SessionJournalSnapshot,
    access: &StateAccess,
    scope: StateScope,
    writing: bool,
    target_record: Option<&StoredAgentRecord>,
) -> Result<(), StateError> {
    if !runtime.valid
        || runtime.session_epoch != access.session_epoch
        || (scope == StateScope::Agent
            && runtime.agent_epochs.get(&access.target) != Some(&access.agent_epoch))
    {
        return Err(StateError::StaleAccess);
    }
    if writing {
        if !access.writable {
            return Err(StateError::ReadOnly);
        }
        if let Some((turn, nonce)) = access.turn
            && runtime.active_turns.get(&(access.target, turn)) != Some(&nonce)
        {
            return Err(StateError::StaleAccess);
        }
        if target_record
            .map(|record| record.lifecycle.clone())
            .or_else(|| {
                snapshot
                    .latest_agent(access.target)
                    .map(|record| record.lifecycle)
            })
            .is_none_or(|lifecycle| lifecycle == StoredAgentLifecycle::Retired)
        {
            return Err(StateError::StaleAccess);
        }
    }
    Ok(())
}

impl SessionJournal {
    pub fn register_state<T>(
        self: &Arc<Self>,
        spec: StateSlotSpec,
    ) -> Result<StateSlot<T>, StateError> {
        let Some((plugin, name)) = spec.key.split_once('/') else {
            return Err(StateError::Registration(spec.key));
        };
        if plugin.is_empty() || name.is_empty() || name.contains('/') || spec.version == 0 {
            return Err(StateError::Registration(spec.key));
        }
        let mut state = self.lock();
        if state
            .plugin_state
            .registrations
            .get(&spec.key)
            .is_some_and(|saved| saved.scope != spec.scope)
        {
            return Err(StateError::Registration(spec.key));
        }
        state
            .plugin_state
            .registrations
            .insert(spec.key.clone(), spec.clone());
        Ok(StateSlot {
            journal: Arc::clone(self),
            spec,
            marker: PhantomData,
        })
    }
    pub fn subscribe_state_changes(&self) -> flume::Receiver<StateChangeEvent> {
        let (sender, receiver) = flume::unbounded();
        let mut state = self.lock();
        state
            .plugin_state
            .subscribers
            .retain(|sender| !sender.is_disconnected());
        state.plugin_state.subscribers.push(sender);
        receiver
    }
    pub fn invalidate_state_access(&self) {
        self.lock().plugin_state.valid = false;
    }
    pub(crate) fn state_access(
        self: &Arc<Self>,
        target: AgentId,
        turn: Option<(TurnId, u64)>,
    ) -> StateAccess {
        let mut state = self.lock();
        let agent_epoch = *state
            .plugin_state
            .agent_epochs
            .entry(target)
            .or_insert_with(MakimaId::generate);
        StateAccess {
            journal: Arc::clone(self),
            target,
            turn,
            agent_epoch,
            session_epoch: state.plugin_state.session_epoch,
            writable: true,
        }
    }
    pub(crate) fn register_state_turn(&self, agent: AgentId, turn: TurnId, nonce: u64) {
        self.lock()
            .plugin_state
            .active_turns
            .insert((agent, turn), nonce);
    }
    pub(crate) fn revoke_state_turn(&self, agent: AgentId, turn: TurnId) {
        self.lock().plugin_state.active_turns.remove(&(agent, turn));
    }
    pub(crate) fn revoke_all_state_turns(&self) {
        self.lock().plugin_state.active_turns.clear();
    }
    pub(crate) fn revoke_state_agent(&self, agent: AgentId) {
        self.lock()
            .plugin_state
            .active_turns
            .retain(|(id, _), _| *id != agent);
    }
    pub fn notify_state_transition(&self, reason: StateChangeReason) {
        let agents = self
            .snapshot()
            .agent_revisions
            .iter()
            .map(|(_, agent)| agent.id)
            .collect();
        self.notify_state_transition_scoped(reason, &agents, true);
    }

    pub fn notify_state_transition_scoped(
        &self,
        reason: StateChangeReason,
        agents: &BTreeSet<AgentId>,
        include_session: bool,
    ) {
        {
            let mut state = self.lock();
            let mut seen = BTreeSet::new();
            let events = state
                .snapshot
                .state
                .iter()
                .rev()
                .filter(|record| {
                    record
                        .agent
                        .map_or(include_session, |agent| agents.contains(&agent))
                })
                .filter_map(|record| match &record.change {
                    StateChange::Plugin { key, value, .. }
                        if seen.insert((record.agent, key.clone())) =>
                    {
                        value.as_ref().map(|_| StateChangeEvent {
                            key: key.clone(),
                            agent: record.agent,
                            revision: StateRevision(record.seq),
                            reason,
                        })
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            state.plugin_state.enqueue_notices(events);
        }
        self.drain_state_notices();
    }

    pub(crate) fn drain_state_notices(&self) {
        {
            let mut state = self.lock();
            if state.plugin_state.draining_notices {
                return;
            }
            state.plugin_state.draining_notices = true;
        }
        loop {
            let notice = {
                let mut state = self.lock();
                match state.plugin_state.notices.pop_front() {
                    Some(notice) => notice,
                    None => {
                        state.plugin_state.draining_notices = false;
                        return;
                    }
                }
            };
            #[cfg(test)]
            {
                let gate = self.lock().plugin_state.dispatch_gate.take();
                if let Some((entered, release)) = gate {
                    entered.send(()).unwrap();
                    release.recv().unwrap();
                }
            }
            for subscriber in notice.subscribers {
                let _ = subscriber.send(notice.event.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests;
