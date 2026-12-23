use makima_domain::LockExt;
use std::collections::{BTreeMap, HashMap};
use std::ops::Deref;
use std::sync::{Arc, Mutex};

use event_listener::{Event, EventListener};
use makima_domain::{ThinkingLevels, ThinkingRow};
use makima_providers::{ModelId, ThinkingConfig};
use makima_storage::session_state::StoredOptions;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[cfg(test)]
use crate::test_util::Checkpoints;

pub const MODEL_OPTION_ID: &str = "model";
pub const YOLO_OPTION_ID: &str = "yolo";
pub const FAST_OPTION_ID: &str = "fast";
pub const FAST_PENDING_MODEL_OPTION_ID: &str = "fast_pending_model";
pub const WORKFLOW_OPTION_ID: &str = "workflow";
pub const COMPACTION_OPTION_ID: &str = "compaction";
pub const THINKING_OPTION_ID: &str = "thinking";
pub const ENABLED_VALUE: &str = "enabled";
pub const DISABLED_VALUE: &str = "disabled";

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SessionOptionOwner {
    Builtin,
    Plugin { plugin: Arc<str>, generation: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionOptionCategory {
    Model,
    Mode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionOptionValue {
    pub value: Arc<str>,
    pub name: Arc<str>,
}

/// The domain an option accepts beyond the values it can enumerate. Thinking
/// is the case that needs one: a client picks from the named efforts, but a
/// token budget is any number, so the list cannot be the whole domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreeValueDomain {
    /// Anything [`ThinkingConfig`] can read, which includes a token budget.
    ThinkingSetting,
}

impl FreeValueDomain {
    fn accepts(self, value: &str) -> bool {
        match self {
            Self::ThinkingSetting => value.parse::<ThinkingConfig>().is_ok(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionOptionDefinition {
    pub id: Arc<str>,
    pub owner: SessionOptionOwner,
    pub name: Arc<str>,
    pub description: Arc<str>,
    pub category: SessionOptionCategory,
    pub values: Arc<[SessionOptionValue]>,
    /// `None` when `values` is the whole domain, which is every option but
    /// thinking.
    pub free_value: Option<FreeValueDomain>,
    pub initial_value: Arc<str>,
    pub persistent: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionOptionState {
    pub definition: SessionOptionDefinition,
    pub current_value: Arc<str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionOptionsSnapshot {
    pub version: u64,
    pub options: Arc<[SessionOptionState]>,
    pending_fast_model: Option<ModelId>,
}

impl SessionOptionsSnapshot {
    pub(crate) fn set_pending_fast_model(&mut self, model: Option<&ModelId>) {
        self.pending_fast_model = model.cloned();
    }

    pub fn pending_fast_model(&self) -> Option<&ModelId> {
        self.pending_fast_model.as_ref()
    }

    pub fn values(&self) -> BTreeMap<String, String> {
        self.options
            .iter()
            .map(|option| {
                (
                    option.definition.id.to_string(),
                    option.current_value.to_string(),
                )
            })
            .collect()
    }

    pub fn config_values(&self) -> StoredOptions {
        let mut values = self.values();
        values.remove(YOLO_OPTION_ID);
        StoredOptions {
            values,
            pending_fast_model: self.pending_fast_model.clone(),
        }
    }

    pub(crate) fn set_yolo(&mut self, enabled: bool) {
        let mut options = self.options.to_vec();
        if let Some(option) = options
            .iter_mut()
            .find(|option| option.definition.id.as_ref() == YOLO_OPTION_ID)
        {
            option.current_value = Arc::from(if enabled {
                ENABLED_VALUE
            } else {
                DISABLED_VALUE
            });
        }
        self.options = options.into();
    }

    /// Whether boolean option {id} is on; an absent option is off.
    pub fn enabled(&self, id: &str) -> bool {
        self.options.iter().any(|option| {
            option.definition.id.as_ref() == id && option.current_value.as_ref() == ENABLED_VALUE
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SessionOptionError {
    #[error("session options are reserved by another mutation")]
    Busy,
    #[error("unknown session option: {0}")]
    UnknownId(Arc<str>),
    #[error("invalid value {value:?} for session option {id}")]
    InvalidValue { id: Arc<str>, value: Arc<str> },
    #[error("{0}")]
    UnresolvedModel(Arc<str>),
    #[error("session option owner is unavailable: {0}")]
    UnavailableOwner(Arc<str>),
    #[error("session option was replaced by a newer plugin generation: {0}")]
    StaleHandle(Arc<str>),
    #[error("session option rejected by policy: {0}")]
    PolicyRejected(Arc<str>),
    #[error("Fast mode is unsupported by the current model")]
    FastUnsupported,
    #[error("Thinking is unsupported by the current model")]
    ThinkingUnsupported,
    #[error("session option callback failed: {0}")]
    CallbackFailed(Arc<str>),
    #[error("invalid session option definition: {0}")]
    InvalidDefinition(Arc<str>),
}

#[derive(Clone)]
struct State {
    version: u64,
    definitions: Vec<SessionOptionDefinition>,
    values: HashMap<Arc<str>, Arc<str>>,
    pending_fast_model: Option<ModelId>,
}

impl State {
    fn definition_mut(
        &mut self,
        id: &str,
    ) -> Result<&mut SessionOptionDefinition, SessionOptionError> {
        self.definitions
            .iter_mut()
            .find(|definition| definition.id.as_ref() == id)
            .ok_or_else(|| SessionOptionError::UnknownId(Arc::from(id)))
    }
}

#[derive(Clone)]
pub(crate) struct SessionOptionsCandidate {
    base_version: u64,
    state: State,
}

impl SessionOptionsCandidate {
    pub(crate) fn set_pending_fast(&mut self, model: Option<&ModelId>) {
        let model = model.cloned();
        if self.state.pending_fast_model != model {
            self.state.pending_fast_model = model;
            if self.state.version == self.base_version {
                self.state.version += 1;
            }
        }
    }

    pub(crate) fn clear_pending_fast(&mut self) {
        self.set_pending_fast(None);
    }

    pub(crate) fn base_version(&self) -> u64 {
        self.base_version
    }
}

struct OptionsState {
    committed: State,
    reserved: bool,
}

impl Deref for OptionsState {
    type Target = State;

    fn deref(&self) -> &Self::Target {
        &self.committed
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum OptionsCheckpoint {
    /// A committed snapshot is published, before subscribers wake.
    Published,
}

pub struct SessionOptions {
    state: Mutex<OptionsState>,
    changed: Event,
    #[cfg(test)]
    pub(crate) checkpoints: Checkpoints<OptionsCheckpoint>,
}

pub(crate) struct SessionOptionsReservation {
    options: Arc<SessionOptions>,
    base_version: u64,
}

impl SessionOptionsReservation {
    pub(crate) fn commit(self, candidate: SessionOptionsCandidate) -> SessionOptionsSnapshot {
        self.install(candidate)
    }

    pub(crate) fn install(&self, candidate: SessionOptionsCandidate) -> SessionOptionsSnapshot {
        let mut state = self.options.state.lock_unpoisoned();
        assert_eq!(candidate.base_version, self.base_version);
        state.committed = candidate.state;
        let snapshot = snapshot(&state);
        drop(state);
        self.options.published();
        snapshot
    }
}

impl Drop for SessionOptionsReservation {
    fn drop(&mut self) {
        self.options.state.lock_unpoisoned().reserved = false;
        self.options.changed.notify(usize::MAX);
    }
}

pub struct SessionOptionsSubscription {
    options: Arc<SessionOptions>,
    observed_version: u64,
}

impl SessionOptionDefinition {
    pub fn validate(&self) -> Result<(), SessionOptionError> {
        if !valid_id(&self.id, &self.owner) {
            return Err(SessionOptionError::InvalidDefinition(Arc::from(
                "option ID does not match its owner",
            )));
        }
        if self.values.is_empty() {
            return Err(SessionOptionError::InvalidDefinition(Arc::from(
                "option values must not be empty",
            )));
        }
        let mut seen = BTreeMap::new();
        for value in self.values.iter() {
            if value.value.is_empty() || seen.insert(value.value.as_ref(), ()).is_some() {
                return Err(SessionOptionError::InvalidDefinition(Arc::from(
                    "option values must be non-empty and unique",
                )));
            }
        }
        if !self.accepts(&self.initial_value) {
            return Err(SessionOptionError::InvalidDefinition(Arc::from(
                "initial value is not selectable",
            )));
        }
        Ok(())
    }

    pub fn accepts(&self, value: &str) -> bool {
        self.values
            .iter()
            .any(|candidate| candidate.value.as_ref() == value)
            || self.free_value.is_some_and(|domain| domain.accepts(value))
    }
}

/// The thinking settings a frontend lists: the ones the model has, and the
/// {current} one when it is a budget or a level kept from another model.
pub(super) fn thinking_values(
    levels: Option<&ThinkingLevels>,
    current: &str,
) -> Arc<[SessionOptionValue]> {
    let mut values: Vec<_> = ThinkingRow::offered(levels)
        .into_iter()
        .map(|row| SessionOptionValue {
            value: Arc::from(row.name),
            name: Arc::from(row.to_string()),
        })
        .collect();
    if !values.iter().any(|value| value.value.as_ref() == current) {
        values.push(SessionOptionValue {
            value: Arc::from(current),
            name: Arc::from(current),
        });
    }
    values.into()
}

impl SessionOptions {
    fn published(&self) {
        #[cfg(test)]
        self.checkpoints.hit(OptionsCheckpoint::Published);
        self.changed.notify(usize::MAX);
    }

    pub fn new(
        definitions: Vec<SessionOptionDefinition>,
        persisted: &StoredOptions,
    ) -> Result<Arc<Self>, SessionOptionError> {
        let mut values = HashMap::with_capacity(definitions.len());
        let mut ids = BTreeMap::new();
        for definition in &definitions {
            if definition.id.as_ref() == FAST_PENDING_MODEL_OPTION_ID {
                return Err(SessionOptionError::InvalidDefinition(Arc::clone(
                    &definition.id,
                )));
            }
            definition.validate()?;
            if ids.insert(definition.id.as_ref(), ()).is_some() {
                return Err(SessionOptionError::InvalidDefinition(Arc::from(
                    "option IDs must be unique",
                )));
            }
            let value = persisted
                .values
                .get(definition.id.as_ref())
                .filter(|value| definition.persistent && definition.accepts(value))
                .map(|value| Arc::from(value.as_str()))
                .unwrap_or_else(|| Arc::clone(&definition.initial_value));
            values.insert(Arc::clone(&definition.id), value);
        }
        Ok(Arc::new(Self {
            state: Mutex::new(OptionsState {
                committed: State {
                    version: 1,
                    definitions,
                    values,
                    pending_fast_model: persisted.pending_fast_model.clone(),
                },
                reserved: false,
            }),
            changed: Event::new(),
            #[cfg(test)]
            checkpoints: Checkpoints::default(),
        }))
    }

    pub fn snapshot(&self) -> SessionOptionsSnapshot {
        let state = self.state.lock_unpoisoned();
        snapshot(&state)
    }

    pub(crate) fn try_reserve(
        self: &Arc<Self>,
        expected_version: Option<u64>,
    ) -> Result<SessionOptionsReservation, SessionOptionError> {
        let mut state = self.state.lock_unpoisoned();
        if expected_version.is_some_and(|version| version != state.version) {
            return Err(SessionOptionError::StaleHandle(Arc::from(
                "session option snapshot changed during validation",
            )));
        }
        if state.reserved {
            return Err(SessionOptionError::Busy);
        }
        state.reserved = true;
        Ok(SessionOptionsReservation {
            options: Arc::clone(self),
            base_version: state.version,
        })
    }

    pub(crate) fn reserve(
        self: &Arc<Self>,
        candidate: &SessionOptionsCandidate,
    ) -> Result<SessionOptionsReservation, SessionOptionError> {
        self.try_reserve(Some(candidate.base_version()))
    }

    pub(crate) fn prepare_set(
        &self,
        id: &str,
        value: &str,
    ) -> Result<Option<SessionOptionsCandidate>, SessionOptionError> {
        self.prepare_set_values(&[(id, value)])
    }

    pub(crate) fn prepare_set_values(
        &self,
        values: &[(&str, &str)],
    ) -> Result<Option<SessionOptionsCandidate>, SessionOptionError> {
        let state = self.state.lock_unpoisoned();
        Self::prepare_set_values_from_state(&state, values)
    }

    pub(crate) fn prepare_actor_config(
        &self,
        model: &ModelId,
        fast: &str,
        thinking_levels: Option<&ThinkingLevels>,
        thinking: &str,
        workflow: &str,
    ) -> Result<Option<SessionOptionsCandidate>, SessionOptionError> {
        let state = self.state.lock_unpoisoned();
        let mut candidate = state.clone();
        if candidate
            .pending_fast_model
            .as_ref()
            .is_some_and(|pending| pending != model || fast == ENABLED_VALUE)
        {
            candidate.pending_fast_model = None;
        }
        let model = model.to_string();
        let model = model.as_str();
        let definition = candidate.definition_mut(MODEL_OPTION_ID)?;
        if !definition.accepts(model) {
            let mut choices = definition.values.to_vec();
            choices.push(SessionOptionValue {
                value: Arc::from(model),
                name: Arc::from(model),
            });
            definition.values = choices.into();
        }
        candidate.definition_mut(THINKING_OPTION_ID)?.values =
            thinking_values(thinking_levels, thinking);
        let prepared = Self::prepare_set_values_from_state(
            &candidate,
            &[
                (MODEL_OPTION_ID, model),
                (FAST_OPTION_ID, fast),
                (THINKING_OPTION_ID, thinking),
                (WORKFLOW_OPTION_ID, workflow),
            ],
        )?;
        Ok(prepared.or_else(|| {
            let changed = candidate.pending_fast_model != state.pending_fast_model
                || candidate.definitions != state.definitions;
            changed.then(|| {
                candidate.version += 1;
                SessionOptionsCandidate {
                    base_version: state.version,
                    state: candidate,
                }
            })
        }))
    }

    fn prepare_set_values_from_state(
        state: &State,
        values: &[(&str, &str)],
    ) -> Result<Option<SessionOptionsCandidate>, SessionOptionError> {
        let mut resolved = Vec::with_capacity(values.len());
        for (id, value) in values {
            let definition = state
                .definitions
                .iter()
                .find(|definition| definition.id.as_ref() == *id)
                .ok_or_else(|| SessionOptionError::UnknownId(Arc::from(*id)))?;
            if !definition.accepts(value) {
                return Err(SessionOptionError::InvalidValue {
                    id: Arc::from(*id),
                    value: Arc::from(*value),
                });
            }
            resolved.push((Arc::clone(&definition.id), Arc::from(*value)));
        }
        if resolved
            .iter()
            .all(|(id, value)| state.values.get(id).is_some_and(|current| current == value))
        {
            return Ok(None);
        }
        let mut candidate = state.clone();
        candidate.values.extend(resolved);
        candidate.version += 1;
        Ok(Some(SessionOptionsCandidate {
            base_version: state.version,
            state: candidate,
        }))
    }

    pub(crate) fn prepare_replace_plugin(
        &self,
        plugin: &str,
        definitions: Vec<SessionOptionDefinition>,
    ) -> Result<Option<SessionOptionsCandidate>, SessionOptionError> {
        for definition in &definitions {
            definition.validate()?;
            if definition.id.as_ref() == FAST_PENDING_MODEL_OPTION_ID {
                return Err(SessionOptionError::InvalidDefinition(Arc::clone(
                    &definition.id,
                )));
            }
            if !matches!(
                &definition.owner,
                SessionOptionOwner::Plugin { plugin: owner, .. } if owner.as_ref() == plugin
            ) {
                return Err(SessionOptionError::InvalidDefinition(Arc::from(
                    "plugin definition owner does not match replacement owner",
                )));
            }
        }
        let mut candidate_ids = BTreeMap::new();
        for definition in &definitions {
            if candidate_ids.insert(definition.id.as_ref(), ()).is_some() {
                return Err(SessionOptionError::InvalidDefinition(Arc::from(
                    "option IDs must be unique",
                )));
            }
        }

        let state = self.state.lock_unpoisoned();
        for definition in &definitions {
            if state.definitions.iter().any(|current| {
                current.id == definition.id
                    && !matches!(
                        &current.owner,
                        SessionOptionOwner::Plugin { plugin: owner, .. }
                            if owner.as_ref() == plugin
                    )
            }) {
                return Err(SessionOptionError::UnavailableOwner(Arc::clone(
                    &definition.id,
                )));
            }
        }

        let insertion = state
            .definitions
            .iter()
            .position(|definition| {
                matches!(
                    &definition.owner,
                    SessionOptionOwner::Plugin { plugin: owner, .. } if owner.as_ref() == plugin
                )
            })
            .unwrap_or(state.definitions.len());
        let mut next_definitions = state
            .definitions
            .iter()
            .filter(|definition| {
                !matches!(
                    &definition.owner,
                    SessionOptionOwner::Plugin { plugin: owner, .. } if owner.as_ref() == plugin
                )
            })
            .cloned()
            .collect::<Vec<_>>();
        next_definitions.splice(insertion..insertion, definitions);

        let mut next_values = HashMap::with_capacity(next_definitions.len());
        for definition in &next_definitions {
            let value = state
                .values
                .get(&definition.id)
                .filter(|value| definition.accepts(value))
                .cloned()
                .unwrap_or_else(|| Arc::clone(&definition.initial_value));
            next_values.insert(Arc::clone(&definition.id), value);
        }
        if state.definitions == next_definitions && state.values == next_values {
            return Ok(None);
        }
        Ok(Some(SessionOptionsCandidate {
            base_version: state.version,
            state: State {
                version: state.version + 1,
                definitions: next_definitions,
                values: next_values,
                pending_fast_model: state.pending_fast_model.clone(),
            },
        }))
    }

    pub(crate) fn publish_batch<'a>(
        reservations: impl IntoIterator<Item = &'a SessionOptionsReservation>,
    ) {
        for reservation in reservations {
            reservation.options.published();
        }
    }

    pub(crate) fn commit_batch_unpublished(
        candidates: Vec<(&SessionOptionsReservation, SessionOptionsCandidate)>,
        before_commit: impl FnOnce() -> Result<(), SessionOptionError>,
    ) -> Result<Vec<SessionOptionsSnapshot>, SessionOptionError> {
        if candidates
            .iter()
            .enumerate()
            .any(|(index, (reservation, _))| {
                candidates[..index]
                    .iter()
                    .any(|(previous, _)| Arc::ptr_eq(&reservation.options, &previous.options))
            })
        {
            return Err(SessionOptionError::Busy);
        }
        let mut guards = candidates
            .iter()
            .map(|(reservation, _)| reservation.options.state.lock_unpoisoned())
            .collect::<Vec<_>>();
        for (guard, (reservation, candidate)) in guards.iter().zip(&candidates) {
            if guard.version != candidate.base_version
                || reservation.base_version != candidate.base_version
            {
                return Err(SessionOptionError::StaleHandle(Arc::from(
                    "session option snapshot changed during commit",
                )));
            }
        }
        before_commit()?;
        let mut snapshots = Vec::with_capacity(candidates.len());
        for (guard, (_, candidate)) in guards.iter_mut().zip(&candidates) {
            guard.committed = candidate.state.clone();
            snapshots.push(snapshot(guard));
        }
        Ok(snapshots)
    }

    pub(crate) fn prepare_replace_definition(
        &self,
        definition: SessionOptionDefinition,
    ) -> Result<Option<SessionOptionsCandidate>, SessionOptionError> {
        definition.validate()?;
        let state = self.state.lock_unpoisoned();
        let index = state
            .definitions
            .iter()
            .position(|current| current.id == definition.id)
            .ok_or_else(|| SessionOptionError::UnknownId(Arc::clone(&definition.id)))?;
        if state.definitions[index].owner != definition.owner {
            return Err(SessionOptionError::UnavailableOwner(Arc::clone(
                &definition.id,
            )));
        }
        let current_value = state
            .values
            .get(&definition.id)
            .cloned()
            .unwrap_or_else(|| Arc::clone(&definition.initial_value));
        let value = if definition.accepts(&current_value) {
            current_value
        } else {
            Arc::clone(&definition.initial_value)
        };
        if state.definitions[index] == definition
            && state
                .values
                .get(&definition.id)
                .is_some_and(|current| current == &value)
        {
            return Ok(None);
        }
        let mut candidate = state.clone();
        candidate.definitions[index] = definition;
        candidate
            .values
            .insert(Arc::clone(&candidate.definitions[index].id), value);
        candidate.version += 1;
        Ok(Some(SessionOptionsCandidate {
            base_version: state.version,
            state: candidate,
        }))
    }

    pub(crate) fn unchanged_candidate(&self) -> SessionOptionsCandidate {
        let state = self.state.lock_unpoisoned();
        SessionOptionsCandidate {
            base_version: state.version,
            state: state.clone(),
        }
    }

    pub(crate) fn candidate_snapshot(
        candidate: &SessionOptionsCandidate,
    ) -> SessionOptionsSnapshot {
        snapshot(&candidate.state)
    }

    pub(crate) async fn wait_unreserved(&self) {
        loop {
            let listener: EventListener = self.changed.listen();
            if !self.state.lock_unpoisoned().reserved {
                return;
            }
            listener.await;
        }
    }

    pub fn subscribe(self: &Arc<Self>) -> SessionOptionsSubscription {
        SessionOptionsSubscription {
            options: Arc::clone(self),
            observed_version: self.snapshot().version,
        }
    }
}

impl SessionOptionsSubscription {
    pub async fn changed(&mut self) -> SessionOptionsSnapshot {
        loop {
            let listener: EventListener = self.options.changed.listen();
            let snapshot = self.options.snapshot();
            if snapshot.version != self.observed_version {
                self.observed_version = snapshot.version;
                return snapshot;
            }
            listener.await;
        }
    }
}

fn snapshot(state: &State) -> SessionOptionsSnapshot {
    let options = state
        .definitions
        .iter()
        .map(|definition| SessionOptionState {
            definition: definition.clone(),
            current_value: state
                .values
                .get(&definition.id)
                .cloned()
                .unwrap_or_else(|| Arc::clone(&definition.initial_value)),
        })
        .collect::<Vec<_>>()
        .into();
    SessionOptionsSnapshot {
        version: state.version,
        options,
        pending_fast_model: state.pending_fast_model.clone(),
    }
}

fn valid_id(id: &str, owner: &SessionOptionOwner) -> bool {
    if id.is_empty()
        || !id.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'.')
        })
    {
        return false;
    }
    match owner {
        SessionOptionOwner::Builtin => !id.contains('.'),
        SessionOptionOwner::Plugin { plugin, .. } => id
            .strip_prefix(plugin.as_ref())
            .is_some_and(|suffix| suffix.starts_with('.') && suffix.len() > 1),
    }
}

#[cfg(test)]
mod tests;
