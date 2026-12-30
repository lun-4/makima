#[cfg(test)]
use crate::journal::SessionJournalSnapshot;
use crate::{
    AgentId, AgentInput, AgentMode, ModeId, ModeRegistry, ToolOutput,
    agent::UNAVAILABLE_RESULT,
    calls::INTERRUPTED_TEXT,
    journal::{DeliveryInboxUsage, SessionJournal, restored_preview_bytes},
    modes, plan_state,
    session::coordinator::{SessionCoordinatorError, SessionCoordinatorHandle},
    session::writer::{Record, SessionWriter, WriterError},
};
use makima_domain::ModelPolicy;
use makima_domain::{
    conversation::{ConversationRelation, ConversationState},
    id::{MakimaId, TurnId},
};
use makima_providers::{
    ContentBlock, Message, Model, ProviderRegistry, Role, TokenUsage, settle_session,
};
use makima_storage::{
    StateDir, StorageError, calls::CallStart, checkpoint::CheckpointClaim,
    checkpoint::CheckpointError, checkpoint::CheckpointPublication, session_lock,
    session_lock::ClaimedSessionLock, session_lock::LockHeartbeat,
    session_lock::OPEN_ELSEWHERE_MSG, session_lock::ResumeBlock,
    session_lock::SessionPublicationGuard, session_state::ParentLink, session_state::StateChange,
    session_state::StoredAgentLifecycle, session_state::StoredCallOp,
    session_state::StoredCancellationReason, session_state::StoredDelivery,
    session_state::StoredDeliveryOp, session_state::StoredPayload, session_state::StoredScopeState,
    session_state::StoredStateRecord, session_state::StoredTurnFailure,
    session_state::StoredTurnFailureKind, session_state::StoredTurnOrigin,
    session_state::StoredTurnOutcome, session_state::StoredTurnProvenance,
    session_state::StoredTurnResult, session_state::StoredTurnStatus, sessions::HistorySnapshot,
    sessions::Session, sessions::SessionError, sessions::SessionRecord, sessions::next_epoch,
    store::LeaseToken, store::StoreError,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    sync::Arc,
};

pub(crate) const CONTINUATION_DISABLED: &str =
    "continuation_disabled: MAKIMA_CONTINUE_ALL_AGENTS=0";
const CONTINUE_ALL_AGENTS_ENV: &str = "MAKIMA_CONTINUE_ALL_AGENTS";
const SEQUENCE_EXHAUSTED: &str = "session recovery exhausted the state sequence";
const RECOVERY_CANCELLED: &str = "session recovery publication cancelled";
const WRONG_WRITER: &str = "recovery writer belongs to another session";

type StoredSession = Session<Message, TokenUsage, ToolOutput>;

pub enum SessionSource {
    Existing(MakimaId),
    New(StoredSession),
    ExistingOrNew(StoredSession),
}

impl SessionSource {
    pub fn id(&self) -> MakimaId {
        match self {
            Self::Existing(id) => *id,
            Self::New(session) | Self::ExistingOrNew(session) => session.id,
        }
    }
}

pub struct OpenModel<'a> {
    pub startup: &'a Model,
    pub explicit: bool,
    pub providers: &'a ProviderRegistry,
    pub policy: &'a ModelPolicy,
}

#[derive(Debug, thiserror::Error)]
pub enum OpenSessionError {
    #[error("session {0}: {OPEN_ELSEWHERE_MSG}")]
    Busy(MakimaId),
    #[error("session {0} already exists")]
    Exists(MakimaId),
    #[error("session {0}: lock ownership was lost")]
    LockLost(MakimaId),
    #[error(transparent)]
    ExistingBlocked(#[from] ResumeBlock),
    #[error("{0}")]
    Compose(String),
    #[error(transparent)]
    Coordinator(#[from] SessionCoordinatorError),
    #[error(transparent)]
    Load(#[from] SessionError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Writer(#[from] WriterError),
    #[error(transparent)]
    Recovery(#[from] CheckpointError),
}

impl OpenSessionError {
    /// The error of the store, whichever way it came.
    pub fn store(&self) -> Option<&StoreError> {
        match self {
            Self::Store(error) => Some(error),
            Self::Storage(error) => error.store(),
            Self::Load(error) => error.store(),
            _ => None,
        }
    }
}

pub struct SessionOpening {
    pub session: StoredSession,
    pub model: Model,
    pub resumed: bool,
    pub warning: Option<String>,
    lease: ClaimedSessionLock,
}

/// A session claimed and loaded (or seeded), before its model is chosen.
pub struct ClaimedSource {
    session: StoredSession,
    resumed: bool,
    lease: ClaimedSessionLock,
}

/// Blocks on the store; see [`claim_source`] for async callers.
pub fn open_session(
    storage: &StateDir,
    source: SessionSource,
    model: OpenModel<'_>,
    resume_cwd: Option<&str>,
) -> Result<SessionOpening, OpenSessionError> {
    claim_source(storage, source, resume_cwd, None)?.into_opening(model)
}

/// Claims the session's lease and loads it. Whoever takes over from the owner
/// of {previous} need not wait for that lease to lapse. Blocks on the store.
pub fn claim_source(
    storage: &StateDir,
    source: SessionSource,
    resume_cwd: Option<&str>,
    previous: Option<&LeaseToken>,
) -> Result<ClaimedSource, OpenSessionError> {
    let id = match &source {
        SessionSource::Existing(id) => *id,
        SessionSource::New(seed) | SessionSource::ExistingOrNew(seed) => seed.id,
    };
    let lease =
        session_lock::claim_after(storage, &id, previous)?.ok_or(OpenSessionError::Busy(id))?;
    let (session, resumed) = match (source, StoredSession::load(id, storage)) {
        (SessionSource::New(_), Ok(_)) => return Err(OpenSessionError::Exists(id)),
        (_, Ok(session)) => {
            if let Some(cwd) = resume_cwd
                && let Some(block) = session_lock::resume_block(&session.cwd, cwd, false)
            {
                return Err(block.into());
            }
            (session, true)
        }
        (SessionSource::New(seed) | SessionSource::ExistingOrNew(seed), Err(error))
            if error.is_not_found() =>
        {
            (seed, false)
        }
        (_, Err(error)) => return Err(error.into()),
    };
    Ok(ClaimedSource {
        session,
        resumed,
        lease,
    })
}

impl ClaimedSource {
    pub fn into_opening(self, model: OpenModel<'_>) -> Result<SessionOpening, OpenSessionError> {
        let Self {
            mut session,
            resumed,
            lease,
        } = self;
        let (selected, warning) = model.select(&session)?;
        if resumed
            && (session.token_usage != TokenUsage::default()
                || !session.usage_by_model().is_empty())
        {
            let view = session.latest_state()?;
            let fast = view
                .scopes
                .get(&session.root_agent_id())
                .and_then(|scope| scope.config.as_ref())
                .map_or(session.meta.fast, |config| config.fast);
            let tokens = session.token_usage;
            settle_session(
                &tokens,
                session.usage_by_model_mut(),
                &selected,
                fast,
                model.providers,
            );
        }
        Ok(SessionOpening {
            session,
            model: selected,
            resumed,
            warning,
            lease,
        })
    }
}

impl OpenModel<'_> {
    pub fn select(&self, session: &StoredSession) -> Result<(Model, Option<String>), SessionError> {
        let view = session.latest_state()?;
        if self.explicit {
            return Ok((self.startup.clone(), None));
        }
        let recorded = view
            .scopes
            .get(&session.root_agent_id())
            .and_then(|scope| scope.config.as_ref())
            .map_or(&session.model, |config| &config.model);
        if *recorded == self.startup.id && self.startup.allowed_by(self.policy) {
            return Ok((self.startup.clone(), None));
        }
        let reason = match self.providers.model(recorded) {
            Ok(model) if model.allowed_by(self.policy) => return Ok((model, None)),
            Ok(_) => "rejected by model policy".to_owned(),
            Err(error) => error.to_string(),
        };
        Ok((
            self.startup.clone(),
            Some(format!(
                "failed to restore model {recorded}: {reason}; using {}",
                self.startup.id
            )),
        ))
    }
}

impl SessionOpening {
    pub fn into_claimed(self) -> (StoredSession, ClaimedSessionLock) {
        (self.session, self.lease)
    }

    pub async fn recover(
        self,
        storage: &StateDir,
        modes: &ModeRegistry,
    ) -> Result<(Arc<SessionWriter>, Arc<LockHeartbeat>, RecoveredSession), OpenSessionError> {
        self.recover_with_continuation(storage, modes, continue_all_agents())
            .await
    }

    pub(crate) async fn recover_with_continuation(
        mut self,
        storage: &StateDir,
        modes: &ModeRegistry,
        continue_turns: bool,
    ) -> Result<(Arc<SessionWriter>, Arc<LockHeartbeat>, RecoveredSession), OpenSessionError> {
        let id = self.session.id;
        let root = self.session.root_or_new();
        self.session.bind_root_id(root)?;
        adopt_legacy_queue(&mut self.session, root)?;
        if self.resumed
            && let Some(warning) = resolve_legacy_mode(&mut self.session, modes, storage)?
        {
            tracing::warn!(%warning, "legacy mode restoration fell back to read-only");
        }
        let writer = Arc::new(SessionWriter::open_leased(
            storage,
            &self.session,
            &mut self.lease,
        )?);
        let lock = Arc::new(LockHeartbeat::spawn(self.lease, move || {
            if let Ok(coordinator) = SessionCoordinatorHandle::resolve(id) {
                coordinator.retire();
            }
        }));
        let candidate =
            RecoveryCandidate::prepare_with_continuation(self.session.clone(), continue_turns)?;
        let recovered = candidate
            .publish(
                &writer,
                CheckpointPublication::default(),
                Arc::new(|publication| {
                    publication
                        .try_publish()
                        .then_some(())
                        .ok_or_else(|| Arc::from(RECOVERY_CANCELLED))
                }),
            )
            .await?;
        Ok((writer, lock, recovered))
    }
}

/// What reopening a session does with the work it interrupted, in one line.
pub fn continuation_notice(turns: usize, calls: usize) -> Option<String> {
    let turns = (turns != 0).then(|| {
        format!(
            "continuing {turns} interrupted turns (set {CONTINUE_ALL_AGENTS_ENV}=0 to stop this)"
        )
    });
    let calls = (calls != 0).then(|| {
        format!("background calls interrupted: {calls} (their agents are told in their next turn)")
    });
    let parts: Vec<_> = turns.into_iter().chain(calls).collect();
    (!parts.is_empty()).then(|| parts.join("; "))
}

pub(crate) fn continue_all_agents() -> bool {
    env::var(CONTINUE_ALL_AGENTS_ENV).as_deref() != Ok("0")
}

/// Seeds {seed} as a fork of {source} working in {cwd}: its history, a
/// branched conversation, its root config and session rules, and a parent
/// link to where {source} stood.
pub fn seed_fork(
    seed: &mut StoredSession,
    source: &StoredSession,
    cwd: &str,
) -> Result<(), SessionError> {
    let mut history = source.history_snapshot();
    history.conversation = history.conversation.take().map(|conversation| {
        ConversationState::fresh(
            conversation.link(ConversationRelation::Branches, history.messages.len()),
        )
    });
    seed.set_model(source.model.clone());
    seed.meta = source.meta.clone();
    seed.meta.child_drafts.clear();
    seed.meta.child_draft_images.clear();
    seed.adopt_history(&history);
    seed.loaded_bytes = source.loaded_bytes;
    seed.set_parent(Some(fork_parent(source)));
    let root = AgentId::generate();
    seed.bind_root_id(root)?;
    for mut change in fork_config_and_rules(source)? {
        let (agent, generation) = if let StateChange::Config(config) = &mut change {
            config.cwd = cwd.to_owned();
            (Some(root), history.epoch)
        } else {
            (None, 0)
        };
        seed.push_state(StoredStateRecord {
            seq: seed.next_state_seq(),
            agent,
            generation,
            change,
        });
    }
    record_held_root_input(seed, root, source.legacy_queue().to_vec())
}

/// Records the prompts a v2 or v3 log queued for the root as held root input,
/// so they reopen in its queue. Run before the writer opens: the v4 rewrite
/// then carries them, and the next open finds no legacy queue.
pub(crate) fn adopt_legacy_queue(
    session: &mut StoredSession,
    root: AgentId,
) -> Result<(), SessionError> {
    let queue = session.take_legacy_queue();
    record_held_root_input(session, root, queue)
}

/// `queue` as held root turns, oldest first.
fn record_held_root_input(
    session: &mut StoredSession,
    root: AgentId,
    queue: Vec<String>,
) -> Result<(), SessionError> {
    if queue.is_empty() {
        return Ok(());
    }
    let generation = session
        .latest_state()?
        .scopes
        .get(&Some(root))
        .map_or(0, |scope| scope.generation);
    let mut changes = Vec::with_capacity(queue.len() * 2 + 1);
    for message in queue {
        let turn = TurnId::generate();
        let input = serde_json::to_value(AgentInput::new(message, Vec::new()))
            .map_err(StorageError::from)?;
        changes.push(StateChange::Admitted {
            turn,
            origin: StoredTurnOrigin::User,
        });
        changes.push(StateChange::TurnInput {
            turn,
            input: Some(input),
            promoted: None,
            preambles: Vec::new(),
            after_message: None,
            policy_generation: None,
        });
    }
    changes.push(StateChange::InputHold {
        held: true,
        every_origin: false,
    });
    for change in changes {
        session.push_state(StoredStateRecord {
            seq: session.next_state_seq(),
            agent: Some(root),
            generation,
            change,
        });
    }
    Ok(())
}

fn fork_config_and_rules(session: &StoredSession) -> Result<Vec<StateChange>, SessionError> {
    let mut state = session.latest_state()?;
    let mut changes = Vec::new();
    if let Some(root) = session.root_agent_id()
        && let Some(config) = state
            .scopes
            .remove(&Some(root))
            .and_then(|scope| scope.config)
    {
        changes.push(StateChange::Config(config));
    }
    if let Some(scope) = state.scopes.remove(&None) {
        changes.push(StateChange::Rules {
            rules: scope.rules,
            yolo: scope.yolo,
        });
    }
    Ok(changes)
}

fn fork_parent(session: &StoredSession) -> ParentLink {
    ParentLink {
        session: session.id,
        message: session.last_message_id(),
    }
}

pub struct RecoveryCandidate {
    pub(crate) session: StoredSession,
    pub(crate) journal: Arc<SessionJournal>,
    records: Vec<SessionRecord<Message, TokenUsage, ToolOutput>>,
}

pub struct RecoveredSession {
    session: StoredSession,
    journal: Arc<SessionJournal>,
}

pub fn resolve_legacy_mode(
    session: &mut StoredSession,
    registry: &ModeRegistry,
    state_dir: &StateDir,
) -> Result<Option<String>, CheckpointError> {
    let session_id = session.id;
    let failure = |message: String| CheckpointError::Save {
        session_id,
        message: message.into(),
    };
    let view = session
        .latest_state()
        .map_err(|error| failure(error.to_string()))?;
    if view
        .scopes
        .get(&session.root_agent_id())
        .is_some_and(|scope| scope.config.is_some())
    {
        return Ok(None);
    }
    let plans = plan_state::plan_entries(&view).map_err(failure)?;
    let mode = modes::saved(&session.meta).map(|(key, _)| key);
    let restored = if mode == Some(ModeId::Plan.key()) {
        let current = session
            .root_agent_id()
            .and_then(|root| plans.get(&root))
            .map_or(AgentMode::Build, |entry| {
                AgentMode::Plan(entry.path.clone())
            });
        modes::resolve(registry, ModeId::Plan.key(), &current, state_dir)
    } else {
        modes::restored(registry, &session.meta, state_dir)
    };
    let (mode, definition, warning) = match restored {
        Ok((mode, definition)) => (mode, definition, None),
        Err(error) => {
            let fallback = modes::read_only_fallback(error);
            (fallback.mode, fallback.definition, fallback.warning)
        }
    };
    let restored = modes::prepare_restore(&definition.stored_snapshot(&mode), registry)
        .map_err(|error| failure(error.to_string()))?;
    session
        .resolve_legacy_mode(restored.definition.stored_snapshot(&restored.mode))
        .map_err(|error| failure(error.to_string()))?;
    Ok(restored.warning.or(warning))
}

impl RecoveryCandidate {
    #[cfg(test)]
    pub fn from_exact(
        session: StoredSession,
        snapshot: SessionJournalSnapshot,
    ) -> Result<Self, CheckpointError> {
        let journal = SessionJournal::from_exact_snapshot(&session, snapshot).map_err(|error| {
            CheckpointError::Save {
                session_id: session.id,
                message: Arc::from(error.to_string()),
            }
        })?;
        Ok(Self {
            session,
            journal: Arc::new(journal),
            records: Vec::new(),
        })
    }

    pub fn prepare(session: StoredSession) -> Result<Self, CheckpointError> {
        Self::prepare_with_continuation(session, continue_all_agents())
    }

    pub fn prepare_with_continuation(
        mut session: StoredSession,
        continue_turns: bool,
    ) -> Result<Self, CheckpointError> {
        let session_id = session.id;
        let failure = |message: String| CheckpointError::Save {
            session_id,
            message: Arc::from(message),
        };
        let mut records = Vec::new();
        let view = session
            .latest_state()
            .map_err(|error| failure(error.to_string()))?;
        let mut seq = session
            .state()
            .iter()
            .map(|record| record.seq)
            .chain(session.agent_revisions().iter().map(|(seq, _)| *seq))
            .chain(session.sequence_high_water())
            .max()
            .unwrap_or(0);
        let goes_on = |agent: Option<AgentId>| {
            let is_over =
                |scope: &StoredScopeState| scope.has_stopped_turn() || ends_cancelled(scope);
            continue_turns && !view.scopes.get(&agent).is_some_and(is_over)
        };
        let previous_epoch = session.history_snapshot().epoch;
        let covered = session.last_message_id();
        let (history, closed) = if goes_on(session.root_agent_id()) {
            (session.history_snapshot(), Vec::new())
        } else {
            sanitize(session.history_snapshot())
        };
        close_calls(&mut session, closed, UNAVAILABLE_RESULT, &mut records);
        session.adopt_history(&history);
        if history.epoch != previous_epoch
            && let Some(root) = session.root_agent_id()
        {
            let compaction = SessionRecord::Compaction {
                agent: root,
                messages: history.messages.as_ref().clone(),
                ids: history.ids.as_ref().clone(),
                covered,
                retained: Vec::new(),
            };
            seq = seq
                .checked_add(1)
                .ok_or_else(|| failure(SEQUENCE_EXHAUSTED.into()))?;
            let record = StoredStateRecord {
                seq,
                agent: Some(root),
                generation: view
                    .scopes
                    .get(&Some(root))
                    .map_or(0, |scope| scope.generation),
                change: StateChange::Compaction {
                    epoch: history.epoch,
                    reason: None,
                },
            };
            session.push_state(record.clone());
            records.push(SessionRecord::Group {
                records: vec![compaction, SessionRecord::State { d: record }],
            });
        }
        let keys: BTreeSet<_> = session
            .subagent_messages()
            .keys()
            .cloned()
            .chain(
                view.agents
                    .values()
                    .filter(|agent| !agent.transcript_key.is_empty())
                    .map(|agent| agent.transcript_key.clone()),
            )
            .collect();
        for key in keys {
            let history = session.subagent_history_snapshot(&key).unwrap_or_default();
            let previous_epoch = history.epoch;
            let covered = session.chat_message_ids(Some(&key)).last().copied();
            let agent = view
                .agents
                .values()
                .find(|agent| agent.transcript_key == key);
            let (history, closed) = if goes_on(agent.map(|agent| agent.id)) {
                (history, Vec::new())
            } else {
                sanitize(history)
            };
            close_calls(&mut session, closed, UNAVAILABLE_RESULT, &mut records);
            session.adopt_subagent_history(key.clone(), &history);
            if let Some(agent) = agent
                && history.epoch != previous_epoch
            {
                let compaction = SessionRecord::Compaction {
                    agent: agent.id,
                    messages: history.messages.as_ref().clone(),
                    ids: history.ids.as_ref().clone(),
                    covered,
                    retained: Vec::new(),
                };
                seq = seq
                    .checked_add(1)
                    .ok_or_else(|| failure(SEQUENCE_EXHAUSTED.into()))?;
                let record = StoredStateRecord {
                    seq,
                    agent: Some(agent.id),
                    generation: view
                        .scopes
                        .get(&Some(agent.id))
                        .map_or(0, |scope| scope.generation),
                    change: StateChange::Compaction {
                        epoch: history.epoch,
                        reason: None,
                    },
                };
                session.push_state(record.clone());
                records.push(SessionRecord::Group {
                    records: vec![compaction, SessionRecord::State { d: record }],
                });
            }
        }
        let mut inbox_usage = BTreeMap::new();
        for (&agent, scope) in &view.scopes {
            let Some(agent) = agent else { continue };
            let child = view
                .agents
                .get(&agent)
                .filter(|record| record.parent.is_some());
            let mut hold = false;
            for (&turn, origin) in &scope.admitted {
                let is_stopped = scope.was_stopped(&turn);
                if !is_stopped && (continue_turns || scope.holds_input(origin)) {
                    continue;
                }
                if scope.turn_inputs.contains_key(&turn)
                    && origin.waits_on_input_hold(child.is_some())
                {
                    hold = true;
                    continue;
                }
                let status = if child.is_some() && !is_stopped {
                    StoredTurnStatus::Failed {
                        failure: StoredTurnFailure {
                            kind: StoredTurnFailureKind::Internal,
                            diagnostic: CONTINUATION_DISABLED.into(),
                            user_message: CONTINUATION_DISABLED.into(),
                            retryable: false,
                        },
                    }
                } else {
                    StoredTurnStatus::Cancelled {
                        reason: StoredCancellationReason::Interrupted,
                    }
                };
                let result = StoredTurnResult {
                    outcome: StoredTurnOutcome {
                        agent_id: agent,
                        turn_id: turn,
                        usage: Default::default(),
                        num_turns: 0,
                        cost: None,
                        list_cost: None,
                        context_size: 0,
                        context_window: 0,
                        measured_tip: None,
                        request_end: None,
                        status,
                    },
                    text: StoredPayload::Inline(String::new()),
                    output: StoredPayload::Inline(Vec::new()),
                    provenance: StoredTurnProvenance {
                        origin: origin.clone(),
                        plugin: None,
                        plugin_generation: None,
                        source_agent: None,
                        source_turn: None,
                    },
                    duration_ms: 0,
                    background_calls: Vec::new(),
                };
                let mut commit = Vec::new();
                if let Some(child) = child
                    && let Some(parent) = child.parent
                    && child
                        .spec
                        .as_ref()
                        .is_some_and(|spec| spec.auto_deliver && !spec.silent)
                {
                    let parent_scope = view.scopes.get(&Some(parent));
                    let usage = inbox_usage.entry(parent).or_insert_with(|| {
                        DeliveryInboxUsage::from_sizes(parent_scope.into_iter().flat_map(|scope| {
                            scope.deliveries.values().filter_map(|op| match op {
                                StoredDeliveryOp::Queued(delivery) => {
                                    Some(restored_preview_bytes(delivery))
                                }
                                _ => None,
                            })
                        }))
                    });
                    let mut report = StoredDelivery {
                        label: child.label.clone(),
                        result: result.clone(),
                        held: false,
                        preview_bytes: None,
                    };
                    let bytes = restored_preview_bytes(&report);
                    if usage.admit(bytes).is_ok() {
                        report.preview_bytes = Some(bytes);
                        seq = seq
                            .checked_add(1)
                            .ok_or_else(|| failure(SEQUENCE_EXHAUSTED.into()))?;
                        let delivery = StoredStateRecord {
                            seq,
                            agent: Some(parent),
                            generation: parent_scope.map_or(0, |scope| scope.generation),
                            change: StateChange::Delivery {
                                id: (agent, turn),
                                op: StoredDeliveryOp::Queued(Box::new(report)),
                            },
                        };
                        session.push_state(delivery.clone());
                        commit.push(SessionRecord::State { d: delivery });
                    }
                }

                let messages = if child.is_none() {
                    scope.hold_joined_input(&turn)
                } else {
                    Vec::new()
                };
                for change in [StateChange::Turn { turn, result }]
                    .into_iter()
                    .chain(messages)
                {
                    seq = seq
                        .checked_add(1)
                        .ok_or_else(|| failure(SEQUENCE_EXHAUSTED.into()))?;
                    let record = StoredStateRecord {
                        seq,
                        agent: Some(agent),
                        generation: scope.generation,
                        change,
                    };
                    session.push_state(record.clone());
                    commit.push(SessionRecord::State { d: record });
                }
                records.extend(SessionRecord::group(commit));
            }
            if hold {
                seq = seq
                    .checked_add(1)
                    .ok_or_else(|| failure(SEQUENCE_EXHAUSTED.into()))?;
                let record = StoredStateRecord {
                    seq,
                    agent: Some(agent),
                    generation: scope.generation,
                    change: StateChange::InputHold {
                        held: true,
                        every_origin: child.is_some(),
                    },
                };
                session.push_state(record.clone());
                records.push(SessionRecord::State { d: record });
            }
            let has_future = view.agents.get(&agent).is_none_or(|record| {
                record.lifecycle == StoredAgentLifecycle::Open && record.restorable.is_ok()
            });
            let mut interrupted = Vec::new();
            let calls = scope.background_calls.iter().filter_map(|(&id, call)| {
                let op = if !has_future {
                    StoredCallOp::Dropped
                } else if call.result.is_none() {
                    interrupted.push(ClosedCall {
                        id: call.call.tool_use_id.clone(),
                        tool: call.call.tool.clone(),
                    });
                    StoredCallOp::interrupted()
                } else {
                    return None;
                };
                Some(StateChange::BackgroundCall { id, op })
            });
            let settled = scope
                .compacts
                .keys()
                .filter(|_| !continue_turns)
                .map(|&id| StateChange::CompactSettled { id });
            for change in calls.chain(settled) {
                seq = seq
                    .checked_add(1)
                    .ok_or_else(|| failure(SEQUENCE_EXHAUSTED.into()))?;
                let record = StoredStateRecord {
                    seq,
                    agent: Some(agent),
                    generation: scope.generation,
                    change,
                };
                session.push_state(record.clone());
                records.push(SessionRecord::State { d: record });
            }
            close_calls(&mut session, interrupted, INTERRUPTED_TEXT, &mut records);
        }
        let journal = Arc::new(
            SessionJournal::from_session(&session).map_err(|error| failure(error.to_string()))?,
        );
        Ok(Self {
            session,
            journal,
            records,
        })
    }

    pub async fn publish(
        self,
        writer: &SessionWriter,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> Result<RecoveredSession, CheckpointError> {
        let session_id = self.session.id;
        if writer.session_id() != session_id {
            return Err(CheckpointError::Save {
                session_id,
                message: Arc::from(WRONG_WRITER),
            });
        }
        claim(&publication).map_err(|message| CheckpointError::Save {
            session_id,
            message,
        })?;
        self.journal
            .bind_writer(writer.clone())
            .map_err(|error| CheckpointError::Save {
                session_id,
                message: error.to_string().into(),
            })?;
        writer
            .append(self.records)
            .await
            .map_err(|error| CheckpointError::Save {
                session_id,
                message: Arc::from(error.to_string()),
            })?;
        writer.attach_journal(&self.journal);
        Ok(RecoveredSession {
            session: self.session,
            journal: self.journal,
        })
    }

    pub(crate) fn journal(&self) -> Arc<SessionJournal> {
        Arc::clone(&self.journal)
    }

    /// Binds the journal to {writer} and saves what the open changed. Unless
    /// {saving}, that waits in the journal until the session has content.
    pub(crate) async fn publish_staged(
        mut self,
        writer: &SessionWriter,
        guard: SessionPublicationGuard,
        saving: bool,
    ) -> Result<(), OpenSessionError> {
        if writer.session_id() != self.session.id {
            return Err(OpenSessionError::Compose(WRONG_WRITER.into()));
        }
        let snapshot = self.journal.projection();
        self.records.extend(self.journal.take_unwritten());
        if saving || snapshot.has_content() {
            writer.append_recovery(self.records, guard).await?;
        } else {
            self.journal.hold(self.records);
        }
        self.journal
            .acknowledge(&snapshot)
            .and_then(|()| self.journal.bind_writer(writer.clone()))
            .map_err(|error| OpenSessionError::Compose(error.to_string()))?;
        writer.attach_journal(&self.journal);
        Ok(())
    }

    pub fn session(&self) -> &StoredSession {
        &self.session
    }

    #[cfg(test)]
    pub fn finalize_after_publication(self) -> RecoveredSession {
        RecoveredSession {
            session: self.session,
            journal: self.journal,
        }
    }
}

impl SessionWriter {
    pub async fn recover(
        &self,
        session: StoredSession,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> Result<RecoveredSession, CheckpointError> {
        RecoveryCandidate::prepare(session)?
            .publish(self, publication, claim)
            .await
    }
}

impl RecoveredSession {
    pub fn session(&self) -> &StoredSession {
        &self.session
    }

    pub fn journal(&self) -> Arc<SessionJournal> {
        Arc::clone(&self.journal)
    }

    pub fn into_parts(self) -> (StoredSession, Arc<SessionJournal>) {
        (self.session, self.journal)
    }
}

/// Whether the user cancelled what the agent did last and no turn goes on from
/// it. The cancel is saved before the turn has closed its calls, so a crash can
/// leave some open, which the next turn would otherwise run again.
fn ends_cancelled(scope: &StoredScopeState) -> bool {
    let last = scope
        .results
        .back()
        .map(|(_, result)| &result.outcome.status);
    let by_user = StoredCancellationReason::User;
    matches!(last, Some(StoredTurnStatus::Cancelled { reason }) if *reason == by_user)
        && scope
            .admitted
            .keys()
            .all(|turn| scope.turn_inputs.contains_key(turn))
}

/// A call that got no result, and was given one that says so.
pub(crate) struct ClosedCall {
    pub(crate) id: String,
    pub(crate) tool: String,
}

/// A call of the last reply, until the message after it was looked at.
struct AwaitedCall<'a> {
    id: &'a str,
    tool: &'a str,
    answered: bool,
}

pub(crate) fn sanitize(
    mut history: HistorySnapshot<Message>,
) -> (HistorySnapshot<Message>, Vec<ClosedCall>) {
    let mut messages: Vec<Message> = Vec::with_capacity(history.messages.len());
    let mut ids = Vec::with_capacity(history.messages.len());
    let mut calls: Vec<AwaitedCall> = Vec::new();
    let mut closed = Vec::new();
    for (index, original) in history.messages.iter().enumerate() {
        let mut message = original.clone();
        let (mut had_results, mut kept_results) = (false, false);
        if matches!(message.role, Role::User) {
            message.content.retain(|block| match block {
                ContentBlock::ToolResult { tool_use_id, .. } => {
                    had_results = true;
                    let mut matched = false;
                    for call in &mut calls {
                        if call.id == tool_use_id {
                            call.answered = true;
                            matched = true;
                        }
                    }
                    kept_results |= matched;
                    matched
                }
                _ => true,
            });
            if had_results && !kept_results {
                message
                    .content
                    .retain(|block| !matches!(block, ContentBlock::Image { .. }));
                if message.content.is_empty() {
                    continue;
                }
            }
        }
        if !kept_results {
            if had_results
                && messages
                    .last()
                    .is_some_and(|last| last.role == Role::Assistant)
            {
                message
                    .content
                    .extend(missing_results(&mut calls, &mut closed));
            } else {
                complete_tool_results(&mut messages, &mut ids, &mut calls, &mut closed);
            }
        }
        if matches!(message.role, Role::Assistant) {
            calls.extend(original.tool_uses().map(|(id, tool, _)| AwaitedCall {
                id,
                tool,
                answered: false,
            }));
        }
        if !message.content.is_empty() {
            messages.push(message);
            ids.push(history.ids[index]);
        }
    }
    complete_tool_results(&mut messages, &mut ids, &mut calls, &mut closed);
    if history.messages.as_ref() != &messages {
        history.epoch = next_epoch();
        history.covered = history.ids.last().copied();
        history.ids = Arc::new(ids);
        history.messages = Arc::new(messages);
    }
    (history, closed)
}

/// Makes the records of the {closed} calls agree with what the model is {told}.
fn close_calls(
    session: &mut StoredSession,
    closed: Vec<ClosedCall>,
    told: &str,
    records: &mut Vec<Record>,
) {
    for ClosedCall { id, tool } in closed {
        let start = || CallStart {
            tool: tool.clone(),
            summary: tool.clone(),
            ..CallStart::default()
        };
        let output = ToolOutput::Plain(told.into());
        let ops: Vec<_> = session.calls().cut_short(&id, start, output).collect();
        for op in ops {
            session.apply_call(&id, op.clone());
            let id = id.clone();
            records.push(SessionRecord::Call { id, d: op });
        }
    }
}

fn unavailable(tool_use_id: String) -> ContentBlock {
    ContentBlock::ToolResult {
        tool_use_id,
        content: UNAVAILABLE_RESULT.to_owned(),
        is_error: true,
    }
}

fn missing_results(
    calls: &mut Vec<AwaitedCall>,
    closed: &mut Vec<ClosedCall>,
) -> Vec<ContentBlock> {
    let missing: Vec<_> = calls.drain(..).filter(|call| !call.answered).collect();
    closed.extend(missing.iter().map(|call| ClosedCall {
        id: call.id.to_owned(),
        tool: call.tool.to_owned(),
    }));
    missing
        .iter()
        .map(|call| unavailable(call.id.to_owned()))
        .collect()
}

fn complete_tool_results(
    messages: &mut Vec<Message>,
    ids: &mut Vec<MakimaId>,
    calls: &mut Vec<AwaitedCall>,
    closed: &mut Vec<ClosedCall>,
) {
    if calls.is_empty() {
        return;
    }
    let missing = missing_results(calls, closed);
    if let Some(last) = messages.last_mut().filter(|last| last.role == Role::User) {
        last.content.extend(missing);
    } else {
        messages.push(Message {
            role: Role::User,
            content: missing,
            display_text: Some(String::new()),
            ..Default::default()
        });
        ids.push(MakimaId::generate());
    }
}

#[cfg(test)]
pub(crate) mod tests;
