use makima_domain::LockExt;
use makima_providers::PreparedProvider;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock};

use makima_domain::ModelPolicy;
use makima_domain::id::{MakimaId, TurnId};
use makima_domain::{ModelId, ModelSelectionPatch};
use makima_providers::provider::BoxFuture;
use makima_providers::{Message, ThinkingConfig};
use makima_storage::StateDir;
use makima_storage::checkpoint::{
    CheckpointClaim, CheckpointError, CheckpointFuture, CheckpointPublication, CheckpointRequest,
    CheckpointVersion, CheckpointWriter,
};
use makima_storage::defaults::DefaultsStore;
use makima_storage::session_state::StateChange;
use makima_storage::session_state::StoredOptions;
use makima_storage::sessions::HistorySnapshot;
use smol::channel::{self, Receiver, Sender};
use thiserror::Error;

use crate::actor::{
    ActorError, ConfigChange, ConfigCommit, ConfigPatch, ConfigPublicationGuard,
    EffectiveAgentConfig, PreparedOperationTicket, PreparedTransaction,
};
use crate::cancel::{CancelToken, CancelTrigger, PublicationGuard, PublicationRegistration};
use crate::config_change::{
    ConfigChangeError, ConfigChangeTicket, QueuedChange, prepare_patch, reserve_in_turn,
    reserve_in_turn_for_actor, waiting,
};
use crate::context::{ContextPolicy, RootContext, root_context};
use crate::journal::{
    JournalChange, JournalCommit, JournalPrepared, JournalPublication, SessionJournal,
    SessionJournalSnapshot,
};
use crate::manager::{AgentRef, ManagerError};
use crate::permissions::{PermissionManager, PermissionSnapshot};
use crate::session::checkpoint::{CheckpointFailure, stored_agent_config};
use crate::session::defaults::DefaultsChoice;
#[cfg(test)]
use crate::session::options::OptionsCheckpoint;
use crate::session::options::{
    DISABLED_VALUE, ENABLED_VALUE, FAST_OPTION_ID, FreeValueDomain, MODEL_OPTION_ID,
    SessionOptionCategory, SessionOptionDefinition, SessionOptionError, SessionOptionOwner,
    SessionOptionValue, SessionOptions, SessionOptionsCandidate, SessionOptionsReservation,
    SessionOptionsSnapshot, SessionOptionsSubscription, THINKING_OPTION_ID, WORKFLOW_OPTION_ID,
    YOLO_OPTION_ID, thinking_values,
};
use crate::{AgentActorHandle, SessionMailbox};

static DIRECTORY: LazyLock<Mutex<HashMap<MakimaId, DirectoryEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static GENERATION: AtomicU64 = AtomicU64::new(1);
const STALE_SNAPSHOT: &str = "session option snapshot changed during validation";
const PARTICIPANT_CLOSED_MESSAGE: &str =
    "session option participant closed before the catalog decision";

#[derive(Default)]
struct CatalogState {
    definitions: BTreeMap<Arc<str>, Vec<SessionOptionDefinition>>,
    sessions: HashMap<MakimaId, CatalogSession>,
    revision: u64,
}

#[derive(Clone)]
struct CatalogSession {
    generation: u64,
    tx: Sender<Operation>,
}

#[derive(Clone, Default)]
pub struct SessionOptionCatalog {
    state: Arc<Mutex<CatalogState>>,
}

#[derive(Clone)]
struct DirectoryEntry {
    handle: SessionCoordinatorHandle,
    mailbox: SessionMailbox,
}

struct PublicationLifetime {
    token: CancelToken,
    trigger: Mutex<Option<CancelTrigger>>,
}

impl PublicationLifetime {
    fn new() -> Self {
        let (trigger, token) = CancelToken::new();
        Self {
            token,
            trigger: Mutex::new(Some(trigger)),
        }
    }

    fn cancel(&self) {
        drop(self.trigger.lock_unpoisoned().take());
    }
}

/// Resolves a spec and prepares its provider without changing host state or
/// awaiting the actor runner.
pub type ModelPreparer = Arc<
    dyn Fn(ModelId) -> BoxFuture<'static, Result<PreparedProvider, ConfigChangeError>>
        + Send
        + Sync,
>;
/// Applies the committed host snapshot synchronously. It must not fail, panic,
/// acquire the actor lock, or enqueue work on that actor.
pub type ConfigProjector = Arc<dyn Fn(&ConfigCommit) + Send + Sync>;
pub type ConfigMutation = Box<
    dyn FnOnce(
            Arc<EffectiveAgentConfig>,
            CheckpointClaim,
        ) -> Result<PreparedTransaction, ConfigChangeError>
        + Send,
>;

#[derive(Clone)]
struct ActorBinding {
    agent: AgentRef,
    prepare_model: ModelPreparer,
    project_config: ConfigProjector,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SessionCoordinatorError {
    #[error("session already live: {0}")]
    DuplicateSession(MakimaId),
    #[error("session not live: {0}")]
    StaleSession(MakimaId),
    #[error("session is busy: {0}")]
    SessionBusy(MakimaId),
    #[error(transparent)]
    Option(#[from] SessionOptionError),
    #[error(transparent)]
    Checkpoint(#[from] CheckpointError),
    #[error("session options were installed but could not be saved: {0}")]
    OptionsInstalled(CheckpointError),
    #[error("session actor is not bound: {0}")]
    ActorUnbound(MakimaId),
}

#[derive(Clone)]
pub struct CommittedConfigProjection {
    pub generation: u64,
    pub runtime_epoch: u64,
    pub config: Arc<EffectiveAgentConfig>,
}

impl std::fmt::Debug for CommittedConfigProjection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommittedConfigProjection")
            .field("generation", &self.generation)
            .field("runtime_epoch", &self.runtime_epoch)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionCheckpointKind {
    Config,
    Options,
    History,
}

#[derive(Debug, Clone)]
pub struct SessionCheckpoint {
    pub kind: SessionCheckpointKind,
    pub history_revision: Option<u64>,
    pub history: Option<HistorySnapshot<Message>>,
    pub options: SessionOptionsSnapshot,
    pub config: Option<CommittedConfigProjection>,
    pub journal: Option<SessionJournalSnapshot>,
}

#[derive(Clone)]
pub struct SessionCoordinatorHandle {
    session_id: MakimaId,
    generation: u64,
    tx: Sender<Operation>,
    read: SessionReadHandle,
    catalog: SessionOptionCatalog,
    publication_lifetime: Arc<PublicationLifetime>,
}

pub struct ContextReloadTicket {
    coordinator: SessionCoordinatorHandle,
    actor: AgentActorHandle,
    validate: Box<dyn Fn() -> Result<(), ConfigChangeError> + Send + Sync>,
    publication: CheckpointPublication,
    claim: CheckpointClaim,
    queued: Option<QueuedChange>,
    reserved: Option<(PreparedOperationTicket, SessionTransactionReservation)>,
    _caller: PublicationGuard,
    _actor_registrations: Vec<Arc<PublicationGuard>>,
    _registration: PublicationRegistration,
}

impl ContextReloadTicket {
    fn validate(&self) -> Result<(), ConfigChangeError> {
        if self.publication.is_cancelled() {
            return Err(ActorError::PolicyCancelled.into());
        }
        self.coordinator.ensure_live()?;
        (self.validate)()?;
        let binding = self.coordinator.actor_binding()?;
        binding.agent.validate_live()?;
        if !binding.agent.actor()?.same_actor(&self.actor) {
            return Err(ActorError::PolicyCancelled.into());
        }
        Ok(())
    }

    fn try_reserve(&mut self) -> Result<(), ConfigChangeError> {
        self.validate()?;
        let operation = self.actor.reserve_prepared_operation(None)?;
        let reservation = self
            .coordinator
            .reserve_transaction(self.publication.clone())?;
        operation.register_publication(&self.publication)?;
        self.reserved = Some((operation, reservation));
        Ok(())
    }

    pub async fn commit(self) -> Result<(), ConfigChangeError> {
        self.commit_context(ContextPolicy::Reload).await.map(|_| ())
    }

    async fn commit_context(
        mut self,
        policy: ContextPolicy,
    ) -> Result<Option<Arc<RootContext>>, ConfigChangeError> {
        self.validate()?;
        if let Some(place) = &self.queued {
            place.wait_turn().await;
            loop {
                match self.try_reserve() {
                    Err(error) if error.is_busy() => error.wait_released(&self.actor).await,
                    result => {
                        result?;
                        break;
                    }
                }
            }
            self.queued = None;
        }
        self.validate()?;
        let (operation, reservation) = self.reserved.take().ok_or(ActorError::PolicyCancelled)?;
        if matches!(policy, ContextPolicy::Admission) {
            operation.wait_predecessor().await?;
            self.validate()?;
            let access = self.coordinator.actor_binding()?.agent.state_access();
            if let Some(context) = root_context(&access)
                .map_err(|error| ConfigChangeError::Rejected(error.to_string().into()))?
            {
                return Ok(Some(context));
            }
        }
        operation.request_context(policy)?;
        operation.resolve(None)?;
        operation.wait_ready().await?;
        self.validate()?;
        let transaction =
            reservation.prepare(operation.ready_config()?, self.claim.clone(), false)?;
        operation.commit_durable(transaction).await?;
        Ok(None)
    }
}

pub struct SessionTransactionReservation {
    coordinator: SessionCoordinatorHandle,
    publication: CheckpointPublication,
    reservation: Option<SessionOptionsReservation>,
    registration: Option<PublicationRegistration>,
}

impl Drop for SessionTransactionReservation {
    fn drop(&mut self) {
        if self.reservation.is_some() {
            self.publication.cancel();
        }
    }
}

impl SessionTransactionReservation {
    /// Fails before taking the option reservation, so a failed prepare still
    /// cancels the publication when the reservation drops.
    pub fn prepare(
        mut self,
        config: Arc<EffectiveAgentConfig>,
        claim: CheckpointClaim,
        history_changed: bool,
    ) -> Result<PreparedTransaction, SessionCoordinatorError> {
        let coordinator = &self.coordinator;
        let binding = coordinator.actor_binding()?;
        let mut candidate = actor_options(&coordinator.read, &config)?;
        if let Some(binding) = coordinator.read.binding.lock_unpoisoned().as_ref() {
            let journal = binding.agent.manager().journal();
            let current = journal.snapshot();
            if let Some(saved) =
                current
                    .state
                    .iter()
                    .rev()
                    .find_map(|record| match &record.change {
                        StateChange::Config(config) if record.agent == Some(binding.agent.id()) => {
                            Some(config)
                        }
                        _ => None,
                    })
            {
                candidate.set_pending_fast(saved.options.pending_fast_model.as_ref());
            }
        }
        let candidate = Arc::new(Mutex::new(candidate));
        let options = SessionOptions::candidate_snapshot(&candidate.lock_unpoisoned());
        let publish_candidate = Arc::clone(&candidate);
        let publish_read = coordinator.read.clone();
        let session_id = coordinator.session_id;
        let runtime_epoch = coordinator.generation;
        let reservation = self
            .reservation
            .take()
            .expect("transaction owns option reservation");
        let registration = Arc::new(
            self.registration
                .take()
                .expect("transaction owns publication registration"),
        );
        let final_registration = Arc::clone(&registration);
        Ok(PreparedTransaction {
            state_edits: Vec::new(),
            publication: self.publication.clone(),
            options: Some(options.config_values()),
            history_changed,
            publish: Box::new(move |snapshot, publication| {
                let registration = registration;
                if !Arc::ptr_eq(&config, &snapshot.config) {
                    return Box::pin(async {
                        Err(
                            "transaction configuration does not match prepared actor operation"
                                .into(),
                        )
                    });
                }
                if snapshot.clear_pending_fast {
                    publish_candidate.lock_unpoisoned().clear_pending_fast();
                }
                let options =
                    SessionOptions::candidate_snapshot(&publish_candidate.lock_unpoisoned());
                let history = history_changed.then_some(snapshot.history);
                let (version, history_revision) =
                    publish_read.next_version(options.version, history.is_some());
                let install = snapshot.install.clone();
                let claim = Arc::clone(&claim);
                let claim: CheckpointClaim = Arc::new(move |publication| {
                    claim(publication)?;
                    if let Some(install) = &install {
                        install().map_err(Arc::from)?;
                    }
                    Ok(())
                });
                let checkpoint = publish_read.checkpoint_writer().checkpoint_guarded(
                    CheckpointRequest {
                        session_id,
                        version,
                        snapshot: Arc::new(SessionCheckpoint {
                            kind: SessionCheckpointKind::Config,
                            journal: snapshot.journal,
                            history_revision,
                            history,
                            options,
                            config: Some(CommittedConfigProjection {
                                generation: snapshot.commit.generation,
                                runtime_epoch,
                                config: snapshot.commit.config,
                            }),
                        }),
                    },
                    publication,
                    claim,
                );
                Box::pin(async move {
                    let _registration = registration;
                    verify_ack(session_id, version, checkpoint)
                        .await
                        .map_err(|error| error.to_string())
                })
            }),
            finalize: Box::new(move |commit| {
                let _registration = final_registration;
                (binding.project_config)(commit);
                reservation.commit(candidate.lock_unpoisoned().clone());
            }),
        })
    }

    pub fn into_config_mutation(self) -> ConfigMutation {
        Box::new(move |config, claim| Ok(self.prepare(config, claim, false)?))
    }
}

pub struct PreparedSessionCoordinator {
    handle: SessionCoordinatorHandle,
    catalog_revision: u64,
    mailbox: SessionMailbox,
    rx: Receiver<Operation>,
}

#[derive(Clone)]
pub struct SessionReadHandle {
    session_id: MakimaId,
    options: Arc<SessionOptions>,
    state: Arc<Mutex<CoordinatorState>>,
    binding: Arc<Mutex<Option<ActorBinding>>>,
    permissions: Arc<Mutex<Option<Arc<PermissionManager>>>>,
    checkpoint: Arc<Mutex<Arc<dyn CheckpointWriter<SessionCheckpoint>>>>,
    model_policy: Arc<ModelPolicy>,
    defaults: Arc<OnceLock<Arc<DefaultsStore>>>,
}

struct CoordinatorState {
    checkpoint_revision: u64,
    history_revision: u64,
}

pub struct SessionCoordinatorParams {
    pub session_id: MakimaId,
    pub catalog: SessionOptionCatalog,
    pub definitions: Vec<SessionOptionDefinition>,
    pub persisted_options: StoredOptions,
    pub model_policy: Arc<ModelPolicy>,
    pub checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>>,
    pub mailbox: SessionMailbox,
}

struct OptionsAdmission {
    actor: Option<AgentActorHandle>,
    validate: Arc<dyn Fn() -> Result<(), ConfigChangeError> + Send + Sync>,
    publication: CheckpointPublication,
    claim: CheckpointClaim,
}

struct OptionsPublication {
    journal: Option<JournalPrepared>,
    _permit: Option<JournalPublication>,
    permissions: Option<(Arc<PermissionManager>, PermissionSnapshot)>,
    _operation: ConfigPublicationGuard,
}

struct PreparedPluginOptions {
    session_id: MakimaId,
    generation: u64,
    publication_lifetime: Arc<PublicationLifetime>,
    previous: SessionOptionsSnapshot,
    candidate: SessionOptionsCandidate,
    reservation: Arc<SessionOptionsReservation>,
    read: SessionReadHandle,
    operation: Arc<Mutex<Option<ConfigPublicationGuard>>>,
}

struct CatalogPublication {
    participants: Vec<usize>,
    prepared: JournalPrepared,
}

enum PluginOptionDecision {
    Commit(flume::Sender<Result<(), SessionCoordinatorError>>),
    Complete(flume::Sender<Result<(), SessionCoordinatorError>>),
    Abort(flume::Sender<Result<(), SessionCoordinatorError>>),
}

enum Operation {
    SetOption {
        actor: Option<AgentActorHandle>,
        id: Arc<str>,
        value: Arc<str>,
        reservation: SessionOptionsReservation,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
        reply: flume::Sender<Result<SessionOptionsSnapshot, SessionCoordinatorError>>,
    },
    ToggleYolo {
        actor: AgentActorHandle,
        validate: Arc<dyn Fn() -> Result<(), ConfigChangeError> + Send + Sync>,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
        reservation: SessionOptionsReservation,
        reply: flume::Sender<Result<(bool, SessionOptionsSnapshot), ConfigChangeError>>,
    },
    UpdateModelValues {
        specs: Vec<Arc<str>>,
        reservation: SessionOptionsReservation,
        reply: flume::Sender<Result<SessionOptionsSnapshot, SessionCoordinatorError>>,
    },
    PreparePluginOptions {
        plugin: Arc<str>,
        definitions: Vec<SessionOptionDefinition>,
        reservation: Arc<SessionOptionsReservation>,
        prepared: flume::Sender<Result<PreparedPluginOptions, SessionCoordinatorError>>,
        decision: flume::Receiver<PluginOptionDecision>,
    },
    Close {
        reply: flume::Sender<()>,
    },
    #[cfg(test)]
    Barrier(flume::Sender<()>),
}

pub fn publication_claim() -> CheckpointClaim {
    Arc::new(|publication| {
        if publication.try_publish() {
            Ok(())
        } else {
            Err(Arc::from(CheckpointFailure::Cancelled))
        }
    })
}

fn actor_options(
    read: &SessionReadHandle,
    config: &EffectiveAgentConfig,
) -> Result<SessionOptionsCandidate, SessionCoordinatorError> {
    let boolean = |value| if value { ENABLED_VALUE } else { DISABLED_VALUE };
    Ok(read
        .options
        .prepare_actor_config(
            &config.model.id,
            boolean(config.fast),
            config.model.thinking_levels.as_ref(),
            config.thinking,
            boolean(config.workflow),
        )?
        .unwrap_or_else(|| read.options.unchanged_candidate()))
}

impl SessionOptionCatalog {
    /// Every plugin's definitions, in plugin order.
    pub fn definitions(&self) -> Vec<SessionOptionDefinition> {
        self.state
            .lock_unpoisoned()
            .definitions
            .values()
            .flatten()
            .cloned()
            .collect()
    }

    pub fn plugin_definitions(&self, plugin: &str) -> Vec<SessionOptionDefinition> {
        self.state
            .lock_unpoisoned()
            .definitions
            .get(plugin)
            .cloned()
            .unwrap_or_default()
    }

    fn unregister(&self, session_id: MakimaId, generation: u64) {
        let mut state = self.state.lock_unpoisoned();
        if state
            .sessions
            .get(&session_id)
            .is_some_and(|session| session.generation == generation)
        {
            state.sessions.remove(&session_id);
        }
    }

    pub async fn replace_plugin_options(
        &self,
        plugin: impl Into<Arc<str>>,
        definitions: Vec<SessionOptionDefinition>,
    ) -> Result<Vec<(MakimaId, SessionOptionsSnapshot)>, SessionCoordinatorError> {
        self.replace_plugin_options_with_validator(plugin, definitions, |_, _, _| async { Ok(()) })
            .await
    }

    pub async fn replace_plugin_options_with_validator<F, Fut>(
        &self,
        plugin: impl Into<Arc<str>>,
        definitions: Vec<SessionOptionDefinition>,
        validator: F,
    ) -> Result<Vec<(MakimaId, SessionOptionsSnapshot)>, SessionCoordinatorError>
    where
        F: Fn(MakimaId, Arc<str>, Arc<str>) -> Fut,
        Fut: Future<Output = Result<(), SessionCoordinatorError>>,
    {
        let plugin = plugin.into();
        let (_invocation, invocation) = CancelToken::new();
        let publication = CheckpointPublication::default();
        let registration = invocation.register_publication(&publication);
        let mut prepared: Vec<PluginOptionParticipant> = Vec::new();
        let revision = loop {
            let mut sessions = self
                .state
                .lock_unpoisoned()
                .sessions
                .iter()
                .map(|(session_id, session)| (*session_id, session.generation, session.tx.clone()))
                .collect::<Vec<_>>();
            sessions
                .sort_by_key(|(session_id, generation, _)| (session_id.to_string(), *generation));
            let current = sessions
                .iter()
                .map(|(session_id, generation, _)| (*session_id, *generation))
                .collect::<HashMap<_, _>>();
            let (stale, retained): (Vec<_>, Vec<_>) =
                prepared.into_iter().partition(|(staged, _)| {
                    current.get(&staged.session_id) != Some(&staged.generation)
                });
            prepared = retained;
            abort_plugin_options(
                stale
                    .into_iter()
                    .filter(|(_, decision)| !decision.is_disconnected())
                    .collect(),
            )
            .await?;
            for (session_id, generation, tx) in sessions {
                if prepared.iter().any(|(staged, _)| {
                    staged.session_id == session_id && staged.generation == generation
                }) {
                    continue;
                }
                let reservation =
                    SessionCoordinatorHandle::resolve(session_id).and_then(|handle| {
                        if handle.generation != generation {
                            return Err(SessionCoordinatorError::StaleSession(session_id));
                        }
                        handle.reserve_options()
                    });
                let reservation = match reservation {
                    Ok(reservation) => Arc::new(reservation),
                    Err(error) => {
                        abort_plugin_options(prepared).await?;
                        return Err(error);
                    }
                };
                let (prepared_tx, prepared_rx) = flume::bounded(1);
                let (decision_tx, decision_rx) = flume::bounded(1);
                if tx
                    .try_send(Operation::PreparePluginOptions {
                        plugin: Arc::clone(&plugin),
                        definitions: definitions.clone(),
                        reservation,
                        prepared: prepared_tx,
                        decision: decision_rx,
                    })
                    .is_err()
                {
                    abort_plugin_options(prepared).await?;
                    return Err(SessionCoordinatorError::StaleSession(session_id));
                }
                let staged = match prepared_rx.recv_async().await {
                    Ok(Ok(staged)) => staged,
                    Ok(Err(error)) => {
                        abort_plugin_options(prepared).await?;
                        return Err(error);
                    }
                    Err(_) => {
                        abort_plugin_options(prepared).await?;
                        return Err(SessionCoordinatorError::StaleSession(session_id));
                    }
                };
                if let Err(error) = validate_plugin_options(&plugin, &staged, &validator).await {
                    prepared.push((staged, decision_tx));
                    if let Err(abort_error) = abort_plugin_options(prepared).await {
                        tracing::warn!(%abort_error, "failed to abort session option validation");
                    }
                    return Err(error);
                }
                prepared.push((staged, decision_tx));
            }
            prepared.sort_by_key(|(staged, _)| (staged.session_id.to_string(), staged.generation));
            let commit = {
                let directory = DIRECTORY.lock_unpoisoned();
                let state = self.state.lock_unpoisoned();
                let participants = prepared
                    .iter()
                    .map(|(staged, _)| (staged.session_id, staged.generation))
                    .collect::<HashMap<_, _>>();
                let current = state
                    .sessions
                    .iter()
                    .map(|(session_id, session)| (*session_id, session.generation))
                    .collect::<HashMap<_, _>>();
                if prepared.iter().any(|(staged, _)| {
                    staged.publication_lifetime.token.is_cancelled()
                        && directory
                            .get(&staged.session_id)
                            .is_none_or(|entry| entry.handle.generation == staged.generation)
                }) {
                    Some(Err(SessionOptionError::StaleHandle(Arc::from(
                        PARTICIPANT_CLOSED_MESSAGE,
                    ))))
                } else if participants != current {
                    None
                } else if prepared
                    .iter()
                    .any(|(_, decision)| decision.is_disconnected())
                {
                    Some(Err(SessionOptionError::StaleHandle(Arc::from(
                        PARTICIPANT_CLOSED_MESSAGE,
                    ))))
                } else {
                    Some(Ok(state.revision))
                }
            };
            match commit {
                None => continue,
                Some(Ok(committed)) => break committed,
                Some(Err(error)) => {
                    abort_plugin_options(prepared).await?;
                    return Err(error.into());
                }
            }
        };
        let catalog = self.clone();
        let (finished, response) = flume::bounded(1);
        smol::spawn(async move {
            let _registration = registration;
            let result = finish_plugin_options(
                catalog,
                plugin,
                definitions,
                prepared,
                revision,
                invocation,
                publication,
            )
            .await;
            let _ = finished.send(result);
        })
        .detach();
        response.recv_async().await.unwrap_or_else(|_| {
            Err(
                SessionOptionError::CallbackFailed(Arc::from("catalog decision task stopped"))
                    .into(),
            )
        })
    }
}

impl SessionCoordinatorHandle {
    pub fn register(params: SessionCoordinatorParams) -> Result<Self, SessionCoordinatorError> {
        PreparedSessionCoordinator::new(params)?.activate()
    }

    pub fn resolve(session_id: MakimaId) -> Result<Self, SessionCoordinatorError> {
        DIRECTORY
            .lock_unpoisoned()
            .get(&session_id)
            .map(|entry| entry.handle.clone())
            .ok_or(SessionCoordinatorError::StaleSession(session_id))
    }

    #[cfg(test)]
    pub fn rebind_checkpoint_writer(
        &self,
        checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>>,
    ) -> Result<(), SessionCoordinatorError> {
        self.ensure_live()?;
        *self.read.checkpoint.lock_unpoisoned() = checkpoint;
        Ok(())
    }

    pub fn read(&self) -> SessionReadHandle {
        self.read.clone()
    }
    pub fn session_id(&self) -> MakimaId {
        self.session_id
    }
    pub fn runtime_epoch(&self) -> u64 {
        self.generation
    }

    pub fn register_publication(
        &self,
        publication: &CheckpointPublication,
    ) -> Result<PublicationRegistration, SessionCoordinatorError> {
        let directory = DIRECTORY.lock_unpoisoned();
        let entry = directory
            .get(&self.session_id)
            .filter(|entry| entry.handle.generation == self.generation)
            .ok_or(SessionCoordinatorError::StaleSession(self.session_id))?;
        Ok(entry
            .handle
            .publication_lifetime
            .token
            .register_publication(publication))
    }

    pub fn mailbox(&self) -> Result<SessionMailbox, SessionCoordinatorError> {
        DIRECTORY
            .lock_unpoisoned()
            .get(&self.session_id)
            .filter(|entry| entry.handle.generation == self.generation)
            .map(|entry| entry.mailbox.clone())
            .ok_or(SessionCoordinatorError::StaleSession(self.session_id))
    }

    pub fn bind_permissions(
        &self,
        permissions: Arc<PermissionManager>,
    ) -> Result<(), SessionCoordinatorError> {
        self.ensure_bindable()?;
        self.set_permissions(permissions)
    }

    fn set_permissions(
        &self,
        permissions: Arc<PermissionManager>,
    ) -> Result<(), SessionCoordinatorError> {
        let mut bound = self.read.permissions.lock_unpoisoned();
        if let Some(current) = &*bound {
            if !Arc::ptr_eq(current, &permissions) {
                return Err(SessionCoordinatorError::SessionBusy(self.session_id));
            }
        } else {
            *bound = Some(permissions);
        }
        Ok(())
    }

    pub fn permissions(&self) -> Result<Arc<PermissionManager>, SessionCoordinatorError> {
        self.ensure_live()?;
        self.read
            .permissions
            .lock_unpoisoned()
            .clone()
            .ok_or_else(|| {
                SessionCoordinatorError::Checkpoint(CheckpointError::Save {
                    session_id: self.session_id,
                    message: Arc::from("session permissions are not bound"),
                })
            })
    }

    pub fn bind_actor(
        &self,
        agent: AgentRef,
        prepare_model: ModelPreparer,
        project_config: ConfigProjector,
    ) -> Result<(), ConfigChangeError> {
        self.ensure_bindable()?;
        self.set_actor(agent, prepare_model, project_config)
    }

    fn set_actor(
        &self,
        agent: AgentRef,
        prepare_model: ModelPreparer,
        project_config: ConfigProjector,
    ) -> Result<(), ConfigChangeError> {
        agent.validate_live()?;
        self.bind_actor_config(
            agent.clone(),
            agent
                .actor()?
                .config_snapshot()
                .ok_or_else(|| {
                    ActorError::InvalidConfig("actor configuration is not initialized".into())
                })?
                .config,
            prepare_model,
            project_config,
        )
    }

    fn bind_actor_config(
        &self,
        agent: AgentRef,
        config: Arc<EffectiveAgentConfig>,
        prepare_model: ModelPreparer,
        project_config: ConfigProjector,
    ) -> Result<(), ConfigChangeError> {
        let reservation = self.reserve_options()?;
        let candidate = actor_options(&self.read, &config)?;
        let mut binding = self.read.binding.lock_unpoisoned();
        if binding.is_some() {
            return Err(SessionCoordinatorError::SessionBusy(self.session_id).into());
        }
        *binding = Some(ActorBinding {
            agent,
            prepare_model,
            project_config,
        });
        drop(binding);
        reservation.commit(candidate);
        Ok(())
    }

    fn actor_binding(&self) -> Result<ActorBinding, SessionCoordinatorError> {
        self.ensure_live()?;
        self.read
            .binding
            .lock_unpoisoned()
            .clone()
            .ok_or(SessionCoordinatorError::ActorUnbound(self.session_id))
    }

    fn reserve_options(&self) -> Result<SessionOptionsReservation, SessionCoordinatorError> {
        self.read.options.try_reserve(None).map_err(|error| {
            if matches!(error, SessionOptionError::Busy) {
                SessionCoordinatorError::SessionBusy(self.session_id)
            } else {
                error.into()
            }
        })
    }

    /// One try at the option lease for a change that waits its turn. A closed
    /// session is an error here even while its lease is held, since Busy sends
    /// the change back to waiting for a release it can no longer see.
    fn try_lease(&self) -> Result<SessionOptionsReservation, ConfigChangeError> {
        self.ensure_live()?;
        Ok(self.reserve_options()?)
    }

    pub fn reserve_transaction(
        &self,
        publication: CheckpointPublication,
    ) -> Result<SessionTransactionReservation, SessionCoordinatorError> {
        self.actor_binding()?;
        let reservation = self.reserve_options()?;
        let registration = self.register_publication(&publication)?;
        Ok(SessionTransactionReservation {
            coordinator: self.clone(),
            publication,
            reservation: Some(reservation),
            registration: Some(registration),
        })
    }

    pub async fn persist_history(
        &self,
        history: HistorySnapshot<Message>,
    ) -> Result<(), SessionCoordinatorError> {
        self.ensure_live()?;
        let binding = self.read.binding.lock_unpoisoned().clone();
        let actor = binding
            .as_ref()
            .and_then(|binding| binding.agent.actor().ok());
        if let Some(actor) = actor
            && let Some(journal) = &actor.inner.journal
            && let Some(binding) = binding
        {
            journal
                .commit_with(|snapshot| {
                    if snapshot.managed_histories.contains(&binding.agent.id())
                        && snapshot
                            .histories
                            .get(&binding.agent.id())
                            .is_some_and(|current| {
                                current.epoch == history.epoch
                                    && Arc::ptr_eq(&current.messages, &history.messages)
                                    && current.compacted == history.compacted
                                    && current.conversation == history.conversation
                            })
                    {
                        return JournalCommit::default();
                    }
                    JournalCommit {
                        histories: [(binding.agent.id(), history.clone())].into(),
                        managed_histories: [binding.agent.id()].into(),
                        ..Default::default()
                    }
                })
                .map_err(|error| CheckpointError::Save {
                    session_id: self.session_id,
                    message: error.to_string().into(),
                })?;
        }
        let options = self.read.options();
        let (version, revision) = self.read.next_version(options.version, true);
        let revision = revision.expect("history checkpoint reserves a revision");
        let checkpoint = self.read.checkpoint_writer().checkpoint(CheckpointRequest {
            session_id: self.session_id,
            version,
            snapshot: Arc::new(SessionCheckpoint {
                kind: SessionCheckpointKind::History,
                journal: None,
                history_revision: Some(revision),
                history: Some(history),
                options,
                config: None,
            }),
        });
        Ok(verify_ack(self.session_id, version, checkpoint).await?)
    }

    fn reserve_actor_change(
        &self,
        publication: CheckpointPublication,
    ) -> Result<(ActorBinding, ConfigChangeTicket<'_>), ConfigChangeError> {
        let binding = self.actor_binding()?;
        let ticket =
            ConfigChangeTicket::reserve(&binding.agent, publication, move |publication| {
                Ok(self
                    .reserve_transaction(publication)?
                    .into_config_mutation())
            })?;
        Ok((binding, ticket))
    }

    /// The option lease, in the bound actor's config FIFO while that actor
    /// lives.
    async fn reserve_options_in_turn(
        &self,
    ) -> Result<SessionOptionsReservation, ConfigChangeError> {
        let binding = self
            .read
            .binding
            .lock_unpoisoned()
            .clone()
            .filter(|binding| binding.agent.actor().is_ok());
        match binding {
            Some(binding) => reserve_in_turn(&binding.agent, || self.try_lease()).await,
            None => self.try_lease(),
        }
    }

    async fn send_set_option(
        &self,
        id: Arc<str>,
        value: Arc<str>,
        reservation: SessionOptionsReservation,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> Result<SessionOptionsSnapshot, ConfigChangeError> {
        let _caller = PublicationGuard::new(publication.clone());
        let actor = self
            .read
            .binding
            .lock_unpoisoned()
            .as_ref()
            .map(|binding| binding.agent.actor())
            .transpose()?;
        let (reply, response) = flume::bounded(1);
        self.tx
            .try_send(Operation::SetOption {
                actor,
                id,
                value,
                reservation,
                publication,
                claim,
                reply,
            })
            .map_err(|_| SessionCoordinatorError::StaleSession(self.session_id))?;
        Ok(response
            .recv_async()
            .await
            .unwrap_or(Err(SessionCoordinatorError::StaleSession(self.session_id)))?)
    }

    async fn commit_patch(
        &self,
        model: Option<ModelId>,
        patch: ConfigPatch,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> Result<SessionOptionsSnapshot, ConfigChangeError> {
        let (binding, ticket) = self.reserve_actor_change(publication)?;
        let policy = &self.read.model_policy;
        let (chose_model, chose_thinking) = (model.is_some(), patch.thinking.is_some());
        let mut choice = None;
        let commit = ticket
            .commit(async |_, _| {
                choice = self.order_default_choice();
                let patch =
                    prepare_patch(patch, model.as_ref(), policy, &binding.prepare_model).await?;
                Ok((claim, ConfigChange::Patch(patch)))
            })
            .await?;
        if let Some(choice) = choice {
            choice.save(&commit.config, chose_model, chose_thinking);
        }
        Ok(self.read.options())
    }

    pub async fn set_option(
        &self,
        id: impl Into<Arc<str>>,
        value: impl Into<Arc<str>>,
    ) -> Result<SessionOptionsSnapshot, ConfigChangeError> {
        self.set_option_if_version(id, value, None).await
    }

    /// {version} fences the snapshot the caller validated against at
    /// dispatch. A set that then waits behind other changes applies to the
    /// state it lands on, checked against the definitions there.
    pub async fn set_option_if_version(
        &self,
        id: impl Into<Arc<str>>,
        value: impl Into<Arc<str>>,
        version: Option<u64>,
    ) -> Result<SessionOptionsSnapshot, ConfigChangeError> {
        self.set_option_if_version_with_claim(
            id,
            value,
            version,
            CheckpointPublication::default(),
            publication_claim(),
        )
        .await
    }

    pub async fn set_option_if_version_with_claim(
        &self,
        id: impl Into<Arc<str>>,
        value: impl Into<Arc<str>>,
        version: Option<u64>,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> Result<SessionOptionsSnapshot, ConfigChangeError> {
        let _caller = PublicationGuard::new(publication.clone());
        self.ensure_live()?;
        let _registrations = self
            .read
            .binding
            .lock_unpoisoned()
            .as_ref()
            .map(|binding| {
                binding
                    .agent
                    .actor()?
                    .register_publication(&publication)
                    .map_err(ConfigChangeError::from)
            })
            .transpose()?;
        if version.is_some_and(|version| version != self.read.options().version) {
            return Err(SessionOptionError::StaleHandle(Arc::from(STALE_SNAPSHOT)).into());
        }
        let id = id.into();
        let value = value.into();
        let enabled = value.as_ref() == ENABLED_VALUE;
        let (model, patch) = match id.as_ref() {
            MODEL_OPTION_ID => (
                Some(
                    ModelId::parse(&value)
                        .map_err(|_| SessionOptionError::InvalidValue { id, value })?,
                ),
                ConfigPatch::default(),
            ),
            THINKING_OPTION_ID | FAST_OPTION_ID | WORKFLOW_OPTION_ID => {
                self.read.options.prepare_set(&id, &value)?;
                let patch = match id.as_ref() {
                    THINKING_OPTION_ID => ConfigPatch {
                        thinking: Some(
                            value
                                .parse()
                                .map_err(|_| SessionOptionError::InvalidValue { id, value })?,
                        ),
                        ..Default::default()
                    },
                    FAST_OPTION_ID => ConfigPatch {
                        fast: Some(enabled),
                        ..Default::default()
                    },
                    _ => ConfigPatch {
                        workflow: Some(enabled),
                        ..Default::default()
                    },
                };
                (None, patch)
            }
            _ => {
                let reservation = self.reserve_options_in_turn().await?;
                return self
                    .send_set_option(id, value, reservation, publication, claim)
                    .await;
            }
        };
        self.commit_patch(model, patch, publication, claim).await
    }

    /// Flips {id} on the state the toggle lands on, so a toggle queued behind
    /// other changes flips their result, and two quick toggles cancel out.
    /// Returns whether it is now enabled.
    pub async fn toggle_boolean_option(
        &self,
        id: impl Into<Arc<str>>,
    ) -> Result<(bool, SessionOptionsSnapshot), ConfigChangeError> {
        let id = id.into();
        let change = match id.as_ref() {
            FAST_OPTION_ID => ConfigChange::ToggleFast,
            WORKFLOW_OPTION_ID => ConfigChange::ToggleWorkflow,
            YOLO_OPTION_ID => {
                self.ensure_live()?;
                let reservation = self.reserve_options_in_turn().await?;
                let enabled = self
                    .read
                    .options()
                    .options
                    .iter()
                    .find(|option| option.definition.id == id)
                    .is_some_and(|option| option.current_value.as_ref() == DISABLED_VALUE);
                let value = if enabled {
                    ENABLED_VALUE
                } else {
                    DISABLED_VALUE
                };
                let snapshot = self
                    .send_set_option(
                        id,
                        value.into(),
                        reservation,
                        CheckpointPublication::default(),
                        publication_claim(),
                    )
                    .await?;
                return Ok((enabled, snapshot));
            }
            _ => {
                return Err(SessionOptionError::InvalidValue {
                    id,
                    value: Arc::from("toggle"),
                }
                .into());
            }
        };
        self.ensure_live()?;
        let (_, ticket) = self.reserve_actor_change(CheckpointPublication::default())?;
        let config = ticket.commit_change(change).await?.config;
        let enabled = match id.as_ref() {
            FAST_OPTION_ID => config.settings.fast,
            _ => config.settings.workflow,
        };
        Ok((enabled, self.read.options()))
    }

    pub async fn toggle_yolo_for_actor_with_claim(
        &self,
        actor: AgentActorHandle,
        validate: impl Fn() -> Result<(), ConfigChangeError> + Send + Sync + 'static,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> Result<(bool, SessionOptionsSnapshot), ConfigChangeError> {
        let _caller = PublicationGuard::new(publication.clone());
        let validate: Arc<dyn Fn() -> Result<(), ConfigChangeError> + Send + Sync> =
            Arc::new(validate);
        let reservation = reserve_in_turn_for_actor(actor.clone(), || {
            validate()?;
            self.try_lease()
        })
        .await?;
        validate()?;
        let (reply, response) = flume::bounded(1);
        self.tx
            .try_send(Operation::ToggleYolo {
                actor,
                validate,
                publication,
                claim,
                reservation,
                reply,
            })
            .map_err(|_| SessionCoordinatorError::StaleSession(self.session_id))?;
        response
            .recv_async()
            .await
            .unwrap_or_else(|_| Err(SessionCoordinatorError::StaleSession(self.session_id).into()))
    }

    pub async fn set_model(
        &self,
        selection: ModelSelectionPatch,
    ) -> Result<SessionOptionsSnapshot, ConfigChangeError> {
        self.set_model_with_claim(
            selection,
            CheckpointPublication::default(),
            publication_claim(),
        )
        .await
    }

    pub async fn set_model_with_claim(
        &self,
        selection: ModelSelectionPatch,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> Result<SessionOptionsSnapshot, ConfigChangeError> {
        self.commit_patch(
            selection.model_id(),
            ConfigPatch::from_model_selection(&selection),
            publication,
            claim,
        )
        .await
    }

    pub fn reserve_context_reload_for_actor(
        &self,
        target_actor: AgentActorHandle,
        validate: impl Fn() -> Result<(), ConfigChangeError> + Send + Sync + 'static,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> Result<ContextReloadTicket, ConfigChangeError> {
        let caller = PublicationGuard::new(publication.clone());
        self.ensure_live()?;
        validate()?;
        let binding = self.actor_binding()?;
        let manager = binding.agent.manager();
        let target = manager.lookup(target_actor.agent_id())?;
        target.validate_live()?;
        if !target.actor()?.same_actor(&target_actor) || manager.root_id()? != binding.agent.id() {
            return Err(ActorError::PolicyCancelled.into());
        }
        let actor = binding.agent.actor()?;
        let access = target.state_access();
        let mut actor_registrations = actor.register_publication(&publication)?;
        if !actor.same_actor(&target_actor) {
            actor_registrations.extend(target_actor.register_publication(&publication)?);
        }
        let registration = self.register_publication(&publication)?;
        let mut ticket = ContextReloadTicket {
            coordinator: self.clone(),
            actor: actor.clone(),
            validate: Box::new(move || {
                validate()?;
                crate::context::root_context(&access)
                    .map_err(|error| ConfigChangeError::Rejected(error.to_string().into()))?;
                Ok(())
            }),
            publication,
            claim,
            queued: None,
            reserved: None,
            _caller: caller,
            _actor_registrations: actor_registrations,
            _registration: registration,
        };
        if waiting(&actor).is_empty() {
            match ticket.try_reserve() {
                Err(error) if error.is_busy() => {}
                result => return result.map(|()| ticket),
            }
        }
        ticket.queued = Some(QueuedChange::enqueue(actor));
        Ok(ticket)
    }

    pub async fn ensure_root_context_for_actor(
        &self,
        expected: &AgentActorHandle,
    ) -> Result<Arc<RootContext>, ConfigChangeError> {
        self.ensure_live()?;
        let binding = self.actor_binding()?;
        binding.agent.validate_live()?;
        if !binding.agent.actor()?.same_actor(expected)
            || binding.agent.manager().root_id()? != binding.agent.id()
        {
            return Err(ActorError::PolicyCancelled.into());
        }
        let access = binding.agent.state_access();
        if let Some(context) = root_context(&access)
            .map_err(|error| ConfigChangeError::Rejected(error.to_string().into()))?
        {
            return Ok(context);
        }
        let existing = self
            .reserve_context_reload_for_actor(
                expected.clone(),
                || Ok(()),
                CheckpointPublication::default(),
                publication_claim(),
            )?
            .commit_context(ContextPolicy::Admission)
            .await?;
        if let Some(context) = existing {
            return Ok(context);
        }
        root_context(&access)
            .map_err(|error| ConfigChangeError::Rejected(error.to_string().into()))?
            .ok_or_else(|| {
                ActorError::InvalidConfig("recorded root context is unavailable".into()).into()
            })
    }

    pub async fn reload_context(&self) -> Result<(), ConfigChangeError> {
        let binding = self.actor_binding()?;
        self.reserve_context_reload_for_actor(
            binding.agent.actor()?,
            || Ok(()),
            CheckpointPublication::default(),
            publication_claim(),
        )?
        .commit()
        .await
    }

    pub async fn change_directory(&self, path: PathBuf) -> Result<PathBuf, ConfigChangeError> {
        let (_, ticket) = self.reserve_actor_change(CheckpointPublication::default())?;
        let commit = ticket
            .commit(async |_, predecessor| {
                let canonical = canonical_directory(predecessor.context.cwd(), path).await?;
                Ok((
                    publication_claim(),
                    ConfigChange::WorkingDirectory(canonical),
                ))
            })
            .await?;
        Ok(commit.config.context.cwd().to_path_buf())
    }

    /// Waits its turn like any other option change, so a batch that lands
    /// while a change holds the lease is applied after it, not dropped.
    /// {models} is read once the turn comes, so of two updates the later one
    /// never commits an older list.
    pub async fn update_model_values(
        &self,
        models: impl FnOnce() -> Vec<ModelId>,
    ) -> Result<SessionOptionsSnapshot, ConfigChangeError> {
        self.ensure_live()?;
        let reservation = self.reserve_options_in_turn().await?;
        let specs = models()
            .iter()
            .map(|model| Arc::from(model.to_string()))
            .collect();
        let (reply, response) = flume::bounded(1);
        self.tx
            .try_send(Operation::UpdateModelValues {
                specs,
                reservation,
                reply,
            })
            .map_err(|_| SessionCoordinatorError::StaleSession(self.session_id))?;
        Ok(response
            .recv_async()
            .await
            .unwrap_or(Err(SessionCoordinatorError::StaleSession(self.session_id)))?)
    }

    fn request_close(&self) -> Result<flume::Receiver<()>, SessionCoordinatorError> {
        let directory = DIRECTORY.lock_unpoisoned();
        let entry = directory
            .get(&self.session_id)
            .filter(|entry| entry.handle.generation == self.generation)
            .ok_or(SessionCoordinatorError::StaleSession(self.session_id))?;
        entry.handle.publication_lifetime.cancel();
        let (reply, response) = flume::bounded(1);
        entry
            .handle
            .tx
            .try_send(Operation::Close { reply })
            .map_err(|_| SessionCoordinatorError::StaleSession(self.session_id))?;
        Ok(response)
    }

    pub async fn close(&self) -> Result<(), SessionCoordinatorError> {
        self.request_close()?
            .recv_async()
            .await
            .map_err(|_| SessionCoordinatorError::StaleSession(self.session_id))
    }

    /// False once the session closed, retired or was replaced.
    pub(crate) fn is_published(&self) -> bool {
        !self.publication_lifetime.token.is_cancelled()
    }

    /// Lets explicit choices on this session's root save the defaults for
    /// new sessions in {storage}. Publishing sets it once; print never does.
    pub fn save_defaults_in(&self, storage: &StateDir) {
        let _ = self.read.defaults.set(DefaultsStore::shared(storage));
    }

    /// Orders a choice the user is making on the root's model or thinking.
    /// Take it where the change commits, in the actor's config FIFO, and
    /// save it once the commit succeeded. `None` when this session saves no
    /// defaults or is no longer published.
    pub fn order_default_choice(&self) -> Option<DefaultsChoice> {
        let store = self.read.defaults.get()?;
        self.is_published()
            .then(|| DefaultsChoice::new(Arc::clone(store), self.clone()))
    }

    pub fn retire(&self) {
        if self.ensure_live().is_err() {
            return;
        }
        unregister(self.session_id, self.generation);
        self.catalog.unregister(self.session_id, self.generation);
        let (reply, _) = flume::bounded(1);
        let _ = self.tx.try_send(Operation::Close { reply });
    }

    fn ensure_bindable(&self) -> Result<(), SessionCoordinatorError> {
        if DIRECTORY
            .lock_unpoisoned()
            .get(&self.session_id)
            .is_some_and(|entry| entry.handle.generation == self.generation)
        {
            Ok(())
        } else {
            Err(SessionCoordinatorError::StaleSession(self.session_id))
        }
    }

    fn ensure_live(&self) -> Result<(), SessionCoordinatorError> {
        if DIRECTORY
            .lock_unpoisoned()
            .get(&self.session_id)
            .is_some_and(|entry| entry.handle.generation == self.generation)
        {
            Ok(())
        } else {
            Err(SessionCoordinatorError::StaleSession(self.session_id))
        }
    }
}

impl PreparedSessionCoordinator {
    pub fn new(params: SessionCoordinatorParams) -> Result<Self, SessionCoordinatorError> {
        let SessionCoordinatorParams {
            session_id,
            catalog,
            mut definitions,
            persisted_options,
            model_policy,
            checkpoint,
            mailbox,
        } = params;
        let catalog_revision = {
            let state = catalog.state.lock_unpoisoned();
            definitions.extend(
                state
                    .definitions
                    .values()
                    .flat_map(|definitions| definitions.iter().cloned()),
            );
            state.revision
        };
        let options = SessionOptions::new(definitions, &persisted_options)?;
        let read = SessionReadHandle {
            session_id,
            options,
            binding: Arc::new(Mutex::new(None)),
            permissions: Arc::new(Mutex::new(None)),
            checkpoint: Arc::new(Mutex::new(checkpoint)),
            model_policy,
            defaults: Arc::default(),
            state: Arc::new(Mutex::new(CoordinatorState {
                checkpoint_revision: 0,
                history_revision: 0,
            })),
        };
        let (tx, rx) = channel::unbounded();
        Ok(Self {
            handle: SessionCoordinatorHandle {
                session_id,
                generation: GENERATION.fetch_add(1, Ordering::Relaxed),
                tx,
                read,
                catalog,
                publication_lifetime: Arc::new(PublicationLifetime::new()),
            },
            catalog_revision,
            mailbox,
            rx,
        })
    }

    pub(crate) fn bind(
        &self,
        permissions: Arc<PermissionManager>,
        agent: AgentRef,
        prepare_model: ModelPreparer,
        project_config: ConfigProjector,
    ) -> Result<SessionCoordinatorHandle, ConfigChangeError> {
        self.handle.set_permissions(permissions)?;
        self.handle
            .set_actor(agent, prepare_model, project_config)?;
        Ok(self.handle.clone())
    }

    pub fn activate(self) -> Result<SessionCoordinatorHandle, SessionCoordinatorError> {
        self.activate_inner(None)
    }

    pub fn activate_replacing(
        self,
        current: &SessionCoordinatorHandle,
    ) -> Result<SessionCoordinatorHandle, SessionCoordinatorError> {
        if self.handle.session_id != current.session_id {
            return Err(SessionCoordinatorError::StaleSession(current.session_id));
        }
        self.activate_inner(Some(current.generation))
    }

    fn activate_inner(
        self,
        replaced_generation: Option<u64>,
    ) -> Result<SessionCoordinatorHandle, SessionCoordinatorError> {
        let Self {
            handle,
            catalog_revision,
            mailbox,
            rx,
        } = self;
        let mut directory = DIRECTORY.lock_unpoisoned();
        let retired = match (directory.get(&handle.session_id), replaced_generation) {
            (None, None) => None,
            (Some(entry), Some(generation)) if entry.handle.generation == generation => {
                Some(entry.handle.clone())
            }
            (Some(_), None) => {
                return Err(SessionCoordinatorError::DuplicateSession(handle.session_id));
            }
            _ => return Err(SessionCoordinatorError::StaleSession(handle.session_id)),
        };
        let mut catalog_state = handle.catalog.state.lock_unpoisoned();
        if catalog_revision != catalog_state.revision {
            reconcile_options(&handle.read.options, &catalog_state.definitions)?;
        }
        if let Some(entry) = directory.get(&handle.session_id) {
            entry.handle.publication_lifetime.cancel();
        }
        directory.insert(
            handle.session_id,
            DirectoryEntry {
                handle: handle.clone(),
                mailbox,
            },
        );
        catalog_state.sessions.insert(
            handle.session_id,
            CatalogSession {
                generation: handle.generation,
                tx: handle.tx.clone(),
            },
        );
        drop(catalog_state);
        drop(directory);
        smol::spawn(run(handle.clone(), rx)).detach();
        if let Some(retired) = retired {
            let (reply, _) = flume::bounded(1);
            let _ = retired.tx.try_send(Operation::Close { reply });
        }
        Ok(handle)
    }
}

impl SessionReadHandle {
    fn checkpoint_writer(&self) -> Arc<dyn CheckpointWriter<SessionCheckpoint>> {
        Arc::clone(&self.checkpoint.lock_unpoisoned())
    }
    pub fn session_id(&self) -> MakimaId {
        self.session_id
    }
    pub fn model_policy(&self) -> &ModelPolicy {
        &self.model_policy
    }
    pub fn options(&self) -> SessionOptionsSnapshot {
        let mut snapshot = self.options.snapshot();
        let binding = self.binding.lock_unpoisoned().clone();
        if let Some(binding) = binding {
            let journal = binding.agent.manager().journal();
            let current = journal.snapshot();
            if let Some(config) =
                current
                    .state
                    .iter()
                    .rev()
                    .find_map(|record| match &record.change {
                        StateChange::Config(config) if record.agent == Some(binding.agent.id()) => {
                            Some(config)
                        }
                        _ => None,
                    })
            {
                snapshot.set_pending_fast_model(config.options.pending_fast_model.as_ref());
            }
        }
        if let Some(permissions) = self.permissions.lock_unpoisoned().clone() {
            snapshot.set_yolo(permissions.is_yolo());
        }
        snapshot
    }

    fn config(&self) -> Option<Arc<EffectiveAgentConfig>> {
        let binding = self.binding.lock_unpoisoned().clone()?;
        binding.agent.effective_config().ok().flatten()
    }

    pub fn model(&self) -> Option<ModelId> {
        self.config().map(|config| config.model.id.clone())
    }
    pub fn cwd(&self) -> Option<PathBuf> {
        self.config()
            .map(|config| config.context.cwd().to_path_buf())
    }

    /// The text of the result of {turn}, once this turn of the main agent has
    /// ended.
    pub fn turn_text(&self, turn: TurnId) -> Option<String> {
        let binding = self.binding.lock_unpoisoned().clone()?;
        let ticket = binding.agent.turn_ticket(turn).ok()?;
        ticket.peek_result().map(|result| result.text)
    }

    pub fn context_window(&self) -> Option<u32> {
        self.config()
            .map(|config| config.settings.model.context_window)
    }

    /// Waits until no change holds the session option lease.
    pub async fn wait_unreserved(&self) {
        self.options.wait_unreserved().await;
    }

    pub fn subscribe(&self) -> SessionOptionsSubscription {
        self.options.subscribe()
    }

    fn next_version(&self, option_version: u64, history: bool) -> (CheckpointVersion, Option<u64>) {
        let mut state = self.state.lock_unpoisoned();
        state.checkpoint_revision += 1;
        let revision = history.then(|| {
            state.history_revision += 1;
            state.history_revision
        });
        (
            CheckpointVersion {
                revision: state.checkpoint_revision,
                epoch: option_version,
            },
            revision,
        )
    }
}

fn reject_operation(operation: Operation, session_id: MakimaId, busy: bool) {
    let error = if busy {
        SessionCoordinatorError::SessionBusy(session_id)
    } else {
        SessionCoordinatorError::StaleSession(session_id)
    };
    match operation {
        Operation::SetOption { reply, .. } | Operation::UpdateModelValues { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        Operation::ToggleYolo { reply, .. } => {
            let _ = reply.send(Err(error.into()));
        }
        Operation::PreparePluginOptions { prepared, .. } => {
            let _ = prepared.send(Err(error));
        }
        Operation::Close { reply } => {
            let _ = reply.send(());
        }
        #[cfg(test)]
        Operation::Barrier(reply) => {
            let _ = reply.send(());
        }
    }
}

/// The queue of a running coordinator. However the coordinator ends, also by a
/// panic, this unregisters its session and closes the queue before it empties
/// it. So an operation is refused at the send or answered here, and never left
/// behind with its lease, and an answered close means the session is gone.
struct OperationQueue<'a> {
    handle: &'a SessionCoordinatorHandle,
    rx: Receiver<Operation>,
}

impl Drop for OperationQueue<'_> {
    fn drop(&mut self) {
        let SessionCoordinatorHandle {
            session_id,
            generation,
            catalog,
            ..
        } = self.handle;
        unregister(*session_id, *generation);
        catalog.unregister(*session_id, *generation);
        self.rx.close();
        while let Ok(operation) = self.rx.try_recv() {
            reject_operation(operation, *session_id, false);
        }
        #[cfg(test)]
        self.handle
            .read
            .options
            .checkpoints
            .hit(OptionsCheckpoint::QueueEmptied);
    }
}

async fn run(handle: SessionCoordinatorHandle, rx: Receiver<Operation>) {
    let queue = OperationQueue {
        handle: &handle,
        rx,
    };
    while let Ok(operation) = queue.rx.recv().await {
        if handle_operation(&handle, operation, &queue.rx)
            .await
            .is_break()
        {
            return;
        }
    }
}

async fn handle_operation(
    ctx: &SessionCoordinatorHandle,
    operation: Operation,
    rx: &Receiver<Operation>,
) -> ControlFlow<()> {
    match operation {
        Operation::SetOption {
            actor,
            id,
            value,
            reservation,
            publication,
            claim,
            reply,
        } => {
            let result = async {
                let _registration = ctx.register_publication(&publication)?;
                let candidate = ctx.read.options.prepare_set(&id, &value)?;
                let candidate = candidate.or_else(|| {
                    (id.as_ref() == YOLO_OPTION_ID
                        && ctx.read.permissions.lock_unpoisoned().as_ref().is_none_or(
                            |permissions| {
                                permissions.snapshot().yolo != Some(value.as_ref() == ENABLED_VALUE)
                            },
                        ))
                    .then(|| ctx.read.options.unchanged_candidate())
                });
                let Some(candidate) = candidate else {
                    return Ok(ctx.read.options());
                };
                let reservation = Arc::new(reservation);
                let commit_reservation = Arc::clone(&reservation);
                checkpoint_options_for_actor(
                    &ctx.read,
                    SessionOptions::candidate_snapshot(&candidate),
                    Some(OptionsAdmission {
                        actor,
                        validate: Arc::new(|| Ok(())),
                        publication,
                        claim,
                    }),
                    id.as_ref() == YOLO_OPTION_ID,
                    Some(Box::new(move || {
                        commit_reservation.install(candidate);
                    })),
                )
                .await?;
                Ok(ctx.read.options())
            }
            .await;
            let _ = reply.send(result);
        }
        Operation::ToggleYolo {
            actor,
            validate,
            publication,
            claim,
            reservation,
            reply,
        } => {
            let result = async {
                validate()?;
                ctx.ensure_live()?;
                let enabled = ctx
                    .read
                    .options()
                    .options
                    .iter()
                    .find(|option| option.definition.id.as_ref() == YOLO_OPTION_ID)
                    .is_some_and(|option| option.current_value.as_ref() == DISABLED_VALUE);
                let value = if enabled {
                    ENABLED_VALUE
                } else {
                    DISABLED_VALUE
                };
                let candidate = ctx
                    .read
                    .options
                    .prepare_set(YOLO_OPTION_ID, value)?
                    .unwrap_or_else(|| ctx.read.options.unchanged_candidate());
                let _registration = ctx.register_publication(&publication)?;
                let reservation = Arc::new(reservation);
                let commit_reservation = Arc::clone(&reservation);
                checkpoint_options_for_actor(
                    &ctx.read,
                    SessionOptions::candidate_snapshot(&candidate),
                    Some(OptionsAdmission {
                        actor: Some(actor),
                        validate,
                        publication,
                        claim,
                    }),
                    true,
                    Some(Box::new(move || {
                        commit_reservation.install(candidate);
                    })),
                )
                .await
                .map_err(SessionCoordinatorError::from)?;
                Ok((enabled, ctx.read.options()))
            }
            .await;
            let _ = reply.send(result);
        }
        Operation::UpdateModelValues {
            specs,
            reservation,
            reply,
        } => {
            let _ = reply.send(update_model_values(&ctx.read, reservation, specs).await);
        }
        Operation::PreparePluginOptions {
            plugin,
            definitions,
            reservation,
            prepared,
            decision,
        } => {
            let previous = ctx.read.options();
            let candidate = match ctx
                .read
                .options
                .prepare_replace_plugin(&plugin, definitions)
            {
                Ok(candidate) => {
                    candidate.unwrap_or_else(|| ctx.read.options.unchanged_candidate())
                }
                Err(error) => {
                    drop(reservation);
                    let _ = prepared.send(Err(error.into()));
                    return ControlFlow::Continue(());
                }
            };
            let operation = Arc::new(Mutex::new(None));
            let staged = PreparedPluginOptions {
                session_id: ctx.session_id,
                generation: ctx.generation,
                publication_lifetime: Arc::clone(&ctx.publication_lifetime),
                previous,
                candidate,
                reservation: Arc::clone(&reservation),
                read: ctx.read.clone(),
                operation: Arc::clone(&operation),
            };
            if prepared.send(Ok(staged)).is_err() {
                return ControlFlow::Continue(());
            }
            let mut closing = Vec::new();
            loop {
                let event = futures_lite::future::or(
                    async { Either::Left(decision.recv_async().await) },
                    async { Either::Right(rx.recv().await) },
                )
                .await;
                match event {
                    Either::Left(Ok(PluginOptionDecision::Commit(reply))) => {
                        let _ = reply.send(Ok(()));
                    }
                    Either::Left(Ok(
                        PluginOptionDecision::Complete(reply) | PluginOptionDecision::Abort(reply),
                    )) => {
                        drop(operation.lock_unpoisoned().take());
                        drop(reservation);
                        let _ = reply.send(Ok(()));
                        break;
                    }
                    Either::Right(Ok(Operation::Close { reply })) => closing.push(reply),
                    Either::Right(Ok(operation)) => {
                        reject_operation(operation, ctx.session_id, true)
                    }
                    Either::Left(Err(_)) | Either::Right(Err(_)) => break,
                }
            }
            if !closing.is_empty() {
                unregister(ctx.session_id, ctx.generation);
                ctx.catalog.unregister(ctx.session_id, ctx.generation);
                for reply in closing {
                    let _ = reply.send(());
                }
                return ControlFlow::Break(());
            }
        }
        Operation::Close { reply } => {
            unregister(ctx.session_id, ctx.generation);
            ctx.catalog.unregister(ctx.session_id, ctx.generation);
            let _ = reply.send(());
            return ControlFlow::Break(());
        }
        #[cfg(test)]
        Operation::Barrier(reply) => {
            let _ = reply.send(());
        }
    }
    ControlFlow::Continue(())
}

enum Either<L, R> {
    Left(L),
    Right(R),
}

async fn validate_plugin_options<F, Fut>(
    plugin: &str,
    staged: &PreparedPluginOptions,
    validator: &F,
) -> Result<(), SessionCoordinatorError>
where
    F: Fn(MakimaId, Arc<str>, Arc<str>) -> Fut,
    Fut: Future<Output = Result<(), SessionCoordinatorError>>,
{
    let candidate = SessionOptions::candidate_snapshot(&staged.candidate);
    for option in candidate.options.iter() {
        if !matches!(&option.definition.owner, SessionOptionOwner::Plugin { plugin: owner, .. } if owner.as_ref() == plugin)
        {
            continue;
        }
        if staged
            .previous
            .options
            .iter()
            .find(|old| old.definition.id == option.definition.id)
            .is_none_or(|old| old.current_value != option.current_value)
        {
            validator(
                staged.session_id,
                Arc::clone(&option.definition.id),
                Arc::clone(&option.current_value),
            )
            .await?;
        }
    }
    Ok(())
}

fn reconcile_options(
    options: &Arc<SessionOptions>,
    definitions: &BTreeMap<Arc<str>, Vec<SessionOptionDefinition>>,
) -> Result<(), SessionOptionError> {
    let mut plugins = options
        .snapshot()
        .options
        .iter()
        .filter_map(|option| match &option.definition.owner {
            SessionOptionOwner::Plugin { plugin, .. } => Some((Arc::clone(plugin), ())),
            SessionOptionOwner::Builtin => None,
        })
        .collect::<BTreeMap<_, ()>>();
    plugins.extend(definitions.keys().map(|plugin| (Arc::clone(plugin), ())));
    for (plugin, ()) in plugins {
        if let Some(candidate) = options.prepare_replace_plugin(
            &plugin,
            definitions.get(&plugin).cloned().unwrap_or_default(),
        )? {
            options.reserve(&candidate)?.commit(candidate);
        }
    }
    Ok(())
}

type PluginOptionParticipant = (PreparedPluginOptions, flume::Sender<PluginOptionDecision>);

async fn decide_plugin_options(
    decision: &flume::Sender<PluginOptionDecision>,
    session_id: MakimaId,
    make: fn(flume::Sender<Result<(), SessionCoordinatorError>>) -> PluginOptionDecision,
) -> Result<(), SessionCoordinatorError> {
    let (reply, response) = flume::bounded(1);
    if decision.send(make(reply)).is_err() {
        return Err(SessionCoordinatorError::StaleSession(session_id));
    }
    response
        .recv_async()
        .await
        .unwrap_or(Err(SessionCoordinatorError::StaleSession(session_id)))
}

async fn finish_plugin_options(
    catalog: SessionOptionCatalog,
    plugin: Arc<str>,
    definitions: Vec<SessionOptionDefinition>,
    prepared: Vec<PluginOptionParticipant>,
    revision: u64,
    invocation: CancelToken,
    publication: CheckpointPublication,
) -> Result<Vec<(MakimaId, SessionOptionsSnapshot)>, SessionCoordinatorError> {
    let _registrations = prepared
        .iter()
        .map(|(staged, _)| {
            staged
                .publication_lifetime
                .token
                .register_publication(&publication)
        })
        .collect::<Vec<_>>();
    let mut installed = false;
    let result = async {
        for (staged, decision) in &prepared {
            invocation
                .race(decide_plugin_options(
                    decision,
                    staged.session_id,
                    PluginOptionDecision::Commit,
                ))
                .await
                .map_err(|_| {
                    SessionOptionError::CallbackFailed(Arc::from(CheckpointFailure::Cancelled))
                })??;
        }
        let mut publications = invocation
            .race(prepare_catalog_publications(&prepared))
            .await
            .map_err(|_| {
                SessionOptionError::CallbackFailed(Arc::from(CheckpointFailure::Cancelled))
            })??;
        if !invocation.claim_publication(&publication) {
            return Err(SessionOptionError::CallbackFailed(Arc::from(
                CheckpointFailure::Cancelled,
            ))
            .into());
        }
        let snapshots = {
            let directory = DIRECTORY.lock_unpoisoned();
            let mut state = catalog.state.lock_unpoisoned();
            if revision != state.revision
                || prepared.len() != state.sessions.len()
                || prepared.iter().any(|(staged, decision)| {
                    staged.publication_lifetime.token.is_cancelled()
                        || decision.is_disconnected()
                        || state
                            .sessions
                            .get(&staged.session_id)
                            .is_none_or(|session| session.generation != staged.generation)
                        || directory
                            .get(&staged.session_id)
                            .is_none_or(|entry| entry.handle.generation != staged.generation)
                })
            {
                return Err(
                    SessionOptionError::StaleHandle(Arc::from(PARTICIPANT_CLOSED_MESSAGE)).into(),
                );
            }
            let candidates = prepared
                .iter()
                .map(|(staged, _)| (staged.reservation.as_ref(), staged.candidate.clone()))
                .collect();
            SessionOptions::commit_batch_unpublished(candidates, || {
                let mut tokens = publications
                    .iter_mut()
                    .map(|group| &mut group.prepared)
                    .collect::<Vec<_>>();
                JournalPrepared::install_batch(&mut tokens).map_err(|error| {
                    SessionOptionError::CallbackFailed(Arc::from(error.to_string()))
                })?;
                if definitions.is_empty() {
                    state.definitions.remove(plugin.as_ref());
                } else {
                    state.definitions.insert(Arc::clone(&plugin), definitions);
                }
                state.revision += 1;
                Ok(())
            })?
        };
        SessionOptions::publish_batch(
            prepared
                .iter()
                .map(|(staged, _)| staged.reservation.as_ref()),
        );
        installed = true;
        let mut save_error = None;
        for (index, ((staged, _), snapshot)) in prepared.iter().zip(&snapshots).enumerate() {
            let journal = publications
                .iter()
                .find(|group| group.participants.contains(&index))
                .map(|group| group.prepared.snapshot().clone());
            if let Err(error) = publish_catalog_options(staged, snapshot.clone(), journal).await {
                save_error.get_or_insert(error);
            }
        }
        match save_error {
            Some(error) => Err(SessionCoordinatorError::OptionsInstalled(error)),
            None => Ok(prepared
                .iter()
                .zip(snapshots)
                .map(|((staged, _), snapshot)| (staged.session_id, snapshot))
                .collect()),
        }
    }
    .await;
    let decision: fn(flume::Sender<Result<(), SessionCoordinatorError>>) -> PluginOptionDecision =
        if installed {
            PluginOptionDecision::Complete
        } else {
            PluginOptionDecision::Abort
        };
    for (staged, sender) in prepared {
        let session_id = staged.session_id;
        drop(staged);
        if let Err(error) = decide_plugin_options(&sender, session_id, decision).await {
            tracing::warn!(%error, %session_id, "catalog participant release failed");
        }
    }
    result
}

async fn prepare_catalog_publications(
    participants: &[PluginOptionParticipant],
) -> Result<Vec<CatalogPublication>, SessionCoordinatorError> {
    let mut groups: BTreeMap<usize, (Arc<SessionJournal>, Vec<usize>)> = BTreeMap::new();
    for (index, (staged, _)) in participants.iter().enumerate() {
        let binding = staged.read.binding.lock_unpoisoned().clone();
        let Some(binding) = binding else { continue };
        let actor = binding.agent.actor().map_err(|error| match error {
            ManagerError::NonLiveAgent(_) => {
                SessionCoordinatorError::SessionBusy(staged.session_id)
            }
            error => SessionOptionError::CallbackFailed(Arc::from(error.to_string())).into(),
        })?;
        let Some(journal) = &actor.inner.journal else {
            continue;
        };
        let operation = actor
            .reserve_config_publication()
            .map_err(|error| match error {
                ActorError::Busy => SessionCoordinatorError::SessionBusy(staged.session_id),
                error => SessionOptionError::CallbackFailed(Arc::from(error.to_string())).into(),
            })?;
        *staged.operation.lock_unpoisoned() = Some(operation);
        groups
            .entry(Arc::as_ptr(journal) as usize)
            .or_insert_with(|| (Arc::clone(journal), Vec::new()))
            .1
            .push(index);
    }
    let mut publications = Vec::with_capacity(groups.len());
    for (_, (journal, indexes)) in groups {
        let mut configs = Vec::with_capacity(indexes.len());
        for &index in &indexes {
            let staged = &participants[index].0;
            let binding = staged
                .read
                .binding
                .lock_unpoisoned()
                .clone()
                .ok_or(SessionCoordinatorError::ActorUnbound(staged.session_id))?;
            let actor = binding.agent.actor().map_err(|error| {
                SessionOptionError::CallbackFailed(Arc::from(error.to_string()))
            })?;
            let config = actor
                .config_snapshot()
                .ok_or(SessionCoordinatorError::ActorUnbound(staged.session_id))?;
            let stored = stored_agent_config(
                &config.config,
                SessionOptions::candidate_snapshot(&staged.candidate).config_values(),
            )
            .map_err(|error| SessionOptionError::CallbackFailed(Arc::from(error.to_string())))?;
            configs.push((
                binding.agent.id(),
                actor.inner.journal_incarnation.clone(),
                config.generation,
                stored,
            ));
        }
        let token = journal
            .prepare_with(|current| {
                let mut commit = JournalCommit::default();
                for (agent, incarnation, generation, mut stored) in configs {
                    commit.incarnations.extend(incarnation);
                    commit.managed_histories.insert(agent);
                    let latest =
                        current
                            .state
                            .iter()
                            .rev()
                            .find_map(|record| match &record.change {
                                StateChange::Config(config) if record.agent == Some(agent) => {
                                    Some(config)
                                }
                                _ => None,
                            });
                    if let Some(config) = latest {
                        let options = stored.options;
                        stored = config.clone();
                        stored.options.values = options.values;
                    }
                    if latest != Some(&stored) {
                        commit.changes.push(JournalChange {
                            agent: Some(agent),
                            generation,
                            change: StateChange::Config(stored),
                        });
                    }
                }
                commit
            })
            .await
            .map_err(|error| SessionOptionError::CallbackFailed(Arc::from(error.to_string())))?;
        publications.push(CatalogPublication {
            participants: indexes,
            prepared: token,
        });
    }
    Ok(publications)
}

async fn publish_catalog_options(
    staged: &PreparedPluginOptions,
    options: SessionOptionsSnapshot,
    journal: Option<SessionJournalSnapshot>,
) -> Result<(), CheckpointError> {
    let (version, _) = staged.read.next_version(options.version, false);
    let checkpoint = staged
        .read
        .checkpoint_writer()
        .checkpoint(CheckpointRequest {
            session_id: staged.session_id,
            version,
            snapshot: Arc::new(SessionCheckpoint {
                kind: SessionCheckpointKind::Options,
                history_revision: None,
                history: None,
                options,
                config: None,
                journal,
            }),
        });
    verify_ack(staged.session_id, version, checkpoint).await
}

async fn abort_plugin_options(
    prepared: Vec<PluginOptionParticipant>,
) -> Result<(), SessionCoordinatorError> {
    let mut responses = Vec::with_capacity(prepared.len());
    let mut first_error = None;
    for (staged, decision) in prepared {
        let session_id = staged.session_id;
        drop(staged);
        let (reply, response) = flume::bounded(1);
        if decision.send(PluginOptionDecision::Abort(reply)).is_err() {
            first_error.get_or_insert(SessionCoordinatorError::StaleSession(session_id));
        } else {
            responses.push((session_id, response));
        }
    }
    for (session_id, response) in responses {
        match response.recv_async().await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                first_error.get_or_insert(error);
            }
            Err(_) => {
                first_error.get_or_insert(SessionCoordinatorError::StaleSession(session_id));
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

async fn verify_ack(
    session_id: MakimaId,
    version: CheckpointVersion,
    checkpoint: CheckpointFuture,
) -> Result<(), CheckpointError> {
    let ack = checkpoint.await?;
    if ack.session_id == session_id && ack.version == version {
        Ok(())
    } else {
        Err(CheckpointFailure::AckMismatch.save(session_id))
    }
}

fn install_options_publication(
    publication: &mut Option<OptionsPublication>,
    session_id: MakimaId,
) -> Result<(), CheckpointError> {
    if let Some(publication) = publication {
        if let Some(journal) = &mut publication.journal {
            journal.install().map_err(|error| CheckpointError::Save {
                session_id,
                message: Arc::from(error.to_string()),
            })?;
        }
        if let Some((permissions, snapshot)) = &publication.permissions {
            permissions.restore(snapshot.clone());
        }
    }
    Ok(())
}

async fn checkpoint_options_for_actor(
    read: &SessionReadHandle,
    options: SessionOptionsSnapshot,
    admission: Option<OptionsAdmission>,
    explicit_yolo: bool,
    commit: Option<Box<dyn FnOnce() + Send>>,
) -> Result<(), CheckpointError> {
    let yolo = options.enabled(YOLO_OPTION_ID);
    let permissions = read.permissions.lock_unpoisoned().clone();
    if explicit_yolo && permissions.is_none() {
        return Err(CheckpointError::Save {
            session_id: read.session_id,
            message: Arc::from("session permissions are not bound"),
        });
    }
    let actor = if let Some(admission) = &admission {
        (admission.validate)().map_err(|error| CheckpointError::Save {
            session_id: read.session_id,
            message: Arc::from(error.to_string()),
        })?;
        admission.actor.clone().or_else(|| {
            read.binding
                .lock_unpoisoned()
                .as_ref()
                .and_then(|binding| binding.agent.actor().ok())
        })
    } else {
        read.binding
            .lock_unpoisoned()
            .clone()
            .map(|binding| binding.agent.actor())
            .transpose()
            .map_err(|error| CheckpointError::Save {
                session_id: read.session_id,
                message: Arc::from(error.to_string()),
            })?
    };
    let _registrations = if let (Some(actor), Some(admission)) = (&actor, &admission) {
        actor
            .register_publication(&admission.publication)
            .map_err(|error| CheckpointError::Save {
                session_id: read.session_id,
                message: Arc::from(error.to_string()),
            })?
    } else {
        Vec::new()
    };
    let mut publication = None;
    if let Some(actor) = &actor
        && let Some(journal) = &actor.inner.journal
    {
        let operation =
            actor
                .reserve_config_publication()
                .map_err(|error| CheckpointError::Save {
                    session_id: read.session_id,
                    message: Arc::from(error.to_string()),
                })?;
        let permit = journal.reserve_publication().await;
        let permission_snapshot =
            permissions
                .as_ref()
                .filter(|_| explicit_yolo)
                .and_then(|permissions| {
                    let mut snapshot = permissions.snapshot();
                    if snapshot.yolo == Some(yolo) {
                        return None;
                    }
                    snapshot.yolo = Some(yolo);
                    Some(snapshot)
                });
        let rules = permission_snapshot
            .as_ref()
            .map(|snapshot| (snapshot.stored_rules(), snapshot.yolo));
        let config = actor
            .config_snapshot()
            .ok_or_else(|| CheckpointError::Save {
                session_id: read.session_id,
                message: Arc::from("actor configuration is not initialized"),
            })?;
        let mut stored =
            stored_agent_config(&config.config, options.config_values()).map_err(|error| {
                CheckpointError::Save {
                    session_id: read.session_id,
                    message: Arc::from(error.to_string()),
                }
            })?;
        let incarnation = actor.inner.journal_incarnation.clone();
        let agent = actor.agent_id();
        let prepared = permit
            .prepare_with(move |current| {
                let latest = current
                    .state
                    .iter()
                    .rev()
                    .find_map(|record| match &record.change {
                        StateChange::Config(config) if record.agent == Some(agent) => Some(config),
                        _ => None,
                    });
                if let Some(config) = latest {
                    let options = stored.options;
                    stored = config.clone();
                    stored.options.values = options.values;
                }
                let mut changes: Vec<_> = (latest != Some(&stored))
                    .then_some(JournalChange {
                        agent: Some(agent),
                        generation: config.generation,
                        change: StateChange::Config(stored),
                    })
                    .into_iter()
                    .collect();
                if let Some((rules, yolo)) = rules {
                    let latest_rules = current.state.iter().rev().find_map(|record| match &record
                        .change
                    {
                        StateChange::Rules { rules, yolo } if record.agent.is_none() => {
                            Some((rules, *yolo))
                        }
                        _ => None,
                    });
                    if latest_rules != Some((&rules, yolo)) {
                        changes.push(JournalChange {
                            agent: None,
                            generation: 0,
                            change: StateChange::Rules { rules, yolo },
                        });
                    }
                }
                JournalCommit {
                    incarnations: incarnation.into_iter().collect(),
                    changes,
                    managed_histories: [agent].into(),
                    ..Default::default()
                }
            })
            .await
            .map_err(|error| CheckpointError::Save {
                session_id: read.session_id,
                message: Arc::from(error.to_string()),
            })?;
        publication = Some(OptionsPublication {
            journal: Some(prepared),
            _permit: None,
            permissions: permissions.clone().zip(permission_snapshot),
            _operation: operation,
        });
    }
    if publication.is_none() && explicit_yolo {
        let permissions = permissions.ok_or_else(|| CheckpointError::Save {
            session_id: read.session_id,
            message: Arc::from("session permissions are not bound"),
        })?;
        let operation = actor
            .as_ref()
            .map(|actor| actor.reserve_config_publication())
            .transpose()
            .map_err(|error| CheckpointError::Save {
                session_id: read.session_id,
                message: Arc::from(error.to_string()),
            })?;
        let journal = actor
            .as_ref()
            .and_then(|actor| actor.inner.managed_admission.as_ref())
            .and_then(|admission| admission.manager.upgrade())
            .map(|manager| Arc::clone(&manager.journal));
        let permit = match journal {
            Some(journal) => Some(journal.reserve_publication().await),
            None => None,
        };
        let mut snapshot = permissions.snapshot();
        snapshot.yolo = Some(yolo);
        if let Some(operation) = operation {
            publication = Some(OptionsPublication {
                journal: None,
                _permit: permit,
                permissions: Some((permissions, snapshot)),
                _operation: operation,
            });
        } else {
            return Err(CheckpointError::Save {
                session_id: read.session_id,
                message: Arc::from("session actor is not bound"),
            });
        }
    }
    let (version, _) = read.next_version(options.version, false);
    let request = CheckpointRequest {
        session_id: read.session_id,
        version,
        snapshot: Arc::new(SessionCheckpoint {
            kind: SessionCheckpointKind::Options,
            journal: publication.as_ref().and_then(|publication| {
                publication
                    .journal
                    .as_ref()
                    .map(|journal| journal.snapshot().clone())
            }),
            history_revision: None,
            history: None,
            options,
            config: None,
        }),
    };
    let staged = Arc::new(Mutex::new((publication, commit)));
    let install = Arc::clone(&staged);
    let original_claim = admission
        .as_ref()
        .map(|admission| Arc::clone(&admission.claim));
    let session_id = read.session_id;
    let claim: CheckpointClaim = Arc::new(move |publication| {
        if let Some(claim) = &original_claim {
            claim(publication)?;
        } else if !publication.try_publish() {
            return Err(Arc::from(CheckpointFailure::Cancelled));
        }
        let mut staged = install.lock_unpoisoned();
        install_options_publication(&mut staged.0, session_id)
            .map_err(|error| Arc::from(error.to_string()))?;
        if let Some(commit) = staged.1.take() {
            commit();
        }
        Ok(())
    });
    let checkpoint = read.checkpoint_writer().checkpoint_guarded(
        request,
        admission
            .as_ref()
            .map(|admission| admission.publication.clone())
            .unwrap_or_default(),
        claim,
    );
    verify_ack(read.session_id, version, checkpoint).await
}

async fn update_model_values(
    read: &SessionReadHandle,
    reservation: SessionOptionsReservation,
    specs: Vec<Arc<str>>,
) -> Result<SessionOptionsSnapshot, SessionCoordinatorError> {
    let snapshot = read.options();
    let current = snapshot
        .options
        .iter()
        .find(|option| option.definition.id.as_ref() == MODEL_OPTION_ID)
        .ok_or_else(|| SessionOptionError::UnknownId(Arc::from(MODEL_OPTION_ID)))?;
    let unlisted =
        (!specs.contains(&current.current_value)).then(|| Arc::clone(&current.current_value));
    let mut seen = HashSet::with_capacity(specs.len() + 1);
    let values: Vec<_> = unlisted
        .into_iter()
        .chain(specs)
        .filter(|spec| seen.insert(Arc::clone(spec)))
        .map(|spec| SessionOptionValue {
            name: Arc::clone(&spec),
            value: spec,
        })
        .collect();
    let mut definition = current.definition.clone();
    definition.values = values.into();
    definition.initial_value = Arc::clone(&current.current_value);
    let Some(candidate) = read.options.prepare_replace_definition(definition)? else {
        return Ok(snapshot);
    };
    let reservation = Arc::new(reservation);
    let commit_reservation = Arc::clone(&reservation);
    checkpoint_options_for_actor(
        read,
        SessionOptions::candidate_snapshot(&candidate),
        None,
        false,
        Some(Box::new(move || {
            commit_reservation.install(candidate);
        })),
    )
    .await?;
    Ok(read.options())
}

fn unregister(session_id: MakimaId, generation: u64) {
    let mut directory = DIRECTORY.lock_unpoisoned();
    if directory
        .get(&session_id)
        .is_some_and(|entry| entry.handle.generation == generation)
        && let Some(entry) = directory.remove(&session_id)
    {
        entry.handle.publication_lifetime.cancel();
    }
}

/// Resolves `path` against `cwd` and requires an existing directory.
pub async fn canonical_directory(cwd: &Path, path: PathBuf) -> Result<PathBuf, ConfigChangeError> {
    let path = cwd.join(path);
    smol::unblock(move || {
        let canonical = path.canonicalize().map_err(|error| error.to_string())?;
        if !canonical.is_dir() {
            return Err(format!("{} is not a directory", canonical.display()));
        }
        Ok(canonical)
    })
    .await
    .map_err(|error| ConfigChangeError::DirectoryPreparation(error.into()))
}

/// The model option's values are the `provider/model-id` text a session
/// option carries to frontends and the ACP wire.
pub fn builtin_option_definitions(
    current_model: &ModelId,
    models: impl IntoIterator<Item = ModelId>,
    yolo: bool,
    fast: bool,
    workflow: bool,
    thinking: ThinkingConfig,
) -> Vec<SessionOptionDefinition> {
    let current_model: Arc<str> = Arc::from(current_model.to_string());
    let mut models: Vec<_> = models
        .into_iter()
        .map(|model| {
            let text: Arc<str> = Arc::from(model.to_string());
            SessionOptionValue {
                name: Arc::clone(&text),
                value: text,
            }
        })
        .collect();
    if !models.iter().any(|value| value.value == current_model) {
        models.insert(
            0,
            SessionOptionValue {
                name: Arc::clone(&current_model),
                value: Arc::clone(&current_model),
            },
        );
    }
    vec![
        SessionOptionDefinition {
            id: Arc::from(MODEL_OPTION_ID),
            owner: SessionOptionOwner::Builtin,
            name: Arc::from("Model"),
            description: Arc::from("Model used for future turns"),
            category: SessionOptionCategory::Model,
            values: models.into(),
            free_value: None,
            initial_value: current_model,
            persistent: true,
        },
        yolo_definition(yolo),
        toggle_definition(
            FAST_OPTION_ID,
            "Fast",
            "Use the model's fast service tier",
            fast,
        ),
        workflow_definition(workflow),
        thinking_definition(thinking),
    ]
}

/// The built-in options a plain set accepts; model, thinking and fast have
/// typed setters instead.
pub fn settable_builtin_definitions() -> [SessionOptionDefinition; 2] {
    [yolo_definition(false), workflow_definition(false)]
}

fn yolo_definition(yolo: bool) -> SessionOptionDefinition {
    toggle_definition(YOLO_OPTION_ID, "YOLO", "Skip permission prompts", yolo)
}

fn workflow_definition(workflow: bool) -> SessionOptionDefinition {
    toggle_definition(
        WORKFLOW_OPTION_ID,
        "Workflow",
        "Enable workflow tools for future turns",
        workflow,
    )
}

fn thinking_definition(thinking: ThinkingConfig) -> SessionOptionDefinition {
    SessionOptionDefinition {
        id: Arc::from(THINKING_OPTION_ID),
        owner: SessionOptionOwner::Builtin,
        name: Arc::from("Thinking"),
        description: Arc::from("Reasoning effort used for future requests"),
        category: SessionOptionCategory::Mode,
        values: thinking_values(None, thinking),
        free_value: Some(FreeValueDomain::ThinkingSetting),
        initial_value: Arc::from(thinking.to_string()),
        persistent: true,
    }
}

fn toggle_definition(
    id: &'static str,
    name: &'static str,
    description: &'static str,
    enabled: bool,
) -> SessionOptionDefinition {
    SessionOptionDefinition {
        id: Arc::from(id),
        owner: SessionOptionOwner::Builtin,
        name: Arc::from(name),
        description: Arc::from(description),
        category: SessionOptionCategory::Mode,
        values: Arc::from([
            SessionOptionValue {
                value: Arc::from(ENABLED_VALUE),
                name: Arc::from("Enabled"),
            },
            SessionOptionValue {
                value: Arc::from(DISABLED_VALUE),
                name: Arc::from("Disabled"),
            },
        ]),
        free_value: None,
        initial_value: Arc::from(if enabled {
            ENABLED_VALUE
        } else {
            DISABLED_VALUE
        }),
        persistent: true,
    }
}

#[cfg(test)]
pub(crate) mod tests;
