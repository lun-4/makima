//! One open session: its agents, its lease and what they need to go on.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arc_swap::ArcSwap;
use makima_agent::actor::{ConfigCommit, PreparedTransaction};
use makima_agent::config_change::ConfigChangeError;
use makima_agent::headless::{FrontendProfile, InteractiveParams};
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::manager::AgentResidency;
use makima_agent::session::coordinator::SessionCoordinatorHandle;
use makima_agent::session::recovery::OpenSessionError;
use makima_agent::session::writer::StoredSession;
use makima_agent::session::{
    self, Durability, FrontendServices, OpenRequest, PrepareOptions, PreparedSession,
    SessionHandle, SessionPersistence, SessionSource as OpenSource,
};
use makima_agent::{
    AgentId, AgentManagerHandle, CancelScope, CancelToken, CancelTrigger, GraphLifecycle,
};
#[cfg(debug_assertions)]
use makima_domain::ModelPolicy;
use makima_domain::id::MakimaId;
use makima_protocol::session::SessionEnd;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{AgentError, Model, PreparedProvider};
use makima_storage::plugin_session::PluginSession;
use makima_storage::session_lock::{ClaimedSessionLock, SessionPublicationGuard};
use makima_storage::store::StoreError;
use tracing::warn;

use super::lock::{
    LOCK_LOST_REPLACEMENT_ERR, LOCK_UNAVAILABLE_REPLACEMENT_ERR, SessionLockState,
    release_lock_state, stop_runtime_after_recovery_failure,
};
use super::open::disconnected_message;
use super::pending::PendingProvider;
use super::{HostCtx, NOT_LIVE_ERR, session_has_content};
use crate::orchestration::{
    AgentOrchestration, ConfigMutationReserver, OrchestrationServices, TrustedTarget,
};
use crate::provider_usage::ProviderSlot;
use crate::session_commands::{PreparedCommands, SessionCommands};
use crate::session_control::{SessionControl, checkpoint_deadline};
use crate::tool_calls::{SessionEnding, SessionServices, SessionSource};

const CONFIRM_OWNERSHIP_ACTION: &str = "confirm this process still owns the session";

static NEXT_RUNTIME_GENERATION: AtomicU64 = AtomicU64::new(1);

struct NoFrontend;

impl FrontendServices for NoFrontend {}

struct CoordinatorRetirement(SessionCoordinatorHandle);

impl Drop for CoordinatorRetirement {
    fn drop(&mut self) {
        self.0.retire();
    }
}

pub struct SessionRuntime {
    /// Tells it apart from an earlier runtime of the same session.
    pub generation: u64,
    pub session: Arc<SessionHandle>,
    pub model_slot: Arc<ProviderSlot>,
    pub coordinator: SessionCoordinatorHandle,
    pub commands: SessionCommands,
    pub checkpoint: SessionPersistence,
    pub session_lock: Option<SessionLockState>,
    /// Why the session stopped by itself, which its clients hear.
    pub ended: SessionEnding,
    /// What a client subscribes to.
    pub(super) source: SessionSource,
    lifetime_trigger: Option<CancelTrigger>,
    cwd: Arc<ArcSwap<PathBuf>>,
    /// The directory the orchestration has for the root.
    pub(super) registered: Option<Arc<PathBuf>>,
    /// Instead of the one that all sessions share.
    #[cfg(debug_assertions)]
    pub(super) model_policy: Option<Arc<ModelPolicy>>,
    _coordinator_retirement: CoordinatorRetirement,
}

pub struct PreparedSessionRuntime {
    pub prepared: PreparedSession,
    pub(super) lease: Option<ClaimedSessionLock>,
    pub(super) resumed: bool,
    pub(super) commands: PreparedCommands,
    control: SessionControl,
    lifetime_trigger: CancelTrigger,
    pub(super) model_slot: Arc<ProviderSlot>,
    cwd: Arc<ArcSwap<PathBuf>>,
    pub(super) provider: Option<PreparedProvider>,
    #[cfg(debug_assertions)]
    pub before_publish: Option<Box<dyn FnOnce() -> Result<(), String> + Send>>,
}

/// How a session's provider comes about.
#[derive(Default)]
pub(super) struct ProviderSource {
    /// At hand already, used when the session wants its model.
    pub(super) supplied: Option<PreparedProvider>,
    /// Stands in for a provider that is not at hand, instead of preparing it.
    pub(super) pending: Option<Arc<PendingProvider>>,
}

impl From<Option<PreparedProvider>> for ProviderSource {
    fn from(supplied: Option<PreparedProvider>) -> Self {
        Self {
            supplied,
            pending: None,
        }
    }
}

impl HostCtx {
    /// Blocks on the store and on the agents.
    pub(super) fn prepare_runtime(
        &self,
        source: OpenSource,
        provider: ProviderSource,
        mut options: PrepareOptions,
    ) -> Result<PreparedSessionRuntime, OpenSessionError> {
        let startup = self.model_slot.load();
        let fallback = PreparedProvider {
            model: startup.model.clone(),
            provider: Arc::clone(&startup.provider) as Arc<dyn Provider>,
        };
        drop(startup);
        let model_slot = ProviderSlot::with_change_tx(
            fallback.model.clone(),
            Arc::clone(&fallback.provider),
            self.model_slot.change_tx(),
        );
        let ProviderSource { supplied, pending } = provider;
        let deferred = pending.is_some();
        options.startup = Some(fallback.clone());
        // A new tab can be seeded from its focused tab rather than the startup model.
        let model = match &source {
            OpenSource::New(_) | OpenSource::ExistingOrNew(_) => {
                supplied.as_ref().map(|supplied| supplied.model.clone())
            }
            OpenSource::Existing(_) => None,
        }
        .unwrap_or_else(|| fallback.model.clone());
        let startup_model = fallback.model.id.clone();
        let prepare_provider = Arc::clone(&self.prepare_provider);
        let track_slot = Arc::clone(&model_slot);
        let prepare = Box::new(move |model: Model| -> BoxFuture<'static, _> {
            Box::pin(async move {
                let prepared = if let Some(prepared) = supplied.filter(|p| p.model.id == model.id) {
                    prepared
                } else if startup_model == model.id {
                    fallback
                } else if let Some(provider) = pending {
                    PreparedProvider { model, provider }
                } else {
                    prepare_provider(model.id)
                        .await
                        .map_err(|error| AgentError::Config {
                            message: error.to_string(),
                        })?
                };
                Ok(track_slot.track_model(prepared))
            })
        });
        let initial_wd = match &source {
            OpenSource::New(seed) | OpenSource::ExistingOrNew(seed) => PathBuf::from(&seed.cwd),
            OpenSource::Existing(_) => PathBuf::from(&self.workspace_cwd),
        };
        let cwd = Arc::new(ArcSwap::from_pointee(initial_wd.clone()));
        options
            .permission_base
            .get_or_insert_with(|| Arc::clone(&self.permissions));
        options.model_prepare =
            Some(model_slot.track_preparation(Arc::clone(&self.prepare_provider)));
        options.project_config = Some(Arc::new({
            let model_slot = Arc::clone(&model_slot);
            let cwd = Arc::clone(&cwd);
            move |commit: &ConfigCommit| {
                model_slot.project(
                    commit.config.model.clone(),
                    Arc::clone(&commit.config.provider),
                );
                let now = commit.config.context.cwd();
                if cwd.load().as_path() != now {
                    cwd.store(Arc::new(now.to_path_buf()));
                }
            }
        }));
        options.file_write_locks = Some(Arc::clone(&self.file_write_locks));
        let (_, init_cancel) = CancelToken::new();
        let mut prepared = smol::block_on(session::prepare(
            OpenRequest {
                params: InteractiveParams {
                    model,
                    config: self.config.clone(),
                    permissions_config: Default::default(),
                    timeouts: self.timeouts,
                    prompt_slots: self.events.prompt_slot_source(),
                    profile: FrontendProfile::tui(self.tool_output_lines, init_cancel),
                    mcp_handle: self.mcp_handle.clone(),
                    initial_wd,
                    session_id: None,
                    root_id: None,
                    journal: None,
                    initial_history: Vec::new(),
                    yolo: false,
                    system_prompt_override: self.system_prompt.override_text.clone(),
                    append_system_prompt: self.system_prompt.append_text.clone(),
                    defaults: self.session_defaults,
                    model_policy: Arc::clone(&self.model_policy),
                    providers: Arc::clone(&self.providers),
                    modes: self.events.mode_registry(),
                    registry: Arc::clone(self.events.tool_registry()),
                    plugin_rules: Arc::default(),
                    project_config: self.project_config.clone(),
                    local_tools: Arc::default(),
                    state_dir: Some(self.storage.path().to_path_buf()),
                    answers: true,
                },
                durability: Durability::Persistent {
                    storage: &self.storage,
                    source: Box::new(source),
                    explicit_model: self.explicit_model && deferred,
                    require_matching_cwd: options.expected_cwd.is_some(),
                    skip_startup_if_children_continue: true,
                },
                options: self.events.session_option_catalog(),
                model_options: self.catalog.snapshot(),
                prepare,
                services: &mut NoFrontend,
            },
            options,
        ))?;
        let session = prepared.session();
        let config = session
            .root()
            .actor()
            .ok()
            .and_then(|actor| actor.effective_config())
            .ok_or_else(|| OpenSessionError::Compose(NOT_LIVE_ERR.into()))?;
        let startup_provider: Arc<dyn Provider> = self.model_slot.load().provider.clone();
        let provider =
            (!deferred && !Arc::ptr_eq(&config.provider, &startup_provider)).then(|| {
                PreparedProvider {
                    model: config.model.clone(),
                    provider: Arc::clone(&config.provider),
                }
            });
        model_slot.project(config.model.clone(), Arc::clone(&config.provider));
        cwd.store(Arc::new(config.context.cwd().to_path_buf()));
        let (lifetime_trigger, lifetime) = CancelToken::new();
        let control = SessionControl {
            coordinator: session.coordinator.clone(),
            orchestration: Arc::clone(&self.orchestration),
            prepare_model: model_slot.track_preparation(Arc::clone(&self.prepare_provider)),
            providers: Arc::clone(&self.providers),
            model_policy: Arc::clone(&self.model_policy),
            modes: self.events.mode_registry(),
            storage: self.storage.clone(),
            lifetime,
            events: session.agent_sender().downgrade(),
            linked: self.linked.clone(),
            checkpoint_deadline: checkpoint_deadline(),
        };
        let resumed = session_has_content(&session.projection());
        let lease = prepared.take_lease();
        Ok(PreparedSessionRuntime {
            commands: PreparedCommands::new(self.commands.clone()),
            lease,
            prepared,
            resumed,
            control,
            lifetime_trigger,
            model_slot,
            cwd,
            provider,
            #[cfg(debug_assertions)]
            before_publish: None,
        })
    }

    /// Prepares {seed} in place of {current}, whose lease it goes on with
    /// when both are the same session.
    pub(super) fn prepare_same_session(
        &self,
        seed: StoredSession,
        provider: Option<PreparedProvider>,
        current: &SessionRuntime,
    ) -> Result<PreparedSessionRuntime, OpenSessionError> {
        if current.has_ended() {
            return Err(OpenSessionError::Compose(LOCK_LOST_REPLACEMENT_ERR.into()));
        }
        let guard = current
            .session_lock
            .as_ref()
            .and_then(SessionLockState::publication_guard)
            .ok_or_else(|| OpenSessionError::Compose(LOCK_UNAVAILABLE_REPLACEMENT_ERR.into()))?;
        let options = PrepareOptions {
            permission_base: Some(Arc::clone(&current.session.permissions)),
            reuse: Some(current.session.reuse(guard, seed.clone())?),
            ..Default::default()
        };
        self.prepare_runtime(OpenSource::ExistingOrNew(seed), provider.into(), options)
    }
}

impl PreparedSessionRuntime {
    pub fn take_lease(&mut self) -> Option<SessionLockState> {
        self.lease.take().map(SessionLockState::Held)
    }

    /// Saves what opening changed and makes the session known, under
    /// {session_lock}. That comes back when it fails. Blocks on the store.
    pub fn publish(
        self,
        ctx: &HostCtx,
        session_lock: Option<SessionLockState>,
    ) -> Result<SessionRuntime, (String, Option<SessionLockState>)> {
        let Some(guard) = session_lock
            .as_ref()
            .and_then(SessionLockState::publication_guard)
        else {
            return Err((LOCK_UNAVAILABLE_REPLACEMENT_ERR.into(), session_lock));
        };
        #[cfg(debug_assertions)]
        if let Some(hook) = self.before_publish
            && let Err(error) = hook()
        {
            return Err((error, session_lock));
        }
        let prepared = self.prepared;
        let checkpoint = prepared.writer().expect("persistent session");
        let created = !prepared.session().was_existing();
        let probe = guard.clone();
        let published = smol::block_on(async move {
            validate_publication_guard(probe).await?;
            prepared.publish().await.map_err(|error| error.to_string())
        });
        let session = match published {
            Ok(session) => Arc::new(session),
            Err(error) => {
                // A session created here that failed to publish, as during
                // a store outage, must not land empty once the store is back.
                if created {
                    checkpoint.abandon();
                }
                return Err((error, session_lock));
            }
        };
        if let Some(provider) = self.provider {
            ctx.model_slot.install(provider.model, provider.provider);
        }
        let control = self.control;
        let commands = self.commands.activate(
            session.root().clone(),
            Arc::clone(&ctx.orchestration),
            Some(control.clone()),
        );
        let ended = SessionEnding::default();
        let source = SessionSource::new(session.root().clone(), &session.events).with_services(
            SessionServices {
                mailbox: Some(session.mailbox().clone()),
                config: session.template().config.clone(),
                answers: session.answers.clone(),
                permissions: Some(Arc::clone(&session.permissions)),
                control: Some(control),
                commands: Some(commands.clone()),
                models: Some(ctx.catalog.clone()),
                tools: Some(Arc::clone(ctx.events.tool_registry())),
                ended: Some(ended.clone()),
            },
        );
        if let Some(binding) = PluginSession::new(session.session_id.id(), guard) {
            session.manager.bind_plugin_session(binding);
        }
        let coordinator = session.coordinator.clone();
        let mut runtime = SessionRuntime {
            generation: NEXT_RUNTIME_GENERATION.fetch_add(1, Ordering::Relaxed),
            model_slot: self.model_slot,
            _coordinator_retirement: CoordinatorRetirement(coordinator.clone()),
            coordinator,
            commands,
            checkpoint,
            session_lock,
            ended,
            source,
            lifetime_trigger: Some(self.lifetime_trigger),
            cwd: self.cwd,
            registered: None,
            #[cfg(debug_assertions)]
            model_policy: None,
            session,
        };
        runtime.register(&ctx.orchestration);
        Ok(runtime)
    }
}

/// Probes the store on the blocking pool, never on the awaiting thread.
async fn validate_publication_guard(guard: SessionPublicationGuard) -> Result<(), String> {
    match smol::unblock(move || guard.owned()).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(LOCK_LOST_REPLACEMENT_ERR.into()),
        Err(StoreError::Disconnected) => Err(disconnected_message(CONFIRM_OWNERSHIP_ACTION)),
        Err(error) => Err(error.to_string()),
    }
}

/// Puts {prepared} in place of {current}, the same session, and hands back the
/// outgoing runtime. The lease goes over without a gap, and comes back when
/// publishing fails. Blocks on the store.
pub(super) fn replace_same_session(
    ctx: &HostCtx,
    current: &mut SessionRuntime,
    prepared: PreparedSessionRuntime,
) -> Result<SessionRuntime, String> {
    if current.has_ended() {
        return Err(LOCK_LOST_REPLACEMENT_ERR.into());
    }
    let lease = match current.session_lock.take() {
        Some(state @ SessionLockState::Held(_)) => Some(state),
        state => {
            current.session_lock = state;
            return Err(LOCK_UNAVAILABLE_REPLACEMENT_ERR.into());
        }
    };
    match prepared.publish(ctx, lease) {
        Ok(runtime) => {
            current.cancel_background_work();
            Ok(std::mem::replace(current, runtime))
        }
        Err((error, lease)) => {
            current.session_lock = lease;
            if let Some(guard) = current
                .session_lock
                .as_ref()
                .and_then(SessionLockState::publication_guard)
                && smol::block_on(validate_publication_guard(guard)).is_err()
            {
                stop_runtime_after_recovery_failure(current, LOCK_LOST_REPLACEMENT_ERR);
                return Err(LOCK_LOST_REPLACEMENT_ERR.into());
            }
            Err(error)
        }
    }
}

/// Publishes {prepared} under the lease it claimed. Blocks on the store.
pub(super) fn publish_claimed(
    ctx: &HostCtx,
    mut prepared: PreparedSessionRuntime,
) -> Result<SessionRuntime, String> {
    let lease = prepared.take_lease();
    prepared.publish(ctx, lease).map_err(|(error, lease)| {
        if let Err(release_error) = release_lock_state(lease) {
            warn!(%release_error, "lease release failed after a publication error");
        }
        error
    })
}

impl SessionRuntime {
    pub fn id(&self) -> MakimaId {
        self.session.session_id.id()
    }

    pub fn manager_and_root(&self) -> (AgentManagerHandle, AgentId) {
        (self.session.manager.clone(), self.session.root().id())
    }

    pub fn projection(&self) -> Arc<SessionJournalSnapshot> {
        self.session.projection()
    }

    pub(super) fn cancel_background_work(&mut self) {
        if let Some(trigger) = self.lifetime_trigger.take() {
            trigger.cancel();
        }
    }

    pub(super) fn cancel_root(&self) {
        let root = self.session.root().id();
        if let Err(error) = self.session.cancellation.cancel(CancelScope::Subtree(root)) {
            warn!(%root, %error, "cancelling the root agent failed");
        }
    }

    /// Whether the session stopped by itself, so nothing may be saved.
    pub fn has_ended(&self) -> bool {
        self.ended.get().is_some()
    }

    pub(super) fn end(&self, why: SessionEnd) {
        self.ended.set(why);
    }

    /// Tells {orchestration} of the root, unless it knows it as it is.
    pub(super) fn register(&mut self, orchestration: &Arc<AgentOrchestration>) {
        let cwd = self.cwd.load_full();
        if self
            .registered
            .as_ref()
            .is_some_and(|registered| Arc::ptr_eq(registered, &cwd))
        {
            return;
        }
        let root = self.session.root();
        if root.validate_live().is_err() {
            return;
        }
        let mut template = self.session.template().clone();
        #[cfg(debug_assertions)]
        if let Some(policy) = &self.model_policy {
            template.model_policy = Arc::clone(policy);
        }
        template.cwd = cwd.as_path().to_path_buf();
        orchestration.register_root(
            TrustedTarget {
                target: root.clone(),
                template,
            },
            Some(runtime_config_mutations(self, orchestration)),
        );
        orchestration.bind_commands(root, self.commands.runner());
        self.registered = Some(cwd);
    }
}

pub(super) fn runtime_config_mutations(
    runtime: &SessionRuntime,
    orchestration: &Arc<AgentOrchestration>,
) -> ConfigMutationReserver {
    let coordinator = runtime.coordinator.clone();
    let checkpoint = runtime.checkpoint.clone();
    let orchestration = Arc::downgrade(orchestration);
    let (manager, root_id) = runtime.manager_and_root();
    Arc::new(move |target, publication| {
        if !manager.lookup(root_id)?.same_manager(target) {
            return Err(NOT_LIVE_ERR.into());
        }
        if target.id() == root_id {
            target.validate_live()?;
            return Ok(coordinator
                .reserve_transaction(publication)?
                .into_config_mutation());
        }
        manager.plugin_session().ok_or(LOCK_LOST_REPLACEMENT_ERR)?;
        let incarnation = target.incarnation()?;
        let manager = manager.clone();
        let validate = move || -> Result<(), ConfigChangeError> {
            manager.validate_activation(&incarnation)?;
            let node = manager.node(incarnation.agent_id)?;
            if !matches!(
                (node.graph_lifecycle, node.residency),
                (GraphLifecycle::Dormant, AgentResidency::Activating)
                    | (GraphLifecycle::Live, AgentResidency::Resident)
            ) {
                return Err(NOT_LIVE_ERR.into());
            }
            Ok(())
        };
        validate()?;
        orchestration
            .upgrade()
            .ok_or(NOT_LIVE_ERR)?
            .validate_target(target)?;
        let checkpoint = checkpoint.clone();
        let registration = coordinator.register_publication(&publication)?;
        Ok(Box::new(move |_, claim| {
            validate()?;
            Ok(PreparedTransaction {
                publication,
                options: None,
                state_edits: Vec::new(),
                history_changed: false,
                publish: Box::new(move |snapshot, publication| {
                    Box::pin(async move {
                        let _registration = registration;
                        checkpoint
                            .publish_transaction(snapshot, publication, claim)
                            .await
                            .map_err(|error| error.to_string())
                    })
                }),
                finalize: Box::new(|_| {}),
            })
        }))
    })
}
