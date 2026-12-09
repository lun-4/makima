use std::path::PathBuf;
use std::sync::Arc;

use color_eyre::Result;
use color_eyre::eyre::eyre;

use arc_swap::ArcSwap;
use makima_agent::actor::{ConfigCommit, PreparedModel};
use makima_agent::headless::{FrontendProfile, InteractiveParams};
use makima_agent::permissions::PermissionManager;
use makima_agent::session::coordinator::ModelPreparer;
use makima_agent::session::defaults as session_defaults;
use makima_agent::session::recovery::OpenModel;
use makima_agent::session::{
    self, Durability, FrontendServices, OpenRequest, PrepareOptions, ResetSeed, SessionSource,
};
use makima_agent::tools::FileWriteLocks;
use makima_agent::{AgentConfig, CancelToken, McpConfigErrors, McpHandle, McpSnapshotReader};
use makima_config::project::TrustQuestion;
use makima_config::{ModelPolicy, ProjectConfig, SessionDefaults, UiConfig};
use makima_lua::orchestration::ModelCatalog;
use makima_lua::{EventHandle, HintReader, KeymapReader, StatusContentReader};
use makima_providers::Timeouts;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{Model, PreparedProvider, ProviderRegistry};
use makima_storage::StateDir;

use crate::AppSession;
use crate::agent::pending::PendingProvider;
use crate::agent::{ProviderSlot, SystemPromptOverride, shared_queue::actor_queue};
use crate::app::{App, session_has_content};
use crate::command_runtime::CommandRuntime;
use crate::model_capabilities::ModelCapabilityCache;

use super::{
    LOCK_LOST_REPLACEMENT_ERR, LOCK_UNAVAILABLE_REPLACEMENT_ERR, NOT_LIVE_ERR, OpenedSessions,
    PreparedSessionRuntime, SessionLockState, SessionRuntime,
};

/// Everything needed to bring up a new session runtime after startup.
#[derive(Clone)]
pub(super) struct SpawnCtx {
    pub(super) initial_model_override: bool,
    pub(super) workspace_cwd: String,
    pub(super) file_write_locks: Arc<FileWriteLocks>,
    pub(super) prepare_provider: ModelPreparer,
    pub(super) providers: Arc<ProviderRegistry>,
    pub(super) storage: StateDir,
    pub(super) sessions_dir: PathBuf,
    pub(super) config: AgentConfig,
    pub(super) ui_config: UiConfig,
    pub(super) input_history_size: usize,
    /// Prototype only: every runtime forks its own manager so session
    /// rules stay per-session.
    pub(super) permissions: Arc<PermissionManager>,
    pub(super) timeouts: Timeouts,
    pub(super) keymap_reader: KeymapReader,
    pub(super) hint_reader: HintReader,
    pub(super) status_content_reader: StatusContentReader,
    pub(super) lua_event_handle: EventHandle,
    pub(super) mcp_handle: Option<McpHandle>,
    pub(super) mcp_config_errors: McpConfigErrors,
    pub(super) model_slot: Arc<ProviderSlot>,
    pub(super) catalog: ModelCatalog,
    pub(super) model_policy: Arc<ModelPolicy>,
    pub(super) session_defaults: SessionDefaults,
    pub(super) project_config: ProjectConfig,
    pub(super) system_prompt: SystemPromptOverride,
    pub(super) command_runtime: Arc<CommandRuntime>,
    pub(super) model_capabilities: Arc<ModelCapabilityCache>,
    pub(super) trust_question: Option<TrustQuestion>,
    pub(super) opened_sessions: OpenedSessions,
}

pub(super) struct UiSessionServices;

impl FrontendServices for UiSessionServices {}

impl SpawnCtx {
    #[cfg(test)]
    pub(super) fn prepare_runtime(&self, session: AppSession) -> Result<PreparedSessionRuntime> {
        self.prepare_runtime_with_provider(session, None)
    }

    pub(super) fn prepare_replacement_runtime(
        &self,
        session: AppSession,
        provider: Option<PreparedProvider>,
        current: &SessionRuntime,
    ) -> Result<PreparedSessionRuntime, String> {
        let mut options = PrepareOptions {
            permission_base: Some(Arc::clone(&current.app.permissions)),
            ..Default::default()
        };
        if session.id == current.id() {
            if current.lock_lost {
                return Err(LOCK_LOST_REPLACEMENT_ERR.into());
            }
            let guard = current
                .session_lock
                .as_ref()
                .and_then(SessionLockState::publication_guard)
                .ok_or(LOCK_UNAVAILABLE_REPLACEMENT_ERR)?;
            options.reuse = Some(
                current
                    .handles
                    .session
                    .reuse(guard, session.clone())
                    .map_err(|error| error.to_string())?,
            );
        } else {
            options.expected_cwd = Some(self.workspace_cwd.clone());
        }
        self.prepare_runtime_with_options(session, provider, options, None)
            .map_err(|error| error.to_string())
    }

    pub(super) fn saved_model(&self) -> Option<Model> {
        session_defaults::saved_model(&self.storage, &self.providers, &self.model_policy)
    }

    /// A reset starts on the saved model and thinking like a blank tab, `-m`
    /// included. Without a usable saved model, or a prepared provider for it,
    /// it keeps the carried model.
    pub(super) fn on_saved_defaults(
        &self,
        seed: ResetSeed,
        spec: &str,
        provider: Option<&PreparedProvider>,
    ) -> ResetSeed {
        let startup = self.model_slot.load();
        let candidates = [
            provider.map(|prepared| (prepared.model.clone(), Arc::clone(&prepared.provider))),
            Some((
                startup.model.clone(),
                Arc::clone(&startup.provider) as Arc<dyn Provider>,
            )),
        ];
        let prepared = candidates
            .into_iter()
            .flatten()
            .find(|(model, _)| model.spec() == spec)
            .map(|(model, provider)| PreparedModel { model, provider });
        let thinking = session_defaults::saved_prefs(&self.storage)
            .default_thinking
            .or(self.session_defaults.thinking);
        seed.with_defaults(prepared, thinking)
    }

    pub(super) fn open_model<'a>(&'a self, startup: &'a Model) -> OpenModel<'a> {
        OpenModel {
            startup,
            explicit: self.initial_model_override,
            providers: &self.providers,
            policy: &self.model_policy,
        }
    }

    pub(super) fn prepare_runtime_with_provider(
        &self,
        session: AppSession,
        provider: Option<PreparedProvider>,
    ) -> Result<PreparedSessionRuntime> {
        self.prepare_runtime_with_options(
            session,
            provider,
            PrepareOptions {
                expected_cwd: Some(self.workspace_cwd.clone()),
                ..Default::default()
            },
            None,
        )
    }

    pub(super) fn prepare_runtime_with_options(
        &self,
        mut session: AppSession,
        provider: Option<PreparedProvider>,
        mut options: PrepareOptions,
        pending: Option<Arc<PendingProvider>>,
    ) -> Result<PreparedSessionRuntime> {
        let startup = self.model_slot.load();
        let fallback = PreparedModel {
            model: startup.model.clone(),
            provider: Arc::clone(&startup.provider) as Arc<dyn Provider>,
        };
        drop(startup);
        let model_slot = ProviderSlot::with_change_tx(
            fallback.model.clone(),
            Arc::clone(&fallback.provider),
            self.model_slot.change_tx(),
        );
        let supplied = provider;
        let deferred = pending.is_some();
        options.startup = Some(fallback.clone());
        let supplied_model = supplied.as_ref().map(|p| p.model.clone());
        let prepare_provider = Arc::clone(&self.prepare_provider);
        let track_slot = Arc::clone(&model_slot);
        let prepare = Box::new(move |model: Model| -> BoxFuture<'static, _> {
            Box::pin(async move {
                let spec = model.spec();
                let prepared = if let Some(prepared) = supplied.filter(|p| p.model.spec() == spec) {
                    prepared
                } else if fallback.model.spec() == spec {
                    fallback
                } else if let Some(provider) = pending {
                    PreparedModel { model, provider }
                } else {
                    prepare_provider(Arc::from(spec)).await.map_err(|error| {
                        makima_providers::AgentError::Config {
                            message: error.to_string(),
                        }
                    })?
                };
                Ok(track_slot.track_model(prepared))
            })
        });
        let cwd = Arc::new(ArcSwap::from_pointee(PathBuf::from(&session.cwd)));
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
                cwd.store(Arc::new(commit.config.context.cwd().to_path_buf()));
            }
        }));
        options.file_write_locks = Some(Arc::clone(&self.file_write_locks));
        let initial_wd = PathBuf::from(&session.cwd);
        let session_id = session.id;
        options.reopened = self.opened_sessions.contains(session_id);
        // A new tab can be seeded from its focused tab rather than the startup model.
        let model = if !session.checkpoint_required() {
            supplied_model.inspect(|model| session.model = model.spec())
        } else {
            None
        }
        .unwrap_or_else(|| self.model_slot.load().model.clone());
        let source = if session.checkpoint_required() {
            SessionSource::Existing(session.id)
        } else {
            SessionSource::ExistingOrNew(session)
        };
        let (_, init_cancel) = CancelToken::new();
        let mut prepared = smol::block_on(session::prepare(
            OpenRequest {
                params: InteractiveParams {
                    model,
                    config: self.config.clone(),
                    permissions_config: Default::default(),
                    timeouts: self.timeouts,
                    prompt_slots: self.lua_event_handle.prompt_slot_source(),
                    profile: FrontendProfile::tui(self.ui_config.tool_output_lines, init_cancel),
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
                    modes: self.lua_event_handle.mode_registry(),
                    registry: Arc::clone(self.lua_event_handle.tool_registry()),
                    plugin_rules: Arc::default(),
                    project_config: self.project_config.clone(),
                    local_tools: Arc::default(),
                    state_dir: Some(self.storage.path().to_path_buf()),
                    answers: true,
                },
                durability: Durability::Persistent {
                    storage: &self.storage,
                    source: Box::new(source),
                    explicit_model: self.initial_model_override,
                    require_matching_cwd: options.expected_cwd.is_some(),
                    skip_startup_if_children_continue: true,
                },
                options: self.lua_event_handle.session_option_catalog(),
                model_options: self.catalog.snapshot(),
                prepare,
                services: &mut UiSessionServices,
            },
            options,
        ))?;
        let root = prepared.session().root();
        let actor = root.actor()?;
        let config_commits = actor.subscribe_config_commits();
        let actor_rx = actor.subscribe_events();
        let config = actor
            .effective_config()
            .ok_or_else(|| eyre!(NOT_LIVE_ERR))?;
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
        let queue = actor_queue(Arc::new(actor));
        let mut app = App::prepare(
            (*config).clone(),
            &self.config,
            prepared.stored().expect("persistent session seed").clone(),
            self.storage.clone(),
            self.catalog.specs(),
            self.mcp_handle
                .as_ref()
                .map(McpHandle::reader)
                .unwrap_or_else(McpSnapshotReader::empty),
            self.mcp_config_errors.clone(),
            self.keymap_reader.clone(),
            self.hint_reader.clone(),
            self.status_content_reader.clone(),
            self.ui_config.clone(),
            self.input_history_size,
            Arc::clone(&prepared.session().permissions),
            self.lua_event_handle.clone(),
            Arc::clone(&self.model_policy),
            Arc::clone(&self.providers),
            crate::theme::default_provider().clone(),
            Arc::clone(&self.command_runtime),
            Arc::clone(&self.model_capabilities),
        )?;
        app.app
            .state
            .warnings
            .extend_from_slice(prepared.warnings());
        app.app.trust_question = self.trust_question.clone();
        let resumed = session_has_content(&app.app.state.projection);
        let lease = prepared.take_lease();
        Ok(PreparedSessionRuntime {
            app,
            lease,
            prepared,
            model_slot,
            config_commits,
            actor_rx,
            queue,
            cwd,
            mcp_handle: self.mcp_handle.clone(),
            provider,
            resumed,
            opened: self.opened_sessions.clone(),
            #[cfg(test)]
            before_publish: None,
        })
    }

    #[cfg(test)]
    pub(super) fn spawn_runtime(&self, session: AppSession) -> Result<SessionRuntime> {
        self.spawn_runtime_with_provider(session, None)
    }

    pub(super) fn spawn_runtime_with_provider(
        &self,
        session: AppSession,
        provider: Option<PreparedProvider>,
    ) -> Result<SessionRuntime> {
        let prepared = self.prepare_runtime_with_provider(session, provider)?;
        let runtime = prepared.activate(&self.model_slot, None)?;
        #[cfg(test)]
        let runtime = {
            let mut runtime = runtime;
            runtime.activate_deferred();
            runtime
        };
        Ok(runtime)
    }
}
