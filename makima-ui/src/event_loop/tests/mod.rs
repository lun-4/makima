use crate::BUNDLE;
use makima_agent::rewind::RewindOutcome;

use super::commands::{command_target_index, live_session_row};
use super::config::CONFIG_EXPIRED_ERR;
use super::config::{ConfigTarget, reserve_config_change};
use super::input::route_terminal_lifecycle;
use super::lifecycle::new_session_from_slot;
use super::lock::{
    HeartbeatCompletion, apply_heartbeat_completion, collect_heartbeat,
    start_runtime_heartbeat_with,
};
use super::models::StartupPrepare;
use super::models::restore_warning;
use super::notify::{PendingCompletion, select_notification};
use super::runtime::{SESSION_OP_TIMEOUT_ERR, rollback_startup_runtimes};
use super::*;
use makima_agent::session::PrepareOptions;
use std::future::pending;
use std::io;
use std::path::Path;
use std::sync::atomic::Ordering;

use crossterm::event::{Event, MouseButton, MouseEvent as CtMouseEvent, MouseEventKind};
use futures_lite::future::or;
use makima_agent::McpConfigErrors;
use makima_agent::actor::{ConfigChange, ConfigCommit};
use makima_agent::config_change::ConfigChangeError;
use makima_agent::session::coordinator::{SessionCoordinatorHandle, publication_claim};
use makima_agent::session::options::{
    DISABLED_VALUE, ENABLED_VALUE, FAST_OPTION_ID, WORKFLOW_OPTION_ID,
};
use makima_agent::session::{SessionEvent, SessionPersistence};
use makima_agent::test_util::{ForbidStoreCalls, GateCall, GateStore, poll_until};
use makima_commands::{BuiltinOperation, CommandError, HostResponse};
use makima_lua::orchestration::{PinnedCommandTarget, TrustedTarget};
use makima_lua::session_snapshot::{STATUS_IDLE, STATUS_WORKING};
use makima_lua::{SessionRequest, UiReply};
use makima_providers::{Message, ModelId, PreparedProvider};
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::session_lock::SessionPublicationGuard;
use makima_storage::store::{LeaseToken, RecordIn, SqliteStore, Store, StoreError};
use serde_json::json;
use std::sync::Mutex;

use crate::agent::shared_queue::QueueItem;
use crate::app::{EMPTY_PROMPT_ERR, Notification, SubmitOutcome};
use crate::components::{SessionReplacementKind, SessionReplacementRequest, Status};
use makima_agent::context::root_context;
use makima_agent::permissions::PermissionAnswer;
use makima_agent::session::writer::SessionWriter;
use makima_agent::tools::offload::OffloadStore;
use makima_domain::id::SessionRef;
use makima_storage::StorageError;
use makima_storage::sessions::{SESSIONS_DIR, SessionError, SessionRecord};

mod bars;
mod config;
mod discovery;
mod focus;
mod input;
mod lock;
mod models;
mod notify;
mod runtime;
mod sessions;
mod storage;
mod targets;
mod turns;
mod usage;
mod views;
use futures_lite::future::poll_once;
use makima_agent::actor::{
    ActorError, ActorHistory, ConfigPatch, TurnContext, TurnOrigin, TurnProvenance,
};
use makima_agent::manager::{AgentMetadata, ResidentAgent};
use makima_agent::plan_state::content_sha256;
use makima_agent::{
    ActorBackend, ActorWorkIdentity, ActorWorkKind, AgentInput, BackendResult, BufferSnapshot,
    WorkKind,
};
use makima_domain::{StoredThinking, ThinkingConfig as DomainThinkingConfig};
use makima_providers::provider::BoxFuture;
use makima_providers::{
    AgentError, ContentBlock, Invocation, ModelSettings, RequestDelivery, Role, StreamResponse,
};
use makima_storage::defaults::SavedDefaults;
use makima_storage::model::read_model;
use makima_storage::session_state::{ParentLink, StateChange, StoredStateRecord, StoredTurnOrigin};
use makima_storage::sessions::{HistorySnapshot, read_prefs};

/// Test entry points that leave a runtime running, as the event loop does
/// once it holds a tab.
impl SpawnCtx {
    pub(in crate::event_loop) fn prepare_runtime(
        &self,
        session: AppSession,
    ) -> color_eyre::Result<PreparedSessionRuntime> {
        self.prepare_runtime_with_provider(session, None)
    }

    pub(in crate::event_loop) fn spawn_runtime_with_provider(
        &self,
        session: AppSession,
        provider: Option<PreparedProvider>,
    ) -> color_eyre::Result<SessionRuntime> {
        let mut runtime = self.spawn_runtime(session, provider)?;
        runtime.activate_deferred();
        Ok(runtime)
    }

    pub(in crate::event_loop) fn spawn_active_runtime(
        &self,
        session: AppSession,
    ) -> color_eyre::Result<SessionRuntime> {
        self.spawn_runtime_with_provider(session, None)
    }
}

impl PreparedSessionRuntime {
    fn snapshot(&self) -> (MakimaId, makima_commands::InvocationTargetId, AgentId) {
        (
            self.app.session_id(),
            self.app.command_target_id(),
            self.prepared.session().root().id(),
        )
    }

    fn activate_replacing(
        mut self,
        startup_model_slot: &ProviderSlot,
        target_lock: Option<SessionLockState>,
    ) -> Result<SessionRuntime, (String, Option<SessionLockState>)> {
        let lock = target_lock.or_else(|| self.take_lease());
        self.publish(startup_model_slot, lock)
    }
}

impl EventLoop<'_> {
    pub(in crate::event_loop) fn submit_text(&mut self, idx: usize, text: String) -> UiReply {
        self.sync_orchestration();
        match self.sessions[idx].submit_text(text)? {
            SubmitOutcome::Started(actions) => {
                self.dispatch(idx, actions);
                Ok(json!("started"))
            }
            SubmitOutcome::Queued => Ok(json!("queued")),
            SubmitOutcome::Rejected(error) => Err(error),
        }
    }
}

fn replace_and_activate(
    current: &mut SessionRuntime,
    prepared: PreparedSessionRuntime,
    model_slot: &ProviderSlot,
) -> Result<SessionRuntime, String> {
    let old = replace_session_runtime(current, prepared, model_slot)?;
    current.activate_deferred();
    Ok(old)
}

/// A preparer for tests, from a blocking one over the resolved model,
/// run off the executor as a real prepare may block.
pub(super) fn sync_preparer(
    prepare: impl Fn(Model) -> Result<PreparedProvider, Arc<str>> + Send + Sync + 'static,
) -> ModelPreparer {
    let prepare = Arc::new(prepare);
    Arc::new(move |id| {
        let prepare = Arc::clone(&prepare);
        Box::pin(async move {
            let model = Model::from_id(id);
            smol::unblock(move || prepare(model))
                .await
                .map_err(ConfigChangeError::ModelPreparation)
        })
    })
}

/// Projects every pending config commit the way the event loop's tick does,
/// so a test that mutates config without running a frame still sees what a
/// running UI would.
fn drain_config_commits(runtime: &mut SessionRuntime) {
    while let Ok(commit) = runtime.config_commits.try_recv() {
        runtime.project_config(&commit);
    }
}

use crate::selection::SelectionZone;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use makima_agent::CompactionOutcome;

use makima_agent::session::options::{
    SessionOptionCategory, SessionOptionDefinition, SessionOptionOwner, SessionOptionValue,
    SessionOptionsSnapshot, YOLO_OPTION_ID,
};

use makima_agent::tools::ToolRegistry;

use makima_agent::tools::offload::{MAX_OFFLOAD_SESSION_BYTES, OffloadBackend, OffloadError};

use makima_agent::{
    AgentId, AgentMode, DoneReason, Envelope, ModeDef, ModeId, SessionMailbox, SubagentInfo,
    TurnId, TurnOutcome,
};

use makima_config::PermissionsConfig;

use makima_lua::BuiltinAction;

use makima_lua::PluginHost;

use makima_lua::agent_autocmd::TURN_END_EVENT;

use makima_providers::model::FastSupport;

use makima_providers::{Effort, ModelCapabilities, TokenUsage};

use ratatui::{Terminal, backend::TestBackend};

use std::{fs, mem, pin::Pin, sync::atomic::AtomicBool};

use tempfile::TempDir;

const OBSERVATION: &str = "failed";

const DISCOVERY_PROVIDER: &str = "tui-discovery";

struct ForwardedCommandBackend;

impl ActorBackend for ForwardedCommandBackend {
    fn run_turn<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: AgentInput,
        _: WorkKind,
    ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(std::future::pending())
    }

    fn run_compact<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async {
            BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
        })
    }
}

fn pending_fast_model(runtime: &SessionRuntime) -> Option<ModelId> {
    let (manager, root) = runtime.handles.manager_and_root();
    manager
        .journal()
        .snapshot()
        .state
        .iter()
        .rev()
        .find_map(|record| match &record.change {
            makima_storage::session_state::StateChange::Config(config)
                if record.agent == Some(root) =>
            {
                Some(config.options.pending_fast_model.clone())
            }
            _ => None,
        })
        .flatten()
}

async fn settled_config(
    actor: &makima_agent::AgentActorHandle,
) -> Arc<makima_agent::EffectiveAgentConfig> {
    actor
        .reserve_prepared_operation(None)
        .unwrap()
        .wait_predecessor()
        .await
        .unwrap()
}

fn model_named(id: &str) -> Model {
    let mut model = crate::components::test_model();
    model.id.id = id.into();
    model
}

fn test_runtime(model: Model) -> SessionRuntime {
    test_runtime_with_id(model, MakimaId::generate())
}

fn test_runtime_with_id(model: Model, id: MakimaId) -> SessionRuntime {
    let mut harness = RuntimeHarness::new();
    let ctx = harness.ctx.as_mut().unwrap();
    ctx.model_slot = ProviderSlot::new(model, Arc::new(StubProvider)).0;
    let mut session = harness.session();
    session.id = id;
    let mut runtime = harness.runtime(session);
    runtime.test_storage = Some(harness._temp_dir);
    runtime
}

struct StubProvider;

impl Provider for StubProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        _tools: &'a serde_json::Value,
        _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
        _opts: makima_providers::ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_providers::AgentError>,
    > {
        Box::pin(std::future::pending())
    }
}

struct FocusedProvider;

/// Tells [`FocusedProvider`] apart from every other test provider.
const FOCUSED_KEY_COUNT: usize = 7;

impl Provider for FocusedProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        _tools: &'a serde_json::Value,
        _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
        _opts: makima_providers::ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_providers::AgentError>,
    > {
        Box::pin(std::future::pending())
    }

    fn key_count(&self) -> usize {
        FOCUSED_KEY_COUNT
    }
}

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const PUMP_TIMEOUT: Duration = Duration::from_secs(30);

/// Makes `storage` resolve to a `GateStore`, so a store call on a thread
/// marked with `ForbidStoreCalls` panics.
pub(super) fn guard_store(storage: &StateDir) {
    let store = Arc::new(GateStore::new(storage.store().unwrap(), |_| Ok(())));
    makima_storage::store::install(storage, store);
}

/// Runs the loop's internal, agent and tick work until {done} holds. The
/// loop's work runs under `ForbidStoreCalls`, as on the real loop thread;
/// {done} is test code and may read the store.
pub(super) fn pump_until(
    event_loop: &mut EventLoop<'_>,
    mut done: impl FnMut(&EventLoop<'_>) -> bool,
) {
    let deadline = Instant::now() + PUMP_TIMEOUT;
    loop {
        let ui = ForbidStoreCalls::on_this_thread();
        while let Ok(event) = event_loop.internal_rx.try_recv() {
            event_loop.handle_internal(event);
        }
        for index in 0..event_loop.sessions.len() {
            while let Some(SessionEvent::Agent(envelope)) =
                event_loop.sessions[index].handles.events.try_next()
            {
                event_loop
                    .handle_wake(Wake::Agent(index, Box::new(envelope)))
                    .unwrap();
            }
        }
        let _ = event_loop.tick();
        drop(ui);
        if done(event_loop) {
            return;
        }
        assert!(Instant::now() < deadline, "event processing timed out");
        std::thread::yield_now();
    }
}

const TEST_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(5);
/// A pid no live process on this machine has.
const FAKE_PID: u32 = u32::MAX - 1;
/// SQLite rebuilds the WAL index from the copied WAL, so a crash snapshot
/// never carries the live process's shared memory.
const WAL_INDEX_SUFFIX: &str = "-shm";

pub(super) type DiscoveredModels = Arc<std::sync::Mutex<Vec<makima_providers::ModelInfo>>>;

/// A registry with the discovery provider, and the models its discovery
/// reports.
pub(super) fn discovery_providers() -> (DiscoveredModels, Arc<ProviderRegistry>) {
    let models = DiscoveredModels::default();
    let providers =
        makima_lua::test_support::offline_registry(DISCOVERY_PROVIDER, Arc::clone(&models));
    (models, providers)
}

fn with_event_loop_runtime_providers(
    providers: &Arc<ProviderRegistry>,
    runtime: impl FnOnce(&mut RuntimeHarness) -> SessionRuntime,
    test: impl FnOnce(&mut EventLoop<'_>),
) {
    let catalog = ModelCatalog::offline(Arc::clone(providers), &ModelPolicy::default());
    run_event_loop(
        RuntimeHarness::with(PermissionsConfig::default(), Arc::clone(providers), catalog),
        runtime,
        test,
    );
}

pub(super) fn with_event_loop(test: impl FnOnce(&mut EventLoop<'_>)) {
    with_event_loop_runtime(|harness| harness.runtime(harness.session()), test);
}

/// Like `with_event_loop`, on a session the store has.
fn with_saved_event_loop(test: impl FnOnce(&mut EventLoop<'_>)) {
    with_event_loop_runtime(
        |harness| harness.runtime(harness.session_with_message()),
        test,
    );
}

/// Like `with_event_loop`, with {providers} as the registry.
pub(super) fn with_event_loop_providers(
    providers: Arc<ProviderRegistry>,
    test: impl FnOnce(&mut EventLoop<'_>),
) {
    let catalog = ModelCatalog::offline(Arc::clone(&providers), &ModelPolicy::default());
    run_event_loop(
        RuntimeHarness::with(PermissionsConfig::default(), providers, catalog),
        |harness| harness.runtime(harness.session()),
        test,
    );
}

fn with_event_loop_runtime(
    runtime: impl FnOnce(&mut RuntimeHarness) -> SessionRuntime,
    test: impl FnOnce(&mut EventLoop<'_>),
) {
    run_event_loop(RuntimeHarness::new(), runtime, test);
}

fn test_tty() -> ratatui::DefaultTerminal {
    let backend = ratatui::backend::CrosstermBackend::new(std::io::stdout());
    Terminal::with_options(
        backend,
        ratatui::TerminalOptions {
            viewport: ratatui::Viewport::Fixed(ratatui::layout::Rect::new(0, 0, 80, 24)),
        },
    )
    .unwrap()
}

fn run_event_loop(
    harness: RuntimeHarness,
    runtime: impl FnOnce(&mut RuntimeHarness) -> SessionRuntime,
    test: impl FnOnce(&mut EventLoop<'_>),
) {
    run_event_loop_with_host(harness, runtime, |event_loop, _| test(event_loop));
}

/// [`run_event_loop`] whose {test} also gets the harness's plugin host.
fn run_event_loop_with_host(
    mut harness: RuntimeHarness,
    runtime: impl FnOnce(&mut RuntimeHarness) -> SessionRuntime,
    test: impl FnOnce(&mut EventLoop<'_>, &PluginHost),
) {
    guard_store(&harness.ctx().storage);
    let runtime = runtime(&mut harness);
    let mut terminal = test_tty();
    let mut event_loop = event_loop_on(&mut harness, runtime, &mut terminal);
    test(&mut event_loop, &harness._host);
    smol::block_on(
        event_loop
            .model_discovery
            .wait_active(TEST_DISCOVERY_TIMEOUT),
    );
    drop(event_loop.model_discovery);
    for runtime in event_loop.sessions.drain(..) {
        release_runtime(runtime);
    }
    harness.ctx = Some(event_loop.ctx);
}

/// An event loop on {runtime} that takes over the harness context.
fn event_loop_on<'t>(
    harness: &mut RuntimeHarness,
    runtime: SessionRuntime,
    terminal: &'t mut DefaultTerminal,
) -> EventLoop<'t> {
    let ctx = harness.ctx.take().unwrap();
    let initial_provider = ctx.model_slot.load().provider.identity();
    let (internal_tx, internal_rx) = flume::unbounded();
    let (warn_tx, warn_rx) = flume::unbounded();
    EventLoop {
        terminal,
        sessions: vec![runtime],
        focused: 0,
        session_picker: false,
        last_focused: None,
        terminal_focused: true,
        notifier: None,
        orchestration: {
            let orchestration = Arc::new(AgentOrchestration::new(ctx.catalog.models()));
            ctx.catalog.attach(&orchestration);
            orchestration
        },
        orchestration_revisions: Vec::new(),
        orchestration_focus: None,
        ctx,
        last_heartbeat: Instant::now(),
        input: InputReader::disconnected(),
        next_wake_source: 0,
        warn_rx,
        warn_tx,
        ui_action_rx: flume::unbounded().1,
        command_rx: flume::unbounded().1,
        provider_change_rx: flume::unbounded().1,
        provider_usage: ProviderUsageCoordinator::new(initial_provider),
        next_status_invalidation: 0,
        pending_status_invalidation: None,
        internal_tx,
        internal_rx,
        model_discovery: Discovery::idle(),
        startup_prepares: Vec::new(),
        retiring: Vec::new(),
        openings: Vec::new(),
        storage: (StoreStatus::Connected, None),
        opening_sessions: HashMap::new(),
        toast_timers: ToastTimers::default(),
        views: PublishedViews::default(),
        reported_blocked_tools: Default::default(),
    }
}

pub(super) fn select_child_chat(event_loop: &mut EventLoop<'_>, child: AgentId, name: &str) {
    let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
    let target = manager.lookup(child).unwrap();
    let history_key = event_loop.orchestration.history_key(&target).unwrap();
    let actor = manager.actor(child).unwrap();
    let config = actor.effective_config().unwrap();
    event_loop.handle_agent(
        0,
        Box::new(Envelope {
            event: AgentEvent::SubagentHistory {
                tool_use_id: history_key.clone(),
                history_epoch: 0,
                conversation_id: None,
                messages: Vec::new(),
            },
            subagent: Some(SubagentInfo {
                agent_id: child,
                parent_agent_id: Some(root),
                parent_tool_use_id: history_key,
                name: name.into(),
                prompt: None,
                model: Some(config.model.id.clone()),
                opts: None,
                cancel: None,
            }),
            identity: None,
        }),
    );
    let app = &mut event_loop.sessions[0].app;
    app.active_chat = app.agent_chat_index[&child];
    event_loop.sync_orchestration();
}

struct RuntimeHarness {
    _temp_dir: TempDir,
    _host: PluginHost,
    ctx: Option<SpawnCtx>,
}

impl RuntimeHarness {
    fn with_permissions_config(permissions_config: PermissionsConfig) -> Self {
        Self::in_dir(tempfile::tempdir().unwrap(), permissions_config)
    }

    fn in_dir(temp_dir: TempDir, permissions_config: PermissionsConfig) -> Self {
        let providers = Arc::new(makima_providers::test_util::offline_ids(&[
            crate::components::TEST_MODEL_PROVIDER,
            "openai",
            "ollama",
        ]));
        Self::with_dir(
            temp_dir,
            permissions_config,
            providers,
            ModelCatalog::default(),
        )
    }

    fn with(
        permissions_config: PermissionsConfig,
        providers: Arc<ProviderRegistry>,
        catalog: ModelCatalog,
    ) -> Self {
        Self::with_dir(
            tempfile::tempdir().unwrap(),
            permissions_config,
            providers,
            catalog,
        )
    }

    fn with_dir(
        temp_dir: TempDir,
        permissions_config: PermissionsConfig,
        providers: Arc<ProviderRegistry>,
        catalog: ModelCatalog,
    ) -> Self {
        let storage = StateDir::from_path(temp_dir.path().to_path_buf());
        let command_registry = makima_commands::CommandRegistry::new();
        let command_runtime = Arc::new(CommandRuntime::new_for_test(
            &[],
            command_registry,
            Arc::new(ModelArgSource::new(
                catalog.models(),
                crate::model_capabilities::test_support::seeded(&[], &[]),
            )),
            Arc::new(ThemeArgSource::new(
                crate::theme::default_provider().clone(),
            )),
        ));
        let model = crate::components::test_model();
        let (model_slot, _provider_change_rx) = ProviderSlot::new(model, Arc::new(StubProvider));
        let permissions = Arc::new(PermissionManager::new(
            permissions_config,
            temp_dir.path().to_path_buf(),
            ProjectConfig::for_project(temp_dir.path()),
            Arc::default(),
        ));
        let host = PluginHost::with_command_registry(
            BUNDLE,
            Arc::new(ToolRegistry::new()),
            command_runtime.registry.clone(),
            false,
            makima_lua::ui_sink::HostUi::Frontend,
        )
        .unwrap();
        let ctx = SpawnCtx {
            initial_model_override: false,
            workspace_cwd: temp_dir.path().to_string_lossy().into_owned(),
            file_write_locks: Arc::new(FileWriteLocks::new()),
            prepare_provider: default_model_preparer(Arc::clone(&providers)),
            providers,
            storage,
            config: AgentConfig::default(),
            ui_config: UiConfig::default(),
            input_history_size: 100,
            permissions,
            timeouts: Timeouts::default(),
            keymap_reader: KeymapReader::empty(),
            hint_reader: HintReader::empty(),
            bar_reader: host.bar_reader(),
            toast_reader: ToastReader::empty(),
            lua_event_handle: host.event_handle(),
            mcp_handle: None,
            mcp_config_errors: McpConfigErrors::new(temp_dir.path().to_path_buf()),
            model_slot,
            catalog,
            model_policy: Arc::new(ModelPolicy::default()),
            session_defaults: SessionDefaults::default(),
            project_config: ProjectConfig::for_project(temp_dir.path()),
            system_prompt: SystemPromptOverride::default(),
            command_runtime,
            model_capabilities: ModelCapabilityCache::new(|_| ModelCapabilities::NONE, || {}),
            trust_question: None,
        };
        Self {
            _temp_dir: temp_dir,
            _host: host,
            ctx: Some(ctx),
        }
    }

    fn new() -> Self {
        Self::with_permissions_config(PermissionsConfig::default())
    }

    fn ctx(&self) -> &SpawnCtx {
        self.ctx.as_ref().unwrap()
    }

    fn session(&self) -> AppSession {
        let cwd = self._temp_dir.path().to_string_lossy();
        AppSession::new(self.ctx().model_slot.load().model.id.clone(), cwd.as_ref())
    }

    /// A new session that is saved as it opens, having a message.
    fn session_with_message(&self) -> AppSession {
        let mut session = self.session();
        session.push_message(Message::user(STARTUP_PROMPT.into()));
        session
    }

    /// A runtime opened on a session the store has.
    fn prepare(&self) -> PreparedSessionRuntime {
        let mut session = self.session();
        session.save(&self.ctx().storage).unwrap();
        self.ctx().prepare_runtime(session).unwrap()
    }

    fn set_startup_yolo(&self) {
        self.ctx().permissions.set_yolo(true);
    }

    fn runtime(&self, session: AppSession) -> SessionRuntime {
        self.ctx().spawn_active_runtime(session).unwrap()
    }

    fn append_fixture(&self, session: &AppSession, guard: SessionPublicationGuard) {
        let saved = AppSession::load(session.id, &self.ctx().storage).unwrap();
        let through = saved
            .state()
            .iter()
            .map(|record| record.seq)
            .chain(saved.agent_revisions().iter().map(|(seq, _)| *seq))
            .max();
        let mut records: Vec<_> = session
            .state()
            .iter()
            .filter(|record| through.is_none_or(|seq| record.seq > seq))
            .map(|record| (record.seq, SessionRecord::State { d: record.clone() }))
            .chain(
                session
                    .agent_revisions()
                    .iter()
                    .filter(|(seq, _)| through.is_none_or(|through| *seq > through))
                    .map(|(seq, record)| {
                        (
                            *seq,
                            SessionRecord::Agent {
                                seq: *seq,
                                d: record.clone(),
                            },
                        )
                    }),
            )
            .collect();
        records.sort_by_key(|(seq, _)| *seq);
        let writer = SessionWriter::open_session(&self.ctx().storage, session).unwrap();
        smol::block_on(writer.append_owned(
            records.into_iter().map(|(_, record)| record).collect(),
            guard,
        ))
        .unwrap();
    }

    fn target_count(&self) -> usize {
        self.ctx().command_runtime.registry.target_count()
    }

    fn persist_runtime(&self, runtime: &mut SessionRuntime) {
        runtime.app.persist_input();
        smol::block_on(runtime.handles.manager_and_root().0.journal().flush()).unwrap();
    }

    fn restart(mut self, mut runtime: SessionRuntime) -> Self {
        self.persist_runtime(&mut runtime);
        release_runtime(runtime);
        self.shutdown_writer();
        let temp_dir = mem::replace(&mut self._temp_dir, tempfile::tempdir().unwrap());
        drop(self);
        Self::in_dir(temp_dir, PermissionsConfig::default())
    }

    fn snapshot_crash(self, runtime: SessionRuntime) -> Self {
        let recovery = tempfile::tempdir().unwrap();
        let lease = session_lock::held(&self.ctx().storage, &runtime.id()).unwrap();
        copy_crash_snapshot(self._temp_dir.path(), recovery.path());
        SqliteStore::open(recovery.path())
            .unwrap()
            .release(&lease)
            .unwrap();
        release_runtime(runtime);
        drop(self);
        Self::in_dir(recovery, PermissionsConfig::default())
    }

    fn shutdown_writer(&mut self) -> StateDir {
        let ctx = self.ctx.take().unwrap();
        let storage = ctx.storage.clone();
        drop(ctx);
        storage
    }
}

fn copy_crash_snapshot(source: &Path, destination: &Path) {
    fs::create_dir_all(destination).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.ends_with(WAL_INDEX_SUFFIX) {
            continue;
        }
        let target = destination.join(&name);
        let file_type = entry.file_type().unwrap();
        if file_type.is_dir() {
            copy_crash_snapshot(&entry.path(), &target);
        } else {
            assert!(file_type.is_file(), "crash snapshot requires regular files");
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Moves the lease this process holds on `id` to a live foreign owner in
/// one step: a release first would let this process's heartbeat reclaim it.
fn hand_lease_to_another_process(storage: &StateDir, id: &MakimaId) {
    assert!(session_lock::held(storage, id).is_some());
    SqliteStore::open(storage.path())
        .unwrap()
        .take_over_lease(&id.to_string(), FAKE_PID)
        .unwrap();
}

fn claim_as_another_process(storage: &StateDir, id: &MakimaId) -> LeaseToken {
    storage
        .store()
        .unwrap()
        .claim(&id.to_string(), FAKE_PID, None)
        .unwrap()
        .expect("foreign claim succeeds")
}

fn stored_payloads(storage: &StateDir, id: &MakimaId) -> Vec<String> {
    storage
        .store()
        .unwrap()
        .load_all(&id.to_string())
        .unwrap()
        .into_iter()
        .map(|record| record.payload)
        .collect()
}

pub(super) fn shutdown_manager(manager: &makima_agent::AgentManagerHandle) {
    let report = smol::block_on(manager.shutdown(RUNTIME_SHUTDOWN_TIMEOUT));
    assert!(report.timed_out.is_empty());
}

pub(super) fn release_runtime(runtime: SessionRuntime) {
    let SessionRuntime {
        handles,
        session_lock,
        test_storage: _storage,
        ..
    } = runtime;
    let manager = handles.manager_and_root().0;
    shutdown_manager(&manager);
    release_lock_state(session_lock).unwrap();
    drop(handles);
}

/// Answers every request at once, reporting the model it was sent.
struct AnsweringProvider {
    requests: flume::Sender<ModelId>,
    usage: TokenUsage,
}

impl Provider for AnsweringProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        _tools: &'a serde_json::Value,
        _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
        _opts: makima_providers::ModelSettings,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> makima_providers::provider::BoxFuture<
        'a,
        Result<makima_providers::StreamResponse, makima_providers::AgentError>,
    > {
        Box::pin(async move {
            self.requests.send(model.id.clone()).unwrap();
            Ok(makima_providers::StreamResponse {
                message: Message {
                    role: makima_providers::Role::Assistant,
                    content: vec![makima_providers::ContentBlock::Text {
                        text: PREPARED_ANSWER.into(),
                    }],
                    ..Message::user(String::new())
                },
                usage: self.usage,
                stop_reason: Some(makima_providers::StopReason::EndTurn),
            })
        })
    }
}

const PREPARED_MODEL: &str = "openai/gpt-5";

const PREPARED_ANSWER: &str = "answered by the prepared provider";

const STARTUP_PROMPT: &str = "sent before the provider was ready";

/// A preparer that reports each start and waits for a release.
fn gated_preparer(
    provider: Arc<dyn Provider>,
) -> (ModelPreparer, flume::Receiver<()>, flume::Sender<()>) {
    let (started_tx, started_rx) = flume::unbounded();
    let (release_tx, release_rx) = flume::unbounded::<()>();
    let prepare: ModelPreparer = Arc::new(move |id| {
        let started_tx = started_tx.clone();
        let release_rx = release_rx.clone();
        let provider = Arc::clone(&provider);
        Box::pin(async move {
            started_tx.send_async(()).await.unwrap();
            release_rx.recv_async().await.unwrap();
            Ok(PreparedProvider {
                model: Model::from_id(id),
                provider,
            })
        })
    });
    (prepare, started_rx, release_tx)
}
