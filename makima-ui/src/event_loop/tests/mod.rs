use crate::BUNDLE;

use super::commands::live_session_row;
use super::input::route_terminal_lifecycle;
use super::notify::{PendingCompletion, select_notification};
use super::runtime::install_runtime;
use super::*;
use makima_config::env::ClientEnv;
use makima_lua::session_control::{
    CONFIG_EXPIRED_ERR, SessionControl, checkpoint_deadline, prepare_config_change,
    reserve_config_change,
};
use std::future::pending;
use std::io;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use crossterm::event::{Event, MouseButton, MouseEvent as CtMouseEvent, MouseEventKind};
use flume::RecvTimeoutError;
use futures_lite::future::or;
use makima_agent::actor::{ConfigChange, ConfigCommit};
use makima_agent::config_change::ConfigChangeError;
use makima_agent::session::SessionPersistence;
use makima_agent::session::coordinator::publication_claim;
use makima_agent::session::options::{DISABLED_VALUE, ENABLED_VALUE, WORKFLOW_OPTION_ID};
use makima_agent::test_util::{ForbidStoreCalls, GateCall, GateStore, poll_until};
use makima_commands::{BuiltinOperation, CommandError, HostRequest, HostResponse};
use makima_lua::orchestration::{OrchestrationServices, PinnedCommandTarget, TrustedTarget};
use makima_lua::session_snapshot::{STATUS_IDLE, STATUS_WORKING};
use makima_lua::test_support::worker_on;
use makima_lua::{
    CommandEvent, CommandNews, CommandOutcome, ConfigureChange, OpenParams, OpenReason,
    OpenSession, RewindResult, SessionClient, SessionRequest, SessionServices, SessionSource,
    UiReply,
};
use makima_providers::{Message, ModelId, PreparedProvider};
use makima_storage::StateDir;
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::session_lock::SessionPublicationGuard;
use makima_storage::store::{SqliteStore, Store, StoreError};
use serde_json::json;
use std::sync::Mutex;

use crate::AppSession;
use crate::agent::live::LiveSession;
use crate::agent::shared_queue::QueueItem;
use crate::app::outbox::Outbox;
use crate::app::{EMPTY_PROMPT_ERR, Notification, Phase, SubmitOutcome};
use crate::components::{SessionReplacementKind, Status};
use makima_agent::AgentConfig;
use makima_agent::context::root_context;
use makima_agent::headless::default_model_preparer;
use makima_agent::permissions::PermissionAnswer;
use makima_agent::permissions::PermissionManager;
use makima_agent::session::coordinator::ModelPreparer;
use makima_agent::session::writer::SessionWriter;
use makima_agent::tools::offload::OffloadStore;
use makima_agent::{AgentRef, CancelToken};
use makima_config::ProjectConfig;
use makima_config::UiConfig;
use makima_config::project::TrustQuestion;
use makima_domain::ModelPolicy;
use makima_domain::id::SessionRef;
use makima_lua::orchestration::ModelCatalog;
use makima_lua::provider_usage::ProviderSlot;
use makima_lua::session_host::{HostCtx, SessionHost};
use makima_lua::{
    HintReader, HostEnd, KeymapReader, Loopback, LuaPort, McpReader, StorageState, ToastReader,
    UiAction, WorkerNotice,
};
use makima_providers::provider::Provider;
use makima_providers::{Model, ProviderRegistry};
use makima_storage::StorageError;
use makima_storage::session_lock;
use makima_storage::sessions::{SESSIONS_DIR, SessionRecord};
use makima_storage::store::StoreStatus;

use crate::command_runtime::CommandRuntime;
use crate::workers::WorkerLink;

mod agent_tabs;
mod bars;
mod btw;
mod calls;
mod commands;
mod config;
mod discovery;
mod focus;
mod handoff;
mod input;
mod input_history;
mod lock;
mod models;
mod notify;
mod runtime;
mod sessions;
mod storage;
#[cfg(target_os = "linux")]
mod streaming_perf;
mod targets;
mod turns;
mod views;
mod windows;
mod workers;
use futures_lite::future::poll_once;
use makima_agent::actor::{
    ActorError, ActorHistory, ConfigPatch, TurnContext, TurnOrigin, TurnProvenance,
};
use makima_agent::manager::{AgentMetadata, ResidentAgent};
use makima_agent::{
    ActorBackend, ActorWorkIdentity, ActorWorkKind, AgentInput, BackendResult, WorkKind,
};
use makima_domain::{StoredThinking, ThinkingConfig as DomainThinkingConfig};
use makima_providers::provider::BoxFuture;
use makima_providers::{
    AgentError, ContentBlock, Invocation, ModelSettings, RequestDelivery, Role, StreamResponse,
};
use makima_storage::defaults::{DefaultsStore, SavedDefaults};
use makima_storage::model::read_model;
use makima_storage::session_state::{ParentLink, StateChange, StoredStateRecord, StoredTurnOrigin};
use makima_storage::sessions::{HistorySnapshot, read_prefs};

const NO_FIXTURE: &str = "the tab's worker is a real process";

/// Reads like the worker's session, for tests that look past the client.
impl Deref for SessionRuntime {
    type Target = LiveSession;

    fn deref(&self) -> &LiveSession {
        &self.handles.live
    }
}

/// The worker's side of a [`TabCtx`], for tests that look past the client.
#[derive(Clone)]
pub(super) struct WorkerFixture {
    host: SessionHost,
    /// What {host} prepares models with, for tests to replace.
    preparer: Arc<Mutex<ModelPreparer>>,
}

/// What the worker opens sessions with.
impl Deref for TabCtx {
    type Target = HostCtx;

    fn deref(&self) -> &HostCtx {
        self.host().ctx_for_test()
    }
}

/// Test entry points that leave a runtime running, as the event loop does
/// once it holds a tab.
impl TabCtx {
    fn worker_fixture(&self) -> &WorkerFixture {
        self.fixture.as_ref().expect(NO_FIXTURE)
    }

    pub(in crate::event_loop) fn host(&self) -> &SessionHost {
        &self.worker_fixture().host
    }

    fn set_host(&mut self, host: SessionHost) {
        self.fixture.as_mut().expect(NO_FIXTURE).host = host;
    }

    fn preparer(&self) -> &Mutex<ModelPreparer> {
        &self.worker_fixture().preparer
    }

    pub(in crate::event_loop) fn spawn_runtime(
        &self,
        session: AppSession,
        provider: Option<PreparedProvider>,
    ) -> color_eyre::Result<SessionRuntime> {
        let opened = self
            .host()
            .open_seed_for_test(session, provider)
            .map_err(|refusal| eyre!(refusal.message))?;
        let attached = smol::block_on(self.clone().attach(opened));
        Ok(*attached.map_err(|refusal| eyre!(refusal.message))?)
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

impl EventLoop<'_> {
    /// Has every tab hear what came, as a turn of the loop does, and shows none of what happened yet.
    pub(in crate::event_loop) fn hear_unshown(&mut self) {
        for runtime in &mut self.sessions {
            runtime.app.hear_unshown();
        }
    }

    /// Has the worker know the agent that the user looks at, as it would from
    /// the views of the next frame.
    pub(in crate::event_loop) fn sync_orchestration(&mut self) {
        self.hear_unshown();
        let selected = live_agent(self, self.focused);
        self.ctx.orchestration.select(selected);
        self.sync_plan_forms();
    }

    /// Opens sessions with the tools and modes of {events} from now on.
    pub(in crate::event_loop) fn use_plugins_of(&mut self, events: makima_lua::EventHandle) {
        let ctx = HostCtx {
            events: events.clone(),
            ..self.ctx.host().ctx_for_test().clone()
        };
        self.ctx.set_host(SessionHost::for_test(ctx));
        self.ctx.lua_event_handle = port_on(&self.ctx, events);
        self.own = same_worker(&self.ctx);
    }

    /// Returns once every worker has what the loop and its tabs called on it so far, and each tab
    /// has all that happened in its session by then.
    pub(in crate::event_loop) fn settle_calls(&self) {
        settle(&self.ctx.lua_event_handle);
        for runtime in &self.sessions {
            settle(&runtime.app.lua_event_handle);
            catch_up(runtime);
        }
    }

    pub(in crate::event_loop) fn submit_text(&mut self, idx: usize, text: String) -> UiReply {
        self.sync_orchestration();
        match self.sessions[idx].submit_text(text)? {
            SubmitOutcome::Started => Ok(json!("started")),
            SubmitOutcome::Queued => Ok(json!("queued")),
            SubmitOutcome::Rejected(error) => Err(error),
        }
    }
}

/// The session as {runtime} has it now. A seed from before it opened would
/// number its records again and leave a log that no longer loads.
fn current_seed(runtime: &SessionRuntime) -> AppSession {
    runtime.app.typed_journal().to_session()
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

/// Follows the root's configuration the way the event loop's tick does,
/// so a test that mutates config without running a frame still sees what a
/// running UI would.
fn follow_config(runtime: &mut SessionRuntime) {
    catch_up(runtime);
    runtime.app.hear_unshown();
    let _ = runtime.follow_config();
}

use crate::selection::SelectionZone;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use makima_agent::CompactionOutcome;

use makima_agent::session::options::{
    SessionOptionCategory, SessionOptionDefinition, SessionOptionOwner, SessionOptionValue,
    SessionOptionsSnapshot, YOLO_OPTION_ID,
};

use makima_agent::tools::ToolRegistry;

use makima_agent::tools::offload::{OffloadBackend, OffloadError};

use makima_agent::{
    AgentId, AgentMode, DoneReason, Envelope, ModeDef, ModeId, SubagentInfo, TurnId, TurnOutcome,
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
    harness.start_on(model);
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
pub(super) const SESSION_OP_TIMEOUT: Duration = Duration::from_secs(30);

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const PUMP_TIMEOUT: Duration = Duration::from_secs(30);

/// Has the loop hear how the worker's store is, once that changed.
pub(super) fn follow_store(event_loop: &mut EventLoop<'_>) {
    let state = event_loop.ctx.host().storage_for_test();
    let StorageState {
        disconnected_since_ms,
        refusal,
    } = &*state;
    let status = disconnected_since_ms.map_or(StoreStatus::Connected, |since_ms| {
        StoreStatus::Disconnected { since_ms }
    });
    let is_news = {
        let worker = event_loop.sessions[event_loop.focused].ctx.worker.state();
        (status, refusal) != (worker.storage, &worker.refusal)
    };
    if is_news {
        event_loop.render_in(
            event_loop.focused,
            UiAction::Storage(StorageState::clone(&state)),
        );
    }
}

/// Puts {runtime} in tab {idx} as an opened session in place of that one's.
pub(super) fn replace_runtime(event_loop: &mut EventLoop<'_>, idx: usize, runtime: SessionRuntime) {
    let old = install_runtime(&mut event_loop.sessions[idx], runtime);
    event_loop.finish_replacement(idx, old, None).unwrap();
}

/// Puts {seed} in place of {current}, whose session it is, as after a worker
/// that died.
pub(super) fn reopen(ctx: &TabCtx, current: &mut SessionRuntime, seed: AppSession) {
    ctx.host().release_for_test(seed.id);
    let opened = ctx.host().open_seed_for_test(seed, None).unwrap();
    let attached = smol::block_on(ctx.clone().attach(opened));
    let runtime = *attached.map_err(|refusal| refusal.message).unwrap();
    drop(install_runtime(current, runtime));
    current.activate_deferred();
}

/// A blank session that is saved nowhere.
pub(super) fn blank(event_loop: &EventLoop<'_>) -> AppSession {
    let ctx = &event_loop.ctx;
    AppSession::new(ctx.model_slot.load().model.id.clone(), &ctx.workspace_cwd)
}

/// Shows a blank session in a tab of its own.
pub(super) fn push_blank(event_loop: &mut EventLoop<'_>) -> usize {
    let runtime = event_loop
        .ctx
        .spawn_runtime(blank(event_loop), None)
        .unwrap();
    event_loop.push_runtime(runtime)
}

/// Opens the stored session {id}.
pub(super) fn stored(id: MakimaId) -> OpenParams {
    OpenParams {
        session: OpenSession::Stored { id },
        reason: OpenReason::Tab,
        in_place_of: None,
        beside: None,
        previous: None,
    }
}

/// The selected agent of session {idx}, while it runs.
pub(super) fn live_agent(event_loop: &EventLoop<'_>, idx: usize) -> Option<AgentRef> {
    let runtime = &event_loop.sessions[idx];
    runtime.live_agent(runtime.app.selected_agent_id())
}

/// Returns once the worker behind {port} has every call made on it so far, or is gone.
pub(super) fn settle(port: &LuaPort) {
    if let Some(synced) = port.sync() {
        let answer = synced.recv_timeout(HANG_GUARD);
        assert!(
            answer != Err(RecvTimeoutError::Timeout),
            "the worker never took the calls"
        );
    }
}

/// Returns once the client of {runtime} has all that happened in its session so far.
pub(super) fn catch_up(runtime: &SessionRuntime) {
    let answer = runtime.handles.events.sync().recv_timeout(HANG_GUARD);
    assert!(
        answer != Err(RecvTimeoutError::Timeout),
        "the session never caught up"
    );
}

/// The next notice that the worker of the focused tab tells, past whatever else it tells.
pub(super) fn next_worker_notice(event_loop: &EventLoop<'_>) -> WorkerNotice {
    let actions = &event_loop.sessions[event_loop.focused].ctx.worker.actions;
    loop {
        let told = actions.recv_timeout(PUMP_TIMEOUT);
        if let UiAction::WorkerNotice(notice) = told.expect("the worker told no notice") {
            return notice;
        }
    }
}

/// {ctx}'s sessions behind the plugin host of {events}.
pub(super) fn port_on(ctx: &TabCtx, events: makima_lua::EventHandle) -> LuaPort {
    makima_lua::test_support::port_on(events, ctx.host().clone())
}

/// Limits the agents of session {idx} to {policy}.
pub(super) fn limit_models(event_loop: &EventLoop<'_>, idx: usize, policy: Arc<ModelPolicy>) {
    let id = event_loop.sessions[idx].id();
    event_loop.ctx.host().set_model_policy_for_test(id, policy);
}

/// The right to write {runtime}'s session.
pub(super) fn lease_guard(runtime: &SessionRuntime) -> SessionPublicationGuard {
    runtime
        .host
        .with_runtime(runtime.id(), |live| {
            live.session_lock.as_ref()?.publication_guard()
        })
        .flatten()
        .expect("the host holds the lease")
}

/// A session of {event_loop}'s worker on {model}.
pub(super) fn runtime_on(event_loop: &EventLoop<'_>, model: Model) -> SessionRuntime {
    let ctx = &event_loop.ctx;
    let session = AppSession::new(model.id.clone(), &ctx.workspace_cwd);
    let provider = PreparedProvider {
        model,
        provider: Arc::new(StubProvider),
    };
    ctx.spawn_runtime_with_provider(session, Some(provider))
        .unwrap()
}

/// What the worker tells the user in whatever tab is focused.
pub(super) fn worker_warning(text: &str) -> Wake {
    Wake::Ui(
        0,
        UiAction::WorkerNotice(WorkerNotice {
            session_id: None,
            level: makima_lua::NoticeLevel::Warn.into(),
            text: text.into(),
        }),
    )
}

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
        follow_store(event_loop);
        let _ = event_loop.tick();
        drop(ui);
        if done(event_loop) {
            return;
        }
        assert!(Instant::now() < deadline, "event processing timed out");
        std::thread::yield_now();
    }
}

/// A key waits for the worker's answer to a stop only for one turn.
pub(super) fn stop_heard(event_loop: &EventLoop<'_>) -> bool {
    let app = &event_loop.sessions[0].app;
    app.selected_agent_id()
        .is_none_or(|agent| !app.is_stopping(agent))
}

/// A pid no live process on this machine has.
const FAKE_PID: u32 = u32::MAX - 1;
/// SQLite rebuilds the WAL index from the copied WAL, so a crash snapshot
/// never carries the live process's shared memory.
const WAL_INDEX_SUFFIX: &str = "-shm";

fn with_event_loop_runtime_providers(
    providers: &Arc<ProviderRegistry>,
    runtime: impl FnOnce(&mut RuntimeHarness) -> SessionRuntime,
    test: impl FnOnce(&mut EventLoop<'_>),
) {
    run_event_loop(
        RuntimeHarness::with(PermissionsConfig::default(), Arc::clone(providers)),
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
    run_event_loop(
        RuntimeHarness::with(PermissionsConfig::default(), providers),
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
    for runtime in event_loop.sessions.drain(..) {
        release_runtime(runtime);
    }
    harness.ctx = Some(event_loop.ctx);
}

/// Hands every tab the one worker of {ctx}, which tests can look into.
pub(super) fn start_same_worker(ctx: &TabCtx) -> StartWorker {
    let ctx = Mutex::new(ctx.clone());
    Arc::new(move |_| Ok((ctx.lock().unwrap().clone(), no_greeting())))
}

/// The host that every tab of makima's own gets.
pub(super) fn same_worker(ctx: &TabCtx) -> OwnWorker {
    OwnWorker::new(start_same_worker(ctx), Some(ctx.clone()))
}

pub(super) fn no_greeting() -> Greeting {
    Greeting {
        needs_login: false,
        notice: None,
        warnings: Vec::new(),
    }
}

/// An event loop on {runtime} that takes over the harness context.
fn event_loop_on<'t>(
    harness: &mut RuntimeHarness,
    runtime: SessionRuntime,
    terminal: &'t mut DefaultTerminal,
) -> EventLoop<'t> {
    let ctx = harness.ctx.take().unwrap();
    let (internal_tx, internal_rx) = flume::unbounded();
    EventLoop {
        terminal,
        stop: StopRequest::default(),
        sessions: vec![runtime],
        focused: 0,
        session_picker: false,
        last_focused: None,
        terminal_focused: true,
        notifier: None,
        own: same_worker(&ctx),
        elsewhere: None,
        ctx,
        input: InputReader::disconnected(),
        next_wake_source: 0,
        internal_tx,
        internal_rx,
        opening_sessions: HashMap::new(),
        views: PublishedViews::default(),
        shown_notices: ShownNotices::default(),
        reloaded: Reloaded::default(),
        starting: None,
        leaving_by: None,
    }
}

pub(super) fn select_child_chat(event_loop: &mut EventLoop<'_>, child: AgentId, name: &str) {
    let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
    let target = manager.lookup(child).unwrap();
    let history_key = event_loop.ctx.orchestration.history_key(&target).unwrap();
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
            }),
            identity: None,
        }),
    );
    let app = &mut event_loop.sessions[0].app;
    app.active_chat = app.agent_chat_index[&child];
    event_loop.sync_orchestration();
}

/// What the worker of session {idx} changes it with.
fn session_control(event_loop: &EventLoop<'_>, idx: usize, port: &LuaPort) -> SessionControl {
    let ctx = &event_loop.ctx;
    let runtime = &event_loop.sessions[idx];
    SessionControl {
        coordinator: runtime.coordinator.clone(),
        orchestration: Arc::clone(&event_loop.ctx.orchestration),
        prepare_model: Arc::clone(&ctx.prepare_provider),
        providers: Arc::clone(&ctx.providers),
        model_policy: Arc::clone(&ctx.model_policy),
        modes: port.host_for_test().mode_registry(),
        storage: ctx.storage.clone(),
        mcp: ctx.mcp_handle.clone(),
        lifetime: CancelToken::none(),
        events: runtime.handles.session.agent_sender().downgrade(),
        linked: ctx.linked.clone(),
        checkpoint_deadline: checkpoint_deadline(),
    }
}

fn session_source(runtime: &SessionRuntime, services: SessionServices) -> SessionSource {
    let session = &runtime.handles.session;
    SessionSource::new(session.root().clone(), &session.events).with_services(services)
}

/// Moves session {idx} behind {port}, as if it had been opened there.
pub(super) fn open_on(event_loop: &mut EventLoop<'_>, idx: usize, port: &LuaPort) {
    let services = SessionServices {
        control: Some(session_control(event_loop, idx, port)),
        ..SessionServices::default()
    };
    let runtime = &mut event_loop.sessions[idx];
    port.serve_for_test(runtime.id().to_string(), session_source(runtime, services));
    settle(port);
    runtime.app.lua_event_handle = port.clone();
}

/// Has a new client of {port} show session {idx}, in place of the one that
/// did. {adapt} changes how its worker goes about it.
pub(super) fn connect(
    event_loop: &mut EventLoop<'_>,
    idx: usize,
    port: &LuaPort,
    adapt: impl FnOnce(&mut SessionControl),
) {
    let client = open_client(event_loop, idx, port, adapt);
    let runtime = &mut event_loop.sessions[idx];
    show_client(runtime, client);
    runtime.app.lua_event_handle = port.clone();
}

/// Drops the client that {runtime} had.
pub(super) fn show_client(runtime: &mut SessionRuntime, client: SessionClient) {
    runtime.handles.events = client;
    let outbox = Outbox::of(&runtime.handles.events);
    runtime.handles.apply_to_app(&mut runtime.app, outbox);
}

pub(super) fn open_client(
    event_loop: &EventLoop<'_>,
    idx: usize,
    port: &LuaPort,
    adapt: impl FnOnce(&mut SessionControl),
) -> SessionClient {
    let mut control = session_control(event_loop, idx, port);
    adapt(&mut control);
    let runtime = &event_loop.sessions[idx];
    let session = &runtime.handles.session;
    let services = SessionServices {
        mailbox: Some(session.mailbox().clone()),
        config: session.template().config.clone(),
        answers: session.answers.clone(),
        permissions: Some(Arc::clone(&session.permissions)),
        control: Some(control),
        commands: Some(runtime.commands.clone()),
        models: Some(event_loop.ctx.catalog.clone()),
        ended: Some(runtime.ended.clone()),
        ..SessionServices::default()
    };
    let source = session_source(runtime, services);
    let opened = port.open_for_test(runtime.id().to_string(), source);
    smol::block_on(opened).unwrap()
}

/// Runs {text} on the selected agent of session {idx} as its user would, and
/// shows what comes of it.
pub(super) fn run_command(
    event_loop: &mut EventLoop<'_>,
    idx: usize,
    text: &str,
) -> Result<CommandOutcome, String> {
    start_command(event_loop, idx, text);
    command_outcome(event_loop, idx)
}

pub(super) fn start_command(event_loop: &mut EventLoop<'_>, idx: usize, text: &str) {
    let action = Action::RunCommand {
        text: text.into(),
        images: Vec::new(),
    };
    event_loop.dispatch(idx, vec![action]);
}

pub(super) fn command_outcome(
    event_loop: &mut EventLoop<'_>,
    idx: usize,
) -> Result<CommandOutcome, String> {
    let deadline = Instant::now() + PUMP_TIMEOUT;
    loop {
        // What the command changed is told before or after it, and is for [`next_command_event`].
        event_loop.sessions[idx].app.hear_lines();
        let outcome = event_loop.sessions[idx].app.next_ran();
        // Every event from before the outcome is there by now.
        while let Some(event) = pump_command(event_loop, idx) {
            keep_or_handle(event_loop, idx, event);
        }
        if let Some(outcome) = outcome {
            return outcome;
        }
        std::thread::yield_now();
        assert!(Instant::now() < deadline, "nothing came of the command");
    }
}

/// What a command changed is for [`next_command_event`].
fn keep_or_handle(event_loop: &mut EventLoop<'_>, idx: usize, event: CommandEvent) {
    match event {
        CommandEvent::News(_) => event_loop.sessions[idx].app.told_later().push_back(event),
        event => event_loop.handle_command(idx, event),
    }
}

/// What comes next of work off the loop. An answer of a worker gets there once its tab heard it.
pub(super) fn next_internal(event_loop: &mut EventLoop<'_>) -> InternalEvent {
    let deadline = Instant::now() + PUMP_TIMEOUT;
    loop {
        if let Ok(event) = event_loop.internal_rx.try_recv() {
            return event;
        }
        for idx in 0..event_loop.sessions.len() {
            while let Some(event) = next_told(event_loop, idx) {
                keep_or_handle(event_loop, idx, event);
            }
        }
        assert!(
            Instant::now() < deadline,
            "no work off the loop came to its end"
        );
        std::thread::yield_now();
    }
}

/// As [`next_internal`], for a session that no loop has.
pub(super) fn next_of(
    runtime: &mut SessionRuntime,
    internal_rx: &flume::Receiver<InternalEvent>,
) -> InternalEvent {
    let deadline = Instant::now() + PUMP_TIMEOUT;
    loop {
        if let Ok(event) = internal_rx.try_recv() {
            return event;
        }
        runtime.app.hear_lines();
        assert!(Instant::now() < deadline, "nothing came of the request");
        std::thread::yield_now();
    }
}

/// What came while [`command_outcome`] waited.
fn parked_news(event_loop: &mut EventLoop<'_>, idx: usize) -> Option<CommandEvent> {
    event_loop.sessions[idx].app.told_later().pop_front()
}

/// Shows what session {idx} was told of its commands by now.
pub(super) fn show_command_news(event_loop: &mut EventLoop<'_>, idx: usize) {
    while let Some(event) = parked_news(event_loop, idx).or_else(|| pump_command(event_loop, idx)) {
        event_loop.handle_command(idx, event);
    }
}

/// Shows all that session {idx} hears up to the next news of its commands.
fn pump_command(event_loop: &mut EventLoop<'_>, idx: usize) -> Option<CommandEvent> {
    while let Ok(event) = event_loop.internal_rx.try_recv() {
        event_loop.handle_internal(event);
    }
    next_told(event_loop, idx)
}

/// Goes on as the loop does, up to the next that is of a command.
fn next_told(event_loop: &mut EventLoop<'_>, idx: usize) -> Option<CommandEvent> {
    loop {
        event_loop.sessions[idx].app.hear_lines();
        event_loop.sessions[idx].app.take_late_answers();
        event_loop.settle_approval(idx);
        match event_loop.sessions[idx].app.take_for_loop()? {
            ForLoop::Command(event) => return Some(event),
            ForLoop::Event(envelope) => event_loop.handle_agent(idx, envelope),
            ForLoop::Resumed => event_loop.sessions[idx].app.resume_session(),
        }
    }
}

/// The next thing session {idx} hears of its commands, not yet shown.
/// Everything before it is.
pub(super) fn next_command_event(event_loop: &mut EventLoop<'_>, idx: usize) -> CommandEvent {
    let deadline = Instant::now() + PUMP_TIMEOUT;
    loop {
        let parked = parked_news(event_loop, idx);
        if let Some(event) = parked.or_else(|| pump_command(event_loop, idx)) {
            return event;
        }
        assert!(Instant::now() < deadline, "nothing came of the command");
        std::thread::yield_now();
    }
}

pub(super) const PROBE_COMMAND: &str = "/probe-host";

/// A command that waits for the test before it does the one thing it is for.
pub(super) struct Probe {
    entered: flume::Receiver<()>,
    release: flume::Sender<()>,
    pub(super) response: flume::Receiver<Result<HostResponse, CommandError>>,
    producer: makima_commands::Producer,
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.producer.remove();
    }
}

impl Probe {
    /// Returns once the command runs, pinned to its agent.
    pub(super) fn entered(&self) {
        self.entered.recv_timeout(HANG_GUARD).unwrap();
    }

    pub(super) fn release(&self) {
        self.release.send(()).unwrap();
    }
}

#[derive(Clone)]
pub(super) enum ProbeFor {
    Host(HostRequest),
    Turn(makima_commands::AgentTurn),
}

struct ProbeBehavior {
    act: ProbeFor,
    entered: flume::Sender<()>,
    released: flume::Receiver<()>,
    response: flume::Sender<Result<HostResponse, CommandError>>,
}

impl makima_commands::CommandBehavior for ProbeBehavior {
    fn execute(
        &self,
        invocation: makima_commands::CommandInvocation,
    ) -> makima_commands::CommandFuture<Result<makima_commands::CommandOutcome, CommandError>> {
        let (act, response) = (self.act.clone(), self.response.clone());
        let (entered, released) = (self.entered.clone(), self.released.clone());
        Box::pin(async move {
            let _ = entered.send(());
            let _ = released.recv_async().await;
            match act {
                ProbeFor::Host(request) => {
                    let answer = invocation.host_request(request).await;
                    let _ = response.send(answer.clone());
                    answer.map(|_| makima_commands::CommandOutcome::Completed)
                }
                ProbeFor::Turn(turn) => Ok(makima_commands::CommandOutcome::AgentTurn(turn)),
            }
        })
    }
}

/// Registers [`PROBE_COMMAND`].
pub(super) fn probe(event_loop: &EventLoop<'_>, act: ProbeFor) -> Probe {
    let (entered_tx, entered) = flume::unbounded();
    let (release, released) = flume::unbounded();
    let (response_tx, response) = flume::unbounded();
    let registry = &event_loop.ctx.command_runtime.registry;
    let producer = registry.create_producer(makima_commands::ProducerPrecedence::Application);
    producer
        .replace(vec![makima_commands::Registration {
            spec: makima_commands::CommandSpec {
                name: PROBE_COMMAND.into(),
                aliases: Arc::from([]),
                arguments: makima_commands::CommandArguments::raw(false),
                docs: makima_commands::CommandDocs {
                    summary: PROBE_COMMAND.into(),
                    argument_hint: None,
                },
                required_capabilities: makima_commands::TargetCapabilities::NONE,
            },
            behavior: Arc::new(ProbeBehavior {
                act,
                entered: entered_tx,
                released,
                response: response_tx,
            }),
            argument_completions: Vec::new(),
        }])
        .unwrap();
    Probe {
        entered,
        release,
        response,
        producer,
    }
}

/// What {ctx} prepares models with now.
pub(super) fn preparer(ctx: &TabCtx) -> ModelPreparer {
    Arc::clone(&*ctx.preparer().lock().unwrap())
}

/// Prepares models with {prepare} from now on, also for sessions that are
/// open already.
pub(super) fn set_preparer(ctx: &TabCtx, prepare: ModelPreparer) {
    *ctx.preparer().lock().unwrap() = prepare;
}

struct RuntimeHarness {
    _temp_dir: TempDir,
    _host: PluginHost,
    /// The worker that the host's sessions began with. Once it goes, they end, also when the tabs
    /// reach another one meanwhile.
    _first_worker: LuaPort,
    ctx: Option<TabCtx>,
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
        Self::with_dir(temp_dir, permissions_config, providers)
    }

    fn with(permissions_config: PermissionsConfig, providers: Arc<ProviderRegistry>) -> Self {
        Self::with_dir(tempfile::tempdir().unwrap(), permissions_config, providers)
    }

    fn with_dir(
        temp_dir: TempDir,
        permissions_config: PermissionsConfig,
        providers: Arc<ProviderRegistry>,
    ) -> Self {
        let model_policy = Arc::new(ModelPolicy::default());
        let catalog = ModelCatalog::new(Arc::clone(&providers), Arc::clone(&model_policy));
        let storage = StateDir::from_path(temp_dir.path().to_path_buf());
        let command_registry = makima_commands::CommandRegistry::new();
        let command_runtime = Arc::new(CommandRuntime::with_standard(
            &[],
            command_registry,
            crate::theme::default_provider().clone(),
        ));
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
        let preparer = Arc::new(Mutex::new(default_model_preparer(Arc::clone(&providers))));
        let sessions = SessionHost::for_test(HostCtx {
            prepare_provider: Arc::new({
                let preparer = Arc::clone(&preparer);
                move |model| {
                    let prepare = Arc::clone(&*preparer.lock().unwrap());
                    prepare(model)
                }
            }),
            storage,
            permissions,
            commands: command_runtime.registry.clone(),
            ..HostCtx::for_test(
                host.event_handle(),
                temp_dir.path(),
                PreparedProvider {
                    model: crate::components::test_model(),
                    provider: Arc::new(StubProvider),
                },
                providers,
                catalog,
            )
        });
        let (first_worker, told) = worker_on(host.event_handle(), sessions.clone());
        let ctx = TabCtx {
            config: AgentConfig::default(),
            ui_config: UiConfig::default(),
            env: ClientEnv::default(),
            input_history_size: 100,
            keymap_reader: KeymapReader::empty(),
            hint_reader: HintReader::empty(),
            bar_reader: host.bar_reader(),
            toast_reader: ToastReader::empty(),
            mcp_reader: McpReader::default(),
            lua_event_handle: first_worker.clone(),
            model_policy,
            command_runtime,
            trust_question: None,
            worker: WorkerLink::unattached(told),
            fixture: Some(WorkerFixture {
                host: sessions,
                preparer,
            }),
        };
        Self {
            _temp_dir: temp_dir,
            _host: host,
            _first_worker: first_worker,
            ctx: Some(ctx),
        }
    }

    fn new() -> Self {
        Self::with_permissions_config(PermissionsConfig::default())
    }

    fn ctx(&self) -> &TabCtx {
        self.ctx.as_ref().unwrap()
    }

    /// Goes on with a worker that opens sessions as {change} says. It has none
    /// open yet.
    fn change_host(&mut self, change: impl FnOnce(&mut HostCtx)) {
        let ctx = self.ctx.as_mut().unwrap();
        let mut host = ctx.host().ctx_for_test().clone();
        change(&mut host);
        let events = host.events.clone();
        ctx.set_host(SessionHost::for_test(host));
        let (port, told) = worker_on(events, ctx.host().clone());
        ctx.lua_event_handle = port.clone();
        ctx.worker = WorkerLink::unattached(told);
        self._first_worker = port;
    }

    /// Has the tabs reach the worker over the loopback, for as long as that
    /// lives.
    fn connect_loopback(&mut self) -> Loopback {
        let ctx = self.ctx.as_mut().unwrap();
        let end = HostEnd::from(&self._host).with_sessions(ctx.host().clone());
        let loopback = Loopback::spawn(end).unwrap();
        ctx.lua_event_handle = loopback.port();
        loopback
    }

    /// Goes on with a worker whose new sessions start on {model}.
    fn start_on(&mut self, model: Model) {
        self.change_host(|ctx| {
            ctx.model_slot = ProviderSlot::new(model, Arc::new(StubProvider)).0;
        });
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

    fn persist_runtime(&self, runtime: &mut SessionRuntime) {
        runtime.app.persist_input();
        catch_up(runtime);
        smol::block_on(runtime.manager_and_root().0.journal().flush()).unwrap();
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

pub(super) fn shutdown_manager(manager: &makima_agent::AgentManagerHandle) {
    let report = smol::block_on(manager.shutdown(RUNTIME_SHUTDOWN_TIMEOUT));
    assert!(report.timed_out.is_empty());
}

pub(super) fn release_runtime(runtime: SessionRuntime) {
    let (id, host) = (runtime.id(), runtime.host.clone());
    shutdown_manager(&runtime.manager_and_root().0);
    host.release_for_test(id);
}

pub(super) async fn bounded_session_op<T, F>(op: F, timeout: Duration) -> Result<T, String>
where
    F: Future<Output = Result<T, String>>,
{
    or(op, async move {
        smol::Timer::after(timeout).await;
        Err("session operation timed out".to_owned())
    })
    .await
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
