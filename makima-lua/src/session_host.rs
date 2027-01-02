//! The sessions a worker has open: it opens, leases, saves, closes and deletes
//! them. A client names one by its id and never holds one.
//!
//! Everything here that touches the store, an agent or a provider runs as a
//! task of its own, so whoever serves the clients never waits for it.

mod close;
mod give;
mod lock;
mod open;
mod pending;
mod runtime;
mod shutdown;
mod startup;
mod state;
#[cfg(debug_assertions)]
mod test_support;
#[cfg(test)]
pub(crate) mod tests;

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
#[cfg(debug_assertions)]
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use makima_agent::headless::default_model_preparer;
use makima_agent::journal::SessionJournalSnapshot;
use makima_agent::mcp::{UNKNOWN_TOOL_WARNING, unknown_tools_warning};
use makima_agent::permissions::PermissionManager;
use makima_agent::session::coordinator::ModelPreparer;
use makima_agent::session::defaults::usable_model;
use makima_agent::session::options::SessionOptionError;
use makima_agent::session::{SessionHandle, SessionPersistence};
use makima_agent::tools::{FileWriteLocks, ToolRegistry};
use makima_agent::{AgentConfig, McpCommand, McpHandle, ModeId, mcp};
use makima_commands::CommandRegistry;
use makima_config::{ProjectConfig, SessionDefaults, ToolOutputLines};
use makima_domain::id::MakimaId;
use makima_domain::{LockExt, ModelPolicy, Timeouts};
use makima_protocol::frontend::WorkerNotice;
use makima_protocol::mcp::McpToggle;
use makima_protocol::session::StorageState;
use makima_protocol::ui::NoticeLevel;
use makima_providers::provider::{Provider, unconfigured};
use makima_providers::{Model, ModelId, ProviderRegistry};
use makima_storage::StateDir;
use makima_storage::defaults::DefaultsStore;
use makima_storage::ordered_saves::OrderedSaves;
use makima_storage::session_lock::HEARTBEAT_INTERVAL;
use makima_storage::sessions::StoredMode;
use makima_storage::store::{Store, StoreStatus};
use tracing::warn;

use crate::EventHandle;
use crate::orchestration::{AgentOrchestration, Discovery, ModelCatalog};
use crate::plan_approval::LinkedSessions;
use crate::provider_usage::ProviderSlot;
use crate::published::Published;
use crate::tool_calls::SessionSource;
pub use give::DAEMONS_ALREADY;
#[cfg(debug_assertions)]
pub use lock::release_lock_state;
pub use lock::{LOCK_LOST_REPLACEMENT_ERR, LOCK_UNAVAILABLE_REPLACEMENT_ERR};
use lock::{complete_runtime_heartbeat, start_runtime_heartbeat};
pub use open::Refusal;
#[cfg(debug_assertions)]
pub use pending::PendingProvider;
#[cfg(not(debug_assertions))]
use pending::PendingProvider;
#[cfg(not(debug_assertions))]
use runtime::SessionRuntime;
#[cfg(debug_assertions)]
pub use runtime::{PreparedSessionRuntime, SessionRuntime};
pub use shutdown::SHUTDOWN_LIMIT;
use startup::Seeded;
#[cfg(debug_assertions)]
pub use startup::restore_warning;

/// How long agents get to stop when a session closes or the worker exits.
pub const AGENT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
const SESSION_OP_TIMEOUT: Duration = Duration::from_secs(30);
/// A retiring runtime suspends its agents and drains its writer, each within
/// `AGENT_SHUTDOWN_TIMEOUT`, then releases its lease.
const RETIREMENT_TIMEOUT: Duration = AGENT_SHUTDOWN_TIMEOUT.saturating_mul(3);
const NO_SERVICES: &str = "this worker opens no sessions";
const NOT_LIVE_ERR: &str = "session not live";

/// What a worker opens its sessions with.
pub struct HostParams {
    pub events: EventHandle,
    pub cwd: PathBuf,
    pub model: Model,
    /// No provider is configured yet, so none is prepared for {model}.
    pub needs_login: bool,
    /// The user named {model}, which goes before what a session had saved when
    /// the client starts with it.
    pub explicit_model: bool,
    /// A daemon runs this process for one thread.
    pub is_daemons: bool,
    pub storage: StateDir,
    pub config: AgentConfig,
    pub tool_output_lines: ToolOutputLines,
    pub permissions: Arc<PermissionManager>,
    pub timeouts: Timeouts,
    /// Has the standard commands already.
    pub commands: CommandRegistry,
    pub model_policy: Arc<ModelPolicy>,
    pub providers: Arc<ProviderRegistry>,
    pub session_defaults: SessionDefaults,
    pub project_config: ProjectConfig,
    /// `plugins.inherit.mcp`.
    pub inherit_mcp: bool,
    pub system_prompt: SystemPromptOverride,
}

/// Inherited via CLI across every session.
#[derive(Clone, Default)]
pub struct SystemPromptOverride {
    pub override_text: Option<String>,
    pub append_text: Option<String>,
}

/// Everything needed to bring up a session.
#[derive(Clone)]
pub struct HostCtx {
    pub events: EventHandle,
    pub orchestration: Arc<AgentOrchestration>,
    pub linked: LinkedSessions,
    pub explicit_model: bool,
    pub is_daemons: bool,
    pub workspace_cwd: String,
    pub file_write_locks: Arc<FileWriteLocks>,
    pub prepare_provider: ModelPreparer,
    pub providers: Arc<ProviderRegistry>,
    pub storage: StateDir,
    pub config: AgentConfig,
    pub tool_output_lines: ToolOutputLines,
    /// Prototype only: every runtime forks its own manager so session
    /// rules stay per-session.
    pub permissions: Arc<PermissionManager>,
    pub timeouts: Timeouts,
    pub mcp_handle: Option<McpHandle>,
    pub mcp_config_error: Option<String>,
    /// What a new session starts on without a better choice.
    pub model_slot: Arc<ProviderSlot>,
    pub catalog: ModelCatalog,
    pub model_policy: Arc<ModelPolicy>,
    pub session_defaults: SessionDefaults,
    pub project_config: ProjectConfig,
    pub system_prompt: SystemPromptOverride,
    pub commands: CommandRegistry,
}

impl HostCtx {
    fn usable_model(&self, saved: Option<ModelId>) -> Option<Model> {
        usable_model(saved, &self.providers, &self.model_policy)
    }

    /// Why a session cannot start on a model that somebody chose for it.
    fn check_model(&self, chosen: &ModelId) -> Result<(), String> {
        let model = self
            .providers
            .model(chosen)
            .map_err(|error| format!("cannot use {chosen}: {error}"))?;
        if model.allowed_by(&self.model_policy) {
            return Ok(());
        }
        Err(SessionOptionError::PolicyRejected(chosen.to_string().into()).to_string())
    }
}

/// Clones share the sessions.
#[derive(Clone)]
pub struct SessionHost(Arc<Shared>);

pub(crate) struct WeakSessionHost(Weak<Shared>);

struct Shared {
    /// `None` for a worker that only serves what a fixture gives it.
    ctx: Option<HostCtx>,
    served: Mutex<HashMap<String, Served>>,
    /// Rises whenever `served` changes, and numbers what was served.
    served_changes: AtomicU64,
    notices: Queue<WorkerNotice>,
    storage: Arc<Published<StorageState>>,
    runtimes: Mutex<HashMap<MakimaId, SessionRuntime>>,
    /// Sessions that open now, so none is opened twice.
    opening: Mutex<HashSet<MakimaId>>,
    tasks: Mutex<HostTasks>,
    /// Held while the host shuts down, for whoever asks for it again.
    shutting_down: Mutex<()>,
    /// The sessions that wait for the provider of the startup model. `None`
    /// once it is prepared, or when none is.
    startup: Mutex<Option<Vec<Seeded>>>,
    /// What clients read and write of the worker's state, in order.
    state_work: OrderedSaves,
    #[cfg(debug_assertions)]
    fixture_state: OnceLock<StateDir>,
}

/// What a client can subscribe to.
struct Served {
    source: SessionSource,
    /// `None` for a session that a fixture made.
    session: Option<Arc<SessionHandle>>,
    /// Tells it apart from an earlier session under the same id.
    serial: u64,
}

#[derive(Default)]
pub(crate) struct KnownSessions {
    changes: u64,
    serials: HashMap<String, u64>,
}

#[derive(Default)]
pub(crate) struct ServedNews {
    pub(crate) gone: Vec<String>,
    pub(crate) new: Vec<(String, SessionSource)>,
}

struct Queue<T>(flume::Sender<T>, flume::Receiver<T>);

impl<T> Default for Queue<T> {
    fn default() -> Self {
        let (sender, receiver) = flume::unbounded();
        Self(sender, receiver)
    }
}

struct HostTasks {
    model_discovery: Discovery,
    startup_prepares: Vec<smol::Task<()>>,
    /// Runtimes opening; shutdown parks what they open.
    openings: Vec<smol::Task<()>>,
    /// Runtimes stopping, each holding its session lease until it is
    /// released, and the writer whose records it leaves; shutdown waits for
    /// them and reports those records.
    retiring: Vec<(smol::Task<()>, Option<SessionPersistence>)>,
    /// Beats the leases, and follows the store and the providers.
    watches: Vec<smol::Task<()>>,
    shut_down: bool,
}

impl Default for HostTasks {
    fn default() -> Self {
        Self {
            model_discovery: Discovery::idle(),
            startup_prepares: Vec::new(),
            openings: Vec::new(),
            retiring: Vec::new(),
            watches: Vec::new(),
            shut_down: false,
        }
    }
}

impl Default for SessionHost {
    fn default() -> Self {
        Self::with_ctx(None)
    }
}

impl SessionHost {
    /// The models of every session of a host, the ones the user switched to
    /// first, remembered in {storage}.
    pub fn model_catalog(
        providers: &Arc<ProviderRegistry>,
        policy: &Arc<ModelPolicy>,
        storage: &StateDir,
    ) -> ModelCatalog {
        ModelCatalog::new(Arc::clone(providers), Arc::clone(policy)).remembering(storage.clone())
    }

    /// Blocks on the MCP configuration files.
    pub fn start(params: HostParams) -> Self {
        let prepare = default_model_preparer(Arc::clone(&params.providers));
        Self::start_with(params, prepare)
    }

    fn start_with(params: HostParams, prepare_provider: ModelPreparer) -> Self {
        let HostParams {
            events,
            cwd,
            model,
            needs_login,
            explicit_model,
            is_daemons,
            storage,
            config,
            tool_output_lines,
            permissions,
            timeouts,
            commands,
            model_policy,
            providers,
            session_defaults,
            project_config,
            inherit_mcp,
            system_prompt,
        } = params;
        let pending = (!needs_login).then(|| Arc::new(PendingProvider::default()));
        let provider = match &pending {
            Some(pending) => Arc::clone(pending) as Arc<dyn Provider>,
            None => unconfigured(),
        };
        let active = model.id.provider.to_string();
        let (model_slot, provider_changes) = ProviderSlot::new(model, provider);
        let catalog = Self::model_catalog(&providers, &model_policy, &storage);
        let (mcp_handle, mcp_config_errors) = smol::block_on(mcp::prepare(
            &cwd,
            project_config.clone(),
            inherit_mcp,
            commands.clone(),
        ));
        let orchestration = Arc::new(AgentOrchestration::default().with_catalog(catalog.clone()));
        catalog.attach(&orchestration);
        let blocked_in = mcp_handle.clone();
        let blocked = config.disabled_tools.clone();
        let tools = Arc::clone(events.tool_registry());
        let host = Self::with_ctx(Some(HostCtx {
            events,
            orchestration,
            linked: LinkedSessions::default(),
            explicit_model,
            is_daemons,
            workspace_cwd: cwd.to_string_lossy().into_owned(),
            file_write_locks: Arc::new(FileWriteLocks::across(storage.path())),
            prepare_provider,
            providers,
            storage: storage.clone(),
            config,
            tool_output_lines,
            permissions,
            timeouts,
            mcp_handle,
            mcp_config_error: (!mcp_config_errors.is_empty())
                .then(|| mcp_config_errors.to_string()),
            model_slot,
            catalog: catalog.clone(),
            model_policy,
            session_defaults,
            project_config,
            system_prompt,
            commands,
        }));
        let notices = host.0.notices.0.clone();
        DefaultsStore::shared(&storage).report_failures_to(move |message| {
            notices
                .send(notice(None, NoticeLevel::Warn, message.to_owned()))
                .is_ok()
        });
        host.watch(async move {
            while provider_changes.recv_async().await.is_ok() {
                catalog.forget_capabilities();
            }
        });
        match storage.store() {
            Ok(store) => host.watch(follow_store(store, Arc::clone(&host.0.storage))),
            Err(error) => warn!(%error, "storage status is not watched"),
        }
        host.watch(beat_leases(host.downgrade()));
        if let Some(mcp) = blocked_in {
            let notices = host.0.notices.0.clone();
            host.watch(report_unknown_blocked_tools(mcp, blocked, tools, notices));
        }
        if let Some(pending) = pending {
            host.prepare_startup_model(pending);
        }
        host.discover_models(active);
        host
    }

    fn with_ctx(ctx: Option<HostCtx>) -> Self {
        Self(Arc::new(Shared {
            ctx,
            served: Mutex::default(),
            served_changes: AtomicU64::new(0),
            notices: Queue::default(),
            storage: Arc::default(),
            runtimes: Mutex::default(),
            opening: Mutex::default(),
            tasks: Mutex::default(),
            shutting_down: Mutex::default(),
            startup: Mutex::default(),
            state_work: OrderedSaves::default(),
            #[cfg(debug_assertions)]
            fixture_state: OnceLock::new(),
        }))
    }

    fn watch(&self, work: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.0.tasks.lock_unpoisoned();
        tasks.watches.push(smol::spawn(work));
    }

    fn downgrade(&self) -> WeakSessionHost {
        WeakSessionHost(Arc::downgrade(&self.0))
    }

    pub(crate) fn is_daemons(&self) -> bool {
        self.0.ctx.as_ref().is_some_and(|ctx| ctx.is_daemons)
    }

    fn ctx(&self) -> Result<&HostCtx, Refusal> {
        self.0.ctx.as_ref().ok_or_else(|| NO_SERVICES.into())
    }

    /// Lets clients subscribe to session {id}, in place of the one that had
    /// the id before.
    #[cfg(debug_assertions)]
    pub fn serve(&self, id: String, source: SessionSource) {
        self.insert_served(id, source, None);
    }

    fn insert_served(
        &self,
        id: String,
        source: SessionSource,
        session: Option<Arc<SessionHandle>>,
    ) {
        let _replaced = {
            let mut sessions = self.0.served.lock_unpoisoned();
            let serial = self.0.served_changes.fetch_add(1, Ordering::Release) + 1;
            let served = Served {
                source,
                session,
                serial,
            };
            // Dropped after the lock, as it may be the last to hold its session.
            sessions.insert(id, served)
        };
    }

    fn forget_served(&self, id: MakimaId) {
        let forgotten = self.0.served.lock_unpoisoned().remove(&id.to_string());
        if forgotten.is_some() {
            self.0.served_changes.fetch_add(1, Ordering::Release);
        }
    }

    pub(crate) fn source(&self, id: &str) -> Option<SessionSource> {
        let served = self.0.served.lock_unpoisoned();
        served.get(id).map(|served| served.source.clone())
    }

    /// Brings {known}, the serials of the sessions that somebody knows, up to
    /// date. Answers which of them are gone and which are new.
    pub(crate) fn news_of(&self, known: &mut KnownSessions) -> ServedNews {
        let changes = self.0.served_changes.load(Ordering::Acquire);
        if known.changes == changes {
            return ServedNews::default();
        }
        let sessions = self.0.served.lock_unpoisoned();
        known.changes = changes;
        let gone = known
            .serials
            .extract_if(|id, serial| {
                sessions
                    .get(id)
                    .is_none_or(|served| served.serial != *serial)
            })
            .map(|(id, _)| id)
            .collect();
        let mut new = Vec::new();
        for (id, served) in sessions.iter() {
            if let Entry::Vacant(unknown) = known.serials.entry(id.clone()) {
                unknown.insert(served.serial);
                new.push((id.clone(), served.source.clone()));
            }
        }
        ServedNews { gone, new }
    }

    /// Cancel-safe.
    pub(crate) async fn notice(&self) -> WorkerNotice {
        match self.0.notices.1.recv_async().await {
            Ok(notice) => notice,
            Err(_) => std::future::pending().await,
        }
    }

    pub(crate) fn storage(&self) -> &Arc<Published<StorageState>> {
        &self.0.storage
    }

    pub(crate) fn mcp(&self) -> Option<(Option<McpHandle>, Option<String>)> {
        let ctx = self.0.ctx.as_ref()?;
        Some((ctx.mcp_handle.clone(), ctx.mcp_config_error.clone()))
    }

    pub(crate) fn toggle_mcp(&self, toggle: McpToggle) {
        let McpToggle { server, enabled } = toggle;
        if let Some(mcp) = self.0.ctx.as_ref().and_then(|ctx| ctx.mcp_handle.as_ref()) {
            mcp.send(McpCommand::Toggle { server, enabled });
        }
    }

    /// Lets the agents of {id} run. Does nothing the second time.
    pub(crate) fn activate(&self, id: &str) {
        let served = self.0.served.lock_unpoisoned();
        if let Some(session) = served.get(id).and_then(|served| served.session.as_ref()) {
            session.activate();
            // The clients of a daemon draw a call when they need it, so no
            // restore ends.
            if self.is_daemons() {
                session.release_load_memory();
            }
        }
    }

    /// A client has drawn all of {id}.
    pub(crate) fn drawn(&self, id: &str) {
        let served = self.0.served.lock_unpoisoned();
        if let Some(session) = served.get(id).and_then(|served| served.session.as_ref()) {
            session.release_load_memory();
        }
    }

    fn tell(&self, session: Option<MakimaId>, level: NoticeLevel, text: String) {
        let _ = self.0.notices.0.send(notice(session, level, text));
    }

    /// Registers the roots whose directory changed since they were registered.
    pub(crate) fn sync_roots(&self) {
        let Some(ctx) = &self.0.ctx else {
            return;
        };
        for runtime in self.0.runtimes.lock_unpoisoned().values_mut() {
            runtime.register(&ctx.orchestration);
        }
    }

    fn complete_heartbeat(&self, id: MakimaId, generation: u64) {
        let mut runtimes = self.0.runtimes.lock_unpoisoned();
        if let Some(runtime) = runtimes.get_mut(&id)
            && runtime.generation == generation
        {
            complete_runtime_heartbeat(runtime);
        }
    }

    /// Beats every lease that no beat is under way for. One that ended while
    /// its session was being reopened is still to be collected.
    fn beat(&self) {
        for runtime in self.0.runtimes.lock_unpoisoned().values_mut() {
            complete_runtime_heartbeat(runtime);
            start_runtime_heartbeat(runtime, self);
        }
    }
}

impl WeakSessionHost {
    fn upgrade(&self) -> Option<SessionHost> {
        self.0.upgrade().map(SessionHost)
    }
}

fn notice(session_id: Option<MakimaId>, level: NoticeLevel, text: String) -> WorkerNotice {
    WorkerNotice {
        session_id,
        level,
        text,
    }
}

async fn beat_leases(host: WeakSessionHost) {
    loop {
        smol::Timer::after(HEARTBEAT_INTERVAL).await;
        match host.upgrade() {
            Some(host) => host.beat(),
            None => return,
        }
    }
}

/// Tells the user about the tools in {blocked} that a connected server turned
/// out not to publish, each name once however often its server reconnects.
async fn report_unknown_blocked_tools(
    mcp: McpHandle,
    blocked: Vec<String>,
    tools: Arc<ToolRegistry>,
    notices: flume::Sender<WorkerNotice>,
) {
    let mut reported = HashSet::new();
    loop {
        let changed = mcp.changed();
        let mut fresh = mcp.unknown_blocked_tools(&blocked, &tools);
        fresh.retain(|tool| reported.insert((*tool).to_owned()));
        if !fresh.is_empty() {
            warn!(tools = ?fresh, "{UNKNOWN_TOOL_WARNING}");
            let text = unknown_tools_warning(&fresh);
            let _ = notices.send(notice(None, NoticeLevel::Warn, text));
        }
        changed.await;
    }
}

/// Publishes every change of the store's status. Local stores never change; a
/// remote one does when its connection drops.
async fn follow_store(store: Arc<dyn Store>, published: Arc<Published<StorageState>>) {
    loop {
        let changed = store.subscribe_status();
        let current = StorageState {
            disconnected_since_ms: match store.status() {
                StoreStatus::Connected => None,
                StoreStatus::Disconnected { since_ms } => Some(since_ms),
            },
            refusal: store.refusal(),
        };
        if **published.load() != current {
            published.store(current);
        }
        changed.await;
    }
}

pub fn session_has_content(session: &SessionJournalSnapshot) -> bool {
    session
        .root_history()
        .is_some_and(|history| !history.messages.is_empty())
        || !session.posts.is_empty()
        || session.has_drafts()
        || session
            .histories
            .values()
            .any(|history| !history.messages.is_empty())
        || session.fold().is_ok_and(|view| {
            view.agents.values().any(|record| record.parent.is_some())
                || view
                    .scopes
                    .values()
                    .any(|scope| scope.plugins.values().any(|stored| stored.value.is_some()))
                || session
                    .root_agent_id()
                    .and_then(|root| view.scopes.get(&Some(root)))
                    .and_then(|scope| scope.config.as_ref())
                    .map_or_else(
                        || {
                            matches!(
                                session.seed_meta().mode,
                                Some(StoredMode::Plan | StoredMode::Custom(_))
                            )
                        },
                        |config| config.mode.id != ModeId::Build.key(),
                    )
        })
}
