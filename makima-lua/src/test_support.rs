//! The test-only surface of the plugin host, compiled into debug builds
//! only: booting a disk-free host, fakes for what a host talks to, and the
//! worker round-trips tests synchronise on instead of sleeping.

use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use flume::RecvTimeoutError;
use futures::future::LocalBoxFuture;
use makima_agent::session::coordinator::SessionOptionCatalog;
use makima_agent::tools::ToolRegistry;
use makima_agent::{AgentId, ModeRegistry};
use makima_commands::{
    CommandAttachment, CommandBehavior, CommandContent, CommandError, CommandFuture, CommandHost,
    CommandOutcome, CommandRegistry, HostRequest, HostResponse, TargetCapabilities,
};
use makima_config::PluginsConfig;
use makima_domain::LockExt;
use makima_protocol::reference::IntentToken;
use makima_providers::login::{AuthSpec, AuthState, AuthStatus, InteractionService};
use makima_providers::provider::{BoxFuture, unconfigured};
use makima_providers::test_util::FakeAuth;
use makima_providers::{
    AgentError, Model, ModelInfo, ModelTiers, PreparedProvider, ProviderBackend, ProviderRegistry,
    RegisteredProvider,
};
use mlua::Lua;
use serde_json::{Map, Value};

use crate::api::agent::SessionProviderPreparer;
use crate::api::completion::{CompletionCtx, ItemSpec, parse_at_tokens};
use crate::api::env::ProvidersFileOverride;
use crate::api::keymap::{KeymapEntry, KeymapWriter};
use crate::api::options::PluginOpts;
use crate::api::timer::next_deadline;
use crate::api::ui::bar::{BarEntry, BarReader, BarWriter};
use crate::api::ui::toast::{ToastEntry, ToastEvent, ToastReader, ToastWriter};
use crate::api::ui::view::ViewPublisher;
use crate::api::util::command::{HintEntries, HintReader, HintWriter};
use crate::orchestration::TrustedTarget;
use crate::plugin_permissions::PluginPermissions;
use crate::runtime::{
    CommandArgumentLifecycle, LuaCommandBehavior, RESTORE_ITEM_TIMEOUT, Request, RequestLanes,
    reply_to,
};
use crate::session_host::SessionHost;
use crate::ui_sink::{HostUi, UiSink};
use crate::{
    Bundle, CommandArgumentItem, EventHandle, HostEnd, KeymapReader, Loopback, LuaPort,
    NoticeLevel, PickerEvent, PluginError, PluginHost, RenderedToken, SplashFrame, UiAction,
};
use makima_protocol::reference::InputSurface;

pub use crate::api::fs::{
    ByteWindow, FsBackend, FsError, FsMeta, InMemoryFs, InMemoryOffloadBackend, LineWindow,
    MAX_READ_BYTES, READ_MEMORY_ERR, RealFs,
};

/// Synthetic state dir for hosts booted by [`spawn_host_for_tests`].
/// Never created on the real disk; hosts run on the in-memory backend.
pub const TEST_STATE_DIR: &str = "/makima-test-state";
/// Only turns a hang into a failure: a working wait settles long before it,
/// and it is generous so a loaded runner cannot trip it.
pub const HANG_GUARD: Duration = Duration::from_secs(30);
/// Where every connect fails at once. Port 0 asks `bind` for a free port, so
/// no listener ever holds it, unlike a port that a test bound and released.
/// Linux refuses the connect; macOS and Windows reject the address.
pub const REFUSED_ADDR: &str = "127.0.0.1:0";
const POLL_INTERVAL: Duration = Duration::from_millis(10);

pub use crate::api::agent::UNKNOWN_PROMPT_TEMPLATE;
pub use crate::api::compaction::{RESERVED_STRATEGY_ERROR, UNKNOWN_STRATEGY_ERROR};
pub use crate::api::slot::OUTPUT_HELD_BACK;
pub use crate::api::util::ctx::{NO_OFFLOAD_STORE_MSG, OUTPUT_HOOKED_MSG};
pub use crate::api::util::dispatch::MAX_HOOK_DEPTH;
pub use crate::runtime::{COMMAND_HANDLER_UNAVAILABLE, MAX_INFLIGHT_TOOLS};

/// Awaits {future}, failing the test if it outlives [`HANG_GUARD`].
pub async fn bounded<T>(future: impl Future<Output = T>) -> T {
    bounded_at("test operation", future).await
}

/// [`bounded`], naming {stage} in the failure.
pub async fn bounded_at<T>(stage: &str, future: impl Future<Output = T>) -> T {
    futures_lite::future::race(future, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("{stage} did not finish within {HANG_GUARD:?}");
    })
    .await
}

/// Blocks the current thread on [`bounded`].
pub fn block_on_bounded<T>(future: impl Future<Output = T>) -> T {
    smol::block_on(bounded(future))
}

/// Re-checks {check} until it yields a value, failing as {what} once
/// [`HANG_GUARD`] passes. Only for state that offers nothing to wait on.
pub fn poll_until<T>(what: &str, check: impl FnMut() -> Option<T>) -> T {
    poll_until_within(HANG_GUARD, what, check)
}

/// [`poll_until`] with its own {limit}.
pub fn poll_until_within<T>(
    limit: Duration,
    what: &str,
    mut check: impl FnMut() -> Option<T>,
) -> T {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(found) = check() {
            return found;
        }
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(POLL_INTERVAL);
    }
}

type SharedModels = Arc<Mutex<Vec<ModelInfo>>>;

struct OfflineBackend {
    models: SharedModels,
    auth: FakeAuth,
}

impl ProviderBackend for OfflineBackend {
    fn prepare(
        &self,
        model: Model,
        _info: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
        Box::pin(async move {
            Ok(PreparedProvider {
                model,
                provider: unconfigured(),
            })
        })
    }

    fn discover(
        &self,
        _refresh: bool,
    ) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>> {
        let models = self.models.lock().unwrap().clone();
        Some(Box::pin(async move { Ok(models) }))
    }

    fn login(
        &self,
        _method: String,
        _config: Value,
        _ui: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, AgentError>> {
        Box::pin(async { Ok(None) })
    }

    fn auth_status(
        &self,
        _config: Option<Value>,
    ) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
        self.auth.check()
    }

    fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>> {
        None
    }
}

/// A registry with the one provider {id}, for tests that need a provider
/// without the network. Every model id resolves, with the metadata
/// {models} holds; `prepare` hands out a provider that fails each
/// request; and discovery reports what {models} holds by then. The provider
/// is logged in and checked, so its models are listed.
pub fn offline_registry(id: &str, models: SharedModels) -> Arc<ProviderRegistry> {
    let registry = unchecked_registry(id, models, FakeAuth::new(AuthState::Configured));
    smol::block_on(registry.check_auth(|| {}));
    registry
}

/// [`offline_registry`] with the provider's {auth}, not yet checked.
pub fn unchecked_registry(id: &str, models: SharedModels, auth: FakeAuth) -> Arc<ProviderRegistry> {
    let listed = models.lock().unwrap().clone();
    Arc::new(ProviderRegistry::new(
        vec![RegisteredProvider {
            id: id.into(),
            display_name: id.into(),
            models: listed,
            backend: Arc::new(OfflineBackend { models, auth }),
            auth: AuthSpec::default(),
            docs: None,
        }],
        ModelTiers::default(),
    ))
}

pub(crate) struct DetachedCommandHost;

impl CommandHost for DetachedCommandHost {
    fn request(&self, _: HostRequest) -> CommandFuture<Result<HostResponse, CommandError>> {
        Box::pin(async { Ok(HostResponse::Completed) })
    }
}

/// Dispatches {cmdline} through {registry} at {depth}, the way a frontend
/// runs a typed command, with {admission} as the agent the handler's `ctx`
/// belongs to. The dispatch runs in the background so a test can drive
/// whatever the handler waits on; the receiver yields the handler's result.
pub fn run_command(
    registry: &CommandRegistry,
    cmdline: &str,
    depth: usize,
    admission: Option<TrustedTarget>,
) -> flume::Receiver<Result<(), String>> {
    let dispatch = dispatch(registry, cmdline, Arc::default(), depth, admission);
    let (result, finished) = flume::bounded(1);
    smol::spawn(async move {
        let outcome = dispatch.await.and_then(|outcome| match outcome {
            CommandOutcome::Completed => Ok(()),
            outcome => Err(unexpected_outcome(&outcome)),
        });
        let _ = result.send(outcome);
    })
    .detach();
    finished
}

/// Dispatches the `background` command {cmdline} with {attachments}, and
/// returns its reply for the test to run or drop.
pub async fn background_reply(
    registry: &CommandRegistry,
    cmdline: &str,
    attachments: Arc<[CommandAttachment]>,
    admission: TrustedTarget,
) -> Result<CommandFuture<Result<Option<Arc<str>>, CommandError>>, String> {
    match dispatch(registry, cmdline, attachments, 0, Some(admission)).await? {
        CommandOutcome::Background(command) => Ok(command.reply),
        outcome => Err(unexpected_outcome(&outcome)),
    }
}

fn unexpected_outcome(outcome: &CommandOutcome) -> String {
    format!("unexpected Lua command outcome: {outcome:?}")
}

fn dispatch(
    registry: &CommandRegistry,
    cmdline: &str,
    attachments: Arc<[CommandAttachment]>,
    depth: usize,
    admission: Option<TrustedTarget>,
) -> impl Future<Output = Result<CommandOutcome, String>> + use<> {
    let target = registry.bind_target(TargetCapabilities::ALL, Arc::new(DetachedCommandHost));
    let content = CommandContent {
        attachments,
        ..Default::default()
    };
    let dispatch = registry
        .resolve_input_for(&target, cmdline)
        .map(|resolved| match admission {
            Some(admission) => registry.dispatch_command_with_admission(
                &target,
                resolved.command,
                resolved.arguments,
                content,
                depth,
                Arc::new(admission),
            ),
            None => registry.dispatch_command_with_depth(
                &target,
                resolved.command,
                resolved.arguments,
                content,
                depth,
            ),
        });
    async move {
        let _target = target;
        match dispatch.map_err(|error| error.to_string())?.await {
            CommandOutcome::Failed(error) => Err(error.to_string()),
            outcome => Ok(outcome),
        }
    }
}

/// Stands in for the Lua thread publishing a plugin's status hints.
pub struct HintWriterHandle(HintWriter);

impl HintWriterHandle {
    pub fn publish(&self, entries: HintEntries) {
        self.0.publish(entries);
    }
}

pub fn hint_writer_pair() -> (HintWriterHandle, HintReader) {
    let (writer, reader) = HintWriter::new();
    (HintWriterHandle(writer), reader)
}

/// Stands in for the Lua thread publishing the open toasts.
pub struct ToastWriterHandle(ToastWriter);

impl ToastWriterHandle {
    pub fn publish(&self, entries: Vec<ToastEntry>) {
        self.0.publish(entries.into_iter().map(Arc::new).collect());
    }
}

pub fn toast_writer_pair() -> (ToastWriterHandle, ToastReader) {
    let (writer, reader) = ToastWriter::new();
    (ToastWriterHandle(writer), reader)
}

/// Stands in for the Lua thread publishing the bar items.
pub struct BarWriterHandle(BarWriter);

impl BarWriterHandle {
    pub fn publish(&self, items: Vec<BarEntry>) {
        self.0.publish(items.into_iter().map(Arc::new).collect());
    }

    /// Like the worker while plugins catch up with a provider change.
    pub fn publish_stale(&self, items: Vec<BarEntry>) {
        self.0
            .publish_stale(items.into_iter().map(Arc::new).collect());
    }
}

pub fn bar_writer_pair() -> (BarWriterHandle, BarReader) {
    let (writer, reader) = BarWriter::new();
    (BarWriterHandle(writer), reader)
}

/// Observes which requests an [`EventHandle`] sends, without a
/// running plugin host.
pub struct RequestProbe {
    requests: flume::Receiver<Request>,
    /// Behind which the handle is. What was called on it so far reaches the handle before anything
    /// is looked at.
    port: Option<LuaPort>,
}

impl RequestProbe {
    fn requests(&self) -> &flume::Receiver<Request> {
        if let Some(synced) = self.port.as_ref().and_then(LuaPort::sync) {
            let answer = synced.recv_timeout(HANG_GUARD);
            assert!(
                answer != Err(RecvTimeoutError::Timeout),
                "the worker never took the calls"
            );
        }
        &self.requests
    }

    /// Next request as `(kind, clicks)`: `"click"` carries no clicks,
    /// `"click_fallback"` and `"restore"` carry their restore item's. Skips
    /// the news of a session that a fixture opened.
    pub fn try_recv(&self) -> Option<(&'static str, Vec<usize>)> {
        let request = self
            .requests()
            .try_iter()
            .find(|request| !matches!(request, Request::ObserveAgents { .. }))?;
        Some(match request {
            Request::ClickRegion { .. } => ("bar_click", Vec::new()),
            Request::ToastEvent { .. } => ("toast_event", Vec::new()),
            Request::Notify { .. } => ("notify", Vec::new()),
            Request::ClickTool { fallback: None, .. } => ("click", Vec::new()),
            Request::ClickTool {
                fallback: Some(fb), ..
            } => ("click_fallback", fb.item.clicks),
            Request::RestoreToolAsync { item, .. } => ("restore", item.clicks),
            _ => ("other", Vec::new()),
        })
    }

    /// The handle and span of the next bar item click already sent, skipping
    /// other requests.
    pub fn try_recv_bar_click(&self) -> Option<(u32, Option<String>)> {
        self.requests()
            .try_iter()
            .find_map(|request| match request {
                Request::ClickRegion { id, span, .. } => Some((id, span)),
                _ => None,
            })
    }

    /// Next Lua command the registry executed, as `(command, args, depth)`,
    /// skipping other requests. The handler is reported as finished, so
    /// the frontend sees the command complete. Frontends dispatch in the
    /// background, so this waits up to `timeout`.
    pub fn recv_command(&self, timeout: Duration) -> Option<(String, String, usize)> {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.checked_duration_since(Instant::now())?;
            if let Request::ExecuteCommand {
                command,
                invocation,
                completion,
                ..
            } = self.requests().recv_timeout(remaining).ok()?
            {
                let _ = completion.send(Ok(None));
                return Some((
                    command.to_string(),
                    invocation.arguments.to_string(),
                    invocation.depth,
                ));
            }
        }
    }

    /// Next fired autocmd as `(event, data)`, skipping other requests.
    pub fn try_recv_autocmd(&self) -> Option<(String, serde_json::Value)> {
        while let Ok(req) = self.requests().try_recv() {
            if let Request::FireAutocmd { event, data, .. } = req {
                return Some((event, data));
            }
        }
        None
    }

    /// The session and the agents of the next closed-session report,
    /// skipping other requests.
    pub fn try_recv_session_closed(&self) -> Option<(String, Vec<AgentId>)> {
        self.requests()
            .try_iter()
            .find_map(|request| match request {
                Request::SessionClosed { session_id, agents } => Some((session_id, agents)),
                _ => None,
            })
    }

    /// The agent of the next closed-chat report, skipping other requests.
    pub fn try_recv_chat_closed(&self) -> Option<AgentId> {
        self.requests()
            .try_iter()
            .find_map(|request| match request {
                Request::ChatClosed { agent } => Some(agent),
                _ => None,
            })
    }

    /// Next toast event as `(id, event)`, skipping other requests.
    pub fn try_recv_toast_event(&self) -> Option<(u32, ToastEvent)> {
        while let Ok(req) = self.requests().try_recv() {
            if let Request::ToastEvent { id, event } = req {
                return Some((id, event));
            }
        }
        None
    }

    /// Next picker dialog event as `(id, event)`, skipping other requests.
    pub fn try_recv_picker_event(&self) -> Option<(u64, PickerEvent)> {
        while let Ok(req) = self.requests().try_recv() {
            if let Request::PickerEvent { id, ev } = req {
                return Some((id, ev));
            }
        }
        None
    }

    pub fn try_finish_command_arguments(
        &self,
        items: Vec<CommandArgumentItem>,
    ) -> Option<(u64, u64)> {
        while let Ok(req) = self.requests().try_recv() {
            if let Request::CollectCommandArgumentItems(work) = req {
                let stamp = (
                    work.value().context.session,
                    work.value().context.generation,
                );
                work.finish(|request| {
                    let _ = request.reply.send(items);
                });
                return Some(stamp);
            }
        }
        None
    }

    pub fn try_finish_command_argument_lifecycle(
        &self,
        timeout: Duration,
    ) -> Option<(&'static str, Option<String>, bool)> {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.checked_duration_since(Instant::now())?;
            let req = self.requests().recv_timeout(remaining).ok()?;
            if let Request::CommandArgumentLifecycle(work) = req {
                let latest = !work.is_superseded();
                let event = match work.value().event {
                    CommandArgumentLifecycle::Highlight => "highlight",
                    CommandArgumentLifecycle::Accept => "accept",
                    CommandArgumentLifecycle::Cancel => "cancel",
                };
                let insertion = work
                    .value()
                    .item
                    .as_ref()
                    .map(|item| item.insertion.clone());
                work.finish(drop);
                return Some((event, insertion, latest));
            }
        }
    }

    pub fn try_finish_splash_frame(&self, frame: Option<SplashFrame>) -> Option<(u16, u16)> {
        while let Ok(req) = self.requests().try_recv() {
            if let Request::SplashFrame(work) = req {
                let size = (work.value().width, work.value().height);
                work.finish(|request| {
                    let _ = request.reply.send(frame);
                });
                return Some(size);
            }
        }
        None
    }
}

pub fn probed_event_handle() -> (EventHandle, RequestProbe) {
    let (tx, rx) = flume::unbounded();
    let probe = RequestProbe {
        requests: rx,
        port: None,
    };
    (hostless_handle(tx.clone(), tx), probe)
}

/// A port that reaches {host} as the TUI does, with the sessions of {sessions}. It keeps the worker
/// for as long as a clone of it lives.
pub fn port_on(host: EventHandle, sessions: SessionHost) -> LuaPort {
    worker_on(host, sessions).0
}

/// [`port_on`], with what its worker tells the frontend: notices of the sessions, how the store is.
pub fn worker_on(host: EventHandle, sessions: SessionHost) -> (LuaPort, flume::Receiver<UiAction>) {
    let (actions, taken) = flume::unbounded();
    let end = HostEnd::of_plugins(taken, host);
    let loopback = Loopback::spawn(end.with_sessions(sessions)).expect("a loopback starts");
    let told = loopback.actions();
    (loopback.port().keeping((loopback, actions)), told)
}

/// A port whose plugin host has stopped. Its worker leaves, and the port finds out soon after.
pub fn port_of_a_stopped_host() -> LuaPort {
    let (_, taken) = flume::unbounded();
    let end = HostEnd::of_plugins(taken, EventHandle::disconnected_for_test());
    let loopback = Loopback::spawn(end).expect("a loopback starts");
    loopback.port().keeping(loopback)
}

impl From<EventHandle> for LuaPort {
    fn from(host: EventHandle) -> Self {
        port_on(host, SessionHost::default())
    }
}

/// [`probed_event_handle`] behind a frontend's port.
pub fn probed_port() -> (LuaPort, RequestProbe) {
    probed_port_on(SessionHost::default())
}

/// [`probed_port`] with the sessions of {sessions}.
pub fn probed_port_on(sessions: SessionHost) -> (LuaPort, RequestProbe) {
    let (handle, probe) = probed_event_handle();
    let port = port_on(handle, sessions);
    let probe = RequestProbe {
        port: Some(port.clone()),
        ..probe
    };
    (port, probe)
}

/// [`event_handle_with_completion`] behind a frontend's port.
pub fn port_with_completion() -> (LuaPort, Arc<TestCompletionBackend>) {
    let (handle, backend) = event_handle_with_completion();
    (handle.into(), backend)
}

/// A headless sink that hands notifications to a channel, so a test can
/// wait on them where a real frontend would write to stderr.
pub struct RecordingUi(flume::Sender<String>);

impl RecordingUi {
    pub fn new() -> (Self, flume::Receiver<String>) {
        let (tx, rx) = flume::unbounded();
        (Self(tx), rx)
    }
}

impl UiSink for RecordingUi {
    fn notify(&mut self, text: String, _level: NoticeLevel) {
        let _ = self.0.send(text);
    }
}

/// Resolves [`TEST_STATE_DIR`] against the current drive on Windows so test seeds match paths resolved by the fs API.
pub fn test_state_path(rel: &str) -> PathBuf {
    std::env::current_dir()
        .expect("test process has a current directory")
        .join(TEST_STATE_DIR)
        .join(rel)
}

/// Boots a real `PluginHost` (background Lua thread) pre-loading the given
/// builtins on an in-memory FS backend with a synthetic state dir, so the
/// whole host runs disk-free. Returns a live `EventHandle` plus a guard
/// that keeps the host alive until it drops.
pub fn spawn_host_for_tests(bundle: Bundle, plugins: &[&str]) -> (EventHandle, PluginHostGuard) {
    spawn_host_with_fs_for_tests(bundle, plugins, Arc::new(InMemoryFs::new()), None)
}

/// Same as [`spawn_host_for_tests`], but on a caller-provided backend so
/// tests can pre-seed state files, with `pre_init` loaded before the
/// builtins, mirroring the real boot order where user `init.lua` runs
/// first and its `set_slot` layers sit below the builtins'.
pub fn spawn_host_with_fs_for_tests(
    bundle: Bundle,
    plugins: &[&str],
    fs: Arc<InMemoryFs>,
    pre_init: Option<&str>,
) -> (EventHandle, PluginHostGuard) {
    spawn_host_with_fs_and_opts_for_tests(bundle, plugins, fs, pre_init, HashMap::new())
}

/// Same as [`spawn_host_with_fs_for_tests`], with per-builtin options
/// passed through to `makima.api.register_options`.
pub fn spawn_host_with_fs_and_opts_for_tests(
    bundle: Bundle,
    plugins: &[&str],
    fs: Arc<InMemoryFs>,
    pre_init: Option<&str>,
    opts: HashMap<String, Map<String, Value>>,
) -> (EventHandle, PluginHostGuard) {
    let mut host = spawn_host(
        bundle,
        Arc::new(ToolRegistry::new()),
        Arc::clone(&fs) as _,
        Some(PathBuf::from(TEST_STATE_DIR)),
        None,
    );
    if let Some(source) = pre_init {
        host.load_source("user_init", source).unwrap();
    }
    let config = PluginsConfig {
        enabled: true,
        names: plugins.iter().map(|s| s.to_string()).collect(),
        opts,
    };
    host.load_builtins(&config).unwrap();
    let handle = host.event_handle();
    (handle, PluginHostGuard { host, backend: fs })
}

/// A host with no plugins loaded yet, the way tests boot one: JIT on, its own
/// command registry, frontend UI, Lua child agents preparing their models
/// through {preparer} when given.
pub fn spawn_host(
    bundle: Bundle,
    registry: Arc<ToolRegistry>,
    fs: Arc<dyn FsBackend>,
    state_dir: Option<PathBuf>,
    preparer: Option<SessionProviderPreparer>,
) -> PluginHost {
    PluginHost::spawn(
        bundle,
        registry,
        CommandRegistry::new(),
        true,
        fs,
        state_dir,
        preparer,
        HostUi::Frontend,
    )
    .expect("test plugin host boots")
}

/// Keeps a booted [`PluginHost`] alive (its `Drop` joins the Lua thread)
/// and exposes the in-memory backend the host ran on.
pub struct PluginHostGuard {
    host: PluginHost,
    backend: Arc<InMemoryFs>,
}

impl PluginHostGuard {
    pub fn host(&self) -> &PluginHost {
        &self.host
    }

    pub fn backend(&self) -> &Arc<InMemoryFs> {
        &self.backend
    }
}

pub fn keymap_reader_with(entries: Vec<KeymapEntry>) -> KeymapReader {
    let (writer, reader) = KeymapWriter::new();
    writer.publish(entries);
    reader
}

/// In-memory completion sources and expanders, served to an [`EventHandle`]
/// in place of the Lua-side stores.
#[derive(Default)]
pub struct TestCompletionBackend {
    sources: Mutex<HashMap<String, TestSource>>,
    expanders: Mutex<HashMap<String, ExpanderFn>>,
}

type ExpanderFn = Box<dyn Fn(&str) -> Result<String, String> + Send + Sync>;
/// The items of a prefix, and the only surface where they are offered, if there is one.
type TestSource = (Vec<ItemSpec>, Option<InputSurface>);

impl TestCompletionBackend {
    pub fn register_source(&self, prefix: &str, items: Vec<ItemSpec>) {
        self.sources
            .lock_unpoisoned()
            .insert(prefix.to_string(), (items, None));
    }

    /// As [`Self::register_source`], offered only in {surface}.
    pub fn register_source_in(&self, prefix: &str, items: Vec<ItemSpec>, surface: InputSurface) {
        self.sources
            .lock_unpoisoned()
            .insert(prefix.to_string(), (items, Some(surface)));
    }

    pub fn register_expander<F>(&self, prefix: &str, f: F)
    where
        F: Fn(&str) -> Result<String, String> + Send + Sync + 'static,
    {
        self.expanders
            .lock_unpoisoned()
            .insert(prefix.to_string(), Box::new(f));
    }

    fn collect(&self, ctx: &CompletionCtx) -> Vec<ItemSpec> {
        let sources = self.sources.lock_unpoisoned();
        let served = sources
            .values()
            .filter(|(_, only)| only.is_none_or(|surface| surface == ctx.surface));
        served.flat_map(|(items, _)| items).cloned().collect()
    }

    fn expand(&self, text: &str) -> Result<String, String> {
        let expanders = self.expanders.lock_unpoisoned();
        let mut out = String::with_capacity(text.len());
        let mut last_end = 0;
        for tok in parse_at_tokens(text) {
            out.push_str(&text[last_end..tok.range.start]);
            match expanders.get(&tok.prefix) {
                Some(f) => out.push_str(&f(&tok.value)?),
                None => out.push_str(&text[tok.range.clone()]),
            }
            last_end = tok.range.end;
        }
        out.push_str(&text[last_end..]);
        Ok(out)
    }
}

/// An `EventHandle` whose completion and expansion requests are answered from
/// the returned store, and whose restore batches complete at once. Use this
/// for `@`-completion and submit-expansion tests that run without a plugin
/// host.
pub fn event_handle_with_completion() -> (EventHandle, Arc<TestCompletionBackend>) {
    let backend = Arc::new(TestCompletionBackend::default());
    let (tx, rx) = flume::unbounded();
    let served = Arc::clone(&backend);
    std::thread::spawn(move || {
        for request in rx.iter() {
            match request {
                Request::CollectCompletionItems { ctx, reply } => {
                    reply(served.collect(&ctx));
                }
                Request::ExpandReferences { text, reply, .. } => {
                    reply(served.expand(&text));
                }
                Request::RestoreComplete { on_idle } => on_idle(),
                _ => {}
            }
        }
    });
    (hostless_handle(tx, flume::unbounded().0), backend)
}

/// A handle with no host behind it that sends on {tx} and {prio_tx}.
pub(crate) fn hostless_handle(
    tx: flume::Sender<Request>,
    prio_tx: flume::Sender<Request>,
) -> EventHandle {
    EventHandle {
        lanes: RequestLanes::new(tx, prio_tx),
        shutdown: Arc::default(),
        modes: Arc::new(ModeRegistry::builtin()),
        tools: Arc::new(ToolRegistry::new()),
        session_options: SessionOptionCatalog::default(),
        views: ViewPublisher::default(),
        command_generations: Arc::default(),
    }
}

/// Runs {hook} on the Lua worker and waits for its result, so a reply
/// proves the worker got that far.
pub(crate) fn on_worker<T: Send + 'static>(
    tx: &flume::Sender<Request>,
    hook: impl for<'a> FnOnce(&'a Lua, LocalBoxFuture<'a, ()>) -> LocalBoxFuture<'a, T> + Send + 'static,
) -> Result<T, PluginError> {
    let (reply, reply_rx) = flume::bounded(1);
    tx.send(Request::Test(Box::new(move |lua, drained| {
        let run = hook(lua, drained);
        Box::pin(async move {
            let _ = reply.send(run.await);
        })
    })))
    .map_err(|_| PluginError::HostDead)?;
    reply_rx.recv().map_err(|_| PluginError::HostDead)
}

/// Test-only operations on a [`PluginHost`]. Each waits for the Lua worker's
/// reply, so tests synchronise on the worker instead of sleeping.
pub trait PluginHostTestExt: Sized {
    /// The host with every boot choice open, for frontends' tests that need a
    /// shared command registry, the interpreter or a sink UI; [`spawn_host`]
    /// covers the usual case.
    #[allow(clippy::too_many_arguments)]
    fn with_session_provider_preparer(
        bundle: Bundle,
        registry: Arc<ToolRegistry>,
        command_registry: CommandRegistry,
        jit: bool,
        fs: Arc<dyn FsBackend>,
        state_dir: Option<PathBuf>,
        session_provider_preparer: Option<SessionProviderPreparer>,
        ui: HostUi,
    ) -> Result<Self, PluginError>;

    /// Loads the bundled plugin {name} with its default options.
    fn load_builtin(&mut self, name: &str);

    /// Parks the worker on its priority lane until the returned sender sends
    /// or drops.
    fn pause_worker_for_test(&self) -> flume::Sender<()>;

    /// Queues a trusted plugin source on the priority lane, ahead of normal
    /// work; the receiver yields its load result.
    fn queue_load_source_for_test(
        &self,
        name: &str,
        source: &str,
    ) -> Result<flume::Receiver<Result<(), PluginError>>, PluginError>;

    /// Queues {plugin}'s unload on the normal lane, behind what is already
    /// queued there; the receiver yields its result.
    fn queue_unload_for_test(
        &self,
        plugin: &str,
    ) -> Result<flume::Receiver<Result<(), PluginError>>, PluginError>;

    /// Runs two full Lua garbage collections.
    fn collect_garbage_for_test(&self) -> Result<(), PluginError>;

    /// Waits until every queued and running Lua task, event callbacks
    /// included, has finished.
    fn drain_tasks_for_test(&self);

    /// Waits until the worker has taken every request queued before this one.
    fn wait_for_worker_barrier_for_test(&self);

    /// Whether any plugin timer is still scheduled once every queued and
    /// running Lua task has finished.
    fn timers_scheduled_for_test(&self) -> bool;

    /// Points the host's `providers.toml` reads and writes at {path}, before
    /// the plugins that read it load.
    fn set_providers_file_for_test(&self, path: PathBuf);
}

impl PluginHostTestExt for PluginHost {
    fn with_session_provider_preparer(
        bundle: Bundle,
        registry: Arc<ToolRegistry>,
        command_registry: CommandRegistry,
        jit: bool,
        fs: Arc<dyn FsBackend>,
        state_dir: Option<PathBuf>,
        session_provider_preparer: Option<SessionProviderPreparer>,
        ui: HostUi,
    ) -> Result<Self, PluginError> {
        Self::spawn(
            bundle,
            registry,
            command_registry,
            jit,
            fs,
            state_dir,
            session_provider_preparer,
            ui,
        )
    }

    fn load_builtin(&mut self, name: &str) {
        self.load_builtins(&PluginsConfig {
            enabled: true,
            names: vec![name.to_owned()],
            opts: HashMap::new(),
        })
        .unwrap();
    }

    fn pause_worker_for_test(&self) -> flume::Sender<()> {
        let (ready, ready_rx) = flume::bounded(1);
        let (release_tx, release) = flume::bounded::<()>(1);
        self.inner
            .lanes
            .prio_tx
            .send(Request::Test(Box::new(move |_, _| {
                Box::pin(async move {
                    let _ = ready.send(());
                    let _ = release.recv_async().await;
                })
            })))
            .expect("Lua worker is alive");
        ready_rx.recv().expect("Lua worker reached test pause");
        release_tx
    }

    fn queue_load_source_for_test(
        &self,
        name: &str,
        source: &str,
    ) -> Result<flume::Receiver<Result<(), PluginError>>, PluginError> {
        let (reply, reply_rx) = flume::bounded(1);
        self.inner
            .lanes
            .prio_tx
            .send(Request::LoadSource {
                name: Arc::from(name),
                source: source.to_owned(),
                plugin_dir: None,
                permissions: PluginPermissions::trusted(),
                opts: PluginOpts::default(),
                reply,
            })
            .map_err(|_| PluginError::HostDead)?;
        Ok(reply_rx)
    }

    fn queue_unload_for_test(
        &self,
        plugin: &str,
    ) -> Result<flume::Receiver<Result<(), PluginError>>, PluginError> {
        let (reply, reply_rx) = flume::bounded(1);
        self.inner
            .lanes
            .tx
            .send(Request::ClearPlugin {
                plugin: Arc::from(plugin),
                reply,
            })
            .map_err(|_| PluginError::HostDead)?;
        Ok(reply_rx)
    }

    fn collect_garbage_for_test(&self) -> Result<(), PluginError> {
        on_worker(&self.inner.lanes.tx, |lua, _| {
            Box::pin(async move { lua.gc_collect().and_then(|()| lua.gc_collect()) })
        })?
        .map_err(|source| PluginError::Lua {
            plugin: "<test-gc>".to_owned(),
            source,
        })
    }

    fn drain_tasks_for_test(&self) {
        on_worker(&self.inner.lanes.tx, |_, drained| drained)
            .expect("Lua worker drained its tasks");
    }

    fn wait_for_worker_barrier_for_test(&self) {
        on_worker(&self.inner.lanes.tx, |_, _| Box::pin(async {}))
            .expect("Lua worker reached test barrier");
    }

    fn timers_scheduled_for_test(&self) -> bool {
        on_worker(&self.inner.lanes.tx, |lua, drained| {
            Box::pin(async move {
                drained.await;
                next_deadline(lua).is_some()
            })
        })
        .expect("Lua worker answered the timer probe")
    }

    fn set_providers_file_for_test(&self, path: PathBuf) {
        on_worker(&self.inner.lanes.tx, |lua, _| {
            Box::pin(async move {
                lua.set_app_data(ProvidersFileOverride(path));
            })
        })
        .expect("Lua worker set the providers file");
    }
}

/// Test-only constructors and probes for [`EventHandle`].
pub trait EventHandleTestExt {
    /// A handle with no host behind it: every request is dropped.
    fn disconnected_for_test() -> Self;

    /// [`Self::disconnected_for_test`] carrying {modes}, for mode-gated
    /// behaviour.
    fn disconnected_for_test_with_modes(modes: Arc<ModeRegistry>) -> Self;

    fn command_generation_for_test(&self, plugin: &str, command: &str) -> u64;

    /// The behavior the registry runs for {plugin}'s {command}, sending its
    /// `ExecuteCommand` request down this handle.
    fn command_behavior_for_test(&self, plugin: &str, command: &str) -> Arc<dyn CommandBehavior>;

    /// Blocks until every restore item queued so far has finished.
    fn wait_restore_complete_for_test(&self);

    /// Pulls 80x20 splash frames until one contains {needle} (any frame when
    /// `None`), waiting on each reply instead of the UI's pull timeout. A
    /// declined pull (superseded, or a render killed at its deadline on a
    /// starved thread) is retried.
    fn wait_for_splash_frame(&self, needle: Option<&str>) -> SplashFrame;

    /// How plugins draw {tokens}, as a client that asks over the wire gets it.
    fn render_references_for_test(&self, tokens: Vec<IntentToken>) -> Vec<Option<RenderedToken>>;
}

impl EventHandleTestExt for EventHandle {
    fn disconnected_for_test() -> Self {
        hostless_handle(flume::unbounded().0, flume::unbounded().0)
    }

    fn disconnected_for_test_with_modes(modes: Arc<ModeRegistry>) -> Self {
        Self {
            modes,
            ..Self::disconnected_for_test()
        }
    }

    fn command_generation_for_test(&self, plugin: &str, command: &str) -> u64 {
        self.command_generations
            .lock_unpoisoned()
            .get(&(Arc::from(plugin), Arc::from(command)))
            .copied()
            .unwrap_or_default()
    }

    fn command_behavior_for_test(&self, plugin: &str, command: &str) -> Arc<dyn CommandBehavior> {
        Arc::new(LuaCommandBehavior {
            plugin: Arc::from(plugin),
            command: Arc::from(command),
            generation: self.command_generation_for_test(plugin, command),
            images: false,
            background: false,
            wakes_agent: false,
            tx: self.lanes.tx.clone(),
        })
    }

    fn wait_restore_complete_for_test(&self) {
        const DEADLINE: Duration = RESTORE_ITEM_TIMEOUT.saturating_mul(2);
        let (idle_tx, idle_rx) = flume::bounded(1);
        self.post(Request::RestoreComplete {
            on_idle: Box::new(move || {
                let _ = idle_tx.send(());
            }),
        });
        idle_rx
            .recv_timeout(DEADLINE)
            .expect("restore batch never completed");
    }

    fn render_references_for_test(&self, tokens: Vec<IntentToken>) -> Vec<Option<RenderedToken>> {
        let (reply, rendered) = flume::bounded(1);
        self.post(Request::RenderReferences {
            tokens,
            reply: reply_to(reply),
        });
        rendered
            .recv_timeout(HANG_GUARD)
            .expect("the host never rendered the references")
    }

    fn wait_for_splash_frame(&self, needle: Option<&str>) -> SplashFrame {
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            let reply = self
                .request_splash_frame(80, 20, 10.0, 1.0)
                .expect("splash host disconnected before serving a frame");
            if let Ok(Some(frame)) = reply.recv_deadline(deadline) {
                let text: String = frame.rows.iter().map(|r| r.glyphs.as_str()).collect();
                if needle.is_none_or(|needle| text.contains(needle)) {
                    return frame;
                }
            }
            assert!(
                Instant::now() < deadline,
                "splash frame never matched {needle:?}"
            );
        }
    }
}

impl EventHandleTestExt for LuaPort {
    fn disconnected_for_test() -> Self {
        EventHandle::disconnected_for_test().into()
    }

    fn disconnected_for_test_with_modes(modes: Arc<ModeRegistry>) -> Self {
        EventHandle::disconnected_for_test_with_modes(modes).into()
    }

    fn command_generation_for_test(&self, plugin: &str, command: &str) -> u64 {
        self.host_for_test()
            .command_generation_for_test(plugin, command)
    }

    fn command_behavior_for_test(&self, plugin: &str, command: &str) -> Arc<dyn CommandBehavior> {
        self.host_for_test()
            .command_behavior_for_test(plugin, command)
    }

    fn wait_restore_complete_for_test(&self) {
        self.host_for_test().wait_restore_complete_for_test();
    }

    fn wait_for_splash_frame(&self, needle: Option<&str>) -> SplashFrame {
        self.host_for_test().wait_for_splash_frame(needle)
    }

    fn render_references_for_test(&self, tokens: Vec<IntentToken>) -> Vec<Option<RenderedToken>> {
        self.host_for_test().render_references_for_test(tokens)
    }
}

pub use crate::wire::event_line;
