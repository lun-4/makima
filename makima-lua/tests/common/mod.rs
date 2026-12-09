//! Shared canned-provider harness for makima-lua integration tests.
//!
//! Every test here drives the real code path without a model API: `CannedProvider`
//! hands back deterministic single-turn replies and records the `RequestOptions`
//! (thinking) and the tools JSON each spawned session received, so tests can
//! assert what actually reached the "model".
//!
//! Each `tests/*.rs` binary compiles its own copy of this module, so a helper
//! used by one binary but not another looks dead to that other binary. Allow it:
//! the module is a shared helper, not every item is used by every consumer.

#![allow(dead_code)]

use makima_agent::SubmitWhen;
use makima_lua::test_support::PluginHostTestExt;
use makima_providers::PreparedProvider;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use makima_agent::actor::{AgentContextSnapshot, EffectiveAgentConfig};
use makima_agent::agent::{RunSettings, TurnSetup};
use makima_agent::cancel::{CancelMap, CancelToken, CancelTrigger};
use makima_agent::config_change::unresolved_model;
use makima_agent::journal::SessionJournal;
use makima_agent::manager::ResidentAgent;
use makima_agent::permissions::PermissionSnapshot;
use makima_agent::session::checkpoint::stored_agent_config;
use makima_agent::session::coordinator::{
    SessionCoordinatorHandle, SessionCoordinatorParams, builtin_option_definitions,
};
use makima_agent::session::writer::{SessionWriter, forget};
use makima_agent::template::Vars;
pub use makima_agent::test_util::MockBackend;
use makima_agent::tools::offload::OffloadStore;
use makima_agent::tools::test_support::stub_ctx;
use makima_agent::tools::{DescriptionContext, RequestTools, ToolContext, ToolRegistry};
use makima_agent::{
    ActorBackend, AgentEvent, AgentInput, AgentLimits, AgentManagerHandle, AgentMode, AgentRef,
    BackendResult, Envelope, EventSender, McpSession, SessionMailbox, SharedMessages, ToolOutput,
    TurnCancellationReason, TurnOutcome, modes,
};
use makima_lua::PluginHost;
use makima_lua::orchestration::{
    AgentOrchestration, CommandRunner, TrustedTarget, child_persistence,
};
use makima_lua::test_support::InMemoryFs;
use makima_lua::ui_sink::HostUi;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::test_util::offline_registry;
use makima_providers::{
    AgentError, ContentBlock, FastSupport, Invocation, Message, Model, ModelInfo, ModelTier,
    ProviderEvent, ProviderRegistry, RequestDelivery, RequestOptions, Role, StopReason,
    StreamResponse, ThinkingConfig, TokenUsage,
};
use makima_storage::StateDir;
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::id::{MakimaId, SessionRef};
use makima_storage::session_state::{StateChange, StoredStateRecord};
use makima_storage::sessions::{SESSIONS_DIR, Session};
use serde_json::Value;

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const TEST_OPERATION_TIMEOUT: Duration = Duration::from_secs(30);
const PARKED_ROOT_PROMPT: &str = "parked root turn";
/// Request fields a provider cache never keys on: the conversation ids.
pub const ALLOWED_REQUEST_DIFFERENCES: &[&str] = &[INVOCATION_FIELD];
pub const MIN_CACHED_PREFIX_RATIO: f64 = 0.90;
pub const CACHE_FIXTURE_HISTORY_TOKENS: u32 = 20_000;
pub const CACHE_FIXTURE_TOLERANCE: f64 = 0.10;
const INVOCATION_FIELD: &str = "invocation";
const MESSAGES_FIELD: &str = "messages";
/// The fixed fields in the order a provider caches them; every other field
/// but the messages follows them as one object.
const CACHE_HEADER_FIELDS: [&str; 3] = ["tools", "system", "model"];

pub async fn bounded<T>(future: impl Future<Output = T>) -> T {
    bounded_at("test operation", future).await
}

pub async fn bounded_at<T>(stage: &str, future: impl Future<Output = T>) -> T {
    futures_lite::future::race(future, async {
        smol::Timer::after(TEST_OPERATION_TIMEOUT).await;
        panic!("{stage} did not finish within {TEST_OPERATION_TIMEOUT:?}");
    })
    .await
}

/// A provider that hands back canned single-turn responses so a run completes
/// deterministically without any network or credentials. It records the
/// thinking config (`RequestOptions.thinking`) and the tools JSON passed to
/// `stream_message`, so tests can assert what the model was offered.
pub struct CannedProvider {
    replies: Mutex<Vec<StreamResponse>>,
    captured_opts: Mutex<Vec<RequestOptions>>,
    captured_tools: Mutex<Vec<Value>>,
}

impl CannedProvider {
    pub fn new(replies: Vec<StreamResponse>) -> Self {
        Self {
            replies: Mutex::new(replies),
            captured_opts: Mutex::new(Vec::new()),
            captured_tools: Mutex::new(Vec::new()),
        }
    }

    /// The `ThinkingConfig`s the provider observed, in request order. Lets tests
    /// assert which effort/off/budget a spawned session actually used.
    pub fn captured_thinking(&self) -> Vec<ThinkingConfig> {
        self.captured_opts
            .lock()
            .unwrap()
            .iter()
            .map(|o| o.thinking)
            .collect()
    }

    pub fn captured_tools(&self) -> Vec<Value> {
        self.captured_tools.lock().unwrap().clone()
    }
}

impl Provider for CannedProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        _messages: &'a [Message],
        _system: &'a str,
        tools: &'a Value,
        _event_tx: &'a flume::Sender<ProviderEvent>,
        opts: RequestOptions,
        _session_id: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            self.captured_opts.lock().unwrap().push(opts);
            self.captured_tools.lock().unwrap().push(tools.clone());
            let mut replies = self.replies.lock().unwrap();
            assert!(!replies.is_empty(), "CannedProvider: no more responses");
            Ok(replies.remove(0))
        })
    }
}

const DEFAULT_MODEL: &str = "anthropic/claude-sonnet-4-20250514";

pub fn normalized_history_epoch_state(state: &[StoredStateRecord]) -> Vec<StoredStateRecord> {
    let mut epochs = BTreeSet::new();
    for record in state {
        if let StateChange::Compaction { epoch, .. } = &record.change {
            epochs.insert(*epoch);
        }
    }
    let epochs: BTreeMap<_, _> = epochs
        .into_iter()
        .enumerate()
        .map(|(rank, epoch)| (epoch, rank as u64))
        .collect();
    let mut state = state.to_vec();
    for record in &mut state {
        if let StateChange::Compaction { epoch, .. } = &mut record.change {
            *epoch = epochs[epoch];
        }
    }
    state
}

pub fn default_model() -> Model {
    Model::from_spec(DEFAULT_MODEL).unwrap()
}

/// The providers of the specs these tests name, each model with every
/// capability: a weak, a medium and a strong model of the default model's
/// provider, plus the other providers' models without curated rows.
pub fn test_providers() -> Arc<ProviderRegistry> {
    let model = |id: &str, tier| ModelInfo {
        tier: Some(tier),
        supports_thinking: Some(true),
        supports_vision: Some(true),
        supports_fast: Some(FastSupport::Supported),
        supports_tool_examples: Some(true),
        ..ModelInfo::id_only(id.into())
    };
    let (provider, default_id) = Model::parse_spec(DEFAULT_MODEL).unwrap();
    Arc::new(offline_registry(vec![
        (
            provider,
            vec![
                model("claude-haiku-4-5", ModelTier::Weak),
                model(default_id, ModelTier::Medium),
                model("claude-opus-4-8", ModelTier::Strong),
            ],
        ),
        ("openai", Vec::new()),
        ("ollama", Vec::new()),
    ]))
}

pub fn canned_reply(text: &str) -> StreamResponse {
    StreamResponse {
        message: Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text { text: text.into() }],
            ..Default::default()
        },
        usage: TokenUsage::default(),
        stop_reason: Some(StopReason::EndTurn),
    }
}

/// The model asks to call `tool_name` with `input` next.
pub fn canned_tool_use(tool_name: &str, input: Value) -> StreamResponse {
    StreamResponse {
        message: Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use("t1", tool_name, input)],
            ..Default::default()
        },
        usage: TokenUsage::default(),
        stop_reason: Some(StopReason::ToolUse),
    }
}

/// Tool names from a tools JSON array, in order.
pub fn tool_names(tools: &Value) -> Vec<String> {
    tools
        .as_array()
        .expect("tools must be a JSON array")
        .iter()
        .filter_map(|t| t["name"].as_str().map(String::from))
        .collect()
}

/// A real tool context with a canned provider serving `replies` and a live event
/// channel back to the "ui" (the returned receiver), mimicking a production run
/// whose cancel we can fire on demand via the returned `CancelTrigger`.
pub fn ctx_with_replies(
    replies: Vec<StreamResponse>,
) -> (ToolContext, flume::Receiver<Envelope>, CancelTrigger) {
    ctx_with_provider(Arc::new(CannedProvider::new(replies)))
}

/// Like [`ctx_with_replies`] but with a caller-held `provider` so the test can
/// inspect its captured opts/tools after a run.
pub fn ctx_with_provider<P>(
    provider: Arc<P>,
) -> (ToolContext, flume::Receiver<Envelope>, CancelTrigger)
where
    P: Provider + 'static,
{
    let (run_trigger, run_cancel) = CancelToken::new();
    let (tx, rx) = flume::unbounded::<Envelope>();
    let event_tx = EventSender::new(tx);
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.cancel = run_cancel;
    ctx.subagent_cancels = Arc::new(CancelMap::new());
    ctx.event_tx = event_tx;
    ctx.provider = provider;
    ctx.model = Arc::new(default_model());
    ctx.providers = test_providers();
    (ctx, rx, run_trigger)
}

/// Convenience: a canned context with two generic text replies so a subagent
/// run completes one turn.
pub fn ctx_with_canned_provider() -> (ToolContext, flume::Receiver<Envelope>, CancelTrigger) {
    ctx_with_replies(vec![canned_reply("the answer"), canned_reply("the answer")])
}

/// A real tool context that mimics production for no-run tests: a live parent
/// cancel plus a real subagent-cancel map. Uses the stock stub provider (the
/// subagent never runs, so no provider is needed).
pub fn production_like_ctx() -> (ToolContext, CancelTrigger) {
    let mut ctx = stub_ctx(&AgentMode::Build);
    let (run_trigger, run_cancel) = CancelToken::new();
    ctx.cancel = run_cancel;
    ctx.subagent_cancels = Arc::new(CancelMap::new());
    ctx.providers = test_providers();
    (ctx, run_trigger)
}

pub fn with_request_tools(registry: &ToolRegistry, ctx: &ToolContext) -> ToolContext {
    let mut ctx = ctx.clone();
    let definitions = registry.definitions(
        &Vars::new(),
        &DescriptionContext {
            filter: &ctx.tool_filter,
            audience: ctx.audience,
            workflow: ctx.workflow,
            mcp: false,
        },
        ctx.model.supports_tool_examples(),
    );
    let tools = RequestTools::assembled(definitions, &ctx.config, &ctx.model);
    ctx.tool_filter = Arc::clone(tools.filter());
    ctx.request_tools = Some(tools);
    ctx
}

pub fn exec_tool_text(
    reg: &ToolRegistry,
    ctx: &ToolContext,
    name: &str,
    input: Value,
) -> Result<String, String> {
    let ctx = with_request_tools(reg, ctx);
    let inv = reg
        .get(name)
        .unwrap_or_else(|| panic!("tool {name} not registered"))
        .tool
        .parse(&input)
        .expect("parse failed");
    smol::block_on(bounded(inv.execute(&ctx)))
        .output
        .map(|out| match out {
            ToolOutput::Plain(s) | ToolOutput::Markdown(s) => s.text,
            other => panic!("unexpected output: {other:?}"),
        })
        .map_err(|e| e.to_string())
}

pub fn exec_tool(
    reg: &ToolRegistry,
    ctx: &ToolContext,
    name: &str,
    input: Value,
) -> Result<Value, String> {
    let out = exec_tool_text(reg, ctx, name, input)?;
    serde_json::from_str(&out).map_err(|e| format!("invalid json {out:?}: {e}"))
}

/// The effective config a root built from {ctx} starts with.
pub fn effective_config(ctx: &ToolContext) -> EffectiveAgentConfig {
    EffectiveAgentConfig::new(
        RunSettings {
            provider: Arc::clone(&ctx.provider),
            model: (*ctx.model).clone(),
            fast: ctx.opts.fast,
            workflow: ctx.workflow,
            thinking: ctx.opts.thinking,
        },
        ctx.mode.clone(),
    )
}

/// A root whose turns never finish.
pub fn idle_root() -> MockBackend {
    MockBackend::STRICT
        .with_noop_controls()
        .with_turn(|_, _, _, _| Box::pin(std::future::pending()))
}

pub type TestSession = Session<Message, TokenUsage, ToolOutput>;

pub struct RestartHost {
    pub host: PluginHost,
    pub manager: AgentManagerHandle,
    pub session: TestSession,
    pub fs: Arc<InMemoryFs>,
    pub root: TrustedTarget,
    pub history: SharedMessages,
    pub events: flume::Receiver<Envelope>,
    plugins: Vec<String>,
    provider: Option<Arc<dyn Provider>>,
    providers: Option<Arc<ProviderRegistry>>,
    _cancel: CancelTrigger,
    shutdown: RestartShutdown,
}

struct RestartShutdown {
    manager: AgentManagerHandle,
    coordinator: Option<SessionCoordinatorHandle>,
}

impl Drop for RestartShutdown {
    fn drop(&mut self) {
        if let Some(coordinator) = &self.coordinator {
            smol::block_on(bounded_at(
                "restart host coordinator close",
                coordinator.close(),
            ))
            .unwrap();
        }
        for (_, record) in self.manager.journal().snapshot().agent_revisions.iter() {
            if self.manager.is_live(record.id) {
                let incarnation = self.manager.incarnation(record.id).unwrap();
                self.manager.detach_incarnation(&incarnation).unwrap();
            }
        }
        let report = smol::block_on(bounded_at(
            "restart host manager shutdown",
            self.manager.shutdown(TEST_OPERATION_TIMEOUT),
        ));
        assert!(report.timed_out.is_empty());
    }
}

impl RestartHost {
    pub fn open(
        state_dir: &Path,
        session_id: MakimaId,
        fs: Arc<InMemoryFs>,
        plugins: Vec<String>,
    ) -> Self {
        let session = TestSession::load(session_id, &StateDir::from_path(state_dir.into()))
            .expect("load restart session from disk");
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::with_session_provider_preparer(
            Arc::clone(&registry),
            Default::default(),
            true,
            fs.clone(),
            Some(state_dir.into()),
            None,
            HostUi::Frontend,
        )
        .unwrap();
        let files = fs.files();
        for name in &plugins {
            let path = state_dir.join("plugins").join(format!("{name}.lua"));
            let (_, bytes) = files.iter().find(|(file, _)| file == &path).unwrap();
            host.load_source(name, std::str::from_utf8(bytes).unwrap())
                .unwrap();
        }
        let (mut context, events, cancel) = ctx_with_canned_provider();
        context.session_id = Some(session_id.into());
        context.cwd = session.cwd.clone().into();
        context.model = Arc::new(Model::from_spec(&session.model).unwrap());
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let history: SharedMessages = Arc::default();
        let root = smol::block_on(
            manager.create_root_with_config(
                Some(
                    effective_config(&context)
                        .with_context(AgentContextSnapshot::new(context.cwd.clone())),
                ),
                session.messages().to_vec(),
                Some(Arc::clone(&history)),
                |_| Ok::<_, String>(Box::new(idle_root()) as Box<dyn ActorBackend>),
            ),
        )
        .unwrap();
        context.execution_agent_id = Some(root.id());
        let root = install_root(&host, root, with_request_tools(&registry, &context));
        let root_manager = manager.clone();
        Self {
            host,
            manager,
            session,
            fs,
            root,
            history,
            events,
            plugins,
            provider: None,
            providers: None,
            _cancel: cancel,
            shutdown: RestartShutdown {
                manager: root_manager,
                coordinator: None,
            },
        }
    }

    pub fn open_with_provider(
        state_dir: &Path,
        session_id: MakimaId,
        fs: Arc<InMemoryFs>,
        plugins: Vec<String>,
        provider: Arc<dyn Provider>,
    ) -> Self {
        Self::open_with_provider_registry(
            state_dir,
            session_id,
            fs,
            plugins,
            provider,
            test_providers(),
        )
    }

    pub fn open_with_provider_registry(
        state_dir: &Path,
        session_id: MakimaId,
        fs: Arc<InMemoryFs>,
        plugins: Vec<String>,
        provider: Arc<dyn Provider>,
        providers: Arc<ProviderRegistry>,
    ) -> Self {
        Self::open_with_provider_registry_and_mcp(
            state_dir, session_id, fs, plugins, provider, providers, None,
        )
    }

    pub fn open_with_provider_registry_and_mcp(
        state_dir: &Path,
        session_id: MakimaId,
        fs: Arc<InMemoryFs>,
        plugins: Vec<String>,
        provider: Arc<dyn Provider>,
        providers: Arc<ProviderRegistry>,
        mcp: Option<McpSession>,
    ) -> Self {
        let state = StateDir::from_path(state_dir.into());
        let mut session = TestSession::load(session_id, &state).unwrap();
        let registry = Arc::new(ToolRegistry::new());
        let prepared_provider = Arc::clone(&provider);
        let host = PluginHost::with_session_provider_preparer(
            Arc::clone(&registry),
            Default::default(),
            true,
            fs.clone(),
            Some(state_dir.into()),
            Some(Arc::new(move |model| {
                Ok((model, Arc::clone(&prepared_provider)))
            })),
            HostUi::Frontend,
        )
        .unwrap();
        let files = fs.files();
        for name in &plugins {
            let path = state_dir.join("plugins").join(format!("{name}.lua"));
            let (_, bytes) = files.iter().find(|(file, _)| file == &path).unwrap();
            host.load_source(name, std::str::from_utf8(bytes).unwrap())
                .unwrap();
        }
        let (mut context, events, cancel) = ctx_with_canned_provider();
        context.provider = Arc::clone(&provider);
        context.providers = Arc::clone(&providers);
        context.mcp = mcp;
        context.session_id = Some(session_id.into());
        context.offload = Some(Arc::new(OffloadStore::for_session(
            state_dir,
            context.session_id.as_ref().unwrap(),
        )));
        context.modes = host.mode_registry();
        context.registry = Arc::clone(&registry);
        let unresolved = session.root_agent_id().is_none_or(|root| {
            session.latest_state().unwrap().scopes[&Some(root)]
                .config
                .is_none()
        });
        if unresolved {
            context.cwd = session.cwd.clone().into();
            context.model = Arc::new(Model::from_spec(&session.model).unwrap());
            context.opts.fast = session.meta.fast;
            context.opts.thinking = session.meta.thinking.map(Into::into).unwrap_or_default();
            context.workflow = session.meta.workflow;
            if let Some((key, _)) = modes::saved(&session.meta) {
                let (mode, definition) =
                    modes::resolve(&context.modes, key, &context.mode, &state).unwrap();
                context.mode = mode;
                context.mode_def = Some(Arc::new(definition));
            }
            let initial = effective_config(&context)
                .with_context(AgentContextSnapshot::new(context.cwd.clone()))
                .with_mode_def(Some(
                    context
                        .mode_def
                        .as_deref()
                        .cloned()
                        .unwrap_or_else(|| context.modes.current(&context.mode)),
                ));
            session
                .resolve_legacy_config(
                    stored_agent_config(&initial, session.meta.session_options.clone()).unwrap(),
                )
                .unwrap();
            session.save(&state).unwrap();
        }
        let root_id = session.root_agent_id().unwrap();
        let restored = session.latest_state().unwrap();
        let stored = restored.scopes[&Some(root_id)].config.as_ref().unwrap();
        let persisted_options = stored.options.clone();
        let yolo = restored.scopes.get(&None).and_then(|scope| scope.yolo);
        if let Some(scope) = restored.scopes.get(&None) {
            context
                .permissions
                .restore(PermissionSnapshot::from_stored(&scope.rules, scope.yolo).unwrap());
        }
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        let snapshot = journal.checkpoint_snapshot().unwrap();
        let manager = AgentManagerHandle::restore_graph(
            AgentLimits::default(),
            Arc::clone(&journal),
            session.latest_state().unwrap(),
            snapshot.histories,
        )
        .unwrap();
        let checkpoint = Arc::new(
            SessionWriter::open_session(&state.ensure_subdir(SESSIONS_DIR).unwrap(), &session)
                .unwrap(),
        );
        context
            .permissions
            .bind_journal(Arc::clone(&journal), None)
            .unwrap();
        smol::block_on(bounded(checkpoint.bind_journal(journal))).unwrap();
        let history: SharedMessages = Arc::default();
        let shared = Arc::clone(&history);
        let root_provider = Arc::clone(&provider);
        let modes = Arc::clone(&context.modes);
        let event_tx = context.event_tx.clone();
        let setup = TurnSetup {
            registry: Arc::clone(&registry),
            local_tools: Arc::clone(&context.local_tools),
            mcp: context.mcp.clone(),
            slots: host.event_handle().prompt_slot_source(),
            modes: Arc::clone(&context.modes),
            instructions: true,
        };
        let root = smol::block_on(bounded(manager.ensure_resident_with(
            root_id,
            move |input| async move {
                let stored = input.config.expect("restored root configuration");
                let restored = modes::prepare_restore(&stored.mode, &modes).unwrap();
                if let Some(message) = restored.warning {
                    let _ = event_tx.send(AgentEvent::ControlError { message });
                }
                let mut config = EffectiveAgentConfig::from_stored(
                    &stored,
                    PreparedProvider {
                        provider: root_provider,
                        model: Model::from_spec(&stored.model).unwrap(),
                    },
                    (restored.mode, restored.definition),
                )
                .unwrap();
                if let Some(spec) = input.record.spec {
                    config = config.with_mode_authority(spec.mode_ceiling.into());
                }
                Ok(ResidentAgent {
                    backend: Box::new(idle_root().with_setup(setup)),
                    config,
                    shared_messages: Some(shared),
                    start: None,
                    initialize: None,
                })
            },
        )))
        .unwrap();
        let config = root.effective_config().unwrap().unwrap();
        context.execution_agent_id = Some(root.id());
        context.cwd = config.context.cwd().to_path_buf();
        context.model = Arc::new(config.model.clone());
        context.mode = config.mode.clone();
        context.mode_def = config.mode_def.clone().map(Arc::new);
        context.opts.fast = config.fast;
        context.opts.thinking = config.thinking;
        context.workflow = config.workflow;
        let coordinator = SessionCoordinatorHandle::register(SessionCoordinatorParams {
            session_id,
            catalog: host.event_handle().session_option_catalog(),
            definitions: builtin_option_definitions(
                config.model.spec(),
                [Arc::from(config.model.spec())],
                yolo.unwrap_or_default(),
                config.fast,
                config.workflow,
                config.thinking,
            ),
            persisted_options,
            model_policy: Arc::clone(&context.model_policy),
            checkpoint: checkpoint.clone(),
            mailbox: SessionMailbox::new(session_id),
        })
        .unwrap();
        coordinator
            .bind_permissions(Arc::clone(&context.permissions))
            .unwrap();
        let model_provider = Arc::clone(&provider);
        let model_registry = Arc::clone(&context.providers);
        coordinator
            .bind_actor(
                root.clone(),
                Arc::new(move |spec| {
                    let model = model_registry.model(&spec).map_err(unresolved_model);
                    let provider = Arc::clone(&model_provider);
                    Box::pin(async move {
                        Ok(PreparedProvider {
                            model: model?,
                            provider,
                        })
                    })
                }),
                Arc::new(|_| {}),
            )
            .unwrap();
        let root = TrustedTarget {
            target: root,
            template: with_request_tools(&registry, &context),
        };
        let root_id = root.target.id();
        let root_config = coordinator.clone();
        let root_completion = coordinator.clone();
        let services = Arc::new_cyclic(|services| {
            let (child_config, child_completion) =
                child_persistence("restart fixture", services.clone(), checkpoint);
            let services = AgentOrchestration::new(Arc::default()).with_completion(Arc::new(
                move |target, history| {
                    if target.id() != root_id {
                        return child_completion(target, history);
                    }
                    let coordinator = root_completion.clone();
                    Box::pin(async move {
                        coordinator
                            .persist_history(history)
                            .await
                            .map_err(|error| error.to_string())
                    })
                },
            ));
            services.register_root(
                root.clone(),
                Some(Arc::new(move |target, publication| {
                    if target.id() != root_id {
                        return child_config(target, publication);
                    }
                    Ok(root_config
                        .reserve_transaction(publication)?
                        .into_config_mutation())
                })),
            );
            services.select(Some(root.target.clone()));
            services
        });
        host.event_handle().install_orchestration_services(services);
        host.wait_for_worker_barrier_for_test();
        Self {
            host,
            manager: manager.clone(),
            session,
            fs,
            root,
            history,
            events,
            plugins,
            provider: Some(provider),
            providers: Some(providers),
            _cancel: cancel,
            shutdown: RestartShutdown {
                manager,
                coordinator: Some(coordinator),
            },
        }
    }

    pub fn restart_host_with_provider_registry(
        mut self,
        state_dir: &Path,
        providers: Arc<ProviderRegistry>,
    ) -> Self {
        self.providers = Some(providers);
        self.restart_host(state_dir)
    }

    pub fn crash_restart_host(self, state_dir: &Path) -> Self {
        let published = self.capture_journal(state_dir);
        self.restart_from(state_dir, published)
    }

    fn journal_path(&self, state_dir: &Path) -> PathBuf {
        state_dir
            .join(SESSIONS_DIR)
            .join(format!("{}.jsonl", self.session.id))
    }

    pub fn capture_journal(&self, state_dir: &Path) -> Vec<u8> {
        smol::block_on(bounded_at(
            "crash restart capture durable prefix",
            self.manager.journal().flush(),
        ))
        .unwrap();
        std::fs::read(self.journal_path(state_dir)).unwrap()
    }

    /// Suspends this host and restarts from `published`, the journal bytes a
    /// crash would have left on disk.
    pub fn restart_from(self, state_dir: &Path, published: Vec<u8>) -> Self {
        let path = self.journal_path(state_dir);
        let files = self.fs.files();
        let plugins = self.plugins.clone();
        let session_id = self.session.id;
        let provider = self.provider.clone().expect("crash fixture provider");
        let providers = self.providers.clone().unwrap();
        let report = smol::block_on(bounded_at(
            "crash restart manager suspend",
            self.manager.suspend(TEST_OPERATION_TIMEOUT),
        ));
        assert!(report.timed_out.is_empty(), "{report:?}");
        drop(self);
        forget(&state_dir.join(SESSIONS_DIR), session_id).unwrap();
        std::fs::write(&path, published).unwrap();
        let state = StateDir::from_path(state_dir.into());
        let seed = TestSession::load(session_id, &state).unwrap();
        let checkpoint =
            SessionWriter::open_session(&state.ensure_subdir(SESSIONS_DIR).unwrap(), &seed)
                .unwrap();
        smol::block_on(bounded_at(
            "crash restart publish recovery",
            checkpoint.recover(
                seed,
                CheckpointPublication::default(),
                Arc::new(|publication| {
                    assert!(publication.try_publish());
                    Ok(())
                }),
            ),
        ))
        .unwrap();
        drop(checkpoint);
        let fs = Arc::new(InMemoryFs::new());
        for (path, bytes) in files {
            fs.seed(&path, bytes);
        }
        Self::open_with_provider_registry(state_dir, session_id, fs, plugins, provider, providers)
    }

    pub fn restart_host_with_mcp(mut self, state_dir: &Path, mcp: Option<McpSession>) -> Self {
        self.root.template.mcp = mcp;
        self.restart_host(state_dir)
    }

    pub fn restart_host(self, state_dir: &Path) -> Self {
        if let Some(coordinator) = &self.shutdown.coordinator {
            smol::block_on(bounded(
                coordinator.persist_history(self.history.load_full().as_ref().clone()),
            ))
            .unwrap();
        }
        let files = self.fs.files();
        let plugins = self.plugins.clone();
        let session_id = self.session.id;
        let provider = self.provider.clone();
        let providers = self.providers.clone();
        let mcp = self.root.template.mcp.clone();
        drop(self);
        let fs = Arc::new(InMemoryFs::new());
        for (path, bytes) in files {
            fs.seed(&path, bytes);
        }
        match provider {
            Some(provider) => Self::open_with_provider_registry_and_mcp(
                state_dir,
                session_id,
                fs,
                plugins,
                provider,
                providers.unwrap(),
                mcp,
            ),
            None => Self::open(state_dir, session_id, fs, plugins),
        }
    }
}

/// Installs a root on {host} running {config}, parked inside one managed
/// turn until `ctx.cancel` fires, and points {ctx} at that turn.
pub fn bind_parked_root(
    host: &PluginHost,
    reg: &ToolRegistry,
    ctx: &mut ToolContext,
    config: EffectiveAgentConfig,
    limits: AgentLimits,
) {
    let manager = AgentManagerHandle::new(limits).unwrap();
    let (turn_tx, turn_rx) = flume::bounded(1);
    let cancel = ctx.cancel.clone();
    let root =
        smol::block_on(
            manager.create_root_with_config(Some(config), Vec::new(), None, |_| {
                let backend =
                    MockBackend::STRICT
                        .with_noop_controls()
                        .with_turn(move |_, ctx, _, _| {
                            let turn_tx = turn_tx.clone();
                            let cancel = cancel.clone();
                            Box::pin(async move {
                                turn_tx.send(ctx.managed_turn.unwrap()).unwrap();
                                cancel.cancelled().await;
                                BackendResult::EnteredRun(TurnOutcome::cancelled(
                                    ctx.agent_id,
                                    ctx.turn_id.unwrap(),
                                    TokenUsage::default(),
                                    0,
                                    TurnCancellationReason::User,
                                ))
                            })
                        });
                Ok::<_, String>(Box::new(backend) as Box<dyn ActorBackend>)
            }),
        )
        .unwrap();
    ctx.execution_agent_id = Some(root.id());
    root.actor()
        .unwrap()
        .submit(
            AgentInput {
                message: PARKED_ROOT_PROMPT.into(),
                images: Vec::new(),
                preamble: Vec::new(),
                prompt: None,
            },
            None,
            PARKED_ROOT_PROMPT.into(),
            SubmitWhen::Queue.into(),
        )
        .unwrap();
    ctx.managed_turn = Some(smol::block_on(bounded(turn_rx.recv_async())).unwrap());
    install_root(host, root, with_request_tools(reg, ctx));
}

/// Installs {root} as {host}'s orchestration root, returning it as the
/// target a command dispatched on it pins.
pub fn install_root(host: &PluginHost, root: AgentRef, template: ToolContext) -> TrustedTarget {
    let target = TrustedTarget {
        target: root,
        template,
    };
    host.event_handle()
        .install_orchestration_services(Arc::new(AgentOrchestration::bind_root(
            Arc::default(),
            target.clone(),
        )));
    host.wait_for_worker_barrier_for_test();
    target
}

/// Installs an idle root as {host}'s orchestration root whose plugin-requested
/// commands go to {runner}, and returns its manager.
pub fn install_command_root(host: &PluginHost, runner: CommandRunner) -> AgentManagerHandle {
    let (template, _events, _cancel) = ctx_with_canned_provider();
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root = smol::block_on(manager.create_root_with_config(
        Some(effective_config(&template)),
        Vec::new(),
        None,
        |_| Ok::<_, String>(Box::new(idle_root()) as Box<dyn ActorBackend>),
    ))
    .unwrap();
    let services = AgentOrchestration::bind_root(
        Arc::default(),
        TrustedTarget {
            target: root.clone(),
            template,
        },
    );
    services.bind_commands(&root, runner);
    host.event_handle()
        .install_orchestration_services(Arc::new(services));
    host.wait_for_worker_barrier_for_test();
    manager
}

/// A raw request a Lua provider's `stream` received, as the provider cache
/// sees it: a fixed header, then one `<length>:<json>\n` frame per message
/// and nothing after the last one, so appending a message only appends bytes.
pub fn cache_view(request: &Value) -> Vec<u8> {
    let mut fields = request.as_object().expect("request is an object").clone();
    for allowed in ALLOWED_REQUEST_DIFFERENCES {
        fields.remove(*allowed);
    }
    let messages = fields
        .remove(MESSAGES_FIELD)
        .expect("request carries messages");
    let mut header: Vec<Value> = CACHE_HEADER_FIELDS
        .iter()
        .map(|field| fields.remove(*field).unwrap_or(Value::Null))
        .collect();
    header.push(Value::Object(fields));
    let mut view = serde_json::to_vec(&header).unwrap();
    for message in messages.as_array().expect("messages are an array") {
        let frame = serde_json::to_vec(message).unwrap();
        view.extend_from_slice(format!("{}:", frame.len()).as_bytes());
        view.extend_from_slice(&frame);
        view.push(b'\n');
    }
    view
}

pub fn common_prefix_len(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .take_while(|(left, right)| left == right)
        .count()
}

/// The share of {request}'s view that {baseline}'s view already sent.
pub fn cached_prefix_ratio(baseline: &[u8], request: &[u8]) -> f64 {
    common_prefix_len(baseline, request) as f64 / request.len() as f64
}

/// Who sent a captured request: `(agent_id, operation_id)`.
pub fn capture_identity(request: &Value) -> (String, String) {
    let invocation = &request[INVOCATION_FIELD];
    (
        invocation["agent_id"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        invocation["operation_id"].as_str().unwrap().to_owned(),
    )
}

/// The final attempt of each operation in {captures}, in the order the
/// operations started. Transport retries of one operation share its id.
pub fn final_attempts(captures: Vec<Value>) -> Vec<Value> {
    let mut finals: Vec<Value> = Vec::new();
    for capture in captures {
        let identity = capture_identity(&capture);
        let attempt = capture[INVOCATION_FIELD]["attempt"].as_u64();
        match finals
            .iter_mut()
            .find(|kept| capture_identity(kept) == identity)
        {
            Some(kept) if kept[INVOCATION_FIELD]["attempt"].as_u64() < attempt => *kept = capture,
            Some(_) => {}
            None => finals.push(capture),
        }
    }
    finals
}
