use super::outbox::stand_in::StandIn;
use super::outbox::test_support::FarEnd;
use super::rewind::{
    PLANNING_LABEL, PLANNING_WARNING, REWIND_WARNING, RewindEntry, rewind_entries,
};
use super::saved::saved_in;
use super::*;
use crate::app::outbox::{ForLoop, Outbox};
use crate::chat::{CANCELLED_TEXT, COMPACTING_TEXT, COMPACTION_CANCELLED};
use crate::click::{ClickTarget, PickerId, ScrollOwner, Surface};
use crate::components::file_picker::EMPTY_DIR_MSG;
use crate::components::keybindings::{KeybindContext, key as kb};
use crate::components::list_picker::ClockSample;
use crate::components::messages::RowName;
use crate::components::{Action, ExitRequest, TEST_MODEL_PROVIDER, buffer_text, key, test_model};
use crate::model_facts::ModelFacts;
use crate::repaint::expect::{OWED, QUIET};
use crate::selection::{SelectableZone, SelectionState, SelectionZone};
use crate::{BUNDLE, model_id};
use arc_swap::ArcSwap;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEventKind};
use makima_agent::CompactionOutcome;
use makima_agent::SubmissionPresentation;
use makima_agent::TurnAdmissionOptions;
use makima_agent::actor::{ActorHistory, HistoryChange};
use makima_agent::command::{CommandScope, CustomCommand};
use makima_agent::headless::{
    FrontendProfile, InteractiveHandle, InteractiveParams, spawn_interactive_with_checkpoint,
};
use makima_agent::journal::JournalCommit;
use makima_agent::journal::{SessionJournal, SessionJournalSnapshot};
use makima_agent::permissions::{PermissionAnswer, PermissionManager};
use makima_agent::session::recovery::{OpenModel, SessionSource, open_session};
use makima_agent::session::writer::SessionWriter;
use makima_agent::session::{AnswerRouter, PendingAnswer, SessionEventPump};
use makima_agent::test_util::{ForbidStoreCalls, GateStore, poll_until};
use makima_agent::tools::{
    BASH_TOOL_NAME, TASK_SPAWN_TOOL_NAME, ToolAudience, ToolRegistry, cli_tool_ctx, local_tool,
};
use makima_agent::{
    ActorBackend, AgentId, AgentInput, AgentManagerHandle, AgentMode, AgentRef, BackendResult,
    BufferSnapshot, CallRef, DoneReason, EffectiveAgentConfig, HistorySnapshot, ImageMediaType,
    ModeDefSpec, ModeRegistry, Post, PostLevel, SharedBuf, SnapshotLine, ToolDoneEvent, ToolOutput,
    ToolStartEvent, TurnCompleteEvent, TurnContext, TurnFailure, TurnFailureKind, TurnId,
    TurnOutcome,
};
use makima_client::Saved;
use makima_config::project::{GatedFile, TrustQuestion};
use makima_config::{PermissionsConfig, ProjectConfig, UiConfig};
use makima_domain::calls::ChildCalls;
use makima_domain::id::SessionRef;
use makima_lua::model_capabilities::test_support::ALL_OPTIONS;
use makima_lua::orchestration::{
    AgentOrchestration, OrchestrationServices, PinnedCommandTarget, TrustedTarget,
};
use makima_lua::path_completion::DIRECTORY_SUFFIX;
use makima_lua::test_support::EventHandleTestExt;
use makima_lua::test_support::{HintWriterHandle, hint_writer_pair};
use makima_lua::{
    AgentStatus, AgentView, BarReader, BuiltinAction, CommandArgumentItem, CommandEvent,
    HintReader, KeymapReader, NoticeLevel, RewindTarget, SessionClient, SessionServices,
    SessionView, ToastReader,
};
use makima_providers::model::FastSupport;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::test_util::offline_ids;
use makima_providers::{
    AgentError, ContentBlock, Effort, Invocation, Message, ModelCapabilities, ModelId,
    ModelIdPatch, ModelSelectionPatch, ModelSettings, ModelSettingsPatch, ProviderEvent,
    RequestDelivery, Role, StopReason, StreamResponse, ThinkingConfig, ThinkingSupport, TokenUsage,
};
use makima_providers::{IMAGE_PLACEHOLDER, PreparedProvider};
use makima_storage::session_state::{
    StateChange, StoredAgentLifecycle, StoredCancellationReason, StoredDoneReason, StoredPayload,
    StoredStateRecord, StoredTurnOrigin, StoredTurnOutcome, StoredTurnProvenance, StoredTurnResult,
    StoredTurnStatus,
};
use makima_storage::sessions::{HistorySnapshot as StoredHistorySnapshot, StoredPost};
use makima_storage::store::fault::FaultStore;
use makima_storage::store::{Store, StoreError, install};
use ratatui::layout::Rect;
use serde_json::{Value, json};
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::env;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;

impl App {
    pub(crate) fn tick(&mut self) -> Dirty {
        self.take_turn();
        self.tick_at(Instant::now())
    }

    /// A fixture has no event loop that lets it hear what came before it goes on.
    pub(crate) fn take_turn(&mut self) {
        if !self.follows_worker {
            self.hear_unshown();
        }
    }

    /// Hears all that happened in the session until now, as a fixture that changed it behind the
    /// worker's back has to before it looks. One that an event loop follows hears in its turn.
    pub(crate) fn hear_until_now(&mut self) {
        if self.follows_worker {
            return;
        }
        let Some(session) = self.queue.session().cloned() else {
            return;
        };
        session.sync().recv_timeout(SETTLE_TIMEOUT).unwrap();
        while self.hear_lines() {}
    }
}

const SETTLE_TIMEOUT: Duration = Duration::from_secs(30);
const NO_COMMAND_WINDOW: Duration = Duration::from_secs(1);
const SETTLE_POLL: Duration = Duration::from_millis(1);
const TASK_ID: &str = "task1";
const CHILD_PROMPT: &str = "Find all TODO comments";
const CHILD_REPLY: &str = "Found three TODO comments";
const SUB_TOOL_ID: &str = "sub_t1";
const TOOL_OUTPUT_LINE: &str = "hello from the subagent";
const LATE_MODEL_SPEC: &str = "ollama/glm-5";
const MODEL_SPEC_GLM4: &str = "ollama/glm-4";
const MODEL_SPEC_GPT9: &str = "openai/gpt-9";
const HINT_PLUGIN: &str = "statusline";
const HINT_TEXT: &str = "2/4 staged";
const HINT_STYLE: &str = "fg";
const RETRY_MESSAGE: &str = "overloaded";
const RETRY_DELAY: Duration = Duration::from_secs(5);
const MISSING_DIR: &str = "gone";
/// Only guards against hangs; generous so a loaded runner cannot trip it.
const WALK_TIMEOUT: Duration = Duration::from_secs(30);
const TEST_IMAGE_DATA: &str = "dGVzdA==";
const IMAGE_PATH_PASTE: &str = "file:///tmp/nonexistent.png";
const TRUST_NEVER_GRANTED: &str = "the trust grant never landed";
const RECENTS_NEVER_SAVED: &str = "the last recent model never landed";
const COMPLETED: StoredTurnStatus = StoredTurnStatus::Completed {
    reason: StoredDoneReason::EndTurn,
};
const STORED_PROMPT: &str = "a prompt from an earlier run";
const LOCAL_COMMAND_ATTACHMENTS_ERROR: &str =
    "command failed: local commands cannot include non-text content";
const RUNNING_TURN_TEXT: &str = "running turn";
const FOLDED_TEXT: &str = "folded into the running turn";
const PLAN_OPTIONS_MODEL: &str = "anthropic/claude-opus-4-6";
const PLAN_OPTIONS_OTHER: &str = "anthropic/claude-sonnet-4-6";
const PLAN_OPTIONS_LONG_MODEL: &str =
    "custom/a-long-implementation-model-identity-that-wraps-across-narrow-terminal-widths";
const PLAN_OPTIONS_PATH: &str = "model-options-plan.md";
const PLAN_OPTIONS_CHILD_PATH: &str = "child-model-options-plan.md";
const PLAN_OPTIONS_REPLACEMENT_PATH: &str = "replacement-model-options-plan.md";

fn set_zone(app: &mut App, zone: SelectionZone, area: Rect) {
    app.screen.pointer.zones.push(SelectableZone { area, zone });
}

fn build_app(dir: StateDir, writer: Option<SessionWriter>) -> App {
    build_app_with_registry(dir, writer, makima_commands::CommandRegistry::new())
}

fn build_app_with_handle(
    dir: StateDir,
    writer: Option<SessionWriter>,
    handle: makima_lua::LuaPort,
) -> App {
    build_app_with_full(
        dir,
        writer,
        makima_commands::CommandRegistry::new(),
        handle,
        UiConfig::default(),
    )
}

fn build_app_with_registry(
    dir: StateDir,
    writer: Option<SessionWriter>,
    registry: makima_commands::CommandRegistry,
) -> App {
    build_app_with_full(
        dir,
        writer,
        registry,
        makima_lua::LuaPort::disconnected_for_test(),
        UiConfig::default(),
    )
}

#[derive(Clone)]
struct TestLuaCompletion {
    handle: makima_lua::LuaPort,
    plugin: Arc<str>,
}

impl makima_commands::CommandCompletion for TestLuaCompletion {
    fn complete(
        &self,
        context: makima_commands::CompletionContext,
        _cancellation: makima_commands::CancellationToken,
    ) -> makima_commands::CommandFuture<
        Result<Vec<makima_commands::CompletionItem>, makima_commands::CompletionError>,
    > {
        let (_, cancel) = makima_agent::CancelToken::new();
        let command_generation = self
            .handle
            .command_generation_for_test(&self.plugin, &context.invoked_name);
        let context = makima_lua::CommandArgumentContext {
            command: Arc::clone(&context.invoked_name),
            plugin: Arc::clone(&self.plugin),
            args: context.arguments.to_string(),
            arg: context.argument.to_string(),
            index: context.argument_index,
            mode: context.mode.to_string(),
            session: 1,
            generation: 0,
            command_generation,
            argument_name: context.argument_name,
            argument_kind: context
                .argument_kind
                .as_ref()
                .map(|kind| kind.type_name().to_owned()),
            preceding_arguments: context.preceding_arguments.clone(),
        };
        let Some(rx) = self
            .handle
            .host_for_test()
            .collect_command_argument_items(context, cancel)
        else {
            return Box::pin(async { Ok(Vec::new()) });
        };
        Box::pin(async move {
            Ok(rx
                .recv_async()
                .await
                .unwrap_or_default()
                .into_iter()
                .map(|item| makima_commands::CompletionItem {
                    label: Arc::from(item.label),
                    insertion: Arc::from(item.insertion),
                    description: item.description.map(Arc::from),
                })
                .collect())
        })
    }

    fn lifecycle(
        &self,
        context: &makima_commands::CompletionContext,
        event: &makima_commands::CompletionLifecycleEvent,
        _cancellation: &makima_commands::CancellationToken,
    ) -> Result<(), makima_commands::CompletionError> {
        let (event, item) = match event {
            makima_commands::CompletionLifecycleEvent::Highlight(item) => (
                makima_lua::CommandArgumentLifecycle::Highlight,
                Some(makima_lua::CommandArgumentItem {
                    label: item.label.to_string(),
                    insertion: item.insertion.to_string(),
                    description: item.description.as_ref().map(ToString::to_string),
                }),
            ),
            makima_commands::CompletionLifecycleEvent::Accept(item) => (
                makima_lua::CommandArgumentLifecycle::Accept,
                Some(makima_lua::CommandArgumentItem {
                    label: item.label.to_string(),
                    insertion: item.insertion.to_string(),
                    description: item.description.as_ref().map(ToString::to_string),
                }),
            ),
            makima_commands::CompletionLifecycleEvent::Cancel => {
                (makima_lua::CommandArgumentLifecycle::Cancel, None)
            }
        };
        self.handle.host_for_test().command_argument_lifecycle(
            makima_lua::CommandArgumentContext {
                command: Arc::clone(&context.invoked_name),
                plugin: Arc::clone(&self.plugin),
                args: context.arguments.to_string(),
                arg: context.argument.to_string(),
                index: context.argument_index,
                mode: context.mode.to_string(),
                session: 1,
                generation: 0,
                command_generation: self
                    .handle
                    .command_generation_for_test(&self.plugin, &context.invoked_name),
                argument_name: context.argument_name.clone(),
                argument_kind: context
                    .argument_kind
                    .as_ref()
                    .map(|kind| kind.type_name().to_owned()),
                preceding_arguments: context.preceding_arguments.clone(),
            },
            event,
            item,
            makima_agent::CancelToken::none(),
        );
        Ok(())
    }
}

struct TestLuaCommand {
    handle: makima_lua::LuaPort,
    name: Arc<str>,
    plugin: Arc<str>,
    max_args: Option<usize>,
    completion: bool,
}

fn test_command_arguments(
    max_args: Option<usize>,
    completion: bool,
) -> makima_commands::CommandArguments {
    match (max_args, completion) {
        (Some(0), _) => makima_commands::CommandArguments::Positional(Arc::from([])),
        (_, true) => makima_commands::CommandArguments::Positional(Arc::from([
            makima_commands::PositionalArgument {
                name: Arc::from("arg"),
                kind: makima_commands::ArgumentKind::String,
                optional: true,
                variadic: max_args.is_none(),
                completion: makima_commands::CompletionPolicy::Replace,
            },
        ])),
        (Some(1), false) => makima_commands::CommandArguments::Positional(Arc::from([
            makima_commands::PositionalArgument::optional(
                "arg",
                makima_commands::ArgumentKind::String,
            ),
        ])),
        (None, false) => makima_commands::CommandArguments::raw(false),
        (Some(_), false) => makima_commands::CommandArguments::Positional(Arc::from([])),
    }
}

fn register_test_lua_command(
    registry: &makima_commands::CommandRegistry,
    command: TestLuaCommand,
) -> makima_commands::Producer {
    let producer = registry.create_producer(makima_commands::ProducerPrecedence::Plugin);
    let completion = command.completion.then(|| {
        Arc::new(TestLuaCompletion {
            handle: command.handle.clone(),
            plugin: Arc::clone(&command.plugin),
        }) as Arc<dyn makima_commands::CommandCompletion>
    });
    producer
        .replace(vec![makima_commands::Registration {
            spec: makima_commands::CommandSpec {
                name: Arc::clone(&command.name),
                aliases: Arc::from([]),
                arguments: test_command_arguments(command.max_args, command.completion),
                docs: makima_commands::CommandDocs {
                    summary: Arc::from("Lua test command"),
                    argument_hint: None,
                },
                required_capabilities: makima_commands::TargetCapabilities::default(),
            },
            behavior: command
                .handle
                .command_behavior_for_test(&command.plugin, &command.name),
            argument_completions: if command.completion {
                vec![completion]
            } else if command.max_args == Some(1) {
                vec![None]
            } else {
                Vec::new()
            },
        }])
        .unwrap();
    producer
}

fn lua_registry(
    command: TestLuaCommand,
) -> (makima_commands::CommandRegistry, makima_commands::Producer) {
    let registry = makima_commands::CommandRegistry::new();
    let producer = register_test_lua_command(&registry, command);
    (registry, producer)
}

fn lua_registry_with_commands(
    commands: Vec<TestLuaCommand>,
) -> (makima_commands::CommandRegistry, makima_commands::Producer) {
    let registry = makima_commands::CommandRegistry::new();
    let producer = registry.create_producer(makima_commands::ProducerPrecedence::Plugin);
    let registrations = commands
        .into_iter()
        .map(|command| {
            let completion = command.completion.then(|| {
                Arc::new(TestLuaCompletion {
                    handle: command.handle.clone(),
                    plugin: Arc::clone(&command.plugin),
                }) as Arc<dyn makima_commands::CommandCompletion>
            });
            makima_commands::Registration {
                spec: makima_commands::CommandSpec {
                    name: Arc::clone(&command.name),
                    aliases: Arc::from([]),
                    arguments: test_command_arguments(command.max_args, command.completion),
                    docs: makima_commands::CommandDocs {
                        summary: Arc::from("Lua test command"),
                        argument_hint: None,
                    },
                    required_capabilities: makima_commands::TargetCapabilities::default(),
                },
                behavior: command
                    .handle
                    .command_behavior_for_test(&command.plugin, &command.name),
                argument_completions: if command.completion {
                    vec![completion]
                } else if command.max_args == Some(1) {
                    vec![None]
                } else {
                    Vec::new()
                },
            }
        })
        .collect();
    producer.replace(registrations).unwrap();
    (registry, producer)
}

fn build_app_with_full(
    dir: StateDir,
    writer: Option<SessionWriter>,
    registry: makima_commands::CommandRegistry,
    handle: makima_lua::LuaPort,
    ui: UiConfig,
) -> App {
    build_app_in(Path::new("/tmp/test"), dir, writer, registry, handle, ui)
}

/// Every app of a process may have the same state dir, and each gate around
/// another one is a call more for whoever saves something.
fn gate_once(dir: &StateDir) {
    static GATES: LazyLock<Mutex<HashMap<PathBuf, Weak<dyn Store>>>> =
        LazyLock::new(Mutex::default);
    let mut gates = GATES.lock_unpoisoned();
    let Ok(store) = dir.store() else {
        return;
    };
    let gate = gates.get(dir.path()).and_then(Weak::upgrade);
    if gate.is_some_and(|gate| Arc::ptr_eq(&gate, &store)) {
        return;
    }
    let gate: Arc<dyn Store> = Arc::new(GateStore::new(store, |_| Ok(())));
    gates.insert(dir.path().to_owned(), Arc::downgrade(&gate));
    install(dir, gate);
}

fn build_app_in(
    cwd: &Path,
    dir: StateDir,
    writer: Option<SessionWriter>,
    registry: makima_commands::CommandRegistry,
    handle: makima_lua::LuaPort,
    ui: UiConfig,
) -> App {
    // `App::new` prepares under `ForbidStoreCalls`, which only a
    // `GateStore` enforces. A shared temp dir may hold no usable store.
    gate_once(&dir);
    let model = test_model();
    let command_runtime = Arc::new(crate::command_runtime::CommandRuntime::with_standard(
        &[],
        registry,
        Arc::new(crate::theme::InMemoryThemesProvider::bundled()),
    ));
    App::new(
        &model,
        AppSession::new(model.id.clone(), &cwd.to_string_lossy()),
        dir,
        McpReader::default(),
        KeymapReader::empty(),
        HintReader::empty(),
        BarReader::empty(),
        ToastReader::empty(),
        writer,
        ui,
        100,
        Arc::new(PermissionManager::new(
            PermissionsConfig {
                rules: vec![],
                ..Default::default()
            },
            PathBuf::from("/tmp"),
            makima_config::ProjectConfig::for_project(Path::new("/tmp")),
            Arc::default(),
        )),
        handle,
        Arc::new(makima_domain::ModelPolicy::default()),
        Arc::new(crate::theme::InMemoryThemesProvider::bundled()),
        command_runtime,
    )
}

fn app_with_custom_commands(commands: &[CustomCommand]) -> App {
    let dir = StateDir::from_path(env::temp_dir());
    let model = test_model();
    let handle = makima_lua::LuaPort::disconnected_for_test();
    let command_runtime = Arc::new(crate::command_runtime::CommandRuntime::with_standard(
        commands,
        makima_commands::CommandRegistry::new(),
        Arc::new(crate::theme::InMemoryThemesProvider::bundled()),
    ));
    let mut app = App::new(
        &model,
        AppSession::new(model.id.clone(), "/tmp/test"),
        dir,
        McpReader::default(),
        KeymapReader::empty(),
        HintReader::empty(),
        BarReader::empty(),
        ToastReader::empty(),
        None,
        UiConfig::default(),
        100,
        Arc::new(PermissionManager::new(
            PermissionsConfig {
                rules: vec![],
                ..Default::default()
            },
            PathBuf::from("/tmp"),
            makima_config::ProjectConfig::for_project(Path::new("/tmp")),
            Arc::default(),
        )),
        handle,
        Arc::new(ModelPolicy::default()),
        Arc::new(crate::theme::InMemoryThemesProvider::bundled()),
        command_runtime,
    );
    bind_root(&mut app, parked_root());
    app
}

pub(crate) fn test_app() -> App {
    app_with_root(parked_root())
}

/// The root's runner never starts, so queued work stays put for assertions.
fn parked_root() -> AgentRef {
    let (start_tx, start_rx) = flume::bounded(1);
    smol::block_on(
        AgentManagerHandle::new(Default::default())
            .unwrap()
            .create_root_deferred_with_config(
                Some(root_config()),
                Vec::new(),
                None,
                |_| Ok::<_, String>(Box::new(ParkedBackend(start_tx)) as Box<dyn ActorBackend>),
                start_rx,
            ),
    )
    .unwrap()
}

/// A root whose first turn is running and never finishes.
fn running_root_app() -> (App, flume::Receiver<AgentInput>) {
    let (tx, rx) = flume::unbounded();
    let root = smol::block_on(
        AgentManagerHandle::new(Default::default())
            .unwrap()
            .create_root_with_config(Some(root_config()), Vec::new(), None, |_| {
                Ok::<_, String>(Box::new(FocusedInputBackend(tx)) as Box<dyn ActorBackend>)
            }),
    )
    .unwrap();
    let actor = root.actor().unwrap();
    let mut app = app_with_root(root);
    let run_id = actor.reserve_presentation(app.run_id);
    actor
        .submit(
            AgentInput::new(RUNNING_TURN_TEXT.into(), Vec::new()),
            None,
            String::new(),
            TurnAdmissionOptions {
                presentation: SubmissionPresentation {
                    id: Some(run_id),
                    already_displayed: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
    app.record_run_start(run_id);
    rx.recv_timeout(SETTLE_TIMEOUT).unwrap();
    app.hear_until_now();
    (app, rx)
}

fn app_with_root(root: AgentRef) -> App {
    let dir = StateDir::from_path(env::temp_dir());
    let mut app = build_app(dir.clone(), None);
    bind_root(&mut app, root);
    app
}

fn root_config() -> EffectiveAgentConfig {
    EffectiveAgentConfig::new(
        makima_agent::RunSettings {
            provider: cli_tool_ctx(std::env::current_dir().unwrap()).provider,
            model: test_model(),
            fast: false,
            workflow: false,
            thinking: Default::default(),
        },
        AgentMode::Build,
    )
    .with_mode_def(makima_agent::ModeRegistry::builtin().get(&makima_agent::ModeId::Build))
}

fn permissions(app: &App) -> &PermissionManager {
    app.fixture.permissions.as_ref().unwrap()
}

fn set_yolo(app: &mut App, enabled: bool) {
    permissions(app).set_yolo(enabled);
    app.hear_until_now();
}

fn root_actor(app: &App) -> makima_agent::actor::AgentActorHandle {
    app.root_actor().unwrap()
}

/// Has the root take {run_id} as a run that the UI shows, and lets the app hear it.
fn observe_root_presentation(app: &mut App, run_id: u64) {
    root_actor(app).observe_presentation(run_id);
    app.hear_until_now();
}

fn root_submissions(app: &App) -> Vec<String> {
    root_actor(app)
        .pending_submissions()
        .into_iter()
        .map(|entry| entry.text)
        .collect()
}

fn commit_root_config(app: &mut App, change: makima_agent::actor::ConfigChange) {
    commit_config(&root_actor(app), change);
    app.hear_until_now();
}

fn commit_config(
    actor: &makima_agent::actor::AgentActorHandle,
    change: makima_agent::actor::ConfigChange,
) {
    smol::block_on(
        actor
            .reserve_prepared_operation(None)
            .unwrap()
            .commit_when_ready(Some(change)),
    )
    .unwrap();
}

/// Commits `mode` on the root and follows it the way the event loop does.
fn set_root_mode(app: &mut App, mode: Mode) {
    let mode_def = app
        .lua_event_handle
        .host_for_test()
        .mode_registry()
        .get(&makima_agent::ModeId::parse(mode.id_key()))
        .unwrap_or_else(|| makima_agent::ModeDef::default_for(makima_agent::ModeId::Build));
    let agent_mode = match mode {
        Mode::Build => AgentMode::Build,
        Mode::Plan => {
            if app.state.plan.path().is_none() {
                app.state.plan = PlanState::Drafting(
                    makima_storage::plans::new_plan_path(&app.storage()).unwrap(),
                );
            }
            AgentMode::Plan(app.state.plan.path().unwrap().to_path_buf())
        }
        Mode::Custom(name) => AgentMode::Custom(makima_agent::ModeId::Custom(name)),
    };
    let previous = app.root_config().mode.clone();
    commit_root_config(
        app,
        makima_agent::actor::ConfigChange::Mode {
            mode: agent_mode.clone(),
            mode_def: Some(mode_def),
        },
    );
    if let Some(path) = agent_mode.plan_path() {
        let root = selected_agent(app);
        if let Some(edit) = makima_agent::plan_state::allocation_edit(&root, path).unwrap() {
            root.manager()
                .journal()
                .commit(JournalCommit {
                    state_edits: vec![edit],
                    ..Default::default()
                })
                .unwrap();
        }
    }
    app.hear_until_now();
    app.project_root_mode(&previous, &agent_mode);
}

fn commit_root_model(app: &mut App, model: Model) {
    commit_model(&root_actor(app), model);
    app.hear_until_now();
}

fn commit_model(actor: &makima_agent::actor::AgentActorHandle, model: Model) {
    commit_config(
        actor,
        makima_agent::actor::ConfigChange::Patch(makima_agent::actor::ConfigPatch {
            model: Some(PreparedProvider {
                provider: cli_tool_ctx(std::env::current_dir().unwrap()).provider,
                model,
            }),
            ..Default::default()
        }),
    );
}

pub(crate) fn bind_root(app: &mut App, root: AgentRef) {
    let (stream, raw) = flume::unbounded();
    let router = AnswerRouter::default();
    let orchestration = Arc::new(AgentOrchestration::default());
    orchestration.register_root(trusted(&root), None);
    let commands = app.fixture.command_runtime.prepare_target().activate(
        root.clone(),
        Arc::clone(&orchestration),
        None,
    );
    app.fixture.orchestration = Some(orchestration);
    app.fixture.commands = Some(commands.clone());
    let source = makima_lua::SessionSource::new(root.clone(), &SessionEventPump::new(raw))
        .with_services(SessionServices {
            commands: Some(commands),
            answers: router.clone(),
            permissions: app.fixture.permissions.clone(),
            ..Default::default()
        });
    let client = smol::block_on(
        app.lua_event_handle
            .open_for_test(root.id().to_string(), source),
    )
    .unwrap();
    let outbox = Outbox::of(&client);
    app.connect_session(client, outbox, root.id());
    app.hear_until_now();
    app.fixture.stand_in.is_on = true;
    app.fixture.root = Some(root.clone());
    app.fixture.asks = Some(AskFixture { router, stream });
    app.chats[0].agent_id = Some(root.id());
    bind_actor_target(app, root);
    app.sync_focused_queue();
}

/// Owns the runner's start sender so the deferred runner stays parked, and
/// with it every queued submission, for as long as the actor lives.
struct ParkedBackend(#[allow(dead_code)] flume::Sender<()>);

impl ActorBackend for ParkedBackend {
    fn run_turn<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: AgentInput,
        _: makima_agent::WorkKind,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(std::future::pending())
    }

    fn run_compact<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(std::future::pending())
    }
}

pub(crate) fn actor_presentation_app(target: AgentRef, run_id: u64) -> App {
    let mut app = app_with_root(target);
    app.fixture.stand_in.has_journal = true;
    app.run_id = run_id;
    app
}

/// Hands {envelope}, which the test took from the agent's own stream, to the app after all that the
/// session said until now, as the session's stream would bring it.
pub(crate) fn hand_event(app: &mut App, envelope: Envelope) -> Vec<Action> {
    app.hear_until_now();
    app.update(Msg::Agent(Box::new(envelope)))
}

pub(crate) fn assert_actor_response(app: &mut App, response: &str) {
    app.hear_until_now();
    assert_eq!(app.main_chat().last_message_text(), response);
}

pub(crate) fn assert_actor_presentation(app: &mut App, run_id: u64, response: &str, text: &str) {
    assert_eq!(app.run_id, run_id);
    assert!(
        !app.main_chat().streaming_text_is_empty(),
        "missing streamed response: {response}"
    );
    assert!((0..app.main_chat().message_count()).any(|index| {
        app.main_chat()
            .message_at(index)
            .is_some_and(|message| message.text == text)
    }));
    assert_eq!(app.status, Status::Streaming);
}

/// A `test_app` past its idle splash, whose drifting starfield would mask
/// every other cadence.
fn app_without_splash() -> App {
    let mut app = streaming_app();
    app.update(agent_msg(AgentEvent::TextDelta { text: "hi".into() }));
    app.update(done_event());
    app.hear_until_now();
    app
}

/// Hands back the slot providers publish their model lists into, since the app
/// keeps no handle to it once the picker owns it.
fn app_with_model_slot() -> (App, ModelFacts) {
    let mut app = test_app();
    let models = install_model_slot(&mut app);
    (app, models)
}

fn install_model_slot(app: &mut App) -> ModelFacts {
    let resolved = [
        PLAN_OPTIONS_MODEL,
        PLAN_OPTIONS_OTHER,
        PLAN_OPTIONS_LONG_MODEL,
        LATE_MODEL_SPEC,
    ]
    .map(|spec| (spec, ALL_OPTIONS));
    let models = ModelFacts::seeded(&resolved, &[]);
    show_models(app, &models);
    models
}

fn show_models(app: &mut App, models: &ModelFacts) {
    app.models = models.clone();
    app.model_picker = ModelPicker::new(models.clone());
}

/// Hands back the end a plugin publishes hints through. That is the Lua thread
/// in production, and this test here. Seeding the watch from the new reader is
/// what `App::new` does, and skipping it would make the first poll report the
/// swap itself.
fn app_with_hints() -> (App, HintWriterHandle) {
    let (writer, reader) = hint_writer_pair();
    let mut app = test_app();
    app.hints = Watch::seeded(reader.load_full());
    app.hint_reader = reader;
    (app, writer)
}

fn tempdir_app() -> (TempDir, StateDir, SessionWriter, App) {
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let mut app = build_app(dir.clone(), None);
    let root = parked_root();
    app.edit_session_fixture(|session| session.bind_root_id(root.id()).unwrap());
    bind_root(&mut app, root);
    let writer = SessionWriter::open_session(&dir, &app.session_fixture()).unwrap();
    app.journal().unwrap().bind_writer(writer.clone()).unwrap();
    (tmp, dir, writer, app)
}

fn mouse_event(kind: MouseEventKind, column: u16, row: u16) -> Msg {
    Msg::Mouse(MouseEvent {
        kind,
        column,
        row,
        modifiers: KeyModifiers::NONE,
    })
}

fn agent_msg(event: AgentEvent) -> Msg {
    agent_msg_with_run_id(event, 1)
}

/// Actor work stamped with the given presentation. Tests use the presentation
/// number as their run id, matching what admission now owns.
fn agent_msg_with_run_id(event: AgentEvent, presentation: u64) -> Msg {
    Msg::Agent(Box::new(Envelope {
        event,
        subagent: None,
        identity: Some(work_identity(presentation)),
    }))
}

pub(crate) fn work_identity(presentation: u64) -> makima_agent::ActorWorkIdentity {
    makima_agent::ActorWorkIdentity::new(
        AgentId::generate(),
        makima_agent::ActorWorkKind::Control {
            operation_id: presentation,
        },
        presentation,
    )
}

fn done() -> AgentEvent {
    AgentEvent::TurnOutcome(TurnOutcome::completed(
        AgentId::generate(),
        TurnId::generate(),
        TokenUsage::default(),
        1,
        DoneReason::EndTurn,
    ))
}

fn done_event() -> Msg {
    agent_msg(done())
}

thread_local! {
    static SUBAGENT_IDS: RefCell<HashMap<String, AgentId>> = RefCell::new(HashMap::new());
}

fn subagent_info(parent_id: &str, name: &str) -> SubagentInfo {
    let agent_id = SUBAGENT_IDS.with(|agent_ids| {
        *agent_ids
            .borrow_mut()
            .entry(parent_id.to_owned())
            .or_insert_with(AgentId::generate)
    });
    subagent_info_for_agent(agent_id, parent_id, name)
}

fn subagent_info_for_agent(agent_id: AgentId, parent_id: &str, name: &str) -> SubagentInfo {
    SubagentInfo {
        agent_id,
        parent_agent_id: None,
        parent_tool_use_id: parent_id.into(),
        name: name.into(),
        prompt: None,
        model: None,
        opts: None,
    }
}

const POST_TEXT: &str = "review found issues";
/// No run uses it, so a post must get past the stale-run filter.
const UNRELATED_RUN_ID: u64 = 99;

fn post_msg(subagent: Option<SubagentInfo>) -> Msg {
    Msg::Agent(Box::new(Envelope {
        event: AgentEvent::Post(Post {
            text: POST_TEXT.into(),
            level: PostLevel::Error,
            agent: None,
        }),
        subagent,
        identity: Some(work_identity(UNRELATED_RUN_ID)),
    }))
}

fn assert_last_is_post(chat: &Chat) {
    assert_eq!(chat.last_message_text(), POST_TEXT);
    assert_eq!(
        chat.last_message_role(),
        Some(&DisplayRole::Post(PostLevel::Error))
    );
}

fn assistant_text(text: &str) -> Message {
    Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text { text: text.into() }],
        ..Default::default()
    }
}

fn subagent_msg(event: AgentEvent, parent_id: &str, name: Option<&str>) -> Msg {
    subagent_msg_with_run_id(event, parent_id, name, 1)
}

fn subagent_msg_with_run_id(
    event: AgentEvent,
    parent_id: &str,
    name: Option<&str>,
    presentation: u64,
) -> Msg {
    Msg::Agent(Box::new(Envelope {
        event,
        subagent: Some(subagent_info(parent_id, name.unwrap_or("Agent"))),
        identity: Some(work_identity(presentation)),
    }))
}

fn subagent_msg_with_prompt(
    event: AgentEvent,
    parent_id: &str,
    name: Option<&str>,
    prompt: Option<&str>,
) -> Msg {
    let mut info = subagent_info(parent_id, name.unwrap_or("Agent"));
    info.prompt = prompt.map(String::from);
    Msg::Agent(Box::new(Envelope {
        event,
        subagent: Some(info),
        identity: Some(work_identity(1)),
    }))
}

fn subagent_msg_with_model(event: AgentEvent, parent_id: &str, name: &str, model: ModelId) -> Msg {
    let mut info = subagent_info(parent_id, name);
    info.model = Some(model);
    Msg::Agent(Box::new(Envelope {
        event,
        subagent: Some(info),
        identity: Some(work_identity(1)),
    }))
}

fn tool_start(id: &str, tool: &str) -> AgentEvent {
    tool_start_with(&id.into(), tool, None)
}

fn tool_start_with(call: &CallRef, tool: &str, children: Option<ChildCalls>) -> AgentEvent {
    AgentEvent::ToolStart(Box::new(ToolStartEvent {
        call: call.clone(),
        tool: tool.into(),
        summary: call.id.clone(),
        annotation: None,
        input: None,
        raw_input: None,
        output: None,
        render_header: None,
        children,
    }))
}

const DRAWN_SECRET: &str = "key=secret";

/// A running bash {call} that draws [`DRAWN_SECRET`] into the returned body.
fn secret_drawn_by(call: &CallRef) -> (Arc<SharedBuf>, [AgentEvent; 2]) {
    let body = Arc::new(SharedBuf::new());
    body.append(SnapshotLine::plain(DRAWN_SECRET.into()));
    let drawn = AgentEvent::LiveToolBuf {
        call: call.clone(),
        body: Arc::clone(&body),
    };
    (body, [tool_start_with(call, BASH_TOOL_NAME, None), drawn])
}

fn turn_complete(usage: TokenUsage, model: ModelId, cost: Option<f64>) -> AgentEvent {
    AgentEvent::TurnComplete(Box::new(TurnCompleteEvent {
        message: Default::default(),
        usage,
        model,
        cost,
        context_size: None,
        context_window: 0,
    }))
}

fn tool_results_submitted() -> AgentEvent {
    AgentEvent::ToolResultsSubmitted {
        message: Box::new(Message::user(String::new())),
    }
}

fn with_text(app: &mut App) {
    app.update(Msg::Key(key(KeyCode::Char('h'))));
    app.update(Msg::Key(key(KeyCode::Char('i'))));
}

fn with_image(app: &mut App) {
    let img = ImageSource::new(ImageMediaType::Png, Arc::from(TEST_IMAGE_DATA));
    app.input_box.attach_image(img);
}

/// Shift+Home to Shift+End over whatever the input holds.
fn select_input(app: &mut App) {
    app.update(Msg::Key(key(KeyCode::Home)));
    app.update(Msg::Key(KeyEvent::new(KeyCode::End, KeyModifiers::SHIFT)));
}

fn idle_app() -> App {
    let mut app = test_app();
    app.status = Status::Idle;
    app
}

fn quits(app: &App, actions: &[Action]) -> bool {
    app.exit_request == ExitRequest::Success && matches!(actions, [Action::ManualExit])
}

fn cancels(app: &App, actions: &[Action]) -> bool {
    app.exit_request != ExitRequest::Success && matches!(actions.first(), Some(Action::CancelAgent))
}

const STRATEGY_FAILURE: &str = "no compaction strategy is available";

const COMPACTION_STRATEGY: &str = "summary";
const CHECKPOINT_SUMMARY: &str = "The parser fix landed; next run the tests.";
const OLD_QUESTION: &str = "what broke the parser?";
const OLD_ANSWER: &str = "a missing bracket";
const BEFORE_TOKENS: u32 = 120_000;
const AFTER_TOKENS: u32 = 8_000;
const COMPACTING_ROW: &str = "Compacting context (summary)…";
const COMPACTED_ROW: &str = "Context compacted (summary, 120.0k → 8.0k tokens)";
const STRATEGY_FAILED_ROW: &str = "Compaction failed: no compaction strategy is available";
const SCREEN: Rect = Rect::new(0, 0, 100, 30);

fn compaction_started() -> AgentEvent {
    AgentEvent::CompactionStarted {
        strategy: COMPACTION_STRATEGY.into(),
        context_size: BEFORE_TOKENS,
        context_window: crate::components::TEST_CONTEXT_WINDOW,
    }
}

fn compaction_done(status: CompactionStatus, error: Option<&str>) -> AgentEvent {
    let completed = status == CompactionStatus::Completed;
    AgentEvent::CompactionDone {
        status,
        context_size: completed.then_some(AFTER_TOKENS),
        summary: completed.then(|| CHECKPOINT_SUMMARY.into()),
        error: error.map(str::to_owned),
        cost: None,
        reported: false,
    }
}

fn show_old_conversation(chat: &mut Chat) {
    chat.push_user_message(OLD_QUESTION);
    chat.push(DisplayMessage::new(
        DisplayRole::Assistant,
        OLD_ANSWER.into(),
    ));
}

/// The screen and whether the focused chat's view says it is busy, which
/// spins the bar.
fn compaction_screen(app: &mut App) -> (String, bool) {
    let rows = rendered_rows(app, SCREEN.width, SCREEN.height);
    let spinning = agent_view(app, app.active_chat).status == AgentStatus::Streaming;
    (rows.join("\n"), spinning)
}

fn assert_settled_row(screen: &str, status: CompactionStatus, row: &str) {
    assert!(screen.contains(row), "missing {row:?} in:\n{screen}");
    assert!(
        !screen.contains(COMPACTING_TEXT),
        "row still running:\n{screen}"
    );
    assert_eq!(
        screen.contains(CHECKPOINT_SUMMARY),
        status == CompactionStatus::Completed,
        "summary shown only after a completed compaction:\n{screen}"
    );
    for old in [OLD_QUESTION, OLD_ANSWER] {
        assert!(screen.contains(old), "old message {old:?} left:\n{screen}");
    }
}

fn bind_test_session_root(app: &mut App) -> AgentId {
    let root = app
        .typed_journal()
        .root_agent_id()
        .unwrap_or_else(|| app.chats[0].agent_id.unwrap_or_else(AgentId::generate));
    app.edit_session_fixture(|session| session.bind_root_id(root).unwrap());
    root
}

fn register_restored_child(app: &mut App, id: AgentId, parent: AgentId, key: &str, label: &str) {
    let mut session = app.session_fixture();
    let mut record = session.agents()[&parent].clone();
    record.id = id;
    record.parent = Some(parent);
    record.depth += 1;
    record.transcript_key = key.into();
    record.label = Some(label.into());
    record.lifecycle = StoredAgentLifecycle::Closed;
    let seq = session.next_state_seq();
    record.created_seq = seq;
    record.updated_seq = seq;
    session.push_agent_revision(seq, record);
    app.set_session_fixture(&session);
}

fn commit_fixture_history(app: &mut App, agent_id: AgentId, history: HistorySnapshot) {
    let journal = app.journal().unwrap();
    journal
        .commit(JournalCommit {
            histories: [(agent_id, history)].into(),
            managed_histories: [agent_id].into(),
            ..Default::default()
        })
        .unwrap();
    app.follow_saved();
}

fn queued_msg(text: &str) -> QueuedMessage {
    QueuedMessage {
        text: text.into(),
        images: vec![],
    }
}

fn app_with_queued_message() -> App {
    let mut app = streaming_app();
    app.queue_and_notify(queued_msg("queued"));
    app
}

fn type_and_submit(app: &mut App, text: &str) -> Vec<Action> {
    for c in text.chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    if text.trim_start().starts_with('/') {
        settle_command_palette(app);
    }
    app.press_enter()
}

fn cancel_app(app: &mut App) {
    let agent = app.selected_agent_id().unwrap();
    app.last_esc = Some(Instant::now());
    app.update(Msg::Key(key(KeyCode::Esc)));
    hear_the_stop(app, agent);
}

/// Waits until the app heard the worker answer the stop of {agent}. A key waits for that answer only
/// for one turn, and shows the stop once it comes.
pub(crate) fn hear_the_stop(app: &mut App, agent: AgentId) {
    wait_for(
        || {
            app.hear_until_now();
            !app.is_stopping(agent)
        },
        "the stop was not answered",
    );
}

fn error_app(app: &mut App) {
    const FAILURE: &str = "fixture control failed";
    app.update(agent_msg(AgentEvent::ControlError {
        message: FAILURE.into(),
    }));
}

fn cmd(name: &str) -> ParsedCommand {
    ParsedCommand {
        name: name.to_string(),
        args: String::new(),
    }
}

/// Waits until `cond` holds. The deadline is a hang detector with generous
/// headroom, not a runtime budget: the matcher and probe threads answering
/// these conditions legitimately stall for seconds under CI contention.
fn wait_for(mut cond: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting: {what}");
        std::thread::sleep(SETTLE_POLL);
    }
}

fn wait_for_receiver<T>(receiver: &flume::Receiver<T>, what: &str) -> T {
    receiver
        .recv_timeout(SETTLE_TIMEOUT)
        .unwrap_or_else(|_| panic!("timed out waiting: {what}"))
}

pub(crate) fn settle_command_matcher(app: &mut App) {
    app.command_palette.settle_matcher();
}

pub(crate) fn settle_command_palette(app: &mut App) {
    wait_for(
        || {
            let _ = app.tick();
            app.command_palette.cadence() != Cadence::PENDING
        },
        "command palette did not settle",
    );
}

#[test]
fn undo_takes_back_a_paste_then_the_typed_words() {
    let mut app = test_app();
    for c in "fix  this ".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    app.update(Msg::Paste("pasted\nacross\nlines".into()));

    for expected in ["fix  this ", "fix  ", ""] {
        app.update(Msg::Key(kb::UNDO.to_key_event()));
        assert_eq!(app.input_box.buffer.value(), expected);
    }
}

#[test]
fn undo_does_not_bring_back_a_sent_prompt() {
    let mut app = test_app();
    type_and_submit(&mut app, "sent prompt");
    assert!(app.input_box.is_empty());

    app.update(Msg::Key(kb::UNDO.to_key_event()));

    assert!(app.input_box.is_empty());
}

fn type_slash(app: &mut App) {
    app.update(Msg::Key(key(KeyCode::Char('/'))));
    settle_command_palette(app);
}

fn lifecycle_app() -> (
    App,
    makima_lua::test_support::RequestProbe,
    makima_commands::Producer,
) {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let registry = makima_commands::CommandRegistry::new();
    let producer = register_test_lua_command(
        &registry,
        TestLuaCommand {
            handle: handle.clone(),
            name: Arc::from("/deploy"),
            plugin: Arc::from("deploy"),
            max_args: Some(1),
            completion: true,
        },
    );
    let mut app = build_app_with_full(dir.clone(), None, registry, handle, UiConfig::default());
    app.input_box.set_input("/deploy a".into());
    let _ = app.command_palette.sync("/deploy a");
    settle_command_palette(&mut app);
    app.command_palette
        .sync_arguments("/deploy a", 9, app.root_mode().id_key());
    let items = vec![CommandArgumentItem {
        label: "alpha".into(),
        insertion: "alpha".into(),
        description: None,
    }];
    wait_for(
        || probe.try_finish_command_arguments(items.clone()).is_some(),
        "completion request was not sent",
    );
    wait_for(
        || app.command_palette.poll_arguments() == Dirty::YES,
        "completion result was not applied",
    );
    let _ = probe.try_finish_command_argument_lifecycle(NO_COMMAND_WINDOW);
    (app, probe, producer)
}

const SUBAGENT_NAME: &str = "research";
const SUB_TOKENS: TokenUsage = TokenUsage {
    input: 1_000,
    output: 200,
    cache_creation: 300,
    cache_read: 400,
};
const SUB_COST: Option<f64> = Some(0.007);
const MAIN_TOKENS: TokenUsage = TokenUsage {
    input: 500,
    output: 100,
    cache_creation: 0,
    cache_read: 0,
};
const MAIN_COST: Option<f64> = Some(0.002);

fn sub_turn_complete() -> Msg {
    subagent_msg(
        turn_complete(
            SUB_TOKENS,
            ModelId::new(TEST_MODEL_PROVIDER, "child-model"),
            SUB_COST,
        ),
        TASK_ID,
        Some(SUBAGENT_NAME),
    )
}

/// Built with the header's own formatter: these tests pin which tool gets the
/// usage, not how it is spelled (makima-providers covers the spelling).
fn sub_usage_text() -> String {
    SUB_TOKENS.format_sum_cost(SUB_COST)
}

fn finish_subagent(app: &mut App, id: &str, is_error: bool) {
    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: id.into(),
        tool: TASK_SPAWN_TOOL_NAME.into(),
        output: ToolOutput::Plain("result".into()),
        is_error,
        annotation: None,
        written_path: None,
        run: None,
        cut_short: false,
        answers: Default::default(),
    }))));
}

fn finish_subagent_task(app: &mut App, is_error: bool) {
    finish_subagent(app, TASK_ID, is_error);
}

fn open_tasks_picker(app: &mut App) {
    for c in "/tasks".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    settle_command_palette(app);
    app.press_enter();
}

fn clock_at(time: SystemTime) -> ClockSample {
    ClockSample {
        unix: time.duration_since(UNIX_EPOCH).unwrap(),
    }
}

fn picker_rows(picker: &mut ListPicker<TaskEntry>, now: &ClockSample) -> Vec<String> {
    let area = Rect::new(0, 0, 80, 24);
    let backend = ratatui::backend::TestBackend::new(area.width, area.height);
    let mut terminal = ratatui::Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| {
            picker.view_at(frame, area, now);
        })
        .unwrap();
    let buf = terminal.backend().buffer();
    (0..area.height)
        .map(|y| {
            (0..area.width)
                .map(|x| {
                    buf.cell(ratatui::layout::Position::new(x, y))
                        .map(|c| c.symbol())
                        .unwrap_or(" ")
                })
                .collect()
        })
        .collect()
}

fn turn_delta(agent_id: AgentId, turn_id: TurnId) -> Msg {
    Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TextDelta { text: "x".into() },
        subagent: Some(subagent_info_for_agent(agent_id, TASK_ID, TASK_ID)),
        identity: Some(makima_agent::ActorWorkIdentity::new(
            agent_id,
            makima_agent::ActorWorkKind::Turn {
                operation_id: 1,
                turn_id,
            },
            1,
        )),
    }))
}

fn render_app(app: &mut App, width: u16, height: u16) {
    let backend = ratatui::backend::TestBackend::new(width, height);
    let mut terminal = ratatui::Terminal::new(backend).unwrap();
    terminal.draw(|frame| app.view(frame)).unwrap();
}

fn hit_center(app: &App, target: ClickTarget) -> (u16, u16) {
    let rect = app
        .screen
        .pointer
        .hits
        .rect_of(target)
        .expect("target is registered");
    (rect.x + rect.width / 2, rect.y + rect.height / 2)
}

/// What a bar plugin reads about chat {index}.
fn agent_view(app: &App, index: usize) -> AgentView {
    let mut view = AgentView::default();
    app.fill_agent_view(&app.session_key, index, &mut view);
    view
}

/// What a bar plugin reads about the focused session.
fn session_view(app: &App) -> SessionView {
    let mut view = SessionView::default();
    app.fill_session_view(true, &mut view);
    view
}

fn click_target(app: &mut App, target: ClickTarget) -> Vec<Action> {
    render_app(app, 100, 40);
    let (x, y) = hit_center(app, target);
    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), x, y));
    app.update(mouse_event(MouseEventKind::Up(MouseButton::Left), x, y))
}

#[derive(Clone, Copy, Debug)]
enum ScrollbarFixture {
    Model,
    Task,
    Input,
    Search,
    Help,
    Split,
    Float,
    Transcript,
    LongTranscript,
}

const SCROLLBAR_ROWS: usize = 80;
const PINNED_TOP: &str = "pinned header";
const PINNED_BOTTOM: &str = "pinned footer";

fn scrollbar_fixture(fixture: ScrollbarFixture) -> (App, ScrollOwner) {
    let mut app = app_without_splash();
    let owner = match fixture {
        ScrollbarFixture::Model => {
            app = app_with_tall_model_picker();
            ScrollOwner::Picker(PickerId::Model)
        }
        ScrollbarFixture::Task => {
            for i in 0..SCROLLBAR_ROWS {
                app = with_subagent(app, &format!("scroll-task-{i}"));
            }
            app.open_tasks();
            ScrollOwner::Picker(PickerId::Task)
        }
        ScrollbarFixture::Input => {
            app.update(Msg::Paste(
                (0..SCROLLBAR_ROWS)
                    .map(|i| format!("draft row {i}"))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ));
            ScrollOwner::Input
        }
        ScrollbarFixture::Search => {
            app = middle_scroll_transcript();
            open_search(&mut app);
            app.update(Msg::Paste("transcript".into()));
            ScrollOwner::Picker(PickerId::Search)
        }
        ScrollbarFixture::Help => {
            app.help_modal.toggle();
            ScrollOwner::Help
        }
        ScrollbarFixture::Split | ScrollbarFixture::Float => {
            open_scrollbar_window(
                &mut app,
                if matches!(fixture, ScrollbarFixture::Split) {
                    makima_lua::Split::Above
                } else {
                    makima_lua::Split::None
                },
            );
            ScrollOwner::Float(0)
        }
        ScrollbarFixture::Transcript => {
            app = middle_scroll_transcript();
            ScrollOwner::Messages
        }
        ScrollbarFixture::LongTranscript => {
            for _ in 0..3 {
                app.active_chat().push(DisplayMessage::new(
                    DisplayRole::User,
                    "row\n".repeat(usize::from(u16::MAX) / 2),
                ));
            }
            ScrollOwner::Messages
        }
    };
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    assert!(
        app.screen
            .pointer
            .hits
            .rect_of(ClickTarget::Scrollbar(owner))
            .is_some()
    );
    (app, owner)
}

fn open_scrollbar_window(app: &mut App, split: makima_lua::Split) {
    let buf = Arc::new(makima_agent::SharedBuf::new());
    buf.append(makima_agent::SnapshotLine::plain(PINNED_TOP.into()));
    for i in 0..SCROLLBAR_ROWS {
        buf.append(makima_agent::SnapshotLine::plain(format!("window row {i}")));
    }
    buf.append(makima_agent::SnapshotLine::plain(PINNED_BOTTOM.into()));
    let config = makima_lua::FloatConfig {
        width: makima_lua::Dimension::Abs(40),
        height: makima_lua::Dimension::Abs(10),
        reserved_top: 1,
        reserved_bottom: 1,
        split,
        ..makima_lua::FloatConfig::default()
    };
    let (event_tx, _event_rx) = flume::bounded(8);
    let (cmd_tx, cmd_rx) = flume::bounded(8);
    app.screen.floats.open(buf, config, false, event_tx, cmd_rx);
    // A window goes once its plugin lets go of it.
    std::mem::forget(cmd_tx);
}

fn scrollbar_mouse_frame(app: &mut App, kind: MouseEventKind, x: u16, y: u16) {
    assert!(app.update(mouse_event(kind, x, y)).is_empty());
    render_app(app, RENDER_AREA.width, RENDER_AREA.height);
    assert!(app.screen.pointer.selection.is_none());
    assert!(app.screen.pointer.pressed.is_none());
}

fn scrollbar_selection(app: &App) -> (Option<usize>, Option<RowName>, usize, usize) {
    (
        app.task_picker.selected_index(),
        app.screen.search.current_row().cloned(),
        app.input_box.buffer.cursor_byte_offset(),
        app.active_chat,
    )
}

fn rendered_rows(app: &mut App, width: u16, height: u16) -> Vec<String> {
    let backend = ratatui::backend::TestBackend::new(width, height);
    let mut terminal = ratatui::Terminal::new(backend).unwrap();
    terminal.draw(|frame| app.view(frame)).unwrap();
    let buf = terminal.backend().buffer();
    (0..height)
        .map(|y| {
            (0..width)
                .map(|x| {
                    buf.cell(ratatui::layout::Position::new(x, y))
                        .map(|c| c.symbol())
                        .unwrap_or(" ")
                })
                .collect()
        })
        .collect()
}

fn push_turn_result(
    app: &mut App,
    agent_id: AgentId,
    turn_id: TurnId,
    context_size: u32,
    status: StoredTurnStatus,
) {
    let mut session = app.session_fixture();
    let result = StoredTurnResult {
        outcome: StoredTurnOutcome {
            agent_id,
            turn_id,
            usage: Default::default(),
            num_turns: 1,
            cost: None,
            list_cost: None,
            context_size,
            context_window: 0,
            measured_tip: None,
            request_end: None,
            status,
        },
        text: StoredPayload::Inline(String::new()),
        output: StoredPayload::Inline(Vec::new()),
        provenance: StoredTurnProvenance {
            origin: StoredTurnOrigin::User,
            plugin: None,
            plugin_generation: None,
            source_agent: None,
            source_turn: None,
        },
        duration_ms: 0,
        background_calls: Vec::new(),
    };
    let seq = session.next_state_seq();
    session.push_state(StoredStateRecord {
        seq,
        agent: Some(agent_id),
        generation: 0,
        change: StateChange::Turn {
            turn: turn_id,
            result,
        },
    });
    app.set_session_fixture(&session);
}

fn streaming_app() -> App {
    running_root_app().0
}

fn app_with_subagent_id(id: &str) -> App {
    with_subagent(streaming_app(), id)
}

fn with_subagent(mut app: App, id: &str) -> App {
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "x".into() },
        id,
        Some("research"),
    ));
    app
}

fn app_with_subagent() -> App {
    app_with_subagent_id(TASK_ID)
}

fn add_picker_agent(app: &mut App, agent_id: AgentId, parent_id: AgentId, name: &str) {
    let mut info = subagent_info_for_agent(agent_id, name, name);
    info.parent_agent_id = Some(parent_id);
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TextDelta { text: "x".into() },
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));
}

const OVERLAY_BLOCKED_KEYS: &[KeyEvent] = &[
    KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL),
    kb::SCROLL_HALF_UP.to_key_event(),
    kb::SCROLL_HALF_DOWN.to_key_event(),
    kb::HELP.to_key_event(),
];

fn open_help(app: &mut App) {
    app.help_modal.toggle();
}

fn open_search(app: &mut App) {
    app.screen.open_search(app.chats[0].panel_mut());
}

fn focus_queue(app: &mut App) {
    app.status = Status::Streaming;
    app.run_id = 1;
    app.queue_and_notify(queued_msg("q"));
    app.queue.set_focus_at(0);
}

const COMPACT_GUIDANCE: &str = "keep the failing test names";
const COMPACT_WITH_GUIDANCE: &str = "/compact keep the failing test names";

/// Nothing wakes the loop when a background thread drops an answer into a
/// shared slot, so `tick` has to go and look. The tick that first sees it is
/// also the only one allowed to claim a frame: `tick` runs on every turn of the
/// loop, so a poller that keeps saying yes never lets it sleep again.
#[track_caller]
/// A command of the user beside {agent}. The test says how it goes.
fn start_shell(app: &mut App, agent: AgentId, command: &str) -> (FarEnd, String) {
    let far = app.far_end();
    let known = app.running_shells();
    let images = Vec::new();
    let text = format!("! {command}");
    app.send(agent, Submission { text, images }, false).unwrap();
    app.follow_outbox();
    let mut ids = app.running_shells().into_iter();
    let id = ids.find(|id| !known.contains(id)).unwrap();
    (far, id)
}

fn end_shell(app: &mut App, far: &FarEnd, id: &str, output: &str) {
    end_shell_with(app, far, id, output, false);
}

fn end_shell_with(app: &mut App, far: &FarEnd, id: &str, output: &str, is_error: bool) {
    far.tells_of_shell(
        id,
        &serde_json::json!({ "type": "done", "output": output, "is_error": is_error }),
    );
    app.hear_lines();
}

fn assert_owes_one_frame(app: &mut App, arrival: impl FnOnce()) {
    assert_eq!(app.tick(), Dirty::NO, "{QUIET}");
    arrival();
    assert_eq!(app.tick(), Dirty::YES, "{OWED}");
    assert_eq!(app.tick(), Dirty::NO, "{QUIET}");
}

const MIDDLE_ORIGIN: u16 = 10;
const MIDDLE_COLUMN: u16 = 4;
const MIDDLE_TEST_AREA: Rect = Rect::new(0, 0, 80, 24);

fn activate_middle_scroll(app: &mut App) {
    app.update(mouse_event(
        MouseEventKind::Down(MouseButton::Middle),
        MIDDLE_COLUMN,
        MIDDLE_ORIGIN,
    ));
}

fn middle_scroll_transcript() -> App {
    let mut app = app_without_splash();
    for i in 0..100 {
        app.active_chat().push(DisplayMessage::new(
            DisplayRole::User,
            format!("transcript row {i}"),
        ));
    }
    rendered(&mut app);
    app
}

fn rendered(app: &mut App) -> String {
    let backend = ratatui::backend::TestBackend::new(80, 24);
    let mut terminal = ratatui::Terminal::new(backend).unwrap();
    terminal.draw(|frame| app.view(frame)).unwrap();
    buffer_text(terminal.backend().buffer())
}

fn make_pending_copy(app: &mut App) {
    set_zone(app, SelectionZone::Messages, Rect::new(0, 0, 80, 20));
    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 5, 5));
    app.update(mouse_event(MouseEventKind::Drag(MouseButton::Left), 10, 10));
    app.update(mouse_event(MouseEventKind::Up(MouseButton::Left), 10, 10));
}

const DRAG_ROW: u16 = 5;
const DRAG_COL: u16 = 5;
const SCROLL_LINES: i32 = 3;
const DRAG_ZONE_AREA: Rect = Rect {
    x: 0,
    y: 0,
    width: 80,
    height: 10,
};
const OTHER_ZONE_AREA: Rect = Rect {
    x: 0,
    y: DRAG_ZONE_AREA.height,
    width: 80,
    height: 10,
};

fn send_key(app: &mut App) {
    app.update(Msg::Key(key(KeyCode::Char('a'))));
}

fn send_scroll_outside_drag_zone(app: &mut App) {
    app.update(Msg::Scroll {
        column: DRAG_COL,
        row: OTHER_ZONE_AREA.y + 1,
        delta: SCROLL_LINES,
    });
}

fn drain_writer(app: App, writer: SessionWriter) {
    drop(app);
    smol::block_on(writer.append(Vec::new())).unwrap();
}

const LUA_COMMAND_RAN: &str = "lua command with args must reach the plugin";
const LUA_COMMAND_NOT_SENT: &str = "lua command with args must not reach the model";

const COPY_TYPED_PLUGIN: &str = r#"
    local function destination_items(ctx)
        return {
            { label = "destination:" .. ctx.values.source, insertion = "destination folder/" },
        }
    end

    makima.api.register_command({
        name = "/copy",
        tui_only = false,
        arguments = {
            { name = "source", type = "file" },
            { name = "destination", type = "directory", completion = {
                mode = "replace",
                get_items = destination_items,
            } },
            { name = "policy", type = "enum", choices = { "skip", "overwrite" }, optional = true },
        },
        handler = function(opts)
            local policy = opts.values.policy or ""
            makima.notify(opts.values.source .. "|" .. opts.values.destination .. "|" .. policy)
        end,
    })

    makima.api.register_command({
        name = "/copy-default",
        tui_only = false,
        arguments = {
            { name = "source", type = "file" },
            { name = "destination", type = "directory" },
        },
        handler = function(opts)
            makima.notify("default|" .. opts.values.source .. "|" .. opts.values.destination)
        end,
    })

    makima.api.register_command({
        name = "/copy-disabled",
        tui_only = false,
        arguments = {
            { name = "source", type = "file" },
            { name = "destination", type = "directory", completion = false },
        },
        handler = function(opts)
            makima.notify("disabled|" .. opts.values.source .. "|" .. opts.values.destination)
        end,
    })

    makima.api.register_command({
        name = "/copy-replace",
        tui_only = false,
        arguments = {
            { name = "source", type = "file" },
            { name = "destination", type = "directory", completion = {
                mode = "replace",
                items = { { label = "replacement", insertion = "replacement folder/" } },
            } },
        },
        handler = function(opts)
            makima.notify("replace|" .. opts.values.source .. "|" .. opts.values.destination)
        end,
    })

    makima.api.register_command({
        name = "/copy-extend",
        tui_only = false,
        arguments = {
            { name = "source", type = "file" },
            { name = "destination", type = "directory", completion = {
                mode = "extend",
                items = { { label = "custom", insertion = "custom/" } },
            } },
        },
        handler = function(opts)
            makima.notify("extend|" .. opts.values.source .. "|" .. opts.values.destination)
        end,
    })
    "#;

struct CopyTuiFixture {
    _host: makima_lua::test_support::PluginHostGuard,
    actions: flume::Receiver<makima_lua::UiAction>,
    app: App,
    root: TempDir,
}

fn copy_tui_fixture() -> CopyTuiFixture {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("destination folder")).unwrap();
    std::fs::create_dir_all(root.path().join("other directory")).unwrap();
    std::fs::write(root.path().join("source file.txt"), b"source bytes").unwrap();
    std::fs::write(
        root.path().join("destination folder/existing.txt"),
        b"existing bytes",
    )
    .unwrap();

    let (handle, host) = makima_lua::test_support::spawn_host_for_tests(BUNDLE, &[]);
    host.host()
        .load_source("copy_fixture", COPY_TYPED_PLUGIN)
        .unwrap();
    let registry = host.host().command_registry();
    let dir = StateDir::from_path(env::temp_dir());
    let app = build_app_in(
        root.path(),
        dir,
        None,
        registry,
        handle.into(),
        UiConfig::default(),
    );
    assert_eq!(app.focused_cwd(), root.path());

    let actions = host.host().ui_action_rx();
    CopyTuiFixture {
        _host: host,
        actions,
        app,
        root,
    }
}

/// Every provider publish bumps the completion revision and `accept` refuses
/// a stale candidate, so Enter only lands once the request has finished, not
/// as soon as the visible labels look right.
fn poll_settled_copy_completion(app: &mut App, mut ready: impl FnMut(&App) -> bool, what: &str) {
    wait_for(
        || {
            let _ = app.tick();
            app.command_palette.cadence() != Cadence::PENDING && ready(app)
        },
        what,
    );
}

fn poll_copy_completion(app: &mut App) {
    poll_settled_copy_completion(
        app,
        |app| app.command_palette.has_argument_selectable(),
        "copy completion popup never offered a selectable item",
    );
}

fn copy_candidate_labels(app: &App) -> Vec<String> {
    app.command_palette
        .argument_match_items()
        .into_iter()
        .map(|item| item.label.to_string())
        .collect()
}

fn poll_copy_candidates(app: &mut App, expected: &[&str]) {
    poll_settled_copy_completion(
        app,
        |app| {
            copy_candidate_labels(app)
                .iter()
                .map(String::as_str)
                .eq(expected.iter().copied())
        },
        &format!("copy completion candidates did not settle on {expected:?}"),
    );
}

fn copy_type(app: &mut App, text: &str) {
    for character in text.chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
}

fn copy_tree(root: &Path) -> Vec<(String, Option<Vec<u8>>)> {
    fn visit(root: &Path, path: &Path, entries: &mut Vec<(String, Option<Vec<u8>>)>) {
        let mut children = std::fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<Vec<_>>();
        children.sort();
        for child in children {
            let relative = child
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            if child.is_dir() {
                entries.push((relative, None));
                visit(root, &child, entries);
            } else {
                entries.push((relative, Some(std::fs::read(child).unwrap())));
            }
        }
    }

    let mut entries = Vec::new();
    visit(root, root, &mut entries);
    entries
}

const RUN_CMDLINE_REJECTED: &str = "a rejected cmdline must not run anything";
const MAX_COMMAND_DEPTH_ERROR: &str = "maximum command recursion depth exceeded";

fn bind_history_actor(app: &mut App, messages: Vec<Message>) -> AgentRef {
    let manager = AgentManagerHandle::new(Default::default()).unwrap();
    let (tx, _) = flume::unbounded();
    let shared = Arc::new(ArcSwap::from_pointee(HistorySnapshot::new(
        messages.clone(),
    )));
    let template = cli_tool_ctx(std::env::current_dir().unwrap());
    let config = EffectiveAgentConfig::new(
        makima_agent::RunSettings {
            provider: template.provider,
            model: (*template.model).clone(),
            fast: false,
            workflow: false,
            thinking: Default::default(),
        },
        AgentMode::Build,
    );
    let target = smol::block_on(manager.create_root_with_config(
        Some(config),
        messages.clone(),
        Some(Arc::clone(&shared)),
        |_| Ok::<_, String>(Box::new(FocusedInputBackend(tx)) as Box<dyn ActorBackend>),
    ))
    .unwrap();
    app.chats[0].agent_id = Some(target.id());
    app.edit_session_fixture(|session| session.replace_messages(messages));
    bind_actor_target(app, target.clone());
    target
}

/// What an app without a session of its own reads in its place.
pub(crate) struct Fixture {
    pub(crate) command_runtime: Arc<CommandRuntime>,
    pub(crate) journal: Option<Arc<SessionJournal>>,
    /// What the app takes for saved, and what that is made of.
    pub(crate) saved: Saved,
    pub(crate) projection: Option<Arc<SessionJournalSnapshot>>,
    /// Its session says how agents stand, although the app does not follow it.
    pub(crate) has_say: bool,
    /// Parent of the children a fixture spawns.
    pub(crate) root: Option<AgentRef>,
    /// The app reads the journal of `root` instead of `journal`.
    pub(crate) follows_root: bool,
    pub(crate) orchestration: Option<Arc<AgentOrchestration>>,
    /// What the palette completes for.
    pub(crate) target: Option<makima_commands::TargetHandle>,
    pub(crate) commands: Option<makima_lua::session_commands::SessionCommands>,
    /// What the session shows as its yolo mode.
    pub(crate) permissions: Option<Arc<PermissionManager>>,
    /// Where the agents ask.
    pub(crate) asks: Option<AskFixture>,
    /// Every notice raised, for tests to assert on.
    pub(crate) notices: Vec<Notice>,
    /// What came of the commands that this client ran.
    pub(crate) ran: VecDeque<Result<CommandOutcome, String>>,
    /// News of commands that no test looked at yet.
    pub(crate) told: VecDeque<CommandEvent>,
    pub(crate) stand_in: StandIn,
}

impl Fixture {
    pub(crate) fn new(command_runtime: Arc<CommandRuntime>) -> Self {
        Self {
            command_runtime,
            journal: None,
            saved: Saved::default(),
            projection: None,
            has_say: false,
            root: None,
            follows_root: false,
            orchestration: None,
            target: None,
            commands: None,
            permissions: None,
            asks: None,
            notices: Vec::new(),
            ran: VecDeque::new(),
            told: VecDeque::new(),
            stand_in: StandIn::default(),
        }
    }

    /// Tells whether that is another one.
    pub(crate) fn keep(&mut self, projection: Arc<SessionJournalSnapshot>) -> bool {
        let is_known = |known: &Arc<_>| Arc::ptr_eq(known, &projection);
        if self.projection.as_ref().is_some_and(is_known) {
            return false;
        }
        self.saved = saved_in(&projection);
        self.projection = Some(projection);
        true
    }
}

/// Where an agent waits for an answer, and the stream on which it asks.
pub(crate) struct AskFixture {
    router: AnswerRouter,
    stream: flume::Sender<Envelope>,
}

fn register_answer(app: &App, agent: AgentId) -> PendingAnswer {
    app.fixture.asks.as_ref().unwrap().router.register(agent)
}

fn register_root_answer(app: &mut App) -> PendingAnswer {
    register_answer(app, app.chats[0].agent_id.unwrap())
}

fn shown_key(pending: &PendingAnswer) -> AnswerKey {
    let key = pending.key();
    AnswerKey {
        agent_id: key.agent_id(),
        ask_id: key.ask_id(),
    }
}

/// The answer that {pending} got, once the worker has all that the app sent it.
fn answer_of(app: &App, pending: &PendingAnswer) -> Option<String> {
    let session = app.queue.session().unwrap();
    session.sync().recv_timeout(SETTLE_TIMEOUT).unwrap();
    pending.try_recv().ok()
}

/// Whether the app shows {ask} or has it waiting.
fn is_asked(app: &App, ask: &AnswerKey) -> bool {
    let waits = app.asks.waiting.iter().any(|demand| match demand {
        Demand::Permission { ask: waiting, .. } => waiting == ask,
        Demand::Question(question) => question.ask == *ask,
        Demand::Window => false,
    });
    waits
        || app.permission_prompt.answer_key().as_ref() == Some(ask)
        || app
            .question
            .as_ref()
            .is_some_and(|question| question.ask == *ask)
        || app.pending_auth.contains(ask)
}

/// Has the agent stop waiting for {pending}, and waits until the app heard that. That reaches the
/// session on a way of its own, beside its stream.
fn give_up(app: &mut App, pending: PendingAnswer) {
    let ask = shown_key(&pending);
    drop(pending);
    wait_for(
        || {
            deliver_news(app);
            !is_asked(app, &ask)
        },
        "the app did not hear that the ask is over",
    );
}

/// Lets the agent ask, over the session that the app follows.
fn ask(app: &mut App, event: AgentEvent, subagent: Option<SubagentInfo>) -> Vec<Action> {
    let asks = app.fixture.asks.as_ref().unwrap();
    asks.stream
        .send(Envelope {
            event,
            subagent,
            identity: None,
        })
        .unwrap();
    let actions = deliver_news(app);
    app.read_asks();
    actions
}

/// Hands the app what its session has for it, all that happened there until now.
fn deliver_news(app: &mut App) -> Vec<Action> {
    let session = app.queue.session().cloned().unwrap();
    session.sync().recv_timeout(SETTLE_TIMEOUT).unwrap();
    let mut actions = Vec::new();
    loop {
        app.hear_all(&session, &mut actions);
        if !app.hear_lines() {
            return actions;
        }
    }
}

fn streaming_app_with_history() -> App {
    with_history(streaming_app())
}

fn with_history(mut app: App) -> App {
    let history = vec![
        Message::user("hello".into()),
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text {
                text: "world".into(),
            }],
            ..Default::default()
        },
    ];
    app.edit_session_fixture(|session| session.replace_messages(history));
    app
}

fn model_selection(
    spec: Option<&str>,
    thinking: Option<ThinkingConfig>,
    fast: Option<bool>,
) -> ModelSelectionPatch {
    ModelSelectionPatch {
        model: spec.map_or_else(ModelIdPatch::default, |spec| model_id(spec).into()),
        settings: ModelSettingsPatch { thinking, fast },
    }
}

fn configure_model_options(
    target: &AgentRef,
    spec: &str,
    thinking: ThinkingConfig,
    fast: bool,
    supported: bool,
) {
    let mut model = Model::from_id(model_id(spec));
    model.thinking_support = Some(if supported {
        ThinkingSupport::Yes
    } else {
        ThinkingSupport::No
    });
    model.fast_support = Some(if supported {
        FastSupport::Supported
    } else {
        FastSupport::Unsupported
    });
    smol::block_on(
        target
            .actor()
            .unwrap()
            .reserve_prepared_operation(None)
            .unwrap()
            .commit_when_ready(Some(makima_agent::actor::ConfigChange::Patch(
                makima_agent::actor::ConfigPatch {
                    model: Some(PreparedProvider {
                        provider: cli_tool_ctx(std::env::current_dir().unwrap()).provider,
                        model,
                    }),
                    thinking: Some(thinking),
                    fast: Some(fast),
                    ..Default::default()
                },
            ))),
    )
    .unwrap();
}

fn ready_root_plan(app: &mut App, path: &str) {
    let root = selected_agent(app);
    commit_target_plan_path(app, &root, path, true);
    makima_agent::plan_state::set_written(&root, Path::new(path), true).unwrap();
    app.hear_until_now();
    app.state.plan = PlanState::Ready(path.into());
    app.plan_form.on_plan_ready();
    app.read_asks();
}

fn commit_target_plan_path(app: &mut App, target: &AgentRef, path: &str, root: bool) {
    let actor = target.actor().unwrap();
    let previous = target.effective_config().unwrap().unwrap().mode.clone();
    let mode = AgentMode::Plan(path.into());
    smol::block_on(
        actor
            .reserve_prepared_operation(None)
            .unwrap()
            .commit_when_ready(Some(makima_agent::actor::ConfigChange::Mode {
                mode: mode.clone(),
                mode_def: makima_agent::ModeRegistry::builtin().get(&makima_agent::ModeId::Plan),
            })),
    )
    .unwrap();
    if let Some(edit) = makima_agent::plan_state::allocation_edit(target, Path::new(path)).unwrap()
    {
        target
            .manager()
            .journal()
            .commit(JournalCommit {
                state_edits: vec![edit],
                ..Default::default()
            })
            .unwrap();
    }
    app.hear_until_now();
    if root {
        app.project_root_mode(&previous, &mode);
    }
}

/// Focuses chat `index` and binds commands to `target`, the way switching
/// chats does.
fn focus_chat(app: &mut App, index: usize, target: &AgentRef) {
    app.active_chat = index;
    bind_actor_target(app, target.clone());
    app.hear_until_now();
    app.sync_focused_queue();
    app.read_asks();
}

struct StagedForms {
    child: AgentRef,
    _child_input: flume::Receiver<AgentInput>,
    root_stage: ModelSelectionPatch,
    child_stage: ModelSelectionPatch,
}

/// Stages different selections, each with parallel on, on the root's plan
/// form and on a planning child's, and leaves the child focused.
fn stage_root_and_child_forms(app: &mut App) -> StagedForms {
    app.sync_focused_queue();
    let root_stage = model_selection(None, Some(ThinkingConfig::Off), Some(false));
    app.stage_plan_selection(root_stage.clone());
    app.read_asks();
    app.update(Msg::Key(key(KeyCode::Char(' '))));
    let root = selected_agent(app);
    let (child, child_input) =
        spawn_input_child_under(app, TASK_ID, SUBAGENT_NAME, AgentMode::Build, Some(root));
    configure_model_options(
        &child,
        PLAN_OPTIONS_OTHER,
        ThinkingConfig::Effort(Effort::High),
        true,
        true,
    );
    commit_target_plan_path(app, &child, PLAN_OPTIONS_CHILD_PATH, false);
    focus_chat(app, 1, &child);
    makima_agent::plan_state::set_written(&child, Path::new(PLAN_OPTIONS_CHILD_PATH), true)
        .unwrap();
    app.hear_until_now();
    app.plan_form.on_plan_ready();
    app.read_asks();
    let child_stage = model_selection(None, Some(ThinkingConfig::Adaptive), Some(true));
    app.stage_plan_selection(child_stage.clone());
    app.update(Msg::Key(key(KeyCode::Char(' '))));
    StagedForms {
        child,
        _child_input: child_input,
        root_stage,
        child_stage,
    }
}

fn model_options_app(child: bool, plan: bool) -> (TempDir, App, AgentRef) {
    let (tmp, _dir, _writer, mut app) = tempdir_app();
    let root = selected_agent(&app);
    configure_model_options(&root, PLAN_OPTIONS_MODEL, ThinkingConfig::Off, false, true);
    if plan {
        set_root_mode(&mut app, Mode::Plan);
        commit_target_plan_path(&mut app, &root, PLAN_OPTIONS_PATH, true);
        makima_agent::plan_state::set_written(&root, Path::new(PLAN_OPTIONS_PATH), true).unwrap();
        app.hear_until_now();
        app.state.plan = PlanState::Ready(PLAN_OPTIONS_PATH.into());
        app.plan_form.on_plan_ready();
    }
    let target = if child {
        let (target, _rx) = spawn_input_child_with_mode(
            &mut app,
            TASK_ID,
            SUBAGENT_NAME,
            if plan {
                AgentMode::Plan(PLAN_OPTIONS_CHILD_PATH.into())
            } else {
                AgentMode::Build
            },
        );
        configure_model_options(
            &target,
            PLAN_OPTIONS_OTHER,
            ThinkingConfig::Effort(Effort::High),
            true,
            true,
        );
        focus_chat(&mut app, 1, &target);
        if plan {
            makima_agent::plan_state::set_written(
                &target,
                Path::new(PLAN_OPTIONS_CHILD_PATH),
                true,
            )
            .unwrap();
            app.hear_until_now();
            app.plan_form.on_plan_ready();
        }
        target
    } else {
        root
    };
    let models = install_model_slot(&mut app);
    models.store(Some(Arc::new(vec![
        model_id(PLAN_OPTIONS_MODEL),
        model_id(PLAN_OPTIONS_OTHER),
    ])));
    app.hear_until_now();
    (tmp, app, target)
}

fn edit_picker_options(app: &mut App, thinking: &str, fast: bool) {
    assert!(app.update(Msg::Key(key(KeyCode::Tab))).is_empty());
    assert!(app.update(Msg::Paste(thinking.into())).is_empty());
    assert!(app.update(Msg::Key(key(KeyCode::Tab))).is_empty());
    assert!(
        app.update(Msg::Key(key(if fast {
            KeyCode::Right
        } else {
            KeyCode::Left
        })))
        .is_empty()
    );
}

fn model_persistence(app: &App) -> serde_json::Value {
    serde_json::json!({
        "model": makima_storage::model::read_model(&app.storage()),
        "recents": makima_storage::model::read_recents(&app.storage()),
        "prefs": makima_storage::sessions::read_prefs(&app.storage()),
    })
}

fn plan_app() -> App {
    let mut app = streaming_app();
    set_root_mode(&mut app, Mode::Plan);
    let root = selected_agent(&app);
    commit_target_plan_path(&mut app, &root, "test-plan.md", true);
    makima_agent::plan_state::set_written(&root, Path::new("test-plan.md"), true).unwrap();
    app.hear_until_now();
    app.state.plan = PlanState::Drafting(PathBuf::from("test-plan.md"));
    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: "t1".into(),
        tool: "write".into(),
        output: ToolOutput::Plain("wrote 42 bytes to test-plan.md".into()),
        is_error: false,
        annotation: None,
        written_path: Some("test-plan.md".into()),
        run: None,
        cut_short: false,
        answers: Default::default(),
    }))));
    app.update(done_event());
    app.read_asks();
    app
}

#[derive(Clone, Copy)]
enum BlockingSurface {
    Permission,
    Question,
    Help,
    Float,
}

fn rendered_plan_rows(app: &mut App) -> Vec<String> {
    let rows = rendered_rows(app, 100, 40);
    let area = app
        .screen
        .pointer
        .hits
        .rect_of(ClickTarget::Surface(Surface::Plan))
        .unwrap();
    rows[usize::from(area.y)..usize::from(area.bottom())].to_vec()
}

fn rewrite_plan(app: &mut App) {
    app.update(agent_msg(AgentEvent::ToolDone(Box::new(ToolDoneEvent {
        call: "t2".into(),
        tool: "write".into(),
        output: ToolOutput::Plain("wrote 99 bytes to test-plan.md".into()),
        is_error: false,
        annotation: None,
        written_path: Some("test-plan.md".into()),
        run: None,
        cut_short: false,
        answers: Default::default(),
    }))));
}

fn dismiss_plan_esc(app: &mut App) {
    app.update(Msg::Key(key(KeyCode::Esc)));
}

fn install_override(
    app: &mut App,
    key: KeyCode,
    modifiers: KeyModifiers,
) -> makima_lua::test_support::RequestProbe {
    app.keymap_reader =
        makima_lua::test_support::keymap_reader_with(vec![makima_lua::KeymapEntry {
            key,
            modifiers,
            desc: "plugin override".into(),
            plugin: Arc::from("test-plugin"),
            id: OVERRIDE_ID,
            wakes_agent: false,
        }]);
    let (handle, probe) = makima_lua::test_support::probed_port();
    app.lua_event_handle = handle;
    probe
}

const OVERRIDE_ID: u64 = 1;
const OVERRIDE_DISPATCHED: &str = "override callback must be dispatched";
const OVERRIDE_NOT_DISPATCHED: &str = "override callback must not be dispatched";

const TEST_AREA: Rect = Rect {
    x: 0,
    y: 0,
    width: 80,
    height: 40,
};
const SPLIT_EXTENT: u16 = 8;

fn open_split_window(app: &mut App, dir: makima_lua::Split) {
    let buf = Arc::new(makima_agent::SharedBuf::new());
    let config = makima_lua::FloatConfig {
        width: makima_lua::Dimension::Abs(SPLIT_EXTENT),
        height: makima_lua::Dimension::Abs(SPLIT_EXTENT),
        border: makima_lua::Border::None,
        split: dir,
        ..makima_lua::FloatConfig::default()
    };
    let (event_tx, _event_rx) = flume::bounded::<makima_lua::WinEvent>(8);
    let (_cmd_tx, cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);
    app.screen.floats.open(buf, config, true, event_tx, cmd_rx);
}

fn app_with_active_subagent() -> App {
    let mut app = app_with_subagent();
    app.run_builtin(BuiltinAction::NextChat);
    assert_eq!(app.active_chat, 1);
    app
}

#[derive(Clone, Copy, Debug)]
enum RenderSurface {
    Draft,
    Panel,
    Permission,
    Question,
    Plan,
}

const TYPED_DRAFT: &str = "hi";
const UNSENT_DRAFT: &str = "half typed thought";
const LIVE_AGENT_TEXT: &str = "live agent turn";
const STORED_SESSION_TEXT: &str = "other session talk";
const FINISHED_TASK_ID: &str = "task-finished";
const UNFINISHED_TASK_ID: &str = "task-unfinished";

/// An app whose cwd points at a fresh temp dir, so walk results are
/// deterministic no matter the machine. The `LuaPort` is backed by an
/// in-memory completion store so `@` sources/expanders work without a plugin
/// host; the store handle is returned so tests can seed it.
fn completion_app() -> (
    TempDir,
    App,
    Arc<makima_lua::test_support::TestCompletionBackend>,
) {
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, backend) = makima_lua::test_support::port_with_completion();
    let app = build_app_in(
        tmp.path(),
        dir,
        None,
        makima_commands::CommandRegistry::new(),
        handle,
        UiConfig::default(),
    );
    assert_eq!(app.focused_cwd(), tmp.path());
    (tmp, app, backend)
}

fn set_completion_cwd(app: &mut App, cwd: &Path) {
    app.edit_session_fixture(|session| session.set_cwd(cwd.to_string_lossy().into_owned()));
    let completer = app
        .fixture
        .command_runtime
        .completer(app.fixture.target.as_ref().unwrap(), &cwd.to_string_lossy());
    app.command_palette.connect(completer);
    app.apply_directory_change(cwd.to_path_buf());
    assert_eq!(app.focused_cwd(), cwd);
}

fn streaming_completion_app() -> (
    TempDir,
    App,
    Arc<makima_lua::test_support::TestCompletionBackend>,
) {
    let (tmp, mut app, backend) = completion_app();
    app.status = Status::Streaming;
    assert!(app.focused_streaming());
    (tmp, app, backend)
}

fn write_completion_fixture(cwd: &Path, rel: &str, content: &str) {
    let path = cwd.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

/// Seed a `skill` source + expander into the test backend (skills now come
/// from a plugin completion source, not the filesystem).
fn seed_skill(backend: &makima_lua::test_support::TestCompletionBackend, name: &str) {
    backend.register_source(
        "skill",
        vec![makima_lua::ItemSpec {
            label: format!("skill:{name}"),
            kind: "skill".into(),
            insertion: format!("@skill:{name}"),
            description: None,
        }],
    );
    backend.register_expander("skill", move |v| Ok(format!("<skill:{v}>")));
    backend.register_expander("s", move |v| Ok(format!("<skill:{v}>")));
}

/// Lets the completion popup's walker finish and nucleo converge, waiting until
/// the popup is actually offering a selectable item.
fn converge_completion(app: &mut App) {
    let reference = app.input_box.buffer.value().starts_with('@');
    wait_for(
        || {
            app.hear_lines();
            let _ = app.file_completion.tick();
            let _ = app.command_palette.poll_arguments();
            if reference {
                app.file_completion.has_selectable()
            } else {
                app.command_palette.has_argument_selectable()
            }
        },
        "completion popup never offered a selectable item",
    );
}

fn completion_match_items(app: &App) -> Vec<CompletionItem> {
    app.file_completion.match_items()
}

fn subagent_match_names(app: &App) -> Vec<String> {
    let mut names: Vec<_> = completion_match_items(app)
        .into_iter()
        .filter(|i| i.kind == "subagent")
        .map(|i| {
            i.label
                .strip_prefix("subagent:")
                .map(|s| s.to_string())
                .unwrap_or(i.label)
        })
        .collect();
    names.sort();
    names
}

/// Seed the `subagent` source with the types valid for `mode` (the task
/// plugin's mode filtering, mirrored here): `general` is plan-blocked,
/// `plan_reviewer` is build-blocked.
fn seed_subagents(backend: &makima_lua::test_support::TestCompletionBackend, mode: &str) {
    let all = [
        ("research", "Read-only search and summarize"),
        ("general", "Can modify files"),
        ("plan_reviewer", "Read-only plan audit (plan mode)"),
    ];
    let items: Vec<_> = all
        .iter()
        .filter(|(name, _)| {
            if mode == "plan" {
                *name != "general"
            } else {
                *name != "plan_reviewer"
            }
        })
        .map(|(name, desc)| makima_lua::ItemSpec {
            label: format!("subagent:{name}"),
            kind: "subagent".into(),
            insertion: format!("@subagent:{name} "),
            description: Some((*desc).into()),
        })
        .collect();
    backend.register_source("subagent", items);
    backend.register_expander("subagent", |v| Ok(format!("<subagent:{v}>")));
    backend.register_expander("a", |v| Ok(format!("<subagent:{v}>")));
}

fn seed_models(backend: &makima_lua::test_support::TestCompletionBackend, models: &[&str]) {
    let items: Vec<_> = models
        .iter()
        .map(|spec| makima_lua::ItemSpec {
            label: format!("model:{spec}"),
            kind: "model".into(),
            insertion: format!("@model:{spec} "),
            description: None,
        })
        .collect();
    backend.register_source("model", items);
    backend.register_expander("model", |v| Ok(format!("<model:{v}>")));
    backend.register_expander("m", |v| Ok(format!("<model:{v}>")));
}

/// Run a message through the same `@`-expansion `submit_prompt` uses, without
/// starting a run.
fn expand_for_test(app: &App, text: &str) -> String {
    app.lua_event_handle
        .expand_references(text)
        .expect("expander rejected a recognized token")
}

struct PromptTurnBehavior;

impl makima_commands::CommandBehavior for PromptTurnBehavior {
    fn execute(
        &self,
        invocation: makima_commands::CommandInvocation,
    ) -> makima_commands::CommandFuture<
        Result<makima_commands::CommandOutcome, makima_commands::CommandError>,
    > {
        Box::pin(async move {
            Ok(makima_commands::CommandOutcome::AgentTurn(
                makima_commands::AgentTurn {
                    content: invocation.content,
                    prompt: Some(makima_commands::PromptReference {
                        qualified_name: Arc::from("fixture/review"),
                        arguments: Arc::from([(Arc::from("subject"), invocation.arguments)]),
                    }),
                },
            ))
        })
    }
}

struct FocusedInputBackend(flume::Sender<AgentInput>);

impl ActorBackend for FocusedInputBackend {
    fn run_turn<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        context: TurnContext,
        input: AgentInput,
        _: makima_agent::WorkKind,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            if let Some(inbox) = &context.inbox {
                inbox.take_initial_submission();
            }
            self.0.send_async(input).await.unwrap();
            std::future::pending().await
        })
    }

    fn run_compact<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async {
            BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
        })
    }
}

/// Runs a standalone compaction until it is cancelled.
struct CompactingBackend(flume::Sender<()>);

impl ActorBackend for CompactingBackend {
    fn run_turn<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        _: TurnContext,
        _: AgentInput,
        _: makima_agent::WorkKind,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(std::future::pending())
    }

    fn run_compact<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        context: TurnContext,
        _: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            self.0.send_async(()).await.unwrap();
            context.cancel.cancelled().await;
            BackendResult::compacted(CompactionOutcome::Cancelled)
        })
    }
}

/// How long a command may say nothing before a fixture stops listening.
const COMMAND_IDLE_WINDOW: Duration = Duration::from_secs(1);

fn trusted(target: &AgentRef) -> TrustedTarget {
    TrustedTarget {
        target: target.clone(),
        template: cli_tool_ctx(std::env::current_dir().unwrap()),
    }
}

fn bind_actor_target(app: &App, target: AgentRef) {
    if let Some(orchestration) = &app.fixture.orchestration
        && app
            .fixture
            .root
            .as_ref()
            .is_some_and(|root| root.id() != target.id())
    {
        let key = target.id().to_string();
        let _ = orchestration.register_child_target(trusted(&target), key);
    }
}

struct ParsedCommand {
    name: String,
    args: String,
}

/// Runs commands as the event loop does.
impl App {
    /// What came of the next of the commands that this client ran.
    pub(crate) fn next_ran(&mut self) -> Option<Result<CommandOutcome, String>> {
        self.fixture.ran.pop_front()
    }

    /// See [`Fixture::told`].
    pub(crate) fn told_later(&mut self) -> &mut VecDeque<CommandEvent> {
        &mut self.fixture.told
    }

    fn execute_command(&mut self, command: ParsedCommand) -> Vec<Action> {
        self.run_and_hear(format!("{} {}", command.name, command.args), Vec::new())
    }

    fn press_enter(&mut self) -> Vec<Action> {
        let actions = self.update(Msg::Key(key(KeyCode::Enter)));
        self.run_commands(actions)
    }

    /// Runs what {actions} ask for, and hands on the rest.
    fn run_commands(&mut self, actions: Vec<Action>) -> Vec<Action> {
        let mut rest = Vec::new();
        for action in actions {
            match action {
                Action::RunCommand { text, images } => rest.extend(self.run_and_hear(text, images)),
                action => rest.push(action),
            }
        }
        rest
    }

    fn run_and_hear(&mut self, text: String, images: Vec<ImageSource>) -> Vec<Action> {
        if self.queue.session().is_none() {
            bind_root(self, parked_root());
        }
        let session = self.queue.session().cloned().unwrap();
        let target = self.selected_activation();
        self.run_command(target.map(|target| target.agent_id), text, images);
        self.hear_command(&session, |app| !app.runs_command())
    }

    /// Takes the news of a command until it is over. One whose handler waits
    /// for the test goes quiet instead.
    fn hear_command(
        &mut self,
        session: &SessionClient,
        over: impl Fn(&Self) -> bool,
    ) -> Vec<Action> {
        let mut actions = Vec::new();
        let mut quiet_since = Instant::now();
        while !over(self) && quiet_since.elapsed() < COMMAND_IDLE_WINDOW {
            match self.hear_all(session, &mut actions) {
                true => quiet_since = Instant::now(),
                false => std::thread::yield_now(),
            }
        }
        self.hear_all(session, &mut actions);
        actions
    }

    /// Goes on with all that came by now, as the loop does. Tells whether there was anything.
    fn hear_all(&mut self, session: &SessionClient, actions: &mut Vec<Action>) -> bool {
        let mut is_news = false;
        loop {
            is_news |= self.hear_lines();
            let Some(news) = self.take_for_loop() else {
                return is_news;
            };
            is_news = true;
            self.hear(session, news, actions);
        }
    }

    /// Runs {cmdline} for a plugin, {depth} hops deep.
    fn run_cmdline(&mut self, cmdline: &str, depth: u8) -> Result<Vec<Action>, String> {
        if self.queue.session().is_none() {
            bind_root(self, parked_root());
        }
        let session = self.queue.session().cloned().unwrap();
        let admission = PinnedCommandTarget::pin(trusted(&selected_agent(self))).ok();
        let line = format!("/{}", cmdline.trim().trim_start_matches('/'));
        let runner = self.fixture.commands.as_ref().unwrap().runner();
        let running = smol::spawn(runner(line, depth, admission.unwrap()));
        let mut actions = self.hear_command(&session, |_| running.is_finished());
        if running.is_finished() {
            smol::block_on(running)?;
        }
        self.hear_all(&session, &mut actions);
        Ok(actions)
    }

    fn hear(&mut self, session: &SessionClient, news: ForLoop, actions: &mut Vec<Action>) {
        match news {
            ForLoop::Command(CommandEvent::News(news)) => self.hear_command_news(news),
            ForLoop::Command(CommandEvent::Frontend(request, asked)) => {
                let answer = self.execute_frontend_request(asked);
                let answer = answer.map(|(answer, asked)| {
                    actions.extend(asked);
                    answer
                });
                session.answer_frontend(request, answer);
            }
            ForLoop::Event(envelope) => {
                // Its line is here already.
                let had_stand_in = mem::take(&mut self.fixture.stand_in.is_on);
                actions.extend(self.update(Msg::Agent(envelope)));
                self.fixture.stand_in.is_on = had_stand_in;
            }
            ForLoop::Resumed => self.resume_session(),
        }
    }
}

fn spawn_input_child(
    app: &mut App,
    id: &str,
    name: &str,
) -> (AgentRef, flume::Receiver<AgentInput>) {
    spawn_input_child_with_mode(app, id, name, AgentMode::Build)
}

fn spawn_input_child_with_mode(
    app: &mut App,
    id: &str,
    name: &str,
    mode: AgentMode,
) -> (AgentRef, flume::Receiver<AgentInput>) {
    spawn_input_child_under(app, id, name, mode, None)
}

fn spawn_input_child_under(
    app: &mut App,
    id: &str,
    name: &str,
    mode: AgentMode,
    parent: Option<AgentRef>,
) -> (AgentRef, flume::Receiver<AgentInput>) {
    let template = cli_tool_ctx(std::env::current_dir().unwrap());
    let config = EffectiveAgentConfig::new(
        makima_agent::RunSettings {
            provider: template.provider,
            model: (*template.model).clone(),
            fast: false,
            workflow: false,
            thinking: Default::default(),
        },
        mode,
    );
    if app.fixture.root.is_none() {
        bind_root(app, parked_root());
    }
    let root = parent
        .or_else(|| app.fixture.root.clone())
        .expect("a bound root");
    let manager = root.manager();
    let (tx, rx) = flume::unbounded();
    let target =
        smol::block_on(manager.spawn_child_trusted_with_config(
            &root,
            config,
            Default::default(),
            Vec::new(),
            None,
            |_| {
                Ok::<_, String>(
                    Box::new(FocusedInputBackend(tx)) as Box<dyn makima_agent::ActorBackend>
                )
            },
        ))
        .unwrap();
    target
        .actor()
        .unwrap()
        .configure_parent_delivery(false)
        .unwrap();
    let info = subagent_info_for_agent(target.id(), id, name);
    app.update(Msg::Agent(Box::new(Envelope {
        event: AgentEvent::TextDelta { text: "x".into() },
        subagent: Some(info),
        identity: Some(work_identity(1)),
    })));
    app.hear_until_now();
    (target, rx)
}

fn app_with_subagent_actor(id: &str) -> (App, flume::Receiver<AgentInput>) {
    let mut app = streaming_app();
    let (target, rx) = spawn_input_child(&mut app, id, "research");
    app.active_chat = 1;
    bind_actor_target(&app, target);
    (app, rx)
}

fn received_input(rx: &flume::Receiver<AgentInput>) -> AgentInput {
    smol::block_on(async {
        futures_lite::future::race(rx.recv_async(), async {
            smol::Timer::after(SETTLE_TIMEOUT).await;
            panic!("actor did not enter submitted input")
        })
        .await
        .unwrap()
    })
}

fn focused_target(app: &App) -> AgentRef {
    selected_agent(app)
}

/// The agent that the user looks at.
fn selected_agent(app: &App) -> AgentRef {
    let selected = app.selected_activation().unwrap();
    let root = app.fixture.root.as_ref().unwrap();
    root.manager().lookup(selected.agent_id).unwrap()
}

/// From now on the agents say how they stand, as in a running session.
fn follow_agents(app: &mut App) {
    app.fixture.follows_root = true;
    app.fixture.has_say = true;
}

fn close_input_child(app: &mut App, info: &SubagentInfo) {
    let target = focused_target(app);
    assert_eq!(target.id(), info.agent_id);
    follow_agents(app);
    target.close_subtree().unwrap();
    app.hear_until_now();
}

const BELL_TOOL_NAME: &str = "bash";

fn permission_request_event(ask: makima_agent::session::AnswerKey) -> AgentEvent {
    AgentEvent::PermissionRequest {
        call: "perm-1".into(),
        ask,
        called: BELL_TOOL_NAME.into(),
        input: Default::default(),
        tool: makima_config::ToolKey::native(BELL_TOOL_NAME),
        scopes: vec!["execute".into()],
    }
}

const PERM_TOOL: &str = "bash";
const PERM_SCOPE: &str = "execute";
const QUESTION_TEXT: &str = "QUESTIONLINE";

fn bash_perm_demand() -> Demand {
    permission_of(AgentId::generate(), PERM_SCOPE.into())
}

fn permission_of(agent: AgentId, scope: String) -> Demand {
    Demand::Permission {
        ask: shown_key(&AnswerRouter::default().register(agent)),
        tool: makima_config::ToolKey::native(PERM_TOOL),
        scopes: vec![scope],
    }
}

/// Something is asked, and the user has read it unless they write.
fn ask_and_read(app: &mut App, demand: Demand) {
    app.ask_user(demand);
    app.read_asks();
}

/// As a prompt that is there for a while.
fn open_permission(app: &mut App, tool: &str) {
    app.permission_prompt.open(
        makima_config::ToolKey::native(tool),
        vec![PERM_SCOPE.into()],
    );
    app.read_asks();
}

fn below_input_config(height: u16) -> makima_lua::FloatConfig {
    makima_lua::FloatConfig {
        needs_input: true,
        split: makima_lua::Split::Below,
        height: makima_lua::Dimension::Abs(height),
        ..makima_lua::FloatConfig::default()
    }
}

/// Opens a below+needs_input question window through the shared `handle_open_win`
/// path. Returns the window's event/command channels. The user has read it unless they write.
fn open_question_win(
    app: &mut App,
    focus: bool,
) -> (
    flume::Receiver<makima_lua::WinEvent>,
    flume::Sender<makima_lua::WinCommand>,
) {
    let buf = Arc::new(makima_agent::SharedBuf::new());
    let (event_tx, event_rx) = flume::bounded::<makima_lua::WinEvent>(8);
    let (cmd_tx, cmd_rx) = flume::bounded::<makima_lua::WinCommand>(8);
    app.handle_open_win(buf, below_input_config(4), focus, event_tx, cmd_rx);
    app.read_asks();
    (event_rx, cmd_tx)
}

fn app_with_tall_model_picker() -> App {
    let mut app = test_app();
    let names: Vec<String> = (0..40).map(|i| format!("anthropic/model-{i}")).collect();
    let resolved: Vec<_> = names
        .iter()
        .map(|spec| (spec.as_str(), ModelCapabilities::NONE))
        .collect();
    let models = ModelFacts::seeded(&resolved, &[]);
    show_models(&mut app, &models);
    models.store(Some(Arc::new(
        names.iter().map(|name| model_id(name)).collect(),
    )));
    app.run_builtin(BuiltinAction::ModelPicker);
    assert!(app.model_picker.is_open());
    assert!(app.model_picker.select(0));
    app
}

const RENDER_AREA: Rect = Rect {
    x: 0,
    y: 0,
    width: 80,
    height: 24,
};
fn rendered_area(app: &mut App) -> Vec<String> {
    rendered_rows(app, RENDER_AREA.width, RENDER_AREA.height)
}

fn alt_m() -> KeyEvent {
    KeyEvent {
        code: KeyCode::Char('m'),
        modifiers: KeyModifiers::ALT,
        kind: crossterm::event::KeyEventKind::Press,
        state: crossterm::event::KeyEventState::NONE,
    }
}

mod at_completion;
mod bar;
mod commands;
mod history;
mod image_paste;
mod input_demand;
mod input_history;
mod mode;
mod mouse;
mod pickers;
mod plan_form;
mod question;
mod queue;
mod rewind;
mod session;
mod shell;
mod subagents;
mod toasts;
mod turns;
mod view;

#[test]
fn stored_input_state_never_blocks_the_ui_thread() {
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let local = dir.store().unwrap();
    local.push_input_history(STORED_PROMPT, 100).unwrap();
    makima_storage::model::push_recent(&dir, &model_id(MODEL_SPEC_GLM4)).unwrap();
    install(&dir, Arc::new(GateStore::new(local, |_| Ok(()))));
    let mut app = build_app(dir, None);
    let _ui = ForbidStoreCalls::on_this_thread();

    app.record_recent_model(&model_id(MODEL_SPEC_GPT9));
    let _ = app.tick();

    assert_eq!(
        app.model_picker.recents(),
        [model_id(MODEL_SPEC_GPT9), model_id(MODEL_SPEC_GLM4)]
    );
    app.input_box.history_up();
    assert_eq!(app.input_box.buffer.value(), STORED_PROMPT);
}

#[test]
fn recent_model_recorded_while_the_store_is_unreachable_keeps_the_list() {
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let fault = Arc::new(FaultStore::new(dir.store().unwrap()));
    install(&dir, fault.clone());
    let mut app = build_app(dir, None);
    app.record_recent_model(&model_id(MODEL_SPEC_GLM4));
    fault.fail_writes(Some(StoreError::Disconnected));

    app.record_recent_model(&model_id(MODEL_SPEC_GPT9));

    assert_eq!(
        app.model_picker.recents(),
        [model_id(MODEL_SPEC_GPT9), model_id(MODEL_SPEC_GLM4)]
    );
}

/// `/trust` stores the grant off the UI thread, then reloads.
#[test]
fn trust_grant_is_stored_off_the_ui_thread_before_the_reload() {
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().join("state"));
    let folder = tmp.path().join("project");
    std::fs::create_dir_all(&folder).unwrap();
    install(
        &dir,
        Arc::new(GateStore::new(dir.store().unwrap(), |_| Ok(()))),
    );
    let mut app = build_app(dir.clone(), None);
    app.trust_question = Some(TrustQuestion {
        folder: makima_storage::trusted_folders::CanonicalFolder::resolve(&folder).unwrap(),
        present: vec![GatedFile::InitLua],
        added: Vec::new(),
    });
    let ui = ForbidStoreCalls::on_this_thread();

    assert!(app.trust_folder().is_empty());
    let actions = smol::block_on(poll_until(SETTLE_TIMEOUT, || {
        let (_, actions) = app.poll_trust_grant();
        (!actions.is_empty()).then_some(actions)
    }))
    .expect(TRUST_NEVER_GRANTED);
    drop(ui);

    assert!(matches!(actions.as_slice(), [Action::ManualExit]));
    assert_eq!(app.exit_request, ExitRequest::Reload);
    let trusted = makima_storage::trusted_folders::TrustedFolders::new(&dir)
        .list()
        .unwrap();
    assert_eq!(trusted.len(), 1);
}

/// Quick recordings reach the store in the order they were made, so the
/// stored list matches the picker once the last one lands.
#[test]
fn rapid_recent_models_are_saved_in_order() {
    const RECORDED: usize = 6;
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let mut app = build_app(dir.clone(), None);
    let models: Vec<_> = (0..RECORDED)
        .map(|index| model_id(&format!("{TEST_MODEL_PROVIDER}/recent-{index}")))
        .collect();
    for model in &models {
        app.record_recent_model(model);
    }

    let stored = smol::block_on(poll_until(SETTLE_TIMEOUT, || {
        let stored = makima_storage::model::read_recents(&dir);
        (stored.first() == models.last()).then_some(stored)
    }))
    .expect(RECENTS_NEVER_SAVED);
    assert_eq!(stored, app.model_picker.recents());
}
