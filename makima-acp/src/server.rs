use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io::Write;
use std::iter;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use agent_client_protocol_schema::{
    AgentNotification, AgentRequest, AgentResponse, AvailableCommand, AvailableCommandInput,
    AvailableCommandsUpdate, ConfigOptionUpdate, ContentBlock, CreateElicitationResponse,
    CurrentModeUpdate, EmbeddedResourceResource, Error as AcpError, ImageContent,
    InitializeRequest, JsonRpcMessage, LoadSessionRequest, McpServer, NewSessionRequest,
    Notification, PromptRequest, PromptResponse, Request, RequestId, RequestPermissionRequest,
    RequestPermissionResponse, Response, SessionConfigOptionValue, SessionId, SessionModeId,
    SessionNotification, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, SetSessionModeRequest, SetSessionModeResponse, StopReason,
    TextContent, ToolCall, ToolCallContent, ToolCallStatus, ToolKind, UnstructuredCommandInput,
};
use event_listener::Event;
use flume::{Receiver, Sender};
use makima_agent::agent::isolated_turn::IsolatedTurnEvent;
use makima_agent::cancel::{CancelToken, SessionCancellation};
use makima_agent::config_change::ConfigChangeError;
use makima_agent::headless::{
    self, FrontendProfile, InteractiveInputSender, InteractiveParams, RootBinding, WorkCancel,
};
use makima_agent::mcp::config::{RawHttpFields, RawStdioFields, RawTransport};
use makima_agent::mcp::{self, McpHandle};
use makima_agent::permissions::PermissionAnswer;
use makima_agent::session::{
    AnswerKey, AnswerRouter, Durability, FrontendServices, OpenRequest, OpenSessionError,
    PrepareOptions, SessionEvent, SessionEventPump, SessionHandle, SessionSource, prepare,
};
use makima_agent::session_coordinator::{SessionCoordinatorError, SessionCoordinatorHandle};
use makima_agent::session_defaults;
use makima_agent::session_options::{SessionOptionError, SessionOptionsSnapshot};
use makima_agent::tools::QuestionMode;
use makima_agent::turn_result::add_event_cost;
use makima_agent::types::AgentEvent;
use makima_agent::{
    ActorWorkKind, AgentInput, AgentManagerHandle, AgentRef, CancelScope, CompactionStatus,
    Envelope, ImageMediaType, ImageSource, ModeError, TurnFailureKind, TurnId, TurnOutcome,
    TurnTicket,
};
use makima_commands::{
    AgentTurn, CommandAttachment, CommandContent, CommandFuture, CommandOutcome, CommandRegistry,
    InputDispatch, IsolatedTurn, PresentedCommand, TargetHandle,
};
use makima_config::project::{self, TrustMode};
use makima_config::{MAX_SERVER_NAME_LEN, PermissionsConfig, ProjectConfig, TrustConfig};
use makima_lua::orchestration::{
    AgentOrchestration, BoundHeadless, HeadlessServices, ModelCatalog, PinnedCommandHost,
    PinnedCommandTarget, TrustedTarget,
};
use makima_providers::provider::BoxFuture;
use makima_providers::{Message, TokenUsage};
use makima_storage::StateDir;
use makima_storage::id::{MakimaId, SessionRef};
use makima_storage::session_lock;
use makima_storage::session_state::StoredAgentConfig;
use serde::Serialize;
use serde_json::Value;
use smol::io::AsyncBufReadExt;
use tracing::{debug, info, warn};

use crate::{AcpParams, elicitation, methods, permissions, translate};

const FIRST_OUTGOING_REQUEST_ID: i64 = 1000;
const CANCELLATION_IN_PROGRESS_CODE: i32 = -32001;
const CANCELLATION_IN_PROGRESS_MESSAGE: &str =
    "session cancellation is still in progress; retry the prompt";
const NEW_SESSION_GUIDANCE: &str = "Start a new conversation using the client’s new-session action. This conversation has not been changed.";
const ACTIVE_OPERATION_MESSAGE: &str = "session already has an active operation";
const SESSION_ENDED_MESSAGE: &str = "session ended";
const BTW_TITLE_QUESTION_LIMIT: usize = 80;
const ISOLATED_EVENT_STREAM_ENDED: &str = "isolated turn event stream ended";
const EVENT_STREAM_ENDED: &str = "session event stream ended";
const AUTH_FAILED_MSG: &str =
    "Authentication failed. Run `makima auth login`, then send the prompt again.";

/// Ids come from here and are never reused, so a late answer for a closed
/// session cannot match a request of the session that replaced it.
static NEXT_OUTGOING_REQUEST_ID: AtomicI64 = AtomicI64::new(FIRST_OUTGOING_REQUEST_ID);
static NEXT_OPERATION_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OperationKind {
    Command,
    PrimaryTurn,
    IsolatedTurn,
    ManualCompaction,
    #[cfg(test)]
    TestLocal,
}

struct PendingOperation {
    id: u64,
    request_id: RequestId,
    kind: OperationKind,
    run_id: Option<u64>,
    cancelling: bool,
    cancel: Option<WorkCancel>,
    /// Prompts whose message joined this turn, answered with it.
    joined: Vec<RequestId>,
}

impl PendingOperation {
    fn requests(&self) -> impl Iterator<Item = RequestId> + '_ {
        iter::once(&self.request_id).chain(&self.joined).cloned()
    }

    fn start_cancelling(&mut self) -> Option<WorkCancel> {
        self.cancelling = true;
        self.cancel.take()
    }
}

struct PendingElicitation {
    ask: AnswerKey,
    turn_id: TurnId,
}

/// Asks awaiting client responses, indexed by outgoing ACP request ID.
#[derive(Default)]
struct Pending {
    operation: Option<PendingOperation>,
    isolated: Option<PendingOperation>,
    /// Prompts whose message started a turn of its own behind the running
    /// one, as typing does in the TUI when it cannot join.
    queued: VecDeque<PendingOperation>,
    continuing_root: BTreeSet<TurnId>,
    cancelling_continuations: Vec<TurnTicket>,
    permissions: HashMap<i64, AnswerKey>,
    elicitations: HashMap<i64, PendingElicitation>,
    ask_root: Option<AgentRef>,
    /// The client closed its input, so no answer to a new ask can arrive.
    input_closed: bool,
    /// Counts `session/cancel`s, so a prompt dispatching beside a turn, which
    /// has no operation to mark, sees that it was cancelled meanwhile.
    cancels: u64,
    settled: Event,
}

impl Pending {
    /// Whether a prompt may start now; `true` when it starts beside a turn
    /// its message may join.
    fn admits_prompt(&self) -> Result<bool, AcpError> {
        if self.cancellation_in_progress() {
            return Err(AcpError::new(
                CANCELLATION_IN_PROGRESS_CODE,
                CANCELLATION_IN_PROGRESS_MESSAGE,
            )
            .data(serde_json::json!({ "retryable": true })));
        }
        match &self.operation {
            None => Ok(false),
            Some(operation) if operation.kind == OperationKind::PrimaryTurn => Ok(true),
            Some(_) => Err(AcpError::new(-32600, ACTIVE_OPERATION_MESSAGE)),
        }
    }

    fn cancellation_in_progress(&self) -> bool {
        self.cancelling_continuations
            .iter()
            .any(|ticket| ticket.peek().is_none())
            || self
                .operation
                .as_ref()
                .is_some_and(|operation| operation.cancelling)
            || self
                .isolated
                .as_ref()
                .is_some_and(|operation| operation.cancelling)
    }

    fn refuses_asks(&self) -> bool {
        self.input_closed || self.cancellation_in_progress()
    }

    fn with_live_root_turn<T>(&self, turn_id: TurnId, deliver: impl FnOnce() -> T) -> Option<T> {
        self.ask_root
            .as_ref()?
            .actor()
            .ok()?
            .with_live_turn(turn_id, deliver)
    }

    fn settle(&mut self) -> PendingOperation {
        self.permissions.clear();
        self.settled.notify(usize::MAX);
        let settled = self.operation.take().unwrap();
        self.operation = self.queued.pop_front();
        settled
    }

    /// Every operation the client still waits on, the running one first.
    fn take_all(&mut self) -> Vec<PendingOperation> {
        self.settled.notify(usize::MAX);
        self.operation
            .take()
            .into_iter()
            .chain(self.queued.drain(..))
            .chain(self.isolated.take())
            .collect()
    }
}

type PendingState = Arc<Mutex<Pending>>;

struct OptionProjection {
    out_tx: Sender<Value>,
    session_id: SessionId,
    read: makima_agent::session_coordinator::SessionReadHandle,
    supports_boolean: bool,
    emitted_version: Mutex<u64>,
}

impl OptionProjection {
    fn apply(&self, snapshot: &makima_agent::session_options::SessionOptionsSnapshot) {
        self.update(snapshot, false);
    }

    fn emit(&self, snapshot: &makima_agent::session_options::SessionOptionsSnapshot) {
        self.update(snapshot, true);
    }

    fn update(&self, snapshot: &makima_agent::session_options::SessionOptionsSnapshot, emit: bool) {
        let mut emitted_version = self.emitted_version.lock().unwrap();
        if snapshot.version <= *emitted_version {
            return;
        }
        if emit {
            emit_config_options(
                &self.out_tx,
                &self.session_id,
                snapshot,
                self.supports_boolean,
            );
        }
        *emitted_version = snapshot.version;
    }

    fn emit_current(&self) {
        let snapshot = self.read.options();
        self.emit(&snapshot);
    }
}

struct SessionState {
    handle: SessionHandle,
    #[cfg(test)]
    test_coordinator: Option<SessionCoordinatorHandle>,
    #[cfg(test)]
    test_graph: Option<headless::InteractiveHandle>,
    #[cfg(test)]
    _test_storage: Option<tempfile::TempDir>,
    orchestration: Option<Arc<AgentOrchestration>>,
    pending: PendingState,
    command_registry: makima_commands::CommandRegistry,
    command_target: TargetHandle,
    command_root: TrustedTarget,
    command_projection_task: smol::Task<()>,
    /// The Lua host can outlive the session holding an event sender, so the
    /// pump is stopped explicitly rather than by its stream closing.
    event_pump: EventPump,
    option_projection: Option<Arc<OptionProjection>>,
    option_projection_task: smol::Task<()>,
}

impl SessionState {
    fn manager(&self) -> &AgentManagerHandle {
        #[cfg(test)]
        if let Some(graph) = &self.test_graph {
            return &graph.manager;
        }
        &self.handle.manager
    }

    fn answers(&self) -> &AnswerRouter {
        #[cfg(test)]
        if let Some(graph) = &self.test_graph {
            return &graph.answers;
        }
        &self.handle.answers
    }

    fn input_tx(&self) -> &InteractiveInputSender {
        #[cfg(test)]
        if let Some(graph) = &self.test_graph {
            return &graph.input_tx;
        }
        &self.handle.input_tx
    }

    fn cancellation(&self) -> &SessionCancellation {
        #[cfg(test)]
        if let Some(graph) = &self.test_graph {
            return &graph.cancellation;
        }
        &self.handle.cancellation
    }

    fn coordinator(&self) -> &SessionCoordinatorHandle {
        #[cfg(test)]
        if let Some(coordinator) = &self.test_coordinator {
            return coordinator;
        }
        &self.handle.coordinator
    }
}

struct Server {
    out_tx: Sender<Value>,
    catalog: ModelCatalog,
    session: Option<SessionState>,
    /// Whether the client advertised form elicitation support at `initialize`.
    elicitation: bool,
    supports_boolean: bool,
    lua_event_handle: makima_lua::EventHandle,
    /// The prompt whose command is still being dispatched. It runs beside the
    /// input loop, so the answers and cancels its handler waits on still
    /// arrive.
    dispatch: Option<PendingDispatch>,
}

struct PendingDispatch {
    /// The prompt's own operation; `None` while it dispatches beside a
    /// running turn its message may join.
    operation_id: Option<u64>,
    /// [`Pending::cancels`] when the dispatch started.
    cancels: u64,
    request_id: RequestId,
    admission: PinnedCommandTarget,
    future: CommandFuture<InputDispatch>,
}

enum Step {
    Line(String),
    InputClosed,
    Dispatched(InputDispatch),
}

impl Server {
    fn respond(&self, id: RequestId, result: Result<AgentResponse, AcpError>) {
        send(&self.out_tx, Response::new(id, result));
    }
}

pub async fn serve(params: AcpParams) -> color_eyre::Result<()> {
    let (out_tx, out_rx) = flume::unbounded::<Value>();

    let writer_task = smol::spawn(async move {
        let stdout = std::io::stdout();
        while let Ok(msg) = out_rx.recv_async().await {
            let mut handle = stdout.lock();
            if serde_json::to_writer(&mut handle, &msg).is_ok() {
                let _ = handle.write_all(b"\n");
                let _ = handle.flush();
            }
        }
    });

    let mut server = Server {
        out_tx,
        catalog: ModelCatalog::offline(Arc::clone(&params.providers), &params.model_policy),
        session: None,
        elicitation: false,
        supports_boolean: false,
        lua_event_handle: params.lua_event_handle.clone(),
        dispatch: None,
    };

    let _discovery = server.catalog.discover(
        Arc::clone(&params.model_policy),
        params.model.provider.to_string(),
        |_| {},
    );
    let (in_tx, in_rx) = flume::unbounded::<String>();
    let _reader_task = smol::spawn(read_stdin(in_tx));
    let next_line = || async {
        in_rx
            .recv_async()
            .await
            .map_or(Step::InputClosed, Step::Line)
    };
    loop {
        let step = match server.dispatch.as_mut() {
            Some(dispatch) => {
                smol::future::or(next_line(), async {
                    Step::Dispatched((&mut dispatch.future).await)
                })
                .await
            }
            None => next_line().await,
        };
        match step {
            Step::Line(line) => handle_line(&mut server, &line, &params).await,
            Step::Dispatched(dispatched) => respond_dispatch(&mut server, dispatched).await,
            Step::InputClosed => break,
        }
    }

    if let Some(session) = &server.session {
        refuse_asks(session);
    }
    if let Some(dispatch) = server.dispatch.as_mut() {
        let dispatched = (&mut dispatch.future).await;
        respond_dispatch(&mut server, dispatched).await;
    }
    if let Some(session) = &server.session {
        finish_in_flight(session).await;
    }
    close_session(&mut server).await;
    drop(server);
    writer_task.await;

    Ok(())
}

async fn read_stdin(tx: Sender<String>) -> std::io::Result<()> {
    let mut reader = smol::io::BufReader::new(smol::Unblock::new(std::io::stdin()));
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        if tx.send_async(line).await.is_err() {
            return Ok(());
        }
    }
}

async fn handle_line(server: &mut Server, line: &str, params: &AcpParams) {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return;
    }
    let raw: Value = match serde_json::from_str(trimmed) {
        Ok(v) => v,
        Err(e) => {
            warn!(error = %e, "invalid JSON on stdin");
            server.respond(RequestId::Null, Err(AcpError::parse_error()));
            return;
        }
    };
    let id = raw.get("id").map(request_id);
    if raw.get("result").is_some() || raw.get("error").is_some() {
        handle_incoming_response(server, &raw);
    } else if let Some(method) = raw.get("method").and_then(Value::as_str) {
        match id {
            Some(id) => handle_request(server, method, id, &raw, params).await,
            None => handle_notification(server, method, &raw),
        }
    } else if let Some(id) = id {
        server.respond(id, Err(AcpError::invalid_request()));
    }
}

fn request_id(v: &Value) -> RequestId {
    serde_json::from_value(v.clone()).unwrap_or(RequestId::Null)
}

async fn handle_request(
    srv: &mut Server,
    method: &str,
    id: RequestId,
    raw: &Value,
    params: &AcpParams,
) {
    let result = match method {
        "initialize" => {
            srv.supports_boolean = supports_boolean_config(raw);
            srv.elicitation = parse_params::<InitializeRequest>(raw).is_ok_and(|req| {
                req.client_capabilities
                    .elicitation
                    .as_ref()
                    .is_some_and(|c| c.form.is_some())
            });
            Ok(AgentResponse::InitializeResponse(
                methods::initialize_response(),
            ))
        }
        "session/new" => new_session(srv, raw, params).await,
        "session/load" => load_session(srv, raw, params).await,
        "session/prompt" => match start_prompt(srv, raw, &id) {
            Ok(()) => return,
            Err(e) => Err(e),
        },
        "session/set_mode" => handle_set_mode(srv, raw, params).await,
        "session/set_config_option" => handle_set_config(srv, raw).await,
        _ => Err(AcpError::method_not_found()),
    };
    respond_request(srv, method, id, result);
}

fn respond_request(
    srv: &Server,
    method: &str,
    id: RequestId,
    result: Result<AgentResponse, AcpError>,
) {
    let session_started = matches!(method, "session/new" | "session/load") && result.is_ok();
    srv.respond(id, result);
    if session_started {
        emit_current_commands(srv);
    }
}

fn load_permissions(project_config: &ProjectConfig) -> Result<PermissionsConfig, AcpError> {
    makima_config::load_permissions(project_config)
        .map_err(|error| AcpError::new(-32603, error.to_string()))
}

fn trusted_project_config(
    cwd: &Path,
    storage: &StateDir,
    mode: TrustMode,
    policy: &TrustConfig,
) -> ProjectConfig {
    // ACP has no card, so policy is the only yes a cwd with no stored
    // decision can get.
    let (decision, pattern) =
        project::apply_policy(storage, project::resolve(storage, cwd, mode), policy);
    if let Some(pattern) = pattern {
        info!(%pattern, cwd = %cwd.display(), "ACP folder trusted by trust.paths policy");
    }
    // ACP never asks, so the restriction notice is part of what it reports.
    for warning in decision.notices() {
        warn!(%warning, "ACP project configuration trust warning");
    }
    decision.project_config
}

fn session_open_error(id: MakimaId, error: OpenSessionError) -> AcpError {
    match error {
        OpenSessionError::Load(error) => {
            AcpError::resource_not_found(Some(format!("session/{id}"))).data(json_str(&error))
        }
        OpenSessionError::Busy(_) => {
            session_registration_error(session_lock::OPEN_ELSEWHERE_MSG.to_owned())
        }
        error => session_registration_error(error.to_string()),
    }
}

async fn new_session(
    srv: &mut Server,
    raw: &Value,
    params: &AcpParams,
) -> Result<AgentResponse, AcpError> {
    let req: NewSessionRequest = parse_params(raw)?;
    let project_config = trusted_project_config(
        &req.cwd,
        &params.storage,
        params.trust_mode,
        &params.trust_policy,
    );
    let permissions = load_permissions(&project_config)?;
    close_session(srv).await;
    let model = if params.model_explicit {
        None
    } else {
        session_defaults::saved_model(&params.storage, &params.providers, &params.model_policy)
    };
    let model = model.as_ref().unwrap_or(&params.model);
    let seed = StoredSession::new(&model.spec(), &req.cwd.to_string_lossy());
    let id = seed.id;
    let (snapshot, mode) = open_acp_session(
        srv,
        params,
        id,
        SessionSource::New(seed),
        req.cwd,
        &req.mcp_servers,
        Some((project_config, permissions)),
    )
    .await?;
    let session_id = id.to_string();
    let resp =
        methods::new_session_response(&session_id, &mode, &srv.lua_event_handle.mode_registry())
            .config_options(methods::session_config_options(
                &snapshot,
                srv.supports_boolean,
            ));
    Ok(AgentResponse::NewSessionResponse(resp))
}

async fn load_session(
    srv: &mut Server,
    raw: &Value,
    params: &AcpParams,
) -> Result<AgentResponse, AcpError> {
    let req: LoadSessionRequest = parse_params(raw)?;
    let session_ref: SessionRef = req
        .session_id
        .0
        .parse()
        .map_err(|_| AcpError::resource_not_found(Some(req.session_id.0.to_string())))?;
    let id = session_ref.id();
    // ACP restores the saved cwd; the client's cwd is a fallback for old sessions.
    if srv
        .session
        .as_ref()
        .is_some_and(|session| session.handle.session_id.id() == id)
    {
        // This process already owns the lock. Re-read after draining the old
        // writer so recovery includes changes published during shutdown.
        let seed = StoredSession::load(id, &params.storage)
            .map_err(|error| session_open_error(id, OpenSessionError::Load(error)))?;
        let state = seed
            .latest_state()
            .map_err(|error| session_open_error(id, OpenSessionError::Load(error)))?;
        let config = state
            .scopes
            .get(&seed.root_agent_id())
            .and_then(|scope| scope.config.as_ref());
        load_permissions(&trusted_project_config(
            &effective_session_cwd(config, &seed.cwd, &req.cwd),
            &params.storage,
            params.trust_mode,
            &params.trust_policy,
        ))?;
        close_session(srv).await;
    }
    let (snapshot, mode) = open_acp_session(
        srv,
        params,
        id,
        SessionSource::Existing(id),
        req.cwd,
        &req.mcp_servers,
        None,
    )
    .await?;
    let resp = methods::load_session_response(&mode, &srv.lua_event_handle.mode_registry())
        .config_options(methods::session_config_options(
            &snapshot,
            srv.supports_boolean,
        ));
    Ok(AgentResponse::LoadSessionResponse(resp))
}

struct AcpServices<'a> {
    lua: HeadlessServices<'a>,
    params: &'a AcpParams,
    servers: &'a [McpServer],
    validated_project: Option<(ProjectConfig, PermissionsConfig)>,
    permission_error: Option<AcpError>,
}

impl FrontendServices for AcpServices<'_> {
    fn root_binding(&mut self) -> Option<RootBinding> {
        self.lua.root_binding()
    }

    fn configure<'a>(
        &'a mut self,
        params: &'a mut InteractiveParams,
        _continuing_root: bool,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let (project, permissions) = match self.validated_project.take() {
                Some(project) => project,
                None => {
                    let project = trusted_project_config(
                        &params.initial_wd,
                        &self.params.storage,
                        self.params.trust_mode,
                        &self.params.trust_policy,
                    );
                    let permissions = load_permissions(&project).map_err(|error| {
                        let message = error.to_string();
                        self.permission_error = Some(error);
                        message
                    })?;
                    (project, permissions)
                }
            };
            params.mcp_handle = start_mcp(
                &params.initial_wd,
                self.servers,
                project.clone(),
                self.params,
            )
            .await;
            params.project_config = project;
            params.permissions_config = permissions;
            Ok(())
        })
    }

    fn bind_root<'a>(
        &'a mut self,
        session: &'a SessionHandle,
    ) -> BoxFuture<'a, Result<(), String>> {
        self.lua.bind_root(session)
    }

    fn observe(&mut self, session: &SessionHandle) -> Box<dyn FnMut(&Envelope) + Send> {
        self.lua.observe(session)
    }
}

fn interactive_params(params: &AcpParams, cwd: PathBuf, elicitation: bool) -> InteractiveParams {
    InteractiveParams {
        config: params.config.clone(),
        permissions_config: params.permissions_config.clone(),
        timeouts: params.timeouts,
        prompt_slots: params.prompt_slots.clone(),
        yolo: params.yolo,
        system_prompt_override: params.system_prompt_override.clone(),
        append_system_prompt: params.append_system_prompt.clone(),
        defaults: params.defaults,
        profile: FrontendProfile {
            question_mode: if elicitation {
                QuestionMode::Elicitation
            } else {
                QuestionMode::Headless
            },
            ..Default::default()
        },
        plugin_rules: Arc::clone(&params.plugin_rules),
        state_dir: Some(params.storage.path().to_path_buf()),
        answers: true,
        ..InteractiveParams::new(
            params.model.clone(),
            Arc::clone(&params.providers),
            Arc::clone(&params.model_policy),
            params.lua_event_handle.mode_registry(),
            ProjectConfig::discover(&cwd),
            cwd,
        )
    }
}

async fn open_acp_session(
    srv: &mut Server,
    params: &AcpParams,
    id: MakimaId,
    source: SessionSource,
    cwd: PathBuf,
    servers: &[McpServer],
    validated_project: Option<(ProjectConfig, PermissionsConfig)>,
) -> Result<(SessionOptionsSnapshot, String), AcpError> {
    let mut services = AcpServices {
        lua: HeadlessServices::new("ACP", &srv.catalog, srv.lua_event_handle.clone()),
        params,
        servers,
        validated_project,
        permission_error: None,
    };
    let prepared = prepare(
        OpenRequest {
            params: interactive_params(params, cwd, srv.elicitation),
            durability: Durability::Persistent {
                storage: &params.storage,
                source: Box::new(source),
                explicit_model: params.model_explicit,
                require_matching_cwd: false,
                skip_startup_if_children_continue: true,
            },
            options: srv.lua_event_handle.session_option_catalog(),
            model_options: srv.catalog.snapshot(),
            prepare: headless::default_preparation(Arc::clone(&params.providers)),
            services: &mut services,
        },
        PrepareOptions::default(),
    )
    .await
    .map_err(|error| {
        services
            .permission_error
            .take()
            .unwrap_or_else(|| session_open_error(id, error))
    })?;
    let handle = prepared
        .publish()
        .await
        .map_err(|error| session_open_error(id, error))?;
    let bound = match services.lua.into_bound() {
        Ok(bound) => bound,
        Err(error) => {
            close_handle(&handle).await;
            return Err(session_registration_error(error));
        }
    };
    let mode = match bound.root.target.effective_config() {
        Ok(Some(config)) => config.mode.id().key().to_owned(),
        result => {
            close_handle(&handle).await;
            return Err(session_registration_error(result.err().map_or_else(
                || SESSION_ENDED_MESSAGE.to_owned(),
                |error| error.to_string(),
            )));
        }
    };
    // Keep the active session until the replacement is ready to publish.
    close_session(srv).await;
    bound.activate();
    let snapshot = install_session(srv, params, handle, bound);
    Ok((snapshot, mode))
}

fn injected_servers(servers: &[McpServer]) -> Vec<(String, RawTransport)> {
    servers
        .iter()
        .filter_map(|server| match server {
            McpServer::Http(http) => Some((
                server_name(&http.name),
                RawTransport::Http(RawHttpFields {
                    url: http.url.clone(),
                    headers: pairs(&http.headers, |h| (&h.name, &h.value)),
                    oauth: None,
                }),
            )),
            McpServer::Stdio(stdio) => Some((
                server_name(&stdio.name),
                RawTransport::Stdio(RawStdioFields {
                    command: iter::once(stdio.command.to_string_lossy().into_owned())
                        .chain(stdio.args.iter().cloned())
                        .collect(),
                    environment: pairs(&stdio.env, |e| (&e.name, &e.value)),
                }),
            )),
            _ => {
                warn!("ignoring injected MCP server, only http and stdio are supported");
                None
            }
        })
        .collect()
}

/// Clients name their servers freely, makima names them like `mcp.toml` does.
fn server_name(name: &str) -> String {
    name.chars()
        .take(MAX_SERVER_NAME_LEN)
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect()
}

fn pairs<T>(items: &[T], split: impl Fn(&T) -> (&String, &String)) -> HashMap<String, String> {
    items
        .iter()
        .map(|item| {
            let (name, value) = split(item);
            (name.clone(), value.clone())
        })
        .collect()
}

/// MCP is per session: its effective cwd selects project config and the client may inject servers.
/// Returns as soon as the config is read, the first prompt waits for the tools.
async fn start_mcp(
    cwd: &Path,
    servers: &[McpServer],
    project_config: ProjectConfig,
    params: &AcpParams,
) -> Option<McpHandle> {
    let (handle, errors) = mcp::start_with_extra_and_commands(
        cwd,
        project_config,
        injected_servers(servers),
        params.command_registry.clone(),
    )
    .await;
    if !errors.is_empty() {
        warn!(%errors, "MCP config errors");
    }
    handle
}

/// The client closed its input, so the asks it can no longer answer are
/// refused, now and from here on.
fn refuse_asks(session: &SessionState) {
    let permission_answers = {
        let mut pending = session.pending.lock().unwrap();
        pending.input_closed = true;
        for elicitation in std::mem::take(&mut pending.elicitations).into_values() {
            let _ = pending.with_live_root_turn(elicitation.turn_id, || {
                let _ = session
                    .answers()
                    .answer(elicitation.ask, elicitation::DISMISSED.into());
            });
        }
        std::mem::take(&mut pending.permissions)
    };
    deny_permissions(session.answers(), permission_answers);
}

/// The client closed its input but still reads the output: the work in
/// flight runs to its end and reports, background subagents and the turns
/// their results start included, while the asks it can no longer get
/// answered are refused.
async fn finish_in_flight(session: &SessionState) {
    refuse_asks(session);
    loop {
        let settled = {
            let pending = session.pending.lock().unwrap();
            if pending.operation.is_none() && pending.isolated.is_none() {
                break;
            }
            pending.settled.listen()
        };
        settled.await;
    }
    session.manager().wait_settled().await;
}

async fn close_session(srv: &mut Server) {
    // A dispatch with an operation is answered with the operations below.
    if let Some(dispatch) = srv.dispatch.take()
        && dispatch.operation_id.is_none()
    {
        respond_prompt(&srv.out_tx, dispatch.request_id, StopReason::Cancelled);
    }
    let Some(state) = srv.session.take() else {
        return;
    };
    srv.lua_event_handle.clear_orchestration_services();
    // The event pump dies with the session, so the requests it owed answers to
    // have to be answered here or the client waits on them forever.
    let (operations, permission_answers) = {
        let mut pending = state.pending.lock().unwrap();
        pending.elicitations.clear();
        (pending.take_all(), std::mem::take(&mut pending.permissions))
    };
    for request_id in operations.iter().flat_map(PendingOperation::requests) {
        respond_prompt(&srv.out_tx, request_id, StopReason::Cancelled);
    }
    deny_permissions(state.answers(), permission_answers);
    #[cfg(test)]
    if let Some(coordinator) = &state.test_coordinator
        && let Err(error) = coordinator.close().await
    {
        warn!(%error, "failed to close test coordinator");
    }
    #[cfg(test)]
    if let Some(graph) = state.test_graph {
        graph
            .manager
            .suspend(headless::SESSION_SHUTDOWN_TIMEOUT)
            .await;
        graph.manager.journal().invalidate_state_access();
        graph.task.cancel().await;
    }
    close_handle(&state.handle).await;
    state.command_projection_task.cancel().await;
    state.event_pump.finish().await;
    state.option_projection_task.cancel().await;
}

async fn close_handle(handle: &SessionHandle) {
    if let Err(error) = handle.close().await {
        warn!(%error, "failed to close ACP session");
    }
}

fn install_session(
    srv: &mut Server,
    params: &AcpParams,
    handle: SessionHandle,
    bound: BoundHeadless,
) -> SessionOptionsSnapshot {
    let command_registry = params.command_registry.clone();
    let command_target = session_command_target(
        &command_registry,
        bound.command_host(
            &handle,
            handle
                .command_host()
                .with_reset_session_guidance(NEW_SESSION_GUIDANCE),
        ),
    );
    bound.bind_commands(&handle, &command_registry, &command_target);
    let BoundHeadless {
        root: trusted_root,
        orchestration,
        ..
    } = bound;
    let coordinator = &handle.coordinator;
    let pending = Arc::new(Mutex::new(Pending {
        continuing_root: handle.continuing_root().clone(),
        ask_root: Some(trusted_root.target.clone()),
        ..Pending::default()
    }));
    let session_id = SessionId::from(handle.session_id.to_string());
    let home = makima_storage::paths::home();
    for update in translate::replay_history(
        handle.opening_history(),
        Some(handle.cwd()),
        home.as_deref(),
    ) {
        session_update(&srv.out_tx, &session_id, update);
    }
    if let Some(message) = handle.continuation_notice() {
        session_update(
            &srv.out_tx,
            &session_id,
            translate::text_delta(&format!("{message}\n")),
        );
    }
    let project_trusted = handle.permissions.project_is_trusted();
    let event_pump = start_event_pump(
        &handle.events,
        handle.session_id.clone(),
        srv.out_tx.clone(),
        Arc::clone(&pending),
        srv.elicitation,
        handle.answers.clone(),
        coordinator.read(),
        home,
        project_trusted,
        handle.opening_cost(),
    );
    let command_projection_task = watch_available_commands(
        srv.out_tx.clone(),
        session_id.clone(),
        command_registry.clone(),
        command_target.clone(),
    );
    let option_snapshot = coordinator.read().options();
    let option_projection = Arc::new(OptionProjection {
        out_tx: srv.out_tx.clone(),
        session_id,
        read: coordinator.read(),
        supports_boolean: srv.supports_boolean,
        emitted_version: Mutex::new(option_snapshot.version),
    });
    let option_projection_task = watch_config_options(
        Arc::clone(&option_projection),
        coordinator.read().subscribe(),
    );
    let session = srv.session.insert(SessionState {
        handle,
        #[cfg(test)]
        test_coordinator: None,
        #[cfg(test)]
        test_graph: None,
        #[cfg(test)]
        _test_storage: None,
        orchestration: Some(orchestration),
        pending,
        command_registry,
        command_target,
        command_root: trusted_root,
        command_projection_task,
        event_pump,
        option_projection: Some(option_projection),
        option_projection_task,
    });
    if session.handle.was_existing() {
        srv.lua_event_handle
            .notify_state_restored(session.command_root.target.clone());
    }
    session.handle.activate();
    option_snapshot
}

/// The target a session's prompts dispatch on, presented to the client.
fn session_command_target(registry: &CommandRegistry, host: PinnedCommandHost) -> TargetHandle {
    registry.bind_target_with_presentation(
        makima_agent::command::session_capabilities(),
        makima_agent::command::portable_capabilities(),
        Arc::new(host),
    )
}

fn emit_current_commands(srv: &Server) {
    let Some(session) = &srv.session else { return };
    let commands = session
        .command_registry
        .presented_commands(&session.command_target)
        .unwrap_or_default();
    emit_available_commands(
        &srv.out_tx,
        &SessionId::from(session.handle.session_id.to_string()),
        &commands,
    );
}

fn available_commands(commands: &[PresentedCommand]) -> Vec<AvailableCommand> {
    commands
        .iter()
        .map(|command| {
            let mut available = AvailableCommand::new(
                command.name.trim_start_matches('/'),
                command.description.to_string(),
            );
            if let Some(hint) = &command.argument_hint {
                available = available.input(AvailableCommandInput::Unstructured(
                    UnstructuredCommandInput::new(hint.to_string()),
                ));
            }
            available
        })
        .collect()
}

fn emit_available_commands(
    out_tx: &Sender<Value>,
    session_id: &SessionId,
    commands: &[PresentedCommand],
) {
    session_update(
        out_tx,
        session_id,
        SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(available_commands(
            commands,
        ))),
    );
}

fn emit_config_options(
    out_tx: &Sender<Value>,
    session_id: &SessionId,
    snapshot: &makima_agent::session_options::SessionOptionsSnapshot,
    supports_boolean: bool,
) {
    session_update(
        out_tx,
        session_id,
        SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(
            methods::session_config_options(snapshot, supports_boolean),
        )),
    );
}

fn watch_config_options(
    projection: Arc<OptionProjection>,
    mut subscription: makima_agent::session_options::SessionOptionsSubscription,
) -> smol::Task<()> {
    smol::spawn(async move {
        loop {
            let snapshot = subscription.changed().await;
            projection.emit(&snapshot);
        }
    })
}

fn watch_available_commands(
    out_tx: Sender<Value>,
    session_id: SessionId,
    registry: makima_commands::CommandRegistry,
    target: TargetHandle,
) -> smol::Task<()> {
    let subscription = registry.subscribe();
    smol::spawn(async move {
        let mut generation = subscription.generation();
        loop {
            generation = subscription.changed(generation).await;
            let Ok(commands) = registry.presented_commands(&target) else {
                return;
            };
            emit_available_commands(&out_tx, &session_id, &commands);
        }
    })
}

type StoredSession =
    makima_storage::sessions::Session<Message, TokenUsage, makima_agent::ToolOutput>;

fn validate_session<'a>(srv: &'a Server, requested: &str) -> Result<&'a SessionState, AcpError> {
    let session = srv.session.as_ref().ok_or_else(no_session)?;
    let active = session.handle.session_id.to_string();
    if active != requested
        || makima_agent::session_coordinator::SessionCoordinatorHandle::resolve(
            session.handle.session_id.id(),
        )
        .is_err()
    {
        return Err(AcpError::resource_not_found(Some(format!(
            "session/{requested}"
        ))));
    }
    Ok(session)
}

/// Starts dispatching the prompt's command; [`finish_prompt`] takes over
/// once it resolves.
fn start_prompt(srv: &mut Server, raw: &Value, id: &RequestId) -> Result<(), AcpError> {
    let req: PromptRequest = parse_params(raw)?;
    let session = validate_session(srv, req.session_id.0.as_ref())?;
    let content = extract_prompt_content(&req.prompt)?;
    if srv.dispatch.is_some() {
        return Err(AcpError::new(-32600, ACTIVE_OPERATION_MESSAGE));
    }
    if !session
        .manager()
        .same_manager(&session.command_root.target.manager())
        || session.manager().root_id().ok() != Some(session.command_root.target.id())
    {
        return Err(AcpError::new(-32603, SESSION_ENDED_MESSAGE));
    }
    let admission = PinnedCommandTarget::pin(session.command_root.clone())
        .map_err(session_registration_error)?;
    let mut pending = session.pending.lock().unwrap();
    let operation_id = (!pending.admits_prompt()?).then(|| {
        let operation_id = NEXT_OPERATION_ID.fetch_add(1, Ordering::Relaxed);
        pending.operation = Some(PendingOperation {
            id: operation_id,
            request_id: id.clone(),
            kind: OperationKind::Command,
            run_id: None,
            cancelling: false,
            cancel: None,
            joined: Vec::new(),
        });
        operation_id
    });
    let cancels = pending.cancels;
    drop(pending);
    let future = session.command_registry.dispatch_input_with_admission(
        &session.command_target,
        content,
        Arc::new(admission.clone()),
    );
    srv.dispatch = Some(PendingDispatch {
        operation_id,
        cancels,
        request_id: id.clone(),
        admission,
        future,
    });
    Ok(())
}

async fn respond_dispatch(srv: &mut Server, dispatched: InputDispatch) {
    let request_id = srv
        .dispatch
        .as_ref()
        .map(|dispatch| dispatch.request_id.clone());
    if let (Some(request_id), Err(error)) = (request_id, finish_prompt(srv, dispatched).await) {
        srv.respond(request_id, Err(error));
    }
}

/// Runs what the prompt's command resolved to, unless the prompt was
/// cancelled or its session closed while the command ran.
async fn finish_prompt(srv: &mut Server, dispatched: InputDispatch) -> Result<(), AcpError> {
    let Some(PendingDispatch {
        operation_id,
        cancels,
        request_id,
        admission,
        ..
    }) = srv.dispatch.take()
    else {
        return Ok(());
    };
    let Some(session) = srv.session.as_ref() else {
        return Ok(());
    };
    if operation_id.is_none() && session.pending.lock().unwrap().cancels != cancels {
        respond_prompt(&srv.out_tx, request_id, StopReason::Cancelled);
        return Ok(());
    }
    if let Some(operation_id) = operation_id {
        let cancelling = {
            let mut pending = session.pending.lock().unwrap();
            let Some(operation) = pending.operation.take_if(|operation| {
                operation.id == operation_id && operation.kind == OperationKind::Command
            }) else {
                return Ok(());
            };
            pending.settled.notify(usize::MAX);
            operation.cancelling
        };
        if cancelling {
            respond_prompt(&srv.out_tx, request_id, StopReason::Cancelled);
            return Ok(());
        }
    }
    run_dispatch(srv, &request_id, dispatched, &admission).await
}

async fn run_dispatch(
    srv: &Server,
    id: &RequestId,
    dispatch: InputDispatch,
    admission: &PinnedCommandTarget,
) -> Result<(), AcpError> {
    let session = srv.session.as_ref().ok_or_else(no_session)?;
    match dispatch {
        InputDispatch::LiteralInput(content) => {
            send_command_turn(
                session,
                id,
                AgentTurn {
                    content,
                    prompt: None,
                },
                admission,
            )
            .await
        }
        InputDispatch::Dispatched(CommandOutcome::Completed) => {
            if let Some(projection) = &session.option_projection {
                projection.emit_current();
            }
            respond_prompt(&srv.out_tx, id.clone(), StopReason::EndTurn);
            Ok(())
        }
        InputDispatch::Dispatched(CommandOutcome::AgentTurn(turn)) => {
            send_command_turn(session, id, turn, admission).await
        }
        InputDispatch::Dispatched(CommandOutcome::IsolatedTurn(turn)) => {
            send_isolated_turn(session, &srv.out_tx, id, turn, admission)
        }
        InputDispatch::Dispatched(CommandOutcome::ManualCompaction(instructions)) => {
            send_manual_compaction(session, &srv.out_tx, id, instructions, admission).await
        }
        InputDispatch::Dispatched(CommandOutcome::FrontendFeedback(feedback)) => {
            let text = feedback.to_string();
            let sid = SessionId::from(session.handle.session_id.to_string());
            let _pending = session.pending.lock().unwrap();
            session_update(&srv.out_tx, &sid, translate::text_delta(&text));
            respond_prompt(&srv.out_tx, id.clone(), StopReason::EndTurn);
            Ok(())
        }
        InputDispatch::Dispatched(CommandOutcome::Failed(error)) => Err(command_error(error)),
    }
}

async fn send_manual_compaction(
    session: &SessionState,
    out_tx: &Sender<Value>,
    id: &RequestId,
    instructions: Option<String>,
    admission: &PinnedCommandTarget,
) -> Result<(), AcpError> {
    let actor = admission.actor().map_err(session_registration_error)?;
    let operation_id = NEXT_OPERATION_ID.fetch_add(1, Ordering::Relaxed);
    let tool_id = format!("compact-{operation_id}");
    let (trigger, cancel) = makima_agent::cancel::CancelToken::new();
    {
        let mut pending = session.pending.lock().unwrap();
        if pending.operation.is_some() || pending.isolated.is_some() {
            return Err(AcpError::new(-32600, ACTIVE_OPERATION_MESSAGE));
        }
        pending.operation = Some(PendingOperation {
            id: operation_id,
            request_id: id.clone(),
            kind: OperationKind::ManualCompaction,
            run_id: None,
            cancelling: false,
            cancel: Some(WorkCancel::Control(trigger)),
            joined: Vec::new(),
        });
    }
    let sid = SessionId::from(session.handle.session_id.to_string());
    session_update(
        out_tx,
        &sid,
        translate::local_operation_pending(&tool_id, "Compact context"),
    );
    let (output, events) = flume::unbounded();
    if let Err(error) = session.handle.control_tx.send_to(
        actor,
        makima_agent::headless::InteractiveControl::ManualCompaction {
            instructions,
            output,
            cancel,
        },
    ) {
        release_operation(
            &session.pending,
            operation_id,
            OperationKind::ManualCompaction,
        );
        session_update(
            out_tx,
            &sid,
            translate::local_operation_terminal(&tool_id, Some(&error)),
        );
        return Err(AcpError::internal_error().data(Value::String(error)));
    }
    let pending = Arc::clone(&session.pending);
    let out_tx = out_tx.clone();
    smol::spawn(async move {
        while let Ok(event) = events.recv_async().await {
            use makima_agent::headless::ManualCompactionEvent;

            match event {
                ManualCompactionEvent::Started => {
                    session_update(&out_tx, &sid, translate::local_operation_started(&tool_id));
                }
                ManualCompactionEvent::Completed => {
                    finish_operation(
                        &pending,
                        operation_id,
                        OperationKind::ManualCompaction,
                        |request_id| {
                            session_update(
                                &out_tx,
                                &sid,
                                translate::local_operation_terminal(&tool_id, None),
                            );
                            respond_prompt(&out_tx, request_id, StopReason::EndTurn);
                        },
                    );
                    break;
                }
                ManualCompactionEvent::Cancelled => {
                    finish_operation(
                        &pending,
                        operation_id,
                        OperationKind::ManualCompaction,
                        |request_id| {
                            session_update(
                                &out_tx,
                                &sid,
                                translate::local_operation_terminal(&tool_id, Some("cancelled")),
                            );
                            respond_prompt(&out_tx, request_id, StopReason::Cancelled);
                        },
                    );
                    break;
                }
                ManualCompactionEvent::Failed(error) => {
                    finish_operation(
                        &pending,
                        operation_id,
                        OperationKind::ManualCompaction,
                        |request_id| {
                            session_update(
                                &out_tx,
                                &sid,
                                translate::local_operation_terminal(&tool_id, Some(&error)),
                            );
                            let error =
                                AcpError::internal_error().data(Value::String(error.clone()));
                            send(
                                &out_tx,
                                Response::new(request_id, Err::<AgentResponse, _>(error)),
                            );
                        },
                    );
                    break;
                }
            }
        }
        finish_operation(
            &pending,
            operation_id,
            OperationKind::ManualCompaction,
            |request_id| {
                session_update(
                    &out_tx,
                    &sid,
                    translate::local_operation_terminal(&tool_id, Some("event stream ended")),
                );
                let error = AcpError::internal_error()
                    .data(Value::String("manual compaction event stream ended".into()));
                send(
                    &out_tx,
                    Response::new(request_id, Err::<AgentResponse, _>(error)),
                );
            },
        );
    })
    .detach();
    Ok(())
}

fn send_isolated_turn(
    session: &SessionState,
    out_tx: &Sender<Value>,
    id: &RequestId,
    turn: IsolatedTurn,
    admission: &PinnedCommandTarget,
) -> Result<(), AcpError> {
    admission.validate().map_err(session_registration_error)?;
    let images = attachment_images(&turn.content.attachments);
    let operation_id = NEXT_OPERATION_ID.fetch_add(1, Ordering::Relaxed);
    let (trigger, cancel) = CancelToken::new();
    let events = {
        let mut pending = session.pending.lock().unwrap();
        if pending.isolated.is_some()
            || pending
                .operation
                .as_ref()
                .is_some_and(|operation| operation.kind != OperationKind::PrimaryTurn)
        {
            return Err(AcpError::new(-32600, ACTIVE_OPERATION_MESSAGE));
        }
        let events = admission
            .target
            .ask_isolated(turn.content.text.to_string(), images, cancel)
            .map_err(|error| AcpError::internal_error().data(Value::String(error.to_string())))?;
        pending.isolated = Some(PendingOperation {
            id: operation_id,
            request_id: id.clone(),
            kind: OperationKind::IsolatedTurn,
            run_id: None,
            cancelling: false,
            cancel: Some(WorkCancel::Control(trigger)),
            joined: Vec::new(),
        });
        events
    };
    let pending = Arc::clone(&session.pending);
    let out_tx = out_tx.clone();
    let sid = SessionId::from(session.handle.session_id.to_string());
    let mut question = turn.content.text.trim().chars();
    let mut title = format!(
        "/btw: {}",
        question
            .by_ref()
            .take(BTW_TITLE_QUESTION_LIMIT)
            .collect::<String>()
    );
    if question.next().is_some() {
        title.push('…');
    }
    smol::spawn(async move {
        project_isolated_turn(events, &pending, operation_id, title, &out_tx, &sid).await;
    })
    .detach();
    Ok(())
}

async fn project_isolated_turn(
    events: Receiver<IsolatedTurnEvent>,
    pending: &PendingState,
    operation_id: u64,
    title: String,
    out_tx: &Sender<Value>,
    sid: &SessionId,
) {
    let mut answer = String::new();
    let result = loop {
        match events.recv_async().await {
            Ok(IsolatedTurnEvent::TextDelta(text)) => answer.push_str(&text),
            Ok(IsolatedTurnEvent::ThinkingDelta(_)) => {}
            Ok(IsolatedTurnEvent::Discard) => answer.clear(),
            Ok(IsolatedTurnEvent::Done) => break Ok(StopReason::EndTurn),
            Ok(IsolatedTurnEvent::Cancelled) => break Ok(StopReason::Cancelled),
            Ok(IsolatedTurnEvent::Error(message)) => break Err(message),
            Err(_) => break Err(ISOLATED_EVENT_STREAM_ENDED.into()),
        }
    };

    let mut pending = pending.lock().unwrap();
    let Some(operation) = pending.isolated.take_if(|op| op.id == operation_id) else {
        return;
    };
    let result = if operation.cancelling {
        Ok(StopReason::Cancelled)
    } else {
        result
    };
    let request_id = operation.request_id.clone();
    drop(operation);
    if !matches!(result, Ok(StopReason::Cancelled)) {
        let (status, text) = match &result {
            Ok(_) => (ToolCallStatus::Completed, answer),
            Err(message) => (ToolCallStatus::Failed, message.clone()),
        };
        let call = ToolCall::new(format!("btw-{operation_id}"), title)
            .kind(ToolKind::Think)
            .status(status)
            .content(vec![ToolCallContent::from(ContentBlock::Text(
                TextContent::new(text),
            ))]);
        session_update(out_tx, sid, SessionUpdate::ToolCall(call));
    }
    match result {
        Ok(reason) => respond_prompt(out_tx, request_id, reason),
        Err(message) => send(
            out_tx,
            Response::<AgentResponse>::new(
                request_id,
                Err(AcpError::internal_error().data(Value::String(message))),
            ),
        ),
    }
    pending.settled.notify(usize::MAX);
}

async fn send_command_turn(
    session: &SessionState,
    id: &RequestId,
    turn: AgentTurn,
    admission: &PinnedCommandTarget,
) -> Result<(), AcpError> {
    let prompt = turn.prompt.map(|prompt| makima_agent::McpPromptRef {
        qualified_name: prompt.qualified_name.to_string(),
        arguments: prompt
            .arguments
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
    });
    let images = attachment_images(&turn.content.attachments);
    let mut input = AgentInput::new(turn.content.text.to_string(), images);
    input.prompt = prompt.map(Box::new);
    let session_ended = || AcpError::new(-32603, SESSION_ENDED_MESSAGE);
    let submission = session
        .input_tx()
        .admitter()
        .for_actor(admission.actor().map_err(session_registration_error)?);
    // Submitting under the lock records the turn before its events can
    // reach the pump.
    let mut pending = session.pending.lock().unwrap();
    pending.admits_prompt()?;
    let (ticket, run_id) = submission.submit(input).map_err(|error| {
        if error.is_closed() {
            session_ended()
        } else {
            AcpError::new(-32603, error.to_string())
        }
    })?;
    let pending = &mut *pending;
    if let Some(operation) = pending
        .operation
        .iter_mut()
        .chain(&mut pending.queued)
        .find(|operation| operation.run_id == Some(run_id))
    {
        operation.joined.push(id.clone());
        return Ok(());
    }
    let operation = PendingOperation {
        id: NEXT_OPERATION_ID.fetch_add(1, Ordering::Relaxed),
        request_id: id.clone(),
        kind: OperationKind::PrimaryTurn,
        run_id: Some(run_id),
        cancelling: false,
        cancel: Some(WorkCancel::Scope(
            CancelScope::Turn(ticket),
            session.cancellation().clone(),
        )),
        joined: Vec::new(),
    };
    if pending.operation.is_some() {
        pending.queued.push_back(operation);
    } else {
        pending.operation = Some(operation);
    }
    Ok(())
}

fn command_error(error: makima_commands::CommandError) -> AcpError {
    AcpError::new(-32602, error.to_string())
}

fn config_error(error: ConfigChangeError) -> AcpError {
    match &error {
        ConfigChangeError::Coordinator(SessionCoordinatorError::StaleSession(id)) => {
            AcpError::resource_not_found(Some(format!("session/{id}")))
        }
        _ if error.is_busy() => AcpError::new(-32600, error.to_string()),
        ConfigChangeError::Mode(ModeError::Unknown(_)) => AcpError::new(-32602, error.to_string()),
        ConfigChangeError::Option(option)
        | ConfigChangeError::Coordinator(SessionCoordinatorError::Option(option))
            if matches!(
                option,
                SessionOptionError::UnknownId(_)
                    | SessionOptionError::InvalidValue { .. }
                    | SessionOptionError::UnresolvedModel(_)
                    | SessionOptionError::FastUnsupported
                    | SessionOptionError::PolicyRejected(_)
                    | SessionOptionError::CallbackFailed(_)
            ) =>
        {
            AcpError::invalid_params().data(json_str(&error.to_string()))
        }
        _ => AcpError::internal_error().data(json_str(&error.to_string())),
    }
}

fn finish_operation(
    pending: &PendingState,
    operation_id: u64,
    kind: OperationKind,
    respond: impl FnMut(RequestId),
) -> bool {
    let operation = {
        let mut pending = pending.lock().unwrap();
        let matches = |operation: &mut PendingOperation| {
            operation.id == operation_id && operation.kind == kind
        };
        if pending.operation.as_mut().is_some_and(matches) {
            pending.settle()
        } else {
            return false;
        }
    };
    answer(operation, respond);
    true
}

/// Answers the prompts of the turn presented as {run_id}, running or queued.
fn finish_primary_run(
    pending: &PendingState,
    run_id: u64,
    turn_id: Option<TurnId>,
    respond: impl FnMut(RequestId),
) {
    let mut pending = pending.lock().unwrap();
    if let Some(turn_id) = turn_id {
        pending.continuing_root.remove(&turn_id);
        pending
            .elicitations
            .retain(|_, elicitation| elicitation.turn_id != turn_id);
    }
    let primary = |operation: &PendingOperation| {
        operation.kind == OperationKind::PrimaryTurn && operation.run_id == Some(run_id)
    };
    let operation = if pending.operation.as_ref().is_some_and(primary) {
        Some(pending.settle())
    } else if let Some(index) = pending.queued.iter().position(primary) {
        pending.queued.remove(index)
    } else {
        None
    };
    if let Some(operation) = operation {
        answer(operation, respond);
    }
}

/// Drops {operation} first, so its cancellation fires before the answers.
fn answer(operation: PendingOperation, respond: impl FnMut(RequestId)) {
    let requests: Vec<_> = operation.requests().collect();
    drop(operation);
    requests.into_iter().for_each(respond);
}

#[cfg(test)]
fn finish_active_operation(
    pending: &PendingState,
    kind: OperationKind,
    respond: impl FnMut(RequestId),
) -> bool {
    let operation_id = pending
        .lock()
        .unwrap()
        .operation
        .as_ref()
        .filter(|operation| operation.kind == kind)
        .map(|operation| operation.id);
    operation_id.is_some_and(|id| finish_operation(pending, id, kind, respond))
}

fn release_operation(pending: &PendingState, operation_id: u64, kind: OperationKind) {
    finish_operation(pending, operation_id, kind, |_| {});
}

fn respond_prompt(out_tx: &Sender<Value>, id: RequestId, reason: StopReason) {
    send(
        out_tx,
        Response::new(
            id,
            Ok(AgentResponse::PromptResponse(PromptResponse::new(reason))),
        ),
    );
}

async fn handle_set_mode(
    srv: &mut Server,
    raw: &Value,
    params: &AcpParams,
) -> Result<AgentResponse, AcpError> {
    let req: SetSessionModeRequest = parse_params(raw)?;
    validate_session(srv, req.session_id.0.as_ref())?;
    let mode_str = req.mode_id.0.to_string();
    let session = srv.session.as_ref().ok_or_else(no_session)?;
    let orchestration = session.orchestration.as_ref().ok_or_else(no_session)?;
    makima_lua::orchestration::set_mode(
        orchestration.as_ref(),
        session.handle.root(),
        &srv.lua_event_handle.mode_registry(),
        &mode_str,
        &params.storage,
    )
    .await
    .map_err(config_error)?;
    let sid = SessionId::from(session.handle.session_id.to_string());
    session_update(
        &srv.out_tx,
        &sid,
        SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new(SessionModeId::from(mode_str))),
    );
    Ok(AgentResponse::SetSessionModeResponse(
        SetSessionModeResponse::new(),
    ))
}

async fn handle_set_config(srv: &mut Server, raw: &Value) -> Result<AgentResponse, AcpError> {
    let req: SetSessionConfigOptionRequest = parse_params(raw)?;
    validate_session(srv, req.session_id.0.as_ref())?;
    let config_id = req.config_id.0.to_string();
    let value = match req.value {
        SessionConfigOptionValue::ValueId { value } => value.0.to_string(),
        SessionConfigOptionValue::Boolean { value } => String::from(if value {
            makima_agent::session_options::ENABLED_VALUE
        } else {
            makima_agent::session_options::DISABLED_VALUE
        }),
        _ => return Err(AcpError::invalid_params()),
    };
    let session = srv.session.as_mut().ok_or_else(no_session)?;
    let coordinator = session.coordinator();
    let snapshot = srv
        .lua_event_handle
        .set_session_option(coordinator.clone(), config_id.as_str(), value.as_str())
        .await
        .map_err(|error| match error {
            makima_lua::SessionOptionMutationError::Config(error) => config_error(error),
            makima_lua::SessionOptionMutationError::HostDead => {
                AcpError::internal_error().data(json_str(&error.to_string()))
            }
        })?;
    let projection = session.option_projection.as_ref().ok_or_else(no_session)?;
    projection.apply(&snapshot);
    Ok(AgentResponse::SetSessionConfigOptionResponse(
        SetSessionConfigOptionResponse::new(methods::session_config_options(
            &snapshot,
            srv.supports_boolean,
        )),
    ))
}

fn effective_session_cwd(
    config: Option<&StoredAgentConfig>,
    saved: &str,
    client: &Path,
) -> PathBuf {
    let cwd = Path::new(config.map_or(saved, |config| config.cwd.as_str()));
    if cwd.is_absolute() { cwd } else { client }.to_path_buf()
}

fn deny_permissions(answers: &AnswerRouter, permission_answers: HashMap<i64, AnswerKey>) {
    for ask in permission_answers.into_values() {
        let _ = answers.answer(ask, PermissionAnswer::Deny.encode());
    }
}

fn handle_notification(srv: &Server, method: &str, raw: &Value) {
    match method {
        "session/cancel" => {
            let Some(requested) = raw
                .get("params")
                .and_then(|params| params.get("sessionId"))
                .and_then(Value::as_str)
            else {
                return;
            };
            if let Ok(session) = validate_session(srv, requested) {
                let (cancellations, permission_answers) = {
                    let mut pending = session.pending.lock().unwrap();
                    let pending = &mut *pending;
                    pending.cancels += 1;
                    if pending.cancellation_in_progress() {
                        return;
                    }
                    let mut cancellations: Vec<_> = pending
                        .operation
                        .iter_mut()
                        .chain(&mut pending.queued)
                        .chain(&mut pending.isolated)
                        .filter_map(PendingOperation::start_cancelling)
                        .collect();
                    pending.cancelling_continuations.clear();
                    if !pending.continuing_root.is_empty()
                        && let Ok(actor) = session.command_root.target.actor()
                    {
                        for turn_id in std::mem::take(&mut pending.continuing_root) {
                            if let Some(ticket) = actor.turn_ticket(turn_id)
                                && ticket.peek().is_none()
                            {
                                if !cancellations
                                    .iter()
                                    .any(|cancel| cancel.turn_id() == Some(turn_id))
                                {
                                    cancellations.push(WorkCancel::Scope(
                                        CancelScope::Turn(ticket.clone()),
                                        session.cancellation().clone(),
                                    ));
                                }
                                pending.cancelling_continuations.push(ticket);
                            }
                        }
                    }
                    if cancellations.is_empty()
                        && pending.operation.is_none()
                        && pending.cancelling_continuations.is_empty()
                    {
                        return;
                    }
                    let permission_answers = std::mem::take(&mut pending.permissions);
                    pending.elicitations.clear();
                    (cancellations, permission_answers)
                };
                deny_permissions(session.answers(), permission_answers);
                for cancellation in cancellations {
                    cancellation.cancel();
                }
            }
        }
        _ => debug!(method, "unknown notification"),
    }
}

fn ask_id(id: &Value) -> Option<i64> {
    id.as_i64()
        .or_else(|| id.as_str().and_then(|s| s.parse().ok()))
}

fn handle_incoming_response(srv: &Server, raw: &Value) {
    let Some(session) = &srv.session else { return };
    let id_num = raw.get("id").and_then(ask_id);
    let mut pending = session.pending.lock().unwrap();
    if let Some(id) = id_num
        && let Some(elicitation) = pending.elicitations.remove(&id)
    {
        let answer = elicitation_answer(raw);
        let _ = pending.with_live_root_turn(elicitation.turn_id, || {
            let _ = session.answers().answer(elicitation.ask, answer);
        });
    } else if let Some(id) = id_num
        && let Some(ask) = pending.permissions.remove(&id)
    {
        let _ = session
            .answers()
            .answer(ask, permission_answer(raw).encode());
    } else {
        warn!(?id_num, "response for an unknown request id");
    }
}

/// A response we cannot read still has to answer the tool, or it waits on an
/// elicitation that will never come.
fn elicitation_answer(raw: &Value) -> String {
    match raw
        .get("result")
        .map(|result| serde_json::from_value::<CreateElicitationResponse>(result.clone()))
    {
        Some(Ok(resp)) => elicitation::response_payload(resp),
        _ => elicitation::DISMISSED.into(),
    }
}

/// A response we cannot read still has to answer the agent, or the tool waits
/// on a permission that will never come.
fn permission_answer(raw: &Value) -> PermissionAnswer {
    match raw
        .get("result")
        .map(|result| serde_json::from_value::<RequestPermissionResponse>(result.clone()))
    {
        Some(Ok(resp)) => permissions::outcome_to_answer(&resp.outcome),
        _ => PermissionAnswer::Deny,
    }
}

const UNSUPPORTED_CONTENT_BLOCK: &str = "unsupported content block in command prompt";

fn extract_prompt_content(blocks: &[ContentBlock]) -> Result<CommandContent, AcpError> {
    let mut text = String::new();
    let mut attachments = Vec::new();

    for block in blocks {
        match block {
            ContentBlock::Text(TextContent { text: part, .. }) => append(&mut text, part),
            ContentBlock::Image(ImageContent {
                data, mime_type, ..
            }) => attachments.push(CommandAttachment {
                media_type: Arc::from(mime_type.as_str()),
                data: Arc::from(data.as_str()),
            }),
            ContentBlock::Resource(res) => match &res.resource {
                EmbeddedResourceResource::TextResourceContents(resource) => {
                    append(
                        &mut text,
                        &format!("--- {} ---\\n{}", resource.uri, resource.text),
                    );
                }
                EmbeddedResourceResource::BlobResourceContents(_) | _ => {
                    return Err(
                        AcpError::invalid_params().data(json_str(&UNSUPPORTED_CONTENT_BLOCK))
                    );
                }
            },
            ContentBlock::ResourceLink(resource) => {
                append(&mut text, &format!("[Resource: {}]", resource.uri));
            }
            ContentBlock::Audio(_) => {
                return Err(AcpError::invalid_params().data(json_str(&UNSUPPORTED_CONTENT_BLOCK)));
            }
            _ => return Err(AcpError::invalid_params().data(json_str(&UNSUPPORTED_CONTENT_BLOCK))),
        }
    }

    Ok(CommandContent {
        text: Arc::from(text),
        attachments: Arc::from(attachments),
    })
}

fn append(text: &mut String, part: &str) {
    if !text.is_empty() {
        text.push('\n');
    }
    text.push_str(part);
}

/// Clients label images loosely, so a type makima does not know is sent as JPEG.
fn attachment_images(attachments: &[CommandAttachment]) -> Vec<ImageSource> {
    attachments
        .iter()
        .map(|attachment| {
            ImageSource::new(
                ImageMediaType::from_mime(&attachment.media_type).unwrap_or(ImageMediaType::Jpeg),
                Arc::clone(&attachment.data),
            )
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn start_event_pump(
    events: &Arc<SessionEventPump>,
    session_id: SessionRef,
    out_tx: Sender<Value>,
    pending: PendingState,
    elicitation: bool,
    answers: AnswerRouter,
    session: makima_agent::session_coordinator::SessionReadHandle,
    home: Option<PathBuf>,
    project_trusted: bool,
    initial_cost: Option<f64>,
) -> EventPump {
    let events = events.subscribe();
    let (stop, stopped) = flume::bounded(1);
    let task = smol::spawn(async move {
        let sid = SessionId::from(session_id.to_string());
        let mut cost_total = initial_cost;
        let mut context_window = None;
        let mut context_used = None;
        let mut tool_inputs: HashMap<String, Value> = HashMap::new();
        let mut stopping = false;
        loop {
            let next = if stopping {
                events.try_next()
            } else {
                match smol::future::or(async { Some(events.next().await) }, async {
                    match stopped.recv_async().await {
                        Ok(()) => None,
                        Err(_) => std::future::pending().await,
                    }
                })
                .await
                {
                    Some(next) => next,
                    None => {
                        stopping = true;
                        continue;
                    }
                }
            };
            let Some(SessionEvent::Agent(envelope)) = next else {
                break;
            };
            // ACP fences on the presentation the actor stamped, which is the
            // same identity the rest of the frontend uses.
            let run_id = envelope.presentation().unwrap_or_default();
            let turn_id = envelope.identity.and_then(|identity| identity.turn_id());
            let standalone_compaction = envelope
                .identity
                .is_some_and(|identity| matches!(identity.kind, ActorWorkKind::Compact { .. }));
            let (event, subagent) = (envelope.event, envelope.subagent);
            add_event_cost(&mut cost_total, &event);
            match &event {
                AgentEvent::TurnComplete(tc) if subagent.is_none() => {
                    context_window = Some(tc.context_window);
                    context_used =
                        Some(tc.context_size.unwrap_or_else(|| tc.usage.context_tokens()));
                }
                AgentEvent::ModelSwitched {
                    context_window: window,
                    ..
                } if subagent.is_none() => context_window = Some(*window),
                _ => {}
            }
            let is_root = subagent.is_none();
            if !is_root && !matches!(&event, AgentEvent::PermissionRequest { .. }) {
                if let AgentEvent::Question { ask, .. } = event {
                    let _ = answers.answer(ask, elicitation::DISMISSED.into());
                }
                continue;
            }

            let update = match event {
                AgentEvent::TextDelta { text } => translate::text_delta(&text),
                AgentEvent::ThinkingDelta { text } => translate::thinking_delta(&text),
                AgentEvent::ThinkingBlockEnd => translate::thinking_block_end(),
                AgentEvent::ToolPending { id, name } => translate::tool_pending(&id, &name),
                AgentEvent::ToolStart(event) => {
                    let update =
                        translate::tool_start(&event, session.cwd().as_deref(), home.as_deref());
                    if let Some(raw_input) = &event.raw_input {
                        tool_inputs.insert(event.id.clone(), raw_input.clone());
                    }
                    update
                }
                AgentEvent::ToolExecutionStart { id } => translate::tool_execution_start(&id),
                AgentEvent::ToolOutput { id, content } => translate::tool_output(&id, &content),
                AgentEvent::ToolDone(event) => {
                    translate::tool_done(&event, session.cwd().as_deref(), home.as_deref())
                }
                AgentEvent::TurnComplete(event) => translate::usage_update(&event, cost_total),
                AgentEvent::PermissionRequest {
                    id,
                    ask,
                    tool,
                    scopes,
                } => {
                    let raw_input = is_root.then(|| tool_inputs.get(&id)).flatten();
                    let request =
                        AgentRequest::RequestPermissionRequest(RequestPermissionRequest::new(
                            sid.clone(),
                            translate::permission_request(
                                &id,
                                format!("{tool}: {}", scopes.join(", ")),
                                &tool.to_string(),
                                raw_input,
                                session.cwd().as_deref(),
                                home.as_deref(),
                            ),
                            permissions::permission_options(project_trusted),
                        ));
                    let request_id = NEXT_OUTGOING_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
                    let mut pending = pending.lock().unwrap();
                    let send_request = || {
                        send_with_pending_tool_status(
                            &out_tx,
                            Request {
                                id: RequestId::Number(request_id),
                                method: Arc::from(request.method()),
                                params: Some(request),
                            },
                            "/params/toolCall",
                        );
                    };
                    if pending.refuses_asks() {
                        let _ = answers.answer(ask, PermissionAnswer::Deny.encode());
                    } else {
                        if let Some(turn_id) = turn_id.filter(|_| is_root) {
                            if pending.with_live_root_turn(turn_id, send_request).is_none() {
                                continue;
                            }
                        } else {
                            send_request();
                        }
                        pending.permissions.insert(request_id, ask);
                    }
                    continue;
                }
                AgentEvent::Question { id, ask, questions } => {
                    let mut pending = pending.lock().unwrap();
                    if let Some(turn_id) = turn_id
                        && !pending.operation.as_ref().is_some_and(|operation| {
                            operation.cancelling && operation.run_id == Some(run_id)
                        })
                        && !pending
                            .cancelling_continuations
                            .iter()
                            .any(|ticket| ticket.turn_id() == turn_id)
                    {
                        let form = (elicitation && !pending.input_closed)
                            .then(|| elicitation::build_form(&questions, &sid, &id))
                            .flatten();
                        let request_id = pending
                            .with_live_root_turn(turn_id, || {
                                if let Some(form) = form {
                                    let request = AgentRequest::CreateElicitationRequest(form);
                                    let outgoing_id =
                                        NEXT_OUTGOING_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
                                    send(
                                        &out_tx,
                                        Request {
                                            id: RequestId::Number(outgoing_id),
                                            method: Arc::from(request.method()),
                                            params: Some(request),
                                        },
                                    );
                                    Some(outgoing_id)
                                } else {
                                    let _ =
                                        answers.answer(ask.clone(), elicitation::DISMISSED.into());
                                    None
                                }
                            })
                            .flatten();
                        if let Some(request_id) = request_id {
                            pending
                                .elicitations
                                .insert(request_id, PendingElicitation { ask, turn_id });
                        }
                    }
                    continue;
                }
                AgentEvent::TurnOutcome(outcome) => {
                    tool_inputs.clear();
                    finish_primary_run(&pending, run_id, Some(outcome.turn_id()), |request_id| {
                        match &outcome {
                            TurnOutcome::Completed { reason, .. } => {
                                let resp = PromptResponse::new(translate::map_done_reason(*reason));
                                send(
                                    &out_tx,
                                    Response::new(
                                        request_id,
                                        Ok(AgentResponse::PromptResponse(resp)),
                                    ),
                                );
                            }
                            TurnOutcome::Cancelled { .. } => {
                                respond_prompt(&out_tx, request_id, StopReason::Cancelled);
                            }
                            TurnOutcome::Failed { failure, .. } => {
                                let error = if failure.kind == TurnFailureKind::Authentication {
                                    AcpError::auth_required()
                                        .data(Value::String(AUTH_FAILED_MSG.into()))
                                } else {
                                    AcpError::internal_error().data(json_str(&failure.user_message))
                                };
                                send(
                                    &out_tx,
                                    Response::<AgentResponse>::new(request_id, Err(error)),
                                );
                            }
                        }
                    });
                    continue;
                }
                AgentEvent::ControlComplete { .. } => {
                    tool_inputs.clear();
                    finish_primary_run(&pending, run_id, None, |request_id| {
                        respond_prompt(&out_tx, request_id, StopReason::EndTurn)
                    });
                    continue;
                }
                AgentEvent::ControlError { message } => {
                    tool_inputs.clear();
                    finish_primary_run(&pending, run_id, None, |request_id| {
                        let error = AcpError::internal_error().data(Value::String(message.clone()));
                        send(
                            &out_tx,
                            Response::<AgentResponse>::new(request_id, Err(error)),
                        );
                    });
                    continue;
                }
                AgentEvent::CompactionDone {
                    status,
                    error,
                    context_size,
                    cost,
                    ..
                } if standalone_compaction => {
                    tool_inputs.clear();
                    // A completed compaction moves the gauge; a paid one that
                    // did not still shows its charge at the size it left.
                    if context_size.is_some() {
                        context_used = context_size;
                    }
                    if (context_size.is_some() || cost.is_some())
                        && let Some(used) = context_used
                        && let Some(window) = session.context_window().or(context_window)
                    {
                        session_update(
                            &out_tx,
                            &sid,
                            translate::context_update(used, window, cost_total),
                        );
                    }
                    finish_primary_run(&pending, run_id, None, |request_id| match status {
                        CompactionStatus::Completed => {
                            respond_prompt(&out_tx, request_id, StopReason::EndTurn)
                        }
                        CompactionStatus::Cancelled => {
                            respond_prompt(&out_tx, request_id, StopReason::Cancelled)
                        }
                        CompactionStatus::Failed => {
                            let error = AcpError::internal_error()
                                .data(Value::String(error.clone().unwrap_or_default()));
                            send(
                                &out_tx,
                                Response::<AgentResponse>::new(request_id, Err(error)),
                            );
                        }
                    });
                    continue;
                }
                _ => continue,
            };
            session_update(&out_tx, &sid, update);
        }
        let unanswered = {
            let mut pending = pending.lock().unwrap();
            pending.elicitations.clear();
            if pending
                .operation
                .as_ref()
                .is_some_and(|operation| operation.kind == OperationKind::PrimaryTurn)
            {
                pending.take_all()
            } else {
                let isolated = pending.isolated.take();
                pending.settled.notify(usize::MAX);
                isolated.into_iter().collect()
            }
        };
        for request_id in unanswered.iter().flat_map(PendingOperation::requests) {
            let error = AcpError::internal_error().data(Value::String(EVENT_STREAM_ENDED.into()));
            send(
                &out_tx,
                Response::<AgentResponse>::new(request_id, Err(error)),
            );
        }
    });
    EventPump { task, stop }
}

/// A session's event pump. Finishing it forwards what the session already
/// emitted, such as a background child's last updates, before it stops.
struct EventPump {
    task: smol::Task<()>,
    stop: Sender<()>,
}

impl EventPump {
    #[cfg(test)]
    fn idle() -> Self {
        Self {
            task: smol::spawn(async {}),
            stop: flume::bounded(1).0,
        }
    }

    async fn finish(self) {
        let _ = self.stop.send(());
        self.task.await;
    }

    #[cfg(test)]
    fn detach(self) {
        self.task.detach();
    }
}

fn send(out_tx: &Sender<Value>, msg: impl Serialize) {
    if let Ok(json) = serde_json::to_value(JsonRpcMessage::wrap(msg)) {
        let _ = out_tx.send(json);
    }
}

fn send_with_pending_tool_status(out_tx: &Sender<Value>, msg: impl Serialize, pointer: &str) {
    if let Ok(mut json) = serde_json::to_value(JsonRpcMessage::wrap(msg)) {
        if let Some(tool_call) = json.pointer_mut(pointer).and_then(Value::as_object_mut) {
            tool_call.insert("status".into(), Value::String("pending".into()));
        }
        let _ = out_tx.send(json);
    }
}

fn session_update(out_tx: &Sender<Value>, sid: &SessionId, update: SessionUpdate) {
    let pending = matches!(
        &update,
        SessionUpdate::ToolCall(tool_call) if tool_call.status == ToolCallStatus::Pending
    ) || matches!(
        &update,
        SessionUpdate::ToolCallUpdate(tool_call) if tool_call.fields.status == Some(ToolCallStatus::Pending)
    );
    let notification =
        AgentNotification::SessionNotification(SessionNotification::new(sid.clone(), update));
    let notification = Notification {
        method: Arc::from("session/update"),
        params: Some(notification),
    };
    if pending {
        send_with_pending_tool_status(out_tx, notification, "/params/update");
    } else {
        send(out_tx, notification);
    }
}

fn no_session() -> AcpError {
    AcpError::new(-32600, "no active session")
}

fn session_registration_error(error: String) -> AcpError {
    AcpError::internal_error().data(json_str(&error))
}

fn supports_boolean_config(raw: &Value) -> bool {
    raw.pointer("/params/clientCapabilities/session/configOptions/boolean")
        .is_some_and(Value::is_object)
}

fn parse_params<T: serde::de::DeserializeOwned>(raw: &Value) -> Result<T, AcpError> {
    serde_json::from_value(raw.get("params").cloned().unwrap_or(Value::Null))
        .map_err(|e| AcpError::invalid_params().data(json_str(&e)))
}

fn json_str(e: &impl std::fmt::Display) -> Value {
    Value::String(e.to_string())
}

#[cfg(test)]
mod tests;
