use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io::{BufWriter, Write};
use std::iter;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::Duration;

use agent_client_protocol_schema::{
    AgentNotification, AgentResponse, AvailableCommand, AvailableCommandInput,
    AvailableCommandsUpdate, ConfigOptionUpdate, CreateElicitationResponse, CurrentModeUpdate,
    Error as AcpError, InitializeRequest, JsonRpcMessage, LoadSessionRequest, McpServer,
    NewSessionRequest, Notification, PromptRequest, PromptResponse, RequestId,
    RequestPermissionResponse, Response, SessionConfigOptionValue, SessionId, SessionModeId,
    SessionNotification, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, SetSessionModeRequest, SetSessionModeResponse, StopReason,
    ToolCallStatus, UnstructuredCommandInput,
};
use color_eyre::eyre::Context;
use event_listener::Event;
use flume::{Receiver, Sender};
use makima_agent::cancel::SessionCancellation;
use makima_agent::config_change::ConfigChangeError;
use makima_agent::headless::{
    self, FrontendProfile, InteractiveInputSender, InteractiveParams, ProviderPreparation,
    WorkCancel, call_names,
};
use makima_agent::permissions::PermissionAnswer;
use makima_agent::session::coordinator::{SessionCoordinatorError, SessionCoordinatorHandle};
use makima_agent::session::defaults as session_defaults;
use makima_agent::session::options::{MODEL_OPTION_ID, SessionOptionError, SessionOptionsSnapshot};
use makima_agent::session::{
    AnswerKey, AnswerRouter, Durability, FrontendServices, OpenRequest, OpenSessionError,
    PrepareOptions, SessionHandle, SessionSource, prepare,
};
use makima_agent::stop::StopRequest;
use makima_agent::tools::{QuestionMode, ToolRegistry};
use makima_agent::{AgentManagerHandle, AgentRef, CancelScope, ModeError, TurnId, TurnTicket};
use makima_commands::{
    AgentTurn, CommandError, CommandFuture, CommandOutcome, CommandRegistry, InputDispatch,
    PresentedCommand, TargetHandle,
};
use makima_config::project::{self, TrustMode};
use makima_config::{PermissionsConfig, ProjectConfig, TrustConfig};
use makima_domain::LockExt;
use makima_domain::id::{MakimaId, SessionRef};
use makima_lua::orchestration::{
    AUTH_CHECK_BOUND, AgentOrchestration, BoundHeadless, HeadlessServices, ModelCatalog,
    PinnedCommandHost, PinnedCommandTarget, TrustedTarget,
};
use makima_providers::provider::{BoxFuture, failing};
use makima_providers::{Message, ModelId, PreparedProvider, ProviderRegistry, TokenUsage};
use makima_storage::ordered_saves::OrderedSaves;
use makima_storage::session_lock;
use makima_storage::session_state::StoredAgentConfig;
use makima_storage::{StateDir, client_sessions};
use serde::Serialize;
use serde_json::Value;
use smol::io::AsyncBufReadExt;
use tracing::{debug, info, warn};

use crate::translate::{self, CallUpdates};
use crate::{AcpParams, elicitation, methods, permissions};

mod mcp_servers;
use mcp_servers::start_mcp;
mod content;
use content::extract_prompt_content;
mod event_pump;
use event_pump::{EventPump, start_event_pump};
mod operations;
use operations::{send_background_command, send_command_turn, send_manual_compaction};

const FIRST_OUTGOING_REQUEST_ID: i64 = 1000;
const WRITER_THREAD: &str = "acp-output";
/// How long a stop waits for what is still to be written. A client that no
/// longer reads must not hold it up.
const WRITE_LIMIT_ON_STOP: Duration = Duration::from_secs(3);
/// How long an ending server waits for what it still has to save, such as
/// the model the client switched to last.
const SAVES_FLUSH_BOUND: Duration = Duration::from_secs(5);
const CANCELLATION_IN_PROGRESS_CODE: i32 = -32001;
const INVALID_REQUEST_CODE: i32 = -32600;
const INVALID_PARAMS_CODE: i32 = -32602;
const INTERNAL_ERROR_CODE: i32 = -32603;
const CANCELLATION_IN_PROGRESS_MESSAGE: &str =
    "session cancellation is still in progress; retry the prompt";
const NEW_SESSION_GUIDANCE: &str = "Start a new conversation using the client’s new-session action. This conversation has not been changed.";
const ACTIVE_OPERATION_MESSAGE: &str = "session already has an active operation";
const SESSION_ENDED_MESSAGE: &str = "session ended";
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
    BackgroundCommand,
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
    background: Option<PendingOperation>,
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
            Some(_) => Err(active_operation_error()),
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
                .background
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

    /// Forgets the request for {ask}, whose answer nobody needs, and returns its
    /// id.
    fn withdraw_permission(&mut self, ask: &AnswerKey) -> Option<i64> {
        let mut asked = self.permissions.extract_if(|_, pending| pending == ask);
        asked.next().map(|(request_id, _)| request_id)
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
            .chain(self.background.take())
            .collect()
    }
}

type PendingState = Arc<Mutex<Pending>>;

struct OptionProjection {
    out_tx: Sender<Value>,
    session_id: SessionId,
    read: makima_agent::session::coordinator::SessionReadHandle,
    supports_boolean: bool,
    emitted_version: Mutex<u64>,
}

impl OptionProjection {
    fn apply(&self, snapshot: &makima_agent::session::options::SessionOptionsSnapshot) {
        self.update(snapshot, false);
    }

    fn emit(&self, snapshot: &makima_agent::session::options::SessionOptionsSnapshot) {
        self.update(snapshot, true);
    }

    fn update(
        &self,
        snapshot: &makima_agent::session::options::SessionOptionsSnapshot,
        emit: bool,
    ) {
        let mut emitted_version = self.emitted_version.lock_unpoisoned();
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
        &self.handle.manager
    }

    fn answers(&self) -> &AnswerRouter {
        &self.handle.answers
    }

    fn input_tx(&self) -> &InteractiveInputSender {
        &self.handle.input_tx
    }

    fn cancellation(&self) -> &SessionCancellation {
        &self.handle.cancellation
    }

    fn coordinator(&self) -> &SessionCoordinatorHandle {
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
    Stopped,
}

impl Server {
    fn respond(&self, id: RequestId, result: Result<AgentResponse, AcpError>) {
        send(&self.out_tx, Response::new(id, result));
    }
}

pub async fn serve(params: AcpParams) -> color_eyre::Result<()> {
    let (out_tx, out_rx) = flume::unbounded::<Value>();
    let output_closed = spawn_writer(out_rx, std::io::stdout(), params.stop.clone())
        .context("start the acp output thread")?;

    let mut server = Server {
        out_tx,
        catalog: acp_catalog(&params),
        session: None,
        elicitation: false,
        supports_boolean: false,
        lua_event_handle: params.lua_event_handle.clone(),
        dispatch: None,
    };

    let _discovery = server
        .catalog
        .discover(params.model.id.provider.to_string(), |_| {});
    let (in_tx, in_rx) = flume::unbounded::<String>();
    let _reader_task = smol::spawn(read_stdin(in_tx));
    serve_input(&mut server, &in_rx, &params, output_ended(&output_closed)).await;
    drop(server);
    output_flushed(&output_closed, &params.stop).await;
    flush_saves().await;
    Ok(())
}

/// Writes {out_rx} to {output} on a thread of its own: a client that stops
/// reading blocks a write, and no executor thread may wait on it. The
/// returned receiver disconnects once the writer ended, as it does once the
/// client stops reading. A write that fails loses the client through {stop}.
fn spawn_writer(
    out_rx: Receiver<Value>,
    output: impl Write + Send + 'static,
    stop: StopRequest,
) -> std::io::Result<Receiver<()>> {
    let (output_open, output_closed) = flume::bounded::<()>(0);
    thread::Builder::new()
        .name(WRITER_THREAD.into())
        .spawn(move || {
            let _output_open = output_open;
            write_messages(out_rx, output, &stop);
        })?;
    Ok(output_closed)
}

async fn output_ended(output_closed: &Receiver<()>) {
    let _ = output_closed.recv_async().await;
}

/// Waits until everything sent is written, and at most
/// [`WRITE_LIMIT_ON_STOP`] once a stop is requested.
async fn output_flushed(output_closed: &Receiver<()>, stop: &StopRequest) {
    smol::future::or(output_ended(output_closed), async {
        stop.requested().await;
        smol::Timer::after(WRITE_LIMIT_ON_STOP).await;
        warn!(
            limit_secs = WRITE_LIMIT_ON_STOP.as_secs(),
            "acp output not flushed before the stop"
        );
    })
    .await;
}

/// Serves {lines} until the client closes its input or a stop is requested,
/// and closes the session. A stop cancels what runs instead of finishing it.
async fn serve_input(
    server: &mut Server,
    lines: &Receiver<String>,
    params: &AcpParams,
    output_closed: impl Future<Output = ()>,
) {
    let stop = &params.stop;
    let next_line = || async {
        lines
            .recv_async()
            .await
            .map_or(Step::InputClosed, Step::Line)
    };
    let stopped = || async {
        stop.requested().await;
        Step::Stopped
    };
    loop {
        let step = match server.dispatch.as_mut() {
            Some(dispatch) => {
                smol::future::or(
                    stopped(),
                    smol::future::or(next_line(), async {
                        Step::Dispatched((&mut dispatch.future).await)
                    }),
                )
                .await
            }
            None => smol::future::or(stopped(), next_line()).await,
        };
        match step {
            Step::Line(line) => handle_line(server, &line, params).await,
            Step::Dispatched(dispatched) => respond_dispatch(server, dispatched).await,
            Step::InputClosed => break,
            Step::Stopped => {
                info!("acp stop requested, closing the session");
                return close_session(server).await;
            }
        }
    }

    finish(
        server,
        smol::future::or(output_closed, stop.requested()),
        params.config.background_wait_limit(),
    )
    .await;
}

/// The models of the client's sessions, the ones it switched to first.
fn acp_catalog(params: &AcpParams) -> ModelCatalog {
    ModelCatalog::new(
        Arc::clone(&params.providers),
        Arc::clone(&params.model_policy),
    )
    .remembering(params.storage.clone())
}

/// Waits, off the executor, for the saves still queued.
async fn flush_saves() {
    if !smol::unblock(|| OrderedSaves::flush_all(SAVES_FLUSH_BOUND)).await {
        warn!(bound = ?SAVES_FLUSH_BOUND, "some saves were still running when ACP ended");
    }
}

/// The client closed its input: the prompt still dispatching and the work in
/// flight end first, unless {output_gone} resolves, as nobody would read what
/// they report or a stop was requested. Then the session closes.
async fn finish(
    server: &mut Server,
    output_gone: impl Future<Output = ()>,
    wait_limit: Option<Duration>,
) {
    if let Some(session) = &server.session {
        refuse_asks(session);
    }
    let finished = async {
        if let Some(dispatch) = server.dispatch.as_mut() {
            let dispatched = (&mut dispatch.future).await;
            respond_dispatch(server, dispatched).await;
        }
        if let Some(session) = &server.session {
            finish_in_flight(session, wait_limit).await;
        }
    };
    smol::future::or(finished, output_gone).await;
    close_session(server).await;
}

/// Writes each message as a line until {output} fails, as it does once the
/// client stops reading. Nothing reaches the client after that, so the
/// session stops as if the client were gone, on every system.
fn write_messages(out_rx: Receiver<Value>, output: impl Write, stop: &StopRequest) {
    let mut output = BufWriter::new(output);
    while let Ok(msg) = out_rx.recv() {
        let written = serde_json::to_writer(&mut output, &msg)
            .map_err(std::io::Error::from)
            .and_then(|()| output.write_all(b"\n"))
            .and_then(|()| output.flush());
        if let Err(error) = written {
            warn!(%error, "acp output closed");
            stop.lose_client();
            return;
        }
    }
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
    respond_request(srv, method, id, result, &params.config.disabled_tools);
}

fn respond_request(
    srv: &Server,
    method: &str,
    id: RequestId,
    result: Result<AgentResponse, AcpError>,
    blocked: &[String],
) {
    let session_started = matches!(method, "session/new" | "session/load") && result.is_ok();
    srv.respond(id, result);
    if session_started {
        emit_current_commands(srv);
        notify_unknown_blocked_tools(srv, blocked);
    }
}

/// Tells the client, once the session's MCP servers have connected, which
/// names in `blocked` none of them publishes. Ends with the servers, which
/// closing the session shuts down.
fn notify_unknown_blocked_tools(srv: &Server, blocked: &[String]) {
    let Some(session) = &srv.session else { return };
    let Some(mcp) = session.handle.mcp().cloned() else {
        return;
    };
    let blocked = blocked.to_vec();
    let out_tx = srv.out_tx.clone();
    let session_id = SessionId::from(session.handle.session_id.to_string());
    smol::spawn(async move {
        if let Some(warning) = mcp
            .blocked_tools_warning(&blocked, ToolRegistry::global())
            .await
        {
            session_update(
                &out_tx,
                &session_id,
                translate::text_delta(&format!("{warning}\n")),
            );
        }
    })
    .detach();
}

fn load_permissions(project_config: &ProjectConfig) -> Result<PermissionsConfig, AcpError> {
    makima_config::load_permissions(project_config)
        .map_err(|error| AcpError::new(INTERNAL_ERROR_CODE, error.to_string()))
}

/// Reads the trust store on the blocking pool, never on the executor.
async fn trusted_project_config(
    cwd: &Path,
    storage: &StateDir,
    mode: TrustMode,
    policy: &TrustConfig,
) -> ProjectConfig {
    let (cwd, storage, policy) = (cwd.to_path_buf(), storage.clone(), policy.clone());
    smol::unblock(move || {
        // ACP has no card, so policy is the only yes a cwd with no stored
        // decision can get.
        let (decision, pattern) =
            project::apply_policy(&storage, project::resolve(&storage, &cwd, mode), &policy);
        if let Some(pattern) = pattern {
            info!(%pattern, cwd = %cwd.display(), "ACP folder trusted by trust.paths policy");
        }
        // ACP never asks, so the restriction notice is part of what it reports.
        for warning in decision.notices() {
            warn!(%warning, "ACP project configuration trust warning");
        }
        decision.project_config
    })
    .await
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

/// As [`session_open_error`], and says so when somebody runs the session elsewhere.
async fn refused_open(params: &AcpParams, id: MakimaId, error: OpenSessionError) -> AcpError {
    if matches!(error, OpenSessionError::Busy(_))
        && let Some(elsewhere) = params.elsewhere.clone()
    {
        let held = smol::unblock(move || elsewhere.busy(id)).await;
        if let Some(held) = held {
            return session_registration_error(held);
        }
    }
    session_open_error(id, error)
}

/// A session of its own for {cwd}, on the model new sessions start from.
async fn new_seed(params: &AcpParams, cwd: &Path) -> StoredSession {
    let model = if params.model_explicit {
        None
    } else {
        let (storage, providers, policy) = (
            params.storage.clone(),
            Arc::clone(&params.providers),
            Arc::clone(&params.model_policy),
        );
        smol::unblock(move || session_defaults::saved_model(&storage, &providers, &policy)).await
    };
    let model = model.as_ref().unwrap_or(&params.model);
    StoredSession::new(model.id.clone(), &cwd.to_string_lossy())
}

/// The client keeps the id of session {id} from here on, but the store gets
/// the session only with its first content. Remembering the id lets the client
/// load the session before that.
async fn remember_unsaved(srv: &Server, params: &AcpParams, id: MakimaId) {
    if srv
        .session
        .as_ref()
        .is_none_or(|session| session.handle.was_existing())
    {
        return;
    }
    let storage = params.storage.clone();
    if let Err(error) = smol::unblock(move || client_sessions::remember(&storage, id)).await {
        warn!(%id, %error, "the session cannot be loaded before its first prompt");
    }
}

/// Whether a client was given session {id}. If the store cannot tell, loading
/// the session says why.
async fn is_client_session(params: &AcpParams, id: MakimaId) -> bool {
    let storage = params.storage.clone();
    smol::unblock(move || client_sessions::is_known(&storage, id))
        .await
        .unwrap_or_default()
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
    )
    .await;
    let permissions = load_permissions(&project_config)?;
    // The old session closes only once the new one is there, and does nothing
    // more until then.
    if let Some(session) = &srv.session {
        cancel_work(session);
    }
    let seed = new_seed(params, &req.cwd).await;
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
    remember_unsaved(srv, params, id).await;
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
    let live = srv
        .session
        .as_ref()
        .filter(|session| session.handle.session_id.id() == id)
        .map(|session| session.handle.projection());
    // Without a first prompt the store does not have the session.
    let mut unsaved = None;
    // ACP restores the saved cwd; the client's cwd is a fallback for old sessions.
    if let Some(live) = live {
        unsaved = live
            .unsaved_session()
            .map_err(|error| session_registration_error(error.to_string()))?;
        // This process already owns the lock. Re-read after draining the old
        // writer so recovery includes changes published during shutdown.
        let seed = match unsaved.clone() {
            Some(session) => session,
            None => {
                let storage = params.storage.clone();
                smol::unblock(move || {
                    let header = StoredSession::load_header(id, &storage)?;
                    // Closing the live session first would leave the client
                    // with none when the log cannot be read.
                    header.check(&storage)?;
                    Ok(header)
                })
                .await
                .map_err(|error| session_open_error(id, OpenSessionError::Load(error)))?
            }
        };
        let state = seed
            .latest_state()
            .map_err(|error| session_open_error(id, OpenSessionError::Load(error)))?;
        let config = state
            .scopes
            .get(&seed.root_agent_id())
            .and_then(|scope| scope.config.as_ref());
        load_permissions(
            &trusted_project_config(
                &effective_session_cwd(config, &seed.cwd, &req.cwd),
                &params.storage,
                params.trust_mode,
                &params.trust_policy,
            )
            .await,
        )?;
        close_session(srv).await;
    } else if is_client_session(params, id).await {
        let mut session = new_seed(params, &req.cwd).await;
        session.id = id;
        unsaved = Some(session);
    }
    let (snapshot, mode) = open_acp_session(
        srv,
        params,
        id,
        unsaved.map_or(SessionSource::Existing(id), SessionSource::ExistingOrNew),
        req.cwd,
        &req.mcp_servers,
        None,
    )
    .await?;
    remember_unsaved(srv, params, id).await;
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
    fn extends(&mut self) -> Option<&mut (dyn FrontendServices + Send)> {
        Some(&mut self.lua)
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
                    )
                    .await;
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
                &params.config.disabled_tools,
            )
            .await?;
            params.project_config = project;
            params.permissions_config = permissions;
            Ok(())
        })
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

/// Prepares the model of a saved session. One its provider refuses still opens
/// the session, so the client can pick another: {refusal} gets the reason, and
/// every turn fails with it until then.
fn saved_preparation(
    providers: Arc<ProviderRegistry>,
    refusal: Arc<OnceLock<Arc<str>>>,
) -> ProviderPreparation {
    Box::new(|model| {
        Box::pin(async move {
            Ok(match providers.prepare(model.clone()).await {
                Ok(prepared) => prepared,
                Err(error) => {
                    let reason: Arc<str> = error.user_message().into();
                    let _ = refusal.set(format!("cannot use {}: {reason}", model.id).into());
                    PreparedProvider {
                        model,
                        provider: failing(reason),
                    }
                }
            })
        })
    })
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
    // The server outlives logins and logouts made elsewhere.
    smol::future::zip(
        srv.catalog.check_auth(AUTH_CHECK_BOUND),
        srv.catalog.recents_loaded(AUTH_CHECK_BOUND),
    )
    .await;
    let mut services = AcpServices {
        lua: HeadlessServices::new("ACP", &srv.catalog, srv.lua_event_handle.clone()),
        params,
        servers,
        validated_project,
        permission_error: None,
    };
    let providers = Arc::clone(&params.providers);
    let refusal = Arc::new(OnceLock::new());
    let preparation = if matches!(source, SessionSource::Existing(_)) {
        saved_preparation(providers, Arc::clone(&refusal))
    } else {
        headless::default_preparation(providers)
    };
    let prepared = match prepare(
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
            model_options: srv.catalog.ranked(),
            prepare: preparation,
            services: &mut services,
        },
        PrepareOptions::default(),
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(error) => {
            return Err(match services.permission_error.take() {
                Some(refused) => refused,
                None => refused_open(params, id, error).await,
            });
        }
    };
    let handle = prepared
        .publish()
        .await
        .map_err(|error| session_open_error(id, error))?;
    let opened = services.lua.into_bound().and_then(|bound| {
        let config = bound
            .root
            .target
            .effective_config()
            .map_err(|error| error.to_string())?
            .ok_or_else(|| SESSION_ENDED_MESSAGE.to_owned())?;
        Ok((bound, config.mode.id().key().to_owned()))
    });
    let (bound, mode) = match opened {
        Ok(opened) => opened,
        Err(error) => {
            close_handle(&handle).await;
            return Err(session_registration_error(error));
        }
    };
    // Keep the active session until the replacement is ready to publish.
    close_session(srv).await;
    bound.activate();
    // A check can land after `model_options` was read and before the root was
    // attached, and then no round publishes it here.
    if let Err(error) = handle
        .coordinator
        .update_model_values(|| srv.catalog.ranked())
        .await
    {
        warn!(session = %id, %error, "failed to publish the listed models");
    }
    let snapshot = install_session(srv, params, handle, bound).await;
    if let Some(refusal) = refusal.get() {
        session_update(
            &srv.out_tx,
            &SessionId::from(id.to_string()),
            translate::text_delta(&format!("{refusal}\n")),
        );
    }
    Ok((snapshot, mode))
}

/// The client closed its input, so the asks it can no longer answer are
/// refused, now and from here on.
fn refuse_asks(session: &SessionState) {
    let permission_answers = {
        let mut pending = session.pending.lock_unpoisoned();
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
    session
        .answers()
        .refuse_permissions(permission_answers.into_values());
}

/// The client closed its input but still reads the output: the work in
/// flight runs to its end and reports, background subagents and calls and the
/// turns their results start included, while the asks it can no longer get
/// answered are refused.
async fn finish_in_flight(session: &SessionState, wait_limit: Option<Duration>) {
    refuse_asks(session);
    loop {
        let settled = {
            let pending = session.pending.lock_unpoisoned();
            if pending.operation.is_none() && pending.background.is_none() {
                break;
            }
            pending.settled.listen()
        };
        settled.await;
    }
    let interrupted = session.manager().wait_finished(wait_limit).await;
    if let Some(limit) = wait_limit.filter(|_| !interrupted.is_empty()) {
        warn!(
            limit_secs = limit.as_secs(),
            calls = %call_names(&interrupted),
            "interrupted background calls after the wait limit"
        );
    }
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
        let mut pending = state.pending.lock_unpoisoned();
        pending.elicitations.clear();
        (pending.take_all(), std::mem::take(&mut pending.permissions))
    };
    for request_id in operations.iter().flat_map(PendingOperation::requests) {
        respond_prompt(&srv.out_tx, request_id, StopReason::Cancelled);
    }
    state
        .answers()
        .refuse_permissions(permission_answers.into_values());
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

async fn install_session(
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
    let coordinator = &handle.coordinator;
    let pending = Arc::new(Mutex::new(Pending {
        continuing_root: handle.continuing_root().clone(),
        ask_root: Some(bound.root.target.clone()),
        ..Pending::default()
    }));
    let session_id = SessionId::from(handle.session_id.to_string());
    let mut calls = CallUpdates::new(makima_storage::paths::home());
    let saved = &handle.projection().calls;
    let history = handle.opening_history();
    for update in calls
        .replay_history(history, saved, Some(handle.cwd()))
        .await
    {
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
        calls,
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
        orchestration: Some(Arc::clone(&bound.orchestration)),
        pending,
        command_registry,
        command_target,
        command_root: bound.root.clone(),
        command_projection_task,
        event_pump,
        option_projection: Some(option_projection),
        option_projection_task,
    });
    bound.start(&session.handle);
    session.handle.release_load_memory();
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
    snapshot: &makima_agent::session::options::SessionOptionsSnapshot,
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
    mut subscription: makima_agent::session::options::SessionOptionsSubscription,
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
        || makima_agent::session::coordinator::SessionCoordinatorHandle::resolve(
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
        return Err(active_operation_error());
    }
    if !session
        .manager()
        .same_manager(&session.command_root.target.manager())
        || session.manager().root_id().ok() != Some(session.command_root.target.id())
    {
        return Err(session_ended_error());
    }
    let admission = PinnedCommandTarget::pin(session.command_root.clone())
        .map_err(session_registration_error)?;
    let mut pending = session.pending.lock_unpoisoned();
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
    if operation_id.is_none() && session.pending.lock_unpoisoned().cancels != cancels {
        respond_prompt(&srv.out_tx, request_id, StopReason::Cancelled);
        return Ok(());
    }
    if let Some(operation_id) = operation_id {
        let cancelling = {
            let mut pending = session.pending.lock_unpoisoned();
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
        InputDispatch::Dispatched(CommandOutcome::Background(command)) => {
            send_background_command(session, &srv.out_tx, id, command, admission)
        }
        InputDispatch::Dispatched(CommandOutcome::ManualCompaction(instructions)) => {
            send_manual_compaction(session, &srv.out_tx, id, instructions, admission).await
        }
        InputDispatch::Dispatched(CommandOutcome::FrontendFeedback(feedback)) => {
            let text = feedback.to_string();
            let sid = SessionId::from(session.handle.session_id.to_string());
            let _pending = session.pending.lock_unpoisoned();
            session_update(&srv.out_tx, &sid, translate::text_delta(&text));
            respond_prompt(&srv.out_tx, id.clone(), StopReason::EndTurn);
            Ok(())
        }
        InputDispatch::Dispatched(CommandOutcome::Failed(error)) => {
            let missing_prompt = match (&error, session.handle.mcp()) {
                (CommandError::UnknownCommand(name), Some(mcp)) => {
                    mcp.reader().load().missing_command(name)
                }
                _ => None,
            };
            let message = missing_prompt.unwrap_or_else(|| error.to_string());
            Err(AcpError::new(INVALID_PARAMS_CODE, message))
        }
    }
}

fn config_error(error: ConfigChangeError) -> AcpError {
    match &error {
        ConfigChangeError::Coordinator(SessionCoordinatorError::StaleSession(id)) => {
            AcpError::resource_not_found(Some(format!("session/{id}")))
        }
        _ if error.is_busy() => AcpError::new(INVALID_REQUEST_CODE, error.to_string()),
        ConfigChangeError::Mode(ModeError::Unknown(_)) => {
            AcpError::new(INVALID_PARAMS_CODE, error.to_string())
        }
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
        let mut pending = pending.lock_unpoisoned();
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
    let mut pending = pending.lock_unpoisoned();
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
            makima_agent::session::options::ENABLED_VALUE
        } else {
            makima_agent::session::options::DISABLED_VALUE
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
    let snapshot = match current_model(&snapshot).filter(|_| config_id == MODEL_OPTION_ID) {
        Some(model) => {
            srv.catalog.record(&model);
            coordinator
                .update_model_values(|| srv.catalog.ranked())
                .await
                .unwrap_or_else(|error| {
                    warn!(session = %coordinator.session_id(), %error, "failed to publish the listed models");
                    snapshot
                })
        }
        None => snapshot,
    };
    let projection = session.option_projection.as_ref().ok_or_else(no_session)?;
    projection.apply(&snapshot);
    Ok(AgentResponse::SetSessionConfigOptionResponse(
        SetSessionConfigOptionResponse::new(methods::session_config_options(
            &snapshot,
            srv.supports_boolean,
        )),
    ))
}

fn current_model(snapshot: &SessionOptionsSnapshot) -> Option<ModelId> {
    let option = snapshot
        .options
        .iter()
        .find(|option| option.definition.id.as_ref() == MODEL_OPTION_ID)?;
    option.current_value.parse().ok()
}

fn effective_session_cwd(
    config: Option<&StoredAgentConfig>,
    saved: &str,
    client: &Path,
) -> PathBuf {
    let cwd = Path::new(config.map_or(saved, |config| config.cwd.as_str()));
    if cwd.is_absolute() { cwd } else { client }.to_path_buf()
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
                cancel_work(session);
            }
        }
        _ => debug!(method, "unknown notification"),
    }
}

/// Cancels what the client waits for and what goes on by itself. The session
/// stays open.
fn cancel_work(session: &SessionState) {
    let (cancellations, permission_answers) = {
        let mut pending = session.pending.lock_unpoisoned();
        let pending = &mut *pending;
        pending.cancels += 1;
        if pending.cancellation_in_progress() {
            return;
        }
        let mut cancellations: Vec<_> = pending
            .operation
            .iter_mut()
            .chain(&mut pending.queued)
            .chain(&mut pending.background)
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
    session
        .answers()
        .refuse_permissions(permission_answers.into_values());
    for cancellation in cancellations {
        cancellation.cancel();
    }
}

fn ask_id(id: &Value) -> Option<i64> {
    id.as_i64()
        .or_else(|| id.as_str().and_then(|s| s.parse().ok()))
}

fn handle_incoming_response(srv: &Server, raw: &Value) {
    let Some(session) = &srv.session else { return };
    let id_num = raw.get("id").and_then(ask_id);
    let mut pending = session.pending.lock_unpoisoned();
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
    let mut result = raw.get("result").cloned().unwrap_or_default();
    // The schema has no null, but a client may send one for a field left empty.
    if let Some(content) = result.get_mut("content").and_then(Value::as_object_mut)
        && content.get(elicitation::FEEDBACK_KEY) == Some(&Value::Null)
    {
        content.remove(elicitation::FEEDBACK_KEY);
    }
    match serde_json::from_value::<CreateElicitationResponse>(result) {
        Ok(resp) => elicitation::response_payload(resp),
        Err(_) => elicitation::DISMISSED.into(),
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

fn active_operation_error() -> AcpError {
    AcpError::new(INVALID_REQUEST_CODE, ACTIVE_OPERATION_MESSAGE)
}

fn session_ended_error() -> AcpError {
    AcpError::new(INTERNAL_ERROR_CODE, SESSION_ENDED_MESSAGE)
}

fn no_session() -> AcpError {
    AcpError::new(INVALID_REQUEST_CODE, "no active session")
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
