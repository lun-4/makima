//! Runs the slash commands of one session. What a command asks of its host is
//! done here, except for what needs a frontend: that goes to a client.

use std::any::Any;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use makima_agent::cancel::CancelToken;
use makima_agent::command::{command_input, models_response};
use makima_agent::manager::AgentIncarnation;
use makima_agent::{
    Admission, AgentInput, AgentRef, McpSnapshot, SubmissionPresentation, SubmitOptions,
    SubmitWhen, TurnAdmissionOptions, TurnOrigin, TurnProvenance,
};
use makima_commands::{
    AgentTurn, BackgroundCommand, BuiltinOperation, CommandAttachment, CommandContent,
    CommandError, CommandFuture, CommandHost, CommandOutcome, CommandRegistry, CompletionKind,
    CompletionProviders, HostContextRequest, HostContextResponse, HostRequest, HostResponse,
    InputDispatch, PreparedTarget, RegistrySnapshot, TargetCapabilities, TargetHandle,
};
use makima_domain::LockExt;
use makima_protocol::command::{CommandNews, FrontendAnswer, FrontendRequest};
use makima_protocol::config::{ConfigureChange, Configured, SaveDefaults};
use makima_protocol::rpc::{NO_CLIENT_ATTACHED, RequestId};
use makima_providers::ModelSelectionPatch;
use makima_storage::paths::home;

use crate::command_completions::{CommandCompletions, CompletionScene};
use crate::orchestration::{
    AgentOrchestration, CommandClient, CommandRunner, NEEDS_FRONTEND, OrchestrationServices,
    PinnedCommandTarget, TrustedTarget, command_runner,
};
use crate::path_completion::PathArgSource;
use crate::session_control::SessionControl;
use crate::wire::wire_incarnation;

/// Followed by the reason.
const DIRECTORY_ERROR: &str = "cd: ";

/// One client of a session, as its commands know it.
type SeatId = u64;

/// What a client has to hear, in the order it happened.
pub(crate) enum SeatNews {
    Ran {
        /// The run that waits for it. `None` for a command a plugin ran.
        run: Option<Run>,
        pinned: Option<Box<PinnedCommandTarget>>,
        outcome: CommandOutcome,
    },
    Told(CommandNews),
    Ask(FrontendRequest, FrontendReply),
}

pub(crate) type FrontendReply = flume::Sender<Result<FrontendAnswer, CommandError>>;

/// A run as the client asked for it.
pub(crate) struct Run {
    pub(crate) request: RequestId,
    pub(crate) shown: Option<u64>,
    pub(crate) text_only: bool,
}

/// A session's place in the registry, before its agents run.
pub struct PreparedCommands {
    registry: CommandRegistry,
    target: PreparedTarget,
    host: Arc<SessionHost>,
}

/// The commands of a session. Clones share it, and the last one to go gives its
/// place in the registry up.
#[derive(Clone)]
pub struct SessionCommands(Arc<Commands>);

struct Commands {
    registry: CommandRegistry,
    target: TargetHandle,
    root: AgentRef,
    orchestration: Arc<AgentOrchestration>,
    control: Option<SessionControl>,
    paths: Arc<PathArgSource>,
    seats: Mutex<Seats>,
}

/// The clients that show the session, the last active one at the end.
#[derive(Default)]
struct Seats {
    last: SeatId,
    clients: Vec<(SeatId, flume::Sender<SeatNews>)>,
}

#[derive(Default)]
struct SessionHost(OnceLock<Weak<Commands>>);

impl PreparedCommands {
    pub fn new(registry: CommandRegistry) -> Self {
        let host = Arc::new(SessionHost::default());
        Self {
            target: registry.prepare_target(TargetCapabilities::ALL, host.clone()),
            registry,
            host,
        }
    }

    pub fn handle(&self) -> &TargetHandle {
        self.target.handle()
    }

    pub fn snapshot(&self) -> RegistrySnapshot {
        self.target.snapshot()
    }

    /// Without {control}, a command that changes an agent is refused.
    pub fn activate(
        self,
        root: AgentRef,
        orchestration: Arc<AgentOrchestration>,
        control: Option<SessionControl>,
    ) -> SessionCommands {
        let commands = Arc::new(Commands {
            registry: self.registry,
            target: self.target.activate(),
            root,
            orchestration,
            control,
            paths: Arc::new(PathArgSource::new(home())),
            seats: Mutex::default(),
        });
        let _ = self.host.0.set(Arc::downgrade(&commands));
        SessionCommands(commands)
    }
}

/// A client's place among those that commands can turn to.
pub(crate) struct Seat {
    commands: SessionCommands,
    id: SeatId,
    pub(crate) news: flume::Receiver<SeatNews>,
}

impl Drop for Seat {
    fn drop(&mut self) {
        let mut seats = self.commands.0.seats.lock_unpoisoned();
        seats.clients.retain(|(id, _)| *id != self.id);
    }
}

impl Seat {
    /// Runs {content} for this client, pinned to {agent} from now on.
    pub(crate) fn run(
        &self,
        agent: Option<(AgentRef, Option<AgentIncarnation>)>,
        content: CommandContent,
        run: Run,
    ) {
        let commands = &self.commands.0;
        let client = CommandClient {
            seat: self.id,
            text_only: run.text_only,
        };
        commands.seats.lock_unpoisoned().activate(self.id);
        let pinned = agent.and_then(|(agent, incarnation)| commands.pin(agent, incarnation));
        let pinned = pinned.map(|pinned| pinned.run_by(client));
        let admission: Arc<dyn Any + Send + Sync> = match &pinned {
            Some(pinned) => Arc::new(pinned.clone()),
            None => Arc::new(client),
        };
        let running =
            commands
                .registry
                .dispatch_input_with_admission(&commands.target, content, admission);
        let (commands, seat) = (Arc::downgrade(commands), self.id);
        smol::spawn(async move {
            let outcome = match running.await {
                InputDispatch::Dispatched(outcome) => outcome,
                InputDispatch::LiteralInput(content) => CommandOutcome::AgentTurn(AgentTurn {
                    content,
                    prompt: None,
                }),
            };
            let Some(commands) = commands.upgrade() else {
                return;
            };
            let outcome = commands.leave_to_itself(Some(seat), outcome);
            let news = SeatNews::Ran {
                run: Some(run),
                pinned: pinned.map(Box::new),
                outcome,
            };
            commands.hand_over(Some(seat), news);
        })
        .detach();
    }

    pub(crate) fn completions(&self) -> CommandCompletions {
        let commands = &self.commands.0;
        CommandCompletions::new(commands.registry.clone(), commands.target.clone())
    }

    pub(crate) fn orchestration(&self) -> &AgentOrchestration {
        &self.commands.0.orchestration
    }

    /// What the user reads of {error}.
    pub(crate) fn explain(&self, error: &CommandError) -> String {
        let control = self.commands.0.control.as_ref();
        let mcp = control.and_then(|control| control.mcp.as_ref());
        match mcp {
            Some(mcp) => explain(error, &mcp.reader().load()),
            None => error.to_string(),
        }
    }

    /// How arguments complete for {agent}.
    pub(crate) fn scene(&self, agent: Option<AgentRef>) -> CompletionScene {
        self.commands.0.scene(agent)
    }

    /// The user does something here, so plugins turn to this client next.
    pub(crate) fn activate(&self) {
        let mut seats = self.commands.0.seats.lock_unpoisoned();
        seats.activate(self.id);
    }
}

impl Seats {
    fn activate(&mut self, seat: SeatId) {
        if let Some(index) = self.clients.iter().position(|(id, _)| *id == seat) {
            self.clients[index..].rotate_left(1);
        }
    }

    /// Hands {news} back when nobody is there to take it.
    fn send(&self, seat: Option<SeatId>, news: SeatNews) -> Option<SeatNews> {
        let client = match seat {
            Some(seat) => self.clients.iter().find(|(id, _)| *id == seat),
            None => self.clients.last(),
        };
        match client {
            Some((_, client)) => client.send(news).err().map(flume::SendError::into_inner),
            None => Some(news),
        }
    }
}

impl SessionCommands {
    /// For tests that run a command past every client.
    #[cfg(debug_assertions)]
    pub fn target_for_test(&self) -> &TargetHandle {
        &self.0.target
    }

    pub(crate) fn attach(&self) -> Seat {
        let (client, news) = flume::unbounded();
        let mut seats = self.0.seats.lock_unpoisoned();
        seats.last += 1;
        let id = seats.last;
        seats.clients.push((id, client));
        drop(seats);
        Seat {
            commands: self.clone(),
            id,
            news,
        }
    }

    /// Runs what plugins ask for outside a command. Its outcome goes to the
    /// client that was active last.
    pub fn runner(&self) -> CommandRunner {
        let commands = Arc::downgrade(&self.0);
        command_runner(
            self.0.registry.clone(),
            self.0.target.clone(),
            Arc::new(move |cmdline, outcome, admission| {
                let commands = commands.upgrade();
                Box::pin(async move {
                    let commands = commands.ok_or(NO_CLIENT_ATTACHED)?;
                    let needs_frontend = || format!("{cmdline} {NEEDS_FRONTEND}");
                    if matches!(outcome, CommandOutcome::Background(_)) && !commands.has_clients() {
                        return Err(needs_frontend());
                    }
                    let outcome = commands.leave_to_itself(None, outcome);
                    let news = SeatNews::Ran {
                        run: None,
                        pinned: Some(Box::new(admission)),
                        outcome,
                    };
                    commands
                        .hand_over(None, news)
                        .then_some(())
                        .ok_or_else(needs_frontend)
                })
            }),
        )
    }
}

impl Commands {
    fn scene(&self, agent: Option<AgentRef>) -> CompletionScene {
        let agent = agent.and_then(|agent| self.pin(agent, None));
        let cwd = |agent: &AgentRef| {
            Some(
                agent
                    .actor()
                    .ok()?
                    .effective_config()?
                    .context
                    .cwd()
                    .to_owned(),
            )
        };
        let cwd = agent
            .as_ref()
            .and_then(|agent| cwd(&agent.target))
            .or_else(|| cwd(&self.root))
            .unwrap_or_default();
        CompletionScene {
            agent: agent.as_ref().map(PinnedCommandTarget::incarnation),
            policy: agent
                .as_ref()
                .map(|agent| Arc::clone(&agent.template.model_policy)),
            cwd: cwd.to_string_lossy().into(),
            defaults: CompletionProviders::default()
                .with(CompletionKind::File, Arc::clone(&self.paths) as Arc<_>)
                .with(CompletionKind::Directory, Arc::clone(&self.paths) as Arc<_>)
                .with(
                    CompletionKind::Model,
                    Arc::new(self.orchestration.complete_models(agent)),
                ),
        }
    }

    fn pin(
        &self,
        agent: AgentRef,
        incarnation: Option<AgentIncarnation>,
    ) -> Option<PinnedCommandTarget> {
        let template = self.orchestration.template(&agent).ok()?;
        let target = TrustedTarget {
            target: agent,
            template,
        };
        match incarnation {
            Some(incarnation) => PinnedCommandTarget::pin_incarnation(target, incarnation),
            None => PinnedCommandTarget::pin(target),
        }
        .ok()
    }

    /// Whether what {news} says is taken care of. Without its client, a
    /// command still prompts its agent.
    fn hand_over(&self, seat: Option<SeatId>, news: SeatNews) -> bool {
        let unsent = self.seats.lock_unpoisoned().send(seat, news);
        let Some(SeatNews::Ran {
            pinned: Some(pinned),
            outcome,
            ..
        }) = unsent
        else {
            return unsent.is_none();
        };
        start(&pinned, outcome, None)
            .inspect_err(|error| tracing::warn!(%error, "a command started nothing"))
            .is_ok_and(|started| started.is_ok())
    }

    fn has_clients(&self) -> bool {
        !self.seats.lock_unpoisoned().clients.is_empty()
    }

    /// Lets a background command go on for as long as the session does. Its
    /// reply goes to {seat}, or to the client that is active when that is gone.
    /// Hands any other outcome back.
    fn leave_to_itself(
        self: &Arc<Self>,
        seat: Option<SeatId>,
        outcome: CommandOutcome,
    ) -> CommandOutcome {
        let CommandOutcome::Background(command) = outcome else {
            return outcome;
        };
        let BackgroundCommand {
            name,
            arguments,
            reply,
        } = command;
        let control = self.control.as_ref();
        let lifetime = control.map_or_else(CancelToken::none, |control| control.lifetime.clone());
        let commands = Arc::downgrade(self);
        smol::spawn(async move {
            let news = match lifetime.race(reply).await {
                Err(_) | Ok(Ok(None)) => return,
                Ok(Ok(Some(text))) => CommandNews::Replied {
                    command: format!("{name} {arguments}").trim_end().to_owned(),
                    text: text.to_string(),
                },
                Ok(Err(error)) => CommandNews::Failed {
                    message: error.to_string(),
                },
            };
            let Some(commands) = commands.upgrade() else {
                return;
            };
            let seats = commands.seats.lock_unpoisoned();
            if let Some(news) = seats.send(seat, SeatNews::Told(news)) {
                let _ = seats.send(None, news);
            }
        })
        .detach();
        CommandOutcome::Completed
    }

    fn tell(&self, seat: Option<SeatId>, news: CommandNews) {
        let _ = self
            .seats
            .lock_unpoisoned()
            .send(seat, SeatNews::Told(news));
    }

    /// Changes what {pinned} runs with. {done} hears of it before the command
    /// goes on.
    fn configure(
        self: &Arc<Self>,
        pinned: &PinnedCommandTarget,
        change: ConfigureChange,
        done: impl FnOnce(&Self, Configured) + Send + 'static,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        let changing = self
            .control
            .as_ref()
            .ok_or(CommandError::StaleTarget)
            .and_then(|control| {
                control
                    .configure(pinned.target.clone(), Some(pinned.incarnation()), change)
                    .map_err(producer_error)
            });
        let commands = Arc::clone(self);
        let (settled, outcome) = flume::bounded(1);
        // Detached: the change is saved also when nobody waits any more.
        smol::spawn(async move {
            let configured = match changing {
                Ok(changing) => changing.await.map_err(producer_error),
                Err(error) => Err(error),
            };
            let changed = configured.map(|configured| {
                done(&commands, configured);
                HostResponse::Completed
            });
            let _ = settled.send(changed);
        })
        .detach();
        Box::pin(async move {
            outcome
                .recv_async()
                .await
                .unwrap_or(Err(CommandError::StaleTarget))
        })
    }

    /// Lets the command go on at once. A failure is told as {what} went wrong.
    fn configure_later(
        self: &Arc<Self>,
        seat: Option<SeatId>,
        (target, incarnation): (AgentRef, Option<AgentIncarnation>),
        change: ConfigureChange,
        what: &'static str,
        news: impl FnOnce(Configured) -> Option<CommandNews> + Send + 'static,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        let changing = self
            .control
            .as_ref()
            .map(|control| control.configure(target, incarnation, change));
        let Some(changing) = changing else {
            return Box::pin(async { Err(CommandError::StaleTarget) });
        };
        let commands = Arc::clone(self);
        smol::spawn(async move {
            let configured = match changing {
                Ok(changing) => changing.await,
                Err(error) => Err(error),
            };
            let told = match configured {
                Ok(configured) => news(configured),
                Err(error) => Some(CommandNews::Failed {
                    message: format!("{what}{error}"),
                }),
            };
            if let Some(told) = told {
                commands.tell(seat, told);
            }
        })
        .detach();
        Box::pin(async { Ok(HostResponse::Completed) })
    }

    fn serve(
        self: &Arc<Self>,
        seat: Option<SeatId>,
        pinned: Option<PinnedCommandTarget>,
        request: HostRequest,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        let stale = || -> CommandFuture<Result<HostResponse, CommandError>> {
            Box::pin(async { Err(CommandError::StaleTarget) })
        };
        let operation = match request {
            HostRequest::Context(request) => return self.context(seat, pinned, request),
            HostRequest::Builtin(operation) => operation,
        };
        let request = match operation {
            BuiltinOperation::Compact(instructions) => {
                let compacted = pinned
                    .ok_or(CommandError::StaleTarget)
                    .and_then(|pinned| compact(&pinned, instructions).map_err(producer_error))
                    .map(|()| HostResponse::Completed);
                return Box::pin(async move { compacted });
            }
            operation @ (BuiltinOperation::ToggleFast
            | BuiltinOperation::ToggleWorkflow
            | BuiltinOperation::ReloadContext
            | BuiltinOperation::SelectModel(_)
            | BuiltinOperation::SetModel { .. }
            | BuiltinOperation::ChangeDirectory { .. }) => {
                let Some(pinned) = pinned else {
                    return stale();
                };
                return self.change(seat, &pinned, operation);
            }
            // The session's own, whichever agent the user looks at.
            BuiltinOperation::ToggleYolo => {
                let change = ConfigureChange::Yolo { enabled: None };
                let toggled = |configured: Configured| {
                    let enabled = configured.enabled?;
                    Some(CommandNews::Yolo { enabled })
                };
                return self.configure_later(seat, (self.root.clone(), None), change, "", toggled);
            }
            BuiltinOperation::OpenModelPicker => {
                let Some(pinned) = pinned else {
                    return stale();
                };
                FrontendRequest::OpenModelPicker {
                    agent: pinned.target.id(),
                    incarnation: wire_incarnation(pinned.incarnation()),
                }
            }
            BuiltinOperation::OpenTasks => FrontendRequest::OpenTasks,
            BuiltinOperation::ResetSession => FrontendRequest::ResetSession,
            BuiltinOperation::ToggleHelp => FrontendRequest::ToggleHelp,
            BuiltinOperation::FocusQueue => FrontendRequest::FocusQueue,
            BuiltinOperation::OpenThemePicker => FrontendRequest::OpenThemePicker,
            BuiltinOperation::SetTheme { name } => FrontendRequest::SetTheme {
                name: name.to_string(),
            },
            BuiltinOperation::OpenMcpPicker => FrontendRequest::OpenMcpPicker,
            BuiltinOperation::OpenLoginPicker => FrontendRequest::OpenLoginPicker,
            BuiltinOperation::Exit => FrontendRequest::Exit,
            BuiltinOperation::Reload => FrontendRequest::Reload,
            BuiltinOperation::Trust => FrontendRequest::Trust,
        };
        let asked = self.ask(seat, request);
        Box::pin(async move { asked.await.map(|_| HostResponse::Completed) })
    }

    fn change(
        self: &Arc<Self>,
        seat: Option<SeatId>,
        pinned: &PinnedCommandTarget,
        operation: BuiltinOperation,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        let on_root = pinned.target.id() == self.root.id();
        let selection: ModelSelectionPatch = match operation {
            BuiltinOperation::ToggleFast => {
                return self.configure(pinned, ConfigureChange::ToggleFast, |_, _| {});
            }
            BuiltinOperation::ToggleWorkflow => {
                return self.configure(pinned, ConfigureChange::ToggleWorkflow, |_, _| {});
            }
            BuiltinOperation::ReloadContext => {
                let told = move |commands: &Self, _| {
                    commands.tell(seat, CommandNews::ContextReloaded);
                };
                return self.configure(pinned, ConfigureChange::ReloadContext, told);
            }
            BuiltinOperation::ChangeDirectory { path } => {
                let path = path.to_string_lossy().into_owned();
                let change = ConfigureChange::Cwd { path };
                let moved = move |configured: Configured| {
                    let cwd = configured.cwd.filter(|_| on_root)?;
                    Some(CommandNews::Moved { cwd })
                };
                let target = (pinned.target.clone(), Some(pinned.incarnation()));
                return self.configure_later(seat, target, change, DIRECTORY_ERROR, moved);
            }
            BuiltinOperation::SelectModel(selection) => selection,
            BuiltinOperation::SetModel { model } => model.into(),
            _ => return Box::pin(async { Err(CommandError::StaleTarget) }),
        };
        let model = selection.model_id().filter(|_| on_root);
        let change = ConfigureChange::Model {
            selection,
            save: SaveDefaults::Named,
        };
        self.configure(pinned, change, move |commands, _| {
            if let Some(model) = model {
                commands.tell(seat, CommandNews::ModelSelected { model });
            }
        })
    }

    fn context(
        &self,
        seat: Option<SeatId>,
        pinned: Option<PinnedCommandTarget>,
        request: HostContextRequest,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        if request == HostContextRequest::ThemeNames {
            let asked = self.ask(seat, FrontendRequest::ThemeNames);
            return Box::pin(async move {
                let names = asked.await?.names.into_iter().map(Arc::from).collect();
                Ok(HostResponse::Context(HostContextResponse::Values(names)))
            });
        }
        let context = self.agent_context(pinned, request);
        Box::pin(async move { context.map(HostResponse::Context) })
    }

    fn agent_context(
        &self,
        pinned: Option<PinnedCommandTarget>,
        request: HostContextRequest,
    ) -> Result<HostContextResponse, CommandError> {
        if request == HostContextRequest::SessionId {
            let control = self.control.as_ref().ok_or(CommandError::StaleTarget)?;
            let id = control.coordinator.session_id().to_string();
            return Ok(HostContextResponse::SessionId(id.into()));
        }
        let pinned = pinned.ok_or(CommandError::StaleTarget)?;
        let config = pinned
            .actor()
            .ok()
            .and_then(|actor| actor.effective_config())
            .ok_or(CommandError::StaleTarget)?;
        Ok(match request {
            HostContextRequest::WorkingDirectory => {
                HostContextResponse::WorkingDirectory(config.context.cwd().to_path_buf())
            }
            HostContextRequest::FastModeSupported => HostContextResponse::FastModeSupported(
                config.model.supports_fast() || config.model.fast_pending(),
            ),
            HostContextRequest::Models => {
                let template = &pinned.template;
                models_response(&template.providers, &template.model_policy)
            }
            HostContextRequest::SessionId | HostContextRequest::ThemeNames => {
                HostContextResponse::Unavailable
            }
        })
    }

    fn ask(
        &self,
        seat: Option<SeatId>,
        request: FrontendRequest,
    ) -> CommandFuture<Result<FrontendAnswer, CommandError>> {
        let (reply, answer) = flume::bounded(1);
        let _ = self
            .seats
            .lock_unpoisoned()
            .send(seat, SeatNews::Ask(request, reply));
        Box::pin(async move {
            answer
                .recv_async()
                .await
                .unwrap_or_else(|_| Err(producer_error(NO_CLIENT_ATTACHED)))
        })
    }
}

impl CommandHost for SessionHost {
    /// The root, for a command that nobody pinned.
    fn admission_context(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        let commands = self.0.get()?.upgrade()?;
        let pinned = commands.pin(commands.root.clone(), None)?;
        Some(Arc::new(pinned))
    }

    fn request(&self, request: HostRequest) -> CommandFuture<Result<HostResponse, CommandError>> {
        self.request_with_admission(request, self.admission_context())
    }

    fn request_with_admission(
        &self,
        request: HostRequest,
        admission: Option<Arc<dyn Any + Send + Sync>>,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        let commands = self.0.get().and_then(Weak::upgrade);
        let admission = admission.as_deref();
        let pinned = admission.and_then(<dyn Any + Send + Sync>::downcast_ref);
        let pinned: Option<PinnedCommandTarget> = pinned.cloned();
        let live = |pinned: &PinnedCommandTarget| {
            pinned.validate().is_ok() && pinned.target.validate_live().is_ok()
        };
        let Some(commands) = commands.filter(|_| pinned.as_ref().is_none_or(live)) else {
            return Box::pin(async { Err(CommandError::StaleTarget) });
        };
        let client: Option<CommandClient> = pinned
            .as_ref()
            .and_then(PinnedCommandTarget::client)
            .or_else(|| admission?.downcast_ref().copied());
        let seat = client.map(|client| client.seat);
        commands.serve(seat, pinned, request)
    }
}

/// The prompts of an MCP server are commands only while it runs, so an unknown
/// one may have a reason.
fn explain(error: &CommandError, mcp: &McpSnapshot) -> String {
    let missing_prompt = match error {
        CommandError::UnknownCommand(name) => mcp.missing_command(name),
        _ => None,
    };
    missing_prompt.unwrap_or_else(|| error.to_string())
}

/// What a command's outcome leads to for the client that hears of it.
pub(crate) enum Started {
    Prompted(Admission),
    Completed,
}

/// Carries out an outcome that is the worker's to carry out, on the agent the
/// command was pinned to. Hands any other back.
pub(crate) fn start(
    pinned: &PinnedCommandTarget,
    outcome: CommandOutcome,
    shown: Option<u64>,
) -> Result<Result<Started, CommandOutcome>, String> {
    match outcome {
        CommandOutcome::AgentTurn(turn) => {
            pinned.validate()?;
            prompt(&pinned.target, command_input(turn)?, shown)
                .map(|admission| Ok(Started::Prompted(admission)))
        }
        CommandOutcome::ManualCompaction(instructions) => {
            compact(pinned, instructions).map(|()| Ok(Started::Completed))
        }
        CommandOutcome::Completed => Ok(Ok(Started::Completed)),
        outcome => Ok(Err(outcome)),
    }
}

fn prompt(target: &AgentRef, input: AgentInput, shown: Option<u64>) -> Result<Admission, String> {
    let root = target.snapshot().map_err(|error| error.to_string())?;
    let admission = TurnAdmissionOptions {
        when: SubmitWhen::Queue,
        provenance: TurnProvenance {
            origin: TurnOrigin::User,
            ..Default::default()
        },
        presentation: SubmissionPresentation {
            after: shown.filter(|_| root.parent_id.is_none()),
            ..Default::default()
        },
        ..Default::default()
    };
    let options = SubmitOptions {
        admission,
        ..Default::default()
    };
    target
        .admit(input, options)
        .map_err(|error| error.to_string())
}

fn compact(pinned: &PinnedCommandTarget, instructions: Option<String>) -> Result<(), String> {
    let actor = pinned.actor()?;
    let run_id = actor.reserve_presentation(actor.presentation_id());
    actor
        .push_compact(run_id, instructions)
        .map(drop)
        .map_err(|error| error.to_string())
}

pub(crate) fn command_content(input: AgentInput) -> CommandContent {
    CommandContent {
        text: input.message.into(),
        attachments: input
            .images
            .into_iter()
            .map(|image| CommandAttachment {
                media_type: image.media_type.mime().into(),
                data: image.data,
            })
            .collect(),
    }
}

fn producer_error(error: impl ToString) -> CommandError {
    CommandError::Producer(error.to_string().into())
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::path::PathBuf;

    use makima_agent::actor::ActorHistory;
    use makima_agent::command::{CommandScope, CustomCommand, StandardCommands};
    use makima_agent::tools::cli_tool_ctx;
    use makima_agent::{
        ActorBackend, AgentManagerHandle, AgentMode, BackendResult, CompactionOutcome,
        EffectiveAgentConfig, McpServerInfo, McpServerStatus, ModeId, ModeRegistry, RunSettings,
        TurnContext, WorkKind,
    };
    use makima_commands::{
        CommandArguments, CommandBehavior, CommandDocs, CommandInvocation, CommandSpec, Producer,
        ProducerPrecedence, Registration,
    };
    use makima_providers::provider::{BoxFuture, unconfigured};
    use makima_providers::{Model, ModelId};
    use test_case::test_case;

    use super::*;
    use crate::orchestration::CLOSED_TARGET_ERR;
    use crate::test_support::HANG_GUARD;

    const COMMAND: &str = "/user:pinned";
    const CONTENT: &str = "captured command";
    const NO_NEWS: &str = "the client hears of the command";

    struct IdleBackend;

    impl ActorBackend for IdleBackend {
        fn run_turn<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: AgentInput,
            _: WorkKind,
        ) -> BoxFuture<'a, BackendResult> {
            Box::pin(pending())
        }

        fn run_compact<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: Option<&'a str>,
        ) -> BoxFuture<'a, BackendResult> {
            Box::pin(async {
                BackendResult::compacted(CompactionOutcome::Completed { context_size: 0 })
            })
        }
    }

    struct Fixture {
        commands: SessionCommands,
        root: AgentRef,
        orchestration: Arc<AgentOrchestration>,
        _standard: StandardCommands,
    }

    fn trusted(target: &AgentRef) -> TrustedTarget {
        TrustedTarget {
            target: target.clone(),
            template: cli_tool_ctx(std::env::current_dir().unwrap()),
        }
    }

    fn agent() -> AgentRef {
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        let settings = RunSettings {
            provider: unconfigured(),
            model: Model::from_id(ModelId::new("test", "model")),
            fast: false,
            workflow: false,
            thinking: Default::default(),
        };
        let config = EffectiveAgentConfig::new(settings, AgentMode::Build)
            .with_mode_def(ModeRegistry::builtin().get(&ModeId::Build));
        smol::block_on(
            manager.create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<_, String>(Box::new(IdleBackend) as Box<dyn ActorBackend>)
            }),
        )
        .unwrap()
    }

    fn fixture() -> Fixture {
        let registry = CommandRegistry::new();
        let custom = CustomCommand {
            name: "pinned".into(),
            description: CONTENT.into(),
            content: CONTENT.into(),
            scope: CommandScope::User,
            accepts_args: false,
            argument_hint: None,
        };
        let standard = StandardCommands::register(&registry, &[custom]).unwrap();
        let root = agent();
        let orchestration = Arc::new(AgentOrchestration::default());
        orchestration.register_root(trusted(&root), None);
        let commands = PreparedCommands::new(registry).activate(
            root.clone(),
            Arc::clone(&orchestration),
            None,
        );
        Fixture {
            commands,
            root,
            orchestration,
            _standard: standard,
        }
    }

    fn run() -> Run {
        Run {
            request: RequestId::Number(1),
            shown: None,
            text_only: false,
        }
    }

    fn ran(seat: &Seat) -> (Option<Box<PinnedCommandTarget>>, CommandOutcome) {
        match seat.news.recv_timeout(HANG_GUARD).expect(NO_NEWS) {
            SeatNews::Ran {
                pinned, outcome, ..
            } => (pinned, outcome),
            SeatNews::Told(_) | SeatNews::Ask(..) => panic!("{NO_NEWS}"),
        }
    }

    fn is_prompt(outcome: &CommandOutcome) -> bool {
        matches!(outcome, CommandOutcome::AgentTurn(turn) if turn.content.text.as_ref() == CONTENT)
    }

    #[test_case(false; "live_target")]
    #[test_case(true; "closed_target")]
    fn a_command_of_a_plugin_reports_to_the_last_active_client(close: bool) {
        let fixture = fixture();
        let (first, second) = (fixture.commands.attach(), fixture.commands.attach());
        first.activate();
        let admission = PinnedCommandTarget::pin(trusted(&fixture.root)).unwrap();
        if close {
            fixture.root.close_subtree().unwrap();
        }
        let result = smol::block_on(fixture.commands.runner()(COMMAND.into(), 0, admission));
        assert!(second.news.is_empty());
        if close {
            assert_eq!(result, Err(CLOSED_TARGET_ERR.to_owned()));
            assert!(first.news.is_empty());
            return;
        }
        assert_eq!(result, Ok(()));
        let (pinned, outcome) = ran(&first);
        assert!(is_prompt(&outcome));
        assert_eq!(pinned.unwrap().target.id(), fixture.root.id());
    }

    #[test]
    fn without_a_client_a_prompt_still_reaches_its_agent() {
        let fixture = fixture();
        let runner = fixture.commands.runner();
        let admission = || PinnedCommandTarget::pin(trusted(&fixture.root)).unwrap();
        assert_eq!(
            smol::block_on(runner(COMMAND.into(), 0, admission())),
            Ok(())
        );
        assert!(fixture.root.actor().unwrap().latest_ticket().is_some());
        let refused = smol::block_on(runner("/help".into(), 0, admission())).unwrap_err();
        assert!(refused.contains(NO_CLIENT_ATTACHED), "{refused}");
    }

    #[test]
    fn a_client_that_leaves_fails_what_a_command_asked_of_it() {
        let fixture = fixture();
        let (asked, other) = (fixture.commands.attach(), fixture.commands.attach());
        asked.run(None, "/help".into(), run());
        let news = asked.news.recv_timeout(HANG_GUARD).expect(NO_NEWS);
        let SeatNews::Ask(FrontendRequest::ToggleHelp, reply) = news else {
            panic!("{NO_NEWS}");
        };
        assert!(other.news.is_empty(), "it is for the client that ran it");
        drop(reply);
        let (_, outcome) = ran(&asked);
        let CommandOutcome::Failed(error) = outcome else {
            panic!("the command had no client");
        };
        assert!(error.to_string().contains(NO_CLIENT_ATTACHED));
    }

    const BACKGROUND: &str = "/ask";
    const QUESTION: &str = "why?";

    /// A background command that replies what the test sends.
    struct Asks(flume::Receiver<Result<Option<Arc<str>>, CommandError>>);

    impl CommandBehavior for Asks {
        fn execute(
            &self,
            invocation: CommandInvocation,
        ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
            let replies = self.0.clone();
            let command = BackgroundCommand {
                name: invocation.canonical_name,
                arguments: invocation.arguments,
                reply: Box::pin(async move { replies.recv_async().await.unwrap() }),
            };
            Box::pin(async { Ok(CommandOutcome::Background(command)) })
        }
    }

    struct Background {
        fixture: Fixture,
        replies: flume::Sender<Result<Option<Arc<str>>, CommandError>>,
        _producer: Producer,
    }

    fn background() -> Background {
        let fixture = fixture();
        let (replies, replied) = flume::unbounded();
        let producer = fixture
            .commands
            .0
            .registry
            .create_producer(ProducerPrecedence::Plugin);
        producer
            .replace(vec![Registration {
                spec: CommandSpec {
                    name: BACKGROUND.into(),
                    aliases: Arc::from([]),
                    arguments: CommandArguments::raw(false),
                    docs: CommandDocs {
                        summary: BACKGROUND.into(),
                        argument_hint: None,
                    },
                    required_capabilities: TargetCapabilities::NONE,
                },
                behavior: Arc::new(Asks(replied)),
                argument_completions: Vec::new(),
            }])
            .unwrap();
        Background {
            fixture,
            replies,
            _producer: producer,
        }
    }

    fn told(seat: &Seat) -> CommandNews {
        match seat.news.recv_timeout(HANG_GUARD).expect(NO_NEWS) {
            SeatNews::Told(news) => news,
            SeatNews::Ran { .. } | SeatNews::Ask(..) => panic!("{NO_NEWS}"),
        }
    }

    fn replied(command: &str) -> CommandNews {
        CommandNews::Replied {
            command: command.into(),
            text: CONTENT.into(),
        }
    }

    #[test_case(Ok(Some(CONTENT.into())), replied(&format!("{BACKGROUND} {QUESTION}")); "a_reply")]
    #[test_case(Err(producer_error(CONTENT)), CommandNews::Failed { message: producer_error(CONTENT).to_string() }; "a_failure")]
    fn a_background_command_answers_after_its_run_is_over(
        reply: Result<Option<Arc<str>>, CommandError>,
        expected: CommandNews,
    ) {
        let Background {
            fixture, replies, ..
        } = &background();
        let (asked, other) = (fixture.commands.attach(), fixture.commands.attach());
        let content = CommandContent::from(format!("{BACKGROUND} {QUESTION}").as_str());
        asked.run(Some((fixture.root.clone(), None)), content, run());
        assert!(matches!(ran(&asked).1, CommandOutcome::Completed));
        other.activate();
        replies.send(reply).unwrap();
        assert_eq!(told(&asked), expected);
        assert!(other.news.is_empty(), "it is for the client that ran it");
    }

    #[test]
    fn the_reply_for_a_client_that_left_goes_to_the_active_one() {
        let Background {
            fixture, replies, ..
        } = &background();
        let (asked, other) = (fixture.commands.attach(), fixture.commands.attach());
        asked.run(None, BACKGROUND.into(), run());
        ran(&asked);
        drop(asked);
        replies.send(Ok(Some(CONTENT.into()))).unwrap();
        assert_eq!(told(&other), replied(BACKGROUND));
    }

    #[test]
    fn a_plugin_runs_a_background_command_only_for_a_client() {
        let Background {
            fixture, replies, ..
        } = &background();
        let run = || {
            let admission = PinnedCommandTarget::pin(trusted(&fixture.root)).unwrap();
            smol::block_on(fixture.commands.runner()(BACKGROUND.into(), 0, admission))
        };
        assert_eq!(run(), Err(format!("{BACKGROUND} {NEEDS_FRONTEND}")));
        let seat = fixture.commands.attach();
        assert_eq!(run(), Ok(()));
        ran(&seat);
        replies.send(Ok(Some(CONTENT.into()))).unwrap();
        assert_eq!(told(&seat), replied(BACKGROUND));
    }

    #[test_case("/test-srv:hello", McpServerStatus::Connecting, "/test-srv:hello is not available: the MCP server 'test-srv' is still connecting"; "still_connecting")]
    #[test_case("/test-srv:hello", McpServerStatus::Failed("no such file".into()), "/test-srv:hello is not available: the MCP server 'test-srv' did not start: no such file"; "failed")]
    #[test_case("/other:hello", McpServerStatus::Connecting, "unknown command /other:hello"; "not_an_mcp_server")]
    fn a_prompt_that_is_not_there_yet_says_why(typed: &str, status: McpServerStatus, told: &str) {
        let mcp = McpSnapshot {
            infos: vec![McpServerInfo {
                name: "test-srv".into(),
                transport_kind: "stdio",
                tool_count: 2,
                prompt_count: 0,
                status,
                config_path: PathBuf::new(),
                inherited: false,
                url: None,
                oauth: None,
            }],
            prompts: Vec::new(),
            pids: Vec::new(),
            generation: 0,
        };
        assert_eq!(
            explain(&CommandError::UnknownCommand(typed.into()), &mcp),
            told
        );
    }

    #[test]
    fn a_closed_agent_has_no_authority() {
        let fixture = fixture();
        let host = SessionHost::default();
        host.0.set(Arc::downgrade(&fixture.commands.0)).unwrap();
        assert!(host.admission_context().is_some());
        fixture.root.close_subtree().unwrap();
        assert!(host.admission_context().is_none());
    }

    #[test_case(false; "live")]
    #[test_case(true; "closed_meanwhile")]
    fn an_outcome_keeps_the_agent_that_the_command_ran_on(close: bool) {
        let fixture = fixture();
        let other = agent();
        fixture.orchestration.register_root(trusted(&other), None);
        let seat = fixture.commands.attach();
        seat.run(Some((fixture.root.clone(), None)), COMMAND.into(), run());
        if close {
            fixture.root.close_subtree().unwrap();
        }
        let (pinned, outcome) = ran(&seat);
        let pinned = pinned.unwrap();
        assert!(is_prompt(&outcome));
        assert_eq!(pinned.target.id(), fixture.root.id());
        assert_eq!(start(&pinned, outcome, None).is_err(), close);
        assert!(other.actor().unwrap().latest_ticket().is_none());
    }
}
