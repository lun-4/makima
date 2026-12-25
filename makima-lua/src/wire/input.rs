//! The worker's end of a session's input: it prompts, cancels and queues, and
//! tells the client how each agent stands towards new input.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use futures_lite::future::{or, pending};
use makima_agent::actor::{ConfigCommit, PendingQueueEntry};
use makima_agent::agent::isolated_turn::IsolatedTurnEvent;
use makima_agent::input_watch::{InputMarks, InputWatch};
use makima_agent::permissions::PermissionManager;
use makima_agent::plan_state;
use makima_agent::rewind::{RewindError, RewindGuard, RewindOutcome, RewindTargetId};
use makima_agent::session::AnswerRouter;
use makima_agent::tools::ToolRegistry;
use makima_agent::{
    Admission, AgentConfig, AgentId, AgentInput, AgentRef, CancelToken, CancelTrigger,
    SessionMailbox, SubmissionId, SubmissionPresentation, SubmitOptions, TurnAdmissionOptions,
    TurnOrigin, TurnProvenance,
};
use makima_commands::{CommandError, CommandOutcome as Outcome};
use makima_domain::{LockExt, ModelId};
use makima_protocol::acp::{
    CancelMeta, CancelParams, ContentBlock, PROMPT_REFUSED_CODE, PromptMeta, PromptParams,
    SESSION_CANCEL, SESSION_PROMPT,
};
use makima_protocol::aside::{AsideCancel, AsideNews, AsideNewsParams, AsideParams};
use makima_protocol::command::{
    CommandNews, CommandNewsParams, CommandOutcome, CommandRunParams, CompleteParams,
};
use makima_protocol::config::{ConfigState, ConfigureParams};
use makima_protocol::input::{
    self, AdmissionOutcome, Admitted, AgentLifecycle, BackgroundParams, BackgroundResult,
    CancelOutcome, Cancelled, CompactParams, DraftParams, Incarnation, InputState, ShellCancel,
    ShellNews, ShellNewsParams, ShellParams, TitleParams, TurnStatus, WakeParams,
};
use makima_protocol::login::{LoginAnswer, LoginNews, LoginNewsParams, LoginParams};
use makima_protocol::method::{
    ASIDE, ASIDE_CANCEL, ASIDE_NEWS, COMMANDS_COMPLETE, COMMANDS_COMPLETE_EVENT,
    COMMANDS_COMPLETE_UPDATE, COMMANDS_NEWS, COMMANDS_RUN, LOGIN, LOGIN_ANSWER, LOGIN_CANCEL,
    LOGIN_NEWS, MODELS_ASSIGN, MODELS_CAPABILITIES, MODELS_LIST, PLAN_APPROVE, PLAN_APPROVE_CANCEL,
    PLAN_READ, QUEUE_LIST, QUEUE_REMOVE, REWIND, REWIND_CANCEL, REWIND_COMMIT, RequestMethod,
    SESSION_ADMITTED, SESSION_BACKGROUND, SESSION_CANCELLED, SESSION_COMPACT, SESSION_CONFIG,
    SESSION_CONFIGURE, SESSION_DRAFT, SESSION_FLUSH, SESSION_HOLD, SESSION_INPUT,
    SESSION_INTERRUPTED, SESSION_PLAN, SESSION_SAVE, SESSION_STATE, SESSION_STOP, SESSION_TITLE,
    SESSION_WAKE, SHELL_CANCEL, SHELL_NEWS, SHELL_RUN, TOOL_HEADERS, notice, read,
};
use makima_protocol::model::{AssignTierParams, CapabilitiesParams, TierAssignment};
use makima_protocol::plan::{ApproveCancel, ApproveParams, PlanChange, PlanParams, PlanReadParams};
use makima_protocol::queue::{QueueEntryId, QueueList, QueueListParams, QueueRemoveParams};
use makima_protocol::rewind::{
    RewindCancel, RewindCommit, RewindOffer, RewindParams, RewindResult, RewindTarget,
};
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, Notification, Request, RequestId, RpcError,
};
use makima_protocol::session::{HoldParams, Interrupted, SessionState};
use makima_protocol::tool::{ToolHeaders, ToolHeadersParams};

use super::config::ShownConfig;
use super::convert::input::{
    agent_incarnation, agent_input, prompt_result, submit_when, turn_origin, wire_content,
    wire_incarnation, wire_input, wire_lifecycle, wire_removed,
};
use super::convert::model::{model_tier, wire_capabilities, wire_models};
use super::{encode_error, encode_result, unknown_method};
use crate::command_completions::{CommandCompletions, Offer};
use crate::orchestration::{AgentOrchestration, CatalogMark, ModelCatalog, PinnedCommandTarget};
use crate::plan_approval::{Approval, HeldTurn, PlanEdits, plan_of};
use crate::session_commands::{
    Run, Seat, SeatNews, SessionCommands, Started, command_content, images, start,
};
use crate::session_control::SessionControl;
use crate::session_login::{LoginSetup, OpenLogin};
use crate::tool_calls::{SessionEnding, SessionServices, tool_headers};

pub(super) const NOT_CONFIGURABLE: &str = "this session cannot be configured";
const NO_COMMANDS: &str = "this session runs no commands";
const NO_MODELS: &str = "this session has no models";
pub(super) const REWIND_OVER: &str = "this rewind is not open any more";

/// The sessions whose tools a client keeps from going on. Every client that
/// follows a session has a [`SessionInput`] of its own, and one hold counts
/// for all.
#[derive(Clone, Default)]
struct Holds(Arc<Mutex<Vec<String>>>);

/// Dropping it lets the tools go on, unless another client holds them.
struct Hold {
    holds: Holds,
    session_id: String,
}

impl Holds {
    fn hold(&self, session_id: &str) -> Hold {
        self.0.lock_unpoisoned().push(session_id.to_owned());
        Hold {
            holds: self.clone(),
            session_id: session_id.to_owned(),
        }
    }

    fn any(&self, session_id: &str) -> bool {
        self.0
            .lock_unpoisoned()
            .iter()
            .any(|held| held == session_id)
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut held = self.holds.0.lock_unpoisoned();
        if let Some(index) = held.iter().position(|held| *held == self.session_id) {
            held.swap_remove(index);
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct Shared {
    pub(super) edits: PlanEdits,
    holds: Holds,
}

pub(super) struct SessionInput {
    session_id: String,
    root: AgentRef,
    watch: InputWatch,
    /// What the client knows.
    sent: HashMap<AgentId, InputState>,
    configs: HashMap<AgentId, ConfigCommit>,
    mailbox: Option<SessionMailbox>,
    wakes: Option<flume::Receiver<()>>,
    permissions: Option<Arc<PermissionManager>>,
    asks: AnswerRouter,
    /// What the client knows of the session as a whole.
    state: Option<SessionState>,
    holds: Holds,
    /// The client has a reason of its own to keep tools from going on.
    held: Option<Hold>,
    config: AgentConfig,
    control: Option<SessionControl>,
    /// Answers that come once something else ended.
    answers: FuturesUnordered<BoxFuture<'static, Result<Answer, CodecError>>>,
    /// The commands that run. Dropping one stops it.
    shells: HashMap<String, CancelTrigger>,
    /// The questions that still stream. Dropping one stops it.
    asides: HashMap<u64, CancelTrigger>,
    news: (flume::Sender<SideNews>, flume::Receiver<SideNews>),
    /// Keeps its agent idle until the client chose.
    rewind: Option<(u64, RewindGuard)>,
    last_rewind: u64,
    /// The approval that may still be cancelled. Dropping it does so.
    approval: Option<(u64, CancelTrigger)>,
    edits: PlanEdits,
    commands: Option<Seat>,
    completions: Option<CommandCompletions>,
    /// Dropping one cancels it.
    logins: HashMap<u64, OpenLogin>,
    models: Option<ModelCatalog>,
    tools: Option<Arc<ToolRegistry>>,
    ended: Option<SessionEnding>,
    shown_models: Option<ShownModels>,
}

struct ShownModels {
    mark: CatalogMark,
    registrations: u64,
    limits: Vec<(AgentId, Vec<ModelId>)>,
}

/// A response, and the turn that starts once the client has it.
pub(super) struct Answer {
    pub(super) line: String,
    pub(super) turn: Option<HeldTurn>,
}

impl From<String> for Answer {
    fn from(line: String) -> Self {
        Self { line, turn: None }
    }
}

/// What comes from work that runs next to the agents.
pub(super) enum SideNews {
    Shell(ShellNewsParams),
    Aside(AsideNewsParams),
    Completion(Offer),
    Login(LoginNewsParams),
}

pub(super) enum InputWoken {
    Marked(InputMarks),
    Mailbox,
    State,
    Answered(Result<Answer, CodecError>),
    News(SideNews),
    Command(SeatNews),
}

impl SessionInput {
    pub(super) fn new(
        session_id: String,
        root: AgentRef,
        services: SessionServices,
        shared: Shared,
    ) -> Self {
        let Shared { edits, holds } = shared;
        let SessionServices {
            mailbox,
            config,
            answers,
            permissions,
            control,
            commands,
            models,
            tools,
            ended,
        } = services;
        let commands = commands.as_ref().map(SessionCommands::attach);
        Self {
            session_id,
            watch: root.manager().watch_inputs(),
            root,
            sent: HashMap::new(),
            configs: HashMap::new(),
            wakes: mailbox.as_ref().map(SessionMailbox::watch),
            mailbox,
            permissions,
            asks: answers,
            state: None,
            holds,
            held: None,
            config,
            control,
            answers: FuturesUnordered::new(),
            shells: HashMap::new(),
            asides: HashMap::new(),
            news: flume::unbounded(),
            rewind: None,
            last_rewind: 0,
            approval: None,
            edits,
            completions: commands.as_ref().map(Seat::completions),
            commands,
            logins: HashMap::new(),
            models,
            tools,
            ended,
            shown_models: None,
        }
    }

    pub(super) fn hold(&mut self, held: bool) {
        self.held = held.then(|| self.holds.hold(&self.session_id));
    }

    /// Cancel-safe.
    pub(super) async fn woken(&mut self) -> InputWoken {
        let Self {
            root,
            watch,
            wakes,
            permissions,
            state,
            answers,
            news: (_, news),
            commands,
            models,
            shown_models,
            ended,
            ..
        } = self;
        let (yolo, save_error) = state.as_ref().map_or((false, None), |state| {
            (state.yolo, state.save_error.as_deref())
        });
        let told_end = state.as_ref().is_some_and(|state| state.ended.is_some());
        let journal = root.manager().journal();
        let state_changed = or(
            async {
                match permissions {
                    Some(permissions) => permissions.yolo_changed(yolo).await,
                    None => pending().await,
                }
            },
            or(
                or(journal.persistence_error_changed(save_error), async {
                    match ended {
                        Some(ended) if !told_end => ended.happened().await,
                        Some(_) | None => pending().await,
                    }
                }),
                async {
                    match models.as_ref().zip(shown_models.as_ref()) {
                        Some((models, shown)) => models.changed_since(&shown.mark).await,
                        None => pending().await,
                    }
                },
            ),
        );
        or(
            or(async { InputWoken::Marked(watch.next().await) }, async {
                state_changed.await;
                InputWoken::State
            }),
            or(
                async {
                    match wakes {
                        Some(wakes) if wakes.recv_async().await.is_ok() => InputWoken::Mailbox,
                        Some(_) | None => pending().await,
                    }
                },
                or(
                    async {
                        match answers.next().await {
                            Some(answer) => InputWoken::Answered(answer),
                            None => pending().await,
                        }
                    },
                    or(
                        async {
                            match news.recv_async().await {
                                Ok(news) => InputWoken::News(news),
                                Err(_) => pending().await,
                            }
                        },
                        async {
                            match commands {
                                Some(seat) => match seat.news.recv_async().await {
                                    Ok(news) => InputWoken::Command(news),
                                    Err(_) => pending().await,
                                },
                                None => pending().await,
                            }
                        },
                    ),
                ),
            ),
        )
        .await
    }

    /// An answer that is ready without waiting.
    pub(super) fn try_answer(&mut self) -> Option<Result<Answer, CodecError>> {
        self.answers.next().now_or_never().flatten()
    }

    fn answer_later(
        &self,
        answer: impl Future<Output = Result<String, CodecError>> + Send + 'static,
    ) {
        self.answers
            .push(Box::pin(async move { answer.await.map(Answer::from) }));
    }

    pub(super) fn try_command(&self) -> Option<SeatNews> {
        self.commands.as_ref()?.news.try_recv().ok()
    }

    /// Carries out what a command came to, and tells the client.
    pub(super) fn push_command(
        &mut self,
        news: SeatNews,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let (run, pinned, outcome) = match news {
            SeatNews::Ran {
                run,
                pinned,
                outcome,
            } => (run, pinned, outcome),
            SeatNews::Told(news) => {
                self.push_changes(ready)?;
                return self.tell_command(news, ready);
            }
            SeatNews::Ask(..) => return Ok(()),
        };
        let shown = run.as_ref().and_then(|run| run.shown);
        let came_to = match (outcome, &self.commands) {
            (Outcome::Failed(error), Some(seat)) => Err(seat.explain(&error)),
            (outcome, _) => carry_out(pinned.as_deref(), outcome, shown),
        };
        match (run, came_to) {
            (Some(run), came_to) => self.answer::<COMMANDS_RUN>(run.request, came_to, ready),
            (None, came_to) => {
                self.push_changes(ready)?;
                let news = match came_to {
                    Ok(outcome) => CommandNews::Ran { outcome },
                    Err(message) => CommandNews::Failed { message },
                };
                self.tell_command(news, ready)
            }
        }
    }

    fn tell_command(
        &self,
        news: CommandNews,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let session_id = self.session_id.clone();
        ready.push_back(notice::<COMMANDS_NEWS>(&CommandNewsParams {
            session_id,
            news,
        })?);
        Ok(())
    }

    fn run_command(&self, id: RequestId, params: CommandRunParams) -> Result<(), String> {
        let CommandRunParams {
            session_id: _,
            agent,
            incarnation,
            input,
            shown,
        } = params;
        let seat = self.commands.as_ref().ok_or(NO_COMMANDS)?;
        let content = command_content(agent_input(input, None)?);
        let agent = agent.map(|agent| {
            let incarnation = incarnation.map(|incarnation| agent_incarnation(agent, incarnation));
            (self.root.manager().reference(agent), incarnation)
        });
        let run = Run { request: id, shown };
        seat.run(agent, content, run);
        Ok(())
    }

    fn log_in(&mut self, params: LoginParams) {
        let LoginParams { session_id, login } = params;
        let sender = self.news.0.clone();
        let tell = move |news| {
            let _ = sender.send(SideNews::Login(LoginNewsParams {
                session_id: session_id.clone(),
                login,
                news,
            }));
        };
        match &self.control {
            Some(control) => {
                let open = LoginSetup::from(control).begin(tell);
                self.logins.insert(login, open);
            }
            None => tell(LoginNews::Failed {
                message: NOT_CONFIGURABLE.into(),
            }),
        }
    }

    fn complete(
        &mut self,
        params: CompleteParams,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let Some((seat, completions)) = self.commands.as_ref().zip(self.completions.as_mut())
        else {
            return Ok(());
        };
        let agent = params
            .agent
            .map(|agent| self.root.manager().reference(agent));
        let news = self.news.0.clone();
        let answered = completions.ask(params, seat.scene(agent), move |offer| {
            let _ = news.send(SideNews::Completion(offer));
        });
        if let Some(update) = answered {
            ready.push_back(notice::<COMMANDS_COMPLETE_UPDATE>(&update)?);
        }
        Ok(())
    }

    pub(super) fn try_news(&self) -> Option<SideNews> {
        self.news.1.try_recv().ok()
    }

    pub(super) fn push_news(
        &mut self,
        news: SideNews,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        ready.push_back(match news {
            SideNews::Shell(news) => {
                if matches!(news.news, ShellNews::Done { .. }) {
                    self.shells.remove(&news.id);
                }
                notice::<SHELL_NEWS>(&news)?
            }
            SideNews::Aside(news) => {
                if news.news.is_over() {
                    self.asides.remove(&news.aside);
                }
                notice::<ASIDE_NEWS>(&news)?
            }
            SideNews::Login(news) => {
                if news.news.is_over() {
                    self.logins.remove(&news.login);
                }
                notice::<LOGIN_NEWS>(&news)?
            }
            SideNews::Completion(offer) => {
                let update = self
                    .completions
                    .as_mut()
                    .and_then(|open| open.update(offer));
                match update {
                    Some(update) => notice::<COMMANDS_COMPLETE_UPDATE>(&update)?,
                    None => return Ok(()),
                }
            }
        });
        Ok(())
    }

    /// Tells the client what it does not know yet.
    pub(super) fn push_changes(&mut self, ready: &mut VecDeque<String>) -> Result<(), CodecError> {
        self.start_mailbox_run();
        self.push_state(ready)?;
        self.push_models(ready)?;
        match self.watch.take() {
            Some(marks) => self.push_marked(marks, ready),
            None => Ok(()),
        }
    }

    fn push_state(&mut self, ready: &mut VecDeque<String>) -> Result<(), CodecError> {
        let permissions = self.permissions.as_ref();
        let yolo = permissions.is_some_and(|permissions| permissions.is_yolo());
        let save_error = self.root.manager().journal().persistence_error();
        let ended = self.ended.as_ref().and_then(SessionEnding::get);
        if self.state.as_ref().is_some_and(|known| {
            known.yolo == yolo && known.save_error == save_error && known.ended == ended
        }) {
            return Ok(());
        }
        let state = self.state.insert(SessionState {
            session_id: self.session_id.clone(),
            yolo,
            save_error,
            ended,
        });
        ready.push_back(notice::<SESSION_STATE>(state)?);
        Ok(())
    }

    fn push_models(&mut self, ready: &mut VecDeque<String>) -> Result<(), CodecError> {
        let Some(models) = &self.models else {
            return Ok(());
        };
        let agents = self.commands.as_ref().map(Seat::orchestration);
        let registrations = agents.map_or(0, AgentOrchestration::registrations);
        let known = self
            .shown_models
            .as_mut()
            .filter(|shown| models.is_at(&shown.mark));
        if known
            .as_ref()
            .is_some_and(|shown| shown.registrations == registrations)
        {
            return Ok(());
        }
        // Marked first: what changes while it is described goes out again.
        let mark = models.mark();
        let policies = agents.map_or_else(Vec::new, |agents| agents.policies(&self.root));
        let limits = models.limits(policies);
        if let Some(shown) = known
            && shown.limits == limits
        {
            shown.registrations = registrations;
            return Ok(());
        }
        let list = wire_models(self.session_id.clone(), models.describe(limits.clone()));
        self.shown_models = Some(ShownModels {
            mark,
            registrations,
            limits,
        });
        ready.push_back(notice::<MODELS_LIST>(&list)?);
        Ok(())
    }

    /// Whether the root, as the client knows it, has nothing to do and would
    /// take input at once.
    pub(super) fn root_is_free(&self) -> bool {
        self.sent.get(&self.root.id()).is_none_or(|root| {
            root.status == TurnStatus::Idle && root.queue.is_empty() && !root.held
        })
    }

    /// Tells the controllers of conditional tools what happened to the root.
    pub(super) fn notify_tools(&self) {
        let (manager, root) = (self.root.manager(), self.root.id());
        // The plugin session is retired once the session closes or loses its
        // lease.
        let idle = !self.holds.any(&self.session_id)
            && self.root_is_free()
            && !self.asks.has_pending()
            && manager.plugin_session().is_some();
        for (entry, trigger) in manager.tool_lifecycle_notifications(root, idle) {
            let agent = self.root.clone();
            smol::spawn(async move {
                let manager = agent.manager();
                if let Err(error) = entry.tool.reconcile(agent, trigger).await {
                    tracing::warn!(tool = entry.name(), %error, "conditional tool callback failed");
                    manager.fail_tool_lifecycle(root, &entry);
                }
            })
            .detach();
        }
    }

    pub(super) fn push_marked(
        &mut self,
        marks: InputMarks,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let InputMarks { mut agents, graph } = marks;
        let manager = self.root.manager();
        if graph {
            let lifecycles = manager.lifecycles();
            agents.extend(
                self.sent
                    .keys()
                    .filter(|agent| !lifecycles.contains_key(agent)),
            );
            agents.extend(lifecycles.into_iter().filter_map(|(agent, lifecycle)| {
                let known = self.sent.get(&agent).map(|state| state.lifecycle);
                (known != Some(wire_lifecycle(lifecycle))).then_some(agent)
            }));
        }
        for agent in agents {
            self.push_config(agent, ready)?;
            let state = wire_input(&self.session_id, agent, manager.input_state(agent));
            if self.sent.get(&agent) == Some(&state) {
                continue;
            }
            let line = notice::<SESSION_INPUT>(&state)?;
            if state.lifecycle != AgentLifecycle::Removed {
                self.sent.insert(agent, state);
            } else if self.sent.remove(&agent).is_none() {
                continue;
            }
            ready.push_back(line);
        }
        Ok(())
    }

    fn push_config(
        &mut self,
        agent: AgentId,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let actor = self.root.manager().actor(agent).ok();
        let commit = actor.and_then(|actor| actor.config_snapshot());
        let known = self.configs.get(&agent);
        let config = match (commit, known) {
            (Some(commit), Some(known)) if Arc::ptr_eq(&commit.config, &known.config) => {
                return Ok(());
            }
            (None, None) => return Ok(()),
            (Some(commit), _) => {
                let config = ShownConfig::new(commit.generation, &commit.config);
                self.configs.insert(agent, commit);
                Some(config.into())
            }
            (None, Some(_)) => {
                self.configs.remove(&agent);
                None
            }
        };
        ready.push_back(notice::<SESSION_CONFIG>(&ConfigState {
            session_id: self.session_id.clone(),
            agent,
            config,
        })?);
        Ok(())
    }

    /// Runs the root for a `makima.session.notify` that asked for it, once
    /// nothing else has a claim on it. Claiming and submitting is one step for
    /// a tool's wake, which this thread admits too.
    fn start_mailbox_run(&self) {
        let Some(mailbox) = self.mailbox.as_ref().filter(|mailbox| mailbox.wakes()) else {
            return;
        };
        // Retired once the session closes or loses its lease.
        if self.root.manager().plugin_session().is_none()
            || !self.root.actor().is_ok_and(|actor| actor.is_free())
        {
            return;
        }
        let input = AgentInput {
            message: String::new(),
            images: Vec::new(),
            preamble: mailbox.claim_wake(),
            prompt: None,
            resend: None,
        };
        // A prompt that came in between takes the messages along.
        let options = TurnAdmissionOptions {
            provenance: TurnProvenance {
                origin: TurnOrigin::Internal,
                ..Default::default()
            },
            presentation: SubmissionPresentation {
                already_displayed: true,
                ..Default::default()
            },
            ..Default::default()
        };
        if let Err(error) = self.root.admit(
            input,
            SubmitOptions {
                admission: options,
                ..Default::default()
            },
        ) {
            tracing::warn!(%error, session = %self.session_id, "mailbox wake failed");
        }
    }

    /// Performs {request} and answers it, after the state it led to.
    pub(super) fn request(
        &mut self,
        request: Request,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let id = request.id.clone();
        if let Err(error) = self.perform(request, ready) {
            let error = RpcError::new(INVALID_PARAMS, error.to_string());
            ready.push_back(encode_error(id, error)?);
        }
        Ok(())
    }

    fn perform(
        &mut self,
        request: Request,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let Request {
            id, method, params, ..
        } = request;
        match method.as_str() {
            SESSION_PROMPT => self.prompt(id, read::<SESSION_PROMPT>(params)?, ready),
            SESSION_COMPACT => {
                let compacted = self.compact(read::<SESSION_COMPACT>(params)?);
                self.answer::<SESSION_COMPACT>(id, compacted, ready)
            }
            SESSION_BACKGROUND => {
                let BackgroundParams {
                    session_id: _,
                    agent,
                } = read::<SESSION_BACKGROUND>(params)?;
                let moved = self
                    .root
                    .manager()
                    .move_latest_call(agent)
                    .map(|id| BackgroundResult { id })
                    .map_err(|error| error.to_string());
                self.answer::<SESSION_BACKGROUND>(id, moved, ready)
            }
            SESSION_WAKE => {
                let WakeParams {
                    session_id: _,
                    agent,
                } = read::<SESSION_WAKE>(params)?;
                let agent = self.root.manager().reference(agent);
                self.answer_later(async move {
                    encode_outcome::<SESSION_WAKE>(
                        id,
                        agent.wake().await.map_err(|error| error.to_string()),
                    )
                });
                Ok(())
            }
            QUEUE_LIST => {
                let QueueListParams {
                    session_id: _,
                    agent,
                } = read::<QUEUE_LIST>(params)?;
                let state = self.root.manager().input_state(agent);
                let entries = wire_input(&self.session_id, agent, state).queue;
                self.answer::<QUEUE_LIST>(id, Ok(QueueList { entries }), ready)
            }
            QUEUE_REMOVE => {
                let QueueRemoveParams {
                    session_id: _,
                    agent,
                    id: entry,
                } = read::<QUEUE_REMOVE>(params)?;
                let removed = self.remove_queued(agent, entry);
                let removed = removed.map(wire_removed).unwrap_or_default();
                self.answer::<QUEUE_REMOVE>(id, Ok(removed), ready)
            }
            REWIND => {
                let RewindParams {
                    session_id: _,
                    agent,
                } = read::<REWIND>(params)?;
                let offer = self.offer_rewind(agent);
                self.answer::<REWIND>(id, offer, ready)
            }
            REWIND_COMMIT => {
                let commit = read::<REWIND_COMMIT>(params)?;
                match self.commit_rewind(id.clone(), commit) {
                    Ok(()) => Ok(()),
                    Err(error) => self.answer::<REWIND_COMMIT>(id, Err(error), ready),
                }
            }
            SESSION_CONFIGURE => {
                match self.configure(id.clone(), read::<SESSION_CONFIGURE>(params)?) {
                    Ok(()) => Ok(()),
                    Err(error) => self.answer::<SESSION_CONFIGURE>(id, Err(error), ready),
                }
            }
            SESSION_PLAN => {
                let changed = self.change_plan(read::<SESSION_PLAN>(params)?);
                self.answer::<SESSION_PLAN>(id, changed, ready)
            }
            PLAN_READ => {
                let PlanReadParams {
                    session_id: _,
                    agent,
                } = read::<PLAN_READ>(params)?;
                match plan_of(&self.root.manager().reference(agent)) {
                    Ok(reading) => {
                        self.answer_later(
                            async move { encode_outcome::<PLAN_READ>(id, reading.await) },
                        );
                        Ok(())
                    }
                    Err(error) => self.answer::<PLAN_READ>(id, Err(error), ready),
                }
            }
            PLAN_APPROVE => {
                // Later also when refused: the answer is an event for the
                // client, so it goes after those before it.
                if let Err(error) = self.approve_plan(id.clone(), read::<PLAN_APPROVE>(params)?) {
                    self.answer_later(
                        async move { encode_outcome::<PLAN_APPROVE>(id, Err(error)) },
                    );
                }
                Ok(())
            }
            COMMANDS_RUN => match self.run_command(id.clone(), read::<COMMANDS_RUN>(params)?) {
                Ok(()) => Ok(()),
                Err(error) => self.answer::<COMMANDS_RUN>(id, Err(error), ready),
            },
            MODELS_CAPABILITIES => {
                let CapabilitiesParams {
                    session_id: _,
                    model,
                } = read::<MODELS_CAPABILITIES>(params)?;
                let Some(models) = &self.models else {
                    return self.answer::<MODELS_CAPABILITIES>(id, Err(NO_MODELS.into()), ready);
                };
                let cache = models.capabilities();
                self.answer_later(async move {
                    encode_outcome::<MODELS_CAPABILITIES>(
                        id,
                        Ok(wire_capabilities(cache.resolve(&model).await)),
                    )
                });
                Ok(())
            }
            SESSION_FLUSH => {
                let journal = self.root.manager().journal();
                self.answer_later(async move {
                    encode_outcome::<SESSION_FLUSH>(id, journal.settle().await)
                });
                Ok(())
            }
            SESSION_INTERRUPTED => {
                let interrupted = self.interrupted();
                self.answer::<SESSION_INTERRUPTED>(id, Ok(interrupted), ready)
            }
            TOOL_HEADERS => {
                let ToolHeadersParams { session_id: _, ids } = read::<TOOL_HEADERS>(params)?;
                let journal = self.root.manager().journal().projection();
                let tools = self.tools.clone();
                self.answer_later(async move {
                    let headers = smol::unblock(move || {
                        let ids = ids.map(HashSet::from_iter);
                        tool_headers(tools.as_deref(), &journal, ids)
                    });
                    encode_outcome::<TOOL_HEADERS>(
                        id,
                        Ok(ToolHeaders {
                            headers: headers.await,
                        }),
                    )
                });
                Ok(())
            }
            ASIDE => {
                let asked = self.ask_aside(read::<ASIDE>(params)?);
                self.answer::<ASIDE>(id, asked, ready)
            }
            _ => {
                ready.push_back(encode_error(id, unknown_method(&method))?);
                Ok(())
            }
        }
    }

    fn answer<M: RequestMethod>(
        &mut self,
        id: RequestId,
        result: Result<M::Result, String>,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        self.push_changes(ready)?;
        ready.push_back(encode_outcome::<M>(id, result)?);
        Ok(())
    }

    pub(super) fn notify(
        &mut self,
        notification: Notification,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let Notification { method, params, .. } = notification;
        match method.as_str() {
            SESSION_CANCEL => {
                let CancelParams {
                    session_id: _,
                    meta: CancelMeta { agent, displayed },
                } = read::<SESSION_CANCEL>(params)?;
                let agent = agent.unwrap_or_else(|| self.root.id());
                let outcome = match self.root.manager().local_cancel(agent, displayed) {
                    Ok((_, fence)) => CancelOutcome::Fence(fence),
                    Err(error) => CancelOutcome::Refused(error.to_string()),
                };
                self.push_changes(ready)?;
                ready.push_back(notice::<SESSION_CANCELLED>(&Cancelled {
                    session_id: self.session_id.clone(),
                    agent,
                    outcome,
                })?);
            }
            LOGIN => self.log_in(read::<LOGIN>(params)?),
            LOGIN_ANSWER => {
                let LoginAnswer {
                    session_id: _,
                    login,
                    question,
                    answer,
                } = read::<LOGIN_ANSWER>(params)?;
                if let Some(open) = self.logins.get(&login) {
                    open.answer(question, answer);
                }
            }
            LOGIN_CANCEL => {
                let LoginParams {
                    session_id: _,
                    login,
                } = read::<LOGIN_CANCEL>(params)?;
                self.logins.remove(&login);
            }
            MODELS_ASSIGN => {
                let AssignTierParams {
                    session_id: _,
                    assignment: TierAssignment { tier, model },
                    assigned,
                } = read::<MODELS_ASSIGN>(params)?;
                if let Some(models) = &self.models {
                    models.assign_tier(model, model_tier(tier), assigned);
                }
                self.push_changes(ready)?;
            }
            COMMANDS_COMPLETE => self.complete(read::<COMMANDS_COMPLETE>(params)?, ready)?,
            COMMANDS_COMPLETE_EVENT => {
                let event = read::<COMMANDS_COMPLETE_EVENT>(params)?;
                if let Some(completions) = &mut self.completions {
                    completions.tell(event);
                }
            }
            SHELL_RUN => self.run_shell(read::<SHELL_RUN>(params)?),
            SHELL_CANCEL => {
                let ShellCancel { session_id: _, id } = read::<SHELL_CANCEL>(params)?;
                self.shells.remove(&id);
            }
            REWIND_CANCEL => {
                let RewindCancel {
                    session_id: _,
                    rewind,
                } = read::<REWIND_CANCEL>(params)?;
                self.rewind.take_if(|(open, _)| *open == rewind);
            }
            PLAN_APPROVE_CANCEL => {
                let ApproveCancel {
                    session_id: _,
                    approval,
                } = read::<PLAN_APPROVE_CANCEL>(params)?;
                self.approval.take_if(|(open, _)| *open == approval);
            }
            ASIDE_CANCEL => {
                let AsideCancel {
                    session_id: _,
                    aside,
                } = read::<ASIDE_CANCEL>(params)?;
                self.asides.remove(&aside);
            }
            SESSION_HOLD => {
                let HoldParams {
                    session_id: _,
                    held,
                } = read::<SESSION_HOLD>(params)?;
                self.hold(held);
            }
            SESSION_DRAFT => {
                let DraftParams {
                    session_id: _,
                    id,
                    agent,
                    draft,
                    images,
                } = read::<SESSION_DRAFT>(params)?;
                let journal = self.root.manager().journal();
                journal.set_draft(id, agent, draft, images);
            }
            SESSION_STOP => {
                read::<SESSION_STOP>(params)?;
                self.root.manager().stop_turns();
            }
            SESSION_SAVE => {
                read::<SESSION_SAVE>(params)?;
                self.root.manager().journal().save_held();
            }
            SESSION_TITLE => {
                let TitleParams {
                    session_id: _,
                    title,
                } = read::<SESSION_TITLE>(params)?;
                self.root.manager().journal().set_title(title);
            }
            _ => tracing::warn!(%method, "unknown session call"),
        }
        Ok(())
    }

    fn prompt(
        &mut self,
        id: RequestId,
        params: PromptParams,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let PromptParams {
            session_id: _,
            prompt,
            meta,
        } = params;
        if let Some(seat) = &self.commands {
            seat.activate();
        }
        let agent = meta.agent.unwrap_or_else(|| self.root.id());
        let admitted = self.admit(agent, prompt, meta);
        self.push_changes(ready)?;
        let (outcome, refused) = match admitted {
            Ok(Admission {
                ticket,
                message,
                presentation,
                starting,
            }) => {
                let id = id.clone();
                self.answer_later(async move {
                    match prompt_result(&ticket, message).await {
                        Ok(result) => encode_result(id, &result),
                        Err(error) => encode_error(id, error),
                    }
                });
                let admission = input::Admission {
                    presentation,
                    starting,
                };
                (AdmissionOutcome::Admitted(admission), None)
            }
            Err(error) => (AdmissionOutcome::Refused(error.clone()), Some(error)),
        };
        ready.push_back(notice::<SESSION_ADMITTED>(&Admitted {
            session_id: self.session_id.clone(),
            request: id.clone(),
            agent,
            outcome,
        })?);
        if let Some(error) = refused {
            ready.push_back(encode_error(id, RpcError::new(PROMPT_REFUSED_CODE, error))?);
        }
        Ok(())
    }

    fn admit(
        &self,
        agent: AgentId,
        prompt: Vec<ContentBlock>,
        meta: PromptMeta,
    ) -> Result<Admission, String> {
        let PromptMeta {
            agent: _,
            incarnation,
            when,
            origin,
            shown,
            draws,
            mcp_prompt,
        } = meta;
        let input = agent_input(prompt, mcp_prompt)?;
        // Only the root has runs.
        let after = shown.filter(|_| agent == self.root.id());
        let admission = TurnAdmissionOptions {
            when: submit_when(when),
            provenance: TurnProvenance {
                origin: turn_origin(origin),
                ..Default::default()
            },
            presentation: SubmissionPresentation {
                after,
                already_displayed: draws && after.is_some(),
                ..Default::default()
            },
            ..Default::default()
        };
        self.target(agent, incarnation)?
            .admit(
                input,
                SubmitOptions {
                    admission,
                    ..Default::default()
                },
            )
            .map_err(|error| error.to_string())
    }

    /// {agent} if it takes input, as the activation {incarnation} names.
    fn target(&self, agent: AgentId, incarnation: Option<Incarnation>) -> Result<AgentRef, String> {
        let manager = self.root.manager();
        let target = manager.lookup(agent).map_err(|error| error.to_string())?;
        match incarnation {
            Some(incarnation) => manager
                .actor_for_incarnation(&agent_incarnation(agent, incarnation))
                .map(drop),
            None => target.validate_live(),
        }
        .map_err(|error| error.to_string())?;
        Ok(target)
    }

    fn compact(&self, params: CompactParams) -> Result<(), String> {
        let CompactParams {
            session_id: _,
            agent,
            incarnation,
            instructions,
        } = params;
        let actor = self
            .target(agent, incarnation)?
            .actor()
            .map_err(|error| error.to_string())?;
        let run_id = actor.reserve_presentation(actor.presentation_id());
        actor
            .push_compact(run_id, instructions)
            .map(drop)
            .map_err(|error| error.to_string())
    }

    /// `None` when the entry already ran.
    fn remove_queued(&self, agent: AgentId, entry: QueueEntryId) -> Option<PendingQueueEntry> {
        let actor = self.root.manager().actor(agent).ok()?;
        match entry {
            QueueEntryId::Submission(id) => actor
                .remove_submission(SubmissionId(id))
                .map(PendingQueueEntry::Message),
            QueueEntryId::Operation(id) => actor.remove_pending_compact(id),
        }
    }

    fn change_plan(&self, params: PlanParams) -> Result<(), String> {
        let PlanParams {
            session_id: _,
            agent,
            path,
            change,
        } = params;
        let target = self
            .root
            .manager()
            .lookup(agent)
            .map_err(|error| error.to_string())?;
        let path = Path::new(&path);
        match change {
            PlanChange::Reopened => plan_state::set_written(&target, path, false),
            PlanChange::Staged {
                selection,
                model_picked,
            } => plan_state::set_staged_model(&target, path, selection, model_picked),
        }
        .map(drop)
        .map_err(|error| error.to_string())
    }

    /// The transaction runs detached: once it is being saved, it ends the same
    /// whether or not the client is still there.
    fn approve_plan(&mut self, id: RequestId, params: ApproveParams) -> Result<(), String> {
        let control = self.control.as_ref().ok_or(NOT_CONFIGURABLE)?;
        let (approval, agent) = (params.approval, params.agent);
        let target = self.root.manager().reference(agent);
        let (trigger, cancel) = control.lifetime.child();
        let approving = control.approve_plan(target, params, self.edits.ended(agent), cancel)?;
        self.approval = Some((approval, trigger));
        let (done, approved) = flume::bounded(1);
        smol::spawn(async move {
            let _ = done.send(approving.await);
        })
        .detach();
        self.answers.push(Box::pin(async move {
            let result = match approved.recv_async().await {
                Ok(result) => result,
                Err(_) => Err(NOT_CONFIGURABLE.to_owned()),
            };
            let (result, turn) = match result {
                Ok(Approval { approved, turn }) => (Ok(approved), turn),
                Err(error) => (Err(error), None),
            };
            Ok(Answer {
                line: encode_outcome::<PLAN_APPROVE>(id, result)?,
                turn,
            })
        }));
        Ok(())
    }

    fn interrupted(&self) -> Interrupted {
        let manager = self.root.manager();
        let turns = manager
            .pending_continuation_count()
            .inspect_err(|error| tracing::warn!(%error, "continuing turns could not be counted"));
        let calls = manager
            .interrupted_call_count()
            .inspect_err(|error| tracing::warn!(%error, "interrupted calls could not be counted"));
        Interrupted {
            turns: turns.unwrap_or_default(),
            calls: calls.unwrap_or_default(),
        }
    }

    /// A change ends as if the client were still there: it is saved, or not at
    /// all.
    fn configure(&mut self, id: RequestId, params: ConfigureParams) -> Result<(), String> {
        let ConfigureParams {
            session_id: _,
            agent,
            incarnation,
            change,
        } = params;
        let control = self.control.as_ref().ok_or(NOT_CONFIGURABLE)?;
        let target = self
            .root
            .manager()
            .lookup(agent)
            .map_err(|error| error.to_string())?;
        let incarnation = incarnation.map(|incarnation| agent_incarnation(agent, incarnation));
        let changing = control
            .configure(target, incarnation, change)
            .map_err(|error| error.to_string())?;
        let (done, changed) = flume::bounded(1);
        smol::spawn(async move {
            let _ = done.send(changing.await);
        })
        .detach();
        self.answer_later(async move {
            let result = match changed.recv_async().await {
                Ok(changed) => changed.map_err(|error| error.to_string()),
                Err(_) => Err(NOT_CONFIGURABLE.to_owned()),
            };
            encode_outcome::<SESSION_CONFIGURE>(id, result)
        });
        Ok(())
    }

    fn offer_rewind(&mut self, agent: AgentId) -> Result<RewindOffer, String> {
        self.rewind = None;
        let guard = self
            .target(agent, None)?
            .begin_rewind()
            .map_err(|error| error.to_string())?;
        let targets = guard
            .targets()
            .iter()
            .map(|target| match target.id {
                RewindTargetId::Message(_) => RewindTarget::Prompt {
                    text: target
                        .prompt
                        .as_ref()
                        .and_then(|prompt| prompt.user_text())
                        .map(str::to_owned),
                    cut_off: target.cut_off,
                },
                RewindTargetId::PlanningSession => RewindTarget::PlanningSession,
            })
            .collect();
        self.last_rewind += 1;
        self.rewind = Some((self.last_rewind, guard));
        Ok(RewindOffer {
            rewind: self.last_rewind,
            targets,
        })
    }

    /// A commit runs to its end even when the client leaves meanwhile: the
    /// record and the history it leads to belong together.
    fn commit_rewind(&mut self, id: RequestId, commit: RewindCommit) -> Result<(), String> {
        let RewindCommit {
            session_id: _,
            rewind,
            target,
        } = commit;
        let (_, guard) = self
            .rewind
            .take_if(|(open, _)| *open == rewind)
            .ok_or(REWIND_OVER)?;
        let target = guard
            .targets()
            .get(target)
            .map(|target| target.id.clone())
            .ok_or_else(|| RewindError::InvalidTarget.to_string())?;
        let (done, committed) = flume::bounded(1);
        smol::spawn(async move {
            let _ = done.send(guard.commit(target).await);
        })
        .detach();
        self.answer_later(async move {
            let result = match committed.recv_async().await {
                Ok(Ok(RewindOutcome::Fork { history: _, draft })) => {
                    Ok(RewindResult::Forked { draft })
                }
                Ok(Ok(RewindOutcome::PlanningSession(parent))) => {
                    Ok(RewindResult::PlanningSession {
                        session: parent.session,
                    })
                }
                Ok(Err(error)) => Err(error.to_string()),
                Err(_) => Err(REWIND_OVER.to_owned()),
            };
            encode_outcome::<REWIND_COMMIT>(id, result)
        });
        Ok(())
    }

    fn ask_aside(&mut self, params: AsideParams) -> Result<(), String> {
        let AsideParams {
            session_id,
            aside,
            agent,
            incarnation,
            question,
        } = params;
        let input = agent_input(question, None)?;
        let (trigger, cancel) = CancelToken::new();
        let events = self
            .target(agent, incarnation)?
            .ask_isolated(input.message, input.images, cancel)
            .map_err(|error| error.to_string())?;
        self.asides.insert(aside, trigger);
        let sender = self.news.0.clone();
        smol::spawn(async move {
            while let Ok(event) = events.recv_async().await {
                let news = match event {
                    IsolatedTurnEvent::TextDelta(text) | IsolatedTurnEvent::ThinkingDelta(text) => {
                        AsideNews::Text { text }
                    }
                    IsolatedTurnEvent::Discard => AsideNews::Discard,
                    IsolatedTurnEvent::Done | IsolatedTurnEvent::Cancelled => AsideNews::Done,
                    IsolatedTurnEvent::Error(message) => AsideNews::Error { message },
                };
                let over = news.is_over();
                let told = sender.send(SideNews::Aside(AsideNewsParams {
                    session_id: session_id.clone(),
                    aside,
                    news,
                }));
                if told.is_err() || over {
                    break;
                }
            }
        })
        .detach();
        Ok(())
    }

    fn run_shell(&mut self, params: ShellParams) {
        let ShellParams {
            session_id,
            agent,
            id,
            command,
            visible,
        } = params;
        let (trigger, cancel) = CancelToken::new();
        self.shells.insert(id.clone(), trigger);
        let agent = self.root.manager().reference(agent);
        let config = self.config.clone();
        let sender = self.news.0.clone();
        smol::spawn(async move {
            let tell = |news| {
                let _ = sender.send(SideNews::Shell(ShellNewsParams {
                    session_id: session_id.clone(),
                    id: id.clone(),
                    news,
                }));
            };
            let ran = agent
                .run_shell(&command, visible, &config, &cancel, |content| {
                    tell(ShellNews::Output {
                        content: content.to_owned(),
                    });
                })
                .await;
            let (output, is_error) = match ran {
                Ok(output) => (output.output, output.is_error),
                Err(error) => (error.to_string(), true),
            };
            tell(ShellNews::Done { output, is_error });
        })
        .detach();
    }
}

fn carry_out(
    pinned: Option<&PinnedCommandTarget>,
    outcome: Outcome,
    shown: Option<u64>,
) -> Result<CommandOutcome, String> {
    let outcome = match outcome {
        Outcome::Completed => return Ok(CommandOutcome::Completed),
        Outcome::Failed(error) => return Err(error.to_string()),
        Outcome::FrontendFeedback(feedback) => {
            return Ok(CommandOutcome::Text {
                text: feedback.to_string(),
            });
        }
        outcome => outcome,
    };
    let pinned = pinned.ok_or_else(|| CommandError::StaleTarget.to_string())?;
    Ok(match start(pinned, outcome, shown)? {
        Ok(Started::Prompted(admission)) => CommandOutcome::Prompted {
            admission: input::Admission {
                presentation: admission.presentation,
                starting: admission.starting,
            },
        },
        Err(Outcome::IsolatedTurn(turn)) => {
            pinned.validate()?;
            let content = turn.content;
            CommandOutcome::Aside {
                agent: pinned.target.id(),
                incarnation: wire_incarnation(pinned.incarnation()),
                question: wire_content(content.text.to_string(), images(&content.attachments)),
            }
        }
        Ok(Started::Completed) | Err(_) => CommandOutcome::Completed,
    })
}

fn encode_outcome<M: RequestMethod>(
    id: RequestId,
    result: Result<M::Result, String>,
) -> Result<String, CodecError> {
    match result {
        Ok(result) => encode_result(id, &result),
        Err(error) => encode_error(id, RpcError::new(INTERNAL_ERROR, error)),
    }
}
