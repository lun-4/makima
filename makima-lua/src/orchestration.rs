use crate::EventHandle;
use crate::agent_errors::AgentApiError;
use crate::runtime::{TaskHandle, active_task_id, lock_cell};
use crate::session_snapshot::HeadlessObserver;
use makima_agent::SubmitWhen;
use makima_agent::actor::{
    ActorIdentity, ConfigChange, ConfigCommit, EffectiveAgentConfig, PreparedTransaction,
};
use makima_agent::cancel::{CancelToken, CancelTrigger, PublicationRegistration};
use makima_agent::command::{SessionCommandHost, command_input};
use makima_agent::config_change::{ConfigChangeError, ConfigChangeTicket};
use makima_agent::headless::{
    InteractiveControl, InteractiveControlSender, InteractiveHandle, RootBinding, TurnAdmitter,
};
use makima_agent::manager::AgentIncarnation;
use makima_agent::session::coordinator::{
    ConfigMutation, ModelPreparer, SessionCoordinatorHandle, publication_claim,
};
use makima_agent::session::{FrontendObserver, FrontendServices, SessionHandle};
use makima_agent::{
    AgentActorHandle, AgentEvent, AgentReactivator, AgentRef, ModeRegistry, SharedMessages,
    TurnAdmissionOptions, TurnOrigin, TurnProvenance, tools::ToolContext,
};
use makima_commands::{
    CommandContent, CommandError, CommandInvocation, CommandOutcome, CommandRegistry,
    InputDispatch, ResolutionError, TargetHandle,
};
use makima_domain::LockExt;
use makima_providers::provider::BoxFuture;
use makima_providers::{Message, Model};
use makima_storage::StateDir;
use makima_storage::checkpoint::{CheckpointClaim, CheckpointPublication};
use makima_storage::sessions::HistorySnapshot;
use mlua::Lua;
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

mod catalog;
mod command_host;
mod targets;
pub use catalog::{
    ACTIVE_DISCOVERY_BOUND, AUTH_CHECK_BOUND, Discovery, ListedModel, ModelCatalog, ModelListing,
};
pub(crate) use catalog::{CatalogMark, save_choice};
pub use command_host::PinnedCommandHost;
pub use targets::AgentOrchestration;

const WRONG_TASK: &str = "orchestration context belongs to another task";
pub const DURABLE_CONFIG_UNAVAILABLE: &str = "durable configuration adapter is unavailable";
static NEXT_PLUGIN_GENERATION: AtomicU64 = AtomicU64::new(1);

pub(crate) struct PluginAuthority {
    alive: AtomicBool,
    generation: u64,
    publication_gate: Mutex<()>,
    publication_cancel: CancelToken,
    publication_trigger: Mutex<Option<CancelTrigger>>,
}

impl PluginAuthority {
    fn new(alive: bool, generation: u64) -> Self {
        let (trigger, cancel) = CancelToken::new();
        let authority = Self {
            alive: AtomicBool::new(alive),
            generation,
            publication_gate: Mutex::new(()),
            publication_cancel: cancel,
            publication_trigger: Mutex::new(Some(trigger)),
        };
        if !alive {
            authority.revoke();
        }
        authority
    }

    fn revoke(&self) {
        let _gate = self.publication_gate.lock_unpoisoned();
        self.alive.store(false, Ordering::Release);
        self.publication_trigger.lock_unpoisoned().take();
    }

    pub(crate) fn register_publication(
        &self,
        publication: &CheckpointPublication,
    ) -> PublicationRegistration {
        let _gate = self.publication_gate.lock_unpoisoned();
        self.publication_cancel.register_publication(publication)
    }

    pub(crate) fn claim_publication(
        &self,
        claim: impl FnOnce() -> Result<(), Arc<str>>,
    ) -> Result<(), Arc<str>> {
        let _gate = self.publication_gate.lock_unpoisoned();
        if !self.is_alive() {
            return Err(Arc::from(
                crate::agent_errors::AgentApiError::InvocationExpired.message(),
            ));
        }
        claim()
    }

    pub(crate) fn claim_effect<T>(
        &self,
        effect: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        let _gate = self.publication_gate.lock_unpoisoned();
        if !self.is_alive() {
            return Err(crate::agent_errors::AgentApiError::InvocationExpired.into());
        }
        effect()
    }

    pub(crate) fn claim_effect_with<T>(
        &self,
        other: Option<&Self>,
        effect: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        let Some(other) = other.filter(|other| !std::ptr::eq(self, *other)) else {
            return self.claim_effect(effect);
        };
        let (first, second) = if self.generation < other.generation {
            (self, other)
        } else {
            (other, self)
        };
        first.claim_effect(|| second.claim_effect(effect))
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    pub(crate) fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }
}

#[derive(Clone)]
pub struct TrustedTarget {
    pub target: AgentRef,
    pub template: ToolContext,
}

/// The client that ran a command.
#[derive(Clone, Copy)]
pub(crate) struct CommandClient {
    /// Its number among the clients of the session.
    pub(crate) seat: u64,
    /// It shows no windows of plugins.
    pub(crate) text_only: bool,
}

impl CommandClient {
    /// `None` for a command that a plugin ran.
    pub(crate) fn of(invocation: &CommandInvocation) -> Option<Self> {
        let pinned = invocation.admission_context::<PinnedCommandTarget>();
        pinned
            .and_then(PinnedCommandTarget::client)
            .or_else(|| invocation.admission_context().copied())
    }
}

#[derive(Clone)]
pub struct PinnedCommandTarget {
    trusted: TrustedTarget,
    incarnation: AgentIncarnation,
    actor: AgentActorHandle,
    /// The client that ran the command, unless a plugin did.
    client: Option<CommandClient>,
}

impl PinnedCommandTarget {
    pub fn pin(target: TrustedTarget) -> Result<Self, String> {
        let incarnation = target
            .target
            .incarnation()
            .map_err(|error| error.to_string())?;
        Self::pin_incarnation(target, incarnation)
    }

    pub fn pin_incarnation(
        target: TrustedTarget,
        incarnation: AgentIncarnation,
    ) -> Result<Self, String> {
        if target.target.id() != incarnation.agent_id {
            return Err(CLOSED_TARGET_ERR.into());
        }
        let actor = target
            .target
            .manager()
            .actor_for_incarnation(&incarnation)
            .map_err(|error| error.to_string())?;
        Ok(Self {
            trusted: target,
            incarnation,
            actor,
            client: None,
        })
    }

    pub fn validate(&self) -> Result<(), String> {
        self.target
            .manager()
            .actor_for_incarnation(&self.incarnation)
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    pub fn actor(&self) -> Result<AgentActorHandle, String> {
        self.validate()?;
        Ok(self.actor.clone())
    }

    pub fn trusted(&self) -> TrustedTarget {
        self.trusted.clone()
    }

    pub(crate) fn run_by(self, client: CommandClient) -> Self {
        Self {
            client: Some(client),
            ..self
        }
    }

    pub(crate) fn client(&self) -> Option<CommandClient> {
        self.client
    }

    pub fn incarnation(&self) -> AgentIncarnation {
        self.incarnation.clone()
    }
}

impl std::ops::Deref for PinnedCommandTarget {
    type Target = TrustedTarget;

    fn deref(&self) -> &Self::Target {
        &self.trusted
    }
}

pub type ConfigMutationReserver = Arc<
    dyn Fn(&AgentRef, CheckpointPublication) -> Result<ConfigMutation, ConfigChangeError>
        + Send
        + Sync,
>;

pub type TurnCompletionFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

/// Runs a slash command a plugin asked for outside a command invocation,
/// pinned to the given target, at the given hop depth. Resolves once the
/// handler has finished and the frontend has taken its outcome; a model turn
/// or `/compact` it started may still be running.
pub type CommandRunner =
    Arc<dyn Fn(String, u8, PinnedCommandTarget) -> TurnCompletionFuture + Send + Sync>;

/// Runs the outcome of a plugin-run command that is neither finished nor
/// failed: a model turn, compaction, a background command or feedback.
pub type OutcomeExecutor =
    Arc<dyn Fn(String, CommandOutcome, PinnedCommandTarget) -> TurnCompletionFuture + Send + Sync>;

pub(crate) const NEEDS_FRONTEND: &str = "needs a frontend to run it";
pub const CLOSED_TARGET_ERR: &str = "the agent this command was pinned to has closed";

/// The one runner every frontend binds: {cmdline} resolves through {target},
/// runs on the agent the caller pinned at its hop depth, and waits for the
/// handler; a handler error fails the call, and every other outcome goes to
/// the frontend's {execute}.
pub fn command_runner(
    registry: CommandRegistry,
    target: TargetHandle,
    execute: OutcomeExecutor,
) -> CommandRunner {
    Arc::new(move |cmdline, depth, admission| {
        let dispatch = admission
            .validate()
            .map_err(|_| CLOSED_TARGET_ERR.to_owned())
            .and_then(|()| {
                registry
                    .resolve_input_for(&target, &cmdline)
                    .map_err(|error| match error {
                        ResolutionError::UnknownCommand(name) => {
                            format!("unknown command '{name}'")
                        }
                        ResolutionError::StaleTarget => error.to_string(),
                    })
            })
            .map(|resolved| {
                registry.dispatch_command_with_admission(
                    &target,
                    resolved.command,
                    resolved.arguments,
                    CommandContent::default(),
                    depth.into(),
                    Arc::new(admission.clone()),
                )
            });
        let execute = Arc::clone(&execute);
        Box::pin(async move {
            match dispatch?.await {
                CommandOutcome::Completed => Ok(()),
                CommandOutcome::Failed(error) => detached_outcome(
                    &cmdline,
                    InputDispatch::Dispatched(CommandOutcome::Failed(error)),
                )
                .map(drop),
                outcome => execute(cmdline, outcome, admission).await,
            }
        })
    })
}

/// How print, SDK and ACP run a plugin-run command's outcome on the agent it
/// was pinned to, as the TUI does: model turns are admitted on it and
/// compaction is queued on it (through the frontend's own paths when that is
/// the root), and feedback has nowhere to show. A background command's reply
/// belongs to the prompt that asked for it, and a plugin-run one has no
/// prompt to answer.
pub fn headless_outcomes(handle: &InteractiveHandle) -> OutcomeExecutor {
    let root = handle.root.clone();
    outcomes(
        move || {
            let root = root.clone();
            async move { root.get().await }
        },
        handle.input_tx.admitter(),
        handle.control_tx.clone(),
    )
}

pub fn headless_session_outcomes(handle: &SessionHandle) -> OutcomeExecutor {
    let root = handle.root().clone();
    outcomes(
        move || std::future::ready(Ok(root.clone())),
        handle.input_tx.admitter(),
        handle.control_tx.clone(),
    )
}

fn outcomes<F>(
    root: impl Fn() -> F + Send + Sync + 'static,
    admitter: TurnAdmitter,
    control: InteractiveControlSender,
) -> OutcomeExecutor
where
    F: Future<Output = Result<AgentRef, String>> + Send + 'static,
{
    Arc::new(move |cmdline, outcome, admission| {
        let root = root();
        let admitter = admitter.clone();
        let control = control.clone();
        Box::pin(async move {
            let root = root.await?;
            let actor = admission.actor()?;
            let target = admission.target.clone();
            let child =
                (target.id() != root.id() || !target.same_manager(&root)).then_some(actor.clone());
            match (outcome, child) {
                (CommandOutcome::AgentTurn(turn), None) => admitter
                    .for_actor(actor)
                    .submit(command_input(turn)?)
                    .map(|_| ())
                    .map_err(|error| error.to_string()),
                (CommandOutcome::AgentTurn(turn), Some(actor)) => actor
                    .submit(
                        command_input(turn)?,
                        None,
                        String::new(),
                        TurnAdmissionOptions {
                            when: SubmitWhen::Queue,
                            provenance: TurnProvenance {
                                origin: TurnOrigin::User,
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                    )
                    .map(|_| ())
                    .map_err(|error| error.to_string()),
                (CommandOutcome::ManualCompaction(instructions), None) => {
                    let (output, _) = flume::unbounded();
                    control.send_to(
                        actor,
                        InteractiveControl::ManualCompaction {
                            instructions,
                            output,
                            cancel: CancelToken::none(),
                        },
                    )
                }
                (CommandOutcome::ManualCompaction(instructions), Some(actor)) => {
                    let run_id = actor.reserve_presentation(actor.presentation_id());
                    actor
                        .push_compact(run_id, instructions)
                        .map(drop)
                        .map_err(|error| error.to_string())
                }
                (outcome, _) => {
                    detached_outcome(&cmdline, InputDispatch::Dispatched(outcome)).map(drop)
                }
            }
        })
    })
}

/// The reply of a command that finished with its dispatch, if it has one. An
/// outcome that still needs a frontend loop to run it is an error rather than
/// a `true` the caller would read as "it ran".
pub(crate) fn detached_outcome(
    cmdline: &str,
    result: InputDispatch,
) -> Result<Option<String>, String> {
    match result {
        InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::UnknownCommand(_)))
        | InputDispatch::LiteralInput(_) => Err("unknown command".to_owned()),
        InputDispatch::Dispatched(CommandOutcome::Failed(error)) => Err(error.to_string()),
        InputDispatch::Dispatched(CommandOutcome::Completed) => Ok(None),
        InputDispatch::Dispatched(CommandOutcome::FrontendFeedback(feedback)) => {
            Ok(Some(feedback.to_string()))
        }
        InputDispatch::Dispatched(
            CommandOutcome::AgentTurn(_)
            | CommandOutcome::Background(_)
            | CommandOutcome::ManualCompaction(_),
        ) => Err(format!("{cmdline} {NEEDS_FRONTEND}")),
    }
}

pub type TurnCompletion =
    Arc<dyn Fn(&AgentRef, HistorySnapshot<Message>) -> TurnCompletionFuture + Send + Sync>;

/// Builds the child history/config persistence hooks every non-UI frontend binds
/// to its root graph. `label` names the frontend in the closed-graph error.
pub fn child_persistence(
    label: &'static str,
    services: Weak<AgentOrchestration>,
) -> (ConfigMutationReserver, TurnCompletion) {
    let config_services = services.clone();
    let reserver: ConfigMutationReserver = Arc::new(move |target, publication| {
        config_services
            .upgrade()
            .ok_or_else(|| format!("{label} orchestration is closed"))?
            .history_key(target)?;
        let journal = target.manager().journal();
        Ok(Box::new(move |_, claim| {
            Ok(PreparedTransaction {
                publication,
                options: None,
                state_edits: Vec::new(),
                history_changed: false,
                publish: Box::new(move |ready, publication| {
                    Box::pin(async move {
                        claim(&publication).map_err(|error| error.to_string())?;
                        if let Some(install) = ready.install {
                            install()?;
                        }
                        journal.flush().await
                    })
                }),
                finalize: Box::new(|_| {}),
            })
        }))
    });
    let completion: TurnCompletion = Arc::new(move |target, _| {
        let destination = services
            .upgrade()
            .ok_or_else(|| format!("{label} orchestration is closed"))
            .and_then(|services| services.history_key(target));
        let journal = target.manager().journal();
        Box::pin(async move {
            destination?;
            journal.flush().await
        })
    });
    (reserver, completion)
}

/// A root binding that hands the bound root and its template to the frontend.
pub fn root_binding() -> (RootBinding, flume::Receiver<TrustedTarget>) {
    let (ready, root) = flume::bounded(1);
    let binding: RootBinding = Box::new(move |_, target, template, _| {
        Box::pin(async move {
            ready
                .send(TrustedTarget { target, template })
                .map_err(|error| error.to_string())
        })
    });
    (binding, root)
}

/// Binds the root actor and its permissions to {coordinator} and returns
/// the target delivered by {root_binding}.
pub async fn bind_frontend_root(
    handle: &InteractiveHandle,
    coordinator: &SessionCoordinatorHandle,
    root_binding: &flume::Receiver<TrustedTarget>,
    prepare_model: ModelPreparer,
) -> Result<TrustedTarget, String> {
    coordinator
        .bind_permissions(Arc::clone(&handle.permissions))
        .map_err(|error| error.to_string())?;
    let root = handle.initialized_root().await?;
    let permissions = Arc::clone(&handle.permissions);
    coordinator
        .bind_actor(
            root,
            prepare_model,
            Arc::new(move |commit| {
                permissions.set_cwd(commit.config.context.cwd().to_path_buf());
            }),
        )
        .map_err(|error| error.to_string())?;
    root_binding
        .recv_async()
        .await
        .map_err(|error| error.to_string())
}

pub struct HeadlessServices<'a> {
    label: &'static str,
    catalog: &'a ModelCatalog,
    events: EventHandle,
    ignore_stream_closed: bool,
    binding: Option<flume::Receiver<TrustedTarget>>,
    bound: Option<BoundHeadless>,
}

pub struct BoundHeadless {
    pub root: TrustedTarget,
    pub orchestration: Arc<AgentOrchestration>,
    events: EventHandle,
    observer: HeadlessObserver,
    history: SharedMessages,
}

impl BoundHeadless {
    pub fn activate(&self) {
        self.events
            .install_orchestration_services(self.orchestration.clone());
        self.observer
            .install(self.root.target.clone(), Arc::clone(&self.history));
    }

    /// Tells plugins about the state {session} restored, then lets its agents
    /// run. Subscribe to the session's events first.
    pub fn start(&self, session: &SessionHandle) {
        if session.was_existing() {
            self.events.notify_state_restored(self.root.target.clone());
        }
        session.activate();
    }

    /// The host {session}'s root commands run through, controlling
    /// {session_host}.
    pub fn command_host(
        &self,
        session: &SessionHandle,
        session_host: SessionCommandHost,
    ) -> PinnedCommandHost {
        PinnedCommandHost::new(
            session_host,
            self.root.clone(),
            &self.orchestration,
            session.model_preparer(),
        )
    }

    /// Lets plugins run commands on the root through {target}, with their
    /// outcomes run on {session}.
    pub fn bind_commands(
        &self,
        session: &SessionHandle,
        registry: &CommandRegistry,
        target: &TargetHandle,
    ) {
        self.orchestration.bind_commands(
            &self.root.target,
            command_runner(
                registry.clone(),
                target.clone(),
                headless_session_outcomes(session),
            ),
        );
    }
}

impl<'a> HeadlessServices<'a> {
    pub fn new(label: &'static str, catalog: &'a ModelCatalog, events: EventHandle) -> Self {
        Self {
            label,
            catalog,
            events,
            ignore_stream_closed: false,
            binding: None,
            bound: None,
        }
    }

    pub fn ignore_stream_closed(mut self) -> Self {
        self.ignore_stream_closed = true;
        self
    }

    pub fn bound(&self) -> Result<&BoundHeadless, String> {
        self.bound
            .as_ref()
            .ok_or_else(|| "headless root is not bound".to_owned())
    }

    pub fn into_bound(self) -> Result<BoundHeadless, String> {
        self.bound
            .ok_or_else(|| "headless root is not bound".to_owned())
    }
}

impl FrontendServices for HeadlessServices<'_> {
    fn root_binding(&mut self) -> Option<RootBinding> {
        let (binding, root) = root_binding();
        self.binding = Some(root);
        Some(binding)
    }

    fn bind_root<'a>(
        &'a mut self,
        session: &'a SessionHandle,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let root = self
                .binding
                .take()
                .ok_or_else(|| "headless root binding is missing".to_owned())?
                .recv_async()
                .await
                .map_err(|error| error.to_string())?;
            let coordinator = session.coordinator.clone();
            let catalog = self.catalog.clone();
            let orchestration = if session.is_persistent() {
                Arc::new_cyclic(|services| {
                    let (config, completion) = child_persistence(self.label, services.clone());
                    frontend_root(root.clone(), config, coordinator)
                        .with_completion(completion)
                        .with_catalog(catalog)
                })
            } else {
                Arc::new(
                    frontend_root(
                        root.clone(),
                        Arc::new(|_, publication| Ok(nonpersistent_config_mutation(publication))),
                        coordinator,
                    )
                    .with_catalog(catalog),
                )
            };
            self.catalog.attach(&orchestration);
            let observer = HeadlessObserver::new(self.events.clone(), session.session_id.id());
            self.bound = Some(BoundHeadless {
                root,
                orchestration,
                events: self.events.clone(),
                observer,
                history: session.shared_history(),
            });
            Ok(())
        })
    }

    fn observe(&mut self, _: &SessionHandle) -> FrontendObserver {
        let observer = self.bound.as_ref().map(|bound| bound.observer.clone());
        let ignore_stream_closed = self.ignore_stream_closed;
        Box::new(move |event| {
            if let Some(observer) = &observer
                && !(ignore_stream_closed && matches!(event.event, AgentEvent::StreamClosed))
            {
                observer.observe(event);
            }
        })
    }
}

/// Root config goes through
/// {coordinator}, children through {child_config}.
pub fn frontend_root(
    target: TrustedTarget,
    child_config: ConfigMutationReserver,
    coordinator: SessionCoordinatorHandle,
) -> AgentOrchestration {
    let root_id = target.target.id();
    let root = target.target.clone();
    let services = AgentOrchestration::default();
    services.register_root(
        target,
        Some(Arc::new(move |target, publication| {
            if target.id() != root_id {
                return child_config(target, publication);
            }
            Ok(coordinator
                .reserve_transaction(publication)?
                .into_config_mutation())
        })),
    );
    services.select(Some(root));
    services
}

/// Children apply config changes without persistence; a root needs a durable
/// adapter.
fn default_config_mutation(
    target: &AgentRef,
    publication: CheckpointPublication,
) -> Result<ConfigMutation, ConfigChangeError> {
    if target.snapshot()?.parent_id.is_none() {
        return Err(DURABLE_CONFIG_UNAVAILABLE.into());
    }
    Ok(nonpersistent_config_mutation(publication))
}

/// Reserves {target}'s next slot in its config FIFO.
pub fn reserve_config_change<'a>(
    services: &'a (impl OrchestrationServices + ?Sized),
    target: &'a AgentRef,
) -> Result<ConfigChangeTicket<'a>, ConfigChangeError> {
    ConfigChangeTicket::reserve(target, CheckpointPublication::default(), |publication| {
        services.reserve_config_mutation(target, publication)
    })
}

/// Commits one config change through {target}'s FIFO; see
/// [`ConfigChangeTicket::commit`] for what `prepare` receives.
pub async fn commit_config_change(
    services: &(impl OrchestrationServices + ?Sized),
    target: &AgentRef,
    prepare: impl AsyncFnOnce(
        CheckpointPublication,
        Arc<EffectiveAgentConfig>,
    ) -> Result<(CheckpointClaim, ConfigChange), ConfigChangeError>,
) -> Result<ConfigCommit, ConfigChangeError> {
    reserve_config_change(services, target)?
        .commit(prepare)
        .await
}

/// Sets mode {key} on {target}; see [`ConfigChangeTicket::commit_mode`].
pub async fn set_mode(
    services: &(impl OrchestrationServices + ?Sized),
    target: &AgentRef,
    registry: &ModeRegistry,
    key: &str,
    state_dir: &StateDir,
) -> Result<ConfigCommit, ConfigChangeError> {
    reserve_config_change(services, target)?
        .commit_mode(target, registry, key, state_dir, None, async |_, _| {
            Ok(publication_claim())
        })
        .await
}

pub fn nonpersistent_config_mutation(publication: CheckpointPublication) -> ConfigMutation {
    Box::new(move |_, claim| {
        Ok(PreparedTransaction {
            publication,
            options: None,
            state_edits: Vec::new(),
            history_changed: false,
            publish: Box::new(move |_, publication| {
                Box::pin(async move { claim(&publication).map_err(|error| error.to_string()) })
            }),
            finalize: Box::new(|_| {}),
        })
    })
}

pub trait OrchestrationServices: Send + Sync + 'static {
    fn roots_for_lifecycle(&self) -> Vec<AgentRef> {
        Vec::new()
    }

    fn set_reactivator(&self, _reactivator: Arc<dyn AgentReactivator>) {}

    /// Where a model the user switched to is recorded; `None` keeps no
    /// recent models.
    fn model_catalog(&self) -> Option<&ModelCatalog> {
        None
    }

    fn resolve_target(
        &self,
        invocation: Option<&CommandInvocation>,
    ) -> Result<Option<TrustedTarget>, String>;

    fn validate_target(&self, target: &AgentRef) -> Result<(), String> {
        self.template(target).map(|_| ())
    }

    fn reserve_config_mutation(
        &self,
        target: &AgentRef,
        publication: CheckpointPublication,
    ) -> Result<ConfigMutation, ConfigChangeError> {
        self.validate_target(target)?;
        default_config_mutation(target, publication)
    }

    /// Completes the host's persistence attempt before the backend returns.
    /// The callback must not await work on the target's occupied runner.
    fn complete_turn(
        &self,
        _target: &AgentRef,
        _history: HistorySnapshot<Message>,
    ) -> TurnCompletionFuture {
        Box::pin(async { Ok(()) })
    }

    fn register_child_activation(
        &self,
        target: TrustedTarget,
        history_key: String,
        _actor: &AgentActorHandle,
        incarnation: &AgentIncarnation,
    ) -> Result<(), String> {
        target
            .target
            .manager()
            .validate_activation(incarnation)
            .map_err(|error| error.to_string())?;
        self.register_child_target(target, history_key)
    }

    fn unregister_child_target(&self, _target: &AgentRef, _identity: &ActorIdentity) {}

    fn register_child_target(
        &self,
        _target: TrustedTarget,
        _history_key: String,
    ) -> Result<(), String> {
        Err("host target registration is unavailable".into())
    }

    fn template(&self, _target: &AgentRef) -> Result<ToolContext, String> {
        Err("host target template is unavailable".into())
    }

    fn available_models(&self, target: &AgentRef) -> Result<Vec<Model>, String> {
        let template = self.template(target)?;
        Ok(template
            .listed_models()
            .iter()
            .filter_map(|model| template.providers.model(model).ok())
            .collect())
    }

    fn command_runner(&self, _target: &AgentRef) -> Result<CommandRunner, String> {
        Err("host command runner is unavailable".into())
    }
}

#[derive(Clone, Default)]
pub struct OrchestrationServicesSlot(pub Option<Arc<dyn OrchestrationServices>>);

pub(crate) fn services(lua: &Lua) -> Option<Arc<dyn OrchestrationServices>> {
    lua.app_data_ref::<OrchestrationServicesSlot>()
        .and_then(|slot| slot.0.clone())
}

#[derive(Default)]
struct PluginAuthorities(HashMap<Arc<str>, Arc<PluginAuthority>>);

pub(crate) fn revoke_plugin(lua: &Lua, plugin: &str) {
    if let Some(mut owners) = lua.app_data_mut::<PluginAuthorities>()
        && let Some(alive) = owners.0.remove(plugin)
    {
        alive.revoke();
    }
    crate::api::agent::close_plugin_agents(lua, plugin);
    if let Some(mut store) = lua.app_data_mut::<crate::api::autocmd::AutocmdStore>() {
        store.revoke_plugin(plugin);
    }
}

/// The plugin's current authority. A plugin with no committed load, such as
/// one being unloaded, gets an authority that is already revoked, so nothing
/// minted or validated against it can act.
pub(crate) fn plugin_authority(lua: &Lua, plugin: Arc<str>) -> Arc<PluginAuthority> {
    lua.app_data_ref::<PluginAuthorities>()
        .and_then(|owners| owners.0.get(&plugin).cloned())
        .unwrap_or_else(|| Arc::new(PluginAuthority::new(false, 0)))
}

/// Grants a fresh authority when a plugin load commits; the previous one
/// must already be revoked.
pub(crate) fn install_plugin_authority(lua: &Lua, plugin: Arc<str>) -> Arc<PluginAuthority> {
    if lua.app_data_ref::<PluginAuthorities>().is_none() {
        lua.set_app_data(PluginAuthorities::default());
    }
    let authority = Arc::new(PluginAuthority::new(
        true,
        NEXT_PLUGIN_GENERATION.fetch_add(1, Ordering::Relaxed),
    ));
    lua.app_data_mut::<PluginAuthorities>()
        .expect("authority map installed")
        .0
        .insert(plugin, Arc::clone(&authority));
    authority
}

#[derive(Clone)]
pub(crate) struct TrustedContext {
    pub(crate) target: AgentRef,
    pub(crate) template: ToolContext,
    pub(crate) plugin: Arc<str>,
    pub(crate) generation: u64,
    incarnation: Result<AgentIncarnation, String>,
    services: Option<Arc<dyn OrchestrationServices>>,
    authority: ScopeAuthority,
}

#[derive(Clone)]
struct ScopeAuthority {
    task: Weak<Mutex<crate::runtime::TaskCell>>,
    owner: Arc<PluginAuthority>,
}

impl TrustedContext {
    pub(crate) fn new(
        lua: &Lua,
        target: TrustedTarget,
        task: &TaskHandle,
        plugin: Arc<str>,
        owner: Arc<PluginAuthority>,
        incarnation: Result<AgentIncarnation, String>,
    ) -> Self {
        Self {
            target: target.target,
            template: target.template,
            incarnation,
            plugin,
            generation: owner.generation,
            services: services(lua),
            authority: ScopeAuthority {
                task: Arc::downgrade(task),
                owner,
            },
        }
    }

    /// Checks plugin and host authority only. The pinned target may have
    /// closed since; operations that address it check it themselves.
    pub(crate) fn validate(&self, lua: &Lua) -> Result<(), String> {
        self.authority.validate(lua)?;
        let captured = self
            .services
            .as_ref()
            .ok_or(AgentApiError::NoOrchestrationServices)?;
        let current = services(lua).ok_or(AgentApiError::OrchestrationServicesExpired)?;
        if !Arc::ptr_eq(captured, &current) {
            return Err("agent target does not belong to this host scope".into());
        }
        Ok(())
    }

    pub(crate) fn plugin_revocation(&self) -> &CancelToken {
        &self.authority.owner.publication_cancel
    }

    pub(crate) fn target_incarnation(&self, target: &AgentRef) -> Result<AgentIncarnation, String> {
        self.validate_incarnation()?;
        if self.target.same_manager(target) && self.target.id() == target.id() {
            return self.incarnation.clone();
        }
        target.incarnation().map_err(|error| error.to_string())
    }

    pub(crate) fn validate_incarnation(&self) -> Result<(), String> {
        let incarnation = self.incarnation.as_ref().map_err(Clone::clone)?;
        self.target
            .manager()
            .validate_incarnation(incarnation)
            .map_err(|error| error.to_string())
    }

    pub(crate) fn validate_target(&self, lua: &Lua, target: &AgentRef) -> Result<(), String> {
        self.validate(lua)?;
        self.validate_incarnation()?;
        self.services
            .as_ref()
            .ok_or(AgentApiError::NoOrchestrationServices)?
            .validate_target(target)
    }
}

impl ScopeAuthority {
    fn validate(&self, lua: &Lua) -> Result<(), String> {
        let task = self
            .task
            .upgrade()
            .ok_or(AgentApiError::OrchestrationContextExpired)?;
        let current_id = active_task_id(lua);
        let cell = lock_cell(&task);
        if !cell.is_live() || !self.owner.alive.load(Ordering::Acquire) {
            return Err(AgentApiError::OrchestrationContextExpired.into());
        }
        if current_id != Some(cell.id) {
            return Err(WRONG_TASK.into());
        }
        Ok(())
    }
}

pub(crate) fn resolve_target(
    lua: &Lua,
    invocation: Option<&CommandInvocation>,
) -> Result<Option<TrustedTarget>, String> {
    let services = services(lua);
    let Some(services) = services else {
        return Ok(None);
    };
    let target = services.resolve_target(invocation)?;
    if let Some(target) = &target {
        services.validate_target(&target.target)?;
    }
    Ok(target)
}

/// Revalidates a target the host pinned before the request reached Lua; a
/// target that closed in between resolves to none rather than to focus.
pub(crate) fn validate_pinned_target(
    lua: &Lua,
    target: Option<TrustedTarget>,
) -> Result<Option<TrustedTarget>, String> {
    let Some(target) = target.filter(|target| target.target.validate_live().is_ok()) else {
        return Ok(None);
    };
    services(lua)
        .ok_or(AgentApiError::NoOrchestrationServices)?
        .validate_target(&target.target)?;
    Ok(Some(target))
}

#[cfg(test)]
mod tests {
    use super::{
        CommandContent, CommandError, CommandOutcome, InputDispatch, NEEDS_FRONTEND,
        ScopeAuthority, WRONG_TASK, detached_outcome, install_plugin_authority, plugin_authority,
        revoke_plugin,
    };
    use crate::agent_errors::AgentApiError;
    use crate::runtime::{TaskCell, TaskScope};
    use makima_agent::cancel::CancelToken;
    use mlua::Lua;
    use std::sync::Arc;

    #[test]
    fn authority_rejects_sibling_scope_reload_and_scope_exit() {
        let lua = Lua::new();
        let first = TaskScope::detached(&lua);
        let mut authority = ScopeAuthority {
            task: Arc::downgrade(first.handle()),
            owner: install_plugin_authority(&lua, Arc::from("owner")),
        };
        assert!(authority.validate(&lua).is_ok());
        let sibling = TaskScope::detached(&lua);
        assert_eq!(authority.validate(&lua).unwrap_err(), WRONG_TASK);
        drop(sibling);
        assert!(authority.validate(&lua).is_ok());
        revoke_plugin(&lua, "owner");
        assert_eq!(
            authority.validate(&lua).unwrap_err(),
            AgentApiError::OrchestrationContextExpired.message()
        );
        assert!(!plugin_authority(&lua, Arc::from("owner")).is_alive());
        authority.owner = install_plugin_authority(&lua, Arc::from("owner"));
        assert!(authority.validate(&lua).is_ok());
        let retained = first.handle().clone();
        drop(first);
        assert_eq!(
            authority.validate(&lua).unwrap_err(),
            AgentApiError::OrchestrationContextExpired.message()
        );
        drop(retained);
    }

    #[test]
    fn cancellation_expires_scope() {
        let lua = Lua::new();
        let (trigger, cancel) = CancelToken::new();
        let scope = TaskScope::new(&lua, TaskCell::new(cancel, None, None));
        let authority = ScopeAuthority {
            task: Arc::downgrade(scope.handle()),
            owner: install_plugin_authority(&lua, Arc::from("owner")),
        };
        drop(trigger);
        assert_eq!(
            authority.validate(&lua).unwrap_err(),
            AgentApiError::OrchestrationContextExpired.message()
        );
    }

    #[test_case::test_case(
        InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::UnknownCommand(
            Arc::from("/bogus")
        ))),
        Err("unknown command".to_owned()) ;
        "unknown command is rejected"
    )]
    #[test_case::test_case(
        InputDispatch::Dispatched(CommandOutcome::Completed),
        Ok(None) ;
        "dispatched command succeeds"
    )]
    #[test_case::test_case(
        InputDispatch::LiteralInput(CommandContent::from("prose")),
        Err("unknown command".to_owned()) ;
        "literal input is not a command"
    )]
    #[test_case::test_case(
        InputDispatch::Dispatched(CommandOutcome::AgentTurn(makima_commands::AgentTurn {
            content: CommandContent::from("review this"),
            prompt: None,
        })),
        Err(format!("/nested {NEEDS_FRONTEND}")) ;
        "an agent turn has no frontend to run it"
    )]
    #[test_case::test_case(
        InputDispatch::Dispatched(CommandOutcome::Background(makima_commands::BackgroundCommand {
            name: Arc::from("/nested"),
            arguments: Arc::from("why?"),
            reply: Box::pin(async { unreachable!("nothing runs it") }),
        })),
        Err(format!("/nested {NEEDS_FRONTEND}")) ;
        "a background command has no frontend to run it"
    )]
    #[test_case::test_case(
        InputDispatch::Dispatched(CommandOutcome::ManualCompaction(None)),
        Err(format!("/nested {NEEDS_FRONTEND}")) ;
        "manual compaction has no frontend to run it"
    )]
    #[test_case::test_case(
        InputDispatch::Dispatched(CommandOutcome::FrontendFeedback(
            makima_commands::FrontendFeedback::Text(Arc::from("use session/new")),
        )),
        Ok(Some("use session/new".to_owned())) ;
        "feedback is the reply of a command that finished"
    )]
    fn detached_outcome_maps_outcomes(
        result: InputDispatch,
        expected: Result<Option<String>, String>,
    ) {
        assert_eq!(detached_outcome("/nested", result), expected);
    }
}
