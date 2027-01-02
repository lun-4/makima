use makima_agent::actor::ActorIdentity;
use makima_agent::config_change::ConfigChangeError;
use makima_agent::manager::{AgentIncarnation, AgentResidency, ManagerError};
use makima_agent::session::coordinator::ConfigMutation;
use makima_agent::{
    AgentActorHandle, AgentId, AgentReactivator, AgentRef,
    agent::LoadedInstructions,
    cancel::CancelToken,
    tools::{Deadline, ToolContext, TurnToolBindings},
};
use makima_commands::CommandInvocation;
use makima_domain::{LockExt, ModelPolicy};
use makima_providers::Message;
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::sessions::HistorySnapshot;
use std::mem;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::{
    CommandRunner, ConfigMutationReserver, ModelCatalog, OrchestrationServices,
    PinnedCommandTarget, TrustedTarget, TurnCompletion, TurnCompletionFuture,
    default_config_mutation,
};

use crate::model_completion::ModelArgSource;

const CHILD_HISTORY_KEY_UNAVAILABLE: &str = "child agent history key is unavailable";
const FOREIGN_PLUGIN_HOST_AGENT: &str = "agent does not belong to this plugin host";
const NO_COMMAND_RUNNER: &str = "this frontend runs no commands for the agent";

struct RootTarget {
    target: TrustedTarget,
    config_mutations: Option<ConfigMutationReserver>,
    commands: Option<CommandRunner>,
}

struct ChildTarget {
    target: TrustedTarget,
    history_key: String,
    actor_identity: ActorIdentity,
}

#[derive(Default)]
struct Targets {
    roots: Vec<RootTarget>,
    children: Vec<ChildTarget>,
    selected: Option<AgentRef>,
    reactivator: Option<Arc<dyn AgentReactivator>>,
}

/// An entry may hold the last reference to a session, and a session takes long
/// to end and runs code of all its parts. So whoever takes an entry out drops it
/// after the lock.
#[derive(Default)]
pub struct AgentOrchestration {
    targets: Mutex<Targets>,
    /// Rises whenever an agent comes with a policy.
    registrations: AtomicU64,
    catalog: ModelCatalog,
    completion: Option<TurnCompletion>,
}

impl ChildTarget {
    /// Whether the registration still stands. An agent that wakes registers
    /// before it is live, so a wake that is under way counts too. It is checked
    /// first, since an agent that ends its wake in between is live by then.
    fn is_current(&self) -> bool {
        let agent = &self.target.target;
        agent
            .snapshot()
            .is_ok_and(|node| node.residency == AgentResidency::Activating)
            || agent.validate_live().is_ok()
    }
}

impl Targets {
    /// Takes out what is registered for agents that are gone.
    fn take_ended(&mut self) -> (Vec<RootTarget>, Vec<ChildTarget>) {
        let roots = self
            .roots
            .extract_if(.., |entry| entry.target.target.validate_live().is_err())
            .collect();
        let children = self
            .children
            .extract_if(.., |entry| {
                !entry.is_current()
                    || !self
                        .roots
                        .iter()
                        .any(|root| root.target.target.same_manager(&entry.target.target))
            })
            .collect();
        (roots, children)
    }
}

fn same_agent(left: &AgentRef, right: &AgentRef) -> bool {
    left.same_manager(right) && left.id() == right.id()
}

impl AgentOrchestration {
    pub fn bind_root(root: TrustedTarget) -> Self {
        let target = root.target.clone();
        let services = Self::default();
        services.register_root(root, None);
        services.select(Some(target));
        services
    }

    /// Without it there are no models.
    pub fn with_catalog(mut self, catalog: ModelCatalog) -> Self {
        self.catalog = catalog;
        self
    }

    pub fn with_completion(mut self, completion: TurnCompletion) -> Self {
        self.completion = Some(completion);
        self
    }

    pub fn register_root(
        &self,
        target: TrustedTarget,
        config_mutations: Option<ConfigMutationReserver>,
    ) {
        let _replaced: Vec<_> = {
            let mut targets = self.targets.lock_unpoisoned();
            let replaced = targets
                .roots
                .extract_if(.., |entry| {
                    entry.target.target.validate_live().is_err()
                        || entry.target.target.same_manager(&target.target)
                })
                .collect();
            if let Some(reactivator) = &targets.reactivator {
                target
                    .target
                    .manager()
                    .set_reactivator(Some(reactivator.clone()));
            }
            targets.roots.push(RootTarget {
                target,
                config_mutations,
                commands: None,
            });
            replaced
        };
        self.registrations.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn registrations(&self) -> u64 {
        self.registrations.load(Ordering::Acquire)
    }

    /// The model policies of {root} and the agents below it.
    pub(crate) fn policies(&self, root: &AgentRef) -> Vec<(AgentId, Arc<ModelPolicy>)> {
        let targets = self.targets.lock_unpoisoned();
        let roots = targets.roots.iter().map(|entry| &entry.target);
        let children = targets.children.iter().map(|entry| &entry.target);
        roots
            .chain(children)
            .filter(|entry| entry.target.same_manager(root))
            .map(|entry| (entry.target.id(), Arc::clone(&entry.template.model_policy)))
            .collect()
    }

    /// Runs plugin-requested commands for {root}'s graph through {runner},
    /// the frontend's own command target.
    pub fn bind_commands(&self, root: &AgentRef, runner: CommandRunner) {
        let _replaced = if let Some(entry) = self
            .targets
            .lock_unpoisoned()
            .roots
            .iter_mut()
            .find(|entry| same_agent(&entry.target.target, root))
        {
            entry.commands.replace(runner)
        } else {
            None
        };
    }

    pub(crate) fn catalog(&self) -> &ModelCatalog {
        &self.catalog
    }

    pub(crate) fn complete_models(&self, agent: Option<PinnedCommandTarget>) -> ModelArgSource {
        ModelArgSource::new(self.catalog.clone()).for_agent(agent)
    }

    pub fn history_key(&self, target: &AgentRef) -> Result<String, String> {
        self.validate_target(target)?;
        let registered = self
            .targets
            .lock_unpoisoned()
            .children
            .iter()
            .find(|entry| same_agent(&entry.target.target, target))
            .map(|entry| entry.history_key.clone());
        registered
            .or_else(|| {
                target
                    .snapshot()
                    .ok()
                    .filter(|node| node.parent_id.is_some())
                    .and_then(|node| node.metadata.transcript_key)
            })
            .ok_or_else(|| CHILD_HISTORY_KEY_UNAVAILABLE.into())
    }

    pub(super) fn roots(&self) -> Vec<TrustedTarget> {
        self.targets
            .lock_unpoisoned()
            .roots
            .iter()
            .map(|entry| entry.target.clone())
            .collect()
    }

    /// Lets go of the sessions that have stopped for good. An agent that is only
    /// not live at the moment may be about to wake, so it stays.
    pub fn forget_stopped(&self) {
        let stopped = |target: &TrustedTarget| {
            matches!(
                target.target.validate_live(),
                Err(ManagerError::GraphShutdown)
            )
        };
        let _stopped = {
            let mut targets = self.targets.lock_unpoisoned();
            let children: Vec<_> = targets
                .children
                .extract_if(.., |entry| stopped(&entry.target))
                .collect();
            let roots: Vec<_> = targets
                .roots
                .extract_if(.., |entry| stopped(&entry.target))
                .collect();
            (roots, children)
        };
    }

    pub fn select(&self, selected: Option<AgentRef>) {
        let _replaced = {
            let mut targets = self.targets.lock_unpoisoned();
            let selected = mem::replace(&mut targets.selected, selected);
            (selected, targets.take_ended())
        };
    }
}

impl OrchestrationServices for AgentOrchestration {
    fn model_catalog(&self) -> Option<&ModelCatalog> {
        Some(&self.catalog)
    }

    fn roots_for_lifecycle(&self) -> Vec<AgentRef> {
        self.roots().into_iter().map(|root| root.target).collect()
    }

    fn set_reactivator(&self, reactivator: Arc<dyn AgentReactivator>) {
        let _replaced = {
            let mut targets = self.targets.lock_unpoisoned();
            for root in &targets.roots {
                root.target
                    .target
                    .manager()
                    .set_reactivator(Some(reactivator.clone()));
            }
            targets.reactivator.replace(reactivator)
        };
    }

    fn resolve_target(
        &self,
        invocation: Option<&CommandInvocation>,
    ) -> Result<Option<TrustedTarget>, String> {
        if let Some(invocation) = invocation {
            if let Some(pinned) = invocation.admission_context::<super::PinnedCommandTarget>() {
                if pinned.validate().is_err() || pinned.target.validate_live().is_err() {
                    return Ok(None);
                }
                self.validate_target(&pinned.target)?;
                return Ok(Some(pinned.trusted()));
            }
            let Some(pinned) = invocation.admission_context::<TrustedTarget>() else {
                return Ok(None);
            };
            if pinned.target.validate_live().is_err() {
                return Ok(None);
            }
            self.validate_target(&pinned.target)?;
            return Ok(Some(pinned.clone()));
        }
        let target = self.targets.lock_unpoisoned().selected.clone();
        target
            .map(|target| {
                self.template(&target)
                    .map(|template| TrustedTarget { target, template })
            })
            .transpose()
    }

    fn register_child_activation(
        &self,
        target: TrustedTarget,
        history_key: String,
        actor: &AgentActorHandle,
        incarnation: &AgentIncarnation,
    ) -> Result<(), String> {
        self.validate_target(&target.target)?;
        if actor.agent_id() != target.target.id() {
            return Err("child activation actor identity does not match target".into());
        }
        let _replaced: Vec<_> = {
            let mut targets = self.targets.lock_unpoisoned();
            target
                .target
                .manager()
                .validate_activation(incarnation)
                .map_err(|error| error.to_string())?;
            if targets
                .roots
                .iter()
                .any(|root| same_agent(&root.target.target, &target.target))
            {
                return Err("root template registration is owned by the host".into());
            }
            let replaced = targets
                .children
                .extract_if(.., |entry| same_agent(&entry.target.target, &target.target))
                .collect();
            targets.children.push(ChildTarget {
                target,
                history_key,
                actor_identity: actor.identity(),
            });
            replaced
        };
        self.registrations.fetch_add(1, Ordering::Release);
        Ok(())
    }

    fn unregister_child_target(&self, target: &AgentRef, identity: &ActorIdentity) {
        let _removed: Vec<_> = self
            .targets
            .lock_unpoisoned()
            .children
            .extract_if(.., |entry| {
                same_agent(&entry.target.target, target) && entry.actor_identity == *identity
            })
            .collect();
    }

    fn register_child_target(
        &self,
        target: TrustedTarget,
        history_key: String,
    ) -> Result<(), String> {
        self.validate_target(&target.target)?;
        let actor = target.target.actor().map_err(|error| error.to_string())?;
        let _replaced: Vec<_> = {
            let mut targets = self.targets.lock_unpoisoned();
            if targets
                .roots
                .iter()
                .any(|root| same_agent(&root.target.target, &target.target))
            {
                return Err("root template registration is owned by the host".into());
            }
            let replaced = targets
                .children
                .extract_if(.., |entry| {
                    !entry.is_current() || same_agent(&entry.target.target, &target.target)
                })
                .collect();
            targets.children.push(ChildTarget {
                target,
                history_key,
                actor_identity: actor.identity(),
            });
            replaced
        };
        self.registrations.fetch_add(1, Ordering::Release);
        Ok(())
    }

    fn template(&self, target: &AgentRef) -> Result<ToolContext, String> {
        target.validate_live().map_err(|error| error.to_string())?;
        let targets = self.targets.lock_unpoisoned();
        let root = targets
            .roots
            .iter()
            .find(|entry| {
                entry.target.target.same_manager(target)
                    && entry.target.target.validate_live().is_ok()
            })
            .ok_or(FOREIGN_PLUGIN_HOST_AGENT)?;
        let source = if root.target.target.id() == target.id() {
            &root.target
        } else {
            targets
                .children
                .iter()
                .find(|entry| same_agent(&entry.target.target, target))
                .map(|entry| &entry.target)
                .ok_or("child agent template is unavailable")?
        };
        let mut template = source.template.for_template();
        let config = target
            .effective_config()
            .map_err(|error| error.to_string())?
            .ok_or("agent configuration is unavailable")?;
        template.apply_effective_config(&config);
        template.cwd = config.context.cwd().to_path_buf();
        template.managed_turn = None;
        template.cancel = CancelToken::none();
        template.deadline = Deadline::default();
        template.loaded_instructions = LoadedInstructions::new();
        template.pending_output_limits = None;
        template.turn_bindings = Arc::new(TurnToolBindings::default());
        Ok(template)
    }

    fn validate_target(&self, target: &AgentRef) -> Result<(), String> {
        target.snapshot().map_err(|error| error.to_string())?;
        if self.targets.lock_unpoisoned().roots.iter().any(|entry| {
            entry.target.target.same_manager(target) && entry.target.target.validate_live().is_ok()
        }) {
            Ok(())
        } else {
            Err(FOREIGN_PLUGIN_HOST_AGENT.into())
        }
    }

    fn reserve_config_mutation(
        &self,
        target: &AgentRef,
        publication: CheckpointPublication,
    ) -> Result<ConfigMutation, ConfigChangeError> {
        self.validate_target(target)?;
        let reserve = self
            .targets
            .lock_unpoisoned()
            .roots
            .iter()
            .find(|root| root.target.target.same_manager(target))
            .and_then(|root| root.config_mutations.clone());
        match reserve {
            Some(reserve) => reserve(target, publication),
            None => default_config_mutation(target, publication),
        }
    }

    fn complete_turn(
        &self,
        target: &AgentRef,
        history: HistorySnapshot<Message>,
    ) -> TurnCompletionFuture {
        if let Err(error) = self.validate_target(target) {
            return Box::pin(async move { Err(error) });
        }
        if let Some(completion) = &self.completion {
            return completion(target, history);
        }
        Box::pin(async { Ok(()) })
    }

    fn command_runner(&self, target: &AgentRef) -> Result<CommandRunner, String> {
        self.validate_target(target)?;
        self.targets
            .lock_unpoisoned()
            .roots
            .iter()
            .find(|root| root.target.target.same_manager(target))
            .and_then(|root| root.commands.clone())
            .ok_or_else(|| NO_COMMAND_RUNNER.into())
    }
}

#[cfg(test)]
mod tests {
    use super::{AgentOrchestration, OrchestrationServices, TrustedTarget};
    use crate::UiAction;
    use crate::bundle::BUNDLE;
    use crate::loader::PluginHost;
    use crate::test_support::{
        HANG_GUARD, PluginHostTestExt, poll_until, run_command, spawn_host_for_tests,
    };
    use makima_agent::actor::EffectiveAgentConfig;
    use makima_agent::agent::RunSettings;
    use makima_agent::journal::{JournalCommit, SessionJournal};
    use makima_agent::manager::{
        ManagerError, ReactivationError, ResidentAgent, WeakAgentManagerHandle,
    };
    use makima_agent::test_util::MockBackend;
    use makima_agent::tools::test_support::stub_ctx;
    use makima_agent::tools::{ToolAudience, local_tool};
    use makima_agent::{AgentId, AgentLimits, AgentManagerHandle, AgentMode, AgentRef};
    use makima_domain::id::SessionRef;
    use makima_providers::provider::{BoxFuture, Provider};
    use makima_providers::{
        AgentError, Invocation, Message, Model, ModelSettings, ProviderEvent, RequestDelivery,
        StreamResponse,
    };
    use makima_storage::sessions::HistorySnapshot;
    use makima_storage::test_util::test_record;
    use smol::future::block_on;
    use std::sync::{Arc, Weak};
    use test_case::test_case;

    const HISTORY_KEY: &str = "history";
    const FAILURE: &str = "it failed";

    /// What an activation does once its agent is registered.
    type Meanwhile = fn(&AgentOrchestration, &Agents) -> Result<(), String>;

    /// Gets every request and answers none, so an agent keeps what it sent.
    struct Refuses;

    impl Provider for Refuses {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            _: &'a serde_json::Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: ModelSettings,
            _: Option<&'a SessionRef>,
            _: &'a Invocation,
            delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            assert!(delivery.mark());
            Box::pin(async {
                Err(AgentError::Config {
                    message: FAILURE.into(),
                })
            })
        }
    }

    struct Agents {
        root: AgentRef,
        waking: AgentRef,
        live: AgentRef,
    }

    fn target(agent: &AgentRef) -> TrustedTarget {
        TrustedTarget {
            target: agent.clone(),
            template: stub_ctx(&AgentMode::Build),
        }
    }

    fn resident() -> ResidentAgent {
        let template = stub_ctx(&AgentMode::Build);
        let settings = RunSettings {
            provider: Arc::new(Refuses),
            model: (*template.model).clone(),
            thinking: template.opts.thinking,
            fast: template.opts.fast,
            workflow: false,
        };
        ResidentAgent {
            backend: Box::new(MockBackend::STRICT),
            config: EffectiveAgentConfig::new(settings, AgentMode::Build),
            shared_messages: None,
            start: None,
            initialize: None,
        }
    }

    /// A live root with one live and one dormant child.
    fn agents() -> Agents {
        let [root, waking, live] = [(); 3].map(|()| AgentId::generate());
        let journal = Arc::new(SessionJournal::default());
        journal
            .commit(JournalCommit {
                agents: vec![
                    test_record(root, None),
                    test_record(waking, Some(root)),
                    test_record(live, Some(root)),
                ],
                histories: [root, waking, live]
                    .map(|agent| (agent, HistorySnapshot::new(Vec::new())))
                    .into(),
                ..Default::default()
            })
            .unwrap();
        let saved = journal.checkpoint_snapshot().unwrap();
        let view = saved.fold().unwrap();
        let limits = AgentLimits::default();
        let manager =
            AgentManagerHandle::restore_graph(limits, journal, view, saved.histories).unwrap();
        for agent in [root, live] {
            block_on(manager.ensure_resident_with(agent, |_| async { Ok(resident()) })).unwrap();
        }
        let [root, waking, live] = [root, waking, live].map(|agent| manager.reference(agent));
        Agents { root, waking, live }
    }

    fn wake(
        services: &Arc<AgentOrchestration>,
        agents: Agents,
        meanwhile: Meanwhile,
    ) -> Result<AgentRef, ManagerError> {
        let waking = agents.waking.clone();
        let services = Arc::clone(services);
        block_on(
            waking
                .manager()
                .ensure_resident_with(waking.id(), |_| async {
                    Ok(ResidentAgent {
                        initialize: Some(Box::new(move |activation| {
                            Box::pin(async move {
                                services
                                    .register_child_activation(
                                        target(&activation.agent),
                                        HISTORY_KEY.into(),
                                        &activation.actor,
                                        &activation.incarnation,
                                    )
                                    .and_then(|()| meanwhile(&services, &agents))
                                    .map_err(ReactivationError::Initialization)
                            })
                        })),
                        ..resident()
                    })
                }),
        )
    }

    fn chat_switched(services: &AgentOrchestration, agents: &Agents) -> Result<(), String> {
        services.select(Some(agents.root.clone()));
        Ok(())
    }

    fn other_child_registered(
        services: &AgentOrchestration,
        agents: &Agents,
    ) -> Result<(), String> {
        services.register_child_target(target(&agents.live), HISTORY_KEY.into())
    }

    #[test_case(chat_switched; "the_user_switches_chats")]
    #[test_case(other_child_registered; "another_child_registers")]
    fn an_agent_keeps_its_registration_while_it_wakes_and(meanwhile: Meanwhile) {
        let agents = agents();
        let services = Arc::new(AgentOrchestration::bind_root(target(&agents.root)));

        let awake = wake(&services, agents, meanwhile).unwrap();

        assert_eq!(services.template(&awake).err(), None);
    }

    #[test]
    fn an_agent_that_failed_to_wake_loses_its_registration() {
        let agents = agents();
        let root = agents.root.clone();
        let services = Arc::new(AgentOrchestration::bind_root(target(&root)));
        let failed = wake(&services, agents, |_, _| Err(FAILURE.into()));
        assert!(failed.is_err());

        services.select(Some(root));

        assert!(services.targets.lock().unwrap().children.is_empty());
    }

    /// Tells when it drops whether the targets were free to lock.
    struct DropProbe {
        services: Weak<AgentOrchestration>,
        unlocked: flume::Sender<bool>,
    }

    impl Drop for DropProbe {
        fn drop(&mut self) {
            if let Some(services) = self.services.upgrade() {
                let _ = self.unlocked.send(services.targets.try_lock().is_ok());
            }
        }
    }

    fn end_session(agents: &Agents) {
        block_on(agents.root.manager().shutdown(HANG_GUARD));
    }

    /// The entry of an agent may hold the last reference to its session.
    #[test_case(1, |services, agents| {
        services.register_root(target(&agents.root), None);
    }; "a_root_registers_again")]
    #[test_case(1, |services, agents| {
        services.register_child_target(target(&agents.live), HISTORY_KEY.into()).unwrap();
    }; "a_child_registers_again")]
    #[test_case(1, |services, agents| {
        services.unregister_child_target(&agents.live, &agents.live.actor().unwrap().identity());
    }; "a_child_unregisters")]
    #[test_case(1, |services, agents| {
        end_session(agents);
        services.register_root(target(&self::agents().root), None);
    }; "another_root_registers")]
    #[test_case(2, |services, agents| {
        end_session(agents);
        services.select(None);
    }; "the_user_switches_chats")]
    #[test_case(2, |services, agents| {
        end_session(agents);
        services.forget_stopped();
    }; "its_session_stopped")]
    fn an_entry_drops_after_the_lock_when(entries: usize, act: fn(&AgentOrchestration, &Agents)) {
        let agents = agents();
        let services = Arc::new(AgentOrchestration::default());
        let (unlocked, drops) = flume::unbounded();
        let probed = |agent| {
            let probe = DropProbe {
                services: Arc::downgrade(&services),
                unlocked: unlocked.clone(),
            };
            let tool = local_tool(ToolAudience::MODEL, move |_, _| {
                let _ = &probe;
                Box::pin(async { Ok(String::new()) })
            });
            let mut target = target(agent);
            target.template.local_tools = Arc::new([("probe".into(), tool)].into());
            target
        };
        services.register_root(probed(&agents.root), None);
        services
            .register_child_target(probed(&agents.live), HISTORY_KEY.into())
            .unwrap();

        act(&services, &agents);

        assert_eq!(drops.drain().collect::<Vec<_>>(), vec![true; entries]);
    }

    /// `tokens` counts the handlers of local tools that are left.
    const PLUGIN: &str = r#"
        local tokens = setmetatable({}, { __mode = "k" })
        makima.api.register_command({ name = "/spawn", tui_only = false, handler = function(_, ctx)
            local token = {}
            tokens[token] = true
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {},
                local_tools = { probe = {
                    description = "probe", input_schema = { type = "object" },
                    handler = function() return tostring(token) end,
                } },
            }))
            assert(assert(child:send(ctx, "hello", { when = "idle" })):wait(ctx))
        end })
        makima.api.register_command({ name = "/ask", tui_only = false, handler = function()
            makima.notify("asking")
            while makima.ui.focused_agent() do end
        end })
        makima.api.register_command({ name = "/count", tui_only = false, handler = function()
            local left = 0
            for _ in pairs(tokens) do left += 1 end
            makima.notify(tostring(left))
        end })
    "#;

    fn notice(host: &PluginHost) -> String {
        match host.ui_action_rx().recv_timeout(HANG_GUARD) {
            Ok(UiAction::Notice { text, .. }) => text,
            _ => panic!("no notice"),
        }
    }

    /// A session that ended after its agent spawned a subagent with a Lua
    /// tool, while {focused} is on screen. Only its registration in
    /// {services} still holds it.
    fn ended_session(
        host: &PluginHost,
        services: &Arc<AgentOrchestration>,
        focused: &AgentRef,
    ) -> WeakAgentManagerHandle {
        let session = agents().root;
        host.event_handle()
            .install_orchestration_services(services.clone());
        services.register_root(target(&session), None);
        services.select(Some(session.clone()));
        host.load_source("spawns", PLUGIN).unwrap();
        run_command(
            &host.command_registry(),
            "/spawn",
            0,
            Some(services.resolve_target(None).unwrap().unwrap()),
        )
        .recv_timeout(HANG_GUARD)
        .unwrap()
        .unwrap();
        let manager = session.manager().downgrade();
        services.register_root(target(focused), None);
        services.select(Some(focused.clone()));
        block_on(session.manager().shutdown(HANG_GUARD));
        drop(session);
        poll_until("only the registration is left", || {
            host.collect_garbage_for_test().unwrap();
            (manager.strong_count() == 1).then_some(())
        });
        manager
    }

    /// Lua keeps its lock while it runs, and asks for the focused agent here
    /// until there is none. So a session that ends meanwhile may neither need
    /// that lock nor end under the lock of the targets.
    #[test_case(false; "is_forgotten")]
    #[test_case(true; "is_dropped")]
    fn a_session_ends_while_lua_is_busy_and_it(holds_it: bool) {
        let services = Arc::new(AgentOrchestration::default());
        let (_, host) = spawn_host_for_tests(BUNDLE, &[]);
        let host = host.host();
        let focused = agents().root;
        let ended = ended_session(host, &services, &focused);
        let held = holds_it.then(|| ended.upgrade().unwrap());
        if holds_it {
            services.select(Some(focused));
        }
        run_command(&host.command_registry(), "/ask", 0, None);
        notice(host);

        let (done, is_done) = flume::bounded(1);
        std::thread::spawn({
            let ended = ended.clone();
            move || {
                drop(held);
                services.select(None);
                let _ = done.send(ended.upgrade().is_none());
            }
        });

        assert_eq!(is_done.recv_timeout(HANG_GUARD), Ok(true));
    }

    #[test]
    fn the_handler_of_a_tool_ends_with_its_session() {
        let services = Arc::new(AgentOrchestration::default());
        let (_, host) = spawn_host_for_tests(BUNDLE, &[]);
        let host = host.host();
        let ended = ended_session(host, &services, &agents().root);
        services.select(None);
        assert!(ended.upgrade().is_none());

        host.collect_garbage_for_test().unwrap();

        run_command(&host.command_registry(), "/count", 0, None);
        assert_eq!(notice(host), "0");
    }
}
