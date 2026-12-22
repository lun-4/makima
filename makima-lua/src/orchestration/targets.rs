use arc_swap::ArcSwapOption;
use makima_agent::actor::ActorIdentity;
use makima_agent::config_change::ConfigChangeError;
use makima_agent::manager::AgentIncarnation;
use makima_agent::session::coordinator::ConfigMutation;
use makima_agent::{
    AgentActorHandle, AgentId, AgentReactivator, AgentRef,
    agent::LoadedInstructions,
    cancel::CancelToken,
    tools::{Deadline, ToolContext, TurnToolBindings},
};
use makima_commands::CommandInvocation;
use makima_domain::{LockExt, ModelPolicy};
use makima_providers::{Message, Model, ModelId};
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::sessions::HistorySnapshot;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::{
    CommandRunner, ConfigMutationReserver, OrchestrationServices, PinnedCommandTarget,
    TrustedTarget, TurnCompletion, TurnCompletionFuture, default_config_mutation,
};

use crate::model_capabilities::ModelCapabilityCache;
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

pub struct AgentOrchestration {
    targets: Mutex<Targets>,
    /// Rises whenever an agent comes with a policy.
    registrations: AtomicU64,
    models: Arc<ArcSwapOption<Vec<ModelId>>>,
    capabilities: Arc<ModelCapabilityCache>,
    completion: Option<TurnCompletion>,
}

fn same_agent(left: &AgentRef, right: &AgentRef) -> bool {
    left.same_manager(right) && left.id() == right.id()
}

impl AgentOrchestration {
    pub fn new(models: Arc<ArcSwapOption<Vec<ModelId>>>) -> Self {
        Self {
            targets: Mutex::new(Targets::default()),
            registrations: AtomicU64::new(0),
            models,
            capabilities: Arc::default(),
            completion: None,
        }
    }

    pub fn bind_root(models: Arc<ArcSwapOption<Vec<ModelId>>>, root: TrustedTarget) -> Self {
        let target = root.target.clone();
        let services = Self::new(models);
        services.register_root(root, None);
        services.select(Some(target));
        services
    }

    /// What models can do is unknown without it.
    pub fn with_capabilities(mut self, capabilities: Arc<ModelCapabilityCache>) -> Self {
        self.capabilities = capabilities;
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
        let mut targets = self.targets.lock_unpoisoned();
        targets.roots.retain(|entry| {
            entry.target.target.validate_live().is_ok()
                && !entry.target.target.same_manager(&target.target)
        });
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
        if let Some(entry) = self
            .targets
            .lock_unpoisoned()
            .roots
            .iter_mut()
            .find(|entry| same_agent(&entry.target.target, root))
        {
            entry.commands = Some(runner);
        }
    }

    /// The models that {policy} allows. `None` before they are known.
    pub(crate) fn model_ids(&self, policy: &ModelPolicy) -> Option<Vec<ModelId>> {
        let models = self.models.load_full()?;
        Some(
            models
                .iter()
                .filter(|model| policy.allows(model))
                .cloned()
                .collect(),
        )
    }

    pub(crate) fn complete_models(&self, agent: Option<PinnedCommandTarget>) -> ModelArgSource {
        ModelArgSource::new(Arc::clone(&self.models), Arc::clone(&self.capabilities))
            .for_agent(agent)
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

    pub fn select(&self, selected: Option<AgentRef>) {
        let mut targets = self.targets.lock_unpoisoned();
        targets.selected = selected;
        targets
            .roots
            .retain(|entry| entry.target.target.validate_live().is_ok());
        let roots = targets
            .roots
            .iter()
            .map(|entry| entry.target.target.clone())
            .collect::<Vec<_>>();
        targets.children.retain(|entry| {
            entry.target.target.validate_live().is_ok()
                && roots
                    .iter()
                    .any(|root| root.same_manager(&entry.target.target))
        });
    }
}

impl OrchestrationServices for AgentOrchestration {
    fn roots_for_lifecycle(&self) -> Vec<AgentRef> {
        self.roots().into_iter().map(|root| root.target).collect()
    }

    fn set_reactivator(&self, reactivator: Arc<dyn AgentReactivator>) {
        let mut targets = self.targets.lock_unpoisoned();
        for root in &targets.roots {
            root.target
                .target
                .manager()
                .set_reactivator(Some(reactivator.clone()));
        }
        targets.reactivator = Some(reactivator);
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
        targets
            .children
            .retain(|entry| !same_agent(&entry.target.target, &target.target));
        targets.children.push(ChildTarget {
            target,
            history_key,
            actor_identity: actor.identity(),
        });
        self.registrations.fetch_add(1, Ordering::Release);
        Ok(())
    }

    fn unregister_child_target(&self, target: &AgentRef, identity: &ActorIdentity) {
        self.targets.lock_unpoisoned().children.retain(|entry| {
            !same_agent(&entry.target.target, target) || entry.actor_identity != *identity
        });
    }

    fn register_child_target(
        &self,
        target: TrustedTarget,
        history_key: String,
    ) -> Result<(), String> {
        self.validate_target(&target.target)?;
        let mut targets = self.targets.lock_unpoisoned();
        if targets
            .roots
            .iter()
            .any(|root| same_agent(&root.target.target, &target.target))
        {
            return Err("root template registration is owned by the host".into());
        }
        targets.children.retain(|entry| {
            entry.target.target.validate_live().is_ok()
                && !same_agent(&entry.target.target, &target.target)
        });
        let actor_identity = target
            .target
            .actor()
            .map_err(|error| error.to_string())?
            .identity();
        targets.children.push(ChildTarget {
            target,
            history_key,
            actor_identity,
        });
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
        let mut template = source.template.clone();
        let config = target
            .effective_config()
            .map_err(|error| error.to_string())?
            .ok_or("agent configuration is unavailable")?;
        template.apply_effective_config(&config);
        template.cwd = config.context.cwd().to_path_buf();
        template.managed_turn = None;
        template.tool_use_id = None;
        template.live_sink = None;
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

    fn available_models(&self, target: &AgentRef) -> Result<Vec<Model>, String> {
        let template = self.template(target)?;
        let models = self
            .models
            .load_full()
            .ok_or("host model catalog is unavailable")?;
        Ok(models
            .iter()
            .filter(|model| template.model_policy.allows(model))
            .filter_map(|model| template.providers.model(model).ok())
            .collect())
    }
}
