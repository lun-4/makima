//! The one sequence every agent config change commits through.

use makima_domain::LockExt;
use makima_providers::PreparedProvider;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, MutexGuard};

use makima_domain::ModelPolicy;
use makima_domain::{ModelId, ModelSelectionPatch};
use makima_providers::ModelError;
use makima_storage::StateDir;
use makima_storage::checkpoint::{CheckpointClaim, CheckpointPublication};
use thiserror::Error;

use crate::AgentMode;
use crate::actor::{
    ConfigChange, ConfigCommit, ConfigPatch, EffectiveAgentConfig, PreparedOperationTicket,
};
use crate::modes::{self, ModeDef, ModeError, ModeRegistry};
use crate::session::coordinator::{
    ConfigMutation, ModelPreparer, SessionCoordinatorError, SessionCoordinatorHandle,
    publication_claim,
};
use crate::session::options::SessionOptionError;
use crate::state::StateEdit;
use crate::{ActorError, AgentActorHandle, AgentRef, ManagerError};

#[derive(Debug, Clone, PartialEq, Error)]
pub enum ConfigChangeError {
    #[error(transparent)]
    Target(#[from] ManagerError),
    #[error(transparent)]
    Actor(#[from] ActorError),
    #[error(transparent)]
    Coordinator(#[from] SessionCoordinatorError),
    #[error(transparent)]
    Option(#[from] SessionOptionError),
    #[error(transparent)]
    Mode(#[from] ModeError),
    #[error("model preparation failed: {0}")]
    ModelPreparation(Arc<str>),
    #[error("directory preparation failed: {0}")]
    DirectoryPreparation(Arc<str>),
    #[error("{0}")]
    Rejected(Arc<str>),
}

impl From<String> for ConfigChangeError {
    fn from(error: String) -> Self {
        Self::Rejected(error.into())
    }
}

impl From<&str> for ConfigChangeError {
    fn from(error: &str) -> Self {
        Self::Rejected(error.into())
    }
}

impl ConfigChangeError {
    /// Refused because an idle guard or the session option lease was held.
    pub fn is_busy(&self) -> bool {
        matches!(
            self,
            Self::Actor(ActorError::Busy)
                | Self::Coordinator(SessionCoordinatorError::SessionBusy(_))
        )
    }

    /// Waits for the holder to let go, but returns at once for a session that
    /// closed. So the next try must fail then: one that stays Busy would spin,
    /// on the thread the holder may need to let go.
    pub(crate) async fn wait_released(&self, actor: &AgentActorHandle) {
        match self {
            Self::Actor(ActorError::Busy) => actor.wait_unguarded().await,
            Self::Coordinator(SessionCoordinatorError::SessionBusy(id)) => {
                if let Ok(coordinator) = SessionCoordinatorHandle::resolve(*id) {
                    coordinator.read().wait_unreserved().await;
                }
            }
            _ => {}
        }
    }
}

/// A change that met a busy target, in the actor's dispatch-ordered wait
/// queue. Only the head retries, so a later change never overtakes an
/// earlier waiting one.
pub(crate) struct QueuedChange {
    actor: AgentActorHandle,
    place: Arc<()>,
}

impl QueuedChange {
    pub(crate) fn enqueue(actor: AgentActorHandle) -> Self {
        let place = Arc::new(());
        waiting(&actor).push_back(Arc::clone(&place));
        Self { actor, place }
    }

    pub(crate) async fn wait_turn(&self) {
        loop {
            let listener = self.actor.inner.policy_changed.listen();
            if waiting(&self.actor)
                .front()
                .is_some_and(|head| Arc::ptr_eq(head, &self.place))
            {
                return;
            }
            listener.await;
        }
    }
}

impl Drop for QueuedChange {
    fn drop(&mut self) {
        waiting(&self.actor).retain(|place| !Arc::ptr_eq(place, &self.place));
        self.actor.inner.policy_changed.notify(usize::MAX);
    }
}

/// Takes {target}'s place in its config FIFO for a change that holds only the
/// durable lease, not an actor operation: it waits behind changes already
/// queued and retries {reserve} after each release, so it neither fails Busy
/// nor overtakes a waiting change.
pub async fn reserve_in_turn<T>(
    target: &AgentRef,
    reserve: impl FnMut() -> Result<T, ConfigChangeError>,
) -> Result<T, ConfigChangeError> {
    reserve_in_turn_for_actor(target.actor()?, reserve).await
}

/// Takes a place in the captured actor's FIFO without resolving its durable id.
/// `reserve` validates admission on every attempt.
pub async fn reserve_in_turn_for_actor<T>(
    actor: AgentActorHandle,
    mut reserve: impl FnMut() -> Result<T, ConfigChangeError>,
) -> Result<T, ConfigChangeError> {
    if waiting(&actor).is_empty() {
        match reserve() {
            Err(error) if error.is_busy() => {}
            result => return result,
        }
    }
    let place = QueuedChange::enqueue(actor);
    place.wait_turn().await;
    loop {
        match reserve() {
            Err(error) if error.is_busy() => error.wait_released(&place.actor).await,
            result => return result,
        }
    }
}

pub(crate) fn waiting(actor: &AgentActorHandle) -> MutexGuard<'_, VecDeque<Arc<()>>> {
    actor.inner.config_waiters.lock_unpoisoned()
}

pub struct ConfigChangeTicket<'a> {
    publication: CheckpointPublication,
    reserve: Box<
        dyn FnMut(CheckpointPublication) -> Result<ConfigMutation, ConfigChangeError> + Send + 'a,
    >,
    queued: Option<QueuedChange>,
    state_edits: Vec<StateEdit>,
    unasked: bool,
    reserved: Option<(ConfigMutation, PreparedOperationTicket)>,
}

impl<'a> ConfigChangeTicket<'a> {
    pub fn reserve(
        target: &AgentRef,
        publication: CheckpointPublication,
        reserve: impl FnMut(CheckpointPublication) -> Result<ConfigMutation, ConfigChangeError>
        + Send
        + 'a,
    ) -> Result<Self, ConfigChangeError> {
        target.validate_live()?;
        Self::reserve_for_actor(target.actor()?, publication, reserve)
    }

    /// Reserves on the captured actor. `reserve` must validate the admission on
    /// every attempt, including retries after a busy lease or idle guard.
    pub fn reserve_for_actor(
        actor: AgentActorHandle,
        publication: CheckpointPublication,
        reserve: impl FnMut(CheckpointPublication) -> Result<ConfigMutation, ConfigChangeError>
        + Send
        + 'a,
    ) -> Result<Self, ConfigChangeError> {
        let mut ticket = Self {
            publication,
            reserve: Box::new(reserve),
            queued: None,
            state_edits: Vec::new(),
            unasked: false,
            reserved: None,
        };
        if waiting(&actor).is_empty() {
            match ticket.try_reserve(&actor) {
                Err(error) if error.is_busy() => {}
                result => return result.map(|()| ticket),
            }
        }
        ticket.queued = Some(QueuedChange::enqueue(actor));
        Ok(ticket)
    }

    fn try_reserve(&mut self, actor: &AgentActorHandle) -> Result<(), ConfigChangeError> {
        let operation = actor.reserve_prepared_operation(None)?;
        let mutation = (self.reserve)(self.publication.clone())?;
        operation.register_publication(&self.publication)?;
        if self.unasked {
            operation.mark_unasked()?;
        }
        self.reserved = Some((mutation, operation));
        Ok(())
    }

    /// For a change that nobody asked for, such as new facts about the model:
    /// messages sent after it still join the work before it.
    pub fn unasked(mut self) -> Result<Self, ConfigChangeError> {
        self.unasked = true;
        if let Some((_, operation)) = &self.reserved {
            operation.mark_unasked()?;
        }
        Ok(self)
    }

    async fn reserved(&mut self) -> Result<&PreparedOperationTicket, ConfigChangeError> {
        if let Some(place) = &self.queued {
            place.wait_turn().await;
            let actor = place.actor.clone();
            while let Err(error) = self.try_reserve(&actor) {
                if !error.is_busy() {
                    return Err(error);
                }
                error.wait_released(&actor).await;
            }
            self.queued = None;
        }
        Ok(&self
            .reserved
            .as_ref()
            .expect("a ticket is reserved or queued")
            .1)
    }

    pub async fn wait_predecessor(
        &mut self,
    ) -> Result<Arc<EffectiveAgentConfig>, ConfigChangeError> {
        Ok(self.reserved().await?.wait_predecessor().await?)
    }

    pub fn publication(&self) -> CheckpointPublication {
        self.publication.clone()
    }

    /// Once the predecessor settles, `prepare` derives the change from its
    /// config and returns the claim the durable publication must pass.
    pub async fn commit(
        mut self,
        prepare: impl AsyncFnOnce(
            CheckpointPublication,
            Arc<EffectiveAgentConfig>,
        ) -> Result<(CheckpointClaim, ConfigChange), ConfigChangeError>,
    ) -> Result<ConfigCommit, ConfigChangeError> {
        let predecessor = self.wait_predecessor().await?;

        let (mutation, operation) = self.reserved.take().expect("waiting reserves the change");
        let (claim, change) = prepare(self.publication, predecessor).await?;
        operation.resolve(Some(change))?;

        operation.wait_ready().await?;

        let mut transaction = mutation(operation.ready_config()?, claim)?;
        transaction.state_edits.append(&mut self.state_edits);
        Ok(operation.commit_durable(transaction).await?.config)
    }

    /// The one mode setter: once the predecessor settles, resolves {key} and
    /// commits it. Plan mode keeps {kept_plan} when given (a resumed
    /// session's file), else the predecessor's. {claim} sees the definition
    /// before it yields the claim.
    pub async fn commit_mode(
        mut self,
        target: &AgentRef,
        registry: &ModeRegistry,
        key: &str,
        state_dir: &StateDir,
        kept_plan: Option<&Path>,
        claim: impl AsyncFnOnce(
            CheckpointPublication,
            &ModeDef,
        ) -> Result<CheckpointClaim, ConfigChangeError>,
    ) -> Result<ConfigCommit, ConfigChangeError> {
        let actor = target.actor()?;
        let predecessor = self.wait_predecessor().await?;
        let current = kept_plan.map_or_else(
            || predecessor.mode.clone(),
            |plan| AgentMode::Plan(plan.to_path_buf()),
        );
        let (mode, mode_def) = modes::resolve(registry, key, &current, state_dir)?;
        actor.validate_mode_change(&mode, &mode_def)?;
        if let Some(path) = mode.plan_path()
            && let Some(edit) = crate::plan_state::allocation_edit(target, path)
                .map_err(|error| ConfigChangeError::Rejected(error.to_string().into()))?
        {
            self.state_edits.push(edit);
        }
        self.commit(async |publication, _| {
            let claim = claim(publication, &mode_def).await?;
            let change = ConfigChange::Mode {
                mode,
                mode_def: Some(mode_def),
            };
            Ok((claim, change))
        })
        .await
    }

    /// Commits a change fixed at dispatch under the default claim.
    pub async fn commit_change(
        self,
        change: ConfigChange,
    ) -> Result<ConfigCommit, ConfigChangeError> {
        self.commit(async |_, _| Ok((publication_claim(), change)))
            .await
    }
}

/// Resolves {model} under {policy} and prepares its provider. Only the resolved
/// model tells whether {model} is another id of one that {policy} excludes.
pub async fn prepare_model(
    model: &ModelId,
    policy: &ModelPolicy,
    prepare: &ModelPreparer,
) -> Result<PreparedProvider, ConfigChangeError> {
    let rejected = || SessionOptionError::PolicyRejected(model.to_string().into()).into();
    if !policy.allows(model) {
        return Err(rejected());
    }
    let prepared = prepare(model.clone()).await?;
    if !prepared.model.allowed_by(policy) {
        return Err(rejected());
    }
    Ok(prepared)
}

/// The error a preparer reports for an id that names no model.
pub fn unresolved_model(error: ModelError) -> ConfigChangeError {
    SessionOptionError::UnresolvedModel(error.to_string().into()).into()
}

/// Fills {patch}'s model from {model}, when one is given.
pub async fn prepare_patch(
    mut patch: ConfigPatch,
    model: Option<&ModelId>,
    policy: &ModelPolicy,
    prepare: &ModelPreparer,
) -> Result<ConfigPatch, ConfigChangeError> {
    if let Some(model) = model {
        patch.model = Some(prepare_model(model, policy, prepare).await?);
    }
    Ok(patch)
}

pub async fn prepare_selection(
    selection: &ModelSelectionPatch,
    policy: &ModelPolicy,
    prepare: &ModelPreparer,
) -> Result<ConfigPatch, ConfigChangeError> {
    prepare_patch(
        ConfigPatch::from_model_selection(selection),
        selection.model_id().as_ref(),
        policy,
        prepare,
    )
    .await
}

#[cfg(test)]
mod tests {
    use makima_domain::ModelId;
    use std::sync::Arc;

    use makima_domain::ModelPolicy;
    use makima_providers::ModelInfo;
    use makima_providers::test_util::offline_registry;

    use super::{ConfigChangeError, ModelPreparer, SessionOptionError, prepare_model};
    use crate::headless::default_model_preparer;

    const ALLOWED_SPEC: &str = "anthropic/claude-sonnet-4-20250514";
    const DISALLOWED_SPEC: &str = "openai/gpt-5";
    const PROVIDER: &str = "p";
    const LISTED: &str = "model";
    const UNLISTED: &str = "model-by-its-old-id";

    #[test]
    fn prepare_model_rejects_disallowed_spec_before_preparing() {
        let policy = ModelPolicy::new(&[ALLOWED_SPEC.into()], &[]).unwrap();
        let prepare: ModelPreparer = Arc::new(|_| unreachable!());
        let result = smol::block_on(prepare_model(
            &ModelId::parse(DISALLOWED_SPEC).unwrap(),
            &policy,
            &prepare,
        ));
        assert!(matches!(
            result,
            Err(ConfigChangeError::Option(SessionOptionError::PolicyRejected(spec)))
                if *spec == *DISALLOWED_SPEC
        ));
    }

    #[test]
    fn prepare_model_rejects_another_id_of_an_excluded_model() {
        let info = ModelInfo {
            unlisted_ids: vec![UNLISTED.into()],
            ..ModelInfo::id_only(LISTED.into())
        };
        let registry = offline_registry(vec![(PROVIDER, vec![info])]);
        let prepare = default_model_preparer(Arc::new(registry));
        let policy = ModelPolicy::new(&[], &[format!("{PROVIDER}/{LISTED}")]).unwrap();
        let named = ModelId::new(PROVIDER, UNLISTED);
        assert!(matches!(
            smol::block_on(prepare_model(&named, &policy, &prepare)),
            Err(ConfigChangeError::Option(SessionOptionError::PolicyRejected(spec)))
                if *spec == *named.to_string()
        ));
        let open = ModelPolicy::default();
        assert!(smol::block_on(prepare_model(&named, &open, &prepare)).is_ok());
    }
}
