use super::LuaSession;
use super::{
    LuaActorBackend, LuaAgent, RestoredSession, SessionBlueprint, agent_params,
    relay_session_events_scoped,
};
use crate::agent_errors::AgentApiError;
use crate::api::util::ctx::{AgentContext, LuaCtx};
use makima_agent::actor::ConfigChange;
use makima_agent::config_change::ConfigChangeTicket;
use makima_agent::context::root_context;
use makima_agent::manager::{ManagerError, ReactivationError, ResidentAgent};
use makima_agent::{AgentEvent, AgentId, AgentManagerHandle, AgentRef, WakeError};
use makima_storage::checkpoint::{CheckpointClaim, CheckpointPublication};
use mlua::Lua;
use std::sync::{Arc, Mutex, Weak};
use tracing::warn;

#[derive(Clone)]
pub(super) struct InvocationGuard {
    pub(super) task: Weak<Mutex<crate::runtime::TaskCell>>,
    pub(super) plugin: Option<(Arc<str>, Arc<crate::orchestration::PluginAuthority>)>,
}

impl InvocationGuard {
    pub(super) fn capture(lua: &Lua) -> Result<Self, String> {
        let task = lua
            .app_data_ref::<crate::runtime::TaskHandle>()
            .map(|task| Arc::clone(&task))
            .ok_or(AgentApiError::NoTaskAuthority)?;
        let plugin = crate::runtime::current_plugin(lua).map(|(plugin, _)| {
            let owner = crate::orchestration::plugin_authority(lua, plugin.clone());
            (plugin, owner)
        });
        let guard = Self {
            task: Arc::downgrade(&task),
            plugin,
        };
        guard.validate(lua)?;
        Ok(guard)
    }

    pub(super) fn claim<T>(
        &self,
        owner: Option<&crate::orchestration::PluginAuthority>,
        effect: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        let task = self
            .task
            .upgrade()
            .ok_or(AgentApiError::InvocationExpired)?;
        let effect = || {
            let cell = crate::runtime::lock_cell(&task);
            if !cell.is_live() {
                return Err(AgentApiError::InvocationExpired.into());
            }
            effect()
        };
        match &self.plugin {
            Some((_, caller)) => caller.claim_effect_with(owner, effect),
            None => match owner {
                Some(owner) => owner.claim_effect(effect),
                None => effect(),
            },
        }
    }

    pub(super) fn validate(&self, lua: &Lua) -> Result<(), String> {
        self.check(lua, crate::runtime::TaskCell::is_live)
    }

    /// Whether the invocation may take the result of a call it made. A cancelled
    /// one still may, to clean up: the call hands back what it did until then.
    pub(super) fn validate_result(&self, lua: &Lua) -> Result<(), String> {
        self.check(lua, |cell| cell.scope_alive)
    }

    fn check(
        &self,
        lua: &Lua,
        valid: impl FnOnce(&crate::runtime::TaskCell) -> bool,
    ) -> Result<(), String> {
        let task = self
            .task
            .upgrade()
            .ok_or(AgentApiError::InvocationExpired)?;
        {
            let cell = crate::runtime::lock_cell(&task);
            if !valid(&cell) {
                return Err(AgentApiError::InvocationExpired.into());
            }
        }
        if !crate::runtime::same_invocation(lua, &task) {
            return Err("context belongs to another invocation".into());
        }
        if let Some((plugin, owner)) = &self.plugin
            && !Arc::ptr_eq(
                owner,
                &crate::orchestration::plugin_authority(lua, plugin.clone()),
            )
        {
            return Err("session plugin generation expired".into());
        }
        Ok(())
    }
}

pub(super) async fn ensure_agent_resident(
    lua: &Lua,
    ctx: &LuaCtx,
    agent: &LuaAgent,
) -> Result<(), String> {
    super::handles::authorize_agent(lua, ctx, agent)?;
    if agent.manager.is_live(agent.id) {
        return Ok(());
    }
    activate_agent(lua, ctx, agent.manager.clone(), agent.id).await?;
    super::handles::authorize_agent(lua, ctx, agent)?;
    Ok(())
}

pub(super) async fn activate_agent(
    lua: &Lua,
    ctx: &LuaCtx,
    manager: AgentManagerHandle,
    agent_id: AgentId,
) -> Result<(), String> {
    activate_agent_with_guard(
        lua,
        ctx,
        manager,
        agent_id,
        Some(InvocationGuard::capture(lua)?),
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn reactivate_agent(
    lua: &Lua,
    manager: AgentManagerHandle,
    agent_id: AgentId,
) -> Result<(), WakeError> {
    let services =
        crate::orchestration::services(lua).ok_or(WakeError::ReactivatorUnavailable(agent_id))?;
    let template = services
        .template(&manager.root()?)
        .map_err(|error| ManagerError::from(ReactivationError::Initialization(error)))?;
    let context = LuaCtx::handler(&template);
    activate_agent_with_guard(lua, &context, manager, agent_id, None)
        .await
        .map_err(WakeError::from)
}

pub(super) async fn activate_agent_with_guard(
    lua: &Lua,
    ctx: &LuaCtx,
    manager: AgentManagerHandle,
    agent_id: AgentId,
    guard: Option<InvocationGuard>,
) -> Result<(), ManagerError> {
    let activation_ctx = ctx.clone();
    let activation_manager = manager.clone();
    let activation_lua = lua.clone();
    let activation_journal = manager.journal();
    manager
        .ensure_resident_with(agent_id, |input| async move {
            let lua = activation_lua;
            let services = crate::orchestration::services(&lua).ok_or_else(|| {
                ReactivationError::Initialization("agent host is unavailable".into())
            })?;
            let root = activation_manager
                .root()
                .map_err(|error| ReactivationError::Initialization(error.to_string()))?;
            let mut template = services
                .template(&root)
                .map_err(ReactivationError::Initialization)?;
            template.root_context = root_context(&root.state_access())
                .map_err(|error| ReactivationError::Initialization(error.to_string()))?;
            let context = AgentContext::from(&template);
            let owner = input
                .record
                .spec
                .as_ref()
                .and_then(|spec| spec.plugin.as_deref())
                .map(Arc::<str>::from);
            let authority = owner
                .as_ref()
                .map(|plugin| crate::orchestration::plugin_authority(&lua, plugin.clone()));
            let snapshot = activation_journal.snapshot();
            let view = snapshot
                .fold()
                .map_err(|error| ReactivationError::Initialization(error.to_string()))?;
            let prepared = super::reactivation::prepare(
                &lua,
                &input.record,
                input.config.as_ref(),
                context,
                &view,
            )
            .await?;
            if let Some(guard) = &guard {
                guard
                    .validate(&lua)
                    .map_err(ReactivationError::Initialization)?;
            }
            if let Some((plugin, authority)) = owner.as_ref().zip(authority.as_ref())
                && (!authority.is_alive()
                    || !Arc::ptr_eq(
                        authority,
                        &crate::orchestration::plugin_authority(&lua, plugin.clone()),
                    ))
            {
                return Err(ReactivationError::Initialization(
                    AgentApiError::InvocationExpired.message().into(),
                ));
            }
            let super::reactivation::PreparedReactivation {
                options,
                tools,
                child,
                config,
                template,
                context,
                commit,
                warning,
                frozen,
            } = prepared;
            let params = agent_params(
                &context,
                input.record.id,
                child.model,
                child.provider,
                options.audience,
            );
            let (state, cancel_slot, sub_rx) = SessionBlueprint {
                options,
                tools,
                opts: child.opts,
                mcp: template.mcp.clone(),
                commit,
                frozen,
                ui_id: input.record.transcript_key.clone(),
                parent_event_tx: context.event_tx.clone(),
                parent_agent_id: input.record.parent,
            }
            .into_state(
                &lua,
                Some(RestoredSession {
                    template: template.clone(),
                    params,
                    history: input.history,
                }),
            );
            let backend = LuaActorBackend::new(
                state.clone(),
                context.offload.clone(),
                Some(services.clone()),
            );
            Ok(ResidentAgent {
                backend: Box::new(backend),
                config,
                shared_messages: None,
                start: None,
                initialize: Some(Box::new(move |initialization| {
                    Box::pin(async move {
                        if let Some(guard) = &guard {
                            guard
                                .validate(&lua)
                                .map_err(ReactivationError::Initialization)?;
                        }
                        initialization
                            .configure_parent_delivery(state.auto_deliver && !state.silent)
                            .map_err(|error| {
                                ReactivationError::Initialization(error.to_string())
                            })?;
                        let session = LuaSession {
                            agent_id: initialization.agent.id(),
                            actor: Arc::new(initialization.actor.clone()),
                            state: state.clone(),
                            agent: initialization.agent.clone(),
                            incarnation: initialization.incarnation.clone(),
                            services: Some(services.clone()),
                        };
                        let install = || {
                            let current = crate::orchestration::services(&lua)
                                .ok_or("agent host is unavailable")?;
                            if !Arc::ptr_eq(&services, &current) {
                                return Err("agent host changed during activation".into());
                            }
                            services.validate_target(&session.agent)?;
                            session
                                .agent
                                .manager()
                                .validate_incarnation(&session.incarnation)
                                .map_err(|error| error.to_string())?;
                            services.register_child_activation(
                                crate::orchestration::TrustedTarget {
                                    target: session.agent.clone(),
                                    template,
                                },
                                state.ui_id.clone(),
                                &session.actor,
                                &session.incarnation,
                            )?;
                            Ok(())
                        };
                        match &guard {
                            Some(guard) => guard.claim(authority.as_deref(), install),
                            None => match authority.as_deref() {
                                Some(owner) => owner.claim_effect(install),
                                None => install(),
                            },
                        }
                        .map_err(ReactivationError::Initialization)?;
                        let publication = CheckpointPublication::default();
                        let claim = activation_ctx
                            .publication_claim(&lua, &publication)
                            .map_err(ReactivationError::Initialization)?;
                        let owner_registration = authority
                            .as_ref()
                            .map(|owner| owner.register_publication(&publication));
                        let actor = session.actor.as_ref().clone();
                        let target = session.agent.clone();
                        let incarnation = session.incarnation.clone();
                        cancel_slot.bind(&actor);
                        let retirement = super::handles::session_retirement(&lua, &session);
                        let retain = || {
                            super::handles::retain_session(&lua, session, owner);
                            Ok(retirement)
                        };
                        let cleanup = match &guard {
                            Some(guard) => guard.claim(authority.as_deref(), retain),
                            None => match authority.as_deref() {
                                Some(owner) => owner.claim_effect(retain),
                                None => retain(),
                            },
                        }
                        .map_err(ReactivationError::Initialization)?;
                        let mut cleanup = RetainedSessionCleanup(Some(cleanup));
                        smol::spawn(relay_session_events_scoped(
                            sub_rx,
                            state.parent_event_tx.clone(),
                            state.subagent_info.clone(),
                            None,
                            state.silent,
                            Some(Arc::downgrade(&state)),
                        ))
                        .detach();
                        initialization
                            .finish_with(async move {
                                let result = async {
                                    if warning.is_some() {
                                        let ticket = ConfigChangeTicket::reserve_for_actor(
                                            actor,
                                            publication,
                                            move |publication| {
                                                target
                                                    .manager()
                                                    .validate_activation(&incarnation)?;
                                                services
                                                    .reserve_config_mutation(&target, publication)
                                            },
                                        )
                                        .map_err(|error| {
                                            ReactivationError::Initialization(error.to_string())
                                        })?;
                                        ticket
                                            .commit(async move |_, config| {
                                                let guarded: CheckpointClaim =
                                                    Arc::new(move |publication| {
                                                        let _registration = &owner_registration;
                                                        claim(publication)
                                                    });
                                                Ok((
                                                    guarded,
                                                    ConfigChange::Mode {
                                                        mode: config.mode.clone(),
                                                        mode_def: config.mode_def.clone(),
                                                    },
                                                ))
                                            })
                                            .await
                                            .map_err(|error| {
                                                ReactivationError::Initialization(error.to_string())
                                            })?;
                                    }
                                    if let Some(message) = warning {
                                        let _ = state
                                            .parent_event_tx
                                            .send(AgentEvent::ControlError { message });
                                    }
                                    Ok(())
                                }
                                .await;
                                if result.is_ok() {
                                    cleanup.0.take();
                                }
                                result
                            })
                            .await
                    })
                })),
            })
        })
        .await?;
    Ok(())
}

pub(crate) async fn wake_restored_children(lua: &Lua, root: AgentRef) {
    let manager = root.manager();
    let result = async {
        let services = crate::orchestration::services(lua).ok_or("agent host is unavailable")?;
        let template = services.template(&root)?;
        let context = LuaCtx::handler(&template);
        let view = manager
            .journal()
            .snapshot()
            .fold()
            .map_err(|error| error.to_string())?;
        let mut children: Vec<_> = view
            .agents
            .values()
            .filter(|record| {
                record.parent.is_some()
                    && view
                        .scopes
                        .get(&Some(record.id))
                        .is_some_and(|scope| scope.has_restorable_work())
            })
            .collect();
        children.sort_by_key(|record| record.depth);
        for child in children {
            if manager.is_live(child.id) {
                continue;
            }
            tracing::info!(agent_id = %child.id, root_id = %root.id(), "activating restored child admissions");
            match activate_agent_with_guard(lua, &context, manager.clone(), child.id, None).await {
                Ok(()) => tracing::info!(agent_id = %child.id, "restored child admissions activated"),
                Err(error) => {
                    warn!(agent_id = %child.id, %error, "restored child activation failed");
                    if let Err(error) = manager.fail_restored_turns(child.id, error.to_string()).await {
                        warn!(agent_id = %child.id, %error, "failed to terminalize restored child admissions");
                    }
                }
            }
        }
        Ok::<_, String>(())
    }
    .await;
    if let Err(error) = result {
        warn!(%error, "failed to wake restored child admissions");
    }
}

pub(super) struct RetainedSessionCleanup<F: FnOnce()>(pub(super) Option<F>);

impl<F: FnOnce()> Drop for RetainedSessionCleanup<F> {
    fn drop(&mut self) {
        if let Some(cleanup) = self.0.take() {
            cleanup();
        }
    }
}
