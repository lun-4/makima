use super::manager_error::ToolRootUnavailable;
use super::types::{CurrentManagedTurn, GraphLifecycle};
use super::{AgentManagerHandle, TOOL_RECONCILE_TIMEOUT};
use crate::actor::{
    ActorState, ToolFact, ToolIdleFence, ToolLifecycleTrigger, ToolMailbox, ToolTransition,
};
use crate::input_watch::WatchedGuard;
use crate::tools::{RegisteredTool, ToolActivation, ToolRegistry, ToolSource};
use crate::{ActorLifecycle, AgentActorHandle, AgentId, CancelToken, TurnOutcome};
use makima_domain::id::MakimaId;
use makima_storage::plugin_session::PluginSession;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

impl AgentManagerHandle {
    /// Let this graph's root accept opt-in tool attachments. Only the
    /// interactive TUI frontend enables this, before its root is spawned.
    pub fn enable_tool_attachments(&self) {
        self.0.tool_attachments.store(true, Ordering::Release);
    }

    pub fn bind_plugin_session(&self, session: PluginSession) {
        let old = self
            .0
            .plugin_session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(session);
        if let Some(old) = old {
            old.retire();
        }
        // A wake of the session may have waited for this.
        self.0.inputs.mark_graph();
    }

    pub fn plugin_session(&self) -> Option<PluginSession> {
        self.0
            .plugin_session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn retire_plugin_session(&self) {
        if let Some(session) = self
            .0
            .plugin_session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            session.retire();
        }
        if let Ok(root) = self.root_id() {
            self.close_tool_lifecycles(root, None);
        }
    }

    /// Change an opt-in binding for the pinned root. The host must supply
    /// the caller's validated plugin identity and revocation token.
    pub fn set_tool_attachment(
        &self,
        agent_id: AgentId,
        registry: &ToolRegistry,
        name: &str,
        plugin: &str,
        owner: &CancelToken,
        attach: bool,
    ) -> Result<(), String> {
        self.with_tool_root(agent_id, |state| {
            if owner.is_cancelled() {
                return Err("tool attachment owner is revoked".into());
            }
            let entry = registry.get(name).ok_or_else(|| format!("unknown tool: {name}"))?;
            if !matches!(&entry.source, ToolSource::Lua { plugin: registered } if registered.as_ref() == plugin)
                || entry.tool.enabled_by_default()
            {
                return Err(format!("not an opt-in tool owned by this plugin: {name}"));
            }
            if attach {
                let controller = entry.tool.has_lifecycle_controller();
                let id = if controller {
                    let mailbox = state.tool_mailboxes.get(name)
                        .ok_or("tool lifecycle controller has not committed a revision")?;
                    let revision = mailbox.revision.ok_or("tool lifecycle revision is inactive")?;
                    if !mailbox.accepts(revision) || !mailbox.entry.tool.has_lifecycle_controller()
                        || !Arc::ptr_eq(&mailbox.entry.tool, &entry.tool)
                    {
                        return Err("tool lifecycle revision is inactive".into());
                    }
                    revision
                } else {
                    MakimaId::generate()
                };
                if !state.tool_attachments.get(name).is_some_and(|current| current.matches(&entry)) {
                    state.tool_attachments.insert(name.into(), ToolActivation {
                        id,
                        entry,
                        owner: owner.clone(),
                    });
                }
            } else {
                state.tool_attachments.remove(name);
            }
            Ok(())
        })?
    }

    pub(super) fn with_tool_root<R>(
        &self,
        agent_id: AgentId,
        f: impl FnOnce(&mut ActorState) -> R,
    ) -> Result<R, ToolRootUnavailable> {
        self.with_tool_actor(agent_id, |state, _| f(state))
    }

    pub(super) fn with_tool_actor<R>(
        &self,
        agent_id: AgentId,
        f: impl FnOnce(&mut ActorState, &AgentActorHandle) -> R,
    ) -> Result<R, ToolRootUnavailable> {
        self.lock_tool_actor(agent_id, |state, actor| f(state, actor))
    }

    /// Only a write through the guard tells the watchers of the actor.
    fn lock_tool_actor<R>(
        &self,
        agent_id: AgentId,
        f: impl FnOnce(&mut WatchedGuard<'_, ActorState>, &AgentActorHandle) -> R,
    ) -> Result<R, ToolRootUnavailable> {
        if !self.0.tool_attachments.load(Ordering::Acquire) {
            return Err(ToolRootUnavailable);
        }
        // Same lock order as root idle reservation. Snapshot/mutation share
        // the actor state lock with close and future retirement fences.
        let graph = self.lock_graph();
        if graph.shutting_down || graph.root_id != Some(agent_id) {
            return Err(ToolRootUnavailable);
        }
        let node = graph.nodes.get(&agent_id).ok_or(ToolRootUnavailable)?;
        if node.lifecycle != GraphLifecycle::Live {
            return Err(ToolRootUnavailable);
        }
        let actor = node.actor.as_ref().ok_or(ToolRootUnavailable)?;
        let mut state = actor
            .inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if state.lifecycle != ActorLifecycle::Open {
            return Err(ToolRootUnavailable);
        }
        Ok(f(&mut state, actor))
    }

    pub(crate) fn tool_attachments(
        &self,
        agent_id: AgentId,
        candidates: &[(RegisteredTool, serde_json::Value)],
    ) -> HashMap<String, ToolActivation> {
        self.with_tool_root(agent_id, |state| {
            state
                .tool_attachments
                .retain(|_, activation| !activation.owner.is_cancelled());
            candidates
                .iter()
                .filter_map(|(entry, _)| {
                    let name = entry.name();
                    let activation = state.tool_attachments.get(name)?;
                    (activation.matches(entry)
                        && state.tool_mailboxes.get(name).is_none_or(|mailbox| {
                            mailbox.accepts(activation.id)
                                && mailbox
                                    .facts
                                    .iter()
                                    .all(|fact| matches!(fact, ToolFact::Exposed { .. }))
                        }))
                    .then(|| (name.to_owned(), activation.clone()))
                })
                .collect()
        })
        .unwrap_or_default()
    }

    pub(crate) fn has_tool_activation(
        &self,
        turn: &CurrentManagedTurn,
        name: &str,
        activation: MakimaId,
        registry: &ToolRegistry,
    ) -> bool {
        self.validate_active(turn).is_ok()
            && self
                .with_tool_root(turn.agent_id(), |state| {
                    state.tool_attachments.get(name).is_some_and(|current| {
                        current.id == activation
                            && !current.owner.is_cancelled()
                            && registry.is_current(&current.entry)
                            && state
                                .tool_mailboxes
                                .get(name)
                                .is_none_or(|mailbox| mailbox.accepts(activation))
                    })
                })
                .unwrap_or(false)
    }

    /// Close exposure while the owner reduces the facts that precede this cut.
    /// No actor or graph lock is held by the returned reservation.
    pub fn begin_tool_transition(
        &self,
        agent_id: AgentId,
        entry: RegisteredTool,
        owner: &CancelToken,
    ) -> Result<ToolTransition, String> {
        self.with_tool_actor(agent_id, |state, actor| {
            if owner.is_cancelled() || !entry.tool.has_lifecycle_controller() {
                return Err("tool lifecycle controller is unavailable".into());
            }
            let name = entry.name().to_owned();
            let mailbox = state
                .tool_mailboxes
                .entry(name)
                .or_insert_with(|| ToolMailbox::new(entry.clone(), owner.clone()));
            if mailbox.owner.is_cancelled() {
                *mailbox = ToolMailbox::new(entry.clone(), owner.clone());
            }
            if !Arc::ptr_eq(&mailbox.entry.tool, &entry.tool) || mailbox.reservation.is_some() {
                return Err("tool lifecycle transition is busy".into());
            }
            let reservation = MakimaId::generate();
            mailbox.reservation = Some(reservation);
            mailbox.nudged = mailbox.faulted;
            Ok(ToolTransition {
                reservation,
                facts: mailbox.facts.drain(..).collect(),
                latest: state.latest.as_ref().map(TurnOutcome::turn_id),
                plan: state
                    .policy
                    .as_ref()
                    .is_some_and(|config| matches!(config.mode, crate::AgentMode::Plan(_))),
                faulted: mailbox.faulted,
                closing: mailbox.closing,
                policy_generation: state.policy_generation,
                history_epoch: actor.history_epoch(),
            })
        })?
    }

    pub fn finish_tool_transition(
        &self,
        agent_id: AgentId,
        name: &str,
        transition: &ToolTransition,
        active: Option<(MakimaId, MakimaId)>,
    ) -> Result<Option<ToolIdleFence>, String> {
        self.with_tool_actor(agent_id, |state, actor| {
            let mailbox = state
                .tool_mailboxes
                .get_mut(name)
                .ok_or("tool lifecycle was closed")?;
            if mailbox.reservation != Some(transition.reservation) || mailbox.owner.is_cancelled() {
                return Err("tool lifecycle transition is stale".into());
            }
            mailbox.reservation = None;
            let previous = mailbox.revision;
            mailbox.revision = active.map(|(revision, _)| revision);
            mailbox.scope = active.map(|(_, scope)| scope);
            mailbox.open = active.is_some()
                && !mailbox.closing
                && !mailbox.faulted
                && !mailbox
                    .facts
                    .iter()
                    .any(|fact| matches!(fact, ToolFact::Stopped { .. }));
            if previous != mailbox.revision {
                mailbox.idle_notified = None;
            }
            if let Some(activation) = state.tool_attachments.get_mut(name) {
                if let Some(revision) = mailbox.revision {
                    activation.id = revision;
                } else {
                    state.tool_attachments.remove(name);
                }
            }
            Ok(active
                .filter(|_| {
                    state.policy_generation == transition.policy_generation
                        && actor.history_epoch() == transition.history_epoch
                })
                .map(|(revision, _)| ToolIdleFence {
                    name: name.into(),
                    revision,
                    policy_generation: transition.policy_generation,
                    history_epoch: transition.history_epoch,
                }))
        })?
    }

    pub fn abandon_tool_transition(
        &self,
        agent_id: AgentId,
        name: &str,
        transition: &ToolTransition,
    ) {
        if let Err(error) = self.with_tool_root(agent_id, |state| {
            if let Some(mailbox) = state.tool_mailboxes.get_mut(name)
                && mailbox.reservation == Some(transition.reservation)
            {
                mailbox.reservation = None;
                mailbox.open = false;
                mailbox.faulted = true;
                state.tool_attachments.remove(name);
            }
        }) {
            tracing::debug!(%agent_id, tool = name, %error, "abandoned tool transition has no actor to record it");
        }
    }

    /// Select and acknowledge notifications under the actor lock.
    /// An idle attempt belongs to one exact settled turn, not an idle event.
    /// Without any the actor does not count as changed, so its watchers can
    /// ask on every change.
    pub fn tool_lifecycle_notifications(
        &self,
        agent_id: AgentId,
        idle: bool,
    ) -> Vec<(RegisteredTool, ToolLifecycleTrigger)> {
        self.lock_tool_actor(agent_id, |state, actor| {
            let idle = idle
                && !state.tool_mailboxes.is_empty()
                && state.tool_wake_ready(&actor.inner.queue);
            let settled = state
                .latest
                .as_ref()
                .filter(|_| idle)
                .map(TurnOutcome::turn_id);
            if state
                .tool_mailboxes
                .values()
                .all(|mailbox| mailbox.due(settled).is_none())
            {
                return Vec::new();
            }
            state
                .tool_mailboxes
                .values_mut()
                .filter_map(|mailbox| {
                    let trigger = mailbox.due(settled)?;
                    mailbox.notified(trigger, settled);
                    Some((mailbox.entry.clone(), trigger))
                })
                .collect()
        })
        .unwrap_or_default()
    }

    /// Cut off admission and observation of late retirements before a graceful
    /// drain. When reloading one plugin, leave other controllers untouched.
    pub fn close_tool_lifecycles(
        &self,
        agent_id: AgentId,
        plugin: Option<&str>,
    ) -> Vec<RegisteredTool> {
        self.with_tool_root(agent_id, |state| {
            let mut controllers = Vec::new();
            for (name, mailbox) in &mut state.tool_mailboxes {
                if plugin.is_some_and(|owner| !matches!(&mailbox.entry.source, ToolSource::Lua { plugin } if plugin.as_ref() == owner)) {
                    continue;
                }
                state.tool_attachments.remove(name);
                mailbox.open = false;
                mailbox.closing = true;
                if !mailbox.owner.is_cancelled() {
                    controllers.push(mailbox.entry.clone());
                }
            }
            controllers
        }).unwrap_or_default()
    }

    pub fn fail_tool_lifecycle(&self, agent_id: AgentId, entry: &RegisteredTool) {
        if let Err(error) = self.with_tool_root(agent_id, |state| {
            if let Some(mailbox) = state.tool_mailboxes.get_mut(entry.name())
                && Arc::ptr_eq(&mailbox.entry.tool, &entry.tool)
            {
                mailbox.open = false;
                mailbox.faulted = true;
                state.tool_attachments.remove(entry.name());
            }
        }) {
            tracing::debug!(%agent_id, tool = entry.name(), %error, "tool lifecycle failure has no actor to record it");
        }
    }

    pub(crate) async fn reconcile_request_tools(&self, turn: &CurrentManagedTurn) {
        let entries: Vec<_> = self
            .with_tool_root(turn.agent_id(), |state| {
                state
                    .tool_mailboxes
                    .values()
                    .filter(|mailbox| {
                        !mailbox.closing
                            && !mailbox.faulted
                            && !mailbox.owner.is_cancelled()
                            && (mailbox
                                .facts
                                .iter()
                                .any(|fact| !matches!(fact, ToolFact::Exposed { .. }))
                                || mailbox.reservation.is_some())
                    })
                    .map(|mailbox| mailbox.entry.clone())
                    .collect()
            })
            .unwrap_or_default();
        if entries.is_empty() {
            return;
        }
        let Ok(root) = self.lookup(turn.agent_id()) else {
            return;
        };
        for entry in entries {
            if let Err(error) = futures_lite::future::or(
                entry
                    .tool
                    .reconcile(root.clone(), ToolLifecycleTrigger::Request),
                async {
                    smol::Timer::after(TOOL_RECONCILE_TIMEOUT).await;
                    Err("tool lifecycle controller timed out".into())
                },
            )
            .await
            {
                tracing::warn!(tool = entry.name(), %error, "failed to reconcile conditional tool");
                self.fail_tool_lifecycle(turn.agent_id(), &entry);
            }
        }
    }
}
