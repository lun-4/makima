use makima_domain::LockExt;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

use crate::{AgentId, cancel::PublicationGuard};
use makima_storage::checkpoint::CheckpointPublication;
use tracing::debug;

use super::{AgentLimits, ManagerError};

#[derive(Debug)]
pub(crate) struct WorkLedger {
    limits: AgentLimits,
    state: Mutex<WorkState>,
}

#[derive(Debug, Default)]
struct WorkState {
    agents: HashMap<AgentId, WorkAgent>,
    active_agents: usize,
    active_children: HashMap<AgentId, usize>,
}

#[derive(Debug)]
struct WorkAgent {
    parent_id: Option<AgentId>,
    incarnation: u64,
    open: bool,
    frozen: bool,
    reporting: bool,
    removed: bool,
    references: usize,
    revision: u64,
    publications: Vec<Weak<PublicationGuard>>,
    /// A temporary agent's work counts as its creator's, so it takes no
    /// active-agent or child slot of its own.
    rides_on_parent: bool,
}

impl WorkAgent {
    fn set_open(&mut self, open: bool) {
        if !open {
            PublicationGuard::cancel_all(&mut self.publications);
        }
        self.open = open;
        self.frozen = false;
        self.revision += 1;
    }
}

#[derive(Clone, Debug)]
pub(crate) struct WorkAdmission {
    ledger: Arc<WorkLedger>,
    agent_id: AgentId,
    incarnation: u64,
}

/// Clones share admitted work. They cannot activate an unreserved recipient.
#[derive(Clone, Debug)]
pub(crate) struct WorkReservation {
    work: Arc<WorkHold>,
    report: Option<Box<WorkReservation>>,
    sender: Option<Arc<WorkHold>>,
}

#[derive(Debug)]
pub(crate) struct WorkIdleGuard {
    ledger: Arc<WorkLedger>,
    agent_id: AgentId,
    revision: u64,
    was_open: bool,
    committed: bool,
}

#[derive(Debug)]
struct WorkHold {
    ledger: Arc<WorkLedger>,
    agent_id: AgentId,
}

impl WorkLedger {
    pub(crate) fn new(limits: AgentLimits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            state: Mutex::new(WorkState::default()),
        })
    }

    /// Parent links are immutable; rebinding an actor preserves outstanding work.
    pub(crate) fn register(
        self: &Arc<Self>,
        agent_id: AgentId,
        parent_id: Option<AgentId>,
        incarnation: u64,
        open: bool,
    ) -> WorkAdmission {
        let mut state = self.state.lock_unpoisoned();
        let agent = state.agents.entry(agent_id).or_insert(WorkAgent {
            parent_id,
            incarnation,
            open,
            frozen: false,
            reporting: true,
            removed: false,
            references: 0,
            revision: 0,
            publications: Vec::new(),
            rides_on_parent: false,
        });
        PublicationGuard::cancel_all(&mut agent.publications);
        agent.revision += 1;
        agent.incarnation = incarnation;
        agent.open = open;
        agent.frozen = false;
        agent.removed = false;
        WorkAdmission {
            ledger: Arc::clone(self),
            agent_id,
            incarnation,
        }
    }

    /// Returns whether the ledger still tracks {agent_id}; one it already
    /// forgot has no admission left to open or close.
    pub(crate) fn set_open(&self, agent_id: AgentId, open: bool) -> bool {
        let mut state = self.state.lock_unpoisoned();
        let Some(agent) = state
            .agents
            .get_mut(&agent_id)
            .filter(|agent| !agent.removed)
        else {
            debug!(%agent_id, open, "work ledger no longer tracks agent");
            return false;
        };
        agent.set_open(open);
        true
    }

    pub(crate) fn set_open_for_incarnation(
        &self,
        agent_id: AgentId,
        incarnation: u64,
        open: bool,
    ) -> Result<(), ManagerError> {
        let mut state = self.state.lock_unpoisoned();
        let agent = state
            .agents
            .get_mut(&agent_id)
            .filter(|agent| !agent.removed)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if agent.incarnation != incarnation {
            return Err(ManagerError::StaleIncarnation(agent_id));
        }
        agent.set_open(open);
        Ok(())
    }

    pub(crate) fn is_busy(&self, agent_id: AgentId) -> bool {
        self.state
            .lock_unpoisoned()
            .agents
            .get(&agent_id)
            .is_some_and(|agent| agent.references != 0)
    }

    pub(crate) fn freeze_if_idle(
        self: &Arc<Self>,
        agent_id: AgentId,
    ) -> Result<WorkIdleGuard, ManagerError> {
        let mut state = self.state.lock_unpoisoned();
        let agent = state
            .agents
            .get_mut(&agent_id)
            .filter(|agent| !agent.removed)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        if agent.references != 0 {
            return Err(ManagerError::BusySubtree(agent_id));
        }
        if agent.frozen {
            return Err(ManagerError::NonLiveAgent(agent_id));
        }
        PublicationGuard::cancel_all(&mut agent.publications);
        let was_open = agent.open;
        agent.open = false;
        agent.frozen = true;
        agent.revision += 1;
        Ok(WorkIdleGuard {
            ledger: Arc::clone(self),
            agent_id,
            revision: agent.revision,
            was_open,
            committed: false,
        })
    }

    pub(crate) fn bind_incarnation(
        self: &Arc<Self>,
        agent_id: AgentId,
        incarnation: u64,
    ) -> Result<WorkAdmission, ManagerError> {
        self.rebind(agent_id, incarnation, None)
    }

    pub(crate) fn bind_closed_incarnation(
        self: &Arc<Self>,
        agent_id: AgentId,
        incarnation: u64,
    ) -> Result<(), ManagerError> {
        self.rebind(agent_id, incarnation, Some(false)).map(drop)
    }

    fn rebind(
        self: &Arc<Self>,
        agent_id: AgentId,
        incarnation: u64,
        open: Option<bool>,
    ) -> Result<WorkAdmission, ManagerError> {
        let mut state = self.state.lock_unpoisoned();
        let agent = state
            .agents
            .get_mut(&agent_id)
            .filter(|agent| !agent.removed)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        PublicationGuard::cancel_all(&mut agent.publications);
        agent.incarnation = incarnation;
        if let Some(open) = open {
            agent.open = open;
            agent.frozen = false;
        }
        agent.revision += 1;
        Ok(WorkAdmission {
            ledger: Arc::clone(self),
            agent_id,
            incarnation,
        })
    }

    pub(crate) fn set_reporting(
        &self,
        agent_id: AgentId,
        reporting: bool,
    ) -> Result<(), ManagerError> {
        let mut state = self.state.lock_unpoisoned();
        let agent = state
            .agents
            .get_mut(&agent_id)
            .filter(|agent| !agent.removed)
            .ok_or(ManagerError::UnknownAgent(agent_id))?;
        agent.reporting = reporting;
        Ok(())
    }

    pub(crate) fn remove(&self, agent_id: AgentId) {
        let mut state = self.state.lock_unpoisoned();
        let Some(agent) = state
            .agents
            .get_mut(&agent_id)
            .filter(|agent| !agent.removed)
        else {
            debug!(%agent_id, "work ledger already removed agent");
            return;
        };
        PublicationGuard::cancel_all(&mut agent.publications);
        agent.open = false;
        agent.removed = true;
        agent.revision += 1;
        if agent.references == 0 {
            state.agents.remove(&agent_id);
        }
    }

    /// Only restart seeding may bypass limits and closed ordinary admission.
    pub(crate) fn restore_hold(
        self: &Arc<Self>,
        agent_id: AgentId,
    ) -> Result<WorkReservation, ManagerError> {
        self.reserve(agent_id, None, true, true)
    }

    #[cfg(test)]
    pub(crate) fn active_agents(&self) -> usize {
        self.state.lock_unpoisoned().active_agents
    }

    #[cfg(test)]
    pub(crate) fn active_children(&self, parent_id: AgentId) -> usize {
        self.state
            .lock_unpoisoned()
            .active_children
            .get(&parent_id)
            .copied()
            .unwrap_or_default()
    }

    fn reserve(
        self: &Arc<Self>,
        agent_id: AgentId,
        incarnation: Option<u64>,
        reporting: bool,
        restored: bool,
    ) -> Result<WorkReservation, ManagerError> {
        let mut state = self.state.lock_unpoisoned();
        let mut chain = Vec::new();
        let mut next = Some(agent_id);
        while let Some(id) = next {
            let agent = state
                .agents
                .get(&id)
                .filter(|agent| !agent.removed)
                .ok_or(ManagerError::UnknownAgent(id))?;
            if id == agent_id
                && incarnation.is_some_and(|incarnation| incarnation != agent.incarnation)
            {
                return Err(ManagerError::StaleIncarnation(id));
            }
            if !restored && (agent.frozen || (id == agent_id && !agent.open)) {
                return Err(ManagerError::NonLiveAgent(id));
            }
            chain.push(id);
            next = if (id == agent_id && reporting) || (id != agent_id && agent.reporting) {
                agent.parent_id
            } else {
                None
            };
        }

        let mut additional_agents = 0;
        let mut additional_children = HashMap::<AgentId, usize>::new();
        for id in &chain {
            let agent = &state.agents[id];
            if agent.references == 0 && !agent.rides_on_parent {
                additional_agents += 1;
                if let Some(parent_id) = agent.parent_id {
                    *additional_children.entry(parent_id).or_default() += 1;
                }
            }
        }
        if !restored {
            if additional_agents > 0
                && state.active_agents + additional_agents > self.limits.max_active_agents
            {
                return Err(ManagerError::ActiveAgentLimit {
                    max: self.limits.max_active_agents,
                });
            }
            for (parent_id, additional) in &additional_children {
                if state
                    .active_children
                    .get(parent_id)
                    .copied()
                    .unwrap_or_default()
                    + additional
                    > self.limits.max_children_per_agent
                {
                    return Err(ManagerError::ChildLimit {
                        parent_id: *parent_id,
                        max: self.limits.max_children_per_agent,
                    });
                }
            }
        }

        state.active_agents += additional_agents;
        for (parent_id, additional) in additional_children {
            *state.active_children.entry(parent_id).or_default() += additional;
        }
        let mut reservation = None;
        for id in chain.into_iter().rev() {
            state
                .agents
                .get_mut(&id)
                .expect("validated work agent")
                .references += 1;
            reservation = Some(Box::new(WorkReservation {
                work: Arc::new(WorkHold {
                    ledger: Arc::clone(self),
                    agent_id: id,
                }),
                report: reservation,
                sender: None,
            }));
        }
        Ok(*reservation.expect("work always reserves its source"))
    }

    fn release(&self, agent_id: AgentId) {
        let mut state = self.state.lock_unpoisoned();
        let Some(agent) = state.agents.get_mut(&agent_id) else {
            return;
        };
        agent.references -= 1;
        if agent.references != 0 {
            return;
        }
        let parent_id = agent.parent_id;
        let removed = agent.removed;
        if agent.rides_on_parent {
            if removed {
                state.agents.remove(&agent_id);
            }
            return;
        }
        state.active_agents -= 1;
        if let Some(parent_id) = parent_id
            && let Some(children) = state.active_children.get_mut(&parent_id)
        {
            *children -= 1;
            if *children == 0 {
                state.active_children.remove(&parent_id);
            }
        }
        if removed {
            state.agents.remove(&agent_id);
        }
    }
}

impl WorkIdleGuard {
    pub(crate) fn commit(mut self) {
        self.committed = true;
    }
}

impl Drop for WorkIdleGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let mut state = self.ledger.state.lock_unpoisoned();
        if let Some(agent) = state.agents.get_mut(&self.agent_id)
            && agent.revision == self.revision
            && !agent.removed
        {
            agent.open = self.was_open;
            agent.frozen = false;
            agent.revision += 1;
        }
    }
}

impl WorkAdmission {
    /// Marks the agent's work as its parent's, for a temporary agent.
    pub(crate) fn ride_on_parent(&self) {
        if let Some(agent) = self
            .ledger
            .state
            .lock_unpoisoned()
            .agents
            .get_mut(&self.agent_id)
        {
            agent.rides_on_parent = true;
        }
    }

    pub(crate) fn register_publication(
        &self,
        publication: &CheckpointPublication,
    ) -> Result<Arc<PublicationGuard>, ManagerError> {
        let mut state = self.ledger.state.lock_unpoisoned();
        let agent = state
            .agents
            .get_mut(&self.agent_id)
            .filter(|agent| !agent.removed)
            .ok_or(ManagerError::UnknownAgent(self.agent_id))?;
        if agent.incarnation != self.incarnation {
            return Err(ManagerError::StaleIncarnation(self.agent_id));
        }
        if !agent.open || agent.frozen {
            return Err(ManagerError::NonLiveAgent(self.agent_id));
        }
        Ok(PublicationGuard::register(
            publication,
            &mut agent.publications,
        ))
    }

    pub(crate) fn validate_open(&self) -> Result<(), ManagerError> {
        let state = self.ledger.state.lock_unpoisoned();
        let agent = state
            .agents
            .get(&self.agent_id)
            .filter(|agent| !agent.removed)
            .ok_or(ManagerError::UnknownAgent(self.agent_id))?;
        if agent.incarnation != self.incarnation {
            return Err(ManagerError::StaleIncarnation(self.agent_id));
        }
        if !agent.open || agent.frozen {
            return Err(ManagerError::NonLiveAgent(self.agent_id));
        }
        Ok(())
    }

    pub(crate) fn set_open(&self, open: bool) -> Result<(), ManagerError> {
        self.ledger
            .set_open_for_incarnation(self.agent_id, self.incarnation, open)
    }

    pub(crate) fn set_reporting(&self, reporting: bool) -> Result<(), ManagerError> {
        let mut state = self.ledger.state.lock_unpoisoned();
        let agent = state
            .agents
            .get_mut(&self.agent_id)
            .filter(|agent| !agent.removed)
            .ok_or(ManagerError::UnknownAgent(self.agent_id))?;
        if agent.incarnation != self.incarnation {
            return Err(ManagerError::StaleIncarnation(self.agent_id));
        }
        agent.reporting = reporting;
        Ok(())
    }

    pub(crate) fn agent_id(&self) -> AgentId {
        self.agent_id
    }

    pub(crate) fn try_reserve(&self) -> Result<WorkReservation, ManagerError> {
        self.try_reserve_reporting(false)
    }

    pub(crate) fn try_reserve_reporting(
        &self,
        reporting: bool,
    ) -> Result<WorkReservation, ManagerError> {
        self.ledger
            .reserve(self.agent_id, Some(self.incarnation), reporting, false)
    }
}

impl WorkReservation {
    pub(crate) fn agent_id(&self) -> AgentId {
        self.work.agent_id
    }

    pub(crate) fn hold_only(&self) -> Self {
        Self {
            work: Arc::clone(&self.work),
            report: None,
            sender: self.sender.clone(),
        }
    }

    /// Moves the reserved recipient chain and holds the sender through delivery.
    pub(crate) fn take_report(&mut self) -> Option<Self> {
        self.report.take().map(|report| {
            let mut report = *report;
            report.sender = Some(Arc::clone(&self.work));
            report
        })
    }
}

impl Drop for WorkHold {
    fn drop(&mut self) {
        self.ledger.release(self.agent_id);
    }
}

#[cfg(test)]
mod tests;
