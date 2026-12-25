//! The calls that run, for a client that has only their events.

use makima_domain::id::AgentId;

use super::{CallRef, CallStatus, CallView};
use crate::types::AgentEvent;

#[derive(Clone)]
pub struct RunningCall {
    pub call: CallRef,
    /// `None` for the root agent.
    pub agent: Option<AgentId>,
    pub view: CallView,
    /// Goes on after its turn.
    pub is_moved: bool,
}

/// In the order in which they were made. It tells what the calls look like that
/// no history or record knows the end of yet.
#[derive(Clone, Default)]
pub struct RunningCalls(Vec<RunningCall>);

impl RunningCalls {
    pub fn get(&self, id: &str) -> Option<&RunningCall> {
        self.0.iter().find(|running| running.call.id == id)
    }

    /// The calls that {id} made.
    pub fn children(&self, id: &str) -> impl Iterator<Item = &RunningCall> {
        self.0
            .iter()
            .filter(move |running| running.call.parent.as_deref() == Some(id))
    }

    pub fn observe(&mut self, agent: Option<AgentId>, event: &AgentEvent) {
        match event {
            AgentEvent::ToolPending { call, name } => {
                self.forget(&call.id);
                self.make(call, agent, name);
            }
            AgentEvent::ToolStart(start) => {
                if self.get(&start.call.id).is_none() {
                    self.make(&start.call, agent, &start.tool);
                }
                self.change(&start.call, |view| {
                    view.status = CallStatus::Started;
                    view.tool = start.tool.clone();
                    view.summary.clone_from(&start.summary);
                    view.input = start.raw_input.clone().unwrap_or_default().into();
                    view.children = start.children;
                    view.header.clone_from(&start.render_header);
                    view.annotation.clone_from(&start.annotation);
                    view.output.clone_from(&start.output);
                });
            }
            AgentEvent::ToolExecutionStart { call } => {
                self.change(call, |view| view.status = CallStatus::Executing);
            }
            AgentEvent::LiveToolBuf { call, body } => {
                self.change(call, |view| view.body = Some(body.clone()));
            }
            AgentEvent::ToolBodyCleared { call } => self.change(call, |view| view.body = None),
            AgentEvent::ToolHeaderSnapshot {
                call,
                snapshot,
                agent,
                ..
            } => self.change(call, |view| {
                view.header = Some(snapshot.clone());
                if agent.is_some() {
                    view.agent.clone_from(agent);
                }
            }),
            AgentEvent::ToolAgentLink { call, agent } => {
                self.change(call, |view| view.agent = Some(agent.clone()));
            }
            AgentEvent::ToolMoved { call, .. } => {
                for running in &mut self.0 {
                    running.is_moved |= running.call.root == call.root;
                }
            }
            AgentEvent::ToolDone(done) => self.forget(&done.call.id),
            // What a turn left behind without an end does not run either.
            AgentEvent::TurnOutcome(_) => self
                .0
                .retain(|running| running.is_moved || running.agent != agent),
            _ => {}
        }
    }

    fn make(&mut self, call: &CallRef, agent: Option<AgentId>, tool: &str) {
        let is_moved = self
            .0
            .iter()
            .any(|running| running.is_moved && running.call.root == call.root);
        self.0.push(RunningCall {
            call: call.clone(),
            agent,
            view: CallView::new(tool.into(), String::new(), Default::default()),
            is_moved,
        });
    }

    fn change(&mut self, call: &CallRef, change: impl FnOnce(&mut CallView)) {
        if let Some(running) = self.0.iter_mut().find(|running| running.call.id == call.id) {
            change(&mut running.view);
        }
    }

    /// With all it made: it ends what still runs under it.
    fn forget(&mut self, id: &str) {
        let mut gone = vec![id.to_owned()];
        while let Some(id) = gone.pop() {
            gone.extend(self.children(&id).map(|child| child.call.id.clone()));
            self.0.retain(|running| running.call.id != id);
        }
    }
}
