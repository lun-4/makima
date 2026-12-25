//! The frontend's views on their way to plugins. They cross with agent ids,
//! and the worker finds the live agents again and fires the change events.

use std::mem;
use std::sync::Arc;

use makima_agent::{AgentId, AgentManagerHandle, AgentRef};
use makima_protocol::session::Handover;
use makima_protocol::view;
use serde::Serialize;
use serde_json::Value;

use super::branches::Branches;
use super::convert::{session_view, wire_agent_view, wire_session_view};
use crate::tool_calls::ToolCalls;
use crate::{
    AGENT_VIEW_CHANGED, AgentView, AgentViewEntry, DaemonStatus, DaemonView, EventHandle,
    SESSION_VIEW_CHANGED, SessionView, ViewSnapshot,
};

/// One session as the frontend shows it, with its chats. The worker fills in
/// the git branch, and whether a daemon has its session.
#[derive(Clone)]
pub struct FrontendSession {
    pub view: Arc<SessionView>,
    pub agents: Vec<Arc<AgentView>>,
}

pub(super) fn encode_views(sessions: Vec<FrontendSession>) -> view::ViewSnapshot {
    let mut views = view::ViewSnapshot::default();
    for FrontendSession { view, agents } in sessions {
        views
            .sessions
            .push(wire_session_view(Arc::unwrap_or_clone(view)));
        views.agents.extend(
            agents
                .into_iter()
                .filter_map(|agent| wire_agent_view(Arc::unwrap_or_clone(agent))),
        );
    }
    views
}

pub(super) fn decode_views(views: view::ViewSnapshot) -> Vec<FrontendSession> {
    let view::ViewSnapshot {
        sessions,
        mut agents,
    } = views;
    sessions
        .into_iter()
        .map(|view| FrontendSession {
            agents: agents
                .extract_if(.., |agent| agent.session_id == view.session_id)
                .map(|agent| Arc::new(agent.into()))
                .collect(),
            view: Arc::new(session_view(view)),
        })
        .collect()
}

/// What the worker knows by itself, whichever client the views are from.
pub(super) struct OwnFacts<'a> {
    pub(super) branches: &'a Branches,
    /// Of the worker's own sessions. The others are as the client says.
    pub(super) handover: Option<Arc<Handover>>,
}

impl OwnFacts<'_> {
    fn fill(&self, view: &mut SessionView, is_own: bool) {
        view.branch = self.branches.of(&view.cwd).map(str::to_owned);
        if let Some(handover) = self.handover.as_deref().filter(|_| is_own) {
            view.daemon = daemon_view(handover);
        }
    }
}

fn daemon_view(handover: &Handover) -> Option<DaemonView> {
    let (status, waiting_for) = match handover {
        Handover::None => return None,
        Handover::Pending { waiting_for } => (DaemonStatus::Pending, waiting_for.clone()),
        Handover::Done => (DaemonStatus::Attached, Vec::new()),
    };
    Some(DaemonView {
        status,
        waiting_for,
    })
}

/// The views plugins see now, to tell which of the next ones changed.
#[derive(Default)]
pub(super) struct ViewPublisher {
    sessions: Vec<PublishedSession>,
}

struct PublishedSession {
    view: Arc<SessionView>,
    /// Whose agents `agents` are, `None` for a session that never opened.
    manager: Option<AgentManagerHandle>,
    agents: Vec<AgentViewEntry>,
}

struct ViewEvent {
    event: &'static str,
    agent: Option<AgentRef>,
    data: Value,
}

impl ViewPublisher {
    pub(super) fn publish(
        &mut self,
        host: &EventHandle,
        sessions: Vec<FrontendSession>,
        calls: &ToolCalls,
        facts: &OwnFacts<'_>,
    ) {
        let mut events = Vec::new();
        for gone in self.sessions.extract_if(.., |published| {
            sessions
                .iter()
                .all(|session| session.view.session_id != published.view.session_id)
        }) {
            events.extend(session_closed_events(gone));
        }
        let mut known = mem::take(&mut self.sessions);
        for session in sessions {
            let previous = known
                .iter()
                .position(|known| known.view.session_id == session.view.session_id)
                .map(|index| known.swap_remove(index));
            let manager = calls.root(&session.view.session_id).map(AgentRef::manager);
            self.sessions.push(PublishedSession::update(
                previous,
                session,
                manager,
                facts,
                &mut events,
            ));
        }
        self.announce(host, events);
    }

    /// Publishes the sessions again of which {facts} say something else now.
    pub(super) fn update_facts(&mut self, host: &EventHandle, facts: &OwnFacts<'_>) {
        let mut events = Vec::new();
        for PublishedSession { view, manager, .. } in &mut self.sessions {
            let before = Arc::clone(view);
            facts.fill(Arc::make_mut(view), manager.is_some());
            if *view == before {
                continue;
            }
            events.extend(view_event(SESSION_VIEW_CHANGED, None, &**view));
        }
        if !events.is_empty() {
            self.announce(host, events);
        }
    }

    pub(super) fn focused(&self) -> Option<&str> {
        self.sessions
            .iter()
            .find(|session| session.view.focused)
            .map(|session| session.view.session_id.as_str())
    }

    /// The agent whose chat the client shows, with its session.
    pub(super) fn selected(&self) -> Option<(&str, AgentId)> {
        let session = self.sessions.iter().find(|session| session.view.focused)?;
        let agent = session.view.active_agent.as_ref()?.parse().ok()?;
        Some((&session.view.session_id, agent))
    }

    /// The events fire after the snapshot is out, so a handler reads the new
    /// views.
    fn announce(&self, host: &EventHandle, events: Vec<ViewEvent>) {
        host.publish_views(self.snapshot());
        for ViewEvent { event, agent, data } in events {
            match agent {
                Some(agent) => host.fire_agent_autocmd(event, agent, data),
                None => host.fire_autocmd(event, data),
            }
        }
    }

    fn snapshot(&self) -> ViewSnapshot {
        ViewSnapshot {
            sessions: self
                .sessions
                .iter()
                .map(|session| Arc::clone(&session.view))
                .collect(),
            agents: self
                .sessions
                .iter()
                .flat_map(|session| session.agents.iter().cloned())
                .collect(),
        }
    }
}

impl PublishedSession {
    /// {next} in place of {previous}, queueing the event of every view that
    /// is new or differs. An agent {next} shows for the first time is left
    /// out when its id no longer resolves.
    fn update(
        previous: Option<Self>,
        next: FrontendSession,
        manager: Option<AgentManagerHandle>,
        facts: &OwnFacts<'_>,
        events: &mut Vec<ViewEvent>,
    ) -> Self {
        let FrontendSession {
            mut view,
            agents: shown,
        } = next;
        facts.fill(Arc::make_mut(&mut view), manager.is_some());
        if previous
            .as_ref()
            .is_none_or(|previous| previous.view != view)
        {
            events.extend(view_event(SESSION_VIEW_CHANGED, None, &*view));
        }
        // Plugins need references to the new agents of a session that was
        // opened again, even where the views stayed the same.
        let known_manager = previous
            .as_ref()
            .and_then(|previous| previous.manager.as_ref());
        let taken_over = known_manager
            .zip(manager.as_ref())
            .is_some_and(|(known, manager)| !known.same_manager(manager));
        let mut known = previous.map_or_else(Vec::new, |previous| previous.agents);
        let mut agents = Vec::with_capacity(shown.len());
        for view in shown {
            let entry = known
                .iter()
                .position(|known| known.view.agent == view.agent)
                .map(|index| known.remove(index));
            let live = (taken_over || entry.is_none())
                .then(|| lookup(manager.as_ref()?, &view.agent))
                .flatten();
            let (agent, changed) = match (live, entry) {
                (Some(live), _) => (live, true),
                (None, Some(entry)) => {
                    let changed = entry.view != view;
                    (entry.agent, changed)
                }
                (None, None) => {
                    tracing::debug!(agent = %view.agent, "view of an unknown agent dropped");
                    continue;
                }
            };
            if changed {
                events.extend(view_event(AGENT_VIEW_CHANGED, Some(agent.clone()), &*view));
            }
            agents.push(AgentViewEntry { view, agent });
        }
        events.extend(known.into_iter().filter_map(agent_closed_event));
        Self {
            view,
            manager,
            agents,
        }
    }
}

fn lookup(manager: &AgentManagerHandle, agent: &str) -> Option<AgentRef> {
    manager.lookup(agent.parse::<AgentId>().ok()?).ok()
}

/// The last event of a chat that went away, after which its reference is
/// dropped.
fn agent_closed_event(entry: AgentViewEntry) -> Option<ViewEvent> {
    let AgentViewEntry { view, agent } = entry;
    let view = AgentView {
        closed: true,
        ..Arc::unwrap_or_clone(view)
    };
    view_event(AGENT_VIEW_CHANGED, Some(agent), &view)
}

/// A session that went away closes its chats, then itself.
fn session_closed_events(session: PublishedSession) -> impl Iterator<Item = ViewEvent> {
    let view = SessionView {
        closed: true,
        ..Arc::unwrap_or_clone(session.view)
    };
    let closed = view_event(SESSION_VIEW_CHANGED, None, &view);
    session
        .agents
        .into_iter()
        .filter_map(agent_closed_event)
        .chain(closed)
}

fn view_event(
    event: &'static str,
    agent: Option<AgentRef>,
    view: &impl Serialize,
) -> Option<ViewEvent> {
    match serde_json::to_value(view) {
        Ok(data) => Some(ViewEvent { event, agent, data }),
        Err(error) => {
            tracing::warn!(event, %error, "view does not serialize");
            None
        }
    }
}
