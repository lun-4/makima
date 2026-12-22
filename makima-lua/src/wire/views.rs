//! The frontend's views on their way to plugins. They cross with agent ids,
//! and the worker finds the live agents again and fires the change events.

use std::mem;
use std::sync::Arc;

use makima_agent::{AgentId, AgentManagerHandle, AgentRef};
use makima_protocol::view;
use serde::Serialize;
use serde_json::Value;

use super::convert::{session_view, wire_agent_view, wire_session_view};
use super::session::SessionSources;
use crate::orchestration::TrustedTarget;
use crate::provider_usage::UsageSource;
use crate::tool_calls::SessionSource;
use crate::{
    AGENT_VIEW_CHANGED, AgentView, AgentViewEntry, EventHandle, SESSION_VIEW_CHANGED, SessionView,
    ViewSnapshot,
};

/// One session as the frontend shows it, with its chats.
#[derive(Clone)]
pub struct FrontendSession {
    pub view: Arc<SessionView>,
    pub agents: Vec<Arc<AgentView>>,
    /// Knows the live agents behind the ids.
    pub manager: AgentManagerHandle,
    pub provider: UsageSource,
    /// Another number means that another runtime took the session over.
    pub runtime: u64,
}

/// What travels beside a message because it cannot be encoded while worker
/// and client share a process.
pub(super) enum Attached {
    /// The authority a keymap callback runs under.
    KeymapTarget(Box<TrustedTarget>),
    /// One per session of the views, in their order.
    ViewSources(Vec<ViewSource>),
    /// The agents and the event stream of a session being opened.
    Session(Box<SessionSource>),
    /// What a session being subscribed to is read from.
    Streams(Box<SessionSources>),
}

/// What the worker knows about a session by itself once agents run in it.
pub(super) struct ViewSource {
    manager: AgentManagerHandle,
    provider: UsageSource,
    runtime: u64,
    branch: Option<String>,
}

pub(super) fn encode_views(
    sessions: Vec<FrontendSession>,
) -> (view::ViewSnapshot, Vec<ViewSource>) {
    let mut views = view::ViewSnapshot::default();
    let mut sources = Vec::with_capacity(sessions.len());
    for FrontendSession {
        view,
        agents,
        manager,
        provider,
        runtime,
    } in sessions
    {
        let (view, branch) = wire_session_view(Arc::unwrap_or_clone(view));
        views.sessions.push(view);
        views.agents.extend(
            agents
                .into_iter()
                .filter_map(|agent| wire_agent_view(Arc::unwrap_or_clone(agent))),
        );
        sources.push(ViewSource {
            manager,
            provider,
            runtime,
            branch,
        });
    }
    (views, sources)
}

pub(super) fn decode_views(
    views: view::ViewSnapshot,
    sources: Vec<ViewSource>,
) -> Vec<FrontendSession> {
    let view::ViewSnapshot {
        sessions,
        mut agents,
    } = views;
    sessions
        .into_iter()
        .zip(sources)
        .map(
            |(
                view,
                ViewSource {
                    manager,
                    provider,
                    runtime,
                    branch,
                },
            )| FrontendSession {
                agents: agents
                    .extract_if(.., |agent| agent.session_id == view.session_id)
                    .map(|agent| Arc::new(agent.into()))
                    .collect(),
                view: Arc::new(session_view(view, branch)),
                manager,
                provider,
                runtime,
            },
        )
        .collect()
}

/// The views plugins see now, to tell which of the next ones changed.
#[derive(Default)]
pub(super) struct ViewPublisher {
    sessions: Vec<PublishedSession>,
}

struct PublishedSession {
    view: Arc<SessionView>,
    runtime: u64,
    agents: Vec<AgentViewEntry>,
}

struct ViewEvent {
    event: &'static str,
    agent: Option<AgentRef>,
    data: Value,
}

impl ViewPublisher {
    /// The events fire after the snapshot is out, so a handler reads the new
    /// views.
    pub(super) fn publish(&mut self, host: &EventHandle, sessions: Vec<FrontendSession>) {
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
            self.sessions
                .push(PublishedSession::update(previous, session, &mut events));
        }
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
    fn update(previous: Option<Self>, next: FrontendSession, events: &mut Vec<ViewEvent>) -> Self {
        let FrontendSession {
            view,
            agents: shown,
            manager,
            provider: _,
            runtime,
        } = next;
        if previous
            .as_ref()
            .is_none_or(|previous| previous.view != view)
        {
            events.extend(view_event(SESSION_VIEW_CHANGED, None, &*view));
        }
        // Plugins need references into the new runtime's graph even where the
        // views stayed the same.
        let taken_over = previous
            .as_ref()
            .is_some_and(|previous| previous.runtime != runtime);
        let mut known = previous.map_or_else(Vec::new, |previous| previous.agents);
        let mut agents = Vec::with_capacity(shown.len());
        for view in shown {
            let entry = known
                .iter()
                .position(|known| known.view.agent == view.agent)
                .map(|index| known.remove(index));
            let live = (taken_over || entry.is_none())
                .then(|| lookup(&manager, &view.agent))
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
            runtime,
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
