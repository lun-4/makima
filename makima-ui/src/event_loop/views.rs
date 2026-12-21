//! Publishes what each session and chat shows, so plugins can read it and
//! hear when it changes.

use std::mem;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use makima_agent::{AgentId, AgentManagerHandle, AgentRef};
use makima_domain::id::MakimaId;
use makima_lua::{AgentView, AgentViewEntry, SessionView, ViewSnapshot};
use serde::Serialize;
use serde_json::Value;
use tracing::warn;

use super::EventLoop;
use super::runtime::SessionRuntime;
use crate::app::App;

pub(crate) const AGENT_VIEW_CHANGED: &str = "AgentViewChanged";
pub(crate) const SESSION_VIEW_CHANGED: &str = "SessionViewChanged";

/// The views last published, one entry per session.
#[derive(Default)]
pub(super) struct PublishedViews {
    sessions: Vec<PublishedSession>,
    focused: Option<MakimaId>,
    /// The events of the views an update changed, held back until the
    /// snapshot they describe is published.
    events: Vec<ViewEvent>,
    /// The agents whose chats an update closed, reported to the host after
    /// their events.
    closed_chats: Vec<AgentId>,
}

struct ViewEvent {
    event: &'static str,
    agent: Option<AgentRef>,
    data: Value,
}

/// A published view next to the one each build fills, so comparing them
/// reuses its strings instead of allocating new ones.
struct PublishedSession {
    id: MakimaId,
    /// The runtime the agent references belong to.
    generation: u64,
    view: Arc<SessionView>,
    scratch: SessionView,
    agents: Vec<PublishedAgent>,
}

struct PublishedAgent {
    entry: AgentViewEntry,
    scratch: AgentView,
}

/// What the views read that other threads flip without waking the loop.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ViewFlags {
    restoring: bool,
    yolo: bool,
}

impl ViewFlags {
    fn of(app: &App) -> Self {
        Self {
            restoring: app.restoring.load(Ordering::Relaxed),
            yolo: app.permissions.is_yolo(),
        }
    }
}

impl SessionRuntime {
    /// Marks the views dirty when a flag flipped since the last poll.
    pub(super) fn poll_view_flags(&mut self) {
        let flags = ViewFlags::of(&self.app);
        if mem::replace(&mut self.view_flags, flags) != flags {
            self.view_dirty = true;
        }
    }
}

impl EventLoop<'_> {
    /// Rebuilds the views of the runtimes an update, tick or drawn frame left
    /// dirty, and publishes only if one changed. The event of each view that
    /// changed fires after the publish, so a handler reads the new views.
    pub(super) fn publish_views(&mut self) {
        let focused = self.sessions[self.focused].id();
        if self.views.focused.replace(focused) != Some(focused) {
            self.mark_views_dirty();
        }
        let handle = &self.ctx.lua_event_handle;
        let sessions = &mut self.sessions;
        let views = &mut self.views;
        let mut changed = false;
        let mut closed = Vec::new();
        for gone in views.sessions.extract_if(.., |published| {
            sessions.iter().all(|rt| rt.id() != published.id)
        }) {
            let agents = gone.agents.iter().map(|agent| agent.entry.agent.id());
            closed.push((gone.id, agents.collect()));
            views.events.extend(session_closed_events(gone));
            changed = true;
        }
        for (index, runtime) in sessions.iter_mut().enumerate() {
            if mem::take(&mut runtime.view_dirty) {
                changed |= views.update(runtime, index == self.focused);
            }
        }
        if changed {
            views
                .sessions
                .sort_by_key(|published| sessions.iter().position(|rt| rt.id() == published.id));
            handle.publish_views(views.snapshot());
        }
        for ViewEvent { event, agent, data } in views.events.drain(..) {
            match agent {
                Some(agent) => handle.fire_agent_autocmd(event, agent, data),
                None => handle.fire_autocmd(event, data),
            }
        }
        for agent in views.closed_chats.drain(..) {
            handle.chat_closed(agent);
        }
        for (session, agents) in closed {
            handle.session_closed(session.to_string(), agents);
        }
    }

    pub(super) fn mark_views_dirty(&mut self) {
        for runtime in &mut self.sessions {
            runtime.view_dirty = true;
        }
    }
}

impl PublishedViews {
    /// Compares {runtime}'s views with the published ones and keeps those
    /// that changed. True when anything did. A view seen for the first time
    /// starts from an empty one, so it always counts as changed.
    fn update(&mut self, runtime: &mut SessionRuntime, focused: bool) -> bool {
        let moved = runtime.app.follow_cwd();
        runtime.app.pending_dirty |= moved;
        let app = &runtime.app;
        let index = match self
            .sessions
            .iter()
            .position(|published| published.id == runtime.id())
        {
            Some(index) => index,
            None => {
                self.sessions.push(PublishedSession {
                    id: runtime.id(),
                    generation: runtime.generation,
                    view: Arc::default(),
                    scratch: SessionView::default(),
                    agents: Vec::new(),
                });
                self.sessions.len() - 1
            }
        };
        let published = &mut self.sessions[index];
        app.fill_session_view(focused, &mut published.scratch);
        let mut changed = *published.view != published.scratch;
        if changed {
            published.view = Arc::new(published.scratch.clone());
            self.events
                .extend(view_event(SESSION_VIEW_CHANGED, None, &*published.view));
        }
        let (manager, _) = runtime.handles.manager_and_root();
        let stale_refs =
            mem::replace(&mut published.generation, runtime.generation) != runtime.generation;
        for (index, chat) in app.chats.iter().enumerate() {
            let Some(agent) = chat.agent_id else {
                continue;
            };
            let slot = match published
                .agents
                .iter()
                .position(|published| published.entry.agent.id() == agent)
            {
                Some(slot) => slot,
                None => {
                    let Ok(agent) = manager.lookup(agent) else {
                        continue;
                    };
                    published.agents.push(PublishedAgent {
                        entry: AgentViewEntry {
                            view: Arc::default(),
                            agent,
                        },
                        scratch: AgentView::default(),
                    });
                    published.agents.len() - 1
                }
            };
            let slot = &mut published.agents[slot];
            app.fill_agent_view(&published.view.session_id, index, &mut slot.scratch);
            changed |= refresh_agent(&mut self.events, &manager, slot, stale_refs);
        }
        for gone in published.agents.extract_if(.., |published| {
            app.chats
                .iter()
                .all(|chat| chat.agent_id != Some(published.entry.agent.id()))
        }) {
            self.closed_chats.push(gone.entry.agent.id());
            self.events.extend(agent_closed_event(gone.entry));
            changed = true;
        }
        changed
    }

    fn snapshot(&self) -> ViewSnapshot {
        ViewSnapshot {
            sessions: self
                .sessions
                .iter()
                .map(|published| Arc::clone(&published.view))
                .collect(),
            agents: self
                .sessions
                .iter()
                .flat_map(|published| published.agents.iter())
                .map(|published| published.entry.clone())
                .collect(),
        }
    }
}

/// Keeps {slot}'s freshly filled view when it differs, queueing its event.
/// A runtime that took over the session ({stale_refs}) answers for the
/// reference, and the event hands plugins the fresh one even when the view
/// stayed the same.
fn refresh_agent(
    events: &mut Vec<ViewEvent>,
    manager: &AgentManagerHandle,
    slot: &mut PublishedAgent,
    stale_refs: bool,
) -> bool {
    let mut changed = false;
    if stale_refs && let Ok(agent) = manager.lookup(slot.entry.agent.id()) {
        slot.entry.agent = agent;
        changed = true;
    }
    if *slot.entry.view != slot.scratch {
        slot.entry.view = Arc::new(slot.scratch.clone());
        changed = true;
    }
    if changed {
        events.extend(view_event(
            AGENT_VIEW_CHANGED,
            Some(slot.entry.agent.clone()),
            &*slot.entry.view,
        ));
    }
    changed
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
        .filter_map(|agent| agent_closed_event(agent.entry))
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
            warn!(event, %error, "view does not serialize");
            None
        }
    }
}
