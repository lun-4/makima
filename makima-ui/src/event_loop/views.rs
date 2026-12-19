//! Publishes what each session and chat shows, so plugins can read it and
//! hear when it changes.

use std::mem;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use makima_agent::{AgentManagerHandle, AgentRef};
use makima_domain::id::MakimaId;
use makima_lua::{AgentView, AgentViewEntry, EventHandle, SessionView, ViewSnapshot};
use serde::Serialize;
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
    /// dirty, fires an event for each view that changed, and publishes only
    /// if one did.
    pub(super) fn publish_views(&mut self) {
        let focused = self.sessions[self.focused].id();
        if self.views.focused.replace(focused) != Some(focused) {
            self.mark_views_dirty();
        }
        let handle = &self.ctx.lua_event_handle;
        let sessions = &mut self.sessions;
        let views = &mut self.views;
        let mut changed = false;
        for gone in views.sessions.extract_if(.., |published| {
            sessions.iter().all(|rt| rt.id() != published.id)
        }) {
            fire_session_closed(handle, gone);
            changed = true;
        }
        for (index, runtime) in sessions.iter_mut().enumerate() {
            if mem::take(&mut runtime.view_dirty) {
                changed |= views.update(handle, runtime, index == self.focused);
            }
        }
        if changed {
            views
                .sessions
                .sort_by_key(|published| sessions.iter().position(|rt| rt.id() == published.id));
            handle.publish_views(views.snapshot());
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
    fn update(
        &mut self,
        handle: &EventHandle,
        runtime: &mut SessionRuntime,
        focused: bool,
    ) -> bool {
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
            fire(handle, SESSION_VIEW_CHANGED, None, &*published.view);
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
            changed |= refresh_agent(handle, &manager, slot, stale_refs);
        }
        for gone in published.agents.extract_if(.., |published| {
            app.chats
                .iter()
                .all(|chat| chat.agent_id != Some(published.entry.agent.id()))
        }) {
            fire_agent_closed(handle, gone.entry);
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

/// Publishes {slot}'s freshly filled view when it differs. A runtime that
/// took over the session ({stale_refs}) answers for the reference.
fn refresh_agent(
    handle: &EventHandle,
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
        fire(
            handle,
            AGENT_VIEW_CHANGED,
            Some(slot.entry.agent.clone()),
            &*slot.entry.view,
        );
        changed = true;
    }
    changed
}

/// The last event of a chat that went away, after which its reference is
/// dropped.
fn fire_agent_closed(handle: &EventHandle, entry: AgentViewEntry) {
    let AgentViewEntry { view, agent } = entry;
    let view = AgentView {
        closed: true,
        ..Arc::unwrap_or_clone(view)
    };
    fire(handle, AGENT_VIEW_CHANGED, Some(agent), &view);
}

/// A session that went away closes its chats, then itself.
fn fire_session_closed(handle: &EventHandle, session: PublishedSession) {
    for agent in session.agents {
        fire_agent_closed(handle, agent.entry);
    }
    let view = SessionView {
        closed: true,
        ..Arc::unwrap_or_clone(session.view)
    };
    fire(handle, SESSION_VIEW_CHANGED, None, &view);
}

fn fire(handle: &EventHandle, event: &str, agent: Option<AgentRef>, view: &impl Serialize) {
    let data = match serde_json::to_value(view) {
        Ok(data) => data,
        Err(error) => {
            warn!(event, %error, "view does not serialize");
            return;
        }
    };
    match agent {
        Some(agent) => handle.fire_agent_autocmd(event, agent, data),
        None => handle.fire_autocmd(event, data),
    }
}
