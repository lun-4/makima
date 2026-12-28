//! Tells the plugin host what each session and chat shows, so plugins can
//! read it and hear when it changes.

use std::mem;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use makima_agent::AgentId;
use makima_domain::id::MakimaId;
use makima_lua::{AgentLifecycle, AgentView, FrontendSession, SessionView};

use super::EventLoop;
use super::runtime::SessionRuntime;

/// The views last published, one entry per session.
#[derive(Default)]
pub(super) struct PublishedViews {
    sessions: Vec<PublishedSession>,
    focused: Option<MakimaId>,
    /// The agents whose chats an update closed, reported to the host after
    /// the views without them.
    closed_chats: Vec<AgentId>,
}

/// A published view next to the one each build fills, so comparing them
/// reuses its strings instead of allocating new ones.
struct PublishedSession {
    id: MakimaId,
    generation: u64,
    view: Arc<SessionView>,
    scratch: SessionView,
    agents: Vec<PublishedAgent>,
}

struct PublishedAgent {
    id: AgentId,
    view: Arc<AgentView>,
    scratch: AgentView,
}

impl SessionRuntime {
    /// Marks the views dirty when a restore began or ended since the last
    /// poll.
    pub(super) fn poll_restoring(&mut self) {
        let restoring = self.app.restoring.load(Ordering::Relaxed);
        if mem::replace(&mut self.restoring, restoring) != restoring {
            self.view_dirty = true;
        }
        // The worker does the same for what it loaded itself.
        if self.is_loaded() {
            self.handles.events.release_load_memory();
        }
    }

    /// Whether everything that was loaded is drawn, bodies too.
    pub(super) fn is_loaded(&self) -> bool {
        !self.restoring && self.handles.events.is_quiet() && !self.app.has_heard()
    }
}

impl EventLoop<'_> {
    /// Retires plan-form staging, and a picker editing it, once the plan it
    /// was staged for is gone.
    pub(super) fn sync_plan_forms(&mut self) {
        for runtime in &mut self.sessions {
            runtime.app.sync_child_plan_paths();
            runtime.app.sync_focused_plan_form();
        }
    }

    /// Rebuilds the views of the runtimes an update, tick or drawn frame left
    /// dirty, and publishes them to every worker if one changed. Its host fires
    /// the event of each view that changed.
    pub(super) fn publish_views(&mut self) {
        let focused = self.sessions[self.focused].id();
        if self.views.focused.replace(focused) != Some(focused) {
            self.mark_views_dirty();
        }
        let sessions = &mut self.sessions;
        let views = &mut self.views;
        let closed: Vec<(MakimaId, Vec<AgentId>)> = views
            .sessions
            .extract_if(.., |published| {
                sessions.iter().all(|rt| rt.id() != published.id)
            })
            .map(|gone| (gone.id, gone.agents.iter().map(|agent| agent.id).collect()))
            .collect();
        let mut changed = !closed.is_empty();
        for (index, runtime) in sessions.iter_mut().enumerate() {
            if mem::take(&mut runtime.view_dirty) {
                changed |= views.update(runtime, index == self.focused);
            }
        }
        if changed {
            views
                .sessions
                .sort_by_key(|published| sessions.iter().position(|rt| rt.id() == published.id));
        }
        let closed_chats = mem::take(&mut views.closed_chats);
        for (index, runtime) in sessions.iter().enumerate() {
            let worker = &runtime.ctx.worker;
            let mut before = sessions[..index].iter();
            if before.any(|earlier| earlier.ctx.worker.is_same(worker)) {
                continue;
            }
            let port = &runtime.app.lua_event_handle;
            if changed {
                port.publish_views(views.snapshot(|id| {
                    let session = sessions.iter().find(|rt| rt.id() == id);
                    session.is_some_and(|rt| rt.ctx.worker.is_same(worker))
                }));
            }
            for agent in &closed_chats {
                port.chat_closed(*agent);
            }
            for (session, agents) in &closed {
                port.session_closed(session.to_string(), agents.clone());
            }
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
    fn update(&mut self, runtime: &SessionRuntime, focused: bool) -> bool {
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
        // Another runtime took the session over, and the host has to resolve
        // the same ids to its agents.
        let mut changed =
            mem::replace(&mut published.generation, runtime.generation) != runtime.generation;
        if *published.view != published.scratch {
            published.view = Arc::new(published.scratch.clone());
            changed = true;
        }
        for (index, chat) in app.chats.iter().enumerate() {
            let Some(agent) = chat.agent_id else {
                continue;
            };
            let slot = match published
                .agents
                .iter()
                .position(|published| published.id == agent)
            {
                Some(slot) => slot,
                None => {
                    // The host drops a view whose agent it does not know.
                    let input = app.queue.input(agent);
                    if input.is_none_or(|input| input.lifecycle == AgentLifecycle::Removed) {
                        continue;
                    }
                    published.agents.push(PublishedAgent {
                        id: agent,
                        view: Arc::default(),
                        scratch: AgentView::default(),
                    });
                    published.agents.len() - 1
                }
            };
            let slot = &mut published.agents[slot];
            app.fill_agent_view(&published.view.session_id, index, &mut slot.scratch);
            if *slot.view != slot.scratch {
                slot.view = Arc::new(slot.scratch.clone());
                changed = true;
            }
        }
        for gone in published.agents.extract_if(.., |published| {
            app.chats
                .iter()
                .all(|chat| chat.agent_id != Some(published.id))
        }) {
            self.closed_chats.push(gone.id);
            changed = true;
        }
        changed
    }

    /// Every session, for a worker that knows the agents of {its_own} only.
    fn snapshot(&self, its_own: impl Fn(MakimaId) -> bool) -> Vec<FrontendSession> {
        self.sessions
            .iter()
            .map(|published| FrontendSession {
                view: Arc::clone(&published.view),
                agents: published
                    .agents
                    .iter()
                    .filter(|_| its_own(published.id))
                    .map(|agent| Arc::clone(&agent.view))
                    .collect(),
            })
            .collect()
    }
}
