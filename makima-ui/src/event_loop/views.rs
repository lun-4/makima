//! Tells the plugin host what each session and chat shows, so plugins can
//! read it and hear when it changes.

use std::mem;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use makima_agent::{AgentId, AgentManagerHandle};
use makima_domain::id::MakimaId;
use makima_lua::provider_usage::UsageSource;
use makima_lua::{AgentView, FrontendSession, SessionView};
use makima_providers::ProviderRegistry;
use makima_providers::provider::Provider;

use super::EventLoop;
use super::runtime::SessionRuntime;
use crate::agent::ProviderSlot;
use crate::app::App;

const UNKNOWN_PROVIDER: &str = "Unknown";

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
    /// The runtime {manager} belongs to.
    generation: u64,
    manager: AgentManagerHandle,
    provider: UsageSource,
    view: Arc<SessionView>,
    scratch: SessionView,
    agents: Vec<PublishedAgent>,
}

struct PublishedAgent {
    id: AgentId,
    view: Arc<AgentView>,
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
    /// dirty, and publishes only if one changed. The host fires the event of
    /// each view that changed.
    pub(super) fn publish_views(&mut self) {
        let focused = self.sessions[self.focused].id();
        if self.views.focused.replace(focused) != Some(focused) {
            self.mark_views_dirty();
        }
        let handle = &self.ctx.lua_event_handle;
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
                let provider = usage_source(&runtime.model_slot, &self.ctx.providers);
                changed |= views.update(runtime, provider, index == self.focused);
            }
        }
        if changed {
            views
                .sessions
                .sort_by_key(|published| sessions.iter().position(|rt| rt.id() == published.id));
            handle.publish_views(views.snapshot());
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

fn usage_source(slot: &ProviderSlot, providers: &ProviderRegistry) -> UsageSource {
    let current = slot.load();
    UsageSource {
        provider: Arc::clone(&current.provider) as Arc<dyn Provider>,
        identity: current.provider.identity(),
        model: current.model.id.clone(),
        display_name: providers
            .display_name(&current.model.id.provider)
            .unwrap_or_else(|| UNKNOWN_PROVIDER.into()),
    }
}

impl PublishedViews {
    /// Compares {runtime}'s views with the published ones and keeps those
    /// that changed. True when anything did. A view seen for the first time
    /// starts from an empty one, so it always counts as changed.
    fn update(
        &mut self,
        runtime: &mut SessionRuntime,
        provider: UsageSource,
        focused: bool,
    ) -> bool {
        let moved = runtime.app.follow_cwd();
        runtime.app.pending_dirty |= moved;
        let app = &runtime.app;
        let (manager, _) = runtime.handles.manager_and_root();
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
                    manager: manager.clone(),
                    provider: provider.clone(),
                    view: Arc::default(),
                    scratch: SessionView::default(),
                    agents: Vec::new(),
                });
                self.sessions.len() - 1
            }
        };
        let published = &mut self.sessions[index];
        app.fill_session_view(focused, &mut published.scratch);
        // A runtime that took over the session knows other live agents behind
        // the same ids, so the host has to resolve them again.
        let mut changed =
            mem::replace(&mut published.generation, runtime.generation) != runtime.generation;
        changed |= published.provider.identity != provider.identity;
        published.provider = provider;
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
                    if manager.lookup(agent).is_err() {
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
        published.manager = manager;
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

    fn snapshot(&self) -> Vec<FrontendSession> {
        self.sessions
            .iter()
            .map(|published| FrontendSession {
                view: Arc::clone(&published.view),
                agents: published
                    .agents
                    .iter()
                    .map(|agent| Arc::clone(&agent.view))
                    .collect(),
                manager: published.manager.clone(),
                provider: published.provider.clone(),
                runtime: published.generation,
            })
            .collect()
    }
}
