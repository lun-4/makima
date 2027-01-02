//! The views plugins read: what each chat and the session show, built from
//! the same state the frontend draws. Each fills a view kept from the last
//! build, reusing its strings, so a frame that changed nothing allocates
//! nothing.

use std::borrow::Cow;
use std::fmt::{Display, Write};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use makima_domain::LockExt;
use makima_lua::{
    AgentLifecycle, AgentStatus, AgentView, DaemonStatus, DaemonView, InputPrefix, ModeView,
    RetryView, SessionView, ShownConfig, StorageView, TurnStatus,
};
use makima_storage::store::StoreStatus;

use super::App;
use super::mode::Mode;
use super::session_state::ConfigSource;
use crate::components::Status;

impl App {
    /// Fills {view} with chat {index}, which must be bound to an agent.
    pub(crate) fn fill_agent_view(&self, session_id: &str, index: usize, view: &mut AgentView) {
        let chat = &self.chats[index];
        let config = self.chat_config(index);
        let streaming = self.chat_streaming(index);
        let root_config = self.root_config();
        // A subagent chat names its own model. The main chat shows the model
        // the run is on, and marks a change the run has not reached yet.
        let session_model = &root_config.model.id;
        let (model, switch_queued) = match &chat.model_id {
            Some(model) => (model, false),
            None => match &self.run_model {
                Some(running) if self.status == Status::Streaming => {
                    (running, running != session_model)
                }
                _ => (session_model, false),
            },
        };
        let switch_queued = index == 0 && switch_queued;
        let model = match &config {
            Some(config) if !switch_queued => &config.model.id,
            _ => model,
        };
        let window = match &config {
            Some(config) => config.model.context_window,
            None if streaming => self
                .run_context_window
                .unwrap_or(root_config.model.context_window),
            None => root_config.model.context_window,
        };
        let source = match &config {
            Some(config) => ConfigSource::Actor(Arc::clone(config)),
            None if index == 0 => ConfigSource::Actor(Arc::clone(&root_config)),
            None => ConfigSource::Chat(chat.opts.unwrap_or_default()),
        };
        let options = source.options();

        set_text(&mut view.session_id, session_id);
        if let Some(agent) = chat.agent_id {
            set_display(&mut view.agent, agent);
        }
        set_text(&mut view.name, &chat.name);
        view.subagent = chat.subagent_id.is_some();
        set_opt_display(&mut view.parent, chat.parent_agent_id);
        view.finished = chat.is_finished();
        view.status = if streaming {
            AgentStatus::Streaming
        } else {
            AgentStatus::Idle
        };
        set_display(&mut view.model.id, model);
        view.model.switch_queued = switch_queued;
        view.thinking = options.thinking;
        view.thinking_supported = source.thinking_supported();
        view.fast = options.fast;
        view.workflow = source.workflow();
        self.fill_mode(index, config.as_deref(), &mut view.mode);
        view.context.size = chat.context_size;
        view.context.window = window;
        view.cost = chat.cost;
        match &chat.retry_info {
            Some(retry) => {
                let slot = view.retry.get_or_insert_with(RetryView::default);
                set_text(&mut slot.message, &retry.message);
                slot.attempt = retry.attempt;
                slot.deadline_ms = retry.deadline_ms;
            }
            None => view.retry = None,
        }
        view.auto_scroll = chat.auto_scroll();
        view.closed = false;
    }

    pub(crate) fn fill_session_view(&self, focused: bool, view: &mut SessionView) {
        set_display(&mut view.session_id, self.state.id);
        view.focused = focused;
        let saved = self.saved();
        let outbox = self.queue.outbox.as_ref();
        let title = outbox.map_or(Cow::Borrowed(saved.title()), |outbox| {
            outbox.plain(saved.title())
        });
        set_text(&mut view.title, &title);
        set_opt_display(
            &mut view.displayed_agent,
            self.chats[self.resolve_render_chat()].agent_id,
        );
        set_opt_display(
            &mut view.active_agent,
            self.chats[self.active_chat].agent_id,
        );
        let shared = outbox.map(|outbox| outbox.shared());
        view.yolo = shared.as_ref().is_some_and(|shared| shared.yolo);
        view.restricted = self.trust_question.is_some();
        let StorageView {
            connected,
            since_ms,
            refusal,
        } = &mut view.storage;
        let worker = self.worker.lock_unpoisoned();
        (*connected, *since_ms) = match worker.storage {
            StoreStatus::Connected => (true, None),
            StoreStatus::Disconnected { since_ms } => (false, Some(since_ms)),
        };
        set_opt_text(refusal, worker.refusal.as_deref());
        view.daemon = match &self.goes_to_daemon {
            _ if worker.is_daemons => Some(DaemonView {
                status: DaemonStatus::Attached,
                waiting_for: Vec::new(),
            }),
            Some(waiting_for) => Some(DaemonView {
                status: DaemonStatus::Pending,
                waiting_for: waiting_for.clone(),
            }),
            None => None,
        };
        set_opt_text(
            &mut view.save_error,
            shared
                .as_ref()
                .and_then(|shared| shared.save_error.as_deref()),
        );
        match self.focused_config() {
            Some(config) => set_text(&mut view.cwd, &config.cwd.to_string_lossy()),
            None => set_text(&mut view.cwd, saved.cwd()),
        }
        view.total_cost = self.session_cost();
        view.chat_count = self.chats.len();
        view.input_prefix = self.is_bash_input().then_some(InputPrefix::Bash);
        view.restoring = self.restoring.load(Ordering::Relaxed);
        view.closed = false;
    }

    /// The live config of chat {index}'s agent; a dormant one has none.
    pub(super) fn chat_config(&self, index: usize) -> Option<Arc<ShownConfig>> {
        self.agent_config(self.chats[index].agent_id?)
    }

    pub(super) fn chat_streaming(&self, index: usize) -> bool {
        if self.phase.is_over() {
            return false;
        }
        let live = self.chats[index]
            .agent_id
            .and_then(|id| self.agent_input(id))
            .filter(|input| input.lifecycle == AgentLifecycle::Live);
        match live {
            Some(input) => match input.status {
                TurnStatus::Running | TurnStatus::Compacting => true,
                TurnStatus::Idle => false,
            },
            None => *self.status_for_chat(index) == Status::Streaming,
        }
    }

    fn fill_mode(&self, index: usize, config: Option<&ShownConfig>, view: &mut ModeView) {
        match config {
            Some(config) => {
                let id = config.mode.id();
                set_text(&mut view.id, id.key());
                set_text(
                    &mut view.label,
                    config.mode_label.as_deref().unwrap_or_else(|| id.key()),
                );
            }
            None => {
                let mode = if index == 0 {
                    self.root_mode()
                } else {
                    Mode::Build
                };
                set_text(&mut view.id, mode.id_key());
                set_text(&mut view.label, &mode.label(&self.lua_event_handle.modes()));
            }
        }
    }
}

fn set_text(slot: &mut String, text: &str) {
    slot.clear();
    slot.push_str(text);
}

fn set_display(slot: &mut String, value: impl Display) {
    slot.clear();
    let _ = write!(slot, "{value}");
}

fn set_opt_text(slot: &mut Option<String>, text: Option<&str>) {
    match text {
        Some(text) => set_text(slot.get_or_insert_with(String::new), text),
        None => *slot = None,
    }
}

fn set_opt_display(slot: &mut Option<String>, value: Option<impl Display>) {
    match value {
        Some(value) => set_display(slot.get_or_insert_with(String::new), value),
        None => *slot = None,
    }
}
