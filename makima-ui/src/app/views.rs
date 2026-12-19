//! The views plugins read: what each chat and the session show, built from
//! the same state the frontend draws. Each fills a view kept from the last
//! build, reusing its strings, so a frame that changed nothing allocates
//! nothing.

use std::fmt::{Display, Write};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use makima_agent::EffectiveAgentConfig;
use makima_agent::actor::ActorStatus;
use makima_lua::{
    AgentStatus, AgentView, InputPrefix, ModeView, RetryView, SessionView, StorageView,
};
use makima_storage::store::StoreStatus;
use ratatui::style::Color;

use super::App;
use super::mode::Mode;
use super::session_state::ConfigSource;
use crate::components::Status;
use crate::components::keybindings::key;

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
        set_display(&mut view.session_id, self.state.projection.id);
        view.focused = focused;
        set_text(&mut view.title, self.state.projection.title());
        set_opt_display(
            &mut view.displayed_agent,
            self.chats[self.resolve_render_chat()].agent_id,
        );
        set_opt_display(
            &mut view.active_agent,
            self.chats[self.active_chat].agent_id,
        );
        view.yolo = self.permissions.is_yolo();
        view.restricted = self.trust_question.is_some();
        let StorageView {
            connected,
            since_ms,
            refusal,
        } = &mut view.storage;
        (*connected, *since_ms) = match self.storage_status {
            StoreStatus::Connected => (true, None),
            StoreStatus::Disconnected { since_ms } => (false, Some(since_ms)),
        };
        set_opt_text(refusal, self.storage_refusal.as_deref());
        set_opt_text(&mut view.save_error, self.status_bar.writer_warning());
        set_text(&mut view.cwd, &self.git_branch.cwd().to_string_lossy());
        set_opt_text(&mut view.branch, self.git_branch.branch());
        view.total_cost = self.session_cost();
        view.chat_count = self.chats.len();
        view.running_tasks = self
            .chats
            .iter()
            .skip(1)
            .filter(|chat| !chat.is_finished())
            .count();
        view.tasks_key = key::TASKS.label;
        view.input_prefix = self.is_bash_input().then_some(InputPrefix::Bash);
        view.restoring = self.restoring.load(Ordering::Relaxed);
        view.closed = false;
    }

    /// The live config of chat {index}'s agent; a dormant one has none.
    fn chat_config(&self, index: usize) -> Option<Arc<EffectiveAgentConfig>> {
        let agent = self.chats[index].agent_id?;
        self.root_agent
            .as_ref()?
            .manager()
            .effective_config(agent)
            .ok()
            .flatten()
    }

    pub(super) fn chat_streaming(&self, index: usize) -> bool {
        if let Some(actor) = self.chats[index]
            .agent_id
            .and_then(|id| self.root_agent.as_ref()?.manager().actor(id).ok())
        {
            return matches!(
                actor.status(),
                ActorStatus::Running(_) | ActorStatus::Compacting(_)
            );
        }
        *self.status_for_chat(index) == Status::Streaming
    }

    fn fill_mode(&self, index: usize, config: Option<&EffectiveAgentConfig>, view: &mut ModeView) {
        let mode = match config {
            Some(config) => {
                let id = config.mode.id();
                set_text(&mut view.id, id.key());
                set_text(
                    &mut view.label,
                    config
                        .mode_def
                        .as_ref()
                        .map_or_else(|| id.key(), |mode| &mode.label),
                );
                Mode::from(&config.mode)
            }
            None => {
                let mode = if index == 0 {
                    self.root_mode()
                } else {
                    Mode::Build
                };
                set_text(&mut view.id, mode.id_key());
                set_text(
                    &mut view.label,
                    &mode.label(&self.lua_event_handle.mode_registry()),
                );
                mode
            }
        };
        match mode.color() {
            Color::Rgb(r, g, b) => set_display(
                view.color.get_or_insert_with(String::new),
                format_args!("#{r:02x}{g:02x}{b:02x}"),
            ),
            _ => view.color = None,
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
