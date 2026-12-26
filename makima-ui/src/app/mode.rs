use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::queue::QueuedMessage;
use crate::theme;
use makima_agent::{AgentInput, AgentMode, ModeId};
use makima_lua::PlanChange;
use makima_lua::{ModeInfo, ModeList};
use ratatui::style::{Color, Style};

use super::{App, Notice};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Mode {
    Build,
    Plan,
    Custom(Arc<str>),
}

impl From<&AgentMode> for Mode {
    fn from(mode: &AgentMode) -> Self {
        match mode.id() {
            ModeId::Build => Self::Build,
            ModeId::Plan => Self::Plan,
            ModeId::Custom(name) => Self::Custom(name),
        }
    }
}

pub(crate) enum PlanTrigger {
    WriteDone,
    InteractivePrompt,
}

impl Mode {
    pub(crate) fn from_key(id: &str) -> Self {
        match id {
            "build" => Self::Build,
            "plan" => Self::Plan,
            name => Self::Custom(Arc::from(name)),
        }
    }

    /// An unknown mode works like build.
    pub(crate) fn info<'a>(&self, modes: &'a ModeList) -> Option<&'a ModeInfo> {
        let find = |id: &str| modes.modes.iter().find(|mode| mode.id == id);
        find(self.id_key()).or_else(|| find(Self::Build.id_key()))
    }

    pub(crate) fn label(&self, modes: &ModeList) -> Cow<'static, str> {
        match self {
            Self::Build => "[BUILD]".into(),
            Self::Plan => "[PLAN]".into(),
            Self::Custom(name) => match self.info(modes) {
                Some(mode) if !mode.label.is_empty() => Cow::Owned(mode.label.clone()),
                _ => format!("[{}]", name.to_ascii_uppercase()).into(),
            },
        }
    }

    pub(crate) fn color(&self) -> Color {
        match self {
            Self::Build => theme::current().mode_build,
            Self::Plan => theme::current().mode_plan,
            Self::Custom(_) => theme::current().mode_custom,
        }
    }

    pub(crate) fn id_key(&self) -> &str {
        match self {
            Self::Build => "build",
            Self::Plan => "plan",
            Self::Custom(name) => name,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum PlanState {
    #[default]
    None,
    Drafting(PathBuf),
    Ready(PathBuf),
}

impl PlanState {
    pub(crate) fn path(&self) -> Option<&Path> {
        match self {
            Self::None => Option::None,
            Self::Drafting(p) | Self::Ready(p) => Some(p),
        }
    }

    pub(crate) fn mark_ready(&mut self) {
        if let Self::Drafting(p) = self {
            *self = Self::Ready(std::mem::take(p));
        }
    }

    pub(crate) fn mark_drafting(&mut self) {
        if let Self::Ready(p) = self {
            *self = Self::Drafting(std::mem::take(p));
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        matches!(self, Self::Ready(_))
    }
}

impl App {
    pub(crate) fn transition_plan(&mut self, trigger: PlanTrigger) {
        if self.root_mode() != Mode::Plan {
            return;
        }
        if matches!(trigger, PlanTrigger::InteractivePrompt)
            && self.state.plan.is_ready()
            && let Some(path) = self.state.plan.path().map(Path::to_path_buf)
            && let Err(error) =
                self.change_plan(self.chats[0].agent_id, &path, PlanChange::Reopened)
        {
            self.notify(Notice::error(error));
            return;
        }
        match trigger {
            PlanTrigger::WriteDone => {
                if self.state.plan.is_ready() {
                    return;
                }
                self.state.plan.mark_ready();
                self.plan_form.on_plan_ready();
                if let Some(path) = self.state.plan.path().map(|p| p.display().to_string()) {
                    self.fire_session_autocmd("PlanReady", serde_json::json!({ "path": path }));
                }
            }
            PlanTrigger::InteractivePrompt => {
                if self.state.plan.is_ready() {
                    self.state.plan.mark_drafting();
                    self.plan_form.on_plan_drafting();
                }
            }
        }
    }

    /// Cycles to the next registered mode; the default two-mode case keeps
    /// Shift+Tab toggling build<->plan.
    pub(super) fn toggle_mode(&mut self) -> Vec<super::Action> {
        let list = self.lua_event_handle.modes();
        let modes = &list.modes;
        if modes.is_empty() {
            return vec![];
        }
        let current = self.focused_mode();
        let idx = modes.iter().position(|mode| mode.id == current.id_key());
        let next = match idx {
            Some(i) => &modes[(i + 1) % modes.len()],
            None => &modes[0],
        };
        vec![super::Action::ChangeMode(next.id.clone())]
    }

    /// Follows a committed root mode change: leaving plan mode retires the
    /// plan form, entering it adopts the plan path the agent writes to.
    pub(crate) fn project_root_mode(&mut self, previous: &AgentMode, mode: &AgentMode) {
        if previous.id() == mode.id() && previous.plan_path() == mode.plan_path() {
            return;
        }
        match mode.plan_path() {
            Some(path) if self.state.plan.path() != Some(path) => {
                self.state.plan = PlanState::Drafting(path.to_path_buf());
                self.sync_plan_form_path(None, Some(path));
            }
            Some(_) => {}
            None if matches!(previous, AgentMode::Plan(_)) => {
                self.state.plan = PlanState::None;
                if let Some((form, pending)) = self.plan_form_entry(None) {
                    form.reset();
                    *pending = false;
                }
                if self.plan_picker_edits(None) {
                    self.close_model_picker();
                }
            }
            None => {}
        }
        self.file_completion.close();
    }

    pub(crate) fn build_agent_input(&self, msg: &QueuedMessage) -> AgentInput {
        // `msg.text` is already `@`-expanded at submit time (`submit_prompt`);
        // no second expansion here.
        AgentInput::new(msg.text.clone(), msg.images.clone())
    }

    pub(crate) fn is_bash_input(&self) -> bool {
        self.input_box
            .buffer
            .lines()
            .first()
            .is_some_and(|l| l.starts_with('!'))
    }

    pub(super) fn effective_mode_color(&self) -> Color {
        if self.is_bash_input() {
            theme::current().mode_bash
        } else {
            self.focused_mode().color()
        }
    }

    pub(super) fn separator_style(&self) -> Style {
        if self.focused_streaming() {
            theme::current().input_border
        } else {
            Style::new().fg(self.effective_mode_color())
        }
    }
}
