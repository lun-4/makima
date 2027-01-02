//! What the focused agent has yet to take, and how input reaches an agent.

use std::sync::Arc;

use crossterm::event::{KeyCode, KeyEvent};
use makima_agent::{AgentId, ImageSource};
use makima_commands::{SlashClass, classify_input};
use makima_lua::{
    AgentLifecycle, FIELD_IN_USE, InputState, QueueEntry as PendingEntry, QueueEntryId,
    QueueEntryKind, RAN_ALREADY, SessionClient, TurnStatus,
};
use serde_json::json;

use super::outbox::Outbox;
use super::{Action, App, Notice, Status, shell};

use crate::command_runtime::CLOSED_TARGET_ERR;
use crate::components::input::Submission;
use crate::components::queue_panel::QueueEntry;
use crate::text_buffer::markers::without_markers;
use crate::theme;

#[cfg(test)]
mod test_support;

pub(crate) const REPLACEMENT_IN_PROGRESS: &str =
    "This tab is opening another session; your prompt is kept";
pub(crate) const EMPTY_PROMPT_ERR: &str = "prompt is empty";
const ONLY_CD: &str = "Only /cd can change the working directory";
pub(crate) const CLOSED_AGENT_ERR: &str = "This agent is no longer accepting messages";

pub(crate) struct QueuedMessage {
    pub(crate) text: String,
    pub(crate) images: Vec<ImageSource>,
}

pub(crate) enum SubmitOutcome {
    Started,
    Queued,
    Rejected(String),
}

/// What the user wants with an entry that waits.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Removal {
    Delete,
    /// Back into the input box.
    Edit,
}

/// What {key} does with the focused entry.
pub(super) fn removal_of(key: KeyEvent) -> Option<Removal> {
    match key.code {
        KeyCode::Enter => Some(Removal::Delete),
        KeyCode::Char('e') if key.modifiers.is_empty() => Some(Removal::Edit),
        _ => None,
    }
}

/// Whom input goes to.
#[derive(Default)]
pub(crate) struct MessageQueue {
    session: Option<SessionClient>,
    /// The way of what the user sends. `None` without a session.
    pub(super) outbox: Option<Outbox>,
    root: Option<AgentId>,
    target_id: Option<AgentId>,
    child_selected: bool,
    focused: Option<QueueEntryId>,
    cancelled_through: u64,
}

/// The pending work a queue panel shows, in the order it runs.
fn visible(state: &InputState) -> impl Iterator<Item = &PendingEntry> {
    state.queue.iter().filter(|entry| entry.is_listed())
}

fn panel_entry(entry: &PendingEntry, held: bool, outbox: Option<&Outbox>) -> QueueEntry {
    let foreground = theme::current().foreground;
    let label = entry.label();
    QueueEntry {
        text: outbox.map_or(label.as_ref().into(), |outbox| {
            outbox.plain(&label).into_owned()
        }),
        color: match &entry.kind {
            QueueEntryKind::Message { .. } => foreground,
            QueueEntryKind::Compact { .. } => theme::current().queue.fg.unwrap_or(foreground),
        },
        waits: entry.waits(held).map(Into::into),
    }
}

pub(crate) fn takes_input_now(input: &InputState) -> bool {
    input.status == TurnStatus::Idle && input.queue.is_empty() && !input.held
}

impl MessageQueue {
    pub(crate) fn select(&mut self, id: Option<AgentId>, child: bool) {
        if self.target_id != id || self.child_selected != child {
            self.unfocus();
        }
        self.target_id = id;
        self.child_selected = child;
    }

    pub(crate) fn set_session(&mut self, session: SessionClient, outbox: Outbox, root: AgentId) {
        self.outbox = Some(outbox);
        self.session = Some(session);
        self.root = Some(root);
    }

    pub(crate) fn root(&self) -> Option<AgentId> {
        self.root
    }

    pub(crate) fn session(&self) -> Option<&SessionClient> {
        self.session.as_ref()
    }

    /// How {agent} stands towards new input.
    pub(crate) fn input(&self, agent: AgentId) -> Option<Arc<InputState>> {
        self.outbox.as_ref()?.input(agent)
    }

    pub(crate) fn fence_cancelled_presentations(&mut self, run_id: u64) {
        self.cancelled_through = self.cancelled_through.max(run_id);
    }

    pub(crate) fn was_cancelled(&self, run_id: u64) -> bool {
        run_id <= self.cancelled_through
    }

    pub(crate) fn accepts_actor_presentation(&self, run_id: u64) -> bool {
        !self.was_cancelled(run_id)
            && self
                .current_run_id()
                .is_some_and(|allocated| run_id <= allocated)
    }

    /// The last presentation the root gave out.
    pub(crate) fn current_run_id(&self) -> Option<u64> {
        Some(self.input(self.root?)?.presentation)
    }

    fn target(&self) -> Option<Arc<InputState>> {
        self.input(self.target_id?)
    }

    fn entry_at(&self, index: usize) -> Option<QueueEntryId> {
        visible(&*self.target()?).nth(index).map(|entry| entry.id)
    }

    pub(crate) fn len(&self) -> usize {
        self.target().map_or(0, |state| visible(&state).count())
    }

    /// Whether the focused entry went in, so that no key can reach it any more.
    pub(crate) fn lost_focus(&self) -> bool {
        self.focused.is_some() && self.focus().is_none()
    }

    pub(crate) fn unfocus_root(&mut self) {
        if !self.child_selected {
            self.unfocus();
        }
    }

    pub(crate) fn focus(&self) -> Option<usize> {
        let focused = self.focused?;
        visible(&*self.target()?).position(|entry| entry.id == focused)
    }

    pub(crate) fn set_focus(&mut self) {
        self.set_focus_at(0);
    }

    pub(crate) fn unfocus(&mut self) {
        self.focused = None;
    }

    pub(crate) fn move_focus_up(&mut self) {
        if let Some(sel) = self.focus()
            && sel > 0
        {
            self.set_focus_at(sel - 1);
        }
    }

    pub(crate) fn move_focus_down(&mut self) {
        if let Some(sel) = self.focus() {
            self.set_focus_at(sel + 1);
        }
    }

    pub(crate) fn panel_entries(&self) -> Vec<QueueEntry> {
        self.target().map_or_else(Vec::new, |state| {
            visible(&state)
                .map(|entry| panel_entry(entry, state.held, self.outbox.as_ref()))
                .collect()
        })
    }

    pub(crate) fn set_focus_at(&mut self, index: usize) {
        if let Some(entry) = self.entry_at(index) {
            self.focused = Some(entry);
        }
    }
}

impl App {
    /// Removes the focused entry. To delete, focus moves to whatever now sits
    /// in its row, so repeated removals walk down the list.
    pub(crate) fn remove_focused_queued(&mut self, removal: Removal) {
        let Some(index) = self.queue.focus() else {
            if self.queue.lost_focus() {
                self.queue.unfocus();
                self.notify(Notice::info(RAN_ALREADY));
            }
            return;
        };
        if removal == Removal::Edit && !self.input_box.is_empty() {
            return self.notify(Notice::warn(FIELD_IN_USE));
        }
        self.remove_queued(index, removal);
        self.queue.unfocus();
        let len = self.queue.len();
        if removal == Removal::Delete && len > 0 {
            self.queue.set_focus_at(index.min(len - 1));
        }
    }

    pub(crate) fn pop_newest_queued(&mut self) {
        if let Some(index) = self.queue.len().checked_sub(1) {
            self.remove_queued(index, Removal::Delete);
        }
    }

    fn remove_queued(&mut self, index: usize, removal: Removal) {
        let entry = self.queue.target_id.zip(self.queue.entry_at(index));
        let Some((agent, entry)) = entry else {
            return;
        };
        self.take_out(agent, &json!(entry).to_string(), removal == Removal::Edit);
    }

    /// Submits raw keyboard input to `agent` after reference expansion. The
    /// caller handles slash commands, `exit`, and shell prefixes.
    fn submit_prompt_to(&mut self, agent: Option<AgentId>, msg: QueuedMessage) -> SubmitOutcome {
        if let Some(reason) = self.refusal() {
            return SubmitOutcome::Rejected(reason.into());
        }
        if msg.text.trim().is_empty() && msg.images.is_empty() {
            return SubmitOutcome::Rejected(EMPTY_PROMPT_ERR.into());
        }
        let Some(agent) = agent
            .filter(|agent| self.chat_key(*agent).is_none() || !self.agent_closed(*agent))
            .filter(|agent| self.queue.input(*agent).is_some())
        else {
            return SubmitOutcome::Rejected(CLOSED_AGENT_ERR.into());
        };
        let QueuedMessage { text, images } = msg;
        match self.send(agent, Submission { text, images }, true) {
            Ok(true) => SubmitOutcome::Started,
            Ok(false) => SubmitOutcome::Queued,
            Err(error) => SubmitOutcome::Rejected(error),
        }
    }

    /// Sends `sub`, which is no slash command, to `agent` and clears it from
    /// the input of that agent's chat, which need not be in front.
    pub(super) fn send_submission(
        &mut self,
        agent: Option<AgentId>,
        sub: Submission,
    ) -> Result<Vec<Action>, String> {
        if let Some(prefix) = shell::parse_shell_prefix(&sub.text) {
            return self.send_shell_command(agent, sub, &prefix.command);
        }
        let text = match classify_input(&sub.text) {
            SlashClass::EscapedLiteral(literal) => literal,
            SlashClass::Plain | SlashClass::Command(_) => &sub.text,
        };
        let msg = QueuedMessage {
            text: text.to_owned(),
            images: sub.images.clone(),
        };
        if let SubmitOutcome::Rejected(error) = self.submit_prompt_to(agent, msg) {
            return Err(error);
        }
        self.accept_submission_in(agent.and_then(|agent| self.chat_key(agent)), &sub);
        self.follow_outbox();
        Ok(vec![])
    }

    /// The images stay for the next message, and their `[Image N]` are no part
    /// of the command.
    fn send_shell_command(
        &mut self,
        agent: Option<AgentId>,
        sub: Submission,
        command: &str,
    ) -> Result<Vec<Action>, String> {
        let is_live = |agent: &AgentId| {
            let input = self.queue.input(*agent);
            input.is_some_and(|input| input.lifecycle == AgentLifecycle::Live)
        };
        let Some(target) = agent.filter(is_live) else {
            let Some(agent) = agent else {
                return Err(CLOSED_TARGET_ERR.into());
            };
            self.notify_not_sent(agent, CLOSED_AGENT_ERR);
            return Ok(vec![]);
        };
        if command == "cd" || command.starts_with("cd ") {
            self.notify(Notice::warn(ONLY_CD));
        }
        let chat = self.chat_key(target);
        self.accept_submission_in(chat, &sub);
        let command = Submission {
            text: without_markers(&sub.text, sub.images.len()),
            images: sub.images.clone(),
        };
        if let Err(error) = self.send(target, command, false) {
            self.give_back_to(chat, sub.text, sub.images, &error);
        }
        self.follow_outbox();
        self.keep_draft_of(chat);
        Ok(vec![])
    }

    /// The one place a run starts, whoever started it.
    pub(super) fn record_run_start(&mut self, run_id: u64) {
        self.run_id = run_id;
        self.clear_exit_request();
        self.stamped_subagent_outcomes.clear();
        self.status = Status::Streaming;
        // The turn runs on whatever the model is now; a change after this
        // point lands on the next turn.
        self.run_model = Some(self.root_config().model.id.clone());
        self.run_context_window = Some(self.root_config().model.context_window);
    }
}
