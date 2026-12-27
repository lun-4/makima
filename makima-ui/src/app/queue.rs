//! What the focused agent has yet to take, and how input reaches an agent.

use makima_commands::{SlashClass, classify_input};
use std::sync::Arc;

use crossterm::event::{KeyCode, KeyEvent};
use makima_agent::{AgentId, AgentInput, ImageSource};
use makima_client::Whereabouts;
use makima_lua::{
    Admission, FIELD_IN_USE, InputState, Prompt, PromptWhen, QueueEntry as PendingEntry,
    QueueEntryId, QueueEntryKind, RAN_ALREADY, Removed, SessionClient, Unanswered, WORKER_GONE,
};

use super::late::Sent;
use super::{Action, App, Notice, Status, shell};

use crate::components::input::Submission;
use crate::components::queue_panel::QueueEntry;
use crate::theme;

#[cfg(test)]
mod test_support;

pub(crate) const REPLACEMENT_IN_PROGRESS: &str =
    "This tab is opening another session; your prompt is kept";
pub(crate) const EMPTY_PROMPT_ERR: &str = "prompt is empty";
const TAKEN_BACK: &str = "You wrote something else meanwhile";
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

fn panel_entry(entry: &PendingEntry, held: bool) -> QueueEntry {
    let foreground = theme::current().foreground;
    QueueEntry {
        text: entry.label().into_owned(),
        color: match &entry.kind {
            QueueEntryKind::Message { .. } => foreground,
            QueueEntryKind::Compact { .. } => theme::current().queue.fg.unwrap_or(foreground),
        },
        waits: entry.waits(held).map(Into::into),
    }
}

impl MessageQueue {
    pub(crate) fn select(&mut self, id: Option<AgentId>, child: bool) {
        if self.target_id != id || self.child_selected != child {
            self.unfocus();
        }
        self.target_id = id;
        self.child_selected = child;
    }

    pub(crate) fn set_session(&mut self, session: SessionClient, root: AgentId) {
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
        self.session.as_ref()?.input(agent)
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

    fn text_at(&self, index: usize) -> Option<String> {
        let state = self.target()?;
        Some(visible(&state).nth(index)?.label().into_owned())
    }

    pub(crate) fn len(&self) -> usize {
        self.target().map_or(0, |state| visible(&state).count())
    }

    /// Asks the worker to let go of the entry at {index}, once it is called.
    fn remove(
        &self,
        index: usize,
    ) -> Option<impl FnOnce() -> Result<Option<Removed>, Unanswered<Option<Removed>>> + use<>> {
        let session = self.session.clone()?;
        let (target, entry) = (self.target_id?, self.entry_at(index)?);
        Some(move || session.remove_queued(target, entry))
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
                .map(|entry| panel_entry(entry, state.held))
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
        let text = self.queue.text_at(index).unwrap_or_default();
        let Some(ask) = self.queue.remove(index) else {
            return;
        };
        match removal {
            Removal::Edit => self.take_back_once(text, ask),
            Removal::Delete => self.once_answered(ask(), |app, removed| match removed {
                Ok(Some(_)) => {}
                Ok(None) => app.notify(Notice::info(RAN_ALREADY)),
                Err(error) => app.notify(Notice::error(error)),
            }),
        }
    }

    /// Puts the queued message {text} into the input of the chat in front once
    /// the answer to {ask} says that it is out of the queue. Until then it counts
    /// as one that is on its way: it may be in neither place when the tab goes.
    pub(super) fn take_back_once(
        &mut self,
        text: String,
        ask: impl FnOnce() -> Result<Option<Removed>, Unanswered<Option<Removed>>>,
    ) {
        let chat = self.loaded_chat;
        let sent = Sent {
            text: text.clone(),
            pictures: Vec::new(),
            whereabouts: Whereabouts::ComesBack,
            chat,
        };
        self.once_back(sent, ask, move |app, removed| match removed {
            Ok(Some(Removed { text, images }))
                if chat == app.loaded_chat && app.input_box.is_empty() =>
            {
                app.show_typed(Submission { text, images });
            }
            Ok(Some(Removed { text, images })) => {
                app.give_back_to(chat, text, images, TAKEN_BACK);
            }
            Ok(None) => app.notify(Notice::info(RAN_ALREADY)),
            Err(error) if error == WORKER_GONE => {
                app.give_back_to(chat, text, Vec::new(), &error);
            }
            Err(error) => app.notify(Notice::error(error)),
        });
    }

    #[cfg(test)]
    pub(crate) fn submit_prompt(&mut self, msg: QueuedMessage) -> SubmitOutcome {
        self.submit_prompt_to(self.selected_agent_id(), msg)
    }

    /// Submits raw keyboard input to `agent` after reference expansion. The
    /// caller handles slash commands, `exit`, and shell prefixes.
    fn submit_prompt_to(&mut self, agent: Option<AgentId>, msg: QueuedMessage) -> SubmitOutcome {
        if let Some(reason) = self.phase.refusal() {
            return SubmitOutcome::Rejected(reason.into());
        }
        if msg.text.trim().is_empty() && msg.images.is_empty() {
            return SubmitOutcome::Rejected(EMPTY_PROMPT_ERR.into());
        }
        // Expand `@prefix:value` tokens once, here, via the registered Lua
        // expanders. A rejected expander flashes and aborts the run. The
        // expanded text is stored so `build_agent_input` reuses it without
        // re-expanding.
        let QueuedMessage { text, images } = msg;
        match self.lua_event_handle.expand_references(&text) {
            Ok(text) => {
                // One that was sent before this waited for the same worker, and goes first.
                self.take_late_answers();
                self.submit_to_actor(agent, QueuedMessage { text, images })
            }
            Err(Unanswered::Refused(error)) => SubmitOutcome::Rejected(error),
            late => {
                let chat = agent.and_then(|agent| self.chat_key(agent));
                let sent = Sent {
                    text: text.clone(),
                    pictures: images.clone(),
                    whereabouts: Whereabouts::Here,
                    chat,
                };
                self.once_taken(late, sent, move |app, expanded| {
                    let sent = images.clone();
                    let outcome = match expanded {
                        Ok(text) => app.submit_to_actor(agent, QueuedMessage { text, images }),
                        Err(error) => SubmitOutcome::Rejected(error),
                    };
                    if let SubmitOutcome::Rejected(error) = outcome {
                        app.give_back_to(chat, text, sent, &error);
                    }
                });
                SubmitOutcome::Queued
            }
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
            return Ok(vec![Action::ShellCommand {
                agent,
                submission: sub,
                command: prefix.command,
                visible: prefix.visible,
            }]);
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
        Ok(vec![])
    }

    fn submit_to_actor(&mut self, agent: Option<AgentId>, msg: QueuedMessage) -> SubmitOutcome {
        let Some(agent) = agent
            .filter(|agent| self.chat_key(*agent).is_none() || !self.agent_closed(*agent))
            .filter(|agent| self.queue.input(*agent).is_some())
        else {
            return SubmitOutcome::Rejected(CLOSED_AGENT_ERR.into());
        };
        let input = self.build_agent_input(&msg);
        match self.admit_user_turn(agent, input, msg.text) {
            Ok(true) => SubmitOutcome::Started,
            Ok(false) => SubmitOutcome::Queued,
            Err(error) => SubmitOutcome::Rejected(error),
        }
    }

    /// Admits a user turn to `target` and reports whether it started a root
    /// run. Typed input (`display`) is submitted so it can fold into an active
    /// turn, and a starting one is drawn at once; command turns are admitted
    /// as their own turn and drawn on consumption. The worker decides whether
    /// the turn starts, and under which presentation.
    pub(super) fn admit_user_turn(
        &mut self,
        agent: AgentId,
        input: AgentInput,
        display: String,
    ) -> Result<bool, String> {
        if let Some(reason) = self.phase.refusal() {
            return Err(reason.into());
        }
        let session = self.queue.session().ok_or(CLOSED_AGENT_ERR)?;
        let images = input.images.clone();
        let sent = input.message.clone();
        let AgentInput {
            message,
            images: sent_images,
            preamble: _,
            prompt,
            resend: _,
        } = input;
        let admission = session.prompt(Prompt {
            agent,
            incarnation: None,
            text: message,
            images: sent_images,
            mcp_prompt: prompt,
            when: PromptWhen::Join,
            shown: (self.status != Status::Streaming).then_some(self.run_id),
            draws: true,
        });
        match admission {
            Ok(admission) => {
                self.admitted(admission, display, images);
                Ok(admission.starting)
            }
            Err(Unanswered::Refused(error)) => Err(error),
            late => {
                let chat = self.chat_key(agent);
                let waiting = Sent {
                    text: sent.clone(),
                    pictures: images.clone(),
                    whereabouts: Whereabouts::WithWorker,
                    chat,
                };
                self.once_taken(late, waiting, move |app, admission| match admission {
                    Ok(admission) => app.admitted(admission, display, images),
                    Err(error) => app.give_back_to(chat, sent, images, &error),
                });
                Ok(false)
            }
        }
    }

    fn admitted(&mut self, admission: Admission, display: String, images: Vec<ImageSource>) {
        if admission.starting {
            self.record_run_start(admission.presentation);
            self.main_chat().show_user_message(display, images);
        }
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
