//! What the focused agent has yet to take, and how input reaches an agent.

use std::borrow::Cow;
use std::sync::Arc;

use makima_agent::{AgentId, AgentInput, ImageSource};
use makima_commands::COMPACT_COMMAND_NAME;
use makima_lua::{
    Admission, InputState, Prompt, PromptWhen, QueueEntry as PendingEntry, QueueEntryId,
    QueueEntryKind, SessionClient, Unanswered,
};

use super::late::Sent;
use super::{Action, App, Notice, Status};

use crate::components::input::Submission;
use crate::components::queue_panel::QueueEntry;
use crate::theme;

#[cfg(test)]
mod test_support;

pub(crate) const RESTORE_IN_PROGRESS: &str = "Session restore is in progress";
pub(crate) const REPLACEMENT_IN_PROGRESS: &str =
    "This tab is opening another session; your prompt is kept";
pub(crate) const EMPTY_PROMPT_ERR: &str = "prompt is empty";
const ANOTHER_CHAT: &str = "You went to another agent meanwhile";
pub(crate) const NO_SUBAGENT_ERR: &str = "subagent is no longer accepting messages";

pub(crate) struct QueuedMessage {
    pub(crate) text: String,
    pub(crate) images: Vec<ImageSource>,
}

pub(crate) enum SubmitOutcome {
    Started,
    Queued,
    Rejected(String),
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

/// The pending work a queue panel shows: compacts, and messages whose bubble
/// is not drawn yet, in the order they run.
fn visible(state: &InputState) -> impl Iterator<Item = &PendingEntry> {
    state.queue.iter().filter(|entry| match &entry.kind {
        QueueEntryKind::Message {
            already_displayed, ..
        } => !already_displayed,
        QueueEntryKind::Compact { .. } => true,
    })
}

fn panel_entry(entry: &PendingEntry) -> QueueEntry<'static> {
    match &entry.kind {
        QueueEntryKind::Message { text, .. } => QueueEntry {
            text: Cow::Owned(text.clone()),
            color: theme::current().foreground,
        },
        QueueEntryKind::Compact { instructions } => QueueEntry {
            text: instructions
                .as_ref()
                .map_or(Cow::Borrowed(COMPACT_COMMAND_NAME), |extra| {
                    Cow::Owned(format!("{COMPACT_COMMAND_NAME} {extra}"))
                }),
            color: theme::current()
                .queue
                .fg
                .unwrap_or(theme::current().foreground),
        },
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

    pub(crate) fn accepts_actor_presentation(&self, run_id: u64) -> bool {
        run_id > self.cancelled_through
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

    fn remove(&self, index: usize) {
        if let (Some(session), Some(agent), Some(entry)) =
            (&self.session, self.target_id, self.entry_at(index))
        {
            session.remove_queued(agent, entry);
        }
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

    /// Removes the focused entry and moves focus to whatever now sits in its
    /// row, so repeated removals walk down the list.
    pub(crate) fn remove_focused(&mut self) {
        let Some(index) = self.focus() else {
            return;
        };
        self.remove(index);
        self.unfocus();
        let len = self.len();
        if len > 0 {
            self.set_focus_at(index.min(len - 1));
        }
    }

    pub(crate) fn pop_newest(&mut self) {
        if let Some(index) = self.len().checked_sub(1) {
            self.remove(index);
        }
    }

    pub(crate) fn panel_entries(&self) -> Vec<QueueEntry<'static>> {
        self.target()
            .map_or_else(Vec::new, |state| visible(&state).map(panel_entry).collect())
    }

    pub(crate) fn set_focus_at(&mut self, index: usize) {
        if let Some(entry) = self.entry_at(index) {
            self.focused = Some(entry);
        }
    }
}

impl App {
    /// Submits raw keyboard input to the focused actor after reference expansion.
    /// The caller handles slash commands, `exit`, and shell prefixes.
    pub(crate) fn submit_prompt(&mut self, msg: QueuedMessage) -> SubmitOutcome {
        if self.restore_in_progress {
            return SubmitOutcome::Rejected(RESTORE_IN_PROGRESS.into());
        }
        if self.replacement_pending {
            return SubmitOutcome::Rejected(REPLACEMENT_IN_PROGRESS.into());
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
            Ok(text) => self.submit_to_focused_actor(QueuedMessage { text, images }),
            Err(Unanswered::Refused(error)) => SubmitOutcome::Rejected(error),
            late => {
                let target = self.selected_agent_id();
                let sent = Sent {
                    text: text.clone(),
                    images: images.clone(),
                    is_delivered: false,
                };
                self.once_taken(late, sent, move |app, expanded| {
                    let sent = images.clone();
                    let outcome = match expanded {
                        Ok(_) if app.selected_agent_id() != target => {
                            SubmitOutcome::Rejected(ANOTHER_CHAT.into())
                        }
                        Ok(text) => app.submit_to_focused_actor(QueuedMessage { text, images }),
                        Err(error) => SubmitOutcome::Rejected(error),
                    };
                    if let SubmitOutcome::Rejected(error) = outcome {
                        app.give_back(text, sent, &error);
                    }
                });
                SubmitOutcome::Queued
            }
        }
    }

    pub(super) fn submit_or_queue(&mut self, sub: &Submission, text: String) -> Vec<Action> {
        match self.submit_prompt(QueuedMessage {
            text,
            images: sub.images.clone(),
        }) {
            SubmitOutcome::Started | SubmitOutcome::Queued => self.accept_submission(sub),
            SubmitOutcome::Rejected(error) => self.notify(Notice::error(error)),
        }
        vec![]
    }

    fn submit_to_focused_actor(&mut self, msg: QueuedMessage) -> SubmitOutcome {
        if self.active_subagent_closed() {
            return SubmitOutcome::Rejected(NO_SUBAGENT_ERR.into());
        }
        let Some(agent) = self
            .selected_agent_id()
            .filter(|agent| self.queue.input(*agent).is_some())
        else {
            return SubmitOutcome::Rejected(NO_SUBAGENT_ERR.into());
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
        if self.restore_in_progress {
            return Err(RESTORE_IN_PROGRESS.into());
        }
        if self.replacement_pending {
            return Err(REPLACEMENT_IN_PROGRESS.into());
        }
        let session = self.queue.session().ok_or(NO_SUBAGENT_ERR)?;
        let images = input.images.clone();
        let sent = input.message.clone();
        let AgentInput {
            message,
            images: sent_images,
            preamble: _,
            prompt,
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
                let waiting = Sent {
                    text: sent.clone(),
                    images: images.clone(),
                    is_delivered: true,
                };
                self.once_taken(late, waiting, move |app, admission| match admission {
                    Ok(admission) => app.admitted(admission, display, images),
                    Err(error) => app.give_back(sent, images, &error),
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
