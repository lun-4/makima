//! Focused actor pending-message presentation.

use crate::theme;
use makima_agent::SubmissionPresentation;
use makima_agent::actor::{
    AgentActorHandle, PendingQueueEntry, SubmissionId, TurnAdmissionOptions, TurnOrigin,
    TurnProvenance,
};
use makima_agent::{
    AgentId, AgentInput, AgentRef, EffectiveAgentConfig, SubmitOptions, SubmitWhen,
};
use makima_commands::{COMPACT_COMMAND_NAME, SlashClass, classify_input};
use std::borrow::Cow;
use std::sync::Arc;

use super::{Action, App, Notice, Status, shell};

use crate::agent::shared_queue::{QueueSender, visible_pending};
use crate::components::input::Submission;
use crate::components::queue_panel::QueueEntry;

#[cfg(test)]
mod test_support;

pub(crate) use crate::agent::shared_queue::QueuedMessage;

pub(crate) const RESTORE_IN_PROGRESS: &str = "Session restore is in progress";
pub(crate) const REPLACEMENT_IN_PROGRESS: &str =
    "This tab is opening another session; your prompt is kept";
pub(crate) const EMPTY_PROMPT_ERR: &str = "prompt is empty";
pub(crate) const CLOSED_AGENT_ERR: &str = "This agent is no longer accepting messages";
pub(crate) const REMOVAL_REFUSED: &str = "Too late to delete: the agent has already started on it";

pub(crate) enum SubmitOutcome {
    Started(Vec<Action>),
    Queued,
    Rejected(String),
}

#[derive(Default)]
pub(crate) struct MessageQueue {
    shared: Option<QueueSender>,
    target: Option<AgentActorHandle>,
    target_id: Option<AgentId>,
    child_selected: bool,
    focused: Option<PendingIdentity>,
    cancelled_through: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingIdentity {
    Message(SubmissionId),
    Compact(u64),
}

fn pending_identity(entry: &PendingQueueEntry) -> PendingIdentity {
    match entry {
        PendingQueueEntry::Message(entry) => PendingIdentity::Message(entry.id),
        PendingQueueEntry::Compact { operation_id, .. } => PendingIdentity::Compact(*operation_id),
    }
}

fn panel_entry(entry: PendingQueueEntry) -> QueueEntry<'static> {
    match entry {
        PendingQueueEntry::Message(entry) => QueueEntry {
            text: Cow::Owned(entry.text),
            color: theme::current().foreground,
        },
        PendingQueueEntry::Compact { instructions, .. } => QueueEntry {
            text: instructions.map_or(Cow::Borrowed(COMPACT_COMMAND_NAME), |extra| {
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
    pub(crate) fn select(
        &mut self,
        id: Option<AgentId>,
        child: bool,
        actor: Option<AgentActorHandle>,
    ) {
        if self.target_id != id || self.child_selected != child {
            self.unfocus();
        }
        self.target_id = id;
        self.child_selected = child;
        self.target = actor;
    }

    pub(crate) fn set_shared(&mut self, shared: QueueSender) {
        self.shared = Some(shared);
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

    pub(crate) fn reserve_run_id(&self, displayed_run_id: u64) -> u64 {
        self.shared.as_ref().map_or(displayed_run_id + 1, |shared| {
            shared.reserve_run_id(displayed_run_id)
        })
    }

    pub(crate) fn current_run_id(&self) -> Option<u64> {
        self.shared.as_ref().map(QueueSender::current_run_id)
    }

    pub(crate) fn set_run_id(&self, run_id: u64) {
        if let Some(shared) = &self.shared {
            shared.set_run_id(run_id);
        }
    }

    fn entries(&self) -> Vec<PendingQueueEntry> {
        self.target.as_ref().map_or(Vec::new(), visible_pending)
    }

    pub(crate) fn len(&self) -> usize {
        self.entries().len()
    }

    /// Returns `false` when the actor refused to give the entry up.
    #[must_use]
    fn remove(&self, entry: PendingIdentity) -> bool {
        self.target.as_ref().is_none_or(|actor| match entry {
            PendingIdentity::Message(id) => actor.remove_submission(id).is_some(),
            PendingIdentity::Compact(operation_id) => {
                actor.remove_pending_compact(operation_id).is_some()
            }
        })
    }

    pub(crate) fn unfocus_root(&mut self) {
        if !self.child_selected {
            self.unfocus();
        }
    }

    pub(crate) fn root_config(&self) -> Option<Arc<EffectiveAgentConfig>> {
        self.shared.as_ref()?.effective_config()
    }

    pub(crate) fn focus(&self) -> Option<usize> {
        let identity = self.focused?;
        self.entries()
            .iter()
            .position(|entry| pending_identity(entry) == identity)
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
    /// row, so repeated removals walk down the list. Returns `false` when the
    /// removal was refused.
    #[must_use]
    pub(crate) fn remove_focused(&mut self) -> bool {
        let (Some(index), Some(entry)) = (self.focus(), self.focused) else {
            return true;
        };
        let removed = self.remove(entry);
        self.unfocus();
        let len = self.len();
        if len > 0 {
            self.set_focus_at(index.min(len - 1));
        }
        removed
    }

    /// Returns `false` when the removal was refused.
    #[must_use]
    pub(crate) fn pop_newest(&self) -> bool {
        self.entries()
            .last()
            .is_none_or(|entry| self.remove(pending_identity(entry)))
    }

    pub(crate) fn panel_entries(&self) -> Vec<QueueEntry<'static>> {
        self.entries().into_iter().map(panel_entry).collect()
    }

    pub(crate) fn set_focus_at(&mut self, index: usize) {
        if let Some(identity) = self.entries().get(index).map(pending_identity) {
            self.focused = Some(identity);
        }
    }
}

impl App {
    pub(super) fn pop_queue(&mut self) {
        let removed = self.queue.pop_newest();
        self.notify_removal(removed);
    }

    pub(super) fn remove_focused_queue_entry(&mut self) {
        let removed = self.queue.remove_focused();
        self.notify_removal(removed);
    }

    fn notify_removal(&mut self, removed: bool) {
        if !removed {
            self.notify(Notice::warn(REMOVAL_REFUSED));
        }
    }

    #[cfg(test)]
    pub(crate) fn submit_prompt(&mut self, msg: QueuedMessage) -> SubmitOutcome {
        self.submit_prompt_to(self.selected_agent_id(), msg)
    }

    /// Submits raw keyboard input to `agent` after reference expansion. The
    /// caller handles slash commands, `exit`, and shell prefixes.
    fn submit_prompt_to(&mut self, agent: Option<AgentId>, msg: QueuedMessage) -> SubmitOutcome {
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
        let expanded = match self.lua_event_handle.expand_references(&msg.text) {
            Ok(text) => text,
            Err(e) => return SubmitOutcome::Rejected(e),
        };
        let mut msg = msg;
        msg.text = expanded;
        self.submit_to_actor(agent, msg)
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
        let actions = match self.submit_prompt_to(agent, msg) {
            SubmitOutcome::Started(actions) => actions,
            SubmitOutcome::Queued => vec![],
            SubmitOutcome::Rejected(error) => return Err(error),
        };
        self.accept_submission_in(agent.and_then(|agent| self.chat_key(agent)), &sub);
        Ok(actions)
    }

    fn submit_to_actor(&mut self, agent: Option<AgentId>, msg: QueuedMessage) -> SubmitOutcome {
        let Some(target) = agent
            .filter(|agent| self.chat_key(*agent).is_none() || !self.agent_closed(*agent))
            .and_then(|agent| self.input_target(agent))
        else {
            return SubmitOutcome::Rejected(CLOSED_AGENT_ERR.into());
        };
        let input = self.build_agent_input(&msg);
        match self.admit_user_turn(&target, input, Some(msg.text)) {
            Ok(true) => SubmitOutcome::Started(Vec::new()),
            Ok(false) => SubmitOutcome::Queued,
            Err(error) => SubmitOutcome::Rejected(error),
        }
    }

    /// Admits a user turn to `target` and reports whether it started a root
    /// run. Typed input (`display`) is submitted so it can fold into an active
    /// turn, and a starting one is drawn at once; command turns are admitted
    /// as their own turn and drawn on consumption. A starting root turn is
    /// admitted under the presentation reserved here, so the app records the
    /// id the actor stamps.
    pub(super) fn admit_user_turn(
        &mut self,
        target: &AgentRef,
        input: AgentInput,
        display: Option<String>,
    ) -> Result<bool, String> {
        let actor = target
            .validate_live()
            .and_then(|()| target.actor())
            .map_err(|error| error.to_string())?;
        self.admit_user_turn_on(target, actor, input, display)
    }

    pub(super) fn admit_user_turn_on(
        &mut self,
        target: &AgentRef,
        actor: AgentActorHandle,
        input: AgentInput,
        display: Option<String>,
    ) -> Result<bool, String> {
        if self.restore_in_progress {
            return Err(RESTORE_IN_PROGRESS.into());
        }
        if self.replacement_pending {
            return Err(REPLACEMENT_IN_PROGRESS.into());
        }
        let root = self.chats[0].agent_id == Some(target.id());
        // A prompt behind a pending `/compact` waits for it like any queued
        // input, so the compaction keeps the displayed presentation. So does one
        // behind a turn that is about to start, whose prompt is drawn first.
        let starting = root
            && self.status != Status::Streaming
            && !actor.input_held()
            && !actor.compaction_pending()
            && actor.pending_queue().is_empty();
        let reserved = starting.then(|| actor.reserve_presentation(self.run_id));
        let images = input.images.clone();
        let options = TurnAdmissionOptions {
            when: if display.is_some() {
                SubmitWhen::Join
            } else {
                SubmitWhen::Queue
            },
            provenance: TurnProvenance {
                origin: TurnOrigin::User,
                ..Default::default()
            },
            presentation: SubmissionPresentation {
                id: reserved,
                already_displayed: starting && display.is_some(),
            },
            ..Default::default()
        };
        let (_, presentation) = target
            .submit(
                input,
                SubmitOptions {
                    admission: options,
                    ..Default::default()
                },
            )
            .map_err(|error| error.to_string())?;
        if reserved.is_some() {
            self.record_run_start(presentation);
            if let Some(text) = display {
                self.main_chat().show_user_message(text, images);
            }
        }
        Ok(starting)
    }

    pub(crate) fn start_mailbox_run(
        &mut self,
        preamble: Vec<makima_providers::Message>,
    ) -> Vec<Action> {
        let mut input = self.build_agent_input(&QueuedMessage {
            text: String::new(),
            images: Vec::new(),
        });
        input.preamble = preamble;
        self.start_run(input, String::new())
    }

    /// The one place a fresh run starts: every path that emits
    /// `Action::SendMessage` must go through here so `run_id` bumps exactly
    /// once per run.
    pub(super) fn start_run(&mut self, input: AgentInput, display: String) -> Vec<Action> {
        self.record_run_start(self.queue.reserve_run_id(self.run_id));
        if !display.is_empty() || !input.images.is_empty() {
            self.main_chat()
                .show_user_message(display, input.images.clone());
        }
        vec![Action::SendMessage(Box::new(input))]
    }

    pub(super) fn record_run_start(&mut self, run_id: u64) {
        self.run_id = run_id;
        self.queue.set_run_id(run_id);
        self.clear_exit_request();
        self.stamped_subagent_outcomes.clear();
        self.status = Status::Streaming;
        // The turn runs on whatever the model is now; a change after this
        // point lands on the next turn.
        self.run_model = Some(self.root_config().model.id.clone());
        self.run_context_window = Some(self.root_config().model.context_window);
    }
}
