use std::path::PathBuf;

use makima_agent::AgentId;
use makima_agent::actor::HistoryChange;
use makima_lua::plan_approval::APPROVAL_CHANGED;
use makima_lua::{Approved, Implementation, PlanContent, WORKER_GONE};
use makima_providers::{Message, ModelSelectionPatch};

use super::{EventLoop, InternalEvent, SessionRuntime};
use crate::app::outbox::LOST_MEANWHILE;
use crate::app::{Notice, Phase};
use crate::components::{DisplayMessage, SessionReplacementKind};

#[cfg(test)]
mod tests;

const DAEMON_IMPLEMENTS_HERE: &str = "The ukai daemon runs this session, so the plan is implemented in it. Approve it without a cleared context.";

/// Kept until the worker says what came of the approval, also once the user
/// cancelled it: that can come too late.
pub(super) struct PendingPlanApproval {
    approval: u64,
    target: AgentId,
    clear_context: bool,
    cancelled: bool,
}

impl SessionRuntime {
    pub(super) fn end_plan_approval(&mut self) {
        match &mut self.pending_approval {
            Some(pending) if !pending.cancelled => {
                pending.cancelled = true;
                let approval = pending.approval;
                self.app.tell(|calls| calls.cancel_approval(approval));
            }
            Some(_) => {}
            None => self.app.plan_approval_pending = false,
        }
    }

    /// Takes an approval back whose plan the form has let go of.
    pub(super) fn settle_plan_approval(&mut self) {
        if !self.app.plan_approval_pending
            && self
                .pending_approval
                .as_ref()
                .is_some_and(|pending| self.app.selected_agent_id() == Some(pending.target))
        {
            self.end_plan_approval();
        }
    }

    fn refuse_plan_approval(&mut self, target: Option<AgentId>, error: String) {
        match target {
            Some(target) => self.app.clear_plan_approval_pending(target),
            None => self.app.plan_approval_pending = false,
        }
        if self.app.phase != Phase::Ended {
            self.app.notify(Notice::error(error));
        }
    }

    pub(super) fn approve_plan(
        &mut self,
        clear_context: bool,
        selection: ModelSelectionPatch,
        model_picked: bool,
        parallel: bool,
        path: PathBuf,
    ) {
        if self.pending_approval.is_some() {
            return;
        }
        let Some(target) = self.app.selected_agent_id() else {
            return self.refuse_plan_approval(None, APPROVAL_CHANGED.into());
        };
        // The worker implements the plan its agent has, which is not the one
        // that the user looked at.
        if self
            .app
            .agent_config(target)
            .is_some_and(|config| config.plan_path() != Some(path.as_path()))
        {
            return self.refuse_plan_approval(Some(target), APPROVAL_CHANGED.into());
        }
        // That one would start in this worker, which the daemon runs for this
        // session alone.
        if clear_context && target == self.handles.root && self.ctx.worker.state().is_daemons {
            return self.refuse_plan_approval(Some(target), DAEMON_IMPLEMENTS_HERE.into());
        }
        self.app.plan_approval_pending = true;
        let Some(calls) = self.app.desk().map(|desk| desk.calls().clone()) else {
            return self.refuse_plan_approval(Some(target), WORKER_GONE.into());
        };
        let (approval, approving) =
            calls.approve_plan(target, clear_context, selection, model_picked, parallel);
        self.app.ask_later(
            |_| approving,
            move |app, result| app.approved = Some((approval, result)),
        );
        self.pending_approval = Some(PendingPlanApproval {
            approval,
            target,
            clear_context,
            cancelled: false,
        });
    }

    /// Draws what the agent goes on to do. Its first event comes after this.
    fn show_implementation(&mut self, pending: &PendingPlanApproval, started: Implementation) {
        let Implementation {
            run,
            path,
            content,
            prompt,
            model,
        } = started;
        let target = pending.target;
        self.app.refresh_session_projection();
        if pending.clear_context
            && let Some(history) = self.app.state.projection.histories.get(&target)
        {
            let change = HistoryChange {
                agent_id: target,
                epoch: history.epoch,
                messages: history.messages.clone(),
                draft: Message::user(String::new()),
            };
            self.app.apply_history_change(change);
        }
        if target == self.handles.root {
            self.follow_config();
            self.reset_run_notifications();
            self.app
                .record_plan_implementation(run, content, path, prompt);
            self.app.record_recent_model(&model);
        } else if let Some(chat) = self
            .app
            .chats
            .iter_mut()
            .find(|chat| chat.agent_id == Some(target))
        {
            chat.push(DisplayMessage::plan(content, path));
            chat.show_user_message(prompt, Vec::new());
        }
        self.app.finish_child_plan_approval(target);
    }
}

impl EventLoop<'_> {
    /// Goes on with what came of an approval, if it is there.
    pub(super) fn settle_approval(&mut self, idx: usize) {
        let runtime = &mut self.sessions[idx];
        if let Some((approval, result)) = runtime.app.approved.take() {
            // An end of the session that cancelled it was told before.
            runtime.view_dirty |= runtime.follow_end();
            self.complete_plan_approval(idx, approval, result);
        }
    }

    fn complete_plan_approval(
        &mut self,
        idx: usize,
        approval: u64,
        result: Result<Approved, String>,
    ) {
        let runtime = &mut self.sessions[idx];
        let Some(pending) = runtime
            .pending_approval
            .take_if(|pending| pending.approval == approval)
        else {
            return;
        };
        match result {
            Ok(Approved::Implementing(started)) => runtime.show_implementation(&pending, started),
            Ok(Approved::Linked { session, draft }) => {
                runtime.app.clear_plan_approval_pending(pending.target);
                let linked = SessionReplacementKind::Linked { id: session, draft };
                self.request_replacement(idx, linked);
            }
            Ok(Approved::Cancelled) => {
                runtime.app.clear_plan_approval_pending(pending.target);
            }
            Err(error) => {
                let error = match error.as_str() {
                    WORKER_GONE => LOST_MEANWHILE.to_owned(),
                    _ => error,
                };
                runtime.refuse_plan_approval(Some(pending.target), error);
            }
        }
    }

    /// Submits {agent}'s plan and reads it off the loop, for the user to approve.
    pub(super) fn submit_plan(&mut self, idx: usize, agent: AgentId) {
        let runtime = self.sessions[idx].generation;
        let tx = self.internal_tx.clone();
        self.sessions[idx].app.ask_later(
            |calls| calls.read_plan(agent, true),
            move |_, result| {
                let _ = tx.send(InternalEvent::PlanRead {
                    runtime,
                    agent,
                    result,
                });
            },
        );
    }

    pub(super) fn complete_plan_read(
        &mut self,
        runtime: u64,
        agent: AgentId,
        result: Result<PlanContent, String>,
    ) {
        if let Some(idx) = self.runtime_position(runtime) {
            self.sessions[idx].app.show_submitted_plan(agent, result);
        }
    }
}
