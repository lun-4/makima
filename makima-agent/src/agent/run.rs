use makima_domain::LockExt;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::pin::pin;
use std::sync::{Arc, Mutex};

use futures_lite::future;
use serde_json::Value;
use tracing::{error, info, warn};

use makima_providers::provider::Provider;
use makima_providers::{
    ContentBlock, ConversationEnd, IMAGE_PLACEHOLDER, InvocationPurpose, Message, Model,
    ModelSettings, ProviderRegistry, RequestDeliveryTracker, Role, StopReason, StreamResponse,
    estimate_message_tokens,
};

use super::compaction::{
    self, CompactionCall, CompactionInvocation, CompactionMode, CompactionOutcome,
};
#[cfg(test)]
use super::history::History;
use super::instructions::LoadedInstructions;
use super::prefix::{
    PrefixSlot, PromptFrame, PromptFrames, REQUEST_PREFIX_SOURCE, RequestPrefix,
    TOOLS_CHANGED_NOTICE, WithheldTools, digest,
};
use super::request_inputs::{ModelRequestTools, RequestAssembly, RequestBaseline, RequestInputs};
use super::streaming::{Conversation, StreamError, end_conversation_detached, stream_with_retry};
use super::tool_dispatch::{self, RecentCalls};
use super::turn_types::{AgentParams, AgentRunParams, TurnAdmissionSnapshot};
use crate::actor::{
    ActorError, ActorHistory, CompactionSettler, HistoryBatch, TurnContext, TurnInbox,
};
use crate::cancel::{CancelToken, ReasonedCancelToken};
use crate::context::RootContext;
use crate::journal::JournalChange;
use crate::manager::TemporaryUsage;
use crate::mcp::{MCP_SERVERS_NOT_READY, McpSession};
use crate::permissions::PermissionManager;
use crate::prompt::{ResolvedSlots, TextId};
use crate::session::AnswerRouter;
use crate::tools::offload::OffloadStore;
use crate::tools::{
    Deadline, FileReadTracker, LocalTools, RequestTools, ToolAbort, ToolActivation, ToolAudience,
    ToolContext, ToolOutputMode, TurnToolBindings,
};
use crate::{
    AgentConfig, AgentError, AgentEvent, AgentId, AgentInput, AgentManagerHandle, AgentMode,
    CurrentManagedTurn, DoneReason, EventSender, ExtractedCommand, InterruptSource, RunLedger,
    SessionMailbox, TurnCancellationReason, TurnCompleteEvent, TurnFailure, TurnId, TurnOutcome,
};
use makima_config::ToolOutputLines;
use makima_domain::id::{MakimaId, SessionRef};
use makima_domain::{ModelPolicy, Post, PostLevel};
use makima_storage::session_state::{ContextMeasurement, HistoryTip, StateChange};
use makima_storage::store::MAX_RECORD_BYTES;

const MAX_REAUTH_ATTEMPTS: u32 = 2;
pub const NO_ADMITTED_CWD_ERR: &str = "turn has no admitted working directory";
const MAX_COMPLETION_RECOVERY_ATTEMPTS: u32 = 2;
const COMPLETION_RECOVERY_EXHAUSTED: &str =
    "required output recovery exhausted before output was reported";
const INSTRUCTION_BUDGET_EXHAUSTED: &str =
    "The request budget was exhausted before all accepted instructions reached the provider.";
pub const BUDGET_SPENT: &str = "the run reached its spending cap";
const MIN_DOLLAR_DECIMALS: i32 = 4;
const DOLLAR_SIGNIFICANT_DIGITS: i32 = 3;
const REQUIRED_OUTPUT_BUDGET_EXHAUSTED: &str =
    "turn budget exhausted before required output was reported";
const RESEND_TOO_LARGE: &str = "This conversation has too much text to save a new answer in place of the old one. Send a message instead.";
/// Room for the first message of a new answer in the record of a resend.
const RESEND_ANSWER_BYTES: usize = 1 << 20;
type CompletionCheck = Arc<dyn Fn() -> Result<Option<String>, String> + Send + Sync>;
type CompletionExhausted = Arc<dyn Fn() -> String + Send + Sync>;
/// A model that stalls once often stalls again on the retry, so it gets
/// plenty of chances before the turn ends empty handed.
const MAX_NUDGES: u32 = 20;
/// Counted over non-padding messages.
const RECENT_TOOL_WINDOW: usize = 5;
/// Without this note a cancelled reply replays in history as a finished
/// turn, and a model resuming its own cut-off text can wedge the session
/// (seen with llama.cpp stuck on an unterminated tool call).
const CANCELLED_TEXT_NOTE: &str = "[Response cut off by user cancel]";
const INTERRUPT_OPEN: &str = "<user-interrupt>";
const INTERRUPT_CLOSE: &str = "</user-interrupt>";

enum TurnProgress {
    Continue,
    Done(DoneReason),
}

pub struct Agent<'h> {
    agent_id: AgentId,
    provider: Arc<dyn Provider>,
    model: Arc<Model>,
    history: ActorHistory<'h>,
    system: String,
    exact_system: bool,
    event_tx: EventSender,
    tools: RequestTools,
    mode: AgentMode,
    mode_def: Option<Arc<crate::ModeDef>>,
    answers: Option<AnswerRouter>,
    interrupt_source: Option<Arc<dyn InterruptSource>>,
    turn_inbox: Option<Arc<dyn TurnInbox>>,
    instruction_consumed_callback: Option<Arc<dyn Fn() + Send + Sync>>,
    pending_instruction_request: bool,
    cancel: CancelToken,
    cancel_reason_source: Option<ReasonedCancelToken>,
    ledger: Arc<RunLedger>,
    context_size: u32,
    num_turns: u32,
    recent_calls: RecentCalls,
    loaded_instructions: LoadedInstructions,
    rollback_len: usize,
    mcp: Option<McpSession>,
    config: AgentConfig,
    tool_output_lines: ToolOutputLines,
    reauth_attempts: u32,
    interactive_reauth: bool,
    permissions: Arc<PermissionManager>,
    opts: ModelSettings,
    session_id: Option<SessionRef>,
    mailbox: Option<SessionMailbox>,
    timeouts: makima_domain::Timeouts,
    file_tracker: Arc<FileReadTracker>,
    prompt_slots: Arc<ResolvedSlots>,
    root_context: Option<Arc<RootContext>>,
    modes: Arc<crate::ModeRegistry>,
    subagent_cancels: Arc<crate::cancel::CancelMap<String>>,
    registry: Arc<crate::tools::ToolRegistry>,
    audience: ToolAudience,
    question_mode: crate::tools::QuestionMode,
    workflow: bool,
    local_tools: LocalTools,
    local_tool_capture: Option<Arc<Mutex<Option<Value>>>>,
    turn_bindings: Arc<TurnToolBindings>,
    model_policy: Arc<ModelPolicy>,
    providers: Arc<ProviderRegistry>,
    file_write_locks: Arc<crate::tools::FileWriteLocks>,
    offload: Option<Arc<OffloadStore>>,
    managed_turn: Option<crate::CurrentManagedTurn>,
    /// Where an assembly without a managed turn finds the agent's attachments.
    attachment_manager: Option<AgentManagerHandle>,
    admission: Option<TurnAdmissionSnapshot>,
    /// Why the turn ends before its first request.
    setup_error: Option<AgentError>,
    completion_check: Option<CompletionCheck>,
    completion_exhausted: Option<CompletionExhausted>,
    defer_outcome: bool,
    frozen_inputs: Option<Arc<RequestInputs>>,
    /// Keeps the system prompt and tools this agent sent first, across its
    /// turns.
    prefix: Option<PrefixSlot>,
    frames: PromptFrames,
    /// Tools the prefix still names that the last request cannot run.
    withheld_tools: Arc<WithheldTools>,
    tool_abort: ToolAbort,
    /// The strategy the agent selected; `None` uses the configured default.
    compaction: Option<String>,
    compactions: Option<CompactionSettler>,
    /// The last provider measurement of this agent's context, valid while
    /// the history still ends at its tip.
    measurement: Option<ContextMeasurement>,
    /// The measurement of this run's final reply.
    measured: Option<ContextMeasurement>,
    /// The final reply crossed the threshold; a request that still follows
    /// in this turn compacts first.
    compaction_pending: bool,
    /// The last message of the last request, or of the next one once the
    /// history holds all that one sends.
    request_end: Option<MakimaId>,
    /// The next request repeats an earlier one that is not answered yet, so
    /// what waits for this turn comes with the one after it.
    repeat_request: bool,
    /// A restart came after the answer of this turn was saved, so the turn
    /// goes on with what follows an answer instead of asking again.
    answered: bool,
    /// The turn began with its saved answer, which needs no request. What
    /// [`Self::prepare_turn`] checks waits until one is needed.
    unprepared: bool,
}

impl<'h> Agent<'h> {
    pub fn for_actor_turn(
        params: AgentParams,
        mut run: AgentRunParams<'h>,
        context: &TurnContext,
        loaded: LoadedInstructions,
    ) -> Self {
        run.event_tx = run.event_tx.with_output(context.output.clone());
        let mut agent = Self::for_policy(
            params,
            run,
            context.agent_id,
            context.managed_turn.clone(),
            context.policy.as_deref(),
            context.admission.clone(),
        )
        .with_loaded_instructions(loaded)
        .with_turn_inbox(context.inbox.clone())
        .with_cancel(context.cancel.clone())
        .with_cancel_reason_source(context.cancel_reason.clone())
        .with_deferred_outcome();
        agent.compactions = context.compactions.clone();
        agent.measurement = context.measurement;
        agent.prefix = Some(context.prefix.clone());
        if let Some(interrupt) = &context.interrupt {
            agent = agent.with_interrupt_source(Arc::clone(interrupt));
        }
        agent
    }

    /// An agent that only assembles the next request of an idle agent; it
    /// never runs. {run}'s history is not read.
    pub fn for_assembly(
        params: AgentParams,
        run: AgentRunParams<'h>,
        assembly: &RequestAssembly,
        loaded: LoadedInstructions,
    ) -> Self {
        let mut agent = Self::for_policy(
            params,
            run,
            assembly.agent_id,
            assembly.managed_turn.clone(),
            Some(&assembly.policy),
            Some(assembly.admission.clone()),
        )
        .with_loaded_instructions(loaded);
        agent.attachment_manager = assembly.manager.clone();
        agent.prefix = Some(assembly.prefix.clone());
        agent
    }

    fn for_policy(
        mut params: AgentParams,
        run: AgentRunParams<'h>,
        agent_id: AgentId,
        managed_turn: Option<CurrentManagedTurn>,
        policy: Option<&crate::EffectiveAgentConfig>,
        admission: Option<TurnAdmissionSnapshot>,
    ) -> Self {
        params.agent_id = agent_id;
        params.managed_turn = managed_turn;
        if let Some(root_context) = admission
            .as_ref()
            .and_then(|admission| admission.prompt_inputs.as_ref())
            .and_then(|inputs| inputs.root_context())
        {
            params.root_context = Some(root_context);
        }
        if let Some(policy) = policy {
            params.provider = Arc::clone(&policy.provider);
            params.model = policy.model.clone();
        }
        let mut agent = Self::new(params, run).with_admission(admission);
        if let Some(policy) = policy {
            agent.mode = policy.mode.clone();
            agent.workflow = policy.workflow;
            agent.compaction = policy.compaction.clone();
            agent.opts = ModelSettings {
                thinking: policy.thinking,
                fast: policy.fast,
            };
        }
        agent
    }

    pub fn new(params: AgentParams, run: AgentRunParams<'h>) -> Self {
        Self {
            agent_id: params.agent_id,
            provider: params.provider,
            model: Arc::new(params.model),
            config: params.config,
            tool_output_lines: params.tool_output_lines,
            permissions: params.permissions,
            timeouts: params.timeouts,
            history: run.history,
            system: run.system,
            exact_system: false,
            event_tx: run.event_tx,
            tools: run.tools,
            mode: AgentMode::default(),
            mode_def: None,
            answers: None,
            interrupt_source: None,
            turn_inbox: None,
            instruction_consumed_callback: None,
            pending_instruction_request: false,
            cancel: CancelToken::none(),
            cancel_reason_source: None,
            ledger: Arc::new(RunLedger::default()),
            context_size: 0,
            num_turns: 0,
            recent_calls: RecentCalls::new(),
            loaded_instructions: LoadedInstructions::new(),
            rollback_len: 0,
            mcp: None,
            reauth_attempts: 0,
            interactive_reauth: params.interactive_reauth,
            opts: ModelSettings::default(),
            session_id: params.session_id,
            mailbox: params.mailbox,
            file_tracker: params.file_tracker,
            prompt_slots: params.prompt_slots,
            root_context: params.root_context,
            modes: params.modes,
            subagent_cancels: params.subagent_cancels,
            registry: params.registry,
            audience: params.audience,
            question_mode: params.question_mode,
            workflow: false,
            local_tools: LocalTools::default(),
            local_tool_capture: None,
            turn_bindings: Arc::new(TurnToolBindings::default()),
            model_policy: params.model_policy,
            providers: params.providers,
            file_write_locks: params.file_write_locks,
            offload: params.offload,
            managed_turn: params.managed_turn,
            attachment_manager: None,
            admission: None,
            setup_error: None,
            completion_check: None,
            completion_exhausted: None,
            defer_outcome: false,
            frozen_inputs: None,
            prefix: None,
            frames: PromptFrames::default(),
            withheld_tools: Arc::default(),
            tool_abort: ToolAbort::default(),
            compaction: None,
            compactions: None,
            measurement: None,
            measured: None,
            compaction_pending: false,
            request_end: None,
            repeat_request: false,
            answered: false,
            unprepared: false,
        }
    }

    /// Sends {inputs}' system prompt and schemas verbatim, pinned to their
    /// bindings, instead of assembling them from this agent's own setup.
    pub fn with_request_inputs(mut self, inputs: Option<Arc<RequestInputs>>) -> Self {
        self.frozen_inputs = inputs;
        self
    }

    /// What this turn's system prompt holds and what those values are now,
    /// which reach the model as a note while an earlier prompt is kept.
    pub fn with_prompt_frames(mut self, frames: PromptFrames) -> Self {
        self.frames = frames;
        self
    }

    /// Sends the system prompt as given, without the model identity line.
    pub fn with_exact_system(mut self, exact: bool) -> Self {
        self.exact_system = exact;
        self
    }

    pub fn with_mcp(mut self, mcp: Option<McpSession>) -> Self {
        self.mcp = mcp;
        self
    }

    pub fn with_answers(mut self, answers: Option<AnswerRouter>) -> Self {
        self.answers = answers;
        self
    }

    pub fn with_interrupt_source(mut self, source: Arc<dyn InterruptSource>) -> Self {
        self.interrupt_source = Some(source);
        self
    }

    pub fn with_turn_inbox(mut self, inbox: Option<Arc<dyn TurnInbox>>) -> Self {
        self.turn_inbox = inbox;
        self
    }

    pub fn with_instruction_consumed_callback(
        mut self,
        callback: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        self.instruction_consumed_callback = Some(callback);
        self
    }

    pub fn with_cancel(mut self, cancel: CancelToken) -> Self {
        self.cancel = cancel;
        self
    }

    /// Installs a reason source for this turn's cancellation. The first reason
    /// that fires (User from a plain trigger drop, or Closed/Shutdown from the
    /// actor) wins; `run` reads it once when building the terminal outcome.
    pub fn with_cancel_reason_source(mut self, source: ReasonedCancelToken) -> Self {
        self.cancel_reason_source = Some(source);
        self
    }

    pub fn with_local_tools(mut self, local_tools: LocalTools) -> Self {
        self.local_tools = local_tools;
        self
    }

    pub fn with_local_tool_capture(mut self, capture: Arc<Mutex<Option<Value>>>) -> Self {
        self.local_tool_capture = Some(capture);
        self
    }

    pub fn with_completion_check(mut self, check: CompletionCheck) -> Self {
        self.completion_check = Some(check);
        self
    }

    pub fn with_completion_exhausted(mut self, exhausted: CompletionExhausted) -> Self {
        self.completion_exhausted = Some(exhausted);
        self
    }

    fn completion_exhaustion(&self, fallback: &str) -> AgentError {
        AgentError::Config {
            message: self
                .completion_exhausted
                .as_ref()
                .map_or_else(|| fallback.into(), |exhausted| exhausted()),
        }
    }

    pub fn with_loaded_instructions(mut self, loaded: LoadedInstructions) -> Self {
        self.loaded_instructions = loaded;
        self
    }

    pub fn with_admission(mut self, admission: Option<TurnAdmissionSnapshot>) -> Self {
        self.admission = admission;
        self
    }

    /// Ends the turn with {error} before its first request, and so without
    /// tools. Its input still goes to the history.
    pub fn with_setup_error(mut self, error: Option<AgentError>) -> Self {
        if error.is_some()
            && let Some(admission) = &mut self.admission
        {
            admission.bindings = Arc::default();
        }
        self.setup_error = error;
        self
    }

    /// Leaves terminal event delivery to the actor finalizer after it seals the result.
    pub fn with_deferred_outcome(mut self) -> Self {
        self.defer_outcome = true;
        self
    }

    /// Returns the terminal outcome and attempts one event delivery unless deferred.
    /// A closed event channel does not change the outcome and is never retried.
    pub async fn run(&mut self, turn_id: TurnId, input: AgentInput) -> TurnOutcome {
        self.num_turns = 0;
        self.reauth_attempts = 0;
        self.rollback_len = self.history.len();
        self.ledger = Arc::new(RunLedger::default());
        self.tool_abort = ToolAbort::default();
        self.measured = None;
        let saved_answer = self.history.saved_answer(turn_id);
        self.answered = saved_answer.is_some();
        self.unprepared = self.answered;
        self.compaction_pending = self.answered;
        if let Some(answer) = saved_answer
            && let Some(output) = self.event_tx.output()
        {
            output.reconcile_text_attempt(&answer);
        }
        let resend = input.resend;
        self.request_end = resend;
        self.repeat_request = resend.is_some();
        self.bind_admission();

        // A call still waiting for its result is answered first, before
        // anything that can fail and before the new input, so whatever
        // happens next no user message ever separates a call from its result.
        let mut ready = match self.resume_pending_calls().await {
            Ok(()) if self.unprepared => {
                self.estimate_context();
                Ok(())
            }
            Ok(()) => self.prepare_turn().await,
            Err(error) => Err(error),
        };
        if ready.is_ok()
            && let Some(end) = resend
        {
            ready = self.rewind_to_request(end).await;
        }
        if ready.is_ok() && !self.unprepared {
            ready = match self.compact_before_turn().await {
                Ok(()) => self.check_replacement_size(),
                failed => failed,
            };
        }
        let mut keep_accepted = false;
        let loop_result = match ready {
            Ok(()) => {
                // What a resend repeats and a saved answer belong to this turn,
                // so a cancel leaves its marker after them.
                let repeated = usize::from(resend.is_some() || self.answered);
                self.rollback_len = self.history.len().saturating_sub(repeated);
                self.take_input(turn_id, input).await;
                self.run_loop().await
            }
            // The journal keeps the input of a resend that a suspension
            // stops here, and what joined it, so it runs whole after the
            // restart.
            Err(error) if resend.is_some() && self.is_suspended() => Err(error),
            // Input a turn accepted is never lost: when its compaction
            // fails or is cancelled, or anything before it, the input
            // goes to its history first.
            Err(error) => {
                self.take_input(turn_id, input).await;
                keep_accepted = true;
                Err(error)
            }
        };
        // A cancelled resend is an attempt that takes the place of the old
        // answer. One that ends any other way before its request is answered
        // gives that answer back.
        if self.history.holds_replaced()
            && (self.is_suspended() || !matches!(loop_result, Err(AgentError::Cancelled)))
        {
            self.restore_replaced().await;
            self.request_end = resend;
        }
        let failed = matches!(&loop_result, Err(error) if !matches!(error, AgentError::Cancelled));
        let resumes_whole = resend.is_some() && self.is_suspended();
        if keep_accepted || (failed && !resumes_whole) {
            self.keep_joined().await;
        }
        let cancelled = matches!(loop_result, Err(AgentError::Cancelled)) && !self.is_suspended();
        if cancelled {
            self.history.sanitize_cancelled(self.rollback_len).await;
            let inbox = self.turn_inbox.as_ref();
            if inbox.is_some_and(|inbox| inbox.outlives_cancel()) {
                self.keep_joined().await;
            }
        }
        if let Some(inbox) = &self.turn_inbox {
            inbox.close();
        }
        self.ledger.settled().await;
        let totals = self.ledger.totals();
        let context_size = self.context_size;
        let context_window = self.model.context_window;
        let measured = self
            .measured
            .filter(|measured| {
                measured.context_size == context_size && self.history_starts_with(measured.tip)
            })
            .inspect(|&measured| self.measurement = Some(measured));
        let outcome = match loop_result {
            Ok(reason) => TurnOutcome::Completed {
                agent_id: self.agent_id,
                turn_id,
                usage: totals.usage,
                num_turns: self.num_turns,
                reason,
                cost: totals.cost,
                list_cost: totals.list_cost,
                context_size,
                context_window,
                measured_tip: measured.map(|measured| measured.measured()),
                request_end: self.request_end,
            },
            Err(AgentError::Cancelled) => {
                if cancelled && let Some(ended) = self.history.continue_cancelled_conversation() {
                    end_conversation_detached(&self.provider, ended, ConversationEnd::Cancelled);
                }
                let reason = match &self.cancel_reason_source {
                    Some(source) => source
                        .reason()
                        .unwrap_or(TurnCancellationReason::Interrupted),
                    None => TurnCancellationReason::User,
                };
                TurnOutcome::Cancelled {
                    agent_id: self.agent_id,
                    turn_id,
                    usage: totals.usage,
                    num_turns: self.num_turns,
                    reason,
                    cost: totals.cost,
                    list_cost: totals.list_cost,
                    context_size,
                    context_window,
                    request_end: self.request_end,
                }
            }
            Err(error) => TurnOutcome::Failed {
                agent_id: self.agent_id,
                turn_id,
                usage: totals.usage,
                num_turns: self.num_turns,
                failure: TurnFailure::from_agent_error(&error),
                cost: totals.cost,
                list_cost: totals.list_cost,
                context_size,
                context_window,
                request_end: self.request_end,
            },
        };
        self.emit_outcome(&outcome);
        outcome
    }

    /// The history holds all the next request sends, or has the answer to the
    /// last one after it.
    fn mark_request(&mut self) {
        let ids = &self.history.snapshot().ids;
        self.request_end = ids.iter().nth_back(usize::from(self.answered)).copied();
    }

    /// Drops what followed the request a resend repeats: its answer, and
    /// what a cancel appended. Fails when a compaction took the request away
    /// while the resend waited for its turn.
    async fn rewind_to_request(&mut self, end: MakimaId) -> Result<(), AgentError> {
        if !self.history.snapshot().ids.contains(&end) {
            return Err(AgentError::Config {
                message: ActorError::RequestGone.to_string(),
            });
        }
        let ended = self.history.input_batch().await.rewind_to(end);
        self.rollback_len = self.history.len().saturating_sub(1);
        self.show_rewound(ended);
        Ok(())
    }

    /// A resend saves the transcript in one record, together with the first
    /// message of the new attempt.
    fn check_replacement_size(&self) -> Result<(), AgentError> {
        if self.history.replacement_text_bytes() + RESEND_ANSWER_BYTES <= MAX_RECORD_BYTES {
            return Ok(());
        }
        Err(AgentError::Config {
            message: RESEND_TOO_LARGE.into(),
        })
    }

    /// Takes back what [`Self::rewind_to_request`] dropped.
    async fn restore_replaced(&mut self) {
        let ended = self.history.input_batch().await.restore_replaced();
        self.show_rewound(ended);
    }

    fn show_rewound(&mut self, ended: Option<Arc<str>>) {
        if let Some(ended) = ended {
            end_conversation_detached(&self.provider, ended, ConversationEnd::Rewound);
        }
        self.estimate_context();
        self.event_tx.try_send(AgentEvent::HistoryRewound {
            history: self.history.snapshot().clone(),
            context_size: self.context_size,
        });
    }

    fn estimate_context(&mut self) {
        if let Ok(context_size) = self.current_context(self.measurement) {
            self.context_size = context_size;
        }
    }

    /// Journals the turn's input after any compaction it waited for, so the
    /// input follows the replacement instead of being compacted into it.
    async fn take_input(&mut self, turn_id: TurnId, input: AgentInput) {
        let AgentInput {
            message,
            images,
            preamble,
            prompt: _,
            resend,
        } = input;
        let connecting_mcp_servers = self.turn_bindings.connecting_mcp_servers();
        let takes_news = resend.is_none() && !self.answered;
        let note = takes_news.then(|| self.pending_note()).flatten();
        let mut initial = self.history.input_batch().await;
        let mut messages = preamble;
        if takes_news && let Some(mailbox) = &self.mailbox {
            messages.extend(mailbox.drain());
        }
        messages.extend(note);
        if !message.trim().is_empty() || !images.is_empty() {
            let mut user_message = Message::user_with_images(message.clone(), images);
            if let Some(count) = connecting_mcp_servers {
                user_message.display_text = Some(if message.is_empty() {
                    IMAGE_PLACEHOLDER.into()
                } else {
                    message.clone()
                });
                append_mcp_notice(&mut user_message, count);
            }
            messages.push(user_message);
        }
        initial.append_turn_input(turn_id, messages);
        drop(initial);
        if resend.is_none() {
            self.mark_request();
        }
        // Observers read this event as "the turn has taken its input", so the
        // preamble has to be in the history they read before it goes out.
        if let Some(submission) = self
            .turn_inbox
            .as_ref()
            .and_then(|inbox| inbox.take_initial_submission())
        {
            let _ = self.event_tx.send(AgentEvent::QueueItemConsumed {
                text: submission.text,
                images: submission.images,
                mcp_startup_notice: connecting_mcp_servers,
                already_displayed: submission.already_displayed,
            });
        }
        info!(
            agent_id = %self.agent_id,
            %turn_id,
            model = %self.model.id,
            mode = ?self.mode,
            message_len = message.len(),
            "agent run started"
        );
    }

    /// Brings conditional tools up to date as the next request would see
    /// them, so what is measured, compacted or forked uses the same tools.
    async fn reconcile_request_tools(&self) {
        if let Some(turn) = &self.managed_turn {
            turn.manager().reconcile_request_tools(turn).await;
        }
    }

    /// A final reply that crossed the threshold left its compaction to the
    /// next turn. Runs before the input is journaled; a failure fails the
    /// turn, whose input then goes to the history for the next turn to retry
    /// with.
    async fn compact_before_turn(&mut self) -> Result<(), AgentError> {
        if !self.config.auto_compact || self.temporary_usage().is_some() || self.history.is_empty()
        {
            return Ok(());
        }
        self.reconcile_request_tools().await;
        self.context_size = self.current_context(self.measurement)?;
        if !self.over_threshold() {
            return Ok(());
        }
        info!(
            context_size = self.context_size,
            "compacting before the turn"
        );
        let mode = if self.repeat_request {
            self.in_turn()
        } else {
            CompactionMode::Standalone
        };
        self.do_compact(None, None, None, mode).await.map(drop)
    }

    fn bind_admission(&mut self) {
        self.mode_def = self
            .admission
            .as_ref()
            .map(|snapshot| snapshot.mode_def.clone())
            .unwrap_or_else(|| match &self.mode {
                AgentMode::Custom(id) => self.modes.get(id).map(Arc::new),
                _ => Some(Arc::new(self.modes.current(&self.mode))),
            });
        self.turn_bindings = match (&self.frozen_inputs, &self.admission) {
            (Some(frozen), _) => Arc::clone(&frozen.bindings),
            (None, Some(snapshot)) => Arc::clone(&snapshot.bindings),
            (None, None) => Arc::new(TurnToolBindings::capture(
                &self.registry,
                &self.local_tools,
                self.mcp.as_ref(),
            )),
        };
    }

    /// Prepares the provider before the pre-turn check, so the check uses
    /// the window of the model the turn sends to. Fails for a turn that its
    /// setup or a cancel has stopped already.
    async fn prepare_turn(&mut self) -> Result<(), AgentError> {
        if self.cancel.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        if let Some(error) = self.setup_error.take() {
            return Err(error);
        }
        if self.prepare_model().await? {
            self.event_tx.send(AgentEvent::ModelSwitched {
                model: self.model.id.clone(),
                context_window: self.model.context_window,
            })?;
        }
        Ok(())
    }

    /// Returns whether the provider switched the model.
    async fn prepare_model(&mut self) -> Result<bool, AgentError> {
        let Some(preparation) = self.provider.model_preparation() else {
            return Ok(false);
        };
        let prepared = self
            .cancel
            .race(preparation)
            .await
            .map_err(|_| AgentError::Cancelled)??
            .clone();
        let switched = self.model.id != prepared.model.id
            || self.model.context_window != prepared.model.context_window;
        self.provider = prepared.provider;
        self.model = Arc::new(prepared.model);
        Ok(switched)
    }

    /// The request this idle agent's next turn would send.
    pub async fn assemble_next_request(&mut self) -> Result<RequestInputs, AgentError> {
        self.bind_admission();
        self.prepare_model().await?;
        self.assemble_request_inputs()
    }

    fn assemble_request_inputs(&self) -> Result<RequestInputs, AgentError> {
        Ok(self.assemble_request()?.0)
    }

    /// The one assembly every request goes through, and the tools of the
    /// recorded prefix it sends that do not run.
    fn assemble_request(&self) -> Result<(RequestInputs, WithheldTools), AgentError> {
        if let Some(frozen) = &self.frozen_inputs {
            let inputs = RequestInputs {
                provider: Arc::clone(&self.provider),
                model: Arc::clone(&self.model),
                options: self.opts,
                ..RequestInputs::clone(frozen)
            };
            return Ok((inputs, WithheldTools::new()));
        }
        let (mut fresh, outside_mode) = self.fresh_request_inputs()?;
        let held = self.held_prefix(&fresh);
        let withheld = held
            .as_ref()
            .map(|prefix| prefix.withheld(&fresh, self.mode_tools(), self.tools.filter()))
            .unwrap_or_default();
        fresh.retain_tools(|name| !outside_mode.contains(name));
        Ok(match held {
            Some(prefix) => (prefix.inputs(fresh), withheld),
            None => (fresh, withheld),
        })
    }

    /// The tools the current mode allows, when it names them.
    fn mode_tools(&self) -> Option<&[String]> {
        self.mode_def.as_ref()?.tools.as_deref()
    }

    /// Whether this agent is the root of its session, whose prefix alone
    /// `/reload-context` rebuilds. An agent the journal has no record of
    /// counts as one.
    fn is_session_root(&self) -> bool {
        let Some(journal) = self.history.journal() else {
            return true;
        };
        journal
            .projection()
            .agent_revisions
            .iter()
            .rev()
            .find(|(_, record)| record.id == self.agent_id)
            .is_none_or(|(_, record)| record.parent.is_none())
    }

    /// The id of the history's first message, which only a compaction
    /// changes.
    fn history_origin(&self) -> Option<MakimaId> {
        self.history.snapshot().ids.first().copied()
    }

    /// The recorded prefix, while requests under {fresh} still send it.
    fn held_prefix(&self, fresh: &RequestInputs) -> Option<Arc<RequestPrefix>> {
        self.prefix
            .as_ref()
            .filter(|_| self.frozen_inputs.is_none())?
            .get()
            .filter(|prefix| prefix.holds_for(fresh))
    }

    /// {frame} with the model the identity line names, when the system
    /// prompt has that line.
    fn framed(&self, frame: &PromptFrame) -> PromptFrame {
        if self.exact_system || self.prompt_slots.text(TextId::ModelIdentity).is_none() {
            frame.clone()
        } else {
            frame.with_model(&self.model.id)
        }
    }

    /// The note the next request brings while the prefix holds.
    fn pending_note(&self) -> Option<Message> {
        let (fresh, _) = self.fresh_request_inputs().ok()?;
        let prefix = self
            .held_prefix(&fresh)
            .filter(|prefix| prefix.holds_history(self.history_origin()))?;
        prefix.note(
            self.history.as_slice(),
            &self.framed(&self.frames.current),
            self.prompt_slots.text(TextId::ChangedValues),
        )
    }

    /// Records a new prefix at a rebuild point, and lands what the model
    /// has not been told yet: how the tools changed at a rebuild, and the
    /// prompt values that changed since the prefix.
    async fn settle_prefix(&mut self) -> Result<(), AgentError> {
        let Some(slot) = self.prefix.clone().filter(|_| self.frozen_inputs.is_none()) else {
            return Ok(());
        };
        let (fresh, _) = self.fresh_request_inputs()?;
        let origin = self.history_origin();
        let held = self
            .held_prefix(&fresh)
            .filter(|prefix| prefix.holds_history(origin));
        let prefix = match held {
            Some(prefix) => {
                if self.is_session_root()
                    && prefix.untold_tool_change(&fresh, self.mode_tools(), self.tools.filter())
                {
                    self.post_notice(TOOLS_CHANGED_NOTICE);
                }
                prefix
            }
            None => {
                let prefix = Arc::new(RequestPrefix::new(
                    &fresh,
                    &self.framed(&self.frames.system),
                    origin,
                ));
                self.journal_prefix(&prefix, &fresh);
                let previous = slot.last();
                slot.set(Arc::clone(&prefix));
                if let Some(note) = previous.and_then(|previous| prefix.tool_note(&previous)) {
                    self.history.push(note).await?;
                }
                prefix
            }
        };
        if let Some(note) = prefix.note(
            self.history.as_slice(),
            &self.framed(&self.frames.current),
            self.prompt_slots.text(TextId::ChangedValues),
        ) {
            self.history.push(note).await?;
        }
        Ok(())
    }

    /// Keeps the prefix in the journal, unless its last record is the same.
    fn journal_prefix(&mut self, prefix: &RequestPrefix, inputs: &RequestInputs) {
        let Some(journal) = self.history.journal().cloned() else {
            return;
        };
        let Some(content) = prefix.record(inputs) else {
            return;
        };
        let hash = digest(content.as_bytes());
        if journal.recorded_context(self.agent_id, REQUEST_PREFIX_SOURCE) == Some(hash.clone()) {
            return;
        }
        self.history.record_changes(vec![JournalChange {
            agent: Some(self.agent_id),
            generation: 0,
            change: StateChange::Context {
                source: REQUEST_PREFIX_SOURCE.into(),
                hash,
                content,
            },
        }]);
    }

    fn post_notice(&self, text: &str) {
        let post = Post {
            text: text.into(),
            level: PostLevel::Warn,
            agent: None,
        };
        if let Some(journal) = self.history.journal() {
            journal.record_post(self.agent_id, post.clone());
        }
        let _ = self.event_tx.send(AgentEvent::Post(post));
    }

    /// The request this agent's setup builds now, as a new prefix would
    /// record it: with the tools the mode leaves out, which come second.
    fn fresh_request_inputs(&self) -> Result<(RequestInputs, HashSet<String>), AgentError> {
        let tools = self.model_request_tools()?;
        let mut system = self.system.clone();
        if !self.exact_system
            && let Some(identity) = self.prompt_slots.model_identity(&self.model)
        {
            if !system.is_empty() {
                system.push_str("\n\n");
            }
            system.push_str(&identity);
        }
        let mut inputs = RequestInputs::new(
            system,
            tools.definitions,
            Arc::clone(&self.turn_bindings),
            tools.attachments,
            Arc::clone(&self.local_tools),
            self.mcp.clone(),
            Arc::clone(&self.provider),
            Arc::clone(&self.model),
            self.opts,
        );
        inputs.attachment_owner = Some(self.agent_id);
        Ok((inputs, tools.outside_mode))
    }

    fn record_request(&self, inputs: RequestInputs, messages: Arc<Vec<Message>>) {
        if let Some(turn) = self
            .managed_turn
            .as_ref()
            .filter(|turn| turn.agent_id() == self.agent_id)
        {
            turn.manager()
                .record_request(turn, Arc::new(RequestBaseline { inputs, messages }));
        }
    }

    /// What joined the turn and was not sent yet goes to the history, and
    /// admission closes in the same step so nothing joins after. Only a
    /// cancelled turn discards it, unless the user stopped the whole session.
    async fn keep_joined(&mut self) {
        self.compaction_pending = false;
        if let Err(error) = self.consume_instructions(true).await {
            warn!(%error, agent_id = %self.agent_id, "accepted input could not be kept");
        }
    }

    /// A request that was sent cannot be taken back, so the cap stops the next
    /// attempt, a retry too. All agents of the run share it, and what they have
    /// in flight when it is reached still lands on top.
    fn spending_cap(&self) -> impl Fn() -> Result<(), AgentError> + Send + Sync + use<> {
        let cap = self.config.max_budget_usd.map(|max| {
            let journal = match self.temporary_usage() {
                Some(temporary) => temporary.journal(),
                None => self.history.journal().cloned(),
            };
            (max, journal)
        });
        let agent_id = self.agent_id;
        move || {
            let Some((max, journal)) = &cap else {
                return Ok(());
            };
            let spent = journal.as_ref().map_or(0.0, |journal| journal.run_cost());
            if spent < *max {
                return Ok(());
            }
            warn!(spent, max, %agent_id, "spending cap reached");
            Err(AgentError::Aborted {
                reason: format!("{BUDGET_SPENT}: ${} of ${max}", format_dollars(spent)),
            })
        }
    }

    fn is_suspended(&self) -> bool {
        self.cancel_reason_source
            .as_ref()
            .is_some_and(ReasonedCancelToken::is_suspended)
    }

    async fn land_mailbox(&mut self) {
        let Some(mailbox) = &self.mailbox else {
            return;
        };
        let mut history = self.history.input_batch().await;
        for message in mailbox.drain() {
            history.push(message);
        }
    }

    /// Runs again, or closes as interrupted, the calls of the last reply
    /// that a restart left without a result.
    async fn resume_pending_calls(&mut self) -> Result<(), AgentError> {
        if super::history::pending_tool_calls(self.history.as_slice()).is_empty() {
            return Ok(());
        }
        let ctx = self.tool_context()?;
        tool_dispatch::resume_tool_calls(
            &mut self.recent_calls,
            self.history.reborrow(),
            &self.event_tx,
            &ctx,
            self.cancel_reason_source.as_ref(),
        )
        .await?;
        self.check_tool_abort()
    }

    async fn run_loop(&mut self) -> Result<DoneReason, AgentError> {
        let mut completion_recovery_attempts = 0;
        loop {
            if self.cancel.is_cancelled() {
                return Err(AgentError::Cancelled);
            }
            if let Some(max) = self.config.max_turns
                && self.num_turns >= max
            {
                if self.pending_instruction_request
                    || self.turn_inbox.as_ref().is_some_and(|inbox| {
                        !inbox.finish_instructions() || inbox.has_unsubmitted_instructions()
                    })
                {
                    return Err(AgentError::Config {
                        message: INSTRUCTION_BUDGET_EXHAUSTED.into(),
                    });
                }
                if let Some(check) = &self.completion_check {
                    match check().map_err(|message| AgentError::Config { message })? {
                        None => {}
                        Some(_) => {
                            return Err(
                                self.completion_exhaustion(REQUIRED_OUTPUT_BUDGET_EXHAUSTED)
                            );
                        }
                    }
                }
                return Ok(DoneReason::MaxTurns);
            }
            let progress = if std::mem::take(&mut self.answered) {
                if let Some(inbox) = &self.turn_inbox {
                    inbox.instructions_submitted();
                }
                TurnProgress::Done(DoneReason::EndTurn)
            } else {
                self.spending_cap()()?;
                self.turn().await?
            };
            match progress {
                TurnProgress::Continue => {}
                TurnProgress::Done(reason) => {
                    if self.cancel.is_cancelled() {
                        return Err(AgentError::Cancelled);
                    }
                    if self.consume_instruction_inbox().await? {
                        continue;
                    }
                    if let Some(inbox) = &self.turn_inbox
                        && inbox.has_unsubmitted_instructions()
                    {
                        continue;
                    }
                    if let Some(check) = &self.completion_check
                        && let Some(message) =
                            check().map_err(|message| AgentError::Config { message })?
                    {
                        if let Some(max) = self.config.max_turns
                            && self.num_turns >= max
                        {
                            return Err(
                                self.completion_exhaustion(REQUIRED_OUTPUT_BUDGET_EXHAUSTED)
                            );
                        }
                        if completion_recovery_attempts >= MAX_COMPLETION_RECOVERY_ATTEMPTS {
                            return Err(self.completion_exhaustion(COMPLETION_RECOVERY_EXHAUSTED));
                        }
                        completion_recovery_attempts += 1;
                        self.compact_if_pending().await?;
                        self.history.push(Message::user(message)).await?;
                        continue;
                    }
                    if let Some(inbox) = self.turn_inbox.clone() {
                        self.cancel
                            .race(inbox.join_children())
                            .await
                            .map_err(|_| AgentError::Cancelled)?;
                        if !inbox.finish() {
                            if self
                                .config
                                .max_turns
                                .is_some_and(|max| self.num_turns >= max)
                                && inbox.finish_instructions()
                            {
                                return Ok(reason);
                            }
                            if inbox.is_managed_child() && !inbox.has_unsubmitted_instructions() {
                                self.invalidate_reports();
                                self.compact_if_pending().await?;
                                if let Some(note) = self.prompt_slots.text(TextId::LateReports) {
                                    self.history.push(Message::user(note.into())).await?;
                                }
                            }
                            continue;
                        }
                    }
                    return Ok(reason);
                }
            }
        }
    }

    #[cfg(test)]
    fn request_tools(&self) -> Result<Value, AgentError> {
        let (mut inputs, outside_mode) = self.fresh_request_inputs()?;
        inputs.retain_tools(|name| !outside_mode.contains(name));
        Ok(inputs.schemas)
    }

    fn model_request_tools(&self) -> Result<ModelRequestTools, AgentError> {
        let def = self.mode_def.as_ref().ok_or_else(|| AgentError::Config {
            message: format!("mode '{}' is not defined", self.mode.id().key()),
        })?;
        let mut ctx = self.tool_context()?;
        let candidates = self.tools.attachable();
        let manager = match &self.managed_turn {
            Some(turn) => (turn.agent_id() == self.agent_id).then(|| turn.manager()),
            None => self.attachment_manager.clone(),
        };
        let mut attachments = manager
            .filter(|_| !candidates.is_empty())
            .map(|manager| manager.tool_attachments(self.agent_id, candidates))
            .unwrap_or_default();
        let mut tools = Cow::Borrowed(self.tools.definitions());
        if !attachments.is_empty() {
            // Add in registry-definition order, not activation or hash order.
            // A host tool sharing the name must never publish this schema.
            attachments.retain(|name, _| !self.local_tools.contains_key(name));
            if let Some(definitions) = tools.to_mut().as_array_mut() {
                definitions.extend(
                    candidates
                        .iter()
                        .filter(|(entry, _)| attachments.contains_key(entry.name()))
                        .map(|(_, def)| def.clone()),
                );
            }
        }
        if let Some(mcp) = &self.mcp {
            self.turn_bindings
                .extend_mcp_tools(mcp, &ctx.tool_filter, tools.to_mut());
        }
        if !attachments.is_empty() {
            ctx.advertised_attachments = Some(Arc::new(attachments));
        }
        if let Some(definitions) = tools.to_mut().as_array_mut() {
            definitions.retain(|definition| {
                definition
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|name| tool_dispatch::offered_in_any_mode(&ctx, name))
            });
        }
        let outside_mode = if def.tools.is_some() {
            tools
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|definition| definition["name"].as_str())
                .filter(|name| !tool_dispatch::mode_allows(&ctx, name))
                .map(str::to_owned)
                .collect()
        } else {
            HashSet::new()
        };
        // The answering batch may dispatch only the attachments that actually
        // survived all publication filters. A retry never rebuilds this pair.
        let attachments = ctx.advertised_attachments.and_then(|mut attachments| {
            Arc::make_mut(&mut attachments).retain(|name, _| {
                tools
                    .as_array()
                    .is_some_and(|defs| defs.iter().any(|def| def["name"].as_str() == Some(name)))
            });
            (!attachments.is_empty()).then_some(attachments)
        });
        Ok(ModelRequestTools {
            definitions: tools.into_owned(),
            attachments,
            outside_mode,
        })
    }

    async fn turn(&mut self) -> Result<TurnProgress, AgentError> {
        if self.cancel.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        self.compact_if_pending().await?;
        if !self.repeat_request {
            self.consume_turn_inbox().await?;
            self.settle_prefix().await?;
        }
        // A cancel while this is saved leaves what the request was to take in.
        self.mark_request();
        self.save_history().await?;
        self.pending_instruction_request = false;
        self.reconcile_request_tools().await;
        let (mut inputs, withheld) = self.assemble_request()?;
        self.withheld_tools = Arc::new(withheld);
        let sent_inputs = inputs.overhead_tokens();
        if let Some(inbox) = &self.turn_inbox {
            inbox.instructions_submitted();
        }
        let messages = Arc::clone(&self.history.snapshot().messages);
        let owed = self.temporary_usage().map(TemporaryUsage::owe);
        let delivery = RequestDeliveryTracker::new();
        let system = std::mem::take(&mut inputs.system);
        let call_ids = self.history.call_ids();
        let spending_cap = self.spending_cap();
        let result = {
            let managed = self.managed_turn.as_ref();
            let request_tools = &mut inputs;
            let mut stream = pin!(stream_with_retry(
                &*self.provider,
                Conversation {
                    id: Arc::clone(self.history.conversation_id()),
                    purpose: match self.temporary_usage() {
                        None => InvocationPurpose::Agent,
                        Some(usage) if usage.serves_compaction() => InvocationPurpose::Compaction,
                        Some(_) => InvocationPurpose::Temporary,
                    },
                    agent_id: Some(self.agent_id.to_string().into()),
                    previous: self.history.conversation().previous.clone(),
                    cwd: self.admitted_cwd().map(|cwd| cwd.to_string_lossy().into()),
                },
                &self.model,
                &messages,
                &system,
                move || request_tools.publish(managed),
                &call_ids,
                &self.event_tx,
                &self.cancel,
                self.opts,
                self.session_id.as_ref(),
                self.timeouts.retry,
                &delivery,
                &spending_cap,
            ));
            // Marked the moment the provider's server has the request, so a
            // cancelled or failed stream still leaves its lineage behind. The
            // history is untouched until the stream ends, so its length is the
            // request's.
            let early = future::or(async { Some((&mut stream).await) }, async {
                delivery.delivered().await;
                None
            })
            .await;
            let marked = early.is_none();
            if marked {
                self.history.mark_sent();
            }
            let result = match early {
                Some(result) => result,
                None => stream.await,
            };
            if !marked && delivery.is_delivered() {
                self.history.mark_sent();
            }
            result
        };
        inputs.system = system;
        let attachments = inputs.attachments.clone();
        let request = inputs.fingerprint();
        let request_tip = self.history.tip();
        if delivery.is_delivered() {
            self.record_request(inputs, messages);
        }
        let mut response = match result {
            Ok(r) => {
                self.reauth_attempts = 0;
                self.repeat_request = false;
                r
            }
            Err(StreamError::Cancelled { streamed }) => {
                let streamed = streamed.trim_end();
                if !streamed.is_empty() && !self.is_suspended() {
                    self.history.push_observation(Message {
                        role: Role::Assistant,
                        content: vec![ContentBlock::Text {
                            text: format!("{streamed}\n\n{CANCELLED_TEXT_NOTE}"),
                        }],
                        ..Default::default()
                    })?;
                }
                return Err(AgentError::Cancelled);
            }
            // A temporary agent works for its creator without a frontend of
            // its own, so nobody would see its login prompt: it fails, and
            // its creator handles the provider error.
            Err(StreamError::Other(e))
                if self.interactive_reauth
                    && self.temporary_usage().is_none()
                    && e.is_auth_error() =>
            {
                return self.wait_for_reauth(e).await;
            }
            Err(StreamError::Other(e)) => {
                error!(error = %e, model = %self.model.id, self.num_turns, "stream_message failed");
                return Err(e);
            }
        };
        self.num_turns += 1;
        let too_deep = tool_dispatch::take_deep_inputs(&mut response.message);

        let has_tools = response.message.has_tool_calls();
        let stop_reason = response.stop_reason;
        info!(
            input_tokens = response.usage.input,
            output_tokens = response.usage.output,
            cache_creation = response.usage.cache_creation,
            cache_read = response.usage.cache_read,
            has_tools,
            self.num_turns,
            model = %self.model.id,
            stop_reason = stop_reason.map_or("none", Into::into),
            "API response received"
        );

        self.context_size = response.usage.total_input();
        self.measured = None;
        self.emit_turn_complete(&response)?;
        drop(owed);

        if has_tools {
            let history_len_before = self.history.len();
            self.process_tool_calls(response, &too_deep, attachments)
                .await?;
            self.check_tool_abort()?;
            // No request carries a round that a cancel cut short, so a
            // resend drops it with the rest of what the cancel left.
            if !self.cancel.is_cancelled() {
                // A plugin's note can land between tool rounds; the model gets
                // it with the results instead of waiting for the next turn.
                self.land_mailbox().await;
                self.mark_request();
            }
            self.context_size += estimate_message_tokens(
                &self.history.as_slice()[history_len_before..],
                &self.model.image_limits,
            );
            // Tools the round changed reach the next request: count them
            // in the measured size before deciding whether to compact.
            self.reconcile_request_tools().await;
            let next = self.assemble_request_inputs()?;
            self.context_size = self
                .context_size
                .saturating_sub(sent_inputs)
                .saturating_add(next.overhead_tokens());
        } else {
            let reply = if response.message.first_text_content().is_some() {
                // The provider measured the request, not the reply it sent
                // back, so the reply is estimated with whatever follows. A
                // stream that reported no usage measured nothing.
                self.measured =
                    request_tip
                        .filter(|_| self.context_size > 0)
                        .map(|tip| ContextMeasurement {
                            tip,
                            request,
                            context_size: self.context_size,
                        });
                response.message
            } else if self.recover_stalled_turn().await? {
                return Ok(TurnProgress::Continue);
            } else {
                Message::empty_marker()
            };

            // A compaction's helper keeps a truncated reply. Its strategy reads
            // the stop reason and decides, as a fork of a full window has no
            // room to go on.
            if stop_reason == Some(StopReason::MaxTokens)
                && self.num_turns <= self.config.max_continuation_turns
                && !self.serves_compaction()
                && let Some(prompt) = self
                    .prompt_slots
                    .text(TextId::OutputLimit)
                    .map(str::to_owned)
            {
                warn!(
                    self.num_turns,
                    "response truncated (max_tokens), re-prompting"
                );
                self.push_unfinished_reply(reply, prompt).await;
                return Ok(TurnProgress::Continue);
            }
            self.history.push_observation(reply)?;
        }

        if has_tools {
            if !self.try_auto_compact().await? {
                self.handle_queued_command().await?;
            }
            return Ok(TurnProgress::Continue);
        }
        // A final reply keeps its answer intact: the compaction waits for the
        // next request, in this turn or the next one.
        self.compaction_pending = true;
        if self.handle_queued_command().await? {
            return Ok(TurnProgress::Continue);
        }
        Ok(TurnProgress::Done(stop_reason.into()))
    }

    async fn wait_for_reauth(&mut self, err: AgentError) -> Result<TurnProgress, AgentError> {
        if self.reauth_attempts >= MAX_REAUTH_ATTEMPTS {
            error!(error = %err, attempts = self.reauth_attempts, "max re-auth attempts reached");
            return Err(err);
        }
        let Some(answers) = &self.answers else {
            error!(error = %err, model = %self.model.id, self.num_turns, "stream_message failed");
            return Err(err);
        };
        self.reauth_attempts += 1;
        warn!(error = %err, attempt = self.reauth_attempts, "auth error, waiting for re-authentication");
        let pending = answers.register(self.agent_id);
        self.event_tx
            .send(AgentEvent::AuthRequired { ask: pending.key() })?;
        match self.cancel.race(pending.recv()).await {
            Ok(Ok(answer)) if answer.is_empty() => {
                // The user logged in somewhere else, so what is known here is old.
                self.provider.reload_auth().await?;
                self.provider.refresh_auth().await?;
                Ok(TurnProgress::Continue)
            }
            _ => Err(AgentError::Cancelled),
        }
    }

    fn emit_turn_complete(&self, response: &StreamResponse) -> Result<(), AgentError> {
        let fast = self.model.clamp(self.opts).fast;
        let cost = self.model.billed_cost(&response.usage, fast);
        let list_cost = self.model.list_cost(&response.usage, fast);
        self.ledger.add(response.usage, cost, list_cost);
        self.history
            .record_usage(&self.model.id, response.usage, cost);
        if let Some(temporary) = self.temporary_usage() {
            temporary.charge(&self.model.id, response.usage, cost, list_cost);
        }
        self.event_tx
            .send(AgentEvent::TurnComplete(Box::new(TurnCompleteEvent {
                message: response.message.clone(),
                usage: response.usage,
                model: self.model.id.clone(),
                cost,
                context_size: Some(self.context_size),
                context_window: self.model.context_window,
            })))
    }

    fn emit_outcome(&self, outcome: &TurnOutcome) {
        let retryable = match outcome {
            TurnOutcome::Failed { failure, .. } => Some(failure.retryable),
            TurnOutcome::Completed { .. } | TurnOutcome::Cancelled { .. } => None,
        };
        info!(
            agent_id = %outcome.agent_id(),
            turn_id = %outcome.turn_id(),
            num_turns = outcome.num_turns(),
            total_input = outcome.usage().input,
            total_output = outcome.usage().output,
            ?retryable,
            outcome = match outcome {
                TurnOutcome::Completed { .. } => "completed",
                TurnOutcome::Failed { .. } => "failed",
                TurnOutcome::Cancelled { .. } => "cancelled",
            },
            "agent run terminalized"
        );
        if self.defer_outcome {
            return;
        }
        if let Err(error) = self.event_tx.send(AgentEvent::TurnOutcome(outcome.clone())) {
            error!(
                agent_id = %outcome.agent_id(),
                turn_id = %outcome.turn_id(),
                %error,
                "terminal outcome delivery failed"
            );
        }
    }

    async fn push_unfinished_reply(&mut self, reply: Message, prompt: String) {
        let prompt = Message::synthetic(prompt);
        let mut history = self.history.input_batch().await;
        history.push_unfinished_reply(reply, prompt);
    }

    /// The turn came back without text. Returns true when the model was nudged
    /// to try again, with [`Message::empty_marker`] in place of its reply.
    async fn recover_stalled_turn(&mut self) -> Result<bool, AgentError> {
        let nudges = self.history.recent_nudges();
        if self.config.max_continuation_turns == 0
            || nudges >= MAX_NUDGES
            || !self.history.has_recent_tool_results(RECENT_TOOL_WINDOW)
        {
            return Ok(false);
        }
        let Some(prompt) = self
            .prompt_slots
            .text(TextId::EmptyResponse)
            .map(str::to_owned)
        else {
            return Ok(false);
        };

        warn!(
            nudges = nudges + 1,
            "empty response after tool calls, nudging model to continue"
        );
        self.push_unfinished_reply(Message::empty_marker(), prompt)
            .await;
        self.event_tx.send(AgentEvent::Nudge)?;
        Ok(true)
    }

    /// A pre-tool-call hook aborted the turn during the last tool round.
    fn check_tool_abort(&self) -> Result<(), AgentError> {
        match self.tool_abort.get() {
            Some(reason) => Err(AgentError::Aborted {
                reason: reason.clone(),
            }),
            None => Ok(()),
        }
    }

    async fn process_tool_calls(
        &mut self,
        response: StreamResponse,
        too_deep: &[String],
        attachments: Option<Arc<HashMap<String, ToolActivation>>>,
    ) -> Result<(), AgentError> {
        let mut ctx = self.tool_context()?;
        ctx.advertised_attachments = attachments;
        tool_dispatch::process_tool_calls(
            response,
            too_deep,
            &mut self.recent_calls,
            self.history.reborrow(),
            &self.event_tx,
            &ctx,
            self.cancel_reason_source.as_ref(),
        )
        .await
    }

    /// The working directory comes only from the turn's admission: a turn the
    /// actor never admitted has no directory to run tools in.
    pub fn tool_context(&self) -> Result<ToolContext, AgentError> {
        let cwd = self.admitted_cwd().ok_or_else(|| AgentError::Config {
            message: NO_ADMITTED_CWD_ERR.into(),
        })?;
        Ok(self.tool_context_at(cwd))
    }

    fn admitted_cwd(&self) -> Option<PathBuf> {
        self.admission
            .as_ref()
            .and_then(|admission| admission.prompt_inputs.as_ref())
            .map(|inputs| inputs.cwd.clone())
    }

    pub fn tool_context_at(&self, cwd: PathBuf) -> ToolContext {
        ToolContext {
            execution_agent_id: Some(self.agent_id),
            provider: Arc::clone(&self.provider),
            model: Arc::clone(&self.model),
            event_tx: self.event_tx.clone(),
            mode: self.mode.clone(),
            mode_def: self.mode_def.clone(),
            question_mode: self.question_mode,
            interactive_reauth: self.interactive_reauth,
            session_id: self.session_id.clone(),
            cwd,
            call: None,
            // Nobody sees a temporary agent's prompts: a call that needs one
            // is denied instead of waiting forever.
            answers: self
                .answers
                .clone()
                .filter(|_| self.temporary_usage().is_none()),
            loaded_instructions: self.loaded_instructions.clone(),
            cancel: self.cancel.clone(),
            mcp: self.mcp.clone(),
            deadline: Deadline::default(),
            config: self.config.clone(),
            tool_filter: Arc::clone(self.tools.filter()),
            request_tools: Some(self.tools.clone()),
            tool_output_lines: self.tool_output_lines,
            output_mode: ToolOutputMode::Compact,
            permissions: Arc::clone(&self.permissions),
            timeouts: self.timeouts,
            file_tracker: Arc::clone(&self.file_tracker),
            prompt_slots: Arc::clone(&self.prompt_slots),
            root_context: self.root_context.clone(),
            modes: Arc::clone(&self.modes),
            opts: self.opts,
            subagent_cancels: Arc::clone(&self.subagent_cancels),
            ledger: Arc::clone(&self.ledger),
            registry: Arc::clone(&self.registry),
            workflow: self.workflow,
            audience: self.audience,
            local_tools: Arc::clone(&self.local_tools),
            local_tool_capture: self.local_tool_capture.clone(),
            turn_bindings: Arc::clone(&self.turn_bindings),
            model_policy: Arc::clone(&self.model_policy),
            providers: Arc::clone(&self.providers),
            file_write_locks: Arc::clone(&self.file_write_locks),
            offload: self.offload.clone(),
            pending_output_limits: None,
            write_lock_chain: Arc::new(Vec::new()),
            managed_turn: self.managed_turn.clone(),
            advertised_attachments: None,
            tool_claim: None,
            pre_tool_call: self.registry.pre_tool_call_hook(),
            tool_abort: Arc::clone(&self.tool_abort),
            withheld_tools: Arc::clone(&self.withheld_tools),
        }
    }

    fn temporary_usage(&self) -> Option<&TemporaryUsage> {
        self.managed_turn
            .as_ref()
            .and_then(CurrentManagedTurn::temporary_usage)
    }

    fn serves_compaction(&self) -> bool {
        self.temporary_usage()
            .is_some_and(TemporaryUsage::serves_compaction)
    }

    /// Temporary agents never compact: an oversized request surfaces as a
    /// context overflow their creator handles.
    async fn try_auto_compact(&mut self) -> Result<bool, AgentError> {
        if !self.config.auto_compact || self.temporary_usage().is_some() || !self.over_threshold() {
            return Ok(false);
        }
        info!(context_size = self.context_size, "auto-compacting");
        self.do_compact(None, None, None, self.in_turn()).await?;
        Ok(true)
    }

    fn over_threshold(&self) -> bool {
        self.exceeds_threshold(self.context_size)
    }

    fn exceeds_threshold(&self, context_size: u32) -> bool {
        compaction::exceeds_threshold(
            context_size,
            &self.model,
            &self.config,
            self.registry
                .compaction_strategy()
                .as_deref()
                .map(Box::as_ref),
            self.compaction.as_deref(),
        )
    }

    fn history_starts_with(&self, tip: HistoryTip) -> bool {
        self.history
            .snapshot()
            .ids
            .get(..tip.len)
            .is_some_and(|measured| HistoryTip::of(measured) == Some(tip))
    }

    /// The context the next request would carry. A {measurement} vouches
    /// for the request it measured while the history still starts with that
    /// request and the next one would be sent with the same inputs; what
    /// came after it, the reply it measured included, is estimated.
    /// Otherwise everything is estimated: messages, system prompt and tools.
    fn current_context(&self, measurement: Option<ContextMeasurement>) -> Result<u32, AgentError> {
        let inputs = self.assemble_request_inputs()?;
        Ok(
            match measurement.filter(|measurement| {
                self.history_starts_with(measurement.tip)
                    && inputs.fingerprint() == measurement.request
            }) {
                Some(measurement) => {
                    measurement
                        .context_size
                        .saturating_add(estimate_message_tokens(
                            &self.history.as_slice()[measurement.tip.len..],
                            &inputs.model.image_limits,
                        ))
                }
                None => {
                    estimate_message_tokens(self.history.as_slice(), &inputs.model.image_limits)
                        .saturating_add(inputs.overhead_tokens())
                }
            },
        )
    }

    /// The final reply left a compaction pending and the turn sends another
    /// request: compact before anything is appended, as right after a tool
    /// round, counting the reply the provider did not measure.
    async fn compact_if_pending(&mut self) -> Result<(), AgentError> {
        if std::mem::take(&mut self.compaction_pending) {
            if self.unprepared {
                self.prepare_turn().await?;
                self.unprepared = false;
            }
            self.reconcile_request_tools().await;
            let context_size = self.current_context(self.measured)?;
            if self.exceeds_threshold(context_size) {
                self.context_size = context_size;
                self.try_auto_compact().await?;
            }
        }
        Ok(())
    }

    /// A compaction inside the turn, which goes on with the plugin's text.
    fn in_turn(&self) -> CompactionMode {
        CompactionMode::InTurn(
            self.prompt_slots
                .text(TextId::CompactionContinue)
                .map(str::to_owned),
        )
    }

    /// Runs a compaction for this agent and settles it: {op} is the queued
    /// `/compact` it answers, `None` an automatic or deferred one. {cancel}
    /// cancels this compaction alone; the turn then goes on. Returns whether
    /// it compacted the history.
    async fn do_compact(
        &mut self,
        instructions: Option<&str>,
        op: Option<MakimaId>,
        cancel: Option<CancelToken>,
        mode: CompactionMode,
    ) -> Result<bool, AgentError> {
        let own_cancel = cancel.is_some();
        self.reconcile_request_tools().await;
        let strategy = compaction::strategy_name(self.compaction.as_deref(), &self.config);
        self.event_tx.try_send(AgentEvent::CompactionStarted {
            strategy: strategy.clone(),
            context_size: self.context_size,
            context_window: self.model.context_window,
        });
        let call = CompactionCall {
            strategy,
            instructions: compaction::compaction_instructions(&self.config, instructions),
            context_size: self.context_size,
            context_window: Some(self.model.context_window),
            invocation: CompactionInvocation::new(
                self.agent_id,
                self.history.snapshot().clone(),
                self.assemble_request_inputs()
                    .inspect_err(|error| {
                        warn!(agent_id = %self.agent_id, %error, "compacting without request inputs");
                    })
                    .ok(),
                self.managed_turn.clone(),
                cancel.unwrap_or_else(|| self.cancel.clone()),
            ),
        };
        let report = compaction::run_compaction(
            self.history.reborrow(),
            self.registry.compaction_strategy(),
            call,
            mode,
            &self.config,
            &self.provider,
            None,
        )
        .await;
        let outcome = match &self.compactions {
            Some(settler) => {
                // One the turn's suspension stopped stays queued for after
                // restart; the settler knows when the user cancelled it first.
                let interrupted =
                    matches!(report.outcome, CompactionOutcome::Cancelled) && self.is_suspended();
                settler
                    .settle(op, report, interrupted, &self.event_tx, &self.ledger)
                    .await
            }
            None => {
                let outcome = report.outcome.clone();
                let totals = report.usage.totals();
                self.ledger.add(totals.usage, totals.cost, totals.list_cost);
                self.event_tx.send(AgentEvent::CompactionDone {
                    status: outcome.status(),
                    context_size: outcome.context_size(),
                    summary: report.installed_summary(),
                    error: match &outcome {
                        CompactionOutcome::Failed { message } => Some(message.clone()),
                        _ => None,
                    },
                    cost: totals.cost,
                    reported: false,
                })?;
                outcome
            }
        };
        match outcome {
            CompactionOutcome::Completed { context_size } => {
                self.compaction_pending = false;
                self.context_size = context_size;
                self.rollback_len = self.history.len();
                self.mark_request();
                Ok(true)
            }
            CompactionOutcome::Failed { message } => Err(AgentError::Compaction { message }),
            CompactionOutcome::Cancelled if own_cancel && !self.cancel.is_cancelled() => Ok(false),
            CompactionOutcome::Cancelled => Err(AgentError::Cancelled),
        }
    }

    fn invalidate_reports(&self) {
        if let Some(capture) = &self.local_tool_capture {
            *capture.lock_unpoisoned() = None;
        }
        if let Some(callback) = &self.instruction_consumed_callback {
            callback();
        }
    }

    async fn consume_instruction_inbox(&mut self) -> Result<bool, AgentError> {
        self.consume_instructions(false).await
    }

    /// Takes the instructions waiting in the inbox into the history; with
    /// {seal}, closes admission in the same step, so nothing can join after
    /// the last instructions were taken.
    async fn consume_instructions(&mut self, seal: bool) -> Result<bool, AgentError> {
        let Some(inbox) = self.turn_inbox.clone() else {
            return Ok(false);
        };
        let mut history = self.history.input_batch().await;
        let instructions = if seal {
            inbox.seal_presented_instructions()
        } else {
            inbox.drain_presented_instructions()
        };
        let consumed = !instructions.is_empty();
        let compacted = if consumed && self.compaction_pending {
            drop(history);
            let compacted = self.compact_if_pending().await;
            history = self.history.input_batch().await;
            compacted
        } else {
            Ok(())
        };
        consume_presented_inputs(
            &mut history,
            &self.event_tx,
            self.mailbox.as_ref(),
            self.prompt_slots.text(TextId::Interrupt),
            instructions.into_iter().map(|(presentation, input)| {
                (
                    crate::PresentedInput {
                        input,
                        already_displayed: presentation.already_displayed,
                    },
                    presentation.journal_id.map(|id| (presentation.turn_id, id)),
                )
            }),
            || {
                self.pending_instruction_request = true;
                if let Some(capture) = &self.local_tool_capture {
                    *capture.lock_unpoisoned() = None;
                }
                if let Some(callback) = &self.instruction_consumed_callback {
                    callback();
                }
            },
        )?;
        if consumed {
            self.mark_request();
        }
        compacted?;
        Ok(consumed)
    }

    async fn consume_turn_inbox(&mut self) -> Result<(), AgentError> {
        self.consume_instruction_inbox().await?;
        if let Some(inbox) = self.turn_inbox.clone() {
            let mut error = None;
            inbox.commit_completions(&mut |message| {
                if let Err(failure) = self.history.push_observation(message) {
                    error = Some(failure.into());
                }
            });
            if let Some(error) = error {
                return Err(error);
            }
        }
        Ok(())
    }

    /// Waits until the store has what the next request sends, so that a crash
    /// during the request loses none of it. A store that fails or does not
    /// answer does not stop the turn: the writer keeps the records and tells
    /// the user.
    async fn save_history(&self) -> Result<(), AgentError> {
        let journal = self.history.journal();
        let Some(journal) = journal.filter(|journal| journal.has_writer()) else {
            return Ok(());
        };
        let stalled = async {
            journal.stalled().await;
            Err(journal.persistence_error().unwrap_or_default())
        };
        let saved = self.cancel.race(future::or(journal.flush(), stalled)).await;
        if let Err(error) = saved.map_err(|_| AgentError::Cancelled)? {
            warn!(%error, agent_id = %self.agent_id, "sending a request that is not saved yet");
        }
        Ok(())
    }

    async fn handle_queued_command(&mut self) -> Result<bool, AgentError> {
        let Some(source) = self.interrupt_source.clone() else {
            return Ok(false);
        };
        let mut history = self.history.input_batch().await;
        let Some(cmd) = self
            .cancel
            .race(source.poll_ready())
            .await
            .map_err(|_| AgentError::Cancelled)?
        else {
            return Ok(false);
        };
        let compacted =
            if self.compaction_pending && !matches!(cmd, ExtractedCommand::Compact { .. }) {
                drop(history);
                let compacted = self.compact_if_pending().await;
                history = self.history.input_batch().await;
                compacted
            } else {
                Ok(())
            };
        match cmd {
            ExtractedCommand::Interrupt(inputs) => {
                consume_presented_inputs(
                    &mut history,
                    &self.event_tx,
                    self.mailbox.as_ref(),
                    self.prompt_slots.text(TextId::Interrupt),
                    inputs.into_iter().map(|input| {
                        (
                            crate::PresentedInput {
                                input,
                                already_displayed: true,
                            },
                            None,
                        )
                    }),
                    || {
                        self.pending_instruction_request = true;
                        if let Some(capture) = &self.local_tool_capture {
                            *capture.lock_unpoisoned() = None;
                        }
                        if let Some(callback) = &self.instruction_consumed_callback {
                            callback();
                        }
                    },
                )?;
            }
            ExtractedCommand::PresentedInterrupt(inputs) => {
                consume_presented_inputs(
                    &mut history,
                    &self.event_tx,
                    self.mailbox.as_ref(),
                    self.prompt_slots.text(TextId::Interrupt),
                    inputs.into_iter().map(|input| (input, None)),
                    || {
                        self.pending_instruction_request = true;
                        if let Some(capture) = &self.local_tool_capture {
                            *capture.lock_unpoisoned() = None;
                        }
                        if let Some(callback) = &self.instruction_consumed_callback {
                            callback();
                        }
                    },
                )?;
            }
            ExtractedCommand::Compact {
                instructions,
                op,
                cancel,
            } => {
                drop(history);
                // A compaction cancelled on its own changed nothing: the turn
                // goes on as it was, without another request for it.
                if !self
                    .do_compact(instructions.as_deref(), op, cancel, self.in_turn())
                    .await?
                {
                    return Ok(false);
                }
            }
        }
        compacted?;
        Ok(true)
    }
}

fn append_mcp_notice(message: &mut Message, count: usize) {
    let notice = format!("[system: {count} {MCP_SERVERS_NOT_READY}]");
    if let Some(display) = &mut message.display_text {
        display.push('\n');
        display.push_str(&notice);
    }
    message.content.push(ContentBlock::Text { text: notice });
}

/// {message} in its interrupt tags, after the plugin's {note} when there is one.
fn wrap_interrupt(note: Option<&str>, message: &str) -> String {
    match note {
        Some(note) => format!("{INTERRUPT_OPEN}\n{note}\n\n{message}\n{INTERRUPT_CLOSE}"),
        None => format!("{INTERRUPT_OPEN}\n{message}\n{INTERRUPT_CLOSE}"),
    }
}

fn consume_presented_inputs(
    history: &mut HistoryBatch<'_>,
    event_tx: &EventSender,
    mailbox: Option<&SessionMailbox>,
    interrupt: Option<&str>,
    inputs: impl IntoIterator<Item = (crate::PresentedInput, Option<(TurnId, MakimaId)>)>,
    mut consumed: impl FnMut(),
) -> Result<(), AgentError> {
    let mut presentation_failed = false;
    for (presented, joined) in inputs {
        let input = presented.input;
        consumed();
        presentation_failed |= event_tx
            .send(AgentEvent::QueueItemConsumed {
                text: input.message.clone(),
                images: input.images.clone(),
                mcp_startup_notice: None,
                already_displayed: presented.already_displayed,
            })
            .is_err();
        let mut messages = input.preamble;
        if let Some(mailbox) = mailbox {
            messages.extend(mailbox.drain());
        }
        let wrapped = wrap_interrupt(interrupt, &input.message);
        messages.push(Message {
            display_text: Some(if input.message.is_empty() && !input.images.is_empty() {
                IMAGE_PLACEHOLDER.into()
            } else {
                input.message
            }),
            ..Message::user_with_images(wrapped, input.images)
        });
        if let Some((turn, id)) = joined {
            history.append_joined_input(turn, id, messages);
        } else {
            for message in messages {
                history.push(message);
            }
        }
    }
    if presentation_failed {
        return Err(AgentError::Channel);
    }
    Ok(())
}

/// Shows at least [`MIN_DOLLAR_DECIMALS`] decimals, and more for small amounts, so that one
/// above zero never reads as zero.
fn format_dollars(amount: f64) -> String {
    let first_digit = if amount > 0.0 {
        (-amount.log10()).ceil() as i32
    } else {
        0
    };
    let decimals = (first_digit + DOLLAR_SIGNIFICANT_DIGITS - 1).max(MIN_DOLLAR_DECIMALS) as usize;
    format!("{amount:.decimals$}")
}

#[cfg(test)]
mod tests;
