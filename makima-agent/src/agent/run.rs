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
    ProviderRegistry, RequestDeliveryTracker, RequestOptions, Role, StopReason, StreamResponse,
    ThinkingConfig, TokenUsage,
};

use super::compaction::{
    self, CompactionCall, CompactionInvocation, CompactionMode, CompactionOutcome,
};
#[cfg(test)]
use super::history::History;
use super::instructions::LoadedInstructions;
use super::request_inputs::{RequestAssembly, RequestBaseline, RequestInputs};
use super::streaming::{Conversation, StreamError, end_conversation_detached, stream_with_retry};
use super::tool_dispatch::{self, RecentCalls};
use crate::actor::{ActorHistory, CompactionSettler, HistoryBatch, TurnContext, TurnInbox};
use crate::cancel::{CancelMap, CancelToken, ReasonedCancelToken};
use crate::context::RootContext;
use crate::manager::TemporaryUsage;
use crate::mcp::McpSession;
use crate::permissions::PermissionManager;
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
use makima_config::{ModelPolicy, ToolOutputLines};
use makima_storage::id::{MakimaId, SessionRef};
use makima_storage::session_state::{ContextMeasurement, HistoryTip};

const MAX_REAUTH_ATTEMPTS: u32 = 2;
pub const NO_ADMITTED_CWD_ERR: &str = "turn has no admitted working directory";
const MAX_COMPLETION_RECOVERY_ATTEMPTS: u32 = 2;
const COMPLETION_RECOVERY_EXHAUSTED: &str =
    "required output recovery exhausted before output was reported";
const INSTRUCTION_BUDGET_EXHAUSTED: &str =
    "The request budget was exhausted before all accepted instructions reached the provider.";
const REQUIRED_OUTPUT_BUDGET_EXHAUSTED: &str =
    "turn budget exhausted before required output was reported";
const LATE_REPORTS_NOTE: &str = "[system: subagents you started finished after your last answer; their results follow. Reply with your complete final answer, updated with these results.]";
type CompletionCheck = Arc<dyn Fn() -> Result<Option<String>, String> + Send + Sync>;
type CompletionExhausted = Arc<dyn Fn() -> String + Send + Sync>;
const NUDGE_PROMPT: &str = "You just executed tool calls but returned an empty response. Please process the tool results above and continue with the task.";
/// A model that stalls once often stalls again on the retry, so it gets
/// plenty of chances before the turn ends empty handed.
const MAX_NUDGES: u32 = 20;
/// Counted over non-padding messages.
const RECENT_TOOL_WINDOW: usize = 5;
/// Without this note a cancelled reply replays in history as a finished
/// turn, and a model resuming its own cut-off text can wedge the session
/// (seen with llama.cpp stuck on an unterminated tool call).
const CANCELLED_TEXT_NOTE: &str = "[Response cut off by user cancel]";
const INTERRUPT_NOTE: &str =
    "The user sent a new message while you were working. Address it and continue.";

struct ModelRequestTools {
    definitions: Value,
    attachments: Option<Arc<HashMap<String, ToolActivation>>>,
}

impl RequestInputs {
    /// Records each advertised attachment's exposure and drops the ones whose
    /// activation was revoked meanwhile.
    fn publish(&mut self, turn: Option<&crate::CurrentManagedTurn>) -> &Value {
        if let (Some(turn), Some(attachments)) = (turn, self.attachments.clone()) {
            let owner = self.attachment_owner.unwrap_or_else(|| turn.agent_id());
            self.retain_tools(|name| {
                attachments.get(name).is_none_or(|activation| {
                    turn.manager()
                        .record_tool_exposure(owner, turn, name, activation)
                })
            });
        }
        &self.schemas
    }
}

enum TurnProgress {
    Continue,
    Done(DoneReason),
}

/// Keep only the tool definitions in `all` whose `name` is in `allowed`.
/// Used for mode-scoped toolsets (`ModeDef.tools`).
fn filter_tools(all: &Value, allowed: &[String]) -> Value {
    let Some(arr) = all.as_array() else {
        return all.clone();
    };
    let wanted: HashSet<&str> = allowed.iter().map(String::as_str).collect();
    Value::Array(
        arr.iter()
            .filter(|def| {
                def.get("name")
                    .and_then(|n| n.as_str())
                    .is_some_and(|n| wanted.contains(n))
            })
            .cloned()
            .collect(),
    )
}

#[derive(Clone)]
pub struct TurnAdmissionSnapshot {
    pub mode_def: Option<Arc<crate::ModeDef>>,
    pub bindings: Arc<TurnToolBindings>,
    pub prompt_inputs: Option<Arc<TurnPromptInputs>>,
    pub mcp_startup_notice: Option<usize>,
}

#[derive(Clone)]
pub struct TurnPromptInputs {
    pub cwd: PathBuf,
    pub instructions: super::instructions::Instructions,
    pub mcp_prompt: Option<crate::mcp::McpPromptBinding>,
    pub resolved: Option<flume::Receiver<Result<ResolvedPromptInputs, String>>>,
    pub ready: Option<ResolvedPromptInputs>,
    pub context: Option<super::admission::PromptContext>,
}

#[derive(Clone)]
pub struct ResolvedPromptInputs {
    pub slots: Arc<crate::prompt::ResolvedSlots>,
    pub slots_error: Option<String>,
    pub mcp_messages: Option<Vec<Message>>,
}

/// The settings captured at the start of a run.
#[derive(Clone)]
pub struct RunSettings {
    pub provider: Arc<dyn Provider>,
    pub model: Model,
    pub fast: bool,
    pub workflow: bool,
    pub thinking: ThinkingConfig,
}

#[derive(Clone)]
pub struct AgentParams {
    pub agent_id: AgentId,
    pub provider: Arc<dyn Provider>,
    pub model: Model,
    pub config: AgentConfig,
    pub tool_output_lines: ToolOutputLines,
    pub permissions: Arc<PermissionManager>,
    pub session_id: Option<SessionRef>,
    pub mailbox: Option<SessionMailbox>,
    pub timeouts: makima_providers::Timeouts,
    pub file_tracker: Arc<FileReadTracker>,
    pub prompt_slots: Arc<crate::prompt::ResolvedSlots>,
    pub root_context: Option<Arc<RootContext>>,
    pub modes: Arc<crate::ModeRegistry>,
    pub subagent_cancels: Arc<CancelMap<String>>,
    pub registry: Arc<crate::tools::ToolRegistry>,
    pub audience: ToolAudience,
    pub question_mode: crate::tools::QuestionMode,
    pub interactive_reauth: bool,
    pub model_policy: Arc<ModelPolicy>,
    pub providers: Arc<ProviderRegistry>,
    /// Same-process per-path mutation locks, cloned from the parent context
    /// for subagents so concurrent same-path mutations stay serialized.
    pub file_write_locks: Arc<crate::tools::FileWriteLocks>,
    /// One store per session, cloned into subagents so they share its lock
    /// and quota.
    pub offload: Option<Arc<OffloadStore>>,
    pub managed_turn: Option<crate::CurrentManagedTurn>,
}

pub struct AgentRunParams<'h> {
    pub history: ActorHistory<'h>,
    pub system: String,
    pub event_tx: EventSender,
    pub tools: RequestTools,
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
    auto_compact: bool,
    loaded_instructions: LoadedInstructions,
    rollback_len: usize,
    mcp: Option<McpSession>,
    config: AgentConfig,
    tool_output_lines: ToolOutputLines,
    reauth_attempts: u32,
    interactive_reauth: bool,
    permissions: Arc<PermissionManager>,
    opts: RequestOptions,
    session_id: Option<SessionRef>,
    mailbox: Option<SessionMailbox>,
    timeouts: makima_providers::Timeouts,
    file_tracker: Arc<FileReadTracker>,
    prompt_slots: Arc<crate::prompt::ResolvedSlots>,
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
    completion_check: Option<CompletionCheck>,
    completion_exhausted: Option<CompletionExhausted>,
    defer_outcome: bool,
    frozen_inputs: Option<Arc<RequestInputs>>,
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
            agent.opts = RequestOptions {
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
            auto_compact: compaction::auto_compact_enabled(),
            loaded_instructions: LoadedInstructions::new(),
            rollback_len: 0,
            mcp: None,
            reauth_attempts: 0,
            interactive_reauth: params.interactive_reauth,
            opts: RequestOptions::default(),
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
            completion_check: None,
            completion_exhausted: None,
            defer_outcome: false,
            frozen_inputs: None,
            tool_abort: ToolAbort::default(),
            compaction: None,
            compactions: None,
            measurement: None,
            measured: None,
            compaction_pending: false,
        }
    }

    /// Sends {inputs}' system prompt and schemas verbatim, pinned to their
    /// bindings, instead of assembling them from this agent's own setup.
    pub fn with_request_inputs(mut self, inputs: Option<Arc<RequestInputs>>) -> Self {
        self.frozen_inputs = inputs;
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
        self.compaction_pending = false;
        self.bind_admission();

        // A call still waiting for its result is answered first, before
        // anything that can fail and before the new input, so whatever
        // happens next no user message ever separates a call from its result.
        let prepared = match self.resume_pending_calls().await {
            Ok(()) => self.prepare_turn().await,
            Err(error) => Err(error),
        };
        let mut keep_accepted = false;
        let loop_result = match prepared {
            Ok(()) => match self.compact_before_turn().await {
                Ok(()) => {
                    self.rollback_len = self.history.len();
                    self.take_input(turn_id, input).await;
                    self.run_loop().await
                }
                // Input a turn accepted is never lost: when its compaction
                // fails or is cancelled, or anything before it, the input
                // goes to its history first.
                Err(error) => {
                    self.take_input(turn_id, input).await;
                    keep_accepted = true;
                    Err(error)
                }
            },
            Err(error) => {
                self.take_input(turn_id, input).await;
                keep_accepted = true;
                Err(error)
            }
        };
        if keep_accepted || matches!(loop_result, Err(AgentError::Compaction { .. })) {
            // What joined it and was not sent yet goes there too, and
            // admission closes in the same step so nothing joins after.
            self.compaction_pending = false;
            if let Err(error) = self.consume_instructions(true).await {
                warn!(%error, agent_id = %self.agent_id, "accepted input could not be kept");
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
            },
            Err(AgentError::Cancelled) => {
                if !self.is_suspended() {
                    self.history.sanitize_cancelled(self.rollback_len).await;
                    if let Some(ended) = self.history.continue_cancelled_conversation() {
                        end_conversation_detached(
                            &self.provider,
                            ended,
                            ConversationEnd::Cancelled,
                        );
                    }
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
            },
        };
        self.emit_outcome(&outcome);
        outcome
    }

    /// Journals the turn's input after any compaction it waited for, so the
    /// input follows the replacement instead of being compacted into it.
    async fn take_input(&mut self, turn_id: TurnId, input: AgentInput) {
        let AgentInput {
            message,
            images,
            preamble,
            prompt: _,
        } = input;
        let mut initial = self.history.input_batch().await;
        let mut messages = preamble;
        if let Some(mailbox) = &self.mailbox {
            messages.extend(mailbox.drain());
        }
        if !message.trim().is_empty() || !images.is_empty() {
            let mut user_message = Message::user_with_images(message.clone(), images);
            if let Some(count) = self
                .admission
                .as_ref()
                .and_then(|snapshot| snapshot.mcp_startup_notice)
            {
                let notice = format!(
                    "[system: {count} MCP servers are not ready; MCP tools are unavailable for this turn]"
                );
                user_message.content.push(ContentBlock::Text {
                    text: notice.clone(),
                });
                user_message.display_text = Some(if message.is_empty() {
                    format!("{IMAGE_PLACEHOLDER}\n{notice}")
                } else {
                    format!("{message}\n{notice}")
                });
            }
            messages.push(user_message);
        }
        initial.append_turn_input(turn_id, messages);
        drop(initial);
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
                mcp_startup_notice: submission.mcp_startup_notice,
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

    /// A final reply that crossed the threshold left its compaction to the
    /// next turn. Runs before the input is journaled; a failure fails the
    /// turn, whose input then goes to the history for the next turn to retry
    /// with.
    /// Brings conditional tools up to date as the next request would see
    /// them, so what is measured, compacted or forked uses the same tools.
    async fn reconcile_request_tools(&self) {
        if let Some(turn) = &self.managed_turn {
            turn.manager().reconcile_request_tools(turn).await;
        }
    }

    async fn compact_before_turn(&mut self) -> Result<(), AgentError> {
        if !self.auto_compact || self.temporary_usage().is_some() || self.history.is_empty() {
            return Ok(());
        }
        self.reconcile_request_tools().await;
        self.context_size = self.current_context(self.measurement);
        if !self.over_threshold() {
            return Ok(());
        }
        info!(
            context_size = self.context_size,
            "compacting before the turn"
        );
        self.do_compact(None, None, None, CompactionMode::Standalone)
            .await
            .map(drop)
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
    /// the window of the model the turn sends to.
    async fn prepare_turn(&mut self) -> Result<(), AgentError> {
        if self.prepare_model().await? {
            self.event_tx.send(AgentEvent::ModelSwitched {
                spec: self.model.spec(),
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
            || self.model.provider != prepared.model.provider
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

    /// The one assembly every request goes through.
    fn assemble_request_inputs(&self) -> Result<RequestInputs, AgentError> {
        if let Some(frozen) = &self.frozen_inputs {
            return Ok(RequestInputs {
                provider: Arc::clone(&self.provider),
                model: Arc::clone(&self.model),
                options: self.opts,
                ..RequestInputs::clone(frozen)
            });
        }
        let tools = self.model_request_tools()?;
        let mut system = self.system.clone();
        if !self.exact_system {
            crate::prompt::append_model_identity(&mut system, &self.model);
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
        Ok(inputs)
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
            match self.turn().await? {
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
                        self.history
                            .push(Message::user(message))
                            .await
                            .map_err(|error| AgentError::Config {
                                message: error.to_string(),
                            })?;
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
                                self.history
                                    .push(Message::user(LATE_REPORTS_NOTE.into()))
                                    .await
                                    .map_err(|error| AgentError::Config {
                                        message: error.to_string(),
                                    })?;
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
        Ok(self.model_request_tools()?.definitions)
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
            self.turn_bindings.extend_mcp_tools(mcp, tools.to_mut());
        }
        if let Some(names) = &def.tools {
            tools = Cow::Owned(filter_tools(&tools, names));
        }
        if !attachments.is_empty() {
            ctx.advertised_attachments = Some(Arc::new(attachments));
        }
        if let Some(definitions) = tools.to_mut().as_array_mut() {
            definitions.retain(|definition| {
                definition
                    .get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|name| tool_dispatch::authorize_advertised(&ctx, name))
            });
        }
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
        })
    }

    async fn turn(&mut self) -> Result<TurnProgress, AgentError> {
        if self.cancel.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        self.compact_if_pending().await?;
        self.consume_turn_inbox().await?;
        self.pending_instruction_request = false;
        self.reconcile_request_tools().await;
        let mut inputs = self.assemble_request_inputs()?;
        let sent_inputs = estimate_request_inputs(&inputs);
        if let Some(inbox) = &self.turn_inbox {
            inbox.instructions_submitted();
        }
        let messages = Arc::clone(&self.history.snapshot().messages);
        let owed = self.temporary_usage().map(TemporaryUsage::owe);
        let delivery = RequestDeliveryTracker::new();
        let system = std::mem::take(&mut inputs.system);
        let result = {
            let managed = self.managed_turn.as_ref();
            let request_tools = &mut inputs;
            let mut stream = pin!(stream_with_retry(
                &*self.provider,
                Conversation {
                    id: Arc::clone(self.history.conversation_id()),
                    purpose: if self.serves_compaction() {
                        InvocationPurpose::Compaction
                    } else {
                        InvocationPurpose::Agent
                    },
                    agent_id: Some(self.agent_id.to_string().into()),
                    previous: self.history.conversation().previous.clone(),
                },
                &self.model,
                &messages,
                &system,
                move || request_tools.publish(managed),
                &self.event_tx,
                &self.cancel,
                self.opts,
                self.session_id.as_ref(),
                self.timeouts.retry,
                &delivery,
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
        let response = match result {
            Ok(r) => {
                self.reauth_attempts = 0;
                r
            }
            Err(StreamError::Cancelled { streamed }) => {
                let streamed = streamed.trim_end();
                if !streamed.is_empty() && !self.is_suspended() {
                    self.history
                        .push_observation(Message {
                            role: Role::Assistant,
                            content: vec![ContentBlock::Text {
                                text: format!("{streamed}\n\n{CANCELLED_TEXT_NOTE}"),
                            }],
                            ..Default::default()
                        })
                        .map_err(|error| AgentError::Config {
                            message: error.to_string(),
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
            self.process_tool_calls(response, attachments).await?;
            self.check_tool_abort()?;
            // A moved call's result can land between tool rounds; the model
            // gets it with the results instead of waiting for the next turn.
            self.land_mailbox().await;
            self.context_size +=
                estimate_message_tokens(&self.history.as_slice()[history_len_before..]);
            // Tools the round changed reach the next request: count them
            // in the measured size before deciding whether to compact.
            self.reconcile_request_tools().await;
            if let Ok(next) = self.assemble_request_inputs() {
                self.context_size = self
                    .context_size
                    .saturating_sub(sent_inputs)
                    .saturating_add(estimate_request_inputs(&next));
            }
        } else {
            if response.message.first_text_content().is_some() {
                self.history
                    .push_observation(response.message)
                    .map_err(|error| AgentError::Config {
                        message: error.to_string(),
                    })?;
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
            } else if self.recover_stalled_turn().await? {
                return Ok(TurnProgress::Continue);
            }

            // A compaction's helper keeps a truncated reply: continuing would
            // resend it as assistant prefill, which some providers reject.
            if stop_reason == Some(StopReason::MaxTokens)
                && self.num_turns <= self.config.max_continuation_turns
                && !self.serves_compaction()
            {
                warn!(
                    self.num_turns,
                    "response truncated (max_tokens), re-prompting"
                );
                return Ok(TurnProgress::Continue);
            }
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
                self.provider.refresh_auth().await?;
                Ok(TurnProgress::Continue)
            }
            _ => Err(AgentError::Cancelled),
        }
    }

    fn emit_turn_complete(&self, response: &StreamResponse) -> Result<(), AgentError> {
        let fast = self.opts.clamped(&self.model).fast;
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

    /// The turn came back without text, so [`Message::empty_marker`] takes its
    /// place in history. Returns true when the model was nudged to try again.
    async fn recover_stalled_turn(&mut self) -> Result<bool, AgentError> {
        let nudges = self.history.recent_nudges();
        let nudge = nudges < MAX_NUDGES && self.history.has_recent_tool_results(RECENT_TOOL_WINDOW);
        self.history
            .push_observation(Message::empty_marker())
            .map_err(|error| AgentError::Config {
                message: error.to_string(),
            })?;
        if !nudge {
            return Ok(false);
        }

        warn!(
            nudges = nudges + 1,
            "empty response after tool calls, nudging model to continue"
        );
        self.event_tx.send(AgentEvent::Nudge)?;
        self.history
            .push(Message::synthetic(NUDGE_PROMPT.into()))
            .await
            .map_err(|error| AgentError::Config {
                message: error.to_string(),
            })?;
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
        attachments: Option<Arc<HashMap<String, ToolActivation>>>,
    ) -> Result<(), AgentError> {
        let mut ctx = self.tool_context()?;
        ctx.advertised_attachments = attachments;
        tool_dispatch::process_tool_calls(
            response,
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
        let cwd = self
            .admission
            .as_ref()
            .and_then(|admission| admission.prompt_inputs.as_ref())
            .map(|inputs| inputs.cwd.clone())
            .ok_or_else(|| AgentError::Config {
                message: NO_ADMITTED_CWD_ERR.into(),
            })?;
        Ok(self.tool_context_at(cwd))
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
            tool_use_id: None,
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
            live_sink: None,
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
        if !self.auto_compact || self.temporary_usage().is_some() || !self.over_threshold() {
            return Ok(false);
        }
        info!(context_size = self.context_size, "auto-compacting");
        self.do_compact(None, None, None, CompactionMode::InTurn)
            .await?;
        Ok(true)
    }

    fn over_threshold(&self) -> bool {
        self.exceeds_threshold(self.context_size)
    }

    fn exceeds_threshold(&self, context_size: u32) -> bool {
        compaction::is_overflow(
            &TokenUsage {
                input: context_size,
                ..Default::default()
            },
            &self.model,
            &self.config,
            self.strategy_reserve(),
        )
    }

    /// What the selected strategy keeps free to compact in: a lookup in the
    /// strategy's own mirror, no round trip to where it runs.
    fn strategy_reserve(&self) -> u32 {
        let name = self
            .compaction
            .as_deref()
            .unwrap_or(&self.config.compaction_strategy);
        self.registry
            .compaction_strategy()
            .map_or(0, |strategy| strategy.reserve(name))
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
    fn current_context(&self, measurement: Option<ContextMeasurement>) -> u32 {
        let inputs = self.assemble_request_inputs().ok();
        match measurement.filter(|measurement| {
            self.history_starts_with(measurement.tip)
                && inputs
                    .as_ref()
                    .is_some_and(|inputs| inputs.fingerprint() == measurement.request)
        }) {
            Some(measurement) => measurement
                .context_size
                .saturating_add(estimate_message_tokens(
                    &self.history.as_slice()[measurement.tip.len..],
                )),
            None => estimate_message_tokens(self.history.as_slice())
                .saturating_add(inputs.as_ref().map_or(0, estimate_request_inputs)),
        }
    }

    /// The final reply left a compaction pending and the turn sends another
    /// request: compact before anything is appended, as right after a tool
    /// round, counting the reply the provider did not measure.
    async fn compact_if_pending(&mut self) -> Result<(), AgentError> {
        if std::mem::take(&mut self.compaction_pending) {
            self.reconcile_request_tools().await;
            let context_size = self.current_context(self.measured);
            if self.exceeds_threshold(context_size) {
                self.context_size = context_size;
                self.try_auto_compact().await?;
            }
        }
        Ok(())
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
                self.assemble_request_inputs().ok(),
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
            instructions.into_iter().map(|(presentation, input)| {
                (
                    crate::PresentedInput {
                        input,
                        already_displayed: presentation.already_displayed,
                        mcp_startup_notice: presentation.mcp_startup_notice,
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
        compacted?;
        Ok(consumed)
    }

    async fn consume_turn_inbox(&mut self) -> Result<(), AgentError> {
        self.consume_instruction_inbox().await?;
        if let Some(inbox) = self.turn_inbox.clone() {
            let mut error = None;
            inbox.commit_completions(&mut |message| {
                if let Err(failure) = self.history.push_observation(message) {
                    error = Some(AgentError::Config {
                        message: failure.to_string(),
                    });
                }
            });
            if let Some(error) = error {
                return Err(error);
            }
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
                    inputs.into_iter().map(|input| {
                        (
                            crate::PresentedInput {
                                input,
                                already_displayed: true,
                                mcp_startup_notice: None,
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
                    .do_compact(instructions.as_deref(), op, cancel, CompactionMode::InTurn)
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

fn consume_presented_inputs(
    history: &mut HistoryBatch<'_>,
    event_tx: &EventSender,
    mailbox: Option<&SessionMailbox>,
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
                mcp_startup_notice: presented.mcp_startup_notice,
                already_displayed: presented.already_displayed,
            })
            .is_err();
        let mut messages = input.preamble;
        if let Some(mailbox) = mailbox {
            messages.extend(mailbox.drain());
        }
        let wrapped = format!(
            "<user-interrupt>\n{INTERRUPT_NOTE}\n\n{}\n</user-interrupt>",
            input.message
        );
        let mut message = Message {
            display_text: Some(if input.message.is_empty() && !input.images.is_empty() {
                IMAGE_PLACEHOLDER.into()
            } else {
                input.message
            }),
            ..Message::user_with_images(wrapped, input.images)
        };
        if let Some(count) = presented.mcp_startup_notice {
            let notice = format!(
                "[system: {count} MCP servers are not ready; MCP tools are unavailable for this turn]"
            );
            message.content.push(ContentBlock::Text {
                text: notice.clone(),
            });
            if let Some(display) = &mut message.display_text {
                display.push('\n');
                display.push_str(&notice);
            }
        }
        messages.push(message);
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

const CHARS_PER_TOKEN: usize = 4;

/// Counts message content only. The system prompt and the tool schemas, a five
/// figure baseline on a full tool set, stay invisible here, so never let this
/// replace a context size the provider measured.
pub fn estimate_message_tokens(messages: &[Message]) -> u32 {
    if messages.is_empty() {
        return 0;
    }
    let total_bytes: usize = messages
        .iter()
        .flat_map(|m| &m.content)
        .filter_map(|b| match b {
            ContentBlock::Text { text } => Some(text.len()),
            ContentBlock::ToolResult { content, .. } => Some(content.len()),
            ContentBlock::ToolUse { input, .. } => Some(input.to_string().len()),
            ContentBlock::Thinking { thinking, .. } => Some(thinking.len()),
            _ => None,
        })
        .sum();
    (total_bytes.max(CHARS_PER_TOKEN) / CHARS_PER_TOKEN) as u32
}

/// The system prompt and tool schemas [`estimate_message_tokens`] leaves out.
fn estimate_request_inputs(inputs: &RequestInputs) -> u32 {
    let bytes = inputs.system.len() + inputs.schemas.to_string().len();
    (bytes / CHARS_PER_TOKEN) as u32
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use arc_swap::ArcSwap;
    use makima_providers::provider::{BoxFuture, Provider};
    use makima_providers::{
        ContentBlock, ConversationLink, ConversationRelation, Invocation, Message, Model,
        PreparedProvider, ProviderEvent, RequestDelivery, RequestOptions, RetryKind, Role,
        StopReason, StreamResponse, TokenUsage,
    };
    use makima_storage::test_util::test_record;
    use serde_json::Value;
    use test_case::test_case;

    use super::*;

    use crate::actor::{
        AgentContextSnapshot, EffectiveAgentConfig, PendingSubmission, SubmissionId,
    };
    use crate::agent::admission::resolve_prompt_inputs;
    use crate::agent::compaction::CompactionStatus;
    use crate::agent::compaction::test_support::{SCRIPTED_CHECKPOINT, Script, ScriptedStrategy};
    use crate::agent::test_support::text_response;
    use crate::agent::{
        HistorySnapshot, InstructionSource, Instructions, PromptSlotSource, SharedMessages,
        TurnSetup,
    };
    use crate::context::ContextPolicy;
    use crate::journal::{JournalCommit, SessionJournal};
    use crate::mcp::tool_names;
    use crate::permissions::PermissionManager;
    use crate::prompt::{PromptId, ResolvedSlots, Slot, SlotEntry};
    use crate::session::AnswerRouter;
    use crate::session::writer::{Record, SessionWriter, StoredSession};
    use crate::{ActorWorkIdentity, ActorWorkKind, Envelope};
    use std::fs::read_to_string;

    const TEST_CWD: &str = "/tmp";
    const TEST_PLAN_PATH: &str = "/tmp/plan.md";
    const TEST_THINKING_BUDGET: u32 = 8192;
    const ROOT_CONTEXT_PATH: &str = "/actor-context/project/AGENTS.md";
    const ROOT_CONTEXT_LABEL: &str = "root instructions";
    const INHERITED_CONTEXT: &str = "inherited root context";
    const ADMITTED_CONTEXT: &str = "admitted root context";
    const ROOT_CONTEXT_PLUGIN: &str = "actor-context";

    struct MockInterruptSource {
        commands: Mutex<VecDeque<ExtractedCommand>>,
    }

    impl MockInterruptSource {
        fn new(commands: Vec<ExtractedCommand>) -> Arc<Self> {
            Arc::new(Self {
                commands: Mutex::new(commands.into()),
            })
        }
    }

    impl InterruptSource for MockInterruptSource {
        fn poll(&self) -> Option<ExtractedCommand> {
            self.commands.lock().unwrap().pop_front()
        }
    }

    struct MockProvider {
        responses: Mutex<Vec<StreamResponse>>,
        captured_tools: Arc<Mutex<Vec<Value>>>,
        captured_messages: Arc<Mutex<Vec<Vec<Message>>>>,
        captured_systems: Arc<Mutex<Vec<String>>>,
    }

    impl MockProvider {
        fn new(responses: Vec<StreamResponse>) -> Self {
            Self {
                responses: Mutex::new(responses),
                captured_tools: Arc::default(),
                captured_messages: Arc::default(),
                captured_systems: Arc::default(),
            }
        }
    }

    impl Provider for MockProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            messages: &'a [Message],
            system: &'a str,
            tools: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: RequestOptions,
            _: Option<&'a SessionRef>,
            _invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async {
                self.captured_messages
                    .lock()
                    .unwrap()
                    .push(messages.to_vec());
                self.captured_tools.lock().unwrap().push(tools.clone());
                self.captured_systems
                    .lock()
                    .unwrap()
                    .push(system.to_owned());
                let mut responses = self.responses.lock().unwrap();
                assert!(!responses.is_empty(), "MockProvider: no more responses");
                Ok(responses.remove(0))
            })
        }
    }

    struct MutatingModeProvider {
        modes: Arc<crate::ModeRegistry>,
        advertised: Arc<Mutex<Vec<Value>>>,
    }

    impl Provider for MutatingModeProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            tools: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: RequestOptions,
            _: Option<&'a SessionRef>,
            _invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async move {
                let mut advertised = self.advertised.lock().unwrap();
                advertised.push(tools.clone());
                if advertised.len() == 1 {
                    self.modes
                        .define(crate::ModeDefSpec {
                            name: "audit".into(),
                            restrict_write_to: Some(PathBuf::from("/tmp/new-policy")),
                            tools: Some(vec!["write".into()]),
                            ..Default::default()
                        })
                        .unwrap();
                    Ok(text_response(StopReason::MaxTokens))
                } else {
                    Ok(text_response(StopReason::EndTurn))
                }
            })
        }
    }

    struct ScriptedProvider {
        results: Mutex<VecDeque<Result<StreamResponse, AgentError>>>,
    }

    impl Provider for ScriptedProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: RequestOptions,
            _: Option<&'a SessionRef>,
            _invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async {
                self.results
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("ScriptedProvider: no more results")
            })
        }
    }

    /// Streams `delta` (if any), fires `cancel_after_delta` (if any),
    /// then fails with `fail` (status and retry class) or hangs until cancelled.
    #[derive(Default)]
    struct StubStreamProvider {
        delta: Option<&'static str>,
        cancel_after_delta: Mutex<Option<crate::cancel::CancelTrigger>>,
        fail: Option<(u16, Option<RetryKind>)>,
    }

    impl Provider for StubStreamProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            _: &'a Value,
            ptx: &'a flume::Sender<ProviderEvent>,
            _: RequestOptions,
            _: Option<&'a SessionRef>,
            _invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async move {
                if let Some(text) = self.delta {
                    ptx.send(ProviderEvent::TextDelta { text: text.into() })
                        .unwrap();
                }
                if let Some(trigger) = self.cancel_after_delta.lock().unwrap().take() {
                    trigger.cancel();
                }
                match self.fail {
                    Some((status, retry)) => Err(api_error(status, retry)),
                    None => futures_lite::future::pending().await,
                }
            })
        }
    }

    type Ended = (Arc<str>, ConversationEnd);

    fn api_error(status: u16, retry: Option<RetryKind>) -> AgentError {
        AgentError::Api {
            status,
            message: "stub".into(),
            retry_after: None,
            overflow: false,
            retry,
        }
    }

    /// Cancels its first request if armed. `end_conversation` never resolves,
    /// so a caller that waited on it would hang.
    struct ConversationProbe {
        cancel_first: Mutex<Option<crate::cancel::CancelTrigger>>,
        /// Whether the request the probe cancels was delivered first.
        deliver_before_cancel: bool,
        /// Each request's invocation and message count.
        conversations: Arc<Mutex<Vec<(Invocation, usize)>>>,
        ended: flume::Sender<Ended>,
    }

    impl Provider for ConversationProbe {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            messages: &'a [Message],
            _: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: RequestOptions,
            _: Option<&'a SessionRef>,
            invocation: &'a Invocation,
            delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            self.conversations
                .lock()
                .unwrap()
                .push((invocation.clone(), messages.len()));
            let cancel = self.cancel_first.lock().unwrap().take();
            if cancel.is_some() && self.deliver_before_cancel {
                assert!(delivery.mark());
            }
            Box::pin(async move {
                match cancel {
                    Some(trigger) => {
                        trigger.cancel();
                        futures_lite::future::pending().await
                    }
                    None => Ok(text_response(StopReason::EndTurn)),
                }
            })
        }

        fn end_conversation(
            &self,
            conversation_id: &str,
            reason: ConversationEnd,
        ) -> BoxFuture<'_, ()> {
            let _ = self.ended.send((conversation_id.into(), reason));
            Box::pin(futures_lite::future::pending())
        }
    }

    const PROVIDER_FAILED: &str = "provider failed";

    /// Marks delivery or not, optionally reports the mark and waits to be
    /// released, then fails for good.
    struct DeliveringProvider {
        marks: bool,
        marked: Option<flume::Sender<()>>,
        release: Option<flume::Receiver<()>>,
    }

    impl Provider for DeliveringProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: RequestOptions,
            _: Option<&'a SessionRef>,
            _: &'a Invocation,
            delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            if self.marks {
                assert!(delivery.mark());
            }
            Box::pin(async move {
                if let Some(marked) = &self.marked {
                    marked.send(()).unwrap();
                }
                if let Some(release) = &self.release {
                    let _ = release.recv_async().await;
                }
                Err(AgentError::Config {
                    message: PROVIDER_FAILED.into(),
                })
            })
        }
    }

    fn default_model() -> Model {
        Model::from_spec("anthropic/claude-sonnet-4-20250514").unwrap()
    }

    fn empty_response() -> StreamResponse {
        assistant_response(vec![])
    }

    fn thinking_response() -> StreamResponse {
        assistant_response(vec![ContentBlock::Thinking {
            thinking: "stalled".into(),
            signature: None,
        }])
    }

    fn assistant_response(content: Vec<ContentBlock>) -> StreamResponse {
        StreamResponse {
            message: Message {
                role: Role::Assistant,
                content,
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(StopReason::EndTurn),
        }
    }

    /// What the actor admits for the next turn in `mode`: its mode, its tool
    /// bindings and the working directory tools run in.
    fn admit(agent: &mut Agent<'_>) {
        let mode_def = match &agent.mode {
            AgentMode::Custom(id) => agent.modes.get(id),
            mode => Some(agent.modes.current(mode)),
        };
        let prompt_inputs = TurnPromptInputs {
            cwd: TEST_CWD.into(),
            instructions: Default::default(),
            mcp_prompt: None,
            resolved: None,
            ready: None,
            context: None,
        };
        agent.admission = Some(TurnAdmissionSnapshot {
            mode_def: mode_def.map(Arc::new),
            bindings: Arc::new(TurnToolBindings::capture(
                &agent.registry,
                &agent.local_tools,
                agent.mcp.as_ref(),
            )),
            prompt_inputs: Some(Arc::new(prompt_inputs)),
            mcp_startup_notice: None,
        });
    }

    async fn run_admitted(
        agent: &mut Agent<'_>,
        turn_id: TurnId,
        input: AgentInput,
    ) -> TurnOutcome {
        admit(agent);
        agent.run(turn_id, input).await
    }

    fn make_agent(
        provider: impl Provider + 'static,
        history: &mut History,
    ) -> (Agent<'_>, flume::Receiver<Envelope>) {
        let (raw_tx, event_rx) = flume::unbounded();
        make_agent_with_sender(provider, history, raw_tx, event_rx)
    }

    #[test_case(false, false, false; "standalone_completed")]
    #[test_case(false, true, false; "standalone_failed")]
    #[test_case(false, false, true; "standalone_cancelled")]
    #[test_case(true, false, false; "actor_completed")]
    #[test_case(true, true, false; "actor_failed")]
    #[test_case(true, false, true; "actor_cancelled")]
    fn terminal_delivery_is_explicitly_deferred(deferred: bool, failed: bool, cancelled: bool) {
        smol::block_on(async {
            let result = if failed {
                Err(AgentError::api(400, "invalid request"))
            } else {
                Ok(text_response(StopReason::EndTurn))
            };
            let provider = ScriptedProvider {
                results: Mutex::new(VecDeque::from([result])),
            };
            let mut history = History::new(Vec::new());
            let (mut agent, events) = make_agent(provider, &mut history);
            if deferred {
                agent = agent.with_deferred_outcome();
            }
            if cancelled {
                let (trigger, token) = CancelToken::new();
                trigger.cancel();
                agent = agent.with_cancel(token);
            }
            let turn_id = TurnId::generate();
            let outcome = run_admitted(&mut agent, turn_id, default_input()).await;
            assert_eq!(outcome.turn_id(), turn_id);
            assert_eq!(matches!(outcome, TurnOutcome::Failed { .. }), failed);
            assert_eq!(matches!(outcome, TurnOutcome::Cancelled { .. }), cancelled);
            let delivered: Vec<_> = events
                .drain()
                .filter_map(|envelope| match envelope.event {
                    AgentEvent::TurnOutcome(outcome) => Some(outcome),
                    _ => None,
                })
                .collect();
            if deferred {
                assert!(delivered.is_empty());
            } else {
                assert_eq!(delivered, vec![outcome]);
            }
        });
    }

    struct FinishRaceInbox {
        pending: Mutex<Vec<AgentInput>>,
        inject_on_finish: Mutex<bool>,
        submitted: Mutex<bool>,
    }

    impl TurnInbox for FinishRaceInbox {
        fn drain_presented_instructions(&self) -> Vec<(PendingSubmission, AgentInput)> {
            const SUBMISSION: SubmissionId = SubmissionId(1);
            self.drain_instructions()
                .into_iter()
                .map(|input| {
                    let presentation = PendingSubmission {
                        id: SUBMISSION,
                        journal_id: None,
                        turn_id: TurnId::generate(),
                        text: input.message.clone(),
                        images: input.images.clone(),
                        already_displayed: true,
                        mcp_startup_notice: None,
                    };
                    (presentation, input)
                })
                .collect()
        }

        fn drain_instructions(&self) -> Vec<AgentInput> {
            let inputs = std::mem::take(&mut *self.pending.lock().unwrap());
            if !inputs.is_empty() {
                *self.submitted.lock().unwrap() = false;
            }
            inputs
        }

        fn drain_completions(&self) -> Vec<Message> {
            Vec::new()
        }

        fn finish(&self) -> bool {
            if std::mem::take(&mut *self.inject_on_finish.lock().unwrap()) {
                let mut input = default_input();
                input.message = STEERING_MESSAGE.into();
                self.pending.lock().unwrap().push(input);
                return false;
            }
            self.finish_instructions()
        }

        fn finish_instructions(&self) -> bool {
            self.pending.lock().unwrap().is_empty() && *self.submitted.lock().unwrap()
        }

        fn instructions_submitted(&self) {
            *self.submitted.lock().unwrap() = true;
        }

        fn has_unsubmitted_instructions(&self) -> bool {
            !self.pending.lock().unwrap().is_empty() || !*self.submitted.lock().unwrap()
        }
    }

    const STEERING_MESSAGE: &str = "revise the task before finishing";

    #[test]
    fn disconnected_presentation_preserves_all_drained_instructions_and_fails() {
        smol::block_on(async {
            const INSTRUCTIONS: [&str; 2] =
                ["first accepted instruction", "second accepted instruction"];
            let inbox = Arc::new(FinishRaceInbox {
                pending: Mutex::new(
                    INSTRUCTIONS
                        .into_iter()
                        .map(|message| {
                            let mut input = default_input();
                            input.message = message.into();
                            input
                        })
                        .collect(),
                ),
                inject_on_finish: Mutex::new(false),
                submitted: Mutex::new(false),
            });
            let provider = MockProvider::new(Vec::new());
            let requests = Arc::clone(&provider.captured_messages);
            let mut history = History::new(Vec::new());
            let (agent, events) = make_agent(provider, &mut history);
            drop(events);
            let mut agent = agent.with_turn_inbox(Some(inbox.clone()));
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Failed { .. }));
            assert!(requests.lock().unwrap().is_empty());
            assert!(!*inbox.submitted.lock().unwrap());
            assert!(inbox.pending.lock().unwrap().is_empty());
            drop(agent);
            for instruction in INSTRUCTIONS {
                assert!(history.as_slice().iter().any(|message| {
                    message.display_text.as_deref() == Some(instruction)
                        && message
                            .first_text_content()
                            .is_some_and(|text| text.contains(instruction))
                }));
            }
        });
    }

    #[test_case(false; "initial_input_waits_before_consumption")]
    #[test_case(true; "joined_input_waits_before_drain")]
    fn input_gate_precedes_consumption(joined: bool) {
        struct InitialInbox(Arc<FinishRaceInbox>);

        impl TurnInbox for InitialInbox {
            fn instructions_submitted(&self) {}
            fn has_unsubmitted_instructions(&self) -> bool {
                false
            }
            fn take_initial_submission(&self) -> Option<PendingSubmission> {
                let input = self.0.pending.lock().unwrap().pop()?;
                Some(PendingSubmission {
                    id: SubmissionId(1),
                    journal_id: None,
                    turn_id: TurnId::generate(),
                    text: input.message,
                    images: input.images,
                    already_displayed: false,
                    mcp_startup_notice: None,
                })
            }
            fn drain_instructions(&self) -> Vec<AgentInput> {
                Vec::new()
            }
            fn drain_presented_instructions(&self) -> Vec<(PendingSubmission, AgentInput)> {
                Vec::new()
            }
            fn drain_completions(&self) -> Vec<Message> {
                Vec::new()
            }
            fn finish(&self) -> bool {
                true
            }
            fn finish_instructions(&self) -> bool {
                true
            }
        }

        smol::block_on(async {
            let journal = Arc::new(crate::journal::SessionJournal::default());
            let agent_id = AgentId::generate();
            let mut history = History::new(Vec::new()).with_journal(agent_id, Arc::clone(&journal));
            let inbox = Arc::new(FinishRaceInbox {
                pending: Mutex::new(vec![default_input()]),
                inject_on_finish: Mutex::new(false),
                submitted: Mutex::new(true),
            });
            let provider = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
            let (agent, events) = make_agent(provider, &mut history);
            let source: Arc<dyn TurnInbox> = if joined {
                inbox.clone()
            } else {
                Arc::new(InitialInbox(Arc::clone(&inbox)))
            };
            let mut agent = agent.with_turn_inbox(Some(source));
            let prepared = journal
                .prepare(crate::journal::JournalCommit {
                    changes: vec![crate::journal::JournalChange {
                        agent: Some(agent_id),
                        generation: 0,
                        change: makima_storage::session_state::StateChange::Plugin {
                            key: STEERING_MESSAGE.into(),
                            version: 1,
                            value: Some(Value::Null),
                        },
                    }],
                    ..Default::default()
                })
                .await
                .unwrap();
            let mut landing = pin!(async {
                if joined {
                    agent.consume_instruction_inbox().await.unwrap();
                } else {
                    run_admitted(&mut agent, TurnId::generate(), default_input()).await;
                }
            });
            assert!(future::poll_once(landing.as_mut()).await.is_none());
            assert!(
                !events
                    .drain()
                    .any(|event| matches!(event.event, AgentEvent::QueueItemConsumed { .. }))
            );
            assert_eq!(inbox.pending.lock().unwrap().len(), 1);
            assert!(journal.snapshot().histories[&agent_id].messages.is_empty());
            drop(prepared);
            landing.await;
            assert!(inbox.pending.lock().unwrap().is_empty());
        });
    }

    #[test_case(None; "accepted_instruction_reaches_next_request")]
    #[test_case(Some(1); "budget_failure_is_not_success")]
    fn accepted_instruction_request_coverage(max_turns: Option<u32>) {
        smol::block_on(async {
            let inbox = Arc::new(FinishRaceInbox {
                pending: Mutex::new(Vec::new()),
                inject_on_finish: Mutex::new(true),
                submitted: Mutex::new(true),
            });
            let provider = MockProvider::new(vec![
                text_response(StopReason::EndTurn),
                text_response(StopReason::EndTurn),
            ]);
            let requests = Arc::clone(&provider.captured_messages);
            let mut history = History::new(Vec::new());
            let (agent, events) = make_agent(provider, &mut history);
            let mut agent = agent.with_turn_inbox(Some(inbox));
            agent.config.max_turns = max_turns;
            let turn_id = TurnId::generate();
            let outcome = run_admitted(&mut agent, turn_id, default_input()).await;
            assert_eq!(outcome.turn_id(), turn_id);
            if max_turns.is_some() {
                assert!(matches!(outcome, TurnOutcome::Failed { failure, .. }
                    if failure.diagnostic.contains(INSTRUCTION_BUDGET_EXHAUSTED)));
                assert_eq!(requests.lock().unwrap().len(), 1);
            } else {
                assert!(matches!(outcome, TurnOutcome::Completed { .. }));
                let requests = requests.lock().unwrap();
                assert_eq!(requests.len(), 2);
                assert!(requests[1].iter().any(|message| {
                    matches!(message.role, Role::User)
                        && message.first_text_content().is_some_and(|text| {
                            text.contains(STEERING_MESSAGE) && text.starts_with("<user-interrupt>")
                        })
                }));
            }
            assert_eq!(
                events
                    .drain()
                    .filter(|event| { matches!(event.event, AgentEvent::TurnOutcome(_)) })
                    .count(),
                1
            );
        });
    }

    #[test]
    fn interactive_reauth_waits_for_its_own_answer() {
        smol::block_on(async {
            let provider = ScriptedProvider {
                results: Mutex::new(VecDeque::from([
                    Err(api_error(401, None)),
                    Ok(text_response(StopReason::EndTurn)),
                ])),
            };
            let mut history = History::new(Vec::new());
            let (agent, events) = make_agent(provider, &mut history);
            let answers = AnswerRouter::default();
            let unrelated = answers.register(agent.agent_id);
            let mut agent = agent.with_answers(Some(answers.clone()));
            let mut run = Box::pin(run_admitted(
                &mut agent,
                TurnId::generate(),
                default_input(),
            ));
            let ask = future::or(
                async {
                    let _ = run.as_mut().await;
                    panic!("turn ended before authentication");
                },
                async {
                    loop {
                        if let AgentEvent::AuthRequired { ask } =
                            events.recv_async().await.unwrap().event
                        {
                            break ask;
                        }
                    }
                },
            )
            .await;
            answers.answer(unrelated.key(), String::new()).unwrap();
            assert!(future::poll_once(run.as_mut()).await.is_none());
            answers.answer(ask, String::new()).unwrap();
            let outcome = run.await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        });
    }

    /// A child report still waiting at the turn budget belongs to a successor
    /// turn; it must not be mistaken for an unsubmitted instruction.
    #[test]
    fn pending_completion_at_turn_budget_is_not_instruction_failure() {
        struct PendingCompletionInbox;

        impl TurnInbox for PendingCompletionInbox {
            fn drain_presented_instructions(&self) -> Vec<(PendingSubmission, AgentInput)> {
                Vec::new()
            }

            fn drain_instructions(&self) -> Vec<AgentInput> {
                Vec::new()
            }
            fn drain_completions(&self) -> Vec<Message> {
                Vec::new()
            }
            fn finish(&self) -> bool {
                false
            }
            fn finish_instructions(&self) -> bool {
                true
            }
            fn instructions_submitted(&self) {}
            fn has_unsubmitted_instructions(&self) -> bool {
                false
            }
        }

        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let (agent, _events) = make_agent(
                MockProvider::new(vec![text_response(StopReason::MaxTokens)]),
                &mut history,
            );
            let mut agent = agent.with_turn_inbox(Some(Arc::new(PendingCompletionInbox)));
            agent.config.max_turns = Some(1);
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(
                outcome,
                TurnOutcome::Completed {
                    reason: DoneReason::MaxTurns,
                    ..
                }
            ));
        });
    }

    /// Reports that land after a final answer: once the first `finish` refuses,
    /// one child observation becomes drainable.
    struct LateReportInbox {
        managed_child: bool,
        refused: Mutex<bool>,
        report: Mutex<Option<Message>>,
    }

    impl LateReportInbox {
        fn new(managed_child: bool) -> Self {
            Self {
                managed_child,
                refused: Mutex::new(false),
                report: Mutex::new(Some(Message::observation(LATE_REPORT.into()))),
            }
        }
    }

    impl TurnInbox for LateReportInbox {
        fn drain_presented_instructions(&self) -> Vec<(PendingSubmission, AgentInput)> {
            Vec::new()
        }

        fn drain_instructions(&self) -> Vec<AgentInput> {
            Vec::new()
        }
        fn drain_completions(&self) -> Vec<Message> {
            if !*self.refused.lock().unwrap() {
                return Vec::new();
            }
            self.report.lock().unwrap().take().into_iter().collect()
        }
        fn finish(&self) -> bool {
            std::mem::replace(&mut *self.refused.lock().unwrap(), true)
        }
        fn finish_instructions(&self) -> bool {
            true
        }
        fn is_managed_child(&self) -> bool {
            self.managed_child
        }
        fn instructions_submitted(&self) {}
        fn has_unsubmitted_instructions(&self) -> bool {
            false
        }
    }

    const LATE_REPORT: &str = "late child report";

    /// A report that arrives after the final answer of the last allowed request
    /// stays pending; the turn keeps its own reason instead of `MaxTurns`.
    #[test]
    fn late_report_at_turn_budget_keeps_done_reason() {
        smol::block_on(async {
            let provider = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
            let requests = Arc::clone(&provider.captured_messages);
            let mut history = History::new(Vec::new());
            let (agent, _events) = make_agent(provider, &mut history);
            let inbox = Arc::new(LateReportInbox::new(true));
            let mut agent = agent.with_turn_inbox(Some(Arc::clone(&inbox) as Arc<dyn TurnInbox>));
            agent.config.max_turns = Some(1);
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(
                outcome,
                TurnOutcome::Completed {
                    reason: DoneReason::EndTurn,
                    ..
                }
            ));
            assert_eq!(requests.lock().unwrap().len(), 1);
            assert!(inbox.report.lock().unwrap().is_some());
        });
    }

    /// A subagent's single report is its last answer, so late child reports
    /// invalidate earlier captures and ask for the complete answer again.
    /// Roots consume them without restating.
    #[test_case(true; "managed_child_restates")]
    #[test_case(false; "root_does_not_restate")]
    fn late_reports_after_final_answer(managed_child: bool) {
        smol::block_on(async {
            let capture = Arc::new(Mutex::new(Some(serde_json::json!({"stale": true}))));
            let invalidations = Arc::new(Mutex::new(0));
            let called = Arc::clone(&invalidations);
            let provider = MockProvider::new(vec![
                text_response(StopReason::EndTurn),
                text_response(StopReason::EndTurn),
            ]);
            let requests = Arc::clone(&provider.captured_messages);
            let mut history = History::new(Vec::new());
            let (agent, _events) = make_agent(provider, &mut history);
            let mut agent = agent
                .with_turn_inbox(Some(Arc::new(LateReportInbox::new(managed_child))))
                .with_local_tool_capture(Arc::clone(&capture))
                .with_instruction_consumed_callback(Arc::new(move || {
                    *called.lock().unwrap() += 1;
                }));
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            let texts: Vec<_> = requests[1]
                .iter()
                .filter_map(Message::first_text_content)
                .collect();
            assert!(texts.contains(&LATE_REPORT));
            assert_eq!(texts.contains(&LATE_REPORTS_NOTE), managed_child);
            assert_eq!(*invalidations.lock().unwrap(), usize::from(managed_child));
            assert_eq!(capture.lock().unwrap().is_none(), managed_child);
        });
    }

    #[test_case(false; "instructions_invalidate_local_capture")]
    #[test_case(true; "observations_preserve_local_capture")]
    fn steering_capture_freshness(observation_only: bool) {
        struct FreshnessInbox {
            instruction: Mutex<Option<AgentInput>>,
            observation: Mutex<Option<Message>>,
        }

        impl TurnInbox for FreshnessInbox {
            fn drain_presented_instructions(&self) -> Vec<(PendingSubmission, AgentInput)> {
                const SUBMISSION: SubmissionId = SubmissionId(1);
                self.drain_instructions()
                    .into_iter()
                    .map(|input| {
                        let presentation = PendingSubmission {
                            id: SUBMISSION,
                            journal_id: None,
                            turn_id: TurnId::generate(),
                            text: input.message.clone(),
                            images: input.images.clone(),
                            already_displayed: true,
                            mcp_startup_notice: None,
                        };
                        (presentation, input)
                    })
                    .collect()
            }

            fn drain_instructions(&self) -> Vec<AgentInput> {
                self.instruction
                    .lock()
                    .unwrap()
                    .take()
                    .into_iter()
                    .collect()
            }
            fn drain_completions(&self) -> Vec<Message> {
                self.observation
                    .lock()
                    .unwrap()
                    .take()
                    .into_iter()
                    .collect()
            }
            fn finish(&self) -> bool {
                true
            }
            fn finish_instructions(&self) -> bool {
                true
            }
            fn instructions_submitted(&self) {}
            fn has_unsubmitted_instructions(&self) -> bool {
                false
            }
        }

        smol::block_on(async {
            let mut input = default_input();
            input.message = STEERING_MESSAGE.into();
            let inbox = Arc::new(FreshnessInbox {
                instruction: Mutex::new((!observation_only).then_some(input)),
                observation: Mutex::new(
                    observation_only.then(|| Message::observation(STEERING_MESSAGE.into())),
                ),
            });
            let capture = Arc::new(Mutex::new(Some(serde_json::json!({"old": true}))));
            let invalidations = Arc::new(Mutex::new(0));
            let called = Arc::clone(&invalidations);
            let provider = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
            let requests = Arc::clone(&provider.captured_messages);
            let mut history = History::new(Vec::new());
            let (agent, _events) = make_agent(provider, &mut history);
            let mut agent = agent
                .with_turn_inbox(Some(inbox))
                .with_local_tool_capture(Arc::clone(&capture))
                .with_instruction_consumed_callback(Arc::new(move || {
                    *called.lock().unwrap() += 1;
                }));
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            assert_eq!(capture.lock().unwrap().is_some(), observation_only);
            assert_eq!(
                *invalidations.lock().unwrap(),
                usize::from(!observation_only)
            );
            assert!(requests.lock().unwrap()[0].iter().any(|message| {
                message.first_text_content().is_some_and(|text| {
                    text.contains(STEERING_MESSAGE)
                        && (observation_only || text.starts_with("<user-interrupt>"))
                })
            }));
        });
    }

    #[test_case(false; "report_after_recovery")]
    #[test_case(true; "missing_report_exhausts_recovery")]
    fn completion_recovery_stays_in_one_turn_and_emits_one_outcome(exhaust: bool) {
        const NUDGE: &str = "report required output";
        const MISSING: &str = "missing required output";
        smol::block_on(async {
            let checks = Arc::new(Mutex::new(0));
            let mut history = History::new(Vec::new());
            let (agent, events) = make_agent(
                MockProvider::new((0..3).map(|_| text_response(StopReason::EndTurn)).collect()),
                &mut history,
            );
            let count = Arc::clone(&checks);
            let mut agent = agent.with_completion_check(Arc::new(move || {
                let mut checks = count.lock().unwrap();
                *checks += 1;
                match *checks {
                    1 | 2 => Ok(Some(NUDGE.into())),
                    _ if exhaust => Err(MISSING.into()),
                    _ => Ok(None),
                }
            }));
            let turn_id = TurnId::generate();
            let outcome = run_admitted(&mut agent, turn_id, default_input()).await;
            assert_eq!(outcome.turn_id(), turn_id);
            assert_eq!(outcome.num_turns(), 3);
            assert_eq!(matches!(outcome, TurnOutcome::Failed { .. }), exhaust);
            drop(agent);
            assert_eq!(*checks.lock().unwrap(), 3);
            assert_eq!(
                events
                    .drain()
                    .filter(|event| matches!(event.event, AgentEvent::TurnOutcome(_)))
                    .count(),
                1
            );
            assert_eq!(
                history
                    .as_slice()
                    .iter()
                    .filter(|message| matches!(message.role, Role::User)
                        && message.content.iter().any(
                            |block| matches!(block, ContentBlock::Text { text } if text == NUDGE)
                        ))
                    .count(),
                2
            );
        });
    }

    #[test_case(None; "unlimited_turn_budget")]
    #[test_case(Some(10); "larger_turn_budget")]
    fn completion_recovery_bounds_an_always_nudging_check(max_turns: Option<u32>) {
        const NUDGE: &str = "report required output";
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let (agent, events) = make_agent(
                MockProvider::new(
                    (0..=MAX_COMPLETION_RECOVERY_ATTEMPTS)
                        .map(|_| text_response(StopReason::EndTurn))
                        .collect(),
                ),
                &mut history,
            );
            let mut agent = agent.with_completion_check(Arc::new(|| Ok(Some(NUDGE.into()))));
            agent.config.max_turns = max_turns;
            let turn_id = TurnId::generate();
            let outcome = run_admitted(&mut agent, turn_id, default_input()).await;
            assert_eq!(outcome.turn_id(), turn_id);
            assert_eq!(outcome.num_turns(), MAX_COMPLETION_RECOVERY_ATTEMPTS + 1);
            assert!(matches!(outcome, TurnOutcome::Failed { .. }));
            drop(agent);
            let outcomes: Vec<_> = events
                .drain()
                .filter_map(|event| match event.event {
                    AgentEvent::TurnOutcome(outcome) => Some(outcome),
                    _ => None,
                })
                .collect();
            assert_eq!(outcomes.len(), 1);
            assert!(matches!(
                &outcomes[0],
                TurnOutcome::Failed { failure, .. }
                    if failure.diagnostic.contains(COMPLETION_RECOVERY_EXHAUSTED)
            ));
            assert_eq!(
                history
                    .as_slice()
                    .iter()
                    .filter(|message| matches!(message.role, Role::User)
                        && message.content.iter().any(
                            |block| matches!(block, ContentBlock::Text { text } if text == NUDGE)
                        ))
                    .count(),
                MAX_COMPLETION_RECOVERY_ATTEMPTS as usize
            );
        });
    }

    #[test_case(None; "recovery_budget")]
    #[test_case(Some(0); "already_exhausted_turn_budget")]
    #[test_case(Some(1); "turn_budget")]
    #[test_case(Some(3); "both_budgets")]
    fn completion_exhaustion_uses_specific_diagnostic(max_turns: Option<u32>) {
        const NUDGE: &str = "report required output";
        const DIAGNOSTIC: &str = "agent result does not match output_schema";
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let (agent, _events) = make_agent(
                MockProvider::new(
                    (0..=MAX_COMPLETION_RECOVERY_ATTEMPTS)
                        .map(|_| text_response(StopReason::EndTurn))
                        .collect(),
                ),
                &mut history,
            );
            let exhausted = Arc::new(Mutex::new(0));
            let count = Arc::clone(&exhausted);
            let mut agent = agent
                .with_completion_check(Arc::new(|| Ok(Some(NUDGE.into()))))
                .with_completion_exhausted(Arc::new(move || {
                    *count.lock().unwrap() += 1;
                    DIAGNOSTIC.into()
                }));
            agent.config.max_turns = max_turns;
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert_eq!(
                outcome.num_turns(),
                max_turns.unwrap_or(MAX_COMPLETION_RECOVERY_ATTEMPTS + 1)
            );
            assert!(matches!(
                outcome,
                TurnOutcome::Failed { failure, .. }
                    if failure.diagnostic.contains(DIAGNOSTIC)
            ));
            assert_eq!(*exhausted.lock().unwrap(), 1);
        });
    }

    #[test]
    fn cancellation_does_not_attempt_missing_report_recovery() {
        smol::block_on(async {
            let (trigger, cancel) = CancelToken::new();
            trigger.cancel();
            let mut history = History::new(Vec::new());
            let (agent, events) = make_agent(MockProvider::new(Vec::new()), &mut history);
            let mut agent = agent
                .with_cancel(cancel)
                .with_completion_check(Arc::new(|| {
                    panic!("cancelled turns must not recover output")
                }));
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Cancelled { .. }));
            drop(agent);
            assert_eq!(
                events
                    .drain()
                    .filter(|event| matches!(event.event, AgentEvent::TurnOutcome(_)))
                    .count(),
                1
            );
        });
    }

    #[test_case(1; "no_recovery_turn_available")]
    #[test_case(2; "one_recovery_turn_available")]
    #[test_case(3; "turn_and_recovery_budgets_exhausted")]
    fn completion_recovery_respects_turn_budget(max_turns: u32) {
        const NUDGE: &str = "report required output";
        smol::block_on(async {
            let checks = Arc::new(Mutex::new(0));
            let mut history = History::new(Vec::new());
            let (agent, events) = make_agent(
                MockProvider::new(
                    (0..max_turns)
                        .map(|_| text_response(StopReason::EndTurn))
                        .collect(),
                ),
                &mut history,
            );
            let count = Arc::clone(&checks);
            let mut agent = agent.with_completion_check(Arc::new(move || {
                *count.lock().unwrap() += 1;
                Ok(Some(NUDGE.into()))
            }));
            agent.config.max_turns = Some(max_turns);
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(
                &outcome,
                TurnOutcome::Failed { failure, .. }
                    if failure.diagnostic.contains(REQUIRED_OUTPUT_BUDGET_EXHAUSTED)
            ));
            assert_eq!(outcome.num_turns(), max_turns);
            drop(agent);
            assert_eq!(*checks.lock().unwrap(), max_turns);
            assert_eq!(history.as_slice().len(), 2 * max_turns as usize);
            assert!(matches!(
                history.as_slice().last().unwrap().role,
                Role::Assistant
            ));
            assert_eq!(
                history
                    .as_slice()
                    .iter()
                    .filter(|message| matches!(message.role, Role::User)
                        && message.content.iter().any(
                            |block| matches!(block, ContentBlock::Text { text } if text == NUDGE)
                        ))
                    .count(),
                (max_turns - 1) as usize
            );
            assert_eq!(
                events
                    .drain()
                    .filter(|event| matches!(event.event, AgentEvent::TurnOutcome(_)))
                    .count(),
                1
            );
        });
    }

    #[test_case(false; "complete_output_at_turn_limit")]
    #[test_case(true; "callback_error_at_turn_limit")]
    fn completion_check_preserves_result_at_turn_limit(fail: bool) {
        const CALLBACK_ERROR: &str = "required output check failed";
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let (agent, _events) = make_agent(
                MockProvider::new(vec![text_response(StopReason::EndTurn)]),
                &mut history,
            );
            let mut agent = agent.with_completion_check(Arc::new(move || {
                if fail {
                    Err(CALLBACK_ERROR.into())
                } else {
                    Ok(None)
                }
            }));
            agent.config.max_turns = Some(1);
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert_eq!(outcome.num_turns(), 1);
            if fail {
                assert!(matches!(
                    outcome,
                    TurnOutcome::Failed { failure, .. }
                        if failure.diagnostic.contains(CALLBACK_ERROR)
                ));
            } else {
                assert!(matches!(
                    outcome,
                    TurnOutcome::Completed {
                        reason: DoneReason::EndTurn,
                        ..
                    }
                ));
            }
            drop(agent);
            assert_eq!(history.as_slice().len(), 2);
            assert!(matches!(
                history.as_slice().last().unwrap().role,
                Role::Assistant
            ));
        });
    }

    #[test_case(""; "empty_system")]
    #[test_case("Custom system prompt"; "custom_system")]
    fn actor_turn_runs_under_committed_policy(system: &str) {
        const MODEL_SPEC: &str = "openai/gpt-4o";
        const MODEL_IDENTITY: &str = "# Model identity\n- Model: gpt-4o\n- Provider: openai";
        let mut history = History::new(Vec::new());
        let provider = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
        let captured_systems = Arc::clone(&provider.captured_systems);
        let params = test_params(provider);
        let plan = AgentMode::Plan(PathBuf::from(TEST_PLAN_PATH));
        let policy = EffectiveAgentConfig::new(
            RunSettings {
                provider: Arc::clone(&params.provider),
                model: Model::from_spec(MODEL_SPEC).unwrap(),
                fast: true,
                workflow: true,
                thinking: ThinkingConfig::Budget(TEST_THINKING_BUDGET),
            },
            plan.clone(),
        );
        let context = TurnContext {
            agent_id: params.agent_id,
            turn_id: None,
            work: ActorWorkIdentity::new(
                params.agent_id,
                ActorWorkKind::Turn {
                    operation_id: 0,
                    turn_id: TurnId::generate(),
                },
                0,
            ),
            output: Default::default(),
            provenance: Default::default(),
            cancel: CancelToken::none(),
            cancel_reason: ReasonedCancelToken::none(),
            generation: 0,
            policy: Some(Arc::new(policy)),
            interrupt: None,
            inbox: None,
            managed_turn: None,
            admission: None,
            compactions: None,
            measurement: None,
            request_inputs: None,
        };
        let (raw_tx, _rx) = flume::unbounded();
        let mut agent = Agent::for_actor_turn(
            params,
            AgentRunParams {
                history: ActorHistory::new(&mut history),
                system: system.into(),
                event_tx: EventSender::new(raw_tx),
                tools: RequestTools::default(),
            },
            &context,
            LoadedInstructions::new(),
        );
        smol::block_on(run_admitted(
            &mut agent,
            TurnId::generate(),
            default_input(),
        ));
        let expected_system = if system.is_empty() {
            MODEL_IDENTITY.to_owned()
        } else {
            format!("{system}\n\n{MODEL_IDENTITY}")
        };
        assert_eq!(*captured_systems.lock().unwrap(), [expected_system]);
        assert_eq!(agent.mode, plan);
        assert!(agent.workflow && agent.opts.fast);
        assert_eq!(
            agent.opts.thinking,
            ThinkingConfig::Budget(TEST_THINKING_BUDGET)
        );
    }

    fn root_context_fixture(content: &str) -> Arc<RootContext> {
        let mut slots = ResolvedSlots::default();
        slots.insert(
            PromptId::System,
            Slot::Identity,
            SlotEntry {
                plugin: ROOT_CONTEXT_PLUGIN.into(),
                name: "default".into(),
                content: content.into(),
            },
        );
        Arc::new(RootContext {
            instructions: Instructions::from_sources(vec![InstructionSource {
                path: ROOT_CONTEXT_PATH.into(),
                label: ROOT_CONTEXT_LABEL.into(),
                content: content.into(),
            }]),
            slots: Arc::new(slots),
        })
    }

    #[test_case(false; "child_followup_preserves_inherited_context")]
    #[test_case(true; "root_admission_supersedes_inherited_context")]
    fn actor_turn_carries_effective_root_context_into_tools(root_admission: bool) {
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let mut params = test_params(MockProvider::new(Vec::new()));
            let inherited = root_context_fixture(INHERITED_CONTEXT);
            params.root_context = Some(Arc::clone(&inherited));
            params.prompt_slots = Arc::clone(&inherited.slots);
            let observed = root_context_fixture(ADMITTED_CONTEXT);
            let slots = Arc::clone(&observed.slots);
            let setup = TurnSetup {
                registry: Arc::clone(&params.registry),
                local_tools: LocalTools::default(),
                mcp: None,
                slots: PromptSlotSource::new(move || {
                    let (sender, receiver) = flume::bounded(1);
                    sender.send((*slots).clone()).unwrap();
                    receiver
                }),
                modes: Arc::clone(&params.modes),
                instructions: root_admission,
            };
            let policy = EffectiveAgentConfig::new(
                RunSettings {
                    provider: Arc::clone(&params.provider),
                    model: params.model.clone(),
                    fast: false,
                    workflow: false,
                    thinking: ThinkingConfig::default(),
                },
                AgentMode::Build,
            )
            .with_context(AgentContextSnapshot::new(TEST_CWD.into()));
            let mut admission = setup.snapshot(&default_input(), Some(&policy));
            if root_admission {
                let journal = Arc::new(SessionJournal::default());
                journal
                    .commit(JournalCommit {
                        agents: vec![test_record(params.agent_id, None)],
                        histories: [(params.agent_id, history.snapshot().clone())].into(),
                        ..Default::default()
                    })
                    .unwrap();
                let prompt = Arc::make_mut(admission.prompt_inputs.as_mut().unwrap());
                prompt.instructions = observed.instructions.clone();
                prompt
                    .bind_context(journal.state_access(params.agent_id, None))
                    .unwrap();
            }
            let admission = resolve_prompt_inputs(admission, true, ContextPolicy::Admission)
                .await
                .unwrap();
            let admitted = admission.prompt_inputs.as_ref().unwrap().root_context();
            let expected = if root_admission {
                let admitted = admitted.unwrap();
                assert!(!Arc::ptr_eq(&admitted, &inherited));
                admitted
            } else {
                assert!(admitted.is_none());
                Arc::clone(&inherited)
            };
            let context = TurnContext {
                agent_id: params.agent_id,
                turn_id: None,
                work: ActorWorkIdentity::new(
                    params.agent_id,
                    ActorWorkKind::Turn {
                        operation_id: 0,
                        turn_id: TurnId::generate(),
                    },
                    0,
                ),
                output: Default::default(),
                provenance: Default::default(),
                cancel: CancelToken::none(),
                cancel_reason: ReasonedCancelToken::none(),
                generation: 0,
                policy: Some(Arc::new(policy)),
                interrupt: None,
                inbox: None,
                managed_turn: None,
                admission: Some(admission),
                compactions: None,
                measurement: None,
                request_inputs: None,
            };
            let (sender, _events) = flume::unbounded();
            let agent = Agent::for_actor_turn(
                params,
                AgentRunParams {
                    history: ActorHistory::new(&mut history),
                    system: expected.instructions.text.clone(),
                    event_tx: EventSender::new(sender),
                    tools: RequestTools::default(),
                },
                &context,
                expected.instructions.loaded.clone(),
            );
            assert!(Arc::ptr_eq(agent.root_context.as_ref().unwrap(), &expected));
            let tool_context = agent.tool_context().unwrap();
            if !root_admission {
                assert!(Arc::ptr_eq(&tool_context.prompt_slots, &inherited.slots));
            }
            let effective = tool_context.root_context.unwrap();
            assert!(Arc::ptr_eq(&effective, &expected));
            let content = if root_admission {
                ADMITTED_CONTEXT
            } else {
                INHERITED_CONTEXT
            };
            assert_eq!(effective.instructions.sources[0].content, content);
            assert_eq!(
                effective.slots.get(PromptId::System, Slot::Identity)[0].content,
                content
            );
        });
    }

    fn test_params(provider: impl Provider + 'static) -> AgentParams {
        AgentParams {
            agent_id: AgentId::generate(),
            provider: Arc::new(provider),
            model: default_model(),
            config: AgentConfig::default(),
            tool_output_lines: ToolOutputLines::default(),
            permissions: Arc::new(PermissionManager::new(
                makima_config::PermissionsConfig {
                    default: makima_config::DefaultEffect::Allow,
                    rules: vec![],
                    ..Default::default()
                },
                PathBuf::from(TEST_CWD),
                makima_config::ProjectConfig::for_project(std::path::Path::new(TEST_CWD)),
                Arc::default(),
            )),
            session_id: None,
            mailbox: None,
            timeouts: makima_providers::Timeouts::default(),
            file_tracker: FileReadTracker::fresh(),
            prompt_slots: Arc::new(crate::prompt::ResolvedSlots::default()),
            root_context: None,
            modes: crate::ModeRegistry::builtin().into(),
            subagent_cancels: Arc::new(crate::cancel::CancelMap::new()),
            registry: Arc::new(crate::tools::ToolRegistry::new()),
            audience: ToolAudience::MAIN,
            question_mode: crate::tools::QuestionMode::Tui,
            interactive_reauth: true,
            model_policy: Arc::new(ModelPolicy::default()),
            providers: Arc::default(),
            file_write_locks: Arc::new(crate::tools::FileWriteLocks::new()),
            offload: None,
            managed_turn: None,
        }
    }

    fn make_agent_with_sender(
        provider: impl Provider + 'static,
        history: &mut History,
        raw_tx: flume::Sender<Envelope>,
        event_rx: flume::Receiver<Envelope>,
    ) -> (Agent<'_>, flume::Receiver<Envelope>) {
        let agent = Agent::new(
            test_params(provider),
            AgentRunParams {
                history: ActorHistory::new(history),
                system: "system".into(),
                event_tx: EventSender::new(raw_tx),
                tools: RequestTools::default(),
            },
        );
        (agent, event_rx)
    }

    fn default_input() -> AgentInput {
        AgentInput {
            message: "hello".into(),
            images: Vec::new(),
            preamble: Vec::new(),
            prompt: None,
        }
    }

    #[test]
    fn startup_notice_is_appended_to_user_turn_for_model_and_display() {
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let (mut agent, _event_rx) = make_agent(
                MockProvider::new(vec![text_response(StopReason::EndTurn)]),
                &mut history,
            );
            admit(&mut agent);
            agent.admission.as_mut().unwrap().mcp_startup_notice = Some(2);

            agent.run(TurnId::generate(), default_input()).await;
            drop(agent);

            let message = history.as_slice().first().unwrap();
            assert_eq!(
                message.user_text(),
                Some(
                    "hello\n[system: 2 MCP servers are not ready; MCP tools are unavailable for this turn]"
                )
            );
            assert!(matches!(
                message.content.last(),
                Some(ContentBlock::Text { text }) if text == "[system: 2 MCP servers are not ready; MCP tools are unavailable for this turn]"
            ));
        });
    }

    #[test]
    fn internal_child_observation_reaches_provider_without_empty_user_message() {
        smol::block_on(async {
            const RESULT: &str =
                "[internal child-result data, not a user instruction] child result";
            let source = makima_providers::ObservationSource::ChildResult {
                agent_id: AgentId::generate().to_string(),
                turn_id: TurnId::generate().to_string(),
            };
            let provider = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
            let requests = Arc::clone(&provider.captured_messages);
            let mut history = History::new(Vec::new());
            let (mut agent, _events) = make_agent(provider, &mut history);
            let mut input = default_input();
            input.message.clear();
            input.preamble = vec![Message {
                observation_source: Some(source.clone()),
                ..Message::observation(RESULT.into())
            }];
            run_admitted(&mut agent, TurnId::generate(), input).await;
            drop(agent);
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            let messages = &requests[0];
            assert_eq!(messages.len(), 1);
            assert!(messages[0].is_observation());
            assert_eq!(messages[0].user_text(), Some(RESULT));
            assert_eq!(messages[0].observation_source, Some(source.clone()));
            assert_eq!(history.as_slice()[0].observation_source, Some(source));
            assert!(messages.iter().all(|message| !message.content.is_empty()));
        });
    }

    #[test]
    fn run_ingests_preamble_then_mailbox_then_user_message() {
        smol::block_on(async {
            let id = makima_storage::id::MakimaId::generate();
            let mailbox = SessionMailbox::new(id);
            mailbox.push("mailbox".into(), false);
            let mut history = History::new(Vec::new());
            let (mut agent, _event_rx) = make_agent(
                MockProvider::new(vec![text_response(StopReason::EndTurn)]),
                &mut history,
            );
            agent.mailbox = Some(mailbox);
            let mut input = default_input();
            input.preamble = vec![Message::observation("preamble".into())];

            run_admitted(&mut agent, TurnId::generate(), input).await;
            drop(agent);

            assert_eq!(history.as_slice()[0].user_text(), Some("preamble"));
            assert_eq!(history.as_slice()[1].user_text(), Some("mailbox"));
            assert_eq!(history.as_slice()[2].user_text(), Some("hello"));
        });
    }

    #[test]
    fn queued_input_drains_preamble_and_mailbox() {
        smol::block_on(async {
            let id = makima_storage::id::MakimaId::generate();
            let mailbox = SessionMailbox::new(id);
            mailbox.push("mailbox".into(), false);
            let mut input = default_input();
            input.preamble = vec![Message::observation("preamble".into())];
            let source = MockInterruptSource::new(vec![ExtractedCommand::Interrupt(vec![input])]);
            let mut history = History::new(Vec::new());
            let (mut agent, _event_rx) = make_agent(MockProvider::new(Vec::new()), &mut history);
            agent.mailbox = Some(mailbox);
            let mut agent = agent.with_interrupt_source(source);

            assert!(agent.handle_queued_command().await.unwrap());
            drop(agent);

            let text = history
                .as_slice()
                .iter()
                .map(Message::user_text)
                .collect::<Vec<_>>();
            assert_eq!(text, [Some("preamble"), Some("mailbox"), Some("hello")]);
            assert!(history.as_slice()[0].is_observation());
            assert!(history.as_slice()[1].is_observation());
        });
    }

    #[test]
    fn wake_only_run_does_not_insert_an_empty_user_turn() {
        smol::block_on(async {
            let id = makima_storage::id::MakimaId::generate();
            let mailbox = SessionMailbox::new(id);
            mailbox.push("failed".into(), true);
            let mut history = History::new(Vec::new());
            let (mut agent, _event_rx) = make_agent(
                MockProvider::new(vec![text_response(StopReason::EndTurn)]),
                &mut history,
            );
            agent.mailbox = Some(mailbox);
            let mut input = default_input();
            input.message.clear();

            run_admitted(&mut agent, TurnId::generate(), input).await;
            drop(agent);

            assert_eq!(history.as_slice().len(), 2);
            assert!(history.as_slice()[0].is_observation());
            assert!(matches!(history.as_slice()[1].role, Role::Assistant));
        });
    }

    fn drain_events(rx: &flume::Receiver<Envelope>) -> Vec<Envelope> {
        let mut events = Vec::new();
        while let Ok(e) = rx.try_recv() {
            events.push(e);
        }
        events
    }

    async fn run_agent(provider: MockProvider, max_turns: Option<u32>) -> (u32, DoneReason) {
        let mut history = History::new(Vec::new());
        let (mut agent, _event_rx) = make_agent(provider, &mut history);
        agent.config.max_turns = max_turns;
        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        match outcome {
            TurnOutcome::Completed {
                num_turns, reason, ..
            } => (num_turns, reason),
            other => panic!("expected completed outcome, got {other:?}"),
        }
    }

    fn has_event(events: &[Envelope], predicate: impl Fn(&AgentEvent) -> bool) -> bool {
        events.iter().any(|e| predicate(&e.event))
    }

    fn terminal_outcomes(events: &[Envelope]) -> Vec<&TurnOutcome> {
        events
            .iter()
            .filter_map(|envelope| match &envelope.event {
                AgentEvent::TurnOutcome(outcome) => Some(outcome),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn run_emits_same_completed_outcome_once() {
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let (mut agent, event_rx) = make_agent(
                MockProvider::new(vec![text_response(StopReason::EndTurn)]),
                &mut history,
            );
            let turn_id = TurnId::generate();
            let outcome = run_admitted(&mut agent, turn_id, default_input()).await;
            let events = drain_events(&event_rx);
            let terminal = terminal_outcomes(&events);
            assert_eq!(terminal, [&outcome]);
            assert_eq!(outcome.turn_id(), turn_id);
        });
    }

    #[test]
    fn run_emits_same_failed_outcome_once() {
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let provider = StubStreamProvider {
                fail: Some((400, None)),
                ..Default::default()
            };
            let (mut agent, event_rx) = make_agent(provider, &mut history);
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Failed { .. }));
            let events = drain_events(&event_rx);
            assert_eq!(terminal_outcomes(&events), [&outcome]);
        });
    }

    #[test]
    fn reused_agent_fails_then_succeeds() {
        smol::block_on(async {
            let provider = ScriptedProvider {
                results: Mutex::new(VecDeque::from([
                    Err(AgentError::api(400, "bad request")),
                    Ok(text_response(StopReason::EndTurn)),
                ])),
            };
            let mut history = History::new(Vec::new());
            let (mut agent, event_rx) = make_agent(provider, &mut history);

            let failed = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            let completed = run_admitted(&mut agent, TurnId::generate(), default_input()).await;

            assert!(matches!(failed, TurnOutcome::Failed { num_turns: 0, .. }));
            assert!(matches!(
                completed,
                TurnOutcome::Completed { num_turns: 1, .. }
            ));
            let events = drain_events(&event_rx);
            assert_eq!(terminal_outcomes(&events), [&failed, &completed]);
        });
    }

    #[test]
    fn reused_agent_reports_per_turn_usage_and_turn_count() {
        smol::block_on(async {
            let mut first = text_response(StopReason::EndTurn);
            first.usage.input = 11;
            let mut second = text_response(StopReason::EndTurn);
            second.usage.input = 22;
            let mut history = History::new(Vec::new());
            let (mut agent, _event_rx) =
                make_agent(MockProvider::new(vec![first, second]), &mut history);

            let first = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            let second = run_admitted(&mut agent, TurnId::generate(), default_input()).await;

            assert_eq!(first.usage().input, 11);
            assert_eq!(second.usage().input, 22);
            assert_eq!(first.num_turns(), 1);
            assert_eq!(second.num_turns(), 1);
        });
    }

    #[test]
    fn root_and_child_completions_write_cumulative_usage_once() {
        const INPUTS: [u32; 3] = [11, 22, 33];
        const TOTALS: [u32; 3] = [11, 33, 66];
        smol::block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let model = default_model();
            let mut session = StoredSession::new(&model.spec(), TEST_CWD);
            let root = AgentId::generate();
            let child = AgentId::generate();
            session.bind_root_id(root).unwrap();
            let writer = SessionWriter::open_session(dir.path(), &session).unwrap();
            let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
            journal.bind_writer(writer).unwrap();
            journal
                .commit(JournalCommit {
                    agents: vec![test_record(child, Some(root))],
                    ..Default::default()
                })
                .unwrap();

            for (id, input) in [root, child, root].into_iter().zip(INPUTS) {
                let mut response = text_response(StopReason::EndTurn);
                response.usage.input = input;
                let mut history = History::new(Vec::new()).with_journal(id, Arc::clone(&journal));
                let mut params = test_params(MockProvider::new(vec![response]));
                params.agent_id = id;
                let (tx, _rx) = flume::unbounded();
                let mut agent = Agent::new(
                    params,
                    AgentRunParams {
                        history: ActorHistory::new(&mut history),
                        system: String::new(),
                        event_tx: EventSender::new(tx),
                        tools: RequestTools::default(),
                    },
                );
                assert!(matches!(
                    run_admitted(&mut agent, TurnId::generate(), default_input()).await,
                    TurnOutcome::Completed { .. }
                ));
            }
            journal.flush().await.unwrap();
            let log = read_to_string(dir.path().join(format!("{}.jsonl", session.id))).unwrap();
            let totals: Vec<_> = log
                .lines()
                .filter_map(|line| {
                    let Record::Usage {
                        token_usage,
                        usage_by_model,
                    } = serde_json::from_str(line).unwrap()
                    else {
                        return None;
                    };
                    assert_eq!(usage_by_model.len(), 1);
                    assert_eq!(usage_by_model[&model.id], token_usage.billed(None));
                    Some(token_usage.input)
                })
                .collect();
            assert_eq!(totals, TOTALS);
            let saved = StoredSession::load_from(session.id, dir.path()).unwrap();
            assert_eq!(
                SessionJournal::from_session(&saved).unwrap().usage(),
                journal.usage()
            );
        });
    }

    #[test]
    fn terminal_delivery_failure_does_not_change_outcome() {
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let (raw_tx, event_rx) = flume::bounded(1);
            let (mut agent, event_rx) = make_agent_with_sender(
                MockProvider::new(vec![text_response(StopReason::EndTurn)]),
                &mut history,
                raw_tx,
                event_rx,
            );

            let turn_id = TurnId::generate();
            let outcome = run_admitted(&mut agent, turn_id, default_input()).await;

            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            assert_eq!(outcome.turn_id(), turn_id);
            assert_eq!(outcome.num_turns(), 1);
            assert_eq!(
                event_rx
                    .drain()
                    .filter(|envelope| matches!(envelope.event, AgentEvent::TurnOutcome(_)))
                    .count(),
                0,
                "terminal delivery must not be retried after the full channel rejects it"
            );
        });
    }

    fn has_interrupt_in_history(history: &[Message]) -> bool {
        history.iter().any(|m| {
            m.content.iter().any(
                |b| matches!(b, ContentBlock::Text { text } if text.contains("<user-interrupt>")),
            )
        })
    }

    fn tool_call_response(tool_name: &str, tool_id: &str) -> StreamResponse {
        StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(
                    tool_id,
                    tool_name,
                    serde_json::json!({"pattern": "*.nonexistent_test_xyz", "path": "/tmp"}),
                )],
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(StopReason::ToolUse),
        }
    }

    fn tool_use_response(tool_name: &str, input: Value) -> StreamResponse {
        StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use("t1", tool_name, input)],
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(StopReason::ToolUse),
        }
    }

    /// A temporary agent closed with its creator's tool can still owe the
    /// turn a response it got; the turn's totals wait for that charge
    /// instead of settling without it.
    #[test]
    fn owed_temporary_charge_lands_in_turn_total() {
        const TOOL: &str = "start_helper";
        const OWED: TokenUsage = TokenUsage {
            input: 1_000,
            output: 100,
            cache_read: 0,
            cache_creation: 0,
        };
        smol::block_on(async {
            let provider = ScriptedProvider {
                results: Mutex::new(VecDeque::from([
                    Ok(tool_use_response(TOOL, serde_json::json!({}))),
                    Ok(text_response(StopReason::EndTurn)),
                ])),
            };
            let mut history = History::new(Vec::new());
            let (mut agent, events) = make_agent(provider, &mut history);
            let (owed_tx, owed) = flume::bounded(1);
            let helper = crate::tools::local_tool(ToolAudience::MODEL, move |_, ctx| {
                owed_tx
                    .send((Arc::clone(&ctx.ledger), ctx.ledger.owe()))
                    .unwrap();
                Box::pin(async { Ok("started".into()) })
            });
            agent = agent.with_local_tools(Arc::new(HashMap::from([(TOOL.into(), helper)])));
            agent.tools = RequestTools::assembled(
                serde_json::json!([{"name":TOOL,"description":"fixture","input_schema":{"type":"object"}}]),
                &agent.config,
                &agent.model,
            );
            let late_charge = async {
                let (ledger, charge) = owed.recv_async().await.unwrap();
                let mut completed = 0;
                while completed < 2 {
                    if let AgentEvent::TurnComplete(_) = events.recv_async().await.unwrap().event {
                        completed += 1;
                    }
                }
                ledger.add(OWED, None, None);
                drop(charge);
            };
            let (outcome, ()) = futures_lite::future::zip(
                run_admitted(&mut agent, TurnId::generate(), default_input()),
                late_charge,
            )
            .await;
            assert_eq!(outcome.usage(), OWED);
        });
    }

    /// The agent's hook judges calls to tools that do not exist too, so a
    /// rejection budget it keeps ends a model that repeats an unavailable
    /// name: rejections, then an abort that fails the turn.
    #[test]
    fn pre_tool_hook_budget_covers_unavailable_tools() {
        const MISSING: &str = "no_such_tool";
        const REJECTION: &str = "no tools now";
        const ABORT_REASON: &str = "too many tool calls";
        const LAST_CALL: &str = "last";
        const REJECTED_CALLS: usize = 2;
        smol::block_on(async {
            let calls = (0..REJECTED_CALLS)
                .map(|_| serde_json::json!({}))
                .chain([serde_json::json!({ LAST_CALL: true })])
                .map(|input| Ok(tool_use_response(MISSING, input)));
            let provider = ScriptedProvider {
                results: Mutex::new(calls.collect()),
            };
            let mut history = History::new(Vec::new());
            let (mut agent, _events) = make_agent(provider, &mut history);
            let hook = crate::tools::test_support::ScriptedPreToolHook::new(|input| {
                if input.get(LAST_CALL).is_some() {
                    crate::tools::hook::PreToolVerdict::Abort(ABORT_REASON.into())
                } else {
                    crate::tools::hook::PreToolVerdict::Reject(REJECTION.into())
                }
            });
            agent.registry.set_pre_tool_call_hook(hook.clone());
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            drop(agent);
            assert!(
                matches!(&outcome, TurnOutcome::Failed { failure, .. }
                    if failure.kind == crate::TurnFailureKind::Aborted && failure.diagnostic == ABORT_REASON),
                "{outcome:?}"
            );
            let judged: Vec<_> = hook.seen().into_iter().map(|(tool, _)| tool).collect();
            assert_eq!(judged, vec![MISSING.to_owned(); REJECTED_CALLS + 1]);
        });
    }

    /// The hook stops the first call and its sibling, neither runs, and the
    /// turn fails instead of asking the model again.
    #[test]
    fn pre_tool_hook_abort_fails_turn() {
        const TOOL: &str = "report_result";
        const ABORT_REASON: &str = "handoff only";
        smol::block_on(async {
            let calls = StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: ["t1", "t2"]
                        .map(|id| ContentBlock::tool_use(id, TOOL, serde_json::json!({})))
                        .into(),
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(StopReason::ToolUse),
            };
            let provider = ScriptedProvider {
                results: Mutex::new(VecDeque::from([Ok(calls)])),
            };
            let mut history = History::new(Vec::new());
            let (mut agent, _events) = make_agent(provider, &mut history);
            let ran = Arc::new(Mutex::new(0));
            let recorded = Arc::clone(&ran);
            let report = crate::tools::local_tool(ToolAudience::MODEL, move |_, _ctx| {
                *recorded.lock().unwrap() += 1;
                Box::pin(async { Ok("ran".into()) })
            });
            agent = agent.with_local_tools(Arc::new(HashMap::from([(TOOL.into(), report)])));
            agent.tools = RequestTools::assembled(
                serde_json::json!([{"name":TOOL,"description":"fixture","input_schema":{"type":"object"}}]),
                &agent.config,
                &agent.model,
            );
            let hook = crate::tools::test_support::ScriptedPreToolHook::new(|_| {
                crate::tools::hook::PreToolVerdict::Abort(ABORT_REASON.into())
            });
            agent.registry.set_pre_tool_call_hook(hook);

            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            drop(agent);

            assert!(
                matches!(&outcome, TurnOutcome::Failed { failure, .. }
                    if failure.kind == crate::TurnFailureKind::Aborted && failure.diagnostic == ABORT_REASON),
                "{outcome:?}"
            );
            assert_eq!(*ran.lock().unwrap(), 0);
            let results: Vec<_> = history
                .as_slice()
                .iter()
                .flat_map(|message| &message.content)
                .filter_map(|block| match block {
                    ContentBlock::ToolResult {
                        content, is_error, ..
                    } => Some((content.as_str(), *is_error)),
                    _ => None,
                })
                .collect();
            assert_eq!(results, vec![(ABORT_REASON, true); 2]);
        });
    }

    #[test_case(false, false, false; "text_disconnected")]
    #[test_case(true, false, false; "text_full")]
    #[test_case(false, true, false; "tool_disconnected")]
    #[test_case(true, true, false; "tool_full")]
    #[test_case(false, true, true; "retry_tool_disconnected")]
    #[test_case(true, true, true; "retry_tool_full")]
    fn retained_runs_preserve_presentation_channel_failure(full: bool, tools: bool, retry: bool) {
        smol::block_on(async {
            const TOOL: &str = "report_result";
            const TEXT: &str = "response";
            let mut results = VecDeque::new();
            if retry {
                results.push_back(Err(api_error(429, Some(RetryKind::RateLimit))));
            }
            if tools {
                results.push_back(Ok(tool_use_response(TOOL, serde_json::json!({"ok":true}))));
            }
            results.push_back(Ok(text_response(StopReason::EndTurn)));
            let provider = ScriptedProvider {
                results: Mutex::new(results),
            };
            let (tx, rx) = flume::bounded(1);
            if full {
                tx.send(Envelope {
                    event: AgentEvent::Nudge,
                    subagent: None,
                    identity: None,
                })
                .unwrap();
            }
            let (unused_tx, unused_rx) = flume::unbounded();
            drop(unused_tx);
            let mut history = History::new(Vec::new());
            let (mut agent, _) = make_agent_with_sender(provider, &mut history, tx, unused_rx);
            let retained_rx = if full {
                Some(rx)
            } else {
                drop(rx);
                None
            };
            let ticket = crate::TurnTicket::new(TurnId::generate(), Arc::new(()));
            agent.event_tx = agent.event_tx.with_output(ticket.output());
            agent.timeouts.retry.base_delay = std::time::Duration::ZERO;
            agent.timeouts.retry.max_delay = std::time::Duration::ZERO;
            let calls = Arc::new(Mutex::new(0));
            let recorded = Arc::clone(&calls);
            let report = crate::tools::local_tool(ToolAudience::MODEL, move |value, _ctx| {
                assert_eq!(value, serde_json::json!({"ok":true}));
                *recorded.lock().unwrap() += 1;
                Box::pin(async { Ok("recorded".into()) })
            });
            agent = agent.with_local_tools(Arc::new(std::collections::HashMap::from([(
                TOOL.into(),
                report,
            )])));
            agent.tools = RequestTools::assembled(
                serde_json::json!([{"name":TOOL,"description":"fixture","input_schema":{"type":"object"}}]),
                &agent.config,
                &agent.model,
            );
            let outcome = run_admitted(&mut agent, ticket.turn_id(), default_input()).await;
            let expected = crate::TurnFailure::from_agent_error(&AgentError::Channel);
            assert!(matches!(&outcome, TurnOutcome::Failed { failure, .. }
                if failure.kind == expected.kind && failure.diagnostic == expected.diagnostic));
            assert_eq!(*calls.lock().unwrap(), 0);
            ticket.resolve(outcome);
            assert_eq!(
                ticket.peek_result().unwrap().text,
                if retry || tools { "" } else { TEXT }
            );
            drop(agent);
            drop(retained_rx);
            assert!(!history.as_slice().iter().any(|message| {
                matches!(message.role, Role::Assistant)
                    && message
                        .content
                        .iter()
                        .any(|block| matches!(block, ContentBlock::Text { text } if text == TEXT))
            }));
        });
    }

    #[test]
    fn mcp_definitions_refresh_per_request() {
        smol::block_on(async {
            let provider = MockProvider::new(vec![
                tool_use_response(
                    crate::mcp::TOOL_SEARCH_TOOL_NAME,
                    serde_json::json!({"query": "fetch issue"}),
                ),
                text_response(StopReason::EndTurn),
            ]);
            let captured = Arc::clone(&provider.captured_tools);
            let mut history = History::new(Vec::new());
            let (agent, _event_rx) = make_agent(provider, &mut history);
            let mut agent = agent.with_mcp(Some(crate::mcp::test_support::stub_session(&[(
                "srv.fetch_issue",
                "Fetch a GitHub issue",
            )])));
            run_admitted(&mut agent, TurnId::generate(), default_input()).await;

            let captured = captured.lock().unwrap();
            assert_eq!(captured.len(), 2);
            let first = tool_names(&captured[0]);
            assert!(first.contains(&crate::mcp::TOOL_SEARCH_TOOL_NAME));
            assert!(!first.contains(&"srv__fetch_issue"));
            assert!(tool_names(&captured[1]).contains(&"srv__fetch_issue"));
        });
    }

    fn small_context_model(context_window: u32, max_output_tokens: u32) -> Model {
        let mut model = default_model();
        model.context_window = context_window;
        model.max_output_tokens = Some(max_output_tokens);
        model
    }

    #[track_caller]
    fn assert_ends_with_cancel_marker(history: &History) {
        let last = history.as_slice().last().unwrap();
        assert!(matches!(last.role, Role::User));
        assert!(
            matches!(&last.content[0], ContentBlock::Text { text } if text == "[Cancelled by user]")
        );
    }

    /// A truncated answer buys another turn, but only until one of the two
    /// budgets runs out: the continuation limit or the caller's `max_turns`.
    #[test_case(&[StopReason::EndTurn], None, 1, DoneReason::EndTurn ; "end_turn_completes")]
    #[test_case(&[StopReason::MaxTokens, StopReason::EndTurn], None, 2, DoneReason::EndTurn ; "max_tokens_continues")]
    #[test_case(&[StopReason::MaxTokens; 4], None, 4, DoneReason::MaxTokens ; "max_tokens_gives_up_after_limit")]
    #[test_case(&[StopReason::MaxTokens, StopReason::EndTurn], Some(1), 1, DoneReason::MaxTurns ; "turn_budget_exhausted")]
    fn turn_counting(
        stops: &[StopReason],
        max_turns: Option<u32>,
        expected_turns: u32,
        expected_reason: DoneReason,
    ) {
        smol::block_on(async {
            let responses: Vec<_> = stops.iter().map(|s| text_response(*s)).collect();
            let provider = MockProvider::new(responses);
            let (turns, reason) = run_agent(provider, max_turns).await;
            assert_eq!(turns, expected_turns);
            assert_eq!(reason, expected_reason);
        });
    }

    #[test_case(Some(true),  true,  true  ; "after_tool_use_turn")]
    #[test_case(Some(false), true,  true  ; "after_text_only_turn")]
    #[test_case(None,        false, false ; "channel_empty")]
    fn interrupt_handling(queued: Option<bool>, expect_consumed: bool, expect_injected: bool) {
        smol::block_on(async {
            let source = if queued.is_some() {
                Some(MockInterruptSource::new(vec![ExtractedCommand::Interrupt(
                    vec![default_input()],
                )]))
            } else {
                None
            };

            let tool_use = queued.unwrap_or(true);
            let responses = if tool_use {
                vec![
                    tool_call_response("glob", "t1"),
                    text_response(StopReason::EndTurn),
                ]
            } else {
                vec![
                    text_response(StopReason::EndTurn),
                    text_response(StopReason::EndTurn),
                ]
            };

            let mut history = History::new(Vec::new());
            let (mut agent, event_rx) = make_agent(MockProvider::new(responses), &mut history);
            if let Some(s) = source {
                agent = agent.with_interrupt_source(s);
            }
            let _ = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            let events = drain_events(&event_rx);

            assert_eq!(
                has_event(&events, |e| matches!(
                    e,
                    AgentEvent::QueueItemConsumed { .. }
                )),
                expect_consumed,
            );
            assert_eq!(
                has_interrupt_in_history(history.as_slice()),
                expect_injected
            );
        });
    }

    fn cancelled_token() -> CancelToken {
        let (trigger, token) = CancelToken::new();
        trigger.cancel();
        token
    }

    /// A compaction taken from the queue runs in the turn; cancelling it
    /// through its own token cancels it alone, before its strategy runs, and
    /// the turn goes on. After a final reply that leaves the turn nothing
    /// to do, so a reply over the threshold compacts before the next turn's
    /// request instead.
    #[test_case(
        vec![ExtractedCommand::Compact { instructions: None, op: None, cancel: None }],
        vec![tool_call_response("glob", "t1"), text_response(StopReason::EndTurn)],
        1,
        true
        ; "compaction_via_interrupt_source"
    )]
    #[test_case(
        vec![ExtractedCommand::Compact { instructions: None, op: None, cancel: Some(cancelled_token()) }],
        vec![tool_call_response("glob", "t1"), text_response(StopReason::EndTurn)],
        0,
        false
        ; "cancelled_extracted_compaction_keeps_the_turn"
    )]
    #[test_case(
        vec![ExtractedCommand::Compact { instructions: None, op: None, cancel: Some(cancelled_token()) }],
        vec![measured_reply()],
        0,
        false
        ; "cancelled_extracted_compaction_leaves_auto_compaction_to_next_turn"
    )]
    fn compaction_through_interrupt(
        commands: Vec<ExtractedCommand>,
        responses: Vec<StreamResponse>,
        compactions: usize,
        compacted: bool,
    ) {
        smol::block_on(async {
            let source = MockInterruptSource::new(commands);

            let mut history =
                History::new((0..10).map(|i| Message::user(format!("msg {i}"))).collect());
            let provider = MockProvider::new(responses);
            let requests = Arc::clone(&provider.captured_messages);
            let (agent, _event_rx) = make_agent(provider, &mut history);
            let strategy = ScriptedStrategy::install(&agent.registry);
            let mut agent = agent.with_interrupt_source(source);
            agent.model = Arc::new(compacting_model());
            let result = run_admitted(&mut agent, TurnId::generate(), default_input()).await;

            assert!(matches!(result, TurnOutcome::Completed { .. }));
            assert_eq!(strategy.calls.lock().unwrap().len(), compactions);
            let last = requests.lock().unwrap().last().unwrap().clone();
            assert_eq!(
                last.first().and_then(Message::first_text_content) == Some(SCRIPTED_CHECKPOINT),
                compacted
            );
        });
    }

    /// A compaction taken from the queue after a final reply and cancelled
    /// on its own changes nothing, so the turn ends with that reply instead
    /// of asking the provider again.
    #[test]
    fn cancelled_extracted_compaction_after_final_reply_ends_the_turn() {
        smol::block_on(async {
            let source = MockInterruptSource::new(vec![ExtractedCommand::Compact {
                instructions: None,
                op: None,
                cancel: Some(cancelled_token()),
            }]);
            let provider = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
            let requests = Arc::clone(&provider.captured_messages);
            let mut history = History::new(Vec::new());
            let (agent, _events) = make_agent(provider, &mut history);
            let strategy = ScriptedStrategy::install(&agent.registry);
            let mut agent = agent.with_interrupt_source(source);
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            assert!(strategy.calls.lock().unwrap().is_empty());
            assert_eq!(requests.lock().unwrap().len(), 1);
        });
    }

    #[test_case(true,  170_000, true  ; "enabled_and_over_threshold")]
    #[test_case(true,  150_000, false ; "enabled_but_below_threshold")]
    #[test_case(false, 170_000, false ; "disabled_even_over_threshold")]
    fn try_auto_compact_behavior(enabled: bool, context_size: u32, expected: bool) {
        smol::block_on(async {
            let mut history =
                History::new(vec![Message::user("go".into()), reply_text("done".into())]);
            let (mut agent, event_rx) = make_agent(MockProvider::new(Vec::new()), &mut history);
            let strategy = ScriptedStrategy::install(&agent.registry);
            agent.model = Arc::new(small_context_model(200_000, 8_192));
            agent.auto_compact = enabled;
            agent.context_size = context_size;
            let result = agent.try_auto_compact().await.unwrap();

            assert_eq!(result, expected);
            assert_eq!(strategy.calls.lock().unwrap().len(), usize::from(expected));
            drop(agent);
            assert_eq!(
                has_event(&drain_events(&event_rx), |e| matches!(
                    e,
                    AgentEvent::CompactionStarted { .. }
                )),
                expected,
            );
        });
    }

    #[test]
    fn do_compact_appends_post_instructions_to_continue_message() {
        smol::block_on(async {
            const POST: &str = "Re-read plan.md";
            let mut history =
                History::new(vec![Message::user("go".into()), reply_text("done".into())]);
            let (mut agent, _event_rx) = make_agent(MockProvider::new(Vec::new()), &mut history);
            ScriptedStrategy::install(&agent.registry);
            agent.config.post_compaction_instructions = Some(POST.into());
            agent
                .do_compact(None, None, None, CompactionMode::InTurn)
                .await
                .unwrap();
            drop(agent);

            let last = history.as_slice().last().unwrap();
            assert!(matches!(
                &last.content[0],
                ContentBlock::Text { text } if text.ends_with(POST) && text != POST
            ));
        });
    }

    const OVER_THRESHOLD: u32 = 19_000;
    const POST_COMPACTION: &str = "post compaction instructions";
    const NEXT_INPUT: &str = "next input";
    const RESTATE: &str = "restate the answer";
    const COMPACTION_RAISED: &str = "strategy gave up";
    const CONTINUE_AFTER_COMPACT_PREFIX: &str = "Continue with the next step";
    /// Over the threshold of `compacting_model` as message bytes on their own.
    const OVER_THRESHOLD_CHARS: usize = 76_000;
    /// Under that threshold alone, over it with as much system prompt.
    const HALF_THRESHOLD_CHARS: usize = 40_000;
    const SMALL_CHARS: usize = 400;
    /// A measured request well under the threshold of `compacting_model`.
    const SMALL_MEASURED: u32 = 100;

    fn compacting_model() -> Model {
        small_context_model(20_000, 4_096)
    }

    fn reply_text(text: String) -> Message {
        assistant_response(vec![ContentBlock::Text { text }]).message
    }

    fn measured_reply() -> StreamResponse {
        let mut reply = text_response(StopReason::EndTurn);
        reply.usage.input = OVER_THRESHOLD;
        reply
    }

    fn texts(messages: &[Message]) -> Vec<&str> {
        messages
            .iter()
            .map(|message| message.first_text_content().unwrap_or_default())
            .collect()
    }

    fn compaction_events(events: &[Envelope]) -> (usize, Vec<CompactionStatus>) {
        let started = events
            .iter()
            .filter(|envelope| matches!(envelope.event, AgentEvent::CompactionStarted { .. }))
            .count();
        let done = events
            .iter()
            .filter_map(|envelope| match &envelope.event {
                AgentEvent::CompactionDone { status, .. } => Some(*status),
                _ => None,
            })
            .collect();
        (started, done)
    }

    /// An over-threshold final reply without usage from the provider.
    fn unmeasured_reply() -> StreamResponse {
        assistant_response(vec![ContentBlock::Text {
            text: "x".repeat(OVER_THRESHOLD_CHARS),
        }])
    }

    /// An over-threshold final reply to a request measured well under it.
    fn long_reply_to_small_request() -> StreamResponse {
        let mut reply = unmeasured_reply();
        reply.usage.input = SMALL_MEASURED;
        reply
    }

    const RESUMABLE_TOOL: &str = "resumable_probe";
    const RESUMED_OUTPUT: &str = "resumed answer";

    /// A stateless tool a restart runs again.
    struct ResumableProbe;

    struct ResumableRun;

    impl crate::tools::ToolInvocation for ResumableRun {
        fn start_header(&self) -> crate::tools::HeaderFuture {
            crate::tools::HeaderFuture::Ready(crate::tools::HeaderResult::plain(
                RESUMABLE_TOOL.into(),
            ))
        }

        fn execute<'a>(self: Box<Self>, _: &'a ToolContext) -> crate::tools::ExecFuture<'a> {
            Box::pin(async { Ok(crate::ToolOutput::Plain(RESUMED_OUTPUT.into())).into() })
        }
    }

    impl crate::tools::Tool for ResumableProbe {
        fn name(&self) -> &str {
            RESUMABLE_TOOL
        }

        fn description(&self, _: &crate::tools::DescriptionContext) -> std::borrow::Cow<'_, str> {
            "resumable probe".into()
        }

        fn schema(&self) -> Value {
            serde_json::json!({ "type": "object", "properties": {} })
        }

        fn resumable(&self) -> bool {
            true
        }

        fn parse(
            &self,
            _: &Value,
        ) -> Result<Box<dyn crate::tools::ToolInvocation>, crate::tools::ParseError> {
            Ok(Box::new(ResumableRun))
        }
    }

    /// Whether every call in {messages} has its result in the next message.
    fn results_follow_calls(messages: &[Message]) -> bool {
        messages.iter().enumerate().all(|(index, message)| {
            message.tool_uses().all(|(id, _, _)| {
                messages.get(index + 1).is_some_and(|next| {
                    next.content.iter().any(|block| {
                        matches!(block, ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == id)
                    })
                })
            })
        })
    }

    /// How the turns after a restart with a pending call go.
    #[derive(Clone, Copy, Debug)]
    enum Restart {
        /// One turn, under the threshold.
        Plain,
        /// One turn that compacts first.
        Compacting,
        /// A turn whose compaction fails, then one whose compaction works.
        CompactionRetried,
        /// A turn whose model preparation fails, then one that runs.
        PreparationRetried,
    }

    const PREPARATION_FAILURE: &str = "model preparation failed";

    /// Fails its first model preparation, then streams through {inner}.
    struct FlakyPreparation {
        inner: MockProvider,
        failed: AtomicBool,
    }

    impl Provider for FlakyPreparation {
        fn model_preparation(
            &self,
        ) -> Option<BoxFuture<'_, Result<&makima_providers::PreparedProvider, AgentError>>>
        {
            (!self.failed.swap(true, Ordering::SeqCst)).then(|| {
                Box::pin(async {
                    Err(AgentError::Config {
                        message: PREPARATION_FAILURE.into(),
                    })
                }) as BoxFuture<'_, _>
            })
        }

        fn stream_message<'a>(
            &'a self,
            model: &'a Model,
            messages: &'a [Message],
            system: &'a str,
            tools: &'a Value,
            events: &'a flume::Sender<ProviderEvent>,
            options: RequestOptions,
            session: Option<&'a SessionRef>,
            invocation: &'a Invocation,
            delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            self.inner.stream_message(
                model, messages, system, tools, events, options, session, invocation, delivery,
            )
        }
    }

    /// A session restored while a resumable call still waited for its result
    /// answers the call before anything else: no provider request and no
    /// compacted history ever has a user message between a call and its
    /// result, also when a compaction fails and the next turn retries it.
    #[test_case(Restart::Plain ; "plain_restart")]
    #[test_case(Restart::Compacting ; "pre_turn_compaction")]
    #[test_case(Restart::CompactionRetried ; "failed_compaction_then_retry")]
    #[test_case(Restart::PreparationRetried ; "failed_preparation_then_retry")]
    fn restored_pending_call_is_answered_before_new_input(restart: Restart) {
        smol::block_on(async {
            const PENDING_CALL: &str = "pending";
            let calling = Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(
                    PENDING_CALL,
                    RESUMABLE_TOOL,
                    serde_json::json!({}),
                )],
                ..Default::default()
            };
            let first = match restart {
                Restart::Plain | Restart::PreparationRetried => Message::user(NEXT_INPUT.into()),
                Restart::Compacting | Restart::CompactionRetried => {
                    Message::user("x".repeat(OVER_THRESHOLD_CHARS))
                }
            };
            let provider = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
            let requests = Arc::clone(&provider.captured_messages);
            let mut history = History::restored_exact(HistorySnapshot::new(vec![
                first,
                reply_text(NEXT_INPUT.into()),
                Message::user(NEXT_INPUT.into()),
                calling.clone(),
            ]));
            let (mut agent, _events) = match restart {
                Restart::PreparationRetried => make_agent(
                    FlakyPreparation {
                        inner: provider,
                        failed: AtomicBool::new(false),
                    },
                    &mut history,
                ),
                _ => make_agent(provider, &mut history),
            };
            agent
                .registry
                .register(
                    Arc::new(ResumableProbe),
                    crate::tools::ToolSource::Lua {
                        plugin: Arc::from(RESUMABLE_TOOL),
                    },
                )
                .unwrap();
            agent.model = Arc::new(compacting_model());
            let mut histories = Vec::new();
            if matches!(restart, Restart::PreparationRetried) {
                let failed = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
                assert!(matches!(failed, TurnOutcome::Failed { .. }));
            }
            if matches!(restart, Restart::CompactionRetried) {
                let raising = ScriptedStrategy::new(Script::Raise(NEXT_INPUT.into()));
                agent.registry.set_compaction_strategy(Arc::clone(&raising));
                let failed = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
                assert!(matches!(failed, TurnOutcome::Failed { .. }));
                histories.extend(raising.histories.lock().unwrap().iter().cloned());
            }
            let strategy = ScriptedStrategy::install(&agent.registry);

            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            drop(agent);
            histories.extend(strategy.histories.lock().unwrap().iter().cloned());
            assert_eq!(
                histories.is_empty(),
                matches!(restart, Restart::Plain | Restart::PreparationRetried)
            );
            let requests = requests.lock().unwrap();
            assert!(
                histories
                    .iter()
                    .map(|history| &history[..])
                    .chain(requests.iter().map(|request| &request[..]))
                    .all(results_follow_calls)
            );
            let answered = histories
                .iter()
                .map(|history| &history[..])
                .chain(requests.iter().map(|request| &request[..]))
                .any(|messages| {
                    messages.iter().flat_map(|message| &message.content).any(|block| {
                        matches!(block, ContentBlock::ToolResult { tool_use_id, content, is_error: false }
                            if tool_use_id == PENDING_CALL && content == RESUMED_OUTPUT)
                    })
                });
            assert!(answered);
        });
    }

    /// A final reply over the threshold ends its turn intact and records the
    /// measurement of the request it answered; the next turn compacts first,
    /// with only the post-compaction instructions after the replacement,
    /// then sends its input. One settlement, from the deferred compaction.
    /// The reply itself is not in the measurement and is estimated, so a
    /// long reply alone crosses the threshold. A reply without usage records
    /// no measurement, so the next turn estimates instead.
    #[test_case(measured_reply, Some(OVER_THRESHOLD) ; "final_text_over_threshold_defers_compaction_to_next_turn")]
    #[test_case(long_reply_to_small_request, Some(SMALL_MEASURED) ; "unmeasured_reply_alone_crosses_threshold")]
    #[test_case(unmeasured_reply, None ; "missing_usage_falls_back_to_estimate")]
    fn final_text_over_threshold_defers_compaction(
        reply: fn() -> StreamResponse,
        measured: Option<u32>,
    ) {
        smol::block_on(async {
            let provider = MockProvider::new(vec![reply(), text_response(StopReason::EndTurn)]);
            let requests = Arc::clone(&provider.captured_messages);
            let mut history = History::new(Vec::new());
            let (mut agent, events) = make_agent(provider, &mut history);
            let strategy = ScriptedStrategy::install(&agent.registry);
            agent.model = Arc::new(compacting_model());
            agent.config.post_compaction_instructions = Some(POST_COMPACTION.into());

            let first = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            let ids = &agent.history.snapshot().ids;
            let request_tip = HistoryTip::of(&ids[..ids.len() - 1]).filter(|_| measured.is_some());
            assert!(matches!(
                first,
                TurnOutcome::Completed { context_size, measured_tip, .. }
                    if context_size == measured.unwrap_or_default()
                        && measured_tip.map(|measured| measured.tip) == request_tip
            ));
            assert!(strategy.calls.lock().unwrap().is_empty());
            assert_eq!(agent.history.as_slice().last(), Some(&reply().message));

            let mut next = default_input();
            next.message = NEXT_INPUT.into();
            let second = run_admitted(&mut agent, TurnId::generate(), next).await;
            assert!(matches!(second, TurnOutcome::Completed { .. }));
            drop(agent);
            assert_eq!(strategy.calls.lock().unwrap().len(), 1);
            let requests = requests.lock().unwrap();
            assert_eq!(
                texts(&requests[1]),
                [SCRIPTED_CHECKPOINT, POST_COMPACTION, NEXT_INPUT]
            );
            assert_eq!(
                compaction_events(&drain_events(&events)),
                (1, vec![CompactionStatus::Completed])
            );
        });
    }

    #[derive(Debug, Clone, Copy)]
    enum Continuation {
        JoinedInstruction,
        CompletionRecovery,
    }

    /// When the turn goes on after its final reply, it compacts in-turn
    /// before the continuation is appended, with the generic continue
    /// message.
    #[test_case(Continuation::JoinedInstruction, STEERING_MESSAGE ; "joined_instruction_compacts_in_turn_instead_of_deferring")]
    #[test_case(Continuation::CompletionRecovery, RESTATE ; "completion_recovery_compacts_in_turn_instead_of_deferring")]
    fn continued_turn_compacts_in_turn(continuation: Continuation, appended: &str) {
        smol::block_on(async {
            let provider =
                MockProvider::new(vec![measured_reply(), text_response(StopReason::EndTurn)]);
            let requests = Arc::clone(&provider.captured_messages);
            let mut history = History::new(Vec::new());
            let (mut agent, _events) = make_agent(provider, &mut history);
            let strategy = ScriptedStrategy::install(&agent.registry);
            agent = match continuation {
                Continuation::JoinedInstruction => {
                    agent.with_turn_inbox(Some(Arc::new(FinishRaceInbox {
                        pending: Mutex::default(),
                        inject_on_finish: Mutex::new(true),
                        submitted: Mutex::new(false),
                    })))
                }
                Continuation::CompletionRecovery => {
                    let restated = AtomicBool::new(false);
                    agent.with_completion_check(Arc::new(move || {
                        Ok((!restated.swap(true, Ordering::SeqCst)).then(|| RESTATE.to_owned()))
                    }))
                }
            };
            agent.model = Arc::new(compacting_model());

            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            drop(agent);
            assert_eq!(strategy.calls.lock().unwrap().len(), 1);
            let requests = requests.lock().unwrap();
            let continued = texts(&requests[1]);
            assert_eq!(continued.len(), 3);
            assert_eq!(continued[0], SCRIPTED_CHECKPOINT);
            assert!(continued[1].starts_with(CONTINUE_AFTER_COMPACT_PREFIX));
            assert!(continued[2].contains(appended));
        });
    }

    /// Replies over the threshold and, when {joins}, takes a follow-up into
    /// the inbox while it streams, as a user typing during the reply.
    struct JoiningProvider {
        inbox: Arc<FinishRaceInbox>,
        joins: bool,
        requests: Arc<AtomicUsize>,
    }

    impl Provider for JoiningProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: RequestOptions,
            _: Option<&'a SessionRef>,
            _: &'a Invocation,
            _: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async move {
                self.requests.fetch_add(1, Ordering::SeqCst);
                if self.joins {
                    let mut input = default_input();
                    input.message = STEERING_MESSAGE.into();
                    self.inbox.pending.lock().unwrap().push(input);
                }
                Ok(measured_reply())
            })
        }
    }

    /// A failed in-turn compaction fails the turn, yet the instruction that
    /// joined it lands in the history rather than vanishing, whether it was
    /// drained before the compaction or still waited in the inbox.
    #[test_case(true ; "failed_in_turn_compaction_keeps_drained_instruction")]
    #[test_case(false ; "failed_in_turn_compaction_keeps_waiting_instruction")]
    fn failed_in_turn_compaction_keeps_joined_instruction(joins_during_reply: bool) {
        smol::block_on(async {
            let inbox = Arc::new(FinishRaceInbox {
                pending: Mutex::default(),
                inject_on_finish: Mutex::new(!joins_during_reply),
                submitted: Mutex::new(false),
            });
            let requests = Arc::new(AtomicUsize::new(0));
            let provider = JoiningProvider {
                inbox: Arc::clone(&inbox),
                joins: joins_during_reply,
                requests: Arc::clone(&requests),
            };
            let mut history = History::new(Vec::new());
            let (agent, _events) = make_agent(provider, &mut history);
            let strategy = ScriptedStrategy::new(Script::Raise(COMPACTION_RAISED.into()));
            agent
                .registry
                .set_compaction_strategy(Arc::clone(&strategy));
            let mut agent = agent.with_turn_inbox(Some(inbox));
            agent.model = Arc::new(compacting_model());

            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            drop(agent);
            assert!(matches!(
                &outcome,
                TurnOutcome::Failed { failure, .. }
                    if failure.kind == crate::TurnFailureKind::Compaction
            ));
            assert_eq!(strategy.calls.lock().unwrap().len(), 1);
            assert_eq!(requests.load(Ordering::SeqCst), 1);
            assert!(history.as_slice().last().is_some_and(|message| {
                message
                    .first_text_content()
                    .is_some_and(|text| text.contains(STEERING_MESSAGE))
            }));
        });
    }

    #[derive(Debug, Clone, Copy)]
    enum Measured {
        Absent,
        Matching,
        /// Measured under a system prompt the next request no longer has.
        RequestChanged,
        Replaced,
        Edited,
        MiddleEdited,
    }

    /// The check before a turn trusts a measurement of the request behind
    /// the final reply only while the history still starts with that
    /// request and the next one would go out with the same model, system
    /// prompt, tools and options; the reply and anything after it are
    /// estimated. Otherwise it estimates messages, system prompt and tool
    /// schemas, in both directions when the request changed.
    #[test_case(Measured::Absent, OVER_THRESHOLD, OVER_THRESHOLD_CHARS, 0, true ; "pre_turn_check_uses_estimate_without_recorded_size")]
    #[test_case(Measured::Absent, OVER_THRESHOLD, HALF_THRESHOLD_CHARS, HALF_THRESHOLD_CHARS, true ; "pre_turn_fallback_estimate_includes_system_and_tools")]
    #[test_case(Measured::Absent, OVER_THRESHOLD, HALF_THRESHOLD_CHARS, 0, false ; "legacy_outcome_without_tip_uses_estimate")]
    #[test_case(Measured::Matching, OVER_THRESHOLD, SMALL_CHARS, 0, true ; "matching_measurement_overrides_estimate")]
    #[test_case(Measured::Matching, SMALL_MEASURED, OVER_THRESHOLD_CHARS, 0, true ; "matching_measurement_estimates_the_reply")]
    #[test_case(Measured::RequestChanged, OVER_THRESHOLD, SMALL_CHARS, SMALL_CHARS, false ; "changed_request_drops_large_measurement")]
    #[test_case(Measured::RequestChanged, SMALL_MEASURED, SMALL_CHARS, OVER_THRESHOLD_CHARS, true ; "changed_request_drops_small_measurement")]
    #[test_case(Measured::Replaced, OVER_THRESHOLD, SMALL_CHARS, 0, false ; "replacement_invalidates_stored_measurement")]
    #[test_case(Measured::Edited, OVER_THRESHOLD, SMALL_CHARS, 0, false ; "history_edit_invalidates_stored_measurement")]
    #[test_case(Measured::MiddleEdited, OVER_THRESHOLD, SMALL_CHARS, 0, false ; "middle_edit_invalidates_stored_measurement")]
    fn pre_turn_check(
        measured: Measured,
        measured_size: u32,
        message_chars: usize,
        system_chars: usize,
        compacts: bool,
    ) {
        smol::block_on(async {
            const REQUEST_LEN: usize = 3;
            let messages = vec![
                Message::user("question".into()),
                reply_text("draft".into()),
                Message::user("follow up".into()),
                reply_text("x".repeat(message_chars)),
            ];
            let mut history = History::new(messages.clone());
            let request_tip = HistoryTip::of(&history.snapshot().ids[..REQUEST_LEN]).unwrap();
            match measured {
                Measured::Replaced => {
                    history.replace_compacted(messages.clone()).unwrap();
                }
                Measured::Edited => history.replace(messages[1..].to_vec()),
                Measured::MiddleEdited => {
                    let mut edited = messages.clone();
                    edited[1] = reply_text("edited draft".into());
                    history.replace(edited);
                    assert_eq!(
                        history.snapshot().ids[REQUEST_LEN - 1],
                        request_tip.message_id
                    );
                }
                Measured::Absent | Measured::Matching | Measured::RequestChanged => {}
            }
            let provider = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
            let requests = Arc::clone(&provider.captured_messages);
            let (mut agent, _events) = make_agent(provider, &mut history);
            let strategy = ScriptedStrategy::install(&agent.registry);
            agent.model = Arc::new(compacting_model());
            let system = "s".repeat(system_chars);
            if !matches!(measured, Measured::RequestChanged) {
                agent.system = system.clone();
            }
            admit(&mut agent);
            agent.bind_admission();
            let request = agent.assemble_request_inputs().unwrap().fingerprint();
            agent.system = system;
            agent.measurement =
                (!matches!(measured, Measured::Absent)).then_some(ContextMeasurement {
                    tip: request_tip,
                    request,
                    context_size: measured_size,
                });

            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            drop(agent);
            assert_eq!(strategy.calls.lock().unwrap().len(), usize::from(compacts));
            let first = requests.lock().unwrap()[0]
                .first()
                .and_then(|message| message.first_text_content().map(str::to_owned));
            assert_eq!(first.as_deref() == Some(SCRIPTED_CHECKPOINT), compacts);
        });
    }

    /// A failed compaction before the turn fails it with a compaction error
    /// before any request is sent, and the input the turn accepted goes to
    /// its history. The next turn retries the compaction, which compacts
    /// what the model saw and keeps both failed inputs out of it: they
    /// follow the checkpoint and its instructions, once each and in order,
    /// so the model answers them before the new input.
    #[test]
    fn pre_turn_compaction_failure_keeps_input_and_retries() {
        const FAILED_INPUTS: [&str; 2] = ["first failed input", "second failed input"];
        smol::block_on(async {
            let mut history = History::new(vec![
                Message::user("question".into()),
                reply_text("x".repeat(OVER_THRESHOLD_CHARS)),
            ]);
            let before = history.snapshot().clone();
            let provider = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
            let requests = Arc::clone(&provider.captured_messages);
            let (mut agent, events) = make_agent(provider, &mut history);
            let failing = ScriptedStrategy::new(Script::Raise(COMPACTION_RAISED.into()));
            agent.registry.set_compaction_strategy(Arc::clone(&failing));
            agent.model = Arc::new(compacting_model());
            agent.config.post_compaction_instructions = Some(POST_COMPACTION.into());
            for (turn, text) in FAILED_INPUTS.into_iter().enumerate() {
                let mut input = default_input();
                input.message = text.into();
                let outcome = run_admitted(&mut agent, TurnId::generate(), input).await;
                assert!(matches!(
                    &outcome,
                    TurnOutcome::Failed { failure, .. }
                        if failure.kind == crate::TurnFailureKind::Compaction
                            && failure.diagnostic.contains(COMPACTION_RAISED)
                ));
                assert_eq!(agent.history.len(), before.messages.len() + turn + 1);
                assert_eq!(agent.history.snapshot().epoch, before.epoch);
            }
            let compacting = ScriptedStrategy::install(&agent.registry);
            let mut next = default_input();
            next.message = NEXT_INPUT.into();
            let outcome = run_admitted(&mut agent, TurnId::generate(), next).await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            drop(agent);
            assert_eq!(failing.calls.lock().unwrap().len(), 2);
            for compacted in failing.histories.lock().unwrap().iter() {
                assert_eq!(compacted[..], before.messages[..]);
            }
            assert_eq!(
                compacting.histories.lock().unwrap()[0][..],
                before.messages[..]
            );
            assert_eq!(
                texts(&requests.lock().unwrap()[0]),
                [
                    SCRIPTED_CHECKPOINT,
                    POST_COMPACTION,
                    FAILED_INPUTS[0],
                    FAILED_INPUTS[1],
                    NEXT_INPUT
                ]
            );
            assert_eq!(
                compaction_events(&drain_events(&events)).1,
                [
                    CompactionStatus::Failed,
                    CompactionStatus::Failed,
                    CompactionStatus::Completed
                ]
            );
        });
    }

    /// A provider that resolves to {prepared} before the run sends anything.
    struct PreparingProvider {
        prepared: PreparedProvider,
    }

    impl Provider for PreparingProvider {
        fn model_preparation(
            &self,
        ) -> Option<BoxFuture<'_, Result<&PreparedProvider, AgentError>>> {
            Some(Box::pin(async { Ok(&self.prepared) }))
        }

        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: RequestOptions,
            _: Option<&'a SessionRef>,
            _: &'a Invocation,
            _: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            unreachable!("the run streams through the prepared provider")
        }
    }

    /// The check before a turn measures against the window of the model the
    /// provider prepared, not the one the agent was configured with.
    #[test]
    fn pre_turn_check_uses_prepared_model_window() {
        smol::block_on(async {
            let mut history = History::new(vec![
                Message::user("question".into()),
                reply_text("x".repeat(OVER_THRESHOLD_CHARS)),
            ]);
            let prepared = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
            let requests = Arc::clone(&prepared.captured_messages);
            let provider = PreparingProvider {
                prepared: PreparedProvider {
                    model: compacting_model(),
                    provider: Arc::new(prepared),
                },
            };
            let (mut agent, events) = make_agent(provider, &mut history);
            let strategy = ScriptedStrategy::install(&agent.registry);
            agent.context_size = estimate_message_tokens(agent.history.as_slice());
            assert!(
                !agent.over_threshold(),
                "under the configured model's window"
            );

            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            drop(agent);
            assert_eq!(strategy.calls.lock().unwrap().len(), 1);
            assert_eq!(
                requests.lock().unwrap()[0][0].first_text_content(),
                Some(SCRIPTED_CHECKPOINT)
            );
            let events = drain_events(&events);
            let switched = events
                .iter()
                .position(|envelope| matches!(envelope.event, AgentEvent::ModelSwitched { .. }));
            let compacting = events.iter().position(|envelope| {
                matches!(envelope.event, AgentEvent::CompactionStarted { .. })
            });
            assert!(switched.is_some() && switched < compacting);
        });
    }

    #[test]
    fn cancel_token_aborts_during_api_call() {
        smol::block_on(async {
            let (trigger, cancel) = CancelToken::new();
            trigger.cancel();

            let mut history = History::new(Vec::new());
            let (agent, event_rx) = make_agent(StubStreamProvider::default(), &mut history);
            let mut agent = agent.with_cancel(cancel);

            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Cancelled { .. }));
            drop(agent);
            assert_ends_with_cancel_marker(&history);
            let events = drain_events(&event_rx);
            assert_eq!(terminal_outcomes(&events), [&outcome]);
            assert!(matches!(
                &outcome,
                TurnOutcome::Cancelled {
                    turn_id: actual_turn_id,
                    reason: TurnCancellationReason::User,
                    ..
                } if *actual_turn_id == outcome.turn_id()
            ));
        });
    }

    #[test_case(true ; "delivered_is_ended_and_linked")]
    #[test_case(false ; "undelivered_is_neither_ended_nor_linked")]
    fn cancelled_turn_ends_its_conversation_and_the_next_turn_starts_another(delivered: bool) {
        smol::block_on(async {
            let conversations = Arc::new(Mutex::new(Vec::new()));
            let (ended_tx, ended_rx) = flume::unbounded();
            let mut history = History::new(Vec::new());
            let original = Arc::clone(history.conversation_id());
            let (trigger, cancel) = CancelToken::new();
            let probe = ConversationProbe {
                cancel_first: Mutex::new(Some(trigger)),
                deliver_before_cancel: delivered,
                conversations: Arc::clone(&conversations),
                ended: ended_tx,
            };
            let (agent, _events) = make_agent(probe, &mut history);
            let mut agent = agent.with_cancel(cancel);
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Cancelled { .. }));
            drop(agent);
            // With the agent gone only a detached end call still holds the
            // provider, and with it the sender.
            assert_eq!(
                ended_rx.recv_async().await.ok(),
                delivered.then(|| (Arc::clone(&original), ConversationEnd::Cancelled))
            );

            let probe = ConversationProbe {
                cancel_first: Mutex::new(None),
                deliver_before_cancel: false,
                conversations: Arc::clone(&conversations),
                ended: flume::unbounded().0,
            };
            let (mut agent, _events) = make_agent(probe, &mut history);
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            drop(agent);
            let conversations = conversations.lock().unwrap();
            let [(cancelled, sent), (next, _)] = &conversations[..] else {
                panic!("expected two requests, got {}", conversations.len());
            };
            assert_eq!(cancelled.conversation_id, original);
            assert_eq!(cancelled.previous, None);
            assert_eq!(&next.conversation_id, history.conversation_id());
            assert_eq!(
                next.previous,
                delivered.then_some(ConversationLink {
                    id: original,
                    relation: ConversationRelation::Continues,
                    shared: *sent,
                    cancelled: true,
                })
            );
        });
    }

    #[test_case(false, false, None ; "undelivered_first_request_stays_unsent")]
    #[test_case(false, true, Some(1) ; "delivered_failure_records_the_request")]
    #[test_case(true, false, Some(1) ; "undelivered_later_request_keeps_the_last_sent")]
    #[test_case(true, true, Some(2) ; "delivered_later_request_records_its_length")]
    fn failed_turn_records_only_a_delivered_request(
        prior: bool,
        delivered: bool,
        sent: Option<usize>,
    ) {
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            if prior {
                history.push(Message::user("earlier".into()));
                history.mark_sent();
            }
            let provider = DeliveringProvider {
                marks: delivered,
                marked: None,
                release: None,
            };
            let (mut agent, _events) = make_agent(provider, &mut history);
            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Failed { .. }));
            drop(agent);
            assert_eq!(history.conversation().sent, sent);
        });
    }

    #[test]
    fn delivery_is_published_before_the_stream_ends() {
        smol::block_on(async {
            let mirror: SharedMessages =
                Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
            let mut history = History::new(Vec::new()).with_mirror(Arc::clone(&mirror));
            let (marked_tx, marked_rx) = flume::bounded(1);
            let (release_tx, release_rx) = flume::bounded(1);
            let provider = DeliveringProvider {
                marks: true,
                marked: Some(marked_tx),
                release: Some(release_rx),
            };
            let (mut agent, _events) = make_agent(provider, &mut history);
            let published = async {
                marked_rx.recv_async().await.unwrap();
                let sent = mirror.load().conversation.as_ref().and_then(|c| c.sent);
                release_tx.send(()).unwrap();
                sent
            };
            let (outcome, sent) = futures_lite::future::zip(
                run_admitted(&mut agent, TurnId::generate(), default_input()),
                published,
            )
            .await;
            assert!(matches!(outcome, TurnOutcome::Failed { .. }));
            assert_eq!(sent, Some(1));
        });
    }

    #[test]
    fn restart_closes_pending_calls_before_the_provider_request() {
        smol::block_on(async {
            const CALL_ID: &str = "interrupted-call";
            let provider = MockProvider::new(vec![text_response(StopReason::EndTurn)]);
            let captured = Arc::clone(&provider.captured_messages);
            let assistant = Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(
                    CALL_ID,
                    "bash",
                    serde_json::json!({}),
                )],
                ..Default::default()
            };
            let mut history = History::new(vec![
                Message::user("continue task".into()),
                assistant.clone(),
            ]);
            let (mut agent, _events) = make_agent(provider, &mut history);
            let outcome = run_admitted(
                &mut agent,
                TurnId::generate(),
                AgentInput {
                    message: String::new(),
                    ..default_input()
                },
            )
            .await;
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            let captured = captured.lock().unwrap();
            assert_eq!(captured.len(), 1);
            assert_eq!(captured[0].len(), 3);
            assert_eq!(captured[0][1], assistant);
            assert!(matches!(&captured[0][2].content[0],
                ContentBlock::ToolResult { tool_use_id, content, is_error: true }
                if tool_use_id == CALL_ID && content == super::super::history::RESTART_TOOL_INTERRUPTION));
        });
    }

    #[test]
    fn dropping_a_partial_stream_does_not_publish_the_response() {
        const PARTIAL: &str = "uncommitted answer";
        smol::block_on(async {
            let provider = StubStreamProvider {
                delta: Some(PARTIAL),
                ..Default::default()
            };
            let mirror: SharedMessages =
                Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
            let mut history = History::new(Vec::new()).with_mirror(Arc::clone(&mirror));
            let (mut agent, events) = make_agent(provider, &mut history);
            {
                let mut run = pin!(run_admitted(
                    &mut agent,
                    TurnId::generate(),
                    default_input()
                ));
                futures_lite::future::or(
                    async {
                        let _ = (&mut run).await;
                        panic!("stream must remain pending");
                    },
                    async {
                        loop {
                            if matches!(
                                events.recv_async().await.unwrap().event,
                                AgentEvent::TextDelta { .. }
                            ) {
                                break;
                            }
                        }
                    },
                )
                .await;
            }
            drop(agent);
            assert_eq!(history.len(), 1);
            assert_eq!(history.as_slice()[0].role, Role::User);
            assert_eq!(mirror.load().messages.as_slice(), history.as_slice());
        });
    }

    #[test]
    fn cancel_mid_stream_keeps_partial_text_in_history() {
        const PARTIAL: &str = "partial answer";
        smol::block_on(async {
            let (trigger, cancel) = CancelToken::new();
            let provider = StubStreamProvider {
                delta: Some(PARTIAL),
                cancel_after_delta: Mutex::new(Some(trigger)),
                ..Default::default()
            };
            let mut history = History::new(Vec::new());
            let (agent, _event_rx) = make_agent(provider, &mut history);
            let mut agent = agent.with_cancel(cancel);

            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Cancelled { .. }));
            drop(agent);
            assert_ends_with_cancel_marker(&history);
            let messages = history.as_slice();
            let partial = &messages[messages.len() - 2];
            assert!(matches!(partial.role, Role::Assistant));
            let expected = format!("{PARTIAL}\n\n{CANCELLED_TEXT_NOTE}");
            assert!(
                matches!(&partial.content[0], ContentBlock::Text { text } if *text == expected),
                "kept text must carry the truncation note so the model never resumes it"
            );
        });
    }

    /// The `Retry` event already made the view drop the failed attempt's
    /// text, so history must not resurrect it (see `StreamError`).
    #[test]
    fn cancel_during_retry_backoff_discards_failed_attempt_text() {
        const PARTIAL: &str = "doomed attempt";
        smol::block_on(async {
            let (trigger, cancel) = CancelToken::new();
            let provider = StubStreamProvider {
                delta: Some(PARTIAL),
                fail: Some((529, Some(RetryKind::Transient))),
                ..Default::default()
            };
            let mut history = History::new(Vec::new());
            let (agent, event_rx) = make_agent(provider, &mut history);
            let mut agent = agent.with_cancel(cancel);

            let mut trigger = Some(trigger);
            let pump = smol::spawn(async move {
                while let Ok(envelope) = event_rx.recv_async().await {
                    if matches!(envelope.event, AgentEvent::Retry { .. })
                        && let Some(t) = trigger.take()
                    {
                        t.cancel();
                    }
                }
            });

            let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            assert!(matches!(outcome, TurnOutcome::Cancelled { .. }));
            drop(agent);
            pump.await;

            assert_ends_with_cancel_marker(&history);
            assert!(
                history
                    .as_slice()
                    .iter()
                    .all(|m| !m.content.iter().any(
                        |b| matches!(b, ContentBlock::Text { text } if text.contains(PARTIAL))
                    )),
                "failed attempt's text must not reach history"
            );
        });
    }

    #[test_case(
        vec![tool_call_response("nonexistent_tool_xyz", "t1"), text_response(StopReason::EndTurn)],
        "t1"
        ; "parse_error"
    )]
    #[test_case(
        vec![tool_call_response("glob", "t1"), tool_call_response("glob", "t2"), tool_call_response("glob", "t3"), text_response(StopReason::EndTurn)],
        "t3"
        ; "doom_loop"
    )]
    fn error_emits_tool_done_event(responses: Vec<StreamResponse>, expected_error_id: &str) {
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let (mut agent, event_rx) = make_agent(MockProvider::new(responses), &mut history);
            let _ = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            drop(agent);
            let events = drain_events(&event_rx);

            assert!(has_event(&events, |e| matches!(
                e,
                AgentEvent::ToolDone(done) if done.is_error && done.id == expected_error_id
            )));
        });
    }

    #[test_case(
        vec![
            tool_call_response("glob", "t1"),
            empty_response(),
            text_response(StopReason::EndTurn),
        ],
        3, 1
        ; "nudge_on_empty_after_tools"
    )]
    #[test_case(
        [tool_call_response("glob", "t1"), thinking_response()]
            .into_iter()
            .chain((0..MAX_NUDGES).map(|_| empty_response()))
            .collect(),
        MAX_NUDGES + 2, MAX_NUDGES as usize
        ; "gives_up_after_max_nudges"
    )]
    #[test_case(
        vec![
            tool_call_response("glob", "t1"),
            text_response(StopReason::EndTurn),
        ],
        2, 0
        ; "no_nudge_when_text_after_tools"
    )]
    #[test_case(
        vec![
            empty_response(),
            text_response(StopReason::EndTurn),
        ],
        1, 0
        ; "no_nudge_without_recent_tools"
    )]
    fn nudge_behavior(responses: Vec<StreamResponse>, expected_turns: u32, expected_nudges: usize) {
        smol::block_on(async {
            let mut history = History::new(Vec::new());
            let (mut agent, event_rx) = make_agent(MockProvider::new(responses), &mut history);
            let _ = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            drop(agent);
            let events = drain_events(&event_rx);

            let nudges = events
                .iter()
                .filter(|e| matches!(e.event, AgentEvent::Nudge))
                .count();
            assert_eq!(nudges, expected_nudges);

            let done = events
                .iter()
                .find_map(|e| match &e.event {
                    AgentEvent::TurnOutcome(outcome) => Some(outcome.num_turns()),
                    _ => None,
                })
                .expect("expected terminal outcome");
            assert_eq!(done, expected_turns);

            assert!(
                history
                    .as_slice()
                    .iter()
                    .all(|m| m.content.iter().any(|b| !b.is_thinking())),
                "history holds a message no provider will accept: {:?}",
                history.as_slice()
            );
        });
    }

    /// Pins the regression where a stale nudge counter made a follow-up
    /// "continue" end instantly: the budget lives in the history tail, and
    /// the new user message breaks the streak.
    #[test]
    fn nudge_budget_resets_on_new_run() {
        smol::block_on(async {
            let responses = [tool_call_response("glob", "t1")]
                .into_iter()
                .chain((0..=MAX_NUDGES).map(|_| empty_response()))
                .chain([empty_response(), text_response(StopReason::EndTurn)])
                .collect();
            let mut history = History::new(Vec::new());
            let (mut agent, event_rx) = make_agent(MockProvider::new(responses), &mut history);
            let _ = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            let _ = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            drop(agent);
            let events = drain_events(&event_rx);

            let nudges = events
                .iter()
                .filter(|e| matches!(e.event, AgentEvent::Nudge))
                .count();
            assert_eq!(nudges, MAX_NUDGES as usize + 1);
        });
    }

    /// Wiring this to `None` to make the struct literal compile would
    /// silently reintroduce the bug the field exists to fix.
    #[test]
    fn tool_context_preserves_admitted_tool_definitions_and_filter() {
        let mut history = History::new(Vec::new());
        let (mut agent, _event_rx) = make_agent(MockProvider::new(Vec::new()), &mut history);
        let definitions =
            serde_json::json!([{ "name": "read", "description": "pinned description" }]);
        agent.tools =
            crate::tools::RequestTools::assembled(definitions.clone(), &agent.config, &agent.model);
        admit(&mut agent);
        let context = agent.tool_context().unwrap();
        assert_eq!(context.execution_agent_id, Some(agent.agent_id));
        let snapshot = context.request_tools.unwrap();
        assert_eq!(snapshot.definitions(), &definitions);
        assert!(Arc::ptr_eq(snapshot.filter(), &context.tool_filter));
        assert!(Arc::ptr_eq(snapshot.filter(), agent.tools.filter()));
    }

    #[test]
    fn tool_context_needs_an_admitted_cwd() {
        let mut history = History::new(Vec::new());
        let (mut agent, _event_rx) = make_agent(MockProvider::new(Vec::new()), &mut history);
        let error = agent.tool_context().err().expect("no admission, no cwd");
        assert_eq!(error.to_string(), NO_ADMITTED_CWD_ERR);

        admit(&mut agent);
        let session: SessionRef = "CNK1hV6GWoysH3KQMm5wu".parse().expect("valid session id");
        agent.session_id = Some(session.clone());
        let context = agent.tool_context().unwrap();
        assert_eq!(context.session_id, Some(session));
        assert_eq!(context.cwd, PathBuf::from(TEST_CWD));
    }

    #[test]
    fn filter_tools_keeps_only_allowed_names() {
        let all = serde_json::json!([
            {"name": "read", "description": "r"},
            {"name": "write", "description": "w"},
            {"name": "grep", "description": "g"},
        ]);
        let filtered = filter_tools(&all, &["read".to_owned(), "grep".to_owned()]);
        let names: Vec<&str> = filtered
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|d| d["name"].as_str())
            .collect();
        assert_eq!(names, ["read", "grep"]);
    }

    #[test]
    fn filter_tools_non_array_passes_through() {
        let all = serde_json::json!({"name": "read"});
        assert_eq!(filter_tools(&all, &["write".to_owned()]), all);
    }

    #[test]
    fn mode_tools_swaps_requested_toolset() {
        let modes = crate::ModeRegistry::builtin();
        modes
            .define(crate::ModeDefSpec {
                name: "audit".into(),
                tools: Some(vec!["read".into(), "grep".into()]),
                ..Default::default()
            })
            .unwrap();
        let all = serde_json::json!([
            {"name": "read"},
            {"name": "write"},
            {"name": "grep"},
            {"name": "task"},
        ]);
        let def = modes.current(&AgentMode::Custom(crate::ModeId::Custom("audit".into())));
        let tools = def
            .tools
            .as_ref()
            .map(|names| filter_tools(&all, names))
            .unwrap_or_else(|| all.clone());
        let names: Vec<&str> = tools
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|d| d["name"].as_str())
            .collect();
        assert_eq!(names, ["read", "grep"]);
    }

    #[test]
    fn missing_custom_mode_fails_closed() {
        let mut history = History::new(Vec::new());
        let (mut agent, _rx) = make_agent(MockProvider::new(vec![]), &mut history);
        agent.mode = AgentMode::Custom(crate::ModeId::Custom("removed".into()));
        assert!(matches!(
            agent.request_tools(),
            Err(AgentError::Config { .. })
        ));
        let outcome = smol::block_on(run_admitted(
            &mut agent,
            TurnId::generate(),
            default_input(),
        ));
        assert!(matches!(outcome, TurnOutcome::Failed { num_turns: 0, .. }));
        assert!(agent.mode_def.is_none());
        assert_eq!(agent.history.conversation().sent, None);
        assert_eq!(agent.history.continue_cancelled_conversation(), None);
        assert_eq!(agent.history.conversation().previous, None);
    }

    #[test]
    fn mode_policy_stays_pinned_across_continuation_and_context_clones() {
        let mut history = History::new(Vec::new());
        let modes = Arc::new(crate::ModeRegistry::builtin());
        modes
            .define(crate::ModeDefSpec {
                name: "audit".into(),
                tools: Some(vec!["read".into()]),
                ..Default::default()
            })
            .unwrap();
        let advertised = Arc::new(Mutex::new(Vec::new()));
        let provider = MutatingModeProvider {
            modes: Arc::clone(&modes),
            advertised: Arc::clone(&advertised),
        };
        let (mut agent, _rx) = make_agent(provider, &mut history);
        agent.modes = Arc::clone(&modes);
        for name in ["read", "write"] {
            agent
                .registry
                .register(
                    crate::tools::test_support::mock_tool(name, ToolAudience::MAIN),
                    crate::tools::registry::ToolSource::Lua {
                        plugin: name.into(),
                    },
                )
                .unwrap();
        }
        agent.tools = RequestTools::assembled(
            serde_json::json!([{"name": "read"}, {"name": "write"}]),
            &AgentConfig::default(),
            &default_model(),
        );
        agent.mode = AgentMode::Custom(crate::ModeId::Custom("audit".into()));
        let outcome = smol::block_on(run_admitted(
            &mut agent,
            TurnId::generate(),
            default_input(),
        ));
        assert!(matches!(
            outcome,
            TurnOutcome::Completed { num_turns: 2, .. }
        ));
        let context = agent.tool_context().unwrap();
        assert_eq!(context.clone().restrict_write_to(), None);
        assert_eq!(
            context.mode_def.as_ref().unwrap().tools.as_ref().unwrap(),
            &["read"]
        );
        assert_eq!(
            modes.current(&context.mode).tools.as_ref().unwrap(),
            &["write"]
        );
        assert!(modes.current(&context.mode).restrict_write_to.is_some());
        assert_eq!(
            *advertised.lock().unwrap(),
            vec![serde_json::json!([{"name": "read"}]); 2]
        );
    }

    #[test]
    fn mode_allowlist_filters_mcp_tools() {
        let mut history = History::new(Vec::new());
        let (mut agent, _rx) = make_agent(MockProvider::new(vec![]), &mut history);
        agent
            .modes
            .define(crate::ModeDefSpec {
                name: "audit".into(),
                tools: Some(vec!["srv__probe".into()]),
                ..Default::default()
            })
            .unwrap();
        agent.mode = AgentMode::Custom(crate::ModeId::Custom("audit".into()));
        agent.mode_def = Some(Arc::new(agent.modes.current(&agent.mode)));
        agent.mcp = Some(crate::mcp::test_support::stub_session(&[(
            "srv.probe",
            "probe",
        )]));
        assert_eq!(agent.mcp.as_ref().unwrap().wire_names(), ["srv__probe"]);
        agent.turn_bindings = Arc::new(TurnToolBindings::capture(
            &agent.registry,
            &agent.local_tools,
            agent.mcp.as_ref(),
        ));
        admit(&mut agent);
        assert!(tool_dispatch::authorize_advertised(
            &agent.tool_context().unwrap(),
            "srv__probe"
        ));
        agent
            .mcp
            .as_ref()
            .unwrap()
            .search_tools("probe", crate::tools::CallOrigin::Model)
            .unwrap();
        let tools = agent.request_tools().unwrap();
        let names: Vec<&str> = tools
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|definition| definition.get("name").and_then(Value::as_str))
            .collect();
        assert_eq!(names, ["srv__probe"]);
    }

    #[test]
    fn plan_mode_advertises_mcp_search_and_loaded_tools() {
        let mut history = History::new(Vec::new());
        let (mut agent, _rx) = make_agent(MockProvider::new(vec![]), &mut history);
        agent.mode = AgentMode::Plan(PathBuf::from("/tmp/plan"));
        agent.mode_def = Some(Arc::new(agent.modes.current(&agent.mode)));
        agent.mcp = Some(crate::mcp::test_support::stub_session(&[(
            "srv.probe",
            "probe",
        )]));
        agent.turn_bindings = Arc::new(TurnToolBindings::capture(
            &agent.registry,
            &agent.local_tools,
            agent.mcp.as_ref(),
        ));
        admit(&mut agent);
        let tools = agent.request_tools().unwrap();
        let names = tool_names(&tools);
        assert!(names.contains(&crate::mcp::TOOL_SEARCH_TOOL_NAME));
        assert!(!names.contains(&"srv__probe"));
        agent
            .mcp
            .as_ref()
            .unwrap()
            .search_tools("probe", crate::tools::CallOrigin::Model)
            .unwrap();
        let tools = agent.request_tools().unwrap();
        let names = tool_names(&tools);
        assert!(names.contains(&"srv__probe"));
    }

    #[test]
    fn build_mode_inherits_full_toolset() {
        let modes = crate::ModeRegistry::builtin();
        let def = modes.current(&AgentMode::Build);
        assert!(def.tools.is_none(), "build inherits the default toolset");
        assert_eq!(modes.current(&AgentMode::Build).id, crate::ModeId::Build);
    }
}
