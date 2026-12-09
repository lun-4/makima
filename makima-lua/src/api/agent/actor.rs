use super::structured_output::StructuredOutput;
use super::{COMPACT_CONFIG_MISSING_ERR, COMPACT_PARAMS_MISSING_ERR, MANAGED_POLICY_MISSING_ERR};
use super::{SessionOptions, SessionTools};
use crate::orchestration::OrchestrationServices;
use crate::runtime::{Request, RequestTx};
use makima_agent::actor::{
    ActorBackend, ActorHistory, AdmissionPreparation, BackendResult, PreparedReadiness,
    TurnContext, WorkKind,
};
use makima_agent::agent::compaction::{
    self, CompactionCall, CompactionInvocation, CompactionMode, CompactionOutcome, CompactionReport,
};
use makima_agent::agent::request_inputs::{RequestAssembler, RequestAssembly, RequestInputs};
use makima_agent::agent::{
    LoadedInstructions, PromptSlotSource, TurnAdmissionSnapshot, TurnSetup,
    build_mode_system_prompt, estimate_message_tokens,
};
use makima_agent::template::env_vars_for;
use makima_agent::tools::offload::OffloadStore;
use makima_agent::tools::{LocalTools, RequestTools, ToolContext};
use makima_agent::{
    Agent, AgentActorHandle, AgentEvent, AgentId, AgentInput, AgentMode, AgentParams,
    AgentRunParams, Envelope, EventSender, History, HistorySnapshot, McpSession, ModeDef,
    SubagentCancel, SubagentInfo, TurnCancellationReason, TurnFailure, TurnFailureKind, TurnId,
    TurnOutcome,
};
use makima_providers::{RequestOptions, TokenUsage};
use mlua::Lua;
use serde_json::Value as JsonValue;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;
use tracing::{info, warn};

/// Shared backend state, owned by the adapter and cloned into the actor's
/// backend. Runs are transient: the [`actor::Runner`](makima_agent::actor) owns
/// the [`History`], while every per-session capability that must outlive a
/// run (MCP, answer routing, UI identity, cancel wiring) lives here.
///
/// Writes happen inside [the `ActorBackend::run_turn` future]
/// (`LuaActorBackend`), which can only borrow `&mut self`, so every field is
/// a `Mutex`/`Sender`/`OnceLock` the borrowed shell can touch. `prompt` and
/// `status` never read through this struct; they speak to the actor handle.
pub(super) struct LuaActorState {
    pub(super) template: OnceLock<ToolContext>,
    pub(super) params: OnceLock<AgentParams>,
    pub(super) prompt_slots: PromptSlotSource,
    pub(super) custom_system: String,
    /// `custom_system` is the whole system prompt, sent verbatim.
    pub(super) replace_system: bool,
    pub(super) tools: RequestTools,
    pub(super) opts: RequestOptions,
    pub(super) mcp: Option<McpSession>,
    pub(super) chip_event_tx: EventSender,
    pub(super) ui_id: String,
    pub(super) parent_event_tx: EventSender,
    pub(super) cancel: SubagentCancel,
    pub(super) parent_agent_id: Option<AgentId>,
    pub(super) auto_deliver: bool,
    pub(super) silent: bool,
    pub(super) subagent_info: Arc<OnceLock<SubagentInfo>>,
    pub(super) local_tools: LocalTools,
    pub(super) structured: Option<Arc<StructuredOutput>>,
    pub(super) name: String,
    pub(super) commit: Arc<Mutex<Option<JsonValue>>>,
    pub(super) start: Instant,
    /// Prevents close/drop from duplicating the latest terminal relay.
    pub(super) history_relayed: std::sync::atomic::AtomicBool,
    pub(super) close_notified: std::sync::atomic::AtomicBool,
    pub(super) relay_snapshot: Mutex<HistorySnapshot>,
    pub(super) detached: AtomicBool,
    /// A fork's request inputs, sent verbatim instead of assembled.
    pub(super) frozen: Option<Arc<RequestInputs>>,
}

/// What a fresh spawn, a fork and a reactivation all build a session's
/// actor state from.
pub(super) struct SessionBlueprint {
    pub(super) options: SessionOptions,
    pub(super) tools: SessionTools,
    pub(super) opts: RequestOptions,
    pub(super) mcp: Option<McpSession>,
    pub(super) commit: Arc<Mutex<Option<JsonValue>>>,
    pub(super) frozen: Option<Arc<RequestInputs>>,
    pub(super) ui_id: String,
    pub(super) parent_event_tx: EventSender,
    pub(super) parent_agent_id: Option<AgentId>,
}

/// What a reactivated session already has when its state is built.
pub(super) struct RestoredSession {
    pub(super) template: ToolContext,
    pub(super) params: AgentParams,
    pub(super) history: HistorySnapshot,
}

/// The actor a session's `cancel` reaches, bound once the actor exists.
#[derive(Clone, Default)]
pub(super) struct CancelSlot(pub(super) Arc<Mutex<Option<AgentActorHandle>>>);

impl CancelSlot {
    pub(super) fn bind(&self, actor: &AgentActorHandle) {
        *self.0.lock().unwrap() = Some(actor.clone());
    }

    pub(super) fn cancel(&self) -> SubagentCancel {
        let slot = self.clone();
        SubagentCancel::new(move || {
            if let Some(actor) = slot.0.lock().unwrap().as_ref() {
                actor.cancel_existing();
            }
        })
    }
}

/// Collects prompt slots on the Lua thread, where hint callbacks run.
pub(super) fn prompt_slot_source(lua: &Lua) -> PromptSlotSource {
    lua.app_data_ref::<RequestTx>()
        .map(|requests| {
            let requests = requests.0.clone();
            PromptSlotSource::new(move || {
                let (reply, slots) = flume::bounded(1);
                let _ = requests.send(Request::CollectPromptSlots { reply });
                slots
            })
        })
        .unwrap_or_default()
}

impl SessionBlueprint {
    /// Also returns the slot `cancel` reaches and the receiver of the
    /// session's chip events.
    pub(super) fn into_state(
        mut self,
        lua: &Lua,
        restored: Option<RestoredSession>,
    ) -> (Arc<LuaActorState>, CancelSlot, flume::Receiver<Envelope>) {
        let (sub_tx, sub_rx) = flume::unbounded();
        let cancel_slot = CancelSlot::default();
        let (template, params, history) = match restored {
            Some(restored) => (
                OnceLock::from(restored.template),
                OnceLock::from(restored.params),
                Some(restored.history),
            ),
            None => (OnceLock::new(), OnceLock::new(), None),
        };
        let state = Arc::new(LuaActorState {
            template,
            params,
            prompt_slots: prompt_slot_source(lua),
            custom_system: self.options.system.take().unwrap_or_default(),
            replace_system: self.options.replace_system,
            tools: self.tools.request,
            opts: self.opts,
            mcp: self.mcp,
            chip_event_tx: EventSender::with_identity(sub_tx, self.parent_event_tx.identity()),
            ui_id: self.ui_id,
            parent_event_tx: self.parent_event_tx,
            cancel: cancel_slot.cancel(),
            parent_agent_id: self.parent_agent_id,
            auto_deliver: self.options.auto_deliver,
            silent: self.options.silent,
            subagent_info: Arc::default(),
            local_tools: Arc::new(self.tools.local),
            structured: self.tools.structured,
            name: self.options.name,
            commit: self.commit,
            start: Instant::now(),
            // The restored transcript was relayed by the session that wrote it.
            history_relayed: AtomicBool::new(history.is_some()),
            close_notified: AtomicBool::new(false),
            relay_snapshot: Mutex::new(history.unwrap_or_default()),
            detached: AtomicBool::new(false),
            frozen: self.frozen,
        });
        (state, cancel_slot, sub_rx)
    }
}

impl LuaActorState {
    /// Builds a turn's agent the same way for a run and for idle assembly.
    #[expect(clippy::too_many_arguments)]
    pub(super) fn agent<'h>(
        &self,
        mut params: AgentParams,
        slots: Option<Arc<makima_agent::prompt::ResolvedSlots>>,
        admission: Option<&TurnAdmissionSnapshot>,
        mode: &AgentMode,
        history: ActorHistory<'h>,
        event_tx: EventSender,
        build: impl FnOnce(AgentParams, AgentRunParams<'h>, LoadedInstructions) -> Agent<'h>,
    ) -> Agent<'h> {
        if let Some(slots) = slots {
            params.prompt_slots = slots;
        }
        let prompt_inputs = admission.and_then(|admission| admission.prompt_inputs.as_ref());
        let mut system = admission
            .filter(|_| !self.replace_system)
            .and_then(|admission| {
                let inputs = prompt_inputs?;
                let definition = admission
                    .mode_def
                    .as_deref()
                    .cloned()
                    .unwrap_or_else(|| ModeDef::default_for(makima_agent::ModeId::Build));
                Some(build_mode_system_prompt(
                    &env_vars_for(&inputs.cwd),
                    &definition,
                    mode,
                ))
            })
            .unwrap_or_default();
        if !self.custom_system.is_empty() {
            if !system.is_empty() {
                system.push_str("\n\n");
            }
            system.push_str(&self.custom_system);
        }
        let loaded = prompt_inputs
            .map(|inputs| inputs.instructions.loaded.clone())
            .unwrap_or_default();
        build(
            params,
            AgentRunParams {
                history,
                system,
                event_tx,
                tools: self.tools.clone(),
            },
            loaded,
        )
        .with_answers(
            self.template
                .get()
                .and_then(|template| template.answers.clone()),
        )
        .with_mcp(self.mcp.clone())
        .with_exact_system(self.replace_system)
        .with_local_tools(Arc::clone(&self.local_tools))
        .with_local_tool_capture(Arc::clone(&self.commit))
        .with_request_inputs(self.frozen.clone())
    }

    pub(super) async fn assemble(
        &self,
        assembly: RequestAssembly,
    ) -> Result<RequestInputs, makima_agent::AgentError> {
        let params = self
            .params
            .get()
            .ok_or_else(|| makima_agent::AgentError::Config {
                message: COMPACT_PARAMS_MISSING_ERR.into(),
            })?
            .clone();
        let slots = match &assembly.admission.prompt_inputs {
            Some(inputs) => Some(
                inputs
                    .resolve(
                        &mut AgentInput::new(String::new(), Vec::new()),
                        self.mcp.as_ref(),
                    )
                    .await?,
            ),
            None => None,
        };
        let mut history = History::new(Vec::new());
        let (events, _) = flume::unbounded();
        let mut agent = self.agent(
            params,
            slots,
            Some(&assembly.admission),
            &assembly.policy.mode,
            ActorHistory::new(&mut history),
            EventSender::new(events),
            |params, run, loaded| Agent::for_assembly(params, run, &assembly, loaded),
        );
        agent.assemble_next_request().await
    }

    pub(super) fn init_subagent_info(&self, first_message: &str) {
        if self.subagent_info.get().is_none() {
            let _ = self.subagent_info.set(SubagentInfo {
                agent_id: self
                    .params
                    .get()
                    .expect("session parameters must be initialized before admission")
                    .agent_id,
                parent_agent_id: self.parent_agent_id,
                parent_tool_use_id: self.ui_id.clone(),
                name: self.name.clone(),
                prompt: Some(first_message.to_owned()),
                model: Some(
                    self.params
                        .get()
                        .expect("session parameters must be initialized before admission")
                        .model
                        .spec(),
                ),
                opts: Some(self.opts),
                cancel: Some(self.cancel.clone()),
            });
        }
    }

    pub(super) fn relay_history(&self, history: &History) {
        self.history_relayed
            .store(false, std::sync::atomic::Ordering::Release);
        *self.relay_snapshot.lock().unwrap() = history.snapshot().clone();
        self.relay_snapshot_if_pending();
    }

    /// Close-time fallback: emit an existing transcript exactly once, but
    /// never an empty snapshot or one belonging to queued-only work.
    pub(super) fn relay_snapshot_if_pending(&self) {
        if self.silent || self.detached.load(Ordering::Acquire) {
            return;
        }
        if self
            .history_relayed
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        let snapshot = self.relay_snapshot.lock().unwrap().clone();
        if snapshot.messages.is_empty() {
            self.history_relayed
                .store(false, std::sync::atomic::Ordering::SeqCst);
            return;
        }
        let event = AgentEvent::SubagentHistory {
            tool_use_id: self.ui_id.clone(),
            history_epoch: snapshot.epoch,
            conversation_id: snapshot
                .conversation
                .as_ref()
                .map(|conversation| Arc::clone(&conversation.id)),
            messages: snapshot.messages.as_ref().clone(),
        };
        let _ = match self.subagent_info.get() {
            Some(subagent) => self.parent_event_tx.send_envelope(Envelope {
                event,
                subagent: Some(subagent.clone()),
                identity: self.parent_event_tx.identity(),
            }),
            None => self.parent_event_tx.send(event),
        };
    }

    pub(super) fn take_close_notification(&self) -> Option<Envelope> {
        let subagent = self.subagent_info.get()?;
        if self.silent
            || self.detached.load(Ordering::Acquire)
            || self
                .close_notified
                .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return None;
        }
        Some(Envelope {
            event: AgentEvent::SubagentClosed,
            subagent: Some(subagent.clone()),
            identity: self.parent_event_tx.identity(),
        })
    }

    pub(super) fn notify_closed_direct(&self) {
        if let Some(envelope) = self.take_close_notification() {
            let _ = self.parent_event_tx.send_envelope(envelope);
        }
    }

    pub(super) fn notify_closed_ordered(&self) {
        if let Some(envelope) = self.take_close_notification() {
            let _ = self.chip_event_tx.send_envelope(envelope);
        }
    }
}

/// The actor backend for one Lua session. Thin `&mut self` shell over the
/// shared [`LuaActorState`] so the boxed `run_turn` future stays `Send`.
pub(super) struct LuaActorBackend {
    pub(super) state: Arc<LuaActorState>,
    pub(super) offload: Option<Arc<OffloadStore>>,
    pub(super) completion: Option<Arc<dyn OrchestrationServices>>,
}

impl LuaActorBackend {
    pub(super) fn new(
        state: Arc<LuaActorState>,
        offload: Option<Arc<OffloadStore>>,
        completion: Option<Arc<dyn OrchestrationServices>>,
    ) -> Self {
        Self {
            state,
            offload,
            completion,
        }
    }
}

impl Drop for LuaActorBackend {
    fn drop(&mut self) {
        self.state.notify_closed_direct();
    }
}

impl ActorBackend for LuaActorBackend {
    fn offload_store(&self) -> Option<Arc<OffloadStore>> {
        self.offload.clone().or_else(|| {
            self.state
                .params
                .get()
                .and_then(|params| params.offload.clone())
        })
    }

    fn admission_preparation(&self) -> Option<AdmissionPreparation> {
        let state = Arc::clone(&self.state);
        Some(Arc::new(move |input, config| {
            let params = state
                .params
                .get()
                .expect("session parameters initialized before admission");
            TurnSetup {
                registry: Arc::clone(&params.registry),
                local_tools: Arc::clone(&state.local_tools),
                mcp: state.mcp.clone(),
                slots: state.prompt_slots.clone(),
                modes: Arc::clone(&params.modes),
                instructions: false,
            }
            .snapshot(input, config)
        }))
    }

    fn prepared_readiness(&self) -> Option<PreparedReadiness> {
        Some(TurnSetup::readiness())
    }

    fn request_assembler(&self) -> Option<RequestAssembler> {
        let state = Arc::clone(&self.state);
        Some(Arc::new(move |assembly| {
            let state = Arc::clone(&state);
            Box::pin(async move { state.assemble(assembly).await })
        }))
    }

    fn run_turn<'a>(
        &'a mut self,
        mut history: ActorHistory<'a>,
        context: TurnContext,
        mut input: AgentInput,
        _work: WorkKind,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            let state = &*self.state;
            // The finalizer uses the same relay sink after sealing the result.
            let event_tx = state
                .chip_event_tx
                .clone()
                .with_output(context.output.clone());
            context.output.set_terminal_sender(event_tx.clone());
            let turn_id = context.turn_id.unwrap_or_else(TurnId::generate);
            if context.managed_turn.is_some() && context.policy.is_none() {
                return BackendResult::EnteredRun(TurnOutcome::failed(
                    context.agent_id,
                    turn_id,
                    TokenUsage::default(),
                    0,
                    TurnFailure {
                        kind: TurnFailureKind::Internal,
                        diagnostic: MANAGED_POLICY_MISSING_ERR.into(),
                        user_message: MANAGED_POLICY_MISSING_ERR.into(),
                        retryable: false,
                    },
                ));
            }
            state.commit.lock().unwrap().take();
            if let Some(structured) = &state.structured {
                structured.begin_turn(context.output.clone());
            }
            state.init_subagent_info(&input.message);
            info!(
                agent_id = %context.agent_id,
                %turn_id,
                "lua actor turn"
            );
            let params = state
                .params
                .get()
                .expect("session parameters must be initialized before admission")
                .clone();
            let prompt_inputs = context
                .admission
                .as_ref()
                .and_then(|admission| admission.prompt_inputs.as_ref());
            let mut slots = None;
            if let Some(inputs) = prompt_inputs {
                match context
                    .cancel
                    .race(inputs.resolve(&mut input, state.mcp.as_ref()))
                    .await
                {
                    Ok(Ok(resolved)) => slots = Some(resolved),
                    Ok(Err(error)) => {
                        return BackendResult::EnteredRun(TurnOutcome::failed(
                            context.agent_id,
                            turn_id,
                            TokenUsage::default(),
                            0,
                            TurnFailure {
                                kind: TurnFailureKind::Internal,
                                diagnostic: error.to_string(),
                                user_message: error.user_message(),
                                retryable: false,
                            },
                        ));
                    }
                    Err(_) => {
                        return BackendResult::EnteredRun(TurnOutcome::cancelled(
                            context.agent_id,
                            turn_id,
                            TokenUsage::default(),
                            0,
                            context
                                .cancel_reason
                                .reason()
                                .unwrap_or(TurnCancellationReason::User),
                        ));
                    }
                }
            }
            let mut agent = state.agent(
                params,
                slots,
                context.admission.as_ref(),
                context
                    .policy
                    .as_ref()
                    .map_or(&AgentMode::Build, |policy| &policy.mode),
                history.reborrow(),
                event_tx,
                |params, run, loaded| Agent::for_actor_turn(params, run, &context, loaded),
            );
            let commit = Arc::clone(&state.commit);
            let structured = state.structured.clone();
            agent = agent.with_instruction_consumed_callback(Arc::new(move || {
                commit.lock().unwrap().take();
                if let Some(structured) = &structured {
                    structured.invalidate();
                }
            }));
            if let Some(structured) = &state.structured {
                let check = Arc::clone(structured);
                let exhausted = Arc::clone(structured);
                agent = agent
                    .with_completion_check(Arc::new(move || check.completion_check()))
                    .with_completion_exhausted(Arc::new(move || exhausted.completion_exhausted()));
            }
            let mut outcome = agent.run(turn_id, input).await;
            drop(agent);

            if let Some(structured) = &state.structured {
                structured.finish_turn();
            }
            let captured = state.commit.lock().unwrap().take();
            if state.structured.is_none()
                && let Some(value) = &captured
            {
                context.output.append_output(value.clone());
            }
            if !state.detached.load(Ordering::Acquire)
                && let Some(completion) = &self.completion
                && let Some(current) = &context.managed_turn
            {
                let result = match current.agent_ref() {
                    Ok(target) => {
                        completion
                            .complete_turn(&target, history.snapshot().clone())
                            .await
                    }
                    Err(error) => Err(error.to_string()),
                };
                if let Err(error) = result {
                    warn!(%error, %turn_id, "child history was not checkpointed");
                    if matches!(outcome, TurnOutcome::Completed { .. }) {
                        outcome = outcome.checkpoint_failed(error);
                    }
                }
            }
            state.relay_history(&history);
            BackendResult::EnteredRun(outcome)
        })
    }

    fn run_control<'a>(
        &'a mut self,
        _history: ActorHistory<'a>,
        _context: TurnContext,
        control: &'a makima_agent::ControlWork,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        // Lua sessions admit turns only; standalone controls never reach here.
        Box::pin(async move {
            warn!(control = %control.name, "unexpected control for Lua session backend");
            BackendResult::ControlFailed
        })
    }

    fn run_compact<'a>(
        &'a mut self,
        mut history: ActorHistory<'a>,
        context: TurnContext,
        instructions: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResult> + Send + 'a>> {
        Box::pin(async move {
            let state = &*self.state;
            let event_tx = state
                .chip_event_tx
                .clone()
                .with_output(context.output.clone());
            let failed = |message| {
                BackendResult::Compacted(
                    CompactionReport::unrun(CompactionOutcome::failed(message)),
                    Some(event_tx.clone()),
                )
            };
            let Some(params) = state.params.get() else {
                return failed(COMPACT_PARAMS_MISSING_ERR);
            };
            let Some(config) = context.policy.as_deref() else {
                return failed(COMPACT_CONFIG_MISSING_ERR);
            };
            let snapshot = history.snapshot().clone();
            let call = CompactionCall {
                strategy: compaction::strategy_name(config.compaction.as_deref(), &params.config),
                instructions: compaction::compaction_instructions(&params.config, instructions),
                context_size: estimate_message_tokens(&snapshot.messages),
                context_window: Some(config.model.context_window),
                invocation: CompactionInvocation::new(
                    context.agent_id,
                    snapshot,
                    context.request_inputs.clone(),
                    context.managed_turn.clone(),
                    context.cancel.clone(),
                ),
            };
            let report = compaction::run_compaction(
                history.reborrow(),
                params.registry.compaction_strategy(),
                call,
                CompactionMode::Standalone,
                &params.config,
                &config.provider,
                None,
            )
            .await;
            if let CompactionOutcome::Completed { .. } = report.outcome {
                state.relay_history(&history);
            }
            BackendResult::Compacted(report, Some(event_tx))
        })
    }
}
