use makima_domain::ModelId;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arc_swap::ArcSwap;
use futures_lite::future::{or, poll_once};
use makima_domain::RetryPolicy;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    ContentBlock, ConversationLink, ConversationRelation, ImageMediaType, ImageSource, Invocation,
    Message, Model, ModelSettings, PreparedProvider, ProviderEvent, RequestDelivery, RetryKind,
    Role, StopReason, StreamResponse, TokenUsage,
};
use makima_storage::test_util::test_record;
use serde_json::Value;
use test_case::test_case;

use super::*;

use crate::actor::{AgentContextSnapshot, EffectiveAgentConfig, PendingSubmission, SubmissionId};
use crate::agent::admission::resolve_prompt_inputs;
use crate::agent::compaction::CompactionStatus;
use crate::agent::compaction::test_support::{SCRIPTED_CHECKPOINT, Script, ScriptedStrategy};
use crate::agent::prefix::{
    AWAY_TOOL_REFUSAL, NOTE_PREFIX, OUTSIDE_MODE_REFUSAL, RETIRED_TOOL_REFUSAL,
};
use crate::agent::test_support::{Captured, Ended, MockProvider, dyn_provider, text_response};
use crate::agent::{
    CANCEL_MARKER, HistorySnapshot, InstructionSource, Instructions, PromptSlotSource, RunSettings,
    SharedMessages, TurnPromptInputs, TurnSetup,
};
use crate::context::ContextPolicy;
use crate::journal::{JournalCommit, SessionJournal};
use crate::mcp::test_support::{
    gated_session, stub_session_with_result, stub_upfront_session_with_result,
};
use crate::mcp::tool_names;
use crate::permissions::PermissionManager;
use crate::prompt::test_support::{
    AWAY_TOOL_TEXT, COMPACTION_CONTINUE_TEXT, HOST_TEXTS, INTERRUPT_TEXT, LATE_REPORTS_TEXT,
    OUTPUT_LIMIT_TEXT, OUTSIDE_MODE_TOOL_TEXT, RETIRED_TOOL_TEXT, TEST_TEMPLATE, with_test_prompts,
    with_test_template, with_test_texts,
};
use crate::prompt::{ResolvedSlots, SlotEntry, TextId};
use crate::session::AnswerRouter;
use crate::session::writer::{Record, SessionWriter, StoredSession};
use crate::test_util::{GateCall, GateStore, HANG_GUARD, gated_writer, stored_records};
use crate::{ActorWorkIdentity, ActorWorkKind, Envelope};
use makima_providers::ThinkingConfig;
use makima_storage::StateDir;
use makima_storage::sessions::load_jsonl;
use makima_storage::store::{SqliteStore, StoreError};

const TEST_CWD: &str = "/tmp";
const TEST_PLAN_PATH: &str = "/tmp/plan.md";
const TEST_THINKING_BUDGET: u32 = 8192;
const BUDGET_USD: f64 = 2.0;
const ROOT_CONTEXT_PATH: &str = "/actor-context/project/AGENTS.md";
const ROOT_CONTEXT_LABEL: &str = "root instructions";
const INHERITED_CONTEXT: &str = "inherited root context";
const ADMITTED_CONTEXT: &str = "admitted root context";
const ROOT_CONTEXT_PLUGIN: &str = "actor-context";
const FIRST_SYSTEM: &str = "the system prompt as first sent";
const REBUILT_SYSTEM: &str = "the system prompt built later";
const FIRST_DAY: &str = "2027-01-01";
const SECOND_DAY: &str = "2027-01-02";
const THIRD_DAY: &str = "2027-01-03";
const FIRST_CWD: &str = "/first";
const SECOND_CWD: &str = "/second";
const PLAN_SECTION: &str = "plan before you build";
const FIRST_RULES: &str = "rules as first read";
const EDITED_RULES: &str = "rules as edited";
const FIRST_HINT: &str = "hint as first given";
const CHANGED_HINT: &str = "hint as changed";
const RULES_PATH: &str = "/first/AGENTS.md";
const HINT_PLUGIN: &str = "hints";
const HINT_NAME: &str = "memory";
const HINT_SLOT: &str = "identity";
const KEPT_TOOL: &str = "kept_tool";
const GONE_TOOL: &str = "gone_tool";
const NEW_TOOL: &str = "new_tool";
const TURNS: usize = 4;
const MCP_PROBE: &str = "late_probe";
const MCP_QUALIFIED_PROBE: &str = "srv.probe";
const MCP_WIRE_PROBE: &str = "srv__probe";
const MCP_RESULT: &str = "probed";
const AUDIT_MODE: &str = "audit";
const TOOL_RAN: &str = "ran";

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
        _: ModelSettings,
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
        _: ModelSettings,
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
        _: ModelSettings,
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
const STORE_FAILED: &str = "store failed";
const SENT_UNSAVED: &str = "the request went out before its prompt was saved";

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
        _: ModelSettings,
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

fn sent_messages(requests: &flume::Receiver<Captured>) -> Vec<Vec<Message>> {
    requests.drain().map(|request| request.messages).collect()
}

fn default_model() -> Model {
    Model::from_id(ModelId::new("anthropic", "claude-sonnet-4-20250514"))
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
    });
}

async fn run_admitted(agent: &mut Agent<'_>, turn_id: TurnId, input: AgentInput) -> TurnOutcome {
    admit(agent);
    agent.run(turn_id, input).await
}

fn make_agent(
    provider: Arc<dyn Provider>,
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
        let provider = MockProvider::new(vec![result]);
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
                    origin: None,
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
        let provider = MockProvider::replying(Vec::new());
        let requests = provider.requests.clone();
        let mut history = History::new(Vec::new());
        let (agent, events) = make_agent(provider, &mut history);
        drop(events);
        let mut agent = agent.with_turn_inbox(Some(inbox.clone()));
        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        assert!(matches!(outcome, TurnOutcome::Failed { .. }));
        assert!(requests.is_empty());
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
                origin: None,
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
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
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
        let provider = MockProvider::replying(vec![
            text_response(StopReason::EndTurn),
            text_response(StopReason::EndTurn),
        ]);
        let requests = provider.requests.clone();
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
            assert_eq!(requests.len(), 1);
        } else {
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            let requests = sent_messages(&requests);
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
        let provider = MockProvider::new(vec![
            Err(api_error(401, None)),
            Ok(text_response(StopReason::EndTurn)),
        ]);
        let mut history = History::new(Vec::new());
        let (agent, events) = make_agent(dyn_provider(&provider), &mut history);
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
        // The new login is on disk, and only the refresh of what is known there would miss it.
        assert_eq!(*provider.renewed.lock().unwrap(), ["reload", "refresh"]);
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
            MockProvider::replying(vec![text_response(StopReason::MaxTokens)]),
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
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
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
        assert_eq!(requests.len(), 1);
        assert!(inbox.report.lock().unwrap().is_some());
    });
}

/// A subagent's single report is its last answer, so late child reports
/// invalidate earlier captures and ask for the complete answer again.
/// Roots consume them without restating.
#[test_case(true, true; "managed_child_restates")]
#[test_case(true, false; "managed_child_without_its_text_gets_no_note")]
#[test_case(false, true; "root_does_not_restate")]
fn late_reports_after_final_answer(managed_child: bool, with_text: bool) {
    smol::block_on(async {
        let capture = Arc::new(Mutex::new(Some(serde_json::json!({"stale": true}))));
        let invalidations = Arc::new(Mutex::new(0));
        let called = Arc::clone(&invalidations);
        let provider = MockProvider::replying(vec![
            text_response(StopReason::EndTurn),
            text_response(StopReason::EndTurn),
        ]);
        let requests = provider.requests.clone();
        let mut history = History::new(Vec::new());
        let (agent, _events) = make_agent(provider, &mut history);
        let mut agent = agent
            .with_turn_inbox(Some(Arc::new(LateReportInbox::new(managed_child))))
            .with_local_tool_capture(Arc::clone(&capture))
            .with_instruction_consumed_callback(Arc::new(move || {
                *called.lock().unwrap() += 1;
            }));
        if !with_text {
            agent.prompt_slots = texts_without(TextId::LateReports);
        }
        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        let requests = sent_messages(&requests);
        assert_eq!(requests.len(), 2);
        let texts: Vec<_> = requests[1]
            .iter()
            .filter_map(Message::first_text_content)
            .collect();
        assert!(texts.contains(&LATE_REPORT));
        assert_eq!(
            texts.contains(&LATE_REPORTS_TEXT),
            managed_child && with_text
        );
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
                        origin: None,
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
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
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
        assert!(sent_messages(&requests)[0].iter().any(|message| {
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
            MockProvider::replying((0..3).map(|_| text_response(StopReason::EndTurn)).collect()),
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
                    && message
                        .content
                        .iter()
                        .any(|block| matches!(block, ContentBlock::Text { text } if text == NUDGE)))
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
            MockProvider::replying(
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
                    && message
                        .content
                        .iter()
                        .any(|block| matches!(block, ContentBlock::Text { text } if text == NUDGE)))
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
            MockProvider::replying(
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
        let (agent, events) = make_agent(MockProvider::replying(Vec::new()), &mut history);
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
            MockProvider::replying(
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
                    && message
                        .content
                        .iter()
                        .any(|block| matches!(block, ContentBlock::Text { text } if text == NUDGE)))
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
            MockProvider::replying(vec![text_response(StopReason::EndTurn)]),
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

#[test_case("", true; "empty_system")]
#[test_case("Custom system prompt", true; "custom_system")]
#[test_case("Custom system prompt", false; "without_identity_text")]
fn actor_turn_runs_under_committed_policy(system: &str, identity_text: bool) {
    const MODEL_SPEC: &str = "openai/gpt-4o";
    const IDENTITY_TEXT: &str = "# Model identity\n- Model: {model}\n- Provider: {provider}";
    const MODEL_IDENTITY: &str = "# Model identity\n- Model: gpt-4o\n- Provider: openai";
    let mut history = History::new(Vec::new());
    let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
    let requests = provider.requests.clone();
    let mut params = test_params(provider);
    if identity_text {
        let mut slots = ResolvedSlots::default();
        slots.set_text(TextId::ModelIdentity, Arc::from(IDENTITY_TEXT));
        params.prompt_slots = Arc::new(slots);
    }
    let plan = AgentMode::Plan(PathBuf::from(TEST_PLAN_PATH));
    let policy = EffectiveAgentConfig::new(
        RunSettings {
            provider: Arc::clone(&params.provider),
            model: Model::from_id(ModelId::parse(MODEL_SPEC).unwrap()),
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
        prefix: Default::default(),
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
    let expected_system = match (system.is_empty(), identity_text) {
        (_, false) => system.to_owned(),
        (true, true) => MODEL_IDENTITY.to_owned(),
        (false, true) => format!("{system}\n\n{MODEL_IDENTITY}"),
    };
    let systems: Vec<_> = requests.drain().map(|request| request.system).collect();
    assert_eq!(systems, [expected_system]);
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
        "system",
        "identity",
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
        let mut params = test_params(MockProvider::replying(Vec::new()));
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
            prefix: Default::default(),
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
            effective.slots.get("system", "identity")[0].content,
            content
        );
    });
}

fn test_params(provider: Arc<dyn Provider>) -> AgentParams {
    AgentParams {
        agent_id: AgentId::generate(),
        provider,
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
        timeouts: makima_domain::Timeouts::default(),
        file_tracker: FileReadTracker::fresh(),
        prompt_slots: Arc::new(with_test_texts()),
        root_context: None,
        modes: crate::ModeRegistry::builtin().into(),
        subagent_cancels: Arc::new(crate::cancel::CancelMap::new()),
        registry: Arc::new(crate::tools::ToolRegistry::new()),
        audience: ToolAudience::MAIN,
        question_mode: crate::tools::QuestionMode::Elicitation,
        interactive_reauth: true,
        model_policy: Arc::new(ModelPolicy::default()),
        providers: Arc::default(),
        file_write_locks: Arc::new(crate::tools::FileWriteLocks::new()),
        offload: None,
        managed_turn: None,
    }
}

fn make_agent_with_sender(
    provider: Arc<dyn Provider>,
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
        resend: None,
    }
}

fn image() -> ImageSource {
    ImageSource::new(ImageMediaType::Png, Arc::from("abc123"))
}

#[test_case("hello", Vec::new(), "hello" ; "text")]
#[test_case("", vec![image()], IMAGE_PLACEHOLDER ; "image_only")]
fn connecting_server_notice_reaches_model_and_display(
    text: &str,
    images: Vec<ImageSource>,
    shown: &str,
) {
    smol::block_on(async {
        let (connecting, _publish, _commands) = gated_session(&[]);
        let notice = format!("[system: 1 {MCP_SERVERS_NOT_READY}]");
        let mut history = History::new(Vec::new());
        let (mut agent, _event_rx) = make_agent(
            MockProvider::replying(vec![text_response(StopReason::EndTurn)]),
            &mut history,
        );
        agent.mcp = Some(connecting);
        admit(&mut agent);
        let input = AgentInput {
            message: text.into(),
            images,
            ..default_input()
        };

        agent.run(TurnId::generate(), input).await;
        drop(agent);

        let message = history.as_slice().first().unwrap();
        assert_eq!(message.user_text(), Some(&*format!("{shown}\n{notice}")));
        assert!(matches!(
            message.content.last(),
            Some(ContentBlock::Text { text }) if *text == notice
        ));
    });
}

#[test]
fn internal_child_observation_reaches_provider_without_empty_user_message() {
    smol::block_on(async {
        const RESULT: &str = "[internal child-result data, not a user instruction] child result";
        let source = makima_providers::ObservationSource::ChildResult {
            agent_id: AgentId::generate().to_string(),
            turn_id: TurnId::generate().to_string(),
        };
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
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
        let requests = sent_messages(&requests);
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
        let id = makima_domain::id::MakimaId::generate();
        let mailbox = SessionMailbox::new(id);
        mailbox.push("mailbox".into(), false);
        let mut history = History::new(Vec::new());
        let (mut agent, _event_rx) = make_agent(
            MockProvider::replying(vec![text_response(StopReason::EndTurn)]),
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
        let id = makima_domain::id::MakimaId::generate();
        let mailbox = SessionMailbox::new(id);
        mailbox.push("mailbox".into(), false);
        let mut input = default_input();
        input.preamble = vec![Message::observation("preamble".into())];
        let source = MockInterruptSource::new(vec![ExtractedCommand::Interrupt(vec![input])]);
        let mut history = History::new(Vec::new());
        let (mut agent, _event_rx) = make_agent(MockProvider::replying(Vec::new()), &mut history);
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
        let id = makima_domain::id::MakimaId::generate();
        let mailbox = SessionMailbox::new(id);
        mailbox.push("failed".into(), true);
        let mut history = History::new(Vec::new());
        let (mut agent, _event_rx) = make_agent(
            MockProvider::replying(vec![text_response(StopReason::EndTurn)]),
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

async fn run_agent(provider: Arc<MockProvider>, max_turns: Option<u32>) -> (u32, DoneReason) {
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

/// The next request after the cap is reached is not sent, whichever agent of
/// the session reached it. What an earlier run spent does not count.
#[test_case(0.0, 0.0, true ; "nothing_spent")]
#[test_case(BUDGET_USD, 0.0, true ; "spent_by_an_earlier_run")]
#[test_case(0.0, BUDGET_USD / 2.0, true ; "below_the_cap")]
#[test_case(0.0, BUDGET_USD, false ; "spent_by_another_agent")]
fn spending_cap_stops_the_next_request(earlier: f64, now: f64, sent: bool) {
    smol::block_on(async {
        let root = AgentId::generate();
        let model = default_model().id;
        let mut session = StoredSession::new(model.clone(), TEST_CWD);
        session.bind_root_id(root).unwrap();
        session.add_model_usage(&model, TokenUsage::default().billed(Some(earlier)));
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal.record_usage(&model, TokenUsage::default(), Some(now));
        let mut history = History::new(Vec::new()).with_journal(root, journal);
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let (mut agent, _events) = make_agent(dyn_provider(&provider), &mut history);
        agent.config.max_budget_usd = Some(BUDGET_USD);

        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        assert_eq!(provider.requests.len(), usize::from(sent));
        match outcome {
            TurnOutcome::Completed { .. } => assert!(sent),
            TurnOutcome::Failed { failure, .. } => {
                assert!(!sent);
                assert!(failure.user_message.contains(BUDGET_SPENT));
                assert!(!failure.retryable);
            }
            other => panic!("unexpected outcome {other:?}"),
        }
    });
}

/// A turn stops between its own requests too, and what it spent is reported.
#[test]
fn spending_cap_counts_the_agents_own_requests() {
    smol::block_on(async {
        let mut history =
            History::new(Vec::new()).with_journal(AgentId::generate(), Arc::default());
        let expensive = StreamResponse {
            usage: TokenUsage {
                input: 1_000_000,
                ..Default::default()
            },
            ..text_response(StopReason::MaxTokens)
        };
        let provider = MockProvider::replying(vec![expensive, text_response(StopReason::EndTurn)]);
        let (mut agent, _events) = make_agent(dyn_provider(&provider), &mut history);
        Arc::make_mut(&mut agent.model).pricing.input = BUDGET_USD;
        agent.config.max_budget_usd = Some(BUDGET_USD);

        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        assert_eq!(provider.requests.len(), 1);
        assert!(matches!(outcome, TurnOutcome::Failed { .. }), "{outcome:?}");
        assert_eq!(outcome.cost(), Some(BUDGET_USD));
    });
}

/// Spends what the run may spend on the shared journal, as another agent
/// would during the backoff, and fails so that its caller retries.
struct ChargingProvider {
    journal: Arc<SessionJournal>,
    attempts: AtomicUsize,
}

impl Provider for ChargingProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        self.journal
            .record_usage(&model.id, TokenUsage::default(), Some(BUDGET_USD));
        Box::pin(async { Err(api_error(429, Some(RetryKind::RateLimit))) })
    }
}

#[test]
fn spending_cap_stops_a_retry() {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let mut history =
            History::new(Vec::new()).with_journal(AgentId::generate(), Arc::clone(&journal));
        let provider = Arc::new(ChargingProvider {
            journal,
            attempts: AtomicUsize::new(0),
        });
        let (mut agent, _events) = make_agent(Arc::clone(&provider) as _, &mut history);
        agent.config.max_budget_usd = Some(BUDGET_USD);
        agent.timeouts.retry.base_delay = Duration::ZERO;
        agent.timeouts.retry.max_delay = Duration::ZERO;

        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        assert_eq!(provider.attempts.load(Ordering::SeqCst), 1);
        let TurnOutcome::Failed { failure, .. } = outcome else {
            panic!("unexpected outcome {outcome:?}");
        };
        assert!(failure.user_message.contains(BUDGET_SPENT));
    });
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
            MockProvider::replying(vec![text_response(StopReason::EndTurn)]),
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
        let provider = Arc::new(StubStreamProvider {
            fail: Some((400, None)),
            ..Default::default()
        });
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
        let provider = MockProvider::new(vec![
            Err(AgentError::api(400, "bad request")),
            Ok(text_response(StopReason::EndTurn)),
        ]);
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
            make_agent(MockProvider::replying(vec![first, second]), &mut history);

        let first = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        let second = run_admitted(&mut agent, TurnId::generate(), default_input()).await;

        assert_eq!(first.usage().input, 11);
        assert_eq!(second.usage().input, 22);
        assert_eq!(first.num_turns(), 1);
        assert_eq!(second.num_turns(), 1);
    });
}

/// A crash during the request would lose the prompt otherwise. A store that
/// fails is no reason to stop.
#[test_case(false; "store is slow")]
#[test_case(true; "store fails")]
fn a_prompt_is_saved_before_its_request(fails: bool) {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mut session = StoredSession::new(default_model().id, TEST_CWD);
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let input = default_input();
        let prompt = input.message.clone();
        let (entered, saving) = flume::unbounded();
        let (release, gate) = flume::bounded::<()>(1);
        let (writer, _store) = gated_writer(dir.path(), &session, move |call| {
            let GateCall::Append(records) = call else {
                return Ok(());
            };
            if !records
                .iter()
                .any(|record| record.payload.contains(&prompt))
            {
                return Ok(());
            }
            let _ = entered.send(());
            let _ = gate.recv_timeout(HANG_GUARD);
            match fails {
                true => Err(StoreError::Io(STORE_FAILED.into())),
                false => Ok(()),
            }
        });
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal.bind_writer(writer).unwrap();
        let mut history = History::new(Vec::new()).with_journal(root, journal);
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let (mut agent, _events) = make_agent(dyn_provider(&provider), &mut history);

        let mut run = pin!(run_admitted(&mut agent, TurnId::generate(), input));
        let early = or(async { Some((&mut run).await) }, async {
            saving.recv_async().await.unwrap();
            None
        });
        assert!(early.await.is_none(), "{SENT_UNSAVED}");
        assert!(poll_once(&mut run).await.is_none(), "{SENT_UNSAVED}");
        assert!(provider.requests.is_empty(), "{SENT_UNSAVED}");

        drop(release);
        assert!(matches!(run.await, TurnOutcome::Completed { .. }));
        assert_eq!(provider.requests.len(), 1);
    });
}

/// A disk that does not answer returns no error either.
#[test]
fn a_write_that_never_returns_does_not_stop_the_turn() {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mut session = StoredSession::new(default_model().id, TEST_CWD);
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let (release, gate) = flume::bounded::<()>(1);
        let store = GateStore::new(
            Arc::new(SqliteStore::open(dir.path()).unwrap()),
            move |call| {
                if let GateCall::Append(_) = call {
                    let _ = gate.recv();
                }
                Ok(())
            },
        );
        let writer = SessionWriter::with_stall_after(Arc::new(store), &session, Duration::ZERO);
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal.bind_writer(writer.clone()).unwrap();
        writer.attach_journal(&journal);
        let mut history = History::new(Vec::new()).with_journal(root, journal);
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let (mut agent, _events) = make_agent(dyn_provider(&provider), &mut history);

        let run = run_admitted(&mut agent, TurnId::generate(), default_input());
        let outcome = or(async { Some(run.await) }, async {
            smol::Timer::after(HANG_GUARD).await;
            None
        })
        .await;
        drop(release);
        assert!(matches!(outcome, Some(TurnOutcome::Completed { .. })));
        assert_eq!(provider.requests.len(), 1);
    });
}

/// The report counts as delivered and never comes again.
#[test]
fn a_cancel_while_a_report_is_saved_keeps_it_for_a_resend() {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mut session = StoredSession::new(default_model().id, TEST_CWD);
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let (entered, saving) = flume::unbounded();
        let (release, gate) = flume::bounded::<()>(1);
        let (writer, _store) = gated_writer(dir.path(), &session, move |call| {
            if let GateCall::Append(records) = call
                && records
                    .iter()
                    .any(|record| record.payload.contains(LATE_REPORT))
            {
                let _ = entered.send(());
                let _ = gate.recv_timeout(HANG_GUARD);
            }
            Ok(())
        });
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal.bind_writer(writer).unwrap();
        let mut history = History::new(Vec::new()).with_journal(root, journal);
        let inbox = LateReportInbox::new(false);
        *inbox.refused.lock().unwrap() = true;
        let (trigger, cancel) = CancelToken::new();
        let (agent, _events) = make_agent(MockProvider::replying(Vec::new()), &mut history);
        let mut agent = agent
            .with_cancel(cancel)
            .with_turn_inbox(Some(Arc::new(inbox)));

        let run = run_admitted(&mut agent, TurnId::generate(), default_input());
        let (outcome, ()) = futures_lite::future::zip(run, async {
            saving.recv_async().await.unwrap();
            trigger.cancel();
        })
        .await;
        drop(release);

        assert!(matches!(outcome, TurnOutcome::Cancelled { .. }));
        let history = agent.history.snapshot();
        let report = history
            .messages
            .iter()
            .position(|message| format!("{message:?}").contains(LATE_REPORT))
            .unwrap();
        assert_eq!(outcome.request_end(), Some(history.ids[report]));
    });
}

#[test]
fn root_and_child_completions_write_cumulative_usage_once() {
    const INPUTS: [u32; 3] = [11, 22, 33];
    const TOTALS: [u32; 3] = [11, 33, 66];
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let model = default_model();
        let mut session = StoredSession::new(model.id.clone(), TEST_CWD);
        let root = AgentId::generate();
        let child = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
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
            let mut params = test_params(MockProvider::replying(vec![response]));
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
        let totals: Vec<_> = stored_records(&*storage.store().unwrap(), &session, 0)
            .into_iter()
            .filter_map(|record| {
                let Record::Usage {
                    token_usage,
                    usage_by_model,
                } = serde_json::from_value(record).unwrap()
                else {
                    return None;
                };
                assert_eq!(usage_by_model.len(), 1);
                assert_eq!(usage_by_model[&model.id], token_usage.billed(None));
                Some(token_usage.input)
            })
            .collect();
        assert_eq!(totals, TOTALS);
        let saved = StoredSession::load(session.id, &storage).unwrap();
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
            MockProvider::replying(vec![text_response(StopReason::EndTurn)]),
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
        m.content
            .iter()
            .any(|b| matches!(b, ContentBlock::Text { text } if text.contains("<user-interrupt>")))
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
        let provider = MockProvider::new(vec![
            Ok(tool_use_response(TOOL, serde_json::json!({}))),
            Ok(text_response(StopReason::EndTurn)),
        ]);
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
        let provider = MockProvider::new(calls.collect());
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

/// No journal can keep such an input. A tool that needs none would have run with its defaults.
#[test_case(100, true ; "as_deep_as_a_journal_can_keep")]
#[test_case(101, false ; "deeper")]
fn a_call_with_an_input_that_is_nested_too_deeply_does_not_run(levels: usize, runs: bool) {
    const TOOL: &str = "report_result";
    smol::block_on(async {
        let nested = format!("{}{}", "[".repeat(levels - 1), "]".repeat(levels - 1));
        let nested: Value = serde_json::from_str(&nested).unwrap();
        let input = serde_json::json!({ "nested": nested });
        let provider = MockProvider::new(vec![
            Ok(tool_use_response(TOOL, input.clone())),
            Ok(text_response(StopReason::EndTurn)),
        ]);
        let mut history = History::new(Vec::new());
        let (mut agent, _events) = make_agent(provider, &mut history);
        let ran = Arc::new(Mutex::new(false));
        let recorded = Arc::clone(&ran);
        let report = crate::tools::local_tool(ToolAudience::MODEL, move |_, _ctx| {
            *recorded.lock().unwrap() = true;
            Box::pin(async { Ok("ran".into()) })
        });
        agent = agent.with_local_tools(Arc::new(HashMap::from([(TOOL.into(), report)])));
        agent.tools = RequestTools::assembled(
            serde_json::json!([{"name":TOOL,"description":"fixture","input_schema":{"type":"object"}}]),
            &agent.config,
            &agent.model,
        );
        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        drop(agent);
        assert!(
            matches!(outcome, TurnOutcome::Completed { .. }),
            "{outcome:?}"
        );
        assert_eq!(*ran.lock().unwrap(), runs);
        let blocks = history
            .as_slice()
            .iter()
            .flat_map(|message| &message.content);
        let mut told = Vec::new();
        for block in blocks {
            match block {
                ContentBlock::ToolUse { input: kept, .. } => {
                    let expected = if runs {
                        input.clone()
                    } else {
                        serde_json::json!({})
                    };
                    assert_eq!(*kept, expected);
                }
                ContentBlock::ToolResult {
                    content, is_error, ..
                } => told.push((content.contains("nested"), *is_error)),
                _ => {}
            }
        }
        assert_eq!(told, [(!runs, !runs)]);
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
        let provider = MockProvider::new(vec![Ok(calls)]);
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
        let mut results = Vec::new();
        if retry {
            results.push(Err(api_error(429, Some(RetryKind::RateLimit))));
        }
        if tools {
            results.push(Ok(tool_use_response(TOOL, serde_json::json!({"ok":true}))));
        }
        results.push(Ok(text_response(StopReason::EndTurn)));
        let provider = MockProvider::new(results);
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
        let ticket =
            crate::TurnTicket::new(TurnId::generate(), crate::actor::ActorIdentity::default());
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
        let provider = MockProvider::replying(vec![
            tool_use_response(
                crate::mcp::TOOL_SEARCH_TOOL_NAME,
                serde_json::json!({"query": "fetch issue"}),
            ),
            text_response(StopReason::EndTurn),
        ]);
        let captured = provider.requests.clone();
        let mut history = History::new(Vec::new());
        let (agent, _event_rx) = make_agent(provider, &mut history);
        let mut agent = agent.with_mcp(Some(crate::mcp::test_support::stub_session(&[(
            "srv.fetch_issue",
            "Fetch a GitHub issue",
        )])));
        run_admitted(&mut agent, TurnId::generate(), default_input()).await;

        let captured: Vec<_> = captured.drain().map(|request| request.tools).collect();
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
    assert!(matches!(&last.content[0], ContentBlock::Text { text } if text == CANCEL_MARKER));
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
        let provider = MockProvider::replying(responses);
        let (turns, reason) = run_agent(provider, max_turns).await;
        assert_eq!(turns, expected_turns);
        assert_eq!(reason, expected_reason);
    });
}

/// Claude 4.6 and later refuse a request that ends with the assistant.
#[test]
fn truncated_reply_is_continued_by_a_user_message() {
    smol::block_on(async {
        let provider = MockProvider::replying(vec![
            text_response(StopReason::MaxTokens),
            text_response(StopReason::EndTurn),
        ]);
        let captured = provider.requests.clone();
        run_agent(provider, None).await;
        let captured = sent_messages(&captured);
        assert_eq!(captured.len(), 2);
        let last = captured[1].last().unwrap();
        assert!(matches!(last.role, Role::User));
        assert!(last.is_synthetic());
        assert!(
            matches!(&last.content[0], ContentBlock::Text { text } if text == OUTPUT_LIMIT_TEXT)
        );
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
        let (mut agent, event_rx) = make_agent(MockProvider::replying(responses), &mut history);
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
        let provider = MockProvider::replying(responses);
        let requests = provider.requests.clone();
        let (agent, _event_rx) = make_agent(provider, &mut history);
        let strategy = ScriptedStrategy::install(&agent.registry);
        let mut agent = agent.with_interrupt_source(source);
        agent.model = Arc::new(compacting_model());
        let result = run_admitted(&mut agent, TurnId::generate(), default_input()).await;

        assert!(matches!(result, TurnOutcome::Completed { .. }));
        assert_eq!(strategy.calls.lock().unwrap().len(), compactions);
        let last = sent_messages(&requests).pop().unwrap();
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
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
        let mut history = History::new(Vec::new());
        let (agent, _events) = make_agent(provider, &mut history);
        let strategy = ScriptedStrategy::install(&agent.registry);
        let mut agent = agent.with_interrupt_source(source);
        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        assert!(strategy.calls.lock().unwrap().is_empty());
        assert_eq!(requests.len(), 1);
    });
}

#[test_case(true,  170_000, true  ; "enabled_and_over_threshold")]
#[test_case(true,  150_000, false ; "enabled_but_below_threshold")]
#[test_case(false, 170_000, false ; "disabled_even_over_threshold")]
fn try_auto_compact_behavior(enabled: bool, context_size: u32, expected: bool) {
    smol::block_on(async {
        let mut history = History::new(vec![Message::user("go".into()), reply_text("done".into())]);
        let (mut agent, event_rx) = make_agent(MockProvider::replying(Vec::new()), &mut history);
        let strategy = ScriptedStrategy::install(&agent.registry);
        agent.model = Arc::new(small_context_model(200_000, 8_192));
        agent.config.auto_compact = enabled;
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
        let mut history = History::new(vec![Message::user("go".into()), reply_text("done".into())]);
        let (mut agent, _event_rx) = make_agent(MockProvider::replying(Vec::new()), &mut history);
        ScriptedStrategy::install(&agent.registry);
        agent.config.post_compaction_instructions = Some(POST.into());
        agent
            .do_compact(None, None, None, agent.in_turn())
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
        crate::tools::HeaderFuture::Ready(crate::tools::HeaderResult::plain(RESUMABLE_TOOL.into()))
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
    inner: Arc<MockProvider>,
    failed: AtomicBool,
}

impl Provider for FlakyPreparation {
    fn model_preparation(
        &self,
    ) -> Option<BoxFuture<'_, Result<&makima_providers::PreparedProvider, AgentError>>> {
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
        options: ModelSettings,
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
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
        let mut history = History::restored_exact(HistorySnapshot::new(vec![
            first,
            reply_text(NEXT_INPUT.into()),
            Message::user(NEXT_INPUT.into()),
            calling.clone(),
        ]));
        let (mut agent, _events) = match restart {
            Restart::PreparationRetried => make_agent(
                Arc::new(FlakyPreparation {
                    inner: provider,
                    failed: AtomicBool::new(false),
                }),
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
        let requests = sent_messages(&requests);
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
        let provider = MockProvider::replying(vec![reply(), text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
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
        let requests = sent_messages(&requests);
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
            MockProvider::replying(vec![measured_reply(), text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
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
        let requests = sent_messages(&requests);
        let continued = texts(&requests[1]);
        assert_eq!(continued.len(), 3);
        assert_eq!(continued[0], SCRIPTED_CHECKPOINT);
        assert!(continued[1].starts_with(COMPACTION_CONTINUE_TEXT));
        assert!(continued[2].contains(appended));
    });
}

/// Replies over the threshold and, when {joins}, takes a follow-up into
/// the inbox while it streams, as a user typing during the reply.
struct JoiningProvider {
    inbox: Arc<FinishRaceInbox>,
    joins: bool,
    requests: Arc<AtomicUsize>,
    reply: fn() -> Result<StreamResponse, AgentError>,
}

impl Provider for JoiningProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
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
            (self.reply)()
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
        let provider = Arc::new(JoiningProvider {
            inbox: Arc::clone(&inbox),
            joins: joins_during_reply,
            requests: Arc::clone(&requests),
            reply: || Ok(measured_reply()),
        });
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

/// What joined a turn outlives its failure, and only a cancel discards it.
#[test_case(|| Err(AgentError::Config { message: PROVIDER_FAILED.into() }), true ; "failed_request_keeps_joined_instruction")]
#[test_case(|| Err(AgentError::Cancelled), false ; "cancelled_request_discards_joined_instruction")]
fn joined_instruction_after_unfinished_request(
    reply: fn() -> Result<StreamResponse, AgentError>,
    kept: bool,
) {
    smol::block_on(async {
        let inbox = Arc::new(FinishRaceInbox {
            pending: Mutex::default(),
            inject_on_finish: Mutex::new(false),
            submitted: Mutex::new(false),
        });
        let requests = Arc::new(AtomicUsize::new(0));
        let provider = Arc::new(JoiningProvider {
            inbox: Arc::clone(&inbox),
            joins: true,
            requests: Arc::clone(&requests),
            reply,
        });
        let mut history = History::new(Vec::new());
        let (agent, _events) = make_agent(provider, &mut history);
        let mut agent = agent.with_turn_inbox(Some(inbox));

        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        drop(agent);
        assert_eq!(matches!(outcome, TurnOutcome::Failed { .. }), kept);
        assert_eq!(matches!(outcome, TurnOutcome::Cancelled { .. }), !kept);
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        let joined = history
            .as_slice()
            .iter()
            .filter_map(Message::first_text_content)
            .filter(|text| text.contains(STEERING_MESSAGE))
            .count();
        assert_eq!(joined, usize::from(kept));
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
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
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
        agent.measurement = (!matches!(measured, Measured::Absent)).then_some(ContextMeasurement {
            tip: request_tip,
            request,
            context_size: measured_size,
        });

        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        drop(agent);
        assert_eq!(strategy.calls.lock().unwrap().len(), usize::from(compacts));
        let first = sent_messages(&requests)[0]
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
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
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
            texts(&sent_messages(&requests)[0]),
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
    fn model_preparation(&self) -> Option<BoxFuture<'_, Result<&PreparedProvider, AgentError>>> {
        Some(Box::pin(async { Ok(&self.prepared) }))
    }

    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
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
        let prepared = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = prepared.requests.clone();
        let provider = Arc::new(PreparingProvider {
            prepared: PreparedProvider {
                model: compacting_model(),
                provider: prepared,
            },
        });
        let (mut agent, events) = make_agent(provider, &mut history);
        let strategy = ScriptedStrategy::install(&agent.registry);
        agent.context_size =
            estimate_message_tokens(agent.history.as_slice(), &agent.model.image_limits);
        assert!(
            !agent.over_threshold(),
            "under the configured model's window"
        );

        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        drop(agent);
        assert_eq!(strategy.calls.lock().unwrap().len(), 1);
        assert_eq!(
            sent_messages(&requests)[0][0].first_text_content(),
            Some(SCRIPTED_CHECKPOINT)
        );
        let events = drain_events(&events);
        let switched = events
            .iter()
            .position(|envelope| matches!(envelope.event, AgentEvent::ModelSwitched { .. }));
        let compacting = events
            .iter()
            .position(|envelope| matches!(envelope.event, AgentEvent::CompactionStarted { .. }));
        assert!(switched.is_some() && switched < compacting);
    });
}

#[test]
fn cancel_token_aborts_during_api_call() {
    smol::block_on(async {
        let (trigger, cancel) = CancelToken::new();
        trigger.cancel();

        let mut history = History::new(Vec::new());
        let (agent, event_rx) = make_agent(Arc::new(StubStreamProvider::default()), &mut history);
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
        let probe = Arc::new(ConversationProbe {
            cancel_first: Mutex::new(Some(trigger)),
            deliver_before_cancel: delivered,
            conversations: Arc::clone(&conversations),
            ended: ended_tx,
        });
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

        let probe = Arc::new(ConversationProbe {
            cancel_first: Mutex::new(None),
            deliver_before_cancel: false,
            conversations: Arc::clone(&conversations),
            ended: flume::unbounded().0,
        });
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

#[test]
fn a_request_carries_the_admitted_working_directory() {
    smol::block_on(async {
        let conversations = Arc::new(Mutex::new(Vec::new()));
        let mut history = History::new(Vec::new());
        let probe = Arc::new(ConversationProbe {
            cancel_first: Mutex::new(None),
            deliver_before_cancel: false,
            conversations: Arc::clone(&conversations),
            ended: flume::unbounded().0,
        });
        let (mut agent, _events) = make_agent(probe, &mut history);
        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        let conversations = conversations.lock().unwrap();
        let [(invocation, _)] = &conversations[..] else {
            panic!("expected one request, got {}", conversations.len());
        };
        assert_eq!(invocation.cwd.as_deref(), Some(TEST_CWD));
    });
}

#[test_case(false, false, None ; "undelivered_first_request_stays_unsent")]
#[test_case(false, true, Some(1) ; "delivered_failure_records_the_request")]
#[test_case(true, false, Some(1) ; "undelivered_later_request_keeps_the_last_sent")]
#[test_case(true, true, Some(2) ; "delivered_later_request_records_its_length")]
fn failed_turn_records_only_a_delivered_request(prior: bool, delivered: bool, sent: Option<usize>) {
    smol::block_on(async {
        let mut history = History::new(Vec::new());
        if prior {
            history.push(Message::user("earlier".into()));
            history.mark_sent();
        }
        let provider = Arc::new(DeliveringProvider {
            marks: delivered,
            marked: None,
            release: None,
        });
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
        let mirror: SharedMessages = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
        let mut history = History::new(Vec::new()).with_mirror(Arc::clone(&mirror));
        let (marked_tx, marked_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let provider = Arc::new(DeliveringProvider {
            marks: true,
            marked: Some(marked_tx),
            release: Some(release_rx),
        });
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
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let captured = provider.requests.clone();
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
        let captured = sent_messages(&captured);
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
        let provider = Arc::new(StubStreamProvider {
            delta: Some(PARTIAL),
            ..Default::default()
        });
        let mirror: SharedMessages = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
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
        let provider = Arc::new(StubStreamProvider {
            delta: Some(PARTIAL),
            cancel_after_delta: Mutex::new(Some(trigger)),
            ..Default::default()
        });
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
        let provider = Arc::new(StubStreamProvider {
            delta: Some(PARTIAL),
            fail: Some((529, Some(RetryKind::Transient))),
            ..Default::default()
        });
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
            history.as_slice().iter().all(|m| !m
                .content
                .iter()
                .any(|b| matches!(b, ContentBlock::Text { text } if text.contains(PARTIAL)))),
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
        let (mut agent, event_rx) = make_agent(MockProvider::replying(responses), &mut history);
        let _ = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        drop(agent);
        let events = drain_events(&event_rx);

        assert!(has_event(&events, |e| matches!(
            e,
            AgentEvent::ToolDone(done) if done.is_error && done.call.id == expected_error_id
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
        let (mut agent, event_rx) = make_agent(MockProvider::replying(responses), &mut history);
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

/// [`HOST_TEXTS`] but the text of {missing}, as when no plugin gives it.
fn texts_without(missing: TextId) -> Arc<ResolvedSlots> {
    let mut slots = ResolvedSlots::default();
    for (id, text) in HOST_TEXTS.into_iter().filter(|(id, _)| *id != missing) {
        slots.set_text(id, Arc::from(text));
    }
    Arc::new(slots)
}

/// Without its text the host neither nudges nor asks to go on: the turn
/// ends as when those chances are spent.
#[test_case(
    TextId::EmptyResponse,
    vec![tool_call_response("glob", "t1"), empty_response()],
    2
    ; "no_nudge_without_its_text"
)]
#[test_case(
    TextId::OutputLimit,
    vec![text_response(StopReason::MaxTokens)],
    1
    ; "no_continuation_without_its_text"
)]
fn recovery_needs_its_text(
    missing: TextId,
    responses: Vec<StreamResponse>,
    expected_requests: usize,
) {
    smol::block_on(async {
        let provider = MockProvider::replying(responses);
        let requests = provider.requests.clone();
        let mut history = History::new(Vec::new());
        let (mut agent, event_rx) = make_agent(provider, &mut history);
        agent.prompt_slots = texts_without(missing);
        let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        drop(agent);
        assert!(
            matches!(outcome, TurnOutcome::Completed { .. }),
            "{outcome:?}"
        );
        assert_eq!(requests.len(), expected_requests);
        assert!(!has_event(&drain_events(&event_rx), |e| matches!(
            e,
            AgentEvent::Nudge
        )));
        assert!(
            history
                .as_slice()
                .iter()
                .all(|message| !message.is_synthetic())
        );
    });
}

const INTERRUPT_MESSAGE: &str = "stop and fix the test";
const WRAPPED_WITH_NOTE: &str = "<user-interrupt>\nThe user sent a new message while you were working. Address it and continue.\n\nstop and fix the test\n</user-interrupt>";
const WRAPPED_BARE: &str = "<user-interrupt>\nstop and fix the test\n</user-interrupt>";

#[test_case(Some(INTERRUPT_TEXT), WRAPPED_WITH_NOTE ; "with_note")]
#[test_case(None, WRAPPED_BARE ; "without_note")]
fn interrupt_is_wrapped_with_the_plugin_note(note: Option<&str>, expected: &str) {
    assert_eq!(wrap_interrupt(note, INTERRUPT_MESSAGE), expected);
}

#[test_case(true, Some(COMPACTION_CONTINUE_TEXT) ; "with_text")]
#[test_case(false, None ; "without_text")]
fn in_turn_compaction_carries_the_plugin_text(with_text: bool, expected: Option<&str>) {
    let mut history = History::new(Vec::new());
    let (mut agent, _event_rx) = make_agent(MockProvider::replying(Vec::new()), &mut history);
    if !with_text {
        agent.prompt_slots = texts_without(TextId::CompactionContinue);
    }
    assert_eq!(
        agent.in_turn(),
        CompactionMode::InTurn(expected.map(String::from))
    );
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
        let (mut agent, event_rx) = make_agent(MockProvider::replying(responses), &mut history);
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
    let (mut agent, _event_rx) = make_agent(MockProvider::replying(Vec::new()), &mut history);
    let definitions = serde_json::json!([{ "name": "read", "description": "pinned description" }]);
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
    let (mut agent, _event_rx) = make_agent(MockProvider::replying(Vec::new()), &mut history);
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
fn missing_custom_mode_fails_closed() {
    let mut history = History::new(Vec::new());
    let (mut agent, _rx) = make_agent(MockProvider::replying(vec![]), &mut history);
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
    let provider = Arc::new(MutatingModeProvider {
        modes: Arc::clone(&modes),
        advertised: Arc::clone(&advertised),
    });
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
    let (mut agent, _rx) = make_agent(MockProvider::replying(vec![]), &mut history);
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
        .search_tools(
            &crate::tools::ToolFilter::All,
            "probe",
            crate::tools::CallOrigin::Model,
        )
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
    let (mut agent, _rx) = make_agent(MockProvider::replying(vec![]), &mut history);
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
        .search_tools(
            &crate::tools::ToolFilter::All,
            "probe",
            crate::tools::CallOrigin::Model,
        )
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

const PARTIAL_REPLY: &str = "partial reply";
const CANCELLING_TOOL: &str = "cancelling_tool";
const SWITCHED_MODEL: &str = "claude-opus-4-20250514";
const PLUGIN_NOTE: &str = "a note a plugin left";

/// How the turn whose request goes out again ended.
#[derive(Clone, Copy)]
enum LastTurn {
    Completed,
    Failed,
    CancelledMidReply,
    CompletedAfterTools,
    CancelledMidTools,
}

/// Runs a turn that ends like {last} on {history}, and returns the end of
/// its last request.
async fn run_last_turn(history: &mut History, last: LastTurn) -> MakimaId {
    run_last_turn_with(history, last, None).await
}

/// [`run_last_turn`], whose tool leaves a note in {mailbox} as it runs.
async fn run_last_turn_with(
    history: &mut History,
    last: LastTurn,
    mailbox: Option<SessionMailbox>,
) -> MakimaId {
    let (trigger, cancel) = CancelToken::new();
    let trigger = Mutex::new(Some(trigger));
    let reply = || text_response(StopReason::EndTurn);
    let provider: Arc<dyn Provider> = match last {
        LastTurn::Completed => MockProvider::replying(vec![reply()]),
        LastTurn::Failed => MockProvider::new(vec![Err(api_error(400, None))]),
        LastTurn::CancelledMidReply => Arc::new(StubStreamProvider {
            delta: Some(PARTIAL_REPLY),
            cancel_after_delta: Mutex::new(trigger.lock().unwrap().take()),
            ..Default::default()
        }),
        LastTurn::CompletedAfterTools => {
            MockProvider::replying(vec![tool_call_response("glob", "t1"), reply()])
        }
        LastTurn::CancelledMidTools => {
            MockProvider::replying(vec![tool_call_response(CANCELLING_TOOL, "t1")])
        }
    };
    let (mut agent, _events) = make_agent(provider, history);
    agent.mailbox = mailbox.clone();
    let stopped_by_user = crate::tools::local_tool(ToolAudience::MODEL, move |_, _| {
        if let Some(mailbox) = &mailbox {
            mailbox.push(PLUGIN_NOTE.into(), false);
        }
        trigger.lock().unwrap().take().unwrap().cancel();
        Box::pin(async { Ok("ran".into()) })
    });
    let mut agent = agent
        .with_cancel(cancel)
        .with_local_tools(Arc::new(HashMap::from([(
            CANCELLING_TOOL.into(),
            stopped_by_user,
        )])));
    agent.tools = RequestTools::assembled(
        serde_json::json!([{"name": CANCELLING_TOOL, "description": "fixture", "input_schema": {"type": "object"}}]),
        &agent.config,
        &agent.model,
    );
    let outcome = run_admitted(&mut agent, TurnId::generate(), default_input()).await;
    let cancelled = matches!(
        last,
        LastTurn::CancelledMidReply | LastTurn::CancelledMidTools
    );
    assert_eq!(matches!(outcome, TurnOutcome::Cancelled { .. }), cancelled);
    outcome.request_end().unwrap()
}

fn resend(end: MakimaId) -> AgentInput {
    AgentInput {
        resend: Some(end),
        ..AgentInput::new(String::new(), Vec::new())
    }
}

/// A resend sends the {sent} messages of the last request and nothing that
/// came after them, to the model and with the options the agent has now.
/// Tool rounds that finished are part of that request; one that a cancel
/// cut short is not.
#[test_case(LastTurn::Completed, 1 ; "completed")]
#[test_case(LastTurn::Failed, 1 ; "failed")]
#[test_case(LastTurn::CancelledMidReply, 1 ; "cancelled_mid_reply")]
#[test_case(LastTurn::CompletedAfterTools, 3 ; "completed_after_tools")]
#[test_case(LastTurn::CancelledMidTools, 1 ; "cancelled_mid_tools")]
fn a_resend_repeats_the_last_request(last: LastTurn, sent: usize) {
    smol::block_on(async {
        let mut history = History::new(Vec::new());
        let end = run_last_turn(&mut history, last).await;
        let before = history.snapshot().clone();
        assert_eq!(before.ids[sent - 1], end);

        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
        let (mut agent, events) = make_agent(provider, &mut history);
        agent.model = Arc::new(Model::from_id(ModelId::new("anthropic", SWITCHED_MODEL)));
        agent.opts.thinking = ThinkingConfig::Budget(TEST_THINKING_BUDGET);
        let outcome = run_admitted(&mut agent, TurnId::generate(), resend(end)).await;
        drop(agent);

        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        assert_eq!(outcome.request_end(), Some(end));
        let requests: Vec<_> = requests.drain().collect();
        let [request] = &requests[..] else {
            panic!("expected one request, got {}", requests.len());
        };
        assert_eq!(request.messages, before.messages[..sent]);
        assert!(request.model.ends_with(SWITCHED_MODEL));
        assert_eq!(
            request.options.thinking,
            ThinkingConfig::Budget(TEST_THINKING_BUDGET)
        );
        assert_eq!(history.snapshot().ids[..sent], before.ids[..sent]);
        assert_eq!(history.len(), sent + 1);
        let shown = events.drain().find_map(|envelope| match envelope.event {
            AgentEvent::HistoryRewound { history, .. } => Some(history),
            _ => None,
        });
        assert_eq!(shown.unwrap().messages[..], before.messages[..sent]);
    });
}

/// A resend that cannot start its request costs neither the answer it
/// would replace nor the next try.
#[test_case(None ; "model_not_prepared")]
#[test_case(Some(AgentError::Config { message: "no such prompt".into() }) ; "setup_failed")]
#[test_case(Some(AgentError::Cancelled) ; "cancelled_while_it_waits_for_mcp_servers")]
fn a_resend_that_cannot_start_keeps_the_answer(setup_error: Option<AgentError>) {
    smol::block_on(async {
        let mut history = History::new(Vec::new());
        let end = run_last_turn(&mut history, LastTurn::Completed).await;
        let answered = history.snapshot().clone();
        let provider = Arc::new(FlakyPreparation {
            inner: MockProvider::replying(vec![text_response(StopReason::EndTurn)]),
            failed: AtomicBool::new(setup_error.is_some()),
        });
        let (agent, _events) = make_agent(provider, &mut history);
        let mut agent = agent.with_setup_error(setup_error);

        let stopped = run_admitted(&mut agent, TurnId::generate(), resend(end)).await;
        assert!(!matches!(stopped, TurnOutcome::Completed { .. }));
        assert_eq!(stopped.request_end(), Some(end));
        assert_eq!(agent.history.snapshot().ids, answered.ids);

        let retried = run_admitted(&mut agent, TurnId::generate(), resend(end)).await;
        assert!(matches!(retried, TurnOutcome::Completed { .. }));
        assert_eq!(agent.history.len(), answered.ids.len());
        assert_ne!(agent.history.snapshot().ids, answered.ids);
    });
}

/// What ends a resend before its request is answered.
#[derive(Clone, Copy)]
enum FailedResend {
    Refused,
    MidReply,
    AfterCompaction,
    InCompaction,
}

/// The history the journal would restore after a crash now.
fn saved_ids(journal: &SessionJournal, agent: AgentId) -> Vec<MakimaId> {
    journal.snapshot().histories[&agent].ids.to_vec()
}

/// A resend that fails before its request is answered gives back the answer
/// it was to replace, to the history, the journal and the frontend alike.
/// The request can then be sent again, and only its answer takes the place.
#[test_case(FailedResend::Refused ; "refused")]
#[test_case(FailedResend::MidReply ; "mid_reply")]
#[test_case(FailedResend::AfterCompaction ; "after_a_compaction")]
#[test_case(FailedResend::InCompaction ; "in_its_compaction")]
fn a_failed_resend_gives_the_old_answer_back(failed: FailedResend) {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let owner = AgentId::generate();
        let mut history = History::new(vec![
            Message::user("question".into()),
            reply_text("x".repeat(OVER_THRESHOLD_CHARS)),
        ])
        .with_journal(owner, Arc::clone(&journal));
        let end = run_last_turn(&mut history, LastTurn::Completed).await;
        let answered = history.snapshot().ids.to_vec();
        let conversation = history.conversation_id().clone();

        let refusal = Some((400, None));
        let provider: Arc<dyn Provider> = Arc::new(StubStreamProvider {
            delta: matches!(failed, FailedResend::MidReply).then_some(PARTIAL_REPLY),
            fail: refusal,
            ..Default::default()
        });
        let (mut agent, events) = make_agent(provider, &mut history);
        if matches!(
            failed,
            FailedResend::AfterCompaction | FailedResend::InCompaction
        ) {
            agent.model = Arc::new(compacting_model());
        }
        match failed {
            FailedResend::InCompaction => agent
                .registry
                .set_compaction_strategy(ScriptedStrategy::new(Script::Raise("no".into()))),
            _ => drop(ScriptedStrategy::install(&agent.registry)),
        }
        let outcome = run_admitted(&mut agent, TurnId::generate(), resend(end)).await;
        drop(agent);

        assert!(matches!(outcome, TurnOutcome::Failed { .. }));
        assert_eq!(outcome.request_end(), Some(end));
        assert_eq!(history.snapshot().ids[..], answered);
        assert_eq!(saved_ids(&journal, owner), answered);
        assert_ne!(history.conversation_id(), &conversation);
        let shown: Vec<_> = events
            .drain()
            .filter_map(|envelope| match envelope.event {
                AgentEvent::HistoryRewound { history, .. } => Some(history.ids.to_vec()),
                _ => None,
            })
            .collect();
        assert_eq!(shown, [answered[..3].to_vec(), answered.clone()]);

        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let (mut agent, _events) = make_agent(provider, &mut history);
        let retried = run_admitted(&mut agent, TurnId::generate(), resend(end)).await;
        drop(agent);
        assert!(matches!(retried, TurnOutcome::Completed { .. }));
        let replaced = history.snapshot().ids.to_vec();
        assert_eq!(replaced[..3], answered[..3]);
        assert_eq!(replaced.len(), answered.len());
        assert_ne!(replaced[3], answered[3]);
        assert_eq!(saved_ids(&journal, owner), replaced);
    });
}

/// The journal keeps the old answer until the new one can replace it, so a
/// crash in between loses neither, and a provider that is asked again after
/// its first error costs nothing either.
#[test]
fn a_resend_saves_its_cut_with_the_new_answer() {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let owner = AgentId::generate();
        let mut history = History::new(Vec::new()).with_journal(owner, Arc::clone(&journal));
        let end = run_last_turn(&mut history, LastTurn::Completed).await;
        let answered = history.snapshot().ids.to_vec();

        let provider = Arc::new(SavedHistoryProbe {
            journal: Arc::clone(&journal),
            owner,
            attempts: Mutex::default(),
        });
        let (mut agent, _events) = make_agent(dyn_probe(&provider), &mut history);
        agent.timeouts.retry = RetryPolicy {
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            ..Default::default()
        };
        let outcome = run_admitted(&mut agent, TurnId::generate(), resend(end)).await;
        drop(agent);
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        assert_eq!(
            *provider.attempts.lock().unwrap(),
            [answered.clone(), answered.clone()]
        );
        let replaced = history.snapshot().ids.to_vec();
        assert_eq!(replaced[..1], answered[..1]);
        assert_ne!(replaced[1], answered[1]);
        assert_eq!(saved_ids(&journal, owner), replaced);
    });
}

fn dyn_probe(provider: &Arc<SavedHistoryProbe>) -> Arc<dyn Provider> {
    Arc::clone(provider) as Arc<dyn Provider>
}

/// Notes what the journal holds at each request. The first one breaks off
/// with an error the host retries, the second one gets an answer.
struct SavedHistoryProbe {
    journal: Arc<SessionJournal>,
    owner: AgentId,
    attempts: Mutex<Vec<Vec<MakimaId>>>,
}

impl Provider for SavedHistoryProbe {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        ptx: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            assert!(delivery.mark());
            ptx.send(ProviderEvent::TextDelta {
                text: PARTIAL_REPLY.into(),
            })
            .unwrap();
            let saved = saved_ids(&self.journal, self.owner);
            let mut attempts = self.attempts.lock().unwrap();
            attempts.push(saved);
            match attempts.len() {
                1 => Err(api_error(529, Some(RetryKind::Transient))),
                _ => Ok(text_response(StopReason::EndTurn)),
            }
        })
    }
}

/// A cut that no store can save is refused before a request goes out, and
/// costs nothing. A text counts with the escapes the writer counts. Images do
/// not, as the writer shrinks them to fit.
#[test_case("x", 1, false ; "text")]
#[test_case("\"", 4, false ; "quotes")]
#[test_case("x", 1, true ; "image")]
fn a_resend_too_large_to_save_is_refused(unit: &str, escaped: usize, image: bool) {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let owner = AgentId::generate();
        let large = unit.repeat(MAX_RECORD_BYTES / escaped);
        let question = if image {
            let source = ImageSource::new(ImageMediaType::Png, large.into());
            Message::user_with_images("question".into(), vec![source])
        } else {
            Message::user(large)
        };
        let mut history = History::new(vec![question, reply_text("answer".into())])
            .with_journal(owner, Arc::clone(&journal));
        let end = run_last_turn(&mut history, LastTurn::Failed).await;
        history.push(reply_text("old answer".into()));
        let answered = history.snapshot().ids.to_vec();

        let provider = MockProvider::repeating(|| text_response(StopReason::EndTurn));
        let requests = provider.requests.clone();
        let (mut agent, _events) = make_agent(provider, &mut history);
        agent.config.auto_compact = false;
        let outcome = run_admitted(&mut agent, TurnId::generate(), resend(end)).await;
        drop(agent);
        if image {
            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            assert_eq!(requests.len(), 1);
            return;
        }
        assert!(
            matches!(&outcome, TurnOutcome::Failed { failure, .. } if failure.user_message.contains(RESEND_TOO_LARGE)),
            "{outcome:?}"
        );
        assert!(requests.is_empty());
        assert_eq!(history.snapshot().ids[..], answered);
        assert_eq!(saved_ids(&journal, owner), answered);
    });
}

/// A resend can wait behind a held input while a compaction takes its request
/// away. Nothing is left to repeat then, so no request goes out.
#[test]
fn a_resend_whose_request_is_gone_is_refused() {
    smol::block_on(async {
        let mut history = History::new(vec![
            Message::user("question".into()),
            reply_text("answer".into()),
        ]);
        let before = history.snapshot().ids.to_vec();
        let provider = MockProvider::repeating(|| text_response(StopReason::EndTurn));
        let requests = provider.requests.clone();
        let (mut agent, _events) = make_agent(provider, &mut history);

        let gone = resend(MakimaId::generate());
        let outcome = run_admitted(&mut agent, TurnId::generate(), gone).await;
        drop(agent);

        let refusal = ActorError::RequestGone.to_string();
        assert!(
            matches!(&outcome, TurnOutcome::Failed { failure, .. } if failure.user_message.contains(&refusal)),
            "{outcome:?}"
        );
        assert!(requests.is_empty());
        assert_eq!(history.snapshot().ids[..], before);
    });
}

/// When a resend is cancelled after its model is ready.
#[derive(Clone, Copy)]
enum CancelledResend {
    InCompaction,
    BeforeItsReply,
    MidReply,
}

/// A cancelled resend is an attempt that takes the place of the old answer:
/// what it streamed and the marker of the cancel follow the request.
#[test_case(CancelledResend::InCompaction, &[CANCEL_MARKER] ; "in_its_compaction")]
#[test_case(CancelledResend::BeforeItsReply, &[CANCEL_MARKER] ; "before_its_reply")]
#[test_case(CancelledResend::MidReply, &[PARTIAL_REPLY, CANCEL_MARKER] ; "mid_reply")]
fn a_cancelled_resend_takes_the_place_of_the_old_answer(
    cancelled: CancelledResend,
    follows: &[&str],
) {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let owner = AgentId::generate();
        let mut history = History::new(vec![
            Message::user("question".into()),
            reply_text("x".repeat(OVER_THRESHOLD_CHARS)),
        ])
        .with_journal(owner, Arc::clone(&journal));
        let end = run_last_turn(&mut history, LastTurn::Completed).await;
        let answered = history.snapshot().ids.to_vec();

        let (trigger, cancel) = CancelToken::new();
        let compacts = matches!(cancelled, CancelledResend::InCompaction);
        let (trigger, stopped) = (Some(trigger), Mutex::default());
        let provider = Arc::new(StubStreamProvider {
            delta: matches!(cancelled, CancelledResend::MidReply).then_some(PARTIAL_REPLY),
            cancel_after_delta: stopped,
            ..Default::default()
        });
        let (agent, _events) = make_agent(Arc::clone(&provider) as Arc<dyn Provider>, &mut history);
        let mut agent = agent.with_cancel(cancel);
        let outcome = if compacts {
            agent.model = Arc::new(compacting_model());
            let (entered, compacting) = flume::unbounded();
            let (_release, released) = flume::unbounded();
            agent
                .registry
                .set_compaction_strategy(ScriptedStrategy::new(Script::RaiseWhenReleased(
                    entered,
                    released,
                    String::new(),
                )));
            let cancel = async {
                compacting.recv_async().await.unwrap();
                trigger.unwrap().cancel();
            };
            futures_lite::future::zip(
                run_admitted(&mut agent, TurnId::generate(), resend(end)),
                cancel,
            )
            .await
            .0
        } else {
            *provider.cancel_after_delta.lock().unwrap() = trigger;
            run_admitted(&mut agent, TurnId::generate(), resend(end)).await
        };
        drop(agent);

        assert!(matches!(outcome, TurnOutcome::Cancelled { .. }));
        assert_eq!(outcome.request_end(), Some(end));
        assert_eq!(history.snapshot().ids[..3], answered[..3]);
        assert_eq!(saved_ids(&journal, owner), history.snapshot().ids[..]);
        let after = texts(&history.as_slice()[3..]);
        assert_eq!(after.len(), follows.len(), "{after:?}");
        assert!(
            after
                .iter()
                .zip(follows)
                .all(|(text, expected)| text.starts_with(expected)),
            "{after:?}"
        );
    });
}

/// A note a plugin leaves during a tool round that a cancel cuts short waits
/// for the next turn with a message, also when a resend drops that round.
#[test_case(false ; "message_next")]
#[test_case(true ; "resend_next")]
fn a_note_in_a_cancelled_round_reaches_the_model(resent: bool) {
    smol::block_on(async {
        let mut history = History::new(Vec::new());
        let mailbox = SessionMailbox::new(MakimaId::generate());
        let end = run_last_turn_with(
            &mut history,
            LastTurn::CancelledMidTools,
            Some(mailbox.clone()),
        )
        .await;

        let provider = MockProvider::repeating(|| text_response(StopReason::EndTurn));
        let requests = provider.requests.clone();
        let (mut agent, _events) = make_agent(provider, &mut history);
        agent.mailbox = Some(mailbox);
        if resent {
            run_admitted(&mut agent, TurnId::generate(), resend(end)).await;
        }
        run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        let request = sent_messages(&requests).pop().unwrap();
        let sent = texts(&request);
        assert_eq!(
            sent.iter().filter(|text| **text == PLUGIN_NOTE).count(),
            1,
            "{sent:?}"
        );
    });
}

/// What the user typed and a plugin noted since the last request stays out
/// of the repeated one, and reaches the model with the one after it.
#[test]
fn waiting_input_joins_the_second_request_of_a_resend() {
    smol::block_on(async {
        let mut history = History::new(Vec::new());
        let end = run_last_turn(&mut history, LastTurn::Completed).await;
        let mailbox = SessionMailbox::new(MakimaId::generate());
        mailbox.push(PLUGIN_NOTE.into(), false);
        let mut typed = default_input();
        typed.message = STEERING_MESSAGE.into();
        let provider = MockProvider::replying(vec![
            tool_call_response("glob", "t1"),
            text_response(StopReason::EndTurn),
        ]);
        let requests = provider.requests.clone();
        let (agent, _events) = make_agent(provider, &mut history);
        let mut agent = agent.with_turn_inbox(Some(Arc::new(FinishRaceInbox {
            pending: Mutex::new(vec![typed]),
            inject_on_finish: Mutex::default(),
            submitted: Mutex::default(),
        })));
        agent.mailbox = Some(mailbox);
        let outcome = run_admitted(&mut agent, TurnId::generate(), resend(end)).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));

        let requests = sent_messages(&requests);
        let [repeated, next] = &requests[..] else {
            panic!("expected two requests, got {}", requests.len());
        };
        assert_eq!(texts(repeated), [default_input().message]);
        let next = texts(next).join("\n");
        assert!(next.contains(PLUGIN_NOTE) && next.contains(STEERING_MESSAGE));
    });
}

/// A transcript too long for the model it now goes to is compacted first,
/// without the answer the resend drops. The last {kept} messages, which no
/// model has answered, follow the checkpoint whole.
#[test_case(LastTurn::Completed, 1 ; "ends_with_a_prompt")]
#[test_case(LastTurn::CompletedAfterTools, 0 ; "ends_with_a_tool_round")]
fn a_resend_compacts_what_its_model_cannot_take(last: LastTurn, kept: usize) {
    smol::block_on(async {
        let mut history = History::new(vec![
            Message::user("question".into()),
            reply_text("x".repeat(OVER_THRESHOLD_CHARS)),
        ]);
        let end = run_last_turn(&mut history, last).await;
        let answered = Arc::clone(&history.snapshot().messages);
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
        let (mut agent, _events) = make_agent(provider, &mut history);
        agent.model = Arc::new(compacting_model());
        let strategy = ScriptedStrategy::install(&agent.registry);
        let outcome = run_admitted(&mut agent, TurnId::generate(), resend(end)).await;
        drop(agent);

        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        let repeated = &answered[..answered.len() - 1];
        let (compacted, unanswered) = repeated.split_at(repeated.len() - kept);
        assert_eq!(strategy.histories.lock().unwrap()[0][..], *compacted);
        let request = sent_messages(&requests).pop().unwrap();
        let [checkpoint, go_on, rest @ ..] = &request[..] else {
            panic!("expected a checkpoint and a prompt: {request:?}");
        };
        assert_eq!(checkpoint.first_text_content(), Some(SCRIPTED_CHECKPOINT));
        assert!(
            go_on
                .first_text_content()
                .is_some_and(|text| text.starts_with(COMPACTION_CONTINUE_TEXT))
        );
        assert_eq!(rest, unanswered);
        assert_eq!(
            outcome.request_end(),
            Some(history.snapshot().ids[request.len() - 1])
        );
    });
}
/// Runs {turn} up to its answer. The next run of the same turn is the one
/// that goes on after a restart came before the result was saved.
async fn answer_before_restart(
    history: &mut History,
    turn: TurnId,
    reply: StreamResponse,
) -> TurnOutcome {
    let (mut agent, _events) = make_agent(MockProvider::replying(vec![reply]), history);
    run_admitted(&mut agent, turn, default_input()).await
}

fn continued_input() -> AgentInput {
    AgentInput::new(String::new(), Vec::new())
}

fn journaled_history() -> History {
    History::new(Vec::new()).with_journal(AgentId::generate(), Arc::default())
}

/// A turn whose answer is saved has nothing left to ask, however often it is
/// interrupted. The compaction that a long answer calls for and a note a
/// plugin left wait for the next request, as they do without a restart.
#[test_case(long_reply_to_small_request ; "over_the_compaction_threshold")]
#[test_case(empty_response ; "without_text")]
fn a_continued_turn_ends_with_its_saved_answer(reply: fn() -> StreamResponse) {
    const RESTARTS: usize = 2;
    smol::block_on(async {
        let mut history = journaled_history();
        let turn = TurnId::generate();
        let interrupted = answer_before_restart(&mut history, turn, reply()).await;
        let answered = history.snapshot().ids.to_vec();
        for _ in 0..RESTARTS {
            let provider = MockProvider::replying(Vec::new());
            let requests = provider.requests.clone();
            let ticket = crate::TurnTicket::new(turn, crate::actor::ActorIdentity::default());
            let mailbox = SessionMailbox::new(MakimaId::generate());
            mailbox.push(PLUGIN_NOTE.into(), false);
            let (mut agent, _events) = make_agent(provider, &mut history);
            agent.event_tx = agent.event_tx.with_output(ticket.output());
            agent.model = Arc::new(compacting_model());
            agent.mailbox = Some(mailbox.clone());
            let strategy = ScriptedStrategy::install(&agent.registry);
            let outcome = run_admitted(&mut agent, turn, continued_input()).await;
            drop(agent);

            assert!(matches!(
                outcome,
                TurnOutcome::Completed {
                    reason: DoneReason::EndTurn,
                    ..
                }
            ));
            assert!(requests.is_empty());
            assert!(strategy.calls.lock().unwrap().is_empty());
            assert_eq!(history.snapshot().ids[..], answered);
            assert_eq!(outcome.request_end(), interrupted.request_end());
            assert_ne!(outcome.context_size(), 0);
            assert_eq!(mailbox.drain().len(), 1);
            ticket.resolve(outcome);
            assert_eq!(
                ticket.peek_result().unwrap().text,
                reply().message.first_text_content().unwrap_or_default()
            );
        }
    });
}

/// An MCP prompt can end with an assistant message. That one is a part of the
/// request and not its answer, so a restart before the answer still asks, and
/// a resend repeats it too.
#[test]
fn a_prompt_that_ends_with_a_reply_is_not_an_answer() {
    smol::block_on(async {
        let mut history = journaled_history();
        answer_before_restart(
            &mut history,
            TurnId::generate(),
            text_response(StopReason::EndTurn),
        )
        .await;
        let turn = TurnId::generate();
        let prompt = AgentInput {
            preamble: vec![
                Message::user(NEXT_INPUT.into()),
                reply_text(PARTIAL_REPLY.into()),
            ],
            ..continued_input()
        };
        let refusing = MockProvider::new(vec![Err(api_error(400, None))]);
        let (mut agent, _events) = make_agent(refusing, &mut history);
        let interrupted = run_admitted(&mut agent, turn, prompt).await;
        drop(agent);
        let asked = history.snapshot().ids.last().copied();
        assert_eq!(interrupted.request_end(), asked);

        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let requests = provider.requests.clone();
        let (mut agent, _events) = make_agent(provider, &mut history);
        let outcome = run_admitted(&mut agent, turn, continued_input()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        assert_eq!(requests.len(), 1);
        assert_eq!(outcome.request_end(), asked);
    });
}

#[derive(Clone, Copy)]
enum AfterAnswer {
    LateReport,
    RequiredOutput,
    JoinedInput,
    InputAtTheEnd,
}

impl AfterAnswer {
    fn follow<'h>(self, agent: Agent<'h>) -> Agent<'h> {
        match self {
            Self::LateReport => agent.with_turn_inbox(Some(Arc::new(LateReportInbox::new(true)))),
            Self::RequiredOutput => {
                let asked = AtomicBool::new(false);
                agent.with_completion_check(Arc::new(move || {
                    Ok((!asked.swap(true, Ordering::SeqCst)).then(|| RESTATE.to_owned()))
                }))
            }
            Self::JoinedInput => {
                let mut joined = default_input();
                joined.message = STEERING_MESSAGE.into();
                agent.with_turn_inbox(Some(Arc::new(FinishRaceInbox {
                    pending: Mutex::new(vec![joined]),
                    inject_on_finish: Mutex::default(),
                    submitted: Mutex::default(),
                })))
            }
            Self::InputAtTheEnd => agent.with_turn_inbox(Some(Arc::new(FinishRaceInbox {
                pending: Mutex::default(),
                inject_on_finish: Mutex::new(true),
                submitted: Mutex::default(),
            }))),
        }
    }
}

/// What can follow an answer still does after a restart. The request that it
/// leads to ends with a message for the model to answer, and compacts first
/// when the saved answer is over the threshold of the model that the provider
/// prepared for it.
#[test_case(AfterAnswer::LateReport, LATE_REPORT ; "late_report")]
#[test_case(AfterAnswer::RequiredOutput, RESTATE ; "required_output")]
#[test_case(AfterAnswer::JoinedInput, STEERING_MESSAGE ; "joined_input")]
#[test_case(AfterAnswer::InputAtTheEnd, STEERING_MESSAGE ; "input_at_the_end")]
fn a_continued_turn_goes_on_from_its_saved_answer(after: AfterAnswer, expected: &str) {
    smol::block_on(async {
        for compacts in [false, true] {
            let mut history = journaled_history();
            let turn = TurnId::generate();
            answer_before_restart(&mut history, turn, long_reply_to_small_request()).await;
            let answered = history.as_slice().to_vec();

            let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
            let requests = provider.requests.clone();
            let model = if compacts {
                compacting_model()
            } else {
                default_model()
            };
            let preparing = Arc::new(PreparingProvider {
                prepared: PreparedProvider { model, provider },
            });
            let (agent, _events) = make_agent(preparing, &mut history);
            let mut agent = after.follow(agent);
            let strategy = ScriptedStrategy::install(&agent.registry);
            let outcome = run_admitted(&mut agent, turn, continued_input()).await;
            drop(agent);

            assert!(matches!(outcome, TurnOutcome::Completed { .. }));
            assert_eq!(strategy.calls.lock().unwrap().len(), usize::from(compacts));
            let requests = sent_messages(&requests);
            let [request] = &requests[..] else {
                panic!("expected one request, got {}", requests.len());
            };
            let last = request.last().unwrap();
            assert_eq!(last.role, Role::User);
            assert!(last.first_text_content().unwrap().contains(expected));
            assert_eq!(request.starts_with(&answered), !compacts);
        }
    });
}

/// What a request needs and a restarted session does not have.
#[derive(Clone, Copy)]
enum Unready {
    Setup,
    Provider,
}

impl Unready {
    fn agent(
        self,
        history: &mut History,
    ) -> (
        Agent<'_>,
        flume::Receiver<Captured>,
        flume::Receiver<Envelope>,
    ) {
        let inner = MockProvider::replying(Vec::new());
        let requests = inner.requests.clone();
        let (agent, events) = match self {
            Self::Setup => make_agent(inner, history),
            Self::Provider => {
                let failed = AtomicBool::new(false);
                make_agent(Arc::new(FlakyPreparation { inner, failed }), history)
            }
        };
        let setup_error = matches!(self, Self::Setup).then(|| AgentError::Config {
            message: self.reason().into(),
        });
        (agent.with_setup_error(setup_error), requests, events)
    }

    fn reason(self) -> &'static str {
        match self {
            Self::Setup => PROVIDER_FAILED,
            Self::Provider => PREPARATION_FAILURE,
        }
    }
}

/// A saved answer needs no request, so nothing that only a request needs can
/// fail its turn.
#[test_case(Unready::Setup ; "setup_error")]
#[test_case(Unready::Provider ; "provider_not_ready")]
fn a_saved_answer_stands_when_no_request_can_be_sent(unready: Unready) {
    smol::block_on(async {
        let mut history = journaled_history();
        let turn = TurnId::generate();
        answer_before_restart(&mut history, turn, text_response(StopReason::EndTurn)).await;
        let answered = history.snapshot().ids.to_vec();
        let (mut agent, requests, _events) = unready.agent(&mut history);
        let outcome = run_admitted(&mut agent, turn, continued_input()).await;
        drop(agent);
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        assert!(requests.is_empty());
        assert_eq!(history.snapshot().ids[..], answered);
    });
}

/// When something follows the saved answer, the turn does need a request, and
/// fails with the reason why it cannot be sent. What the user sent meanwhile
/// goes to the history, as for every turn that fails before its request.
#[test_case(Unready::Setup, AfterAnswer::LateReport, 0 ; "setup_error_and_late_report")]
#[test_case(Unready::Setup, AfterAnswer::RequiredOutput, 0 ; "setup_error_and_required_output")]
#[test_case(Unready::Setup, AfterAnswer::JoinedInput, 1 ; "setup_error_and_joined_input")]
#[test_case(Unready::Setup, AfterAnswer::InputAtTheEnd, 1 ; "setup_error_and_input_at_the_end")]
#[test_case(Unready::Provider, AfterAnswer::LateReport, 0 ; "provider_not_ready_and_late_report")]
#[test_case(Unready::Provider, AfterAnswer::RequiredOutput, 0 ; "provider_not_ready_and_required_output")]
#[test_case(Unready::Provider, AfterAnswer::JoinedInput, 1 ; "provider_not_ready_and_joined_input")]
#[test_case(Unready::Provider, AfterAnswer::InputAtTheEnd, 1 ; "provider_not_ready_and_input_at_the_end")]
fn a_request_after_a_saved_answer_fails_when_it_cannot_be_sent(
    unready: Unready,
    after: AfterAnswer,
    kept: usize,
) {
    smol::block_on(async {
        let mut history = journaled_history();
        let turn = TurnId::generate();
        answer_before_restart(&mut history, turn, text_response(StopReason::EndTurn)).await;
        let answered = history.as_slice().to_vec();
        let (agent, requests, _events) = unready.agent(&mut history);
        let mut agent = after.follow(agent);
        let outcome = run_admitted(&mut agent, turn, continued_input()).await;
        drop(agent);
        let TurnOutcome::Failed { failure, .. } = outcome else {
            panic!("expected a failed turn, got {outcome:?}");
        };
        assert!(failure.diagnostic.contains(unready.reason()));
        assert!(requests.is_empty());
        let (before, added) = history.as_slice().split_at(answered.len());
        assert_eq!(before, answered);
        assert_eq!(added.len(), kept);
        assert!(
            texts(added)
                .iter()
                .all(|text| text.contains(STEERING_MESSAGE))
        );
    });
}

/// Children that never report. A message joins the turn as its wait begins.
struct EndlessWaitInbox {
    waiting: flume::Sender<()>,
    joined: FinishRaceInbox,
}

impl TurnInbox for EndlessWaitInbox {
    fn drain_instructions(&self) -> Vec<AgentInput> {
        self.joined.drain_instructions()
    }
    fn drain_presented_instructions(&self) -> Vec<(PendingSubmission, AgentInput)> {
        self.joined.drain_presented_instructions()
    }
    fn drain_completions(&self) -> Vec<Message> {
        Vec::new()
    }
    fn finish(&self) -> bool {
        self.joined.finish()
    }
    fn finish_instructions(&self) -> bool {
        self.joined.finish_instructions()
    }
    fn join_children(&self) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {
            self.joined.pending.lock().unwrap().push(default_input());
            self.waiting.send(()).unwrap();
            future::pending().await
        })
    }
    fn instructions_submitted(&self) {
        self.joined.instructions_submitted();
    }
    fn has_unsubmitted_instructions(&self) -> bool {
        self.joined.has_unsubmitted_instructions()
    }
}

/// The model learns of a cancel during the wait for subagents, also when the
/// answer before it was saved by an earlier process. The cancel drops a message
/// that the turn had not taken yet.
#[test_case(false ; "same_process")]
#[test_case(true ; "after_a_restart")]
fn a_cancel_during_the_wait_leaves_its_marker(restarted: bool) {
    smol::block_on(async {
        let mut history = journaled_history();
        let turn = TurnId::generate();
        let input = if restarted {
            answer_before_restart(&mut history, turn, text_response(StopReason::EndTurn)).await;
            continued_input()
        } else {
            default_input()
        };
        let (waiting, waits) = flume::bounded(1);
        let (trigger, cancel) = CancelToken::new();
        let provider = MockProvider::replying(vec![text_response(StopReason::EndTurn)]);
        let (agent, _events) = make_agent(provider, &mut history);
        let mut agent = agent
            .with_turn_inbox(Some(Arc::new(EndlessWaitInbox {
                waiting,
                joined: FinishRaceInbox {
                    pending: Mutex::default(),
                    inject_on_finish: Mutex::default(),
                    submitted: Mutex::default(),
                },
            })))
            .with_cancel(cancel);
        let cancelled = async {
            waits.recv_async().await.unwrap();
            trigger.cancel();
        };
        let (outcome, ()) = future::zip(run_admitted(&mut agent, turn, input), cancelled).await;
        drop(agent);
        assert!(matches!(outcome, TurnOutcome::Cancelled { .. }));
        let [.., answer, marker] = history.as_slice() else {
            panic!("expected an answer and a marker");
        };
        assert_eq!(*answer, text_response(StopReason::EndTurn).message);
        assert_eq!(marker.first_text_content(), Some(CANCEL_MARKER));
    });
}

/// A crash must not leave a reply that the turn goes on from at the end of
/// the saved history, where it would pass for the answer. So the reply and
/// the prompt for the next one share a record, also when they take the place
/// of the answer that a resend drops.
#[test_case(vec![text_response(StopReason::MaxTokens)], false ; "cut_off_reply")]
#[test_case(vec![tool_call_response("glob", "t1"), empty_response()], false ; "empty_reply_after_tools")]
#[test_case(vec![text_response(StopReason::MaxTokens)], true ; "cut_off_reply_to_a_resend")]
fn a_reply_the_turn_goes_on_from_is_never_saved_alone(
    mut replies: Vec<StreamResponse>,
    resent: bool,
) {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let mut session = StoredSession::new(default_model().id, TEST_CWD);
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal.bind_writer(writer).unwrap();
        let mut history = History::new(Vec::new()).with_journal(root, Arc::clone(&journal));
        let mut finished = Vec::new();
        let input = if resent {
            let end = run_last_turn(&mut history, LastTurn::Completed).await;
            finished.extend(history.snapshot().ids.last().copied());
            resend(end)
        } else {
            default_input()
        };
        replies.push(text_response(StopReason::EndTurn));
        let (mut agent, _events) = make_agent(MockProvider::replying(replies), &mut history);
        let outcome = run_admitted(&mut agent, TurnId::generate(), input).await;
        drop(agent);
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        finished.extend(history.snapshot().ids.last().copied());

        journal.flush().await.unwrap();
        let records = stored_records(&*storage.store().unwrap(), &session, 0);
        let mut saved = String::new();
        for record in records {
            saved.push_str(&format!("{record}\n"));
            let crashed: StoredSession =
                load_jsonl(saved.as_bytes(), &storage.path().to_string_lossy()).unwrap();
            if let Some(last) = crashed.messages().last()
                && last.role == Role::Assistant
                && !last.has_tool_calls()
            {
                assert!(finished.contains(&crashed.last_message_id().unwrap()));
            }
        }
    });
}

#[test_case(0.0000474, "0.0000474" ; "below_a_hundredth_of_a_cent")]
#[test_case(0.00001, "0.0000100" ; "exact_power_of_ten")]
#[test_case(0.001234, "0.00123" ; "below_a_tenth_of_a_cent")]
#[test_case(2.0, "2.0000" ; "whole_dollars")]
#[test_case(0.0, "0.0000" ; "nothing")]
fn format_dollars_keeps_small_amounts_above_zero(amount: f64, expected: &str) {
    assert_eq!(format_dollars(amount), expected);
}

/// What one turn's setup gives the agent: its system prompt, the values it
/// was built from, and its tools.
struct TurnSetupValues<'a> {
    system: &'a str,
    frame: PromptFrame,
    tools: &'a [&'a str],
    hook: Option<crate::tools::test_support::ScriptedPreToolHook>,
}

fn prompt_frame(day: &str, cwd: &str, plan: bool, rules: &str, hint: &str) -> PromptFrame {
    let mut slots = with_test_template();
    slots.insert(
        TEST_TEMPLATE,
        HINT_SLOT,
        SlotEntry {
            plugin: HINT_PLUGIN.into(),
            name: HINT_NAME.into(),
            content: hint.into(),
        },
    );
    let mode = if plan {
        AgentMode::Plan(TEST_PLAN_PATH.into())
    } else {
        AgentMode::Build
    };
    PromptFrame::default()
        .vars(
            &crate::template::Vars::new()
                .set("{date}", day)
                .set("{cwd}", cwd),
        )
        .mode(&mode, if plan { PLAN_SECTION } else { "" })
        .instructions(&Instructions::from_sources(vec![InstructionSource {
            path: RULES_PATH.into(),
            label: RULES_PATH.into(),
            content: rules.into(),
        }]))
        .template(&slots, TEST_TEMPLATE, &crate::template::Vars::new())
}

fn first_frame() -> PromptFrame {
    prompt_frame(FIRST_DAY, FIRST_CWD, false, FIRST_RULES, FIRST_HINT)
}

fn tool_schemas(tools: &[&str]) -> Value {
    Value::Array(
        tools
            .iter()
            .map(|name| serde_json::json!({"name": name, "description": name, "input_schema": {"type": "object"}}))
            .collect(),
    )
}

/// Runs one turn of an agent that keeps its prefix in {slot}, as an actor's
/// turns do, with {setup} for this turn, and returns its events.
async fn framed_turn(
    provider: &Arc<MockProvider>,
    history: &mut History,
    slot: &PrefixSlot,
    model: &Model,
    setup: TurnSetupValues<'_>,
) -> Vec<Envelope> {
    let (events, outcome) = framed_input(provider, history, slot, model, setup, None).await;
    assert!(
        matches!(outcome, TurnOutcome::Completed { .. }),
        "{outcome:?}"
    );
    events
}

/// {framed_turn} with {input}, or the default input, and what it came to.
async fn framed_input(
    provider: &Arc<MockProvider>,
    history: &mut History,
    slot: &PrefixSlot,
    model: &Model,
    setup: TurnSetupValues<'_>,
    input: Option<AgentInput>,
) -> (Vec<Envelope>, TurnOutcome) {
    let (mut agent, events) = make_agent(dyn_provider(provider), history);
    agent.model = Arc::new(model.clone());
    agent.prompt_slots = Arc::new(with_test_prompts());
    agent.system = setup.system.into();
    agent.prefix = Some(slot.clone());
    agent.frames = PromptFrames {
        system: setup.frame.clone(),
        current: setup.frame,
    };
    let local = setup.tools.iter().map(|name| {
        let tool = crate::tools::local_tool(ToolAudience::MODEL, |_, _| {
            Box::pin(async { Ok("ran".into()) })
        });
        ((*name).to_owned(), tool)
    });
    agent = agent.with_local_tools(Arc::new(local.collect()));
    agent.tools = RequestTools::assembled(tool_schemas(setup.tools), &agent.config, &agent.model);
    if let Some(hook) = setup.hook {
        agent.registry.set_pre_tool_call_hook(hook);
    }
    let input = input.unwrap_or_else(default_input);
    let outcome = run_admitted(&mut agent, TurnId::generate(), input).await;
    drop(agent);
    (events.drain().collect(), outcome)
}

fn notes(messages: &[Message]) -> Vec<&Message> {
    messages
        .iter()
        .filter(|message| message.is_system_note())
        .collect()
}

fn note_text(note: &Message) -> &str {
    note.first_text_content().unwrap_or_default()
}

/// The issue's measure: the system prompt and the tools reach the provider
/// byte for byte as first sent while the date, the working directory, the
/// mode, the instructions and a prompt hint change, and the model hears
/// what changed as one note before the user's message, with only the
/// values that changed, each at its latest value.
#[test]
fn request_prefix_stays_the_same_while_prompt_values_change() {
    smol::block_on(async {
        let provider = MockProvider::repeating(|| text_response(StopReason::EndTurn));
        let mut history = History::new(Vec::new());
        let slot = PrefixSlot::default();
        let model = default_model();
        let changed = || prompt_frame(SECOND_DAY, SECOND_CWD, true, EDITED_RULES, CHANGED_HINT);
        let turns: [_; TURNS] = [
            (FIRST_SYSTEM, first_frame()),
            (REBUILT_SYSTEM, changed()),
            (REBUILT_SYSTEM, changed()),
            (
                REBUILT_SYSTEM,
                prompt_frame(THIRD_DAY, SECOND_CWD, true, EDITED_RULES, CHANGED_HINT),
            ),
        ];
        for (system, frame) in turns {
            let setup = TurnSetupValues {
                system,
                frame,
                tools: &[KEPT_TOOL],
                hook: None,
            };
            framed_turn(&provider, &mut history, &slot, &model, setup).await;
        }
        let requests: Vec<Captured> = provider.requests.drain().collect();
        assert_eq!(requests.len(), TURNS);
        assert!(requests[0].system.starts_with(FIRST_SYSTEM));
        let prefix = serde_json::to_vec(&(&requests[0].system, &requests[0].tools)).unwrap();
        for request in &requests {
            let sent = serde_json::to_vec(&(&request.system, &request.tools)).unwrap();
            assert_eq!(sent, prefix);
        }
        assert!(notes(&requests[0].messages).is_empty());
        let second = notes(&requests[1].messages);
        assert_eq!(second.len(), 1);
        let text = note_text(second[0]);
        assert!(text.starts_with(NOTE_PREFIX));
        for value in [
            SECOND_DAY,
            SECOND_CWD,
            PLAN_SECTION,
            EDITED_RULES,
            CHANGED_HINT,
        ] {
            assert!(text.contains(value), "{value} missing from {text}");
        }
        assert!(!text.contains(FIRST_DAY));
        let note_at = requests[1]
            .messages
            .iter()
            .position(Message::is_system_note)
            .unwrap();
        assert_eq!(
            requests[1].messages[note_at + 1].first_text_content(),
            Some(default_input().message.as_str())
        );
        assert_eq!(notes(&requests[2].messages).len(), 1);
        let fourth = notes(&requests[3].messages);
        assert_eq!(fourth.len(), 2);
        let latest = note_text(fourth[1]);
        assert!(latest.contains(THIRD_DAY));
        assert!(!latest.contains(SECOND_CWD) && !latest.contains(EDITED_RULES));
    });
}

/// A model of the same provider keeps the prefix and is told as a note;
/// another provider is a rebuild point, with nothing to note.
#[test_case("anthropic", "claude-opus-4-20250514", false ; "same_provider_notes_the_model")]
#[test_case("openai", "gpt-5", true ; "other_provider_rebuilds")]
fn a_model_switch_notes_or_rebuilds(provider_id: &str, model_id: &str, rebuilds: bool) {
    smol::block_on(async {
        let provider = MockProvider::repeating(|| text_response(StopReason::EndTurn));
        let mut history = History::new(Vec::new());
        let slot = PrefixSlot::default();
        let switched = Model::from_id(ModelId::new(provider_id, model_id));
        for (system, model) in [(FIRST_SYSTEM, default_model()), (REBUILT_SYSTEM, switched)] {
            let setup = TurnSetupValues {
                system,
                frame: first_frame(),
                tools: &[KEPT_TOOL],
                hook: None,
            };
            framed_turn(&provider, &mut history, &slot, &model, setup).await;
        }
        let requests: Vec<Captured> = provider.requests.drain().collect();
        assert_eq!(requests[1].system.starts_with(REBUILT_SYSTEM), rebuilds);
        assert!(requests[1].system.contains(model_id) == rebuilds);
        let sent = notes(&requests[1].messages);
        if rebuilds {
            assert!(sent.is_empty());
        } else {
            assert_eq!(sent.len(), 1);
            assert!(note_text(sent[0]).contains(model_id));
        }
    });
}

/// `/reload-context` and a compaction record the prompt and the tools
/// anew. The model hears how its tools changed, and the values the new
/// prompt does not hold yet.
#[test_case(false ; "reload")]
#[test_case(true ; "compaction")]
fn a_rebuild_point_records_the_prefix_anew(compaction: bool) {
    smol::block_on(async {
        let provider = MockProvider::repeating(|| text_response(StopReason::EndTurn));
        let mut history = History::new(Vec::new());
        let slot = PrefixSlot::default();
        let model = default_model();
        let setup = TurnSetupValues {
            system: FIRST_SYSTEM,
            frame: first_frame(),
            tools: &[KEPT_TOOL, GONE_TOOL],
            hook: None,
        };
        framed_turn(&provider, &mut history, &slot, &model, setup).await;
        if compaction {
            history
                .replace_compacted(vec![Message::user(FIRST_RULES.into())])
                .unwrap();
        } else {
            slot.rebuild();
        }
        let (mut agent, _events) = make_agent(dyn_provider(&provider), &mut history);
        agent.system = REBUILT_SYSTEM.into();
        agent.prefix = Some(slot.clone());
        agent.frames = PromptFrames {
            system: first_frame(),
            current: prompt_frame(FIRST_DAY, FIRST_CWD, false, EDITED_RULES, FIRST_HINT),
        };
        let local = [KEPT_TOOL, NEW_TOOL].map(|name| {
            let tool = crate::tools::local_tool(ToolAudience::MODEL, |_, _| {
                Box::pin(async { Ok("ran".into()) })
            });
            (name.to_owned(), tool)
        });
        agent = agent.with_local_tools(Arc::new(HashMap::from(local)));
        agent.tools = RequestTools::assembled(
            tool_schemas(&[KEPT_TOOL, NEW_TOOL]),
            &agent.config,
            &agent.model,
        );
        run_admitted(&mut agent, TurnId::generate(), default_input()).await;
        drop(agent);
        let requests: Vec<Captured> = provider.requests.drain().collect();
        let rebuilt = &requests[1];
        assert!(rebuilt.system.starts_with(REBUILT_SYSTEM));
        assert_eq!(rebuilt.tools, tool_schemas(&[KEPT_TOOL, NEW_TOOL]));
        let sent: Vec<&str> = notes(&rebuilt.messages)
            .into_iter()
            .map(note_text)
            .collect();
        assert!(
            sent.iter().any(|text| text.contains(EDITED_RULES)),
            "{sent:?}"
        );
        assert!(
            sent.iter()
                .any(|text| text.contains(NEW_TOOL) && text.contains(GONE_TOOL)),
            "{sent:?}"
        );
    });
}

/// A tool that left the session stays in the recorded tool list, and a
/// call to it is refused with a reason before it runs. The user hears
/// once that `/reload-context` brings the new list.
#[test]
fn a_call_to_a_retired_tool_is_refused() {
    smol::block_on(async {
        let provider = MockProvider::replying_then(
            vec![
                text_response(StopReason::EndTurn),
                tool_use_response(GONE_TOOL, serde_json::json!({})),
            ],
            || text_response(StopReason::EndTurn),
        );
        let mut history = History::new(Vec::new());
        let slot = PrefixSlot::default();
        let model = default_model();
        let mut posted = 0;
        for tools in [&[KEPT_TOOL, GONE_TOOL][..], &[KEPT_TOOL], &[KEPT_TOOL]] {
            let setup = TurnSetupValues {
                system: FIRST_SYSTEM,
                frame: first_frame(),
                tools,
                hook: None,
            };
            let events = framed_turn(&provider, &mut history, &slot, &model, setup).await;
            posted += events
                .iter()
                .filter(|envelope| {
                    matches!(&envelope.event, AgentEvent::Post(post) if post.text == TOOLS_CHANGED_NOTICE)
                })
                .count();
        }
        assert_eq!(posted, 1);
        let requests: Vec<Captured> = provider.requests.drain().collect();
        let listed = tool_schemas(&[KEPT_TOOL, GONE_TOOL]);
        assert!(requests.iter().all(|request| request.tools == listed));
        let refused = requests[2]
            .messages
            .iter()
            .flat_map(|message| &message.content)
            .find_map(|block| match block {
                ContentBlock::ToolResult {
                    content, is_error, ..
                } => Some((content.as_str(), *is_error)),
                _ => None,
            });
        let expected = format!("{RETIRED_TOOL_REFUSAL} {RETIRED_TOOL_TEXT}");
        assert_eq!(refused, Some((expected.as_str(), true)));
    });
}

/// A resend is no compaction: the turn after it keeps the recorded prefix
/// and hears of the new date as a note.
#[test]
fn a_resend_keeps_the_prefix() {
    smol::block_on(async {
        let provider = MockProvider::repeating(|| text_response(StopReason::EndTurn));
        let mut history = History::new(Vec::new());
        let slot = PrefixSlot::default();
        let model = default_model();
        let setup = |system, frame| TurnSetupValues {
            system,
            frame,
            tools: &[KEPT_TOOL],
            hook: None,
        };
        let (_, first) = framed_input(
            &provider,
            &mut history,
            &slot,
            &model,
            setup(FIRST_SYSTEM, first_frame()),
            None,
        )
        .await;
        let end = first.request_end().unwrap();
        for (frame, input) in [
            (first_frame(), Some(resend(end))),
            (
                prompt_frame(SECOND_DAY, FIRST_CWD, false, FIRST_RULES, FIRST_HINT),
                None,
            ),
        ] {
            let (_, outcome) = framed_input(
                &provider,
                &mut history,
                &slot,
                &model,
                setup(REBUILT_SYSTEM, frame),
                input,
            )
            .await;
            assert!(
                matches!(outcome, TurnOutcome::Completed { .. }),
                "{outcome:?}"
            );
        }
        let requests: Vec<Captured> = provider.requests.drain().collect();
        assert_eq!(requests.len(), 3);
        assert!(
            requests
                .iter()
                .all(|request| request.system == requests[0].system)
        );
        assert!(requests[0].system.starts_with(FIRST_SYSTEM));
        let noted = notes(&requests[2].messages);
        assert!(
            noted
                .iter()
                .any(|note| note_text(note).contains(SECOND_DAY))
        );
    });
}

/// A resend refuses a tool that left the session as any request does,
/// before the agent's hook is asked.
#[test]
fn a_resend_refuses_a_retired_tool_before_the_hook() {
    smol::block_on(async {
        let provider = MockProvider::replying_then(
            vec![
                text_response(StopReason::EndTurn),
                tool_use_response(GONE_TOOL, serde_json::json!({})),
            ],
            || text_response(StopReason::EndTurn),
        );
        let mut history = History::new(Vec::new());
        let slot = PrefixSlot::default();
        let model = default_model();
        let hook = crate::tools::test_support::ScriptedPreToolHook::new(|_| {
            crate::tools::hook::PreToolVerdict::Run
        });
        let (_, first) = framed_input(
            &provider,
            &mut history,
            &slot,
            &model,
            TurnSetupValues {
                system: FIRST_SYSTEM,
                frame: first_frame(),
                tools: &[KEPT_TOOL, GONE_TOOL],
                hook: None,
            },
            None,
        )
        .await;
        let (_, outcome) = framed_input(
            &provider,
            &mut history,
            &slot,
            &model,
            TurnSetupValues {
                system: FIRST_SYSTEM,
                frame: first_frame(),
                tools: &[KEPT_TOOL],
                hook: Some(hook.clone()),
            },
            Some(resend(first.request_end().unwrap())),
        )
        .await;
        assert!(
            matches!(outcome, TurnOutcome::Completed { .. }),
            "{outcome:?}"
        );
        assert!(hook.seen().is_empty());
        let expected = format!("{RETIRED_TOOL_REFUSAL} {RETIRED_TOOL_TEXT}");
        let refused = history.as_slice().iter().flat_map(|message| &message.content).any(
            |block| matches!(block, ContentBlock::ToolResult { content, is_error: true, .. } if *content == expected),
        );
        assert!(refused);
    });
}

/// An MCP server that connects after the tools were recorded brings its
/// tools after them, with the system prompt and recorded tools kept.
#[test]
fn mcp_tools_that_arrive_later_follow_the_recorded_tools() {
    smol::block_on(async {
        let (connecting, publish, _commands) = gated_session(&[(MCP_PROBE, MCP_PROBE)]);
        let provider = MockProvider::repeating(|| text_response(StopReason::EndTurn));
        let mut history = History::new(Vec::new());
        let slot = PrefixSlot::default();
        let mut publish = Some(publish);
        for system in [FIRST_SYSTEM, REBUILT_SYSTEM] {
            let (mut agent, _events) = make_agent(dyn_provider(&provider), &mut history);
            agent.system = system.into();
            agent.prefix = Some(slot.clone());
            agent.mcp = Some(connecting.clone());
            agent.tools =
                RequestTools::assembled(tool_schemas(&[KEPT_TOOL]), &agent.config, &agent.model);
            run_admitted(&mut agent, TurnId::generate(), default_input()).await;
            drop(agent);
            if let Some(publish) = publish.take() {
                publish();
            }
        }
        let requests: Vec<Captured> = provider.requests.drain().collect();
        assert_eq!(requests[1].system, requests[0].system);
        let first = tool_names(&requests[0].tools);
        let second = tool_names(&requests[1].tools);
        assert_eq!(second[..first.len()], first[..]);
        assert_eq!(second.len(), first.len() + 1);
        assert!(second[first.len()].ends_with(MCP_PROBE), "{second:?}");
    });
}

/// One turn of an agent with the local tools {tools} that keeps its prefix
/// in {slot}, set up further by {configure}, and its events.
async fn prefixed_turn(
    provider: &Arc<MockProvider>,
    history: &mut History,
    slot: &PrefixSlot,
    tools: &[&str],
    configure: impl FnOnce(&mut Agent<'_>),
) -> Vec<Envelope> {
    let (mut agent, events) = make_agent(dyn_provider(provider), history);
    agent.prompt_slots = Arc::new(with_test_prompts());
    agent.system = FIRST_SYSTEM.into();
    agent.prefix = Some(slot.clone());
    let local = tools.iter().map(|name| {
        let tool = crate::tools::local_tool(ToolAudience::MODEL, |_, _| {
            Box::pin(async { Ok(TOOL_RAN.into()) })
        });
        ((*name).to_owned(), tool)
    });
    agent = agent.with_local_tools(Arc::new(local.collect()));
    agent.tools = RequestTools::assembled(tool_schemas(tools), &agent.config, &agent.model);
    configure(&mut agent);
    run_admitted(&mut agent, TurnId::generate(), default_input()).await;
    drop(agent);
    events.drain().collect()
}

fn tools_changed_notices(events: &[Envelope]) -> usize {
    events
        .iter()
        .filter(|envelope| {
            matches!(&envelope.event, AgentEvent::Post(post) if post.text == TOOLS_CHANGED_NOTICE)
        })
        .count()
}

fn tool_results(request: &Captured) -> Vec<(&str, bool)> {
    request
        .messages
        .iter()
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::ToolResult {
                content, is_error, ..
            } => Some((content.as_str(), *is_error)),
            _ => None,
        })
        .collect()
}

/// A prefix recorded in a mode with fewer tools holds the others too: a
/// call to one of them is refused while the mode lasts and runs once it
/// ends, and nobody is told to reload.
#[test]
fn a_prefix_recorded_in_a_mode_with_fewer_tools_keeps_the_others() {
    smol::block_on(async {
        let provider = MockProvider::replying_then(
            vec![
                tool_call_response(GONE_TOOL, "t1"),
                text_response(StopReason::EndTurn),
                tool_call_response(GONE_TOOL, "t2"),
                text_response(StopReason::EndTurn),
            ],
            || text_response(StopReason::EndTurn),
        );
        let mut history = History::new(Vec::new());
        let slot = PrefixSlot::default();
        let mut posted = 0;
        for in_mode in [true, false] {
            let events = prefixed_turn(
                &provider,
                &mut history,
                &slot,
                &[KEPT_TOOL, GONE_TOOL],
                move |agent| {
                    if in_mode {
                        agent
                            .modes
                            .define(crate::ModeDefSpec {
                                name: AUDIT_MODE.into(),
                                tools: Some(vec![KEPT_TOOL.into()]),
                                ..Default::default()
                            })
                            .unwrap();
                        agent.mode = AgentMode::Custom(crate::ModeId::Custom(AUDIT_MODE.into()));
                    }
                },
            )
            .await;
            posted += tools_changed_notices(&events);
        }
        assert_eq!(posted, 0);
        let requests: Vec<Captured> = provider.requests.drain().collect();
        let listed = tool_schemas(&[KEPT_TOOL, GONE_TOOL]);
        assert!(requests.iter().all(|request| request.tools == listed));
        let refused = format!("{OUTSIDE_MODE_REFUSAL} {OUTSIDE_MODE_TOOL_TEXT}");
        assert_eq!(
            tool_results(requests.last().unwrap()),
            [(refused.as_str(), true), (TOOL_RAN, false)]
        );
    });
}

/// An MCP tool in the recorded list whose server went away is refused as
/// not there right now, since the server may come back. One that is only
/// deferred now, as more tools came, is still bound and runs.
#[test_case(false ; "server_left")]
#[test_case(true ; "deferred_but_runs")]
fn a_recorded_mcp_tool_whose_server_left_is_away(deferred: bool) {
    smol::block_on(async {
        let provider = MockProvider::replying_then(
            vec![
                text_response(StopReason::EndTurn),
                tool_call_response(MCP_WIRE_PROBE, "t1"),
            ],
            || text_response(StopReason::EndTurn),
        );
        let mut history = History::new(Vec::new());
        let slot = PrefixSlot::default();
        let tools = [(MCP_QUALIFIED_PROBE, MCP_PROBE)];
        let connected = stub_upfront_session_with_result(&tools, MCP_RESULT);
        let later = deferred.then(|| stub_session_with_result(&tools, MCP_RESULT));
        let mut posted = 0;
        for mcp in [Some(connected), later] {
            let events =
                prefixed_turn(&provider, &mut history, &slot, &[KEPT_TOOL], move |agent| {
                    agent.mcp = mcp;
                })
                .await;
            posted += tools_changed_notices(&events);
        }
        let requests: Vec<Captured> = provider.requests.drain().collect();
        assert!(tool_names(&requests[0].tools).contains(&MCP_WIRE_PROBE));
        let first = tool_names(&requests[0].tools);
        assert_eq!(tool_names(&requests[1].tools)[..first.len()], first[..]);
        let away = format!("{AWAY_TOOL_REFUSAL} {AWAY_TOOL_TEXT}");
        let (result, refused) = if deferred {
            (MCP_RESULT, false)
        } else {
            (away.as_str(), true)
        };
        assert_eq!(tool_results(requests.last().unwrap()), [(result, refused)]);
        assert_eq!(posted, usize::from(!deferred));
    });
}

/// `tool_search` lists the tools still deferred, so its schema changes with
/// each load and it leaves the offered tools once all are loaded. Neither
/// is a change to tell of, and it still runs.
#[test]
fn loading_a_tool_through_tool_search_is_no_tool_change() {
    smol::block_on(async {
        let search = |id: &str| StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(
                    id,
                    crate::mcp::TOOL_SEARCH_TOOL_NAME,
                    serde_json::json!({ "query": MCP_WIRE_PROBE }),
                )],
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(StopReason::ToolUse),
        };
        let provider = MockProvider::replying_then(
            vec![
                search("t1"),
                search("t2"),
                text_response(StopReason::EndTurn),
            ],
            || text_response(StopReason::EndTurn),
        );
        let mut history = History::new(Vec::new());
        let session = stub_session_with_result(&[(MCP_QUALIFIED_PROBE, MCP_PROBE)], MCP_RESULT);
        let events = prefixed_turn(
            &provider,
            &mut history,
            &PrefixSlot::default(),
            &[KEPT_TOOL],
            move |agent| {
                agent.mcp = Some(session);
            },
        )
        .await;
        assert_eq!(tools_changed_notices(&events), 0);
        let requests: Vec<Captured> = provider.requests.drain().collect();
        assert!(tool_names(&requests[0].tools).contains(&crate::mcp::TOOL_SEARCH_TOOL_NAME));
        assert!(tool_names(&requests[1].tools).contains(&MCP_WIRE_PROBE));
        let results = tool_results(requests.last().unwrap());
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|(_, is_error)| !is_error), "{results:?}");
    });
}

/// `/reload-context` rebuilds only the root's prefix, so only the root
/// tells the user that its tools changed.
#[test_case(true ; "root")]
#[test_case(false ; "subagent")]
fn only_the_root_is_told_to_reload(root: bool) {
    smol::block_on(async {
        let provider = MockProvider::repeating(|| text_response(StopReason::EndTurn));
        let parent = AgentId::generate();
        let agent_id = AgentId::generate();
        let journal = Arc::new(SessionJournal::default());
        let mut agents = vec![test_record(agent_id, (!root).then_some(parent))];
        if !root {
            agents.push(test_record(parent, None));
        }
        journal
            .commit(JournalCommit {
                agents,
                ..Default::default()
            })
            .unwrap();
        let mut history = History::new(Vec::new()).with_journal(agent_id, journal);
        let slot = PrefixSlot::default();
        let mut posted = 0;
        for tools in [&[KEPT_TOOL, GONE_TOOL][..], &[KEPT_TOOL]] {
            let events = prefixed_turn(&provider, &mut history, &slot, tools, |agent| {
                agent.agent_id = agent_id;
            })
            .await;
            posted += tools_changed_notices(&events);
        }
        assert_eq!(posted, usize::from(root));
    });
}
