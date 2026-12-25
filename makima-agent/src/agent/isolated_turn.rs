use std::path::Path;
use std::sync::Arc;

use flume::Receiver;
use futures_lite::future;

use makima_domain::id::SessionRef;
use makima_providers::{
    ContentBlock, ConversationEnd, ConversationLink, ImageSource, Invocation, InvocationPurpose,
    Message, ProviderEvent, RequestDeliveryTracker, Role,
};
use thiserror::Error;

use crate::actor::ActorError;
use crate::cancel::CancelToken;
use crate::prompt::ResolvedSlots;
use crate::template::{IDENTITY_NAME_VAR, env_vars_for};
use crate::{AgentMode, AgentRef, HistorySnapshot, ManagerError, ModeDef, ModeRegistry};

use super::request_inputs::RequestInputs;
use super::streaming::{end_conversation_detached, fresh_id, provider_messages_until};
use super::{
    Instructions, UNAVAILABLE_RESULT, build_system_prompt_with_def, close_dangling_tool_calls,
};

pub(crate) const OPERATION_CANCELLED: &str = "operation cancelled";
const MAX_TOOL_REJECTIONS: usize = 2;
const TOOLS_UNAVAILABLE_RESULT: &str = "Tools are unavailable for side questions. Answer directly.";
const TOOLS_REJECTED_ERROR: &str = "the model kept calling tools, which side questions cannot use";

const BTW_REMINDER: &str = "<system-reminder>\nThis is a side question. Answer it directly in a \
single response.\n- Tools are listed but unavailable: any call is rejected, so do not call them.\n\
- One-off response: there are no follow-up turns.\n- Answer ONLY from the existing conversation \
context.\n- Never say \"Let me...\", \"I'll now...\", or promise any action.\n- If you don't know, \
say so; do not offer to look it up.\n</system-reminder>";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IsolatedTurnEvent {
    TextDelta(String),
    ThinkingDelta(String),
    /// The model called a tool, so what streamed since the last discard was
    /// not the answer: the answer starts over.
    Discard,
    Done,
    Cancelled,
    Error(String),
}

#[derive(Debug, Error)]
pub enum IsolatedTurnError {
    #[error(transparent)]
    Manager(#[from] ManagerError),
    #[error(transparent)]
    Actor(#[from] ActorError),
    #[error("agent configuration is not initialized")]
    NoConfig,
}

#[derive(Clone)]
pub struct IsolatedPrompt {
    pub(crate) override_text: Option<Arc<str>>,
    pub(crate) append_text: Option<Arc<str>>,
    pub(crate) modes: Arc<ModeRegistry>,
    pub(crate) session_id: Option<SessionRef>,
}

impl IsolatedPrompt {
    pub(crate) fn system(
        &self,
        cwd: &Path,
        identity_name: &str,
        mode: &AgentMode,
        definition: Option<&ModeDef>,
        instructions: &Instructions,
        slots: &ResolvedSlots,
    ) -> String {
        self.compose(|| {
            build_system_prompt_with_def(
                &env_vars_for(cwd).with_custom(IDENTITY_NAME_VAR, identity_name),
                definition.unwrap_or(&self.modes.current(mode)),
                mode,
                &instructions.text,
                slots,
            )
        })
    }

    fn compose(&self, default: impl FnOnce() -> String) -> String {
        let mut system = self
            .override_text
            .as_deref()
            .map_or_else(default, str::to_owned);
        if let Some(append) = &self.append_text {
            system.push_str("\n\n");
            system.push_str(append);
        }
        system
    }
}

pub(crate) struct IsolatedSnapshot {
    pub(crate) history: Arc<HistorySnapshot>,
    pub(crate) prompt: Option<IsolatedPrompt>,
}

impl AgentRef {
    pub fn ask_isolated(
        &self,
        question: String,
        images: Vec<ImageSource>,
        cancel: CancelToken,
    ) -> Result<Receiver<IsolatedTurnEvent>, IsolatedTurnError> {
        let (output, events) = flume::bounded(64);
        if cancel.is_cancelled() {
            let _ = output.send(IsolatedTurnEvent::Cancelled);
            return Ok(events);
        }
        self.validate_live()?;
        let incarnation = self.incarnation()?;
        let actor = self.manager().actor_for_incarnation(&incarnation)?;
        let IsolatedSnapshot { history, prompt } = actor.isolated_snapshot()?;
        let manager = self.manager();
        let agent_id = self.id();
        let journal = manager.journal();
        let session_id = prompt
            .and_then(|prompt| prompt.session_id)
            .or_else(|| journal.session_id().map(SessionRef::from));
        let (stop, cancel) = cancel.child();
        smol::spawn(async move {
            let closed = smol::spawn({
                let actor = actor.clone();
                async move {
                    actor.wait_closed().await;
                    stop.cancel();
                }
            });
            match cancel
                .race(manager.fork_seed_from(agent_id, &history, None))
                .await
            {
                Ok(Ok(seed)) => {
                    run_isolated_turn(
                        IsolatedTurnRequest {
                            inputs: seed.inputs,
                            history: history.messages.as_ref().clone(),
                            previous: seed.lineage,
                            question,
                            images,
                            session_id,
                            cancel,
                        },
                        output,
                    )
                    .await;
                }
                Ok(Err(error)) => {
                    let _ = output
                        .send_async(IsolatedTurnEvent::Error(error.to_string()))
                        .await;
                }
                Err(_) => {
                    let _ = output.send_async(IsolatedTurnEvent::Cancelled).await;
                }
            }
            closed.cancel().await;
        })
        .detach();
        Ok(events)
    }
}

pub async fn collect_answer(events: Receiver<IsolatedTurnEvent>) -> Result<String, String> {
    let mut answer = String::new();
    while let Ok(event) = events.recv_async().await {
        match event {
            IsolatedTurnEvent::TextDelta(text) => answer.push_str(&text),
            IsolatedTurnEvent::ThinkingDelta(_) => {}
            IsolatedTurnEvent::Discard => answer.clear(),
            IsolatedTurnEvent::Done => return Ok(answer),
            IsolatedTurnEvent::Error(error) => return Err(error),
            IsolatedTurnEvent::Cancelled => break,
        }
    }
    Err(OPERATION_CANCELLED.into())
}

struct IsolatedTurnRequest {
    inputs: Arc<RequestInputs>,
    history: Vec<Message>,
    /// The link of the conversation `history` was copied from.
    previous: Option<ConversationLink>,
    question: String,
    images: Vec<ImageSource>,
    session_id: Option<SessionRef>,
    cancel: CancelToken,
}

fn tool_call_ids(message: &Message) -> Vec<String> {
    message
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::ToolUse { id, .. } => Some(id.clone()),
            _ => None,
        })
        .collect()
}

fn rejection_message(call_ids: Vec<String>) -> Message {
    Message {
        role: Role::User,
        content: call_ids
            .into_iter()
            .map(|tool_use_id| ContentBlock::ToolResult {
                tool_use_id,
                content: TOOLS_UNAVAILABLE_RESULT.into(),
                is_error: true,
            })
            .collect(),
        ..Default::default()
    }
}

async fn run_isolated_turn(request: IsolatedTurnRequest, output: flume::Sender<IsolatedTurnEvent>) {
    let IsolatedTurnRequest {
        inputs,
        mut history,
        previous,
        question,
        images,
        session_id,
        cancel,
    } = request;
    close_dangling_tool_calls(&mut history, UNAVAILABLE_RESULT);
    history.push(Message::user_with_images(
        format!("{BTW_REMINDER}\n\n{question}"),
        images,
    ));
    let conversation_id = fresh_id();
    let mut delivered = false;
    let mut rejections = 0;
    let terminal = loop {
        let mut previous = previous.clone();
        let Some(messages) =
            provider_messages_until(&cancel, &inputs.model, &history, previous.as_mut()).await
        else {
            break IsolatedTurnEvent::Cancelled;
        };
        let (provider_tx, provider_rx) = flume::unbounded();
        let forwarder = smol::spawn({
            let output = output.clone();
            async move {
                while let Ok(event) = provider_rx.recv_async().await {
                    let event = match event {
                        ProviderEvent::TextDelta { text } => IsolatedTurnEvent::TextDelta(text),
                        ProviderEvent::ThinkingDelta { text } => {
                            IsolatedTurnEvent::ThinkingDelta(text)
                        }
                        ProviderEvent::ThinkingBlockEnd
                        | ProviderEvent::ToolUseStart { .. }
                        | ProviderEvent::PromptProgress { .. } => continue,
                    };
                    if output.send_async(event).await.is_err() {
                        break;
                    }
                }
            }
        });
        let invocation = Invocation {
            conversation_id: Arc::clone(&conversation_id),
            operation_id: fresh_id(),
            attempt: 0,
            purpose: InvocationPurpose::Isolated,
            agent_id: None,
            previous,
            cwd: None,
        };
        let delivery = RequestDeliveryTracker::new();
        let result = future::race(
            inputs.provider.stream_message(
                &inputs.model,
                &messages,
                &inputs.system,
                &inputs.schemas,
                &provider_tx,
                inputs.model.clamp(inputs.options),
                session_id.as_ref(),
                &invocation,
                delivery.attempt(invocation.attempt),
            ),
            async {
                cancel.cancelled().await;
                Err(crate::AgentError::Cancelled)
            },
        )
        .await;
        delivery.end_attempt(result.is_ok());
        drop(provider_tx);
        forwarder.await;
        delivered |= delivery.is_delivered();
        match result {
            Ok(response) => {
                let call_ids = tool_call_ids(&response.message);
                if call_ids.is_empty() {
                    break IsolatedTurnEvent::Done;
                }
                if rejections == MAX_TOOL_REJECTIONS {
                    break IsolatedTurnEvent::Error(TOOLS_REJECTED_ERROR.into());
                }
                rejections += 1;
                history.push(response.message);
                history.push(rejection_message(call_ids));
                let _ = output.send_async(IsolatedTurnEvent::Discard).await;
            }
            Err(crate::AgentError::Cancelled) => break IsolatedTurnEvent::Cancelled,
            Err(error) => break IsolatedTurnEvent::Error(error.to_string()),
        }
    };
    if delivered {
        end_conversation_detached(&inputs.provider, conversation_id, ConversationEnd::Closed);
    }
    let _ = output.send_async(terminal).await;
}

#[cfg(test)]
mod tests {
    use futures_lite::future::poll_once;
    use makima_domain::ModelId;
    use std::pin::pin;
    use std::sync::Mutex;

    use makima_providers::provider::{BoxFuture, Provider};
    use makima_providers::test_util::noise_image;
    use makima_providers::{
        ConversationRelation, Effort, Model, ModelSettings, ProviderEvent, RequestDelivery,
        StopReason, StreamResponse, ThinkingConfig, ThinkingSupport, TokenUsage,
    };
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::*;
    use crate::agent::test_support::Captured;

    const SOURCE_CONVERSATION: &str = "source";
    const SOURCE_SHARED: usize = 4;
    const SYSTEM: &str = "agent system";
    const MODEL_SPEC: &str = "openai/gpt-4o";
    const TOOL: &str = "probe";
    const ANSWER: &str = "answer";
    const PREAMBLE: &str = "Let me check the file first.";
    const OPTIONS: ModelSettings = ModelSettings {
        thinking: ThinkingConfig::Effort(Effort::High),
        fast: true,
    };

    #[test_case(None, SYSTEM ; "default")]
    #[test_case(Some("other"), "other" ; "replaced")]
    fn appended_text_is_a_section_of_its_own(replaced: Option<&str>, system: &str) {
        const APPENDED: &str = "Answer in French.";
        let prompt = IsolatedPrompt {
            override_text: replaced.map(Into::into),
            append_text: Some(APPENDED.into()),
            modes: Arc::new(ModeRegistry::builtin()),
            session_id: None,
        };
        assert_eq!(
            prompt.compose(|| SYSTEM.into()),
            format!("{system}\n\n{APPENDED}")
        );
    }

    enum ProviderOutcome {
        Success,
        Failure,
        Pending,
        DeliveredThenPending,
    }

    struct CapturingProvider {
        captured: Arc<Mutex<Vec<Captured>>>,
        outcome: ProviderOutcome,
        ended: Option<flume::Sender<(Arc<str>, ConversationEnd)>>,
        tool_call_replies: usize,
    }

    impl CapturingProvider {
        fn new(outcome: ProviderOutcome) -> (Arc<Self>, Arc<Mutex<Vec<Captured>>>) {
            let captured = Arc::default();
            let provider = Arc::new(Self {
                captured: Arc::clone(&captured),
                outcome,
                ended: None,
                tool_call_replies: 0,
            });
            (provider, captured)
        }
    }

    fn reply(content: ContentBlock) -> StreamResponse {
        StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: vec![content],
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(StopReason::EndTurn),
        }
    }

    fn tool_use(id: &str) -> ContentBlock {
        ContentBlock::ToolUse {
            id: id.into(),
            name: TOOL.into(),
            input: json!({}),
            thought_signature: None,
        }
    }

    impl Provider for CapturingProvider {
        fn stream_message<'a>(
            &'a self,
            model: &'a Model,
            messages: &'a [Message],
            system: &'a str,
            tools: &'a Value,
            events: &'a flume::Sender<ProviderEvent>,
            opts: ModelSettings,
            _session_id: Option<&'a SessionRef>,
            invocation: &'a Invocation,
            delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, crate::AgentError>> {
            let mut captured = self.captured.lock().unwrap();
            let request_index = captured.len();
            captured.push(Captured {
                messages: messages.to_vec(),
                tools: tools.clone(),
                system: system.to_owned(),
                model: model.id.to_string(),
                options: opts,
                invocation: invocation.clone(),
            });
            drop(captured);
            match self.outcome {
                ProviderOutcome::Success if request_index < self.tool_call_replies => {
                    let _ = events.send(ProviderEvent::TextDelta {
                        text: PREAMBLE.into(),
                    });
                    Box::pin(async move { Ok(reply(tool_use(&format!("call-{request_index}")))) })
                }
                ProviderOutcome::Success => {
                    let _ = events.send(ProviderEvent::TextDelta {
                        text: ANSWER.into(),
                    });
                    Box::pin(async {
                        Ok(reply(ContentBlock::Text {
                            text: ANSWER.into(),
                        }))
                    })
                }
                ProviderOutcome::Failure => Box::pin(async {
                    Err(crate::AgentError::Config {
                        message: "provider failed".into(),
                    })
                }),
                ProviderOutcome::Pending => Box::pin(std::future::pending()),
                ProviderOutcome::DeliveredThenPending => {
                    assert!(delivery.mark());
                    Box::pin(std::future::pending())
                }
            }
        }

        fn end_conversation(
            &self,
            conversation_id: &str,
            reason: ConversationEnd,
        ) -> BoxFuture<'_, ()> {
            if let Some(ended) = &self.ended {
                let _ = ended.send((conversation_id.into(), reason));
            }
            Box::pin(async {})
        }
    }

    /// The agent asks for thinking on a model without it, so the request
    /// must clamp it off like the agent's own requests.
    fn agent_inputs(provider: Arc<dyn Provider>) -> Arc<RequestInputs> {
        let mut model = Model::from_id(ModelId::parse(MODEL_SPEC).unwrap());
        model.thinking_support = Some(ThinkingSupport::No);
        Arc::new(RequestInputs::new(
            SYSTEM.into(),
            json!([{ "name": TOOL, "description": "probe", "input_schema": {} }]),
            Arc::default(),
            None,
            Arc::default(),
            None,
            provider,
            Arc::new(model),
            OPTIONS,
        ))
    }

    fn request(
        provider: Arc<CapturingProvider>,
        history: Vec<Message>,
        previous: Option<ConversationLink>,
        cancel: CancelToken,
    ) -> IsolatedTurnRequest {
        IsolatedTurnRequest {
            inputs: agent_inputs(provider),
            history,
            previous,
            question: "why?".into(),
            images: Vec::new(),
            session_id: None,
            cancel,
        }
    }

    /// The request owns its history (`IsolatedTurnRequest.history: Vec<Message>`),
    /// so an isolated turn cannot reach the caller's primary history at all --
    /// that guarantee is enforced by the signature, not by an assertion here.
    /// What these tests pin is the content of the copy the provider is handed.
    async fn run_with_outcome(
        outcome: ProviderOutcome,
        cancel: CancelToken,
    ) -> Vec<IsolatedTurnEvent> {
        let (provider, _) = CapturingProvider::new(outcome);
        let (tx, rx) = flume::unbounded();
        run_isolated_turn(
            request(
                provider,
                vec![Message::user("primary".into())],
                None,
                cancel,
            ),
            tx,
        )
        .await;
        rx.iter().collect()
    }

    fn link() -> ConversationLink {
        ConversationLink {
            id: SOURCE_CONVERSATION.into(),
            relation: ConversationRelation::Branches,
            shared: SOURCE_SHARED,
            cancelled: false,
        }
    }

    #[test_case(ProviderOutcome::Success, false, true ; "finished")]
    #[test_case(ProviderOutcome::DeliveredThenPending, true, true ; "cancelled_after_delivery")]
    #[test_case(ProviderOutcome::Pending, true, false ; "cancelled_before_delivery")]
    #[test_case(ProviderOutcome::Failure, false, false ; "failed_before_delivery")]
    fn isolated_turn_ends_only_a_delivered_conversation(
        outcome: ProviderOutcome,
        cancelled: bool,
        ends: bool,
    ) {
        smol::block_on(async {
            let (trigger, cancel) = CancelToken::new();
            if cancelled {
                trigger.cancel();
            }
            let (ended_tx, ended_rx) = flume::unbounded();
            let captured = Arc::new(Mutex::new(Vec::new()));
            let provider = Arc::new(CapturingProvider {
                captured: Arc::clone(&captured),
                outcome,
                ended: Some(ended_tx),
                tool_call_replies: 0,
            });
            let (tx, _rx) = flume::unbounded();
            run_isolated_turn(request(provider, Vec::new(), Some(link()), cancel), tx).await;

            let invocation = captured.lock().unwrap()[0].invocation.clone();
            assert_eq!(invocation.purpose, InvocationPurpose::Isolated);
            assert_eq!(invocation.attempt, 0);
            assert_eq!(invocation.previous, Some(link()));
            // The provider, and with it the sender, outlives the turn only
            // inside a detached end call.
            assert_eq!(
                ended_rx.recv_async().await.ok(),
                ends.then_some((invocation.conversation_id, ConversationEnd::Closed))
            );
        });
    }

    #[test]
    fn isolated_turn_preserves_primary_history_on_failure() {
        smol::block_on(async {
            let events = run_with_outcome(ProviderOutcome::Failure, CancelToken::none()).await;
            assert!(matches!(events.last(), Some(IsolatedTurnEvent::Error(_))));
        });
    }

    /// Each image takes at least one more poll, so a turn that goes on with them
    /// is not done at the poll after the cancel.
    #[test]
    fn a_cancel_stops_an_isolated_turn_whose_images_are_still_prepared() {
        const SIDE: u32 = 2000;
        const IMAGES: usize = 12;
        smol::block_on(async {
            let (provider, captured) = CapturingProvider::new(ProviderOutcome::Pending);
            let images = (0..IMAGES).map(|_| noise_image(SIDE, 2)).collect();
            let history = vec![Message::user_with_images(String::new(), images)];
            let (trigger, cancel) = CancelToken::new();
            let mut request = request(provider, history, None, cancel);
            let inputs = Arc::make_mut(&mut request.inputs);
            Arc::make_mut(&mut inputs.model).vision = Some(true);
            let (tx, rx) = flume::unbounded();
            let mut turn = pin!(run_isolated_turn(request, tx));
            assert!(poll_once(turn.as_mut()).await.is_none());
            trigger.cancel();
            assert!(poll_once(turn.as_mut()).await.is_some());
            assert!(matches!(
                rx.drain().last(),
                Some(IsolatedTurnEvent::Cancelled)
            ));
            assert!(captured.lock().unwrap().is_empty(), "nothing must be sent");
        });
    }

    #[test]
    fn isolated_turn_preserves_primary_history_on_cancel() {
        smol::block_on(async {
            let (trigger, cancel) = CancelToken::new();
            trigger.cancel();
            let events = run_with_outcome(ProviderOutcome::Pending, cancel).await;
            assert_eq!(events.last(), Some(&IsolatedTurnEvent::Cancelled));
        });
    }

    /// A history that ends on an unanswered tool call is not a valid request.
    /// The isolated turn closes those in its own copy; the primary history keeps
    /// the call open, because the real turn may still be answering it.
    #[test]
    fn isolated_turn_closes_dangling_tool_calls_in_its_copy() {
        smol::block_on(async {
            let dangling = Message {
                role: Role::Assistant,
                content: vec![tool_use("call-1")],
                ..Default::default()
            };
            let (provider, captured) = CapturingProvider::new(ProviderOutcome::Success);
            let (tx, _rx) = flume::unbounded();
            run_isolated_turn(
                request(
                    provider,
                    vec![Message::user("primary".into()), dangling],
                    None,
                    CancelToken::none(),
                ),
                tx,
            )
            .await;

            let captured = captured.lock().unwrap();
            let closed = captured[0].messages.iter().any(|message| {
                message.content.iter().any(|block| {
                    matches!(
                        block,
                        ContentBlock::ToolResult { tool_use_id, content, .. }
                            if tool_use_id == "call-1" && content == UNAVAILABLE_RESULT
                    )
                })
            });
            assert!(
                closed,
                "the dangling call must be closed before the copy reaches the provider"
            );
        });
    }

    #[test]
    fn isolated_turn_sends_the_agent_request_header_and_extends_its_history() {
        smol::block_on(async {
            let original = vec![Message::user("primary".into())];
            let (provider, captured) = CapturingProvider::new(ProviderOutcome::Success);
            let inputs = agent_inputs(provider.clone());
            let (tx, rx) = flume::unbounded();
            run_isolated_turn(
                request(provider, original.clone(), None, CancelToken::none()),
                tx,
            )
            .await;

            let captured = captured.lock().unwrap();
            let [sent] = captured.as_slice() else {
                panic!("one request, got {}", captured.len())
            };
            assert_eq!(sent.system, inputs.system);
            assert_eq!(sent.tools, inputs.schemas);
            assert_eq!(sent.model, inputs.model.id.to_string());
            assert_eq!(sent.options.thinking, ThinkingConfig::Off);
            assert!(sent.messages.starts_with(&original));
            assert_eq!(sent.messages.len(), original.len() + 1);
            assert!(rx.iter().any(|event| event == IsolatedTurnEvent::Done));
        });
    }

    #[test_case(0, true ; "answers_directly")]
    #[test_case(1, true ; "answers_after_one_rejection")]
    #[test_case(MAX_TOOL_REJECTIONS, true ; "answers_after_the_last_rejection")]
    #[test_case(MAX_TOOL_REJECTIONS + 1, false ; "fails_when_tools_keep_being_called")]
    fn isolated_turn_rejects_tool_calls_and_retries_on_the_previous_prefix(
        tool_call_replies: usize,
        answered: bool,
    ) {
        smol::block_on(async {
            let original = vec![Message::user("primary".into())];
            let captured = Arc::default();
            let provider = Arc::new(CapturingProvider {
                captured: Arc::clone(&captured),
                outcome: ProviderOutcome::Success,
                ended: None,
                tool_call_replies,
            });
            let (tx, rx) = flume::unbounded();
            run_isolated_turn(
                request(provider, original.clone(), None, CancelToken::none()),
                tx,
            )
            .await;

            let sent = captured.lock().unwrap().clone();
            assert_eq!(sent.len(), tool_call_replies.min(MAX_TOOL_REJECTIONS) + 1);
            for (index, pair) in sent.windows(2).enumerate() {
                let (previous, next) = (&pair[0], &pair[1]);
                assert!(next.messages.starts_with(&previous.messages));
                assert_eq!(next.system, previous.system);
                assert_eq!(next.tools, previous.tools);
                let [call, rejection] = &next.messages[previous.messages.len()..] else {
                    panic!("one assistant message and one rejection are appended")
                };
                assert_eq!(call.role, Role::Assistant);
                assert_eq!(
                    rejection.content,
                    vec![ContentBlock::ToolResult {
                        tool_use_id: format!("call-{index}"),
                        content: TOOLS_UNAVAILABLE_RESULT.into(),
                        is_error: true,
                    }]
                );
            }
            assert_eq!(
                collect_answer(rx).await,
                if answered {
                    Ok(ANSWER.into())
                } else {
                    Err(TOOLS_REJECTED_ERROR.into())
                }
            );
        });
    }
}
