use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use makima_domain::RetryPolicy;
use makima_domain::id::{MakimaId, SessionRef};
use makima_providers::provider::Provider;
use makima_providers::retry::RetryState;
use makima_providers::{
    ContentBlock, ConversationEnd, ConversationLink, Invocation, InvocationPurpose, Message, Model,
    ModelSettings, ProviderEvent, RequestDeliveryTracker, Role, StreamResponse,
};
use serde_json::Value;
use tracing::warn;

use crate::calls::{CALL_CANCELLED, CallFeed, CallIdSource, pending};
use crate::cancel::CancelToken;
use crate::tools::canonical_tool_name;
use crate::{AgentError, AgentEvent, EventSender};

const END_CONVERSATION_TIMEOUT: Duration = Duration::from_secs(10);
const NOT_IN_A_REPLY: &str = "not run, because no finished reply has this call";

pub(crate) fn fresh_id() -> Arc<str> {
    MakimaId::generate().to_string().into()
}

/// The conversation a request belongs to; [`stream_with_retry`] adds the
/// operation and attempt.
pub(crate) struct Conversation {
    pub id: Arc<str>,
    pub purpose: InvocationPurpose,
    pub agent_id: Option<Arc<str>>,
    pub previous: Option<ConversationLink>,
    pub cwd: Option<Arc<str>>,
}

impl Conversation {
    fn invocation(self) -> Invocation {
        Invocation {
            conversation_id: self.id,
            operation_id: fresh_id(),
            attempt: 0,
            purpose: self.purpose,
            agent_id: self.agent_id,
            previous: self.previous,
            cwd: self.cwd,
        }
    }
}

/// Best effort: never delays the caller, never retried, bounded by
/// [`END_CONVERSATION_TIMEOUT`].
pub fn end_conversation_detached(
    provider: &Arc<dyn Provider>,
    conversation_id: Arc<str>,
    reason: ConversationEnd,
) {
    let provider = Arc::clone(provider);
    smol::spawn(async move {
        let ended = futures_lite::future::or(
            async {
                provider.end_conversation(&conversation_id, reason).await;
                true
            },
            async {
                smol::Timer::after(END_CONVERSATION_TIMEOUT).await;
                false
            },
        )
        .await;
        if !ended {
            warn!(
                %conversation_id,
                %reason,
                timeout_ms = END_CONVERSATION_TIMEOUT.as_millis() as u64,
                "end_conversation timed out"
            );
        }
    })
    .detach();
}

fn canonicalize_tool_names(message: &mut Message) {
    for block in &mut message.content {
        if let ContentBlock::ToolUse { name, .. } = block {
            *name = canonical_tool_name(name).to_owned();
        }
    }
}

/// Gives the tool uses of a finished {message} the ids their events carried.
/// A provider can announce calls in another order than its message lists
/// them, so they match by the id it gave them, and in order where it gave one
/// id twice. A call it never announced gets an id here. Returns the calls that
/// it announced and left out.
fn settle_call_ids(
    message: &mut Message,
    mut announced: Vec<ClaimedId>,
    call_ids: &CallIdSource,
) -> Vec<ClaimedId> {
    for block in &mut message.content {
        if let ContentBlock::ToolUse { id, .. } = block {
            *id = match announced.iter().position(|claim| claim.provider == *id) {
                Some(index) => announced.remove(index).unique,
                None => call_ids.claim(id),
            };
        }
    }
    announced
}

/// Nothing runs the {announced} calls, so nothing else ends them.
fn end_announced(announced: Vec<ClaimedId>, reason: &str, event_tx: &EventSender) {
    for ClaimedId { unique, tool, .. } in announced {
        CallFeed::end_announced(unique, tool, reason, event_tx.clone());
    }
}

struct ClaimedId {
    provider: String,
    unique: String,
    tool: Arc<str>,
}

#[derive(Default)]
struct Streamed {
    text: String,
    call_ids: Vec<ClaimedId>,
}

async fn forward_provider_events(
    prx: flume::Receiver<ProviderEvent>,
    event_tx: &EventSender,
    call_ids: &CallIdSource,
) -> Streamed {
    let mut streamed = Streamed::default();
    while let Ok(pe) = prx.recv_async().await {
        let ae = match pe {
            ProviderEvent::TextDelta { text } => {
                streamed.text.push_str(&text);
                AgentEvent::TextDelta { text }
            }
            ProviderEvent::ThinkingDelta { text } => AgentEvent::ThinkingDelta { text },
            ProviderEvent::ThinkingBlockEnd => AgentEvent::ThinkingBlockEnd,
            ProviderEvent::ToolUseStart { id, name } => {
                let unique = call_ids.claim(&id);
                let tool = canonical_tool_name(&name);
                streamed.call_ids.push(ClaimedId {
                    provider: id,
                    unique: unique.clone(),
                    tool: tool.into(),
                });
                pending(unique.into(), tool)
            }
            ProviderEvent::PromptProgress {
                processed,
                total,
                cache,
            } => AgentEvent::PromptProgress {
                processed,
                total,
                cache,
            },
        };
        if event_tx.send(ae).is_err() && event_tx.output().is_none() {
            break;
        }
    }
    streamed
}

/// Cancelling mid-stream carries the text the user still sees on screen,
/// so the caller can keep it in history. A cancel during the retry backoff
/// carries nothing: the `Retry` event already made the view drop the failed
/// attempt's text (`stream_reset`), and history must agree with the view.
#[derive(Debug)]
pub(crate) enum StreamError {
    Cancelled { streamed: String },
    Other(AgentError),
}

impl From<AgentError> for StreamError {
    fn from(e: AgentError) -> Self {
        Self::Other(e)
    }
}

impl From<StreamError> for AgentError {
    fn from(e: StreamError) -> Self {
        match e {
            StreamError::Cancelled { .. } => Self::Cancelled,
            StreamError::Other(e) => e,
        }
    }
}

/// The text of a reply as its turn reports it.
pub(crate) fn reply_text(message: &Message) -> String {
    message
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

fn has_tool_results(message: &Message) -> bool {
    message.role == Role::User
        && message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::ToolResult { .. }))
}

pub(crate) fn coalesce_tool_results<'a>(
    messages: &'a [Message],
    previous: Option<&mut ConversationLink>,
) -> Cow<'a, [Message]> {
    if !messages
        .windows(2)
        .any(|pair| pair.iter().all(has_tool_results))
    {
        return Cow::Borrowed(messages);
    }

    let mut request = Vec::<Message>::with_capacity(messages.len());
    let shared = previous.as_ref().map_or(0, |link| link.shared);
    let mut request_shared = 0;
    let mut index = 0;
    while let Some(message) = messages.get(index) {
        index += 1;
        let mut message = message.clone();
        if has_tool_results(&message) {
            let start = index - 1;
            while let Some(next) = messages.get(index).filter(|next| has_tool_results(next)) {
                message.content.extend(next.content.iter().cloned());
                index += 1;
            }
            if index > start + 1
                && let Some(assistant) = request
                    .last()
                    .filter(|message| message.role == Role::Assistant)
            {
                let order: HashMap<_, _> = assistant
                    .tool_uses()
                    .enumerate()
                    .map(|(index, (id, _, _))| (id, index))
                    .collect();
                message.content.sort_by_key(|block| match block {
                    ContentBlock::ToolResult { tool_use_id, .. } => order
                        .get(tool_use_id.as_str())
                        .copied()
                        .unwrap_or(usize::MAX),
                    _ => usize::MAX,
                });
            }
        }
        request_shared += usize::from(index <= shared);
        request.push(message);
    }
    if let Some(previous) = previous {
        previous.shared = request_shared;
    }
    Cow::Owned(request)
}

/// {messages} as the provider receives them: tool results coalesced and
/// images adapted to {model}. {previous} learns how many it shares.
pub(crate) async fn provider_messages<'a>(
    model: &Model,
    messages: &'a [Message],
    previous: Option<&mut ConversationLink>,
) -> Cow<'a, [Message]> {
    match coalesce_tool_results(messages, previous) {
        Cow::Borrowed(messages) => makima_providers::adapt_images_for_model(model, messages).await,
        Cow::Owned(coalesced) => {
            let adapted = match makima_providers::adapt_images_for_model(model, &coalesced).await {
                Cow::Owned(adapted) => Some(adapted),
                Cow::Borrowed(_) => None,
            };
            Cow::Owned(adapted.unwrap_or(coalesced))
        }
    }
}

/// [`provider_messages`], or `None` when {cancel} fires while images are still
/// being prepared.
pub(crate) async fn provider_messages_until<'a>(
    cancel: &CancelToken,
    model: &Model,
    messages: &'a [Message],
    previous: Option<&mut ConversationLink>,
) -> Option<Cow<'a, [Message]>> {
    futures_lite::future::or(
        async { Some(provider_messages(model, messages, previous).await) },
        async {
            cancel.cancelled().await;
            None
        },
    )
    .await
}

/// {delivery} learns, while the stream still runs, the first time any
/// attempt reaches the provider's server. {spending_cap} may refuse each
/// attempt before it is sent.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn stream_with_retry<'a>(
    provider: &dyn Provider,
    mut conversation: Conversation,
    model: &Model,
    messages: &[Message],
    system: &str,
    tools: impl FnOnce() -> &'a Value + Send,
    call_ids: &CallIdSource,
    event_tx: &EventSender,
    cancel: &CancelToken,
    opts: ModelSettings,
    session_id: Option<&SessionRef>,
    retry_policy: RetryPolicy,
    delivery: &RequestDeliveryTracker,
    spending_cap: &(dyn Fn() -> Result<(), AgentError> + Sync),
) -> Result<StreamResponse, StreamError> {
    let opts = model.clamp(opts);
    let messages =
        provider_messages_until(cancel, model, messages, conversation.previous.as_mut()).await;
    let Some(messages) = messages.filter(|_| !cancel.is_cancelled()) else {
        return Err(StreamError::Cancelled {
            streamed: String::new(),
        });
    };
    let messages = &*messages;
    let tools = tools();
    let mut retry = RetryState::new(retry_policy, provider.key_count());
    let mut invocation = conversation.invocation();
    if let Some(output) = event_tx.output() {
        output.begin_text_attempt();
    }
    loop {
        spending_cap()?;
        let (ptx, prx) = flume::unbounded();
        let forwarder = smol::spawn({
            let event_tx = event_tx.clone();
            let call_ids = call_ids.clone();
            async move { forward_provider_events(prx, &event_tx, &call_ids).await }
        });
        let result = futures_lite::future::race(
            provider.stream_message(
                model,
                messages,
                system,
                tools,
                &ptx,
                opts,
                session_id,
                &invocation,
                delivery.attempt(invocation.attempt),
            ),
            async {
                cancel.cancelled().await;
                Err(AgentError::Cancelled)
            },
        )
        .await;
        delivery.end_attempt(result.is_ok());
        drop(ptx);
        let streamed = forwarder.await;
        match result {
            Ok(mut r) => {
                canonicalize_tool_names(&mut r.message);
                let left_out = settle_call_ids(&mut r.message, streamed.call_ids, call_ids);
                end_announced(left_out, NOT_IN_A_REPLY, event_tx);
                if let Some(output) = event_tx.output() {
                    output.reconcile_text_attempt(&reply_text(&r.message));
                }
                return Ok(r);
            }
            Err(AgentError::Cancelled) => {
                end_announced(streamed.call_ids, CALL_CANCELLED, event_tx);
                return Err(StreamError::Cancelled {
                    streamed: streamed.text,
                });
            }
            Err(e) => {
                end_announced(streamed.call_ids, NOT_IN_A_REPLY, event_tx);
                invocation.attempt += 1;
                let attempt = invocation.attempt;
                let rotated =
                    e.should_rotate_key() && retry.book_rotation() && provider.rotate_key().await;
                let (message, delay) = if rotated {
                    (e.retry_message(), Duration::ZERO)
                } else if let Some(kind) = e.retry_kind() {
                    let Some(delay) = retry.next_delay(kind, e.retry_after()) else {
                        return Err(e.into());
                    };
                    (e.retry_message(), delay)
                } else {
                    return Err(e.into());
                };
                let delay_ms = delay.as_millis() as u64;
                warn!(attempt, delay_ms, rotated, error = %e, "retryable, will retry");
                event_tx.send(AgentEvent::Retry {
                    attempt,
                    message,
                    delay_ms,
                })?;
                futures_lite::future::race(
                    async {
                        smol::Timer::after(delay).await;
                    },
                    cancel.cancelled(),
                )
                .await;
                if cancel.is_cancelled() {
                    return Err(StreamError::Cancelled {
                        streamed: String::new(),
                    });
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use futures_lite::future::poll_once;
    use makima_domain::ModelId;
    use makima_providers::test_util::noise_image;
    use makima_providers::{RequestDelivery, RetryKind, Role};
    use serde_json::json;
    use test_case::test_case;

    use super::*;
    use crate::cancel::CancelTrigger;

    fn own_ids() -> CallIdSource {
        CallIdSource::Own {
            ids: Arc::default(),
            history: Arc::default(),
        }
    }

    /// The ids a provider announces and those its message lists become the
    /// same unique ids, whatever it repeats, leaves out or puts in another
    /// order.
    #[test_case(&["a", "b"], &["a", "b"], &["a", "b"], &["a", "b"] ; "unique_ids_stay")]
    #[test_case(&["b", "a"], &["a", "b"], &["b", "a"], &["a", "b"] ; "announced_in_another_order")]
    #[test_case(&["a", "a"], &["a", "a"], &["a", "a-2"], &["a", "a-2"] ; "repeated_in_a_message")]
    #[test_case(&["old"], &["old"], &["old-2"], &["old-2"] ; "used_earlier_in_the_session")]
    #[test_case(&["a"], &["a", "b"], &["a"], &["a", "b"] ; "never_announced")]
    #[test_case(&["a"], &["b", "a"], &["a"], &["b", "a"] ; "never_announced_and_listed_first")]
    fn events_and_message_agree_on_ids(
        announced: &[&str],
        listed: &[&str],
        expected_events: &[&str],
        expected_message: &[&str],
    ) {
        let ids = CallIdSource::Own {
            ids: Arc::default(),
            history: Arc::new(vec![assistant_calls(&["old"])]),
        };
        let (provider_tx, provider_rx) = flume::unbounded();
        for id in announced {
            let (id, name) = ((*id).to_owned(), "bash".to_owned());
            provider_tx
                .send(ProviderEvent::ToolUseStart { id, name })
                .unwrap();
        }
        drop(provider_tx);
        let (event_tx, event_rx) = flume::unbounded();
        let streamed = smol::block_on(forward_provider_events(
            provider_rx,
            &EventSender::new(event_tx),
            &ids,
        ));
        let mut message = assistant_calls(listed);
        let _ = settle_call_ids(&mut message, streamed.call_ids, &ids);

        let events: Vec<_> = event_rx
            .drain()
            .filter_map(|envelope| match envelope.event {
                AgentEvent::ToolPending { call, .. } => Some(call.id),
                _ => None,
            })
            .collect();
        let in_message: Vec<_> = message.tool_uses().map(|(id, ..)| id).collect();
        assert_eq!(events, expected_events);
        assert_eq!(in_message, expected_message);
    }

    #[test]
    fn calls_without_an_id_get_one() {
        let ids = own_ids();
        let mut message = assistant_calls(&["", ""]);
        settle_call_ids(&mut message, Vec::new(), &ids);
        let ids: Vec<_> = message.tool_uses().map(|(id, ..)| id).collect();
        assert!(ids.iter().all(|id| !id.is_empty()));
        assert_ne!(ids[0], ids[1]);
    }

    fn assistant_calls(ids: &[&str]) -> Message {
        Message {
            role: Role::Assistant,
            content: ids
                .iter()
                .map(|id| ContentBlock::tool_use(*id, "bash", json!({})))
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn tool_use_names_canonicalized() {
        let mut message = Message {
            role: Role::Assistant,
            content: vec![
                ContentBlock::Text { text: "hi".into() },
                ContentBlock::tool_use("t1", "functions.bash", json!({})),
                ContentBlock::tool_use("t2", "read", json!({})),
                ContentBlock::tool_use("t3", "my_functions.x", json!({})),
            ],
            ..Default::default()
        };
        canonicalize_tool_names(&mut message);
        let names: Vec<&str> = message.tool_uses().map(|(_, name, _)| name).collect();
        assert_eq!(names, ["bash", "read", "my_functions.x"]);
    }

    #[test]
    fn forward_provider_events_maps_thinking_block_end() {
        smol::block_on(async {
            let (prx_tx, prx_rx) = flume::unbounded();
            let (event_tx, event_rx) = flume::unbounded();
            prx_tx
                .send(ProviderEvent::ThinkingDelta { text: "a".into() })
                .unwrap();
            prx_tx.send(ProviderEvent::ThinkingBlockEnd).unwrap();
            prx_tx
                .send(ProviderEvent::ThinkingDelta { text: "b".into() })
                .unwrap();
            drop(prx_tx);

            let sender = EventSender::new(event_tx);
            forward_provider_events(prx_rx, &sender, &own_ids()).await;

            let events: Vec<AgentEvent> = event_rx.drain().map(|e| e.event).collect();
            assert_eq!(events.len(), 3);
            assert!(matches!(&events[0], AgentEvent::ThinkingDelta { text } if text == "a"));
            assert!(matches!(&events[1], AgentEvent::ThinkingBlockEnd));
            assert!(matches!(&events[2], AgentEvent::ThinkingDelta { text } if text == "b"));
        });
    }

    #[test_case(false; "disconnected_sink")]
    #[test_case(true; "full_sink")]
    fn output_capture_drains_all_deltas_when_delivery_fails(full: bool) {
        smol::block_on(async {
            const DELTAS: [&str; 3] = ["first", "second", "third"];
            const EXPECTED: &str = "firstsecondthird";
            let ticket = crate::TurnTicket::new(
                crate::TurnId::generate(),
                crate::actor::ActorIdentity::default(),
            );
            let (event_tx, event_rx) = flume::bounded(1);
            if full {
                event_tx
                    .send(crate::Envelope {
                        event: AgentEvent::Nudge,
                        subagent: None,
                        identity: None,
                    })
                    .unwrap();
            } else {
                drop(event_rx);
            }
            let sender = EventSender::new(event_tx).with_output(ticket.output());
            let (provider_tx, provider_rx) = flume::unbounded();
            for text in DELTAS {
                provider_tx
                    .send(ProviderEvent::TextDelta { text: text.into() })
                    .unwrap();
            }
            drop(provider_tx);
            let streamed = forward_provider_events(provider_rx, &sender, &own_ids()).await;
            ticket.resolve(crate::TurnOutcome::cancelled(
                crate::AgentId::generate(),
                ticket.turn_id(),
                makima_providers::TokenUsage::default(),
                0,
                crate::TurnCancellationReason::User,
            ));
            assert_eq!(streamed.text, EXPECTED);
            assert_eq!(ticket.peek_result().unwrap().text, EXPECTED);
        });
    }

    const POOL_KEYS: [&str; 3] = ["sk-first", "sk-second", "sk-third"];
    const FULL_POOL: usize = POOL_KEYS.len();
    const SINGLE_KEY: usize = 1;
    const RATE_LIMITED: u16 = 429;
    const UNAUTHORIZED: u16 = 401;
    const FORBIDDEN: u16 = 403;
    const REJECTED_BODY: &str = "this key is done";

    const CONVERSATION: &str = "conversation";

    fn rejected(status: u16, retry: Option<RetryKind>) -> AgentError {
        AgentError::Api {
            status,
            message: REJECTED_BODY.into(),
            retry_after: None,
            overflow: false,
            retry,
        }
    }

    fn test_conversation() -> Conversation {
        Conversation {
            id: CONVERSATION.into(),
            purpose: InvocationPurpose::Agent,
            agent_id: None,
            previous: None,
            cwd: None,
        }
    }

    fn instant_retry() -> RetryPolicy {
        RetryPolicy {
            base_delay: Duration::ZERO,
            max_delay: Duration::ZERO,
            max_retries: 1,
            max_timeout_retries: 0,
        }
    }

    fn no_budget() -> RetryPolicy {
        RetryPolicy {
            max_retries: 0,
            max_timeout_retries: 0,
            ..RetryPolicy::default()
        }
    }

    #[derive(Default)]
    struct CapturedProvider {
        attempt: std::sync::atomic::AtomicUsize,
        invocations: std::sync::Mutex<Vec<Invocation>>,
    }

    impl Provider for CapturedProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            _: &'a Value,
            events: &'a flume::Sender<ProviderEvent>,
            _: ModelSettings,
            _: Option<&'a SessionRef>,
            invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> makima_providers::provider::BoxFuture<'a, Result<StreamResponse, AgentError>> {
            self.invocations.lock().unwrap().push(invocation.clone());
            Box::pin(async move {
                let attempt = self
                    .attempt
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                events
                    .send(ProviderEvent::TextDelta {
                        text: REJECTED_BODY.into(),
                    })
                    .unwrap();
                if attempt == 0 {
                    return Err(rejected(RATE_LIMITED, Some(RetryKind::RateLimit)));
                }
                Ok(StreamResponse {
                    message: Message {
                        role: Role::Assistant,
                        content: vec![
                            ContentBlock::Text {
                                text: "accepted".into(),
                            },
                            ContentBlock::Text {
                                text: " response".into(),
                            },
                        ],
                        ..Default::default()
                    },
                    usage: makima_providers::TokenUsage::default(),
                    stop_reason: Some(makima_providers::StopReason::EndTurn),
                })
            })
        }
    }

    #[test]
    fn retry_reconciliation_returns_last_message_with_all_final_text_blocks() {
        smol::block_on(async {
            const PRIOR: &str = "prior message";
            const EXPECTED: &str = "accepted response";
            let provider = CapturedProvider::default();
            let ticket = crate::TurnTicket::new(
                crate::TurnId::generate(),
                crate::actor::ActorIdentity::default(),
            );
            let (tx, _rx) = flume::unbounded();
            let sender = EventSender::new(tx).with_output(ticket.output());
            sender
                .send(AgentEvent::TextDelta { text: PRIOR.into() })
                .unwrap();
            let policy = instant_retry();
            let model = Model::from_id(ModelId::new("ollama", "qwen3"));
            for _ in 0..2 {
                let empty_tools = &json!([]);
                stream_with_retry(
                    &provider,
                    test_conversation(),
                    &model,
                    &[],
                    "",
                    || empty_tools,
                    &own_ids(),
                    &sender,
                    &CancelToken::none(),
                    ModelSettings::default(),
                    None,
                    policy,
                    &RequestDeliveryTracker::new(),
                    &|| Ok(()),
                )
                .await
                .unwrap();
            }
            ticket.resolve(crate::TurnOutcome::completed(
                crate::AgentId::generate(),
                ticket.turn_id(),
                makima_providers::TokenUsage::default(),
                2,
                crate::DoneReason::EndTurn,
            ));
            assert_eq!(ticket.peek_result().unwrap().text, EXPECTED);
        });
    }

    #[test]
    fn operation_id_is_stable_across_retries_and_fresh_per_call() {
        smol::block_on(async {
            let provider = CapturedProvider::default();
            let (tx, _rx) = flume::unbounded();
            let sender = EventSender::new(tx);
            let model = Model::from_id(ModelId::new("ollama", "qwen3"));
            for _ in 0..2 {
                let empty_tools = &json!([]);
                stream_with_retry(
                    &provider,
                    test_conversation(),
                    &model,
                    &[],
                    "",
                    || empty_tools,
                    &own_ids(),
                    &sender,
                    &CancelToken::none(),
                    ModelSettings::default(),
                    None,
                    instant_retry(),
                    &RequestDeliveryTracker::new(),
                    &|| Ok(()),
                )
                .await
                .unwrap();
            }
            let invocations = provider.invocations.lock().unwrap();
            let attempts: Vec<_> = invocations.iter().map(|i| i.attempt).collect();
            assert_eq!(attempts, [0, 1, 0]);
            assert_eq!(invocations[0].operation_id, invocations[1].operation_id);
            assert_ne!(invocations[1].operation_id, invocations[2].operation_id);
            assert!(
                invocations
                    .iter()
                    .all(|i| &*i.conversation_id == CONVERSATION)
            );
        });
    }

    enum Reply {
        Fails,
        IsCancelled,
        Lists(&'static [&'static str]),
    }

    /// Announces the calls "a" and "b" in every reply.
    struct AnnouncingProvider {
        replies: std::sync::Mutex<Vec<Reply>>,
        cancel: std::sync::Mutex<Option<CancelTrigger>>,
    }

    impl Provider for AnnouncingProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            _: &'a Value,
            events: &'a flume::Sender<ProviderEvent>,
            _: ModelSettings,
            _: Option<&'a SessionRef>,
            _: &'a Invocation,
            _: RequestDelivery,
        ) -> makima_providers::provider::BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async move {
                for id in ["a", "b"] {
                    let (id, name) = (id.to_owned(), "bash".to_owned());
                    let _ = events.send(ProviderEvent::ToolUseStart { id, name });
                }
                let reply = self.replies.lock().unwrap().remove(0);
                match reply {
                    Reply::Fails => Err(rejected(RATE_LIMITED, Some(RetryKind::RateLimit))),
                    Reply::IsCancelled => {
                        self.cancel.lock().unwrap().take().unwrap().cancel();
                        std::future::pending().await
                    }
                    Reply::Lists(ids) => Ok(StreamResponse {
                        message: assistant_calls(ids),
                        usage: makima_providers::TokenUsage::default(),
                        stop_reason: Some(makima_providers::StopReason::ToolUse),
                    }),
                }
            })
        }
    }

    /// A client waits for the end of each call it was told of, and nothing runs
    /// one whose reply was lost.
    #[test_case(vec![Reply::Fails, Reply::Lists(&["a", "b"])], &["+a", "+b", "-a", "-b", "retry", "+a-2", "+b-2"] ; "before_the_retry")]
    #[test_case(vec![Reply::Fails, Reply::Fails], &["+a", "+b", "-a", "-b", "retry", "+a-2", "+b-2", "-a-2", "-b-2"] ; "when_it_gives_up")]
    #[test_case(vec![Reply::IsCancelled], &["+a", "+b", "-a", "-b"] ; "when_it_is_cancelled")]
    #[test_case(vec![Reply::Lists(&["b"])], &["+a", "+b", "-a"] ; "when_the_message_leaves_it_out")]
    fn an_announced_call_that_cannot_run_ends(replies: Vec<Reply>, expected: &[&str]) {
        let (trigger, cancel) = CancelToken::new();
        let provider = AnnouncingProvider {
            replies: replies.into(),
            cancel: Some(trigger).into(),
        };
        let (tx, rx) = flume::unbounded();
        let empty_tools = &json!([]);
        let _ = smol::block_on(stream_with_retry(
            &provider,
            test_conversation(),
            &Model::from_id(ModelId::new("ollama", "qwen3")),
            &[],
            "",
            || empty_tools,
            &own_ids(),
            &EventSender::new(tx),
            &cancel,
            ModelSettings::default(),
            None,
            instant_retry(),
            &RequestDeliveryTracker::new(),
            &|| Ok(()),
        ));
        let events: Vec<_> = rx
            .drain()
            .filter_map(|envelope| match envelope.event {
                AgentEvent::ToolPending { call, .. } => Some(format!("+{}", call.id)),
                AgentEvent::ToolDone(done) => {
                    assert!(done.is_error && done.cut_short);
                    assert_eq!(&*done.tool, "bash");
                    Some(format!("-{}", done.call.id))
                }
                AgentEvent::Retry { .. } => Some("retry".into()),
                _ => None,
            })
            .collect();
        assert_eq!(events, expected);
    }

    struct PooledServer {
        keys: &'static [&'static str],
        current: std::sync::atomic::AtomicUsize,
        status: u16,
        relents_for: Option<&'static str>,
        seen: std::sync::Mutex<Vec<String>>,
    }

    impl PooledServer {
        fn new(keys: usize, status: u16, relents_for: Option<&'static str>) -> Self {
            Self {
                keys: &POOL_KEYS[..keys],
                current: std::sync::atomic::AtomicUsize::new(0),
                status,
                relents_for,
                seen: std::sync::Mutex::default(),
            }
        }

        fn keys_seen(&self) -> Vec<String> {
            self.seen.lock().unwrap().clone()
        }
    }

    impl Provider for PooledServer {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            _: &'a [Message],
            _: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: ModelSettings,
            _: Option<&'a SessionRef>,
            _invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> makima_providers::provider::BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async move {
                let index = self.current.load(std::sync::atomic::Ordering::Relaxed);
                let key = self.keys[index % self.keys.len()].to_owned();
                let relents = self.relents_for == Some(key.as_str());
                self.seen.lock().unwrap().push(key);
                if !relents {
                    let retry = (self.status == RATE_LIMITED).then_some(RetryKind::RateLimit);
                    return Err(rejected(self.status, retry));
                }
                Ok(StreamResponse {
                    message: Message::user("ok".into()),
                    usage: makima_providers::TokenUsage::default(),
                    stop_reason: Some(makima_providers::StopReason::EndTurn),
                })
            })
        }

        fn key_count(&self) -> usize {
            self.keys.len()
        }

        fn rotate_key(&self) -> makima_providers::provider::BoxFuture<'_, bool> {
            let rotated = self.keys.len() > 1;
            if rotated {
                self.current
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Box::pin(async move { rotated })
        }
    }

    async fn send_pooled(server: &PooledServer) -> Result<StreamResponse, StreamError> {
        let (tx, _rx) = flume::unbounded();
        let model = Model::from_id(ModelId::new("ollama", "qwen3"));
        let empty_tools = &json!([]);
        stream_with_retry(
            server,
            test_conversation(),
            &model,
            &[Message::user("hi".into())],
            "",
            || empty_tools,
            &own_ids(),
            &EventSender::new(tx),
            &CancelToken::none(),
            ModelSettings::default(),
            None,
            no_budget(),
            &RequestDeliveryTracker::new(),
            &|| Ok(()),
        )
        .await
    }

    /// Each image takes at least one more poll, so a request that goes on with
    /// them is not done at the poll after the cancel.
    #[test]
    fn a_cancel_stops_a_request_whose_images_are_still_prepared() {
        const SIDE: u32 = 2000;
        const IMAGES: usize = 12;
        smol::block_on(async {
            let server = PooledServer::new(FULL_POOL, RATE_LIMITED, None);
            let mut model = Model::from_id(ModelId::new("ollama", "qwen3"));
            model.vision = Some(true);
            let images = (0..IMAGES).map(|_| noise_image(SIDE, 2)).collect();
            let messages = [Message::user_with_images(String::new(), images)];
            let (event_tx, _events) = flume::unbounded();
            let event_tx = EventSender::new(event_tx);
            let (trigger, cancel) = CancelToken::new();
            let tools = json!([]);
            let call_ids = own_ids();
            let delivery = RequestDeliveryTracker::new();
            let mut request = pin!(stream_with_retry(
                &server,
                test_conversation(),
                &model,
                &messages,
                "",
                || &tools,
                &call_ids,
                &event_tx,
                &cancel,
                ModelSettings::default(),
                None,
                no_budget(),
                &delivery,
                &|| Ok(()),
            ));
            assert!(poll_once(request.as_mut()).await.is_none());
            trigger.cancel();
            assert!(matches!(
                poll_once(request.as_mut()).await,
                Some(Err(StreamError::Cancelled { .. }))
            ));
            assert!(server.keys_seen().is_empty(), "nothing must be sent");
        });
    }

    #[test]
    fn a_fresh_key_is_tried_without_spending_the_retry_budget() {
        smol::block_on(async {
            let server = PooledServer::new(FULL_POOL, RATE_LIMITED, Some(POOL_KEYS[FULL_POOL - 1]));

            send_pooled(&server)
                .await
                .expect("the last key in the pool answers");

            assert_eq!(
                server.keys_seen(),
                POOL_KEYS,
                "the walk tries each key once, in the pool's order"
            );
        });
    }

    #[test_case(RATE_LIMITED, FULL_POOL  ; "a_rate_limit_walks_the_whole_pool")]
    #[test_case(UNAUTHORIZED, FULL_POOL  ; "unauthorized_walks_the_whole_pool")]
    #[test_case(FORBIDDEN, FULL_POOL     ; "forbidden_walks_the_whole_pool")]
    #[test_case(UNAUTHORIZED, SINGLE_KEY ; "a_lone_key_is_tried_once")]
    fn a_spent_pool_is_walked_once_and_then_gives_up(status: u16, keys: usize) {
        smol::block_on(async {
            let server = PooledServer::new(keys, status, None);

            let result = send_pooled(&server).await;

            assert!(result.is_err(), "no key in the pool is accepted");
            assert_eq!(server.keys_seen().len(), keys, "and no key is tried twice");
        });
    }

    enum AttemptEnd {
        Retryable,
        Terminal,
        Success,
    }

    /// Plays one `(marks, end)` per attempt and keeps every handle it got.
    struct DeliveryScript {
        attempts: std::sync::Mutex<std::vec::IntoIter<(bool, AttemptEnd)>>,
        handles: std::sync::Mutex<Vec<RequestDelivery>>,
    }

    impl Provider for DeliveryScript {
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
        ) -> makima_providers::provider::BoxFuture<'a, Result<StreamResponse, AgentError>> {
            let (marks, end) = self.attempts.lock().unwrap().next().unwrap();
            if marks {
                assert!(delivery.mark());
            }
            self.handles.lock().unwrap().push(delivery);
            Box::pin(async move {
                match end {
                    AttemptEnd::Retryable => {
                        Err(rejected(RATE_LIMITED, Some(RetryKind::RateLimit)))
                    }
                    AttemptEnd::Terminal => Err(rejected(UNAUTHORIZED, None)),
                    AttemptEnd::Success => Ok(StreamResponse {
                        message: Message::user("ok".into()),
                        usage: makima_providers::TokenUsage::default(),
                        stop_reason: Some(makima_providers::StopReason::EndTurn),
                    }),
                }
            })
        }
    }

    #[test_case(vec![(false, AttemptEnd::Retryable), (false, AttemptEnd::Success)], true ; "success_delivers_without_a_mark")]
    #[test_case(vec![(true, AttemptEnd::Retryable), (false, AttemptEnd::Terminal)], true ; "delivered_attempt_stays_delivered_after_a_failed_retry")]
    #[test_case(vec![(false, AttemptEnd::Retryable), (true, AttemptEnd::Terminal)], true ; "a_later_attempt_delivers")]
    #[test_case(vec![(false, AttemptEnd::Retryable), (false, AttemptEnd::Terminal)], false ; "failures_without_a_mark_stay_undelivered")]
    fn delivery_spans_the_logical_request(attempts: Vec<(bool, AttemptEnd)>, delivered: bool) {
        smol::block_on(async {
            let provider = DeliveryScript {
                attempts: std::sync::Mutex::new(attempts.into_iter()),
                handles: std::sync::Mutex::default(),
            };
            let tracker = RequestDeliveryTracker::new();
            let (tx, _rx) = flume::unbounded();
            let empty_tools = &json!([]);
            let _ = stream_with_retry(
                &provider,
                test_conversation(),
                &Model::from_id(ModelId::new("ollama", "qwen3")),
                &[Message::user("hi".into())],
                "",
                || empty_tools,
                &own_ids(),
                &EventSender::new(tx),
                &CancelToken::none(),
                ModelSettings::default(),
                None,
                instant_retry(),
                &tracker,
                &|| Ok(()),
            )
            .await;
            assert_eq!(tracker.is_delivered(), delivered);
            for handle in provider.handles.lock().unwrap().iter() {
                assert!(!handle.mark(), "a retired attempt cannot mark");
            }
            assert_eq!(tracker.is_delivered(), delivered);
        });
    }
}
