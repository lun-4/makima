use std::env;
use std::sync::Arc;

use makima_config::AgentConfig;
use makima_providers::provider::Provider;
use makima_providers::{
    ContentBlock, ConversationEnd, IMAGE_PLACEHOLDER, InvocationPurpose, Message, Model,
    RequestDeliveryTracker, RequestOptions, Role, StreamResponse, TokenUsage,
};
use makima_storage::id::SessionRef;
use tracing::info;

use super::history::{History, remove_orphaned_tool_results};
use super::streaming::{
    Conversation, StreamError, end_conversation_detached, fresh_id, stream_with_retry,
};
use crate::actor::ActorHistory;
use crate::cancel::CancelToken;
use crate::{AgentError, AgentEvent, EventSender, TurnCompleteEvent};

const CONTINUE_AFTER_COMPACT: &str = "Continue with the next step; do not stop just because the turn ended, and only ask for clarification if you are genuinely blocked. If the summary contains a todo list, restore it with todo_write and keep it updated. If you learned important project context during this session, consider saving it to memory before it's lost.";

const MAX_RESERVED_PERCENT: u32 = 50;

fn percent_of(tokens: u32, percent: u32) -> u32 {
    (u64::from(tokens) * u64::from(percent) / 100) as u32
}

fn normalize(text: Option<&str>) -> Option<&str> {
    text.map(str::trim).filter(|t| !t.is_empty())
}

/// Config instructions steer every compaction, `request` only the one the user
/// asked for with `/compact <guidance>`, so both are kept and neither wins.
fn summary_prompt(config: &AgentConfig, request: Option<&str>) -> String {
    let extras = [
        normalize(config.compaction_instructions.as_deref()),
        normalize(request),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join("\n");
    if extras.is_empty() {
        return crate::prompt::COMPACTION_USER.to_string();
    }
    format!(
        "{}\n\nAdditional instructions:\n{extras}",
        crate::prompt::COMPACTION_USER
    )
}

pub(super) fn continue_message(config: &AgentConfig) -> String {
    match normalize(config.post_compaction_instructions.as_deref()) {
        Some(extra) => format!("{CONTINUE_AFTER_COMPACT}\n\n{extra}"),
        None => CONTINUE_AFTER_COMPACT.to_string(),
    }
}

/// `provider` writes the summary; `agent_provider` owns the conversation the
/// summary replaces.
#[allow(clippy::too_many_arguments)]
pub(super) async fn compact_history(
    provider: &Arc<dyn Provider>,
    agent_provider: &Arc<dyn Provider>,
    model: &Model,
    history: ActorHistory<'_>,
    event_tx: &EventSender,
    cancel: &CancelToken,
    config: &AgentConfig,
    instructions: Option<&str>,
    session_id: Option<&SessionRef>,
) -> Result<(TokenUsage, String), AgentError> {
    let event_tx = event_tx.without_output();
    let compact_start = std::time::Instant::now();
    let mut compaction_history: Vec<Message> = history.as_slice().to_vec();
    remove_orphaned_tool_results(&mut compaction_history);
    strip_images(&mut compaction_history);
    strip_thinking(&mut compaction_history);
    strip_old_tool_results(&mut compaction_history);
    compaction_history.push(Message::user(summary_prompt(config, instructions)));

    let result = summarize(
        provider,
        &history,
        model,
        compaction_history,
        &event_tx,
        cancel,
        session_id,
    )
    .await;
    finish_compact(
        result?,
        history,
        agent_provider,
        &event_tx,
        compact_start,
        model,
    )
    .await
}

/// Each attempt is its own conversation, because truncating the oldest round
/// changes the messages a conversation's link counts.
async fn summarize(
    provider: &Arc<dyn Provider>,
    history: &History,
    model: &Model,
    mut compaction_history: Vec<Message>,
    event_tx: &EventSender,
    cancel: &CancelToken,
    session_id: Option<&SessionRef>,
) -> Result<StreamResponse, AgentError> {
    let empty_tools = serde_json::json!([]);
    let max_attempts = 3;
    let mut last_error = None;

    for attempt in 0..max_attempts {
        let summary_id = fresh_id();
        let delivery = RequestDeliveryTracker::new();
        let kept = history
            .as_slice()
            .iter()
            .zip(&compaction_history)
            .take_while(|(kept, sent)| kept == sent)
            .count();
        let result = stream_with_retry(
            &**provider,
            Conversation {
                id: Arc::clone(&summary_id),
                purpose: InvocationPurpose::Compaction,
                agent_id: None,
                previous: history.branch(kept),
            },
            model,
            &compaction_history,
            crate::prompt::COMPACTION_SYSTEM,
            || &empty_tools,
            event_tx,
            cancel,
            RequestOptions::default(),
            session_id,
            makima_providers::retry::RetryPolicy::default(),
            &delivery,
        )
        .await;
        if delivery.is_delivered() {
            end_conversation_detached(provider, summary_id, ConversationEnd::Closed);
        }
        match result {
            Ok(response) => {
                if attempt > 0 {
                    info!(
                        attempt,
                        "compaction succeeded after truncating oldest rounds"
                    );
                }
                return Ok(response);
            }
            Err(StreamError::Other(e)) if e.is_context_overflow() && attempt < max_attempts - 1 => {
                last_error = Some(e);
                truncate_oldest_round(&mut compaction_history);
            }
            Err(e) => return Err(e.into()),
        }
    }

    Err(last_error.unwrap())
}

async fn finish_compact(
    response: StreamResponse,
    mut history: ActorHistory<'_>,
    agent_provider: &Arc<dyn Provider>,
    event_tx: &EventSender,
    compact_start: std::time::Instant,
    model: &Model,
) -> Result<(TokenUsage, String), AgentError> {
    // Swapping the history for a summary the model never wrote would throw the
    // session away for nothing.
    let Some(summary) = response.message.first_text_content().map(str::to_owned) else {
        return Err(AgentError::EmptySummary);
    };

    let new_history = vec![
        Message::user("What did we do so far?".into()),
        response.message.clone(),
    ];
    let previous = history
        .replace_compacted(new_history)
        .await
        .map_err(|error| AgentError::Config {
            message: error.to_string(),
        })?;
    if let Some(previous) = previous {
        end_conversation_detached(agent_provider, previous, ConversationEnd::Compacted);
    }
    let cost = model.billed_cost(&response.usage, false);
    history.record_usage(&model.id, response.usage, cost);
    let _ = event_tx.send(AgentEvent::TurnComplete(Box::new(TurnCompleteEvent {
        message: response.message,
        usage: response.usage,
        model: model.id.clone(),
        cost,
        context_size: Some(response.usage.output),
        context_window: model.context_window,
    })));
    info!(
        model = %model.id,
        duration_ms = compact_start.elapsed().as_millis() as u64,
        "compaction completed"
    );

    Ok((response.usage, summary))
}

#[allow(clippy::too_many_arguments)]
pub async fn compact(
    provider: &Arc<dyn Provider>,
    agent_provider: &Arc<dyn Provider>,
    model: &Model,
    mut history: ActorHistory<'_>,
    event_tx: &EventSender,
    cancel: &CancelToken,
    config: &AgentConfig,
    instructions: Option<&str>,
    session_id: Option<&SessionRef>,
) -> Result<(), AgentError> {
    let (usage, _summary) = compact_history(
        provider,
        agent_provider,
        model,
        history.reborrow(),
        event_tx,
        cancel,
        config,
        instructions,
        session_id,
    )
    .await?;
    if let Some(post) = normalize(config.post_compaction_instructions.as_deref()) {
        history
            .push(Message::synthetic(post.to_string()))
            .await
            .map_err(|error| AgentError::Config {
                message: error.to_string(),
            })?;
    }

    event_tx.send(AgentEvent::ControlComplete { usage })?;

    Ok(())
}

const MIN_OUTPUT_TOKENS: u32 = 4096;

pub(super) fn min_output(model: &Model) -> u32 {
    MIN_OUTPUT_TOKENS.min(model.max_output_tokens.unwrap_or(MIN_OUTPUT_TOKENS))
}

/// Reserving a whole [`AgentConfig::max_turn_output`] would guarantee more and
/// cost more: on a small window that is half the context, and compacting that
/// early hurts worse than the odd turn whose output budget gets trimmed.
///
/// Whatever the floor and the buffer work out to, [`MAX_RESERVED_PERCENT`] has
/// the last word, because a reservation that eats the window leaves compaction
/// nothing to compact into.
pub(super) fn reserved(model: &Model, config: &AgentConfig) -> u32 {
    config
        .compaction_buffer
        .resolve(model.context_window)
        .max(min_output(model))
        .min(percent_of(model.context_window, MAX_RESERVED_PERCENT))
}

/// What [`reserved`] leaves the transcript. Always a real number of tokens, so
/// `>=` against it is a threshold a session can sit below.
pub(super) fn usable(model: &Model, config: &AgentConfig) -> u32 {
    model.context_window - reserved(model, config)
}

pub(super) fn is_overflow(usage: &TokenUsage, model: &Model, config: &AgentConfig) -> bool {
    usage.context_tokens() >= usable(model, config)
}

fn strip_images(messages: &mut [Message]) {
    for msg in messages {
        for block in &mut msg.content {
            if matches!(block, ContentBlock::Image { .. }) {
                *block = ContentBlock::Text {
                    text: IMAGE_PLACEHOLDER.into(),
                };
            }
        }
    }
}

fn strip_thinking(messages: &mut [Message]) {
    for msg in messages {
        msg.content.retain(|block| !block.is_thinking());
    }
}

const TOOL_RESULT_PLACEHOLDER: &str = "[tool result]";
const KEEP_LAST_TOOL_RESULTS: usize = 3;

fn strip_old_tool_results(messages: &mut [Message]) {
    let total: usize = messages
        .iter()
        .flat_map(|m| &m.content)
        .filter(|b| matches!(b, ContentBlock::ToolResult { .. }))
        .count();

    let mut seen = 0;
    for msg in messages {
        for block in &mut msg.content {
            if let ContentBlock::ToolResult { content, .. } = block {
                if seen < total.saturating_sub(KEEP_LAST_TOOL_RESULTS) {
                    *content = TOOL_RESULT_PLACEHOLDER.into();
                }
                seen += 1;
            }
        }
    }
}

fn truncate_oldest_round(messages: &mut Vec<Message>) {
    if messages.len() <= 1 {
        return;
    }

    let removed_user = matches!(messages.remove(0).role, Role::User);
    if removed_user
        && messages.len() > 1
        && matches!(
            messages.first().map(|message| &message.role),
            Some(Role::Assistant)
        )
    {
        messages.remove(0);
    }
    remove_orphaned_tool_results(messages);

    while messages.len() > 1
        && matches!(
            messages.first().map(|message| &message.role),
            Some(Role::Assistant)
        )
    {
        messages.remove(0);
        remove_orphaned_tool_results(messages);
    }
}

pub(super) fn auto_compact_enabled() -> bool {
    env::var("MAKIMA_DISABLE_AUTOCOMPACT")
        .map(|v| v != "1" && v != "true")
        .unwrap_or(true)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use makima_providers::provider::BoxFuture;
    use makima_providers::{
        ContentBlock, ConversationLink, ConversationRelation, Invocation, Message, Model,
        ProviderEvent, RequestDelivery, RequestOptions, Role, StopReason, StreamResponse,
        TokenUsage,
    };
    use makima_storage::id::SessionRef;
    use serde_json::Value;
    use test_case::test_case;

    use super::*;
    use crate::actor::HistoryMutationError;
    use crate::journal::{JournalError, SessionJournal};
    use crate::{AgentConfig, AgentId};
    use makima_config::CompactionBuffer;

    type Ended = (Arc<str>, ConversationEnd);

    struct MockProvider {
        responses: Mutex<Vec<Result<StreamResponse, AgentError>>>,
        requests: Mutex<Vec<Vec<Message>>>,
        sessions: Mutex<Vec<Option<SessionRef>>>,
        invocations: Mutex<Vec<Invocation>>,
        ended: (flume::Sender<Ended>, flume::Receiver<Ended>),
    }

    impl MockProvider {
        fn new(responses: Vec<Result<StreamResponse, AgentError>>) -> Arc<Self> {
            Arc::new(Self {
                responses: Mutex::new(responses),
                requests: Mutex::new(Vec::new()),
                sessions: Mutex::new(Vec::new()),
                invocations: Mutex::new(Vec::new()),
                ended: flume::unbounded(),
            })
        }
    }

    fn dyn_provider(provider: &Arc<MockProvider>) -> Arc<dyn Provider> {
        Arc::clone(provider) as Arc<dyn Provider>
    }

    impl Provider for MockProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            messages: &'a [Message],
            _: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: RequestOptions,
            session_id: Option<&'a SessionRef>,
            invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            self.invocations.lock().unwrap().push(invocation.clone());
            Box::pin(async move {
                self.requests.lock().unwrap().push(messages.to_vec());
                self.sessions.lock().unwrap().push(session_id.cloned());
                let mut responses = self.responses.lock().unwrap();
                assert!(!responses.is_empty(), "MockProvider: no more responses");
                responses.remove(0)
            })
        }

        fn end_conversation(
            &self,
            conversation_id: &str,
            reason: ConversationEnd,
        ) -> BoxFuture<'_, ()> {
            let _ = self.ended.0.send((conversation_id.into(), reason));
            Box::pin(async {})
        }
    }

    const SUMMARY_FAILED: &str = "summary failed";
    const KEPT_HISTORY: &str = "history before compaction";

    #[test_case(false, false; "unsent_success")]
    #[test_case(false, true; "sent_success")]
    #[test_case(true, false; "unsent_rejected")]
    #[test_case(true, true; "sent_rejected")]
    fn compaction_completion_and_invalidation_require_published_history(reject: bool, sent: bool) {
        smol::block_on(async {
            let journal = Arc::new(SessionJournal::default());
            let agent = AgentId::generate();
            let mut history = History::new(vec![Message::user(KEPT_HISTORY.into())])
                .with_journal(agent, Arc::clone(&journal));
            if sent {
                history.mark_sent();
            }
            let before = history.snapshot().clone();
            let conversation = Arc::clone(history.conversation_id());
            if reject {
                let incarnation = journal.incarnation(agent);
                journal.set_incarnation(agent, incarnation.reservation.wrapping_add(1));
            }
            let provider = MockProvider::new(Vec::new());
            let (tx, rx) = flume::unbounded();
            let result = finish_compact(
                text_response(StopReason::EndTurn),
                ActorHistory::new(&mut history),
                &dyn_provider(&provider),
                &EventSender::new(tx),
                std::time::Instant::now(),
                &default_model(),
            )
            .await;
            let ended = provider.ended.1.clone();
            drop(provider);
            if reject {
                let expected =
                    HistoryMutationError::Publication(JournalError::StaleIncarnation(agent));
                assert!(
                    matches!(result, Err(AgentError::Config { message }) if message == expected.to_string())
                );
                assert_eq!(history.snapshot().epoch, before.epoch);
                assert_eq!(history.snapshot().messages, before.messages);
                assert_eq!(history.conversation_id(), &conversation);
                assert!(rx.try_recv().is_err());
                assert_eq!(ended.recv_async().await.ok(), None);
            } else {
                assert!(result.is_ok());
                assert!(history.snapshot().compacted);
                assert_ne!(history.snapshot().epoch, before.epoch);
                assert_ne!(history.conversation_id(), &conversation);
                assert!(matches!(
                    rx.try_recv().unwrap().event,
                    AgentEvent::TurnComplete(_)
                ));
                assert!(rx.try_recv().is_err());
                if sent {
                    assert_eq!(
                        ended.recv_async().await.unwrap(),
                        (conversation, ConversationEnd::Compacted)
                    );
                }
                assert_eq!(ended.recv_async().await.ok(), None);
            }
        });
    }

    fn default_model() -> Model {
        Model::from_spec("anthropic/claude-sonnet-4-20250514").unwrap()
    }

    fn small_context_model(context_window: u32) -> Model {
        let mut model = default_model();
        model.context_window = context_window;
        model
    }

    fn text_response(stop_reason: StopReason) -> StreamResponse {
        StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: "response".into(),
                }],
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: Some(stop_reason),
        }
    }

    #[test]
    fn compaction_does_not_capture_internal_summary_in_turn_output() {
        smol::block_on(async {
            const BEFORE: &str = "assistant before";
            const AFTER: &str = "assistant after";
            const EXPECTED: &str = "assistant beforeassistant after";
            let ticket = crate::TurnTicket::new(crate::TurnId::generate(), std::sync::Arc::new(()));
            let (tx, _rx) = flume::unbounded();
            let sender = EventSender::new(tx).with_output(ticket.output());
            sender
                .send(AgentEvent::TextDelta {
                    text: BEFORE.into(),
                })
                .unwrap();
            let provider = MockProvider::new(vec![Ok(text_response(StopReason::EndTurn))]);
            let mut history = History::new(vec![Message::user("work".into())]);
            compact_history(
                &dyn_provider(&provider),
                &dyn_provider(&provider),
                &default_model(),
                ActorHistory::new(&mut history),
                &sender,
                &CancelToken::none(),
                &AgentConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();
            sender
                .send(AgentEvent::TextDelta { text: AFTER.into() })
                .unwrap();
            ticket.resolve(crate::TurnOutcome::completed(
                crate::AgentId::generate(),
                ticket.turn_id(),
                TokenUsage::default(),
                1,
                crate::DoneReason::EndTurn,
            ));
            assert_eq!(ticket.peek_result().unwrap().text, EXPECTED);
        });
    }

    #[test]
    fn compact_forwards_session_to_provider() {
        smol::block_on(async {
            let provider = MockProvider::new(vec![Ok(text_response(StopReason::EndTurn))]);
            let session = SessionRef::generate();
            let mut history = History::new(vec![Message::user("work".into())]);
            let (raw_tx, _rx) = flume::unbounded();

            compact(
                &dyn_provider(&provider),
                &dyn_provider(&provider),
                &default_model(),
                ActorHistory::new(&mut history),
                &EventSender::new(raw_tx),
                &CancelToken::none(),
                &AgentConfig::default(),
                None,
                Some(&session),
            )
            .await
            .unwrap();

            assert_eq!(
                provider.sessions.lock().unwrap().as_slice(),
                &[Some(session)]
            );
        });
    }

    #[test]
    fn compact_replaces_history_with_summary() {
        smol::block_on(async {
            let provider = dyn_provider(&MockProvider::new(vec![Ok(text_response(
                StopReason::EndTurn,
            ))]));
            let model = default_model();
            let (raw_tx, _rx) = flume::unbounded();
            let mut history = History::new(vec![
                Message::user("first".into()),
                Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text {
                        text: "reply".into(),
                    }],
                    ..Default::default()
                },
            ]);

            compact(
                &provider,
                &provider,
                &model,
                ActorHistory::new(&mut history),
                &EventSender::new(raw_tx),
                &CancelToken::none(),
                &AgentConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();

            let msgs = history.as_slice();
            assert_eq!(msgs.len(), 2);
            assert!(matches!(msgs[0].role, Role::User));
            assert!(matches!(msgs[1].role, Role::Assistant));
        });
    }

    #[test]
    fn compaction_summarizes_under_its_own_id_and_rotates_the_agents() {
        smol::block_on(async {
            let summarizer = MockProvider::new(vec![Ok(text_response(StopReason::EndTurn))]);
            let agent = MockProvider::new(Vec::new());
            let mut history = History::new(vec![Message::user("work".into())]);
            history.mark_sent();
            let original = Arc::clone(history.conversation_id());
            let (raw_tx, _rx) = flume::unbounded();

            compact(
                &dyn_provider(&summarizer),
                &dyn_provider(&agent),
                &default_model(),
                ActorHistory::new(&mut history),
                &EventSender::new(raw_tx),
                &CancelToken::none(),
                &AgentConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();

            let summary = summarizer.invocations.lock().unwrap()[0].clone();
            assert_eq!(summary.purpose, InvocationPurpose::Compaction);
            assert_ne!(summary.conversation_id, original);
            assert_eq!(
                summary.previous,
                Some(ConversationLink {
                    id: Arc::clone(&original),
                    relation: ConversationRelation::Branches,
                    shared: 1,
                    cancelled: false,
                })
            );
            assert_eq!(
                summarizer.ended.1.recv_async().await.unwrap(),
                (summary.conversation_id, ConversationEnd::Closed)
            );
            assert_eq!(
                agent.ended.1.recv_async().await.unwrap(),
                (Arc::clone(&original), ConversationEnd::Compacted)
            );
            assert_ne!(history.conversation_id(), &original);
            assert_eq!(history.conversation().previous, None);
        });
    }

    #[test]
    fn undelivered_summary_is_not_ended() {
        smol::block_on(async {
            let summarizer = MockProvider::new(vec![Err(AgentError::Config {
                message: SUMMARY_FAILED.into(),
            })]);
            let ended = summarizer.ended.1.clone();
            let mut history = History::new(vec![Message::user("work".into())]);
            let (raw_tx, _rx) = flume::unbounded();

            let result = compact(
                &dyn_provider(&summarizer),
                &dyn_provider(&summarizer),
                &default_model(),
                ActorHistory::new(&mut history),
                &EventSender::new(raw_tx),
                &CancelToken::none(),
                &AgentConfig::default(),
                None,
                None,
            )
            .await;

            assert!(result.is_err());
            drop(summarizer);
            // Only a detached end call could still hold the provider, and
            // with it the sender.
            assert_eq!(ended.recv_async().await.ok(), None);
        });
    }

    #[test_case(vec![] ; "no_content")]
    #[test_case(vec![ContentBlock::Text { text: " \n".into() }] ; "blank_text")]
    fn compact_keeps_history_when_summary_has_no_text(content: Vec<ContentBlock>) {
        smol::block_on(async {
            let provider = MockProvider::new(vec![Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content,
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(StopReason::EndTurn),
            })]);
            const KEPT: &str = "first";
            let mut history = History::new(vec![Message::user(KEPT.into())]);
            let (raw_tx, rx) = flume::unbounded();

            let err = compact(
                &dyn_provider(&provider),
                &dyn_provider(&provider),
                &default_model(),
                ActorHistory::new(&mut history),
                &EventSender::new(raw_tx),
                &CancelToken::none(),
                &AgentConfig::default(),
                None,
                None,
            )
            .await
            .expect_err("empty summary must fail");

            assert!(matches!(err, AgentError::EmptySummary));
            assert!(rx.try_iter().all(|event| !matches!(
                event.event,
                AgentEvent::TurnComplete(_) | AgentEvent::ControlComplete { .. }
            )));
            assert_eq!(history.len(), 1);
            assert_eq!(history.as_slice()[0].user_text(), Some(KEPT));
        });
    }

    const CONFIG_EXTRA: &str = "Record anything that belongs in plan.md";
    const REQUEST_EXTRA: &str = "Keep the failing test names";
    const POST: &str = "Re-read plan.md and agent.md";

    /// `summary_prompt_merges_instructions` covers the merge, this one the
    /// wiring around it.
    #[test]
    fn compact_sends_instructions_and_appends_post() {
        smol::block_on(async {
            let provider = MockProvider::new(vec![Ok(text_response(StopReason::EndTurn))]);
            let mut history = History::new(vec![Message::user("work".into())]);
            let (raw_tx, _rx) = flume::unbounded();
            let config = AgentConfig {
                compaction_instructions: Some(CONFIG_EXTRA.into()),
                post_compaction_instructions: Some(POST.into()),
                ..Default::default()
            };

            compact(
                &dyn_provider(&provider),
                &dyn_provider(&provider),
                &default_model(),
                ActorHistory::new(&mut history),
                &EventSender::new(raw_tx),
                &CancelToken::none(),
                &config,
                Some(REQUEST_EXTRA),
                None,
            )
            .await
            .unwrap();

            let requests = provider.requests.lock().unwrap();
            assert!(matches!(
                &requests[0].last().unwrap().content[0],
                ContentBlock::Text { text }
                    if text.contains(CONFIG_EXTRA) && text.contains(REQUEST_EXTRA)
            ));
            assert!(matches!(
                &history.as_slice().last().unwrap().content[0],
                ContentBlock::Text { text } if text == POST
            ));
        });
    }

    #[test_case(None, None, false, false ; "no_instructions")]
    #[test_case(Some(CONFIG_EXTRA), None, true, false ; "config_only")]
    #[test_case(None, Some(REQUEST_EXTRA), false, true ; "request_only")]
    #[test_case(Some(CONFIG_EXTRA), Some(REQUEST_EXTRA), true, true ; "both_kept")]
    #[test_case(Some(CONFIG_EXTRA), Some("   "), true, false ; "blank_request_ignored")]
    #[test_case(Some(" \n "), Some(REQUEST_EXTRA), false, true ; "blank_config_ignored")]
    fn summary_prompt_merges_instructions(
        config_extra: Option<&str>,
        request: Option<&str>,
        has_config: bool,
        has_request: bool,
    ) {
        let config = AgentConfig {
            compaction_instructions: config_extra.map(str::to_string),
            ..Default::default()
        };
        let prompt = summary_prompt(&config, request);

        assert!(prompt.starts_with(crate::prompt::COMPACTION_USER));
        assert_eq!(
            prompt.len() > crate::prompt::COMPACTION_USER.len(),
            has_config || has_request
        );
        assert_eq!(prompt.contains(CONFIG_EXTRA), has_config);
        assert_eq!(prompt.contains(REQUEST_EXTRA), has_request);
    }

    #[test]
    fn compact_preparation_removes_orphan_result_and_tool_image() {
        use std::sync::Arc;

        use makima_providers::{ImageMediaType, ImageSource};

        smol::block_on(async {
            let provider = MockProvider::new(vec![Ok(text_response(StopReason::EndTurn))]);
            let image = ContentBlock::Image {
                source: ImageSource::new(ImageMediaType::Png, Arc::from("aGVsbG8=")),
            };
            let mut orphan = Message {
                role: Role::User,
                content: vec![tool_result("orphan"), image.clone()],
                ..Default::default()
            };
            orphan.content.push(ContentBlock::Text {
                text: "keep text".into(),
            });
            let chat_image = Message {
                role: Role::User,
                content: vec![image],
                ..Default::default()
            };
            let mut history = History::new(vec![orphan, chat_image]);
            let (raw_tx, _rx) = flume::unbounded();

            compact_history(
                &dyn_provider(&provider),
                &dyn_provider(&provider),
                &default_model(),
                ActorHistory::new(&mut history),
                &EventSender::new(raw_tx),
                &CancelToken::none(),
                &AgentConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();

            let requests = provider.requests.lock().unwrap();
            let request = &requests[0];
            assert!(
                !request
                    .iter()
                    .flat_map(|message| &message.content)
                    .any(|block| matches!(
                        block,
                        ContentBlock::ToolResult { .. } | ContentBlock::Image { .. }
                    ))
            );
            assert!(
                request.iter().flat_map(|message| &message.content).any(
                    |block| matches!(block, ContentBlock::Text { text } if text == "keep text")
                )
            );
            assert!(request.iter().flat_map(|message| &message.content).any(
                |block| matches!(block, ContentBlock::Text { text } if text == IMAGE_PLACEHOLDER)
            ));
        });
    }

    #[test_case(159_999, 0,       0,       0,      200_000, false ; "below_threshold")]
    #[test_case(160_000, 0,       0,       0,      200_000, true  ; "at_threshold")]
    #[test_case(100,     0,       0,       0,      100,     true  ; "tiny_context_window")]
    #[test_case(5_000,   165_000, 10_000,  0,      200_000, true  ; "cached_tokens_count_toward_overflow")]
    #[test_case(100_000, 0,       0,       80_000, 200_000, true  ; "output_tokens_count_toward_overflow")]
    #[test_case(262_144, 0,       0,       0,      262_144, true  ; "equal_context_and_max_output")]
    #[test_case(51_199,  0,       0,       0,      64_000,  false ; "small_window_below_scaled_threshold")]
    #[test_case(51_200,  0,       0,       0,      64_000,  true  ; "small_window_at_scaled_threshold")]
    #[test_case(2_047,   0,       0,       0,      4_096,   false ; "llama_cpp_default_window_is_usable")]
    #[test_case(2_048,   0,       0,       0,      4_096,   true  ; "llama_cpp_default_window_still_compacts")]
    #[test_case(0,       0,       0,       0,      1_024,   false ; "an_empty_transcript_never_overflows")]
    fn overflow_detection(
        input: u32,
        cache_read: u32,
        cache_creation: u32,
        output: u32,
        ctx_window: u32,
        expected: bool,
    ) {
        let model = small_context_model(ctx_window);
        let usage = TokenUsage {
            input,
            output,
            cache_read,
            cache_creation,
        };
        assert_eq!(
            is_overflow(&usage, &model, &AgentConfig::default()),
            expected
        );
    }

    #[test_case(CompactionBuffer::Tokens(10_000), 53_999, false ; "explicit_tokens_below")]
    #[test_case(CompactionBuffer::Tokens(10_000), 54_000, true  ; "explicit_tokens_honored")]
    #[test_case(CompactionBuffer::Percent(50),    32_000, true  ; "explicit_percent_at_threshold")]
    fn overflow_with_explicit_buffer(buffer: CompactionBuffer, input: u32, expected: bool) {
        let model = small_context_model(64_000);
        let usage = TokenUsage {
            input,
            ..Default::default()
        };
        let config = AgentConfig {
            compaction_buffer: buffer,
            ..Default::default()
        };
        assert_eq!(is_overflow(&usage, &model, &config), expected);
    }

    #[test]
    fn strip_images_replaces_with_placeholder() {
        use makima_providers::{ImageMediaType, ImageSource};
        use std::sync::Arc;
        let source = ImageSource::new(ImageMediaType::Png, Arc::from("abc"));
        let mut messages = vec![Message::user_with_images("hello".into(), vec![source])];
        strip_images(&mut messages);
        assert_eq!(messages[0].content.len(), 2);
        assert!(
            matches!(&messages[0].content[0], ContentBlock::Text { text } if text == IMAGE_PLACEHOLDER)
        );
        assert!(matches!(&messages[0].content[1], ContentBlock::Text { text } if text == "hello"));
    }

    #[test]
    fn strip_thinking_removes_thinking_blocks() {
        let mut messages = vec![Message {
            role: Role::Assistant,
            content: vec![
                ContentBlock::Thinking {
                    thinking: "hmm".into(),
                    signature: Some("sig".into()),
                },
                ContentBlock::Text {
                    text: "hello".into(),
                },
                ContentBlock::RedactedThinking {
                    data: "opaque".into(),
                },
            ],
            ..Default::default()
        }];
        strip_thinking(&mut messages);
        assert_eq!(messages[0].content.len(), 1);
        assert!(matches!(&messages[0].content[0], ContentBlock::Text { text } if text == "hello"));
    }

    #[test]
    fn strip_old_tool_results_keeps_newest() {
        let mut messages = vec![Message {
            role: Role::User,
            content: vec![
                ContentBlock::ToolResult {
                    tool_use_id: "t1".into(),
                    content: "old result 1".into(),
                    is_error: false,
                },
                ContentBlock::ToolResult {
                    tool_use_id: "t2".into(),
                    content: "old result 2".into(),
                    is_error: false,
                },
                ContentBlock::ToolResult {
                    tool_use_id: "t3".into(),
                    content: "keep 1".into(),
                    is_error: false,
                },
                ContentBlock::ToolResult {
                    tool_use_id: "t4".into(),
                    content: "keep 2".into(),
                    is_error: false,
                },
                ContentBlock::ToolResult {
                    tool_use_id: "t5".into(),
                    content: "keep 3".into(),
                    is_error: false,
                },
                ContentBlock::Text {
                    text: "keep me".into(),
                },
            ],
            ..Default::default()
        }];
        strip_old_tool_results(&mut messages);
        assert_eq!(messages[0].content.len(), 6);
        assert!(
            matches!(&messages[0].content[0], ContentBlock::ToolResult { content, tool_use_id, .. } if content == TOOL_RESULT_PLACEHOLDER && tool_use_id == "t1")
        );
        assert!(
            matches!(&messages[0].content[1], ContentBlock::ToolResult { content, tool_use_id, .. } if content == TOOL_RESULT_PLACEHOLDER && tool_use_id == "t2")
        );
        assert!(
            matches!(&messages[0].content[2], ContentBlock::ToolResult { content, tool_use_id, .. } if content == "keep 1" && tool_use_id == "t3")
        );
        assert!(
            matches!(&messages[0].content[3], ContentBlock::ToolResult { content, tool_use_id, .. } if content == "keep 2" && tool_use_id == "t4")
        );
        assert!(
            matches!(&messages[0].content[4], ContentBlock::ToolResult { content, tool_use_id, .. } if content == "keep 3" && tool_use_id == "t5")
        );
        assert!(
            matches!(&messages[0].content[5], ContentBlock::Text { text } if text == "keep me")
        );
    }

    fn tool_use(id: &str) -> Message {
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use(id, "bash", serde_json::json!({}))],
            ..Default::default()
        }
    }

    fn tool_result(id: &str) -> ContentBlock {
        ContentBlock::ToolResult {
            tool_use_id: id.into(),
            content: "output".into(),
            is_error: false,
        }
    }

    #[track_caller]
    fn assert_tool_results_have_calls(messages: &[Message]) {
        for (index, message) in messages.iter().enumerate() {
            for block in &message.content {
                let ContentBlock::ToolResult { tool_use_id, .. } = block else {
                    continue;
                };
                assert!(matches!(message.role, Role::User));
                assert!(index > 0);
                assert!(
                    messages[index - 1]
                        .tool_uses()
                        .any(|(id, _, _)| id == tool_use_id)
                );
            }
        }
    }

    #[test]
    fn compact_history_retries_without_reproduced_orphan() {
        smol::block_on(async {
            const TOOL_USE_ID: &str = "call_dMZDTpEfz2JxMvFbqFHua1Zy";

            let provider = MockProvider::new(vec![
                Err(AgentError::Api {
                    status: 413,
                    message: "prompt is too long".into(),
                    retry_after: None,
                    overflow: true,
                    retry: None,
                }),
                Ok(text_response(StopReason::EndTurn)),
            ]);
            let mut history = History::new(vec![
                Message::user("request".into()),
                tool_use(TOOL_USE_ID),
                Message {
                    role: Role::User,
                    content: vec![tool_result(TOOL_USE_ID)],
                    ..Default::default()
                },
                Message::user("prompt".into()),
            ]);
            let (raw_tx, _rx) = flume::unbounded();

            compact_history(
                &dyn_provider(&provider),
                &dyn_provider(&provider),
                &default_model(),
                ActorHistory::new(&mut history),
                &EventSender::new(raw_tx),
                &CancelToken::none(),
                &AgentConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();

            let requests = provider.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert!(requests[0]
                .iter()
                .flat_map(|message| &message.content)
                .any(|block| matches!(block, ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == TOOL_USE_ID)));
            assert!(
                !requests[1]
                    .iter()
                    .flat_map(|message| &message.content)
                    .any(|block| matches!(block, ContentBlock::ToolResult { .. }))
            );
        });
    }

    #[test]
    fn compaction_keeps_observation_before_dependent_reply() {
        smol::block_on(async {
            let provider = MockProvider::new(vec![Ok(text_response(StopReason::EndTurn))]);
            let mut history = History::new(vec![
                Message::observation("[monitor] build failed".into()),
                Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text {
                        text: "I will fix it".into(),
                    }],
                    ..Default::default()
                },
            ]);
            let (raw_tx, _rx) = flume::unbounded();

            compact_history(
                &dyn_provider(&provider),
                &dyn_provider(&provider),
                &default_model(),
                ActorHistory::new(&mut history),
                &EventSender::new(raw_tx),
                &CancelToken::none(),
                &AgentConfig::default(),
                None,
                None,
            )
            .await
            .unwrap();

            let requests = provider.requests.lock().unwrap();
            assert!(requests[0][0].is_observation());
            assert!(matches!(requests[0][1].role, Role::Assistant));
        });
    }

    #[test]
    fn truncate_oldest_round_preserves_text_beside_orphan() {
        let mut messages = vec![
            Message::user("request".into()),
            tool_use("expected"),
            Message {
                role: Role::User,
                content: vec![
                    tool_result("mismatched"),
                    ContentBlock::Text {
                        text: "keep me".into(),
                    },
                ],
                ..Default::default()
            },
            Message::user("prompt".into()),
        ];

        truncate_oldest_round(&mut messages);
        assert_tool_results_have_calls(&messages);

        assert_eq!(messages.len(), 2);
        assert!(
            matches!(&messages[0].content[..], [ContentBlock::Text { text }] if text == "keep me")
        );
        assert_tool_results_have_calls(&messages);
    }

    #[test]
    fn truncate_oldest_round_removes_single_user_message() {
        let mut messages = vec![
            Message::user("first".into()),
            Message::user("second".into()),
        ];
        truncate_oldest_round(&mut messages);
        assert_tool_results_have_calls(&messages);
        assert_eq!(messages.len(), 1);
        assert!(matches!(&messages[0].content[0], ContentBlock::Text { text } if text == "second"));
    }

    #[test]
    fn truncate_oldest_round_removes_assistant_tool_pair() {
        let mut messages = vec![
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use("t1", "bash", serde_json::json!({}))],
                ..Default::default()
            },
            Message {
                role: Role::User,
                content: vec![ContentBlock::ToolResult {
                    tool_use_id: "t1".into(),
                    content: "output".into(),
                    is_error: false,
                }],
                ..Default::default()
            },
            Message::user("keep me".into()),
        ];
        truncate_oldest_round(&mut messages);
        assert_tool_results_have_calls(&messages);
        assert_eq!(messages.len(), 1);
        assert!(
            matches!(&messages[0].content[0], ContentBlock::Text { text } if text == "keep me")
        );
    }

    #[test]
    fn truncate_oldest_round_removes_assistant_without_matching_tool_result() {
        let mut messages = vec![
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use("t1", "bash", serde_json::json!({}))],
                ..Default::default()
            },
            Message::user("no tool result".into()),
        ];
        truncate_oldest_round(&mut messages);
        assert_tool_results_have_calls(&messages);
        assert_eq!(messages.len(), 1);
        assert!(
            matches!(&messages[0].content[0], ContentBlock::Text { text } if text == "no tool result")
        );
    }

    #[test]
    fn truncate_oldest_round_noop_on_single_message() {
        let mut messages = vec![Message::user("only".into())];
        truncate_oldest_round(&mut messages);
        assert_tool_results_have_calls(&messages);
        assert_eq!(messages.len(), 1);
    }

    #[test]
    fn truncate_oldest_round_removes_plain_assistant() {
        let mut messages = vec![
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: "reply".into(),
                }],
                ..Default::default()
            },
            Message::user("keep me".into()),
        ];
        truncate_oldest_round(&mut messages);
        assert_tool_results_have_calls(&messages);
        assert_eq!(messages.len(), 1);
        assert!(
            matches!(&messages[0].content[0], ContentBlock::Text { text } if text == "keep me")
        );
    }

    #[test]
    fn truncate_oldest_round_consecutive_assistants_drains_until_user() {
        // [User, Assistant(no tools), Assistant(tools), User(results)] drains 2,
        // leaving Assistant-first — keep draining until first is User.
        let mut messages = vec![
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text {
                    text: "plain reply".into(),
                }],
                ..Default::default()
            },
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use("t1", "bash", serde_json::json!({}))],
                ..Default::default()
            },
            Message {
                role: Role::User,
                content: vec![ContentBlock::ToolResult {
                    tool_use_id: "t1".into(),
                    content: "output".into(),
                    is_error: false,
                }],
                ..Default::default()
            },
            Message::user("keep me".into()),
        ];
        truncate_oldest_round(&mut messages);
        assert_tool_results_have_calls(&messages);
        assert_eq!(messages.len(), 1);
        assert!(
            matches!(&messages[0].content[..], [ContentBlock::Text { text }] if text == "keep me")
        );
    }
}
