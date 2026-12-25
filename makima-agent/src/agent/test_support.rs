use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use makima_domain::id::SessionRef;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    AgentError, ContentBlock, ConversationEnd, Invocation, Message, Model, ModelSettings,
    ProviderEvent, RequestDelivery, Role, StopReason, StreamResponse, TokenUsage,
};
use serde_json::Value;

const RESPONSE_TEXT: &str = "response";

pub(crate) type Ended = (Arc<str>, ConversationEnd);

/// One request as the provider received it.
#[derive(Clone)]
pub(crate) struct Captured {
    pub(crate) model: String,
    pub(crate) messages: Vec<Message>,
    pub(crate) system: String,
    pub(crate) tools: Value,
    pub(crate) options: ModelSettings,
    pub(crate) invocation: Invocation,
}

/// Answers each request with the next scripted result, then with what
/// `fallback` builds once the script runs out, panicking when there is none.
/// Every request lands in `requests` as it is polled.
pub(crate) struct MockProvider {
    script: Mutex<VecDeque<Result<StreamResponse, AgentError>>>,
    fallback: Option<fn() -> StreamResponse>,
    capture: flume::Sender<Captured>,
    pub(crate) requests: flume::Receiver<Captured>,
    pub(crate) ended: (flume::Sender<Ended>, flume::Receiver<Ended>),
    pub(crate) renewed: Mutex<Vec<&'static str>>,
}

impl MockProvider {
    pub(crate) fn new(script: Vec<Result<StreamResponse, AgentError>>) -> Arc<Self> {
        Self::build(script, None)
    }

    pub(crate) fn replying(responses: Vec<StreamResponse>) -> Arc<Self> {
        Self::build(responses.into_iter().map(Ok).collect(), None)
    }

    pub(crate) fn replying_then(
        responses: Vec<StreamResponse>,
        fallback: fn() -> StreamResponse,
    ) -> Arc<Self> {
        Self::build(responses.into_iter().map(Ok).collect(), Some(fallback))
    }

    pub(crate) fn repeating(response: fn() -> StreamResponse) -> Arc<Self> {
        Self::build(Vec::new(), Some(response))
    }

    fn build(
        script: Vec<Result<StreamResponse, AgentError>>,
        fallback: Option<fn() -> StreamResponse>,
    ) -> Arc<Self> {
        let (capture, requests) = flume::unbounded();
        Arc::new(Self {
            script: Mutex::new(script.into()),
            fallback,
            capture,
            requests,
            ended: flume::unbounded(),
            renewed: Mutex::default(),
        })
    }
}

pub(crate) fn dyn_provider(provider: &Arc<MockProvider>) -> Arc<dyn Provider> {
    Arc::clone(provider) as Arc<dyn Provider>
}

impl Provider for MockProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        system: &'a str,
        tools: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        options: ModelSettings,
        _: Option<&'a SessionRef>,
        invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let _ = self.capture.send(Captured {
                model: model.id.to_string(),
                messages: messages.to_vec(),
                system: system.to_owned(),
                tools: tools.clone(),
                options,
                invocation: invocation.clone(),
            });
            let next = self.script.lock().unwrap().pop_front();
            next.or_else(|| self.fallback.map(|reply| Ok(reply())))
                .expect("MockProvider: no more responses")
        })
    }

    fn refresh_auth(&self) -> BoxFuture<'_, Result<(), AgentError>> {
        self.renewed.lock().unwrap().push("refresh");
        Box::pin(async { Ok(()) })
    }

    fn reload_auth(&self) -> BoxFuture<'_, Result<(), AgentError>> {
        self.renewed.lock().unwrap().push("reload");
        Box::pin(async { Ok(()) })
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

pub(crate) fn text_response(stop_reason: StopReason) -> StreamResponse {
    StreamResponse {
        message: Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text {
                text: RESPONSE_TEXT.into(),
            }],
            ..Default::default()
        },
        usage: TokenUsage::default(),
        stop_reason: Some(stop_reason),
    }
}
