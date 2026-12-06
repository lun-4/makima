use std::sync::{Arc, Mutex};

use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    AgentError, ContentBlock, ConversationEnd, Invocation, Message, Model, ProviderEvent,
    RequestDelivery, RequestOptions, Role, StopReason, StreamResponse, TokenUsage,
};
use makima_storage::id::SessionRef;
use serde_json::Value;

const RESPONSE_TEXT: &str = "response";

pub(crate) type Ended = (Arc<str>, ConversationEnd);

pub(crate) struct MockProvider {
    responses: Mutex<Vec<Result<StreamResponse, AgentError>>>,
    pub(crate) requests: Mutex<Vec<Vec<Message>>>,
    pub(crate) sessions: Mutex<Vec<Option<SessionRef>>>,
    pub(crate) invocations: Mutex<Vec<Invocation>>,
    pub(crate) ended: (flume::Sender<Ended>, flume::Receiver<Ended>),
}

impl MockProvider {
    pub(crate) fn new(responses: Vec<Result<StreamResponse, AgentError>>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(responses),
            requests: Mutex::new(Vec::new()),
            sessions: Mutex::new(Vec::new()),
            invocations: Mutex::new(Vec::new()),
            ended: flume::unbounded(),
        })
    }
}

pub(crate) fn dyn_provider(provider: &Arc<MockProvider>) -> Arc<dyn Provider> {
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
