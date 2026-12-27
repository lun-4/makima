//! What the agents of a session ask, from the event that asked to the answer
//! that lets them go on.

mod broker;

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex};

use futures_lite::future::or;
use makima_agent::permissions::PermissionAnswer;
use makima_agent::session::{
    AnswerKey as AgentKey, AnswerRouter, SessionEvent, SessionSubscription,
};
use makima_agent::{AgentEvent, Envelope, SubagentInfo};
use makima_commands::CommandError;
use makima_config::ToolKey;
use makima_domain::LockExt;
use makima_protocol::acp::{
    PermissionOption, PermissionParams, PermissionToolCall, SESSION_REQUEST_PERMISSION,
};
use makima_protocol::ask::{
    AnswerKey, Answered, AuthRequiredParams, PermissionMeta, QuestionParams, QuestionResult,
};
use makima_protocol::command::STALE_TARGET_CODE;
use makima_protocol::event::Subagent;
use makima_protocol::hello::ClientId;
use makima_protocol::method::{self, AUTH_REQUIRED, QUESTION, Route, read};
use makima_protocol::rpc::{
    CodecError, INVALID_PARAMS, Message, Request, RequestId, Response, RpcError,
};
use serde::de::Error as _;
use serde_json::{Error, Value, json};

use super::convert::ask::{OPTIONS, agent_key, permission_answer, permission_result, wire_key};
use super::convert::event::{subagent_info, wire_subagent};
use super::{encode_error, encode_result};
use crate::session_commands::FrontendReply;
use crate::tool_calls::SessionSource;
use broker::AskBroker;
pub(super) use broker::Effect;

const NOT_AN_ANSWER: &str = "the answer to a question is an object";
const UNSHOWABLE_CODE: i64 = -32014;
/// Followed by a number. Keeps these requests apart from the asks.
const FRONTEND_REQUEST: &str = "frontend-";

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Ask {
    session_id: String,
    key: AnswerKey,
    /// `None` when the root agent asks.
    subagent: Option<Box<Subagent>>,
    kind: AskKind,
}

#[derive(Debug, Clone, PartialEq)]
enum AskKind {
    Permission {
        /// Tool call id.
        id: String,
        tool: String,
        scopes: Vec<String>,
    },
    Question {
        /// Tool call id.
        id: String,
        questions: Value,
    },
    AuthRequired,
}

impl Ask {
    /// `None` when {envelope} asks nothing.
    fn of(session_id: &str, envelope: &Envelope) -> Option<Self> {
        let (key, kind) = match &envelope.event {
            AgentEvent::PermissionRequest {
                call,
                ask,
                tool,
                scopes,
                ..
            } => (
                ask,
                AskKind::Permission {
                    id: call.id.clone(),
                    tool: tool.to_string(),
                    scopes: scopes.clone(),
                },
            ),
            AgentEvent::Question {
                call,
                ask,
                questions,
            } => (
                ask,
                AskKind::Question {
                    id: call.id.clone(),
                    questions: questions.clone(),
                },
            ),
            AgentEvent::AuthRequired { ask } => (ask, AskKind::AuthRequired),
            _ => return None,
        };
        Some(Self {
            session_id: session_id.to_owned(),
            key: wire_key(key),
            subagent: envelope.subagent.clone().map(wire_subagent).map(Box::new),
            kind,
        })
    }

    fn request(&self, id: RequestId) -> Result<String, CodecError> {
        let Self {
            session_id,
            key,
            subagent,
            kind,
        } = self;
        let (session_id, ask, subagent) = (session_id.clone(), *key, subagent.clone());
        let request = match kind {
            AskKind::Permission {
                id: call,
                tool,
                scopes,
            } => Request::new(
                id,
                SESSION_REQUEST_PERMISSION,
                &PermissionParams {
                    session_id,
                    tool_call: PermissionToolCall {
                        tool_call_id: call.clone(),
                        title: [tool.as_str()]
                            .into_iter()
                            .chain(scopes.iter().map(String::as_str))
                            .collect::<Vec<_>>()
                            .join(" "),
                    },
                    options: OPTIONS
                        .iter()
                        .map(|&(kind, name)| PermissionOption {
                            option_id: kind,
                            name: name.to_owned(),
                            kind,
                        })
                        .collect(),
                    meta: PermissionMeta {
                        ask,
                        tool: tool.clone(),
                        scopes: scopes.clone(),
                        subagent,
                    },
                },
            ),
            AskKind::Question {
                id: call,
                questions,
            } => Request::new(
                id,
                QUESTION,
                &QuestionParams {
                    session_id,
                    ask,
                    subagent,
                    id: call.clone(),
                    questions: questions.clone(),
                },
            ),
            AskKind::AuthRequired => Request::new(
                id,
                AUTH_REQUIRED,
                &AuthRequiredParams {
                    session_id,
                    ask,
                    subagent,
                },
            ),
        };
        Message::Request(request?).encode()
    }

    /// {response} as the waiting agent reads it.
    fn payload(&self, response: Response) -> Result<String, RpcError> {
        match self.kind {
            AskKind::Permission { .. } => response
                .into_result()
                .map(|result| permission_answer(result).encode()),
            AskKind::Question { .. } => {
                let QuestionResult { answer } = response.into_result()?;
                if !answer.is_object() {
                    return Err(RpcError::new(INVALID_PARAMS, NOT_AN_ANSWER));
                }
                Ok(answer.to_string())
            }
            AskKind::AuthRequired => response.into_result::<Value>().map(|_| String::new()),
        }
    }
}

/// The open asks of every session of a worker, and the clients they went to.
#[derive(Clone, Default)]
pub(super) struct Asks(Arc<Mutex<Hub>>);

#[derive(Default)]
struct Hub {
    broker: AskBroker,
    /// What reaches a client next to the events of one session.
    outlets: HashMap<(ClientId, String), flume::Sender<Effect>>,
    /// Where the answer to an open ask goes.
    routers: HashMap<AnswerKey, AnswerRouter>,
    /// Those that a [`SessionAsks`] looks after.
    followed: Vec<AnswerRouter>,
    /// Closes with the last open ask.
    settled: Option<flume::Sender<()>>,
    /// What commands ask of one client.
    frontend: HashMap<RequestId, FrontendAsk>,
    last_frontend: u64,
    last_outlet: u64,
}

struct FrontendAsk {
    client: ClientId,
    /// The outlet it went through.
    outlet: u64,
    reply: FrontendReply,
}

impl Hub {
    fn deliver(&mut self, effects: Vec<Effect>) {
        for effect in effects {
            let (client, session_id) = effect.target();
            if let Some(outlet) = self.outlets.get(&(client, session_id.to_owned())) {
                let _ = outlet.send(effect);
            }
        }
        if !self.broker.has_open() {
            self.settled = None;
        }
    }

    fn withdraw(&mut self, key: AnswerKey) {
        self.routers.remove(&key);
        let effects = self.broker.withdraw(|ask| ask.key == key);
        self.deliver(effects);
    }
}

impl Asks {
    /// {client} follows the session from now on, in place of an earlier time
    /// it did, and gets what is open.
    pub(super) fn attach(
        &self,
        client: ClientId,
        name: &str,
        session_id: &str,
        router: AnswerRouter,
    ) -> AskOutlet {
        let (outlet, effects) = flume::unbounded();
        let mut hub = self.0.lock_unpoisoned();
        hub.broker.detach(client, session_id);
        hub.outlets.insert((client, session_id.to_owned()), outlet);
        let open = hub.broker.attach(client, session_id, name.to_owned());
        hub.deliver(open);
        hub.last_outlet += 1;
        let id = hub.last_outlet;
        drop(hub);
        AskOutlet {
            id,
            client,
            asks: self.clone(),
            session_id: session_id.to_owned(),
            router,
            effects,
        }
    }

    pub(super) fn detach(&self, client: ClientId, session_id: &str) {
        let mut hub = self.0.lock_unpoisoned();
        hub.broker.detach(client, session_id);
        hub.outlets.remove(&(client, session_id.to_owned()));
    }

    /// {client} is gone. What it was asked waits for the others.
    pub(super) fn leave(&self, client: ClientId) {
        let mut hub = self.0.lock_unpoisoned();
        hub.broker.leave(client);
        hub.outlets.retain(|(attached, _), _| *attached != client);
    }

    /// `None` when somebody looks after the same agents already.
    pub(super) fn follow(&self, session_id: &str, source: AskSource) -> Option<SessionAsks> {
        let mut hub = self.0.lock_unpoisoned();
        if hub
            .followed
            .iter()
            .any(|router| router.same_router(&source.router))
        {
            return None;
        }
        hub.followed.push(source.router.clone());
        drop(hub);
        Some(SessionAsks {
            asks: self.clone(),
            session_id: session_id.to_owned(),
            source,
        })
    }

    /// Asks every client what {envelope} asks, unless they were asked or
    /// nobody waits for the answer any more.
    fn open(&self, session_id: &str, router: &AnswerRouter, envelope: &Envelope) {
        let Some(ask) = Ask::of(session_id, envelope) else {
            return;
        };
        let mut hub = self.0.lock_unpoisoned();
        // Under the lock: an ask given up later is withdrawn after this.
        if !router.is_pending(&agent_key(ask.key)) {
            return;
        }
        hub.routers.insert(ask.key, router.clone());
        let sends = hub.broker.ask(ask);
        hub.deliver(sends);
    }

    fn withdraw(&self, key: &AgentKey) {
        self.0.lock_unpoisoned().withdraw(wire_key(key));
    }

    /// The agents behind {router} are gone.
    fn end(&self, router: &AnswerRouter) {
        let mut hub = self.0.lock_unpoisoned();
        hub.followed
            .retain(|followed| !followed.same_router(router));
        let gone: Vec<AnswerKey> = hub
            .routers
            .iter()
            .filter(|(_, answers)| answers.same_router(router))
            .map(|(key, _)| *key)
            .collect();
        for key in gone {
            hub.withdraw(key);
        }
    }

    /// Hands the answer of {client} to the agent, unless another client was
    /// faster. An error, or an answer that makes no sense, is no answer.
    pub(super) fn respond(&self, client: ClientId, response: Response) {
        let Some(request) = response.id.clone() else {
            return tracing::warn!("response to no request");
        };
        let mut hub = self.0.lock_unpoisoned();
        if let Entry::Occupied(asked) = hub.frontend.entry(request.clone())
            && asked.get().client == client
        {
            let FrontendAsk { reply, .. } = asked.remove();
            let _ = reply.send(response.into_result().map_err(frontend_error));
            return;
        }
        let (key, payload) = match hub.broker.asked(client, &request) {
            Ok(ask) => (ask.key, ask.payload(response)),
            Err(error) => return tracing::debug!(%error, ?request, "late response"),
        };
        let payload = match payload {
            Ok(payload) => payload,
            Err(error) => {
                tracing::warn!(%error, ?key, "a client did not answer");
                let _ = hub.broker.decline(client, &request);
                return;
            }
        };
        let taken = hub
            .routers
            .get(&key)
            .is_some_and(|router| router.answer(agent_key(key), payload).is_ok());
        if !taken {
            return hub.withdraw(key);
        }
        if let Ok(resolved) = hub.broker.answer(client, &request) {
            hub.routers.remove(&key);
            hub.deliver(resolved.effects);
        }
    }

    /// Resolves once no agent waits for an answer.
    pub(super) async fn settled(&self) {
        loop {
            let waiting = {
                let mut hub = self.0.lock_unpoisoned();
                if !hub.broker.has_open() {
                    return;
                }
                let (settled, waiting) = flume::bounded(1);
                hub.settled = Some(settled);
                waiting
            };
            let _ = waiting.recv_async().await;
        }
    }
}

/// Where the asks of a session come from and what became of them.
pub(super) struct AskSource {
    router: AnswerRouter,
    events: SessionSubscription,
    withdrawn: flume::Receiver<AgentKey>,
}

impl AskSource {
    /// Subscribes at once, so nothing after this call is missed.
    pub(super) fn new(source: &SessionSource) -> Self {
        let router = source.services.answers.clone();
        Self {
            events: source.events.asks(),
            withdrawn: router.watch_withdrawn(),
            router,
        }
    }

    pub(super) fn router(&self) -> AnswerRouter {
        self.router.clone()
    }
}

/// Looks after the asks of one session for as long as it has agents, whether a
/// client is attached or not.
pub(super) struct SessionAsks {
    asks: Asks,
    session_id: String,
    source: AskSource,
}

enum Woken {
    Event(Option<Box<SessionEvent>>),
    Withdrawn(Option<AgentKey>),
}

impl SessionAsks {
    fn open(&self, envelope: &Envelope) {
        let router = &self.source.router;
        self.asks.open(&self.session_id, router, envelope);
    }

    pub(super) async fn run(self) {
        while self.next().await {}
    }

    /// Handles the next ask, or the next that was given up. False once the
    /// agents are gone.
    pub(super) async fn next(&self) -> bool {
        let AskSource {
            router,
            events,
            withdrawn,
        } = &self.source;
        let next = or(
            async { Woken::Withdrawn(withdrawn.recv_async().await.ok()) },
            async { Woken::Event(events.next().await.map(Box::new)) },
        )
        .await;
        match next {
            Woken::Event(Some(event)) => {
                let SessionEvent::Agent(envelope) = *event;
                self.open(&envelope);
            }
            Woken::Withdrawn(Some(key)) => self.asks.withdraw(&key),
            Woken::Event(None) | Woken::Withdrawn(None) => {
                self.asks.end(router);
                return false;
            }
        }
        true
    }

    /// Handles what [`Self::next`] would not wait for.
    #[cfg(debug_assertions)]
    pub(super) fn catch_up(&self) {
        while let Some(SessionEvent::Agent(envelope)) = self.source.events.try_next() {
            self.open(&envelope);
        }
        for key in self.source.withdrawn.try_iter() {
            self.asks.withdraw(&key);
        }
    }
}

/// The asks of one session on their way to one client.
pub(super) struct AskOutlet {
    /// Tells it apart from a later one of the same client.
    id: u64,
    client: ClientId,
    asks: Asks,
    session_id: String,
    router: AnswerRouter,
    effects: flume::Receiver<Effect>,
}

impl AskOutlet {
    /// The session's stream got to {envelope}, maybe before its
    /// [`SessionAsks`] did.
    pub(super) fn open(&self, envelope: &Envelope) {
        self.asks.open(&self.session_id, &self.router, envelope);
    }

    pub(super) fn try_next(&self) -> Option<Effect> {
        self.effects.try_recv().ok()
    }

    /// `None` once another outlet took its place.
    pub(super) async fn next(&self) -> Option<Effect> {
        self.effects.recv_async().await.ok()
    }

    /// The request that {reply} is the answer to. It fails once this outlet is
    /// gone.
    pub(super) fn expect(&self, reply: FrontendReply) -> RequestId {
        let mut hub = self.asks.0.lock_unpoisoned();
        hub.last_frontend += 1;
        let request = RequestId::Text(format!("{FRONTEND_REQUEST}{}", hub.last_frontend));
        let ask = FrontendAsk {
            client: self.client,
            outlet: self.id,
            reply,
        };
        hub.frontend.insert(request.clone(), ask);
        request
    }
}

impl Drop for AskOutlet {
    fn drop(&mut self) {
        let mut hub = self.asks.0.lock_unpoisoned();
        hub.frontend.retain(|_, ask| ask.outlet != self.id);
    }
}

/// What a frontend hears about the asks of its session.
pub enum AskNews {
    Asked(Box<Asked>),
    /// Another client was faster.
    Answered(Answered),
    /// Nobody waits for the answer any more.
    Withdrawn(AnswerKey),
}

pub struct Asked {
    pub key: AnswerKey,
    /// `None` when the root agent asks.
    pub subagent: Option<SubagentInfo>,
    pub question: AskedFor,
}

pub enum AskedFor {
    Permission {
        tool: ToolKey,
        scopes: Vec<String>,
    },
    /// The `question` tool's own JSON.
    Answers(Value),
    /// To log in again.
    Login,
}

#[derive(Debug, Clone)]
pub enum AskAnswer {
    Permission(PermissionAnswer),
    /// The JSON object the `question` tool reads back.
    Answers(Value),
    LoggedIn,
    /// This frontend cannot show the ask, so it waits for another one.
    Unshowable(String),
}

impl AskAnswer {
    pub(super) fn encode(self, id: RequestId) -> Result<String, CodecError> {
        match self {
            Self::Permission(answer) => encode_result(id, &permission_result(answer)),
            Self::Answers(answer) => encode_result(id, &QuestionResult { answer }),
            Self::LoggedIn => encode_result(id, &()),
            Self::Unshowable(error) => encode_error(id, RpcError::new(UNSHOWABLE_CODE, error)),
        }
    }

    /// The result in JSON, or the code and the text of an error.
    pub fn into_result(self) -> Result<String, (i64, String)> {
        let result = match self {
            Self::Permission(answer) => json!(permission_result(answer)),
            Self::Answers(answer) => json!(QuestionResult { answer }),
            Self::LoggedIn => Value::Null,
            Self::Unshowable(error) => return Err((UNSHOWABLE_CODE, error)),
        };
        Ok(result.to_string())
    }
}

pub(super) fn is_ask(method: &str) -> bool {
    method::find(method)
        .is_some_and(|method| method.is_request && method.route == Route::FromSession)
}

fn frontend_error(error: RpcError) -> CommandError {
    if error.code == STALE_TARGET_CODE {
        CommandError::StaleTarget
    } else {
        CommandError::Producer(error.message.into())
    }
}

/// What a request that [`is_ask`] asks the user.
pub fn asked(method: &str, params: Value) -> Result<Asked, CodecError> {
    let (key, subagent, question) = match method {
        SESSION_REQUEST_PERMISSION => {
            let PermissionMeta {
                ask,
                tool,
                scopes,
                subagent,
            } = read::<SESSION_REQUEST_PERMISSION>(params)?.meta;
            let tool = ToolKey::parse(&tool).map_err(Error::custom)?;
            (ask, subagent, AskedFor::Permission { tool, scopes })
        }
        QUESTION => {
            let QuestionParams {
                session_id: _,
                ask,
                subagent,
                id: _,
                questions,
            } = read::<QUESTION>(params)?;
            (ask, subagent, AskedFor::Answers(questions))
        }
        AUTH_REQUIRED => {
            let AuthRequiredParams {
                session_id: _,
                ask,
                subagent,
            } = read::<AUTH_REQUIRED>(params)?;
            (ask, subagent, AskedFor::Login)
        }
        _ => return Err(Error::custom(format!("{method} asks nothing")).into()),
    };
    Ok(Asked {
        key,
        subagent: subagent.map(|subagent| subagent_info(*subagent)),
        question,
    })
}
