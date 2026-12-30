//! What a frontend asks of a session, and who waits for the outcome.

use std::collections::{HashMap, HashSet};

#[cfg(test)]
use makima_agent::manager::AgentIncarnation;
#[cfg(test)]
use makima_agent::{AgentId, ImageSource, McpPromptRef};
#[cfg(test)]
use makima_protocol::acp::{
    CancelMeta, CancelParams, PromptResult, PromptWhen, SESSION_CANCEL, SESSION_PROMPT,
};
use makima_protocol::command::{CommandNews, FrontendRequest};
#[cfg(test)]
use makima_protocol::input::{Admission, AdmissionOutcome, Admitted, CancelOutcome, Cancelled};
#[cfg(test)]
use makima_protocol::method::JOURNAL_REPLAY;
use makima_protocol::method::{Method, SESSION_HOLD};
use makima_protocol::rpc::{CodecError, Message, Request, RequestId, Response, RpcError};
#[cfg(test)]
use makima_protocol::subscribe::SessionParams;
use makima_protocol::subscribe::SubscribeResult;
use serde_json::{Value, to_value};

use super::asking::Telling;
#[cfg(test)]
use super::convert::input::wire_prompt;
use super::encode_notification;

#[cfg(test)]
pub(super) struct Prompt {
    pub agent: AgentId,
    /// Refuses the prompt when another activation of the agent took over.
    pub incarnation: Option<AgentIncarnation>,
    pub text: String,
    pub images: Vec<ImageSource>,
    pub mcp_prompt: Option<Box<McpPromptRef>>,
    pub when: PromptWhen,
    /// The last run shown, by a frontend that shows none now. The prompt can
    /// then start one.
    pub shown: Option<u64>,
    /// The frontend draws the text itself when the prompt starts a run.
    pub draws: bool,
}

/// What a client hears of commands. It takes its place among the session's
/// events: those of a turn that a command starts come after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandEvent {
    News(CommandNews),
    /// Answered with [`SessionClient::answer_frontend`].
    ///
    /// [`SessionClient::answer_frontend`]: super::SessionClient::answer_frontend
    Frontend(RequestId, FrontendRequest),
}

pub(super) type Reply<T> = flume::Sender<Result<T, String>>;

pub(super) struct SessionCall {
    method: &'static str,
    params: Value,
    expects: Expects,
}

enum Expects {
    Nothing,
    Answer(Reply<Value>),
    #[cfg(test)]
    Admission(Reply<Admission>),
    #[cfg(test)]
    Cancelled(AgentId, Reply<u64>),
    #[cfg(test)]
    Replay,
}

impl SessionCall {
    pub(super) fn notify<M: Method>(params: &M::Params) -> Result<Self, CodecError> {
        Self::new::<M>(params, Expects::Nothing)
    }

    pub(super) fn request(method: &'static str, params: Value, reply: Reply<Value>) -> Self {
        Self {
            method,
            params,
            expects: Expects::Answer(reply),
        }
    }

    pub(super) fn tell(Telling { method, params }: Telling) -> Self {
        Self {
            method,
            params,
            expects: Expects::Nothing,
        }
    }

    #[cfg(test)]
    pub(super) fn prompt(
        session_id: String,
        prompt: Prompt,
        reply: Reply<Admission>,
    ) -> Result<Self, CodecError> {
        let params = wire_prompt(session_id, prompt);
        Self::new::<SESSION_PROMPT>(&params, Expects::Admission(reply))
    }

    #[cfg(test)]
    pub(super) fn cancel(
        session_id: String,
        agent: AgentId,
        displayed: u64,
        reply: Reply<u64>,
    ) -> Result<Self, CodecError> {
        let params = CancelParams {
            session_id,
            meta: CancelMeta {
                agent: Some(agent),
                displayed,
            },
        };
        Self::new::<SESSION_CANCEL>(&params, Expects::Cancelled(agent, reply))
    }

    /// Asks for the whole journal again.
    #[cfg(test)]
    pub(super) fn replay(session_id: String) -> Result<Self, CodecError> {
        Self::new::<JOURNAL_REPLAY>(&SessionParams { session_id }, Expects::Replay)
    }

    fn new<M: Method>(params: &M::Params, expects: Expects) -> Result<Self, CodecError> {
        Ok(Self {
            method: M::NAME,
            params: to_value(params)?,
            expects,
        })
    }
}

/// The calls of one session that wait for their outcome. Dropping one fails
/// its caller.
#[derive(Default)]
pub(super) struct OpenCalls {
    answers: HashMap<RequestId, Reply<Value>>,
    #[cfg(test)]
    admissions: HashMap<RequestId, Reply<Admission>>,
    #[cfg(test)]
    cancels: Vec<(AgentId, Reply<u64>)>,
    replays: HashSet<RequestId>,
    /// What the client said last. A lost connection does not change it.
    pub(super) held: bool,
}

pub(super) struct Outgoing {
    pub(super) line: String,
    /// A response will come.
    pub(super) answered: bool,
}

impl OpenCalls {
    pub(super) fn open(
        &mut self,
        id: RequestId,
        call: SessionCall,
    ) -> Result<Outgoing, CodecError> {
        let SessionCall {
            method,
            params,
            expects,
        } = call;
        match expects {
            Expects::Nothing => {
                if method == SESSION_HOLD {
                    self.held = params["held"] == true;
                }
                return Self::notification(method, &params);
            }
            #[cfg(test)]
            Expects::Cancelled(agent, reply) => {
                self.cancels.push((agent, reply));
                return Self::notification(method, &params);
            }
            Expects::Answer(reply) => {
                self.answers.insert(id.clone(), reply);
            }
            #[cfg(test)]
            Expects::Admission(reply) => {
                self.admissions.insert(id.clone(), reply);
            }
            #[cfg(test)]
            Expects::Replay => {
                self.replays.insert(id.clone());
            }
        }
        Ok(Outgoing {
            line: Message::Request(Request::new(id, method, &params)?).encode()?,
            answered: true,
        })
    }

    /// Whoever waits for an answer learns of it from its channel.
    pub(super) fn lose(&mut self) {
        *self = Self {
            held: self.held,
            ..Self::default()
        };
    }

    fn notification(method: &str, params: &Value) -> Result<Outgoing, CodecError> {
        Ok(Outgoing {
            line: encode_notification(method, params)?,
            answered: false,
        })
    }

    #[cfg(test)]
    pub(super) fn admitted(&mut self, admitted: Admitted) {
        if let Some(reply) = self.admissions.remove(&admitted.request) {
            let _ = reply.send(match admitted.outcome {
                AdmissionOutcome::Admitted(admission) => Ok(admission),
                AdmissionOutcome::Refused(error) => Err(error),
            });
        }
    }

    #[cfg(test)]
    pub(super) fn cancelled(&mut self, cancelled: Cancelled) {
        let mut waiting = self.cancels.iter();
        let Some(index) = waiting.position(|(agent, _)| *agent == cancelled.agent) else {
            return;
        };
        let (_, reply) = self.cancels.remove(index);
        let _ = reply.send(match cancelled.outcome {
            CancelOutcome::Fence(fence) => Ok(fence),
            CancelOutcome::Refused(error) => Err(error),
        });
    }

    /// Gives what came of a replay.
    pub(super) fn answered(
        &mut self,
        response: Response,
    ) -> Option<Result<SubscribeResult, RpcError>> {
        let id = response.id.clone()?;
        if self.replays.remove(&id) {
            return Some(response.into_result());
        }
        // One that was admitted is answered when its turn is over, which its events told.
        #[cfg(test)]
        if let Some(reply) = self.admissions.remove(&id) {
            if let Err(error) = response.into_result::<PromptResult>() {
                let _ = reply.send(Err(error.message));
            }
            return None;
        }
        if let Some(reply) = self.answers.remove(&id) {
            let _ = reply.send(response.into_result().map_err(|error| error.message));
        }
        None
    }
}
