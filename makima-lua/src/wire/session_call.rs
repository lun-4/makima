//! What a frontend asks of a session, and who waits for the outcome.

use std::collections::{HashMap, HashSet};

use makima_agent::manager::AgentIncarnation;
use makima_agent::{AgentId, ImageSource, McpPromptRef};
use makima_protocol::acp::{CancelMeta, CancelParams, PromptWhen, SESSION_CANCEL, SESSION_PROMPT};
use makima_protocol::input::{Admission, AdmissionOutcome, Admitted, CancelOutcome, Cancelled};
use makima_protocol::method::{SUBSCRIBE, TOOL_BUF_RESYNC};
use makima_protocol::rpc::{CodecError, Message, Request, RequestId, Response, RpcError};
use makima_protocol::subscribe::{SubscribeParams, SubscribeResult};
use makima_protocol::tool::ToolBufResync;
use serde::Serialize;
use serde_json::{Value, to_value};

use super::convert::input::wire_prompt;
use super::encode_notification;

/// What the user sends an agent.
pub struct Prompt {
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

pub(super) type Reply<T> = flume::Sender<Result<T, String>>;

pub(super) struct SessionCall {
    method: &'static str,
    params: Value,
    expects: Expects,
}

enum Expects {
    Nothing,
    Answer(Reply<Value>),
    Admission(Reply<Admission>),
    Cancelled(AgentId, Reply<u64>),
    Replay,
}

impl SessionCall {
    pub(super) fn notify(
        method: &'static str,
        params: &impl Serialize,
    ) -> Result<Self, CodecError> {
        Self::new(method, params, Expects::Nothing)
    }

    pub(super) fn request(
        method: &'static str,
        params: &impl Serialize,
        reply: Reply<Value>,
    ) -> Result<Self, CodecError> {
        Self::new(method, params, Expects::Answer(reply))
    }

    pub(super) fn prompt(
        session_id: String,
        prompt: Prompt,
        reply: Reply<Admission>,
    ) -> Result<Self, CodecError> {
        let params = wire_prompt(session_id, prompt);
        Self::new(SESSION_PROMPT, &params, Expects::Admission(reply))
    }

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
        Self::new(SESSION_CANCEL, &params, Expects::Cancelled(agent, reply))
    }

    pub(super) fn resync(params: &ToolBufResync) -> Result<Self, CodecError> {
        Self::notify(TOOL_BUF_RESYNC, params)
    }

    /// Asks for the whole journal again.
    pub(super) fn replay(session_id: String) -> Result<Self, CodecError> {
        let params = SubscribeParams {
            session_id,
            after_ord: None,
            log_version: None,
        };
        Self::new(SUBSCRIBE, &params, Expects::Replay)
    }

    fn new(
        method: &'static str,
        params: &impl Serialize,
        expects: Expects,
    ) -> Result<Self, CodecError> {
        Ok(Self {
            method,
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
    admissions: HashMap<RequestId, Reply<Admission>>,
    cancels: Vec<(AgentId, Reply<u64>)>,
    replays: HashSet<RequestId>,
}

/// A call as it goes to the worker.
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
            Expects::Nothing => return Self::notification(method, &params),
            Expects::Cancelled(agent, reply) => {
                self.cancels.push((agent, reply));
                return Self::notification(method, &params);
            }
            Expects::Answer(reply) => {
                self.answers.insert(id.clone(), reply);
            }
            Expects::Admission(reply) => {
                self.admissions.insert(id.clone(), reply);
            }
            Expects::Replay => {
                self.replays.insert(id.clone());
            }
        }
        Ok(Outgoing {
            line: Message::Request(Request::new(id, method, &params)?).encode()?,
            answered: true,
        })
    }

    fn notification(method: &str, params: &Value) -> Result<Outgoing, CodecError> {
        Ok(Outgoing {
            line: encode_notification(method, params)?,
            answered: false,
        })
    }

    pub(super) fn admitted(&mut self, admitted: Admitted) {
        if let Some(reply) = self.admissions.remove(&admitted.request) {
            let _ = reply.send(match admitted.outcome {
                AdmissionOutcome::Admitted(admission) => Ok(admission),
                AdmissionOutcome::Refused(error) => Err(error),
            });
        }
    }

    pub(super) fn cancelled(&mut self, cancelled: Cancelled) {
        let waiting = self
            .cancels
            .iter()
            .position(|(agent, _)| *agent == cancelled.agent);
        if let Some(index) = waiting {
            let (_, reply) = self.cancels.remove(index);
            let _ = reply.send(match cancelled.outcome {
                CancelOutcome::Fence(fence) => Ok(fence),
                CancelOutcome::Refused(error) => Err(error),
            });
        }
    }

    /// Hands back the end of a replay. The end of a turn says nothing that its
    /// events did not.
    pub(super) fn answered(
        &mut self,
        response: Response,
    ) -> Option<Result<SubscribeResult, RpcError>> {
        let id = response.id.clone()?;
        if self.replays.remove(&id) {
            return Some(response.into_result());
        }
        if let Some(reply) = self.answers.remove(&id) {
            let _ = reply.send(response.into_result().map_err(|error| error.message));
        } else if let Some(reply) = self.admissions.remove(&id)
            && let Err(error) = response.into_result::<Value>()
        {
            let _ = reply.send(Err(error.message));
        }
        None
    }
}
