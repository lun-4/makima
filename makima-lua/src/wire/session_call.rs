//! What a frontend asks of a session, and who waits for the outcome.

use std::collections::{HashMap, HashSet};
use std::mem;

use makima_agent::manager::AgentIncarnation;
use makima_agent::{AgentId, ImageSource, McpPromptRef};
use makima_protocol::acp::{
    CancelMeta, CancelParams, PromptResult, PromptWhen, SESSION_CANCEL, SESSION_PROMPT,
};
use makima_protocol::command::{CommandNews, CommandOutcome, CommandRunParams, FrontendRequest};
use makima_protocol::input::{
    Admission, AdmissionOutcome, Admitted, CancelOutcome, Cancelled, ShellNews, ShellNewsParams,
};
use makima_protocol::method::{
    COMMANDS_RUN, JOURNAL_REPLAY, Method, SESSION_HOLD, SHELL_RUN, TOOL_BUF_RESYNC,
};
use makima_protocol::rpc::{CodecError, Message, Request, RequestId, Response, RpcError};
use makima_protocol::subscribe::{SessionParams, SubscribeResult};
use makima_protocol::tool::ToolBufResync;
use serde_json::{Value, to_value};

use super::asking::Telling;
use super::convert::input::wire_prompt;
use super::encode_notification;
use super::session::Removed;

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

/// What a client hears of commands. It takes its place among the session's
/// events: those of a turn that a command starts come after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandEvent {
    /// What came of a command that this client ran.
    Ran(Result<CommandOutcome, String>),
    News(CommandNews),
    /// Answered with [`SessionClient::answer_frontend`].
    ///
    /// [`SessionClient::answer_frontend`]: super::SessionClient::answer_frontend
    Frontend(RequestId, FrontendRequest),
}

/// A prompt of this client that its agent took in and then threw away while it
/// waited, for a stop or a rewind. It is nowhere in the conversation.
#[derive(Debug, Clone, PartialEq)]
pub struct DroppedPrompt {
    pub agent: AgentId,
    pub text: String,
    pub images: Vec<ImageSource>,
}

/// An answer that nobody waits for on its own.
pub(super) enum Settled {
    Dropped(DroppedPrompt),
    Command(Result<CommandOutcome, String>),
    Replay(Result<SubscribeResult, RpcError>),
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
    Admission(DroppedPrompt, Reply<Admission>),
    Cancelled(AgentId, Reply<u64>),
    Command,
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

    pub(super) fn prompt(
        session_id: String,
        prompt: Prompt,
        reply: Reply<Admission>,
    ) -> Result<Self, CodecError> {
        let kept = DroppedPrompt {
            agent: prompt.agent,
            text: prompt.text.clone(),
            images: prompt.images.clone(),
        };
        let params = wire_prompt(session_id, prompt);
        Self::new::<SESSION_PROMPT>(&params, Expects::Admission(kept, reply))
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
        Self::new::<SESSION_CANCEL>(&params, Expects::Cancelled(agent, reply))
    }

    pub(super) fn run_command(params: &CommandRunParams) -> Result<Self, CodecError> {
        Self::new::<COMMANDS_RUN>(params, Expects::Command)
    }

    pub(super) fn resync(params: &ToolBufResync) -> Result<Self, CodecError> {
        Self::notify::<TOOL_BUF_RESYNC>(params)
    }

    /// Asks for the whole journal again.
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
    admissions: HashMap<RequestId, Reply<Admission>>,
    /// Until their turns are over.
    prompts: HashMap<RequestId, DroppedPrompt>,
    cancels: Vec<(AgentId, Reply<u64>)>,
    commands: HashSet<RequestId>,
    replays: HashSet<RequestId>,
    /// The commands of the user that run, by their own ids.
    shells: HashSet<String>,
    /// What the client said last. A lost connection does not change it.
    pub(super) held: bool,
}

/// Calls that somebody hears of among the events. Whoever waits for another
/// one learns of its end from its channel.
pub(super) struct LostCalls {
    pub(super) commands: usize,
    pub(super) shells: HashSet<String>,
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
                match method {
                    SHELL_RUN => self.shells.extend(params["id"].as_str().map(str::to_owned)),
                    SESSION_HOLD => self.held = params["held"] == true,
                    _ => {}
                }
                return Self::notification(method, &params);
            }
            Expects::Cancelled(agent, reply) => {
                self.cancels.push((agent, reply));
                return Self::notification(method, &params);
            }
            Expects::Answer(reply) => {
                self.answers.insert(id.clone(), reply);
            }
            Expects::Admission(prompt, reply) => {
                self.prompts.insert(id.clone(), prompt);
                self.admissions.insert(id.clone(), reply);
            }
            Expects::Command => {
                self.commands.insert(id.clone());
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

    pub(super) fn lose(&mut self) -> LostCalls {
        let lost = mem::replace(
            self,
            Self {
                held: self.held,
                ..Self::default()
            },
        );
        LostCalls {
            commands: lost.commands.len(),
            shells: lost.shells,
        }
    }

    pub(super) fn shell(&mut self, news: &ShellNewsParams) {
        if let ShellNews::Done { .. } = news.news {
            self.shells.remove(&news.id);
        }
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

    /// Gives what ended with it and nobody else hears of, if this client asked
    /// for it.
    pub(super) fn cancelled(&mut self, cancelled: Cancelled) -> Vec<DroppedPrompt> {
        let waiting = self
            .cancels
            .iter()
            .position(|(agent, _)| *agent == cancelled.agent);
        let Some(index) = waiting else {
            return Vec::new();
        };
        let (agent, reply) = self.cancels.remove(index);
        let _ = reply.send(match cancelled.outcome {
            CancelOutcome::Fence(fence) => Ok(fence),
            CancelOutcome::Refused(error) => Err(error),
        });
        let dropped = cancelled.dropped.into_iter();
        let dropped = dropped.filter_map(Removed::from_wire);
        let dropped = dropped.map(|Removed { text, images }| DroppedPrompt {
            agent,
            text,
            images,
        });
        dropped.collect()
    }

    /// The end of a turn says nothing that its events did not, unless its
    /// prompt was thrown away.
    pub(super) fn answered(&mut self, response: Response) -> Option<Settled> {
        let id = response.id.clone()?;
        if self.replays.remove(&id) {
            return Some(Settled::Replay(response.into_result()));
        }
        if self.commands.remove(&id) {
            let ran = response.into_result().map_err(|error| error.message);
            return Some(Settled::Command(ran));
        }
        if let Some(prompt) = self.prompts.remove(&id) {
            let result = response.into_result::<PromptResult>();
            if let Some(reply) = self.admissions.remove(&id)
                && let Err(error) = result
            {
                let _ = reply.send(Err(error.message));
                return None;
            }
            let is_dropped = result
                .ok()
                .and_then(|result| result.meta)
                .is_some_and(|meta| meta.dropped);
            return is_dropped.then_some(Settled::Dropped(prompt));
        }
        if let Some(reply) = self.answers.remove(&id) {
            let _ = reply.send(response.into_result().map_err(|error| error.message));
        }
        None
    }
}
