//! What a frontend asks of a session, and who waits for the outcome.

use std::collections::{HashMap, HashSet};
use std::mem;

use makima_agent::manager::AgentIncarnation;
use makima_agent::{AgentId, ImageSource, McpPromptRef};
use makima_protocol::acp::{
    CancelMeta, CancelParams, PromptResult, PromptWhen, SESSION_CANCEL, SESSION_PROMPT,
};
use makima_protocol::aside::{AsideCancel, AsideNews, AsideNewsParams, AsideParams};
use makima_protocol::command::{
    CommandNews, CommandOutcome, CommandRunParams, CompleteParams, CompletionUpdate,
    FrontendRequest,
};
use makima_protocol::input::{
    Admission, AdmissionOutcome, Admitted, CancelOutcome, Cancelled, ShellNews, ShellNewsParams,
};
use makima_protocol::login::{LoginNews, LoginNewsParams, LoginParams};
use makima_protocol::method::{
    ASIDE, ASIDE_CANCEL, COMMANDS_COMPLETE, COMMANDS_RUN, JOURNAL_REPLAY, LOGIN, Method,
    PLAN_APPROVE, RequestMethod, SESSION_HOLD, SHELL_RUN, TOOL_BUF_RESYNC,
};
use makima_protocol::plan::{ApproveParams, Approved};
use makima_protocol::rpc::{CodecError, Message, Request, RequestId, Response, RpcError};
use makima_protocol::subscribe::{SessionParams, SubscribeResult};
use makima_protocol::tool::ToolBufResync;
use serde_json::{Value, to_value};

use super::convert::input::wire_prompt;
use super::encode_notification;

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

/// What came of an approval. It takes its place among the session's events:
/// the implementation's own come after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovalNews {
    pub approval: u64,
    pub result: Result<Approved, String>,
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
    Approval(ApprovalNews),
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
    Aside {
        aside: u64,
        news: flume::Sender<AsideNews>,
        taken: Reply<Value>,
    },
    Completion {
        completion: u64,
        question: u64,
        updates: flume::Sender<CompletionUpdate>,
    },
    Login {
        login: u64,
        news: flume::Sender<LoginNews>,
    },
    Approval(u64),
    Command,
    Replay,
}

impl SessionCall {
    pub(super) fn notify<M: Method>(params: &M::Params) -> Result<Self, CodecError> {
        Self::new::<M>(params, Expects::Nothing)
    }

    pub(super) fn request<M: RequestMethod>(
        params: &M::Params,
        reply: Reply<Value>,
    ) -> Result<Self, CodecError> {
        Self::new::<M>(params, Expects::Answer(reply))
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

    /// What comes of the question goes to {news}.
    pub(super) fn aside(
        params: &AsideParams,
        news: flume::Sender<AsideNews>,
        taken: Reply<Value>,
    ) -> Result<Self, CodecError> {
        let expects = Expects::Aside {
            aside: params.aside,
            news,
            taken,
        };
        Self::new::<ASIDE>(params, expects)
    }

    pub(super) fn login(
        params: &LoginParams,
        news: flume::Sender<LoginNews>,
    ) -> Result<Self, CodecError> {
        let login = params.login;
        Self::new::<LOGIN>(params, Expects::Login { login, news })
    }

    pub(super) fn complete(
        params: &CompleteParams,
        updates: flume::Sender<CompletionUpdate>,
    ) -> Result<Self, CodecError> {
        let expects = Expects::Completion {
            completion: params.completion,
            question: params.question,
            updates,
        };
        Self::new::<COMMANDS_COMPLETE>(params, expects)
    }

    pub(super) fn run_command(params: &CommandRunParams) -> Result<Self, CodecError> {
        Self::new::<COMMANDS_RUN>(params, Expects::Command)
    }

    pub(super) fn approve(params: &ApproveParams) -> Result<Self, CodecError> {
        Self::new::<PLAN_APPROVE>(params, Expects::Approval(params.approval))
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
    asides: HashMap<u64, flume::Sender<AsideNews>>,
    logins: HashMap<u64, flume::Sender<LoginNews>>,
    /// With the last question of each.
    completions: HashMap<u64, (u64, flume::Sender<CompletionUpdate>)>,
    approvals: HashMap<RequestId, u64>,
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
    pub(super) approvals: Vec<u64>,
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
            Expects::Completion {
                completion,
                question,
                updates,
            } => {
                self.completions
                    .retain(|_, (_, updates)| !updates.is_disconnected());
                self.completions.insert(completion, (question, updates));
                return Self::notification(method, &params);
            }
            Expects::Login { login, news } => {
                self.logins.insert(login, news);
                return Self::notification(method, &params);
            }
            Expects::Answer(reply) => {
                self.answers.insert(id.clone(), reply);
            }
            Expects::Admission(prompt, reply) => {
                self.prompts.insert(id.clone(), prompt);
                self.admissions.insert(id.clone(), reply);
            }
            Expects::Aside { aside, news, taken } => {
                self.asides.retain(|_, news| !news.is_disconnected());
                self.asides.insert(aside, news);
                self.answers.insert(id.clone(), taken);
            }
            Expects::Approval(approval) => {
                self.approvals.insert(id.clone(), approval);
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
            approvals: lost.approvals.into_values().collect(),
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

    /// Answers what ends a question whose answer nobody reads any more.
    pub(super) fn aside(
        &mut self,
        params: AsideNewsParams,
    ) -> Result<Option<SessionCall>, CodecError> {
        let AsideNewsParams {
            session_id,
            aside,
            news,
        } = params;
        let over = news.is_over();
        let read = self
            .asides
            .get(&aside)
            .is_some_and(|reader| reader.send(news).is_ok());
        if over || !read {
            self.asides.remove(&aside);
        }
        (!over && !read)
            .then(|| SessionCall::notify::<ASIDE_CANCEL>(&AsideCancel { session_id, aside }))
            .transpose()
    }

    pub(super) fn login(&mut self, params: LoginNewsParams) {
        let LoginNewsParams {
            session_id: _,
            login,
            news,
        } = params;
        let over = news.is_over();
        let Some(reader) = self.logins.get(&login) else {
            return;
        };
        if reader.send(news).is_err() || over {
            self.logins.remove(&login);
        }
    }

    /// Drops the answer to a question that is not the last one.
    pub(super) fn completed(&mut self, update: CompletionUpdate) {
        let (completion, finished) = (update.completion, update.finished);
        let Some((_, updates)) = self
            .completions
            .get(&completion)
            .filter(|(question, _)| *question == update.question)
        else {
            return;
        };
        if updates.send(update).is_err() || finished {
            self.completions.remove(&completion);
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
        if let Some(approval) = self.approvals.remove(&id) {
            let result = response.into_result().map_err(|error| error.message);
            return Some(Settled::Approval(ApprovalNews { approval, result }));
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
