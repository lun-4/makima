//! What a client asks and tells the worker about a session. Nothing here sends it: whoever has the way
//! to the worker does, and [reads](Asking::read) the answer with what was asked.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use makima_agent::AgentId;
use makima_agent::manager::AgentIncarnation;
use makima_domain::id::MakimaId;
use makima_domain::{ModelId, ModelSelectionPatch};
use makima_protocol::command::{CompleteParams, CompletionEvent, CompletionEventParams};
use makima_protocol::config::{ConfigureChange, ConfigureParams, Configured};
use makima_protocol::input::{
    BackgroundParams, BackgroundResult, DraftParams, TitleParams, WakeParams,
};
use makima_protocol::login::{LoginAnswer, LoginParams};
use makima_protocol::method::{
    COMMANDS_COMPLETE, COMMANDS_COMPLETE_EVENT, LOGIN, LOGIN_ANSWER, LOGIN_CANCEL, MODELS_ASSIGN,
    MODELS_CAPABILITIES, Method, PLAN_APPROVE, PLAN_APPROVE_CANCEL, PLAN_READ, REWIND,
    REWIND_CANCEL, REWIND_COMMIT, RequestMethod, SESSION_BACKGROUND, SESSION_CONFIGURE,
    SESSION_DRAFT, SESSION_INTERRUPTED, SESSION_PLAN, SESSION_SAVE, SESSION_SYNC, SESSION_TITLE,
    SESSION_WAKE, TOOL_HEADERS,
};
use makima_protocol::model::{AssignTierParams, CapabilitiesParams, TierAssignment};
use makima_protocol::plan::{
    ApproveCancel, ApproveParams, Approved, PlanChange, PlanContent, PlanParams, PlanReadParams,
};
use makima_protocol::rewind::{
    RewindCancel, RewindCommit, RewindParams, RewindResult, RewindTarget,
};
use makima_protocol::session::Interrupted;
use makima_protocol::subscribe::SessionParams;
use makima_protocol::tool::{ToolHeader, ToolHeaders, ToolHeadersParams};
use makima_providers::{ModelCapabilities, ModelTier};
use serde_json::{Value, from_value, json};

use super::convert::input::wire_incarnation;
use super::convert::model::{model_capabilities, wire_tier};

static NEXT_APPROVAL: AtomicU64 = AtomicU64::new(1);
static NEXT_LOGIN: AtomicU64 = AtomicU64::new(1);

type Read<T> = Box<dyn FnOnce(Value) -> Result<T, String> + Send>;

/// A request whose answer reads as `T`.
pub struct Asking<T> {
    pub method: &'static str,
    pub params: Value,
    read: Read<T>,
}

/// Something that nobody answers.
pub struct Telling {
    pub method: &'static str,
    pub params: Value,
}

/// Where the conversation of an agent can go back to. The agent stays idle until this is committed or
/// cancelled.
#[derive(Debug, Clone, PartialEq)]
pub struct RewindOffer {
    pub agent: AgentId,
    pub targets: Vec<RewindTarget>,
    rewind: u64,
}

/// Makes what is about one session.
#[derive(Debug, Clone)]
pub struct SessionCalls {
    session_id: String,
}

impl<T> Asking<T> {
    pub(super) fn of<M: RequestMethod>(
        params: &M::Params,
        read: impl FnOnce(M::Result) -> T + Send + 'static,
    ) -> Self {
        Self {
            method: M::NAME,
            params: json!(params),
            read: Box::new(|answer| {
                let answer = from_value(answer).map_err(|error| error.to_string())?;
                Ok(read(answer))
            }),
        }
    }

    /// What the answer says.
    pub fn read(self, answer: Value) -> Result<T, String> {
        (self.read)(answer)
    }
}

impl Telling {
    fn of<M: Method>(params: &M::Params) -> Self {
        Self {
            method: M::NAME,
            params: json!(params),
        }
    }
}

impl SessionCalls {
    pub fn new(session_id: String) -> Self {
        Self { session_id }
    }

    fn session(&self) -> SessionParams {
        SessionParams {
            session_id: self.session_id.clone(),
        }
    }

    /// Answered once the worker heard everything before it.
    pub fn sync(&self) -> Asking<()> {
        Asking::of::<SESSION_SYNC>(&self.session(), |()| ())
    }

    /// What an earlier process left unfinished, as the worker counts it.
    pub fn interrupted(&self) -> Asking<Interrupted> {
        Asking::of::<SESSION_INTERRUPTED>(&self.session(), |interrupted| interrupted)
    }

    /// How the saved calls `ids` are headed, or all of them. One that the session does not have is left
    /// out.
    pub fn tool_headers(&self, ids: Option<Vec<String>>) -> Asking<Vec<ToolHeader>> {
        let session_id = self.session_id.clone();
        let params = ToolHeadersParams { session_id, ids };
        Asking::of::<TOOL_HEADERS>(&params, |ToolHeaders { headers }| headers)
    }

    /// Changes what `agent` runs with, as long as `incarnation` runs. Its place among the changes is
    /// taken with the request. Answered once the change is saved and the projection has it.
    pub fn configure(
        &self,
        agent: AgentId,
        incarnation: Option<AgentIncarnation>,
        change: ConfigureChange,
    ) -> Asking<Configured> {
        let params = ConfigureParams {
            session_id: self.session_id.clone(),
            agent,
            incarnation: incarnation.map(wire_incarnation),
            change,
        };
        Asking::of::<SESSION_CONFIGURE>(&params, |configured| configured)
    }

    /// Answered once `agent` takes input again.
    pub fn wake(&self, agent: AgentId) -> Asking<()> {
        let session_id = self.session_id.clone();
        Asking::of::<SESSION_WAKE>(&WakeParams { session_id, agent }, |()| ())
    }

    /// Moves the call that started last to the background, and answers its id.
    pub fn move_to_background(&self, agent: Option<AgentId>) -> Asking<String> {
        let session_id = self.session_id.clone();
        let params = BackgroundParams { session_id, agent };
        Asking::of::<SESSION_BACKGROUND>(&params, |BackgroundResult { id }| id)
    }

    /// Makes `change` to the plan of `agent` at `path`. Once answered, the projection has it.
    pub fn change_plan(&self, agent: AgentId, path: &Path, change: PlanChange) -> Asking<()> {
        let params = PlanParams {
            session_id: self.session_id.clone(),
            agent,
            path: path.to_string_lossy().into_owned(),
            change,
        };
        Asking::of::<SESSION_PLAN>(&params, |()| ())
    }

    /// The plan that `agent` works on, as its file is now. One that the user `submits` is ready for
    /// review in the projection then.
    pub fn read_plan(&self, agent: AgentId, submits: bool) -> Asking<PlanContent> {
        let params = PlanReadParams {
            session_id: self.session_id.clone(),
            agent,
            submits,
        };
        Asking::of::<PLAN_READ>(&params, |plan| plan)
    }

    /// Has `agent` implement its plan. The number is for [`Self::cancel_approval`]. The events of the
    /// implementation come after the answer.
    pub fn approve_plan(
        &self,
        agent: AgentId,
        clear_context: bool,
        selection: ModelSelectionPatch,
        model_picked: bool,
        parallel: bool,
    ) -> (u64, Asking<Approved>) {
        let approval = NEXT_APPROVAL.fetch_add(1, Ordering::Relaxed);
        let params = ApproveParams {
            session_id: self.session_id.clone(),
            approval,
            agent,
            clear_context,
            selection,
            model_picked,
            parallel,
        };
        let asking = Asking::of::<PLAN_APPROVE>(&params, |approved| approved);
        (approval, asking)
    }

    /// The approval is still answered.
    pub fn cancel_approval(&self, approval: u64) -> Telling {
        let session_id = self.session_id.clone();
        Telling::of::<PLAN_APPROVE_CANCEL>(&ApproveCancel {
            session_id,
            approval,
        })
    }

    /// Keeps `agent` idle and offers where its conversation can go back to.
    pub fn begin_rewind(&self, agent: AgentId) -> Asking<RewindOffer> {
        let session_id = self.session_id.clone();
        Asking::of::<REWIND>(&RewindParams { session_id, agent }, move |offer| {
            RewindOffer {
                agent,
                targets: offer.targets,
                rewind: offer.rewind,
            }
        })
    }

    /// Goes back to the target at this place. Answered once the projection has the outcome.
    pub fn commit_rewind(&self, offer: &RewindOffer, target: usize) -> Asking<RewindResult> {
        let params = RewindCommit {
            session_id: self.session_id.clone(),
            rewind: offer.rewind,
            target,
        };
        Asking::of::<REWIND_COMMIT>(&params, |result| result)
    }

    pub fn cancel_rewind(&self, offer: &RewindOffer) -> Telling {
        Telling::of::<REWIND_CANCEL>(&RewindCancel {
            session_id: self.session_id.clone(),
            rewind: offer.rewind,
        })
    }

    /// Asks for the candidates of an argument. They come as [`Passed::Completed`], each time in place of
    /// those before, and the last ones are finished.
    ///
    /// [`Passed::Completed`]: super::Passed::Completed
    pub fn complete(&self, params: CompleteParams) -> Telling {
        Telling::of::<COMMANDS_COMPLETE>(&CompleteParams {
            session_id: self.session_id.clone(),
            ..params
        })
    }

    pub fn tell_completion(&self, completion: u64, event: CompletionEvent) -> Telling {
        Telling::of::<COMMANDS_COMPLETE_EVENT>(&CompletionEventParams {
            session_id: self.session_id.clone(),
            completion,
            event,
        })
    }

    /// Has the user log in with a provider of their choice. What it says comes as [`Passed::Login`] with
    /// this number.
    ///
    /// [`Passed::Login`]: super::Passed::Login
    pub fn start_login(&self) -> (u64, Telling) {
        let login = NEXT_LOGIN.fetch_add(1, Ordering::Relaxed);
        (login, Telling::of::<LOGIN>(&self.login(login)))
    }

    pub fn answer_login(&self, login: u64, question: u64, answer: String) -> Telling {
        Telling::of::<LOGIN_ANSWER>(&LoginAnswer {
            session_id: self.session_id.clone(),
            login,
            question,
            answer,
        })
    }

    pub fn cancel_login(&self, login: u64) -> Telling {
        Telling::of::<LOGIN_CANCEL>(&self.login(login))
    }

    fn login(&self, login: u64) -> LoginParams {
        LoginParams {
            session_id: self.session_id.clone(),
            login,
        }
    }

    /// What `model` can do, which may take as long as a login.
    pub fn capabilities(&self, model: ModelId) -> Asking<ModelCapabilities> {
        let session_id = self.session_id.clone();
        let params = CapabilitiesParams { session_id, model };
        Asking::of::<MODELS_CAPABILITIES>(&params, model_capabilities)
    }

    /// Makes `model` the one of `tier`, or takes that back.
    pub fn assign_tier(&self, model: ModelId, tier: ModelTier, assigned: bool) -> Telling {
        Telling::of::<MODELS_ASSIGN>(&AssignTierParams {
            session_id: self.session_id.clone(),
            assignment: TierAssignment {
                tier: wire_tier(tier),
                model,
            },
            assigned,
        })
    }

    /// `agent` is `None` for the main chat, and `images` for those that were given to the draft `id`
    /// last.
    pub fn set_draft(
        &self,
        id: MakimaId,
        agent: Option<AgentId>,
        draft: Option<String>,
        images: Option<Vec<Value>>,
    ) -> Telling {
        Telling::of::<SESSION_DRAFT>(&DraftParams {
            session_id: self.session_id.clone(),
            id,
            agent,
            draft,
            images,
        })
    }

    /// Has the worker save the session although it has no message yet.
    pub fn save(&self) -> Telling {
        Telling::of::<SESSION_SAVE>(&self.session())
    }

    pub fn set_title(&self, title: String) -> Telling {
        let session_id = self.session_id.clone();
        Telling::of::<SESSION_TITLE>(&TitleParams { session_id, title })
    }
}
