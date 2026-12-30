//! What a client asks of the worker's session host.

use std::convert::Infallible;
use std::mem;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use futures::future::BoxFuture;
use makima_domain::id::MakimaId;
use makima_domain::{LockExt, ModelId};
use makima_protocol::method::{
    FILES_COMPLETE, FILES_EXIST, MODELS_CATALOG, RequestMethod, SESSION_CLOSE, SESSION_DELETE,
    SESSION_GIVE, SESSION_LIST, SESSION_OPEN, SESSION_RETITLE, SHUTDOWN, STATE_GET, STATE_SET,
    read,
};
use makima_protocol::rpc::{CodecError, RpcError};
use makima_protocol::session::{
    CloseParams, CloseReason, Closed, DeleteParams, GiveParams, Given, ListParams, OpenParams,
    OpenSession, OpenedSession, RetitleParams, SESSION_REFUSED_CODE, SessionRow, ShutdownResult,
};
use makima_protocol::state::{StateGetParams, StateSetParams, StateStored, StateValue};
use makima_storage::input_history::Prompt;
use makima_storage::store::HistoryEntry;

use super::convert::stored_prompts;
use serde_json::{Value, from_value, to_value};

use super::convert::model::wire_models;
use super::{LuaPort, files};
use crate::session_host::{DAEMONS_ALREADY, Refusal, SessionHost};

const WORKER_GONE: &str = "the session worker is gone";
const DAEMONS_SESSION: &str = "the ukai daemon runs this session, so it is not deleted";
const DAEMONS_WORKER: &str = "the ukai daemon runs this worker for one session alone";
pub(super) const OTHER_STATE: &str = "the worker answered with another state than was asked for";

pub(super) type HostAnswer = BoxFuture<'static, Result<Value, RpcError>>;

/// The saves that the worker has not answered yet. Each closes once it did.
pub(super) type OpenSaves = Arc<Mutex<Vec<flume::Receiver<Infallible>>>>;

pub(super) fn value<M: RequestMethod>(result: M::Result) -> Result<Value, RpcError> {
    to_value(result).map_err(|error| RpcError::new(SESSION_REFUSED_CODE, error.to_string()))
}

fn refused(error: impl Into<Refusal>) -> RpcError {
    error.into().into()
}

/// Has {host} perform {method}, which ends or saves sessions only once
/// {settled} tells that what the client sent them before was done. `None` for
/// a method that is not the host's.
pub(super) fn answer_host(
    host: &SessionHost,
    method: &str,
    params: Value,
    settled: impl Future<Output = ()> + Send + 'static,
) -> Result<Option<HostAnswer>, CodecError> {
    Ok(Some(match method {
        SESSION_OPEN => {
            let opened = host.open(read::<SESSION_OPEN>(params)?);
            Box::pin(async move { value::<SESSION_OPEN>(opened.await?) })
        }
        SESSION_CLOSE => {
            let CloseParams { session_id, reason } = read::<SESSION_CLOSE>(params)?;
            let closed = host.close(session_id, reason, settled);
            Box::pin(async move {
                closed.await.map_err(refused)?;
                value::<SESSION_CLOSE>(Closed::default())
            })
        }
        SESSION_GIVE => {
            let given = host.give(read::<SESSION_GIVE>(params)?, settled);
            Box::pin(async move { value::<SESSION_GIVE>(given.await?) })
        }
        SESSION_DELETE => {
            let DeleteParams { session_id } = read::<SESSION_DELETE>(params)?;
            let deleted = host.delete(session_id);
            Box::pin(async move { value::<SESSION_DELETE>(deleted.await.map_err(refused)?) })
        }
        SESSION_LIST => {
            let rows = host.list(read::<SESSION_LIST>(params)?);
            Box::pin(async move { value::<SESSION_LIST>(rows.await?) })
        }
        SESSION_RETITLE => {
            let titled = host.retitle(read::<SESSION_RETITLE>(params)?);
            Box::pin(async move { value::<SESSION_RETITLE>(titled.await?) })
        }
        MODELS_CATALOG => {
            let listed = host.list_models();
            Box::pin(async move {
                value::<MODELS_CATALOG>(wire_models(String::new(), listed.await?).models)
            })
        }
        SHUTDOWN => {
            let ended = host.shutdown(settled);
            Box::pin(async move { value::<SHUTDOWN>(ended.await) })
        }
        FILES_COMPLETE => {
            let params = read::<FILES_COMPLETE>(params)?;
            let found = smol::unblock(move || files::complete(params));
            Box::pin(async move { value::<FILES_COMPLETE>(found.await) })
        }
        FILES_EXIST => {
            let params = read::<FILES_EXIST>(params)?;
            let found = smol::unblock(move || files::exist(params));
            Box::pin(async move { value::<FILES_EXIST>(found.await) })
        }
        STATE_GET => {
            let read = host.state_get(read::<STATE_GET>(params)?);
            Box::pin(async move { value::<STATE_GET>(read.await?) })
        }
        STATE_SET => {
            let stored = host.state_set(read::<STATE_SET>(params)?);
            Box::pin(async move { value::<STATE_SET>(stored.await.map_err(refused)?) })
        }
        _ => return Ok(None),
    }))
}

/// What a client hears that wants {method} of sessions that a daemon runs. They
/// go on without it. `None` for what it may do there too.
pub(super) fn answer_guest(
    host: &SessionHost,
    method: &str,
    params: &Value,
) -> Option<Result<Value, RpcError>> {
    match method {
        SESSION_CLOSE => Some(value::<SESSION_CLOSE>(Closed { kept: true })),
        SHUTDOWN => Some(value::<SHUTDOWN>(ShutdownResult {
            kept: true,
            ..ShutdownResult::default()
        })),
        SESSION_GIVE => Some(Err(refused(DAEMONS_ALREADY))),
        SESSION_DELETE => Some(Err(refused(DAEMONS_SESSION))),
        SESSION_OPEN => {
            let params = from_value::<OpenParams>(params.clone()).ok()?;
            let is_open = match params.session {
                OpenSession::Stored { id }
                | OpenSession::Latest { id }
                | OpenSession::Unsaved { id, .. } => {
                    params.in_place_of.is_none() && host.source(&id.to_string()).is_some()
                }
                OpenSession::New { .. } | OpenSession::Linked { .. } => false,
            };
            (!is_open).then(|| Err(refused(DAEMONS_WORKER)))
        }
        _ => None,
    }
}

/// Every call is made at once; the future only waits for the answer.
impl LuaPort {
    pub(super) fn ask_host<M: RequestMethod>(
        &self,
        params: &M::Params,
    ) -> impl Future<Output = Result<M::Result, Refusal>> + Send + 'static + use<M> {
        let (reply, answer) = flume::bounded(1);
        self.request::<M>(params, move |result| {
            let _ = reply.send(result.map_err(Refusal::from));
        });
        async move { answer.recv_async().await.map_err(|_| WORKER_GONE)? }
    }

    pub fn open_session(
        &self,
        params: OpenParams,
    ) -> impl Future<Output = Result<OpenedSession, Refusal>> + Send + 'static + use<> {
        self.ask_host::<SESSION_OPEN>(&params)
    }

    /// Resolves once the session is saved and released, which goes on whether
    /// or not anybody waits for it. A daemon keeps a session that it runs.
    pub fn close_session(
        &self,
        session_id: MakimaId,
        reason: CloseReason,
    ) -> impl Future<Output = Result<Closed, Refusal>> + Send + 'static + use<> {
        self.ask_host::<SESSION_CLOSE>(&CloseParams { session_id, reason })
    }

    /// Gives a session up for another process, or tells what still runs in it.
    pub fn give_session(
        &self,
        params: GiveParams,
    ) -> impl Future<Output = Result<Given, Refusal>> + Send + 'static + use<> {
        self.ask_host::<SESSION_GIVE>(&params)
    }

    pub fn delete_session(
        &self,
        session_id: MakimaId,
    ) -> impl Future<Output = Result<(), Refusal>> + Send + 'static + use<> {
        self.ask_host::<SESSION_DELETE>(&DeleteParams { session_id })
    }

    pub fn list_sessions(
        &self,
        all: bool,
    ) -> impl Future<Output = Result<Vec<SessionRow>, Refusal>> + Send + 'static + use<> {
        self.ask_host::<SESSION_LIST>(&ListParams { all })
    }

    /// Retitles a session that is not open.
    pub fn retitle_session(
        &self,
        session_id: MakimaId,
        title: String,
    ) -> impl Future<Output = Result<(), Refusal>> + Send + 'static + use<> {
        self.ask_host::<SESSION_RETITLE>(&RetitleParams { session_id, title })
    }

    /// Has the worker save and release every session.
    pub fn shutdown(
        &self,
    ) -> impl Future<Output = Result<ShutdownResult, Refusal>> + Send + 'static + use<> {
        self.ask_host::<SHUTDOWN>(&())
    }

    /// The newest {limit} prompts that were submitted, oldest first.
    pub fn input_history(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<HistoryEntry>, Refusal>> + Send + 'static + use<> {
        let read = self.ask_host::<STATE_GET>(&StateGetParams::InputHistory { limit });
        async move {
            match read.await? {
                StateValue::InputHistory { entries } => Ok(stored_prompts(entries)),
                StateValue::RecentModels { .. } => Err(OTHER_STATE.into()),
            }
        }
    }

    /// Newest first.
    pub fn recent_models(
        &self,
    ) -> impl Future<Output = Result<Vec<ModelId>, Refusal>> + Send + 'static + use<> {
        let read = self.ask_host::<STATE_GET>(&StateGetParams::RecentModels);
        async move {
            match read.await? {
                StateValue::RecentModels { models } => Ok(models),
                StateValue::InputHistory { .. } => Err(OTHER_STATE.into()),
            }
        }
    }

    /// Resolves once {params} is stored, after all that was sent before it.
    pub fn set_state(
        &self,
        params: StateSetParams,
    ) -> impl Future<Output = Result<StateStored, Refusal>> + Send + 'static + use<> {
        self.ask_host::<STATE_SET>(&params)
    }

    /// Stores {prompt} as the newest of the {limit} that are kept. It has its
    /// id once the worker answers. A refusal is logged as {lost}.
    pub fn save_prompt(&self, prompt: Arc<Prompt>, limit: usize, lost: &'static str) {
        let entry = prompt.text().to_owned();
        self.save(
            StateSetParams::PushInputHistory { entry, limit },
            lost,
            move |stored| {
                if let StateStored::Prompt { id } = stored {
                    prompt.stored_as(id);
                }
            },
        );
    }

    /// Answers whether the history had the prompt {id}.
    pub fn remove_prompt(
        &self,
        id: u64,
    ) -> impl Future<Output = Result<bool, Refusal>> + Send + 'static + use<> {
        let removed = self.set_state(StateSetParams::RemoveInputHistory { id });
        async move {
            match removed.await? {
                StateStored::Removed { found } => Ok(found),
                StateStored::Done | StateStored::Prompt { .. } => Err(OTHER_STATE.into()),
            }
        }
    }

    /// Like [`Self::set_state`] when nobody waits for the answer. A refusal is
    /// logged as {lost}.
    pub fn save_state(&self, params: StateSetParams, lost: &'static str) {
        self.save(params, lost, drop);
    }

    fn save(
        &self,
        params: StateSetParams,
        lost: &'static str,
        done: impl FnOnce(StateStored) + Send + 'static,
    ) {
        let stored = self.set_state(params);
        let (saving, saved) = flume::bounded::<Infallible>(0);
        {
            let mut open = self.open_saves.lock_unpoisoned();
            open.retain(|save| !save.is_disconnected());
            open.push(saved);
        }
        smol::spawn(async move {
            match stored.await {
                Ok(stored) => done(stored),
                Err(refusal) => tracing::warn!(error = refusal.message, "{lost}"),
            }
            drop(saving);
        })
        .detach();
    }

    /// Blocks until the worker answered every [`Self::save_state`] made on this
    /// port or a clone of it. False when {deadline} came first.
    pub fn settle_saves(&self, deadline: Instant) -> bool {
        let open = mem::take(&mut *self.open_saves.lock_unpoisoned());
        open.iter().all(|save| {
            matches!(
                save.recv_deadline(deadline),
                Err(flume::RecvTimeoutError::Disconnected)
            )
        })
    }
}
