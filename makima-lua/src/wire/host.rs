//! What a client asks of the worker's session host.

use futures::future::BoxFuture;
use makima_domain::id::MakimaId;
use makima_protocol::method::{
    SESSION_CLOSE, SESSION_DELETE, SESSION_LIST, SESSION_OPEN, SESSION_RETITLE, SHUTDOWN,
};
use makima_protocol::rpc::{CodecError, RpcError};
use makima_protocol::session::{
    CloseParams, CloseReason, DeleteParams, ListParams, OpenParams, OpenedSession, RetitleParams,
    SESSION_REFUSED_CODE, SessionRow, ShutdownResult,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, from_value, to_value};

use super::LuaPort;
use super::call::HostRequest;
use crate::session_host::{Refusal, SessionHost};

const WORKER_GONE: &str = "the session worker is gone";

pub(super) type HostReply = flume::Sender<Result<Value, Refusal>>;
pub(super) type HostAnswer = BoxFuture<'static, Result<Value, RpcError>>;

fn value(result: impl Serialize) -> Result<Value, RpcError> {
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
            let opened = host.open(from_value(params)?);
            Box::pin(async move { value(opened.await?) })
        }
        SESSION_CLOSE => {
            let CloseParams { session_id, reason } = from_value(params)?;
            let closed = host.close(session_id, reason, settled);
            Box::pin(async move { value(closed.await.map_err(refused)?) })
        }
        SESSION_DELETE => {
            let DeleteParams { session_id } = from_value(params)?;
            let deleted = host.delete(session_id);
            Box::pin(async move { value(deleted.await.map_err(refused)?) })
        }
        SESSION_LIST => {
            let rows = host.list(from_value(params)?);
            Box::pin(async move { value(rows.await?) })
        }
        SESSION_RETITLE => {
            let titled = host.retitle(from_value(params)?);
            Box::pin(async move { value(titled.await?) })
        }
        SHUTDOWN => {
            let ended = host.shutdown(settled);
            Box::pin(async move { value(ended.await) })
        }
        _ => return Ok(None),
    }))
}

/// Every call is made at once; the future only waits for the answer.
impl LuaPort {
    fn ask_host<T: DeserializeOwned>(
        &self,
        method: &'static str,
        params: Result<Value, serde_json::Error>,
    ) -> impl Future<Output = Result<T, Refusal>> + Send + 'static + use<T> {
        let (reply, answer) = flume::bounded(1);
        let sent = params.map(|params| {
            self.request_host(HostRequest::Host {
                method,
                params,
                reply,
            });
        });
        async move {
            sent.map_err(|error| error.to_string())?;
            let value = answer.recv_async().await.map_err(|_| WORKER_GONE)??;
            Ok(from_value(value).map_err(|error| error.to_string())?)
        }
    }

    pub fn open_session(
        &self,
        params: OpenParams,
    ) -> impl Future<Output = Result<OpenedSession, Refusal>> + Send + 'static + use<> {
        self.ask_host(SESSION_OPEN, to_value(params))
    }

    /// Resolves once the session is saved and released, which goes on whether
    /// or not anybody waits for it.
    pub fn close_session(
        &self,
        session_id: MakimaId,
        reason: CloseReason,
    ) -> impl Future<Output = Result<(), Refusal>> + Send + 'static + use<> {
        self.ask_host(SESSION_CLOSE, to_value(CloseParams { session_id, reason }))
    }

    pub fn delete_session(
        &self,
        session_id: MakimaId,
    ) -> impl Future<Output = Result<(), Refusal>> + Send + 'static + use<> {
        self.ask_host(SESSION_DELETE, to_value(DeleteParams { session_id }))
    }

    pub fn list_sessions(
        &self,
        all: bool,
    ) -> impl Future<Output = Result<Vec<SessionRow>, Refusal>> + Send + 'static + use<> {
        self.ask_host(SESSION_LIST, to_value(ListParams { all }))
    }

    /// Retitles a session that is not open.
    pub fn retitle_session(
        &self,
        session_id: MakimaId,
        title: String,
    ) -> impl Future<Output = Result<(), Refusal>> + Send + 'static + use<> {
        self.ask_host(
            SESSION_RETITLE,
            to_value(RetitleParams { session_id, title }),
        )
    }

    /// Has the worker save and release every session.
    pub fn shutdown(
        &self,
    ) -> impl Future<Output = Result<ShutdownResult, Refusal>> + Send + 'static + use<> {
        self.ask_host(SHUTDOWN, to_value(()))
    }
}
