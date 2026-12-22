//! The UI bridge over the worker protocol. The [`Worker`] turns each
//! [`UiAction`] into protocol messages and the [`Client`] rebuilds an
//! equivalent one from them, so a frontend cannot tell the two apart.
//! [`Loopback`] runs both in one process, over the real JSON line codec.

mod client;
mod convert;
#[cfg(test)]
mod tests;
mod worker;

use std::convert::Infallible;
use std::future::pending;
use std::path::PathBuf;
use std::{io, thread};

use futures::future::LocalBoxFuture;
use futures::join;
use futures::stream::{FuturesUnordered, StreamExt};
use makima_agent::AgentRef;
use makima_protocol::rpc::{
    CodecError, METHOD_NOT_FOUND, Message, Notification, RequestId, Response, RpcError,
};
use serde::Serialize;

use crate::UiAction;
use client::Client;
use worker::Worker;

const THREAD_NAME: &str = "ui-wire";

/// Waits that live as long as the side that started them.
type Tasks<T> = FuturesUnordered<LocalBoxFuture<'static, T>>;

/// What a worker hands its client.
enum Packet {
    /// One encoded protocol message.
    Line(String),
    InProcess(InProcess),
}

/// Everything that still skips the protocol because worker and client share a
/// process. It shares the channel with the encoded messages, so nothing
/// overtakes. This has to be empty before the two can split.
enum InProcess {
    /// `ToolWake`, `UsageFetch` and `ProviderUsageAck`. They belong inside the
    /// worker, but the TUI's event loop still handles them.
    WorkerInternal(UiAction),
    /// Lets the client edit the worker's own file in place. Without it the
    /// client edits a temporary copy of the content in the request.
    EditorTarget {
        request: RequestId,
        target: Option<AgentRef>,
        path: PathBuf,
    },
}

/// Runs a host's UI actions through the worker protocol inside this process.
/// Dropping it disconnects the client, which fails every open request with
/// `NO_UI_ERR`, and every later one at once.
pub struct Loopback {
    actions: flume::Receiver<UiAction>,
    _attached: flume::Sender<Infallible>,
}

impl Loopback {
    pub fn spawn(host: flume::Receiver<UiAction>) -> io::Result<Self> {
        let (to_client, from_worker) = flume::unbounded();
        let (to_worker, from_client) = flume::unbounded();
        let (to_ui, actions) = flume::unbounded();
        let (attached, detached) = flume::bounded(0);
        thread::Builder::new()
            .name(THREAD_NAME.into())
            .spawn(move || {
                let worker = Worker::new(host, from_client, to_client);
                let client = Client::new(from_worker, to_worker, to_ui, detached);
                smol::block_on(async { join!(worker.serve(), client.serve()) });
            })?;
        Ok(Self {
            actions,
            _attached: attached,
        })
    }

    pub fn actions(&self) -> flume::Receiver<UiAction> {
        self.actions.clone()
    }
}

/// The next finished task, or never while there is none.
async fn next_done<T>(tasks: &mut Tasks<T>) -> T {
    match tasks.next().await {
        Some(done) => done,
        None => pending().await,
    }
}

fn encode_notification(method: &str, params: &impl Serialize) -> Result<String, CodecError> {
    Message::Notification(Notification::new(method, params)?).encode()
}

fn encode_result(id: RequestId, result: &impl Serialize) -> Result<String, CodecError> {
    Message::Response(Response::result(id, result)?).encode()
}

fn encode_error(id: RequestId, error: RpcError) -> Result<String, CodecError> {
    Message::Response(Response::error(Some(id), error)).encode()
}

fn unknown_method(method: &str) -> RpcError {
    RpcError::new(METHOD_NOT_FOUND, format!("unknown method {method}"))
}
