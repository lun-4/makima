//! The UI bridge over the worker protocol. The [`Worker`] turns each
//! [`UiAction`] and each changed surface into protocol messages, and the
//! [`Client`] rebuilds equivalent actions and readers from them, so a
//! frontend cannot tell the two apart.
//! [`Loopback`] runs both in one process, over the real JSON line codec.

#[cfg(test)]
mod ask_tests;
mod asks;
#[cfg(test)]
mod body_tests;
mod call;
mod client;
mod convert;
mod input;
#[cfg(test)]
mod input_tests;
mod port;
#[cfg(test)]
mod port_tests;
mod session;
mod session_call;
#[cfg(test)]
mod session_tests;
mod shown;
mod surface;
#[cfg(test)]
mod surface_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod usage_tests;
mod views;
mod worker;

use std::convert::Infallible;
use std::future::pending;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use std::{io, thread};

use futures::future::LocalBoxFuture;
use futures::join;
use futures::stream::{FuturesUnordered, StreamExt};
use makima_agent::AgentRef;
use makima_protocol::hello::ClientId;
use makima_protocol::rpc::{
    CodecError, METHOD_NOT_FOUND, Message, RequestId, Response, RpcError, encode_notification,
};
use serde::Serialize;

use crate::{EventHandle, PluginHost, ToastReader, UiAction};
pub use asks::{AskAnswer, AskNews, Asked, AskedFor};
use call::InProcessCall;
pub use call::{RestoreBatch, ToolClickRequest};
use client::Client;
pub use port::LuaPort;
pub use session::{SessionClient, SessionNews};
pub use session_call::Prompt;
pub use surface::Surfaces;
use surface::{Pushed, pushed};
use views::Attached;
pub use views::FrontendSession;
use worker::Worker;

const THREAD_NAME: &str = "ui-wire";
const LOOPBACK_CLIENT: ClientId = ClientId(0);
/// What other clients call the one in this process.
const LOOPBACK_NAME: &str = "tui";
/// Bounds the wait for a worker that is still writing an edited file.
const DETACH_TIMEOUT: Duration = Duration::from_secs(2);

/// Waits that live as long as the side that started them.
type Tasks<T> = FuturesUnordered<LocalBoxFuture<'static, T>>;

/// What a worker hands its client.
enum Packet {
    /// One encoded protocol message.
    Line(String),
    /// Lets the client edit the worker's own file in place. Without it the
    /// client edits a temporary copy of the content in the request. It is all
    /// the worker sends that still skips the protocol, and has to go before
    /// the two can split.
    EditorTarget {
        request: RequestId,
        target: Option<AgentRef>,
        path: PathBuf,
    },
}

/// What a client hands its worker.
enum ClientPacket {
    /// One encoded protocol message.
    Line {
        line: String,
        attached: Option<Attached>,
    },
    InProcess(Box<InProcessCall>),
}

impl From<String> for ClientPacket {
    fn from(line: String) -> Self {
        Self::Line {
            line,
            attached: None,
        }
    }
}

/// A host as the worker serves it.
pub struct HostEnd {
    actions: flume::Receiver<UiAction>,
    pushed: Vec<Box<dyn Pushed>>,
    toasts: ToastReader,
    events: EventHandle,
    /// Shared with the bars in `pushed`.
    provider_stale: Arc<AtomicBool>,
    /// Whether the client lives in another process, and with it its theme.
    own_theme: bool,
}

impl HostEnd {
    fn new(actions: flume::Receiver<UiAction>, surfaces: &Surfaces, events: EventHandle) -> Self {
        let provider_stale = Arc::default();
        Self {
            actions,
            pushed: pushed(surfaces, &provider_stale),
            toasts: surfaces.toasts.clone(),
            events,
            provider_stale,
            own_theme: false,
        }
    }
}

impl From<&PluginHost> for HostEnd {
    fn from(host: &PluginHost) -> Self {
        let surfaces = Surfaces {
            keymaps: host.keymap_reader(),
            hints: host.hint_reader(),
            bars: host.bar_reader(),
            toasts: host.attach_toast_renderer(),
        };
        Self::new(host.ui_action_rx(), &surfaces, host.event_handle())
    }
}

/// Runs a host's UI through the worker protocol inside this process.
/// Dropping it disconnects the client: the host still gets every call made so
/// far, then every open request fails with `NO_UI_ERR`, and every later one at
/// once.
///
/// Each loopback has readers of its own, so nothing of an earlier host can
/// show up in them.
pub struct Loopback {
    actions: flume::Receiver<UiAction>,
    surfaces: Surfaces,
    port: LuaPort,
    attached: Option<flume::Sender<Infallible>>,
    /// Closes once the worker is done with the client.
    finished: flume::Receiver<Infallible>,
}

impl Drop for Loopback {
    fn drop(&mut self) {
        self.attached.take();
        if let Err(flume::RecvTimeoutError::Timeout) = self.finished.recv_timeout(DETACH_TIMEOUT) {
            tracing::warn!("the worker did not let go of the UI in time");
        }
    }
}

impl Loopback {
    /// Returns once the client has every surface as it is now, so the first
    /// frame already shows them.
    pub fn spawn(host: impl Into<HostEnd>) -> io::Result<Self> {
        let host = host.into();
        let (to_client, from_worker) = flume::unbounded();
        let (to_worker, from_client) = flume::unbounded();
        let (to_ui, actions) = flume::unbounded();
        let (attached, detached) = flume::bounded(0);
        let (caught_up, ready) = flume::bounded(1);
        let (serving, finished) = flume::bounded(0);
        let shared = host.events.clone();
        thread::Builder::new()
            .name(THREAD_NAME.into())
            .spawn(move || {
                let mut worker = Worker::new(host, from_client, to_client);
                let mut client = Client::new(from_worker, to_worker, to_ui, detached);
                smol::block_on(async {
                    if let Err(error) = greet(&mut worker, &mut client).await {
                        tracing::error!(%error, "first snapshots did not cross");
                    }
                    let _ = caught_up.send((client.surfaces(), client.port(shared)));
                    let worker = async {
                        let alone = worker.converse().await;
                        drop(serving);
                        alone.serve().await;
                    };
                    join!(worker, client.serve())
                });
            })?;
        let (surfaces, port) = ready.recv().map_err(io::Error::other)?;
        Ok(Self {
            actions,
            surfaces,
            port,
            attached: Some(attached),
            finished,
        })
    }

    pub fn actions(&self) -> flume::Receiver<UiAction> {
        self.actions.clone()
    }

    pub fn surfaces(&self) -> Surfaces {
        self.surfaces.clone()
    }

    pub fn port(&self) -> LuaPort {
        self.port.clone()
    }
}

async fn greet(worker: &mut Worker, client: &mut Client) -> Result<(), CodecError> {
    worker.push_surfaces()?;
    client.catch_up().await
}

/// The next finished task, or never while there is none.
async fn next_done<T>(tasks: &mut Tasks<T>) -> T {
    match tasks.next().await {
        Some(done) => done,
        None => pending().await,
    }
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
