//! The UI bridge over the worker protocol. The [`Worker`] turns each
//! [`UiAction`] and each changed surface into protocol messages, and the
//! [`Client`] rebuilds equivalent actions and readers from them, so a
//! frontend cannot tell the two apart.
//! [`Loopback`] runs both in one process, over the real JSON line codec.

mod client;
mod convert;
mod surface;
#[cfg(test)]
mod surface_tests;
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

use crate::{EventHandle, PluginHost, ToastReader, UiAction};
use client::Client;
pub(crate) use surface::SurfaceEvent;
pub use surface::Surfaces;
use surface::{Pushed, pushed};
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

/// A host as the worker serves it.
pub struct HostEnd {
    actions: flume::Receiver<UiAction>,
    pushed: Vec<Box<dyn Pushed>>,
    toasts: ToastReader,
    events: EventHandle,
}

impl HostEnd {
    fn new(actions: flume::Receiver<UiAction>, surfaces: &Surfaces, events: EventHandle) -> Self {
        Self {
            actions,
            pushed: pushed(surfaces),
            toasts: surfaces.toasts.clone(),
            events,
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
/// Dropping it disconnects the client, which fails every open request with
/// `NO_UI_ERR`, and every later one at once.
///
/// Each loopback has readers of its own, so nothing of an earlier host can
/// show up in them.
pub struct Loopback {
    actions: flume::Receiver<UiAction>,
    surfaces: Surfaces,
    surface_events: flume::Sender<SurfaceEvent>,
    _attached: flume::Sender<Infallible>,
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
        thread::Builder::new()
            .name(THREAD_NAME.into())
            .spawn(move || {
                let mut worker = Worker::new(host, from_client, to_client);
                let mut client = Client::new(from_worker, to_worker, to_ui, detached);
                smol::block_on(async {
                    if let Err(error) = greet(&mut worker, &mut client).await {
                        tracing::error!(%error, "first snapshots did not cross");
                    }
                    let _ = caught_up.send((client.surfaces(), client.surface_events()));
                    join!(worker.serve(), client.serve())
                });
            })?;
        let (surfaces, surface_events) = ready.recv().map_err(io::Error::other)?;
        Ok(Self {
            actions,
            surfaces,
            surface_events,
            _attached: attached,
        })
    }

    pub fn actions(&self) -> flume::Receiver<UiAction> {
        self.actions.clone()
    }

    pub fn surfaces(&self) -> Surfaces {
        self.surfaces.clone()
    }

    /// {host} for this frontend: bar clicks and toast events travel as
    /// protocol messages, everything else still goes to the host directly.
    pub fn event_handle(&self, host: EventHandle) -> EventHandle {
        EventHandle {
            surface_events: Some(self.surface_events.clone()),
            ..host
        }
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
