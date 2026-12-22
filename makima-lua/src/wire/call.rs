//! The calls behind a frontend's port: their protocol messages, and how the
//! worker performs them on the live host.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures::future::LocalBoxFuture;
use makima_agent::{AgentId, EventSender};
use makima_config::ClockFormat;
use makima_domain::LockExt;
use makima_protocol::frontend::{
    Autocmd, ChatClosed, ClockFormatParams, LabelResult, SessionClosed, SessionOpened,
    SessionRestored, VersionInfo,
};
use makima_protocol::key::KeymapPress;
use makima_protocol::method::{
    APPEARANCE, AUTOCMD, BAR_CLICK, CHAT_CLOSED, CLOCK_FORMAT, KEYMAP_PRESS, MESSAGE_LABEL, NOTIFY,
    PICKER_EVENT, REFERENCES_EXPAND, REFERENCES_LIST, SESSION_CLOSED, SESSION_OPENED,
    SESSION_RESTORED, SYNC, TOAST_EVENT, TOOL_BODY, TOOL_CLICK, VERSION, VIEWS,
};
use makima_protocol::reference::{
    EXPANSION_REFUSED_CODE, ExpandParams, Expansion, ReferenceList, ReferenceListParams,
};
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, Message, Notification, Request as RpcRequest,
    RequestId, Response, RpcError,
};
use makima_protocol::status::{BarClick, ToastEventParams};
use makima_protocol::subscribe::SubscribeResult;
use makima_protocol::tool::{Appearance, ToolBody, ToolBodyParams, ToolClick, ToolRedrawn};
use makima_protocol::ui::PickerEventParams;
use serde::Serialize;
use serde_json::{Value, from_value};

use super::convert::{
    appearance, click_row, click_rows, click_target, click_targets, clock_format, host_notice,
    label_request, wire_clock_format, wire_label, wire_notice,
};
use super::session::Mirror;
use super::views::{Attached, FrontendSession, ViewPublisher, decode_views, encode_views};
use super::{ClientPacket, encode_error, encode_notification, encode_result};
use crate::agent_autocmd::ToolEvents;
use crate::orchestration::{OrchestrationServices, TrustedTarget};
use crate::runtime::{Request, RestoreReply, RestoreSink, SplashFrameRequest};
use crate::tool_calls::{SessionSource, ToolBodyRequest, ToolCalls};
use crate::{
    CompletionCtx, EventHandle, HostNotice, ItemSpec, MessageLabel, MessageLabelContext,
    PickerEvent, ToastEvent,
};

const HOST_STOPPED: &str = "the plugin host stopped";
const UNKNOWN_CALL: &str = "no finished tool call with this id has a body to draw";

/// A call without an answer.
pub(super) enum HostCall {
    Notify {
        session_id: String,
        notice: HostNotice,
    },
    SessionClosed {
        session_id: String,
        agents: Vec<AgentId>,
    },
    ChatClosed {
        agent: AgentId,
    },
    SessionOpened {
        session_id: String,
        source: Option<Box<SessionSource>>,
    },
    SessionRestored {
        session_id: String,
    },
    Appearance(Box<Appearance>),
    ToolClick(ToolClickRequest),
    Autocmd {
        event: String,
        data: Value,
    },
    Version {
        current: String,
        latest: Option<String>,
    },
    ClockFormat(ClockFormat),
    Picker {
        id: u64,
        event: PickerEvent,
    },
    Keymap {
        id: u64,
        target: Option<Box<TrustedTarget>>,
    },
    BarClick {
        handle: u32,
    },
    Toast {
        id: u32,
        event: ToastEvent,
    },
    Views(Vec<FrontendSession>),
    InProcess(Box<InProcessCall>),
}

/// Calls that still skip the protocol, because they carry live objects of
/// this process. This has to be empty before worker and client can split.
pub(super) enum InProcessCall {
    InstallOrchestration(Arc<dyn OrchestrationServices>),
    SplashFrame(SplashFrameRequest),
}

/// A click on a tool call.
pub struct ToolClickRequest {
    /// Row 0 is the header. Without a finished body to draw again, `clicks`
    /// is empty.
    pub row: usize,
    pub body: ToolBodyRequest,
    /// Nobody follows the call's own buffer any more, so only a fresh body
    /// can show what the click did.
    pub detached: bool,
}

/// Clears its flag once the last request that holds it is done, answered or
/// not.
pub struct RestoreBatch(Arc<AtomicBool>);

impl RestoreBatch {
    pub fn new(restoring: Arc<AtomicBool>) -> Arc<Self> {
        Arc::new(Self(restoring))
    }
}

impl Drop for RestoreBatch {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// Where the body of a call goes, as [`AgentEvent::ToolSnapshot`] and
/// [`AgentEvent::ToolHeaderSnapshot`].
///
/// [`AgentEvent::ToolSnapshot`]: makima_agent::AgentEvent::ToolSnapshot
/// [`AgentEvent::ToolHeaderSnapshot`]: makima_agent::AgentEvent::ToolHeaderSnapshot
pub(super) struct BodyReceiver {
    pub(super) id: String,
    pub(super) theme: u64,
    pub(super) event_tx: EventSender,
    pub(super) batch: Option<Arc<RestoreBatch>>,
}

impl BodyReceiver {
    pub(super) fn receive(self, reply: RestoreReply) {
        reply.emit(&self.id, Some(self.theme), &self.event_tx);
        drop(self.batch);
    }
}

/// Where the bodies go that clicks drew again: one stream per chat, the one
/// its last click named.
#[derive(Clone, Default)]
pub(super) struct ClickedChats(Arc<Mutex<HashMap<Option<AgentId>, EventSender>>>);

impl ClickedChats {
    pub(super) fn clicked(&self, agent: Option<AgentId>, event_tx: EventSender) {
        self.0.lock_unpoisoned().insert(agent, event_tx);
    }

    pub(super) fn redrawn(&self, redrawn: ToolRedrawn) {
        let ToolRedrawn {
            id,
            agent,
            theme,
            body,
        } = redrawn;
        if let Some(event_tx) = self.0.lock_unpoisoned().get(&agent) {
            RestoreReply::from(body).emit(&id, Some(theme), event_tx);
        }
    }
}

/// A call with an answer. Dropping `reply` is how it fails.
pub(super) enum HostRequest {
    Sync {
        reply: flume::Sender<()>,
    },
    Body {
        request: ToolBodyRequest,
        receiver: BodyReceiver,
    },
    Completions {
        ctx: CompletionCtx,
        reply: flume::Sender<Vec<ItemSpec>>,
    },
    Expand {
        text: String,
        reply: flume::Sender<Result<String, String>>,
    },
    Label {
        label: MessageLabel,
        ctx: Box<MessageLabelContext>,
        reply: flume::Sender<Option<String>>,
    },
}

impl HostCall {
    pub(super) fn into_packet(self) -> Result<ClientPacket, CodecError> {
        let line = match self {
            Self::Notify { session_id, notice } => {
                encode_notification(NOTIFY, &wire_notice(session_id, notice))?
            }
            Self::SessionClosed { session_id, agents } => {
                encode_notification(SESSION_CLOSED, &SessionClosed { session_id, agents })?
            }
            Self::ChatClosed { agent } => encode_notification(CHAT_CLOSED, &ChatClosed { agent })?,
            Self::SessionOpened { session_id, source } => {
                return Ok(ClientPacket::Line {
                    line: encode_notification(SESSION_OPENED, &SessionOpened { session_id })?,
                    attached: source.map(Attached::Session),
                });
            }
            Self::SessionRestored { session_id } => {
                encode_notification(SESSION_RESTORED, &SessionRestored { session_id })?
            }
            Self::Appearance(appearance) => encode_notification(APPEARANCE, &appearance)?,
            Self::ToolClick(ToolClickRequest {
                row,
                body:
                    ToolBodyRequest {
                        id,
                        agent,
                        clicks,
                        theme,
                    },
                detached,
            }) => encode_notification(
                TOOL_CLICK,
                &ToolClick {
                    id,
                    target: click_target(row),
                    agent,
                    clicks: click_targets(clicks),
                    detached,
                    theme,
                },
            )?,
            Self::Autocmd { event, data } => {
                encode_notification(AUTOCMD, &Autocmd { event, data })?
            }
            Self::Version { current, latest } => {
                encode_notification(VERSION, &VersionInfo { current, latest })?
            }
            Self::ClockFormat(format) => encode_notification(
                CLOCK_FORMAT,
                &ClockFormatParams {
                    format: wire_clock_format(format),
                },
            )?,
            Self::Picker { id, event } => encode_notification(
                PICKER_EVENT,
                &PickerEventParams {
                    picker: id,
                    event: event.into(),
                },
            )?,
            Self::Keymap { id, target } => {
                let press = KeymapPress {
                    id,
                    agent: target.as_ref().map(|target| target.target.id()),
                };
                return Ok(ClientPacket::Line {
                    line: encode_notification(KEYMAP_PRESS, &press)?,
                    attached: target.map(Attached::KeymapTarget),
                });
            }
            Self::BarClick { handle } => encode_notification(BAR_CLICK, &BarClick { handle })?,
            Self::Toast { id, event } => encode_notification(
                TOAST_EVENT,
                &ToastEventParams {
                    id,
                    event: event.into(),
                },
            )?,
            Self::Views(sessions) => {
                let (views, sources) = encode_views(sessions);
                return Ok(ClientPacket::Line {
                    line: encode_notification(VIEWS, &views)?,
                    attached: Some(Attached::ViewSources(sources)),
                });
            }
            Self::InProcess(call) => return Ok(ClientPacket::InProcess(call)),
        };
        Ok(line.into())
    }

    #[cfg(debug_assertions)]
    pub(super) fn from_packet(packet: ClientPacket) -> Result<Self, CodecError> {
        Ok(match packet {
            ClientPacket::Line { line, attached } => match Message::decode(&line)? {
                Message::Notification(notification) => Self::decode(notification, attached)?,
                Message::Request(_) | Message::Response(_) => None,
            }
            .expect("a call is a known notification"),
            ClientPacket::InProcess(call) => Self::InProcess(call),
        })
    }

    /// `None` for a method that is no call.
    pub(super) fn decode(
        notification: Notification,
        attached: Option<Attached>,
    ) -> Result<Option<Self>, CodecError> {
        let Notification { method, params, .. } = notification;
        Ok(Some(match method.as_str() {
            NOTIFY => {
                let (session_id, notice) = host_notice(from_value(params)?);
                Self::Notify { session_id, notice }
            }
            SESSION_CLOSED => {
                let SessionClosed { session_id, agents } = from_value(params)?;
                Self::SessionClosed { session_id, agents }
            }
            CHAT_CLOSED => {
                let ChatClosed { agent } = from_value(params)?;
                Self::ChatClosed { agent }
            }
            SESSION_OPENED => {
                let SessionOpened { session_id } = from_value(params)?;
                Self::SessionOpened {
                    session_id,
                    source: match attached {
                        Some(Attached::Session(source)) => Some(source),
                        Some(
                            Attached::KeymapTarget(_)
                            | Attached::ViewSources(_)
                            | Attached::Streams(_),
                        )
                        | None => None,
                    },
                }
            }
            SESSION_RESTORED => {
                let SessionRestored { session_id } = from_value(params)?;
                Self::SessionRestored { session_id }
            }
            APPEARANCE => Self::Appearance(from_value(params)?),
            TOOL_CLICK => {
                let ToolClick {
                    id,
                    target,
                    agent,
                    clicks,
                    detached,
                    theme,
                } = from_value(params)?;
                Self::ToolClick(ToolClickRequest {
                    row: click_row(target),
                    body: ToolBodyRequest {
                        id,
                        agent,
                        clicks: click_rows(clicks),
                        theme,
                    },
                    detached,
                })
            }
            AUTOCMD => {
                let Autocmd { event, data } = from_value(params)?;
                Self::Autocmd { event, data }
            }
            VERSION => {
                let VersionInfo { current, latest } = from_value(params)?;
                Self::Version { current, latest }
            }
            CLOCK_FORMAT => {
                let ClockFormatParams { format } = from_value(params)?;
                Self::ClockFormat(clock_format(format))
            }
            PICKER_EVENT => {
                let PickerEventParams { picker, event } = from_value(params)?;
                Self::Picker {
                    id: picker,
                    event: event.into(),
                }
            }
            KEYMAP_PRESS => {
                let KeymapPress { id, agent: _ } = from_value(params)?;
                Self::Keymap {
                    id,
                    target: match attached {
                        Some(Attached::KeymapTarget(target)) => Some(target),
                        Some(
                            Attached::ViewSources(_) | Attached::Session(_) | Attached::Streams(_),
                        )
                        | None => None,
                    },
                }
            }
            BAR_CLICK => {
                let BarClick { handle } = from_value(params)?;
                Self::BarClick { handle }
            }
            TOAST_EVENT => {
                let ToastEventParams { id, event } = from_value(params)?;
                Self::Toast {
                    id,
                    event: event.into(),
                }
            }
            VIEWS => Self::Views(decode_views(
                from_value(params)?,
                match attached {
                    Some(Attached::ViewSources(sources)) => sources,
                    Some(
                        Attached::KeymapTarget(_) | Attached::Session(_) | Attached::Streams(_),
                    )
                    | None => Vec::new(),
                },
            )),
            _ => {
                tracing::warn!(%method, "unknown client notification");
                return Ok(None);
            }
        }))
    }
}

/// The worker's end of the calls: performs them on the live host.
pub(super) struct HostBridge {
    pub(super) host: EventHandle,
    views: ViewPublisher,
    pub(super) calls: ToolCalls,
    /// Whether this process has a theme of its own. Inside the client's
    /// process the client has set it already, and may be a theme ahead.
    own_theme: bool,
    on_redrawn: OnRedrawn,
}

/// Takes the bodies that clicks drew again.
type OnRedrawn = Arc<dyn Fn(ToolRedrawn) + Send + Sync>;

impl HostBridge {
    pub(super) fn new(
        host: EventHandle,
        own_theme: bool,
        on_redrawn: impl Fn(ToolRedrawn) + Send + Sync + 'static,
    ) -> Self {
        Self {
            host,
            views: ViewPublisher::default(),
            calls: ToolCalls::default(),
            own_theme,
            on_redrawn: Arc::new(on_redrawn),
        }
    }

    /// Draws the body of {request} into {sink}, or drops that when there is
    /// no such finished call.
    pub(super) fn draw_body(&self, request: &ToolBodyRequest, sink: RestoreSink) -> bool {
        let Some(item) = self.calls.restore_item(request) else {
            return false;
        };
        self.host.restore_into(item, sink);
        true
    }

    fn redraw(&self, request: &ToolBodyRequest) -> RestoreSink {
        let on_redrawn = Arc::clone(&self.on_redrawn);
        let (id, agent, theme) = (request.id.clone(), request.agent, request.theme);
        Box::new(move |body| {
            on_redrawn(ToolRedrawn {
                id,
                agent,
                theme,
                body: body.into(),
            });
        })
    }

    fn click(&self, click: ToolClickRequest) {
        let ToolClickRequest {
            row,
            body,
            detached,
        } = click;
        let finished = !body.clicks.is_empty();
        if finished && detached {
            self.draw_body(&body, self.redraw(&body));
            return;
        }
        match finished.then(|| self.calls.restore_item(&body)).flatten() {
            Some(item) => {
                let sink = self.redraw(&body);
                self.host.click_or_restore(body.id, row, item, sink);
            }
            None => self.host.request_click(body.id, row),
        }
    }

    fn set_appearance(&mut self, wire: Appearance) {
        match appearance(wire) {
            Ok((theme, output_lines)) => {
                self.calls.set_output_lines(output_lines);
                if self.own_theme {
                    makima_highlight::set_theme(theme);
                }
            }
            Err(error) => tracing::warn!(%error, "the client's appearance does not decode"),
        }
    }

    /// False when the host is gone.
    pub(super) fn perform(&mut self, call: HostCall) -> bool {
        let host = &self.host;
        match call {
            HostCall::Notify { session_id, notice } => host.notify(session_id, notice),
            HostCall::SessionOpened { session_id, source } => {
                if let Some(source) = source {
                    let SessionSource {
                        root,
                        events,
                        services: _,
                    } = *source;
                    if let Some(log) = self.calls.open(session_id, &root) {
                        host.observe_session(ToolEvents { root, events, log });
                    }
                }
            }
            HostCall::SessionRestored { session_id } => {
                if let Some(root) = self.calls.root(&session_id) {
                    host.notify_state_restored(root.clone());
                }
            }
            HostCall::SessionClosed { session_id, agents } => {
                self.calls.close(&session_id);
                host.session_closed(session_id, agents);
            }
            HostCall::ChatClosed { agent } => host.chat_closed(agent),
            HostCall::Appearance(appearance) => {
                self.set_appearance(*appearance);
                return !self.host.is_disconnected();
            }
            HostCall::ToolClick(click) => self.click(click),
            HostCall::Autocmd { event, data } => host.fire_autocmd(&event, data),
            HostCall::Version { current, latest } => {
                host.set_version(&current, latest.as_deref());
            }
            HostCall::ClockFormat(format) => host.set_clock_format(format),
            HostCall::Picker { id, event } => host.picker_event(id, event),
            HostCall::Keymap { id, target } => {
                return host.run_keybind_callback(id, target.map(|target| *target));
            }
            HostCall::BarClick { handle } => host.click_region(handle),
            HostCall::Toast { id, event } => host.toast_event(id, event),
            HostCall::Views(sessions) => self.views.publish(host, sessions),
            HostCall::InProcess(call) => return perform_in_process(host, *call),
        }
        !host.is_disconnected()
    }
}

fn perform_in_process(host: &EventHandle, call: InProcessCall) -> bool {
    match call {
        InProcessCall::InstallOrchestration(services) => {
            host.install_orchestration_services(services);
        }
        InProcessCall::SplashFrame(request) => return host.submit_splash_frame(request),
    }
    !host.is_disconnected()
}

impl HostRequest {
    pub(super) fn ask(self, bridge: &HostBridge) -> bool {
        let host = &bridge.host;
        host.post(match self {
            Self::Sync { reply } => return reply.send(()).is_ok(),
            Self::Body { request, receiver } => {
                return bridge.draw_body(&request, Box::new(|reply| receiver.receive(reply)));
            }
            Self::Completions { ctx, reply } => Request::CollectCompletionItems { ctx, reply },
            Self::Expand { text, reply } => Request::ExpandReferences { text, reply },
            Self::Label { label, ctx, reply } => Request::MessageLabel { label, ctx, reply },
        })
    }

    /// The request as a message, and what its response goes to.
    pub(super) fn encode(self, id: RequestId) -> Result<(String, PendingAnswer), CodecError> {
        Ok(match self {
            Self::Sync { reply } => (encode_request(id, SYNC, &())?, PendingAnswer::Sync(reply)),
            Self::Body { request, receiver } => {
                let ToolBodyRequest {
                    id: call,
                    agent,
                    clicks,
                    theme: _,
                } = request;
                let params = ToolBodyParams {
                    id: call,
                    agent,
                    clicks: click_targets(clicks),
                };
                (
                    encode_request(id, TOOL_BODY, &params)?,
                    PendingAnswer::Body(receiver),
                )
            }
            Self::Completions { ctx, reply } => (
                encode_request(id, REFERENCES_LIST, &ReferenceListParams::from(ctx))?,
                PendingAnswer::Completions(reply),
            ),
            Self::Expand { text, reply } => (
                encode_request(id, REFERENCES_EXPAND, &ExpandParams { text })?,
                PendingAnswer::Expansion(reply),
            ),
            Self::Label { label, ctx, reply } => (
                encode_request(id, MESSAGE_LABEL, &wire_label(label, *ctx))?,
                PendingAnswer::Label(reply),
            ),
        })
    }
}

fn encode_request(
    id: RequestId,
    method: &str,
    params: &impl Serialize,
) -> Result<String, CodecError> {
    Message::Request(RpcRequest::new(id, method, params)?).encode()
}

/// The caller a response goes to. Dropping it fails the caller at once.
pub(super) enum PendingAnswer {
    Sync(flume::Sender<()>),
    Body(BodyReceiver),
    Completions(flume::Sender<Vec<ItemSpec>>),
    Expansion(flume::Sender<Result<String, String>>),
    Label(flume::Sender<Option<String>>),
    Subscribed(Arc<Mirror>, flume::Sender<Result<(), String>>),
}

impl PendingAnswer {
    pub(super) fn resolve(self, response: Response) {
        let failed = match self {
            Self::Sync(reply) => response
                .into_result::<()>()
                .map(|()| reply.send(()).ok())
                .err(),
            Self::Body(receiver) => response
                .into_result::<ToolBody>()
                .map(|body| {
                    receiver.receive(body.into());
                    Some(())
                })
                .err(),
            Self::Completions(reply) => response
                .into_result::<ReferenceList>()
                .map(|list| {
                    reply
                        .send(list.items.into_iter().map(Into::into).collect())
                        .ok()
                })
                .err(),
            Self::Expansion(reply) => match response.into_result::<Expansion>() {
                Ok(Expansion { text }) => {
                    let _ = reply.send(Ok(text));
                    None
                }
                Err(error) if error.code == EXPANSION_REFUSED_CODE => {
                    let _ = reply.send(Err(error.message));
                    None
                }
                Err(error) => Some(error),
            },
            Self::Label(reply) => response
                .into_result::<LabelResult>()
                .map(|result| reply.send(result.label).ok())
                .err(),
            Self::Subscribed(mirror, reply) => {
                let subscribed = response
                    .into_result::<SubscribeResult>()
                    .map_err(|error| error.to_string())
                    .and_then(|result| mirror.caught_up(result).map_err(|error| error.to_string()));
                let _ = reply.send(subscribed);
                None
            }
        };
        if let Some(error) = failed {
            tracing::debug!(%error, "the host did not answer");
        }
    }
}

/// Asks {bridge}'s host what {request} wants to know. The future ends with the
/// encoded response. `None` for an unknown method.
pub(super) fn answer_request(
    bridge: &HostBridge,
    request: RpcRequest,
) -> Result<Option<LocalBoxFuture<'static, Result<String, CodecError>>>, CodecError> {
    let RpcRequest {
        id, method, params, ..
    } = request;
    Ok(Some(match method.as_str() {
        SYNC => Box::pin(async move { encode_result(id, &()) }),
        TOOL_BODY => {
            let ToolBodyParams {
                id: call,
                agent,
                clicks,
            } = from_value(params)?;
            let request = ToolBodyRequest {
                id: call,
                agent,
                clicks: click_rows(clicks),
                theme: 0,
            };
            let (reply, answer) = flume::bounded(1);
            let sink: RestoreSink = Box::new(move |body| {
                let _ = reply.send(body);
            });
            if !bridge.draw_body(&request, sink) {
                let error = RpcError::new(INVALID_PARAMS, UNKNOWN_CALL);
                return Ok(Some(Box::pin(async move { encode_error(id, error) })));
            }
            respond(id, answer, |body| Ok(ToolBody::from(body)))
        }
        REFERENCES_LIST => {
            let params: ReferenceListParams = from_value(params)?;
            let (reply, answer) = flume::bounded(1);
            HostRequest::Completions {
                ctx: params.into(),
                reply,
            }
            .ask(bridge);
            respond(id, answer, |items: Vec<ItemSpec>| {
                Ok(ReferenceList {
                    items: items.into_iter().map(Into::into).collect(),
                })
            })
        }
        REFERENCES_EXPAND => {
            let ExpandParams { text } = from_value(params)?;
            let (reply, answer) = flume::bounded(1);
            HostRequest::Expand { text, reply }.ask(bridge);
            respond(id, answer, |expanded: Result<String, String>| {
                expanded
                    .map(|text| Expansion { text })
                    .map_err(|error| RpcError::new(EXPANSION_REFUSED_CODE, error))
            })
        }
        MESSAGE_LABEL => {
            let (label, ctx) = label_request(from_value(params)?);
            let (reply, answer) = flume::bounded(1);
            HostRequest::Label {
                label,
                ctx: Box::new(ctx),
                reply,
            }
            .ask(bridge);
            respond(id, answer, |label| Ok(LabelResult { label }))
        }
        _ => return Ok(None),
    }))
}

fn respond<T: 'static, R: Serialize>(
    id: RequestId,
    answer: flume::Receiver<T>,
    convert: impl FnOnce(T) -> Result<R, RpcError> + 'static,
) -> LocalBoxFuture<'static, Result<String, CodecError>> {
    Box::pin(async move {
        let result = match answer.recv_async().await {
            Ok(value) => convert(value),
            Err(_) => Err(RpcError::new(INTERNAL_ERROR, HOST_STOPPED)),
        };
        match result {
            Ok(result) => encode_result(id, &result),
            Err(error) => encode_error(id, error),
        }
    })
}
