//! The calls behind a frontend's port: their protocol messages, and how the
//! worker performs them on the live host.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use futures::future::LocalBoxFuture;
use makima_agent::{AgentId, AgentManagerHandle, AgentRef, EventSender};
use makima_config::ClockFormat;
use makima_protocol::frontend::{
    Autocmd, ChatClosed, ClockFormatParams, LabelResult, SessionClosed, VersionInfo,
};
use makima_protocol::key::KeymapPress;
use makima_protocol::method::{
    AUTOCMD, BAR_CLICK, CHAT_CLOSED, CLOCK_FORMAT, KEYMAP_PRESS, MESSAGE_LABEL, NOTIFY,
    PICKER_EVENT, REFERENCES_EXPAND, REFERENCES_LIST, SESSION_CLOSED, TOAST_EVENT, TOOL_CLICK,
    VERSION, VIEWS,
};
use makima_protocol::reference::{
    EXPANSION_REFUSED_CODE, ExpandParams, Expansion, ReferenceList, ReferenceListParams,
};
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, Message, Notification, Request as RpcRequest, RequestId, Response,
    RpcError,
};
use makima_protocol::status::{BarClick, ToastEventParams};
use makima_protocol::tool::ToolClick;
use makima_protocol::ui::PickerEventParams;
use serde::Serialize;
use serde_json::{Value, from_value};

use super::convert::{
    click_row, click_target, clock_format, host_notice, label_request, wire_clock_format,
    wire_label, wire_notice,
};
use super::views::{Attached, FrontendSession, ViewPublisher, decode_views, encode_views};
use super::{ClientPacket, encode_error, encode_notification, encode_result};
use crate::orchestration::{OrchestrationServices, TrustedTarget};
use crate::runtime::{Request, SplashFrameRequest};
use crate::{
    CompletionCtx, EventHandle, HostNotice, ItemSpec, MessageLabel, MessageLabelContext,
    PickerEvent, ProviderUsageInvalidation, ProviderUsageSnapshot, RestoreItem, ToastEvent,
};

const HOST_STOPPED: &str = "the plugin host stopped";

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
    ToolClick {
        tool_use_id: String,
        row: usize,
    },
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
    Restore {
        item: RestoreItem,
        event_tx: EventSender,
    },
    ClickOrRestore {
        tool_use_id: String,
        row: usize,
        item: RestoreItem,
        event_tx: EventSender,
    },
    RestoreComplete(Arc<AtomicBool>),
    StateRestored(AgentRef),
    /// What a tool call of a live agent did.
    AgentAutocmd {
        event: &'static str,
        agent: AgentRef,
        data: Value,
    },
    ObserveAgents(AgentManagerHandle),
    InstallOrchestration(Arc<dyn OrchestrationServices>),
    /// Belongs inside the worker, next to `ProviderUsageAck`.
    ProviderUsage {
        snapshot: ProviderUsageSnapshot,
        invalidation: Option<ProviderUsageInvalidation>,
    },
    SplashFrame(SplashFrameRequest),
}

/// A call with an answer. Dropping `reply` is how it fails.
pub(super) enum HostRequest {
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
            Self::ToolClick { tool_use_id, row } => encode_notification(
                TOOL_CLICK,
                &ToolClick {
                    id: tool_use_id,
                    target: click_target(row),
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
            TOOL_CLICK => {
                let ToolClick { id, target } = from_value(params)?;
                Self::ToolClick {
                    tool_use_id: id,
                    row: click_row(target),
                }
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
                        Some(Attached::ViewSources(_)) | None => None,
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
                    Some(Attached::KeymapTarget(_)) | None => Vec::new(),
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
}

impl HostBridge {
    pub(super) fn new(host: EventHandle) -> Self {
        Self {
            host,
            views: ViewPublisher::default(),
        }
    }

    /// False when the host is gone.
    pub(super) fn perform(&mut self, call: HostCall) -> bool {
        let host = &self.host;
        match call {
            HostCall::Notify { session_id, notice } => host.notify(session_id, notice),
            HostCall::SessionClosed { session_id, agents } => {
                host.session_closed(session_id, agents);
            }
            HostCall::ChatClosed { agent } => host.chat_closed(agent),
            HostCall::ToolClick { tool_use_id, row } => host.request_click(tool_use_id, row),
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
        InProcessCall::Restore { item, event_tx } => host.request_restore(item, event_tx),
        InProcessCall::ClickOrRestore {
            tool_use_id,
            row,
            item,
            event_tx,
        } => host.request_click_with_fallback(tool_use_id, row, item, event_tx),
        InProcessCall::RestoreComplete(flag) => host.send_restore_complete(flag),
        InProcessCall::StateRestored(target) => host.notify_state_restored(target),
        InProcessCall::AgentAutocmd { event, agent, data } => {
            host.fire_agent_autocmd(event, agent, data);
        }
        InProcessCall::ObserveAgents(manager) => host.observe_agents(&manager),
        InProcessCall::InstallOrchestration(services) => {
            host.install_orchestration_services(services);
        }
        InProcessCall::ProviderUsage {
            snapshot,
            invalidation,
        } => return host.provider_usage_changed(snapshot, invalidation),
        InProcessCall::SplashFrame(request) => return host.submit_splash_frame(request),
    }
    !host.is_disconnected()
}

impl HostRequest {
    pub(super) fn ask(self, host: &EventHandle) -> bool {
        host.post(match self {
            Self::Completions { ctx, reply } => Request::CollectCompletionItems { ctx, reply },
            Self::Expand { text, reply } => Request::ExpandReferences { text, reply },
            Self::Label { label, ctx, reply } => Request::MessageLabel { label, ctx, reply },
        })
    }

    /// The request as a message, and what its response goes to.
    pub(super) fn encode(self, id: RequestId) -> Result<(String, PendingAnswer), CodecError> {
        Ok(match self {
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
    Completions(flume::Sender<Vec<ItemSpec>>),
    Expansion(flume::Sender<Result<String, String>>),
    Label(flume::Sender<Option<String>>),
}

impl PendingAnswer {
    pub(super) fn resolve(self, response: Response) {
        let failed = match self {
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
        };
        if let Some(error) = failed {
            tracing::debug!(%error, "the host did not answer");
        }
    }
}

/// Asks {host} what {request} wants to know. The future ends with the
/// encoded response. `None` for an unknown method.
pub(super) fn answer_request(
    host: &EventHandle,
    request: RpcRequest,
) -> Result<Option<LocalBoxFuture<'static, Result<String, CodecError>>>, CodecError> {
    let RpcRequest {
        id, method, params, ..
    } = request;
    Ok(Some(match method.as_str() {
        REFERENCES_LIST => {
            let params: ReferenceListParams = from_value(params)?;
            let (reply, answer) = flume::bounded(1);
            HostRequest::Completions {
                ctx: params.into(),
                reply,
            }
            .ask(host);
            respond(id, answer, |items: Vec<ItemSpec>| {
                Ok(ReferenceList {
                    items: items.into_iter().map(Into::into).collect(),
                })
            })
        }
        REFERENCES_EXPAND => {
            let ExpandParams { text } = from_value(params)?;
            let (reply, answer) = flume::bounded(1);
            HostRequest::Expand { text, reply }.ask(host);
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
            .ask(host);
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
