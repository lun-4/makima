//! The calls behind a frontend's port: their protocol messages, and how the
//! worker performs them on the live host.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures::future::LocalBoxFuture;
#[cfg(debug_assertions)]
use makima_agent::EventSender;
use makima_agent::{AgentEvent, AgentId, AgentRef, SessionMailbox};
use makima_config::ClockFormat;
use makima_domain::LockExt;
use makima_protocol::files::FilesCancel;
use makima_protocol::frontend::{
    Autocmd, ChatClosed, ClockFormatParams, LabelResult, SessionClosed, SessionRestored,
    VersionInfo,
};
use makima_protocol::hello::ClientId;
use makima_protocol::key::{KeymapPress, KeymapTarget};
use makima_protocol::mcp::McpToggle;
use makima_protocol::method::{
    APPEARANCE, AUTOCMD, BAR_CLICK, CHAT_CLOSED, CLOCK_FORMAT, FILES_CANCEL, KEYMAP_PRESS,
    MCP_TOGGLE, MESSAGE_LABEL, MODELS_REFRESH, NOTIFY, PICKER_EVENT, PLAN_EDIT, REFERENCES_EXPAND,
    REFERENCES_LIST, SESSION_ACTIVATE, SESSION_CLOSED, SESSION_NOTIFY, SESSION_RESTORED, SYNC,
    TOAST_EVENT, TOOL_BODY, TOOL_CLICK, VERSION, VIEWS,
};
use makima_protocol::plan::PlanEditParams;
use makima_protocol::reference::{
    EXPANSION_REFUSED_CODE, ExpandParams, Expansion, ReferenceList, ReferenceListParams,
};
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, Message, Notification, Request as RpcRequest,
    RequestId, Response, RpcError,
};
use makima_protocol::session::SessionNotify;
use makima_protocol::status::{BarClick, ToastEventParams};
use makima_protocol::subscribe::{SessionParams, SubscribeResult};
use makima_protocol::tool::{Appearance, ToolBody, ToolBodyParams, ToolClick, ToolRedrawn};
use makima_protocol::ui::PickerEventParams;
use makima_providers::ProviderRegistry;
use serde::Serialize;
use serde_json::{Value, from_value};

use super::branches::Branches;
use super::convert::{
    appearance, click_row, click_rows, click_target, click_targets, clock_format, host_notice,
    label_request, wire_clock_format, wire_label, wire_notice,
};
use super::host::{HostReply, answer_host};
use super::session::Mirror;
use super::views::{FrontendSession, ViewPublisher, decode_views, encode_views};
use super::{encode_error, encode_notification, encode_result};
use crate::agent_autocmd::ToolEvents;
use crate::orchestration::{AgentOrchestration, OrchestrationServices, TrustedTarget};
use crate::runtime::{Request, RestoreReply, RestoreSink};
use crate::session_control::SessionControl;
use crate::session_host::{KnownSessions, ServedNews, SessionHost};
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
        target: Option<KeymapTarget>,
    },
    BarClick {
        handle: u32,
    },
    Toast {
        id: u32,
        event: ToastEvent,
    },
    Views(Vec<FrontendSession>),
    /// Lets the agents of an opened session run.
    Activate {
        session_id: String,
    },
    McpToggle(McpToggle),
    RefreshModels {
        session_id: String,
    },
    CancelWalk(FilesCancel),
    SessionNotify(SessionNotify),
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

/// Takes the bodies of finished calls, as [`AgentEvent::ToolSnapshot`] and
/// [`AgentEvent::ToolHeaderSnapshot`].
#[derive(Clone)]
pub struct BodySink(Arc<dyn Fn(AgentEvent) + Send + Sync>);

impl BodySink {
    pub(super) fn new(take: impl Fn(AgentEvent) + Send + Sync + 'static) -> Self {
        Self(Arc::new(take))
    }

    #[cfg(debug_assertions)]
    pub fn send_for_test(&self, event: AgentEvent) {
        (self.0)(event);
    }

    fn take(&self, id: &str, theme: u64, reply: RestoreReply) {
        reply.emit(id, Some(theme), |_, event| (self.0)(event));
    }
}

#[cfg(debug_assertions)]
impl From<EventSender> for BodySink {
    fn from(sender: EventSender) -> Self {
        Self::new(move |event| {
            let _ = sender.send(event);
        })
    }
}

/// Where the body of a call goes.
pub(super) struct BodyReceiver {
    pub(super) id: String,
    pub(super) theme: u64,
    pub(super) sink: BodySink,
    pub(super) batch: Option<Arc<RestoreBatch>>,
}

impl BodyReceiver {
    pub(super) fn receive(self, reply: RestoreReply) {
        self.sink.take(&self.id, self.theme, reply);
        drop(self.batch);
    }
}

/// Where the bodies go that clicks drew again: one sink per chat, the one
/// its last click named.
#[derive(Clone, Default)]
pub(super) struct ClickedChats(Arc<Mutex<HashMap<Option<AgentId>, BodySink>>>);

impl ClickedChats {
    pub(super) fn clicked(&self, agent: Option<AgentId>, sink: BodySink) {
        self.0.lock_unpoisoned().insert(agent, sink);
    }

    pub(super) fn redrawn(&self, redrawn: ToolRedrawn) {
        let ToolRedrawn {
            id,
            agent,
            theme,
            body,
        } = redrawn;
        if let Some(sink) = self.0.lock_unpoisoned().get(&agent) {
            sink.take(&id, theme, body.into());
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
    /// Only a worker opens editors, so a direct host drops it.
    EditPlan {
        params: PlanEditParams,
        /// Closes once the edit is over.
        ended: flume::Sender<Infallible>,
    },
    /// Performed by the session host.
    Host {
        method: &'static str,
        params: Value,
        reply: HostReply,
    },
}

impl HostCall {
    /// The method of a call that says how the client is from now on. The
    /// last one of each counts.
    pub(super) fn retained(&self) -> Option<&'static str> {
        match self {
            Self::Appearance(_) => Some(APPEARANCE),
            Self::ClockFormat(_) => Some(CLOCK_FORMAT),
            Self::Version { .. } => Some(VERSION),
            Self::Views(_) => Some(VIEWS),
            _ => None,
        }
    }

    pub(super) fn encode(self) -> Result<String, CodecError> {
        match self {
            Self::Notify { session_id, notice } => {
                encode_notification(NOTIFY, &wire_notice(session_id, notice))
            }
            Self::SessionClosed { session_id, agents } => {
                encode_notification(SESSION_CLOSED, &SessionClosed { session_id, agents })
            }
            Self::ChatClosed { agent } => encode_notification(CHAT_CLOSED, &ChatClosed { agent }),
            Self::SessionRestored { session_id } => {
                encode_notification(SESSION_RESTORED, &SessionRestored { session_id })
            }
            Self::Appearance(appearance) => encode_notification(APPEARANCE, &appearance),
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
            ),
            Self::Autocmd { event, data } => encode_notification(AUTOCMD, &Autocmd { event, data }),
            Self::Version { current, latest } => {
                encode_notification(VERSION, &VersionInfo { current, latest })
            }
            Self::ClockFormat(format) => encode_notification(
                CLOCK_FORMAT,
                &ClockFormatParams {
                    format: wire_clock_format(format),
                },
            ),
            Self::Picker { id, event } => encode_notification(
                PICKER_EVENT,
                &PickerEventParams {
                    picker: id,
                    event: event.into(),
                },
            ),
            Self::Keymap { id, target } => {
                encode_notification(KEYMAP_PRESS, &KeymapPress { id, target })
            }
            Self::BarClick { handle } => encode_notification(BAR_CLICK, &BarClick { handle }),
            Self::Toast { id, event } => encode_notification(
                TOAST_EVENT,
                &ToastEventParams {
                    id,
                    event: event.into(),
                },
            ),
            Self::Views(sessions) => encode_notification(VIEWS, &encode_views(sessions)),
            Self::Activate { session_id } => {
                encode_notification(SESSION_ACTIVATE, &SessionParams { session_id })
            }
            Self::McpToggle(toggle) => encode_notification(MCP_TOGGLE, &toggle),
            Self::RefreshModels { session_id } => {
                encode_notification(MODELS_REFRESH, &SessionParams { session_id })
            }
            Self::CancelWalk(cancel) => encode_notification(FILES_CANCEL, &cancel),
            Self::SessionNotify(notify) => encode_notification(SESSION_NOTIFY, &notify),
        }
    }

    #[cfg(debug_assertions)]
    pub(super) fn from_line(line: &str) -> Result<Self, CodecError> {
        let call = match Message::decode(line)? {
            Message::Notification(notification) => Self::decode(notification)?,
            Message::Request(_) | Message::Response(_) => None,
        };
        Ok(call.expect("a call is a known notification"))
    }

    /// `None` for a method that is no call.
    pub(super) fn decode(notification: Notification) -> Result<Option<Self>, CodecError> {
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
            SESSION_RESTORED => {
                let SessionRestored { session_id } = from_value(params)?;
                Self::SessionRestored { session_id }
            }
            APPEARANCE => Self::Appearance(from_value(params)?),
            SESSION_NOTIFY => Self::SessionNotify(from_value(params)?),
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
                let KeymapPress { id, target } = from_value(params)?;
                Self::Keymap { id, target }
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
            VIEWS => Self::Views(decode_views(from_value(params)?)),
            SESSION_ACTIVATE => {
                let SessionParams { session_id } = from_value(params)?;
                Self::Activate { session_id }
            }
            MCP_TOGGLE => Self::McpToggle(from_value(params)?),
            MODELS_REFRESH => {
                let SessionParams { session_id } = from_value(params)?;
                Self::RefreshModels { session_id }
            }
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
    branches: Branches,
    pub(super) calls: ToolCalls,
    pub(super) sessions: SessionHost,
    /// The sessions that Lua was told of.
    known: KnownSessions,
    /// What the open sessions share, known from the first one on.
    orchestration: Option<Arc<AgentOrchestration>>,
    providers: Option<Arc<ProviderRegistry>>,
    /// Whether this process has a theme of its own. Inside the client's
    /// process the client has set it already, and may be a theme ahead.
    own_theme: bool,
    on_redrawn: OnRedrawn,
}

/// Takes the bodies that clicks drew again.
type OnRedrawn = Arc<dyn Fn(ToolRedrawn) + Send + Sync>;

impl HostBridge {
    pub(super) fn new(host: EventHandle, sessions: SessionHost, own_theme: bool) -> Self {
        Self {
            host,
            views: ViewPublisher::default(),
            branches: Branches::default(),
            calls: ToolCalls::default(),
            sessions,
            known: KnownSessions::default(),
            orchestration: None,
            providers: None,
            own_theme,
            on_redrawn: Arc::new(drop),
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

    /// Has the bodies that the next clicks draw again go to {on_redrawn}.
    pub(super) fn redraw_for(&mut self, on_redrawn: impl Fn(ToolRedrawn) + Send + Sync + 'static) {
        self.on_redrawn = Arc::new(on_redrawn);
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

    /// Lua needs these before anything of the session reaches it. Installing
    /// them wakes agents, so it happens once.
    fn install_services(&mut self, control: SessionControl) {
        let SessionControl {
            orchestration,
            providers,
            ..
        } = control;
        self.providers = Some(providers);
        let installed = self.orchestration.as_ref();
        if installed.is_none_or(|installed| !Arc::ptr_eq(installed, &orchestration)) {
            self.host
                .install_orchestration_services(orchestration.clone());
            self.orchestration = Some(orchestration);
        }
    }

    /// Tells Lua of the sessions served since the last call. It fires the
    /// autocmds of their agents and finds their tool calls from then on.
    pub(super) fn meet_sessions(&mut self) {
        self.sessions.sync_roots();
        let ServedNews { gone, new } = self.sessions.news_of(&mut self.known);
        for id in gone {
            self.calls.close(&id);
        }
        for (session_id, source) in new {
            let SessionSource {
                root,
                events,
                services,
            } = source;
            if let Some(control) = services.control {
                self.install_services(control);
            }
            if let Some(log) = self.calls.open(session_id, &root) {
                let events = events.subscribe();
                self.host.observe_session(ToolEvents { root, events, log });
            }
        }
    }

    /// The authority a keymap callback runs under, `None` once the agent is
    /// gone.
    fn trusted(&self, target: &KeymapTarget) -> Option<TrustedTarget> {
        let KeymapTarget { session_id, agent } = target;
        let target = self.calls.root(session_id)?.manager().lookup(*agent).ok()?;
        let template = self.orchestration.as_ref()?.template(&target).ok()?;
        Some(TrustedTarget { target, template })
    }

    /// Plugins act on the agent that the user looks at.
    fn select_agent(&self) {
        let Some(orchestration) = &self.orchestration else {
            return;
        };
        let selected = self.views.selected().and_then(|(session, agent)| {
            let agent = self.calls.root(session)?.manager().lookup(agent).ok()?;
            agent.validate_live().is_ok().then_some(agent)
        });
        orchestration.select(selected);
    }

    /// The session the client focuses, and its root.
    pub(super) fn focused(&self) -> Option<(&str, &AgentRef)> {
        let session = self.focused_session()?;
        Some((session, self.calls.root(session)?))
    }

    pub(super) fn focused_session(&self) -> Option<&str> {
        self.views.focused()
    }

    pub(super) fn providers(&self) -> Option<&Arc<ProviderRegistry>> {
        self.providers.as_ref()
    }

    /// Resolves once [`Self::show_branches`] has something to do. Cancel-safe.
    pub(super) async fn branch_read(&mut self) {
        self.branches.next().await;
    }

    pub(super) fn show_branches(&mut self) {
        self.views.update_branches(&self.host, &self.branches);
    }

    #[cfg(debug_assertions)]
    pub(super) fn settle_branches(&mut self) {
        smol::block_on(self.branches.settle());
        self.show_branches();
    }

    /// The live agent whose plan {params} names, and the file it is in.
    pub(super) fn plan_of(&self, params: &PlanEditParams) -> Option<(AgentRef, PathBuf)> {
        let PlanEditParams { session_id, agent } = params;
        let target = self.calls.root(session_id)?.manager().lookup(*agent).ok()?;
        let config = target.effective_config().ok().flatten()?;
        let path = config.mode.plan_path()?.to_path_buf();
        Some((target, path))
    }

    /// Performs {call} of {client}. False when the host is gone.
    pub(super) fn perform(&mut self, client: Option<ClientId>, call: HostCall) -> bool {
        self.meet_sessions();
        let host = &self.host;
        match call {
            HostCall::Notify { session_id, notice } => host.notify(session_id, notice),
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
                let target = target.and_then(|target| self.trusted(&target));
                return host.run_keybind_callback_for(client, id, target);
            }
            HostCall::BarClick { handle } => host.click_region_for(client, handle),
            HostCall::Toast { id, event } => host.toast_event(id, event),
            HostCall::Views(sessions) => {
                let dirs: HashSet<&str> = sessions
                    .iter()
                    .map(|session| session.view.cwd.as_str())
                    .collect();
                self.branches.follow(&dirs);
                self.views
                    .publish(host, sessions, &self.calls, &self.branches);
                self.select_agent();
            }
            HostCall::Activate { session_id } => self.sessions.activate(&session_id),
            HostCall::McpToggle(toggle) => self.sessions.toggle_mcp(toggle),
            HostCall::RefreshModels { session_id } => {
                if let Err(error) = self.sessions.refresh_models(&session_id) {
                    tracing::warn!(%error, session_id, "models were not looked for again");
                }
            }
            HostCall::SessionNotify(SessionNotify { id, text, wake }) => {
                if let Err(error) = SessionMailbox::notify(id, text, wake) {
                    tracing::warn!(%error, "a report of another tab was dropped");
                }
            }
            HostCall::CancelWalk(FilesCancel { walk }) => {
                tracing::warn!(walk, "only whoever serves the client has its file walks");
            }
        }
        !self.host.is_disconnected()
    }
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
            Self::EditPlan { .. } => return false,
            Self::Host {
                method,
                params,
                reply,
            } => {
                let answer = answer_host(&bridge.sessions, method, params, async {})
                    .expect("a host call passes the codec")
                    .expect("the host knows its calls");
                smol::spawn(async move {
                    let _ = reply.send(answer.await.map_err(Into::into));
                })
                .detach();
                return true;
            }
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
            Self::EditPlan { params, ended } => (
                encode_request(id, PLAN_EDIT, &params)?,
                PendingAnswer::PlanEdited(ended),
            ),
            Self::Host {
                method,
                params,
                reply,
            } => (
                encode_request(id, method, &params)?,
                PendingAnswer::Host(reply),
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
    PlanEdited(flume::Sender<Infallible>),
    Host(HostReply),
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
            Self::PlanEdited(ended) => {
                drop(ended);
                response.into_result::<()>().err()
            }
            Self::Host(reply) => {
                let _ = reply.send(response.into_result().map_err(Into::into));
                None
            }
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
