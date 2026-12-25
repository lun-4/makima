//! The calls behind a frontend's port: their protocol messages, and how the
//! worker performs them on the live host.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures_lite::future::{or, pending};
#[cfg(debug_assertions)]
use makima_agent::EventSender;
use makima_agent::{AgentEvent, AgentId, AgentRef, CallFeed, SessionMailbox};
use makima_domain::LockExt;
use makima_protocol::frontend::{
    Autocmd, ClockFormatParams, LabelResult, SessionClosed, SessionRestored, VersionInfo,
};
use makima_protocol::hello::ClientId;
use makima_protocol::key::{KeymapPress, KeymapTarget};
use makima_protocol::method::{
    APPEARANCE, AUTOCMD, BAR_CLICK, CHAT_CLOSED, CLOCK_FORMAT, KEYMAP_PRESS, MCP_TOGGLE,
    MESSAGE_LABEL, MODELS_REFRESH, NOTIFY, PICKER_EVENT, REFERENCES_EXPAND, REFERENCES_LIST,
    RequestMethod, SESSION_ACTIVATE, SESSION_CLOSED, SESSION_NOTIFY, SESSION_RESTORED, SYNC,
    TOAST_EVENT, TOOL_BODY, TOOL_CLICK, VERSION, VIEWS, read,
};
use makima_protocol::plan::PlanEditParams;
use makima_protocol::reference::{EXPANSION_REFUSED_CODE, Expansion, ReferenceList};
use makima_protocol::rpc::{CodecError, INTERNAL_ERROR, INVALID_PARAMS, Notification, RpcError};
use makima_protocol::session::{Handover, SessionNotify};
use makima_protocol::status::{BarClick, ToastEventParams};
use makima_protocol::subscribe::SessionParams;
use makima_protocol::tool::{Appearance, ToolBodyParams, ToolRedrawn};
use makima_protocol::ui::PickerEventParams;
use makima_providers::ProviderRegistry;
use serde_json::{Value, from_value, to_value};

use super::branches::Branches;
use super::convert::{appearance, click_rows, clicked, clock_format, host_notice, label_request};
use super::host::value;
use super::surface::changed_since;
use super::views::{OwnFacts, ViewPublisher, decode_views};
use crate::EventHandle;
use crate::agent_autocmd::ToolEvents;
use crate::orchestration::{AgentOrchestration, OrchestrationServices, TrustedTarget};
use crate::runtime::{Request, RestoreReply, RestoreSink};
use crate::session_control::SessionControl;
use crate::session_host::{KnownSessions, ServedNews, SessionHost};
use crate::tool_calls::{SessionSource, ToolBodyRequest, ToolCalls};

pub(super) const HOST_STOPPED: &str = "the plugin host stopped";
const UNKNOWN_CALL: &str = "no finished tool call with this id has a body to draw";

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

    pub(super) fn take(&self, id: &str, theme: u64, reply: RestoreReply) {
        let (events, sent) = flume::unbounded();
        let feed = CallFeed::of_ended(id, "".into(), EventSender::new(events));
        reply.emit(&feed, Some(theme));
        for envelope in sent.try_iter() {
            (self.0)(envelope.event);
        }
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

/// Takes the answer to a request. Dropping it is how the request fails.
pub(super) type Answer = Box<dyn FnOnce(Result<Value, RpcError>) + Send>;

pub(super) struct HostRequest {
    pub(super) method: &'static str,
    pub(super) params: Value,
    pub(super) answer: Answer,
}

impl HostRequest {
    pub(super) fn new<M: RequestMethod>(
        params: &M::Params,
        answer: impl FnOnce(Result<M::Result, RpcError>) + Send + 'static,
    ) -> Result<Self, CodecError> {
        Ok(Self {
            method: M::NAME,
            params: to_value(params)?,
            answer: Box::new(|result| {
                answer(result.and_then(|value| {
                    from_value(value)
                        .map_err(|error| RpcError::new(INTERNAL_ERROR, error.to_string()))
                }));
            }),
        })
    }

    /// Only that the worker has everything sent before it.
    pub(super) fn sync<M>(params: &M::Params, done: flume::Sender<()>) -> Result<Self, CodecError>
    where
        M: RequestMethod<Result = ()>,
    {
        Self::new::<M>(params, move |result| {
            if result.is_ok() {
                let _ = done.send(());
            }
        })
    }
}

fn handover_of(sessions: &SessionHost) -> Option<Arc<Handover>> {
    let custody = sessions.custody()?;
    Some(custody.shown().load_full())
}

/// The worker's end of the calls: performs them on the live host.
pub(super) struct HostBridge {
    pub(super) host: EventHandle,
    views: ViewPublisher,
    branches: Branches,
    /// What the views say of the daemon, `None` until something does.
    handover: Option<Arc<Handover>>,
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
            handover: None,
            calls: ToolCalls::default(),
            sessions,
            known: KnownSessions::default(),
            orchestration: None,
            providers: None,
            own_theme,
            on_redrawn: Arc::new(drop),
        }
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
            if let Some(item) = self.calls.restore_item(&body) {
                self.host.restore_into(item, self.redraw(&body));
            }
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

    /// Resolves once [`Self::show_facts`] has something to do. Cancel-safe.
    pub(super) async fn facts_changed(&mut self) {
        or(self.branches.next(), async {
            match self.sessions.custody() {
                Some(custody) => changed_since(custody.shown(), self.handover.as_ref()).await,
                None => pending().await,
            }
        })
        .await;
    }

    pub(super) fn show_facts(&mut self) {
        self.handover = handover_of(&self.sessions);
        let facts = OwnFacts {
            branches: &self.branches,
            handover: self.handover.clone(),
        };
        self.views.update_facts(&self.host, &facts);
    }

    #[cfg(debug_assertions)]
    pub(super) fn settle_branches(&mut self) {
        smol::block_on(self.branches.settle());
        self.show_facts();
    }

    /// The live agent whose plan {params} names, and the file it is in.
    pub(super) fn plan_of(&self, params: &PlanEditParams) -> Option<(AgentRef, PathBuf)> {
        let PlanEditParams { session_id, agent } = params;
        let target = self.calls.root(session_id)?.manager().lookup(*agent).ok()?;
        let config = target.effective_config().ok().flatten()?;
        let path = config.mode.plan_path()?.to_path_buf();
        Some((target, path))
    }

    /// Performs what {client} tells. False when the host is gone.
    pub(super) fn perform(
        &mut self,
        client: Option<ClientId>,
        told: Notification,
    ) -> Result<bool, CodecError> {
        self.meet_sessions();
        let host = &self.host;
        let Notification { method, params, .. } = told;
        match method.as_str() {
            NOTIFY => {
                let (session_id, notice) = host_notice(read::<NOTIFY>(params)?);
                host.notify(session_id, notice);
            }
            SESSION_RESTORED => {
                let SessionRestored { session_id } = read::<SESSION_RESTORED>(params)?;
                if let Some(root) = self.calls.root(&session_id) {
                    host.notify_state_restored(root.clone());
                }
            }
            SESSION_CLOSED => {
                let SessionClosed { session_id, agents } = read::<SESSION_CLOSED>(params)?;
                self.calls.close(&session_id);
                host.session_closed(session_id, agents);
            }
            CHAT_CLOSED => host.chat_closed(read::<CHAT_CLOSED>(params)?.agent),
            APPEARANCE => self.set_appearance(read::<APPEARANCE>(params)?),
            TOOL_CLICK => self.click(clicked(read::<TOOL_CLICK>(params)?)),
            AUTOCMD => {
                let Autocmd { event, data } = read::<AUTOCMD>(params)?;
                host.fire_autocmd(&event, data);
            }
            VERSION => {
                let VersionInfo { current, latest } = read::<VERSION>(params)?;
                host.set_version(&current, latest.as_deref());
            }
            CLOCK_FORMAT => {
                let ClockFormatParams { format } = read::<CLOCK_FORMAT>(params)?;
                host.set_clock_format(clock_format(format));
            }
            PICKER_EVENT => {
                let PickerEventParams { picker, event } = read::<PICKER_EVENT>(params)?;
                host.picker_event(picker, event.into());
            }
            KEYMAP_PRESS => {
                let KeymapPress { id, target } = read::<KEYMAP_PRESS>(params)?;
                let target = target.and_then(|target| self.trusted(&target));
                return Ok(host.run_keybind_callback_for(client, id, target));
            }
            BAR_CLICK => {
                let BarClick { handle, span } = read::<BAR_CLICK>(params)?;
                host.click_region_for(client, handle, span);
            }
            TOAST_EVENT => {
                let ToastEventParams { id, event } = read::<TOAST_EVENT>(params)?;
                host.toast_event(id, event.into());
            }
            VIEWS => {
                let sessions = decode_views(read::<VIEWS>(params)?);
                let dirs: HashSet<&str> = sessions
                    .iter()
                    .map(|session| session.view.cwd.as_str())
                    .collect();
                self.branches.follow(&dirs);
                self.handover = handover_of(&self.sessions);
                let facts = OwnFacts {
                    branches: &self.branches,
                    handover: self.handover.clone(),
                };
                for session in &sessions {
                    if !session.view.restoring {
                        self.sessions.drawn(&session.view.session_id);
                    }
                }
                self.views.publish(host, sessions, &self.calls, &facts);
                self.select_agent();
            }
            SESSION_ACTIVATE => {
                let SessionParams { session_id } = read::<SESSION_ACTIVATE>(params)?;
                self.sessions.activate(&session_id);
            }
            MCP_TOGGLE => self.sessions.toggle_mcp(read::<MCP_TOGGLE>(params)?),
            MODELS_REFRESH => {
                let SessionParams { session_id } = read::<MODELS_REFRESH>(params)?;
                if let Err(error) = self.sessions.refresh_models(&session_id) {
                    tracing::warn!(%error, session_id, "models were not looked for again");
                }
            }
            SESSION_NOTIFY => {
                let SessionNotify { id, text, wake } = read::<SESSION_NOTIFY>(params)?;
                if let Err(error) = SessionMailbox::notify(id, text, wake) {
                    tracing::warn!(%error, "a report of another tab was dropped");
                }
            }
            _ => tracing::warn!(%method, "unknown client notification"),
        }
        Ok(!self.host.is_disconnected())
    }
}

/// Has {bridge}'s host answer a request. False for a method that is not the
/// host's.
pub(super) fn answer_request(
    bridge: &HostBridge,
    method: &str,
    params: Value,
    answer: Answer,
) -> Result<bool, CodecError> {
    let host = &bridge.host;
    match method {
        SYNC => answer(value::<SYNC>(())),
        TOOL_BODY => {
            let ToolBodyParams {
                id: call,
                agent,
                clicks,
                header_only,
            } = read::<TOOL_BODY>(params)?;
            let request = ToolBodyRequest {
                id: call,
                agent,
                clicks: click_rows(clicks),
                theme: 0,
                header_only,
            };
            match bridge.calls.restore_item(&request) {
                Some(item) => host.restore_into(
                    item,
                    Box::new(|body| answer(value::<TOOL_BODY>(body.into()))),
                ),
                None => answer(Err(RpcError::new(INVALID_PARAMS, UNKNOWN_CALL))),
            }
        }
        REFERENCES_LIST => {
            host.post(Request::CollectCompletionItems {
                ctx: read::<REFERENCES_LIST>(params)?.into(),
                reply: Box::new(|items| {
                    let items = items.into_iter().map(Into::into).collect();
                    answer(value::<REFERENCES_LIST>(ReferenceList { items }));
                }),
            });
        }
        REFERENCES_EXPAND => {
            host.post(Request::ExpandReferences {
                text: read::<REFERENCES_EXPAND>(params)?.text,
                reply: Box::new(|expanded| {
                    answer(match expanded {
                        Ok(text) => value::<REFERENCES_EXPAND>(Expansion { text }),
                        Err(error) => Err(RpcError::new(EXPANSION_REFUSED_CODE, error)),
                    });
                }),
            });
        }
        MESSAGE_LABEL => {
            let (label, ctx) = label_request(read::<MESSAGE_LABEL>(params)?);
            host.post(Request::MessageLabel {
                label,
                ctx: Box::new(ctx),
                reply: Box::new(|label| answer(value::<MESSAGE_LABEL>(LabelResult { label }))),
            });
        }
        _ => return Ok(false),
    }
    Ok(true)
}
