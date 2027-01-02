//! What a frontend calls on its plugin host. Every call crosses the worker
//! protocol in the order it was made.

#[cfg(debug_assertions)]
mod direct;

use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::{BoxFuture, ready};
use makima_agent::AgentId;
use makima_config::{ClockFormat, ToolOutputLines};
use makima_domain::LockExt;
use makima_protocol::files::FilesCancel;
use makima_protocol::frontend::{
    Autocmd, ChatClosed, ClockFormatParams, SessionClosed, SessionRestored, VersionInfo,
};
use makima_protocol::key::{KeymapPress, KeymapTarget};
use makima_protocol::mcp::McpToggle;
use makima_protocol::method::{
    APPEARANCE, AUTOCMD, BAR_CLICK, CHAT_CLOSED, CLOCK_FORMAT, FILES_CANCEL, KEYMAP_PRESS,
    MCP_TOGGLE, MESSAGE_LABEL, MODELS_REFRESH, Method, NOTIFY, PICKER_EVENT, PLAN_EDIT,
    REFERENCES_EXPAND, REFERENCES_LIST, RequestMethod, SCREEN, SESSION_ACTIVATE, SESSION_CLOSED,
    SESSION_NOTIFY, SESSION_RESTORED, SYNC, TOAST_EVENT, TOOL_BODY, VERSION, VIEWS,
};
use makima_protocol::mode::ModeList;
use makima_protocol::plan::PlanEditParams;
use makima_protocol::reference::{EXPANSION_REFUSED_CODE, ExpandParams, Expansion, ReferenceList};
use makima_protocol::rpc::{Notification, RpcError};
use makima_protocol::session::SessionNotify;
use makima_protocol::splash::SplashShow;
use makima_protocol::status::{BarClick, ToastEventParams};
use makima_protocol::subscribe::SessionParams;
use makima_protocol::tool::{ToolBodyParams, ToolClick};
use makima_protocol::ui::PickerEventParams;
use makima_protocol::window::Size;
use serde_json::Value;

use super::call::{BodySink, HostRequest, RestoreBatch, ToolClickRequest};
use super::convert::{
    click_targets, wire_appearance, wire_click, wire_clock_format, wire_label, wire_notice,
};
use super::host::OpenSaves;
use super::patience::{PATIENCE, Unanswered, wait};
use super::session::{Following, SessionClient, Subscribing};
use super::session_call::SessionCall;
use super::splash::{SplashCall, SplashFeed};
use super::views::{FrontendSession, encode_views};
#[cfg(debug_assertions)]
use crate::EventHandle;
use crate::published::Published;
#[cfg(debug_assertions)]
use crate::session_host::SessionHost;
#[cfg(debug_assertions)]
use crate::test_support::EventHandleTestExt;
#[cfg(debug_assertions)]
use crate::tool_calls::SessionSource;
use crate::tool_calls::ToolBodyRequest;
use crate::{
    CompletionCtx, HostNotice, ItemSpec, MessageLabel, MessageLabelContext, PickerEvent, ToastEvent,
};

static NEXT_SUBSCRIPTION: AtomicU64 = AtomicU64::new(1);
static NEXT_SPLASH: AtomicU64 = AtomicU64::new(1);

/// The frontend's end of a plugin host. Calls return at once, and
/// one that answers a value waits for [`PATIENCE`] at most.
#[derive(Clone)]
pub struct LuaPort {
    route: Arc<dyn Route>,
    pub(super) open_saves: OpenSaves,
    /// The live host, for fixtures that stand in for it.
    #[cfg(debug_assertions)]
    shared: EventHandle,
    /// Where fixtures put the sessions they made themselves.
    #[cfg(debug_assertions)]
    sessions: SessionHost,
}

/// The way to the host. Tests have one without a worker, see [`direct`].
trait Route: Send + Sync {
    /// False when nobody is left to take {message}.
    fn send(&self, message: PortMessage) -> bool;
    fn is_closed(&self) -> bool;
    fn modes(&self) -> Arc<ModeList>;
    fn follow(&self, session_id: String) -> BoxFuture<'_, Result<Following, String>>;
    fn show_splash(&self, show: SplashShow) -> Option<SplashFeed>;

    /// How long a caller waits, which draws.
    fn patience(&self) -> Duration {
        PATIENCE
    }
}

struct WireRoute {
    queue: Arc<CallQueue>,
    /// What the worker sent.
    modes: Arc<Published<ModeList>>,
}

impl Route for WireRoute {
    fn send(&self, message: PortMessage) -> bool {
        self.queue.send(message)
    }

    fn is_closed(&self) -> bool {
        self.queue.is_closed()
    }

    fn modes(&self) -> Arc<ModeList> {
        self.modes.load_full()
    }

    fn follow(&self, session_id: String) -> BoxFuture<'_, Result<Following, String>> {
        let subscription = NEXT_SUBSCRIPTION.fetch_add(1, Ordering::Relaxed);
        let queue = Arc::clone(&self.queue);
        let following = SessionClient::over_wire(queue, session_id, subscription);
        Box::pin(ready(Ok(following)))
    }

    fn show_splash(&self, show: SplashShow) -> Option<SplashFeed> {
        SplashFeed::over_wire(&self.queue, show)
    }
}

/// The one sender of a client's calls. The client takes it out when it ends,
/// so no call can be left behind in a queue nobody reads.
pub(super) struct CallQueue(Mutex<Option<flume::Sender<PortMessage>>>);

impl CallQueue {
    pub(super) fn send(&self, message: PortMessage) -> bool {
        self.0
            .lock_unpoisoned()
            .as_ref()
            .is_some_and(|client| client.send(message).is_ok())
    }

    fn is_closed(&self) -> bool {
        self.0.lock_unpoisoned().is_none()
    }

    fn close(&self) {
        self.0.lock_unpoisoned().take();
    }
}

/// The client's end of a [`CallQueue`]. Dropping it fails every call still
/// queued and every later one.
pub(super) struct CallInbox {
    queue: Arc<CallQueue>,
    messages: flume::Receiver<PortMessage>,
}

impl CallInbox {
    pub(super) fn new() -> Self {
        let (client, messages) = flume::unbounded();
        Self {
            queue: Arc::new(CallQueue(Mutex::new(Some(client)))),
            messages,
        }
    }

    pub(super) fn port(&self, modes: Arc<Published<ModeList>>) -> LuaPort {
        LuaPort {
            route: Arc::new(WireRoute {
                queue: Arc::clone(&self.queue),
                modes,
            }),
            open_saves: OpenSaves::default(),
            #[cfg(debug_assertions)]
            shared: EventHandle::disconnected_for_test(),
            #[cfg(debug_assertions)]
            sessions: SessionHost::default(),
        }
    }

    /// The next call, or `None` once the queue is closed and empty.
    pub(super) async fn next(&self) -> Option<PortMessage> {
        self.messages.recv_async().await.ok()
    }

    /// Refuses further calls and hands out those already made.
    pub(super) fn close(&self) -> impl Iterator<Item = PortMessage> {
        self.queue.close();
        self.messages.try_iter()
    }
}

impl Drop for CallInbox {
    fn drop(&mut self) {
        self.queue.close();
    }
}

pub(super) enum PortMessage {
    Tell(Notification),
    Click {
        click: ToolClick,
        sink: BodySink,
    },
    Request(HostRequest),
    Splash(SplashCall),
    Subscribe(Box<Subscribing>),
    Session {
        session_id: String,
        subscription: u64,
        call: SessionCall,
    },
    /// A line of the client of a session, for the connection with this number.
    Write {
        session_id: String,
        subscription: u64,
        link: u64,
        line: String,
    },
    /// An encoded response.
    Respond(String),
    Unsubscribe {
        session_id: String,
        subscription: u64,
    },
}

impl LuaPort {
    /// The same port for a fixture that stands in for the live host.
    #[cfg(debug_assertions)]
    pub fn knowing(self, shared: EventHandle, sessions: SessionHost) -> Self {
        Self {
            shared,
            sessions,
            ..self
        }
    }

    #[cfg(debug_assertions)]
    pub fn sessions_for_test(&self) -> &SessionHost {
        &self.sessions
    }

    /// The live host, for fixtures that stand in for it.
    #[cfg(debug_assertions)]
    pub fn host_for_test(&self) -> &EventHandle {
        &self.shared
    }

    fn tell<M: Method>(&self, params: &M::Params) -> bool {
        match Notification::new(M::NAME, params) {
            Ok(told) => self.route.send(PortMessage::Tell(told)),
            Err(error) => {
                tracing::error!(%error, method = M::NAME, "a call did not encode");
                false
            }
        }
    }

    /// Dropping {answer} unused is how the request fails.
    pub(super) fn request<M: RequestMethod>(
        &self,
        params: &M::Params,
        answer: impl FnOnce(Result<M::Result, RpcError>) + Send + 'static,
    ) -> bool {
        match HostRequest::new::<M>(params, answer) {
            Ok(request) => self.route.send(PortMessage::Request(request)),
            Err(error) => {
                tracing::error!(%error, method = M::NAME, "a request did not encode");
                false
            }
        }
    }

    /// What {read} makes of the answer. `None` without a host, and the receiver
    /// closes when there is no answer.
    pub(super) fn ask<M: RequestMethod, T: Send + 'static>(
        &self,
        params: &M::Params,
        read: impl FnOnce(M::Result) -> T + Send + 'static,
    ) -> Option<flume::Receiver<T>> {
        let (reply, answer) = flume::bounded(1);
        self.request::<M>(params, move |result| match result {
            Ok(result) => {
                let _ = reply.send(read(result));
            }
            Err(error) => tracing::debug!(%error, "the host did not answer"),
        })
        .then_some(answer)
    }

    pub fn modes(&self) -> Arc<ModeList> {
        self.route.modes()
    }

    pub fn has_native_tool(&self, name: &str) -> bool {
        self.modes().tools.iter().any(|tool| tool == name)
    }

    /// Lets the agents of a session that this client shows by now run.
    pub fn activate_session(&self, session_id: String) {
        self.tell::<SESSION_ACTIVATE>(&SessionParams { session_id });
    }

    /// Passes on what a plugin of another worker reports to a session here.
    pub fn notify_session(&self, notify: SessionNotify) {
        self.tell::<SESSION_NOTIFY>(&notify);
    }

    pub fn toggle_mcp(&self, server: String, enabled: bool) {
        self.tell::<MCP_TOGGLE>(&McpToggle { server, enabled });
    }

    /// Looks for the models of every provider again, those of {session_id}'s
    /// first.
    pub fn refresh_models(&self, session_id: String) {
        self.tell::<MODELS_REFRESH>(&SessionParams { session_id });
    }

    pub(super) fn cancel_walk(&self, walk: u64) {
        self.tell::<FILES_CANCEL>(&FilesCancel { walk });
    }

    pub fn is_disconnected(&self) -> bool {
        self.route.is_closed()
    }

    /// See [`EventHandle::notify`].
    pub fn notify(&self, session_id: String, notice: HostNotice) {
        self.tell::<NOTIFY>(&wire_notice(session_id, notice));
    }

    /// See [`EventHandle::session_closed`].
    pub fn session_closed(&self, session_id: String, agents: Vec<AgentId>) {
        self.tell::<SESSION_CLOSED>(&SessionClosed { session_id, agents });
    }

    /// See [`EventHandle::chat_closed`].
    pub fn chat_closed(&self, agent: AgentId) {
        self.tell::<CHAT_CLOSED>(&ChatClosed { agent });
    }

    pub fn fire_autocmd(&self, event: &str, data: Value) {
        self.tell::<AUTOCMD>(&Autocmd {
            event: event.to_owned(),
            data,
        });
    }

    pub fn set_version(&self, current: &str, latest: Option<&str>) {
        self.tell::<VERSION>(&VersionInfo {
            current: current.to_owned(),
            latest: latest.map(str::to_owned),
        });
    }

    pub fn set_clock_format(&self, format: ClockFormat) {
        let format = wire_clock_format(format);
        self.tell::<CLOCK_FORMAT>(&ClockFormatParams { format });
    }

    /// See [`EventHandle::picker_event`].
    pub fn picker_event(&self, id: u64, event: PickerEvent) {
        self.tell::<PICKER_EVENT>(&PickerEventParams {
            picker: id,
            event: event.into(),
        });
    }

    /// Runs keymap callback {id} for the chat that was focused when the key
    /// was pressed.
    pub fn run_keybind_callback(&self, id: u64, target: Option<KeymapTarget>) -> bool {
        self.tell::<KEYMAP_PRESS>(&KeymapPress { id, target })
    }

    /// Runs the `on_click` of the bar item with {handle}, on its span named
    /// {span} when the click hit one.
    pub fn click_region(&self, handle: u32, span: Option<String>) {
        self.tell::<BAR_CLICK>(&BarClick { handle, span });
    }

    /// Reports that toast {id} was dismissed or that its timer ran out.
    pub fn toast_event(&self, id: u32, event: ToastEvent) {
        self.tell::<TOAST_EVENT>(&ToastEventParams {
            id,
            event: event.into(),
        });
    }

    /// Replaces the views plugins read, {sessions} in tab order. The host
    /// fires the change event of each view that differs from the last one.
    pub fn publish_views(&self, sessions: Vec<FrontendSession>) {
        self.tell::<VIEWS>(&encode_views(sessions));
    }

    /// Answers once the host has every call made so far, or closes when it is
    /// gone.
    pub fn sync(&self) -> Option<flume::Receiver<()>> {
        self.ask::<SYNC, _>(&(), |()| ())
    }

    /// `@`-completion candidates from every registered source; empty when no
    /// host is connected.
    pub fn collect_completion_items(
        &self,
        ctx: &CompletionCtx,
    ) -> Result<Vec<ItemSpec>, Unanswered<Vec<ItemSpec>>> {
        let answer = self.ask_completion_items(ctx);
        self.wait_or(answer, Vec::new())
    }

    /// As [`Self::collect_completion_items`], for whoever looks for the answer later.
    pub fn ask_completion_items(
        &self,
        ctx: &CompletionCtx,
    ) -> Option<flume::Receiver<Vec<ItemSpec>>> {
        let items = |list: ReferenceList| list.items.into_iter().map(Into::into).collect();
        self.ask::<REFERENCES_LIST, _>(&ctx.clone().into(), items)
    }

    /// What {answer} brings, or {nothing} if none comes.
    pub(super) fn wait_or<T: Clone + Send + 'static>(
        &self,
        answer: Option<flume::Receiver<T>>,
        nothing: T,
    ) -> Result<T, Unanswered<T>> {
        match answer {
            Some(answer) => {
                let gone = move || Ok(nothing.clone());
                wait(answer, self.route.patience(), Ok, gone)
            }
            None => Ok(nothing),
        }
    }

    /// Rewrites a finished prompt by its registered `@prefix:value`
    /// expanders. Without a host the text passes through unchanged, so plain
    /// prompts still submit.
    pub fn expand_references(&self, text: &str) -> Result<String, Unanswered<String>> {
        let text = text.to_owned();
        let (reply, answer) = flume::bounded(1);
        let params = ExpandParams { text: text.clone() };
        let taken = self.request::<REFERENCES_EXPAND>(&params, move |expanded| {
            let _ = match expanded {
                Ok(Expansion { text }) => reply.send(Ok(text)),
                Err(error) if error.code == EXPANSION_REFUSED_CODE => {
                    reply.send(Err(error.message))
                }
                Err(_) => return,
            };
        });
        if !taken {
            return Ok(text);
        }
        wait(
            answer,
            self.route.patience(),
            |expanded| expanded,
            move || Ok(text.clone()),
        )
    }

    /// Asks {label}'s policy for the label of {ctx} without waiting: the
    /// caller polls the receiver, which closes if the host goes away. `None`
    /// in it keeps the default label.
    pub fn request_message_label(
        &self,
        label: MessageLabel,
        ctx: MessageLabelContext,
    ) -> Option<flume::Receiver<Option<String>>> {
        self.ask::<MESSAGE_LABEL, _>(&wire_label(label, ctx), |result| result.label)
    }

    /// Asks for the body of a finished tool call, which {sink} takes. {batch}
    /// hears when the request is over, with or without a body.
    pub fn request_tool_body(
        &self,
        request: ToolBodyRequest,
        sink: BodySink,
        batch: Option<Arc<RestoreBatch>>,
    ) {
        let ToolBodyRequest {
            id,
            agent,
            clicks,
            theme,
            header_only,
        } = request;
        let params = ToolBodyParams {
            id: id.clone(),
            agent,
            clicks: click_targets(clicks),
            header_only,
        };
        self.request::<TOOL_BODY>(&params, move |body| {
            match body {
                Ok(body) => sink.take(&id, theme, body.into()),
                Err(error) => tracing::debug!(%error, id, "no body for a tool call"),
            }
            drop(batch);
        });
    }

    /// Clicks a tool call. When its own buffer cannot show what the click
    /// did, {sink} takes a fresh body.
    pub fn click_tool(&self, click: ToolClickRequest, sink: BodySink) {
        let click = wire_click(click);
        self.route.send(PortMessage::Click { click, sink });
    }

    /// How the frontend draws tools: the theme it has installed for this
    /// process, and {output_lines}.
    pub fn set_appearance(&self, output_lines: ToolOutputLines) {
        match wire_appearance(&makima_highlight::current_theme(), output_lines) {
            Ok(appearance) => {
                self.tell::<APPEARANCE>(&appearance);
            }
            Err(error) => tracing::warn!(%error, "the appearance does not encode"),
        }
    }

    /// In columns and rows, before plugins are to use it and on every change.
    pub fn set_screen(&self, (width, height): (u16, u16)) {
        self.tell::<SCREEN>(&Size { width, height });
    }

    /// Makes the worker know a session that a fixture made, after every call
    /// made so far.
    #[cfg(debug_assertions)]
    pub fn serve_for_test(&self, session_id: String, source: SessionSource) {
        let settle = || self.sync().map(|done| done.recv());
        settle();
        self.sessions.serve(session_id, source);
        settle();
    }

    #[cfg(debug_assertions)]
    pub async fn open_for_test(
        &self,
        session_id: String,
        source: SessionSource,
    ) -> Result<SessionClient, String> {
        self.serve_for_test(session_id.clone(), source);
        self.subscribe(session_id).await
    }

    /// Follows a session that the worker has open. Resolves once the client
    /// has all of its journal.
    pub async fn subscribe(&self, session_id: String) -> Result<SessionClient, String> {
        let Following { client, replayed } = self.follow(session_id).await?;
        replayed.wait().await?;
        Ok(client)
    }

    /// Follows a session that the worker has open, and has its journal come to
    /// the client while the worker reads it out.
    pub async fn follow(&self, session_id: String) -> Result<Following, String> {
        self.route.follow(session_id).await
    }

    /// Lets plugins resume what an opened session had saved.
    pub fn session_restored(&self, session_id: String) {
        self.tell::<SESSION_RESTORED>(&SessionRestored { session_id });
    }

    /// Has the user edit {agent}'s plan. The editor opens through the
    /// frontend's actions, and errors go out as notices. The receiver closes
    /// once the plan is saved or left as it was. `None` without a host.
    pub fn edit_plan(
        &self,
        session_id: String,
        agent: AgentId,
    ) -> Option<flume::Receiver<Infallible>> {
        let (ending, ended) = flume::bounded::<Infallible>(1);
        let params = PlanEditParams { session_id, agent };
        self.request::<PLAN_EDIT>(&params, move |_| drop(ending))
            .then_some(ended)
    }

    /// Shows the splash at this size for as long as the feed lives, in place
    /// of the one before. It counts on from {elapsed_secs} and stops once it
    /// has faded in, unless it is to {animate}. `None` when no host is left.
    pub fn show_splash(
        &self,
        width: u16,
        height: u16,
        elapsed_secs: f32,
        animate: bool,
    ) -> Option<SplashFeed> {
        let show = SplashShow {
            show: NEXT_SPLASH.fetch_add(1, Ordering::Relaxed),
            width,
            height,
            elapsed_secs,
            animate,
        };
        self.route.show_splash(show)
    }
}
