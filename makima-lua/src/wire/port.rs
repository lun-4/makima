//! What a frontend calls on its plugin host. Every call crosses the worker
//! protocol in the order it was made.

use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(debug_assertions)]
use makima_agent::AgentEvent;
use makima_agent::AgentId;
#[cfg(debug_assertions)]
use makima_agent::journal::SessionJournal;
use makima_config::{ClockFormat, ToolOutputLines};
use makima_domain::LockExt;
use makima_protocol::ask::AnswerKey;
use makima_protocol::files::FilesCancel;
use makima_protocol::key::KeymapTarget;
use makima_protocol::mcp::McpToggle;
#[cfg(debug_assertions)]
use makima_protocol::method::FILES_LIST;
use makima_protocol::mode::ModeList;
use makima_protocol::plan::PlanEditParams;
use makima_protocol::session::SessionNotify;
use makima_protocol::splash::SplashShow;
use serde_json::Value;

#[cfg(debug_assertions)]
use super::UNKNOWN_SESSION;
use super::asks::AskAnswer;
use super::call::{BodyReceiver, BodySink, HostCall, HostRequest, RestoreBatch, ToolClickRequest};
#[cfg(debug_assertions)]
use super::call::{ClickedChats, HostBridge};
use super::convert::wire_appearance;
#[cfg(debug_assertions)]
use super::files::FileWalks;
use super::host::OpenSaves;
use super::patience::{PATIENCE, Unanswered, wait};
use super::session::{SessionClient, Subscribing};
use super::session_call::SessionCall;
use super::splash::{SplashCall, SplashFeed};
#[cfg(debug_assertions)]
use super::surface::mode_list;
use super::views::FrontendSession;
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
#[cfg(debug_assertions)]
const DIRECT_PATIENCE: Duration = Duration::from_secs(60);

/// The frontend's end of a plugin host. Calls return at once, and
/// one that answers a value waits for [`PATIENCE`] at most.
#[derive(Clone)]
pub struct LuaPort {
    route: Route,
    /// The live host, for fixtures that stand in for it.
    #[cfg(debug_assertions)]
    shared: EventHandle,
    /// What the worker sent.
    modes: Arc<Published<ModeList>>,
    pub(super) open_saves: OpenSaves,
    /// Where fixtures put the sessions they made themselves.
    #[cfg(debug_assertions)]
    sessions: SessionHost,
}

#[derive(Clone)]
enum Route {
    Wire(Arc<CallQueue>),
    /// Performs each call on the calling thread, for tests that look at the
    /// host right after it. Calls still pass the codec.
    #[cfg(debug_assertions)]
    Direct {
        bridge: Arc<Mutex<HostBridge>>,
        clicked: ClickedChats,
        walks: Arc<Mutex<FileWalks>>,
    },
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
            route: Route::Wire(Arc::clone(&self.queue)),
            modes,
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
    Call(HostCall),
    Click {
        click: ToolClickRequest,
        sink: BodySink,
    },
    Request(HostRequest),
    Splash(SplashCall),
    Subscribe(Box<Subscribing>),
    SyncSession {
        session_id: String,
        reply: flume::Sender<()>,
    },
    Session {
        session_id: String,
        subscription: u64,
        call: SessionCall,
    },
    Answer {
        session_id: String,
        subscription: u64,
        ask: AnswerKey,
        answer: AskAnswer,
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
    pub(crate) fn direct(host: EventHandle) -> Self {
        Self::direct_on(host, SessionHost::default())
    }

    #[cfg(debug_assertions)]
    pub fn direct_on(host: EventHandle, sessions: SessionHost) -> Self {
        let clicked = ClickedChats::default();
        let chats = clicked.clone();
        let mut bridge = HostBridge::new(host.clone(), sessions.clone(), false);
        bridge.redraw_for(move |redrawn| chats.redrawn(redrawn));
        Self {
            shared: host,
            sessions,
            modes: Arc::default(),
            open_saves: OpenSaves::default(),
            route: Route::Direct {
                bridge: Arc::new(Mutex::new(bridge)),
                clicked,
                walks: Arc::default(),
            },
        }
    }

    /// Makes the host know a tool call that no session of it made.
    #[cfg(debug_assertions)]
    pub fn log_tool_event_for_test(&self, event: &AgentEvent) {
        if let Route::Direct { bridge, .. } = &self.route {
            let bridge = bridge.lock_unpoisoned();
            let journal = SessionJournal::default().projection();
            bridge.calls.loose.record(event, &journal);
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

    fn send(&self, message: PortMessage) -> bool {
        match &self.route {
            Route::Wire(queue) => queue.send(message),
            #[cfg(debug_assertions)]
            Route::Direct {
                bridge,
                clicked,
                walks,
            } => {
                let mut bridge = bridge.lock_unpoisoned();
                bridge.meet_sessions();
                match message {
                    PortMessage::Click { click, sink } => {
                        clicked.clicked(click.body.agent, sink);
                        bridge.perform(None, HostCall::ToolClick(click))
                    }
                    PortMessage::Call(HostCall::CancelWalk(FilesCancel { walk })) => {
                        walks.lock_unpoisoned().cancel(walk);
                        true
                    }
                    PortMessage::Request(HostRequest::Host {
                        method: FILES_LIST,
                        params,
                        reply,
                    }) => {
                        walks.lock_unpoisoned().answer(params, reply);
                        true
                    }
                    PortMessage::Call(call) => {
                        let performed = bridge.perform(
                            None,
                            call.encode()
                                .and_then(|line| HostCall::from_line(&line))
                                .expect("a call survives the codec"),
                        );
                        bridge.settle_branches();
                        performed
                    }
                    PortMessage::Request(request) => request.ask(&bridge),
                    PortMessage::Splash(_)
                    | PortMessage::Subscribe(_)
                    | PortMessage::SyncSession { .. }
                    | PortMessage::Session { .. }
                    | PortMessage::Answer { .. }
                    | PortMessage::Respond(_)
                    | PortMessage::Unsubscribe { .. } => {
                        unreachable!("a direct session or splash has no port messages")
                    }
                }
            }
        }
    }

    fn call(&self, call: HostCall) -> bool {
        self.send(PortMessage::Call(call))
    }

    fn request<T>(
        &self,
        request: impl FnOnce(flume::Sender<T>) -> HostRequest,
    ) -> Option<flume::Receiver<T>> {
        let (reply, answer) = flume::bounded(1);
        self.send(PortMessage::Request(request(reply)))
            .then_some(answer)
    }

    /// The modes the user can choose from.
    pub fn modes(&self) -> Arc<ModeList> {
        match &self.route {
            Route::Wire(_) => self.modes.load_full(),
            #[cfg(debug_assertions)]
            Route::Direct { .. } => Arc::new(mode_list(&self.shared)),
        }
    }

    /// Whether a plugin registered tool {name}.
    pub fn has_native_tool(&self, name: &str) -> bool {
        self.modes().tools.iter().any(|tool| tool == name)
    }

    /// Lets the agents of a session that this client shows by now run.
    pub fn activate_session(&self, session_id: String) {
        self.call(HostCall::Activate { session_id });
    }

    /// Passes on what a plugin of another worker reports to a session here.
    pub fn notify_session(&self, notify: SessionNotify) {
        self.call(HostCall::SessionNotify(notify));
    }

    pub fn toggle_mcp(&self, server: String, enabled: bool) {
        self.call(HostCall::McpToggle(McpToggle { server, enabled }));
    }

    /// Looks for the models of every provider again, those of {session_id}'s
    /// first.
    pub fn refresh_models(&self, session_id: String) {
        self.call(HostCall::RefreshModels { session_id });
    }

    pub(super) fn cancel_walk(&self, walk: u64) {
        self.call(HostCall::CancelWalk(FilesCancel { walk }));
    }

    pub(super) fn request_host(&self, request: HostRequest) {
        self.send(PortMessage::Request(request));
    }

    /// True when nobody is left to take a call.
    pub fn is_disconnected(&self) -> bool {
        match &self.route {
            Route::Wire(queue) => queue.is_closed(),
            #[cfg(debug_assertions)]
            Route::Direct { bridge, .. } => bridge.lock_unpoisoned().host.is_disconnected(),
        }
    }

    /// Hands a host {notice} about session {session_id} to `makima.notify`.
    pub fn notify(&self, session_id: String, notice: HostNotice) {
        self.call(HostCall::Notify { session_id, notice });
    }

    /// See [`EventHandle::session_closed`].
    pub fn session_closed(&self, session_id: String, agents: Vec<AgentId>) {
        self.call(HostCall::SessionClosed { session_id, agents });
    }

    /// See [`EventHandle::chat_closed`].
    pub fn chat_closed(&self, agent: AgentId) {
        self.call(HostCall::ChatClosed { agent });
    }

    pub fn fire_autocmd(&self, event: &str, data: Value) {
        self.call(HostCall::Autocmd {
            event: event.to_owned(),
            data,
        });
    }

    pub fn set_version(&self, current: &str, latest: Option<&str>) {
        self.call(HostCall::Version {
            current: current.to_owned(),
            latest: latest.map(str::to_owned),
        });
    }

    pub fn set_clock_format(&self, format: ClockFormat) {
        self.call(HostCall::ClockFormat(format));
    }

    /// See [`EventHandle::picker_event`].
    pub fn picker_event(&self, id: u64, event: PickerEvent) {
        self.call(HostCall::Picker { id, event });
    }

    /// Runs keymap callback {id} for the chat that was focused when the key
    /// was pressed.
    pub fn run_keybind_callback(&self, id: u64, target: Option<KeymapTarget>) -> bool {
        self.call(HostCall::Keymap { id, target })
    }

    /// Runs the `on_click` of the bar item with {handle}.
    pub fn click_region(&self, handle: u32) {
        self.call(HostCall::BarClick { handle });
    }

    /// Reports that toast {id} was dismissed or that its timer ran out.
    pub fn toast_event(&self, id: u32, event: ToastEvent) {
        self.call(HostCall::Toast { id, event });
    }

    /// Replaces the views plugins read, {sessions} in tab order. The host
    /// fires the change event of each view that differs from the last one.
    pub fn publish_views(&self, sessions: Vec<FrontendSession>) {
        self.call(HostCall::Views(sessions));
    }

    /// Answers once the host has every call made so far, or closes when it is
    /// gone.
    pub fn sync(&self) -> Option<flume::Receiver<()>> {
        self.request(|reply| HostRequest::Sync { reply })
    }

    /// `@`-completion candidates from every registered source; empty when no
    /// host is connected.
    pub fn collect_completion_items(
        &self,
        ctx: &CompletionCtx,
    ) -> Result<Vec<ItemSpec>, Unanswered<Vec<ItemSpec>>> {
        let ctx = ctx.clone();
        match self.request(|reply| HostRequest::Completions { ctx, reply }) {
            Some(answer) => wait(answer, self.patience(), Ok, || Ok(Vec::new())),
            None => Ok(Vec::new()),
        }
    }

    /// Rewrites a finished prompt by its registered `@prefix:value`
    /// expanders. Without a host the text passes through unchanged, so plain
    /// prompts still submit.
    pub fn expand_references(&self, text: &str) -> Result<String, Unanswered<String>> {
        let text = text.to_owned();
        let answer = self.request(|reply| HostRequest::Expand {
            text: text.clone(),
            reply,
        });
        match answer {
            Some(answer) => wait(
                answer,
                self.patience(),
                |expanded| expanded,
                move || Ok(text.clone()),
            ),
            None => Ok(text),
        }
    }

    /// How long the caller waits, which draws. Only a test's host is
    /// on another thread of this process.
    fn patience(&self) -> Duration {
        match &self.route {
            Route::Wire(_) => PATIENCE,
            #[cfg(debug_assertions)]
            Route::Direct { .. } => DIRECT_PATIENCE,
        }
    }

    /// Asks {label}'s policy for the label of {ctx} without waiting: the
    /// caller polls the receiver, which closes if the host goes away. `None`
    /// in it keeps the default label.
    pub fn request_message_label(
        &self,
        label: MessageLabel,
        ctx: MessageLabelContext,
    ) -> Option<flume::Receiver<Option<String>>> {
        self.request(|reply| HostRequest::Label {
            label,
            ctx: Box::new(ctx),
            reply,
        })
    }

    /// Asks for the body of a finished tool call, which {sink} takes. {batch} hears when the request is over, with or
    /// without a body.
    pub fn request_tool_body(
        &self,
        request: ToolBodyRequest,
        sink: BodySink,
        batch: Option<Arc<RestoreBatch>>,
    ) {
        let receiver = BodyReceiver {
            id: request.id.clone(),
            theme: request.theme,
            sink,
            batch,
        };
        self.send(PortMessage::Request(HostRequest::Body {
            request,
            receiver,
        }));
    }

    /// Clicks a tool call. When its own buffer cannot show what the click
    /// did, {sink} takes a fresh body.
    pub fn click_tool(&self, click: ToolClickRequest, sink: BodySink) {
        self.send(PortMessage::Click { click, sink });
    }

    /// How the frontend draws tools: the theme it has installed for this
    /// process, and {output_lines}.
    pub fn set_appearance(&self, output_lines: ToolOutputLines) {
        match wire_appearance(&makima_highlight::current_theme(), output_lines) {
            Ok(appearance) => {
                self.call(HostCall::Appearance(Box::new(appearance)));
            }
            Err(error) => tracing::warn!(%error, "the appearance does not encode"),
        }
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
        match &self.route {
            Route::Wire(queue) => {
                let subscription = NEXT_SUBSCRIPTION.fetch_add(1, Ordering::Relaxed);
                SessionClient::over_wire(Arc::clone(queue), session_id, subscription).await
            }
            #[cfg(debug_assertions)]
            Route::Direct { bridge, .. } => {
                bridge.lock_unpoisoned().meet_sessions();
                let source = self.sessions.source(&session_id).ok_or(UNKNOWN_SESSION)?;
                SessionClient::direct(session_id, source).await
            }
        }
    }

    /// Lets plugins resume what an opened session had saved.
    pub fn session_restored(&self, session_id: String) {
        self.call(HostCall::SessionRestored { session_id });
    }

    /// Has the user edit {agent}'s plan. The editor opens through the
    /// frontend's actions, and errors go out as notices. The receiver closes
    /// once the plan is saved or left as it was. `None` without a host.
    pub fn edit_plan(
        &self,
        session_id: String,
        agent: AgentId,
    ) -> Option<flume::Receiver<Infallible>> {
        self.request(|ended| HostRequest::EditPlan {
            params: PlanEditParams { session_id, agent },
            ended,
        })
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
        match &self.route {
            Route::Wire(queue) => SplashFeed::over_wire(queue, show),
            #[cfg(debug_assertions)]
            Route::Direct { .. } => SplashFeed::direct(self.shared.clone(), show),
        }
    }
}
