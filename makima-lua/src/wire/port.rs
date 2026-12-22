//! What a frontend calls on its plugin host. Every call crosses the worker
//! protocol in the order it was made, except for what [`InProcessCall`]
//! names, which keeps its place among the others.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[cfg(debug_assertions)]
use makima_agent::AgentEvent;
use makima_agent::agent::PromptSlotSource;
#[cfg(debug_assertions)]
use makima_agent::journal::SessionJournal;
use makima_agent::session::coordinator::SessionOptionCatalog;
use makima_agent::tools::ToolRegistry;
use makima_agent::{AgentId, EventSender, ModeRegistry};
use makima_config::{ClockFormat, ToolOutputLines};
use makima_domain::LockExt;
use makima_protocol::ask::AnswerKey;
use serde_json::Value;

use super::asks::AskAnswer;
use super::call::{
    BodyReceiver, HostCall, HostRequest, InProcessCall, RestoreBatch, ToolClickRequest,
};
#[cfg(debug_assertions)]
use super::call::{ClickedChats, HostBridge};
use super::convert::wire_appearance;
use super::session::{SessionClient, Subscribing};
use super::session_call::SessionCall;
use super::views::FrontendSession;
use crate::orchestration::{OrchestrationServices, TrustedTarget};
use crate::runtime::SplashFrameRequest;
use crate::tool_calls::{SessionSource, ToolBodyRequest};
use crate::{
    CompletionCtx, EventHandle, HostNotice, ItemSpec, MessageLabel, MessageLabelContext,
    PickerEvent, SplashFrame, ToastEvent,
};

static NEXT_SUBSCRIPTION: AtomicU64 = AtomicU64::new(1);

/// The frontend's end of a plugin host. Calls return at once; the three that
/// answer a value say how they wait for it.
#[derive(Clone)]
pub struct LuaPort {
    route: Route,
    /// Registries that the agents running in this process share with the
    /// host. They are read in place and never called through.
    shared: EventHandle,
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

    pub(super) fn port(&self, shared: EventHandle) -> LuaPort {
        LuaPort {
            route: Route::Wire(Arc::clone(&self.queue)),
            shared,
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
        event_tx: EventSender,
    },
    Request(HostRequest),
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
    Unsubscribe {
        session_id: String,
        subscription: u64,
    },
}

impl LuaPort {
    #[cfg(debug_assertions)]
    pub(crate) fn direct(host: EventHandle) -> Self {
        let clicked = ClickedChats::default();
        let chats = clicked.clone();
        let bridge = HostBridge::new(host.clone(), false, move |redrawn| chats.redrawn(redrawn));
        Self {
            shared: host,
            route: Route::Direct {
                bridge: Arc::new(Mutex::new(bridge)),
                clicked,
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

    /// The live host, for fixtures that stand in for it.
    #[cfg(debug_assertions)]
    pub fn host_for_test(&self) -> &EventHandle {
        &self.shared
    }

    fn send(&self, message: PortMessage) -> bool {
        match &self.route {
            Route::Wire(queue) => queue.send(message),
            #[cfg(debug_assertions)]
            Route::Direct { bridge, clicked } => {
                let mut bridge = bridge.lock_unpoisoned();
                match message {
                    PortMessage::Click { click, event_tx } => {
                        clicked.clicked(click.body.agent, event_tx);
                        bridge.perform(HostCall::ToolClick(click))
                    }
                    PortMessage::Call(call) => bridge.perform(
                        call.into_packet()
                            .and_then(HostCall::from_packet)
                            .expect("a call survives the codec"),
                    ),
                    PortMessage::Request(request) => request.ask(&bridge),
                    PortMessage::Subscribe(_)
                    | PortMessage::SyncSession { .. }
                    | PortMessage::Session { .. }
                    | PortMessage::Answer { .. }
                    | PortMessage::Unsubscribe { .. } => {
                        unreachable!("a direct session has no port messages")
                    }
                }
            }
        }
    }

    fn call(&self, call: HostCall) -> bool {
        self.send(PortMessage::Call(call))
    }

    fn call_in_process(&self, call: InProcessCall) -> bool {
        self.call(HostCall::InProcess(Box::new(call)))
    }

    fn request<T>(
        &self,
        request: impl FnOnce(flume::Sender<T>) -> HostRequest,
    ) -> Option<flume::Receiver<T>> {
        let (reply, answer) = flume::bounded(1);
        self.send(PortMessage::Request(request(reply)))
            .then_some(answer)
    }

    pub fn mode_registry(&self) -> Arc<ModeRegistry> {
        self.shared.mode_registry()
    }

    pub fn tool_registry(&self) -> &Arc<ToolRegistry> {
        self.shared.tool_registry()
    }

    pub fn has_native_tool(&self, name: &str) -> bool {
        self.shared.has_native_tool(name)
    }

    pub fn session_option_catalog(&self) -> SessionOptionCatalog {
        self.shared.session_option_catalog()
    }

    /// Read by the agents, off the frontend's thread.
    pub fn prompt_slot_source(&self) -> PromptSlotSource {
        self.shared.prompt_slot_source()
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

    /// Runs keymap callback {id} against the target the frontend captured
    /// when the key was pressed. The press crosses with the agent's id; the
    /// target itself travels beside it.
    pub fn run_keybind_callback(&self, id: u64, target: Option<TrustedTarget>) -> bool {
        self.call(HostCall::Keymap {
            id,
            target: target.map(Box::new),
        })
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
    /// host is connected. Blocks until the host answers or is gone.
    pub fn collect_completion_items(&self, ctx: &CompletionCtx) -> Vec<ItemSpec> {
        let ctx = ctx.clone();
        self.request(|reply| HostRequest::Completions { ctx, reply })
            .and_then(|answer| answer.recv().ok())
            .unwrap_or_default()
    }

    /// Rewrites a finished prompt by its registered `@prefix:value`
    /// expanders. Without a host the text passes through unchanged, so plain
    /// prompts still submit. Blocks until the host answers or is gone.
    pub fn expand_references(&self, text: &str) -> Result<String, String> {
        self.request(|reply| HostRequest::Expand {
            text: text.to_owned(),
            reply,
        })
        .and_then(|answer| answer.recv().ok())
        .unwrap_or_else(|| Ok(text.to_owned()))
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

    /// Asks for the body of a finished tool call. It arrives on {event_tx}
    /// as snapshot events. {batch} hears when the request is over, with or
    /// without a body.
    pub fn request_tool_body(
        &self,
        request: ToolBodyRequest,
        event_tx: EventSender,
        batch: Option<Arc<RestoreBatch>>,
    ) {
        let receiver = BodyReceiver {
            id: request.id.clone(),
            theme: request.theme,
            event_tx,
            batch,
        };
        self.send(PortMessage::Request(HostRequest::Body {
            request,
            receiver,
        }));
    }

    /// Clicks a tool call. When its own buffer cannot show what the click
    /// did, a fresh body arrives on {event_tx}.
    pub fn click_tool(&self, click: ToolClickRequest, event_tx: EventSender) {
        self.send(PortMessage::Click { click, event_tx });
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

    /// Tells the host of a session before its first turn runs. The host
    /// fires the autocmds of its agents and finds its tool calls from then on.
    pub fn session_opened(&self, session_id: String, source: SessionSource) {
        self.call(HostCall::SessionOpened {
            session_id,
            source: Some(Box::new(source)),
        });
    }

    /// Tells the host of a session and follows it. Resolves once the client
    /// has all of its journal.
    pub async fn open_session(
        &self,
        session_id: String,
        source: SessionSource,
    ) -> Result<SessionClient, String> {
        let followed = source.again();
        self.session_opened(session_id.clone(), source);
        match &self.route {
            Route::Wire(queue) => {
                let subscription = NEXT_SUBSCRIPTION.fetch_add(1, Ordering::Relaxed);
                SessionClient::over_wire(Arc::clone(queue), session_id, subscription, followed)
                    .await
            }
            #[cfg(debug_assertions)]
            Route::Direct { .. } => SessionClient::direct(session_id, followed).await,
        }
    }

    /// Lets plugins resume what an opened session had saved.
    pub fn session_restored(&self, session_id: String) {
        self.call(HostCall::SessionRestored { session_id });
    }

    pub fn install_orchestration_services(&self, services: Arc<dyn OrchestrationServices>) {
        self.call_in_process(InProcessCall::InstallOrchestration(services));
    }

    /// See [`EventHandle::request_splash_frame`].
    pub fn request_splash_frame(
        &self,
        width: u16,
        height: u16,
        elapsed_secs: f32,
        fade: f32,
    ) -> Option<flume::Receiver<Option<SplashFrame>>> {
        let (reply, frame) = flume::bounded(1);
        self.call_in_process(InProcessCall::SplashFrame(SplashFrameRequest {
            width,
            height,
            elapsed_secs,
            fade,
            reply,
        }))
        .then_some(frame)
    }
}
