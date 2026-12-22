//! What a frontend calls on its plugin host. Every call crosses the worker
//! protocol in the order it was made, except for what [`InProcessCall`]
//! names, which keeps its place among the others.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use makima_agent::agent::PromptSlotSource;
use makima_agent::session::coordinator::SessionOptionCatalog;
use makima_agent::tools::ToolRegistry;
use makima_agent::{AgentId, AgentManagerHandle, AgentRef, Envelope, EventSender, ModeRegistry};
use makima_config::ClockFormat;
use makima_domain::LockExt;
use serde_json::Value;

use super::call::{HostBridge, HostCall, HostRequest, InProcessCall};
use super::views::FrontendSession;
use crate::agent_autocmd::agent_event;
use crate::orchestration::{OrchestrationServices, TrustedTarget};
use crate::runtime::SplashFrameRequest;
use crate::{
    CompletionCtx, EventHandle, HostNotice, ItemSpec, MessageLabel, MessageLabelContext,
    PickerEvent, ProviderUsageInvalidation, ProviderUsageSnapshot, RestoreItem, SplashFrame,
    ToastEvent,
};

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
    Direct(Arc<Mutex<HostBridge>>),
}

/// The one sender of a client's calls. The client takes it out when it ends,
/// so no call can be left behind in a queue nobody reads.
struct CallQueue(Mutex<Option<flume::Sender<PortMessage>>>);

impl CallQueue {
    fn send(&self, message: PortMessage) -> bool {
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
    Request(HostRequest),
}

impl LuaPort {
    #[cfg(debug_assertions)]
    pub(crate) fn direct(host: EventHandle) -> Self {
        Self {
            shared: host.clone(),
            route: Route::Direct(Arc::new(Mutex::new(HostBridge::new(host)))),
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
            Route::Direct(bridge) => {
                let mut bridge = bridge.lock_unpoisoned();
                match message {
                    PortMessage::Call(call) => bridge.perform(
                        call.into_packet()
                            .and_then(HostCall::from_packet)
                            .expect("a call survives the codec"),
                    ),
                    PortMessage::Request(request) => request.ask(&bridge.host),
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
            Route::Direct(bridge) => bridge.lock_unpoisoned().host.is_disconnected(),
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

    /// `row` is the 1-based line in the tool's live buffer, 0 for clicks
    /// outside it (header line etc.).
    pub fn request_click(&self, tool_use_id: String, row: usize) {
        self.call(HostCall::ToolClick { tool_use_id, row });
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

    pub fn request_restore(&self, item: RestoreItem, event_tx: EventSender) {
        self.call_in_process(InProcessCall::Restore { item, event_tx });
    }

    /// See [`EventHandle::request_click_with_fallback`].
    pub fn request_click_with_fallback(
        &self,
        tool_use_id: String,
        row: usize,
        item: RestoreItem,
        event_tx: EventSender,
    ) {
        self.call_in_process(InProcessCall::ClickOrRestore {
            tool_use_id,
            row,
            item,
            event_tx,
        });
    }

    /// Clears {flag} once every restore item queued so far has finished.
    pub fn send_restore_complete(&self, flag: Arc<AtomicBool>) {
        self.call_in_process(InProcessCall::RestoreComplete(flag));
    }

    pub fn notify_state_restored(&self, target: AgentRef) {
        self.call_in_process(InProcessCall::StateRestored(target));
    }

    /// Fires the autocmd for one envelope the frontend read from {root}'s
    /// graph.
    pub fn dispatch_envelope(&self, root: &AgentRef, envelope: &Envelope) {
        if let Some((event, agent, data)) = agent_event(root, envelope) {
            self.call_in_process(InProcessCall::AgentAutocmd { event, agent, data });
        }
    }

    /// Fires the lifecycle autocmds of every agent in {manager}'s graph.
    pub fn observe_agents(&self, manager: &AgentManagerHandle) {
        self.call_in_process(InProcessCall::ObserveAgents(manager.clone()));
    }

    pub fn install_orchestration_services(&self, services: Arc<dyn OrchestrationServices>) {
        self.call_in_process(InProcessCall::InstallOrchestration(services));
    }

    pub fn provider_usage_changed(
        &self,
        snapshot: ProviderUsageSnapshot,
        invalidation: Option<ProviderUsageInvalidation>,
    ) -> bool {
        self.call_in_process(InProcessCall::ProviderUsage {
            snapshot,
            invalidation,
        })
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
