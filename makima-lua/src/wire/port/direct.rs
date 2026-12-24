//! A host on the calling thread, for tests that look at it right after a call.
//! Calls still pass the codec, and the worker's own code performs them.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use makima_agent::AgentEvent;
use makima_agent::journal::SessionJournal;
use makima_domain::LockExt;
use makima_protocol::files::FilesCancel;
use makima_protocol::method::{FILES_CANCEL, FILES_LIST, PLAN_EDIT, TOOL_CLICK, read};
use makima_protocol::mode::ModeList;
use makima_protocol::rpc::{CodecError, Notification};
use makima_protocol::splash::SplashShow;

use super::{LuaPort, PortMessage, Route};
use crate::EventHandle;
use crate::session_host::SessionHost;
use crate::wire::UNKNOWN_SESSION;
use crate::wire::call::{ClickedChats, HostBridge, HostRequest, answer_request};
use crate::wire::files::FileWalks;
use crate::wire::host::{OpenSaves, answer_host, value};
use crate::wire::session::SessionClient;
use crate::wire::splash::SplashFeed;
use crate::wire::surface::mode_list;

/// The host is on another thread of this process, and may be slow.
const PATIENCE: Duration = Duration::from_secs(60);

struct DirectRoute {
    bridge: Mutex<HostBridge>,
    clicked: ClickedChats,
    walks: Mutex<FileWalks>,
    host: EventHandle,
    sessions: SessionHost,
}

impl LuaPort {
    pub(crate) fn direct(host: EventHandle) -> Self {
        Self::direct_on(host, SessionHost::default())
    }

    pub fn direct_on(host: EventHandle, sessions: SessionHost) -> Self {
        let clicked = ClickedChats::default();
        let chats = clicked.clone();
        let mut bridge = HostBridge::new(host.clone(), sessions.clone(), false);
        bridge.redraw_for(move |redrawn| chats.redrawn(redrawn));
        Self {
            route: Arc::new(DirectRoute {
                bridge: Mutex::new(bridge),
                clicked,
                walks: Mutex::default(),
                host: host.clone(),
                sessions: sessions.clone(),
            }),
            open_saves: OpenSaves::default(),
            shared: host,
            sessions,
        }
    }
}

impl DirectRoute {
    fn tell(&self, bridge: &mut HostBridge, told: Notification) -> Result<bool, CodecError> {
        if told.method == FILES_CANCEL {
            let FilesCancel { walk } = read::<FILES_CANCEL>(told.params)?;
            self.walks.lock_unpoisoned().cancel(walk);
            return Ok(true);
        }
        let performed = bridge.perform(None, told);
        bridge.settle_branches();
        performed
    }

    fn answer(&self, bridge: &HostBridge, request: HostRequest) -> Result<bool, CodecError> {
        let HostRequest {
            method,
            params,
            answer,
        } = request;
        if method == PLAN_EDIT {
            // Only a worker opens editors.
            return Ok(false);
        }
        if method == FILES_LIST {
            let params = read::<FILES_LIST>(params)?;
            let page = self.walks.lock_unpoisoned().page(params);
            smol::spawn(async move { answer(page.await.and_then(value::<FILES_LIST>)) }).detach();
            return Ok(true);
        }
        if let Some(answered) = answer_host(&self.sessions, method, params.clone(), async {})? {
            smol::spawn(async move { answer(answered.await) }).detach();
            return Ok(true);
        }
        Ok(answer_request(bridge, method, params, answer)? && !self.host.is_disconnected())
    }
}

impl Route for DirectRoute {
    fn send(&self, message: PortMessage) -> bool {
        let mut bridge = self.bridge.lock_unpoisoned();
        bridge.meet_sessions();
        let taken = match message {
            PortMessage::Tell(told) => self.tell(&mut bridge, told),
            PortMessage::Click { click, sink } => {
                self.clicked.clicked(click.agent, sink);
                Notification::new(TOOL_CLICK, &click)
                    .map_err(CodecError::from)
                    .and_then(|told| bridge.perform(None, told))
            }
            PortMessage::Request(request) => self.answer(&bridge, request),
            PortMessage::Splash(_)
            | PortMessage::Subscribe(_)
            | PortMessage::Session { .. }
            | PortMessage::Answer { .. }
            | PortMessage::Respond(_)
            | PortMessage::Unsubscribe { .. } => {
                unreachable!("a direct session or splash has no port messages")
            }
        };
        taken.expect("a call survives the codec")
    }

    fn is_closed(&self) -> bool {
        self.host.is_disconnected()
    }

    fn modes(&self) -> Arc<ModeList> {
        Arc::new(mode_list(&self.host))
    }

    fn subscribe(&self, session_id: String) -> BoxFuture<'_, Result<SessionClient, String>> {
        self.bridge.lock_unpoisoned().meet_sessions();
        let source = self.sessions.source(&session_id);
        Box::pin(
            async move { SessionClient::direct(session_id, source.ok_or(UNKNOWN_SESSION)?).await },
        )
    }

    fn show_splash(&self, show: SplashShow) -> Option<SplashFeed> {
        SplashFeed::direct(self.host.clone(), show)
    }

    fn patience(&self) -> Duration {
        PATIENCE
    }

    fn log_tool_event(&self, event: &AgentEvent) {
        let bridge = self.bridge.lock_unpoisoned();
        let journal = SessionJournal::default().projection();
        bridge.calls.loose.record(event, &journal);
    }
}
