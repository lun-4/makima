//! A loop with one tab: a thread that a ukai daemon runs, maybe on another
//! machine. It is drawn and used like any session. What differs is that the
//! thread goes on without this client, and that the way to it may be closed for
//! a while.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use color_eyre::Result;
use crossterm::event::{Event, KeyEventKind};
use flume::RecvTimeoutError;
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_lua::{OpenParams, OpenReason, OpenSession, SessionEnd, SessionRequest, UiReply};
use ratatui::DefaultTerminal;
use ratatui::text::{Line, Span};
use serde_json::Value;

use crate::app::Notice;
use crate::components::keybindings::key;
use crate::components::{ExitRequest, SessionReplacementKind};
use crate::input::InputReader;
use crate::repaint::Dirty;
use crate::theme;
use crate::workers::TabWorker;

use super::lock::{LOCK_LOST_MSG, SESSION_DELETED_MSG};
use super::runtime::SessionRuntime;
use super::spawn::{Greeting, TabCtx};
use super::startup::ShownNotices;
use super::{EventLoop, InternalEvent, SAVE_TIMEOUT, terminal};

const ONE_SESSION_ERR: &str =
    "a thread is one session for good; start another thread for something new";
const BACK_HINT: &str = "threads";
const NOT_CONNECTED: &str = "not connected for";
const GOES_ON: &str = "Goes on by itself.";

/// Whether there is a connection to the thread.
#[derive(Default)]
pub(crate) struct Link(Mutex<Option<Lost>>);

#[derive(Clone, Debug, Eq, PartialEq)]
struct Lost {
    since: Instant,
    reason: String,
}

impl Link {
    /// `None` once it is back.
    pub(crate) fn lost(&self, reason: Option<&str>) {
        let mut lost = self.0.lock_unpoisoned();
        let since = lost.as_ref().map_or_else(Instant::now, |lost| lost.since);
        *lost = reason.map(|reason| Lost {
            since,
            reason: reason.to_owned(),
        });
    }
}

/// Asks the daemon what a plugin wants to know about other sessions. Blocks.
pub(crate) type AskDaemon = Arc<dyn Fn(SessionRequest) -> Result<Value, String> + Send + Sync>;

pub(crate) struct Visit {
    pub(crate) link: Arc<Link>,
    /// Where the thread runs, which never changes.
    pub(crate) place: String,
    /// News of other threads.
    pub(crate) news: flume::Receiver<String>,
    pub(crate) ask_daemon: AskDaemon,
    pub(crate) leaving: Leaving,
}

/// Where the user goes from a thread.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) enum Leaving {
    #[default]
    ToThreads,
    NewThread,
    Thread(String),
    /// The same thread, on a connection of its own.
    Again,
}

pub(crate) struct Left {
    pub(crate) to: Leaving,
    /// Why the thread ended, if it did.
    pub(crate) ended: Option<String>,
    /// What became of messages that did not arrive in time.
    pub(crate) unsent: Vec<String>,
}

/// A thread as the first frame needs it.
pub(crate) struct OpenedThread {
    runtime: Box<SessionRuntime>,
    greeting: Greeting,
}

impl OpenedThread {
    /// Blocks until all that the thread said is here.
    pub(crate) fn open(worker: TabWorker, id: MakimaId) -> Result<Self, String> {
        let (ctx, greeting) = TabCtx::new(worker);
        let opened = ctx.open(OpenParams {
            session: OpenSession::Stored { id },
            reason: OpenReason::Tab,
            in_place_of: None,
            beside: None,
            previous: None,
        });
        let runtime = smol::block_on(opened).map_err(|refusal| refusal.message)?;
        Ok(Self { runtime, greeting })
    }
}

impl Visit {
    fn banner(&self, lost: Option<&Lost>) -> Line<'static> {
        let t = theme::current();
        let mut spans = vec![Span::styled(format!(" {} ", self.place), t.accent)];
        match lost {
            None => spans.extend([
                Span::styled(format!("  {}", key::LEAVE_THREAD.label), t.keybind_key),
                Span::styled(format!(" {BACK_HINT}"), t.tool_dim),
            ]),
            Some(Lost { since, reason }) => {
                let seconds = since.elapsed().as_secs();
                spans.extend([
                    Span::styled(format!(" {NOT_CONNECTED} {seconds}s: {reason}. "), t.error),
                    Span::styled(GOES_ON, t.tool_dim),
                ]);
            }
        }
        Line::from(spans)
    }
}

impl<'t> EventLoop<'t> {
    pub(crate) fn visiting(
        terminal: &'t mut DefaultTerminal,
        input: InputReader,
        thread: OpenedThread,
        visit: Visit,
    ) -> Self {
        let OpenedThread { runtime, greeting } = thread;
        let mut runtime = *runtime;
        let mut shown_notices = ShownNotices::default();
        shown_notices.greet(&mut runtime, greeting);
        let notifier = terminal::TerminalNotifier::new(runtime.ctx.ui_config.notifications);
        Self {
            visit: Some(visit),
            ..Self::with_tabs(
                terminal,
                vec![runtime],
                notifier,
                Arc::new(|_| Err(ONE_SESSION_ERR.to_owned())),
                input,
                shown_notices,
            )
        }
    }

    /// Shows the thread until the user leaves it. The thread goes on.
    pub(crate) fn visit(mut self) -> Result<Left> {
        self.show_tabs();
        let result = self.run_until_exit();
        let runtime = &mut self.sessions[self.focused];
        let is_linked = |visit: &Visit| visit.link.0.lock_unpoisoned().is_none();
        let can_keep =
            !runtime.lock_lost && !runtime.worker_lost && self.visit.as_ref().is_none_or(is_linked);
        let mut unsent = runtime.app.leave_input(can_keep);
        let deadline = Instant::now() + SAVE_TIMEOUT;
        runtime.app.lua_event_handle.settle_saves(deadline);
        let settled = runtime.handles.events.sync().recv_deadline(deadline);
        let is_late = settled == Err(RecvTimeoutError::Timeout);
        if can_keep && (is_late || !self.visit.as_ref().is_none_or(is_linked)) {
            unsent.extend(runtime.app.not_kept());
        }
        runtime.app.command_palette.finish_theme_preview(false);
        let ended = runtime.handles.events.state().ended.clone();
        let asked = match runtime.app.exit_request {
            ExitRequest::Reload => Leaving::Again,
            _ => Leaving::ToThreads,
        };
        let to = self.visit.take().map(|visit| visit.leaving);
        result.map(|()| Left {
            to: to.filter(|to| *to != Leaving::ToThreads).unwrap_or(asked),
            ended: ended.map(|end| match end {
                SessionEnd::Deleted => SESSION_DELETED_MSG.to_owned(),
                SessionEnd::LockLost => LOCK_LOST_MSG.to_owned(),
            }),
            unsent,
        })
    }

    /// True for the key that leaves the thread, whatever is open on screen.
    pub(super) fn leaves_with(&mut self, event: &Event) -> bool {
        let leaves = self.visit.is_some()
            && matches!(event, Event::Key(pressed)
                if pressed.kind == KeyEventKind::Press && key::LEAVE_THREAD.matches(*pressed));
        if leaves {
            self.leave(Leaving::ToThreads);
        }
        leaves
    }

    pub(super) fn leave(&mut self, to: Leaving) {
        if let Some(visit) = &mut self.visit {
            visit.leaving = to;
            self.sessions[self.focused].app.exit_request = ExitRequest::Success;
        }
    }

    /// Keeps the row that says where the thread is, and that it is not
    /// connected.
    fn show_place(&mut self) -> Dirty {
        let Some(visit) = &self.visit else {
            return Dirty::NO;
        };
        let lost = visit.link.0.lock_unpoisoned().clone();
        let banner = Some(visit.banner(lost.as_ref()));
        let app = &mut self.sessions[self.focused].app;
        let changed = app.banner != banner;
        app.banner = banner;
        changed.into()
    }

    pub(super) fn follow_visit(&mut self) -> Dirty {
        let mut dirty = self.show_place();
        let news: Vec<String> = self
            .visit
            .iter()
            .flat_map(|visit| visit.news.try_iter())
            .collect();
        for text in news {
            self.sessions[self.focused].app.notify(Notice::info(text));
            dirty = Dirty::YES;
        }
        dirty
    }

    /// Takes what a plugin asks about sessions and only the daemon knows. Hands
    /// back the rest.
    pub(super) fn ask_daemon(
        &mut self,
        request: SessionRequest,
        reply: &flume::Sender<UiReply>,
    ) -> Option<SessionRequest> {
        let Some(ask) = self
            .visit
            .as_ref()
            .map(|visit| Arc::clone(&visit.ask_daemon))
        else {
            return Some(request);
        };
        let focuses = match &request {
            SessionRequest::Focus { id } => {
                let to = Leaving::Thread(id.clone());
                let _ = reply.send(Ok(Value::Bool(true)));
                self.leave(to);
                return None;
            }
            SessionRequest::New { focus, .. } => *focus,
            SessionRequest::List
            | SessionRequest::ListAll
            | SessionRequest::Live
            | SessionRequest::Delete { .. } => false,
            // The tab knows itself best.
            SessionRequest::Read { id } | SessionRequest::Messages { id, .. }
                if self.position(*id).is_none() =>
            {
                false
            }
            SessionRequest::SetTitle { id, .. }
                if !id.parse().is_ok_and(|id| self.position(id).is_some()) =>
            {
                false
            }
            SessionRequest::Read { .. }
            | SessionRequest::Messages { .. }
            | SessionRequest::SetTitle { .. }
            | SessionRequest::Notify(_) => return Some(request),
        };
        let (reply, internal) = (reply.clone(), self.internal_tx.clone());
        smol::spawn(async move {
            let answer = smol::unblock(move || ask(request)).await;
            if focuses && let Ok(Value::String(thread)) = &answer {
                let _ = internal.send(InternalEvent::Leave(Leaving::Thread(thread.clone())));
            }
            let _ = reply.send(answer);
        })
        .detach();
        None
    }

    /// True when it is no use to look for another session for the tab at {idx}.
    pub(super) fn refuses_replacement(
        &mut self,
        idx: usize,
        kind: &SessionReplacementKind,
    ) -> bool {
        if self.visit.is_none() {
            return false;
        }
        match kind {
            SessionReplacementKind::Reset => self.leave(Leaving::NewThread),
            SessionReplacementKind::Restarted => self.leave(Leaving::Again),
            SessionReplacementKind::Linked { .. } | SessionReplacementKind::Planning { .. } => {
                let app = &mut self.sessions[idx].app;
                app.notify(Notice::error(ONE_SESSION_ERR));
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const REASON: &str = "desk is offline";

    fn text(link: &Link) -> String {
        let visit = Visit {
            link: Arc::default(),
            place: "shop on desk".to_owned(),
            news: flume::unbounded().1,
            ask_daemon: Arc::new(|_| Err(String::new())),
            leaving: Leaving::default(),
        };
        let lost = link.0.lock_unpoisoned().clone();
        let banner = visit.banner(lost.as_ref());
        banner.spans.iter().map(|span| &*span.content).collect()
    }

    #[test]
    fn the_banner_says_since_when_a_thread_is_not_connected() {
        let link = Link::default();
        assert!(text(&link).contains(BACK_HINT));
        link.lost(Some("it does not answer"));
        let since = link.0.lock_unpoisoned().clone().unwrap().since;
        link.lost(Some(REASON));
        assert_eq!(link.0.lock_unpoisoned().clone().unwrap().since, since);
        let shown = text(&link);
        assert!(shown.starts_with(" shop on desk "), "{shown}");
        assert!(shown.contains(REASON) && shown.contains(GOES_ON), "{shown}");
        link.lost(None);
        assert!(!text(&link).contains(REASON));
    }
}
