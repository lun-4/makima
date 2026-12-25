//! What there is to see of a tool call. A feed keeps it for whoever asks later
//! and tells whoever listens now, in one step, so the two cannot disagree. Each
//! event of a call has its one sender here.

use std::sync::{Arc, Mutex};

use makima_domain::LockExt;
use makima_domain::calls::ChildCalls;
use serde::Serialize;
use serde_json::Value;

use crate::types::{
    AgentEvent, BufferSnapshot, EventSender, SharedBuf, ToolDoneEvent, ToolOutput, ToolStartEvent,
};

/// Names a call in its events, with the calls around it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct CallRef {
    /// Unique in the session.
    pub id: String,
    /// The call that made this one. `None` when no call did.
    #[serde(rename = "parent_id", skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// The outermost call, which can be this one.
    #[serde(skip)]
    pub root: String,
}

impl CallRef {
    /// A call that no other call made.
    pub fn outermost(id: impl Into<String>) -> Self {
        let id = id.into();
        Self {
            root: id.clone(),
            parent: None,
            id,
        }
    }

    pub fn child(&self, id: String) -> Self {
        Self {
            id,
            parent: Some(self.id.clone()),
            root: self.root.clone(),
        }
    }

    pub fn is_nested(&self) -> bool {
        self.parent.is_some()
    }
}

impl From<String> for CallRef {
    fn from(id: String) -> Self {
        Self::outermost(id)
    }
}

impl From<&str> for CallRef {
    fn from(id: &str) -> Self {
        Self::outermost(id)
    }
}

/// Who gets the result of a call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Answers {
    /// The turn that made the call, which waits for it.
    #[default]
    Turn,
    /// The agent, in a message of its own, because the call left its turn.
    Background,
    /// The tool that made the call.
    Parent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallStatus {
    /// Made, and not looked at yet.
    Pending,
    /// Accepted. It can still wait for a permission or a lock.
    Started,
    Executing,
    Ended,
}

/// How a call looks at one moment.
#[derive(Clone)]
pub struct CallView {
    pub status: CallStatus,
    pub tool: Arc<str>,
    pub summary: String,
    pub input: Arc<Value>,
    pub children: Option<ChildCalls>,
    pub header: Option<BufferSnapshot>,
    pub annotation: Option<String>,
    pub usage: Option<String>,
    /// What the tool shows before it returns.
    pub output: Option<ToolOutput>,
    pub body: Option<Arc<SharedBuf>>,
    /// Durable id of the agent the header links to.
    pub agent: Option<String>,
}

impl CallView {
    pub(crate) fn new(tool: Arc<str>, summary: String, input: Arc<Value>) -> Self {
        Self {
            status: CallStatus::Pending,
            tool,
            summary,
            input,
            children: None,
            header: None,
            annotation: None,
            usage: None,
            output: None,
            body: None,
            agent: None,
        }
    }
}

/// What a call adds to its view when it is accepted.
pub(crate) struct StartedCall {
    pub(crate) tool: Arc<str>,
    pub(crate) summary: String,
    /// What the call runs with, after the hooks.
    pub(crate) input: Arc<Value>,
    pub(crate) header: Option<BufferSnapshot>,
    pub(crate) annotation: Option<String>,
    pub(crate) output: Option<ToolOutput>,
}

/// Whether others get to see what a tool draws.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BodyAccess {
    Open,
    /// An output hook has yet to see what the call returns. The body is shown
    /// while the tool runs, and goes when the call ends before that.
    AwaitsHook,
    /// For good. A tool can still draw after it returned, to add colors, but it
    /// would draw what it returned and not what a hook made of that.
    Cleared,
}

pub struct CallFeed {
    call: CallRef,
    /// `None` when the call is nobody's business, like one a plugin makes on
    /// its own.
    events: Option<EventSender>,
    view: Mutex<CallView>,
    body_access: Mutex<BodyAccess>,
}

/// What announces {call}. The model's own calls are announced while its reply
/// still streams, before they have a feed.
pub(crate) fn pending(call: CallRef, tool: &str) -> AgentEvent {
    AgentEvent::ToolPending {
        call,
        name: tool.to_owned(),
    }
}

impl CallFeed {
    pub(crate) fn new(call: CallRef, events: Option<EventSender>, view: CallView) -> Self {
        Self {
            call,
            events,
            view: Mutex::new(view),
            body_access: Mutex::new(BodyAccess::Open),
        }
    }

    /// A feed for a call that ended, whose tool draws it again.
    pub fn of_ended(call: impl Into<CallRef>, tool: Arc<str>, events: EventSender) -> Self {
        let view = CallView {
            status: CallStatus::Ended,
            ..CallView::new(tool, String::new(), Arc::default())
        };
        Self::new(call.into(), Some(events), view)
    }

    /// Ends a call that was announced and never got a feed of its own.
    pub(crate) fn end_announced(id: String, tool: Arc<str>, reason: &str, events: EventSender) {
        let feed = Self::of_ended(id, Arc::clone(&tool), events);
        feed.end(ToolDoneEvent {
            cut_short: true,
            ..ToolDoneEvent::failed(feed.call.clone(), tool, reason)
        });
    }

    pub fn call(&self) -> &CallRef {
        &self.call
    }

    pub fn view(&self) -> CallView {
        self.view.lock_unpoisoned().clone()
    }

    pub fn status(&self) -> CallStatus {
        self.view.lock_unpoisoned().status
    }

    pub(crate) fn is_public(&self) -> bool {
        self.events.is_some()
    }

    pub(crate) fn announce(&self) {
        let tool = Arc::clone(&self.view.lock_unpoisoned().tool);
        self.send("pending", pending(self.call.clone(), &tool));
    }

    pub(crate) fn start(&self, start: StartedCall) {
        self.go_on("start", |view| {
            let event = ToolStartEvent {
                call: self.call.clone(),
                tool: Arc::clone(&start.tool),
                summary: start.summary.clone(),
                render_header: start.header.clone(),
                annotation: start.annotation.clone(),
                input: None,
                raw_input: Some(Value::clone(&start.input)),
                output: start.output.clone(),
                children: view.children,
            };
            view.status = CallStatus::Started;
            view.tool = start.tool;
            view.summary = start.summary;
            view.input = start.input;
            view.header = start.header;
            view.annotation = start.annotation;
            view.output = start.output;
            AgentEvent::ToolStart(Box::new(event))
        });
    }

    pub(crate) fn execute(&self) {
        self.go_on("execution_start", |view| {
            view.status = CallStatus::Executing;
            AgentEvent::ToolExecutionStart {
                call: self.call.clone(),
            }
        });
    }

    /// From here on an output hook has to see what the call returns.
    pub(crate) fn await_hook(&self) {
        self.move_access(BodyAccess::Open, BodyAccess::AwaitsHook);
    }

    /// The output hook left the output as it was, so the body can stay.
    pub(crate) fn pass_hook(&self) {
        self.move_access(BodyAccess::AwaitsHook, BodyAccess::Open);
    }

    fn move_access(&self, from: BodyAccess, to: BodyAccess) {
        let mut access = self.body_access.lock_unpoisoned();
        if *access == from {
            *access = to;
        }
    }

    pub fn show_body(&self, body: Arc<SharedBuf>) {
        let access = self.body_access.lock_unpoisoned();
        if *access == BodyAccess::Cleared {
            return;
        }
        self.go_on("live_buf", |view| {
            view.body = Some(Arc::clone(&body));
            AgentEvent::LiveToolBuf {
                call: self.call.clone(),
                body,
            }
        });
    }

    /// Sends the current lines of {buf}. The caller of the tool and the Lua
    /// thread both do this, and a frontend keeps the last ones, so they are read
    /// and sent under the lock of the buffer.
    pub fn show_live_body(&self, buf: &SharedBuf) {
        buf.send_snapshot(|snapshot| self.show_snapshot(snapshot, None));
    }

    /// {theme_gen} names the theme that colored the {snapshot}.
    pub fn show_snapshot(&self, snapshot: BufferSnapshot, theme_gen: Option<u64>) {
        let access = self.body_access.lock_unpoisoned();
        if *access == BodyAccess::Cleared {
            return;
        }
        self.send(
            "body_snapshot",
            AgentEvent::ToolSnapshot {
                call: self.call.clone(),
                snapshot,
                theme_gen,
            },
        );
    }

    /// What the tool drew does not show the output anymore.
    pub(crate) fn clear_body(&self) {
        let mut access = self.body_access.lock_unpoisoned();
        *access = BodyAccess::Cleared;
        self.change(|view| view.body = None);
        self.send(
            "body_cleared",
            AgentEvent::ToolBodyCleared {
                call: self.call.clone(),
            },
        );
    }

    /// {agent} is the durable id of the agent the header links to.
    pub fn show_header(
        &self,
        snapshot: BufferSnapshot,
        theme_gen: Option<u64>,
        agent: Option<String>,
    ) {
        self.change(|view| {
            view.header = Some(snapshot.clone());
            if agent.is_some() {
                view.agent.clone_from(&agent);
            }
        });
        self.send(
            "header_snapshot",
            AgentEvent::ToolHeaderSnapshot {
                call: self.call.clone(),
                snapshot,
                theme_gen,
                agent,
            },
        );
    }

    pub fn link_agent(&self, agent: String) {
        self.change(|view| view.agent = Some(agent.clone()));
        self.send(
            "agent_link",
            AgentEvent::ToolAgentLink {
                call: self.call.clone(),
                agent,
            },
        );
    }

    /// What the agent that the call spawned used so far. A frontend counts it
    /// from the events of that agent, so it needs none here.
    pub fn count_usage(&self, usage: String) {
        self.change(|view| view.usage = Some(usage));
    }

    /// Names the model of the agent that the call spawned. Like its usage, a
    /// frontend learns it from the events of that agent.
    pub fn annotate(&self, note: String) {
        self.change(|view| view.annotation = Some(note));
    }

    pub(crate) fn moved(&self, tool: Arc<str>, summary: String) {
        self.send(
            "moved",
            AgentEvent::ToolMoved {
                call: self.call.clone(),
                tool,
                summary,
            },
        );
    }

    pub(crate) fn end(&self, done: ToolDoneEvent) {
        let unseen = *self.body_access.lock_unpoisoned() == BodyAccess::AwaitsHook;
        if unseen {
            self.clear_body();
        }
        self.change(|view| view.status = CallStatus::Ended);
        self.send("done", AgentEvent::ToolDone(Box::new(done)));
    }

    /// What only a call that goes on can do. It is told under the lock of the
    /// view, so it cannot follow the end.
    fn go_on(&self, what: &str, step: impl FnOnce(&mut CallView) -> AgentEvent) {
        let mut view = self.view.lock_unpoisoned();
        if view.status != CallStatus::Ended {
            let event = step(&mut view);
            self.send(what, event);
        }
    }

    fn change(&self, change: impl FnOnce(&mut CallView)) {
        change(&mut self.view.lock_unpoisoned());
    }

    /// Nobody listens once the stream is closed, but the event is lost all the
    /// same, so it is logged.
    fn send(&self, what: &str, event: AgentEvent) {
        if let Some(events) = &self.events
            && events.send(event).is_err()
        {
            tracing::debug!(call_id = %self.call.id, what, "tool event dropped: channel closed");
        }
    }
}
