//! Finds a finished tool call by its id, with all that a plugin needs to draw
//! its body again.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use makima_agent::session::{SessionEventPump, SessionSubscription};
use makima_agent::{AgentEvent, AgentId, AgentRef, ToolOutput};
use makima_config::ToolOutputLines;
use makima_domain::LockExt;
use makima_providers::{ContentBlock, Message, Role};
use serde_json::Value;

use crate::RestoreItem;

/// A session as its worker knows it.
pub struct SessionSource {
    pub(crate) root: AgentRef,
    pub(crate) events: SessionSubscription,
}

impl SessionSource {
    /// Subscribes at once, so no event after this call is missed.
    pub fn new(root: AgentRef, events: &Arc<SessionEventPump>) -> Self {
        Self {
            root,
            events: events.subscribe(),
        }
    }
}

/// The calls a session made while it was open. The journal drops a call from
/// its history once that is compacted, but the transcript still shows it.
#[derive(Clone, Default)]
pub(crate) struct ToolCallLog(Arc<Mutex<HashMap<String, LoggedCall>>>);

struct LoggedCall {
    tool: Arc<str>,
    input: Arc<Value>,
    done: Option<LoggedResult>,
}

struct LoggedResult {
    /// `None` when the journal keeps it.
    output: Option<ToolOutput>,
    is_error: bool,
}

type StoredOutputs = HashMap<String, Arc<ToolOutput>>;

impl ToolCallLog {
    pub(crate) fn record(&self, event: &AgentEvent, stored: &StoredOutputs) {
        match event {
            AgentEvent::ToolStart(start) => {
                if let Some(input) = &start.raw_input {
                    self.0.lock_unpoisoned().insert(
                        start.id.clone(),
                        LoggedCall {
                            tool: Arc::clone(&start.tool),
                            input: Arc::new(input.clone()),
                            done: None,
                        },
                    );
                }
            }
            AgentEvent::ToolDone(done) => {
                if let Some(call) = self.0.lock_unpoisoned().get_mut(&done.id) {
                    call.done = Some(LoggedResult {
                        output: (!stored.contains_key(&done.id)).then(|| done.output.clone()),
                        is_error: done.is_error,
                    });
                }
            }
            _ => {}
        }
    }

    fn find(&self, id: &str, stored: &StoredOutputs) -> Option<FinishedCall> {
        let calls = self.0.lock_unpoisoned();
        let LoggedCall { tool, input, done } = calls.get(id)?;
        let LoggedResult { output, is_error } = done.as_ref()?;
        let output = output.as_ref().or(stored.get(id).map(Arc::as_ref))?;
        FinishedCall::new(tool, input, output, *is_error)
    }
}

struct FinishedCall {
    tool: Arc<str>,
    input: Value,
    output: String,
    state: Option<Value>,
    is_error: bool,
}

impl FinishedCall {
    /// `None` for structured outputs like a diff: the frontend draws those
    /// with full fidelity, and a plugin would replace them with less.
    fn new(tool: &Arc<str>, input: &Value, output: &ToolOutput, is_error: bool) -> Option<Self> {
        if output.structured_display_text().is_some() {
            return None;
        }
        Some(Self {
            tool: Arc::clone(tool),
            input: input.clone(),
            output: output.as_text(),
            state: output.state().cloned(),
            is_error,
        })
    }
}

struct OpenSession {
    id: String,
    root: AgentRef,
    log: ToolCallLog,
}

impl OpenSession {
    fn has(&self, agent: AgentId) -> bool {
        let manager = self.root.manager();
        self.root.id() == agent
            || manager.lookup(agent).is_ok()
            || manager
                .journal()
                .projection()
                .histories
                .contains_key(&agent)
    }

    fn find(&self, agent: Option<AgentId>, id: &str) -> Option<FinishedCall> {
        let projection = self.root.manager().journal().projection();
        if let Some(call) = self.log.find(id, &projection.tool_outputs) {
            return Some(call);
        }
        let stored = projection.tool_outputs.get(id).map(Arc::as_ref);
        let of_agent = agent.and_then(|agent| projection.histories.get(&agent));
        of_agent
            .into_iter()
            .chain(projection.root_history())
            .find_map(|history| {
                let (tool, input) = tool_use(&history.messages, id)?;
                let (is_error, text) = tool_result(&history.messages, id).unwrap_or_default();
                let tool = Arc::from(tool);
                match stored {
                    Some(output) => FinishedCall::new(&tool, input, output, is_error),
                    None => Some(FinishedCall {
                        tool,
                        input: input.clone(),
                        output: text.to_owned(),
                        state: None,
                        is_error,
                    }),
                }
            })
    }
}

fn tool_use<'a>(messages: &'a [Message], wanted: &str) -> Option<(&'a str, &'a Value)> {
    messages
        .iter()
        .filter(|message| matches!(message.role, Role::Assistant))
        .flat_map(|message| &message.content)
        .find_map(|block| match block {
            ContentBlock::ToolUse {
                id, name, input, ..
            } if id.as_str() == wanted => Some((name.as_str(), input)),
            _ => None,
        })
}

fn tool_result<'a>(messages: &'a [Message], wanted: &str) -> Option<(bool, &'a str)> {
    messages
        .iter()
        .filter(|message| matches!(message.role, Role::User) && !message.is_observation())
        .flat_map(|message| &message.content)
        .find_map(|block| match block {
            ContentBlock::ToolResult {
                tool_use_id,
                content,
                is_error,
            } if tool_use_id == wanted => Some((*is_error, content.as_str())),
            _ => None,
        })
}

/// Which body to draw, for a client that shows it under theme {theme}.
pub struct ToolBodyRequest {
    pub id: String,
    pub agent: Option<AgentId>,
    /// Rows to click on the fresh body, oldest first.
    pub clicks: Vec<usize>,
    pub theme: u64,
}

/// The sessions a worker has open, and how their client draws tools.
#[derive(Default)]
pub(crate) struct ToolCalls {
    sessions: Vec<OpenSession>,
    output_lines: ToolOutputLines,
    /// Calls of tests that open no session.
    #[cfg(debug_assertions)]
    pub(crate) loose: ToolCallLog,
}

impl ToolCalls {
    /// The log to fill for a session, or `None` when it is open already. New
    /// agents under a known id replace the session before them.
    pub(crate) fn open(&mut self, id: String, root: &AgentRef) -> Option<ToolCallLog> {
        if self
            .root(&id)
            .is_some_and(|known| known.manager().same_manager(&root.manager()))
        {
            return None;
        }
        self.close(&id);
        let log = ToolCallLog::default();
        self.sessions.push(OpenSession {
            id,
            root: root.clone(),
            log: log.clone(),
        });
        Some(log)
    }

    pub(crate) fn close(&mut self, id: &str) {
        self.sessions.retain(|session| session.id != id);
    }

    pub(crate) fn root(&self, id: &str) -> Option<&AgentRef> {
        self.sessions
            .iter()
            .find(|session| session.id == id)
            .map(|session| &session.root)
    }

    pub(crate) fn set_output_lines(&mut self, output_lines: ToolOutputLines) {
        self.output_lines = output_lines;
    }

    /// `None` when no open session made the call, it has not finished, or
    /// the frontend draws its output itself.
    pub(crate) fn restore_item(&self, request: &ToolBodyRequest) -> Option<RestoreItem> {
        let ToolBodyRequest {
            id,
            agent,
            clicks,
            theme,
        } = request;
        let found = self
            .sessions
            .iter()
            .filter(|session| agent.is_none_or(|agent| session.has(agent)))
            .find_map(|session| Some((session.find(*agent, id)?, Some(&session.root))));
        #[cfg(debug_assertions)]
        let found = found.or_else(|| Some((self.loose.find(id, &StoredOutputs::new())?, None)));
        let (call, root) = found?;
        Some(RestoreItem {
            tool: call.tool,
            tool_use_id: id.clone(),
            output: call.output,
            input: call.input,
            is_error: call.is_error,
            tool_output_lines: self.output_lines,
            theme_gen: Some(*theme),
            clicks: clicks.clone(),
            state: call.state,
            state_target: root.map(|root| match agent {
                Some(agent) => root.manager().reference(*agent),
                None => root.clone(),
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use makima_agent::test_util::MockBackend;
    use makima_agent::{AgentLimits, AgentManagerHandle, ToolDoneEvent, ToolStartEvent};
    use serde_json::json;

    use super::*;

    const SESSION: &str = "session";
    const CALL: &str = "t1";
    const TOOL: &str = "bash";
    const RESTORE_OUTPUT: &str = "restored";
    const RESTORE_THEME_GEN: u64 = 7;

    fn request(agent: Option<AgentId>) -> ToolBodyRequest {
        ToolBodyRequest {
            id: CALL.into(),
            agent,
            clicks: Vec::new(),
            theme: RESTORE_THEME_GEN,
        }
    }

    fn opened(history: Vec<Message>) -> (ToolCalls, ToolCallLog, AgentRef) {
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let root =
            smol::block_on(manager.create_root(history, None, Box::new(MockBackend::STRICT)))
                .unwrap();
        let mut calls = ToolCalls::default();
        let log = calls.open(SESSION.into(), &root).unwrap();
        (calls, log, root)
    }

    fn start() -> AgentEvent {
        AgentEvent::ToolStart(Box::new(ToolStartEvent {
            id: CALL.into(),
            tool: TOOL.into(),
            summary: String::new(),
            render_header: None,
            annotation: None,
            input: None,
            raw_input: Some(json!({ "q": TOOL })),
            output: None,
        }))
    }

    fn done(output: ToolOutput) -> AgentEvent {
        AgentEvent::ToolDone(Box::new(ToolDoneEvent {
            id: CALL.into(),
            tool: TOOL.into(),
            output,
            is_error: false,
            annotation: None,
            written_path: None,
            run: None,
        }))
    }

    fn history() -> Vec<Message> {
        vec![
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(CALL, TOOL, json!({ "q": TOOL }))],
                ..Default::default()
            },
            Message {
                role: Role::User,
                content: vec![ContentBlock::ToolResult {
                    tool_use_id: CALL.into(),
                    content: RESTORE_OUTPUT.into(),
                    is_error: false,
                }],
                ..Default::default()
            },
        ]
    }

    fn assert_restores(item: RestoreItem, target: &AgentRef) {
        assert_eq!(&*item.tool, TOOL);
        assert_eq!(item.tool_use_id, CALL);
        assert!(!item.is_error);
        assert_eq!(item.output, RESTORE_OUTPUT);
        assert_eq!(item.theme_gen, Some(RESTORE_THEME_GEN));
        assert_eq!(item.input, json!({ "q": TOOL }));
        let captured = item.state_target.unwrap();
        assert_eq!(captured.id(), target.id());
        assert!(captured.same_manager(target));
    }

    #[test]
    fn a_saved_call_is_found_in_the_history() {
        let (calls, _, root) = opened(history());
        assert_restores(
            calls.restore_item(&request(Some(root.id()))).unwrap(),
            &root,
        );
    }

    /// A call of a running turn is not in the history yet, and a compacted
    /// one no longer is.
    #[test]
    fn a_call_outside_the_history_is_found_once_it_finished() {
        let (calls, log, root) = opened(Vec::new());
        let stored = StoredOutputs::new();
        log.record(&start(), &stored);
        assert!(
            calls.restore_item(&request(None)).is_none(),
            "still running"
        );
        log.record(&done(ToolOutput::Plain(RESTORE_OUTPUT.into())), &stored);
        assert_restores(calls.restore_item(&request(None)).unwrap(), &root);
    }

    #[test]
    fn a_structured_output_has_no_plugin_body() {
        let (calls, log, _) = opened(Vec::new());
        let stored = StoredOutputs::new();
        log.record(&start(), &stored);
        let diff = ToolOutput::Diff {
            path: "/src/main.rs".into(),
            before: String::new(),
            after: String::new(),
            summary: String::new(),
        };
        log.record(&done(diff), &stored);
        assert!(calls.restore_item(&request(None)).is_none());
    }

    #[test]
    fn only_the_named_agents_session_answers() {
        let (calls, _, _) = opened(history());
        let stranger = request(Some(AgentId::generate()));
        assert!(calls.restore_item(&stranger).is_none());
    }

    #[test]
    fn a_closed_session_is_forgotten() {
        let (mut calls, _, _) = opened(history());
        calls.close(SESSION);
        assert!(calls.restore_item(&request(None)).is_none());
    }
}
