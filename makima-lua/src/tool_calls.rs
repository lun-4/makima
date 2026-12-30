//! Finds a finished tool call by its id, with all that a plugin needs to draw
//! its body again.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use futures_lite::future::or;
use makima_agent::calls::saved_end;
use makima_agent::journal::{SessionJournal, SessionJournalSnapshot};
use makima_agent::permissions::PermissionManager;
use makima_agent::session::{AnswerRouter, SessionEventPump};
use makima_agent::tools::ToolRegistry;
use makima_agent::tools::registry::{HeaderFuture, HeaderResult};
use makima_agent::{
    AgentConfig, AgentEvent, AgentId, AgentRef, HistorySnapshot, SessionMailbox, ToolOutput,
};
use makima_config::ToolOutputLines;
use makima_domain::LockExt;
use makima_protocol::session::SessionEnd;
use makima_protocol::tool::ToolHeader;
use makima_providers::{ContentBlock, Message, Role};
use serde_json::Value;
use smol::Timer;

use crate::RestoreItem;
use crate::orchestration::ModelCatalog;
use crate::published::Published;
use crate::session_commands::SessionCommands;
use crate::session_control::SessionControl;

/// How long all plugins may be silent that are asked for headers.
const HEADER_PATIENCE: Duration = Duration::from_secs(2);

/// A session as its worker knows it.
#[derive(Clone)]
pub struct SessionSource {
    pub(crate) root: AgentRef,
    pub(crate) events: Arc<SessionEventPump>,
    pub(crate) services: SessionServices,
}

/// Empty until a session stops by itself. Clones share it.
#[derive(Clone, Default)]
pub struct SessionEnding(Arc<Published<Option<SessionEnd>>>);

impl SessionEnding {
    pub(crate) fn set(&self, end: SessionEnd) {
        self.0.store(Some(end));
    }

    pub(crate) fn get(&self) -> Option<SessionEnd> {
        self.0.load().as_ref().clone()
    }

    /// Resolves once the session stopped.
    pub(crate) async fn happened(&self) {
        loop {
            let changed = self.0.changed();
            if self.0.load().is_some() {
                return;
            }
            changed.await;
        }
    }
}

/// What a session's input and its asks need besides its agents.
#[derive(Clone, Default)]
pub struct SessionServices {
    /// Without one, no `makima.session.notify` wakes the root.
    pub mailbox: Option<SessionMailbox>,
    /// How the user's shell commands run.
    pub config: AgentConfig,
    /// Where the answers to permission requests and questions go.
    pub answers: AnswerRouter,
    /// Without one, the session counts as asking for permission.
    pub permissions: Option<Arc<PermissionManager>>,
    /// Without one, nobody changes what its agents run with.
    pub control: Option<SessionControl>,
    /// Without them, the session runs no commands.
    pub commands: Option<SessionCommands>,
    /// Without it, the client hears of no models.
    pub models: Option<ModelCatalog>,
    /// Without them, a call is headed by the name of its tool.
    pub tools: Option<Arc<ToolRegistry>>,
    /// Why the session stopped by itself. Without it, that is never told.
    pub ended: Option<SessionEnding>,
}

impl SessionSource {
    pub fn new(root: AgentRef, events: &Arc<SessionEventPump>) -> Self {
        Self {
            root,
            events: Arc::clone(events),
            services: SessionServices::default(),
        }
    }

    pub fn with_services(self, services: SessionServices) -> Self {
        Self { services, ..self }
    }
}

/// The finished and running calls that the journal cannot name: a running
/// turn is not in its history yet, and a compaction takes calls out that the
/// transcript still shows.
#[derive(Clone, Default)]
pub(crate) struct ToolCallLog(Arc<Mutex<LoggedCalls>>);

#[derive(Default)]
struct LoggedCalls {
    calls: HashMap<String, LoggedCall>,
    /// The histories that compactions replaced since the last look.
    compacted: Option<flume::Receiver<HistorySnapshot>>,
}

struct LoggedCall {
    tool: Arc<str>,
    input: Arc<Value>,
    done: Option<LoggedResult>,
    /// Never comes back into the history.
    compacted: bool,
}

struct LoggedResult {
    /// `None` when the journal keeps it.
    output: Option<ToolOutput>,
    is_error: bool,
}

impl ToolCallLog {
    fn of(journal: &SessionJournal) -> Self {
        Self(Arc::new(Mutex::new(LoggedCalls {
            calls: HashMap::new(),
            compacted: Some(journal.watch_compactions()),
        })))
    }

    pub(crate) fn record(&self, event: &AgentEvent, journal: &SessionJournalSnapshot) {
        let mut log = self.0.lock_unpoisoned();
        log.keep_compacted(journal);
        match event {
            // The journal keeps the input of a call that another one made.
            AgentEvent::ToolStart(start) if !start.call.is_nested() => {
                if let Some(input) = &start.raw_input {
                    log.calls.insert(
                        start.call.id.clone(),
                        LoggedCall {
                            tool: Arc::clone(&start.tool),
                            input: Arc::new(input.clone()),
                            done: None,
                            compacted: false,
                        },
                    );
                }
            }
            AgentEvent::ToolDone(done) => {
                if let Some(call) = log.calls.get_mut(&done.call.id) {
                    let stored = journal.calls.output(&done.call.id).is_some();
                    call.done = Some(LoggedResult {
                        output: (!stored).then(|| done.output.clone()),
                        is_error: done.is_error,
                    });
                }
            }
            AgentEvent::ToolResultsSubmitted { .. } | AgentEvent::TurnOutcome(_) => {}
            _ => return,
        }
        log.calls
            .retain(|id, call| call.compacted || saved_call(journal, None, id).is_none());
    }

    fn find(&self, id: &str, journal: &SessionJournalSnapshot) -> Option<FinishedCall> {
        let mut log = self.0.lock_unpoisoned();
        log.keep_compacted(journal);
        let LoggedCall {
            tool, input, done, ..
        } = log.calls.get(id)?;
        let LoggedResult { output, is_error } = done.as_ref()?;
        let stored = journal.calls.output(id).map(Arc::as_ref);
        let output = output.as_ref().or(stored)?;
        Some(FinishedCall::new(tool, input, output, *is_error))
    }
}

impl LoggedCalls {
    fn keep_compacted(&mut self, journal: &SessionJournalSnapshot) {
        let Some(compacted) = &self.compacted else {
            return;
        };
        for history in compacted.try_iter() {
            for (id, tool, input) in tool_uses(&history.messages) {
                if saved_call(journal, None, id).is_some() {
                    continue;
                }
                let Some((is_error, text)) = tool_result(&history.messages, id) else {
                    continue;
                };
                let stored = journal.calls.output(id).is_some();
                self.calls.insert(
                    id.to_owned(),
                    LoggedCall {
                        tool: Arc::from(tool),
                        input: Arc::new(input.clone()),
                        done: Some(LoggedResult {
                            output: (!stored).then(|| ToolOutput::Plain(text.to_owned().into())),
                            is_error,
                        }),
                        compacted: true,
                    },
                );
            }
        }
    }
}

/// How a call is headed. A plugin may have to write that first.
pub(crate) struct Heading {
    id: String,
    text: HeaderFuture,
    annotation: Option<String>,
}

/// Writes all of them, and waits for plugins for as long as one or the other goes on. A call whose plugin
/// does not answer by then is headed by the name of its tool. It says that it is late, so that the client
/// can ask again, unless `is_soon`: then nobody waits at all.
pub(crate) async fn write_headings(headings: Vec<Heading>, is_soon: bool) -> Vec<ToolHeader> {
    let mut headers = Vec::new();
    let mut waiting = FuturesUnordered::new();
    for (place, heading) in headings.into_iter().enumerate() {
        let Heading {
            id,
            text,
            annotation,
        } = heading;
        let (text, is_pending) = match text {
            HeaderFuture::Ready(text) => (text.text(), false),
            HeaderFuture::Pending { fallback, fut } => {
                waiting.push(async move { (place, fut.await) });
                (fallback, true)
            }
        };
        headers.push(ToolHeader {
            id,
            text,
            annotation,
            is_late: is_pending && !is_soon,
        });
    }
    while !is_soon && !waiting.is_empty() {
        let written = or(waiting.next(), async {
            Timer::after(HEADER_PATIENCE).await;
            None
        });
        let Some((place, text)) = written.await else {
            tracing::warn!(calls = waiting.len(), "plugins do not head their calls");
            break;
        };
        headers[place].text = text.text();
        headers[place].is_late = false;
    }
    headers
}

/// The headings of the calls that {journal} has saved, those of {ids} or all.
/// Arguments may be checked by Lua, so it can wait for that.
pub(crate) fn headings(
    tools: Option<&ToolRegistry>,
    journal: &SessionJournalSnapshot,
    ids: Option<HashSet<String>>,
) -> Vec<Heading> {
    let mut seen = HashSet::new();
    let of_model = journal
        .histories
        .values()
        .flat_map(|history| tool_uses(&history.messages))
        .map(|(id, name, input)| (id, name, name, Some(input)));
    let of_calls = journal.calls.iter().filter_map(|(id, call)| {
        let start = call.start.as_ref()?;
        let summary = match start.summary.as_str() {
            "" => &start.tool,
            summary => summary,
        };
        start.parent.as_ref()?;
        Some((id, start.tool.as_str(), summary, start.input.as_ref()))
    });
    of_model
        .chain(of_calls)
        .filter(|(id, ..)| ids.as_ref().is_none_or(|ids| ids.contains(*id)))
        .filter(|(id, ..)| seen.insert(*id))
        .map(|(id, name, unparsed, input)| {
            let call = tools
                .and_then(|tools| tools.get(name))
                .and_then(|tool| tool.try_parse(input?));
            Heading {
                id: id.to_owned(),
                text: call.as_ref().map_or_else(
                    || HeaderFuture::Ready(HeaderResult::plain(unparsed.to_owned())),
                    |call| call.start_header(),
                ),
                annotation: call.and_then(|call| call.start_annotation()),
            }
        })
        .collect()
}

struct SavedCall<'a> {
    tool: &'a str,
    input: &'a Value,
    is_error: bool,
    text: &'a str,
}

/// The call {id} with its result in {journal}'s histories, {agent}'s first.
fn saved_call<'a>(
    journal: &'a SessionJournalSnapshot,
    agent: Option<AgentId>,
    id: &str,
) -> Option<SavedCall<'a>> {
    agent
        .and_then(|agent| journal.histories.get(&agent))
        .into_iter()
        .chain(journal.root_history())
        .chain(journal.histories.values())
        .find_map(|history| {
            let (_, tool, input) = tool_uses(&history.messages).find(|(used, ..)| *used == id)?;
            let (is_error, text) = tool_result(&history.messages, id)?;
            Some(SavedCall {
                tool,
                input,
                is_error,
                text,
            })
        })
}

struct FinishedCall {
    tool: Arc<str>,
    input: Value,
    output: String,
    state: Option<Value>,
    is_error: bool,
}

impl FinishedCall {
    fn new(tool: &Arc<str>, input: &Value, output: &ToolOutput, is_error: bool) -> Self {
        Self {
            tool: Arc::clone(tool),
            input: input.clone(),
            output: output.as_text(),
            state: output.state().cloned(),
            is_error,
        }
    }

    /// A call that another one made. No history has those. If that one is over and this one has no end,
    /// makima was killed meanwhile.
    fn nested(journal: &SessionJournalSnapshot, id: &str) -> Option<Self> {
        let call = journal.calls.get(id)?;
        let start = call.start.as_ref()?;
        let end = match &call.end {
            Some(end) => end.clone(),
            None if is_over(journal, start.parent.as_deref()?) => saved_end(Some(call), None),
            None => return None,
        };
        let tool = Arc::from(start.tool.as_str());
        let input = start.input.as_ref()?;
        Some(Self::new(&tool, input, end.output.as_ref()?, end.is_error))
    }
}

/// Whether the call or one that it was made for has an end.
fn is_over(journal: &SessionJournalSnapshot, id: &str) -> bool {
    let call = journal.calls.get(id);
    let mut histories = journal.histories.values();
    let parent = call.and_then(|call| call.start.as_ref()?.parent.as_deref());
    call.is_some_and(|call| call.end.is_some())
        || histories.any(|history| tool_result(&history.messages, id).is_some())
        || parent.is_some_and(|parent| is_over(journal, parent))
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
        let journal = self.root.manager().journal().projection();
        if let Some(call) = self.log.find(id, &journal) {
            return Some(call);
        }
        let Some(SavedCall {
            tool,
            input,
            is_error,
            text,
        }) = saved_call(&journal, agent, id)
        else {
            return FinishedCall::nested(&journal, id);
        };
        let tool = Arc::from(tool);
        Some(match journal.calls.output(id) {
            Some(output) => FinishedCall::new(&tool, input, output, is_error),
            None => FinishedCall {
                tool,
                input: input.clone(),
                output: text.to_owned(),
                state: None,
                is_error,
            },
        })
    }
}

/// Every call in {messages}, newest first, as its id, tool and input.
fn tool_uses(messages: &[Message]) -> impl Iterator<Item = (&str, &str, &Value)> {
    messages
        .iter()
        .rev()
        .filter(|message| matches!(message.role, Role::Assistant))
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::ToolUse {
                id, name, input, ..
            } => Some((id.as_str(), name.as_str(), input)),
            _ => None,
        })
}

fn tool_result<'a>(messages: &'a [Message], wanted: &str) -> Option<(bool, &'a str)> {
    messages
        .iter()
        .rev()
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
    /// Leaves the body out, for a call that is shown on one line.
    pub header_only: bool,
}

/// The sessions a worker has open, and how their client draws tools.
#[derive(Default)]
pub(crate) struct ToolCalls {
    sessions: Vec<OpenSession>,
    output_lines: ToolOutputLines,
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
        let log = ToolCallLog::of(&root.manager().journal());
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

    /// `None` when no open session made the call, or it has not finished.
    pub(crate) fn restore_item(&self, request: &ToolBodyRequest) -> Option<RestoreItem> {
        let ToolBodyRequest {
            id,
            agent,
            clicks,
            theme,
            header_only,
        } = request;
        let (call, root) = self
            .sessions
            .iter()
            .filter(|session| agent.is_none_or(|agent| session.has(agent)))
            .find_map(|session| Some((session.find(*agent, id)?, &session.root)))?;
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
            state_target: Some(match agent {
                Some(agent) => root.manager().reference(*agent),
                None => root.clone(),
            }),
            header_only: *header_only,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use makima_agent::journal::JournalCommit;
    use makima_agent::test_util::MockBackend;
    use makima_agent::{AgentLimits, AgentManagerHandle, ToolDoneEvent, ToolStartEvent};
    use serde_json::json;

    use super::*;

    const SESSION: &str = "session";
    const CALL: &str = "t1";
    const TOOL: &str = "bash";
    const NOTE: &str = "3 matches";
    const RESTORE_OUTPUT: &str = "restored";
    const RESTORE_THEME_GEN: u64 = 7;

    fn request(agent: Option<AgentId>) -> ToolBodyRequest {
        ToolBodyRequest {
            id: CALL.into(),
            agent,
            clicks: Vec::new(),
            theme: RESTORE_THEME_GEN,
            header_only: false,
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
            call: CALL.into(),
            tool: TOOL.into(),
            summary: String::new(),
            render_header: None,
            annotation: None,
            input: None,
            raw_input: Some(json!({ "q": TOOL })),
            output: None,
            children: None,
        }))
    }

    fn done(output: ToolOutput) -> AgentEvent {
        AgentEvent::ToolDone(Box::new(ToolDoneEvent {
            output,
            is_error: false,
            ..ToolDoneEvent::failed(CALL, TOOL, "")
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
        let journal = calls.sessions[0].root.manager().journal().projection();
        log.record(&start(), &journal);
        assert!(
            calls.restore_item(&request(None)).is_none(),
            "still running"
        );
        log.record(&done(ToolOutput::Plain(RESTORE_OUTPUT.into())), &journal);
        assert_restores(calls.restore_item(&request(None)).unwrap(), &root);
    }

    fn commit(root: &AgentRef, messages: Vec<Message>, compacted: bool) {
        let history = HistorySnapshot {
            compacted,
            ..HistorySnapshot::new(messages)
        };
        root.manager()
            .journal()
            .commit(JournalCommit {
                histories: BTreeMap::from([(root.id(), history)]),
                ..JournalCommit::default()
            })
            .unwrap();
    }

    /// The journal holds the same input, so the log lets go of its copy until
    /// a compaction takes the call out of the history.
    #[test]
    fn an_input_is_kept_only_while_the_journal_lacks_it() {
        let (calls, log, root) = opened(Vec::new());
        let journal = root.manager().journal();
        let settled = AgentEvent::ToolResultsSubmitted {
            message: Box::default(),
        };
        let held = || log.0.lock_unpoisoned().calls.contains_key(CALL);

        log.record(&start(), &journal.projection());
        let output = ToolOutput::Plain(RESTORE_OUTPUT.into());
        log.record(&done(output), &journal.projection());
        assert!(held(), "the running turn is not saved yet");

        commit(&root, history(), false);
        log.record(&settled, &journal.projection());
        assert!(!held(), "the journal has the call");
        assert_restores(calls.restore_item(&request(None)).unwrap(), &root);

        commit(&root, vec![Message::user("summary".into())], true);
        assert_restores(calls.restore_item(&request(None)).unwrap(), &root);
        assert!(held(), "the compaction dropped the call");
        log.record(&settled, &journal.projection());
        assert!(held(), "nothing else has it any more");
    }

    #[test]
    fn a_structured_output_is_drawn_for_whoever_does_not_draw_it_itself() {
        let (calls, log, _) = opened(Vec::new());
        let journal = calls.sessions[0].root.manager().journal().projection();
        log.record(&start(), &journal);
        let diff = ToolOutput::Diff {
            path: "/src/main.rs".into(),
            before: String::new(),
            after: String::new(),
            summary: String::new(),
        };
        log.record(&done(diff), &journal);
        for header_only in [true, false] {
            let request = ToolBodyRequest {
                header_only,
                ..request(None)
            };
            let item = calls.restore_item(&request).unwrap();
            assert_eq!(item.header_only, header_only);
        }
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

    /// A plugin that never answers costs only its own row.
    #[test]
    fn a_header_that_does_not_come_keeps_no_other_back() {
        let heading = |id: &str, text: HeaderFuture| Heading {
            id: id.to_owned(),
            text,
            annotation: Some(NOTE.to_owned()),
        };
        let pending = |fut| HeaderFuture::Pending {
            fallback: TOOL.to_owned(),
            fut,
        };
        let headings = vec![
            heading("hangs", pending(Box::pin(std::future::pending()))),
            heading(
                "comes",
                pending(Box::pin(async { HeaderResult::plain("ls".into()) })),
            ),
            heading(
                "is_there",
                HeaderFuture::Ready(HeaderResult::plain("pwd".into())),
            ),
        ];
        let headers = smol::block_on(write_headings(headings, false));
        let texts = headers.iter().map(|it| (&*it.id, &*it.text, it.is_late));
        let expected = [
            ("hangs", TOOL, true),
            ("comes", "ls", false),
            ("is_there", "pwd", false),
        ];
        assert_eq!(texts.collect::<Vec<_>>(), expected);
        let notes = headers.iter().filter_map(|it| it.annotation.as_deref());
        assert_eq!(notes.collect::<Vec<_>>(), [NOTE; 3]);
    }
}
