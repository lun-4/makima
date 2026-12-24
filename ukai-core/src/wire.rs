//! What the core reads and writes of the protocols, in small types of its own. The enums of
//! `makima-protocol` and `ukai-protocol` have a reader for everything that any client may meet, and
//! those readers would be most of the wasm. So only names, texts and plain structs to write come from
//! there, and what is read is declared here, for the own reader, [`ukai_json`]. Whatever is
//! here has a test that the protocol's type is read or written the same.

use std::{borrow::Cow, collections::BTreeMap};

use serde::Serialize;
use ukai_json::{FromJson, RawRef, Read, Reader, from_str, record, tagged};

use crate::{stored::SignedEntry, values::Raw};

pub(crate) const LIST_NODES: &str = "_ukai/nodes/list";

record! {
    /// Of `makima_protocol::rpc::RpcError`.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Failure {
        pub(crate) code: i64,
        pub(crate) message: String,
        #[allow(dead_code, reason = "the form for a new thread will read it")]
        pub(crate) data: Option<Raw>,
    }
}

impl Failure {
    /// No daemon said it.
    pub(crate) fn here(message: &str) -> Self {
        const NO_CODE: i64 = 0;
        Self {
            code: NO_CODE,
            message: message.to_owned(),
            data: None,
        }
    }
}

record! {
    /// Of `ukai_protocol::Welcome`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Welcome {
        pub(crate) node: String,
        pub(crate) device_token: Option<String>,
    }
}

record! {
    /// Of `ukai_protocol::NodeInfo`.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Node {
        pub(crate) id: String,
        pub(crate) name: String,
        pub(crate) is_online = "online": bool,
        /// The daemon that answers.
        pub(crate) is_this = "this": bool,
        /// It shows threads and runs none. Machines from before there were any do not say it.
        pub(crate) is_client = "client_only": bool = default,
    }
}

tagged! {
    /// Of `ukai_protocol::Event`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum News by "type" {
        "directory_changed" => DirectoryChanged,
    }
}

// Of `Peer` in `ukai-daemon/src/mesh.rs`, for `peer.rs`.

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum PeerHeard by "type" {
        "hello" => Hello { version: u32, name: String },
        "welcome" => Welcome,
        "refused" => Refused { reason: String },
        "digest" => Digest,
        "entries" => Entries { entries: Vec<SignedEntry> },
    }
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum PeerSaid<'a> {
    Hello {
        version: u32,
        name: &'a str,
        secret: Option<&'a str>,
        contracts: BTreeMap<String, ()>,
        client_only: bool,
    },
    Welcome {},
    Digest {
        digest: [(); 0],
    },
    Entries {
        entries: Vec<SignedEntry>,
    },
}

record! {
    /// What decides between two of `ukai_directory::Entry`. The rest may be newer than this client.
    pub(crate) struct EntryHead<'a> {
        pub(crate) key: RawRef<'a>,
        pub(crate) author: Cow<'a, str>,
        pub(crate) stamp: Stamp,
    }
}

record! {
    #[derive(Eq, Ord, PartialEq, PartialOrd)]
    pub(crate) struct Stamp {
        pub(crate) wall_ms: u64,
        pub(crate) counter: u64,
    }
}

// Of a worker, for the files in `thread/`.

/// Something that may have any shape. What cannot be read costs only itself.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Maybe<T>(pub(crate) Option<T>);

impl<T> Default for Maybe<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<'json, T: FromJson<'json>> FromJson<'json> for Maybe<T> {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        let raw = RawRef::<'json>::read(reader)?;
        Ok(Self(from_str(raw.text()).ok()))
    }
}

record! {
    /// Of `makima_protocol::subscribe::JournalEvent`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Entry {
        pub(crate) ord: Option<u64>,
        pub(crate) is_live = "live": bool = default,
        pub(crate) record: Maybe<Record>,
    }
}

tagged! {
    /// Of `makima_storage::sessions::SessionRecord`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Record by "t" {
        "group" => Group { records: Vec<Maybe<Record>> },
        "agent" => Agent { agent = "d": AgentRecord },
        // Only in the journals of old makimas one of them is missing.
        "msg" => Message { id: Option<String>, agent: Option<String>, message = "d": Message },
        "input" => Input { state = "d": InputRecord, messages: Vec<(String, Message)> },
        "compaction" => Compaction { agent: String, ids: Vec<String> = default },
        "fork" => Fork { agent: String, target: Option<String>, note_id: String },
        "post" => Post { posted = "d": Posted },
        "state" => State { state = "d": StateRecord },
        "out" => Out { call = "id": String },
        "title" => Title { title: String },
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct AgentRecord {
        pub(crate) id: String,
        pub(crate) parent: Option<String>,
        pub(crate) label: Option<String>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct InputRecord {
        pub(crate) agent: Option<String>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Message {
        pub(crate) role: String,
        pub(crate) content: Vec<Block>,
        pub(crate) display_text: Option<String>,
        pub(crate) kind: Option<String>,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Block by "type" {
        "text" => Text { text: String },
        "thinking" => Thinking { text = "thinking": String },
        "tool_use" => Call { id: String, name: String, input: Raw = default },
        "tool_result" => Outcome {
            call = "tool_use_id": String,
            content: String,
            is_error: bool = default,
        },
        "image" => Picture { source: Picture },
    }
}

record! {
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Picture {
        pub(crate) media_type: String,
        pub(crate) data: String,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Posted {
        pub(crate) agent: Option<String>,
        pub(crate) post: Post,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Post {
        pub(crate) text: String,
        pub(crate) level: Option<String>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct StateRecord {
        pub(crate) agent: Option<String>,
        pub(crate) change: Change,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Change by "kind" {
        "turn" => Turn { result: TurnResult },
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct TurnResult {
        pub(crate) outcome: TurnOutcome,
    }
}

record! {
    /// The same in the journal and in a `SessionEvent`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct TurnOutcome {
        /// Only of a turn that failed.
        pub(crate) failure: Option<TurnFailure>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct TurnFailure {
        pub(crate) user_message: String,
    }
}

impl TurnOutcome {
    pub(crate) fn reason(&self) -> Option<&str> {
        let failure = self.failure.as_ref();
        failure.map(|failure| failure.user_message.as_str())
    }
}

record! {
    /// Of `makima_protocol::event::SessionEventParams`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Happened {
        pub(crate) event: Happening,
        pub(crate) work: Option<Work>,
        pub(crate) subagent: Option<SubagentEntry>,
    }
}

impl Happened {
    /// Who did it. Without a name it was the main agent.
    #[allow(dead_code, reason = "`thread/mod.rs` is not built yet")]
    pub(crate) fn agent(&self) -> Option<&str> {
        let subagent = self.subagent.as_ref().and_then(|entry| {
            let described = entry.described.as_ref().map(|it| &it.agent);
            described.or(entry.known.as_ref())
        });
        let agent = subagent.or(self.work.as_ref().map(|work| &work.agent));
        agent.map(String::as_str)
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Work {
        pub(crate) agent: String,
        pub(crate) presentation: u64,
    }
}

record! {
    /// It has one of both.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct SubagentEntry {
        pub(crate) described = "new": Option<Subagent>,
        pub(crate) known: Option<String>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Subagent {
        pub(crate) agent: String,
        pub(crate) name: String,
    }
}

tagged! {
    /// Of `makima_protocol::event::SessionEvent`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Happening by "type" {
        "text_delta" => Text { text: String },
        "thinking_delta" => Thinking { text: String },
        "tool_pending" => CallComing { id: String, name: String },
        "tool_start" => CallStarted { id: String, summary: String, annotation: Option<String> },
        "tool_output" => CallPrinted { id: String, content: String },
        "live_tool_buf" => CallShows { id: String, buffer: Buffer },
        "tool_snapshot" => CallDrawn { id: String, snapshot: Buffer },
        "tool_done" => CallDone {
            id: String,
            is_error: bool,
            annotation: Option<String>,
            run: Option<ToolRun>,
        },
        "background_done" => JobDone {
            id: String,
            is_error: bool,
            annotation: Option<String>,
            run: Option<ToolRun>,
        },
        "background_lost" => JobLost { id: String, reason: String },
        "turn_complete" => AnswerDone,
        "turn_outcome" => TurnDone { outcome: TurnOutcome },
        "compaction_started" => Compacting,
        "compaction_done" => Compacted { status: String, error: Option<String> },
        "retry" => Retry { attempt: u32, message: String },
        "control_error" => Refused { message: String },
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct ToolRun {
        pub(crate) duration_us: u64,
    }
}

/// Of `makima_protocol::buffer::Line`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Line {
    pub(crate) text: String,
    pub(crate) styled: Raw,
}

record! {
    struct Spans<'a> {
        spans: Vec<Span<'a>>,
    }
}

record! {
    struct Span<'a> {
        text: Cow<'a, str>,
    }
}

impl<'json> FromJson<'json> for Line {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        let raw = RawRef::<'json>::read(reader)?;
        let Spans { spans } = from_str(raw.text())?;
        Ok(Self {
            text: spans.into_iter().map(|span| span.text).collect(),
            styled: raw.into(),
        })
    }
}

record! {
    /// Of `makima_protocol::buffer::BufferSnapshot`.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Buffer {
        pub(crate) version: u64,
        pub(crate) lines: Vec<Line>,
    }
}

record! {
    /// Of `makima_protocol::tool::ToolBufUpdate`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct BufferNews {
        pub(crate) id: String,
        pub(crate) agent: Option<String>,
        pub(crate) part: String,
        pub(crate) update: BufferUpdate,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum BufferUpdate by "type" {
        "snapshot" => Snapshot { version: u64, lines: Vec<Line> },
        "diff" => Diff { base: u64, version: u64, splices: Vec<Splice> },
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Splice {
        pub(crate) start: u32,
        pub(crate) delete: u32,
        pub(crate) insert: Vec<Line>,
    }
}

record! {
    /// Of `makima_protocol::tool::ToolHeaders`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Headers {
        pub(crate) headers: Vec<Header>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Header {
        pub(crate) id: String,
        pub(crate) text: String,
        pub(crate) annotation: Option<String>,
    }
}

record! {
    /// Of `makima_protocol::tool::ToolBody`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Body {
        pub(crate) body: Option<Buffer>,
    }
}

record! {
    /// Of `makima_protocol::ask::AnswerKey`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct AnswerKey {
        pub(crate) agent_id: String,
        pub(crate) ask_id: String,
    }
}

record! {
    /// Of `makima_protocol::acp::PermissionParams`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct PermissionAsk {
        pub(crate) call = "toolCall": PermissionCall,
        pub(crate) meta = "_meta": PermissionMeta,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct PermissionCall {
        pub(crate) title: String,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct PermissionMeta {
        pub(crate) ask: AnswerKey,
        pub(crate) tool: String,
        pub(crate) scopes: Vec<String>,
        pub(crate) subagent: Option<Subagent>,
    }
}

record! {
    /// Of `makima_protocol::ask::QuestionParams`. A plugin may have written the questions, so
    /// nothing about their shape is sure.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct QuestionAsk {
        pub(crate) ask: AnswerKey,
        pub(crate) subagent: Option<Subagent>,
        pub(crate) questions: Maybe<Vec<Maybe<Asked>>> = default,
    }
}

record! {
    #[derive(Debug, Default, Eq, PartialEq)]
    pub(crate) struct Asked {
        pub(crate) question: Maybe<String> = default,
        pub(crate) multi_select = "multiSelect": Maybe<bool> = default,
        pub(crate) multiple: Maybe<bool> = default,
        pub(crate) options: Maybe<Vec<Maybe<AskedOption>>> = default,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct AskedOption {
        pub(crate) label: String,
        pub(crate) description: Maybe<String> = default,
    }
}

record! {
    /// Of `makima_protocol::ask::AuthRequiredParams`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct LoginAsk {
        pub(crate) ask: AnswerKey,
        pub(crate) subagent: Option<Subagent>,
    }
}

record! {
    /// Of `makima_protocol::ask::Answered`, and of `Withdrawn`, which names no client.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct AskOver {
        pub(crate) ask: AnswerKey,
        pub(crate) client: Option<String>,
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use makima_protocol::{
        acp::{PermissionParams, PermissionToolCall},
        ask::{self, Answered, AuthRequiredParams},
        buffer::{self, BufferDiff, BufferSnapshot, Span, Style},
        event::{
            self, CompactionStatus, SessionEvent, SessionEventParams, ToolFinished, ToolStarted,
            WorkKind,
        },
        rpc::RpcError,
        subscribe::JournalEvent,
        tool::{ToolBody, ToolBufUpdate, ToolHeader, ToolHeaders, ToolPart},
    };
    use serde::Serialize;
    use serde_json::{json, to_string, to_value};
    use test_case::test_case;
    use ukai_protocol::{Event, NodeInfo, PROTOCOL_VERSION, REFUSED_CODE, Request};

    use super::*;

    const MESSAGE: &str = "a \"reason\"\n";
    const NODE: &str = "c1fd";
    const NAME: &str = "déjà 😀";
    const TOKEN: &str = "a token";
    const NODE_IS_MISSING: &str = "the field `node` is missing in what ends at byte 22";

    #[test]
    fn methods_are_those_of_the_protocol() {
        let request = json!({ "method": LIST_NODES, "params": {} });
        assert_eq!(to_value(Request::ListNodes {}).unwrap(), request);
    }

    fn assert_read<T>(written: &impl Serialize, expected: T)
    where
        T: for<'json> FromJson<'json> + Debug + PartialEq,
    {
        assert_eq!(from_str(&to_string(written).unwrap()), Ok(expected));
    }

    #[test_case(None ; "without_data")]
    #[test_case(Some(json!({ "code": 0 })) ; "with_data")]
    fn a_failure_is_read_as_written(data: Option<serde_json::Value>) {
        let mut error = RpcError::new(REFUSED_CODE, MESSAGE);
        error.data = data;
        let written = error.data.as_ref().map(|data| to_string(data).unwrap());
        let expected = Failure {
            code: REFUSED_CODE,
            message: MESSAGE.to_owned(),
            data: written.map(|data| from_str(&data).unwrap()),
        };
        assert_read(&error, expected);
    }

    #[test_case(None ; "without_a_token")]
    #[test_case(Some(TOKEN.to_owned()) ; "with_a_token")]
    fn a_welcome_is_read_as_written(device_token: Option<String>) {
        let written = ukai_protocol::Welcome {
            protocol_version: PROTOCOL_VERSION,
            makima_version: String::new(),
            node: NODE.to_owned(),
            device_token: device_token.clone(),
        };
        let expected = Welcome {
            node: NODE.to_owned(),
            device_token,
        };
        assert_read(&written, expected);
    }

    #[test]
    fn a_welcome_without_its_node_is_refused() {
        let error = from_str::<Welcome>(r#"{"protocol_version":1}"#).unwrap_err();
        assert_eq!(error.to_string(), NODE_IS_MISSING);
    }

    #[test]
    fn an_older_machine_says_nothing_of_clients() {
        let written = json!({ "id": NODE, "name": NAME, "online": true, "this": true });
        let expected = Node {
            id: NODE.to_owned(),
            name: NAME.to_owned(),
            is_online: true,
            is_this: true,
            is_client: false,
        };
        assert_read(&written, expected);
    }

    #[test_case(true, false, false ; "online")]
    #[test_case(false, true, false ; "this")]
    #[test_case(false, false, true ; "a_client")]
    fn nodes_are_read_as_written(is_online: bool, is_this: bool, is_client: bool) {
        let written = NodeInfo {
            id: NODE.to_owned(),
            name: NAME.to_owned(),
            online: is_online,
            this: is_this,
            client_only: is_client,
        };
        let expected = Node {
            id: NODE.to_owned(),
            name: NAME.to_owned(),
            is_online,
            is_this,
            is_client,
        };
        assert_read(&[written], vec![expected]);
    }

    #[test_case(json!({ "type": "welcome", "device_token": TOKEN }), PeerHeard::Welcome ; "a_welcome")]
    #[test_case(json!({ "type": "digest", "digest": [[{ "kind": "node" }, NODE, {}]] }), PeerHeard::Digest ; "a_digest")]
    #[test_case(json!({ "type": NAME, "digest": [] }), PeerHeard::Unknown ; "something_new")]
    fn a_machine_is_understood(said: serde_json::Value, expected: PeerHeard) {
        assert_read(&said, expected);
    }

    #[test_case(Event::DirectoryChanged, News::DirectoryChanged ; "known")]
    #[test_case(Event::ThreadsChanged, News::Unknown ; "unknown")]
    fn news_are_read_as_written(written: Event, expected: News) {
        assert_read(&written, expected);
    }

    const AGENT: &str = "CiM7WjYTqWDzhkpJRaNin";
    const CALL: &str = "call_1";

    fn styled_line() -> buffer::Line {
        let spans = [("a", Style::Named("dim".to_owned())), ("é", Style::Default)];
        let spans = spans.map(|(text, style)| Span {
            text: text.to_owned(),
            style,
        });
        buffer::Line {
            spans: spans.into(),
        }
    }

    fn line() -> Line {
        let written = to_string(&styled_line()).unwrap();
        Line {
            text: "aé".to_owned(),
            styled: from_str(&written).unwrap(),
        }
    }

    fn snapshot() -> BufferSnapshot {
        BufferSnapshot {
            version: 3,
            lines: vec![styled_line().into()],
        }
    }

    fn finished() -> ToolFinished {
        ToolFinished {
            id: CALL.to_owned(),
            tool: NAME.to_owned(),
            output: json!({ "Plain": { "text": "" } }),
            is_error: true,
            annotation: Some(MESSAGE.to_owned()),
            written_path: None,
            run: Some(event::ToolRun {
                input: json!({}),
                duration_us: 7,
            }),
        }
    }

    fn started() -> ToolStarted {
        ToolStarted {
            id: CALL.to_owned(),
            tool: NAME.to_owned(),
            summary: MESSAGE.to_owned(),
            header: None,
            annotation: None,
            input: None,
            raw_input: None,
            output: None,
        }
    }

    fn buffer() -> Buffer {
        Buffer {
            version: 3,
            lines: vec![line()],
        }
    }

    #[test_case(SessionEvent::TextDelta { text: NAME.to_owned() }, Happening::Text { text: NAME.to_owned() } ; "text")]
    #[test_case(SessionEvent::ThinkingDelta { text: NAME.to_owned() }, Happening::Thinking { text: NAME.to_owned() } ; "thinking")]
    #[test_case(SessionEvent::ToolPending { id: CALL.to_owned(), name: NAME.to_owned() }, Happening::CallComing { id: CALL.to_owned(), name: NAME.to_owned() } ; "a_call_that_comes")]
    #[test_case(SessionEvent::ToolStart(started()), Happening::CallStarted { id: CALL.to_owned(), summary: MESSAGE.to_owned(), annotation: None } ; "a_call_that_starts")]
    #[test_case(SessionEvent::ToolOutput { id: CALL.to_owned(), content: NAME.to_owned() }, Happening::CallPrinted { id: CALL.to_owned(), content: NAME.to_owned() } ; "output")]
    #[test_case(SessionEvent::LiveToolBuf { id: CALL.to_owned(), buffer: snapshot() }, Happening::CallShows { id: CALL.to_owned(), buffer: buffer() } ; "a_buffer")]
    #[test_case(SessionEvent::ToolSnapshot { id: CALL.to_owned(), snapshot: snapshot(), theme: None }, Happening::CallDrawn { id: CALL.to_owned(), snapshot: buffer() } ; "a_body")]
    #[test_case(SessionEvent::ToolDone(finished()), Happening::CallDone { id: CALL.to_owned(), is_error: true, annotation: Some(MESSAGE.to_owned()), run: Some(ToolRun { duration_us: 7 }) } ; "a_call_that_ends")]
    #[test_case(SessionEvent::BackgroundDone(finished()), Happening::JobDone { id: CALL.to_owned(), is_error: true, annotation: Some(MESSAGE.to_owned()), run: Some(ToolRun { duration_us: 7 }) } ; "a_job_that_ends")]
    #[test_case(SessionEvent::BackgroundLost { id: CALL.to_owned(), tool: NAME.to_owned(), reason: MESSAGE.to_owned() }, Happening::JobLost { id: CALL.to_owned(), reason: MESSAGE.to_owned() } ; "a_job_that_is_lost")]
    #[test_case(SessionEvent::CompactionStarted { strategy: NAME.to_owned(), context_size: 1, context_window: 2 }, Happening::Compacting ; "a_compaction")]
    #[test_case(SessionEvent::CompactionDone { status: CompactionStatus::Failed, context_size: None, summary: None, error: Some(MESSAGE.to_owned()), cost: None, reported: true }, Happening::Compacted { status: "failed".to_owned(), error: Some(MESSAGE.to_owned()) } ; "a_compaction_that_ends")]
    #[test_case(SessionEvent::Retry { attempt: 2, message: MESSAGE.to_owned(), delay_ms: 1 }, Happening::Retry { attempt: 2, message: MESSAGE.to_owned() } ; "a_retry")]
    #[test_case(SessionEvent::ControlError { message: MESSAGE.to_owned() }, Happening::Refused { message: MESSAGE.to_owned() } ; "a_refusal")]
    #[test_case(SessionEvent::QueueSettled, Happening::Unknown ; "nothing_to_show")]
    fn events_are_read_as_written(event: SessionEvent, expected: Happening) {
        let written = SessionEventParams {
            session_id: String::new(),
            event,
            work: Some(event::Work {
                agent: AGENT.parse().unwrap(),
                kind: WorkKind::Control { operation: 1 },
                presentation: 5,
            }),
            subagent: Some(event::SubagentEntry::Known(AGENT.parse().unwrap())),
        };
        let expected = Happened {
            event: expected,
            work: Some(Work {
                agent: AGENT.to_owned(),
                presentation: 5,
            }),
            subagent: Some(SubagentEntry {
                described: None,
                known: Some(AGENT.to_owned()),
            }),
        };
        assert_read(&written, expected);
    }

    #[test]
    fn changes_of_a_buffer_are_read_as_written() {
        let splice = buffer::Splice {
            start: 1,
            delete: 2,
            insert: vec![styled_line().into()],
        };
        let written = ToolBufUpdate {
            session_id: String::new(),
            id: CALL.to_owned(),
            agent: AGENT.parse().ok(),
            part: ToolPart::Body,
            update: buffer::BufferUpdate::Diff(BufferDiff {
                base: 3,
                version: 4,
                splices: vec![splice],
            }),
        };
        let splice = Splice {
            start: 1,
            delete: 2,
            insert: vec![line()],
        };
        let expected = BufferNews {
            id: CALL.to_owned(),
            agent: Some(AGENT.to_owned()),
            part: "body".to_owned(),
            update: BufferUpdate::Diff {
                base: 3,
                version: 4,
                splices: vec![splice],
            },
        };
        assert_read(&written, expected);
    }

    fn key() -> ask::AnswerKey {
        ask::AnswerKey {
            agent_id: AGENT.parse().unwrap(),
            ask_id: AGENT.parse().unwrap(),
        }
    }

    fn read_key() -> AnswerKey {
        AnswerKey {
            agent_id: AGENT.to_owned(),
            ask_id: AGENT.to_owned(),
        }
    }

    fn subagent() -> event::Subagent {
        event::Subagent {
            agent: AGENT.parse().unwrap(),
            parent: None,
            tool_call: CALL.to_owned(),
            name: NAME.to_owned(),
            prompt: None,
            model: None,
            settings: None,
        }
    }

    fn read_subagent() -> Subagent {
        Subagent {
            agent: AGENT.to_owned(),
            name: NAME.to_owned(),
        }
    }

    #[test]
    fn asks_are_read_as_written() {
        let written = PermissionParams {
            session_id: String::new(),
            tool_call: PermissionToolCall {
                tool_call_id: CALL.to_owned(),
                title: MESSAGE.to_owned(),
            },
            options: Vec::new(),
            meta: ask::PermissionMeta {
                ask: key(),
                tool: NAME.to_owned(),
                scopes: vec![MESSAGE.to_owned()],
                subagent: Some(Box::new(subagent())),
            },
        };
        let expected = PermissionAsk {
            call: PermissionCall {
                title: MESSAGE.to_owned(),
            },
            meta: PermissionMeta {
                ask: read_key(),
                tool: NAME.to_owned(),
                scopes: vec![MESSAGE.to_owned()],
                subagent: Some(read_subagent()),
            },
        };
        assert_read(&written, expected);
        let written = AuthRequiredParams {
            session_id: String::new(),
            ask: key(),
            subagent: Some(Box::new(subagent())),
        };
        let expected = LoginAsk {
            ask: read_key(),
            subagent: Some(read_subagent()),
        };
        assert_read(&written, expected);
        let written = Answered {
            session_id: String::new(),
            ask: key(),
            client: NAME.to_owned(),
        };
        let expected = AskOver {
            ask: read_key(),
            client: Some(NAME.to_owned()),
        };
        assert_read(&written, expected);
    }

    #[test]
    fn a_subagent_is_known_by_its_first_event() {
        let written = event::SubagentEntry::New(Box::new(subagent()));
        let expected = SubagentEntry {
            described: Some(read_subagent()),
            known: None,
        };
        assert_read(&written, expected);
    }

    #[test]
    fn headers_and_bodies_are_read_as_written() {
        let header = ToolHeader {
            id: CALL.to_owned(),
            text: NAME.to_owned(),
            annotation: Some(MESSAGE.to_owned()),
        };
        let expected = Header {
            id: CALL.to_owned(),
            text: NAME.to_owned(),
            annotation: Some(MESSAGE.to_owned()),
        };
        let written = ToolHeaders {
            headers: vec![header],
        };
        let headers = vec![expected];
        assert_read(&written, Headers { headers });
        let written = ToolBody {
            body: Some(snapshot()),
            header: None,
            agent: None,
        };
        let body = Some(buffer());
        assert_read(&written, Body { body });
    }

    #[test_case(None, true ; "live")]
    #[test_case(Some(7), false ; "in_a_replay")]
    fn an_entry_of_a_journal_is_read_as_written(ord: Option<u64>, live: bool) {
        let written = JournalEvent {
            session_id: String::new(),
            ord,
            live,
            record: json!({ "t": "title", "title": NAME }),
        };
        let title = NAME.to_owned();
        let expected = Entry {
            ord,
            is_live: live,
            record: Maybe(Some(Record::Title { title })),
        };
        assert_read(&written, expected);
    }
}
