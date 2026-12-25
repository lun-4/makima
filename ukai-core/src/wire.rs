//! What the core reads and writes of the protocols, in small types of its own. The enums of
//! `makima-protocol` and `ukai-protocol` have a reader for everything that any client may meet, and
//! those readers would be most of the wasm. So only names, texts and plain structs to write come from
//! there, and what is read is declared here, for the own reader, [`ukai_json`]. Whatever is
//! here has a test that the protocol's type is read or written the same.

use makima_domain::{ThinkingConfig, ThinkingLevels};
use std::{borrow::Cow, collections::BTreeMap, ops::Range};

use serde::Serialize;
use ukai_json::{FromJson, RawRef, Read, Reader, from_str, record, tagged};
use ukai_protocol::{Message as RouteMessage, NewThread};

use crate::{
    stored::SignedEntry,
    time::Time,
    values::Raw,
    view::{Model, Placement, Project, ProjectCopy, Thread, ThreadState},
};

pub(crate) const LIST_NODES: &str = "_ukai/nodes/list";

record! {
    /// Of `makima_protocol::rpc::RpcError`.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Failure {
        pub(crate) code: i64,
        pub(crate) message: String,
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
        /// Why it counts as offline, if it is connected.
        pub(crate) problem: Option<String> = default,
    }
}

tagged! {
    /// Of `ukai_protocol::Event`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum News by "type" {
        "directory_changed" => DirectoryChanged,
        "threads_changed" => ThreadsChanged,
        "restart_needed" => RestartNeeded { message: String },
        "push" => Push { title: String, body: Option<String>, thread: Option<Started> },
        "transfer" => Transfer { project: String, machine: String, state: CopyState },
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

// Of `ukai_protocol`, for the lists, the form for a new thread and the revocation.

pub(crate) const LIST_PROJECTS: &str = "_ukai/projects/list";
pub(crate) const LIST_THREADS: &str = "_ukai/threads/list";
pub(crate) const LIST_MODELS: &str = "_ukai/models/list";
pub(crate) const PLAN_COPY: &str = "_ukai/transfer/plan";
pub(crate) const ROUTE: &str = "_ukai/threads/route";
pub(crate) const START: &str = "_ukai/threads/start";
pub(crate) const IMPACT_OF: &str = "_ukai/nodes/impact";
pub(crate) const REVOKE: &str = "_ukai/nodes/revoke";
/// Of `Placement`.
pub(crate) const WILL_COPY: &str = "will_copy";
/// Of `Ask`.
const PERMISSION: &str = "permission";

record! {
    pub(crate) struct Folder {
        machine: String,
        path: String,
    }
}

record! {
    pub(crate) struct CopyInfo {
        place: Folder,
        copied_at_ms: u64,
        from: String,
        created_by_ukai: bool,
    }
}

impl From<CopyInfo> for ProjectCopy {
    fn from(copy: CopyInfo) -> Self {
        Self {
            machine: copy.place.machine,
            path: copy.place.path,
            from: copy.from,
            copied_at: Time(copy.copied_at_ms),
            is_made_by_ukai: copy.created_by_ukai,
        }
    }
}

record! {
    pub(crate) struct ProjectInfo {
        id: String,
        name: String,
        primary: Folder,
        copies: Vec<CopyInfo>,
        missing: Vec<String> = default,
    }
}

impl From<ProjectInfo> for Project {
    fn from(project: ProjectInfo) -> Self {
        Self {
            id: project.id,
            name: project.name,
            machine: project.primary.machine,
            path: project.primary.path,
            copies: project.copies.into_iter().map(Into::into).collect(),
            copying: Vec::new(),
            missing: project.missing,
        }
    }
}

tagged! {
    pub(crate) enum StateInfo by "state" {
        "copying" => Copying { bytes: u64, total: u64 },
        "resting" => Resting,
        "idle" => Idle,
        "working" => Working,
        "waiting" => Waiting { on: String },
        "failed" => Failed { reason: String },
    }
}

record! {
    pub(crate) struct ThreadInfo {
        id: String,
        machine: String,
        project: Option<String>,
        cwd: String,
        title: String,
        /// In seconds.
        updated_at: u64,
        state: StateInfo,
        jobs: u64 = default,
        online: bool,
        folder_missing: bool = default,
    }
}

impl From<ThreadInfo> for Thread {
    fn from(thread: ThreadInfo) -> Self {
        const SECOND_MS: u64 = 1_000;
        Self {
            id: thread.id,
            machine: thread.machine,
            project: thread.project,
            title: thread.title,
            cwd: thread.cwd,
            updated_at: Time(thread.updated_at.saturating_mul(SECOND_MS)),
            state: match thread.state {
                StateInfo::Copying { bytes, total } => ThreadState::Copying { bytes, total },
                StateInfo::Resting => ThreadState::Resting,
                // Whatever a newer machine calls it, nobody has to do anything about it.
                StateInfo::Idle | StateInfo::Unknown => ThreadState::Idle,
                StateInfo::Working => ThreadState::Working,
                StateInfo::Waiting { on } if on == PERMISSION => ThreadState::WaitsForPermission,
                StateInfo::Waiting { .. } => ThreadState::WaitsForAnswer,
                StateInfo::Failed { reason } => ThreadState::Failed { reason },
            },
            is_online: thread.online,
            is_read_only: thread.folder_missing,
            jobs: thread.jobs,
        }
    }
}

tagged! {
    /// Of `TransferState`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum CopyState by "state" {
        "copying" => Copying { bytes: u64, total: u64 },
        "copied" => Copied,
        "failed" => Failed { message: String },
    }
}

record! {
    /// Of `StartedThread`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Started {
        pub(crate) thread: String,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Route {
        pub(crate) text: String,
        pub(crate) project: Option<String>,
        pub(crate) machine: String,
        pub(crate) is_machine_chosen = "machine_chosen": bool,
        pub(crate) warning: Option<String>,
        pub(crate) machines: Vec<Target>,
    }
}

record! {
    /// Of `MachineChoice`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Target {
        pub(crate) machine: String,
        pub(crate) name: String,
        pub(crate) place: String,
    }
}

impl Target {
    /// `bytes` is what a copy takes, if that is known.
    pub(crate) fn placement(&self, bytes: Option<u64>) -> Placement {
        match self.place.as_str() {
            "primary" => Placement::Primary,
            "has_copy" => Placement::HasCopy,
            WILL_COPY => Placement::WillCopy { bytes },
            "offline" => Placement::Offline,
            // Also what only a newer daemon knows: there is nothing to say about it.
            _ => Placement::Scratch,
        }
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct CopyPlan {
        pub(crate) from: String,
        pub(crate) files: u64,
        pub(crate) bytes: u64,
        pub(crate) warnings: Vec<String>,
        pub(crate) confirm: Option<String>,
    }
}

record! {
    pub(crate) struct ModelInfo {
        id: String,
        provider: String,
    }
}

impl From<ModelInfo> for Model {
    fn from(ModelInfo { id, provider }: ModelInfo) -> Self {
        Self { id, provider }
    }
}

record! {
    /// Of `RevocationImpact`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Impact {
        pub(crate) introduced: Vec<String>,
        pub(crate) revoked: Vec<String>,
    }
}

#[derive(Serialize)]
pub(crate) struct RouteOf<'a> {
    pub(crate) message: &'a RouteMessage,
}

#[derive(Serialize)]
pub(crate) struct StartOf<'a> {
    pub(crate) thread: &'a NewThread,
}

#[derive(Serialize)]
pub(crate) struct PlanOf<'a> {
    pub(crate) project: &'a str,
    pub(crate) to: &'a str,
    pub(crate) from: Option<&'a str>,
}

#[derive(Serialize)]
pub(crate) struct ModelsOf<'a> {
    pub(crate) machine: Option<&'a str>,
    pub(crate) refresh: bool,
}

/// For [`IMPACT_OF`] and [`REVOKE`].
#[derive(Serialize)]
pub(crate) struct RevocationOf<'a> {
    pub(crate) node: &'a str,
    pub(crate) keep_nodes: Vec<String>,
    pub(crate) decline_revocations: Vec<String>,
}
// Of a worker, for the files in `thread/`.

/// Something that may have any shape. What cannot be read costs only itself.
#[derive(Clone, Debug, Eq, PartialEq)]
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
        "compaction" => Compaction {
            agent: String,
            ids: Vec<String> = default,
            messages: Vec<Message> = default,
        },
        "fork" => Fork { agent: String, target: Option<String>, note_id: String },
        "post" => Post { posted = "d": Posted },
        "state" => State { state = "d": StateRecord },
        // Of a makima from before calls had records of their own.
        "out" => Out { call = "id": String },
        "call" => Call { id: String, op = "d": CallOp },
        "usage" => Usage { models = "usage_by_model": Vec<ModelSpent> = default },
        "meta" => Meta {
            context_size: Option<u32>,
            models = "usage_by_model": Vec<ModelSpent> = default,
        },
        "title" => Title { title: String },
    }
}

tagged! {
    /// Of `makima_storage::calls::CallOp`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum CallOp by "op" {
        "opened" => Opened {
            parent: Option<String>,
            tool: String,
            summary: String = default,
        },
        "ended" => Ended { is_error: bool = default },
    }
}

tagged! {
    /// The same records, for who wants the messages as they are.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Told by "t" {
        "group" => Group { records: Vec<Maybe<Told>> },
        "agent" => Agent { agent = "d": AgentRecord },
        "msg" => Message { id: Option<String>, agent: Option<String>, message = "d": Raw },
        "input" => Input { state = "d": InputRecord, messages: Vec<(String, Raw)> },
        "compaction" => Compaction {
            agent: String,
            ids: Vec<String> = default,
            messages: Vec<Raw>,
        },
        "fork" => Fork {
            agent: String,
            target: Option<String>,
            note_id: String,
            note: String,
        },
        "post" => Post { posted = "d": Posted },
        "title" => Title { title: String },
        "usage" => Usage {
            total = "token_usage": TokensUsed,
            models = "usage_by_model": Vec<ModelSpent> = default,
        },
        "meta" => Meta {
            total = "token_usage": TokensUsed,
            models = "usage_by_model": Vec<ModelSpent> = default,
        },
    }
}

record! {
    #[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
    pub(crate) struct TokensUsed {
        pub(crate) input = "input_tokens": u64 = default,
        pub(crate) output = "output_tokens": u64 = default,
        pub(crate) cache_creation = "cache_creation_input_tokens": u64 = default,
        pub(crate) cache_read = "cache_read_input_tokens": u64 = default,
    }
}

record! {
    /// Of `makima_domain::StoredTokenUsage`, with its model.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct ModelSpent {
        pub(crate) provider: String,
        pub(crate) id: String,
        pub(crate) input: u64 = default,
        pub(crate) output: u64 = default,
        pub(crate) cache_creation: u64 = default,
        pub(crate) cache_read: u64 = default,
        /// A number.
        cost: Option<Raw>,
    }
}

impl ModelSpent {
    /// Absent if nobody knows the price.
    pub(crate) fn cost(&self) -> Option<f64> {
        self.cost.as_ref()?.text().parse().ok()
    }
}

pub(crate) fn cost_of(models: &[ModelSpent]) -> Option<f64> {
    let costs = models.iter().filter_map(ModelSpent::cost);
    costs.reduce(|sum, cost| sum + cost)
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
        pub(crate) generation: u64 = default,
        pub(crate) change: Change,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Change by "kind" {
        "turn" => Turn { result: TurnResult },
        "admitted" => Admitted { turn: String },
        "turn_input" => TurnInput {
            turn: String,
            input: Option<Raw>,
            promoted: Option<String>,
            preambles: Vec<String> = default,
        },
        "config" => Config {
            model: ModelName,
            thinking: Option<Thinking>,
            is_fast = "fast": bool,
            mode: ModeName,
        },
        "background_call" => Job {
            id: String,
            call: Option<JobCall>,
            result: Option<JobResult>,
        },
        "plugin" => Plugin { key: String, value: Option<Raw> },
    }
}

record! {
    /// Of `makima_storage::plans::PlanEntry`.
    #[derive(Clone, Debug, Default, Eq, PartialEq)]
    pub(crate) struct PlanEntry {
        pub(crate) is_written = "written": bool,
        /// A `ModelSelectionPatch`.
        pub(crate) staged = "staged_model": Option<Raw>,
        pub(crate) is_model_picked = "model_picked": bool = default,
    }
}

record! {
    /// Of `makima_domain::ModelId`.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct ModelName {
        pub(crate) provider: String,
        pub(crate) id: String,
    }
}

record! {
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct ModeName {
        pub(crate) id: String,
        pub(crate) label: Option<String>,
    }
}

record! {
    /// How a model thinks, as records and views say it.
    #[derive(Clone, Debug, Eq, PartialEq, Serialize)]
    pub(crate) struct Thinking {
        pub(crate) kind: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        pub(crate) level: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pub(crate) tokens: Option<u32>,
    }
}

/// The same, as settings say it: in a word, or as a budget in tokens.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(untagged)]
pub(crate) enum Setting {
    Word(String),
    Tokens(u32),
}

impl<'json> FromJson<'json> for Setting {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        let raw = RawRef::<'json>::read(reader)?;
        let tokens = from_str(raw.text()).map(Self::Tokens);
        tokens.or_else(|_| from_str(raw.text()).map(Self::Word))
    }
}

impl Setting {
    const OFF: &str = "off";
    const ADAPTIVE: &str = "adaptive";
    const EFFORT: &str = "effort";
    const BUDGET: &str = "budget";

    pub(crate) fn config(&self) -> ThinkingConfig {
        match self {
            Self::Tokens(tokens) => ThinkingConfig::Budget(*tokens),
            Self::Word(word) => word.parse().unwrap_or_default(),
        }
    }

    /// Without any, a model does not think.
    pub(crate) fn of(thinking: Option<&Thinking>) -> Self {
        let Some(thinking) = thinking else {
            return Self::Word(Self::OFF.to_owned());
        };
        let level = thinking.level.as_ref().unwrap_or(&thinking.kind);
        let word = || Self::Word(level.clone());
        thinking.tokens.map_or_else(word, Self::Tokens)
    }

    pub(crate) fn thinking(&self) -> Thinking {
        let (kind, level, tokens) = match self {
            Self::Tokens(tokens) => (Self::BUDGET, None, Some(*tokens)),
            Self::Word(word) if word == Self::OFF || word == Self::ADAPTIVE => {
                (word.as_str(), None, None)
            }
            Self::Word(level) => (Self::EFFORT, Some(level.clone()), None),
        };
        Thinking {
            kind: kind.to_owned(),
            level,
            tokens,
        }
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct JobCall {
        pub(crate) id = "tool_use_id": String,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct JobResult {
        pub(crate) status: String,
        pub(crate) text: String = default,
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
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct TurnOutcome {
        pub(crate) turn_id: String,
        /// Requests to the model.
        pub(crate) num_turns: Option<u32>,
        pub(crate) context_size: Option<u32>,
        /// Only of a turn that failed.
        pub(crate) failure: Option<TurnFailure>,
    }
}

record! {
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct TurnFailure {
        pub(crate) user_message: String,
    }
}

impl TurnOutcome {
    pub(crate) fn reason(&self) -> Option<&str> {
        let failure = self.failure.as_ref();
        failure.map(|failure| failure.user_message.as_str())
    }

    /// Of a message that the user took out of the queue before its turn began. It says nothing of
    /// how the agent stands.
    pub(crate) fn never_ran(&self) -> bool {
        self.num_turns == Some(0) && self.context_size == Some(0) && self.failure.is_none()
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
        // The parent is the call that made this one.
        "tool_pending" => CallComing { id: String, parent: Option<String>, name: String },
        "tool_start" => CallStarted {
            id: String,
            parent: Option<String>,
            summary: String,
            annotation: Option<String>,
        },
        "live_tool_buf" => CallShows { id: String, buffer: Buffer },
        "tool_snapshot" => CallDrawn { id: String, snapshot: Buffer },
        "tool_body_cleared" => CallUndrawn { id: String },
        "tool_done" => CallDone {
            id: String,
            is_error: bool,
            annotation: Option<String>,
            run: Option<ToolRun>,
            answers: String = default,
        },
        "turn_complete" => AnswerDone {
            context_size: Option<u32>,
            context_window: u32 = default,
        },
        "turn_outcome" => TurnDone { outcome: TurnOutcome },
        "compaction_started" => Compacting,
        "compaction_done" => Compacted {
            status: String,
            error: Option<String>,
            context_size: Option<u32>,
        },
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

// Of a worker and the daemon, for the link of a thread, its queue, its composer and its commands.

pub(crate) const OPEN_THREAD: &str = "_ukai/thread/open";
pub(crate) const READ_THREAD: &str = "_ukai/threads/read";
pub(crate) const RENAME_THREAD: &str = "_ukai/threads/rename";
pub(crate) const DELETE_THREAD: &str = "_ukai/threads/delete";

/// For [`OPEN_THREAD`].
#[derive(Serialize)]
pub(crate) struct OpenOf<'a> {
    pub(crate) machine: &'a str,
    pub(crate) thread: &'a str,
    /// The version that this client speaks.
    pub(crate) worker_protocol: u32,
}

/// For [`DELETE_THREAD`].
#[derive(Serialize)]
pub(crate) struct ThreadOf<'a> {
    pub(crate) machine: &'a str,
    pub(crate) thread: &'a str,
}

#[derive(Serialize)]
pub(crate) struct ReadOf<'a> {
    pub(crate) machine: &'a str,
    pub(crate) thread: &'a str,
    pub(crate) after_ord: Option<u64>,
}

#[derive(Serialize)]
pub(crate) struct RenameOf<'a> {
    pub(crate) machine: &'a str,
    pub(crate) thread: &'a str,
    pub(crate) title: &'a str,
}

record! {
    /// Of `ukai_protocol::Records`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Page {
        pub(crate) records: Vec<(u64, String)>,
        pub(crate) has_more = "more": bool,
    }
}

record! {
    /// Of `makima_protocol::subscribe::JournalStart`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct ReplayStart {
        pub(crate) after_ord: Option<u64>,
    }
}

record! {
    /// Of `makima_protocol::subscribe::JournalSaved`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct SavedUpTo {
        pub(crate) ord: u64,
        pub(crate) later: Option<u64>,
    }
}

record! {
    /// Of `makima_protocol::subscribe::SubscribeResult`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Subscribed {
        pub(crate) log_version: Option<u32>,
        pub(crate) next_ord: Option<u64>,
    }
}

record! {
    /// Of `makima_protocol::input::InputState`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Standing {
        pub(crate) agent: String,
        pub(crate) lifecycle: Option<String>,
        pub(crate) status: String,
        pub(crate) is_held = "held": bool = default,
        pub(crate) presentation: u64,
        pub(crate) queue: Vec<Queueing> = default,
    }
}

tagged! {
    /// Of `makima_protocol::queue::QueueEntry`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Queueing by "type" {
        "message" => Message {
            id: Raw,
            text: String,
            is_displayed = "already_displayed": bool = default,
            images: u32 = default,
            goes_in: Option<String>,
        },
        "compact" => Compaction { id: Raw, instructions: Option<String>, goes_in: Option<String> },
    }
}

record! {
    /// Of `makima_protocol::acp::PromptResult`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Prompted {
        pub(crate) meta = "_meta": PromptedMeta = default,
    }
}

record! {
    /// Of `makima_protocol::acp::PromptResultMeta`.
    #[derive(Debug, Default, Eq, PartialEq)]
    pub(crate) struct PromptedMeta {
        pub(crate) is_dropped = "dropped": bool = default,
    }
}

record! {
    /// Of `makima_protocol::queue::QueueRemoveResult`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Unqueued {
        pub(crate) removed: Option<Raw>,
        pub(crate) images: Vec<Attachment> = default,
    }
}

tagged! {
    /// Of `makima_protocol::acp::ContentBlock`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Attachment by "type" {
        "image" => Image { data: String, media_type = "mimeType": String },
    }
}

record! {
    /// Of `makima_protocol::input::Admitted`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Admission {
        pub(crate) request: Raw,
        pub(crate) outcome: AdmissionOutcome,
    }
}

record! {
    /// It is there unless the message was refused.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct AdmissionOutcome {
        pub(crate) admitted: Option<Raw>,
    }
}

record! {
    /// Of `makima_protocol::input::Cancelled`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Stopped {
        pub(crate) agent: String,
        pub(crate) outcome: StopOutcome,
    }
}

record! {
    /// It has one of both.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct StopOutcome {
        pub(crate) fence: Option<u64>,
        pub(crate) refused: Option<String>,
    }
}

record! {
    /// Of `makima_protocol::config::AgentConfig`: what counts for whoever writes to the agent.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Workplace {
        pub(crate) cwd: String,
        pub(crate) mode: ModeId,
        pub(crate) model: Sight,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct ModeId {
        pub(crate) id: String,
        /// Where the agent writes its plan.
        pub(crate) plan_path: Option<String>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Sight {
        pub(crate) has_vision = "vision": bool,
    }
}

record! {
    /// Of `makima_protocol::tool::ToolRedrawn`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Redrawn {
        pub(crate) id: String,
        pub(crate) body: Option<Buffer>,
    }
}

record! {
    /// Of `makima_protocol::state::StateValue`, for the history.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct History {
        pub(crate) entries: Vec<HistoryEntry>,
    }
}

record! {
    /// Of `makima_protocol::state::HistoryEntry`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct HistoryEntry {
        pub(crate) id: u64,
        pub(crate) text: String,
    }
}

record! {
    /// Of `makima_protocol::command::CommandList`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct CommandList {
        pub(crate) commands: Vec<CommandInfo>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct CommandInfo {
        /// With its slash.
        pub(crate) name: String,
        pub(crate) description: String,
        /// What its arguments are of that only a client knows.
        pub(crate) completed_here = "client_completion": Option<String>,
    }
}

tagged! {
    /// Of `makima_protocol::command::CommandOutcome`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum CommandOutcome by "type" {
        "text" => Text { text: String },
        "aside" => Aside { agent: String, incarnation: Option<Raw>, question: Raw },
    }
}

record! {
    /// Of `makima_protocol::command::CommandNewsParams`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct CommandReport {
        pub(crate) news: CommandNews,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum CommandNews by "type" {
        "ran" => Ran { outcome: CommandOutcome },
        "failed" => Failed { message: String },
    }
}

record! {
    /// Of `makima_protocol::command::CompletionUpdate`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Completion {
        pub(crate) question: u64,
        pub(crate) items: Vec<Scoped<CompletionItem>>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct CompletionItem {
        pub(crate) label: String,
        pub(crate) insertion: String,
        pub(crate) description: Option<String>,
        pub(crate) goes_on = "descend": bool = default,
    }
}

record! {
    /// Of `makima_protocol::reference::ReferenceList`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct References {
        pub(crate) items: Vec<Reference>,
    }
}

record! {
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Reference {
        /// Without the `@`.
        pub(crate) label: String,
        pub(crate) insertion: String,
        pub(crate) description: Option<String>,
    }
}

record! {
    /// Of `makima_protocol::input::ShellNewsParams`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct ShellReport {
        pub(crate) id: String,
        pub(crate) news: ShellNews,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum ShellNews by "type" {
        "output" => Output { content: String },
        "done" => Done { output: String, is_error: bool },
    }
}

record! {
    /// Of `makima_protocol::splash::SplashUpdate`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct SplashFrame {
        pub(crate) show: u64,
        pub(crate) update: BufferUpdate,
    }
}

// For what the core itself has open.

record! {
    /// Of `makima_protocol::rewind::RewindOffer`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Offer {
        pub(crate) rewind: u64,
        /// The oldest first.
        pub(crate) targets: Vec<GoBack>,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum GoBack by "type" {
        "prompt" => Prompt { text: Option<String>, is_cut_off = "cut_off": bool = default },
        "planning_session" => Planning,
    }
}

tagged! {
    /// Of `makima_protocol::rewind::RewindResult`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Rewound by "type" {
        "forked" => Forked { draft: String },
        "planning_session" => Planning { session: String },
    }
}

record! {
    /// Of `makima_protocol::plan::PlanContent`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct PlanText {
        pub(crate) content: String,
    }
}

tagged! {
    /// Of `makima_protocol::plan::Approved`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum Approval by "type" {
        "implementing" => Implementing,
        "linked" => Linked { session: String },
        "cancelled" => Cancelled,
    }
}

tagged! {
    /// Of `makima_protocol::acp::ContentBlock`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum TextBlock by "type" {
        "text" => Text { text: String },
    }
}

record! {
    /// Of `makima_protocol::aside::AsideNewsParams`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct AsideReport {
        pub(crate) aside: u64,
        pub(crate) news: AsideNews,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum AsideNews by "type" {
        "text" => Text { text: String },
        "discard" => Discard,
        "done" => Done,
        "error" => Error { message: String },
    }
}

record! {
    /// Of `makima_protocol::login::LoginNewsParams`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct LoginReport {
        pub(crate) login: u64,
        pub(crate) news: LoginNews,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum LoginNews by "type" {
        "asked" => Asked { question: u64, prompt: LoginPrompt },
        "told" => Told { notice: LoginNotice },
        "done" => Done { provider: String, name = "display_name": String, model: Option<Raw> },
        "cancelled" => Cancelled,
        "failed" => Failed { message: String },
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum LoginPrompt by "type" {
        "input" => Input {
            prompt: String,
            is_secret = "secret": bool = default,
            offered = "default": Option<String>,
        },
        "choice" => Choice { prompt: String, options: Vec<LoginOption> },
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct LoginOption {
        pub(crate) id: String,
        pub(crate) label: String,
        pub(crate) detail: Option<String>,
        pub(crate) section: Option<String>,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum LoginNotice by "type" {
        "instructions" => Instructions { text: String },
        "device_code" => DeviceCode { url: String, code: String },
        "open_browser" => OpenBrowser { url: String },
    }
}

record! {
    /// Of `makima_protocol::mcp::McpList`.
    #[derive(Debug, Default, Eq, PartialEq)]
    pub(crate) struct Servers {
        pub(crate) servers: Vec<Server>,
        pub(crate) config_error: Option<String>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Server {
        pub(crate) name: String,
        pub(crate) transport: String,
        pub(crate) tools: u32,
        pub(crate) prompts: u32,
        pub(crate) status: ServerStatus,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum ServerStatus by "type" {
        "connecting" => Connecting,
        "running" => Running,
        "disabled" => Disabled,
        "failed" => Failed { message: String },
        "needs_auth" => NeedsAuth,
    }
}

record! {
    /// Of `makima_protocol::reference::Expansion`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Expansion {
        pub(crate) text: String,
    }
}

record! {
    /// Of `makima_protocol::files::FilesList`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Walked {
        pub(crate) paths: Vec<String>,
        pub(crate) is_done = "done": bool,
    }
}

record! {
    /// Of `makima_protocol::files::FilesCompletion`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct PathCompletion {
        pub(crate) candidates: Vec<PathCandidate>,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct PathCandidate {
        pub(crate) path: String,
        pub(crate) is_folder = "directory": bool,
    }
}

tagged! {
    /// Of the requests in `makima_protocol::session`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum ThreadsAsk by "type" {
        "list" => List,
        "list_all" => ListAll,
        "live" => Live,
        "new" => New { prompt: Option<String>, is_focused = "focus": bool },
        "focus" => Focus { id: String },
        "delete" => Delete { id: String },
        "set_title" => Rename { id: String, title: String },
        "read" => Read { id: String },
        "messages" => Messages { id: String, last: Option<u64> },
    }
}

/// For a stored thread, in the shape that `makima.session.list` gives to plugins.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub(crate) struct ThreadRow<'a> {
    pub(crate) id: &'a str,
    pub(crate) title: &'a str,
    pub(crate) status: &'a str,
    /// In seconds.
    pub(crate) updated_at: u64,
    pub(crate) cwd: &'a str,
    pub(crate) machine: &'a str,
    /// How people call it, as the next one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) machine_name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) project_name: Option<&'a str>,
    /// Whether it is the one that the plugin runs in.
    pub(crate) focused: bool,
    pub(crate) open_elsewhere: bool,
}

/// Of `makima_protocol::acp::ContentBlock`.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Content<'a> {
    #[serde(rename_all = "camelCase")]
    Image {
        data: &'a str,
        mime_type: &'a str,
    },
    Text {
        text: &'a str,
    },
}

/// Of `makima_protocol::acp::PromptParams`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PromptOf<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) prompt: Vec<Content<'a>>,
    #[serde(rename = "_meta")]
    pub(crate) meta: PromptMeta<'a>,
}

#[derive(Serialize)]
pub(crate) struct PromptMeta<'a> {
    /// Absent for the main one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) agent: Option<&'a str>,
    pub(crate) when: &'a str,
    pub(crate) origin: &'a str,
    pub(crate) draws: bool,
}

/// Of `makima_protocol::acp::CancelParams`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CancelOf<'a> {
    pub(crate) session_id: &'a str,
    #[serde(rename = "_meta")]
    pub(crate) meta: CancelMeta<'a>,
}

#[derive(Serialize)]
pub(crate) struct CancelMeta<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) agent: Option<&'a str>,
    pub(crate) displayed: u64,
}

/// Of `makima_protocol::command::CommandRunParams`.
#[derive(Serialize)]
pub(crate) struct RunOf<'a> {
    pub(crate) session_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) agent: Option<&'a str>,
    pub(crate) input: Vec<Content<'a>>,
}

/// Of `makima_protocol::queue::QueueRemoveParams`.
#[derive(Serialize)]
pub(crate) struct UnqueueOf<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) agent: &'a str,
    pub(crate) id: &'a Raw,
}

/// Of `makima_protocol::command::CompleteParams`.
#[derive(Serialize)]
pub(crate) struct CompleteOf<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) completion: u64,
    pub(crate) question: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) agent: Option<&'a str>,
    pub(crate) name: &'a str,
    pub(crate) arguments: &'a str,
    pub(crate) argument: &'a str,
    pub(crate) index: usize,
    pub(crate) range: Range<usize>,
    pub(crate) mode: &'a str,
}

/// Of `makima_protocol::state`, for the history.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum HistoryOf<'a> {
    InputHistory { limit: usize },
    PushInputHistory { entry: &'a str, limit: usize },
}

// For what plugins show, and how agents are set up.

record! {
    /// Of `makima_protocol::config::ConfigState`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct ConfigNews {
        pub(crate) agent: String,
        /// Absent for an agent that does not run now.
        pub(crate) config: Option<Raw>,
    }
}

record! {
    /// Of `makima_protocol::config::AgentConfig`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct AgentSetup {
        pub(crate) model: ConfiguredModel,
        pub(crate) settings: AgentSettings,
        pub(crate) has_workflow = "workflow": bool,
        pub(crate) mode: ModeName,
        pub(crate) cwd: String,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct ConfiguredModel {
        pub(crate) id: ModelName,
        pub(crate) context_window: u32,
        /// Whether it can think: `no`, `yes` or `required`.
        pub(crate) thinking: Option<String>,
        pub(crate) thinking_levels: Option<Levels>,
    }
}

record! {
    /// Of `makima_domain::ThinkingLevels`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Levels {
        pub(crate) off: Setting,
        pub(crate) adaptive: Setting,
        pub(crate) minimal: Setting,
        pub(crate) low: Setting,
        pub(crate) medium: Setting,
        pub(crate) high: Setting,
        pub(crate) xhigh: Setting,
        pub(crate) max: Setting,
        pub(crate) max_budget: Option<u32>,
    }
}

impl From<&Levels> for ThinkingLevels {
    fn from(levels: &Levels) -> Self {
        Self {
            off: levels.off.config(),
            adaptive: levels.adaptive.config(),
            minimal: levels.minimal.config(),
            low: levels.low.config(),
            medium: levels.medium.config(),
            high: levels.high.config(),
            xhigh: levels.xhigh.config(),
            max: levels.max.config(),
            max_budget: levels.max_budget,
        }
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct AgentSettings {
        pub(crate) thinking: Setting,
        pub(crate) is_fast = "fast": bool,
    }
}

record! {
    /// Of `makima_protocol::session::SessionState`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct SessionNews {
        pub(crate) allows_everything = "yolo": bool,
        pub(crate) save_error: Option<String>,
    }
}

record! {
    /// Of `makima_protocol::mode::ModeList`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Modes {
        pub(crate) modes: Raw,
    }
}

record! {
    /// Of `makima_protocol::model::ModelList`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Models {
        pub(crate) models: Vec<Scoped<ListedModel>>,
        /// For agents that may not use all of them.
        pub(crate) limits: Vec<AgentModels> = default,
        pub(crate) tiers = "assigned": Option<Raw>,
    }
}

record! {
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct ListedModel {
        pub(crate) model: ModelName,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct AgentModels {
        pub(crate) agent: String,
        pub(crate) models: Vec<ModelName>,
    }
}

record! {
    /// Of `makima_protocol::window::WindowOpen`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct WindowOpened {
        pub(crate) win: u64,
        pub(crate) config: BTreeMap<String, Raw>,
        pub(crate) focus: bool,
        pub(crate) buffer: Buffer,
        pub(crate) size: Option<Raw>,
    }
}

record! {
    /// Of `makima_protocol::window::WindowUpdate`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct WindowChanged {
        pub(crate) win: u64,
        pub(crate) update: BufferUpdate,
    }
}

record! {
    /// Of `makima_protocol::window::WindowCommandParams`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct WindowTold {
        pub(crate) win: u64,
        pub(crate) command: WindowCommand,
    }
}

tagged! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum WindowCommand by "type" {
        // Only the fields that change. `null` takes a field away.
        "set_config" => Config { config: BTreeMap<String, Raw> },
        "set_cursor" => Cursor { line: u64 },
        "set_visible" => Visible { visible: Raw },
        "set_size" => Size { size: Raw },
        "close" => Close,
    }
}

record! {
    /// Of `makima_protocol::ui::Asker`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Asker {
        pub(crate) agent: String,
    }
}

tagged! {
    /// Of `makima_protocol::ui`, what the worker wants of the screen.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) enum ScreenAct by "type" {
        "notice" => Notice { text: String, level: String },
        "set_window_title" => Title { title: Raw },
        "message_label_changed" => NamesChanged { label: String },
        "builtin" => Builtin { asker: Option<Asker>, action: String, anchor: Option<u32> },
        "focus_agent" => Focus { agent: String },
        "win_rest_view" => Scroll { scroll_top: Raw },
        "win_save_view" => Scrolled,
        "open_list_picker" => Pick {
            picker: u64,
            // Where the user begins.
            cursor: Option<u64>,
            tells_first = "notify_initial": bool = default,
            timeout_ms: Option<u64>,
        },
        "open_editor" => Edit {
            edit: String,
            session_id: Option<String>,
            path: Option<String>,
            file_name: String,
            content: String,
        },
        "session" => Session { request: ThreadsAsk },
        "recall_prompt" => Recall { id: u64, listed: Vec<HistoryEntry> },
        "prompt_removed" => PromptRemoved,
    }
}

record! {
    /// Of `makima_protocol::frontend::LabelResult`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct WriterName {
        pub(crate) label: Option<String>,
    }
}

record! {
    /// Of `makima_protocol::command::FrontendParams`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct CommandWants {
        pub(crate) request: CommandWish,
    }
}

record! {
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct CommandWish {
        pub(crate) kind = "type": String,
        /// Of a theme.
        pub(crate) name: Option<String>,
        pub(crate) question: Option<Raw>,
    }
}

record! {
    /// Of `BarSnapshot` in `makima_protocol::status`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Bars {
        pub(crate) items: Vec<Scoped<BarScope>>,
        pub(crate) provider_stale: bool = default,
    }
}

record! {
    /// Of `ToastSnapshot` there.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Toasts {
        pub(crate) entries: Vec<Scoped<Toast>>,
    }
}

/// Something that is passed on, with what the core reads of it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Scoped<T> {
    pub(crate) raw: Raw,
    pub(crate) known: T,
}

impl<'json, T: FromJson<'json>> FromJson<'json> for Scoped<T> {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        let raw = RawRef::<'json>::read(reader)?;
        Ok(Self {
            known: from_str(raw.text())?,
            raw: raw.into(),
        })
    }
}

record! {
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct BarScope {
        pub(crate) item: InScope,
    }
}

record! {
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct InScope {
        pub(crate) scope: Maybe<Scope>,
    }
}

record! {
    /// It has one of both. What is for everybody is a word instead.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Scope {
        pub(crate) session: Option<String>,
        pub(crate) agent: Option<String>,
    }
}

record! {
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Toast {
        pub(crate) id: u32,
        /// Another one once it was shown anew.
        pub(crate) epoch: u32,
        pub(crate) spec: ToastSpec,
    }
}

record! {
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct ToastSpec {
        pub(crate) level: String,
        pub(crate) title: Option<String>,
        pub(crate) body: Line,
        pub(crate) scope: Maybe<Scope>,
        pub(crate) timeout_ms: Option<u64>,
    }
}

record! {
    /// Of `HintSnapshot` there, and of `makima_protocol::key::KeymapSnapshot`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Entries {
        pub(crate) entries: Vec<Raw>,
    }
}

record! {
    /// Of `makima_protocol::key::KeymapEntry`.
    #[derive(Debug, Eq, PartialEq)]
    pub(crate) struct Keymap {
        pub(crate) id: u64,
        pub(crate) key: Key,
    }
}

record! {
    /// Of `makima_protocol::key::KeyEvent`.
    #[derive(Debug)]
    pub(crate) struct Key {
        code: KeyCode,
        has_ctrl = "ctrl": bool = default,
        has_alt = "alt": bool = default,
        has_shift = "shift": bool = default,
    }
}

#[derive(Debug, Eq, PartialEq)]
enum KeyCode {
    Letter(String),
    Function(u32),
    Named(String),
}

record! {
    struct KeyNumbers {
        letter = "char": Option<String>,
        function = "f": Option<u32>,
    }
}

impl<'json> FromJson<'json> for KeyCode {
    fn read(reader: &mut Reader<'json>) -> Read<Self> {
        let raw = RawRef::<'json>::read(reader)?;
        let code = match from_str(raw.text()) {
            Ok(KeyNumbers {
                letter: Some(letter),
                ..
            }) => Some(Self::Letter(letter)),
            Ok(KeyNumbers { function, .. }) => function.map(Self::Function),
            Err(_) => None,
        };
        code.map_or_else(|| from_str(raw.text()).map(Self::Named), Ok)
    }
}

/// A capital letter is written with shift or without it.
impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        let same = |key: &Self| {
            let KeyCode::Letter(letter) = &key.code else {
                return (None, key.has_shift);
            };
            let small = letter.to_lowercase();
            let is_large = small != *letter;
            (Some(small), key.has_shift || is_large)
        };
        let is_same_code = self.code == other.code || matches!(self.code, KeyCode::Letter(_));
        is_same_code
            && same(self) == same(other)
            && (self.has_ctrl, self.has_alt) == (other.has_ctrl, other.has_alt)
    }
}

impl Eq for Key {}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use makima_domain::ModelId;
    use makima_protocol::{
        acp::{self, ContentBlock, PermissionParams, PermissionToolCall},
        aside,
        ask::{self, Answered, AuthRequiredParams},
        buffer::{self, BufferDiff, BufferSnapshot, Span, Style},
        command, config,
        event::{
            self, CallAnswers, CallRef, CompactionStatus, SessionEvent, SessionEventParams,
            ToolFinished, ToolStarted, WorkKind,
        },
        files, input, login, mcp, plan,
        queue::{self, GoesIn, QueueEntry, QueueEntryId, QueueEntryKind},
        reference, rewind,
        rpc::{RequestId, RpcError},
        session::SessionRequest,
        state::{self, StateGetParams, StateSetParams, StateValue},
        subscribe::{self, JournalEvent},
        tool::{ToolBody, ToolBufUpdate, ToolHeader, ToolHeaders, ToolPart, ToolRedrawn},
        ui::{NoticeLevel, UiAction},
    };
    use serde::Serialize;
    use serde_json::{json, to_string, to_value};
    use test_case::test_case;
    use ukai_protocol::{
        Ask, Event, NodeInfo, PROTOCOL_VERSION, Place, Placement as Written, Push, REFUSED_CODE,
        Request, StartedThread, ThreadState as State, TransferState,
    };

    use super::*;

    const MESSAGE: &str = "a \"reason\"\n";
    const NODE: &str = "c1fd";
    const NAME: &str = "déjà 😀";
    const TOKEN: &str = "a token";
    const NODE_IS_MISSING: &str = "the field `node` is missing in what ends at byte 22";

    #[test_case(LIST_NODES, &json!({}), &Request::ListNodes {} ; "nodes")]
    #[test_case(LIST_PROJECTS, &json!({}), &Request::ListProjects {} ; "projects")]
    #[test_case(LIST_THREADS, &json!({}), &Request::ListThreads {} ; "threads")]
    #[test_case(
        ROUTE,
        &RouteOf { message: &RouteMessage::default() },
        &Request::RouteMessage { message: Box::default() };
        "a_route"
    )]
    #[test_case(
        START,
        &StartOf { thread: &NewThread::default() },
        &Request::StartThread { thread: Box::default() };
        "a_start"
    )]
    #[test_case(
        PLAN_COPY,
        &PlanOf { project: NAME, to: NODE, from: None },
        &Request::PlanCopy { project: NAME.to_owned(), to: NODE.to_owned(), from: None };
        "a_plan"
    )]
    #[test_case(
        LIST_MODELS,
        &ModelsOf { machine: Some(NODE), refresh: true },
        &Request::ListModels { machine: Some(NODE.to_owned()), refresh: true };
        "models"
    )]
    #[test_case(
        IMPACT_OF,
        &revocation(),
        &Request::RevocationImpactOf {
            node: NODE.to_owned(),
            keep_nodes: vec![NAME.to_owned()],
            decline_revocations: Vec::new(),
        };
        "an_impact"
    )]
    #[test_case(
        REVOKE,
        &revocation(),
        &Request::RevokeNode {
            node: NODE.to_owned(),
            keep_nodes: vec![NAME.to_owned()],
            decline_revocations: Vec::new(),
        };
        "a_revocation"
    )]
    fn requests_are_those_of_the_protocol(
        method: &str,
        params: &impl Serialize,
        expected: &Request,
    ) {
        let request = json!({ "method": method, "params": params });
        assert_eq!(request, to_value(expected).unwrap());
    }

    fn revocation() -> RevocationOf<'static> {
        RevocationOf {
            node: NODE,
            keep_nodes: vec![NAME.to_owned()],
            decline_revocations: Vec::new(),
        }
    }

    fn read_as<T: for<'json> FromJson<'json>>(written: &impl Serialize) -> T {
        from_str(&to_string(written).unwrap()).unwrap()
    }

    fn copy() -> ukai_protocol::CopyInfo {
        ukai_protocol::CopyInfo {
            place: Place {
                machine: NODE.to_owned(),
                path: NAME.to_owned(),
            },
            copied_at_ms: 7,
            from: TOKEN.to_owned(),
            created_by_ukai: true,
        }
    }

    #[test]
    fn a_project_is_read_as_written() {
        let written = ukai_protocol::ProjectInfo {
            id: TOKEN.to_owned(),
            name: NAME.to_owned(),
            primary: copy().place,
            copies: vec![copy()],
            missing: vec![NODE.to_owned()],
        };
        let expected = Project {
            id: TOKEN.to_owned(),
            name: NAME.to_owned(),
            machine: NODE.to_owned(),
            path: NAME.to_owned(),
            copies: vec![ProjectCopy {
                machine: NODE.to_owned(),
                path: NAME.to_owned(),
                from: TOKEN.to_owned(),
                copied_at: Time(7),
                is_made_by_ukai: true,
            }],
            copying: Vec::new(),
            missing: vec![NODE.to_owned()],
        };
        assert_eq!(Project::from(read_as::<ProjectInfo>(&written)), expected);
    }

    #[test_case(State::Copying { bytes: 1, total: 2 }, ThreadState::Copying { bytes: 1, total: 2 } ; "copying")]
    #[test_case(State::Resting, ThreadState::Resting ; "resting")]
    #[test_case(State::Idle, ThreadState::Idle ; "idle")]
    #[test_case(State::Working, ThreadState::Working ; "working")]
    #[test_case(State::Waiting { on: Ask::Permission }, ThreadState::WaitsForPermission ; "permission")]
    #[test_case(State::Waiting { on: Ask::Question }, ThreadState::WaitsForAnswer ; "question")]
    #[test_case(State::Failed { reason: NAME.to_owned() }, ThreadState::Failed { reason: NAME.to_owned() } ; "failed")]
    fn a_thread_is_read_as_written(state: State, expected: ThreadState) {
        let written = ukai_protocol::ThreadInfo {
            id: TOKEN.to_owned(),
            machine: NODE.to_owned(),
            project: None,
            cwd: NODE.to_owned(),
            title: NAME.to_owned(),
            updated_at: 5,
            state,
            attached: 1,
            jobs: 2,
            online: false,
            folder_missing: true,
        };
        let expected = Thread {
            id: TOKEN.to_owned(),
            machine: NODE.to_owned(),
            project: None,
            title: NAME.to_owned(),
            cwd: NODE.to_owned(),
            updated_at: Time(5_000),
            state: expected,
            is_online: false,
            is_read_only: true,
            jobs: 2,
        };
        assert_eq!(Thread::from(read_as::<ThreadInfo>(&written)), expected);
    }

    #[test_case(Written::Primary, Placement::Primary ; "primary")]
    #[test_case(Written::HasCopy, Placement::HasCopy ; "has_copy")]
    #[test_case(Written::WillCopy, Placement::WillCopy { bytes: Some(3) } ; "will_copy")]
    #[test_case(Written::Scratch, Placement::Scratch ; "scratch")]
    #[test_case(Written::Offline, Placement::Offline ; "offline")]
    fn a_route_is_read_as_written(place: Written, expected: Placement) {
        let written = ukai_protocol::Route {
            text: MESSAGE.to_owned(),
            project: None,
            machine: NODE.to_owned(),
            machine_chosen: true,
            warning: Some(NAME.to_owned()),
            machines: vec![ukai_protocol::MachineChoice {
                machine: NODE.to_owned(),
                name: NAME.to_owned(),
                place,
            }],
        };
        let route: Route = read_as(&written);
        assert_eq!(route.machines[0].placement(Some(3)), expected);
        let expected = Route {
            text: MESSAGE.to_owned(),
            project: None,
            machine: NODE.to_owned(),
            is_machine_chosen: true,
            warning: Some(NAME.to_owned()),
            machines: route.machines,
        };
        assert_read(&written, expected);
    }

    #[test]
    fn answers_to_the_forms_are_read_as_written() {
        let plan = ukai_protocol::CopyPlan {
            from: NODE.to_owned(),
            path: String::new(),
            files: 1,
            bytes: 2,
            warnings: vec![NAME.to_owned()],
            confirm: Some(MESSAGE.to_owned()),
        };
        let expected = CopyPlan {
            from: NODE.to_owned(),
            files: 1,
            bytes: 2,
            warnings: vec![NAME.to_owned()],
            confirm: Some(MESSAGE.to_owned()),
        };
        assert_read(&plan, expected);
        let impact = ukai_protocol::RevocationImpact {
            introduced: vec![NODE.to_owned()],
            revoked: vec![NAME.to_owned()],
        };
        let expected = Impact {
            introduced: vec![NODE.to_owned()],
            revoked: vec![NAME.to_owned()],
        };
        assert_read(&impact, expected);
        let model = ukai_protocol::ModelInfo {
            id: NAME.to_owned(),
            provider: NODE.to_owned(),
        };
        let expected = Model {
            id: NAME.to_owned(),
            provider: NODE.to_owned(),
        };
        assert_eq!(Model::from(read_as::<ModelInfo>(&model)), expected);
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
            problem: None,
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
            problem: is_client.then(|| TOKEN.to_owned()),
        };
        let expected = Node {
            id: NODE.to_owned(),
            name: NAME.to_owned(),
            is_online,
            is_this,
            is_client,
            problem: is_client.then(|| TOKEN.to_owned()),
        };
        assert_read(&[written], vec![expected]);
    }

    #[test_case(json!({ "type": "welcome", "device_token": TOKEN }), PeerHeard::Welcome ; "a_welcome")]
    #[test_case(json!({ "type": "digest", "digest": [[{ "kind": "node" }, NODE, {}]] }), PeerHeard::Digest ; "a_digest")]
    #[test_case(json!({ "type": NAME, "digest": [] }), PeerHeard::Unknown ; "something_new")]
    fn a_machine_is_understood(said: serde_json::Value, expected: PeerHeard) {
        assert_read(&said, expected);
    }

    fn transfer(state: TransferState) -> Event {
        Event::Transfer {
            id: String::new(),
            project: TOKEN.to_owned(),
            machine: NODE.to_owned(),
            state,
        }
    }

    fn copy_news(state: CopyState) -> News {
        News::Transfer {
            project: TOKEN.to_owned(),
            machine: NODE.to_owned(),
            state,
        }
    }

    #[test_case(Event::DirectoryChanged, News::DirectoryChanged ; "known")]
    #[test_case(Event::PluginsChanged, News::Unknown ; "unknown")]
    #[test_case(Event::ThreadsChanged, News::ThreadsChanged ; "threads")]
    #[test_case(
        Event::RestartNeeded { message: MESSAGE.to_owned() },
        News::RestartNeeded { message: MESSAGE.to_owned() };
        "a_restart"
    )]
    #[test_case(
        Event::Push(Push {
            title: NAME.to_owned(),
            body: None,
            thread: Some(StartedThread { machine: NODE.to_owned(), thread: TOKEN.to_owned() }),
        }),
        News::Push {
            title: NAME.to_owned(),
            body: None,
            thread: Some(Started { thread: TOKEN.to_owned() }),
        };
        "a_push"
    )]
    #[test_case(transfer(TransferState::Copying { bytes: 1, total: 2 }), copy_news(CopyState::Copying { bytes: 1, total: 2 }) ; "a_copy")]
    #[test_case(transfer(TransferState::Copied { path: String::new() }), copy_news(CopyState::Copied) ; "a_copy_that_is_there")]
    #[test_case(transfer(TransferState::Failed { message: NAME.to_owned() }), copy_news(CopyState::Failed { message: NAME.to_owned() }) ; "a_copy_that_failed")]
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
            call: call(),
            tool: NAME.to_owned(),
            output: json!({ "Plain": { "text": "" } }),
            is_error: true,
            annotation: Some(MESSAGE.to_owned()),
            written_path: None,
            run: Some(event::ToolRun {
                input: json!({}),
                duration_us: 7,
            }),
            cut_short: false,
            answers: CallAnswers::Background,
        }
    }

    fn call() -> CallRef {
        CallRef {
            id: CALL.to_owned(),
            parent: Some(NODE.to_owned()),
            root: Some(NODE.to_owned()),
        }
    }

    fn started() -> ToolStarted {
        ToolStarted {
            call: call(),
            tool: NAME.to_owned(),
            summary: MESSAGE.to_owned(),
            header: None,
            annotation: None,
            input: None,
            raw_input: None,
            output: None,
            children: None,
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
    #[test_case(SessionEvent::ToolPending { call: call(), name: NAME.to_owned() }, Happening::CallComing { id: CALL.to_owned(), parent: Some(NODE.to_owned()), name: NAME.to_owned() } ; "a_call_that_comes")]
    #[test_case(SessionEvent::ToolStart(started()), Happening::CallStarted { id: CALL.to_owned(), parent: Some(NODE.to_owned()), summary: MESSAGE.to_owned(), annotation: None } ; "a_call_that_starts")]
    #[test_case(SessionEvent::LiveToolBuf { call: call(), buffer: snapshot() }, Happening::CallShows { id: CALL.to_owned(), buffer: buffer() } ; "a_buffer")]
    #[test_case(SessionEvent::ToolSnapshot { call: call(), snapshot: snapshot(), theme: None }, Happening::CallDrawn { id: CALL.to_owned(), snapshot: buffer() } ; "a_body")]
    #[test_case(SessionEvent::ToolDone(finished()), Happening::CallDone { id: CALL.to_owned(), is_error: true, annotation: Some(MESSAGE.to_owned()), run: Some(ToolRun { duration_us: 7 }), answers: "background".to_owned() } ; "a_call_that_ends")]
    #[test_case(SessionEvent::ToolBodyCleared { call: call() }, Happening::CallUndrawn { id: CALL.to_owned() } ; "a_body_that_goes")]
    #[test_case(SessionEvent::CompactionStarted { strategy: NAME.to_owned(), context_size: 1, context_window: 2 }, Happening::Compacting ; "a_compaction")]
    #[test_case(SessionEvent::CompactionDone { status: CompactionStatus::Failed, context_size: None, summary: None, error: Some(MESSAGE.to_owned()), cost: None, reported: true }, Happening::Compacted { status: "failed".to_owned(), error: Some(MESSAGE.to_owned()), context_size: None } ; "a_compaction_that_ends")]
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

    const ENTRY: QueueEntryId = QueueEntryId::Submission(4);

    fn raw(value: &impl Serialize) -> Raw {
        read_as(value)
    }

    fn assert_written(written: &impl Serialize, expected: &impl Serialize) {
        assert_eq!(to_value(written).unwrap(), to_value(expected).unwrap());
    }

    #[test_case(
        OPEN_THREAD,
        &OpenOf { machine: NODE, thread: TOKEN, worker_protocol: 1 },
        &Request::OpenThread {
            machine: NODE.to_owned(),
            thread: TOKEN.to_owned(),
            worker_protocol: 1,
        };
        "to_open"
    )]
    #[test_case(
        DELETE_THREAD,
        &ThreadOf { machine: NODE, thread: TOKEN },
        &Request::DeleteThread { machine: NODE.to_owned(), thread: TOKEN.to_owned() };
        "to_delete"
    )]
    #[test_case(
        READ_THREAD,
        &ReadOf { machine: NODE, thread: TOKEN, after_ord: None },
        &Request::ReadThread { machine: NODE.to_owned(), thread: TOKEN.to_owned(), after_ord: None };
        "to_read"
    )]
    #[test_case(
        RENAME_THREAD,
        &RenameOf { machine: NODE, thread: TOKEN, title: NAME },
        &Request::RenameThread {
            machine: NODE.to_owned(),
            thread: TOKEN.to_owned(),
            title: NAME.to_owned(),
        };
        "to_rename"
    )]
    fn requests_about_a_thread_are_those_of_the_protocol(
        method: &str,
        params: &impl Serialize,
        expected: &Request,
    ) {
        requests_are_those_of_the_protocol(method, params, expected);
    }

    fn content() -> Vec<ContentBlock> {
        let image = ContentBlock::Image {
            data: TOKEN.to_owned(),
            mime_type: NODE.to_owned(),
        };
        let text = NAME.to_owned();
        vec![image, ContentBlock::Text { text }]
    }

    fn written_content() -> Vec<Content<'static>> {
        let image = Content::Image {
            data: TOKEN,
            mime_type: NODE,
        };
        vec![image, Content::Text { text: NAME }]
    }

    #[test]
    fn messages_are_written_as_the_protocol_does() {
        let prompt = PromptOf {
            session_id: TOKEN,
            prompt: written_content(),
            meta: PromptMeta {
                agent: Some(AGENT),
                when: "join",
                origin: "user",
                draws: false,
            },
        };
        let expected = acp::PromptParams {
            session_id: TOKEN.to_owned(),
            prompt: content(),
            meta: acp::PromptMeta {
                agent: AGENT.parse().ok(),
                ..acp::PromptMeta::default()
            },
        };
        assert_written(&prompt, &expected);
        let run = RunOf {
            session_id: TOKEN,
            agent: None,
            input: written_content(),
        };
        let expected = command::CommandRunParams {
            session_id: TOKEN.to_owned(),
            agent: None,
            incarnation: None,
            input: content(),
            shown: None,
        };
        assert_written(&run, &expected);
        let cancel = CancelOf {
            session_id: TOKEN,
            meta: CancelMeta {
                agent: Some(AGENT),
                displayed: 3,
            },
        };
        let expected = acp::CancelParams {
            session_id: TOKEN.to_owned(),
            meta: acp::CancelMeta {
                agent: AGENT.parse().ok(),
                displayed: 3,
            },
        };
        assert_written(&cancel, &expected);
        let unqueue = UnqueueOf {
            session_id: TOKEN,
            agent: AGENT,
            id: &raw(&ENTRY),
        };
        let expected = queue::QueueRemoveParams {
            session_id: TOKEN.to_owned(),
            agent: AGENT.parse().unwrap(),
            id: ENTRY,
        };
        assert_written(&unqueue, &expected);
    }

    #[test]
    fn what_the_composer_asks_is_written_as_the_protocol_does() {
        let complete = CompleteOf {
            session_id: TOKEN,
            completion: 1,
            question: 2,
            agent: None,
            name: NAME,
            arguments: "a b",
            argument: "b",
            index: 1,
            range: 2..3,
            mode: NODE,
        };
        let expected = command::CompleteParams {
            session_id: TOKEN.to_owned(),
            completion: 1,
            question: 2,
            agent: None,
            name: NAME.to_owned(),
            arguments: "a b".to_owned(),
            argument: "b".to_owned(),
            index: 1,
            range: 2..3,
            mode: NODE.to_owned(),
        };
        assert_written(&complete, &expected);
        let limit = 9;
        assert_written(
            &HistoryOf::InputHistory { limit },
            &StateGetParams::InputHistory { limit },
        );
        let entry = NAME.to_owned();
        assert_written(
            &HistoryOf::PushInputHistory { entry: NAME, limit },
            &StateSetParams::PushInputHistory { entry, limit },
        );
    }

    fn entry(kind: QueueEntryKind, goes_in: Option<GoesIn>) -> QueueEntry {
        QueueEntry {
            id: ENTRY,
            kind,
            goes_in,
        }
    }

    #[test]
    fn a_queue_is_read_as_written() {
        let message = QueueEntryKind::Message {
            turn_id: AGENT.parse().unwrap(),
            text: NAME.to_owned(),
            already_displayed: true,
            images: 2,
        };
        let instructions = Some(MESSAGE.to_owned());
        let written = input::InputState {
            session_id: String::new(),
            agent: AGENT.parse().unwrap(),
            lifecycle: input::AgentLifecycle::Live,
            incarnation: None,
            status: input::TurnStatus::Idle,
            held: true,
            compaction_pending: false,
            presentation: 3,
            queue: vec![
                entry(message, Some(GoesIn::NextStep)),
                entry(QueueEntryKind::Compact { instructions }, None),
            ],
            background_calls: 0,
        };
        let expected = Standing {
            agent: AGENT.to_owned(),
            lifecycle: Some("live".to_owned()),
            status: "idle".to_owned(),
            is_held: true,
            presentation: 3,
            queue: vec![
                Queueing::Message {
                    id: raw(&ENTRY),
                    text: NAME.to_owned(),
                    is_displayed: true,
                    images: 2,
                    goes_in: Some("next_step".to_owned()),
                },
                Queueing::Compaction {
                    id: raw(&ENTRY),
                    instructions: Some(MESSAGE.to_owned()),
                    goes_in: None,
                },
            ],
        };
        assert_read(&written, expected);
        let removed = entry(QueueEntryKind::Compact { instructions: None }, None);
        let written = queue::QueueRemoveResult {
            removed: Some(removed.clone()),
            images: content(),
        };
        let image = Attachment::Image {
            data: TOKEN.to_owned(),
            media_type: NODE.to_owned(),
        };
        let expected = Unqueued {
            removed: Some(raw(&removed)),
            images: vec![image, Attachment::Unknown],
        };
        assert_read(&written, expected);
    }

    #[test]
    fn what_became_of_a_message_is_read_as_written() {
        let admission = input::Admission {
            presentation: 3,
            starting: false,
        };
        let refusal = input::AdmissionOutcome::Refused(MESSAGE.to_owned());
        for (outcome, admitted) in [
            (
                input::AdmissionOutcome::Admitted(admission),
                Some(raw(&admission)),
            ),
            (refusal, None),
        ] {
            let written = input::Admitted {
                session_id: String::new(),
                request: RequestId::Number(7),
                agent: AGENT.parse().unwrap(),
                outcome,
            };
            let expected = Admission {
                request: raw(&7),
                outcome: AdmissionOutcome { admitted },
            };
            assert_read(&written, expected);
        }
        for (outcome, fence, refused) in [
            (input::CancelOutcome::Fence(4), Some(4), None),
            (
                input::CancelOutcome::Refused(NAME.to_owned()),
                None,
                Some(NAME.to_owned()),
            ),
        ] {
            let written = input::Cancelled {
                session_id: String::new(),
                agent: AGENT.parse().unwrap(),
                outcome,
            };
            let expected = Stopped {
                agent: AGENT.to_owned(),
                outcome: StopOutcome { fence, refused },
            };
            assert_read(&written, expected);
        }
    }

    #[test]
    fn a_replay_is_read_as_written() {
        let start = subscribe::JournalStart {
            session_id: String::new(),
            after_ord: Some(3),
        };
        let after_ord = Some(3);
        assert_read(&start, ReplayStart { after_ord });
        let saved = subscribe::JournalSaved {
            session_id: String::new(),
            ord: 3,
            later: 2,
        };
        let later = Some(2);
        assert_read(&saved, SavedUpTo { ord: 3, later });
        let written = subscribe::SubscribeResult {
            log_version: Some(4),
            next_ord: Some(9),
        };
        let expected = Subscribed {
            log_version: Some(4),
            next_ord: Some(9),
        };
        assert_read(&written, expected);
        let records = vec![(3, MESSAGE.to_owned())];
        let written = ukai_protocol::Records {
            records: records.clone(),
            more: true,
        };
        let has_more = true;
        assert_read(&written, Page { records, has_more });
    }

    #[test]
    fn a_workplace_is_read_as_written() {
        let id = json!({ "provider": NAME, "id": NODE });
        let model = json!({ "id": id, "context_window": 1, "vision": true });
        let config = json!({ "generation": 0, "model": model, "settings": { "thinking": "off", "fast": false }, "workflow": false,
            "mode": { "id": NAME }, "cwd": NODE });
        let written: config::AgentConfig = serde_json::from_value(config).unwrap();
        let written = config::ConfigState {
            session_id: String::new(),
            agent: AGENT.parse().unwrap(),
            config: Some(written),
        };
        let news: ConfigNews = from_str(&to_string(&written).unwrap()).unwrap();
        assert_eq!(news.agent, AGENT);
        let expected = Workplace {
            cwd: NODE.to_owned(),
            mode: ModeId {
                id: NAME.to_owned(),
                plan_path: None,
            },
            model: Sight { has_vision: true },
        };
        assert_eq!(from_str(news.config.unwrap().text()), Ok(expected));
    }

    #[test]
    fn commands_are_read_as_written() {
        let info = command::CommandInfo {
            name: NAME.to_owned(),
            alias_of: None,
            description: MESSAGE.to_owned(),
            argument_hint: None,
            arguments: command::CommandArguments::Raw {
                required: false,
                name: None,
            },
            client_completion: Some(command::ClientCompletion::Themes),
            wakes_agent: false,
        };
        let commands = vec![info];
        let expected = CommandInfo {
            name: NAME.to_owned(),
            description: MESSAGE.to_owned(),
            completed_here: Some("themes".to_owned()),
        };
        let written = command::CommandList { commands };
        let commands = vec![expected];
        assert_read(&written, CommandList { commands });
        let text = NAME.to_owned();
        let outcome = command::CommandOutcome::Text { text };
        let ran = command::CommandNews::Ran { outcome };
        let text = NAME.to_owned();
        let outcome = CommandOutcome::Text { text };
        let message = MESSAGE.to_owned();
        let failed = command::CommandNews::Failed { message };
        let message = MESSAGE.to_owned();
        for (news, expected) in [
            (ran, CommandNews::Ran { outcome }),
            (failed, CommandNews::Failed { message }),
            (command::CommandNews::ContextReloaded, CommandNews::Unknown),
        ] {
            let session_id = String::new();
            let written = command::CommandNewsParams { session_id, news };
            assert_read(&written, CommandReport { news: expected });
        }
        let done = command::CommandOutcome::Completed;
        assert_read(&done, CommandOutcome::Unknown);
        let written = command::FrontendParams {
            session_id: String::new(),
            request: command::FrontendRequest::ResetSession,
        };
        let kind = "reset_session".to_owned();
        let request = CommandWish {
            kind,
            name: None,
            question: None,
        };
        assert_read(&written, CommandWants { request });
    }

    #[test]
    fn what_a_dialog_needs_is_read_as_written() {
        let text = || MESSAGE.to_owned();
        let model = ModelId::new(NAME, NODE);
        let rewind_offer = rewind::RewindOffer {
            rewind: 1,
            targets: vec![
                rewind::RewindTarget::Prompt {
                    text: Some(text()),
                    cut_off: true,
                },
                rewind::RewindTarget::PlanningSession,
            ],
        };
        let prompt = GoBack::Prompt {
            text: Some(text()),
            is_cut_off: true,
        };
        let targets = vec![prompt, GoBack::Planning];
        assert_read(&rewind_offer, Offer { rewind: 1, targets });
        let forked = rewind::RewindResult::Forked { draft: text() };
        assert_read(&forked, Rewound::Forked { draft: text() });
        let content = plan::PlanContent {
            path: text(),
            content: text(),
        };
        assert_read(&content, PlanText { content: text() });
        assert_read(&plan::Approved::Cancelled, Approval::Cancelled);
        let news = |news| aside::AsideNewsParams {
            session_id: text(),
            aside: 2,
            news,
        };
        for (written, news_read) in [
            (
                aside::AsideNews::Text { text: text() },
                AsideNews::Text { text: text() },
            ),
            (aside::AsideNews::Discard, AsideNews::Discard),
            (aside::AsideNews::Done, AsideNews::Done),
            (
                aside::AsideNews::Error { message: text() },
                AsideNews::Error { message: text() },
            ),
        ] {
            let expected = AsideReport {
                aside: 2,
                news: news_read,
            };
            assert_read(&news(written), expected);
        }
        let field = login::LoginPrompt::Input {
            prompt: text(),
            secret: true,
            default: Some(text()),
        };
        let field_read = LoginPrompt::Input {
            prompt: text(),
            is_secret: true,
            offered: Some(text()),
        };
        let option = login::LoginOption {
            id: text(),
            label: text(),
            detail: None,
            section: Some(text()),
        };
        let choice = login::LoginPrompt::Choice {
            prompt: text(),
            options: vec![option],
        };
        let option_read = LoginOption {
            id: text(),
            label: text(),
            detail: None,
            section: Some(text()),
        };
        let choice_read = LoginPrompt::Choice {
            prompt: text(),
            options: vec![option_read],
        };
        let code = login::LoginNotice::DeviceCode {
            url: text(),
            code: text(),
        };
        let code_read = LoginNotice::DeviceCode {
            url: text(),
            code: text(),
        };
        let done = login::LoginNews::Done {
            provider: text(),
            display_name: text(),
            model: Some(model.clone()),
        };
        let done_read = LoginNews::Done {
            provider: text(),
            name: text(),
            model: from_str(&to_string(&model).unwrap()).ok(),
        };
        for (written, news_read) in [
            (
                login::LoginNews::Asked {
                    question: 3,
                    prompt: field,
                },
                LoginNews::Asked {
                    question: 3,
                    prompt: field_read,
                },
            ),
            (
                login::LoginNews::Asked {
                    question: 3,
                    prompt: choice,
                },
                LoginNews::Asked {
                    question: 3,
                    prompt: choice_read,
                },
            ),
            (
                login::LoginNews::Told { notice: code },
                LoginNews::Told { notice: code_read },
            ),
            (done, done_read),
            (login::LoginNews::Cancelled, LoginNews::Cancelled),
        ] {
            let params = login::LoginNewsParams {
                session_id: text(),
                login: 4,
                news: written,
            };
            let expected = LoginReport {
                login: 4,
                news: news_read,
            };
            assert_read(&params, expected);
        }
        for (written, status) in [
            (mcp::McpStatus::Connecting, ServerStatus::Connecting),
            (mcp::McpStatus::Running, ServerStatus::Running),
            (mcp::McpStatus::Disabled, ServerStatus::Disabled),
            (mcp::McpStatus::NeedsAuth, ServerStatus::NeedsAuth),
        ] {
            let server = mcp::McpServer {
                name: text(),
                transport: text(),
                tools: 1,
                prompts: 2,
                status: written,
            };
            let list = mcp::McpList {
                servers: vec![server],
                config_error: Some(text()),
            };
            let server_read = Server {
                name: text(),
                transport: text(),
                tools: 1,
                prompts: 2,
                status,
            };
            let expected = Servers {
                servers: vec![server_read],
                config_error: Some(text()),
            };
            assert_read(&list, expected);
        }
    }

    #[test]
    fn what_is_typed_and_run_is_read_as_written() {
        let text = || MESSAGE.to_owned();
        let item = reference::ReferenceItem {
            label: text(),
            kind: text(),
            insertion: text(),
            description: None,
        };
        let items = vec![Reference {
            label: text(),
            insertion: text(),
            description: None,
        }];
        assert_read(
            &reference::ReferenceList { items: vec![item] },
            References { items },
        );
        let done = input::ShellNews::Done {
            output: text(),
            is_error: true,
        };
        let params = input::ShellNewsParams {
            session_id: text(),
            id: text(),
            news: done,
        };
        let news = ShellNews::Done {
            output: text(),
            is_error: true,
        };
        assert_read(&params, ShellReport { id: text(), news });
    }

    #[test]
    fn candidates_are_read_as_written() {
        let item = command::CompletionItem {
            label: NAME.to_owned(),
            insertion: NODE.to_owned(),
            description: Some(MESSAGE.to_owned()),
            descend: true,
        };
        let written = command::CompletionUpdate {
            session_id: String::new(),
            completion: 1,
            question: 2,
            finished: true,
            items: vec![item],
        };
        let item = CompletionItem {
            label: NAME.to_owned(),
            insertion: NODE.to_owned(),
            description: Some(MESSAGE.to_owned()),
            goes_on: true,
        };
        let raw = from_str(&to_string(&written.items[0]).unwrap()).unwrap();
        let expected = Completion {
            question: 2,
            items: vec![Scoped { raw, known: item }],
        };
        assert_read(&written, expected);
        let paths = vec![NAME.to_owned()];
        let written = files::FilesList { paths, done: true };
        let paths = vec![NAME.to_owned()];
        let is_done = true;
        assert_read(&written, Walked { paths, is_done });
        let candidate = files::PathCandidate {
            path: NAME.to_owned(),
            directory: true,
        };
        let written = files::FilesCompletion {
            candidates: vec![candidate],
        };
        let candidate = PathCandidate {
            path: NAME.to_owned(),
            is_folder: true,
        };
        let candidates = vec![candidate];
        assert_read(&written, PathCompletion { candidates });
        let text = MESSAGE.to_owned();
        let written = reference::Expansion { text: text.clone() };
        assert_read(&written, Expansion { text });
        let text = NAME.to_owned();
        let entries = vec![state::HistoryEntry {
            id: 1,
            text: text.clone(),
            sent_at_ms: None,
        }];
        let written = StateValue::InputHistory { entries };
        let entries = vec![HistoryEntry { id: 1, text }];
        assert_read(&written, History { entries });
    }

    #[test]
    fn a_body_that_was_drawn_again_is_read_as_written() {
        let written = ToolRedrawn {
            id: CALL.to_owned(),
            agent: None,
            theme: 0,
            body: ToolBody {
                body: Some(snapshot()),
                header: None,
                agent: None,
            },
        };
        let expected = Redrawn {
            id: CALL.to_owned(),
            body: Some(buffer()),
        };
        assert_read(&written, expected);
    }

    #[test_case(SessionRequest::List, ThreadsAsk::List ; "near_ones")]
    #[test_case(SessionRequest::ListAll, ThreadsAsk::ListAll ; "all")]
    #[test_case(SessionRequest::Live, ThreadsAsk::Live ; "live_ones")]
    #[test_case(
        SessionRequest::New { prompt: Some(NAME.to_owned()), focus: true },
        ThreadsAsk::New { prompt: Some(NAME.to_owned()), is_focused: true };
        "a_new_one"
    )]
    #[test_case(SessionRequest::Focus { id: NODE.to_owned() }, ThreadsAsk::Focus { id: NODE.to_owned() } ; "to_open")]
    #[test_case(SessionRequest::Delete { id: NODE.to_owned() }, ThreadsAsk::Delete { id: NODE.to_owned() } ; "no_longer")]
    #[test_case(
        SessionRequest::SetTitle { id: NODE.to_owned(), title: NAME.to_owned() },
        ThreadsAsk::Rename { id: NODE.to_owned(), title: NAME.to_owned() };
        "with_a_title"
    )]
    fn requests_for_threads_are_read_as_written(request: SessionRequest, expected: ThreadsAsk) {
        let written = UiAction::Session { request };
        let expected = ScreenAct::Session { request: expected };
        assert_read(&written, expected);
    }

    #[test]
    fn a_notice_of_a_plugin_is_read_as_written() {
        let written = UiAction::Notice {
            text: NAME.to_owned(),
            level: NoticeLevel::Error,
        };
        let expected = ScreenAct::Notice {
            text: NAME.to_owned(),
            level: "error".to_owned(),
        };
        assert_read(&written, expected);
    }
}
