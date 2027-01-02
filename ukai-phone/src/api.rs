//! What crosses to the app: the views and actions of the core, where their documentation is, and
//! [`Core`]. The compiler checks that the types here are those of the core.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    thread,
};

use flume::Sender;
use serde_json::{from_str, json};
use thiserror::Error;
pub use ukai_core_host::{
    Action, ComposeAction, DialogAction, Key, NewThreadAction, PermissionChoice, QuestionId, Raw,
    RevokeAction, SessionAction as ThreadAction, SourceAnswer, Time, View, Written,
    view::{
        Agent, Answers, Ask, Attached, Choice, Contact, Copying, Dialog, DialogField, DialogKind,
        DialogOption, Draft, Fate, Field, Item, Live, Machine, MachineChoice, MadeCall, Milestone,
        Model, NewThread, Notice, Place, Placement, PlanChoice, PlanOffer, Project, ProjectCopy,
        Question, QuestionOption, Queued, Reference, Revocation, SessionLink as ThreadLink,
        SessionPart as ThreadPart, Setup, Spent, StartQuestion, Status, Surface, Task,
        ThinkingChoice, Thread, ThreadState, ToolState, Used, Waiting,
    },
};
use ukai_core_host::{Input, Screen, Start, fresh_seed, view::plain};

use crate::shell::{self, Asking, NO_CORE, Order};

const THREAD_NAME: &str = "ukai-phone";
/// What a worker folds of a call's output, by kind of tool. A phone opens a call to see all of it.
const TOOL_KINDS: [&str; 9] = [
    "bash",
    "code_execution",
    "task_spawn",
    "index",
    "grep",
    "read",
    "write",
    "web",
    "other",
];
const ALL_LINES: usize = 100_000;

/// The text is for the user.
#[derive(Clone, Debug, Error, Eq, PartialEq, uniffi::Error)]
#[uniffi(flat_error)]
pub enum CoreError {
    #[error("{0}")]
    Failed(String),
}

#[derive(Clone, Debug, Error, Eq, PartialEq, uniffi::Error)]
pub enum StoreError {
    /// It may work later.
    #[error("{reason}")]
    Failed { reason: String },
    /// What was stored is lost for good.
    #[error("{reason}")]
    Gone { reason: String },
}

impl From<uniffi::UnexpectedUniFFICallbackError> for StoreError {
    fn from(error: uniffi::UnexpectedUniFFICallbackError) -> Self {
        Self::Failed {
            reason: error.reason,
        }
    }
}

/// Keeps texts by the names of their slots, which hold the key of this phone and what it knows. The
/// app encrypts them.
#[uniffi::export(with_foreign)]
pub trait Store: Send + Sync {
    /// Nothing runs until this worked, or said that all is gone. It is tried again and again.
    fn load(&self) -> Result<HashMap<String, String>, StoreError>;
    /// In place of what was in the slot. Without a text it is emptied. Called on any thread, one
    /// call after the other.
    fn save(&self, slot: String, text: Option<String>) -> Result<(), StoreError>;
}

/// Called on the thread of the core, which waits for it.
#[uniffi::export(with_foreign)]
pub trait Listener: Send + Sync {
    fn show(&self, views: Vec<View>);
    /// The core ended by a mistake. What it showed of threads and forms counts for nothing, and the
    /// next one shows all of it from the beginning.
    fn begin_anew(&self);
}

/// {text} with the text that plugins draw in place of each of its {references}.
#[uniffi::export]
#[must_use]
pub fn plain_text(text: String, references: Vec<Reference>) -> String {
    plain(&text, &references).into_owned()
}

/// One for the whole app.
#[derive(uniffi::Object)]
pub struct Core {
    orders: Sender<Order>,
}

#[uniffi::export]
impl Core {
    /// `name` is what other devices call this phone until the user says something else.
    #[uniffi::constructor]
    #[must_use]
    pub fn new(name: String, store: Arc<dyn Store>, listener: Arc<dyn Listener>) -> Arc<Self> {
        let start = Start {
            stored: BTreeMap::new(),
            text: String::new(),
            is_served: false,
            seed: fresh_seed(),
            screen: Screen {
                name,
                needs_relay: false,
                is_rich: false,
                has_milestones: false,
                themes: Vec::new(),
                own_menus: Vec::new(),
                appearance: appearance(),
            },
        };
        let (orders, received) = flume::unbounded();
        let spawned = thread::Builder::new()
            .name(THREAD_NAME.to_owned())
            .spawn(move || shell::run(start, store, listener, &received));
        if let Err(error) = spawned {
            tracing::error!(%error, "the core has no thread");
        }
        Arc::new(Self { orders })
    }

    /// The user did something. Questions are asked with [`Self::ask`], and one in an action is
    /// answered to nobody.
    pub fn act(&self, action: Action) {
        self.give(Input::Act(action));
    }

    /// The app is on screen, or still there and on another network.
    pub fn awake(&self) {
        self.give(Input::Awake);
    }

    /// The app went to the background. What is being sent still goes out.
    pub fn asleep(&self) {
        self.give(Input::Asleep);
    }

    /// Asks the daemon, in the shape of `ukai_protocol::Request`.
    pub async fn ask(&self, method: String, params: Raw) -> Result<Raw, CoreError> {
        let ask = |question| Action::Ask {
            question: Some(question),
            method,
            params,
        };
        self.answer_to(Box::new(ask)).await
    }

    /// One of [`Draft::pictures`] of a thread, as its `type` and its `data` in base64.
    pub async fn attachment(&self, thread: String, id: u32) -> Result<Raw, CoreError> {
        let ask = move |question| Action::Thread {
            thread,
            act: ThreadAction::Attachment { question, id },
        };
        self.answer_to(Box::new(ask)).await
    }

    /// Why a text lets this phone in nowhere, or nothing if it has a code in it.
    #[must_use]
    pub fn ticket_problem(&self, text: String, needs_relay: bool) -> Option<String> {
        ukai_core_host::ticket_problem(&text, needs_relay)
    }
}

impl Core {
    fn give(&self, input: Input) {
        let _ = self.orders.send(Order::Input(input));
    }

    async fn answer_to(&self, ask: Asking) -> Result<Raw, CoreError> {
        let (reply, answer) = flume::bounded(1);
        let _ = self.orders.send(Order::Ask { ask, reply });
        let answer = answer.into_recv_async().await;
        let answer = answer.unwrap_or_else(|_| Err(NO_CORE.to_owned()));
        answer.map_err(CoreError::Failed)
    }
}

/// In the shape of `makima_protocol::tool::Appearance`. Bodies come as plain text, so no colour
/// matters.
fn appearance() -> Raw {
    let output_lines: BTreeMap<&str, usize> = TOOL_KINDS.map(|kind| (kind, ALL_LINES)).into();
    let appearance = json!({
        "syntax": { "name": null, "author": null, "settings": {}, "scopes": [] },
        "colors": {},
        "output_lines": output_lines,
    });
    from_str(&appearance.to_string()).unwrap_or_default()
}

uniffi::custom_type!(Time, u64, {
    remote,
    lower: |time| time.0,
    try_lift: |ms| Ok(Time(ms)),
});
uniffi::custom_type!(QuestionId, u32, {
    remote,
    lower: |question| question.0,
    try_lift: |number| Ok(QuestionId(number)),
});
uniffi::custom_type!(Key, Vec<u8>, {
    remote,
    lower: |key| key.0.to_vec(),
    try_lift: |bytes| Ok(Key(bytes.as_slice().try_into()?)),
});
// JSON.
uniffi::custom_type!(Raw, String, {
    remote,
    lower: |raw| raw.text().to_owned(),
    try_lift: |text| Ok(from_str(&text)?),
});

#[uniffi::remote(Enum)]
pub enum Action {
    Enroll {
        ticket: String,
        name: String,
        key: Key,
    },
    Rename {
        name: String,
    },
    Forget,
    Ask {
        question: Option<QuestionId>,
        method: String,
        params: Raw,
    },
    Revoke(RevokeAction),
    NewThread(NewThreadAction),
    Appear {
        appearance: Raw,
    },
    Resize {
        width: u16,
        height: u16,
    },
    Open {
        thread: String,
    },
    Leave {
        thread: String,
    },
    Thread {
        thread: String,
        act: ThreadAction,
    },
}

#[uniffi::remote(Enum)]
pub enum RevokeAction {
    Open { machine: String },
    Choose { key: String, is_kept: bool },
    Confirm,
    Close,
}

#[uniffi::remote(Record)]
pub struct Written {
    pub revision: u32,
    pub text: String,
    pub caret: u32,
}

#[uniffi::remote(Enum)]
pub enum NewThreadAction {
    Open { project: Option<String> },
    Close,
    Write(Written),
    Take { choice: u32 },
    Project { project: Option<String> },
    Machine { machine: Option<String> },
    Model { model: Option<String> },
    Models { refresh: bool },
    Start,
    Answer(SourceAnswer),
}

#[uniffi::remote(Enum)]
pub enum SourceAnswer {
    No,
    Copy,
    From { machine: String },
}

#[uniffi::remote(Enum)]
pub enum ThreadAction {
    Earlier,
    Agent {
        agent: Option<String>,
    },
    Tasks {
        are_shown: bool,
    },
    Look {
        call: String,
        is_seen: bool,
    },
    Click {
        call: String,
        line: Option<u32>,
    },
    Picture {
        question: QuestionId,
        item: u32,
        picture: u32,
    },
    Attachment {
        question: QuestionId,
        id: u32,
    },
    Compose(ComposeAction),
    Stop,
    Escape,
    StopAsker {
        ask: String,
    },
    PutOff,
    TakeUp,
    Cover {
        is_covered: bool,
    },
    Background,
    DeleteQueued {
        id: String,
    },
    EditQueued {
        id: String,
    },
    Permit {
        ask: String,
        choice: PermissionChoice,
    },
    Answer {
        ask: String,
        answers: Option<Vec<Vec<String>>>,
        feedback: Option<String>,
    },
    Done {
        ask: String,
    },
    Configure(Raw),
    Rewind,
    History,
    Plan,
    EditPlan,
    Dialog {
        id: u32,
        act: DialogAction,
    },
    Tier {
        model: String,
        tier: String,
        is_assigned: bool,
    },
    Surface {
        name: String,
        id: u64,
        event: Raw,
    },
    SaveLate {
        question: QuestionId,
        editor: u64,
        text: String,
    },
}

#[uniffi::remote(Enum)]
pub enum DialogAction {
    Choose { option: u32 },
    Write { text: String },
    Remove { option: u32 },
    Close,
}

#[uniffi::remote(Enum)]
pub enum ComposeAction {
    Write(Written),
    Take {
        choice: u32,
    },
    Highlight {
        choice: u32,
    },
    Recall {
        is_older: bool,
    },
    Unrecall,
    Attach {
        id: u32,
        name: String,
        media_type: String,
        bytes: u64,
    },
    Attached {
        id: u32,
        data: String,
    },
    Unreadable {
        id: u32,
        reason: String,
    },
    Detach {
        id: u32,
    },
    Send,
    Unhold,
}

#[uniffi::remote(Enum)]
pub enum PermissionChoice {
    AllowOnce,
    AllowSession,
    AllowProject,
    AllowAlways,
    Deny,
    DenyWithGuidance { guidance: String },
    DenyProject,
    DenyAlways,
}

#[uniffi::remote(Enum)]
pub enum View {
    Contact(Contact),
    Name(String),
    Machines(Vec<Machine>),
    Projects(Vec<Project>),
    Threads(Vec<Thread>),
    Warning(Option<String>),
    Revocation(Option<Revocation>),
    NewThread(Option<NewThread>),
    Thread { thread: String, part: ThreadPart },
    Notice(Notice),
    Go(Place),
}

#[uniffi::remote(Enum)]
pub enum Contact {
    Out {
        has_ticket: bool,
        problem: Option<String>,
    },
    Enrolling,
    Connecting,
    Connected {
        machine: String,
        is_direct: bool,
    },
    Lost {
        since: Time,
        reason: String,
    },
    Refused {
        reason: String,
    },
}

#[uniffi::remote(Record)]
pub struct Notice {
    pub text: String,
    pub is_error: bool,
    pub thread: Option<String>,
    pub is_kept: bool,
}

#[uniffi::remote(Enum)]
pub enum Place {
    Thread { thread: String },
    NewThread,
}

#[uniffi::remote(Record)]
pub struct Machine {
    pub id: String,
    pub name: String,
    pub is_online: bool,
    pub is_client: bool,
    pub answers: bool,
    pub is_this_device: bool,
    pub problem: Option<String>,
}

#[uniffi::remote(Record)]
pub struct Revocation {
    pub machine: String,
    pub name: String,
    pub fates: Vec<Fate>,
    pub goes_on: String,
    pub after_keeping: Option<String>,
    pub is_asking: bool,
}

#[uniffi::remote(Record)]
pub struct Fate {
    pub key: String,
    pub label: String,
    pub is_kept: bool,
}

#[uniffi::remote(Record)]
pub struct Project {
    pub id: String,
    pub name: String,
    pub machine: String,
    pub path: String,
    pub copies: Vec<ProjectCopy>,
    pub copying: Vec<Copying>,
    pub missing: Vec<String>,
}

#[uniffi::remote(Record)]
pub struct ProjectCopy {
    pub machine: String,
    pub path: String,
    pub from: String,
    pub copied_at: Time,
    pub is_made_by_ukai: bool,
}

#[uniffi::remote(Record)]
pub struct Copying {
    pub machine: String,
    pub bytes: u64,
    pub total: u64,
}

#[uniffi::remote(Record)]
pub struct Thread {
    pub id: String,
    pub machine: String,
    pub project: Option<String>,
    pub title: String,
    pub cwd: String,
    pub updated_at: Time,
    pub state: ThreadState,
    pub is_online: bool,
    pub is_read_only: bool,
    pub jobs: u64,
}

#[uniffi::remote(Enum)]
pub enum ThreadState {
    Copying { bytes: u64, total: u64 },
    Resting,
    Idle,
    Working,
    WaitsForPermission,
    WaitsForAnswer,
    Failed { reason: String },
}

#[uniffi::remote(Record)]
pub struct Field {
    pub revision: u32,
    pub text: String,
    pub caret: u32,
}

#[uniffi::remote(Record)]
pub struct Choice {
    pub label: String,
    pub detail: String,
}

#[uniffi::remote(Record)]
pub struct NewThread {
    pub field: Field,
    pub choices: Vec<Choice>,
    pub project: Option<String>,
    pub machine: Option<String>,
    pub is_machine_chosen: bool,
    pub machines: Vec<MachineChoice>,
    pub model: Option<String>,
    pub models: Option<Vec<Model>>,
    pub warnings: Vec<String>,
    pub problem: Option<String>,
    pub is_starting: bool,
    pub question: Option<StartQuestion>,
}

#[uniffi::remote(Record)]
pub struct MachineChoice {
    pub machine: String,
    pub name: String,
    pub placement: Placement,
}

#[uniffi::remote(Enum)]
pub enum Placement {
    Primary,
    HasCopy,
    WillCopy { bytes: Option<u64> },
    Scratch,
    Offline,
}

#[uniffi::remote(Record)]
pub struct Model {
    pub id: String,
    pub provider: String,
}

#[uniffi::remote(Enum)]
pub enum StartQuestion {
    Copy {
        from: String,
        files: u64,
        bytes: u64,
        warnings: Vec<String>,
        question: Option<String>,
    },
    ChooseSource {
        reason: String,
        copies: Vec<ProjectCopy>,
    },
}

#[uniffi::remote(Enum)]
pub enum ThreadPart {
    Link(ThreadLink),
    Title(String),
    Agents {
        agents: Vec<Agent>,
        shown: Option<String>,
    },
    Items {
        total: u32,
        at: u32,
        items: Vec<Item>,
    },
    Live(Live),
    Body {
        call: String,
        text: String,
        styled: Option<Raw>,
        header: Option<Raw>,
    },
    Asks(Vec<Ask>),
    Answers(Answers),
    Status(Status),
    Waiting(Waiting),
    Draft(Draft),
    Setup(Setup),
    Dialog(Option<Dialog>),
    Tasks(Vec<Task>),
    Surface(Surface),
}

#[uniffi::remote(Record)]
pub struct Task {
    pub agent: String,
    pub call: Option<String>,
    pub name: String,
    pub depth: u32,
    pub is_over: Option<bool>,
    pub has_failed: bool,
    pub last: String,
    pub context_size: u32,
    pub began: Option<String>,
}

#[uniffi::remote(Enum)]
pub enum ThreadLink {
    Opening,
    Ready,
    ReadOnly,
    Lost { since: Time, reason: String },
}

#[uniffi::remote(Record)]
pub struct Agent {
    pub id: String,
    pub name: String,
}

#[uniffi::remote(Record)]
pub struct Reference {
    pub start: u32,
    pub end: u32,
    pub text: String,
    pub look: Raw,
}

#[uniffi::remote(Enum)]
pub enum Item {
    User {
        text: String,
        pictures: u32,
        #[uniffi(default = [])]
        references: Vec<Reference>,
    },
    Agent {
        text: String,
        writer: Option<String>,
        pictures: u32,
    },
    Thinking {
        text: String,
        writer: Option<String>,
    },
    Note {
        text: String,
        is_error: bool,
    },
    SystemNote {
        text: String,
    },
    Tool {
        call: String,
        name: String,
        header: String,
        state: ToolState,
        lines: Vec<String>,
        duration_ms: Option<u64>,
        annotation: Option<String>,
        output_lines: u32,
        made: Vec<MadeCall>,
        shows_made: bool,
        #[uniffi(default = None)]
        spent: Option<Spent>,
        #[uniffi(default = 0)]
        made_before: u32,
    },
    Milestone(Milestone),
}

#[uniffi::remote(Enum)]
pub enum Milestone {
    Stopped,
    WentBack {
        turn: u32,
    },
    Compaction {
        call: String,
        state: ToolState,
        strategy: Option<String>,
        before: Option<u32>,
        after: Option<u32>,
        summary: String,
        error: Option<String>,
    },
    Result {
        agent: String,
        from: String,
        text: String,
        output: Raw,
    },
    Post {
        text: String,
        level: String,
        agent: Option<String>,
    },
    Plan {
        path: String,
        text: String,
    },
}

#[uniffi::remote(Record)]
pub struct Used {
    pub input: u32,
    pub output: u32,
    pub cost: Option<u64>,
    pub is_total: bool,
}

#[uniffi::remote(Record)]
pub struct Spent {
    pub used: Option<Used>,
    pub noted: Option<String>,
    pub model: Option<String>,
}

#[uniffi::remote(Record)]
pub struct MadeCall {
    pub call: String,
    pub depth: u32,
    pub name: String,
    pub header: String,
    pub state: ToolState,
    pub annotation: Option<String>,
    pub output_lines: u32,
    pub shows_made: bool,
    #[uniffi(default = None)]
    pub spent: Option<Spent>,
    #[uniffi(default = 0)]
    pub made_before: u32,
}

#[uniffi::remote(Enum)]
pub enum ToolState {
    Running,
    Done,
    Failed,
}

#[uniffi::remote(Record)]
pub struct Live {
    pub is_anew: bool,
    pub text: String,
    pub thinking: String,
    pub writer: Option<String>,
    pub thinker: Option<String>,
    pub coming: Vec<String>,
    pub retry: Option<String>,
}

#[uniffi::remote(Enum)]
pub enum Answers {
    Taken,
    Early,
    Writing,
}

#[uniffi::remote(Enum)]
pub enum Ask {
    Permission {
        id: String,
        from: Option<String>,
        tool: String,
        scopes: Vec<String>,
        choices: Vec<PermissionChoice>,
    },
    Question {
        id: String,
        from: Option<String>,
        questions: Vec<Question>,
    },
    Other {
        id: String,
        from: Option<String>,
        text: String,
    },
}

#[uniffi::remote(Record)]
pub struct Question {
    pub text: String,
    pub takes_many: bool,
    pub options: Vec<QuestionOption>,
}

#[uniffi::remote(Record)]
pub struct QuestionOption {
    pub label: String,
    pub description: Option<String>,
}

#[uniffi::remote(Record)]
pub struct Status {
    pub is_working: bool,
    pub failure: Option<String>,
    #[uniffi(default = false)]
    pub has_plan: bool,
}

#[uniffi::remote(Record)]
pub struct Waiting {
    pub sending: Vec<String>,
    pub queued: Vec<Queued>,
    pub is_moving: bool,
}

#[uniffi::remote(Record)]
pub struct Queued {
    pub id: String,
    pub text: String,
    pub pictures: u32,
    pub goes_in: Option<String>,
}

#[uniffi::remote(Record)]
pub struct Draft {
    pub field: Field,
    pub choices: Vec<Choice>,
    pub pictures: Vec<Attached>,
    pub is_held: bool,
    pub is_earlier: bool,
}

#[uniffi::remote(Record)]
pub struct Attached {
    pub id: u32,
    pub name: String,
    pub is_read: bool,
}

#[uniffi::remote(Record)]
pub struct ThinkingChoice {
    pub setting: Raw,
    pub label: String,
    pub is_chosen: bool,
}

#[uniffi::remote(Record)]
pub struct Setup {
    pub config: Option<Raw>,
    pub allows_everything: bool,
    pub thinking: Vec<ThinkingChoice>,
    pub modes: Raw,
    pub models: Raw,
    pub tiers: Raw,
}

#[uniffi::remote(Record)]
pub struct Dialog {
    pub id: u32,
    pub kind: DialogKind,
    pub title: String,
    pub text: String,
    pub url: Option<String>,
    pub field: Option<DialogField>,
    pub options: Vec<DialogOption>,
    pub is_waiting: bool,
    #[uniffi(default = None)]
    pub plan: Option<PlanOffer>,
    #[uniffi(default = false)]
    pub removes: bool,
}

#[uniffi::remote(Record)]
pub struct PlanOffer {
    pub choices: Vec<PlanChoice>,
    pub model: String,
    pub staged: Option<Raw>,
    pub is_parallel: bool,
}

#[uniffi::remote(Enum)]
pub enum PlanChoice {
    Refine,
    Clear,
    Implement,
    Model,
    CurrentModel,
    Parallel,
    Edit,
}

#[uniffi::remote(Enum)]
pub enum DialogKind {
    Rewind,
    Plan,
    Model,
    Login,
    Servers,
    History,
}

#[uniffi::remote(Record)]
pub struct DialogField {
    pub prompt: String,
    pub text: String,
    pub is_secret: bool,
}

#[uniffi::remote(Record)]
pub struct DialogOption {
    pub label: String,
    pub detail: Option<String>,
    pub section: Option<String>,
    pub is_on: Option<bool>,
}

#[uniffi::remote(Record)]
pub struct Surface {
    pub name: String,
    pub id: u64,
    pub state: Option<Raw>,
}

#[cfg(test)]
mod tests {
    use makima_protocol::tool::Appearance;

    use super::*;

    #[test]
    fn a_worker_reads_how_much_to_show() {
        let appearance: Appearance = from_str(appearance().text()).unwrap();
        assert_eq!(appearance.output_lines.len(), TOOL_KINDS.len());
    }
}
