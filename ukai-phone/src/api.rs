//! What crosses to the app. Times are in milliseconds since 1970.

use thiserror::Error;

/// The text is for the user.
#[derive(Clone, Debug, Error, Eq, PartialEq, uniffi::Error)]
#[uniffi(flat_error)]
pub enum CoreError {
    /// The user shut this phone out, for good.
    #[error("{0}")]
    Refused(String),
    #[error("not connected")]
    NotConnected,
    #[error("{0}")]
    Failed(String),
}

/// Why a text lets nobody in.
#[derive(Clone, Debug, Error, Eq, PartialEq, uniffi::Error)]
#[uniffi(flat_error)]
pub enum TicketError {
    #[error("This is not a code for a new device, or only a part of one.")]
    NoTicket,
    #[error(
        "This code comes from an older version of makima. Update makima on that machine, and make a new code there."
    )]
    Outdated,
    #[error(
        "This code does not say where the machine is. Check that the machine is online, and make a new code there."
    )]
    Nowhere,
}

#[derive(Clone, Debug, Error, Eq, PartialEq, uniffi::Error)]
pub enum StoreError {
    #[error("{reason}")]
    Failed { reason: String },
}

impl From<uniffi::UnexpectedUniFFICallbackError> for StoreError {
    fn from(error: uniffi::UnexpectedUniFFICallbackError) -> Self {
        Self::Failed {
            reason: error.reason,
        }
    }
}

/// Keeps the key of this phone and what it knows. The app encrypts it.
#[uniffi::export(with_foreign)]
pub trait Store: Send + Sync {
    fn load(&self) -> Result<Option<Vec<u8>>, StoreError>;
    /// In place of what was there. Empty once the machines are forgotten.
    fn save(&self, bytes: Vec<u8>) -> Result<(), StoreError>;
}

/// Called on a thread of the core, one call after the other. A call that takes long holds up all
/// others.
#[uniffi::export(with_foreign)]
pub trait CoreListener: Send + Sync {
    fn contact(&self, contact: Contact);
    /// Everything there is, whenever something of it changed.
    fn world(&self, world: World);
    /// Something to tell once. `thread` is what it is about.
    fn notice(&self, text: String, is_error: bool, thread: Option<String>);
}

#[uniffi::export(with_foreign)]
pub trait ThreadListener: Send + Sync {
    /// Replaces everything from the index `from` on.
    fn items(&self, from: u32, items: Vec<Item>);
    /// What the agent writes now, whole. About once per frame at most.
    fn live(&self, live: Live);
    /// Everything that waits for an answer, the oldest first.
    fn asks(&self, asks: Vec<Ask>);
    fn status(&self, status: ThreadStatus);
    fn link(&self, link: ThreadLink);
    /// Once for each [`send`](crate::ThreadHandle::send).
    fn sent(&self, id: u64, outcome: Sent);
    /// A message that waited, and was taken back or its turn stopped. It is the user's again.
    fn unqueued(&self, text: String);
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct Ticket {
    pub node: String,
    pub secret: String,
    /// Without one, the machine can be reached only on the network it was on.
    pub relay: Option<String>,
    /// Where the machine is without a relay: an ip, a colon and a port each.
    pub direct: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum Contact {
    Connecting,
    Connected {
        machine: String,
        /// Not through a relay.
        direct: bool,
    },
    /// It is tried again by itself.
    Lost {
        since_ms: u64,
        reason: String,
    },
    /// Nothing is tried any more.
    Refused {
        reason: String,
    },
}

#[derive(Clone, Debug, Default, Eq, PartialEq, uniffi::Record)]
pub struct World {
    pub machines: Vec<Machine>,
    pub projects: Vec<Project>,
    /// The newest first.
    pub threads: Vec<Thread>,
    /// What the user has to do about the machine that answers.
    pub warning: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct Machine {
    pub id: String,
    pub name: String,
    pub online: bool,
    /// A phone or a browser, on which nothing runs.
    pub client_only: bool,
    pub is_this_phone: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct Project {
    pub id: String,
    pub name: String,
    pub machine: String,
    pub path: String,
    pub copies: Vec<ProjectCopy>,
    /// Copies on their way.
    pub copying: Vec<Copying>,
    /// Machines on which its folder is gone.
    pub missing: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct ProjectCopy {
    pub machine: String,
    pub path: String,
    pub from: String,
    pub copied_at_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct Copying {
    pub machine: String,
    pub bytes: u64,
    pub total: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct Thread {
    pub id: String,
    pub machine: String,
    pub project: Option<String>,
    pub title: String,
    pub cwd: String,
    pub updated_at_ms: u64,
    pub state: ThreadState,
    /// Whether its machine is. The rest is as last heard otherwise.
    pub online: bool,
    /// Its folder is gone.
    pub read_only: bool,
    /// Tool calls that go on in the background.
    pub jobs: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum ThreadState {
    Copying {
        bytes: u64,
        total: u64,
    },
    /// Without a worker. The next message starts one.
    Resting,
    Idle,
    Working,
    WaitsForPermission,
    WaitsForAnswer,
    Failed {
        reason: String,
    },
}

/// Where a message goes.
#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct Route {
    /// Without the mentions.
    pub text: String,
    pub project: Option<String>,
    pub machine: String,
    /// The user named the machine, here or in the text.
    pub machine_chosen: bool,
    pub place: Placement,
    pub warning: Option<String>,
    pub machines: Vec<MachineChoice>,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct MachineChoice {
    pub machine: String,
    pub name: String,
    pub place: Placement,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum Placement {
    Primary,
    HasCopy,
    /// [`Core::copy_plan`](crate::Core::copy_plan) says how big.
    WillCopy,
    /// There is no project to place.
    Scratch,
    Offline,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct CopyPlan {
    /// The machine that would send it.
    pub from: String,
    pub files: u64,
    pub bytes: u64,
    pub warnings: Vec<String>,
    /// The question to the user, if there is more to ask than the size.
    pub question: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct Model {
    /// As in `provider/model`.
    pub id: String,
    pub provider: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, uniffi::Record)]
pub struct NewThread {
    /// It may still have mentions.
    pub text: String,
    pub project: Option<String>,
    /// Only one that the user chose.
    pub machine: Option<String>,
    /// The machine's default when absent.
    pub model: Option<String>,
    /// The machine to copy the project from, as [`Started::ChooseSource`] offers them.
    #[uniffi(default = None)]
    pub copy_from: Option<String>,
    /// The user agreed to the copy.
    #[uniffi(default = false)]
    pub confirmed: bool,
}

/// What came of starting a thread. Two of them ask first, and nothing was started then.
#[derive(Clone, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum Started {
    Thread {
        machine: String,
        id: String,
    },
    /// Start `next` once the user agreed.
    ConfirmCopy {
        next: NewThread,
        plan: CopyPlan,
    },
    /// Start `next` with one of these in `copy_from`. They may be older or differ.
    ChooseSource {
        next: NewThread,
        reason: String,
        copies: Vec<ProjectCopy>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum Item {
    User {
        text: String,
        images: u32,
    },
    Agent {
        text: String,
    },
    Thinking {
        text: String,
    },
    Note {
        text: String,
        is_error: bool,
    },
    Tool {
        /// For [`tool_body`](crate::ThreadHandle::tool_body).
        call: String,
        name: String,
        header: String,
        state: ToolState,
        /// The last lines of what it printed so far, and the first ones once it is done.
        lines: Vec<String>,
        /// Only of calls that ended while the thread was open.
        duration_ms: Option<u64>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum ToolState {
    Running,
    Done,
    Failed,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, uniffi::Record)]
pub struct Live {
    pub text: String,
    pub thinking: String,
    /// The provider failed, and is asked again.
    pub retry: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, uniffi::Record)]
pub struct ThreadStatus {
    pub working: bool,
    /// What waits, in the order it goes in.
    pub queued: Vec<Queued>,
    /// Why the last turn came to nothing.
    pub failure: Option<String>,
}

/// A message, or a compaction, that the agent does not have yet.
#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct Queued {
    /// For [`delete_queued`](crate::ThreadHandle::delete_queued) and
    /// [`edit_queued`](crate::ThreadHandle::edit_queued).
    pub id: String,
    pub text: String,
    /// The app has no place for them, so such a message can only be deleted.
    pub images: u32,
    /// Tells the user when it goes in, if the machine says so.
    pub waits: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum ThreadLink {
    Opening,
    Ready,
    /// The folder of the thread is gone, so nothing can be sent.
    ReadOnly,
    /// It is tried again by itself.
    Lost {
        since_ms: u64,
        reason: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum Sent {
    /// The agent has it, or it waits in its queue.
    Taken,
    /// It is the user's again.
    Returned { text: String, reason: String },
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum Ask {
    Permission {
        id: String,
        /// The agent that asks, unless it is the main one.
        from: Option<String>,
        tool: String,
        /// What it wants to run.
        scope: String,
        choices: Vec<PermissionChoice>,
    },
    Question {
        id: String,
        from: Option<String>,
        questions: Vec<Question>,
    },
    /// The user has to do something elsewhere, and then says so with
    /// [`answer_other`](crate::ThreadHandle::answer_other).
    Other {
        id: String,
        from: Option<String>,
        text: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Enum)]
pub enum PermissionChoice {
    AllowOnce,
    AllowThread,
    AllowProject,
    AllowAlways,
    Deny,
    /// Tells the agent what to do instead. Always possible, and never among the choices.
    DenyWithGuidance {
        guidance: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct Question {
    /// In Markdown.
    pub text: String,
    pub many: bool,
    pub options: Vec<QuestionOption>,
}

#[derive(Clone, Debug, Eq, PartialEq, uniffi::Record)]
pub struct QuestionOption {
    pub label: String,
    pub description: Option<String>,
}
