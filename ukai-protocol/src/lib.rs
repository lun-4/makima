//! The ukai protocol: JSON-RPC 2.0, one message per line. A client says hello, then sends requests,
//! and the daemon sends [`Event`]s in between.
//!
//! A connection on which [`Request::OpenThread`] was answered is a channel to that thread from then
//! on: lines of the worker protocol both ways, after the worker's hello, and nothing else. It ends
//! with the connection. A client opens a connection for each thread that it follows.

pub mod mentions;

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const PROTOCOL_VERSION: u32 = 1;
/// In [`Invitation::qr`].
pub const DARK_MODULE: &str = "#";
pub const HELLO: &str = "_ukai/hello";
pub const EVENT: &str = "_ukai/event";
pub const REFUSED_CODE: i64 = -32001;
pub const FAILED_CODE: i64 = -32000;
/// How many bytes of the SHA-256 of its token name a login.
pub const LOGIN_BYTES: usize = 8;
/// The primary is offline, but another copy may serve as the source. For a thread, the error's data
/// is the list of [`CopyInfo`]s to choose from.
pub const PRIMARY_OFFLINE_CODE: i64 = -32002;
/// The copy that a thread needs has to be confirmed. The error's data is its [`CopyPlan`].
pub const CONFIRM_CODE: i64 = -32004;
/// The daemon does not have the session, and never will from this request. After any other failure of
/// [`Request::TakeThread`] it may.
pub const NOT_TAKEN_CODE: i64 = -32003;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Hello {
    pub protocol_version: u32,
    pub token: String,
    /// What other clients call this one, as in "answered on phone".
    pub client: String,
    /// It shows no [`Event::Push`] to the user, so it is sent none, and those that wait are left to
    /// a client that does. Whoever does not say it gets them.
    #[serde(default)]
    pub ignores_pushes: bool,
    /// Of a browser whose `token` is a login code: the token that it had before, whose login the
    /// daemon ends once the code is used up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Welcome {
    pub protocol_version: u32,
    pub makima_version: String,
    pub node: String,
    /// For a browser whose hello had a login code, which this used up. It shows this from now on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_token: Option<String>,
}

/// Why a daemon turns a client away.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum Refusal {
    #[error("the first message must be a hello")]
    HelloRequired,
    #[error("wrong daemon token")]
    WrongToken,
    #[error(
        "the daemon speaks ukai protocol {daemon} and this client {client}; update one of them"
    )]
    ProtocolVersion { daemon: u32, client: u32 },
}

macro_rules! requests {
    ($($method:literal => $name:ident {
        $($(#[$meta:meta])* $field:ident: $ty:ty),* $(,)?
    } -> $answer:ty
        $(, $mark:ident)*;)*) => {
        #[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
        #[serde(tag = "method", content = "params")]
        pub enum Request {
            $(
                #[serde(rename = $method)]
                $name { $($(#[$meta])* $field: $ty),* },
            )*
        }

        impl Request {
            #[must_use]
            pub fn is(&self, mark: Mark) -> bool {
                let marks: &[Mark] = match self {
                    $(Self::$name { .. } => &[$(Mark::$mark),*],)*
                };
                marks.contains(&mark)
            }
        }

        /// Every [`Request`] as a type of its own, which knows its answer.
        pub mod ask {
            use super::{
                Asks, BrowserLogin, CommandInfo, CopyPlan, GivenThread, Invitation, Message, ModelInfo, NewThread,
                NodeInfo, PluginsInfo, ProjectInfo, Records, Request,
                RevocationImpact, Route, StartedThread, ThreadInfo,
            };

            $(
                pub struct $name { $(pub $field: $ty),* }

                impl Asks<$answer> for $name {
                    fn into_request(self) -> Request {
                        let Self { $($field),* } = self;
                        Request::$name { $($field),* }
                    }
                }
            )*
        }
    };
}

/// What asks the daemon for a `T`.
pub trait Asks<T> {
    fn into_request(self) -> Request;
}

/// Whoever has any request says himself what it answers.
impl<T> Asks<T> for Request {
    fn into_request(self) -> Request {
        self
    }
}

impl<T> Asks<T> for &Request {
    fn into_request(self) -> Request {
        self.clone()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mark {
    /// The answer may take any time: a worker starts, another machine or a provider is asked, or a
    /// plugin runs.
    Slow,
    /// Every client hears [`Event::DirectoryChanged`] once it is done.
    ChangesDirectory,
    /// Carries secrets that never leave this machine. Only a client that showed the daemon's own
    /// token gets an answer: no other node, no phone and no browser.
    OwnerOnly,
}

// `"method" => Name { params } -> Answer, Mark;`
requests! {
    "_ukai/nodes/list" => ListNodes {} -> Vec<NodeInfo>;
    // Lets in one device, a machine or a phone.
    "_ukai/nodes/invite" => Invite {} -> Invitation;
    "_ukai/nodes/enroll" => Enroll { ticket: String } -> (), Slow, ChangesDirectory;
    // What a revocation with the same choices would do.
    "_ukai/nodes/impact" => RevocationImpactOf {
        node: String,
        keep_nodes: Vec<String>,
        decline_revocations: Vec<String>,
    } -> RevocationImpact;
    "_ukai/nodes/revoke" => RevokeNode {
        node: String,
        keep_nodes: Vec<String>,
        decline_revocations: Vec<String>,
    } -> (), ChangesDirectory;
    "_ukai/projects/list" => ListProjects {} -> Vec<ProjectInfo>;
    "_ukai/projects/add" => AddProject { path: String, name: Option<String> }
        -> ProjectInfo, ChangesDirectory;
    "_ukai/projects/remove" => RemoveProject { project: String } -> (), ChangesDirectory;
    "_ukai/projects/make_primary" => MakePrimary { project: String, machine: String }
        -> ProjectInfo, ChangesDirectory;
    "_ukai/projects/relocate" => RelocatePrimary { project: String, path: String }
        -> ProjectInfo, Slow, ChangesDirectory;
    "_ukai/projects/remove_copy" => RemoveCopy {
        project: String,
        machine: String,
        // Where the user was told the copy is. Another place is refused.
        path: String,
    } -> (), Slow, ChangesDirectory;
    "_ukai/transfer/plan" => PlanCopy { project: String, to: String, from: Option<String> }
        -> CopyPlan, Slow;
    // Answered with the id that [`Event::Transfer`] tells of.
    "_ukai/transfer/start" => StartCopy { project: String, to: String, from: Option<String> }
        -> String, Slow;
    // Of every machine.
    "_ukai/threads/list" => ListThreads {} -> Vec<ThreadInfo>, Slow;
    // Answered also while its project is still being copied.
    "_ukai/threads/start" => StartThread { thread: Box<NewThread> } -> StartedThread, Slow;
    // Answered once an agent has the text, or it waits for the thread's copy.
    "_ukai/threads/prompt" => PromptThread { machine: String, thread: String, text: String }
        -> (), Slow;
    // Ends the worker. The next prompt or client starts another one.
    "_ukai/threads/stop" => StopThread { machine: String, thread: String } -> (), Slow;
    // Deletes the thread with everything that was said in it.
    "_ukai/threads/delete" => DeleteThread { machine: String, thread: String } -> (), Slow;
    // Starts its worker if there is none.
    "_ukai/threads/rename" => RenameThread { machine: String, thread: String, title: String }
        -> (), Slow;
    // Reads a thread without a worker, also when its folder is gone.
    "_ukai/threads/read" => ReadThread { machine: String, thread: String, after_ord: Option<u64> }
        -> Records, Slow;
    // What a message says about where it goes.
    "_ukai/threads/route" => RouteMessage { message: Box<Message> } -> Route, Slow;
    // Makes the connection a channel, see above. The machine of the thread refuses a client that
    // speaks another version of the worker protocol.
    "_ukai/thread/open" => OpenThread {
        machine: String,
        thread: String,
        worker_protocol: u32,
    } -> (), Slow;
    // Of this machine without `machine`.
    "_ukai/models/list" => ListModels { machine: Option<String>, refresh: bool }
        -> Vec<ModelInfo>, Slow;
    // Fails when the daemon would not take the session, which whoever has it closes only then.
    "_ukai/threads/may_take" => MayTakeThread { session: String } -> (), OwnerOnly;
    // Answered once a worker of the daemon has the session open.
    "_ukai/threads/take" => TakeThread { thread: Box<GivenThread> } -> (), OwnerOnly;
    // Answered with an address that opens the web client in a browser of this machine. It works
    // once, and not for long.
    "_ukai/web/login" => LogInBrowser {} -> String;
    // Every browser of this machine has to log in again.
    "_ukai/web/logout" => LogOutBrowsers {} -> ();
    "_ukai/web/logins" => ListBrowserLogins {} -> Vec<BrowserLogin>;
    // That browser has to log in again, and the others stay. Without `login`, it is the browser
    // that asks.
    "_ukai/web/end_login" => EndBrowserLogin { login: Option<String> } -> ();
    "_ukai/plugins/list" => ListPlugins {} -> PluginsInfo;
    // Fails, and changes nothing, when what the files say cannot run.
    "_ukai/plugins/reload" => ReloadPlugins {} -> (), Slow;
    // Goes on without a `ukai.luau` that is gone, although it had a spawner or a transfer policy of
    // the user. Nothing else brings back workers without a sandbox.
    "_ukai/plugins/use_defaults" => UseDefaultPlugins {} -> (), Slow;
    "_ukai/plugins/force_release" => ForceRelease { entry: String } -> (), Slow;
    "_ukai/commands/list" => ListCommands {} -> Vec<CommandInfo>;
    // Answered with what to show, if anything.
    "_ukai/commands/run" => RunCommand { name: String, arguments: String } -> Option<String>, Slow;
}

/// A session that whoever had it saved, closed and released.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GivenThread {
    pub session: String,
    pub cwd: String,
    /// What every worker of the session is started with.
    pub flags: Vec<String>,
    pub first: FirstRun,
}

/// What only the first worker of a session is started with. It is kept nowhere.
#[derive(Clone, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct FirstRun {
    pub flags: Vec<String>,
    /// In place of the environment of the daemon.
    pub env: BTreeMap<String, String>,
}

/// Leaves the environment out, which has secrets in it.
impl fmt::Debug for FirstRun {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FirstRun")
            .field("flags", &self.flags)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NodeInfo {
    pub id: String,
    pub name: String,
    pub online: bool,
    /// The daemon that answers.
    pub this: bool,
    /// A phone or a browser. It shows threads and runs none.
    #[serde(default)]
    pub client_only: bool,
    /// Why nothing can be asked of it although it is connected. It counts as offline then. Of
    /// this one, what the user has to do for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub problem: Option<String>,
}

/// What a browser of this machine got for a login address.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BrowserLogin {
    pub id: String,
    /// When it logged in, in milliseconds since 1970. Unknown of one from before that was kept.
    pub since_ms: Option<u64>,
    /// It is connected now.
    pub online: bool,
}

/// The id of the login that {token} is, as [`BrowserLogin::id`] has it.
#[must_use]
pub fn login_of(token: &str) -> String {
    login_named(&Sha256::digest(token.as_bytes()))
}

/// The id of a login, by the SHA-256 of its token.
#[must_use]
pub fn login_named(token_hash: &[u8]) -> String {
    let named = token_hash.iter().take(LOGIN_BYTES);
    named.map(|byte| format!("{byte:02x}")).collect()
}

/// What a machine or a phone needs to become one of the user's devices.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Invitation {
    /// Lets in a machine only. Using either ticket spends both.
    pub ticket: String,
    /// Lets in a phone only.
    pub phone_ticket: String,
    /// Opens the web client on a phone with `phone_ticket`. Without one, the user has not said where
    /// phones find the page.
    pub url: Option<String>,
    /// The QR code of `url`, or else of `phone_ticket`: a string for each row, and in it a character
    /// for each module, [`DARK_MODULE`] or another one. Whoever draws it puts light around it. Empty
    /// if the text is too long for one.
    pub qr: Vec<String>,
}

impl Invitation {
    /// Run on a machine, this makes it one of the user's.
    #[must_use]
    pub fn command(&self) -> String {
        format!("makima ukai enroll {}", self.ticket)
    }
}

/// What every client says before a node is revoked: its threads run on machines that are still trusted.
pub const REVOKED_THREADS_GO_ON: &str = "Threads that it started go on until stopped.";

/// What every client says once the user keeps a machine that the revoked one leads to. One that came
/// in only through it trusts nobody else afterwards, and cannot tell who kept it.
pub const KEPT_ENROLL_AGAIN: &str = "A machine that you keep and that came in only through this one shows as offline. Enroll it again: `makima ukai invite` here, `makima ukai enroll <TICKET>` there.";

/// What revoking a node takes with it unless the user decides otherwise.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RevocationImpact {
    /// Nodes that only it or others that leave lead to. They are revoked too unless kept.
    pub introduced: Vec<String>,
    /// Nodes that it or the others that leave revoked. They stay revoked unless declined.
    pub revoked: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProjectInfo {
    pub id: String,
    pub name: String,
    pub primary: Place,
    pub copies: Vec<CopyInfo>,
    /// Machines on which the folder is gone, as far as they are online. A copy there can be made
    /// again, and a primary relocated.
    #[serde(default)]
    pub missing: Vec<String>,
}

/// A thread to start.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct NewThread {
    /// The id that the thread gets, from whoever starts it, in the form of a session's. The same
    /// one again starts nothing: it is answered with the thread that is there, so a client that
    /// heard no answer can ask again. Machines from before ignore it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Without one, `routing` decides.
    pub machine: Option<String>,
    /// A thread without a project works in a new folder of its own.
    pub project: Option<String>,
    /// Another folder than the project's.
    pub cwd: Option<String>,
    /// As in `provider/model`. The machine's saved default when absent.
    pub model: Option<String>,
    /// The first message.
    pub prompt: Option<String>,
    /// The machine to copy the project from, if it is to be copied. The primary when absent.
    pub from: Option<String>,
    /// The user agreed to the copy that [`CONFIRM_CODE`] told of.
    pub confirmed: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct StartedThread {
    pub machine: String,
    pub thread: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ThreadInfo {
    /// Also the id of its session.
    pub id: String,
    pub machine: String,
    pub project: Option<String>,
    pub cwd: String,
    pub title: String,
    /// In seconds since 1970.
    pub updated_at: u64,
    pub state: ThreadState,
    /// How many clients follow it.
    pub attached: u64,
    /// How many tool calls run in the background. They keep its worker, also when it is idle.
    #[serde(default)]
    pub jobs: u64,
    /// Whether its machine is. The rest is as last heard otherwise.
    pub online: bool,
    /// Its folder is gone, so it can only be read. See [`Self::remedy`].
    #[serde(default)]
    pub folder_missing: bool,
}

/// `None` without any.
#[must_use]
pub fn jobs_running(jobs: u64) -> Option<String> {
    match jobs {
        0 => None,
        1 => Some("1 job running".to_owned()),
        jobs => Some(format!("{jobs} jobs running")),
    }
}

/// What brings back a thread whose folder is gone.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Remedy<'a> {
    /// It worked in a copy, which can be made again with [`Request::StartCopy`].
    CopyAgain(&'a ProjectInfo),
    /// It worked in the primary, and [`Request::RelocatePrimary`] says where that is now.
    Relocate(&'a ProjectInfo),
}

impl ThreadInfo {
    /// What to say of a thread that is idle but for its calls in the background.
    #[must_use]
    pub fn jobs_only(&self) -> Option<String> {
        let is_idle = self.state == ThreadState::Idle;
        is_idle.then(|| jobs_running(self.jobs)).flatten()
    }

    /// `None` also for a thread whose folder belongs to no project.
    #[must_use]
    pub fn remedy<'a>(&self, projects: &'a [ProjectInfo]) -> Option<Remedy<'a>> {
        let id = self.project.as_ref().filter(|_| self.folder_missing)?;
        let project = projects.iter().find(|project| project.id == *id)?;
        if project.primary.machine == self.machine {
            return Some(Remedy::Relocate(project));
        }
        let mut copies = project.copies.iter();
        copies
            .any(|copy| copy.place.machine == self.machine)
            .then_some(Remedy::CopyAgain(project))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
/// Also goes between machines: a new one needs another `PEER_PROTOCOL_VERSION` in `ukai-daemon`.
pub enum ThreadState {
    /// Its project is on the way. Messages wait for that.
    Copying {
        bytes: u64,
        total: u64,
    },
    /// The next message or client starts a worker.
    Resting,
    Idle,
    Working,
    /// An agent asks for permission, or something else.
    Waiting {
        on: Ask,
    },
    Failed {
        reason: String,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Ask {
    Permission,
    Question,
}

/// A part of what a thread's journal has stored.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Records {
    /// Every record with its ord, as JSON.
    pub records: Vec<(u64, String)>,
    /// Whether there are more after the last one.
    pub more: bool,
}

/// A message as it is written, with what the user chose for it so far.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub struct Message {
    pub text: String,
    pub project: Option<String>,
    pub machine: Option<String>,
    /// The user picked the machine, so another project does not change it.
    pub machine_chosen: bool,
}

/// Where a message goes. The text has no `@project:` and `@node:` any more.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Route {
    pub text: String,
    pub project: Option<String>,
    pub machine: String,
    pub machine_chosen: bool,
    /// Something the user should know about the choice.
    pub warning: Option<String>,
    pub machines: Vec<MachineChoice>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MachineChoice {
    pub machine: String,
    pub name: String,
    pub place: Placement,
}

/// What running a thread of the project on a machine takes.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Placement {
    Primary,
    HasCopy,
    /// [`Request::PlanCopy`] says how big.
    WillCopy,
    /// There is no project to place.
    Scratch,
    Offline,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ModelInfo {
    /// As in `provider/model`.
    pub id: String,
    pub provider: String,
}

/// Something for the user, also on a phone.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Push {
    pub title: String,
    pub body: Option<String>,
    /// What it is about.
    pub thread: Option<StartedThread>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Place {
    pub machine: String,
    pub path: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CopyInfo {
    pub place: Place,
    pub copied_at_ms: u64,
    pub from: String,
    /// Whether removing the copy deletes its folder. ukai leaves folders that the user added.
    pub created_by_ukai: bool,
}

/// What a copy would do.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CopyPlan {
    /// The machine that would send it.
    pub from: String,
    /// Where it would land.
    pub path: String,
    pub files: u64,
    pub bytes: u64,
    pub warnings: Vec<String>,
    /// Clients show this and ask the user before they start the copy.
    #[serde(default)]
    pub confirm: Option<String>,
}

/// The plugins of a daemon.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct PluginsInfo {
    pub entries: Vec<EntryInfo>,
    /// Why what `ukai.luau` says now does not run. The entries are those from before.
    pub problem: Option<String>,
}

/// An entry of the composition.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct EntryInfo {
    /// As in `group/child`.
    pub path: String,
    /// What runs, or would.
    pub package: String,
    pub state: EntryState,
    /// Force-released. Its package stays off until its source or its place in the composition
    /// changes, and the package shown is the one that stands in, if there is one. For a spawner or a
    /// transfer policy of the user there is none.
    pub released: bool,
    pub diagnostic: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryState {
    /// The composition switched it off.
    Disabled,
    /// It may not run, for example for want of a grant.
    Refused,
    /// It waits for what it requires.
    Inactive,
    Loading,
    Active,
    Unloading,
    Failed,
    /// It could not clean up, and holds on to what it provides until it is force-released.
    Quarantined,
}

/// A command that a plugin registered.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CommandInfo {
    pub name: String,
    pub description: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum TransferState {
    /// Starts over at 0 when the repository changed under the copy.
    Copying {
        bytes: u64,
        total: u64,
    },
    Copied {
        path: String,
    },
    Failed {
        message: String,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    /// Nodes, projects or copies changed: list them again.
    DirectoryChanged,
    /// A newer makima migrated `makima.db` under the daemon.
    RestartNeeded { message: String },
    /// Threads came, went or changed: list them again.
    ThreadsChanged,
    /// Sent to those that show it, see [`Hello::ignores_pushes`]. Without one it waits for the next.
    Push(Push),
    /// Entries started, stopped or failed: list them again.
    PluginsChanged,
    /// News of a copy. `id` is what starting it answered.
    Transfer {
        id: String,
        project: String,
        machine: String,
        state: TransferState,
    },
}
