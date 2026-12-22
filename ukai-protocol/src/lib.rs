//! The ukai protocol: JSON-RPC 2.0, one message per line. A client says hello, then sends requests,
//! and the daemon sends [`Event`]s in between.

use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const PROTOCOL_VERSION: u32 = 1;
pub const HELLO: &str = "_ukai/hello";
pub const EVENT: &str = "_ukai/event";
pub const REFUSED_CODE: i64 = -32001;
pub const FAILED_CODE: i64 = -32000;
/// The primary is offline, but another copy may serve as the source.
pub const PRIMARY_OFFLINE_CODE: i64 = -32002;
/// The daemon does not have the session, and never will from this request. After
/// any other failure of an adoption it may.
pub const NOT_ADOPTED_CODE: i64 = -32003;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Hello {
    pub protocol_version: u32,
    pub token: String,
    /// What other clients call this one, as in "answered on phone".
    pub client: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Welcome {
    pub protocol_version: u32,
    pub makima_version: String,
    pub node: String,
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
    ($($method:literal => $variant:ident { $($field:ident: $ty:ty),* $(,)? }),* $(,)?) => {
        #[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
        #[serde(tag = "method", content = "params")]
        pub enum Request {
            $(
                #[serde(rename = $method)]
                $variant { $($field: $ty),* },
            )*
        }
    };
}

requests! {
    "_ukai/nodes/list" => ListNodes {},
    "_ukai/nodes/ticket" => CreateTicket {},
    "_ukai/nodes/enroll" => Enroll { ticket: String },
    "_ukai/nodes/impact" => RevocationImpactOf { node: String },
    "_ukai/nodes/revoke" => RevokeNode {
        node: String,
        keep_nodes: Vec<String>,
        decline_revocations: Vec<String>,
    },
    "_ukai/projects/list" => ListProjects {},
    "_ukai/projects/add" => AddProject { path: String, name: Option<String> },
    "_ukai/projects/remove" => RemoveProject { project: String },
    "_ukai/projects/make_primary" => MakePrimary { project: String, machine: String },
    "_ukai/projects/relocate" => RelocatePrimary { project: String, path: String },
    "_ukai/projects/remove_copy" => RemoveCopy {
        project: String,
        machine: String,
        // Where the user was told the copy is. Another place is refused.
        path: String,
    },
    "_ukai/transfer/plan" => PlanCopy { project: String, to: String, from: Option<String> },
    "_ukai/transfer/start" => StartCopy { project: String, to: String, from: Option<String> },
    // Whether the daemon would take a session over, answered with [`Takeover`].
    "_ukai/threads/offer" => OfferThread { session: String },
    "_ukai/threads/adopt" => AdoptThread { thread: Box<OfferedThread> },
    "_ukai/plugins/list" => ListPlugins {},
    // Fails, and changes nothing, when what the files say cannot run.
    "_ukai/plugins/reload" => ReloadPlugins {},
    "_ukai/plugins/force_release" => ForceRelease { entry: String },
    "_ukai/commands/list" => ListCommands {},
    // Answered with what to show, if anything.
    "_ukai/commands/run" => RunCommand { name: String, arguments: String },
}

/// Where a worker that the daemon takes over saves from then on.
#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct Takeover {
    pub store_url: String,
    pub store_token: String,
}

/// A session with the worker that runs it.
#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct OfferedThread {
    pub session: String,
    pub cwd: String,
    /// The worker's process.
    pub pid: u32,
    /// Where it takes clients that know the token.
    pub port: u16,
    pub token: String,
    /// The right to write the session, which the store has under the daemon's
    /// connection by now.
    pub lease_token: String,
    pub lease_pid: u32,
}

/// Leaves the secrets out.
impl fmt::Debug for Takeover {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = formatter.debug_struct("Takeover");
        shown
            .field("store_url", &self.store_url)
            .finish_non_exhaustive()
    }
}

/// Leaves the secrets out.
impl fmt::Debug for OfferedThread {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = formatter.debug_struct("OfferedThread");
        shown
            .field("session", &self.session)
            .field("pid", &self.pid);
        shown.finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NodeInfo {
    pub id: String,
    pub name: String,
    pub online: bool,
    /// The daemon that answers.
    pub this: bool,
}

/// What revoking a node takes with it unless the user decides otherwise.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RevocationImpact {
    /// Nodes it introduced. They are revoked too unless kept.
    pub introduced: Vec<String>,
    /// Nodes it revoked. They stay revoked unless declined.
    pub revoked: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProjectInfo {
    pub id: String,
    pub name: String,
    pub primary: Place,
    pub copies: Vec<CopyInfo>,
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
    /// changes, and the package shown is the one that stands in, if there is one.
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
