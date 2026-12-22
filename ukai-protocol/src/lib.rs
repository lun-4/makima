//! The ukai protocol: JSON-RPC 2.0, one message per line. A client says hello, then sends requests,
//! and the daemon sends [`Event`]s in between.

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const PROTOCOL_VERSION: u32 = 1;
pub const HELLO: &str = "_ukai/hello";
pub const EVENT: &str = "_ukai/event";
pub const REFUSED_CODE: i64 = -32001;
pub const FAILED_CODE: i64 = -32000;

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
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    /// Nodes, projects or copies changed: list them again.
    DirectoryChanged,
    /// A newer makima migrated `makima.db` under the daemon.
    RestartNeeded { message: String },
}
