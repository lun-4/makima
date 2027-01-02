//! What the core reads and writes of `ukai-protocol`, in small types of its own. The enums there have
//! a reader for everything that any client may meet, and those readers would be most of the wasm. So
//! only names, texts and plain structs to write come from there, and what is read is declared here,
//! for the own reader, [`makima_json`]. Whatever is here has a test that the protocol's type is read or
//! written the same. `makima-client/src/wire.rs` does this for the worker protocol.

use std::{borrow::Cow, collections::BTreeMap};

use makima_client::Time;
use makima_json::{RawRef, record, tagged};
use serde::Serialize;
use ukai_protocol::{Message as RouteMessage, NewThread};

use crate::{
    stored::SignedEntry,
    view::{Model, Placement, Project, ProjectCopy, Thread, ThreadState},
};

pub(crate) const LIST_NODES: &str = "_ukai/nodes/list";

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
        /// What this device signed that it is, for whoever lets it in.
        kind: Option<&'a SignedEntry>,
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
        /// Of two that a node said it is, both stay.
        pub(crate) body: RawRef<'a>,
    }
}

tagged! {
    /// Of `ukai_directory::Key`, as far as this client tells them apart.
    pub(crate) enum EntryKey by "kind" {
        "kind" => Kind,
    }
}

tagged! {
    /// Of `ukai_directory::Body`, as far as this client tells them apart.
    pub(crate) enum EntryBody by "type" {
        "kind" => Kind { client_only: bool },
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
pub(crate) const END_LOGIN: &str = "_ukai/web/end_login";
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

/// `None` is the login of the browser that asks.
#[derive(Serialize)]
pub(crate) struct EndLoginOf<'a> {
    pub(crate) login: Option<&'a str>,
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

// Of the daemon, for the link of a thread, and for what its plugins ask about others.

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

/// For a stored thread, in the shape that `makima.session.list` gives to plugins.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub(crate) struct ThreadRow<'a> {
    pub(crate) id: &'a str,
    pub(crate) title: &'a str,
    pub(crate) status: &'a str,
    /// In seconds.
    pub(crate) updated_at: u64,
    pub(crate) cwd: &'a str,
    /// The machine, and before it the project if there is one, as people call them.
    pub(crate) place: String,
    /// Whether it is the one that the plugin runs in.
    pub(crate) focused: bool,
    pub(crate) open_elsewhere: bool,
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use makima_json::{FromJson, from_str};
    use serde::Serialize;
    use serde_json::{json, to_string, to_value};
    use test_case::test_case;
    use ukai_protocol::{
        Ask, Event, NodeInfo, PROTOCOL_VERSION, Place, Placement as Written, Push, Request,
        StartedThread, ThreadState as State, TransferState,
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
    #[test_case(
        END_LOGIN,
        &EndLoginOf { login: None },
        &Request::EndBrowserLogin { login: None };
        "an_own_login_that_ends"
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

    #[test_case(json!({ "type": "welcome" }), PeerHeard::Welcome ; "a_welcome")]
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

    #[test]
    fn records_are_read_as_written() {
        let records = vec![(3, MESSAGE.to_owned())];
        let written = ukai_protocol::Records {
            records: records.clone(),
            more: true,
        };
        let has_more = true;
        assert_read(&written, Page { records, has_more });
    }
}
