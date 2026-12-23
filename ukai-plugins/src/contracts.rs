//! The contracts of ukai. `luau/contracts/` is generated from here.

use std::collections::BTreeMap;

use cordis_runtime::ContractKey;
use serde_json::Value as Json;

use crate::luau::{List, LuauType, Types, comments, shared};

/// What the names of ukai's contracts begin with. Plugins of the user need a grant for them.
pub const AUTHORITY: &str = "ukai/";
/// How plugins require the module of a contract.
pub const MODULES: &str = "@ukai-contracts/";
pub const PROJECTS: &str = "projects";
pub const MACHINES: &str = "machines";
const REGENERATE: &str = "Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.";

shared! {
    /// What a worker needs to run.
    pub struct Request {
        /// Runs the worker without a sandbox. The program comes first.
        argv: List<String>,
        /// On top of the daemon's own environment.
        env: BTreeMap<String, String>,
        cwd: String,
        /// Everything the worker reads or writes, apart from the store, which it reaches over loopback.
        paths: List<String>,
        /// The project's id. A scratch thread has none.
        project: Option<String>,
    }
}

shared! {
    /// `none` is refused: a worker needs the daemon and the model.
    pub enum Network { Host = "host", None = "none" }
}

shared! {
    /// How to start a worker. The daemon checks it: the launcher has to be allowed, and `mounts` has to
    /// cover every path of the request.
    pub struct Spec {
        argv: List<String>,
        env: Option<BTreeMap<String, String>>,
        cwd: String,
        mounts: List<String>,
        network: Network,
    }
}

shared! {
    pub struct Worker {
        thread: String,
        pid: u64,
        /// Whether an agent runs a turn, or waits for the user in one. Without that a call may still
        /// run in the background.
        working: bool,
    }
}

shared! {
    pub struct Node {
        id: String,
        name: String,
        online: bool,
        /// Whether it is the machine of this daemon.
        this: bool,
    }
}

shared! {
    pub struct Place { machine: String, path: String }
}

shared! {
    pub struct Copy {
        place: Place,
        copied_at_ms: u64,
        /// The machine it was copied from.
        from: String,
    }
}

shared! {
    pub struct Project { id: String, name: String, primary: Place, copies: List<Copy> }
}

shared! {
    /// `copying` waits for the project. `failed` rests, but not as it should.
    pub enum ThreadState { Copying = "copying", Resting = "resting", Idle = "idle", Working = "working", Failed = "failed" }
}

shared! {
    pub struct Thread {
        id: String,
        machine: String,
        project: Option<String>,
        cwd: String,
        state: ThreadState,
        /// Why it failed.
        reason: Option<String>,
        /// How many clients follow it.
        attached: u64,
    }
}

shared! {
    /// A machine whose threads are not in a list, and why.
    pub struct Missing { machine: String, reason: String }
}

shared! {
    pub struct ThreadList { threads: List<Thread>, missing: List<Missing> }
}

shared! {
    pub struct NewThread {
        /// This machine when absent.
        machine: Option<String>,
        project: Option<String>,
        /// The project's folder on that machine when absent.
        cwd: Option<String>,
        /// As in `provider/model`. The saved default when absent.
        model: Option<String>,
    }
}

shared! {
    /// `permission` and `question` wait for the user. `finished` ends a turn. `state` comes whenever
    /// the thread's `state` is another one, also beside the others.
    pub enum Happening {
        Permission = "permission",
        Question = "question",
        Finished = "finished",
        State = "state",
    }
}

shared! {
    pub struct ThreadEvent { thread: Thread, kind: Happening }
}

shared! {
    pub struct NodeEvent { node: Node }
}

shared! {
    /// A folder that another machine wants a copy of, asked on the machine that has it.
    pub struct Sending {
        project: String,
        path: String,
        /// Its history is somewhere else, so a copy would have none.
        worktree: bool,
    }
}

shared! {
    /// A copy to be made, asked on the machine that gets it.
    pub struct Receiving {
        project: String,
        name: String,
        from: String,
        /// Known when the user is told about the copy, and not any more when it starts.
        files: Option<u64>,
        bytes: Option<u64>,
    }
}

shared! {
    pub struct Verdict {
        /// Why this must not happen.
        reject: Option<String>,
    }
}

shared! {
    pub struct Decision {
        /// Why this must not happen.
        reject: Option<String>,
        /// What the folder is called. The daemon makes it a plain and unique name.
        folder: Option<String>,
        /// Clients show this and ask before they start the copy.
        confirm: Option<String>,
    }
}

shared! {
    pub struct NewCopy {
        project: String,
        /// The machine that gets the copy.
        to: String,
        /// The primary when absent.
        from: Option<String>,
    }
}

shared! {
    pub struct Push {
        title: String,
        body: Option<String>,
        /// Opened by a tap.
        thread: Option<String>,
    }
}

shared! {
    /// Something the user should hear about from the daemon itself.
    pub struct Warning { text: String }
}

shared! {
    pub struct ModelsQuery {
        /// This machine when absent.
        machine: Option<String>,
        /// Asks the providers again instead of using a list that is up to an hour old.
        refresh: Option<bool>,
    }
}

shared! {
    pub struct Model { id: String, name: String }
}

shared! {
    pub struct Where { project: Option<String> }
}

shared! {
    pub struct Defaults {
        /// Where a new thread runs unless the user picks another machine.
        machine: String,
        /// Shown beside the machine.
        warning: Option<String>,
    }
}

type Param = (&'static str, fn(&mut Types) -> String);

pub struct Method {
    pub name: &'static str,
    pub docs: &'static [&'static str],
    pub params: Vec<Param>,
    pub returns: fn(&mut Types) -> String,
}

/// Major and minor of a contract that machines use of each other.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Version {
    pub major: u32,
    pub minor: u32,
}

impl Version {
    /// Minors only add, so either side may be ahead of the other.
    #[must_use]
    pub const fn works_with(self, other: Self) -> bool {
        self.major == other.major
    }
}

pub struct Contract {
    /// Its module, and its name after `ukai/`.
    pub name: &'static str,
    pub docs: &'static [&'static str],
    pub version: Version,
    /// Whether other machines use it too.
    pub crosses_machines: bool,
    /// What `narrow` can limit besides methods.
    pub dimensions: &'static [&'static str],
    pub methods: Vec<Method>,
}

impl Contract {
    #[must_use]
    pub fn key(&self) -> ContractKey {
        ContractKey::new(format!("{AUTHORITY}{}", self.name), self.version.major)
    }

    /// The Luau module that plugins require.
    #[must_use]
    pub fn render(&self) -> String {
        let mut types = Types::default();
        let mut service = String::from("export type Service = {\n");
        for method in &self.methods {
            service.push_str(&comments(method.docs, "  "));
            let params: String = method
                .params
                .iter()
                .map(|(name, kind)| format!(", {name}: {}", kind(&mut types)))
                .collect();
            let returns = (method.returns)(&mut types);
            let name = method.name;
            service.push_str(&format!("  read {name}: (Service{params}) -> {returns},\n"));
        }
        service.push_str("}\n");
        let mut parts = vec![format!(
            "--!strict\n-- {REGENERATE}\n{}\nlocal plugin = require '@ukai-plugin'\n",
            comments(self.docs, "")
        )];
        parts.extend(types.into_declarations());
        parts.push(service);
        parts.push(format!(
            "return plugin.contract<<Service>> {{ name = '{AUTHORITY}{}', version = {} }}\n",
            self.name, self.version.major
        ));
        parts.join("\n")
    }
}

fn of<T: LuauType>(types: &mut Types) -> String {
    T::luau(types)
}

fn owner(_: &mut Types) -> String {
    "plugin.Owner".to_owned()
}

/// A function that only hears that something happened.
fn signal(_: &mut Types) -> String {
    "() -> ()".to_owned()
}

/// A function that gets a `T` and answers nothing.
fn listener<T: LuauType>(types: &mut Types) -> String {
    format!("({}, call: plugin.Call) -> ()", T::luau(types))
}

/// The last parameter of a method that plugins provide and the daemon calls.
fn call(_: &mut Types) -> String {
    "plugin.Call?".to_owned()
}

fn policy(types: &mut Types) -> String {
    let (sending, verdict) = (Sending::luau(types), Verdict::luau(types));
    let (receiving, decision) = (Receiving::luau(types), Decision::luau(types));
    types.declare("Policy", &["Asked about every copy. The first refusal counts."], |_| {
        format!(
            "{{\n  read send: ((Policy, {sending}, call: plugin.Call) -> {verdict})?,\n  read receive: ((Policy, {receiving}, call: plugin.Call) -> {decision})?,\n}}"
        )
    })
}

fn command(types: &mut Types) -> String {
    types.declare("Command", &["A command that clients show."], |_| {
        "{\n  read name: string,\n  read description: string,\n  -- Gets what the user typed after the name, and returns what to show.\n  read run: (Command, arguments: string, call: plugin.Call) -> string?,\n}"
            .to_owned()
    })
}

macro_rules! methods {
    ($($(#[doc = $doc:literal])* $name:ident($($param:ident: $kind:expr),*) -> $returns:ty;)*) => {
        vec![$(Method {
            name: stringify!($name),
            docs: &[$($doc),*],
            params: vec![$((stringify!($param), $kind)),*],
            returns: of::<$returns>,
        }),*]
    };
}

/// Contracts that decide what is allowed: how a worker is locked up, and which copies are made.
/// Where the user named a package for that, nothing else does it in its place.
pub const EXACT: [&str; 2] = ["ukai/spawner", "ukai/transfer"];

const FIRST: Version = Version { major: 1, minor: 0 };

/// Every contract, in the order of the reference.
#[must_use]
pub fn all() -> Vec<Contract> {
    let here = |name, docs, dimensions, methods| Contract {
        name,
        docs,
        version: FIRST,
        crosses_machines: false,
        dimensions,
        methods,
    };
    let across = |name, docs, dimensions, methods| Contract {
        crosses_machines: true,
        ..here(name, docs, dimensions, methods)
    };
    vec![
        here(
            "spawner",
            &[
                "Decides how a worker is started, for example in a sandbox. Replace the entry `spawner` to provide it.",
            ],
            &[],
            methods! {
                /// Called for every worker, so for every new thread and every thread that continues.
                spec(request: of::<Request>, call: call) -> Spec;
            },
        ),
        here(
            "workers",
            &["The worker processes of this machine. Starting a thread starts one."],
            &[PROJECTS],
            methods! {
                list() -> List<Worker>;
                /// Ends the worker of a thread. The next message starts another one.
                stop(thread: of::<String>) -> ();
            },
        ),
        across(
            "threads",
            &["The threads of your machines."],
            &[PROJECTS, MACHINES],
            methods! {
                /// Threads of machines that are offline are not in it.
                list() -> ThreadList;
                /// Returns the thread's id.
                start(thread: of::<NewThread>) -> String;
                /// Returns once the message is with the agent.
                prompt(thread: of::<String>, text: of::<String>) -> ();
                /// Calls `handler` until the owner's activation ends.
                subscribe(owner: owner, handler: listener::<ThreadEvent>) -> ();
            },
        ),
        here(
            "directory",
            &["The machines and projects that all your machines know."],
            &[PROJECTS],
            methods! {
                nodes() -> List<Node>;
                projects() -> List<Project>;
                /// Calls `handler` after something changed.
                subscribe(owner: owner, handler: signal) -> ();
            },
        ),
        here(
            "nodes",
            &["The machines that can be reached right now."],
            &[MACHINES],
            methods! {
                list() -> List<Node>;
                /// Calls `handler` when a machine comes or goes.
                subscribe(owner: owner, handler: listener::<NodeEvent>) -> ();
            },
        ),
        across(
            "transfer",
            &["Copies of projects between machines."],
            &[PROJECTS],
            methods! {
                /// Returns the id of the copy, which goes on by itself.
                start(copy: of::<NewCopy>) -> String;
                /// Asks `policy` about every copy until the owner's activation ends.
                govern(owner: owner, policy: policy) -> ();
            },
        ),
        here(
            "commands",
            &["Commands that clients show and run."],
            &[],
            methods! {
                register(owner: owner, command: command) -> ();
            },
        ),
        here(
            "notify",
            &["Tells the user something, also on a phone."],
            &[],
            methods! {
                /// Without a client, the newest one per thread waits for the next that connects.
                push(push: of::<Push>) -> ();
                /// Calls `handler` with warnings of the daemon, such as that it has to be restarted.
                subscribe(owner: owner, handler: listener::<Warning>) -> ();
            },
        ),
        here(
            "state",
            &[
                "What a plugin keeps over restarts of the daemon, on this machine. Every entry has its own.",
            ],
            &[],
            methods! {
                /// `nil` for a key that was never set.
                get(key: of::<String>) -> Json;
                /// Returns once it is on the disk. A value is plain data of 256 KiB at most, and `nil` forgets the key.
                set(key: of::<String>, value: of::<Json>) -> ();
            },
        ),
        across(
            "models",
            &["The models that a machine's providers offer."],
            &[MACHINES],
            methods! {
                list(query: of::<ModelsQuery>) -> List<Model>;
            },
        ),
        here(
            "routing",
            &[
                "Decides what a client suggests for a new thread. Replace the entry `routing` to provide it.",
            ],
            &[],
            methods! {
                defaults(place: of::<Where>, call: call) -> Defaults;
            },
        ),
    ]
}

/// The contract with this name after `ukai/`.
#[must_use]
pub fn named(name: &str) -> Option<Contract> {
    all().into_iter().find(|contract| contract.name == name)
}

/// The versions of the contracts that other machines use, by name.
#[must_use]
pub fn crossing() -> BTreeMap<String, Version> {
    all()
        .into_iter()
        .filter(|contract| contract.crosses_machines)
        .map(|contract| (contract.name.to_owned(), contract.version))
        .collect()
}
