//! The contracts of ukai. `luau/contracts/` is generated from here.

use std::{cell::Cell, collections::BTreeMap, marker::PhantomData};

use cordis_runtime::ContractKey;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value as Json;
use ukai_lua::{Caller, NativeMethod};

use crate::luau::{List, LuauType, Types, comments, shared};

/// What the names of ukai's contracts begin with. Plugins of the user need a grant for them.
pub const AUTHORITY: &str = "ukai/";
/// How plugins require the module of a contract.
pub const MODULES: &str = "@ukai-contracts/";
pub const PROJECTS: &str = "projects";
pub const MACHINES: &str = "machines";
/// What the ids of projects begin with.
pub const PROJECT_PREFIX: &str = "prj_";
const REGENERATE: &str = "Generated from ukai-plugins/src/contracts.rs by `just gen-contracts`.";

shared! {
    /// What a worker needs to run.
    pub struct Request {
        /// Runs the worker without a sandbox. The program comes first.
        argv: List<String>,
        /// The file of the program. The one in `argv` is the very program that the daemon runs, also
        /// after an update, but a sandbox may not reach that.
        program: String,
        /// On top of the daemon's own environment.
        env: BTreeMap<String, String>,
        cwd: String,
        /// What the worker needs, and what has to be kept from it. A folder comes before what is in
        /// it, and what is said of the innermost one counts. It reaches the store over loopback.
        mounts: List<Mount>,
        /// The project's id. A scratch thread has none.
        project: Option<String>,
    }
}

shared! {
    /// What a worker may do with a folder or file. With `none` it does not see what is in it.
    pub enum Access { Write = "write", Read = "read", None = "none" }
}

shared! {
    pub struct Mount {
        path: String,
        access: Access,
    }
}

shared! {
    /// `none` is refused: a worker needs the daemon and the model.
    pub enum Network { Host = "host", None = "none" }
}

shared! {
    /// How to start a worker. The daemon checks it: the launcher has to be allowed, and `mounts` has to
    /// give the worker every path of the request as it says there, no less and no more. Others may be
    /// added.
    pub struct Spec {
        argv: List<String>,
        env: Option<BTreeMap<String, String>>,
        cwd: String,
        mounts: List<Mount>,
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
    /// `permission` and `question` wait for the user. `finished` ends a turn. `failed` comes when a
    /// crash cut a turn off and no other worker went on with it. `state` comes whenever the thread's
    /// `state` is another one, also beside the others.
    pub enum Happening {
        Permission = "permission",
        Question = "question",
        Finished = "finished",
        Failed = "failed",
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

/// What the daemon asks whoever provides a contract: a method that takes an `A` and answers an `R`.
pub struct Question<A, R> {
    pub method: &'static str,
    key: fn() -> ContractKey,
    types: PhantomData<fn(A) -> R>,
}

impl<A, R: DeserializeOwned> Question<A, R> {
    #[must_use]
    pub fn key(&self) -> ContractKey {
        (self.key)()
    }

    /// Reads what came back. `what` is how an error names it.
    pub fn read(&self, answer: Json, what: &str) -> Result<R, String> {
        parsed(answer, what)
    }
}

impl<A: DeserializeOwned + 'static, R: Serialize + 'static> Question<A, R> {
    /// The methods of a contract that has this question alone, answered by the daemon itself.
    fn answered_by(
        &self,
        answer: impl Fn(A) -> Result<R, String> + Send + Sync + 'static,
    ) -> Methods {
        let method = NativeMethod::sync(move |_, arguments| {
            json(&answer(Arguments::new(arguments).take()?)?)
        });
        [(self.method.to_owned(), method)].into()
    }
}

/// What plugins registered with one method of a contract.
pub struct Registry<H> {
    pub name: &'static str,
    handler: PhantomData<fn() -> H>,
}

/// What a plugin registers: a function, or a table with functions and `FIELDS`, which are strings.
pub trait Handler: LuauType {
    const FIELDS: &'static [&'static str] = &[];
    /// The only functions that the table may have, when it needs one of them.
    const HOOKS: &'static [&'static str] = &[];
}

/// A function that hears of an event and answers nothing.
pub trait Listens: Handler {
    type Event: Serialize;
}

/// Hears that something happened.
pub struct Signal;

impl LuauType for Signal {
    fn luau(_: &mut Types) -> String {
        "() -> ()".to_owned()
    }
}

impl Handler for Signal {}

impl Listens for Signal {
    type Event = ();
}

pub struct Listener<T>(PhantomData<T>);

impl<T: LuauType> LuauType for Listener<T> {
    fn luau(types: &mut Types) -> String {
        format!("({}, call: plugin.Call) -> ()", T::luau(types))
    }
}

impl<T: LuauType> Handler for Listener<T> {}

impl<T: LuauType + Serialize> Listens for Listener<T> {
    type Event = T;
}

/// A function in a table that a plugin registered, which takes an `A` and answers an `R`.
pub struct Hook<A, R> {
    pub name: &'static str,
    types: PhantomData<fn(A) -> R>,
}

impl<A, R> Hook<A, R> {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            types: PhantomData,
        }
    }
}

impl<A: LuauType, R: LuauType> Hook<A, R> {
    /// As a field of the table type `table`.
    fn luau(&self, table: &str, types: &mut Types) -> String {
        let (argument, answer) = (A::luau(types), R::luau(types));
        let name = self.name;
        format!("  read {name}: (({table}, {argument}, call: plugin.Call) -> {answer})?,\n")
    }
}

/// Has a say in copies.
pub struct Policy;

impl Policy {
    pub const SEND: Hook<Sending, Verdict> = Hook::new("send");
    pub const RECEIVE: Hook<Receiving, Decision> = Hook::new("receive");
}

impl LuauType for Policy {
    fn luau(types: &mut Types) -> String {
        let hooks = Self::SEND.luau("Policy", types) + &Self::RECEIVE.luau("Policy", types);
        types.declare(
            "Policy",
            &["Asked about every copy. The first refusal counts."],
            |_| format!("{{\n{hooks}}}"),
        )
    }
}

impl Handler for Policy {
    const HOOKS: &'static [&'static str] = &[Self::SEND.name, Self::RECEIVE.name];
}

pub struct Command;

impl Command {
    pub const NAME: &'static str = "name";
    pub const DESCRIPTION: &'static str = "description";
    pub const RUN: Hook<String, Option<String>> = Hook::new("run");
}

impl LuauType for Command {
    fn luau(types: &mut Types) -> String {
        types.declare("Command", &["A command that clients show."], |_| {
            let fields = Self::FIELDS.iter();
            let fields: String = fields.map(|field| format!("  read {field}: string,\n")).collect();
            let run = Self::RUN.name;
            format!(
                "{{\n{fields}  -- Gets what the user typed after the name, and returns what to show.\n  read {run}: (Command, arguments: string, call: plugin.Call) -> string?,\n}}"
            )
        })
    }
}

impl Handler for Command {
    const FIELDS: &'static [&'static str] = &[Self::NAME, Self::DESCRIPTION];
}

fn owner(_: &mut Types) -> String {
    "plugin.Owner".to_owned()
}

/// The last parameter of a method that plugins provide and the daemon calls.
fn call(_: &mut Types) -> String {
    "plugin.Call?".to_owned()
}

type Methods = BTreeMap<String, NativeMethod>;

/// What a plugin gave to a method, by position.
struct Arguments {
    given: Vec<Json>,
    taken: Cell<usize>,
}

impl Arguments {
    fn new(given: Vec<Json>) -> Self {
        Self {
            given,
            taken: Cell::new(0),
        }
    }

    fn take<T: DeserializeOwned>(&self) -> Result<T, String> {
        let at = self.taken.get();
        self.taken.set(at + 1);
        let given = self.given.get(at).cloned().unwrap_or_default();
        parsed(given, &format!("argument {}", at + 1))
    }
}

/// What goes to a plugin.
pub fn json(value: &impl Serialize) -> Result<Json, String> {
    serde_json::to_value(value).map_err(|error| error.to_string())
}

/// What a plugin gave, as the contract declares it, or why it is not.
pub fn parsed<T: DeserializeOwned>(value: Json, what: &str) -> Result<T, String> {
    serde_json::from_value(value).map_err(|error| format!("{what} is not as declared: {error}"))
}

/// Declares a contract: its marker, and with `for` the trait that the daemon implements. The kind of
/// a method says how it is carried out:
///
/// - `sync` answers at once and must not block, so `init` may use it.
/// - `async` may wait. It is dropped when the plugin that called is stopped.
/// - `register` keeps a [`Handler`] until its owner's activation ends.
/// - `ask` is for a plugin to answer. The daemon asks it with a [`Question`].
macro_rules! contract {
    ($(#[doc = $doc:literal])* $reach:ident $marker:ident = $text:literal for $Host:ident $dimensions:tt {
        $($(#[doc = $about:literal])* $kind:ident $name:ident($($param:ident: $type:ty),*) $(-> $returns:ty)?;)*
    }) => {
        $(#[doc = $doc])*
        pub trait $Host: Clone + Send + Sync + 'static {
            $(declared! { $kind $(#[doc = $about])* $name($($param: $type),*) $(-> $returns)? })*

            #[doc(hidden)]
            fn methods(&self) -> Methods {
                [$((
                    stringify!($name).to_owned(),
                    carried_out!(self, $Host, $marker, $kind $name($($param: $type),*)),
                )),*]
                .into()
            }
        }

        contract! {
            $(#[doc = $doc])* $reach $marker = $text $dimensions {
                $($(#[doc = $about])* $kind $name($($param: $type),*) $(-> $returns)?;)*
            }
        }
    };
    ($(#[doc = $doc:literal])* $reach:ident $marker:ident = $text:literal [$($dimension:expr),*] {
        $($(#[doc = $about:literal])* $kind:ident $name:ident($($param:ident: $type:ty),*) $(-> $returns:ty)?;)*
    }) => {
        $(#[doc = $doc])*
        pub enum $marker {}

        impl $marker {
            /// Its module, and its name after `ukai/`.
            pub const NAME: &'static str = $text;
            pub const FULL_NAME: &'static str = concat!("ukai/", $text);
            pub const VERSION: Version = FIRST;

            #[must_use]
            pub fn key() -> ContractKey {
                ContractKey::new(Self::FULL_NAME, Self::VERSION.major)
            }

            $(typed! { $text $kind $name($($param: $type),*) $(-> $returns)? })*

            fn contract() -> Contract {
                Contract {
                    name: Self::NAME,
                    docs: const { &[$($doc.trim_ascii()),*] },
                    version: Self::VERSION,
                    crosses_machines: crosses!($reach),
                    dimensions: &[$($dimension),*],
                    methods: vec![$(Method {
                        name: stringify!($name),
                        docs: &[$($about),*],
                        params: params!($kind $($param: $type),*),
                        returns: returns!($($returns)?),
                    }),*],
                }
            }
        }
    };
}

macro_rules! crosses {
    (across) => {
        true
    };
    (here) => {
        false
    };
}

/// A method of a contract as the daemon implements it.
macro_rules! declared {
    (sync $(#[doc = $about:literal])* $name:ident($($param:ident: $type:ty),*) -> $returns:ty) => {
        $(#[doc = $about])*
        fn $name(&self, caller: &Caller, $($param: $type),*) -> Result<$returns, String>;
    };
    (async $(#[doc = $about:literal])* $name:ident($($param:ident: $type:ty),*) -> $returns:ty) => {
        $(#[doc = $about])*
        fn $name(
            &self,
            caller: Caller,
            $($param: $type),*
        ) -> impl Future<Output = Result<$returns, String>> + Send;
    };
    (register $($rest:tt)*) => {};
}

/// The same method as the plugin host calls it.
macro_rules! carried_out {
    ($host:ident, $Host:ident, $marker:ident, sync $name:ident($($param:ident: $type:ty),*)) => {{
        let host = $host.clone();
        NativeMethod::sync(move |caller, arguments| {
            let arguments = Arguments::new(arguments);
            $(let $param: $type = arguments.take()?;)*
            drop(arguments);
            json(&<Self as $Host>::$name(&host, caller, $($param),*)?)
        })
    }};
    ($host:ident, $Host:ident, $marker:ident, async $name:ident($($param:ident: $type:ty),*)) => {{
        let host = $host.clone();
        NativeMethod::cancellable(move |caller, arguments| {
            let host = host.clone();
            async move {
                let arguments = Arguments::new(arguments);
                $(let $param: $type = arguments.take()?;)*
                drop(arguments);
                json(&<Self as $Host>::$name(&host, caller, $($param),*).await?)
            }
        })
    }};
    ($host:ident, $Host:ident, $marker:ident, register $name:ident($param:ident: $type:ty)) => {
        NativeMethod::Register {
            registry: $marker::$name().name,
            fields: <$type as Handler>::FIELDS,
            hooks: <$type as Handler>::HOOKS,
        }
    };
}

/// What the daemon uses a contract with.
macro_rules! typed {
    ($text:literal ask $name:ident($param:ident: $type:ty) -> $returns:ty) => {
        #[must_use]
        pub const fn $name() -> Question<$type, $returns> {
            Question {
                method: stringify!($name),
                key: Self::key,
                types: PhantomData,
            }
        }
    };
    ($text:literal register $name:ident($param:ident: $type:ty)) => {
        #[must_use]
        pub const fn $name() -> Registry<$type> {
            Registry {
                name: concat!($text, ".", stringify!($name)),
                handler: PhantomData,
            }
        }
    };
    ($($other:tt)*) => {};
}

macro_rules! params {
    (register $param:ident: $type:ty) => {
        vec![("owner", owner), (stringify!($param), <$type as LuauType>::luau)]
    };
    (ask $param:ident: $type:ty) => {
        vec![(stringify!($param), <$type as LuauType>::luau), ("call", call)]
    };
    ($kind:ident $($param:ident: $type:ty),*) => {
        vec![$((stringify!($param), <$type as LuauType>::luau)),*]
    };
}

macro_rules! returns {
    () => {
        <() as LuauType>::luau
    };
    ($type:ty) => {
        <$type as LuauType>::luau
    };
}

const FIRST: Version = Version { major: 1, minor: 0 };

contract! {
    /// Decides how a worker is started, for example in a sandbox. Replace the entry `spawner` to provide it.
    here Spawner = "spawner" [] {
        /// Called for every worker, so for every new thread and every thread that continues.
        ask spec(request: Request) -> Spec;
    }
}

contract! {
    /// The worker processes of this machine. Starting a thread starts one.
    here Workers = "workers" for WorkersHost [PROJECTS] {
        sync list() -> List<Worker>;
        /// Ends the worker of a thread. The next message starts another one.
        async stop(thread: String) -> ();
    }
}

contract! {
    /// The threads of your machines.
    across Threads = "threads" for ThreadsHost [PROJECTS, MACHINES] {
        /// Threads of machines that are offline are not in it.
        sync list() -> ThreadList;
        /// Returns the thread's id.
        async start(thread: NewThread) -> String;
        /// Returns once the message is with the agent.
        async prompt(thread: String, text: String) -> ();
        /// Calls `handler` until the owner's activation ends.
        register subscribe(handler: Listener<ThreadEvent>);
    }
}

contract! {
    /// The machines and projects that all your machines know.
    here Directory = "directory" for DirectoryHost [PROJECTS] {
        sync nodes() -> List<Node>;
        sync projects() -> List<Project>;
        /// Calls `handler` after something changed.
        register subscribe(handler: Signal);
    }
}

contract! {
    /// The machines that can be reached right now.
    here Nodes = "nodes" for NodesHost [MACHINES] {
        sync list() -> List<Node>;
        /// Calls `handler` when a machine comes or goes.
        register subscribe(handler: Listener<NodeEvent>);
    }
}

contract! {
    /// Copies of projects between machines.
    across Transfer = "transfer" for TransferHost [PROJECTS] {
        /// Returns the id of the copy, which goes on by itself.
        async start(copy: NewCopy) -> String;
        /// Asks `policy` about every copy until the owner's activation ends. Call it in `init`: until
        /// then nobody knows that there is a policy.
        register govern(policy: Policy);
    }
}

contract! {
    /// Commands that clients show and run.
    here Commands = "commands" for CommandsHost [] {
        register register(command: Command);
    }
}

contract! {
    /// Tells the user something, also on a phone.
    here Notify = "notify" for NotifyHost [] {
        /// Without a client that shows it, the newest one per thread waits for the next.
        sync push(push: Push) -> ();
        /// Calls `handler` with warnings of the daemon, such as that it has to be restarted.
        register subscribe(handler: Listener<Warning>);
    }
}

contract! {
    /// What a plugin keeps over restarts of the daemon, on this machine. Every entry has its own.
    here State = "state" for StateHost [] {
        /// `nil` for a key that was never set.
        async get(key: String) -> Json;
        /// Returns once it is on the disk. A value is plain data of 256 KiB at most, and `nil` forgets the key.
        async set(key: String, value: Json) -> ();
    }
}

contract! {
    /// The models that a machine's providers offer.
    across Models = "models" for ModelsHost [MACHINES] {
        async list(query: ModelsQuery) -> List<Model>;
    }
}

contract! {
    /// Decides what a client suggests for a new thread. Replace the entry `routing` to provide it.
    here Routing = "routing" [] {
        ask defaults(place: Where) -> Defaults;
    }
}

/// Contracts that decide what is allowed: how a worker is locked up, and which copies are made.
/// Where the user named a package for that, nothing else does it in its place.
pub const EXACT: [&str; 2] = [Spawner::FULL_NAME, Transfer::FULL_NAME];

/// Every contract, in the order of the reference.
#[must_use]
pub fn all() -> Vec<Contract> {
    vec![
        Spawner::contract(),
        Workers::contract(),
        Threads::contract(),
        Directory::contract(),
        Nodes::contract(),
        Transfer::contract(),
        Commands::contract(),
        Notify::contract(),
        State::contract(),
        Models::contract(),
        Routing::contract(),
    ]
}

macro_rules! daemon_entries {
    ($($marker:ident: $Host:ident),* $(,)?) => {
        /// Entries that Rust provides and that everything else rests on, in the order of the default
        /// composition.
        pub const DAEMON_ENTRIES: &[&str] = &[$($marker::NAME),*];

        /// What the entries of the daemon do, by name: its own, and with `spec` the spawner that
        /// runs unless the user replaced it.
        pub fn methods<H: $($Host +)*>(
            host: &H,
            spec: impl Fn(Request) -> Result<Spec, String> + Send + Sync + 'static,
        ) -> BTreeMap<&'static str, Methods> {
            [
                (Spawner::NAME, Spawner::spec().answered_by(spec)),
                $(($marker::NAME, $Host::methods(host))),*
            ]
            .into()
        }
    };
}

daemon_entries! {
    Workers: WorkersHost,
    Directory: DirectoryHost,
    Nodes: NodesHost,
    Threads: ThreadsHost,
    Transfer: TransferHost,
    Commands: CommandsHost,
    Notify: NotifyHost,
    Models: ModelsHost,
    State: StateHost,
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
