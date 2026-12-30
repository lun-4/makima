//! The thread that owns the VM.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use cordis_runtime::{ContractKey, EntryStatus, Event as Happened, LifecycleState, Limits};
use futures::{
    StreamExt,
    future::{LocalBoxFuture, pending},
    stream::FuturesUnordered,
};
use futures_lite::FutureExt;
use serde_json::{Value as Json, json};
use smol::Timer;
use ukai_lua::{Handler, Host, Options, Package};
use ukai_plugins::{
    COMPOSITION_FILE, GUARD, Sources, TRANSFER_POLICY, allowed_launchers,
    contracts::{
        self, DAEMON_ENTRIES, Listens, MACHINES, NodeEvent, PROJECTS, Registry, ThreadEvent,
        Warning,
    },
    fail_safe, recompose,
};
use ukai_protocol::{CommandInfo, EntryInfo, EntryState, Event, PluginsInfo};

use super::{
    Command, News, PluginOptions, Reply, Served, Unstarted, backing::Backing, guards::Guards,
};

const MEMORY_LIMIT: usize = 256 << 20;
const CALL_TIMED_OUT: &str = "it took too long";
const GONE: &str = "it is gone, and it may have named a spawner or a transfer policy of yours. Put it back, or run `makima ukai reload-plugins --use-defaults` to go on without them";
pub(super) const STILL_THERE: &str =
    "ukai.luau is there, so it decides. Take the entry out of it instead";
const LEFT_OVER: &str = "left the composition and could not be cleaned up; force-release it";
const NOT_GOVERNING: &str = "it did not call `govern` in `init`";

const GOVERN: &str = contracts::Transfer::govern().name;
const COMMANDS: &str = contracts::Commands::register().name;
const NAME: &str = contracts::Command::NAME;
const DESCRIPTION: &str = contracts::Command::DESCRIPTION;
const RUN: &str = contracts::Command::RUN.name;

/// A handler that ran, and what went wrong.
type Handled = (Handler, Option<String>);

pub(super) fn run(unstarted: Unstarted, backing: Backing) {
    let Unstarted {
        commands,
        allowed,
        options,
    } = unstarted;
    let limits = options.limits;
    let host = Host::new(
        Options {
            limits: Limits {
                load: limits.load,
                drain: limits.drain,
            },
            lua_slice: limits.slice,
            memory_limit: MEMORY_LIMIT,
            guard: GUARD,
        },
        BTreeMap::new(),
        backing.natives(),
    );
    let host = match host {
        Ok(host) => host,
        // Whoever asks hears that nobody is there.
        Err(error) => return tracing::error!(%error, "no VM for plugins"),
    };
    let mut driver = Driver {
        host,
        allowed,
        seen: BTreeMap::new(),
        went_missing: false,
        guards: Guards::new(
            backing
                .state
                .guarded()
                .inspect_err(|error| {
                    tracing::error!(%error, "not known whether there was a spawner of the user");
                })
                .ok(),
        ),
        broken: None,
        composed: false,
        started: false,
        problem: None,
        waiting: Vec::new(),
        settling: Vec::new(),
        running: FuturesUnordered::new(),
        online: BTreeSet::new(),
        backing,
        options,
    };
    driver.online = driver.backing.online();
    if let Err(error) = driver.apply(false) {
        tracing::error!(error, "the plugins of ukai.luau do not run");
    }
    smol::block_on(driver.drive(&commands));
}

struct Driver {
    host: Host,
    options: PluginOptions,
    backing: Backing,
    allowed: Arc<Mutex<Vec<String>>>,
    /// `ukai.luau` and what it includes, as they were when they were last applied.
    seen: BTreeMap<PathBuf, Result<Option<String>, String>>,
    /// An editor that saves may take a file away for a moment.
    went_missing: bool,
    /// Whether the user's own composition decides what is allowed, or may do so for all that is
    /// known.
    guards: Guards,
    /// The plugin folder as it was, or why nobody could read it, when what the files say did not
    /// run. The mistake may be in there.
    broken: Option<Result<Sources, String>>,
    /// Whether the user's own composition ever ran.
    composed: bool,
    started: bool,
    /// Why what the files say now does not run.
    problem: Option<String>,
    /// Questions whose answer depends on something that still starts or stops.
    waiting: Vec<Command>,
    settling: Vec<Reply<()>>,
    running: FuturesUnordered<LocalBoxFuture<'static, Option<Handled>>>,
    online: BTreeSet<String>,
}

enum Wake {
    Command(Command),
    Answered(Option<Handled>),
    Moved,
    Closed,
}

impl Driver {
    async fn drive(&mut self, commands: &flume::Receiver<Command>) {
        let mut stop: Option<(flume::Sender<()>, Instant)> = None;
        let mut next_poll = Instant::now() + self.options.poll;
        loop {
            self.settle();
            self.started = true;
            if let Some((_, deadline)) = &stop
                && (self.host.is_empty() || Instant::now() >= *deadline)
            {
                break;
            }
            if stop.is_none() && Instant::now() >= next_poll {
                next_poll = Instant::now() + self.options.poll;
                self.look_at_files(true);
                self.record_guards();
                continue;
            }
            match self.wake(commands, next_poll).await {
                Wake::Command(Command::Stop(reply)) => {
                    if let Err(error) = self.host.shutdown() {
                        tracing::warn!(%error, "plugins not told to stop");
                    }
                    let limit = self.options.limits.drain * 2;
                    stop = Some((reply, Instant::now() + limit));
                }
                Wake::Command(command) if stop.is_none() => {
                    if matches!(command, Command::Call { .. } | Command::Govern { .. }) {
                        // What was saved a moment ago counts. It has to start before the answer.
                        self.look_at_files(false);
                        self.waiting.push(command);
                    } else {
                        self.answer(command);
                    }
                }
                Wake::Answered(handled) => self.note(handled),
                Wake::Command(_) | Wake::Moved => {}
                Wake::Closed => break,
            }
        }
        if let Some((reply, _)) = stop {
            let _ = reply.send(());
        }
    }

    async fn wake(&mut self, commands: &flume::Receiver<Command>, next_poll: Instant) -> Wake {
        let clock = Arc::clone(&self.options.clock);
        let deadline = self
            .host
            .next_deadline()
            .map(|deadline| Instant::now() + deadline.saturating_duration_since(clock()));
        let until = deadline.map_or(next_poll, |deadline| deadline.min(next_poll));
        let command = async {
            match commands.recv_async().await {
                Ok(command) => Wake::Command(command),
                Err(_) => Wake::Closed,
            }
        };
        let task = async {
            match self.host.wait_for_task(|| clock()).await {
                Ok(true) => Wake::Moved,
                Ok(false) => pending().await,
                Err(error) => {
                    tracing::error!(%error, "a plugin task was lost");
                    Wake::Moved
                }
            }
        };
        let running = &mut self.running;
        let answered = async {
            match running.next().await {
                Some(handled) => Wake::Answered(handled),
                None => pending().await,
            }
        };
        let time = async {
            Timer::at(until).await;
            Wake::Moved
        };
        command.or(answered).or(task).or(time).await
    }

    fn settle(&mut self) {
        if let Err(error) = self.host.settle((self.options.clock)()) {
            tracing::error!(%error, "the plugin runtime is confused");
        }
        let events = self.host.take_events();
        for event in &events {
            report(event);
        }
        if !events.is_empty() {
            self.tell_clients();
        }
        for command in std::mem::take(&mut self.waiting) {
            self.answer(command);
        }
        if !self.host.is_moving() {
            for reply in self.settling.drain(..) {
                let _ = reply.send(Ok(()));
            }
        }
    }

    fn answer(&mut self, command: Command) {
        match command {
            Command::Call {
                ref contract,
                ref project,
                ..
            } if self.host.is_moving()
                && self.host.provider(contract, project.as_deref()).is_err() =>
            {
                self.waiting.push(command);
            }
            Command::Call {
                contract,
                method,
                project,
                argument,
                reply,
            } => {
                let entry = match self.provider(&contract, project.as_deref()) {
                    Ok(entry) => entry,
                    Err(error) => return drop(reply.send(Err(error))),
                };
                let host = &self.host;
                let called = host.call(&contract, project.as_deref(), method, &argument);
                let call = async move { called.await.map_err(|error| error.to_string()) };
                let limit = self.options.limits.call;
                let answer = async move {
                    let answer = match within(limit, call.boxed_local()).await {
                        Ok(value) => Ok(Served { entry, value }),
                        Err(error) => Err(format!("'{entry}': {error}")),
                    };
                    let _ = reply.send(answer);
                    None
                };
                self.running.push(answer.boxed_local());
            }
            Command::Govern { .. } | Command::Run { .. } if self.host.is_moving() => {
                self.waiting.push(command);
            }
            Command::Govern {
                hook,
                project,
                argument,
                reply,
            } => self.govern(hook, &project, &argument, reply),
            Command::Run {
                name,
                arguments,
                reply,
            } => match self.command(&name) {
                Some(command) => {
                    let run = self.host.handle(&command, RUN, &json!(arguments));
                    let run = async move { Ok(run.await?.unwrap_or_default()) };
                    self.reply_with(self.options.limits.work, run.boxed_local(), reply);
                }
                None => drop(reply.send(Err(format!("no command '{name}'")))),
            },
            Command::Commands(reply) => {
                let commands = self.host.handlers(COMMANDS, &[]).into_iter();
                let named = |mut command: Handler| {
                    let name = command.fields.remove(NAME).unwrap_or_default();
                    let description = command.fields.remove(DESCRIPTION).unwrap_or_default();
                    (name, description)
                };
                let commands: BTreeMap<String, String> = commands.map(named).collect();
                let info = |(name, description)| CommandInfo { name, description };
                let _ = reply.send(commands.into_iter().map(info).collect());
            }
            Command::List(reply) => drop(reply.send(self.list())),
            Command::Reload { defaults, reply } => match self.reload(defaults) {
                Ok(()) => self.settling.push(reply),
                Err(error) => drop(reply.send(Err(error))),
            },
            Command::Release { entry, reply } => match self.host.force_release(&entry) {
                Ok(()) => self.settling.push(reply),
                Err(error) => drop(reply.send(Err(error.to_string()))),
            },
            Command::News(news) => self.spread(news),
            Command::Stop(_) => {}
        }
    }

    /// The entry that answers for a contract, or why none does.
    fn provider(&self, contract: &ContractKey, project: Option<&str>) -> Result<String, String> {
        let provider = self.host.provider(contract, project);
        let provider = provider.map_err(|error| error.to_string())?;
        let entries = self.host.entries();
        let entry = entries.iter().find(|entry| entry.path == provider);
        match entry.and_then(|entry| self.doubt(entry)) {
            Some(doubt) => Err(doubt),
            None => Ok(provider),
        }
    }

    /// Why an entry that came with makima and decides what is allowed is not asked, though it runs:
    /// the user may have named another one in a file that nobody can read now.
    fn doubt(&self, entry: &EntryStatus<Package>) -> Option<String> {
        let problem = self.problem.as_ref()?;
        let path = &entry.path;
        (decides(entry) && GUARD.trusts(&entry.package)).then(|| {
            format!("'{path}' came with makima and does not stand in for one of yours: {COMPOSITION_FILE} could not be applied: {problem}")
        })
    }

    /// Remembers whether the files name something of the user that decides what is allowed, or may
    /// do so. Only a file that can be read and names nothing like that is an answer, or the user.
    fn note_guards(&mut self) {
        let of_the_user =
            |entry: &EntryStatus<Package>| decides(entry) && !GUARD.trusts(&entry.package);
        let named = self.problem.is_some() || self.host.entries().iter().any(of_the_user);
        self.guards.set(named);
        self.record_guards();
    }

    fn record_guards(&mut self) {
        let state = &self.backing.state;
        if let Some(error) = self.guards.record(|named| state.set_guarded(named)) {
            tracing::error!(%error, "not recorded whether there is a spawner of the user; trying again");
        }
    }

    /// With `defaults`, the user goes on without a file that is gone.
    fn reload(&mut self, defaults: bool) -> Result<(), String> {
        if defaults && read(&self.options.config.join(COMPOSITION_FILE)) != Ok(None) {
            return Err(STILL_THERE.to_owned());
        }
        self.apply(defaults)?;
        // Without a changed text, only this tries what failed again.
        self.host.retry_failed().map_err(|error| error.to_string())
    }

    /// Polls a call beside everything else, and never longer than `limit`.
    fn reply_with(
        &self,
        limit: Duration,
        call: LocalBoxFuture<'static, Result<Json, String>>,
        reply: Reply<Json>,
    ) {
        self.running.push(
            async move {
                let _ = reply.send(within(limit, call).await);
                None
            }
            .boxed_local(),
        );
    }

    fn command(&self, name: &str) -> Option<Handler> {
        // An entry has two of them while it is replaced, and the newest counts.
        let mut commands = self.host.handlers(COMMANDS, &[]).into_iter();
        commands.rfind(|command| command.fields.get(NAME).is_some_and(|known| known == name))
    }

    fn govern(&self, hook: &'static str, project: &str, argument: &Json, reply: Reply<Vec<Json>>) {
        if let Some(absent) = self.absent_policy() {
            let _ = reply.send(Err(absent));
            return;
        }
        let policies = self.host.handlers(GOVERN, &[(PROJECTS, project)]);
        let asked: Vec<_> = policies
            .into_iter()
            .map(|policy| (self.host.handle(&policy, hook, argument), policy.entry))
            .collect();
        let limit = self.options.limits.call;
        let answers = async move {
            let mut answers = Vec::new();
            for (answer, entry) in asked {
                let answer = within(limit, answer).await;
                answers.extend(answer.map_err(|error| format!("'{entry}' failed: {error}"))?);
            }
            Ok(answers)
        };
        self.running.push(
            async move {
                let _ = reply.send(answers.await);
                None
            }
            .boxed_local(),
        );
    }

    /// An entry that should have a say in copies and has none. Copies wait for the user then, since
    /// nobody knows what it would have refused.
    fn absent_policy(&self) -> Option<String> {
        let transfer = contracts::Transfer::key();
        self.host.entries().into_iter().find_map(|entry| {
            let governs = entry.requires.iter().any(|slot| slot.contract == transfer);
            let runs = entry.state == Some(LifecycleState::Active);
            if governs && runs {
                return self.doubt(&entry).or_else(|| self.silence(&entry.path));
            }
            governs.then(|| {
                let why = entry.diagnostic.unwrap_or_default();
                format!(
                    "'{}' decides about copies and does not run: {why}",
                    entry.path
                )
            })
        })
    }

    /// Why an entry that runs has no policy, though it should. One that only starts copies needs none.
    fn silence(&self, path: &str) -> Option<String> {
        if self.host.has_handler(GOVERN, path) {
            return None;
        }
        let trouble = self.host.trouble(path);
        let why =
            trouble.or_else(|| (path == TRANSFER_POLICY).then(|| NOT_GOVERNING.to_owned()))?;
        Some(format!(
            "'{path}' may decide about copies and registered no policy: {why}"
        ))
    }

    fn list(&self) -> PluginsInfo {
        let running = self.host.entries().into_iter().map(|entry| {
            let doubt = self.doubt(&entry);
            EntryInfo {
                package: match entry.package {
                    Package::Native(name) => format!("native {name}"),
                    Package::Luau { module, .. } => module,
                },
                state: match (entry.state, &entry.diagnostic) {
                    _ if doubt.is_some() => EntryState::Refused,
                    (Some(state), _) => state_of(state),
                    (None, Some(_)) => EntryState::Refused,
                    (None, None) => EntryState::Disabled,
                },
                released: entry.released,
                diagnostic: doubt.or(entry.diagnostic),
                path: entry.path,
            }
        });
        let left_over = self.host.stuck().into_iter().map(|path| EntryInfo {
            path,
            package: String::new(),
            state: EntryState::Quarantined,
            released: false,
            diagnostic: Some(LEFT_OVER.to_owned()),
        });
        PluginsInfo {
            entries: running.chain(left_over).collect(),
            problem: self.problem.clone(),
        }
    }

    /// Nobody was told anything before the first entries ran, so that is no change.
    fn tell_clients(&self) {
        if self.started {
            self.backing.clients.broadcast(&Event::PluginsChanged);
        }
    }

    fn note(&self, handled: Option<Handled>) {
        let Some((handler, failure)) = handled else {
            return;
        };
        // The same thing may go wrong with every event.
        if !self.host.handled(&handler, failure.clone()) {
            return;
        }
        if let Some(error) = failure {
            let entry = handler.entry;
            tracing::warn!(entry, error, "a plugin failed to handle an event");
        }
        self.tell_clients();
    }

    fn spread(&mut self, news: News) {
        match news {
            News::Warning(text) => {
                self.notify(&contracts::Notify::subscribe(), &[], &Warning { text });
            }
            News::Directory => {
                self.notify(&contracts::Directory::subscribe(), &[], &());
                let online = self.backing.online();
                let before = std::mem::replace(&mut self.online, online.clone());
                for node in before.symmetric_difference(&online) {
                    if let Some(node) = self.backing.node(node) {
                        let about = [(MACHINES, node.id.as_str())];
                        let event = NodeEvent { node: node.clone() };
                        self.notify(&contracts::Nodes::subscribe(), &about, &event);
                    }
                }
            }
            News::Thread { thread, kind } => {
                let thread = *thread;
                let project = thread.project.clone().unwrap_or_default();
                let machine = thread.machine.clone();
                let about = [(PROJECTS, project.as_str()), (MACHINES, machine.as_str())];
                self.notify(
                    &contracts::Threads::subscribe(),
                    &about,
                    &ThreadEvent { thread, kind },
                );
            }
        }
    }

    fn notify<L: Listens>(&self, registry: &Registry<L>, about: &[(&str, &str)], event: &L::Event) {
        let event = json!(event);
        for handler in self.host.handlers(registry.name, about) {
            let handled = self.host.handle(&handler, "", &event);
            let limit = self.options.limits.work;
            self.running.push(
                async move {
                    let failure = within(limit, handled).await.err();
                    Some((handler, failure))
                }
                .boxed_local(),
            );
        }
    }

    /// Reads everything again and moves to what it says. An error leaves what runs as it is.
    ///
    /// A `ukai.luau` that is gone is an error too when somebody may count on what it said, unless
    /// the user says that it `may_be_gone`.
    fn apply(&mut self, may_be_gone: bool) -> Result<(), String> {
        self.went_missing = false;
        let may_be_gone = may_be_gone || !self.guards.hold();
        let root = self.options.config.join(COMPOSITION_FILE);
        let mut seen = BTreeMap::new();
        let read = &mut |path: &Path| {
            let text = read(path);
            seen.insert(path.to_owned(), text.clone());
            if path == root && text == Ok(None) && !may_be_gone {
                return Err(GONE.to_owned());
            }
            text
        };
        let config = &self.options.config;
        let sources = Sources::read(config).map_err(|error| error.to_string());
        let composed = sources.as_ref().map_err(Clone::clone).and_then(|sources| {
            recompose(&mut self.host, config, sources, read).map_err(|error| error.to_string())
        });
        self.broken = composed.is_err().then_some(sources);
        if composed.is_err() {
            // So that a file that was never reached is looked at too.
            read(&root).ok();
        }
        self.seen = seen;
        match &composed {
            Ok(()) => self.composed = true,
            Err(error) if !self.composed => self.fail_safe(error),
            Err(_) => {}
        }
        *self.allowed.lock().unwrap_or_else(PoisonError::into_inner) =
            allowed_launchers(&self.host);
        self.problem = composed.clone().err();
        self.note_guards();
        self.tell_clients();
        composed
    }

    fn fail_safe(&mut self, error: &str) {
        let plan = fail_safe(&format!("{COMPOSITION_FILE} could not be applied: {error}"));
        let tree = ukai_plugins::bundled();
        if let Err(error) = self.host.reload(tree, |_| Ok(plan)) {
            tracing::error!(%error, "not even the bundled plugins run");
        }
    }

    /// A look that is not `regular` says nothing about how long a file is gone.
    fn look_at_files(&mut self, regular: bool) {
        let now: BTreeMap<PathBuf, _> = self
            .seen
            .keys()
            .map(|path| (path.clone(), read(path)))
            .collect();
        let is_folder_changed = self.broken.as_ref().is_some_and(|before| {
            let sources = Sources::read(&self.options.config);
            sources.map_err(|error| error.to_string()) != *before
        });
        if now == self.seen && !is_folder_changed {
            self.went_missing &= !regular;
            return;
        }
        let gone = |path| matches!(now.get(path), Some(Ok(None)));
        let vanished = self
            .seen
            .iter()
            .any(|(path, text)| gone(path) && !matches!(text, Ok(None)));
        if vanished && (!regular || !std::mem::replace(&mut self.went_missing, true)) {
            return;
        }
        if let Err(error) = self.apply(false) {
            tracing::warn!(
                error,
                "the changed composition does not run, going on as before"
            );
        }
    }
}

/// Whether an entry decides what is allowed. The daemon's own are not the user's to replace.
fn decides(entry: &EntryStatus<Package>) -> bool {
    let slots = entry.requires.iter().chain(&entry.provides);
    !DAEMON_ENTRIES.contains(&entry.path.as_str())
        && GUARD.is_exact(slots.map(|slot| &slot.contract))
}

fn read(path: &Path) -> Result<Option<String>, String> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("cannot read {}: {error}", path.display())),
    }
}

async fn within<T>(
    limit: Duration,
    call: LocalBoxFuture<'static, Result<T, String>>,
) -> Result<T, String> {
    call.or(async {
        Timer::after(limit).await;
        Err(CALL_TIMED_OUT.to_owned())
    })
    .await
}

fn state_of(state: LifecycleState) -> EntryState {
    match state {
        LifecycleState::Inactive => EntryState::Inactive,
        LifecycleState::Loading => EntryState::Loading,
        LifecycleState::Active => EntryState::Active,
        LifecycleState::Unloading => EntryState::Unloading,
        LifecycleState::Failed => EntryState::Failed,
        LifecycleState::Quarantined => EntryState::Quarantined,
    }
}

fn report(event: &Happened) {
    match event {
        Happened::Active { entry } => tracing::info!(entry, "plugin entry runs"),
        Happened::Stopped { entry } => tracing::info!(entry, "plugin entry stopped"),
        Happened::LoadFailed {
            entry,
            reason,
            fell_back,
        } => tracing::warn!(entry, reason, fell_back, "plugin entry did not start"),
        Happened::CleanupFailed { entry, reason } => {
            tracing::warn!(entry, reason, "plugin entry was not cleaned up");
        }
        Happened::Blocked { entry, reason } => {
            tracing::warn!(entry, reason, "plugin entry cannot start");
        }
        Happened::TaskFailed { entry, reason } => {
            tracing::warn!(entry, reason, "a task of a plugin entry failed");
        }
    }
}
