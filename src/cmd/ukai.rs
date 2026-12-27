//! `makima daemon` and `makima ukai`.

use std::collections::BTreeMap;
use std::env;
use std::fs::{self, File};
use std::io::{self, BufRead, IsTerminal, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use async_signal::{Signal, Signals};
use color_eyre::eyre::{Context, bail};
use color_eyre::{Report, Result};
use flate2::read::GzDecoder;
use futures_lite::StreamExt;
use jiff::{Timestamp, tz::TimeZone};
use makima_lua::SessionsElsewhere;
use makima_storage::auth::AUTH_DIR;
use makima_storage::plans::PLANS_DIR;
use makima_storage::{StateDir, now_millis, paths};
use makima_ui::format_size;
use smol::channel;
use tracing::error;
use ukai_cli::{LocalDaemon, RunFlags};
use ukai_client::Failure;
use ukai_daemon::{
    Access, Client, ClientError, Daemon, Mount, NativeSpawner, Network, Options, PATIENCE,
    PluginOptions, Relay, Web, WorkerOptions,
};
use ukai_plugins::{Sources, check_config};
use ukai_protocol::{
    CommandInfo, CopyInfo, CopyPlan, EntryInfo, EntryState, Event, FirstRun, Message, NewThread,
    NodeInfo, Place, ProjectInfo, Remedy, RevocationImpact, StartedThread, ThreadInfo, ThreadState,
    TransferState, ask,
};
use ukai_tui::{Said, invitation_help, qr_lines, transcript};

use super::storage::{SHUTDOWN_SIGNALS, Serving, is_yes, prepare_serve};
use super::subcmd::print_lines;
use crate::cli::{Cli, DaemonAction, ProjectAction, ThreadAction, UkaiAction};

pub const DAEMON_READY_MSG: &str = "ukai daemon ready, node";
const STOPPING_MSG: &str =
    "stopping, and saving what the threads do; press Ctrl-C again to stop at once";
const EXIT_CUT_SHORT: i32 = 130;
const SIGNAL_THREAD: &str = "signal-watch";
const REPEAT_AFTER: Duration = Duration::from_secs(1);
pub const DAEMON_STOPPED_MSG: &str = "ukai daemon stopped";
pub const NO_PROJECTS_MSG: &str = "no projects yet; add one with `makima ukai project add`";
pub const FORGOT_MSG: &str = "forgot the project; its folders are untouched";
pub const ENROLLED_MSG: &str = "enrolled; `makima ukai nodes` lists your machines";
pub const REVOKED_MSG: &str = "revoked; it is shut out of every machine that hears of this";
pub const REVOKE_PROMPT: &str = "revoke it for good? [y/N] ";
pub const NOT_REVOKED_ERR: &str = "nothing was revoked";
pub const COPY_PROMPT: &str = "copy it? [y/N] ";
pub const NOT_COPIED_ERR: &str = "nothing was copied; `--yes` copies without asking";
const OTHER_PROJECT_ERR: &str = "the message names another project than --project";
const OTHER_MACHINE_ERR: &str = "the message names another machine than --on";
pub const PICK_SOURCE_MSG: &str = "pick a copy with --from:";
pub const DELETE_PROMPT: &str = "delete this folder and everything in it? [y/N] ";
pub const FORGET_PROMPT: &str =
    "forget this copy? ukai did not make the folder, so it stays [y/N] ";
pub const COPY_REMOVED_MSG: &str = "removed the copy";
pub const COPY_KEPT_ERR: &str = "nothing was removed";
pub const RELOADED_MSG: &str = "reloaded";
pub const RELEASED_MSG: &str = "released";
pub const DEFAULTS_MSG: &str = "going on without ukai.luau; workers start without a sandbox";
pub const NO_THREADS_MSG: &str = "no threads yet; start one with `makima ukai thread start`";
pub const DELETE_THREAD_PROMPT: &str = "delete it for good? [y/N] ";
pub const LOGGED_OUT_MSG: &str = "every browser of this machine has to log in again";
pub const EXPORTED_MSG: &str =
    "put these on an https:// server, and tell the daemon where with --phone-page";
pub const FOLDER_GONE_MSG: &str = "the folder is gone, so the thread can only be read";
pub const THREAD_KEPT_ERR: &str = "the thread stays";
pub const CHECKED_MSG: &str = "no problems in";
pub const PROBLEMS_ERR: &str = "problems found:";
const NOT_APPLIED: &str =
    "ukai.luau does not run as it is now, and the entries are those from before:";
/// How often `reload-plugins --watch` looks at the files.
const WATCH_POLL: Duration = Duration::from_millis(300);
const PROJECTS_DIR: &str = "projects";
/// Of the state directory. The notes of `memory` are there, by project.
const PROJECT_STATE_DIR: &str = "projects";
const SCRATCH_DIR: &str = "scratch";
const DATE_FORMAT: &str = "%Y-%m-%d %H:%M";
/// Progress is printed once per this many percent.
const PERCENT_STEP: u64 = 10;
const RELAY_OFF: &str = "off";
const REDIAL: Duration = Duration::from_secs(10);
const CLIENT_NAME: &str = "makima ukai";
const APP_DIR: &str = "ukai";
const MIGRATION_POLL: Duration = Duration::from_secs(30);
const IDLE_POLL: Duration = Duration::from_secs(30);
/// Where a program built by Nix has everything it runs on.
const NIX_STORE: &str = "/nix/store";
const UNKNOWN_NODE: &str = "unknown machine";

/// ukai's own state, next to makima's.
fn ukai_dir(state: &StateDir) -> PathBuf {
    state.path().with_file_name(APP_DIR)
}

/// The environment of this process, without what is no text.
fn shell_env() -> BTreeMap<String, String> {
    env::vars_os()
        .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
        .collect()
}

/// The sessions that the daemon of this machine has. With the flags and the environment that this
/// process has now, for a session that goes there.
pub fn sessions(cli: &Cli, state: &StateDir) -> Option<Arc<dyn SessionsElsewhere>> {
    let run = RunFlags {
        lasting: cli.lasting_args(),
        first: FirstRun {
            flags: cli.first_run_args(),
            env: shell_env(),
        },
    };
    Some(Arc::new(LocalDaemon::new(state.clone(), run)))
}

/// How others reach the daemon.
pub struct Reach {
    pub network: Network,
    pub web: Web,
}

pub fn network(relay: Option<String>, no_discovery: bool, no_local_discovery: bool) -> Network {
    Network {
        relay: match relay {
            None => Relay::Public,
            Some(relay) if relay == RELAY_OFF => Relay::Off,
            Some(url) => Relay::Custom(url),
        },
        discovery: !no_discovery,
        local_discovery: !no_local_discovery,
        bind: None,
        redial: REDIAL,
    }
}

/// Runs until SIGINT or SIGTERM (Ctrl-C on Windows), serving `makima.db` as `storage serve` does.
pub fn daemon(
    state: &StateDir,
    listen: SocketAddr,
    advertise: Option<String>,
    reach: Reach,
    projects_dir: Option<PathBuf>,
) -> Result<()> {
    let projects = match projects_dir {
        Some(dir) => std::path::absolute(dir).context("resolve the projects directory")?,
        None => paths::data_dir()
            .context("resolve data directory")?
            .join(PROJECTS_DIR),
    };
    let mut signals = Signals::new(shutdown_signals()).context("listen for shutdown signals")?;
    let (stop, stopped) = channel::bounded::<()>(1);
    let watching = async move {
        signals.next().await;
        let asked = Instant::now();
        say(STOPPING_MSG);
        stop.close();
        while let Some(signal) = signals.next().await {
            if signal.is_ok_and(|signal| insists(signal, asked.elapsed())) {
                process::exit(EXIT_CUT_SHORT);
            }
        }
    };
    // Of its own: a folder that does not answer may hold up every other one.
    thread::Builder::new()
        .name(SIGNAL_THREAD.to_owned())
        .spawn(move || smol::block_on(watching))
        .context("watch for shutdown signals")?;
    let config = paths::config_dir().context("resolve the config directory")?;
    let folders = Folders { projects, config };
    run_daemon(state, listen, advertise, reach, folders, async move {
        let _ = stopped.recv().await;
    })?;
    say(DAEMON_STOPPED_MSG);
    Ok(())
}

/// Whether a signal is a second request, `since` the first one. A closing terminal sends SIGHUP
/// from the kernel and from the shell, and some supervisors signal a process and then its group.
fn insists(signal: Signal, since: Duration) -> bool {
    signal != Signal::Hup && since >= REPEAT_AFTER
}

/// The terminal may be gone already.
fn say(text: &str) {
    let _ = writeln!(io::stderr(), "{text}");
}

/// Closing its terminal ends it in order too, unless `nohup` had it ignore that.
#[cfg(unix)]
fn shutdown_signals() -> Vec<Signal> {
    // SAFETY: nothing else in this process has set how SIGHUP is taken
    let before = unsafe { libc::signal(libc::SIGHUP, libc::SIG_IGN) };
    if before == libc::SIG_IGN {
        return SHUTDOWN_SIGNALS.to_vec();
    }
    [&SHUTDOWN_SIGNALS[..], &[Signal::Hup]].concat()
}

#[cfg(not(unix))]
fn shutdown_signals() -> Vec<Signal> {
    SHUTDOWN_SIGNALS.to_vec()
}

struct Folders {
    projects: PathBuf,
    /// Where `ukai.luau` is.
    config: PathBuf,
}

/// Workers run this very program, also after an update replaced its file, and also behind a
/// launcher.
fn worker_options(state: &StateDir, serving: &Serving) -> Result<WorkerOptions> {
    let binary = env::current_exe().context("find the makima program")?;
    let running = PathBuf::from(format!("/proc/{}/exe", std::process::id()));
    let runs_on = match binary.starts_with(NIX_STORE) {
        true => PathBuf::from(NIX_STORE),
        false => binary.clone(),
    };
    let mut mounts = vec![
        Mount::new(runs_on, Access::Read),
        // The tokens of the daemon and the store, and every session.
        Mount::new(state.path(), Access::None),
        Mount::new(ukai_dir(state), Access::None),
    ];
    let of_the_user = [
        (paths::config_dir(), Access::Read),
        (paths::cache_dir(), Access::Write),
        (paths::logs_dir(), Access::Write),
    ];
    let of_the_user = of_the_user.into_iter();
    mounts.extend(of_the_user.filter_map(|(path, access)| Some(Mount::new(path.ok()?, access))));
    for name in [AUTH_DIR, PLANS_DIR, PROJECT_STATE_DIR] {
        mounts.push(Mount::new(state.ensure_subdir(name)?, Access::Write));
    }
    Ok(WorkerOptions {
        program: match running.exists() {
            true => running,
            false => binary.clone(),
        },
        program_file: binary,
        store: serving.endpoint(),
        state: state.path().to_owned(),
        mounts,
        env: BTreeMap::new(),
        spawner: Arc::new(NativeSpawner),
        idle_poll: IDLE_POLL,
        patience: PATIENCE,
    })
}

fn run_daemon(
    state: &StateDir,
    listen: SocketAddr,
    advertise: Option<String>,
    reach: Reach,
    folders: Folders,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let serving = prepare_serve(state, listen, advertise, &mut io::stderr())?;
    let without_page = reach.web.listen.and_then(|_| ukai_web::check_page().err());
    let daemon = Daemon::start(Options {
        state: state.clone(),
        ukai: ukai_dir(state),
        scratch: folders.projects.with_file_name(SCRATCH_DIR),
        projects: folders.projects,
        makima_version: env!("CARGO_PKG_VERSION").to_owned(),
        store: serving.store() as Arc<_>,
        migration_poll: MIGRATION_POLL,
        network: reach.network,
        web: reach.web,
        workers: worker_options(state, &serving)?,
        plugins: PluginOptions::new(folders.config),
        now: Arc::new(now_millis),
    })?;
    eprintln!("{DAEMON_READY_MSG} {}", daemon.node());
    if let Some(why) = without_page {
        eprintln!("{why}");
    }
    let (stop, stopped) = channel::bounded::<()>(1);
    thread::scope(|scope| {
        let store = scope.spawn(move || {
            serving.run(async move {
                let _ = stopped.recv().await;
            })
        });
        let served = daemon.run(shutdown);
        stop.close();
        match store.join() {
            Ok(Ok(())) => {}
            Ok(Err(error)) => error!(%error, "store server failed"),
            Err(_) => error!("store server panicked"),
        }
        Ok(served?)
    })
}

pub fn run(
    action: UkaiAction,
    state: &StateDir,
    input: &mut dyn BufRead,
    mut out: &mut dyn Write,
) -> Result<()> {
    match action {
        UkaiAction::Check => return check(&paths::config_dir()?, out),
        UkaiAction::Web {
            export: Some(folder),
            ..
        } => return export_web(&folder, out),
        _ => {}
    }
    let mut client = Client::connect(state, CLIENT_NAME)?;
    match action {
        UkaiAction::Check => {}
        UkaiAction::Web { log_out: true, .. } => {
            client.request(ask::LogOutBrowsers {})?;
            writeln!(out, "{LOGGED_OUT_MSG}")?;
        }
        UkaiAction::Web { .. } => {
            let address = client.request(ask::LogInBrowser {})?;
            writeln!(out, "{address}")?;
        }
        UkaiAction::Invite => {
            let invitation = client.request(ask::Invite {})?;
            print_lines(&mut out, qr_lines(&invitation.qr))?;
            let text = invitation.url.as_ref().unwrap_or(&invitation.ticket);
            writeln!(out, "{text}")?;
            print_lines(&mut out, invitation_help(&invitation))?;
        }
        UkaiAction::Thread { action } => threads(&mut client, action, input, out)?,
        UkaiAction::Models { on, refresh } => {
            let models = client.request(ask::ListModels {
                machine: on,
                refresh,
            })?;
            print_lines(&mut out, models.iter().map(|model| model.id.clone()))?;
        }
        UkaiAction::Plugins => plugins(&mut client, out)?,
        UkaiAction::Command { name: None, .. } => {
            let commands = client.request(ask::ListCommands {})?;
            let line = |CommandInfo { name, description }| format!("{name}  {description}");
            print_lines(&mut out, commands.into_iter().map(line))?;
        }
        UkaiAction::Command {
            name: Some(name),
            arguments,
        } => {
            let arguments = arguments.join(" ");
            let shown = client.request(ask::RunCommand { name, arguments })?;
            print_lines(&mut out, shown)?;
        }
        UkaiAction::ForceRelease { entry } => {
            client.request(ask::ForceRelease { entry })?;
            writeln!(out, "{RELEASED_MSG}")?;
            plugins(&mut client, out)?;
        }
        UkaiAction::ReloadPlugins {
            use_defaults: true, ..
        } => {
            client.request(ask::UseDefaultPlugins {})?;
            writeln!(out, "{DEFAULTS_MSG}")?;
            plugins(&mut client, out)?;
        }
        UkaiAction::ReloadPlugins { watch, .. } => {
            if !watch {
                return reload(&mut client, out);
            }
            let config = paths::config_dir()?;
            // First, or what changes during the reload would never be noticed.
            let known = Sources::read(&config)?;
            reload(&mut client, out).or_else(|error| writeln!(out, "{error}"))?;
            watch_plugins(&mut client, &config, known, out)?;
        }
        UkaiAction::Nodes => {
            let nodes = client.request(ask::ListNodes {})?;
            print_lines(&mut out, nodes.iter().map(node_line))?;
        }
        UkaiAction::Project { action } => project(&mut client, action, input, out)?,
    }
    Ok(())
}

/// Text from models, tools and other machines, on its way to a terminal, which would obey control
/// characters in it.
struct Shown<W>(W);

impl<W: Write> Write for Shown<W> {
    /// Gets whole pieces of text, so no character is cut in two.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .write_all(harmless(&String::from_utf8_lossy(bytes)).as_bytes())?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

fn threads(
    client: &mut Client,
    action: ThreadAction,
    input: &mut dyn BufRead,
    mut out: &mut dyn Write,
) -> Result<()> {
    match action {
        ThreadAction::List => {
            let threads = client.request(ask::ListThreads {})?;
            let nodes = client.request(ask::ListNodes {})?;
            if threads.is_empty() {
                writeln!(out, "{NO_THREADS_MSG}")?;
            }
            print_lines(
                &mut out,
                threads.iter().map(|info| thread_line(info, &nodes)),
            )?;
        }
        ThreadAction::Start {
            message,
            project,
            on,
            model,
            from,
            yes,
        } => {
            let message = Box::new(Message {
                text: message,
                project: project.clone(),
                machine_chosen: on.is_some(),
                machine: on.clone(),
            });
            let route = client.request(ask::RouteMessage { message })?;
            if project.is_some() && project != route.project {
                bail!(OTHER_PROJECT_ERR);
            }
            if on.is_some_and(|on| on != route.machine) {
                bail!(OTHER_MACHINE_ERR);
            }
            if let Some(warning) = route.warning {
                writeln!(out, "warning: {warning}")?;
            }
            let new = NewThread {
                id: None,
                machine: Some(route.machine),
                project: route.project,
                model,
                prompt: Some(route.text),
                from,
                confirmed: yes,
                cwd: None,
            };
            let started = start_thread(client, new, input, out)?;
            writeln!(out, "started {} on {}", started.thread, started.machine)?;
        }
        ThreadAction::Send {
            thread,
            message: text,
        } => {
            let machine = machine_of(client, &thread)?.machine;
            client.request(ask::PromptThread {
                machine,
                thread,
                text,
            })?;
        }
        ThreadAction::Show { thread } => {
            let known = machine_of(client, &thread)?;
            let records = client.read_thread(&known.machine, &thread)?;
            print_lines(&mut out, transcript(&records)?.iter().flat_map(said_lines))?;
            if known.folder_missing {
                let projects = client.request(ask::ListProjects {})?;
                writeln!(out, "{}", remedy_line(&known, &projects))?;
            }
        }
        ThreadAction::Stop { thread } => {
            let machine = machine_of(client, &thread)?.machine;
            client.request(ask::StopThread { machine, thread })?;
        }
        ThreadAction::Delete { thread } => {
            let known = machine_of(client, &thread)?;
            let nodes = client.request(ask::ListNodes {})?;
            writeln!(out, "{}", thread_line(&known, &nodes))?;
            if !confirm(DELETE_THREAD_PROMPT, input, out)? {
                bail!(THREAD_KEPT_ERR);
            }
            let machine = known.machine;
            client.request(ask::DeleteThread { machine, thread })?;
        }
    }
    Ok(())
}

fn said_lines(said: &Said) -> Vec<String> {
    let (first, rest, text) = match said {
        Said::User(text) => ("you> ", "", text),
        Said::Agent(text) => ("agent> ", "", text),
        Said::Tool { name, input } => return vec![format!("{name}> {input}")],
        Said::Output { text, .. } => ("  ", "  ", text),
    };
    let mut lines = text.lines();
    let first = lines.next().map(|line| format!("{first}{line}"));
    let rest = lines.map(|line| format!("{rest}{line}"));
    first.into_iter().chain(rest).collect()
}

/// What to do about a thread whose folder is gone.
fn remedy_line(thread: &ThreadInfo, projects: &[ProjectInfo]) -> String {
    let help = match thread.remedy(projects) {
        Some(Remedy::CopyAgain(project)) => format!(
            "; copy the project again with `makima ukai project copy {} --to {}`",
            project.id, thread.machine
        ),
        Some(Remedy::Relocate(project)) => format!(
            "; say where the project is now with `makima ukai project relocate {} <PATH>` on its machine",
            project.id
        ),
        None => String::new(),
    };
    format!("{}: {FOLDER_GONE_MSG}{help}", thread.cwd)
}

/// Starts a thread, and asks the user about the copy that it may need.
fn start_thread(
    client: &mut Client,
    mut new: NewThread,
    input: &mut dyn BufRead,
    mut out: &mut dyn Write,
) -> Result<StartedThread> {
    if let (Some(project), Some(to)) = (&new.project, &new.machine) {
        let plan = client.request(ask::PlanCopy {
            project: project.clone(),
            to: to.clone(),
            from: new.from.clone(),
        });
        // Without one there is nothing to copy, or the start says what is wrong.
        if let Ok(plan) = plan {
            print_warnings(&plan);
        }
    }
    loop {
        let thread = Box::new(new.clone());
        let error = match client.request(ask::StartThread { thread }) {
            Err(ClientError::Daemon(error)) => error,
            started => return Ok(started?),
        };
        let nodes = client.request(ask::ListNodes {})?;
        let failure = Failure::of(&error);
        if let Some(Failure::PrimaryOffline(Some(copies))) = &failure {
            if !copies.is_empty() {
                writeln!(out, "{PICK_SOURCE_MSG}")?;
            }
            let lines = copies
                .iter()
                .map(|copy| format!("  {}  {}", copy.place.machine, copy_line(copy, &nodes)));
            print_lines(&mut out, lines)?;
        }
        let Some(Failure::Confirm(plan)) = failure else {
            bail!(error);
        };
        let to = new.machine.clone().unwrap_or_default();
        writeln!(out, "{}", plan_line(&plan, &to, &nodes))?;
        writeln!(out, "{}", plan.confirm.unwrap_or_default())?;
        if !confirm(COPY_PROMPT, input, out)? {
            bail!(NOT_COPIED_ERR);
        }
        new.confirmed = true;
    }
}

fn machine_of(client: &mut Client, thread: &str) -> Result<ThreadInfo> {
    let threads = client.request(ask::ListThreads {})?;
    let mut threads = threads.into_iter();
    match threads.find(|known| known.id == thread) {
        Some(known) => Ok(known),
        None => bail!("no thread {thread}"),
    }
}

fn thread_line(thread: &ThreadInfo, nodes: &[NodeInfo]) -> String {
    let state = match &thread.state {
        _ if !thread.online => "offline".to_owned(),
        _ if thread.folder_missing => "folder is gone".to_owned(),
        ThreadState::Copying { bytes, total } => {
            let percent = (bytes * 100).checked_div(*total).unwrap_or(0).min(100);
            format!("copying {percent}%")
        }
        ThreadState::Resting => "resting".to_owned(),
        ThreadState::Idle => thread.jobs_only().unwrap_or_else(|| "idle".to_owned()),
        ThreadState::Working => "working".to_owned(),
        ThreadState::Waiting { .. } => "waits for you".to_owned(),
        ThreadState::Failed { reason } => format!("failed: {}", one_line(reason)),
    };
    let on = name_of(&thread.machine, nodes);
    format!("{}  {on}  {state}  {}", thread.id, one_line(&thread.title))
}

/// Everything that can be wrong with the user's plugins without running them.
fn check(config: &Path, out: &mut dyn Write) -> Result<()> {
    let report = check_config(config)?;
    if report.problems.is_empty() {
        writeln!(out, "{CHECKED_MSG} {} files", report.checked)?;
        return Ok(());
    }
    bail!("{PROBLEMS_ERR}\n{}", report.problems.join("\n"));
}

fn reload(client: &mut Client, out: &mut dyn Write) -> Result<()> {
    client.request(ask::ReloadPlugins {})?;
    writeln!(out, "{RELOADED_MSG}")?;
    plugins(client, out)
}

/// Returns only with an error.
fn watch_plugins(
    client: &mut Client,
    config: &Path,
    mut known: Sources,
    out: &mut dyn Write,
) -> Result<()> {
    loop {
        thread::sleep(WATCH_POLL);
        // An editor may be halfway through.
        let Ok(now) = Sources::read(config) else {
            continue;
        };
        if now == known {
            continue;
        }
        known = now;
        match reload(client, out) {
            Err(error) if error.downcast_ref().is_some_and(is_refusal) => {
                writeln!(out, "{error}")?;
            }
            reloaded => reloaded?,
        }
    }
}

/// Whether the daemon answered, and did not like it.
fn is_refusal(error: &ClientError) -> bool {
    matches!(error, ClientError::Daemon(_))
}

fn plugins(client: &mut Client, mut out: &mut dyn Write) -> Result<()> {
    let info = client.request(ask::ListPlugins {})?;
    if let Some(problem) = &info.problem {
        writeln!(out, "{NOT_APPLIED}\n  {problem}")?;
    }
    print_lines(&mut out, info.entries.iter().flat_map(entry_lines))?;
    Ok(())
}

fn entry_lines(entry: &EntryInfo) -> Vec<String> {
    let state = match entry.state {
        EntryState::Disabled => "disabled",
        EntryState::Refused => "refused",
        EntryState::Inactive => "waiting",
        EntryState::Loading => "starting",
        EntryState::Active => "active",
        EntryState::Unloading => "stopping",
        EntryState::Failed => "failed",
        EntryState::Quarantined => "quarantined",
    };
    let released = if entry.released {
        ", force-released"
    } else {
        ""
    };
    let mut lines = vec![format!(
        "{}  {state}{released}  {}",
        entry.path, entry.package
    )];
    let diagnostic = entry.diagnostic.iter().flat_map(|text| text.lines());
    lines.extend(diagnostic.map(|line| format!("  {line}")));
    lines
}

fn harmless(text: &str) -> String {
    let is_shown = |char: &char| !char.is_control() || matches!(char, '\n' | '\t');
    text.chars().filter(is_shown).collect()
}

/// A name from another machine takes one line.
fn one_line(name: &str) -> String {
    name.lines().collect::<Vec<_>>().join(" ")
}

/// Runs a command on stdin and stdout. A pipe gets every text as it is.
pub fn on_stdio(
    command: impl FnOnce(&mut dyn BufRead, &mut dyn Write) -> Result<()>,
) -> Result<()> {
    let (mut input, mut out) = (io::stdin().lock(), io::stdout().lock());
    let done = match out.is_terminal() {
        true => command(&mut input, &mut Shown(out)),
        false => command(&mut input, &mut out),
    };
    done.map_err(|error| {
        let said = format!("{error:#}");
        let shown = harmless(&said);
        match io::stderr().is_terminal() && shown != said {
            true => Report::msg(shown),
            false => error,
        }
    })
}

/// `makima daemon enroll` and `makima daemon revoke`.
pub fn membership(
    action: DaemonAction,
    state: &StateDir,
    input: &mut dyn BufRead,
    out: &mut dyn Write,
) -> Result<()> {
    let mut client = Client::connect(state, CLIENT_NAME)?;
    match action {
        DaemonAction::Enroll { ticket: None, .. } => {
            let invitation = client.request(ask::Invite {})?;
            writeln!(out, "{}", invitation.ticket)?;
        }
        DaemonAction::Enroll {
            ticket: Some(ticket),
            ..
        } => {
            client.request(ask::Enroll { ticket })?;
            writeln!(out, "{ENROLLED_MSG}")?;
        }
        DaemonAction::Revoke {
            node,
            keep,
            decline,
            yes,
        } => {
            let impact = client.request(ask::RevocationImpactOf {
                node: node.clone(),
                keep_nodes: keep.clone(),
                decline_revocations: decline.clone(),
            })?;
            let nodes = client.request(ask::ListNodes {})?;
            for line in impact_lines(&node, &impact, &keep, &decline, &nodes) {
                writeln!(out, "{line}")?;
            }
            if !yes && !confirm(REVOKE_PROMPT, input, out)? {
                bail!(NOT_REVOKED_ERR);
            }
            client.request(ask::RevokeNode {
                node,
                keep_nodes: keep,
                decline_revocations: decline,
            })?;
            writeln!(out, "{REVOKED_MSG}")?;
        }
    }
    Ok(())
}

fn confirm(prompt: &str, input: &mut dyn BufRead, out: &mut dyn Write) -> Result<bool> {
    write!(out, "{prompt}")?;
    out.flush()?;
    let mut answer = String::new();
    input.read_line(&mut answer)?;
    Ok(is_yes(&answer))
}

fn impact_lines(
    node: &str,
    impact: &RevocationImpact,
    keep: &[String],
    decline: &[String],
    nodes: &[NodeInfo],
) -> Vec<String> {
    let named = |id: &str| format!("{id}  {}", name_of(id, nodes));
    let mut lines = vec![format!("revoking {}", named(node))];
    lines.extend(impact.introduced.iter().map(|id| {
        let fate = if keep.contains(id) {
            "stays"
        } else {
            "is revoked too (--keep to spare it)"
        };
        format!("  it let in {}: {fate}", named(id))
    }));
    lines.extend(impact.revoked.iter().map(|id| {
        let fate = if decline.contains(id) {
            "comes back"
        } else {
            "stays revoked (--decline to bring it back)"
        };
        format!("  revoked by what goes: {}: {fate}", named(id))
    }));
    lines
}

fn name_of(id: &str, nodes: &[NodeInfo]) -> String {
    let node = nodes.iter().find(|node| node.id == id);
    node.map_or_else(|| UNKNOWN_NODE.to_owned(), |node| one_line(&node.name))
}

fn project(
    client: &mut Client,
    action: ProjectAction,
    input: &mut dyn BufRead,
    mut out: &mut dyn Write,
) -> Result<()> {
    let nodes = client.request(ask::ListNodes {})?;
    match action {
        ProjectAction::Add { path, name } => {
            let added = client.request(ask::AddProject {
                path: absolute(path.as_deref().unwrap_or(Path::new(".")))?,
                name,
            })?;
            print_lines(&mut out, project_lines(&added, &nodes))?;
        }
        ProjectAction::List => {
            let projects = client.request(ask::ListProjects {})?;
            if projects.is_empty() {
                writeln!(out, "{NO_PROJECTS_MSG}")?;
            }
            let lines = projects
                .iter()
                .flat_map(|project| project_lines(project, &nodes));
            print_lines(&mut out, lines)?;
        }
        ProjectAction::Remove { project } => {
            client.request(ask::RemoveProject { project })?;
            writeln!(out, "{FORGOT_MSG}")?;
        }
        ProjectAction::Relocate { project, path } => {
            let path = absolute(&path)?;
            let moved = client.request(ask::RelocatePrimary { project, path })?;
            print_lines(&mut out, project_lines(&moved, &nodes))?;
        }
        ProjectAction::Copy {
            project,
            to,
            from,
            yes,
        } => {
            let planned = client.request(ask::PlanCopy {
                project: project.clone(),
                to: to.clone(),
                from: from.clone(),
            });
            let plan = match planned {
                Err(ClientError::Daemon(error))
                    if matches!(Failure::of(&error), Some(Failure::PrimaryOffline(_))) =>
                {
                    let projects = client.request(ask::ListProjects {})?;
                    print_lines(&mut out, source_lines(&project, &to, &projects, &nodes))?;
                    bail!(error);
                }
                planned => planned?,
            };
            writeln!(out, "{}", plan_line(&plan, &to, &nodes))?;
            print_warnings(&plan);
            if let Some(reason) = &plan.confirm
                && !yes
            {
                writeln!(out, "{reason}")?;
                if !confirm(COPY_PROMPT, input, out)? {
                    bail!(NOT_COPIED_ERR);
                }
            }
            let id = client.request(ask::StartCopy {
                project,
                to,
                from: Some(plan.from),
            })?;
            follow(client, &id, out)?;
        }
        ProjectAction::MakePrimary { project, on } => {
            let machine = on;
            let changed = client.request(ask::MakePrimary { project, machine })?;
            print_lines(&mut out, project_lines(&changed, &nodes))?;
        }
        ProjectAction::RemoveCopy { project, on } => {
            let projects = client.request(ask::ListProjects {})?;
            let copy = projects
                .into_iter()
                .filter(|found| found.id == project)
                .flat_map(|found| found.copies)
                .find(|copy| copy.place.machine == on);
            let Some(copy) = copy else {
                bail!("project {project} has no copy on {}", name_of(&on, &nodes));
            };
            writeln!(out, "{}", place_line(&copy.place, &nodes))?;
            let prompt = if copy.created_by_ukai {
                DELETE_PROMPT
            } else {
                FORGET_PROMPT
            };
            if !confirm(prompt, input, out)? {
                bail!(COPY_KEPT_ERR);
            }
            client.request(ask::RemoveCopy {
                project,
                machine: on,
                path: copy.place.path,
            })?;
            writeln!(out, "{COPY_REMOVED_MSG}")?;
        }
    }
    Ok(())
}

/// Writes the web client as any web server can send it.
fn export_web(folder: &Path, out: &mut dyn Write) -> Result<()> {
    ukai_web::check_whole().map_err(Report::msg)?;
    fs::create_dir_all(folder).with_context(|| format!("create {}", folder.display()))?;
    for asset in ukai_web::ASSETS {
        let path = folder.join(asset.name);
        let mut file = File::create(&path).with_context(|| format!("create {}", path.display()))?;
        io::copy(&mut GzDecoder::new(asset.gzip), &mut file)
            .with_context(|| format!("write {}", path.display()))?;
        writeln!(out, "{}", path.display())?;
    }
    writeln!(out, "{EXPORTED_MSG}")?;
    Ok(())
}

/// Prints how a copy goes until it is over.
fn follow(client: &mut Client, id: &str, out: &mut dyn Write) -> Result<()> {
    let mut printed = 0;
    loop {
        let state = match client.next_event()? {
            Event::Transfer { id: of, state, .. } if of == id => state,
            _ => continue,
        };
        match state {
            TransferState::Copying { bytes, total } => {
                let percent = (bytes * 100).checked_div(total).unwrap_or(0).min(100);
                let step = percent / PERCENT_STEP;
                if step != printed {
                    printed = step;
                    let (bytes, total) = (format_size(bytes), format_size(total));
                    writeln!(out, "{percent:>3}%  {bytes} of {total}")?;
                }
            }
            TransferState::Copied { path } => return Ok(writeln!(out, "copied to {path}")?),
            TransferState::Failed { message } => bail!(message),
        }
    }
}

fn plan_line(plan: &CopyPlan, to: &str, nodes: &[NodeInfo]) -> String {
    format!(
        "copying {} files, {}, from {} to {}:{}",
        plan.files,
        format_size(plan.bytes),
        name_of(&plan.from, nodes),
        name_of(to, nodes),
        plan.path,
    )
}

fn print_warnings(plan: &CopyPlan) {
    for warning in &plan.warnings {
        eprintln!("warning: {}", harmless(warning));
    }
}

/// The copies that may stand in for the primary.
fn source_lines(
    project: &str,
    to: &str,
    projects: &[ProjectInfo],
    nodes: &[NodeInfo],
) -> Vec<String> {
    let copies: Vec<String> = projects
        .iter()
        .filter(|found| found.id == project)
        .flat_map(|found| &found.copies)
        .filter(|copy| copy.place.machine != to)
        .map(|copy| format!("  {}  {}", copy.place.machine, copy_line(copy, nodes)))
        .collect();
    if copies.is_empty() {
        return copies;
    }
    [vec![PICK_SOURCE_MSG.to_owned()], copies].concat()
}

/// The daemon has another working directory.
fn absolute(path: &Path) -> Result<String> {
    let absolute =
        std::path::absolute(path).with_context(|| format!("resolve {}", path.display()))?;
    Ok(absolute.to_string_lossy().into_owned())
}

fn node_line(node: &NodeInfo) -> String {
    let status = match (&node.problem, node.this, node.online) {
        (Some(problem), ..) => problem,
        (None, true, _) => "this machine",
        (None, false, true) => "online",
        (None, false, false) => "offline",
    };
    let kind = if node.client_only { ", a phone" } else { "" };
    let (name, status) = (one_line(&node.name), one_line(status));
    format!("{}  {name}  {status}{kind}", node.id)
}

fn project_lines(project: &ProjectInfo, nodes: &[NodeInfo]) -> Vec<String> {
    let mut lines = vec![
        format!("{}  {}", project.id, one_line(&project.name)),
        format!("  primary  {}", place_line(&project.primary, nodes)),
    ];
    lines.extend(
        project
            .copies
            .iter()
            .map(|copy| format!("  copy     {}", copy_line(copy, nodes))),
    );
    lines
}

fn place_line(place: &Place, nodes: &[NodeInfo]) -> String {
    format!("{}:{}", name_of(&place.machine, nodes), place.path)
}

fn copy_line(copy: &CopyInfo, nodes: &[NodeInfo]) -> String {
    let date = i64::try_from(copy.copied_at_ms)
        .ok()
        .and_then(|at| Timestamp::from_millisecond(at).ok())
        .map(|at| at.to_zoned(TimeZone::system()).strftime(DATE_FORMAT));
    let date = date.map_or_else(String::new, |date| date.to_string());
    format!(
        "{}  copied {date} from {}",
        place_line(&copy.place, nodes),
        name_of(&copy.from, nodes)
    )
}

#[cfg(test)]
mod tests {
    use std::thread;
    use std::time::Instant;

    use makima_store_remote::{RemoteStore, discovery};
    use ukai_daemon::find;

    use super::*;
    use crate::cmd::storage::ALREADY_SERVING_ERR;

    const LOOPBACK: &str = "127.0.0.1:0";
    const CONFIG_DIR: &str = "config";
    const START_LIMIT: Duration = Duration::from_secs(20);

    fn offline() -> Network {
        Network {
            bind: Some(LOOPBACK.parse().unwrap()),
            ..network(Some(RELAY_OFF.to_owned()), true, true)
        }
    }

    fn output(action: UkaiAction, state: &StateDir) -> Result<String> {
        let mut out = Vec::new();
        run(action, state, &mut io::empty(), &mut out)?;
        Ok(String::from_utf8(out)?)
    }

    /// They would set the clipboard, or write over what the user is about to confirm.
    #[test]
    fn nothing_that_is_shown_drives_the_terminal() {
        const HOSTILE: &str = "\u{1b}]52;c;aGk=\u{7}\u{1b}[2K\r\u{9b}1Ahi\u{8}\u{7f}";
        let harmless = "]52;c;aGk=[2K1Ahi";
        let mut shown = Vec::new();
        let mut out = Shown(&mut shown);
        let said = Said::Agent(format!("one\ttwo\n{HOSTILE}"));
        print_lines(&mut out, said_lines(&said)).unwrap();
        assert!(!confirm(&format!("{HOSTILE}? "), &mut io::empty(), &mut out).unwrap());
        let expected = format!("agent> one\ttwo\n{harmless}\n{harmless}? ");
        assert_eq!(String::from_utf8(shown).unwrap(), expected);
    }

    fn named(id: &str, name: &str) -> NodeInfo {
        NodeInfo {
            id: id.to_owned(),
            name: name.to_owned(),
            online: false,
            this: false,
            client_only: false,
            problem: None,
        }
    }

    /// A machine chooses its own name.
    #[test]
    fn a_name_adds_no_line_to_what_is_confirmed() {
        let nodes = [
            named("a", "one\n  it let in b  two: stays"),
            named("b", "two"),
        ];
        let impact = RevocationImpact {
            introduced: vec!["b".to_owned()],
            revoked: Vec::new(),
        };
        let lines = impact_lines("a", &impact, &[], &[], &nodes);
        assert_eq!(lines.len(), 2);
        assert!(lines.iter().all(|line| !line.contains('\n')), "{lines:?}");
        assert!(!node_line(&nodes[0]).contains('\n'));
    }

    #[test]
    fn a_machine_that_is_not_understood_says_which_one_to_update() {
        const PROBLEM: &str = "desk has an older version of ukai; update makima there";
        let node = NodeInfo {
            problem: Some(PROBLEM.to_owned()),
            ..named("a", "desk")
        };
        assert!(node_line(&node).contains(PROBLEM));
    }

    fn on_project(action: ProjectAction) -> UkaiAction {
        UkaiAction::Project { action }
    }

    fn state_in(root: &Path) -> StateDir {
        StateDir::from_path(root.join("makima"))
    }

    fn eventually<T>(mut check: impl FnMut() -> Option<T>) -> T {
        let started = Instant::now();
        loop {
            if let Some(found) = check() {
                return found;
            }
            assert!(started.elapsed() < START_LIMIT, "it never happened");
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn the_web_client_is_exported_ready_to_be_served() {
        let folder = tempfile::tempdir().unwrap();
        let mut out = Vec::new();
        export_web(&folder.path().join("new"), &mut out).unwrap();
        let page = fs::read_to_string(folder.path().join("new/index.html")).unwrap();
        assert!(page.contains("<script"), "{page}");
        for asset in ukai_web::ASSETS {
            assert!(folder.path().join("new").join(asset.name).is_file());
        }
        assert!(String::from_utf8(out).unwrap().contains(EXPORTED_MSG));
    }

    /// Runs `check` while a daemon serves `root`.
    fn with_daemon(root: &Path, check: impl FnOnce(&StateDir)) {
        let state = state_in(root);
        thread::scope(|scope| {
            // Dropped by a failing check too, which stops the daemon.
            let (stop, stopped) = channel::bounded::<()>(1);
            let daemon = scope.spawn(|| {
                run_daemon(
                    &state,
                    LOOPBACK.parse().unwrap(),
                    None,
                    Reach {
                        network: offline(),
                        web: Web::default(),
                    },
                    Folders {
                        projects: root.join(PROJECTS_DIR),
                        config: root.join(CONFIG_DIR),
                    },
                    async move {
                        let _ = stopped.recv().await;
                    },
                )
            });
            eventually(|| find(&state).ok());
            check(&state);
            stop.close();
            daemon.join().unwrap().unwrap();
        });
    }

    fn member(action: DaemonAction, state: &StateDir, answer: &str) -> Result<String> {
        let mut out = Vec::new();
        membership(action, state, &mut answer.as_bytes(), &mut out)?;
        Ok(String::from_utf8(out)?)
    }

    fn print_ticket(state: &StateDir) -> String {
        let print = DaemonAction::Enroll {
            ticket: None,
            print_ticket: true,
        };
        member(print, state, "").unwrap()
    }

    fn enroll_with(ticket: String) -> DaemonAction {
        DaemonAction::Enroll {
            ticket: Some(ticket),
            print_ticket: false,
        }
    }

    fn add(folder: &Path, state: &StateDir) -> String {
        fs::create_dir_all(folder).unwrap();
        let path = Some(folder.to_owned());
        output(on_project(ProjectAction::Add { path, name: None }), state).unwrap()
    }

    fn first_word(text: &str) -> String {
        text.split_whitespace().next().unwrap().to_owned()
    }

    #[test]
    fn the_daemon_serves_the_store_and_project_commands() {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("app");
        let state = state_in(root.path());
        assert!(output(UkaiAction::Nodes, &state).is_err(), "no daemon yet");
        with_daemon(root.path(), |state| {
            let server = discovery::read(state).unwrap().unwrap();
            RemoteStore::connect_once(&server.url, &server.token).unwrap();
            let second = prepare_serve(state, LOOPBACK.parse().unwrap(), None, &mut Vec::new());
            let refused = second.err().unwrap().to_string();
            assert!(refused.starts_with(ALREADY_SERVING_ERR), "{refused}");

            let nodes = output(UkaiAction::Nodes, state).unwrap();
            assert!(nodes.contains("this machine"));
            let list = || output(on_project(ProjectAction::List), state).unwrap();
            assert!(list().contains(NO_PROJECTS_MSG));
            let added = add(&folder, state);
            assert_eq!(list(), added);
            let project = first_word(&added);
            output(on_project(ProjectAction::Remove { project }), state).unwrap();
            assert!(folder.is_dir());

            let ticket = print_ticket(state);
            assert!(ticket.starts_with("ukai1") && ticket.split_whitespace().count() == 1);
            assert!(member(enroll_with(ticket), state, "").is_err());
            let invitation = output(UkaiAction::Invite, state).unwrap();
            assert!(invitation.contains("makima daemon enroll ukai1"));
            assert!(invitation.contains("██"), "{invitation}");
            let revoke = DaemonAction::Revoke {
                node: "0a".repeat(32),
                keep: Vec::new(),
                decline: Vec::new(),
                yes: false,
            };
            let kept = member(revoke, state, "n\n").unwrap_err();
            assert_eq!(kept.to_string(), NOT_REVOKED_ERR);
        });
        assert!(discovery::read(&state).unwrap().is_none());
    }

    #[test]
    fn a_project_is_copied_and_the_copy_removed_after_a_question() {
        let (desk, laptop) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        with_daemon(desk.path(), |at_desk| {
            let folder = desk.path().join("app");
            let project = first_word(&add(&folder, at_desk));
            fs::write(folder.join("a"), "a").unwrap();
            with_daemon(laptop.path(), |at_laptop| {
                member(enroll_with(print_ticket(at_desk)), at_laptop, "").unwrap();
                let list = || output(on_project(ProjectAction::List), at_laptop).unwrap();
                eventually(|| list().contains(&project).then_some(()));
                let nodes = output(UkaiAction::Nodes, at_laptop).unwrap();
                let this = nodes.lines().find(|line| line.contains("this machine"));
                let on = first_word(this.unwrap());

                let copy = ProjectAction::Copy {
                    project: project.clone(),
                    to: on.clone(),
                    from: None,
                    yes: false,
                };
                let copied = output(on_project(copy), at_laptop).unwrap();
                assert!(
                    copied.starts_with("copying 1 files, 1 B, from "),
                    "{copied}"
                );
                let path = PathBuf::from(copied.trim_end().rsplit(' ').next().unwrap());
                assert!(path.starts_with(fs::canonicalize(laptop.path()).unwrap()));
                assert_eq!(fs::read(path.join("a")).unwrap(), b"a");
                assert!(list().contains("  copied "));

                let other = nodes.lines().find(|line| !line.contains("this machine"));
                let from = first_word(other.unwrap());
                for (machine, primary) in [(&on, &path), (&from, &folder)] {
                    let make_primary = ProjectAction::MakePrimary {
                        project: project.clone(),
                        on: machine.clone(),
                    };
                    let made = output(on_project(make_primary), at_laptop).unwrap();
                    let line = made.lines().find(|line| line.contains("  primary  "));
                    let name = primary.file_name().unwrap().to_str().unwrap();
                    assert!(line.unwrap().ends_with(name), "{made}");
                    assert_eq!(list(), made);
                }

                let remove = |answer: &str| {
                    let (project, on) = (project.clone(), on.clone());
                    let action = on_project(ProjectAction::RemoveCopy { project, on });
                    let mut out = Vec::new();
                    let removed = run(action, at_laptop, &mut answer.as_bytes(), &mut out);
                    (removed, String::from_utf8(out).unwrap())
                };
                let (kept, asked) = remove("n\n");
                assert_eq!(kept.unwrap_err().to_string(), COPY_KEPT_ERR);
                assert!(asked.contains(path.to_str().unwrap()) && asked.contains(DELETE_PROMPT));
                assert!(path.is_dir());
                remove("y\n").0.unwrap();
                assert!(!path.exists() && folder.is_dir());
            });
        });
    }

    fn write(path: PathBuf, text: &str) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    #[test]
    fn plugins_are_listed_reloaded_and_released_by_name() {
        const POLICY: &str =
            "return { configure = { ['transfer-policy'] = { confirm_above_bytes = 0 } } }";
        let (desk, laptop) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        write(laptop.path().join("config/ukai.luau"), POLICY);
        with_daemon(laptop.path(), |state| {
            let shown = output(UkaiAction::Plugins, state).unwrap();
            assert!(shown.contains("spawner  active  native spawner"), "{shown}");
            let reload = || {
                let action = UkaiAction::ReloadPlugins {
                    watch: false,
                    use_defaults: false,
                };
                output(action, state)
            };
            assert!(reload().unwrap().starts_with(RELOADED_MSG));
            write(
                laptop.path().join("config/ukai.luau"),
                "return { nonsense = 1 }",
            );
            let refused = reload().unwrap_err().to_string();
            assert!(refused.contains("nonsense"), "{refused}");
            let shown = output(UkaiAction::Plugins, state).unwrap();
            assert!(shown.starts_with(NOT_APPLIED), "{shown}");
            let entry = "nobody".to_owned();
            assert!(output(UkaiAction::ForceRelease { entry }, state).is_err());
            write(laptop.path().join("config/ukai.luau"), POLICY);
            reload().unwrap();

            with_daemon(desk.path(), |at_desk| {
                let folder = desk.path().join("app");
                let project = first_word(&add(&folder, at_desk));
                fs::write(folder.join("a"), "a").unwrap();
                let start = ThreadAction::Start {
                    message: "@project:app go".to_owned(),
                    project: Some("another".to_owned()),
                    on: None,
                    model: None,
                    from: None,
                    yes: false,
                };
                let refused = output(UkaiAction::Thread { action: start }, at_desk);
                assert_eq!(refused.unwrap_err().to_string(), OTHER_PROJECT_ERR);
                member(enroll_with(print_ticket(at_desk)), state, "").unwrap();
                let list = || output(on_project(ProjectAction::List), state).unwrap();
                eventually(|| list().contains(&project).then_some(()));
                let nodes = output(UkaiAction::Nodes, state).unwrap();
                let this = nodes.lines().find(|line| line.contains("this machine"));
                let copy = ProjectAction::Copy {
                    project,
                    to: first_word(this.unwrap()),
                    from: None,
                    yes: false,
                };
                let mut out = Vec::new();
                let asked = run(on_project(copy), state, &mut "n\n".as_bytes(), &mut out);
                assert_eq!(asked.unwrap_err().to_string(), NOT_COPIED_ERR);
                assert!(String::from_utf8(out).unwrap().contains("that is a lot"));
            });
        });
    }

    #[test]
    fn check_reports_a_type_error_and_a_composition_that_cannot_run() {
        const PLUGIN: &str = "--!strict\nlocal plugin = require '@ukai-plugin'\nreturn plugin.consumer<<unknown>> { name = 'mine', init = function() end }\n";
        let config = tempfile::tempdir().unwrap();
        let checked = || {
            let mut out = Vec::new();
            check(config.path(), &mut out)?;
            Ok::<_, Report>(String::from_utf8(out)?)
        };
        write(config.path().join("ukai/mine.luau"), PLUGIN);
        write(
            config.path().join("ukai.luau"),
            "return { add = { { id = 'mine', package = 'mine' } } }",
        );
        assert!(checked().unwrap().starts_with(CHECKED_MSG));
        write(
            config.path().join("ukai/mine.luau"),
            &PLUGIN.replace("'mine'", "5"),
        );
        let problems = checked().unwrap_err().to_string();
        assert!(problems.contains("mine.luau:3:"), "{problems}");
        write(config.path().join("ukai/mine.luau"), PLUGIN);
        write(
            config.path().join("ukai.luau"),
            "return { add = { { id = 'mine', package = 'yours' } } }",
        );
        let problems = checked().unwrap_err().to_string();
        assert!(problems.contains("'yours'"), "{problems}");
    }

    fn copy_info(machine: &str, created_by_ukai: bool) -> CopyInfo {
        CopyInfo {
            place: Place {
                machine: machine.to_owned(),
                path: "/copy".to_owned(),
            },
            copied_at_ms: 0,
            from: "desk".to_owned(),
            created_by_ukai,
        }
    }

    #[test]
    fn copies_that_can_replace_an_offline_primary_are_listed() {
        let project = |id: &str, copies| ProjectInfo {
            id: id.to_owned(),
            name: "app".to_owned(),
            primary: copy_info("desk", false).place,
            copies,
            missing: Vec::new(),
        };
        let projects = [
            project(
                "prj_1",
                vec![copy_info("laptop", true), copy_info("phone", true)],
            ),
            project("prj_2", vec![copy_info("tablet", true)]),
        ];
        let lines = source_lines("prj_1", "phone", &projects, &[]);
        assert_eq!(lines[0], PICK_SOURCE_MSG);
        assert_eq!(lines.len(), 2);
        assert!(lines[1].contains("laptop") && lines[1].contains("copied "));
        assert!(source_lines("prj_2", "tablet", &projects, &[]).is_empty());
    }
}
