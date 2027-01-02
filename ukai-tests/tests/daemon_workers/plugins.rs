//! Spawners of the user, and what they cannot do to threads that run.

use serde::de::DeserializeOwned;
use test_case::test_case;
use ukai_daemon::{Client as Ukai, ClientError, RECOVERY_PAUSE, RESTS};
use ukai_protocol::{
    EntryInfo, EntryState, NewThread, PluginsInfo, ProjectInfo, Request, StartedThread,
};

use super::fleet::{next_push, screen};
use super::rc::DaemonProcess;
use super::*;

const MARK: &str = "SPAWNED_BY";
/// Long enough for a spawner that answers, and one that never does is waited for four times.
const SPAWNER_PATIENCE: Duration = Duration::from_secs(3);
const NEVER_ANSWERS: &str = "too long";
pub(super) const SANDBOX: &str = "sandbox";
/// Starts workers through `env`, which leaves a mark on them. It needs `rules`, and with `stuck` it
/// cannot clean up.
const SPAWNER: &str = "--!strict
local plugin = require '@ukai-plugin'
local spawner = require '@ukai-contracts/spawner'
local rules = require './rules-contract'

type Settings = { read mark: string?, read wrong: string?, read stuck: boolean? }

return plugin.provider<<Settings, spawner.Service>> {
  name = 'marking',
  contract = spawner,
  requires = { rules },
  build = function(context, settings)
    if settings.wrong == 'build' then
      error 'cannot start'
    end
    if settings.stuck then
      context:effect(function()
        return function()
          error 'cannot clean up'
        end
      end)
    end
    return {
      spec = function(_self: spawner.Service, request: spawner.Request): spawner.Spec
        if settings.wrong == 'hang' then
          while true do
          end
        elseif settings.wrong == 'raise' then
          error 'no idea how'
        elseif settings.wrong == 'shape' then
          return {} :: any
        elseif settings.wrong == 'wait' then
          while true do
            coroutine.yield()
          end
        end
        local launcher = if settings.wrong == 'launcher' then 'nice' else 'env'
        local argv = { launcher, 'SPAWNED_BY=' .. (settings.mark or 'plugin') }
        for _, argument in request.argv do
          table.insert(argv, argument)
        end
        return {
          argv = argv,
          env = request.env,
          cwd = request.cwd,
          mounts = if settings.wrong == 'mounts' then {} else request.mounts,
          network = if settings.wrong == 'network' then 'none' else 'host',
        }
      end,
    }
  end,
}
";
const GUIDE: &str = include_str!("../../../site/docs/content/ukai-plugins/_index.md");
const LUAU_BLOCK: &str = "```luau\n";
const OPEN: &str = "is-open";
const RULES_CONTRACT: &str = "--!strict
local plugin = require '@ukai-plugin'
export type Service = {}
return plugin.contract<<Service>> { name = 'test/rules', version = 1 }
";
const RULES: &str = "--!strict
local plugin = require '@ukai-plugin'
local rules = require './rules-contract'
return plugin.provider<<unknown, rules.Service>> {
  name = 'rules', contract = rules, build = function() return {} end,
}
";
const RULES_ENTRY: &str = "{ id = 'rules', package = 'rules' }";
const LAUNCHERS: &str = "configure = { workers = { allowed_launchers = { 'env', 'makima' } } }";

fn write(home: &Home, path: &str, text: &str) {
    let path = home.place.ukai_config().join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let partial = path.with_extension("tmp");
    fs::write(&partial, text).unwrap();
    fs::rename(partial, path).unwrap();
}

pub(super) fn home() -> Home {
    let home = Home::new();
    write(&home, "plugins/marking.luau", SPAWNER);
    write(&home, "plugins/rules.luau", RULES);
    write(&home, "plugins/rules-contract.luau", RULES_CONTRACT);
    home
}

pub(super) fn compose(home: &Home, text: &str) {
    write(home, "ukai.luau", text);
}

/// The spawner replaced by the marking one with these settings.
pub(super) fn replaced(settings: &str, rest: &str) -> String {
    format!(
        "return {{ add = {{ {RULES_ENTRY} }}, replace = {{ spawner = {{ package = 'marking', config = {{ {settings} }} }} }}, {LAUNCHERS}, {rest} }}"
    )
}

/// A project with a spawner of its own, which leaves [`SANDBOX`] as its mark.
pub(super) fn sandboxed(project: &str) -> String {
    format!(
        "return {{ add = {{ {RULES_ENTRY}, {{ id = 'sandbox', projects = {{ '{project}' }}, isolate = {{ 'ukai/spawner' }}, entries = {{ {{ id = 'container', package = 'marking', config = {{ mark = '{SANDBOX}' }} }} }} }} }}, {LAUNCHERS} }}"
    )
}

/// As the marking one, but it needs what nobody granted.
fn greedy() -> String {
    let threads = "local rules = require './rules-contract'\nlocal threads = require '@ukai-contracts/threads'";
    SPAWNER
        .replace("local rules = require './rules-contract'", threads)
        .replace("{ rules }", "{ rules, threads } :: any")
}

pub(super) struct Cli(Ukai);

impl Cli {
    pub(super) fn new(home: &Home) -> Self {
        let cli = Ukai::connect(&home.place.state(), "test").unwrap();
        // An answer may have to wait for a worker to start.
        cli.wait_at_most(HANG_GUARD).unwrap();
        Self(cli)
    }

    pub(super) fn ask<T: DeserializeOwned>(&mut self, request: &Request) -> Result<T, ClientError> {
        self.0.request(request)
    }

    pub(super) fn reload(&mut self) -> Result<(), ClientError> {
        self.ask::<Value>(&Request::ReloadPlugins {}).map(drop)
    }

    fn release(&mut self, entry: &str) {
        let entry = entry.to_owned();
        self.ask::<Value>(&Request::ForceRelease { entry }).unwrap();
    }

    fn info(&mut self) -> PluginsInfo {
        self.ask(&Request::ListPlugins {}).unwrap()
    }

    fn entry(&mut self, path: &str) -> EntryInfo {
        let info = self.info();
        let mut entries = info.entries.into_iter();
        entries.find(|entry| entry.path == path).unwrap()
    }
}

/// Who started a worker, or `None` for makima itself.
pub(super) fn mark(host: &Host, session: &str) -> Option<String> {
    let environ = processes::environment(host.pid(session)).unwrap();
    let environ = String::from_utf8_lossy(&environ).into_owned();
    environ
        .split('\0')
        .find_map(|variable| variable.strip_prefix(MARK)?.strip_prefix('='))
        .map(str::to_owned)
}

#[test]
fn spawner_swap() {
    if !can_look_into_workers() {
        return;
    }
    let home = home();
    let host = Host::start(&home.place);
    let mut cli = Cli::new(&home);
    let (first, turn) = host.asking(&home);
    let pid = host.pid(&first);
    assert_eq!(mark(&host, &first), None);

    compose(&home, &replaced("", ""));
    cli.reload().unwrap();
    let second = host.thread(&home);
    assert_eq!(mark(&host, &second).as_deref(), Some("plugin"));
    turn.finish(ANSWER);
    host.wait_idle(&first);
    // Nothing of what follows concerns the threads that are there.
    let still_works = || {
        assert_eq!(host.threads.list().len(), 2);
        host.prompt(&first, PROMPT);
        home.provider.next_turn().finish(ANSWER);
        host.wait_idle(&first);
        assert_eq!(host.pid(&first), pid);
    };

    for (wrong, why) in [
        ("mounts", "leaves out"),
        ("network", "no network"),
        ("launcher", "allowed_launchers"),
        ("hang", "deadline"),
    ] {
        compose(&home, &replaced(&format!("wrong = '{wrong}'"), ""));
        cli.reload().unwrap();
        let refused = host.try_thread(&home.place).unwrap_err().to_string();
        assert!(refused.contains(why), "{wrong}: {refused}");
        still_works();
    }
    // One that fails when it starts leaves the one before it in place.
    compose(&home, &replaced("wrong = 'build'", ""));
    let _ = cli.reload();
    let said = cli.entry("spawner").diagnostic.unwrap();
    assert!(
        said.contains("cannot start") && said.contains("previous source still runs"),
        "{said}"
    );
    still_works();

    compose(&home, &replaced("stuck = true", ""));
    cli.reload().unwrap();
    compose(&home, &replaced("stuck = true", "disable = { 'rules' }"));
    cli.reload().unwrap();
    assert_eq!(cli.entry("spawner").state, EntryState::Quarantined);
    let refused = host.try_thread(&home.place).unwrap_err();
    assert!(matches!(refused, ThreadError::Spawner(_)));
    assert!(refused.to_string().contains("'spawner'"), "{refused}");

    still_works();

    // What it needs is back, so nothing but the release keeps it from starting.
    compose(&home, &replaced("stuck = true", ""));
    let _ = cli.reload();
    assert_eq!(cli.entry("spawner").state, EntryState::Quarantined);
    cli.release("spawner");
    let released = cli.entry("spawner");
    assert!(
        released.released && released.state == EntryState::Inactive,
        "{released:?}"
    );
    let refused = host.try_thread(&home.place).unwrap_err().to_string();
    assert!(
        refused.contains("'spawner': it was force-released"),
        "{refused}"
    );
    still_works();
    cli.reload().unwrap();
    assert!(cli.entry("spawner").released, "it came back by itself");

    // Another source, or else another entry in the composition, is a reason to try it again.
    write(
        &home,
        "plugins/marking.luau",
        &SPAWNER.replace("cannot clean up", "still cannot"),
    );
    cli.reload().unwrap();
    let fourth = host.thread(&home);
    assert_eq!(mark(&host, &fourth).as_deref(), Some("plugin"));
    for rest in ["disable = { 'rules' }", ""] {
        compose(&home, &replaced("stuck = true", rest));
        let _ = cli.reload();
        assert_eq!(cli.entry("spawner").state, EntryState::Quarantined);
    }
    cli.release("spawner");
    assert!(cli.entry("spawner").released);
    compose(&home, &replaced("mark = 'again'", ""));
    cli.reload().unwrap();
    let fifth = host.thread(&home);
    assert_eq!(mark(&host, &fifth).as_deref(), Some("again"));
    assert_eq!(host.pid(&first), pid);
    host.stop();
}

/// The recipe of the guide, as it stands there, with the real `bwrap`.
#[test]
fn what_runs_in_the_sandbox_of_the_guide_cannot_take_it_away() {
    let works = Command::new("bwrap")
        .args(["--unshare-pid", "--ro-bind", "/", "/", "--proc", "/proc"])
        .args(["--tmpfs", "/run/user", "true"])
        .status();
    if !works.is_ok_and(|status| status.success()) {
        return eprintln!("not tested: there is no bwrap that works here");
    }
    let home = Home::new();
    home.set_init(YOLO);
    let mut blocks = GUIDE.split(LUAU_BLOCK).skip(1);
    let mut block = || blocks.next().unwrap().split("```").next().unwrap();
    write(&home, "plugins/bwrap-spawner.luau", block());
    let composition = block();
    compose(&home, composition);
    let mut daemon = home.command();
    let mut daemon = daemon
        .args([
            "ukai",
            "daemon",
            "--listen=127.0.0.1:0",
            "--relay=off",
            "--no-discovery",
        ])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut said = BufReader::new(daemon.stderr.take().unwrap()).lines();
    assert!(said.any(|line| line.unwrap().contains("ready")));
    let mut client = Ukai::connect(&home.place.state(), "test").unwrap();
    client.wait_at_most(HANG_GUARD).unwrap();
    let thread = Box::new(NewThread {
        cwd: Some(home.place.project().to_str().unwrap().to_owned()),
        prompt: Some(PROMPT.to_owned()),
        ..NewThread::default()
    });
    let started: StartedThread = client.request(&Request::StartThread { thread }).unwrap();

    let (config, makimas) = (home.place.ukai_config(), home.place.config());
    let state = home.place.state();
    let (config, makimas) = (config.display(), makimas.display());
    let state = state.path().display();
    let ukai = home.place.ukai();
    let ukai = ukai.display();
    // Each line says so if what it tries works.
    let tries = [
        format!("echo 'return {{}}' > {config}/ukai.luau"),
        format!("rm {config}/plugins/bwrap-spawner.luau"),
        format!("mv {config} {config}-old"),
        format!("mv {makimas} {makimas}-old"),
        format!("echo x >> {makimas}/init.lua"),
        format!("ls -A {ukai} | grep ."),
        format!("ls {state} | grep -E 'db|json|token'"),
        format!("echo x > {state}/new"),
        "cat /proc/[0-9]*/environ | tr '\\0' '\\n' | grep STORAGE_TOKEN".to_owned(),
        "for p in /proc/[0-9]*; do grep -q worker $p/cmdline && ! grep -q bwrap $p/cmdline && head -c 1 $p/environ && exit 0; done; false".to_owned(),
    ];
    let mut script = String::from("echo ran > written; ls / | head -3;");
    for (number, attempt) in tries.iter().enumerate() {
        script.push_str(&format!(
            "( {attempt} ) 2>/dev/null && echo {OPEN}-{number};"
        ));
    }
    script.push_str("echo end-of-tries");
    let turn = home.provider.next_turn();
    turn.call("bash", &json!({ "command": script }));
    let turn = home.provider.next_turn();
    let request: Value = serde_json::from_str(&turn.request).unwrap();
    let output = request["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string();
    assert!(output.contains("end-of-tries"), "{output}");
    assert!(!output.contains(OPEN), "{output}");
    let written = fs::read_to_string(home.place.project().join("written"));
    assert_eq!(written.unwrap(), "ran\n");
    let kept = fs::read_to_string(home.place.ukai_config().join("ukai.luau")).unwrap();
    assert_eq!(kept, composition);
    turn.finish(ANSWER);
    poll_until("the turn to end", || {
        let threads: Vec<Value> = client.request(&Request::ListThreads {}).unwrap();
        let mut threads = threads.iter();
        let thread = threads.find(|thread| thread["id"] == started.thread.as_str());
        thread.unwrap()["state"]["state"] == "idle"
    });

    // The worker is another process than its launcher, and ends with it.
    let root = home.place.0.to_str().unwrap();
    let sandboxes = || {
        let processes = fs::read_dir("/proc").unwrap().flatten();
        let is_one = |entry: &fs::DirEntry| {
            let said = fs::read_to_string(entry.path().join("cmdline")).unwrap_or_default();
            said.starts_with("bwrap") && said.contains(root)
        };
        let pids = processes.filter(is_one);
        let pids = pids.filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok());
        pids.collect::<Vec<_>>()
    };
    let launcher = sandboxes().into_iter().min().unwrap();
    assert!(sandboxes().len() > 1);
    signal(launcher, libc::SIGKILL);
    poll_until("the sandbox to end", || sandboxes().is_empty());
    signal(daemon.id(), libc::SIGTERM);
    assert!(daemon.wait().unwrap().success());
}

/// Makima's own spawner runs until the file names another one that does not work. No reload tells
/// the daemon of the file: what is saved counts at once.
#[test_case(&replaced("wrong = 'build'", ""), "cannot start" ; "it does not start")]
#[test_case(&replaced("", "disable = { 'rules' }"), "test/rules" ; "what it needs is not there")]
#[test_case(&replaced("", "").replace("'marking'", "'greedy'"), "not granted" ; "it lacks a grant")]
#[test_case(&replaced("wrong = 'raise'", ""), "no idea how" ; "its answer is an error")]
#[test_case(&replaced("wrong = 'wait'", ""), NEVER_ANSWERS ; "it never answers")]
#[test_case(&replaced("wrong = 'shape'", ""), "not as declared" ; "its answer has the wrong shape")]
#[test_case(&replaced("wrong = 'mounts'", ""), "leaves out" ; "its answer lacks a folder")]
#[test_case(&replaced("", "").replace("'marking'", "'torn'"), "could not be applied" ; "it does not parse")]
#[test_case(&replaced("", "").replace("'marking'", "'unknown'"), "no plugin" ; "it does not exist")]
#[test_case(&replaced("", "").replace("'marking'", "'spawner'"), "no plugin" ; "it does not exist and has the name of the one of ukai")]
#[test_case("return {", "could not be applied" ; "the file does not parse")]
#[test_case("error 'no composition'", "no composition" ; "the file does not evaluate")]
fn no_worker_starts_without_the_spawner_of_the_user(text: &str, why: &str) {
    if !can_look_into_workers() {
        return;
    }
    let home = home();
    write(&home, "plugins/greedy.luau", &greedy());
    write(&home, "plugins/torn.luau", "return {");
    let store = Arc::new(SqliteStore::open(home.place.state().path()).unwrap());
    let mut pace = Pace::default();
    if why == NEVER_ANSWERS {
        pace.call = SPAWNER_PATIENCE;
    }
    let host = Host::start_paced(
        store,
        &home.place,
        NetworkAccess::Host,
        Relay::Off,
        None,
        pace,
    );
    let (resting, turn) = host.asking(&home);
    turn.finish(ANSWER);
    host.wait_idle(&resting);
    host.pass(IDLE_LIMIT);
    host.wait_resting(&resting);
    let (runs, turn) = host.asking(&home);
    let pid = host.pid(&runs);

    compose(&home, text);

    let check = |what: &str, refused: ThreadError| {
        let refused = refused.to_string();
        assert!(
            refused.contains("'spawner'") && refused.contains(why),
            "{what}: {refused}"
        );
    };
    let prompt = |session: &str| {
        let prompted = host.threads.prompt(session, PROMPT.to_owned());
        smol::block_on(prompted).unwrap_err()
    };
    check("a new thread", host.try_thread(&home.place).unwrap_err());
    check("a thread that rested", prompt(&resting));
    let models = smol::block_on(host.threads.models(true));
    check("the list of models", models.unwrap_err());
    turn.finish(ANSWER);
    host.wait_idle(&runs);
    assert_eq!(host.pid(&runs), pid, "what runs goes on");
    signal(pid, libc::SIGKILL);
    host.wait_for(&runs, "the crash", |state| {
        matches!(state, ThreadState::Failed { .. })
    });
    check("a thread that crashed", prompt(&runs));

    compose(&home, "return {}");
    assert_eq!(mark(&host, &host.thread(&home)), None);
    host.stop();
}

#[test]
fn recovery_waits_for_the_spawner_of_the_user() {
    if !can_look_into_workers() {
        return;
    }
    let home = home();
    compose(&home, &replaced("", ""));
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    assert_eq!(mark(&host, &session).as_deref(), Some("plugin"));
    host.stop();
    turn.assert_cancelled();

    compose(&home, &replaced("wrong = 'build'", ""));
    let host = Host::start(&home.place);
    host.wait_for(&session, "the refusal", |state| {
        matches!(state, ThreadState::Failed { reason }
            if reason.contains("'spawner'") && reason.contains("cannot start"))
    });
    compose(&home, &replaced("", ""));
    let phone = host.attach(&session);
    home.provider.next_turn().finish(ANSWER);
    phone.wait_for_record(ANSWER);
    assert_eq!(mark(&host, &session).as_deref(), Some("plugin"));
    host.stop();
}

/// The spawner of the user is known then, so it goes on as it was.
#[test]
fn a_file_that_breaks_or_goes_away_leaves_the_spawner_of_the_user() {
    if !can_look_into_workers() {
        return;
    }
    let home = home();
    let good = replaced("", "");
    compose(&home, &good);
    let host = Host::start(&home.place);
    let mut cli = Cli::new(&home);
    let starts = |spawned_by: Option<&str>| {
        assert_eq!(mark(&host, &host.thread(&home)).as_deref(), spawned_by);
    };
    // By then the daemon has read the file.
    starts(Some("plugin"));
    for text in ["return {", "error 'no composition'"] {
        compose(&home, text);
        starts(Some("plugin"));
        assert!(cli.info().problem.is_some());
    }
    compose(&home, &good);
    starts(Some("plugin"));
    assert_eq!(cli.info().problem, None);

    let file = home.place.ukai_config().join("ukai.luau");
    let mut lose = || {
        fs::remove_file(&file).unwrap();
        poll_until("the daemon to miss the file", || {
            let problem = cli.info().problem;
            problem.is_some_and(|problem| problem.contains("it is gone"))
        });
        starts(Some("plugin"));
    };
    lose();
    compose(&home, &good);
    starts(Some("plugin"));
    lose();
    // Neither a reload nor the change of a plugin says that this is meant.
    let mut watch = home.command();
    watch.args(["ukai", "reload-plugins", "--watch"]);
    let mut watch = watch.stdout(Stdio::piped()).spawn().unwrap();
    let mut lines = BufReader::new(watch.stdout.take().unwrap()).lines();
    let mut hears_refusal = || {
        let line = lines.next().unwrap().unwrap();
        assert!(line.contains("it is gone"), "{line}");
    };
    hears_refusal();
    write(&home, "plugins/rules.luau", &format!("{RULES}-- changed"));
    hears_refusal();
    watch.kill().unwrap();
    watch.wait().unwrap();
    for _ in 0..2 {
        assert!(cli.reload().is_err());
    }
    starts(Some("plugin"));
    host.stop();
}

/// The folder with the configuration may not be there yet when the daemon starts.
#[test]
fn a_daemon_that_misses_the_file_starts_no_worker() {
    if !can_look_into_workers() {
        return;
    }
    let home = home();
    let good = replaced("", "");
    compose(&home, &good);
    let host = Host::start(&home.place);
    host.thread(&home);
    host.stop();
    let file = home.place.ukai_config().join("ukai.luau");
    let missing = || {
        fs::remove_file(&file).unwrap();
        let host = Host::start(&home.place);
        let refused = host.try_thread(&home.place).unwrap_err().to_string();
        for part in ["'spawner'", "it is gone", "--use-defaults"] {
            assert!(refused.contains(part), "{refused}");
        }
        host
    };
    let host = missing();
    compose(&home, &good);
    assert_eq!(mark(&host, &host.thread(&home)).as_deref(), Some("plugin"));
    let use_defaults = |home: &Home| {
        let mut command = home.command();
        command.args(["ukai", "reload-plugins", "--use-defaults"]);
        command.output().unwrap()
    };
    let refused = use_defaults(&home);
    assert!(!refused.status.success(), "the file is there");
    host.stop();

    let host = missing();
    let mut cli = Cli::new(&home);
    assert!(cli.reload().is_err());
    let accepted = use_defaults(&home);
    assert!(accepted.status.success(), "{accepted:?}");
    assert_eq!(mark(&host, &host.thread(&home)), None);
    host.stop();
    let host = Host::start(&home.place);
    assert_eq!(
        mark(&host, &host.thread(&home)),
        None,
        "said once is enough"
    );
    host.stop();

    // A file that names no spawner is as good as saying so.
    compose(&home, &good);
    let host = Host::start(&home.place);
    host.thread(&home);
    compose(&home, "return {}");
    assert_eq!(mark(&host, &host.thread(&home)), None);
    fs::remove_file(&file).unwrap();
    host.stop();
    let host = Host::start(&home.place);
    assert_eq!(mark(&host, &host.thread(&home)), None);
    host.stop();
}

#[test]
fn realm_spawner() {
    if !can_look_into_workers() {
        return;
    }
    let home = home();
    let host = Host::start(&home.place);
    let mut cli = Cli::new(&home);
    let infra: ProjectInfo = cli
        .ask(&Request::AddProject {
            path: home.place.project().to_string_lossy().into_owned(),
            name: Some("infra".to_owned()),
        })
        .unwrap();
    let group = |id: &str, settings: &str, disabled: bool| {
        format!(
            "{{ id = '{id}', projects = {{ '{}' }}, isolate = {{ 'ukai/spawner' }}, entries = {{ {{ id = 'container', package = 'marking', disabled = {disabled}, config = {{ {settings} }} }} }} }}",
            infra.id
        )
    };
    let with = |groups: &str, rest: &str| {
        format!("return {{ add = {{ {RULES_ENTRY}, {groups} }}, {LAUNCHERS}, {rest} }}")
    };
    compose(
        &home,
        &with(&group("infra", "mark = 'container'", false), ""),
    );
    cli.reload().unwrap();
    let inside = host.try_thread_of(Some(&infra.id), &home.place).unwrap();
    assert_eq!(mark(&host, &inside).as_deref(), Some("container"));
    let outside = host.thread(&home);
    assert_eq!(mark(&host, &outside), None);

    let refused = |host: &Host| {
        let refused = host.try_thread_of(Some(&infra.id), &home.place);
        let refused = refused.unwrap_err().to_string();
        assert!(
            refused.contains("the private realm of 'infra'"),
            "{refused}"
        );
    };
    compose(&home, &with(&group("infra", "", true), ""));
    cli.reload().unwrap();
    refused(&host);
    assert_eq!(mark(&host, &host.thread(&home)), None);

    let failing = group("infra", "wrong = 'build'", false);
    compose(&home, &with(&failing, ""));
    cli.reload().unwrap();
    refused(&host);
    let (before, entries) = failing.split_once("entries = ").unwrap();
    let entries = entries.strip_suffix(" }").unwrap();
    write(&home, "infra.luau", &format!("return {entries}"));
    compose(
        &home,
        &with(&format!("{before} include = 'infra.luau' }}"), ""),
    );
    cli.reload().unwrap();
    refused(&host);
    assert_eq!(mark(&host, &host.thread(&home)), None);
    // Nobody can tell what the file has to say about the threads outside.
    write(&home, "infra.luau", "return {");
    let outside = host.try_thread(&home.place).unwrap_err().to_string();
    assert!(outside.contains("could not be applied"), "{outside}");

    let stuck = with(&group("infra", "stuck = true", false), "");
    compose(&home, &stuck);
    cli.reload().unwrap();
    compose(
        &home,
        &stuck.replace("}, configure", "}, disable = { 'rules' }, configure"),
    );
    cli.reload().unwrap();
    assert_eq!(cli.entry("infra/container").state, EntryState::Quarantined);
    refused(&host);
    cli.release("infra/container");
    assert_eq!(cli.entry("infra/container").state, EntryState::Inactive);
    refused(&host);
    compose(&home, &with(&group("infra", "mark = 'new'", false), ""));
    cli.reload().unwrap();
    let again = host.try_thread_of(Some(&infra.id), &home.place).unwrap();
    assert_eq!(mark(&host, &again).as_deref(), Some("new"));

    let twice = [group("infra", "", false), group("other", "", false)].join(", ");
    compose(&home, &with(&twice, ""));
    let refused = cli.reload().unwrap_err().to_string();
    assert!(refused.contains("both select project"), "{refused}");
    host.stop();
}

/// The user may count on a sandbox, so a file that never ran starts nothing.
#[test]
fn a_daemon_that_starts_with_a_broken_composition_starts_no_worker() {
    if !can_look_into_workers() {
        return;
    }
    let home = home();
    compose(&home, "return {");
    let host = Host::start(&home.place);
    let refused = host.try_thread(&home.place).unwrap_err().to_string();
    assert!(
        refused.contains("ukai.luau could not be applied"),
        "{refused}"
    );
    let mut cli = Cli::new(&home);
    assert_eq!(cli.entry("spawner").state, EntryState::Refused);
    compose(&home, &replaced("", ""));
    cli.reload().unwrap();
    assert_eq!(mark(&host, &host.thread(&home)).as_deref(), Some("plugin"));
    host.stop();
}

#[test]
fn a_finished_turn_without_a_client_is_pushed() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let mut client = screen(&home.place);
    let (session, turn) = host.asking(&home);
    turn.finish(ANSWER);
    let push = next_push(&mut client);
    assert_eq!(push.thread.unwrap().thread, session);
    assert_eq!(Cli::new(&home).entry("notifications").diagnostic, None);
    host.stop();
}

/// A turn may be what crashes its worker, so it does not go on by itself again and again.
#[test]
fn a_turn_goes_on_after_one_crash_and_the_user_hears_of_the_next() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let mut client = screen(&home.place);
    let (session, turn) = host.asking(&home);
    let crash_again = |turn: Turn| {
        host.crash(&session, &turn);
        let turn = home.provider.next_turn();
        assert!(turn.request.contains(PROMPT), "{}", turn.request);
        host.wait_working(&session);
        host.crash(&session, &turn);
    };
    crash_again(turn);
    let push = loop {
        let push = next_push(&mut client);
        if push.title.contains("failed") {
            break push;
        }
    };
    assert_eq!(push.thread.unwrap().thread, session);
    assert!(!home.provider.has_turn());

    // A message has the thread go on whenever the user wants, and later the daemon does so again.
    host.pass(RECOVERY_PAUSE);
    host.prompt(&session, PROMPT);
    let turn = home.provider.next_turn();
    host.wait_working(&session);
    crash_again(turn);
    host.stop();
}

/// A client that has the thread open comes back by itself, and before the daemon looks.
#[test]
fn a_client_that_comes_back_does_not_keep_a_turn_crashing() {
    let home = Home::new();
    let store = Arc::new(SqliteStore::open(home.place.state().path()).unwrap());
    let rarely = Pace {
        idle_poll: NEVER,
        ..Pace::default()
    };
    let host = Host::start_paced(
        store,
        &home.place,
        NetworkAccess::Host,
        Relay::Off,
        None,
        rarely,
    );
    let (session, turn) = host.asking(&home);
    let come_back = || {
        wait_failed(&host, &session);
        host.attach(&session)
    };
    let _phone = host.attach(&session);
    host.crash(&session, &turn);
    let _phone = come_back();
    let turn = home.provider.next_turn();
    host.wait_working(&session);
    host.crash(&session, &turn);

    wait_failed(&host, &session);
    opens_at_rest(&home, &host, &session);
    signal(host.pid(&session), libc::SIGKILL);
    let _phone = come_back();
    assert!(!home.provider.has_turn());

    goes_on_with_a_message(&home, &host, &session);
    host.stop();
}

/// The turn that was given up does not come first: it may end the worker before the message is there.
fn goes_on_with_a_message(home: &Home, host: &Host, session: &str) {
    host.prompt(session, AGAIN);
    let turn = home.provider.next_turn();
    assert!(turn.request.contains(AGAIN), "{}", turn.request);
    turn.finish(ANSWER);
    host.wait_idle(session);
    assert!(!home.provider.has_turn());
}

/// Whoever opens a thread that was given up sees it, and why it rests. Nothing goes on.
fn opens_at_rest(home: &Home, host: &Host, session: &str) {
    let mut unseen = vec![PROMPT, RESTS];
    host.attach(session)
        .wait_for("the thread, and why it rests", |message| {
            let message = message.to_string();
            unseen.retain(|text| !message.contains(text));
            unseen.is_empty()
        });
    host.wait_idle(session);
    assert!(!home.provider.has_turn());
}

fn wait_failed(host: &Host, session: &str) {
    host.wait_for(session, "the thread to have failed", |state| {
        matches!(state, ThreadState::Failed { .. })
    });
}

/// Waits for the news that a crashed turn does not go on by itself.
fn wait_given_up(client: &mut Ukai) {
    while !next_push(client).title.contains("failed") {}
}

/// Nor does the next daemon go on with it, or whoever opens it. A message does.
#[test]
fn a_turn_that_was_given_up_stays_so_under_the_next_daemon() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let mut client = screen(&home.place);
    let (session, turn) = host.asking(&home);
    host.crash(&session, &turn);
    let turn = home.provider.next_turn();
    host.wait_working(&session);
    host.crash(&session, &turn);
    wait_given_up(&mut client);
    drop(client);
    host.stop();

    let host = Host::start(&home.place);
    wait_failed(&host, &session);
    // By the end of this one the daemon looked at all of them.
    let (other, turn) = host.asking(&home);
    turn.finish(ANSWER);
    host.wait_idle(&other);
    assert!(!home.provider.has_turn());
    assert!(matches!(
        host.info(&session).state,
        ThreadState::Failed { .. }
    ));

    opens_at_rest(&home, &host, &session);
    goes_on_with_a_message(&home, &host, &session);
    host.stop();
}

/// A restart in between does not make the second crash the first one.
#[test]
fn crashes_count_across_daemons() {
    let home = Home::new();
    let host = Host::start(&home.place);
    let (session, turn) = host.asking(&home);
    host.crash(&session, &turn);
    let turn = home.provider.next_turn();
    host.wait_working(&session);
    host.stop();
    turn.assert_cancelled();

    let host = Host::start(&home.place);
    let mut client = screen(&home.place);
    // An orderly end of the daemon is no crash.
    let turn = home.provider.next_turn();
    host.wait_working(&session);
    host.crash(&session, &turn);
    wait_given_up(&mut client);
    assert!(!home.provider.has_turn());
    host.stop();
}

/// What a turn does may be what ends the whole daemon, and a supervisor starts it again and again.
#[test_case(true ; "and only shown when somebody opens it")]
#[test_case(false ; "and a message goes on without it")]
fn a_turn_that_ends_its_daemon_twice_is_given_up(is_opened: bool) {
    let home = Home::new();
    let doomed = Doomed::start(&home.place);
    let session = doomed.session.clone();
    let turn = home.provider.next_turn();
    doomed.kill();
    turn.assert_cancelled();
    let mut second = DaemonProcess::start(&home.place, None);
    let turn = home.provider.next_turn();
    second.kill();
    turn.assert_cancelled();

    let host = Host::start(&home.place);
    if is_opened {
        opens_at_rest(&home, &host, &session);
    } else {
        wait_failed(&host, &session);
    }
    goes_on_with_a_message(&home, &host, &session);
    host.stop();
}

const OPERATOR: &str = "--!strict
local plugin = require '@ukai-plugin'
local commands = require '@ukai-contracts/commands'
local models = require '@ukai-contracts/models'
local threads = require '@ukai-contracts/threads'
local workers = require '@ukai-contracts/workers'

return plugin.consumer<<unknown>> {
  name = 'operator',
  requires = { commands, models, threads, workers },
  init = function(context, _settings)
    local known = context:require(threads)
    local seen: { string } = {}
    known:subscribe(context.owner, function(event: threads.ThreadEvent)
      if event.kind ~= 'state' then
        table.insert(seen, event.kind .. ' ' .. event.thread.id)
      end
    end)
    context:require(commands):register(context.owner, {
      name = 'operate',
      description = 'Uses threads',
      run = function(_self: commands.Command, arguments: string): string?
        local words = string.split(arguments, ' ')
        if words[1] == 'prompt' then
          known:prompt(words[2], 'from a plugin')
        elseif words[1] == 'start' then
          return known:start { cwd = words[2], machine = words[3] }
        elseif words[1] == 'start-for' then
          return known:start { project = words[2], cwd = words[3] }
        elseif words[1] == 'stop' then
          context:require(workers):stop(words[2])
        elseif words[1] == 'models' then
          local ids: { string } = {}
          for _, model in context:require(models):list { machine = words[2] } do
            table.insert(ids, model.id)
          end
          return table.concat(ids, ' ')
        elseif words[1] == 'seen' then
          return table.concat(seen, ', ')
        end
        return tostring(#known:list().threads)
      end,
    })
  end,
}
";

/// Neither with the name of the project that it may use, nor through a link in there.
#[test]
fn a_plugin_starts_nothing_in_the_folder_of_another_project() {
    let home = Home::new();
    write(&home, "plugins/operator.luau", OPERATOR);
    let host = Host::start(&home.place);
    let mut cli = Cli::new(&home);
    let [mine, other] = ["mine", "other"].map(|name| home.place.0.join(name));
    fs::create_dir_all(mine.join("inside")).unwrap();
    fs::create_dir_all(&other).unwrap();
    std::os::unix::fs::symlink(&other, mine.join("link")).unwrap();
    let [project, _] = [&mine, &other].map(|folder| {
        let add = Request::AddProject {
            path: folder.to_str().unwrap().to_owned(),
            name: None,
        };
        cli.ask::<ProjectInfo>(&add).unwrap().id
    });
    compose(
        &home,
        &format!(
            "return {{ add = {{ {{ id = 'operator', package = 'operator' }} }}, grants = {{ operator = {{ 'ukai/commands', 'ukai/models', 'ukai/threads', 'ukai/workers' }} }}, narrow = {{ operator = {{ ['ukai/threads'] = {{ projects = {{ '{project}' }} }} }} }} }}"
        ),
    );
    cli.reload().unwrap();
    let mut start = |folder: &Path| -> Result<Option<String>, ClientError> {
        cli.ask(&Request::RunCommand {
            name: "operate".to_owned(),
            arguments: format!("start-for {project} {}", folder.display()),
        })
    };
    for folder in [&other, &mine.join("link"), &home.place.project()] {
        let refused = start(folder).unwrap_err().to_string();
        assert!(refused.contains("belong to the project"), "{refused}");
    }
    assert!(host.threads.list().is_empty());
    let started = start(&mine.join("inside")).unwrap().unwrap();
    assert_eq!(host.info(&started).project, Some(project.clone()));
    host.stop();
}

#[test]
fn a_plugin_operates_threads_within_its_narrowing() {
    const NARROWED: &str = "is narrowed";
    let home = Home::new();
    write(&home, "plugins/operator.luau", OPERATOR);
    let composed = |rest: &str| {
        format!(
            "return {{ add = {{ {{ id = 'operator', package = 'operator' }} }}, grants = {{ operator = {{ 'ukai/commands', 'ukai/models', 'ukai/threads', 'ukai/workers' }} }}, {rest} }}"
        )
    };
    compose(&home, &composed(""));
    let host = Host::start(&home.place);
    let mut cli = Cli::new(&home);
    let mut operate = |arguments: &str| -> Result<Option<String>, String> {
        let run = Request::RunCommand {
            name: "operate".to_owned(),
            arguments: arguments.to_owned(),
        };
        cli.ask(&run).map_err(|error| error.to_string())
    };
    let folder = home.place.project();
    let session = operate(&format!("start {}", folder.display()))
        .unwrap()
        .unwrap();
    assert_eq!(host.threads.list()[0].session_id, session);
    operate(&format!("prompt {session}")).unwrap();
    let turn = home.provider.next_turn();
    assert!(turn.request.contains("from a plugin"));
    turn.finish(ANSWER);
    host.wait_idle(&session);
    poll_until("the news of the turn", || {
        operate("seen").unwrap().unwrap() == format!("finished {session}")
    });
    let on_the_command_line = |arguments: &[&str]| {
        let mut command = home.command();
        let shown = command.args(["ukai", "command"]).args(arguments).output();
        String::from_utf8(shown.unwrap().stdout).unwrap()
    };
    assert_eq!(on_the_command_line(&[]), "operate  Uses threads\n");
    assert_eq!(on_the_command_line(&["operate", "list"]), "1\n");
    let models = operate("models").unwrap().unwrap();
    assert!(
        models.split(' ').any(|model| model == "mock/slow"),
        "{models}"
    );
    operate(&format!("stop {session}")).unwrap();
    assert_eq!(host.info(&session).state, ThreadState::Resting);
    let elsewhere = format!("start {} nowhere", folder.display());
    assert!(operate(&elsewhere).is_err());

    for contract in ["threads", "workers"] {
        let narrow = "{ projects = { 'prj_other' } }";
        compose(
            &home,
            &composed(&format!(
                "narrow = {{ operator = {{ ['ukai/{contract}'] = {narrow} }} }}"
            )),
        );
        let call = match contract {
            "threads" => format!("prompt {session}"),
            _ => format!("stop {session}"),
        };
        poll_until("the narrowing", || operate(&call).is_err());
        let refused = operate(&call).unwrap_err();
        assert!(refused.contains(NARROWED), "{refused}");
        let count = operate("list").unwrap().unwrap();
        assert_eq!(count, if contract == "threads" { "0" } else { "1" });
        let started = operate(&format!("start {}", folder.display()));
        assert_eq!(started.is_err(), contract == "threads");
        if let Ok(Some(extra)) = started {
            assert_ne!(extra, session);
        }
    }
    compose(
        &home,
        &composed("narrow = { operator = { ['ukai/models'] = { machines = { 'other' } } } }"),
    );
    poll_until("the narrowing", || operate("models").is_err());
    assert!(operate("models").unwrap_err().contains(NARROWED));
    host.stop();
}

#[test]
fn reload_plugins_watch_reloads_what_changed() {
    if !can_look_into_workers() {
        return;
    }
    let home = home();
    let marked = |mark: &str| replaced(&format!("mark = '{mark}'"), "");
    compose(&home, &marked("one"));
    let host = Host::start(&home.place);
    let mut command = home.command();
    command.args(["ukai", "reload-plugins", "--watch"]);
    let mut watch = command.stdout(Stdio::piped()).spawn().unwrap();
    let mut lines = BufReader::new(watch.stdout.take().unwrap()).lines();
    let mut wait_for = |text: &str| {
        let found = lines
            .by_ref()
            .map(Result::unwrap)
            .find(|line| line.contains(text));
        found.unwrap_or_else(|| panic!("it ended before it said {text}"))
    };
    wait_for("reloaded");
    assert_eq!(mark(&host, &host.thread(&home)).as_deref(), Some("one"));

    let louder = SPAWNER.replace(
        "(settings.mark or 'plugin')",
        "(settings.mark or '') .. '-new'",
    );
    write(&home, "plugins/marking.luau", &louder);
    wait_for("reloaded");
    assert_eq!(mark(&host, &host.thread(&home)).as_deref(), Some("one-new"));
    write(&home, "plugins/marking.luau", "return {");
    wait_for("marking");
    assert_eq!(mark(&host, &host.thread(&home)).as_deref(), Some("one-new"));
    watch.kill().unwrap();
    watch.wait().unwrap();
    host.stop();
}
