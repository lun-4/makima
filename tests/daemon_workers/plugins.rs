//! Spawners of the user, and what they cannot do to threads that run.

use serde::de::DeserializeOwned;
use ukai_daemon::{Client as Ukai, ClientError};
use ukai_protocol::{EntryInfo, EntryState, Event, PluginsInfo, ProjectInfo, Request};

use super::*;

const MARK: &str = "SPAWNED_BY";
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
          mounts = if settings.wrong == 'mounts' then {} else request.paths,
          network = if settings.wrong == 'network' then 'none' else 'host',
        }
      end,
    }
  end,
}
";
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
    let path = home.place.config().join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let partial = path.with_extension("tmp");
    fs::write(&partial, text).unwrap();
    fs::rename(partial, path).unwrap();
}

fn home() -> Home {
    let home = Home::new();
    write(&home, "ukai/marking.luau", SPAWNER);
    write(&home, "ukai/rules.luau", RULES);
    write(&home, "ukai/rules-contract.luau", RULES_CONTRACT);
    home
}

fn compose(home: &Home, text: &str) {
    write(home, "ukai.luau", text);
}

/// The spawner replaced by the marking one with these settings.
fn replaced(settings: &str, rest: &str) -> String {
    format!(
        "return {{ add = {{ {RULES_ENTRY} }}, replace = {{ spawner = {{ package = 'marking', config = {{ {settings} }} }} }}, {LAUNCHERS}, {rest} }}"
    )
}

struct Cli(Ukai);

impl Cli {
    fn new(home: &Home) -> Self {
        let cli = Ukai::connect(&home.place.state(), "test").unwrap();
        // An answer may have to wait for a worker to start.
        cli.wait_at_most(HANG_GUARD).unwrap();
        Self(cli)
    }

    fn ask<T: DeserializeOwned>(&mut self, request: &Request) -> Result<T, ClientError> {
        self.0.request(request)
    }

    fn reload(&mut self) -> Result<(), ClientError> {
        self.ask::<Value>(&Request::ReloadPlugins {}).map(drop)
    }

    fn release(&mut self, entry: &str) {
        let entry = entry.to_owned();
        self.ask::<Value>(&Request::ForceRelease { entry }).unwrap();
    }

    fn entry(&mut self, path: &str) -> EntryInfo {
        let info: PluginsInfo = self.ask(&Request::ListPlugins {}).unwrap();
        let mut entries = info.entries.into_iter();
        entries.find(|entry| entry.path == path).unwrap()
    }
}

/// Who started a worker, or `None` for makima itself.
fn mark(host: &Host, session: &str) -> Option<String> {
    let environ = fs::read(format!("/proc/{}/environ", host.pid(session))).unwrap();
    let environ = String::from_utf8_lossy(&environ).into_owned();
    environ
        .split('\0')
        .find_map(|variable| variable.strip_prefix(MARK)?.strip_prefix('='))
        .map(str::to_owned)
}

#[test]
fn spawner_swap() {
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
    assert!(cli.entry("spawner").diagnostic.is_some());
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
        released.released && released.state == EntryState::Active,
        "{released:?}"
    );
    let third = host.thread(&home);
    assert_eq!(mark(&host, &third), None);
    cli.reload().unwrap();
    assert!(cli.entry("spawner").released, "it came back by itself");

    // Another source, or else another entry in the composition, is a reason to try it again.
    write(
        &home,
        "ukai/marking.luau",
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

#[test]
fn realm_spawner() {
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
    let mut cli = Cli::new(&home);
    let (session, turn) = host.asking(&home);
    turn.finish(ANSWER);
    let push = loop {
        if let Event::Push(push) = cli.0.next_event().unwrap() {
            break push;
        }
    };
    assert_eq!(push.thread.unwrap().thread, session);
    assert_eq!(cli.entry("notifications").diagnostic, None);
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

#[test]
fn a_plugin_operates_threads_within_its_narrowing() {
    const NARROWED: &str = "is narrowed";
    let home = Home::new();
    write(&home, "ukai/operator.luau", OPERATOR);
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
    write(&home, "ukai/marking.luau", &louder);
    wait_for("reloaded");
    assert_eq!(mark(&host, &host.thread(&home)).as_deref(), Some("one-new"));
    write(&home, "ukai/marking.luau", "return {");
    wait_for("marking");
    assert_eq!(mark(&host, &host.thread(&home)).as_deref(), Some("one-new"));
    watch.kill().unwrap();
    watch.wait().unwrap();
    host.stop();
}
