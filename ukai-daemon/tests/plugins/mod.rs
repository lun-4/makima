//! Plugins in a daemon, as their user sees them: files, commands and the list of entries.
//!
//! The plugins here register a command that counts its calls. A count that goes on shows that the
//! entry was not restarted.

use test_case::test_case;
use ukai_protocol::{EntryInfo, EntryState, PluginsInfo};

use super::*;

const PATIENCE: Duration = Duration::from_secs(20);
const COUNTER: &str = "--!strict
local plugin = require '@ukai-plugin'
local commands = require '@ukai-contracts/commands'
local directory = require '@ukai-contracts/directory'
local words = require './words'

return plugin.consumer<<{ read name: string, read greeting: string?, read broken: boolean? }>> {
  name = 'counter',
  requires = { commands, directory },
  init = function(context, settings)
    if settings.broken then
      error 'the counter is broken'
    end
    local calls = 0
    context:require(commands):register(context.owner, {
      name = settings.name,
      description = 'Counts',
      run = function(_self: commands.Command, arguments: string): string
        calls += 1
        if arguments == 'projects' then
          return tostring(#context:require(directory):projects())
        elseif arguments == 'nodes' then
          return tostring(#context:require(directory):nodes())
        end
        return `{settings.greeting or words.hello} {calls}`
      end,
    })
  end,
}
";
const WORDS: &str = "return { hello = 'hello' }";
const PLAIN: &str = "--!strict
local plugin = require '@ukai-plugin'
return plugin.consumer<<unknown>> { name = 'plain', init = function() end }
";
/// `%s` runs in `init`.
const TASKS: &str = "--!strict
local plugin = require '@ukai-plugin'
local contract = plugin.contract<<{}>> { name = 'test/late', version = 1 }
local function forever()
  while true do
    coroutine.yield()
  end
end
return plugin.define<<unknown>> {
  name = 'tasks',
  provides = { contract } :: any,
  init = function(context, _settings, publish)
    %s
  end,
}
";

impl Machine {
    pub(crate) fn write(&self, path: &str, text: &str) {
        let path = self.config().join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        // As careful editors do, so that no half of a file is read.
        let partial = path.with_extension("tmp");
        fs::write(&partial, text).unwrap();
        fs::rename(partial, path).unwrap();
    }

    pub(crate) fn plugin(&self, name: &str, text: &str) {
        self.write(&format!("plugins/{name}.luau"), text);
    }

    pub(crate) fn compose(&self, text: &str) {
        self.write("ukai.luau", text);
    }

    fn with_counter() -> Self {
        let machine = Self::new();
        machine.plugin("counter", COUNTER);
        machine.plugin("words", WORDS);
        machine
    }
}

fn info(client: &mut Client) -> PluginsInfo {
    client.request(&Request::ListPlugins {}).unwrap()
}

fn entry(client: &mut Client, path: &str) -> EntryInfo {
    let mut entries = info(client).entries.into_iter();
    entries.find(|entry| entry.path == path).unwrap()
}

fn state(client: &mut Client, path: &str) -> EntryState {
    entry(client, path).state
}

fn diagnostic(client: &mut Client, path: &str) -> String {
    entry(client, path).diagnostic.unwrap_or_default()
}

fn reload(client: &mut Client) -> Result<Value, ClientError> {
    client.request(&Request::ReloadPlugins {})
}

fn run(client: &mut Client, name: &str, arguments: &str) -> Result<String, ClientError> {
    client.request(&Request::RunCommand {
        name: name.to_owned(),
        arguments: arguments.to_owned(),
    })
}

/// Waits for news of the daemon until `check` holds.
fn wait_for(client: &mut Client, what: &str, mut check: impl FnMut(&mut Client) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !check(client) {
        assert!(
            Instant::now() < deadline,
            "waiting for {what}: {:#?}",
            info(client)
        );
        thread::sleep(Duration::from_millis(5));
    }
}

fn added(entries: &str, rest: &str) -> String {
    format!("return {{ add = {{ {entries} }}, {rest} }}")
}

const ONE: &str = "{ id = 'one', package = 'counter', config = { name = 'one' } }";
const GRANTED: &str = "grants = { one = { 'ukai/commands', 'ukai/directory' } }";

#[test]
fn live_config() {
    let machine = Machine::with_counter();
    machine.compose(&added(ONE, GRANTED));
    let (up, mut client) = machine.up();
    assert_eq!(run(&mut client, "one", "").unwrap(), "hello 1");
    assert_eq!(run(&mut client, "one", "nodes").unwrap(), "1");

    let narrow = "narrow = { one = { ['ukai/directory'] = { methods = { 'projects' } } } }";
    machine.compose(&added(ONE, &format!("{GRANTED}, {narrow}")));
    wait_for(&mut client, "the narrowing", |client| {
        run(client, "one", "nodes").is_err()
    });
    let counted = run(&mut client, "one", "").unwrap();
    assert_ne!(counted, "hello 1", "narrowing restarted the entry");

    machine.plugin("words", "return { hello = ");
    let broken = reload(&mut client).unwrap_err().to_string();
    assert!(broken.contains("@user/words"), "{broken}");
    assert_ne!(run(&mut client, "one", "").unwrap(), "hello 1");
    machine.plugin("words", WORDS);

    let raising = ONE.replace("name = 'one' }", "name = 'one', broken = true }");
    machine.compose(&added(&raising, GRANTED));
    reload(&mut client).unwrap();
    assert!(diagnostic(&mut client, "one").contains("the counter is broken"));
    assert_eq!(state(&mut client, "one"), EntryState::Active);
    assert!(run(&mut client, "one", "").unwrap().starts_with("hello"));

    machine.compose("return { nonsense = 1 }");
    wait_for(&mut client, "the complaint", |client| {
        info(client)
            .problem
            .is_some_and(|problem| problem.contains("nonsense"))
    });
    assert!(run(&mut client, "one", "").is_ok());
    machine.compose(&added(ONE, GRANTED));
    wait_for(&mut client, "the repair", |client| {
        info(client).problem.is_none()
    });
    assert!(run(&mut client, "one", "").is_ok());
    drop(client);
    up.stop();
}

#[test]
fn grants() {
    let machine = Machine::with_counter();
    let project = machine.folder("app");
    let elsewhere = format!("{project}/.makima");
    fs::create_dir_all(&elsewhere).unwrap();
    for name in ["ukai.luau", "../ukai.luau"] {
        fs::write(format!("{elsewhere}/{name}"), added("", GRANTED)).unwrap();
    }
    machine.compose(&added(ONE, ""));
    let (up, mut client) = machine.up();
    add(&mut client, &project).unwrap();
    reload(&mut client).unwrap();
    assert_eq!(state(&mut client, "one"), EntryState::Refused);
    let why = diagnostic(&mut client, "one");
    assert!(
        why.contains("not granted: ukai/commands, ukai/directory"),
        "{why}"
    );
    assert!(run(&mut client, "one", "").is_err());

    let narrow = "narrow = { one = { ['ukai/directory'] = { projects = { 'prj_other' } } } }";
    machine.compose(&added(ONE, &format!("{GRANTED}, {narrow}")));
    reload(&mut client).unwrap();
    assert_eq!(state(&mut client, "one"), EntryState::Active);
    assert_eq!(run(&mut client, "one", "projects").unwrap(), "0");
    machine.compose(&added(ONE, GRANTED));
    reload(&mut client).unwrap();
    assert_eq!(run(&mut client, "one", "projects").unwrap(), "1");
    drop(client);
    up.stop();
}

const KEEPER: &str = "--!strict
local plugin = require '@ukai-plugin'
local commands = require '@ukai-contracts/commands'
local state = require '@ukai-contracts/state'

local function keep(context: plugin.Context, name: string)
  local kept = context:require(state)
  context:require(commands):register(context.owner, {
    name = name,
    description = 'Keeps a word',
    run = function(_self: commands.Command, arguments: string): string
      if arguments == 'forget' then
        kept:set('word', nil)
      elseif arguments == 'flood' then
        kept:set('word', string.rep('x', 300000))
      elseif arguments ~= '' then
        kept:set('word', { said = arguments })
      end
      local word = kept:get 'word' :: { said: string }?
      return if word then word.said else 'nothing'
    end,
  })
end

return plugin.consumer<<{ read name: string }>> {
  name = 'keeper',
  requires = { commands, state },
  init = function(context, settings)
    keep(context, settings.name)
    context:child(plugin.consumer<<unknown>> {
      name = 'inner',
      requires = { commands, state },
      init = function(child)
        keep(child, settings.name .. '-child')
      end,
    })
  end,
}
";

#[test]
fn what_a_plugin_keeps_outlives_the_daemon_and_is_its_own() {
    let machine = Machine::new();
    machine.plugin("keeper", KEEPER);
    let entry =
        |id: &str| format!("{{ id = '{id}', package = 'keeper', config = {{ name = '{id}' }} }}");
    let grant = |id: &str| format!("{id} = {{ 'ukai/commands', 'ukai/state' }}");
    machine.compose(&added(
        &[entry("one"), entry("two")].join(", "),
        &format!("grants = {{ {}, {} }}", grant("one"), grant("two")),
    ));
    let (up, mut client) = machine.up();
    assert_eq!(run(&mut client, "one", "").unwrap(), "nothing");
    assert_eq!(run(&mut client, "one", "hello").unwrap(), "hello");
    assert_eq!(run(&mut client, "one-child", "").unwrap(), "hello");
    for name in ["two", "two-child"] {
        assert_eq!(run(&mut client, name, "").unwrap(), "nothing");
    }
    drop(client);
    up.stop();

    let (up, mut client) = machine.up();
    assert_eq!(run(&mut client, "one", "").unwrap(), "hello");
    let refused = run(&mut client, "one", "flood").unwrap_err().to_string();
    assert!(refused.contains("too big"), "{refused}");
    assert_eq!(run(&mut client, "one", "").unwrap(), "hello");
    assert_eq!(run(&mut client, "one", "forget").unwrap(), "nothing");
    drop(client);
    up.stop();
}

const PROBE: &str = "--!strict
local plugin = require '@ukai-plugin'
local commands = require '@ukai-contracts/commands'
local nodes = require '@ukai-contracts/nodes'
local transfer = require '@ukai-contracts/transfer'

return plugin.consumer<<unknown>> {
  name = 'probe',
  requires = { commands, nodes, transfer },
  init = function(context)
    local copies = context:require(transfer)
    context:require(commands):register(context.owner, {
      name = 'probe',
      description = 'Asks for things',
      run = function(_self: commands.Command, arguments: string): string
        if arguments == 'copy' then
          return copies:start { project = 'prj_gone', to = 'nowhere' }
        elseif arguments == 'wrong' then
          return (copies :: any):start 'a word'
        end
        return tostring(#context:require(nodes):list())
      end,
    })
  end,
}
";

#[test]
fn what_a_plugin_asks_for_is_read_and_narrowed() {
    const NOT_ALLOWED: &str = "is narrowed, and 'prj_gone' is not in its projects";
    let machine = Machine::new();
    machine.plugin("probe", PROBE);
    let probe = "{ id = 'probe', package = 'probe' }";
    let grants = "grants = { probe = { 'ukai/commands', 'ukai/nodes', 'ukai/transfer' } }";
    machine.compose(&added(probe, grants));
    let (up, mut client) = machine.up();
    let refusal = |client: &mut Client, arguments: &str| {
        let refused = run(client, "probe", arguments);
        refused.unwrap_err().to_string()
    };
    assert_eq!(run(&mut client, "probe", "").unwrap(), "1");
    let wrong = refusal(&mut client, "wrong");
    assert!(wrong.contains("argument 1 is not as declared"), "{wrong}");
    let unknown = refusal(&mut client, "copy");
    assert!(!unknown.contains(NOT_ALLOWED), "{unknown}");

    let narrow = "narrow = { probe = { ['ukai/nodes'] = { machines = { 'other' } }, ['ukai/transfer'] = { projects = { 'prj_other' } } } }";
    machine.compose(&added(probe, &format!("{grants}, {narrow}")));
    reload(&mut client).unwrap();
    assert_eq!(run(&mut client, "probe", "").unwrap(), "0");
    let narrowed = refusal(&mut client, "copy");
    assert!(narrowed.contains(NOT_ALLOWED), "{narrowed}");
    drop(client);
    up.stop();
}

#[test]
fn group_include() {
    let machine = Machine::with_counter();
    machine.plugin("plain", PLAIN);
    let group = "{ id = 'work', include = 'ukai.d/work.luau' }";
    let grants = "grants = { ['work/two'] = { 'ukai/commands', 'ukai/directory' }, one = { 'ukai/commands', 'ukai/directory' } }";
    let entries = format!("{ONE}, {group}");
    let work = |greeting: &str| {
        format!(
            "return {{ {{ id = 'two', package = 'counter', config = {{ name = 'two', greeting = '{greeting}' }} }}, {{ id = 'plain', package = 'plain' }} }}"
        )
    };
    machine.write("ukai.d/work.luau", &work("hi"));
    machine.compose(&added(&entries, grants));
    let (up, mut client) = machine.up();
    assert_eq!(run(&mut client, "two", "").unwrap(), "hi 1");
    assert_eq!(run(&mut client, "one", "").unwrap(), "hello 1");

    machine.write("ukai.d/work.luau", &work("hey"));
    wait_for(&mut client, "the changed include", |client| {
        run(client, "two", "")
            .unwrap_or_default()
            .starts_with("hey")
    });
    assert_eq!(run(&mut client, "one", "").unwrap(), "hello 2");

    let patch = "configure = { ['work/two'] = { name = 'two', greeting = 'yo' } }";
    machine.compose(&added(&entries, &format!("{grants}, {patch}")));
    reload(&mut client).unwrap();
    assert_eq!(run(&mut client, "two", "").unwrap(), "yo 1");

    machine.compose(&added(
        &entries,
        &format!("{grants}, disable = {{ 'work' }}"),
    ));
    reload(&mut client).unwrap();
    for path in ["work/two", "work/plain"] {
        assert_eq!(state(&mut client, path), EntryState::Disabled);
    }
    assert!(run(&mut client, "two", "").is_err());
    assert_eq!(run(&mut client, "one", "").unwrap(), "hello 3");

    let circle = "return { { id = 'again', include = 'work.luau' } }";
    machine.write("ukai.d/work.luau", circle);
    let refused = reload(&mut client).unwrap_err().to_string();
    assert!(
        refused.contains("cycle") && refused.contains("work.luau"),
        "{refused}"
    );
    assert_eq!(run(&mut client, "one", "").unwrap(), "hello 4");
    drop(client);
    up.stop();
}

#[test]
fn module_reload() {
    let machine = Machine::with_counter();
    machine.plugin(
        "alone",
        &COUNTER.replace("require './words'", "{ hello = 'alone' }"),
    );
    let named = |id: &str, package: &str| {
        format!("{{ id = '{id}', package = '{package}', config = {{ name = '{id}' }} }}")
    };
    let entries = [
        named("one", "counter"),
        named("two", "counter"),
        named("three", "alone"),
    ];
    let grant =
        ["one", "two", "three"].map(|id| format!("{id} = {{ 'ukai/commands', 'ukai/directory' }}"));
    machine.compose(&added(
        &entries.join(", "),
        &format!("grants = {{ {} }}", grant.join(", ")),
    ));
    let (up, mut client) = machine.up();
    let say =
        |client: &mut Client| ["one", "two", "three"].map(|name| run(client, name, "").unwrap());
    assert_eq!(say(&mut client), ["hello 1", "hello 1", "alone 1"]);
    machine.plugin("words", "return { hello = 'hey' }");
    reload(&mut client).unwrap();
    assert_eq!(say(&mut client), ["hey 1", "hey 1", "alone 2"]);
    machine.plugin("words", "return {");
    assert!(reload(&mut client).is_err());
    assert_eq!(say(&mut client), ["hey 2", "hey 2", "alone 3"]);
    drop(client);
    up.stop();
}

const TASK_ENTRY: &str = "{ id = 'tasks', package = 'tasks' }";

/// Later than every limit.
fn pass_limits(machine: &Machine) {
    let limits = machine.limits;
    let time = (limits.load + limits.drain) * 2;
    machine
        .late
        .fetch_add(time.as_millis() as u64, Ordering::Relaxed);
}

#[test]
fn pending_deadlines() {
    let machine = Machine::new();
    machine.plugin("tasks", &TASKS.replace("%s", "context:spawn(forever)"));
    machine.compose(&added(TASK_ENTRY, ""));
    let (up, mut client) = machine.up();
    assert_eq!(state(&mut client, "tasks"), EntryState::Loading);
    machine.compose(&added(TASK_ENTRY, "disable = { 'tasks' }"));
    // No time passes, so nothing but the cancelled load lets this end.
    reload(&mut client).unwrap();
    assert_eq!(state(&mut client, "tasks"), EntryState::Disabled);

    machine.compose(&added(TASK_ENTRY, ""));
    wait_for(&mut client, "the setup", |client| {
        state(client, "tasks") == EntryState::Loading
    });
    pass_limits(&machine);
    wait_for(&mut client, "the deadline of the setup", |client| {
        state(client, "tasks") == EntryState::Failed
    });
    assert!(diagnostic(&mut client, "tasks").contains("deadline"));

    let draining = "publish(contract, {}) context:drain(forever)";
    machine.plugin("tasks", &TASKS.replace("%s", draining));
    reload(&mut client).unwrap();
    assert_eq!(state(&mut client, "tasks"), EntryState::Active);
    machine.compose(&added(TASK_ENTRY, "disable = { 'tasks' }"));
    wait_for(&mut client, "the entry to be disabled", |client| {
        state(client, "tasks") == EntryState::Disabled
    });
    pass_limits(&machine);
    wait_for(&mut client, "the deadline of the drain", |client| {
        let mut entries = info(client).entries.into_iter();
        entries.any(|entry| entry.state == EntryState::Quarantined)
    });
    let entry = "tasks".to_owned();
    client
        .request::<Value>(&Request::ForceRelease { entry })
        .unwrap();
    assert_eq!(state(&mut client, "tasks"), EntryState::Disabled);
    drop(client);
    up.stop();
}

const TROUBLE: &str = "no luck";

#[test_case("context:child(plugin.consumer<<unknown>> { name = 'inner', init = function() error 'no luck' end })", "tasks.inner" ; "in its setup")]
#[test_case("context:child(plugin.consumer<<unknown>> { name = 'inner', init = function(child) child:spawn(function() error 'no luck' end) end })", "tasks.inner" ; "in a task")]
#[test_case("plugin.connectOptional(context, require '@ukai-contracts/directory', function() error 'no luck' end)", "tasks.ukai/directory" ; "while it connects")]
fn an_entry_shows_what_went_wrong_in_its_child(child: &str, name: &str) {
    let machine = Machine::new();
    let publishing = |rest: &str| TASKS.replace("%s", &format!("publish(contract, {{}}) {rest}"));
    machine.plugin("tasks", &publishing(child));
    machine.compose(&added(
        TASK_ENTRY,
        "grants = { tasks = { 'ukai/directory' } }",
    ));
    let (up, mut client) = machine.up();
    wait_for(&mut client, "the trouble of the child", |client| {
        let said = diagnostic(client, "tasks");
        said.contains(TROUBLE) && said.contains(name)
    });
    assert_eq!(state(&mut client, "tasks"), EntryState::Active);

    let waiting = "plugin.connectOptional(context, plugin.contract<<{}>> { name = 'test/nobody', version = 1 }, function() end)";
    machine.plugin("tasks", &publishing(waiting));
    reload(&mut client).unwrap();
    assert_eq!(entry(&mut client, "tasks").diagnostic, None);
    drop(client);
    up.stop();
}

const LISTENER: &str = "--!strict
local plugin = require '@ukai-plugin'
local directory = require '@ukai-contracts/directory'
return plugin.consumer<<unknown>> {
  name = 'listener',
  requires = { directory },
  init = function(context)
    local known = context:require(directory)
    known:subscribe(context.owner, function()
      if #known:projects() == 1 then
        error 'no luck'
      end
    end)
  end,
}
";

#[test]
fn a_handler_that_works_again_is_no_trouble_any_more() {
    let machine = Machine::new();
    machine.plugin("listener", LISTENER);
    machine.compose(&added(
        "{ id = 'listener', package = 'listener' }",
        "grants = { listener = { 'ukai/directory' } }",
    ));
    let (up, mut client) = machine.up();
    add(&mut client, &machine.folder("one")).unwrap();
    wait_for(&mut client, "the failed event", |client| {
        diagnostic(client, "listener").contains(TROUBLE)
    });
    add(&mut client, &machine.folder("two")).unwrap();
    wait_for(&mut client, "the event that was handled", |client| {
        entry(client, "listener").diagnostic.is_none()
    });
    drop(client);
    up.stop();
}

/// Nobody touches `ukai.luau`, which was right all along.
#[test]
fn a_plugin_that_was_missing_runs_once_it_is_there() {
    let machine = Machine::new();
    machine.compose(&added(
        ONE,
        "grants = { one = { 'ukai/commands', 'ukai/directory' } }",
    ));
    let (up, mut client) = machine.up();
    assert!(info(&mut client).problem.is_some());
    machine.plugin("words", WORDS);
    machine.plugin("counter", COUNTER);
    wait_for(&mut client, "the plugin to run", |client| {
        info(client).problem.is_none()
    });
    assert_eq!(state(&mut client, "one"), EntryState::Active);
    drop(client);
    up.stop();
}

/// Commands stand for everything that calls a plugin from outside.
#[test]
fn lua_deadline() {
    let mut machine = Machine::with_counter();
    // Loading an entry has to fit in a slice too, however busy the machine is.
    machine.limits.work = machine.limits.slice * 3;
    let hanging = COUNTER.replace("calls += 1", "calls += 1 while arguments == 'spin' do end while arguments == 'wait' do coroutine.yield() end");
    machine.plugin("hanging", &hanging);
    let entries =
        format!("{ONE}, {{ id = 'stuck', package = 'hanging', config = {{ name = 'stuck' }} }}");
    let grants = "grants = { one = { 'ukai/commands', 'ukai/directory' }, stuck = { 'ukai/commands', 'ukai/directory' } }";
    machine.compose(&added(&entries, grants));
    let (up, mut client) = machine.up();
    let stuck = state(&mut client, "stuck");
    assert_eq!(
        stuck,
        EntryState::Active,
        "{}",
        diagnostic(&mut client, "stuck")
    );
    let spinning = run(&mut client, "stuck", "spin").unwrap_err().to_string();
    assert!(spinning.contains("deadline"), "{spinning}");
    let waiting = run(&mut client, "stuck", "wait").unwrap_err().to_string();
    assert!(waiting.contains("too long"), "{waiting}");
    assert_eq!(run(&mut client, "one", "").unwrap(), "hello 1");
    machine.compose(&added(
        &entries,
        &format!("{grants}, disable = {{ 'stuck' }}"),
    ));
    reload(&mut client).unwrap();
    assert_eq!(state(&mut client, "stuck"), EntryState::Disabled);
    assert!(
        info(&mut client)
            .entries
            .iter()
            .all(|entry| entry.state != EntryState::Quarantined)
    );
    drop(client);
    up.stop();
}

/// The bundled `notifications` passes on what the daemon warns about.
#[test]
fn a_migration_is_pushed() {
    let machine = Machine::new();
    let store = Arc::new(SqliteStore::open(machine.state().path()).unwrap());
    let running = machine
        .start_with(Arc::clone(&store) as Arc<_>, Duration::from_millis(1))
        .unwrap();
    let mut client = machine.screen();
    let newer = SqliteStore::open(machine.state().path()).unwrap();
    newer.pretend_newer_schema().unwrap();
    let push = loop {
        if let Event::Push(push) = client.next_event().unwrap() {
            break push;
        }
    };
    assert!(push.title.contains("restart the daemon"), "{}", push.title);
    drop(client);
    running.stop();
}
