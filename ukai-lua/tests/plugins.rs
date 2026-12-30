//! Real plugins on a real host: Luau in, behaviour out.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use cordis_runtime::{ContractKey, Entry, Event, Layer, LifecycleState, Limits};
use futures::FutureExt;
use luau_check::{Definitions, Diagnostic, ModuleResolver, check};
use serde_json::{Value, json};
use test_case::test_case;
use ukai_lua::{
    CallError, ComposeError, FACADE, Guard, Host, NARROWING_UNKNOWN, NOT_A_DEFINITION,
    NOT_DECLARED, NOT_GRANTED, NativeEntry, NativeMethod, Options, Package, Plan, SCHEMA,
    SourceTree, host_modules, resolve,
};

type Plugin = Entry<Package, Value>;

const WATCHERS: &str = "watchers";
const JUDGES: &str = "judges";
const NO_LUCK: &str = "no luck";
/// Code that never ends takes all of it.
const LUA_SLICE: Duration = Duration::from_millis(200);

const GREETER: &str = "
local plugin = require '@ukai-plugin'
export type Service = { read greet: (Service, name: string) -> string }
return plugin.contract<<Service>> { name = 'test/greeter', version = 1 }
";
const JOURNAL: &str = "
local plugin = require '@ukai-plugin'
export type Service = {
  read note: (Service, line: string) -> (),
  read echo: (Service, value: unknown) -> unknown,
  read watch: (Service, owner: plugin.Owner, handler: unknown) -> (),
}
return plugin.contract<<Service>> { name = 'test/journal', version = 1 }
";
const LOUD: &str = "
local plugin = require '@ukai-plugin'
local greeter = require '@test/greeter'
local words = require './words'
return plugin.provider<<{}, greeter.Service>> {
  name = 'loud',
  contract = greeter,
  build = function(context, settings)
    return {
      greet = function(self, name)
        return words.hello .. ' ' .. name
      end,
    }
  end,
}
";
const RELAY: &str = "
local plugin = require '@ukai-plugin'
local greeter = require '@test/greeter'
local relay = require '@test/relay-contract'
return plugin.provider<<{}, relay.Service>> {
  name = 'relay',
  contract = relay,
  requires = { greeter },
  build = function(context, settings)
    local service = context:require(greeter)
    return {
      greet = function(self, name)
        return service:greet(name)
      end,
    }
  end,
}
";
const RELAY_CONTRACT: &str = "
local plugin = require '@ukai-plugin'
export type Service = { read greet: (Service, name: string) -> string }
return plugin.contract<<Service>> { name = 'test/relay', version = 1 }
";

fn sources(extra: &[(&str, &str)]) -> SourceTree {
    [
        ("@test/greeter", GREETER),
        ("@test/journal", JOURNAL),
        ("@test/words", "return { hello = 'HELLO' }"),
        ("@test/loud", LOUD),
        ("@test/again", LOUD),
        ("@test/relay", RELAY),
        ("@test/relay-contract", RELAY_CONTRACT),
    ]
    .iter()
    .chain(extra)
    .map(|(name, source)| ((*name).to_owned(), (*source).to_owned()))
    .collect()
}

fn plan(entries: &[Plugin]) -> Plan {
    Plan {
        entries: entries.to_vec(),
        ..Plan::default()
    }
}

fn plugin(id: &str) -> Plugin {
    Entry::plugin(id, Package::luau(format!("@test/{id}")), json!({}))
}

struct Fixture {
    host: Host,
    journal: Arc<Mutex<Vec<String>>>,
    now: Instant,
}

impl Fixture {
    fn new(sources: SourceTree) -> Self {
        Self::with_slice(sources, LUA_SLICE)
    }

    fn with_slice(sources: SourceTree, lua_slice: Duration) -> Self {
        let journal = Arc::new(Mutex::new(Vec::new()));
        let lines = Arc::clone(&journal);
        let note = NativeMethod::sync(move |caller, arguments| {
            let line = arguments[0].as_str().unwrap().to_owned();
            if !caller.narrowing.permits("lines", |allowed| allowed == line) {
                return Err(format!("'{line}' is not granted"));
            }
            lines.lock().unwrap().push(line);
            Ok(Value::Null)
        });
        let echo = NativeMethod::Async(Arc::new(|_, mut arguments| {
            Box::pin(async move { arguments.pop().ok_or_else(String::new) })
        }));
        let wait = NativeMethod::Async(Arc::new(|caller, _| {
            Box::pin(async move {
                caller.cancellation.cancelled().await;
                Ok(json!(caller.cancellation.is_cancelled()))
            })
        }));
        let watch = NativeMethod::Register {
            registry: WATCHERS,
            fields: &["name"],
            hooks: &[],
        };
        let judge = NativeMethod::Register {
            registry: JUDGES,
            fields: &[],
            hooks: &["send", "receive"],
        };
        let natives = BTreeMap::from([(
            "journal".to_owned(),
            NativeEntry {
                contract: ContractKey::new("test/journal", 1),
                methods: BTreeMap::from([
                    ("note".to_owned(), note),
                    ("echo".to_owned(), echo),
                    ("wait".to_owned(), wait),
                    ("watch".to_owned(), watch),
                    ("judge".to_owned(), judge),
                ]),
                dimensions: &["lines"],
                validate: Arc::new(|_| Ok(())),
            },
        )]);
        let options = Options {
            limits: Limits {
                load: Duration::from_secs(5),
                drain: Duration::from_secs(5),
            },
            lua_slice,
            memory_limit: 64 * 1024 * 1024,
            guard: Guard {
                contracts: "guarded/",
                trusted: "@bundled/",
                exact: &["guarded/thing"],
            },
        };
        Self {
            host: Host::new(options, sources, natives).unwrap(),
            journal,
            now: Instant::now(),
        }
    }

    fn compose(&mut self, entries: &[Plugin]) {
        self.host.compose(&plan(entries)).unwrap();
        self.settle();
    }

    /// Runs steps and tasks until nothing moves.
    fn settle(&mut self) {
        loop {
            self.host.settle(self.now).unwrap();
            let now = self.now;
            if !smol::block_on(self.host.wait_for_task(|| now)).unwrap() {
                return;
            }
        }
    }

    fn greet(&self, contract: &str) -> Result<Value, CallError> {
        smol::block_on(self.host.call(
            &ContractKey::new(contract, 1),
            None,
            "greet",
            &json!("luna"),
        ))
    }

    fn lines(&self) -> Vec<String> {
        std::mem::take(&mut self.journal.lock().unwrap())
    }
}

fn journal() -> Plugin {
    Entry::plugin("journal", Package::Native("journal".to_owned()), json!({}))
}

/// A consumer of the journal with this `init` body.
fn noting(body: &str) -> String {
    format!(
        "local plugin = require '@ukai-plugin'
        local journal = require '@test/journal'
        return plugin.consumer<<{{}}>> {{
          name = 'subject', requires = {{ journal }},
          init = function(context, settings)
            local log = context:require(journal)
            {body}
          end,
        }}"
    )
}

#[test]
fn a_consumer_follows_a_replaced_provider_without_restarting() {
    let quiet = LOUD.replace("words.hello", "'hi'");
    let mut fixture = Fixture::new(sources(&[("@test/quiet", &quiet)]));
    fixture.compose(&[plugin("loud"), plugin("relay")]);
    assert_eq!(fixture.greet("test/relay").unwrap(), "HELLO luna");
    fixture.host.take_events();
    let mut replaced = plugin("quiet");
    replaced.id = "loud".to_owned();
    fixture.compose(&[replaced, plugin("relay")]);
    assert_eq!(fixture.greet("test/relay").unwrap(), "hi luna");
    let restarted = Event::Active {
        entry: "relay".to_owned(),
    };
    assert!(!fixture.host.take_events().contains(&restarted));
}

#[test]
fn a_changed_helper_reloads_its_importers_and_a_broken_one_changes_nothing() {
    let mut fixture = Fixture::new(sources(&[]));
    let entries = [plugin("loud"), plugin("relay")];
    fixture.compose(&entries);
    fixture.host.take_events();
    let changed = sources(&[("@test/words", "return { hello = 'hey' }")]);
    fixture
        .host
        .reload(changed, |_| Ok(plan(&entries)))
        .unwrap();
    fixture.settle();
    assert_eq!(fixture.greet("test/relay").unwrap(), "hey luna");
    let active = |entry: &str| Event::Active {
        entry: entry.to_owned(),
    };
    let events = fixture.host.take_events();
    assert!(events.contains(&active("loud")) && !events.contains(&active("relay")));

    let broken = sources(&[("@test/words", "return {")]);
    assert!(fixture.host.reload(broken, |_| Ok(plan(&entries))).is_err());
    fixture.settle();
    assert_eq!(fixture.greet("test/relay").unwrap(), "hey luna");
    assert!(fixture.host.take_events().is_empty());
    fixture.compose(&entries);
    assert!(fixture.host.take_events().is_empty());
    fixture.compose(&[plugin("relay"), plugin("again")]);
    assert_eq!(fixture.greet("test/relay").unwrap(), "hey luna");
}

#[test]
fn a_plugin_that_never_ran_can_be_repaired_after_two_bad_edits() {
    let broken = |reason: &str| LOUD.replace("return {", &format!("error('{reason}') return {{"));
    let entries = [plugin("loud")];
    let mut fixture = Fixture::new(sources(&[("@test/loud", &broken("first"))]));
    fixture.compose(&entries);
    for source in [broken("second").as_str(), LOUD] {
        assert!(fixture.greet("test/greeter").is_err());
        let changed = sources(&[("@test/loud", source)]);
        fixture
            .host
            .reload(changed, |_| Ok(plan(&entries)))
            .unwrap();
        fixture.settle();
    }
    assert_eq!(fixture.greet("test/greeter").unwrap(), "HELLO luna");
}

#[test]
fn effects_unwind_in_reverse_after_drains() {
    let body = "
        context:effect(function() return function() log:note('first') end end)
        local early = context:effect(function() return function() log:note('early') end end)
        context:effect(function() return function() early:dispose() log:note('last') end end)
        context:drain(function() log:note('drain') end)";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), plugin("subject")]);
    assert!(fixture.lines().is_empty());
    fixture.compose(&[journal()]);
    assert_eq!(fixture.lines(), ["drain", "early", "last", "first"]);
}

#[test]
fn a_failed_init_rolls_back_and_reports() {
    let body = "
        context:effect(function() return function() log:note('undone') end end)
        error('no luck')";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), plugin("subject")]);
    assert_eq!(fixture.lines(), ["undone"]);
    assert!(fixture.host.take_events().iter().any(|event| matches!(
        event,
        Event::LoadFailed { reason, .. } if reason.contains("no luck")
    )));
}

/// A helper that acquires is also called while its activation is undone.
#[test]
fn an_inverse_cannot_begin_something_new() {
    let body = "
        context:effect(function() return function()
          log:note(tostring(context:active()))
          local kept = pcall(function()
            context:effect(function() log:note('acquired') return function() end end)
          end)
          log:note(tostring(kept))
        end end)
        context:spawn(function() log:note('task') end)
        context:drain(function() log:echo('waits') end)
        error('no luck')";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), plugin("subject")]);
    assert_eq!(fixture.lines(), ["false", "false"]);
}

#[test]
fn a_provider_publishes_from_a_task_and_its_consumers_wait() {
    let late = "
        local plugin = require '@ukai-plugin'
        local greeter = require '@test/greeter'
        return plugin.define<<{}>> {
          name = 'late', provides = { greeter },
          init = function(context, settings, publish)
            context:spawn(function()
              publish(greeter, { greet = function(self, name) return 'late ' .. name end })
            end)
          end,
        }";
    let mut fixture = Fixture::new(sources(&[("@test/late", late)]));
    fixture
        .host
        .compose(&plan(&[plugin("late"), plugin("relay")]))
        .unwrap();
    fixture.host.settle(fixture.now).unwrap();
    assert!(matches!(
        fixture.greet("test/relay"),
        Err(CallError::Unserved(_))
    ));
    fixture.settle();
    assert_eq!(fixture.greet("test/relay").unwrap(), "late luna");
}

#[test]
fn a_provider_serves_while_the_task_that_published_goes_on() {
    let lasting = "
        local plugin = require '@ukai-plugin'
        local greeter = require '@test/greeter'
        return plugin.define<<{}>> {
          name = 'lasting', provides = { greeter },
          init = function(context, settings, publish)
            context:spawn(function()
              publish(greeter, { greet = function(self, name) return 'lasting ' .. name end })
              while true do coroutine.yield() end
            end)
          end,
        }";
    let mut fixture = Fixture::new(sources(&[("@test/lasting", lasting)]));
    fixture
        .host
        .compose(&plan(&[plugin("lasting"), plugin("relay")]))
        .unwrap();
    fixture.host.settle(fixture.now).unwrap();
    let now = fixture.now;
    let moved = fixture.host.wait_for_task(|| now).now_or_never();
    assert!(matches!(moved, Some(Ok(true))));
    fixture.host.settle(now).unwrap();
    assert_eq!(fixture.greet("test/relay").unwrap(), "lasting luna");
}

#[test_case("while true do end" ; "plain_loop")]
#[test_case("while true do pcall(function() while true do end end) end" ; "loop_behind_pcall")]
fn lua_that_never_yields_is_interrupted(body: &str) {
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), plugin("subject"), plugin("loud")]);
    assert!(fixture.host.take_events().iter().any(|event| matches!(
        event,
        Event::LoadFailed { reason, .. } if reason.contains(luau_host::INTERRUPT_DEADLINE_MSG)
    )));
    assert_eq!(fixture.greet("test/greeter").unwrap(), "HELLO luna");
}

#[test]
fn narrowing_reaches_native_calls_at_once() {
    let body = "
        context:effect(function() return function() log:note('bye') end end)
        log:note('hello')";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    let limited = |lines: &[&str]| {
        let mut entry = plugin("subject");
        let allowed = lines.iter().map(|line| (*line).to_owned()).collect();
        entry.narrow.insert(
            "test/journal".to_owned(),
            vec![Layer(BTreeMap::from([("lines".to_owned(), allowed)]))],
        );
        entry
    };
    fixture.compose(&[journal(), limited(&["hello"])]);
    assert_eq!(fixture.lines(), ["hello"]);
    fixture.compose(&[journal(), limited(&["bye"])]);
    assert!(fixture.lines().is_empty(), "narrowing restarted the entry");
    fixture.compose(&[journal()]);
    assert_eq!(fixture.lines(), ["bye"]);
}

#[test]
fn an_optional_dependency_comes_and_goes_without_its_parent() {
    let subject = noting(
        "plugin.connectOptional(context, require '@test/greeter', function(child, greeter)
           log:note(greeter:greet('child'))
           child:effect(function() return function() log:note('gone') end end)
         end)
         log:note('parent')",
    );
    let mut fixture = Fixture::new(sources(&[("@test/subject", &subject)]));
    fixture.compose(&[journal(), plugin("subject")]);
    assert_eq!(fixture.lines(), ["parent"]);
    fixture.compose(&[journal(), plugin("subject"), plugin("loud")]);
    assert_eq!(fixture.lines(), ["HELLO child"]);
    fixture.compose(&[journal(), plugin("subject")]);
    assert_eq!(fixture.lines(), ["gone"]);
}

/// The same plugin with a line in front, so only that line can make it fail.
fn reaching(line: &str) -> String {
    format!("{line}\n{LOUD}")
}

#[test]
fn a_plugin_may_do_harmless_things() {
    let mut fixture = Fixture::new(sources(&[("@test/ok", &reaching("local x = 1"))]));
    fixture.host.compose(&plan(&[plugin("ok")])).unwrap();
}

#[test_case("require '@ukai-native'", "cannot require" ; "host_functions")]
#[test_case("getfenv((require '@ukai-plugin').define).require '@ukai-native'", "nil value" ; "host_functions_through_the_environment_of_the_facade")]
#[test_case("setfenv((require '@ukai-plugin').define, {})", "nil value" ; "the_environment_of_another_module")]
#[test_case("debug.info(1, 'f')", "nil value" ; "functions_on_the_stack")]
#[test_case("require '../../etc/passwd'", "cannot require" ; "a_path_above_the_root")]
#[test_case("do return { name = 'x', requires = {}, provides = {}, exclusive = false, parse = print, start = print } end", NOT_A_DEFINITION ; "a_definition_of_its_own_making")]
#[test_case("os.execute('true')", "nil value" ; "processes")]
#[test_case("string.format = nil", "readonly" ; "shared_globals")]
#[test_case("leaked = 1", "readonly" ; "globals_of_its_own")]
fn a_plugin_cannot_reach(line: &str, reason: &str) {
    let mut fixture = Fixture::new(sources(&[("@test/bad", &reaching(line))]));
    let error = fixture.host.compose(&plan(&[plugin("bad")])).unwrap_err();
    assert!(error.to_string().contains(reason), "{error}");
}

/// The host's functions take any activation, so whoever holds one is not bound by its own grants.
#[test]
fn a_plugin_cannot_take_a_host_function_from_the_stack() {
    let body = "
        local found
        local key = setmetatable({}, { __tostring = function()
            found = debug.info(2, 'f')
            return 'note'
        end })
        local _ = (log :: any)[key]
        for raw = 0, 9 do
          if pcall(found, raw, 'test/journal@1', 'note') then
            log:note('reached')
          end
        end";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), plugin("subject")]);
    assert!(fixture.lines().is_empty());
}

/// Activations have small numbers, so one that started for whoever asks would give away the context
/// of a running entry.
#[test]
fn a_plugin_cannot_start_a_definition_itself() {
    let body = "
        local taken: any = plugin.consumer {
          name = 'taken', requires = { journal },
          init = function(inner) inner:require(journal):note('reached') end,
        }
        for _, value in taken do
          if type(value) == 'function' then
            for raw = 0, 9 do pcall(value, raw, {}) end
          end
        end
        assert(taken.start == nil)";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), plugin("subject")]);
    assert_eq!(diagnostic(&fixture, "subject"), None);
    assert!(fixture.lines().is_empty());
}

#[test]
fn cleanup_can_use_a_provider_that_is_leaving_too() {
    let body = "context:effect(function() return function() log:note('bye') end end)";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), plugin("subject")]);
    fixture.compose(&[]);
    assert_eq!(fixture.lines(), ["bye"]);
}

#[test]
fn a_task_that_raises_is_reported_and_its_entry_goes_on() {
    let body = "context:spawn(function() error('no luck') end)";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), plugin("subject")]);
    assert!(fixture.host.take_events().iter().any(|event| matches!(
        event,
        Event::TaskFailed { entry, reason } if entry == "subject" && reason.contains("no luck")
    )));
    let entries = fixture.host.entries();
    let subject = entries.iter().find(|entry| entry.path == "subject");
    assert_eq!(subject.unwrap().state, Some(LifecycleState::Active));
}

#[test]
fn a_task_ends_with_its_activation() {
    let body = "context:spawn(function() while true do coroutine.yield() end end)";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture
        .host
        .compose(&plan(&[journal(), plugin("subject")]))
        .unwrap();
    fixture.host.settle(fixture.now).unwrap();
    fixture.compose(&[journal()]);
}

#[test_case("@a/b", "./c", Some("@a/c") ; "sibling")]
#[test_case("@a/b/c", "../d", Some("@a/d") ; "parent")]
#[test_case("@a/b", "../c", None ; "out_of_the_root")]
#[test_case("@a/b", "@x/../y", None ; "dots_in_an_alias")]
#[test_case("@a/b", "c", None ; "bare_name")]
fn module_names_resolve(requirer: &str, path: &str, expected: Option<&str>) {
    assert_eq!(resolve(requirer, path).as_deref(), expected);
}

struct Sources(SourceTree);

impl ModuleResolver for Sources {
    fn resolve(&self, requirer: &str, path: &str) -> Option<String> {
        resolve(requirer, path)
    }

    fn source(&self, module: &str) -> Option<String> {
        self.0.get(module).cloned()
    }
}

fn type_errors(root: &str, extra: &[(&str, &str)]) -> Vec<Diagnostic> {
    let mut tree = sources(extra);
    tree.extend(host_modules());
    let definitions: &[Definitions<'_>] = &[];
    check(&[root], definitions, &Sources(tree)).unwrap()
}

#[test_case(FACADE)]
#[test_case(SCHEMA)]
#[test_case("@test/loud")]
#[test_case("@test/relay")]
fn the_facade_and_its_plugins_pass_the_strict_checker(module: &str) {
    let errors = type_errors(module, &[]);
    assert!(errors.is_empty(), "{errors:#?}");
}

#[test]
fn the_checker_knows_what_a_contract_serves() {
    let wrong = RELAY.replace("service:greet(name)", "service:wave(name)");
    let errors = type_errors("@test/wrong", &[("@test/wrong", &wrong)]);
    assert!(
        errors.iter().any(|error| error.message.contains("wave")),
        "{errors:#?}"
    );
}

const GUARDED: &str = "
local plugin = require '@ukai-plugin'
export type Service = {}
return plugin.contract<<Service>> { name = 'guarded/thing', version = 1 }
";
const THING: &str = "
local plugin = require '@ukai-plugin'
local thing = require '@test/guarded'
return plugin.provider<<{}, thing.Service>> {
  name = 'thing', contract = thing, build = function(context, settings) return {} end,
}
";
const NEEDY: &str = "
local plugin = require '@ukai-plugin'
local thing = require '@test/guarded'
return plugin.consumer<<{}>> { name = 'needy', requires = { thing }, init = function() end }
";

fn granted(entries: &[Plugin], entry: &str, contracts: &[&str]) -> Plan {
    let contracts = contracts.iter().map(|name| (*name).to_owned()).collect();
    Plan {
        grants: BTreeMap::from([(entry.to_owned(), contracts)]),
        ..plan(entries)
    }
}

fn diagnostic(fixture: &Fixture, entry: &str) -> Option<String> {
    let entries = fixture.host.entries();
    let found = entries.into_iter().find(|status| status.path == entry);
    found.unwrap().diagnostic
}

#[test]
fn an_entry_without_its_grant_stays_out_and_says_so() {
    let tree = sources(&[
        ("@test/guarded", GUARDED),
        ("@bundled/thing", THING),
        ("@test/needy", NEEDY),
        ("@bundled/needy", NEEDY),
    ]);
    let mut fixture = Fixture::new(tree);
    let bundled = |id: &str| Entry::plugin(id, Package::luau("@bundled/needy"), json!({}));
    let thing = Entry::plugin("thing", Package::luau("@bundled/thing"), json!({}));
    let entries = [thing, plugin("needy"), bundled("trusted"), plugin("loud")];
    fixture.compose(&entries);
    let why = diagnostic(&fixture, "needy").unwrap();
    assert!(
        why.contains(NOT_GRANTED) && why.contains("guarded/thing"),
        "{why}"
    );
    let active = |fixture: &mut Fixture| -> Vec<String> {
        let events = fixture.host.take_events().into_iter();
        let entries = events.filter_map(|event| match event {
            Event::Active { entry } => Some(entry),
            _ => None,
        });
        let mut entries: Vec<String> = entries.collect();
        entries.sort();
        entries
    };
    assert_eq!(active(&mut fixture), ["loud", "thing", "trusted"]);
    let other = granted(&entries, "loud", &["guarded/thing"]);
    fixture.host.compose(&other).unwrap();
    fixture.settle();
    assert!(
        diagnostic(&fixture, "needy").is_some(),
        "a grant for another entry"
    );
    fixture.host.take_events();
    let right = granted(&entries, "needy", &["guarded/thing"]);
    fixture.host.compose(&right).unwrap();
    fixture.settle();
    assert_eq!(diagnostic(&fixture, "needy"), None);
    assert!(active(&mut fixture).contains(&"needy".to_owned()));
}

/// Somebody who works on a plugin reloads it all day. What was replaced goes, whether it ran, failed
/// or never came that far.
#[test_case("return {}", true ; "that works")]
#[test_case("error('no' .. #ballast)", true ; "whose setup fails")]
#[test_case("return {} end, end", false ; "that does not parse")]
fn a_plugin_can_be_reloaded_any_number_of_times(build: &str, composes: bool) {
    // The VM has room for half of them.
    const BALLAST: &str = "local ballast = string.rep('x', 2 * 1024 * 1024)";
    const TIMES: usize = 64;
    // It is about memory, and a busy machine takes its time to fill that much.
    const SLICE: Duration = Duration::from_secs(10);
    let mut fixture = Fixture::with_slice(sources(&[("@test/guarded", GUARDED)]), SLICE);
    let thing = |time: usize, build: &str| {
        let build = build.replace("return {}", "return { ballast = #ballast }");
        let thing = THING.replace("return {} end", &format!("{build} end"));
        let helper = format!("{BALLAST} .. '{time}' return #ballast");
        let thing = format!("{BALLAST} .. '{time}' local _ = require './helper'\n{thing}");
        sources(&[
            ("@test/guarded", GUARDED),
            ("@test/thing", &thing),
            ("@test/helper", &helper),
        ])
    };
    let entries = || plan(&[plugin("thing")]);
    fixture
        .host
        .reload(thing(0, "return {}"), |_| Ok(entries()))
        .unwrap();
    fixture.settle();
    for time in 1..=TIMES {
        let reloaded = fixture.host.reload(thing(time, build), |_| Ok(entries()));
        assert_eq!(reloaded.is_ok(), composes, "{time}: {reloaded:?}");
        fixture.settle();
        let served = fixture
            .host
            .provider(&ContractKey::new("guarded/thing", 1), None);
        assert!(
            served.is_ok(),
            "{time}: {:?}",
            diagnostic(&fixture, "thing")
        );
    }
}

/// The lookup alone may run a plugin's code, before the method does.
#[test_case("greeter" ; "of a service")]
#[test_case("watcher" ; "of a handler")]
fn a_lookup_that_never_ends_is_interrupted(place: &str) {
    let endless = "setmetatable({ name = 'x' }, { __index = function() while true do end end })";
    let subject = format!(
        "
local plugin = require '@ukai-plugin'
return plugin.define {{
  name = 'subject',
  requires = {{ require '@test/journal' }},
  provides = {{ require '@test/greeter' }},
  init = function(context, _settings, publish)
    local endless: any = {endless}
    publish(require '@test/greeter', endless)
    context:require(require '@test/journal'):watch(context.owner, endless)
  end,
}}"
    );
    let mut fixture = Fixture::new(sources(&[("@test/subject", &subject)]));
    fixture.compose(&[journal(), plugin("subject")]);
    let said = if place == "greeter" {
        fixture.greet("test/greeter").unwrap_err().to_string()
    } else {
        let handler = fixture.host.handlers(WATCHERS, &[]).remove(0);
        smol::block_on(fixture.host.handle(&handler, "run", &json!({}))).unwrap_err()
    };
    assert!(said.contains(luau_host::INTERRUPT_DEADLINE_MSG), "{said}");
}

/// Only what the composition names, or an older source of that, serves an exact contract.
#[test]
fn nothing_stands_in_for_an_exact_contract() {
    let broken = THING.replace("return {} end", "error 'no thing' end");
    let mut fixture = Fixture::new(sources(&[
        ("@test/guarded", GUARDED),
        ("@bundled/thing", THING),
        ("@test/thing", &broken),
    ]));
    let served = |fixture: &Fixture| {
        let thing = ContractKey::new("guarded/thing", 1);
        fixture.host.provider(&thing, None).is_ok()
    };
    let bundled = Entry::plugin("thing", Package::luau("@bundled/thing"), json!({}));
    fixture.compose(&[bundled]);
    assert!(served(&fixture));
    fixture.compose(&[plugin("thing")]);
    assert!(!served(&fixture));
    assert!(diagnostic(&fixture, "thing").unwrap().contains("no thing"));

    let mut reload = |thing: &str| {
        let changed = sources(&[("@test/guarded", GUARDED), ("@test/thing", thing)]);
        let entries = plan(&[plugin("thing")]);
        fixture.host.reload(changed, |_| Ok(entries)).unwrap();
        fixture.settle();
        (served(&fixture), diagnostic(&fixture, "thing"))
    };
    assert_eq!(reload(THING), (true, None));
    let (served, said) = reload(&broken);
    assert!(served && said.unwrap().contains("previous source still runs"));
}

const OTHER: &str = "
local plugin = require '@ukai-plugin'
return plugin.contract<<{}>> { name = 'guarded/other', version = 1 }
";

/// Says why the last of a line of children did not come to be.
fn beginning(child: &str) -> String {
    noting(&format!(
        "local function try(inner)
           local tried, why = pcall(function() inner:child({child}) end)
           log:note(if tried then 'begun' else tostring(why))
         end
         try(context)
         context:child(plugin.define {{ name = 'between', init = try }})"
    ))
}

#[test]
fn a_child_gets_no_more_than_its_entry_was_granted() {
    let subject = beginning(
        "plugin.consumer { name = 'inner', requires = { require '@test/other' }, init = function() log:note('connected') end }",
    );
    let other = THING.replace("@test/guarded", "@test/other");
    let mut fixture = Fixture::new(sources(&[
        ("@test/other", OTHER),
        ("@bundled/other", &other),
        ("@test/subject", &subject),
    ]));
    let other = Entry::plugin("other", Package::luau("@bundled/other"), json!({}));
    let entries = [journal(), other, plugin("subject")];
    fixture.compose(&entries);
    let lines = fixture.lines();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines.iter().all(|line| line.contains(NOT_GRANTED)));
    let allowed = granted(&entries, "subject", &["guarded/other"]);
    fixture.host.compose(&allowed).unwrap();
    fixture.settle();
    let mut lines = fixture.lines();
    lines.sort();
    assert_eq!(lines, ["begun", "begun", "connected", "connected"]);
}

/// Only the child uses the contract, so the entry may start without the grant, and then fails.
#[test]
fn a_grant_that_was_taken_away_ends_what_ran_with_it() {
    let subject = noting(
        "context:child(plugin.consumer {
           name = 'inner', requires = { require '@test/other' },
           init = function(inner)
             log:note('connected')
             inner:effect(function() return function() log:note('ended') end end)
           end,
         })",
    );
    let other = THING.replace("@test/guarded", "@test/other");
    let mut fixture = Fixture::new(sources(&[
        ("@test/other", OTHER),
        ("@bundled/other", &other),
        ("@test/subject", &subject),
    ]));
    let other = Entry::plugin("other", Package::luau("@bundled/other"), json!({}));
    let entries = [journal(), other, plugin("subject")];
    let allowed = granted(&entries, "subject", &["guarded/other"]);
    fixture.host.compose(&allowed).unwrap();
    fixture.settle();
    assert_eq!(fixture.lines(), ["connected"]);

    fixture.compose(&entries);

    assert_eq!(fixture.lines(), ["ended"]);
    let mut entries = fixture.host.entries().into_iter();
    let status = entries.find(|entry| entry.path == "subject").unwrap();
    assert_eq!(status.state, Some(LifecycleState::Failed));
    assert!(status.diagnostic.unwrap().contains(NOT_GRANTED));
}

/// The composition names who decides, so a child that nobody sees there does not.
#[test_case("plugin.provider { name = 'inner', contract = require '@test/guarded', build = function() return {} end }" ; "serving what decides")]
#[test_case("plugin.provider { name = 'inner', contract = require '@test/other', build = function() return {} end }" ; "serving something guarded")]
#[test_case("plugin.consumer { name = 'inner', requires = { require '@test/guarded' }, init = function() end }" ; "using what decides")]
fn a_child_does_not_do_what_its_entry_does_not_declare(child: &str) {
    let mut fixture = Fixture::new(sources(&[
        ("@test/guarded", GUARDED),
        ("@test/other", OTHER),
        ("@test/subject", &beginning(child)),
    ]));
    let entries = [journal(), plugin("subject")];
    let all = granted(&entries, "subject", &["guarded/thing", "guarded/other"]);
    fixture.host.compose(&all).unwrap();
    fixture.settle();
    let lines = fixture.lines();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(
        lines.iter().all(|line| line.contains(NOT_DECLARED)),
        "{lines:?}"
    );
    for name in ["guarded/thing", "guarded/other"] {
        let contract = ContractKey::new(name, 1);
        assert!(fixture.host.provider(&contract, None).is_err());
    }
}

fn narrowed(contract: &str, dimension: &str, allowed: &str) -> Plugin {
    let mut entry = plugin("subject");
    let allowed = [allowed.to_owned()].into();
    let layer = Layer(BTreeMap::from([(dimension.to_owned(), allowed)]));
    entry.narrow.insert(contract.to_owned(), vec![layer]);
    entry
}

#[test]
fn a_narrowed_method_is_out_of_reach() {
    let body = "log:note('one') log:echo('two')";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), narrowed("test/journal", "methods", "note")]);
    assert_eq!(fixture.lines(), ["one"]);
    let why = diagnostic(&fixture, "subject").unwrap();
    assert!(why.contains("'echo'"), "{why}");
}

#[test_case("test/jurnal", "lines" ; "contract")]
#[test_case("test/journal", "line" ; "dimension")]
fn a_misspelled_narrowing_is_refused(contract: &str, dimension: &str) {
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(""))]));
    let entries = [journal(), narrowed(contract, dimension, "x")];
    let refused = fixture.host.compose(&plan(&entries)).unwrap_err();
    assert!(matches!(refused, ComposeError::Narrowing { .. }));
    assert!(refused.to_string().contains(NARROWING_UNKNOWN));
}

#[test]
fn a_handler_lives_as_long_as_its_owner() {
    let body = "log:watch(context.owner, {
        name = 'subject',
        seen = function(self, what) return log:echo('saw ' .. what) end,
    })";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), plugin("subject")]);
    let handlers = fixture.host.handlers(WATCHERS, &[]);
    assert_eq!(handlers[0].entry, "subject");
    let handle = |fixture: &Fixture, field: &str| {
        smol::block_on(fixture.host.handle(&handlers[0], field, &json!("you")))
    };
    assert_eq!(handle(&fixture, "seen"), Ok(Some(json!("saw you"))));
    assert_eq!(handle(&fixture, "heard"), Ok(None));
    fixture.compose(&[journal(), narrowed("test/journal", "lines", "a")]);
    assert!(
        fixture
            .host
            .handlers(WATCHERS, &[("lines", "b")])
            .is_empty()
    );
    assert_eq!(fixture.host.handlers(WATCHERS, &[("lines", "a")]).len(), 1);
    fixture.compose(&[journal()]);
    assert!(fixture.host.handlers(WATCHERS, &[]).is_empty());
    assert!(handle(&fixture, "seen").is_err());
}

#[test_case("{ receive = function() end }", None ; "one hook")]
#[test_case("{ note = 'x', send = function() end, receive = function() end }", None ; "both hooks and something else")]
#[test_case("setmetatable({}, { __index = { send = function() end } })", None ; "a hook from a metatable")]
#[test_case("{ send = function() end, recieve = function() end }", Some("a function 'recieve'") ; "a misspelled hook")]
#[test_case("{}", Some("no function") ; "no hook")]
#[test_case("{ send = 5 }", Some("'send' of the handler is no function") ; "a hook of another type")]
#[test_case("function() end", Some("not a table") ; "a bare function")]
fn a_handler_that_would_never_be_asked_is_refused(handler: &str, why: Option<&str>) {
    let body = format!("log:judge(context.owner, {handler})");
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(&body))]));
    fixture.compose(&[journal(), plugin("subject")]);
    let said = diagnostic(&fixture, "subject");
    match why {
        None => assert_eq!(said, None),
        Some(why) => assert!(said.unwrap().contains(why)),
    }
    let registered = fixture.host.handlers(JUDGES, &[]).len();
    assert_eq!(registered, usize::from(why.is_none()));
    assert_eq!(fixture.host.has_handler(JUDGES, "subject"), why.is_none());
}

const HOOKS_CONTRACT: &str = "
local plugin = require '@ukai-plugin'
export type Service = { read watch: (Service, owner: plugin.Owner, name: string) -> () }
return plugin.contract<<Service>> { name = 'test/hooks', version = 1 }
";
/// Registers for whoever asks.
const HOOKS: &str = "
local plugin = require '@ukai-plugin'
local journal = require '@test/journal'
return plugin.provider<<{}, unknown>> {
  name = 'subject', contract = require '@test/hooks-contract', requires = { journal },
  build = function(context)
    local log = context:require(journal)
    return {
      watch = function(self, owner, name)
        log:watch(owner, { name = name, seen = function() end })
      end,
    }
  end,
}
";
const HOOKED: &str = "
local plugin = require '@ukai-plugin'
local hooks = require '@test/hooks-contract'
return plugin.consumer<<{}>> {
  name = 'hooked', requires = { hooks },
  init = function(context) context:require(hooks):watch(context.owner, 'greets') end,
}
";

fn edit(fixture: &mut Fixture, entries: &[Plugin], sources: SourceTree) {
    fixture.host.reload(sources, |_| Ok(plan(entries))).unwrap();
    fixture.settle();
}

/// The plugin that registered it runs on with another source, and what it may do still holds.
#[test]
fn a_handler_for_another_owner_stays_that_of_the_entry_that_registered_it() {
    let tree = |hooks: &str, hooked: &str| {
        sources(&[
            ("@test/hooks-contract", HOOKS_CONTRACT),
            ("@test/subject", hooks),
            ("@test/hooked", hooked),
        ])
    };
    let mut fixture = Fixture::new(tree(HOOKS, HOOKED));
    let entries = [
        journal(),
        narrowed("test/journal", "lines", "a"),
        plugin("hooked"),
    ];
    fixture.compose(&entries);
    let edited = format!("{HOOKS}-- edited");
    edit(&mut fixture, &entries, tree(&edited, HOOKED));

    assert!(
        fixture
            .host
            .handlers(WATCHERS, &[("lines", "b")])
            .is_empty()
    );
    let handler = fixture.host.handlers(WATCHERS, &[]).remove(0);
    assert_eq!(handler.entry, "subject");
    assert!(fixture.host.handled(&handler, Some(NO_LUCK.to_owned())));
    assert_eq!(diagnostic(&fixture, "subject").as_deref(), Some(NO_LUCK));

    edit(
        &mut fixture,
        &entries,
        tree(&edited, &format!("{HOOKED}-- edited")),
    );
    assert_eq!(diagnostic(&fixture, "hooked"), None);
    assert_eq!(fixture.host.handlers(WATCHERS, &[]).len(), 1);
}

#[test]
fn a_name_moves_between_a_child_and_its_entry() {
    let watch = "log:watch(OWNER, { name = 'greets', seen = function() end })";
    let in_init = noting(&watch.replace("OWNER", "context.owner"));
    let in_child = noting(&format!(
        "context:child(plugin.consumer {{ name = 'inner', requires = {{ journal }}, init = function(inner)
           local log = inner:require(journal)
           {}
         end }})",
        watch.replace("OWNER", "inner.owner")
    ));
    let entries = [journal(), plugin("subject")];
    let mut fixture = Fixture::new(sources(&[("@test/subject", &in_child)]));
    fixture.compose(&entries);
    for source in [&in_init, &in_child] {
        edit(
            &mut fixture,
            &entries,
            sources(&[("@test/subject", source)]),
        );
        assert_eq!(diagnostic(&fixture, "subject"), None);
        assert_eq!(fixture.host.handlers(WATCHERS, &[]).len(), 1);
    }
}

/// It may be a whole entry, a child, or a new source that could not take over.
#[test_case("BODY" ; "its_entry")]
#[test_case("context:child(plugin.define { name = 'inner', init = function(context) BODY end })" ; "a_child")]
fn whoever_lost_a_name_starts_once_it_is_free(place: &str) {
    let watch = "log:watch(context.owner, { name = 'greets', seen = function() end })";
    let subject = noting(&place.replace("BODY", watch));
    let first = noting(watch).replace("'subject'", "'first'");
    let mut fixture = Fixture::new(sources(&[
        ("@test/subject", &subject),
        ("@test/first", &first),
    ]));
    fixture.compose(&[journal(), plugin("first")]);
    let both = [journal(), plugin("first"), plugin("subject")];
    fixture.compose(&both);
    let why = diagnostic(&fixture, "subject").unwrap();
    assert!(why.contains("is registered already"), "{why}");

    fixture.compose(&[journal(), plugin("subject")]);

    assert_eq!(diagnostic(&fixture, "subject"), None);
    let handlers = fixture.host.handlers(WATCHERS, &[]);
    assert_eq!(handlers.len(), 1);
    assert!(handlers[0].entry.starts_with("subject"));
}

#[test]
fn a_new_source_that_lost_a_name_takes_over_once_it_is_free() {
    let watch = "log:watch(context.owner, { name = 'greets', seen = function() end })";
    let first = noting(watch).replace("'subject'", "'first'");
    let tree = |subject: &str| sources(&[("@test/subject", subject), ("@test/first", &first)]);
    let mut fixture = Fixture::new(tree(&noting("log:note('older')")));
    let both = [journal(), plugin("first"), plugin("subject")];
    fixture.compose(&both);
    edit(&mut fixture, &both, tree(&noting(watch)));
    let why = diagnostic(&fixture, "subject").unwrap();
    assert!(why.contains("previous source still runs"), "{why}");

    fixture.compose(&[journal(), plugin("subject")]);

    assert_eq!(diagnostic(&fixture, "subject"), None);
    assert_eq!(fixture.host.handlers(WATCHERS, &[])[0].entry, "subject");
}

/// What it failed on may have been outside of the composition.
#[test]
fn an_entry_that_failed_is_tried_again_on_request() {
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting("log:note('here')"))]));
    let narrow = |allowed: &str| narrowed("test/journal", "lines", allowed);
    fixture.compose(&[journal(), narrow("elsewhere")]);
    assert!(diagnostic(&fixture, "subject").is_some());
    fixture.compose(&[journal(), narrow("here")]);
    assert!(fixture.lines().is_empty());

    fixture.host.retry_failed().unwrap();
    fixture.settle();

    assert_eq!(fixture.lines(), ["here"]);
    assert_eq!(diagnostic(&fixture, "subject"), None);
    fixture.host.retry_failed().unwrap();
    fixture.settle();
    assert!(fixture.lines().is_empty(), "what runs is left alone");
}

/// A run learns from its call alone who it is, what it may do, and that nobody needs it any more.
#[test]
fn a_handler_gets_the_call_that_it_runs_in() {
    let body = "log:watch(context.owner, {
        name = 'subject',
        seen = function(self, what, call)
            local early = call:cancelled()
            local told = if what == 'wait' then log:wait() else nil
            return {
                task = call.task, early = early, late = call:cancelled(), told = told,
                hello = call:permits(journal, 'lines', 'hello'),
                bye = call:permits(journal, 'lines', 'bye'),
                greeter = call:permits(require '@test/greeter', 'methods', 'greet'),
            }
        end,
    })";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), narrowed("test/journal", "lines", "hello")]);
    let handler = fixture.host.handlers(WATCHERS, &[]).remove(0);
    let started = |what: &str| {
        let mut run = fixture.host.handle(&handler, "seen", &json!(what));
        let done = smol::block_on(smol::future::poll_once(&mut run));
        (run, done)
    };
    let first = started("one").1.unwrap().unwrap().unwrap();
    let second = started("two").1.unwrap().unwrap().unwrap();
    assert_ne!(first["task"], second["task"]);
    for (key, expected) in [
        ("hello", true),
        ("bye", false),
        ("greeter", false),
        ("late", false),
    ] {
        assert_eq!(first[key], expected, "{key}");
    }
    let (waits, done) = started("wait");
    assert!(done.is_none());

    fixture.compose(&[journal()]);

    let told = smol::block_on(waits).unwrap().unwrap();
    for (key, expected) in [("early", false), ("told", true), ("late", true)] {
        assert_eq!(told[key], expected, "{key}");
    }
}

#[test]
fn a_resource_is_let_go_with_its_owner() {
    let body = "
        local kept, effect = context:resource(context.owner, function()
            log:note('open one')
            return 'one', function() log:note('close one') end
        end)
        log:note('has ' .. kept)
        effect:dispose()
        context:resource(context.owner, function()
            return 'two', function() log:note('close two') end
        end)";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture.compose(&[journal(), plugin("subject")]);
    assert_eq!(fixture.lines(), ["open one", "has one", "close one"]);
    fixture.compose(&[journal()]);
    assert_eq!(fixture.lines(), ["close two"]);
}

#[test]
fn a_file_that_returns_data_can_do_nothing_else() {
    let fixture = Fixture::new(sources(&[]));
    let data = fixture
        .host
        .evaluate("@config/ukai", "return { a = { 1 } }");
    assert_eq!(data, Ok(json!({ "a": [1] })));
    for reaching in [
        "os.execute('true')",
        "io.open('x')",
        "require '@ukai-native'",
    ] {
        let source = format!("local _ = {reaching} return {{}}");
        assert!(fixture.host.evaluate("@config/ukai", &source).is_err());
    }
    assert!(
        fixture
            .host
            .evaluate("@config/ukai", "while true do end")
            .is_err()
    );
}

const LIMITS: &str = "
local schema = require '@ukai-schema'
local settings = schema.object {
  above = schema.default(schema.number, 5),
  names = schema.optional(schema.array(schema.string)),
}
";

#[test_case("{}", Ok("5") ; "completed")]
#[test_case("{ above = 7, names = { 'a' } }", Ok("7") ; "given")]
#[test_case("{ above = 'x' }", Err("above is a number") ; "wrong_type")]
#[test_case("{ names = { 1 } }", Err("names.1 is a string") ; "wrong_item")]
#[test_case("{ abov = 1 }", Err("no setting abov") ; "misspelled")]
fn a_schema_checks_settings(given: &str, expected: Result<&str, &str>) {
    let fixture = Fixture::new(sources(&[]));
    let source = format!("{LIMITS} return tostring(settings.parse({given}).above)");
    match (fixture.host.evaluate("@config/x", &source), expected) {
        (Ok(above), Ok(expected)) => assert_eq!(above, json!(expected)),
        (Err(error), Err(expected)) => assert!(error.contains(expected), "{error}"),
        (parsed, _) => panic!("{parsed:?}"),
    }
}

#[test]
fn the_checker_knows_what_a_schema_describes() {
    let good = format!(
        "--!strict\n{LIMITS} local above: number = settings.parse({{}}).above return above"
    );
    let errors = type_errors("@test/good", &[("@test/good", &good)]);
    assert!(errors.is_empty(), "{errors:#?}");
    let bad = good.replace("above: number", "above: string");
    assert!(!type_errors("@test/bad", &[("@test/bad", &bad)]).is_empty());
}
