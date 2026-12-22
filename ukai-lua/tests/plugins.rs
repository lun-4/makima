//! Real plugins on a real host: Luau in, behaviour out.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use cordis_runtime::{ContractKey, Entry, Event, Layer, Limits};
use luau_check::{Definitions, Diagnostic, ModuleResolver, check};
use mlua::MultiValue;
use serde_json::{Value, json};
use test_case::test_case;
use ukai_lua::{
    CallError, FACADE, FACADE_SOURCE, Host, NATIVE, NATIVE_TYPES, NativeEntry, NativeMethod,
    Options, Package, SourceTree, resolve,
};

type Plugin = Entry<Package, Value>;

const GREETER: &str = "
local plugin = require '@ukai-plugin'
export type Service = { read greet: (Service, name: string) -> string }
return plugin.contract<<Service>> { name = 'test/greeter', version = 1 }
";
const JOURNAL: &str = "
local plugin = require '@ukai-plugin'
export type Service = { read note: (Service, line: string) -> () }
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
        let journal = Arc::new(Mutex::new(Vec::new()));
        let lines = Arc::clone(&journal);
        let note: NativeMethod = Arc::new(move |lua, caller, arguments| {
            let line: String = lua.unpack_multi(arguments)?;
            if !caller.narrowing.permits("lines", |allowed| allowed == line) {
                return Err(mlua::Error::runtime(format!("'{line}' is not granted")));
            }
            lines.lock().unwrap().push(line);
            Ok(MultiValue::new())
        });
        let natives = BTreeMap::from([(
            "journal".to_owned(),
            NativeEntry {
                contract: ContractKey::new("test/journal", 1),
                methods: BTreeMap::from([("note".to_owned(), note)]),
            },
        )]);
        let options = Options {
            limits: Limits {
                load: Duration::from_secs(5),
                drain: Duration::from_secs(5),
            },
            lua_slice: Duration::from_millis(200),
            memory_limit: 64 * 1024 * 1024,
        };
        Self {
            host: Host::new(options, sources, natives).unwrap(),
            journal,
            now: Instant::now(),
        }
    }

    fn compose(&mut self, entries: &[Plugin]) {
        self.host.compose(entries).unwrap();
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
    fixture.host.reload(changed, &entries).unwrap();
    fixture.settle();
    assert_eq!(fixture.greet("test/relay").unwrap(), "hey luna");
    let active = |entry: &str| Event::Active {
        entry: entry.to_owned(),
    };
    let events = fixture.host.take_events();
    assert!(events.contains(&active("loud")) && !events.contains(&active("relay")));

    let broken = sources(&[("@test/words", "return {")]);
    assert!(fixture.host.reload(broken, &entries).is_err());
    fixture.settle();
    assert_eq!(fixture.greet("test/relay").unwrap(), "hey luna");
    assert!(fixture.host.take_events().is_empty());
    fixture.compose(&entries);
    assert!(fixture.host.take_events().is_empty());
    fixture.compose(&[plugin("relay"), plugin("again")]);
    assert_eq!(fixture.greet("test/relay").unwrap(), "hey luna");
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
        .compose(&[plugin("late"), plugin("relay")])
        .unwrap();
    fixture.host.settle(fixture.now).unwrap();
    assert!(matches!(
        fixture.greet("test/relay"),
        Err(CallError::Unserved(_))
    ));
    fixture.settle();
    assert_eq!(fixture.greet("test/relay").unwrap(), "late luna");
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
            Layer(BTreeMap::from([("lines".to_owned(), allowed)])),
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
    fixture.host.compose(&[plugin("ok")]).unwrap();
}

#[test_case("require '@ukai-native'", "cannot require" ; "host_functions")]
#[test_case("require '../../etc/passwd'", "cannot require" ; "a_path_above_the_root")]
#[test_case("os.execute('true')", "nil value" ; "processes")]
#[test_case("string.format = nil", "readonly" ; "shared_globals")]
#[test_case("leaked = 1", "readonly" ; "globals_of_its_own")]
fn a_plugin_cannot_reach(line: &str, reason: &str) {
    let mut fixture = Fixture::new(sources(&[("@test/bad", &reaching(line))]));
    let error = fixture.host.compose(&[plugin("bad")]).unwrap_err();
    assert!(error.to_string().contains(reason), "{error}");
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
fn a_task_ends_with_its_activation() {
    let body = "context:spawn(function() while true do coroutine.yield() end end)";
    let mut fixture = Fixture::new(sources(&[("@test/subject", &noting(body))]));
    fixture
        .host
        .compose(&[journal(), plugin("subject")])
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
    tree.insert(FACADE.to_owned(), FACADE_SOURCE.to_owned());
    tree.insert(NATIVE.to_owned(), NATIVE_TYPES.to_owned());
    let definitions: &[Definitions<'_>] = &[];
    check(&[root], definitions, &Sources(tree)).unwrap()
}

#[test_case(FACADE)]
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
