//! The bundled plugins and the contracts, and compositions as users write them.

use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    time::{Duration, Instant},
};

use cordis_runtime::{EntryStatus, LifecycleState, Limits};
use tempfile::TempDir;
use test_case::test_case;
use ukai_lua::{Host, NOT_GRANTED, Options, Package, host_modules};
use ukai_plugins::{
    BUNDLED, COMPOSITION_FILE, GRANTS_IN_INCLUDE, GUARD, MAKIMA_LAUNCHER, PLUGIN_DIR, PROTECTED,
    Sources, allowed_launchers, bundled, check,
    contracts::{Version, all},
    fail_safe, outline, recompose,
};

const CONTRACTS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/luau/contracts");
const DRIFT: &str = "run `just gen-contracts`";
const LIMIT: Duration = Duration::from_secs(5);
const AUDIT: &str = "--!strict
local plugin = require '@ukai-plugin'
local threads = require '@ukai-contracts/threads'
return plugin.consumer<<unknown>> {
  name = 'audit', requires = { threads }, init = function() end,
}
";
const QUIET: &str = "--!strict
local plugin = require '@ukai-plugin'
return plugin.consumer<<unknown>> { name = 'quiet', init = function() end }
";

struct Config {
    dir: TempDir,
    host: Host,
}

impl Config {
    fn new(files: &[(&str, &str)]) -> Self {
        let options = Options {
            limits: Limits {
                load: LIMIT,
                drain: LIMIT,
            },
            lua_slice: Duration::from_secs(1),
            memory_limit: 64 << 20,
            guard: GUARD,
        };
        let config = Self {
            dir: tempfile::tempdir().unwrap(),
            host: Host::new(options, BTreeMap::new(), outline()).unwrap(),
        };
        for (path, text) in files {
            config.write(path, text);
        }
        config
    }

    fn write(&self, path: &str, text: &str) {
        let path = self.dir.path().join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    fn compose(&mut self) -> Result<(), String> {
        let sources = Sources::read(self.dir.path()).unwrap();
        let read = &mut |path: &Path| Ok(fs::read_to_string(path).ok());
        recompose(&mut self.host, self.dir.path(), &sources, read)
            .map_err(|error| error.to_string())?;
        self.host.settle(Instant::now()).unwrap();
        Ok(())
    }

    fn entry(&self, path: &str) -> EntryStatus<Package> {
        let mut entries = self.host.entries().into_iter();
        entries.find(|entry| entry.path == path).unwrap()
    }

    fn is_active(&self, path: &str) -> bool {
        self.entry(path).state == Some(LifecycleState::Active)
    }
}

/// `lint` of the plan, together with the next one.
#[test]
fn the_generated_contracts_are_up_to_date() {
    let mut files: Vec<String> = fs::read_dir(CONTRACTS_DIR)
        .unwrap()
        .map(|file| file.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    let contracts = all();
    let mut expected: Vec<String> = contracts
        .iter()
        .map(|contract| format!("{}.luau", contract.name))
        .collect();
    expected.sort();
    assert_eq!(files, expected, "{DRIFT}");
    for contract in contracts {
        let path = Path::new(CONTRACTS_DIR).join(format!("{}.luau", contract.name));
        let text = fs::read_to_string(path).unwrap();
        assert_eq!(text, contract.render(), "{DRIFT}");
    }
}

#[test]
fn everything_bundled_is_strict_and_has_no_type_errors() {
    let sources = Sources {
        tree: bundled(),
        ..Sources::default()
    };
    let shipped: Vec<(String, String)> = bundled().into_iter().chain(host_modules()).collect();
    for (name, text) in &shipped {
        assert!(text.starts_with("--!strict\n"), "{name}");
    }
    let roots: Vec<&str> = shipped.iter().map(|(name, _)| name.as_str()).collect();
    let report = check(&sources, &roots, &BTreeMap::new()).unwrap();
    assert!(report.problems.is_empty(), "{:#?}", report.problems);
    assert_eq!(report.checked, shipped.len());
}

#[test]
fn the_default_composition_runs() {
    let mut config = Config::new(&[]);
    config.compose().unwrap();
    for name in ["workers", "spawner", "routing"] {
        assert!(config.is_active(name), "{:?}", config.entry(name));
    }
    assert_eq!(allowed_launchers(&config.host), [MAKIMA_LAUNCHER]);
}

#[test]
fn a_composition_that_never_ran_permits_nothing() {
    let mut config = Config::new(&[]);
    let plan = fail_safe("why");
    config.host.reload(bundled(), |_| Ok(plan)).unwrap();
    config.host.settle(Instant::now()).unwrap();
    for name in ["spawner", "transfer-policy"] {
        let entry = config.entry(name);
        assert_eq!(
            (entry.state, entry.diagnostic.as_deref()),
            (None, Some("why"))
        );
    }
    assert!(config.is_active("routing"));
}

/// Uses every field that the facade declares, so the types there cannot drift from what Rust reads.
const EVERYTHING: &str = "--!strict
local plugin = require '@ukai-plugin'
return plugin.compose {
  add = {
    { id = 'audit', package = 'audit', config = {}, narrow = { ['ukai/threads'] = { methods = { 'list' } } } },
    { id = 'group', entries = { { id = 'quiet', package = 'quiet', disabled = true } }, projects = { 'prj_1' },
      isolate = { 'ukai/spawner' } },
    { id = 'more', include = 'more/work.luau', isolate = { ['ukai/spawner'] = 'pool' } },
  },
  enable = { 'group/quiet' },
  disable = { 'notifications' },
  configure = { workers = { allowed_launchers = { 'bwrap', 'makima' } } },
  replace = { routing = { package = 'v1.2/quiet', config = {} }, ['transfer-policy'] = 'quiet' },
  narrow = { ['more/audit'] = { ['ukai/threads'] = { projects = { 'prj_1' } } } },
  grants = { audit = { 'ukai/threads' }, ['more/audit'] = { 'ukai/threads' } },
}
";
const INCLUDED: &str = "--!strict
local plugin = require '@ukai-plugin'
return plugin.entries { { id = 'audit', package = 'audit' } }
";

#[test]
fn a_composition_can_say_everything_that_its_types_allow() {
    let mut config = Config::new(&[
        (COMPOSITION_FILE, EVERYTHING),
        ("more/work.luau", INCLUDED),
        ("plugins/audit.luau", AUDIT),
        ("plugins/quiet.luau", QUIET),
        ("plugins/v1.2/quiet.luau", QUIET),
    ]);
    config.compose().unwrap();
    for path in ["group/quiet", "routing"] {
        assert!(config.is_active(path), "{:?}", config.entry(path));
    }
    assert_eq!(config.entry("notifications").state, None);
    assert_eq!(config.entry("notifications").diagnostic, None);
    assert_eq!(allowed_launchers(&config.host), ["bwrap", MAKIMA_LAUNCHER]);
    for path in ["audit", "more/audit"] {
        assert!(config.is_active(path), "{:?}", config.entry(path));
    }
    let sources = Sources::read(config.dir.path()).unwrap();
    let files = [
        (
            config.dir.path().join(COMPOSITION_FILE),
            EVERYTHING.to_owned(),
        ),
        (
            config.dir.path().join("more/work.luau"),
            INCLUDED.to_owned(),
        ),
    ];
    let roots: Vec<&str> = sources.files.keys().map(String::as_str).collect();
    let report = check(&sources, &roots, &files.into()).unwrap();
    assert!(report.problems.is_empty(), "{:#?}", report.problems);
    assert_eq!(report.checked, 5);
}

/// Settings for a plugin of the user and for a bundled one, by the schema that each has.
#[test_case("{ depth = 2 }", "{}", None ; "right")]
#[test_case("{}", "{}", Some("depth is a number") ; "left_out")]
#[test_case("{ depth = 'x' }", "{}", Some("depth is a number") ; "wrong_type")]
#[test_case("{ depth = 2 }", "{ confirm_above = 5 }", Some("no setting confirm_above") ; "misspelled")]
fn settings_are_checked_where_they_are_written(user: &str, bundled: &str, why: Option<&str>) {
    const DEEP: &str = "--!strict
local plugin = require '@ukai-plugin'
local schema = require '@ukai-schema'
local settings = schema.object { depth = schema.number, name = schema.default(schema.string, 'x') }
return plugin.consumer<<schema.Output<typeof(settings)>>> {
  name = 'deep', schema = settings, init = function() end,
}
";
    let text = format!(
        "--!strict
local plugin = require '@ukai-plugin'
return plugin.compose {{
  add = {{ {{ id = 'deep', package = 'deep' }} }},
  configure = {{
    deep = plugin.configure(require '@user/deep') {user},
    ['transfer-policy'] = plugin.configure(require '@ukai/transfer-policy') {bundled},
  }},
}}
"
    );
    let mut config = Config::new(&[("plugins/deep.luau", DEEP), (COMPOSITION_FILE, &text)]);
    let composed = config.compose();
    let sources = Sources::read(config.dir.path()).unwrap();
    let files = [(config.dir.path().join(COMPOSITION_FILE), text)];
    let types = check(&sources, &[], &files.into()).unwrap().problems;
    match why {
        None => {
            composed.unwrap();
            assert!(config.is_active("deep"));
            assert!(types.is_empty(), "{types:#?}");
        }
        Some(why) => {
            let error = composed.unwrap_err();
            assert!(error.contains(why), "{error}");
            // A table may have more fields than its type for all that the checker knows.
            assert_eq!(types.is_empty(), why.contains("no setting"), "{types:#?}");
        }
    }
}

#[test]
fn the_checker_names_the_file_of_a_type_error() {
    let broken = QUIET.replace("name = 'quiet'", "name = 5");
    let config = Config::new(&[("plugins/deep/quiet.luau", &broken)]);
    let sources = Sources::read(config.dir.path()).unwrap();
    let report = check(&sources, &["@user/deep/quiet"], &BTreeMap::new()).unwrap();
    let path = config.dir.path().join(PLUGIN_DIR).join("deep/quiet.luau");
    let place = format!("{}:3:", path.display());
    assert!(report.problems[0].starts_with(&place), "{report:?}");
}

#[test]
fn an_entry_of_the_user_needs_a_grant() {
    let add = "return { add = { { id = 'audit', package = 'audit' } }";
    let mut config = Config::new(&[
        ("plugins/audit.luau", AUDIT),
        (COMPOSITION_FILE, &format!("{add} }}")),
    ]);
    config.compose().unwrap();
    let audit = config.entry("audit");
    assert_eq!(audit.state, None);
    assert!(audit.diagnostic.unwrap().contains(NOT_GRANTED));
    config.write(
        COMPOSITION_FILE,
        &format!("{add}, grants = {{ audit = {{ 'ukai/threads' }} }} }}"),
    );
    config.compose().unwrap();
    assert!(config.is_active("audit"));
}

#[test_case("return { disable = { 'workers' } }", PROTECTED ; "a_daemon_entry_disabled")]
#[test_case("return { replace = { threads = 'quiet' } }", PROTECTED ; "a_daemon_entry_replaced")]
#[test_case("return { replace = { spawner = 'nothing' } }", "no plugin 'nothing'" ; "unknown_package")]
#[test_case("return { replace = { spawner = 'spawner' } }", "no plugin 'spawner' in your plugin folder" ; "a_missing_spawner_named_like_the_one_of_ukai")]
#[test_case("return { replace = { ['transfer-policy'] = 'transfer-policy' } }", "write '@ukai/transfer-policy'" ; "a_missing_policy_named_like_the_one_of_ukai")]
#[test_case("return { add = { { id = 'x', isolate = { 'ukai/spawner' }, entries = { { id = 'y', package = 'spawner' } } } } }", "write '@ukai/spawner'" ; "a_missing_spawner_in_a_group")]
#[test_case("return { replace = { routing = { package = 'quiet', confg = {} } } }", "nothing else" ; "misspelled_in_a_replacement")]
#[test_case("return { disable = { 'nothing' } }", "no entry 'nothing'" ; "unknown_entry")]
#[test_case("return { grants = { nothing = { 'ukai/threads' } } }", "names no entry" ; "a_grant_for_nobody")]
#[test_case("return { grant = {} }", "unknown field" ; "misspelled_field")]
#[test_case("return { configure = { workers = { launchers = {} } } }", "unknown field" ; "misspelled_setting")]
#[test_case("return { configure = { threads = { x = 1 } } }", "no setting x" ; "a_setting_nobody_has")]
#[test_case("return { add = { { id = 'x', include = 'bad.luau' } } }", GRANTS_IN_INCLUDE ; "grants_in_an_include")]
#[test_case("return { add = { { id = 'x', include = 'gone.luau' } } }", "no such file" ; "missing_include")]
#[test_case("return { add = { { id = 'x', include = 'a.luau' } } }", "cycle" ; "includes_in_a_circle")]
#[test_case("return { add = { { id = 'x', projects = { 'prj_1' }, entries = {} }, { id = 'y', projects = { 'prj_1' }, entries = {} } } }", "groups 'x' and 'y' both select project 'prj_1'" ; "a_project_selected_twice")]
#[test_case("return { add = { { id = 'x', projects = { 'prj_1', 'infra' }, entries = {} } } }", "not 'infra'" ; "a_project_by_its_name")]
#[test_case("return {", COMPOSITION_FILE ; "syntax_error")]
fn a_wrong_composition_changes_nothing(text: &str, why: &str) {
    let mut config = Config::new(&[
        ("plugins/quiet.luau", QUIET),
        ("bad.luau", "return { grants = {} , x = 1 }"),
        ("a.luau", "return { { id = 'b', include = './b.luau' } }"),
        ("b.luau", "return { { id = 'a', include = '../a.luau' } }"),
    ]);
    // `b.luau` names its neighbour in a way of its own.
    let folder = config
        .dir
        .path()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    config.write(
        "b.luau",
        &format!("return {{ {{ id = 'a', include = '../{folder}/a.luau' }} }}"),
    );
    config.compose().unwrap();
    let before = config.host.entries();
    config.host.take_events();
    config.write(COMPOSITION_FILE, text);
    let error = config.compose().unwrap_err();
    assert!(error.contains(why), "{error}");
    config.host.settle(Instant::now()).unwrap();
    assert_eq!(config.host.entries(), before);
    assert!(config.host.take_events().is_empty());
}

#[test_case("spawner")]
#[test_case("transfer-policy")]
fn what_ukai_brings_has_a_name_of_its_own(entry: &str) {
    let mut config = Config::new(&[]);
    config.compose().unwrap();
    let before = config.host.entries();
    let text = format!("return {{ replace = {{ ['{entry}'] = '{BUNDLED}{entry}' }} }}");
    config.write(COMPOSITION_FILE, &text);
    config.compose().unwrap();
    assert_eq!(config.host.entries(), before);
}

#[test_case((1, 0), (1, 7), true ; "a_newer_minor")]
#[test_case((1, 7), (1, 0), true ; "an_older_minor")]
#[test_case((1, 0), (2, 0), false ; "another_major")]
fn versions_of_a_contract_work_together(ours: (u32, u32), theirs: (u32, u32), works: bool) {
    let version = |(major, minor)| Version { major, minor };
    assert_eq!(version(ours).works_with(version(theirs)), works);
}

const GUIDE: &str = include_str!("../../site/docs/content/ukai-plugins/_index.md");

/// Everything in the guide that calls itself strict is a file that a user may copy.
#[test]
fn the_examples_of_the_guide_have_no_type_errors() {
    let examples: Vec<&str> = GUIDE
        .split("```luau\n")
        .skip(1)
        .map(|rest| rest.split("```").next().unwrap())
        .filter(|example| example.starts_with("--!strict"))
        .collect();
    assert!(examples.len() >= 5);
    let files = examples.iter().enumerate();
    let files =
        files.map(|(index, text)| (format!("/guide/{index}.luau").into(), (*text).to_owned()));
    let mut sources = Sources {
        tree: bundled(),
        ..Sources::default()
    };
    // One of them requires a plugin that another one is.
    let plugins = examples.iter().filter(|text| !text.contains("compose"));
    sources.tree.extend(plugins.map(|text| {
        let name = text.split("  name = '").nth(1).unwrap();
        let name = name.split('\'').next().unwrap();
        (format!("@user/{name}"), (*text).to_owned())
    }));
    let report = check(&sources, &[], &files.collect()).unwrap();
    assert!(report.problems.is_empty(), "{:#?}", report.problems);
}
