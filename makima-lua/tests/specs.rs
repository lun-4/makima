use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use include_dir::{Dir, DirEntry, File};
use makima_agent::tools::ToolRegistry;
use makima_lua::{Bundle, PluginHost};

const PLUGINS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../plugins");
const TESTS_DIR: &str = "tests";
const PLUGIN_SPEC_STEM: &str = "spec";
const PLUGIN_INIT: &str = "init.lua";
const LUA_EXTENSION: &str = "lua";
const LOAD_PLUGIN_CALL: &str = "load_plugin(";
/// Raises the cases that failed. A spec that forgets to would always pass.
const REPORT_CALL: &str = r#"require("makima.test_helpers").report()"#;

/// Every top-level `plugins/<plugin>/tests/*.lua` is a spec; support modules
/// that specs `require` live in subdirectories. A spec that calls
/// `load_plugin()` gets its plugin's `init.lua` wrapped in that function.
struct Spec {
    name: String,
    path: PathBuf,
    plugin_init: PathBuf,
}

fn spec_name(plugin: &str, stem: &str) -> String {
    if stem == PLUGIN_SPEC_STEM {
        plugin.to_owned()
    } else {
        format!("{plugin}_{stem}")
    }
}

fn sorted_entries(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut paths: Vec<PathBuf> = entries
        .map(|entry| entry.expect("read plugins dir entry").path())
        .collect();
    paths.sort();
    paths
}

/// Specs run on the plugins as they are on disk, `tests/` included: the
/// shipped bundle leaves out the support modules specs `require`, like
/// `tests.support.helpers`.
fn disk_bundle() -> Bundle {
    let root = Path::new(PLUGINS_DIR);
    Bundle::new(Box::leak(Box::new(Dir::new("", disk_entries(root, root)))))
}

fn disk_entries(root: &Path, dir: &Path) -> &'static [DirEntry<'static>] {
    let entries = sorted_entries(dir)
        .into_iter()
        .map(|path| {
            let rel = path
                .strip_prefix(root)
                .expect("entry under plugins dir")
                .components()
                .map(|component| component.as_os_str().to_str().expect("utf-8 plugin path"))
                .collect::<Vec<_>>()
                .join("/")
                .leak();
            if path.is_dir() {
                DirEntry::Dir(Dir::new(rel, disk_entries(root, &path)))
            } else {
                let contents = fs::read(&path).expect("read plugin file");
                DirEntry::File(File::new(rel, contents.leak()))
            }
        })
        .collect();
    Vec::leak(entries)
}

fn discover_specs() -> Vec<Spec> {
    let mut specs = Vec::new();
    for plugin_dir in sorted_entries(Path::new(PLUGINS_DIR)) {
        let plugin = plugin_dir
            .file_name()
            .and_then(|name| name.to_str())
            .expect("utf-8 plugin dir name")
            .to_owned();
        for path in sorted_entries(&plugin_dir.join(TESTS_DIR)) {
            if !path.is_file()
                || path.extension().and_then(|ext| ext.to_str()) != Some(LUA_EXTENSION)
            {
                continue;
            }
            let stem = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .expect("utf-8 spec name");
            specs.push(Spec {
                name: spec_name(&plugin, stem),
                path,
                plugin_init: plugin_dir.join(PLUGIN_INIT),
            });
        }
    }
    specs
}

fn run_spec(bundle: Bundle, spec: &Spec) -> Result<(), String> {
    let read =
        |path: &Path| fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()));
    let mut source = read(&spec.path)?;
    if source.contains(LOAD_PLUGIN_CALL) {
        let init = read(&spec.plugin_init)?;
        source = format!("local function load_plugin()\n{init}\nend\n{source}");
    }
    source = format!("{source}\n{REPORT_CALL}\n");
    let host = PluginHost::new(bundle, Arc::new(ToolRegistry::new())).map_err(|e| e.to_string())?;
    host.load_source(&format!("{}_spec", spec.name), &source)
        .map_err(|e| e.to_string())
}

#[test]
fn a_failed_case_fails_a_spec_that_does_not_report() {
    const FAILURE: &str = "the case failed";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spec.lua");
    let source = format!(
        r#"require("makima.test_helpers").case("fails", function() error("{FAILURE}") end)"#
    );
    fs::write(&path, source).unwrap();
    let spec = Spec {
        name: "silent".to_owned(),
        plugin_init: path.clone(),
        path,
    };
    let error = run_spec(disk_bundle(), &spec).unwrap_err();
    assert!(error.contains(FAILURE), "{error}");
}

#[test]
fn plugin_specs_pass() {
    let specs = discover_specs();
    let bundle = disk_bundle();
    assert!(!specs.is_empty(), "no Lua specs found under {PLUGINS_DIR}");
    let failures: Vec<String> = specs
        .iter()
        .filter_map(|spec| {
            run_spec(bundle, spec)
                .err()
                .map(|e| format!("{} spec failed ({}):\n{e}", spec.name, spec.path.display()))
        })
        .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}
