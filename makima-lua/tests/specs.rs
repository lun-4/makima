use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use makima_agent::tools::ToolRegistry;
use makima_lua::PluginHost;

const PLUGINS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../plugins");
const TESTS_DIR: &str = "tests";
const PLUGIN_SPEC_STEM: &str = "spec";
const PLUGIN_INIT: &str = "init.lua";
const LUA_EXTENSION: &str = "lua";
const LOAD_PLUGIN_CALL: &str = "load_plugin(";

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

fn run_spec(spec: &Spec) -> Result<(), String> {
    let read =
        |path: &Path| fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()));
    let mut source = read(&spec.path)?;
    if source.contains(LOAD_PLUGIN_CALL) {
        let init = read(&spec.plugin_init)?;
        source = format!("local function load_plugin()\n{init}\nend\n{source}");
    }
    let host = PluginHost::new(Arc::new(ToolRegistry::new())).map_err(|e| e.to_string())?;
    host.load_source(&format!("{}_spec", spec.name), &source)
        .map_err(|e| e.to_string())
}

#[test]
fn plugin_specs_pass() {
    let specs = discover_specs();
    assert!(!specs.is_empty(), "no Lua specs found under {PLUGINS_DIR}");
    let failures: Vec<String> = specs
        .iter()
        .filter_map(|spec| {
            run_spec(spec)
                .err()
                .map(|e| format!("{} spec failed ({}):\n{e}", spec.name, spec.path.display()))
        })
        .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}
