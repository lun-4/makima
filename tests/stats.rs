//! `makima stats` as a process: what it does with the user's `init.lua` and
//! `providers.toml`, which it only needs for prices.
//!
//! Unix only: the isolated environment points `HOME` and the XDG dirs at a
//! temp dir, which is not how Windows finds its config.
#![cfg(unix)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use makima_domain::id::MakimaId;
use makima_storage::sessions::{encode_records, journal_records};
use makima_storage::store::{CwdKey, NewSession, SqliteStore, Store};
use serde_json::json;
use tempfile::TempDir;
use test_case::test_case;

const CWD: &str = "/work";
const RECORDED: &str = "recorded";
const UNPRICED: &str = "unpriced";
const INIT_LUA: &str = "init.lua";
const PROVIDERS_TOML: &str = "providers.toml";
const BROKEN_LUA: &str = "error('broken init')";
const BROKEN_TOML: &str = "[acme";
const PRICES_WARNING: &str = "warning: cannot load prices, so no cost is estimated: ";

fn config_dir(home: &Path) -> PathBuf {
    home.join(".config/makima")
}

/// A home whose one session used a model with a recorded cost and one
/// without, and which has {content} as the config file {name}.
fn home(name: &str, content: &str) -> TempDir {
    let home = tempfile::tempdir().unwrap();
    fs::create_dir_all(config_dir(home.path())).unwrap();
    fs::write(config_dir(home.path()).join(name), content).unwrap();

    let id = MakimaId::generate();
    let store = SqliteStore::open(&home.path().join(".local/state/makima")).unwrap();
    let lease = store.claim(&id.to_string(), 1, None).unwrap().unwrap();
    let model = json!({"provider": "acme", "id": RECORDED});
    let records = [
        json!({"t": "header", "v": 4, "id": id, "model": model, "cwd": CWD, "created_at": 1}),
        json!({"t": "usage", "token_usage": {}, "usage_by_model": [
            {"provider": "acme", "id": RECORDED, "input": 10, "cost": 1.5},
            {"provider": "acme", "id": UNPRICED, "input": 20},
        ]}),
        json!({"t": "msg", "id": id, "agent": id, "d": {"role": "assistant"}}),
    ];
    let head = NewSession {
        id: id.to_string(),
        cwd: CwdKey::new(CWD),
        parent_id: None,
        model: "{}".to_owned(),
        log_version: 4,
        created_at: 1,
    };
    let records = journal_records(&encode_records(&records).unwrap()).unwrap();
    store.publish_session(&lease, head, 0, records).unwrap();
    home
}

fn stats(home: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_makima"))
        .arg("stats")
        .args(args)
        .current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env("XDG_STATE_HOME", home.join(".local/state"))
        .env("XDG_DATA_HOME", home.join(".local/share"))
        .env("XDG_CACHE_HOME", home.join(".cache"))
        .output()
        .unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[test_case(INIT_LUA, BROKEN_LUA ; "broken_init_lua")]
#[test_case(PROVIDERS_TOML, BROKEN_TOML ; "broken_providers_toml")]
fn a_report_without_costs_does_not_load_the_config(name: &str, content: &str) {
    let home = home(name, content);

    let output = stats(home.path(), &["--no-cost"]);

    assert_eq!(text(&output.stderr), "");
    assert!(output.status.success());
    assert!(text(&output.stdout).contains(UNPRICED));
    assert!(!home.path().join(".cache").exists());
}

#[test_case(INIT_LUA, BROKEN_LUA, "broken init" ; "broken_init_lua")]
#[test_case(PROVIDERS_TOML, BROKEN_TOML, PROVIDERS_TOML ; "broken_providers_toml")]
fn a_report_without_prices_warns_once_and_keeps_recorded_costs(
    name: &str,
    content: &str,
    reason: &str,
) {
    let home = home(name, content);

    let output = stats(home.path(), &["--json"]);

    let stderr = text(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    assert!(stderr.starts_with(PRICES_WARNING), "{stderr}");
    assert!(stderr.contains(reason), "{stderr}");
    assert_eq!(stderr.lines().count(), 1, "{stderr}");
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let totals = &report["totals"];
    assert_eq!(totals["inputTokens"], 30);
    assert_eq!(totals["totalCost"], 1.5);
    assert_eq!(totals["missingPricing"], true);
    assert_eq!(totals["unpricedModels"], json!([UNPRICED]));
}
