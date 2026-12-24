//! `makima.fs` reads on a real host, whose VM carries the real memory limit.

use std::fs::File;
use std::io::Write;
use std::sync::Arc;

use makima_lua::PluginHost;
use makima_lua::test_support::{MAX_READ_BYTES, READ_MEMORY_ERR};
use serde_json::json;
use tempfile::TempDir;

use super::{exec_tool, fresh_registry, perm_tool_src};
use crate::support::BUNDLE;

/// Together these fill the VM's whole budget, so they never all fit at once.
const FILES_AT_CAP: usize = 4;
const READ_ALL: &str = "read_all";
const READ_ALL_AGAIN: &str = "read_all_again";
const HOLD_ALL: &str = "hold_all";

/// Sparse files at the read cap. Each starts with its own byte: Luau interns
/// strings, so equal files would share one.
fn files_at_cap(dir: &TempDir) -> String {
    let paths: Vec<_> = (0..FILES_AT_CAP)
        .map(|index| {
            let path = dir.path().join(index.to_string());
            let mut file = File::create(&path).unwrap();
            file.write_all(index.to_string().as_bytes()).unwrap();
            file.set_len(MAX_READ_BYTES).unwrap();
            format!("{:?}", path.to_str().unwrap())
        })
        .collect();
    format!("{{ {} }}", paths.join(", "))
}

/// A handler body that reads every file, by turns as text and as bytes, and
/// returns the errors. {keep} runs after each read.
fn read_all(paths: &str, keep: &str) -> String {
    format!(
        r#"local errors, held = {{}}, {{}}
        for i, path in ipairs({paths}) do
            local read = i % 2 == 0 and makima.fs.read or makima.fs.read_bytes
            local content, err = read(path)
            errors[#errors + 1] = err
            {keep}
        end
        return table.concat(errors, "\n")"#
    )
}

#[test]
fn reads_at_the_cap_leave_room_for_the_next_one() {
    let tmp = TempDir::new().unwrap();
    let body = read_all(&files_at_cap(&tmp), "");
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    for name in [READ_ALL, READ_ALL_AGAIN] {
        host.load_source(name, &perm_tool_src(name, &body)).unwrap();
    }

    for name in [READ_ALL, READ_ALL_AGAIN] {
        assert_eq!(exec_tool(&reg, name, json!({})).as_deref(), Ok(""));
    }
}

#[test]
fn a_read_the_vm_has_no_room_for_returns_nil_err() {
    let tmp = TempDir::new().unwrap();
    let body = read_all(&files_at_cap(&tmp), "held[i] = content");
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source(HOLD_ALL, &perm_tool_src(HOLD_ALL, &body))
        .unwrap();

    assert_eq!(
        exec_tool(&reg, HOLD_ALL, json!({})).as_deref(),
        Ok(READ_MEMORY_ERR)
    );
}
