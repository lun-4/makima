//! `makima.fs` reads on a real host, whose VM carries the real memory limit,
//! and the tools that read files through them.

use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileTypeExt;
use std::sync::Arc;
use std::{fs, thread};

use makima_agent::AgentMode;
use makima_agent::test_util::make_fifo;
use makima_agent::tools::test_support::stub_ctx;
use makima_lua::PluginHost;
use makima_lua::test_support::{MAX_READ_BYTES, READ_MEMORY_ERR};
use serde_json::{Value, json};
use tempfile::TempDir;
use test_case::test_case;

use super::{builtins_host, exec_tool, fresh_registry, perm_tool_src};
use crate::support::{BUNDLE, exec_tool_text};

/// Together these fill the VM's whole budget, so they never all fit at once.
const FILES_AT_CAP: usize = 4;
const READ_ALL: &str = "read_all";
const READ_ALL_AGAIN: &str = "read_all_again";
const HOLD_ALL: &str = "hold_all";
const READ_FIFO: &str = "read_fifo";
const FIFO_CONTENT: &str = "from a pipe";
const NOT_A_REGULAR_FILE: &str = "is not a regular file";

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

// Nothing writes to the FIFO, so a tool that opens it hangs. `exec_tool_text`
// is bounded, which turns that into a failure.
#[test_case("read", json!({ "offset": 1, "limit": 0 }); "read")]
#[test_case("write", json!({ "content": "text" }); "write")]
#[test_case("edit", json!({ "old_string": "a", "new_string": "b" }); "edit")]
#[test_case("multiedit", json!({ "edits": [{ "old_string": "a", "new_string": "b" }] }); "multiedit")]
#[test_case("view_image", json!({}); "view_image")]
#[test_case("index", json!({}); "index")]
fn file_tools_refuse_a_fifo(tool: &str, mut input: Value) {
    let tmp = TempDir::new().unwrap();
    // A name of source code, which is all that `index` opens.
    let fifo = tmp.path().join("fifo.rs");
    make_fifo(&fifo).unwrap();
    input["path"] = json!(fifo);
    let (reg, _host) = builtins_host();

    let err = exec_tool_text(&reg, &stub_ctx(&AgentMode::Build), tool, input).unwrap_err();

    assert!(err.contains(NOT_A_REGULAR_FILE), "{err}");
    assert!(fs::metadata(&fifo).unwrap().file_type().is_fifo());
}

#[test]
fn fs_read_accepts_a_fifo() {
    let tmp = TempDir::new().unwrap();
    let fifo = tmp.path().join("fifo");
    make_fifo(&fifo).unwrap();
    let body = format!("return makima.fs.read({:?})", fifo.to_str().unwrap());
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    host.load_source(READ_FIFO, &perm_tool_src(READ_FIFO, &body))
        .unwrap();

    // Not joined: it blocks until the read opens the other end.
    thread::spawn(move || fs::write(fifo, FIFO_CONTENT));
    let text = exec_tool_text(&reg, &stub_ctx(&AgentMode::Build), READ_FIFO, json!({}));

    assert_eq!(text.as_deref(), Ok(FIFO_CONTENT));
}
