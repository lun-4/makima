//! An edit that finds no single place for its `old_string`, so every matcher of
//! `makima.fuzzy_replace` reads the whole file. Its cost per byte must not grow
//! with the file: a case should show about the same throughput at every size.
//!
//!   cargo bench -p makima-lua --bench fuzzy_replace_perf

use std::path::Path;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use makima_config::DEFAULT_MAX_LINE_BYTES;
use mlua::{Compiler, Function, Lua, Table};

const MODULES_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../plugins/lib/makima");
const MEMORY_LIMIT: usize = 512 * 1024 * 1024;
const OPT_LEVEL: u8 = 2;

const FILE_LINES: [usize; 2] = [1_000, 10_000];
const RECORD_LINES: usize = 5;
const OLD_STRING_LINES: usize = 40;
const REPEATED_LINE: &str = "    \"active\": true";
const REPEATED_FIRST_LINE: &str = "  {\n    \"id\": 0,\n  ]";

fn load_module(lua: &Lua, name: &str) -> Table {
    lua.load(Path::new(MODULES_DIR).join(name))
        .call(())
        .unwrap()
}

fn load_replace(lua: &Lua) -> Function {
    lua.set_compiler(Compiler::new().set_optimization_level(OPT_LEVEL));
    lua.set_memory_limit(MEMORY_LIMIT).unwrap();
    let text_lines = load_module(lua, "lines.lua");
    let require = lua
        .create_function(move |_, _: String| Ok(text_lines.clone()))
        .unwrap();
    lua.globals().set("require", require).unwrap();
    lua.sandbox(true).unwrap();
    load_module(lua, "fuzzy_replace.lua")
        .get("replace")
        .unwrap()
}

/// Functions that print a line with an escape in it, since `old_string` is
/// tried without its escapes too.
fn source_code(name: &str, lines: usize) -> String {
    (0..lines)
        .map(|line| match line % 8 {
            0 => format!("fn {name}_{line}(input: &str) {{\n"),
            6 => "}\n".into(),
            7 => "\n".into(),
            _ => format!("    println!(\"{name} {line}:\\t{{input}}\");\n"),
        })
        .collect()
}

fn records(lines: usize) -> String {
    (0..lines / RECORD_LINES)
        .map(|id| {
            format!(
                "  {{\n    \"id\": {id},\n    \"name\": \"user {id}\",\n{REPEATED_LINE}\n  }},\n"
            )
        })
        .collect()
}

fn fuzzy_replace(c: &mut Criterion) {
    let lua = Lua::new();
    let replace = load_replace(&lua);
    let mut group = c.benchmark_group("fuzzy_replace");
    for lines in FILE_LINES {
        for (case, content, old_string) in [
            (
                "unmatched_block",
                source_code("present", lines),
                source_code("missing", OLD_STRING_LINES),
            ),
            ("repeated_line", records(lines), REPEATED_LINE.into()),
            (
                "repeated_first_line",
                records(lines),
                REPEATED_FIRST_LINE.into(),
            ),
        ] {
            let edit = (
                lua.create_string(&content).unwrap(),
                lua.create_string(&old_string).unwrap(),
                "",
                false,
                DEFAULT_MAX_LINE_BYTES,
            );
            group.throughput(Throughput::Bytes(content.len() as u64));
            group.bench_function(BenchmarkId::new(case, lines), |b| {
                b.iter(|| {
                    let replaced: Option<String> = replace.call(edit.clone()).unwrap();
                    assert_eq!(replaced, None);
                })
            });
        }
    }
    group.finish();
}

criterion_group! {
    name = fuzzy_replace_perf;
    config = Criterion::default()
        .sample_size(10)
        .warm_up_time(Duration::from_millis(500))
        .measurement_time(Duration::from_secs(1));
    targets = fuzzy_replace
}
criterion_main!(fuzzy_replace_perf);
