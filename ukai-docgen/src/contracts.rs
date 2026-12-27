//! The contracts and the default composition of ukai, as Rust and the bundled plugins declare them.

use makima_docgen::doc_line;
use ukai_plugins::{Package, bundled, contracts, defaults};

const INTRO: &str = r#"+++
title = "ukai Contracts"
weight = 14
[extra]
group = "Reference"
+++

# ukai Contracts

What [ukai plugins](/docs/ukai-plugins/) can use, and the entries that run unless
`ukai.luau` changes them.
"#;

/// The settings of a bundled plugin, as its source declares them.
fn settings(source: &str) -> Option<&str> {
    let start = source.find("local settings = schema.object {")?;
    let end = source[start..].find("\n}")? + "\n}".len();
    Some(&source[start..start + end])
}

/// The comment at the top of a bundled plugin.
fn about(source: &str) -> String {
    let lines = source.lines().skip(1);
    let lines = lines.take_while(|line| line.starts_with("-- "));
    let lines: Vec<&str> = lines.map(|line| line.trim_start_matches("-- ")).collect();
    lines.join(" ")
}

pub fn generate() -> String {
    let mut out = String::from(INTRO);
    let sources = bundled();
    doc_line!(out, "\n## Default entries\n");
    doc_line!(out, "| Entry | What it is |");
    doc_line!(out, "|-------|------------|");
    let mut described = Vec::new();
    for (id, package) in defaults() {
        let text = match &package {
            Package::Native(name) => {
                let contract = contracts::named(name);
                let docs = contract.map(|contract| contract.docs.join(" "));
                format!("Built in. {}", docs.unwrap_or_default())
            }
            Package::Luau { module, .. } => {
                let source = sources.get(module).map_or("", String::as_str);
                described.extend(settings(source).map(|settings| (id.clone(), settings)));
                about(source)
            }
        };
        doc_line!(out, "| `{id}` | {text} |");
    }
    doc_line!(
        out,
        "\n`workers` has one setting, `allowed_launchers`: the programs that a spawner may start workers with. `makima` stands for this very makima, and is all that is allowed by default. A path allows that one program, and a name like `bwrap` allows a program of that name wherever it is.\n\nThe built-in entries other than `spawner` can be configured, not replaced or disabled."
    );
    for (id, settings) in described {
        doc_line!(out, "\n### Settings of `{id}`\n\n```luau\n{settings}\n```");
    }
    doc_line!(out, "\n## Contracts\n");
    doc_line!(
        out,
        "Require one with `require '@ukai-contracts/<name>'`. The module has its types too."
    );
    for contract in contracts::all() {
        doc_line!(out, "\n### `ukai/{}`\n", contract.name);
        doc_line!(out, "{}\n", contract.docs.join(" "));
        let dimensions: Vec<String> = ["methods"]
            .iter()
            .chain(contract.dimensions)
            .map(|dimension| format!("`{dimension}`"))
            .collect();
        doc_line!(out, "`narrow` can limit: {}.\n", dimensions.join(", "));
        let module = contract.render();
        let types = module
            .lines()
            .skip_while(|line| !line.starts_with("local plugin"));
        let types = types
            .skip(1)
            .take_while(|line| !line.starts_with("return "));
        let types: Vec<&str> = types.collect();
        doc_line!(out, "```luau\n{}\n```", types.join("\n").trim());
    }
    out
}
