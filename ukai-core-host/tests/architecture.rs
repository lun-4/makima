//! Every client in Rust runs the core through this crate, which catches its panics.

use std::{fs, path::Path};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
/// docgen writes its types down for the page, and is no client.
const LINKED_BY: &[&str] = &["makima-docgen", "ukai-core-host"];

/// It would take the client along with a core that panics.
#[test]
fn a_panic_unwinds() {
    let manifest = fs::read_to_string(Path::new(ROOT).join("Cargo.toml")).unwrap();
    let mut settings = manifest.lines().map(str::trim);
    assert!(!settings.any(|line| line.starts_with("panic") && line.contains("abort")));
}

#[test]
fn nobody_else_links_the_core() {
    let folders = fs::read_dir(ROOT).unwrap();
    let folders = folders.map(|entry| entry.unwrap().path());
    let manifests = folders.map(|folder| folder.join("Cargo.toml"));
    let linked = manifests
        .chain([Path::new(ROOT).join("Cargo.toml")])
        .filter(|manifest| {
            let text = fs::read_to_string(manifest).unwrap_or_default();
            let dependencies = text.split("\n[").filter(|section| {
                let name = section.split(']').next().unwrap_or_default();
                name.ends_with("dependencies")
                    && !name.contains("dev-")
                    && !name.contains("workspace")
            });
            let mut lines = dependencies.flat_map(str::lines);
            lines.any(|line| line.starts_with("ukai-core "))
        });
    let mut linked: Vec<String> = linked
        .map(|manifest| {
            let folder = manifest.parent().unwrap().file_name().unwrap();
            folder.to_string_lossy().into_owned()
        })
        .filter(|folder| folder != "ukai-core-wasm")
        .collect();
    linked.sort();
    assert_eq!(linked, LINKED_BY);
}
