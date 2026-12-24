//! Every client runs the same `ukai-core.wasm`. One that linked the core as well could do something
//! else than the others.

use std::{fs, path::Path};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
const SOURCE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src");
const TESTS: &str = "#[cfg(test)]";
/// docgen writes its types down for the page, and is no client.
const LINKED_BY: &[&str] = &["makima-docgen", "ukai-core-host"];
/// What of `ukai-core` does something. All else in it are types.
const LOGIC: &[&str] = &["Core", "Clock", "Ticket", "TicketError", "replay"];
const EVERYTHING: &str = "ukai_core::*";

#[test]
fn the_host_takes_only_types_from_the_core() {
    for entry in fs::read_dir(SOURCE).unwrap() {
        let path = entry.unwrap().path();
        let text = fs::read_to_string(&path).unwrap();
        let code = text.lines().take_while(|line| *line != TESTS);
        for line in code.filter(|line| !line.trim_start().starts_with("//")) {
            let mut words = line.split(|letter: char| !letter.is_alphanumeric());
            let logic = words.find(|word| LOGIC.contains(word));
            assert_eq!(logic, None, "{}: {line}", path.display());
            assert!(!line.contains(EVERYTHING), "{}: {line}", path.display());
        }
    }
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
