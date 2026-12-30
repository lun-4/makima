//! Whatever a client needs of the world comes in as an input, or a session could not be replayed.

use std::{fs, path::Path};

const SOURCE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src");
const MANIFEST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
/// Types and methods, and nothing that does I/O.
const DEPENDENCIES: &[&str] = &[
    "makima-domain",
    "makima-json",
    "makima-protocol",
    "serde",
    "serde_json",
];
const TESTS: &str = "#[cfg(test)]";
/// What reads JSON with serde: what is passed on to the shell. All else comes over
/// the wire, and `makima-json` reads it.
const SERDE_READERS: &[&str] = &["values.rs"];
const SERDE_READER: &str = "serde_json::from_";
/// Their readers alone are larger than the rest of a client.
const LARGE_TYPES: &[&str] = &[
    "SessionEvent",
    "InputState",
    "UiAction",
    "SessionRequest",
    "RpcError",
    "Request",
    "Event",
];
const FORBIDDEN: &[(&str, &str)] = &[
    ("SystemTime", "time comes with each call"),
    ("Instant", "time comes with each call"),
    ("::generate(", "random bytes come from the shell"),
    ("getrandom", "random bytes come from the shell"),
    ("HashMap", "its order is another one each time"),
    ("HashSet", "its order is another one each time"),
    ("async ", "the shell waits, and a client does not"),
    (".await", "the shell waits, and a client does not"),
    ("std::thread", "the shell has the threads"),
    ("std::sync", "a session has one owner"),
    ("std::env", "it belongs in `Screen`"),
    ("std::fs", "it is I/O"),
    ("std::io", "it is I/O"),
    ("std::net", "it is I/O"),
    ("println!", "it is I/O"),
    ("eprint", "it is I/O"),
    ("static ", "all state is in the session"),
    ("thread_local", "all state is in the session"),
    ("unsafe", "nothing here needs it"),
];

fn sources(dir: &Path, found: &mut Vec<(String, String)>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, found);
        } else {
            let text = fs::read_to_string(&path).unwrap();
            found.push((path.display().to_string(), text));
        }
    }
}

#[test]
fn a_client_does_no_io() {
    let mut files = Vec::new();
    sources(Path::new(SOURCE), &mut files);
    assert!(!files.is_empty());
    for (path, text) in files {
        for (index, line) in text.lines().enumerate() {
            if line.trim_start().starts_with("//") {
                continue;
            }
            for (word, reason) in FORBIDDEN {
                let line_number = index + 1;
                assert!(
                    !line.contains(word),
                    "{path}:{line_number}: `{word}`: {reason}"
                );
            }
        }
    }
}

/// `src/wire.rs` says why. Tests may use them.
#[test]
fn a_client_leaves_the_large_types_of_the_protocols_alone() {
    let mut files = Vec::new();
    sources(Path::new(SOURCE), &mut files);
    for (path, text) in files {
        let code = text.lines().take_while(|line| *line != TESTS);
        for line in code.filter(|line| !line.trim_start().starts_with("//")) {
            let mut words = line.split(|letter: char| !letter.is_alphanumeric());
            let large = words.find(|word| LARGE_TYPES.contains(word));
            assert_eq!(large, None, "{path}: {line}");
        }
    }
}

#[test]
fn the_wire_is_read_without_serde() {
    let mut files = Vec::new();
    sources(Path::new(SOURCE), &mut files);
    for (path, text) in files {
        if SERDE_READERS.iter().any(|name| path.ends_with(name)) {
            continue;
        }
        let code = text.lines().take_while(|line| *line != TESTS);
        for line in code {
            assert!(!line.contains(SERDE_READER), "{path}: {line}");
        }
    }
}

#[test]
fn a_client_depends_on_types_only() {
    let manifest = fs::read_to_string(MANIFEST).unwrap();
    let (_, dependencies) = manifest.split_once("\n[dependencies]\n").unwrap();
    let dependencies = dependencies
        .lines()
        .take_while(|line| !line.starts_with('['));
    let names = dependencies.filter_map(|line| line.split_once(" = "));
    let names: Vec<&str> = names.map(|(name, _)| name).collect();
    assert_eq!(names, DEPENDENCIES);
    assert!(!manifest.contains("\n[target."));
}
