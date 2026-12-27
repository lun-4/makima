//! Whatever the core needs of the world comes in as an input, or a session could not be replayed.

use std::{fs, path::Path};

const SOURCES: [&str; 2] = [
    concat!(env!("CARGO_MANIFEST_DIR"), "/src"),
    concat!(env!("CARGO_MANIFEST_DIR"), "/../makima-client/src"),
];
const MANIFEST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
/// Types and methods, and nothing that does I/O.
const DEPENDENCIES: &[&str] = &[
    "makima-domain",
    "makima-protocol",
    "serde",
    "serde_json",
    "makima-json",
    "ukai-protocol",
];
const TESTS: &str = "#[cfg(test)]";
/// What reads JSON with serde: the slots, and what is passed on to the shell. All else comes over
/// the wire, and `makima-json` reads it.
const SERDE_READERS: &[&str] = &["stored.rs", "values.rs"];
const SERDE_READER: &str = "serde_json::from_";
/// Their readers alone are larger than the rest of the core.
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
    ("SystemTime", "time comes with each input"),
    ("Instant", "time comes with each input"),
    ("::generate(", "random bytes come from the shell"),
    ("getrandom", "random bytes come from the shell"),
    ("HashMap", "its order is another one each time"),
    ("HashSet", "its order is another one each time"),
    ("async ", "the shell waits, and the core does not"),
    (".await", "the shell waits, and the core does not"),
    ("std::thread", "the shell has the threads"),
    ("std::sync", "a core has one owner"),
    ("std::env", "it belongs in `Start`"),
    ("std::fs", "it is I/O"),
    ("std::io", "it is I/O"),
    ("std::net", "it is I/O"),
    ("println!", "it is I/O"),
    ("eprint", "it is I/O"),
    ("static ", "all state is in the core"),
    ("thread_local", "all state is in the core"),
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
fn the_core_does_no_io() {
    let mut files = Vec::new();
    for dir in SOURCES {
        sources(Path::new(dir), &mut files);
    }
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
fn the_core_leaves_the_large_types_of_the_protocols_alone() {
    let mut files = Vec::new();
    for dir in SOURCES {
        sources(Path::new(dir), &mut files);
    }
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
    for dir in SOURCES {
        sources(Path::new(dir), &mut files);
    }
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
fn the_core_depends_on_types_only() {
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
