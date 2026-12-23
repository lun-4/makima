//! The committed files are those that the sources give.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

const BUILD_APP: &str = "run `just web` and commit ukai-web/dist";
const BUILD_NET: &str = "run `just web-net` and commit ukai-web/dist";

fn crate_dir() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn files(dir: &Path, found: &mut BTreeSet<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files(&path, found);
        } else {
            found.insert(path.strip_prefix(crate_dir()).unwrap().to_owned());
        }
    }
}

/// `sums` lists what was built and what it was built from.
fn check(sums: &str, sources: &str, help: &str) {
    let listed = fs::read_to_string(crate_dir().join("dist").join(sums)).unwrap();
    let mut known = BTreeSet::new();
    for line in listed.lines() {
        let (sum, file) = line.split_once("  ").unwrap();
        let bytes = fs::read(crate_dir().join(file)).unwrap_or_default();
        let now: String = Sha256::digest(&bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(now, sum, "{file} changed: {help}");
        known.insert(PathBuf::from(file));
    }
    let mut there = BTreeSet::new();
    files(&crate_dir().join(sources), &mut there);
    let missing: Vec<_> = there.difference(&known).collect();
    assert!(missing.is_empty(), "{missing:?} are new: {help}");
}

#[test]
fn the_page_is_built_from_its_sources() {
    check("app.sums", "app/src", BUILD_APP);
}

#[test]
fn the_network_part_is_built_from_its_sources() {
    check("net.sums", "net/src", BUILD_NET);
}

/// Everything that a thread holds was written by somebody else.
#[test]
fn the_page_never_makes_html() {
    let mut sources = BTreeSet::new();
    files(&crate_dir().join("app/src"), &mut sources);
    for file in sources {
        let text = fs::read_to_string(crate_dir().join(&file)).unwrap();
        for way in [
            "innerHTML",
            "outerHTML",
            "insertAdjacentHTML",
            "dangerouslySet",
            "document.write",
            "eval(",
        ] {
            assert!(!text.contains(way), "{} has {way}", file.display());
        }
    }
}
