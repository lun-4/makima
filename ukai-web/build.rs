//! Embeds the web client that `just web-all` built. Without one, makima still builds: it needs
//! neither node nor a network, and says at run time what it lacks.

use std::{
    collections::BTreeSet,
    env,
    fmt::Write,
    fs, io,
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};

/// Names a folder that has to hold the whole web client as its sources give it.
const DIST_ENV: &str = "UKAI_WEB_DIST";
const DIST: &str = "dist";
const HELP: &str = "run `just web-all`";
const ASSETS_FILE: &str = "assets.rs";

struct Part {
    /// The name of its sources, and of the list of what it was built from.
    name: &'static str,
    /// What it consists of, with media types. A part that lacks a file is of no use.
    files: &'static [(&'static str, &'static str)],
}

const PARTS: [Part; 2] = [
    Part {
        name: "app",
        files: &[
            ("index.html", "text/html; charset=utf-8"),
            ("app.css", "text/css; charset=utf-8"),
            ("app.js", "text/javascript; charset=utf-8"),
        ],
    },
    Part {
        name: "net",
        files: &[
            ("net.js", "text/javascript; charset=utf-8"),
            ("net.wasm", "application/wasm"),
        ],
    },
];

fn main() -> io::Result<()> {
    println!("cargo:rerun-if-env-changed={DIST_ENV}");
    let demanded = env::var_os(DIST_ENV);
    let folder = PathBuf::from(demanded.clone().unwrap_or_else(|| DIST.into()));
    let dist = env::current_dir()?.join(folder);
    // Cargo would run this on every build if it watched a folder that is not there.
    let watched = if dist.is_dir() { &dist } else { Path::new(".") };
    println!("cargo:rerun-if-changed={}", watched.display());

    let mut assets = String::from("&[\n");
    for part in &PARTS {
        let problem = match missing_file(part, &dist) {
            Some(file) => Some(format!("{file} is missing")),
            None => {
                embed(part, &dist, &mut assets);
                outdated_file(part, &dist)?.map(|file| format!("{file} changed since it was built"))
            }
        };
        let Some(problem) = problem else { continue };
        let message = format!("the web client in {}: {problem}; {HELP}", dist.display());
        if demanded.is_some() {
            println!("cargo::error={message}");
        } else if dist.is_dir() {
            println!("cargo:warning={message}");
        }
    }
    assets.push(']');
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
    fs::write(out.join(ASSETS_FILE), assets)
}

fn sums_file(part: &Part) -> String {
    format!("{}.sums", part.name)
}

fn missing_file(part: &Part, dist: &Path) -> Option<String> {
    let files = part.files.iter().map(|(name, _)| format!("{name}.gz"));
    files
        .chain([sums_file(part)])
        .find(|name| !dist.join(name).is_file())
}

fn embed(part: &Part, dist: &Path, assets: &mut String) {
    for (name, kind) in part.files {
        let path = dist.join(format!("{name}.gz"));
        writeln!(
            assets,
            "Asset {{ name: {name:?}, kind: {kind:?}, gzip: include_bytes!({path:?}) }},"
        )
        .expect("a String takes everything");
    }
}

/// The sums list what was built and what it was built from.
fn outdated_file(part: &Part, dist: &Path) -> io::Result<Option<String>> {
    let sums = fs::read_to_string(dist.join(sums_file(part)))?;
    let sources = format!("{}/src", part.name);
    println!("cargo:rerun-if-changed={sources}");
    let mut known = BTreeSet::new();
    for (sum, file) in sums.lines().filter_map(|line| line.split_once("  ")) {
        let path = match Path::new(file).strip_prefix(DIST) {
            Ok(built) => dist.join(built),
            Err(_) => {
                println!("cargo:rerun-if-changed={file}");
                PathBuf::from(file)
            }
        };
        if sum_of(&path) != sum {
            return Ok(Some(file.to_owned()));
        }
        known.insert(path);
    }
    let mut there = BTreeSet::new();
    collect_files(Path::new(&sources), &mut there)?;
    let new = there.difference(&known).next();
    Ok(new.map(|file| file.display().to_string()))
}

fn sum_of(path: &Path) -> String {
    let bytes = fs::read(path).unwrap_or_default();
    Sha256::digest(&bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn collect_files(folder: &Path, found: &mut BTreeSet<PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(folder)? {
        let path = entry?.path();
        if path.is_dir() {
            collect_files(&path, found)?;
        } else {
            found.insert(path);
        }
    }
    Ok(())
}
