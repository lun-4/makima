//! What `just web-all` leaves in `dist/`, for the build scripts that embed it: that of this crate,
//! and that of ukai-core-host. Both run in a folder beside this one.

use std::{
    collections::BTreeSet,
    env, fs, io,
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};

/// Names a folder that has to hold all of it as the sources give it.
const DIST_ENV: &str = "UKAI_WEB_DIST";
const DIST: &str = "../ukai-web/dist";
/// What the lists call it.
const LISTED_DIST: &str = "dist";
const HELP: &str = "run `just web-all`";

pub struct Part {
    /// The name of the list of what it was built from.
    pub name: &'static str,
    /// What it consists of. A part that lacks a file is of no use.
    pub files: &'static [&'static str],
    /// The folders in which a new file changes it.
    pub sources: &'static [&'static str],
}

pub const CORE: Part = Part {
    name: "core",
    files: &["ukai-core.wasm"],
    sources: &[
        "../makima-domain/src",
        "../makima-protocol/src",
        "../ukai-core-wasm/src",
        "../ukai-core/src",
        "../ukai-json/src",
        "../ukai-protocol/src",
    ],
};

pub struct Dist {
    folder: PathBuf,
    is_demanded: bool,
}

impl Dist {
    pub fn find() -> io::Result<Self> {
        println!("cargo:rerun-if-env-changed={DIST_ENV}");
        let demanded = env::var_os(DIST_ENV);
        let is_demanded = demanded.is_some();
        let folder = env::current_dir()?.join(demanded.unwrap_or_else(|| DIST.into()));
        // Cargo would run this on every build if it watched a folder that is not there.
        let around = folder.parent().unwrap_or(&folder);
        let watched = if folder.is_dir() { &folder } else { around };
        println!("cargo:rerun-if-changed={}", watched.display());
        Ok(Self {
            folder,
            is_demanded,
        })
    }

    /// Where the files of `part` are, if all of them are there. Tells whoever builds makima what is
    /// wrong with them.
    pub fn files(&self, part: &Part) -> io::Result<Option<Vec<PathBuf>>> {
        let missing = self.missing_file(part);
        let problem = match &missing {
            Some(file) => Some(format!("{file} is missing")),
            None => self
                .outdated_file(part)?
                .map(|file| format!("{file} changed since it was built")),
        };
        if let Some(problem) = problem {
            let message = format!("{}: {problem}; {HELP}", self.folder.display());
            if self.is_demanded {
                println!("cargo::error={message}");
            } else if self.folder.is_dir() {
                println!("cargo:warning={message}");
            }
        }
        let files = part.files.iter();
        let files = files.map(|name| self.folder.join(format!("{name}.gz")));
        Ok(missing.is_none().then(|| files.collect()))
    }

    fn missing_file(&self, part: &Part) -> Option<String> {
        let files = part.files.iter().map(|name| format!("{name}.gz"));
        files
            .chain([sums_file(part)])
            .find(|name| !self.folder.join(name).is_file())
    }

    /// The sums list what was built and what it was built from.
    fn outdated_file(&self, part: &Part) -> io::Result<Option<String>> {
        let sums = fs::read_to_string(self.folder.join(sums_file(part)))?;
        for folder in part.sources {
            println!("cargo:rerun-if-changed={folder}");
        }
        let mut known = BTreeSet::new();
        for (sum, file) in sums.lines().filter_map(|line| line.split_once("  ")) {
            let path = match Path::new(file).strip_prefix(LISTED_DIST) {
                Ok(built) => self.folder.join(built),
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
        for folder in part.sources {
            collect_files(Path::new(folder), &mut there)?;
        }
        let new = there.difference(&known).next();
        Ok(new.map(|file| file.display().to_string()))
    }
}

fn sums_file(part: &Part) -> String {
    format!("{}.sums", part.name)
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
