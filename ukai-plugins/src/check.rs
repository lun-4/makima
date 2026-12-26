//! The type checker over the user's plugins, `ukai.luau`, and what ukai brings.

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use cordis_runtime::Limits;
use luau_check::{CheckError, Diagnostic, ModuleResolver};
use thiserror::Error;
use ukai_lua::{Host, HostError, Options, SourceTree, host_modules, resolve};

use crate::{
    files::{ReadError, Sources},
    outline::{GUARD, outline, recompose},
};

/// Nothing starts during a check, so only the time that Lua may take matters.
const LIMIT: Duration = Duration::from_secs(5);
const MEMORY_LIMIT: usize = 256 << 20;

#[derive(Debug, Error)]
pub enum CheckConfigError {
    #[error(transparent)]
    Read(#[from] ReadError),
    #[error(transparent)]
    Host(#[from] HostError),
    #[error(transparent)]
    Check(#[from] CheckError),
}

/// What the checker found, with files instead of module names where there are files.
#[derive(Debug, Default)]
pub struct CheckReport {
    pub checked: usize,
    pub problems: Vec<String>,
}

struct Modules(SourceTree);

impl ModuleResolver for Modules {
    fn resolve(&self, requirer: &str, path: &str) -> Option<String> {
        resolve(requirer, path)
    }

    fn source(&self, module: &str) -> Option<String> {
        self.0.get(module).cloned()
    }
}

/// Checks `roots` of `sources`, and `files` such as `ukai.luau`, which are no modules. The first
/// check changes how this process parses Luau, so it comes after everything that runs plugins.
pub fn check(
    sources: &Sources,
    roots: &[&str],
    files: &BTreeMap<PathBuf, String>,
) -> Result<CheckReport, CheckError> {
    let mut tree = sources.tree.clone();
    tree.extend(host_modules());
    let names: BTreeMap<String, &PathBuf> = files
        .keys()
        .map(|path| (path.display().to_string(), path))
        .collect();
    let texts = files.iter();
    tree.extend(texts.map(|(path, text)| (path.display().to_string(), text.clone())));
    let roots: Vec<&str> = roots
        .iter()
        .copied()
        .chain(names.keys().map(String::as_str))
        .collect();
    let found = luau_check::check(&roots, &[], &Modules(tree))?;
    let place = |module: &str| {
        let file = sources.files.get(module);
        file.map_or_else(|| module.to_owned(), |path| path.display().to_string())
    };
    let problems = found.into_iter().map(|diagnostic| {
        let module = place(&diagnostic.module);
        Diagnostic {
            module,
            ..diagnostic
        }
        .to_string()
    });
    Ok(CheckReport {
        checked: roots.len(),
        problems: problems.collect(),
    })
}

/// Checks a config directory as the daemon would read it: whether the composition can run, then the
/// types of everything in it. Runs no plugin.
pub fn check_config(config: &Path) -> Result<CheckReport, CheckConfigError> {
    let sources = Sources::read(config)?;
    let limits = Limits {
        load: LIMIT,
        drain: LIMIT,
    };
    let options = Options {
        limits,
        lua_slice: LIMIT,
        memory_limit: MEMORY_LIMIT,
        guard: GUARD,
    };
    let mut host = Host::new(options, SourceTree::new(), outline())?;
    let mut files = BTreeMap::new();
    let composed = recompose(
        &mut host,
        config,
        &sources,
        &mut |path| match fs::read_to_string(path) {
            Ok(text) => {
                files.insert(path.to_owned(), text.clone());
                Ok(Some(text))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(format!("cannot read {}: {error}", path.display())),
        },
    );
    let entries = host.entries().into_iter();
    let refused =
        entries.filter_map(|entry| Some(format!("{}: {}", entry.path, entry.diagnostic?)));
    let mut problems: Vec<String> = composed
        .err()
        .map(|error| error.to_string())
        .into_iter()
        .chain(refused)
        .collect();
    drop(host);
    let roots: Vec<&str> = sources.files.keys().map(String::as_str).collect();
    let report = check(&sources, &roots, &files)?;
    problems.extend(report.problems);
    Ok(CheckReport { problems, ..report })
}
