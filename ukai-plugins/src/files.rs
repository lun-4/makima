//! Where the modules of plugins come from.

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};

use include_dir::{Dir, include_dir};
use thiserror::Error;
use ukai_lua::SourceTree;

use crate::contracts::MODULES;

static CONTRACTS: Dir<'static> = include_dir!("$CARGO_MANIFEST_DIR/luau/contracts");
static ENTRIES: Dir<'static> = include_dir!("$CARGO_MANIFEST_DIR/luau/entries");

/// The names of modules that ukai brings, which need no grants. No file of the user gets one.
pub const BUNDLED: &str = "@ukai/";
/// The names of modules from the user's plugin folder.
pub const USER: &str = "@user/";
/// The plugin folder in the config directory of ukai.
pub const PLUGIN_DIR: &str = "plugins";
const EXTENSION: &str = "luau";

#[derive(Debug, Error)]
#[error("cannot read {}: {error}", .path.display())]
pub struct ReadError {
    path: PathBuf,
    error: io::Error,
}

/// Every module that a composition can name.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Sources {
    pub tree: SourceTree,
    /// The files behind the user's modules.
    pub files: BTreeMap<String, PathBuf>,
}

impl Sources {
    /// Reads the plugin folder in `config`, which need not exist.
    pub fn read(config: &Path) -> Result<Self, ReadError> {
        let mut sources = Self {
            tree: bundled(),
            files: BTreeMap::new(),
        };
        sources.add_folder(&config.join(PLUGIN_DIR), USER)?;
        Ok(sources)
    }

    fn add_folder(&mut self, folder: &Path, prefix: &str) -> Result<(), ReadError> {
        let failed = |path: &Path, error| ReadError {
            path: path.to_owned(),
            error,
        };
        let entries = match fs::read_dir(folder) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            entries => entries.map_err(|error| failed(folder, error))?,
        };
        for entry in entries {
            let path = entry.map_err(|error| failed(folder, error))?.path();
            let is_folder = path.is_dir();
            let name = if is_folder {
                path.file_name()
            } else {
                path.file_stem()
            };
            let Some(name) = name.and_then(|name| name.to_str()) else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            if is_folder {
                self.add_folder(&path, &format!("{prefix}{name}/"))?;
            } else if path
                .extension()
                .is_some_and(|extension| extension == EXTENSION)
            {
                let source = fs::read_to_string(&path).map_err(|error| failed(&path, error))?;
                let module = format!("{prefix}{name}");
                self.files.insert(module.clone(), path);
                self.tree.insert(module, source);
            }
        }
        Ok(())
    }

    /// The module that a composition means by the name of a package. A bare name is a file of the
    /// user and nothing else, so that nothing of ukai runs in place of one that is not there.
    pub(crate) fn package(&self, name: &str) -> Option<String> {
        let module = if name.starts_with('@') {
            name.to_owned()
        } else {
            format!("{USER}{name}")
        };
        self.tree.contains_key(&module).then_some(module)
    }
}

/// The contracts and the entries that ukai brings.
#[must_use]
pub fn bundled() -> SourceTree {
    [(MODULES, &CONTRACTS), (BUNDLED, &ENTRIES)]
        .into_iter()
        .flat_map(|(prefix, dir)| {
            dir.files().filter_map(move |file| {
                let name = file.path().file_stem()?.to_str()?;
                Some((format!("{prefix}{name}"), file.contents_utf8()?.to_owned()))
            })
        })
        .collect()
}
