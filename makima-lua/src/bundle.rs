use std::path::Path;

use include_dir::Dir;

/// The built-in plugins tree, one top-level directory per plugin. The binary
/// that boots a [`crate::PluginHost`] hands it in (`makima_plugins::PLUGINS`),
/// so editing a plugin never recompiles this crate.
///
/// Entry paths are relative to the root, so a file inside a plugin is looked
/// up as `<plugin>/<path>`.
#[derive(Clone, Copy)]
pub struct Bundle(&'static Dir<'static>);

impl Bundle {
    pub const fn new(root: &'static Dir<'static>) -> Self {
        Self(root)
    }

    pub fn plugin(self, name: &str) -> Option<&'static Dir<'static>> {
        self.0.dirs().find(|dir| dir.path() == Path::new(name))
    }

    pub fn contains(self, name: &str) -> bool {
        self.plugin(name).is_some()
    }

    pub fn file(self, plugin: &str, rel_path: &str) -> Option<&'static str> {
        self.plugin(plugin)?
            .get_file(Path::new(plugin).join(rel_path))?
            .contents_utf8()
    }

    /// The first plugin, in name order, that ships `rel_path`. Only
    /// `init.lua` exists in more than one plugin, and nothing requires it.
    pub(crate) fn module(self, rel_path: &str) -> Option<&'static str> {
        self.0
            .dirs()
            .find_map(|dir| dir.get_file(dir.path().join(rel_path))?.contents_utf8())
    }

    pub(crate) fn is_empty(self) -> bool {
        self.0.entries().is_empty()
    }
}

#[cfg(test)]
pub(crate) static BUNDLE: Bundle = Bundle::new(&makima_plugins::PLUGINS);
