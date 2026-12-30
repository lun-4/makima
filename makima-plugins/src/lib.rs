//! The built-in Lua plugins, embedded for the binaries that boot a plugin
//! host. Kept out of `makima-lua` so a plugin edit rebuilds only this crate
//! and its dependents.

use include_dir::{Dir, include_dir};

/// One top-level directory per plugin, holding every file under `plugins/`
/// except `tests/` directories and READMEs, and without the feature `ukai` the
/// plugin that is only of use with it.
pub static PLUGINS: Dir<'static> = include_dir!("$OUT_DIR/plugins");

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Component, Path};

    use include_dir::Dir;

    use super::PLUGINS;

    const PLUGINS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../plugins");
    const TESTS_DIR: &str = "tests";
    const README_PREFIX: &str = "README";
    const REMOVED_FLASH_CALL: &str = "ui.flash";
    const OPEN_WIN_CALL: &str = "ui.open_win(";
    const CALL_END: &str = "})";
    const WINDOW_PLACES: [&str; 2] = ["kind = ", "split = "];

    /// `rc` is there only with the feature.
    const UKAI_PLUGIN: &str = "rc";

    fn is_runtime(rel: &Path) -> bool {
        if cfg!(not(feature = "ukai")) && rel.starts_with(UKAI_PLUGIN) {
            return false;
        }
        let in_tests = rel
            .components()
            .any(|component| component == Component::Normal(TESTS_DIR.as_ref()));
        let readme = rel
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with(README_PREFIX));
        !in_tests && !readme
    }

    fn slash_path(rel: &Path) -> String {
        rel.components()
            .map(|component| component.as_os_str().to_string_lossy())
            .collect::<Vec<_>>()
            .join("/")
    }

    fn disk_files(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for entry in fs::read_dir(dir).expect("read plugins dir") {
            let path = entry.expect("plugins dir entry").path();
            if path.is_dir() {
                disk_files(root, &path, out);
                continue;
            }
            let rel = path.strip_prefix(root).expect("path under plugins dir");
            if is_runtime(rel) {
                out.insert(slash_path(rel), fs::read(&path).expect("read plugin file"));
            }
        }
    }

    fn bundled_files(dir: &Dir<'static>, out: &mut BTreeMap<String, Vec<u8>>) {
        for file in dir.files() {
            out.insert(slash_path(file.path()), file.contents().to_vec());
        }
        for sub in dir.dirs() {
            bundled_files(sub, out);
        }
    }

    #[test]
    fn bundle_holds_exactly_the_runtime_files() {
        let root = Path::new(PLUGINS_DIR);
        let mut expected = BTreeMap::new();
        disk_files(root, root, &mut expected);
        let mut bundled = BTreeMap::new();
        bundled_files(&PLUGINS, &mut bundled);

        assert!(!expected.is_empty(), "no plugin files under {PLUGINS_DIR}");
        let names = |files: &BTreeMap<String, Vec<u8>>| files.keys().cloned().collect::<Vec<_>>();
        assert_eq!(names(&bundled), names(&expected));
        for (path, contents) in &expected {
            assert!(bundled[path] == *contents, "{path} differs from disk");
        }
    }

    #[test]
    fn no_bundled_plugin_calls_ui_flash() {
        let mut bundled = BTreeMap::new();
        bundled_files(&PLUGINS, &mut bundled);
        let callers: Vec<&str> = bundled
            .iter()
            .filter(|(_, contents)| String::from_utf8_lossy(contents).contains(REMOVED_FLASH_CALL))
            .map(|(path, _)| path.as_str())
            .collect();
        assert!(
            callers.is_empty(),
            "{REMOVED_FLASH_CALL} is gone: {callers:?}"
        );
    }

    /// A floating window without a `kind` would have a size of its own.
    #[test]
    fn bundled_windows_have_a_kind_or_are_docked() {
        let mut bundled = BTreeMap::new();
        bundled_files(&PLUGINS, &mut bundled);
        let mut windows = 0;
        for (path, contents) in &bundled {
            let source = String::from_utf8_lossy(contents);
            for (start, _) in source.match_indices(OPEN_WIN_CALL) {
                let call = source[start..].split(CALL_END).next().unwrap_or_default();
                assert!(
                    WINDOW_PLACES.iter().any(|place| call.contains(place)),
                    "{path} opens a floating window without a kind: {call}"
                );
                windows += 1;
            }
        }
        assert!(windows > 0, "no {OPEN_WIN_CALL} in the bundle");
    }
}
