//! Files that an earlier build kept in makima's directories. Nobody moves them silently: without
//! `ukai.luau` a daemon would run without the sandbox that the user counts on.

use std::fmt::Write;
use std::path::{Path, PathBuf};

use color_eyre::Result;
use color_eyre::eyre::bail;
use makima_storage::{StateDir, paths};
use ukai_client::dirs;
use ukai_plugins::{COMPOSITION_FILE, PLUGIN_DIR};
use ukai_tui::SLOTS_DIR;

const OLD_PLUGIN_DIR: &str = "ukai";
const OLD_SLOTS_DIR: &str = "ukai-tui";
pub(crate) const MOVE_THEM: &str = "ukai has directories of its own now, and these are still in those of makima. Move them, then start ukai again";
const MOVE_INCLUDES: &str =
    "An `include` in ukai.luau that begins with `ukai/` has to begin with `plugins/` then";

/// makima's directories, and those of ukai.
struct Places {
    config: [PathBuf; 2],
    state: [PathBuf; 2],
}

/// What still is where it was, and where it belongs. What is in the new place already counts, whatever
/// the old one has.
fn left_behind(places: &Places) -> Vec<(PathBuf, PathBuf)> {
    let Places { config, state } = places;
    let moved = |[old, new]: &[PathBuf; 2], from: &str, to: &str| (old.join(from), new.join(to));
    let all = [
        moved(config, COMPOSITION_FILE, COMPOSITION_FILE),
        moved(config, OLD_PLUGIN_DIR, PLUGIN_DIR),
        moved(state, OLD_SLOTS_DIR, SLOTS_DIR),
    ];
    let is_left = |(old, new): &(PathBuf, PathBuf)| old.exists() && !new.exists();
    all.into_iter().filter(is_left).collect()
}

fn quoted(path: &Path) -> String {
    let path = path.display().to_string();
    match cfg!(windows) {
        true => format!("\"{path}\""),
        false => format!("'{}'", path.replace('\'', "'\\''")),
    }
}

fn told(left: &[(PathBuf, PathBuf)]) -> String {
    let (make, move_it) = match cfg!(windows) {
        true => ("mkdir", "move"),
        false => ("mkdir -p", "mv"),
    };
    let mut text = format!("{MOVE_THEM}:\n");
    let mut folders: Vec<&Path> = left.iter().filter_map(|(_, new)| new.parent()).collect();
    folders.dedup();
    for folder in folders.into_iter().filter(|folder| !folder.exists()) {
        let _ = write!(text, "\n  {make} {}", quoted(folder));
    }
    for (old, new) in left {
        let _ = write!(text, "\n  {move_it} {} {}", quoted(old), quoted(new));
    }
    let _ = write!(text, "\n\n{MOVE_INCLUDES}.");
    text
}

/// Fails with what to move where, if anything is left in makima's directories.
pub(crate) fn check(state: &StateDir) -> Result<()> {
    let left = left_behind(&Places {
        config: [paths::config_dir()?, dirs::config_dir()?],
        state: [state.path().to_owned(), dirs::state_dir(state)],
    });
    if !left.is_empty() {
        bail!(told(&left));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use test_case::test_case;

    use super::*;

    #[test_case(&["config/makima/ukai.luau"], &["ukai/ukai.luau"] ; "the_composition")]
    #[test_case(&["config/makima/ukai/mine.luau"], &["ukai/plugins"] ; "the_plugins")]
    #[test_case(&["config/makima/ukai/mine.luau", "config/ukai/ukai.luau"], &["ukai/plugins"] ; "the_plugins_alone")]
    #[test_case(&["state/makima/ukai-tui/drafts"], &["ukai/tui"] ; "what_was_typed")]
    #[test_case(&["config/makima/ukai.luau", "config/ukai/ukai.luau"], &[] ; "a_copy_that_was_kept")]
    #[test_case(&["config/makima/init.lua", "state/makima/daemon.json"], &[] ; "what_does_not_matter")]
    fn what_was_not_moved_is_named(files: &[&str], expected: &[&str]) {
        let root = tempfile::tempdir().unwrap();
        for file in files {
            let path = root.path().join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "").unwrap();
        }
        let at = |kind: &str| ["makima", "ukai"].map(|app| root.path().join(kind).join(app));
        let left = left_behind(&Places {
            config: at("config"),
            state: at("state"),
        });
        assert_eq!(left.len(), expected.len(), "{left:?}");
        for ((old, new), expected) in left.iter().zip(expected) {
            assert!(new.ends_with(expected), "{}", new.display());
            let told = told(&left);
            assert!(told.contains(&quoted(old)) && told.contains(&quoted(new)));
            assert!(told.starts_with(MOVE_THEM), "{told}");
        }
    }
}
