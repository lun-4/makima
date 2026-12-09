//! Path resolution and directory walks for tools and the Lua fs host. Every
//! relative path resolves against a cwd the caller passes; nothing here reads
//! the process cwd.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::SystemTime;

use ignore::WalkBuilder;
use ignore::overrides::OverrideBuilder;

const INVALID_GLOB: &str = "invalid glob pattern";
const NO_HOME: &str = "cannot expand ~: HOME not set";

static HOME: LazyLock<Option<PathBuf>> = LazyLock::new(makima_storage::paths::home);

/// Expands `~` and joins a relative {path} onto {cwd}.
pub fn resolve_path(path: &str, cwd: &Path) -> Result<String, String> {
    let expanded = if let Some(rest) = path.strip_prefix("~/") {
        let home = HOME.as_deref().ok_or(NO_HOME)?;
        home.join(rest).to_string_lossy().into_owned()
    } else if path == "~" {
        let home = HOME.as_deref().ok_or(NO_HOME)?;
        home.to_string_lossy().into_owned()
    } else {
        path.to_string()
    };

    if Path::new(&expanded).is_relative() {
        Ok(cwd.join(&expanded).to_string_lossy().into_owned())
    } else {
        Ok(expanded)
    }
}

/// The root a search starts from: {path} resolved, or {cwd} itself.
pub fn resolve_search_path(path: Option<&str>, cwd: &Path) -> Result<String, String> {
    match path {
        Some(path) => resolve_path(path, cwd),
        None => Ok(cwd.to_string_lossy().into_owned()),
    }
}

/// {path} as a person reads it: relative to {cwd}, else `~/`-relative, else
/// unchanged.
pub fn relative_path(path: &str, cwd: &Path) -> String {
    let path_ref = Path::new(path);
    if let Ok(rel) = path_ref.strip_prefix(cwd) {
        return format_rel("", ".", rel);
    }
    if let Some(home) = HOME.as_deref()
        && let Ok(rel) = path_ref.strip_prefix(home)
    {
        return format_rel("~/", "~", rel);
    }
    path.to_string()
}

fn format_rel(prefix: &str, fallback: &str, rel: &Path) -> String {
    let s = rel.to_string_lossy();
    if s.is_empty() {
        fallback.into()
    } else {
        format!("{prefix}{s}")
    }
}

pub fn walk_builder(root: &str, patterns: &[&str]) -> Result<WalkBuilder, String> {
    walk_builder_opts(root, patterns, true)
}

/// `.git` is always excluded, even when `gitignore` is false.
pub fn walk_builder_opts(
    root: &str,
    patterns: &[&str],
    gitignore: bool,
) -> Result<WalkBuilder, String> {
    let mut ob = OverrideBuilder::new(root);
    for p in patterns {
        ob.add(p).map_err(|e| format!("{INVALID_GLOB}: {e}"))?;
    }
    let overrides = ob.build().map_err(|e| format!("{INVALID_GLOB}: {e}"))?;

    let mut wb = WalkBuilder::new(root);
    wb.hidden(false)
        .require_git(false)
        .filter_entry(|entry| entry.file_name() != ".git");
    if !patterns.is_empty() {
        wb.overrides(overrides);
    }
    if !gitignore {
        wb.ignore(false)
            .git_ignore(false)
            .git_global(false)
            .git_exclude(false);
    }
    Ok(wb)
}

/// The modification time, or the epoch when it cannot be read, so files
/// without one sort last.
pub fn mtime(path: &Path) -> SystemTime {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    fn collect(wb: WalkBuilder, root: &Path) -> Vec<String> {
        wb.build()
            .flatten()
            .filter(|e| e.file_type().is_some_and(|ft| ft.is_file()))
            .map(|e| {
                e.path()
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect()
    }

    #[test]
    fn walk_builder_excludes_dot_git_shows_dotfiles_and_filters_globs() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();

        fs::create_dir_all(root.join(".git/objects")).unwrap();
        fs::write(root.join(".git/config"), "stuff").unwrap();
        fs::write(root.join(".git/objects/abc123"), "blob").unwrap();
        fs::write(root.join(".env"), "SECRET=42").unwrap();
        fs::write(root.join("lib.rs"), "pub fn foo() {}").unwrap();
        fs::write(root.join("main.py"), "print('hi')").unwrap();

        let root_str = root.to_string_lossy();
        let all = collect(walk_builder(&root_str, &[]).unwrap(), root);
        assert!(all.contains(&"lib.rs".into()));
        assert!(all.contains(&".env".into()), "dotfiles must be shown");
        assert!(
            !all.iter().any(|p| p.starts_with(".git")),
            ".git must be excluded"
        );

        let rs_only = collect(walk_builder(&root_str, &["*.rs"]).unwrap(), root);
        assert!(rs_only.contains(&"lib.rs".into()));
        assert!(!rs_only.contains(&"main.py".into()), "glob must filter");
        assert!(!rs_only.iter().any(|p| p.starts_with(".git")));
    }

    #[test]
    fn walk_builder_opts_gitignore_false_includes_ignored() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path();

        fs::create_dir(root.join(".git")).unwrap();
        fs::write(root.join(".gitignore"), "*.log\n").unwrap();
        fs::write(root.join("test.log"), "log data").unwrap();
        fs::write(root.join("test.txt"), "text data").unwrap();

        let root_str = root.to_string_lossy();
        let with_ignored = collect(walk_builder_opts(&root_str, &[], false).unwrap(), root);
        assert!(
            with_ignored.contains(&"test.log".into()),
            "{with_ignored:?}"
        );
        assert!(
            with_ignored.contains(&"test.txt".into()),
            "{with_ignored:?}"
        );
        assert!(
            !with_ignored.iter().any(|p| p.starts_with(".git/")),
            ".git must be excluded even with gitignore=false, got: {with_ignored:?}"
        );

        let without_ignored = collect(walk_builder_opts(&root_str, &[], true).unwrap(), root);
        assert!(
            !without_ignored.contains(&"test.log".into()),
            "{without_ignored:?}"
        );
        assert!(
            without_ignored.contains(&"test.txt".into()),
            "{without_ignored:?}"
        );
    }

    #[test]
    fn walk_builder_invalid_pattern_returns_error() {
        let tmp = TempDir::new().unwrap();
        let root_str = tmp.path().to_string_lossy();
        let err = walk_builder(&root_str, &["["]).unwrap_err();
        assert!(err.starts_with(INVALID_GLOB), "got: {err}");
    }

    #[test]
    fn relative_path_cases() {
        let cwd = TempDir::new().unwrap();
        let cwd = cwd.path();
        let home = makima_storage::paths::home().unwrap();

        let cases: &[(&str, &str)] = &[
            (&format!("{}/src/main.rs", cwd.display()), "src/main.rs"),
            (&cwd.to_string_lossy(), "."),
            (
                &format!("{}/.config/something.toml", home.display()),
                "~/.config/something.toml",
            ),
            ("/etc/hosts", "/etc/hosts"),
        ];
        for (input, expected) in cases {
            assert_eq!(relative_path(input, cwd), *expected, "input: {input}");
        }

        let no_partial = format!("{}sibling/file.txt", home.display());
        assert_eq!(relative_path(&no_partial, cwd), no_partial);
    }

    #[test]
    fn resolve_path_cases() {
        let cwd = TempDir::new().unwrap();
        let cwd = cwd.path();
        let home = makima_storage::paths::home().unwrap();

        assert_eq!(
            resolve_path("~/foo/bar", cwd).unwrap(),
            home.join("foo/bar").to_string_lossy()
        );
        assert_eq!(resolve_path("~", cwd).unwrap(), home.to_string_lossy());
        assert_eq!(
            resolve_path("src/main.rs", cwd).unwrap(),
            cwd.join("src/main.rs").to_string_lossy()
        );
        assert_eq!(
            resolve_search_path(None, cwd).unwrap(),
            cwd.to_string_lossy()
        );

        // `/etc/hosts` is root-relative on Windows (no drive prefix), so it
        // joins onto the cwd's drive.
        #[cfg(windows)]
        {
            #[allow(clippy::join_absolute_paths)]
            let expected = cwd.join("/etc/hosts");
            assert_eq!(
                resolve_path("/etc/hosts", cwd).unwrap(),
                expected.to_string_lossy()
            );
        }
        #[cfg(not(windows))]
        assert_eq!(resolve_path("/etc/hosts", cwd).unwrap(), "/etc/hosts");
    }
}
