use std::collections::HashMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::locations::{ENV_FILE, existing_global_file};
use crate::project::{GatedFile, ProjectConfig};

const DEFAULT_SEPARATOR: &str = ":-";

/// Expand `${VAR}` references in a config value from the process environment.
/// A variable that is unset OR set to empty becomes the `default` of
/// `${VAR:-default}`. Without one it fails with `Err(var)`, so callers
/// reject the whole value instead of sending a partially expanded one (e.g.
/// `Bearer ` with nothing after it). An unterminated `${` passes through
/// literally; there is no escape syntax for a literal `${`.
pub fn expand_env(value: &str) -> Result<String, String> {
    let mut out = String::with_capacity(value.len());
    let mut rest = value;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        match after.find('}') {
            Some(end) => {
                let (var, default) = match after[..end].split_once(DEFAULT_SEPARATOR) {
                    Some((var, default)) => (var, Some(default)),
                    None => (&after[..end], None),
                };
                match (std::env::var(var), default) {
                    (Ok(v), _) if !v.is_empty() => out.push_str(&v),
                    (_, Some(default)) => out.push_str(default),
                    _ => return Err(var.to_string()),
                }
                rest = &after[end + 1..];
            }
            None => {
                out.push_str(&rest[start..]);
                rest = "";
            }
        }
    }
    out.push_str(rest);
    Ok(out)
}

/// Variables that a client on the user's terminal reads itself. A `.env` file may set them as well,
/// and only a worker loads those files, so the worker passes these on. None of them is a secret:
/// everything else in the file stays with the worker.
pub const CLIENT_VARS: [&str; 7] = [
    "VISUAL",
    "EDITOR",
    "BROWSER",
    "COLORTERM",
    "MAKIMA_TRUECOLOR",
    "MAKIMA_LOG",
    "RUST_LOG",
];

/// What [`CLIENT_VARS`] are for a client, which has an environment of its own too.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ClientEnv(HashMap<String, String>);

impl ClientEnv {
    /// Those of this process, which has loaded the `.env` files that count.
    pub fn of_process() -> Self {
        let vars = CLIENT_VARS.iter();
        Self(
            vars.filter_map(|name| Some(((*name).to_owned(), std::env::var(name).ok()?)))
                .collect(),
        )
    }

    /// Those of the global `.env`, for a client without a worker on this machine.
    pub fn of_global_file() -> Self {
        let mut vars = HashMap::new();
        if let Some(path) = existing_global_file(ENV_FILE) {
            collect_env_vars(&path, &mut vars);
        }
        vars.retain(|name, _| CLIENT_VARS.contains(&name.as_str()));
        Self(vars)
    }

    /// The environment of the process wins, as over a `.env` file.
    pub fn var(&self, name: &str) -> Option<String> {
        std::env::var(name)
            .ok()
            .or_else(|| self.0.get(name).cloned())
    }

    /// What only the files say, for a program that the client starts.
    pub fn unset_in_process(&self, name: &str) -> Option<&str> {
        let value = self.0.get(name)?;
        std::env::var_os(name).is_none().then_some(value.as_str())
    }
}

pub fn load_env_files(project_config: &ProjectConfig) {
    load_env_files_with_global(existing_global_file(ENV_FILE).as_deref(), project_config);
}

fn load_env_files_with_global(global_env: Option<&Path>, project_config: &ProjectConfig) {
    let mut vars = HashMap::new();
    if let Some(path) = global_env {
        collect_env_vars(path, &mut vars);
    }
    if let Some(path) = project_config.gated_path(GatedFile::Env) {
        collect_env_vars(&path, &mut vars);
    }

    for (key, value) in vars {
        if std::env::var_os(&key).is_none() {
            // SAFETY: at startup, before any async runtime. The thread that
            // watches for signals does not read the environment.
            unsafe { std::env::set_var(&key, &value) };
        }
    }
}

fn collect_env_vars(path: &Path, vars: &mut HashMap<String, String>) {
    let Ok(iter) = dotenvy::from_path_iter(path) else {
        return;
    };
    for item in iter.flatten() {
        vars.insert(item.0, item.1);
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::TempDir;
    use test_case::test_case;

    use super::*;
    use crate::locations::PROJECT_DIR;

    #[test_case("a ${MAKIMA_UNSET_VAR:-b} c", Ok("a b c") ; "default_fills_an_unset_variable")]
    #[test_case("${MAKIMA_UNSET_VAR:-}", Ok("") ; "empty_default")]
    #[test_case("${MAKIMA_UNSET_VAR}", Err("MAKIMA_UNSET_VAR") ; "unset_without_default")]
    fn expand_env_defaults(input: &str, expected: Result<&str, &str>) {
        let expanded = expand_env(input);
        assert_eq!(expanded.as_deref().map_err(String::as_str), expected);
    }

    #[test]
    fn env_file_precedence() {
        const GLOBAL_ONLY: &str = "TEST_MAKIMA_GLOBAL_ONLY";
        const PROJECT_SHADOWS: &str = "TEST_MAKIMA_PROJECT_SHADOWS";
        const PROCESS_WINS: &str = "TEST_MAKIMA_PROCESS_WINS";

        let dir = TempDir::new().unwrap();
        let global = dir.path().join(".config/makima");
        fs::create_dir_all(&global).unwrap();
        fs::write(
            global.join(ENV_FILE),
            format!("{GLOBAL_ONLY}=global\n{PROJECT_SHADOWS}=global\n{PROCESS_WINS}=global"),
        )
        .unwrap();

        let makima_dir = dir.path().join(PROJECT_DIR);
        fs::create_dir_all(&makima_dir).unwrap();
        fs::write(
            makima_dir.join(ENV_FILE),
            format!("{PROJECT_SHADOWS}=project\n{PROCESS_WINS}=project"),
        )
        .unwrap();

        unsafe {
            std::env::remove_var(GLOBAL_ONLY);
            std::env::remove_var(PROJECT_SHADOWS);
            std::env::set_var(PROCESS_WINS, "process");
        }

        load_env_files_with_global(
            Some(&global.join(ENV_FILE)),
            &ProjectConfig::for_project(dir.path()),
        );

        assert_eq!(std::env::var(GLOBAL_ONLY).unwrap(), "global");
        assert_eq!(std::env::var(PROJECT_SHADOWS).unwrap(), "project");
        assert_eq!(std::env::var(PROCESS_WINS).unwrap(), "process");

        unsafe {
            std::env::remove_var(GLOBAL_ONLY);
            std::env::remove_var(PROJECT_SHADOWS);
            std::env::remove_var(PROCESS_WINS);
        }
    }
}
