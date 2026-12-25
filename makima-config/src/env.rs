use std::collections::HashMap;
use std::path::Path;

use crate::locations::{ENV_FILE, existing_global_file};
use crate::project::{GatedFile, ProjectConfig};

/// Expand `${VAR}` references in a config value from the process environment.
/// A variable that is unset OR set to empty fails with `Err(var)`, so callers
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
                let var = &after[..end];
                match std::env::var(var) {
                    Ok(v) if !v.is_empty() => out.push_str(&v),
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

    use super::*;
    use crate::locations::PROJECT_DIR;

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
