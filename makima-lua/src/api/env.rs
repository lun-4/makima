use std::path::PathBuf;

use makima_agent::shell::ResolvedShell;
use makima_config::{ProjectConfig, Shell};
use makima_lua_macro::{lua_fn, lua_table};
use makima_storage::StateDir;
use mlua::Lua;

use crate::plugin_permissions::PluginPermissions;

pub(crate) struct StateDirOverride(pub(crate) PathBuf);

pub(crate) struct ProvidersFileOverride(pub(crate) PathBuf);

/// Present when makima was started with `--no-project`.
pub(crate) struct NoProject;

/// The state directory this host writes to: the override a test or embedder
/// installed, or the user's.
pub(crate) fn host_state_dir(lua: &Lua) -> Result<StateDir, String> {
    match lua.app_data_ref::<StateDirOverride>() {
        Some(dir) => Ok(StateDir::from_path(dir.0.clone())),
        None => StateDir::resolve().map_err(|error| error.to_string()),
    }
}

/// The `providers.toml` this host reads and writes: the override a test
/// installed, or the user's.
pub(crate) fn host_providers_file(lua: &Lua) -> PathBuf {
    match lua.app_data_ref::<ProvidersFileOverride>() {
        Some(path) => path.0.clone(),
        None => makima_config::providers::file_path(),
    }
}

fn utf8(p: PathBuf) -> Option<String> {
    p.into_os_string().into_string().ok()
}

/// Return the directory where makima stores runtime state (sessions, auth tokens, etc.).
/// Typically something like `~/.local/state/makima`.
///
/// @return (string?) State directory path, or nil if it cannot be determined.
/// @example
/// local dir = makima.env.state_dir()
#[lua_fn(guard = Env)]
fn state_dir(lua: &Lua) -> mlua::Result<Option<String>> {
    if let Some(path) = lua.app_data_ref::<StateDirOverride>() {
        return Ok(utf8(path.0.clone()));
    }
    Ok(makima_storage::paths::state_dir().ok().and_then(utf8))
}

/// Return the directory where makima looks for user configuration files.
/// Typically something like `~/.config/makima`.
///
/// @return (string?) Config directory path, or nil if it cannot be determined.
/// @example
/// local dir = makima.env.config_dir()
#[lua_fn(guard = Env)]
fn config_dir(_lua: &Lua) -> mlua::Result<Option<String>> {
    Ok(makima_storage::paths::config_dir().ok().and_then(utf8))
}

/// Return the directory where makima writes its log files (`makima.log`).
/// Typically something like `~/.local/logs/makima`.
///
/// @return (string?) Logs directory path, or nil if it cannot be determined.
/// @example
/// local dir = makima.env.logs_dir()
#[lua_fn(guard = Env)]
fn logs_dir(_lua: &Lua) -> mlua::Result<Option<String>> {
    Ok(makima_storage::paths::logs_dir().ok().and_then(utf8))
}

/// Return the directory where makima keeps caches it can rebuild, such as
/// downloaded catalogs. Typically something like `~/.cache/makima`.
///
/// @return (string?) Cache directory path, or nil if it cannot be determined.
/// @example
/// local dir = makima.env.cache_dir()
#[lua_fn(guard = Env)]
fn cache_dir(_lua: &Lua) -> mlua::Result<Option<String>> {
    Ok(makima_storage::paths::cache_dir().ok().and_then(utf8))
}

/// Whether makima was started with `--no-project`. A plugin that reads files
/// from the project's `.makima` directory should skip them when this is true.
///
/// @return (boolean) `true` under `--no-project`.
/// @example
/// if not makima.env.no_project() then
///   scan(".makima/skills")
/// end
#[lua_fn(guard = Env)]
fn no_project(lua: &Lua) -> mlua::Result<bool> {
    Ok(lua.app_data_ref::<NoProject>().is_some())
}

/// The root of the project {dir} belongs to, where makima reads its `.makima`
/// directory and `AGENTS.local.md`: the top of its git checkout, or {dir}
/// itself outside one. A repository in the home directory is no project root.
///
/// @param dir string Absolute directory path.
/// @return (string?) The project root, or nil if it is not valid UTF-8.
/// @example
/// local root = makima.env.project_root(makima.uv.cwd())
#[lua_fn(guard = FsRead)]
async fn project_root(_lua: Lua, dir: String) -> mlua::Result<Option<String>> {
    let root = smol::unblock(move || {
        ProjectConfig::discover(dir.as_ref())
            .config_root()
            .to_path_buf()
    })
    .await;
    Ok(utf8(root))
}

/// Which shell `makima.fn.jobstart` and the `bash` tool run on Windows:
/// `"bash"`, `"cmd"` or `"powershell"`. Always `"bash"` elsewhere. When
/// `agent.shell` is a path, it names how the program is called, not which
/// language it reads: `cmd.exe` returns `"cmd"`, `powershell.exe` and
/// `pwsh.exe` return `"powershell"`, and any other program returns `"bash"`
/// and is called with `-c`.
///
/// A plugin that builds command text should match this: quoting, syntax
/// highlighting and command parsing all follow the shell that will run it.
///
/// @return (string) The shell name.
/// @example
/// if makima.env.shell() ~= "bash" then
///   return { llm_output = "this tool needs bash", is_error = true }
/// end
#[lua_fn(guard = Env)]
fn shell(lua: &Lua) -> mlua::Result<&'static str> {
    Ok(resolved_shell(lua).name())
}

pub(crate) fn uses_native_windows_shell(lua: &Lua, tool: &str) -> bool {
    tool == "bash" && matches!(resolved_shell(lua).name(), "cmd" | "powershell")
}

pub(crate) fn resolved_shell(lua: &Lua) -> ResolvedShell {
    lua.app_data_ref::<ResolvedShell>()
        .map(|shell| shell.clone())
        .unwrap_or_else(|| {
            lua.app_data_ref::<Shell>()
                .map(|shell| shell.clone())
                .unwrap_or_default()
                .into()
        })
}

lua_table! {
    /// Paths to makima's own directories (config, state, logs, cache), and whether
    /// the project's `.makima` directory is off limits.
    ///
    /// Use these to locate config files or persistent state without hard-coding paths.
    ///
    /// ```lua
    /// local cfg = makima.env.config_dir()
    /// ```
    "makima.env" => pub(crate) fn create_env_table(perms: &PluginPermissions), DOCS [
        state_dir(perms), config_dir(perms), logs_dir(perms), cache_dir(perms),
        project_root(perms), no_project(perms), shell(perms),
    ]
}

#[cfg(test)]
mod tests {
    use super::shell;
    use makima_config::Shell;
    use mlua::Lua;
    use test_case::test_case;

    #[test_case(Shell::Cmd, "cmd"; "cmd")]
    #[test_case(Shell::Powershell, "powershell"; "powershell")]
    fn shell_reflects_platform_and_config(configured: Shell, windows_shell: &str) {
        let lua = Lua::new();
        lua.set_app_data(configured);
        let expected = if cfg!(windows) { windows_shell } else { "bash" };
        assert_eq!(shell(&lua).unwrap(), expected);
    }
}
