use std::collections::HashMap;
use std::env::consts::{ARCH, OS};

use makima_lua_macro::{lua_fn, lua_table};
use mlua::{Lua, Result as LuaResult};
use serde::Serialize;

use crate::api::util::lua_serde::into_lua_serde;
use crate::plugin_permissions::PluginPermissions;

#[derive(Serialize)]
struct Uname {
    sysname: &'static str,
    machine: &'static str,
}

into_lua_serde!(Uname);

/// libuv's `sysname` for the operating system makima was built for.
fn sysname(os: &'static str) -> &'static str {
    match os {
        "linux" => "Linux",
        "macos" => "Darwin",
        "windows" => "Windows_NT",
        "freebsd" => "FreeBSD",
        "netbsd" => "NetBSD",
        "openbsd" => "OpenBSD",
        other => other,
    }
}

/// Return the current working directory as an absolute path. Like `vim.uv.cwd`.
///
/// @return (string?) Current working directory, or nil if it cannot be determined.
/// @example
/// local cwd = makima.uv.cwd()
/// if cwd then print("working in: " .. cwd) end
#[lua_fn(guard = Env)]
fn cwd(_lua: &Lua) -> LuaResult<Option<String>> {
    Ok(std::env::current_dir()
        .ok()
        .and_then(|p| p.to_str().map(String::from)))
}

/// Return the current user's home directory. Like `vim.uv.os_homedir`.
///
/// @return (string?) Home directory path, or nil if it cannot be determined.
/// @example
/// local home = makima.uv.os_homedir() -- e.g. "/home/user"
#[lua_fn(guard = Env)]
fn os_homedir(_lua: &Lua) -> LuaResult<Option<String>> {
    Ok(makima_storage::paths::home().and_then(|p| p.to_str().map(String::from)))
}

/// Look up the environment variable {name}. Like `vim.uv.os_getenv`.
/// Returns nil when the variable is not set.
///
/// @param name string Name of the environment variable.
/// @return (string?) Variable value, or nil if not set.
/// @example
/// local editor = makima.uv.os_getenv("EDITOR") or "vi"
#[lua_fn(guard = Env)]
fn os_getenv(_lua: &Lua, name: String) -> LuaResult<Option<String>> {
    Ok(std::env::var(&name).ok())
}

/// Every environment variable of the makima process, keyed by name. Like
/// `vim.uv.os_environ`. Variables whose name or value is not valid UTF-8
/// are left out.
///
/// @return (table) `{ NAME = "value" }` for each variable.
/// @example
/// for name, value in pairs(makima.uv.os_environ()) do
///   print(name .. "=" .. value)
/// end
#[lua_fn(guard = Env)]
fn os_environ(_lua: &Lua) -> LuaResult<HashMap<String, String>> {
    Ok(std::env::vars_os()
        .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
        .collect())
}

/// The operating system and CPU architecture makima was built for. Like
/// `vim.uv.os_uname`, without `release` and `version`.
///
/// @return (table) `{ sysname, machine }`, such as `{ sysname = "Linux", machine = "x86_64" }`.
/// @example
/// local uname = makima.uv.os_uname()
/// print(uname.sysname .. " " .. uname.machine) -- Darwin aarch64
#[lua_fn]
fn os_uname(_lua: &Lua) -> LuaResult<Uname> {
    Ok(Uname {
        sysname: sysname(OS),
        machine: ARCH,
    })
}

lua_table! {
    /// System and environment utilities, modelled after `vim.uv`.
    ///
    /// Provides access to the working directory, home directory, environment
    /// variables and the system name. None of these functions throw.
    ///
    /// ```lua
    /// local home = makima.uv.os_homedir()
    /// ```
    "makima.uv" => pub(crate) fn create_uv_table(perms: &PluginPermissions), DOCS [
        cwd(perms), os_homedir(perms), os_getenv(perms), os_environ(perms), os_uname,
    ]
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case("linux", "Linux" ; "linux")]
    #[test_case("macos", "Darwin" ; "macos")]
    #[test_case("windows", "Windows_NT" ; "windows")]
    #[test_case("haiku", "haiku" ; "unknown_passes_through")]
    fn sysname_matches_libuv(os: &'static str, expected: &str) {
        assert_eq!(sysname(os), expected);
    }
}
