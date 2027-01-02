//! `makima.fs` — the plugin-facing file-system namespace.
//!
//! All I/O dispatches through the [`FsBackend`] trait: [`RealFs`] is the
//! production backend (real disk, symlinks, gitignore, permissions);
//! `InMemoryFs` (debug builds only) is the hermetic test
//! backend, a deliberately dumb `BTreeMap` model — no symlinks, no
//! gitignore, no permissions, and file mtime is an insertion counter.
//! Behavior tests must not rely on real-filesystem vagaries; those belong
//! in the real-backend suite below.

#[cfg(debug_assertions)]
mod in_memory;
mod real;
mod window;

#[cfg(test)]
pub(crate) use real::mutate as mutate_for_test;

use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::time::UNIX_EPOCH;

use makima_agent::GrepFileEntry;
use makima_agent::tools::grep::GrepParams;
use makima_lua_macro::{lua_fn, lua_table};
use makima_storage::paths::expand_tilde;
use mlua::{Buffer, Error as LuaError, Lua, Result as LuaResult, String as LuaString, Value};
use serde::{Deserialize, Serialize};

use crate::api::util::convert::bytes_arg;
use crate::api::util::lua_serde::{
    LuaStringish, OneOrMany, from_lua, from_lua_serde, into_lua_serde, to_lua,
};
use crate::api::util::pair::{Pair, err_pair, pair, try_pair};
use crate::plugin_permissions::PluginPermissions;
use crate::runtime::{LUA_MEMORY_LIMIT, validate_fs_mutation};

#[cfg(debug_assertions)]
pub use in_memory::{InMemoryFs, InMemoryOffloadBackend};
pub use real::RealFs;
#[cfg(debug_assertions)]
pub use window::MAX_READ_BYTES;
pub use window::{ByteWindow, LineWindow};

/// `dir` entry type tags, shared by both backends and asserted by tests.
pub(crate) const TYPE_FILE: &str = "file";
pub(crate) const TYPE_DIRECTORY: &str = "directory";
pub(crate) const TYPE_LINK: &str = "link";
pub(crate) const TYPE_UNKNOWN: &str = "unknown";

/// `dir` error prefixes, shared by both backends and asserted by tests.
pub(crate) const DIR_MISSING_PREFIX: &str = "dir: path does not exist: ";
pub(crate) const DIR_NOT_A_DIR_PREFIX: &str = "dir: not a directory: ";
const NO_FS_BACKEND: &str = "makima.fs: this Lua state has no file system backend";
const ROOT_MARKER_ERR: &str = "fs.root: marker must be a string or list of strings";
const GLOB_PATTERNS_ERR: &str = "glob: patterns must be a string or array of strings";
const SORT_MTIME: &str = "mtime";
const DEFAULT_DIR_DEPTH: u32 = 1;
/// How many times its size a read should find free: plugins split and join
/// what they read, and those copies come on top of it.
const READ_ROOM_FACTOR: usize = 4;
pub const READ_MEMORY_ERR: &str = "not enough memory left in the plugin VM for this read";

/// Metadata as seen by plugins.
#[derive(Debug)]
pub struct FsMeta {
    pub size: u64,
    pub is_file: bool,
    pub is_dir: bool,
    /// The path itself is a symbolic link; the other fields are of its target.
    pub is_symlink: bool,
    /// A file that its owner, group or others may run. Always false where
    /// files have no such bit.
    pub executable: bool,
    pub mtime: Option<std::time::SystemTime>,
}

/// Backend failure: a real I/O error, or a plain message the wrappers
/// surface verbatim (e.g. the `dir:` prefixes).
#[derive(thiserror::Error, Debug)]
pub enum FsError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Message(String),
}

/// Object-safe async return: a boxed future borrowing from `&self` only.
pub(crate) type BoxFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// All methods return a boxed future so the trait stays object-safe; a
/// backend that performs blocking I/O hops to a thread pool itself
/// (`RealFs` uses `smol::unblock`).
pub trait FsBackend: Send + Sync + std::any::Any {
    fn read(&self, path: PathBuf, window: LineWindow) -> BoxFuture<'_, std::io::Result<String>>;
    fn read_bytes(
        &self,
        path: PathBuf,
        window: ByteWindow,
    ) -> BoxFuture<'_, std::io::Result<Vec<u8>>>;
    fn stat(&self, path: PathBuf) -> BoxFuture<'_, std::io::Result<FsMeta>>;
    fn write(&self, path: PathBuf, content: Vec<u8>) -> BoxFuture<'_, std::io::Result<()>>;
    fn atomic_write(
        &self,
        path: PathBuf,
        content: Vec<u8>,
        executable: bool,
    ) -> BoxFuture<'_, std::io::Result<()>>;
    fn rm(&self, path: PathBuf, recursive: bool, force: bool)
    -> BoxFuture<'_, std::io::Result<()>>;
    fn mkdir(&self, path: PathBuf, parents: bool) -> BoxFuture<'_, std::io::Result<()>>;
    fn dir(
        &self,
        path: PathBuf,
        max_depth: u32,
    ) -> BoxFuture<'_, Result<Vec<(String, &'static str)>, FsError>>;
    fn glob(
        &self,
        patterns: Vec<String>,
        path: Option<String>,
        limit: Option<usize>,
        gitignore: bool,
        sort_mtime: bool,
    ) -> BoxFuture<'_, Result<Vec<String>, FsError>>;
    fn grep(
        &self,
        params: GrepParams,
    ) -> BoxFuture<'_, Result<(PathBuf, Vec<GrepFileEntry>), FsError>>;
}

/// What `metadata` returns; `mtime` is fractional seconds since the Unix epoch.
#[derive(Serialize)]
struct Metadata {
    size: u64,
    is_file: bool,
    is_dir: bool,
    is_symlink: bool,
    executable: bool,
    mtime: Option<f64>,
}

into_lua_serde!(Metadata, DirEntry);

impl From<FsMeta> for Metadata {
    fn from(meta: FsMeta) -> Self {
        Self {
            size: meta.size,
            is_file: meta.is_file,
            is_dir: meta.is_dir,
            is_symlink: meta.is_symlink,
            executable: meta.executable,
            mtime: meta
                .mtime
                .and_then(|mtime| mtime.duration_since(UNIX_EPOCH).ok())
                .map(|since| since.as_secs_f64()),
        }
    }
}

/// `{name, type}`, a `dir` entry.
#[derive(Serialize)]
struct DirEntry(String, &'static str);

#[derive(Default, Deserialize)]
struct ReadOpts {
    offset: Option<i64>,
    limit: Option<u64>,
}

#[derive(Default, Deserialize)]
struct ReadBytesOpts {
    offset: Option<i64>,
    len: Option<u64>,
}

impl From<ReadOpts> for LineWindow {
    fn from(opts: ReadOpts) -> Self {
        Self {
            offset: opts.offset.filter(|offset| *offset != 0).unwrap_or(1),
            limit: opts.limit.filter(|limit| *limit > 0),
        }
    }
}

impl From<ReadBytesOpts> for ByteWindow {
    fn from(opts: ReadBytesOpts) -> Self {
        Self {
            offset: opts.offset.unwrap_or_default(),
            len: opts.len,
        }
    }
}

#[derive(Deserialize)]
struct DirOpts {
    depth: Option<u32>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RmOpts {
    recursive: bool,
    force: bool,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct AtomicWriteOpts {
    executable: bool,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct MkdirOpts {
    parents: bool,
}

#[derive(Default, Deserialize)]
struct GlobOpts {
    path: Option<String>,
    limit: Option<usize>,
    gitignore: Option<bool>,
    sort: Option<String>,
}

#[derive(Default, Deserialize)]
struct GrepOpts {
    path: Option<String>,
    include: Option<String>,
    context_before: Option<usize>,
    context_after: Option<usize>,
    limit: Option<usize>,
    #[serde(default)]
    unlimited: bool,
    max_line_bytes: Option<usize>,
}

from_lua_serde!(
    ReadOpts,
    ReadBytesOpts,
    DirOpts,
    RmOpts,
    AtomicWriteOpts,
    MkdirOpts,
    GlobOpts,
    GrepOpts
);

impl GrepOpts {
    fn into_params(self, pattern: String) -> GrepParams {
        let mut params = GrepParams::new(pattern);
        params.path = self.path;
        params.include = self.include;
        params.context_before = self.context_before.unwrap_or(params.context_before);
        params.context_after = self.context_after.unwrap_or(params.context_after);
        params.limit = match self.limit {
            Some(limit) => limit,
            None if self.unlimited => usize::MAX,
            None => params.limit,
        };
        params.max_line_bytes = self.max_line_bytes.unwrap_or(params.max_line_bytes);
        params
    }
}

/// A string or a list of strings, rejected with `err` when it is neither.
fn string_list(value: Value, err: &str) -> LuaResult<Vec<String>> {
    if value.is_integer() || value.is_number() {
        return Err(mlua::Error::runtime(err));
    }
    from_lua::<OneOrMany<LuaStringish>>(value)
        .map(|OneOrMany(items)| items.into_iter().map(String::from).collect())
        .map_err(|cause| mlua::Error::runtime(format!("{err}: {cause}")))
}

pub(crate) struct FsBackendHandle(pub(crate) std::sync::Arc<dyn FsBackend>);

pub(crate) fn backend(lua: &Lua) -> LuaResult<std::sync::Arc<dyn FsBackend>> {
    lua.app_data_ref::<FsBackendHandle>()
        .map(|h| std::sync::Arc::clone(&h.0))
        .ok_or_else(|| mlua::Error::runtime(NO_FS_BACKEND))
}

fn make_absolute(path: &str) -> LuaResult<PathBuf> {
    let p = expand_tilde(Path::new(path));
    if p.is_absolute() {
        Ok(p)
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(&p))
            .map_err(|e| mlua::Error::runtime(format!("cannot resolve cwd: {e}")))
    }
}

fn path_to_string(p: &Path) -> LuaResult<String> {
    p.to_str()
        .map(|s| s.to_owned())
        .ok_or_else(|| mlua::Error::runtime("non-utf8 path"))
}

/// Creates the Lua value for a read of {len} bytes. Luau refuses an allocation
/// past the memory limit without collecting garbage first, so earlier reads
/// nobody holds any more would fail this one, or the next plugin's work.
fn read_into_vm<T>(
    lua: &Lua,
    len: usize,
    create: impl FnOnce() -> LuaResult<T>,
) -> LuaResult<Pair<T>> {
    if lua.used_memory() + READ_ROOM_FACTOR * len > LUA_MEMORY_LIMIT {
        lua.gc_collect()?;
    }
    match create() {
        Ok(value) => Ok((Some(value), None)),
        Err(LuaError::MemoryError(_)) => Ok(err_pair(READ_MEMORY_ERR)),
        Err(error) => Err(error),
    }
}

/// Read the file at {path} as a UTF-8 string. Pass {opts} to read only some
/// lines, such as the end of a log.
/// Returns nil plus an error message if the text read is over 128 MiB, not
/// valid UTF-8, or more than the plugin VM has room for. Skipped lines do not
/// count, so tailing a huge log works. They do count in a file that reports no
/// size, such as a device, because it may never end.
/// Use `read_bytes` for binary files.
///
/// @param path string Absolute or relative file path. `~/` is expanded to the home directory.
/// @param opts table? `offset` is the 1-based line to start at (default 1, and `0` means 1). A negative value counts back from the end, so `-50` reads the last 50 lines; a trailing newline does not open a new line. An offset past the end returns an empty string. `limit` is the max number of lines, `0` or omitted reads to the end. Lines keep their `\n`.
/// @return (string?, string?) File contents, or nil plus an error message.
/// @example
/// local text, err = makima.fs.read("config.toml")
/// if err then
///   makima.log.warn("could not read config: " .. err)
///   return
/// end
/// local tail = makima.fs.read("server.log", { offset = -50 })
#[lua_fn(guard = FsRead)]
async fn read(lua: Lua, path: String, opts: Option<ReadOpts>) -> LuaResult<Pair<LuaString>> {
    let abs = make_absolute(&path)?;
    let window = opts.unwrap_or_default().into();
    let text = try_pair!(backend(&lua)?.read(abs, window).await);
    read_into_vm(&lua, text.len(), || lua.create_string(&text))
}

/// Read the file at {path} as raw bytes in a Luau buffer. Pass {opts} to read
/// a byte range.
/// Returns nil plus an error message if the bytes read are over 128 MiB or
/// more than the plugin VM has room for.
/// Use it for binary files or data headed for `makima.base64.encode`.
///
/// @param path string Absolute or relative file path. `~/` is expanded to the home directory.
/// @param opts table? `offset` is the 0-based byte to start at (default 0). A negative value counts back from the end, so `-1024` reads the last 1024 bytes. `len` is the max number of bytes, omitted reads to the end.
/// @return (buffer?, string?) File bytes as a Luau buffer, or nil plus an error message.
/// @example
/// local buf, err = makima.fs.read_bytes("image.png")
/// if err then return end
/// local encoded = makima.base64.encode(buf)
/// local header = makima.fs.read_bytes("image.png", { len = 8 })
#[lua_fn(guard = FsRead)]
async fn read_bytes(
    lua: Lua,
    path: String,
    opts: Option<ReadBytesOpts>,
) -> LuaResult<Pair<Buffer>> {
    let abs = make_absolute(&path)?;
    let window = opts.unwrap_or_default().into();
    let bytes = try_pair!(backend(&lua)?.read_bytes(abs, window).await);
    read_into_vm(&lua, bytes.len(), || lua.create_buffer(&bytes))
}

/// Get metadata for the file or directory at {path}.
/// Returns a table with `size` (integer), `is_file` (boolean), `is_dir` (boolean),
/// `is_symlink` (boolean, whether {path} itself is a symbolic link; the other
/// fields describe its target), `executable` (boolean, a file that may be run;
/// always false where files have no such bit), and `mtime` (number, fractional seconds since the Unix epoch; absent when the
/// filesystem does not report a modification time).
/// If {path} does not exist, returns nil with no error.
///
/// @param path string Absolute or relative path.
/// @return (table?, string?) Metadata table, nil if missing, or nil plus an error message.
/// @example
/// local meta = makima.fs.metadata("src/main.rs")
/// if meta and meta.is_file then
///   print("size: " .. meta.size)
/// end
#[lua_fn(guard = FsRead)]
async fn metadata(lua: Lua, path: String) -> LuaResult<Pair<Metadata>> {
    let abs = make_absolute(&path)?;
    let fs = backend(&lua)?;
    match fs.stat(abs).await {
        Ok(meta) => Ok((Some(meta.into()), None)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok((None, None)),
        Err(e) => Ok(err_pair(e)),
    }
}

/// Return the parent directory of {path}. Like `vim.fs.dirname`.
///
/// @param path string File path.
/// @return (string?) Parent directory, or nil if {path} has no parent.
/// @example
/// makima.fs.dirname("/home/user/init.lua") -- "/home/user"
#[lua_fn]
fn dirname(_lua: &Lua, path: String) -> LuaResult<Option<String>> {
    Ok(Path::new(&path)
        .parent()
        .and_then(|p| p.to_str())
        .map(|s| s.to_owned()))
}

/// Return the final component (the file name) of {path}. Like `vim.fs.basename`.
///
/// @param path string File path.
/// @return (string?) File name, or nil for paths like `/`.
/// @example
/// makima.fs.basename("/home/user/init.lua") -- "init.lua"
#[lua_fn]
fn basename(_lua: &Lua, path: String) -> LuaResult<Option<String>> {
    Ok(Path::new(&path)
        .file_name()
        .and_then(|n| n.to_str())
        .map(|s| s.to_owned()))
}

/// Join one or more path segments into a single path. Like `vim.fs.joinpath`.
///
/// @param parts string One or more path segments to join.
/// @return (string) The joined path.
/// @example
/// makima.fs.joinpath("src", "api", "fs.rs") -- "src/api/fs.rs"
#[lua_fn]
fn joinpath(_lua: &Lua, parts: mlua::Variadic<String>) -> LuaResult<String> {
    let mut buf = PathBuf::new();
    for part in parts.iter() {
        buf.push(part);
    }
    path_to_string(&buf)
}

/// Clean up `.` and `..` segments and make {path} absolute. Like `vim.fs.normalize`.
/// This is purely string-based and does not touch the filesystem.
///
/// @param path string Path to normalize. `~/` is expanded.
/// @return (string) Normalized absolute path.
/// @example
/// makima.fs.normalize("src/../src/api") -- "/home/user/project/src/api"
#[lua_fn]
fn normalize(_lua: &Lua, path: String) -> LuaResult<String> {
    let abs = make_absolute(&path)?;
    let mut components = Vec::new();
    for comp in abs.components() {
        match comp {
            Component::ParentDir => {
                components.pop();
            }
            Component::CurDir => {}
            _ => components.push(comp),
        }
    }
    let result: PathBuf = components.iter().collect();
    path_to_string(&result)
}

/// Make {path} absolute by prepending the current working directory when needed.
/// Unlike `normalize`, this does not resolve `.` or `..` segments.
///
/// @param path string Relative or absolute path. `~/` is expanded.
/// @return (string) Absolute path.
/// @example
/// makima.fs.abspath("src/main.rs") -- "/home/user/project/src/main.rs"
#[lua_fn]
fn abspath(_lua: &Lua, path: String) -> LuaResult<String> {
    path_to_string(&make_absolute(&path)?)
}

/// Return all ancestor directories of {path}, from the immediate parent up to the root.
/// Handy for walking up a directory tree.
///
/// @param path string File or directory path.
/// @return (string[]) Array of ancestor directory paths.
/// @example
/// local dirs = makima.fs.parents("/home/user/project/src")
/// -- { "/home/user/project", "/home/user", "/home", "/" }
#[lua_fn]
fn parents(_lua: &Lua, path: String) -> LuaResult<Vec<String>> {
    Ok(Path::new(&path)
        .ancestors()
        .skip(1)
        .filter_map(Path::to_str)
        .map(str::to_owned)
        .collect())
}

/// Walk upward from {source} looking for a directory that contains one of the
/// {marker} files or directories. Like `vim.fs.root`. Useful for finding the
/// project root.
///
/// @param source string Starting file or directory path.
/// @param marker string|string[] Marker filename(s) to look for, e.g. `".git"` or `{"package.json", ".git"}`.
/// @return (string?, string?) Root directory path, or nil when not found.
/// @example
/// local root = makima.fs.root("src/main.rs", { ".git", "Cargo.toml" })
/// if root then print("project root: " .. root) end
#[lua_fn(guard = FsRead)]
async fn root(lua: Lua, source: String, marker: Value) -> LuaResult<Option<String>> {
    let markers = string_list(marker, ROOT_MARKER_ERR)?;

    let fs = backend(&lua)?;
    // `stat` follows symlinks, like the old `is_file`/`exists` probes.
    // Any stat error counts as missing, as `!Path::exists()` did.
    let start = Path::new(&source);
    let stat = fs.stat(start.to_path_buf()).await;
    let start_is_file = matches!(&stat, Ok(meta) if meta.is_file);
    let start = if start_is_file || stat.is_err() {
        start.parent().unwrap_or(start)
    } else {
        start
    };

    let mut dir = make_absolute(start.to_str().unwrap_or_default())?;

    loop {
        for m in &markers {
            if fs.stat(dir.join(m)).await.is_ok() {
                return Ok(Some(path_to_string(&dir)?));
            }
        }
        if !dir.pop() {
            return Ok(None);
        }
    }
}

/// Compute a relative path from {base} to {target}.
///
/// @param base string Base directory path.
/// @param target string Target path.
/// @return (string) Relative path from {base} to {target}.
/// @example
/// makima.fs.relpath("/home/user", "/home/user/project/src") -- "project/src"
#[lua_fn]
fn relpath(_lua: &Lua, base: String, target: String) -> LuaResult<String> {
    let base_comps: Vec<_> = Path::new(&base).components().collect();
    let target_comps: Vec<_> = Path::new(&target).components().collect();

    let common = base_comps
        .iter()
        .zip(target_comps.iter())
        .take_while(|(a, b)| a == b)
        .count();

    let mut result = PathBuf::new();
    for _ in common..base_comps.len() {
        result.push("..");
    }
    for comp in &target_comps[common..] {
        result.push(comp);
    }
    path_to_string(&result)
}

/// Return the file extension of {path}, without the leading dot.
///
/// @param path string File path.
/// @return (string?) Extension, or nil if the path has no extension.
/// @example
/// makima.fs.ext("main.rs")   -- "rs"
/// makima.fs.ext("Makefile")  -- nil
#[lua_fn]
fn ext(_lua: &Lua, path: String) -> LuaResult<Option<String>> {
    Ok(Path::new(&path)
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_owned()))
}

/// List the contents of the directory at {path}.
/// Each entry is a two-element array `{name, type}` where type is one of
/// `"file"`, `"directory"`, `"link"`, or `"unknown"`. Follows symlinks.
///
/// @param path string Directory path.
/// @param opts table? `depth` (integer, default 1): how many levels deep to recurse.
/// @return (table?, string?) Array of `{name, type}` entries, or nil plus an error message.
/// @example
/// local entries, err = makima.fs.dir("src", { depth = 2 })
/// if err then return end
/// for _, e in ipairs(entries) do
///   print(e[1], e[2]) -- "main.rs"  "file"
/// end
#[lua_fn(guard = FsRead)]
async fn dir(lua: Lua, path: String, opts: Option<DirOpts>) -> LuaResult<Pair<Vec<DirEntry>>> {
    let abs = make_absolute(&path)?;
    let max_depth = opts
        .and_then(|opts| opts.depth)
        .unwrap_or(DEFAULT_DIR_DEPTH);
    let entries = try_pair!(backend(&lua)?.dir(abs, max_depth).await);
    let entries = entries
        .into_iter()
        .map(|(name, kind)| DirEntry(name, kind))
        .collect();
    Ok((Some(entries), None))
}

/// Write {content} to the file at {path}, creating it if it does not exist
/// or overwriting it if it does.
///
/// @param path string Destination file path. `~/` is expanded.
/// @param content string|buffer Bytes to write.
/// @return (true?, string?) `true` on success, or nil plus an error message.
/// @example
/// local ok, err = makima.fs.write("out.txt", "hello world")
/// if err then print("write failed: " .. err) end
#[lua_fn(guard = FsWrite)]
async fn write(lua: Lua, path: String, content: Value) -> LuaResult<Pair<bool>> {
    let content = bytes_arg(&content, "fs.write")?;
    let abs = make_absolute(&path)?;
    try_pair!(validate_fs_mutation(&lua));
    let result = backend(&lua)?.write(abs, content).await;
    Ok(pair(result.map(|()| true)))
}

/// Atomically replace {path} with {content}. The parent directory must exist.
/// Readers observe either the old file or the complete new file.
/// Existing file permissions are preserved. On Unix, new files use mode 0600.
///
/// @param path string Destination file path. `~/` is expanded.
/// @param content string|buffer Bytes to write.
/// @param opts table? `executable` (boolean, default false): afterwards, whoever may read the file may also run it. Ignored where files have no such bit.
/// @return (true?, string?) `true` on success, or nil plus an error message.
/// @example
/// local ok, err = makima.fs.atomic_write("state.json", encoded)
/// if err then print("atomic write failed: " .. err) end
#[lua_fn(guard = FsWrite)]
async fn atomic_write(
    lua: Lua,
    path: String,
    content: Value,
    opts: Option<AtomicWriteOpts>,
) -> LuaResult<Pair<bool>> {
    let content = bytes_arg(&content, "fs.atomic_write")?;
    let abs = make_absolute(&path)?;
    try_pair!(validate_fs_mutation(&lua));
    let executable = opts.unwrap_or_default().executable;
    let result = backend(&lua)?.atomic_write(abs, content, executable).await;
    Ok(pair(result.map(|()| true)))
}

/// Delete the file, symlink, or directory at {path}.
/// Pass `recursive = true` to remove a non-empty directory tree (like `rm -r`).
/// Unlike `vim.fs.rm`, this also removes an empty directory without `recursive`.
/// Symlinks are removed themselves, never followed.
///
/// @param path string Path to the file or directory to remove.
/// @param opts table? `recursive` (boolean, default false): remove a directory and its contents recursively. `force` (boolean, default false): silently ignore a missing path.
/// @return (true?, string?) `true` on success, or nil plus an error message.
/// @example
/// local ok, err = makima.fs.rm("temp.txt")
/// if err then print("rm failed: " .. err) end
/// makima.fs.rm("stale_dir", { recursive = true, force = true })
#[lua_fn(guard = FsWrite)]
async fn rm(lua: Lua, path: String, opts: Option<RmOpts>) -> LuaResult<Pair<bool>> {
    let abs = make_absolute(&path)?;
    let RmOpts { recursive, force } = opts.unwrap_or_default();
    let fs = backend(&lua)?;
    try_pair!(validate_fs_mutation(&lua));
    let result = fs.rm(abs, recursive, force).await;
    Ok(pair(result.map(|()| true)))
}

/// Create the directory at {path}. Set `parents = true` to create
/// intermediate directories, like `mkdir -p`.
///
/// @param path string Directory path to create.
/// @param opts table? `parents` (boolean, default false): create intermediate parent directories.
/// @return (true?, string?) `true` on success, or nil plus an error message.
/// @example
/// makima.fs.mkdir("a/b/c", { parents = true })
#[lua_fn(guard = FsWrite)]
async fn mkdir(lua: Lua, path: String, opts: Option<MkdirOpts>) -> LuaResult<Pair<bool>> {
    let abs = make_absolute(&path)?;
    let MkdirOpts { parents } = opts.unwrap_or_default();
    let fs = backend(&lua)?;
    try_pair!(validate_fs_mutation(&lua));
    let result = fs.mkdir(abs, parents).await;
    Ok(pair(result.map(|()| true)))
}

/// Find files matching one or more glob patterns.
/// Respects `.gitignore` by default. Pass `sort = "mtime"` to get the most
/// recently modified files first.
///
/// @param pattern string|string[] Glob pattern or array of patterns.
/// @param opts table? `path` (string): search root. `limit` (integer): max results. `gitignore` (boolean, default true): respect .gitignore. `sort` (string): `"mtime"` sorts newest first.
/// @return (string[]?, string?) Array of absolute file paths, or nil plus an error message.
/// @example
/// local files, err = makima.fs.glob("**/*.lua", { path = "plugins", limit = 10 })
/// if err then return end
/// for _, f in ipairs(files) do print(f) end
#[lua_fn(guard = FsRead)]
async fn glob(lua: Lua, pattern: Value, opts: Option<GlobOpts>) -> LuaResult<Pair<Vec<String>>> {
    let patterns = string_list(pattern, GLOB_PATTERNS_ERR)?;
    let GlobOpts {
        path,
        limit,
        gitignore,
        sort,
    } = opts.unwrap_or_default();
    let sort_mtime = sort.as_deref() == Some(SORT_MTIME);
    let result = backend(&lua)?
        .glob(patterns, path, limit, gitignore.unwrap_or(true), sort_mtime)
        .await;
    let paths = try_pair!(result.map_err(|e| format!("glob: {e}")));
    Ok((Some(paths), None))
}

/// Search file contents for a regex {pattern}. Returns structured matches
/// grouped by file, similar to ripgrep output.
///
/// Each result entry has a `path` and a list of `groups`. Each group contains
/// `lines`, where every line has `line_nr`, `text`, and `is_match`.
///
/// @param pattern string Regular expression to search for.
/// @param opts table? `path` (string): search root. `include` (string): file glob filter (e.g. `"*.rs"`). `context_before` / `context_after` (integer): context lines around matches. `limit` (integer): max match groups. `unlimited` (boolean): remove the default match group limit when `limit` is absent. `max_line_bytes` (integer): truncate lines longer than this (0 means unlimited).
/// @return (table?, string?) Array of `{path, groups}` tables, or nil plus an error message.
/// @example
/// local hits, err = makima.fs.grep("TODO", { path = "src", include = "*.rs", limit = 5 })
/// if err then return end
/// for _, file in ipairs(hits) do
///   for _, g in ipairs(file.groups) do
///     for _, line in ipairs(g.lines) do
///       if line.is_match then print(file.path .. ":" .. line.line_nr) end
///     end
///   end
/// end
#[lua_fn(guard = FsRead)]
async fn grep(lua: Lua, pattern: String, opts: Option<GrepOpts>) -> LuaResult<Pair<Value>> {
    let params = opts.unwrap_or_default().into_params(pattern);
    let result = backend(&lua)?.grep(params).await;
    let (base, entries) = try_pair!(result.map_err(|e| e.to_string()));
    let entries: Vec<GrepFileEntry> = entries
        .into_iter()
        .map(|entry| GrepFileEntry {
            path: base.join(&entry.path).to_string_lossy().into_owned(),
            groups: entry.groups,
        })
        .collect();
    Ok((Some(to_lua(&lua, &entries)?), None))
}

lua_table! {
    /// File-system utilities, modelled after `vim.fs` and `vim.uv`.
    ///
    /// Fallible operations return `(value, err)` pairs and never throw.
    /// Paths support `~/` expansion. Relative paths resolve from the current working directory.
    ///
    /// ```lua
    /// local text, err = makima.fs.read("init.lua")
    /// if err then return end
    /// ```
    "makima.fs" => pub(crate) fn create_fs_table(perms: &PluginPermissions), DOCS [
        read(perms), read_bytes(perms), metadata(perms), dirname, basename,
        joinpath, normalize, abspath, parents, root(perms), relpath, ext,
        dir(perms), write(perms), atomic_write(perms), rm(perms), mkdir(perms),
        glob(perms), grep(perms),
    ]
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::fs::File;
    use std::fs::OpenOptions;
    #[cfg(unix)]
    use std::io::{Seek, SeekFrom, Write};
    use std::time::{Duration, SystemTime};

    use super::window::NON_UTF8_CONTENT_ERR;
    #[cfg(unix)]
    use super::window::{MAX_READ_BYTES, READ_LIMIT_ERR};
    use super::*;
    use crate::plugin_permissions::PluginPermissions;
    use mlua::{Lua, Table};
    use tempfile::TempDir;
    use test_case::test_case;

    const STRING_LIST_ERR: &str = "string list";
    const WINDOW_LOG: &str = "alpha\nbravo\ncharlie\ndelta";
    const BYTE_WINDOW_CONTENT: &[u8] = b"0123456789";
    /// One line, which stays the same while a test runs.
    #[cfg(target_os = "linux")]
    const PROC_FILE: &str = "/proc/version";
    #[cfg(unix)]
    const OVERSIZED_TAIL: &str = "\nlast\n";
    #[cfg(unix)]
    const OVERSIZED_LAST_LINE: &[u8] = b"last\n";

    #[test]
    fn string_lists_accept_numbers() {
        let lua = Lua::new();
        let list: Value = lua.load("return { 'a', 2, 0.5 }").eval().unwrap();
        assert_eq!(
            string_list(list, STRING_LIST_ERR).unwrap(),
            ["a", "2", "0.5"]
        );
    }

    const FIRST_CONTENT: &str = "first";
    const BINARY_CONTENT: &[u8] = b"\0\xff\x80\r\n";
    const REPLACEMENT_CONTENT: &str = "replacement";
    const FS_WRITE_PERMISSION: &str = "fs_write";
    const RM_TARGET: &str = "target";
    #[cfg(unix)]
    const LINKED_FILE: &str = "real.txt";
    #[cfg(unix)]
    const LINKED_DIR: &str = "real";
    #[cfg(unix)]
    const LINKED_DIR_FILE: &str = "real/sub/keep.txt";

    fn real_fs_table(lua: &Lua) -> Table {
        lua.set_app_data(FsBackendHandle(std::sync::Arc::new(RealFs)));
        create_fs_table(lua, &PluginPermissions::trusted()).unwrap()
    }

    #[test]
    fn read_file_ok() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("hello.txt");
        std::fs::write(&file, "world").unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let read: mlua::Function = tbl.get("read").unwrap();
        let result: String = smol::block_on(read.call_async(file.to_str().unwrap())).unwrap();
        assert_eq!(result, "world");
    }

    #[test]
    fn writes_dispatch_to_backend_without_restrictive_path_plumbing() {
        let lua = Lua::new();
        let fs = std::sync::Arc::new(InMemoryFs::new());
        lua.set_app_data(FsBackendHandle(fs.clone()));
        let table = create_fs_table(&lua, &PluginPermissions::trusted()).unwrap();
        let write: mlua::Function = table.get("write").unwrap();
        let atomic_write: mlua::Function = table.get("atomic_write").unwrap();
        smol::block_on(write.call_async::<Pair<bool>>(("/ordinary.txt", FIRST_CONTENT))).unwrap();
        smol::block_on(atomic_write.call_async::<Pair<bool>>(("/plan.md", REPLACEMENT_CONTENT)))
            .unwrap();
        assert_eq!(
            fs.files(),
            vec![
                (
                    make_absolute("/ordinary.txt").unwrap(),
                    FIRST_CONTENT.as_bytes().to_vec()
                ),
                (
                    make_absolute("/plan.md").unwrap(),
                    REPLACEMENT_CONTENT.as_bytes().to_vec()
                ),
            ]
        );
    }

    #[test]
    fn read_missing_returns_nil_err() {
        let lua = Lua::new();
        let tbl = real_fs_table(&lua);

        for func_name in ["read", "read_bytes"] {
            let f: mlua::Function = tbl.get(func_name).unwrap();
            let (val, err): (mlua::Value, mlua::Value) =
                smol::block_on(f.call_async("/nonexistent/path")).unwrap();
            assert_eq!(val, mlua::Value::Nil, "{func_name} should return nil");
            assert!(
                matches!(err, mlua::Value::String(_)),
                "{func_name} should return error"
            );
        }
    }

    fn call_read<R: mlua::FromLuaMulti>(lua: &Lua, func_name: &str, path: &Path, opts: &str) -> R {
        let tbl = real_fs_table(lua);
        let f: mlua::Function = tbl.get(func_name).unwrap();
        let opts: Value = lua.load(format!("return {opts}")).eval().unwrap();
        smol::block_on(f.call_async((path.to_str().unwrap(), opts))).unwrap()
    }

    #[test_case("nil", WINDOW_LOG; "no_opts_reads_everything")]
    #[test_case("{ limit = 1 }", "alpha\n"; "first_line")]
    #[test_case("{ offset = 0, limit = 1 }", "alpha\n"; "offset_zero_is_the_first_line")]
    #[test_case("{ offset = 4 }", "delta"; "last_line")]
    #[test_case("{ offset = 2, limit = 2 }", "bravo\ncharlie\n"; "offset_and_limit")]
    #[test_case("{ offset = -2, limit = 0 }", "charlie\ndelta"; "negative_offset_and_zero_limit")]
    #[test_case("{ offset = 3, limit = 10 }", "charlie\ndelta"; "limit_past_the_end")]
    #[test_case("{ offset = 99 }", ""; "offset_past_the_end")]
    fn read_line_window(opts: &str, expected: &str) {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("log.txt");
        std::fs::write(&file, WINDOW_LOG).unwrap();

        let lua = Lua::new();
        let (text, err): (Option<String>, Option<String>) = call_read(&lua, "read", &file, opts);
        assert_eq!(err, None);
        assert_eq!(text.as_deref(), Some(expected));
    }

    #[test_case("nil", BYTE_WINDOW_CONTENT; "no_opts_reads_everything")]
    #[test_case("{ offset = 2, len = 3 }", b"234"; "offset_and_len")]
    #[test_case("{ offset = -3 }", b"789"; "negative_offset")]
    #[test_case("{ len = 0 }", b""; "zero_len")]
    fn read_byte_window(opts: &str, expected: &[u8]) {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("blob.bin");
        std::fs::write(&file, BYTE_WINDOW_CONTENT).unwrap();

        let lua = Lua::new();
        let (buffer, err): (Option<Buffer>, Option<String>) =
            call_read(&lua, "read_bytes", &file, opts);
        assert_eq!(err, None);
        assert_eq!(buffer.unwrap().to_vec(), expected);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn negative_offsets_read_the_tail_of_a_proc_file() {
        let path = Path::new(PROC_FILE);
        let content = std::fs::read(path).unwrap();
        assert_eq!(std::fs::metadata(path).unwrap().len(), 0);

        let lua = Lua::new();
        let (line, _): (Option<LuaString>, Option<String>) =
            call_read(&lua, "read", path, "{ offset = -1 }");
        assert_eq!(line.unwrap().as_bytes(), content);
        let (tail, _): (Option<Buffer>, Option<String>) =
            call_read(&lua, "read_bytes", path, "{ offset = -5 }");
        assert_eq!(tail.unwrap().to_vec(), content[content.len() - 5..]);
    }

    #[test_case("nil"; "whole_file")]
    #[test_case("{ offset = 2 }"; "line_window")]
    fn read_non_utf8_returns_nil_err(opts: &str) {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("binary");
        std::fs::write(&file, b"alpha\n\xff\n").unwrap();

        let lua = Lua::new();
        let (text, err): (Option<String>, Option<String>) = call_read(&lua, "read", &file, opts);
        assert_eq!(text, None);
        assert_eq!(err.as_deref(), Some(NON_UTF8_CONTENT_ERR));
    }

    // Sparse files keep the oversized cases cheap.
    #[cfg(unix)]
    #[test_case("read", "nil"; "text")]
    #[test_case("read", "{ limit = 1 }"; "text_window")]
    #[test_case("read_bytes", "nil"; "binary")]
    #[test_case("read_bytes", "{ offset = 1 }"; "binary_window")]
    fn oversized_read_returns_nil_err(func_name: &str, opts: &str) {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("oversized");
        File::create(&path)
            .unwrap()
            .set_len(MAX_READ_BYTES + 2)
            .unwrap();

        let lua = Lua::new();
        let (value, err): (Value, Option<String>) = call_read(&lua, func_name, &path, opts);
        assert_eq!(value, Value::Nil);
        assert_eq!(err.as_deref(), Some(READ_LIMIT_ERR));
    }

    #[cfg(unix)]
    #[test_case("read", "{ offset = -1 }"; "text_tail")]
    #[test_case("read_bytes", "{ offset = -5 }"; "byte_tail")]
    fn tail_of_oversized_file_reads_only_the_window(func_name: &str, opts: &str) {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("oversized.log");
        let mut file = File::create(&path).unwrap();
        file.set_len(MAX_READ_BYTES + 1).unwrap();
        file.seek(SeekFrom::End(0)).unwrap();
        file.write_all(OVERSIZED_TAIL.as_bytes()).unwrap();

        let lua = Lua::new();
        let (value, err): (Value, Option<String>) = call_read(&lua, func_name, &path, opts);
        assert_eq!(err, None);
        let bytes = match value {
            Value::String(s) => s.as_bytes().to_vec(),
            Value::Buffer(b) => b.to_vec(),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(bytes, OVERSIZED_LAST_LINE);
    }

    #[test]
    fn dir_lists_entries() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("a.txt"), "").unwrap();
        std::fs::create_dir(tmp.path().join("sub")).unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let dir: mlua::Function = tbl.get("dir").unwrap();
        let (result, err): (Table, mlua::Value) =
            smol::block_on(dir.call_async::<(Table, mlua::Value)>(tmp.path().to_str().unwrap()))
                .unwrap();
        assert!(matches!(err, mlua::Value::Nil), "dir should succeed");

        let mut names: Vec<String> = Vec::new();
        let mut types: Vec<String> = Vec::new();
        for i in 1..=result.len().unwrap() {
            let entry: Table = result.get(i).unwrap();
            names.push(entry.get::<String>(1).unwrap());
            types.push(entry.get::<String>(2).unwrap());
        }
        names.sort();
        assert_eq!(names, vec!["a.txt", "sub"]);
        assert!(types.contains(&"file".to_owned()));
        assert!(types.contains(&"directory".to_owned()));
    }

    #[test]
    fn dir_recursive() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir(tmp.path().join("d")).unwrap();
        std::fs::write(tmp.path().join("d/nested.txt"), "").unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let dir: mlua::Function = tbl.get("dir").unwrap();

        let opts = lua.create_table().unwrap();
        opts.set("depth", 2).unwrap();

        let (result, err): (Table, mlua::Value) = smol::block_on(
            dir.call_async::<(Table, mlua::Value)>((tmp.path().to_str().unwrap(), opts)),
        )
        .unwrap();
        assert!(matches!(err, mlua::Value::Nil));

        let mut names: Vec<String> = Vec::new();
        for i in 1..=result.len().unwrap() {
            let entry: Table = result.get(i).unwrap();
            names.push(entry.get::<String>(1).unwrap());
        }
        names.sort();
        assert!(names.contains(&"d".to_owned()));
        assert!(names.iter().any(|n| n.contains("nested.txt")));
    }

    #[test]
    fn dir_nonexistent_returns_nil_err() {
        let tmp = TempDir::new().unwrap();
        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let dir: mlua::Function = tbl.get("dir").unwrap();
        let missing = tmp.path().join("does_not_exist");
        let (val, err): (mlua::Value, mlua::Value) =
            smol::block_on(dir.call_async::<(mlua::Value, mlua::Value)>(missing.to_str().unwrap()))
                .unwrap();
        assert_eq!(
            val,
            mlua::Value::Nil,
            "dir should return nil for nonexistent path"
        );
        assert!(
            matches!(err, mlua::Value::String(_)),
            "dir should return error for nonexistent path"
        );
    }

    #[test]
    fn metadata_file_dir_and_missing() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("probe.txt");
        std::fs::write(&file, "hello").unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let metadata: mlua::Function = tbl.get("metadata").unwrap();

        let f: Table =
            smol::block_on(metadata.call_async::<Table>(file.to_str().unwrap())).unwrap();
        assert!(f.get::<bool>("is_file").unwrap());
        assert!(!f.get::<bool>("is_dir").unwrap());
        assert_eq!(f.get::<u64>("size").unwrap(), 5);
        assert!(f.get::<f64>("mtime").unwrap() > 0.0);

        let d: Table =
            smol::block_on(metadata.call_async::<Table>(tmp.path().to_str().unwrap())).unwrap();
        assert!(!d.get::<bool>("is_file").unwrap());
        assert!(d.get::<bool>("is_dir").unwrap());

        let missing = tmp.path().join("nope");
        let nil: mlua::Value =
            smol::block_on(metadata.call_async(missing.to_str().unwrap())).unwrap();
        assert!(matches!(nil, mlua::Value::Nil));
    }

    #[cfg(unix)]
    #[test]
    fn dir_follows_symlinks() {
        let tmp = TempDir::new().unwrap();
        let real_dir = tmp.path().join("real");
        std::fs::create_dir(&real_dir).unwrap();
        std::fs::write(real_dir.join("inner.txt"), "").unwrap();
        std::os::unix::fs::symlink(&real_dir, tmp.path().join("link")).unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let dir: mlua::Function = tbl.get("dir").unwrap();

        let opts = lua.create_table().unwrap();
        opts.set("depth", 2u32).unwrap();

        let (result, err): (Table, mlua::Value) = smol::block_on(
            dir.call_async::<(Table, mlua::Value)>((tmp.path().to_str().unwrap(), opts)),
        )
        .unwrap();
        assert!(matches!(err, mlua::Value::Nil));

        let mut names: Vec<String> = Vec::new();
        let mut types: Vec<String> = Vec::new();
        for i in 1..=result.len().unwrap() {
            let entry: Table = result.get(i).unwrap();
            names.push(entry.get::<String>(1).unwrap());
            types.push(entry.get::<String>(2).unwrap());
        }

        assert!(names.iter().any(|n| n.contains("inner.txt")));
        let link_idx = names.iter().position(|n| n == "link").unwrap();
        assert_eq!(types[link_idx], "directory");
    }

    #[cfg(unix)]
    #[test]
    fn dir_dangling_symlink() {
        let tmp = TempDir::new().unwrap();
        std::os::unix::fs::symlink("/nonexistent_target_xyz", tmp.path().join("broken")).unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let dir: mlua::Function = tbl.get("dir").unwrap();

        let (result, err): (Table, mlua::Value) =
            smol::block_on(dir.call_async::<(Table, mlua::Value)>(tmp.path().to_str().unwrap()))
                .unwrap();
        assert!(matches!(err, mlua::Value::Nil), "dir should succeed");

        let mut found = false;
        for i in 1..=result.len().unwrap() {
            let entry: Table = result.get(i).unwrap();
            let name: String = entry.get::<String>(1).unwrap();
            if name == "broken" {
                let typ: String = entry.get::<String>(2).unwrap();
                assert_eq!(typ, "link");
                found = true;
            }
        }
        assert!(found, "dangling symlink should still appear in listing");
    }

    #[cfg(unix)]
    #[test]
    fn dir_symlink_cycle_does_not_loop() {
        let tmp = TempDir::new().unwrap();
        let child = tmp.path().join("child");
        std::fs::create_dir(&child).unwrap();
        std::os::unix::fs::symlink(tmp.path(), child.join("loop")).unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let dir: mlua::Function = tbl.get("dir").unwrap();

        let opts = lua.create_table().unwrap();
        opts.set("depth", 10u32).unwrap();

        let (result, err): (Table, mlua::Value) = smol::block_on(
            dir.call_async::<(Table, mlua::Value)>((tmp.path().to_str().unwrap(), opts)),
        )
        .unwrap();
        assert!(matches!(err, mlua::Value::Nil));

        let len = result.len().unwrap();
        assert!(
            len < 20,
            "symlink cycle produced {len} entries, expected bounded"
        );
    }

    #[test]
    fn write_and_overwrite() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("new.txt");

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let write: mlua::Function = tbl.get("write").unwrap();

        let (ok, err): (mlua::Value, mlua::Value) =
            smol::block_on(write.call_async((file.to_str().unwrap(), "first"))).unwrap();
        assert!(matches!(ok, mlua::Value::Boolean(true)));
        assert!(matches!(err, mlua::Value::Nil));
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "first");

        smol::block_on(
            write.call_async::<(mlua::Value, mlua::Value)>((file.to_str().unwrap(), "second")),
        )
        .unwrap();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "second");
    }

    #[test_case("write" ; "write")]
    #[test_case("atomic_write" ; "atomic_write")]
    fn file_writes_preserve_binary_content(method: &str) {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("bytes.bin");
        std::fs::write(&file, FIRST_CONTENT).unwrap();
        let lua = Lua::new();
        let table = real_fs_table(&lua);
        let write: mlua::Function = table.get(method).unwrap();
        let content = lua.create_buffer(BINARY_CONTENT).unwrap();
        let (ok, error): (Value, Value) =
            smol::block_on(write.call_async((file.to_str().unwrap(), content))).unwrap();
        assert_eq!(ok, Value::Boolean(true));
        assert_eq!(error, Value::Nil);
        assert_eq!(std::fs::read(&file).unwrap(), BINARY_CONTENT);
    }

    #[test]
    fn atomic_write_creates_and_replaces_file() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("state.json");
        let lua = Lua::new();
        let table = real_fs_table(&lua);
        let atomic_write: mlua::Function = table.get("atomic_write").unwrap();

        for content in [FIRST_CONTENT, REPLACEMENT_CONTENT] {
            let (ok, err): (Value, Value) =
                smol::block_on(atomic_write.call_async((file.to_str().unwrap(), content))).unwrap();
            assert_eq!(ok, Value::Boolean(true));
            assert_eq!(err, Value::Nil);
            assert_eq!(std::fs::read_to_string(&file).unwrap(), content);
        }
    }

    #[cfg(unix)]
    #[test_case(false ; "plain")]
    #[test_case(true ; "executable")]
    fn atomic_write_makes_a_file_executable_when_asked(executable: bool) {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("run.sh");
        let path = file.to_str().unwrap();
        let lua = Lua::new();
        let table = real_fs_table(&lua);
        let atomic_write: mlua::Function = table.get("atomic_write").unwrap();
        let metadata: mlua::Function = table.get("metadata").unwrap();
        let opts = lua.create_table().unwrap();
        opts.set("executable", executable).unwrap();

        let (ok, _): (Value, Value) =
            smol::block_on(atomic_write.call_async((path, FIRST_CONTENT, opts))).unwrap();
        let (meta, _): (Table, Value) = smol::block_on(metadata.call_async(path)).unwrap();

        assert_eq!(ok, Value::Boolean(true));
        assert_eq!(meta.get::<bool>("executable").unwrap(), executable);
    }

    #[test]
    fn atomic_write_returns_error_when_parent_is_missing() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("missing/state.json");
        let lua = Lua::new();
        let table = real_fs_table(&lua);
        let atomic_write: mlua::Function = table.get("atomic_write").unwrap();

        let (ok, err): (Value, Value) =
            smol::block_on(atomic_write.call_async((file.to_str().unwrap(), FIRST_CONTENT)))
                .unwrap();

        assert_eq!(ok, Value::Nil);
        assert!(matches!(err, Value::String(_)));
        assert!(!file.exists());
    }

    #[test]
    fn atomic_write_requires_fs_write_permission() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("state.json");
        let lua = Lua::new();
        let table = create_fs_table(&lua, &PluginPermissions::denied()).unwrap();
        let atomic_write: mlua::Function = table.get("atomic_write").unwrap();

        let error = smol::block_on(
            atomic_write.call_async::<(Value, Value)>((file.to_str().unwrap(), FIRST_CONTENT)),
        )
        .unwrap_err();

        assert!(error.to_string().contains(FS_WRITE_PERMISSION));
        assert!(!file.exists());
    }

    enum RmFixture {
        File,
        Missing,
        EmptyDir,
        NonEmptyDir,
        Tree,
        #[cfg(unix)]
        FileLink,
        #[cfg(unix)]
        DirLink,
    }

    impl RmFixture {
        #[cfg_attr(not(unix), allow(unused_variables))]
        fn build(&self, root: &Path, target: &Path) {
            match self {
                Self::File => std::fs::write(target, "bye").unwrap(),
                Self::Missing => {}
                Self::EmptyDir => std::fs::create_dir(target).unwrap(),
                Self::NonEmptyDir => {
                    std::fs::create_dir(target).unwrap();
                    std::fs::write(target.join("child.txt"), "x").unwrap();
                }
                Self::Tree => {
                    std::fs::create_dir_all(target.join("sub/deeper")).unwrap();
                    std::fs::write(target.join("a.txt"), "a").unwrap();
                    std::fs::write(target.join("sub/deeper/c.txt"), "c").unwrap();
                }
                #[cfg(unix)]
                Self::FileLink => {
                    std::fs::write(root.join(LINKED_FILE), "data").unwrap();
                    std::os::unix::fs::symlink(root.join(LINKED_FILE), target).unwrap();
                }
                #[cfg(unix)]
                Self::DirLink => {
                    std::fs::create_dir_all(root.join(LINKED_DIR_FILE).parent().unwrap()).unwrap();
                    std::fs::write(root.join(LINKED_DIR_FILE), "data").unwrap();
                    std::os::unix::fs::symlink(root.join(LINKED_DIR), target).unwrap();
                }
            }
        }
    }

    fn call_fs(
        lua: &Lua,
        name: &str,
        path: &Path,
        flags: &[(&str, bool)],
    ) -> (mlua::Value, mlua::Value) {
        let function: mlua::Function = real_fs_table(lua).get(name).unwrap();
        let opts = lua.create_table().unwrap();
        for &(flag, value) in flags {
            opts.set(flag, value).unwrap();
        }
        smol::block_on(function.call_async((path.to_str().unwrap(), opts))).unwrap()
    }

    #[test_case(RmFixture::File, false, false, true, &[] ; "file")]
    #[test_case(RmFixture::Missing, false, false, false, &[] ; "missing_fails")]
    #[test_case(RmFixture::Missing, false, true, true, &[] ; "missing_with_force")]
    #[test_case(RmFixture::Missing, true, true, true, &[] ; "missing_with_recursive_force")]
    #[test_case(RmFixture::EmptyDir, false, false, true, &[] ; "empty_dir")]
    #[test_case(RmFixture::NonEmptyDir, false, false, false, &[] ; "nonempty_dir_without_recursive_fails")]
    #[test_case(RmFixture::Tree, true, false, true, &[] ; "recursive_tree")]
    #[cfg_attr(unix, test_case(RmFixture::FileLink, false, false, true, &[LINKED_FILE] ; "symlink_keeps_target"))]
    #[cfg_attr(unix, test_case(RmFixture::DirLink, true, false, true, &[LINKED_DIR_FILE] ; "recursive_dir_symlink_does_not_follow"))]
    fn rm(fixture: RmFixture, recursive: bool, force: bool, succeeds: bool, kept: &[&str]) {
        let tmp = TempDir::new().unwrap();
        let target = tmp.path().join(RM_TARGET);
        fixture.build(tmp.path(), &target);
        let existed = target.symlink_metadata().is_ok();

        let lua = Lua::new();
        let (ok, err) = call_fs(
            &lua,
            "rm",
            &target,
            &[("recursive", recursive), ("force", force)],
        );
        if succeeds {
            assert!(matches!(ok, mlua::Value::Boolean(true)), "{err:?}");
            assert!(target.symlink_metadata().is_err(), "target must be gone");
        } else {
            assert!(ok.is_nil());
            assert!(matches!(err, mlua::Value::String(_)));
            assert_eq!(target.symlink_metadata().is_ok(), existed);
        }
        for path in kept {
            assert!(tmp.path().join(path).exists(), "{path} must survive");
        }
    }

    #[test_case("rm", "{ recursive = 'yes' }", "recursive" ; "rm_recursive")]
    #[test_case("mkdir", "{ parents = 1 }", "parents" ; "mkdir_parents")]
    #[test_case("dir", "{ depth = 'deep' }", "depth" ; "dir_depth")]
    #[test_case("glob", "{ gitignore = 'no' }", "gitignore" ; "glob_gitignore")]
    #[test_case("grep", "{ limit = 1.5 }", "limit" ; "grep_limit")]
    fn wrongly_typed_option_is_rejected(method: &str, opts: &str, field: &str) {
        let tmp = TempDir::new().unwrap();
        let lua = Lua::new();
        let function: mlua::Function = real_fs_table(&lua).get(method).unwrap();
        let opts: Table = lua.load(opts).eval().unwrap();
        let err = smol::block_on(
            function.call_async::<Value>((tmp.path().join(RM_TARGET).to_str().unwrap(), opts)),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains(&format!("{field}: ")), "{err}");
    }

    #[test_case("newdir", false, true ; "single_dir")]
    #[test_case("a/b/c", false, false ; "deep_path_without_parents_fails")]
    #[test_case("x/y/z", true, true ; "deep_path_with_parents")]
    fn mkdir(path: &str, parents: bool, succeeds: bool) {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join(path);
        let lua = Lua::new();
        let (ok, err) = call_fs(&lua, "mkdir", &dir, &[("parents", parents)]);
        assert_eq!(matches!(ok, mlua::Value::Boolean(true)), succeeds);
        assert_eq!(matches!(err, mlua::Value::String(_)), !succeeds);
        assert_eq!(dir.is_dir(), succeeds);
    }

    #[test]
    fn glob_finds_matching_files() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("a.rs"), "fn main(){}").unwrap();
        std::fs::write(tmp.path().join("b.txt"), "hello").unwrap();
        let dir_str = tmp.path().to_string_lossy().to_string();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let glob: mlua::Function = tbl.get("glob").unwrap();

        let opts = lua.create_table().unwrap();
        opts.set("path", dir_str.as_str()).unwrap();

        let (result, err): (Table, mlua::Value) =
            smol::block_on(glob.call_async::<(Table, mlua::Value)>(("*.rs", opts))).unwrap();
        assert!(matches!(err, mlua::Value::Nil));

        let mut paths: Vec<String> = Vec::new();
        for i in 1..=result.len().unwrap() {
            paths.push(result.get::<String>(i).unwrap());
        }
        assert_eq!(paths.len(), 1);
        assert!(paths[0].ends_with("a.rs"));

        let opts2 = lua.create_table().unwrap();
        opts2.set("path", dir_str.as_str()).unwrap();
        let (empty, err2): (Table, mlua::Value) =
            smol::block_on(glob.call_async::<(Table, mlua::Value)>(("*.nope", opts2))).unwrap();
        assert!(matches!(err2, mlua::Value::Nil));
        assert_eq!(empty.len().unwrap(), 0);
    }

    #[test]
    fn glob_multiple_patterns_union() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("a.rs"), "").unwrap();
        std::fs::write(tmp.path().join("b.txt"), "").unwrap();
        std::fs::write(tmp.path().join("c.py"), "").unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let glob: mlua::Function = tbl.get("glob").unwrap();

        let patterns = lua.create_table().unwrap();
        patterns.set(1, "*.rs").unwrap();
        patterns.set(2, "*.txt").unwrap();

        let opts = lua.create_table().unwrap();
        opts.set("path", tmp.path().to_str().unwrap()).unwrap();

        let (result, err): (Table, mlua::Value) =
            smol::block_on(glob.call_async::<(Table, mlua::Value)>((patterns, opts))).unwrap();
        assert!(matches!(err, mlua::Value::Nil));

        let mut paths: Vec<String> = Vec::new();
        for i in 1..=result.len().unwrap() {
            paths.push(result.get::<String>(i).unwrap());
        }
        paths.sort();
        assert_eq!(paths.len(), 2);
        assert!(paths[0].ends_with("a.rs"));
        assert!(paths[1].ends_with("b.txt"));
    }

    #[test]
    fn glob_limit_caps_results() {
        let tmp = TempDir::new().unwrap();
        for i in 0..5 {
            std::fs::write(tmp.path().join(format!("f{i}.rs")), "").unwrap();
        }

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let glob: mlua::Function = tbl.get("glob").unwrap();

        let opts = lua.create_table().unwrap();
        opts.set("path", tmp.path().to_str().unwrap()).unwrap();
        opts.set("limit", 2).unwrap();

        let (result, err): (Table, mlua::Value) =
            smol::block_on(glob.call_async::<(Table, mlua::Value)>(("*.rs", opts))).unwrap();
        assert!(matches!(err, mlua::Value::Nil));
        assert_eq!(result.len().unwrap(), 2);
    }

    #[test]
    fn glob_invalid_pattern_type_errors() {
        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let glob: mlua::Function = tbl.get("glob").unwrap();

        let result =
            smol::block_on(glob.call_async::<Table>((mlua::Value::Integer(42), mlua::Nil)));
        assert!(result.is_err());
    }

    #[test]
    fn glob_invalid_pattern_returns_nil_err() {
        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let glob: mlua::Function = tbl.get("glob").unwrap();

        let opts = lua.create_table().unwrap();
        opts.set("path", "/tmp").unwrap();

        let (val, err): (mlua::Value, mlua::Value) =
            smol::block_on(glob.call_async::<(mlua::Value, mlua::Value)>(("[invalid", opts)))
                .unwrap();
        assert_eq!(val, mlua::Value::Nil);
        assert!(
            matches!(&err, mlua::Value::String(s) if s.to_str().unwrap().starts_with("glob: ")),
            "should return nil, err with glob: prefix, got: {err:?}"
        );
    }

    #[test]
    fn dir_path_is_file_returns_nil_err() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("not_a_dir.txt");
        std::fs::write(&file, "i am a file").unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let dir: mlua::Function = tbl.get("dir").unwrap();

        let (val, err): (mlua::Value, mlua::Value) =
            smol::block_on(dir.call_async::<(mlua::Value, mlua::Value)>(file.to_str().unwrap()))
                .unwrap();
        assert_eq!(val, mlua::Value::Nil);
        assert!(
            matches!(&err, mlua::Value::String(s) if s.to_str().unwrap().starts_with("dir: ")),
            "should return nil, err with dir: prefix, got: {err:?}"
        );
    }

    #[test]
    fn glob_mtime_sort_newest_first() {
        let tmp = TempDir::new().unwrap();
        let old_path = tmp.path().join("old.rs");
        let new_path = tmp.path().join("new.rs");
        std::fs::write(&old_path, "").unwrap();
        std::fs::write(&new_path, "").unwrap();

        let old_time = SystemTime::now() - Duration::from_secs(60);
        let new_time = SystemTime::now();
        OpenOptions::new()
            .write(true)
            .open(&old_path)
            .unwrap()
            .set_modified(old_time)
            .unwrap();
        OpenOptions::new()
            .write(true)
            .open(&new_path)
            .unwrap()
            .set_modified(new_time)
            .unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let glob: mlua::Function = tbl.get("glob").unwrap();

        let opts = lua.create_table().unwrap();
        opts.set("path", tmp.path().to_str().unwrap()).unwrap();
        opts.set("sort", "mtime").unwrap();

        let (result, err): (Table, mlua::Value) =
            smol::block_on(glob.call_async::<(Table, mlua::Value)>(("*.rs", opts))).unwrap();
        assert!(matches!(err, mlua::Value::Nil));

        let first: String = result.get(1).unwrap();
        let second: String = result.get(2).unwrap();
        assert!(first.ends_with("new.rs"));
        assert!(second.ends_with("old.rs"));
    }

    /// The fixture ignores through `.ignore` so the walker needs no git repo,
    /// and hides a directory rather than a file because the glob patterns turn
    /// into whitelist overrides that outrank a file-level ignore rule.
    #[test_case(None, 0 ; "omitted_key_keeps_the_true_default")]
    #[test_case(Some(false), 1 ; "false_includes_ignored_files")]
    fn glob_gitignore_option(gitignore: Option<bool>, expected_hits: i64) {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join(".ignore"), "sub/\n").unwrap();
        std::fs::create_dir(tmp.path().join("sub")).unwrap();
        std::fs::write(tmp.path().join("sub/ignored.log"), "").unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let glob: mlua::Function = tbl.get("glob").unwrap();

        let opts = lua.create_table().unwrap();
        opts.set("path", tmp.path().to_str().unwrap()).unwrap();
        if let Some(gitignore) = gitignore {
            opts.set("gitignore", gitignore).unwrap();
        }

        let (result, err): (Table, mlua::Value) =
            smol::block_on(glob.call_async::<(Table, mlua::Value)>(("**/*.log", opts))).unwrap();
        assert!(matches!(err, mlua::Value::Nil));
        assert_eq!(result.len().unwrap(), expected_hits);
    }

    #[test]
    fn glob_path_option_scopes_to_directory() {
        let tmp = TempDir::new().unwrap();
        let sub = tmp.path().join("sub");
        std::fs::create_dir(&sub).unwrap();
        std::fs::write(sub.join("inner.rs"), "").unwrap();
        std::fs::write(tmp.path().join("outer.rs"), "").unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let glob: mlua::Function = tbl.get("glob").unwrap();

        let opts = lua.create_table().unwrap();
        opts.set("path", sub.to_str().unwrap()).unwrap();

        let (result, err): (Table, mlua::Value) =
            smol::block_on(glob.call_async::<(Table, mlua::Value)>(("*.rs", opts))).unwrap();
        assert!(matches!(err, mlua::Value::Nil));

        let mut paths: Vec<String> = Vec::new();
        for i in 1..=result.len().unwrap() {
            paths.push(result.get::<String>(i).unwrap());
        }
        assert_eq!(paths.len(), 1);
        assert!(paths[0].ends_with("inner.rs"));
    }

    fn grep_call(tbl: &Table, pattern: &str, opts: Table) -> (mlua::Value, mlua::Value) {
        let grep: mlua::Function = tbl.get("grep").unwrap();
        smol::block_on(grep.call_async((pattern, opts))).unwrap()
    }

    #[test_case(None, false, None, 100 ; "default_cap")]
    #[test_case(Some(0), false, None, 100 ; "unlimited_line_bytes_preserves_default_cap")]
    #[test_case(Some(0), true, None, 1200 ; "unlimited")]
    #[test_case(Some(0), true, Some(1100), 1100 ; "explicit_above_compact_clamp")]
    #[test_case(Some(0), true, Some(3), 3 ; "explicit_small")]
    #[test_case(Some(0), true, Some(0), 0 ; "explicit_zero")]
    #[test_case(Some(500), false, Some(1100), 1100 ; "bounded_line_explicit_limit")]
    fn grep_limit_options(
        line_bytes: Option<usize>,
        unlimited: bool,
        limit: Option<usize>,
        expected: usize,
    ) {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("data.txt"), "needle\n".repeat(1200)).unwrap();
        let lua = Lua::new();
        let tbl = real_fs_table(&lua);
        let opts = lua.create_table().unwrap();
        opts.set("path", tmp.path().to_str().unwrap()).unwrap();
        opts.set("max_line_bytes", line_bytes).unwrap();
        opts.set("unlimited", unlimited).unwrap();
        opts.set("limit", limit).unwrap();
        let (val, err) = grep_call(&tbl, "needle", opts);
        assert_eq!(err, mlua::Value::Nil);
        let result: Table = mlua::FromLua::from_lua(val, &lua).unwrap();
        let count = if result.len().unwrap() == 0 {
            0
        } else {
            result
                .get::<Table>(1)
                .unwrap()
                .get::<Table>("groups")
                .unwrap()
                .len()
                .unwrap() as usize
        };
        assert_eq!(count, expected);
    }

    #[test]
    fn grep_returns_matches_with_context_and_limit() {
        let tmp = TempDir::new().unwrap();
        let mut content = String::new();
        for i in 1..=20 {
            content.push_str(&format!("line_{i}\n"));
        }
        std::fs::write(tmp.path().join("data.txt"), &content).unwrap();
        std::fs::write(tmp.path().join("other.txt"), "no hits here\n").unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);

        // basic match: hits data.txt, skips other.txt
        let opts = lua.create_table().unwrap();
        opts.set("path", tmp.path().to_str().unwrap()).unwrap();
        let (val, err) = grep_call(&tbl, "line_", opts);
        assert_eq!(err, mlua::Value::Nil);
        let result: Table = mlua::FromLua::from_lua(val, &lua).unwrap();
        assert_eq!(result.len().unwrap(), 1);
        let entry: Table = result.get(1).unwrap();
        let path = entry.get::<String>("path").unwrap();
        assert!(path.ends_with("data.txt"));
        assert!(std::path::Path::new(&path).is_absolute());
        let groups: Table = entry.get("groups").unwrap();
        assert!(groups.len().unwrap() > 0);
        let line: Table = groups
            .get::<Table>(1)
            .unwrap()
            .get::<Table>("lines")
            .unwrap()
            .get(1)
            .unwrap();
        assert!(line.get::<bool>("is_match").unwrap());
        assert!(line.get::<usize>("line_nr").unwrap() > 0);

        // context lines
        let opts = lua.create_table().unwrap();
        opts.set("path", tmp.path().to_str().unwrap()).unwrap();
        opts.set("context_before", 1).unwrap();
        opts.set("context_after", 1).unwrap();
        let (val, _) = grep_call(&tbl, "line_10", opts);
        let result: Table = mlua::FromLua::from_lua(val, &lua).unwrap();
        let lines: Table = result
            .get::<Table>(1)
            .unwrap()
            .get::<Table>("groups")
            .unwrap()
            .get::<Table>(1)
            .unwrap()
            .get("lines")
            .unwrap();
        assert_eq!(lines.len().unwrap(), 3);
        assert!(
            !lines
                .get::<Table>(1)
                .unwrap()
                .get::<bool>("is_match")
                .unwrap()
        );
        assert!(
            lines
                .get::<Table>(2)
                .unwrap()
                .get::<bool>("is_match")
                .unwrap()
        );
        assert!(
            !lines
                .get::<Table>(3)
                .unwrap()
                .get::<bool>("is_match")
                .unwrap()
        );

        // limit caps group count
        let opts = lua.create_table().unwrap();
        opts.set("path", tmp.path().to_str().unwrap()).unwrap();
        opts.set("limit", 5).unwrap();
        let (val, _) = grep_call(&tbl, "line_", opts);
        let result: Table = mlua::FromLua::from_lua(val, &lua).unwrap();
        let groups: Table = result.get::<Table>(1).unwrap().get("groups").unwrap();
        assert_eq!(groups.len().unwrap(), 5);

        // no match returns empty table, not error
        let opts = lua.create_table().unwrap();
        opts.set("path", tmp.path().to_str().unwrap()).unwrap();
        let (val, err) = grep_call(&tbl, "zzz_no_match", opts);
        assert_eq!(err, mlua::Value::Nil);
        let result: Table = mlua::FromLua::from_lua(val, &lua).unwrap();
        assert_eq!(result.len().unwrap(), 0);
    }

    #[test]
    fn grep_invalid_regex_returns_nil_err() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("x.txt"), "hello\n").unwrap();

        let lua = Lua::new();
        let tbl = real_fs_table(&lua);

        let opts = lua.create_table().unwrap();
        opts.set("path", tmp.path().to_str().unwrap()).unwrap();
        let (val, err) = grep_call(&tbl, "[invalid", opts);
        assert_eq!(val, mlua::Value::Nil);
        assert!(matches!(err, mlua::Value::String(_)));
    }
}
