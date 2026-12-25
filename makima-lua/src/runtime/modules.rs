use crate::bundle::Bundle;
use crate::docs_render;
use makima_agent::paths::home_path;
use mlua::{Chunk, ChunkMode, Compiler, Function, Lua, Table, Value as LuaValue};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

const OPT_LEVEL_JIT: u8 = 2;
const OPT_LEVEL_DEBUGGABLE: u8 = 1;
const DEBUG_INFO_FULL: u8 = 2;

/// Sole place the `--no-jit` flag touches VM state. Called once at VM
/// creation, before any chunk (init.lua included) is compiled, and hands back
/// the compiler so bundled modules compile the same way. Jit off drops to the
/// O1 interpreter with full debug info, the combination that keeps the most
/// usable backtraces.
///
/// Native codegen stays off at load time either way: mlua runs it inline from
/// `Lua::load`, and doing that for every plugin was the single largest cost of
/// startup. Loaded chunks go to a [`CodegenQueue`] instead.
pub(super) fn install_compiler(lua: &Lua, jit: bool) -> Compiler {
    lua.enable_jit(false);
    let compiler = if jit {
        Compiler::new().set_optimization_level(OPT_LEVEL_JIT)
    } else {
        Compiler::new()
            .set_optimization_level(OPT_LEVEL_DEBUGGABLE)
            .set_debug_level(DEBUG_INFO_FULL)
    };
    lua.set_compiler(compiler.clone());
    compiler
}

/// Many plugins require the same bundled module, and each one needs a separate
/// instance because the module closes over the plugin's `makima`. Only the
/// instantiation has to repeat, so the source is compiled to bytecode once per
/// VM rather than once per plugin.
#[derive(Clone)]
pub(super) struct BundledModules {
    pub(super) bundle: Bundle,
    pub(super) compiler: Compiler,
    pub(super) bytecode: Arc<Mutex<HashMap<String, Arc<Vec<u8>>>>>,
}

impl BundledModules {
    pub(super) fn bytecode(&self, rel_path: &str) -> Result<Option<Arc<Vec<u8>>>, mlua::Error> {
        let mut cache = self.bytecode.lock().expect("bytecode cache");
        if let Some(cached) = cache.get(rel_path) {
            return Ok(Some(Arc::clone(cached)));
        }
        let Some(source) = self.bundle.module(rel_path) else {
            return Ok(None);
        };
        let compiled = Arc::new(self.compiler.compile(source)?);
        cache.insert(rel_path.to_owned(), Arc::clone(&compiled));
        Ok(Some(compiled))
    }
}

/// Chunks awaiting native codegen, `None` when jit is off. Compiling a chunk's
/// main function also compiles every function nested in it, and the native code
/// lives on the shared proto, so closures already handed to the tool registry
/// get faster too.
pub(super) type CodegenQueue = Option<Arc<Mutex<Vec<Function>>>>;

pub(super) fn queue_codegen(queue: &CodegenQueue, func: &Function) {
    if let Some(queue) = queue {
        queue.lock().expect("codegen queue").push(func.clone());
    }
}

pub(super) struct ModuleLoader {
    pub(super) bundled: BundledModules,
    pub(super) lua_dir: Option<PathBuf>,
    pub(super) env: Table,
    pub(super) codegen: CodegenQueue,
    pub(super) loaded: Table,
    pub(super) loading: Table,
}

impl ModuleLoader {
    /// Bundled modules are tried first, so a plugin cannot shadow
    /// `makima.truncate` and friends with a file of its own.
    pub(super) fn plugin_source(
        &self,
        rel_path: &str,
        modname: &str,
    ) -> Result<Option<(PathBuf, String)>, mlua::Error> {
        let Some(dir) = self.lua_dir.as_ref() else {
            return Ok(None);
        };
        let normalized = dir
            .join(rel_path)
            .components()
            .fold(PathBuf::new(), |mut acc, c| {
                match c {
                    std::path::Component::ParentDir => {
                        acc.pop();
                    }
                    std::path::Component::CurDir => {}
                    _ => acc.push(c),
                }
                acc
            });
        if !normalized.starts_with(dir) {
            return Err(mlua::Error::runtime(format!(
                "require: '{modname}' outside sandbox"
            )));
        }
        let source = std::fs::read_to_string(&normalized).ok();
        Ok(source.map(|source| (normalized, source)))
    }

    pub(super) fn bind(&self, chunk: Chunk<'_>, name: &str) -> Result<Function, mlua::Error> {
        chunk
            .set_name(name)
            .set_environment(self.env.clone())
            .into_function()
    }

    /// Bundled modules load as bytecode from the shared cache. Plugin files
    /// load as source under their path, so Luau reports errors against the file
    /// the user wrote.
    pub(super) fn load(&self, lua: &Lua, modname: &str) -> Result<LuaValue, mlua::Error> {
        let rel_path = modname.replace('.', "/") + ".lua";
        let func = match self.bundled.bytecode(&rel_path)? {
            Some(bytecode) => self.bind(
                lua.load(bytecode.as_slice()).set_mode(ChunkMode::Binary),
                modname,
            )?,
            None => {
                let Some((path, source)) = self.plugin_source(&rel_path, modname)? else {
                    return Err(mlua::Error::runtime(format!(
                        "require '{modname}': module not found"
                    )));
                };
                self.bind(lua.load(source.as_str()), &home_path(&path))?
            }
        };
        queue_codegen(&self.codegen, &func);
        func.call(())
    }

    pub(super) fn require(&self, lua: &Lua, modname: &str) -> Result<LuaValue, mlua::Error> {
        if modname.is_empty() {
            return Err(mlua::Error::runtime(
                "require: module name must be non-empty",
            ));
        }

        if let Ok(cached) = self.loaded.get::<LuaValue>(modname)
            && cached != LuaValue::Nil
        {
            return Ok(cached);
        }

        if self.loading.get::<bool>(modname).unwrap_or(false) {
            return Ok(LuaValue::Boolean(true));
        }

        if let Some(module) = docs_render::virtual_module(lua, modname, self.bundled.bundle) {
            let module = module?;
            self.loaded.set(modname, module.clone())?;
            return Ok(LuaValue::Table(module));
        }

        // Cleared on every path, so a failed require never leaves the module
        // wedged as "in progress".
        self.loading.set(modname, true)?;
        let result = self.load(lua, modname);
        self.loading.set(modname, LuaValue::Nil)?;
        let result = result?;

        let stored = if result == LuaValue::Nil {
            LuaValue::Boolean(true)
        } else {
            result.clone()
        };
        self.loaded.set(modname, stored)?;
        Ok(result)
    }
}
