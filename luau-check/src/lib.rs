//! Luau's type checker, linked against the copy of Luau that mlua embeds.
//! See the README for its origin and for how the two halves of Luau fit together.

use std::{
    any::Any,
    ffi::{c_int, c_void},
    fmt, io,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    thread,
};

use thiserror::Error;

// Links the Ast, Config, Compiler and VM archives that Analysis calls into.
use mlua_sys as _;

/// Type inference recurses deeply, and the caller may be on a small stack.
const STACK_SIZE: usize = 16 * 1024 * 1024;
const THREAD_NAME: &str = "luau-check";

/// Supplies modules to the checker. Module names are opaque: they only have to
/// be unique, and they come back in [`Diagnostic::module`].
pub trait ModuleResolver: Sync {
    /// The name of the module that `require(path)` means inside `requirer`.
    fn resolve(&self, requirer: &str, path: &str) -> Option<String>;

    /// The source of a module, asked for at most once per check.
    fn source(&self, module: &str) -> Option<String>;
}

/// A definition file (`declare ...`), loaded into the global scope.
#[derive(Clone, Copy, Debug)]
pub struct Definitions<'a> {
    pub name: &'a str,
    pub source: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagnosticKind {
    Syntax,
    Type,
}

/// Lines and columns are one-based, and columns count bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Diagnostic {
    pub kind: DiagnosticKind,
    pub module: String,
    pub line: u32,
    pub column: u32,
    pub end_line: u32,
    pub end_column: u32,
    pub message: String,
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            kind,
            module,
            line,
            column,
            message,
            ..
        } = self;
        write!(f, "{module}:{line}:{column}: {kind:?}Error: {message}")
    }
}

#[derive(Debug, Error)]
pub enum CheckError {
    #[error("module '{0}' has no source")]
    MissingModule(String),
    #[error("definition file '{name}' does not load")]
    Definitions {
        name: String,
        diagnostics: Vec<Diagnostic>,
    },
    #[error("the type checker failed: {0}")]
    Internal(String),
    #[error("cannot start the type checker thread")]
    Thread(#[source] io::Error),
}

/// Checks `roots` and everything they require, in strict mode unless a module
/// opts out with a `--!` comment. Definition files load in order, so a later
/// one can use the types of an earlier one.
///
/// The first check turns on the flags Luau's own analyzer uses, for the whole
/// process. Two of them are shared with mlua's parser: see the README.
///
/// # Errors
///
/// If a root has no source, a definition file does not load, or the checker
/// itself breaks. Problems in the checked modules are diagnostics, not errors.
pub fn check(
    roots: &[&str],
    definitions: &[Definitions<'_>],
    resolver: &dyn ModuleResolver,
) -> Result<Vec<Diagnostic>, CheckError> {
    thread::scope(|scope| {
        thread::Builder::new()
            .name(THREAD_NAME.to_owned())
            .stack_size(STACK_SIZE)
            .spawn_scoped(scope, || check_here(roots, definitions, resolver))
            .map_err(CheckError::Thread)?
            .join()
            .unwrap_or_else(|panic| resume_unwind(panic))
    })
}

fn check_here(
    roots: &[&str],
    definitions: &[Definitions<'_>],
    resolver: &dyn ModuleResolver,
) -> Result<Vec<Diagnostic>, CheckError> {
    let roots: Vec<_> = roots.iter().map(|root| ffi::Str::new(root)).collect();
    let definitions: Vec<_> = definitions
        .iter()
        .map(|file| ffi::Definitions {
            name: ffi::Str::new(file.name),
            source: ffi::Str::new(file.source),
        })
        .collect();
    let mut session = Session {
        resolver,
        diagnostics: Vec::new(),
        failure: None,
        panic: None,
    };
    let host = ffi::Host {
        context: (&raw mut session).cast(),
        resolve: on_resolve,
        source: on_source,
        diagnostic: on_diagnostic,
        failure: on_failure,
    };

    // SAFETY: every pointer outlives the call, the callee keeps none of them,
    // and it calls back only on this thread, one callback at a time.
    unsafe {
        ffi::luau_check_run(
            &host,
            roots.as_ptr(),
            roots.len(),
            definitions.as_ptr(),
            definitions.len(),
        );
    }

    if let Some(panic) = session.panic {
        resume_unwind(panic);
    }
    match session.failure {
        None => Ok(session.diagnostics),
        Some((ffi::MISSING_MODULE, name)) => Err(CheckError::MissingModule(name)),
        Some((ffi::DEFINITIONS, name)) => Err(CheckError::Definitions {
            name,
            diagnostics: session.diagnostics,
        }),
        Some((_, reason)) => Err(CheckError::Internal(reason)),
    }
}

struct Session<'a> {
    resolver: &'a dyn ModuleResolver,
    diagnostics: Vec<Diagnostic>,
    failure: Option<(c_int, String)>,
    /// A resolver panic, held until the C++ frames are gone.
    panic: Option<Box<dyn Any + Send>>,
}

impl Session<'_> {
    /// # Safety
    ///
    /// `answer` must be the pointer the current callback received.
    unsafe fn answer(
        &mut self,
        answer: *mut c_void,
        lookup: impl FnOnce(&dyn ModuleResolver) -> Option<String>,
    ) {
        if self.panic.is_some() {
            return;
        }
        match catch_unwind(AssertUnwindSafe(|| lookup(self.resolver))) {
            // SAFETY: the caller passes a live answer, and the callee copies the text.
            Ok(Some(text)) => unsafe { ffi::luau_check_answer(answer, ffi::Str::new(&text)) },
            Ok(None) => {}
            Err(panic) => self.panic = Some(panic),
        }
    }
}

/// # Safety
///
/// `context` must be the one `check_here` put in the host, still running.
unsafe fn session<'a>(context: *mut c_void) -> &'a mut Session<'a> {
    // SAFETY: the caller guarantees it, and callbacks never overlap.
    unsafe { &mut *context.cast() }
}

unsafe extern "C" fn on_resolve(
    context: *mut c_void,
    requirer: ffi::Str,
    path: ffi::Str,
    answer: *mut c_void,
) {
    // SAFETY: the checker passes back our context and strings live for the call.
    unsafe {
        let (requirer, path) = (requirer.to_string(), path.to_string());
        session(context).answer(answer, |resolver| resolver.resolve(&requirer, &path));
    }
}

unsafe extern "C" fn on_source(context: *mut c_void, module: ffi::Str, answer: *mut c_void) {
    // SAFETY: as in `on_resolve`.
    unsafe {
        let module = module.to_string();
        session(context).answer(answer, |resolver| resolver.source(&module));
    }
}

unsafe extern "C" fn on_diagnostic(context: *mut c_void, raw: *const ffi::Diagnostic) {
    // SAFETY: as in `on_resolve`, and `raw` is live for the call.
    unsafe {
        let raw = &*raw;
        session(context).diagnostics.push(Diagnostic {
            kind: if raw.syntax {
                DiagnosticKind::Syntax
            } else {
                DiagnosticKind::Type
            },
            module: raw.module.to_string(),
            line: raw.line,
            column: raw.column,
            end_line: raw.end_line,
            end_column: raw.end_column,
            message: raw.message.to_string(),
        });
    }
}

unsafe extern "C" fn on_failure(context: *mut c_void, kind: c_int, detail: ffi::Str) {
    // SAFETY: as in `on_resolve`.
    unsafe { session(context).failure = Some((kind, detail.to_string())) };
}

/// Mirrors the declarations at the top of `check.cpp`.
mod ffi {
    use std::{
        ffi::{c_int, c_void},
        slice,
    };

    pub const MISSING_MODULE: c_int = 1;
    pub const DEFINITIONS: c_int = 2;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct Str {
        data: *const u8,
        size: usize,
    }

    impl Str {
        pub fn new(text: &str) -> Self {
            Self {
                data: text.as_ptr(),
                size: text.len(),
            }
        }

        /// # Safety
        ///
        /// The text must still be live.
        pub unsafe fn to_string(self) -> String {
            if self.size == 0 {
                return String::new();
            }
            // SAFETY: non-empty text has a valid pointer, and the caller keeps it live.
            let bytes = unsafe { slice::from_raw_parts(self.data, self.size) };
            String::from_utf8_lossy(bytes).into_owned()
        }
    }

    #[repr(C)]
    pub struct Definitions {
        pub name: Str,
        pub source: Str,
    }

    #[repr(C)]
    pub struct Diagnostic {
        pub syntax: bool,
        pub module: Str,
        pub line: u32,
        pub column: u32,
        pub end_line: u32,
        pub end_column: u32,
        pub message: Str,
    }

    #[repr(C)]
    pub struct Host {
        pub context: *mut c_void,
        pub resolve: unsafe extern "C" fn(*mut c_void, Str, Str, *mut c_void),
        pub source: unsafe extern "C" fn(*mut c_void, Str, *mut c_void),
        pub diagnostic: unsafe extern "C" fn(*mut c_void, *const Diagnostic),
        pub failure: unsafe extern "C" fn(*mut c_void, c_int, Str),
    }

    unsafe extern "C" {
        pub fn luau_check_run(
            host: *const Host,
            roots: *const Str,
            root_count: usize,
            definitions: *const Definitions,
            definition_count: usize,
        );
        pub fn luau_check_answer(answer: *mut c_void, text: Str);
    }
}
