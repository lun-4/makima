use std::{
    env, fs, io,
    path::{Path, PathBuf},
};

// Only pins the Luau release that mlua-sys links; see the workspace manifest.
use luau0_src as _;

const VENDOR: &str = "vendor/luau";
const SHIM: &str = "src/check.cpp";
const FLAG_DEFINITION: &str = "LUAU_FASTFLAGVARIABLE(";
const FLAG_LIST: &str = "analysis_flags.inc";
const INCLUDES: [&str; 6] = ["Analysis", "Ast", "Config", "Common", "Compiler", "VM"];

fn main() -> io::Result<()> {
    println!("cargo:rerun-if-changed={VENDOR}");
    println!("cargo:rerun-if-changed={SHIM}");

    let vendor = Path::new(VENDOR);
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
    let mut sources = fs::read_dir(vendor.join("Analysis/src"))?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<io::Result<Vec<_>>>()?;
    sources.retain(|path| path.extension().is_some_and(|extension| extension == "cpp"));
    sources.sort();
    fs::write(out_dir.join(FLAG_LIST), analysis_flags(&sources)?)?;

    let mut build = cc::Build::new();
    build
        .cpp(true)
        .std("c++17")
        .warnings(false)
        .debug(false)
        .include(&out_dir)
        .includes(INCLUDES.map(|library| vendor.join(library).join("include")))
        .files(&sources)
        .file(SHIM);

    // These must match what luau0-src passes for mlua-sys, or the two halves
    // of Luau disagree about layouts and symbol names.
    build
        .define("LUAI_MAXCSTACK", "1000000")
        .define("LUA_VECTOR_SIZE", "3")
        .define("LUA_API", "extern \"C\"");
    if cfg!(debug_assertions) {
        build.define("LUAU_ENABLE_ASSERT", None);
    } else {
        build.flag_if_supported("-fno-math-errno");
    }

    // The solver is several times slower and uses far more stack at -O0.
    if env::var("OPT_LEVEL").is_ok_and(|level| level == "0") {
        build.opt_level(1);
    }
    build.compile("luauanalysis");
    Ok(())
}

/// The names of the flags that Analysis itself defines, as C string literals.
fn analysis_flags(sources: &[PathBuf]) -> io::Result<String> {
    let mut flags = String::new();
    for source in sources {
        for line in fs::read_to_string(source)?.lines() {
            let name = line
                .strip_prefix(FLAG_DEFINITION)
                .and_then(|rest| rest.split([',', ')']).next());
            if let Some(name) = name {
                flags.push_str(&format!("\"{name}\",\n"));
            }
        }
    }
    Ok(flags)
}
