//! Embeds the `ukai-core.wasm` that `just web-core` built. Without one, makima still builds, and
//! says at run time what it lacks.

#[path = "../ukai-web/built.rs"]
mod built;

use std::{env, fs, io, path::PathBuf};

use self::built::{CORE, Dist};

const CORE_FILE: &str = "core.rs";

fn main() -> io::Result<()> {
    println!("cargo:rerun-if-changed=../ukai-web/built.rs");
    let files = Dist::find()?.files(&CORE)?.unwrap_or_default();
    let core = match files.first() {
        Some(path) => format!("Some(include_bytes!({path:?}))"),
        None => "None".to_owned(),
    };
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
    fs::write(out.join(CORE_FILE), core)
}
