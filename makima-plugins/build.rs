//! Stages the runtime files of `../plugins` into `$OUT_DIR/plugins` for
//! `include_dir!`. Watching the whole tree makes cargo rebuild when a file is
//! added or deleted, which `include_dir!` alone does not notice.

use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

const PLUGINS_DIR: &str = "../plugins";
const STAGED_DIR: &str = "plugins";
const TESTS_DIR: &str = "tests";
const UKAI_FEATURE: &str = "CARGO_FEATURE_UKAI";
/// Only of use with ukai.
const UKAI_PLUGIN: &str = "rc";
const README_PREFIX: &str = "README";

fn main() -> io::Result<()> {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed={PLUGINS_DIR}");
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
    let staged = out_dir.join(STAGED_DIR);
    if staged.exists() {
        fs::remove_dir_all(&staged)?;
    }
    stage(Path::new(PLUGINS_DIR), &staged)?;
    if env::var_os(UKAI_FEATURE).is_none() {
        fs::remove_dir_all(staged.join(UKAI_PLUGIN))?;
    }
    Ok(())
}

/// Specs and READMEs stay on disk: the spec runner reads them from there, and
/// the shipped binary has no use for them.
fn stage(source: &Path, target: &Path) -> io::Result<()> {
    fs::create_dir_all(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name();
        if entry.file_type()?.is_dir() {
            if name != TESTS_DIR {
                stage(&entry.path(), &target.join(&name))?;
            }
        } else if !name.to_string_lossy().starts_with(README_PREFIX) {
            fs::copy(entry.path(), target.join(&name))?;
        }
    }
    Ok(())
}
