//! The programs that a makima under test may find.

use std::env;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

/// Makima starts these by itself to ask for their models.
const PROVIDER_CLIS: [&str; 1] = ["claude"];
/// What Claude Code writes to its home as soon as it starts.
const TRACES: [&str; 2] = [".claude", ".claude.json"];
/// In the folder that the tests cannot do without.
const NEEDED: &str = "sh";

/// The `PATH` of this process, without the folders that have the CLI of a provider.
pub fn path() -> OsString {
    let path = env::var_os("PATH").unwrap_or_default();
    let has = |dir: &Path, program: &str| dir.join(program).exists();
    let kept: Vec<PathBuf> = env::split_paths(&path)
        .filter(|dir| !PROVIDER_CLIS.iter().any(|cli| has(dir, cli)))
        .collect();
    assert!(
        kept.iter().any(|dir| has(dir, NEEDED)),
        "no '{NEEDED}' in PATH outside the folders that have one of {PROVIDER_CLIS:?}"
    );
    env::join_paths(kept).unwrap()
}

/// Fails when a makima with this `home` started the real CLI of a provider.
pub fn assert_no_provider_cli(home: &Path) {
    for trace in TRACES {
        assert!(
            !home.join(trace).exists(),
            "a test started the real Claude Code: it left {trace} in its home"
        );
    }
}
