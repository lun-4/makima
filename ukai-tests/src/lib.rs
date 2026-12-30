//! Where the tests of the whole of ukai find makima. They are a package of their own, or every test of
//! makima would build ukai.

use std::env;
use std::path::PathBuf;

/// Names the makima to test.
const PROGRAM_ENV: &str = "MAKIMA_TEST_PROGRAM";
const NAME: &str = "makima";

/// The makima that was built with these tests, beside them in the target folder. Nobody builds it for
/// `cargo nextest run -p ukai-tests`: `just test` and `just test-ukai` do.
#[must_use]
pub fn program() -> String {
    let named = env::var_os(PROGRAM_ENV).map(PathBuf::from);
    let program = named.or_else(|| {
        // Cargo puts tests some folders below the programs, and how many depends on its version.
        let test = env::current_exe().expect("the path of this test");
        let name = format!("{NAME}{}", env::consts::EXE_SUFFIX);
        let mut around = test.ancestors().skip(1).map(|folder| folder.join(&name));
        around.find(|program| program.is_file())
    });
    let program = program.unwrap_or_else(|| {
        panic!("no {NAME} above this test; `cargo build` makes it, or name one in {PROGRAM_ENV}")
    });
    program.to_str().expect("a path in UTF-8").to_owned()
}
