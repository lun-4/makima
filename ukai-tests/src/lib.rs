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
    let program = named.unwrap_or_else(|| {
        // `<target>/debug/deps/<test>`.
        let test = env::current_exe().expect("the path of this test");
        let built = test.ancestors().nth(2).expect("a target folder");
        built.join(format!("{NAME}{}", env::consts::EXE_SUFFIX))
    });
    assert!(
        program.is_file(),
        "{} is not there; `cargo build` makes it, or name one in {PROGRAM_ENV}",
        program.display()
    );
    program.to_str().expect("a path in UTF-8").to_owned()
}
