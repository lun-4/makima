//! Named places where a test has a process stop, so that it can kill it, or
//! another one, exactly there. They do nothing in a release build.

/// `<step>=<directory>`. The process puts a file named after the step into the
/// directory, and goes on once that is gone.
#[cfg(debug_assertions)]
pub const HALT_ENV: &str = "MAKIMA_TEST_HALT";

/// Blocks while a test wants {step} halted.
#[cfg(debug_assertions)]
pub fn halt_at(step: &str) {
    use std::path::Path;
    use std::time::Duration;
    use std::{env, fs, thread};

    const POLL: Duration = Duration::from_millis(5);
    let Ok(wanted) = env::var(HALT_ENV) else {
        return;
    };
    let Some((_, dir)) = wanted.split_once('=').filter(|(named, _)| *named == step) else {
        return;
    };
    let reached = Path::new(dir).join(step);
    if let Err(error) = fs::write(&reached, "") {
        return tracing::error!(%error, step, "a halt was not announced");
    }
    while reached.exists() {
        thread::sleep(POLL);
    }
}

#[cfg(not(debug_assertions))]
pub fn halt_at(_step: &str) {}
