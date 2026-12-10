use std::sync::{Mutex, MutexGuard};

mod api;
mod auth;
mod credentials;

/// `providers.toml` lives in the one config dir the process paths point at,
/// so tests that read or write it cannot run beside each other.
fn shared_config() -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    let serial = LOCK.lock().unwrap_or_else(|error| error.into_inner());
    makima_storage::paths::init_shared_for_test();
    serial
}
