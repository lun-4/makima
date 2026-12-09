use std::sync::OnceLock;

use makima_storage::version::{self, CURRENT, is_newer};

static LATEST: OnceLock<String> = OnceLock::new();

pub(crate) fn latest_version() -> Option<&'static str> {
    LATEST.get().map(|s| s.as_str())
}

pub(crate) fn spawn_check() {
    smol::spawn(async {
        match version::fetch_latest_async().await {
            Ok(v) if is_newer(&v, CURRENT) => {
                let _ = LATEST.set(v);
            }
            Ok(_) => {}
            Err(e) => {
                tracing::debug!(error = %e, "update check failed");
            }
        }
    })
    .detach();
}

/// Test-only: plant a reported latest version to drive the "still splash
/// repaints once on a newer version" regression check. `OnceLock` sets once.
#[cfg(test)]
pub(crate) fn set_latest_for_test(v: &'static str) -> bool {
    LATEST.set(v.to_owned()).is_ok()
}
