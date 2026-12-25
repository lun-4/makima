//! Memory that a long session leaves behind once it is open.

/// The size of the records from which on a session counts as long. One of 31
/// MB leaves 50 MB behind, and one of 7 MB no more than 15 MB.
pub const LONG_SESSION_BYTES: usize = 8 << 20;

/// Gives freed memory back to the system after a session was loaded from
/// {loaded_bytes} of records, and answers whether it was long enough for
/// that. Loading and drawing one frees far more than it keeps, and glibc
/// holds on to it. Other allocators have no such call, so there this does
/// nothing.
pub fn release_after_load(loaded_bytes: usize) -> bool {
    let long = loaded_bytes >= LONG_SESSION_BYTES;
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    if long {
        smol::unblock(move || glibc::trim(loaded_bytes)).detach();
    }
    long
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod glibc {
    use std::time::Instant;

    use tracing::info;

    /// Blocks for 40 to 450 ms after a session of 300 MB, the longer the
    /// busier the machine, and locks one heap after the other meanwhile. A
    /// thread that allocates can wait for a part of that.
    pub(super) fn trim(loaded_bytes: usize) {
        let started = Instant::now();
        // SAFETY: the call takes no pointer and locks what it changes.
        let released = unsafe { libc::malloc_trim(0) } == 1;
        info!(
            loaded_bytes,
            released,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "gave freed memory back to the system"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    #[test_case(0, false; "new_session")]
    #[test_case(LONG_SESSION_BYTES - 1, false; "short_session")]
    #[test_case(LONG_SESSION_BYTES, true; "long_session")]
    fn only_a_long_session_is_worth_a_release(loaded_bytes: usize, released: bool) {
        assert_eq!(release_after_load(loaded_bytes), released);
    }
}
