//! Worker processes, apart from what is said to them.

#[cfg(unix)]
use std::io;
use std::process::{Command, ExitStatus};

/// Has the process live on when the terminal of this one closes, and not hear an interrupt in it.
pub(crate) fn detach(command: &mut Command) {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: `setsid` is async-signal-safe.
        unsafe {
            command.pre_exec(|| Ok(rustix::process::setsid().map(drop)?));
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // Not `DETACHED_PROCESS`: without a console, every program that it runs opens a window.
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        command.creation_flags(CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP);
    }
}

/// Ends what is left of a process that began with [`detach`]: the launcher of a sandbox may be gone
/// and the worker in it not.
pub(crate) fn end_group(pid: u32) {
    #[cfg(unix)]
    if let Ok(pid) = to_pid(pid) {
        // Most often nothing is left.
        let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
    }
    #[cfg(not(unix))]
    let _ = pid;
}

/// Whether something ended it by force.
pub(crate) fn was_killed(status: ExitStatus) -> bool {
    #[cfg(unix)]
    return std::os::unix::process::ExitStatusExt::signal(&status).is_some();
    #[cfg(not(unix))]
    return !status.success();
}

#[cfg(unix)]
fn to_pid(pid: u32) -> io::Result<rustix::process::Pid> {
    i32::try_from(pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
        .ok_or_else(|| io::ErrorKind::InvalidInput.into())
}
