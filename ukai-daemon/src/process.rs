//! Worker processes, whoever starts them.

use std::{
    io,
    process::{Command, ExitStatus},
};

/// Has the process live on when the terminal of this one closes, and not hear an interrupt in it.
pub fn detach(command: &mut Command) {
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

/// A process that another one started, so nobody here can wait for it as a child.
#[cfg(target_os = "linux")]
pub(crate) struct Stranger(smol::Async<std::os::fd::OwnedFd>);

/// Holds on to the process itself, so another one that gets its pid later is never meant.
#[cfg(target_os = "linux")]
impl Stranger {
    pub(crate) fn find(pid: u32) -> io::Result<Self> {
        use rustix::process::{PidfdFlags, pidfd_open};

        let handle = pidfd_open(to_pid(pid)?, PidfdFlags::empty())?;
        Ok(Self(smol::Async::new_nonblocking(handle)?))
    }

    /// Resolves once the process is over.
    pub(crate) async fn ended(&self) {
        if let Err(error) = self.0.readable().await {
            tracing::warn!(%error, "the end of a session worker is not seen");
        }
    }

    pub(crate) fn kill(&self) -> io::Result<()> {
        use rustix::process::{Signal, pidfd_send_signal};

        Ok(pidfd_send_signal(self.0.get_ref(), Signal::KILL)?)
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
pub(crate) struct Stranger(rustix::process::Pid);

/// Known by its pid alone here, which it has as long as somebody looks often enough.
#[cfg(all(unix, not(target_os = "linux")))]
impl Stranger {
    pub(crate) fn find(pid: u32) -> io::Result<Self> {
        let pid = to_pid(pid)?;
        rustix::process::test_kill_process(pid)?;
        Ok(Self(pid))
    }

    pub(crate) async fn ended(&self) {
        const LOOK: std::time::Duration = std::time::Duration::from_millis(200);
        while rustix::process::test_kill_process(self.0).is_ok() {
            smol::Timer::after(LOOK).await;
        }
    }

    pub(crate) fn kill(&self) -> io::Result<()> {
        Ok(rustix::process::kill_process(
            self.0,
            rustix::process::Signal::KILL,
        )?)
    }
}

#[cfg(unix)]
fn to_pid(pid: u32) -> io::Result<rustix::process::Pid> {
    i32::try_from(pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
        .ok_or_else(|| io::ErrorKind::InvalidInput.into())
}

/// Known only by its connection here, which ends with it.
#[cfg(not(unix))]
pub(crate) struct Stranger;

#[cfg(not(unix))]
impl Stranger {
    pub(crate) fn find(_pid: u32) -> io::Result<Self> {
        Ok(Self)
    }

    pub(crate) async fn ended(&self) {}

    pub(crate) fn kill(&self) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
