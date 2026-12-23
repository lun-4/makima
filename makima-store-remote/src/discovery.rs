//! `storage-server.json`: how a makima sharing the state dir finds the
//! running `storage serve`, and how it tells a live server file from one a
//! crashed server or a previous boot left behind.

use std::fs;
use std::io;
use std::path::PathBuf;

use makima_storage::{StateDir, StorageError, atomic_write_owner_only};
use serde::{Deserialize, Serialize};

use crate::protocol::{TOKEN_BYTES, generate_token};

pub const DISCOVERY_FILE: &str = "storage-server.json";
/// Held by the running server for its whole life.
pub const SERVER_LOCK_FILE: &str = "storage-server.lock";
/// The server token, kept across restarts; deleting it rotates the token.
pub const TOKEN_FILE: &str = "storage-server.token";
/// Has the token for a client that cannot read the file.
pub const STORAGE_TOKEN_ENV: &str = "MAKIMA_STORAGE_TOKEN";

/// The machine and boot a server runs in. A boot id that no OS provides is
/// empty, which leaves the server lock as the only liveness signal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostId {
    pub hostname: String,
    pub boot_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveryFile {
    pub url: String,
    pub token: String,
    pub protocol_version: u32,
    pub pid: u32,
    pub host_id: HostId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Discovery {
    /// Another machine wrote it: connect to its server.
    Foreign,
    /// Left by a server of this host that is gone: ignore and remove it.
    Stale,
    /// Our own server is running; this host keeps using the store locally.
    Local,
}

/// What probing [`SERVER_LOCK_FILE`] said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerLock {
    /// A server of this host holds it: it is running.
    Held,
    Free,
    /// Not probed (a shared mount, where locks do not hold) or the probe
    /// failed.
    Unknown,
}

/// A held lock is authoritative: the boot id only decides when the lock
/// cannot, since a boot id derived from uptime may drift across sleep.
pub fn classify(file: &DiscoveryFile, ours: &HostId, lock: ServerLock) -> Discovery {
    if file.host_id.hostname != ours.hostname {
        return Discovery::Foreign;
    }
    match lock {
        ServerLock::Held => Discovery::Local,
        ServerLock::Free => Discovery::Stale,
        ServerLock::Unknown if file.host_id.boot_id == ours.boot_id => Discovery::Local,
        ServerLock::Unknown => Discovery::Stale,
    }
}

pub fn path(dir: &StateDir) -> PathBuf {
    dir.path().join(DISCOVERY_FILE)
}

/// `None` when no server file exists.
pub fn read(dir: &StateDir) -> io::Result<Option<DiscoveryFile>> {
    let text = match fs::read(path(dir)) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    serde_json::from_slice(&text)
        .map(Some)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// Readable by the owner only: the file holds the server token.
pub fn write(dir: &StateDir, file: &DiscoveryFile) -> Result<(), StorageError> {
    atomic_write_owner_only(&path(dir), &serde_json::to_vec_pretty(file)?)
}

/// The same token on every start, so makimas still connected to a restarted
/// server reconnect with the token they already hold.
pub fn server_token(dir: &StateDir) -> Result<String, StorageError> {
    let path = dir.path().join(TOKEN_FILE);
    match fs::read_to_string(&path) {
        Ok(stored) if is_token(stored.trim()) => return Ok(stored.trim().to_owned()),
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let token = generate_token();
    atomic_write_owner_only(&path, token.as_bytes())?;
    Ok(token)
}

fn is_token(candidate: &str) -> bool {
    candidate.len() == TOKEN_BYTES * 2 && candidate.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub fn remove(dir: &StateDir) -> io::Result<()> {
    match fs::remove_file(path(dir)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

impl HostId {
    pub fn current() -> io::Result<Self> {
        Ok(Self {
            hostname: os::hostname()?,
            boot_id: os::boot_id()?,
        })
    }
}

#[cfg(unix)]
mod os {
    use std::io;

    pub fn hostname() -> io::Result<String> {
        Ok(rustix::system::uname()
            .nodename()
            .to_string_lossy()
            .into_owned())
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub fn boot_id() -> io::Result<String> {
        const BOOT_ID: &str = "/proc/sys/kernel/random/boot_id";
        Ok(std::fs::read_to_string(BOOT_ID)?.trim().to_owned())
    }

    #[cfg(target_os = "macos")]
    pub fn boot_id() -> io::Result<String> {
        use std::ffi::CStr;
        use std::ptr;

        const UUID_BYTES: usize = 64;
        let mut buf = [0u8; UUID_BYTES];
        let mut len = buf.len();
        // SAFETY: the name is NUL-terminated and `len` is `buf`'s capacity, so
        // the kernel writes at most `len` bytes into `buf`.
        let status = unsafe {
            libc::sysctlbyname(
                c"kern.bootsessionuuid".as_ptr(),
                buf.as_mut_ptr().cast(),
                &mut len,
                ptr::null_mut(),
                0,
            )
        };
        if status != 0 {
            return Err(io::Error::last_os_error());
        }
        let uuid = CStr::from_bytes_until_nul(&buf[..len])
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        Ok(uuid.to_string_lossy().into_owned())
    }

    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    pub fn boot_id() -> io::Result<String> {
        Ok(String::new())
    }
}

#[cfg(windows)]
mod os {
    use std::io;
    use std::time::{SystemTime, UNIX_EPOCH};

    use windows_sys::Win32::System::SystemInformation::{
        ComputerNameDnsHostname, GetComputerNameExW, GetTickCount64,
    };

    const MINUTE_MS: u64 = 60_000;
    const MAX_NAME_UNITS: usize = 256;

    pub fn hostname() -> io::Result<String> {
        let mut buf = [0u16; MAX_NAME_UNITS];
        let mut len = buf.len() as u32;
        // SAFETY: `len` is `buf`'s capacity in UTF-16 units; on success it holds
        // the written length without the terminator.
        let ok = unsafe { GetComputerNameExW(ComputerNameDnsHostname, buf.as_mut_ptr(), &mut len) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(String::from_utf16_lossy(&buf[..len as usize]))
    }

    /// The boot time, rounded to the minute so two reads in one boot agree.
    pub fn boot_id() -> io::Result<String> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_millis() as u64;
        // SAFETY: no arguments, no preconditions.
        let uptime_ms = unsafe { GetTickCount64() };
        let boot_minute = (now_ms.saturating_sub(uptime_ms) + MINUTE_MS / 2) / MINUTE_MS;
        Ok(boot_minute.to_string())
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const HOST: &str = "host";
    const BOOT: &str = "boot-1";
    const OTHER_BOOT: &str = "boot-0";

    fn host(hostname: &str, boot_id: &str) -> HostId {
        HostId {
            hostname: hostname.to_owned(),
            boot_id: boot_id.to_owned(),
        }
    }

    fn file(host_id: HostId) -> DiscoveryFile {
        DiscoveryFile {
            url: "ws://127.0.0.1:7744/v1/store".to_owned(),
            token: "token".to_owned(),
            protocol_version: 1,
            pid: 7,
            host_id,
        }
    }

    #[test]
    fn server_token_is_stable_until_deleted() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let first = server_token(&dir).unwrap();

        assert_eq!(server_token(&dir).unwrap(), first);

        fs::write(dir.path().join(TOKEN_FILE), "not a token").unwrap();
        let replaced = server_token(&dir).unwrap();
        assert_ne!(replaced, first);
        assert!(is_token(&replaced));

        fs::remove_file(dir.path().join(TOKEN_FILE)).unwrap();
        assert_ne!(server_token(&dir).unwrap(), replaced);
    }

    #[test_case(host("vm", BOOT), ServerLock::Free, Discovery::Foreign; "other_hostname_is_foreign")]
    #[test_case(host("vm", BOOT), ServerLock::Held, Discovery::Foreign; "other_hostname_ignores_lock")]
    #[test_case(host(HOST, OTHER_BOOT), ServerLock::Held, Discovery::Local; "held_lock_wins_over_other_boot")]
    #[test_case(host(HOST, BOOT), ServerLock::Held, Discovery::Local; "same_boot_lock_held_is_local")]
    #[test_case(host(HOST, BOOT), ServerLock::Free, Discovery::Stale; "same_boot_lock_free_is_stale")]
    #[test_case(host(HOST, OTHER_BOOT), ServerLock::Unknown, Discovery::Stale; "unprobed_other_boot_is_stale")]
    #[test_case(host(HOST, BOOT), ServerLock::Unknown, Discovery::Local; "unprobed_same_boot_is_local")]
    fn classify_discovery(writer: HostId, lock: ServerLock, expected: Discovery) {
        assert_eq!(classify(&file(writer), &host(HOST, BOOT), lock), expected);
    }

    #[test]
    fn discovery_file_round_trips_and_removes() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = StateDir::from_path(tmp.path().to_path_buf());
        let written = file(host(HOST, BOOT));
        assert_eq!(read(&dir).unwrap(), None);

        write(&dir, &written).unwrap();

        assert_eq!(read(&dir).unwrap(), Some(written));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            const OWNER_ONLY: u32 = 0o600;
            let mode = fs::metadata(path(&dir)).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, OWNER_ONLY);
        }
        remove(&dir).unwrap();
        remove(&dir).unwrap();
        assert_eq!(read(&dir).unwrap(), None);
    }

    #[test]
    fn current_host_id_is_stable() {
        let first = HostId::current().unwrap();

        assert!(!first.hostname.is_empty());
        #[cfg(unix)]
        assert_eq!(HostId::current().unwrap(), first);
    }
}
