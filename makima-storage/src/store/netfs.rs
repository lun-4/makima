//! Whether a directory sits on a filesystem shared with other machines,
//! where SQLite's locks cannot be trusted and `makima.db` must not be opened.

use std::io;
#[cfg(windows)]
use std::os::windows::ffi::OsStrExt;
#[cfg(windows)]
use std::path::Component;
use std::path::{Path, PathBuf};

use tracing::warn;
#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::GetDriveTypeW;
#[cfg(windows)]
use windows_sys::Win32::System::WindowsProgramming::DRIVE_REMOTE;

use crate::paths::canonicalize_clean;

/// What [`fstype`] reports on Windows for a mapped or UNC network drive.
const REMOTE_DRIVE: &str = "remote";
const SHARED_FSTYPES: &[&str] = &[
    "nfs",
    "nfs4",
    "cifs",
    "smb3",
    "smbfs",
    "9p",
    "virtiofs",
    "ceph",
    "afs",
    "fuse.sshfs",
    "webdav",
    "afpfs",
    "vboxsf",
    "vmhgfs",
    "fuse.vmhgfs-fuse",
    "prl_fs",
    "fuse.grpcfuse",
    "fakeowner",
    REMOTE_DRIVE,
];
#[cfg(target_os = "linux")]
const MOUNTINFO: &str = "/proc/self/mountinfo";
/// Separates the mount fields from the filesystem fields in a mountinfo line.
const MOUNTINFO_SEPARATOR: &str = " - ";
const MOUNT_POINT_FIELD: usize = 4;
pub const UNKNOWN_MOUNT_WARNING: &str = "cannot tell whether the state dir is on a shared mount, so it counts as local; if it is shared, run `makima storage serve` on the host";

/// The fstype of the shared filesystem holding `path`, `None` when it is
/// local. Fails when the filesystem cannot be told, as in a sandbox that
/// hides mountinfo.
pub fn probe(path: &Path) -> io::Result<Option<String>> {
    Ok(fstype(&canonicalize_clean(path))?.filter(|fstype| is_shared(fstype)))
}

/// [`probe`], counting a filesystem that cannot be told as local rather
/// than leaving makima unable to open any store.
pub fn shared_mount(path: &Path) -> Option<String> {
    probe(path).unwrap_or_else(|error| {
        warn!(%error, path = %path.display(), "{UNKNOWN_MOUNT_WARNING}");
        None
    })
}

pub fn is_shared(fstype: &str) -> bool {
    SHARED_FSTYPES.contains(&fstype)
}

#[cfg(target_os = "linux")]
fn fstype(path: &Path) -> io::Result<Option<String>> {
    fstype_in(path, Path::new(MOUNTINFO))
}

#[cfg(target_os = "linux")]
fn fstype_in(path: &Path, mountinfo: &Path) -> io::Result<Option<String>> {
    let mountinfo = std::fs::read_to_string(mountinfo).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("read {}: {error}", mountinfo.display()),
        )
    })?;
    Ok(fstype_for(path, &mountinfo).map(str::to_owned))
}

#[cfg(target_os = "macos")]
fn fstype(path: &Path) -> io::Result<Option<String>> {
    let stat = rustix::fs::statfs(path)?;
    let name: Vec<u8> = stat
        .f_fstypename
        .iter()
        .take_while(|byte| **byte != 0)
        .map(|byte| *byte as u8)
        .collect();
    Ok(Some(String::from_utf8_lossy(&name).into_owned()))
}

#[cfg(windows)]
fn fstype(path: &Path) -> io::Result<Option<String>> {
    let mut root = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => root.push(component.as_os_str()),
            _ => break,
        }
    }
    let wide: Vec<u16> = root.as_os_str().encode_wide().chain([0]).collect();
    // SAFETY: `wide` is a NUL-terminated UTF-16 path that outlives the call.
    let drive_type = unsafe { GetDriveTypeW(wide.as_ptr()) };
    Ok((drive_type == DRIVE_REMOTE).then(|| REMOTE_DRIVE.to_owned()))
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn fstype(_path: &Path) -> io::Result<Option<String>> {
    Ok(None)
}

/// The fstype of the mount holding `path`: the longest mount point that
/// contains it, the later line winning when mounts are stacked.
pub fn fstype_for<'a>(path: &Path, mountinfo: &'a str) -> Option<&'a str> {
    let mut best: Option<(usize, &str)> = None;
    for line in mountinfo.lines() {
        let Some((mount, filesystem)) = line.split_once(MOUNTINFO_SEPARATOR) else {
            continue;
        };
        let (Some(mount_point), Some(fstype)) = (
            mount.split_whitespace().nth(MOUNT_POINT_FIELD),
            filesystem.split_whitespace().next(),
        ) else {
            continue;
        };
        let mount_point = unescape(mount_point);
        if !path.starts_with(&mount_point) {
            continue;
        }
        let depth = mount_point.components().count();
        if best.is_none_or(|(best_depth, _)| depth >= best_depth) {
            best = Some((depth, fstype));
        }
    }
    best.map(|(_, fstype)| fstype)
}

/// mountinfo writes space, tab, newline and backslash as `\` and three octal digits.
fn unescape(field: &str) -> PathBuf {
    let bytes = field.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let octal = bytes
            .get(index + 1..index + 4)
            .filter(|_| bytes[index] == b'\\')
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        match octal {
            Some(byte) => {
                out.push(byte);
                index += 4;
            }
            None => {
                out.push(bytes[index]);
                index += 1;
            }
        }
    }
    PathBuf::from(String::from_utf8_lossy(&out).into_owned())
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[cfg(target_os = "linux")]
    const MISSING_MOUNTINFO: &str = "missing-mountinfo";
    const MOUNTINFO_FIXTURE: &str = "\
22 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw
23 22 0:21 / /proc rw,nosuid shared:5 - proc proc rw
30 22 259:3 / /home rw,relatime shared:2 - btrfs /dev/nvme0n1p3 rw,subvol=/home
41 30 0:45 / /home/luna/state rw,relatime shared:9 - virtiofs state rw
42 22 0:46 / /mnt/plan9 rw,relatime - 9p hostshare rw,trans=virtio
43 22 0:47 / /mnt/nfs rw,relatime - nfs4 server:/export rw,vers=4.2
44 22 0:48 / /mnt/smb rw,relatime - cifs //server/share rw
48 22 0:52 / /media/sf_state rw,relatime - vboxsf state rw
49 22 0:53 / /mnt/hgfs rw,relatime - fuse.vmhgfs-fuse vmhgfs-fuse rw
50 22 0:54 / /media/psf rw,relatime - prl_fs none rw
51 22 0:55 / /run/desktop/mnt/host rw,relatime - fakeowner grpcfuse rw
45 22 0:49 / /mnt/with\\040space rw,relatime - nfs4 server:/spaced rw
46 22 0:50 / /mnt/stacked rw,relatime - nfs4 server:/old rw
47 46 0:51 / /mnt/stacked rw,relatime - ext4 /dev/sdb1 rw
";

    #[test_case("/etc/makima", Some("ext4"); "root_ext4")]
    #[test_case("/home/luna/maki", Some("btrfs"); "btrfs_home")]
    #[test_case("/home/luna/state/makima", Some("virtiofs"); "nested_virtiofs")]
    #[test_case("/home/luna/statefile", Some("btrfs"); "prefix_is_not_a_parent")]
    #[test_case("/mnt/plan9/state", Some("9p"); "plan9")]
    #[test_case("/mnt/nfs", Some("nfs4"); "nfs4_mount_point_itself")]
    #[test_case("/mnt/smb/x", Some("cifs"); "cifs")]
    #[test_case("/media/sf_state/makima", Some("vboxsf"); "virtualbox_shared_folder")]
    #[test_case("/mnt/hgfs/state", Some("fuse.vmhgfs-fuse"); "vmware_shared_folder")]
    #[test_case("/media/psf/state", Some("prl_fs"); "parallels_shared_folder")]
    #[test_case("/run/desktop/mnt/host/state", Some("fakeowner"); "docker_desktop_host_mount")]
    #[test_case("/mnt/with space/x", Some("nfs4"); "escaped_mount_point")]
    #[test_case("/mnt/stacked/x", Some("ext4"); "stacked_mount_takes_the_later_line")]
    fn fstype_for_mountinfo(path: &str, expected: Option<&str>) {
        assert_eq!(fstype_for(Path::new(path), MOUNTINFO_FIXTURE), expected);
    }

    #[test_case("virtiofs", true; "virtiofs")]
    #[test_case("9p", true; "plan9")]
    #[test_case("nfs4", true; "nfs4")]
    #[test_case("cifs", true; "cifs")]
    #[test_case("vboxsf", true; "vboxsf")]
    #[test_case("vmhgfs", true; "vmhgfs")]
    #[test_case("fuse.vmhgfs-fuse", true; "vmhgfs_fuse")]
    #[test_case("prl_fs", true; "prl_fs")]
    #[test_case("fuse.grpcfuse", true; "grpcfuse")]
    #[test_case("fakeowner", true; "fakeowner")]
    #[test_case(REMOTE_DRIVE, true; "windows_remote_drive")]
    #[test_case("ext4", false; "ext4")]
    #[test_case("btrfs", false; "btrfs")]
    fn shared_fstypes(fstype: &str, shared: bool) {
        assert_eq!(is_shared(fstype), shared);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unreadable_mountinfo_names_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join(MISSING_MOUNTINFO);

        let error = fstype_in(dir.path(), &missing).unwrap_err();

        assert!(
            error.to_string().contains(&missing.display().to_string()),
            "{error}"
        );
    }
}
