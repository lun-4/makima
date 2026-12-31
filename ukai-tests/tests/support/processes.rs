//! What the tests see of other processes: `/proc` on Linux, and the kernel's calls for it on macOS.
//! Arguments and variables come as on Linux, each ended by a zero byte.

pub use os::{
    all, arguments, environment, folder, is_paused, is_running, open_files, thread_names,
};

#[cfg(target_os = "linux")]
mod os {
    use std::fs;
    use std::io;
    use std::path::{Path, PathBuf};

    pub fn all() -> Vec<u32> {
        let processes = fs::read_dir("/proc").into_iter().flatten().flatten();
        let pids = processes.filter_map(|process| process.file_name().to_str()?.parse().ok());
        pids.collect()
    }

    /// The folder that {pid} works in.
    pub fn folder(pid: u32) -> Option<PathBuf> {
        fs::read_link(format!("/proc/{pid}/cwd")).ok()
    }

    pub fn environment(pid: u32) -> io::Result<Vec<u8>> {
        fs::read(format!("/proc/{pid}/environ"))
    }

    pub fn arguments(pid: u32) -> io::Result<Vec<u8>> {
        fs::read(format!("/proc/{pid}/cmdline"))
    }

    fn state_of(process: &Path) -> Option<char> {
        let stat = fs::read_to_string(process.join("stat")).ok()?;
        stat.rsplit(") ").next()?.chars().next()
    }

    pub fn is_running(pid: u32) -> bool {
        // A zombie is over: its parent only did not look yet.
        state_of(Path::new(&format!("/proc/{pid}"))).is_some_and(|state| state != 'Z')
    }

    pub fn is_paused(pid: u32) -> bool {
        let mut threads = fs::read_dir(format!("/proc/{pid}/task")).unwrap();
        threads.all(|thread| state_of(&thread.unwrap().path()).is_none_or(|state| state == 'T'))
    }

    pub fn thread_names(pid: u32) -> Vec<String> {
        let threads = fs::read_dir(format!("/proc/{pid}/task")).unwrap().flatten();
        let names =
            threads.filter_map(|thread| fs::read_to_string(thread.path().join("comm")).ok());
        names.map(|name| name.trim_end().to_owned()).collect()
    }

    pub fn open_files(pid: u32) -> Vec<PathBuf> {
        fs::read_dir(format!("/proc/{pid}/fd"))
            .unwrap()
            .filter_map(|file| fs::read_link(file.unwrap().path()).ok())
            .collect()
    }
}

#[cfg(target_os = "macos")]
mod os {
    use std::ffi::{CStr, c_int, c_void};
    use std::io;
    use std::mem;
    use std::path::PathBuf;
    use std::process::Command;
    use std::ptr;

    /// More than run on a machine that tests.
    const MOST_PROCESSES: usize = 1 << 16;
    const ARGC_BYTES: usize = mem::size_of::<c_int>();
    const MOST_THREADS: usize = 1 << 12;
    /// Of `<sys/proc_info.h>`, which libc lacks.
    const PROC_PIDLISTTHREADS: c_int = 6;
    const LSOF: &str = "/usr/sbin/lsof";
    const LSOF_NAME: char = 'n';

    pub fn all() -> Vec<u32> {
        let mut pids = vec![0 as c_int; MOST_PROCESSES];
        let bytes = c_int::try_from(pids.len() * mem::size_of::<c_int>()).unwrap();
        // SAFETY: the buffer has room for as many bytes as it is said to have.
        let found = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), bytes) };
        pids.truncate(usize::try_from(found).unwrap_or(0));
        pids.into_iter()
            .filter_map(|pid| u32::try_from(pid).ok())
            .collect()
    }

    /// The folder that {pid} works in.
    pub fn folder(pid: u32) -> Option<PathBuf> {
        // SAFETY: the struct is plain data, for which zeroes are valid.
        let mut info: libc::proc_vnodepathinfo = unsafe { mem::zeroed() };
        let size = c_int::try_from(mem::size_of_val(&info)).unwrap();
        // SAFETY: the kernel writes at most `size` bytes into `info`.
        let got = unsafe {
            libc::proc_pidinfo(
                c_int::try_from(pid).ok()?,
                libc::PROC_PIDVNODEPATHINFO,
                0,
                ptr::from_mut(&mut info).cast(),
                size,
            )
        };
        if got != size {
            return None;
        }
        let path = info.pvi_cdir.vip_path.as_flattened();
        // SAFETY: the kernel ends the path with a zero byte, within the array.
        let path = unsafe { CStr::from_ptr(path.as_ptr()) };
        Some(PathBuf::from(path.to_str().ok()?))
    }

    /// The arguments and the variables of {pid}, in the layout of `KERN_PROCARGS2`: the number of
    /// arguments, the path of the program, then arguments and variables, each ended by zero bytes.
    fn arguments_and_environment(pid: u32) -> io::Result<(Vec<u8>, Vec<u8>)> {
        let mut name = [
            libc::CTL_KERN,
            libc::KERN_PROCARGS2,
            c_int::try_from(pid).map_err(io::Error::other)?,
        ];
        let mut size = 0;
        let length = u32::try_from(name.len()).unwrap();
        // SAFETY: without a buffer the kernel only says how large it has to be.
        let asked = unsafe {
            libc::sysctl(
                name.as_mut_ptr(),
                length,
                ptr::null_mut(),
                &raw mut size,
                ptr::null_mut(),
                0,
            )
        };
        if asked != 0 {
            return Err(io::Error::last_os_error());
        }
        let mut buffer = vec![0u8; size];
        // SAFETY: the buffer has room for `size` bytes, and the kernel writes no more.
        let read = unsafe {
            libc::sysctl(
                name.as_mut_ptr(),
                length,
                buffer.as_mut_ptr().cast::<c_void>(),
                &raw mut size,
                ptr::null_mut(),
                0,
            )
        };
        if read != 0 {
            return Err(io::Error::last_os_error());
        }
        buffer.truncate(size);
        let (count, rest) = buffer.split_at(ARGC_BYTES.min(buffer.len()));
        let count = usize::try_from(c_int::from_ne_bytes(
            count.try_into().map_err(io::Error::other)?,
        ))
        .map_err(io::Error::other)?;
        // The path of the program, the zero bytes that pad it, then `count` arguments and the variables.
        let program = rest
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(rest.len());
        let padding = rest[program..]
            .iter()
            .take_while(|byte| **byte == 0)
            .count();
        let mut parts = rest[program + padding..].split(|byte| *byte == 0);
        let arguments = ended(parts.by_ref().take(count));
        Ok((arguments, ended(parts.filter(|part| !part.is_empty()))))
    }

    fn ended<'a>(parts: impl Iterator<Item = &'a [u8]>) -> Vec<u8> {
        parts.fold(Vec::new(), |mut all, part| {
            all.extend_from_slice(part);
            all.push(0);
            all
        })
    }

    pub fn environment(pid: u32) -> io::Result<Vec<u8>> {
        Ok(arguments_and_environment(pid)?.1)
    }

    pub fn arguments(pid: u32) -> io::Result<Vec<u8>> {
        Ok(arguments_and_environment(pid)?.0)
    }

    fn status(pid: u32) -> Option<u32> {
        // SAFETY: the struct is plain data, for which zeroes are valid.
        let mut info: libc::proc_bsdinfo = unsafe { mem::zeroed() };
        let size = c_int::try_from(mem::size_of_val(&info)).unwrap();
        // SAFETY: the kernel writes at most `size` bytes into `info`.
        let got = unsafe {
            libc::proc_pidinfo(
                c_int::try_from(pid).ok()?,
                libc::PROC_PIDTBSDINFO,
                0,
                ptr::from_mut(&mut info).cast(),
                size,
            )
        };
        (got == size).then_some(info.pbi_status)
    }

    pub fn is_running(pid: u32) -> bool {
        // A zombie is over: its parent only did not look yet.
        status(pid).is_some_and(|status| status != libc::SZOMB)
    }

    pub fn is_paused(pid: u32) -> bool {
        status(pid).is_none_or(|status| status == libc::SSTOP)
    }

    pub fn thread_names(pid: u32) -> Vec<String> {
        let Ok(pid) = c_int::try_from(pid) else {
            return Vec::new();
        };
        let mut threads = vec![0u64; MOST_THREADS];
        let bytes = c_int::try_from(threads.len() * mem::size_of::<u64>()).unwrap();
        // SAFETY: the buffer has room for as many bytes as it is said to have.
        let listed = unsafe {
            libc::proc_pidinfo(
                pid,
                PROC_PIDLISTTHREADS,
                0,
                threads.as_mut_ptr().cast(),
                bytes,
            )
        };
        threads.truncate(usize::try_from(listed).unwrap_or(0) / mem::size_of::<u64>());
        let name = |thread: u64| {
            // SAFETY: the struct is plain data, for which zeroes are valid.
            let mut info: libc::proc_threadinfo = unsafe { mem::zeroed() };
            let size = c_int::try_from(mem::size_of_val(&info)).unwrap();
            // SAFETY: the kernel writes at most `size` bytes into `info`.
            let got = unsafe {
                libc::proc_pidinfo(
                    pid,
                    libc::PROC_PIDTHREADINFO,
                    thread,
                    ptr::from_mut(&mut info).cast(),
                    size,
                )
            };
            // SAFETY: the kernel ends the name with a zero byte, within the array.
            let name = unsafe { CStr::from_ptr(info.pth_name.as_ptr()) };
            (got == size).then(|| name.to_string_lossy().into_owned())
        };
        threads.into_iter().filter_map(name).collect()
    }

    /// macOS tells the paths of open files only to `lsof`.
    pub fn open_files(pid: u32) -> Vec<PathBuf> {
        let listed = Command::new(LSOF)
            .args(["-n", "-P", "-F", "n", "-p", &pid.to_string()])
            .output()
            .unwrap();
        assert!(
            listed.status.success(),
            "{LSOF} could not list the files of {pid} ({}): {}",
            listed.status,
            String::from_utf8_lossy(&listed.stderr)
        );
        let listed = String::from_utf8_lossy(&listed.stdout);
        let names = listed
            .lines()
            .filter_map(|line| line.strip_prefix(LSOF_NAME));
        names.map(PathBuf::from).collect()
    }
}
