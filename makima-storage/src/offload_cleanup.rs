use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::{Component, Path};

#[cfg(windows)]
mod windows;

#[cfg(unix)]
use unix::Root as PlatformRoot;
#[cfg(windows)]
use windows::Root as PlatformRoot;

pub(crate) struct Root(PlatformRoot);

/// Removes an offload directory beneath a captured root handle without following descendant links.
/// The root is trusted; the relative path must be nonempty and contain only normal components.
/// Missing directories are already removed.
pub fn remove_offload_dir_from(root: &File, relative: &Path) -> io::Result<()> {
    let root = Root::from_file(root)?;
    match root.directory(relative) {
        Ok(_) => root.remove(relative),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

impl Root {
    fn from_file(root: &File) -> io::Result<Self> {
        PlatformRoot::from_file(root).map(Self)
    }

    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        PlatformRoot::open(path).map(Self)
    }

    pub(crate) fn directory(&self, relative: &Path) -> io::Result<Self> {
        validate_relative(relative)?;
        self.0.directory(relative).map(Self)
    }

    pub(crate) fn remove(&self, relative: &Path) -> io::Result<()> {
        validate_relative(relative)?;
        match self.0.remove(relative) {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }
}

fn validate_relative(relative: &Path) -> io::Result<()> {
    if relative.as_os_str().is_empty()
        || relative
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "offload cleanup needs normal relative components",
        ));
    }
    Ok(())
}

#[cfg(unix)]
mod unix {
    use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags};
    use rustix::io::Errno;
    use std::fs::File;
    use std::io;
    use std::path::Path;

    const ROOT_FLAGS: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::CLOEXEC);
    const DESCENDANT_FLAGS: OFlags = ROOT_FLAGS.union(OFlags::NOFOLLOW);

    pub(super) struct Root(File);

    impl Root {
        pub(super) fn from_file(root: &File) -> io::Result<Self> {
            Ok(Self(root.try_clone()?))
        }

        pub(super) fn open(path: &Path) -> io::Result<Self> {
            Ok(Self(File::from(fs::open(path, ROOT_FLAGS, Mode::empty())?)))
        }

        pub(super) fn directory(&self, relative: &Path) -> io::Result<Self> {
            let mut parent = self.0.try_clone()?;
            for part in relative.components() {
                parent = File::from(fs::openat(
                    &parent,
                    part.as_os_str(),
                    DESCENDANT_FLAGS,
                    Mode::empty(),
                )?);
            }
            Ok(Self(parent))
        }

        pub(super) fn remove(&self, relative: &Path) -> io::Result<()> {
            let mut parent = self.0.try_clone()?;
            let mut parts = relative.components().peekable();
            while let Some(part) = parts.next() {
                let name = part.as_os_str();
                if parts.peek().is_none() {
                    return remove_entry(&parent, name);
                }
                parent = File::from(fs::openat(&parent, name, DESCENDANT_FLAGS, Mode::empty())?);
            }
            Ok(())
        }
    }

    fn remove_entry(parent: &File, name: impl rustix::path::Arg + Copy) -> io::Result<()> {
        let stat = match fs::statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(Errno::NOENT) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let flags = if FileType::from_raw_mode(stat.st_mode) == FileType::Directory {
            let child = File::from(fs::openat(parent, name, DESCENDANT_FLAGS, Mode::empty())?);
            for entry in Dir::read_from(&child)? {
                let entry = entry?;
                let name = entry.file_name();
                if name.to_bytes() != b"." && name.to_bytes() != b".." {
                    remove_entry(&child, name)?;
                }
            }
            AtFlags::REMOVEDIR
        } else {
            AtFlags::empty()
        };
        match fs::unlinkat(parent, name, flags) {
            Err(Errno::NOENT) => Ok(()),
            result => result.map_err(Into::into),
        }
    }
}
