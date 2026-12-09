use std::io;
use std::path::Path;
#[cfg(not(unix))]
use std::path::PathBuf;
#[cfg(unix)]
use std::{ffi::OsString, fs::File, io::Write, path::Component};
#[cfg(not(unix))]
use std::{fs, path::Component};

#[cfg(not(unix))]
use makima_storage::{StorageError, atomic_write};
#[cfg(unix)]
use rustix::{
    fs::{self as anchored, AtFlags, FileType, Mode, OFlags},
    io::Errno,
};
#[cfg(windows)]
use std::os::windows::fs::MetadataExt;

#[cfg(windows)]
const REPARSE_POINT: u32 = 0x400;
#[cfg(not(unix))]
const UNSAFE_PLAN_PATH: &str = "Plan path contains an unsafe or non-regular component";

#[cfg(unix)]
pub(super) fn restore_approved_file(path: &Path, content: &[u8]) -> io::Result<()> {
    let (directory, name) =
        open_plan_parent(path, true)?.ok_or_else(|| io::Error::other("Plan parent is missing"))?;
    write_plan_in(&directory, &name, content)
}

#[cfg(unix)]
fn open_plan_parent(path: &Path, create: bool) -> io::Result<Option<(File, OsString)>> {
    let mut parts = path.components();
    if parts.next() != Some(Component::RootDir) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Plan path must be absolute",
        ));
    }
    let name = parts
        .next_back()
        .filter(|part| matches!(part, Component::Normal(_)))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "Plan path has no regular filename",
            )
        })?;
    let mut directory = File::from(anchored::open(
        "/",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    for part in parts {
        if !matches!(part, Component::Normal(_)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Plan ancestors must not contain parent traversal",
            ));
        }
        if create {
            match anchored::mkdirat(&directory, part.as_os_str(), Mode::RWXU) {
                Err(error) if error == Errno::EXIST => {}
                result => result?,
            }
        }
        directory = match anchored::openat(
            &directory,
            part.as_os_str(),
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(directory) => File::from(directory),
            Err(error) if error == Errno::NOENT && !create => return Ok(None),
            Err(error) => return Err(error.into()),
        };
    }
    Ok(Some((directory, name.as_os_str().to_owned())))
}

#[cfg(unix)]
fn write_plan_in(directory: &File, name: &OsString, content: &[u8]) -> io::Result<()> {
    let validate = || match anchored::statat(directory, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) if FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile => Ok(()),
        Err(error) if error == Errno::NOENT => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Plan destination is not a regular file",
        )),
        Err(error) => Err(error.into()),
    };
    validate()?;
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(|error| io::Error::other(error.to_string()))?;
    let temporary = format!(".plan-{:032x}", u128::from_ne_bytes(random));
    let mut file = File::from(anchored::openat(
        directory,
        temporary.as_str(),
        OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )?);
    let result = file
        .write_all(content)
        .and_then(|()| file.sync_all())
        .and_then(|()| validate())
        .and_then(|()| {
            anchored::renameat(directory, temporary.as_str(), directory, name)
                .map_err(io::Error::from)
        });
    let cleanup = anchored::unlinkat(directory, temporary.as_str(), AtFlags::empty());
    result?;
    if let Err(error) = cleanup
        && error != Errno::NOENT
    {
        return Err(error.into());
    }
    directory.sync_all()
}

#[cfg(not(unix))]
pub(super) fn restore_approved_file(path: &Path, content: &[u8]) -> io::Result<()> {
    validate_legacy_plan_path(path, false)?;
    match fs::read(path) {
        Ok(current) if current == content => return validate_legacy_plan_path(path, false),
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    validate_legacy_plan_path(path, true)?;
    validate_legacy_plan_path(path, false)?;
    atomic_write(path, content).map_err(|error| match error {
        StorageError::Io(error) => error,
        error => io::Error::other(error.to_string()),
    })?;
    validate_legacy_plan_path(path, false)
}

#[cfg(not(unix))]
pub(super) fn validate_legacy_plan_path(path: &Path, create: bool) -> io::Result<()> {
    if !path.is_absolute()
        || path.file_name().is_none()
        || path
            .components()
            .any(|part| matches!(part, Component::CurDir | Component::ParentDir))
        || path
            .to_string_lossy()
            .split(['/', '\\'])
            .any(|part| part == ".")
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            UNSAFE_PLAN_PATH,
        ));
    }
    let mut current = PathBuf::new();
    for part in path.components() {
        current.push(part.as_os_str());
        if matches!(part, Component::Prefix(_)) {
            continue;
        }
        let destination = current == path;
        let metadata = match fs::symlink_metadata(&current) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if !create || destination {
                    continue;
                }
                match fs::create_dir(&current) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(error),
                }
                fs::symlink_metadata(&current)?
            }
            Err(error) => return Err(error),
        };
        #[cfg(windows)]
        let reparse = metadata.file_attributes() & REPARSE_POINT != 0;
        #[cfg(not(windows))]
        let reparse = false;
        if reparse
            || metadata.file_type().is_symlink()
            || if destination {
                !metadata.is_file()
            } else {
                !metadata.is_dir()
            }
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                UNSAFE_PLAN_PATH,
            ));
        }
    }
    Ok(())
}
