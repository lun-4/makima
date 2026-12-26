//! The sending side.

use std::{
    ffi::{OsStr, OsString},
    fmt::Display,
    fs::{self, File, Metadata},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
};

use tar::{Builder, EntryType, Header};
use thiserror::Error;
use zstd::Encoder;

use crate::{
    files::{
        BORROWED, FileSet, INSIDE_REPOSITORY, Kind, Plan, WORKTREE, check_root, is_borrowed,
        is_gone, is_installed, is_worktree, list, look,
    },
    frames::{Control, FrameWriter, Total, write_control},
};

pub(crate) const MAX_RESTARTS: usize = 3;
/// How tar names the project folder itself.
pub(crate) const ROOT_ENTRY: &str = ".";
const LINK_MODE: u32 = 0o777;
/// Files up to this size are read as a whole before they are sent.
const MOST_HELD_BYTES: u64 = 16 << 20;
const STEADY_TRIES: usize = 5;
/// Longer names and targets do not fit the header and get an entry of their own.
const SHORT_NAME_BYTES: usize = 100;
/// How GNU tar names the entry that holds a long name.
const LONG_NAME_ENTRY: &str = "././@LongLink";
const LONG_NAME_MODE: u32 = 0o644;
/// In the header of an entry whose name came before it.
const NAMED_BEFORE: &str = "named-before";

pub const KEPT_CHANGING: &str = "the repository kept changing during the copy";

#[derive(Debug, Error)]
pub enum SendError {
    #[error("{} is missing; if the folder moved, relocate the project", .0.display())]
    Missing(PathBuf),
    #[error("{WORKTREE}")]
    Worktree,
    #[error("{BORROWED}")]
    Borrowed,
    #[error("{INSIDE_REPOSITORY}")]
    InsideRepository,
    #[error("{KEPT_CHANGING}")]
    KeptChanging,
    #[error("cannot read {}: {error}", path.display())]
    Read { path: PathBuf, error: io::Error },
    #[error("git cannot list {}: {message}", folder.display())]
    Git { folder: PathBuf, message: String },
    #[error("cannot list the project: {0}")]
    Walk(String),
    #[error("the other machine stopped reading: {0}")]
    Peer(io::Error),
}

impl SendError {
    pub(crate) fn read(path: &Path, error: io::Error) -> Self {
        Self::Read {
            path: path.to_owned(),
            error,
        }
    }
}

/// A folder that may be sent.
#[derive(Debug)]
pub struct Source {
    folder: PathBuf,
    git: Option<OsString>,
}

impl Source {
    /// `git` is the program to list repositories with. Refuses a worktree, and a
    /// repository that borrows its objects.
    pub fn open(folder: &Path, git: &OsStr) -> Result<Self, SendError> {
        if is_worktree(folder) {
            return Err(SendError::Worktree);
        }
        if is_borrowed(folder) {
            return Err(SendError::Borrowed);
        }
        Self::open_worktree(folder, git)
    }

    /// As [`Self::open`], for a caller that knows that the copy of a worktree has no history.
    pub fn open_worktree(folder: &Path, git: &OsStr) -> Result<Self, SendError> {
        let folder = match fs::canonicalize(folder) {
            Ok(folder) if folder.is_dir() => folder,
            Err(error) if !is_gone(&error) => return Err(SendError::read(folder, error)),
            _ => return Err(SendError::Missing(folder.to_owned())),
        };
        check_root(&folder)?;
        Ok(Self {
            folder,
            git: is_installed(git).then(|| git.to_owned()),
        })
    }

    fn list(&self) -> Result<FileSet, SendError> {
        list(&self.folder, self.git.as_deref())
    }

    pub fn plan(&self) -> Result<Plan, SendError> {
        Ok(self.list()?.plan())
    }

    /// Streams the project. The receiver learns of every failure that is not its own.
    pub fn send(&self, out: &mut impl Write) -> Result<(), SendError> {
        match self.try_send(out) {
            Err(error) if !matches!(error, SendError::Peer(_)) => {
                refuse(out, &error)?;
                Err(error)
            }
            outcome => outcome,
        }
    }

    fn try_send(&self, out: &mut impl Write) -> Result<(), SendError> {
        for _ in 0..=MAX_RESTARTS {
            let files = self.list()?;
            let bytes = files.plan().bytes;
            write_control(out, &Control::Start { bytes }).map_err(SendError::Peer)?;
            if let Some(sent) = self.send_archive(&files, out)? {
                write_control(out, &Control::Commit { sent }).map_err(SendError::Peer)?;
                return out.flush().map_err(SendError::Peer);
            }
            write_control(out, &Control::Restart).map_err(SendError::Peer)?;
        }
        Err(SendError::KeptChanging)
    }

    /// `None` if the repository changed under the archive.
    fn send_archive(
        &self,
        files: &FileSet,
        out: &mut impl Write,
    ) -> Result<Option<Total>, SendError> {
        let encoder = Encoder::new(FrameWriter(out), zstd::DEFAULT_COMPRESSION_LEVEL)
            .map_err(SendError::Peer)?;
        let mut archive = Builder::new(encoder);
        let mut sent = Total::default();
        let tree = files.tree.iter().map(|entry| (entry, false));
        let history = files.history.iter().map(|entry| (entry, true));
        for ((path, found), in_history) in tree.chain(history) {
            match append(&mut archive, &self.folder, path, found.kind)? {
                Appended::Sent(bytes) => {
                    sent.entries += 1;
                    sent.bytes += bytes;
                }
                Appended::Gone if !in_history && found.kind != Kind::Dir => {}
                Appended::Gone | Appended::Changed => return Ok(None),
            }
        }
        archive
            .into_inner()
            .and_then(Encoder::finish)
            .map_err(SendError::Peer)?;
        Ok(files.history_held_still(&self.folder)?.then_some(sent))
    }
}

/// Tells the receiver why nothing comes.
pub fn refuse(out: &mut impl Write, reason: &impl Display) -> Result<(), SendError> {
    let message = reason.to_string();
    write_control(out, &Control::Failed { message })
        .and_then(|()| out.flush())
        .map_err(SendError::Peer)
}

enum Appended {
    Sent(u64),
    Gone,
    Changed,
}

fn append(
    archive: &mut Builder<impl Write>,
    folder: &Path,
    path: &Path,
    kind: Kind,
) -> Result<Appended, SendError> {
    let full = folder.join(path);
    match look(&full)? {
        None => return Ok(Appended::Gone),
        Some(now) if now.kind != kind => return Ok(Appended::Changed),
        Some(_) => {}
    }
    match kind {
        Kind::Dir => append_dir(archive, &full, path),
        Kind::File => append_file(archive, &full, path),
        Kind::Symlink => append_symlink(archive, &full, path),
    }
}

/// Unwraps a read of the project, where a file may be gone by now.
macro_rules! read_or_gone {
    ($path:expr, $read:expr) => {
        match $read {
            Ok(value) => value,
            Err(error) if is_gone(&error) => return Ok(Appended::Gone),
            Err(error) => return Err(SendError::read($path, error)),
        }
    };
}

/// What to call the next entry. Tar puts the readable start of a long name into the header and
/// refuses a name without one, so such a name is sent ahead here.
fn header_name<'a>(
    archive: &mut Builder<impl Write>,
    path: &'a Path,
) -> Result<&'a Path, SendError> {
    let name = path.as_os_str().as_encoded_bytes();
    let has_start = str::from_utf8(name).map_or_else(|error| error.valid_up_to() > 0, |_| true);
    if has_start || name.len() <= SHORT_NAME_BYTES {
        return Ok(path);
    }
    let ended = [name, b"\0"].concat();
    let mut header = header(EntryType::GNULongName, LONG_NAME_MODE, ended.len() as u64);
    archive
        .append_data(&mut header, LONG_NAME_ENTRY, ended.as_slice())
        .map_err(SendError::Peer)?;
    Ok(Path::new(NAMED_BEFORE))
}

fn append_dir(
    archive: &mut Builder<impl Write>,
    full: &Path,
    path: &Path,
) -> Result<Appended, SendError> {
    let metadata = read_or_gone!(full, fs::symlink_metadata(full));
    let name = if path.as_os_str().is_empty() {
        Path::new(ROOT_ENTRY)
    } else {
        header_name(archive, path)?
    };
    let mut header = header(EntryType::Directory, mode(&metadata), 0);
    archive
        .append_data(&mut header, name, io::empty())
        .map_err(SendError::Peer)?;
    Ok(Appended::Sent(0))
}

fn append_symlink(
    archive: &mut Builder<impl Write>,
    full: &Path,
    path: &Path,
) -> Result<Appended, SendError> {
    let target = read_or_gone!(full, fs::read_link(full));
    // As git keeps it, and as every other system reads it.
    #[cfg(windows)]
    let target = std::path::PathBuf::from(target.to_string_lossy().replace('\\', "/"));
    let mut header = header(EntryType::Symlink, LINK_MODE, 0);
    // `append_link` tidies up short targets, and git would see a changed link.
    let raw = target.as_os_str().as_encoded_bytes();
    let name = header_name(archive, path)?;
    if raw.len() <= SHORT_NAME_BYTES {
        header
            .set_link_name_literal(raw)
            .and_then(|()| archive.append_data(&mut header, name, io::empty()))
    } else {
        archive.append_link(&mut header, name, &target)
    }
    .map_err(SendError::Peer)?;
    Ok(Appended::Sent(0))
}

fn append_file(
    archive: &mut Builder<impl Write>,
    full: &Path,
    path: &Path,
) -> Result<Appended, SendError> {
    let mut file = read_or_gone!(full, File::open(full));
    let metadata = read_or_gone!(full, file.metadata());
    let size = metadata.len();
    if size <= MOST_HELD_BYTES {
        let look = |file: &File| Ok((file.metadata()?.len(), file.metadata()?.modified()?));
        let bytes = read_or_gone!(full, read_steady(&mut file, look));
        let name = header_name(archive, path)?;
        let mut header = header(EntryType::Regular, mode(&metadata), bytes.len() as u64);
        archive
            .append_data(&mut header, name, bytes.as_slice())
            .map_err(SendError::Peer)?;
        return Ok(Appended::Sent(bytes.len() as u64));
    }
    let name = header_name(archive, path)?;
    let mut header = header(EntryType::Regular, mode(&metadata), size);
    let mut contents = Contents {
        file,
        left: size,
        failure: None,
    };
    match archive.append_data(&mut header, name, &mut contents) {
        Ok(()) => Ok(Appended::Sent(size)),
        Err(error) => match contents.failure {
            None => Err(SendError::Peer(error)),
            Some(failure) if failure.kind() == io::ErrorKind::UnexpectedEof => {
                Ok(Appended::Changed)
            }
            Some(failure) => Err(SendError::read(full, failure)),
        },
    }
}

/// Reads a file so that it is not half of what it was and half of what it is: somebody may write
/// it right now. One that never holds still, such as a log, is read as it is after a few tries.
fn read_steady<F: Read + Seek, S: PartialEq>(
    file: &mut F,
    look: impl Fn(&F) -> io::Result<S>,
) -> io::Result<Vec<u8>> {
    let mut tries = 1;
    loop {
        let before = look(file)?;
        file.rewind()?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        if before == look(file)? || tries == STEADY_TRIES {
            return Ok(bytes);
        }
        tries += 1;
    }
}

/// Exactly as many bytes of a file as its header promised, also while it grows.
struct Contents {
    file: File,
    left: u64,
    /// Kept apart, because tar reports reading and writing errors alike.
    failure: Option<io::Error>,
}

impl Read for Contents {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let wanted = buffer
            .len()
            .min(usize::try_from(self.left).unwrap_or(usize::MAX));
        if wanted == 0 {
            return Ok(0);
        }
        let failure = match self.file.read(&mut buffer[..wanted]) {
            Ok(0) => io::ErrorKind::UnexpectedEof.into(),
            Ok(read) => {
                self.left -= read as u64;
                return Ok(read);
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => return Err(error),
            Err(error) => error,
        };
        let kind = failure.kind();
        self.failure = Some(failure);
        Err(kind.into())
    }
}

fn header(kind: EntryType, mode: u32, size: u64) -> Header {
    let mut header = Header::new_gnu();
    header.set_entry_type(kind);
    header.set_mode(mode);
    header.set_size(size);
    header
}

#[cfg(unix)]
fn mode(metadata: &Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    metadata.permissions().mode()
}

#[cfg(not(unix))]
fn mode(metadata: &Metadata) -> u32 {
    const DIR_MODE: u32 = 0o755;
    const FILE_MODE: u32 = 0o644;
    if metadata.is_dir() {
        DIR_MODE
    } else {
        FILE_MODE
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    /// Somebody writes over the file while it is read, `changes` times.
    struct Written {
        halves: [&'static [u8]; 2],
        changes: usize,
        at: usize,
    }

    impl Read for Written {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let Some(half) = self.halves.get(self.at).copied() else {
                return Ok(0);
            };
            buffer[..half.len()].copy_from_slice(half);
            self.at += 1;
            if self.at == 1 && self.changes > 0 {
                self.changes -= 1;
                self.halves = [b"new ", b"new "];
            }
            Ok(half.len())
        }
    }

    impl Seek for Written {
        fn seek(&mut self, _: io::SeekFrom) -> io::Result<u64> {
            self.at = 0;
            Ok(0)
        }
    }

    fn sent(changes: usize) -> (Vec<u8>, usize) {
        let looks = Cell::new(0);
        let mut file = Written {
            halves: [b"old ", b"old "],
            changes,
            at: 0,
        };
        let bytes = read_steady(&mut file, |file| {
            looks.set(looks.get() + 1);
            Ok(file.changes)
        });
        (bytes.unwrap(), looks.get() / 2)
    }

    #[test]
    fn a_file_that_is_written_meanwhile_is_read_again() {
        assert_eq!(sent(0), (b"old old ".to_vec(), 1));
        assert_eq!(sent(1), (b"new new ".to_vec(), 2));
    }

    #[test]
    fn a_file_that_never_holds_still_is_sent_all_the_same() {
        assert_eq!(sent(usize::MAX).1, STEADY_TRIES);
    }
}
