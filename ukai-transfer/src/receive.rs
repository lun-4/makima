//! The receiving side. The sender is trusted but may have bugs, so nothing it sends can land
//! outside the incoming folder.

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    mem,
    path::{Component, Path, PathBuf},
};

use tar::{Archive, EntryType};
use thiserror::Error;
use zstd::Decoder;

use crate::{
    folders::{create_incoming, remove_tree},
    frames::{Control, FrameReader, Total},
    send::{KEPT_CHANGING, MAX_RESTARTS, ROOT_ENTRY},
};

const BUFFER_BYTES: usize = 64 << 10;
/// No setuid, setgid or sticky bits.
const PERMISSIONS: u32 = 0o777;
#[cfg(windows)]
const NEEDS_DEVELOPER_MODE: &str = "the project has symlinks, and Windows allows them only in Developer Mode. Turn it on in the settings of Windows on that machine and try again";

#[derive(Debug, Error)]
pub enum ReceiveError {
    #[error("{0}")]
    Sender(String),
    #[error("refused an entry that does not belong in a copy: {}", .0.display())]
    Unsafe(PathBuf),
    #[error("the copy arrived incomplete")]
    Incomplete,
    #[error("the copy broke off: {0}")]
    Stream(io::Error),
    #[error("cannot write {}: {error}", path.display())]
    Write { path: PathBuf, error: io::Error },
    #[error("{} already exists and is not a copy that ukai knows; move it away first", .0.display())]
    Exists(PathBuf),
}

impl ReceiveError {
    fn write(path: &Path, error: io::Error) -> Self {
        Self::Write {
            path: path.to_owned(),
            error,
        }
    }
}

/// A complete copy that is not in its place yet. Dropping it deletes it.
#[derive(Debug)]
pub struct Incoming {
    folder: PathBuf,
    placed: bool,
}

impl Incoming {
    /// Unpacks a project into a hidden folder in `root` and returns once the sender committed.
    /// `id` must be unique in `root`. `progress` hears the bytes so far and the expected total,
    /// and starts over when the sender does.
    pub fn receive(
        input: &mut impl Read,
        root: &Path,
        id: &str,
        mut progress: impl FnMut(u64, u64),
    ) -> Result<Self, ReceiveError> {
        fs::create_dir_all(root).map_err(|error| ReceiveError::write(root, error))?;
        for _ in 0..=MAX_RESTARTS {
            let mut frames = FrameReader::new(input);
            let expected = match frames.control().map_err(ReceiveError::Stream)? {
                Control::Start { bytes } => bytes,
                Control::Failed { message } => return Err(ReceiveError::Sender(message)),
                Control::Commit { .. } | Control::Restart => return Err(ReceiveError::Incomplete),
            };
            let incoming = Self {
                folder: create_incoming(root, id)
                    .map_err(|error| ReceiveError::write(root, error))?,
                placed: false,
            };
            progress(0, expected);
            let unpacked = unpack(&mut frames, &incoming.folder, |bytes| {
                progress(bytes, expected);
            });
            // An archive that the sender gave up on ends anywhere, so its last word comes first.
            match (frames.reached(), unpacked) {
                (Some(Control::Restart), _) => {}
                (Some(Control::Failed { message }), _) => {
                    return Err(ReceiveError::Sender(message));
                }
                (_, Err(error)) => return Err(error),
                (Some(Control::Commit { sent }), Ok(unpacked)) if sent == unpacked.total => {
                    unpacked.set_folder_modes(&incoming.folder)?;
                    write_out(&incoming.folder)
                        .map_err(|error| ReceiveError::write(&incoming.folder, error))?;
                    return Ok(incoming);
                }
                (_, Ok(_)) => return Err(ReceiveError::Incomplete),
            }
        }
        Err(ReceiveError::Sender(KEPT_CHANGING.to_owned()))
    }

    /// Moves the copy to `name` in its root, which must be free. Its contents are on disk before
    /// it has the name, so a machine that loses power never finds half a copy there.
    pub fn place(mut self, name: &str) -> Result<PathBuf, ReceiveError> {
        let place = self.folder.with_file_name(name);
        if fs::symlink_metadata(&place).is_ok() {
            return Err(ReceiveError::Exists(place));
        }
        fs::rename(&self.folder, &place).map_err(|error| ReceiveError::write(&place, error))?;
        self.placed = true;
        Ok(place)
    }
}

impl Drop for Incoming {
    fn drop(&mut self) {
        if !self.placed {
            // What stays behind goes when the daemon starts again.
            let _ = remove_tree(&self.folder);
        }
    }
}

#[derive(Default)]
struct Unpacked {
    total: Total,
    /// Every folder the archive made, with the mode it gets in the end. The project is the empty
    /// path.
    folders: BTreeMap<PathBuf, u32>,
    /// Where each symlink goes, and what it says.
    links: Vec<(PathBuf, PathBuf)>,
}

impl Unpacked {
    /// After everything else, since Windows wants to know whether a link leads to a folder. One that
    /// leads to another link waits for that.
    fn make_links(&mut self, folder: &Path) -> Result<(), ReceiveError> {
        let mut links = mem::take(&mut self.links);
        while !links.is_empty() {
            let (ready, waiting): (Vec<_>, Vec<_>) = links
                .into_iter()
                .partition(|(path, target)| leads_to(&folder.join(path), target).exists());
            let (now, later) = match ready.is_empty() {
                true => (waiting, ready),
                false => (ready, waiting),
            };
            for (path, target) in now {
                let full = folder.join(path);
                symlink(&target, &full).map_err(|error| ReceiveError::write(&full, error))?;
            }
            links = later;
        }
        Ok(())
    }

    /// Only now, since a folder may be closed to writing. Inner folders go first.
    fn set_folder_modes(&self, folder: &Path) -> Result<(), ReceiveError> {
        for (path, mode) in self.folders.iter().rev() {
            let full = folder.join(path);
            set_mode(&full, *mode).map_err(|error| ReceiveError::write(&full, error))?;
        }
        Ok(())
    }
}

fn unpack(
    frames: &mut FrameReader<impl Read>,
    folder: &Path,
    mut progress: impl FnMut(u64),
) -> Result<Unpacked, ReceiveError> {
    let mut archive = Archive::new(Decoder::new(frames).map_err(ReceiveError::Stream)?);
    let mut unpacked = Unpacked::default();
    for entry in archive.entries().map_err(ReceiveError::Stream)? {
        let mut entry = entry.map_err(ReceiveError::Stream)?;
        let named = entry.path().map_err(ReceiveError::Stream)?.into_owned();
        let mode = entry.header().mode().map_err(ReceiveError::Stream)? & PERMISSIONS;
        let kind = entry.header().entry_type();
        let refused = || ReceiveError::Unsafe(named.clone());
        let is_root = unpacked.folders.is_empty();
        if is_root != (named == Path::new(ROOT_ENTRY)) {
            return Err(refused());
        }
        unpacked.total.entries += 1;
        if is_root {
            if kind != EntryType::Directory {
                return Err(refused());
            }
            unpacked.folders.insert(PathBuf::new(), mode);
            continue;
        }
        let path = inside(&named).ok_or_else(refused)?;
        // Only folders of this archive are in the list, so a symlink never leads anywhere.
        if !path
            .parent()
            .is_some_and(|parent| unpacked.folders.contains_key(parent))
        {
            return Err(refused());
        }
        let full = folder.join(&path);
        let written = |error| ReceiveError::write(&full, error);
        match kind {
            EntryType::Directory => {
                fs::create_dir(&full).map_err(written)?;
                unpacked.folders.insert(path, mode);
            }
            EntryType::Regular => {
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&full)
                    .map_err(written)?;
                let size = entry.size();
                let before = unpacked.total.bytes;
                copy(&mut entry, &mut file, &full, |bytes| {
                    progress(before + bytes);
                })
                .and_then(|copied| {
                    unpacked.total.bytes += copied;
                    if copied == size {
                        Ok(())
                    } else {
                        Err(ReceiveError::Incomplete)
                    }
                })?;
                #[cfg(not(target_os = "linux"))]
                file.sync_all().map_err(written)?;
                set_mode(&full, mode).map_err(written)?;
            }
            EntryType::Symlink => {
                let target = entry.link_name().map_err(ReceiveError::Stream)?;
                let target = target.ok_or_else(refused)?.into_owned();
                unpacked.links.push((path, target));
            }
            _ => return Err(refused()),
        }
    }
    io::copy(&mut archive.into_inner(), &mut io::sink()).map_err(ReceiveError::Stream)?;
    unpacked.make_links(folder)?;
    Ok(unpacked)
}

/// The path, tidied up, if it only leads downwards.
fn inside(path: &Path) -> Option<PathBuf> {
    let path: PathBuf = path
        .components()
        .map(|component| match component {
            Component::Normal(name) => Some(name),
            _ => None,
        })
        .collect::<Option<_>>()?;
    (!path.as_os_str().is_empty()).then_some(path)
}

fn leads_to(link: &Path, target: &Path) -> PathBuf {
    let mut place = link.to_owned();
    place.pop();
    for component in target.components() {
        match component {
            Component::ParentDir => {
                place.pop();
            }
            Component::CurDir => {}
            other => place.push(other),
        }
    }
    place
}

/// Everything at once, which is much faster than one file at a time.
#[cfg(target_os = "linux")]
fn write_out(folder: &Path) -> io::Result<()> {
    Ok(rustix::fs::syncfs(File::open(folder)?)?)
}

/// The files are on disk already.
#[cfg(not(target_os = "linux"))]
fn write_out(_folder: &Path) -> io::Result<()> {
    Ok(())
}

/// Like `io::copy`, but tells a broken stream from a full disk.
fn copy(
    from: &mut impl Read,
    to: &mut File,
    path: &Path,
    mut progress: impl FnMut(u64),
) -> Result<u64, ReceiveError> {
    let mut buffer = vec![0; BUFFER_BYTES];
    let mut copied = 0;
    loop {
        let read = match from.read(&mut buffer) {
            Ok(0) => return Ok(copied),
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(ReceiveError::Stream(error)),
        };
        to.write_all(&buffer[..read])
            .map_err(|error| ReceiveError::write(path, error))?;
        copied += read as u64;
        progress(copied);
    }
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn set_mode(_path: &Path, _mode: u32) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn symlink(target: &Path, at: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, at)
}

#[cfg(windows)]
fn symlink(target: &Path, at: &Path) -> io::Result<()> {
    use std::os::windows::fs::{symlink_dir, symlink_file};

    const NO_PRIVILEGE: i32 = 1314;
    let is_folder = leads_to(at, target).is_dir();
    // With the separators of this system, or it leads nowhere.
    let target: PathBuf = target.components().collect();
    let made = match is_folder {
        true => symlink_dir(target, at),
        false => symlink_file(target, at),
    };
    made.map_err(|error| match error.raw_os_error() {
        Some(NO_PRIVILEGE) => io::Error::other(NEEDS_DEVELOPER_MODE),
        _ => error,
    })
}

#[cfg(test)]
mod tests {
    use tar::{Builder, Header};
    use tempfile::TempDir;
    use test_case::test_case;
    use zstd::Encoder;

    use super::*;
    use crate::frames::{FrameWriter, write_control};

    const ID: &str = "t1";
    const NAME: &str = "app-1234";
    const CONTENTS: &[u8] = b"pwned";
    const SETUID_MODE: u32 = 0o4755;

    struct Entry<'a> {
        kind: EntryType,
        path: &'a str,
        target: &'a str,
    }

    fn dir(path: &str) -> Entry<'_> {
        Entry {
            kind: EntryType::Directory,
            path,
            target: "",
        }
    }

    fn file(path: &str) -> Entry<'_> {
        Entry {
            kind: EntryType::Regular,
            path,
            target: "",
        }
    }

    fn link<'a>(kind: EntryType, path: &'a str, target: &'a str) -> Entry<'a> {
        Entry { kind, path, target }
    }

    /// Writes names into the header as they are, which the tar crate itself would refuse.
    fn archive(entries: &[Entry<'_>]) -> (Vec<u8>, Total) {
        let mut out = Vec::new();
        write_control(&mut out, &Control::Start { bytes: 0 }).unwrap();
        let mut sent = Total::default();
        let mut builder = Builder::new(Encoder::new(FrameWriter(&mut out), 0).unwrap());
        for Entry { kind, path, target } in entries {
            let contents = if *kind == EntryType::Regular {
                CONTENTS
            } else {
                &[]
            };
            let mut header = Header::new_gnu();
            header.as_old_mut().name[..path.len()].copy_from_slice(path.as_bytes());
            header.set_entry_type(*kind);
            header.set_link_name_literal(target).unwrap();
            header.set_mode(SETUID_MODE);
            header.set_size(contents.len() as u64);
            header.set_cksum();
            builder.append(&header, contents).unwrap();
            sent.entries += 1;
            sent.bytes += contents.len() as u64;
        }
        builder.into_inner().unwrap().finish().unwrap();
        (out, sent)
    }

    fn committed(entries: &[Entry<'_>]) -> Vec<u8> {
        let (mut out, sent) = archive(entries);
        write_control(&mut out, &Control::Commit { sent }).unwrap();
        out
    }

    fn root() -> (TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("projects");
        (temp, root)
    }

    fn receive(bytes: &[u8], root: &Path) -> Result<Incoming, ReceiveError> {
        Incoming::receive(&mut &*bytes, root, ID, |_, _| {})
    }

    fn names(folder: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(folder)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test_case(&[file("/tmp/ukai-escape")] ; "absolute_path")]
    #[test_case(&[file("../escape")] ; "parent")]
    #[test_case(&[dir("a"), file("a/../../escape")] ; "parent_further_down")]
    #[test_case(&[dir("a"), file("a/../b")] ; "parent_that_stays_inside")]
    #[test_case(&[link(EntryType::Symlink, "out", ".."), file("out/escape")] ; "through_a_symlink")]
    #[test_case(&[link(EntryType::Symlink, "out", ".."), dir("out/escape")] ; "folder_through_a_symlink")]
    #[test_case(&[link(EntryType::Symlink, "out", ".."), link(EntryType::Symlink, "out/escape", "x")] ; "symlink_through_a_symlink")]
    #[test_case(&[dir("a"), link(EntryType::Symlink, "a/up", "../.."), file("a/up/escape")] ; "through_a_nested_symlink")]
    #[test_case(&[link(EntryType::Link, "hard", "/etc/passwd")] ; "hard_link")]
    #[test_case(&[link(EntryType::Fifo, "pipe", "")] ; "fifo")]
    #[test_case(&[file("never/made")] ; "folder_that_was_never_sent")]
    #[test_case(&[dir(".")] ; "the_project_twice")]
    fn an_entry_that_could_leave_the_copy_is_refused(entries: &[Entry<'_>]) {
        let (temp, root) = root();
        let mut all = vec![dir(ROOT_ENTRY)];
        all.extend(
            entries
                .iter()
                .map(|entry| link(entry.kind, entry.path, entry.target)),
        );
        let refused = receive(&committed(&all), &root).unwrap_err();
        assert!(matches!(refused, ReceiveError::Unsafe(_)), "{refused}");
        assert_eq!(names(temp.path()), ["projects"]);
        assert!(names(&root).is_empty());
        assert!(!Path::new("/tmp/ukai-escape").exists());
    }

    #[test_case(&[link(EntryType::Symlink, "x", "../../target"), file("x")] ; "file_over_a_symlink")]
    #[test_case(&[link(EntryType::Symlink, "x", "../.."), dir("x")] ; "folder_over_a_symlink")]
    #[test_case(&[file("x"), file("x")] ; "file_twice")]
    fn an_entry_never_replaces_another(entries: &[Entry<'_>]) {
        let (temp, root) = root();
        let target = temp.path().join("target");
        fs::write(&target, "mine").unwrap();
        let mut all = vec![dir(ROOT_ENTRY)];
        all.extend(
            entries
                .iter()
                .map(|entry| link(entry.kind, entry.path, entry.target)),
        );
        let refused = receive(&committed(&all), &root).unwrap_err();
        assert!(matches!(refused, ReceiveError::Write { .. }), "{refused}");
        assert_eq!(fs::read(&target).unwrap(), b"mine");
        assert!(names(&root).is_empty());
    }

    #[test]
    fn a_link_to_a_folder_leads_there() {
        let (_temp, root) = root();
        let entries = [
            dir(ROOT_ENTRY),
            link(EntryType::Symlink, "first", "second"),
            link(EntryType::Symlink, "second", "a/b"),
            dir("a"),
            dir("a/b"),
            file("a/b/c"),
        ];
        let placed = receive(&committed(&entries), &root).unwrap().place(NAME);
        let read = fs::read(placed.unwrap().join("first").join("c")).unwrap();
        assert_eq!(read, CONTENTS);
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_that_points_out_is_kept_as_it_is() {
        let (_temp, root) = root();
        let entries = [dir(ROOT_ENTRY), link(EntryType::Symlink, "out", "../..//x")];
        let placed = receive(&committed(&entries), &root).unwrap().place(NAME);
        let target = fs::read_link(placed.unwrap().join("out")).unwrap();
        assert_eq!(target.as_os_str(), "../..//x");
    }

    #[cfg(unix)]
    #[test]
    fn a_copy_gets_no_setuid_bits() {
        use std::os::unix::fs::PermissionsExt;
        let (_temp, root) = root();
        let entries = [dir(ROOT_ENTRY), file("a")];
        let placed = receive(&committed(&entries), &root).unwrap().place(NAME);
        let metadata = fs::metadata(placed.unwrap().join("a")).unwrap();
        assert_eq!(metadata.permissions().mode() & 0o7777, 0o755);
    }

    #[test]
    fn nothing_counts_before_a_matching_commit() {
        let (_temp, root) = root();
        let entries = [dir(ROOT_ENTRY), file("a")];
        let (uncommitted, sent) = archive(&entries);
        let ending = |control: Option<Control>| {
            let mut bytes = uncommitted.clone();
            if let Some(control) = control {
                write_control(&mut bytes, &control).unwrap();
            }
            bytes
        };
        let short = Total {
            entries: sent.entries + 1,
            ..sent
        };
        let failed = Control::Failed {
            message: KEPT_CHANGING.to_owned(),
        };
        for control in [
            None,
            Some(Control::Commit { sent: short }),
            Some(Control::Start { bytes: 0 }),
            Some(Control::Restart),
            Some(failed),
        ] {
            let told = matches!(control, Some(Control::Failed { .. }));
            let refused = receive(&ending(control), &root).unwrap_err();
            assert_eq!(refused.to_string() == KEPT_CHANGING, told, "{refused}");
            assert!(names(&root).is_empty());
        }
        let whole = ending(Some(Control::Commit { sent }));
        for length in 0..whole.len() {
            assert!(receive(&whole[..length], &root).is_err(), "cut at {length}");
            assert!(names(&root).is_empty());
        }
        drop(receive(&whole, &root).unwrap());
        assert!(names(&root).is_empty(), "never placed");
    }

    #[test]
    fn a_restart_forgets_what_came_before() {
        let (_temp, root) = root();
        let (mut bytes, _) = archive(&[dir(ROOT_ENTRY), file("old")]);
        write_control(&mut bytes, &Control::Restart).unwrap();
        bytes.extend(committed(&[dir(ROOT_ENTRY), file("new")]));
        let placed = receive(&bytes, &root).unwrap().place(NAME).unwrap();
        assert_eq!(names(&placed), ["new"]);
        assert_eq!(names(&root), [NAME]);
    }

    #[test]
    fn a_taken_place_stays_as_it_was() {
        let (_temp, root) = root();
        let mine = root.join(NAME);
        fs::create_dir_all(&mine).unwrap();
        let incoming = receive(&committed(&[dir(ROOT_ENTRY)]), &root).unwrap();
        let refused = incoming.place(NAME).unwrap_err();
        assert!(matches!(refused, ReceiveError::Exists(path) if path == mine));
        assert_eq!(names(&root), [NAME]);
    }
}
