//! What happens before a migration changes a database: a check that the change
//! fits on the disk, and a snapshot where the file system makes one for free.
//! A full copy is never made, since a database can be larger than what is free.

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use rusqlite::{Transaction, params};
use tracing::{info, warn};

use super::migrations::Migration;
use crate::store::StoreError;

const WAL_SUFFIX: &str = "-wal";
/// Followed by the version of the schema that the snapshot has.
const SNAPSHOT_SUFFIX: &str = ".schema-";
pub(super) const NO_SNAPSHOT: &str = "no snapshot taken before the upgrade";

/// What a migration asks of the file system.
pub(super) struct Disk {
    /// Makes the second path share the blocks of the first.
    pub(super) clone_file: fn(&Path, &Path) -> io::Result<()>,
    pub(super) free_bytes: fn(&Path) -> io::Result<u64>,
}

impl Disk {
    pub(super) const REAL: Self = Self {
        clone_file,
        free_bytes,
    };
}

/// Refuses {pending} when the tables they write anew do not fit.
pub(super) fn check_space(
    tx: &Transaction,
    pending: &[Migration],
    disk: &Disk,
) -> Result<(), StoreError> {
    let mut rewritten = 0;
    for table in pending.iter().filter_map(|migration| migration.rewrites) {
        rewritten += table_bytes(tx, table)?;
    }
    let Some(path) = file_of(tx).filter(|_| rewritten > 0) else {
        return Ok(());
    };
    let needed = bytes_needed(rewritten);
    match (disk.free_bytes)(&path) {
        Ok(free) if free < needed => Err(StoreError::NoSpace {
            path: path.display().to_string(),
            needed,
            free,
        }),
        Ok(_) => Ok(()),
        Err(error) => {
            warn!(%error, path = %path.display(), "free disk space not known, upgrading anyway");
            Ok(())
        }
    }
}

/// A rewritten table is in the WAL first and in the database after that, while
/// the pages of the old one are not free yet. On top of these two copies btrfs
/// was seen to need a quarter of each.
fn bytes_needed(rewritten: u64) -> u64 {
    rewritten * 5 / 2
}

/// With its indexes.
fn table_bytes(tx: &Transaction, table: &str) -> rusqlite::Result<u64> {
    tx.query_row(
        "SELECT COALESCE(SUM(pgsize), 0) FROM dbstat WHERE aggregate = TRUE
         AND name IN (SELECT name FROM sqlite_schema WHERE tbl_name = ?1)",
        params![table],
        |row| row.get(0),
    )
}

/// `None` for a database in memory.
fn file_of(tx: &Transaction) -> Option<PathBuf> {
    tx.path().filter(|path| !path.is_empty()).map(PathBuf::from)
}

/// Keeps the database as {version} left it, in place of an earlier snapshot.
/// {tx} keeps every writer out. Without a snapshot the migration goes on.
pub(super) fn snapshot(tx: &Transaction, version: u32, disk: &Disk) -> Option<PathBuf> {
    let database = file_of(tx)?;
    let snapshot = with_suffix(&database, &format!("{SNAPSHOT_SUFFIX}{version}"));
    remove_snapshots(&database);
    match take(&database, &snapshot, disk) {
        Ok(()) => {
            info!(path = %snapshot.display(), version, "snapshot taken before the upgrade");
            Some(snapshot)
        }
        Err(error) => {
            remove_snapshots(&database);
            info!(%error, path = %database.display(), "{NO_SNAPSHOT}");
            None
        }
    }
}

/// The database goes first. What a checkpoint moves into it meanwhile is in
/// the WAL still, which only a writer starts over.
fn take(database: &Path, snapshot: &Path, disk: &Disk) -> io::Result<()> {
    (disk.clone_file)(database, snapshot)?;
    let wal = with_suffix(database, WAL_SUFFIX);
    match fs::exists(&wal)? {
        true => (disk.clone_file)(&wal, &with_suffix(snapshot, WAL_SUFFIX)),
        false => Ok(()),
    }
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(suffix);
    name.into()
}

/// Whether [`snapshot`] made a file for the database {prefix} belongs to. One that the user named
/// after it, such as `makima.db.schema-4.backup`, is theirs.
fn is_snapshot(name: &OsStr, prefix: &OsStr) -> bool {
    let name = name.as_encoded_bytes();
    let Some(version) = name.strip_prefix(prefix.as_encoded_bytes()) else {
        return false;
    };
    let version = version
        .strip_suffix(WAL_SUFFIX.as_bytes())
        .unwrap_or(version);
    !version.is_empty() && version.iter().all(u8::is_ascii_digit)
}

pub(super) fn snapshots(database: &Path) -> Vec<PathBuf> {
    let (Some(dir), Some(name)) = (database.parent(), database.file_name()) else {
        return Vec::new();
    };
    let mut prefix = name.to_owned();
    prefix.push(SNAPSHOT_SUFFIX);
    let entries = fs::read_dir(dir).into_iter().flatten().flatten();
    entries
        .filter(|entry| is_snapshot(&entry.file_name(), &prefix))
        .map(|entry| entry.path())
        .collect()
}

fn remove_snapshots(database: &Path) {
    for path in snapshots(database) {
        if let Err(error) = fs::remove_file(&path) {
            warn!(%error, path = %path.display(), "old snapshot not removed");
        }
    }
}

/// Never closed: on POSIX, that would drop every lock that SQLite has on the file in this process.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn open_for_good(path: &Path) -> io::Result<&'static fs::File> {
    Ok(Box::leak(Box::new(fs::File::open(path)?)))
}

#[cfg(target_os = "linux")]
fn clone_file(from: &Path, to: &Path) -> io::Result<()> {
    use std::fs::OpenOptions;

    let source = open_for_good(from)?;
    let copy = OpenOptions::new().write(true).create_new(true).open(to)?;
    copy.set_permissions(source.metadata()?.permissions())?;
    Ok(rustix::fs::ioctl_ficlone(&copy, source)?)
}

#[cfg(target_os = "macos")]
fn clone_file(from: &Path, to: &Path) -> io::Result<()> {
    use rustix::fs::{CWD, CloneFlags, fclonefileat};

    Ok(fclonefileat(
        open_for_good(from)?,
        CWD,
        to,
        CloneFlags::empty(),
    )?)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn clone_file(_from: &Path, _to: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(unix)]
fn free_bytes(path: &Path) -> io::Result<u64> {
    let disk = rustix::fs::statvfs(path)?;
    Ok(disk.f_bavail.saturating_mul(disk.f_frsize))
}

#[cfg(windows)]
fn free_bytes(path: &Path) -> io::Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    use std::ptr::null_mut;

    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let dir = path.parent().unwrap_or(path);
    let dir: Vec<u16> = dir.as_os_str().encode_wide().chain([0]).collect();
    let mut free = 0;
    // SAFETY: `dir` ends with a zero, and `free` outlives the call.
    let known = unsafe { GetDiskFreeSpaceExW(dir.as_ptr(), &mut free, null_mut(), null_mut()) };
    if known == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(free)
}

#[cfg(test)]
mod migration_space {
    use std::io::{Read, Seek};
    use std::sync::Arc;

    use rusqlite::Connection;
    use tempfile::TempDir;
    use test_case::test_case;

    use super::super::connection::{DB_FILE, Role, open};
    use super::super::migrations::{migrate, migrate_on, user_version};
    use super::*;

    const ROWS: u64 = 400;
    const ROW_BYTES: u64 = 10_000;
    const V1: Migration = Migration::new(|tx| tx.execute_batch("CREATE TABLE big (data BLOB)"));
    const V2: Migration = Migration::rewriting("big", |tx| {
        tx.execute_batch(
            "CREATE TABLE next (data BLOB, more TEXT);
             INSERT INTO next SELECT data, NULL FROM big;
             DROP TABLE big; ALTER TABLE next RENAME TO big;",
        )
    });

    fn copying() -> Disk {
        Disk {
            clone_file: |from, to| fs::copy(from, to).map(drop),
            free_bytes: |_| Ok(u64::MAX),
        }
    }

    /// Everything in it is in the WAL alone.
    fn old_database() -> (TempDir, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = open(&dir.path().join(DB_FILE), Role::Write).unwrap();
        migrate(&mut conn, &[V1]).unwrap();
        for _ in 0..ROWS {
            conn.execute("INSERT INTO big VALUES (zeroblob(?1))", [ROW_BYTES])
                .unwrap();
        }
        (dir, conn)
    }

    fn rows(conn: &Connection) -> u64 {
        conn.query_row("SELECT COUNT(*) FROM big", [], |row| row.get(0))
            .unwrap()
    }

    fn snapshots(dir: &TempDir) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.contains(SNAPSHOT_SUFFIX))
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_large_table_is_only_written_anew_if_it_fits() {
        let (_dir, mut conn) = old_database();
        let full = Disk {
            free_bytes: |_| Ok(bytes_needed(ROWS * ROW_BYTES) - 1),
            ..copying()
        };
        let refused = migrate_on(&mut conn, &[V1, V2], &full).unwrap_err();
        assert!(matches!(refused, StoreError::NoSpace { .. }), "{refused}");
        assert_eq!(user_version(&conn).unwrap(), 1);
        assert_eq!(rows(&conn), ROWS);

        let roomy = Disk {
            free_bytes: |_| Ok(bytes_needed(ROWS * ROW_BYTES) * 2),
            ..copying()
        };
        migrate_on(&mut conn, &[V1, V2], &roomy).unwrap();
        assert_eq!(user_version(&conn).unwrap(), 2);
        assert_eq!(rows(&conn), ROWS);
    }

    #[test]
    fn the_snapshot_has_the_database_as_it_was() {
        let (dir, mut conn) = old_database();
        fs::write(dir.path().join(format!("{DB_FILE}{SNAPSHOT_SUFFIX}0")), "").unwrap();
        migrate_on(&mut conn, &[V1, V2], &copying()).unwrap();
        let name = format!("{DB_FILE}{SNAPSHOT_SUFFIX}1");
        assert_eq!(
            snapshots(&dir),
            [name.clone(), format!("{name}{WAL_SUFFIX}")]
        );
        let before = Connection::open(dir.path().join(name)).unwrap();
        assert_eq!(user_version(&before).unwrap(), 1);
        assert_eq!(rows(&before), ROWS);
        assert!(before.prepare("SELECT more FROM big").is_err());
    }

    #[test_case(copying() ; "with a new snapshot")]
    #[test_case(Disk { clone_file: |_, _| Err(io::ErrorKind::Unsupported.into()), ..copying() } ; "without reflinks")]
    fn files_that_the_user_named_after_a_snapshot_stay(disk: Disk) {
        const THEIRS: [&str; 5] = [
            ".schema-4.backup",
            ".schema-0-wal.old",
            ".schema-",
            ".schema--wal",
            ".schema-old",
        ];
        const OURS: [&str; 2] = [".schema-0", ".schema-0-wal"];
        let (dir, mut conn) = old_database();
        let path = |suffix: &str| dir.path().join(format!("{DB_FILE}{suffix}"));
        for suffix in THEIRS.iter().chain(&OURS) {
            fs::write(path(suffix), "kept").unwrap();
        }
        migrate_on(&mut conn, &[V1, V2], &disk).unwrap();
        for suffix in THEIRS {
            assert_eq!(
                fs::read_to_string(path(suffix)).unwrap(),
                "kept",
                "{suffix}"
            );
        }
        for suffix in OURS {
            assert!(!path(suffix).exists(), "{suffix}");
        }
    }

    #[test]
    fn without_reflinks_the_upgrade_goes_on_and_leaves_no_half_snapshot() {
        let (dir, mut conn) = old_database();
        let plain = Disk {
            clone_file: |_, to| {
                fs::write(to, "")?;
                Err(io::ErrorKind::Unsupported.into())
            },
            ..copying()
        };
        let log = Arc::new(tempfile::tempfile().unwrap());
        let written = tracing_subscriber::fmt().with_writer(Arc::clone(&log));
        tracing::subscriber::with_default(written.finish(), || {
            migrate_on(&mut conn, &[V1, V2], &plain).unwrap();
        });
        let mut logged = String::new();
        let mut log = &*log;
        log.rewind().unwrap();
        log.read_to_string(&mut logged).unwrap();
        assert!(logged.contains(NO_SNAPSHOT), "{logged}");
        assert_eq!(user_version(&conn).unwrap(), 2);
        assert!(snapshots(&dir).is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_clone_leaves_the_locks_of_sqlite_alone() {
        use std::collections::BTreeSet;
        use std::os::unix::fs::MetadataExt;

        const LOOKS: usize = 20;
        let (dir, _conn) = old_database();
        let database = dir.path().join(DB_FILE);
        let inode = format!(":{} ", fs::metadata(&database).unwrap().ino());
        let pid = std::process::id().to_string();
        // `1: POSIX  ADVISORY  READ 4711 08:02:55 128 128`. While other processes lock files, a
        // look can leave out a line or have it twice.
        let locks = || -> BTreeSet<String> {
            (0..LOOKS)
                .flat_map(|_| {
                    let all = fs::read_to_string("/proc/locks").unwrap();
                    let ours = all.lines().filter(|lock| {
                        lock.contains(&inode) && lock.split_whitespace().any(|part| part == pid)
                    });
                    let without_number = ours.filter_map(|lock| lock.split_once(": "));
                    let locks: Vec<_> = without_number.map(|(_, lock)| lock.to_owned()).collect();
                    locks
                })
                .collect()
        };
        let before = locks();
        assert!(!before.is_empty());
        // It may say no, which must not cost the locks either.
        let _ = clone_file(&database, &dir.path().join("clone"));
        assert_eq!(locks(), before);
    }

    /// Whether this file system has reflinks or not.
    #[test]
    fn the_real_disk_clones_whole_files_or_says_no() {
        let (dir, mut conn) = old_database();
        assert!(free_bytes(dir.path()).unwrap() > 0);
        migrate(&mut conn, &[V1, V2]).unwrap();
        let taken = snapshots(&dir);
        if let Some(name) = taken.first() {
            let before = Connection::open(dir.path().join(name)).unwrap();
            assert_eq!(rows(&before), ROWS);
        }
        assert_eq!(rows(&conn), ROWS);
    }

    /// Whether the estimate is enough on a file system, and whether it clones files. To ask one that
    /// the tests do not run on, such as APFS or btrfs, run this with `TMPDIR` there and
    /// `--ignored --nocapture`. It needs 200 MB, and fills the disk for a moment.
    #[test]
    #[ignore = "fills the disk"]
    fn a_real_disk_with_just_enough_room_is_enough() {
        const BIG_ROWS: u64 = 4_000;
        const STEP: usize = 1 << 20;
        let (dir, mut conn) = old_database();
        for _ in ROWS..BIG_ROWS {
            conn.execute("INSERT INTO big VALUES (randomblob(?1))", [ROW_BYTES])
                .unwrap();
        }
        conn.pragma_update(None, "wal_checkpoint", "TRUNCATE")
            .unwrap();
        let tx = conn.transaction().unwrap();
        let needed = bytes_needed(table_bytes(&tx, "big").unwrap());
        drop(tx);
        let free = || {
            // btrfs counts what was written or deleted only once it commits.
            #[cfg(target_os = "linux")]
            rustix::fs::syncfs(fs::File::open(dir.path()).unwrap()).unwrap();
            free_bytes(dir.path()).unwrap()
        };
        println!("{} free, {needed} needed", free());
        // One big file would get more blocks from XFS than were asked for.
        let filler = |number| dir.path().join(format!("filler-{number}"));
        let mut fillers = (0..).map(filler);
        while free() > needed + needed / 10 {
            fs::write(fillers.next().unwrap(), [7; STEP]).unwrap();
        }
        let before = free();
        println!("{before} free with the disk filled");
        let copy = dir.path().join("too-small");
        fs::write(&copy, vec![7; (before - needed / 2) as usize]).unwrap();
        println!("{} free while it is too full", free());
        let refused = migrate(&mut conn, &[V1, V2]).unwrap_err();
        assert!(matches!(refused, StoreError::NoSpace { .. }), "{refused}");
        println!("refused: {refused}");
        fs::remove_file(copy).unwrap();
        let before = free();
        migrate(&mut conn, &[V1, V2]).unwrap();
        println!(
            "{before} free before and {} after; snapshot: {:?}",
            free(),
            snapshots(&dir)
        );
        conn.pragma_update(None, "wal_checkpoint", "TRUNCATE")
            .unwrap();
        println!("{} free after the checkpoint", free());
        assert_eq!(rows(&conn), BIG_ROWS);
    }

    #[test]
    fn a_new_database_gets_no_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = open(&dir.path().join(DB_FILE), Role::Write).unwrap();
        migrate_on(&mut conn, &[V1, V2], &copying()).unwrap();
        assert!(snapshots(&dir).is_empty());
    }
}
