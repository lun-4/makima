//! `ukai.db`: what a ukai daemon keeps apart from the sessions, in a directory of its own. Every
//! write is on disk before it returns, because peers and workers act on the answer.

use std::path::Path;
#[cfg(any(test, feature = "test-support"))]
use std::sync::Arc;
use std::sync::Mutex;

use makima_domain::LockExt;
use makima_storage::store::sqlite::{Migration, commit, open_private};
use makima_storage::store::{LeaseToken, StoreError};
use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde_json::json;
use sha2::{Digest, Sha256};
use ukai_protocol::{LOGIN_BYTES, login_named};

pub const UKAI_DB_FILE: &str = "ukai.db";
const MIGRATIONS: &[Migration] = &[
    Migration::new(initial_schema),
    Migration::new(threads_of_the_fleet),
    Migration::new(what_outlives_a_crash),
    Migration::new(flags_of_threads),
    Migration::new(stopped_threads),
    Migration::new(cut_off_threads),
    Migration::new(folders_of_ukai),
    Migration::new(when_devices_came),
];
const NODE_KEY: &str = "node_key";
/// The user's composition has a say in what is allowed, or may have.
const GUARDED: &str = "guarded";
/// The last daemon stopped its workers itself.
const ENDED_IN_ORDER: &str = "ended in order";
const NODE_KEY_BYTES: usize = 32;

const INITIAL_SCHEMA: &str = "
CREATE TABLE secrets (
  name TEXT PRIMARY KEY,
  value BLOB NOT NULL
) STRICT;

CREATE TABLE directory_entries (
  key TEXT NOT NULL,
  author TEXT NOT NULL,
  entry TEXT NOT NULL,
  PRIMARY KEY (key, author)
) STRICT, WITHOUT ROWID;

CREATE TABLE device_tokens (
  token_hash BLOB PRIMARY KEY,
  node TEXT NOT NULL
) STRICT;
CREATE INDEX device_tokens_by_node ON device_tokens(node);

CREATE TABLE owned_sessions (
  session_id TEXT PRIMARY KEY,
  project TEXT,
  cwd TEXT NOT NULL,
  lease_token TEXT,
  lease_pid INTEGER,
  CHECK ((lease_token IS NULL) = (lease_pid IS NULL))
) STRICT;

CREATE TABLE plugin_state (
  entry TEXT NOT NULL,
  key TEXT NOT NULL,
  value TEXT NOT NULL,
  PRIMARY KEY (entry, key)
) STRICT, WITHOUT ROWID;
";

fn initial_schema(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch(INITIAL_SCHEMA)
}

fn threads_of_the_fleet(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch(
        "CREATE TABLE waiting_threads (
           id TEXT PRIMARY KEY,
           thread TEXT NOT NULL
         ) STRICT, WITHOUT ROWID;
         CREATE TABLE heard_threads (
           node TEXT PRIMARY KEY,
           threads TEXT NOT NULL
         ) STRICT, WITHOUT ROWID;",
    )
}

fn what_outlives_a_crash(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch(
        "CREATE TABLE temporary_folders (
           path TEXT PRIMARY KEY
         ) STRICT, WITHOUT ROWID;
         CREATE TABLE facts (
           name TEXT PRIMARY KEY
         ) STRICT, WITHOUT ROWID;",
    )
}

/// In JSON, as a list of texts. Nobody knows those of a thread from before.
fn flags_of_threads(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch("ALTER TABLE owned_sessions ADD COLUMN flags TEXT NOT NULL DEFAULT '[]';")
}

fn stopped_threads(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch("ALTER TABLE owned_sessions ADD COLUMN stopped INTEGER NOT NULL DEFAULT 0;")
}

fn cut_off_threads(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch(
        "ALTER TABLE owned_sessions ADD COLUMN cut_off_ms INTEGER;
         ALTER TABLE owned_sessions ADD COLUMN given_up INTEGER NOT NULL DEFAULT 0;",
    )
}

/// And a fact goes that was only about directories from before there were anchors.
fn folders_of_ukai(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch(
        "CREATE TABLE made_folders (
           path TEXT PRIMARY KEY
         ) STRICT, WITHOUT ROWID;
         DELETE FROM facts WHERE name = 'anchored';",
    )
}

/// Nobody knows it of a token from before.
fn when_devices_came(tx: &Transaction) -> rusqlite::Result<()> {
    tx.execute_batch("ALTER TABLE device_tokens ADD COLUMN since_ms INTEGER;")
}

/// A token of a device, named without giving it away.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Login {
    pub id: String,
    /// When it was given, in milliseconds since 1970.
    pub since_ms: Option<u64>,
}

/// A signed entry of the directory with its key and its author.
pub type EntryRow = (String, String, String);

/// A session whose worker belongs to the daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedSession {
    pub session_id: String,
    /// `None` for a scratch thread.
    pub project: Option<String>,
    pub cwd: String,
    /// What the worker holds. A restarted daemon claims with it instead of
    /// waiting for the lease to go stale.
    pub lease: Option<LeaseToken>,
    /// What the user started the session with, for every worker of it.
    pub flags: Vec<String>,
    /// The user stopped it, and no worker started since. What was cut off is
    /// not to go on.
    pub is_stopped: bool,
    /// When a turn was last cut off and nobody meant it, in milliseconds since
    /// 1970.
    pub cut_off_ms: Option<u64>,
    /// That was the second time so soon. It waits for the user.
    pub is_given_up: bool,
}

fn put_entries(tx: &Transaction, entries: &[EntryRow]) -> rusqlite::Result<()> {
    let mut put = tx.prepare("INSERT OR REPLACE INTO directory_entries VALUES (?1, ?2, ?3)")?;
    for (key, author, entry) in entries {
        put.execute([key, author, entry])?;
    }
    Ok(())
}

fn add_made_folder(tx: &Transaction, path: &str) -> rusqlite::Result<()> {
    tx.execute("INSERT OR IGNORE INTO made_folders VALUES (?1)", [path])
        .map(drop)
}

#[cfg(any(test, feature = "test-support"))]
type BeforeWrite = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

pub struct UkaiStore {
    conn: Mutex<Connection>,
    /// The next write runs it first. A test holds the write up with it, as a slow disk would.
    #[cfg(any(test, feature = "test-support"))]
    pub before_write: BeforeWrite,
}

impl UkaiStore {
    /// Opens or creates `ukai.db` under `root`, readable by its owner only.
    pub fn open(root: &Path) -> Result<Self, StoreError> {
        Ok(Self {
            conn: Mutex::new(open_private(root, UKAI_DB_FILE, MIGRATIONS)?),
            #[cfg(any(test, feature = "test-support"))]
            before_write: Arc::default(),
        })
    }

    fn write<T>(
        &self,
        change: impl FnOnce(&Transaction) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        #[cfg(any(test, feature = "test-support"))]
        {
            let held_up = self.before_write.lock_unpoisoned().take();
            held_up.into_iter().for_each(|wait| wait());
        }
        commit(&mut self.conn.lock_unpoisoned(), |tx| {
            change(tx).map_err(StoreError::from)
        })
    }

    fn rows<T>(
        &self,
        sql: &str,
        read: impl FnMut(&Row) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>, StoreError> {
        let conn = self.conn.lock_unpoisoned();
        let mut statement = conn.prepare(sql)?;
        let rows = statement.query_map([], read)?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// This node's private key, made on first use.
    pub fn node_key(&self) -> Result<[u8; NODE_KEY_BYTES], StoreError> {
        let mut fresh = [0; NODE_KEY_BYTES];
        getrandom::fill(&mut fresh).map_err(|error| StoreError::Io(error.to_string()))?;
        self.write(|tx| {
            tx.execute(
                "INSERT INTO secrets VALUES (?1, ?2) ON CONFLICT DO NOTHING",
                params![NODE_KEY, fresh],
            )?;
            tx.query_row(
                "SELECT value FROM secrets WHERE name = ?1",
                [NODE_KEY],
                |row| row.get(0),
            )
        })
    }

    /// Stores signed directory entries, all or none.
    pub fn put_entries(&self, entries: &[EntryRow]) -> Result<(), StoreError> {
        self.write(|tx| put_entries(tx, entries))
    }

    /// Begins the directory anew with these entries, and forgets what belonged to other nodes than
    /// `node`, all or nothing.
    pub fn renew(
        &self,
        node: &str,
        entries: &[EntryRow],
        made_folders: &[String],
    ) -> Result<(), StoreError> {
        self.write(|tx| {
            tx.execute("DELETE FROM directory_entries", [])?;
            put_entries(tx, entries)?;
            for path in made_folders {
                add_made_folder(tx, path)?;
            }
            tx.execute("DELETE FROM heard_threads WHERE node <> ?1", [node])?;
            tx.execute("DELETE FROM device_tokens WHERE node <> ?1", [node])
                .map(drop)
        })
    }

    /// Records a folder that ukai is about to make and to keep. It may delete it again, and no
    /// other one.
    pub fn add_made_folder(&self, path: &str) -> Result<(), StoreError> {
        self.write(|tx| add_made_folder(tx, path))
    }

    pub fn forget_made_folder(&self, path: &str) -> Result<(), StoreError> {
        self.write(|tx| {
            tx.execute("DELETE FROM made_folders WHERE path = ?1", [path])
                .map(drop)
        })
    }

    pub fn is_made_folder(&self, path: &str) -> Result<bool, StoreError> {
        let conn = self.conn.lock_unpoisoned();
        Ok(conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM made_folders WHERE path = ?1)",
            [path],
            |row| row.get(0),
        )?)
    }

    pub fn entries(&self) -> Result<Vec<String>, StoreError> {
        self.rows("SELECT entry FROM directory_entries", |row| row.get(0))
    }

    /// Only a hash of `token` is stored.
    pub fn add_device_token(&self, token: &str, node: &str, now_ms: u64) -> Result<(), StoreError> {
        self.write(|tx| {
            tx.execute(
                "INSERT INTO device_tokens VALUES (?1, ?2, ?3)",
                params![token_hash(token), node, now_ms],
            )
            .map(drop)
        })
    }

    /// Those of {node}, the oldest first.
    pub fn logins(&self, node: &str) -> Result<Vec<Login>, StoreError> {
        let conn = self.conn.lock_unpoisoned();
        let mut statement = conn.prepare(
            "SELECT token_hash, since_ms FROM device_tokens WHERE node = ?1
             ORDER BY since_ms, token_hash",
        )?;
        let rows = statement.query_map([node], |row| {
            Ok(Login {
                id: login_named(&row.get::<_, Vec<u8>>(0)?),
                since_ms: row.get(1)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// `false` when {node} has no such login.
    pub fn revoke_login(&self, node: &str, login: &str) -> Result<bool, StoreError> {
        let Some(prefix) = bytes_of(login) else {
            return Ok(false);
        };
        self.write(|tx| {
            tx.execute(
                "DELETE FROM device_tokens WHERE node = ?1 AND substr(token_hash, 1, ?2) = ?3",
                params![node, LOGIN_BYTES, prefix],
            )
            .map(|deleted| deleted > 0)
        })
    }

    /// The node a token was given to, unless it was revoked.
    pub fn device_of(&self, token: &str) -> Result<Option<String>, StoreError> {
        let conn = self.conn.lock_unpoisoned();
        Ok(conn
            .query_row(
                "SELECT node FROM device_tokens WHERE token_hash = ?1",
                [token_hash(token)],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn revoke_device_tokens(&self, node: &str) -> Result<(), StoreError> {
        self.write(|tx| {
            tx.execute("DELETE FROM device_tokens WHERE node = ?1", [node])
                .map(drop)
        })
    }

    /// Every change of the tokens fails from now on.
    #[cfg(any(test, feature = "test-support"))]
    pub fn break_device_tokens(&self) -> Result<(), StoreError> {
        self.write(|tx| tx.execute("DROP TABLE device_tokens", []).map(drop))
    }

    /// Records a session as the daemon's, or updates its lease.
    pub fn own_session(&self, session: &OwnedSession) -> Result<(), StoreError> {
        let lease = session.lease.as_ref();
        let flags = json!(session.flags).to_string();
        self.write(|tx| {
            tx.execute(
                "INSERT OR REPLACE INTO owned_sessions
                   (session_id, project, cwd, lease_token, lease_pid, flags, stopped, cut_off_ms, given_up)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    session.session_id,
                    session.project,
                    session.cwd,
                    lease.map(|lease| &lease.token),
                    lease.map(|lease| lease.pid),
                    flags,
                    session.is_stopped,
                    session.cut_off_ms,
                    session.is_given_up,
                ],
            )
            .map(drop)
        })
    }

    /// Whether every attempt to record a session fails from now on.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fail_owning_sessions(&self, fails: bool) -> Result<(), StoreError> {
        let sql = match fails {
            true => {
                "CREATE TRIGGER not_owned BEFORE INSERT ON owned_sessions
                 BEGIN SELECT RAISE(ABORT, 'not owned'); END"
            }
            false => "DROP TRIGGER not_owned",
        };
        self.write(|tx| tx.execute_batch(sql))
    }

    /// Forgets a session of the daemon together with the messages that wait for it, or neither.
    pub fn disown_session(&self, session_id: &str) -> Result<(), StoreError> {
        self.write(|tx| {
            tx.execute(
                "DELETE FROM owned_sessions WHERE session_id = ?1",
                [session_id],
            )?;
            tx.execute("DELETE FROM waiting_threads WHERE id = ?1", [session_id])
                .map(drop)
        })
    }

    pub fn owned_sessions(&self) -> Result<Vec<OwnedSession>, StoreError> {
        self.rows(
            "SELECT session_id, project, cwd, lease_token, lease_pid, flags, stopped, cut_off_ms, given_up
             FROM owned_sessions
             ORDER BY session_id",
            |row| {
                let session_id: String = row.get(0)?;
                let lease = match (row.get(3)?, row.get(4)?) {
                    (Some(token), Some(pid)) => Some(LeaseToken {
                        session_id: session_id.clone(),
                        token,
                        pid,
                    }),
                    _ => None,
                };
                // A worker without the flags may do more than the user allowed, so this has to be read.
                let flags: String = row.get(5)?;
                let flags = serde_json::from_str(&flags).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(5, Type::Text, Box::new(error))
                })?;
                Ok(OwnedSession {
                    session_id,
                    project: row.get(1)?,
                    cwd: row.get(2)?,
                    lease,
                    flags,
                    is_stopped: row.get(6)?,
                    cut_off_ms: row.get(7)?,
                    is_given_up: row.get(8)?,
                })
            },
        )
    }

    /// Keeps a thread whose project is still being copied, as the daemon describes it. `None`
    /// forgets it.
    pub fn set_waiting_thread(&self, id: &str, thread: Option<&str>) -> Result<(), StoreError> {
        self.write(|tx| {
            match thread {
                Some(thread) => tx.execute(
                    "INSERT OR REPLACE INTO waiting_threads VALUES (?1, ?2)",
                    [id, thread],
                ),
                None => tx.execute("DELETE FROM waiting_threads WHERE id = ?1", [id]),
            }
            .map(drop)
        })
    }

    pub fn waiting_threads(&self) -> Result<Vec<(String, String)>, StoreError> {
        self.rows(
            "SELECT id, thread FROM waiting_threads ORDER BY id",
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
    }

    /// Whether every attempt to forget a waiting thread fails from now on.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fail_forgetting_waiting_threads(&self, fails: bool) -> Result<(), StoreError> {
        let sql = match fails {
            true => {
                "CREATE TRIGGER out_of_order BEFORE DELETE ON waiting_threads
                 BEGIN SELECT RAISE(ABORT, 'out of order'); END"
            }
            false => "DROP TRIGGER out_of_order",
        };
        self.write(|tx| tx.execute_batch(sql))
    }

    /// Keeps what another node told last of its threads, for while it is away.
    pub fn set_heard_threads(&self, node: &str, threads: &str) -> Result<(), StoreError> {
        self.write(|tx| {
            tx.execute(
                "INSERT OR REPLACE INTO heard_threads VALUES (?1, ?2)",
                [node, threads],
            )
            .map(drop)
        })
    }

    pub fn heard_threads(&self) -> Result<Vec<(String, String)>, StoreError> {
        self.rows("SELECT node, threads FROM heard_threads", |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
    }

    /// Records a folder that the daemon is about to make and will not keep, so that it is known for
    /// its own after a crash.
    pub fn add_temporary_folder(&self, path: &str) -> Result<(), StoreError> {
        self.write(|tx| {
            tx.execute(
                "INSERT OR IGNORE INTO temporary_folders VALUES (?1)",
                [path],
            )
            .map(drop)
        })
    }

    pub fn forget_temporary_folder(&self, path: &str) -> Result<(), StoreError> {
        self.write(|tx| {
            tx.execute("DELETE FROM temporary_folders WHERE path = ?1", [path])
                .map(drop)
        })
    }

    pub fn temporary_folders(&self) -> Result<Vec<String>, StoreError> {
        self.rows("SELECT path FROM temporary_folders", |row| row.get(0))
    }

    /// Remembers whether the user's composition decides what is allowed, for a daemon that starts
    /// and cannot find it.
    pub fn set_guarded(&self, guarded: bool) -> Result<(), StoreError> {
        self.set_fact(GUARDED, guarded)
    }

    pub fn guarded(&self) -> Result<bool, StoreError> {
        self.is_fact(GUARDED)
    }

    pub fn ended_in_order(&self) -> Result<bool, StoreError> {
        self.is_fact(ENDED_IN_ORDER)
    }

    pub fn set_ended_in_order(&self, ended: bool) -> Result<(), StoreError> {
        self.set_fact(ENDED_IN_ORDER, ended)
    }

    fn set_fact(&self, name: &str, holds: bool) -> Result<(), StoreError> {
        self.write(|tx| {
            match holds {
                true => tx.execute("INSERT OR IGNORE INTO facts VALUES (?1)", [name]),
                false => tx.execute("DELETE FROM facts WHERE name = ?1", [name]),
            }
            .map(drop)
        })
    }

    fn is_fact(&self, name: &str) -> Result<bool, StoreError> {
        let conn = self.conn.lock_unpoisoned();
        Ok(conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM facts WHERE name = ?1)",
            [name],
            |row| row.get(0),
        )?)
    }

    /// `None` removes the value.
    pub fn set_plugin_state(
        &self,
        entry: &str,
        key: &str,
        value: Option<&str>,
    ) -> Result<(), StoreError> {
        self.write(|tx| {
            match value {
                Some(value) => tx.execute(
                    "INSERT OR REPLACE INTO plugin_state VALUES (?1, ?2, ?3)",
                    [entry, key, value],
                ),
                None => tx.execute(
                    "DELETE FROM plugin_state WHERE entry = ?1 AND key = ?2",
                    [entry, key],
                ),
            }
            .map(drop)
        })
    }

    pub fn plugin_state(&self, entry: &str, key: &str) -> Result<Option<String>, StoreError> {
        let conn = self.conn.lock_unpoisoned();
        Ok(conn
            .query_row(
                "SELECT value FROM plugin_state WHERE entry = ?1 AND key = ?2",
                [entry, key],
                |row| row.get(0),
            )
            .optional()?)
    }
}

fn token_hash(token: &str) -> [u8; 32] {
    Sha256::digest(token.as_bytes()).into()
}

/// `None` for anything but what [`login_named`] writes, so that one login has one name.
fn bytes_of(login: &str) -> Option<Vec<u8>> {
    let is_hex = |byte: &u8| matches!(byte, b'0'..=b'9' | b'a'..=b'f');
    if login.len() != 2 * LOGIN_BYTES || !login.as_bytes().iter().all(is_hex) {
        return None;
    }
    let pairs = login.as_bytes().chunks(2);
    let pairs = pairs.map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok());
    pairs.collect()
}

#[cfg(test)]
mod tests {
    use std::fs;

    use makima_storage::store::sqlite::migrate;
    use tempfile::TempDir;
    use ukai_protocol::login_of;

    use super::*;

    const SESSION: &str = "CNK1hV6GWoysH3KQMm5wu";
    const TOKEN: &str = "device-token";
    const PHONE: &str = "phone";

    fn store() -> (TempDir, UkaiStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = UkaiStore::open(&dir.path().join("ukai")).unwrap();
        (dir, store)
    }

    fn reopen(dir: &TempDir, store: UkaiStore) -> UkaiStore {
        drop(store);
        UkaiStore::open(&dir.path().join("ukai")).unwrap()
    }

    fn owned(lease: Option<&str>) -> OwnedSession {
        OwnedSession {
            session_id: SESSION.into(),
            project: Some("prj_1".into()),
            cwd: "/w".into(),
            lease: lease.map(|token| LeaseToken {
                session_id: SESSION.into(),
                token: token.into(),
                pid: 7,
            }),
            flags: vec!["--append-system-prompt=\"a, b\"\n".into()],
            is_stopped: true,
            cut_off_ms: Some(1),
            is_given_up: true,
        }
    }

    #[test]
    fn a_thread_from_before_there_were_flags_is_still_there() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("ukai");
        fs::create_dir(&root).unwrap();
        let mut conn = Connection::open(root.join(UKAI_DB_FILE)).unwrap();
        migrate(&mut conn, &MIGRATIONS[..3]).unwrap();
        conn.execute(
            "INSERT INTO owned_sessions VALUES (?1, NULL, '/w', NULL, NULL)",
            [SESSION],
        )
        .unwrap();
        drop(conn);
        let known = UkaiStore::open(&root).unwrap().owned_sessions().unwrap();
        let expected = OwnedSession {
            project: None,
            flags: Vec::new(),
            is_stopped: false,
            cut_off_ms: None,
            is_given_up: false,
            ..owned(None)
        };
        assert_eq!(known, [expected]);
    }

    #[test]
    fn a_login_from_before_there_were_dates_still_counts_and_ends() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("ukai");
        fs::create_dir(&root).unwrap();
        let mut conn = Connection::open(root.join(UKAI_DB_FILE)).unwrap();
        migrate(&mut conn, &MIGRATIONS[..MIGRATIONS.len() - 1]).unwrap();
        conn.execute(
            "INSERT INTO device_tokens VALUES (?1, ?2)",
            params![token_hash(TOKEN), PHONE],
        )
        .unwrap();
        drop(conn);
        let store = UkaiStore::open(&root).unwrap();
        assert_eq!(store.device_of(TOKEN).unwrap().as_deref(), Some(PHONE));
        let expected = Login {
            id: login_of(TOKEN),
            since_ms: None,
        };
        assert_eq!(store.logins(PHONE).unwrap(), [expected]);
        assert!(store.revoke_login(PHONE, &login_of(TOKEN)).unwrap());
        assert_eq!(store.device_of(TOKEN).unwrap(), None);
    }

    #[test]
    fn everything_survives_a_restart() {
        let (dir, store) = store();
        let key = store.node_key().unwrap();
        let entry = |text: &str| ("k".to_owned(), "a".to_owned(), text.to_owned());
        store.put_entries(&[entry("old")]).unwrap();
        store.put_entries(&[entry("new")]).unwrap();
        store.own_session(&owned(None)).unwrap();
        store.own_session(&owned(Some("lease"))).unwrap();
        store.set_plugin_state("e", "k", Some("1")).unwrap();
        store.set_waiting_thread("t", Some("old")).unwrap();
        store.set_waiting_thread("t", Some("new")).unwrap();
        store.set_heard_threads("t", "old").unwrap();
        store.set_heard_threads("t", "new").unwrap();
        assert!(!store.guarded().unwrap());
        store.set_guarded(true).unwrap();
        store.set_guarded(true).unwrap();
        for path in ["/a", "/a", "/b"] {
            store.add_temporary_folder(path).unwrap();
        }
        store.forget_temporary_folder("/b").unwrap();

        let store = reopen(&dir, store);
        assert_eq!(store.node_key().unwrap(), key);
        assert_eq!(store.temporary_folders().unwrap(), ["/a"]);
        assert!(store.guarded().unwrap());
        store.set_guarded(false).unwrap();
        assert!(!store.guarded().unwrap());
        assert_eq!(store.entries().unwrap(), ["new"]);
        assert_eq!(store.owned_sessions().unwrap(), [owned(Some("lease"))]);
        assert_eq!(store.plugin_state("e", "k").unwrap().as_deref(), Some("1"));
        let waiting = [("t".to_owned(), "new".to_owned())];
        assert_eq!(store.heard_threads().unwrap(), waiting);
        assert_eq!(store.waiting_threads().unwrap(), waiting);
        store.set_waiting_thread("t", None).unwrap();
        assert!(store.waiting_threads().unwrap().is_empty());
        store.disown_session(SESSION).unwrap();
        store.set_plugin_state("e", "k", None).unwrap();
        assert!(store.owned_sessions().unwrap().is_empty());
        assert_eq!(store.plugin_state("e", "k").unwrap(), None);
    }

    #[test]
    fn a_session_is_disowned_with_its_waiting_messages_or_not_at_all() {
        let (_dir, store) = store();
        store.own_session(&owned(None)).unwrap();
        store.set_waiting_thread(SESSION, Some("waits")).unwrap();
        store.fail_forgetting_waiting_threads(true).unwrap();
        assert!(store.disown_session(SESSION).is_err());
        assert_eq!(store.owned_sessions().unwrap(), [owned(None)]);
        assert_eq!(store.waiting_threads().unwrap().len(), 1);

        store.fail_forgetting_waiting_threads(false).unwrap();
        store.disown_session(SESSION).unwrap();
        assert!(store.owned_sessions().unwrap().is_empty());
        assert!(store.waiting_threads().unwrap().is_empty());
    }

    #[test]
    fn two_nodes_get_different_keys() {
        let (_first_dir, first) = store();
        let (_second_dir, second) = store();
        assert_ne!(first.node_key().unwrap(), second.node_key().unwrap());
    }

    #[test]
    fn a_revoked_device_token_opens_nothing() {
        let (dir, store) = store();
        store.add_device_token(TOKEN, PHONE, 0).unwrap();
        assert_eq!(store.device_of(TOKEN).unwrap().as_deref(), Some(PHONE));
        assert_eq!(store.device_of("other").unwrap(), None);
        store.revoke_device_tokens(PHONE).unwrap();
        assert_eq!(reopen(&dir, store).device_of(TOKEN).unwrap(), None);
    }

    #[test]
    fn one_login_ends_and_the_others_stay() {
        const OTHER: &str = "other-token";
        let (dir, store) = store();
        store.add_device_token(TOKEN, PHONE, 2).unwrap();
        store.add_device_token(OTHER, PHONE, 1).unwrap();
        let ids = |store: &UkaiStore| -> Vec<String> {
            let logins = store.logins(PHONE).unwrap();
            logins.into_iter().map(|login| login.id).collect()
        };
        assert_eq!(ids(&store), [login_of(OTHER), login_of(TOKEN)]);
        assert!(!store.revoke_login("elsewhere", &login_of(TOKEN)).unwrap());
        assert!(!store.revoke_login(PHONE, &login_of(TOKEN)[1..]).unwrap());
        let upper = login_of(TOKEN).to_uppercase();
        assert_ne!(upper, login_of(TOKEN));
        assert!(!store.revoke_login(PHONE, &upper).unwrap());
        assert_eq!(bytes_of("+f00000000000000"), None);
        assert!(store.revoke_login(PHONE, &login_of(TOKEN)).unwrap());
        let store = reopen(&dir, store);
        assert_eq!(store.device_of(TOKEN).unwrap(), None);
        assert_eq!(ids(&store), [login_of(OTHER)]);
    }

    #[test]
    fn a_newer_database_is_refused_untouched() {
        let (dir, store) = store();
        let newer = MIGRATIONS.len() as u32 + 1;
        let conn = store.conn.lock_unpoisoned();
        conn.pragma_update(None, "user_version", newer).unwrap();
        drop(conn);
        drop(store);
        let refused = UkaiStore::open(&dir.path().join("ukai")).err();
        assert!(matches!(refused, Some(StoreError::SchemaTooNew { found, .. }) if found == newer));
    }

    #[cfg(unix)]
    #[test]
    fn a_database_that_others_could_read_is_closed_to_them() {
        use std::os::unix::fs::PermissionsExt;
        let (dir, store) = store();
        let key = store.node_key().unwrap();
        let root = dir.path().join("ukai");
        // With its WAL in place, as after a crash.
        let copy = dir.path().join("restored");
        fs::create_dir(&copy).unwrap();
        for file in fs::read_dir(&root).unwrap().map(Result::unwrap) {
            let to = copy.join(file.file_name());
            fs::copy(file.path(), &to).unwrap();
            fs::set_permissions(&to, fs::Permissions::from_mode(0o644)).unwrap();
        }
        fs::set_permissions(&copy, fs::Permissions::from_mode(0o755)).unwrap();
        let restored = UkaiStore::open(&copy).unwrap();
        assert_eq!(restored.node_key().unwrap(), key);
        let open = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o077;
        assert_eq!(open(&copy), 0);
        for file in fs::read_dir(&copy).unwrap().map(Result::unwrap) {
            assert_eq!(open(&file.path()), 0, "{:?}", file.path());
        }
    }

    #[cfg(unix)]
    #[test]
    fn only_the_owner_can_read_the_key() {
        use std::os::unix::fs::PermissionsExt;
        let (dir, store) = store();
        store.node_key().unwrap();
        let root = dir.path().join("ukai");
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&root), 0o700);
        let files: Vec<_> = fs::read_dir(&root).unwrap().map(Result::unwrap).collect();
        assert!(files.len() > 1, "the WAL is part of what must stay private");
        for file in files {
            assert_eq!(mode(&file.path()), 0o600, "{:?}", file.path());
        }
    }
}
