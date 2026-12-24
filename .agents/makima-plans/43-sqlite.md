# #43: Move session storage and machine state to SQLite

## Status: APPROVED (2026-12-14)

Base: `mistress` at `889027d30` (fresh pull). Design settled in a grilling session with luna (Q1-Q49); the decision log below is authoritative when anything in this plan seems ambiguous.

## Goal

Ship a makima whose sessions (journal, listing, leases) and machine state live in one SQLite database, `<state>/makima.db`, with every existing JSONL log imported once, and with a `makima storage serve` WebSocket server so makimas in VMs whose state dir is a shared mount can use the host's database instead of opening it over the mount.

## Decision log (from the grilling session)

| # | Decision |
|---|---|
| Q1 | Plan covers all phases in detail; result is a fully shippable makima on SQLite. |
| Q2 | SQLite is the source of truth for sessions. JSONL is only an import source and an export format. |
| Q4 | `rusqlite` with the `bundled` feature. |
| Q5 | One DB: `<state>/makima.db`. |
| Q6 | **Revised 2026-12-15:** `synchronous=NORMAL` on every connection plus a per-store background WAL checkpointer (see "Durability: NORMAL + background checkpointer" below). Commits that order file moves (import batch barrier, session delete before removing its dirs, state-file import before archiving) stay explicit FULL commits. The original decision was `synchronous=FULL` for journal writes. |
| Q7/Q16 | Journal is an append-only log: `records` only gets `INSERT`, plus `DELETE` when the user deletes a session. `sessions` (summary) and `session_leases` are mutable. |
| Q8/Q22 | Payloads are JSON TEXT, uncompressed. Compression is a later, measured change. |
| Q9 | Leases live in the DB; ownership check and append happen in one `BEGIN IMMEDIATE` transaction. Same timings as today (heartbeat 2 s, stale after 5 s). |
| Q11 | One-way upgrade. Old binaries do not see sessions after import. |
| Q12/Q18 | `auth/`, `plans/`, `offload/` stay files; the DB refers to them by path only. |
| Q13/Q39 | All persistence goes through one object-safe, serde-able `Store` trait. A VM makima never opens `makima.db`, so the protocol covers the whole trait. |
| Q14/Q33/Q34 | No auto-spawned daemon. `makima storage serve` is started explicitly on the host, serves many clients, one lease per session. polymakima (#120) later becomes the only daemon and reuses the server crate. |
| Q15 | luna's VMs share the host's state dir (case b), so the remote store ships in this PR. |
| Q17/Q28 | One write connection per process, short-lived read connections, one heartbeat connection, no pool crate. |
| Q19 | `records` is a rowid table with `UNIQUE(session_id, ord)`; the per-session `ord` is the replay cursor. No global cursor, no `AUTOINCREMENT`. |
| Q20 | Store stream = committed history (replayable). Client protocol (ACP-shaped, #120) = live ephemeral state. This PR builds only the store side. |
| Q21 | Appends are idempotent: same `(session_id, ord)` with identical payload is a no-op, different payload is a hard error. |
| Q23/Q31 | Imported JSONL and imported state files move to `archive/`; `makima storage prune-archive` deletes `archive/` on request. Nothing is auto-deleted. |
| Q26 | `PRAGMA user_version` + ordered migration list `[m+1 ..= n]`; a newer DB is refused. |
| Q27 | Foreign keys on, `records -> sessions ON DELETE CASCADE` (see the lease/plugin_state exception in Phase 1). |
| Q29/Q38 | Import runs in the foreground in any process with local DB access, prints progress, retries skipped (still running) sessions on every start. `storage serve` blocks until import finishes. Remote makimas never import. |
| Q30/Q32 | Typed tables for structured state, one `settings` key/value table for small scalars. Input history and recent models become row inserts, which fixes their last-writer-wins race. |
| Q35/Q40 | Transport: WebSocket (`async-tungstenite`), no TLS, token auth, JSON-RPC 2.0 text frames (ACP style), single endpoint `/v1/store`, versioned handshake. No REST. |
| Q36 | `auto | off | ws://...` selection via `--storage-server` and `MAKIMA_STORAGE_SERVER` (flag > env > `auto`). The `makima.setup({ storage = { server } })` key from the interview is dropped (confirmed): config is produced by running `init.lua`, which needs project trust, which lives in the store (see Required Decisions). |
| Q37/Q42 | Remote leases have the same semantics as local ones, plus release on disconnect. Clients reconnect with backoff forever, keep queued appends in memory, re-claim leases, and the UI shows "storage disconnected". |
| Q41 | Loads are paged (`records(session_id, after_ord, limit_bytes)`), locally and remotely. |
| Q43 | `storage serve` is plain cross-platform code; Linux hosts are the documented setup. |
| Q44 | New crate `makima-store-remote` for protocol, client and server. |
| Q45 | CLI: `makima storage serve | prune-archive | export`. |
| Q46 | New hand-written docs page `site/docs/content/storage/`. |
| Q47 | Tests as listed in Test Strategy. |
| Q48 | Multiple commits, each green on its own. |

## Implementation Summary

Today a session is a JSONL log `<state>/sessions/<id>.jsonl` written by `makima-agent/src/session/writer.rs` (an ordered, retrying async actor, `SessionIo` seam, `write_atomic` + `sync_all`) and read whole by `makima-storage/src/sessions.rs` (`load_session_at` :1822 → `load_jsonl` :1022). Listing scans every log through the hand-rolled `scan_cache.json` index (`scan_headers` :1704), `latest_in` uses the hand-rolled `cwd_latest.json` (:1512-1554), and ownership is `<id>.lock` + `<id>.lock.owner` with an mtime heartbeat (`makima-storage/src/session_lock.rs`). Other machine state is a set of small files with ad-hoc locks (`defaults.rs`, `model.rs`, `theme.rs`, `input_history.rs`, `trusted_folders.rs`, `plugin_session.rs`, `makima-agent/src/model_tiers.rs`, `prefs.json` in `sessions.rs:317-335`).

The change introduces a `Store` trait in `makima-storage` with two implementations:

- `SqliteStore` (`makima-storage/src/store/sqlite/`): the only code that touches `rusqlite`.
- `RemoteStore` (`makima-store-remote/src/client.rs`): a JSON-RPC-over-WebSocket client, served by `makima storage serve` (`makima-store-remote/src/server.rs`), which wraps a `SqliteStore`.

`StateDir` (already passed to every storage call) resolves its `Arc<dyn Store>` from a process-global map of installed stores keyed by canonical root, so most public storage functions (`Session::list(cwd, &StateDir)`, `Session::load`, `delete`, `latest_in`, `read_prefs`, `TrustedFolders::*`, ...) keep their signatures and swap their bodies. The binary chooses local vs remote once at startup (`select_store`), installs it on the `StateDir`, runs the importer when local, and then proceeds as today.

The JSONL record model (`SessionRecord` :349, replay in `context_entries` :600, forks, compactions, groups) is kept unchanged: each JSONL line becomes one `records` row with the same JSON in `payload`. That keeps replay semantics byte-for-byte and makes the importer and `storage export` trivial.

Scope boundaries / non-goals:

- No storage daemon besides the explicit `storage serve`. No auto-spawn, no discovery beyond `storage-server.json` in the shared state dir.
- No live push subscriptions, no client/UI protocol (#120).
- No compression, no lazy loading of `out` records (possible later; SQL makes them easy).
- No retention pins / soft delete (#120).
- No TLS (documented: trusted host/VM networks only).
- No change to `auth/`, `plans/`, `offload/` file formats or locations; no change to `log.rs` (tracing log).

## Implementation Plan

Commit order: one commit per phase, each passing `.ssh/remote-ci.sh` on its own.

**Phase sequencing change vs. the grilling session (confirmed by luna):** Q48 sketched phase 1 as "SQLite index over JSONL replacing `scan_cache.json`". Because all phases ship in one PR, that index would be written and then deleted inside the same PR (its rescan/invalidation logic only exists to follow JSONL files). This plan instead makes Phase 1 the store foundation (schema, trait, `SqliteStore`, importer) and Phase 2 the cut-over, which delivers the same reviewable steps without throwaway code.

### Phase 0: Dependencies and architecture guards

1. Root `Cargo.toml` `[workspace.dependencies]`: add `rusqlite = { version = "<newest on crates.io>", features = ["bundled"] }` and `async-tungstenite = { version = "<newest on crates.io>" }` with only the features needed for a `futures-io` stream (it works with any `AsyncRead + AsyncWrite`, so `smol::net::TcpStream` plugs in; no tokio, no TLS features). Pin the exact versions found with `cargo search` on the build box when writing the commit, and `makima-store-remote = { path = "makima-store-remote" }`. Add `makima-store-remote` to `[workspace] members` (:54-71). Commit `Cargo.lock` (`remote-ci.sh` runs `cargo metadata --locked`).
2. `makima-storage/Cargo.toml`: `rusqlite = { workspace = true }`.
3. `src/architecture_tests.rs`: add section-aware manifest rules modelled on `makima_lua_does_not_embed_plugins` (:507):
   - `only_makima_storage_depends_on_rusqlite`: loop over every workspace member manifest; only `makima-storage` may list `rusqlite` in a non-dev dependency section.
   - `only_makima_store_remote_depends_on_websocket`: only `makima-store-remote` may list `async-tungstenite`/`tungstenite`.
   - `makima_db_opened_only_by_storage`: source scan that the `"makima.db"` literal and `rusqlite::` paths appear only under `makima-storage/src/`.

### Phase 1: Store foundation (no caller changes yet)

New module tree in `makima-storage/src/store/`:

```
store/
  mod.rs          Store trait, StoreError, request/response value types (serde)
  clock.rs        Clock (Arc<dyn Fn() -> SystemTime + Send + Sync>), system_clock()
  summary.rs      SummaryFold: derives title/updated_at/message_count from records
  netfs.rs        shared-mount detection (Phase 4 uses it; pure parser lives here)
  sqlite/
    mod.rs        SqliteStore
    connection.rs open_write / open_read / open_heartbeat with pragmas
    migrations.rs MIGRATIONS: &[fn(&Transaction) -> rusqlite::Result<()>]
    journal.rs    sessions/records/lease SQL
    state.rs      Phase 3 tables
  import.rs       JSONL + state-file importer
```

1. **Connection setup** (`connection.rs`), one helper used by every connection:
   - Before any table exists on a fresh file: `PRAGMA auto_vacuum = INCREMENTAL` (must precede the first `CREATE TABLE`), then `PRAGMA journal_mode = WAL` (persistent).
   - Every connection: `busy_timeout = 5000`, `foreign_keys = ON`, `temp_store = MEMORY`, `cache_size = -6000`, `journal_size_limit = 67108864`.
   - Every connection: `synchronous = NORMAL` (Q6, revised). Read connections are opened per read call (Q28).
   - Writer and heartbeat connections: `wal_autocheckpoint = 0`; checkpoints belong to the background checkpointer (see "Durability" below). A `write_durable` helper runs one commit with `synchronous = FULL` for the few commits that must be on disk before files move.
   - `PRAGMA optimize` when the write connection is dropped.
   - All write transactions use `Transaction::new(conn, TransactionBehavior::Immediate)`.
   - Consts at the top of the file: `BUSY_TIMEOUT_MS`, `CACHE_SIZE_KIB`, `JOURNAL_SIZE_LIMIT_BYTES`, `DB_FILE = "makima.db"`.
2. **Migrations** (`migrations.rs`): `MIGRATIONS[i]` moves `user_version` from `i` to `i+1`. On open: read `user_version = m`; `m > MIGRATIONS.len()` → `StoreError::SchemaTooNew { found, supported }` with message `"makima.db was upgraded by a newer makima (schema {found}, this build supports {supported}); update makima"`; `m < n` → apply `m+1..=n` in one immediate transaction and set `user_version = n`. Migration 1 is the whole initial schema (Phases 1 and 3 tables both go into migration 1, since nothing ships before this PR).
3. **Schema (migration 1)**, all tables `STRICT`:

   ```sql
   CREATE TABLE sessions (
     id TEXT PRIMARY KEY,
     cwd TEXT NOT NULL,
     cwd_canonical TEXT NOT NULL,     -- canonicalize_clean(cwd), computed by the client
     parent_id TEXT,                  -- no FK: parents may be deleted
     model TEXT NOT NULL,             -- JSON ModelId from the header
     log_version INTEGER NOT NULL,    -- LOG_FORMAT_VERSION of the header (4 after import)
     title TEXT NOT NULL,
     created_at INTEGER NOT NULL,
     updated_at INTEGER NOT NULL,
     message_count INTEGER NOT NULL,
     phase TEXT NOT NULL CHECK (phase IN ('importing', 'live', 'deleting')),
     phase_at_ms INTEGER NOT NULL,
     next_ord INTEGER NOT NULL,       -- next records.ord
     next_seq INTEGER NOT NULL        -- writer's JSON seq counter (today: max seq + 1 from open_log)
   ) STRICT;
   CREATE INDEX sessions_by_cwd ON sessions(cwd_canonical, updated_at DESC);
   CREATE INDEX sessions_by_updated ON sessions(updated_at DESC);

   CREATE TABLE records (
     session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
     ord INTEGER NOT NULL,
     kind TEXT NOT NULL,              -- the "t" tag, for SQL inspection only
     payload TEXT NOT NULL,           -- the exact JSON line without the newline
     UNIQUE (session_id, ord)
   ) STRICT;

   CREATE TABLE session_leases (
     session_id TEXT PRIMARY KEY,     -- no FK: a lease is claimed before the first publish
     owner_token TEXT NOT NULL,
     pid INTEGER NOT NULL,
     holder TEXT NOT NULL,            -- "local" or "remote:<peer addr>", for error messages
     heartbeat_at_ms INTEGER NOT NULL
   ) STRICT;

   CREATE TABLE imported_logs (       -- migration 2; migration 3 creates it IF NOT EXISTS
     session_id TEXT PRIMARY KEY,     -- no FK, like session_leases; a delete drops the row
     sha256 TEXT NOT NULL             -- of the legacy log's complete lines when it was imported
   ) STRICT;

   CREATE TABLE deleted_sessions (    -- migration 4; publishing the id again drops the row
     session_id TEXT PRIMARY KEY,
     deleted_by TEXT                  -- the lease the delete ran under, if any (migration 5 renamed
   ) STRICT;                          -- revoked_token and cleared it)
   ```

   `ord` is store-assigned row order (the replay cursor, Q19). The JSON `seq` the writer stamps today stays inside `payload` and keeps its current meaning; `sessions.next_seq` persists the writer's counter so the writer no longer reads the whole log to find it (`open_log`, writer.rs:371).

   FK exception (vs. Q27): `session_leases` and Phase 3 `plugin_state` have no FK, because today a lease is claimed (UI `event_loop/lock.rs:202`, `recovery.rs:107`) before `initialize_session_log` publishes the first records, and plugin sidecars are written under that lease. Session delete removes them explicitly in the same transaction. `records` keeps `ON DELETE CASCADE`.
4. **`Store` trait** (`store/mod.rs`). Sync (callers already call storage from blocking contexts: `smol::unblock` in `makima-ui/src/event_loop/commands.rs:266-274`), object-safe, `Send + Sync`, every argument and result `Serialize + Deserialize`:

   ```rust
   pub trait Store: Send + Sync {
       // journal
       fn publish_session(&self, lease: &LeaseToken, head: NewSession, records: Vec<RecordIn>) -> Result<AppendAck, StoreError>;
       fn publish_stage(&self, lease: &LeaseToken, session_id: &str, base_ord: u64, records: Vec<RecordIn>) -> Result<(), StoreError>;
       fn append(&self, lease: &LeaseToken, session_id: &str, base_ord: u64, records: Vec<RecordIn>) -> Result<AppendAck, StoreError>;
       fn journal_head(&self, session_id: &str) -> Result<Option<JournalHead>, StoreError>; // next_ord, next_seq
       fn records(&self, session_id: &str, after_ord: Option<u64>, limit_bytes: usize) -> Result<RecordPage, StoreError>;
       fn list(&self, filter: ListFilter) -> Result<Vec<SessionSummary>, StoreError>;
       fn latest(&self, cwd: &CwdKey) -> Result<Option<String>, StoreError>;
       fn delete_session(&self, session_id: &str) -> Result<(), StoreError>;
       // leases
       fn claim(&self, session_id: &str, pid: u32, previous: Option<&LeaseToken>) -> Result<Option<LeaseToken>, StoreError>;
       fn heartbeat(&self, lease: &LeaseToken) -> Result<LockBeat, StoreError>;
       fn release(&self, lease: &LeaseToken) -> Result<(), StoreError>;
       fn open_elsewhere(&self, session_id: &str, own: Option<&LeaseToken>) -> Result<bool, StoreError>;
       // state (Phase 3): settings, recent models, input history, trusted folders, plugin state
       ...
       fn status(&self) -> StoreStatus; // Connected | Disconnected { since } ; always Connected locally
       fn subscribe_status(&self) -> event_listener::EventListener;
   }
   ```

   - `RecordIn { kind: String, payload: String }`: the writer sends already-encoded JSON (from `encode_record`, writer.rs:784), so the store never interprets the JSON beyond `SummaryFold`.
   - Threading rule: every `Store` method may block (disk or network). Callers must be on a blocking thread (`smol::unblock` or a dedicated thread), never on an async executor or the UI loop thread. Phase 2 step 10 audits and wraps every call site.
   - Call policy: `SqliteStore` calls wait at most `busy_timeout`. `RemoteStore` calls fail fast with `Disconnected` while disconnected and time out after `REMOTE_CALL_TIMEOUT` (30 s) while connected, returning `StoreError::Timeout` (outcome unknown). Heartbeat calls use `HEARTBEAT_INTERVAL` as their timeout and a timeout counts as a missed beat (reported as `Held`; correctness comes from the append fence, not the heartbeat). Only the writer retries `Disconnected` and `Timeout` (forever; appends are idempotent); every other caller surfaces the error.
   - `CwdKey { cwd, canonical }`: the client computes `paths::canonicalize_clean` (paths.rs) so a VM path and a host path for the same project match the same way `dirs_equal` (paths.rs:51) does today: `WHERE cwd = ?1 OR cwd_canonical = ?2`.
   - `RecordPage { records: Vec<StoredRecord { ord, payload }>, next_after: Option<u64>, log_version: u32 }`: always returns at least one record when any remain, even if it exceeds `limit_bytes`. `log_version` is the journal's when the page was read.
   - A provided method `load_all(&self, id) -> Result<Vec<StoredRecord>>` loops `records` pages (`LOAD_PAGE_BYTES = 4 MiB`). Each page is its own snapshot, so a page whose `log_version` differs from the first one's (a legacy rewrite landed in between) restarts the load from the first page, at most `LOAD_ATTEMPTS` times, then fails `Busy`; records of two versions are never mixed.
   - `StoreError` (thiserror): `Sqlite(String)`, `Io(String)`, `SchemaTooNew{found,supported}`, `LeaseLost{session_id}`, `OpenElsewhere`, `AppendConflict{session_id, ord}`, `NotFound`, `Disconnected`, `Protocol(String)`, `NetworkFilesystem{path, fstype}`. It is serde-able (wire errors carry `{code, message, data}`); `SessionError` (sessions.rs:81) gains a `Store(StoreError)` variant.
5. **Append semantics** (`journal.rs`), one immediate transaction. Let `len = records.len()` and `next_ord` the stored value:
   1. Already durable (checked first, so a retry whose commit landed before a lease takeover still acks): if `base_ord + len <= next_ord`, compare the stored payloads in `[base_ord, base_ord + len)` byte for byte: identical → return the stored ack, write nothing; different → `AppendConflict`.
   2. Lease fence: `SELECT owner_token FROM session_leases WHERE session_id = ?` must equal `lease.token`, else `LeaseLost` and nothing is written. (Same rule as `SessionPublicationGuard::publish`, session_lock.rs:223: token ownership, not freshness.)
   3. New data: `base_ord == next_ord` → insert rows `ord = base_ord..base_ord + len`. Every other case (`base_ord > next_ord`, a gap; or `base_ord < next_ord < base_ord + len`, a partial overlap, which cannot come from a correct writer because a batch commits atomically) → `AppendConflict`.
   4. Update `sessions` via `SummaryFold` (below): summary columns, `next_ord`, and `next_seq` = max(`next_seq`, highest JSON `seq` in the batch + 1). The store is the single source of truth for `next_seq`; the writer reads it from `journal_head` and never sends it.
   - `publish_session` = insert the `sessions` row from `NewSession` (header fields + `CwdKey`), move in what `publish_stage` staged for the id (in `legacy_rewrites`, which a published session only uses for its rewrite), then the same append path after them, all in one transaction. Re-publishing an existing id with identical records is a no-op (needed for retries and import recovery). `initialize_session` publishes a new session through `publish_new_session`: every `WRITE_BATCH_BYTES` of payload but the last is staged, the last goes with `publish_session`, so no call outgrows a remote message (64 MiB) and a failed or retried publish never leaves a half-published session that a retry's `journal_head` would take as complete. Publishing also drops the id's `deleted_sessions` row.
   - `sessions` gets one more column, `phase TEXT NOT NULL CHECK (phase IN ('importing', 'live', 'deleting', 'rewriting'))` (`rewriting` added by migration 2, which rebuilds the table with foreign keys off and also adds `imported_logs`; migration 3 is `CREATE TABLE IF NOT EXISTS imported_logs` for databases earlier builds of this branch left at version 2 without it. The table holds the fingerprint the importer checks a log against once its stored journal moved on to v4; see step 9.3). Only `live` rows are listed, loaded, claimed or appended to. This is what lets import, delete and the legacy rewrite run in short chunked transactions (step 8, step 9) without exposing half-written sessions.
6. **`SummaryFold`** (`summary.rs`): a pure fold over `(kind, payload)` that also tracks the highest JSON `seq`, and reproduces exactly today's listing rules from `scan_jsonl_header` (sessions.rs:1756-1811) and `ScannedHeader` application (:1635-1658): `+1` per `msg`, `+N` per `input.messages`, `meta.message_count` overrides, last `meta.title`/`title` wins then `normalize_title`, `updated_at` from the last `meta` (0 if none), default title `DEFAULT_TITLE`. Used by both append and import so the two can never disagree. Move the existing rule code here instead of duplicating it.
7. **Leases** (`journal.rs`), clock from `Clock` (injected; `SqliteStore::open_with_clock` for tests, `system_clock()` otherwise). Reuse the existing skew-tolerant `is_fresh(at, now)` (session_lock.rs:421-432) by moving it to `store/clock.rs`.
   - `claim(session_id, pid, previous)`: immediate txn; take the row if it is absent, stale, malformed, or already holds `previous`'s token. When `previous` is given the row keeps that token, so the writer's `LeaseToken` stays valid across a remote reconnect; otherwise a new random 128-bit `owner_token` (`getrandom`, already in `makima-storage/Cargo.toml`). Return `None` when a fresh row holds another token.
   - `heartbeat` (heartbeat connection): `UPDATE ... SET heartbeat_at_ms = now, holder = ? WHERE session_id = ? AND owner_token = ?` → `Held` (the lease moves to the beating holder, so a remote client that reconnected owns what it beats); 0 rows and row absent/stale → `claim(.., Some(token))` → `Claimed`; else `Lost`. A delete records the lease it ran under in `deleted_sessions.deleted_by`, and `claim` with a previous token on a deleted id refuses every token but that one (which `Session::save` uses to publish the id anew), so a stalled owner's beat after another process deleted its session is `Lost` instead of taking the lease back as if the session were new and unpublished (which still reclaims). This holds when the deleter took the stalled owner's stale lease over first, as `/sessions` delete does: recording the dropped lease alone missed that case. Same `LockBeat` enum as today (session_lock.rs:409). `SQLITE_BUSY` on a heartbeat is not `Lost`: report `Held` and try again next tick (a competing claimer needs the same write lock, so it cannot steal while we are blocked).
   - Short transactions are what keep leases alive: no write transaction may hold the lock for more than one chunk (`WRITE_CHUNK_BYTES` = 8 MiB of payload, `DELETE_CHUNK_ROWS` = 5000), so a heartbeat waits well under `STALE_AFTER`. Import, delete and the legacy rewrite commit are chunked (steps 8 and 9), and incremental vacuum frees at most `VACUUM_STEP_PAGES` (8 MiB) per transaction.
   - `claim` and `heartbeat` read the clock inside their immediate transaction, after the lock is taken: a beat stamped before a wait of up to `busy_timeout` would land already stale.
   - Durability note: heartbeats, like every commit, use `synchronous=NORMAL`; a heartbeat lost on power loss is harmless because the lease is stale after a reboot anyway.
   - `release`: delete own row.
   - `open_elsewhere`: fresh row whose token is not ours. `list` computes it with a `LEFT JOIN session_leases` and the freshness rule evaluated in Rust on the returned `heartbeat_at_ms`.
8. **Delete** (`delete_session`):
   0. A session id names directories under `sessions/`, so `delete_session`, `claim` and every lease fence (each lease-gated write: publish, stage, append, rewrite, plugin state) refuse an id that does not parse as a `MakimaId` with `StoreError::InvalidSessionId`, which the server relays. `"."` or `""` would otherwise name the whole offload, archive and plugin-state trees. The file removal itself also only takes an id that is one plain path component.
   1. Immediate txn: refuse with `OpenElsewhere` when another fresh lease exists (today: sessions.rs:3092); set `phase = 'deleting'`; delete its `session_leases` and `plugin_state` rows.
   2. Chunked txns: `DELETE FROM records WHERE rowid IN (SELECT rowid FROM records WHERE session_id = ? LIMIT DELETE_CHUNK_ROWS)` until none remain.
   3. Final txn: `DELETE FROM sessions WHERE id = ?`.
   4. Best-effort remove `offload/<id>`, `archive/<id>`, legacy `plugin-state/<id>` with the existing symlink-safe helpers (`offload_cleanup.rs`), then incremental vacuum in steps of `VACUUM_STEP_PAGES`.
   - `sessions` also has `phase_at_ms INTEGER NOT NULL`, updated by every chunk transaction of an import or delete.
   - Sweep on every local store open: try `import.lock` non-blocking and skip the sweep entirely if it is busy (an import is running). Holding it, finish `deleting` sessions whose `phase_at_ms` is older than `ABANDONED_AFTER` (60 s; a live delete refreshes it every chunk), remove `importing` rows (no import can be running while we hold the lock; the importer restarts them), and delete `plugin_state` rows whose session has no `sessions` row and no lease (left by a claimed session that never published). A stale lease only lets another owner take the session over, so its rows stay until the lease is orphaned, `ORPHANED_AFTER` (7 days) after its last beat: a stalled owner may still publish. Orphaned `session_leases` rows with no `sessions` row are dropped too, on open and on every `list`, so a long-lived `storage serve` sheds them as well. A cleanup step that fails (one row or a whole query) is logged and left for the next open: it never keeps the store from opening. Each of these drops reads the clock inside its own write transaction: the deletes and rewrites before them can outlast `STALE_AFTER`, and a beat stamped meanwhile would look stale against a `now` read at the start.
9. **Importer** (`import.rs`), `pub fn import_legacy(store: &SqliteStore, dir: &StateDir, report: &mut dyn FnMut(ImportEvent)) -> ImportSummary`:
   - Cross-process exclusion: the whole import runs under `lock::Lock` on `<state>/import.lock` (blocking; while waiting print `"waiting for another makima to finish migrating..."`). A second makima starting at the same time waits, then finds nothing left to import.
   - Enumerate `sessions/*.jsonl` (skip non-files and symlinks). For each:
     1. Take the legacy lock with today's fs2 `claim` logic (moved into `import.rs` as `claim_legacy_lock`). If it is fresh and held by someone else, emit `Skipped(id)` and continue. Otherwise hold it until step 6 finishes, so an old binary cannot start writing the file mid-import.
     2. Read the file and cut a torn tail with `complete_prefix` (sessions.rs:552). Import every version **verbatim** (implementation delta, 2026-12-14: luna's data is 660 v2 + 122 v3 + 16 v4 logs, and today's v2/v3 upgrade needs the runtime context recovery applies before `migrate_before_append`, so the importer must not upgrade). Read the header the way `scan_jsonl_header` does. An unreadable header or a non-empty `features` set → `Failed(id, error)`, file left in place. Records are not parsed into typed values here. A corrupt record later in the file fails when the session is opened, exactly as it does today.
     3. If a `live` row with this id already exists (crash after commit, before the move): stream-compare (step 5) and on a match go straight to step 6. A log that is a prefix of the stored journal also goes to step 6: the session was resumed after a commit whose archive move failed. So does a log whose complete lines still hash to the SHA-256 recorded in `imported_logs` when it was imported (migration 2 adds the table; the batch's durable commit writes the row, a delete drops it): the stored journal was upgraded to v4 since, but the log is unchanged. A log an older makima appended to after the import (v0.7.4 still writes v3) no longer matches and fails with `StoredJournalDiffers`, never archived silently. Plugin state rows already stored win over the sidecars. Any other mismatch → `Failed(Conflict)`, file left in place.
     4. Insert in chunks: txn 1 creates the `sessions` row with `phase = 'importing'` and `log_version` = header `v` under a synthetic import lease; then lines are inserted in transactions of at most `WRITE_CHUNK_BYTES`; the final txn applies the summary. The session stays `importing`, so no other makima can claim it and append while it is verified (step 5). `next_seq` comes from `SummaryFold`, which matches `open_log`'s max JSON `seq` + 1.
     5. Verify by streaming: page through the still `importing` records and compare each payload byte for byte with the source lines, plus the count. A mismatch drops the rows (only while they are still `importing`; a `live` session is never dropped) and reports `Failed`. One durable commit per batch (`import_commit`) then flips every copied session of the batch to `live` and writes its `imported_logs` row; a copied session missing then fails the batch, while one stored by an earlier run and deleted since does not (its delete was a durable commit of its own). A log whose session is in `deleted_sessions` is archived without importing it, so a deleted session never comes back.
     6. Move `<id>.jsonl` to `archive/<id>/v{v}.jsonl` (keeping any existing archive file of that name if byte-identical, else `Failed(Conflict)`). Move `plugin-state/<id>/` contents into `plugin_state` rows (Phase 3) and the dir to `archive/<id>/plugin-state/`. Release the legacy lock, then delete `<id>.lock` and `<id>.lock.owner` (this order works on Windows, where a file locked by this process cannot be deleted). The `.jsonl` is already gone at that point, so an old binary that starts in the gap creates a fresh JSONL with the same id; the next import reports it as `Failed(Conflict)` and leaves it in place, which is acceptable under the one-way upgrade (Q11). Moves and deletes reuse the rename-retry helper behind `atomic_write` (`RENAME_ATTEMPTS`, lib.rs:52) for Windows sharing violations.
   - **Legacy upgrade inside the DB:** `Store::rewrite_legacy(lease, session_id, expected_log_version, expected_next_ord, records)` is the single allowed non-append operation. Records are staged into `legacy_rewrites` in chunks first. The commit's first transaction checks the lease fence and the expectation, then sets `phase = 'rewriting'`, `log_version = 4` and resets the summary, which hides the session from every reader. Each following chunk transaction upserts the next staged records over the old ones and deletes them from staging, folding the summary as it goes; then old records past the new end are deleted in chunks, and the last transaction flips `phase = 'live'`. Each step reads its progress from the tables, so the open sweep (and a retried commit) rolls an interrupted rewrite forward; so does the next `list` once no step has refreshed `phase_at_ms` for `ABANDONED_AFTER` (a rewrite that keeps failing there is logged and skipped, never failing the listing), so a long-lived `storage serve` does not hide a crashed rewrite until it restarts. `journal_head`, `claim`, `records` and `delete_session` of a session caught in `rewriting` (and `latest`, through the same stale-rewrite pass as `list`) (its writer failed, or a remote call timed out, between steps) finish that rewrite at once, so a retried `initialize_session` sees the v4 head and takes the idempotent path, and the lease owner is never told its session is open elsewhere. It is idempotent once the session is v4 with identical records. `initialize_session_log` calls it, in place of `migrate_before_append`'s file rewrite, when the writer opens a v2/v3 session for append. The original bytes are already in `archive/<id>/v{2,3}.jsonl` from the import.
   - After sessions: if no `*.jsonl` remains, move `scan_cache.json` and `cwd_latest.json` to `archive/state/`. Phase 3 state files are imported here too (Phase 3 step 3).
   - `ImportEvent` is rendered by `pub fn import_report_lines(&ImportSummary) -> Vec<String>`, pure, with consts for the messages:
     - start: `"migrating {n} sessions to makima.db..."`, progress `"[{i}/{n}] {id}"`
     - end: `"migrated {ok}, {skipped} still open in another makima (will retry next start), {failed} failed (see warnings)"`.
   - Structured `tracing` events per session (`session_id`, `bytes`, `records`, `outcome`, `elapsed_ms`).

### Phase 2: Cut over sessions to the store

1. **Store resolution** (`makima-storage/src/store/registry.rs`): `StateDir` stays `struct StateDir(PathBuf)` with its derives (lib.rs:54-55). A process-global `Mutex<HashMap<PathBuf, Arc<dyn Store>>>`, keyed by `canonicalize_clean(root)`, holds **strong** references:
   - `store::install(&StateDir, Arc<dyn Store>)` is called once by the binary's `open_store` (step 8).
   - `StateDir::store(&self) -> Result<Arc<dyn Store>, StoreError>` returns the installed store. If none is installed, it lazily opens a local `SqliteStore` and installs it (so a process has one write connection per root), but only after `netfs::is_shared_mount(root)` says no; on a shared mount it returns `NetworkFilesystem` instead of ever opening the DB over the mount. A `#[cfg(any(test, feature = "test-support"))] store::uninstall(&StateDir)` lets tests drop their tempdir store. This lazy path serves tests and the ~16 `StateDir::resolve()`/`from_path` sites that run before or without `open_store`.
   - The open (migrations and the sweep) runs outside the registry lock: lookup under the lock, open outside it, then re-check under the lock and keep whichever store got there first. `store::local(&StateDir)` (for `storage serve` and the local mode of `open_store`) shares the same path, so it refuses a shared mount too.
   - The unused `RootResource` registry (`resources.rs`) is not used: it holds `Weak` entries and needs `T: Default`.
2. **Loading** (`sessions.rs`): split `load_jsonl(&[u8])` (:1022) into a record-iterator core `load_records(impl Iterator<Item = Result<&str>>)` used by both `load_jsonl` (import/export/tests) and `load_session_at` (now `store.load_all(id)`). Keep the "bad line before header is skipped, after header is a hard error" rule (:1161-1169).
3. **Publishing and appending** (`makima-agent/src/session/writer.rs`):
   - This is a rewrite of `writer.rs` around `Store`, not an edit: the `SessionIo` seam (:38-80), the file-path keyed `WRITERS` registry (:34), `open_log`, `write_atomic` and its rollback, and `candidate_seq` rollback (:598-650) all go. Keep the actor shape, `Receipt`/`AppendAck`, `Payload` batching, retry/backoff/stall logic and public `append*`/`close`/`delete`/`forget`/`evict` API. Registry keyed by (canonical root, session id). `next_seq` and `next_ord` come from `journal_head`.
   - Ordering and blocking: the actor processes one batch at a time and awaits `smol::unblock(move || store.append(..))` before taking the next, so appends stay ordered and the executor never blocks.
   - Retries reuse the exact encoded batch: a batch is encoded once (seq stamped) together with its `base_ord`, and the same `Vec<RecordIn>` is re-sent until acked, so the idempotent check sees identical bytes. `seq` and `ord` only advance on ack.
   - `initialize_session_log` (sessions.rs:473) becomes `publish_session` (new session) or a no-op when `journal_head` exists; `migrate_before_append` is only used by the importer.
   - `write_atomic`/rollback (:811-846) is replaced by one `store.append(lease, id, base_ord, records)`; a transaction is already atomic. Groups, forks, recovery and agent revisions keep their current atomic batching (`Payload` :129) and become single `append` calls.
   - Retry policy, as today: plain appends retry every error forever with backoff capped at `MAX_BACKOFF` (10 s), records stay queued in memory, `flag_stall` (:758) still warns. `Disconnected`, `Timeout` and `Busy` (`SQLITE_BUSY`) count as unreachable: they never count toward the 5-attempt limit of initialization (`MAX_INITIALIZE_ATTEMPTS`), and a reconnect cuts the backoff short; a close cuts it short at once, so deleting a session never waits it out. Any other error fails an atomic batch at once, after reading back the records at its place in the journal (`base_ord..base_ord + len`): identical payloads mean the batch committed despite the error and it acks with the current head; otherwise it fails and the writer takes the current head, so a foreign append that moved it does not leave the next batch to hit `AppendConflict`. While the journal cannot be read either, the atomic batch retries up to 5 times, then fails as "outcome unknown" and the writer reads the head again before it encodes the next batch. `LeaseLost` and `AppendConflict` are terminal. Because appends are idempotent, a retry after an unknown outcome is safe.
   - Deleted session: an append that finds the session gone (`NotFound`), or a head read that finds no journal, is final. The writer drops what it holds, queued or still to come, reports "the session was deleted; dropped N unsaved records" and retries nothing.
   - Size: a plain batch, even one large append, goes to the store in chunks of at most `WRITE_BATCH_BYTES`; an atomic batch stays one call, and one the store refuses as `TooLarge` fails alone instead of stopping the writer.
   - Lease release: releasing a lease only evicts its writer from the registry; only session deletion (`forget`) closes a writer and discards what it holds. A `settle` request answers once every record queued before it is saved, or the writer gave up, and is never answered early by a failed write still being retried.
   - Test seam: `with_factory` (:245) / `test_util::with_io` (makima-agent/src/test_util/mod.rs:30) become `with_store(Arc<dyn Store>)`; port `gate_io.rs` to a `GateStore` test double that wraps `SqliteStore` and can block, fail or disconnect on demand via channels.
4. **Leases** (`session_lock.rs`): keep the public shapes (`ClaimedSessionLock`, `SessionPublicationGuard`, `LockHeartbeat::spawn`, `LockBeat`, `claim`, `open_elsewhere`, `resume_block`, `OPEN_ELSEWHERE_MSG`, `HEARTBEAT_INTERVAL`, `STALE_AFTER`) and reimplement them on the store: `ClaimedSessionLock` holds `Arc<dyn Store>` + `LeaseToken`; `heartbeat()` calls `store.heartbeat`; `SessionPublicationGuard::publish(f)` is replaced by passing the lease token into store calls (`append`, `plugin_state_*`); `directory_for` (:218) is removed with the plugin-state files. Delete `lock_path`, owner files and fs2 use from this module. Update the call sites listed in the research map: `makima-agent/src/session/{mod.rs:98, recovery.rs:107-222, open.rs:141-424}`, `makima-ui/src/event_loop/{lock.rs, lifecycle.rs:621, deletion.rs:105-121, runtime.rs:139-244}`, `makima-ui/src/event_loop.rs:598`, `src/sdk_mode/mod.rs:1345`.
5. **Listing and latest**: `Session::list/list_in/list_all/list_all_in` (:3019-3039) call `store.list`; `latest/latest_in` (:3041-3069) call `store.latest`. Delete `scan_headers`, `scan_jsonl_header`, `ScanCache*`, `load_scan_cache`, `TAIL_BUF`, `CWD_INDEX_FILE`, `load_cwd_index`, `update_cwd_index`, `remove_from_cwd_index`. `SessionSummary` (:281) keeps its fields and serialization, so `makima sessions --json` (`src/cmd/subcmd.rs:360`), `makima.session.list` (`makima-lua/src/api/session.rs:101-125`) and `plugins/sessions/init.lua` are unchanged.
6. **Delete**: `Session::delete`/`delete_from` (:3071-3133) and `writer::delete/forget/evict` (writer.rs:874-895) call `store.delete_session`.
7. **Debug-only `save`/`save_to`** (:2989-3004): rewrite to `publish_session` on a test store so existing fixture tests keep working.
8. **Startup** (binary): add `src/storage_setup.rs` with `pub fn open_store(selection: StorageServer, state_dir: &StateDir, report: &mut dyn Write) -> Result<StoreSetup>` (`StoreSetup` carries the store and the startup warnings) called once from each entry point that resolves `StateDir` today (`src/cmd/tui.rs:327`, `src/cmd/acp.rs:25`, `src/sdk_mode/mod.rs:874`, `src/print.rs:453`, `src/cmd/mod.rs:147-213`, `src/update.rs` if it touches storage). Local mode: open `SqliteStore`, run `import_legacy` printing `import_report_lines` to **stderr** (ACP/SDK stdout is protocol), then `install_store`. Skipped sessions also become a TUI startup warning (`startup_warnings`, `src/cmd/tui.rs:318`). In the TUI, the import runs before the alternate screen is entered.
9. Delete dead code in this commit, with its tests, so clippy `dead_code` and `machete` stay green: `scan_headers`, `scan_jsonl_header`, `ScanCache*`, `TAIL_BUF`, the cwd index functions, `lock_path`/owner-file/mtime code in `session_lock.rs` (keep only the store-backed types listed in step 4), `SessionIo` and `gate_io.rs`, `publish_once` and `initialize_empty_log` if unused, `fs2` from `makima-storage` if `lock.rs` no longer needs it there (it does for auth, so likely kept).
10. **Blocking call-site audit**: wrap every `Store`-backed call that runs on an async executor or the UI loop in `smol::unblock`: `makima-ui/src/event_loop/{lock.rs, lifecycle.rs:555-623, deletion.rs:105-121, runtime.rs:139-244, startup.rs:62}`, `makima-ui/src/event_loop.rs:598` (heartbeat tick), `makima-ui/src/app/{mod.rs:576,696,1068, session_state.rs:246,531}`, `makima-ui/src/theme.rs:277-287`, `makima-ui/src/trust_card.rs:214`, `makima-agent/src/session/{open.rs, recovery.rs, defaults.rs}`, `makima-lua/src/api/session.rs:370-467` and `tool_lifecycle.rs` (plugin state). The UI shows `Disconnected` errors from these calls as a flash message (`StatusBar::flash`, status_bar.rs:115) such as `"storage disconnected: could not load sessions"`, and keeps running.

### Phase 3: Other machine state

1. Tables (in migration 1):

   ```sql
   CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;   -- JSON values
   CREATE TABLE recent_models (model TEXT PRIMARY KEY, used_at_ms INTEGER NOT NULL) STRICT;
   CREATE TABLE input_history (id INTEGER PRIMARY KEY, entry TEXT NOT NULL, created_at_ms INTEGER NOT NULL) STRICT;
   CREATE TABLE trusted_folders (path TEXT PRIMARY KEY, decision TEXT NOT NULL, files TEXT NOT NULL) STRICT; -- mirrors trusted-folders.json v2 {folders:[{path,files}], rejected}
   CREATE TABLE plugin_state (session_id TEXT NOT NULL, plugin TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
                              PRIMARY KEY (session_id, plugin, key)) STRICT;
   ```

   `settings` keys (consts in `store/sqlite/state.rs`): `model`, `prefs`, `theme`, `model_tiers`. Map `trusted_folders` columns from the exact v2 structs in `trusted_folders.rs:135-151`; if the struct has more fields than listed here, add columns rather than JSON-stuffing them.
2. Rewrite each module's body on the store, keeping public signatures where callers exist:
   - `model.rs`: `persist_model/read_model` → `settings.model`; `push_recent/read_recents` → `recent_models` upsert + trim to `MAX_RECENTS` (:15) in one transaction.
   - `sessions.rs` `read_prefs/write_prefs` (:324-335) → `settings.prefs`.
   - `defaults.rs`: keep `DefaultsStore`'s API; replace the `defaults.lock` file lock and mtime-stamp change detection (:1-9, :30-31, :113) with read-through `settings` reads and immediate-transaction read-modify-write.
   - `theme.rs` → `settings.theme`.
   - `makima-agent/src/model_tiers.rs` (`load` :14, `write_overrides` :58) → `settings.model_tiers` via `StateDir::store()`.
   - `input_history.rs`: `push(entry)` inserts one row and trims to `input_history_size` in the same transaction (Q32); `load` reads the newest N. Update the UI site `makima-ui/src/app/mod.rs:576` and `components/input.rs:14` from whole-list save to per-entry push.
   - `trusted_folders.rs`: keep `TrustedFolders` methods (`list` :318, add/reject/remove/`cover_written_file`); each mutation becomes one immediate transaction; drop `mutation_lock`/`trusted-folders.lock`.
   - `plugin_session.rs`: `PluginSession` record read/write (`MAX_RECORD_BYTES` 32 KiB and the `[A-Za-z0-9._-]{1,128}` name rule kept) → `plugin_state_get/put/delete(lease, session_id, plugin, key)`, fenced by the lease like `append`. Callers: `makima-ui/src/event_loop/runtime.rs:210`, `makima-agent/src/manager/{tools.rs:10-34, mod.rs:73,446}`, `makima-lua/src/api/agent/handles/tool_lifecycle.rs`.
3. Importer step (end of `import_legacy`): import `model`, `prefs.json`, `theme`, `model-tiers` (both the JSON and the legacy text format, reuse the existing parsers), `recent-models`, `input_history.json`, `trusted-folders.json` (v2 only, same `RESET_HINT` behavior on bad files); each file imports in one durable `write_state` transaction that also stores the SHA-256 of its content (setting `state_file_imported:<name>`), then moves to `archive/state/<name>`; when the move fails the file stays, startup warns that it was migrated but not archived, and the next start skips the import of an unchanged file (same hash) and only retries the move, so a newer decision (a revoked trust, a changed model) is never overwritten; a changed file (an older makima wrote it) imports again; `model` and `prefs.json` are read, imported and moved under `defaults.lock`, `trusted-folders.json` under `trusted-folders.lock`, as older makimas write them, and for the files they write without a lock the archived copy is compared with what was imported and imported again when an older makima rewrote it in between; `input_history.json` only adds the entries past its longest overlap with the last imported list (kept in the `input_history_imported` setting) and, before the first import only, past what the stored history already ends with, so an older makima still rewriting the file never duplicates history and a prompt sequence the user repeated is kept; delete (only when a non-blocking `try_lock` succeeds, so an older makima still holding one keeps it) `defaults.lock`, `trusted-folders.lock`. A file that fails to parse is left in place, reported, and the table keeps its defaults.
4. Unchanged and documented as files: `auth/` (+ `lock_tokens`), `plans/`, `offload/`, `lock.rs` (still used by `auth.rs`).

### Phase 4: Remote store and `makima storage serve`

Crate `makima-store-remote` (deps: `makima-storage`, `async-tungstenite`, `smol`, `futures-lite`, `serde`, `serde_json`, `thiserror`, `tracing`, `getrandom`):

```
src/
  protocol.rs  PROTOCOL_VERSION, Hello, Request (serde tag = "method"), Response, error codes
  server.rs    serve(store: Arc<SqliteStore>, listener) + per-connection lease tracking
  client.rs    RemoteStore: impl Store
  discovery.rs storage-server.json read/write
```

1. **Protocol** (`protocol.rs`): JSON-RPC 2.0 over WebSocket text frames at path `/v1/store`. First frame must be `{"jsonrpc":"2.0","id":0,"method":"hello","params":{"token","protocol_version","makima_version"}}`. The token is 256 random bits (hex), generated fresh on every `storage serve` start; comparison checks the length first, then a constant-time xor fold. Bad token → error `UNAUTHORIZED` and close. `protocol_version` mismatch → error with message `"storage server runs makima {server} (protocol {a}), this makima is {client} (protocol {b}); update one of them"` and close. Then one `Request` variant per `Store` method (method names `session.list`, `session.append`, `lease.claim`, `state.settings_get`, ...), params/results are the trait's serde types, errors are `StoreError` mapped to `{code, message, data}`. Max message size 64 MiB (`MAX_MESSAGE_BYTES`). `PROTOCOL_VERSION` starts at 1 and is independent of `user_version` (Q40).
2. **Server** (`server.rs`):
   - Accept loop on `smol::net::TcpListener`, `async_tungstenite::accept_hdr_async` rejecting paths other than `/v1/store`.
   - Each request runs the `SqliteStore` call on `smol::unblock`, at most `MAX_CALLS` (16) per connection at once: past that the connection's frames wait in the socket. The read loop polls stop, overflow, an absolute hello deadline (`HELLO_TIMEOUT`, 10 s) and the ping before frames, so a peer that keeps frames coming cannot starve them.
   - The server stamps all lease times with its own clock (one clock, no host/VM skew).
   - Tracks the lease tokens each connection claimed and releases them when the connection closes (Q37). A lease with a new token moves to whichever connection claimed it; one with the same token (a client that reconnected) never moves back to an older connection, whose beats for it are answered `Held` without touching the store. A `Lost` beat or a release untracks only that very token.
   - Remote leases also follow the normal freshness rule: the client heartbeats over RPC every `HEARTBEAT_INTERVAL`, and a lease with no heartbeat for `STALE_AFTER` is stale even if the TCP connection looks open (suspended VM, half-open socket). The server sends a WebSocket ping every `PING_INTERVAL` (10 s) and drops a connection after two missed pongs.
   - Structured logs per connection (`peer`, `session_id`, `method`, `elapsed_ms`).
   - Hardening (`Limits`): at most `MAX_UNWELCOMED` (16) connections may be in the upgrade or waiting for hello at once, and a new one past that is closed at once (the frame limit cannot change mid-stream in async-tungstenite 0.35, so a smaller pre-hello frame limit is not possible; the cap bounds what peers without the token can make the server buffer); a `records` request's `limit_bytes` is clamped to `LOAD_PAGE_BYTES`, since the store builds a page whole before the reply cap could refuse it; a peer that has not finished the WebSocket upgrade within `HANDSHAKE_TIMEOUT` (10 s) is dropped; replies go through a bounded queue (`OUTBOUND_QUEUE` = 256), and a client that lets it fill is dropped as not reading (queued replies get `DRAIN_GRACE` to flush, then its leases are released); a reply larger than `MAX_MESSAGE_BYTES` is replaced by a `StoreError::TooLarge` error reply for the same id; a request that does not parse gets its `INVALID_REQUEST` error under its id when the id can still be read. A client receiving an error with `id: null` fails every call in flight with `Protocol` instead of letting them time out.
   - `StoreError::TooLarge { bytes, limit }` is what the client returns for a request over the frame limit too; the writer treats it as terminal (retrying cannot make it fit).
3. **`makima storage serve [--listen <addr>] [--advertise <ws-url>]`** (`src/cli.rs` new `Storage { action: StorageAction }` next to `Trust` :309; handler in `src/cmd/subcmd.rs`):
   - Local mode only: refuses on a shared mount, since serving from a network FS defeats the point.
   - Opens `SqliteStore` and runs `import_legacy` in the foreground, printing progress (Q38).
   - Takes `lock::Lock` on `<state>/storage-server.lock` and refuses a second instance with a message naming the running pid/url.
   - Binds `--listen` (default `127.0.0.1:7744`, const `DEFAULT_LISTEN`).
   - Writes `<state>/storage-server.json` `{url, token, protocol_version, pid, host_id}` with `atomic_write_owner_only` (lib.rs:123). `host_id` is `{hostname, boot_id}`: `boot_id` is `/proc/sys/kernel/random/boot_id` on Linux, `kern.bootsessionuuid` on macOS, and the boot time (now minus `GetTickCount64`, rounded to the minute) on Windows. `url` = `--advertise`, else `ws://<listen>/v1/store`; refuses an unspecified listen address (`0.0.0.0`/`::`) without `--advertise`.
   - Serves until SIGINT/SIGTERM (Ctrl-C on Windows), then removes the json file and exits 0. The file is removed as well when anything after writing it fails, so it never names a server that is not running.
4. **Client** (`client.rs`): `RemoteStore::connect(url, token) -> Result<Self>` performs the handshake synchronously (startup failure is a hard error with the server URL and `storage-server.json` path in the message). Internally:
   - Owns a background thread running a smol executor with the socket. Trait calls send `(Request, oneshot)` over a channel and block on the reply; the threading rule (Phase 1 step 4) and the call-site audit (Phase 2 step 10) keep callers off executor and UI threads.
   - Every frame the client writes (requests, pings) must go out within `SEND_TIMEOUT` (= `REMOTE_CALL_TIMEOUT`); a server that stops reading without closing the socket is a socket loss, so the reconnect and the `storage disconnected` status run as for a closed one. Dropping the store closes the call channel, bounds the close handshake by `CLOSE_TIMEOUT`, and waits at most `SHUTDOWN_TIMEOUT` for the thread before leaving it to end on its own. Tests: `server_that_stops_reading_is_a_lost_connection`, `dropping_the_store_during_a_stalled_write_returns`.
   - On socket loss:
     - status becomes `Disconnected { since }` and `subscribe_status` listeners are notified;
     - in-flight and new calls fail with `StoreError::Disconnected`, which the writer retries forever (Phase 2 step 3);
     - it reconnects with exponential backoff (100 ms → 10 s cap, forever), reading `storage-server.json` again before every attempt (`RemoteStore::connect_with` takes a `Rediscover` callback; an explicit `ws://` url and a `MAKIMA_STORAGE_TOKEN` token stay), so a rotated token or a moved server is picked up;
     - a hello the server refuses (wrong token, protocol mismatch) is logged at error level once per reason and kept as `Store::refusal()` while the status stays `Disconnected` (an attempt that fails for any other reason, such as the server being gone, clears it); it keeps retrying, so fixing the server is enough. Calls still fail with `Disconnected`, so writers keep their queued appends;
     - `release` forgets the lease before sending, so a release that fails while disconnected is not re-claimed;
     - after re-handshake it re-claims every lease it held with `claim(session_id, pid, Some(previous_token))`, which keeps the same token so the writer's queued appends stay valid; `None` (a fresh foreign row) → those sessions get `LeaseLost`, surfaced exactly like a local lost lease; a claim the server refuses fails the reconnect, which is retried, and a lease released while its claim was in flight is released again;
     - then status flips to `Connected`.
5. **Selection** (`src/storage_setup.rs`, Phase 2 step 8): precedence `--storage-server` flag (global flag on `Cli`) > `MAKIMA_STORAGE_SERVER` > `auto`. Store selection runs before config loading and project trust (`src/cmd/mod.rs:66-82`, `makima-config/src/project.rs:360-370`), so it cannot depend on `init.lua`. It is resolved only by the commands that open the store, so an invalid `MAKIMA_STORAGE_SERVER` cannot break `update`, `rollback`, `prompt`, `index` or `models`.
   - Discovery file classification (`discovery.rs`, pure `fn classify(file: &DiscoveryFile, ours: &HostId, lock: ServerLock) -> Discovery`, `ServerLock` = `Held | Free | Unknown`):
     - different `hostname` → `Foreign`: another machine (a VM) wrote it, or we are the VM and the host wrote it. Connect; failure is a hard error naming the file and URL, telling the user to start the server again or, if no host serves the state dir anymore, to delete that file.
     - same `hostname`, `storage-server.lock` held → `Local` whatever the `boot_id` (our own server is running; this host opens the DB locally alongside it). A held lock is authoritative: the Windows boot id comes from uptime, which may drift across sleep.
     - same `hostname`, lock free → `Stale` (crashed server or previous boot).
     - same `hostname`, lock `Unknown` (shared mount, or the probe failed): `boot_id` decides, same → `Local`, different → `Stale`.
     - `Stale` files are ignored and removed when the lock can be taken. The lock probe is only trusted when the state dir is on a local filesystem; on a shared mount it is never consulted.
   - `auto`: remote via `storage-server.json` (token from the file, or `MAKIMA_STORAGE_TOKEN` when the file is unreadable, e.g. uid mismatch on the mount) when `netfs::is_shared_mount(state_dir)` is true or the discovery file classifies as `Foreign` (which also catches mounts the fstype list misses). Else local. A VM must have a hostname different from the host's (documented).
   - `ws://...`: remote; token from `MAKIMA_STORAGE_TOKEN` or the json file.
   - `off`: local, but `NetworkFilesystem` error on a shared mount. Message const: `"state dir {path} is on a shared mount ({fstype}); run `makima storage serve` on the host, or set MAKIMA_STATE_DIR to a local directory"`.
   - Remote mode never runs the importer. If `sessions/*.jsonl` exist it adds a startup warning: `"{n} sessions are not migrated yet; they will be migrated when makima runs on the host"`.
   - `off` also refuses when the discovery file classifies as `Foreign`.
   - The flag value parses as `StorageServer::{Auto, Off, Url}` (clap `value_parser`, `ws://` only); invalid values fail argument parsing with a clear message. A url without a path (`ws://host:port` or `ws://host:port/`) gets `/v1/store`; any other path is refused naming the url the server serves. `--advertise` parses the same way.
   - `auto` with an unreadable `storage-server.json` on a mount that looks local (a bind mount, a shared filesystem the fstype list misses) opens the local store with a startup warning naming the file, never silently.
   - Every command that reads stored state, even only through the shared state dir (`index`, `models` and `prompt` read trusted folders and saved models), selects the store first.
6. **Shared-mount detection** (`store/netfs.rs`):
   - Linux: parse `/proc/self/mountinfo` (pure `fn fstype_for(path, mountinfo: &str) -> Option<&str>`, longest mount-point prefix of the canonical state dir).
   - macOS: `rustix::fs::statfs` `f_fstypename`.
   - Windows: `GetDriveTypeW(root) == DRIVE_REMOTE` (`windows-sys`), reported as the fstype `remote`, which `SHARED_FSTYPES` lists.
   - Shared set (const slice): `nfs`, `nfs4`, `cifs`, `smb3`, `smbfs`, `9p`, `virtiofs`, `ceph`, `afs`, `fuse.sshfs`, `webdav`, `afpfs`, `vboxsf`, `vmhgfs`, `fuse.vmhgfs-fuse`, `prl_fs`, `fuse.grpcfuse`, `fakeowner` (VM shared folders and Docker Desktop host mounts).
   - An unreadable `/proc/self/mountinfo` (sandboxes, some containers), or a failed `statfs` on macOS, counts as local instead of failing every store open, and is a startup warning (`UNKNOWN_MOUNT_WARNING` with the reason; `storage serve` prints it too). `storage serve` starts logging with the default storage config.
7. **UI status** (`makima-ui/src/components/status_bar.rs`): add `storage: StoreStatus` to `StatusBarContext` (:53). When `Disconnected`, render a theme-error segment `"storage disconnected"` (const) with elapsed time, followed by `: <reason>` when the store reports a `refusal()` (rotated token, protocol mismatch); the status watcher posts status and refusal together. The event loop subscribes to `store.subscribe_status()` and marks the status bar dirty on change. Headless/ACP/SDK log a warning on transitions.
8. **`makima storage export <id>`**: stream `store.records` pages to stdout as JSONL (one payload per line, header first). The output must load with `load_jsonl`.
9. **Who touches what on a VM**: `auth/`, `plans/`, `offload/` remain plain files that a VM makima reads and writes directly on the shared mount, exactly as today; only `makima.db` is off limits. The host makima opening `makima.db` locally while `storage serve` runs is fine (same kernel, WAL).
10. **`makima storage prune-archive [--yes]`**: print the total size of `<state>/sessions/archive/` and `archive/state/`, ask for confirmation unless `--yes`, delete both. Works in local mode only (remote: error telling the user to run it on the host).

### Phase 5: Docs and repo notes

See Documentation Strategy. Regenerate with `MIRROR=sqlite .ssh/safe-run.sh remote just gen-docs` and rsync `site/docs/content/` back.

### Validation loop (every phase)

- Locally: `just fmt`, `just fmt-check` only (no local builds, AGENTS.local.md).
- Remote targeted: `MIRROR=sqlite .ssh/safe-run.sh remote cargo nextest run -p makima-storage` (then `-p makima-agent`, `-p makima-store-remote`, `-p makima-ui` as touched).
- Per commit: `.ssh/remote-ci.sh` (`just ci`: fmt-check, clippy `-D warnings`, pylint, nextest, machete) plus `just gen-docs-check` on Phase 5.
- After pushing: `gh pr checks` for Windows/macOS/Nix (`--locked`), per the ci_checks memory. `rusqlite` bundled and the tungstenite stack must build on `x86_64-pc-windows-msvc` and musl targets.

## Acceptance Criteria

- **AC.1** A fresh state dir gets `makima.db` with `journal_mode=wal`, `auto_vacuum=2` (incremental), `user_version` equal to `MIGRATIONS.len()`, and every table `STRICT`; each connection reports `foreign_keys=1`, `busy_timeout=5000` and `synchronous=1` (NORMAL), and the writer and heartbeat connections `wal_autocheckpoint=0`.
- **AC.2** A DB at `user_version = m < n` is migrated through `m+1..=n` in one transaction; a DB with `user_version > n` is refused with `StoreError::SchemaTooNew` and the exact update message, without modifying the file.
- **AC.3** `Session::list/list_in/list_all/list_all_in/latest/latest_in` return the same `SessionSummary` values (title normalization, message_count rules including `meta` override and `input.messages`, `updated_at` ordering, cwd matching with symlink aliases, `open_elsewhere`) as the pre-change implementation, and no `.jsonl`, `scan_cache.json` or `cwd_latest.json` is read or written.
- **AC.4** A session written through the agent writer (messages, groups, forks, compactions, state and agent revisions, outputs, usage, meta) and loaded back from the store yields the same `Session` as loading the equivalent JSONL with `load_jsonl`.
- **AC.5** Re-sending an append with the same `base_ord` and identical records returns the original ack and writes nothing; the same `base_ord` with different records returns `AppendConflict` and writes nothing.
- **AC.6** Leases: a second claimer gets `None` while the lease is fresh, takes it once stale (injected clock), and the original holder's next append fails with `LeaseLost` and writes nothing; `heartbeat` returns `Held`/`Claimed`/`Lost` in the same situations as today; `list` reports `open_elsewhere` only for fresh foreign leases.
- **AC.7** Deleting a session removes its `sessions`, `records`, `session_leases`, `plugin_state` rows and its `offload/<id>` and `archive/<id>` dirs, reduces `page_count` after incremental vacuum, and is refused with `OpenElsewhere` while another fresh lease exists.
- **AC.8** Importing a state dir with v2, v3 and v4 logs (including a torn tail, a log with `features`, a corrupt log and a session with a fresh legacy lock) imports the valid ones verbatim with every stored payload byte-identical to its source line, moves each to `archive/<id>/v{v}.jsonl`, upgrades v2/v3 sessions to v4 inside the DB on their first open for append (`rewrite_legacy`, once), leaves failed and locked ones in place, reports counts, imports the locked one on the next run after its lock goes stale, and is idempotent when re-run after a crash between commit and file move.
- **AC.9** The import report renders the start, progress and summary lines exactly as the message consts define; TUI/ACP/SDK print them to stderr; skipped sessions produce a startup warning.
- **AC.10** Settings (`model`, `prefs`, `theme`, `model_tiers`), recent models (trimmed to `MAX_RECENTS`), input history (trimmed to `input_history_size`), trusted folders and plugin state round-trip through the store; legacy files are imported and moved to `archive/state/`; two independent store handles pushing input history concurrently keep both entries.
- **AC.11** `makima storage export <id>` prints JSONL that `load_jsonl` loads into the same `Session` as `Session::load`.
- **AC.12** `makima storage prune-archive --yes` deletes `sessions/archive/` (including `archive/state/`) and reports the freed size; without `--yes` and with a "no" answer nothing is deleted.
- **AC.13** Shared-mount detection classifies mountinfo fixtures (`virtiofs`, `9p`, `nfs4`, `cifs`, `vboxsf`, `fuse.vmhgfs-fuse`, `prl_fs`, `fakeowner`, `ext4`, `btrfs`, nested mounts) correctly; an unreadable mountinfo counts as local; `off` on a shared mount (or with a `Foreign` discovery file) fails with the `NetworkFilesystem` message; `auto` selects remote on a shared mount or a `Foreign` discovery file; precedence flag > env > auto holds; `StateDir::store()` never opens the DB lazily on a shared mount.
- **AC.14** The full `Store` contract suite (AC.3-AC.7 and AC.10 behaviors; migrations in AC.2 are local-only) passes against both `SqliteStore` and `RemoteStore` connected to an in-process server on `127.0.0.1:0`, with every call issued from inside a `smol` executor through `smol::unblock`.
- **AC.15** A client with a wrong token is rejected with `UNAUTHORIZED`; a client with a different `protocol_version` gets the mismatch message naming both versions; neither can call any other method.
- **AC.16** When a client connection drops, the server releases that connection's leases immediately; the client reconnects, re-claims its leases with the same token, and its queued appends are committed exactly once; if another client took the lease meanwhile, the session reports `LeaseLost`; a connection that stops heartbeating without closing loses its lease after `STALE_AFTER`.
- **AC.17** While the remote store is disconnected, the writer keeps the appends queued and retries past the 5-attempt limit, and the TUI status bar renders `storage disconnected`; after reconnect the indicator disappears and the appends are durable.
- **AC.18** `makima storage serve` imports before listening, writes `storage-server.json` (mode 0600 on Unix) with url/token/protocol_version/pid/host_id, refuses a second instance on the same state dir, refuses `0.0.0.0` without `--advertise`, and removes the json file on clean shutdown.
- **AC.19** Architecture tests: only `makima-storage` depends on `rusqlite`, only `makima-store-remote` on the WebSocket crates, and only `makima-storage/src/` names `makima.db` or `rusqlite::`.
- **AC.20** After a full TUI-less session lifecycle (create, append, fork, list, delete) on a fresh state dir, `sessions/` contains no `.jsonl`, `.lock`, `.lock.owner`, `scan_cache.json` or `cwd_latest.json`.
- **AC.21** `just ci` passes on the build box for every commit, `just gen-docs-check` passes, and GitHub CI (Linux, Windows, macOS, Nix `--locked`) is green, macOS runner timeouts excepted.
- **AC.22** The storage docs page exists and covers data location, one-way import, `prune-archive`, `export`, and the VM `storage serve` guide; the generated CLI page lists `--storage-server` and the `storage` subcommands.
- **AC.23** No write transaction exceeds one chunk: while a session larger than `WRITE_CHUNK_BYTES` is imported or deleted, a heartbeat from another connection commits between chunks and the lease stays `Held`; a heartbeat that hits `SQLITE_BUSY` reports `Held`. Two processes importing the same state dir at once import each session exactly once, and an open-time sweep never touches rows owned by a running import or a recent delete.
- **AC.24** An append whose commit landed before its lease was taken over acks on retry (already durable) instead of returning `LeaseLost`; a gap or a partial overlap returns `AppendConflict`; `next_seq` after any sequence of appends equals the highest JSON `seq` + 1; `claim` with a previous token keeps it when the row is absent, stale or already ours, and returns `None` on a fresh foreign row; `importing` and `deleting` sessions are invisible to `list`, `records`, `claim` and `append`.
- **AC.25** A `storage-server.json` left behind by a crashed server or a previous boot of the same host does not change the host's mode (local), and is removed once its lock is free; a file from another hostname makes a makima connect to the server, and an unreachable server is a hard error naming the file and URL.
- **AC.26** Every connection runs `synchronous=NORMAL`; writer and heartbeat connections have `wal_autocheckpoint=0`; a commit (heartbeats included) is followed by a background `PASSIVE` checkpoint within `CHECKPOINT_DELAY`, a checkpoint that could not backfill every frame (another process's reader still needs older pages) is retried after the next delay, a store without commits runs none, bulk import pauses the checkpointer and dropping its guard resumes it; the import batch barrier, the final session-delete commit and the state-file import commit are FULL commits made before any file moves.
- **AC.27** A v2 or v3 log with `queued` records loads, and on its first open for append its queued messages become held root queue items in order, exactly once, with the input draft unchanged; with continuation off, unstarted queued turns stay held on their own agent (root and subagents) while started ones keep their interrupted or failed result; a failed journal write at submit rejects the submit with nothing queued; restored queued turns appear in the queue panel; a killed session with 2 queued root prompts and a `task_send` to a busy child delivers everything exactly once, in order, after reopening.
## Test Strategy

Conventions: `#[test_case]` with snake_case names, tests in-file under `#[cfg(test)]` or the existing `tests.rs` modules, message consts shared between code and asserts, no sleeps (injected `Clock`, channels and gates), tempdir state roots via `paths::init_shared_for_test`/`StateDir::from_path`.

| AC | Layer | Tests (location) |
|---|---|---|
| AC.1 | unit | `fresh_db_has_expected_pragmas_and_schema`, `connection_pragmas` (test_case over write/read/heartbeat connections, asserting `synchronous` 1 everywhere and `wal_autocheckpoint` 0 on writer and heartbeat), plus the checkpointer tests listed under AC.26 (`store/sqlite/connection.rs`) |
| AC.2 | unit | `migrates_from_every_prior_version` (test_case per m), `refuses_newer_schema_without_writing` (`migrations.rs`) |
| AC.3 | unit + ported | `summary_fold_matches_scan_rules` (test_case table moved from the scan tests, `summary.rs`); ported `sessions/tests.rs` listing tests (`list_filters_by_cwd`, `list_all_in_returns_every_cwd_with_directory`, `list_in_flags_open_elsewhere`, message-count tests around :2182-:2380); new `list_matches_symlinked_cwd`, `latest_in_without_cwd_index`, `listing_ignores_stray_jsonl_and_scan_cache` (plants a poisoned `scan_cache.json`, `cwd_latest.json` and a stray `.jsonl`, asserts the listing ignores them and the files are untouched) |
| AC.4 | integration (storage+agent) | `journal_round_trip_all_record_kinds` (makima-agent writer tests with a real `SqliteStore`: writes the same records through the writer and as a JSONL fixture, asserts `Session::load` equals `load_jsonl`); ported fork/compaction replay tests |
| AC.5 | contract | `append_retry_is_idempotent`, `append_conflict_is_rejected` |
| AC.6 | contract | `lease_claim_blocks_second_owner`, `stale_lease_is_stolen`, `append_after_steal_is_lease_lost`, `heartbeat_states` (test_case Held/Claimed/Lost), `list_reports_open_elsewhere_only_for_fresh_foreign` |
| AC.7 | contract | `delete_cascades_rows_and_files`, `delete_shrinks_file_after_incremental_vacuum`, `delete_refuses_open_elsewhere` |
| AC.8 | integration (filesystem fixtures) | `import_v2_v3_v4_logs` (test_case), `import_removes_legacy_lock_files` (runs on Windows CI too), `import_cuts_torn_tail`, `import_leaves_corrupt_and_feature_logs`, `import_skips_fresh_legacy_lock_then_imports_later`, `import_is_idempotent_after_crash_before_move`, `import_verification_mismatch_rolls_back` (store double returning altered payload) |
| AC.9 | unit + integration | `import_report_lines` (test_case per summary shape); `open_store_reports_to_sink` (`src/storage_setup.rs`: `open_store` takes the report sink as `&mut dyn Write`, every entry point passes stderr; test asserts the lines land in the sink and none on a stdout buffer); `tui_startup_warns_about_skipped_sessions` (event_loop startup test, `makima-ui/src/event_loop/tests/`); `remote_mode_warns_pending_jsonl` |
| AC.10 | contract + integration | `settings_round_trip` (test_case per key), `recent_models_trimmed`, `input_history_trimmed`, `input_history_concurrent_pushes_keep_both` (two `SqliteStore` handles on one file), `trusted_folders_round_trip`, `plugin_state_fenced_by_lease`, `import_state_files_and_archive`, `a_state_file_whose_move_failed_is_not_imported_again`, `a_state_file_changed_after_a_failed_move_is_imported_again`, `input_history_already_in_the_store_is_not_imported_twice` |
| AC.11 | integration (binary) | `export_round_trips_through_load_jsonl` (`src/cmd/subcmd.rs` tests calling the handler with a buffer) |
| AC.12 | integration | `prune_archive_with_yes_deletes`, `prune_archive_declined_keeps_files` (injected confirmation reader) |
| AC.13 | unit | `fstype_for_mountinfo` (test_case fixtures), `shared_fstypes`, `unreadable_mountinfo_counts_as_local`, `select_store_precedence` (test_case flag/env/auto), `foreign_discovery_selects_remote`, `off_on_shared_mount_is_refused`, `lazy_store_refuses_shared_mount`, `lazy_store_is_cached_per_root`, `storage_server_flag_parses` (test_case auto/off/ws url/invalid) |
| AC.14 | contract over both impls | `store_contract` module in `makima-storage` exposing `pub fn run_contract(make: impl Fn() -> Arc<dyn Store>)` behind a `test-support` feature (dev-dependency only); invoked from `makima-storage` (SqliteStore) and `makima-store-remote/tests/contract.rs` (RemoteStore + in-process server) |
| AC.15 | integration | `rejects_bad_token`, `rejects_protocol_mismatch_with_both_versions`, `no_methods_before_hello` |
| AC.16 | integration | `disconnect_releases_leases`, `reconnect_reclaims_and_replays_once`, `reconnect_after_takeover_is_lease_lost` (server restart driven by test: drop server task, start a new one on the same listener address), `silent_connection_lease_goes_stale` (injected server clock), `heartbeat_timeout_is_missed_beat`, `writer_retries_remote_timeout` |
| AC.17 | integration + render | `plain_appends_retry_past_attempt_limit` (makima-agent with `GateStore` reporting `Disconnected`, `Busy`, `Sqlite` or `Io` N>5 times, then healthy); `status_bar_renders_storage_disconnected` (ratatui buffer test next to existing status_bar tests); `storage_status_transition_marks_dirty` (event loop test: status flips Disconnected → Connected via a `GateStore`, indicator appears then disappears) |
| AC.18 | integration | `serve_imports_then_writes_discovery_file`, `serve_refuses_second_instance`, `serve_refuses_unspecified_listen_without_advertise`, `serve_removes_discovery_file_on_shutdown` (serve fn with a shutdown channel instead of signals) |
| AC.19 | architecture | `only_makima_storage_depends_on_rusqlite`, `only_makima_store_remote_depends_on_websocket`, `makima_db_opened_only_by_storage` (`src/architecture_tests.rs`) |
| AC.20 | integration | `no_legacy_files_written` (makima-agent lifecycle on a tempdir), `claim_lock_creates_no_files` (`makima-ui/src/event_loop/lock.rs` tests) |
| AC.21 | CI | `.ssh/remote-ci.sh` per commit; `gh pr checks` |
| AC.22 | CI | `just gen-docs-check`; the hand-written page is checked by a human review of the rendered site |
| AC.23 | integration | `heartbeat_commits_between_import_chunks` and `heartbeat_commits_between_delete_chunks` (a test hook called between chunks runs a heartbeat on a second connection and asserts `Held`), `heartbeat_busy_reports_held` (holds an immediate txn on another connection), `import_two_processes_race` (two `SqliteStore` handles + threads with a barrier, each session imported once, all files archived), `sweep_skips_rows_owned_by_running_import` (import paused by the chunk hook while a second handle opens), `sweep_leaves_recent_delete_alone` and `sweep_finishes_abandoned_deleting_row` (injected clock), `open_sweeps_orphans_and_unfinished_phases` |
| AC.24 | contract (runs for both stores via AC.14), except `non_live_sessions_are_hidden` | `append_retry_after_takeover_acks`, `append_gap_is_conflict`, `append_partial_overlap_is_conflict`, `next_seq_tracks_highest_seq`, `claim_with_previous_keeps_token` (test_case absent/stale/ours/fresh foreign), `session_error_wraps_store_error`, `rewrite_legacy_upgrades_once`, `rewrite_legacy_rejects_stale_expectation`, `rewrite_legacy_is_idempotent`. `non_live_sessions_are_hidden` (test_case importing/deleting) runs against `SqliteStore` only: it sets the phase with direct DB writes the trait cannot express, and `RemoteStore` serves the same `SqliteStore` |
| AC.25 | unit + integration | `classify_discovery` (test_case: other hostname → Foreign, lock held → Local even on another boot, lock free → Stale, lock unknown → same boot Local / other boot Stale), `stale_discovery_file_is_ignored_and_removed`, `live_discovery_file_keeps_host_local` (same boot and drifted boot id), `foreign_discovery_unreachable_is_hard_error` |
| AC.26 | unit + integration + benchmark | checkpointer tests in `store/sqlite` (commit wakes a checkpoint, idle store never checkpoints, bulk import pauses and resumes it, `import_commit` and the durable delete/state-import commits use FULL, drop stops the thread); contention benchmark N = 1/5/10/30 on kotys |
| AC.27 | unit + integration | `legacy_queued_records_restore_as_held_root_input` (test_case v2_meta, v2_record, v3_record), the flipped v3 `queued` load test in `sessions/tests.rs`, continuation-off cases in `recovery/tests.rs`, failed-admission test in `actor/tests.rs`, queue-panel presentation test, `failed_child_turn_holds_only_user_input` (live hold), `sdk_held_legacy_queue_is_not_continuing` (held turns are not continuing), and the end-to-end `restart_crash.rs` test `queued_root_prompts_and_parent_send_run_once_in_order_after_crash` (root queue + child send, killed, reopened) |

Infrastructure built in this PR (it does not exist today): the injected `Clock` (today lock freshness calls `SystemTime::now()` directly, session_lock.rs:453/484/582), the `GateStore` test double (replaces `gate_io.rs`), and the shared `store_contract` suite. Each is exercised by the tests above. Gap: real VM-over-virtiofs behavior is not automatable here; it is covered by luna's manual smoke test (see Review Strategy) and the loopback integration tests.

## Review Strategy

- Plan review: a `general` subagent running the `plan_reviewer` prompt (`plugins/task/init.lua` `PLAN_REVIEWER_PROMPT` + `plugins/lib/makima/plan_spec.lua`) on `claude-agent/claude-sonnet-5-5`; findings fixed or rebutted, another pass on any critical/high.
- Implementation review per phase commit: run the `code-review` skill (repo guidance) on the branch after `just ci` passes; fix or rebut every finding; repeat until no critical findings remain. Focus areas: transaction boundaries (fence + append in one immediate txn), idempotency edge cases, importer data safety (nothing deleted, only moved), Windows path and file-locking behavior, reconnect/lease races.
- Manual smoke (luna, before merge): on a copy of the real state dir (4.1 GB live JSONL + 3.1 GB archive), run the TUI import, time it, compare `makima sessions --json` before/after, open the largest session (303 MB), then run `storage serve` on the host with one VM attached to the shared state dir, kill/restart the server mid-turn, and confirm the indicator and no lost turns.

## Documentation Strategy

- New hand-written `site/docs/content/storage/_index.md`, in the docs tone (warm, simple, no em-dashes) and Diátaxis shape: a concept section (one DB, what lives where, what stays files), the one-way upgrade and import story, `export` and `prune-archive`, and a guide "Running makima in VMs" (shared state dir, `makima storage serve --listen <bridge-ip>:7744`, `storage-server.json`, `MAKIMA_STORAGE_TOKEN`, trusted-network-only warning, what "storage disconnected" means, the VM must have its own hostname, a VM that fails with "server unreachable" after a host crash is fixed by starting `storage serve` again on the host (it rewrites the file), `auth/`/`plans/`/`offload/` stay shared files, containers on the same kernel use local mode, and `--storage-server` for setups that auto-detection misses), with an ASCII diagram of host/VM. Link it from the docs index and from the configuration page.
- Generated: `--storage-server` and the CLI and commands pages for `storage serve|prune-archive|export` via `just gen-docs`. Update the state-files paragraph in the configuration generator source (it lists `auth/<provider>.json` and model-tier overrides around the rendered lines 346-356) to mention `makima.db`.
- `AGENTS.md`: update the `makima-storage` bullet (SQLite `makima.db`, `Store` trait, append-only `records`, leases in DB, offload stays files) and add a `makima-store-remote` bullet; add the invariants "only makima-storage touches rusqlite" and "never open makima.db on a shared mount; remote access goes through `Store`".
- Save a project memory note about the store architecture and the shared-mount rule once merged.

## Durability: NORMAL + background checkpointer (decided 2026-12-15)

Why the change. With `synchronous=FULL` every commit fsyncs the WAL while it holds SQLite's single write lock (one writer per file across all processes). On kotys (XFS on a Kingston NV2) that is about 15 ms per append, so 30 independent makima instances sharing one `makima.db` would serialize every append behind an fsync. Measured single-process (6 KB `out` records, medians of 5 interleaved runs):

| Variant | append p50 | p99 | worst | appends/s | 50-record batch records/s |
|---|---|---|---|---|---|
| FULL (original) | 15.2 ms | 29.6 ms | 67 ms | 66 | 2,700 |
| FULL + background checkpointer | 15.1 ms | 20.4 ms | 38 ms | 69 | 3,000 |
| NORMAL | 0.14 ms | 15.0 ms | 62-95 ms | 1,550 | 12,900 |
| NORMAL + background checkpointer | 0.15 ms | 0.26 ms | 1.2 ms | 6,480 | 40,500 |

The import (76 s for luna's 798 logs) does not change: it already used relaxed commits plus one FULL barrier per batch.

Design:
- Every connection uses `synchronous=NORMAL`: a commit writes its WAL frames without an fsync. In WAL mode this never corrupts the database; a power loss or kernel crash can only roll back the newest commits, and recovery keeps a consistent prefix of transactions (WAL frames carry chained checksums and commit markers). An application crash or kill loses nothing.
- Each `SqliteStore` owns a background checkpointer thread with its own connection. Every commit marks the store dirty and wakes it; it waits `CHECKPOINT_DELAY` (200 ms), then runs `PRAGMA wal_checkpoint(PASSIVE)`, which fsyncs the WAL before backfilling and the database after. A checkpoint that could not backfill every frame (a reader in some process still needs older pages, or it found another checkpoint running and reports busy as `(1, -1, -1)`) leaves the store dirty and is retried after the next delay, so the newest frames are never left unsynced on a quiet store. That bounds the power-loss window to about 200 ms plus one checkpoint. An idle store never wakes. `PASSIVE` never blocks writers or readers; a checkpoint covers every process's frames, and a concurrent attempt just returns busy, so many instances do not multiply fsyncs.
- Writer and heartbeat connections set `wal_autocheckpoint=0` so no append ever pays an inline checkpoint. Bulk import pauses the checkpointer and keeps its own bulk checkpoint settings; dropping the guard resumes it. Dropping the store stops the thread, joins it, and runs a final checkpoint.
- Commits that order a filesystem change stay durable: the import batch barrier (`import_commit`), the final delete commit before a session's offload and archive dirs are removed, and the state-file import before files move to `archive/state/`. They use `write_durable` (one FULL commit); the state-file import goes through `SqliteStore::write_state`, so a file's rows and its fingerprint commit together.
- Bound (bound-agents/bound) runs plain NORMAL with SQLite's default autocheckpoint and no background checkpointer; this design keeps its per-commit speed without its checkpoint stalls or unbounded loss window.

Verification: AC.26 and a multi-process contention benchmark (implemented in 886af12e1). N processes each append 300 × 6 KB records to one shared `makima.db` on kotys, medians of 3 interleaved runs on a fresh state dir. "Failed" counts processes that died on `SQLITE_BUSY` after the 5 s busy timeout.

| N | FULL appends/s | FULL p50 / p99 | FULL failed | NORMAL + ckpt appends/s | NORMAL + ckpt p50 / p99 | NORMAL + ckpt failed |
|---|---|---|---|---|---|---|
| 1 | 63 | 15.1 / 23.6 ms | 0 | 2,083 | 0.16 / 0.29 ms | 0 |
| 5 | 38 | 55.6 / 1,551 ms | 6 of 15 | 3,074 | 0.16 / 0.36 ms | 0 |
| 10 | 40 | 56.7 / 1,788 ms | 17 of 30 | 3,769 | 0.16 / 18.6 ms | 0 |
| 30 | 35 | 58.0 / 2,266 ms | 74 of 90 | 4,541 | 0.16 / 129 ms | 0 |

FULL holds the write lock through each fsync, so writers queue, total throughput stays flat at 35-70 appends/s, and from 5 processes up some die on `SQLITE_BUSY`. With NORMAL + checkpointer throughput grows with N, p50 stays at 0.16 ms, the worst single append was 1.6 s (under the 5 s timeout), and no process failed. A copy of the real 6 GB database behaves the same. Some of FULL's failures happen while N processes create the same new database at once, a worst case.

## Queued input persistence (decided 2026-12-15)

Queued input is already journaled per agent at submit time (`Admitted` + `TurnInput`, `JoinedInput`, `InputHold`, `Delivery`) and restored on reopen for the root and every subagent; existing restart tests cover root prompts, joined input, `task_send` to busy and idle children, held input after a failed turn, and queued child results. This PR closes the remaining ways queued input is lost:

1. **Legacy `queued` records** (v2 `queued` / `meta.queued_messages`, and v3 `queued` records written 2026-11-20..25 before commit 24c8a7cb7 retired them) load for both versions. Today a v3 log with one fails to load (4 of luna's sessions). On the first open for append, each queued message becomes a held root queue item (`Admitted` + `TurnInput` + `InputHold`), written inside the v4 rewrite so it happens exactly once, instead of being pasted into the input draft.
2. **Continuation off** (`CONTINUE_ALL_AGENTS_ENV=0`, read-only headless fallback): an admitted turn that never started stays queued and held on its own agent, root and children alike (luna: a parent's `task_send` waiting in a subagent's queue keeps waiting there). The child's hold is journaled as `InputHold { held: true, every_origin: true }` and keeps every origin waiting until the next submit to that child releases it; the root's keeps only user turns. Live holds are unchanged from today: after a failed turn an agent, child or root, holds only the user's queued input, so a parent's queued `send` still runs. Held turns are never counted as continuing (TUI, headless and ACP alike). Turns that had started keep today's interrupted or failed result.
3. **A failed journal write at submit** rejects the submit and leaves the text in the input box, instead of admitting a turn that exists only in memory.
4. **Restored queued turns** are listed in the queue panel like held ones.

## Risks, Blockers, and Required Decisions

- **Decided (luna, 2026-12-14): no `storage.server` config key.** Remote storage is a property of the running makima (flag, env, auto-detection), nothing in Lua. Q36 put `storage.server` in `makima.setup`. Config is the output of running global and project `init.lua` (`src/cmd/mod.rs:66-82`), project config needs project trust, and trust now lives in the store, so the store must be chosen before any config exists. The plan uses `--storage-server` / `MAKIMA_STORAGE_SERVER` / auto-detection (shared mount or foreign `host_id`) instead, which keeps luna's VMs zero-config. A config key would need a trust-free pre-parse of `init.lua`; not planned unless luna asks for it.
- **Decided (luna, 2026-12-14): phase sequencing as below, no throwaway index.** This plan replaces the grilling's "Phase 1 = SQLite index over JSONL" with "Phase 1 = store foundation, Phase 2 = cut-over", because the index would be deleted again inside the same PR.
- **Decided (luna, 2026-12-14): FK exception.** `session_leases` and `plugin_state` have no FK to `sessions` (leases precede the first publish). This narrows Q27.
- **Import time and DB size.** About 4.1 GB of plaintext JSON becomes a DB of similar size. Import and delete are chunked (8 MiB / 5000 rows per transaction) so no transaction starves heartbeats; total import time is measured in the manual smoke. Compression is the known size lever (deferred by Q22).
- **Shared-mount detection gaps.** The fstype list and Windows `DRIVE_REMOTE` miss some setups (other FUSE filesystems, WSL2 9p seen as local, VM shared folders reported as fixed drives). The hostname check on `storage-server.json` catches them while a server file from the host exists; otherwise the docs tell users to pass `--storage-server`. A VM that shares the host's hostname defeats that check (documented requirement).
- **Unwrapped blocking calls.** The Phase 2 step 10 audit is checked by grepping for `StateDir::store()`, `Session::list`, `TrustedFolders` and friends in async code, and the AC.14 executor test covers the store side. `GateStore` panics on any call from a thread marked with `ForbidStoreCalls`; tests use it for the planning-switch park, an abandoned heartbeat, a failed `set_title`, tier assignment, and the App's input history and recent models (loaded off the UI thread, recorded in memory first and stored in the background). A retiring or parked runtime whose writer still holds unsaved records keeps its lease beating (`LockHeartbeat`) until the writer settles, so records written during a store outage land after reconnect; shutdown waits for it up to `RETIREMENT_TIMEOUT` and reports what is still unsaved. Shutdown hands back one line per session with unsaved records, open or retiring ("N records of session <id> were not saved: <reason>"), printed to stderr after the terminal is restored. An open that fails while the store is disconnected names the step it stopped ("storage disconnected: could not start a new session"), and a new session whose publication failed, in prepare or activation, closes its writer so it never lands empty after reconnect. A reset and a blank tab read the saved defaults (`DefaultsStore::current`) off the loop, and a new tab, an opened stored session and a replacement by another session are claimed, loaded and published on the blocking pool (`EventLoop::open_off_loop`), arriving as `InternalEvent::RuntimeOpened`; the new-tab and reset tests keep the guard on the loop thread for the whole path. `/trust` stores its grant, the theme picker its theme, and login its default model off the loop; the test App constructor prepares under the guard, so the input history and recent-model load is covered too. The UI test harness installs a `GateStore` for every event-loop test and runs the loop's own work (internal events, wakes, ticks in `pump_until`) under `ForbidStoreCalls`; the test App constructor prepares under it too. A probe that marked whole test bodies found only test-code store reads, no loop-side calls. The loop tracks sessions opening off it: a repeat open of the same session waits for the first, a tab with a replacement in flight refuses another one and holds typed prompts (they move to the new session with a notice), and a runtime opened for a tab that is gone deletes the session it created only while it is empty; one carrying a prompt (an approved plan's implementation) is parked and stays listed. A runtime that was only to take a blank tab (a focus request) opens as a tab of its own when that tab is gone, and the tab it takes is focused; a tab with a replacement pending is never blank; a replacement by a session another tab shows focuses that tab; every target of an open, waiters included, takes input again once it lands. The hold starts when the replacement is accepted, before a reset reads its defaults. `PluginSession::retire` never waits; one call order per session keeps a stuck call ahead of a replacement's calls. Shutdown settles input history still loading, keeps every held lease beating until the writers drained and the saves flushed, drains the writers at once, each within `AGENT_SHUTDOWN_TIMEOUT`, then flushes every `OrderedSaves` queue within a bound of its own, and shares one deadline between in-flight openings and retiring runtimes. Each `OrderedSaves` queue runs on one worker, which logs a panicking save and goes on. What stays on the loop thread: a replacement by the same session (it hands over the lease the live runtime holds, so it publishes in place and waits on the store through `smol::unblock`), startup (sessions open before the loop runs) and shutdown (bounded by `AGENT_SHUTDOWN_TIMEOUT`). Store calls added later without the guard stay a risk.
- **Whole-session loads remain.** A 303 MB session is still loaded whole (same as today), now paged. Lazy `out` loading is a follow-up.
- **WAL and multiple processes on Windows** are supported by SQLite on local NTFS; CI covers Windows builds/tests. Shared-mount detection on Windows only knows `DRIVE_REMOTE`.
- **Security of `storage serve`.** No TLS by decision; the token travels in clear on the host/VM network. Documented as trusted-network only; default listen is loopback.
- **Clock skew** between host and VM disappears for remote leases (server clock stamps); local leases keep today's skew tolerance.
- **Old binaries** keep working only on sessions they still see as JSONL (one-way upgrade, Q11). Release notes must say so.
- **Message size.** A single record above `MAX_MESSAGE_BYTES` (64 MiB) cannot cross the wire; today's largest `out` row is about 0.7 MB. Remote appends fail with a clear `Protocol` error if this is ever hit.
- **Dependency audit.** `rusqlite` bundled and `async-tungstenite` add vendored C and new crates; `cargo machete` and the Nix `--locked` build must stay green (git-dep-hashes unaffected unless a git dep is added).
