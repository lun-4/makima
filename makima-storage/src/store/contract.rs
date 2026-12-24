//! The behavior every [`Store`] owes its callers, run against each
//! implementation through [`store_contract_tests!`](crate::store_contract_tests).

use std::any::Any;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use makima_domain::LockExt;
use makima_domain::id::MakimaId;

use super::clock::{Clock, epoch_ms};
use super::{
    AppendAck, CwdKey, FolderDecision, HistoryEntry, LeaseToken, ListFilter, LockBeat, NewSession,
    RecordIn, Setting, Store, StoreError, TrustedFolder,
};
use crate::paths::normalize_path;
use crate::plugin_session::PLUGIN_STATE_DIR;
use crate::session_lock::STALE_AFTER;
use crate::sessions::{ARCHIVE_DIR, LOG_FORMAT_VERSION, OFFLOAD_DIR, SESSIONS_DIR};

const PID: u32 = 4242;
const CWD: &str = "/work/project";
const OTHER_CWD: &str = "/work/other";
const START_SECS: u64 = 1_700_000_000;
const PAST_STALE: Duration = Duration::from_secs(STALE_AFTER.as_secs() + 1);
const LEGACY_VERSION: u32 = 2;
const LEGACY_NEXT_ORD: u64 = 3;
const TIED_SESSIONS: usize = 3;
const TIED_UPDATED_AT: u64 = 10;
const PLUGIN: &str = "plugin";
const PLUGIN_KEY: &str = "slot";
const PLUGIN_VALUE: &str = r#"{"n":1}"#;
const SETTING_KEYS: &[&str] = &["model", "prefs", "theme", "model_tiers"];
const SETTING_VALUE: &str = r#"{"value":true}"#;
const OTHER_VALUE: &str = r#"{"value":false}"#;
const RECENT_MAX: usize = 4;
const HISTORY_CAP: usize = 3;
const HISTORY_GAP: Duration = Duration::from_millis(1);
const INIT_LUA: &str = "init.lua";
const MCP_TOML: &str = "mcp.toml";
const ENV_FILE: &str = ".env";
/// Ids that would name a whole tree under `sessions/`, or a path below it.
const INVALID_SESSION_IDS: [&str; 3] = [".", "", "a/b"];
const KEPT_FILE: &str = "file";

/// A store under test, the state root its files live in, and whatever must
/// outlive it (a temp dir, a server).
pub struct ContractStore {
    pub store: Arc<dyn Store>,
    pub root: PathBuf,
    pub keep: Box<dyn Any + Send>,
}

pub type MakeStore = dyn Fn(Clock) -> ContractStore;

/// A clock that only moves when told to.
#[derive(Clone)]
pub struct ManualClock(Arc<Mutex<SystemTime>>);

impl Default for ManualClock {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(
            UNIX_EPOCH + Duration::from_secs(START_SECS),
        )))
    }
}

impl ManualClock {
    pub fn clock(&self) -> Clock {
        let now = Arc::clone(&self.0);
        Arc::new(move || *now.lock_unpoisoned())
    }

    pub fn advance(&self, by: Duration) {
        *self.0.lock_unpoisoned() += by;
    }
}

#[macro_export]
macro_rules! store_contract_tests {
    ($make:expr) => {
        $crate::store_contract_tests!(@each $make;
            append_retry_is_idempotent,
            append_conflict_is_rejected,
            append_retry_after_takeover_acks,
            append_gap_is_conflict,
            append_partial_overlap_is_conflict,
            next_seq_tracks_highest_seq,
            publish_is_idempotent,
            publish_includes_staged_records,
            records_page_by_bytes,
            lease_claim_blocks_second_owner,
            stale_lease_is_stolen,
            takeover_before_publish_starts_clean,
            append_after_steal_is_lease_lost,
            heartbeat_states,
            claim_with_previous_keeps_token,
            list_reports_open_elsewhere_only_for_fresh_foreign,
            list_filters_by_cwd_newest_first,
            latest_is_newest_in_cwd,
            latest_breaks_ties_deterministically,
            delete_cascades_rows_and_files,
            delete_refuses_open_elsewhere,
            invalid_session_ids_are_refused,
            rewrite_legacy_upgrades_once,
            rewrite_legacy_stages_in_chunks,
            rewrite_legacy_rejects_stale_expectation,
            rewrite_legacy_is_idempotent,
            settings_round_trip,
            settings_write_only_while_expected_holds,
            recent_models_trimmed,
            recent_models_include_those_of_sessions,
            input_history_trimmed,
            input_history_keeps_the_time_of_each_entry,
            input_history_removed_entry_stays_gone,
            trusted_folders_round_trip,
            plugin_state_fenced_by_lease,
        );
    };
    (@each $make:expr; $($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                $crate::store::contract::$name(&$make);
            }
        )*
    };
}

fn record(kind: &str, payload: String) -> RecordIn {
    RecordIn {
        kind: kind.to_owned(),
        payload,
    }
}

fn header(id: &str, version: u32) -> RecordIn {
    record(
        "header",
        format!(
            r#"{{"t":"header","v":{version},"id":"{id}","model":{{"provider":"p","id":"m"}},"cwd":"{CWD}","created_at":1}}"#
        ),
    )
}

fn msg(seq: u64, text: &str) -> RecordIn {
    record(
        "msg",
        format!(r#"{{"t":"msg","d":{{"text":"{text}"}},"seq":{seq}}}"#),
    )
}

fn meta(title: &str, updated_at: u64, seq: u64) -> RecordIn {
    record(
        "meta",
        format!(
            r#"{{"t":"meta","title":"{title}","updated_at":{updated_at},"token_usage":{{}},"seq":{seq}}}"#
        ),
    )
}

fn new_session(id: &str, cwd: &str, log_version: u32) -> NewSession {
    NewSession {
        id: id.to_owned(),
        cwd: CwdKey::new(cwd),
        parent_id: None,
        model: r#"{"provider":"p","id":"m"}"#.to_owned(),
        log_version,
        created_at: 1,
    }
}

fn claim(store: &dyn Store, id: &str) -> LeaseToken {
    store
        .claim(id, PID, None)
        .unwrap()
        .expect("the session is free")
}

fn published_as(store: &dyn Store, cwd: &str, log_version: u32) -> (String, LeaseToken) {
    let id = MakimaId::generate().to_string();
    let lease = claim(store, &id);
    store
        .publish_session(
            &lease,
            new_session(&id, cwd, log_version),
            0,
            vec![header(&id, log_version)],
        )
        .unwrap();
    (id, lease)
}

fn published(store: &dyn Store) -> (String, LeaseToken) {
    published_as(store, CWD, LOG_FORMAT_VERSION)
}

fn payloads(store: &dyn Store, id: &str) -> Vec<String> {
    store
        .load_all(id)
        .unwrap()
        .into_iter()
        .map(|record| record.payload)
        .collect()
}

fn texts(records: &[RecordIn]) -> Vec<String> {
    records
        .iter()
        .map(|record| record.payload.clone())
        .collect()
}

fn is_conflict(result: Result<impl std::fmt::Debug, StoreError>) -> bool {
    matches!(result, Err(StoreError::AppendConflict { .. }))
}

fn is_lease_lost(result: Result<impl std::fmt::Debug, StoreError>) -> bool {
    matches!(result, Err(StoreError::LeaseLost { .. }))
}

pub fn append_retry_is_idempotent(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease) = published(store);
    let batch = vec![msg(0, "a"), msg(1, "b")];

    let first = store.append(&lease, &id, 1, batch.clone()).unwrap();
    let retry = store.append(&lease, &id, 1, batch).unwrap();

    assert_eq!(retry, first);
    assert_eq!(first.next_ord, 3);
    assert_eq!(payloads(store, &id).len(), 3);
}

pub fn append_conflict_is_rejected(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease) = published(store);
    store.append(&lease, &id, 1, vec![msg(0, "a")]).unwrap();
    let before = payloads(store, &id);

    assert!(is_conflict(store.append(
        &lease,
        &id,
        1,
        vec![msg(0, "changed")]
    )));
    assert_eq!(payloads(store, &id), before);
}

pub fn append_retry_after_takeover_acks(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;
    let (id, lease) = published(store);
    let batch = vec![msg(0, "a")];
    let ack = store.append(&lease, &id, 1, batch.clone()).unwrap();
    clock.advance(PAST_STALE);
    claim(store, &id);

    assert_eq!(store.append(&lease, &id, 1, batch).unwrap(), ack);
    assert!(is_lease_lost(store.append(
        &lease,
        &id,
        2,
        vec![msg(1, "b")]
    )));
}

pub fn append_gap_is_conflict(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease) = published(store);

    assert!(is_conflict(store.append(&lease, &id, 2, vec![msg(0, "a")])));
    assert_eq!(payloads(store, &id).len(), 1);
}

pub fn append_partial_overlap_is_conflict(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease) = published(store);
    store
        .append(&lease, &id, 1, vec![msg(0, "a"), msg(1, "b")])
        .unwrap();

    assert!(is_conflict(store.append(
        &lease,
        &id,
        2,
        vec![msg(1, "b"), msg(2, "c")]
    )));
    assert_eq!(payloads(store, &id).len(), 3);
}

pub fn next_seq_tracks_highest_seq(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease) = published(store);
    let group = record(
        "group",
        r#"{"t":"group","records":[{"t":"msg","d":{}}],"seq":7}"#.to_owned(),
    );
    let unsequenced = record("draft", r#"{"t":"draft","text":null}"#.to_owned());

    let ack = store
        .append(&lease, &id, 1, vec![msg(3, "a"), group, unsequenced])
        .unwrap();

    assert_eq!(ack.next_seq, 8);
    assert_eq!(store.journal_head(&id).unwrap().unwrap().next_seq, 8);
}

pub fn publish_is_idempotent(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let id = MakimaId::generate().to_string();
    let lease = claim(store, &id);
    let records = vec![header(&id, LOG_FORMAT_VERSION), msg(0, "a")];
    let head = new_session(&id, CWD, LOG_FORMAT_VERSION);

    let first = store
        .publish_session(&lease, head.clone(), 0, records.clone())
        .unwrap();
    let again = store
        .publish_session(&lease, head.clone(), 0, records.clone())
        .unwrap();

    assert_eq!(again, first);
    assert_eq!(payloads(store, &id), texts(&records));
    assert!(is_conflict(store.publish_session(
        &lease,
        head,
        0,
        vec![header(&id, LEGACY_VERSION)]
    )));
}

pub fn publish_includes_staged_records(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let id = MakimaId::generate().to_string();
    let lease = claim(store, &id);
    store
        .publish_stage(
            &lease,
            &id,
            0,
            vec![header(&id, LOG_FORMAT_VERSION), msg(0, "dropped")],
        )
        .unwrap();
    store
        .publish_stage(&lease, &id, 1, vec![msg(0, "staged")])
        .unwrap();
    assert_eq!(
        store.journal_head(&id).unwrap(),
        None,
        "staging stays hidden"
    );
    let thief = claim(store, &MakimaId::generate().to_string());
    assert!(is_lease_lost(store.publish_stage(
        &thief,
        &id,
        0,
        vec![msg(0, "x")]
    )));

    let publish = |staged| {
        store.publish_session(
            &lease,
            new_session(&id, CWD, LOG_FORMAT_VERSION),
            staged,
            vec![msg(1, "last")],
        )
    };
    assert!(is_conflict(publish(3)), "a staged record is missing");
    let ack = publish(2).unwrap();
    assert_eq!(publish(2).unwrap(), ack, "a retry is a no-op");

    let expected = [
        header(&id, LOG_FORMAT_VERSION),
        msg(0, "staged"),
        msg(1, "last"),
    ];
    assert_eq!(ack.next_ord, expected.len() as u64);
    assert_eq!(payloads(store, &id), texts(&expected));
    assert!(is_conflict(store.publish_stage(
        &lease,
        &id,
        ack.next_ord,
        vec![msg(2, "late")]
    )));
}

pub fn records_page_by_bytes(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease) = published(store);
    let batch = vec![msg(0, "a"), msg(1, &"x".repeat(256)), msg(2, "c")];
    store.append(&lease, &id, 1, batch.clone()).unwrap();

    let first = store.records(&id, None, 1).unwrap();
    assert_eq!(first.records.len(), 1);
    assert_eq!(first.next_after, Some(0));
    let oversized = store.records(&id, Some(1), 1).unwrap();
    assert_eq!(oversized.records[0].payload, batch[1].payload);
    assert_eq!(oversized.next_after, Some(2));
    let rest = store.records(&id, Some(2), usize::MAX).unwrap();
    assert_eq!(rest.records.len(), 1);
    assert_eq!(rest.next_after, None);
    let mut expected = vec![header(&id, LOG_FORMAT_VERSION)];
    expected.extend(batch);
    assert_eq!(payloads(store, &id), texts(&expected));
}

pub fn lease_claim_blocks_second_owner(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let id = MakimaId::generate().to_string();
    claim(store, &id);

    assert_eq!(store.claim(&id, PID, None).unwrap(), None);
}

pub fn stale_lease_is_stolen(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;
    let id = MakimaId::generate().to_string();
    let first = claim(store, &id);
    clock.advance(PAST_STALE);

    let second = store
        .claim(&id, PID, None)
        .unwrap()
        .expect("stale lease is free");

    assert_ne!(second.token, first.token);
    assert!(store.open_elsewhere(&id, Some(&first)).unwrap());
    assert!(!store.open_elsewhere(&id, Some(&second)).unwrap());
}

/// An owner that died before it published leaves staged records and plugin
/// state behind. Neither reaches whoever takes the session over.
pub fn takeover_before_publish_starts_clean(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;
    let id = MakimaId::generate().to_string();
    let first = claim(store, &id);
    store
        .publish_stage(
            &first,
            &id,
            0,
            vec![header(&id, LOG_FORMAT_VERSION), msg(0, "abandoned")],
        )
        .unwrap();
    store
        .plugin_state_put(&first, PLUGIN, PLUGIN_KEY, PLUGIN_VALUE)
        .unwrap();
    clock.advance(PAST_STALE);

    let second = claim(store, &id);

    assert_eq!(
        store.plugin_state_get(&second, PLUGIN, PLUGIN_KEY).unwrap(),
        None
    );
    let records = vec![header(&id, LOG_FORMAT_VERSION), msg(0, "new")];
    let head = new_session(&id, CWD, LOG_FORMAT_VERSION);
    store
        .publish_session(&second, head, 0, records.clone())
        .unwrap();
    assert_eq!(payloads(store, &id), texts(&records));
}

pub fn append_after_steal_is_lease_lost(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;
    let (id, lease) = published(store);
    clock.advance(PAST_STALE);
    claim(store, &id);

    assert!(is_lease_lost(store.append(
        &lease,
        &id,
        1,
        vec![msg(0, "a")]
    )));
    assert_eq!(payloads(store, &id).len(), 1);
}

pub fn heartbeat_states(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;

    let held = claim(store, &MakimaId::generate().to_string());
    assert_eq!(
        store.heartbeat(&held).unwrap(),
        LockBeat::Held,
        "fresh own lease"
    );

    let released = claim(store, &MakimaId::generate().to_string());
    store.release(&released).unwrap();
    assert_eq!(
        store.heartbeat(&released).unwrap(),
        LockBeat::Claimed,
        "absent lease"
    );
    assert!(store.open_elsewhere(&released.session_id, None).unwrap());

    let stolen = claim(store, &MakimaId::generate().to_string());
    clock.advance(PAST_STALE);
    claim(store, &stolen.session_id);
    assert_eq!(
        store.heartbeat(&stolen).unwrap(),
        LockBeat::Lost,
        "fresh foreign lease"
    );

    clock.advance(PAST_STALE);
    assert_eq!(
        store.heartbeat(&stolen).unwrap(),
        LockBeat::Claimed,
        "stale foreign lease"
    );
    assert_eq!(
        store.heartbeat(&stolen).unwrap(),
        LockBeat::Held,
        "reclaimed lease"
    );

    let (deleted, stalled) = published(store);
    clock.advance(PAST_STALE);
    store.delete_session(&deleted, None).unwrap();
    assert_eq!(
        store.heartbeat(&stalled).unwrap(),
        LockBeat::Lost,
        "session deleted while its owner stalled"
    );
    assert!(
        !store.open_elsewhere(&deleted, None).unwrap(),
        "a lost beat leaves no lease behind"
    );

    let (deleted, stalled) = published(store);
    clock.advance(PAST_STALE);
    let deleter = claim(store, &deleted);
    store.delete_session(&deleted, Some(&deleter)).unwrap();
    store.release(&deleter).unwrap();
    assert_eq!(
        store.heartbeat(&stalled).unwrap(),
        LockBeat::Lost,
        "session deleted under a lease taken from its stalled owner"
    );
    assert!(
        !store.open_elsewhere(&deleted, None).unwrap(),
        "a lost beat leaves no lease behind"
    );
}

pub fn claim_with_previous_keeps_token(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;
    let keeps = |previous: &LeaseToken, case: &str| {
        let lease = store
            .claim(&previous.session_id, PID, Some(previous))
            .unwrap();
        assert_eq!(lease.as_ref(), Some(previous), "{case}");
    };

    let ours = claim(store, &MakimaId::generate().to_string());
    keeps(&ours, "ours");

    let absent = claim(store, &MakimaId::generate().to_string());
    store.release(&absent).unwrap();
    keeps(&absent, "absent");

    let stale = claim(store, &MakimaId::generate().to_string());
    clock.advance(PAST_STALE);
    keeps(&stale, "stale");

    let foreign = claim(store, &MakimaId::generate().to_string());
    clock.advance(PAST_STALE);
    claim(store, &foreign.session_id);
    assert_eq!(
        store
            .claim(&foreign.session_id, PID, Some(&foreign))
            .unwrap(),
        None,
        "fresh foreign"
    );
}

pub fn list_reports_open_elsewhere_only_for_fresh_foreign(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;
    let (id, lease) = published(store);
    let open_elsewhere = |own_tokens: Vec<String>| {
        let filter = ListFilter {
            cwd: None,
            own_tokens,
        };
        let listed = store.list(&filter).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id.to_string(), id);
        listed[0].open_elsewhere
    };

    assert!(open_elsewhere(Vec::new()));
    assert!(!open_elsewhere(vec![lease.token.clone()]));
    clock.advance(PAST_STALE);
    assert!(!open_elsewhere(Vec::new()));
}

fn listed_session(store: &dyn Store, cwd: &str, title: &str, updated_at: u64) -> String {
    let (id, lease) = published_as(store, cwd, LOG_FORMAT_VERSION);
    store
        .append(
            &lease,
            &id,
            1,
            vec![
                msg(0, "a"),
                msg(1, "b"),
                meta(title, updated_at, 2),
                msg(3, "c"),
            ],
        )
        .unwrap();
    store.release(&lease).unwrap();
    id
}

pub fn list_filters_by_cwd_newest_first(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let older = listed_session(store, CWD, "  older   one ", 10);
    let newer = listed_session(store, CWD, "newer", 20);
    let elsewhere = listed_session(store, OTHER_CWD, "elsewhere", 30);
    let ids = |filter: ListFilter| -> Vec<String> {
        store
            .list(&filter)
            .unwrap()
            .into_iter()
            .map(|summary| summary.id.to_string())
            .collect()
    };

    assert_eq!(
        ids(ListFilter {
            cwd: Some(CwdKey::new(CWD)),
            own_tokens: Vec::new(),
        }),
        [newer.clone(), older.clone()]
    );
    assert_eq!(
        ids(ListFilter::default()),
        [elsewhere, newer, older.clone()]
    );
    let summary = store
        .list(&ListFilter::default())
        .unwrap()
        .into_iter()
        .find(|summary| summary.id.to_string() == older)
        .unwrap();
    assert_eq!(summary.title, "older one");
    assert_eq!(summary.updated_at, 10);
    assert_eq!(summary.message_count, 3);
    assert_eq!(summary.cwd, CwdKey::new(CWD).cwd);
    assert!(!summary.open_elsewhere);
}

pub fn latest_is_newest_in_cwd(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    assert_eq!(store.latest(&CwdKey::new(CWD)).unwrap(), None);
    listed_session(store, CWD, "older", 10);
    let newer = listed_session(store, CWD, "newer", 20);
    listed_session(store, OTHER_CWD, "elsewhere", 30);

    assert_eq!(store.latest(&CwdKey::new(CWD)).unwrap(), Some(newer));
}

pub fn latest_breaks_ties_deterministically(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let mut tied: Vec<String> = (0..TIED_SESSIONS)
        .map(|_| listed_session(store, CWD, "tied", TIED_UPDATED_AT))
        .collect();
    tied.sort_unstable_by(|a, b| b.cmp(a));

    let listed: Vec<String> = store
        .list(&ListFilter::default())
        .unwrap()
        .into_iter()
        .map(|summary| summary.id.to_string())
        .collect();

    assert_eq!(listed, tied);
    assert_eq!(
        store.latest(&CwdKey::new(CWD)).unwrap().as_ref(),
        tied.first()
    );
}

pub fn delete_cascades_rows_and_files(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease) = published(store);
    store.append(&lease, &id, 1, vec![msg(0, "a")]).unwrap();
    store
        .plugin_state_put(&lease, PLUGIN, PLUGIN_KEY, PLUGIN_VALUE)
        .unwrap();
    let sessions = h.root.join(SESSIONS_DIR);
    let dirs = [OFFLOAD_DIR, ARCHIVE_DIR, PLUGIN_STATE_DIR].map(|dir| sessions.join(dir).join(&id));
    for dir in &dirs {
        fs::create_dir_all(dir).unwrap();
        fs::write(dir.join("file"), "data").unwrap();
    }

    store.delete_session(&id, Some(&lease)).unwrap();

    assert_eq!(store.journal_head(&id).unwrap(), None);
    assert_eq!(
        store.records(&id, None, usize::MAX),
        Err(StoreError::NotFound(id.clone()))
    );
    assert!(store.list(&ListFilter::default()).unwrap().is_empty());
    assert!(!store.open_elsewhere(&id, None).unwrap());
    for dir in &dirs {
        assert!(!dir.exists(), "{} survived the delete", dir.display());
    }
    let reclaimed = claim(store, &id);
    assert_eq!(
        store
            .plugin_state_get(&reclaimed, PLUGIN, PLUGIN_KEY)
            .unwrap(),
        None
    );
    assert_eq!(
        store.delete_session(&id, Some(&reclaimed)),
        Err(StoreError::NotFound(id))
    );
}

pub fn delete_refuses_open_elsewhere(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, _lease) = published(store);

    assert_eq!(
        store.delete_session(&id, None),
        Err(StoreError::OpenElsewhere)
    );
    assert_eq!(payloads(store, &id).len(), 1);
}

/// A forged id reaches neither the rows nor the session trees, which keep
/// every other session's files.
pub fn invalid_session_ids_are_refused(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease) = published(store);
    let sessions = h.root.join(SESSIONS_DIR);
    let kept = [OFFLOAD_DIR, ARCHIVE_DIR, PLUGIN_STATE_DIR]
        .map(|dir| sessions.join(dir).join(&id).join(KEPT_FILE));
    for file in &kept {
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, "data").unwrap();
    }

    for invalid in INVALID_SESSION_IDS {
        let refused = StoreError::InvalidSessionId(invalid.to_owned());
        let forged = LeaseToken {
            session_id: invalid.to_owned(),
            ..lease.clone()
        };
        assert_eq!(store.claim(invalid, PID, None), Err(refused.clone()));
        assert_eq!(store.delete_session(invalid, None), Err(refused.clone()));
        assert_eq!(
            store.publish_stage(&forged, invalid, 0, vec![msg(0, "a")]),
            Err(refused.clone())
        );
        assert_eq!(
            store.plugin_state_put(&forged, PLUGIN, PLUGIN_KEY, PLUGIN_VALUE),
            Err(refused)
        );
    }

    for file in &kept {
        assert!(file.exists(), "{} was removed", file.display());
    }
    assert_eq!(payloads(store, &id).len(), 1);
}

fn legacy_session(store: &dyn Store) -> (String, LeaseToken, Vec<RecordIn>) {
    let (id, lease) = published_as(store, CWD, LEGACY_VERSION);
    store
        .append(&lease, &id, 1, vec![msg(0, "old"), msg(1, "older")])
        .unwrap();
    let upgraded = vec![
        header(&id, LOG_FORMAT_VERSION),
        msg(0, "new"),
        meta("Upgraded", 5, 1),
    ];
    (id, lease, upgraded)
}

/// Stages `records` `per_stage` at a time, then commits them.
fn rewrite(
    store: &dyn Store,
    lease: &LeaseToken,
    id: &str,
    expected_log_version: u32,
    records: &[RecordIn],
    per_stage: usize,
) -> Result<AppendAck, StoreError> {
    let mut staged = 0;
    for chunk in records.chunks(per_stage) {
        store.rewrite_legacy_stage(lease, id, staged, chunk.to_vec())?;
        staged += chunk.len() as u64;
    }
    store.rewrite_legacy_commit(lease, id, expected_log_version, LEGACY_NEXT_ORD, staged)
}

pub fn rewrite_legacy_upgrades_once(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease, upgraded) = legacy_session(store);

    let ack = rewrite(
        store,
        &lease,
        &id,
        LEGACY_VERSION,
        &upgraded,
        upgraded.len(),
    )
    .unwrap();

    assert_eq!(ack.next_ord, LEGACY_NEXT_ORD);
    assert_eq!(ack.next_seq, 2);
    let head = store.journal_head(&id).unwrap().unwrap();
    assert_eq!(head.log_version, LOG_FORMAT_VERSION);
    assert_eq!(payloads(store, &id), texts(&upgraded));
    let summary = &store.list(&ListFilter::default()).unwrap()[0];
    assert_eq!(
        (summary.title.as_str(), summary.message_count),
        ("Upgraded", 1)
    );
    let shorter = [header(&id, LOG_FORMAT_VERSION)];
    assert!(is_conflict(rewrite(
        store,
        &lease,
        &id,
        LEGACY_VERSION,
        &shorter,
        shorter.len()
    )));
    assert_eq!(payloads(store, &id), texts(&upgraded));
}

pub fn rewrite_legacy_stages_in_chunks(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease, upgraded) = legacy_session(store);
    let abandoned: Vec<RecordIn> = (0..=LEGACY_NEXT_ORD).map(|seq| msg(seq, "stale")).collect();
    store
        .rewrite_legacy_stage(&lease, &id, 0, abandoned)
        .unwrap();

    let ack = rewrite(store, &lease, &id, LEGACY_VERSION, &upgraded, 1).unwrap();

    assert_eq!(ack.next_ord, LEGACY_NEXT_ORD);
    assert_eq!(payloads(store, &id), texts(&upgraded));
    assert_eq!(
        store.journal_head(&id).unwrap().unwrap().log_version,
        LOG_FORMAT_VERSION
    );
}

pub fn rewrite_legacy_rejects_stale_expectation(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let (id, lease, upgraded) = legacy_session(store);
    let before = payloads(store, &id);
    store
        .rewrite_legacy_stage(&lease, &id, 0, upgraded.clone())
        .unwrap();
    let staged = upgraded.len() as u64;

    for (version, next_ord, count) in [
        (LEGACY_VERSION, LEGACY_NEXT_ORD - 1, staged),
        (LEGACY_VERSION + 1, LEGACY_NEXT_ORD, staged),
        (LEGACY_VERSION, LEGACY_NEXT_ORD, staged - 1),
    ] {
        assert!(is_conflict(
            store.rewrite_legacy_commit(&lease, &id, version, next_ord, count)
        ));
    }

    assert_eq!(payloads(store, &id), before);
    assert_eq!(
        store.journal_head(&id).unwrap().unwrap().log_version,
        LEGACY_VERSION
    );
    store
        .rewrite_legacy_commit(&lease, &id, LEGACY_VERSION, LEGACY_NEXT_ORD, staged)
        .unwrap();
    assert_eq!(payloads(store, &id), texts(&upgraded));
}

pub fn rewrite_legacy_is_idempotent(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;
    let (id, lease, upgraded) = legacy_session(store);
    let ack = rewrite(
        store,
        &lease,
        &id,
        LEGACY_VERSION,
        &upgraded,
        upgraded.len(),
    )
    .unwrap();
    clock.advance(PAST_STALE);
    claim(store, &id);

    assert_eq!(
        rewrite(store, &lease, &id, LEGACY_VERSION, &upgraded, 1).unwrap(),
        ack
    );
    assert_eq!(payloads(store, &id), texts(&upgraded));
}

fn setting(key: &str, value: Option<&str>) -> Setting {
    Setting {
        key: key.to_owned(),
        value: value.map(str::to_owned),
    }
}

pub fn settings_round_trip(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    for key in SETTING_KEYS {
        let keys = [key.to_string()];
        assert_eq!(
            store.settings(&keys).unwrap(),
            [setting(key, None)],
            "{key}"
        );

        assert!(
            store
                .put_settings(&[], &[setting(key, Some(SETTING_VALUE))])
                .unwrap()
        );
        assert_eq!(
            store.settings(&keys).unwrap(),
            [setting(key, Some(SETTING_VALUE))],
            "{key}"
        );

        assert!(store.put_settings(&[], &[setting(key, None)]).unwrap());
        assert_eq!(
            store.settings(&keys).unwrap(),
            [setting(key, None)],
            "{key}"
        );
    }
}

pub fn settings_write_only_while_expected_holds(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let [model, prefs] = [SETTING_KEYS[0], SETTING_KEYS[1]];
    let pair = |value| [setting(model, Some(value)), setting(prefs, Some(value))];

    assert!(
        store
            .put_settings(
                &[setting(model, None), setting(prefs, None)],
                &pair(SETTING_VALUE)
            )
            .unwrap()
    );
    assert!(
        !store
            .put_settings(&[setting(model, None)], &pair(OTHER_VALUE))
            .unwrap()
    );
    assert_eq!(
        store
            .settings(&[model.to_owned(), prefs.to_owned()])
            .unwrap(),
        pair(SETTING_VALUE)
    );
    assert!(
        store
            .put_settings(&[setting(model, Some(SETTING_VALUE))], &pair(OTHER_VALUE))
            .unwrap()
    );
}

pub fn recent_models_trimmed(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    for model in ["a", "b", "c", "d"] {
        store.push_recent_model(model, RECENT_MAX).unwrap();
    }

    assert_eq!(
        store.push_recent_model("e", RECENT_MAX).unwrap(),
        ["e", "d", "c", "b"]
    );
    assert_eq!(
        store.push_recent_model("c", RECENT_MAX).unwrap(),
        ["c", "e", "d", "b"]
    );
    assert_eq!(
        store.recent_models(RECENT_MAX).unwrap(),
        ["c", "e", "d", "b"]
    );
    assert_eq!(store.recent_models(1).unwrap(), ["c"]);
}

/// The text of the newest `limit` input history entries, oldest first.
pub fn history_texts(store: &dyn Store, limit: usize) -> Vec<String> {
    let entries = store.input_history(limit).unwrap();
    entries.into_iter().map(|entry| entry.text).collect()
}

pub fn recent_models_include_those_of_sessions(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let of_sessions = new_session("", CWD, LOG_FORMAT_VERSION).model;
    published(store);
    published(store);

    assert_eq!(
        store.push_recent_model("a", RECENT_MAX).unwrap(),
        ["a", &of_sessions]
    );
    assert_eq!(
        store.push_recent_model(&of_sessions, RECENT_MAX).unwrap(),
        [&*of_sessions, "a"]
    );
}

pub fn input_history_trimmed(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    for entry in ["1", "2", "3", "4", "5", "5"] {
        store.push_input_history(entry, HISTORY_CAP).unwrap();
    }

    assert_eq!(history_texts(store, HISTORY_CAP + 1), ["3", "4", "5"]);
    assert_eq!(history_texts(store, 2), ["4", "5"]);
    store.push_input_history("4", HISTORY_CAP).unwrap();
    assert_eq!(history_texts(store, HISTORY_CAP), ["4", "5", "4"]);
}

pub fn input_history_keeps_the_time_of_each_entry(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;
    let mut pushed = Vec::new();
    for text in ["a", "b"] {
        clock.advance(HISTORY_GAP);
        pushed.push(HistoryEntry {
            id: store.push_input_history(text, HISTORY_CAP).unwrap(),
            text: text.to_owned(),
            sent_at_ms: Some(epoch_ms(clock.clock()())),
        });
    }

    clock.advance(HISTORY_GAP);
    let repeated = store.push_input_history("b", HISTORY_CAP).unwrap();

    assert_eq!(repeated, pushed[1].id);
    assert!(pushed[0].id < pushed[1].id);
    assert_eq!(store.input_history(HISTORY_CAP).unwrap(), pushed);
}

pub fn input_history_removed_entry_stays_gone(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;
    store.push_input_history("kept", HISTORY_CAP).unwrap();
    clock.advance(HISTORY_GAP);
    let removed = store.push_input_history("removed", HISTORY_CAP).unwrap();

    assert!(store.remove_input_history(removed).unwrap());
    assert!(!store.remove_input_history(removed).unwrap());
    assert_eq!(history_texts(store, HISTORY_CAP), ["kept"]);

    clock.advance(HISTORY_GAP);
    let next = store.push_input_history("next", HISTORY_CAP).unwrap();
    assert_ne!(next, removed);
    assert!(!store.remove_input_history(removed).unwrap());
    assert_eq!(history_texts(store, HISTORY_CAP), ["kept", "next"]);
}

fn normalized(path: &str) -> String {
    normalize_path(Path::new(path))
        .to_string_lossy()
        .into_owned()
}

fn folder(path: &str, decision: FolderDecision, files: &[&str]) -> TrustedFolder {
    TrustedFolder {
        path: path.to_owned(),
        decision,
        files: files.iter().map(|file| (*file).to_owned()).collect(),
    }
}

pub fn trusted_folders_round_trip(make: &MakeStore) {
    let h = make(ManualClock::default().clock());
    let store = &*h.store;
    let files =
        |names: &[&str]| -> Vec<String> { names.iter().map(|name| (*name).to_owned()).collect() };
    let (trusted, rejected, edited) = ("/a", "/b", "/c/");

    assert!(store.trust_folder(trusted, &files(&[MCP_TOML])).unwrap());
    assert!(!store.trust_folder(trusted, &files(&[MCP_TOML])).unwrap());
    assert!(store.trust_folder(trusted, &files(&[INIT_LUA])).unwrap());
    assert!(store.cover_trusted_file(trusted, ENV_FILE).unwrap());
    assert!(!store.cover_trusted_file(trusted, ENV_FILE).unwrap());
    assert!(!store.cover_trusted_file(rejected, ENV_FILE).unwrap());
    assert!(store.reject_folder(rejected).unwrap());
    assert!(!store.reject_folder(rejected).unwrap());
    assert!(store.trust_folder(edited, &[]).unwrap());

    assert_eq!(
        store.trusted_folders().unwrap(),
        [
            folder(
                trusted,
                FolderDecision::Trusted,
                &[ENV_FILE, INIT_LUA, MCP_TOML]
            ),
            folder(rejected, FolderDecision::Rejected, &[]),
            folder(edited, FolderDecision::Trusted, &[]),
        ]
    );

    assert!(store.reject_folder(trusted).unwrap());
    assert!(store.trust_folder(rejected, &files(&[INIT_LUA])).unwrap());
    let missing = normalized("/missing");
    assert!(!store.forget_folder(std::slice::from_ref(&missing)).unwrap());
    assert!(store.forget_folder(&[missing, normalized("/c")]).unwrap());
    assert_eq!(
        store.trusted_folders().unwrap(),
        [
            folder(trusted, FolderDecision::Rejected, &[]),
            folder(rejected, FolderDecision::Trusted, &[INIT_LUA]),
        ]
    );
}

pub fn plugin_state_fenced_by_lease(make: &MakeStore) {
    let clock = ManualClock::default();
    let h = make(clock.clock());
    let store = &*h.store;
    let (id, lease) = published(store);

    assert_eq!(
        store.plugin_state_get(&lease, PLUGIN, PLUGIN_KEY).unwrap(),
        None
    );
    store
        .plugin_state_put(&lease, PLUGIN, PLUGIN_KEY, PLUGIN_VALUE)
        .unwrap();
    assert_eq!(
        store
            .plugin_state_get(&lease, PLUGIN, PLUGIN_KEY)
            .unwrap()
            .as_deref(),
        Some(PLUGIN_VALUE)
    );
    store
        .plugin_state_delete(&lease, PLUGIN, PLUGIN_KEY)
        .unwrap();
    assert_eq!(
        store.plugin_state_get(&lease, PLUGIN, PLUGIN_KEY).unwrap(),
        None
    );

    store
        .plugin_state_put(&lease, PLUGIN, PLUGIN_KEY, PLUGIN_VALUE)
        .unwrap();
    clock.advance(PAST_STALE);
    let thief = claim(store, &id);
    assert!(is_lease_lost(
        store.plugin_state_get(&lease, PLUGIN, PLUGIN_KEY)
    ));
    assert!(is_lease_lost(store.plugin_state_put(
        &lease,
        PLUGIN,
        PLUGIN_KEY,
        OTHER_VALUE
    )));
    assert!(is_lease_lost(
        store.plugin_state_delete(&lease, PLUGIN, PLUGIN_KEY)
    ));
    assert_eq!(
        store
            .plugin_state_get(&thief, PLUGIN, PLUGIN_KEY)
            .unwrap()
            .as_deref(),
        Some(PLUGIN_VALUE)
    );
}
