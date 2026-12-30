use super::{
    ABANDONED, CLOSED, DELETED, Failure, INITIAL_BACKOFF, MAX_INITIALIZE_ATTEMPTS, OUTCOME_UNKNOWN,
    PANICKED, Record, STALLED, SessionWriter, StoredSession, Target, WriterStatus, failure, forget,
};
use crate::calls::{CallSaver, ModelCall};
use crate::cancel::CancelToken;
use crate::journal::{JournalChange, JournalCommit, NESTED_CALL_DELAY, SessionJournal};
use crate::test_util::{GateCall, GateStore, HANG_GUARD, gated_writer, poll_until, stored_records};
use crate::{CallScope, EventSender, ToolDoneEvent, ToolOutput};
use futures_lite::future::{or, poll_once};
use makima_config::AgentConfig;
use makima_domain::conversation::ConversationState;
use makima_domain::id::{AgentId, MakimaId};
use makima_domain::{ModelId, Post, PostLevel, StoredTokenUsage};
use makima_providers::test_util::noise_image;
use makima_providers::{ContentBlock, ImageSource, Message, Role, TokenUsage, compress_image};
use makima_storage::checkpoint::CheckpointError;
use makima_storage::session_lock::{self, LockBeat, STALE_AFTER};
use makima_storage::session_state::StateChange;
use makima_storage::sessions::SessionError;
use makima_storage::sessions::{LegacyPlan, SESSIONS_DIR, SessionMeta, StoredPost, load_jsonl};
use makima_storage::store::{
    CwdKey, LeaseToken, NewSession, RecordIn, SqliteStore, Store, StoreError, StoreStatus,
    WRITE_BATCH_BYTES, contract::ManualClock, fault::FaultStore, install,
};
use makima_storage::{StateDir, StorageError};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs, mem,
    path::Path,
    process,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
use tempfile::TempDir;
use test_case::test_case;

const NEVER_ABANDONED: &str = "initialization never gave up";
const NEVER_DURABLE: &str = "the retried record never reached the store";
const MODEL: &str = "writer-test-model";
const CWD: &str = "/writer-test";
const INJECTED: &str = "injected store failure";
const LEGACY_VERSION: u32 = 2;
const ROOT_ALIAS: &str = "alias";
const BLOCKER: &str = "blocker";
const FOREIGN: &str = "foreign";
const OVERSIZED_BYTES: usize = 1 << 20;
/// Big appends queued behind a blocked write; three of them overflow one batch.
const QUEUED_BIG_APPENDS: usize = 6;
const BIG_OUTPUT_BYTES: usize = WRITE_BATCH_BYTES / 3;
const IMAGE_SIDE: u32 = 64;
const LEGACY_SUFFIXES: [&str; 5] = [
    ".jsonl",
    ".lock",
    ".lock.owner",
    "scan_cache.json",
    "cwd_latest.json",
];

fn output(id: &str) -> Record {
    Record::Out {
        id: id.into(),
        d: crate::ToolOutput::Plain(id.into()),
    }
}

fn session() -> StoredSession {
    StoredSession::new(ModelId::new(MODEL, MODEL), CWD)
}

/// A session the store under `root` has, so an empty append initializes its
/// writer.
fn stored_session(root: &Path) -> StoredSession {
    let mut session = session();
    session
        .save(&StateDir::from_path(root.to_path_buf()))
        .unwrap();
    session
}

fn state() -> (TempDir, StateDir) {
    let tmp = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(tmp.path().to_path_buf());
    (tmp, state)
}

fn injected() -> StoreError {
    StoreError::Io(INJECTED.into())
}

fn fork() -> Record {
    Record::Fork {
        agent: AgentId::generate(),
        target: None,
        note_id: MakimaId::generate(),
        note: "rewind".into(),
        conversation: ConversationState::fresh(None),
        input_draft: None,
        cleared_turns: Vec::new(),
    }
}

fn outputs(records: &[Value]) -> Vec<&Value> {
    records
        .iter()
        .filter(|record| record["t"] == "out")
        .collect()
}

fn journal() -> Arc<SessionJournal> {
    Arc::new(SessionJournal::from_session(&session()).unwrap())
}

/// A writer whose appends commit and then pass through `after`, which can
/// replace the ack with an error.
fn committing_writer(
    root: &Path,
    session: &StoredSession,
    after: impl FnMut() -> Result<(), StoreError> + Send + 'static,
) -> (SessionWriter, Arc<GateStore>) {
    let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(root).unwrap());
    let store = Arc::new(GateStore::new(inner, |_| Ok(())).after_append(after));
    let writer = SessionWriter::with_store(Arc::clone(&store) as Arc<dyn Store>, session);
    (writer, store)
}

/// Passes every call; fails the first `fail` appends with `error`.
fn failing_appends(
    fail: usize,
    error: StoreError,
) -> (
    impl FnMut(GateCall<'_>) -> Result<(), StoreError> + Send + 'static,
    Arc<AtomicUsize>,
) {
    let appends = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&appends);
    let gate = move |call: GateCall<'_>| match call {
        GateCall::Append(_) if counted.fetch_add(1, Ordering::SeqCst) < fail => Err(error.clone()),
        _ => Ok(()),
    };
    (gate, appends)
}

#[test_case(false; "fork")]
#[test_case(true; "recovery")]
fn failed_atomic_append_is_not_retried(recovery: bool) {
    smol::block_on(async {
        const FOLLOWING: &str = "following";
        let (tmp, dir) = state();
        let session = stored_session(tmp.path());
        let lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
        let (gate, appends) = failing_appends(1, injected());
        let (writer, store) = gated_writer(tmp.path(), &session, gate);
        writer.bind_publication_guard(Some(lease.publication_guard()));
        let next_seq = writer.append(Vec::new()).await.unwrap().next_seq;
        let published = store.load_all(&session.id.to_string()).unwrap().len();

        let receipt = if recovery {
            writer.append_recovery(
                vec![output("first"), output("second")],
                lease.publication_guard(),
            )
        } else {
            writer.append_fork(fork())
        };
        let error = receipt.await.unwrap_err();
        assert!(error.message.contains(INJECTED));
        assert_eq!(appends.load(Ordering::SeqCst), 1);
        assert_eq!(writer.status().unsaved_records, 0);

        let ack = writer.append(vec![output(FOLLOWING)]).await.unwrap();
        assert_eq!(ack.next_seq, next_seq + 1);
        let records = stored_records(&*store, &session, published);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["id"], FOLLOWING);
        assert_eq!(records[0]["seq"], next_seq);
        assert!(writer.status().error.is_none());
    });
}

#[test_case(false; "fork")]
#[test_case(true; "recovery")]
fn atomic_append_committed_before_transient_error_acks(recovery: bool) {
    smol::block_on(async {
        const FOLLOWING: &str = "following";
        let (tmp, dir) = state();
        let session = stored_session(tmp.path());
        let lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
        let armed = Arc::new(AtomicBool::new(false));
        let fail_once = Arc::clone(&armed);
        let (writer, store) = committing_writer(tmp.path(), &session, move || {
            match fail_once.swap(false, Ordering::SeqCst) {
                true => Err(injected()),
                false => Ok(()),
            }
        });
        writer.bind_publication_guard(Some(lease.publication_guard()));
        writer.append(Vec::new()).await.unwrap();
        let published = store.load_all(&session.id.to_string()).unwrap().len();
        armed.store(true, Ordering::SeqCst);

        let receipt = if recovery {
            writer.append_recovery(vec![output("first")], lease.publication_guard())
        } else {
            writer.append_fork(fork())
        };
        let next_seq = receipt.await.unwrap().next_seq;

        let ack = writer.append(vec![output(FOLLOWING)]).await.unwrap();
        assert_eq!(ack.next_seq, next_seq + 1);
        let records = stored_records(&*store, &session, published);
        assert_eq!(records.len(), 2);
        assert_eq!(records[1]["id"], FOLLOWING);
        let status = writer.status();
        assert_eq!(status.unsaved_records, 0);
        assert!(status.error.is_none());
    });
}

/// An atomic write that committed while neither its reply nor the journal
/// head comes back fails after a bounded number of attempts instead of
/// retrying forever; the next write reads the head first, so it lands right
/// after the committed records.
#[test]
fn atomic_write_of_unknown_outcome_fails_after_bounded_attempts() {
    smol::block_on(async {
        const FOLLOWING: &str = "following";
        const NEVER_FAILED: &str = "the atomic write of unknown outcome never failed";
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let broken = Arc::new(AtomicBool::new(false));
        let (gate_broken, after_broken) = (Arc::clone(&broken), Arc::clone(&broken));
        let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        let store = Arc::new(
            GateStore::new(inner, move |call| match call {
                GateCall::Head if gate_broken.load(Ordering::SeqCst) => Err(injected()),
                _ => Ok(()),
            })
            .after_append(move || match after_broken.load(Ordering::SeqCst) {
                true => Err(injected()),
                false => Ok(()),
            }),
        );
        let writer = SessionWriter::with_store(Arc::clone(&store) as Arc<dyn Store>, &session);
        writer.append(Vec::new()).await.unwrap();
        let published = store.load_all(&session.id.to_string()).unwrap().len();
        broken.store(true, Ordering::SeqCst);

        let error = or(writer.append_fork(fork()), async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{NEVER_FAILED}");
        })
        .await
        .unwrap_err();
        assert!(error.message.contains(OUTCOME_UNKNOWN));
        broken.store(false, Ordering::SeqCst);

        writer.append(vec![output(FOLLOWING)]).await.unwrap();
        let records = stored_records(&*store, &session, published);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["t"], "fork");
        assert_eq!(records[1]["id"], FOLLOWING);
        assert_eq!(records[1]["seq"], records[0]["seq"].as_u64().unwrap() + 1);
        assert_eq!(writer.status().unsaved_records, 0);
    });
}

/// The error a drain of `writer` is answered with while the store fails.
async fn drain_error(writer: &SessionWriter) -> CheckpointError {
    const NEVER_ANSWERED: &str = "the drain was never answered";
    or(writer.drain(), async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("{NEVER_ANSWERED}");
    })
    .await
    .unwrap_err()
}

/// The write already failed, or is being retried, when the drain arrives, so
/// the drain is not answered along with it.
#[test_case(false; "plain")]
#[test_case(true; "atomic")]
fn drain_behind_a_retried_write_reports_the_failure(atomic: bool) {
    smol::block_on(async {
        const NEVER_SENT: &str = "the write never reached the store";
        let tmp = tempfile::tempdir().unwrap();
        let (gate, appends) = failing_appends(usize::MAX, StoreError::Disconnected);
        let (writer, _store) = gated_writer(tmp.path(), &session(), gate);
        writer.append(Vec::new()).await.unwrap();
        let _receipt = match atomic {
            true => writer.append_fork(fork()),
            false => writer.append(vec![output("unsaved")]),
        };
        poll_until(HANG_GUARD, || {
            (appends.load(Ordering::SeqCst) > 0).then_some(())
        })
        .await
        .expect(NEVER_SENT);

        let error = drain_error(&writer).await.to_string();

        assert!(
            error.contains(&StoreError::Disconnected.to_string()),
            "{error}"
        );
        assert_eq!(writer.status().unsaved_records, 1, "the record is kept");
        writer.close().await.unwrap();
    });
}

/// After an atomic write of unknown outcome the writer reads the journal head
/// until the store answers. A drain that waits for it reports the failure.
#[test]
fn drain_while_the_journal_head_is_unreadable_reports_the_failure() {
    smol::block_on(async {
        const AFTER: &str = "after";
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let broken = Arc::new(AtomicBool::new(false));
        let gate_broken = Arc::clone(&broken);
        let (writer, store) = gated_writer(tmp.path(), &session, move |call| match call {
            GateCall::Head | GateCall::Append(_) if gate_broken.load(Ordering::SeqCst) => {
                Err(injected())
            }
            _ => Ok(()),
        });
        writer.append(Vec::new()).await.unwrap();
        broken.store(true, Ordering::SeqCst);
        let error = writer.append_fork(fork()).await.unwrap_err();
        assert!(error.message.contains(OUTCOME_UNKNOWN), "{error:?}");

        let error = drain_error(&writer).await.to_string();

        assert!(error.contains(INJECTED), "{error}");
        broken.store(false, Ordering::SeqCst);
        // A read that began before still fails, and answers this append. The
        // record stays and is written with the next attempt.
        let _ = writer.append(vec![output(AFTER)]).await;
        writer.settle().await.unwrap();
        let records = stored_records(&*store, &session, 0);
        assert_eq!(outputs(&records).last().unwrap()["id"], AFTER);
    });
}

#[test]
fn synchronous_receipt_wait_does_not_need_the_global_executor() {
    const ID: &str = "synchronous";
    let tmp = tempfile::tempdir().unwrap();
    let session = session();
    let (writer, store) = gated_writer(tmp.path(), &session, |_| Ok(()));
    let ack = smol::block_on(writer.append(vec![output(ID)])).unwrap();
    let records = stored_records(&*store, &session, 0);
    let stored = outputs(&records);
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0]["id"], ID);
    assert_eq!(stored[0]["seq"], ack.next_seq - 1);
    smol::block_on(writer.close()).unwrap();
}

#[test]
fn failed_receipt_retains_records_and_retries() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let session = session();
        let (release_retry, retry_gate) = flume::bounded(1);
        let mut failed = false;
        let (writer, store) = gated_writer(tmp.path(), &session, move |call| match call {
            GateCall::Append(_) if !failed => {
                failed = true;
                Err(injected())
            }
            GateCall::Append(_) => {
                retry_gate.recv().unwrap();
                Ok(())
            }
            _ => Ok(()),
        });
        let journal = journal();
        writer.attach_journal(&journal);
        assert!(writer.append(vec![output("first")]).await.is_err());
        let WriterStatus {
            unsaved_records,
            error,
            ..
        } = writer.status();
        assert_eq!(unsaved_records, 1);
        assert!(error.is_some());
        assert!(journal.persistence_error().is_some());
        journal.set_checkpoint_error(None);
        assert!(journal.persistence_error().is_some());

        release_retry.send(()).unwrap();
        writer.append(Vec::new()).await.unwrap();
        assert!(writer.status().error.is_none());
        assert!(journal.persistence_error().is_none());
        let records = stored_records(&*store, &session, 0);
        let stored = outputs(&records);
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0]["id"], "first");
    });
}

#[test]
fn failed_append_retries_without_another_append() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let session = session();
        let (release, released) = mpsc::channel::<()>();
        let mut appends = 0;
        let gate = move |call: GateCall<'_>| {
            if let GateCall::Append(_) = call {
                appends += 1;
                match appends {
                    1 => return Err(injected()),
                    2 => released.recv().unwrap(),
                    _ => {}
                }
            }
            Ok(())
        };
        let (writer, store) = gated_writer(tmp.path(), &session, gate);
        assert!(writer.append(vec![output("retried")]).await.is_err());
        assert!(writer.status().error.is_some());
        release.send(()).unwrap();
        poll_until(HANG_GUARD, || {
            (!outputs(&stored_records(&*store, &session, 0)).is_empty()).then_some(())
        })
        .await
        .expect(NEVER_DURABLE);
        writer.append(Vec::new()).await.unwrap();
        assert!(writer.status().error.is_none());
    });
}

#[test_case(StoreError::Disconnected; "disconnected")]
#[test_case(StoreError::Busy; "busy")]
#[test_case(StoreError::Sqlite(INJECTED.into()); "sqlite")]
#[test_case(injected(); "io")]
fn plain_appends_retry_past_attempt_limit(error: StoreError) {
    smol::block_on(async {
        const FAILED_APPENDS: usize = MAX_INITIALIZE_ATTEMPTS as usize * 2;
        const QUEUED: &str = "queued while failing";
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let (gate, appends) = failing_appends(FAILED_APPENDS, error);
        let (writer, store) = gated_writer(tmp.path(), &session, gate);
        writer.append(Vec::new()).await.unwrap();

        assert!(writer.append(vec![output(QUEUED)]).await.is_err());
        writer.settle().await.unwrap();

        assert_eq!(appends.load(Ordering::SeqCst), FAILED_APPENDS + 1);
        let records = stored_records(&*store, &session, 0);
        let stored = outputs(&records);
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0]["id"], QUEUED);
        let status = writer.status();
        assert_eq!(status.unsaved_records, 0);
        assert!(status.error.is_none());
    });
}

/// Nothing is left to cut from a small record, so the store is broken.
#[test]
fn small_append_refused_as_too_large_ends_the_writer() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let too_large = StoreError::TooLarge {
            bytes: OVERSIZED_BYTES,
            limit: OVERSIZED_BYTES - 1,
        };
        let (gate, appends) = failing_appends(usize::MAX, too_large.clone());
        let (writer, _store) = gated_writer(tmp.path(), &session, gate);
        writer.append(Vec::new()).await.unwrap();

        let error = writer.append(vec![output("huge")]).await.unwrap_err();

        assert!(error.message.contains(&too_large.to_string()), "{error:?}");
        assert!(writer.append(vec![output("later")]).await.is_err());
        assert_eq!(appends.load(Ordering::SeqCst), 1);
    });
}

/// Appends of at most `limit` payload bytes pass, whatever limit the store tells
/// the writer.
fn takes(limit: usize) -> impl FnMut(GateCall<'_>) -> Result<(), StoreError> + Send + 'static {
    move |call| match call {
        GateCall::Append(records) => {
            let bytes = records.iter().map(|record| record.payload.len()).sum();
            match bytes > limit {
                true => Err(StoreError::TooLarge { bytes, limit }),
                false => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

fn long_output(bytes: usize) -> Record {
    Record::Out {
        id: bytes.to_string(),
        d: ToolOutput::Plain("x".repeat(bytes).into()),
    }
}

fn prompt(bytes: usize) -> Record {
    Record::Msg {
        id: MakimaId::generate(),
        agent: AgentId::generate(),
        d: Message::user("x".repeat(bytes)),
    }
}

/// A call refused as too large says nothing about the records in it: each of
/// these fits alone, and must be saved as it is.
#[test_case(400 << 10, vec![long_output(300 << 10), long_output(200 << 10), long_output(100 << 10)] ; "large_outputs")]
#[test_case(300 << 10, vec![long_output(3 << 10); 200] ; "many_small_outputs")]
#[test_case(300 << 10, vec![prompt(3 << 10); 200] ; "nothing_to_cut")]
fn refused_call_is_split_before_a_record_is_cut(limit: usize, records: Vec<Record>) {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let (writer, store) = gated_writer(tmp.path(), &session, takes(limit));
        writer.append(Vec::new()).await.unwrap();
        let published = store.load_all(&session.id.to_string()).unwrap().len();
        let expected: Vec<_> = records.iter().map(|record| json!(record)).collect();

        writer.append(records).await.unwrap();

        let mut saved = stored_records(&*store, &session, published);
        for record in &mut saved {
            record.as_object_mut().unwrap().remove("seq");
        }
        assert!(saved == expected, "saved other records than were appended");
        assert_eq!(writer.status().unsaved_records, 0);
    });
}

/// A record that a store refuses alone costs what is cut from it, not the
/// records around it.
#[test]
fn refused_record_is_saved_smaller_and_the_writer_goes_on() {
    smol::block_on(async {
        const TAKES_BYTES: usize = OVERSIZED_BYTES / 8;
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let (writer, store) = gated_writer(tmp.path(), &session, takes(TAKES_BYTES));
        let refused = Record::Out {
            id: "refused".into(),
            d: ToolOutput::Plain("x".repeat(OVERSIZED_BYTES).into()),
        };

        writer
            .append(vec![output("before"), refused, output("after")])
            .await
            .unwrap();
        writer.append(vec![output("later")]).await.unwrap();

        let records = stored_records(&*store, &session, 0);
        let texts: Vec<_> = outputs(&records)
            .into_iter()
            .map(|record| {
                let text = record["d"]["Plain"]["text"].as_str().unwrap();
                (record["id"].as_str().unwrap(), text)
            })
            .collect();
        let [before, (refused, left), after, later] = texts.as_slice() else {
            panic!("expected every record once, got {texts:?}");
        };
        assert_eq!(
            [*before, *after, *later],
            ["before", "after", "later"].map(|id| (id, id))
        );
        assert_eq!(*refused, "refused");
        assert!(left.contains(&OVERSIZED_BYTES.to_string()), "{left:?}");
        let status = writer.status();
        assert_eq!(status.unsaved_records, 0);
        assert!(status.error.is_none());
    });
}

/// A timed-out append may have committed; the identical retry acks it once,
/// and an atomic write answers only once its outcome is known.
#[test_case(false; "before_commit")]
#[test_case(true; "after_commit")]
fn writer_retries_remote_timeout(committed: bool) {
    smol::block_on(async {
        const TIMEOUTS: usize = MAX_INITIALIZE_ATTEMPTS as usize + 1;
        const PLAIN: &str = "plain";
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let appends = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&appends);
        let timeout = move || {
            if counted.fetch_add(1, Ordering::SeqCst) % (TIMEOUTS + 1) < TIMEOUTS {
                Err(StoreError::Timeout)
            } else {
                Ok(())
            }
        };
        let (writer, store) = if committed {
            committing_writer(tmp.path(), &session, timeout)
        } else {
            gated_writer(tmp.path(), &session, move |call| match call {
                GateCall::Append(_) => timeout(),
                _ => Ok(()),
            })
        };
        writer.append(Vec::new()).await.unwrap();
        let published = store.load_all(&session.id.to_string()).unwrap().len();

        writer.append_fork(fork()).await.unwrap();
        assert!(writer.append(vec![output(PLAIN)]).await.is_err());
        writer.settle().await.unwrap();

        assert_eq!(appends.load(Ordering::SeqCst), 2 * (TIMEOUTS + 1));
        let records = stored_records(&*store, &session, published);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["t"], "fork");
        assert_eq!(records[1]["id"], PLAIN);
        let status = writer.status();
        assert_eq!(status.unsaved_records, 0);
        assert!(status.error.is_none());
    });
}

/// A backoff no test outlives: only the store's reconnect can end it.
const ENDLESS_BACKOFF: Duration = Duration::from_secs(3600);
const NEVER_CLEARED: &str = "the not-saved notice outlived the reconnect";

#[test_case(true; "reconnect_during_append_backoff")]
#[test_case(false; "reconnect_during_initialization_backoff")]
fn reconnect_ends_backoff_and_clears_not_saved_notice(initialized: bool) {
    smol::block_on(async {
        const QUEUED: &str = "queued while disconnected";
        let tmp = tempfile::tempdir().unwrap();
        let session = if initialized {
            stored_session(tmp.path())
        } else {
            session()
        };
        let sqlite: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        let fault = Arc::new(FaultStore::new(sqlite));
        let mut disconnected = false;
        let store = Arc::new(GateStore::new(
            Arc::clone(&fault) as Arc<dyn Store>,
            move |call| {
                let first_write = match call {
                    GateCall::Append(_) => initialized,
                    GateCall::Head | GateCall::Publish(_) => !initialized,
                    GateCall::Claim(_) | GateCall::Heartbeat(_) | GateCall::PluginState => false,
                };
                if first_write && !disconnected {
                    disconnected = true;
                    return Err(StoreError::Disconnected);
                }
                Ok(())
            },
        ));
        let writer = SessionWriter::spawn(
            HANG_GUARD,
            ENDLESS_BACKOFF,
            Target {
                store: Arc::clone(&store) as Arc<dyn Store>,
                state: None,
                session: session.clone(),
            },
        );
        let journal = journal();
        writer.attach_journal(&journal);
        if initialized {
            writer.append(Vec::new()).await.unwrap();
        }
        fault.set_status(Some(StoreStatus::Disconnected { since_ms: 0 }));

        let receipt = writer.append(vec![output(QUEUED)]);
        assert!(receipt.await.is_err());
        assert!(writer.status().error.is_some());
        assert!(journal.persistence_error().is_some());

        fault.set_status(None);
        poll_until(HANG_GUARD, || {
            journal.persistence_error().is_none().then_some(())
        })
        .await
        .expect(NEVER_CLEARED);
        let status = writer.status();
        assert_eq!(status.unsaved_records, 0);
        assert!(status.error.is_none());
        let records = stored_records(&*store, &session, 0);
        assert_eq!(outputs(&records).len(), 1);
    });
}

#[test_case(false; "lost_before_initialization")]
#[test_case(true; "lost_after_initialization")]
fn bound_publication_guard_fences_plain_appends(initialized: bool) {
    smol::block_on(async {
        let (tmp, dir) = state();
        let session = if initialized {
            stored_session(tmp.path())
        } else {
            session()
        };
        let lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
        let writer = SessionWriter::open_session(&dir, &session).unwrap();
        writer.bind_publication_guard(Some(lease.publication_guard()));
        if initialized {
            writer.append(Vec::new()).await.unwrap();
        }
        let store = dir.store().unwrap();
        let before = store.load_all(&session.id.to_string()).ok();
        lease.release().unwrap();
        let error = writer
            .clone()
            .append(vec![output("stale")])
            .await
            .unwrap_err();
        let lost = StoreError::LeaseLost {
            session_id: session.id.to_string(),
        };
        assert!(error.message.contains(&lost.to_string()));
        assert_eq!(store.load_all(&session.id.to_string()).ok(), before);
        forget(&dir, session.id).unwrap();
    });
}

#[derive(Clone, Copy)]
enum RootSpelling {
    ParentSegment,
    #[cfg(unix)]
    Symlink,
}

#[cfg_attr(unix, test_case(RootSpelling::Symlink; "symlink"))]
#[test_case(RootSpelling::ParentSegment; "parent_segment")]
fn two_spellings_of_one_root_share_a_writer(spelling: RootSpelling) {
    let (tmp, dir) = state();
    #[cfg(unix)]
    let links = tempfile::tempdir().unwrap();
    let alias = match spelling {
        RootSpelling::ParentSegment => {
            let child = tmp.path().join(ROOT_ALIAS);
            fs::create_dir(&child).unwrap();
            child.join("..")
        }
        #[cfg(unix)]
        RootSpelling::Symlink => {
            let link = links.path().join(ROOT_ALIAS);
            std::os::unix::fs::symlink(tmp.path(), &link).unwrap();
            link
        }
    };
    let aliased = StateDir::from_path(alias);
    let session = session();
    let writer = SessionWriter::open_session(&dir, &session).unwrap();
    let shared = SessionWriter::open_session(&aliased, &session).unwrap();
    assert!(Arc::ptr_eq(&writer.0, &shared.0));
    forget(&aliased, session.id).unwrap();
    let reopened = SessionWriter::open_session(&dir, &session).unwrap();
    assert!(!Arc::ptr_eq(&writer.0, &reopened.0));
    forget(&dir, session.id).unwrap();
}

#[test]
fn new_session_reaches_the_store_with_its_first_records() {
    smol::block_on(async {
        const FIRST: &str = "first";
        let tmp = tempfile::tempdir().unwrap();
        let session = session();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let (writer, store) = gated_writer(tmp.path(), &session, move |_| {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });

        writer.append(Vec::new()).await.unwrap();
        writer.settle().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        writer.append(vec![output(FIRST)]).await.unwrap();
        assert_eq!(outputs(&stored_records(&*store, &session, 0)).len(), 1);
    });
}

#[test]
fn initial_open_failure_retains_payload_and_retries_without_resubmission() {
    smol::block_on(async {
        const RETAINED: &str = "retained";
        let tmp = tempfile::tempdir().unwrap();
        let session = session();
        let (release_retry, retry_gate) = flume::bounded(1);
        let mut failed = false;
        let (writer, store) = gated_writer(tmp.path(), &session, move |call| match call {
            GateCall::Head if !failed => {
                failed = true;
                Err(injected())
            }
            GateCall::Head => {
                retry_gate.recv().unwrap();
                Ok(())
            }
            _ => Ok(()),
        });
        assert!(writer.append(vec![output(RETAINED)]).await.is_err());
        assert_eq!(writer.status().unsaved_records, 1);
        assert!(writer.status().error.is_some());
        release_retry.send(()).unwrap();
        writer.append(Vec::new()).await.unwrap();
        let records = stored_records(&*store, &session, 0);
        let stored = outputs(&records);
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0]["id"], RETAINED);
        assert!(writer.status().error.is_none());
    });
}

#[test]
fn initialization_stops_retrying_after_max_attempts() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&attempts);
        let (writer, _store) = gated_writer(tmp.path(), &session(), move |call| match call {
            GateCall::Head => {
                counted.fetch_add(1, Ordering::SeqCst);
                Err(injected())
            }
            _ => Ok(()),
        });
        assert!(writer.append(vec![output("retained")]).await.is_err());
        let abandoned = async {
            while !writer
                .append(Vec::new())
                .await
                .unwrap_err()
                .message
                .contains(ABANDONED)
            {}
        };
        or(abandoned, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{NEVER_ABANDONED}");
        })
        .await;
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            MAX_INITIALIZE_ATTEMPTS as usize
        );

        let error = writer.append(vec![output("later")]).await.unwrap_err();
        assert!(error.message.contains(ABANDONED));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            MAX_INITIALIZE_ATTEMPTS as usize
        );
        let status = writer.status();
        assert_eq!(status.unsaved_records, 2);
        assert!(status.error.unwrap().message.contains(ABANDONED));
        writer.close().await.unwrap();
    });
}

/// A session too large for one call is staged first. When its staged records
/// are gone by the time it is published, the next attempt stages them again.
#[test_case(1, None; "lost_once")]
#[test_case(usize::MAX, Some(ABANDONED); "lost_every_time")]
fn publication_without_its_staged_records_is_attempted_again(
    losses: usize,
    gives_up: Option<&str>,
) {
    smol::block_on(async {
        let (tmp, dir) = state();
        let mut session = session();
        for _ in 0..QUEUED_BIG_APPENDS {
            session.push_message(Message::user("x".repeat(BIG_OUTPUT_BYTES)));
        }
        let lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
        let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        let publications = Arc::new(AtomicUsize::new(0));
        let (staging, token, counted) = (
            Arc::clone(&inner),
            lease.lease().clone(),
            Arc::clone(&publications),
        );
        let gate = move |call: GateCall<'_>| {
            if let GateCall::Publish(_) = call
                && counted.fetch_add(1, Ordering::SeqCst) < losses
            {
                staging.publish_stage(&token, &token.session_id, 0, Vec::new())?;
            }
            Ok(())
        };
        let store = Arc::new(GateStore::new(inner, gate));
        let writer = SessionWriter::with_store(Arc::clone(&store) as Arc<dyn Store>, &session);
        writer.bind_publication_guard(Some(lease.publication_guard()));

        assert!(writer.append(vec![output("first")]).await.is_err());
        let settled = writer.settle().await;

        if let Some(reason) = gives_up {
            assert!(settled.unwrap_err().message.contains(reason));
            assert_eq!(
                publications.load(Ordering::SeqCst),
                MAX_INITIALIZE_ATTEMPTS as usize
            );
            return;
        }
        settled.unwrap();
        assert_eq!(publications.load(Ordering::SeqCst), losses + 1);
        let records = stored_records(&*store, &session, 0);
        let messages = records.iter().filter(|record| record["t"] == "msg");
        assert_eq!(messages.count(), QUEUED_BIG_APPENDS);
        assert_eq!(outputs(&records).len(), 1);
        assert!(writer.status().error.is_none());
    });
}

#[test]
fn coalesced_appends_split_at_batch_budget() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let (entered, writing) = flume::unbounded();
        let (release, gate) = flume::bounded(1);
        let (sizes_tx, sizes) = flume::unbounded();
        let mut blocked = false;
        let (writer, store) = gated_writer(tmp.path(), &session, move |call| {
            if let GateCall::Append(records) = call {
                let bytes: usize = records.iter().map(|record| record.payload.len()).sum();
                sizes_tx.send(bytes).unwrap();
                if !mem::replace(&mut blocked, true) {
                    entered.send(()).unwrap();
                    gate.recv().unwrap();
                }
            }
            Ok(())
        });
        writer.append(Vec::new()).await.unwrap();
        let blocker = writer.append(vec![output(BLOCKER)]);
        writing.recv_async().await.unwrap();
        let ids: Vec<String> = (0..QUEUED_BIG_APPENDS)
            .map(|index| format!("big-{index}"))
            .collect();
        let receipts: Vec<_> = ids
            .iter()
            .map(|id| {
                writer.append(vec![Record::Out {
                    id: id.as_str().into(),
                    d: crate::ToolOutput::Plain("x".repeat(BIG_OUTPUT_BYTES).into()),
                }])
            })
            .collect();

        release.send(()).unwrap();
        blocker.await.unwrap();
        for receipt in receipts {
            receipt.await.unwrap();
        }

        let batches: Vec<usize> = sizes.try_iter().skip(1).collect();
        assert!(batches.len() > 1, "{batches:?}");
        assert!(
            batches.iter().all(|bytes| *bytes <= WRITE_BATCH_BYTES),
            "{batches:?}"
        );
        let records = stored_records(&*store, &session, 0);
        let stored: Vec<&str> = outputs(&records)
            .iter()
            .map(|record| record["id"].as_str().unwrap())
            .collect();
        let expected: Vec<&str> = [BLOCKER]
            .into_iter()
            .chain(ids.iter().map(String::as_str))
            .collect();
        assert_eq!(stored, expected);
    });
}

fn big_outputs(prefix: &str) -> Vec<Record> {
    (0..QUEUED_BIG_APPENDS)
        .map(|index| Record::Out {
            id: format!("{prefix}-{index}"),
            d: crate::ToolOutput::Plain("x".repeat(BIG_OUTPUT_BYTES).into()),
        })
        .collect()
}

#[test]
fn one_append_over_batch_budget_goes_in_chunks() {
    smol::block_on(async {
        const PREFIX: &str = "big";
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let (sizes_tx, sizes) = flume::unbounded();
        let (writer, store) = gated_writer(tmp.path(), &session, move |call| {
            if let GateCall::Append(records) = call {
                let bytes: usize = records.iter().map(|record| record.payload.len()).sum();
                sizes_tx.send(bytes).unwrap();
            }
            Ok(())
        });
        writer.append(Vec::new()).await.unwrap();

        writer.append(big_outputs(PREFIX)).await.unwrap();

        let calls: Vec<usize> = sizes.try_iter().collect();
        assert!(calls.len() > 1, "{calls:?}");
        assert!(
            calls.iter().all(|bytes| *bytes <= WRITE_BATCH_BYTES),
            "{calls:?}"
        );
        let records = stored_records(&*store, &session, 0);
        let stored: Vec<&str> = outputs(&records)
            .iter()
            .map(|record| record["id"].as_str().unwrap())
            .collect();
        let expected: Vec<String> = (0..QUEUED_BIG_APPENDS)
            .map(|index| format!("{PREFIX}-{index}"))
            .collect();
        assert_eq!(stored, expected);
        assert_eq!(writer.status().unsaved_records, 0);
    });
}

/// An atomic write stays one store call; one the store refuses as too large
/// fails alone and the writer goes on.
#[test]
fn atomic_write_over_store_limit_fails_without_abandoning() {
    smol::block_on(async {
        const FOLLOWING: &str = "following";
        let (tmp, dir) = state();
        let session = stored_session(tmp.path());
        let lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
        let too_large = StoreError::TooLarge {
            bytes: WRITE_BATCH_BYTES + 1,
            limit: WRITE_BATCH_BYTES,
        };
        let refused = too_large.clone();
        let (writer, store) = gated_writer(tmp.path(), &session, move |call| match call {
            GateCall::Append(records)
                if records
                    .iter()
                    .map(|record| record.payload.len())
                    .sum::<usize>()
                    > WRITE_BATCH_BYTES =>
            {
                Err(refused.clone())
            }
            _ => Ok(()),
        });
        writer.bind_publication_guard(Some(lease.publication_guard()));
        writer.append(Vec::new()).await.unwrap();
        let published = store.load_all(&session.id.to_string()).unwrap().len();

        let error = writer
            .append_recovery(big_outputs("recovery"), lease.publication_guard())
            .await
            .unwrap_err();

        assert!(error.message.contains(&too_large.to_string()), "{error:?}");
        assert!(!error.message.contains(ABANDONED), "{error:?}");
        writer.append(vec![output(FOLLOWING)]).await.unwrap();
        let records = stored_records(&*store, &session, published);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["id"], FOLLOWING);
        assert_eq!(writer.status().unsaved_records, 0);
    });
}

fn viewed(id: &str, source: &ImageSource) -> Record {
    Record::Out {
        id: id.into(),
        d: ToolOutput::Image {
            source: source.clone(),
            text: id.into(),
        },
    }
}

/// Every image `store` holds for `session`, in the order of its records.
fn stored_images(store: &dyn Store, session: &StoredSession) -> Vec<ImageSource> {
    stored_records(store, session, 0)
        .into_iter()
        .flat_map(|record| match serde_json::from_value(record).unwrap() {
            Record::Out {
                d: ToolOutput::Image { source, .. },
                ..
            } => vec![source],
            Record::Msg { d, .. } => d
                .content
                .into_iter()
                .filter_map(|block| match block {
                    ContentBlock::Image { source } => Some(source),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        })
        .collect()
}

/// The store refuses a record over its limit however often it is sent, and a
/// refused append ends the writer: the session would lose all that follows.
/// So no way into the journal may let such an image through.
#[test]
fn image_over_the_store_limit_is_saved_smaller() {
    smol::block_on(async {
        let (tmp, dir) = state();
        let image = noise_image(IMAGE_SIDE, IMAGE_SIDE);
        let limit = image.data.len();
        let mut session = session();
        session.push_message(Message::user_with_images(
            String::new(),
            vec![image.clone()],
        ));
        let lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
        let gate = move |call: GateCall<'_>| {
            let sizes = |records: &[RecordIn]| -> Vec<usize> {
                records.iter().map(|record| record.payload.len()).collect()
            };
            let bytes = match call {
                // Published in calls of `WRITE_BATCH_BYTES`, far over this
                // limit, so only a record on its own can break it.
                GateCall::Publish(records) => sizes(records).into_iter().max().unwrap_or_default(),
                GateCall::Append(records) => sizes(records).iter().sum(),
                _ => 0,
            };
            match bytes > limit {
                true => Err(StoreError::TooLarge { bytes, limit }),
                false => Ok(()),
            }
        };
        let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        let store = Arc::new(GateStore::new(inner, gate).with_max_write_bytes(limit));
        let writer = SessionWriter::with_store(Arc::clone(&store) as Arc<dyn Store>, &session);
        writer.bind_publication_guard(Some(lease.publication_guard()));

        writer.append(vec![viewed("plain", &image)]).await.unwrap();
        writer
            .append_recovery(
                vec![viewed("first", &image), viewed("second", &image)],
                lease.publication_guard(),
            )
            .await
            .unwrap();

        let stored = stored_images(&*store, &session);
        assert_eq!(stored.len(), 4);
        for image in stored {
            assert!(image.data.len() < limit);
            assert!(compress_image(&image, limit).is_some(), "unreadable image");
        }
    });
}

/// A rewind names the message it goes back to. One that was too large to save
/// has to be there under its id, or the session could not be opened again.
#[test]
fn rewind_to_a_message_too_large_to_save_can_be_opened() {
    smol::block_on(async {
        const LIMIT: usize = 64 << 10;
        const CALL: &str = "large-call";
        let (tmp, dir) = state();
        let session = stored_session(tmp.path());
        let store = GateStore::new(dir.store().unwrap(), |_| Ok(()));
        install(&dir, Arc::new(store.with_max_write_bytes(LIMIT)));
        let writer = SessionWriter::open_session(&dir, &session).unwrap();
        let agent = session.id.to_string().parse().unwrap();
        let target = MakimaId::generate();
        let input = json!({ "items": vec![CALL; LIMIT] });
        let call = Record::Msg {
            id: target,
            agent,
            d: Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(CALL, CALL, input)],
                ..Default::default()
            },
        };

        writer.append(vec![call]).await.unwrap();
        writer
            .append_fork(Record::Fork {
                agent,
                target: Some(target),
                note_id: MakimaId::generate(),
                note: "rewind".into(),
                conversation: ConversationState::fresh(None),
                input_draft: None,
                cleared_turns: Vec::new(),
            })
            .await
            .unwrap();

        let opened = StoredSession::load(session.id, &dir).unwrap();
        let calls: Vec<_> = opened.messages()[0].tool_uses().collect();
        let [(CALL, CALL, input)] = calls.as_slice() else {
            panic!("expected the call, got {calls:?}");
        };
        assert!(input.is_object(), "{input:?}");
    });
}

/// Two images over the limit together are no reason to touch either when each
/// can go in a call of its own.
#[test]
fn image_the_store_can_take_is_saved_as_it_arrived() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let image = noise_image(IMAGE_SIDE, IMAGE_SIDE);
        let session = session();
        let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        let store = Arc::new(
            GateStore::new(inner, |_| Ok(())).with_max_write_bytes(image.data.len() * 3 / 2),
        );
        let writer = SessionWriter::with_store(Arc::clone(&store) as Arc<dyn Store>, &session);

        writer
            .append(vec![viewed("first", &image), viewed("second", &image)])
            .await
            .unwrap();

        let stored = stored_images(&*store, &session);
        assert_eq!(stored.len(), 2);
        assert!(stored.iter().all(|stored| *stored == image));
    });
}

/// Appends one record of another writer at the journal head under `lease`.
fn append_foreign(store: &dyn Store, lease: &LeaseToken) {
    let head = store.journal_head(&lease.session_id).unwrap().unwrap();
    let record = RecordIn {
        kind: "out".into(),
        payload: json!({"t": "out", "id": FOREIGN, "d": FOREIGN, "seq": head.next_seq}).to_string(),
    };
    store
        .append(lease, &lease.session_id, head.next_ord, vec![record])
        .unwrap();
}

/// After an atomic write fails with its outcome unclear, the records at its
/// place in the journal tell whether it landed, not the journal length:
/// another append may have moved the head past it either way.
#[test_case(true; "committed_then_another_append")]
#[test_case(false; "another_append_instead")]
fn atomic_outcome_is_read_from_the_records_it_wrote(committed: bool) {
    smol::block_on(async {
        const FOLLOWING: &str = "following";
        const FORK: &str = "fork";
        let (tmp, dir) = state();
        let session = stored_session(tmp.path());
        let lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
        let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        let armed = Arc::new(AtomicBool::new(false));
        let (gate_armed, after_armed) = (Arc::clone(&armed), Arc::clone(&armed));
        let (gate_store, after_store) = (Arc::clone(&inner), Arc::clone(&inner));
        let (gate_lease, after_lease) = (lease.lease().clone(), lease.lease().clone());
        let store = Arc::new(
            GateStore::new(inner, move |call| {
                if let GateCall::Append(_) = call
                    && !committed
                    && gate_armed.swap(false, Ordering::SeqCst)
                {
                    append_foreign(&*gate_store, &gate_lease);
                    return Err(injected());
                }
                Ok(())
            })
            .after_append(move || {
                if committed && after_armed.swap(false, Ordering::SeqCst) {
                    append_foreign(&*after_store, &after_lease);
                    return Err(injected());
                }
                Ok(())
            }),
        );
        let writer = SessionWriter::with_store(Arc::clone(&store) as Arc<dyn Store>, &session);
        writer.bind_publication_guard(Some(lease.publication_guard()));
        writer.append(Vec::new()).await.unwrap();
        let published = store.load_all(&session.id.to_string()).unwrap().len();
        armed.store(true, Ordering::SeqCst);

        let forked = writer.append_fork(fork()).await;
        assert_eq!(forked.is_ok(), committed, "{forked:?}");
        writer.append(vec![output(FOLLOWING)]).await.unwrap();

        let records = stored_records(&*store, &session, published);
        let stored: Vec<&str> = records
            .iter()
            .map(|record| match record["t"].as_str().unwrap() {
                "out" => record["id"].as_str().unwrap(),
                kind => kind,
            })
            .collect();
        let expected = match committed {
            true => vec![FORK, FOREIGN, FOLLOWING],
            false => vec![FOREIGN, FOLLOWING],
        };
        assert_eq!(stored, expected);
        assert_eq!(writer.status().unsaved_records, 0);
    });
}

/// Once a close is acknowledged, a request is refused at once even while the
/// actor is still winding down, instead of waiting for a reply forever.
#[test]
fn request_after_a_close_is_refused_before_the_actor_is_gone() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let target = Target {
            store: Arc::new(SqliteStore::open(tmp.path()).unwrap()),
            state: None,
            session: session(),
        };
        let (writer, mut actor) = SessionWriter::unstarted(HANG_GUARD, INITIAL_BACKOFF, &target);
        let closed = writer.close();
        assert!(!actor.receive().await);
        closed.await.unwrap();

        let refused = poll_once(writer.append(vec![output("late")])).await;

        let error = refused.expect("answered at once").unwrap_err();
        assert!(error.message.contains(CLOSED), "{error:?}");
        assert_eq!(writer.status().unsaved_records, 0);
    });
}

/// A store call that panics takes the actor down with it. What was queued
/// behind the call is answered, and the writer reports why it stopped.
#[test]
fn requests_queued_behind_a_panicking_store_call_are_answered() {
    smol::block_on(async {
        const NEVER_ANSWERED: &str = "a request behind the panic was never answered";
        let tmp = tempfile::tempdir().unwrap();
        let (entered, entering) = flume::bounded(1);
        let (release, released) = flume::bounded::<()>(1);
        let (writer, _store) = gated_writer(tmp.path(), &session(), move |call| {
            if let GateCall::Append(_) = call {
                entered.send(()).unwrap();
                released.recv().unwrap();
                panic!("{INJECTED}");
            }
            Ok(())
        });
        let writing = writer.append(vec![output("writing")]);
        entering.recv_async().await.unwrap();
        let queued = writer.append(vec![output("queued")]);
        release.send(()).unwrap();

        for receipt in [writing, queued, writer.close()] {
            let answer = or(receipt, async {
                smol::Timer::after(HANG_GUARD).await;
                panic!("{NEVER_ANSWERED}")
            });
            assert!(answer.await.unwrap_err().message.contains(CLOSED));
        }
        let error = writer.status().error.expect("the stop is reported");
        assert!(error.message.contains(PANICKED), "{error:?}");
    });
}

/// Another makima deletes a session while its owner stalls past staleness,
/// taking the stale lease over first. The owner's next beat is lost, and
/// its writer drops what it could not save instead of retrying forever.
#[test]
fn session_deleted_while_its_owner_stalled_is_lost_and_dropped() {
    smol::block_on(async {
        const UNSAVED: &str = "written after the delete";
        let (tmp, dir) = state();
        let clock = ManualClock::default();
        let sqlite = Arc::new(SqliteStore::open_with_clock(tmp.path(), clock.clock()).unwrap());
        let (gate, appends) = failing_appends(0, injected());
        let store: Arc<dyn Store> = Arc::new(GateStore::new(Arc::clone(&sqlite) as _, gate));
        install(&dir, Arc::clone(&store));
        let session = stored_session(tmp.path());
        let id = session.id.to_string();
        let mut owner = session_lock::claim(&dir, &session.id).unwrap().unwrap();
        let writer = SessionWriter::open_leased(&dir, &session, &mut owner).unwrap();
        writer.append(Vec::new()).await.unwrap();

        clock.advance(STALE_AFTER * 2);
        let deleter = store.claim(&id, process::id(), None).unwrap().unwrap();
        store.delete_session(&id, Some(&deleter)).unwrap();
        store.release(&deleter).unwrap();

        assert_eq!(owner.heartbeat().unwrap(), LockBeat::Lost);
        let error = writer.append(vec![output(UNSAVED)]).await.unwrap_err();
        assert!(error.message.contains(DELETED), "{error:?}");
        assert!(writer.settle().await.is_err());
        let status = writer.status();
        assert_eq!(status.unsaved_records, 0);
        assert!(status.error.unwrap().message.contains(DELETED));
        assert_eq!(appends.load(Ordering::SeqCst), 1);
        assert!(!store.open_elsewhere(&id, None).unwrap());
        assert!(store.journal_head(&id).unwrap().is_none());
    });
}

/// An error that came through the state files is the same error.
#[test_case(StoreError::Disconnected, Failure::Unreachable; "disconnected")]
#[test_case(StoreError::Timeout, Failure::Unreachable; "timeout")]
#[test_case(StoreError::Busy, Failure::Unreachable; "busy")]
#[test_case(injected(), Failure::Transient; "io")]
#[test_case(StoreError::OpenElsewhere, Failure::Transient; "open elsewhere")]
#[test_case(StoreError::LeaseLost { session_id: String::new() }, Failure::Terminal; "lease lost")]
#[test_case(StoreError::AppendConflict { session_id: String::new(), ord: 0 }, Failure::Terminal; "conflict")]
#[test_case(StoreError::TooLarge { bytes: 2, limit: 1 }, Failure::Terminal; "too large")]
#[test_case(StoreError::NotFound(String::new()), Failure::Deleted; "not found")]
fn a_store_error_is_retried_alike_however_it_arrives(error: StoreError, expected: Failure) {
    assert!(failure(&SessionError::Store(error.clone())) == expected);
    assert!(failure(&SessionError::Storage(StorageError::Store(error))) == expected);
}

/// A close during a retry's backoff stops the writer at once.
#[test_case(StoreError::Disconnected; "unreachable")]
#[test_case(injected(); "transient")]
fn close_ends_backoff(error: StoreError) {
    smol::block_on(async {
        const NEVER_CLOSED: &str = "the close waited out the backoff";
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        let (gate, _appends) = failing_appends(usize::MAX, error);
        let writer = SessionWriter::spawn(
            HANG_GUARD,
            ENDLESS_BACKOFF,
            Target {
                store: Arc::new(GateStore::new(inner, gate)),
                state: None,
                session: session.clone(),
            },
        );
        writer.append(Vec::new()).await.unwrap();
        assert!(writer.append(vec![output("retried")]).await.is_err());

        or(writer.close(), async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{NEVER_CLOSED}");
        })
        .await
        .unwrap();
        assert_eq!(writer.status().unsaved_records, 0);
    });
}

/// Whoever only asks how it went, such as a checkpoint, does not wait until the store is back.
#[test]
fn a_drain_during_backoff_hears_of_the_failure() {
    smol::block_on(async {
        const NEVER_TOLD: &str = "the drain waited for the retry";
        let tmp = tempfile::tempdir().unwrap();
        let session = session();
        let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        let (gate, _appends) = failing_appends(usize::MAX, injected());
        let writer = SessionWriter::spawn(
            HANG_GUARD,
            ENDLESS_BACKOFF,
            Target {
                store: Arc::new(GateStore::new(inner, gate)),
                state: None,
                session: session.clone(),
            },
        );
        writer.append(Vec::new()).await.unwrap();
        assert!(writer.append(vec![output("retried")]).await.is_err());

        let told = or(writer.drained(), async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{NEVER_TOLD}");
        });
        assert!(told.await.is_err());
        assert_eq!(writer.status().unsaved_records, 1);
        writer.close().await.unwrap();
    });
}

/// The writer's thread may be on its way out still.
#[test]
fn whatever_comes_right_after_a_close_is_refused() {
    const ROUNDS: usize = 100;
    const NEVER_ANSWERED: &str = "an append after the close got no answer";
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        for _ in 0..ROUNDS {
            let (writer, _store) = gated_writer(tmp.path(), &session(), |_| Ok(()));
            writer.append(Vec::new()).await.unwrap();
            writer.close().await.unwrap();
            let refused = or(writer.append(vec![output("late")]), async {
                smol::Timer::after(HANG_GUARD).await;
                panic!("{NEVER_ANSWERED}");
            });
            assert_eq!(refused.await.unwrap_err().message.as_ref(), CLOSED);
        }
    });
}

#[test]
fn stalled_write_is_flagged_until_it_completes() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let session = stored_session(tmp.path());
        let (entered, writing) = flume::unbounded();
        let (release, gate) = flume::bounded(1);
        let inner: Arc<dyn Store> = Arc::new(SqliteStore::open(tmp.path()).unwrap());
        let store = GateStore::new(inner, move |call| {
            if let GateCall::Append(_) = call {
                entered.send(()).unwrap();
                gate.recv().unwrap();
            }
            Ok(())
        });
        let writer = SessionWriter::spawn(
            Duration::ZERO,
            INITIAL_BACKOFF,
            Target {
                store: Arc::new(store),
                state: None,
                session: session.clone(),
            },
        );
        let journal = journal();
        writer.attach_journal(&journal);
        writer.append(Vec::new()).await.unwrap();
        assert!(journal.persistence_error().is_none());

        let receipt = writer.append(vec![output("stalled")]);
        writing.recv_async().await.unwrap();
        poll_until(HANG_GUARD, || {
            journal
                .persistence_error()
                .is_some_and(|error| error.contains(STALLED))
                .then_some(())
        })
        .await
        .expect("stall was never flagged");
        release.send(()).unwrap();
        receipt.await.unwrap();
        assert!(journal.persistence_error().is_none());
    });
}

#[test]
fn typed_root_child_compaction_posts_and_draft_reload() {
    smol::block_on(async {
        let (_tmp, dir) = state();
        let mut session = session();
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        session.save(&dir).unwrap();
        let child = AgentId::generate();
        let writer = SessionWriter::open_session(&dir, &session).unwrap();
        writer.append(Vec::new()).await.unwrap();
        let store = dir.store().unwrap();
        let id = session.id.to_string();
        let prefix = store.load_all(&id).unwrap();
        let original = MakimaId::generate();
        let summary = MakimaId::generate();
        let child_message = MakimaId::generate();
        let mut child_record = session.agents()[&root].clone();
        child_record.id = child;
        child_record.parent = Some(root);
        child_record.depth = 1;
        child_record.transcript_key = "child".into();
        child_record.created_seq = session.next_state_seq();
        child_record.updated_seq = session.next_state_seq();
        let records = vec![
            Record::Agent {
                seq: session.next_state_seq(),
                d: child_record,
            },
            Record::Msg {
                id: original,
                agent: root,
                d: Message::user("original".into()),
            },
            Record::Msg {
                id: child_message,
                agent: child,
                d: Message::user("child".into()),
            },
            Record::Compaction {
                agent: root,
                messages: vec![Message::user("summary".into())],
                ids: vec![summary],
                covered: Some(original),
                retained: Vec::new(),
            },
            Record::Post {
                d: StoredPost {
                    agent: None,
                    after_message: Some(original),
                    post: Post {
                        text: "post".into(),
                        level: PostLevel::Info,
                        agent: None,
                    },
                },
            },
            Record::Meta {
                title: session.title.clone(),
                parent: None,
                parent_recorded: true,
                message_count: 1,
                token_usage: session.token_usage,
                updated_at: session.updated_at,
                sequence_high_water: None,
                history_epochs: BTreeMap::new(),
                usage_by_model: HashMap::new(),
                legacy_config: None,
                meta: Box::new(SessionMeta {
                    input_draft: Some("draft".into()),
                    ..SessionMeta::default()
                }),
                legacy_plan: LegacyPlan::default(),
            },
            Record::History {
                agent: root,
                compacted: true,
                conversation: Some(ConversationState::new("root-conversation".into())),
            },
            Record::History {
                agent: child,
                compacted: true,
                conversation: Some(ConversationState::new("child-conversation".into())),
            },
        ];
        writer.append(records).await.unwrap();
        let stored = store.load_all(&id).unwrap();
        assert!(stored.starts_with(&prefix));
        let loaded = StoredSession::load(session.id, &dir).unwrap();
        assert_eq!(loaded.last_message_id(), Some(summary));
        assert_eq!(loaded.messages().len(), 1);
        assert_eq!(loaded.subagent_messages()["child"].len(), 1);
        assert_eq!(loaded.chat_message_ids(Some("child")), vec![child_message]);
        assert_eq!(loaded.posts()[0].after_message, Some(original));
        assert_eq!(loaded.meta.input_draft.as_deref(), Some("draft"));
        assert!(loaded.history_snapshot().compacted);
        assert_eq!(
            loaded.history_snapshot().conversation.unwrap().id.as_ref(),
            "root-conversation"
        );
        let child_history = loaded.subagent_history_snapshot("child").unwrap();
        assert!(child_history.compacted);
        assert_eq!(
            child_history.conversation.unwrap().id.as_ref(),
            "child-conversation"
        );
        assert!(
            loaded
                .context_events()
                .iter()
                .any(|event| event["id"] == json!(original))
        );
        forget(&dir, session.id).unwrap();
        let reopened = SessionWriter::open_session(&dir, &session).unwrap();
        reopened.append(Vec::new()).await.unwrap();
        assert_eq!(store.load_all(&id).unwrap(), stored);
    });
}

/// Puts `session` in the store as a v2 journal, the way the importer leaves
/// a v2 log.
fn publish_legacy(dir: &StateDir, session: &mut StoredSession) {
    session.save(dir).unwrap();
    let store = dir.store().unwrap();
    let id = session.id.to_string();
    let mut records: Vec<RecordIn> = store
        .load_all(&id)
        .unwrap()
        .into_iter()
        .map(|record| RecordIn {
            kind: serde_json::from_str::<Value>(&record.payload).unwrap()["t"]
                .as_str()
                .unwrap()
                .to_owned(),
            payload: record.payload,
        })
        .collect();
    let mut header: Value = serde_json::from_str(&records[0].payload).unwrap();
    header["v"] = json!(LEGACY_VERSION);
    records[0].payload = header.to_string();
    let lease = store.claim(&id, 0, None).unwrap().unwrap();
    store.delete_session(&id, Some(&lease)).unwrap();
    store.claim(&id, 0, Some(&lease)).unwrap();
    store
        .publish_session(
            &lease,
            NewSession {
                id,
                cwd: CwdKey::new(CWD),
                parent_id: None,
                model: serde_json::to_string(&session.model).unwrap(),
                log_version: LEGACY_VERSION,
                created_at: session.created_at,
            },
            0,
            records,
        )
        .unwrap();
    store.release(&lease).unwrap();
}

#[test]
fn first_writer_open_upgrades_v2_once() {
    const AFTER_MIGRATION: &str = "after-migration";
    let (_tmp, dir) = state();
    let mut session = session();
    publish_legacy(&dir, &mut session);
    let store = dir.store().unwrap();
    let id = session.id.to_string();
    let lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
    let legacy = StoredSession::load(session.id, &dir).unwrap();
    let writer = SessionWriter::open_session(&dir, &legacy).unwrap();
    writer.bind_publication_guard(Some(lease.publication_guard()));
    smol::block_on(writer.append(Vec::new())).unwrap();
    assert_eq!(store.journal_head(&id).unwrap().unwrap().log_version, 4);
    let migrated = store.load_all(&id).unwrap();
    let header: Value = serde_json::from_str(&migrated[0].payload).unwrap();
    assert_eq!(header["v"], 4);
    forget(&dir, session.id).unwrap();
    lease.release().unwrap();

    let lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
    let loaded = StoredSession::load(session.id, &dir).unwrap();
    let writer = SessionWriter::open_session(&dir, &loaded).unwrap();
    writer.bind_publication_guard(Some(lease.publication_guard()));
    smol::block_on(writer.append(vec![output(AFTER_MIGRATION)])).unwrap();
    assert!(store.load_all(&id).unwrap().starts_with(&migrated));
    let loaded = StoredSession::load(session.id, &dir).unwrap();
    assert!(loaded.calls().contains(AFTER_MIGRATION));
    forget(&dir, session.id).unwrap();
}

#[test]
fn appended_records_survive_close_and_reopen() {
    const FIRST: &str = "first";
    const SECOND: &str = "second";
    let (_tmp, dir) = state();
    let session = session();
    let writer = SessionWriter::open_session(&dir, &session).unwrap();
    let first_ack = smol::block_on(writer.append(vec![output(FIRST)])).unwrap();
    forget(&dir, session.id).unwrap();

    let reopened = StoredSession::load(session.id, &dir).unwrap();
    assert!(reopened.calls().contains(FIRST));
    let writer = SessionWriter::open_session(&dir, &reopened).unwrap();
    let second_ack = smol::block_on(writer.append(vec![output(SECOND)])).unwrap();
    assert_eq!(second_ack.next_seq, first_ack.next_seq + 1);
    forget(&dir, session.id).unwrap();

    let reopened = StoredSession::load(session.id, &dir).unwrap();
    assert_eq!(reopened.calls().len(), 2);
    assert!(reopened.calls().contains(FIRST));
    assert!(reopened.calls().contains(SECOND));
}

#[test]
fn lease_handoff_reopens_journal_and_preserves_record_order() {
    const FIRST: &str = "first";
    const OTHER_OWNER: &str = "another owner's longer record";
    const LAST: &str = "last";
    smol::block_on(async {
        let (_tmp, dir) = state();
        let session = session();
        let id = session.id;
        let mut first_lease = session_lock::claim(&dir, &id).unwrap().unwrap();
        let first = SessionWriter::open_leased(&dir, &session, &mut first_lease).unwrap();
        let shared = SessionWriter::open_leased(&dir, &session, &mut first_lease).unwrap();
        assert!(Arc::ptr_eq(&first.0, &shared.0));
        let first_ack = first.append(vec![output(FIRST)]).await.unwrap();
        first_lease.release().unwrap();

        let other_lease = session_lock::claim(&dir, &id).unwrap().unwrap();
        let stored = StoredSession::load(id, &dir).unwrap();
        let other = SessionWriter::with_store(dir.store().unwrap(), &stored);
        other
            .append_owned(vec![output(OTHER_OWNER)], other_lease.publication_guard())
            .await
            .unwrap();
        other.close().await.unwrap();
        other_lease.release().unwrap();
        let store = dir.store().unwrap();
        let prefix = store.load_all(&id.to_string()).unwrap();

        let mut lease = session_lock::claim(&dir, &id).unwrap().unwrap();
        let stored = StoredSession::load(id, &dir).unwrap();
        let reopened = SessionWriter::open_leased(&dir, &stored, &mut lease).unwrap();
        assert!(!Arc::ptr_eq(&first.0, &reopened.0));
        let last_ack = reopened.append(vec![output(LAST)]).await.unwrap();
        assert_eq!(last_ack.next_seq, first_ack.next_seq + 2);
        lease.release().unwrap();

        assert!(
            store
                .load_all(&id.to_string())
                .unwrap()
                .starts_with(&prefix)
        );
        let records = stored_records(&*store, &stored, 0);
        let records = outputs(&records);
        assert_eq!(records.len(), 3);
        for (offset, (record, name)) in records.iter().zip([FIRST, OTHER_OWNER, LAST]).enumerate() {
            assert_eq!(record["id"], name);
            assert_eq!(record["seq"], first_ack.next_seq - 1 + offset as u64);
        }
        let loaded = StoredSession::load(id, &dir).unwrap();
        assert_eq!(loaded.calls().len(), records.len());
    });
}

#[test]
fn explicitly_forgotten_session_can_be_recreated() {
    const ID: &str = "recreated";
    let (_tmp, dir) = state();
    let session = session();
    smol::block_on(
        SessionWriter::open_session(&dir, &session)
            .unwrap()
            .append(vec![output(ID)]),
    )
    .unwrap();
    super::delete(&dir, session.id).unwrap();
    smol::block_on(
        SessionWriter::open_session(&dir, &session)
            .unwrap()
            .append(vec![output(ID)]),
    )
    .unwrap();
    assert_eq!(
        StoredSession::load(session.id, &dir).unwrap().id,
        session.id
    );
}

#[test_case(false; "initializing")]
#[test_case(true; "writing")]
fn close_resolves_queued_append_receipts(initialized: bool) {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let (entered, blocked) = flume::bounded(1);
        let (release, wait) = flume::bounded(1);
        let (writer, _store) = gated_writer(tmp.path(), &session(), move |call| {
            let gated = match call {
                GateCall::Head => !initialized,
                GateCall::Append(_) => initialized,
                GateCall::Publish(_)
                | GateCall::Claim(_)
                | GateCall::Heartbeat(_)
                | GateCall::PluginState => false,
            };
            if !gated {
                return Ok(());
            }
            entered.send(()).unwrap();
            wait.recv().unwrap();
            if initialized { Ok(()) } else { Err(injected()) }
        });
        let first = writer.append(vec![output("first")]);
        blocked.recv_timeout(HANG_GUARD).unwrap();
        let close = writer.close();
        let late = writer.append(Vec::new());
        release.send(()).unwrap();
        assert_eq!(first.await.is_ok(), initialized);
        close.await.unwrap();
        let error = or(async { late.await.err() }, async {
            smol::Timer::after(HANG_GUARD).await;
            None
        })
        .await
        .unwrap();
        assert_eq!(error.message.as_ref(), CLOSED);
        assert_eq!(writer.status().unsaved_records, 0);
    });
}

#[test]
fn blocked_store_does_not_hold_status_or_admission_locks() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let (entered, blocked) = flume::unbounded();
        let (release, wait) = flume::unbounded();
        let (writer, _store) = gated_writer(tmp.path(), &session(), move |call| {
            if let GateCall::Append(_) = call {
                entered.send(()).unwrap();
                wait.recv().unwrap();
            }
            Ok(())
        });
        let first = writer.append(vec![output("first")]);
        assert_eq!(writer.status().unsaved_records, 1);
        blocked.recv_async().await.unwrap();
        assert_eq!(writer.status().unsaved_records, 1);
        let journal = SessionJournal::from_session(&session()).unwrap();
        let before = journal.snapshot().revision;
        journal
            .commit(JournalCommit {
                changes: vec![JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Plugin {
                        key: "writer-test".into(),
                        version: 1,
                        value: Some(json!(true)),
                    },
                }],
                ..JournalCommit::default()
            })
            .unwrap();
        assert!(journal.snapshot().revision > before);
        let second = writer.append(vec![output("second")]);
        release.send(()).unwrap();
        first.await.unwrap();
        blocked.recv_async().await.unwrap();
        release.send(()).unwrap();
        second.await.unwrap();
    });
}

#[test]
fn enqueue_order_does_not_depend_on_receipt_poll_order() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let session = session();
        let (writer, store) = gated_writer(tmp.path(), &session, |_| Ok(()));
        let first = writer.append(vec![output("first")]);
        let second = writer.append(vec![output("second")]);
        second.await.unwrap();
        first.await.unwrap();
        let records = stored_records(&*store, &session, 0);
        let records = outputs(&records);
        assert_eq!(records[0]["id"], "first");
        assert_eq!(records[1]["id"], "second");
        assert_eq!(
            records[1]["seq"].as_u64(),
            records[0]["seq"].as_u64().map(|seq| seq + 1)
        );
    });
}

/// What can end the wait of a record that is in no hurry.
#[derive(Clone, Copy)]
enum Wake {
    Record,
    Atomic,
    Drain,
    Settle,
    /// Its own due time.
    Due,
    /// The last handle goes, as when a session closes.
    Dropped,
}

/// It is written in one go with what is queued behind it, in the order of the
/// queue, and nothing leaves it behind.
#[test_case(Wake::Record, 1 ; "another_record")]
#[test_case(Wake::Atomic, 2 ; "an_atomic_write_after_it")]
#[test_case(Wake::Drain, 1 ; "a_drain")]
#[test_case(Wake::Settle, 1 ; "a_settle")]
#[test_case(Wake::Due, 1 ; "its_due_time")]
#[test_case(Wake::Dropped, 1 ; "the_last_handle")]
fn records_that_can_wait_are_written_together(wake: Wake, writes: usize) {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let session = session();
        let (appended, appends) = flume::unbounded();
        let (writer, store) = gated_writer(tmp.path(), &session, move |call| {
            if let GateCall::Append(records) = call {
                let _ = appended.send(records.len());
            }
            Ok(())
        });
        writer.append(Vec::new()).await.unwrap();
        let due = match wake {
            Wake::Due => Instant::now() + INITIAL_BACKOFF,
            _ => Instant::now() + 2 * HANG_GUARD,
        };
        let first = writer.append_by(vec![output("first")], due);
        let early = appends.recv_timeout(INITIAL_BACKOFF);
        assert!(early.is_err() || matches!(wake, Wake::Due), "{early:?}");
        let second = writer.append_by(vec![output("second")], due);
        match wake {
            Wake::Record => drop(writer.append(vec![output("third")])),
            Wake::Atomic => drop(writer.append_fork(fork())),
            Wake::Drain => drop(writer.append(Vec::new())),
            Wake::Settle => writer.settle().await.unwrap(),
            Wake::Due => {}
            Wake::Dropped => drop(writer),
        }
        let saved = async {
            first.await.unwrap();
            second.await.unwrap();
        };
        or(saved, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{NEVER_DURABLE}");
        })
        .await;
        let records = stored_records(&*store, &session, 0);
        let ids: Vec<_> = outputs(&records).iter().map(|out| &out["id"]).collect();
        assert!(ids.starts_with(&[&json!("first"), &json!("second")]));
        if !matches!(wake, Wake::Due) {
            let written = || (appends.len() == writes).then_some(());
            poll_until(HANG_GUARD, written).await.expect(NEVER_DURABLE);
        }
    });
}

/// The records before the mark are saved, so later ones that wait do not hold
/// back its answer, nor does it hurry them.
#[test]
fn a_mark_waits_only_for_the_records_before_it() {
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let session = session();
        let (appended, appends) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let (writer, _store) = gated_writer(tmp.path(), &session, move |call| {
            if let GateCall::Append(_) = call {
                let _ = appended.send(());
                let _ = released.recv_timeout(HANG_GUARD);
            }
            Ok(())
        });
        writer.append(Vec::new()).await.unwrap();
        let first = writer.append(vec![output("first")]);
        appends.recv_timeout(HANG_GUARD).expect(NEVER_DURABLE);
        let mark = writer.mark_in_passing();
        drop(writer.append_by(vec![output("second")], Instant::now() + 2 * HANG_GUARD));
        release.send(()).unwrap();
        let saved = first.await.unwrap();
        let marked = or(mark, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{NEVER_DURABLE}");
        })
        .await;
        assert_eq!(marked.unwrap(), saved);
        assert!(appends.is_empty());
    });
}

/// A script that makes many calls, one after the other, does not write to the
/// disk for each of them, also while a client watches and wants to know what is
/// saved. The end of the script takes all of them along.
#[test_case(false ; "alone")]
#[test_case(true ; "watched")]
fn the_calls_of_a_script_are_saved_in_few_writes(is_watched: bool) {
    const CALLS: usize = 500;
    const SCRIPT: &str = "script";
    smol::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let session = session();
        let (appended, appends) = flume::unbounded();
        let (writer, store) = gated_writer(tmp.path(), &session, move |call| {
            if let GateCall::Append(_) = call {
                let _ = appended.send(());
            }
            Ok(())
        });
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal.bind_writer(writer).unwrap();
        let mut watcher = match is_watched {
            true => Some(journal.subscribe(None, &(), drop).await.unwrap()),
            false => None,
        };
        let run = CancelToken::none();
        let script = Arc::new(CallScope::new(
            ModelCall {
                saver: Some(CallSaver::new(
                    Arc::clone(&journal),
                    None,
                    &AgentConfig::default(),
                )),
                ..ModelCall::stub(SCRIPT, SCRIPT)
            },
            &run,
        ));
        let mut writes = 0;
        let start = Instant::now();
        for _ in 0..CALLS {
            let spec = ModelCall::stub(SCRIPT, SCRIPT).spec;
            let call = CallScope::nested(Some(&script), spec, &EventSender::unheard(), &run);
            call.settle(ToolDoneEvent::error(call.feed().call().clone(), "done"));
            if let Some(watcher) = &mut watcher {
                while watcher.try_next().is_some() {}
            }
            // The next call takes a moment, in which the writer can write.
            writes += usize::from(appends.recv_timeout(INITIAL_BACKOFF).is_ok());
        }
        script.settle(ToolDoneEvent::error(SCRIPT, "done"));
        let saved = || {
            let records = stored_records(&*store, &session, 0);
            let calls = records.iter().filter(|record| record["t"] == "call");
            (calls.count() == 2 * (CALLS + 1)).then_some(())
        };
        poll_until(HANG_GUARD, saved).await.expect(NEVER_DURABLE);
        writes += appends.len();
        // One for each delay, and those of the start and the end of the script. What a watcher asks
        // parts the records of each in two, as its answer counts only those before it.
        let delays = start.elapsed().div_duration_f64(NESTED_CALL_DELAY) as usize;
        let writes_each = if is_watched { 2 } else { 1 };
        let most = (delays + 2) * writes_each;
        assert!(writes <= most, "{writes} writes, expected {most} at most");
    });
}

/// Every record kind written through the writer loads back from the store
/// exactly as the same lines load from a JSONL log.
#[test]
fn journal_round_trip_all_record_kinds() {
    smol::block_on(async {
        let (_tmp, dir) = state();
        let mut session = session();
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let mut lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
        let writer = SessionWriter::open_leased(&dir, &session, &mut lease).unwrap();
        let first = MakimaId::generate();
        let mut child = session.agents()[&root].clone();
        child.id = AgentId::generate();
        child.parent = Some(root);
        child.depth = 1;
        child.transcript_key = "child".into();
        child.created_seq = session.next_state_seq();
        child.updated_seq = session.next_state_seq();
        let model = ModelId::new(MODEL, MODEL);
        writer
            .append(vec![
                Record::Msg {
                    id: first,
                    agent: root,
                    d: Message::user("first".into()),
                },
                output("tool"),
                Record::Title {
                    title: "round trip".into(),
                },
                Record::Draft {
                    agent: None,
                    text: Some("draft".into()),
                    images: Vec::new(),
                    keeps_images: false,
                },
                Record::Usage {
                    token_usage: TokenUsage::default(),
                    usage_by_model: HashMap::from([(model, StoredTokenUsage::default())]),
                },
            ])
            .await
            .unwrap();
        writer
            .append(vec![
                Record::group(vec![
                    Record::Msg {
                        id: MakimaId::generate(),
                        agent: root,
                        d: Message::user("grouped".into()),
                    },
                    Record::Post {
                        d: StoredPost {
                            agent: None,
                            after_message: Some(first),
                            post: Post {
                                text: "post".into(),
                                level: PostLevel::Info,
                                agent: None,
                            },
                        },
                    },
                ])
                .unwrap(),
                Record::Compaction {
                    agent: root,
                    messages: vec![Message::user("summary".into())],
                    ids: vec![MakimaId::generate()],
                    covered: Some(first),
                    retained: Vec::new(),
                },
            ])
            .await
            .unwrap();
        writer
            .append_agent_revision(Record::Agent {
                seq: session.next_state_seq(),
                d: child,
            })
            .await
            .unwrap();
        writer
            .append_fork(Record::Fork {
                agent: root,
                target: Some(first),
                note_id: MakimaId::generate(),
                note: "rewind".into(),
                conversation: ConversationState::fresh(None),
                input_draft: None,
                cleared_turns: Vec::new(),
            })
            .await
            .unwrap();

        let loaded = StoredSession::load(session.id, &dir).unwrap();
        let mut jsonl = Vec::new();
        for record in dir
            .store()
            .unwrap()
            .load_all(&session.id.to_string())
            .unwrap()
        {
            jsonl.extend_from_slice(record.payload.as_bytes());
            jsonl.push(b'\n');
        }
        let expected: StoredSession = load_jsonl(&jsonl, CWD).unwrap();
        assert_eq!(loaded.id, expected.id);
        assert_eq!(loaded.title, expected.title);
        assert_eq!(
            serde_json::to_value(loaded.messages()).unwrap(),
            serde_json::to_value(expected.messages()).unwrap()
        );
        assert_eq!(loaded.context_events(), expected.context_events());
        assert_eq!(
            loaded.calls().iter().map(|(id, _)| id).collect::<Vec<_>>(),
            expected
                .calls()
                .iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>()
        );
        assert_eq!(loaded.posts(), expected.posts());
        assert_eq!(loaded.agents(), expected.agents());
        assert_eq!(loaded.agent_revisions(), expected.agent_revisions());
        assert_eq!(loaded.usage_by_model(), expected.usage_by_model());
        assert_eq!(loaded.sequence_high_water(), expected.sequence_high_water());
        assert_eq!(
            serde_json::to_value(&loaded.meta).unwrap(),
            serde_json::to_value(&expected.meta).unwrap()
        );
        lease.release().unwrap();
    });
}

fn legacy_files(dir: &Path) -> Vec<String> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| LEGACY_SUFFIXES.iter().any(|suffix| name.ends_with(suffix)))
        .collect()
}

#[test]
fn no_legacy_files_written() {
    smol::block_on(async {
        let (tmp, dir) = state();
        let mut session = session();
        session.bind_root_id(AgentId::generate()).unwrap();
        let mut lease = session_lock::claim(&dir, &session.id).unwrap().unwrap();
        let writer = SessionWriter::open_leased(&dir, &session, &mut lease).unwrap();
        writer.append(vec![output("created")]).await.unwrap();
        writer.append_fork(fork()).await.unwrap();
        assert_eq!(StoredSession::list(CWD, &dir).unwrap().len(), 1);
        assert_eq!(StoredSession::list_all(&dir).unwrap().len(), 1);
        super::delete(&dir, session.id).unwrap();
        lease.release().unwrap();

        assert!(StoredSession::list_all(&dir).unwrap().is_empty());
        assert_eq!(
            legacy_files(&tmp.path().join(SESSIONS_DIR)),
            Vec::<String>::new()
        );
    });
}
