use super::{
    ABANDONED, CLOSED, MAX_INITIALIZE_ATTEMPTS, OpenedSessionIo, Record, STALLED, SessionFile,
    SessionIo, SessionWriter, StoredSession, WriterStatus, forget, open_log,
};
use crate::journal::{JournalChange, JournalCommit, SessionJournal};
use crate::test_util::{GateIo, GatedCall, HANG_GUARD, poll_until};
use futures_lite::future::or;
use makima_domain::ModelId;
use makima_domain::conversation::ConversationState;
use makima_domain::id::{AgentId, MakimaId};
use makima_providers::Message;
use makima_storage::session_lock;
use makima_storage::session_state::StateChange;
use makima_storage::sessions::encode_records;
use serde_json::{Value, json};
use std::{
    fs::{create_dir, read, remove_file, write},
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};
use test_case::test_case;

const DISK_FULL: i32 = libc::ENOSPC;
const NEVER_ABANDONED: &str = "initialization never gave up";

fn output(id: &str) -> Record {
    Record::Out {
        id: id.into(),
        d: crate::ToolOutput::Plain(id.into()),
    }
}

struct FakeIo {
    bytes: Arc<Mutex<Vec<u8>>>,
    fail_write: bool,
    fail_sync: bool,
    partial: bool,
    synced: flume::Sender<()>,
    retry_gate: Option<flume::Receiver<()>>,
}

impl SessionIo for FakeIo {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.partial {
            self.partial = false;
            let count = bytes.len().min(3);
            self.bytes
                .lock()
                .unwrap()
                .extend_from_slice(&bytes[..count]);
            return Ok(count);
        }
        if self.fail_write {
            self.fail_write = false;
            return Err(io::Error::from_raw_os_error(DISK_FULL));
        }
        if !self.fail_sync
            && let Some(gate) = self.retry_gate.take()
        {
            gate.recv().unwrap();
        }
        self.bytes.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn sync(&mut self) -> io::Result<()> {
        if self.fail_sync {
            self.fail_sync = false;
            return Err(io::Error::from_raw_os_error(DISK_FULL));
        }
        if let Some(gate) = self.retry_gate.take() {
            gate.recv().unwrap();
        }
        let _ = self.synced.send(());
        Ok(())
    }

    fn position(&mut self) -> io::Result<u64> {
        Ok(self.bytes.lock().unwrap().len() as u64)
    }

    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.bytes.lock().unwrap().truncate(len as usize);
        Ok(())
    }
}

#[test_case(false, false; "fork_partial_write")]
#[test_case(true, false; "fork_fsync")]
#[test_case(false, true; "recovery_partial_write")]
#[test_case(true, true; "recovery_fsync")]
fn failed_atomic_append_rolls_back_without_retrying(fail_sync: bool, recovery: bool) {
    smol::block_on(async {
        const PREFIX: &[u8] = b"{\"t\":\"out\",\"id\":\"prior\",\"seq\":7,\"d\":\"prior\"}\n";
        const NEXT_SEQ: u64 = 8;
        const FOLLOWING: &str = "following";
        let bytes = Arc::new(Mutex::new(PREFIX.to_vec()));
        let (synced, durable) = flume::unbounded();
        let session_id = MakimaId::generate();
        let writer = SessionWriter::with_io(
            session_id,
            FakeIo {
                bytes: Arc::clone(&bytes),
                fail_write: !fail_sync,
                fail_sync,
                partial: !fail_sync,
                synced,
                retry_gate: None,
            },
            NEXT_SEQ,
        );
        let dir = tempfile::tempdir().unwrap();
        let lease = session_lock::claim(dir.path(), &session_id)
            .unwrap()
            .unwrap();
        let receipt = if recovery {
            writer.append_recovery(
                vec![output("first"), output("second")],
                lease.publication_guard(),
            )
        } else {
            writer.append_fork(Record::Fork {
                agent: AgentId::generate(),
                target: None,
                note_id: MakimaId::generate(),
                note: "rewind".into(),
                conversation: ConversationState::fresh(None),
                input_draft: None,
                cleared_turns: Vec::new(),
            })
        };
        let error = receipt.await.unwrap_err();
        assert_eq!(
            error.message.as_ref(),
            io::Error::from_raw_os_error(DISK_FULL).to_string()
        );
        assert_eq!(bytes.lock().unwrap().as_slice(), PREFIX);
        assert!(durable.try_recv().is_ok());
        assert_eq!(writer.status().unsaved_records, 0);

        let ack = writer.append(vec![output(FOLLOWING)]).await.unwrap();
        assert_eq!(ack.next_seq, NEXT_SEQ + 1);
        let bytes = bytes.lock().unwrap();
        assert_eq!(&bytes[..PREFIX.len()], PREFIX);
        let record: Value = serde_json::from_slice(&bytes[PREFIX.len()..]).unwrap();
        assert_eq!(record["id"], FOLLOWING);
        assert_eq!(record["seq"], NEXT_SEQ);
        assert!(writer.status().error.is_none());
    });
}

#[test]
fn synchronous_receipt_wait_does_not_need_the_global_executor() {
    let bytes = Arc::new(Mutex::new(Vec::new()));
    let (synced, _) = flume::unbounded();
    let writer = SessionWriter::with_io(
        MakimaId::generate(),
        FakeIo {
            bytes: Arc::clone(&bytes),
            fail_write: false,
            fail_sync: false,
            partial: false,
            synced,
            retry_gate: None,
        },
        0,
    );
    const ID: &str = "synchronous";
    let ack = smol::block_on(writer.append(vec![output(ID)])).unwrap();
    assert_eq!(ack.next_seq, 1);
    let record: Value = serde_json::from_slice(&bytes.lock().unwrap()).unwrap();
    assert_eq!(record["id"], ID);
    assert_eq!(record["seq"], 0);
    smol::block_on(writer.close()).unwrap();
}

#[test_case(true, false, false; "enospc")]
#[test_case(false, true, false; "fsync")]
#[test_case(true, false, true; "partial_write")]
fn failed_receipt_retains_records_and_retries(fail_write: bool, fail_sync: bool, partial: bool) {
    smol::block_on(async {
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let (synced, durable) = flume::unbounded();
        let (release_retry, retry_gate) = flume::bounded(1);
        let writer = SessionWriter::with_io(
            MakimaId::generate(),
            FakeIo {
                bytes: Arc::clone(&bytes),
                fail_write,
                fail_sync,
                partial,
                synced,
                retry_gate: Some(retry_gate),
            },
            0,
        );
        let journal = Arc::new(
            SessionJournal::from_session(&StoredSession::new(
                ModelId::new("test", "test"),
                "/test",
            ))
            .unwrap(),
        );
        writer.attach_journal(&journal);
        let receipt = writer.append(vec![output("first")]);
        assert!(receipt.await.is_err());
        let WriterStatus {
            unsaved_records,
            error,
        } = writer.status();
        assert_eq!(unsaved_records, 1);
        assert!(error.is_some());
        assert!(journal.persistence_error().is_some());
        journal.set_checkpoint_error(None);
        assert!(journal.persistence_error().is_some());
        release_retry.send(()).unwrap();
        durable.recv_async().await.unwrap();
        writer.append(Vec::new()).await.unwrap();
        assert!(writer.status().error.is_none());
        assert!(journal.persistence_error().is_none());
        let bytes = bytes.lock().unwrap();
        let records: Vec<Value> = bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["id"], "first");
    });
}

#[test_case(false; "lost_before_initialization")]
#[test_case(true; "lost_after_initialization")]
fn bound_publication_guard_fences_plain_appends(initialized: bool) {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let session = StoredSession::new(
            ModelId::new("writer-test-model", "writer-test-model"),
            "/writer-test",
        );
        let lease = makima_storage::session_lock::claim(dir.path(), &session.id)
            .unwrap()
            .unwrap();
        let writer = SessionWriter::open_session(dir.path(), &session).unwrap();
        writer.bind_publication_guard(Some(lease.publication_guard()));
        if initialized {
            writer.append(Vec::new()).await.unwrap();
        }
        let path = dir.path().join(format!("{}.jsonl", session.id));
        let before = read(&path).ok();
        lease.release().unwrap();
        let error = writer
            .clone()
            .append(vec![output("stale")])
            .await
            .unwrap_err();
        assert!(error.message.contains("session ownership lost"));
        assert_eq!(read(&path).ok(), before);
        super::forget(dir.path(), session.id).unwrap();
    });
}

#[test]
fn barrier_sync_failure_retries_without_another_append() {
    smol::block_on(async {
        let (synced, durable) = flume::unbounded();
        let (release_retry, retry_gate) = flume::bounded(1);
        let writer = SessionWriter::with_io(
            MakimaId::generate(),
            FakeIo {
                bytes: Arc::new(Mutex::new(Vec::new())),
                fail_write: false,
                fail_sync: true,
                partial: false,
                synced,
                retry_gate: Some(retry_gate),
            },
            0,
        );
        assert!(writer.append(Vec::new()).await.is_err());
        assert!(writer.status().error.is_some());
        release_retry.send(()).unwrap();
        durable.recv_async().await.unwrap();
        writer.append(Vec::new()).await.unwrap();
        assert!(writer.status().error.is_none());
    });
}

#[test]
fn successful_initialization_releases_factory_captures() {
    smol::block_on(async {
        let captured = Arc::new(());
        let weak = Arc::downgrade(&captured);
        let (synced, _) = flume::unbounded();
        let writer = SessionWriter::with_factory(MakimaId::generate(), move || {
            let _ = &captured;
            Ok((
                Box::new(FakeIo {
                    bytes: Arc::new(Mutex::new(Vec::new())),
                    fail_write: false,
                    fail_sync: false,
                    partial: false,
                    synced: synced.clone(),
                    retry_gate: None,
                }),
                0,
            ))
        });
        writer.append(Vec::new()).await.unwrap();
        assert!(weak.upgrade().is_none());
    });
}

#[test]
fn initial_open_failure_retains_payload_and_retries_without_resubmission() {
    smol::block_on(async {
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let (synced, durable) = flume::unbounded();
        let mut first = true;
        let (release_retry, retry_gate) = flume::bounded(1);
        let written = Arc::clone(&bytes);
        let writer = SessionWriter::with_factory(MakimaId::generate(), move || {
            if first {
                first = false;
                return Err(io::Error::from_raw_os_error(DISK_FULL));
            }
            retry_gate.recv().unwrap();
            Ok((
                Box::new(FakeIo {
                    bytes: Arc::clone(&written),
                    fail_write: false,
                    fail_sync: false,
                    partial: false,
                    synced: synced.clone(),
                    retry_gate: None,
                }),
                17,
            ))
        });
        let receipt = writer.append(vec![output("retained")]);
        assert!(receipt.await.is_err());
        assert_eq!(writer.status().unsaved_records, 1);
        assert!(writer.status().error.is_some());
        release_retry.send(()).unwrap();
        durable.recv_async().await.unwrap();
        writer.append(Vec::new()).await.unwrap();
        let bytes = bytes.lock().unwrap();
        let record: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(record["seq"], 17);
        assert_eq!(record["id"], "retained");
        assert!(writer.status().error.is_none());
    });
}

#[test]
fn initialization_stops_retrying_after_max_attempts() {
    smol::block_on(async {
        let attempts = Arc::new(AtomicU32::new(0));
        let counted = Arc::clone(&attempts);
        let writer = SessionWriter::with_factory(MakimaId::generate(), move || {
            counted.fetch_add(1, Ordering::SeqCst);
            Err(io::Error::from_raw_os_error(DISK_FULL))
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
        assert_eq!(attempts.load(Ordering::SeqCst), MAX_INITIALIZE_ATTEMPTS);

        let error = writer.append(vec![output("later")]).await.unwrap_err();
        assert!(error.message.contains(ABANDONED));
        assert_eq!(attempts.load(Ordering::SeqCst), MAX_INITIALIZE_ATTEMPTS);
        let status = writer.status();
        assert_eq!(status.unsaved_records, 2);
        assert!(status.error.unwrap().message.contains(ABANDONED));
        writer.close().await.unwrap();
    });
}

#[test]
fn stalled_write_is_flagged_until_it_completes() {
    smol::block_on(async {
        let (entered, writing) = flume::unbounded();
        let (release, gate) = flume::bounded(1);
        let mut opened: Option<OpenedSessionIo> = Some((
            Box::new(GateIo::new(None, GatedCall::Write, entered, gate)),
            0,
        ));
        let writer = SessionWriter::spawn(MakimaId::generate(), Duration::ZERO, move || {
            opened
                .take()
                .ok_or_else(|| io::Error::other("test I/O already opened"))
        });
        let journal = Arc::new(
            SessionJournal::from_session(&StoredSession::new(
                ModelId::new("test", "test"),
                "/test",
            ))
            .unwrap(),
        );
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
    use makima_domain::id::AgentId;
    use makima_domain::{Post, PostLevel};
    use makima_storage::sessions::{LegacyPlan, SessionMeta, StoredPost};
    use std::collections::{BTreeMap, HashMap};

    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mut session = StoredSession::new(
            ModelId::new("writer-test-model", "writer-test-model"),
            "/writer-test",
        );
        let root = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let child = AgentId::generate();
        let writer = SessionWriter::open_session(dir.path(), &session).unwrap();
        writer.append(Vec::new()).await.unwrap();
        let path = dir.path().join(format!("{}.jsonl", session.id));
        let prefix = read(&path).unwrap();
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
                conversation: Some(makima_domain::conversation::ConversationState::new(
                    "root-conversation".into(),
                )),
            },
            Record::History {
                agent: child,
                compacted: true,
                conversation: Some(makima_domain::conversation::ConversationState::new(
                    "child-conversation".into(),
                )),
            },
        ];
        let receipt = writer.append(records);
        receipt.await.unwrap();
        let bytes = read(&path).unwrap();
        assert!(bytes.starts_with(&prefix));
        let loaded = StoredSession::load_from(session.id, dir.path()).unwrap();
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
        let reopened = SessionWriter::open_session(dir.path(), &session).unwrap();
        reopened.append(Vec::new()).await.unwrap();
        assert_eq!(read(&path).unwrap(), bytes);
    });
}

#[test]
fn first_writer_open_archives_and_migrates_v2_once() {
    const AFTER_MIGRATION: &str = "after-migration";
    let dir = tempfile::tempdir().unwrap();
    let mut session = StoredSession::new(
        ModelId::new("writer-test-model", "writer-test-model"),
        "/writer-test",
    );
    session.save_to(dir.path()).unwrap();
    let path = dir.path().join(format!("{}.jsonl", session.id));
    let bytes = read(&path).unwrap();
    let mut records: Vec<Value> = bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    records[0]["v"] = json!(2);
    let legacy = encode_records(&records).unwrap();
    write(&path, &legacy).unwrap();
    let lease = session_lock::claim(dir.path(), &session.id)
        .unwrap()
        .unwrap();
    let writer = SessionWriter::open_session(dir.path(), &session).unwrap();
    writer.bind_publication_guard(Some(lease.publication_guard()));
    smol::block_on(writer.append(Vec::new())).unwrap();
    let archive = dir
        .path()
        .join("archive")
        .join(session.id.to_string())
        .join("v2.jsonl");
    assert_eq!(read(&archive).unwrap(), legacy);
    let migrated = read(&path).unwrap();
    let header: Value =
        serde_json::from_slice(migrated.split(|byte| *byte == b'\n').next().unwrap()).unwrap();
    assert_eq!(header["v"], 4);
    forget(dir.path(), session.id).unwrap();
    lease.release().unwrap();

    let lease = session_lock::claim(dir.path(), &session.id)
        .unwrap()
        .unwrap();
    let loaded = StoredSession::load_from(session.id, dir.path()).unwrap();
    let writer = SessionWriter::open_session(dir.path(), &loaded).unwrap();
    writer.bind_publication_guard(Some(lease.publication_guard()));
    smol::block_on(writer.append(vec![output(AFTER_MIGRATION)])).unwrap();
    assert!(read(&path).unwrap().starts_with(&migrated));
    assert_eq!(read(&archive).unwrap(), legacy);
    let loaded = StoredSession::load_from(session.id, dir.path()).unwrap();
    assert!(loaded.tool_outputs().contains_key(AFTER_MIGRATION));
    forget(dir.path(), session.id).unwrap();
}

#[test_case(false; "new_sessions_directory")]
#[test_case(true; "existing_sessions_directory")]
fn appended_records_survive_close_and_reopen(directory_exists: bool) {
    const FIRST: &str = "first";
    const SECOND: &str = "second";
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("sessions");
    if directory_exists {
        create_dir(&directory).unwrap();
    }
    let session = StoredSession::new(
        ModelId::new("writer-test-model", "writer-test-model"),
        "/writer-test",
    );
    let writer = SessionWriter::open_session(&directory, &session).unwrap();
    let first_ack = smol::block_on(writer.append(vec![output(FIRST)])).unwrap();
    forget(&directory, session.id).unwrap();

    let reopened = StoredSession::load_from(session.id, &directory).unwrap();
    assert!(reopened.tool_outputs().contains_key(FIRST));
    let writer = SessionWriter::open_session(&directory, &reopened).unwrap();
    let second_ack = smol::block_on(writer.append(vec![output(SECOND)])).unwrap();
    assert_eq!(second_ack.next_seq, first_ack.next_seq + 1);
    forget(&directory, session.id).unwrap();

    let reopened = StoredSession::load_from(session.id, &directory).unwrap();
    assert_eq!(reopened.tool_outputs().len(), 2);
    assert!(reopened.tool_outputs().contains_key(FIRST));
    assert!(reopened.tool_outputs().contains_key(SECOND));
}

#[test]
fn lease_handoff_reopens_log_and_preserves_record_order() {
    const FIRST: &str = "first";
    const OTHER_OWNER: &str = "another owner's longer record";
    const LAST: &str = "last";
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let session = StoredSession::new(
            ModelId::new("writer-test-model", "writer-test-model"),
            "/writer-test",
        );
        let id = session.id;
        let path = dir.join(format!("{id}.jsonl"));
        let mut first_lease = session_lock::claim(dir, &id).unwrap().unwrap();
        let first = SessionWriter::open_leased(dir, &session, &mut first_lease).unwrap();
        let shared = SessionWriter::open_leased(dir, &session, &mut first_lease).unwrap();
        assert!(Arc::ptr_eq(&first.0, &shared.0));
        let first_ack = first.append(vec![output(FIRST)]).await.unwrap();
        first_lease.release().unwrap();
        assert_eq!(
            first.append(Vec::new()).await.unwrap_err().message.as_ref(),
            CLOSED
        );

        let other_lease = session_lock::claim(dir, &id).unwrap().unwrap();
        let (file, next_seq) = open_log(&path).unwrap();
        let mut opened = Some((
            Box::new(SessionFile {
                file,
                unsynced_directory: None,
            }) as Box<dyn SessionIo>,
            next_seq,
        ));
        let other = SessionWriter::with_factory(id, move || {
            opened.take().ok_or_else(|| io::Error::other(CLOSED))
        });
        other
            .append_owned(vec![output(OTHER_OWNER)], other_lease.publication_guard())
            .await
            .unwrap();
        other.close().await.unwrap();
        other_lease.release().unwrap();
        let prefix = read(&path).unwrap();

        let mut lease = session_lock::claim(dir, &id).unwrap().unwrap();
        let stored = StoredSession::load_from(id, dir).unwrap();
        let reopened = SessionWriter::open_leased(dir, &stored, &mut lease).unwrap();
        let last_ack = reopened.append(vec![output(LAST)]).await.unwrap();
        assert_eq!(last_ack.next_seq, first_ack.next_seq + 2);
        lease.release().unwrap();

        let bytes = read(&path).unwrap();
        assert!(bytes.starts_with(&prefix));
        let records: Vec<Value> = bytes
            .split(|&byte| byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .filter(|record: &Value| record["t"] == "out")
            .collect();
        assert_eq!(records.len(), 3);
        for (offset, (record, name)) in records.iter().zip([FIRST, OTHER_OWNER, LAST]).enumerate() {
            assert_eq!(record["id"], name);
            assert_eq!(record["seq"], first_ack.next_seq - 1 + offset as u64);
        }
        let loaded = StoredSession::load_from(id, dir).unwrap();
        assert_eq!(loaded.tool_outputs().len(), records.len());
    });
}

#[test]
fn explicitly_forgotten_session_can_be_recreated_at_same_path() {
    let dir = tempfile::tempdir().unwrap();
    let session = StoredSession::new(
        ModelId::new("writer-test-model", "writer-test-model"),
        "/writer-test",
    );
    smol::block_on(
        SessionWriter::open_session(dir.path(), &session)
            .unwrap()
            .append(Vec::new()),
    )
    .unwrap();
    super::forget(dir.path(), session.id).unwrap();
    let path = dir.path().join(format!("{}.jsonl", session.id));
    remove_file(&path).unwrap();
    smol::block_on(
        SessionWriter::open_session(dir.path(), &session)
            .unwrap()
            .append(Vec::new()),
    )
    .unwrap();
    assert_eq!(
        StoredSession::load_from(session.id, dir.path()).unwrap().id,
        session.id
    );
}

#[test_case(false; "initializing")]
#[test_case(true; "writing")]
fn close_resolves_queued_append_receipts(initialized: bool) {
    smol::block_on(async {
        let (entered, blocked) = flume::bounded(1);
        let (release, wait) = flume::bounded(1);
        let writer = if initialized {
            SessionWriter::with_io(
                MakimaId::generate(),
                GateIo::new(None, GatedCall::Write, entered, wait),
                0,
            )
        } else {
            SessionWriter::with_factory(MakimaId::generate(), move || {
                entered.send(()).unwrap();
                wait.recv().unwrap();
                Err(io::Error::from_raw_os_error(DISK_FULL))
            })
        };
        let first = writer.append(vec![output("first")]);
        blocked.recv_timeout(HANG_GUARD).unwrap();
        let close = writer.close();
        let late = writer.append(Vec::new());
        release.send(()).unwrap();
        assert_eq!(first.await.is_ok(), initialized);
        close.await.unwrap();
        let error = smol::future::or(async { late.await.err() }, async {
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
fn blocked_io_does_not_hold_status_or_admission_locks() {
    smol::block_on(async {
        let (entered, blocked) = flume::unbounded();
        let (release, wait) = flume::unbounded();
        let writer = SessionWriter::with_io(
            MakimaId::generate(),
            GateIo::new(None, GatedCall::Write, entered, wait),
            0,
        );
        let first = writer.append(vec![output("first")]);
        assert_eq!(writer.status().unsaved_records, 1);
        blocked.recv_async().await.unwrap();
        assert_eq!(writer.status().unsaved_records, 1);
        let journal = SessionJournal::from_session(&StoredSession::new(
            ModelId::new("test", "test"),
            "/test",
        ))
        .unwrap();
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
fn torn_tail_is_removed_without_losing_complete_records() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    let complete = b"{\"t\":\"test\",\"seq\":7}\n";
    let mut bytes = complete.to_vec();
    bytes.extend_from_slice(b"{\"t\":");
    write(&path, bytes).unwrap();
    let (_, next_seq) = open_log(&path).unwrap();
    assert_eq!(next_seq, 8);
    assert_eq!(read(&path).unwrap(), complete);
}

#[test]
fn enqueue_order_does_not_depend_on_receipt_poll_order() {
    smol::block_on(async {
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let (synced, _) = flume::unbounded();
        let writer = SessionWriter::with_io(
            MakimaId::generate(),
            FakeIo {
                bytes: Arc::clone(&bytes),
                fail_write: false,
                fail_sync: false,
                partial: false,
                synced,
                retry_gate: None,
            },
            12,
        );
        let first = writer.append(vec![output("first")]);
        let second = writer.append(vec![output("second")]);
        second.await.unwrap();
        first.await.unwrap();
        let bytes = bytes.lock().unwrap();
        let records: Vec<Value> = bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        assert_eq!(records[0]["seq"], 12);
        assert_eq!(records[1]["seq"], 13);
        assert_eq!(records[0]["id"], "first");
    });
}
