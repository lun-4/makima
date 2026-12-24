use super::{CheckpointFailure, SessionCheckpoint, SessionWriter};
use crate::session::coordinator::SessionCheckpointKind;
use crate::test_util::{GateCall, gated_writer, stored_records};
use crate::{
    cancel::CancelToken,
    journal::{JournalChange, JournalCommit, SessionJournal},
    session::options::SessionOptions,
    session::writer::StoredSession,
};
use makima_domain::ModelId;
use makima_domain::id::{AgentId, MakimaId};
use makima_storage::{StateDir, store::StoreError};
use makima_storage::{
    checkpoint::CheckpointAck, checkpoint::CheckpointClaim, checkpoint::CheckpointPublication,
    checkpoint::CheckpointRequest, checkpoint::CheckpointVersion, checkpoint::CheckpointWriter,
    session_state::StateChange, session_state::StoredStateRecord,
};
use serde_json::Value;
use std::sync::{Arc, Mutex};

const MODEL: &str = "checkpoint/test";
const CWD: &str = "/checkpoint-test";
const SLOT: &str = "test:checkpoint";
const STORE_FULL: &str = "injected store failure";

fn request(session_id: MakimaId) -> CheckpointRequest<SessionCheckpoint> {
    CheckpointRequest {
        session_id,
        version: CheckpointVersion {
            revision: 1,
            epoch: 1,
        },
        snapshot: Arc::new(SessionCheckpoint {
            kind: SessionCheckpointKind::Options,
            history_revision: None,
            history: None,
            options: SessionOptions::new(Vec::new(), &Default::default())
                .unwrap()
                .snapshot(),
            config: None,
            journal: None,
        }),
    }
}

#[test_case::test_case(false; "cancelled")]
#[test_case::test_case(true; "published")]
fn guarded_receipt_persists_only_installed_journal_changes(publish: bool) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        session.save(&state).unwrap();
        let writer = SessionWriter::open_session(&state, &session).unwrap();
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        writer.bind_journal(Arc::clone(&journal)).await.unwrap();
        let prepared = journal
            .prepare(JournalCommit {
                changes: vec![JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Plugin {
                        key: SLOT.into(),
                        version: 1,
                        value: None,
                    },
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        let prepared = Mutex::new(prepared);
        let claim: CheckpointClaim = Arc::new(move |publication| {
            if !publication.try_publish() {
                return Err(CheckpointFailure::PublicationCancelled.into());
            }
            prepared
                .lock()
                .unwrap()
                .install()
                .map(|_| ())
                .map_err(|error| error.to_string().into())
        });
        let publication = CheckpointPublication::default();
        if !publish {
            publication.cancel();
        }
        let result =
            CheckpointWriter::checkpoint_guarded(&writer, request(session.id), publication, claim)
                .await;
        assert_eq!(result.is_ok(), publish);
        if publish {
            assert_eq!(
                result.unwrap(),
                CheckpointAck::for_request(&request(session.id))
            );
        }
        let states: Vec<StoredStateRecord> = stored_records(&*state.store().unwrap(), &session, 0)
            .into_iter()
            .filter(|record| record["t"] == "state")
            .map(|record| serde_json::from_value(record["d"].clone()).unwrap())
            .collect();
        assert_eq!(states.len(), usize::from(publish));
        if publish {
            assert!(matches!(&states[0].change, StateChange::Plugin { key, .. } if key == SLOT));
        }
    });
}

#[test]
fn checkpoint_ignores_retired_journal_pending_changes() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        let session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        let writer = SessionWriter::open_session(&state, &session).unwrap();
        let retired = Arc::new(SessionJournal::from_session(&session).unwrap());
        writer.bind_journal(Arc::clone(&retired)).await.unwrap();
        let pending = retired.stage(JournalCommit::default(), 1).unwrap();
        let current = Arc::new(SessionJournal::from_session(&session).unwrap());
        writer.bind_journal(Arc::clone(&current)).await.unwrap();
        assert_eq!(writer.journals().len(), 1);
        assert!(Arc::ptr_eq(&writer.journals()[0], &current));
        CheckpointWriter::checkpoint(&writer, request(session.id))
            .await
            .unwrap();
        retired
            .complete(
                pending,
                vec![JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Plugin {
                        key: SLOT.into(),
                        version: 1,
                        value: None,
                    },
                }],
            )
            .unwrap();
    });
}

#[test_case::test_case(false; "ordinary")]
#[test_case::test_case(true; "guarded")]
fn checkpoint_waits_for_pending_journal_records_before_acknowledgment(guarded: bool) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        let session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        let writer = SessionWriter::open_session(&state, &session).unwrap();
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        writer.bind_journal(Arc::clone(&journal)).await.unwrap();
        let pending = journal.stage(JournalCommit::default(), 1).unwrap();
        let checkpoint = if guarded {
            CheckpointWriter::checkpoint_guarded(
                &writer,
                request(session.id),
                CheckpointPublication::default(),
                Arc::new(|publication| {
                    publication
                        .try_publish()
                        .then_some(())
                        .ok_or_else(|| CheckpointFailure::PublicationCancelled.into())
                }),
            )
        } else {
            CheckpointWriter::checkpoint(&writer, request(session.id))
        };
        futures_lite::pin!(checkpoint);
        assert!(
            futures_lite::future::poll_once(&mut checkpoint)
                .await
                .is_none()
        );
        journal
            .complete(
                pending,
                vec![JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Plugin {
                        key: SLOT.into(),
                        version: 1,
                        value: None,
                    },
                }],
            )
            .unwrap();
        checkpoint.await.unwrap();
        let records: Vec<Value> = stored_records(&*state.store().unwrap(), &session, 0);
        assert!(
            records
                .iter()
                .any(|record| record["t"] == "state" && record["d"]["change"]["key"] == SLOT)
        );
    });
}

#[test]
fn prepared_publication_waits_for_store_before_success() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        let (entered, syncing) = flume::bounded(1);
        let (release, gate) = flume::bounded(1);
        let mut release_gate = Some(gate);
        let (writer, _) = gated_writer(directory.path(), &session, move |call| {
            if let GateCall::Append(_) = call
                && let Some(gate) = release_gate.take()
            {
                entered.send(()).unwrap();
                gate.recv().unwrap();
            }
            Ok(())
        });
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal.bind_writer(writer.clone()).unwrap();
        let agent = AgentId::generate();
        let incarnation = journal.incarnation(agent);
        let prepared = journal
            .prepare(JournalCommit {
                changes: vec![JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Plugin {
                        key: SLOT.into(),
                        version: 1,
                        value: None,
                    },
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        let (_trigger, cancel) = CancelToken::new();
        let (finished, result) = flume::bounded(1);
        let task = smol::spawn(async move {
            let result = writer
                .publish_prepared(prepared, cancel, incarnation, journal)
                .await;
            finished.send(result).unwrap();
        });
        syncing.recv_async().await.unwrap();
        assert!(result.try_recv().is_err());
        release.send(()).unwrap();
        result.recv_async().await.unwrap().unwrap();
        task.await;
    });
}

#[test]
fn checkpoint_receipt_reports_writer_failure() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        let (writer, _) = gated_writer(directory.path(), &session, |call| match call {
            GateCall::Append(_) => Err(StoreError::Io(STORE_FULL.into())),
            _ => Ok(()),
        });
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        journal.bind_writer(writer.clone()).unwrap();
        journal
            .commit(JournalCommit {
                changes: vec![JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Plugin {
                        key: SLOT.into(),
                        version: 1,
                        value: None,
                    },
                }],
                ..Default::default()
            })
            .unwrap();
        assert!(
            CheckpointWriter::checkpoint(&writer, request(session.id))
                .await
                .is_err()
        );
        assert!(writer.status().unsaved_records > 0);
        writer.close().await.unwrap();
    });
}
