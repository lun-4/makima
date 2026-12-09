use super::{StateChangeReason, StateError, StateRevision, StateScope, StateSlot, StateSlotSpec};
use crate::{
    AgentId, CancelToken, History, HistorySnapshot, TurnId,
    journal::{JournalChange, JournalCheckpoint, JournalCommit, SessionJournal},
};
use makima_storage::session_state::{StateChange, StoredAgentRecord};
use makima_storage::test_util::test_record;
use serde_json::{Value, json};
use std::sync::Arc;
use test_case::test_case;

const KEY: &str = "fixture/state";
const OTHER_KEY: &str = "fixture/other";
const MIGRATION_FAILED: &str = "migration failed";

fn record(agent: AgentId) -> StoredAgentRecord {
    test_record(agent, None)
}

fn fixture() -> (Arc<SessionJournal>, AgentId) {
    let journal = Arc::new(SessionJournal::default());
    let agent = AgentId::generate();
    journal
        .commit(JournalCommit {
            agents: vec![record(agent)],
            ..Default::default()
        })
        .unwrap();
    (journal, agent)
}

fn slot(journal: &Arc<SessionJournal>, scope: StateScope, version: u32) -> StateSlot<Value> {
    journal
        .register_state(StateSlotSpec {
            key: KEY.into(),
            scope,
            version,
        })
        .unwrap()
}

#[test]
fn agent_identity_and_initial_state_are_published_in_one_commit() {
    let journal = Arc::new(SessionJournal::default());
    let agent = AgentId::generate();
    let access = journal.state_access(agent, None);
    let slot = slot(&journal, StateScope::Session, 1);
    let edit = slot
        .edit(&access, Some(json!(1)), Some(StateRevision(0)))
        .unwrap();
    journal
        .commit(JournalCommit {
            agents: vec![record(agent)],
            state_edits: vec![edit],
            ..Default::default()
        })
        .unwrap();
    assert!(journal.agent(agent).is_some());
    assert_eq!(slot.get(&access).unwrap().value, Some(json!(1)));
}

#[test_case(StateScope::Agent; "agent")]
#[test_case(StateScope::Session; "session")]
fn edits_are_revision_checked_and_tombstones_are_retained(scope: StateScope) {
    let (journal, agent) = fixture();
    let access = journal.state_access(agent, None);
    let slot = slot(&journal, scope, 1);
    let receiver = journal.subscribe_state_changes();
    assert_eq!(slot.get(&access).unwrap().revision, StateRevision(0));
    let revision = slot
        .set(&access, Value::Null, Some(StateRevision(0)))
        .unwrap();
    assert_eq!(slot.get(&access).unwrap().value, Some(Value::Null));
    assert_eq!(receiver.try_recv().unwrap().revision, revision);
    assert!(matches!(
        slot.set(&access, json!(1), Some(StateRevision(0))),
        Err(StateError::Conflict)
    ));
    let deleted = slot.delete(&access, Some(revision)).unwrap();
    let current = slot.get(&access).unwrap();
    assert_eq!(current.value, None);
    assert_eq!(current.revision, deleted);
    assert!(deleted.0 > revision.0);
    assert_eq!(receiver.try_recv().unwrap().revision, deleted);
    assert!(receiver.try_recv().is_err());
    let before = journal.snapshot().revision;
    slot.set(&access, json!(2), None).unwrap();
    assert!(journal.snapshot().revision > before);
}

#[test]
fn update_runs_once_without_a_lock_and_conflicts_with_reentrant_commit() {
    let (journal, agent) = fixture();
    let access = journal.state_access(agent, None);
    let slot = slot(&journal, StateScope::Agent, 1);
    let mut calls = 0;
    let result = slot.update(&access, |_| {
        calls += 1;
        slot.set(&access, json!(2), None)?;
        Ok(Some(json!(3)))
    });
    assert!(matches!(result, Err(StateError::Conflict)));
    assert_eq!(calls, 1);
    assert_eq!(slot.get(&access).unwrap().value, Some(json!(2)));
}

#[test]
fn migrations_are_cas_checked_and_failed_or_newer_values_are_unchanged() {
    let (journal, agent) = fixture();
    let access = journal.state_access(agent, None);
    let old = slot(&journal, StateScope::Agent, 1);
    let revision = old.set(&access, json!(1), None).unwrap();
    let new = slot(&journal, StateScope::Agent, 2);
    assert!(matches!(
        new.get(&access),
        Err(StateError::MigrationRequired {
            stored: 1,
            registered: 2
        })
    ));
    assert!(matches!(
        new.get_migrated(&access, |_, _| Err(StateError::InvalidValue(
            MIGRATION_FAILED.into()
        ))),
        Err(StateError::InvalidValue(_))
    ));
    assert_eq!(old.get(&access).unwrap().revision, revision);
    let migrated = new
        .get_migrated(&access, |version, value| {
            assert_eq!(version, 1);
            assert_eq!(value, json!(1));
            Ok(json!(2))
        })
        .unwrap();
    assert_eq!(migrated.value, Some(json!(2)));
    assert!(migrated.revision.0 > revision.0);
    assert!(matches!(
        old.get(&access),
        Err(StateError::NewerVersion {
            stored: 2,
            registered: 1
        })
    ));
    assert_eq!(new.get(&access).unwrap(), migrated);
}

#[test]
fn read_only_migration_returns_a_copy_without_committing() {
    let (journal, agent) = fixture();
    let access = journal.state_access(agent, None);
    let old = slot(&journal, StateScope::Agent, 1);
    let revision = old.set(&access, json!(1), None).unwrap();
    let new = slot(&journal, StateScope::Agent, 2);
    let notices = journal.subscribe_state_changes();
    let migrate = |version, value| {
        assert_eq!(version, 1);
        assert_eq!(value, json!(1));
        Ok(json!(2))
    };
    let before = journal.snapshot();
    let migrated = new
        .get_migrated(&access.clone().read_only(), migrate)
        .unwrap();
    assert_eq!(migrated.value, Some(json!(2)));
    assert_eq!(migrated.revision, revision);
    assert_eq!(old.get_raw(&access).unwrap().version, 1);
    assert_eq!(journal.snapshot().state, before.state);
    assert_eq!(journal.snapshot().revision, before.revision);
    assert!(notices.try_recv().is_err());

    let committed = new.get_migrated(&access, migrate).unwrap();
    assert_eq!(committed.value, migrated.value);
    assert!(committed.revision.0 > revision.0);
    assert_eq!(notices.try_recv().unwrap().revision, committed.revision);
}

#[test]
fn racing_migration_does_not_overwrite_the_winner_or_rerun_callback() {
    let (journal, agent) = fixture();
    let access = journal.state_access(agent, None);
    let old = slot(&journal, StateScope::Agent, 1);
    old.set(&access, json!(1), None).unwrap();
    let new = slot(&journal, StateScope::Agent, 2);
    let mut calls = 0;
    let result = new.get_migrated(&access, |_, _| {
        calls += 1;
        new.set(&access, json!(2), None)?;
        Ok(json!(3))
    });
    assert!(matches!(result, Err(StateError::Conflict)));
    assert_eq!(calls, 1);
    assert_eq!(new.get(&access).unwrap().value, Some(json!(2)));
}

#[test]
fn revoked_nonce_read_only_and_reset_reject_writes() {
    let (journal, agent) = fixture();
    let turn = TurnId::generate();
    journal.register_state_turn(agent, turn, 1);
    let access = journal.state_access(agent, Some((turn, 1)));
    let slot = slot(&journal, StateScope::Agent, 1);
    slot.set(&access, json!(1), None).unwrap();
    assert!(matches!(
        slot.set(&access.clone().read_only(), json!(2), None),
        Err(StateError::ReadOnly)
    ));
    journal.revoke_state_turn(agent, turn);
    journal.register_state_turn(agent, turn, 2);
    assert!(matches!(
        slot.set(&access, json!(2), None),
        Err(StateError::StaleAccess)
    ));
    let trusted = journal.state_access(agent, None);
    slot.set(&trusted, json!(3), None).unwrap();
    journal.invalidate_state_access();
    assert!(matches!(
        slot.set(&trusted, json!(4), None),
        Err(StateError::StaleAccess)
    ));
    assert!(matches!(slot.get(&trusted), Err(StateError::StaleAccess)));
}

#[test_case(true; "install")]
#[test_case(false; "drop")]
fn prepared_state_reserves_only_its_address_until_install_or_drop(install: bool) {
    smol::block_on(async {
        let (journal, agent) = fixture();
        let access = journal.state_access(agent, None);
        let slot = slot(&journal, StateScope::Agent, 1);
        let other = journal
            .register_state::<Value>(StateSlotSpec {
                key: OTHER_KEY.into(),
                scope: StateScope::Agent,
                version: 1,
            })
            .unwrap();
        let receiver = journal.subscribe_state_changes();
        let edit = slot
            .edit(&access, Some(json!(1)), Some(StateRevision(0)))
            .unwrap();
        let prepared = journal
            .prepare(JournalCommit {
                state_edits: vec![edit],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(receiver.try_recv().is_err());
        assert!(matches!(
            slot.set(&access, json!(2), None),
            Err(StateError::Conflict)
        ));
        other.set(&access, json!(3), None).unwrap();
        assert_eq!(receiver.try_recv().unwrap().key, OTHER_KEY);
        if install {
            prepared.commit().unwrap();
            assert_eq!(receiver.try_recv().unwrap().key, KEY);
            assert_eq!(slot.get(&access).unwrap().value, Some(json!(1)));
        } else {
            drop(prepared);
            assert!(receiver.try_recv().is_err());
            assert_eq!(slot.get(&access).unwrap().value, None);
        }
        slot.set(&access, json!(4), None).unwrap();
    });
}

#[test_case(false, false; "persistent_identical_replacement")]
#[test_case(true, false; "persistent_compaction")]
#[test_case(false, true; "nonpersistent_identical_replacement")]
#[test_case(true, true; "nonpersistent_compaction")]
fn identical_history_replacement_fences_only_its_agent_scope(compact: bool, nonpersistent: bool) {
    let (journal, agent) = fixture();
    let journal = if nonpersistent {
        let runtime = Arc::new(SessionJournal::nonpersistent());
        runtime
            .commit(JournalCommit {
                agents: vec![record(agent)],
                ..Default::default()
            })
            .unwrap();
        runtime
    } else {
        journal
    };
    let binding = journal.incarnation(agent);
    let mut history =
        History::new(Vec::new()).with_journal_bound(binding, Arc::clone(&journal), true);
    let other = AgentId::generate();
    let access = journal.state_access(agent, None);
    let other_access = journal.state_access(other, None);
    let agent_slot = slot(&journal, StateScope::Agent, 1);
    let session_slot = journal
        .register_state::<Value>(StateSlotSpec {
            key: OTHER_KEY.into(),
            scope: StateScope::Session,
            version: 1,
        })
        .unwrap();
    if compact {
        history.replace_compacted(Vec::new()).unwrap();
    } else {
        history.replace_snapshot(HistorySnapshot::default());
    }
    assert!(matches!(
        agent_slot.get(&access),
        Err(StateError::StaleAccess)
    ));
    assert!(agent_slot.get(&other_access).is_ok());
    agent_slot
        .set(&journal.state_access(agent, None), json!(2), None)
        .unwrap();
    assert!(session_slot.set(&access, json!(1), None).is_ok());
    if nonpersistent {
        assert!(!journal.snapshot().managed_histories.contains(&agent));
        assert!(!journal.snapshot().state.iter().any(|record| matches!(
            record.change,
            StateChange::Turn { .. } | StateChange::Delivery { .. }
        )));
    }
}

#[test]
fn prepared_history_epoch_is_not_reminted_by_runtime_adoption() {
    smol::block_on(async {
        let (journal, agent) = fixture();
        let mut history = History::new(Vec::new()).with_journal(agent, Arc::clone(&journal));
        let slot = slot(&journal, StateScope::Agent, 1);
        let old_access = journal.state_access(agent, None);
        let snapshot = history.snapshot().clone();
        journal
            .prepare(JournalCommit {
                histories: [(agent, snapshot.clone())].into(),
                state_epoch_agents: [agent].into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .commit()
            .unwrap();
        assert!(matches!(
            slot.get(&old_access),
            Err(StateError::StaleAccess)
        ));
        let installed_access = journal.state_access(agent, None);
        history.adopt_prepared_snapshot(snapshot);
        slot.set(&installed_access, json!(1), None).unwrap();
        assert_eq!(slot.get(&installed_access).unwrap().value, Some(json!(1)));
    });
}

#[test]
fn raw_prepared_plugin_records_reserve_their_slot_address() {
    smol::block_on(async {
        let (journal, agent) = fixture();
        let access = journal.state_access(agent, None);
        let slot = slot(&journal, StateScope::Agent, 1);
        let mut prepared = journal
            .prepare(JournalCommit {
                changes: vec![JournalChange {
                    agent: Some(agent),
                    generation: 0,
                    change: StateChange::Plugin {
                        key: KEY.into(),
                        version: 1,
                        value: Some(json!(1)),
                    },
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(matches!(
            slot.set(&access, json!(2), None),
            Err(StateError::Conflict)
        ));
        let receiver = journal.subscribe_state_changes();
        prepared.install().unwrap();
        assert_eq!(receiver.try_recv().unwrap().key, KEY);
        prepared.install().unwrap();
        assert!(receiver.try_recv().is_err());
        assert_eq!(slot.get(&access).unwrap().value, Some(json!(1)));
    });
}

#[test]
fn staged_history_rotation_preserves_pending_conversion_epoch() {
    let (journal, agent) = fixture();
    let access = journal.state_access(agent, None);
    let slot = slot(&journal, StateScope::Agent, 1);
    let epoch = journal.snapshot().epoch;
    let pending = journal
        .stage(
            JournalCommit {
                state_epoch_agents: [agent].into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    assert!(matches!(slot.get(&access), Err(StateError::StaleAccess)));
    journal
        .complete(
            pending,
            vec![JournalChange {
                agent: Some(agent),
                generation: 0,
                change: StateChange::Compaction {
                    epoch: 1,
                    reason: None,
                },
            }],
        )
        .unwrap();
    assert_eq!(journal.snapshot().epoch, epoch);
    assert!(
        slot.set(&journal.state_access(agent, None), json!(1), None)
            .is_ok()
    );
}

#[test]
fn prepared_revision_conflict_fails_before_any_slot_is_reserved() {
    smol::block_on(async {
        let (journal, agent) = fixture();
        let access = journal.state_access(agent, None);
        let slot = slot(&journal, StateScope::Agent, 1);
        let edit = slot
            .edit(&access, Some(json!(1)), Some(StateRevision(0)))
            .unwrap();
        slot.set(&access, json!(2), None).unwrap();
        let before = journal.snapshot();
        assert!(matches!(
            journal
                .prepare(JournalCommit {
                    state_edits: vec![edit],
                    ..Default::default()
                })
                .await,
            Err(crate::journal::JournalError::State(StateError::Conflict))
        ));
        assert_eq!(journal.snapshot().revision, before.revision);
        slot.set(&access, json!(3), None).unwrap();
    });
}

#[test_case(false; "ordinary_commit")]
#[test_case(true; "prepared_install")]
fn concurrent_commit_and_transition_notices_follow_install_order(prepared: bool) {
    let (journal, agent) = fixture();
    let access = journal.state_access(agent, None);
    let state_slot = slot(&journal, StateScope::Agent, 1);
    let receiver = journal.subscribe_state_changes();
    let (entered, entry) = flume::bounded(1);
    let (release, released) = flume::bounded(1);
    journal
        .checkpoints
        .pause_with(JournalCheckpoint::NoticeDispatch, entered, released);
    let first_access = access.clone();
    let first_slot = state_slot.clone();
    let first_journal = Arc::clone(&journal);
    let first = std::thread::spawn(move || {
        if prepared {
            let edit = first_slot
                .edit(&first_access, Some(json!(1)), Some(StateRevision(0)))
                .unwrap();
            smol::block_on(first_journal.prepare(JournalCommit {
                state_edits: vec![edit],
                ..Default::default()
            }))
            .unwrap()
            .commit()
            .unwrap();
        } else {
            first_slot.set(&first_access, json!(1), None).unwrap();
        }
    });
    entry.recv().unwrap();
    let first_revision = state_slot.get(&access).unwrap().revision;
    journal.notify_state_transition(StateChangeReason::Resume);
    let second_revision = state_slot.set(&access, json!(2), None).unwrap();
    journal.notify_state_transition(StateChangeReason::Resume);
    assert!(receiver.try_recv().is_err());
    release.send(()).unwrap();
    first.join().unwrap();
    let events = receiver.try_iter().collect::<Vec<_>>();
    assert_eq!(
        events
            .iter()
            .map(|event| (event.revision, event.reason))
            .collect::<Vec<_>>(),
        vec![
            (first_revision, StateChangeReason::Commit),
            (first_revision, StateChangeReason::Resume),
            (second_revision, StateChangeReason::Commit),
            (second_revision, StateChangeReason::Resume),
        ]
    );
}

#[test]
fn transition_receipts_follow_install_and_skip_tombstones() {
    let (journal, agent) = fixture();
    let access = journal.state_access(agent, None);
    let slot = slot(&journal, StateScope::Agent, 1);
    slot.set(&access, json!(1), None).unwrap();
    let receiver = journal.subscribe_state_changes();
    journal.notify_state_transition(StateChangeReason::Resume);
    assert_eq!(
        receiver.try_recv().unwrap().reason,
        StateChangeReason::Resume
    );
    assert_eq!(slot.get(&access).unwrap().value, Some(json!(1)));
    slot.delete(&access, None).unwrap();
    receiver.try_recv().unwrap();
    journal.notify_state_transition(StateChangeReason::Resume);
    assert!(receiver.try_recv().is_err());
}

#[test]
fn full_record_validation_rejects_values_the_decoder_cannot_read() {
    let (journal, agent) = fixture();
    let access = journal.state_access(agent, None);
    let slot = slot(&journal, StateScope::Agent, 1);
    let mut value = Value::Null;
    for _ in 0..=makima_storage::session_state::MAX_PLUGIN_VALUE_DEPTH {
        value = json!([value]);
    }
    assert!(matches!(
        slot.set(&access, value, None),
        Err(StateError::InvalidValue(_))
    ));
    assert_eq!(slot.get(&access).unwrap().value, None);
    journal
        .commit(JournalCommit {
            changes: vec![JournalChange {
                agent: Some(agent),
                generation: 0,
                change: StateChange::Plugin {
                    key: KEY.into(),
                    version: 1,
                    value: Some(Value::Null),
                },
            }],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(slot.get(&access).unwrap().value, Some(Value::Null));
}

#[test]
fn cancellation_observes_the_completed_synchronous_state_effect() {
    let (journal, agent) = fixture();
    let access = journal.state_access(agent, None);
    let state_slot = slot(&journal, StateScope::Agent, 1);
    let (cancel, token) = CancelToken::new();
    let effect_token = token.clone();
    let (entered, entry) = flume::bounded(1);
    let (release, released) = flume::bounded(1);
    let effect = std::thread::spawn(move || {
        CancelToken::with_effect(&[&effect_token], || {
            entered.send(()).unwrap();
            released.recv().unwrap();
            state_slot.set(&access, json!(1), None).unwrap()
        })
    });
    entry.recv().unwrap();
    let (cancelling, started) = flume::bounded(1);
    let cancellation = std::thread::spawn(move || {
        cancelling.send(()).unwrap();
        cancel.cancel();
    });
    started.recv().unwrap();
    assert!(!token.is_cancelled());
    release.send(()).unwrap();
    assert!(effect.join().unwrap().is_some());
    cancellation.join().unwrap();
    assert!(token.is_cancelled());
    assert_eq!(
        slot(&journal, StateScope::Agent, 1)
            .get(&journal.state_access(agent, None))
            .unwrap()
            .value,
        Some(json!(1))
    );
}

#[test]
fn cancellation_effect_deduplicates_parent_child_gates() {
    let (cancel, token) = CancelToken::new();
    let (_child_cancel, child) = token.child();
    assert_eq!(
        CancelToken::with_effect(&[&token, &child, &token], || 1),
        Some(1)
    );
    cancel.cancel();
    assert_eq!(CancelToken::with_effect(&[&token, &child], || 2), None);
}
