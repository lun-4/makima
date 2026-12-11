use super::{
    ARCHIVE_DIR, CWD_INDEX_FILE, DEFAULT_TITLE, SESSIONS_DIR, TAIL_BUF, jsonl_path, load_cwd_index,
    migrate_before_append, offload_dir, root_record, update_cwd_index, write_full_session,
};
use super::{
    HistorySnapshot, SCAN_CACHE_FILE, Session, SessionError, SessionMeta, SessionRecord,
    StorageError, context_entries, encode_records,
};
use super::{LEGACY_CHILD_UNRESTORABLE, LEGACY_PLAN_SLOT, StoredMode};
use super::{Post, StoredPost};
use super::{Prefs, read_prefs, write_prefs};
use crate::StateDir;
use crate::plans::{PLAN_STATE_KEY, PlanSlot};
use crate::session_lock;
use crate::session_state::{
    StateChange, StoredAgentConfig, StoredAgentLifecycle, StoredModeSnapshot, StoredOptions,
    StoredStateRecord,
};
use makima_domain::conversation::ConversationState;
use makima_domain::id::{AgentId, MakimaId};
use makima_domain::{
    Effort, ModelId, PostLevel, StoredThinking, StoredTokenUsage, ThinkingParseError,
};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, OpenOptions};
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::symlink as symlink_dir;
#[cfg(windows)]
use std::os::windows::fs::{MetadataExt, OpenOptionsExt, symlink_dir};
use std::path::{Path, PathBuf};
use std::slice;
use std::sync::Arc;

use tempfile::TempDir;
use test_case::test_case;
#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_TEMPORARY, FILE_SHARE_READ, FILE_SHARE_WRITE,
};

type TestSession = Session<Value, Value, Value>;

#[cfg(any(unix, windows))]
const OFFLOAD_SENTINEL: &str = "external offload sentinel";
#[cfg(any(unix, windows))]
const OFFLOAD_SENTINEL_FILE: &str = "sentinel.txt";
const FIXTURE_ID: &str = "CNK1hV6GWoysH3KQMm5wu";
const UNSUPPORTED_FEATURE: &str = "future-state-format";
const FUTURE_FORMAT_VERSION: u32 = 99;
const SONNET_COST: f64 = 0.42;
const HAIKU_COST: f64 = 0.08;
const TAMPERED_TITLE: &str = "tampered cached title";
const PENDING_DRAFT: &str = "half typed thought";
const TEST_PROVIDER: &str = "p";
const POST_TEXT: &str = "reviewer has findings";
const POST_AGENT: &str = "session-reviewer";
const POST_APPEND_COUNT: usize = 64;
const POST_DESCENDANT: &str = "post-descendant";
const MESSAGE_DESCENDANT: &str = "message-descendant";
const LIVE_CHILD: &str = "live-child";
const ORPHAN_CHILD: &str = "orphan-child";
/// A pid no live process on this machine has.
const FAKE_LOCK_PID: u32 = u32::MAX - 1;

fn model_id(id: &str) -> ModelId {
    ModelId::new(TEST_PROVIDER, id)
}

#[test_case(false; "ordinary_branch")]
#[test_case(true; "precompaction_branch")]
fn fork_restores_historical_context_and_redo_after_reload(compact: bool) {
    const NOTE: &str = "rewound; files may differ";
    const REDO_NOTE: &str = "redo selected branch";
    let directory = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    let first = user_message("first");
    let second = user_message("second");
    session.push_message(first.clone());
    let first_id = session.last_message_id().unwrap();
    session.push_message(second.clone());
    let second_id = session.last_message_id().unwrap();
    let post = StoredPost {
        after_message: Some(second_id),
        ..stored_post(Some(session.message_agent()), None)
    };
    session.push_post(post.clone());
    if compact {
        session.replace_messages(vec![user_message("summary")]);
        session.meta.compacted = true;
        session.meta.conversation = Some(ConversationState::fresh(None));
    }
    session.save_to(directory.path()).unwrap();
    let historical_events = session.context_events().to_vec();
    let previous = session.meta.conversation.clone();
    session.fork(Some(first_id), NOTE.into()).unwrap();
    assert!(!session.meta.compacted);
    assert_ne!(session.meta.conversation, previous);
    assert_eq!(session.messages()[0], first);
    assert_eq!(session.messages()[1]["content"][0]["text"], NOTE);
    assert_eq!(session.messages()[1]["kind"], "observation");
    session.push_message(user_message("new branch"));
    session.save_to(directory.path()).unwrap();
    assert!(session.context_events().starts_with(&historical_events));
    let mut loaded = TestSession::load_from(session.id, directory.path()).unwrap();
    assert!(loaded.context_events().starts_with(&historical_events));
    assert_eq!(loaded.messages(), session.messages());
    assert_eq!(
        loaded.chat_message_ids(None),
        session.chat_message_ids(None)
    );
    assert!(!loaded.chat_message_ids(None).contains(&second_id));
    assert_eq!(loaded.posts(), slice::from_ref(&post));
    loaded.fork(Some(second_id), REDO_NOTE.into()).unwrap();
    assert_eq!(&loaded.messages()[..2], &[first, second]);
    assert!(loaded.chat_message_ids(None).contains(&second_id));
    assert_eq!(loaded.messages()[2]["content"][0]["text"], REDO_NOTE);
    loaded.save_to(directory.path()).unwrap();
    let reloaded = TestSession::load_from(session.id, directory.path()).unwrap();
    assert_eq!(reloaded.messages(), loaded.messages());
    assert_eq!(reloaded.posts(), [post]);
    assert_eq!(
        reloaded.chat_message_ids(None),
        loaded.chat_message_ids(None)
    );
    assert_eq!(
        reloaded
            .context_events()
            .iter()
            .filter(|event| event["t"] == "fork")
            .count(),
        2
    );
}

#[test_case(false; "fork_is_latest_root_history")]
#[test_case(true; "later_root_history_supersedes_fork")]
fn replay_fork_metadata_and_note_id(later_history: bool) {
    const NOTE: &str = "rewound to session start";
    let directory = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    session.meta.compacted = true;
    session.meta.conversation = Some(ConversationState::fresh(None));
    session.save_to(directory.path()).unwrap();

    let note_id = MakimaId::generate();
    let conversation = ConversationState::fresh(None);
    let mut records = vec![
        SessionRecord::<Value, Value, Value>::Fork {
            agent: root,
            target: None,
            note_id,
            note: NOTE.into(),
            conversation: conversation.clone(),
            input_draft: None,
            cleared_turns: Vec::new(),
        },
        SessionRecord::History {
            agent: AgentId::generate(),
            compacted: true,
            conversation: Some(ConversationState::fresh(None)),
        },
    ];
    let expected = if later_history {
        let next = ConversationState::fresh(None);
        records.push(SessionRecord::History {
            agent: root,
            compacted: true,
            conversation: Some(next.clone()),
        });
        next
    } else {
        conversation
    };
    OpenOptions::new()
        .append(true)
        .open(jsonl_path(directory.path(), session.id))
        .unwrap()
        .write_all(&encode_records(&records).unwrap())
        .unwrap();

    let loaded = TestSession::load_from(session.id, directory.path()).unwrap();
    let history = loaded.history_snapshot();
    assert_eq!(history.compacted, later_history);
    assert_eq!(history.conversation, Some(expected));
    assert_eq!(history.covered, None);
    assert_eq!(loaded.chat_message_ids(None), [note_id]);
    let transcript_events: Vec<_> = loaded
        .context_events()
        .iter()
        .filter(|event| event["t"] != "history")
        .cloned()
        .collect();
    assert_eq!(
        context_entries(&transcript_events, root).unwrap()[0].id(),
        note_id
    );
}

#[test]
fn fork_retains_prior_notes_and_does_not_rewind_children() {
    const FIRST_NOTE: &str = "first rewind";
    const SECOND_NOTE: &str = "second rewind";
    let directory = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    session.push_message(user_message("first"));
    let first_id = session.last_message_id().unwrap();
    register_child(&mut session, "child");
    session.set_subagent_messages("child".into(), vec![user_message("child work")]);
    let child_ids = session.chat_message_ids(Some("child"));
    let child_messages = session.subagent_messages()["child"].clone();
    let events = session.context_events().to_vec();
    let child_target = child_ids[0];
    assert!(
        matches!(session.fork(Some(child_target), FIRST_NOTE.into()),
        Err(SessionError::InvalidForkTarget { target }) if target == child_target)
    );
    assert_eq!(session.context_events(), events);
    session.fork(Some(first_id), FIRST_NOTE.into()).unwrap();
    let first_note = session.last_message_id().unwrap();
    session.fork(Some(first_note), SECOND_NOTE.into()).unwrap();
    assert_eq!(session.messages().len(), 3);
    session.fork(Some(first_note), FIRST_NOTE.into()).unwrap();
    session.push_message(user_message("continued"));
    let continued = session.last_message_id().unwrap();
    session.push_message(user_message("discarded"));
    session.fork(Some(continued), SECOND_NOTE.into()).unwrap();
    assert_eq!(session.messages().len(), 5);
    assert_eq!(session.messages()[1]["content"][0]["text"], FIRST_NOTE);
    assert_eq!(session.messages()[4]["content"][0]["text"], SECOND_NOTE);
    assert_eq!(session.subagent_messages()["child"], child_messages);
    assert_eq!(session.chat_message_ids(Some("child")), child_ids);
    session.save_to(directory.path()).unwrap();
    let loaded = TestSession::load_from(session.id, directory.path()).unwrap();
    assert_eq!(loaded.messages(), session.messages());
    assert_eq!(loaded.subagent_messages()["child"], child_messages);
    assert_eq!(loaded.chat_message_ids(Some("child")), child_ids);
}

#[test_case(false; "child_target")]
#[test_case(true; "other_agent_target")]
fn replay_child_fork(target_root: bool) {
    const CHILD: &str = "child";
    const NOTE: &str = "child rewound";
    const CHILD_DRAFT: &str = "discarded";
    let directory = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    session.push_message(user_message("root prompt"));
    session.meta.input_draft = Some(PENDING_DRAFT.into());
    let first = user_message("first child prompt");
    register_child(&mut session, CHILD);
    session.set_subagent_messages(CHILD.into(), vec![first.clone(), user_message(CHILD_DRAFT)]);
    session.save_to(directory.path()).unwrap();
    let child = session
        .agents()
        .values()
        .find(|agent| agent.transcript_key == CHILD)
        .unwrap()
        .id;
    let first_id = session.chat_message_ids(Some(CHILD))[0];
    let target = if target_root {
        session.last_message_id().unwrap()
    } else {
        first_id
    };
    let note_id = MakimaId::generate();
    let conversation = ConversationState::fresh(None);
    let record = SessionRecord::<Value, Value, Value>::Fork {
        agent: child,
        target: Some(target),
        note_id,
        note: NOTE.into(),
        conversation: conversation.clone(),
        input_draft: Some(CHILD_DRAFT.into()),
        cleared_turns: Vec::new(),
    };
    OpenOptions::new()
        .append(true)
        .open(jsonl_path(directory.path(), session.id))
        .unwrap()
        .write_all(&encode_records(&[record]).unwrap())
        .unwrap();

    let loaded = TestSession::load_from(session.id, directory.path());
    if target_root {
        assert!(
            matches!(loaded, Err(SessionError::InvalidForkTarget { target: found }) if found == target)
        );
        return;
    }
    let loaded = loaded.unwrap();
    assert_eq!(loaded.messages(), session.messages());
    assert_eq!(loaded.meta.input_draft.as_deref(), Some(CHILD_DRAFT));
    assert_eq!(loaded.meta.conversation, session.meta.conversation);
    let history = loaded.subagent_history_snapshot(CHILD).unwrap();
    assert_eq!(history.ids.as_slice(), [first_id, note_id]);
    assert_eq!(history.messages[0], first);
    assert_eq!(history.messages[1]["content"][0]["text"], NOTE);
    assert_eq!(history.conversation, Some(conversation));
    assert!(!history.compacted);
}

#[test]
fn fork_before_first_message_preserves_redo_after_reload() {
    const NOTE: &str = "rewound to session start";
    let directory = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    let first = user_message("first");
    session.push_message(first.clone());
    let first_id = session.last_message_id().unwrap();
    session.fork(None, NOTE.into()).unwrap();
    assert_eq!(session.messages().len(), 1);
    assert_eq!(session.messages()[0]["content"][0]["text"], NOTE);
    session.save_to(directory.path()).unwrap();
    let mut loaded = TestSession::load_from(session.id, directory.path()).unwrap();
    assert_eq!(loaded.messages(), session.messages());
    assert_eq!(
        loaded.chat_message_ids(None),
        session.chat_message_ids(None)
    );
    loaded.fork(Some(first_id), NOTE.into()).unwrap();
    assert_eq!(loaded.messages()[0], first);
}

#[test]
fn invalid_fork_target_leaves_context_and_log_unchanged() {
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    session.push_message(user_message("first"));
    let messages = session.messages().to_vec();
    let events = session.context_events().to_vec();
    let target = MakimaId::generate();
    assert!(matches!(session.fork(Some(target), String::new()),
        Err(SessionError::InvalidForkTarget { target: found }) if found == target));
    assert_eq!(session.messages(), messages);
    assert_eq!(session.context_events(), events);
}

#[test]
fn state_compaction_epoch_survives_repeated_load_and_save() {
    let directory = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    session.push_state(StoredStateRecord {
        seq: session.next_state_seq(),
        agent: Some(root),
        generation: 0,
        change: StateChange::Compaction {
            epoch: session.history_snapshot().epoch,
            reason: None,
        },
    });
    session.save_to(directory.path()).unwrap();
    let mut loaded = TestSession::load_from(session.id, directory.path()).unwrap();
    assert_eq!(loaded.state(), session.state());
    loaded.save_to(directory.path()).unwrap();
    let reloaded = TestSession::load_from(session.id, directory.path()).unwrap();
    assert_eq!(reloaded.state(), session.state());
    let after = fs::read(jsonl_path(directory.path(), session.id)).unwrap();
    assert!(!after.is_empty());
    let records = records(directory.path(), session.id);
    assert_eq!(
        records
            .iter()
            .filter(|record| record["t"] == "state")
            .count(),
        session.state().len()
    );
}

#[test]
fn parent_link_changes_are_latest_values_without_replacing_the_header() {
    let directory = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    session.save_to(directory.path()).unwrap();
    let path = jsonl_path(directory.path(), session.id);
    let parent = crate::session_state::ParentLink {
        session: MakimaId::generate(),
        message: None,
    };
    session.set_parent(Some(parent.clone()));
    session.save_to(directory.path()).unwrap();
    assert!(!fs::read(&path).unwrap().is_empty());
    assert_eq!(
        TestSession::load_from(session.id, directory.path())
            .unwrap()
            .parent(),
        Some(&parent)
    );
    session.set_parent(None);
    session.save_to(directory.path()).unwrap();
    assert!(
        TestSession::load_from(session.id, directory.path())
            .unwrap()
            .parent()
            .is_none()
    );
}

#[test]
fn v2_header_with_unified_messages_restores_the_root_context() {
    let directory = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    session.bind_root_id(AgentId::generate()).unwrap();
    session.push_message(user_message(PENDING_DRAFT));
    session.save_to(directory.path()).unwrap();
    let mut fixture = records(directory.path(), session.id);
    fixture.retain(|record| !matches!(record["t"].as_str(), Some("agent" | "state")));
    fixture[0]["v"] = serde_json::json!(2);
    fs::write(
        jsonl_path(directory.path(), session.id),
        super::encode_records(&fixture).unwrap(),
    )
    .unwrap();
    let mut loaded = TestSession::load_from(session.id, directory.path()).unwrap();
    assert_eq!(loaded.messages(), session.messages());
    loaded.save_to(directory.path()).unwrap();
    assert_eq!(
        TestSession::load_from(session.id, directory.path())
            .unwrap()
            .messages(),
        session.messages()
    );
}

#[derive(Clone, serde::Deserialize)]
struct UnserializableMessage;

impl serde::Serialize for UnserializableMessage {
    fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom(POST_TEXT))
    }
}

#[test_case(false; "append_message")]
#[test_case(true; "replace_history")]
fn failed_history_serialization_refuses_publication(replace: bool) {
    let directory = TempDir::new().unwrap();
    let mut session: Session<UnserializableMessage, Value, Value> =
        Session::new(ModelId::new("p", "model"), "/project");
    session.save_to(directory.path()).unwrap();
    let path = jsonl_path(directory.path(), session.id);
    let before = fs::read(&path).unwrap();
    if replace {
        session.replace_messages(vec![UnserializableMessage]);
    } else {
        session.push_message(UnserializableMessage);
    }
    let error = session.save_to(directory.path()).unwrap_err();
    assert!(error.to_string().contains(POST_TEXT));
    assert_eq!(fs::read(path).unwrap(), before);
}

#[test]
fn agent_record_populates_an_empty_child_transcript() {
    let directory = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    let child = register_child(&mut session, POST_AGENT);
    session.save_to(directory.path()).unwrap();
    let loaded = TestSession::load_from(session.id, directory.path()).unwrap();
    assert!(
        loaded
            .subagent_messages()
            .get(POST_AGENT)
            .unwrap()
            .is_empty()
    );
    assert_eq!(loaded.agents()[&child].parent, loaded.root_agent_id());
}

fn resolved_mode() -> StoredModeSnapshot {
    StoredModeSnapshot {
        id: "custom-review".into(),
        label: "Review".into(),
        system_prompt: Some("Inspect without changing files".into()),
        restrict_write_to: Some(PathBuf::from("review.md")),
        tools: Some(Vec::new()),
    }
}

fn plugin_record(seq: u64, value: Option<Value>) -> StoredStateRecord {
    StoredStateRecord {
        seq,
        agent: None,
        generation: 0,
        change: StateChange::Plugin {
            key: "test.slot".into(),
            version: 1,
            value,
        },
    }
}

fn register_child(session: &mut TestSession, key: &str) -> AgentId {
    let root = session.root_agent_id().unwrap_or_else(|| {
        let id = session.message_agent();
        session.bind_root_id(id).unwrap();
        id
    });
    let seq = session.next_state_seq();
    let mut record = root_record(AgentId::generate(), seq);
    record.parent = Some(root);
    record.depth = 1;
    record.transcript_key = key.into();
    let id = record.id;
    session.push_agent_revision(seq, record);
    id
}

fn saved_fixture() -> (TempDir, TestSession) {
    let dir = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    session.resolve_legacy_mode(resolved_mode()).unwrap();
    session.push_message(user_message(POST_TEXT));
    session.save_to(dir.path()).unwrap();
    (dir, session)
}

#[test]
fn authoritative_replacement_removes_discarded_collections_and_fences_identical_content() {
    let (dir, mut current) = saved_fixture();
    let replacement = current.clone();
    let child = register_child(&mut current, POST_AGENT);
    current.push_state(plugin_record(
        current.next_state_seq(),
        Some(Value::Bool(true)),
    ));
    current.insert_tool_output(POST_AGENT.into(), Value::Bool(true));
    current.set_subagent_messages(POST_AGENT.into(), vec![user_message(PENDING_DRAFT)]);
    current.push_post(stored_post(None, None));
    let high_water = current.sequence_high_water();
    let revision = current.revision();
    current.replace_authoritative(replacement).unwrap();
    assert!(current.revision() > revision);
    assert!(!current.agents().contains_key(&child));
    assert!(current.tool_outputs().is_empty());
    assert!(current.subagent_messages().is_empty());
    assert!(current.posts().is_empty());
    assert_eq!(current.sequence_high_water(), high_water);
    let revision = current.revision();
    let different = TestSession::new(ModelId::new("p", "other"), "/other");
    assert!(matches!(
        current.replace_authoritative(different),
        Err(SessionError::IdMismatch { .. })
    ));
    assert_eq!(current.revision(), revision);
    current.save_to(dir.path()).unwrap();
    let revision = current.revision();
    let history = current.history_identity();
    current.replace_authoritative(current.clone()).unwrap();
    assert!(current.revision() > revision);
    assert_eq!(current.history_identity(), history);
    current.save_to(dir.path()).unwrap();
    let loaded = TestSession::load_from(current.id, dir.path()).unwrap();
    assert_eq!(loaded.sequence_high_water(), high_water);
    assert!(loaded.next_state_seq() > high_water.unwrap());
    assert_same_session(&loaded, &current);
}

#[test]
fn journal_history_replacement_removes_absent_children_and_fences_identical_history() {
    let (dir, mut session) = saved_fixture();
    let root = session.root_agent_id().unwrap();
    let child = register_child(&mut session, POST_AGENT);
    let orphan = register_child(&mut session, ORPHAN_CHILD);
    let stale = HistorySnapshot::new(vec![user_message(POST_TEXT)]);
    assert!(session.adopt_subagent_history(ORPHAN_CHILD.into(), &stale));
    let histories = [
        (
            root,
            HistorySnapshot::new(vec![user_message(PENDING_DRAFT)]),
        ),
        (child, HistorySnapshot::new(vec![user_message(POST_TEXT)])),
    ]
    .into();
    session.save_to(dir.path()).unwrap();
    session.replace_agent_revisions(
        session
            .agent_revisions()
            .iter()
            .filter(|(_, record)| record.id != orphan)
            .cloned()
            .collect(),
    );
    session.replace_journal_histories(&histories);
    assert_eq!(session.history_snapshot().epoch, histories[&root].epoch);
    assert_eq!(
        session.subagent_history_snapshot(POST_AGENT).unwrap().epoch,
        histories[&child].epoch
    );
    assert_eq!(session.messages(), &[user_message(PENDING_DRAFT)]);
    assert_eq!(session.subagent_messages().len(), 1);
    assert_eq!(
        session.subagent_messages()[POST_AGENT].as_ref(),
        &[user_message(POST_TEXT)]
    );
    assert!(!session.adopt_subagent_history(ORPHAN_CHILD.into(), &stale));
    session.save_to(dir.path()).unwrap();
    let revision = session.revision();
    session.replace_journal_histories(&histories);
    assert!(session.revision() > revision);
    let key = session.agents()[&child].transcript_key.clone();
    let mut pending = histories[&child].clone();
    Arc::make_mut(&mut pending.messages).push(user_message(PENDING_DRAFT));
    Arc::make_mut(&mut pending.ids).push(MakimaId::generate());
    assert!(session.adopt_subagent_history(key, &pending));
    session.replace_journal_histories(&histories);
    session.save_to(dir.path()).unwrap();
    assert_same_session(
        &TestSession::load_from(session.id, dir.path()).unwrap(),
        &session,
    );
}

#[test]
fn authoritative_replacement_keeps_removed_child_epoch_tombstones() {
    let (dir, mut session) = saved_fixture();
    let replacement = session.clone();
    register_child(&mut session, POST_AGENT);
    let stale = HistorySnapshot::new(vec![user_message(POST_TEXT)]);
    assert!(session.adopt_subagent_history(POST_AGENT.into(), &stale));
    session.replace_authoritative(replacement).unwrap();
    assert!(!session.adopt_subagent_history(POST_AGENT.into(), &stale));
    session.prune_orphans(|_| Vec::new());
    session.replace_authoritative(session.clone()).unwrap();
    assert!(!session.adopt_subagent_history(POST_AGENT.into(), &stale));
    assert!(session.subagent_messages().is_empty());
    session.save_to(dir.path()).unwrap();
    assert!(
        TestSession::load_from(session.id, dir.path())
            .unwrap()
            .subagent_messages()
            .is_empty()
    );
    let fresh = HistorySnapshot::new(vec![user_message(PENDING_DRAFT)]);
    let revision = session.revision();
    assert!(!session.adopt_subagent_history(POST_AGENT.into(), &fresh));
    assert_eq!(session.revision(), revision);
    register_child(&mut session, POST_AGENT);
    assert!(!session.adopt_subagent_history(POST_AGENT.into(), &stale));
    assert!(session.adopt_subagent_history(POST_AGENT.into(), &fresh));
}

#[test]
fn individual_prefix_replacements_preserve_sequence_high_water_after_restart() {
    let (dir, mut session) = saved_fixture();
    let high_water = session.next_state_seq() + POST_APPEND_COUNT as u64;
    session.push_state(plugin_record(high_water, Some(Value::Bool(true))));
    session.replace_state(Vec::new());
    session.replace_agent_revisions(Vec::new());
    session.save_to(dir.path()).unwrap();
    let session = TestSession::load_from(session.id, dir.path()).unwrap();
    assert_eq!(session.sequence_high_water(), Some(high_water));
    assert_eq!(session.next_state_seq(), high_water + 1);
}

fn records(dir: &Path, id: MakimaId) -> Vec<Value> {
    fs::read(jsonl_path(dir, id))
        .unwrap()
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect()
}

fn assert_retired_meta_absent(records: &[Value]) {
    for record in records
        .iter()
        .rev()
        .filter(|record| record["t"] == "meta")
        .take(1)
    {
        for key in [
            "plan_path",
            "plan_written",
            "mode",
            "thinking",
            "fast",
            "workflow",
            "session_options",
            "session_rules",
            "yolo",
        ] {
            assert!(
                record.get(key).is_none(),
                "unexpected metadata field: {key}"
            );
        }
    }
}

#[test]
fn unresolved_v2_config_survives_save_and_resolution() {
    let tmp = TempDir::new().unwrap();
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let header = serde_json::json!({"t":"header", "v":2, "id":id, "model":"p/legacy-model", "cwd":"/legacy", "created_at":1});
    let meta = serde_json::json!({
        "t":"meta", "title":"legacy", "token_usage":null, "updated_at":2,
        "mode":{"custom":"removed-mode"}, "thinking":{"kind":"off"},
        "fast":true, "workflow":true, "session_options":{"custom":"option"},
        "session_rules":[{"tool":"bash", "effect":"deny"}], "yolo":false,
        "plan_path":"plan.md", "plan_written":true
    });
    fs::write(jsonl_path(tmp.path(), id), format!("{header}\n{meta}\n")).unwrap();
    let mut session = TestSession::load_from(id, tmp.path()).unwrap();
    let legacy = session.meta.clone();
    session.meta.input_draft = Some(PENDING_DRAFT.into());
    session.save_to(tmp.path()).unwrap();
    let mut loaded = TestSession::load_from(id, tmp.path()).unwrap();
    assert_eq!(loaded.meta.mode, legacy.mode);
    assert_eq!(loaded.meta.thinking, legacy.thinking);
    assert_eq!(loaded.meta.session_options, legacy.session_options);
    assert!(loaded.meta.fast && loaded.meta.workflow);
    assert_retired_meta_absent(&records(tmp.path(), id));
    assert!(
        records(tmp.path(), id)
            .last()
            .unwrap()
            .get("legacy_config")
            .is_some()
    );
    loaded.save_to(tmp.path()).unwrap();
    loaded.push_message(user_message("before resolution"));
    loaded.save_to(tmp.path()).unwrap();
    let mut loaded = TestSession::load_from(id, tmp.path()).unwrap();
    loaded.resolve_legacy_mode(resolved_mode()).unwrap();
    let count = loaded.state().len();
    loaded.resolve_legacy_mode(resolved_mode()).unwrap();
    assert_eq!(loaded.state().len(), count);
    loaded.save_to(tmp.path()).unwrap();
    loaded.push_message(user_message("after resolution"));
    loaded.save_to(tmp.path()).unwrap();
    let appended_records = records(tmp.path(), id);
    assert_retired_meta_absent(&appended_records);
    assert!(
        appended_records
            .last()
            .unwrap()
            .get("legacy_config")
            .is_none()
    );
    loaded.save_to(tmp.path()).unwrap();
    let loaded = TestSession::load_from(id, tmp.path()).unwrap();
    let view = loaded.latest_state().unwrap();
    let config = view.scopes[&loaded.root_agent_id()]
        .config
        .as_ref()
        .unwrap();
    assert_eq!(config.thinking, legacy.thinking);
    assert_eq!(config.options.values, legacy.session_options);
    assert!(config.fast && config.workflow);
    assert_eq!(config.mode, resolved_mode());
    assert_eq!(view.scopes[&None].rules, legacy.session_rules);
    assert_eq!(view.scopes[&None].yolo, legacy.yolo);
    let plans: PlanSlot = serde_json::from_value(
        view.scopes[&None].plugins[PLAN_STATE_KEY]
            .value
            .clone()
            .unwrap(),
    )
    .unwrap();
    let plan = &plans[&loaded.root_agent_id().unwrap()];
    assert_eq!(plan.path, Path::new("plan.md"));
    assert!(plan.written);
    assert!(plan.approved.is_none());
    assert_eq!(loaded.meta.input_draft.as_deref(), Some(PENDING_DRAFT));
    let records = records(tmp.path(), id);
    assert_retired_meta_absent(&records);
    assert!(records.last().unwrap().get("legacy_config").is_none());
}

#[test]
fn config_and_rules_append_ignore_stale_legacy_payload_and_seed_only_once() {
    let tmp = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    session.resolve_legacy_mode(resolved_mode()).unwrap();
    let root = session.root_agent_id().unwrap();
    session.save_to(tmp.path()).unwrap();
    let mut config = session.root_config().unwrap().unwrap();
    config.fast = true;
    config
        .options
        .values
        .insert("persistent".into(), "committed".into());
    session.push_state(StoredStateRecord {
        seq: session.next_state_seq(),
        agent: Some(root),
        generation: 0,
        change: StateChange::Config(config.clone()),
    });
    session.push_state(StoredStateRecord {
        seq: session.next_state_seq(),
        agent: None,
        generation: 0,
        change: StateChange::Rules {
            rules: Vec::new(),
            yolo: Some(false),
        },
    });
    session.save_to(tmp.path()).unwrap();
    let count = session.state().len();
    let stale_meta = serde_json::json!({
        "t":"meta", "title":"stale", "token_usage":null, "updated_at":3,
        "legacy_config": {
            "mode":"plan", "thinking":{"kind":"off"}, "fast":false, "workflow":true,
            "session_options":{"persistent":"stale"}, "session_rules":[], "yolo":true
        }
    });
    writeln!(
        OpenOptions::new()
            .append(true)
            .open(jsonl_path(tmp.path(), session.id))
            .unwrap(),
        "{stale_meta}"
    )
    .unwrap();
    let mut loaded = TestSession::load_from(session.id, tmp.path()).unwrap();
    assert!(loaded.legacy_config.is_none());
    loaded.resolve_legacy_mode(resolved_mode()).unwrap();
    assert_eq!(loaded.state().len(), count);
    let view = loaded.latest_state().unwrap();
    assert_eq!(view.scopes[&Some(root)].config.as_ref(), Some(&config));
    assert_eq!(view.scopes[&None].yolo, Some(false));
    loaded.save_to(tmp.path()).unwrap();
    let records = records(tmp.path(), session.id);
    assert_retired_meta_absent(&records);
    assert!(records.last().unwrap().get("legacy_config").is_none());
}

#[test]
fn fresh_root_binding_is_idempotent_and_not_legacy() {
    let tmp = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    let revision = session.revision();
    session.bind_root_id(root).unwrap();
    assert_eq!(session.revision(), revision);
    let agent = &session.agents()[&root];
    assert_eq!(agent.lifecycle, StoredAgentLifecycle::Open);
    assert!(agent.parent.is_none());
    assert!(!agent.legacy && !agent.ancestry_unknown);
    assert!(session.state().is_empty());
    session.save_to(tmp.path()).unwrap();
    assert_same_session(
        &TestSession::load_from(session.id, tmp.path()).unwrap(),
        &session,
    );
}

#[test_case(false; "fresh_root")]
#[test_case(true; "published_root")]
fn established_root_rebind_refuses_without_mutation_or_disk_changes(reload: bool) {
    let tmp = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    let original = AgentId::generate();
    session.bind_root_id(original).unwrap();
    session.resolve_legacy_mode(resolved_mode()).unwrap();
    session.save_to(tmp.path()).unwrap();
    if reload {
        session = TestSession::load_from(session.id, tmp.path()).unwrap();
    }
    let before = session.clone();
    let bytes = fs::read(jsonl_path(tmp.path(), session.id)).unwrap();
    let replacement = AgentId::generate();
    assert!(matches!(session.bind_root_id(replacement),
        Err(SessionError::RootIdMismatch { stored_id, given_id })
            if stored_id == original && given_id == replacement));
    assert_eq!(session.revision(), before.revision());
    assert_same_session(&session, &before);
    assert_eq!(fs::read(jsonl_path(tmp.path(), session.id)).unwrap(), bytes);
}

#[test]
fn legacy_config_resolution_seeds_host_config_once_and_preserves_metadata() {
    let tmp = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "legacy-model"), "/legacy");
    let legacy_meta = session.meta.clone();
    let config = StoredAgentConfig {
        cwd: "/restored".into(),
        model: model_id("discovered-model"),
        thinking: Some(StoredThinking::Adaptive),
        fast: true,
        workflow: true,
        compaction: None,
        mode: resolved_mode(),
        options: StoredOptions {
            values: [("host.option".to_owned(), "restored".to_owned())].into(),
            pending_fast_model: None,
        },
    };
    session.resolve_legacy_config(config.clone()).unwrap();
    let root = session.root_agent_id().unwrap();
    let revision = session.revision();
    let mut different = config.clone();
    different.model = model_id("must-not-overwrite");
    session.resolve_legacy_config(different).unwrap();
    session.resolve_legacy_mode(resolved_mode()).unwrap();
    assert_eq!(session.revision(), revision);
    assert_eq!(session.meta, legacy_meta);
    session.save_to(tmp.path()).unwrap();
    let loaded = TestSession::load_from(session.id, tmp.path()).unwrap();
    assert_same_session(&loaded, &session);
    assert_eq!(
        loaded.latest_state().unwrap().scopes[&Some(root)]
            .config
            .as_ref(),
        Some(&config)
    );
}

#[test_case(false, false; "legacy_slot")]
#[test_case(true, false; "canonical_value_wins")]
#[test_case(true, true; "canonical_tombstone_wins")]
fn legacy_plan_migration_respects_canonical_presence(canonical: bool, tombstone: bool) {
    let tmp = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/tmp");
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    let mut record = plugin_record(
        session.next_state_seq(),
        Some(serde_json::json!({"path":"legacy.md", "written":true})),
    );
    if let StateChange::Plugin { key, .. } = &mut record.change {
        *key = LEGACY_PLAN_SLOT.into();
    }
    session.push_state(record);
    if canonical {
        let mut record = plugin_record(
            session.next_state_seq(),
            (!tombstone).then(|| serde_json::json!({})),
        );
        if let StateChange::Plugin { key, .. } = &mut record.change {
            *key = PLAN_STATE_KEY.into();
        }
        session.push_state(record);
    }
    session.save_to(tmp.path()).unwrap();
    let loaded = TestSession::load_from(session.id, tmp.path()).unwrap();
    let view = loaded.latest_state().unwrap();
    let value = &view.scopes[&None].plugins[PLAN_STATE_KEY].value;
    if canonical {
        assert_eq!(*value, (!tombstone).then(|| serde_json::json!({})));
    } else {
        let plans: PlanSlot = serde_json::from_value(value.clone().unwrap()).unwrap();
        assert_eq!(plans[&root].path, Path::new("legacy.md"));
        assert!(plans[&root].written);
        assert!(plans[&root].approved.is_none());
    }
    let mut loaded = loaded;
    loaded.save_to(tmp.path()).unwrap();
    let reloaded = TestSession::load_from(session.id, tmp.path()).unwrap();
    assert_eq!(loaded.state(), reloaded.state());
}

#[test_case(2; "v2")]
#[test_case(3; "v3")]
fn plan_metadata_is_load_only_and_root_rekey_preserves_plan_map(version: u32) {
    let tmp = TempDir::new().unwrap();
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let header = serde_json::json!({"t":"header", "v":version, "id":id, "model":"p/model", "cwd":"/tmp", "created_at":1});
    let meta = serde_json::json!({"t":"meta", "title":"plan", "token_usage":null, "updated_at":2, "plan_path":"legacy.md", "plan_written":true});
    fs::write(jsonl_path(tmp.path(), id), format!("{header}\n{meta}\n")).unwrap();
    let mut session = TestSession::load_from(id, tmp.path()).unwrap();
    let previous = session.root_agent_id().unwrap();
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    let view = session.latest_state().unwrap();
    let plans: PlanSlot = serde_json::from_value(
        view.scopes[&None].plugins[PLAN_STATE_KEY]
            .value
            .clone()
            .unwrap(),
    )
    .unwrap();
    assert!(!plans.contains_key(&previous));
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[&root].path, Path::new("legacy.md"));
    assert!(plans[&root].written);
    assert!(plans[&root].approved.is_none());
    session.save_to(tmp.path()).unwrap();
    assert_retired_meta_absent(&records(tmp.path(), id));
    let loaded = TestSession::load_from(id, tmp.path()).unwrap();
    assert_eq!(loaded.state(), session.state());
}

#[test_case(None, false, false; "metadata_only")]
#[test_case(Some(&["replacement prompt", "second prompt"]), false, false; "replace_queue")]
#[test_case(Some(&[]), false, false; "clear_queue")]
#[test_case(Some(&["superseded prompt"]), true, false; "reset_from_meta")]
#[test_case(None, false, true; "clear_on_root_fork")]
fn v2_queue_folds_into_draft_on_load_and_migration(
    queued_record: Option<&[&str]>,
    reset_meta: bool,
    root_fork: bool,
) {
    const QUEUED: &str = "legacy queued prompt";
    const NEW_DRAFT: &str = "new draft";
    const FORK_NOTE: &str = "rewound";
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let mut legacy = vec![
        serde_json::json!({"t":"header", "v":2, "id":id, "model":"p/model", "cwd":"/tmp", "created_at":1}),
        serde_json::json!({"t":"meta", "title":"legacy", "token_usage":null, "updated_at":2, "input_draft":PENDING_DRAFT, "queued_messages":[QUEUED]}),
    ];
    if let Some(messages) = queued_record {
        legacy.push(serde_json::json!({"t":"queued", "messages":messages}));
        legacy.push(serde_json::json!({"t":"draft", "text":NEW_DRAFT}));
    }
    if reset_meta {
        legacy.push(serde_json::json!({"t":"meta", "title":"legacy", "token_usage":null, "updated_at":3, "input_draft":PENDING_DRAFT}));
    }
    if root_fork {
        let fork = SessionRecord::<Value, Value, Value>::Fork {
            agent: id.to_string().parse().unwrap(),
            target: None,
            note_id: MakimaId::generate(),
            note: FORK_NOTE.into(),
            conversation: ConversationState::fresh(None),
            input_draft: Some(NEW_DRAFT.into()),
            cleared_turns: Vec::new(),
        };
        legacy.push(serde_json::to_value(fork).unwrap());
    }
    let expected_draft = if reset_meta {
        PENDING_DRAFT.to_owned()
    } else if root_fork {
        NEW_DRAFT.to_owned()
    } else if let Some(messages) = queued_record {
        [NEW_DRAFT]
            .into_iter()
            .chain(messages.iter().copied())
            .collect::<Vec<_>>()
            .join("\n\n")
    } else {
        format!("{PENDING_DRAFT}\n\n{QUEUED}")
    };
    let legacy = encode_records(&legacy).unwrap();
    let path = jsonl_path(dir, id);
    fs::write(&path, &legacy).unwrap();

    let session = TestSession::load_from(id, dir).unwrap();
    assert_eq!(
        session.meta.input_draft.as_deref(),
        Some(expected_draft.as_str())
    );
    assert_eq!(session.messages().len(), usize::from(root_fork));
    assert_eq!(fs::read(&path).unwrap(), legacy);

    migrate_before_append(dir, &session).unwrap();
    let archive = archive_dir_for(dir, id).join("v2.jsonl");
    assert_eq!(fs::read(archive).unwrap(), legacy);
    assert!(
        records(dir, id)
            .iter()
            .all(|record| { record["t"] != "queued" && record.get("queued_messages").is_none() })
    );
    let migrated = TestSession::load_from(id, dir).unwrap();
    assert_eq!(
        migrated.meta.input_draft.as_deref(),
        Some(expected_draft.as_str())
    );
    assert_eq!(migrated.messages(), session.messages());
}

#[test_case("unique", true; "unique_child")]
#[test_case("orphan", true; "unlisted_transcript")]
#[test_case("duplicate", false; "duplicate_transcript_key")]
#[test_case("ambiguous", false; "ambiguous_identity")]
#[test_case("shared-id", false; "conflicting_historical_ids")]
#[test_case("missing", false; "missing_transcript")]
fn v2_post_links_migrate_to_durable_ids_and_survive_rewrite(case: &str, available: bool) {
    const KEY: &str = "legacy-post-child";
    let tmp = TempDir::new().unwrap();
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let header = serde_json::json!({"t":"header", "v":2, "id":id, "model":"p/m", "cwd":"/tmp", "created_at":1});
    let child = serde_json::json!({
        "tool_use_id":KEY, "name":KEY, "ambiguous":case == "ambiguous", "agent_id":"old-id",
    });
    let children = match case {
        "orphan" | "missing" => Vec::new(),
        "duplicate" => vec![child.clone(), child],
        "shared-id" => vec![
            child,
            serde_json::json!({
                "tool_use_id":"other-key", "name":KEY, "agent_id":"old-id",
            }),
        ],
        _ => vec![child],
    };
    let meta = serde_json::json!({"t":"meta", "title":"legacy", "token_usage":null, "updated_at":2, "subagents":children});
    let root_message = serde_json::json!({"t":"msg", "d":user_message(POST_TEXT)});
    let post = serde_json::json!({"t":"post", "d":{"chat":null, "after_message":1, "text":POST_TEXT, "agent":KEY}});
    let child_post = serde_json::json!({"t":"post", "d":{"chat":KEY, "after_message":1, "text":POST_TEXT, "agent":KEY}});
    let history = if case == "missing" {
        String::new()
    } else {
        serde_json::json!({"t":"sub_msg", "sub":KEY, "d":user_message(POST_TEXT)}).to_string()
    };
    fs::write(
        jsonl_path(tmp.path(), id),
        format!("{header}\n{root_message}\n{meta}\n{post}\n{child_post}\n{history}\n"),
    )
    .unwrap();
    let loaded = TestSession::load_from(id, tmp.path()).unwrap();
    let target = loaded.posts()[0].post.agent.clone();
    assert_eq!(loaded.posts()[0].agent, None);
    assert_eq!(loaded.posts()[0].after_message, loaded.message_id(0));
    assert!(loaded.posts()[0].after_message.is_some());
    assert_eq!(target.is_some(), available);
    if let Some(target) = &target {
        let target = target.parse::<AgentId>().unwrap();
        assert_eq!(loaded.agents()[&target].transcript_key, KEY);
        assert_eq!(
            loaded.agents()[&target].lifecycle,
            StoredAgentLifecycle::Closed
        );
    }
    if case == "missing" {
        assert_eq!(loaded.posts().len(), 1);
    } else {
        let child = &loaded.posts()[1];
        assert_eq!(child.agent, loaded.child_agent(KEY));
        assert!(child.agent.is_some());
        assert_eq!(
            child.after_message,
            loaded.chat_message_ids(Some(KEY)).first().copied()
        );
        assert!(child.after_message.is_some());
        assert_eq!(child.post.agent, target);
    }
    migrate_before_append(tmp.path(), &loaded).unwrap();
    let rewritten = TestSession::load_from(id, tmp.path()).unwrap();
    assert_eq!(rewritten.posts(), loaded.posts());
}

#[test_case(serde_json::json!({"chat": null, "text": POST_TEXT}); "flattened_post")]
#[test_case(serde_json::json!({"after_message": 1, "post": {"text": POST_TEXT}}); "positional_anchor")]
fn v3_rejects_legacy_post_shapes(post: Value) {
    let tmp = TempDir::new().unwrap();
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let header = serde_json::json!({"t":"header", "v":3, "id":id, "model":"p/m", "cwd":"/tmp", "created_at":1});
    let post = serde_json::json!({"t":"post", "d":post});
    fs::write(jsonl_path(tmp.path(), id), format!("{header}\n{post}\n")).unwrap();
    assert!(matches!(
        TestSession::load_from(id, tmp.path()),
        Err(SessionError::UnreadableRecord { line: 2, .. })
    ));
}

/// A v3 log names every model by `provider/model-id` text: the header, the
/// root config and its pending fast option, a child's spawn selection, and the
/// usage keyed by bare id. It loads structured, and the first append archives
/// it and rewrites it as the current version.
#[test]
fn v3_models_load_structured_and_migrate_before_append() {
    const V3_PROVIDER: &str = "openrouter";
    const V3_MODEL: &str = "openai/gpt-oss-120b";
    const V3_SPEC: &str = "openrouter/openai/gpt-oss-120b";
    const CHILD_SPEC: &str = "anthropic/claude-haiku-4";
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let root = AgentId::generate();
    let child = AgentId::generate();
    let agent = |seq: u64, agent: AgentId, parent: Option<AgentId>, spec: Value| {
        serde_json::json!({"t":"agent", "seq":seq, "d":{
            "id":agent, "parent":parent, "depth":u32::from(parent.is_some()),
            "transcript_key":agent.to_string(), "lifecycle":"open", "ancestry_unknown":false,
            "label":null, "spawned_by_tool_use_id":null, "spec":spec, "restorable":{"Ok":null},
            "usage":{}, "created_seq":seq, "updated_seq":seq, "legacy":false}})
    };
    let child_spec = serde_json::json!({"model":{"spec":CHILD_SPEC, "thinking":"high"},
        "system":"", "tools":[], "audience":"general", "mcp":false, "output_schema":null,
        "name":null, "silent":false, "auto_deliver":true, "inherit_provider":false,
        "mode_ceiling":{"restrict_write_to":null, "tools":null}, "plugin":null});
    let records = [
        serde_json::json!({"t":"header", "v":3, "id":id, "model":V3_SPEC, "cwd":"/tmp", "created_at":1}),
        agent(1, root, None, Value::Null),
        agent(2, child, Some(root), child_spec),
        serde_json::json!({"t":"state", "d":{"seq":3, "agent":root, "generation":0, "change":{
            "kind":"config", "cwd":"/tmp", "model":V3_SPEC, "thinking":null, "fast":false,
            "workflow":false, "mode":serde_json::to_value(resolved_mode()).unwrap(),
            "options":{"fast_pending_model":V3_SPEC, "kept":"yes"}}}}),
        serde_json::json!({"t":"usage", "token_usage":null, "usage_by_model":{V3_MODEL:{"input":7}}}),
    ];
    let legacy = encode_records(&records).unwrap();
    let path = jsonl_path(dir, id);
    fs::write(&path, &legacy).unwrap();

    let model = ModelId::new(V3_PROVIDER, V3_MODEL);
    let loaded = TestSession::load_from(id, dir).unwrap();
    assert_eq!(loaded.model, model);
    let state = loaded.latest_state().unwrap();
    let config = state.scopes[&Some(root)].config.as_ref().unwrap();
    assert_eq!(config.model, model);
    assert_eq!(config.options.pending_fast_model.as_ref(), Some(&model));
    assert_eq!(
        config.options.values,
        [("kept".to_owned(), "yes".to_owned())].into()
    );
    let spawned = loaded.agents()[&child].spec.as_ref().unwrap();
    assert_eq!(
        spawned.model.model_id(),
        Some(ModelId::new("anthropic", "claude-haiku-4"))
    );
    assert!(spawned.model.settings.thinking.is_some());
    assert_eq!(loaded.usage_by_model()[&model].input, 7);

    migrate_before_append(dir, &loaded).unwrap();
    assert_eq!(
        fs::read(archive_dir_for(dir, id).join("v3.jsonl")).unwrap(),
        legacy
    );
    let rewritten = fs::read_to_string(&path).unwrap();
    assert!(!rewritten.contains(V3_SPEC));
    let header: Value = serde_json::from_str(rewritten.lines().next().unwrap()).unwrap();
    assert_eq!(header["v"], super::LOG_FORMAT_VERSION);
    let reloaded = TestSession::load_from(id, dir).unwrap();
    assert_same_session(&reloaded, &loaded);
    assert_eq!(reloaded.usage_by_model(), loaded.usage_by_model());
}

/// Usage was keyed by bare id; a session that moved between providers must
/// give each id the provider whose config the log recorded for it.
#[test]
fn v3_usage_follows_the_provider_each_model_was_configured_under() {
    const FIRST: &str = "anthropic/claude-haiku-4";
    const SECOND: &str = "openrouter/openai/gpt-oss-120b";
    let tmp = TempDir::new().unwrap();
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let root = AgentId::generate();
    let config = |seq: u64, model: &str| {
        serde_json::json!({"t":"state", "d":{"seq":seq, "agent":root, "generation":0, "change":{
            "kind":"config", "cwd":"/tmp", "model":model, "thinking":null, "fast":false,
            "workflow":false, "mode":serde_json::to_value(resolved_mode()).unwrap(),
            "options":{}}}})
    };
    let records = [
        serde_json::json!({"t":"header", "v":3, "id":id, "model":SECOND, "cwd":"/tmp", "created_at":1}),
        config(1, FIRST),
        config(2, SECOND),
        serde_json::json!({"t":"usage", "token_usage":null, "usage_by_model":{
            "claude-haiku-4":{"input":3}, "openai/gpt-oss-120b":{"input":5}}}),
    ];
    fs::write(
        jsonl_path(tmp.path(), id),
        encode_records(&records).unwrap(),
    )
    .unwrap();

    let loaded = TestSession::load_from(id, tmp.path()).unwrap();
    let usage = loaded.usage_by_model();
    assert_eq!(usage.len(), 2);
    assert_eq!(usage[&ModelId::new("anthropic", "claude-haiku-4")].input, 3);
    assert_eq!(
        usage[&ModelId::new("openrouter", "openai/gpt-oss-120b")].input,
        5
    );
}

#[test]
fn v3_unparseable_model_text_is_unreadable() {
    let tmp = TempDir::new().unwrap();
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let header = serde_json::json!({"t":"header", "v":3, "id":id, "model":"no-provider", "cwd":"/tmp", "created_at":1});
    fs::write(jsonl_path(tmp.path(), id), format!("{header}\n")).unwrap();
    assert!(TestSession::load_from(id, tmp.path()).is_err());
}

#[test]
fn v2_migration_preserves_legacy_metadata_and_resolves_mode_only_on_request() {
    let tmp = TempDir::new().unwrap();
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let header = serde_json::json!({"t":"header", "v":2, "id":id, "model":"p/legacy-model", "cwd":"/legacy", "created_at":1});
    let child = serde_json::json!({
        "tool_use_id":"duplicate", "agent_id":"old-id", "name":"legacy",
        "model":"p/legacy-child-model", "thinking":{"kind":"off"}, "fast":true,
    });
    let meta = serde_json::json!({
        "t":"meta", "title":"legacy", "token_usage":null, "updated_at":2,
        "subagents":[child.clone(),child], "mode":{"custom":"removed-mode"},
        "subagent_conversations":{"orphan":"original-conversation"},
        "thinking":{"kind":"off"}, "fast":true, "workflow":true,
        "session_options":{"custom":"option"}, "session_rules":[{"tool":"bash", "effect":"deny"}],
        "yolo":false, "plan_path":"plan.md", "plan_written":true
    });
    let orphan =
        serde_json::json!({"t":"sub_msg", "sub":"orphan", "d":user_message("orphan history")});
    let path = jsonl_path(tmp.path(), id);
    fs::write(&path, format!("{header}\n{meta}\n{orphan}\n")).unwrap();
    let mut session = TestSession::load_from(id, tmp.path()).unwrap();
    let root = session.root_agent_id().unwrap();
    assert_eq!(
        session.meta.mode,
        Some(StoredMode::Custom("removed-mode".into()))
    );
    let view = session.latest_state().unwrap();
    assert!(
        view.scopes
            .get(&Some(root))
            .is_none_or(|scope| scope.config.is_none())
    );
    assert_eq!(view.scopes[&None].rules, session.meta.session_rules);
    assert_eq!(view.scopes[&None].yolo, Some(false));
    let plans: PlanSlot = serde_json::from_value(
        view.scopes[&None].plugins[PLAN_STATE_KEY]
            .value
            .clone()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(plans[&root].path, Path::new("plan.md"));
    assert!(plans[&root].written);
    assert!(plans[&root].approved.is_none());
    let children: Vec<_> = session
        .agents()
        .values()
        .filter(|agent| agent.parent.is_some())
        .collect();
    assert_eq!(children.len(), 3);
    assert_eq!(
        children
            .iter()
            .map(|agent| agent.id)
            .collect::<BTreeSet<_>>()
            .len(),
        3
    );
    for agent in children {
        assert_eq!(agent.parent, Some(root));
        assert!(agent.legacy && agent.ancestry_unknown);
        assert_eq!(agent.lifecycle, StoredAgentLifecycle::Closed);
        assert_eq!(agent.restorable, Err(LEGACY_CHILD_UNRESTORABLE.to_owned()));
        assert!(agent.spec.is_none());
        if agent.transcript_key == "duplicate" {
            let config = view.scopes[&Some(agent.id)].config.as_ref().unwrap();
            assert_eq!(config.model, ModelId::new("p", "legacy-child-model"));
            assert_eq!(config.thinking, Some(StoredThinking::Off));
            assert!(config.fast);
        }
    }
    let orphan = session.subagent_history_snapshot("orphan").unwrap();
    assert_eq!(orphan.messages.as_slice(), [user_message("orphan history")]);
    assert_eq!(
        orphan.conversation.as_ref().unwrap().id.as_ref(),
        "original-conversation"
    );
    let legacy_meta = session.meta.clone();
    session.save_to(tmp.path()).unwrap();
    let mut session = TestSession::load_from(id, tmp.path()).unwrap();
    assert_eq!(session.meta, legacy_meta);
    assert_eq!(session.root_agent_id(), Some(root));
    let rewritten = session.subagent_history_snapshot("orphan").unwrap();
    assert_eq!(rewritten.messages, orphan.messages);
    assert_eq!(rewritten.ids, orphan.ids);
    assert_eq!(rewritten.conversation, orphan.conversation);
    assert!(records(tmp.path(), id).iter().all(|record| {
        record["t"] != "sub_msg"
            && record.get("subagents").is_none()
            && record.get("subagent_conversations").is_none()
    }));
    assert!(
        session
            .latest_state()
            .unwrap()
            .scopes
            .get(&Some(root))
            .is_none_or(|scope| scope.config.is_none())
    );
    session.resolve_legacy_mode(resolved_mode()).unwrap();
    let revision = session.revision();
    session.resolve_legacy_mode(resolved_mode()).unwrap();
    assert_eq!(session.revision(), revision);
    session.save_to(tmp.path()).unwrap();
    let reloaded = TestSession::load_from(id, tmp.path()).unwrap();
    assert_same_session(&reloaded, &session);
    let config = reloaded.latest_state().unwrap().scopes[&Some(root)]
        .config
        .clone()
        .unwrap();
    assert_eq!(config.mode, resolved_mode());
    assert_eq!(config.model, ModelId::new("p", "legacy-model"));
    assert_eq!(config.cwd, "/legacy");
    assert_eq!(config.thinking, Some(StoredThinking::Off));
    assert!(config.fast && config.workflow);
    assert_eq!(config.options.values, legacy_meta.session_options);
    assert_eq!(
        reloaded.subagent_messages()["orphan"][0],
        user_message("orphan history")
    );
}

#[test_case(b"{\"t\":\"state\",\"d\":{}}\n"; "malformed_state")]
#[test_case(b"{\"t\":\"agent\",\"seq\":1,\"d\":{}}\n"; "malformed_agent")]
fn malformed_v3_records_refuse_load_without_modifying_disk(record: &[u8]) {
    let tmp = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    session.save_to(tmp.path()).unwrap();
    let path = jsonl_path(tmp.path(), session.id);
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(record)
        .unwrap();
    let bytes = fs::read(&path).unwrap();
    assert!(matches!(
        TestSession::load_from(session.id, tmp.path()),
        Err(SessionError::UnreadableRecord { .. })
    ));
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

fn user_message(text: &str) -> Value {
    text_message("user", text)
}

fn assistant_message(text: &str) -> Value {
    text_message("assistant", text)
}

fn text_message(role: &str, text: &str) -> Value {
    serde_json::json!({
        "role": role,
        "content": [{"type": "text", "text": text}]
    })
}

fn write_jsonl(path: &Path, session: &TestSession) {
    let mut file = std::fs::File::create(path).unwrap();
    write_full_session(&mut file, session).unwrap();
}

fn append_raw_msg(path: &Path, message: Value) {
    // Tag first, matching the `SessionRecord` layout the real appends write:
    // the scan classifies lines by that prefix.
    let record = format!(r#"{{"t":"msg","d":{message}}}"#);
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(record.as_bytes()).unwrap();
    file.write_all(b"\n").unwrap();
}

#[test]
fn prune_orphans_drops_unreachable_tool_state() {
    fn ids(m: &Value) -> Vec<String> {
        vec![m.as_str().unwrap().to_owned()]
    }
    let mut session: TestSession = Session::new(ModelId::new("p", "model"), "/p");
    session.push_message("task-live".into());
    let live = register_child(&mut session, "task-live");
    let stale = register_child(&mut session, "task-stale");
    session.set_subagent_messages("task-live".into(), vec!["sub-tool".into()]);
    session.set_subagent_messages("task-stale".into(), vec!["stale-sub-tool".into()]);
    for id in ["task-live", "sub-tool", "stale-sub-tool", "orphan"] {
        session.insert_tool_output(id.into(), Value::Null);
    }

    session.prune_orphans(ids);

    assert_eq!(
        session.subagent_messages().keys().collect::<Vec<_>>(),
        ["task-live"]
    );
    assert!(session.agents().contains_key(&live));
    assert!(session.agents().contains_key(&stale));
    let mut outputs: Vec<_> = session.tool_outputs().keys().cloned().collect();
    outputs.sort();
    assert_eq!(outputs, ["sub-tool", "task-live"]);
}

#[test]
fn roundtrip_save_load() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(
        ModelId::new("anthropic", "claude-sonnet-4"),
        "/home/test/project",
    );
    session.push_message(user_message("hello"));
    register_child(&mut session, "tool-1");
    session.set_subagent_messages(
        "tool-1".into(),
        vec![user_message("sub-prompt"), assistant_message("sub-reply")],
    );
    session.save_to(dir).unwrap();

    let loaded = TestSession::load_from(session.id, dir).unwrap();
    assert_eq!(loaded.id, session.id);
    assert_eq!(loaded.model, ModelId::new("anthropic", "claude-sonnet-4"));
    assert_eq!(loaded.cwd, "/home/test/project");
    assert_eq!(loaded.messages().len(), 1);
    assert_eq!(loaded.subagent_messages["tool-1"].len(), 2);
}

#[cfg(windows)]
#[test_case(false; "unblocked")]
#[test_case(true; "sharing_violation")]
fn v2_migration_publishes_durable_files(blocked: bool) {
    let dir = TempDir::new().unwrap();
    let dir = dir.path();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    session.save_to(dir).unwrap();
    let path = jsonl_path(dir, session.id);
    let original = fs::read(&path).unwrap();
    let mut records: Vec<Value> = original
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    records[0]["v"] = Value::from(super::LEGACY_LOG_FORMAT_VERSION);
    let legacy = encode_records(&records).unwrap();
    fs::write(&path, &legacy).unwrap();
    let lease = session_lock::claim(dir, &session.id).unwrap().unwrap();
    let guard = lease.publication_guard();
    let entry_count = fs::read_dir(dir).unwrap().count();
    let archive = archive_dir_for(dir, session.id).join("v2.jsonl");
    let migrate = || guard.publish(|| super::initialize_session_log(dir, &session));
    if blocked {
        let _blocker = OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .open(&path)
            .unwrap();
        assert!(matches!(
            migrate().unwrap().unwrap(),
            Err(SessionError::Storage(StorageError::Io(_)))
        ));
        assert_eq!(fs::read(&path).unwrap(), legacy);
        assert_eq!(fs::read_dir(dir).unwrap().count(), entry_count + 1);
        assert_eq!(fs::read(&archive).unwrap(), legacy);
    }

    migrate().unwrap().unwrap().unwrap();
    assert_eq!(fs::read_dir(dir).unwrap().count(), entry_count + 1);
    assert_eq!(fs::read_dir(archive.parent().unwrap()).unwrap().count(), 1);
    assert_eq!(fs::read(&path).unwrap(), original);
    assert_eq!(fs::read(&archive).unwrap(), legacy);
    for path in [&path, &archive] {
        let attributes = fs::metadata(path).unwrap().file_attributes();
        assert_eq!(attributes & FILE_ATTRIBUTE_TEMPORARY, 0);
    }
}

#[test]
fn roundtrip_usage_by_model() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession =
        Session::new(ModelId::new("anthropic", "claude-sonnet-4"), "/project");
    session.add_model_usage(
        &model_id("claude-sonnet-4"),
        StoredTokenUsage {
            input: 100,
            output: 20,
            cache_creation: 5,
            cache_read: 40,
            cost: Some(SONNET_COST),
        },
    );
    session.add_model_usage(
        &model_id("claude-haiku-4"),
        StoredTokenUsage {
            input: 30,
            output: 10,
            cost: Some(HAIKU_COST),
            ..Default::default()
        },
    );
    session.save_to(dir).unwrap();

    let loaded = TestSession::load_from(session.id, dir).unwrap();
    let sonnet = &loaded.usage_by_model()[&model_id("claude-sonnet-4")];
    assert_eq!(sonnet.input, 100);
    assert_eq!(sonnet.output, 20);
    assert_eq!(sonnet.cache_read, 40);
    assert_eq!(sonnet.total_input(), 145);
    assert_eq!(sonnet.cost, Some(SONNET_COST));
    assert_eq!(
        loaded.usage_by_model()[&model_id("claude-haiku-4")].total(),
        40
    );
    assert_eq!(
        loaded.usage_by_model()[&model_id("claude-haiku-4")].cost,
        Some(HAIKU_COST)
    );
}

fn usage(input: u32, cost: Option<f64>) -> StoredTokenUsage {
    StoredTokenUsage {
        input,
        cost,
        ..Default::default()
    }
}

/// The usage entry the last saved meta record holds for {model}.
fn saved_usage(dir: &Path, id: MakimaId, model: &ModelId) -> Value {
    let text = fs::read_to_string(jsonl_path(dir, id)).unwrap();
    let meta = text
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .rfind(|record| record["t"] == "meta")
        .expect("saved session has a meta record");
    meta["usage_by_model"]
        .as_array()
        .expect("usage is a list of entries")
        .iter()
        .find(|entry| entry["provider"] == *model.provider && entry["id"] == *model.id)
        .expect("saved usage has an entry for the model")
        .clone()
}

/// An entry without `cost` loads unpriced with its counters intact, and
/// saving it back must not mint one.
#[test]
fn unpriced_usage_entry_stays_unpriced_on_disk() {
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let json = format!(
        r#"{{"t":"header","v":2,"id":"{FIXTURE_ID}","model":"p/m","cwd":"/","created_at":0}}
{{"t":"meta","title":"t","token_usage":null,"updated_at":0,"usage_by_model":{{"m":{{"input":7,"output":3}}}}}}"#
    );
    let tmp = TempDir::new().unwrap();
    fs::write(
        tmp.path().join(format!("{FIXTURE_ID}.jsonl")),
        format!("{json}\n"),
    )
    .unwrap();

    let mut loaded = TestSession::load_from(id, tmp.path()).unwrap();
    let entry = loaded.usage_by_model()[&model_id("m")];
    assert_eq!(entry.cost, None, "no key means unpriced, not free");
    assert_eq!((entry.input, entry.output), (7, 3));

    let dir = tmp.path().join("rewritten");
    fs::create_dir(&dir).unwrap();
    loaded.save_to(&dir).unwrap();
    assert!(
        saved_usage(&dir, id, &model_id("m")).get("cost").is_none(),
        "an unpriced entry writes no cost key"
    );
}

/// What a turn billed is written verbatim, read back verbatim, and keeps
/// adding up after a reload. A later unpriced turn must not throw away what
/// the earlier ones paid.
#[test]
fn recorded_costs_survive_a_reload_and_keep_adding_up() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession =
        Session::new(ModelId::new("anthropic", "claude-sonnet-4"), "/project");
    session.add_model_usage(&model_id("claude-sonnet-4"), usage(100, Some(SONNET_COST)));
    session.add_model_usage(&model_id("claude-haiku-4"), usage(30, None));
    session.save_to(dir).unwrap();

    let on_disk = saved_usage(dir, session.id, &model_id("claude-sonnet-4"));
    assert_eq!(on_disk["cost"], Value::from(SONNET_COST));

    let mut loaded = TestSession::load_from(session.id, dir).unwrap();
    loaded.add_model_usage(&model_id("claude-sonnet-4"), usage(50, None));
    loaded.add_model_usage(&model_id("claude-haiku-4"), usage(10, Some(HAIKU_COST)));

    let sonnet = loaded.usage_by_model()[&model_id("claude-sonnet-4")];
    assert_eq!((sonnet.input, sonnet.cost), (150, Some(SONNET_COST)));
    let haiku = loaded.usage_by_model()[&model_id("claude-haiku-4")];
    assert_eq!((haiku.input, haiku.cost), (40, Some(HAIKU_COST)));
}

#[test]
fn usage_by_model_absent_when_meta_omits_it() {
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let json = format!(
        r#"{{"t":"header","v":2,"id":"{FIXTURE_ID}","model":"p/m","cwd":"/","created_at":0}}
{{"t":"meta","title":"t","token_usage":null,"updated_at":0}}"#
    );
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join(format!("{FIXTURE_ID}.jsonl"));
    fs::write(&path, json).unwrap();
    let loaded = TestSession::load_from(id, tmp.path()).unwrap();
    assert!(loaded.usage_by_model().is_empty());
}

#[test]
fn roundtrip_jsonl_incremental() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    session.push_message(user_message("first"));

    session.save_to(dir).unwrap();

    session.push_message(assistant_message("reply"));
    session.push_message(user_message("second"));
    session.tool_outputs.insert(
        "tool-1".into(),
        Arc::new(serde_json::json!({"result": "ok"})),
    );
    register_child(&mut session, "sub-1");
    session.set_subagent_messages("sub-1".into(), vec![user_message("sub-prompt")]);
    session.save_to(tmp.path()).unwrap();

    session.set_subagent_messages(
        "sub-1".into(),
        vec![user_message("sub-prompt"), assistant_message("sub-reply")],
    );
    register_child(&mut session, "sub-2");
    session.set_subagent_messages("sub-2".into(), vec![user_message("sub-2-prompt")]);
    session.save_to(tmp.path()).unwrap();

    let loaded = TestSession::load_from(session.id, dir).unwrap();
    assert_eq!(loaded.messages().len(), 3);
    assert_eq!(loaded.tool_outputs().len(), 1);
    assert!(loaded.tool_outputs().contains_key("tool-1"));
    assert_eq!(loaded.subagent_messages["sub-1"].len(), 2);
    assert_eq!(loaded.subagent_messages["sub-2"].len(), 1);
}

fn stored_post(agent: Option<AgentId>, subject: Option<AgentId>) -> StoredPost {
    StoredPost {
        agent,
        after_message: None,
        post: Post {
            text: POST_TEXT.into(),
            level: PostLevel::Warn,
            agent: subject.map(|id| id.to_string()),
        },
    }
}

#[test_case(false; "in_memory")]
#[test_case(true; "reloaded")]
fn durable_post_references_retain_transcript_keys(reload: bool) {
    const CHILD_KEY: &str = "post-child-transcript";
    const DESCENDANT_KEY: &str = "post-descendant-transcript";
    const ORPHAN_KEY: &str = "post-orphan-transcript";
    let mut session = TestSession::new(ModelId::new("p", "m"), "/project");
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    let mut ids = Vec::new();
    for key in [CHILD_KEY, DESCENDANT_KEY, ORPHAN_KEY] {
        let mut record = root_record(
            AgentId::generate(),
            session.agent_revisions().last().unwrap().0 + 1,
        );
        record.parent = Some(root);
        record.depth = 1;
        record.transcript_key = key.into();
        ids.push(record.id);
        session.push_agent_revision(record.created_seq, record);
        session.set_subagent_messages(key.into(), vec![user_message(key)]);
    }
    let kept = stored_post(Some(root), Some(ids[0]));
    let nested = stored_post(Some(ids[0]), Some(ids[1]));
    session.push_post(kept.clone());
    session.push_post(nested.clone());
    session.push_post(stored_post(Some(ids[2]), Some(ids[2])));
    let tmp = TempDir::new().unwrap();
    if reload {
        session.save_to(tmp.path()).unwrap();
        session = TestSession::load_from(session.id, tmp.path()).unwrap();
    }
    assert_eq!(session.subagent_messages().len(), ids.len());
    session.prune_orphans(|_| Vec::new());
    assert_eq!(
        session.subagent_messages()[CHILD_KEY].as_slice(),
        [user_message(CHILD_KEY)]
    );
    assert_eq!(
        session.subagent_messages()[DESCENDANT_KEY].as_slice(),
        [user_message(DESCENDANT_KEY)]
    );
    assert!(!session.subagent_messages().contains_key(ORPHAN_KEY));
    assert_eq!(session.posts(), [kept, nested]);
}

#[test]
fn prune_orphans_retains_live_children_and_recursive_message_and_post_references() {
    fn ids(message: &Value) -> Vec<String> {
        message
            .as_str()
            .map(|id| vec![id.to_owned()])
            .unwrap_or_default()
    }
    let mut session = TestSession::new(ModelId::new("p", "m"), "/project");
    session.push_message(Value::String(POST_AGENT.into()));
    for (id, references) in [
        (POST_AGENT, vec![Value::String(MESSAGE_DESCENDANT.into())]),
        (MESSAGE_DESCENDANT, vec![Value::String(POST_AGENT.into())]),
        (POST_DESCENDANT, Vec::new()),
        (LIVE_CHILD, Vec::new()),
        (ORPHAN_CHILD, Vec::new()),
    ] {
        register_child(&mut session, id);
        session.set_subagent_messages(id.into(), references);
        session.insert_tool_output(id.into(), Value::Null);
    }
    let kept = stored_post(
        session.child_agent(MESSAGE_DESCENDANT),
        session.child_agent(POST_DESCENDANT),
    );
    let orphan = session.child_agent(ORPHAN_CHILD);
    session.push_post(kept.clone());
    session.push_post(stored_post(orphan, orphan));
    session.prune_orphans_preserving(ids, &[LIVE_CHILD.into()]);
    for id in [POST_AGENT, MESSAGE_DESCENDANT, POST_DESCENDANT, LIVE_CHILD] {
        assert!(session.subagent_messages().contains_key(id));
        assert!(session.tool_outputs().contains_key(id));
    }
    assert!(!session.subagent_messages().contains_key(ORPHAN_CHILD));
    assert!(!session.tool_outputs().contains_key(ORPHAN_CHILD));
    assert_eq!(session.posts(), [kept]);
    let revision = session.revision();
    session.prune_orphans_preserving(ids, &[LIVE_CHILD.into()]);
    assert_eq!(session.revision(), revision);
}

#[test]
fn bootstrap_history_uses_current_root_metadata_over_retained_events() {
    let directory = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    let mut snapshot = HistorySnapshot::new(vec![user_message(PENDING_DRAFT)]);
    snapshot.conversation = Some(super::ConversationState::new("old-conversation".into()));
    session.adopt_history(&snapshot);
    session.meta.compacted = true;
    let current = super::ConversationState::new("current-conversation".into());
    session.meta.conversation = Some(current.clone());
    session.save_to(directory.path()).unwrap();
    let loaded = TestSession::load_from(session.id, directory.path()).unwrap();
    assert!(loaded.history_snapshot().compacted);
    assert_eq!(loaded.history_snapshot().conversation, Some(current));
}

#[test]
fn compacted_history_metadata_round_trips_and_survives_draft_update() {
    let tmp = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "m"), "/project");
    let mut snapshot = HistorySnapshot::new(vec![user_message("summary")]);
    snapshot.compacted = true;
    session.adopt_history(&snapshot);
    assert!(session.history_snapshot().compacted);
    session.save_to(tmp.path()).unwrap();

    let draft = SessionRecord::<Value, Value, Value>::Draft {
        text: Some(PENDING_DRAFT.into()),
    };
    OpenOptions::new()
        .append(true)
        .open(jsonl_path(tmp.path(), session.id))
        .unwrap()
        .write_all(&encode_records(&[draft]).unwrap())
        .unwrap();

    let loaded = TestSession::load_from(session.id, tmp.path()).unwrap();
    assert!(loaded.history_snapshot().compacted);
    assert_eq!(loaded.meta.input_draft.as_deref(), Some(PENDING_DRAFT));
}

#[test]
fn crash_recovery_truncated_line() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    session.push_message(user_message("survives"));
    session.save_to(dir).unwrap();

    let path = jsonl_path(dir, session.id);
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(b"{\"t\":\"msg\",\"d\":{\"trun").unwrap();

    let loaded = TestSession::load_from(session.id, dir).unwrap();
    assert_eq!(loaded.messages().len(), 1);
}

#[test]
fn rewind_compact() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    for i in 0..10 {
        session.push_message(user_message(&format!("msg-{i}")));
    }
    register_child(&mut session, "sub-1");
    session.set_subagent_messages(
        "sub-1".into(),
        vec![user_message("sub-prompt"), assistant_message("sub-reply")],
    );
    session.save_to(dir).unwrap();

    session.truncate_messages(5);
    session.tool_outputs.clear();
    session.subagent_messages.remove("sub-1");
    session.save_to(dir).unwrap();

    session.push_message(user_message("after-compact-1"));
    session.push_message(user_message("after-compact-2"));
    session.push_message(user_message("after-compact-3"));
    session.save_to(tmp.path()).unwrap();

    let loaded = TestSession::load_from(session.id, dir).unwrap();
    assert_eq!(loaded.messages().len(), 8);
    assert_eq!(loaded.subagent_messages()["sub-1"].len(), 2);
}

fn archive_dir_for(dir: &Path, id: MakimaId) -> PathBuf {
    dir.join(ARCHIVE_DIR).join(id.to_string())
}

#[test]
fn rewrite_without_shrink_does_not_archive() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "model"), "/p");
    session.push_message(user_message("one"));
    session.save_to(dir).unwrap();

    session.push_message(user_message("two"));
    session.save_to(dir).unwrap();

    assert!(!archive_dir_for(dir, session.id).exists());
}

#[test]
fn delete_removes_offload_dir() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "model"), "/p");
    session.push_message(user_message("one"));
    session.save_to(dir).unwrap();
    let offload = offload_dir(dir, session.id);
    fs::create_dir_all(&offload).unwrap();
    fs::write(offload.join("0123456789abcdef.txt"), "output").unwrap();

    TestSession::delete_from(session.id, dir).unwrap();
    assert!(!offload.exists());
}

#[cfg(any(unix, windows))]
fn prepare_delete_targets(dir: &Path) -> (TestSession, PathBuf, PathBuf) {
    let mut session: TestSession = Session::new(ModelId::new("p", "model"), "/p");
    session.push_message(user_message("one"));
    session.push_message(user_message("two"));
    session.save_to(dir).unwrap();
    session.replace_messages(vec![user_message("summary")]);
    session.save_to(dir).unwrap();

    let archive = archive_dir_for(dir, session.id);
    let offload = offload_dir(dir, session.id);
    fs::create_dir_all(&offload).unwrap();
    fs::write(offload.join(OFFLOAD_SENTINEL_FILE), OFFLOAD_SENTINEL).unwrap();
    (session, archive, offload)
}

#[cfg(any(unix, windows))]
#[test]
fn delete_supports_trusted_root_aliases() {
    let tmp = TempDir::new().unwrap();
    let actual_root = tmp.path().join("trusted-root");
    let actual_sessions = actual_root.join(SESSIONS_DIR);
    fs::create_dir_all(&actual_sessions).unwrap();
    let (session, archive, offload) = prepare_delete_targets(&actual_sessions);
    let alias = tmp.path().join("trusted-alias");
    symlink_dir(&actual_root, &alias).unwrap();

    TestSession::delete(session.id, &StateDir::from_path(alias)).unwrap();

    assert!(!jsonl_path(&actual_sessions, session.id).exists());
    assert!(!archive.exists());
    assert!(!offload.exists());
}

#[cfg(any(unix, windows))]
#[test]
fn delete_does_not_follow_replaced_sessions_directory() {
    let tmp = TempDir::new().unwrap();
    let external = TempDir::new().unwrap();
    let state_root = tmp.path().join("trusted-root");
    let sessions_dir = state_root.join(SESSIONS_DIR);
    fs::create_dir_all(&state_root).unwrap();
    let external_sessions = external.path().join(SESSIONS_DIR);
    fs::create_dir_all(&external_sessions).unwrap();
    let mut session: TestSession = Session::new(ModelId::new("p", "model"), "/p");
    session.push_message(user_message("one"));
    session.save_to(&external_sessions).unwrap();
    let external_jsonl = jsonl_path(&external_sessions, session.id);
    let sentinel = external_sessions.join(OFFLOAD_SENTINEL_FILE);
    fs::write(&sentinel, OFFLOAD_SENTINEL).unwrap();
    symlink_dir(&external_sessions, &sessions_dir).unwrap();

    let result = TestSession::delete(session.id, &StateDir::from_path(state_root));

    assert!(external_jsonl.exists());
    assert_eq!(fs::read_to_string(sentinel).unwrap(), OFFLOAD_SENTINEL);
    assert!(result.is_err());
}

#[cfg(any(unix, windows))]
#[test]
fn delete_removes_nested_offload_links_without_following_them() {
    let tmp = TempDir::new().unwrap();
    let external = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "model"), "/p");
    session.push_message(user_message("one"));
    session.save_to(dir).unwrap();
    let offload = offload_dir(dir, session.id);
    fs::create_dir_all(offload.join("nested")).unwrap();
    fs::write(offload.join("nested/output.txt"), "local output").unwrap();
    let sentinel = external.path().join(OFFLOAD_SENTINEL_FILE);
    fs::write(&sentinel, OFFLOAD_SENTINEL).unwrap();
    symlink_dir(external.path(), offload.join("nested/link")).unwrap();

    TestSession::delete_from(session.id, dir).unwrap();
    assert!(!offload.exists());
    assert_eq!(fs::read_to_string(sentinel).unwrap(), OFFLOAD_SENTINEL);
    assert_eq!(fs::read_dir(external.path()).unwrap().count(), 1);
}

#[test]
fn load_nonexistent_returns_not_found() {
    let tmp = TempDir::new().unwrap();
    let id = MakimaId::generate();
    let err = TestSession::load_from(id, tmp.path()).unwrap_err();
    assert!(matches!(
        err,
        SessionError::Storage(StorageError::NotFound(_))
    ));
}

#[test]
fn list_filters_by_cwd() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s1: TestSession = Session::new(ModelId::new("p", "m"), "/project-a");
    let mut s2: TestSession = Session::new(ModelId::new("p", "m"), "/project-b");
    let mut s3: TestSession = Session::new(ModelId::new("p", "m"), "/project-a");
    s1.save_to(dir).unwrap();
    s2.save_to(dir).unwrap();
    s3.save_to(dir).unwrap();

    let list = TestSession::list_in("/project-a", dir).unwrap();
    assert_eq!(list.len(), 2);
    assert!(list.iter().all(|s| s.id != s2.id));
    assert!(list.iter().all(|s| s.cwd == "/project-a"));
    assert!(list.iter().all(|s| s.message_count == 0));
}

#[test]
fn list_all_in_returns_every_cwd_with_directory() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s1: TestSession = Session::new(ModelId::new("p", "m"), "/a");
    s1.updated_at = 100;
    s1.save_to(dir).unwrap();
    let mut s2: TestSession = Session::new(ModelId::new("p", "m"), "/b");
    s2.updated_at = 200;
    s2.save_to(dir).unwrap();

    let list = TestSession::list_all_in(dir).unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].id, s2.id);
    assert_eq!(list[0].cwd, "/b");
    assert_eq!(list[1].id, s1.id);
    assert_eq!(list[1].cwd, "/a");
}

#[test]
fn list_in_flags_open_elsewhere() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s.save_to(dir).unwrap();

    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list.len(), 1);
    assert!(!list[0].open_elsewhere, "no lock yet");

    fs::write(
        session_lock::lock_path(dir, &s.id),
        FAKE_LOCK_PID.to_string(),
    )
    .unwrap();
    let list = TestSession::list_in("/project", dir).unwrap();
    assert!(list[0].open_elsewhere, "fresh foreign lock");
    let list = TestSession::list_all_in(dir).unwrap();
    assert!(list[0].open_elsewhere);
}

#[test]
fn delete_from_is_not_blocked_by_own_session_lock() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s.save_to(dir).unwrap();
    let lease = session_lock::claim(dir, &s.id).unwrap().unwrap();

    TestSession::delete_from(s.id, dir).unwrap();
    lease.release().unwrap();
}

/// Rewrites the scan-cache title of `id` without touching the session
/// file, so a later list showing [`TAMPERED_TITLE`] proves it was served
/// from the cache instead of re-reading the file.
fn tamper_cached_title(dir: &Path, id: MakimaId) {
    let cache_path = dir.join(SCAN_CACHE_FILE);
    let mut cache: Value = serde_json::from_slice(&fs::read(&cache_path).unwrap()).unwrap();
    let entry = cache
        .get_mut("entries")
        .and_then(Value::as_object_mut)
        .unwrap()
        .get_mut(&format!("{id}.jsonl"))
        .expect("session missing from scan cache");
    entry["header"]["title"] = TAMPERED_TITLE.into();
    fs::write(&cache_path, serde_json::to_vec(&cache).unwrap()).unwrap();
}

/// One scan must cache headers of every cwd, so reopening the picker
/// here or in another project never re-reads unchanged files.
#[test]
fn list_serves_all_cwds_from_cache_after_one_scan() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut a: TestSession = Session::new(ModelId::new("p", "m"), "/project-a");
    a.save_to(dir).unwrap();
    let mut b: TestSession = Session::new(ModelId::new("p", "m"), "/project-b");
    b.save_to(dir).unwrap();
    TestSession::list_in("/project-a", dir).unwrap();

    tamper_cached_title(dir, a.id);
    tamper_cached_title(dir, b.id);
    let list_a = TestSession::list_in("/project-a", dir).unwrap();
    assert_eq!(list_a[0].title, TAMPERED_TITLE);
    let list_b = TestSession::list_in("/project-b", dir).unwrap();
    assert_eq!(list_b[0].title, TAMPERED_TITLE);
}

#[test]
fn list_rescans_changed_file_and_prunes_deleted() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s1: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s1.push_message(user_message("hi"));
    s1.save_to(dir).unwrap();
    let mut s2: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s2.save_to(dir).unwrap();
    TestSession::list_in("/project", dir).unwrap();

    s1.title = "renamed".into();
    s1.save_to(dir).unwrap();
    TestSession::delete_from(s2.id, dir).unwrap();

    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].title, "renamed");
    let cache: Value =
        serde_json::from_slice(&fs::read(dir.join(SCAN_CACHE_FILE)).unwrap()).unwrap();
    assert_eq!(cache["version"], super::SCAN_CACHE_VERSION);
    assert_eq!(
        cache["entries"].as_object().unwrap().len(),
        1,
        "deleted entry pruned"
    );
}

#[test]
fn dirty_persisted_title_normalized_on_list_and_load() {
    const NORMALIZED: &str = "line one line two";
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s.push_message(user_message("hi"));
    s.save_to(dir).unwrap();
    s.title = "line one\n\n\tline two".into();
    s.save_to(tmp.path()).unwrap();

    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list[0].title, NORMALIZED);
    assert_eq!(list[0].message_count, 1);
    assert_eq!(TestSession::load_from(s.id, dir).unwrap().title, NORMALIZED);
}

#[test_case(Some(b"{ not json".as_slice()) ; "corrupt_cache")]
#[test_case(None ; "missing_cache")]
fn list_survives_bad_scan_cache(content: Option<&[u8]>) {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s.save_to(dir).unwrap();
    if let Some(content) = content {
        fs::write(dir.join(SCAN_CACHE_FILE), content).unwrap();
    }

    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].id, s.id);
}

fn save_with_time(session: &mut TestSession, dir: &Path, time: u64) {
    session.updated_at = time;
    session.save_to(dir).unwrap();
    update_cwd_index(dir, &session.cwd, session.id).unwrap();
}

#[test]
fn latest_returns_most_recent_for_cwd() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s1: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s1.title = "first".into();
    save_with_time(&mut s1, dir, 1000);

    let mut s2: TestSession = Session::new(ModelId::new("p", "m"), "/other");
    save_with_time(&mut s2, dir, 2000);

    let mut s3: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s3.title = "latest".into();
    save_with_time(&mut s3, dir, 3000);

    let latest = TestSession::latest_in("/project", dir).unwrap().unwrap();
    assert_eq!(latest.title, "latest");
}

#[test]
fn latest_falls_back_when_index_stale() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    session.save_to(dir).unwrap();

    let index_path = dir.join(CWD_INDEX_FILE);
    let stale: HashMap<String, String> = [("/project".into(), "deleted-id".into())].into();
    fs::write(&index_path, serde_json::to_vec(&stale).unwrap()).unwrap();

    let latest = TestSession::latest_in("/project", dir).unwrap().unwrap();
    assert_eq!(latest.id, session.id);
}

#[test]
fn delete_removes_file_and_cwd_index() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s1: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s1.save_to(dir).unwrap();
    let mut s2: TestSession = Session::new(ModelId::new("p", "m"), "/other");
    s2.save_to(dir).unwrap();

    TestSession::delete_from(s1.id, dir).unwrap();
    assert!(!jsonl_path(dir, s1.id).exists());
    let index = load_cwd_index(dir);
    assert!(!index.values().any(|v| *v == s1.id.to_string()));
    assert_eq!(index.get("/other"), Some(&s2.id.to_string()));
}

#[test]
fn delete_nonexistent_returns_not_found() {
    let tmp = TempDir::new().unwrap();
    let id = MakimaId::generate();
    let err = TestSession::delete_from(id, tmp.path()).unwrap_err();
    assert!(matches!(
        err,
        SessionError::Storage(StorageError::NotFound(_))
    ));
}

#[test_case(true; "state_root_exists")]
#[test_case(false; "state_root_missing")]
fn delete_missing_sessions_directory_returns_not_found(state_root_exists: bool) {
    let tmp = TempDir::new().unwrap();
    let state_root = tmp.path().join("state");
    if state_root_exists {
        fs::create_dir(&state_root).unwrap();
    }
    let state_dir = StateDir::from_path(state_root);
    let id = MakimaId::generate();

    let err = TestSession::delete(id, &state_dir).unwrap_err();
    assert!(matches!(
        err,
        SessionError::Storage(StorageError::NotFound(missing_id)) if missing_id == id.to_string()
    ));
}

#[test]
fn load_with_corrupt_header_id_reports_missing_header() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let id = MakimaId::generate();
    let mut session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    session.id = id;

    let path = jsonl_path(dir, id);
    write_jsonl(&path, &session);

    let corrupted =
        fs::read_to_string(&path)
            .unwrap()
            .replacen(&id.to_string(), "not-a-valid-id", 1);
    fs::write(&path, corrupted).unwrap();

    let err = TestSession::load_from(id, dir).unwrap_err();
    assert!(matches!(err, SessionError::MissingHeader { .. }));
}

#[test]
fn scan_counts_msg_records_and_ignores_other_tags() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s.push_message(user_message("one"));
    s.push_message(user_message("two"));
    register_child(&mut s, "sub");
    s.set_subagent_messages("sub".into(), vec![user_message("hidden")]);
    s.insert_tool_output("t1".into(), Value::String("output".into()));
    write_jsonl(&jsonl_path(dir, s.id), &s);

    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].message_count, 2);
}

#[test]
fn scan_counts_appended_messages_after_cache_invalidation() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s.push_message(user_message("one"));
    let path = jsonl_path(dir, s.id);
    write_jsonl(&path, &s);
    assert_eq!(
        TestSession::list_in("/project", dir).unwrap()[0].message_count,
        1
    );

    append_raw_msg(&path, user_message("two"));
    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list[0].message_count, 2, "changed file rescans its count");
}

#[test]
fn scan_ignores_msg_shaped_lines_that_are_not_msg_records() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s.push_message(user_message("one"));
    let path = jsonl_path(dir, s.id);
    write_jsonl(&path, &s);
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    for noise in [
        r#"{"t":"msgx","d":{}}"#,
        r#"{"t":"sub_msg","d":{}}"#,
        r#"{"t":"msg2","d":{}}"#,
        "not json at all",
    ] {
        writeln!(file, "{noise}").unwrap();
    }
    drop(file);

    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].message_count, 1);
}

#[test]
fn scan_ignores_torn_msg_tail_like_the_loader() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut s: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    s.push_message(user_message("one"));
    let path = jsonl_path(dir, s.id);
    write_jsonl(&path, &s);
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(br#"{"t":"msg","d":{"trun"#).unwrap();
    drop(file);

    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list[0].message_count, 1, "a torn tail does not count");
    assert_eq!(
        TestSession::load_from(s.id, dir).unwrap().messages().len(),
        1
    );
}

#[test]
fn session_meta_default_yolo_is_none() {
    let meta = SessionMeta::default();
    assert!(meta.yolo.is_none());
}

#[test]
fn legacy_yolo_seeds_rules_without_metadata_authoring() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("test", "model"), "/tmp");
    session.meta.yolo = Some(true);
    session.resolve_legacy_mode(resolved_mode()).unwrap();
    session.save_to(dir).unwrap();

    let loaded = TestSession::load_from(session.id, dir).unwrap();
    assert_eq!(
        loaded.latest_state().unwrap().scopes[&None].yolo,
        Some(true)
    );
    assert_eq!(loaded.meta.yolo, None);
}

#[test]
fn load_wrong_version_jsonl_returns_error() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let bad_header = serde_json::json!({
        "t": "header",
        "v": 999,
        "id": FIXTURE_ID,
        "model": "p/m",
        "cwd": "/tmp",
        "created_at": 0
    });
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let path = jsonl_path(dir, id);
    fs::write(&path, format!("{}\n", bad_header)).unwrap();

    let err = TestSession::load_from(id, dir).unwrap_err();
    assert!(matches!(
        err,
        SessionError::VersionMismatch { found: 999, .. }
    ));
}

#[test_case(StoredThinking::Off ; "off")]
#[test_case(StoredThinking::Adaptive ; "adaptive")]
#[test_case(StoredThinking::Effort { level: Effort::XHigh } ; "effort")]
#[test_case(StoredThinking::Budget { tokens: 4096 } ; "budget")]
fn stored_thinking_serde_round_trip(variant: StoredThinking) {
    let json = serde_json::to_string(&variant).unwrap();
    let parsed: StoredThinking = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed, variant);
}

#[test_case("off", Ok(StoredThinking::Off) ; "off")]
#[test_case("adaptive", Ok(StoredThinking::Adaptive) ; "adaptive")]
#[test_case(" adaptive ", Ok(StoredThinking::Adaptive) ; "trims_whitespace")]
#[test_case("4096", Ok(StoredThinking::Budget { tokens: 4096 }) ; "valid_budget")]
#[test_case("1", Ok(StoredThinking::Budget { tokens: 1 }) ; "minimum_budget")]
#[test_case("0", Err(ThinkingParseError::BudgetZero) ; "budget_zero")]
#[test_case("fast", Err(ThinkingParseError::Unknown("fast".into())) ; "garbage")]
#[test_case("high", Ok(StoredThinking::Effort { level: Effort::High }) ; "effort_level")]
fn parse_setting(input: &str, expected: Result<StoredThinking, ThinkingParseError>) {
    assert_eq!(StoredThinking::parse_setting(input), expected);
}

// Six ascending values in a six-variant enum also proves ALL is complete.
#[test]
fn effort_all_ascending_with_increasing_percent() {
    for pair in Effort::ALL.windows(2) {
        assert!(pair[0] < pair[1], "ALL must be ascending");
        assert!(
            pair[0].percent() < pair[1].percent(),
            "percent must be strictly increasing"
        );
    }
}

#[test]
fn effort_wire_strings_round_trip() {
    let expected = ["minimal", "low", "medium", "high", "xhigh", "max"];
    for (e, s) in Effort::ALL.into_iter().zip(expected) {
        assert_eq!(e.as_str(), s);
        assert_eq!(s.parse::<Effort>(), Ok(e));
    }
}

#[test_case(Effort::High, &[Effort::Low, Effort::Medium, Effort::High], Effort::High ; "exact_match")]
#[test_case(Effort::Max, &[Effort::Low, Effort::Medium, Effort::High], Effort::High ; "downgrade_to_nearest_lower")]
#[test_case(Effort::Minimal, &[Effort::Low, Effort::Medium], Effort::Low ; "below_lowest_takes_lowest")]
#[test_case(Effort::Medium, &[], Effort::Medium ; "empty_supported_keeps_self")]
#[test_case(Effort::Max, &[Effort::High, Effort::XHigh], Effort::XHigh ; "glm_max_snaps_to_xhigh")]
fn effort_snap(level: Effort, supported: &[Effort], expected: Effort) {
    assert_eq!(level.snap(supported), expected);
}

#[test_case(Effort::Minimal, 32_768, 3_276 ; "minimal_ten_percent")]
#[test_case(Effort::Medium, 32_768, 13_107 ; "medium_forty_percent")]
#[test_case(Effort::Max, 32_768, 32_768 ; "max_full_budget")]
#[test_case(Effort::Minimal, 4_096, 1_024 ; "small_max_floors_at_min")]
#[test_case(Effort::Max, 512, 1_024 ; "tiny_max_raised_to_floor")]
fn effort_budget(level: Effort, max: u32, expected: u32) {
    assert_eq!(level.budget(max), expected);
}

#[test_case(32_768, 32_768, Effort::Max ; "full_budget_is_max")]
#[test_case(64_000, 32_768, Effort::Max ; "above_max_is_max")]
#[test_case(0, 32_768, Effort::Minimal ; "zero_is_minimal")]
#[test_case(13_107, 32_768, Effort::Medium ; "forty_percent_is_medium")]
#[test_case(1_024, 0, Effort::Max ; "zero_max_saturates")]
fn effort_from_budget(n: u32, max: u32, expected: Effort) {
    assert_eq!(Effort::from_budget(n, max), expected);
}

#[test]
fn effort_budget_round_trips_at_realistic_max() {
    const MAX: u32 = 32_768;
    for e in Effort::ALL {
        assert_eq!(Effort::from_budget(e.budget(MAX), MAX), e);
    }
}

#[test]
fn session_meta_defaults_absent_fields() {
    let json = r#"{"mode":"build"}"#;
    let meta: super::SessionMeta = serde_json::from_str(json).unwrap();
    assert!(meta.thinking.is_none());
    assert!(!meta.fast);
    assert!(!meta.workflow);
}

#[test]
fn legacy_config_seeds_state_without_metadata_authoring() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    session.meta.thinking = Some(StoredThinking::Budget { tokens: 8192 });
    session.meta.fast = true;
    session.meta.workflow = true;
    session.resolve_legacy_mode(resolved_mode()).unwrap();
    session.save_to(dir).unwrap();

    let loaded = TestSession::load_from(session.id, dir).unwrap();
    let view = loaded.latest_state().unwrap();
    let config = view.scopes[&loaded.root_agent_id()]
        .config
        .as_ref()
        .unwrap();
    assert_eq!(
        config.thinking,
        Some(StoredThinking::Budget { tokens: 8192 })
    );
    assert!(config.fast && config.workflow);
    assert!(loaded.meta.thinking.is_none());
    assert!(!loaded.meta.fast && !loaded.meta.workflow);
}

#[test]
fn corrupt_header_line_only_reports_missing_header() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let id: MakimaId = FIXTURE_ID.parse().unwrap();
    let path = jsonl_path(dir, id);
    fs::write(&path, "NOT_A_HEADER\n").unwrap();

    let err = TestSession::load_from(id, dir).unwrap_err();
    assert!(matches!(err, SessionError::MissingHeader { .. }));
}

#[test]
fn empty_lines_in_jsonl_are_skipped() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    session.push_message(user_message("msg"));
    session.save_to(dir).unwrap();

    let path = jsonl_path(dir, session.id);
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(b"\n\n\n").unwrap();
    drop(file);
    append_raw_msg(&path, user_message("after"));

    let loaded = TestSession::load_from(session.id, dir).unwrap();
    assert_eq!(loaded.messages().len(), 2);
}

#[test]
fn replay_and_scan_expand_group_in_order() {
    let tmp = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "m"), "/project");
    session.save_to(tmp.path()).unwrap();
    let agent = session.message_agent();
    let first = MakimaId::generate();
    let second = MakimaId::generate();
    let revision_seq = 7;
    let physical_seq = 42;
    let path = jsonl_path(tmp.path(), session.id);
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    let group = serde_json::json!({
        "t": "group", "seq": physical_seq, "records": [
            {"t": "agent", "journal_seq": revision_seq, "d": root_record(agent, revision_seq)},
            {"t": "msg", "agent": agent, "id": first, "d": user_message("first")},
            {"t": "title", "title": "Superseded"},
            {"t": "msg", "agent": agent, "id": second, "d": user_message("second")},
            {"t": "title", "title": "Grouped"},
        ],
    });
    writeln!(file, "{group}").unwrap();
    write!(file, "{group}").unwrap();
    drop(file);

    let loaded = TestSession::load_from(session.id, tmp.path()).unwrap();
    assert_eq!(loaded.chat_message_ids(None), vec![first, second]);
    assert_eq!(
        super::context_message_ids(loaded.context_events(), agent),
        vec![first, second]
    );
    assert_eq!(loaded.agent_revisions()[0].0, revision_seq);
    assert_eq!(loaded.sequence_high_water(), Some(physical_seq));
    assert_eq!(loaded.title, "Grouped");

    let summaries = TestSession::list_all_in(tmp.path()).unwrap();
    assert_eq!(summaries[0].message_count, 2);
    assert_eq!(summaries[0].title, loaded.title);
}

#[test_case(b"{\"t\":\"group\",\"records\":{}}\n" ; "group_records_not_an_array")]
#[test_case(b"{\"t\":\"group\",\"records\":[]}\n" ; "empty_group")]
#[test_case(b"{\"t\":\"group\",\"records\":[{\"t\":\"title\",\"title\":\"valid\"},{\"t\":\"future_type\"}]}\n" ; "invalid_group_member")]
#[test_case(b"{\"t\":\"group\",\"records\":[{\"t\":\"group\",\"records\":[]}]}\n" ; "nested_group")]
#[test_case(b"{\"t\":\"future_type\",\"d\":{}}\n" ; "unknown_record_type")]
#[test_case(b"{\"t\":\"sub_msg\",\"sub\":\"child\",\"d\":null}\n" ; "v2_child_record_in_v3_log")]
#[test_case(b"{\"t\":\"meta\",\"title\":7}\n" ; "record_with_a_field_of_the_wrong_shape")]
#[test_case(b"{\"t\":\"queued\",\"messages\":[]}\n" ; "retired_queued_record_in_v3_log")]
fn record_another_version_wrote_refuses_the_load_and_stays_on_disk(record: &[u8]) {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    session.push_message(user_message("first"));
    session.save_to(dir).unwrap();

    let path = jsonl_path(dir, session.id);
    let bad_record_line = fs::read(&path)
        .unwrap()
        .iter()
        .filter(|byte| **byte == b'\n')
        .count()
        + 1;
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(record).unwrap();
    drop(file);
    append_raw_msg(&path, user_message("second"));
    let before = fs::read(&path).unwrap();

    let error = TestSession::load_from(session.id, dir).unwrap_err();
    assert!(
        matches!(error, SessionError::UnreadableRecord { line, .. } if line == bad_record_line),
        "{error}"
    );
    assert_eq!(fs::read(&path).unwrap(), before);
}

#[test_case(true; "unsupported_feature")]
#[test_case(false; "unsupported_version")]
fn incompatible_header_refuses_load_and_scan_without_touching_session(feature: bool) {
    let tmp = TempDir::new().unwrap();
    let mut session = TestSession::new(ModelId::new("p", "model"), "/project");
    session.push_message(user_message("preserved"));
    session.save_to(tmp.path()).unwrap();
    let path = jsonl_path(tmp.path(), session.id);
    let bytes = fs::read_to_string(&path).unwrap();
    let mut lines = bytes.lines();
    let mut header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    if feature {
        header["features"] = serde_json::json!([UNSUPPORTED_FEATURE]);
    } else {
        header["v"] = FUTURE_FORMAT_VERSION.into();
    }
    let changed = format!("{header}\n{}\n", lines.collect::<Vec<_>>().join("\n"));
    fs::write(&path, changed.as_bytes()).unwrap();
    let error = TestSession::load_from(session.id, tmp.path()).unwrap_err();
    if feature {
        assert!(
            matches!(error, SessionError::UnsupportedFeatures { features }
            if features == BTreeSet::from([UNSUPPORTED_FEATURE.to_owned()]))
        );
    } else {
        assert!(matches!(
            error,
            SessionError::VersionMismatch {
                found: FUTURE_FORMAT_VERSION,
                ..
            }
        ));
    }
    assert!(TestSession::list_all_in(tmp.path()).unwrap().is_empty());
    assert_eq!(fs::read(&path).unwrap(), changed.as_bytes());
}

#[test_case(false; "populated")]
#[test_case(true; "cleared")]
fn ui_records_restore_independent_fields_and_refresh_session_listing(clear: bool) {
    const CWD: &str = "/project";
    const PROMPT: &str = "original prompt";
    const DRAFT: &str = "unfinished input";
    const TITLE: &str = "renamed session";
    const CONTEXT_SIZE: u32 = 42;
    let tmp = TempDir::new().unwrap();
    let mut session: TestSession = Session::new(ModelId::new("p", "model"), CWD);
    session.push_message(user_message(PROMPT));
    session.meta.context_size = CONTEXT_SIZE;
    session.save_to(tmp.path()).unwrap();
    let before = TestSession::list_in(CWD, tmp.path()).unwrap();
    let mut updates: Vec<SessionRecord<Value, Value, Value>> = vec![
        SessionRecord::Draft {
            text: Some(DRAFT.into()),
        },
        SessionRecord::Title {
            title: TITLE.into(),
        },
    ];
    if clear {
        updates.push(SessionRecord::Draft { text: None });
    }
    let path = jsonl_path(tmp.path(), session.id);
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(&encode_records(&updates).unwrap()).unwrap();
    file.sync_all().unwrap();
    let restored = TestSession::load_from(session.id, tmp.path()).unwrap();
    assert_eq!(
        restored.meta.input_draft.as_deref(),
        (!clear).then_some(DRAFT)
    );
    assert_eq!(restored.title, TITLE);
    assert_eq!(restored.messages(), session.messages());
    assert_eq!(restored.state(), session.state());
    assert_eq!(restored.meta.context_size, session.meta.context_size);
    let after = TestSession::list_in(CWD, tmp.path()).unwrap();
    assert_eq!(after[0].title, TITLE);
    assert_eq!(after[0].message_count, before[0].message_count);
    assert_eq!(after[0].updated_at, before[0].updated_at);
    file.write_all(br#"{"t":"title","title":"torn"}"#).unwrap();
    file.sync_all().unwrap();
    assert_eq!(
        TestSession::load_from(session.id, tmp.path())
            .unwrap()
            .title,
        TITLE
    );
    assert_eq!(
        TestSession::list_in(CWD, tmp.path()).unwrap()[0].title,
        TITLE
    );
}

#[test]
fn usage_records_restore_latest_aggregate_totals() {
    const MODEL: &str = "usage-model";
    let tmp = TempDir::new().unwrap();
    let mut session = TestSession::new(model_id(MODEL), "/project");
    session.save_to(tmp.path()).unwrap();
    let path = jsonl_path(tmp.path(), session.id);
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    for input in [10, 20] {
        let totals = StoredTokenUsage {
            input,
            cost: Some(SONNET_COST),
            ..Default::default()
        };
        let usage = serde_json::json!({"input": input});
        let record = SessionRecord::<Value, Value, Value>::Usage {
            token_usage: usage.clone(),
            usage_by_model: HashMap::from([(model_id(MODEL), totals)]),
        };
        file.write_all(&encode_records(&[record]).unwrap()).unwrap();
        file.sync_all().unwrap();
        let loaded = TestSession::load_from(session.id, tmp.path()).unwrap();
        assert_eq!(loaded.token_usage, usage);
        assert_eq!(
            loaded.usage_by_model(),
            &HashMap::from([(model_id(MODEL), totals)])
        );
    }
}

#[test]
fn scan_returns_latest_title_after_multiple_appends() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    session.push_message(user_message("first"));
    session.save_to(dir).unwrap();

    session.title = "v1".into();
    session.push_message(assistant_message("reply"));
    session.save_to(tmp.path()).unwrap();

    session.title = "v2".into();
    session.push_message(user_message("second"));
    session.save_to(tmp.path()).unwrap();

    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].title, "v2");
}

#[test]
fn scan_returns_default_title_for_header_only_file() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    let path = jsonl_path(dir, session.id);
    let header = serde_json::json!({"t":"header","v":2,"id":session.id,"model":"p/m","cwd":"/project","created_at":0});
    fs::write(&path, format!("{}\n", header)).unwrap();

    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].title, DEFAULT_TITLE);
}

#[test]
fn scan_handles_large_meta_record() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let mut session: TestSession = Session::new(ModelId::new("p", "m"), "/project");
    session.push_message(user_message("msg"));
    session.save_to(dir).unwrap();

    session.title = "big-meta".into();
    session.meta.input_draft = Some("x".repeat(TAIL_BUF as usize * 2));
    session.push_message(assistant_message("reply"));
    session.save_to(tmp.path()).unwrap();

    let list = TestSession::list_in("/project", dir).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].title, "big-meta");
}

fn normalized_epoch_state(session: &TestSession) -> Vec<StoredStateRecord> {
    let mut state = session.state().to_vec();
    let mut canonical = session.canonical_history_epochs();
    let mut epoch = 0;
    super::remap_loaded_history_epochs(&mut state, &mut canonical, || {
        epoch += 1;
        epoch
    });
    state
}

#[track_caller]
fn assert_same_session(loaded: &TestSession, expected: &TestSession) {
    assert_eq!(loaded.messages(), expected.messages(), "messages");
    assert_eq!(loaded.tool_outputs(), expected.tool_outputs(), "outputs");
    assert_eq!(
        loaded.subagent_messages(),
        expected.subagent_messages(),
        "subagent messages",
    );
    assert_eq!(loaded.title, expected.title, "title");
    assert_eq!(
        serde_json::to_value(&loaded.meta).unwrap(),
        serde_json::to_value(&expected.meta).unwrap(),
        "meta"
    );
    assert_eq!(loaded.updated_at, expected.updated_at, "updated_at");
    assert_eq!(loaded.id, expected.id, "id");
    let (model, cwd) = expected.header_cache().unwrap();
    assert_eq!(loaded.cwd, cwd, "cwd");
    assert_eq!(loaded.model, model, "model");
    assert_eq!(loaded.created_at, expected.created_at, "created_at");
    assert_eq!(loaded.token_usage, expected.token_usage, "usage");
    assert_eq!(loaded.posts(), expected.posts(), "posts");
    assert_eq!(
        loaded.usage_by_model(),
        expected.usage_by_model(),
        "model usage"
    );
    let loaded_state = normalized_epoch_state(loaded);
    let expected_state = normalized_epoch_state(expected);
    assert_eq!(loaded_state, expected_state, "state");
    assert_eq!(
        loaded.agent_revisions(),
        expected.agent_revisions(),
        "agent revisions"
    );
    assert_eq!(
        loaded.sequence_high_water(),
        expected.sequence_high_water(),
        "sequence high water"
    );
    assert_eq!(loaded.agents(), expected.agents(), "agents");
    assert_eq!(loaded.parent(), expected.parent(), "parent");
    assert_eq!(loaded.features, expected.features, "features");
    assert_eq!(
        crate::session_state::SessionStateView::fold(&loaded_state, loaded.agent_revisions())
            .unwrap(),
        crate::session_state::SessionStateView::fold(&expected_state, expected.agent_revisions(),)
            .unwrap(),
        "folded state"
    );
}

#[test]
fn prefs_overlay_round_trips_and_defaults_on_missing_file() {
    let dir = TempDir::new().unwrap();
    let state = StateDir::from_path(dir.path().to_path_buf());

    assert_eq!(read_prefs(&state).default_thinking, None);

    write_prefs(
        &state,
        &Prefs {
            default_thinking: Some(StoredThinking::Effort {
                level: Effort::Medium,
            }),
        },
    )
    .unwrap();

    assert_eq!(
        read_prefs(&state).default_thinking,
        Some(StoredThinking::Effort {
            level: Effort::Medium
        })
    );

    write_prefs(
        &state,
        &Prefs {
            default_thinking: Some(StoredThinking::Off),
        },
    )
    .unwrap();
    assert_eq!(
        read_prefs(&state).default_thinking,
        Some(StoredThinking::Off)
    );
}
