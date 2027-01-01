use super::*;
use crate::{
    AgentLimits, AgentManagerHandle, TurnCancellationReason, TurnOutcome,
    actor::{TurnProvenance, TurnResult},
    agent::History,
    calls::{INTERRUPTED_TEXT, saved_end},
    journal::{Head, JournalChange, JournalCommit, JournalMessage, JournalReplica},
    test_util::{replayed_records, stored_records},
};
use makima_client::answer_models;
use makima_domain::ModelId;
use makima_domain::id::{AgentId, TurnId};
use makima_providers::{ModelInfo, test_util::offline_registry};
use makima_storage::{
    StateDir, calls::CallEnd, calls::CallOp, checkpoint::CheckpointClaim,
    checkpoint::CheckpointPublication, plans::PLAN_STATE_KEY, plans::PLAN_STATE_VERSION,
    plans::PlanEntry, plans::PlanSlot, session_state::StoredAgentConfig, session_state::StoredCall,
    session_state::StoredJoinedInput, session_state::StoredTurnOrigin,
    sessions::context_events_read, sessions::encode_records, sessions::journal_records,
    sessions::load_jsonl, store::CwdKey, store::NewSession,
};
use serde_json::json;
use std::iter;
use tempfile::TempDir;
use test_case::test_case;

const MODEL: &str = "test/model";
const MODEL_ID: &str = "model";
const UNLISTED_MODEL_ID: &str = "model-by-its-old-id";
const UNLISTED_MODEL: &str = "test/model-by-its-old-id";
const CWD: &str = "/tmp";
const CHILD_KEY: &str = "child";
const TOOL: &str = "tool";
const ORPHAN: &str = "orphan";
const CLAIM_REJECTED: &str = "recovery claim rejected";
const DRAFT: &str = "inactive draft";

const STARTUP_MODEL: &str = "startup/default";
const UNAVAILABLE_MODEL: &str = "unavailable/model";
const POLICY_REJECTION: &str = "rejected by model policy";

fn stored_config(model: &str) -> StoredAgentConfig {
    crate::session::checkpoint::stored_agent_config(
        &crate::EffectiveAgentConfig::new(
            crate::RunSettings {
                provider: makima_providers::provider::unconfigured(),
                model: Model::from_id(ModelId::parse(model).unwrap()),
                thinking: Default::default(),
                fast: false,
                workflow: false,
            },
            AgentMode::Build,
        )
        .with_mode_def(Some(ModeRegistry::builtin().current(&AgentMode::Build)))
        .with_context(crate::AgentContextSnapshot::new(CWD.into())),
        Default::default(),
    )
    .unwrap()
}

fn stored_payloads(storage: &StateDir, id: MakimaId) -> Vec<String> {
    storage
        .store()
        .unwrap()
        .load_all(&id.to_string())
        .unwrap()
        .into_iter()
        .map(|record| record.payload)
        .collect()
}

pub(crate) fn for_each_durable_prefix(
    storage: &StateDir,
    id: MakimaId,
    continue_turns: bool,
    mut check: impl FnMut(RecoveryCandidate),
) {
    let display = id.to_string();
    let mut bytes = Vec::new();
    for payload in stored_payloads(storage, id) {
        bytes.extend_from_slice(payload.as_bytes());
        bytes.push(b'\n');
        let session = load_jsonl(&bytes, &display).unwrap();
        check(RecoveryCandidate::prepare_with_continuation(session, continue_turns).unwrap());
    }
}

#[test_case(MODEL, false, false, MODEL, None; "recorded")]
#[test_case(MODEL, true, false, STARTUP_MODEL, None; "explicit")]
#[test_case(MODEL, false, true, STARTUP_MODEL, Some(POLICY_REJECTION); "policy_fallback")]
#[test_case(UNLISTED_MODEL, false, false, UNLISTED_MODEL, None; "unlisted_id")]
#[test_case(UNLISTED_MODEL, false, true, STARTUP_MODEL, Some(POLICY_REJECTION); "policy_excludes_the_listed_id")]
#[test_case(UNAVAILABLE_MODEL, false, false, STARTUP_MODEL, Some(UNAVAILABLE_MODEL); "unavailable_fallback")]
fn open_session_selects_authoritative_model(
    recorded: &str,
    explicit: bool,
    excluded: bool,
    expected: &str,
    warning: Option<&str>,
) {
    let tmp = TempDir::new().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    let startup = Model::from_id(ModelId::parse(STARTUP_MODEL).unwrap());
    let info = ModelInfo {
        unlisted_ids: vec![UNLISTED_MODEL_ID.into()],
        ..ModelInfo::id_only(MODEL_ID.into())
    };
    let providers = offline_registry(vec![("test", vec![info]), ("startup", Vec::new())]);
    let excluded = if excluded {
        vec![MODEL.to_owned()]
    } else {
        Vec::new()
    };
    let policy = ModelPolicy::new(&[], &excluded).unwrap();
    let mut session = StoredSession::new(ModelId::parse(STARTUP_MODEL).unwrap(), CWD);
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    session
        .resolve_legacy_config(stored_config(recorded))
        .unwrap();
    session.save(&storage).unwrap();
    let id = session.id;
    let open = || {
        open_session(
            &storage,
            SessionSource::Existing(id),
            OpenModel {
                startup: &startup,
                explicit,
                providers: &providers,
                policy: &policy,
            },
            Some(CWD),
        )
    };
    let opening = open().unwrap();
    assert_eq!(opening.model.id.to_string(), expected);
    assert_eq!(opening.warning.is_some(), warning.is_some());
    if let Some(warning) = warning {
        assert!(opening.warning.as_deref().unwrap().contains(warning));
    }
    assert!(matches!(open(), Err(OpenSessionError::Busy(busy)) if busy == id));
    let (_writer, lease, recovered) =
        smol::block_on(opening.recover(&storage, &ModeRegistry::builtin())).unwrap();
    assert_eq!(recovered.session().root_agent_id(), Some(root));
    assert!(recovered.journal().has_writer());
    drop(lease);
    assert!(open().is_ok());
}

#[test_case(false; "exact_candidate_preserves_history_coordinates")]
#[test_case(true; "mismatched_candidate_is_rejected")]
fn exact_candidate_does_not_sanitize_or_remint(mismatch: bool) {
    let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    session.push_message(Message::user(DRAFT.into()));
    let journal = SessionJournal::from_session(&session).unwrap();
    let mut snapshot = journal.snapshot();
    snapshot.revision = 17;
    snapshot.histories.get_mut(&root).unwrap().epoch = 73;
    snapshot.managed_histories.insert(root);
    if mismatch {
        snapshot.histories.get_mut(&root).unwrap().messages = Arc::new(Vec::new());
    }
    let expected = snapshot.clone();
    let result = RecoveryCandidate::from_exact(session, snapshot);
    if mismatch {
        assert!(result.is_err());
    } else {
        let recovered = result.unwrap().finalize_after_publication();
        let actual = recovered.journal().snapshot();
        assert_eq!(actual.epoch, expected.epoch);
        assert_eq!(actual.seq, expected.seq);
        assert_eq!(actual.revision, expected.revision);
        assert_eq!(actual.state, expected.state);
        assert_eq!(
            actual.histories[&root].epoch,
            expected.histories[&root].epoch
        );
        assert!(Arc::ptr_eq(
            &actual.histories[&root].messages,
            &expected.histories[&root].messages
        ));
    }
}

#[test]
fn sanitization_repairs_missing_results_once() {
    let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    session.push_message(Message {
        role: Role::Assistant,
        content: vec![ContentBlock::tool_use(TOOL, TOOL, json!({}))],
        ..Default::default()
    });
    let original_epoch = session.history_snapshot().epoch;
    let candidate = RecoveryCandidate::prepare_with_continuation(session, false).unwrap();
    let history = candidate.session.history_snapshot();
    assert_eq!(history.messages.len(), 2);
    assert_ne!(history.epoch, original_epoch);
    let again = RecoveryCandidate::prepare_with_continuation(candidate.session, false).unwrap();
    assert_eq!(again.session.history_snapshot().epoch, history.epoch);
    assert_eq!(again.session.messages(), history.messages.as_ref());
}

#[test_case(false; "inserted_result_gets_a_new_id")]
#[test_case(true; "repaired_result_keeps_its_id")]
fn sanitization_preserves_surviving_message_ids(repair_existing: bool) {
    let mut messages = vec![
        Message {
            role: Role::User,
            content: vec![unavailable(ORPHAN.into())],
            ..Default::default()
        },
        Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use(TOOL, TOOL, json!({}))],
            ..Default::default()
        },
    ];
    if repair_existing {
        messages.push(Message {
            role: Role::User,
            content: vec![
                unavailable(ORPHAN.into()),
                ContentBlock::Text { text: DRAFT.into() },
            ],
            ..Default::default()
        });
    } else {
        messages.push(Message::user(DRAFT.into()));
    }
    let original = HistorySnapshot::new(messages);
    let (history, closed) = sanitize(original.clone());
    let closed: Vec<_> = closed.iter().map(|call| call.id.as_str()).collect();
    assert_eq!(closed, [TOOL]);
    assert_ne!(history.epoch, original.epoch);
    assert_eq!(history.covered, original.ids.last().copied());
    assert_eq!(history.ids.len(), history.messages.len());
    assert_eq!(history.ids[0], original.ids[1]);
    if repair_existing {
        assert_eq!(history.ids[1], original.ids[2]);
    } else {
        assert!(!original.ids.contains(&history.ids[1]));
        assert_eq!(history.ids[2], original.ids[2]);
    }
    let (again, closed) = sanitize(history.clone());
    assert!(closed.is_empty());
    assert_eq!(again.epoch, history.epoch);
    assert!(Arc::ptr_eq(&again.ids, &history.ids));
    assert!(Arc::ptr_eq(&again.messages, &history.messages));
}

#[test_case(false; "completed_batch_is_unchanged")]
#[test_case(true; "partial_batch_only_fills_missing_result")]
fn disabled_continuation_preserves_split_results(partial: bool) {
    const FIRST_CALL: &str = "first";
    const SECOND_CALL: &str = "second";
    const MISSING_CALL: &str = "missing";

    let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
    session.bind_root_id(AgentId::generate()).unwrap();
    let mut calls = vec![FIRST_CALL, SECOND_CALL];
    if partial {
        calls.push(MISSING_CALL);
    }
    session.push_message(Message {
        role: Role::Assistant,
        content: calls
            .into_iter()
            .map(|id| ContentBlock::tool_use(id, TOOL, json!({})))
            .collect(),
        ..Default::default()
    });
    for id in [FIRST_CALL, SECOND_CALL] {
        session.push_message(Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: id.into(),
                content: id.into(),
                is_error: false,
            }],
            ..Default::default()
        });
    }
    session.push_message(Message::user(DRAFT.into()));
    let original = session.history_snapshot();
    let candidate = RecoveryCandidate::prepare_with_continuation(session, false).unwrap();
    let recovered = candidate.session.history_snapshot();
    let mut expected = original.messages.as_ref().clone();
    if partial {
        expected[2].content.push(unavailable(MISSING_CALL.into()));
    } else {
        assert_eq!(recovered.epoch, original.epoch);
    }
    assert_eq!(recovered.messages.as_ref(), &expected);
    assert_eq!(recovered.ids, original.ids);
}

#[test]
fn interrupted_admission_keeps_policy_generation_after_history_sanitization() {
    const GENERATION: u64 = 37;
    let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
    let root = AgentId::generate();
    let turn = TurnId::generate();
    session.bind_root_id(root).unwrap();
    session.push_message(Message {
        role: Role::Assistant,
        content: vec![ContentBlock::tool_use(TOOL, TOOL, json!({}))],
        ..Default::default()
    });
    let epoch = session.history_snapshot().epoch;
    session.push_state(StoredStateRecord {
        seq: session.next_state_seq(),
        agent: Some(root),
        generation: GENERATION,
        change: StateChange::Config(stored_config(MODEL)),
    });
    session.push_state(StoredStateRecord {
        seq: session.next_state_seq(),
        agent: Some(root),
        generation: GENERATION,
        change: StateChange::Admitted {
            turn,
            origin: StoredTurnOrigin::User,
        },
    });
    let candidate = RecoveryCandidate::prepare_with_continuation(session, false).unwrap();
    assert_ne!(candidate.session.history_snapshot().epoch, epoch);
    let terminal = candidate
        .session
        .state()
        .iter()
        .find(|record| matches!(&record.change, StateChange::Turn { turn: id, .. } if *id == turn))
        .unwrap();
    assert_eq!(terminal.generation, GENERATION);
    assert_eq!(
        candidate.session.latest_state().unwrap().scopes[&Some(root)].generation,
        GENERATION
    );
}

#[test]
fn legacy_plan_config_uses_the_migrated_slot_path() {
    let directory = TempDir::new().unwrap();
    let storage = StateDir::from_path(directory.path().to_path_buf());
    let path = directory.path().join(CHILD_KEY);
    std::fs::write(&path, DRAFT).unwrap();
    let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    session.meta.mode = Some(makima_storage::sessions::StoredMode::Plan);
    let plans: PlanSlot = [(
        root,
        PlanEntry {
            path: path.clone(),
            written: true,
            approved: None,
            staged_model: None,
            model_picked: false,
        },
    )]
    .into();
    session.push_state(StoredStateRecord {
        seq: session.agent_revisions().last().unwrap().0 + 1,
        agent: None,
        generation: 0,
        change: StateChange::Plugin {
            key: PLAN_STATE_KEY.into(),
            version: PLAN_STATE_VERSION,
            value: Some(serde_json::to_value(plans).unwrap()),
        },
    });
    assert!(
        resolve_legacy_mode(&mut session, &ModeRegistry::builtin(), &storage)
            .unwrap()
            .is_none()
    );
    let view = session.latest_state().unwrap();
    assert_eq!(
        view.scopes[&Some(root)]
            .config
            .as_ref()
            .unwrap()
            .mode
            .restrict_write_to
            .as_ref(),
        Some(&path)
    );
    assert!(plan_state::plan_entries(&view).unwrap()[&root].written);
    assert_eq!(std::fs::read_to_string(path).unwrap(), DRAFT);
}

#[test_case(false; "known_mode")]
#[test_case(true; "removed_mode_falls_back_once")]
fn legacy_mode_resolution_is_once_and_preserves_existing_config(removed: bool) {
    const REMOVED_MODE: &str = "removed_mode";
    const LEGACY_OPTION: &str = "legacy.option";
    let directory = TempDir::new().unwrap();
    let storage = StateDir::from_path(directory.path().to_path_buf());
    let registry = ModeRegistry::builtin();
    let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
    session.meta.fast = true;
    session.meta.workflow = true;
    session.meta.thinking = Some(makima_domain::StoredThinking::Off);
    session
        .meta
        .session_options
        .insert(LEGACY_OPTION.into(), DRAFT.into());
    if removed {
        session.meta.mode = Some(makima_storage::sessions::StoredMode::Custom(
            REMOVED_MODE.into(),
        ));
    }
    let warning = resolve_legacy_mode(&mut session, &registry, &storage).unwrap();
    assert_eq!(warning.is_some(), removed);
    let before = session.state().to_vec();
    let state = session.latest_state().unwrap();
    let config = state.scopes[&session.root_agent_id()]
        .config
        .as_ref()
        .unwrap();
    assert_eq!(config.model, ModelId::parse(MODEL).unwrap());
    assert_eq!(config.cwd, CWD);
    assert!(config.fast && config.workflow);
    assert_eq!(config.options.values[LEGACY_OPTION], DRAFT);
    if removed {
        assert!(config.mode.tools.as_ref().unwrap().is_empty());
        assert!(modes::is_read_only_fallback(
            &modes::from_snapshot(&config.mode).unwrap().0
        ));
    } else {
        assert_eq!(config.mode.id, AgentMode::Build.id().key());
    }
    registry
        .define(crate::ModeDefSpec {
            name: AgentMode::Build.id().key().into(),
            system_prompt: Some(REMOVED_MODE.into()),
            ..Default::default()
        })
        .unwrap();
    assert!(
        resolve_legacy_mode(&mut session, &registry, &storage)
            .unwrap()
            .is_none()
    );
    assert_eq!(session.state(), before);
}

fn fixture() -> (StoredSession, AgentId, AgentId, TurnId, TurnId) {
    let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
    let root = AgentId::generate();
    let child = AgentId::generate();
    session.bind_root_id(root).unwrap();
    let mut record = session.agents()[&root].clone();
    record.id = child;
    record.parent = Some(root);
    record.depth = 1;
    record.transcript_key = CHILD_KEY.into();
    record.created_seq = 2;
    record.updated_seq = 2;
    session.push_agent_revision(2, record);
    let calls = Message {
        role: Role::Assistant,
        content: vec![ContentBlock::ToolUse {
            id: TOOL.into(),
            name: TOOL.into(),
            input: json!({}),
            thought_signature: None,
        }],
        ..Default::default()
    };
    let orphan = Message {
        role: Role::User,
        content: vec![unavailable(ORPHAN.into())],
        ..Default::default()
    };
    session.adopt_history(&HistorySnapshot::new(vec![
        orphan.clone(),
        calls.clone(),
        Message::user(DRAFT.into()),
    ]));
    session.adopt_subagent_history(CHILD_KEY.into(), &HistorySnapshot::new(vec![orphan, calls]));
    let root_turn = TurnId::generate();
    let child_turn = TurnId::generate();
    for (seq, agent, turn, origin) in [
        (4, root, root_turn, StoredTurnOrigin::User),
        (5, child, child_turn, StoredTurnOrigin::Internal),
    ] {
        session.push_state(StoredStateRecord {
            seq,
            agent: Some(agent),
            generation: 0,
            change: StateChange::Admitted { turn, origin },
        });
    }
    session.meta.input_draft = Some(DRAFT.into());
    (session, root, child, root_turn, child_turn)
}

fn recovered(log: &[u8]) -> Arc<SessionJournalSnapshot> {
    let loaded: StoredSession = load_jsonl(log, CWD).unwrap();
    let candidate = RecoveryCandidate::prepare(loaded).unwrap();
    candidate.journal.projection()
}

fn replayed(log: &[u8]) -> Arc<SessionJournalSnapshot> {
    let mut replica = JournalReplica::default();
    let stored = str::from_utf8(log).unwrap().lines().map(|line| {
        let record = serde_json::from_str(line).unwrap();
        JournalMessage::Stored { ord: None, record }
    });
    let start = JournalMessage::Start { after_ord: None };
    let end = JournalMessage::CaughtUp(Head::default());
    for message in iter::once(start).chain(stored).chain([end]) {
        replica.receive(message).unwrap();
    }
    replica.projection().unwrap()
}

/// Reading the whole log for every agent would cost agents times messages. The
/// worker opens a session, and each client replays it.
#[test_case(recovered; "in_the_worker")]
#[test_case(replayed; "in_a_client")]
fn opening_reads_only_the_events_of_an_agent_for_it(
    open: fn(&[u8]) -> Arc<SessionJournalSnapshot>,
) {
    const CHILDREN: usize = 40;
    const NOTE: &str = "rewound";
    const READS_PER_EVENT: usize = 8;
    let tmp = TempDir::new().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    let (mut session, _, child, ..) = fixture();
    let mut forks = Vec::new();
    for _ in 0..CHILDREN {
        let seq = session.next_state_seq();
        let mut record = session.agents()[&child].clone();
        record.id = AgentId::generate();
        record.transcript_key = record.id.to_string();
        record.created_seq = seq;
        record.updated_seq = seq;
        let history = HistorySnapshot::new(vec![Message::user(DRAFT.into()); 2]);
        forks.push(SessionRecord::<Message, TokenUsage, ToolOutput>::Fork {
            agent: record.id,
            target: Some(history.ids[0]),
            note_id: MakimaId::generate(),
            note: NOTE.into(),
            conversation: ConversationState::fresh(None),
            input_draft: None,
            cleared_turns: Vec::new(),
        });
        session.push_agent_revision(seq, record.clone());
        session.adopt_subagent_history(record.transcript_key, &history);
    }
    session.save(&storage).unwrap();
    let mut log = stored_payloads(&storage, session.id)
        .join("\n")
        .into_bytes();
    log.push(b'\n');
    log.extend(encode_records(&forks).unwrap());

    let before = context_events_read();
    let projection = open(&log);
    let read = context_events_read() - before;

    let events = projection.context_events().len();
    let expected = events..=events * READS_PER_EVENT;
    assert!(expected.contains(&read), "{read} of {events}");
    for fork in &forks {
        let SessionRecord::Fork {
            agent,
            target,
            note_id,
            ..
        } = fork
        else {
            unreachable!()
        };
        assert_eq!(
            *projection.histories[agent].ids,
            [target.unwrap(), *note_id]
        );
    }
}

fn claim() -> CheckpointClaim {
    Arc::new(|publication| {
        publication
            .try_publish()
            .then_some(())
            .ok_or_else(|| Arc::from(CLAIM_REJECTED))
    })
}

#[test]
fn orphan_result_before_actual_result_preserves_root_and_child_results() {
    let (mut session, _, _, _, _) = fixture();
    let calls = Message {
        role: Role::Assistant,
        content: vec![ContentBlock::ToolUse {
            id: TOOL.into(),
            name: TOOL.into(),
            input: json!({}),
            thought_signature: None,
        }],
        ..Default::default()
    };
    let orphan = Message {
        role: Role::User,
        content: vec![unavailable(ORPHAN.into())],
        ..Default::default()
    };
    let actual = Message {
        role: Role::User,
        content: vec![ContentBlock::ToolResult {
            tool_use_id: TOOL.into(),
            content: DRAFT.into(),
            is_error: false,
        }],
        ..Default::default()
    };
    let original = vec![calls, orphan, actual];
    let expected = crate::agent::History::restored(original.clone()).into_vec();
    let mut history = session.history_snapshot();
    history.ids = Arc::new(original.iter().map(|_| MakimaId::generate()).collect());
    history.messages = Arc::new(original.clone());
    session.adopt_history(&history);
    let mut history = session.subagent_history_snapshot(CHILD_KEY).unwrap();
    history.ids = Arc::new(original.iter().map(|_| MakimaId::generate()).collect());
    history.messages = Arc::new(original);
    session.adopt_subagent_history(CHILD_KEY.into(), &history);
    let candidate = RecoveryCandidate::prepare_with_continuation(session, false).unwrap();
    assert_eq!(candidate.session().messages(), &expected);
    assert_eq!(
        candidate.session().subagent_messages()[CHILD_KEY].as_ref(),
        &expected
    );
}

#[test_case(false; "stop_unfinished_turns")]
#[test_case(true; "continue_unfinished_turns")]
fn restart_policy_preserves_admissions_and_inflight_calls(continue_turns: bool) {
    let (session, root, child, root_turn, child_turn) = fixture();
    let original = session.history_snapshot();
    let candidate = RecoveryCandidate::prepare_with_continuation(session, continue_turns).unwrap();
    let view = candidate.session().latest_state().unwrap();
    assert_eq!(candidate.session().meta.input_draft.as_deref(), Some(DRAFT));
    for (agent, turn) in [(root, root_turn), (child, child_turn)] {
        let scope = &view.scopes[&Some(agent)];
        assert_eq!(scope.admitted.contains_key(&turn), continue_turns);
        assert_eq!(
            scope.results.iter().any(|(id, _)| *id == turn),
            !continue_turns
        );
    }
    if continue_turns {
        let restored = candidate.session().history_snapshot();
        assert_eq!(restored.messages, original.messages);
        assert_eq!(restored.epoch, original.epoch);
        assert_eq!(restored.ids, original.ids);
        assert!(candidate.records.is_empty());
    }
}

/// A crash can leave calls open in a turn whose cancel is saved. They are closed,
/// so that the next turn does not run them. A turn that goes on needs its open
/// calls, and only the user's cancel says that nobody wants them any more.
#[test_case(TurnCancellationReason::User, &[], true; "nothing_goes_on")]
#[test_case(TurnCancellationReason::User, &[false], true; "a_message_waits")]
#[test_case(TurnCancellationReason::User, &[false, true], false; "another_turn_goes_on")]
#[test_case(TurnCancellationReason::Shutdown, &[], false; "not_by_the_user")]
fn open_calls_of_a_cancelled_turn_are_closed(
    reason: TurnCancellationReason,
    later_turns_started: &[bool],
    closed: bool,
) {
    let (mut session, root, _, turn, _) = fixture();
    let original = session.history_snapshot();
    let cancelled = TurnResult {
        outcome: TurnOutcome::cancelled(root, turn, TokenUsage::default(), 0, reason),
        text: String::new(),
        output: Vec::new(),
        provenance: TurnProvenance::default(),
        duration_ms: 1,
        background_calls: Vec::new(),
    };
    let result = cancelled.to_stored(session.id, None).unwrap();
    let mut changes = vec![StateChange::Turn { turn, result }];
    for started in later_turns_started {
        let turn = TurnId::generate();
        let origin = StoredTurnOrigin::User;
        changes.push(StateChange::Admitted { turn, origin });
        if !started {
            let input = AgentInput::new(DRAFT.into(), Vec::new());
            changes.push(StateChange::TurnInput {
                turn,
                input: Some(serde_json::to_value(input).unwrap()),
                promoted: None,
                preambles: Vec::new(),
                after_message: None,
                policy_generation: None,
            });
        }
    }
    for change in changes {
        session.push_state(StoredStateRecord {
            seq: session.next_state_seq(),
            agent: Some(root),
            generation: 0,
            change,
        });
    }

    let candidate = RecoveryCandidate::prepare_with_continuation(session, true).unwrap();

    let history = candidate.session().history_snapshot();
    let answered = history.messages.iter().flat_map(|message| &message.content);
    let answered = answered.into_iter().any(|block| {
        matches!(block, ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == TOOL)
    });
    assert_eq!(answered, closed);
    assert_eq!(history.epoch != original.epoch, closed);
}

#[test_case(false; "continuation_disabled")]
#[test_case(true; "continuation_enabled")]
fn recovery_preserves_held_user_admission(continue_turns: bool) {
    let (mut session, root, child, root_turn, child_turn) = fixture();
    for (agent, turn) in [(root, root_turn), (child, child_turn)] {
        let changes = [
            StateChange::TurnInput {
                turn,
                input: Some(json!({})),
                promoted: None,
                preambles: Vec::new(),
                after_message: None,
                policy_generation: None,
            },
            StateChange::InputHold {
                held: true,
                every_origin: agent == child,
            },
        ];
        for change in changes {
            session.push_state(StoredStateRecord {
                seq: session.next_state_seq(),
                agent: Some(agent),
                generation: 0,
                change,
            });
        }
    }
    let candidate = RecoveryCandidate::prepare_with_continuation(session, continue_turns).unwrap();
    let view = candidate.session().latest_state().unwrap();
    for (agent, turn) in [(root, root_turn), (child, child_turn)] {
        let scope = &view.scopes[&Some(agent)];
        let origin = &scope.admitted[&turn];
        assert!(scope.holds_input(origin));
        assert!(!scope.results.iter().any(|(id, _)| *id == turn));
    }
    assert_eq!(candidate.session().meta.input_draft.as_deref(), Some(DRAFT));
}

#[test_case(false; "continuation_disabled")]
#[test_case(true; "continuation_enabled")]
fn disabled_continuation_holds_unstarted_input_on_its_agent(continue_turns: bool) {
    const QUEUED: &str = "queued prompt";
    let (mut session, root, child, root_started, child_started) = fixture();
    let unstarted = [
        (root, StoredTurnOrigin::User),
        (child, StoredTurnOrigin::Plugin),
    ]
    .map(|(agent, origin)| {
        let turn = TurnId::generate();
        for change in [
            StateChange::Admitted { turn, origin },
            StateChange::TurnInput {
                turn,
                input: Some(
                    serde_json::to_value(AgentInput::new(QUEUED.into(), Vec::new())).unwrap(),
                ),
                promoted: None,
                preambles: Vec::new(),
                after_message: None,
                policy_generation: None,
            },
        ] {
            session.push_state(StoredStateRecord {
                seq: session.next_state_seq(),
                agent: Some(agent),
                generation: 0,
                change,
            });
        }
        (agent, turn)
    });
    let candidate = RecoveryCandidate::prepare_with_continuation(session, continue_turns).unwrap();
    let view = candidate.session().latest_state().unwrap();
    for (agent, turn) in unstarted {
        let scope = &view.scopes[&Some(agent)];
        assert_eq!(scope.input_held, !continue_turns);
        assert_eq!(scope.holds_input(&scope.admitted[&turn]), !continue_turns);
        assert!(scope.turn_inputs.contains_key(&turn));
        assert!(!scope.results.iter().any(|(id, _)| *id == turn));
    }
    for (agent, turn) in [(root, root_started), (child, child_started)] {
        let scope = &view.scopes[&Some(agent)];
        assert_eq!(scope.admitted.contains_key(&turn), continue_turns);
        assert_eq!(
            scope.results.iter().any(|(id, _)| *id == turn),
            !continue_turns
        );
    }
}

/// The turns had started, and a message waited in each for the next request.
/// The parent of the subagent hears that the turn failed, so it can send its
/// message again. A held copy would make the subagent work twice.
#[test]
fn disabled_continuation_holds_joined_messages_of_the_main_agent_once() {
    const JOINED: &str = "message that joined";
    let (mut session, root, child, root_turn, child_turn) = fixture();
    for (agent, turn) in [(root, root_turn), (child, child_turn)] {
        let input = AgentInput::new(JOINED.into(), Vec::new());
        session.push_state(StoredStateRecord {
            seq: session.next_state_seq(),
            agent: Some(agent),
            generation: 0,
            change: StateChange::JoinedInput {
                turn,
                id: MakimaId::generate(),
                input: Some(StoredJoinedInput {
                    input: serde_json::to_value(input).unwrap(),
                }),
            },
        });
    }
    let first = RecoveryCandidate::prepare_with_continuation(session, false).unwrap();
    let view = first.session().latest_state().unwrap();
    for (agent, turn) in [(root, root_turn), (child, child_turn)] {
        let scope = &view.scopes[&Some(agent)];
        assert!(scope.results.iter().any(|(id, _)| *id == turn));
        assert!(scope.joined_inputs.is_empty());
        if agent == child {
            assert!(scope.admitted.is_empty());
            continue;
        }
        let held: Vec<_> = scope.admitted.iter().collect();
        let [(held, origin)] = held[..] else {
            panic!("{held:?}");
        };
        assert!(scope.holds_input(origin));
        assert_eq!(scope.turn_inputs[held]["message"], JOINED);
    }

    let session = first.session().clone();
    let second = RecoveryCandidate::prepare_with_continuation(session, false).unwrap();
    assert!(second.records.is_empty(), "a held message stays as it is");
}

/// The user deleted the prompt of a plugin from a turn that had not started,
/// so the message that had joined it starts the turn.
#[test]
fn disabled_continuation_holds_a_message_that_moved_up_in_a_plugin_turn() {
    const PROMPT: &str = "prompt of the plugin";
    const MOVED_UP: &str = "message that moved up";
    const JOINED: &str = "message behind it";
    let (mut session, root, _, _, _) = fixture();
    let turn = TurnId::generate();
    let (moved_up, joined) = (MakimaId::generate(), MakimaId::generate());
    let input =
        |text: &str| serde_json::to_value(AgentInput::new(text.into(), Vec::new())).unwrap();
    let start = |text, promoted| StateChange::TurnInput {
        turn,
        input: Some(input(text)),
        promoted,
        preambles: Vec::new(),
        after_message: None,
        policy_generation: None,
    };
    let join = |id, text| StateChange::JoinedInput {
        turn,
        id,
        input: Some(StoredJoinedInput { input: input(text) }),
    };
    for change in [
        StateChange::Admitted {
            turn,
            origin: StoredTurnOrigin::Plugin,
        },
        start(PROMPT, None),
        join(moved_up, MOVED_UP),
        join(joined, JOINED),
        start(MOVED_UP, Some(moved_up)),
    ] {
        session.push_state(StoredStateRecord {
            seq: session.next_state_seq(),
            agent: Some(root),
            generation: 0,
            change,
        });
    }

    let recovered = RecoveryCandidate::prepare_with_continuation(session, false).unwrap();

    let view = recovered.session().latest_state().unwrap();
    let scope = &view.scopes[&Some(root)];
    let held: Vec<_> = scope.admitted.iter().collect();
    let [(held, origin)] = held[..] else {
        panic!("{held:?}");
    };
    assert!(scope.holds_input(origin));
    assert_eq!(scope.turn_inputs[held]["message"], MOVED_UP);
    assert_eq!(scope.joined_inputs[held][&joined].input["message"], JOINED);
}

#[test]
fn recovery_terminalization_is_durable_and_idempotent() {
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let (mut session, root, child, root_turn, child_turn) = fixture();
        let id = session.id;
        session.save(&storage).unwrap();
        let original_state = session.state().to_vec();
        let original = stored_payloads(&storage, id);
        let loaded = StoredSession::load(id, &storage).unwrap();
        let writer = SessionWriter::open_session(&storage, &loaded).unwrap();
        let recovered = RecoveryCandidate::prepare_with_continuation(loaded, false)
            .unwrap()
            .publish(&writer, CheckpointPublication::default(), claim())
            .await
            .unwrap();
        assert!(stored_payloads(&storage, id).starts_with(&original));
        assert_eq!(
            &recovered.session().state()[..original_state.len()],
            &original_state
        );
        let stored = StoredSession::load(id, &storage).unwrap();
        for chat in [None, Some(CHILD_KEY)] {
            assert_eq!(
                stored.chat_message_ids(chat),
                recovered.session().chat_message_ids(chat)
            );
        }
        let view = recovered.session().latest_state().unwrap();
        for (agent, turn) in [(root, root_turn), (child, child_turn)] {
            let scope = &view.scopes[&Some(agent)];
            assert!(scope.admitted.is_empty());
            let result = scope.results.iter().find(|(id, _)| *id == turn).unwrap();
            if agent == root {
                assert_eq!(
                    result.1.outcome.status,
                    StoredTurnStatus::Cancelled {
                        reason: StoredCancellationReason::Interrupted
                    }
                );
            } else {
                assert!(matches!(&result.1.outcome.status,
                        StoredTurnStatus::Failed { failure } if failure.diagnostic == CONTINUATION_DISABLED));
            }
            assert!(scope.deliveries.is_empty());
        }
        assert_eq!(recovered.session().messages().len(), 3);
        assert_eq!(recovered.session().subagent_messages()[CHILD_KEY].len(), 2);
        let journal = recovered.journal();
        let snapshot = journal.snapshot();
        let manager = AgentManagerHandle::restore_graph(
            AgentLimits::default(),
            journal,
            view,
            snapshot.histories,
        )
        .unwrap();
        assert!(manager.lookup(root).unwrap().actor().is_err());
        for agent in [root, child] {
            assert!(
                recovered.session().state()[original_state.len()..]
                    .iter()
                    .any(|record| {
                        record.agent == Some(agent)
                            && matches!(record.change, StateChange::Compaction { .. })
                    })
            );
        }
        let durable_records = stored_payloads(&storage, id);
        let durable_scopes = recovered.session().latest_state().unwrap().scopes;
        let durable_state = recovered.session().state().to_vec();
        drop(writer);
        let loaded = StoredSession::load(id, &storage).unwrap();
        let writer = SessionWriter::open_session(&storage, &loaded).unwrap();
        let again = RecoveryCandidate::prepare_with_continuation(loaded, false)
            .unwrap()
            .publish(&writer, CheckpointPublication::default(), claim())
            .await
            .unwrap();
        assert_eq!(stored_payloads(&storage, id), durable_records);
        let after = again.session().latest_state().unwrap();
        assert_eq!(durable_state.len(), again.session().state().len());
        assert_eq!(durable_scopes, after.scopes);
        assert_eq!(again.session().meta, recovered.session().meta);
        assert_eq!(again.session().messages(), recovered.session().messages());
        assert_eq!(
            again.session().subagent_messages(),
            recovered.session().subagent_messages()
        );
    });
}

/// The worker died before it saved the end of the turn. What waited behind it
/// still waits, also where turns go on by themselves.
#[test_case(false; "continuation_disabled")]
#[test_case(true; "continuation_enabled")]
fn a_turn_that_the_user_stopped_is_over_though_its_end_is_not_saved(continue_turns: bool) {
    let (mut session, root, child, root_turn, child_turn) = fixture();
    let mut waiting = Vec::new();
    for agent in [root, child] {
        let turn = TurnId::generate();
        waiting.push((agent, turn));
        let changes = [
            StateChange::Admitted {
                turn,
                origin: StoredTurnOrigin::User,
            },
            StateChange::TurnInput {
                turn,
                input: Some(serde_json::to_value(AgentInput::new(DRAFT.into(), vec![])).unwrap()),
                promoted: None,
                preambles: Vec::new(),
                after_message: None,
                policy_generation: None,
            },
            StateChange::InputHold {
                held: true,
                every_origin: true,
            },
        ];
        for change in changes {
            session.push_state(StoredStateRecord {
                seq: session.next_state_seq(),
                agent: Some(agent),
                generation: 0,
                change,
            });
        }
    }
    let recovered = RecoveryCandidate::prepare_with_continuation(session, continue_turns).unwrap();
    let view = recovered.session.latest_state().unwrap();
    for ((agent, waits), stopped) in waiting.into_iter().zip([root_turn, child_turn]) {
        let scope = &view.scopes[&Some(agent)];
        assert_eq!(scope.admitted.keys().collect::<Vec<_>>(), [&waits]);
        assert!(scope.input_held && scope.hold_every_origin);
        let (_, result) = scope.results.iter().find(|(id, _)| *id == stopped).unwrap();
        assert_eq!(
            result.outcome.status,
            StoredTurnStatus::Cancelled {
                reason: StoredCancellationReason::Interrupted
            }
        );
    }
    let calls_are_answered = |messages: &[Message]| {
        let has = |wanted: fn(&ContentBlock) -> bool| {
            messages
                .iter()
                .flat_map(|message| &message.content)
                .any(wanted)
        };
        !has(|block| matches!(block, ContentBlock::ToolUse { .. }))
            || has(
                |block| matches!(block, ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == TOOL),
            )
    };
    assert!(calls_are_answered(recovered.session.messages()));
    assert!(calls_are_answered(
        &recovered.session.subagent_messages()[CHILD_KEY]
    ));
}

#[test_case(false; "continuation_disabled")]
#[test_case(true; "continuation_enabled")]
fn disabled_continuation_durably_discards_queued_compacts(continue_turns: bool) {
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let (mut session, root, child, _, _) = fixture();
        for agent in [root, child] {
            session.push_state(StoredStateRecord {
                seq: session.next_state_seq(),
                agent: Some(agent),
                generation: 0,
                change: StateChange::CompactQueued {
                    id: MakimaId::generate(),
                    instructions: None,
                },
            });
        }
        let id = session.id;
        session.save(&storage).unwrap();
        for reopen_continues in [continue_turns, true] {
            let loaded = StoredSession::load(id, &storage).unwrap();
            let writer = SessionWriter::open_session(&storage, &loaded).unwrap();
            let recovered = RecoveryCandidate::prepare_with_continuation(loaded, reopen_continues)
                .unwrap()
                .publish(&writer, CheckpointPublication::default(), claim())
                .await
                .unwrap();
            let view = recovered.session().latest_state().unwrap();
            for agent in [root, child] {
                assert_eq!(
                    view.scopes[&Some(agent)].compacts.len(),
                    usize::from(continue_turns)
                );
            }
        }
    });
}

#[test]
fn recovery_rejects_a_writer_for_another_session() {
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let writer_session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        let writer = SessionWriter::open_session(&storage, &writer_session).unwrap();
        let (session, _, _, _, _) = fixture();
        let result = writer
            .recover(
                session,
                CheckpointPublication::default(),
                Arc::new(|_| unreachable!()),
            )
            .await;
        assert!(
            matches!(result, Err(CheckpointError::Save { message, .. }) if message.as_ref() == WRONG_WRITER)
        );
    });
}

#[test_case(false; "ownership_lost")]
#[test_case(true; "published")]
fn staged_recovery_acknowledges_and_attaches_only_on_success(owned: bool) {
    smol::block_on(async {
        const KEY: &str = "staged-recovery-test";
        let directory = TempDir::new().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let previous = Arc::new(SessionJournal::from_session(&session).unwrap());
        writer.attach_journal(&previous);
        let lease = session_lock::claim(&storage, &session.id).unwrap().unwrap();
        let guard = lease.publication_guard();
        let candidate = RecoveryCandidate::prepare_with_continuation(session, false).unwrap();
        let journal = candidate.journal();
        let revision = journal
            .commit(JournalCommit {
                changes: vec![JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Plugin {
                        key: KEY.into(),
                        version: 1,
                        value: Some(json!(true)),
                    },
                }],
                ..JournalCommit::default()
            })
            .unwrap();
        let before = journal.published_revision();
        assert!(revision > before);
        if !owned {
            lease.release().unwrap();
        }
        assert_eq!(
            candidate
                .publish_staged(&writer, guard, false)
                .await
                .is_ok(),
            owned
        );
        assert_eq!(
            journal.published_revision(),
            if owned { revision } else { before }
        );
        assert!(Arc::ptr_eq(
            writer.journals().as_slice().first().unwrap(),
            if owned { &journal } else { &previous },
        ));
        writer.close().await.unwrap();
    });
}

/// A new session reaches the store with its first message, and brings what was
/// recorded before, of its drafts only the last. One stored without a message
/// by an earlier version is written as before.
#[test_case(false; "new")]
#[test_case(true; "stored")]
fn session_without_a_message_is_written_only_when_stored(stored: bool) {
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
        let (id, root) = (session.id, AgentId::generate());
        session.bind_root_id(root).unwrap();
        if stored {
            session.save(&storage).unwrap();
        }
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let lease = session_lock::claim(&storage, &id).unwrap().unwrap();
        let candidate = RecoveryCandidate::prepare_with_continuation(session, false).unwrap();
        let journal = candidate.journal();
        candidate
            .publish_staged(&writer, lease.publication_guard(), stored)
            .await
            .unwrap();
        journal
            .commit(JournalCommit {
                changes: vec![JournalChange {
                    agent: Some(root),
                    generation: 1,
                    change: StateChange::Config(stored_config(STARTUP_MODEL)),
                }],
                ..Default::default()
            })
            .unwrap();
        for typed in 1..=DRAFT.len() {
            journal.set_draft(
                MakimaId::generate(),
                None,
                Some(DRAFT[..typed].into()),
                None,
            );
        }
        journal.flush().await.unwrap();
        let load = || StoredSession::load(id, &storage);
        assert_eq!(load().is_ok(), stored);

        journal
            .commit(JournalCommit {
                histories: [(root, HistorySnapshot::new(vec![Message::user(TOOL.into())]))].into(),
                ..Default::default()
            })
            .unwrap();
        journal.flush().await.unwrap();
        let saved = load().unwrap();
        assert_eq!(saved.messages().len(), 1);
        assert_eq!(saved.meta.input_draft.as_deref(), Some(DRAFT));
        assert_eq!(saved.model, ModelId::parse(STARTUP_MODEL).unwrap());
        let drafts = stored_records(&*storage.store().unwrap(), &saved, 0)
            .iter()
            .filter(|record| record["t"] == "draft")
            .count();
        assert_eq!(drafts, if stored { DRAFT.len() } else { 1 });
        writer.close().await.unwrap();
    });
}

#[test]
fn rejected_recovery_does_not_publish_or_expose_results() {
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let (mut session, root, _, _, _) = fixture();
        let id = session.id;
        session.save(&storage).unwrap();
        let original = stored_payloads(&storage, id);
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let claim: CheckpointClaim = Arc::new(|_| Err(Arc::from(CLAIM_REJECTED)));
        assert!(
            writer
                .recover(session, CheckpointPublication::default(), claim)
                .await
                .is_err()
        );
        assert_eq!(stored_payloads(&storage, id), original);
        let stored = StoredSession::load(id, &storage).unwrap();
        assert!(
            stored.latest_state().unwrap().scopes[&Some(root)]
                .results
                .is_empty()
        );
    });
}

const LEGACY_QUEUED: [&str; 2] = ["first queued prompt", "second queued prompt"];

/// A v2 or v3 session whose log queued [`LEGACY_QUEUED`] for the root.
fn publish_legacy_queue(storage: &StateDir, version: u32, in_meta: bool) -> MakimaId {
    let id = MakimaId::generate();
    let mut meta = json!({"t":"meta", "title":"legacy", "token_usage":TokenUsage::default(), "updated_at":2, "input_draft":DRAFT});
    let mut records =
        vec![json!({"t":"header", "v":version, "id":id, "model":MODEL, "cwd":CWD, "created_at":1})];
    if in_meta {
        meta["queued_messages"] = json!(LEGACY_QUEUED);
        records.push(meta);
    } else {
        records.push(meta);
        records.push(json!({"t":"queued", "messages":LEGACY_QUEUED}));
    }
    let store = storage.store().unwrap();
    let lease = store.claim(&id.to_string(), 0, None).unwrap().unwrap();
    store
        .publish_session(
            &lease,
            NewSession {
                id: id.to_string(),
                cwd: CwdKey::new(CWD),
                parent_id: None,
                model: json!(MODEL).to_string(),
                log_version: version,
                created_at: 1,
            },
            0,
            journal_records(&encode_records(&records).unwrap()).unwrap(),
        )
        .unwrap();
    store.release(&lease).unwrap();
    id
}

/// The root's held queue, oldest first.
fn held_root_queue(session: &StoredSession) -> Vec<String> {
    let root = session.root_agent_id().unwrap();
    let view = session.latest_state().unwrap();
    let scope = &view.scopes[&Some(root)];
    assert!(scope.input_held);
    scope
        .admitted
        .iter()
        .map(|(turn, origin)| {
            assert!(scope.holds_input(origin));
            serde_json::from_value::<AgentInput>(scope.turn_inputs[turn].clone())
                .unwrap()
                .message
        })
        .collect()
}

#[test_case(2, true; "v2_meta")]
#[test_case(2, false; "v2_record")]
#[test_case(3, false; "v3_record")]
fn legacy_queued_records_restore_as_held_root_input(version: u32, in_meta: bool) {
    let tmp = TempDir::new().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    let id = publish_legacy_queue(&storage, version, in_meta);
    let startup = Model::from_id(ModelId::parse(MODEL).unwrap());
    let providers = makima_providers::test_util::offline_ids(&["test"]);
    let policy = ModelPolicy::new(&[], &[]).unwrap();
    for _reopen in 0..2 {
        let opening = open_session(
            &storage,
            SessionSource::Existing(id),
            OpenModel {
                startup: &startup,
                explicit: false,
                providers: &providers,
                policy: &policy,
            },
            Some(CWD),
        )
        .unwrap();
        let (writer, lease, recovered) =
            smol::block_on(opening.recover(&storage, &ModeRegistry::builtin())).unwrap();
        let session = recovered.session();
        assert_eq!(session.meta.input_draft.as_deref(), Some(DRAFT));
        assert_eq!(held_root_queue(session), LEGACY_QUEUED);
        drop((writer, lease));
    }
}

/// A fork has the history of the root only, so no chat could show them.
#[test]
fn fork_leaves_the_drafts_of_subagents_behind() {
    const DRAFT: &str = "not sent yet";
    let model = ModelId::parse(MODEL).unwrap();
    let mut source = StoredSession::new(model.clone(), CWD);
    source.bind_root_id(AgentId::generate()).unwrap();
    source.meta.input_draft = Some(DRAFT.into());
    let child = AgentId::generate();
    source.meta.child_drafts = [(child, DRAFT.into())].into();
    source.meta.child_draft_images = [(child, vec![json!(DRAFT)])].into();
    let mut seed = StoredSession::new(model, CWD);

    seed_fork(&mut seed, &source, CWD).unwrap();

    assert_eq!(seed.meta.input_draft.as_deref(), Some(DRAFT));
    assert!(seed.meta.child_drafts.is_empty());
    assert!(seed.meta.child_draft_images.is_empty());
}

/// The queue is admitted before the config that resolves the old mode is
/// recorded, and its messages still find that config.
#[test]
fn legacy_queued_turn_is_labelled_with_the_restored_config() {
    const ANSWER: &str = "answered";
    let tmp = TempDir::new().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    let opening = open_session(
        &storage,
        SessionSource::Existing(publish_legacy_queue(&storage, 3, false)),
        OpenModel {
            startup: &Model::from_id(ModelId::parse(MODEL).unwrap()),
            explicit: false,
            providers: &makima_providers::test_util::offline_ids(&["test"]),
            policy: &ModelPolicy::new(&[], &[]).unwrap(),
        },
        Some(CWD),
    )
    .unwrap();
    let (_writer, _lease, recovered) =
        smol::block_on(opening.recover(&storage, &ModeRegistry::builtin())).unwrap();
    let session = recovered.session();
    let root = session.root_agent_id().unwrap();
    let admitted = &session.latest_state().unwrap().scopes[&Some(root)].admitted;
    let turn = *admitted.first_key_value().unwrap().0;

    let journal = recovered.journal();
    let mut history = History::new(Vec::new()).with_journal(root, Arc::clone(&journal));
    history.append_turn_input(turn, vec![Message::user(LEGACY_QUEUED[0].into())]);
    history.push(Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text {
            text: ANSWER.into(),
        }],
        ..Default::default()
    });
    let records = replayed_records(&journal);
    let answers = answer_models(records.iter().map(String::as_str), &root.to_string());
    assert_eq!(answers, [(ANSWER.into(), Some(MODEL.into()))]);
}

#[test]
fn fork_of_a_legacy_session_keeps_its_queued_prompts() {
    let tmp = TempDir::new().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    let source = StoredSession::load(publish_legacy_queue(&storage, 3, false), &storage).unwrap();
    let mut seed = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);

    seed_fork(&mut seed, &source, CWD).unwrap();

    assert_eq!(held_root_queue(&seed), LEGACY_QUEUED);
    assert_eq!(source.legacy_queue(), LEGACY_QUEUED);
}

/// Logs of the current version exist without a root agent. The first open has
/// to store the one it gives them, or the next open finds none of what the
/// session did since.
#[test]
fn session_stored_without_a_root_keeps_the_one_it_is_given() {
    const BEFORE: &str = "said without a root";
    const AFTER: &str = "said since";
    let directory = TempDir::new().unwrap();
    let storage = StateDir::from_path(directory.path().to_path_buf());
    let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), CWD);
    session.push_message(Message::user(BEFORE.into()));
    session.save(&storage).unwrap();
    let id = session.id;
    let startup = Model::from_id(ModelId::parse(STARTUP_MODEL).unwrap());
    let providers = makima_providers::test_util::offline_ids(&["test", "startup"]);
    let reopen = || {
        let opening = open_session(
            &storage,
            SessionSource::Existing(id),
            OpenModel {
                startup: &startup,
                explicit: false,
                providers: &providers,
                policy: &ModelPolicy::default(),
            },
            Some(CWD),
        )
        .unwrap();
        smol::block_on(opening.recover(&storage, &ModeRegistry::builtin())).unwrap()
    };
    let said = |session: &StoredSession| -> Vec<Message> { session.messages().to_vec() };

    let (writer, lease, recovered) = reopen();
    let root = recovered.session().root_agent_id().unwrap();
    let mut messages = said(recovered.session());
    messages.push(Message::user(AFTER.into()));
    recovered
        .journal()
        .commit(JournalCommit {
            changes: vec![JournalChange {
                agent: Some(root),
                generation: 0,
                change: StateChange::Config(stored_config(MODEL)),
            }],
            histories: [(root, HistorySnapshot::new(messages.clone()))].into(),
            managed_histories: [root].into(),
            ..Default::default()
        })
        .unwrap();
    smol::block_on(writer.settle()).unwrap();
    let stored = StoredSession::load(id, &storage).unwrap();
    assert_eq!(stored.root_agent_id(), Some(root));
    drop((writer, lease, recovered));

    let (_writer, _lease, recovered) = reopen();
    let session = recovered.session();
    assert_eq!(session.root_agent_id(), Some(root));
    assert_eq!(said(session), messages);
    let config = &session.latest_state().unwrap().scopes[&Some(root)].config;
    assert!(config.is_some());
}

/// A crash loses the output of the calls that still ran, and nothing else. The
/// call the model made says what the model is told, even if it had ended.
#[test_case(false ; "its_caller_still_ran")]
#[test_case(true ; "its_caller_had_ended")]
fn nested_calls_that_ended_survive_a_crash(caller_ended: bool) {
    const SCRIPT: &str = "script";
    const READ: &str = "read";
    const BASH: &str = "bash";
    const FOUND: &str = "what the script read";
    let opened = |parent: &str| {
        CallOp::Opened(CallStart {
            parent: Some(parent.into()),
            ..CallStart::default()
        })
    };
    let ended = || CallOp::Ended(CallEnd::of(ToolOutput::Plain(FOUND.into())));
    smol::block_on(async {
        let directory = TempDir::new().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let (session, ..) = fixture();
        let id = session.id;
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let journal = SessionJournal::from_session(&session).unwrap();
        journal.bind_writer(writer).unwrap();
        journal.record_call(TOOL, CallOp::Opened(CallStart::default()));
        journal.record_call(SCRIPT, opened(TOOL));
        journal.record_call(READ, opened(SCRIPT));
        journal.record_call(READ, ended());
        journal.record_call(BASH, opened(TOOL));
        if caller_ended {
            journal.record_call(TOOL, ended());
        }
        journal.flush().await.unwrap();
        drop(journal);

        let loaded = StoredSession::load(id, &storage).unwrap();
        let writer = SessionWriter::open_session(&storage, &loaded).unwrap();
        RecoveryCandidate::prepare_with_continuation(loaded, false)
            .unwrap()
            .publish(&writer, CheckpointPublication::default(), claim())
            .await
            .unwrap();
        drop(writer);

        let stored = StoredSession::load(id, &storage).unwrap();
        let calls = stored.calls();
        let caller = calls.get(TOOL).unwrap().end.as_ref().unwrap();
        assert!(caller.is_error && caller.cut_short);
        assert_eq!(
            calls.output(TOOL).unwrap().as_text(),
            crate::agent::UNAVAILABLE_RESULT
        );
        let ids: Vec<_> = calls.iter().map(|(id, _)| id).collect();
        assert_eq!(ids, [TOOL, SCRIPT, READ, BASH]);
        assert_eq!(calls.output(READ).unwrap().as_text(), FOUND);
        for lost in [SCRIPT, BASH] {
            assert!(calls.get(lost).unwrap().end.is_none(), "{lost}");
        }
    });
}

/// The history has the receipt of a call that moved to the background, which
/// says nothing about its end. The model is told that the call was interrupted,
/// so its record says so too, and the calls under it agree with it.
#[test]
fn a_background_call_that_a_crash_cut_off_is_interrupted() {
    const RECEIPT: &str = "Running in the background.";
    const SCRIPT: &str = "script";
    let (mut session, root, ..) = fixture();
    let receipt = Message {
        role: Role::User,
        content: vec![ContentBlock::ToolResult {
            tool_use_id: TOOL.into(),
            content: RECEIPT.into(),
            is_error: false,
        }],
        ..Default::default()
    };
    let mut messages = session.history_snapshot().messages.as_ref().clone();
    messages.insert(2, receipt);
    session.adopt_history(&HistorySnapshot::new(messages));
    session.apply_call(TOOL, CallOp::Opened(CallStart::default()));
    session.apply_call(
        SCRIPT,
        CallOp::Opened(CallStart {
            parent: Some(TOOL.into()),
            ..CallStart::default()
        }),
    );
    session.push_state(StoredStateRecord {
        seq: 6,
        agent: Some(root),
        generation: 0,
        change: StateChange::BackgroundCall {
            id: MakimaId::generate(),
            op: StoredCallOp::Moved {
                call: StoredCall {
                    tool_use_id: TOOL.into(),
                    tool: TOOL.into(),
                    summary: TOOL.into(),
                },
            },
        },
    });

    let recovered = RecoveryCandidate::prepare(session).unwrap();
    let saved = recovered.records.iter().filter_map(|record| match record {
        SessionRecord::Call { id, d } => Some((id.as_str(), d)),
        _ => None,
    });
    let saved: Vec<_> = saved.collect();
    let [(TOOL, CallOp::Ended(end))] = saved.as_slice() else {
        panic!("one end is saved: {saved:?}");
    };
    assert!(end.is_error && end.cut_short);
    let calls = recovered.session.calls();
    assert_eq!(calls.output(TOOL).unwrap().as_text(), INTERRUPTED_TEXT);
    for id in [TOOL, SCRIPT] {
        let end = saved_end(calls.get(id), None);
        assert!(end.is_error, "{id}");
        assert_eq!(end.output.unwrap().as_text(), INTERRUPTED_TEXT);
    }
}
