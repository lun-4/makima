use super::{REWIND_NOTE, RewindError, RewindOutcome, RewindTargetId};
use crate::SubmitWhen;
use crate::agent::CANCEL_MARKER;
use crate::test_util::{GateCall, HANG_GUARD, gated_writer};
use crate::{
    AgentInput, AgentLimits, AgentManagerHandle, AgentMetadata, AgentMode, AgentRef, BackendResult,
    DoneReason, HistorySnapshot, RunSettings, TurnCancellationReason, TurnOutcome, TurnProvenance,
    TurnResult,
    actor::{EffectiveAgentConfig, TurnAdmissionOptions},
    journal::{Draft, JournalChange, JournalCommit, SessionJournal},
    session::writer::{SessionWriter, StoredSession},
    test_util::MockBackend,
    tools::NullProvider,
};
use futures_lite::future::poll_once;
use makima_domain::ModelId;
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_providers::{ContentBlock, Message, Model, Role, TokenUsage};
use makima_storage::{
    StateDir, session_state::ParentLink, session_state::StateChange,
    session_state::StoredDeliveryOp, sessions::ContextEntry, sessions::RetainedMessage,
    sessions::next_epoch,
};
use serde_json::Value;
use std::sync::Arc;
use test_case::test_case;

const FIRST: &str = "first user turn";
const SECOND: &str = "second user turn";
const REPORT: &str = "consumed child report";

const REPLACEMENT: &str = "replacement user turn";
const OLD_DRAFT: &str = "old draft";
const OLD_QUEUE: &str = "old queued prompt";
const FORK: &str = "fork";
const LATE_PROMPT_CANCELLED: &str = "prompt submitted during fork write did not run";
const CHILD: &str = "child";
const SIBLING: &str = "sibling";
const GRANDCHILD: &str = "grandchild";
const RETIRED: &str = "retired descendant";
const TEST_MODEL: &str = "test/model";
const SUBAGENTS_HEADING: &str = "\n\nExisting subagents:\n";
const IDLE: &str = "idle";
const RUNNING: &str = "running";
const DONE: &str = "done";
const NO_SUBAGENTS: &str = "No subagents.";
const CHECKPOINT_QUESTION: &str = "What did we do so far?";
const CHECKPOINT: &str = "the checkpoint";

#[test_case(false; "ready_admission")]
#[test_case(true; "staged_admission")]
fn batchable_prompt_submitted_during_fork_write_survives_rewind(block_conversion: bool) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        let session = StoredSession::new(ModelId::new("test", "test"), "/");
        let (entered, writing) = flume::bounded(1);
        let (release, blocked) = flume::bounded(1);
        let (writer, _) = gated_writer(directory.path(), &session, move |call| {
            if let GateCall::Append(records) = call
                && records.iter().any(|record| {
                    serde_json::from_str::<Value>(&record.payload).unwrap()["t"] == FORK
                })
            {
                entered.send(()).unwrap();
                blocked.recv().unwrap();
            }
            Ok(())
        });
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let journal = manager.journal();
        let (started, running) = flume::bounded(1);
        let (finish, running_gate) = flume::bounded(1);
        let root = manager
            .create_root(
                vec![Message::user(FIRST.into())],
                None,
                Box::new(MockBackend::STRICT.with_turn(move |_, ctx, input, _| {
                    let started = started.clone();
                    let running_gate = running_gate.clone();
                    Box::pin(async move {
                        started.send((ctx.turn_id.unwrap(), input.message)).unwrap();
                        running_gate.recv_async().await.unwrap();
                        BackendResult::EnteredRun(TurnOutcome::completed(
                            ctx.agent_id,
                            ctx.turn_id.unwrap(),
                            TokenUsage::default(),
                            1,
                            DoneReason::EndTurn,
                        ))
                    })
                })),
            )
            .await
            .unwrap();
        journal.bind_writer(writer.clone()).unwrap();
        let actor = root.actor().unwrap();
        let target = journal.snapshot().histories[&root.id()].ids[0];
        let guard = root.begin_rewind().unwrap();
        let submit = |prompt: &str| {
            actor
                .submit(
                    AgentInput::new(prompt.into(), Vec::new()),
                    None,
                    String::new(),
                    TurnAdmissionOptions::default(),
                )
                .unwrap()
        };
        let conversion = block_conversion.then(|| {
            journal
                .record_terminal(
                    TurnResult {
                        outcome: TurnOutcome::cancelled(
                            AgentId::generate(),
                            TurnId::generate(),
                            TokenUsage::default(),
                            0,
                            TurnCancellationReason::User,
                        ),
                        text: String::new(),
                        output: Vec::new(),
                        provenance: TurnProvenance::default(),
                        duration_ms: 0,
                        background_calls: Vec::new(),
                    },
                    None,
                )
                .unwrap()
                .unwrap()
        });
        let old = submit(OLD_QUEUE);
        let mut fork = Box::pin(guard.commit(RewindTargetId::Message(target)));
        if let Some(conversion) = conversion {
            let ready = journal.snapshot().fold().unwrap();
            assert!(
                !ready
                    .scopes
                    .get(&Some(root.id()))
                    .is_some_and(|scope| { scope.admitted.contains_key(&old.turn_id()) })
            );
            assert!(poll_once(fork.as_mut()).await.is_none());
            drop(conversion);
        }
        let fork = smol::spawn(fork);
        writing.recv_async().await.unwrap();
        let late = submit(REPLACEMENT);
        release.send(()).unwrap();
        fork.await.unwrap();
        assert_ne!(old.turn_id(), late.turn_id());
        assert!(matches!(
            old.wait().await,
            TurnOutcome::Cancelled {
                reason: TurnCancellationReason::User,
                ..
            }
        ));
        let live = journal.snapshot().fold().unwrap();
        let scope = &live.scopes[&Some(root.id())];
        assert!(old.was_dropped(), "whoever sent it does not hear of it");
        assert!(!scope.admitted.contains_key(&old.turn_id()));
        assert!(!scope.turn_inputs.contains_key(&old.turn_id()));
        let active = smol::future::race(async { running.recv_async().await.unwrap() }, async {
            late.wait().await;
            panic!("{LATE_PROMPT_CANCELLED}");
        })
        .await;
        assert_eq!(active, (late.turn_id(), REPLACEMENT.into()));

        writer.append(Vec::new()).await.unwrap();
        let reopened = StoredSession::load(session.id, &state).unwrap();
        let fork = reopened
            .context_events()
            .iter()
            .find(|event| event["t"] == FORK)
            .unwrap();
        assert_eq!(fork["cleared_turns"], serde_json::json!([old.turn_id()]));
        let stored = state.store().unwrap();
        let stored = stored.load_all(&session.id.to_string()).unwrap();
        let written = stored
            .iter()
            .find(|record| record.payload.starts_with(r#"{"t":"fork""#))
            .unwrap();
        let written: Value = serde_json::from_str(&written.payload).unwrap();
        assert_eq!(
            written,
            serde_json::json!({
                "t": FORK,
                "seq": written["seq"].as_u64().unwrap(),
                "agent": root.id(),
                "target": null,
                "note_id": fork["note_id"],
                "note": fork["note"],
                "conversation": {"id": fork["conversation"]["id"]},
                "input_draft": FIRST,
                "cleared_turns": [old.turn_id()],
            })
        );
        let state = reopened.latest_state().unwrap();
        let scope = &state.scopes[&Some(root.id())];
        assert!(!scope.admitted.contains_key(&old.turn_id()));
        assert!(!scope.turn_inputs.contains_key(&old.turn_id()));
        assert!(scope.admitted.contains_key(&active.0));
        let replayed: AgentInput =
            serde_json::from_value(scope.turn_inputs[&active.0].clone()).unwrap();
        assert_eq!(replayed.message, active.1);

        finish.send(()).unwrap();
        late.wait().await;
        assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
        writer.close().await.unwrap();
    });
}

#[test_case(false; "log_ends_at_fork")]
#[test_case(true; "two_rewinds")]
fn durable_fork_restores_history_and_input(redo: bool) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let session = StoredSession::new(ModelId::new("test", "test"), "/");
        let state = StateDir::from_path(directory.path().to_path_buf());
        let writer = SessionWriter::open_session(&state, &session).unwrap();
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let journal = manager.journal();
        journal.bind_writer(writer.clone()).unwrap();
        journal.set_draft(MakimaId::generate(), None, Some(OLD_DRAFT.into()), None);
        journal.flush().await.unwrap();
        let root = manager
            .create_root(
                vec![Message::user(FIRST.into()), Message::user(SECOND.into())],
                None,
                Box::new(MockBackend::STRICT.with_turn(|mut history, ctx, input, _| {
                    Box::pin(async move {
                        history.push(Message::user(input.message)).await.unwrap();
                        BackendResult::EnteredRun(TurnOutcome::completed(
                            ctx.agent_id,
                            ctx.turn_id.unwrap(),
                            TokenUsage::default(),
                            1,
                            DoneReason::EndTurn,
                        ))
                    })
                })),
            )
            .await
            .unwrap();
        let actor = root.actor().unwrap();
        let mut compacted = actor.committed_history_snapshot();
        compacted.compacted = true;
        journal
            .commit(JournalCommit {
                histories: [(root.id(), compacted)].into(),
                ..Default::default()
            })
            .unwrap();
        let target = journal.snapshot().histories[&root.id()].ids[1];
        let RewindOutcome::Fork { mut history, .. } = root
            .begin_rewind()
            .unwrap()
            .commit(RewindTargetId::Message(target))
            .await
            .unwrap()
        else {
            panic!("expected fork");
        };
        if redo {
            actor
                .submit(
                    AgentInput::new(REPLACEMENT.into(), Vec::new()),
                    None,
                    String::new(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap()
                .wait()
                .await;
            actor.runtime_barrier().await.unwrap();
            let before = journal.snapshot();
            let replacement = &before.histories[&root.id()];
            assert_eq!(
                replacement.messages.last().unwrap().user_text(),
                Some(REPLACEMENT)
            );
            let RewindOutcome::Fork {
                history: second, ..
            } = root
                .begin_rewind()
                .unwrap()
                .commit(RewindTargetId::Message(*replacement.ids.last().unwrap()))
                .await
                .unwrap()
            else {
                panic!("expected fork");
            };
            assert_eq!(&second.ids[..history.ids.len()], history.ids.as_slice());
            history = second;
        }
        assert_eq!(actor.committed_history_snapshot().ids, history.ids);
        let stored = state
            .store()
            .unwrap()
            .load_all(&session.id.to_string())
            .unwrap();
        let last: Value = serde_json::from_str(&stored.last().unwrap().payload).unwrap();
        assert_eq!(last["t"], FORK);
        let reopened = StoredSession::load(session.id, &state).unwrap();
        assert_eq!(
            reopened.meta.input_draft.as_deref(),
            Some(if redo { REPLACEMENT } else { SECOND })
        );
        assert_eq!(
            journal.projection().draft(None).map(Draft::text),
            reopened.meta.input_draft.as_deref()
        );
        assert_eq!(
            journal
                .projection()
                .context_events()
                .entries(root.id())
                .unwrap(),
            reopened.context_events().entries(root.id()).unwrap()
        );
        assert!(manager.shutdown(HANG_GUARD).await.timed_out.is_empty());
        writer.append(Vec::new()).await.unwrap();
        writer.close().await.unwrap();
        let reopened = StoredSession::load(session.id, &state).unwrap();
        let restored = reopened.history_snapshot();
        assert_eq!(restored.messages, history.messages);
        assert_eq!(restored.ids, history.ids);
        assert_eq!(restored.conversation, history.conversation);
        assert!(!restored.compacted);
        let forks = reopened
            .context_events()
            .iter()
            .filter(|event| event["t"] == "fork")
            .count();
        assert_eq!(forks, if redo { 2 } else { 1 });
        assert_eq!(
            reopened.meta.input_draft.as_deref(),
            Some(if redo { REPLACEMENT } else { SECOND })
        );
    });
}

#[test_case(false; "root")]
#[test_case(true; "child")]
fn fork_note_lists_only_graph_descendants(rewind_child: bool) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(directory.path().to_path_buf());
        let session = StoredSession::new(ModelId::parse(TEST_MODEL).unwrap(), ".");
        let writer = SessionWriter::open_session(&state, &session).unwrap();
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let journal = manager.journal();
        journal.bind_writer(writer.clone()).unwrap();
        let root = manager
            .create_root(
                vec![Message::user(FIRST.into())],
                None,
                Box::new(MockBackend::STRICT),
            )
            .await
            .unwrap();
        let config = EffectiveAgentConfig::new(
            RunSettings {
                provider: Arc::new(NullProvider),
                model: Model::from_id(ModelId::parse(TEST_MODEL).unwrap()),
                fast: false,
                workflow: false,
                thinking: Default::default(),
            },
            AgentMode::Build,
        );
        let spawn = async |parent: &AgentRef, label: &str| {
            manager
                .spawn_child_trusted_with_config(
                    parent,
                    config.clone(),
                    AgentMetadata {
                        label: Some(label.into()),
                        ..Default::default()
                    },
                    vec![Message::user(FIRST.into())],
                    None,
                    |_| Ok::<_, String>(Box::new(MockBackend::STRICT)),
                )
                .await
                .unwrap()
        };
        let child = spawn(&root, CHILD).await;
        let sibling = spawn(&root, SIBLING).await;
        let grandchild = spawn(&child, GRANDCHILD).await;
        let retired = spawn(&grandchild, RETIRED).await;
        manager.retire_trusted(&retired).await.unwrap();

        let idle = grandchild.begin_rewind().unwrap();
        let actor = grandchild.actor().unwrap();
        let queued = actor
            .submit(
                AgentInput::new(OLD_QUEUE.into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let selected = if rewind_child { &child } else { &root };
        let mut expected = vec![
            format!("{}: {GRANDCHILD} ({RUNNING})", grandchild.id()),
            format!("{}: {RETIRED} ({DONE})", retired.id()),
        ];
        if !rewind_child {
            expected.extend([
                format!("{}: {CHILD} ({IDLE})", child.id()),
                format!("{}: {SIBLING} ({IDLE})", sibling.id()),
            ]);
        }
        for (agent, mut expected) in [(selected, expected), (&sibling, vec![NO_SUBAGENTS.into()])] {
            let target = journal.snapshot().histories[&agent.id()].ids[0];
            let RewindOutcome::Fork { history, .. } = agent
                .begin_rewind()
                .unwrap()
                .commit(RewindTargetId::Message(target))
                .await
                .unwrap()
            else {
                panic!("expected fork");
            };
            let note = history
                .messages
                .last()
                .unwrap()
                .first_text_content()
                .unwrap();
            let mut actual: Vec<_> = note
                .split_once(SUBAGENTS_HEADING)
                .unwrap()
                .1
                .lines()
                .collect();
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected);
            let reopened = StoredSession::load(session.id, &state).unwrap();
            assert!(matches!(
                reopened.context_events().entries(agent.id()).unwrap().as_slice(),
                [ContextEntry::Note { note: stored, .. }] if *stored == note
            ));
        }
        assert_eq!(actor.snapshot().queued, 1);
        actor.remove(queued.turn_id()).unwrap();
        drop(idle);
        manager.shutdown(HANG_GUARD).await;
        writer.close().await.unwrap();
    });
}

async fn fixture(
    parent: Option<ParentLink>,
) -> (AgentManagerHandle, crate::AgentRef, StoredSession) {
    let root_id = AgentId::generate();
    let mut session = StoredSession::new(ModelId::new("test", "test"), "/");
    session.set_parent(parent);
    session.bind_root_id(root_id).unwrap();
    let journal = Arc::new(
        SessionJournal::from_session(&session)
            .unwrap()
            .into_nonpersistent(),
    );
    session.push_message(Message::user(FIRST.into()));
    session.push_message(Message::observation(REPORT.into()));
    session.push_message(Message::user(SECOND.into()));
    let manager = AgentManagerHandle::new_with_journal(AgentLimits::default(), journal).unwrap();
    let root = manager
        .create_root_with_id_and_config(root_id, None, Vec::new(), None, |_| {
            Ok::<_, String>(Box::new(MockBackend::STRICT))
        })
        .await
        .unwrap();
    let mut history = session.history_snapshot();
    history.epoch = manager.journal().projection().histories[&root_id].epoch;
    manager
        .journal()
        .commit(JournalCommit {
            histories: [(root_id, history)].into(),
            ..Default::default()
        })
        .unwrap();
    (manager, root, session)
}

#[test]
fn drop_and_planning_write_nothing() {
    smol::block_on(async {
        let parent = ParentLink {
            session: MakimaId::generate(),
            message: None,
        };
        let (manager, root, _) = fixture(Some(parent.clone())).await;
        let before = manager.journal().snapshot();
        let events = manager.journal().context_events();
        let guard = root.begin_rewind().unwrap();
        assert_eq!(guard.targets().len(), 3);
        assert!(matches!(root.begin_rewind(), Err(RewindError::Busy)));
        drop(guard);
        assert_eq!(manager.journal().snapshot().revision, before.revision);
        assert_eq!(manager.journal().context_events(), events);
        let outcome = root
            .begin_rewind()
            .unwrap()
            .commit(RewindTargetId::PlanningSession)
            .await
            .unwrap();
        assert!(matches!(outcome, RewindOutcome::PlanningSession(link) if link == parent));
        assert_eq!(manager.journal().snapshot().revision, before.revision);
        root.actor().unwrap().close();
    });
}

/// The host writes such messages itself, after a cancel for example, and no
/// transcript shows them.
#[test]
fn synthetic_messages_are_no_targets() {
    smol::block_on(async {
        let (manager, root, _) = fixture(None).await;
        append(
            &manager,
            &root,
            vec![
                Message::synthetic(CANCEL_MARKER.into()),
                Message::user(REPLACEMENT.into()),
            ],
        );
        let guard = root.begin_rewind().unwrap();
        let prompts: Vec<_> = guard
            .targets()
            .iter()
            .map(|target| target.prompt.as_ref().and_then(Message::user_text))
            .collect();
        assert_eq!(prompts, [Some(FIRST), Some(SECOND), Some(REPLACEMENT)]);
        drop(guard);
        root.actor().unwrap().close();
    });
}

fn assistant(text: &str) -> Message {
    Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text { text: text.into() }],
        ..Default::default()
    }
}

fn root_history(manager: &AgentManagerHandle, root: &AgentRef) -> HistorySnapshot {
    manager.journal().projection().histories[&root.id()].clone()
}

fn commit_history(manager: &AgentManagerHandle, root: &AgentRef, history: HistorySnapshot) {
    let journal = manager.journal();
    journal
        .commit(JournalCommit {
            incarnations: vec![journal.incarnation(root.id())],
            histories: [(root.id(), history)].into(),
            managed_histories: [root.id()].into(),
            ..Default::default()
        })
        .unwrap();
}

fn append(manager: &AgentManagerHandle, root: &AgentRef, messages: Vec<Message>) -> Vec<MakimaId> {
    let mut history = root_history(manager, root);
    let ids: Vec<_> = messages.iter().map(|_| MakimaId::generate()).collect();
    Arc::make_mut(&mut history.messages).extend(messages);
    Arc::make_mut(&mut history.ids).extend(ids.iter().copied());
    commit_history(manager, root, history);
    ids
}

/// Installs a checkpoint followed by copies of {origins}, recording their
/// provenance when {provenance} is set, and returns the copies' ids.
fn compact(
    manager: &AgentManagerHandle,
    root: &AgentRef,
    origins: &[MakimaId],
    provenance: bool,
) -> Vec<MakimaId> {
    let mut history = root_history(manager, root);
    let mut messages = vec![
        Message::user(CHECKPOINT_QUESTION.into()),
        assistant(CHECKPOINT),
    ];
    messages.extend(origins.iter().map(|origin| {
        let index = history.ids.iter().position(|id| id == origin).unwrap();
        history.messages[index].clone()
    }));
    let ids: Vec<_> = messages.iter().map(|_| MakimaId::generate()).collect();
    let copies = ids[2..].to_vec();
    if provenance {
        history.retained = Arc::new(
            copies
                .iter()
                .zip(origins)
                .map(|(&id, &origin)| RetainedMessage { id, origin })
                .collect(),
        );
    }
    history.epoch = next_epoch();
    history.covered = history.ids.last().copied();
    history.messages = Arc::new(messages);
    history.ids = Arc::new(ids);
    history.compacted = true;
    commit_history(manager, root, history);
    copies
}

#[derive(Debug, Clone, Copy)]
enum Retained {
    /// The user asked the checkpoint's own opening question earlier.
    CheckpointOpener,
    /// Two identical prompts were carried over.
    RepeatedPrompts,
    /// An identical prompt was abandoned by a rewind after the kept one.
    AbandonedBranch,
    /// A record written before compactions kept provenance.
    Legacy,
    /// The second of two carried prompts was rewound, the first carried
    /// again, then the second redone: the first copy is active again.
    RedoAfterRecompaction,
}

/// A prompt a compaction carried over unanswered rewinds to its own copy
/// after the checkpoint, found by the recorded provenance and never by
/// content, so the checkpoint stays in the active branch.
#[test_case(Retained::CheckpointOpener ; "checkpoint_opener_keeps_its_own_target")]
#[test_case(Retained::RepeatedPrompts ; "repeated_prompts_keep_one_target_each")]
#[test_case(Retained::AbandonedBranch ; "abandoned_branch_prompt_stays_cut_off")]
#[test_case(Retained::Legacy ; "legacy_record_keeps_original_targets")]
#[test_case(Retained::RedoAfterRecompaction ; "redo_targets_the_active_copy")]
fn rewind_to_prompt_retained_by_compaction(case: Retained) {
    smol::block_on(async {
        let (manager, root, _) = fixture(None).await;
        let target = |id| RewindTargetId::Message(id);
        let find = |id: MakimaId| {
            let guard = root.begin_rewind().unwrap();
            let found = guard
                .targets()
                .iter()
                .find(|entry| entry.id == target(id))
                .map(|entry| entry.cut_off);
            drop(guard);
            found
        };
        let (selected, copies_before) = match case {
            Retained::CheckpointOpener => {
                let ids = append(
                    &manager,
                    &root,
                    vec![
                        assistant(REPORT),
                        Message::user(CHECKPOINT_QUESTION.into()),
                        assistant(REPORT),
                        Message::user(REPLACEMENT.into()),
                    ],
                );
                let copies = compact(&manager, &root, &ids[3..], true);
                assert_eq!(find(ids[1]), Some(true));
                (copies[0], 0)
            }
            Retained::RepeatedPrompts => {
                let ids = append(
                    &manager,
                    &root,
                    vec![
                        assistant(REPORT),
                        Message::user(REPLACEMENT.into()),
                        Message::user(REPLACEMENT.into()),
                    ],
                );
                let copies = compact(&manager, &root, &ids[1..], true);
                assert_eq!(find(copies[0]), Some(false));
                assert_eq!(find(copies[1]), Some(false));
                (copies[1], 1)
            }
            Retained::AbandonedBranch => {
                let ids = append(
                    &manager,
                    &root,
                    vec![
                        assistant(REPORT),
                        Message::user(REPLACEMENT.into()),
                        Message::user(REPLACEMENT.into()),
                    ],
                );
                root.begin_rewind()
                    .unwrap()
                    .commit(target(ids[2]))
                    .await
                    .unwrap();
                let tail = root_history(&manager, &root).ids[4..].to_vec();
                let copies = compact(&manager, &root, &tail, true);
                assert_eq!(find(ids[2]), Some(true));
                (copies[0], 0)
            }
            Retained::RedoAfterRecompaction => {
                let ids = append(
                    &manager,
                    &root,
                    vec![
                        assistant(REPORT),
                        Message::user(REPLACEMENT.into()),
                        Message::user(OLD_DRAFT.into()),
                    ],
                );
                let first = compact(&manager, &root, &ids[1..], true);
                root.begin_rewind()
                    .unwrap()
                    .commit(target(first[1]))
                    .await
                    .unwrap();
                let tail = root_history(&manager, &root).ids[2..].to_vec();
                let second = compact(&manager, &root, &tail, true);
                assert_eq!(find(second[0]), Some(false));
                root.begin_rewind()
                    .unwrap()
                    .commit(target(first[1]))
                    .await
                    .unwrap();
                assert_eq!(find(second[0]), None);
                assert_eq!(find(first[0]), Some(false));
                (first[0], 0)
            }
            Retained::Legacy => {
                let ids = append(
                    &manager,
                    &root,
                    vec![assistant(REPORT), Message::user(REPLACEMENT.into())],
                );
                let copies = compact(&manager, &root, &ids[1..], false);
                let events = manager.journal().context_events();
                let record = events.iter().rev().find(|event| event["t"] == "compaction");
                assert!(record.unwrap().get("retained").is_none());
                assert_eq!(find(copies[0]), None);
                assert_eq!(find(ids[1]), Some(true));
                root.actor().unwrap().close();
                return;
            }
        };
        let guard = root.begin_rewind().unwrap();
        let checkpoint_ids = root_history(&manager, &root).ids[..2].to_vec();
        assert!(
            guard
                .targets()
                .iter()
                .all(|entry| checkpoint_ids.iter().all(|id| entry.id != target(*id)))
        );
        let RewindOutcome::Fork { history, draft, .. } =
            guard.commit(target(selected)).await.unwrap()
        else {
            panic!("expected fork")
        };
        let texts: Vec<_> = history
            .messages
            .iter()
            .map(|message| message.first_text_content().unwrap())
            .collect();
        assert_eq!(texts[..2], [CHECKPOINT_QUESTION, CHECKPOINT]);
        assert_eq!(texts.len(), 2 + copies_before + 1);
        assert_eq!(draft, REPLACEMENT);
        root.actor().unwrap().close();
    });
}

#[test_case(0; "first_user_turn")]
#[test_case(2; "later_user_turn")]
fn fork_cuts_before_prompt_preserves_state_and_supports_redo(index: usize) {
    smol::block_on(async {
        let (manager, root, session) = fixture(None).await;
        let child = AgentId::generate();
        let turn = TurnId::generate();
        manager
            .journal()
            .commit(JournalCommit {
                histories: [(
                    child,
                    HistorySnapshot::new(vec![Message::user(REPORT.into())]),
                )]
                .into(),
                changes: vec![JournalChange {
                    agent: Some(root.id()),
                    generation: 0,
                    change: StateChange::Delivery {
                        id: (child, turn),
                        op: StoredDeliveryOp::Consumed,
                    },
                }],
                ..Default::default()
            })
            .unwrap();
        let before = manager.journal().snapshot();
        let selected = session.message_id(index).unwrap();
        let outcome = root
            .begin_rewind()
            .unwrap()
            .commit(RewindTargetId::Message(selected))
            .await
            .unwrap();
        let RewindOutcome::Fork { history, draft, .. } = outcome else {
            panic!("expected fork")
        };
        assert_eq!(draft, if index == 0 { FIRST } else { SECOND });
        assert_eq!(history.messages.len(), index + 1);
        assert!(
            history
                .messages
                .last()
                .unwrap()
                .first_text_content()
                .unwrap()
                .contains(REWIND_NOTE)
        );
        assert_ne!(
            history.conversation,
            session.history_snapshot().conversation
        );
        let after = manager.journal().snapshot();
        assert_eq!(before.state.to_vec(), after.state.to_vec());
        assert!(
            manager
                .journal()
                .pending_deliveries(root.id())
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            before.histories[&child].messages,
            after.histories[&child].messages
        );
        let guard = root.begin_rewind().unwrap();
        assert!(
            guard
                .targets()
                .iter()
                .any(|target| target.id == RewindTargetId::Message(selected) && target.cut_off)
        );
        let redo = guard
            .commit(RewindTargetId::Message(session.message_id(2).unwrap()))
            .await
            .unwrap();
        assert!(matches!(redo, RewindOutcome::Fork { draft, .. } if draft == SECOND));
        assert_eq!(
            manager.journal().snapshot().state.to_vec(),
            before.state.to_vec()
        );
        root.actor().unwrap().close();
    });
}

#[test]
fn queued_messages_wait_and_nonidle_rewind_fails() {
    smol::block_on(async {
        let (_, root, _) = fixture(None).await;
        let guard = root.begin_rewind().unwrap();
        let actor = root.actor().unwrap();
        let ticket = actor
            .submit(
                crate::AgentInput::new(FIRST.into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        actor.runtime_barrier().await.unwrap();
        assert!(ticket.peek().is_none());
        assert_eq!(actor.snapshot().queued, 1);
        assert!(matches!(root.begin_rewind(), Err(RewindError::Busy)));
        actor.close();
        drop(guard);
        ticket.wait().await;
    });
}
