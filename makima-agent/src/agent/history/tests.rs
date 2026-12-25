use makima_domain::id::TurnId;
use makima_providers::{ContentBlock, Message, Role, TokenUsage};
use makima_storage::session_state::StoredDeliveryOp;
use test_case::test_case;

use super::*;

const ANSWERED: &str = "answered";
const UNANSWERED: &str = "unanswered";
const CALLED_TOOL: &str = "question";
const ANSWERED_CALL: &str = "t1";
const PENDING_CALL: &str = "t2";

fn reply() -> Message {
    Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text {
            text: ANSWERED.into(),
        }],
        ..Default::default()
    }
}

/// A reply calling a tool once per id in {ids}.
fn calling(ids: &[&str]) -> Message {
    Message {
        role: Role::Assistant,
        content: ids
            .iter()
            .map(|id| ContentBlock::tool_use(*id, CALLED_TOOL, Value::Null))
            .collect(),
        ..Default::default()
    }
}

fn tool_result() -> Message {
    Message {
        role: Role::User,
        content: vec![ContentBlock::ToolResult {
            tool_use_id: ANSWERED_CALL.into(),
            content: ANSWERED.into(),
            is_error: false,
        }],
        ..Default::default()
    }
}

/// The unanswered tail runs from the first user input or observation
/// after the last reply to the end, notes in between included; tool
/// results answering the reply and notes before the input stay with it;
/// with no reply at all it starts at the first input or observation. A
/// reply with a call still unanswered is carried with all that follows.
#[test_case(vec![Message::user(ANSWERED.into()), reply(), Message::user(UNANSWERED.into()), Message::user(UNANSWERED.into())], 2 ; "inputs_after_the_last_reply")]
#[test_case(vec![reply(), tool_result(), Message::user(UNANSWERED.into())], 1 ; "tool_result_stays")]
#[test_case(vec![Message::user(ANSWERED.into()), calling(&[ANSWERED_CALL]), tool_result(), Message::user(UNANSWERED.into())], 1 ; "answered_call_stays")]
#[test_case(vec![Message::user(ANSWERED.into()), calling(&[ANSWERED_CALL]), Message::user(UNANSWERED.into())], 2 ; "pending_call_is_carried_with_its_reply")]
#[test_case(vec![Message::user(ANSWERED.into()), calling(&[ANSWERED_CALL, PENDING_CALL]), tool_result()], 2 ; "partly_answered_calls_are_carried")]
#[test_case(vec![reply(), Message::synthetic(ANSWERED.into()), Message::user(UNANSWERED.into())], 1 ; "note_before_the_input_stays")]
#[test_case(vec![reply(), Message::user(UNANSWERED.into()), Message::synthetic(UNANSWERED.into()), Message::user(UNANSWERED.into())], 3 ; "note_between_inputs_is_carried")]
#[test_case(vec![reply(), Message::user(UNANSWERED.into()), Message::observation(UNANSWERED.into())], 2 ; "observation_after_input_is_carried")]
#[test_case(vec![Message::user(ANSWERED.into()), reply()], 0 ; "answered_history_has_none")]
#[test_case(vec![Message::user(UNANSWERED.into()), Message::user(UNANSWERED.into())], 2 ; "no_reply_carries_every_input")]
#[test_case(vec![reply(), Message::observation(UNANSWERED.into()), Message::user(UNANSWERED.into())], 2 ; "observation_before_the_input_is_carried")]
#[test_case(vec![reply(), tool_result(), Message::observation(UNANSWERED.into())], 1 ; "observation_without_input_is_carried")]
#[test_case(vec![Message::synthetic(ANSWERED.into()), Message::observation(UNANSWERED.into()), Message::user(UNANSWERED.into())], 2 ; "no_reply_keeps_notes_before_input")]
fn unanswered_tail_runs_from_first_input_after_last_reply(
    messages: Vec<Message>,
    unanswered: usize,
) {
    let history = History::new(messages.clone());
    let (kept, tail, _) = split_unanswered_tail(history.snapshot().clone());
    assert_eq!(tail[..], messages[messages.len() - unanswered..]);
    assert_eq!(kept.messages[..], messages[..messages.len() - unanswered]);
    assert_eq!(kept.ids.len(), kept.messages.len());
}

const FIRST: &str = "first";
const SECOND: &str = "second";
const GO: &str = "go";

/// An answer counts only for the turn that gave it, also when that turn has
/// taken its input again after a restart.
#[test]
fn a_saved_answer_belongs_to_the_turn_that_gave_it() {
    let journal = Arc::new(SessionJournal::default());
    let agent = AgentId::generate();
    let mut history = History::new(Vec::new()).with_journal(agent, Arc::clone(&journal));
    let [answered, woken] = [TurnId::generate(), TurnId::generate()];

    history.append_turn_input(answered, vec![Message::user(GO.into())]);
    for message in [calling(&[ANSWERED_CALL]), tool_result()] {
        assert_eq!(history.saved_answer(answered), None);
        history.push(message);
    }
    history.mark_sent();
    assert_eq!(history.saved_answer(answered), None);
    history.push(reply());
    assert_eq!(history.saved_answer(answered).as_deref(), Some(ANSWERED));

    assert_eq!(history.saved_answer(woken), None);
    for turn in [woken, answered] {
        history.append_turn_input(turn, Vec::new());
    }
    assert_eq!(history.saved_answer(woken), None);
    assert_eq!(history.saved_answer(answered).as_deref(), Some(ANSWERED));
}

#[test]
fn history_ids_survive_restore_append_and_compaction() {
    let mut history = History::new(vec![Message::user(FIRST.into())]);
    let first = history.snapshot().ids[0];
    history = History::restored_snapshot(history.snapshot().clone());
    assert_eq!(history.snapshot().ids[0], first);
    history.push(Message::user(SECOND.into()));
    let second = history.snapshot().ids[1];
    assert_eq!(history.snapshot().ids[0], first);
    assert_ne!(first, second);
    history
        .replace_compacted(vec![Message::user(GO.into())])
        .unwrap();
    assert_eq!(history.snapshot().covered, Some(second));
    assert_eq!(history.snapshot().ids.len(), 1);
    assert_ne!(history.snapshot().ids[0], first);
    assert_ne!(history.snapshot().ids[0], second);
}

#[test]
fn truncate_and_cancelled_sanitation_preserve_retained_ids() {
    let mut history = History::new(vec![
        Message::user(FIRST.into()),
        Message::user(SECOND.into()),
        Message::user(GO.into()),
    ]);
    let original = history.snapshot().ids.clone();
    history.truncate(2);
    assert_eq!(history.snapshot().ids.as_slice(), &original[..2]);
    history.sanitize_cancelled(0);
    assert_eq!(&history.snapshot().ids[..2], &original[..2]);
    assert_eq!(history.snapshot().ids.len(), history.len());
    assert!(!original.contains(&history.snapshot().ids[2]));
}

#[test]
fn restored_sanitation_keeps_surviving_message_ids() {
    let orphan = Message {
        role: Role::User,
        content: vec![ContentBlock::ToolResult {
            tool_use_id: FIRST.into(),
            content: FIRST.into(),
            is_error: false,
        }],
        ..Default::default()
    };
    let snapshot = HistorySnapshot::new(vec![
        Message::user(FIRST.into()),
        orphan,
        Message::user(SECOND.into()),
    ]);
    let original = snapshot.ids.clone();
    let history = History::restored_snapshot(snapshot);
    assert_eq!(
        history.snapshot().ids.as_slice(),
        &[original[0], original[2]]
    );
}

#[test_case(true, false; "explicit_user_input_releases")]
#[test_case(false, false; "plugin_input_keeps_held")]
#[test_case(true, true; "observation_keeps_held")]
fn restored_deliveries_release_only_with_explicit_user_input(user: bool, observation: bool) {
    use crate::actor::{ChildDelivery, TurnProvenance, TurnResult};
    use crate::{TurnCancellationReason, TurnOutcome};
    use makima_domain::id::{MakimaId, TurnId};
    use makima_storage::session_state::StoredDelivery;

    let journal = Arc::new(SessionJournal::default());
    let parent = AgentId::generate();
    let child = AgentId::generate();
    let turn = TurnId::generate();
    let delivery = ChildDelivery {
        label: None,
        result: TurnResult {
            outcome: TurnOutcome::cancelled(
                child,
                turn,
                TokenUsage::default(),
                0,
                TurnCancellationReason::User,
            ),
            text: FIRST.into(),
            output: Vec::new(),
            provenance: TurnProvenance::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        },
    };
    let stored = StoredDelivery {
        label: None,
        result: delivery
            .result
            .to_stored(MakimaId::generate(), None)
            .unwrap(),
        preview_bytes: None,
        held: true,
    };
    let mut history = History::new(Vec::new())
        .with_journal(parent, Arc::clone(&journal))
        .with_user_input_check(Arc::new(move || user));
    journal
        .commit(JournalCommit {
            changes: vec![JournalChange {
                agent: Some(parent),
                generation: 0,
                change: StateChange::Delivery {
                    id: (child, turn),
                    op: StoredDeliveryOp::Queued(Box::new(stored)),
                },
            }],
            ..Default::default()
        })
        .unwrap();
    history.push(if observation {
        Message::observation(GO.into())
    } else {
        Message::user(GO.into())
    });
    let snapshot = journal.snapshot();
    let view = snapshot.fold().unwrap();
    let StoredDeliveryOp::Queued(delivery) = &view.scopes[&Some(parent)].deliveries[&(child, turn)]
    else {
        panic!("queued report must remain pending");
    };
    assert_eq!(delivery.held, !user || observation);
    if user && !observation {
        assert!(
            matches!(&snapshot.state.iter().next_back().unwrap().change, StateChange::Delivery { op: StoredDeliveryOp::Queued(delivery), .. } if !delivery.held)
        );
    }
}

#[test]
fn old_backend_cleanup_cannot_overwrite_replacement_history() {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        journal.set_incarnation(agent, 1);
        let mirror = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
        let old = History::new(vec![Message::user(FIRST.into())])
            .with_mirror(Arc::clone(&mirror))
            .with_journal(agent, Arc::clone(&journal));
        let (ready, blocked) = flume::bounded(1);
        let (release, wait) = flume::bounded(1);
        let cleanup = smol::spawn(async move {
            let mut history = old;
            ready.send(()).unwrap();
            wait.recv_async().await.unwrap();
            history.replace(vec![Message::user(GO.into())]);
            history.push(Message::user(GO.into()));
        });
        blocked.recv_async().await.unwrap();
        journal.set_incarnation(agent, 2);
        let mut replacement = History::new(vec![Message::user(SECOND.into())]);
        replacement = replacement
            .with_restored_mirror(Arc::clone(&mirror))
            .with_journal(agent, Arc::clone(&journal));
        let expected = replacement.snapshot().clone();
        release.send(()).unwrap();
        cleanup.await;
        let snapshot = journal.snapshot();
        assert_eq!(snapshot.histories[&agent].epoch, expected.epoch);
        assert!(Arc::ptr_eq(
            &snapshot.histories[&agent].messages,
            &expected.messages
        ));
        assert!(Arc::ptr_eq(&mirror.load().messages, &expected.messages));
        assert_eq!(mirror.load().messages[0].user_text(), Some(SECOND));
    });
}

#[test]
fn journal_captures_history_and_delivery_observation_together() {
    let journal = Arc::new(SessionJournal::default());
    let root = AgentId::generate();
    let child = AgentId::generate();
    let mut root_history = History::new(Vec::new()).with_journal(root, Arc::clone(&journal));
    let _child_history = History::new(Vec::new()).with_journal(child, Arc::clone(&journal));
    root_history.push(Message::user(FIRST.into()));
    let input_snapshot = journal.snapshot();
    let turn = TurnId::generate();
    root_history.push_with_changes(
        Message::observation(SECOND.into()),
        vec![JournalChange {
            agent: Some(root),
            generation: 0,
            change: StateChange::Delivery {
                id: (child, turn),
                op: StoredDeliveryOp::Consumed,
            },
        }],
    );
    let observed = journal.snapshot();
    assert_eq!(observed.revision, input_snapshot.revision + 1);
    assert_eq!(
        observed.state.iter().len(),
        input_snapshot.state.iter().len() + 1
    );
    assert_eq!(observed.histories[&root].messages.len(), 2);
    assert!(observed.managed_histories.contains(&root));
    assert_eq!(input_snapshot.histories[&root].messages.len(), 1);
    assert!(matches!(
        observed.state.iter().next_back().unwrap().change,
        StateChange::Delivery { .. }
    ));
}

#[test]
fn startup_history_installs_exact_actor_snapshot_in_journal() {
    let journal = Arc::new(SessionJournal::default());
    let agent = AgentId::generate();
    let stored = HistorySnapshot::new(vec![Message::user(FIRST.into())]);
    journal
        .commit(JournalCommit {
            histories: [(agent, stored)].into(),
            ..Default::default()
        })
        .unwrap();
    let mirror = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
    let mut history = History::new(Vec::new())
        .with_mirror(Arc::clone(&mirror))
        .with_journal(agent, Arc::clone(&journal));
    let initial = journal.snapshot();
    assert!(initial.histories[&agent].messages.is_empty());
    assert!(initial.managed_histories.contains(&agent));
    assert_eq!(initial.histories[&agent].epoch, mirror.load().epoch);
    assert_eq!(
        initial.histories[&agent].conversation,
        mirror.load().conversation
    );
    assert!(Arc::ptr_eq(
        &initial.histories[&agent].messages,
        &mirror.load().messages
    ));
    history.push(Message::user(SECOND.into()));
    let committed = journal.snapshot();
    assert!(committed.managed_histories.contains(&agent));
    assert_eq!(
        committed.histories[&agent].messages[0].user_text(),
        Some(SECOND)
    );
}

#[test]
fn compaction_metadata_survives_append_and_snapshot_restoration() {
    let mirror = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
    let mut history =
        History::new(vec![Message::user(FIRST.into())]).with_mirror(Arc::clone(&mirror));
    history.truncate(0);
    assert!(!mirror.load().compacted);
    history
        .replace_compacted(vec![Message::observation(SECOND.into())])
        .unwrap();
    history.push(Message::user(GO.into()));
    assert!(mirror.load().compacted);
    let restored = History::restored_snapshot((*mirror.load_full()).clone());
    assert!(restored.snapshot.compacted);
    assert_eq!(restored.len(), 2);
}

#[test]
fn rejected_compaction_preserves_history_mirror_and_conversation() {
    let journal = Arc::new(SessionJournal::default());
    let agent = AgentId::generate();
    let mirror = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
    let mut history = History::new(vec![Message::user(FIRST.into())])
        .with_mirror(Arc::clone(&mirror))
        .with_journal(agent, Arc::clone(&journal));
    history.mark_sent();
    let before = journal.snapshot();
    let snapshot = history.snapshot().clone();
    let conversation = history.conversation().clone();
    let incarnation = journal.incarnation(agent);
    journal.set_incarnation(agent, incarnation.reservation.wrapping_add(1));
    assert!(matches!(
        history.replace_compacted(vec![Message::observation(SECOND.into())]),
        Err(HistoryMutationError::Publication(JournalError::StaleIncarnation(id))) if id == agent
    ));
    assert_eq!(history.snapshot().epoch, snapshot.epoch);
    assert_eq!(history.snapshot().messages, snapshot.messages);
    assert_eq!(history.snapshot().compacted, snapshot.compacted);
    assert_eq!(history.conversation(), &conversation);
    assert_eq!(mirror.load().epoch, snapshot.epoch);
    assert_eq!(mirror.load().messages, snapshot.messages);
    assert_eq!(mirror.load().conversation.as_ref(), Some(&conversation));
    assert_eq!(journal.snapshot().revision, before.revision);
    assert_eq!(journal.snapshot().state, before.state);
    assert_eq!(
        journal.snapshot().histories[&agent].messages,
        snapshot.messages
    );
}

fn mirror_conversation(mirror: &SharedMessages) -> ConversationState {
    mirror.load().conversation.clone().unwrap()
}

#[test]
fn conversation_resumes_from_mirror_and_never_rolls_back() {
    const STORED: &str = "stored-conversation";
    let mut seed = HistorySnapshot::new(vec![Message::user(FIRST.into())]);
    seed.conversation = Some(ConversationState::new(STORED.into()));
    let mirror = Arc::new(ArcSwap::from_pointee(seed));
    let mut history =
        History::restored(vec![Message::user(FIRST.into())]).with_mirror(Arc::clone(&mirror));
    assert_eq!(history.conversation_id().as_ref(), STORED);
    assert_eq!(mirror_conversation(&mirror).id.as_ref(), STORED);

    let previous = history.snapshot().clone();
    history.mark_sent();
    let sent = history.conversation().clone();
    assert_eq!(mirror_conversation(&mirror), sent);
    let ended = history.continue_conversation(false).unwrap();
    assert_eq!(ended.as_ref(), STORED);
    let current = history.conversation().clone();
    assert_eq!(mirror_conversation(&mirror), current);

    history.replace_snapshot(previous);
    assert_eq!(history.conversation(), &current);
    assert_eq!(mirror_conversation(&mirror), current);
}

#[test]
fn fresh_history_publishes_its_minted_conversation() {
    let mirror = Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()));
    let history = History::new(Vec::new()).with_mirror(Arc::clone(&mirror));
    assert_eq!(&mirror_conversation(&mirror), history.conversation());
}

fn sent_history(sent: usize, total: usize) -> History {
    let messages = (0..total).map(|i| Message::user(i.to_string())).collect();
    let mut history = History::new(messages);
    history.truncate(sent);
    history.mark_sent();
    for i in sent..total {
        history.push(Message::user(i.to_string()));
    }
    history
}

#[test_case(3, 5, 5, 3, true ; "cancel_keeps_the_sent_request")]
#[test_case(4, 4, 2, 2, false ; "rewind_keeps_its_cut")]
fn continue_conversation_links_to_the_last_request(
    sent: usize,
    total: usize,
    kept: usize,
    shared: usize,
    cancelled: bool,
) {
    let mut history = sent_history(sent, total);
    history.truncate(kept);
    let ended = history.continue_conversation(cancelled).unwrap();
    assert_eq!(
        history.conversation().previous,
        Some(ConversationLink {
            id: ended,
            relation: ConversationRelation::Continues,
            shared,
            cancelled,
        })
    );
    assert_eq!(history.conversation().sent, None);
}

#[test]
fn a_conversation_that_never_sent_passes_its_link_on() {
    let mut history = sent_history(3, 3);
    let first = history.continue_conversation(true).unwrap();
    history.truncate(1);
    assert_eq!(history.continue_conversation(false), None);
    assert_eq!(
        history.conversation().previous,
        Some(ConversationLink {
            id: first,
            relation: ConversationRelation::Continues,
            shared: 1,
            cancelled: true,
        })
    );
    assert_eq!(
        history.branch(history.len()).map(|link| link.relation),
        Some(ConversationRelation::Branches)
    );
}

#[test]
fn rotating_an_undelivered_conversation_ends_nothing() {
    let mut history = History::new(vec![Message::user(FIRST.into())]);
    assert_eq!(history.restart_conversation(), None);
    assert_eq!(
        history
            .replace_compacted(vec![Message::user(SECOND.into())])
            .unwrap(),
        None
    );
    history.mark_sent();
    let delivered = Arc::clone(history.conversation_id());
    assert_eq!(history.restart_conversation(), Some(delivered));
    history.mark_sent();
    let compacted = Arc::clone(history.conversation_id());
    assert_eq!(
        history
            .replace_compacted(vec![Message::user(SECOND.into())])
            .unwrap(),
        Some(compacted)
    );
}

#[test]
fn restart_drops_the_link() {
    let mut history = sent_history(2, 2);
    history.continue_conversation(false);
    history.restart_conversation();
    assert_eq!(history.conversation().previous, None);
}

#[track_caller]
fn assert_ends_with_cancel_marker(history: &History) {
    let last = history.as_slice().last().unwrap();
    assert!(matches!(last.role, Role::User));
    assert!(matches!(&last.content[0], ContentBlock::Text { text } if text == CANCEL_MARKER));
}

fn make_tool_use_msg(ids: &[&str]) -> Message {
    Message {
        role: Role::Assistant,
        content: ids
            .iter()
            .map(|id| ContentBlock::tool_use(*id, "read", serde_json::json!({})))
            .collect(),
        ..Default::default()
    }
}

fn make_tool_result_msg(ids: &[&str]) -> Message {
    Message {
        role: Role::User,
        content: ids
            .iter()
            .map(|id| ContentBlock::ToolResult {
                tool_use_id: id.to_string(),
                content: "ok".into(),
                is_error: false,
            })
            .collect(),
        display_text: Some(String::new()),
        ..Default::default()
    }
}

fn make_mirror() -> SharedMessages {
    Arc::new(ArcSwap::from_pointee(HistorySnapshot::default()))
}

#[track_caller]
fn extract_error_ids(msg: &Message) -> Vec<&str> {
    msg.content
        .iter()
        .filter_map(|b| match b {
            ContentBlock::ToolResult {
                tool_use_id,
                is_error: true,
                ..
            } => Some(tool_use_id.as_str()),
            _ => None,
        })
        .collect()
}

#[test_case(
    vec![Message::user("old".into())],
    1,
    1,
    false
    ; "no_new_messages_is_noop"
)]
#[test_case(
    vec![Message::user("hello".into())],
    0,
    2,
    true
    ; "user_only_appends_marker"
)]
#[test_case(
    vec![
        Message::user("hello".into()),
        Message { role: Role::Assistant, content: vec![ContentBlock::Text { text: "hi".into() }], ..Default::default() },
    ],
    0,
    3,
    true
    ; "complete_turn_appends_marker"
)]
fn sanitize_cancelled_history_cases(
    messages: Vec<Message>,
    rollback_len: usize,
    expected_len: usize,
    expect_cancel_marker: bool,
) {
    let mut history = History::new(messages);
    sanitize_cancelled_history(&mut history, rollback_len);
    assert_eq!(history.len(), expected_len);
    if expect_cancel_marker {
        assert_ends_with_cancel_marker(&history);
    }
}

#[test]
fn sanitize_dangling_tool_use_adds_error_results() {
    let mut history = History::new(vec![
        Message::user("hello".into()),
        make_tool_use_msg(&["t1", "t2"]),
    ]);
    sanitize_cancelled_history(&mut history, 0);

    assert_eq!(extract_error_ids(&history.as_slice()[2]), ["t1", "t2"]);
    assert_ends_with_cancel_marker(&history);
}

#[test]
fn mirror_is_verbatim_and_epoch_tracks_appends() {
    let mirror = make_mirror();
    let mut history = History::new(Vec::new()).with_mirror(Arc::clone(&mirror));
    let append_epoch = mirror.load().epoch;

    for i in 0..10 {
        history.push(Message::user(format!("msg-{i}")));
        assert_eq!(mirror.load().messages.len(), i + 1);
        assert_eq!(mirror.load().epoch, append_epoch, "push is an append");
    }

    history.truncate(3);
    assert_eq!(mirror.load().messages.len(), 3);
    assert_ne!(
        mirror.load().epoch,
        append_epoch,
        "truncate is not an append"
    );

    history.push(make_tool_use_msg(&["t_final"]));
    assert_eq!(history.len(), 4);
    assert_eq!(
        mirror.load().messages.len(),
        4,
        "dangling tool_use is mirrored verbatim"
    );
}

#[test]
fn close_dangling_tool_uses_appends_error_results() {
    let mut messages = vec![Message::user("go".into()), make_tool_use_msg(&["t1", "t2"])];
    close_dangling_tool_calls(&mut messages, UNAVAILABLE_RESULT);

    assert_eq!(messages.len(), 3);
    let closing = &messages[2];
    assert!(matches!(closing.role, Role::User));
    assert_eq!(extract_error_ids(closing), ["t1", "t2"]);
    assert_eq!(closing.display_text.as_deref(), Some(""));
}

#[test]
fn interrupted_resumed_calls_close_only_missing_results() {
    let mut history = History::new(vec![
        make_tool_use_msg(&["t1", "t2"]),
        make_tool_result_msg(&["t1"]),
        Message::user("queued while restarting".into()),
    ]);
    let rollback_len = history.len();
    sanitize_cancelled_history(&mut history, rollback_len);
    assert_eq!(history.len(), rollback_len + 2);
    let results = &history.as_slice()[rollback_len];
    assert_eq!(extract_error_ids(results), ["t2"]);
    assert!(
        matches!(&results.content[0], ContentBlock::ToolResult { content, .. }
        if content == USER_TOOL_INTERRUPTION)
    );
    assert!(pending_tool_calls(history.as_slice()).is_empty());
}

#[test]
fn close_dangling_is_noop_when_tool_result_already_present() {
    let mut messages = vec![
        Message::user("go".into()),
        make_tool_use_msg(&["t1"]),
        make_tool_result_msg(&["t1"]),
    ];
    close_dangling_tool_calls(&mut messages, UNAVAILABLE_RESULT);
    assert_eq!(messages.len(), 3, "no extra closing after real result");
}

#[test]
fn into_vec_returns_inner_messages() {
    let mirror = make_mirror();
    let history = History::new(vec![Message::user("go".into()), make_tool_use_msg(&["t1"])])
        .with_mirror(Arc::clone(&mirror));

    assert_eq!(mirror.load().messages.len(), 2);
    assert_eq!(history.into_vec().len(), 2);
}

/// Cancelling closes the open tool calls and marks the turn, all onto the
/// end of the list, so the log can keep appending instead of rewriting.
#[test]
fn sanitize_cancelled_history_appends_onto_the_mirror() {
    let mirror = make_mirror();
    let mut history = History::new(vec![Message::user(GO.into()), make_tool_use_msg(&["t1"])])
        .with_mirror(Arc::clone(&mirror));
    let epoch = mirror.load().epoch;

    sanitize_cancelled_history(&mut history, 0);

    let snap = mirror.load();
    assert_eq!(snap.epoch, epoch, "cancel cleanup is a pure append");
    assert_eq!(snap.messages.len(), history.len(), "mirror is verbatim");
    assert_eq!(extract_error_ids(&snap.messages[2]), ["t1"]);
    assert!(snap.messages[2].content.iter().any(|b| matches!(
        b,
        ContentBlock::ToolResult { content, .. } if content == USER_TOOL_INTERRUPTION
    )));
    assert!(matches!(
        &snap.messages[3].content[0],
        ContentBlock::Text { text } if text == CANCEL_MARKER
    ));
}

fn text_msg(role: Role, text: &str) -> Message {
    Message {
        role,
        content: vec![ContentBlock::Text { text: text.into() }],
        ..Default::default()
    }
}

#[test_case(
    vec![make_tool_result_msg(&["t1"])],
    0
    ; "orphan_at_start_removed"
)]
#[test_case(
    vec![
        Message::user("go".into()),
        text_msg(Role::Assistant, "done"),
        make_tool_result_msg(&["orphan1", "orphan2"]),
    ],
    2
    ; "orphans_after_non_tool_assistant_removed"
)]
#[test_case(
    vec![
        Message::user("go".into()),
        make_tool_use_msg(&["t1", "t2"]),
        make_tool_result_msg(&["t1", "t2"]),
    ],
    3
    ; "valid_pairing_preserved"
)]
#[test_case(
    vec![Message::user("go".into()), make_tool_use_msg(&["t1"])],
    3
    ; "dangling_tool_use_closed_with_synthetic_result"
)]
fn sanitize_restored_cases(messages: Vec<Message>, expected_len: usize) {
    let history = History::restored(messages);
    assert_eq!(history.len(), expected_len);
}

#[test]
fn sanitize_restored_drops_image_when_all_results_orphaned() {
    let image_block = ContentBlock::Image {
        source: makima_providers::ImageSource::new(
            makima_providers::ImageMediaType::Png,
            std::sync::Arc::from("aGVsbG8="),
        ),
    };
    let mut orphaned = make_tool_result_msg(&["orphan"]);
    orphaned.content.push(image_block.clone());
    let history = History::restored(vec![Message::user("go".into()), orphaned]);
    assert_eq!(history.len(), 1);

    // Chat-pasted image (no tool results) is untouched.
    let history = History::restored(vec![Message {
        role: Role::User,
        content: vec![image_block],
        ..Default::default()
    }]);
    assert_eq!(history.len(), 1);
    assert!(matches!(
        history.as_slice()[0].content[0],
        ContentBlock::Image { .. }
    ));
}

#[test]
fn sanitize_restored_keeps_image_when_any_result_survives() {
    let mut msg = make_tool_result_msg(&["t1", "orphan"]);
    msg.content.push(ContentBlock::Image {
        source: makima_providers::ImageSource::new(
            makima_providers::ImageMediaType::Png,
            std::sync::Arc::from("aGVsbG8="),
        ),
    });
    let history = History::restored(vec![
        Message::user("go".into()),
        make_tool_use_msg(&["t1"]),
        msg,
    ]);
    let content = &history.as_slice()[2].content;
    assert_eq!(content.len(), 2);
    assert!(matches!(
        &content[0],
        ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == "t1"
    ));
    assert!(matches!(content[1], ContentBlock::Image { .. }));
}

#[test]
fn remove_orphaned_tool_results_reports_content_change() {
    let mut result = make_tool_result_msg(&["orphan"]);
    result.content.push(ContentBlock::Text {
        text: "keep me".into(),
    });
    let mut messages = vec![result];

    assert!(remove_orphaned_tool_results(&mut messages));
    assert_eq!(messages.len(), 1);
    assert!(matches!(
        &messages[0].content[..],
        [ContentBlock::Text { text }] if text == "keep me"
    ));
    assert!(!remove_orphaned_tool_results(&mut messages));
}

#[test_case(false; "completed_batch_is_unchanged")]
#[test_case(true; "partial_batch_keeps_real_results")]
fn sanitize_restored_split_results(partial: bool) {
    let mut calls = vec![FIRST, SECOND];
    if partial {
        calls.push(GO);
    }
    let mut messages = vec![
        make_tool_use_msg(&calls),
        make_tool_result_msg(&[FIRST]),
        make_tool_result_msg(&[SECOND]),
    ];
    let history = History::restored(messages.clone());
    if partial {
        let mut missing = make_tool_result_msg(&[]);
        missing.content.push(ContentBlock::ToolResult {
            tool_use_id: GO.into(),
            content: UNAVAILABLE_RESULT.into(),
            is_error: true,
        });
        messages.push(missing);
    }
    assert_eq!(history.as_slice(), messages.as_slice());
}

#[test]
fn sanitize_restored_partial_orphan_keeps_matched_ids() {
    let history = History::restored(vec![
        Message::user("go".into()),
        make_tool_use_msg(&["t1"]),
        make_tool_result_msg(&["t1", "t2"]),
    ]);
    let results: Vec<&str> = history.as_slice()[2]
        .content
        .iter()
        .filter_map(|b| match b {
            ContentBlock::ToolResult { tool_use_id, .. } => Some(tool_use_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(results, ["t1"]);
}

#[test_case(
    vec![Message::user("go".into())],
    0
    ; "no_tool_results"
)]
#[test_case(
    vec![
        Message::user("go".into()),
        make_tool_result_msg(&["t1"]),
    ],
    1
    ; "recent_tool_result"
)]
#[test_case(
    vec![
        Message::user("old1".into()),
        Message::user("old2".into()),
        Message::user("old3".into()),
        Message::user("old4".into()),
        Message::user("old5".into()),
        make_tool_result_msg(&["t1"]),
    ],
    1
    ; "at_depth_boundary"
)]
#[test_case(
    vec![
        make_tool_result_msg(&["t1"]),
        Message::empty_marker(),
        Message::synthetic("nudge".into()),
        Message::empty_marker(),
        Message::synthetic("nudge".into()),
        Message::empty_marker(),
        Message::synthetic("continue".into()),
    ],
    1
    ; "padding_does_not_hide_tool_results"
)]
fn has_recent_tool_results(messages: Vec<Message>, depth: usize) {
    let history = History::new(messages);
    let result = if depth == 0 {
        history.has_recent_tool_results(0)
    } else {
        history.has_recent_tool_results(depth)
    };
    assert_eq!(result, depth > 0);
}

#[test_case(vec![], 0 ; "empty_history")]
#[test_case(
    vec![
        make_tool_result_msg(&["t1"]),
        Message::empty_marker(),
        Message::synthetic("nudge".into()),
        Message::empty_marker(),
        Message::synthetic("nudge".into()),
        Message::empty_marker(),
    ],
    3
    ; "counts_markers_in_padding_tail"
)]
#[test_case(
    vec![
        Message::empty_marker(),
        Message::synthetic("nudge".into()),
        Message::user("continue".into()),
    ],
    0
    ; "user_message_resets_streak"
)]
#[test_case(
    vec![
        Message::empty_marker(),
        Message::synthetic("nudge".into()),
        Message::user(EMPTY_RESPONSE_MARKER.into()),
    ],
    0
    ; "user_typing_the_marker_text_resets_streak"
)]
fn recent_nudges(messages: Vec<Message>, expected: u32) {
    assert_eq!(History::new(messages).recent_nudges(), expected);
}

/// The writer thread serializes a snapshot while the user keeps typing, so
/// a published snapshot must never move under it.
#[test]
fn published_snapshot_is_frozen_against_later_mutations() {
    let mirror = make_mirror();
    let mut history =
        History::new(vec![Message::user(FIRST.into())]).with_mirror(Arc::clone(&mirror));

    let after_new = mirror.load_full();
    history.push(Message::user(SECOND.into()));
    assert_eq!(after_new.messages.len(), 1);
    assert_eq!(after_new.messages[0].user_text(), Some(FIRST));
    assert!(!Arc::ptr_eq(&after_new.messages, &mirror.load().messages));

    let after_push = mirror.load_full();
    history.truncate(1);
    assert_eq!(after_push.messages.len(), 2);
    assert_eq!(after_push.messages[1].user_text(), Some(SECOND));
    assert!(!Arc::ptr_eq(&after_push.messages, &mirror.load().messages));
}

/// When a new run binds the mirror, the old run's messages must be gone
/// right away, not only once the new run pushes something.
#[test]
fn with_mirror_overwrites_previous_run_snapshot_immediately() {
    let mirror = make_mirror();
    let run1 = History::new(vec![Message::user(FIRST.into())]).with_mirror(Arc::clone(&mirror));
    let run1_epoch = mirror.load().epoch;
    drop(run1);

    let _run2 = History::new(vec![Message::user(SECOND.into()), Message::user(GO.into())])
        .with_mirror(Arc::clone(&mirror));

    let snap = mirror.load();
    assert_eq!(snap.messages.len(), 2);
    assert_eq!(snap.messages[0].user_text(), Some(SECOND));
    assert_ne!(snap.epoch, run1_epoch, "run 2 is not an append onto run 1");
}

#[test]
fn restored_mints_fresh_epoch_and_mirrors_sanitized_messages() {
    let mirror = make_mirror();
    let seed_epoch = mirror.load().epoch;

    let history = History::restored(vec![
        Message::user(GO.into()),
        make_tool_use_msg(&["t1"]),
        make_tool_result_msg(&["orphan"]),
    ])
    .with_mirror(Arc::clone(&mirror));

    let snap = mirror.load();
    assert_ne!(snap.epoch, seed_epoch);
    assert!(
        Arc::ptr_eq(&snap.messages, &history.snapshot.messages),
        "mirror shares the sanitized buffer verbatim"
    );
    assert_eq!(snap.messages.len(), 3);
    assert_eq!(extract_error_ids(&snap.messages[2]), ["t1"]);
}

#[test]
fn sanitize_cancelled_history_noop_publishes_nothing() {
    let mirror = make_mirror();
    let mut history = History::new(vec![Message::user(GO.into())]).with_mirror(Arc::clone(&mirror));
    let before = mirror.load_full();
    let rollback_len = history.len();

    sanitize_cancelled_history(&mut history, rollback_len);

    let after = mirror.load_full();
    assert_eq!(before.epoch, after.epoch);
    assert!(Arc::ptr_eq(&before.messages, &after.messages));
}

/// Compaction can swap the whole list for one of the same length, which a
/// length-only check would miss and quietly corrupt the log.
#[test]
fn replace_mints_new_epoch_even_when_length_is_unchanged() {
    let mirror = make_mirror();
    let mut history =
        History::new(vec![Message::user(FIRST.into())]).with_mirror(Arc::clone(&mirror));
    let epoch = mirror.load().epoch;

    history.replace(vec![Message::user(SECOND.into())]);

    let snap = mirror.load();
    assert_ne!(snap.epoch, epoch);
    assert_eq!(snap.messages.len(), 1);
    assert_eq!(snap.messages[0].user_text(), Some(SECOND));
}
