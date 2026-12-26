use super::{
    Draft, JournalChange, JournalCommit, JournalError, JournalMessage, MOST_GIVEN_IMAGES,
    SessionJournal, SessionJournalSnapshot, restored_preview_bytes,
};
use crate::actor::{
    ChildDelivery, DeliveryRejection, MAX_PENDING_DELIVERIES, TurnProvenance, TurnResult,
};
use crate::session::writer::{Record, SessionWriter, StoredSession};
use crate::test_util::stored_records;
use crate::tools::offload::OffloadStore;
use crate::{HistorySnapshot, Post, ToolOutput, TurnCancellationReason, TurnOutcome};
use makima_domain::ModelId;
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_providers::{Message, TokenUsage};
use makima_storage::StateDir;
use makima_storage::calls::{CallEnd, CallOp, CallStart};
use makima_storage::plans::PLAN_STATE_KEY;
use makima_storage::session_state::{
    MAX_INLINE_TURN_RESULT_BYTES, ParentLink, StateChange, StoredAgentConfig, StoredDelivery,
    StoredDeliveryOp, StoredModeSnapshot, StoredOptions, StoredPayload, StoredTurnOrigin,
};
use makima_storage::sessions::{DEFAULT_TITLE, Session};
use makima_storage::test_util::test_record;
use serde_json::json;
use std::mem;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use futures_lite::future::poll_once;
use test_case::test_case;

use async_lock::RwLockReadGuardArc;
use std::time::Duration;

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const HANG_GUARD: Duration = Duration::from_secs(30);
const CHILD_POST: &str = "child update";
const SHORT_SESSION: usize = 100;
const LONG_SESSION: usize = 5_000;
/// The most events one node of the list holds, so the most an append copies.
const EVENTS_PER_NODE: usize = 64;
/// The log and the list of its agent each point to an event.
const LISTS_PER_EVENT: usize = 2;

#[test_case(false; "retained_draft")]
#[test_case(true; "cleared_draft")]
fn live_projection_matches_log_replay(clear_draft: bool) {
    const MODEL: &str = "test/changed";
    const CWD: &str = "/changed";
    const OUTPUT: &str = "tool_result";
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let root = AgentId::generate();
        let mut stored = StoredSession::new(ModelId::new("test", "seed"), "/seed");
        stored.bind_root_id(root).unwrap();
        stored.set_parent(Some(ParentLink {
            session: MakimaId::generate(),
            message: None,
        }));
        let writer = SessionWriter::open_session(&storage, &stored).unwrap();
        let journal = SessionJournal::from_session(&stored).unwrap();
        journal.bind_writer(writer).unwrap();
        let before = journal.projection();
        journal.set_draft(MakimaId::generate(), None, Some(FIRST.into()), None);
        let typed = journal.projection();
        assert!(before.draft(None).is_none());
        journal.set_draft(MakimaId::generate(), None, Some(FIRST.into()), None);
        assert!(Arc::ptr_eq(&typed, &journal.projection()));
        let mut history = before.root_history().unwrap().clone();
        history.messages = Arc::new(vec![Message::user(SECOND.into())]);
        history.ids = Arc::new(vec![MakimaId::generate()]);
        let preamble = MakimaId::generate();
        journal
            .commit(JournalCommit {
                histories: [(root, history)].into(),
                changes: [
                    StateChange::Config(StoredAgentConfig {
                        cwd: CWD.into(),
                        model: ModelId::parse(MODEL).unwrap(),
                        thinking: None,
                        fast: false,
                        workflow: false,
                        compaction: None,
                        mode: StoredModeSnapshot {
                            id: "build".into(),
                            label: "Build".into(),
                            system_prompt: None,
                            restrict_write_to: None,
                            tools: None,
                        },
                        options: StoredOptions::default(),
                    }),
                    StateChange::InputHold {
                        held: true,
                        every_origin: false,
                    },
                    StateChange::Preamble {
                        id: preamble,
                        message: OUTPUT.into(),
                    },
                ]
                .into_iter()
                .map(|change| JournalChange {
                    agent: Some(root),
                    generation: 1,
                    change,
                })
                .collect(),
                ..Default::default()
            })
            .unwrap();
        journal.set_title(SECOND.into());
        journal.record_usage(
            &ModelId::parse(MODEL).unwrap(),
            TokenUsage {
                input: 2,
                ..Default::default()
            },
            Some(0.5),
        );
        journal.record_call(OUTPUT, CallOp::Opened(CallStart::default()));
        let output = ToolOutput::TodoList(Vec::new());
        journal.record_call(OUTPUT, CallOp::Ended(CallEnd::of(output)));
        journal.record_post(
            root,
            Post {
                text: CHILD_POST.into(),
                level: Default::default(),
                agent: None,
            },
        );
        if clear_draft {
            journal.set_draft(MakimaId::generate(), None, None, None);
        }
        let live = journal.projection();
        let draft = if clear_draft { None } else { Some(FIRST) };
        assert_eq!(live.draft(None).map(Draft::text), draft);
        journal.flush().await.unwrap();
        let loaded = StoredSession::load(stored.id, &storage).unwrap();
        let replayed = SessionJournal::from_session(&loaded).unwrap().projection();
        assert_eq!(live.id, replayed.id);
        assert_eq!(live.parent(), replayed.parent());
        assert_eq!(live.root_agent_id(), replayed.root_agent_id());
        assert_eq!(live.title(), replayed.title());
        assert_eq!(live.cwd(), CWD);
        assert_eq!(live.cwd(), replayed.cwd());
        assert_eq!(live.model(), Some(&ModelId::parse(MODEL).unwrap()));
        assert_eq!(live.model(), replayed.model());
        let view = live.fold().unwrap();
        assert!(view.scopes[&Some(root)].input_held);
        assert_eq!(
            view.scopes[&Some(root)].preambles.as_slice(),
            &[(preamble, OUTPUT.into())]
        );
        assert_eq!(view, replayed.fold().unwrap());
        assert_eq!(
            live.context_events().entries(root).unwrap(),
            replayed.context_events().entries(root).unwrap()
        );
        assert_eq!(
            live.root_history().unwrap().ids,
            replayed.root_history().unwrap().ids
        );
        assert_eq!(
            live.root_history().unwrap().messages,
            replayed.root_history().unwrap().messages
        );
        assert_eq!(live.draft(None), replayed.draft(None));
        assert_eq!(live.usage(), replayed.usage());
        assert_eq!(live.posts, replayed.posts);
        assert_eq!(format!("{:?}", live.calls), format!("{:?}", replayed.calls));
    });
}

/// What a session can hold.
#[derive(Clone, Copy)]
enum Holding {
    Nothing,
    Draft,
    QueuedPrompt,
    PlanSlot,
    ClearedPluginState,
    PluginState,
    CommandOutput,
    Post,
    ChildAgent,
    Message,
}

#[test_case(Holding::Nothing, false; "nothing")]
#[test_case(Holding::Draft, false; "draft")]
#[test_case(Holding::QueuedPrompt, true; "queued_prompt")]
#[test_case(Holding::PlanSlot, false; "plan_slot")]
#[test_case(Holding::ClearedPluginState, false; "cleared_plugin_state")]
#[test_case(Holding::PluginState, true; "plugin_state")]
#[test_case(Holding::CommandOutput, true; "command_output")]
#[test_case(Holding::Post, true; "post")]
#[test_case(Holding::ChildAgent, true; "child_agent")]
#[test_case(Holding::Message, true; "message")]
fn content_is_what_cannot_be_entered_again(holding: Holding, expected: bool) {
    let mut session = StoredSession::new(ModelId::new("test", "test"), "/test");
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    let journal = SessionJournal::from_session(&session).unwrap();
    let mut commit = JournalCommit::default();
    let state = |change| JournalChange {
        agent: Some(root),
        generation: 0,
        change,
    };
    let plugin = |key: &str, value| {
        state(StateChange::Plugin {
            key: key.into(),
            version: 1,
            value,
        })
    };
    match holding {
        Holding::Nothing => {}
        Holding::Draft => journal.set_draft(MakimaId::generate(), None, Some(FIRST.into()), None),
        Holding::QueuedPrompt => commit.changes.push(admitted(root)),
        Holding::PlanSlot => commit.changes.push(plugin(PLAN_STATE_KEY, Some(json!({})))),
        Holding::ClearedPluginState => {
            commit.changes.push(plugin(SLOT, Some(json!(FIRST))));
            journal.commit(mem::take(&mut commit)).unwrap();
            commit.changes.push(plugin(SLOT, None));
        }
        Holding::PluginState => commit.changes.push(plugin(SLOT, Some(json!(FIRST)))),
        Holding::CommandOutput => commit.changes.push(state(StateChange::Preamble {
            id: MakimaId::generate(),
            message: FIRST.into(),
        })),
        Holding::Post => journal.record_post(
            root,
            Post {
                text: FIRST.into(),
                level: Default::default(),
                agent: None,
            },
        ),
        Holding::ChildAgent => commit
            .agents
            .push(test_record(AgentId::generate(), Some(root))),
        Holding::Message => {
            let history = HistorySnapshot::new(vec![Message::user(FIRST.into())]);
            commit.histories.insert(root, history);
        }
    }
    journal.commit(commit).unwrap();
    assert_eq!(journal.projection().has_content(), expected);
}

/// A spawned child goes straight to the writer, past the journal's own queue.
#[test]
fn held_records_are_saved_before_a_child_agent() {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let mut session = StoredSession::new(ModelId::new("test", "test"), "/test");
        let root = AgentId::generate();
        let child = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let journal = SessionJournal::from_session(&session).unwrap();
        journal.hold(Vec::new());
        journal.bind_writer(writer.clone()).unwrap();
        journal.set_draft(MakimaId::generate(), None, Some(FIRST.into()), None);
        assert_eq!(writer.status().unsaved_records, 0);
        let (revision, saved) = journal
            .begin_agent_revision(JournalCommit {
                agents: vec![test_record(child, Some(root))],
                ..Default::default()
            })
            .unwrap()
            .unwrap();
        journal
            .finish_agent_revision(revision, saved.await)
            .unwrap();
        let kinds: Vec<_> = stored_records(&*storage.store().unwrap(), &session, 0)
            .iter()
            .map(|record| record["t"].clone())
            .collect();
        assert!(
            kinds.ends_with(&[json!("draft"), json!("agent")]),
            "{kinds:?}"
        );
        writer.close().await.unwrap();
    });
}

/// `/reload` and an ACP load open an unsaved session again from this copy. An
/// agent that is not in the journal is no content, but its chat has a draft.
#[test_case(false; "typed_since_the_session_opened")]
#[test_case(true; "from_before_it_opened")]
fn unsaved_session_keeps_the_draft_of_every_chat(reopened: bool) {
    let model = ModelId::new("test", "test");
    let child = AgentId::generate();
    let mut journal = SessionJournal::from_session(&StoredSession::new(model, "/test")).unwrap();
    journal.set_draft(MakimaId::generate(), None, Some(FIRST.into()), None);
    journal.set_draft(MakimaId::generate(), Some(child), Some(SECOND.into()), None);
    let copy = |journal: &SessionJournal| journal.projection().unsaved_session().unwrap().unwrap();
    if reopened {
        journal = SessionJournal::from_session(&copy(&journal)).unwrap();
    }

    let reopened = SessionJournal::from_session(&copy(&journal)).unwrap();

    let projection = reopened.projection();
    assert_eq!(projection.draft(None).map(Draft::text), Some(FIRST));
    assert_eq!(projection.draft(Some(child)).map(Draft::text), Some(SECOND));
}

/// The writer answers whoever subscribes at the same moment as the session
/// stops being held.
#[test]
fn whoever_subscribes_to_a_held_session_gets_what_is_held() {
    const TRIES: usize = 200;
    let dir = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(dir.path().to_path_buf());
    smol::block_on(async {
        for _ in 0..TRIES {
            let mut session = StoredSession::new(ModelId::new("test", "test"), "/test");
            session.bind_root_id(AgentId::generate()).unwrap();
            let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
            journal.hold(Vec::new());
            let writer = SessionWriter::open_session(&storage, &session).unwrap();
            journal.bind_writer(writer).unwrap();
            journal.set_draft(MakimaId::generate(), None, Some(FIRST.into()), None);
            let mut replayed = String::new();
            let mut subscribing = Box::pin(journal.subscribe(None, &(), |message| {
                if let JournalMessage::Stored { record, .. } = message {
                    replayed += &record;
                }
            }));
            let early = poll_once(&mut subscribing).await;

            journal.save_held();

            let mut live = match early {
                Some(live) => live.unwrap(),
                None => subscribing.as_mut().await.unwrap(),
            };
            drop(subscribing);
            assert!(replayed.contains(FIRST), "{replayed}");
            assert!(matches!(live.next().await, JournalMessage::Saved { .. }));
        }
    });
}

/// Each has an image and goes on being written.
#[test]
fn drafts_of_many_chats_keep_their_images() {
    let model = ModelId::new("test", "test");
    let journal = SessionJournal::from_session(&StoredSession::new(model, "/test")).unwrap();
    let chats: Vec<_> = (0..=MOST_GIVEN_IMAGES)
        .map(|chat| (MakimaId::generate(), AgentId::generate(), json!(chat)))
        .collect();
    for (draft, chat, image) in &chats {
        let images = Some(vec![image.clone()]);
        journal.set_draft(*draft, Some(*chat), Some(FIRST.into()), images);
    }
    for (draft, chat, image) in &chats {
        journal.set_draft(*draft, Some(*chat), Some(SECOND.into()), None);
        let projection = journal.projection();
        let kept = projection.draft(Some(*chat)).unwrap();
        assert_eq!((kept.text(), kept.images()), (SECOND, &[image.clone()][..]));
    }
}

/// Drafts wait in the journal until it has a writer, the last one of each
/// chat standing in for those typed before it.
#[test]
fn drafts_waiting_for_the_writer_are_kept_per_chat() {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let mut session = StoredSession::new(ModelId::new("test", "test"), "/test");
        let root = AgentId::generate();
        let child = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let journal = SessionJournal::from_session(&session).unwrap();
        journal
            .commit(JournalCommit {
                agents: vec![test_record(child, Some(root))],
                ..Default::default()
            })
            .unwrap();
        for (agent, draft) in [(None, FIRST), (Some(child), SECOND)] {
            for typed in 1..=draft.len() {
                journal.set_draft(
                    MakimaId::generate(),
                    agent,
                    Some(draft[..typed].into()),
                    None,
                );
            }
        }
        journal.bind_writer(writer.clone()).unwrap();
        journal.flush().await.unwrap();

        let records = stored_records(&*storage.store().unwrap(), &session, 0);
        let drafts = records.iter().filter(|record| record["t"] == "draft");
        let agents: Vec<_> = drafts.map(|record| record["agent"].clone()).collect();
        assert_eq!(agents, [json!(root), json!(child)]);
        let saved = StoredSession::load(session.id, &storage).unwrap();
        let replayed = SessionJournal::from_session(&saved).unwrap().projection();
        for projection in [journal.projection(), replayed] {
            assert_eq!(projection.draft(None).map(Draft::text), Some(FIRST));
            assert_eq!(projection.draft(Some(child)).map(Draft::text), Some(SECOND));
        }
        writer.close().await.unwrap();
    });
}

#[test]
fn child_post_uses_its_last_committed_message() {
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let mut session = StoredSession::new(ModelId::new("test", "test"), "/test");
        let root = AgentId::generate();
        let child = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let journal = SessionJournal::from_session(&session).unwrap();
        journal.bind_writer(writer).unwrap();
        let history = HistorySnapshot::new(vec![Message::user(CHILD_POST.into())]);
        let child_message = history.ids[0];
        journal
            .commit(JournalCommit {
                agents: vec![test_record(child, Some(root))],
                histories: [(child, history)].into(),
                ..Default::default()
            })
            .unwrap();
        journal.record_post(
            child,
            Post {
                text: CHILD_POST.into(),
                level: Default::default(),
                agent: None,
            },
        );
        journal.flush().await.unwrap();
        let reloaded = StoredSession::load(session.id, &storage).unwrap();
        journal.snapshot().apply_to(&mut session).unwrap();
        assert_eq!(session.posts(), reloaded.posts());
        let post = &reloaded.posts()[0];
        assert_eq!(post.agent, Some(child));
        assert_eq!(post.after_message, Some(child_message));
    });
}

#[test_case(None; "derived_once_from_root")]
#[test_case(Some(DEFAULT_TITLE); "explicit_default_survives_reopen")]
fn title_is_written_once(explicit: Option<&str>) {
    const CHILD_TEXT: &str = "child request";
    const ROOT_TEXT: &str = "root request";
    const LATER_TEXT: &str = "later root request";
    smol::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(dir.path().to_path_buf());
        let mut session = StoredSession::new(ModelId::new("test", "test"), "/test");
        let root = AgentId::generate();
        let child = AgentId::generate();
        session.bind_root_id(root).unwrap();
        let writer = SessionWriter::open_session(&storage, &session).unwrap();
        let journal = SessionJournal::from_session(&session).unwrap();
        journal.bind_writer(writer.clone()).unwrap();
        journal
            .commit(JournalCommit {
                agents: vec![test_record(child, Some(root))],
                histories: [(
                    child,
                    HistorySnapshot::new(vec![Message::user(CHILD_TEXT.into())]),
                )]
                .into(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(journal.title(), DEFAULT_TITLE);
        let journal = if let Some(title) = explicit {
            journal.set_title(title.into());
            journal.flush().await.unwrap();
            let session = StoredSession::load(session.id, &storage).unwrap();
            let journal = SessionJournal::from_session(&session).unwrap();
            journal.bind_writer(writer).unwrap();
            journal
        } else {
            journal
        };
        for text in [ROOT_TEXT, LATER_TEXT] {
            journal
                .commit(JournalCommit {
                    histories: [(root, HistorySnapshot::new(vec![Message::user(text.into())]))]
                        .into(),
                    ..Default::default()
                })
                .unwrap();
        }
        journal.flush().await.unwrap();
        let titles: Vec<_> = stored_records(&*storage.store().unwrap(), &session, 0)
            .into_iter()
            .map(|record| serde_json::from_value::<Record>(record).unwrap())
            .flat_map(|record| match record {
                Record::Group { records } => records,
                _ => vec![record],
            })
            .filter_map(|record| match record {
                Record::Title { title } => Some(title),
                _ => None,
            })
            .collect();
        let expected = explicit.unwrap_or(ROOT_TEXT);
        assert_eq!(titles, [expected]);
        assert_eq!(
            StoredSession::load(session.id, &storage).unwrap().title,
            expected
        );
    });
}

pub(crate) struct JournalCheckpoint {
    snapshot: SessionJournalSnapshot,
    _publication: RwLockReadGuardArc<()>,
}

impl JournalCheckpoint {
    pub(crate) fn snapshot(&self) -> &SessionJournalSnapshot {
        &self.snapshot
    }
}

impl SessionJournal {
    pub(crate) fn pending_revision(&self) -> Option<u64> {
        self.lock()
            .staged
            .front()
            .map(|entry| entry.snapshot.revision)
    }

    pub(crate) fn queue_delivery(
        self: &Arc<Self>,
        parent: AgentId,
        delivery: Arc<ChildDelivery>,
        preview_bytes: usize,
    ) -> Result<bool, DeliveryRejection> {
        self.queue_delivery_for(parent, delivery, preview_bytes, &[])
    }

    pub(crate) async fn capture_checkpoint(&self) -> Result<JournalCheckpoint, String> {
        let publication = self.publication_read().await;
        let snapshot = self.checkpoint_snapshot()?;
        Ok(JournalCheckpoint {
            snapshot,
            _publication: publication,
        })
    }

    pub(crate) fn record_config(
        &self,
        agent: AgentId,
        generation: u64,
        config: StoredAgentConfig,
        options: Option<StoredOptions>,
    ) -> Result<u64, JournalError> {
        self.record_config_bound(
            None,
            agent,
            generation,
            config,
            options,
            Vec::new(),
            Vec::new(),
        )
    }
}

const FIRST: &str = "first";
const SECOND: &str = "second";
const SLOT: &str = "journal/incremental";

#[test_case(false; "scope_exit")]
#[test_case(true; "unwind")]
fn terminal_guard_drop_unblocks_preparation(unwind: bool) {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let admission = admitted(agent);
        let StateChange::Admitted { turn, .. } = admission.change else {
            unreachable!();
        };
        journal
            .commit(JournalCommit {
                changes: vec![admission],
                ..Default::default()
            })
            .unwrap();
        let terminal = journal
            .record_terminal(
                TurnResult {
                    outcome: TurnOutcome::cancelled(
                        agent,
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
                None,
            )
            .unwrap()
            .unwrap();
        let mut prepared = Box::pin(journal.prepare(JournalCommit {
            changes: vec![admitted(agent)],
            ..Default::default()
        }));
        assert!(poll_once(&mut prepared).await.is_none());
        let exit = catch_unwind(AssertUnwindSafe(move || {
            let _terminal = terminal;
            assert!(!unwind, "{FIRST}");
        }));
        assert_eq!(exit.is_err(), unwind);
        let prepared = poll_once(&mut prepared).await.unwrap().unwrap();
        prepared.commit().unwrap();
        assert!(journal.pending_revision().is_none());
        assert_eq!(journal.snapshot().state.iter().len(), 3);
    });
}

#[test]
fn writer_binding_flushes_backlog_once_and_waits_for_pending_conversion() {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let session = Session::new(ModelId::new(FIRST, FIRST), "/");
        let journal = SessionJournal::from_session(&session).unwrap();
        let agent = AgentId::generate();
        journal
            .commit(JournalCommit {
                changes: vec![admitted(agent)],
                ..Default::default()
            })
            .unwrap();
        let writer =
            crate::session::writer::SessionWriter::open_session(&storage, &session).unwrap();
        journal.bind_writer(writer.clone()).unwrap();
        journal.bind_writer(writer).unwrap();
        let pending = journal.stage(JournalCommit::default(), 1).unwrap();
        let flush = journal.flush();
        futures_lite::pin!(flush);
        assert!(futures_lite::future::poll_once(&mut flush).await.is_none());
        journal.complete(pending, vec![admitted(agent)]).unwrap();
        flush.await.unwrap();
        let records = stored_records(&*storage.store().unwrap(), &session, 0);
        assert_eq!(
            records
                .iter()
                .filter(|record| record["t"] == "state")
                .count(),
            2
        );
    });
}

#[test]
fn ready_emissions_preserve_history_events_and_stable_ids() {
    let journal = SessionJournal::default();
    let agent = AgentId::generate();
    let mut history = HistorySnapshot::new(vec![Message::user(FIRST.into())]);
    journal
        .commit(JournalCommit {
            histories: [(agent, history.clone())].into(),
            ..Default::default()
        })
        .unwrap();
    journal
        .commit(JournalCommit {
            histories: [(agent, history.clone())].into(),
            ..Default::default()
        })
        .unwrap();
    let first_id = history.ids[0];
    history = HistorySnapshot::new(vec![Message::user(SECOND.into())]);
    history.covered = Some(first_id);
    let summary_id = history.ids[0];
    journal
        .commit(JournalCommit {
            histories: [(agent, history)].into(),
            ..Default::default()
        })
        .unwrap();
    let state = journal.lock();
    let [super::SessionRecord::Group { records }, compaction] = state.unwritten.as_slice() else {
        panic!("expected grouped history and subsequent compaction");
    };
    assert!(
        matches!(&records[0], super::SessionRecord::Msg { id, agent: saved, .. } if *id == first_id && *saved == agent)
    );
    assert!(
        matches!(compaction, super::SessionRecord::Compaction { ids, covered, .. } if ids == &[summary_id] && *covered == Some(first_id))
    );
}

/// A frontend always holds the previous projection, so a save has to leave the
/// events it shares alone: copying even a pointer per event would make every
/// save as slow as the session is long.
#[test_case(SHORT_SESSION; "short_session")]
#[test_case(LONG_SESSION; "long_session")]
fn save_under_a_held_projection_shares_the_old_events(messages: usize) {
    let journal = SessionJournal::default();
    let agent = AgentId::generate();
    let mut history = HistorySnapshot::new(vec![Message::user(FIRST.into()); messages]);
    let save = |history: &HistorySnapshot| {
        journal
            .commit(JournalCommit {
                histories: [(agent, history.clone())].into(),
                ..Default::default()
            })
            .unwrap();
        journal.projection()
    };
    let held = save(&history);
    let saved = held.context_events().len();
    Arc::make_mut(&mut history.messages).push(Message::user(SECOND.into()));
    Arc::make_mut(&mut history.ids).push(MakimaId::generate());
    let current = save(&history);

    assert_eq!(held.context_events().len(), saved);
    assert_eq!(current.context_events().len(), saved + 1);
    assert!(
        held.context_events()
            .iter()
            .zip(current.context_events().iter())
            .all(|(old, new)| Arc::ptr_eq(old, new))
    );
    let copied = held
        .context_events()
        .iter()
        .filter(|event| Arc::strong_count(event) > LISTS_PER_EVENT)
        .count();
    assert!(copied <= EVENTS_PER_NODE, "{copied} pointers copied");
}

#[test]
fn history_metadata_changes_emit_without_repeating_messages() {
    let journal = SessionJournal::default();
    let agent = AgentId::generate();
    let mut history = HistorySnapshot::new(vec![Message::user(FIRST.into())]);
    journal
        .commit(JournalCommit {
            histories: [(agent, history.clone())].into(),
            ..Default::default()
        })
        .unwrap();
    journal.lock().unwritten.clear();
    history.compacted = true;
    history.conversation = Some(super::ConversationState::fresh(None));
    journal
        .commit(JournalCommit {
            histories: [(agent, history.clone())].into(),
            ..Default::default()
        })
        .unwrap();
    journal
        .commit(JournalCommit {
            histories: [(agent, history.clone())].into(),
            ..Default::default()
        })
        .unwrap();
    let state = journal.lock();
    assert_eq!(state.unwritten.len(), 1);
    assert!(
        matches!(&state.unwritten[0], super::SessionRecord::History { agent: saved, compacted: true, conversation } if *saved == agent && conversation == &history.conversation)
    );
}

#[test_case(false; "complete_in_order")]
#[test_case(true; "complete_out_of_order")]
fn ready_emissions_wait_for_contiguous_conversions(reverse: bool) {
    let journal = SessionJournal::default();
    let agent = AgentId::generate();
    let first = journal.stage(JournalCommit::default(), 1).unwrap();
    let second = journal.stage(JournalCommit::default(), 1).unwrap();
    if reverse {
        journal
            .complete(second.clone(), vec![admitted(agent)])
            .unwrap();
        assert!(journal.lock().unwritten.is_empty());
    }
    journal.complete(first, vec![admitted(agent)]).unwrap();
    if !reverse {
        assert_eq!(journal.lock().unwritten.len(), 1);
        journal.complete(second, vec![admitted(agent)]).unwrap();
    }
    let state = journal.lock();
    let sequences: Vec<_> = state
        .unwritten
        .iter()
        .map(|record| match record {
            super::SessionRecord::State { d } => d.seq,
            _ => panic!("expected state record"),
        })
        .collect();
    assert_eq!(sequences, [1, 2]);
}

#[test]
fn restored_baseline_emits_only_new_records() {
    let source = SessionJournal::default();
    let agent = AgentId::generate();
    source
        .commit(JournalCommit {
            changes: vec![admitted(agent)],
            ..Default::default()
        })
        .unwrap();
    let mut session = Session::new(ModelId::new(FIRST, FIRST), "/");
    source.snapshot().apply_to(&mut session).unwrap();
    let restored = SessionJournal::from_session(&session).unwrap();
    assert!(restored.lock().unwritten.is_empty());
    restored
        .commit(JournalCommit {
            changes: vec![admitted(agent)],
            ..Default::default()
        })
        .unwrap();
    let state = restored.lock();
    assert_eq!(state.unwritten.len(), 1);
    assert!(matches!(&state.unwritten[0], super::SessionRecord::State { d } if d.seq == 2));
}

fn assert_reducer_matches_fold(snapshot: &super::SessionJournalSnapshot) {
    let full = makima_storage::session_state::SessionStateView::fold(
        &snapshot.state.to_vec(),
        &snapshot.agent_revisions.to_vec(),
    )
    .unwrap();
    assert_eq!(snapshot.reduced().unwrap().materialize(), full);
    assert_eq!(snapshot.fold().unwrap(), full);
}

#[test_case(vec![1, 1]; "duplicate_durable_target")]
#[test_case(vec![2, 1]; "unordered_durable_target")]
fn nonauthoritative_publication_rejects_invalid_raw_stream_without_mutation(sequences: Vec<u64>) {
    let snapshot = super::SessionJournalSnapshot::empty();
    let mut session = super::StoredSession::new(ModelId::new(FIRST, FIRST), "/");
    let records: Vec<_> = sequences
        .into_iter()
        .map(|seq| makima_storage::session_state::StoredStateRecord {
            seq,
            agent: None,
            generation: 0,
            change: StateChange::Plugin {
                key: SLOT.into(),
                version: 1,
                value: None,
            },
        })
        .collect();
    session.replace_state(records);
    let before = session.state().to_vec();
    let error = snapshot.apply_to(&mut session).unwrap_err();
    assert!(matches!(
        error,
        super::JournalError::InvalidState(
            makima_storage::session_state::StateFoldError::UnorderedSequence { .. }
        )
    ));
    assert_eq!(session.state(), before);
}

#[test_case(false; "empty_snapshot")]
#[test_case(true; "snapshot_with_state")]
fn incremental_commit_rejects_bad_tail_atomically_and_shares_old_records(with_state: bool) {
    let journal = SessionJournal::default();
    let agent = AgentId::generate();
    journal
        .commit(JournalCommit {
            histories: [(agent, HistorySnapshot::new(Vec::new()))].into(),
            ..Default::default()
        })
        .unwrap();
    if with_state {
        journal
            .commit(JournalCommit {
                changes: vec![JournalChange {
                    agent: Some(agent),
                    generation: 0,
                    change: StateChange::Admitted {
                        turn: TurnId::generate(),
                        origin: StoredTurnOrigin::User,
                    },
                }],
                ..Default::default()
            })
            .unwrap();
    }
    let before = journal.snapshot();
    let plugin = || JournalChange {
        agent: Some(agent),
        generation: 0,
        change: StateChange::Plugin {
            key: SLOT.into(),
            version: 1,
            value: Some(json!(FIRST)),
        },
    };
    let error = journal
        .commit(JournalCommit {
            changes: vec![
                plugin(),
                JournalChange {
                    agent: None,
                    generation: 0,
                    change: StateChange::Compaction {
                        epoch: 1,
                        reason: None,
                    },
                },
            ],
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(
        error,
        super::JournalError::InvalidState(
            makima_storage::session_state::StateFoldError::MissingCompactionAgent { .. }
        )
    ));
    let rejected = journal.snapshot();
    assert_eq!(
        (rejected.revision, rejected.seq),
        (before.revision, before.seq)
    );
    assert!(rejected.state.same_root(&before.state));
    assert_eq!(rejected.fold().unwrap(), before.fold().unwrap());
    journal
        .commit(JournalCommit {
            changes: vec![plugin()],
            ..Default::default()
        })
        .unwrap();
    let accepted = journal.snapshot();
    assert_eq!(accepted.revision, before.revision + 1);
    assert_eq!(accepted.seq, before.seq + 1);
    for previous in before.state.iter() {
        assert!(std::ptr::eq(
            previous,
            accepted
                .state
                .iter()
                .find(|record| record.seq == previous.seq)
                .unwrap()
        ));
    }
    assert_eq!(
        accepted.plugin(Some(agent), SLOT).unwrap().value,
        Some(json!(FIRST))
    );
    assert_reducer_matches_fold(&accepted);
    let unchanged = journal.commit(JournalCommit::default()).unwrap();
    assert_eq!(unchanged, accepted.revision);
    assert!(journal.snapshot().state.same_root(&accepted.state));
}

#[test_case(false; "complete_earlier_first")]
#[test_case(true; "complete_later_first")]
fn pending_completion_replays_order_sensitive_suffix(complete_later_first: bool) {
    let journal = SessionJournal::default();
    let agent = AgentId::generate();
    let first = journal.stage(JournalCommit::default(), 1).unwrap();
    let second = journal.stage(JournalCommit::default(), 1).unwrap();
    let plugin = |value: &str| JournalChange {
        agent: Some(agent),
        generation: 0,
        change: StateChange::Plugin {
            key: SLOT.into(),
            version: 1,
            value: Some(json!(value)),
        },
    };
    journal
        .commit(JournalCommit {
            changes: vec![plugin(SECOND)],
            ..Default::default()
        })
        .unwrap();
    if complete_later_first {
        journal
            .complete(second.clone(), vec![plugin(FIRST)])
            .unwrap();
    }
    journal.complete(first, vec![plugin(FIRST)]).unwrap();
    if !complete_later_first {
        journal.complete(second, vec![plugin(FIRST)]).unwrap();
    }
    let snapshot = journal.snapshot();
    assert_eq!(
        snapshot.plugin(Some(agent), SLOT).unwrap().value,
        Some(json!(SECOND))
    );
    assert_eq!(
        snapshot.plugin(Some(agent), SLOT).unwrap().revision,
        snapshot.seq
    );
    assert_reducer_matches_fold(&snapshot);
}

#[test_case(false; "cancelled_anchor_keeps_approval_unpublished")]
#[test_case(true; "anchor_folds_resolved_approval_edit")]
fn prepared_state_edit_preserves_history(install: bool) {
    use crate::state::{StateScope, StateSlotSpec};
    use serde_json::Value;
    smol::block_on(async {
        const SLOT: &str = "approval/plan";
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let history = HistorySnapshot::new(vec![Message::user(FIRST.into())]);
        journal
            .commit(JournalCommit {
                agents: vec![test_record(agent, None)],
                histories: [(agent, history.clone())].into(),
                ..Default::default()
            })
            .unwrap();
        let slot = journal
            .register_state::<Value>(StateSlotSpec {
                key: SLOT.into(),
                scope: StateScope::Session,
                version: 1,
            })
            .unwrap();
        let access = journal.state_access(agent, None);
        let before = journal.snapshot();
        let edit = slot.edit(&access, Some(json!(SECOND)), None).unwrap();
        let mut prepared = journal
            .prepare(JournalCommit {
                state_edits: vec![edit],
                ..Default::default()
            })
            .await
            .unwrap();
        let snapshot = prepared.snapshot();
        let record = snapshot.state.iter().next_back().unwrap();
        let reserved_sequence = record.seq;
        assert!(matches!(record.change, StateChange::Plugin { .. }));
        let view = snapshot.fold().unwrap();
        assert_eq!(view.scopes[&None].plugins[SLOT].value, Some(json!(SECOND)));
        assert_eq!(journal.snapshot().state, before.state);
        assert!(Arc::ptr_eq(
            &snapshot.histories[&agent].messages,
            &history.messages
        ));
        if install {
            prepared.install().unwrap();
        }
        drop(prepared);
        assert_eq!(
            slot.get(&access).unwrap().value,
            install.then(|| json!(SECOND))
        );
        if !install {
            let next = journal
                .prepare(JournalCommit {
                    changes: vec![JournalChange {
                        agent: Some(agent),
                        generation: 0,
                        change: StateChange::Admitted {
                            turn: TurnId::generate(),
                            origin: StoredTurnOrigin::User,
                        },
                    }],
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(next.snapshot().state.iter().next_back().unwrap().seq > reserved_sequence);
            drop(next);
        }
        assert!(Arc::ptr_eq(
            &journal.snapshot().histories[&agent].messages,
            &history.messages
        ));
    });
}

#[test]
fn stale_incarnation_rejects_commit_and_prepared_install_without_blocking_prefix() {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        journal.set_incarnation(agent, 1);
        let old = journal.incarnation(agent);
        let mut token = journal
            .prepare(JournalCommit {
                incarnations: vec![old.clone()],
                changes: vec![admitted(agent)],
                ..Default::default()
            })
            .await
            .unwrap();
        journal.set_incarnation(agent, 2);
        assert!(
            journal
                .commit_for(
                    old,
                    JournalCommit {
                        changes: vec![admitted(agent)],
                        ..Default::default()
                    }
                )
                .is_err()
        );
        assert!(token.install().is_err());
        drop(token);
        journal
            .commit_for(
                journal.incarnation(agent),
                JournalCommit {
                    changes: vec![admitted(agent)],
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(journal.pending_revision().is_none());
        assert_eq!(journal.snapshot().state.iter().len(), 1);
    });
}

#[test]
fn pending_delivery_view_includes_unconverted_runtime_envelopes_and_respects_tombstones() {
    let journal = Arc::new(SessionJournal::default());
    let parent = AgentId::generate();
    let child = AgentId::generate();
    let turn = TurnId::generate();
    let delivery = Arc::new(ChildDelivery {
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
    });
    let _terminal = journal
        .record_terminal(delivery.result.clone(), None)
        .unwrap();
    journal
        .queue_delivery(parent, Arc::clone(&delivery), FIRST.len())
        .unwrap();
    assert!(journal.snapshot().state.iter().next().is_none());
    let pending = journal.pending_deliveries(parent).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!((pending[0].1, pending[0].2), (child, turn));
    assert!(Arc::ptr_eq(pending[0].3.as_ref().unwrap(), &delivery));
    journal
        .commit(JournalCommit {
            changes: vec![JournalChange {
                agent: Some(parent),
                generation: 0,
                change: StateChange::Delivery {
                    id: (child, turn),
                    op: StoredDeliveryOp::Withdrawn,
                },
            }],
            ..Default::default()
        })
        .unwrap();
    assert!(journal.pending_deliveries(parent).unwrap().is_empty());
}

#[test_case(false; "stale_source")]
#[test_case(true; "stale_recipient")]
fn delivery_queue_rejects_stale_binding_before_reserving_state(recipient: bool) {
    let journal = Arc::new(SessionJournal::default());
    let parent = AgentId::generate();
    let child = AgentId::generate();
    let turn = TurnId::generate();
    let delivery = Arc::new(ChildDelivery {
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
    });
    let agent = if recipient { parent } else { child };
    journal.set_incarnation(agent, 1);
    let stale = journal.incarnation(agent);
    journal.set_incarnation(agent, 2);
    let before = journal.snapshot();
    assert!(matches!(
        journal.queue_delivery_for(parent, Arc::clone(&delivery), FIRST.len(), &[stale]),
        Err(crate::actor::DeliveryRejection::Journal(_))
    ));
    assert_eq!(journal.snapshot().revision, before.revision);
    assert!(journal.pending_revision().is_none());
    assert!(journal.lock().delivery_bytes.is_empty());
    assert!(
        journal
            .queue_delivery_for(parent, delivery, FIRST.len(), &[journal.incarnation(agent)])
            .unwrap()
    );
    assert!(journal.pending_revision().is_none());
    assert_eq!(journal.snapshot().state.iter().len(), 1);
}

#[derive(Default)]
struct FailingOffload {
    failures: usize,
    attempts: std::sync::atomic::AtomicUsize,
}

impl crate::tools::offload::OffloadBackend for Arc<FailingOffload> {
    fn create_new(&self, _: &str, _: &[u8]) -> std::io::Result<bool> {
        let attempt = self
            .attempts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if attempt < self.failures {
            return Err(std::io::Error::other(OFFLOAD_FAULT));
        }
        Ok(true)
    }

    fn total_bytes(&self) -> std::io::Result<u64> {
        Ok(0)
    }

    fn remove_all(&self) -> std::io::Result<()> {
        Ok(())
    }

    fn path(&self, name: &str) -> std::path::PathBuf {
        name.into()
    }
}

const OFFLOAD_FAULT: &str = "injected result offload failure";

#[test_case(false; "transient")]
#[test_case(true; "permanent")]
fn offload_failure_retries_then_releases_ordered_prefix(permanent: bool) {
    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let mut session = Session::new(ModelId::new(FIRST, FIRST), "/");
        let agent = AgentId::generate();
        session.bind_root_id(agent).unwrap();
        let journal = Arc::new(SessionJournal::from_session(&session).unwrap());
        let writer =
            crate::session::writer::SessionWriter::open_session(&storage, &session).unwrap();
        journal.bind_writer(writer).unwrap();
        let backend = Arc::new(FailingOffload {
            failures: if permanent { usize::MAX } else { 1 },
            ..Default::default()
        });
        let store = Arc::new(OffloadStore::new(Box::new(Arc::clone(&backend))));
        let turn = TurnId::generate();
        let later = TurnId::generate();
        let admission = |turn| JournalChange {
            agent: Some(agent),
            generation: 0,
            change: StateChange::Admitted {
                turn,
                origin: StoredTurnOrigin::User,
            },
        };
        let result = |turn, text| TurnResult {
            outcome: TurnOutcome::cancelled(
                agent,
                turn,
                TokenUsage::default(),
                0,
                TurnCancellationReason::User,
            ),
            text,
            output: Vec::new(),
            provenance: TurnProvenance::default(),
            duration_ms: 1,
            background_calls: Vec::new(),
        };
        let prefix = journal
            .commit(JournalCommit {
                changes: vec![admission(turn)],
                ..Default::default()
            })
            .unwrap();
        let first_terminal = journal
            .record_terminal(
                result(turn, FIRST.repeat(MAX_INLINE_TURN_RESULT_BYTES)),
                Some(store),
            )
            .unwrap();
        journal
            .commit(JournalCommit {
                changes: vec![admission(later)],
                ..Default::default()
            })
            .unwrap();
        let later_terminal = journal
            .record_terminal(result(later, SECOND.into()), None)
            .unwrap();
        drop(later_terminal);
        assert_eq!(journal.snapshot().revision, prefix);
        drop(first_terminal);
        futures_lite::future::or(
            async {
                loop {
                    let changed = journal.conversion_changed.listen();
                    if journal.pending_revision().is_none() {
                        break;
                    }
                    changed.await;
                }
            },
            async {
                smol::Timer::after(HANG_GUARD).await;
                panic!("failed conversion still blocks the journal");
            },
        )
        .await;
        let attempts = backend.attempts.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            attempts,
            if permanent {
                super::CONVERSION_RETRY_DELAYS.len() + 1
            } else {
                2
            }
        );
        journal
            .wait_terminal_conversion(agent, later)
            .await
            .unwrap();
        if permanent {
            assert!(
                journal
                    .wait_terminal_conversion(agent, turn)
                    .await
                    .unwrap_err()
                    .contains(OFFLOAD_FAULT)
            );
            assert!(journal.persistence_error().unwrap().contains(OFFLOAD_FAULT));
        } else {
            journal.wait_terminal_conversion(agent, turn).await.unwrap();
            assert!(journal.persistence_error().is_none());
        }
        journal.flush().await.unwrap();
        let reloaded =
            Session::<Message, TokenUsage, ToolOutput>::load(session.id, &storage).unwrap();
        let view = reloaded.latest_state().unwrap();
        let scope = &view.scopes[&Some(agent)];
        assert!(scope.admitted.is_empty());
        assert_eq!(
            scope.results.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            [turn, later]
        );
        let stored = &scope.results[0].1;
        assert_eq!(stored.duration_ms, 1);
        if permanent {
            assert!(
                SessionJournal::failed_conversion(stored)
                    .unwrap()
                    .contains(OFFLOAD_FAULT)
            );
            assert!(matches!(&stored.text, StoredPayload::Inline(text) if text.is_empty()));
        } else {
            assert!(matches!(&stored.text, StoredPayload::Offloaded(_)));
        }
    });
}

#[test]
fn detached_conversion_cannot_poison_or_complete_replacement_result() {
    const CONVERSION_ERROR: &str = "detached conversion failed";
    let journal = Arc::new(SessionJournal::default());
    let agent = AgentId::generate();
    let turn = TurnId::generate();
    let result = TurnResult {
        outcome: TurnOutcome::cancelled(
            agent,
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
    };
    journal.set_incarnation(agent, 1);
    let stale_terminal = journal
        .record_terminal_for(Some(journal.incarnation(agent)), result.clone(), None)
        .unwrap();
    let expected = Arc::clone(&journal.lock().results[&(agent, turn)].conversion);
    let stored = result.to_stored(MakimaId::generate(), None).unwrap();
    journal.set_incarnation(agent, 2);
    assert!(!journal.record_conversion_error((agent, turn), &expected, CONVERSION_ERROR.into()));
    assert!(journal.checkpoint_snapshot().is_ok());
    let terminal = journal
        .record_terminal_for(Some(journal.incarnation(agent)), result, None)
        .unwrap();
    assert!(!journal.record_conversion_error((agent, turn), &expected, CONVERSION_ERROR.into()));
    drop(stale_terminal);
    assert!(journal.pending_revision().is_some());
    journal
        .complete_conversion((agent, turn), &expected, stored)
        .unwrap();
    assert!(journal.lock().results.contains_key(&(agent, turn)));
    assert!(journal.persistence_error().is_none());
    drop(terminal);
    assert!(journal.pending_revision().is_none());
}

#[test_case(false; "reverse_input_order")]
#[test_case(true; "stale_token_leaves_all_journals_uninstalled")]
fn batch_install_validates_every_journal_before_mutation(stale: bool) {
    smol::block_on(async {
        let journals = [
            Arc::new(SessionJournal::default()),
            Arc::new(SessionJournal::default()),
        ];
        let agents = [AgentId::generate(), AgentId::generate()];
        let mut tokens = Vec::new();
        for (journal, agent) in journals.iter().zip(agents) {
            journal.set_incarnation(agent, 1);
            tokens.push(
                journal
                    .prepare(JournalCommit {
                        incarnations: vec![journal.incarnation(agent)],
                        changes: vec![admitted(agent)],
                        ..Default::default()
                    })
                    .await
                    .unwrap(),
            );
        }
        if stale {
            journals[1].set_incarnation(agents[1], 2);
        }
        let mut references = tokens.iter_mut().rev().collect::<Vec<_>>();
        let result = super::JournalPrepared::install_batch(&mut references);
        assert_eq!(result.is_err(), stale);
        for journal in &journals {
            assert_eq!(journal.snapshot().state.iter().len(), usize::from(!stale));
            assert_eq!(journal.published_revision() == 0, stale);
        }
        drop(references);
        assert!(tokens.iter().all(|token| token.pending.is_some() == stale));
        drop(tokens);
        assert!(
            journals
                .iter()
                .all(|journal| journal.pending_revision().is_none())
        );
    });
}

#[test]
fn incarnation_replacement_waits_for_claimed_candidate_and_runtime_finalization() {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        journal.set_incarnation(agent, 1);
        let mut token = journal
            .prepare(JournalCommit {
                incarnations: vec![journal.incarnation(agent)],
                changes: vec![admitted(agent)],
                ..Default::default()
            })
            .await
            .unwrap();
        let publication = makima_storage::checkpoint::CheckpointPublication::default();
        assert!(publication.try_publish());
        assert!(journal.try_publication_read().is_none());
        let mut detach = Box::pin(async {
            let _publication = journal.publication_read().await;
            journal.set_incarnation(agent, 2);
        });
        assert!(futures_lite::future::poll_once(&mut detach).await.is_none());
        token.install().unwrap();
        assert_eq!(journal.snapshot().state.iter().len(), 1);
        assert_eq!(journal.incarnation(agent).reservation, 1);
        assert!(futures_lite::future::poll_once(&mut detach).await.is_none());
        drop(token);
        detach.await;
        assert_eq!(journal.incarnation(agent).reservation, 2);
        assert_eq!(journal.snapshot().state.iter().len(), 1);
    });
}

#[test_case(false; "abort_releases_ordinary_publication")]
#[test_case(true; "install_retains_lane_until_runtime_finalization")]
fn prepared_publication_excludes_ordinary_capture_through_token_drop(install: bool) {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let ordinary = journal.capture_checkpoint().await.unwrap();
        let before = ordinary.snapshot().revision;
        let mut reserve = Box::pin(journal.reserve_publication());
        assert!(
            futures_lite::future::poll_once(&mut reserve)
                .await
                .is_none()
        );
        assert_eq!(journal.snapshot().revision, before);
        drop(ordinary);
        let permit = reserve.await;
        assert!(journal.try_publication_read().is_none());
        let boundary = journal.boundary_read().await;
        let mut prepare = Box::pin(permit.prepare_with(|snapshot| {
            assert_eq!(snapshot.revision, before);
            JournalCommit {
                changes: vec![admitted(agent)],
                ..Default::default()
            }
        }));
        assert!(
            futures_lite::future::poll_once(&mut prepare)
                .await
                .is_none()
        );
        drop(boundary);
        let mut token = prepare.await.unwrap();
        let candidate = token.snapshot().clone();
        let mut capture = Box::pin(journal.capture_checkpoint());
        assert!(
            futures_lite::future::poll_once(&mut capture)
                .await
                .is_none()
        );
        if install {
            token.install().unwrap();
            assert!(
                futures_lite::future::poll_once(&mut capture)
                    .await
                    .is_none()
            );
        }
        drop(token);
        let ordinary = capture.await.unwrap();
        assert_eq!(ordinary.snapshot().state.iter().len(), usize::from(install));
        if install {
            assert_eq!(ordinary.snapshot().revision, candidate.revision);
        } else {
            assert_eq!(ordinary.snapshot().revision, before);
        }
    });
}

#[test]
fn config_options_preserve_logical_values_and_deduplicate_full_config() {
    const MODEL: &str = "test/model";
    const OPTION: &str = "custom";
    let journal = SessionJournal::default();
    let agent = AgentId::generate();
    let config = StoredAgentConfig {
        cwd: ".".into(),
        model: ModelId::parse(MODEL).unwrap(),
        thinking: None,
        fast: false,
        workflow: false,
        compaction: None,
        mode: StoredModeSnapshot {
            id: "build".into(),
            label: "Build".into(),
            system_prompt: None,
            restrict_write_to: None,
            tools: None,
        },
        options: StoredOptions {
            values: [(OPTION.into(), FIRST.into())].into(),
            pending_fast_model: None,
        },
    };
    journal
        .record_config(agent, 1, config.clone(), None)
        .unwrap();
    let pending = journal.stage(JournalCommit::default(), 1).unwrap();
    let mut changed = config.clone();
    changed.fast = true;
    changed.options.values.clear();
    let revision = journal
        .record_config(agent, 2, changed.clone(), None)
        .unwrap();
    assert_eq!(
        journal
            .record_config(agent, 3, changed.clone(), None)
            .unwrap(),
        revision
    );
    let options = StoredOptions {
        values: [(OPTION.into(), SECOND.into())].into(),
        pending_fast_model: None,
    };
    journal
        .record_config(agent, 4, changed, Some(options))
        .unwrap();
    journal.complete(pending, vec![admitted(agent)]).unwrap();
    let snapshot = journal.snapshot();
    let configs: Vec<_> = snapshot
        .state
        .iter()
        .filter_map(|record| match &record.change {
            StateChange::Config(config) => Some(config),
            _ => None,
        })
        .collect();
    assert_eq!(configs.len(), 3);
    assert_eq!(configs[1].options.values[OPTION], FIRST);
    assert_eq!(configs[2].options.values[OPTION], SECOND);
}

#[test_case(false; "abort_preserves_sibling")]
#[test_case(true; "install_preserves_sibling")]
fn prepared_candidate_is_private_and_orders_sibling_commits(install: bool) {
    smol::block_on(async {
        let journal = Arc::new(SessionJournal::default());
        let agent = AgentId::generate();
        let before = journal.snapshot();
        let change = admitted(agent);
        let mut token = journal
            .prepare(JournalCommit {
                changes: vec![change.clone()],
                ..Default::default()
            })
            .await
            .unwrap();
        let candidate = token.snapshot().clone();
        assert_eq!(candidate.state.iter().len(), 1);
        assert_eq!(journal.snapshot().revision, before.revision);
        let mut read = Box::pin(journal.boundary_read());
        assert!(futures_lite::future::poll_once(&mut read).await.is_none());
        journal
            .commit(JournalCommit {
                changes: vec![admitted(agent)],
                ..Default::default()
            })
            .unwrap();
        assert!(journal.snapshot().state.iter().next().is_none());
        if install {
            token.install().unwrap();
            assert_eq!(journal.published_revision(), candidate.revision);
            assert_eq!(journal.snapshot().state.iter().len(), 2);
            assert!(futures_lite::future::poll_once(&mut read).await.is_none());
        }
        drop(token);
        drop(read.await);
        let ready = journal.snapshot();
        assert_eq!(ready.state.iter().len(), if install { 2 } else { 1 });
        assert!(ready.seq > candidate.seq);
        if !install {
            assert!(ready.state.iter().all(|record| record.seq > candidate.seq));
            assert_eq!(journal.published_revision(), before.revision);
            assert!(journal.acknowledge(&candidate).is_err());
        }
        let before_history = journal.snapshot();
        let history_token = journal
            .prepare(JournalCommit {
                histories: [(
                    agent,
                    HistorySnapshot::new(vec![Message::user(FIRST.into())]),
                )]
                .into(),
                managed_histories: [agent].into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(history_token.snapshot().seq, before_history.seq);
        history_token.commit().unwrap();
        assert_eq!(journal.snapshot().histories[&agent].messages.len(), 1);
        assert_eq!(journal.acknowledge(&candidate).is_ok(), install);
    });
}

#[test]
fn checkpoint_snapshot_reports_conversion_error_without_hiding_readable_prefix() {
    const UNSAVED: &str = "offload unavailable";
    let journal = SessionJournal::default();
    let key = (AgentId::generate(), TurnId::generate());
    let before = journal.checkpoint_snapshot().unwrap();
    journal.lock().conversion_errors.insert(key, UNSAVED.into());
    assert_eq!(journal.checkpoint_snapshot().unwrap_err(), UNSAVED);
    assert_eq!(journal.snapshot().revision, before.revision);
    journal.lock().conversion_errors.remove(&key);
    assert_eq!(
        journal.checkpoint_snapshot().unwrap().revision,
        before.revision
    );
}

#[test_case(false; "offloaded_output_inline_text")]
#[test_case(true; "offloaded_text_and_output")]
fn restored_offloaded_deliveries_keep_exact_preview_capacity(offload_text: bool) {
    const MODEL: &str = "test/model";
    const CWD: &str = ".";
    const RELOADED_COUNT: usize = 17;
    let mut session =
        Session::<Message, TokenUsage, ToolOutput>::new(ModelId::parse(MODEL).unwrap(), CWD);
    let parent = AgentId::generate();
    session.bind_root_id(parent).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let store = OffloadStore::on_disk(directory.path().canonicalize().unwrap().join("offload"));
    let text = if offload_text {
        FIRST.repeat(MAX_INLINE_TURN_RESULT_BYTES)
    } else {
        FIRST.into()
    };
    let delivery = |text: String, output| ChildDelivery {
        label: None,
        result: TurnResult {
            outcome: TurnOutcome::cancelled(
                AgentId::generate(),
                TurnId::generate(),
                TokenUsage::default(),
                0,
                TurnCancellationReason::User,
            ),
            text,
            output,
            provenance: TurnProvenance::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        },
    };
    let envelope = delivery(
        text,
        vec![json!(SECOND.repeat(MAX_INLINE_TURN_RESULT_BYTES))],
    );
    let preview_bytes = envelope.preview(None).input().preamble[0]
        .first_text_content()
        .unwrap()
        .len();
    let mut stored = StoredDelivery {
        label: None,
        result: envelope.result.to_stored(session.id, Some(&store)).unwrap(),
        preview_bytes: Some(preview_bytes),
        held: false,
    };
    assert_eq!(restored_preview_bytes(&stored), preview_bytes);
    let encoded = serde_json::to_value(&stored).unwrap();
    let decoded: StoredDelivery = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded.preview_bytes, Some(preview_bytes));
    if !offload_text {
        let mut legacy = serde_json::to_value(&stored).unwrap();
        legacy.as_object_mut().unwrap().remove("preview_bytes");
        stored = serde_json::from_value(legacy).unwrap();
        assert_eq!(stored.preview_bytes, None);
        assert_eq!(restored_preview_bytes(&stored), preview_bytes);
    }
    let journal = SessionJournal::from_session(&session).unwrap();
    journal
        .commit(JournalCommit {
            changes: (0..RELOADED_COUNT)
                .map(|_| {
                    let mut queued = stored.clone();
                    let child = AgentId::generate();
                    let turn = TurnId::generate();
                    queued.result.outcome.agent_id = child;
                    queued.result.outcome.turn_id = turn;
                    JournalChange {
                        agent: Some(parent),
                        generation: 0,
                        change: StateChange::Delivery {
                            id: (child, turn),
                            op: StoredDeliveryOp::Queued(Box::new(queued)),
                        },
                    }
                })
                .collect(),
            ..Default::default()
        })
        .unwrap();
    journal.snapshot().apply_to(&mut session).unwrap();
    let storage = StateDir::from_path(directory.path().to_path_buf());
    session.save(&storage).unwrap();
    let loaded = Session::<Message, TokenUsage, ToolOutput>::load(session.id, &storage).unwrap();
    let restored = Arc::new(SessionJournal::from_session(&loaded).unwrap());
    for _ in RELOADED_COUNT..MAX_PENDING_DELIVERIES {
        let next = Arc::new(delivery(FIRST.into(), Vec::new()));
        let bytes = next.preview(None).input().preamble[0]
            .first_text_content()
            .unwrap()
            .len();
        assert!(restored.queue_delivery(parent, next, bytes).unwrap());
    }
    let next = Arc::new(delivery(FIRST.into(), Vec::new()));
    assert!(
        restored
            .queue_delivery(parent, next, preview_bytes)
            .is_err()
    );
}

fn admitted(agent: AgentId) -> JournalChange {
    JournalChange {
        agent: Some(agent),
        generation: 0,
        change: StateChange::Admitted {
            turn: TurnId::generate(),
            origin: StoredTurnOrigin::User,
        },
    }
}

#[test_case(false; "complete_in_order")]
#[test_case(true; "complete_out_of_order")]
fn pending_conversion_holds_exact_prefix(complete_later_first: bool) {
    let journal = SessionJournal::default();
    let agent = AgentId::generate();
    journal
        .commit(JournalCommit {
            histories: [(agent, HistorySnapshot::new(Vec::new()))].into(),
            ..Default::default()
        })
        .unwrap();
    let before = journal.snapshot();
    let first = journal
        .stage(
            JournalCommit {
                histories: [(
                    agent,
                    HistorySnapshot::new(vec![Message::user(FIRST.into())]),
                )]
                .into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let second = journal
        .stage(
            JournalCommit {
                histories: [(
                    agent,
                    HistorySnapshot::new(vec![Message::user(SECOND.into())]),
                )]
                .into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    journal
        .commit_with(|logical| {
            assert_eq!(
                logical.histories[&agent].messages[0].user_text(),
                Some(SECOND)
            );
            JournalCommit {
                changes: vec![admitted(agent)],
                ..Default::default()
            }
        })
        .unwrap();
    let second_change = admitted(agent);
    if complete_later_first {
        journal
            .complete(second.clone(), vec![second_change.clone()])
            .unwrap();
    }
    assert_eq!(journal.snapshot().revision, before.revision);
    assert!(journal.snapshot().histories[&agent].messages.is_empty());
    assert!(journal.pending_revision().is_some());
    journal
        .complete(first.clone(), vec![admitted(agent)])
        .unwrap();
    if !complete_later_first {
        let prefix = journal.snapshot();
        assert_eq!(
            prefix.histories[&agent].messages[0].user_text(),
            Some(FIRST)
        );
        assert_eq!(prefix.state.iter().len(), 1);
        journal.complete(second, vec![second_change]).unwrap();
    }
    let ready = journal.snapshot();
    assert_eq!(ready.state.iter().len(), 3);
    assert!(
        ready
            .state
            .iter()
            .zip(ready.state.iter().skip(1))
            .all(|(left, right)| left.seq < right.seq)
    );
    assert_eq!(
        ready.histories[&agent].messages[0].user_text(),
        Some(SECOND)
    );
    assert!(journal.pending_revision().is_none());
    assert!(journal.complete(first, vec![admitted(agent)]).is_err());
    journal.acknowledge(&before).unwrap();
    assert_eq!(journal.published_revision(), before.revision);
}

#[test]
fn failed_pending_completion_keeps_prefix_retryable() {
    let journal = SessionJournal::default();
    let agent = AgentId::generate();
    let pending = journal.stage(JournalCommit::default(), 1).unwrap();
    assert!(journal.complete(pending.clone(), Vec::new()).is_err());
    assert_eq!(journal.snapshot().seq, 0);
    assert!(journal.pending_revision().is_some());
    journal.complete(pending, vec![admitted(agent)]).unwrap();
    assert_eq!(journal.snapshot().state.iter().len(), 1);
}

#[test_case(true; "own_turn_saved")]
#[test_case(false; "other_turn_saved")]
fn admission_error_clears_only_with_its_turn(own_turn: bool) {
    const ADMISSION_ERROR: &str = "admission lost";
    let journal = SessionJournal::default();
    let agent = AgentId::generate();
    let unjournaled = TurnId::generate();
    journal.set_admission_error(agent, unjournaled, ADMISSION_ERROR.into());
    journal.set_checkpoint_error(None);
    let saved = if own_turn {
        unjournaled
    } else {
        TurnId::generate()
    };
    journal.clear_admission_error(agent, saved);
    assert_eq!(
        journal.persistence_error(),
        (!own_turn).then(|| ADMISSION_ERROR.to_owned())
    );
}

/// What a removed message returns must reach the journal or keep the message.
#[test_case(false; "not_persistent")]
#[test_case(true; "already_staged")]
fn a_terminal_record_refuses_changes_it_cannot_carry(staged: bool) {
    let journal = Arc::new(if staged {
        SessionJournal::default()
    } else {
        SessionJournal::nonpersistent()
    });
    let agent = AgentId::generate();
    let turn = TurnId::generate();
    let user = TurnCancellationReason::User;
    let result = TurnResult {
        outcome: TurnOutcome::cancelled(agent, turn, TokenUsage::default(), 0, user),
        text: String::new(),
        output: Vec::new(),
        provenance: TurnProvenance::default(),
        duration_ms: 0,
        background_calls: Vec::new(),
    };
    let stage = |changes| journal.stage_terminal(None, result.clone(), None, 0, changes);
    let guard = stage(Vec::new()).unwrap();
    assert_eq!(guard.is_some(), staged);
    assert!(matches!(
        stage(vec![admitted(agent)]),
        Err(JournalError::TerminalChanges(refused)) if refused == turn
    ));
    assert_eq!(stage(Vec::new()).unwrap().is_some(), staged);
}
