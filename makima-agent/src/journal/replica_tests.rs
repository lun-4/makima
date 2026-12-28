//! A replica fed by records alone must equal the live projection, however it
//! is attached.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_lite::future::or;
use makima_domain::ModelId;
use makima_domain::conversation::ConversationState;
use makima_domain::id::{AgentId, MakimaId, TurnId};
use makima_providers::{Message, TokenUsage};
use makima_storage::StateDir;
use makima_storage::calls::{CallEnd, CallOp, CallStart};
use makima_storage::session_state::{
    StateChange, StoredAgentConfig, StoredAgentLifecycle, StoredModeSnapshot, StoredOptions,
    StoredTurnOrigin, StoredTurnResult,
};
use makima_storage::store::StoreError;
use makima_storage::store::fault::FaultStore;
use makima_storage::test_util::test_record;
use proptest::collection::vec;
use proptest::prelude::{Just, ProptestConfig, Strategy, any, prop_oneof, proptest};
use serde_json::{Value, json};
use tempfile::TempDir;
use test_case::test_case;

use super::{
    JournalChange, JournalCommit, JournalMessage, JournalPlace, JournalReplica,
    JournalSubscription, SessionJournal, SessionJournalSnapshot,
};
use crate::message_labels::{ConfigSeq, JournalMark, MessageConfigs};
use crate::session::writer::{Record, SessionWriter, StoredSession};
use crate::test_util::{GateCall, GateStore};
use crate::{HistorySnapshot, Post, ToolOutput};

const CASES: u32 = 48;
const CHILDREN: usize = 2;
const MODEL: &str = "test/model";
const PLUGIN_SLOT: &str = "replica/slot";
const REFUSED: &str = "refused";
const OTHER_VERSION: u32 = 1;
/// Only guards against hangs.
const HANG_GUARD: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
enum Op {
    Message {
        agent: usize,
        count: usize,
    },
    Compact {
        agent: usize,
    },
    Fork {
        agent: usize,
        keep: usize,
    },
    /// A prompt that waits for its turn, sent alone or with context for it.
    Queue {
        agent: usize,
        with_context: bool,
    },
    /// The end of the turn that a fork cleared first. When the worker dies
    /// before, it never comes.
    EndCleared,
    /// A title set while the revision waits for its write is installed first.
    Revise {
        agent: usize,
        title: Option<u8>,
    },
    Title(u8),
    Draft(Option<u8>),
    Call(u8),
    Post {
        agent: usize,
    },
    Usage(u32),
    Config(u8),
    Plugin(u8),
}

fn op() -> impl Strategy<Value = Op> {
    let agent = 0..=CHILDREN;
    prop_oneof![
        4 => (agent.clone(), 1..4usize).prop_map(|(agent, count)| Op::Message { agent, count }),
        1 => agent.clone().prop_map(|agent| Op::Compact { agent }),
        2 => (agent.clone(), 0..4usize).prop_map(|(agent, keep)| Op::Fork { agent, keep }),
        3 => (agent.clone(), any::<bool>())
            .prop_map(|(agent, with_context)| Op::Queue { agent, with_context }),
        1 => Just(Op::EndCleared),
        2 => (agent.clone(), any::<Option<u8>>()).prop_map(|(agent, title)| Op::Revise { agent, title }),
        1 => any::<u8>().prop_map(Op::Title),
        1 => any::<Option<u8>>().prop_map(Op::Draft),
        1 => any::<u8>().prop_map(Op::Call),
        1 => agent.prop_map(|agent| Op::Post { agent }),
        1 => any::<u32>().prop_map(Op::Usage),
        1 => any::<u8>().prop_map(Op::Config),
        1 => any::<u8>().prop_map(Op::Plugin),
    ]
}

struct Fixture {
    journal: Arc<SessionJournal>,
    writers: [MakimaId; 2],
    writer: Option<SessionWriter>,
    /// The root first.
    agents: Vec<AgentId>,
    histories: BTreeMap<AgentId, HistorySnapshot>,
    cleared: Vec<(AgentId, TurnId)>,
    dir: Option<TempDir>,
}

impl Fixture {
    /// The store has the session already if it is {persistent}.
    fn new(persistent: bool) -> Self {
        Self::with(persistent, persistent)
    }

    /// The store gets the session with its first record.
    fn unsaved() -> Self {
        Self::with(true, false)
    }

    fn with(persistent: bool, stored: bool) -> Self {
        let agents: Vec<_> = (0..=CHILDREN).map(|_| AgentId::generate()).collect();
        let mut session = StoredSession::new(ModelId::parse(MODEL).unwrap(), "/seed");
        session.bind_root_id(agents[0]).unwrap();
        let journal = SessionJournal::from_session(&session).unwrap();
        let mut fixture = Self {
            journal: Arc::default(),
            writers: [MakimaId::generate(), MakimaId::generate()],
            writer: None,
            histories: agents
                .iter()
                .map(|agent| (*agent, HistorySnapshot::default()))
                .collect(),
            agents,
            cleared: Vec::new(),
            dir: None,
        };
        if persistent {
            let dir = tempfile::tempdir().unwrap();
            let storage = StateDir::from_path(dir.path().to_path_buf());
            if stored {
                session.save(&storage).unwrap();
            }
            let writer = SessionWriter::open_session(&storage, &session).unwrap();
            journal.bind_writer(writer.clone()).unwrap();
            fixture.writer = Some(writer);
            fixture.dir = Some(dir);
            fixture.journal = Arc::new(journal);
        } else {
            fixture.journal = Arc::new(journal.into_nonpersistent());
        }
        let root = fixture.agents[0];
        fixture
            .histories
            .insert(root, fixture.journal.projection().histories[&root].clone());
        fixture
    }

    fn commit(&self, commit: JournalCommit) {
        self.journal.commit(commit).unwrap();
    }

    fn commit_history(&self, agent: AgentId) {
        self.commit(JournalCommit {
            histories: [(agent, self.histories[&agent].clone())].into(),
            managed_histories: [agent].into(),
            ..Default::default()
        });
    }

    fn change(&self, change: StateChange) {
        self.change_agent(self.agents[0], vec![change]);
    }

    fn change_agent(&self, agent: AgentId, changes: Vec<StateChange>) {
        let changes = changes.into_iter().map(|change| JournalChange {
            agent: Some(agent),
            generation: 1,
            change,
        });
        self.commit(JournalCommit {
            changes: changes.collect(),
            ..Default::default()
        });
    }

    /// What opens when the worker dies here.
    async fn reopened(&self) -> Option<Arc<SessionJournalSnapshot>> {
        let dir = StateDir::from_path(self.dir.as_ref()?.path().to_path_buf());
        self.journal.flush().await.unwrap();
        let session = StoredSession::load(self.journal.projection().id, &dir).unwrap();
        Some(SessionJournal::from_session(&session).unwrap().projection())
    }

    fn known(&self, agent: usize) -> Option<AgentId> {
        let id = self.agents[agent];
        self.journal.agent(id).map(|_| id)
    }

    async fn run(&mut self, op: Op) {
        match op {
            Op::Message { agent, count } => {
                let Some(agent) = self.known(agent) else {
                    return;
                };
                let history = self.histories.get_mut(&agent).unwrap();
                for index in 0..count {
                    let id = MakimaId::generate();
                    Arc::make_mut(&mut history.ids).push(id);
                    Arc::make_mut(&mut history.messages)
                        .push(Message::user(format!("message {index}")));
                }
                self.commit_history(agent);
            }
            Op::Compact { agent } => {
                let Some(agent) = self.known(agent) else {
                    return;
                };
                let covered = self.histories[&agent].ids.last().copied();
                let summary = HistorySnapshot {
                    compacted: true,
                    covered,
                    ..HistorySnapshot::new(vec![Message::user("summary".into())])
                };
                self.histories.insert(agent, summary);
                self.commit_history(agent);
            }
            Op::Fork { agent, keep } => {
                if let Some(agent) = self.known(agent) {
                    self.fork(agent, keep, true).await;
                }
            }
            Op::Queue {
                agent,
                with_context,
            } => {
                if let Some(agent) = self.known(agent) {
                    self.queue(agent, with_context);
                }
            }
            Op::EndCleared => {
                if let Some((agent, turn)) = self.cleared.pop() {
                    let result = cancelled(agent, turn);
                    self.change_agent(agent, vec![StateChange::Turn { turn, result }]);
                }
            }
            Op::Revise { agent, title } => self.revise(agent, title).await,
            Op::Title(title) => self.journal.set_title(format!("title {title}")),
            // Two clients that take turns.
            Op::Draft(draft) => {
                let number = usize::from(draft.unwrap_or_default());
                let images = (number % 3 == 0).then(|| vec![json!(number)]);
                self.journal.set_draft(
                    self.writers[number % 2],
                    None,
                    draft.map(|draft| format!("draft {draft}")),
                    images,
                );
            }
            Op::Call(id) => self.call(id),
            Op::Post { agent } => self.journal.record_post(
                self.agents[agent],
                Post {
                    text: "post".into(),
                    level: Default::default(),
                    agent: None,
                },
            ),
            Op::Usage(input) => self.journal.record_usage(
                &ModelId::parse(MODEL).unwrap(),
                TokenUsage {
                    input,
                    ..Default::default()
                },
                Some(0.5),
            ),
            Op::Config(number) => self.change(StateChange::Config(StoredAgentConfig {
                cwd: format!("/cwd/{number}"),
                model: ModelId::new("test", format!("model-{number}")),
                thinking: None,
                fast: number % 2 == 0,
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
            })),
            Op::Plugin(value) => self.change(StateChange::Plugin {
                key: PLUGIN_SLOT.into(),
                version: 1,
                value: Some(value.into()),
            }),
        }
    }

    /// Every other call was made by the one before it. Some still run.
    fn call(&self, id: u8) {
        let parent = (id % 2 == 1).then(|| (id - 1).to_string());
        let nested = parent.is_some();
        let start = CallStart {
            parent,
            tool: "tool".into(),
            ..CallStart::default()
        };
        let end = CallEnd::of(ToolOutput::Plain("done".to_owned().into()));
        let ended = (!id.is_multiple_of(3)).then_some(CallOp::Ended(end));
        for op in [CallOp::Opened(start)].into_iter().chain(ended) {
            if nested {
                self.journal.record_nested_call(&id.to_string(), op);
            } else {
                self.journal.record_call(&id.to_string(), op);
            }
        }
    }

    fn queue(&self, agent: AgentId, with_context: bool) {
        let turn = TurnId::generate();
        let id = MakimaId::generate();
        let message = "context".to_owned();
        let admission = match with_context {
            true => StateChange::Preamble { id, message },
            false => StateChange::Admitted {
                turn,
                origin: StoredTurnOrigin::User,
            },
        };
        let input = StateChange::TurnInput {
            turn,
            input: Some(json!("queued")),
            promoted: None,
            preambles: with_context.then_some(id).into_iter().collect(),
            after_message: None,
            policy_generation: None,
        };
        self.change_agent(agent, vec![admission, input]);
    }

    /// The steps of [`RewindGuard::commit`](crate::rewind::RewindGuard).
    async fn fork(&mut self, agent: AgentId, keep: usize, lands: bool) {
        let conversation = ConversationState::fresh(None);
        let ids = &self.histories[&agent].ids;
        let target = keep.checked_sub(1).and_then(|last| ids.get(last)).copied();
        let cleared_turns = self.journal.admitted_input_turns(agent).unwrap();
        let record = Record::Fork {
            agent,
            target,
            note_id: MakimaId::generate(),
            note: "rewound".into(),
            conversation: conversation.clone(),
            input_draft: Some("again".into()),
            cleared_turns: cleared_turns.clone(),
        };
        let event = Arc::new(serde_json::to_value(&record).unwrap());
        let mut events = self.journal.projection().context_events().clone();
        events.push_back(Arc::clone(&event));
        let history = HistorySnapshot::forked(&events, agent, conversation).unwrap();
        let prepared = self
            .journal
            .prepare(JournalCommit {
                histories: [(agent, history.clone())].into(),
                managed_histories: [agent].into(),
                ..Default::default()
            })
            .await
            .unwrap();
        if let Some(writer) = &self.writer {
            let saved = writer.append_fork(record).await;
            assert_eq!(saved.is_ok(), lands);
        }
        if lands {
            prepared.install_fork(agent, event).unwrap();
            self.histories.insert(agent, history);
            let cleared = cleared_turns.into_iter().map(|turn| (agent, turn));
            self.cleared.extend(cleared);
        }
    }

    async fn revise(&mut self, agent: usize, title: Option<u8>) {
        let id = self.agents[agent];
        let mut record = self
            .journal
            .agent(id)
            .unwrap_or_else(|| test_record(id, Some(self.agents[0])));
        if agent != 0 {
            record.transcript_key = format!("child-{agent}");
            record.lifecycle = StoredAgentLifecycle::Open;
        }
        record.usage.input += 1;
        let begun = self
            .journal
            .begin_agent_revision(JournalCommit {
                agents: vec![record],
                ..Default::default()
            })
            .unwrap();
        if let Some(title) = title {
            self.journal.set_title(format!("title {title}"));
        }
        if let Some((revision, receipt)) = begun {
            let ack = receipt.await;
            let _ = self.journal.finish_agent_revision(revision, ack);
        }
    }
}

fn cancelled(agent: AgentId, turn: TurnId) -> StoredTurnResult {
    serde_json::from_value(json!({
        "outcome": {
            "agent_id": agent, "turn_id": turn, "num_turns": 0, "cost": null, "list_cost": null,
            "usage": {"input": 0, "output": 0, "cache_creation": 0, "cache_read": 0},
            "context_size": 0, "context_window": 0, "status": "cancelled", "reason": "user",
        },
        "text": {"storage": "inline", "value": ""},
        "output": {"storage": "inline", "value": []},
        "provenance": {
            "origin": "user", "plugin": null, "plugin_generation": null,
            "source_agent": null, "source_turn": null,
        },
        "duration_ms": 0,
    }))
    .unwrap()
}

struct Subscriber {
    place: JournalPlace,
    replica: JournalReplica,
    live: Option<JournalSubscription>,
    shown: Arc<SessionJournalSnapshot>,
    /// Of `shown`, moved on from what was shown before.
    labels: MessageConfigs,
}

fn crossed(message: JournalMessage) -> JournalMessage<Value, Value> {
    match message {
        JournalMessage::Start { after_ord } => JournalMessage::Start { after_ord },
        JournalMessage::Stored { ord, record } => JournalMessage::Stored {
            ord,
            record: serde_json::from_str(&record).unwrap(),
        },
        JournalMessage::CaughtUp(head) => JournalMessage::CaughtUp(head),
        JournalMessage::Live(record) => {
            JournalMessage::Live(serde_json::to_value(&*record).unwrap())
        }
        JournalMessage::Saved { ord, later } => JournalMessage::Saved { ord, later },
    }
}

impl Subscriber {
    fn new() -> Self {
        Self {
            place: JournalPlace::default(),
            replica: JournalReplica::default(),
            live: None,
            shown: SessionJournal::default().projection(),
            labels: MessageConfigs::default(),
        }
    }

    fn hear(&mut self, message: JournalMessage) {
        let message = crossed(message);
        self.place.follow(&message);
        self.replica.receive(message).unwrap();
    }

    /// Returns how many stored records were sent again.
    async fn attach(&mut self, journal: &Arc<SessionJournal>) -> usize {
        let mut replayed = 0;
        let live = journal
            .subscribe(self.place.cursor(), &(), |message| {
                replayed += usize::from(matches!(message, JournalMessage::Stored { .. }));
                self.hear(message);
            })
            .await
            .unwrap();
        self.live = Some(live);
        replayed
    }

    fn drain(&mut self) {
        while let Some(message) = self.live.as_mut().and_then(JournalSubscription::try_next) {
            self.hear(message);
        }
    }

    async fn until_saved(&mut self) {
        self.drain();
        while self.place.cursor().is_none() {
            let message = self.live.as_mut().unwrap().next().await;
            self.hear(message);
        }
    }

    fn assert_shows(&mut self, journal: &SessionJournal) {
        self.drain();
        let seen = JournalMark::from(&*self.shown);
        self.replica.refresh(&mut self.shown).unwrap();
        assert_same(&journal.projection(), &self.shown);
        // As the TUI does with each projection that it gets.
        self.labels.update(seen, &self.shown);
        assert_eq!(
            labels(&self.labels, &self.shown),
            labels(&MessageConfigs::project(&self.shown), &self.shown)
        );
    }
}

/// The config of every message, and of what each agent writes next.
fn labels(configs: &MessageConfigs, shown: &SessionJournalSnapshot) -> Vec<Option<ConfigSeq>> {
    let agents = shown.histories.iter().flat_map(|(agent, history)| {
        let messages = history.ids.iter();
        messages
            .map(|id| configs.message(*agent, *id))
            .chain([configs.live(*agent)])
    });
    agents.collect()
}

fn assert_same(live: &SessionJournalSnapshot, replica: &SessionJournalSnapshot) {
    assert_eq!(live.id, replica.id);
    assert_eq!(live.title(), replica.title());
    assert_eq!(live.cwd(), replica.cwd());
    assert_eq!(live.model(), replica.model());
    assert_eq!(live.parent(), replica.parent());
    assert_eq!(live.root_agent_id(), replica.root_agent_id());
    assert_eq!(live.drafts, replica.drafts);
    assert_eq!(live.usage(), replica.usage());
    assert_eq!(live.posts, replica.posts);
    assert_eq!(live.state, replica.state);
    assert_eq!(live.agent_revisions, replica.agent_revisions);
    assert_eq!(live.fold().unwrap(), replica.fold().unwrap());
    assert_eq!(format!("{:?}", live.calls), format!("{:?}", replica.calls));
    let empty = HistorySnapshot::default();
    for record in live.fold().unwrap().agents.keys() {
        let [live, replica] =
            [live, replica].map(|side| side.histories.get(record).unwrap_or(&empty));
        assert_eq!(live.ids, replica.ids);
        assert_eq!(live.messages, replica.messages);
        assert_eq!(live.compacted, replica.compacted);
        assert_eq!(live.conversation, replica.conversation);
    }
    for agent in live.histories.keys() {
        assert_eq!(
            live.context_events().entries(*agent).unwrap(),
            replica.context_events().entries(*agent).unwrap()
        );
        let [live, replica] = [live, replica].map(|side| {
            let labels = MessageConfigs::project(side);
            side.histories
                .get(agent)
                .into_iter()
                .flat_map(|history| history.ids.iter())
                .map(|id| labels.message(*agent, *id))
                .collect::<Vec<_>>()
        });
        assert_eq!(live, replica);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(CASES))]

    #[test]
    fn every_replica_ends_like_the_journal(
        persistent in prop_oneof![3 => Just(true), 1 => Just(false)],
        ops in vec((op(), any::<bool>(), any::<bool>()), 1..24),
        late in 0..24usize,
    ) {
        smol::block_on(async {
            let mut fixture = Fixture::new(persistent);
            let [mut first, mut second, mut returning] = [(); 3].map(|()| Subscriber::new());
            first.attach(&fixture.journal).await;
            for (index, (op, toggles, saved)) in ops.into_iter().enumerate() {
                if index == late {
                    second.attach(&fixture.journal).await;
                }
                let forks = matches!(op, Op::Fork { .. });
                fixture.run(op).await;
                first.assert_shows(&fixture.journal);
                if forks && let Some(reopened) = fixture.reopened().await {
                    assert_same(&fixture.journal.projection(), &reopened);
                }
                if !toggles {
                    continue;
                }
                if returning.live.is_none() {
                    returning.attach(&fixture.journal).await;
                    returning.assert_shows(&fixture.journal);
                } else {
                    if saved && persistent {
                        returning.until_saved().await;
                    }
                    returning.live = None;
                }
            }
            for subscriber in [&mut second, &mut returning] {
                if subscriber.live.is_none() {
                    subscriber.attach(&fixture.journal).await;
                }
                subscriber.assert_shows(&fixture.journal);
            }
        });
    }
}

/// The log numbers its commits, and the one without a record for the agents has
/// the number that the next such record gets.
#[test]
fn a_config_right_after_a_replay_is_not_missed() {
    smol::block_on(async {
        let mut fixture = Fixture::new(true);
        fixture.run(Op::Message { agent: 0, count: 1 }).await;
        fixture.journal.flush().await.unwrap();
        let mut subscriber = Subscriber::new();
        subscriber.attach(&fixture.journal).await;
        subscriber.assert_shows(&fixture.journal);
        fixture.run(Op::Config(0)).await;
        subscriber.assert_shows(&fixture.journal);
    });
}

/// The worker writes the ends of cleared turns after the fork, and may die
/// before.
#[test_case(false; "sent alone")]
#[test_case(true; "sent with context")]
fn a_rewind_clears_what_waits_wherever_it_is_read(with_context: bool) {
    smol::block_on(async {
        let mut fixture = Fixture::new(true);
        let mut follower = Subscriber::new();
        follower.attach(&fixture.journal).await;
        fixture
            .run(Op::Revise {
                agent: 0,
                title: None,
            })
            .await;
        fixture.run(Op::Message { agent: 0, count: 2 }).await;
        let root = fixture.agents[0];
        for _ in 0..2 {
            fixture.queue(root, with_context);
            fixture.fork(root, 1, true).await;
            let reopened = fixture.reopened().await.unwrap();
            follower.assert_shows(&fixture.journal);
            assert_same(&reopened, &follower.shown);
            let view = reopened.fold().unwrap();
            let scope = view.scopes.get(&Some(root));
            // Context goes with its prompt, and does not wait for the next one.
            assert!(
                scope.is_none_or(|scope| {
                    scope.admitted.is_empty() && scope.preambles.is_empty()
                })
            );
        }
        for _ in 0..2 {
            fixture.run(Op::EndCleared).await;
            follower.assert_shows(&fixture.journal);
            assert_same(&fixture.reopened().await.unwrap(), &follower.shown);
        }
    });
}

#[test]
fn a_saved_cursor_replays_only_what_it_missed() {
    smol::block_on(async {
        let mut fixture = Fixture::new(true);
        let mut subscriber = Subscriber::new();
        subscriber.attach(&fixture.journal).await;
        fixture.run(Op::Title(1)).await;
        subscriber.until_saved().await;
        subscriber.live = None;
        for title in [2, 3] {
            fixture.run(Op::Title(title)).await;
        }
        assert_eq!(subscriber.attach(&fixture.journal).await, 2);
        subscriber.assert_shows(&fixture.journal);
    });
}

/// The first client of a new session begins before the store has it, and has
/// to learn its place from the first save.
#[test]
fn a_subscriber_of_an_unsaved_session_gets_a_cursor_with_the_first_save() {
    smol::block_on(async {
        let mut fixture = Fixture::unsaved();
        let mut subscriber = Subscriber::new();
        subscriber.attach(&fixture.journal).await;
        assert!(subscriber.place.cursor().is_none());
        for title in [1, 2] {
            fixture.run(Op::Title(title)).await;
        }
        fixture.journal.flush().await.unwrap();
        while subscriber.place.cursor().is_none() {
            subscriber.until_saved().await;
        }
        subscriber.live = None;
        fixture.run(Op::Title(3)).await;

        assert_eq!(subscriber.attach(&fixture.journal).await, 1);
        subscriber.assert_shows(&fixture.journal);
    });
}

#[test_case(|cursor| cursor.log_version = Some(OTHER_VERSION) ; "rewritten_journal")]
#[test_case(|cursor| cursor.after_ord = u64::MAX - 1 ; "ord_beyond_the_head")]
fn a_void_cursor_starts_over(spoil: fn(&mut super::Cursor)) {
    smol::block_on(async {
        let mut fixture = Fixture::new(true);
        let mut subscriber = Subscriber::new();
        subscriber.attach(&fixture.journal).await;
        fixture.run(Op::Title(1)).await;
        subscriber.until_saved().await;
        let mut cursor = subscriber.place.cursor().unwrap();
        spoil(&mut cursor);
        let mut fresh = JournalReplica::default();
        let mut starts = Vec::new();
        let _live = fixture
            .journal
            .subscribe(Some(cursor), &(), |message| {
                if let JournalMessage::Start { after_ord } = &message {
                    starts.push(*after_ord);
                }
                fresh.receive(crossed(message)).unwrap();
            })
            .await
            .unwrap();
        assert_eq!(starts.last(), Some(&None));
        assert_same(&fixture.journal.projection(), &fresh.projection().unwrap());
    });
}

/// Fails every atomic write, and holds the others back once told to.
struct Gated {
    fixture: Fixture,
    refuse: flume::Sender<()>,
    hold: Option<flume::Sender<()>>,
}

fn gated() -> Gated {
    let mut fixture = Fixture::new(true);
    let writer = fixture.writer.take().unwrap();
    let (refuse, refusals) = flume::unbounded::<()>();
    let (hold, held) = flume::bounded::<()>(0);
    let store = GateStore::new(writer.store(), move |call| {
        let GateCall::Append(_) = call else {
            return Ok(());
        };
        if refusals.try_recv().is_ok() {
            return Err(StoreError::Io(REFUSED.into()));
        }
        let _ = held.recv();
        Ok(())
    });
    let storage = StateDir::from_path(fixture.dir.as_ref().unwrap().path().to_path_buf());
    let session = StoredSession::load(fixture.journal.projection().id, &storage).unwrap();
    let writer = SessionWriter::with_store(Arc::new(store), &session);
    fixture.journal.replace_writer_for_test(writer.clone());
    fixture.writer = Some(writer);
    Gated {
        fixture,
        refuse,
        hold: Some(hold),
    }
}

#[test]
fn an_unsaved_tail_is_not_a_cursor() {
    smol::block_on(async {
        let mut gated = gated();
        let mut subscriber = Subscriber::new();
        subscriber.attach(&gated.fixture.journal).await;
        assert!(subscriber.place.cursor().is_some());
        gated.fixture.run(Op::Title(1)).await;
        subscriber.drain();
        assert!(subscriber.place.cursor().is_none(), "nothing is saved yet");
        drop(gated.hold.take());
        subscriber.live = None;
        assert!(
            subscriber.attach(&gated.fixture.journal).await > 1,
            "from the start"
        );
        subscriber.assert_shows(&gated.fixture.journal);
    });
}

#[test]
fn a_failed_fork_reaches_nobody() {
    smol::block_on(async {
        let mut gated = gated();
        drop(gated.hold.take());
        let mut subscriber = Subscriber::new();
        subscriber.attach(&gated.fixture.journal).await;
        let root = gated.fixture.agents[0];
        gated.fixture.run(Op::Message { agent: 0, count: 2 }).await;
        subscriber.until_saved().await;
        gated.refuse.send(()).unwrap();
        gated.fixture.fork(root, 1, false).await;
        subscriber.assert_shows(&gated.fixture.journal);
        gated.fixture.fork(root, 1, true).await;
        subscriber.assert_shows(&gated.fixture.journal);
        subscriber.until_saved().await;
    });
}

/// The disk is full, or the store is away. What the client would not get is in memory.
#[test_case(StoreError::Io(REFUSED.into()) ; "for_now")]
#[test_case(StoreError::TooLarge { bytes: 2, limit: 1 } ; "for_good")]
fn a_session_that_cannot_be_saved_can_be_followed(error: StoreError) {
    smol::block_on(async {
        let mut fixture = Fixture::new(true);
        let writer = fixture.writer.take().unwrap();
        let fault = Arc::new(FaultStore::new(writer.store()));
        let storage = StateDir::from_path(fixture.dir.as_ref().unwrap().path().to_path_buf());
        let session = StoredSession::load(fixture.journal.projection().id, &storage).unwrap();
        let writer = SessionWriter::with_store(Arc::clone(&fault) as _, &session);
        fixture.journal.replace_writer_for_test(writer.clone());
        writer.attach_journal(&fixture.journal);
        fixture.run(Op::Title(0)).await;
        writer.settle().await.unwrap();
        fixture.writer = Some(writer);
        fault.fail_writes(Some(error.clone()));
        fixture.run(Op::Title(1)).await;

        let mut subscriber = Subscriber::new();
        let attached = async {
            subscriber.attach(&fixture.journal).await;
            true
        };
        let given_up = async {
            smol::Timer::after(HANG_GUARD).await;
            false
        };
        assert!(or(attached, given_up).await, "nobody can follow it");
        subscriber.assert_shows(&fixture.journal);
        assert!(subscriber.place.cursor().is_none(), "nothing is saved");
        fixture.run(Op::Message { agent: 0, count: 1 }).await;
        subscriber.assert_shows(&fixture.journal);

        if matches!(error, StoreError::Io(_)) {
            fault.fail_writes(None);
            subscriber.until_saved().await;
            subscriber.live = None;
            fixture.run(Op::Title(2)).await;
            fixture.writer.as_ref().unwrap().settle().await.unwrap();
            assert_eq!(subscriber.attach(&fixture.journal).await, 1);
            subscriber.assert_shows(&fixture.journal);
        }
    });
}
