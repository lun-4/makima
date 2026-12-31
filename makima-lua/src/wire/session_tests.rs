//! Sessions read through a client, over the loopback and over the direct link
//! that fixtures use.

use std::sync::Arc;
use std::time::Duration;

use futures_lite::future::or;
use makima_agent::actor::{
    ActorEvent, ChildDelivery, CompactionStatus, DeliveryEvent, DeliveryStatus, TurnResult,
};
use makima_agent::journal::{JournalCommit, JournalMessage};
use makima_agent::session::SessionEventPump;
use makima_agent::test_util::MockBackend;
use makima_agent::{
    ActorWorkIdentity, ActorWorkKind, AgentEvent, AgentId, AgentLimits, AgentManagerHandle,
    AgentRef, Answers, BufferSnapshot, CallRef, DoneReason, Envelope, HistorySnapshot,
    ImageMediaType, ImageSource, Post, SharedBuf, SnapshotLine, SubagentInfo, ToolDoneEvent,
    ToolOutput, ToolRun, ToolStartEvent, TurnCompleteEvent, TurnId, TurnOutcome,
};
use makima_domain::calls::ChildCalls;
use makima_domain::id::MakimaId;
use makima_domain::{ModelId, ModelSettings};
use makima_providers::{Message as ModelMessage, TokenUsage};
use serde_json::json;
use test_case::test_case;

use super::session::encode_journal;
use super::typed_client::{SessionNews, TypedClient};
use super::*;
use crate::test_support::{HANG_GUARD, hostless_handle};
use crate::{SessionSource, WARM_TOOL_CAP};

const SESSION: &str = "session";
const OTHER: &str = "other";
const CALL: &str = "call";
const PARENT: &str = "parent";
const TOOL: &str = "bash";
const TEXT: &str = "text";
const COST: f64 = 0.1;

/// Other clients and stored sessions have these.
#[test_case(false; "stored")]
#[test_case(true; "live")]
fn a_rewind_crosses_as_it_always_did(live: bool) {
    const AGENT: &str = "CNK1hV6GWoysH3KQMm5wu";
    const FORK: &str = r#"{"t":"fork","agent":"CNK1hV6GWoysH3KQMm5wu","target":null,"note_id":"CNK1hV6GWoysH3KQMm5wu","note":"rewound","conversation":{"id":"next"},"input_draft":"again","cleared_turns":["CNK1hV6GWoysH3KQMm5wu"]}"#;
    let message = match live {
        true => JournalMessage::Live(Arc::new(serde_json::from_str(FORK).unwrap())),
        false => JournalMessage::Stored {
            ord: Some(4),
            record: FORK.to_owned(),
        },
    };
    let position = match live {
        true => r#""live":true"#,
        false => r#""ord":4"#,
    };
    let sent = encode_journal(AGENT, message).unwrap().unwrap();
    assert_eq!(
        sent,
        format!(
            r#"{{"jsonrpc":"2.0","method":"_makima/journal","params":{{"session_id":"{AGENT}",{position},"record":{FORK}}}}}"#
        ) + "\n"
    );
}

struct Fixture {
    port: LuaPort,
    _loopback: Option<(Loopback, flume::Sender<UiAction>)>,
}

impl Fixture {
    fn new(wire: bool) -> Self {
        let (tx, _) = flume::unbounded();
        let events = hostless_handle(tx.clone(), tx);
        if !wire {
            return Self {
                port: LuaPort::direct(events),
                _loopback: None,
            };
        }
        let (host, actions) = flume::unbounded();
        let loopback = Loopback::spawn(HostEnd {
            events,
            ..HostEnd::from(actions)
        })
        .unwrap();
        Self {
            port: loopback.port(),
            _loopback: Some((loopback, host)),
        }
    }

    fn open(&self, id: &str) -> Open {
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let root =
            smol::block_on(manager.create_root(Vec::new(), None, Box::new(MockBackend::STRICT)))
                .unwrap();
        let (stream, raw) = flume::unbounded();
        let source = SessionSource::new(root.clone(), &SessionEventPump::new(raw));
        Open {
            client: self.follow(id, source.clone()),
            stream,
            root,
            source,
            _manager: manager,
        }
    }

    fn follow(&self, id: &str, source: SessionSource) -> TypedClient {
        TypedClient::from(smol::block_on(self.port.open_for_test(id.into(), source)).unwrap())
    }
}

struct Open {
    client: TypedClient,
    stream: flume::Sender<Envelope>,
    root: AgentRef,
    source: SessionSource,
    _manager: AgentManagerHandle,
}

impl Open {
    fn send(&self, event: AgentEvent) {
        self.stream.send(envelope(event)).unwrap();
    }

    fn next(&self) -> Envelope {
        let next = or(self.client.next(), async {
            smol::Timer::after(HANG_GUARD).await;
            None
        });
        let Some(SessionNews::Agent(envelope)) = smol::block_on(next) else {
            panic!("no event arrived");
        };
        *envelope
    }

    fn live_buffer(&self, id: &str) -> (Arc<SharedBuf>, Arc<SharedBuf>) {
        let ours = Arc::new(SharedBuf::new());
        self.send(AgentEvent::LiveToolBuf {
            call: id.into(),
            body: Arc::clone(&ours),
        });
        let AgentEvent::LiveToolBuf { body, .. } = self.next().event else {
            panic!("expected the buffer");
        };
        (ours, body)
    }

    fn finish(&self, id: &str) {
        self.send(AgentEvent::ToolDone(Box::new(done(id))));
        assert!(matches!(self.next().event, AgentEvent::ToolDone(_)));
    }

    /// Waits for what the worker sends on its own pace.
    fn until_shows(&self, shown: &SharedBuf, text: &str) {
        smol::block_on(or(
            async {
                loop {
                    let changed = shown.changed();
                    if last_line(shown) == Some(text.into()) {
                        return;
                    }
                    or(changed, async {
                        self.client.next().await;
                    })
                    .await;
                }
            },
            async {
                smol::Timer::after(HANG_GUARD).await;
                panic!("the buffer never showed {text}");
            },
        ));
    }
}

fn last_line(buf: &SharedBuf) -> Option<String> {
    Some(buf.read().last()?.spans.first()?.text.clone())
}

fn envelope(event: AgentEvent) -> Envelope {
    Envelope {
        event,
        subagent: None,
        identity: None,
    }
}

fn done(id: &str) -> ToolDoneEvent {
    ToolDoneEvent {
        call: id.into(),
        tool: TOOL.into(),
        output: ToolOutput::Plain(TEXT.to_owned().into()),
        is_error: false,
        annotation: Some(TEXT.into()),
        written_path: Some(TEXT.into()),
        run: Some(ToolRun {
            input: Arc::new(json!({ "command": TEXT })),
            duration: Duration::from_micros(1500),
        }),
        cut_short: false,
        answers: Answers::Turn,
    }
}

fn model() -> ModelId {
    ModelId::new("test", "model")
}

fn snapshot() -> BufferSnapshot {
    BufferSnapshot::plain_text(TEXT.into())
}

fn delivery() -> ActorEvent {
    let outcome = TurnOutcome::completed(
        AgentId::generate(),
        TurnId::generate(),
        TokenUsage::default(),
        1,
        DoneReason::EndTurn,
    );
    ActorEvent::Delivery(DeliveryEvent {
        delivery: Arc::new(ChildDelivery {
            label: None,
            result: TurnResult {
                outcome,
                text: TEXT.to_owned(),
                output: Vec::new(),
                provenance: Default::default(),
                duration_ms: 0,
                background_calls: Vec::new(),
            },
        }),
        status: DeliveryStatus::Executed {
            parent_turn_id: TurnId::generate(),
        },
    })
}

/// The two come from the agent on channels of their own, and all is there before anybody reads.
#[test]
fn a_result_of_a_child_comes_between_the_answers() {
    let session = Fixture::new(false).open(SESSION);
    let (actor, news) = flume::unbounded();
    session.client.replace_actor_events_for_test(news);
    let text = || AgentEvent::TextDelta {
        text: TEXT.to_owned(),
    };
    let complete = events()
        .into_iter()
        .find(|event| matches!(event, AgentEvent::TurnComplete(_)));
    for event in [text(), text(), complete.unwrap(), text(), text()] {
        session.send(event);
    }
    actor.send(delivery()).unwrap();
    let told = std::iter::from_fn(|| session.client.try_next()).map(|news| match news {
        SessionNews::Agent(envelope) => match envelope.event {
            AgentEvent::TextDelta { .. } => "text",
            AgentEvent::TurnComplete(_) => "complete",
            event => panic!("{event:?}"),
        },
        SessionNews::Root => "result",
        _ => panic!("nothing else happened"),
    });
    let mut told: Vec<&str> = told.collect();
    told.dedup();
    assert_eq!(told, ["text", "complete", "result", "text"]);
}

#[test_case(0, false ; "before_an_answer")]
#[test_case(1, true ; "in_the_middle_of_one")]
#[test_case(2, false ; "after_it")]
fn a_client_hears_whether_it_came_in_the_middle_of_an_answer(heard: usize, is_missed: bool) {
    let session = Fixture::new(false).open(SESSION);
    let complete = events()
        .into_iter()
        .find(|event| matches!(event, AgentEvent::TurnComplete(_)));
    let answer = [
        AgentEvent::TextDelta {
            text: TEXT.to_owned(),
        },
        complete.unwrap(),
    ];
    for event in answer.into_iter().take(heard) {
        session.send(event);
        session.next();
    }
    let other = Fixture::new(false);
    let client = other.follow(SESSION, session.source.clone());
    let _ = client.sync().recv();
    let state = client.input(session.root.id()).unwrap();
    assert_eq!(state.missed_text, is_missed);
}

fn events() -> Vec<AgentEvent> {
    let call = || CallRef::outermost(PARENT).child(CALL.to_owned());
    let text = || TEXT.to_owned();
    vec![
        AgentEvent::TextDelta { text: text() },
        AgentEvent::ThinkingDelta { text: text() },
        AgentEvent::ThinkingBlockEnd,
        AgentEvent::ToolPending {
            call: call(),
            name: text(),
        },
        AgentEvent::ToolStart(Box::new(ToolStartEvent {
            call: call(),
            tool: TOOL.into(),
            summary: text(),
            render_header: Some(snapshot()),
            annotation: Some(text()),
            input: None,
            raw_input: Some(json!({ "a": 1 })),
            output: Some(ToolOutput::TodoList(Vec::new())),
            children: Some(ChildCalls::Steps),
        })),
        AgentEvent::ToolExecutionStart { call: call() },
        AgentEvent::ToolDone(Box::new(done(CALL))),
        AgentEvent::ToolMoved {
            call: call(),
            tool: TOOL.into(),
            summary: text(),
        },
        AgentEvent::ToolDone(Box::new(ToolDoneEvent {
            call: call(),
            cut_short: true,
            answers: Answers::Parent,
            ..done(CALL)
        })),
        AgentEvent::ToolDone(Box::new(ToolDoneEvent {
            answers: Answers::Background,
            ..done(CALL)
        })),
        AgentEvent::ToolBodyCleared { call: call() },
        AgentEvent::TurnComplete(Box::new(TurnCompleteEvent {
            message: ModelMessage::user(text()),
            usage: TokenUsage::default(),
            model: model(),
            cost: Some(COST),
            context_size: Some(1),
            context_window: 2,
        })),
        AgentEvent::ToolResultsSubmitted {
            message: Box::new(ModelMessage::user(text())),
        },
        AgentEvent::QueueItemConsumed {
            text: text(),
            images: vec![ImageSource::new(ImageMediaType::Png, TEXT.into())],
            mcp_startup_notice: Some(1),
            already_displayed: true,
        },
        AgentEvent::QueueSettled,
        AgentEvent::ModelSwitched {
            model: model(),
            context_window: 1,
        },
        AgentEvent::TurnOutcome(TurnOutcome::completed(
            AgentId::generate(),
            TurnId::generate(),
            TokenUsage::default(),
            1,
            DoneReason::EndTurn,
        )),
        AgentEvent::CompactionStarted {
            strategy: text(),
            context_size: 1,
            context_window: 2,
        },
        AgentEvent::CompactionDone {
            status: CompactionStatus::Failed,
            context_size: Some(1),
            summary: Some(text()),
            error: Some(text()),
            cost: Some(COST),
            reported: true,
        },
        AgentEvent::Retry {
            attempt: 1,
            message: text(),
            delay_ms: 2,
        },
        AgentEvent::ControlComplete {
            usage: TokenUsage::default(),
        },
        AgentEvent::ControlError { message: text() },
        AgentEvent::Nudge,
        AgentEvent::SubagentHistory {
            tool_use_id: CALL.to_owned(),
            history_epoch: 1,
            conversation_id: Some(TEXT.into()),
            messages: vec![ModelMessage::user(text())],
        },
        AgentEvent::SubagentClosed,
        AgentEvent::Post(Post {
            text: text(),
            level: Default::default(),
            agent: None,
        }),
        AgentEvent::ToolSnapshot {
            call: call(),
            snapshot: snapshot(),
            theme_gen: Some(1),
        },
        AgentEvent::ToolHeaderSnapshot {
            call: call(),
            snapshot: snapshot(),
            theme_gen: None,
            agent: Some(text()),
        },
        AgentEvent::ToolAgentLink {
            call: call(),
            agent: text(),
        },
        AgentEvent::PromptProgress {
            processed: 1,
            total: 2,
            cache: 3,
        },
    ]
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn events_arrive_as_they_were_sent(wire: bool) {
    let fixture = Fixture::new(wire);
    let open = fixture.open(SESSION);
    let agent = AgentId::generate();
    for event in events() {
        let sent = Envelope {
            event,
            subagent: Some(SubagentInfo {
                agent_id: agent,
                parent_agent_id: Some(open.root.id()),
                parent_tool_use_id: CALL.into(),
                name: TEXT.into(),
                prompt: Some(TEXT.into()),
                model: Some(model()),
                opts: Some(ModelSettings {
                    fast: true,
                    ..Default::default()
                }),
            }),
            identity: Some(ActorWorkIdentity::new(
                agent,
                ActorWorkKind::Turn {
                    operation_id: 3,
                    turn_id: TurnId::generate(),
                },
                4,
            )),
        };
        open.stream.send(sent.clone()).unwrap();
        assert_eq!(format!("{:?}", open.next()), format!("{sent:?}"));
    }
}

/// A resend drops the old answer before anything of the new one is saved, so
/// the journal still has it. The event says where the history ends for now.
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_rewound_history_ends_where_the_event_says(wire: bool) {
    let fixture = Fixture::new(wire);
    let open = fixture.open(SESSION);
    let journal = open.root.manager().journal();
    let whole = HistorySnapshot::new(
        [TEXT, "old answer"]
            .map(|text| ModelMessage::user(text.into()))
            .into(),
    );
    let commit = JournalCommit {
        histories: [(open.root.id(), whole.clone())].into(),
        ..Default::default()
    };
    journal.commit(commit).unwrap();
    for kept in [1, 0, 2] {
        let mut cut = whole.clone();
        Arc::make_mut(&mut cut.messages).truncate(kept);
        Arc::make_mut(&mut cut.ids).truncate(kept);
        open.send(AgentEvent::HistoryRewound {
            history: cut.clone(),
            context_size: 7,
        });
        let AgentEvent::HistoryRewound {
            history,
            context_size,
        } = open.next().event
        else {
            panic!("expected the rewound history");
        };
        assert_eq!((&history.ids, context_size), (&cut.ids, 7));
        assert_eq!(history.messages.len(), kept);
    }
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_record_is_applied_before_a_later_event(wire: bool) {
    let fixture = Fixture::new(wire);
    let open = fixture.open(SESSION);
    let mut shown = open.client.projection().unwrap();
    let journal = open.root.manager().journal();
    for title in ["one", "two", "three"] {
        journal.set_title(title.into());
        open.send(AgentEvent::Nudge);
        open.next();
        assert!(open.client.refresh(&mut shown));
        assert_eq!(shown.title(), title);
    }
    journal.set_title(TEXT.into());
    let _ = smol::block_on(open.client.sync().recv_async());
    assert!(open.client.refresh(&mut shown));
    assert_eq!(shown.title(), TEXT);
    assert!(!open.client.refresh(&mut shown), "nothing changed");
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn sessions_share_a_port_but_no_events(wire: bool) {
    let fixture = Fixture::new(wire);
    let (one, other) = (fixture.open(SESSION), fixture.open(OTHER));
    one.root.manager().journal().set_title(TEXT.into());
    one.send(AgentEvent::Nudge);
    other.send(AgentEvent::QueueSettled);
    assert!(matches!(other.next().event, AgentEvent::QueueSettled));
    assert!(matches!(one.next().event, AgentEvent::Nudge));
    assert_ne!(other.client.projection().unwrap().title(), TEXT);
}

/// The runtime that had the session goes away after the next one took over.
#[test]
fn a_session_taken_over_keeps_its_new_stream() {
    let fixture = Fixture::new(true);
    let old = fixture.open(SESSION);
    let new = fixture.open(SESSION);
    drop(old);
    fixture
        .port
        .sync()
        .unwrap()
        .recv_timeout(HANG_GUARD)
        .unwrap();
    new.send(AgentEvent::Nudge);
    assert!(matches!(new.next().event, AgentEvent::Nudge));
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn the_last_lines_arrive_before_the_result_and_clicks_show_after(wire: bool) {
    let fixture = Fixture::new(wire);
    let open = fixture.open(SESSION);
    let (ours, shown) = open.live_buffer(CALL);
    for row in 0..5 {
        ours.append(SnapshotLine::plain(row.to_string()));
    }
    open.finish(CALL);
    assert_eq!(*shown.read(), *ours.read());
    ours.append(SnapshotLine::plain(TEXT.into()));
    open.until_shows(&shown, TEXT);
}

/// What a hook held back does not come later either.
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn nothing_follows_a_body_that_was_cleared(wire: bool) {
    let fixture = Fixture::new(wire);
    let open = fixture.open(SESSION);
    let (ours, shown) = open.live_buffer(CALL);
    let before = shown.read().to_vec();
    open.send(AgentEvent::ToolBodyCleared {
        call: CallRef::outermost(CALL),
    });
    assert!(matches!(
        open.next().event,
        AgentEvent::ToolBodyCleared { .. }
    ));
    ours.append(SnapshotLine::plain(TEXT.into()));
    open.finish(CALL);
    assert_eq!(*shown.read(), before);
    assert_eq!(Arc::strong_count(&ours), 1, "the worker let go of it");
}

#[test]
fn only_warm_buffers_are_followed() {
    let fixture = Fixture::new(false);
    let open = fixture.open(SESSION);
    let calls: Vec<_> = (0..=WARM_TOOL_CAP)
        .map(|call| {
            let id = call.to_string();
            let bufs = open.live_buffer(&id);
            open.finish(&id);
            bufs
        })
        .collect();
    assert_eq!(
        Arc::strong_count(&calls[0].0),
        1,
        "the oldest finished call is let go of"
    );
    let (ours, shown) = &calls[WARM_TOOL_CAP];
    ours.append(SnapshotLine::plain(TEXT.into()));
    open.until_shows(shown, TEXT);
}

#[test]
fn queued_deltas_of_one_reply_arrive_as_one() {
    let fixture = Fixture::new(false);
    let open = fixture.open(SESSION);
    for text in ["a", "b"] {
        open.send(AgentEvent::TextDelta { text: text.into() });
    }
    open.send(AgentEvent::ThinkingDelta { text: "c".into() });
    assert!(matches!(open.next().event, AgentEvent::TextDelta { text } if text == "ab"));
    assert!(matches!(open.next().event, AgentEvent::ThinkingDelta { text } if text == "c"));
    assert!(open.client.is_empty());
}

/// A record the client cannot apply is missing from its projection, so it
/// reads the journal from the start, once.
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_projection_that_missed_a_record_is_mended(wire: bool) {
    let fixture = Fixture::new(wire);
    let open = fixture.open(SESSION);
    let mut shown = open.client.projection().unwrap();
    let journal = open.root.manager().journal();
    open.client.spoil_for_test();
    journal.set_title(TEXT.into());
    let _ = open.client.sync().recv();
    assert!(open.client.refresh(&mut shown));
    assert_ne!(shown.title(), TEXT, "it came after the spoiled record");
    let _ = open.client.sync().recv();
    assert!(open.client.refresh(&mut shown));
    assert_eq!(shown.title(), TEXT);
    journal.set_title(OTHER.into());
    let _ = open.client.sync().recv();
    assert!(open.client.refresh(&mut shown));
    assert_eq!(shown.title(), OTHER);
}

#[test]
fn records_without_an_event_wake_the_frontend_once() {
    let fixture = Fixture::new(true);
    let open = fixture.open(SESSION);
    let journal = open.root.manager().journal();
    let _ = open.client.sync().recv();
    while open.client.take_changed() {}
    for title in ["one", "two", "three"] {
        journal.set_title(title.into());
    }
    let _ = open.client.sync().recv();
    assert!(open.client.take_changed());
    assert!(!open.client.take_changed());
    journal.set_draft(MakimaId::generate(), None, Some(TEXT.into()), None);
    let _ = open.client.sync().recv();
    assert!(!open.client.take_changed(), "the frontend typed it");
}

fn nested(levels: usize) -> serde_json::Value {
    let text = format!("{}{}", "[".repeat(levels), "]".repeat(levels));
    serde_json::from_str(&text).expect("a provider reads this input")
}

/// A line that does not decode must not end the client of the other sessions.
#[test_case(100 ; "100_levels")]
#[test_case(122 ; "122_levels")]
#[test_case(126 ; "126_levels")]
fn deep_input_costs_only_itself(levels: usize) {
    let fixture = Fixture::new(true);
    let (one, other) = (fixture.open(SESSION), fixture.open(OTHER));
    let start = events().into_iter().find_map(|event| match event {
        AgentEvent::ToolStart(start) => Some(start),
        _ => None,
    });
    let mut start = start.unwrap();
    start.raw_input = Some(nested(levels));
    one.send(AgentEvent::ToolStart(start));
    other.send(AgentEvent::Nudge);
    let next = or(other.client.next(), async {
        smol::Timer::after(HANG_GUARD).await;
        None
    });
    let next = smol::block_on(next);
    assert!(next.is_some(), "the other session ended with it");
}
