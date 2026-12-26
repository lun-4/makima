//! What one saved message costs while the TUI holds the last projection: the
//! agent's copy of its chat, the commit under the journal lock, then the UI
//! thread's step to the new projection.

use std::sync::Arc;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use makima_agent::journal::{JournalCommit, JournalMessage, JournalReplica, SessionJournal};
use makima_agent::message_labels::{JournalMark, MessageConfigs};
use makima_agent::{AgentId, HistorySnapshot};
use makima_domain::id::MakimaId;
use makima_providers::Message;
use serde_json::Value;

/// Messages in the session, and in the chat that saves another one.
const CASES: [(usize, usize); 3] = [(100, 50), (12_000, 50), (12_000, 12_000)];
const PARTS: [&str; 3] = ["agent_thread", "commit", "ui_thread"];
const REPLICA_SESSIONS: [usize; 2] = [100, 12_000];
const REPLICA_PARTS: [&str; 2] = ["wire", "ui_thread"];
const MESSAGE_BYTES: usize = 8_000;
/// Saves per new session, so that the short one stays short.
const SAVES: u32 = 100;

fn message() -> Message {
    Message::user("x".repeat(MESSAGE_BYTES))
}

fn commit(journal: &SessionJournal, agent: AgentId, history: &HistorySnapshot) {
    journal
        .commit(JournalCommit {
            histories: [(agent, history.clone())].into(),
            ..Default::default()
        })
        .unwrap();
}

/// The mean time of each of [`PARTS`].
fn time_saves(session: usize, chat: usize) -> [Duration; 3] {
    let journal = SessionJournal::nonpersistent();
    for _ in 1..session / chat {
        let history = HistorySnapshot::new(vec![message(); chat]);
        commit(&journal, AgentId::generate(), &history);
    }
    let agent = AgentId::generate();
    let mut history = HistorySnapshot::new(vec![message(); chat]);
    commit(&journal, agent, &history);
    let mut held = journal.projection();
    let mut configs = MessageConfigs::project(&held);
    let mut spent = [Duration::ZERO; 3];
    for _ in 0..SAVES {
        let message = message();
        let start = Instant::now();
        // As `History::push`: the journal shares the list, so this copies it.
        Arc::make_mut(&mut history.messages).push(message);
        Arc::make_mut(&mut history.ids).push(MakimaId::generate());
        let appended = Instant::now();
        commit(&journal, agent, &history);
        let committed = Instant::now();
        let next = journal.projection();
        configs.update(JournalMark::from(&*held), &next);
        held = next;
        spent[0] += appended - start;
        spent[1] += committed - appended;
        spent[2] += committed.elapsed();
    }
    spent.map(|spent| spent / SAVES)
}

fn bench_save(c: &mut Criterion) {
    let mut group = c.benchmark_group("save_with_a_held_projection");
    group.sample_size(10);
    for (session, chat) in CASES {
        for (index, part) in PARTS.into_iter().enumerate() {
            let id = BenchmarkId::new(part, format!("chat_of_{chat}_in_{session}"));
            group.bench_function(id, |b| {
                b.iter_custom(|rounds| (0..rounds).map(|_| time_saves(session, chat)[index]).sum());
            });
        }
    }
    group.finish();
}

/// The mean time of each of [`REPLICA_PARTS`].
fn time_replica(session: usize) -> [Duration; 2] {
    let journal = Arc::new(SessionJournal::nonpersistent());
    let agent = AgentId::generate();
    let mut history = HistorySnapshot::new(vec![message(); session]);
    commit(&journal, agent, &history);
    let mut replica = JournalReplica::default();
    let subscribed = journal.subscribe(None, &(), |message| {
        replica.receive(crossed(message)).unwrap();
    });
    let mut feed = smol::block_on(subscribed).unwrap();
    let mut shown = replica.projection().unwrap();
    let mut configs = MessageConfigs::project(&shown);
    let mut spent = [Duration::ZERO; 2];
    for _ in 0..SAVES {
        Arc::make_mut(&mut history.messages).push(message());
        Arc::make_mut(&mut history.ids).push(MakimaId::generate());
        commit(&journal, agent, &history);
        let start = Instant::now();
        let mut crossing = Vec::new();
        while let Some(message) = feed.try_next() {
            crossing.push(crossed(message));
        }
        let arrived = Instant::now();
        for message in crossing {
            replica.receive(message).unwrap();
        }
        let seen = JournalMark::from(&*shown);
        assert!(replica.refresh(&mut shown).unwrap());
        configs.update(seen, &shown);
        spent[0] += arrived - start;
        spent[1] += arrived.elapsed();
    }
    spent.map(|spent| spent / SAVES)
}

/// As it is written by the worker and read by the TUI.
fn crossed(message: JournalMessage) -> JournalMessage<Value, Value> {
    match message {
        JournalMessage::Start { after_ord } => JournalMessage::Start { after_ord },
        JournalMessage::Stored { ord, record } => JournalMessage::Stored {
            ord,
            record: serde_json::from_str(&record).unwrap(),
        },
        JournalMessage::CaughtUp(head) => JournalMessage::CaughtUp(head),
        JournalMessage::Live(record) => {
            let line = serde_json::to_string(&*record).unwrap();
            JournalMessage::Live(serde_json::from_str(&line).unwrap())
        }
        JournalMessage::Saved { ord, later } => JournalMessage::Saved { ord, later },
    }
}

/// What the same message costs in the TUI, which has a copy of the journal.
fn bench_replica(c: &mut Criterion) {
    let mut group = c.benchmark_group("save_through_a_replica");
    group.sample_size(10);
    for session in REPLICA_SESSIONS {
        for (index, part) in REPLICA_PARTS.into_iter().enumerate() {
            let id = BenchmarkId::new(part, format!("session_of_{session}"));
            group.bench_function(id, |b| {
                b.iter_custom(|rounds| (0..rounds).map(|_| time_replica(session)[index]).sum());
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench_save, bench_replica);
criterion_main!(benches);
