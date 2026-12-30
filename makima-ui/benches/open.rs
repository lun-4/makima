//! What it costs to open a long session with many subagents: the worker loads
//! and recovers it, and each client replays the same journal. The TUI then looks
//! in it for the notes of the rewinds of each chat.

use std::hint::black_box;
use std::sync::Arc;

use criterion::{Criterion, criterion_group, criterion_main};
use makima_agent::journal::{Head, JournalMessage, JournalReplica, SessionJournalSnapshot};
use makima_agent::session::recovery::RecoveryCandidate;
use makima_agent::session::writer::StoredSession;
use makima_agent::{AgentId, HistorySnapshot};
use makima_domain::ModelId;
use makima_providers::Message;
use makima_storage::sessions::{full_records, load_jsonl};

const SUBAGENTS: usize = 188;
const MESSAGES_PER_AGENT: usize = 69;
const MESSAGE_BYTES: usize = 500;
const CWD: &str = "/tmp";

fn chat() -> HistorySnapshot {
    let message = Message::user("x".repeat(MESSAGE_BYTES));
    HistorySnapshot::new(vec![message; MESSAGES_PER_AGENT])
}

/// The journal of the session, a record in each line.
fn log() -> String {
    let mut session = StoredSession::new(ModelId::new("test", "test"), CWD);
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    session.adopt_history(&chat());
    for _ in 0..SUBAGENTS {
        let seq = session.next_state_seq();
        let mut record = session.agents()[&root].clone();
        record.id = AgentId::generate();
        record.parent = Some(root);
        record.depth = 1;
        record.transcript_key = record.id.to_string();
        record.created_seq = seq;
        record.updated_seq = seq;
        let key = record.transcript_key.clone();
        session.push_agent_revision(seq, record);
        session.adopt_subagent_history(key, &chat());
    }
    let records = full_records(&session).unwrap().into_iter();
    records.map(|record| record.payload + "\n").collect()
}

fn open_in_worker(log: &str) {
    let loaded: StoredSession = load_jsonl(log.as_bytes(), CWD).unwrap();
    black_box(RecoveryCandidate::prepare(loaded).unwrap());
}

fn replay_in_client(log: &str) -> Arc<SessionJournalSnapshot> {
    let mut replica = JournalReplica::default();
    let mut receive = |message| replica.receive(message).unwrap();
    receive(JournalMessage::Start { after_ord: None });
    for line in log.lines() {
        let record = serde_json::from_str(line).unwrap();
        receive(JournalMessage::Stored { ord: None, record });
    }
    receive(JournalMessage::CaughtUp(Head::default()));
    replica.projection().unwrap()
}

fn read_notes(shown: &SessionJournalSnapshot) {
    for agent in shown.histories.keys() {
        black_box(shown.context_events().entries(*agent).unwrap());
    }
}

fn bench_open(c: &mut Criterion) {
    let log = log();
    let mut group = c.benchmark_group("open_with_many_subagents");
    group.sample_size(10);
    group.bench_function("worker", |b| b.iter(|| open_in_worker(&log)));
    group.bench_function("client", |b| b.iter(|| black_box(replay_in_client(&log))));
    let shown = replay_in_client(&log);
    group.bench_function("notes", |b| b.iter(|| read_notes(&shown)));
    group.finish();
}

criterion_group!(benches, bench_open);
criterion_main!(benches);
