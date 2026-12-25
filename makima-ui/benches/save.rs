//! What one saved message costs while the TUI holds the last projection: the
//! agent's copy of its chat, the commit under the journal lock, then the UI
//! thread's step to the new projection.

use std::sync::Arc;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use makima_agent::journal::{JournalCommit, SessionJournal};
use makima_agent::message_labels::{JournalMark, MessageConfigs};
use makima_agent::{AgentId, HistorySnapshot};
use makima_domain::id::MakimaId;
use makima_providers::Message;

/// Messages in the session, and in the chat that saves another one.
const CASES: [(usize, usize); 3] = [(100, 50), (12_000, 50), (12_000, 12_000)];
const PARTS: [&str; 3] = ["agent_thread", "commit", "ui_thread"];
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

criterion_group!(benches, bench_save);
criterion_main!(benches);
