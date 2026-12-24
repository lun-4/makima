//! What one saved message costs while the TUI holds the last projection: the
//! commit under the journal lock, then the UI thread's step to the new one.

use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use makima_agent::journal::{JournalCommit, SessionJournal};
use makima_agent::message_labels::MessageConfigs;
use makima_agent::{AgentId, HistorySnapshot};
use makima_providers::Message;

const SESSION_MESSAGES: [usize; 2] = [100, 12_000];
const MESSAGES_PER_AGENT: usize = 50;
const MESSAGE_BYTES: usize = 8_000;
/// Saves per new session, so that the short one stays short.
const SAVES: u32 = 100;

fn save(journal: &SessionJournal, messages: usize) {
    let history = HistorySnapshot::new(vec![Message::user("x".repeat(MESSAGE_BYTES)); messages]);
    journal
        .commit(JournalCommit {
            histories: [(AgentId::generate(), history)].into(),
            ..Default::default()
        })
        .unwrap();
}

/// The mean time of a commit and of the UI thread's part after it.
fn time_saves(messages: usize) -> [Duration; 2] {
    let journal = SessionJournal::nonpersistent();
    for _ in 0..messages / MESSAGES_PER_AGENT {
        save(&journal, MESSAGES_PER_AGENT);
    }
    let mut held = journal.projection();
    let mut configs = MessageConfigs::project(&held);
    let mut spent = [Duration::ZERO; 2];
    for _ in 0..SAVES {
        let start = Instant::now();
        save(&journal, 1);
        let committed = Instant::now();
        let next = journal.projection();
        configs.update(&held, &next);
        held = next;
        spent[0] += committed - start;
        spent[1] += committed.elapsed();
    }
    spent.map(|spent| spent / SAVES)
}

fn bench_save(c: &mut Criterion) {
    let mut group = c.benchmark_group("save_with_a_held_projection");
    group.sample_size(10);
    for messages in SESSION_MESSAGES {
        for (index, part) in ["commit", "ui_thread"].into_iter().enumerate() {
            group.bench_function(BenchmarkId::new(part, messages), |b| {
                b.iter_custom(|rounds| (0..rounds).map(|_| time_saves(messages)[index]).sum());
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench_save);
criterion_main!(benches);
