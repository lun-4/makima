//! Hands each record to its watchers in the order the journal installs it.
//!
//! That order can differ from the stored one: a title set while an agent
//! revision waits for its write is stored after it but installed before it.
//! So live records carry no ord, and [`JournalMessage::Saved`] tells how far
//! the records sent so far are saved.

use std::future::pending;
use std::sync::Arc;
use std::time::Instant;

use event_listener::EventListener;
use futures_lite::future::{block_on, or, poll_once};
use makima_domain::LockExt;
use makima_storage::sessions::{SessionError, SessionRecord, full_records};
use makima_storage::store::{RecordPage, StoreError, WRITE_BATCH_BYTES};
use serde_json::Value;
use thiserror::Error;

use super::{JournalSessionRecord, JournalState, SessionJournal, SessionJournalSnapshot};
use crate::session::writer::{AppendAck, Receipt, Record, SessionWriter, WriterError};

/// What a subscriber gets: a replay from `Start` to `CaughtUp`, then live
/// records. The worker sends stored records as the JSON text they are stored
/// as; a client gets JSON values.
#[derive(Debug, Clone)]
pub enum JournalMessage<S = String, L = Arc<Record>> {
    /// The replay goes on after this ord. `None` starts over: whatever the
    /// subscriber has is void, also in the middle of a replay.
    Start {
        after_ord: Option<u64>,
    },
    /// Without an ord there is no store to resume from.
    Stored {
        ord: Option<u64>,
        record: S,
    },
    CaughtUp(Head),
    Live(L),
    /// Everything up to this ord was sent, and is saved. `later` live records
    /// were sent after it, so a subscriber that began before the session was
    /// stored learns its place too.
    Saved {
        ord: u64,
        later: u64,
    },
}

/// Where a replay ended. Both are `None` without a store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Head {
    pub log_version: Option<u32>,
    /// The ord the first live record gets.
    pub next_ord: Option<u64>,
}

/// What a returning subscriber has already.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cursor {
    pub after_ord: u64,
    /// Another version means the journal was rewritten since.
    pub log_version: Option<u32>,
}

#[derive(Debug, Error)]
pub enum SubscribeError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error("the journal of session {0} ends before its head")]
    Truncated(String),
}

/// Holds a replay back while its reader is behind.
pub trait Pace: Sync {
    fn room(&self) -> impl Future<Output = ()> + Send;
}

/// A reader that is never behind.
impl Pace for () {
    async fn room(&self) {}
}

struct JournalFeed {
    journal: Arc<SessionJournal>,
    records: flume::Receiver<Arc<Record>>,
}

/// Where the records of a feed begin.
struct FeedStart {
    snapshot: Arc<SessionJournalSnapshot>,
    persistent: bool,
    /// With the ord of the first live record. Every record before it is
    /// saved. `None` also while the store does not have the session yet, or
    /// writes to it fail.
    stored: Option<(SessionWriter, u64)>,
    /// The snapshot has records that the store does not have for now.
    is_unsaved: bool,
}

impl JournalFeed {
    /// Answers the ord after the last saved record once all records installed
    /// before this call are saved. `None` while an atomic write is under way:
    /// its record may be stored already without being installed. Also while the
    /// session is held, whose records the writer does not have. With the
    /// number of those records that still wait here.
    fn mark(&self) -> Option<(Receipt, u64)> {
        let _publication = self.journal.try_publication_read()?;
        let state = self.journal.lock();
        if state.held || SessionJournal::revision_pending(&state) {
            return None;
        }
        let waiting = self.records.len() as u64;
        Some((state.writer.as_ref()?.mark_in_passing(), waiting))
    }

    /// Pends for good once the journal is gone.
    async fn next(&self) -> Arc<Record> {
        match self.records.recv_async().await {
            Ok(record) => record,
            Err(_) => pending().await,
        }
    }
}

/// The live part of a subscription. Dropping it ends the feed.
pub struct JournalSubscription {
    feed: JournalFeed,
    persistent: bool,
    /// Records were sent that no mark covers yet.
    unmarked: bool,
    saving: Option<Receipt>,
    /// Live records sent so far, and how many of them the last mark covers.
    sent: u64,
    covered: u64,
    /// Held back until every record installed before its mark was sent.
    saved: Option<u64>,
}

enum Woken {
    Record(Arc<Record>),
    Marked(Result<AppendAck, WriterError>),
    Progress,
}

impl JournalSubscription {
    /// The next message that is ready without waiting.
    pub fn try_next(&mut self) -> Option<JournalMessage> {
        if let Some(message) = self.take_ready() {
            return Some(message);
        }
        self.start_marking();
        let ack = block_on(poll_once(self.saving.as_mut()?))?;
        self.marked(ack);
        self.take_ready()
    }

    /// Pends for good once the journal is gone. Cancel-safe.
    pub async fn next(&mut self) -> JournalMessage {
        loop {
            if let Some(message) = self.take_ready() {
                return message;
            }
            let progress = self.feed.journal.listen_for_progress();
            self.start_marking();
            let blocked = self.unmarked && self.saving.is_none();
            let Self { feed, saving, .. } = self;
            let woken = or(
                async { Woken::Record(feed.next().await) },
                or(
                    async {
                        match saving {
                            Some(saving) => Woken::Marked(saving.await),
                            None => pending().await,
                        }
                    },
                    wait_for(progress, blocked),
                ),
            )
            .await;
            match woken {
                Woken::Record(record) => return self.live(record),
                Woken::Marked(ack) => self.marked(ack),
                Woken::Progress => {}
            }
        }
    }

    fn take_ready(&mut self) -> Option<JournalMessage> {
        if let Ok(record) = self.feed.records.try_recv() {
            return Some(self.live(record));
        }
        let later = self.sent.saturating_sub(self.covered);
        self.saved
            .take()
            .map(|ord| JournalMessage::Saved { ord, later })
    }

    fn live(&mut self, record: Arc<Record>) -> JournalMessage {
        self.unmarked = self.persistent;
        self.sent += 1;
        JournalMessage::Live(record)
    }

    fn start_marking(&mut self) {
        if self.unmarked && self.saving.is_none() {
            let Some((saving, waiting)) = self.feed.mark() else {
                return;
            };
            self.saving = Some(saving);
            self.covered = self.sent + waiting;
            self.unmarked = false;
        }
    }

    /// A writer that gave up saves nothing more, so the cursor stays.
    fn marked(&mut self, ack: Result<AppendAck, WriterError>) {
        self.saving = None;
        match ack {
            Ok(ack) => self.saved = ack.next_ord.checked_sub(1),
            Err(error) => tracing::debug!(%error, "journal records are not saved"),
        }
    }
}

async fn wait_for(progress: EventListener, blocked: bool) -> Woken {
    if !blocked {
        return pending().await;
    }
    progress.await;
    Woken::Progress
}

impl SessionJournal {
    /// Sends the journal from {cursor} on, or whole, through {send}, no
    /// faster than {pace} allows, and returns what follows. Nothing is missed or sent twice in between.
    pub async fn subscribe(
        self: &Arc<Self>,
        cursor: Option<Cursor>,
        pace: &impl Pace,
        mut send: impl FnMut(JournalMessage),
    ) -> Result<JournalSubscription, SubscribeError> {
        let (feed, start) = self.watch().await;
        let FeedStart {
            snapshot,
            persistent,
            stored,
            is_unsaved,
        } = start;
        let head = match stored {
            Some((writer, next_ord)) => replay(&writer, cursor, next_ord, pace, &mut send).await?,
            None => {
                send(JournalMessage::Start { after_ord: None });
                for record in full_records(&snapshot.to_session())? {
                    pace.room().await;
                    send(JournalMessage::Stored {
                        ord: None,
                        record: record.payload,
                    });
                }
                Head::default()
            }
        };
        send(JournalMessage::CaughtUp(head));
        Ok(JournalSubscription {
            feed,
            persistent,
            unmarked: is_unsaved,
            saving: None,
            sent: 0,
            covered: 0,
            saved: None,
        })
    }

    async fn watch(self: &Arc<Self>) -> (JournalFeed, FeedStart) {
        let publication = self.publication_read().await;
        let (records, snapshot, held, marked) = loop {
            let progress = self.listen_for_progress();
            {
                let mut state = self.lock();
                if !Self::revision_pending(&state) {
                    Self::emit_unwritten(&mut state);
                    let (feed, records) = flume::unbounded();
                    state.feeds.push(feed);
                    let marked = state.writer.clone().map(|writer| {
                        let mark = writer.mark();
                        (writer, mark)
                    });
                    break (records, Arc::clone(&state.ready), state.held, marked);
                }
            }
            progress.await;
        };
        drop(publication);
        let persistent = marked.is_some();
        let marked = match marked {
            Some((writer, mark)) => self.saved(mark).await.map(|ack| (writer, ack.next_ord)),
            None => None,
        };
        let is_unsaved = persistent && (held || marked.is_none());
        // The mark of a session that was held may be answered only when the store
        // has it, and not yet what was held.
        let stored = marked.filter(|(_, next_ord)| !held && *next_ord > 0);
        let feed = JournalFeed {
            journal: Arc::clone(self),
            records,
        };
        let start = FeedStart {
            snapshot,
            persistent,
            stored,
            is_unsaved,
        };
        (feed, start)
    }

    /// `None` once a write fails, though it is tried again: that may take as
    /// long as the disk is full.
    async fn saved(&self, mark: Receipt) -> Option<AppendAck> {
        let failed = async {
            loop {
                let progress = self.listen_for_progress();
                if self.writer_error.lock_unpoisoned().is_some() {
                    return None;
                }
                progress.await;
            }
        };
        or(async { mark.await.ok() }, failed).await
    }

    /// Whether an agent revision waits for its write. Other entries without
    /// reserved changes exist only while the publication lane is held.
    fn revision_pending(state: &JournalState) -> bool {
        state.staged.iter().any(|entry| {
            entry
                .pending
                .as_ref()
                .is_some_and(|pending| pending.count == 0)
        })
    }

    /// Queues {record} for the writer. A nonpersistent journal keeps none, so
    /// only its feeds get it.
    pub(super) fn push_record(&self, state: &mut JournalState, record: JournalSessionRecord) {
        self.push_records(state, vec![record], None);
    }

    /// As [`Self::push_record`]. The writer may wait for others until {due}, the
    /// feeds do not.
    pub(super) fn push_records(
        &self,
        state: &mut JournalState,
        records: Vec<JournalSessionRecord>,
        due: Option<Instant>,
    ) {
        if self.persistent {
            state.unwritten.extend(records);
            Self::emit_unwritten_by(state, due);
        } else if !state.feeds.is_empty() {
            for record in records {
                Self::feed(state, record);
            }
        }
    }

    /// As [`Self::push_record`]. Every key changes the draft, so one that
    /// still waits here for the writer is rewritten by the next of its chat.
    pub(super) fn push_draft(&self, state: &mut JournalState, record: JournalSessionRecord) {
        let rewritten = state.captured_unwritten == state.unwritten.len()
            && state
                .unwritten
                .last_mut()
                .is_some_and(|last| replace_draft(last, &record));
        if !rewritten {
            self.push_record(state, record);
        } else if !state.feeds.is_empty() {
            Self::feed(state, record);
        }
    }

    pub(super) fn feed_unwritten(state: &mut JournalState) {
        if state.feeds.is_empty() {
            return;
        }
        let captured = state.captured_unwritten.min(state.unwritten.len());
        let records = state.unwritten[captured..].to_vec();
        for record in records {
            Self::feed(state, record);
        }
    }

    /// The writer took a fork before the journal installs it, so it never
    /// passes through the unwritten records.
    pub(super) fn feed_fork(state: &mut JournalState, event: &Value) {
        if state.feeds.is_empty() {
            return;
        }
        match serde_json::from_value(event.clone()) {
            Ok(record) => Self::feed(state, record),
            Err(error) => tracing::error!(%error, "a fork did not reach the journal feeds"),
        }
    }

    fn feed(state: &mut JournalState, record: JournalSessionRecord) {
        let record = Arc::new(record);
        state
            .feeds
            .retain(|feed| feed.send(Arc::clone(&record)).is_ok());
    }
}

/// Makes {last} say what it and {next} say together, if both are of the draft
/// of one chat.
fn replace_draft(last: &mut JournalSessionRecord, next: &JournalSessionRecord) -> bool {
    let (
        SessionRecord::Draft {
            agent: last_agent,
            text: last_text,
            images: last_images,
            keeps_images: last_keeps,
        },
        SessionRecord::Draft {
            agent,
            text,
            images,
            keeps_images,
        },
    ) = (last, next)
    else {
        return false;
    };
    if last_agent != agent {
        return false;
    }
    last_text.clone_from(text);
    if !keeps_images {
        last_images.clone_from(images);
        *last_keeps = false;
    }
    true
}

/// Sends the stored records from {cursor} to {next_ord}. Starts over when the
/// journal was rewritten, or never held what {cursor} names.
async fn replay(
    writer: &SessionWriter,
    cursor: Option<Cursor>,
    next_ord: u64,
    pace: &impl Pace,
    send: &mut impl FnMut(JournalMessage),
) -> Result<Head, SubscribeError> {
    let session = writer.session_id().to_string();
    let mut version = cursor.and_then(|cursor| cursor.log_version);
    let mut after = cursor
        .map(|cursor| cursor.after_ord)
        .filter(|after| *after < next_ord);
    send(JournalMessage::Start { after_ord: after });
    loop {
        let (store, id) = (writer.store(), session.clone());
        let page: RecordPage =
            smol::unblock(move || store.records(&id, after, WRITE_BATCH_BYTES)).await?;
        let rewritten = version.is_some_and(|version| version != page.log_version);
        version = Some(page.log_version);
        if rewritten && after.is_some() {
            after = None;
            send(JournalMessage::Start { after_ord: None });
            continue;
        }
        let before = after;
        for record in page.records {
            if record.ord >= next_ord {
                break;
            }
            after = Some(record.ord);
            pace.room().await;
            send(JournalMessage::Stored {
                ord: Some(record.ord),
                record: record.payload,
            });
        }
        if after.map_or(0, |after| after + 1) >= next_ord {
            return Ok(Head {
                log_version: version,
                next_ord: Some(next_ord),
            });
        }
        if after == before {
            return Err(SubscribeError::Truncated(session));
        }
    }
}
