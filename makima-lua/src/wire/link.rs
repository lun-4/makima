//! One connection as its two ends use it: encoded lines both ways, and how
//! much of what was sent still waits for the other end.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use event_listener::Event;
use futures_lite::future::{or, pending};
use makima_agent::journal::Pace;
use makima_protocol::hello::ClientId;
use makima_protocol::method::{Method, notice};
use makima_protocol::rpc::{CodecError, MAX_FRAME_BYTES};

/// About what the other end reads at once.
const ROOM_BYTES: usize = 1 << 20;
/// What may wait at most, for a peer behind a socket. What cannot wait, such
/// as an answer, is sent past [`ROOM_BYTES`].
pub(super) const QUEUE_BYTES: usize = 2 * MAX_FRAME_BYTES;

/// A client as the worker's loop gets it.
pub(super) struct Connection {
    pub(super) id: ClientId,
    /// What the other clients call it.
    pub(super) name: String,
    /// The worker goes with it, and shows it nothing.
    pub(super) owner: bool,
    /// End when the client is gone.
    pub(super) lines: Lines,
    pub(super) out: Outbound,
}

/// The sending end of one direction. A line for a peer that is gone is
/// dropped: that shows as the end of the lines in the other direction.
#[derive(Clone)]
pub(super) struct Outbound {
    lines: flume::Sender<String>,
    gauge: Arc<Gauge>,
}

/// The receiving end of one direction.
pub(super) struct Lines {
    lines: flume::Receiver<String>,
    /// `None` where the number of lines is bounded.
    gauge: Option<Arc<Gauge>>,
}

struct Gauge {
    waiting: AtomicUsize,
    /// Work that can wait goes on only while less than this waits.
    room: usize,
    limit: usize,
    /// Nothing more is sent. What waits still goes out.
    closed: AtomicBool,
    /// The peer took too little, so what waits is given up.
    cut: AtomicBool,
    changed: Event,
}

impl Gauge {
    fn new(room: usize, limit: usize) -> Arc<Self> {
        Arc::new(Self {
            waiting: AtomicUsize::new(0),
            room,
            limit,
            closed: AtomicBool::new(false),
            cut: AtomicBool::new(false),
            changed: Event::new(),
        })
    }

    fn set(&self, flag: &AtomicBool) {
        flag.store(true, Ordering::Release);
        self.changed.notify(usize::MAX);
    }

    fn is_over(&self) -> bool {
        self.closed.load(Ordering::Acquire) || self.cut.load(Ordering::Acquire)
    }

    async fn until(&self, reached: impl Fn(&Self) -> bool) {
        loop {
            let changed = self.changed.listen();
            if reached(self) {
                return;
            }
            changed.await;
        }
    }
}

/// A queue of lines that is cut once more than {limit} bytes wait in it.
pub(super) fn outbound(limit: usize) -> (Outbound, Lines) {
    let (sender, lines) = flume::unbounded();
    let gauge = Gauge::new(ROOM_BYTES, limit);
    let out = Outbound {
        lines: sender,
        gauge: Arc::clone(&gauge),
    };
    let gauge = Some(gauge);
    (out, Lines { lines, gauge })
}

/// A queue whose sender waits while {limit} lines wait in it.
pub(super) fn inbound(limit: usize) -> (flume::Sender<String>, Lines) {
    let (sender, lines) = flume::bounded(limit);
    (sender, Lines { lines, gauge: None })
}

impl Outbound {
    pub(super) fn notify<M: Method>(&self, params: &M::Params) -> Result<(), CodecError> {
        self.send(notice::<M>(params)?);
        Ok(())
    }

    pub(super) fn send(&self, line: String) {
        let Gauge { waiting, limit, .. } = &*self.gauge;
        if self.gauge.is_over() {
            return;
        }
        let bytes = line.len();
        let total = waiting.fetch_add(bytes, Ordering::AcqRel) + bytes;
        if total > *limit {
            tracing::warn!(
                waiting = total,
                limit,
                "a peer reads too slowly, dropping it"
            );
            return self.give_up();
        }
        let _ = self.lines.send(line);
    }

    /// The peer took nothing for too long.
    pub(super) fn give_up(&self) {
        self.gauge.set(&self.gauge.cut);
    }

    /// Whether the connection ended because the peer did not read, and not
    /// because it is gone.
    pub(super) fn was_cut(&self) -> bool {
        self.gauge.cut.load(Ordering::Acquire)
    }

    /// Sends nothing more. The connection ends once what waits is out.
    pub(super) fn close(&self) {
        self.gauge.set(&self.gauge.closed);
    }
}

/// There is room once the peer read most of what was sent, or is gone.
impl Pace for Outbound {
    async fn room(&self) {
        self.gauge
            .until(|gauge| gauge.is_over() || gauge.waiting.load(Ordering::Acquire) < gauge.room)
            .await;
    }
}

impl Lines {
    /// The next line, or `None` after the last one. Cancel-safe.
    pub(super) async fn next(&self) -> Option<String> {
        let line = or(async { self.lines.recv_async().await.ok() }, async {
            self.until(&|gauge| gauge.closed.load(Ordering::Acquire))
                .await;
            self.lines.try_recv().ok()
        })
        .await?;
        self.took(&line);
        Some(line)
    }

    fn took(&self, line: &str) {
        let Some(gauge) = &self.gauge else {
            return;
        };
        let before = gauge.waiting.fetch_sub(line.len(), Ordering::AcqRel);
        if before >= gauge.room {
            gauge.changed.notify(usize::MAX);
        }
    }

    /// Resolves once whoever reads these turned out to be too slow.
    pub(super) async fn cut(&self) {
        self.until(&|gauge| gauge.cut.load(Ordering::Acquire)).await;
    }

    async fn until(&self, reached: &impl Fn(&Gauge) -> bool) {
        match &self.gauge {
            Some(gauge) => gauge.until(reached).await,
            None => pending().await,
        }
    }
}

/// Whoever waits for room does not wait for a peer that is gone.
impl Drop for Lines {
    fn drop(&mut self) {
        if let Some(gauge) = &self.gauge {
            gauge.set(&gauge.closed);
        }
    }
}

/// A worker as its client gets it.
pub(super) struct Peer {
    /// End when the worker is gone.
    pub(super) lines: Lines,
    pub(super) out: Outbound,
    /// Closes with the connection, once a closed `out` is empty. `None` where
    /// nothing has to carry it.
    pub(super) sent: Option<flume::Receiver<Infallible>>,
    /// The bytes that came so far, those of a line that is not whole yet too.
    pub(super) received: Arc<AtomicU64>,
}

/// The two ends of a connection inside one process. It is never cut.
#[cfg(debug_assertions)]
pub(super) fn in_process(id: ClientId, name: &str) -> (Connection, Peer) {
    let (to_client, from_worker) = outbound(usize::MAX);
    let (to_worker, from_client) = outbound(usize::MAX);
    let connection = Connection {
        id,
        name: name.to_owned(),
        owner: false,
        lines: from_client,
        out: to_client,
    };
    let peer = Peer {
        lines: from_worker,
        out: to_worker,
        sent: None,
        received: Arc::default(),
    };
    (connection, peer)
}

/// A connection whose lines a test reads and writes itself.
#[cfg(test)]
pub(super) fn raw(lines: flume::Receiver<String>, out: flume::Sender<String>) -> (Lines, Outbound) {
    let gauge = Gauge::new(usize::MAX, usize::MAX);
    (Lines { lines, gauge: None }, Outbound { lines: out, gauge })
}
