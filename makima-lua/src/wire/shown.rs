//! Buffers on both ends: what the worker knows its client shows, and the
//! client's copy that the UI draws.

use std::sync::Arc;

use makima_agent::{SharedBuf, SnapshotLine};
use makima_protocol::buffer::{
    ApplyError, BufferDiff, BufferSnapshot, BufferUpdate, Splice, diff, splice,
};

use super::convert::{snapshot_line, wire_lines};

/// Moves {shown} on to {lines} and answers what changed, if anything did.
pub(super) fn advance(shown: &mut BufferSnapshot, lines: &[SnapshotLine]) -> Option<BufferDiff> {
    let next = BufferSnapshot {
        version: shown.version + 1,
        lines: wire_lines(&shown.lines, lines),
    };
    let change = diff(shown, &next);
    if change.splices.is_empty() {
        return None;
    }
    *shown = next;
    Some(change)
}

pub(super) struct ShownBuffer {
    buf: Arc<SharedBuf>,
    /// The version `buf` shows, `None` while a fresh snapshot is on its way.
    version: Option<u64>,
    previous: Option<Previous>,
}

/// The lines shown before the current ones, and what turned them into those.
/// Once the UI has moved on to the current lines, the next diff edits these
/// instead of copying a whole buffer.
struct Previous {
    lines: Arc<Vec<SnapshotLine>>,
    splices: Vec<Splice>,
}

impl ShownBuffer {
    pub(super) fn new(snapshot: &BufferSnapshot) -> Self {
        let mut shown = Self {
            buf: Arc::new(SharedBuf::new()),
            version: None,
            previous: None,
        };
        shown.reset(snapshot);
        shown
    }

    /// What the UI draws.
    pub(super) fn lines(&self) -> Arc<SharedBuf> {
        Arc::clone(&self.buf)
    }

    /// `None` while a fresh snapshot is on its way.
    pub(super) fn version(&self) -> Option<u64> {
        self.version
    }

    /// After an error every diff is ignored until a fresh snapshot comes,
    /// which the caller has to ask for.
    pub(super) fn update(&mut self, update: BufferUpdate) -> Result<(), ApplyError> {
        match update {
            BufferUpdate::Snapshot(snapshot) => self.reset(&snapshot),
            BufferUpdate::Diff(diff) => {
                if let Err(error) = self.apply(diff) {
                    self.version = None;
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn reset(&mut self, snapshot: &BufferSnapshot) {
        self.buf.set_lines(
            snapshot
                .lines
                .iter()
                .map(|line| snapshot_line(line))
                .collect(),
        );
        self.previous = None;
        self.version = Some(snapshot.version);
    }

    /// Ignores the diff while a snapshot is on its way: it was sent before
    /// the worker heard of the problem, and the snapshot includes it.
    fn apply(&mut self, diff: BufferDiff) -> Result<(), ApplyError> {
        let Some(current) = self.version else {
            return Ok(());
        };
        let BufferDiff {
            base,
            version,
            splices,
        } = diff;
        if base != current {
            return Err(ApplyError::WrongBase { base, current });
        }
        let shown = self.buf.read();
        let reused = self.previous.take().and_then(|previous| {
            let mut lines = Arc::try_unwrap(previous.lines).ok()?;
            splice(&mut lines, &previous.splices, |line| snapshot_line(line)).ok()?;
            Some(lines)
        });
        let mut lines = reused.unwrap_or_else(|| shown.as_ref().clone());
        splice(&mut lines, &splices, |line| snapshot_line(line))?;
        // Converting most lines a second time costs more than one copy.
        let inserted: usize = splices.iter().map(|splice| splice.insert.len()).sum();
        self.previous = (inserted < lines.len() / 2).then_some(Previous {
            lines: shown,
            splices,
        });
        self.buf.set_lines(lines);
        self.version = Some(version);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use makima_protocol::buffer::Line;
    use proptest::collection::vec;
    use proptest::prelude::{any, prop_assert_eq, proptest};

    use super::*;

    fn lines(rows: &[u8]) -> Vec<SnapshotLine> {
        rows.iter()
            .map(|row| SnapshotLine::plain(row.to_string()))
            .collect()
    }

    /// A shown window and the worker's idea of it.
    struct Fixture {
        window: ShownBuffer,
        sent: BufferSnapshot,
    }

    impl Fixture {
        fn new(rows: &[u8]) -> Self {
            let sent = BufferSnapshot {
                version: 0,
                lines: wire_lines(&[], &lines(rows)),
            };
            let window = ShownBuffer::new(&sent);
            Self { window, sent }
        }

        fn show(&mut self, rows: &[u8]) {
            let known: &[Arc<Line>] = &self.sent.lines;
            let next = BufferSnapshot {
                version: self.sent.version + 1,
                lines: wire_lines(known, &lines(rows)),
            };
            self.window.apply(diff(&self.sent, &next)).unwrap();
            self.sent = next;
        }
    }

    proptest! {
        /// The UI may take the new lines after any update or keep drawing
        /// older ones, which must not change under it.
        #[test]
        fn diffs_never_touch_the_lines_the_ui_draws(
            updates in vec((vec(0..4u8, 0..8), any::<bool>()), 0..12),
        ) {
            let mut fixture = Fixture::new(&[1, 2]);
            let mut drawn = fixture.window.buf.read();
            let mut drawn_rows = vec![1, 2];
            for (rows, ui_reads) in updates {
                fixture.show(&rows);
                prop_assert_eq!(fixture.window.buf.read(), Arc::new(lines(&rows)));
                prop_assert_eq!(drawn.as_ref(), &lines(&drawn_rows));
                if ui_reads {
                    drawn = fixture.window.buf.read();
                    drawn_rows = rows;
                }
            }
        }
    }

    #[test]
    fn a_ui_that_keeps_up_costs_no_copy() {
        let mut fixture = Fixture::new(&[1, 2, 3, 4]);
        fixture.show(&[1, 0, 3, 4]);
        let untouched = fixture.window.buf.read()[0].spans.as_ptr();
        fixture.show(&[1, 5, 3, 4]);
        fixture.show(&[1, 6, 3, 4]);
        assert_eq!(fixture.window.buf.read()[0].spans.as_ptr(), untouched);
    }
}
