//! Styled text that a worker draws and changes: a snapshot first, and line diffs after it. A diff
//! that does not fit asks for a snapshot, once.

use makima_json::from_str;
use serde::Serialize;

use crate::{
    part::json,
    values::Raw,
    wire::{Buffer, BufferUpdate, Splice},
};

/// A buffer of which changes come.
#[derive(Default)]
pub(crate) struct Followed {
    buffer: Option<Buffer>,
    /// A snapshot is on its way, and no diff fits before it.
    is_resyncing: bool,
}

/// In the shape of `makima_protocol::buffer::BufferSnapshot`.
#[derive(Serialize)]
struct Styled<'a> {
    version: u64,
    lines: Vec<&'a Raw>,
}

impl Followed {
    pub(crate) fn get(&self) -> Option<&Buffer> {
        self.buffer.as_ref()
    }

    pub(crate) fn draw(&mut self, buffer: Buffer) {
        self.buffer = Some(buffer);
        self.is_resyncing = false;
    }

    /// Whether a snapshot has to be asked for.
    #[must_use]
    pub(crate) fn update(&mut self, update: BufferUpdate) -> bool {
        match update {
            BufferUpdate::Snapshot { version, lines } => self.draw(Buffer { version, lines }),
            BufferUpdate::Diff {
                base,
                version,
                splices,
            } if !self.is_resyncing => {
                let buffer = self.buffer.as_mut().filter(|it| it.version == base);
                let Some(buffer) = buffer.filter(|it| do_fit(&splices, it.lines.len())) else {
                    self.is_resyncing = true;
                    return true;
                };
                buffer.version = version;
                // Backwards, so that the line numbers of the splices that are left stay right.
                for splice in splices.into_iter().rev() {
                    let start = splice.start as usize;
                    let end = start + splice.delete as usize;
                    buffer.lines.splice(start..end, splice.insert);
                }
            }
            BufferUpdate::Diff { .. } | BufferUpdate::Unknown => {}
        }
        false
    }

    /// The link is gone, and so is the snapshot.
    pub(crate) fn lost(&mut self) {
        self.is_resyncing = false;
    }
}

/// They are in ascending order and do not overlap, all in line numbers of the buffer.
fn do_fit(splices: &[Splice], lines: usize) -> bool {
    let mut least = 0;
    splices.iter().all(|splice| {
        let start = u64::from(splice.start);
        let is_behind = start >= least;
        least = start + u64::from(splice.delete);
        is_behind && usize::try_from(least).is_ok_and(|end| end <= lines)
    })
}

impl Buffer {
    pub(crate) fn is_blank(&self) -> bool {
        self.lines.iter().all(|line| line.text.trim().is_empty())
    }

    pub(crate) fn plain(&self) -> String {
        let lines: Vec<&str> = self.lines.iter().map(|line| line.text.as_str()).collect();
        lines.join("\n")
    }

    pub(crate) fn styled(&self) -> Option<Raw> {
        let styled = Styled {
            version: self.version,
            lines: self.lines.iter().map(|line| &line.styled).collect(),
        };
        from_str(&json(&styled)).ok()
    }
}
