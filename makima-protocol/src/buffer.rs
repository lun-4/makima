//! Styled text and the buffers a worker owns. A client gets a snapshot first
//! and line diffs after it.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::key::is_false;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    pub spans: Vec<Span>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Span {
    pub text: String,
    #[serde(default, skip_serializing_if = "Style::is_default")]
    pub style: Style,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Style {
    #[default]
    Default,
    /// A name the client looks up in its own theme.
    Named(String),
    Inline(InlineStyle),
}

impl Style {
    fn is_default(&self) -> bool {
        *self == Self::Default
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InlineStyle {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fg: Option<(u8, u8, u8)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bg: Option<(u8, u8, u8)>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub bold: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub italic: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub underline: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub dim: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub strikethrough: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub reversed: bool,
}

/// A whole buffer. Lines are shared, so applying a diff copies no text.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BufferSnapshot {
    pub version: u64,
    pub lines: Vec<Arc<Line>>,
}

/// Turns the buffer at version `base` into the one at `version`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BufferDiff {
    pub base: u64,
    pub version: u64,
    /// In ascending order and without overlap, all in base line numbers.
    pub splices: Vec<Splice>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Splice {
    pub start: usize,
    pub delete: usize,
    pub insert: Vec<Arc<Line>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BufferUpdate {
    Snapshot(BufferSnapshot),
    Diff(BufferDiff),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ApplyError {
    #[error("the diff is based on version {base}, but the buffer is at version {current}")]
    WrongBase { base: u64, current: u64 },
    #[error("the splice at line {start} overlaps the one before it or leaves the buffer")]
    BadSplice { start: usize },
}

/// Lines outside the common head and tail are compared pairwise when their
/// count did not change, so a repaint of a few scattered rows sends only
/// those rows. Otherwise they travel as one splice.
pub fn diff(old: &BufferSnapshot, new: &BufferSnapshot) -> BufferDiff {
    let same = |(a, b): &(&Arc<Line>, &Arc<Line>)| a == b;
    let head = old.lines.iter().zip(&new.lines).take_while(same).count();
    let (old_rest, new_rest) = (&old.lines[head..], &new.lines[head..]);
    let tail = old_rest
        .iter()
        .rev()
        .zip(new_rest.iter().rev())
        .take_while(same)
        .count();
    let removed = &old_rest[..old_rest.len() - tail];
    let inserted = &new_rest[..new_rest.len() - tail];
    BufferDiff {
        base: old.version,
        version: new.version,
        splices: if removed.len() == inserted.len() {
            changed_runs(head, removed, inserted)
        } else {
            vec![Splice {
                start: head,
                delete: removed.len(),
                insert: inserted.to_vec(),
            }]
        },
    }
}

fn changed_runs(offset: usize, old: &[Arc<Line>], new: &[Arc<Line>]) -> Vec<Splice> {
    let mut splices: Vec<Splice> = Vec::new();
    for (index, (_, line)) in old
        .iter()
        .zip(new)
        .enumerate()
        .filter(|(_, (old, new))| old != new)
    {
        let row = offset + index;
        match splices.last_mut() {
            Some(run) if run.start + run.delete == row => {
                run.delete += 1;
                run.insert.push(Arc::clone(line));
            }
            _ => splices.push(Splice {
                start: row,
                delete: 1,
                insert: vec![Arc::clone(line)],
            }),
        }
    }
    splices
}

pub fn apply(old: &BufferSnapshot, diff: &BufferDiff) -> Result<BufferSnapshot, ApplyError> {
    if diff.base != old.version {
        return Err(ApplyError::WrongBase {
            base: diff.base,
            current: old.version,
        });
    }
    let mut lines = old.lines.clone();
    splice(&mut lines, &diff.splices, Arc::clone)?;
    Ok(BufferSnapshot {
        version: diff.version,
        lines,
    })
}

/// Applies {splices} to {lines} in place, for a client that keeps its lines
/// in a type of its own. {convert} runs on the inserted lines only. On an
/// error, {lines} are as they were.
pub fn splice<T>(
    lines: &mut Vec<T>,
    splices: &[Splice],
    convert: impl Fn(&Arc<Line>) -> T,
) -> Result<(), ApplyError> {
    let mut checked = 0;
    for Splice { start, delete, .. } in splices {
        checked = start
            .checked_add(*delete)
            .filter(|end| *start >= checked && *end <= lines.len())
            .ok_or(ApplyError::BadSplice { start: *start })?;
    }
    // Backwards, so the base line numbers of the splices left stay right.
    for splice in splices.iter().rev() {
        let replaced = splice.start..splice.start + splice.delete;
        lines.splice(replaced, splice.insert.iter().map(&convert));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use proptest::collection::vec;
    use proptest::prelude::{Strategy, any, prop_assert_eq, proptest};
    use test_case::test_case;

    use super::{ApplyError, BufferDiff, BufferSnapshot, Line, Span, Splice, Style, apply, diff};

    const VERSION: u64 = 4;

    fn snapshot(version: u64, rows: &[u8]) -> BufferSnapshot {
        BufferSnapshot {
            version,
            lines: rows
                .iter()
                .map(|row| {
                    Line {
                        spans: vec![Span {
                            text: row.to_string(),
                            style: Style::Default,
                        }],
                    }
                    .into()
                })
                .collect(),
        }
    }

    /// Few distinct rows, so generated buffers share heads, tails and rows.
    fn buffer() -> impl Strategy<Value = BufferSnapshot> {
        (any::<u64>(), vec(0..4u8, 0..12)).prop_map(|(version, rows)| snapshot(version, &rows))
    }

    proptest! {
        #[test]
        fn applying_a_diff_gives_the_new_buffer(old in buffer(), new in buffer()) {
            prop_assert_eq!(apply(&old, &diff(&old, &new)), Ok(new));
        }
    }

    #[test]
    fn scattered_changes_send_only_the_changed_rows() {
        let change = diff(
            &snapshot(VERSION, &[0, 1, 2, 3, 4, 5]),
            &snapshot(VERSION + 1, &[0, 9, 2, 3, 8, 5]),
        );
        let touched: Vec<_> = change
            .splices
            .iter()
            .map(|splice| (splice.start, splice.delete, splice.insert.len()))
            .collect();
        assert_eq!(touched, [(1, 1, 1), (4, 1, 1)]);
    }

    #[test]
    fn a_diff_for_another_version_is_refused() {
        let old = snapshot(VERSION, &[1]);
        let change = diff(&old, &snapshot(VERSION + 1, &[2]));
        let moved_on = snapshot(VERSION + 1, &[1]);
        assert_eq!(
            apply(&moved_on, &change),
            Err(ApplyError::WrongBase {
                base: VERSION,
                current: VERSION + 1,
            })
        );
    }

    #[test_case(&[(3, 0)], 3 ; "starts_past_the_end")]
    #[test_case(&[(1, 2)], 1 ; "deletes_past_the_end")]
    #[test_case(&[(1, usize::MAX)], 1 ; "overflowing_end")]
    #[test_case(&[(0, 2), (1, 0)], 1 ; "overlap")]
    fn a_splice_outside_the_buffer_is_refused(splices: &[(usize, usize)], start: usize) {
        let change = BufferDiff {
            base: VERSION,
            version: VERSION + 1,
            splices: splices
                .iter()
                .map(|&(start, delete)| Splice {
                    start,
                    delete,
                    insert: Vec::new(),
                })
                .collect(),
        };
        assert_eq!(
            apply(&snapshot(VERSION, &[1, 2]), &change),
            Err(ApplyError::BadSplice { start })
        );
    }
}
