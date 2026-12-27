//! Where the parts of a session are on screen. Every TUI that shows a session asks here, so that
//! none of them has rules of its own for it.

use makima_lua::Split;
use ratatui::layout::{Constraint, Layout, Rect};

use super::bar::BarRows;
use super::lua_float::FloatManager;
use super::queue_panel;
use super::split_layout::{MIN_CHAT_ROWS, SplitLayout, SplitReq, carve};

/// The rows that something needs for this many columns.
pub type Rows<'a> = &'a dyn Fn(u16) -> u16;

/// What is below the conversation.
pub enum Bottom<'a> {
    /// Something that takes the keys of the field, in its place. Windows below step aside.
    Permission(Rows<'a>),
    Form(Rows<'a>),
    /// It is below the conversation and what is beside that, as a window of a plugin could be.
    Question(Rows<'a>),
    Field {
        /// How many messages wait.
        queued: usize,
        rows: Rows<'a>,
    },
}

/// What a session wants to show.
pub struct Wanted<'a> {
    pub bars: BarRows,
    /// Right above the bottom bar.
    pub hint_rows: u16,
    /// Between the conversation and what is below it.
    pub note_rows: Rows<'a>,
    pub bottom: Bottom<'a>,
    /// A window below the conversation waits, and has no room yet.
    pub hides_below: bool,
}

pub struct SessionLayout {
    pub bar_top: Rect,
    /// Everything between the bars.
    pub content: Rect,
    pub hint: Rect,
    pub bar_bottom: Rect,
    pub splits: SplitLayout,
    pub messages: Rect,
    pub notes: Rect,
    /// All that is below the conversation. The next three are in it, and have no room while
    /// something [takes the place](Self::is_taken) of the field.
    pub bottom: Rect,
    pub queue: Rect,
    /// Windows of plugins above the field, each with its number.
    pub panels: Vec<(usize, Rect)>,
    pub input: Rect,
    pub is_taken: bool,
}

impl SessionLayout {
    pub fn of(area: Rect, wanted: &Wanted<'_>, floats: &FloatManager) -> Self {
        // The bars go over the whole width, so the splits only deal with what is between them.
        let [bar_top, content, hint, bar_bottom] = Layout::vertical([
            Constraint::Length(u16::from(wanted.bars.top)),
            Constraint::Min(1),
            Constraint::Length(wanted.hint_rows),
            Constraint::Length(u16::from(wanted.bars.bottom)),
        ])
        .areas(area);

        let takes_below = matches!(&wanted.bottom, Bottom::Permission(_) | Bottom::Question(_));
        let takes_below = takes_below || wanted.hides_below;
        let reqs = floats.split_reqs(content).into_iter();
        let reqs = reqs.filter(|req| !(takes_below && req.split == Split::Below));
        let mut reqs: Vec<SplitReq> = reqs.collect();
        if let Bottom::Question(rows) = &wanted.bottom {
            // The columns at the sides are carved first.
            let width = carve(content, &reqs).inner.width;
            reqs.push(SplitReq {
                split: Split::Below,
                extent: rows(width),
            });
        }
        let splits = carve(content, &reqs);
        let inner = splits.inner;

        let has_below = splits.rect(Split::Below).is_some();
        let is_form = matches!(&wanted.bottom, Bottom::Permission(_) | Bottom::Form(_));
        let is_taken = is_form || has_below;
        let panel_reqs = match is_taken {
            true => Vec::new(),
            false => floats.panel_reqs(),
        };
        let mut queue_rows = 0;
        let note_rows = (wanted.note_rows)(inner.width);
        let most = inner.height.saturating_sub(MIN_CHAT_ROWS + note_rows);
        let bottom_rows = match &wanted.bottom {
            Bottom::Permission(rows) => rows(inner.width).min(most),
            _ if has_below => 0,
            Bottom::Form(rows) => rows(inner.width).min(most),
            Bottom::Question(_) => 0,
            Bottom::Field { queued, rows } => {
                queue_rows = queue_panel::height(*queued);
                let panel_rows: u16 = panel_reqs.iter().map(|(_, rows)| *rows).sum();
                queue_rows + panel_rows + rows(inner.width).min(most)
            }
        };
        let [messages, notes, bottom] = Layout::vertical([
            Constraint::Min(1),
            Constraint::Length(note_rows),
            Constraint::Length(bottom_rows),
        ])
        .areas(inner);

        let mut rows = vec![Constraint::Length(queue_rows)];
        rows.extend(panel_reqs.iter().map(|(_, rows)| Constraint::Length(*rows)));
        rows.push(Constraint::Min(1));
        let areas = Layout::vertical(rows).split(bottom);
        let panels = panel_reqs.iter().zip(&areas[1..]);
        Self {
            bar_top,
            content,
            hint,
            bar_bottom,
            splits,
            messages,
            notes,
            bottom,
            queue: areas[0],
            panels: panels.map(|((panel, _), area)| (*panel, *area)).collect(),
            input: areas[areas.len() - 1],
            is_taken,
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const AREA: Rect = Rect::new(0, 3, 80, 40);
    const QUEUED: usize = 2;
    const ROWS: Rows<'_> = &|_| 5;

    fn layout(bottom: Bottom<'_>, notes: u16) -> SessionLayout {
        let wanted = Wanted {
            bars: BarRows {
                top: true,
                bottom: true,
            },
            hint_rows: 1,
            note_rows: &|_| notes,
            bottom,
            hides_below: false,
        };
        SessionLayout::of(AREA, &wanted, &FloatManager::new())
    }

    /// Nothing overlaps and no row is left over, whatever is below the conversation.
    #[test_case(Bottom::Field { queued: QUEUED, rows: ROWS }, false ; "the_field")]
    #[test_case(Bottom::Permission(ROWS), true ; "a_permission")]
    #[test_case(Bottom::Form(ROWS), true ; "a_form")]
    #[test_case(Bottom::Question(ROWS), true ; "a_question")]
    fn every_row_has_its_place(bottom: Bottom<'_>, is_taken: bool) {
        let shown = layout(bottom, 2);
        assert_eq!(shown.is_taken, is_taken);
        let below = shown.splits.rect(Split::Below).unwrap_or_default();
        let parts = [
            shown.bar_top,
            shown.messages,
            shown.notes,
            shown.queue,
            shown.input,
            below,
            shown.hint,
            shown.bar_bottom,
        ];
        let mut row = AREA.y;
        for part in parts.into_iter().filter(|part| part.height > 0) {
            assert_eq!(part.y, row);
            row = part.bottom();
        }
        assert_eq!(row, AREA.bottom());
    }

    #[test]
    fn the_conversation_keeps_its_rows() {
        let shown = layout(Bottom::Form(&|_| u16::MAX), 3);
        assert_eq!(shown.messages.height, MIN_CHAT_ROWS);
        assert_eq!(shown.notes.height, 3);
    }
}
