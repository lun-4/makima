//! An image of the prompt in a window, as large as the window lets it be.

use crossterm::event::{KeyCode, KeyEvent};
use makima_lua::{WindowKind, WindowSize};
use makima_providers::ImageSource;
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::Line;
use ratatui::widgets::Paragraph;
use ratatui_image::picker::Picker;

use crate::components::Overlay;
use crate::components::modal::{CHROME_LINES, Modal};
use crate::repaint::{Cadence, Dirty};
use crate::terminal_image::{self, InlineImage};
use crate::theme;

const DECODING: &str = "Decoding…";
const NO_GRAPHICS: &str = "No pixels here: the terminal draws none, or ui.inline_images is off.";
const FAILED: &str = "The image could not be decoded.";
/// Of the rows of the terminal, what the image may take at most, as the
/// window does.
const MAX_ROWS_PERCENT: u32 = 70;
const PERCENT: u32 = 100;

struct Shown {
    title: String,
    source: ImageSource,
    size: WindowSize,
    /// With the rows it was made for.
    image: Option<(u16, InlineImage)>,
}

pub struct ImageViewer {
    shown: Option<Shown>,
    inline_images: bool,
    picker: Option<Picker>,
    generation: u64,
}

impl ImageViewer {
    pub fn new(inline_images: bool) -> Self {
        Self {
            shown: None,
            inline_images,
            picker: terminal_image::picker(inline_images),
            generation: terminal_image::generation(),
        }
    }

    pub fn open(&mut self, source: ImageSource, title: String) {
        self.shown = Some(Shown {
            title: format!(" {title} "),
            source,
            size: WindowSize::new(WindowKind::Dialog),
            image: None,
        });
    }

    pub fn handle_key(&mut self, key: KeyEvent) {
        if matches!(
            key.code,
            KeyCode::Esc | KeyCode::Enter | KeyCode::Char('q' | ' ')
        ) {
            self.close();
        }
    }

    pub fn poll(&mut self) -> Dirty {
        if terminal_image::generation() != self.generation {
            self.generation = terminal_image::generation();
            self.picker = terminal_image::picker(self.inline_images);
            if let Some(shown) = &mut self.shown {
                shown.image = None;
            }
            return Dirty::YES;
        }
        let image = self.shown.as_mut().and_then(|shown| shown.image.as_mut());
        image.map_or(Dirty::NO, |(_, image)| image.poll())
    }

    /// Draws the window on {area}, and gives where it is.
    pub fn view(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        let Some(shown) = &mut self.shown else {
            return Rect::default();
        };
        let width = Modal::inner_width(area);
        let rows = u32::from(area.height) * MAX_ROWS_PERCENT / PERCENT;
        let rows = (rows as u16).saturating_sub(CHROME_LINES);
        if shown
            .image
            .as_ref()
            .is_none_or(|(made_for, _)| *made_for != rows)
        {
            let image = InlineImage::new(shown.source.clone(), None, rows.max(1));
            shown.image = Some((rows, image));
        }
        let Some((_, image)) = &mut shown.image else {
            return Rect::default();
        };
        if let Some(picker) = &self.picker {
            image.prepare(picker, width);
        }
        let note = match (&self.picker, image.protocol(width)) {
            (None, _) => Some(NO_GRAPHICS),
            (Some(_), Some(_)) => None,
            (Some(_), None) if image.is_pending() => Some(DECODING),
            (Some(_), None) => Some(FAILED),
        };
        let content_rows = match note {
            Some(_) => 1,
            None => image.height(),
        };
        let modal = Modal {
            title: &shown.title,
            size: &mut shown.size,
        };
        let (popup, inner) = modal.render(frame, area, content_rows.into());
        match note {
            Some(note) => {
                let line = Line::styled(note, theme::current().tool_dim);
                frame.render_widget(Paragraph::new(line).centered(), inner);
            }
            None => {
                let picture_width = image
                    .protocol(width)
                    .map_or(width, |protocol| protocol.size().width);
                let left = inner.width.saturating_sub(picture_width) / 2;
                let picture = Rect {
                    x: inner.x + left,
                    width: picture_width.min(inner.width),
                    ..inner
                };
                image.draw(width, frame, picture);
            }
        }
        popup
    }
}

impl Overlay for ImageViewer {
    fn is_open(&self) -> bool {
        self.shown.is_some()
    }

    fn close(&mut self) {
        self.shown = None;
    }

    fn cadence(&self) -> Cadence {
        let image = self.shown.as_ref().and_then(|shown| shown.image.as_ref());
        Cadence::when(
            image.is_some_and(|(_, image)| image.is_pending()),
            Cadence::PENDING,
        )
    }
}
