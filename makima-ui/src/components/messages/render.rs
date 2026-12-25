use std::mem;

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::Line;
use ratatui::widgets::{Paragraph, Wrap};
use ratatui_image::{
    Image,
    picker::Picker,
    sliced::{SignedPosition, SlicedImage, SlicedProtocol},
};

use super::mark::{GUTTER, Mark};
use crate::components::scrollbar::saturating_u16;
use crate::terminal_image::InlineImage;
use crate::wrap;

pub(super) struct RenderCursor {
    skip: u32,
    y: u16,
    bottom: u16,
    /// Where text goes. The gutter is the columns to its left.
    viewport: Rect,
}

/// How a segment is drawn, besides its lines.
#[derive(Clone, Copy, Default)]
pub(super) struct Decor {
    pub mark: Option<Mark>,
    pub style: Option<Style>,
    pub highlight: bool,
    /// Columns the segment starts right of the viewport's edge.
    pub indent: u16,
}

fn indented(viewport: Rect, indent: u16) -> Rect {
    Rect {
        x: viewport.x.saturating_add(indent),
        width: viewport.width.saturating_sub(indent),
        ..viewport
    }
}

impl RenderCursor {
    pub fn new(scroll_top: u32, viewport: Rect) -> Self {
        Self {
            skip: scroll_top,
            y: viewport.y,
            bottom: viewport.y + viewport.height,
            viewport,
        }
    }

    pub fn past_bottom(&self) -> bool {
        self.y >= self.bottom
    }

    /// The rows to leave out at the top of an item of `height` rows, or `None`
    /// when the whole item is scrolled past.
    fn skip_into(&mut self, height: u32) -> Option<u32> {
        if self.skip >= height {
            self.skip -= height;
            return None;
        }
        Some(mem::take(&mut self.skip))
    }

    /// How many of an item's `rows` fit below what is already drawn.
    fn visible_rows(&self, rows: u32) -> u16 {
        saturating_u16(rows).min(self.bottom.saturating_sub(self.y))
    }

    /// `visible` is false while an overlay covers the transcript. The encoded
    /// protocol is kept either way: releasing it here would re-decode and
    /// re-transmit every image each time a permission prompt opens and closes.
    pub fn render_image(
        &mut self,
        image: &mut InlineImage,
        picker: Option<&Picker>,
        visible: bool,
        indent: u16,
        frame: &mut Frame,
    ) {
        if self.past_bottom() {
            return;
        }
        let viewport = indented(self.viewport, indent);
        // Ask for the pixels before measuring: an image with no fallback row is
        // zero rows tall until its protocol lands, and the check below reads
        // zero rows as scrolled past, so it would never get around to asking.
        if let Some(picker) = picker.filter(|_| visible) {
            image.prepare(picker, viewport.width);
        }
        let height = image.height();
        let Some(protocol) = image.protocol(viewport.width) else {
            let fallback = image.fallback().map(Line::from);
            let decor = Decor {
                indent,
                ..Decor::default()
            };
            self.render(fallback.as_slice(), height.into(), decor, frame);
            return;
        };
        let Some(skip) = self.skip_into(height.into()) else {
            return;
        };
        let visible_rows = self.visible_rows(u32::from(height) - skip);
        let area = Rect::new(viewport.x, self.y, viewport.width, visible_rows);
        if let SlicedProtocol::Sliced(rows) = protocol {
            // Not `SlicedImage::new`: upstream renders `.skip(skip).take(len - drop)`
            // rows into `area`, which is `skip` rows too many when an image is
            // clipped at the top and the bottom at once, so it draws past `area`
            // into the segments below. Placing each row ourselves cannot overdraw.
            for (offset, row) in rows
                .iter()
                .skip(skip as usize)
                .take(visible_rows as usize)
                .enumerate()
            {
                frame.render_widget(
                    Image::new(row),
                    Rect::new(area.x, area.y + offset as u16, area.width, 1),
                );
            }
        } else {
            let position = SignedPosition::from((0, -(skip as i16)));
            frame.render_widget(SlicedImage::new(protocol, position), area);
        }
        self.y += visible_rows;
    }

    pub fn render(&mut self, lines: &[Line<'static>], h: u32, decor: Decor, frame: &mut Frame) {
        let Some(skip) = self.skip_into(h) else {
            return;
        };
        if self.past_bottom() {
            return;
        }
        let visible_h = self.visible_rows(h - skip);
        let viewport = indented(self.viewport, decor.indent);
        let seg_area = Rect::new(viewport.x, self.y, viewport.width, visible_h);
        let gutter = Rect {
            x: viewport.x.saturating_sub(GUTTER),
            width: GUTTER,
            ..seg_area
        };
        let left_of_text = Rect {
            x: self.viewport.x.saturating_sub(GUTTER),
            width: GUTTER + decor.indent,
            ..seg_area
        };
        let (visible, scroll) = wrap::window(lines, viewport.width, skip, visible_h);
        let mut lines = visible.to_vec();
        let mut base = decor.style.unwrap_or_default();
        if decor.highlight {
            base = base.add_modifier(Modifier::REVERSED);
        }
        frame.buffer_mut().set_style(left_of_text, base);
        if let Some(mark) = decor.mark {
            // Every line takes a row, so with all of `skip` left to scroll the
            // window starts at the first line.
            if u32::from(scroll) == skip
                && let Some(line) = lines.first_mut()
            {
                mark.paint_label(line);
            }
            if skip == 0 {
                frame.render_widget(mark.gutter(), gutter);
            }
        }
        frame.render_widget(
            Paragraph::new(lines)
                .wrap(Wrap { trim: false })
                .style(base)
                .scroll((scroll, 0)),
            seg_area,
        );
        self.y += visible_h;
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use base64::{Engine, engine::general_purpose::STANDARD};
    use color_eyre::eyre::Result;
    use image::{DynamicImage, ImageFormat, Rgba, RgbaImage};
    use makima_providers::{ImageMediaType, ImageSource};
    use ratatui::{Terminal, backend::TestBackend, layout::Rect};
    use ratatui_image::{
        FontSize,
        picker::{Picker, ProtocolType},
    };
    use test_case::test_case;

    use super::RenderCursor;
    use crate::terminal_image::InlineImage;

    const VIEWPORT: Rect = Rect::new(2, 2, 4, 2);
    const IMAGE_HEIGHT: u16 = 6;
    const TOP_SKIP: u16 = 2;
    const KITTY_RESTORE_CURSOR: &str = "\x1b[u";
    const OVERDRAW: &str = "a clipped image must not paint outside the viewport";
    const BLANK_ROW: &str = "every viewport row must get some of the image";
    const WRONG_ROW: &str = "the clipped rows must be the ones the full draw put there";

    #[test_case(ProtocolType::Iterm2; "iterm2")]
    #[test_case(ProtocolType::Kitty; "kitty")]
    #[test_case(ProtocolType::Halfblocks; "halfblocks")]
    fn image_clips_top_and_bottom(protocol: ProtocolType) -> Result<()> {
        #[allow(deprecated)]
        let mut picker = Picker::from_fontsize(FontSize::new(2, 2));
        picker.set_protocol_type(protocol);
        let pixels = RgbaImage::from_fn(8, 12, |_, y| Rgba([y as u8 * 20, 80, 160, 255]));
        let mut png = Cursor::new(Vec::new());
        DynamicImage::ImageRgba8(pixels).write_to(&mut png, ImageFormat::Png)?;
        let source = ImageSource::new(
            ImageMediaType::Png,
            STANDARD.encode(png.into_inner()).into(),
        );
        let mut image = InlineImage::new_prepared(source, &picker, VIEWPORT.width)?;
        assert_eq!(image.height(), IMAGE_HEIGHT);
        let mut terminal = Terminal::new(TestBackend::new(8, 8))?;
        let full_viewport = Rect {
            height: IMAGE_HEIGHT,
            ..VIEWPORT
        };
        let full = terminal
            .draw(|frame| {
                RenderCursor::new(0, full_viewport).render_image(
                    &mut image,
                    Some(&picker),
                    true,
                    0,
                    frame,
                );
            })?
            .buffer
            .clone();
        let mut cursor = RenderCursor::new(u32::from(TOP_SKIP), VIEWPORT);
        terminal.draw(|frame| {
            let before = frame.buffer_mut().clone();
            cursor.render_image(&mut image, Some(&picker), true, 0, frame);
            let after = frame.buffer_mut();
            for y in before.area.y..before.area.bottom() {
                for x in before.area.x..before.area.right() {
                    if !VIEWPORT.contains((x, y).into()) {
                        assert_eq!(after[(x, y)], before[(x, y)], "{OVERDRAW}");
                    }
                }
            }
            for y in VIEWPORT.y..VIEWPORT.bottom() {
                assert!(
                    (VIEWPORT.x..VIEWPORT.right()).any(|x| after[(x, y)] != before[(x, y)]),
                    "{BLANK_ROW}"
                );
                for x in VIEWPORT.x..VIEWPORT.right() {
                    // Kitty packs a row into one cell and ends it by restoring
                    // the cursor to the far corner of the area it drew into, so
                    // that tail differs between a 6 row draw and a 2 row one.
                    // Everything before it describes the image.
                    if protocol == ProtocolType::Kitty && x == VIEWPORT.x {
                        assert_eq!(
                            after[(x, y)].symbol().split(KITTY_RESTORE_CURSOR).next(),
                            full[(x, y + TOP_SKIP)]
                                .symbol()
                                .split(KITTY_RESTORE_CURSOR)
                                .next(),
                            "{WRONG_ROW}"
                        );
                    } else {
                        assert_eq!(after[(x, y)], full[(x, y + TOP_SKIP)], "{WRONG_ROW}");
                    }
                }
            }
        })?;
        assert_eq!(cursor.skip, 0);
        assert_eq!(cursor.y, VIEWPORT.bottom());
        assert!(cursor.past_bottom());
        Ok(())
    }
}
