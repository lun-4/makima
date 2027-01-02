//! The images of the prompt, above its text: thumbnails three rows tall where
//! the terminal draws pixels, and chips like `[1 shot.png 1280×720 240.0 KiB ×]`
//! where it does not. A click on one opens it, one on `×` takes it away.

use std::io::Cursor;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use image::ImageReader;
use makima_providers::ImageSource;
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use ratatui_image::picker::Picker;
use unicode_width::UnicodeWidthStr;

use crate::animation::{animation_elapsed_ms, spinner_str};
use crate::click::{ClickTarget, HitTarget};
use crate::repaint::Dirty;
use crate::size::format_size;
use crate::terminal_image::{self, InlineImage};
use crate::theme;

pub const THUMBNAIL_ROWS: u16 = 3;
/// A wide image three rows tall is no wider than this.
const THUMBNAIL_COLUMNS: u16 = 12;
/// Where a thumbnail goes while it is decoded.
const PLACEHOLDER_COLUMNS: u16 = 6;
const PLACEHOLDER: &str = "···";
const UNNAMED: &str = "image";
const MIME_PREFIX: &str = "image/";
const REMOVE: &str = "×";
const GAP: u16 = 1;
/// Base64 chars read to learn the size of an image, enough for the header of
/// every format that is taken.
const HEADER_CHARS: usize = 256 * 1024;

struct Thumbnail {
    source: ImageSource,
    name: String,
    size: Option<(u32, u32)>,
    image: InlineImage,
}

impl Thumbnail {
    fn new(source: ImageSource, name: String) -> Self {
        Self {
            size: pixel_size(&source),
            image: InlineImage::new(source.clone(), None, THUMBNAIL_ROWS),
            source,
            name,
        }
    }
}

/// What a chip says before its `×`.
fn label(number: usize, name: &str, size: Option<(u32, u32)>, source: &ImageSource) -> String {
    let bytes = format_size(encoded_bytes(source));
    match size {
        Some((width, height)) => format!("[{number} {name} {width}×{height} {bytes} "),
        None => format!("[{number} {name} {bytes} "),
    }
}

/// The name of an image that came with none.
fn unnamed(source: &ImageSource) -> String {
    let kind = source.media_type.mime().trim_start_matches(MIME_PREFIX);
    format!("{UNNAMED}.{kind}")
}

/// One chip on one row, in columns from the left.
struct Chip {
    row: u16,
    x: u16,
    spans: Vec<Span<'static>>,
    /// The columns of the label and of the `×`, and what they are.
    hits: Vec<(u16, u16, ClickTarget)>,
}

pub struct ImageStrip {
    thumbnails: Vec<Thumbnail>,
    inline_images: bool,
    picker: Option<Picker>,
    generation: u64,
    focus: Option<usize>,
    hits: Vec<HitTarget>,
}

impl ImageStrip {
    pub fn new(inline_images: bool) -> Self {
        Self {
            thumbnails: Vec::new(),
            inline_images,
            picker: terminal_image::picker(inline_images),
            generation: terminal_image::generation(),
            focus: None,
            hits: Vec::new(),
        }
    }

    /// Without a terminal that draws pixels, every image is a chip.
    #[cfg(test)]
    pub(crate) fn with_picker(picker: Option<Picker>) -> Self {
        Self {
            picker,
            ..Self::new(false)
        }
    }

    pub fn name(&mut self, source: &ImageSource, name: String) {
        match self.thumbnails.iter_mut().find(|it| it.source == *source) {
            Some(thumbnail) => thumbnail.name = name,
            None => self.thumbnails.push(Thumbnail::new(source.clone(), name)),
        }
    }

    pub fn name_of(&self, source: &ImageSource) -> Option<&str> {
        let thumbnail = self.thumbnails.iter().find(|it| it.source == *source);
        thumbnail.map(|it| it.name.as_str())
    }

    /// Knows each of {images}, and forgets the others when {forget} says so.
    /// The focus stays on an image that is there.
    pub fn sync(&mut self, images: &[ImageSource], forget: bool) {
        if forget {
            self.thumbnails.retain(|it| images.contains(&it.source));
        }
        for source in images {
            if !self.thumbnails.iter().any(|it| it.source == *source) {
                self.thumbnails
                    .push(Thumbnail::new(source.clone(), unnamed(source)));
            }
        }
        self.focus = self.focus.filter(|&index| index < images.len());
    }

    pub fn focus(&self) -> Option<usize> {
        self.focus
    }

    pub fn unfocus(&mut self) -> bool {
        self.focus.take().is_some()
    }

    /// Moves the focus one image to the left or right of {count}. Left of
    /// none is the last one, right of the last is none.
    pub fn move_focus(&mut self, left: bool, count: usize) -> bool {
        if count == 0 {
            return false;
        }
        self.focus = match (self.focus, left) {
            (None, true) => Some(count - 1),
            (None, false) => return false,
            (Some(index), true) => Some(index.saturating_sub(1)),
            (Some(index), false) => (index + 1 < count).then_some(index + 1),
        };
        true
    }

    /// Rows the strip takes at {width} for {images} and the {loading} names.
    pub fn height(&self, images: &[ImageSource], loading: &[String], width: u16) -> u16 {
        if images.is_empty() && loading.is_empty() {
            return 0;
        }
        if self.picker.is_some() {
            return THUMBNAIL_ROWS;
        }
        self.chips(images, loading, width)
            .last()
            .map_or(0, |chip| chip.row + 1)
    }

    pub fn render(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        images: &[ImageSource],
        loading: &[String],
    ) {
        self.hits.clear();
        if area.is_empty() {
            return;
        }
        if self.picker.is_some() {
            self.render_thumbnails(frame, area, images, loading);
        } else {
            self.render_chips(frame, area, images, loading);
        }
    }

    pub fn hits(&self) -> Vec<HitTarget> {
        self.hits.clone()
    }

    pub fn poll(&mut self) -> Dirty {
        if terminal_image::generation() != self.generation {
            self.generation = terminal_image::generation();
            self.picker = terminal_image::picker(self.inline_images);
            self.thumbnails.iter_mut().for_each(|it| it.image.release());
            return Dirty::YES;
        }
        Dirty::any(self.thumbnails.iter_mut().map(|it| it.image.poll()))
    }

    pub fn is_decoding(&self) -> bool {
        self.thumbnails.iter().any(|it| it.image.is_pending())
    }

    fn thumbnail(&self, source: &ImageSource) -> Option<&Thumbnail> {
        self.thumbnails.iter().find(|it| it.source == *source)
    }

    fn chips(&self, images: &[ImageSource], loading: &[String], width: u16) -> Vec<Chip> {
        let t = theme::current();
        let mut chips = Vec::new();
        let (mut row, mut x) = (0, 0);
        let mut place = |chip_width: u16| {
            if x > 0 && x + chip_width > width {
                (row, x) = (row + 1, 0);
            }
            let at = (row, x);
            x += chip_width + GAP;
            at
        };
        for (index, source) in images.iter().enumerate() {
            // Known once it is drawn, which comes after its first measure.
            let label = match self.thumbnail(source) {
                Some(it) => label(index + 1, &it.name, it.size, source),
                None => label(index + 1, &unnamed(source), pixel_size(source), source),
            };
            let label_width = label.width() as u16;
            let style = match self.focus == Some(index) {
                true => t.item_selected,
                false => t.item_desc,
            };
            let (row, x) = place(label_width + 2);
            chips.push(Chip {
                row,
                x,
                spans: vec![
                    Span::styled(label, style),
                    Span::styled(REMOVE, style.patch(t.error)),
                    Span::styled("]", style),
                ],
                hits: vec![
                    (x, x + label_width, ClickTarget::PromptImage(index)),
                    (
                        x + label_width,
                        x + label_width + 1,
                        ClickTarget::PromptImageRemove(index),
                    ),
                ],
            });
        }
        for name in loading {
            let text = format!("[{} {name}]", spinner_str(animation_elapsed_ms()));
            let (row, x) = place(text.width() as u16);
            chips.push(Chip {
                row,
                x,
                spans: vec![Span::styled(text, t.tool_dim)],
                hits: Vec::new(),
            });
        }
        chips
    }

    fn render_chips(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        images: &[ImageSource],
        loading: &[String],
    ) {
        for chip in self.chips(images, loading, area.width) {
            if chip.row >= area.height {
                break;
            }
            let y = area.y + chip.row;
            let x = area.x + chip.x;
            let line_area = Rect::new(x, y, area.right().saturating_sub(x), 1);
            frame.render_widget(Paragraph::new(Line::from(chip.spans)), line_area);
            for (from, to, target) in chip.hits {
                let from = area.x + from;
                let to = (area.x + to).min(area.right());
                if to > from {
                    self.push_hit(Rect::new(from, y, to - from, 1), target);
                }
            }
        }
    }

    fn render_thumbnails(
        &mut self,
        frame: &mut Frame,
        area: Rect,
        images: &[ImageSource],
        loading: &[String],
    ) {
        let t = theme::current();
        let rows = area.height.min(THUMBNAIL_ROWS);
        let mut x = area.x;
        for (index, source) in images.iter().enumerate() {
            let number = (index + 1).to_string();
            let label_width = number.width() as u16 + 2;
            let Some(thumbnail) = self.thumbnails.iter_mut().find(|it| it.source == *source) else {
                continue;
            };
            if let Some(picker) = &self.picker {
                thumbnail.image.prepare(picker, THUMBNAIL_COLUMNS);
            }
            let image = &thumbnail.image;
            let width = image
                .protocol(THUMBNAIL_COLUMNS)
                .map_or(PLACEHOLDER_COLUMNS, |protocol| protocol.size().width);
            if x + width + label_width > area.right() {
                let more = format!("+{}", images.len() - index);
                let rest = Rect::new(x, area.y + rows / 2, area.right().saturating_sub(x), 1);
                frame.render_widget(Paragraph::new(Span::styled(more, t.tool_dim)), rest);
                break;
            }
            let picture = Rect::new(x, area.y, width, rows);
            if !image.draw(THUMBNAIL_COLUMNS, frame, picture) {
                let middle = Rect::new(x, area.y + rows / 2, width, 1);
                frame.render_widget(
                    Paragraph::new(Span::styled(PLACEHOLDER, t.tool_dim)),
                    middle,
                );
            }
            let style = match self.focus == Some(index) {
                true => t.item_selected,
                false => t.item_desc,
            };
            let label_x = x + width;
            let number_area = Rect::new(label_x, area.y, label_width, 1);
            let remove_area = Rect::new(label_x, area.y + rows - 1, label_width, 1);
            frame.render_widget(
                Paragraph::new(Span::styled(format!(" {number} "), style)),
                number_area,
            );
            let remove = Line::from(vec![
                Span::styled(" ", style),
                Span::styled(REMOVE, style.patch(t.error)),
                Span::styled(" ".repeat(usize::from(label_width) - 2), style),
            ]);
            frame.render_widget(Paragraph::new(remove), remove_area);
            self.push_hit(picture, ClickTarget::PromptImage(index));
            self.push_hit(number_area, ClickTarget::PromptImage(index));
            self.push_hit(remove_area, ClickTarget::PromptImageRemove(index));
            x = label_x + label_width + GAP;
        }
        for name in loading {
            let text = format!("{} {name}", spinner_str(animation_elapsed_ms()));
            let left = area.right().saturating_sub(x);
            if left == 0 {
                break;
            }
            let spot = Rect::new(x, area.y + rows / 2, left, 1);
            frame.render_widget(Paragraph::new(Span::styled(text.clone(), t.tool_dim)), spot);
            x += text.width() as u16 + GAP;
        }
    }

    fn push_hit(&mut self, rect: Rect, target: ClickTarget) {
        self.hits.push(HitTarget { rect, target });
    }
}

/// The bytes that {source} holds in base64.
fn encoded_bytes(source: &ImageSource) -> u64 {
    let data = source.data.as_bytes();
    let padding = data.iter().rev().take_while(|&&byte| byte == b'=').count();
    (data.len() / 4 * 3).saturating_sub(padding) as u64
}

/// Width and height in pixels, read from the header alone.
fn pixel_size(source: &ImageSource) -> Option<(u32, u32)> {
    let data = source.data.as_bytes();
    let head = &data[..data.len().min(HEADER_CHARS) / 4 * 4];
    let bytes = STANDARD.decode(head).ok()?;
    let reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .ok()?;
    reader.into_dimensions().ok()
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use image::{DynamicImage, ImageFormat};
    use makima_providers::{ImageMediaType, ImageSource};
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use ratatui::layout::Rect;
    use ratatui_image::FontSize;
    use ratatui_image::picker::{Picker, ProtocolType};

    use super::{ImageStrip, REMOVE, THUMBNAIL_ROWS};
    use crate::click::ClickTarget;

    const WIDTH: u16 = 40;

    fn png(width: u32, height: u32) -> ImageSource {
        let mut bytes = Cursor::new(Vec::new());
        DynamicImage::new_rgba8(width, height)
            .write_to(&mut bytes, ImageFormat::Png)
            .unwrap();
        ImageSource::new(ImageMediaType::Png, STANDARD.encode(bytes.get_ref()).into())
    }

    fn draw(strip: &mut ImageStrip, images: &[ImageSource]) -> Terminal<TestBackend> {
        let mut terminal = Terminal::new(TestBackend::new(WIDTH, THUMBNAIL_ROWS)).unwrap();
        let area = Rect::new(0, 0, WIDTH, THUMBNAIL_ROWS);
        terminal
            .draw(|frame| strip.render(frame, area, images, &[]))
            .unwrap();
        terminal
    }

    fn row(terminal: &Terminal<TestBackend>, y: u16) -> String {
        let buffer = terminal.backend().buffer();
        (0..WIDTH).map(|x| buffer[(x, y)].symbol()).collect()
    }

    #[test]
    fn thumbnails_are_three_rows_with_their_number_and_a_cross() {
        #[allow(deprecated)]
        let mut picker = Picker::from_fontsize(FontSize::new(10, 20));
        picker.set_protocol_type(ProtocolType::Halfblocks);
        let mut strip = ImageStrip::with_picker(Some(picker));
        let images = [png(20, 40)];
        strip.sync(&images, false);
        assert_eq!(strip.height(&images, &[], WIDTH), THUMBNAIL_ROWS);

        draw(&mut strip, &images);
        while strip.is_decoding() {
            let _ = strip.poll();
        }
        let terminal = draw(&mut strip, &images);

        let hits = strip.hits();
        let picture = hits
            .iter()
            .find(|hit| hit.target == ClickTarget::PromptImage(0));
        let picture = picture.expect("the thumbnail opens the image").rect;
        assert_eq!((picture.x, picture.height), (0, THUMBNAIL_ROWS));
        let number = row(&terminal, 0);
        let cross = row(&terminal, THUMBNAIL_ROWS - 1);
        let label = usize::from(picture.width);
        assert_eq!(
            number.chars().skip(label).take(3).collect::<String>(),
            " 1 "
        );
        assert_eq!(
            cross.chars().skip(label + 1).take(1).collect::<String>(),
            REMOVE
        );
        let remove = hits
            .iter()
            .find(|hit| hit.target == ClickTarget::PromptImageRemove(0));
        assert_eq!(remove.map(|hit| hit.rect.y), Some(THUMBNAIL_ROWS - 1));
    }

    #[test]
    fn without_graphics_each_image_is_a_chip() {
        let mut strip = ImageStrip::with_picker(None);
        let images = [png(20, 40), png(30, 10)];
        strip.sync(&images, false);
        strip.name(&images[0], "one.png".into());
        let terminal = draw(&mut strip, &images);
        let first = row(&terminal, 0);
        assert!(first.starts_with("[1 one.png 20×40 "), "{first:?}");
        assert_eq!(strip.height(&images, &[], WIDTH), 2, "one chip on each row");
        assert!(row(&terminal, 1).starts_with("[2 image.png 30×10 "));
    }
}
