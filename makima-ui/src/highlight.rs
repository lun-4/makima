use crate::theme;

use makima_highlight::StyledSegment;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::Span;

pub use makima_highlight::TAB_SPACES;

pub(crate) fn warmup() {
    refresh_syntax_theme();
    makima_highlight::warmup();
}

pub(crate) fn is_ready() -> bool {
    makima_highlight::is_ready()
}

pub(crate) fn refresh_syntax_theme() {
    let theme = theme::current();
    makima_highlight::set_theme(theme.syntax.clone());
    let rgb = |name: &str, color: Option<Color>| -> Option<(String, (u8, u8, u8))> {
        match color {
            Some(Color::Rgb(r, g, b)) => Some((name.to_owned(), (r, g, b))),
            _ => None,
        }
    };
    // Seed the core UI colors so `makima.ui.theme_color` resolves them from the
    // fast map instead of the syntect settings (which only carry fg/bg and
    // would miss accent / todo_in_progress). Plugins that cache these at load
    // (e.g. the splash) read the real theme, not a fallback.
    makima_highlight::set_ui_colors(
        [
            rgb("background", Some(theme.background)),
            rgb("foreground", Some(theme.foreground)),
            rgb("accent", theme.accent.fg),
            rgb("todo_in_progress", theme.todo_in_progress.fg),
            rgb("diff_old", theme.diff_old.bg),
            rgb("diff_new", theme.diff_new.bg),
        ]
        .into_iter()
        .flatten()
        .collect(),
    );
}

pub fn highlight_line(hl: &mut makima_highlight::Highlighter, text: &str) -> Vec<Span<'static>> {
    hl.highlight_line(text)
        .into_iter()
        .map(|seg| {
            let style = convert_segment(&seg);
            Span::styled(seg.text, style)
        })
        .collect()
}

pub fn fallback_span(text: &str) -> Span<'static> {
    Span::styled(
        makima_highlight::normalize_text(text),
        theme::current().code_block,
    )
}

pub fn highlight_ansi(lang: &str, code: &str) -> String {
    let theme = theme::current();
    let bg = match theme.background {
        Color::Rgb(r, g, b) => (r, g, b),
        _ => (0, 0, 0),
    };
    makima_highlight::highlight_ansi(lang, code, theme.syntax.clone(), bg)
}

fn convert_segment(seg: &StyledSegment) -> Style {
    let mut style = Style::new().fg(Color::Rgb(seg.fg.0, seg.fg.1, seg.fg.2));
    if seg.bold {
        style = style.add_modifier(Modifier::BOLD);
    }
    if seg.italic {
        style = style.add_modifier(Modifier::ITALIC);
    }
    if seg.underline {
        style = style.add_modifier(Modifier::UNDERLINED);
    }
    style
}
