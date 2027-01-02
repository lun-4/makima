//! Intent tokens, such as `<skill:rev>`, in a message of the user, drawn as their plugins say.
//!
//! Markdown could read a token as a link or as HTML, so each token goes into the markdown as one
//! stand-in character. Once the lines are painted, the spans that a plugin draws for the token, or
//! else the token itself, take the place of its stand-in, in the style of what surrounds it. Lines
//! wrap after that, so the spans need not be as wide as the token.

use std::collections::BTreeSet;
use std::mem;
use std::ops::Range;

use makima_client::view::Reference;
use makima_lua::{as_json, intent_tokens};
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};

use super::mark::chip_spans;
use crate::components::tool_display::resolve_overlay_span_style;
use crate::theme;

/// Of the Supplementary Private Use Area-A. Those that the text has itself, as icons of a font do,
/// are left out.
const STAND_INS: Range<u32> = 0xF0000..0xFFFFE;

/// What a token becomes. Without its own style a span takes that of the text around it.
pub(super) enum Drawn {
    Spans(Vec<(String, Style)>),
    Chip(Vec<Span<'static>>),
}

/// {text} with a stand-in for each intent token, and what each stand-in becomes: how the one of
/// {references} at its place draws it, or the token as it is. `None` when the text has no token.
pub(super) fn stand_ins(
    text: &str,
    references: &[Reference],
    chip_end: &'static str,
) -> Option<(String, Vec<(char, Drawn)>)> {
    let taken: BTreeSet<char> = text.chars().filter(|c| is_private(*c)).collect();
    let mut free = STAND_INS
        .filter_map(char::from_u32)
        .filter(|c| !taken.contains(c));
    let mut marked = String::with_capacity(text.len());
    let mut drawn = Vec::new();
    let mut at = 0;
    for (range, _) in intent_tokens(text) {
        let Some(stand_in) = free.next() else {
            break;
        };
        marked.push_str(&text[at..range.start]);
        marked.push(stand_in);
        let reference = references.iter().find(|reference| {
            (reference.start as usize, reference.end as usize) == (range.start, range.end)
        });
        let becomes = reference.map_or_else(
            || Drawn::Spans(vec![(text[range.clone()].to_owned(), Style::new())]),
            |reference| draw(reference, chip_end),
        );
        drawn.push((stand_in, becomes));
        at = range.end;
    }
    marked.push_str(&text[at..]);
    (!drawn.is_empty()).then_some((marked, drawn))
}

/// Puts what each stand-in in {lines} becomes in its place.
pub(super) fn put_back(lines: &mut [Line<'static>], drawn: &[(char, Drawn)]) {
    for line in lines {
        let mut chars = line.spans.iter().flat_map(|span| span.content.chars());
        if !chars.any(|c| becomes(c, drawn).is_some()) {
            continue;
        }
        let spans = mem::take(&mut line.spans);
        line.spans = spans
            .into_iter()
            .flat_map(|span| split(span, drawn))
            .collect();
    }
}

fn split(span: Span<'static>, drawn: &[(char, Drawn)]) -> Vec<Span<'static>> {
    let mut spans = Vec::new();
    let mut plain = String::new();
    for c in span.content.chars() {
        let Some(found) = becomes(c, drawn) else {
            plain.push(c);
            continue;
        };
        if !plain.is_empty() {
            spans.push(Span::styled(mem::take(&mut plain), span.style));
        }
        match found {
            Drawn::Spans(parts) => spans.extend(
                parts
                    .iter()
                    .map(|(text, style)| Span::styled(text.clone(), span.style.patch(*style))),
            ),
            Drawn::Chip(chip) => spans.extend(chip.iter().cloned()),
        }
    }
    if !plain.is_empty() {
        spans.push(Span::styled(plain, span.style));
    }
    spans
}

fn draw(reference: &Reference, chip_end: &'static str) -> Drawn {
    let (line, is_chip) = match as_json::rendering(reference.look.text()) {
        Ok(look) => look,
        Err(error) => {
            tracing::warn!(%error, "a rendering cannot be read; its text stands in");
            return Drawn::Spans(vec![(reference.text.clone(), Style::new())]);
        }
    };
    let parts = line
        .spans
        .iter()
        .map(|span| (span.text.clone(), resolve_overlay_span_style(&span.style)));
    if !is_chip {
        return Drawn::Spans(parts.collect());
    }
    let parts = parts.map(|(text, style)| (format!(" {text} "), fill(style)));
    Drawn::Chip(chip_spans(parts, chip_end))
}

/// The color of a part of a chip: that of its style, the background first.
fn fill(style: Style) -> Color {
    let t = theme::current();
    style
        .bg
        .or(style.fg)
        .or(t.at_ref.fg)
        .unwrap_or(t.foreground)
}

fn is_private(c: char) -> bool {
    STAND_INS.contains(&u32::from(c))
}

/// What {c} becomes if it is a stand-in.
fn becomes(c: char, drawn: &[(char, Drawn)]) -> Option<&Drawn> {
    if !is_private(c) {
        return None;
    }
    drawn
        .iter()
        .find(|(it, _)| *it == c)
        .map(|(_, becomes)| becomes)
}

#[cfg(test)]
mod tests {
    use makima_client::view::Reference;
    use serde_json::{Value, from_value, json};
    use test_case::test_case;

    use super::*;
    use crate::components::messages::mark::chip_end;

    const SAID: &str = "<skill:rev> and <x:y>";
    const ARROW: bool = false;

    fn reference(look: Value) -> Reference {
        from_value(json!({
            "start": 0, "end": 11, "text": "skill rev", "look": look,
        }))
        .unwrap()
    }

    fn texts(line: &Line<'_>) -> Vec<String> {
        line.spans
            .iter()
            .map(|span| span.content.to_string())
            .collect()
    }

    #[test]
    fn spans_take_the_place_of_their_token() {
        let look = json!({ "text": "skill rev", "spans": [{ "text": "$rev" }] });
        let references = [reference(look)];
        let (marked, drawn) = stand_ins(SAID, &references, chip_end(ARROW)).unwrap();
        let mut lines = [Line::from(Span::raw(marked))];
        put_back(&mut lines, &drawn);
        assert_eq!(texts(&lines[0]), ["$rev", " and ", "<x:y>"]);
    }

    #[test_case(true, &[" skill ", " rev ", "\u{e0b0}"] ; "powerline")]
    #[test_case(false, &[" skill ", ">", " rev ", ">"] ; "plain")]
    fn a_chip_has_a_part_for_each_span(powerline_arrows: bool, expected: &[&str]) {
        let look = json!({ "text": "skill rev", "chip": true, "spans": [
            { "text": "skill", "style": { "named": "keyword" } }, { "text": "rev" },
        ] });
        let references = [reference(look)];
        let (marked, drawn) = stand_ins(SAID, &references, chip_end(powerline_arrows)).unwrap();
        let mut lines = [Line::from(Span::raw(marked))];
        put_back(&mut lines, &drawn);
        let mut expected: Vec<String> = expected.iter().map(|it| (*it).to_owned()).collect();
        expected.extend([" and ", "<x:y>"].map(str::to_owned));
        assert_eq!(texts(&lines[0]), expected);
    }

    /// The icon of a font, say, that is a character the stand-ins are taken from.
    #[test]
    fn a_character_of_the_text_is_no_stand_in() {
        const ICON: char = '\u{f0000}';
        let look = json!({ "text": "skill rev", "spans": [{ "text": "$rev" }] });
        let text = format!("{SAID} {ICON}");
        let (marked, drawn) = stand_ins(&text, &[reference(look)], chip_end(ARROW)).unwrap();
        let mut lines = [Line::from(Span::raw(marked))];
        put_back(&mut lines, &drawn);
        assert_eq!(
            texts(&lines[0]),
            ["$rev", " and ", "<x:y>", &format!(" {ICON}")]
        );
    }
}
