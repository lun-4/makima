//! Intent tokens, such as `<skill:rev>`, in a message of the user, drawn as their plugins say.
//!
//! Markdown could read a token as a link or as HTML, so each token goes into the markdown as one
//! stand-in character. Once the lines are painted, the spans that a plugin draws for the token, or
//! else the token itself, take the place of its stand-in, in the style of what surrounds it. Lines wrap after that, so the
//! spans need not be as wide as the token.

use std::mem;
use std::ops::Range;

use makima_client::view::Reference;
use makima_lua::{as_json, intent_tokens};
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};

use super::mark::chip_spans;
use crate::components::tool_display::resolve_overlay_span_style;
use crate::theme;

/// Of the Supplementary Private Use Area-A, which no text has by itself.
const STAND_INS: Range<u32> = 0xF0000..0xFFFFE;

/// What a token becomes. Without its own style a span takes that of the text around it.
pub(super) enum Drawn {
    Spans(Vec<(String, Style)>),
    Chip(Vec<Span<'static>>),
}

/// {text} with a stand-in for each intent token, and what each stand-in becomes: how the one of
/// {references} at its place draws it, or the token as it is. `None` when the text has no token,
/// or stand-ins of its own.
pub(super) fn stand_ins(
    text: &str,
    references: &[Reference],
    chip_end: &'static str,
) -> Option<(String, Vec<Drawn>)> {
    if text.chars().any(is_stand_in) {
        return None;
    }
    let mut marked = String::with_capacity(text.len());
    let mut drawn = Vec::new();
    let mut at = 0;
    for (range, _) in intent_tokens(text) {
        let Some(stand_in) = char::from_u32(STAND_INS.start + drawn.len() as u32)
            .filter(|c| STAND_INS.contains(&u32::from(*c)))
        else {
            break;
        };
        marked.push_str(&text[at..range.start]);
        marked.push(stand_in);
        let reference = references.iter().find(|reference| {
            (reference.start as usize, reference.end as usize) == (range.start, range.end)
        });
        drawn.push(reference.map_or_else(
            || Drawn::Spans(vec![(text[range.clone()].to_owned(), Style::new())]),
            |reference| draw(reference, chip_end),
        ));
        at = range.end;
    }
    marked.push_str(&text[at..]);
    (!drawn.is_empty()).then_some((marked, drawn))
}

/// Puts what each stand-in in {lines} becomes in its place.
pub(super) fn put_back(lines: &mut [Line<'static>], drawn: &[Drawn]) {
    for line in lines {
        if !line
            .spans
            .iter()
            .any(|span| span.content.chars().any(is_stand_in))
        {
            continue;
        }
        let spans = mem::take(&mut line.spans);
        line.spans = spans
            .into_iter()
            .flat_map(|span| split(span, drawn))
            .collect();
    }
}

fn split(span: Span<'static>, drawn: &[Drawn]) -> Vec<Span<'static>> {
    let mut spans = Vec::new();
    let mut plain = String::new();
    for c in span.content.chars() {
        let Some(found) = index_of(c).and_then(|index| drawn.get(index)) else {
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

fn is_stand_in(c: char) -> bool {
    STAND_INS.contains(&u32::from(c))
}

fn index_of(c: char) -> Option<usize> {
    is_stand_in(c).then(|| (u32::from(c) - STAND_INS.start) as usize)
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

    #[test]
    fn a_text_with_stand_ins_of_its_own_stays_as_it_is() {
        let look = json!({ "text": "skill rev", "spans": [] });
        let text = format!("{SAID}\u{f0000}");
        assert!(stand_ins(&text, &[reference(look)], chip_end(ARROW)).is_none());
    }
}
