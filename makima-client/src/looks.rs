//! How plugins draw the intent tokens, such as `<skill:rev>`, that expanders leave in messages.
//!
//! In: the texts the screen shows, and the answers of the worker. Out: for each token that a plugin
//! draws, the text that stands in for it and what a rich screen draws, and which tokens look other
//! than before. A token is wanted once a text with it is shown, asked for with all others that are
//! wanted, and known once the worker answers. It stays known until plugins draw tokens in another way.
//! Meanwhile, and without a renderer, it shows as it is. An answer to a question from before the
//! link went or the renderers changed counts for nothing.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    iter,
};

use makima_protocol::{
    method::REFERENCES_RENDER,
    reference::{IntentToken, RenderParams, intent_tokens},
};

use crate::{connection::Call, view::Reference, wire::Rendering};

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum Standing {
    #[default]
    Wanted,
    Asked,
    Known,
}

#[derive(Default)]
struct Look {
    /// Stays until there is another one.
    drawn: Option<Rendering>,
    standing: Standing,
}

#[derive(Default)]
pub(crate) struct Looks {
    looks: BTreeMap<IntentToken, Look>,
    /// Goes up whenever what was asked is void.
    generation: u64,
}

/// One question to the worker.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Question {
    generation: u64,
    pub(crate) tokens: Vec<IntentToken>,
}

impl Looks {
    /// The tokens in {text} are on screen.
    pub(crate) fn want(&mut self, text: &str) {
        for (_, token) in intent_tokens(text) {
            self.looks.entry(token).or_default();
        }
    }

    /// How the tokens in {text} are drawn, as far as it is known. They are on screen.
    pub(crate) fn of(&mut self, text: &str) -> Vec<Reference> {
        self.want(text);
        self.known(text)
    }

    /// {text} with the text of each token that is known in its place.
    pub(crate) fn plain<'t>(&self, text: &'t str) -> Cow<'t, str> {
        plain(text, &self.known(text))
    }

    fn known(&self, text: &str) -> Vec<Reference> {
        let tokens = intent_tokens(text).filter_map(|(range, token)| {
            let drawn = self.looks.get(&token)?.drawn.as_ref()?;
            Some(Reference {
                start: number(range.start),
                end: number(range.end),
                text: drawn.text.clone(),
                look: drawn.look.clone(),
            })
        });
        tokens.collect()
    }

    /// Those that are wanted, all in one question.
    pub(crate) fn ask(&mut self) -> Option<(Question, Call)> {
        let wanted = self.looks.iter_mut();
        let wanted = wanted.filter(|(_, look)| look.standing == Standing::Wanted);
        let tokens: Vec<IntentToken> = wanted
            .map(|(token, look)| {
                look.standing = Standing::Asked;
                token.clone()
            })
            .collect();
        if tokens.is_empty() {
            return None;
        }
        let call = Call::new(
            REFERENCES_RENDER,
            &RenderParams {
                tokens: tokens.clone(),
            },
        );
        let asked = Question {
            generation: self.generation,
            tokens,
        };
        Some((asked, call))
    }

    /// The answer to {asked}, or `None` if it did not come. Gives those that look otherwise now.
    pub(crate) fn answered(
        &mut self,
        Question { generation, tokens }: Question,
        drawn: Option<Vec<Option<Rendering>>>,
    ) -> BTreeSet<IntentToken> {
        let mut changed = BTreeSet::new();
        if generation != self.generation {
            return changed;
        }
        let drawn = drawn.unwrap_or_default().into_iter();
        let drawn = drawn.chain(iter::repeat(None));
        for (token, drawn) in tokens.into_iter().zip(drawn) {
            let Some(look) = self.looks.get_mut(&token) else {
                continue;
            };
            if look.standing != Standing::Asked {
                continue;
            }
            look.standing = Standing::Known;
            if look.drawn != drawn {
                look.drawn = drawn;
                changed.insert(token);
            }
        }
        changed
    }

    /// What was asked is void.
    pub(crate) fn lost(&mut self) {
        self.generation += 1;
        let asked = self.looks.values_mut();
        for look in asked.filter(|look| look.standing == Standing::Asked) {
            look.standing = Standing::Wanted;
        }
    }

    /// Plugins draw tokens in another way now.
    pub(crate) fn changed(&mut self) {
        self.generation += 1;
        for look in self.looks.values_mut() {
            look.standing = Standing::Wanted;
        }
    }
}

/// {text} with the text of each of {references} in its place.
pub fn plain<'t>(text: &'t str, references: &[Reference]) -> Cow<'t, str> {
    if references.is_empty() {
        return Cow::Borrowed(text);
    }
    let mut plain = String::with_capacity(text.len());
    let mut at = 0;
    for reference in references {
        let (start, end) = (reference.start as usize, reference.end as usize);
        let Some(before) = text.get(at..start).filter(|_| text.is_char_boundary(end)) else {
            continue;
        };
        plain.push_str(before);
        plain.push_str(&reference.text);
        at = end;
    }
    plain.push_str(&text[at..]);
    Cow::Owned(plain)
}

fn number(count: usize) -> u32 {
    u32::try_from(count).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;
    use crate::values::Raw;

    const SKILL: &str = "<skill:rev>";
    const MODEL: &str = "<model:zai/glm-5>";
    const SKILL_TEXT: &str = "skill rev";

    fn token(text: &str) -> IntentToken {
        intent_tokens(text).next().unwrap().1
    }

    fn drawn(text: &str) -> Option<Rendering> {
        Some(Rendering {
            text: text.to_owned(),
            look: Raw::default(),
        })
    }

    #[test]
    fn a_token_is_asked_for_once_and_drawn_once_known() {
        let mut looks = Looks::default();
        let text = format!("{SKILL} do it");
        assert!(looks.of(&text).is_empty());
        let (asked, _) = looks.ask().unwrap();
        assert_eq!(asked.tokens, [token(SKILL)]);
        assert!(looks.ask().is_none());
        let changed = looks.answered(asked, Some(vec![drawn(SKILL_TEXT)]));
        assert_eq!(changed, BTreeSet::from([token(SKILL)]));
        assert_eq!(looks.plain(&text), format!("{SKILL_TEXT} do it"));
        assert!(looks.ask().is_none());
    }

    #[test_case(None ; "no_answer")]
    #[test_case(Some(vec![None]) ; "no_renderer")]
    fn a_token_without_a_look_stays_as_it_is(answer: Option<Vec<Option<Rendering>>>) {
        let mut looks = Looks::default();
        looks.of(MODEL);
        let (asked, _) = looks.ask().unwrap();
        assert!(looks.answered(asked, answer).is_empty());
        assert_eq!(looks.plain(MODEL), MODEL);
        assert!(looks.ask().is_none());
    }

    #[test]
    fn what_was_asked_before_the_link_went_is_asked_again() {
        let mut looks = Looks::default();
        looks.of(SKILL);
        let (asked, _) = looks.ask().unwrap();
        looks.lost();
        assert!(
            looks
                .answered(asked, Some(vec![drawn(SKILL_TEXT)]))
                .is_empty()
        );
        assert_eq!(looks.ask().unwrap().0.tokens, [token(SKILL)]);
    }

    #[test]
    fn a_known_look_stays_until_plugins_answer_anew() {
        let mut looks = Looks::default();
        looks.of(SKILL);
        let (asked, _) = looks.ask().unwrap();
        looks.answered(asked, Some(vec![drawn(SKILL_TEXT)]));
        looks.changed();
        let (asked, _) = looks.ask().unwrap();
        assert_eq!(looks.plain(SKILL), SKILL_TEXT);
        let changed = looks.answered(asked, Some(vec![None]));
        assert_eq!(changed, BTreeSet::from([token(SKILL)]));
        assert_eq!(looks.plain(SKILL), SKILL);
    }

    /// Renderers changed while the worker was asked, so the first answer is out of date.
    #[test]
    fn an_answer_from_before_the_renderers_changed_counts_for_nothing() {
        let mut looks = Looks::default();
        looks.of(SKILL);
        let (before, _) = looks.ask().unwrap();
        looks.changed();
        let (after, _) = looks.ask().unwrap();
        assert!(looks.answered(before, Some(vec![drawn("old")])).is_empty());
        assert_eq!(
            looks.answered(after, Some(vec![drawn(SKILL_TEXT)])).len(),
            1
        );
        assert_eq!(looks.plain(SKILL), SKILL_TEXT);
    }
}
