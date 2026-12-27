//! A text that the core and the screen both write: the revision, and taking a choice for what is
//! being typed. The form for a new thread has one, and so has every composer.
//!
//! A [`Written`](crate::Written) with an older revision is dropped. Only a change by the core makes a
//! new one.

use crate::{
    action::Written,
    view::{Choice, Field},
};

const BLANK: char = ' ';

/// What may be meant by what is typed.
pub struct Candidate {
    pub shown: Choice,
    /// Takes the place of what is typed. A blank at its end takes the place of one that follows.
    pub insert: String,
}

#[derive(Default)]
pub struct Writing {
    field: Field,
    /// The byte where what the candidates are for begins. It ends at the caret.
    from: usize,
    candidates: Vec<Candidate>,
}

impl Writing {
    #[must_use]
    pub fn field(&self) -> &Field {
        &self.field
    }

    /// In bytes.
    #[must_use]
    pub fn caret(&self) -> usize {
        let Field { text, caret, .. } = &self.field;
        let letter = text.char_indices().nth(*caret as usize);
        letter.map_or(text.len(), |(at, _)| at)
    }

    /// What is before the caret.
    #[must_use]
    pub fn before(&self) -> &str {
        &self.field.text[..self.caret()]
    }

    /// Whether it counts.
    pub fn write(&mut self, written: Written) -> bool {
        let Written {
            revision,
            text,
            caret,
        } = written;
        let is_newest = revision == self.field.revision;
        if is_newest {
            self.candidates.clear();
            self.field = Field {
                revision,
                text,
                caret,
            };
        }
        is_newest
    }

    /// The core writes. `caret` is in bytes.
    pub fn change(&mut self, text: String, caret: usize) {
        let before = text[..caret].chars().count();
        self.candidates.clear();
        self.field = Field {
            revision: self.field.revision + 1,
            caret: u32::try_from(before).unwrap_or(u32::MAX),
            text,
        };
    }

    /// It takes the place of a text with this revision on screen.
    pub(crate) fn supersede(&mut self, revision: u32) {
        self.field.revision = self.field.revision.max(revision) + 1;
    }

    /// Until the text changes.
    pub fn offer(&mut self, from: usize, candidates: Vec<Candidate>) {
        self.from = from;
        self.candidates = candidates;
    }

    #[must_use]
    pub fn choices(&self) -> Vec<Choice> {
        let candidates = self.candidates.iter();
        candidates.map(|it| it.shown.clone()).collect()
    }

    /// Whether there was such a choice.
    pub fn take(&mut self, choice: u32) -> bool {
        let Some(Candidate { insert, .. }) = self.candidates.get(choice as usize) else {
            return false;
        };
        let (before, mut rest) = self.field.text.split_at(self.caret());
        if insert.ends_with(BLANK) {
            rest = rest.strip_prefix(BLANK).unwrap_or(rest);
        }
        let before = format!("{}{insert}", &before[..self.from]);
        self.change(format!("{before}{rest}"), before.len());
        true
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    fn writing(text: &str, caret: u32) -> Writing {
        let mut writing = Writing::default();
        let text = text.to_owned();
        assert!(writing.write(Written {
            revision: 0,
            text,
            caret,
        }));
        writing
    }

    #[test_case("é @de", 5, "@desk ", "é @desk ", 8 ; "at_the_end")]
    #[test_case("é @de it", 5, "@desk ", "é @desk it", 8 ; "before_a_blank")]
    #[test_case("é @de it", 5, "@desk/", "é @desk/ it", 8 ; "with_more_to_come")]
    #[test_case("é @de", 99, "@desk ", "é @desk ", 8 ; "a_caret_behind_the_end")]
    fn a_choice_takes_the_place_of_what_is_typed(
        text: &str,
        caret: u32,
        insert: &str,
        expected: &str,
        expected_caret: u32,
    ) {
        let mut writing = writing(text, caret);
        let shown = Choice {
            label: insert.to_owned(),
            detail: String::new(),
        };
        let insert = insert.to_owned();
        writing.offer("é ".len(), vec![Candidate { shown, insert }]);
        assert!(!writing.take(1));
        assert!(writing.take(0));
        let expected = Field {
            revision: 1,
            text: expected.to_owned(),
            caret: expected_caret,
        };
        assert_eq!(*writing.field(), expected);
        assert!(writing.choices().is_empty());
    }

    #[test]
    fn what_is_based_on_an_older_text_is_dropped() {
        let mut writing = writing("a", 1);
        writing.change("b".to_owned(), 1);
        assert!(!writing.write(Written::default()));
        assert_eq!(writing.field().text, "b");
    }
}
