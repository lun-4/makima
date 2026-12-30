//! Whether the user can mean an answer. What comes up by itself, an ask or the plan, may come under
//! a finger that is on its way, or in the middle of a word.
//!
//! ```text
//! comes up --> Early -- after a moment --> Taken
//!               ^ |
//!       a pause | | the user writes
//!               | v
//!             Writing
//! ```
//!
//! What was there for a moment stays as it is: writing beside it changes nothing any more.

use std::mem;

use crate::{
    time::Time,
    view::{Answers, MOMENT, PAUSE, SessionPart},
};

/// What is on screen that the user did not call for.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Raised {
    pub ask: Option<String>,
    pub has_plan: bool,
    /// Something else is above that. Once it is gone, that comes up under the finger too.
    pub is_covered: bool,
}

impl Raised {
    fn is_nothing(&self) -> bool {
        self.ask.is_none() && !self.has_plan
    }
}

#[derive(Default)]
pub struct Attention {
    raised: Raised,
    answers: Answers,
    /// When that changes.
    until: Option<Time>,
    /// When the user stops writing, if nothing more comes.
    writes_until: Option<Time>,
    /// Until then, an Escape was meant for what is not there any more, or not yet.
    escapes_from: Option<Time>,
    told: Answers,
}

impl Attention {
    /// In the field, or in a window of a plugin.
    pub fn wrote(&mut self, now: Time) {
        self.writes_until = Some(now.after(PAUSE));
        if self.answers != Answers::Taken {
            self.begin(now);
        }
    }

    /// That was the last word.
    pub fn sent(&mut self, now: Time) {
        self.writes_until = None;
        if self.answers == Answers::Writing {
            self.begin(now);
        }
    }

    pub fn raise(&mut self, now: Time, raised: Raised) {
        if self.raised == raised {
            return;
        }
        self.raised = raised;
        self.escapes_from = Some(now.after(MOMENT));
        if self.raised.is_nothing() {
            (self.answers, self.until) = (Answers::Taken, None);
        } else {
            self.begin(now);
        }
    }

    fn begin(&mut self, now: Time) {
        let writes_until = self.writes_until.filter(|until| *until > now);
        (self.answers, self.until) = match writes_until {
            Some(until) => (Answers::Writing, Some(until)),
            None => (Answers::Early, Some(now.after(MOMENT))),
        };
    }

    pub fn takes_answers(&mut self, now: Time) -> bool {
        self.late(now);
        self.answers == Answers::Taken
    }

    /// Whether an Escape stops the agent. One that is held begins the moment again.
    pub fn takes_escape(&mut self, now: Time) -> bool {
        let is_early = self.escapes_from.is_some_and(|from| from > now);
        if is_early {
            self.escapes_from = Some(now.after(MOMENT));
        }
        !is_early
    }

    /// As of the last time that something was told or [late](Self::late).
    #[must_use]
    pub fn answers(&self) -> Answers {
        self.answers
    }

    #[must_use]
    pub fn deadline(&self) -> Option<Time> {
        self.until
    }

    pub fn late(&mut self, now: Time) {
        if self.until.is_none_or(|until| until > now) {
            return;
        }
        match self.answers {
            Answers::Writing => self.begin(now),
            Answers::Early | Answers::Taken => {
                (self.answers, self.until) = (Answers::Taken, None);
            }
        }
    }

    pub(crate) fn show(&mut self, parts: &mut Vec<SessionPart>) {
        if mem::replace(&mut self.told, self.answers) != self.answers {
            parts.push(SessionPart::Answers(self.answers));
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const PLAN: Raised = Raised {
        ask: None,
        has_plan: true,
        is_covered: false,
    };

    fn ask(id: &str) -> Raised {
        Raised {
            ask: Some(id.to_owned()),
            has_plan: false,
            is_covered: false,
        }
    }

    #[test_case(ask("1") ; "an_ask")]
    #[test_case(PLAN ; "the_plan")]
    fn what_was_covered_comes_up_again(raised: Raised) {
        let covered = Raised {
            is_covered: true,
            ..raised.clone()
        };
        let mut attention = Attention::default();
        attention.raise(Time(0), covered);
        attention.raise(Time(9_000), raised);
        assert!(!attention.takes_answers(Time(9_449)));
        assert!(attention.takes_answers(Time(9_450)));
    }

    #[test_case(ask("1") ; "an_ask")]
    #[test_case(PLAN ; "the_plan")]
    fn what_comes_up_takes_no_answer_for_a_moment(raised: Raised) {
        let mut attention = Attention::default();
        assert!(attention.takes_answers(Time(0)));
        attention.raise(Time(0), raised);
        assert!(!attention.takes_answers(Time(449)));
        assert!(attention.takes_answers(Time(450)));
        attention.raise(Time(500), ask("2"));
        assert!(!attention.takes_answers(Time(500)), "it is another one");
        attention.raise(Time(501), Raised::default());
        assert!(attention.takes_answers(Time(501)));
    }

    #[test_case(Raised::default(), ask("1") ; "as_something_comes_up")]
    #[test_case(ask("1"), Raised::default() ; "as_something_goes")]
    #[test_case(ask("1"), ask("2") ; "as_another_one_takes_its_place")]
    #[test_case(Raised { is_covered: true, ..Raised::default() }, Raised::default() ; "as_a_window_closes")]
    fn an_escape_stops_nothing(before: Raised, after: Raised) {
        let mut attention = Attention::default();
        assert!(attention.takes_escape(Time(0)));
        attention.raise(Time(0), before);
        attention.raise(Time(9_000), after);
        assert!(!attention.takes_escape(Time(9_449)));
        assert!(!attention.takes_escape(Time(9_898)), "it is held");
        assert!(attention.takes_escape(Time(10_348)));
    }

    #[test]
    fn a_message_that_is_sent_is_written() {
        let mut attention = Attention::default();
        attention.wrote(Time(0));
        attention.raise(Time(10), ask("1"));
        attention.sent(Time(20));
        assert!(!attention.takes_answers(Time(469)));
        assert!(attention.takes_answers(Time(470)));
        attention.wrote(Time(480));
        assert!(attention.takes_answers(Time(490)), "it is no news any more");
    }
}
