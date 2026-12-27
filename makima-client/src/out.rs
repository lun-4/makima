use std::mem;

use makima_json::{FromJson, from_str};

use crate::{
    values::{QuestionId, Raw},
    wire::SessionsAsk,
};

/// Something for whoever holds the session to do, in the order it was decided.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Effect {
    /// To the worker, with the end of the line.
    Write(String),
    /// Let go of the worker. The session wants another connection to it after a while.
    HangUp,
    /// To [`SessionAction`](crate::SessionAction)s that have a question.
    Answer {
        question: QuestionId,
        answer: Result<Raw, String>,
    },
    /// What a plugin asks about sessions. The worker waits for
    /// [`Session::reply`](crate::Session::reply).
    Sessions { request: Raw, asked: SessionsAsk },
    /// For whoever looks for a mistake.
    Log(String),
}

/// Something that happens once, for the user to see.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Notice {
    pub text: String,
    pub is_error: bool,
    /// The session is not on screen, so the notice has to say which one it is about.
    pub is_from_behind: bool,
    /// It has a text that is nowhere else, so it stays until the user closes it.
    pub is_kept: bool,
}

/// What is to be on screen instead.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Go {
    /// A session that is still to be begun.
    New,
    Session(String),
}

/// What the worker hears.
#[derive(Debug, Eq, PartialEq)]
pub enum Reply {
    /// In JSON.
    Answer(String),
    Refusal(i64, String),
}

/// Collects what is to be done.
#[derive(Default)]
pub struct Out {
    effects: Vec<Effect>,
    notices: Vec<Notice>,
    go: Option<Go>,
}

impl Out {
    pub(crate) fn write(&mut self, line: String) {
        self.effects.push(Effect::Write(line));
    }

    pub(crate) fn push(&mut self, effect: Effect) {
        self.effects.push(effect);
    }

    pub(crate) fn log(&mut self, text: String) {
        self.effects.push(Effect::Log(text));
    }

    /// Shown with the next change of the screen.
    pub(crate) fn notice(&mut self, text: String, is_error: bool) {
        self.tell(Notice {
            text,
            is_error,
            is_from_behind: false,
            is_kept: false,
        });
    }

    /// Gives a text back that is nowhere else.
    pub(crate) fn keep(&mut self, text: String) {
        self.tell(Notice {
            text,
            is_error: true,
            is_from_behind: false,
            is_kept: true,
        });
    }

    pub(crate) fn tell(&mut self, notice: Notice) {
        self.notices.push(notice);
    }

    /// The last one counts.
    pub(crate) fn go(&mut self, go: Go) {
        self.go = Some(go);
    }

    /// What came up since [`Self::notices`] was `before` is for nobody.
    pub(crate) fn hush(&mut self, before: usize) {
        self.notices.truncate(before);
        self.go = None;
    }

    pub(crate) fn notices(&self) -> usize {
        self.notices.len()
    }

    #[must_use]
    pub fn take(&mut self) -> Vec<Effect> {
        mem::take(&mut self.effects)
    }

    #[must_use]
    pub fn take_notices(&mut self) -> Vec<Notice> {
        mem::take(&mut self.notices)
    }

    #[must_use]
    pub fn take_go(&mut self) -> Option<Go> {
        self.go.take()
    }
}

/// JSON of what always has one: no type in here has keys that are no texts.
pub(crate) fn json(value: &impl serde::Serialize) -> String {
    serde_json::to_string(value).unwrap_or_default()
}

/// Something from the wire.
///
/// # Errors
///
/// A line for the log about what this version does not understand.
pub fn decode<T: for<'json> FromJson<'json>>(what: &str, raw: &Raw) -> Result<T, String> {
    from_str(raw.text()).map_err(|error| format!("{what} is unknown: {error}"))
}

/// As [`decode`], with the log written.
pub(crate) fn read<T: for<'json> FromJson<'json>>(
    out: &mut Out,
    what: &str,
    raw: &Raw,
) -> Option<T> {
    decode(what, raw).map_err(|problem| out.log(problem)).ok()
}
