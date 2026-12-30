use std::mem;

use makima_json::{FromJson, from_str};

use crate::{
    composer::Message,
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

/// What a holder that [has the fields](crate::Session::without_fields) does about them. An agent is called
/// by its id here.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FieldNews {
    /// The user has them again.
    Back {
        agent: String,
        messages: Vec<Message>,
        why: Why,
    },
    /// The agent has a message, which reads as `text`. If it starts a run by that, nobody draws the
    /// message but the holder.
    Admitted {
        agent: String,
        number: u64,
        text: String,
        presentation: u64,
        is_starting: bool,
    },
    /// An agent asks this, in the shape of the request of the worker. The holder
    /// [answers](crate::Session::answer) it by its id.
    Asked {
        id: String,
        method: String,
        params: Raw,
    },
    /// Another client answered it, also if this one did too late. As a
    /// `makima_protocol::ask::Answered`.
    Answered { params: Raw },
    /// Nobody waits for an answer any more.
    Withdrawn { id: String },
    /// What came of the command with this number, as a `makima_protocol::command::CommandOutcome`.
    Ran { number: u64, outcome: Raw },
    /// The user stopped the agent. What it did up to this presentation is over. If it `has_turn`, the
    /// conversation says that it was stopped, in a moment or already.
    Stopped {
        agent: String,
        fence: u64,
        has_turn: bool,
    },
    /// A command of the user runs beside the agent, under this id.
    ShellRuns {
        id: String,
        agent: String,
        command: String,
        is_visible: bool,
    },
    /// Nobody will hear more of it.
    ShellLost { id: String },
    /// The agent goes on from an earlier message, whoever took it there.
    WentBack { agent: String },
}

/// Why something did not arrive, or did not stay.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Why {
    /// Nobody has it, for this reason.
    Refused(String),
    /// The link broke. Whether one of them may have arrived before.
    Lost(bool),
    /// The agent was stopped or went back, and did not get it.
    Dropped,
    /// The user took it out of the queue.
    Taken,
    /// The command failed, or nobody knows it.
    Failed(String),
    /// Pictures beside a command that takes none.
    Spare,
}

/// What is to be on screen instead.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Go {
    /// A session that is still to be begun. `typed` is what the user wrote for it already.
    New {
        typed: String,
    },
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
    field_news: Vec<FieldNews>,
    go: Option<Go>,
}

impl Out {
    pub(crate) fn write(&mut self, line: String) {
        self.effects.push(Effect::Write(line));
    }

    pub(crate) fn push(&mut self, effect: Effect) {
        self.effects.push(effect);
    }

    pub(crate) fn refuse(&mut self, question: QuestionId, reason: &str) {
        let answer = Err(reason.to_owned());
        self.push(Effect::Answer { question, answer });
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

    pub(crate) fn field_news(&mut self, news: FieldNews) {
        self.field_news.push(news);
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
    pub fn take_field_news(&mut self) -> Vec<FieldNews> {
        mem::take(&mut self.field_news)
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
