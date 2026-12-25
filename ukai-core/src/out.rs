use std::mem;

use crate::{
    connection::Call,
    effect::{Effect, Via},
    questions::{Answered, Asked, Asker},
    values::{AskId, LinkId, QuestionId, Raw, SaveId, StreamId},
    view::Notice,
};

/// Collects what is to be done, and names links, streams, saves and asks.
#[derive(Default)]
pub(crate) struct Out {
    effects: Vec<Effect>,
    notices: Vec<Notice>,
    asked: Vec<Asked>,
    answered: Vec<Answered>,
    last_link: u32,
    last_stream: u32,
    last_save: u32,
    last_ask: AskId,
}

impl Out {
    /// Asks the daemon on a connection of its own. The answer comes to
    /// [`Part::answered`](crate::part::Part::answered) of the asker with this id, maybe within the
    /// same input. Exactly one comes. Who asks again after a failure waits first.
    pub(crate) fn ask(&mut self, asker: Asker, call: Call) -> AskId {
        self.last_ask = self.last_ask.next();
        let id = self.last_ask;
        self.asked.push(Asked { id, asker, call });
        id
    }

    pub(crate) fn take_asked(&mut self) -> Vec<Asked> {
        mem::take(&mut self.asked)
    }

    /// For the part that asked.
    pub(crate) fn pass_on(&mut self, answered: Answered) {
        self.answered.push(answered);
    }

    pub(crate) fn take_answered(&mut self) -> Vec<Answered> {
        mem::take(&mut self.answered)
    }

    pub(crate) fn dial(&mut self, node: &str, places: Vec<String>) -> LinkId {
        self.last_link += 1;
        let link = LinkId(self.last_link);
        self.effects.push(Effect::Dial {
            link,
            node: node.to_owned(),
            places,
        });
        link
    }

    pub(crate) fn hang_up(&mut self, link: LinkId) {
        self.effects.push(Effect::HangUp { link });
    }

    pub(crate) fn open(&mut self, via: Via) -> StreamId {
        self.last_stream += 1;
        let stream = StreamId(self.last_stream);
        self.effects.push(Effect::Open { stream, via });
        stream
    }

    pub(crate) fn write(&mut self, stream: StreamId, text: &str) {
        let chunks = text.as_bytes().chunks(Effect::WRITE_BYTES);
        self.effects.extend(chunks.map(|chunk| Effect::Write {
            stream,
            bytes: chunk.to_vec(),
        }));
    }

    pub(crate) fn close(&mut self, stream: StreamId) {
        self.effects.push(Effect::Close { stream });
    }

    pub(crate) fn save(&mut self, slot: &str, text: Option<String>) -> SaveId {
        self.last_save += 1;
        let save = SaveId(self.last_save);
        self.effects.push(Effect::Save {
            save,
            slot: slot.to_owned(),
            text,
        });
        save
    }

    pub(crate) fn answer(&mut self, question: QuestionId, answer: Result<Raw, String>) {
        self.effects.push(Effect::Answer { question, answer });
    }

    pub(crate) fn log(&mut self, text: String) {
        self.effects.push(Effect::Log(text));
    }

    /// Shown with the next change of the screen.
    pub(crate) fn notice(&mut self, text: String, is_error: bool) {
        self.notices.push(Notice {
            text,
            is_error,
            thread: None,
            is_kept: false,
        });
    }

    /// Gives a text back that is nowhere else.
    pub(crate) fn keep(&mut self, text: String) {
        self.notices.push(Notice {
            text,
            is_error: true,
            thread: None,
            is_kept: true,
        });
    }

    /// As [`Self::notice`], about a thread.
    pub(crate) fn news(&mut self, text: String, thread: Option<String>) {
        self.notices.push(Notice {
            text,
            is_error: false,
            thread,
            is_kept: false,
        });
    }

    pub(crate) fn tell(&mut self, notice: Notice) {
        self.notices.push(notice);
    }

    pub(crate) fn take_notices(&mut self) -> Vec<Notice> {
        mem::take(&mut self.notices)
    }

    pub(crate) fn push(&mut self, effect: Effect) {
        self.effects.push(effect);
    }

    pub(crate) fn take(&mut self) -> Vec<Effect> {
        mem::take(&mut self.effects)
    }
}
