use std::mem;

use crate::{
    effect::{Effect, Via},
    values::{QuestionId, Raw, SaveId, StreamId},
    view::Notice,
};

/// Collects what is to be done, and names streams and saves.
#[derive(Default)]
pub(crate) struct Out {
    effects: Vec<Effect>,
    notices: Vec<Notice>,
    last_stream: u32,
    last_save: u32,
}

impl Out {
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
        });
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
