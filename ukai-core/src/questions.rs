use std::collections::BTreeMap;

use crate::{
    connection::{Call, Connection, Heard},
    known::Known,
    part::{Part, Turn},
    time::Time,
    values::{QuestionId, Raw, StreamId},
    view::View,
};

pub(crate) const BROKEN: &str = "the connection broke";

/// Who waits for an answer of the daemon.
#[derive(Clone, Copy)]
pub(crate) enum Asker {
    Screen(QuestionId),
    /// Only a failure is told, as a notice.
    Nobody,
}

struct Question {
    connection: Connection<()>,
    call: Call,
    asker: Asker,
}

/// Asks the daemon, each time on a connection of its own: a provider or a copy may take its time.
#[derive(Default)]
pub(crate) struct Questions(BTreeMap<StreamId, Question>);

impl Questions {
    pub(crate) fn ask(&mut self, turn: &mut Turn<'_>, asker: Asker, call: Call) {
        let via = match &turn.known.way {
            Ok(via) => *via,
            Err(reason) => {
                let reason = reason.clone();
                return answer(turn, asker, Err(reason));
            }
        };
        let connection = Connection::open(turn, via);
        let question = Question {
            connection,
            call,
            asker,
        };
        self.0.insert(question.connection.stream, question);
    }
}

fn answer(turn: &mut Turn<'_>, asker: Asker, answer: Result<Raw, String>) {
    match (asker, answer) {
        (Asker::Screen(question), answer) => turn.out.answer(question, answer),
        (Asker::Nobody, Err(error)) => turn.out.notice(error, true),
        (Asker::Nobody, Ok(_)) => {}
    }
}

impl Part for Questions {
    fn moved(&mut self, turn: &mut Turn<'_>) {
        for (_, question) in std::mem::take(&mut self.0) {
            answer(turn, question.asker, Err(BROKEN.to_owned()));
        }
    }

    fn received(&mut self, turn: &mut Turn<'_>, stream: StreamId, bytes: &[u8]) -> bool {
        let Some(question) = self.0.get_mut(&stream) else {
            return false;
        };
        for heard in question.connection.received(turn, bytes) {
            let answered = match heard {
                Heard::Welcome(_) => {
                    question.connection.ask(turn, &question.call, ());
                    continue;
                }
                Heard::Notice { .. } => continue,
                Heard::Answer { answer, .. } => answer,
                Heard::TurnedAway(error) => Err(error),
            };
            answer(turn, question.asker, answered.map_err(|it| it.message));
            turn.out.close(stream);
            self.0.remove(&stream);
            break;
        }
        true
    }

    fn closed(&mut self, turn: &mut Turn<'_>, stream: StreamId, reason: Option<&str>) -> bool {
        let Some(question) = self.0.remove(&stream) else {
            return false;
        };
        let reason = reason.unwrap_or(BROKEN).to_owned();
        answer(turn, question.asker, Err(reason));
        true
    }

    fn deadline(&self) -> Option<Time> {
        None
    }

    fn late(&mut self, _turn: &mut Turn<'_>) {}

    fn show(&mut self, _known: &Known, _views: &mut Vec<View>) {}
}
