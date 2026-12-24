use std::collections::BTreeMap;

use crate::{
    connection::{Call, Connection, Heard},
    known::Known,
    part::{Part, Turn},
    time::Time,
    values::{AskId, QuestionId, Raw, StreamId},
    view::View,
    wire::Failure,
};

pub(crate) const BROKEN: &str = "the connection broke";

/// Who waits for an answer of the daemon.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Asker {
    Screen(QuestionId),
    /// Only a failure is told, as a notice.
    Nobody,
    #[allow(dead_code, reason = "its part is not built yet, as with the next two")]
    NewThread,
    #[allow(dead_code)]
    Revocation,
    /// An open thread, by its id.
    #[allow(dead_code)]
    Thread(String),
}

/// What a part wants to know, on its way here.
pub(crate) struct Asked {
    pub(crate) id: AskId,
    pub(crate) asker: Asker,
    pub(crate) call: Call,
}

/// On its way to the part that asked.
pub(crate) struct Answered {
    pub(crate) id: AskId,
    pub(crate) asker: Asker,
    pub(crate) answer: Result<Raw, Failure>,
}

struct Question {
    connection: Connection<()>,
    asked: Asked,
}

/// Asks the daemon, each time on a connection of its own: a provider or a copy may take its time.
#[derive(Default)]
pub(crate) struct Questions(BTreeMap<StreamId, Question>);

impl Questions {
    pub(crate) fn ask(&mut self, turn: &mut Turn<'_>, asked: Asked) {
        let via = match &turn.known.way {
            Ok(via) => *via,
            Err(reason) => {
                let failure = Failure::here(reason);
                return answer(turn, asked, Err(failure));
            }
        };
        let connection = Connection::open(turn, via);
        let question = Question { connection, asked };
        self.0.insert(question.connection.stream, question);
    }
}

fn answer(turn: &mut Turn<'_>, Asked { id, asker, .. }: Asked, answer: Result<Raw, Failure>) {
    match (asker, answer) {
        (Asker::Screen(question), answer) => {
            turn.out
                .answer(question, answer.map_err(|error| error.message));
        }
        (Asker::Nobody, Err(error)) => turn.out.notice(error.message, true),
        (Asker::Nobody, Ok(_)) => {}
        (asker @ (Asker::NewThread | Asker::Revocation | Asker::Thread(_)), answer) => {
            turn.out.pass_on(Answered { id, asker, answer });
        }
    }
}

impl Part for Questions {
    fn forgot(&mut self, turn: &mut Turn<'_>) {
        for stream in self.0.keys() {
            turn.out.close(*stream);
        }
        self.moved(turn);
    }

    fn moved(&mut self, turn: &mut Turn<'_>) {
        for (_, question) in std::mem::take(&mut self.0) {
            answer(turn, question.asked, Err(Failure::here(BROKEN)));
        }
    }

    fn received(&mut self, turn: &mut Turn<'_>, stream: StreamId, bytes: &[u8]) -> bool {
        let Some(question) = self.0.get_mut(&stream) else {
            return false;
        };
        for heard in question.connection.received(turn, bytes) {
            let answered = match heard {
                Heard::Welcome(_) => {
                    question.connection.ask(turn, &question.asked.call, ());
                    continue;
                }
                Heard::Notice { .. } => continue,
                Heard::Answer { answer, .. } => answer,
                Heard::TurnedAway(error) => Err(error),
            };
            turn.out.close(stream);
            if let Some(question) = self.0.remove(&stream) {
                answer(turn, question.asked, answered);
            }
            break;
        }
        true
    }

    fn closed(&mut self, turn: &mut Turn<'_>, stream: StreamId, reason: Option<&str>) -> bool {
        let Some(question) = self.0.remove(&stream) else {
            return false;
        };
        let failure = Failure::here(reason.unwrap_or(BROKEN));
        answer(turn, question.asked, Err(failure));
        true
    }

    fn deadline(&self) -> Option<Time> {
        None
    }

    fn late(&mut self, _turn: &mut Turn<'_>) {}

    fn show(&mut self, _known: &Known, _views: &mut Vec<View>) {}
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::*;
    use crate::{effect::Via, known::NOT_CONNECTED, out::Out, replay::Replay, stored::Stored};

    const METHOD: &str = "_ukai/threads/route";
    const REASON: &str = "desk is offline";
    const CODE: i64 = -32002;
    const STREAM: StreamId = StreamId(1);

    #[test_case(None, "null" ; "an_answer")]
    #[test_case(Some(CODE), "[1]" ; "a_failure_with_what_it_is_about")]
    fn a_part_gets_the_answer_to_what_it_asked(code: Option<i64>, data: &str) {
        let mut known = Known::new(&Replay::start(""), Stored::default());
        known.way = Ok(Via::Daemon);
        let mut out = Out::default();
        let id = out.ask(Asker::NewThread, Call::without_params(METHOD));
        let asked = out.take_asked().remove(0);
        let now = Time::default();
        let (known, out) = (&mut known, &mut out);
        let mut turn = Turn { now, known, out };
        let mut questions = Questions::default();
        questions.ask(&mut turn, asked);
        let welcome = json!({ "id": 1, "result": { "node": "" } });
        let answer = match code {
            Some(code) => {
                json!({ "id": 2, "error": { "code": code, "message": REASON, "data": [1] } })
            }
            None => json!({ "id": 2, "result": null }),
        };
        for said in [welcome, answer] {
            let line = format!("{said}\n");
            assert!(questions.received(&mut turn, STREAM, line.as_bytes()));
        }
        let [answered] = turn.out.take_answered().try_into().ok().unwrap();
        assert_eq!((answered.id, answered.asker), (id, Asker::NewThread));
        match answered.answer {
            Ok(answer) => assert_eq!((None, answer.text()), (code, data)),
            Err(failure) => {
                assert_eq!(
                    (Some(failure.code), failure.message.as_str()),
                    (code, REASON)
                );
                assert_eq!(failure.data.unwrap().text(), data);
            }
        }
    }

    #[test]
    fn without_a_way_the_answer_is_why() {
        let mut known = Known::new(&Replay::start(""), Stored::default());
        let mut out = Out::default();
        out.ask(Asker::Revocation, Call::without_params(METHOD));
        let asked = out.take_asked().remove(0);
        let now = Time::default();
        let (known, out) = (&mut known, &mut out);
        Questions::default().ask(&mut Turn { now, known, out }, asked);
        let answered = out.take_answered().remove(0);
        assert_eq!(answered.answer, Err(Failure::here(NOT_CONNECTED)));
    }
}
