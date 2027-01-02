use std::collections::BTreeMap;

use makima_client::{Call, Failure, QuestionId, Raw, Time};

use ukai_protocol::NOT_SENT_CODE;

use crate::{
    connection::{Connection, Heard, Pushes},
    effect::Failed,
    known::Known,
    part::{Part, Turn},
    values::{AskId, StreamId},
    view::View,
};

/// What was asked may have been done.
pub(crate) const BROKEN: &str = "the connection broke";

/// Who waits for an answer of the daemon.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Asker {
    Screen(QuestionId),
    /// Only a failure is told, as a notice.
    Nobody,
    /// As [`Self::Nobody`], and this notice tells that it worked.
    Told(String),
    NewThread(Topic),
    Revocation,
    /// An open thread, by its id.
    Thread(String),
}

/// What the form for a new thread wants to know.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Topic {
    /// Where a message goes.
    Way,
    /// What copying the project takes.
    Copy,
    Models,
    /// Not only to know: this starts the thread.
    Start,
}

impl Asker {
    /// A newer question takes the place of the one before, which gets no answer any more.
    fn wants_newest(&self) -> bool {
        matches!(
            self,
            Self::Revocation | Self::NewThread(Topic::Way | Topic::Copy | Topic::Models)
        )
    }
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
    /// Whether it went out to the daemon, which may have done it from then on.
    is_sent: bool,
}

/// Asks the daemon, each time on a connection of its own: a provider or a copy may take its time.
#[derive(Default)]
pub(crate) struct Questions(BTreeMap<StreamId, Question>);

impl Questions {
    /// Whether the daemon has not said yet that it did what the user wants.
    pub(crate) fn has_orders(&self) -> bool {
        let is_order =
            |asker: &Asker| matches!(asker, Asker::Screen(_) | Asker::Nobody | Asker::Told(_));
        self.0
            .values()
            .any(|question| is_order(&question.asked.asker))
    }

    pub(crate) fn ask(&mut self, turn: &mut Turn<'_>, asked: Asked) {
        if asked.asker.wants_newest() {
            self.0.retain(|stream, question| {
                let is_older = question.asked.asker == asked.asker;
                if is_older {
                    turn.out.close(*stream);
                }
                !is_older
            });
        }
        let via = match &turn.known.way {
            Ok(via) => *via,
            Err(reason) => {
                let failure = Failure::here(reason);
                return answer(turn, asked, Err(failure), false);
            }
        };
        let connection = Connection::open(turn, via, Pushes::Ignored);
        let question = Question {
            connection,
            asked,
            is_sent: false,
        };
        self.0.insert(question.connection.stream, question);
    }
}

/// {is_sent}: the question went out.
fn answer(
    turn: &mut Turn<'_>,
    Asked { id, asker, .. }: Asked,
    answer: Result<Raw, Failure>,
    is_sent: bool,
) {
    match (asker, answer) {
        (Asker::Screen(question), answer) => {
            let failed = |failure: Failure| Failed {
                may_be_done: is_sent && failure.code != NOT_SENT_CODE,
                text: failure.message,
            };
            turn.out.answer(question, answer.map_err(failed));
        }
        (Asker::Nobody | Asker::Told(_), Err(error)) => turn.out.notice(error.message, true),
        (Asker::Told(text), Ok(_)) => turn.out.notice(text, false),
        (Asker::Nobody, Ok(_)) => {}
        (asker @ (Asker::NewThread(_) | Asker::Revocation | Asker::Thread(_)), answer) => {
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
            let failure = Failure::here(BROKEN);
            answer(turn, question.asked, Err(failure), question.is_sent);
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
                    question.is_sent = true;
                    continue;
                }
                Heard::Notice { .. } => continue,
                Heard::Question(asked) => {
                    question.connection.refuse_unknown(turn, &asked.id);
                    continue;
                }
                Heard::Answer { answer, .. } => answer,
                Heard::TurnedAway(error) => Err(error),
            };
            turn.out.close(stream);
            if let Some(question) = self.0.remove(&stream) {
                answer(turn, question.asked, answered, question.is_sent);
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
        answer(turn, question.asked, Err(failure), question.is_sent);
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
    use makima_client::NOT_CONNECTED;
    use serde_json::json;
    use test_case::test_case;

    use super::*;
    use crate::{
        effect::{Effect, Via},
        out::Out,
        replay::Replay,
        stored::Stored,
    };

    const METHOD: &str = "_ukai/threads/route";
    const REASON: &str = "desk is offline";
    const CODE: i64 = -32002;
    const STREAM: StreamId = StreamId(1);
    const ASKER: Asker = Asker::NewThread(Topic::Way);

    #[test_case(None, "null" ; "an_answer")]
    #[test_case(Some(CODE), "[1]" ; "a_failure_with_what_it_is_about")]
    fn a_part_gets_the_answer_to_what_it_asked(code: Option<i64>, data: &str) {
        let mut known = Known::new(&Replay::start(""), Stored::default());
        known.way = Ok(Via::Daemon);
        let mut out = Out::default();
        let id = out.ask(ASKER, Call::without_params(METHOD));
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
        assert_eq!((answered.id, answered.asker), (id, ASKER));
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

    #[test_case(ASKER, ASKER, true ; "the_same_again")]
    #[test_case(ASKER, Asker::NewThread(Topic::Copy), false ; "something_else")]
    #[test_case(Asker::Nobody, Asker::Nobody, false ; "what_only_has_to_be_done")]
    fn a_newer_question_takes_the_place_of(older: Asker, newer: Asker, is_dropped: bool) {
        let mut known = Known::new(&Replay::start(""), Stored::default());
        known.way = Ok(Via::Daemon);
        let mut out = Out::default();
        for asker in [older, newer] {
            out.ask(asker, Call::without_params(METHOD));
        }
        let asked = out.take_asked();
        let now = Time::default();
        let (known, out) = (&mut known, &mut out);
        let mut turn = Turn { now, known, out };
        let mut questions = Questions::default();
        for asked in asked {
            questions.ask(&mut turn, asked);
        }
        let closed = Effect::Close { stream: STREAM };
        assert_eq!(turn.out.take().contains(&closed), is_dropped);
        assert!(turn.out.take_answered().is_empty());
    }

    /// Only what certainly never reached the daemon, or what it says it did not do, was not done.
    #[test_case(false, None, false ; "closed_before_it_went_out")]
    #[test_case(true, None, true ; "closed_after_it_went_out")]
    #[test_case(true, Some(NOT_SENT_CODE), false ; "not_sent_says_the_daemon")]
    #[test_case(true, Some(CODE), true ; "another_failure_of_the_daemon")]
    fn a_failure_says_whether_it_may_have_been_done(
        is_welcome: bool,
        failure: Option<i64>,
        may_be_done: bool,
    ) {
        const CLOSED: &str = "the daemon closed the connection";
        let mut known = Known::new(&Replay::start(""), Stored::default());
        known.way = Ok(Via::Daemon);
        let mut out = Out::default();
        let question = QuestionId(1);
        out.ask(Asker::Screen(question), Call::without_params(METHOD));
        let asked = out.take_asked().remove(0);
        let now = Time::default();
        let (known, out) = (&mut known, &mut out);
        let mut turn = Turn { now, known, out };
        let mut questions = Questions::default();
        questions.ask(&mut turn, asked);
        if is_welcome {
            let welcome = json!({ "id": 1, "result": { "node": "" } });
            assert!(questions.received(&mut turn, STREAM, format!("{welcome}\n").as_bytes()));
        }
        let text = match failure {
            Some(code) => {
                let error = json!({ "id": 2, "error": { "code": code, "message": REASON } });
                assert!(questions.received(&mut turn, STREAM, format!("{error}\n").as_bytes()));
                REASON
            }
            None => {
                assert!(questions.closed(&mut turn, STREAM, Some(CLOSED)));
                CLOSED
            }
        };
        let failed = Failed {
            text: text.to_owned(),
            may_be_done,
        };
        let answered = Effect::Answer {
            question,
            answer: Err(failed),
        };
        assert!(turn.out.take().contains(&answered));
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

/// A page with a daemon that answers what a test says.
#[cfg(test)]
pub(crate) mod desk {
    use std::collections::VecDeque;

    use serde_json::{Value, json};
    use ukai_protocol::HELLO;

    use crate::{
        Action, Effect, Input, Start,
        replay::Replay,
        values::StreamId,
        view::View,
        wire::{LIST_NODES, LIST_PROJECTS, LIST_THREADS},
    };

    pub(crate) struct Desk {
        replay: Replay,
        /// With all that was saved.
        start: Start,
        machines: Vec<String>,
        projects: Vec<String>,
        /// What was asked and not answered yet.
        waiting: Vec<(StreamId, Value)>,
        views: Vec<View>,
    }

    impl Desk {
        /// Each machine and each project has its name as its id.
        pub(crate) fn new(machines: &[&str], projects: &[&str]) -> Self {
            let mut start = Replay::start("");
            start.is_served = true;
            let mut desk = Self {
                replay: Replay::new(start.clone()),
                start,
                machines: machines.iter().map(ToString::to_string).collect(),
                projects: projects.iter().map(ToString::to_string).collect(),
                waiting: Vec::new(),
                views: Vec::new(),
            };
            desk.connect();
            desk
        }

        /// The app is killed, and comes back with what it had saved.
        pub(crate) fn restart(&mut self) {
            self.replay = Replay::new(self.start.clone());
            self.waiting.clear();
            self.views.clear();
            self.connect();
        }

        fn connect(&mut self) {
            self.give(Input::Awake);
            let machines = &self.machines;
            let nodes = machines
                .iter()
                .map(|name| json!({ "id": name, "name": name, "online": true, "this": false }));
            let projects = self.projects.iter().map(|name| {
                let primary = json!({ "machine": machines[0], "path": "/" });
                json!({ "id": name, "name": name, "primary": primary, "copies": [] })
            });
            let (nodes, projects) = (nodes.collect(), projects.collect());
            self.answer(LIST_NODES, &nodes);
            self.answer(LIST_PROJECTS, &projects);
            self.answer(LIST_THREADS, &json!([]));
        }

        pub(crate) fn wait(&mut self, ms: u64) {
            self.replay.wait(ms);
            self.give(Input::Tick);
        }

        pub(crate) fn sleep(&mut self) {
            self.give(Input::Asleep);
        }

        pub(crate) fn act(&mut self, action: Action) {
            self.give(Input::Act(action));
        }

        fn give(&mut self, input: Input) {
            let mut inputs = VecDeque::from([input]);
            while let Some(input) = inputs.pop_front() {
                for effect in self.replay.give(input) {
                    match effect {
                        Effect::Open { stream, .. } => {
                            let welcome = json!({ "id": 1, "result": { "node": "" } });
                            inputs.push_back(said(stream, &welcome));
                        }
                        Effect::Write { stream, bytes } => {
                            let asked: Value = serde_json::from_slice(&bytes).unwrap();
                            if asked["method"] != HELLO {
                                self.waiting.push((stream, asked));
                            }
                        }
                        Effect::Close { stream } => self.waiting.retain(|(of, _)| *of != stream),
                        Effect::Save { slot, text, .. } => {
                            self.start.stored.remove(&slot);
                            self.start.stored.extend(text.map(|text| (slot, text)));
                        }
                        Effect::Show(views) => {
                            self.views.extend(views);
                            inputs.push_back(Input::Drawn);
                        }
                        _ => {}
                    }
                }
            }
        }

        /// The parameters of every such question that waits for its answer.
        pub(crate) fn asked(&self, method: &str) -> Vec<&Value> {
            let asked = self.waiting.iter().map(|(_, asked)| asked);
            let asked = asked.filter(|asked| asked["method"] == method);
            asked.map(|asked| &asked["params"]).collect()
        }

        fn say(&mut self, method: &str, what: &str, answer: &Value) {
            let mut waiting = self.waiting.iter();
            let at = waiting.position(|(_, asked)| asked["method"] == method);
            let (stream, asked) = self.waiting.remove(at.expect("it was asked"));
            self.give(said(stream, &json!({ "id": asked["id"], what: answer })));
        }

        pub(crate) fn answer(&mut self, method: &str, result: &Value) {
            self.say(method, "result", result);
        }

        pub(crate) fn fail(&mut self, method: &str, code: i64, message: &str, data: &Value) {
            let error = json!({ "code": code, "message": message, "data": data });
            self.say(method, "error", &error);
        }

        /// Everything that was shown since the last call.
        pub(crate) fn views(&mut self) -> Vec<View> {
            std::mem::take(&mut self.views)
        }
    }

    fn said(stream: StreamId, message: &Value) -> Input {
        let bytes = format!("{message}\n").into_bytes();
        Input::Received { stream, bytes }
    }
}
