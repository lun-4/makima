use makima_client::{self as client, Call, Failure, Lines, Question, Raw, refusal_of_unknown};
use ukai_protocol::{HELLO, Hello, PROTOCOL_VERSION};

use crate::{
    effect::Via,
    part::{Turn, read},
    values::StreamId,
    wire::Welcome,
};

/// The first line of a stream between nodes makes it a client's connection.
const CLIENT: &str = "{\"type\":\"client\"}\n";
const WELCOME: &str = "the welcome";

pub(crate) enum Heard<P> {
    /// From here on, requests are answered.
    Welcome(Welcome),
    /// The other end does not go on with this connection.
    TurnedAway(Failure),
    Notice {
        method: String,
        params: Raw,
    },
    /// Somebody waits for [`Connection::refuse_unknown`].
    Question(Question),
    Answer {
        about: P,
        answer: Result<Raw, Failure>,
    },
}

/// What becomes of the pushes that come over a connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Pushes {
    Shown,
    Ignored,
}

/// A client's connection to a daemon: JSON-RPC 2.0, one message per line. `P` is what an answer is
/// about. Everything that comes is handed out in the order it came.
pub(crate) struct Connection<P> {
    pub(crate) stream: StreamId,
    lines: Lines,
    /// `None` is the hello.
    asked: client::Connection<Option<P>>,
    is_welcomed: bool,
}

impl<P> Connection<P> {
    /// Says hello. Ask nothing before the welcome.
    pub(crate) fn open(turn: &mut Turn<'_>, via: Via, pushes: Pushes) -> Self {
        let stream = turn.out.open(via);
        if matches!(via, Via::Link(_)) {
            turn.out.write(stream, CLIENT);
        }
        let hello = Hello {
            protocol_version: PROTOCOL_VERSION,
            token: turn.known.token().to_owned(),
            client: turn.known.name().to_owned(),
            ignores_pushes: pushes == Pushes::Ignored,
            replaces: turn.known.replaced().map(str::to_owned),
        };
        let mut connection = Self {
            stream,
            lines: Lines::default(),
            asked: client::Connection::default(),
            is_welcomed: false,
        };
        connection.send(turn, &Call::new(HELLO, &hello), None);
        connection
    }

    pub(crate) fn ask(&mut self, turn: &mut Turn<'_>, call: &Call, about: P) {
        self.send(turn, call, Some(about));
    }

    fn send(&mut self, turn: &mut Turn<'_>, call: &Call, about: Option<P>) {
        let (_, line) = self.asked.ask(call, about);
        turn.out.write(self.stream, &line);
    }

    /// For what this client does not know, so that nobody waits for it.
    pub(crate) fn refuse_unknown(&self, turn: &mut Turn<'_>, question: &Raw) {
        turn.out.write(self.stream, &refusal_of_unknown(question));
    }

    /// Whether the other end answers requests.
    pub(crate) fn is_welcomed(&self) -> bool {
        self.is_welcomed
    }

    /// The id of the last request. Whoever is at the other end from now on gets others.
    pub(crate) fn last_id(&self) -> i64 {
        self.asked.last_id()
    }

    pub(crate) fn received(&mut self, turn: &mut Turn<'_>, bytes: &[u8]) -> Vec<Heard<P>> {
        let lines = self.lines.push(bytes);
        let heard = lines.iter().filter_map(|line| self.hear(turn, line));
        heard.collect()
    }

    /// One line, without its end.
    pub(crate) fn hear(&mut self, turn: &mut Turn<'_>, line: &[u8]) -> Option<Heard<P>> {
        let heard = match self.asked.hear(line) {
            Ok(heard) => heard?,
            Err(problem) => {
                turn.out.log(problem);
                return None;
            }
        };
        match heard {
            client::Heard::TurnedAway(failure) => Some(Heard::TurnedAway(failure)),
            client::Heard::Notice { method, params } => Some(Heard::Notice { method, params }),
            client::Heard::Question(question) => Some(Heard::Question(question)),
            client::Heard::Answer { about, answer, .. } => match (about, answer) {
                (Some(about), answer) => Some(Heard::Answer { about, answer }),
                (None, Ok(welcome)) => {
                    let welcome = read(turn.out, WELCOME, &welcome)?;
                    self.is_welcomed = true;
                    Some(Heard::Welcome(welcome))
                }
                (None, Err(error)) => Some(Heard::TurnedAway(error)),
            },
        }
    }
}
