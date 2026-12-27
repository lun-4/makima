use std::{borrow::Cow, collections::BTreeMap};

use makima_json::{RawRef, from_slice, record};
use makima_protocol::rpc::{LINE_END, METHOD_NOT_FOUND};
use serde::Serialize;
use ukai_protocol::{HELLO, Hello, PROTOCOL_VERSION};

use crate::{
    effect::Via,
    lines::Lines,
    part::{Turn, json, read},
    values::{Raw, StreamId},
    wire::{Failure, Welcome},
};

/// The first line of a stream between nodes makes it a client's connection.
const CLIENT: &str = "{\"type\":\"client\"}\n";
const WELCOME: &str = "the welcome";
const NO_PARAMS: &str = "{}";
pub(crate) const NOT_HERE: &str = "this client cannot do that";

/// A method with its parameters, ready to be sent.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Call(String);

impl Call {
    pub(crate) fn new(method: &str, params: &impl Serialize) -> Self {
        Self::of(method, &json(params))
    }

    pub(crate) fn without_params(method: &str) -> Self {
        Self::of(method, NO_PARAMS)
    }

    /// Without the braces around it.
    #[cfg(test)]
    pub(crate) fn text(&self) -> &str {
        &self.0
    }

    fn of(method: &str, params: &str) -> Self {
        // In JSON, one can only be a blank between values, and here it would end the message.
        let params = params.replace(LINE_END, " ");
        Self(format!("\"method\":{},\"params\":{params}", json(&method)))
    }
}

record! {
    /// One message. What it carries is read only by who knows its type.
    struct Envelope<'a> {
        id: Option<RawRef<'a>>,
        method: Option<Cow<'a, str>>,
        params: Option<RawRef<'a>>,
        result: Option<RawRef<'a>>,
        error: Option<Failure>,
    }
}

pub(crate) enum Heard<P> {
    /// From here on, requests are answered.
    Welcome(Welcome),
    /// The other end does not go on with this connection.
    TurnedAway(Failure),
    Notice {
        method: String,
        params: Raw,
    },
    /// Somebody waits for [`Connection::answer`] or [`Connection::refuse`].
    Question(Question),
    Answer {
        request: i64,
        about: P,
        answer: Result<Raw, Failure>,
    },
}

/// A request of the other end.
pub(crate) struct Question {
    pub(crate) id: Raw,
    pub(crate) method: String,
    pub(crate) params: Raw,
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
    last_id: i64,
    /// `None` is the hello.
    pending: BTreeMap<i64, Option<P>>,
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
        };
        let mut connection = Self {
            stream,
            lines: Lines::default(),
            last_id: 0,
            pending: BTreeMap::new(),
        };
        connection.send(turn, &Call::new(HELLO, &hello), None);
        connection
    }

    /// Gives the id of the request, which a worker may name before it answers.
    pub(crate) fn ask(&mut self, turn: &mut Turn<'_>, call: &Call, about: P) -> i64 {
        self.send(turn, call, Some(about))
    }

    fn send(&mut self, turn: &mut Turn<'_>, Call(call): &Call, about: Option<P>) -> i64 {
        self.last_id += 1;
        let id = self.last_id;
        self.write(turn, &format!("\"id\":{id},{call}"));
        self.pending.insert(id, about);
        id
    }

    /// Nobody answers it.
    pub(crate) fn tell(&self, turn: &mut Turn<'_>, Call(call): &Call) {
        self.write(turn, call);
    }

    /// `result` is JSON.
    pub(crate) fn answer(&self, turn: &mut Turn<'_>, question: &Raw, result: &str) {
        let id = question.text();
        self.write(turn, &format!("\"id\":{id},\"result\":{result}"));
    }

    pub(crate) fn refuse(&self, turn: &mut Turn<'_>, question: &Raw, code: i64, reason: &str) {
        let id = question.text();
        let message = json(&reason);
        let error = format!("{{\"code\":{code},\"message\":{message}}}");
        self.write(turn, &format!("\"id\":{id},\"error\":{error}"));
    }

    /// For what this client does not know, so that nobody waits for it.
    pub(crate) fn refuse_unknown(&self, turn: &mut Turn<'_>, question: &Raw) {
        self.refuse(turn, question, METHOD_NOT_FOUND, NOT_HERE);
    }

    fn write(&self, turn: &mut Turn<'_>, fields: &str) {
        let line = format!("{{\"jsonrpc\":\"2.0\",{fields}}}{LINE_END}");
        turn.out.write(self.stream, &line);
    }

    pub(crate) fn received(&mut self, turn: &mut Turn<'_>, bytes: &[u8]) -> Vec<Heard<P>> {
        let lines = self.lines.push(bytes);
        let heard = lines.iter().filter_map(|line| self.hear(turn, line));
        heard.collect()
    }

    fn hear(&mut self, turn: &mut Turn<'_>, line: &[u8]) -> Option<Heard<P>> {
        let envelope = match from_slice::<Envelope<'_>>(line) {
            Ok(envelope) => envelope,
            Err(error) => {
                turn.out.log(format!("a message does not decode: {error}"));
                return None;
            }
        };
        let raw = |value: Option<RawRef<'_>>| value.map(Raw::from).unwrap_or_default();
        if let Some(method) = envelope.method {
            let (method, params) = (method.into_owned(), raw(envelope.params));
            return Some(match envelope.id {
                Some(id) => Heard::Question(Question {
                    id: id.into(),
                    method,
                    params,
                }),
                None => Heard::Notice { method, params },
            });
        }
        let answer = envelope.error.map_or(Ok(raw(envelope.result)), Err);
        let Some(id) = envelope.id else {
            // About a message that could not be read, so no other answer comes.
            return answer.err().map(Heard::TurnedAway);
        };
        let request = id.text().parse().ok()?;
        let about = self.pending.remove(&request)?;
        match (about, answer) {
            (Some(about), answer) => Some(Heard::Answer {
                request,
                about,
                answer,
            }),
            (None, Ok(welcome)) => read(turn.out, WELCOME, &welcome).map(Heard::Welcome),
            (None, Err(error)) => Some(Heard::TurnedAway(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use makima_json::from_str;
    use makima_protocol::rpc::{Notification, Request, RequestId, Response, RpcError};
    use serde_json::{Value, json, to_string};
    use test_case::test_case;
    use ukai_protocol::{EVENT, REFUSED_CODE};

    use super::*;

    const ID: i64 = 7;
    const ASKED: &str = "asked";

    fn request() -> impl Serialize {
        let id = RequestId::Text(ASKED.to_owned());
        Request::new(id, ASKED, &json!({ "a": [1] })).unwrap()
    }

    fn result(result: Value) -> impl Serialize {
        Response::result(RequestId::Number(ID), &result).unwrap()
    }

    fn failure() -> impl Serialize {
        Response::error(None, RpcError::new(REFUSED_CODE, NOT_HERE))
    }

    fn notice() -> impl Serialize {
        Notification::new(EVENT, &Value::Null).unwrap()
    }

    #[test_case(&request(), [Some("\"asked\""), Some(ASKED), Some(r#"{"a":[1]}"#), None], None ; "a_request")]
    #[test_case(&notice(), [None, Some(EVENT), None, None], None ; "a_notice_without_params")]
    #[test_case(&result(json!([])), [Some("7"), None, None, Some("[]")], None ; "a_result")]
    #[test_case(&result(Value::Null), [Some("7"), None, None, None], None ; "an_empty_result")]
    #[test_case(&failure(), [None; 4], Some(REFUSED_CODE) ; "an_error_about_nothing")]
    fn envelopes_are_read_as_written(
        written: &impl Serialize,
        expected: [Option<&str>; 4],
        code: Option<i64>,
    ) {
        let line = to_string(written).unwrap();
        let read: Envelope<'_> = from_str(&line).unwrap();
        let [id, params, result] =
            [read.id, read.params, read.result].map(|it| it.map(RawRef::text));
        assert_eq!([id, read.method.as_deref(), params, result], expected);
        assert_eq!(read.error.map(|error| error.code), code);
    }
}
