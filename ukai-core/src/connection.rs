use std::{borrow::Cow, collections::BTreeMap};

use makima_protocol::rpc::{LINE_END, METHOD_NOT_FOUND};
use serde::Serialize;
use ukai_json::{RawRef, from_slice, record};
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
    Answer {
        about: P,
        answer: Result<Raw, Failure>,
    },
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
    pub(crate) fn open(turn: &mut Turn<'_>, via: Via) -> Self {
        let stream = turn.out.open(via);
        if matches!(via, Via::Link(_)) {
            turn.out.write(stream, CLIENT);
        }
        let hello = Hello {
            protocol_version: PROTOCOL_VERSION,
            token: turn.known.token().to_owned(),
            client: turn.known.name().to_owned(),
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

    pub(crate) fn ask(&mut self, turn: &mut Turn<'_>, call: &Call, about: P) {
        self.send(turn, call, Some(about));
    }

    fn send(&mut self, turn: &mut Turn<'_>, Call(call): &Call, about: Option<P>) {
        self.last_id += 1;
        let id = self.last_id;
        let line = format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},{call}}}{LINE_END}");
        turn.out.write(self.stream, &line);
        self.pending.insert(id, about);
    }

    /// So that nobody waits for it.
    fn refuse(&self, turn: &mut Turn<'_>, id: RawRef<'_>) {
        let message = json(&NOT_HERE);
        let error = format!("{{\"code\":{METHOD_NOT_FOUND},\"message\":{message}}}");
        let id = id.text();
        let line = format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"error\":{error}}}{LINE_END}");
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
            if let Some(id) = envelope.id {
                self.refuse(turn, id);
                return None;
            }
            return Some(Heard::Notice {
                method: method.into_owned(),
                params: raw(envelope.params),
            });
        }
        let answer = envelope.error.map_or(Ok(raw(envelope.result)), Err);
        let Some(id) = envelope.id else {
            // About a message that could not be read, so no other answer comes.
            return answer.err().map(Heard::TurnedAway);
        };
        let about = self.pending.remove(&id.text().parse().ok()?)?;
        match (about, answer) {
            (Some(about), answer) => Some(Heard::Answer { about, answer }),
            (None, Ok(welcome)) => read(turn.out, WELCOME, &welcome).map(Heard::Welcome),
            (None, Err(error)) => Some(Heard::TurnedAway(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use makima_protocol::rpc::{Notification, Request, RequestId, Response, RpcError};
    use serde_json::{Value, json, to_string};
    use test_case::test_case;
    use ukai_json::from_str;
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
