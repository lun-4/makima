use std::{borrow::Cow, collections::BTreeMap};

use makima_json::{RawRef, from_slice, record};
use makima_protocol::rpc::{LINE_END, METHOD_NOT_FOUND};
use serde::Serialize;

use crate::{out::json, values::Raw, wire::Failure};

const NO_PARAMS: &str = "{}";
pub const NOT_HERE: &str = "this client cannot do that";

/// A method with its parameters, ready to be sent.
#[derive(Debug, Eq, PartialEq)]
pub struct Call(String);

impl Call {
    #[must_use]
    pub fn new(method: &str, params: &impl Serialize) -> Self {
        Self::of(method, &json(params))
    }

    #[must_use]
    pub fn without_params(method: &str) -> Self {
        Self::of(method, NO_PARAMS)
    }

    /// Without the braces around it.
    #[must_use]
    pub fn text(&self) -> &str {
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

pub enum Heard<P> {
    /// About a message that the other end could not read, so no other answer comes.
    TurnedAway(Failure),
    Notice {
        method: String,
        params: Raw,
    },
    /// Somebody waits for an [`answer`] or a [`refusal`].
    Question(Question),
    Answer {
        request: i64,
        about: P,
        answer: Result<Raw, Failure>,
    },
}

/// A request of the other end.
pub struct Question {
    pub id: Raw,
    pub method: String,
    pub params: Raw,
}

/// The client's end of JSON-RPC 2.0, one message per line. `P` is what an answer is about. What is to
/// be written comes back as a line with its end.
pub struct Connection<P> {
    last_id: i64,
    pending: BTreeMap<i64, P>,
}

impl<P> Default for Connection<P> {
    fn default() -> Self {
        Self::after(0)
    }
}

impl<P> Connection<P> {
    /// Goes on where the ids up to `last_id` were used.
    #[must_use]
    pub fn after(last_id: i64) -> Self {
        Self {
            last_id,
            pending: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn last_id(&self) -> i64 {
        self.last_id
    }

    /// Whether an answer to such a request is still to come.
    pub(crate) fn waits_for(&self, is_it: impl Fn(&P) -> bool) -> bool {
        self.pending.values().any(is_it)
    }

    /// Gives the id of the request too, which the other end may name before it answers.
    #[must_use]
    pub fn ask(&mut self, Call(call): &Call, about: P) -> (i64, String) {
        self.last_id += 1;
        let id = self.last_id;
        self.pending.insert(id, about);
        (id, line(&format!("\"id\":{id},{call}")))
    }

    /// `None` for an answer that nobody waits for.
    ///
    /// # Errors
    ///
    /// A line for the log about what does not decode.
    pub fn hear(&mut self, line: &[u8]) -> Result<Option<Heard<P>>, String> {
        let envelope = from_slice::<Envelope<'_>>(line)
            .map_err(|error| format!("a message does not decode: {error}"))?;
        let raw = |value: Option<RawRef<'_>>| value.map(Raw::from).unwrap_or_default();
        if let Some(method) = envelope.method {
            let (method, params) = (method.into_owned(), raw(envelope.params));
            return Ok(Some(match envelope.id {
                Some(id) => Heard::Question(Question {
                    id: id.into(),
                    method,
                    params,
                }),
                None => Heard::Notice { method, params },
            }));
        }
        let answer = envelope.error.map_or(Ok(raw(envelope.result)), Err);
        let Some(id) = envelope.id else {
            return Ok(answer.err().map(Heard::TurnedAway));
        };
        let request = id.text().parse().ok();
        let asked = request.and_then(|request| Some((request, self.pending.remove(&request)?)));
        Ok(asked.map(|(request, about)| Heard::Answer {
            request,
            about,
            answer,
        }))
    }
}

/// Nobody answers it.
#[must_use]
pub fn notification(Call(call): &Call) -> String {
    line(call)
}

/// `result` is JSON.
#[must_use]
pub fn answer(question: &Raw, result: &str) -> String {
    let id = question.text();
    line(&format!("\"id\":{id},\"result\":{result}"))
}

#[must_use]
pub fn refusal(question: &Raw, code: i64, reason: &str) -> String {
    let id = question.text();
    let message = json(&reason);
    let error = format!("{{\"code\":{code},\"message\":{message}}}");
    line(&format!("\"id\":{id},\"error\":{error}"))
}

/// For what this client does not know, so that nobody waits for it.
#[must_use]
pub fn refusal_of_unknown(question: &Raw) -> String {
    refusal(question, METHOD_NOT_FOUND, NOT_HERE)
}

fn line(fields: &str) -> String {
    format!("{{\"jsonrpc\":\"2.0\",{fields}}}{LINE_END}")
}

#[cfg(test)]
mod tests {
    use makima_json::from_str;
    use makima_protocol::rpc::{Notification, Request, RequestId, Response, RpcError};
    use serde_json::{Value, json, to_string};
    use test_case::test_case;

    use super::*;

    const EVENT: &str = "an event";
    const REFUSED_CODE: i64 = -32_001;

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
