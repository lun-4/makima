//! What is around a client in a scenario: the daemon and the network between nodes.

use std::collections::BTreeSet;

use serde_json::{Value, json};
use ukai_core::{LinkId, StreamId};
use ukai_protocol::HELLO;

use crate::fits;

/// The first line of a client's connection between nodes.
const CLIENT: &str = "client";
const URL: &str = "://";
const LINE_END: u8 = b'\n';

pub struct Stream {
    pub id: StreamId,
    pub link: Option<LinkId>,
    /// It has one once the scenario expected something on it.
    pub name: Option<String>,
    /// What the client sent and the scenario did not expect yet.
    pub sent: Vec<Value>,
    pub is_over: bool,
    begun: Vec<u8>,
}

pub struct Dial {
    pub link: LinkId,
    pub node: String,
    pub places: Vec<String>,
}

impl Dial {
    pub fn relay(&self) -> Option<&String> {
        self.places.iter().find(|place| place.contains(URL))
    }
}

/// One that is up.
pub struct Link {
    pub id: LinkId,
    /// Of the stream on which nodes greet each other, until that is open.
    pub first_stream: Option<String>,
}

#[derive(Default)]
pub struct World {
    pub streams: Vec<Stream>,
    pub dials: Vec<Dial>,
    pub links: Vec<Link>,
    /// Why the daemon takes no streams.
    pub gone: Option<String>,
    pub keys: BTreeSet<[u8; 32]>,
    /// The answer to every hello of a client.
    pub welcome: Value,
    /// What is answered whenever the client asks for it.
    pub always: Vec<(Value, Value)>,
}

pub fn answered(id: &Value, answer: &Value) -> String {
    let mut message = answer.clone();
    message["jsonrpc"] = json!("2.0");
    message["id"] = id.clone();
    message.to_string()
}

impl World {
    pub fn open(&mut self, id: StreamId, link: Option<LinkId>) {
        let link_up = self.links.iter_mut().find(|it| Some(it.id) == link);
        self.streams.push(Stream {
            id,
            link,
            name: link_up.and_then(|link| link.first_stream.take()),
            sent: Vec::new(),
            is_over: false,
            begun: Vec::new(),
        });
    }

    /// What the client wrote. Gives the lines that are answered at once.
    pub fn hear(&mut self, id: StreamId, bytes: &[u8]) -> Vec<String> {
        let stream = self.streams.iter_mut();
        let Some(stream) = stream.filter(|it| !it.is_over).find(|it| it.id == id) else {
            return Vec::new();
        };
        stream.begun.extend(bytes);
        let mut answers = Vec::new();
        while let Some(end) = stream.begun.iter().position(|byte| *byte == LINE_END) {
            let line: Vec<u8> = stream.begun.drain(..=end).collect();
            let message: Value = serde_json::from_slice(&line).expect("the core writes JSON");
            if message["type"] == CLIENT {
                continue;
            }
            let mut always = self.always.iter();
            if let Some((_, answer)) = always.find(|(wanted, _)| fits(wanted, &message)) {
                answers.push(answered(&message["id"], answer));
                continue;
            }
            if message["method"] == HELLO {
                answers.push(answered(&message["id"], &self.welcome));
            }
            stream.sent.push(message);
        }
        answers
    }

    /// The link is gone, with all of its streams.
    pub fn end_link(&mut self, link: LinkId) {
        self.dials.retain(|dial| dial.link != link);
        self.links.retain(|it| it.id != link);
        let streams = self.streams.iter_mut();
        for stream in streams.filter(|stream| stream.link == Some(link)) {
            stream.is_over = true;
        }
    }

    pub fn end_all(&mut self) {
        self.dials.clear();
        self.links.clear();
        for stream in &mut self.streams {
            stream.is_over = true;
        }
    }

    /// Takes a message off the stream with this name. The first one names a new stream. What the
    /// client wrote last before it closed one is found on the last that had the name.
    pub fn expect(&mut self, name: &str, is_it: impl Fn(&Value) -> bool) -> Option<Value> {
        let is_named = |stream: &Stream| stream.name.as_deref() == Some(name);
        let has_name = self.streams.iter().any(|it| !it.is_over && is_named(it));
        let open = self.streams.iter().position(|stream| {
            !stream.is_over
                && if has_name {
                    is_named(stream)
                } else {
                    stream.name.is_none() && stream.sent.iter().any(&is_it)
                }
        });
        let closed = || {
            let last = self.streams.iter().rposition(is_named)?;
            let has_it = !has_name && self.streams[last].sent.iter().any(&is_it);
            has_it.then_some(last)
        };
        let found = open.or_else(closed)?;
        let stream = &mut self.streams[found];
        let at = stream.sent.iter().position(is_it)?;
        stream.name = Some(name.to_owned());
        Some(stream.sent.remove(at))
    }

    pub fn all_sent(&self) -> Vec<&Value> {
        self.streams.iter().flat_map(|it| &it.sent).collect()
    }

    fn named(&self, name: &str) -> impl DoubleEndedIterator<Item = &Stream> {
        let streams = self.streams.iter();
        streams.filter(move |stream| stream.name.as_deref() == Some(name))
    }

    pub fn sent_on(&self, name: &str) -> Vec<&Value> {
        self.named(name).flat_map(|stream| &stream.sent).collect()
    }

    pub fn last_named(&self, name: &str) -> Option<&Stream> {
        self.named(name).next_back()
    }

    pub fn skip(&mut self, name: &str) {
        let streams = self.streams.iter_mut();
        for stream in streams.filter(|stream| stream.name.as_deref() == Some(name)) {
            stream.sent.clear();
        }
    }
}
