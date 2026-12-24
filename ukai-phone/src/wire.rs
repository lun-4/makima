//! One client connection to the daemon: JSON-RPC 2.0, one message per line, both ways. Everything
//! that comes is handed out in the order it came, answers too: what a worker sends before an answer
//! counts before it.

use std::{collections::VecDeque, mem, sync::Arc};

use makima_protocol::{
    method::{Method, RequestMethod},
    rpc::{LINE_END, Message, Notification, Outcome, Request, RequestId, Response, RpcError},
};
use serde::{Serialize, de::DeserializeOwned};
use ukai_net::{ByteReader, ByteStream, ByteWriter};
use ukai_protocol::{Asks, HELLO, Hello, PROTOCOL_VERSION, Welcome};

use crate::{failure::Failure, phone::Phone};

/// The first line of a stream makes it a client's connection.
const CLIENT: &str = "{\"type\":\"client\"}\n";
const HUNG_UP: &str = "the machine hung up";

pub(crate) struct Wire {
    reader: ByteReader,
    writer: ByteWriter,
    last_id: i64,
    /// The beginning of a line whose end did not come yet.
    line: Vec<u8>,
    heard: VecDeque<Message>,
}

impl Wire {
    /// A connection that has said hello.
    pub(crate) async fn open(phone: &Arc<Phone>) -> Result<Self, Failure> {
        let ByteStream { reader, writer } = phone.open().await?;
        let mut wire = Self {
            reader,
            writer,
            last_id: 0,
            line: Vec::new(),
            heard: VecDeque::new(),
        };
        wire.write(CLIENT.to_owned()).await?;
        let hello = Hello {
            protocol_version: PROTOCOL_VERSION,
            token: String::new(),
            client: phone.name().to_owned(),
        };
        let id = wire.request(HELLO, &hello).await?;
        wire.answer::<Welcome>(id).await?;
        Ok(wire)
    }

    async fn write(&self, line: String) -> Result<(), Failure> {
        let sent = self.writer.send_chunk(line.into_bytes()).await;
        sent.map_err(|_| Failure::Other(HUNG_UP.to_owned()))
    }

    async fn say(&self, message: Message) -> Result<(), Failure> {
        self.write(message.encode().map_err(Failure::other)?).await
    }

    /// Answers with the id that the answer has.
    async fn request(&mut self, method: &str, params: &impl Serialize) -> Result<i64, Failure> {
        self.last_id += 1;
        let id = RequestId::Number(self.last_id);
        let request = Request::new(id, method, params).map_err(Failure::other)?;
        self.say(Message::Request(request)).await?;
        Ok(self.last_id)
    }

    pub(crate) async fn ask<M: RequestMethod>(
        &mut self,
        params: &M::Params,
    ) -> Result<i64, Failure> {
        self.request(M::NAME, params).await
    }

    /// As [`Self::ask`], for what the daemon itself answers.
    pub(crate) async fn ask_daemon<T>(&mut self, asked: impl Asks<T>) -> Result<i64, Failure> {
        let request = serde_json::to_value(asked.into_request()).map_err(Failure::other)?;
        let method = request["method"].as_str().unwrap_or_default().to_owned();
        self.request(&method, &request["params"]).await
    }

    pub(crate) async fn tell<M: Method>(&self, params: &M::Params) -> Result<(), Failure> {
        let notice = Notification::new(M::NAME, params).map_err(Failure::other)?;
        self.say(Message::Notification(notice)).await
    }

    pub(crate) async fn reply<M: RequestMethod>(
        &self,
        id: RequestId,
        result: &M::Result,
    ) -> Result<(), Failure> {
        let response = Response::result(id, result).map_err(Failure::other)?;
        self.say(Message::Response(response)).await
    }

    pub(crate) async fn refuse(&self, id: RequestId, error: RpcError) -> Result<(), Failure> {
        let response = Response::error(Some(id), error);
        self.say(Message::Response(response)).await
    }

    /// Nothing is lost when this is dropped before it is done.
    pub(crate) async fn next(&mut self) -> Result<Message, Failure> {
        loop {
            if let Some(message) = self.next_heard() {
                return Ok(message);
            }
            let chunk = self.reader.next_chunk().await;
            let chunk = chunk.ok().flatten();
            self.push(&chunk.ok_or_else(|| Failure::Other(HUNG_UP.to_owned()))?);
        }
    }

    /// What came already.
    pub(crate) fn next_heard(&mut self) -> Option<Message> {
        self.heard.pop_front()
    }

    fn push(&mut self, chunk: &[u8]) {
        let mut parts = chunk.split(|byte| *byte == LINE_END as u8);
        self.line.extend(parts.next().unwrap_or_default());
        for part in parts {
            let line = mem::replace(&mut self.line, part.to_vec());
            match serde_json::from_slice(&line) {
                Ok(message) => self.heard.push_back(message),
                Err(error) => tracing::warn!(%error, "a message does not decode"),
            }
        }
    }

    /// Passes over everything else that comes before the answer.
    pub(crate) async fn answer<T: DeserializeOwned>(&mut self, id: i64) -> Result<T, Failure> {
        loop {
            if let Message::Response(response) = self.next().await? {
                match (&response.id, &response.outcome) {
                    (Some(RequestId::Number(answered)), _) if *answered == id => {
                        return Ok(response.into_result()?);
                    }
                    // About a message that could not be read, so no other answer comes.
                    (None, Outcome::Error(error)) => return Err(error.clone().into()),
                    _ => {}
                }
            }
        }
    }

    /// Sends what is still on its way first.
    pub(crate) async fn close(self) {
        let _ = smol::unblock(move || self.writer.finish()).await;
    }
}

/// Asks on a connection of its own: a provider or a copy may take its time.
pub(crate) async fn ask<T: DeserializeOwned>(
    phone: &Arc<Phone>,
    asked: impl Asks<T>,
) -> Result<T, Failure> {
    let mut wire = Wire::open(phone).await?;
    let id = wire.ask_daemon(asked).await?;
    let answer = wire.answer(id).await;
    wire.close().await;
    answer
}
