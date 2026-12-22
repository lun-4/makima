//! A blocking client for command line tools and tests.

use std::{
    collections::VecDeque,
    io::{self, BufRead, BufReader, Write},
    net::{Ipv4Addr, TcpStream},
    time::Duration,
};

use makima_protocol::rpc::{CodecError, Message, Request as RpcRequest, RequestId, RpcError};
use makima_storage::StateDir;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use thiserror::Error;
use ukai_protocol::{Event, HELLO, Hello, PROTOCOL_VERSION, Request, Welcome};

use crate::discovery::{DaemonFile, NO_DAEMON, find};

const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("{NO_DAEMON}")]
    NoDaemon,
    #[error("{0}")]
    Daemon(#[from] RpcError),
    #[error("the daemon closed the connection")]
    Closed,
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("cannot encode the request: {0}")]
    Encode(#[from] serde_json::Error),
    #[error("cannot reach the daemon: {0}")]
    Io(#[from] io::Error),
}

pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    last_id: i64,
    events: VecDeque<Event>,
    pub welcome: Welcome,
}

impl Client {
    /// Finds this machine's daemon and says hello.
    pub fn connect(dir: &StateDir, name: &str) -> Result<Self, ClientError> {
        let DaemonFile { port, token, .. } = find(dir)?.ok_or(ClientError::NoDaemon)?;
        let hello = Hello {
            protocol_version: PROTOCOL_VERSION,
            token,
            client: name.to_owned(),
        };
        Self::connect_with(port, &hello)
    }

    pub fn connect_with(port: u16, hello: &Hello) -> Result<Self, ClientError> {
        let writer = TcpStream::connect((Ipv4Addr::LOCALHOST, port))?;
        writer.set_nodelay(true)?;
        writer.set_read_timeout(Some(ANSWER_TIMEOUT))?;
        let mut client = Self {
            reader: BufReader::new(writer.try_clone()?),
            writer,
            last_id: 0,
            events: VecDeque::new(),
            welcome: Welcome {
                protocol_version: 0,
                makima_version: String::new(),
                node: String::new(),
            },
        };
        client.welcome = client.exchange(HELLO, json!(hello))?;
        Ok(client)
    }

    /// Lifts the limit on answers and events. Listing or copying a big project takes its time.
    pub fn wait_forever(&mut self) -> Result<(), ClientError> {
        Ok(self.writer.set_read_timeout(None)?)
    }

    pub fn request<T: DeserializeOwned>(&mut self, request: &Request) -> Result<T, ClientError> {
        let mut wire = serde_json::to_value(request)?;
        let method = wire["method"].as_str().unwrap_or_default().to_owned();
        self.exchange(&method, wire["params"].take())
    }

    fn exchange<T: DeserializeOwned>(
        &mut self,
        method: &str,
        params: Value,
    ) -> Result<T, ClientError> {
        self.last_id += 1;
        let id = RequestId::Number(self.last_id);
        let request = Message::Request(RpcRequest::new(id.clone(), method, &params)?);
        self.writer.write_all(request.encode()?.as_bytes())?;
        loop {
            match self.read()? {
                Message::Response(response)
                    if response.id.as_ref().is_none_or(|got| *got == id) =>
                {
                    return Ok(response.into_result()?);
                }
                message => self.keep_event(message)?,
            }
        }
    }

    /// Waits for the next event.
    pub fn next_event(&mut self) -> Result<Event, ClientError> {
        loop {
            if let Some(event) = self.events.pop_front() {
                return Ok(event);
            }
            let message = self.read()?;
            self.keep_event(message)?;
        }
    }

    fn keep_event(&mut self, message: Message) -> Result<(), ClientError> {
        if let Message::Notification(notification) = message {
            self.events
                .push_back(serde_json::from_value(notification.params)?);
        }
        Ok(())
    }

    fn read(&mut self) -> Result<Message, ClientError> {
        let mut line = String::new();
        if self.reader.read_line(&mut line)? == 0 {
            return Err(ClientError::Closed);
        }
        Ok(Message::decode(&line)?)
    }
}
