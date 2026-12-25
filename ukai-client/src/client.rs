//! A blocking connection for requests and events.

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
use ukai_protocol::{
    Asks, Event, HELLO, Hello, Mark, PROTOCOL_VERSION, Records, Request, Welcome, ask,
};

use crate::discovery::{NoDaemon, OtherVersion, find};

const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Error)]
pub enum ClientError {
    #[error(transparent)]
    NoDaemon(#[from] NoDaemon),
    #[error(transparent)]
    OtherVersion(#[from] OtherVersion),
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
    /// Finds this machine's daemon and says hello, as somebody who asks and shows no pushes.
    pub fn connect(dir: &StateDir, name: &str) -> Result<Self, ClientError> {
        let daemon = find(dir)?;
        daemon.check_version()?;
        let hello = Hello {
            protocol_version: PROTOCOL_VERSION,
            token: daemon.token,
            client: name.to_owned(),
            ignores_pushes: true,
        };
        Self::connect_with(daemon.port, &hello)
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
                device_token: None,
            },
        };
        client.welcome = client.exchange(HELLO, json!(hello))?;
        Ok(client)
    }

    /// Lifts the limit on answers and events. A slow request does so too, for good.
    pub fn wait_forever(&mut self) -> Result<(), ClientError> {
        Ok(self.writer.set_read_timeout(None)?)
    }

    /// How long the daemon may take for an answer from here on.
    pub fn wait_at_most(&self, limit: Duration) -> io::Result<()> {
        self.writer.set_read_timeout(Some(limit))
    }

    /// False once the daemon hung up, so that nothing sent now reaches it.
    pub fn is_connected(&self) -> bool {
        if self.writer.set_nonblocking(true).is_err() {
            return false;
        }
        let read = self.writer.peek(&mut [0]);
        let blocks = self.writer.set_nonblocking(false).is_ok();
        let open = match read {
            Ok(bytes) => bytes > 0,
            Err(error) => error.kind() == io::ErrorKind::WouldBlock,
        };
        open && blocks
    }

    pub fn request<T: DeserializeOwned>(
        &mut self,
        request: impl Asks<T>,
    ) -> Result<T, ClientError> {
        let id = self.send_request(&request.into_request())?;
        self.answer(&id)
    }

    /// Sends a request whose answer [`Self::answer`] waits for.
    pub fn send_request(&mut self, request: &Request) -> Result<RequestId, ClientError> {
        if request.is(Mark::Slow) {
            self.wait_forever()?;
        }
        let mut wire = serde_json::to_value(request)?;
        let method = wire["method"].as_str().unwrap_or_default().to_owned();
        self.send(&method, wire["params"].take())
    }

    fn exchange<T: DeserializeOwned>(
        &mut self,
        method: &str,
        params: Value,
    ) -> Result<T, ClientError> {
        let id = self.send(method, params)?;
        self.answer(&id)
    }

    fn send(&mut self, method: &str, params: Value) -> Result<RequestId, ClientError> {
        self.last_id += 1;
        let id = RequestId::Number(self.last_id);
        let request = Message::Request(RpcRequest::new(id.clone(), method, &params)?);
        self.writer.write_all(request.encode()?.as_bytes())?;
        Ok(id)
    }

    /// Waits for an answer, and keeps the events before it.
    pub fn answer<T: DeserializeOwned>(&mut self, id: &RequestId) -> Result<T, ClientError> {
        loop {
            match self.read()? {
                Message::Response(response) if response.id.as_ref().is_none_or(|got| got == id) => {
                    return Ok(response.into_result()?);
                }
                message => self.keep_event(message)?,
            }
        }
    }

    /// Makes this connection a channel to a thread. What the thread sent already is in the reader.
    pub fn open(
        mut self,
        machine: &str,
        thread: &str,
    ) -> Result<(BufReader<TcpStream>, TcpStream), ClientError> {
        self.request(ask::OpenThread {
            machine: machine.to_owned(),
            thread: thread.to_owned(),
        })?;
        Ok((self.reader, self.writer))
    }

    /// Everything that a thread has stored, without a worker: every record with its ord, as JSON.
    pub fn read_thread(
        &mut self,
        machine: &str,
        thread: &str,
    ) -> Result<Vec<(u64, String)>, ClientError> {
        let mut all: Vec<(u64, String)> = Vec::new();
        loop {
            let Records { records, more } = self.request(ask::ReadThread {
                machine: machine.to_owned(),
                thread: thread.to_owned(),
                after_ord: all.last().map(|(ord, _)| *ord),
            })?;
            let done = !more || records.is_empty();
            all.extend(records);
            if done {
                return Ok(all);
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

#[cfg(test)]
mod tests {
    use std::{net::TcpListener, thread};

    use makima_protocol::rpc::Response;

    use super::*;

    /// Answers every request with the next of `answers`.
    fn client_of(answers: Vec<Value>) -> Client {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let requests = BufReader::new(stream.try_clone().unwrap()).lines();
            for (line, answer) in requests.zip(answers) {
                let Ok(Message::Request(request)) = Message::decode(&line.unwrap()) else {
                    panic!("not a request");
                };
                let response = Response::result(request.id, &answer).unwrap();
                let line = Message::Response(response).encode().unwrap();
                stream.write_all(line.as_bytes()).unwrap();
            }
        });
        let hello = Hello {
            protocol_version: PROTOCOL_VERSION,
            token: String::new(),
            client: String::new(),
            ignores_pushes: true,
        };
        Client::connect_with(port, &hello).unwrap()
    }

    /// The news of a copy come after the answer that has its id, and may take as long.
    #[test]
    fn the_limit_is_lifted_by_the_first_slow_request_and_stays_so() {
        let welcome = json!(Welcome {
            protocol_version: PROTOCOL_VERSION,
            makima_version: String::new(),
            node: String::new(),
            device_token: None,
        });
        let mut client = client_of(vec![welcome, json!([]), json!([]), json!([])]);
        client.request(ask::ListNodes {}).unwrap();
        assert_eq!(client.writer.read_timeout().unwrap(), Some(ANSWER_TIMEOUT));
        client.request(ask::ListThreads {}).unwrap();
        client.request(ask::ListNodes {}).unwrap();
        assert_eq!(client.writer.read_timeout().unwrap(), None);
    }
}
