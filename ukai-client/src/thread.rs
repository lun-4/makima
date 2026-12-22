//! A thread as a client follows it. The link to its machine may go and come back, and the client
//! still gets every record of the journal once and in order.

use std::{
    io::{BufRead, BufReader, Write},
    net::{Shutdown, TcpStream},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicI64, Ordering},
    },
    thread,
    time::Duration,
};

use makima_protocol::{
    method::{JOURNAL, JOURNAL_SAVED, JOURNAL_START, SUBSCRIBE},
    rpc::{CodecError, Message, Notification, Request, RequestId, Response},
    subscribe::{JournalEvent, JournalSaved, JournalStart, SubscribeParams, SubscribeResult},
};
use makima_storage::StateDir;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, from_value, json};

use crate::client::{Client, ClientError};

const READER_THREAD: &str = "ukai-thread";
/// How many messages wait for a client that does not take them. The machine of the thread waits
/// then, and in the end it hangs up.
const QUEUED: usize = 256;
const FIRST_WAIT: Duration = Duration::from_millis(100);
const LONGEST_WAIT: Duration = Duration::from_secs(1);
const LAST_LINE: &str = "the connection to the thread was lost";

/// What a client hears of a thread.
#[derive(Debug)]
pub enum News {
    /// The channel is open, and everything stored so far was told.
    Ready,
    /// Forget every record, or those after `after_ord`. They come again.
    Rewind { after_ord: Option<u64> },
    /// The next record of the journal.
    Record(Value),
    /// Anything else that the worker says, asks or answers.
    Message(Message),
    /// The link is gone. It is tried again until [`Thread`] is dropped. Whatever was asked is void.
    Lost { reason: String },
}

/// How to get a channel.
pub trait Door: Send + 'static {
    /// Blocks until the channel is open.
    fn open(&mut self) -> Result<(BufReader<TcpStream>, TcpStream), ClientError>;
}

/// Through the daemon of this machine, which may have been restarted meanwhile.
pub struct LocalDoor {
    pub state: StateDir,
    /// What others call this client, as in "answered on phone".
    pub client: String,
    pub machine: String,
    pub thread: String,
}

impl Door for LocalDoor {
    fn open(&mut self) -> Result<(BufReader<TcpStream>, TcpStream), ClientError> {
        Client::connect(&self.state, &self.client)?.open(&self.machine, &self.thread)
    }
}

/// Follows a thread until it is dropped.
pub struct Thread {
    id: String,
    news: flume::Receiver<News>,
    shared: Arc<Shared>,
}

#[derive(Default)]
struct Shared {
    link: Mutex<Link>,
    last_request: AtomicI64,
}

#[derive(Default)]
struct Link {
    writer: Option<TcpStream>,
    /// The client is done.
    closed: bool,
    /// Dropped with the client, which ends a wait.
    waiting: Option<flume::Sender<()>>,
}

fn lock(link: &Mutex<Link>) -> MutexGuard<'_, Link> {
    link.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Where the replay goes on after a lost link.
///
/// A record that was not saved may never be, or land under another ord. So there is a cursor only
/// while everything that came is saved, and otherwise the replay starts over.
#[derive(Debug, Default)]
struct Cursor {
    log_version: Option<u32>,
    next_ord: Option<u64>,
    saved: Option<u64>,
    /// In the middle of a replay from the start.
    starting_over: bool,
}

impl Cursor {
    fn started(&mut self, after_ord: Option<u64>) {
        self.saved = after_ord;
        self.next_ord = after_ord.map(|ord| ord + 1);
        self.starting_over = after_ord.is_none();
    }

    fn received(&mut self, ord: Option<u64>, live: bool) {
        if live {
            self.next_ord = self.next_ord.map(|ord| ord + 1);
        } else {
            self.saved = ord;
            self.next_ord = ord.map(|ord| ord + 1);
        }
    }

    fn caught_up(&mut self, result: SubscribeResult) {
        self.log_version = result.log_version;
        self.next_ord = result.next_ord;
        self.starting_over = false;
    }

    fn after_ord(&self) -> Option<u64> {
        let saved = self.saved?;
        (!self.starting_over && self.next_ord == Some(saved + 1)).then_some(saved)
    }
}

impl Thread {
    /// Returns at once. [`News::Ready`] says when the channel is open.
    pub fn follow(id: &str, door: impl Door) -> std::io::Result<Self> {
        let (tell, news) = flume::bounded(QUEUED);
        let shared = Arc::<Shared>::default();
        let reader = Reader {
            id: id.to_owned(),
            door,
            tell,
            shared: Arc::clone(&shared),
            cursor: Cursor::default(),
        };
        thread::Builder::new()
            .name(READER_THREAD.to_owned())
            .spawn(move || reader.run())?;
        Ok(Self {
            id: id.to_owned(),
            news,
            shared,
        })
    }

    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    #[must_use]
    pub fn news(&self) -> &flume::Receiver<News> {
        &self.news
    }

    /// Sends a request. Its answer comes as a [`News::Message`] with the returned id, unless the
    /// link is lost first.
    pub fn request(&self, method: &str, params: &impl Serialize) -> Result<RequestId, ClientError> {
        let id = self.shared.next_id();
        let request = Request::new(id.clone(), method, params)?;
        self.shared.send(Message::Request(request))?;
        Ok(id)
    }

    pub fn notify(&self, method: &str, params: &impl Serialize) -> Result<(), ClientError> {
        let notification = Notification::new(method, params)?;
        self.shared.send(Message::Notification(notification))
    }

    /// Answers a request of the worker, such as one for permission.
    pub fn answer(&self, id: RequestId, result: &impl Serialize) -> Result<(), ClientError> {
        let response = Response::result(id, result)?;
        self.shared.send(Message::Response(response))
    }

    /// Prompts the main agent.
    pub fn prompt(&self, text: &str) -> Result<RequestId, ClientError> {
        let params = json!({
            "sessionId": self.id,
            "prompt": [{ "type": "text", "text": text }],
        });
        self.request(makima_protocol::acp::SESSION_PROMPT, &params)
    }
}

impl Drop for Thread {
    fn drop(&mut self) {
        let mut link = lock(&self.shared.link);
        link.closed = true;
        link.waiting = None;
        if let Some(writer) = link.writer.take() {
            let _ = writer.shutdown(Shutdown::Both);
        }
    }
}

impl Shared {
    fn next_id(&self) -> RequestId {
        RequestId::Number(self.last_request.fetch_add(1, Ordering::Relaxed) + 1)
    }

    fn send(&self, message: Message) -> Result<(), ClientError> {
        let line = message.encode()?;
        // Whoever writes holds the lock only for this client's own thread.
        let mut writer = lock(&self.link)
            .writer
            .as_ref()
            .ok_or(ClientError::Closed)?
            .try_clone()?;
        Ok(writer.write_all(line.as_bytes())?)
    }
}

struct Reader<D> {
    id: String,
    door: D,
    tell: flume::Sender<News>,
    shared: Arc<Shared>,
    cursor: Cursor,
}

impl<D: Door> Reader<D> {
    fn run(mut self) {
        let mut wait = FIRST_WAIT;
        loop {
            let reason = match self.connect() {
                Ok(followed) => {
                    if followed {
                        wait = FIRST_WAIT;
                    }
                    LAST_LINE.to_owned()
                }
                Err(error) => error.to_string(),
            };
            let (waiting, over) = flume::bounded::<()>(0);
            {
                let mut link = lock(&self.shared.link);
                link.writer = None;
                if link.closed {
                    return;
                }
                link.waiting = Some(waiting);
            }
            if self.tell.send(News::Lost { reason }).is_err() {
                return;
            }
            if over.recv_timeout(wait) == Err(flume::RecvTimeoutError::Disconnected) {
                return;
            }
            wait = (wait * 2).min(LONGEST_WAIT);
        }
    }

    /// Follows the thread over one channel until that ends. Tells whether it ever got ready.
    fn connect(&mut self) -> Result<bool, ClientError> {
        let (mut reader, writer) = self.door.open()?;
        {
            let mut link = lock(&self.shared.link);
            if link.closed {
                return Ok(false);
            }
            link.writer = Some(writer);
        }
        let after_ord = self.cursor.after_ord();
        let subscribe = SubscribeParams {
            session_id: self.id.clone(),
            after_ord,
            log_version: after_ord.and(self.cursor.log_version),
            held: false,
        };
        let subscribed = self.shared.next_id();
        let request = Request::new(subscribed.clone(), SUBSCRIBE, &subscribe)?;
        self.shared.send(Message::Request(request))?;
        let mut ready = false;
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 || !line.ends_with('\n') {
                return Ok(ready);
            }
            let news = match Message::decode(&line)? {
                Message::Response(response) if response.id.as_ref() == Some(&subscribed) => {
                    self.cursor.caught_up(result(response)?);
                    ready = true;
                    News::Ready
                }
                message => self.journal(message)?,
            };
            if self.tell.send(news).is_err() {
                return Ok(ready);
            }
        }
    }

    fn journal(&mut self, message: Message) -> Result<News, ClientError> {
        let Message::Notification(Notification { method, params, .. }) = &message else {
            return Ok(News::Message(message));
        };
        // A worker that serves several sessions tells only of those that were subscribed to.
        Ok(match method.as_str() {
            JOURNAL_START => {
                let JournalStart { after_ord, .. } = from_value(params.clone())?;
                self.cursor.started(after_ord);
                News::Rewind { after_ord }
            }
            JOURNAL => {
                let JournalEvent {
                    ord, live, record, ..
                } = from_value(params.clone())?;
                self.cursor.received(ord, live);
                News::Record(record)
            }
            JOURNAL_SAVED => {
                let JournalSaved { ord, .. } = from_value(params.clone())?;
                self.cursor.saved = Some(ord);
                News::Message(message)
            }
            _ => News::Message(message),
        })
    }
}

fn result<T: DeserializeOwned>(response: Response) -> Result<T, ClientError> {
    let value = response.into_result()?;
    Ok(from_value(value).map_err(CodecError::from)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caught_up(next_ord: u64) -> SubscribeResult {
        SubscribeResult {
            log_version: Some(3),
            next_ord: Some(next_ord),
        }
    }

    #[test]
    fn a_replay_goes_on_only_after_what_is_saved() {
        let mut cursor = Cursor::default();
        assert_eq!(cursor.after_ord(), None);
        cursor.started(None);
        cursor.received(Some(0), false);
        assert_eq!(
            cursor.after_ord(),
            None,
            "in the middle of the first replay"
        );
        cursor.received(Some(1), false);
        cursor.caught_up(caught_up(2));
        assert_eq!(cursor.after_ord(), Some(1));
        cursor.received(None, true);
        cursor.received(None, true);
        assert_eq!(
            cursor.after_ord(),
            None,
            "nothing says that these are saved"
        );
        cursor.saved = Some(2);
        assert_eq!(cursor.after_ord(), None, "one of them is");
        cursor.saved = Some(3);
        assert_eq!(cursor.after_ord(), Some(3));
        cursor.started(Some(3));
        cursor.received(Some(4), false);
        assert_eq!(
            cursor.after_ord(),
            Some(4),
            "a replay that is cut off goes on too"
        );
    }
}
