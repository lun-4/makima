//! The worker protocol on a loopback socket: one JSON message per line, after
//! a hello with the worker's token. The worker's side is a [`WorkerServer`].
//! A client comes through a [`Passage`], which says the hello for it.

use std::convert::Infallible;
use std::future::poll_fn;
use std::io;
#[cfg(debug_assertions)]
use std::io::{BufRead, Write};
use std::net::{Ipv4Addr, TcpListener as StdListener, TcpStream as StdStream};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_lite::future::{or, pending};
use futures_lite::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, BufReader, Cursor};
use futures_lite::{AsyncReadExt, AsyncWriteExt};
use makima_protocol::hello::{
    ClientId, HelloParams, HelloRefusal, HelloResult, MAX_HELLO_BYTES, PROTOCOL_VERSION,
    WorkerToken,
};
use makima_protocol::method::HELLO;
#[cfg(debug_assertions)]
use makima_protocol::rpc::{CodecError, Request};
use makima_protocol::rpc::{
    INVALID_REQUEST, LINE_END, MAX_FRAME_BYTES, Message, RequestId, Response, RpcError,
};
use serde_json::from_value;
use smol::lock::{Semaphore, SemaphoreGuardArc};
use smol::net::{TcpListener, TcpStream};
use smol::{Task, Timer};
use thiserror::Error;

use super::encode_result;
use super::link::{Connection, Lines, Outbound, Peer, QUEUE_BYTES, inbound, outbound};

const TOKEN_BYTES: usize = 32;
const ACCEPT_RETRY: Duration = Duration::from_millis(100);
/// Lines read ahead. Past that they wait in the socket, so that a client that
/// sends without end waits for the worker.
const READ_AHEAD: usize = 64;
#[cfg(debug_assertions)]
const HELLO_ID: RequestId = RequestId::Number(0);
#[cfg(debug_assertions)]
const HUNG_UP: &str = "the worker hung up before it answered the hello";

/// What one peer may cost the other end.
#[derive(Debug, Clone, Copy)]
pub struct WireLimits {
    pub frame_bytes: usize,
    /// How much may wait for a peer that does not read.
    pub queue_bytes: usize,
    pub hello_timeout: Duration,
    /// A peer that takes nothing for so long, while something waits for it,
    /// is dropped.
    pub stall_timeout: Duration,
    /// How long a worker behind a [`Passage`] may send nothing while an answer is
    /// due, on top of what a slow link takes for what it was sent. Then it is
    /// asked for a sign of life, and after the same time again the connection
    /// counts as lost: the network may take far longer to notice, and the
    /// frontend waits meanwhile.
    pub silence: Duration,
    /// How long a connection that ends waits for the peer to hang up too.
    pub linger: Duration,
    /// Connections that did not say hello yet. Past that a new one is closed
    /// at once.
    pub unwelcomed: usize,
}

impl Default for WireLimits {
    fn default() -> Self {
        Self {
            frame_bytes: MAX_FRAME_BYTES,
            queue_bytes: QUEUE_BYTES,
            hello_timeout: Duration::from_secs(10),
            stall_timeout: Duration::from_secs(30),
            silence: Duration::from_secs(4),
            linger: Duration::from_secs(1),
            unwelcomed: 16,
        }
    }
}

/// Where a worker listens, and what opens it. `Debug` hides the token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerAddress {
    pub port: u16,
    pub token: WorkerToken,
}

/// Lets clients in for as long as it lives. Those that are in stay.
pub struct WorkerServer {
    address: WorkerAddress,
    _accepting: Task<()>,
}

struct Door {
    token: WorkerToken,
    limits: WireLimits,
    /// Weak: a peer that never says hello does not keep the worker waiting for
    /// clients.
    clients: flume::WeakSender<Connection>,
    /// Closes once the worker takes no clients any more.
    finished: flume::Receiver<Infallible>,
}

/// What a client said of itself.
struct Admitted {
    name: String,
    owner: bool,
}

#[derive(Debug, Error)]
pub(super) enum DialError {
    /// Of a [`Passage`].
    #[error("{0}")]
    NoPassage(String),
    #[error(transparent)]
    Io(#[from] io::Error),
}

#[derive(Debug, Error)]
enum FrameError {
    #[error("a line is longer than {0} bytes")]
    TooLong(usize),
    #[error("a line is not UTF-8 text")]
    NotText,
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl WorkerServer {
    /// Listens on a random loopback port, with a fresh token. The clients that
    /// know it come out of the second value, until {finished} closes.
    pub(super) fn start(
        limits: WireLimits,
        finished: flume::Receiver<Infallible>,
    ) -> io::Result<(Self, flume::Receiver<Connection>)> {
        let listener = StdListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = WorkerAddress {
            port: listener.local_addr()?.port(),
            token: generate_token()?,
        };
        let listener = TcpListener::try_from(listener)?;
        let (clients, connections) = flume::unbounded();
        let door = Door {
            token: address.token.clone(),
            limits,
            clients: clients.downgrade(),
            finished: finished.clone(),
        };
        let server = Self {
            address,
            _accepting: smol::spawn(async move {
                or(accept(listener, Arc::new(door)), async {
                    let _ = finished.recv_async().await;
                })
                .await;
                drop(clients);
            }),
        };
        Ok((server, connections))
    }

    pub fn address(&self) -> &WorkerAddress {
        &self.address
    }
}

fn generate_token() -> io::Result<WorkerToken> {
    let mut bytes = [0; TOKEN_BYTES];
    getrandom::fill(&mut bytes).map_err(|error| io::Error::other(error.to_string()))?;
    Ok(WorkerToken(
        bytes.iter().map(|byte| format!("{byte:02x}")).collect(),
    ))
}

async fn accept(listener: TcpListener, door: Arc<Door>) {
    let unwelcomed = Arc::new(Semaphore::new(door.limits.unwelcomed));
    let mut next = 0;
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let Some(slot) = unwelcomed.try_acquire_arc() else {
                    tracing::warn!("client dropped: too many did not say hello yet");
                    continue;
                };
                smol::spawn(Arc::clone(&door).let_in(stream, ClientId(next), slot)).detach();
                next += 1;
            }
            Err(error) => {
                tracing::warn!(%error, "accepting a client failed");
                Timer::after(ACCEPT_RETRY).await;
            }
        }
    }
}

impl Door {
    /// Keeps {slot} until the client said hello.
    async fn let_in(self: Arc<Self>, stream: TcpStream, id: ClientId, slot: SemaphoreGuardArc) {
        let mut reader = BufReader::new(stream.clone());
        let mut writer = stream.clone();
        let greeting = timed(self.limits.hello_timeout, async {
            let _ = stream.set_nodelay(true);
            self.greet(&mut reader, &mut writer, id).await
        });
        let Admitted { name, owner } = match greeting.await {
            Ok(Some(admitted)) => admitted,
            Ok(None) => return hang_up(writer, reader, self.limits.linger).await,
            Err(error) => {
                return tracing::debug!(%error, client = id.0, "client left before its hello");
            }
        };
        drop(slot);
        tracing::info!(client = id.0, name, owner, "client connected");
        let limits = self.limits;
        let (lines, out, carrying) = carry(reader, writer, limits, Arc::default());
        let unclaimed = out.clone();
        let connection = Connection {
            id,
            name,
            owner,
            lines,
            out,
        };
        let clients = self.clients.upgrade();
        if clients.is_some_and(|clients| clients.send(connection).is_ok()) {
            // A worker that ends right now leaves this connection where it is.
            or(carrying, async {
                let _ = self.finished.recv_async().await;
                unclaimed.close();
                pending().await
            })
            .await;
            tracing::info!(client = id.0, "client disconnected");
        }
    }

    /// Answers the hello. `None` when it was refused.
    async fn greet(
        &self,
        reader: &mut (impl AsyncBufRead + Unpin),
        writer: &mut (impl AsyncWrite + Unpin),
        id: ClientId,
    ) -> io::Result<Option<Admitted>> {
        let hello = match read_frame(reader, MAX_HELLO_BYTES, &AtomicU64::default()).await {
            Ok(Some(line)) => self.admit(&line),
            Ok(None) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Err(FrameError::Io(error)) => return Err(error),
            Err(FrameError::TooLong(_) | FrameError::NotText) => {
                Err((None, HelloRefusal::HelloRequired))
            }
        };
        let (answer, admitted) = match hello {
            Ok((request, admitted)) => {
                let result = HelloResult {
                    protocol_version: PROTOCOL_VERSION,
                    client: id,
                };
                (encode_result(request, &result), Some(admitted))
            }
            Err((request, refusal)) => {
                // Never what it sent: that can be a token.
                tracing::warn!(client = id.0, %refusal, "client refused");
                let refused = Message::Response(Response::error(request, refusal.into()));
                (refused.encode(), None)
            }
        };
        let answer = answer.map_err(io::Error::other)?;
        writer.write_all(answer.as_bytes()).await?;
        writer.flush().await?;
        Ok(admitted)
    }

    /// The request to answer and who made it.
    fn admit(
        &self,
        line: &str,
    ) -> Result<(RequestId, Admitted), (Option<RequestId>, HelloRefusal)> {
        let Ok(Message::Request(request)) = Message::decode(line) else {
            return Err((None, HelloRefusal::HelloRequired));
        };
        let id = request.id;
        let hello = (request.method == HELLO)
            .then(|| from_value::<HelloParams>(request.params).ok())
            .flatten();
        let Some(hello) = hello else {
            return Err((Some(id), HelloRefusal::HelloRequired));
        };
        // First, so that only who knows the token learns anything else.
        if hello.token != self.token {
            return Err((Some(id), HelloRefusal::WrongToken));
        }
        if hello.protocol_version != PROTOCOL_VERSION {
            return Err((Some(id), HelloRefusal::UnsupportedProtocolVersion));
        }
        let admitted = Admitted {
            name: hello.client,
            owner: hello.owner,
        };
        Ok((id, admitted))
    }
}

/// Leads to a worker that somebody else runs, such as a daemon on another machine.
pub trait Passage: Send + Sync {
    /// Blocks until there is a connection on which the worker said hello
    /// already, or tells why there is none.
    fn open(&self) -> Result<(io::BufReader<StdStream>, StdStream), String>;
}

/// Leads to the worker at an address and says the hello there, as a daemon does before it lets a
/// client through. For tests.
#[cfg(debug_assertions)]
pub struct Dial {
    address: WorkerAddress,
    name: String,
}

#[cfg(debug_assertions)]
impl Dial {
    /// {name} is what other clients call this one.
    pub fn new(address: WorkerAddress, name: &str) -> Self {
        Self {
            address,
            name: name.to_owned(),
        }
    }
}

#[cfg(debug_assertions)]
impl Passage for Dial {
    fn open(&self) -> Result<(io::BufReader<StdStream>, StdStream), String> {
        let told = |error: io::Error| error.to_string();
        let encoding = |error: CodecError| error.to_string();
        let mut stream =
            StdStream::connect((Ipv4Addr::LOCALHOST, self.address.port)).map_err(told)?;
        stream.set_nodelay(true).map_err(told)?;
        let timeout = WireLimits::default().hello_timeout;
        stream.set_read_timeout(Some(timeout)).map_err(told)?;
        let mut reader = io::BufReader::new(stream.try_clone().map_err(told)?);
        let hello = HelloParams {
            protocol_version: PROTOCOL_VERSION,
            token: self.address.token.clone(),
            client: self.name.clone(),
            owner: false,
        };
        let request = Request::new(HELLO_ID, HELLO, &hello).map_err(|it| encoding(it.into()))?;
        let line = Message::Request(request).encode().map_err(encoding)?;
        stream.write_all(line.as_bytes()).map_err(told)?;
        let mut answer = String::new();
        reader.read_line(&mut answer).map_err(told)?;
        let Message::Response(response) = Message::decode(&answer).map_err(encoding)? else {
            return Err(HUNG_UP.into());
        };
        response
            .into_result::<HelloResult>()
            .map_err(|refusal| format!("the worker refused the connection: {refusal}"))?;
        stream.set_read_timeout(None).map_err(told)?;
        Ok((reader, stream))
    }
}

/// How a client gets to its worker, and back to it. A passage may be closed for hours, so its client
/// goes on trying, and meanwhile nobody waits for an answer.
pub(super) struct Dialer {
    pub(super) passage: Arc<dyn Passage>,
    pub(super) limits: WireLimits,
    /// Closes once the worker's process is over. `None` in tests, whose client then tries until it
    /// is dropped.
    pub(super) gone: Option<flume::Receiver<Infallible>>,
}

impl Dialer {
    /// Resolves once dialing again is no use.
    pub(super) async fn gone(&self) {
        match &self.gone {
            Some(gone) => {
                let _ = gone.recv_async().await;
            }
            None => pending().await,
        }
    }

    pub(super) async fn dial(&self) -> Result<Peer, DialError> {
        let passage = Arc::clone(&self.passage);
        let (reader, writer) = smol::unblock(move || passage.open())
            .await
            .map_err(DialError::NoPassage)?;
        let read = Cursor::new(reader.buffer().to_vec());
        let writer = TcpStream::try_from(writer)?;
        let reader = BufReader::new(read.chain(writer.clone()));
        Ok(self.peer(reader, writer))
    }

    fn peer(&self, reader: impl AsyncBufRead + Unpin + Send + 'static, writer: TcpStream) -> Peer {
        let received = Arc::<AtomicU64>::default();
        let (lines, out, carrying) = carry(reader, writer, self.limits, Arc::clone(&received));
        let (sending, sent) = flume::bounded(0);
        smol::spawn(async move {
            carrying.await;
            drop(sending);
        })
        .detach();
        Peer {
            lines,
            out,
            sent: Some(sent),
            received,
        }
    }
}

/// Brings lines from {reader} and to {writer} while the future runs. It ends
/// with the connection. {received} counts the bytes as they come.
fn carry<R, W>(
    mut reader: R,
    mut writer: W,
    limits: WireLimits,
    received: Arc<AtomicU64>,
) -> (Lines, Outbound, impl Future<Output = ()> + Send + 'static)
where
    R: AsyncBufRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (read, lines) = inbound(READ_AHEAD);
    let (out, waiting) = outbound(limits.queue_bytes);
    let (refusing, stalled) = (out.clone(), out.clone());
    let carrying = async move {
        let reading = async {
            let ended = read_lines(&mut reader, &read, limits.frame_bytes, &received).await;
            let Err(error) = ended else {
                return;
            };
            tracing::warn!(%error, "a peer broke the protocol, dropping it");
            let error = RpcError::new(INVALID_REQUEST, error.to_string());
            match Message::Response(Response::error(None, error)).encode() {
                Ok(line) => refusing.send(line),
                Err(error) => tracing::error!(%error, "a refusal did not encode"),
            }
            refusing.close();
            // The other end of `read` still waits for lines, and ends once
            // this connection does.
            pending().await
        };
        let writing = async {
            if let Err(error) = write_lines(&mut writer, &waiting, limits).await {
                tracing::debug!(%error, "a peer is gone");
                if error.kind() == io::ErrorKind::TimedOut {
                    stalled.give_up();
                }
            }
        };
        or(reading, or(writing, waiting.cut())).await;
        drop(read);
        drop(waiting);
        hang_up(writer, reader, limits.linger).await;
    };
    (lines, out, carrying)
}

/// Ends once the peer sends nothing more, or nobody takes the lines.
async fn read_lines(
    reader: &mut (impl AsyncBufRead + Unpin),
    lines: &flume::Sender<String>,
    limit: usize,
    received: &AtomicU64,
) -> Result<(), FrameError> {
    loop {
        let line = match read_frame(reader, limit, received).await {
            Ok(Some(line)) => line,
            // A peer that was killed.
            Ok(None) | Err(FrameError::Io(_)) => return Ok(()),
            Err(error) => return Err(error),
        };
        if lines.send_async(line).await.is_err() {
            // What is on its way to the peer still goes out.
            return pending().await;
        }
    }
}

/// Waits until there is something to read, or nothing comes any more. Without this at the end,
/// `fill_buf` asks the connection once more, and panics when that was reset meanwhile.
async fn is_at_end(reader: &mut (impl AsyncBufRead + Unpin)) -> io::Result<bool> {
    poll_fn(|cx| {
        let read = Pin::new(&mut *reader).poll_fill_buf(cx);
        read.map_ok(<[u8]>::is_empty)
    })
    .await
}

/// The next line without its end, or `None` when no whole one comes any more.
/// No more than {limit} bytes are kept, whatever the peer sends.
async fn read_frame(
    reader: &mut (impl AsyncBufRead + Unpin),
    limit: usize,
    received: &AtomicU64,
) -> Result<Option<String>, FrameError> {
    let mut line = Vec::new();
    loop {
        if is_at_end(reader).await? {
            return Ok(None);
        }
        let read = reader.fill_buf().await?;
        let end = read.iter().position(|byte| *byte == LINE_END as u8);
        let part = &read[..end.unwrap_or(read.len())];
        if line.len() + part.len() > limit {
            return Err(FrameError::TooLong(limit));
        }
        line.extend_from_slice(part);
        let taken = part.len() + usize::from(end.is_some());
        reader.consume(taken);
        received.fetch_add(taken as u64, Ordering::Relaxed);
        if end.is_some() {
            return String::from_utf8(line)
                .map(Some)
                .map_err(|_| FrameError::NotText);
        }
    }
}

/// Ends after the last line. A line counts as waiting until the peer took it.
async fn write_lines(
    writer: &mut (impl AsyncWrite + Unpin),
    lines: &Lines,
    limits: WireLimits,
) -> io::Result<()> {
    while let Some(line) = lines.next().await {
        if line.len() > limits.frame_bytes {
            tracing::error!(bytes = line.len(), "a line is too long to send");
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let mut rest = line.as_bytes();
        while !rest.is_empty() {
            let taken = timed(limits.stall_timeout, writer.write(rest)).await?;
            if taken == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            rest = &rest[taken..];
        }
    }
    writer.flush().await
}

/// Closes the connection. What the peer still sends is read first, for a
/// while: with unread data the socket would forget our last lines.
async fn hang_up(
    mut writer: impl AsyncWrite + Unpin,
    mut reader: impl AsyncRead + Unpin,
    limit: Duration,
) {
    let _ = timed(limit, async {
        writer.close().await?;
        let mut unread = [0; MAX_HELLO_BYTES];
        while reader.read(&mut unread).await? != 0 {}
        Ok(())
    })
    .await;
}

async fn timed<T>(limit: Duration, work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    or(work, async {
        Timer::after(limit).await;
        Err(io::ErrorKind::TimedOut.into())
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Poll};

    use super::*;

    /// The peer said that it was done, and then its end was reset.
    #[derive(Default)]
    struct ResetAfterItsEnd {
        has_ended: bool,
    }

    impl AsyncRead for ResetAfterItsEnd {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
        }
    }

    impl AsyncBufRead for ResetAfterItsEnd {
        fn poll_fill_buf(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
            Poll::Ready(match std::mem::replace(&mut self.has_ended, true) {
                false => Ok(&[]),
                true => Err(io::ErrorKind::ConnectionReset.into()),
            })
        }

        fn consume(self: Pin<&mut Self>, _: usize) {}
    }

    #[test]
    fn a_reset_right_after_the_end_is_the_end() {
        let mut reader = ResetAfterItsEnd::default();
        let received = AtomicU64::default();
        let read = smol::block_on(read_frame(&mut reader, MAX_HELLO_BYTES, &received));
        assert!(matches!(read, Ok(None)));
    }
}
