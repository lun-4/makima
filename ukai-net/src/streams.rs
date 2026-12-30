//! Raw byte streams, seen as blocking readers and writers. A slow reader slows the writer down.

use std::{
    io::{self, Read, Write},
    pin::pin,
};

use futures_lite::StreamExt;
use iroh::endpoint::{Connection, RecvStream, SendStream};
use tokio::{runtime::Handle, time::timeout};

use crate::{NetError, OPEN_TIMEOUT, unreachable};

const CHUNK_BYTES: usize = 64 << 10;
const QUEUED_CHUNKS: usize = 16;
const QUEUED_STREAMS: usize = 16;
const ABANDONED: u32 = 1;
const CUT: u32 = 2;

/// Opens and takes streams on a link that is up.
#[derive(Clone, Debug)]
pub struct Streams {
    connection: Connection,
    runtime: Handle,
}

impl Streams {
    pub(crate) fn new(connection: Connection, runtime: Handle) -> Self {
        Self {
            connection,
            runtime,
        }
    }

    /// Opens a stream. The peer hears of it with the first bytes, so whoever opens writes first.
    /// The channel closes if networking stops before the answer.
    #[must_use]
    pub fn open(&self) -> flume::Receiver<Result<ByteStream, NetError>> {
        let (reply, answer) = flume::bounded(1);
        let connection = self.connection.clone();
        self.runtime.spawn(async move {
            let opened = match timeout(OPEN_TIMEOUT, connection.open_bi()).await {
                Ok(opened) => opened.map(byte_stream).map_err(unreachable),
                Err(error) => Err(unreachable(error)),
            };
            let _ = reply.send(opened);
        });
        answer
    }

    /// Ends the link and all of its streams at once, with whatever is still on its way.
    pub fn cut(&self) {
        self.connection.close(CUT.into(), &[]);
    }

    /// Whether the link goes to the peer without a relay, now and after each change. The channel
    /// closes with the link.
    #[must_use]
    pub fn directness(&self) -> flume::Receiver<bool> {
        let (told, news) = flume::unbounded();
        let connection = self.connection.clone();
        self.runtime.spawn(async move {
            let mut changes = pin!(connection.paths_stream());
            let mut last = None;
            while let Some(paths) = changes.next().await {
                let is_direct = paths.iter().any(|path| path.is_selected() && path.is_ip());
                if last.replace(is_direct) != Some(is_direct) && told.send(is_direct).is_err() {
                    return;
                }
            }
        });
        news
    }

    /// The streams the peer opens. They wait unread until this is called, so call it only once the
    /// peer is welcome, and only once: two takers would share the streams. The channel closes with
    /// the link.
    #[must_use]
    pub fn accept(&self) -> flume::Receiver<ByteStream> {
        let (accepted, streams) = flume::bounded(QUEUED_STREAMS);
        let connection = self.connection.clone();
        self.runtime.spawn(async move {
            while let Ok(opened) = connection.accept_bi().await {
                if accepted.send_async(byte_stream(opened)).await.is_err() {
                    return;
                }
            }
        });
        streams
    }
}

#[derive(Debug)]
pub struct ByteStream {
    pub reader: ByteReader,
    pub writer: ByteWriter,
}

fn byte_stream((send, receive): (SendStream, RecvStream)) -> ByteStream {
    let (chunks, to_send) = flume::bounded(QUEUED_CHUNKS);
    let (received, incoming) = flume::bounded(QUEUED_CHUNKS);
    let (open, closed) = flume::bounded(0);
    tokio::spawn(write(send, to_send));
    tokio::spawn(read(receive, received, closed));
    ByteStream {
        reader: ByteReader {
            chunks: incoming,
            current: Vec::new(),
            taken: 0,
            ended: false,
            _open: open,
        },
        writer: ByteWriter { chunks },
    }
}

/// Reads until the peer finished its writer. A stream that was cut off is an error, never an end.
#[derive(Debug)]
pub struct ByteReader {
    /// `None` is the end.
    chunks: flume::Receiver<io::Result<Option<Vec<u8>>>>,
    current: Vec<u8>,
    taken: usize,
    ended: bool,
    /// Dropped with the reader, which tells the peer to stop.
    _open: flume::Sender<()>,
}

impl ByteReader {
    /// As reading, without blocking. `None` is the end.
    pub async fn next_chunk(&mut self) -> io::Result<Option<Vec<u8>>> {
        if self.taken < self.current.len() {
            let left = self.current.split_off(self.taken);
            self.taken = self.current.len();
            return Ok(Some(left));
        }
        if self.ended {
            return Ok(None);
        }
        match self.chunks.recv_async().await {
            Ok(chunk) => {
                let chunk = chunk?;
                self.ended = chunk.is_none();
                Ok(chunk)
            }
            Err(_) => Err(io::ErrorKind::ConnectionAborted.into()),
        }
    }
}

impl Read for ByteReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        while self.taken == self.current.len() {
            if self.ended {
                return Ok(0);
            }
            match self.chunks.recv() {
                Ok(chunk) => match chunk? {
                    Some(chunk) => {
                        self.current = chunk;
                        self.taken = 0;
                    }
                    None => self.ended = true,
                },
                Err(_) => return Err(io::ErrorKind::ConnectionAborted.into()),
            }
        }
        let mut left = &self.current[self.taken..];
        let read = left.read(buffer)?;
        self.taken += read;
        Ok(read)
    }
}

/// Every write is a message to the network thread, so buffer small ones. Dropping the writer
/// without [`ByteWriter::finish`] cuts the stream off.
#[derive(Debug)]
pub struct ByteWriter {
    /// `None` is the end.
    chunks: flume::Sender<Option<Vec<u8>>>,
}

impl ByteWriter {
    fn send(&self, chunk: Option<Vec<u8>>) -> io::Result<()> {
        self.chunks
            .send(chunk)
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }

    /// As writing, without blocking. Waits while the peer is behind.
    pub async fn send_chunk(&self, chunk: Vec<u8>) -> io::Result<()> {
        let sent = self.chunks.send_async(Some(chunk)).await;
        sent.map_err(|_| io::ErrorKind::BrokenPipe.into())
    }

    /// Tells the peer that everything was written.
    pub fn finish(self) -> io::Result<()> {
        self.send(None)
    }
}

impl Write for ByteWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let chunk = &bytes[..bytes.len().min(CHUNK_BYTES)];
        self.send(Some(chunk.to_vec()))?;
        Ok(chunk.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

async fn write(mut send: SendStream, chunks: flume::Receiver<Option<Vec<u8>>>) {
    loop {
        match chunks.recv_async().await {
            Ok(Some(chunk)) => {
                if send.write_all(&chunk).await.is_err() {
                    return;
                }
            }
            Ok(None) => {
                let _ = send.finish();
                return;
            }
            // Dropping `send` would finish it.
            Err(_) => {
                let _ = send.reset(ABANDONED.into());
                return;
            }
        }
    }
}

async fn read(
    mut receive: RecvStream,
    chunks: flume::Sender<io::Result<Option<Vec<u8>>>>,
    closed: flume::Receiver<()>,
) {
    loop {
        let chunk = tokio::select! {
            chunk = receive.read_chunk(CHUNK_BYTES) => chunk,
            _ = closed.recv_async() => return,
        };
        let chunk = chunk
            .map(|chunk| chunk.map(|bytes| bytes.to_vec()))
            .map_err(io::Error::other);
        let last = !matches!(chunk, Ok(Some(_)));
        if chunks.send_async(chunk).await.is_err() || last {
            return;
        }
    }
}
