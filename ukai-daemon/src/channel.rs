//! What a client or another node says, as lines and later as a channel to a thread, over whatever
//! connects it: a socket of this machine, a stream between nodes, or a browser's WebSocket.
//!
//! Each channel has streams of its own and holds a chunk each way, so whoever does not read slows
//! down only the other end of the same channel, up to the worker, which hangs up in the end.

use std::io;

use futures_lite::{AsyncReadExt, AsyncWriteExt, FutureExt, io::BufReader};
use smol::net::TcpStream;
use ukai_net::{ByteReader, ByteWriter};

use crate::{
    activity::Attached,
    web::{WebReader, WebWriter},
};

const LINE_END: u8 = b'\n';
const CHUNK_BYTES: usize = 8 * 1024;

enum Source {
    Socket(BufReader<TcpStream>),
    Node(ByteReader),
    Web(WebReader),
}

pub(crate) struct Incoming {
    source: Source,
    /// What came already and nobody took yet.
    read: Vec<u8>,
}

pub(crate) enum Outgoing {
    Socket(TcpStream),
    Node(ByteWriter),
    Web(WebWriter),
}

/// One end of a channel.
pub(crate) struct Pipe {
    pub(crate) incoming: Incoming,
    pub(crate) outgoing: Outgoing,
    /// Of the thread, where its worker is.
    pub(crate) attached: Option<Attached>,
}

impl Incoming {
    pub(crate) fn socket(reader: BufReader<TcpStream>) -> Self {
        Self {
            source: Source::Socket(reader),
            read: Vec::new(),
        }
    }

    pub(crate) fn node(reader: ByteReader, read: Vec<u8>) -> Self {
        Self {
            source: Source::Node(reader),
            read,
        }
    }

    pub(crate) fn web(reader: WebReader) -> Self {
        Self {
            source: Source::Web(reader),
            read: Vec::new(),
        }
    }

    async fn receive(&mut self) -> io::Result<Option<Vec<u8>>> {
        match &mut self.source {
            Source::Socket(reader) => {
                // `fill_buf` would panic when the connection is reset right after its end.
                let mut chunk = vec![0; CHUNK_BYTES];
                let count = reader.read(&mut chunk).await?;
                chunk.truncate(count);
                Ok((!chunk.is_empty()).then_some(chunk))
            }
            Source::Node(reader) => reader.next_chunk().await,
            Source::Web(reader) => reader.next_chunk().await,
        }
    }

    async fn next(&mut self) -> io::Result<Option<Vec<u8>>> {
        if self.read.is_empty() {
            self.receive().await
        } else {
            Ok(Some(std::mem::take(&mut self.read)))
        }
    }

    /// The next line, or `None` at the end or after more than {limit} bytes without one.
    pub(crate) async fn next_line(&mut self, limit: usize) -> io::Result<Option<String>> {
        let mut searched = 0;
        loop {
            let end = self.read[searched..]
                .iter()
                .position(|byte| *byte == LINE_END);
            if let Some(end) = end {
                let rest = self.read.split_off(searched + end + 1);
                let line = std::mem::replace(&mut self.read, rest);
                let line = String::from_utf8(line).map_err(io::Error::other)?;
                return Ok((line.len() <= limit).then_some(line));
            }
            searched = self.read.len();
            if searched > limit {
                return Ok(None);
            }
            match self.receive().await? {
                Some(chunk) => self.read.extend(chunk),
                None => return Ok(None),
            }
        }
    }
}

impl Outgoing {
    pub(crate) async fn send(&mut self, chunk: Vec<u8>) -> io::Result<()> {
        match self {
            Self::Socket(writer) => writer.write_all(&chunk).await,
            Self::Node(writer) => writer.send_chunk(chunk).await,
            Self::Web(writer) => writer.send_chunk(chunk).await,
        }
    }

    /// Without this, the other end takes what it got for a part.
    pub(crate) async fn finish(self) -> io::Result<()> {
        match self {
            Self::Socket(mut writer) => writer.close().await,
            Self::Node(writer) => writer.finish(),
            Self::Web(writer) => writer.finish().await,
        }
    }
}

async fn carry(mut from: Incoming, mut to: Outgoing) -> io::Result<()> {
    while let Some(chunk) = from.next().await? {
        to.send(chunk).await?;
    }
    to.finish().await
}

/// Connects both ends until one of them is gone, which ends the other.
pub(crate) async fn join(one: Pipe, other: Pipe) {
    let Pipe {
        incoming: from_one,
        outgoing: to_one,
        attached: _one,
    } = one;
    let Pipe {
        incoming: from_other,
        outgoing: to_other,
        attached: _other,
    } = other;
    let ended = carry(from_one, to_other)
        .or(carry(from_other, to_one))
        .await;
    if let Err(error) = ended {
        tracing::debug!(%error, "a channel to a thread broke");
    }
}
