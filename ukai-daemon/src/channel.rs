//! Carries a channel to a thread, byte by byte, between a client, this daemon and another one.
//!
//! Each channel has streams of its own and holds a chunk each way, so whoever does not read slows
//! down only the other end of the same channel, up to the worker, which hangs up in the end.

use std::io;

use futures_lite::{AsyncBufReadExt, AsyncWriteExt, FutureExt, io::BufReader};
use smol::net::TcpStream;
use ukai_net::{ByteReader, ByteWriter};

use crate::activity::Attached;

pub(crate) enum Incoming {
    Socket(BufReader<TcpStream>),
    /// With what was read already.
    Node(ByteReader, Vec<u8>),
}

pub(crate) enum Outgoing {
    Socket(TcpStream),
    Node(ByteWriter),
}

/// One end of a channel.
pub(crate) struct Pipe {
    pub(crate) incoming: Incoming,
    pub(crate) outgoing: Outgoing,
    /// Of the thread, where its worker is.
    pub(crate) attached: Option<Attached>,
}

impl Incoming {
    async fn next(&mut self) -> io::Result<Option<Vec<u8>>> {
        match self {
            Self::Socket(reader) => {
                let chunk = reader.fill_buf().await?.to_vec();
                reader.consume(chunk.len());
                Ok((!chunk.is_empty()).then_some(chunk))
            }
            Self::Node(reader, read) => {
                if read.is_empty() {
                    reader.next_chunk().await
                } else {
                    Ok(Some(std::mem::take(read)))
                }
            }
        }
    }
}

impl Outgoing {
    async fn send(&mut self, chunk: Vec<u8>) -> io::Result<()> {
        match self {
            Self::Socket(writer) => writer.write_all(&chunk).await,
            Self::Node(writer) => writer.send_chunk(chunk).await,
        }
    }

    /// Without this, the other end takes what it got for a part.
    fn finish(self) -> io::Result<()> {
        match self {
            Self::Socket(_) => Ok(()),
            Self::Node(writer) => writer.finish(),
        }
    }
}

async fn carry(mut from: Incoming, mut to: Outgoing) -> io::Result<()> {
    while let Some(chunk) = from.next().await? {
        to.send(chunk).await?;
    }
    to.finish()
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
