//! What nodes ask each other, each on a stream of its own: one line with the [`Ask`], then the
//! answer.

use std::{
    io::{self, BufRead, BufReader, Write},
    sync::Arc,
};

use makima_protocol::rpc::RpcError;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thiserror::Error;
use ukai_directory::NodeId;
use ukai_net::{ByteReader, ByteStream, ByteWriter};
use ukai_plugins::contracts::Happening;
use ukai_protocol::{FAILED_CODE, NewThread, ThreadInfo};

use crate::mesh::{Mesh, MeshError};

const MAX_LINE_BYTES: u64 = 64 << 20;
const BUFFER_BYTES: usize = 64 << 10;
const LINE_END: u8 = b'\n';
const THREADS: &str = "threads";
const TRANSFER: &str = "transfer";
const MODELS: &str = "models";

/// The first line of a stream between nodes. Answers are lines too, except for `Send` and `Open`.
#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Ask {
    /// To the target: what would a copy be like?
    Plan {
        project: String,
        from: Option<String>,
    },
    /// To the target: make a copy. Answered with its id, then with every
    /// [`TransferState`](ukai_protocol::TransferState).
    Copy {
        project: String,
        from: Option<String>,
    },
    /// To the machine that has a copy.
    Remove {
        project: String,
        path: String,
    },
    /// To the source: what would you send?
    Measure {
        project: String,
    },
    /// To the source: answered with the project as `ukai-transfer` streams it.
    Send {
        project: String,
    },
    /// To the machine with the primary, whose folder was moved.
    Relocate {
        project: String,
        path: String,
    },
    /// Answered with a [`Told`] now and on every change, until the asker hangs up.
    Watch,
    Start {
        thread: Box<NewThread>,
    },
    Prompt {
        thread: String,
        text: String,
    },
    Stop {
        thread: String,
    },
    Delete {
        thread: String,
    },
    Rename {
        thread: String,
        title: String,
    },
    Read {
        thread: String,
        after_ord: Option<u64>,
    },
    Models {
        refresh: bool,
    },
    /// Once this is answered, the stream is a channel to the thread's worker.
    Open {
        thread: String,
        /// What the other clients call this one.
        client: String,
    },
    /// From a node that only shows threads. The stream goes on as the connection of a local client
    /// does, from its hello on, which needs no token here.
    Client,
}

impl Ask {
    /// The contract whose version both nodes have to agree on.
    fn contract(&self) -> &'static str {
        match self {
            Self::Plan { .. }
            | Self::Copy { .. }
            | Self::Remove { .. }
            | Self::Measure { .. }
            | Self::Send { .. }
            | Self::Relocate { .. } => TRANSFER,
            Self::Models { .. } => MODELS,
            Self::Watch
            | Self::Start { .. }
            | Self::Prompt { .. }
            | Self::Stop { .. }
            | Self::Delete { .. }
            | Self::Rename { .. }
            | Self::Read { .. }
            | Self::Open { .. }
            | Self::Client => THREADS,
        }
    }
}

/// What a node tells of its threads.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Told {
    /// All of them, in place of the last ones.
    Threads {
        threads: Vec<ThreadInfo>,
        /// Projects whose folder on that node is gone.
        missing: Vec<String>,
    },
    Happened {
        thread: Box<ThreadInfo>,
        kind: Happening,
    },
}

#[derive(Debug, Error)]
pub(crate) enum PeerError {
    #[error(transparent)]
    Mesh(#[from] MeshError),
    #[error("the other machine went away: {0}")]
    Stream(#[from] io::Error),
    #[error("{0}")]
    Refused(RpcError),
}

impl From<PeerError> for RpcError {
    fn from(error: PeerError) -> Self {
        match error {
            PeerError::Refused(error) => error,
            error => Self::new(FAILED_CODE, error.to_string()),
        }
    }
}

/// Asks other nodes. Every method blocks.
#[derive(Clone)]
pub(crate) struct Peers(pub(crate) Arc<Mesh>);

impl Peers {
    /// Opens a stream with `ask` as its first line. It can still be written to.
    pub(crate) fn open(&self, node: NodeId, ask: &Ask) -> Result<ByteStream, PeerError> {
        self.0.check_contract(node, ask.contract())?;
        let mut stream = self.0.open(node)?;
        write_line(&mut stream.writer, ask)?;
        Ok(stream)
    }

    /// As [`Self::open`], for an answer that needs nothing more from here.
    pub(crate) fn listen(
        &self,
        node: NodeId,
        ask: &Ask,
    ) -> Result<BufReader<ByteReader>, PeerError> {
        let ByteStream { reader, writer } = self.open(node, ask)?;
        writer.finish()?;
        Ok(BufReader::with_capacity(BUFFER_BYTES, reader))
    }

    pub(crate) fn ask<T: DeserializeOwned>(&self, node: NodeId, ask: &Ask) -> Result<T, PeerError> {
        read_answer(&mut self.listen(node, ask)?)
    }
}

fn encode(message: &impl Serialize) -> io::Result<Vec<u8>> {
    let mut line = serde_json::to_vec(message)?;
    line.push(LINE_END);
    Ok(line)
}

pub(crate) fn write_line(out: &mut impl Write, message: &impl Serialize) -> io::Result<()> {
    out.write_all(&encode(message)?)?;
    out.flush()
}

pub(crate) fn write_answer<T: Serialize, E>(
    out: &mut impl Write,
    answer: Result<T, E>,
) -> io::Result<()>
where
    RpcError: From<E>,
{
    write_line(out, &answer.map_err(RpcError::from))
}

pub(crate) fn read_line<T: DeserializeOwned>(input: &mut impl BufRead) -> io::Result<T> {
    let mut line = String::new();
    io::Read::take(&mut *input, MAX_LINE_BYTES).read_line(&mut line)?;
    if line.is_empty() {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(serde_json::from_str(&line)?)
}

pub(crate) fn read_answer<T: DeserializeOwned>(input: &mut impl BufRead) -> Result<T, PeerError> {
    read_line::<Result<T, RpcError>>(input)?.map_err(PeerError::Refused)
}

/// As [`write_line`], without blocking.
pub(crate) async fn send_line(out: &ByteWriter, message: &impl Serialize) -> io::Result<()> {
    out.send_chunk(encode(message)?).await
}

/// Lines of a stream, without blocking.
pub(crate) struct LineReader {
    reader: ByteReader,
    read: Vec<u8>,
}

impl LineReader {
    pub(crate) fn new(reader: ByteReader) -> Self {
        Self {
            reader,
            read: Vec::new(),
        }
    }

    /// `None` at the end.
    pub(crate) async fn next<T: DeserializeOwned>(&mut self) -> io::Result<Option<T>> {
        let mut searched = 0;
        loop {
            let end = self.read[searched..]
                .iter()
                .position(|byte| *byte == LINE_END);
            if let Some(end) = end {
                let rest = self.read.split_off(searched + end + 1);
                let line = std::mem::replace(&mut self.read, rest);
                return Ok(Some(serde_json::from_slice(&line)?));
            }
            searched = self.read.len();
            if searched as u64 > MAX_LINE_BYTES {
                return Err(io::ErrorKind::InvalidData.into());
            }
            match self.reader.next_chunk().await? {
                Some(chunk) => self.read.extend(chunk),
                None => return Ok(None),
            }
        }
    }

    /// The stream with what was read of it beyond the last line.
    pub(crate) fn into_parts(self) -> (ByteReader, Vec<u8>) {
        (self.reader, self.read)
    }
}
