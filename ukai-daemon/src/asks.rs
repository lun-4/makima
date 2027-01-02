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
use ukai_plugins::contracts::{self, Happening};
use ukai_protocol::{FAILED_CODE, NewThread, ThreadInfo};

use crate::mesh::{Mesh, MeshError};

const MAX_LINE_BYTES: u64 = 64 << 20;
const BUFFER_BYTES: usize = 64 << 10;
const LINE_END: u8 = b'\n';
/// How a failure begins after which the other machine may have done what was asked: the link broke
/// after the request went out.
const WENT_AWAY: &str = "the other machine went away";

/// The first line of a stream between nodes. Its JSON is a promise to nodes of other versions.
#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Ask {
    /// To the target: make a copy. Answered with its id, then with every
    /// [`TransferState`](ukai_protocol::TransferState).
    Copy {
        project: String,
        from: Option<String>,
    },
    /// To the source: answered with the project as `ukai-transfer` streams it.
    Send { project: String },
    /// Answered with a [`Told`] now and on every change, until the asker hangs up.
    Watch,
    /// Once this is answered, the stream is a channel to the thread's worker.
    Open(Opening),
    /// From a node that only shows threads. The stream goes on as the connection of a local client
    /// does, from its hello on, which needs no token here.
    Client,
    #[serde(untagged)]
    Once(Errand),
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct Opening {
    pub(crate) thread: String,
    /// What the other clients call this one.
    pub(crate) client: String,
    /// The version that the client speaks.
    pub(crate) worker_protocol: u32,
}

/// What a machine does for whoever asks, itself or another, and answers with one line.
#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Errand {
    /// To the target: what would a copy be like?
    Plan {
        project: String,
        from: Option<String>,
    },
    /// To the machine that has a copy.
    Remove {
        project: String,
        path: String,
    },
    /// The same, before it is removed.
    Look {
        project: String,
        path: String,
    },
    /// To the source: what would you send?
    Measure {
        project: String,
    },
    /// To the machine with the primary, whose folder was moved.
    Relocate {
        project: String,
        path: String,
    },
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
}

impl Ask {
    /// The contract whose version both nodes have to agree on.
    fn contract(&self) -> &'static str {
        match self {
            Self::Copy { .. }
            | Self::Send { .. }
            | Self::Once(
                Errand::Plan { .. }
                | Errand::Remove { .. }
                | Errand::Look { .. }
                | Errand::Measure { .. }
                | Errand::Relocate { .. },
            ) => contracts::Transfer::NAME,
            Self::Once(Errand::Models { .. }) => contracts::Models::NAME,
            Self::Watch
            | Self::Open { .. }
            | Self::Client
            | Self::Once(
                Errand::Start { .. }
                | Errand::Prompt { .. }
                | Errand::Stop { .. }
                | Errand::Delete { .. }
                | Errand::Rename { .. }
                | Errand::Read { .. },
            ) => contracts::Threads::NAME,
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
    #[error("{WENT_AWAY}: {0}")]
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

    pub(crate) fn ask<T: DeserializeOwned>(
        &self,
        node: NodeId,
        errand: Errand,
    ) -> Result<T, PeerError> {
        read_answer(&mut self.listen(node, &Ask::Once(errand))?)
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

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use ukai_plugins::contracts::Happening;
    use ukai_protocol::{self as protocol, ThreadState};

    use super::Ask;

    #[test_case(r#"{"type":"plan","project":"p","from":null}"#)]
    #[test_case(r#"{"type":"copy","project":"p","from":"n"}"#)]
    #[test_case(r#"{"type":"remove","project":"p","path":"/p"}"#)]
    #[test_case(r#"{"type":"measure","project":"p"}"#)]
    #[test_case(r#"{"type":"send","project":"p"}"#)]
    #[test_case(r#"{"type":"relocate","project":"p","path":"/p"}"#)]
    #[test_case(r#"{"type":"watch"}"#)]
    #[test_case(r#"{"type":"start","thread":{"machine":"n","project":null,"cwd":null,"model":"a/b","prompt":"hi","from":null,"confirmed":true}}"#)]
    #[test_case(r#"{"type":"start","thread":{"id":"i","machine":null,"project":null,"cwd":null,"model":null,"prompt":null,"from":null,"confirmed":false}}"#)]
    #[test_case(r#"{"type":"prompt","thread":"t","text":"hi"}"#)]
    #[test_case(r#"{"type":"stop","thread":"t"}"#)]
    #[test_case(r#"{"type":"delete","thread":"t"}"#)]
    #[test_case(r#"{"type":"rename","thread":"t","title":"new"}"#)]
    #[test_case(r#"{"type":"read","thread":"t","after_ord":7}"#)]
    #[test_case(r#"{"type":"models","refresh":true}"#)]
    #[test_case(r#"{"type":"open","thread":"t","client":"desk","worker_protocol":1}"#)]
    #[test_case(r#"{"type":"client"}"#)]
    fn an_ask_is_written_as_it_always_was(line: &str) {
        let ask: Ask = serde_json::from_str(line).unwrap();
        assert_eq!(serde_json::to_string(&ask).unwrap(), line);
    }

    /// Machines tell each other the state of their threads, and one that does not know a state hears
    /// nothing more of that machine. So a new one needs another `PEER_PROTOCOL_VERSION`, and a line
    /// here.
    #[test_case(r#"{"state":"copying","bytes":1,"total":2}"#)]
    #[test_case(r#"{"state":"resting"}"#)]
    #[test_case(r#"{"state":"idle"}"#)]
    #[test_case(r#"{"state":"working"}"#)]
    #[test_case(r#"{"state":"waiting","on":"permission"}"#)]
    #[test_case(r#"{"state":"waiting","on":"question"}"#)]
    #[test_case(r#"{"state":"failed","reason":"why"}"#)]
    fn a_state_is_written_as_it_always_was(line: &str) {
        let state: ThreadState = serde_json::from_str(line).unwrap();
        assert_eq!(serde_json::to_string(&state).unwrap(), line);
        match state {
            ThreadState::Copying { .. }
            | ThreadState::Resting
            | ThreadState::Idle
            | ThreadState::Working
            | ThreadState::Waiting {
                on: protocol::Ask::Permission | protocol::Ask::Question,
            }
            | ThreadState::Failed { .. } => {}
        }
    }

    /// The same goes for what happens to them.
    #[test_case(r#""permission""#)]
    #[test_case(r#""question""#)]
    #[test_case(r#""finished""#)]
    #[test_case(r#""failed""#)]
    #[test_case(r#""state""#)]
    fn what_happens_is_written_as_it_always_was(line: &str) {
        let kind: Happening = serde_json::from_str(line).unwrap();
        assert_eq!(serde_json::to_string(&kind).unwrap(), line);
        match kind {
            Happening::Permission
            | Happening::Question
            | Happening::Finished
            | Happening::Failed
            | Happening::State => {}
        }
    }
}
