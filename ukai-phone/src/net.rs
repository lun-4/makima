//! What the [shell](crate::shell) waits for on the network. Each task ends when the shell drops it.

use std::{future::pending, mem, rc::Rc};

use async_lock::Mutex;
use flume::{Receiver, Sender};
use futures_lite::FutureExt;
use ukai_core_host::{Input, Key, LinkId, StreamId};
use ukai_net::{Address, ByteReader, ByteWriter, Link, Net, NetError, Options, Relay};

const NODE_BYTES: usize = 32;
const HEX: u32 = 16;
const LINE_END: u8 = b'\n';
const BAD_NODE: &str = "not a machine's id";

pub(crate) enum News {
    Input(Input),
    /// The link of a dial, which the shell keeps.
    Up(LinkId, Link),
}

pub(crate) async fn tell(news: &Sender<News>, input: Input) {
    // Without a shell nobody has to know.
    let _ = news.send_async(News::Input(input)).await;
}

/// This phone on the network. That begins with the first dial, and each one tries it again if it
/// failed.
pub(crate) struct Joined {
    options: Options,
    net: Mutex<Option<Net>>,
}

impl Joined {
    pub(crate) fn new(Key(secret): Key, relay: Option<String>, looks_up: bool) -> Self {
        let relay = match relay {
            Some(_) if looks_up => Relay::Public,
            Some(relay) => Relay::Custom(relay),
            None => Relay::Off,
        };
        Self {
            options: Options {
                secret,
                relay,
                discovery: looks_up,
                local_discovery: false,
                bind: None,
            },
            net: Mutex::new(None),
        }
    }

    /// Android tells only the app that its networks changed.
    pub(crate) fn network_changed(&self) {
        if let Some(net) = self.net.try_lock().as_deref().and_then(Option::as_ref) {
            net.network_changed();
        }
    }

    pub(crate) async fn close(self: Rc<Self>) {
        if let Some(net) = self.net.lock().await.take() {
            smol::unblock(move || drop(net)).await;
        }
    }

    /// Without a reason, the node does not answer.
    async fn dial(
        &self,
        node: &str,
        places: &[String],
        news: &Sender<News>,
    ) -> Result<Link, Option<String>> {
        let bad_node = || Some(BAD_NODE.to_owned());
        let node = node_bytes(node).ok_or_else(bad_node)?;
        let address = Address::at(node, places.iter().map(String::as_str)).ok_or_else(bad_node)?;
        let dialed = {
            let mut slot = self.net.lock().await;
            let net = match &mut *slot {
                Some(net) => net,
                None => {
                    let options = self.options.clone();
                    let started = smol::unblock(move || Net::start(options)).await;
                    let net = started.map_err(|error| Some(error.to_string()))?;
                    let node = id_of(net.address().node());
                    tell(news, Input::Joined { node }).await;
                    slot.insert(net)
                }
            };
            if !places.is_empty() {
                net.learn(address);
            }
            net.dial(node)
        };
        match dialed.recv_async().await {
            Ok(Ok(link)) => Ok(link),
            Ok(Err(NetError::Unreachable(reason))) => {
                tracing::info!(reason, "a machine does not answer");
                Err(None)
            }
            Ok(Err(error)) => Err(Some(error.to_string())),
            Err(_) => Err(None),
        }
    }
}

/// Dials, and then tells of the way that the link takes for as long as it is there. Its end is told
/// by the stream on which nodes greet each other, after everything that came on it.
pub(crate) async fn reach(
    joined: Rc<Joined>,
    link: LinkId,
    node: String,
    places: Vec<String>,
    news: Sender<News>,
) {
    match joined.dial(&node, &places, &news).await {
        Ok(made) => {
            let paths = made.streams.directness();
            let _ = news.send_async(News::Up(link, made)).await;
            while let Ok(is_direct) = paths.recv_async().await {
                tell(&news, Input::LinkPath { link, is_direct }).await;
            }
        }
        Err(reason) => tell(&news, Input::LinkLost { link, reason }).await,
    }
}

pub(crate) enum Reader {
    Lines(Receiver<String>),
    Bytes(ByteReader),
}

impl Reader {
    async fn next(&mut self) -> Option<Vec<u8>> {
        match self {
            Self::Lines(lines) => lines.recv_async().await.ok().map(String::into_bytes),
            Self::Bytes(bytes) => bytes.next_chunk().await.ok().flatten(),
        }
    }
}

pub(crate) enum Writer {
    Lines {
        lines: Sender<String>,
        /// The beginning of a line whose end was not written yet.
        begun: Vec<u8>,
    },
    Bytes(ByteWriter),
}

impl Writer {
    async fn write(&mut self, bytes: Vec<u8>) -> Option<()> {
        match self {
            Self::Lines { lines, begun } => {
                begun.extend(bytes);
                if begun.last() != Some(&LINE_END) {
                    return Some(());
                }
                let line = String::from_utf8(mem::take(begun)).ok()?;
                lines.send_async(line).await.ok()
            }
            Self::Bytes(writer) => writer.send_chunk(bytes).await.ok(),
        }
    }

    async fn finish(self) {
        if let Self::Bytes(writer) = self {
            let _ = smol::unblock(move || writer.finish()).await;
        }
    }
}

pub(crate) type Ends = (Reader, Writer);

/// Moves the bytes of a stream both ways, until the other end is done or `writes` is.
pub(crate) async fn carry(
    stream: StreamId,
    ends: impl Future<Output = Option<Ends>>,
    writes: Receiver<Vec<u8>>,
    news: Sender<News>,
) {
    let closed = Input::Closed {
        stream,
        reason: None,
    };
    let Some((mut reader, mut writer)) = ends.await else {
        return tell(&news, closed).await;
    };
    let write = async move {
        while let Ok(bytes) = writes.recv_async().await {
            if writer.write(bytes).await.is_none() {
                // The other end may have said why, and the reader comes to that.
                return pending().await;
            }
        }
        writer.finish().await;
    };
    let read = async {
        while let Some(bytes) = reader.next().await {
            tell(&news, Input::Received { stream, bytes }).await;
        }
        tell(&news, closed).await;
    };
    read.or(write).await;
}

fn id_of(node: [u8; NODE_BYTES]) -> String {
    node.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn node_bytes(id: &str) -> Option<[u8; NODE_BYTES]> {
    if id.len() != 2 * NODE_BYTES || !id.is_ascii() {
        return None;
    }
    let mut bytes = [0; NODE_BYTES];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&id[2 * index..2 * index + 2], HEX).ok()?;
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use smol::block_on;

    use super::*;

    #[test]
    fn a_line_that_is_cut_within_a_letter_arrives_whole() {
        const LINE: &str = "é\n";
        let (lines, written) = flume::unbounded();
        let mut writer = Writer::Lines {
            lines,
            begun: Vec::new(),
        };
        for byte in LINE.bytes() {
            block_on(writer.write(vec![byte])).unwrap();
        }
        drop(writer);
        assert_eq!(written.iter().collect::<Vec<_>>(), [LINE]);
    }
}
