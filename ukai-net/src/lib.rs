//! Links between nodes. iroh and its tokio runtime live on threads of their own, and the rest of
//! ukai sees only flume channels and blocking streams.

mod streams;
#[cfg(feature = "test-support")]
pub mod test_support;
mod ticket;

use std::{
    io, mem,
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey, TransportAddr,
    address_lookup::memory::MemoryLookup,
    endpoint::{Connection, QuicTransportConfig, RecvStream, SendStream, VarInt, presets},
};
use iroh_mdns_address_lookup::MdnsAddressLookup;
use thiserror::Error;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    runtime::{Builder, Handle, Runtime},
    time::{sleep, timeout},
};

pub use self::{
    streams::{ByteReader, ByteStream, ByteWriter, Streams},
    ticket::{TICKET_SECRET_CHARS, Ticket},
};

/// See [`iroh::dns::install_android_jni_context`].
#[cfg(target_os = "android")]
pub use iroh::dns::install_android_jni_context as install_android_context;

const ALPN: &[u8] = b"ukai/1";
const THREAD_NAME: &str = "ukai-net";
const WORKER_THREADS: usize = 2;
const MAX_LINE_BYTES: u64 = 64 << 20;
/// Whoever dials greets first, and nobody knows yet whether it may come in.
const MAX_FIRST_LINE_BYTES: u64 = 64 << 10;
const QUEUED_LINES: usize = 1024;
const OPEN_TIMEOUT: Duration = Duration::from_secs(15);
/// How long a closing link waits for the peer to have read its last line.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(3);
/// How often a link that its peer does not read is looked after.
const LEFT_POLL: Duration = Duration::from_secs(1);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
const RELAY_TIMEOUT: Duration = Duration::from_secs(5);
/// Of those that [`Address::places`] names. More would make its QR code hard to scan.
const MAX_DIRECT: usize = 4;
const DONE: u32 = 0;
/// A link that is silent for so long is gone. A node says something every 5 seconds.
const SILENCE_LIMIT_MS: u32 = 15_000;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum Relay {
    /// n0's public relays.
    #[default]
    Public,
    Custom(String),
    Off,
}

#[derive(Clone, Debug)]
pub struct Options {
    pub secret: [u8; 32],
    pub relay: Relay,
    /// Publishes this node's address and looks others up by id.
    pub discovery: bool,
    /// Finds other nodes on the local network, and lets them find this one.
    pub local_discovery: bool,
    /// Every interface when `None`.
    pub bind: Option<SocketAddr>,
}

#[derive(Debug, Error)]
pub enum NetError {
    #[error("cannot start networking: {0}")]
    Start(String),
    #[error("'{0}' is not a relay url")]
    BadRelay(String),
    #[error("not a node id")]
    BadNode,
    #[error("cannot reach the node: {0}")]
    Unreachable(String),
    #[error("networking has stopped")]
    Stopped,
    #[error(transparent)]
    Io(#[from] io::Error),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Address(EndpointAddr);

impl Address {
    #[must_use]
    pub fn node(&self) -> [u8; 32] {
        *self.0.id.as_bytes()
    }

    /// Where the node is: its [relay](Self::relay) if it has one, then its [direct](Self::direct)
    /// addresses.
    #[must_use]
    pub fn places(&self) -> Vec<String> {
        self.relay().into_iter().chain(self.direct()).collect()
    }

    /// The url of its relay.
    #[must_use]
    pub fn relay(&self) -> Option<String> {
        self.0.relay_urls().next().map(ToString::to_string)
    }

    /// The direct addresses that are most likely to help. Each is an ip, a colon and a port. An IPv6
    /// address has no brackets, which a shell would take for a pattern.
    #[must_use]
    pub fn direct(&self) -> Vec<String> {
        let mut direct: Vec<&SocketAddr> = self
            .0
            .ip_addrs()
            .filter(|address| !is_link_local(address.ip()))
            .collect();
        direct.sort_by_key(|address| (address.is_ipv6(), is_of_containers(address.ip())));
        let direct = direct.into_iter().take(MAX_DIRECT);
        let direct = direct.map(|address| format!("{}:{}", address.ip(), address.port()));
        direct.collect()
    }

    /// The reverse of [`Self::places`]. `None` when something in it is no node or no place.
    pub fn at<'a>(node: [u8; 32], places: impl IntoIterator<Item = &'a str>) -> Option<Self> {
        let node = EndpointId::from_bytes(&node).ok()?;
        let places: Vec<TransportAddr> = places.into_iter().map(place).collect::<Option<_>>()?;
        Some(Self(EndpointAddr::from_parts(node, places)))
    }
}

fn place(text: &str) -> Option<TransportAddr> {
    if text.contains("://") {
        return text.parse().ok().map(TransportAddr::Relay);
    }
    let (ip, port) = text.rsplit_once(':')?;
    let address = SocketAddr::new(ip.parse().ok()?, port.parse().ok()?);
    Some(TransportAddr::Ip(address))
}

/// It means nothing on another machine.
fn is_link_local(ip: IpAddr) -> bool {
    matches!(ip, IpAddr::V6(ip) if ip.is_unicast_link_local())
}

/// Docker takes its bridges from this range, and a machine may have many.
fn is_of_containers(ip: IpAddr) -> bool {
    matches!(ip, IpAddr::V4(ip) if matches!(ip.octets(), [172, 16..=31, ..]))
}

/// An ordered stream of lines each way. iroh proved that the other end holds `peer`'s key; whether
/// that node is welcome is up to the caller. Dropping `outgoing` closes the link once every line
/// was sent, and `incoming` ends when the link does.
#[derive(Debug)]
pub struct Link {
    pub peer: [u8; 32],
    pub outgoing: flume::Sender<String>,
    pub incoming: flume::Receiver<String>,
    /// Raw streams beside the lines. They end with the link.
    pub streams: Streams,
}

pub struct Net {
    runtime: Option<Runtime>,
    endpoint: Endpoint,
    known: MemoryLookup,
    links: flume::Receiver<Link>,
    uses_relay: bool,
}

impl Net {
    pub fn start(options: Options) -> Result<Self, NetError> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(WORKER_THREADS)
            .thread_name(THREAD_NAME)
            .enable_all()
            .build()?;
        let known = MemoryLookup::new();
        let uses_relay = options.relay != Relay::Off;
        let endpoint = runtime.block_on(bind(options, known.clone()))?;
        let (accepted, links) = flume::unbounded();
        runtime.spawn(accept(endpoint.clone(), accepted));
        Ok(Self {
            runtime: Some(runtime),
            endpoint,
            known,
            links,
            uses_relay,
        })
    }

    /// Links that other nodes open.
    #[must_use]
    pub fn links(&self) -> flume::Receiver<Link> {
        self.links.clone()
    }

    #[must_use]
    pub fn address(&self) -> Address {
        Address(self.endpoint.addr())
    }

    /// As [`Self::address`], with the relay if one can be reached. Blocks for a short time at most: a
    /// node that just started takes a moment to choose one, and one without a network never does.
    #[must_use]
    pub fn address_with_relay(&self) -> Address {
        if let Some(runtime) = self.runtime.as_ref().filter(|_| self.uses_relay) {
            let online =
                runtime.block_on(async { timeout(RELAY_TIMEOUT, self.endpoint.online()).await });
            if online.is_err() {
                tracing::warn!("no relay answers");
            }
        }
        self.address()
    }

    /// Remembers an address, for when discovery does not know it.
    pub fn learn(&self, address: Address) {
        self.known.add_endpoint_info(address.0);
    }

    /// Opens a link. The answer arrives on the channel, which closes if networking stops first.
    pub fn dial(&self, node: [u8; 32]) -> flume::Receiver<Result<Link, NetError>> {
        let (reply, answer) = flume::bounded(1);
        let endpoint = self.endpoint.clone();
        if let Some(runtime) = &self.runtime {
            runtime.spawn(async move {
                let _ = reply.send(open(&endpoint, node).await);
            });
        }
        answer
    }

    /// Looks at the interfaces of this machine again. Android tells only the app that they changed.
    pub fn network_changed(&self) {
        let endpoint = self.endpoint.clone();
        if let Some(runtime) = &self.runtime {
            runtime.spawn(async move { endpoint.network_change().await });
        }
    }

    /// Ends every link and stream, for good.
    pub fn close(&self) {
        let Some(runtime) = &self.runtime else {
            return;
        };
        runtime.block_on(async {
            if timeout(SHUTDOWN_TIMEOUT, self.endpoint.close())
                .await
                .is_err()
            {
                tracing::warn!("open links did not close in time");
            }
        });
    }
}

impl Drop for Net {
    fn drop(&mut self) {
        self.close();
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

async fn bind(options: Options, known: MemoryLookup) -> Result<Endpoint, NetError> {
    let Options {
        secret,
        relay,
        discovery,
        local_discovery,
        bind,
    } = options;
    let relay = match relay {
        Relay::Public => RelayMode::Default,
        Relay::Off => RelayMode::Disabled,
        Relay::Custom(url) => {
            let parsed: RelayUrl = url.parse().map_err(|_| NetError::BadRelay(url))?;
            RelayMode::custom([parsed])
        }
    };
    let transport = QuicTransportConfig::builder()
        .max_idle_timeout(Some(VarInt::from_u32(SILENCE_LIMIT_MS).into()))
        .build();
    let mut builder = Endpoint::builder(presets::N0)
        .transport_config(transport)
        .secret_key(SecretKey::from_bytes(&secret))
        .alpns(vec![ALPN.to_vec()])
        .relay_mode(relay);
    if !discovery {
        builder = builder.clear_address_lookup();
    }
    if local_discovery {
        builder = builder.address_lookup(MdnsAddressLookup::builder());
    }
    if let Some(address) = bind {
        builder = builder
            .clear_ip_transports()
            .bind_addr(address)
            .map_err(|error| NetError::Start(error.to_string()))?;
    }
    builder
        .address_lookup(known)
        .bind()
        .await
        .map_err(|error| NetError::Start(error.to_string()))
}

async fn accept(endpoint: Endpoint, links: flume::Sender<Link>) {
    while let Some(incoming) = endpoint.accept().await {
        let links = links.clone();
        tokio::spawn(async move {
            let opened = timeout(OPEN_TIMEOUT, async {
                let connection = incoming.await.map_err(unreachable)?;
                let streams = connection.accept_bi().await.map_err(unreachable)?;
                Ok::<_, NetError>((connection, streams))
            });
            match opened.await {
                Ok(Ok((connection, streams))) => {
                    let _ = links.send(link(connection, streams));
                }
                Ok(Err(error)) => tracing::debug!(%error, "incoming link failed"),
                Err(_) => tracing::debug!("incoming link opened no stream"),
            }
        });
    }
}

fn unreachable(error: impl std::fmt::Display) -> NetError {
    NetError::Unreachable(error.to_string())
}

async fn open(endpoint: &Endpoint, node: [u8; 32]) -> Result<Link, NetError> {
    let node = EndpointId::from_bytes(&node).map_err(|_| NetError::BadNode)?;
    let opened = timeout(OPEN_TIMEOUT, async {
        let connection = endpoint.connect(node, ALPN).await.map_err(unreachable)?;
        let streams = connection.open_bi().await.map_err(unreachable)?;
        Ok::<_, NetError>((connection, streams))
    });
    let (connection, streams) = opened.await.map_err(unreachable)??;
    Ok(link(connection, streams))
}

/// QUIC announces a stream with its first bytes, so whoever dials has to write first.
fn link(connection: Connection, (send, receive): (SendStream, RecvStream)) -> Link {
    let (outgoing, lines) = flume::bounded(QUEUED_LINES);
    let (received, incoming) = flume::bounded(QUEUED_LINES);
    let peer = *connection.remote_id().as_bytes();
    let streams = Streams::new(connection.clone(), Handle::current());
    tokio::spawn(write(connection, send, lines));
    tokio::spawn(read(receive, received));
    Link {
        peer,
        outgoing,
        incoming,
        streams,
    }
}

async fn write(connection: Connection, mut send: SendStream, lines: flume::Receiver<String>) {
    let closed = connection.closed();
    tokio::pin!(closed);
    loop {
        let line = tokio::select! {
            line = lines.recv_async() => line,
            _ = &mut closed => return,
        };
        let Ok(line) = line else {
            break;
        };
        let is_written = tokio::select! {
            written = send.write_all(line.as_bytes()) => written.is_ok(),
            _ = &mut closed => false,
            () = left(&lines) => {
                connection.close(DONE.into(), &[]);
                false
            }
        };
        if !is_written {
            return;
        }
    }
    if send.finish().is_ok() {
        let _ = timeout(FLUSH_TIMEOUT, send.stopped()).await;
    }
    connection.close(DONE.into(), &[]);
}

/// Resolves some time after nobody has the link any more. A peer that reads nothing would keep it
/// open else.
async fn left(lines: &flume::Receiver<String>) {
    while !lines.is_disconnected() {
        sleep(LEFT_POLL).await;
    }
    sleep(FLUSH_TIMEOUT).await;
}

async fn read(receive: RecvStream, lines: flume::Sender<String>) {
    let mut reader = BufReader::new(receive);
    let mut limit = MAX_FIRST_LINE_BYTES;
    loop {
        let mut line = String::new();
        let read = (&mut reader)
            .take(mem::replace(&mut limit, MAX_LINE_BYTES))
            .read_line(&mut line)
            .await;
        if read.is_err() || !line.ends_with('\n') || lines.send_async(line).await.is_err() {
            return;
        }
    }
}
