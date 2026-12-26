//! iroh for a page. A browser cannot open a socket, so everything goes through the relay, which
//! sees ciphertext only. What is said over a link is up to the page.

use iroh::{
    Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey,
    address_lookup::PkarrResolver,
    endpoint::{Connection, RecvStream, SendStream, presets},
};
use tokio::sync::Mutex;
use wasm_bindgen::prelude::wasm_bindgen;

const ALPN: &[u8] = b"ukai/1";
const CHUNK_BYTES: usize = 64 << 10;
/// Nodes behind n0's relays may each be behind another one, and n0's servers know which.
const PUBLIC_RELAYS: &str = ".iroh.link";

type Result<T> = std::result::Result<T, String>;

fn text(error: impl std::fmt::Display) -> String {
    format!("{error:#}")
}

#[wasm_bindgen]
pub struct Node {
    endpoint: Endpoint,
    relay: RelayUrl,
    looks_up: bool,
}

#[wasm_bindgen]
impl Node {
    pub async fn start(secret: Vec<u8>, relay: String) -> Result<Node> {
        let secret: [u8; 32] = secret.try_into().map_err(|_| "a key has 32 bytes")?;
        let relay: RelayUrl = relay.parse().map_err(text)?;
        let host = relay.host_str().unwrap_or_default().trim_end_matches('.');
        let looks_up = host.ends_with(PUBLIC_RELAYS);
        let mut builder = Endpoint::builder(presets::Minimal)
            .secret_key(SecretKey::from_bytes(&secret))
            .relay_mode(RelayMode::custom([relay.clone()]));
        if looks_up {
            builder = builder.address_lookup(PkarrResolver::n0_dns());
        }
        let endpoint = builder.bind().await.map_err(text)?;
        Ok(Self {
            endpoint,
            relay,
            looks_up,
        })
    }

    pub fn id(&self) -> String {
        self.endpoint.id().to_string()
    }

    /// `relay` is where the other node is, if that is known.
    pub async fn connect(&self, node: String, relay: Option<String>) -> Result<Link> {
        let node: EndpointId = node.parse().map_err(text)?;
        let relay = match relay {
            Some(relay) => Some(relay.parse().map_err(text)?),
            None if self.looks_up => None,
            // Whoever runs a relay has all machines on it.
            None => Some(self.relay.clone()),
        };
        let mut address = EndpointAddr::new(node);
        if let Some(relay) = relay {
            address = address.with_relay_url(relay);
        }
        let connection = self.endpoint.connect(address, ALPN).await.map_err(text)?;
        Ok(Link { connection })
    }

    pub async fn close(&self) {
        self.endpoint.close().await;
    }
}

#[wasm_bindgen]
pub struct Link {
    connection: Connection,
}

#[wasm_bindgen]
impl Link {
    /// The other node hears of a stream with its first bytes.
    pub async fn open(&self) -> Result<Stream> {
        let (send, receive) = self.connection.open_bi().await.map_err(text)?;
        Ok(Stream {
            send: Mutex::new(send),
            receive: Mutex::new(receive),
        })
    }

    /// Resolves with the reason once the link is gone.
    pub async fn closed(&self) -> String {
        self.connection.closed().await.to_string()
    }

    pub fn close(&self) {
        self.connection.close(0u32.into(), b"");
    }
}

#[wasm_bindgen]
pub struct Stream {
    send: Mutex<SendStream>,
    receive: Mutex<RecvStream>,
}

#[wasm_bindgen]
impl Stream {
    pub async fn send(&self, bytes: Vec<u8>) -> Result<()> {
        let mut send = self.send.lock().await;
        send.write_all(&bytes).await.map_err(text)
    }

    pub async fn finish(&self) -> Result<()> {
        self.send.lock().await.finish().map_err(text)
    }

    /// Nothing at the end.
    pub async fn receive(&self) -> Result<Option<Vec<u8>>> {
        let mut receive = self.receive.lock().await;
        let chunk = receive.read_chunk(CHUNK_BYTES).await.map_err(text)?;
        Ok(chunk.map(|bytes| bytes.to_vec()))
    }
}
