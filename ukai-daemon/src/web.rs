//! The web client on loopback: its files, and a WebSocket that carries what a local client says on
//! its socket.
//!
//! Any page in the user's browser can send requests here. So a request has to name this very
//! address as its host, or a page that points its own name at 127.0.0.1 could read the answers,
//! and a WebSocket has to come from the page that this server sent. What a browser shows to be let
//! in is in its first message and never in an address.

use std::{
    collections::BTreeMap,
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::Mutex,
    time::Duration,
};

use async_tungstenite::{
    WebSocketReceiver, WebSocketSender, WebSocketStream,
    tungstenite::{
        Message,
        handshake::derive_accept_key,
        protocol::{Role, WebSocketConfig},
    },
};
use futures_lite::{AsyncReadExt, AsyncWriteExt, FutureExt, StreamExt};
use makima_domain::LockExt;
use makima_store_remote::protocol::generate_token;
use smol::{Timer, net::TcpStream};
use ukai_web::Asset;

use crate::channel::{Incoming, Outgoing};

const HEAD_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_HEAD_BYTES: usize = 16 << 10;
const MAX_HEADERS: usize = 64;
const READ_BYTES: usize = 4 << 10;
/// Whatever is longer comes in several messages, which count as one stream of bytes.
const MAX_MESSAGE_BYTES: usize = 1 << 20;
const SOCKET_PATH: &str = "/socket";
const HOME: &str = "/index.html";
/// How long an address with a login code works.
pub const LOGIN_LIFETIME: Duration = Duration::from_secs(120);
/// `trusted-types` without a policy makes every way to put text into the page as HTML throw, and
/// `wasm-unsafe-eval` lets the page compile `ukai-core.wasm`, but evaluate no text.
pub const CONTENT_POLICY: &str = "default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; \
    style-src 'self'; img-src blob:; connect-src 'self'; base-uri 'none'; form-action 'none'; \
    frame-ancestors 'none'; require-trusted-types-for 'script'; trusted-types 'none'";
/// Tells the page that a daemon sent it and takes its streams. `ukai-web/app/src/shell.ts` reads it.
pub const SERVER: &str = "ukai-daemon";
pub const WRONG_HOST: &str = "this server only answers to its own address";
pub const WRONG_ORIGIN: &str = "only the web client itself may connect";

/// Codes that let one browser in each, and when they expire.
#[derive(Default)]
pub(crate) struct Logins(Mutex<BTreeMap<String, u64>>);

impl Logins {
    pub(crate) fn issue(&self, now: u64) -> String {
        let code = generate_token();
        let mut codes = self.0.lock_unpoisoned();
        codes.retain(|_, expires| *expires > now);
        codes.insert(code.clone(), now + LOGIN_LIFETIME.as_millis() as u64);
        code
    }

    /// Lets somebody in who has a good code. Whoever logs everybody out waits for that.
    pub(crate) fn redeem<T>(&self, code: &str, now: u64, let_in: impl FnOnce() -> T) -> Option<T> {
        let mut codes = self.0.lock_unpoisoned();
        let expires = codes.remove(code)?;
        (expires > now).then(let_in)
    }

    /// No code that is out now lets anybody in after this.
    pub(crate) fn log_out<T>(&self, forget: impl FnOnce() -> T) -> T {
        let mut codes = self.0.lock_unpoisoned();
        codes.clear();
        forget()
    }
}

/// Where the web client is served.
pub(crate) fn address_of(listener: &std::net::TcpListener) -> io::Result<SocketAddr> {
    let address = listener.local_addr()?;
    if address.ip() == Ipv4Addr::LOCALHOST {
        return Ok(address);
    }
    Err(io::Error::other(
        "the web client is served on 127.0.0.1 only",
    ))
}

/// Hosts under which a browser of this machine finds {address}.
fn is_own_host(host: &str, address: SocketAddr) -> bool {
    let port = address.port();
    [format!("127.0.0.1:{port}"), format!("localhost:{port}")]
        .iter()
        .any(|own| own.eq_ignore_ascii_case(host))
}

struct Head {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
}

impl Head {
    /// `None` when it is not whole yet.
    fn parse(bytes: &[u8]) -> Result<Option<Self>, httparse::Error> {
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut request = httparse::Request::new(&mut headers);
        if request.parse(bytes)?.is_partial() {
            return Ok(None);
        }
        let text = |value: &[u8]| String::from_utf8_lossy(value).into_owned();
        Ok(Some(Self {
            method: request.method.unwrap_or_default().to_owned(),
            path: request.path.unwrap_or_default().to_owned(),
            headers: request
                .headers
                .iter()
                .map(|header| (header.name.to_ascii_lowercase(), text(header.value)))
                .collect(),
        }))
    }

    /// `None` also when there are several, which nobody honest sends.
    fn header(&self, name: &str) -> Option<&str> {
        let mut found = self.headers.iter().filter(|(known, _)| known == name);
        let (_, value) = found.next()?;
        found.next().is_none().then_some(value.as_str())
    }

    fn wants_socket(&self) -> bool {
        let is = |name: &str, wanted: &str| {
            self.header(name).is_some_and(|value| {
                let mut parts = value.split(',');
                parts.any(|part| part.trim().eq_ignore_ascii_case(wanted))
            })
        };
        is("upgrade", "websocket")
            && is("connection", "upgrade")
            && is("sec-websocket-version", "13")
    }
}

enum Reply {
    File(&'static Asset),
    Socket {
        accept: String,
    },
    Refused {
        status: &'static str,
        why: &'static str,
    },
}

fn reply_to(head: &Head, address: SocketAddr) -> Reply {
    let refused = |status, why| Reply::Refused { status, why };
    let Some(host) = head
        .header("host")
        .filter(|host| is_own_host(host, address))
    else {
        return refused("421 Misdirected Request", WRONG_HOST);
    };
    if head.method != "GET" {
        return refused("405 Method Not Allowed", "only GET");
    }
    let path = head.path.split('?').next().unwrap_or_default();
    if path == SOCKET_PATH {
        let own = format!("http://{host}");
        let from_here = head
            .header("origin")
            .is_some_and(|origin| origin.eq_ignore_ascii_case(&own));
        if !from_here {
            return refused("403 Forbidden", WRONG_ORIGIN);
        }
        return match head
            .header("sec-websocket-key")
            .filter(|_| head.wants_socket())
        {
            Some(key) => Reply::Socket {
                accept: derive_accept_key(key.as_bytes()),
            },
            None => refused("426 Upgrade Required", "this is a WebSocket"),
        };
    }
    let path = if path == "/" { HOME } else { path };
    ukai_web::asset(path.trim_start_matches('/')).map_or_else(
        || match ukai_web::check_page() {
            Ok(()) => refused("404 Not Found", "there is no such file"),
            Err(why) => refused("503 Service Unavailable", why),
        },
        Reply::File,
    )
}

/// Answers one browser request. A WebSocket comes back, for its first message.
pub(crate) async fn greet(
    mut stream: TcpStream,
    address: SocketAddr,
) -> io::Result<Option<(Incoming, Outgoing)>> {
    stream.set_nodelay(true)?;
    let head = async { read_head(&mut stream).await }.or(async {
        Timer::after(HEAD_TIMEOUT).await;
        Ok(None)
    });
    let Some(head) = head.await? else {
        return Ok(None);
    };
    match reply_to(&head, address) {
        Reply::File(asset) => {
            respond(&mut stream, "200 OK", asset.kind, Some("gzip"), asset.gzip).await?;
            Ok(None)
        }
        Reply::Refused { status, why } => {
            tracing::info!(status, why, "a browser request was refused");
            respond(&mut stream, status, "text/plain", None, why.as_bytes()).await?;
            Ok(None)
        }
        Reply::Socket { accept } => {
            let switch = format!(
                "HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: upgrade\r\n\
                 sec-websocket-accept: {accept}\r\n\r\n"
            );
            stream.write_all(switch.as_bytes()).await?;
            let config = WebSocketConfig::default()
                .max_message_size(Some(MAX_MESSAGE_BYTES))
                .max_frame_size(Some(MAX_MESSAGE_BYTES));
            let socket = WebSocketStream::from_raw_socket(stream, Role::Server, Some(config)).await;
            let (writer, reader) = socket.split();
            Ok(Some((
                Incoming::web(WebReader(reader)),
                Outgoing::Web(WebWriter(writer)),
            )))
        }
    }
}

async fn read_head(stream: &mut TcpStream) -> io::Result<Option<Head>> {
    let mut read = Vec::new();
    let mut chunk = [0; READ_BYTES];
    while read.len() < MAX_HEAD_BYTES {
        let count = stream.read(&mut chunk).await?;
        if count == 0 {
            return Ok(None);
        }
        read.extend_from_slice(&chunk[..count]);
        // A browser waits for the answer before it says more.
        if let Some(head) = Head::parse(&read).map_err(io::Error::other)? {
            return Ok(Some(head));
        }
    }
    Ok(None)
}

async fn respond(
    stream: &mut TcpStream,
    status: &str,
    kind: &str,
    encoding: Option<&str>,
    body: &[u8],
) -> io::Result<()> {
    let encoding =
        encoding.map_or_else(String::new, |name| format!("content-encoding: {name}\r\n"));
    let head = format!(
        "HTTP/1.1 {status}\r\nserver: {SERVER}\r\ncontent-type: {kind}\r\n{encoding}content-length: {}\r\n\
         content-security-policy: {CONTENT_POLICY}\r\nx-content-type-options: nosniff\r\n\
         referrer-policy: no-referrer\r\ncross-origin-opener-policy: same-origin\r\n\
         cross-origin-resource-policy: same-origin\r\ncache-control: no-store\r\n\
         connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.close().await
}

fn failed(error: async_tungstenite::tungstenite::Error) -> io::Error {
    io::Error::other(error)
}

pub(crate) struct WebReader(WebSocketReceiver<TcpStream>);

impl WebReader {
    /// `None` is the end.
    pub(crate) async fn next_chunk(&mut self) -> io::Result<Option<Vec<u8>>> {
        while let Some(message) = self.0.next().await {
            match message.map_err(failed)? {
                Message::Binary(bytes) if !bytes.is_empty() => return Ok(Some(bytes.to_vec())),
                Message::Close(_) => return Ok(None),
                _ => {}
            }
        }
        Ok(None)
    }
}

pub(crate) struct WebWriter(WebSocketSender<TcpStream>);

impl WebWriter {
    pub(crate) async fn send_chunk(&mut self, chunk: Vec<u8>) -> io::Result<()> {
        let message = Message::Binary(chunk.into());
        self.0.send(message).await.map_err(failed)
    }

    pub(crate) async fn finish(mut self) -> io::Result<()> {
        self.0.close(None).await.map_err(failed)
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const PORT: u16 = 7745;

    fn status(request: &str) -> &'static str {
        ukai_web::check_page().unwrap();
        let request = request.replace('\n', "\r\n") + "\r\n\r\n";
        let head = Head::parse(request.as_bytes()).unwrap().unwrap();
        match reply_to(&head, (Ipv4Addr::LOCALHOST, PORT).into()) {
            Reply::File(_) => "200",
            Reply::Socket { .. } => "101",
            Reply::Refused { status, .. } => &status[..3],
        }
    }

    #[test_case("GET / HTTP/1.1\nhost: 127.0.0.1:7745" => "200")]
    #[test_case("GET /index.html?x HTTP/1.1\nhost: localhost:7745" => "200")]
    #[test_case("GET / HTTP/1.1" => "421" ; "no host")]
    #[test_case("GET / HTTP/1.1\nhost: evil.example:7745" => "421" ; "a name that points here")]
    #[test_case("GET / HTTP/1.1\nhost: 127.0.0.1" => "421" ; "another port")]
    #[test_case("GET / HTTP/1.1\nhost: 127.0.0.1:7745\nhost: evil.example" => "421" ; "two hosts")]
    #[test_case("POST / HTTP/1.1\nhost: 127.0.0.1:7745" => "405")]
    #[test_case("GET /../Cargo.toml HTTP/1.1\nhost: 127.0.0.1:7745" => "404")]
    fn a_file_is_only_for_this_address(request: &str) -> &'static str {
        status(request)
    }

    #[test_case("origin: http://127.0.0.1:7745" => "101")]
    #[test_case("x: y" => "403" ; "no origin")]
    #[test_case("origin: http://evil.example" => "403" ; "another page")]
    #[test_case("origin: http://localhost:7745" => "403" ; "the other name of this address")]
    #[test_case("origin: https://127.0.0.1:7745" => "403" ; "another scheme")]
    #[test_case("origin: null" => "403" ; "a sandboxed frame")]
    fn a_socket_is_only_for_the_page_from_here(origin: &str) -> &'static str {
        status(&format!(
            "GET /socket HTTP/1.1\nhost: 127.0.0.1:7745\nupgrade: websocket\nconnection: keep-alive, Upgrade\n\
             sec-websocket-version: 13\nsec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\n{origin}"
        ))
    }

    #[test]
    fn a_login_code_works_once_and_not_for_long() {
        let logins = Logins::default();
        let (used, late) = (logins.issue(0), logins.issue(0));
        let is_in = |code: &str, now| logins.redeem(code, now, || ()).is_some();
        assert!(is_in(&used, 1));
        assert!(!is_in(&used, 1));
        assert!(!is_in(&late, LOGIN_LIFETIME.as_millis() as u64));
    }
}
