use std::sync::OnceLock;

use makima_storage::version::{self, CURRENT, RELEASES_URL, is_newer};

static LATEST: OnceLock<String> = OnceLock::new();

/// Where the newest released version appears once the background check finds
/// one. Production reads the process-wide slot that [`spawn_check`] fills.
#[derive(Clone, Copy)]
pub(crate) struct LatestVersion(&'static OnceLock<String>);

impl Default for LatestVersion {
    fn default() -> Self {
        Self(&LATEST)
    }
}

impl LatestVersion {
    pub(crate) fn get(self) -> Option<&'static str> {
        self.0.get().map(String::as_str)
    }

    #[cfg(test)]
    pub(crate) fn isolated() -> Self {
        Self(Box::leak(Box::default()))
    }

    #[cfg(test)]
    pub(crate) fn publish(self, latest: &str) {
        self.0
            .set(latest.to_owned())
            .expect("an isolated version slot is published once");
    }
}

pub(crate) fn spawn_check() {
    smol::spawn(check(LatestVersion::default(), RELEASES_URL)).detach();
}

async fn check(latest: LatestVersion, url: &str) {
    match version::fetch_latest_async(url).await {
        Ok(v) if is_newer(&v, CURRENT) => {
            let _ = latest.0.set(v);
        }
        Ok(_) => {}
        Err(e) => {
            tracing::debug!(error = %e, "update check failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    #[cfg(unix)]
    use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
    use std::thread;

    #[cfg(unix)]
    use rustix::net::{AddressFamily, SocketType, bind, getsockname, socket};
    use test_case::test_case;

    use super::*;

    const LOOPBACK: &str = "127.0.0.1:0";
    const HEAD_END: &[u8] = b"\r\n\r\n";
    const OK: &str = "200 OK";
    const SERVER_ERROR: &str = "500 Internal Server Error";
    const NEWER: &str = "999.0.0";
    const NEWER_TAG: &str = "v999.0.0";
    const MALFORMED: &str = "not json";
    const MISSING_TAG: &str = r#"{"name":"release"}"#;

    fn release(tag: &str) -> String {
        format!(r#"{{"tag_name":"{tag}"}}"#)
    }

    fn serve(status: &str, body: &str) -> String {
        let listener = TcpListener::bind(LOOPBACK).unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut head = Vec::new();
            let mut buf = [0u8; 1024];
            while !head.windows(HEAD_END.len()).any(|w| w == HEAD_END) {
                let n = stream.read(&mut buf).unwrap();
                assert!(n > 0, "client closed before sending a request");
                head.extend_from_slice(&buf[..n]);
            }
            stream.write_all(response.as_bytes()).unwrap();
        });
        url
    }

    #[test_case(serve(OK, &release(NEWER_TAG)), Some(NEWER) ; "newer_release_is_published")]
    #[test_case(serve(OK, &release(CURRENT)), None ; "same_version_is_not_an_update")]
    #[test_case(serve(OK, MALFORMED), None ; "malformed_payload")]
    #[test_case(serve(OK, MISSING_TAG), None ; "missing_tag_name")]
    #[test_case(serve(SERVER_ERROR, &release(NEWER_TAG)), None ; "server_error")]
    fn check_publishes_only_newer_releases(url: String, expected: Option<&str>) {
        let latest = LatestVersion::isolated();
        smol::block_on(check(latest, &url));
        assert_eq!(latest.get(), expected);
    }

    /// Bound but never listening: the port stays ours for the whole test and
    /// the kernel refuses every connect to it.
    #[cfg(unix)]
    #[test]
    fn unreachable_server_publishes_nothing() {
        let bound = socket(AddressFamily::INET, SocketType::STREAM, None).unwrap();
        bind(&bound, &SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = SocketAddr::try_from(getsockname(&bound).unwrap()).unwrap();
        let latest = LatestVersion::isolated();
        smol::block_on(check(latest, &format!("http://{addr}/")));
        assert_eq!(latest.get(), None);
    }
}
