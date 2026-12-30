//! A relay on loopback, so that a test reaches a node the way a browser does and no test meets the
//! relays of others.

use std::net::Ipv4Addr;

use iroh_relay::server::{RelayConfig, Server, ServerConfig};
use tokio::runtime::{Builder, Runtime};

/// Runs until it is dropped.
pub struct TestRelay {
    runtime: Option<Runtime>,
    url: String,
    _server: Server,
}

impl TestRelay {
    /// It speaks plain HTTP, so nobody has to trust a certificate.
    #[must_use]
    pub fn start() -> Self {
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("a runtime for the relay");
        let mut config = ServerConfig::default();
        config.relay = Some(RelayConfig::new((Ipv4Addr::LOCALHOST, 0)));
        let server = runtime
            .block_on(Server::spawn(config))
            .expect("a relay on loopback");
        let address = server.http_addr().expect("the relay speaks http");
        Self {
            runtime: Some(runtime),
            url: format!("http://{address}"),
            _server: server,
        }
    }

    #[must_use]
    pub fn url(&self) -> String {
        self.url.clone()
    }
}

impl Drop for TestRelay {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
