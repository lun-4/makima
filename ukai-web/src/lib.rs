//! The files of the web client, as `just web` built them from `app/` and `net/`. They are committed,
//! so that building makima needs neither node nor a network.

/// One file, as it is served.
#[derive(Debug)]
pub struct Asset {
    pub name: &'static str,
    /// Its media type.
    pub kind: &'static str,
    pub gzip: &'static [u8],
}

macro_rules! assets {
    ($($name:literal: $kind:literal),* $(,)?) => {
        pub const ASSETS: &[Asset] = &[$(Asset {
            name: $name,
            kind: $kind,
            gzip: include_bytes!(concat!("../dist/", $name, ".gz")),
        }),*];
    };
}

assets! {
    "index.html": "text/html; charset=utf-8",
    "app.css": "text/css; charset=utf-8",
    "app.js": "text/javascript; charset=utf-8",
    "net.js": "text/javascript; charset=utf-8",
    "net.wasm": "application/wasm",
}

#[must_use]
pub fn asset(name: &str) -> Option<&'static Asset> {
    ASSETS.iter().find(|asset| asset.name == name)
}
