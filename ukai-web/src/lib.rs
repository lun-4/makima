//! The files of the web client, as `just web-all` built them from `app/`, `net/` and ukai-core into
//! `dist/`. `build.rs` embeds what it finds there, and a makima that was built without them says so.

const PAGE: &str = "index.html";
const PHONE_PART: &str = "net.wasm";
pub const NO_PAGE: &str = "this makima was built without the web client; to have it, run \
    `just web-all` in the source folder of makima and build it again";
pub const NO_PHONE_PART: &str = "this makima was built without the part of the web client that \
    phones need; to have it, run `just web-all` in the source folder of makima and build it again";

/// One file, as it is served.
#[derive(Debug)]
pub struct Asset {
    pub name: &'static str,
    /// Its media type.
    pub kind: &'static str,
    pub gzip: &'static [u8],
}

pub const ASSETS: &[Asset] = include!(concat!(env!("OUT_DIR"), "/assets.rs"));

#[must_use]
pub fn asset(name: &str) -> Option<&'static Asset> {
    ASSETS.iter().find(|asset| asset.name == name)
}

/// Whether a browser of this machine has a page to open.
///
/// # Errors
/// Says what to do about it.
pub fn check_page() -> Result<(), &'static str> {
    asset(PAGE).map(|_| ()).ok_or(NO_PAGE)
}

/// Whether phones can use the page too.
///
/// # Errors
/// Says what to do about it.
pub fn check_whole() -> Result<(), &'static str> {
    check_page()?;
    asset(PHONE_PART).map(|_| ()).ok_or(NO_PHONE_PART)
}
