//! Embeds the web client that `just web-all` built. Without one, makima still builds: it needs
//! neither node nor a network, and says at run time what it lacks.

#[path = "built.rs"]
mod built;

use std::{env, fmt::Write, fs, io, path::PathBuf};

use self::built::{CORE, Dist, Part};

const ASSETS_FILE: &str = "assets.rs";
const PARTS: [Part; 3] = [
    Part {
        name: "app",
        files: &["index.html", "app.css", "app.js"],
        sources: &["app/src"],
    },
    CORE,
    Part {
        name: "net",
        files: &["net.js", "net.wasm"],
        sources: &["net/src"],
    },
];

fn main() -> io::Result<()> {
    println!("cargo:rerun-if-changed=built.rs");
    let dist = Dist::find()?;
    let mut assets = String::from("&[\n");
    for part in &PARTS {
        let paths = dist.files(part)?.unwrap_or_default();
        for (name, path) in part.files.iter().zip(paths) {
            let kind = media_type(name);
            writeln!(
                assets,
                "Asset {{ name: {name:?}, kind: {kind:?}, gzip: include_bytes!({path:?}) }},"
            )
            .expect("a String takes everything");
        }
    }
    assets.push(']');
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
    fs::write(out.join(ASSETS_FILE), assets)
}

fn media_type(name: &str) -> &'static str {
    match name.rsplit_once('.') {
        Some((_, "html")) => "text/html; charset=utf-8",
        Some((_, "css")) => "text/css; charset=utf-8",
        Some((_, "js")) => "text/javascript; charset=utf-8",
        Some((_, "wasm")) => "application/wasm",
        _ => panic!("{name} has no media type here"),
    }
}
