//! ukai on a phone, without its screens and without a rule of its own: `ukai-core.wasm` decides, and
//! this carries out what it says. The app sees the types in [`api`] and nothing of the protocols.

#[cfg(target_os = "android")]
mod android;
pub mod api;
mod net;
mod shell;

uniffi::setup_scaffolding!();
