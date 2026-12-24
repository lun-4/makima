//! ukai on a phone, without its screens: the phone becomes one of the user's devices, stays
//! connected to one of the machines, and follows threads. The app sees the types in [`api`] and
//! nothing of the protocols.

#[cfg(target_os = "android")]
mod android;
pub mod api;
mod asks;
mod calls;
mod core;
mod daemon;
mod failure;
mod hub;
mod journal;
mod peer;
mod phone;
mod thread;
mod ticket;
mod time;
mod vault;
mod wire;

/// What a machine says to a phone that the user shut out, as `ukai-daemon` has it.
pub const REVOKED: &str = "this node was revoked";

pub use self::{core::Core, thread::ThreadHandle, ticket::parse_ticket};

uniffi::setup_scaffolding!();
