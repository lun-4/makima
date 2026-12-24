//! ukai on a phone, without its screens: the phone becomes one of the user's devices, stays
//! connected to one of the machines, and follows threads. The app sees the types in [`api`] and
//! nothing of the protocols.

#[cfg(target_os = "android")]
mod android;
pub mod api;
mod core;
mod thread;
mod ticket;

pub use self::{core::Core, thread::ThreadHandle, ticket::parse_ticket};

uniffi::setup_scaffolding!();
