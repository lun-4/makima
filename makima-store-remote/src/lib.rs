//! The remote [`Store`](makima_storage::store::Store): a JSON-RPC protocol
//! over one WebSocket, the `storage serve` side that wraps a local
//! `SqliteStore`, and the `RemoteStore` client.

pub mod client;
pub mod protocol;
pub mod server;

pub use client::{ConnectError, RemoteStore};
pub use server::{Server, serve_blocking};

#[cfg(test)]
mod tests;
