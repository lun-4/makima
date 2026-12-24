//! The remote [`Store`](makima_storage::store::Store): a JSON-RPC protocol
//! over one WebSocket, the `storage serve` side that wraps a local
//! `SqliteStore`, the `RemoteStore` client, and the discovery file that
//! points makimas sharing a state dir at the server.

pub mod announce;
pub mod client;
pub mod discovery;
pub mod protocol;
pub mod server;

pub use client::{ConnectError, Endpoint, Rediscover, RemoteStore};
pub use server::{Server, serve_blocking};

#[cfg(test)]
mod tests;
