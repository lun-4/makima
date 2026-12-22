//! The worker protocol's wire types: JSON-RPC 2.0 messages, one per line,
//! that a worker and its clients exchange next to the standard ACP methods.
//! They mirror makima's internal types and never import them.

pub mod acp;
pub mod aside;
pub mod ask;
pub mod buffer;
pub mod command;
pub mod config;
pub mod event;
pub mod files;
pub mod frontend;
pub mod hello;
pub mod input;
pub mod key;
pub mod launch;
pub mod login;
pub mod mcp;
pub mod method;
pub mod mode;
pub mod model;
pub mod plan;
pub mod queue;
pub mod reference;
pub mod rewind;
pub mod rpc;
pub mod session;
pub mod splash;
pub mod state;
pub mod status;
pub mod subscribe;
pub mod tool;
pub mod ui;
pub mod view;
pub mod window;
