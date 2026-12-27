//! What every client of ukai does, on the web and on a phone, without any I/O. A shell feeds
//! [`Core::handle`] with [`Input`]s and carries out the [`Effect`]s that come back. The same inputs
//! at the same times always give the same effects.
//!
//! What a shell has to keep to:
//!
//! - It carries out effects in the order they come, and gives what comes of them as later inputs,
//!   never from within. Of one stream every byte keeps its order. Between streams there is none.
//! - The core names links, streams and saves, and never uses a name twice. The shell names
//!   [questions](QuestionId).
//! - An effect on a link or stream that is gone does nothing. An input about one that the core gave
//!   up or never had does nothing either, so neither side has to wait for the other.
//! - With [`Input::LinkLost`] every stream of that link is gone. They are not closed one by one.
//! - The next chunk of a stream is read once the last one was handled. That is all the
//!   back-pressure there is towards the network.
//! - After [`Effect::Show`] nothing is shown until [`Input::Drawn`]. Changes gather meanwhile, so a
//!   slow screen gets fewer and larger ones.

mod action;
mod connection;
mod core;
mod daemon;
mod effect;
#[path = "../../makima-client/src/field.rs"]
mod field;
mod input;
mod known;
#[path = "../../makima-client/src/lines.rs"]
mod lines;
mod network;
mod new_thread;
mod out;
mod part;
mod peer;
mod questions;
#[cfg(any(test, feature = "test-support"))]
pub mod replay;
mod revocation;
mod stored;
#[path = "../../makima-client/src/session.rs"]
mod thread;
mod ticket;
mod time;
mod values;
pub mod view;
mod wire;

pub use self::{
    action::{
        Action, ComposeAction, DialogAction, NewThreadAction, PermissionChoice, RevokeAction,
        SourceAnswer, ThreadAction, Written,
    },
    core::Core,
    effect::{Effect, Via},
    input::{Input, SEED_BYTES, Screen, Start},
    ticket::{Ticket, TicketError},
    time::{Clock, Time},
    values::{Key, LinkId, QuestionId, Raw, SaveId, StreamId},
    view::View,
};
