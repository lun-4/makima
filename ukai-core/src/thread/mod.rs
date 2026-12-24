//! A thread that is open. This file has the link to its worker, and the files beside it have one
//! state machine each, with no stream of their own.
//!
//! ```text
//! Unreachable --> Opening --> Subscribing --> Ready -- Closed, LinkLost, UNSUBSCRIBED --> Resting
//!      |                         ^                                                          |
//!      |                         +------------------- its pause is over --------------------+
//!      +-- the folder is gone --> Reading --> ReadOnly
//! ```
//!
//! - Every line goes to the files in the order it came: what a worker sends before an answer counts
//!   before it.
//! - During a replay nothing is shown. What was there before stays on screen until `Ready`.
//! - With the stream, everything that was asked is void. A message without a confirmation goes back
//!   into the field, and a notice says that it may have arrived. [Asks](asks) stay.
//! - `Leave` ends it once no message waits for its confirmation. The draft stays in the core.

mod asks;
mod buffer;
mod calls;
mod commands;
mod composer;
mod items;
mod journal;
mod live;
mod queue;
mod setup;
mod surfaces;
mod transcript;
mod writers;

#[cfg(test)]
#[path = "../../tests/thread/journals.rs"]
mod journals;
#[cfg(test)]
#[path = "../../tests/thread/played.rs"]
mod played;
