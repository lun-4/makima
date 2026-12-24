//! Messages that the agent does not have yet: those on their way, and those in the worker's queue.
//!
//! ```text
//! sent --> Sending -- SESSION_ADMITTED, or SESSION_SYNC for a command --> gone from here
//!             +-- an error, link lost --> back to the composer, with the reason
//! queued -- edit, stop --> Removing -- removed --> back to the composer
//!                             +-- ran already --> a notice
//! ```
//!
//! `Stop` takes out what waits and then cancels the turn, without waiting for the answers: what stays
//! in the queue ends with it. What comes back keeps the order it waited in, whichever answer comes
//! first.
