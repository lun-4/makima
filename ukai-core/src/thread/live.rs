//! What an agent does right now, and why its last turn came to nothing.
//!
//! In: session events, and from the journal that an answer has a record now. Out:
//! [`Live`](crate::view::Live) and [`Status`](crate::view::Status).
//!
//! - A retry voids the text, thoughts and calls of that try.
//! - After a lost link the text goes on behind a mark for what was missed.
//! - After a stop, events up to the fence of `SESSION_CANCELLED` count for nothing.
//! - Why a turn failed is also in the journal, in the `state` record with the change `turn`, for
//!   whoever was away.
