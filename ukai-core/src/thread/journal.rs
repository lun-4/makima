//! The conversation of every agent, put together from the records of the journal, and where a replay
//! goes on after a lost link. Worker and daemon send the same records, so a thread reads the same
//! with a worker and without one.
//!
//! In: a record. Out: which items are not as they were, and which agents said something, so that
//! their live text is over. Records are read tolerantly: one that is unknown is skipped, and the
//! rest of the chunk counts.
