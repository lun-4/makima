//! A text that the core and the screen both write: the revision, and taking a choice for what is
//! being typed. The form for a new thread has one, and so has every composer.
//!
//! A [`Written`](crate::Written) with an older revision is dropped. Only a change by the core makes a
//! new one.
