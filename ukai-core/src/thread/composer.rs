//! Where the user writes: text, pictures, choices for what is being typed, and earlier messages.
//!
//! ```text
//! Writing -- Send --> Writing (empty)
//!    ^  \-- Send while a picture is read --> Held -- all are read --> sent
//!    +------------- Unhold, a picture fails ---+
//! ```
//!
//! A message that comes back goes before what was written since, with its pictures. It works without
//! a link too, and outlives the thread that it is for.
