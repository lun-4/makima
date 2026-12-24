//! What is known of tool calls besides the journal: headers, output, bodies and the buffers of calls
//! that run.
//!
//! In: tool events, buffer updates, and which calls somebody looks at. Out: which calls look
//! different, and [`ThreadPart::Body`](crate::view::ThreadPart::Body). A diff that does not fit asks
//! for a snapshot. A body is asked for once somebody looks, and again after a lost link.
