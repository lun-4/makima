//! How this device meets a machine on the first stream of a link, and the directory that it carries
//! between machines that never met.
//!
//! ```text
//! say hello --> hear hello --> say welcome --> hear welcome --> say digest --> gossip until the end
//! ```
//!
//! `refused` instead of any answer ends it. With the reason `this node was revoked` that is for
//! good. Then every `digest` is answered with all entries, and `entries` are merged into
//! `Stored::device`: the newest entry of every author about everything stays. Machines check the
//! signatures, so this does not.
