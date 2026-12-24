//! This device as a node, and the one link that everything uses until it breaks.
//!
//! ```text
//! Out -- Enroll --> Saving the key -- Saved --> Joining and dialing the first machine
//! Resting -- wanted --> Dialing -- greeted --> Up -- LinkLost, Awake without an answer --> Resting
//! ```
//!
//! - `Dialing` tries the machine that worked last. Each has a head start of 3 s, and then the next
//!   one is tried beside it. The first that [greets](crate::peer) wins, and all others are hung up.
//! - A link has 15 s to be up and greeted. `Awake` while dialing begins again, since a dial into a
//!   network that is gone only ends with its time.
//! - The key of an enrollment is in [`Stored::enrolling`](crate::stored::Stored) and
//!   [`Input::Saved`](crate::Input::Saved) before the first dial with it, and the same ticket goes
//!   with the same key again.
//! - The device is in `Stored::device` before any other message of the machine is handled.
//!
//! What comes of it is [`Known::way`](crate::known::Known::way), and this is the only part that
//! writes it. For a page that the daemon [served](crate::Start::is_served) it is there from the
//! beginning, and none of this happens.
