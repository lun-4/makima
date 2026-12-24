//! The form for a new thread.
//!
//! ```text
//! Closed -- Open --> Writing -- Start --> Routing --> Starting --> Go to the thread
//!                       ^                                |
//!                       |                                v
//!                       +---- No ---------------- Asking (copy, or which source) -- yes --> Starting
//! ```
//!
//! - Every choice asks the daemon where a message would go (`RouteMessage`). Only the answer to the
//!   newest question counts.
//! - A whole mention in the text (`ukai_protocol::mentions`) is routed at once and leaves the text.
//! - What a copy takes is asked once for each project. Another machine has other models.
//! - `CONFIRM_CODE` and `PRIMARY_OFFLINE_CODE` become a
//!   [`StartQuestion`](crate::view::StartQuestion), or a reason if there is no copy to choose. The
//!   answer starts exactly what was asked about.
//! - A thread that was just started may not be in the list yet: who follows it waits 2 s for that.
