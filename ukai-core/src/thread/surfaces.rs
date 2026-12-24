//! What plugins show: windows, pickers, toasts, bars, hints, keymaps, the editor, and what they want
//! of the screen around a thread. Each is a [`Surface`](crate::view::Surface) with a name of its
//! own, and what the user does with it comes as
//! [`ThreadAction::Surface`](crate::ThreadAction::Surface).
//!
//! What only passes through stays [`Raw`](crate::Raw). For a screen that is not
//! [rich](crate::Screen::is_rich), requests are refused and the rest is dropped.
