//! The rows of the list of agents and of calls in the background, for `App` and for the threads of
//! ukai-tui alike. Whoever fills it decides their order.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use makima_providers::format_tokens;

use super::list_picker::{ClockSample, PickerItem};

pub const TITLE: &str = " Tasks ";
/// In place of the size of its context.
pub const FAILED: &str = "failed";
const DONE_DETAIL: &str = "✓ ";
const SNIPPET_CHARS: usize = 64;

/// One of them. {of} is how whoever opened the list finds it again.
#[derive(Clone)]
pub struct TaskEntry<T> {
    pub name: String,
    /// Missing for the main agent.
    pub finished: Option<bool>,
    pub depth: usize,
    /// The beginning of what was said there last, shown dimly.
    pub snippet: String,
    pub context: String,
    pub started_at: Option<SystemTime>,
    pub of: T,
}

impl<T> PickerItem for TaskEntry<T> {
    fn label(&self) -> &str {
        &self.name
    }
    fn depth(&self) -> usize {
        self.depth
    }
    fn detail(&self) -> Option<&str> {
        matches!(self.finished, Some(true)).then_some(DONE_DETAIL)
    }
    fn suffix(&self) -> Option<&str> {
        (!self.snippet.is_empty()).then_some(self.snippet.as_str())
    }
    fn is_spinning(&self) -> bool {
        matches!(self.finished, Some(false))
    }
    fn context_str(&self) -> Option<&str> {
        (!self.context.is_empty()).then_some(self.context.as_str())
    }
    fn age(&self, now: &ClockSample) -> Option<Duration> {
        let started = self.started_at?.duration_since(UNIX_EPOCH).ok()?;
        Some(now.unix.saturating_sub(started))
    }
    fn is_finished(&self) -> bool {
        matches!(self.finished, Some(true))
    }
}

/// {text} on one line, cut to `SNIPPET_CHARS`. Each word takes at least one of
/// them, so a long reply is not read past that many words.
pub fn truncate_snippet(text: &str) -> String {
    let words: Vec<&str> = text.split_whitespace().take(SNIPPET_CHARS).collect();
    let line = words.join(" ");
    let mut chars = line.chars();
    let truncated: String = chars.by_ref().take(SNIPPET_CHARS).collect();
    if chars.next().is_some() {
        format!("{truncated}…")
    } else {
        truncated
    }
}

/// {tokens} is the size of the context of an agent.
pub fn context(tokens: u32) -> String {
    match tokens {
        0 => String::new(),
        tokens => format_tokens(tokens),
    }
}

/// What to say of the call {id}, which {has_failed} once it is over.
pub fn background_status(id: &str, has_failed: Option<bool>) -> String {
    let status = match has_failed {
        None => "running",
        Some(true) => FAILED,
        Some(false) => "finished",
    };
    format!("Background task {id}: {status}")
}
