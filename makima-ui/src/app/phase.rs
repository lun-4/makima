//! What a tab does with its session, which decides what becomes of input.

use super::queue::REPLACEMENT_IN_PROGRESS;

pub(crate) const GIVING_IN_PROGRESS: &str = "This session is on its way to the ukai daemon, which has not opened it yet. Your prompt is kept, and exit leaves";
pub(crate) const LOCK_LOST_ERR: &str = "session lock was lost; replacement is disabled";
pub(crate) const WAITS_FOR_NEW: &str = "This tab waits for /new, which may open another session, and keeps your prompt for it. Press esc twice to send it here";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Rewind {
    /// The worker looks for what can be taken back. Nothing changes yet.
    Looks,
    /// The worker takes it back, and puts a draft of its own into the session with that.
    Commits,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum Phase {
    #[default]
    Live,
    Rewinding(Rewind),
    /// Another session is on its way into the tab. Prompts wait in the input box and move there.
    Replacing {
        /// One that began before it and is not over yet.
        rewinds: Option<Rewind>,
    },
    /// The session closes, for the daemon to open it. What is typed waits in the input box: a draft
    /// would go into a session that nobody saves any more.
    Giving,
    /// The worker stopped the session, which another process took or deleted. The client leaves.
    Ended,
    /// The worker is gone for good. Enter starts another one; the typed text stays.
    WorkerLost {
        /// Another one is on its way.
        restarts: bool,
    },
}

/// A command that ends the session, as `/new`. Until it is over the session takes nothing, as what the user
/// sends behind it is for the next one.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum Reset {
    #[default]
    None,
    /// The user sent it.
    Sent,
    /// The worker has it, under this number.
    Runs(u64),
}

impl Phase {
    /// Why the session takes no prompt now, and no other session its place.
    pub(crate) fn refusal(self) -> Option<&'static str> {
        match self {
            Self::Replacing { .. } | Self::WorkerLost { restarts: true } => {
                Some(REPLACEMENT_IN_PROGRESS)
            }
            Self::Giving => Some(GIVING_IN_PROGRESS),
            Self::Ended => Some(LOCK_LOST_ERR),
            Self::Live | Self::Rewinding(_) | Self::WorkerLost { restarts: false } => None,
        }
    }

    /// Nothing that this client writes is saved any more.
    pub(crate) fn is_over(self) -> bool {
        matches!(self, Self::Ended | Self::WorkerLost { .. })
    }

    fn rewinds(self) -> Option<Rewind> {
        match self {
            Self::Rewinding(rewind) => Some(rewind),
            Self::Replacing { rewinds } => rewinds,
            Self::Live | Self::Giving | Self::Ended | Self::WorkerLost { .. } => None,
        }
    }

    /// Whether what is typed is the draft of the session.
    pub(super) fn has_draft(self) -> bool {
        !self.is_over() && self != Self::Giving && self.rewinds() != Some(Rewind::Commits)
    }

    pub(crate) fn is_rewinding(self) -> bool {
        self.rewinds().is_some()
    }

    pub(crate) fn rewind(&mut self, stage: Rewind) {
        match self {
            Self::Live | Self::Rewinding(_) => *self = Self::Rewinding(stage),
            Self::Replacing { rewinds } => *rewinds = Some(stage),
            Self::Giving | Self::Ended | Self::WorkerLost { .. } => {}
        }
    }

    pub(crate) fn end_rewind(&mut self) {
        match self {
            Self::Rewinding(_) => *self = Self::Live,
            Self::Replacing { rewinds } => *rewinds = None,
            Self::Live | Self::Giving | Self::Ended | Self::WorkerLost { .. } => {}
        }
    }

    pub(crate) fn replace(&mut self) {
        match self {
            Self::Live | Self::Rewinding(_) => {
                *self = Self::Replacing {
                    rewinds: self.rewinds(),
                };
            }
            Self::WorkerLost { restarts } => *restarts = true,
            Self::Replacing { .. } | Self::Giving | Self::Ended => {}
        }
    }

    /// Of a session in which nothing runs.
    pub(crate) fn give(&mut self) {
        if *self == Self::Live {
            *self = Self::Giving;
        }
    }

    /// The other session did not come, or went elsewhere.
    pub(crate) fn end_replacement(&mut self) {
        match self {
            Self::Replacing { rewinds } => *self = rewinds.map_or(Self::Live, Self::Rewinding),
            Self::Giving => *self = Self::Live,
            Self::WorkerLost { restarts } => *restarts = false,
            Self::Live | Self::Rewinding(_) | Self::Ended => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::Phase::{self, Ended, Live, Replacing, Rewinding, WorkerLost};
    use super::Rewind::Commits;

    /// Its draft must not be written until the rewind is over, whatever else begins or fails.
    #[test]
    fn a_rewind_goes_on_under_a_replacement() {
        let mut phase = Live;
        phase.rewind(Commits);
        phase.replace();
        assert!(phase.is_rewinding() && !phase.has_draft());
        phase.end_replacement();
        assert_eq!(phase, Rewinding(Commits));
        phase.replace();
        phase.end_rewind();
        assert_eq!(phase, Replacing { rewinds: None });
        assert!(phase.has_draft());
        phase.end_replacement();
        assert_eq!(phase, Live);
    }

    /// What comes late for a session that is over does not bring it back.
    #[test_case(Ended)]
    #[test_case(WorkerLost { restarts: false })]
    fn nothing_brings_a_session_back(over: Phase) {
        let mut phase = over;
        phase.rewind(Commits);
        phase.end_rewind();
        phase.end_replacement();
        assert_eq!(phase, over);
        phase.replace();
        assert!(phase.is_over() && phase.refusal().is_some());
        phase.end_replacement();
        assert_eq!(phase, over);
    }
}
