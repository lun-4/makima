//! What a tab does with its session, which decides what becomes of input.

use super::queue::REPLACEMENT_IN_PROGRESS;

pub(crate) const LOCK_LOST_ERR: &str = "session lock was lost; replacement is disabled";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum Phase {
    /// It is open, and what it had saved is not on screen yet, so the empty input box says nothing
    /// about its draft.
    Unshown,
    #[default]
    Live,
    /// The worker looks for what can be taken back, or takes it back. The draft comes with that.
    Rewinding,
    /// Another session is on its way into the tab. Prompts wait in the input box and move there.
    Replacing {
        /// A rewind that began before it is not over yet.
        rewinds: bool,
    },
    /// The worker stopped the session, which another process took or deleted. The client leaves.
    Ended,
    /// The worker is gone for good. Enter starts another one; the typed text stays.
    WorkerLost {
        /// Another one is on its way.
        restarts: bool,
    },
}

impl Phase {
    /// Why the session takes no prompt now, and no other session its place.
    pub(crate) fn refusal(self) -> Option<&'static str> {
        match self {
            Self::Replacing { .. } | Self::WorkerLost { restarts: true } => {
                Some(REPLACEMENT_IN_PROGRESS)
            }
            Self::Ended => Some(LOCK_LOST_ERR),
            Self::Unshown | Self::Live | Self::Rewinding | Self::WorkerLost { restarts: false } => {
                None
            }
        }
    }

    /// Nothing that this client writes is saved any more.
    pub(crate) fn is_over(self) -> bool {
        matches!(self, Self::Ended | Self::WorkerLost { .. })
    }

    /// Whether what is typed is the draft of the session.
    pub(super) fn has_draft(self) -> bool {
        matches!(self, Self::Live | Self::Replacing { rewinds: false })
    }

    pub(crate) fn is_rewinding(self) -> bool {
        matches!(self, Self::Rewinding | Self::Replacing { rewinds: true })
    }

    pub(crate) fn rewind(&mut self) {
        match self {
            Self::Live => *self = Self::Rewinding,
            Self::Replacing { rewinds } => *rewinds = true,
            Self::Unshown | Self::Rewinding | Self::Ended | Self::WorkerLost { .. } => {}
        }
    }

    pub(crate) fn end_rewind(&mut self) {
        match self {
            Self::Rewinding => *self = Self::Live,
            Self::Replacing { rewinds } => *rewinds = false,
            Self::Unshown | Self::Live | Self::Ended | Self::WorkerLost { .. } => {}
        }
    }

    pub(crate) fn replace(&mut self) {
        match self {
            Self::Unshown | Self::Live | Self::Rewinding => {
                *self = Self::Replacing {
                    rewinds: self.is_rewinding(),
                };
            }
            Self::WorkerLost { restarts } => *restarts = true,
            Self::Replacing { .. } | Self::Ended => {}
        }
    }

    /// The other session did not come, or went elsewhere.
    pub(crate) fn end_replacement(&mut self) {
        match self {
            Self::Replacing { rewinds: true } => *self = Self::Rewinding,
            Self::Replacing { rewinds: false } => *self = Self::Live,
            Self::WorkerLost { restarts } => *restarts = false,
            Self::Unshown | Self::Live | Self::Rewinding | Self::Ended => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::Phase::{self, Ended, Live, Replacing, Rewinding, WorkerLost};

    /// Its draft must not be written until the rewind is over, whatever else begins or fails.
    #[test]
    fn a_rewind_goes_on_under_a_replacement() {
        let mut phase = Live;
        phase.rewind();
        phase.replace();
        assert!(phase.is_rewinding() && !phase.has_draft());
        phase.end_replacement();
        assert_eq!(phase, Rewinding);
        phase.replace();
        phase.end_rewind();
        assert_eq!(phase, Replacing { rewinds: false });
        assert!(phase.has_draft());
        phase.end_replacement();
        assert_eq!(phase, Live);
    }

    /// What comes late for a session that is over does not bring it back.
    #[test_case(Ended)]
    #[test_case(WorkerLost { restarts: false })]
    fn nothing_brings_a_session_back(over: Phase) {
        let mut phase = over;
        phase.rewind();
        phase.end_rewind();
        phase.end_replacement();
        assert_eq!(phase, over);
        phase.replace();
        assert!(phase.is_over() && phase.refusal().is_some());
        phase.end_replacement();
        assert_eq!(phase, over);
    }
}
