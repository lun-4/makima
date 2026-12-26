//! Whether something of the user decides what is allowed, which outlives the daemon in `ukai.db`.

/// Known for the time when `ukai.luau` cannot be found: whoever named a spawner in it must not get
/// the one that came with makima instead, without a word.
#[derive(Debug)]
pub(super) struct Guards {
    /// What the files said last.
    named: bool,
    /// What is on the disk, if anybody knows.
    recorded: Option<bool>,
}

impl Guards {
    /// Rather no worker than one without its sandbox, so what cannot be read counts as a yes.
    pub(super) fn new(recorded: Option<bool>) -> Self {
        Self {
            named: recorded.unwrap_or(true),
            recorded,
        }
    }

    /// Only what is recorded can be relied on to be known after the next start. Until then this
    /// asks for more than it has to, at worst.
    pub(super) fn hold(&self) -> bool {
        self.named || self.recorded != Some(false)
    }

    pub(super) fn set(&mut self, named: bool) {
        self.named = named;
    }

    /// Records what the files said unless that is done. Try again after an error, which is only
    /// returned when it is news.
    pub(super) fn record<E>(&mut self, store: impl FnOnce(bool) -> Result<(), E>) -> Option<E> {
        if self.recorded == Some(self.named) {
            return None;
        }
        match store(self.named) {
            Ok(()) => {
                self.recorded = Some(self.named);
                None
            }
            // It may be on the disk or not.
            Err(error) => self.recorded.take().map(|_| error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Guards;

    const FULL: &str = "the disk is full";

    #[test]
    fn what_was_not_recorded_is_tried_again_and_holds_meanwhile() {
        let mut disk = false;
        let mut guards = Guards::new(Some(disk));
        assert!(!guards.hold());
        guards.set(true);
        assert_eq!(guards.record(|_| Err(FULL)), Some(FULL));
        assert_eq!(guards.record(|_| Err(FULL)), None, "said once");
        assert!(guards.hold());
        let mut store = |named| {
            disk = named;
            Ok::<_, &str>(())
        };
        guards.record(&mut store);
        // Nothing is left to do.
        guards.record(|_| -> Result<(), &str> { panic!("recorded already") });
        assert!(disk && guards.hold());
    }

    #[test]
    fn a_yes_holds_until_the_no_is_recorded() {
        for before in [Some(true), None] {
            let mut guards = Guards::new(before);
            assert!(guards.hold());
            guards.set(false);
            guards.record(|_| Err(FULL));
            assert!(guards.hold());
            guards.record(|_| Ok::<_, &str>(()));
            assert!(!guards.hold());
        }
    }
}
