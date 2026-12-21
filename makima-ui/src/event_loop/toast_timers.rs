//! When toasts expire. The frontend owns their lifetime: a timer starts once
//! its toast is drawn, restarts on every update, and waits while the pointer
//! rests on the toast.

use std::collections::HashMap;
use std::time::Instant;

use makima_lua::ToastEntry;

enum Deadline {
    /// Starts on the next tick the toast is drawn and not hovered.
    Unarmed,
    At(Instant),
    /// Reported once; the toast closes when the host handles it.
    Fired,
}

struct Timer {
    epoch: u32,
    deadline: Deadline,
}

/// One timer per drawn toast, keyed by id and reset whenever its epoch moves.
#[derive(Default)]
pub(crate) struct ToastTimers {
    timers: HashMap<u32, Timer>,
}

impl ToastTimers {
    /// The `(id, epoch)` pairs among {shown} whose time ran out by {now}.
    /// The {hovered} toast never expires and gets its full timeout again
    /// when hover ends; a toast without a timeout never expires. Timers of
    /// toasts no longer shown are dropped, so they start over when shown.
    pub(crate) fn tick<'a>(
        &mut self,
        now: Instant,
        shown: impl Iterator<Item = &'a ToastEntry> + Clone,
        hovered: Option<u32>,
    ) -> Vec<(u32, u32)> {
        self.timers
            .retain(|id, _| shown.clone().any(|entry| entry.id == *id));
        let mut expired = Vec::new();
        for entry in shown {
            let timer = self.timers.entry(entry.id).or_insert(Timer {
                epoch: entry.epoch,
                deadline: Deadline::Unarmed,
            });
            if timer.epoch != entry.epoch {
                *timer = Timer {
                    epoch: entry.epoch,
                    deadline: Deadline::Unarmed,
                };
            }
            let Some(timeout) = entry.spec.timeout else {
                continue;
            };
            match timer.deadline {
                Deadline::Fired => {}
                _ if hovered == Some(entry.id) => timer.deadline = Deadline::Unarmed,
                Deadline::Unarmed => timer.deadline = Deadline::At(now + timeout),
                Deadline::At(deadline) if now >= deadline => {
                    timer.deadline = Deadline::Fired;
                    expired.push((entry.id, entry.epoch));
                }
                Deadline::At(_) => {}
            }
        }
        expired
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use makima_agent::SnapshotLine;
    use makima_lua::{NoticeLevel, ToastScope, ToastSpec};

    use super::*;

    const ID: u32 = 7;
    const TIMEOUT: Duration = Duration::from_secs(4);
    const STEP: Duration = Duration::from_millis(1);
    const BODY: &str = "saved";

    fn toast(epoch: u32, timeout: Option<Duration>) -> ToastEntry {
        ToastEntry {
            id: ID,
            epoch,
            spec: ToastSpec {
                level: NoticeLevel::Info,
                title: None,
                body: SnapshotLine::plain(BODY.into()),
                timeout,
                dismissible: true,
                scope: ToastScope::Global,
            },
        }
    }

    fn tick(timers: &mut ToastTimers, at: Instant, shown: &[ToastEntry]) -> Vec<(u32, u32)> {
        timers.tick(at, shown.iter(), None)
    }

    #[test]
    fn timers_expire_at_deadline() {
        let mut timers = ToastTimers::default();
        let start = Instant::now();
        let shown = [toast(0, Some(TIMEOUT))];
        assert!(tick(&mut timers, start, &shown).is_empty());
        assert!(tick(&mut timers, start + TIMEOUT - STEP, &shown).is_empty());
        assert_eq!(tick(&mut timers, start + TIMEOUT, &shown), [(ID, 0)]);
        assert!(tick(&mut timers, start + TIMEOUT + STEP, &shown).is_empty());
    }

    #[test]
    fn timers_rearm_on_same_timeout_update() {
        let mut timers = ToastTimers::default();
        let start = Instant::now();
        assert!(tick(&mut timers, start, &[toast(0, Some(TIMEOUT))]).is_empty());
        let updated_at = start + TIMEOUT / 2;
        let updated = [toast(1, Some(TIMEOUT))];
        assert!(tick(&mut timers, updated_at, &updated).is_empty());
        assert!(tick(&mut timers, start + TIMEOUT, &updated).is_empty());
        assert!(tick(&mut timers, updated_at + TIMEOUT - STEP, &updated).is_empty());
        assert_eq!(tick(&mut timers, updated_at + TIMEOUT, &updated), [(ID, 1)]);
    }

    #[test]
    fn timers_pause_while_hovered_and_restart_on_leave() {
        let mut timers = ToastTimers::default();
        let start = Instant::now();
        let shown = [toast(0, Some(TIMEOUT))];
        assert!(tick(&mut timers, start, &shown).is_empty());
        for late in [TIMEOUT, TIMEOUT * 3] {
            assert!(timers.tick(start + late, shown.iter(), Some(ID)).is_empty());
        }
        let left_at = start + TIMEOUT * 3 + STEP;
        assert!(tick(&mut timers, left_at, &shown).is_empty());
        assert!(tick(&mut timers, left_at + TIMEOUT - STEP, &shown).is_empty());
        assert_eq!(tick(&mut timers, left_at + TIMEOUT, &shown), [(ID, 0)]);
    }

    #[test]
    fn timers_ignore_sticky() {
        let mut timers = ToastTimers::default();
        let start = Instant::now();
        let shown = [toast(0, None)];
        for late in [Duration::ZERO, TIMEOUT, TIMEOUT * 1000] {
            assert!(tick(&mut timers, start + late, &shown).is_empty());
        }
    }

    #[test]
    fn timers_arm_on_first_visible() {
        let mut timers = ToastTimers::default();
        let start = Instant::now();
        let shown = [toast(0, Some(TIMEOUT))];
        assert!(tick(&mut timers, start, &[]).is_empty());
        let seen_at = start + TIMEOUT * 2;
        assert!(tick(&mut timers, seen_at, &shown).is_empty());
        assert!(tick(&mut timers, seen_at + TIMEOUT / 2, &[]).is_empty());
        let seen_again_at = seen_at + TIMEOUT;
        assert!(tick(&mut timers, seen_again_at, &shown).is_empty());
        assert!(tick(&mut timers, seen_again_at + TIMEOUT - STEP, &shown).is_empty());
        assert_eq!(
            tick(&mut timers, seen_again_at + TIMEOUT, &shown),
            [(ID, 0)]
        );
    }
}
