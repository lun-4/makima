//! Hybrid logical clock: wall time that does not run behind what was already seen.

use serde::{Deserialize, Serialize};

/// The end of the year 9999. An entry from later than this is refused.
pub(crate) const LATEST_WALL_MS: u64 = 253_402_300_799_999;
/// A thousand years. A wrong clock is hardly ever further ahead, and the end is still far from here.
const REACH_MS: u64 = 31_557_600_000_000;

#[derive(
    Clone, Copy, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize,
)]
pub struct Stamp {
    pub wall_ms: u64,
    pub counter: u32,
}

impl Stamp {
    fn next(self) -> Self {
        match self.counter.checked_add(1) {
            Some(counter) => Self { counter, ..self },
            None => Self {
                wall_ms: self.wall_ms.saturating_add(1),
                counter: 0,
            },
        }
    }
}

/// The time by the clock of this machine.
#[derive(Clone, Copy)]
pub(crate) struct Now(u64);

impl Now {
    pub(crate) fn new(wall_ms: u64) -> Self {
        Self(wall_ms.min(LATEST_WALL_MS))
    }

    /// Whether to go on from a stamp of somebody else. Whoever follows one to the end of time can
    /// write nothing after it. The limit moves on with the time, so what one machine wrote just
    /// past it is soon in reach of the others.
    pub(crate) fn reaches(self, stamp: Stamp) -> bool {
        let limit = self.0.saturating_add(REACH_MS);
        stamp.wall_ms <= limit.min(LATEST_WALL_MS - 1)
    }

    /// Later than everything `seen`, and not before now.
    pub(crate) fn after(self, seen: impl Iterator<Item = Stamp>) -> Stamp {
        let now = Stamp {
            wall_ms: self.0,
            counter: 0,
        };
        seen.map(Stamp::next).fold(now, Stamp::max)
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const fn stamp(wall_ms: u64, counter: u32) -> Stamp {
        Stamp { wall_ms, counter }
    }

    #[test_case(5, &[], stamp(5, 0); "nothing seen")]
    #[test_case(5, &[stamp(4, 9)], stamp(5, 0); "time went on")]
    #[test_case(5, &[stamp(7, 1), stamp(6, 3)], stamp(7, 2); "behind what was seen")]
    #[test_case(5, &[stamp(7, u32::MAX)], stamp(8, 0); "the counter is full")]
    #[test_case(u64::MAX, &[], stamp(LATEST_WALL_MS, 0); "past the end")]
    fn a_stamp_is_later_than_what_was_seen(now: u64, seen: &[Stamp], expected: Stamp) {
        assert_eq!(Now::new(now).after(seen.iter().copied()), expected);
    }

    /// Or somebody could lead a machine to the last stamp, with nothing after it.
    #[test_case(0)]
    #[test_case(LATEST_WALL_MS)]
    #[test_case(u64::MAX)]
    fn nobody_is_followed_to_the_end(now: u64) {
        let now = Now::new(now);
        assert!(now.reaches(stamp(REACH_MS, u32::MAX)));
        assert!(!now.reaches(stamp(LATEST_WALL_MS, 0)));
    }
}
