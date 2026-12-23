//! Hybrid logical clock: wall time that never runs behind anything already seen.

use serde::{Deserialize, Serialize};

#[derive(
    Clone, Copy, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize,
)]
pub struct Stamp {
    pub wall_ms: u64,
    pub counter: u32,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Clock {
    last: Stamp,
}

impl Clock {
    pub fn observe(&mut self, stamp: Stamp) {
        self.last = self.last.max(stamp);
    }

    pub fn tick(&mut self, now_ms: u64) -> Stamp {
        self.last = if now_ms > self.last.wall_ms {
            Stamp {
                wall_ms: now_ms,
                counter: 0,
            }
        } else {
            match self.last.counter.checked_add(1) {
                Some(counter) => Stamp {
                    counter,
                    ..self.last
                },
                None => match self.last.wall_ms.checked_add(1) {
                    Some(wall_ms) => Stamp {
                        wall_ms,
                        counter: 0,
                    },
                    None => self.last,
                },
            }
        };
        self.last
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn time_never_runs_backwards_even_at_its_end() {
        let end = Stamp {
            wall_ms: u64::MAX,
            counter: u32::MAX,
        };
        let mut clock = Clock::default();
        let before_end = Stamp {
            wall_ms: u64::MAX - 1,
            counter: u32::MAX,
        };
        clock.observe(before_end);
        assert!(clock.tick(0) > before_end);
        clock.observe(end);
        assert_eq!(clock.tick(0), end);
    }
}
