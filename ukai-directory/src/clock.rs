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
                None => Stamp {
                    wall_ms: self.last.wall_ms.saturating_add(1),
                    counter: 0,
                },
            }
        };
        self.last
    }
}
