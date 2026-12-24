use std::time::Duration;

use serde::{Deserialize, Serialize};

const PAUSES: [Duration; 5] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_millis(1000),
    Duration::from_millis(2000),
    Duration::from_millis(3000),
];

/// In milliseconds since 1970, as [`Clock`] tells it.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct Time(pub u64);

impl Time {
    pub(crate) fn after(self, pause: Duration) -> Self {
        let pause = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX);
        Self(self.0.saturating_add(pause))
    }
}

/// Makes one time that never goes back out of the two clocks that a shell has.
#[derive(Debug, Default)]
pub struct Clock {
    last: Time,
    steady_ms: u64,
}

impl Clock {
    /// `wall_ms` is since 1970 and may jump. `steady_ms` is since anything, and may stand still
    /// while the device sleeps.
    pub fn now(&mut self, wall_ms: u64, steady_ms: u64) -> Time {
        let passed = steady_ms.saturating_sub(self.steady_ms);
        self.steady_ms = steady_ms;
        self.last = self.last.after(Duration::from_millis(passed));
        self.last = self.last.max(Time(wall_ms));
        self.last
    }
}

/// The time between tries to connect. It gets longer until one worked.
#[derive(Default)]
pub(crate) struct Pauses {
    tries: usize,
}

impl Pauses {
    pub(crate) fn worked(&mut self) {
        self.tries = 0;
    }

    pub(crate) fn next(&mut self) -> Duration {
        let pause = PAUSES[self.tries.min(PAUSES.len() - 1)];
        self.tries += 1;
        pause
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case(1_100, 60, 1_100 ; "both_go_on")]
    #[test_case(9_000, 60, 9_000 ; "the_device_slept")]
    #[test_case(200, 60, 1_010 ; "somebody_set_the_clock_back")]
    fn time_never_goes_back(wall_ms: u64, steady_ms: u64, expected: u64) {
        let mut clock = Clock::default();
        assert_eq!(clock.now(1_000, 50), Time(1_000));
        assert_eq!(clock.now(wall_ms, steady_ms), Time(expected));
    }
}
