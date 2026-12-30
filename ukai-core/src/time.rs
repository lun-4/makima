use std::time::Duration;

const PAUSES: [Duration; 5] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_millis(1000),
    Duration::from_millis(2000),
    Duration::from_millis(3000),
];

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
