use std::{
    future::Future,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_lite::FutureExt;
use smol::Timer;

const PAUSES_MS: [u64; 5] = [250, 500, 1000, 2000, 3000];

pub(crate) fn now_ms() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_millis() as u64)
}

/// `None` when it took longer.
pub(crate) async fn within<T>(limit: Duration, work: impl Future<Output = T>) -> Option<T> {
    async { Some(work.await) }
        .or(async {
            Timer::after(limit).await;
            None
        })
        .await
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
        let pause = PAUSES_MS[self.tries.min(PAUSES_MS.len() - 1)];
        self.tries += 1;
        Duration::from_millis(pause)
    }
}
