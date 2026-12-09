use std::collections::HashMap;
use std::hash::Hash;
use std::sync::Mutex;

use makima_domain::LockExt;

enum Hook {
    Pause {
        entered: flume::Sender<()>,
        release: flume::Receiver<()>,
    },
    Probe(Box<dyn FnOnce() + Send>),
}

/// Named points where production code lets a test pause or observe it. Each
/// armed hook fires once, at the next hit of its checkpoint; hooks armed on
/// the same checkpoint fire in arming order.
pub struct Checkpoints<K> {
    armed: Mutex<HashMap<K, Vec<Hook>>>,
}

impl<K> Default for Checkpoints<K> {
    fn default() -> Self {
        Self {
            armed: Mutex::new(HashMap::new()),
        }
    }
}

impl<K: Eq + Hash> Checkpoints<K> {
    /// Returns (entered, release): the hit signals `entered`, then blocks
    /// until `release` sends or drops.
    pub fn pause(&self, at: K) -> (flume::Receiver<()>, flume::Sender<()>) {
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        self.pause_with(at, entered_tx, release_rx);
        (entered_rx, release_tx)
    }

    pub fn pause_with(&self, at: K, entered: flume::Sender<()>, release: flume::Receiver<()>) {
        self.arm(at, Hook::Pause { entered, release });
    }

    /// Runs {probe} on the next hit, in the hitting thread.
    pub fn probe(&self, at: K, probe: impl FnOnce() + Send + 'static) {
        self.arm(at, Hook::Probe(Box::new(probe)));
    }

    /// Signals the returned receiver on the next hit without pausing it.
    pub fn signal(&self, at: K) -> flume::Receiver<()> {
        let (sender, receiver) = flume::bounded(1);
        self.probe(at, move || {
            let _ = sender.send(());
        });
        receiver
    }

    pub fn hit(&self, at: K) {
        for hook in self.take(&at) {
            match hook {
                Hook::Pause { entered, release } => {
                    let _ = entered.send(());
                    let _ = release.recv();
                }
                Hook::Probe(probe) => probe(),
            }
        }
    }

    pub async fn hit_async(&self, at: K) {
        for hook in self.take(&at) {
            match hook {
                Hook::Pause { entered, release } => {
                    let _ = entered.send_async(()).await;
                    let _ = release.recv_async().await;
                }
                Hook::Probe(probe) => probe(),
            }
        }
    }

    fn arm(&self, at: K, hook: Hook) {
        self.armed
            .lock_unpoisoned()
            .entry(at)
            .or_default()
            .push(hook);
    }

    fn take(&self, at: &K) -> Vec<Hook> {
        self.armed.lock_unpoisoned().remove(at).unwrap_or_default()
    }
}
