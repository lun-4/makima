//! A pause point right before the atomic rename: a test parks the writer with
//! the complete temporary file prepared and observes readers around it.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

/// The hook is process-global; the tests using it are not. Keying it to one
/// path keeps an unrelated test's write from parking behind a release only
/// the arming test can hand out -- every other write walks straight past.
struct Armed {
    path: PathBuf,
    reached_tx: flume::Sender<()>,
    release_rx: flume::Receiver<()>,
    /// Held here and nowhere else. Waiters clone the receiver, so this
    /// sender going away is what releases them, and it releases all of
    /// them: a `send` per waiter would need to know how many there are.
    _release_tx: flume::Sender<()>,
}

static ARMED: AtomicBool = AtomicBool::new(false);
static STATE: Mutex<Option<Armed>> = Mutex::new(None);

/// Arm once for `path`: the writer signals `reached` when the temp file is
/// fully prepared, then blocks until released via [`disarm`]. Returns the
/// test's `reached` receiver.
pub fn arm(path: &Path) -> flume::Receiver<()> {
    let (reached_tx, reached_rx) = flume::unbounded();
    let (release_tx, release_rx) = flume::unbounded();
    *STATE.lock().expect("hook poisoned") = Some(Armed {
        path: path.to_owned(),
        reached_tx,
        release_rx,
        _release_tx: release_tx,
    });
    ARMED.store(true, Ordering::SeqCst);
    reached_rx
}

/// Send the writer past the boundary and disarm the hook.
pub fn disarm() {
    ARMED.store(false, Ordering::SeqCst);
    STATE.lock().expect("hook poisoned").take();
}

pub fn wait_at_replacement_boundary(path: &Path) {
    if !ARMED.load(Ordering::SeqCst) {
        return;
    }
    let (reached_tx, release_rx) = {
        let guard = STATE.lock().expect("hook poisoned");
        match &*guard {
            Some(armed) if armed.path == path => {
                (armed.reached_tx.clone(), armed.release_rx.clone())
            }
            _ => return,
        }
    };
    reached_tx.send(()).ok();
    let _ = release_rx.recv();
}
