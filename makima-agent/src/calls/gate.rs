//! Counts the tool calls that an agent graph has under way, and stops new ones
//! once somebody found none.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use event_listener::{Event, EventListener};
use makima_domain::LockExt;

#[derive(Default)]
pub struct ToolGate {
    state: Mutex<GateState>,
    changed: Event,
}

#[derive(Default)]
struct GateState {
    next: u64,
    /// What each call under way is, for the user.
    calls: BTreeMap<u64, String>,
    held: bool,
}

/// A call under way: from before it starts until its result is where a restart
/// finds it. Clones are the same call.
#[derive(Clone)]
pub(crate) struct ToolPass {
    _call: Arc<Counted>,
}

struct Counted {
    gate: Arc<ToolGate>,
    id: u64,
}

/// No call starts until this is dropped. Those that would wait.
pub struct ToolHold(Arc<ToolGate>);

impl ToolGate {
    /// Waits while the gate is held. Cancel-safe.
    pub(crate) async fn pass(self: &Arc<Self>, what: String) -> ToolPass {
        loop {
            let changed = self.changed.listen();
            {
                let mut state = self.state.lock_unpoisoned();
                if !state.held {
                    let id = state.next;
                    state.next += 1;
                    state.calls.insert(id, what);
                    let gate = Arc::clone(self);
                    return ToolPass {
                        _call: Arc::new(Counted { gate, id }),
                    };
                }
            }
            changed.await;
        }
    }

    /// `None` while a call is under way, or somebody else holds the gate.
    pub fn try_hold(self: &Arc<Self>) -> Option<ToolHold> {
        let mut state = self.state.lock_unpoisoned();
        if state.held || !state.calls.is_empty() {
            return None;
        }
        state.held = true;
        Some(ToolHold(Arc::clone(self)))
    }

    /// The calls under way, in the order they started.
    pub fn under_way(&self) -> Vec<String> {
        let state = self.state.lock_unpoisoned();
        state.calls.values().cloned().collect()
    }

    /// Notified when a call ended or the gate was let go.
    pub fn changed(&self) -> EventListener {
        self.changed.listen()
    }

    fn change(&self, change: impl FnOnce(&mut GateState)) {
        change(&mut self.state.lock_unpoisoned());
        self.changed.notify(usize::MAX);
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.gate.change(|state| drop(state.calls.remove(&self.id)));
    }
}

impl Drop for ToolHold {
    fn drop(&mut self) {
        self.0.change(|state| state.held = false);
    }
}

#[cfg(test)]
mod tests {
    use futures_lite::future::{block_on, poll_once};

    use super::ToolGate;
    use std::sync::Arc;

    const CALL: &str = "bash: make";

    #[test]
    fn the_gate_is_held_only_between_calls() {
        let gate = Arc::<ToolGate>::default();
        let pass = block_on(gate.pass(CALL.to_owned()));
        let same = pass.clone();
        assert_eq!(gate.under_way(), [CALL]);
        drop(pass);
        assert!(gate.try_hold().is_none(), "the call goes on elsewhere");
        drop(same);
        let hold = gate.try_hold().unwrap();
        assert!(gate.try_hold().is_none(), "one at a time");
        block_on(async {
            let mut waiting = Box::pin(gate.pass(CALL.to_owned()));
            assert!(poll_once(&mut waiting).await.is_none());
            drop(hold);
            let _pass = waiting.await;
            assert!(gate.try_hold().is_none());
        });
        assert!(gate.try_hold().is_some());
    }
}
