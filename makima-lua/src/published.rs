//! A value the Lua thread replaces and others read without waiting for it.

use std::sync::Arc;

use arc_swap::{ArcSwap, Guard};
use event_listener::{Event, EventListener};

#[derive(Default)]
pub(crate) struct Published<T> {
    current: ArcSwap<T>,
    changed: Event,
}

impl<T> Published<T> {
    pub(crate) fn store(&self, value: T) {
        self.current.store(Arc::new(value));
        self.changed.notify(usize::MAX);
    }

    pub(crate) fn load(&self) -> Guard<Arc<T>> {
        self.current.load()
    }

    pub(crate) fn load_full(&self) -> Arc<T> {
        self.current.load_full()
    }

    /// Wakes on the next `store`. Listen before loading, so one between the
    /// two is not missed.
    pub(crate) fn changed(&self) -> EventListener {
        self.changed.listen()
    }
}
