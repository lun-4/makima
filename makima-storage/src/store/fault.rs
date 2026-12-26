//! A test [`Store`] that delegates to a real one and fails reads or writes on
//! demand, for callers that must handle a busy, unreachable or broken store.

use std::sync::{Arc, Mutex};

use event_listener::{Event, EventListener};
use makima_domain::LockExt;

use super::{Store, StoreError, StoreStatus};

pub struct FaultStore {
    inner: Arc<dyn Store>,
    reads: Mutex<Option<StoreError>>,
    writes: Mutex<Option<StoreError>>,
    status: Mutex<Option<StoreStatus>>,
    refusal: Mutex<Option<String>>,
    status_changed: Event,
}

impl FaultStore {
    pub fn new(inner: Arc<dyn Store>) -> Self {
        Self {
            inner,
            reads: Mutex::default(),
            writes: Mutex::default(),
            status: Mutex::default(),
            refusal: Mutex::default(),
            status_changed: Event::new(),
        }
    }

    /// Reports `status` and notifies subscribers; `None` reports the inner
    /// store's status again. Only these changes notify.
    pub fn set_status(&self, status: Option<StoreStatus>) {
        *self.status.lock_unpoisoned() = status;
        self.status_changed.notify(usize::MAX);
    }

    /// Reports `refusal` and notifies subscribers.
    pub fn set_refusal(&self, refusal: Option<String>) {
        *self.refusal.lock_unpoisoned() = refusal;
        self.status_changed.notify(usize::MAX);
    }

    /// Every later read fails with `error`; `None` heals them.
    pub fn fail_reads(&self, error: Option<StoreError>) {
        *self.reads.lock_unpoisoned() = error;
    }

    /// Every later write fails with `error`; `None` heals them.
    pub fn fail_writes(&self, error: Option<StoreError>) {
        *self.writes.lock_unpoisoned() = error;
    }

    fn read(&self) -> Result<&dyn Store, StoreError> {
        match self.reads.lock_unpoisoned().clone() {
            Some(error) => Err(error),
            None => Ok(self.inner.as_ref()),
        }
    }

    fn write(&self) -> Result<&dyn Store, StoreError> {
        match self.writes.lock_unpoisoned().clone() {
            Some(error) => Err(error),
            None => Ok(self.inner.as_ref()),
        }
    }
}

macro_rules! unless_failing {
    ($($kind:ident $name:ident($($arg:ident: $ty:ty),*) -> $ok:ty;)*) => {
        $(fn $name(&self, $($arg: $ty),*) -> Result<$ok, StoreError> {
            self.$kind()?.$name($($arg),*)
        })*
    };
}

impl Store for FaultStore {
    crate::store_methods!(unless_failing);

    fn status(&self) -> StoreStatus {
        self.status
            .lock_unpoisoned()
            .unwrap_or_else(|| self.inner.status())
    }

    fn refusal(&self) -> Option<String> {
        self.refusal.lock_unpoisoned().clone()
    }

    fn subscribe_status(&self) -> EventListener {
        self.status_changed.listen()
    }
}
