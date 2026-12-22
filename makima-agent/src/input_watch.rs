//! Tells a session's readers which agents may take input differently now:
//! their turn status, held input, queue or place in the graph changed.
//!
//! The locks of the actors and of the graph mark it when a writer lets go of
//! them, so no writer can forget to.

use std::collections::HashSet;
use std::mem;
use std::ops::{Deref, DerefMut};
#[cfg(test)]
use std::sync::TryLockError;
use std::sync::{Arc, LockResult, Mutex, MutexGuard, PoisonError, Weak};

use makima_domain::LockExt;

use crate::AgentId;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct InputMarks {
    pub agents: HashSet<AgentId>,
    /// Agents came, went, woke or closed.
    pub graph: bool,
}

struct Marked {
    marks: Mutex<InputMarks>,
    wake: flume::Sender<()>,
}

/// One reader's marks since it last took them.
pub struct InputWatch {
    marked: Arc<Marked>,
    woken: flume::Receiver<()>,
}

impl InputWatch {
    /// `None` when nothing was marked since the last call.
    pub fn take(&self) -> Option<InputMarks> {
        self.woken.try_recv().ok()?;
        Some(mem::take(&mut *self.marked.marks.lock_unpoisoned()))
    }

    /// Cancel-safe.
    pub async fn next(&self) -> InputMarks {
        // The sender lives in `marked`.
        let _ = self.woken.recv_async().await;
        mem::take(&mut *self.marked.marks.lock_unpoisoned())
    }
}

#[derive(Default)]
pub(crate) struct InputWatchers(Mutex<Vec<Weak<Marked>>>);

impl InputWatchers {
    /// The new watch starts with everything marked.
    pub(crate) fn watch(&self) -> InputWatch {
        let (wake, woken) = flume::bounded(1);
        let marked = Arc::new(Marked {
            marks: Mutex::default(),
            wake,
        });
        self.0.lock_unpoisoned().push(Arc::downgrade(&marked));
        self.mark_graph();
        InputWatch { marked, woken }
    }

    pub(crate) fn mark_graph(&self) {
        self.mark(|marks| marks.graph = true);
    }

    fn mark(&self, mark: impl Fn(&mut InputMarks)) {
        self.0.lock_unpoisoned().retain(|watcher| {
            let Some(marked) = watcher.upgrade() else {
                return false;
            };
            mark(&mut marked.marks.lock_unpoisoned());
            let _ = marked.wake.try_send(());
            true
        });
    }
}

#[derive(Clone, Copy)]
enum Subject {
    Agent(AgentId),
    Graph,
}

/// A mutex whose writers mark {subject} when they let go of it.
pub(crate) struct WatchedMutex<T> {
    value: Mutex<T>,
    watchers: Option<Arc<InputWatchers>>,
    subject: Subject,
}

impl<T> WatchedMutex<T> {
    /// Without {watchers} nobody follows the agent.
    pub(crate) fn agent(value: T, agent: AgentId, watchers: Option<Arc<InputWatchers>>) -> Self {
        Self {
            value: Mutex::new(value),
            watchers,
            subject: Subject::Agent(agent),
        }
    }

    pub(crate) fn graph(value: T, watchers: Arc<InputWatchers>) -> Self {
        Self {
            value: Mutex::new(value),
            watchers: Some(watchers),
            subject: Subject::Graph,
        }
    }

    fn guard<'a>(&'a self, value: MutexGuard<'a, T>) -> WatchedGuard<'a, T> {
        WatchedGuard {
            value,
            written: false,
            mutex: self,
        }
    }

    pub(crate) fn lock(&self) -> LockResult<WatchedGuard<'_, T>> {
        match self.value.lock() {
            Ok(value) => Ok(self.guard(value)),
            Err(poisoned) => Err(PoisonError::new(self.guard(poisoned.into_inner()))),
        }
    }

    pub(crate) fn lock_unpoisoned(&self) -> WatchedGuard<'_, T> {
        self.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(crate) fn try_lock(&self) -> Result<WatchedGuard<'_, T>, TryLockError<()>> {
        match self.value.try_lock() {
            Ok(value) => Ok(self.guard(value)),
            Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
            Err(TryLockError::Poisoned(_)) => Err(TryLockError::Poisoned(PoisonError::new(()))),
        }
    }
}

pub(crate) struct WatchedGuard<'a, T> {
    value: MutexGuard<'a, T>,
    written: bool,
    mutex: &'a WatchedMutex<T>,
}

impl<T> Deref for WatchedGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> DerefMut for WatchedGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.written = true;
        &mut self.value
    }
}

impl<T> Drop for WatchedGuard<'_, T> {
    fn drop(&mut self) {
        let Some(watchers) = self.mutex.watchers.as_ref().filter(|_| self.written) else {
            return;
        };
        match self.mutex.subject {
            Subject::Agent(agent) => watchers.mark(|marks| {
                marks.agents.insert(agent);
            }),
            Subject::Graph => watchers.mark_graph(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_writers_mark_and_marks_are_taken_once() {
        let watchers = Arc::new(InputWatchers::default());
        let agent = AgentId::generate();
        let state = WatchedMutex::agent(0, agent, Some(Arc::clone(&watchers)));
        let watch = watchers.watch();
        assert!(watch.take().unwrap().graph, "a new watch looks at everyone");

        assert_eq!(*state.lock_unpoisoned(), 0);
        assert_eq!(watch.take(), None);

        for value in 1..3 {
            *state.lock_unpoisoned() = value;
        }
        let expected = InputMarks {
            agents: [agent].into(),
            graph: false,
        };
        assert_eq!(watch.take(), Some(expected));
        assert_eq!(watch.take(), None);
    }

    #[test]
    fn a_dropped_watch_is_forgotten() {
        let watchers = InputWatchers::default();
        drop(watchers.watch());
        watchers.mark_graph();
        assert!(watchers.0.lock_unpoisoned().is_empty());
    }
}
