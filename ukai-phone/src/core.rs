use std::sync::Arc;

use crate::{
    api::{
        CopyPlan, CoreError, CoreListener, Model, NewThread, Route, Started, Store, ThreadListener,
        Ticket,
    },
    thread::ThreadHandle,
};

fn unfinished<T>() -> Result<T, CoreError> {
    Err(CoreError::NotConnected)
}

/// One for the whole app.
#[derive(uniffi::Object)]
pub struct Core {}

#[uniffi::export]
impl Core {
    #[uniffi::constructor]
    #[must_use]
    pub fn new(_store: Arc<dyn Store>, _listener: Arc<dyn CoreListener>) -> Arc<Self> {
        Arc::new(Self {})
    }

    #[must_use]
    pub fn is_enrolled(&self) -> bool {
        false
    }

    /// Makes this phone one of the user's devices, called `name`. Then it is started as well.
    pub async fn enroll(&self, _ticket: Ticket, _name: String) -> Result<(), CoreError> {
        unfinished()
    }

    /// Connects, and stays connected until [`Self::stop`].
    pub fn start(&self) {}

    /// For an app that goes to the background. Open threads wait, and go on with the next start.
    pub fn stop(&self) {}

    /// The phone woke up or is on another network, so a link may only look alive.
    pub fn network_changed(&self) {}

    /// Deletes the key. The machines go on listing this phone until it is revoked there.
    pub fn forget(&self) {}

    /// Where a message would go. `machine` is one that the user chose.
    pub async fn route(
        &self,
        _text: String,
        _project: Option<String>,
        _machine: Option<String>,
    ) -> Result<Route, CoreError> {
        unfinished()
    }

    /// What it takes to have the project on `machine`. It can take a while.
    pub async fn copy_plan(
        &self,
        _project: String,
        _machine: String,
    ) -> Result<CopyPlan, CoreError> {
        unfinished()
    }

    /// `refresh` asks the providers again.
    pub async fn models(&self, _machine: String, _refresh: bool) -> Result<Vec<Model>, CoreError> {
        unfinished()
    }

    pub async fn start_thread(&self, _thread: NewThread) -> Result<Started, CoreError> {
        unfinished()
    }

    /// Ends its worker. The next message starts another one.
    pub async fn stop_thread(&self, _id: String) -> Result<(), CoreError> {
        unfinished()
    }

    /// Deletes it with everything that was said in it.
    pub async fn delete_thread(&self, _id: String) -> Result<(), CoreError> {
        unfinished()
    }

    /// Follows a thread until the handle is closed, over lost links too.
    #[must_use]
    pub fn open_thread(
        &self,
        _id: String,
        _listener: Arc<dyn ThreadListener>,
    ) -> Arc<ThreadHandle> {
        Arc::new(ThreadHandle {})
    }
}
