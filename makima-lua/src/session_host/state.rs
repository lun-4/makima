//! What the worker remembers for its clients, in its own store.

use makima_config::project;
use makima_protocol::state::{StateGetParams, StateSetParams, StateValue};
use makima_storage::{StateDir, input_history, model, theme};

use super::{Refusal, SessionHost};

const NOT_DONE: &str = "the worker failed at what it keeps for its clients";

impl SessionHost {
    fn state(&self) -> Result<&StateDir, Refusal> {
        #[cfg(debug_assertions)]
        if let Some(state) = self.0.fixture_state.get() {
            return Ok(state);
        }
        Ok(&self.ctx()?.storage)
    }

    pub(crate) fn state_get(
        &self,
        params: StateGetParams,
    ) -> impl Future<Output = Result<StateValue, Refusal>> + Send + 'static + use<> {
        self.on_state(move |state| Ok(read(state, params)))
    }

    pub(crate) fn state_set(
        &self,
        params: StateSetParams,
    ) -> impl Future<Output = Result<(), Refusal>> + Send + 'static + use<> {
        self.on_state(move |state| write(state, params))
    }

    /// Queues {work} behind all that clients asked for before. It is done
    /// whether or not anybody waits for it.
    fn on_state<T, W>(
        &self,
        work: W,
    ) -> impl Future<Output = Result<T, Refusal>> + Send + 'static + use<T, W>
    where
        T: Send + 'static,
        W: FnOnce(&StateDir) -> Result<T, String> + Send + 'static,
    {
        let (reply, answer) = flume::bounded(1);
        let queued = self.state().cloned().map(|state| {
            self.0.state_work.queue(move || {
                let _ = reply.send(work(&state));
            });
        });
        async move {
            queued?;
            let done = answer.recv_async().await.map_err(|_| NOT_DONE)?;
            done.map_err(Refusal::from)
        }
    }

    /// Has a host that opens no sessions keep the state of its clients in
    /// {state}.
    #[cfg(debug_assertions)]
    pub fn keep_state_for_test(&self, state: StateDir) {
        let _ = self.0.fixture_state.set(state);
    }

    #[cfg(debug_assertions)]
    pub fn state_for_test(&self) -> StateDir {
        self.state()
            .expect("the host keeps the state of its clients")
            .clone()
    }
}

fn read(state: &StateDir, params: StateGetParams) -> StateValue {
    match params {
        StateGetParams::InputHistory { limit } => StateValue::InputHistory {
            entries: input_history::read(state, limit),
        },
        StateGetParams::RecentModels => StateValue::RecentModels {
            models: model::read_recents(state),
        },
    }
}

fn write(state: &StateDir, params: StateSetParams) -> Result<(), String> {
    match params {
        StateSetParams::PushInputHistory { entry, limit } => {
            input_history::store(state, &entry, limit).map_err(|error| error.to_string())
        }
        StateSetParams::PushRecentModel { model } => {
            model::push_recent(state, &model).map_err(|error| error.to_string())
        }
        StateSetParams::Theme { name } => {
            theme::persist_theme_name(state, &name).map_err(|error| error.to_string())
        }
        StateSetParams::Trust { folder, files } => project::grant_named(state, &folder, &files),
    }
}
