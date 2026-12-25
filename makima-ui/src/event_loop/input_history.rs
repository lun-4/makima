//! Answers `makima.input_history`. The store is used off the loop, in line
//! behind the prompts still being saved, so a listing has them.

use std::sync::Arc;

use makima_agent::AgentRef;
use makima_storage::store::{HistoryEntry, Store, StoreError};

use crate::components::input::HISTORY_SAVES;

use super::{EventLoop, InternalEvent};

impl EventLoop<'_> {
    pub(super) fn list_prompts(
        &self,
        reply_tx: flume::Sender<Result<Arc<Vec<HistoryEntry>>, String>>,
    ) {
        let limit = self.ctx.input_history_size;
        self.queue_history_call(
            move |store| store.input_history(limit).map(Arc::new),
            move |listed| InternalEvent::PromptsListed { listed, reply_tx },
        );
    }

    /// Keeps the listing, so a recall needs no store and cannot lag behind
    /// what the user types next.
    pub(super) fn complete_prompt_list(
        &mut self,
        listed: Result<Arc<Vec<HistoryEntry>>, String>,
        reply_tx: flume::Sender<Result<Arc<Vec<HistoryEntry>>, String>>,
    ) {
        if let Ok(listed) = &listed {
            self.listed_prompts = Arc::clone(listed);
        }
        let _ = reply_tx.send(listed);
    }

    pub(super) fn recall_prompt(
        &mut self,
        target: Option<&AgentRef>,
        id: u64,
    ) -> Result<(), String> {
        let index = match target {
            Some(target) => self.target_runtime_index(target)?,
            None => self.focused,
        };
        let actions = self.sessions[index].app.recall_prompt(
            target.map(AgentRef::id),
            id,
            &self.listed_prompts,
        )?;
        self.dispatch(index, actions);
        Ok(())
    }

    pub(super) fn remove_prompt(&self, id: u64, reply_tx: flume::Sender<Result<bool, String>>) {
        self.queue_history_call(
            move |store| store.remove_input_history(id),
            move |removed| InternalEvent::PromptRemoved {
                id,
                removed,
                reply_tx,
            },
        );
    }

    pub(super) fn complete_prompt_removal(
        &mut self,
        id: u64,
        removed: Result<bool, String>,
        reply_tx: flume::Sender<Result<bool, String>>,
    ) {
        if removed.is_ok() {
            Arc::make_mut(&mut self.listed_prompts).retain(|prompt| prompt.id != id);
            for runtime in &mut self.sessions {
                runtime.app.input_box.forget(id);
            }
        }
        let _ = reply_tx.send(removed);
    }

    fn queue_history_call<T>(
        &self,
        call: impl FnOnce(&dyn Store) -> Result<T, StoreError> + Send + 'static,
        done: impl FnOnce(Result<T, String>) -> InternalEvent + Send + 'static,
    ) {
        let storage = self.ctx.storage.clone();
        let tx = self.internal_tx.clone();
        HISTORY_SAVES.queue(move || {
            let result = storage
                .store()
                .and_then(|store| call(&*store))
                .map_err(|error| error.to_string());
            let _ = tx.send(done(result));
        });
    }
}
