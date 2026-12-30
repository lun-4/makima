//! Gives a session up, so that another process can open it: `/rc` has the
//! daemon do that. Nothing is given that still runs, and nothing that is not
//! saved.

use std::time::Duration;

use futures::future::BoxFuture;
use futures_lite::future::or;
use makima_agent::AgentManagerHandle;
use makima_domain::LockExt;
use makima_protocol::session::{GiveParams, Given};

use super::shutdown::has_unsaved;
use super::{NOT_LIVE_ERR, Refusal, SessionHost};

pub const DAEMONS_ALREADY: &str = "the ukai daemon runs this session already";
const NOT_SAVED: &str = "it could not be saved";
#[cfg(not(test))]
const SAVE_LIMIT: Duration = Duration::from_secs(10);
#[cfg(test)]
const SAVE_LIMIT: Duration = Duration::from_millis(200);

fn waiting(manager: &AgentManagerHandle, waiting_for: Vec<String>) -> Given {
    Given {
        is_given: false,
        waiting_for,
        jobs: manager.background_calls().len(),
    }
}

impl SessionHost {
    /// Looks once {settled} tells that everything its client sent was done.
    pub(crate) fn give(
        &self,
        params: GiveParams,
        settled: impl Future<Output = ()> + Send + 'static,
    ) -> BoxFuture<'static, Result<Given, Refusal>> {
        let host = self.clone();
        Box::pin(async move {
            settled.await;
            host.give_settled(params).await
        })
    }

    async fn give_settled(&self, params: GiveParams) -> Result<Given, Refusal> {
        let GiveParams {
            session_id,
            stops_jobs,
            now,
        } = params;
        if self.is_daemons() {
            return Err(DAEMONS_ALREADY.into());
        }
        let (manager, writer) = {
            let runtimes = self.0.runtimes.lock_unpoisoned();
            let runtime = runtimes
                .get(&session_id)
                .filter(|runtime| !runtime.has_ended())
                .ok_or(NOT_LIVE_ERR)?;
            (runtime.session.manager.clone(), runtime.checkpoint.clone())
        };
        if stops_jobs {
            manager.stop_background_calls();
        }
        let running = manager.unfinished();
        if !now || !running.is_empty() {
            return Ok(waiting(&manager, running));
        }
        let tools = match manager.hold_tools() {
            Ok(tools) => tools,
            Err(running) => return Ok(waiting(&manager, running)),
        };
        // Whoever opens it does so from the store, also one without a message.
        manager.journal().save_held();
        let saved = async { writer.settle().await.map_err(|error| error.to_string()) };
        let late = async {
            smol::Timer::after(SAVE_LIMIT).await;
            Err(NOT_SAVED.to_owned())
        };
        or(saved, late).await?;
        // A turn may have begun meanwhile.
        let running = manager.unfinished();
        if !running.is_empty() {
            return Ok(waiting(&manager, running));
        }
        let runtime = self.take(session_id).ok_or(NOT_LIVE_ERR)?;
        let left = writer.clone();
        let closing = self.retire_in_background(Some(writer), async move {
            runtime.park().await;
            drop(tools);
            match has_unsaved(&left) {
                true => Err(NOT_SAVED.to_owned()),
                false => Ok(()),
            }
        });
        closing.await?;
        self.rest_servers().await;
        Ok(Given {
            is_given: true,
            ..Given::default()
        })
    }

    /// Some servers can only run once, and the next owner of the session starts its own.
    async fn rest_servers(&self) {
        let ctx = self.0.ctx.as_ref();
        let resting = ctx.and_then(|ctx| ctx.mcp_handle.as_ref()).and_then(|mcp| {
            // A session that is published after this has them begin again.
            let runtimes = self.0.runtimes.lock_unpoisoned();
            runtimes.is_empty().then(|| mcp.rest())
        });
        if let Some(resting) = resting {
            resting.await;
        }
    }
}
