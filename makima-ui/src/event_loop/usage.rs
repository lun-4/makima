use std::sync::Arc;
use std::sync::atomic::Ordering;

use makima_lua::{
    ProviderUsageAck, ProviderUsageInvalidation, ProviderUsageLimit, ProviderUsageReply,
    ProviderUsageSnapshot, ProviderUsageWindow,
};
use makima_providers::provider::Provider;

use crate::agent::ProviderChange;
use crate::provider_usage::{
    ProviderIdentity, ProviderUsageFetch, ProviderUsageFetchResult, ProviderUsageInput,
    ProviderUsageOutput, ProviderUsageResolution,
};

use super::{
    EventLoop, InternalEvent, PROVIDER_USAGE_CHANGED_ERR, PROVIDER_USAGE_SHUTDOWN_ERR,
    UNKNOWN_PROVIDER,
};

pub(super) fn provider_usage_limit(limit: makima_providers::UsageLimit) -> ProviderUsageLimit {
    ProviderUsageLimit {
        window: match limit.kind {
            makima_providers::UsageWindow::Hours(value) => ProviderUsageWindow::Hours { value },
            makima_providers::UsageWindow::Days(value) => ProviderUsageWindow::Days { value },
            makima_providers::UsageWindow::Monthly => ProviderUsageWindow::Monthly,
            makima_providers::UsageWindow::Weekly { model } => {
                ProviderUsageWindow::Weekly { model }
            }
            makima_providers::UsageWindow::Credits => ProviderUsageWindow::Credits,
            makima_providers::UsageWindow::Subscription => ProviderUsageWindow::Subscription,
            makima_providers::UsageWindow::Other(label) => ProviderUsageWindow::Other { label },
        },
        percentage: limit.percentage,
        reset_at_ms: limit.reset_at,
        detail: limit.detail,
        ui_shortname_hint: limit.ui_shortname_hint,
    }
}

impl EventLoop<'_> {
    pub(super) fn handle_provider_change(&mut self, _change: ProviderChange) {
        self.ctx.model_capabilities.clear();
        let provider = self.focused_model_slot().load().provider.identity();
        for runtime in &self.sessions {
            runtime
                .app
                .suppress_status_content
                .store(true, Ordering::Release);
        }
        let outputs = self
            .provider_usage
            .handle(ProviderUsageInput::Transition { provider });
        self.handle_provider_usage_outputs(outputs);
        self.next_status_invalidation = self.next_status_invalidation.wrapping_add(1);
        let invalidation = ProviderUsageInvalidation(self.next_status_invalidation);
        self.pending_status_invalidation = Some(invalidation);
        if !self
            .ctx
            .lua_event_handle
            .provider_usage_changed(self.provider_usage_loading_snapshot(), Some(invalidation))
        {
            self.pending_status_invalidation = None;
            for runtime in &self.sessions {
                runtime
                    .app
                    .suppress_status_content
                    .store(false, Ordering::Release);
            }
        }
        let current = self.focused_model_slot().load();
        self.ctx.lua_event_handle.fire_autocmd(
            "ProviderChanged",
            serde_json::json!({
                "provider_id": format!("{}:{}:{}", current.model.provider, provider.instance.0, provider.auth.0),
                "provider": self.provider_display_name(&current.model.provider),
                "model": current.model.id,
            }),
        );
    }

    pub(super) fn handle_provider_usage_ack(&mut self, ack: ProviderUsageAck) {
        if self.pending_status_invalidation != Some(ack.invalidation) {
            return;
        }
        let generations = self
            .sessions
            .iter_mut()
            .map(|runtime| {
                let (generation, d) = runtime.app.reconcile_status_content();
                runtime.app.pending_dirty |= d;
                generation
            })
            .collect::<Vec<_>>();
        if generations
            .iter()
            .any(|generation| *generation < ack.status_generation)
        {
            return;
        }
        self.pending_status_invalidation = None;
        for runtime in &self.sessions {
            runtime
                .app
                .suppress_status_content
                .store(false, Ordering::Release);
        }
    }

    pub(super) fn handle_provider_usage_outputs(
        &mut self,
        outputs: Vec<ProviderUsageOutput<flume::Sender<ProviderUsageReply>>>,
    ) {
        for output in outputs {
            match output {
                ProviderUsageOutput::StartFetch(fetch) => self.start_provider_usage_fetch(fetch),
                ProviderUsageOutput::Resolve {
                    waiters,
                    resolution,
                } => {
                    let reply = match resolution {
                        ProviderUsageResolution::CompletedWithIdentity { provider, result } => {
                            let Some(snapshot) = self.provider_usage_snapshot(provider, result)
                            else {
                                for waiter in waiters {
                                    let _ = waiter.send(Err(PROVIDER_USAGE_CHANGED_ERR.to_owned()));
                                }
                                continue;
                            };
                            if self
                                .ctx
                                .lua_event_handle
                                .provider_usage_changed(snapshot.clone(), None)
                            {
                                Ok(snapshot)
                            } else {
                                Err(PROVIDER_USAGE_SHUTDOWN_ERR.to_owned())
                            }
                        }
                        ProviderUsageResolution::Completed(result) => {
                            let provider = *self.provider_usage.provider();
                            let Some(snapshot) = self.provider_usage_snapshot(provider, result)
                            else {
                                for waiter in waiters {
                                    let _ = waiter.send(Err(PROVIDER_USAGE_CHANGED_ERR.to_owned()));
                                }
                                continue;
                            };
                            if self
                                .ctx
                                .lua_event_handle
                                .provider_usage_changed(snapshot.clone(), None)
                            {
                                Ok(snapshot)
                            } else {
                                Err(PROVIDER_USAGE_SHUTDOWN_ERR.to_owned())
                            }
                        }
                        ProviderUsageResolution::ProviderChanged { .. } => {
                            Err(PROVIDER_USAGE_CHANGED_ERR.to_owned())
                        }
                        ProviderUsageResolution::Shutdown => {
                            Err(PROVIDER_USAGE_SHUTDOWN_ERR.to_owned())
                        }
                    };
                    for waiter in waiters {
                        let _ = waiter.send(reply.clone());
                    }
                }
            }
        }
    }

    pub(super) fn start_provider_usage_fetch(&self, fetch: ProviderUsageFetch) {
        let current = self.focused_model_slot().load();
        if current.provider.identity() != fetch.provider {
            let _ = self.internal_tx.send(InternalEvent::ProviderUsageFetched {
                fetch_id: fetch.id,
                provider: fetch.provider,
                result: ProviderUsageFetchResult::Error(PROVIDER_USAGE_CHANGED_ERR.to_owned()),
            });
            return;
        }
        let provider = Arc::clone(&current.provider);
        drop(current);
        self.ctx
            .lua_event_handle
            .provider_usage_changed(self.provider_usage_loading_snapshot(), None);
        let internal_tx = self.internal_tx.clone();
        smol::spawn(async move {
            let result = match provider.fetch_usage().await {
                Ok(Some(usage)) => ProviderUsageFetchResult::Ready(usage),
                Ok(None) => ProviderUsageFetchResult::Unsupported,
                Err(error) => ProviderUsageFetchResult::Error(error.user_message()),
            };
            let _ = internal_tx.send(InternalEvent::ProviderUsageFetched {
                fetch_id: fetch.id,
                provider: fetch.provider,
                result,
            });
        })
        .detach();
    }

    pub(super) fn provider_display_name(&self, provider: &str) -> String {
        self.ctx
            .providers
            .display_name(provider)
            .map_or_else(|| UNKNOWN_PROVIDER.into(), |name| name.to_string())
    }

    pub(super) fn provider_usage_loading_snapshot(&self) -> ProviderUsageSnapshot {
        let current = self.focused_model_slot().load();
        ProviderUsageSnapshot {
            provider_id: format!(
                "{}:{}:{}",
                current.model.provider,
                current.provider.identity().instance.0,
                current.provider.identity().auth.0
            ),
            provider: self.provider_display_name(&current.model.provider),
            model: current.model.id.clone(),
            status: "loading".into(),
            limits: Vec::new(),
            plan: None,
            error: None,
        }
    }

    pub(super) fn provider_usage_snapshot(
        &self,
        provider: ProviderIdentity,
        result: ProviderUsageFetchResult,
    ) -> Option<ProviderUsageSnapshot> {
        let current = self.focused_model_slot().load();
        if current.provider.identity() != provider {
            return None;
        }
        let (status, limits, plan, error) = match result {
            ProviderUsageFetchResult::Ready(usage) => (
                "ready".into(),
                usage.limits.into_iter().map(provider_usage_limit).collect(),
                usage.plan,
                None,
            ),
            ProviderUsageFetchResult::Unsupported => ("unsupported".into(), Vec::new(), None, None),
            ProviderUsageFetchResult::Error(message) => {
                ("error".into(), Vec::new(), None, Some(message))
            }
        };
        Some(ProviderUsageSnapshot {
            provider_id: format!(
                "{}:{}:{}",
                current.model.provider,
                current.provider.identity().instance.0,
                current.provider.identity().auth.0
            ),
            provider: self.provider_display_name(&current.model.provider),
            model: current.model.id.clone(),
            status,
            limits,
            plan,
            error,
        })
    }
}
