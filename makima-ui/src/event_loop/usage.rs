use std::sync::Arc;
use std::sync::atomic::Ordering;

use makima_lua::{
    ProviderUsageAck, ProviderUsageInvalidation, ProviderUsageLimit, ProviderUsageReply,
    ProviderUsageSnapshot, ProviderUsageWindow,
};
use makima_providers::Model;
use makima_providers::provider::Provider;

use crate::provider_usage::{
    ProviderIdentity, ProviderUsageFetch, ProviderUsageFetchId, ProviderUsageFetchResult,
    ProviderUsageInput, ProviderUsageOutput, ProviderUsageRequestKind, ProviderUsageResolution,
};

use super::{EventLoop, InternalEvent};

const PROVIDER_USAGE_CHANGED_ERR: &str = "provider changed while fetching usage";
const PROVIDER_USAGE_SHUTDOWN_ERR: &str = "UI shut down while fetching usage";
const UNKNOWN_PROVIDER: &str = "Unknown";
const STATUS_LOADING: &str = "loading";
const STATUS_READY: &str = "ready";
const STATUS_UNSUPPORTED: &str = "unsupported";
const STATUS_ERROR: &str = "error";

type UsageWaiter = flume::Sender<ProviderUsageReply>;

fn provider_usage_limit(limit: makima_providers::UsageLimit) -> ProviderUsageLimit {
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

fn provider_id(model: &Model, identity: ProviderIdentity) -> String {
    format!(
        "{}:{}:{}",
        model.provider, identity.instance.0, identity.auth.0
    )
}

/// What a fetch result shows: its status, limits, plan and error.
type UsageReport = (
    &'static str,
    Vec<ProviderUsageLimit>,
    Option<String>,
    Option<String>,
);

fn usage_report(result: ProviderUsageFetchResult) -> UsageReport {
    match result {
        ProviderUsageFetchResult::Ready(usage) => (
            STATUS_READY,
            usage.limits.into_iter().map(provider_usage_limit).collect(),
            usage.plan,
            None,
        ),
        ProviderUsageFetchResult::Unsupported => (STATUS_UNSUPPORTED, Vec::new(), None, None),
        ProviderUsageFetchResult::Error(message) => (STATUS_ERROR, Vec::new(), None, Some(message)),
    }
}

impl EventLoop<'_> {
    /// Usage belongs to the focused tab's provider: a change there reloads it
    /// and holds status content back until plugins have caught up.
    pub(super) fn handle_provider_change(&mut self) {
        self.ctx.model_capabilities.clear();
        let provider = self.focused_model_slot().load().provider.identity();
        self.suppress_status_content(true);
        self.drive_provider_usage(ProviderUsageInput::Transition { provider });
        self.next_status_invalidation = self.next_status_invalidation.wrapping_add(1);
        let invalidation = ProviderUsageInvalidation(self.next_status_invalidation);
        self.pending_status_invalidation = Some(invalidation);
        if !self.ctx.lua_event_handle.provider_usage_changed(
            self.usage_snapshot((STATUS_LOADING, Vec::new(), None, None)),
            Some(invalidation),
        ) {
            self.pending_status_invalidation = None;
            self.suppress_status_content(false);
        }
        let current = self.focused_model_slot().load();
        self.ctx.lua_event_handle.fire_autocmd(
            "ProviderChanged",
            serde_json::json!({
                "provider_id": provider_id(&current.model, provider),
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
        self.suppress_status_content(false);
    }

    pub(super) fn suppress_status_content(&self, suppress: bool) {
        for runtime in &self.sessions {
            runtime
                .app
                .suppress_status_content
                .store(suppress, Ordering::Release);
        }
    }

    pub(super) fn request_provider_usage(&mut self, force: bool, waiter: UsageWaiter) {
        let provider = self.focused_model_slot().load().provider.identity();
        self.drive_provider_usage(ProviderUsageInput::Transition { provider });
        let kind = if force {
            ProviderUsageRequestKind::Forced
        } else {
            ProviderUsageRequestKind::Ordinary
        };
        self.drive_provider_usage(ProviderUsageInput::Request {
            provider,
            kind,
            waiter,
        });
    }

    pub(super) fn complete_provider_usage_fetch(
        &mut self,
        fetch_id: ProviderUsageFetchId,
        provider: ProviderIdentity,
        result: ProviderUsageFetchResult,
    ) {
        let current = self.focused_model_slot().load().provider.identity();
        if provider != current {
            self.drive_provider_usage(ProviderUsageInput::Transition { provider: current });
        }
        self.drive_provider_usage(ProviderUsageInput::Completed {
            fetch_id,
            provider,
            result,
        });
    }

    /// Feeds {input} to the usage coordinator and carries out what it asks.
    pub(super) fn drive_provider_usage(&mut self, input: ProviderUsageInput<UsageWaiter>) {
        for output in self.provider_usage.handle(input) {
            match output {
                ProviderUsageOutput::StartFetch(fetch) => self.start_provider_usage_fetch(fetch),
                ProviderUsageOutput::Resolve {
                    waiters,
                    resolution,
                } => {
                    let reply = self.resolve_provider_usage(resolution);
                    for waiter in waiters {
                        let _ = waiter.send(reply.clone());
                    }
                }
            }
        }
    }

    fn resolve_provider_usage(&self, resolution: ProviderUsageResolution) -> ProviderUsageReply {
        let (provider, result) = match resolution {
            ProviderUsageResolution::CompletedWithIdentity { provider, result } => {
                (provider, result)
            }
            ProviderUsageResolution::Completed(result) => (*self.provider_usage.provider(), result),
            ProviderUsageResolution::ProviderChanged { .. } => {
                return Err(PROVIDER_USAGE_CHANGED_ERR.to_owned());
            }
            ProviderUsageResolution::Shutdown => {
                return Err(PROVIDER_USAGE_SHUTDOWN_ERR.to_owned());
            }
        };
        if self.focused_model_slot().load().provider.identity() != provider {
            return Err(PROVIDER_USAGE_CHANGED_ERR.to_owned());
        }
        let snapshot = self.usage_snapshot(usage_report(result));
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

    fn start_provider_usage_fetch(&self, fetch: ProviderUsageFetch) {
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
        self.ctx.lua_event_handle.provider_usage_changed(
            self.usage_snapshot((STATUS_LOADING, Vec::new(), None, None)),
            None,
        );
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

    fn provider_display_name(&self, provider: &str) -> String {
        self.ctx
            .providers
            .display_name(provider)
            .map_or_else(|| UNKNOWN_PROVIDER.into(), |name| name.to_string())
    }

    /// {report} for the focused tab's provider and model.
    fn usage_snapshot(&self, (status, limits, plan, error): UsageReport) -> ProviderUsageSnapshot {
        let current = self.focused_model_slot().load();
        ProviderUsageSnapshot {
            provider_id: provider_id(&current.model, current.provider.identity()),
            provider: self.provider_display_name(&current.model.provider),
            model: current.model.id.clone(),
            status: status.into(),
            limits,
            plan,
            error,
        }
    }
}
