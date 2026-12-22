//! Quota of the provider behind the focused session: fetches it, publishes it
//! to plugins, and tells when their bar items still show another provider.

mod coordinator;

use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::stream::{FuturesUnordered, StreamExt};
use makima_domain::ModelId;
use makima_providers::provider::Provider;
use makima_providers::{UsageLimit, UsageWindow};
use serde_json::json;
use smol::Task;

pub use coordinator::{ProviderAuthGeneration, ProviderIdentity, ProviderInstanceGeneration};
use coordinator::{
    ProviderUsageCoordinator, ProviderUsageFetch, ProviderUsageFetchResult, ProviderUsageInput,
    ProviderUsageOutput, ProviderUsageRequestKind, ProviderUsageResolution,
};

use crate::{
    EventHandle, ProviderUsageAck, ProviderUsageInvalidation, ProviderUsageLimit,
    ProviderUsageReply, ProviderUsageSnapshot, ProviderUsageWindow,
};

const PROVIDER_CHANGED: &str = "ProviderChanged";
const PROVIDER_USAGE_CHANGED_ERR: &str = "provider changed while fetching usage";
const PROVIDER_USAGE_SHUTDOWN_ERR: &str = "the plugin host shut down while fetching usage";
const STATUS_LOADING: &str = "loading";
const STATUS_READY: &str = "ready";
const STATUS_UNSUPPORTED: &str = "unsupported";
const STATUS_ERROR: &str = "error";

type UsageWaiter = flume::Sender<ProviderUsageReply>;

/// The provider a session runs on.
#[derive(Clone)]
pub struct UsageSource {
    pub provider: Arc<dyn Provider>,
    /// Another one means that the provider was replaced or logged in again.
    pub identity: ProviderIdentity,
    pub model: ModelId,
    pub display_name: Arc<str>,
}

impl UsageSource {
    fn provider_id(&self) -> String {
        format!(
            "{}:{}:{}",
            self.model.provider, self.identity.instance.0, self.identity.auth.0
        )
    }

    fn snapshot(&self, (status, limits, plan, error): UsageReport) -> ProviderUsageSnapshot {
        ProviderUsageSnapshot {
            provider_id: self.provider_id(),
            provider: self.display_name.to_string(),
            model: self.model.id.to_string(),
            status: status.into(),
            limits,
            plan,
            error,
        }
    }
}

/// What a fetch result shows: its status, limits, plan and error.
type UsageReport = (
    &'static str,
    Vec<ProviderUsageLimit>,
    Option<String>,
    Option<String>,
);

const LOADING: UsageReport = (STATUS_LOADING, Vec::new(), None, None);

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

fn provider_usage_limit(limit: UsageLimit) -> ProviderUsageLimit {
    ProviderUsageLimit {
        window: match limit.kind {
            UsageWindow::Hours(value) => ProviderUsageWindow::Hours { value },
            UsageWindow::Days(value) => ProviderUsageWindow::Days { value },
            UsageWindow::Monthly => ProviderUsageWindow::Monthly,
            UsageWindow::Weekly { model } => ProviderUsageWindow::Weekly { model },
            UsageWindow::Credits => ProviderUsageWindow::Credits,
            UsageWindow::Subscription => ProviderUsageWindow::Subscription,
            UsageWindow::Other(label) => ProviderUsageWindow::Other { label },
        },
        percentage: limit.percentage,
        reset_at_ms: limit.reset_at,
        detail: limit.detail,
        ui_shortname_hint: limit.ui_shortname_hint,
    }
}

pub(crate) struct Fetched {
    fetch: ProviderUsageFetch,
    result: ProviderUsageFetchResult,
}

struct Focused {
    session: String,
    source: UsageSource,
    coordinator: ProviderUsageCoordinator<UsageWaiter>,
}

/// Needs a client only to learn which session is focused: without one it
/// stays with the last.
pub(crate) struct UsageService {
    host: EventHandle,
    focused: Option<Focused>,
    /// Asked before any session was focused.
    early: Vec<(ProviderUsageRequestKind, UsageWaiter)>,
    fetches: FuturesUnordered<Task<Fetched>>,
    last_invalidation: u64,
    pending_invalidation: Option<ProviderUsageInvalidation>,
    /// Set while provider-scoped bar items may show the previous provider.
    stale: Arc<AtomicBool>,
}

impl UsageService {
    pub(crate) fn new(host: EventHandle, stale: Arc<AtomicBool>) -> Self {
        Self {
            host,
            focused: None,
            early: Vec::new(),
            fetches: FuturesUnordered::new(),
            last_invalidation: 0,
            pending_invalidation: None,
            stale,
        }
    }

    /// Follows the focused session. Plugins hear of a change only when the
    /// session itself got another provider: after a switch to another
    /// session, the next fetch brings its figures.
    pub(crate) fn follow(&mut self, session: &str, source: UsageSource) {
        let provider = source.identity;
        let Some(focused) = &mut self.focused else {
            self.focused = Some(Focused {
                session: session.to_owned(),
                source,
                coordinator: ProviderUsageCoordinator::new(provider),
            });
            for (kind, waiter) in std::mem::take(&mut self.early) {
                self.request(kind, waiter);
            }
            return;
        };
        let same_session = focused.session == session;
        let changed = focused.source.identity != provider;
        focused.source = source;
        if !same_session {
            session.clone_into(&mut focused.session);
        }
        if !changed {
            return;
        }
        self.drive(ProviderUsageInput::Transition { provider });
        if same_session {
            self.announce_change();
        }
    }

    fn announce_change(&mut self) {
        let Some(Focused { source, .. }) = &self.focused else {
            return;
        };
        self.last_invalidation = self.last_invalidation.wrapping_add(1);
        let invalidation = ProviderUsageInvalidation(self.last_invalidation);
        let heard = self
            .host
            .provider_usage_changed(source.snapshot(LOADING), Some(invalidation));
        self.pending_invalidation = heard.then_some(invalidation);
        self.stale.store(heard, Ordering::Release);
        self.host.fire_autocmd(
            PROVIDER_CHANGED,
            json!({
                "provider_id": source.provider_id(),
                "provider": source.display_name,
                "model": source.model.id,
            }),
        );
    }

    /// Plugins have seen a change, and their bar items are published.
    pub(crate) fn acknowledge(&mut self, ack: ProviderUsageAck) {
        if self.pending_invalidation == Some(ack.invalidation) {
            self.pending_invalidation = None;
            self.stale.store(false, Ordering::Release);
        }
    }

    pub(crate) fn fetch(&mut self, force: bool, waiter: UsageWaiter) {
        let kind = if force {
            ProviderUsageRequestKind::Forced
        } else {
            ProviderUsageRequestKind::Ordinary
        };
        self.request(kind, waiter);
    }

    fn request(&mut self, kind: ProviderUsageRequestKind, waiter: UsageWaiter) {
        match &self.focused {
            Some(Focused { source, .. }) => {
                let provider = source.identity;
                self.drive(ProviderUsageInput::Request {
                    provider,
                    kind,
                    waiter,
                });
            }
            None => self.early.push((kind, waiter)),
        }
    }

    /// The next finished fetch, for [`Self::complete`], or never while none
    /// runs.
    pub(crate) async fn next_fetched(&mut self) -> Fetched {
        match self.fetches.next().await {
            Some(fetched) => fetched,
            None => pending().await,
        }
    }

    pub(crate) fn complete(&mut self, Fetched { fetch, result }: Fetched) {
        self.drive(ProviderUsageInput::Completed {
            fetch_id: fetch.id,
            provider: fetch.provider,
            result,
        });
    }

    pub(crate) fn shutdown(mut self) {
        self.drive(ProviderUsageInput::Shutdown);
    }

    /// Feeds {input} to the coordinator and carries out what it asks.
    fn drive(&mut self, input: ProviderUsageInput<UsageWaiter>) {
        let Some(Focused {
            source,
            coordinator,
            ..
        }) = &mut self.focused
        else {
            return;
        };
        for output in coordinator.handle(input) {
            match output {
                ProviderUsageOutput::StartFetch(fetch) => {
                    self.host
                        .provider_usage_changed(source.snapshot(LOADING), None);
                    self.fetches
                        .push(start_fetch(Arc::clone(&source.provider), fetch));
                }
                ProviderUsageOutput::Resolve {
                    waiters,
                    resolution,
                } => {
                    let reply = resolve(&self.host, source, resolution);
                    for waiter in waiters {
                        let _ = waiter.send(reply.clone());
                    }
                }
            }
        }
    }
}

fn start_fetch(provider: Arc<dyn Provider>, fetch: ProviderUsageFetch) -> Task<Fetched> {
    smol::spawn(async move {
        let result = match provider.fetch_usage().await {
            Ok(Some(usage)) => ProviderUsageFetchResult::Ready(usage),
            Ok(None) => ProviderUsageFetchResult::Unsupported,
            Err(error) => ProviderUsageFetchResult::Error(error.user_message()),
        };
        Fetched { fetch, result }
    })
}

fn resolve(
    host: &EventHandle,
    source: &UsageSource,
    resolution: ProviderUsageResolution,
) -> ProviderUsageReply {
    match resolution {
        ProviderUsageResolution::CompletedWithIdentity { result, .. } => {
            let snapshot = source.snapshot(usage_report(result));
            if host.provider_usage_changed(snapshot.clone(), None) {
                Ok(snapshot)
            } else {
                Err(PROVIDER_USAGE_SHUTDOWN_ERR.to_owned())
            }
        }
        ProviderUsageResolution::ProviderChanged { .. } => {
            Err(PROVIDER_USAGE_CHANGED_ERR.to_owned())
        }
        ProviderUsageResolution::Shutdown => Err(PROVIDER_USAGE_SHUTDOWN_ERR.to_owned()),
    }
}
