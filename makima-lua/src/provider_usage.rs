//! Quota of the provider behind the focused session: fetches it, publishes it
//! to plugins, and tells when their bar items still show another provider.

mod coordinator;
mod tracked;

use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::stream::{FuturesUnordered, StreamExt};
use makima_agent::AgentRef;
use makima_agent::actor::ConfigCommit;
use makima_domain::ModelId;
use makima_providers::provider::Provider;
use makima_providers::{ProviderRegistry, UsageLimit, UsageWindow};
use serde_json::json;
use smol::Task;
use smol::future::or;

pub use coordinator::{ProviderAuthGeneration, ProviderIdentity, ProviderInstanceGeneration};
use coordinator::{
    ProviderUsageCoordinator, ProviderUsageFetch, ProviderUsageFetchResult, ProviderUsageInput,
    ProviderUsageOutput, ProviderUsageRequestKind, ProviderUsageResolution,
};
pub use tracked::{ProviderChanged, ProviderSlot, ProviderSnapshot, TrackedProvider};

use crate::{
    EventHandle, ProviderUsageAck, ProviderUsageInvalidation, ProviderUsageLimit,
    ProviderUsageReply, ProviderUsageSnapshot, ProviderUsageWindow,
};

const PROVIDER_CHANGED: &str = "ProviderChanged";
const PROVIDER_USAGE_CHANGED_ERR: &str = "provider changed while fetching usage";
const PROVIDER_USAGE_SHUTDOWN_ERR: &str = "the plugin host shut down while fetching usage";
const UNKNOWN_PROVIDER: &str = "Unknown";
const STATUS_LOADING: &str = "loading";
const STATUS_READY: &str = "ready";
const STATUS_UNSUPPORTED: &str = "unsupported";
const STATUS_ERROR: &str = "error";

type UsageWaiter = flume::Sender<ProviderUsageReply>;

/// The provider a session runs on.
struct UsageSource {
    provider: Arc<dyn Provider>,
    /// Another one means that the provider was replaced or logged in again.
    identity: ProviderIdentity,
    model: ModelId,
    display_name: Arc<str>,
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

/// A session's root, whose provider changes with its configuration and with
/// every login.
struct WatchedRoot {
    root: AgentRef,
    providers: Option<Arc<ProviderRegistry>>,
    commits: Option<flume::Receiver<ConfigCommit>>,
}

impl WatchedRoot {
    /// Subscribes at once, so no change after this call is missed.
    fn new(root: &AgentRef, providers: Option<Arc<ProviderRegistry>>) -> Self {
        Self {
            commits: root
                .actor()
                .ok()
                .map(|actor| actor.subscribe_config_commits()),
            root: root.clone(),
            providers,
        }
    }

    /// `None` for a root without a configuration.
    fn source(&self) -> Option<UsageSource> {
        let config = self.root.effective_config().ok().flatten()?;
        Some(UsageSource {
            identity: identity(&config.provider),
            provider: Arc::clone(&config.provider),
            model: config.model.id.clone(),
            display_name: self
                .providers
                .as_ref()
                .and_then(|providers| providers.display_name(&config.model.id.provider))
                .unwrap_or_else(|| UNKNOWN_PROVIDER.into()),
        })
    }

    /// Resolves once {source} may be out of date.
    async fn changed(&self, source: &UsageSource) {
        or(
            async {
                match &self.commits {
                    Some(commits) if commits.recv_async().await.is_ok() => {}
                    Some(_) | None => pending().await,
                }
            },
            async {
                match TrackedProvider::of(source.provider.as_ref()) {
                    Some(tracked) => tracked.changed_since(source.identity).await,
                    None => pending().await,
                }
            },
        )
        .await;
    }
}

/// A provider that no slot tracks is told apart by its address.
fn identity(provider: &Arc<dyn Provider>) -> ProviderIdentity {
    TrackedProvider::of(provider.as_ref()).map_or_else(
        || {
            ProviderIdentity::new(
                ProviderInstanceGeneration(Arc::as_ptr(provider).addr() as u64),
                ProviderAuthGeneration(0),
            )
        },
        TrackedProvider::identity,
    )
}

/// What a [`UsageService`] waits for.
pub(crate) enum UsageNews {
    Fetched(Fetched),
    /// The focused session may run on another provider or login now.
    ProviderMoved,
}

pub(crate) struct Fetched {
    fetch: ProviderUsageFetch,
    result: ProviderUsageFetchResult,
}

struct Focused {
    session: String,
    root: WatchedRoot,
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

    /// Follows {root} of the focused session. Plugins hear of a change only
    /// when the session itself got another provider: after a switch to another
    /// session, the next fetch brings its figures.
    pub(crate) fn follow(
        &mut self,
        session: &str,
        root: &AgentRef,
        providers: Option<&Arc<ProviderRegistry>>,
    ) {
        let same_session = match &self.focused {
            Some(focused) if focused.session == session => {
                if focused.root.root.same_manager(root) {
                    return;
                }
                true
            }
            Some(_) | None => false,
        };
        let root = WatchedRoot::new(root, providers.cloned());
        let Some(source) = root.source() else {
            return;
        };
        let Some(focused) = &mut self.focused else {
            self.focused = Some(Focused {
                session: session.to_owned(),
                root,
                coordinator: ProviderUsageCoordinator::new(source.identity),
                source,
            });
            for (kind, waiter) in std::mem::take(&mut self.early) {
                self.request(kind, waiter);
            }
            return;
        };
        focused.root = root;
        session.clone_into(&mut focused.session);
        self.adopt(source, same_session);
    }

    /// Goes on with {source}, and with {announce} tells plugins when it is
    /// another provider.
    fn adopt(&mut self, source: UsageSource, announce: bool) {
        let Some(focused) = &mut self.focused else {
            return;
        };
        let provider = source.identity;
        let changed = focused.source.identity != provider;
        focused.source = source;
        if !changed {
            return;
        }
        self.drive(ProviderUsageInput::Transition { provider });
        if announce {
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

    /// The next news, for [`Self::handle`]. Cancel-safe.
    pub(crate) async fn next(&mut self) -> UsageNews {
        let Self {
            fetches, focused, ..
        } = self;
        or(
            async {
                match fetches.next().await {
                    Some(fetched) => UsageNews::Fetched(fetched),
                    None => pending().await,
                }
            },
            async {
                match focused {
                    Some(Focused { root, source, .. }) => root.changed(source).await,
                    None => pending().await,
                }
                UsageNews::ProviderMoved
            },
        )
        .await
    }

    pub(crate) fn handle(&mut self, news: UsageNews) {
        match news {
            UsageNews::Fetched(fetched) => self.complete(fetched),
            UsageNews::ProviderMoved => {
                let source = self
                    .focused
                    .as_ref()
                    .and_then(|focused| focused.root.source());
                if let Some(source) = source {
                    self.adopt(source, true);
                }
            }
        }
    }

    fn complete(&mut self, Fetched { fetch, result }: Fetched) {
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
