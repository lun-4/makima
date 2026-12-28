use std::iter;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;

use futures::future::BoxFuture;
use makima_agent::AgentId;
use makima_agent::journal::{SessionJournal, SessionJournalSnapshot};
use makima_agent::mcp::McpCommand;
use makima_agent::plan_state::working_plan;
use makima_agent::session::recovery::OpenSessionError;
use makima_agent::session::writer::StoredSession;
use makima_agent::session::{PrepareOptions, ResetSeed, SessionSource, set_title};
use makima_domain::id::MakimaId;
use makima_domain::{LockExt, ModelId, StoredThinking};
use makima_protocol::rpc::RpcError;
use makima_protocol::session::{
    CloseReason, ListParams, OpenParams, OpenReason, OpenSession, OpenedSession, RetitleParams,
    SESSION_BUSY_CODE, SESSION_REFUSED_CODE, STORE_DISCONNECTED_CODE, SessionLease, SessionRow,
};
use makima_providers::PreparedProvider;
use makima_providers::provider::Provider;
use makima_storage::StateDir;
use makima_storage::defaults::DefaultsStore;
use makima_storage::session_lock::{self, ResumeBlock};
use makima_storage::sessions::{SessionSummary, full_records, load_values};
use makima_storage::store::{LeaseToken, StoreError, StoreStatus};
use serde_json::Value;
use tracing::warn;

use super::lock::SessionLockState;
use super::pending::PendingProvider;
use super::runtime::{PreparedSessionRuntime, ProviderSource, SessionRuntime, publish_claimed};
use super::{HostCtx, NOT_LIVE_ERR, SessionHost};
use crate::provider_usage::ProviderSlot;

pub(super) const OPEN_PANICKED: &str = "opening the session failed unexpectedly";
const ALREADY_OPENING: &str = "the session is being opened already";
const SHUTTING_DOWN: &str = "makima is shutting down";
const UNSAVED_UNREADABLE: &str = "the unsaved session could not be opened again";
const HAS_CONTENT: &str = "it is another session, or was saved";
const NO_LINKED_SESSION: &str = "the implementation of this plan was opened already";
const LOAD_ACTION: &str = "load the session";
const LOAD_PLANNING_ACTION: &str = "load the planning session";
const RELOAD_ACTION: &str = "reload the open sessions";
const NEW_SESSION_ACTION: &str = "start a new session";
const NEW_TAB_ACTION: &str = "open a new tab";
const OPEN_SESSION_ACTION: &str = "open the session";
pub(super) const LOAD_SESSION_FAILED: &str = "Failed to load session";
const SET_TITLE_ACTION: &str = "rename the session";

pub(super) fn disconnected_message(action: &str) -> String {
    format!("storage disconnected: could not {action}")
}

/// Why the host does not do what a client asks, for the user.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub message: String,
    /// The store is out of reach.
    pub disconnected: bool,
    /// Somebody else holds the lease of the session.
    pub busy: bool,
    /// The log of the session cannot be loaded. Only the host itself knows.
    pub(super) unreadable: bool,
}

impl Refusal {
    /// A disconnected store reads the same whatever failed, naming {action}.
    fn disconnected(action: &str) -> Self {
        Self {
            message: disconnected_message(action),
            disconnected: true,
            busy: false,
            unreadable: false,
        }
    }
}

impl From<String> for Refusal {
    fn from(message: String) -> Self {
        Self {
            message,
            disconnected: false,
            busy: false,
            unreadable: false,
        }
    }
}

impl From<&str> for Refusal {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}

impl From<Refusal> for RpcError {
    fn from(refusal: Refusal) -> Self {
        let code = match refusal {
            Refusal {
                disconnected: true, ..
            } => STORE_DISCONNECTED_CODE,
            Refusal { busy: true, .. } => SESSION_BUSY_CODE,
            Refusal { .. } => SESSION_REFUSED_CODE,
        };
        Self::new(code, refusal.message)
    }
}

impl From<RpcError> for Refusal {
    fn from(error: RpcError) -> Self {
        Self {
            disconnected: error.code == STORE_DISCONNECTED_CODE,
            busy: error.code == SESSION_BUSY_CODE,
            unreadable: false,
            message: error.message,
        }
    }
}

fn is_outage(error: &OpenSessionError) -> bool {
    matches!(error.store(), Some(StoreError::Disconnected))
}

/// While the store is out of reach, names the step the outage stopped rather
/// than the bare store error, which reads like the storage notice. Blocking.
fn open_failure(storage: &StateDir, action: &str, error: String) -> Refusal {
    let disconnected = storage
        .store()
        .is_ok_and(|store| matches!(store.status(), StoreStatus::Disconnected { .. }));
    if disconnected {
        Refusal::disconnected(action)
    } else {
        error.into()
    }
}

/// What a session that did not load tells the user.
pub(super) fn load_failure(
    storage: &StateDir,
    reason: OpenReason,
    error: OpenSessionError,
) -> Refusal {
    let action = match reason {
        OpenReason::Planning => LOAD_PLANNING_ACTION,
        OpenReason::Reload | OpenReason::Restart | OpenReason::Stopped => RELOAD_ACTION,
        OpenReason::Tab | OpenReason::Startup | OpenReason::Reset => LOAD_ACTION,
    };
    if is_outage(&error) {
        return Refusal::disconnected(action);
    }
    let busy = matches!(
        error,
        OpenSessionError::Busy(_) | OpenSessionError::ExistingBlocked(ResumeBlock::OpenElsewhere)
    );
    let unreadable = matches!(error, OpenSessionError::Load(_));
    let refusal = match error {
        OpenSessionError::Busy(_) if reason == OpenReason::Tab => {
            ResumeBlock::OpenElsewhere.to_string().into()
        }
        OpenSessionError::Load(error)
            if matches!(reason, OpenReason::Tab | OpenReason::Planning) =>
        {
            format!("{LOAD_SESSION_FAILED}: {error}").into()
        }
        error => open_failure(storage, OPEN_SESSION_ACTION, error.to_string()),
    };
    Refusal {
        busy: busy && !refusal.disconnected,
        unreadable: unreadable && !refusal.disconnected,
        ..refusal
    }
}

/// Keeps a session from being opened twice at once.
pub(super) struct Opening {
    host: SessionHost,
    id: MakimaId,
}

impl Drop for Opening {
    fn drop(&mut self) {
        self.host.0.opening.lock_unpoisoned().remove(&self.id);
    }
}

impl HostCtx {
    /// A reset starts on the saved model and thinking like a blank tab, `-m`
    /// included. Without a usable saved model, or a prepared provider for it,
    /// it keeps the carried model.
    fn on_saved_defaults(
        &self,
        seed: ResetSeed,
        current: &ModelId,
        provider: Option<PreparedProvider>,
        saved_thinking: Option<StoredThinking>,
    ) -> ResetSeed {
        let startup = self.model_slot.load();
        let prepared = provider
            .filter(|prepared| prepared.model.id == *current)
            .or_else(|| {
                (startup.model.id == *current).then(|| PreparedProvider {
                    model: startup.model.clone(),
                    provider: Arc::clone(&startup.provider) as Arc<dyn Provider>,
                })
            });
        seed.with_defaults(prepared, saved_thinking.or(self.session_defaults.thinking))
    }

    pub(super) fn expecting_cwd(&self) -> PrepareOptions {
        PrepareOptions {
            expected_cwd: Some(self.workspace_cwd.clone()),
            ..Default::default()
        }
    }
}

/// A blank session for the model in {slot}, with its provider.
fn seed_from_slot(slot: &ProviderSlot, cwd: &str) -> (StoredSession, PreparedProvider) {
    let current = slot.load();
    (
        StoredSession::new(current.model.id.clone(), cwd),
        PreparedProvider {
            model: current.model.clone(),
            provider: Arc::clone(&current.provider) as Arc<dyn Provider>,
        },
    )
}

/// How to open the session that {shown} is of once more. The store need not
/// have one that has no content yet.
pub fn reopen(shown: &SessionJournalSnapshot) -> OpenSession {
    let id = shown.id;
    let unsaved = shown.unsaved_session().ok().flatten();
    let records = unsaved.and_then(|session| full_records(&session).ok());
    records.map_or(OpenSession::Stored { id }, |records| OpenSession::Unsaved {
        id,
        records: records.into_iter().map(|record| record.payload).collect(),
    })
}

fn unsaved_session(id: MakimaId, records: &[String]) -> Result<StoredSession, Refusal> {
    let unreadable = |error: String| Refusal::from(format!("{UNSAVED_UNREADABLE}: {error}"));
    let records: Vec<Value> = records
        .iter()
        .map(|record| serde_json::from_str(record))
        .collect::<Result<_, _>>()
        .map_err(|error| unreadable(error.to_string()))?;
    let read: StoredSession =
        load_values(records, &id.to_string()).map_err(|error| unreadable(error.to_string()))?;
    let journal =
        SessionJournal::from_session(&read).map_err(|error| unreadable(error.to_string()))?;
    // As a new one, which the store gets with its first content.
    let session = journal.projection().unsaved_session();
    let session = session.map_err(|error| unreadable(error.to_string()))?;
    session
        .filter(|session| session.id == id)
        .ok_or_else(|| unreadable(HAS_CONTENT.to_owned()))
}

/// Whether {id} is in the store and nothing was said in it. Whoever named it
/// went away before it was on record there, and begins it once more.
fn was_begun(storage: &StateDir, id: MakimaId) -> bool {
    StoredSession::load(id, storage).is_ok_and(|stored| {
        SessionJournal::from_session(&stored)
            .is_ok_and(|journal| matches!(journal.projection().unsaved_session(), Ok(Some(_))))
    })
}

impl SessionHost {
    /// Opens a session off the calling thread. One that opened for nobody,
    /// because its client went away, is closed again.
    pub(crate) fn open(
        &self,
        params: OpenParams,
    ) -> BoxFuture<'static, Result<OpenedSession, Refusal>> {
        self.open_with(move |host| host.open_blocking(params))
    }

    pub(super) fn open_with(
        &self,
        open: impl FnOnce(&Self) -> Result<OpenedSession, Refusal> + Send + 'static,
    ) -> BoxFuture<'static, Result<OpenedSession, Refusal>> {
        // After a reload, those of the worker before this one are gone by now.
        self.begin_servers();
        let (reply, opened) = flume::bounded(1);
        let host = self.clone();
        let mut tasks = self.0.tasks.lock_unpoisoned();
        if tasks.shut_down {
            let _ = reply.send(Err(SHUTTING_DOWN.into()));
        } else {
            tasks.openings.retain(|task| !task.is_finished());
            tasks.openings.push(smol::unblock(move || {
                // A panic still answers, or the session would stay opening
                // for good.
                let result = panic::catch_unwind(AssertUnwindSafe(|| open(&host)))
                    .unwrap_or_else(|_| Err(OPEN_PANICKED.into()));
                if let Err(flume::SendError(Ok(unwanted))) = reply.send(result) {
                    host.close_inactive(unwanted.session_id);
                }
            }));
        }
        Box::pin(async move {
            opened
                .recv_async()
                .await
                .unwrap_or_else(|_| Err(OPEN_PANICKED.into()))
        })
    }

    fn begin_servers(&self) {
        if let Some(mcp) = self.0.ctx.as_ref().and_then(|ctx| ctx.mcp_handle.as_ref()) {
            mcp.send(McpCommand::Begin);
        }
    }

    fn open_blocking(&self, params: OpenParams) -> Result<OpenedSession, Refusal> {
        let ctx = self.ctx()?;
        let OpenParams {
            session,
            reason,
            in_place_of,
            beside,
            previous,
        } = params;
        if let Some(id) = in_place_of
            && let Some(replaced) = self.0.runtimes.lock_unpoisoned().get(&id)
        {
            replaced.session.manager.end_cancelled_calls();
        }
        match session {
            OpenSession::New { .. } if reason == OpenReason::Reset => {
                self.open_reset(ctx, in_place_of.ok_or(NOT_LIVE_ERR)?)
            }
            OpenSession::New { model, id } => {
                // Whoever began it before may have died with its lease, saved or not.
                if let Some(id) = &id {
                    session_lock::await_stale(&ctx.storage, id, None)
                        .map_err(|error| error.to_string())?;
                }
                let opened = match id {
                    Some(id) if was_begun(&ctx.storage, id) => {
                        let source = SessionSource::Existing(id);
                        self.open_stored(ctx, source, OpenReason::Restart, in_place_of, None)?
                    }
                    _ => self.open_new(ctx, model, id, reason, beside)?,
                };
                // A daemon lists it from here on, and opens it again from the store.
                if id.is_some()
                    && let Some(runtime) = self.0.runtimes.lock_unpoisoned().get(&opened.session_id)
                {
                    runtime.session.manager.journal().save_held();
                }
                Ok(opened)
            }
            OpenSession::Stored { id } => {
                let previous = previous.map(|SessionLease { token, pid }| LeaseToken {
                    session_id: id.to_string(),
                    token,
                    pid,
                });
                let source = SessionSource::Existing(id);
                self.open_stored(ctx, source, reason, in_place_of, previous)
            }
            OpenSession::Latest { id } => {
                let source = SessionSource::Existing(id);
                match self.open_stored(ctx, source, reason, in_place_of, None) {
                    Err(refusal) if refusal.unreadable => {
                        warn!(session_id = %id, error = %refusal.message, "failed to load latest session, starting new");
                        self.open_new(ctx, None, None, reason, beside)
                    }
                    opened => opened,
                }
            }
            OpenSession::Unsaved { id, records } => {
                let source = SessionSource::ExistingOrNew(unsaved_session(id, &records)?);
                self.open_stored(ctx, source, reason, in_place_of, None)
            }
            OpenSession::Linked { id } => self.open_linked(ctx, id, in_place_of),
        }
    }

    fn open_new(
        &self,
        ctx: &HostCtx,
        model: Option<ModelId>,
        id: Option<MakimaId>,
        reason: OpenReason,
        beside: Option<MakimaId>,
    ) -> Result<OpenedSession, Refusal> {
        let failed = |error: String| open_failure(&ctx.storage, NEW_TAB_ACTION, error);
        if reason == OpenReason::Startup {
            let (mut seed, provider) = seed_from_slot(&ctx.model_slot, &ctx.workspace_cwd);
            seed.id = id.unwrap_or(seed.id);
            return self.open_pending(ctx, SessionSource::New(seed), Some(provider), reason, None);
        }
        let is_chosen = model.is_some();
        let wanted = match model {
            Some(model) => {
                ctx.check_model(&model).map_err(failed)?;
                Some(model)
            }
            None => DefaultsStore::shared(&ctx.storage).current().model,
        };
        let (mut seed, provider, warning) = self.blank_seed(ctx, wanted, beside);
        if is_chosen && let Some(warning) = warning {
            return Err(failed(warning));
        }
        seed.id = id.unwrap_or(seed.id);
        let prepared = ctx
            .prepare_runtime(
                SessionSource::New(seed),
                provider.into(),
                ctx.expecting_cwd(),
            )
            .map_err(|error| failed(error.to_string()))?;
        let opened = self.publish(ctx, prepared, warning).map_err(failed)?;
        // The startup model may still wait for its provider.
        self.await_provider(opened.session_id, Arc::default());
        Ok(opened)
    }

    /// A blank session starts on {wanted}, reusing the provider of a session
    /// that is on it, {beside} first; when {wanted} cannot be used it takes
    /// {beside}'s model. One whose provider cannot be prepared starts on the
    /// startup model, with a warning.
    fn blank_seed(
        &self,
        ctx: &HostCtx,
        wanted: Option<ModelId>,
        beside: Option<MakimaId>,
    ) -> (StoredSession, Option<PreparedProvider>, Option<String>) {
        let cwd = &ctx.workspace_cwd;
        let from_slot = |slot: &ProviderSlot| {
            let (session, provider) = seed_from_slot(slot, cwd);
            (session, Some(provider), None)
        };
        let (beside, others) = {
            let runtimes = self.0.runtimes.lock_unpoisoned();
            let beside = beside.and_then(|id| runtimes.get(&id));
            let beside = beside.map_or(&ctx.model_slot, |runtime| &runtime.model_slot);
            let others: Vec<_> = runtimes
                .values()
                .map(|runtime| Arc::clone(&runtime.model_slot))
                .collect();
            (Arc::clone(beside), others)
        };
        let Some(model) = ctx.usable_model(wanted).map(|model| model.id) else {
            return from_slot(&beside);
        };
        let at_hand = iter::once(&beside)
            .chain(&others)
            .chain(iter::once(&ctx.model_slot))
            .find(|slot| slot.load().model.id == model);
        if let Some(slot) = at_hand {
            return from_slot(slot);
        }
        match smol::block_on((ctx.prepare_provider)(model.clone())) {
            Ok(provider) => (StoredSession::new(model, cwd), Some(provider), None),
            Err(error) => {
                let startup = ctx.model_slot.load().model.id.clone();
                let warning = format!("failed to prepare {model}: {error}; using {startup}");
                (StoredSession::new(startup, cwd), None, Some(warning))
            }
        }
    }

    /// Opens {source} without waiting for its provider.
    fn open_pending(
        &self,
        ctx: &HostCtx,
        source: SessionSource,
        supplied: Option<PreparedProvider>,
        reason: OpenReason,
        previous: Option<LeaseToken>,
    ) -> Result<OpenedSession, Refusal> {
        let pending = Arc::new(PendingProvider::default());
        let provider = ProviderSource {
            supplied,
            pending: Some(Arc::clone(&pending)),
        };
        let options = if matches!(
            reason,
            OpenReason::Reload | OpenReason::Restart | OpenReason::Stopped
        ) {
            PrepareOptions {
                previous,
                is_stopped: reason == OpenReason::Stopped,
                ..Default::default()
            }
        } else {
            ctx.expecting_cwd()
        };
        let prepared = ctx
            .prepare_runtime(source, provider, options)
            .map_err(|error| load_failure(&ctx.storage, reason, error))?;
        let opened = self.publish(ctx, prepared, None)?;
        self.await_provider(opened.session_id, pending);
        Ok(opened)
    }

    fn open_stored(
        &self,
        ctx: &HostCtx,
        source: SessionSource,
        reason: OpenReason,
        in_place_of: Option<MakimaId>,
        previous: Option<LeaseToken>,
    ) -> Result<OpenedSession, Refusal> {
        let id = source.id();
        let _opening = self.begin_opening(id)?;
        let open = self.0.runtimes.lock_unpoisoned().get(&id).map(Shown::of);
        if let Some(open) = open {
            return Ok(open.describe(Vec::new()));
        }
        if matches!(
            reason,
            OpenReason::Reload | OpenReason::Restart | OpenReason::Stopped
        ) {
            session_lock::await_stale(&ctx.storage, &id, previous.as_ref())
                .map_err(|error| error.to_string())?;
        }
        if matches!(
            reason,
            OpenReason::Startup | OpenReason::Reload | OpenReason::Restart | OpenReason::Stopped
        ) {
            return self.open_pending(ctx, source, None, reason, previous);
        }
        let options = PrepareOptions {
            permission_base: self.permissions_of(in_place_of),
            ..ctx.expecting_cwd()
        };
        let prepared = ctx
            .prepare_runtime(source, None.into(), options)
            .map_err(|error| load_failure(&ctx.storage, reason, error))?;
        self.publish(ctx, prepared, None)
            .map_err(|error| open_failure(&ctx.storage, OPEN_SESSION_ACTION, error))
    }

    fn open_linked(
        &self,
        ctx: &HostCtx,
        id: MakimaId,
        in_place_of: Option<MakimaId>,
    ) -> Result<OpenedSession, Refusal> {
        let linked = ctx.linked.take(id).ok_or(NO_LINKED_SESSION)?;
        let options = PrepareOptions {
            permission_base: self.permissions_of(in_place_of),
            ..ctx.expecting_cwd()
        };
        let source = SessionSource::ExistingOrNew(linked.session);
        let failed = |error: String| open_failure(&ctx.storage, OPEN_SESSION_ACTION, error);
        let prepared = ctx
            .prepare_runtime(source, Some(linked.provider).into(), options)
            .map_err(|error| failed(error.to_string()))?;
        self.publish(ctx, prepared, None).map_err(failed)
    }

    fn open_reset(&self, ctx: &HostCtx, current: MakimaId) -> Result<OpenedSession, Refusal> {
        let defaults = DefaultsStore::shared(&ctx.storage).current();
        let (carried, permissions) = {
            let runtimes = self.0.runtimes.lock_unpoisoned();
            let runtime = runtimes.get(&current).ok_or(NOT_LIVE_ERR)?;
            let permissions = Arc::clone(&runtime.session.permissions);
            let seed = ResetSeed::from_root(runtime.session.root(), &permissions)
                .map_err(|error| error.to_string())?;
            (seed, permissions)
        };
        let blank = carried.session();
        let model = ctx
            .usable_model(defaults.model)
            .map_or_else(|| blank.model.clone(), |saved| saved.id);
        let blank = StoredSession::new(model.clone(), &blank.cwd);
        let provider = (model != ctx.model_slot.load().model.id)
            .then(|| smol::block_on((ctx.prepare_provider)(model.clone())).ok())
            .flatten();
        let source = SessionSource::New(blank.clone());
        let reset = ctx.on_saved_defaults(
            carried.with_session(blank),
            &model,
            provider.clone(),
            defaults.thinking,
        );
        let options = PrepareOptions {
            permission_base: Some(permissions),
            reset: Some(reset),
            ..ctx.expecting_cwd()
        };
        let failed = |error: String| open_failure(&ctx.storage, NEW_SESSION_ACTION, error);
        let prepared = ctx
            .prepare_runtime(source, provider.into(), options)
            .map_err(|error| failed(error.to_string()))?;
        self.publish(ctx, prepared, None).map_err(failed)
    }

    pub(super) fn begin_opening(&self, id: MakimaId) -> Result<Opening, Refusal> {
        if !self.0.opening.lock_unpoisoned().insert(id) {
            return Err(ALREADY_OPENING.into());
        }
        Ok(Opening {
            host: self.clone(),
            id,
        })
    }

    fn permissions_of(
        &self,
        session: Option<MakimaId>,
    ) -> Option<Arc<makima_agent::permissions::PermissionManager>> {
        let runtimes = self.0.runtimes.lock_unpoisoned();
        let runtime = runtimes.get(&session?)?;
        Some(Arc::clone(&runtime.session.permissions))
    }

    /// Makes {prepared} a session that clients can follow. Its agents wait for
    /// [`Self::activate`].
    pub(super) fn publish(
        &self,
        ctx: &HostCtx,
        prepared: PreparedSessionRuntime,
        warning: Option<String>,
    ) -> Result<OpenedSession, String> {
        let warnings = shown_warnings(&prepared, warning);
        let resumed = prepared.resumed;
        let runtime = publish_claimed(ctx, prepared)?;
        let opened = OpenedSession {
            resumed,
            ..Shown::of(&runtime).describe(warnings)
        };
        self.serve_runtime(&runtime);
        let mut runtimes = self.0.runtimes.lock_unpoisoned();
        runtimes.insert(runtime.id(), runtime);
        // They may have been told to rest since this session began to open.
        self.begin_servers();
        Ok(opened)
    }

    pub(super) fn serve_runtime(&self, runtime: &SessionRuntime) {
        self.insert_served(
            runtime.id().to_string(),
            runtime.source.clone(),
            Some(Arc::clone(&runtime.session)),
        );
    }

    /// Closes {id} unless a client runs it by now.
    fn close_inactive(&self, id: MakimaId) {
        let inactive = self
            .0
            .runtimes
            .lock_unpoisoned()
            .get(&id)
            .is_some_and(|runtime| runtime.session.runner_start_is_pending());
        if inactive {
            drop(self.close(id, CloseReason::Unused, async {}));
        }
    }

    /// Retitles a session that is not open.
    pub(crate) fn retitle(
        &self,
        params: RetitleParams,
    ) -> impl Future<Output = Result<(), Refusal>> + Send + 'static + use<> {
        let storage = self.ctx().map(|ctx| ctx.storage.clone());
        async move {
            let storage = storage?;
            let RetitleParams { session_id, title } = params;
            set_title(&storage, session_id, title)
                .await
                .map_err(|error| {
                    if is_outage(&error) {
                        Refusal::disconnected(SET_TITLE_ACTION)
                    } else {
                        error.to_string().into()
                    }
                })
        }
    }

    pub(crate) fn list(
        &self,
        params: ListParams,
    ) -> impl Future<Output = Result<Vec<SessionRow>, Refusal>> + Send + 'static + use<> {
        let from = self
            .ctx()
            .map(|ctx| (ctx.storage.clone(), ctx.workspace_cwd.clone()));
        async move {
            let (storage, cwd) = from?;
            let listed = smol::unblock(move || {
                if params.all {
                    StoredSession::list_all(&storage)
                } else {
                    StoredSession::list(&cwd, &storage)
                }
            });
            let rows = listed.await.map_err(|error| error.to_string())?;
            Ok(rows.into_iter().map(session_row).collect())
        }
    }
}

/// The warnings that the user has not seen yet. What restoring a session that
/// has nothing to show came to is not worth one.
fn shown_warnings(prepared: &PreparedSessionRuntime, warning: Option<String>) -> Vec<String> {
    let restored = prepared
        .resumed
        .then(|| prepared.prepared.warnings().to_vec());
    restored.into_iter().flatten().chain(warning).collect()
}

/// What a client is told of a runtime, taken from it so that nobody waits for
/// the disk with the runtimes locked.
pub(super) struct Shown {
    session_id: MakimaId,
    root: AgentId,
    projection: Arc<SessionJournalSnapshot>,
    /// `None` while it is being renewed.
    lease: Option<SessionLease>,
}

impl Shown {
    pub(super) fn of(runtime: &SessionRuntime) -> Self {
        Self {
            session_id: runtime.id(),
            root: runtime.session.root().id(),
            projection: runtime.projection(),
            lease: runtime
                .session_lock
                .as_ref()
                .and_then(SessionLockState::publication_guard)
                .map(|guard| SessionLease {
                    token: guard.lease().token.clone(),
                    pid: guard.lease().pid,
                }),
        }
    }

    /// Blocks on the disk.
    pub(super) fn describe(self, warnings: Vec<String>) -> OpenedSession {
        let Self {
            session_id,
            root,
            projection,
            lease,
        } = self;
        OpenedSession {
            session_id,
            root,
            resumed: super::session_has_content(&projection),
            plan_missing: plan_missing(&projection),
            warnings,
            lease,
        }
    }
}

fn plan_missing(projection: &SessionJournalSnapshot) -> bool {
    let view = projection.fold().ok();
    view.zip(projection.root_agent_id())
        .and_then(|(view, root)| working_plan(&view, root))
        .is_some_and(|path| !path.exists())
}

fn session_row(summary: SessionSummary) -> SessionRow {
    let SessionSummary {
        id,
        title,
        updated_at,
        cwd,
        message_count,
        open_elsewhere,
    } = summary;
    SessionRow {
        id,
        title,
        updated_at,
        cwd,
        message_count,
        open_elsewhere,
    }
}
