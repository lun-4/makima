//! Turns an approved plan into its implementation: one transaction that
//! changes the agent's configuration and admits the turn, or changes nothing.

use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt::Display;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{fs, mem};

use futures_lite::future::or;
use makima_agent::actor::{
    ActorIdleGuard, ActorSourceSnapshot, ConfigChange, PreparedOperationTicket,
    PreparedTransaction, PreparedTurn, TurnTicket,
};
use makima_agent::config_change::prepare_selection;
use makima_agent::manager::ManagerError;
use makima_agent::permissions::PermissionSnapshot;
use makima_agent::plan_state;
use makima_agent::session::checkpoint::stored_agent_config;
use makima_agent::session::coordinator::{
    ConfigMutation, SessionCoordinatorHandle, publication_claim,
};
use makima_agent::session::defaults::DefaultsChoice;
use makima_agent::session::options::SessionOptionError;
use makima_agent::session::writer::StoredSession;
use makima_agent::{
    AgentId, AgentInput, AgentMode, AgentRef, CancelToken, EffectiveAgentConfig, EventSender,
    ModeDef,
};
use makima_domain::LockExt;
use makima_domain::id::MakimaId;
use makima_protocol::plan::{ApproveParams, Approved, Implementation, PlanContent};
use makima_providers::{Message, PreparedProvider};
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::plans::PlanEntry;
use makima_storage::session_state::ParentLink;
use makima_storage::sessions::HistorySnapshot;

use crate::orchestration::OrchestrationServices;
use crate::session_control::SessionControl;

pub const APPROVAL_BUSY: &str =
    "Planning work is still running or queued. Retry approval when it finishes.";
pub const APPROVAL_CHANGED: &str =
    "The plan or session changed while preparing implementation. Retry approval.";
pub const APPROVAL_LOCK_LOST: &str =
    "The session lock was lost to another process. Implementation cannot start.";
pub const APPROVAL_CHECKPOINT_TIMEOUT: &str =
    "Plan approval timed out before its checkpoint was published";
pub const IMPLEMENT_PARALLEL_HINT: &str = " Use batch+task to parallelize, assign each subagent a separate module and restrict its tests to that module to avoid interference.";
const APPROVAL_UNAVAILABLE: &str = "Implementation cannot start";
const PREPARE_TIMED_OUT: &str = "session operation timed out";
const NO_PLAN: &str = "the agent works on no plan";
pub(crate) const NOT_SUBMITTED: &str = "The plan was not submitted, try again";
const IMPLEMENTATION_CORRELATION: &str = "plan-implementation";
const PREPARE_TIMEOUT: Duration = Duration::from_secs(30);

/// An agent whose plan the user edits, until the channel closes.
type PlanEdit = (AgentId, flume::Receiver<Infallible>);

/// The user's edits of plans that are not saved yet.
#[derive(Clone, Default)]
pub(crate) struct PlanEdits(Arc<Mutex<Vec<PlanEdit>>>);

impl PlanEdits {
    /// The edit runs until the sender is dropped.
    pub(crate) fn begin(&self, agent: AgentId) -> flume::Sender<Infallible> {
        let (edit, ended) = flume::bounded(0);
        let mut edits = self.0.lock_unpoisoned();
        edits.retain(|(_, ended)| !ended.is_disconnected());
        edits.push((agent, ended));
        edit
    }

    /// Resolves once the edits of {agent}'s plan that run now are over.
    pub(crate) fn ended(&self, agent: AgentId) -> impl Future<Output = ()> + Send + use<> {
        let running: Vec<_> = self
            .0
            .lock_unpoisoned()
            .iter()
            .filter(|(edited, _)| *edited == agent)
            .map(|(_, ended)| ended.clone())
            .collect();
        async move {
            for ended in running {
                let _ = ended.recv_async().await;
            }
        }
    }
}

/// A session that implements a plan, until somebody opens it.
pub struct LinkedSession {
    pub session: StoredSession,
    pub provider: PreparedProvider,
}

#[derive(Clone, Default)]
pub struct LinkedSessions(Arc<Mutex<HashMap<MakimaId, LinkedSession>>>);

impl LinkedSessions {
    pub(crate) fn take(&self, id: MakimaId) -> Option<LinkedSession> {
        self.0.lock_unpoisoned().remove(&id)
    }

    pub(crate) fn keep(&self, linked: LinkedSession) -> MakimaId {
        let id = linked.session.id;
        self.0.lock_unpoisoned().insert(id, linked);
        id
    }
}

/// What an approval came to, and the turn that waits until its client was
/// told.
pub(crate) struct Approval {
    pub(crate) approved: Approved,
    pub(crate) turn: Option<HeldTurn>,
}

impl From<Approved> for Approval {
    fn from(approved: Approved) -> Self {
        Self {
            approved,
            turn: None,
        }
    }
}

/// Dropping it starts the turn, so nobody can hang it by going away.
pub(crate) struct HeldTurn {
    idle: ActorIdleGuard,
    ticket: TurnTicket,
    target: AgentRef,
}

impl Drop for HeldTurn {
    fn drop(&mut self) {
        if let Err(error) = self.idle.allow_turn(&self.ticket) {
            tracing::warn!(agent = %self.target.id(), %error, "an implementation did not start");
            if let Ok(actor) = self.target.actor() {
                let _ = actor.cancel_turn(self.ticket.turn_id());
            }
        }
    }
}

/// Everything an approval holds on to before anything waits.
struct Reserved {
    target: AgentRef,
    params: ApproveParams,
    path: PathBuf,
    root: bool,
    linked: bool,
    source: ActorSourceSnapshot,
    permissions: PermissionSnapshot,
    staged: Option<PlanEntry>,
    mode: ModeDef,
    idle: ActorIdleGuard,
    operation: PreparedOperationTicket,
    publication: CheckpointPublication,
    mutation: ConfigMutation,
}

struct Prepared {
    reserved: Reserved,
    plan: PlanContent,
    prompt: String,
    transaction: PreparedTransaction,
    linked: Option<EffectiveAgentConfig>,
    defaults: Option<DefaultsChoice>,
}

impl SessionControl {
    /// Keeps {target} idle at once. The future implements its plan, unless
    /// {cancel} fires before that is saved.
    pub(crate) fn approve_plan(
        &self,
        target: AgentRef,
        params: ApproveParams,
        edits: impl Future<Output = ()> + Send + 'static,
        cancel: CancelToken,
    ) -> Result<impl Future<Output = Result<Approval, String>> + Send + 'static, String> {
        let reserved = self.reserve_approval(target, params)?;
        let control = self.clone();
        Ok(async move {
            let publication = reserved.publication.clone();
            let _registration = cancel.register_publication(&publication);
            let preparing = or(control.prepare_approval(reserved, edits), async {
                smol::Timer::after(PREPARE_TIMEOUT).await;
                Err(PREPARE_TIMED_OUT.to_owned())
            });
            let Ok(prepared) = cancel.race(preparing).await else {
                return Ok(Approved::Cancelled.into());
            };
            let prepared = prepared?;
            control.check_unchanged(&prepared.reserved)?;
            let deadline = (control.checkpoint_deadline)();
            let mut committing = Box::pin(control.commit_approval(prepared));
            let committed = or(async { Some(committing.as_mut().await) }, async {
                deadline.await;
                None
            })
            .await;
            match committed {
                Some(result) => result,
                None if publication.cancel() => {
                    let _ = committing.await;
                    Err(APPROVAL_CHECKPOINT_TIMEOUT.into())
                }
                None => committing.await,
            }
        })
    }

    fn reserve_approval(
        &self,
        target: AgentRef,
        params: ApproveParams,
    ) -> Result<Reserved, String> {
        let manager = target.manager();
        if self.lifetime.is_cancelled() || manager.plugin_session().is_none() {
            return Err(APPROVAL_LOCK_LOST.into());
        }
        let idle = manager
            .prepare_idle_subtree(target.id())
            .map_err(idle_error_message)?;
        let actor = target.actor().map_err(message)?;
        let template = self.orchestration.template(&target)?;
        let mode = template.modes.current(&AgentMode::Build);
        actor
            .validate_mode_change(&AgentMode::Build, &mode)
            .map_err(message)?;
        let source = idle.source_snapshot().map_err(message)?;
        let path = source
            .config
            .config
            .mode
            .plan_path()
            .ok_or(APPROVAL_CHANGED)?
            .to_path_buf();
        let root = target.snapshot().map_err(message)?.parent_id.is_none();
        let linked = params.clear_context && root;
        let sender = root
            .then(|| self.events.upgrade())
            .flatten()
            .map(EventSender::new);
        let operation = idle
            .reserve_prepared_operation((!linked).then(|| PreparedTurn {
                input: AgentInput::new(String::new(), Vec::new()),
                event_sender: sender,
                correlation: IMPLEMENTATION_CORRELATION.into(),
            }))
            .map_err(message)?;
        let publication = CheckpointPublication::default();
        operation
            .register_publication(&publication)
            .map_err(message)?;
        let mutation = if root {
            self.coordinator
                .reserve_transaction(publication.clone())
                .map_err(message)?
                .into_config_mutation()
        } else {
            self.orchestration
                .reserve_config_mutation(&target, publication.clone())
                .map_err(message)?
        };
        Ok(Reserved {
            permissions: self.coordinator.permissions().map_err(message)?.snapshot(),
            staged: staged(&target, &path),
            target,
            params,
            path,
            root,
            linked,
            source,
            mode,
            idle,
            operation,
            publication,
            mutation,
        })
    }

    async fn prepare_approval(
        &self,
        reserved: Reserved,
        edits: impl Future<Output = ()>,
    ) -> Result<Prepared, String> {
        edits.await;
        let Reserved {
            target,
            params,
            path,
            root,
            linked,
            source,
            mode,
            operation,
            ..
        } = &reserved;
        let config = &source.config.config;
        let absolute = config.context.cwd().join(path);
        let plan = smol::unblock(move || read_plan(&absolute)).await?;
        let prompt = implementation_prompt(&plan, params.parallel);
        if !linked {
            operation
                .replace_turn_input(AgentInput::new(prompt.clone(), Vec::new()))
                .map_err(message)?;
        }
        let policy = self.orchestration.template(target)?.model_policy;
        let patch = prepare_selection(&params.selection, &policy, &self.prepare_model)
            .await
            .map_err(message)?;
        let (change, linked) = if *linked {
            let mut stored = stored_agent_config(config, Default::default()).map_err(message)?;
            let prepared = patch.model.unwrap_or_else(|| PreparedProvider {
                model: config.model.clone(),
                provider: Arc::clone(&config.provider),
            });
            if patch.fast == Some(true) && !prepared.model.supports_fast() {
                return Err(SessionOptionError::FastUnsupported.to_string());
            }
            if patch.thinking.is_some_and(|thinking| thinking.is_enabled())
                && prepared.model.supports_thinking() != Some(true)
            {
                return Err(SessionOptionError::ThinkingUnsupported.to_string());
            }
            stored.model = prepared.model.id.clone();
            if let Some(thinking) = patch.thinking {
                stored.thinking = Some(thinking.into());
            }
            if let Some(fast) = patch.fast {
                stored.fast = fast;
            }
            let mode = (AgentMode::Build, mode.clone());
            let config =
                EffectiveAgentConfig::from_stored(&stored, prepared, mode).map_err(message)?;
            (None, Some(config))
        } else {
            let change = ConfigChange::PatchAndMode {
                patch,
                mode: AgentMode::Build,
                mode_def: mode.clone(),
            };
            (Some(change), None)
        };
        let defaults = root
            .then_some(&self.coordinator)
            .and_then(SessionCoordinatorHandle::order_default_choice);
        operation.resolve(change).map_err(message)?;
        operation.wait_ready().await.map_err(message)?;
        let edit =
            plan_state::approval_edit(target, path, plan.content.clone(), params.selection.clone())
                .map_err(message)?;
        let ready = operation.ready_config().map_err(message)?;
        let (mutation, reserved) = reserved.take_mutation();
        let mut transaction = mutation(ready, publication_claim()).map_err(message)?;
        transaction.history_changed = reserved.params.clear_context && !reserved.linked;
        Ok(Prepared {
            transaction: transaction.with_state_edit(edit),
            reserved,
            plan,
            prompt,
            linked,
            defaults,
        })
    }

    /// Nobody else may have touched what the user approved meanwhile.
    fn check_unchanged(&self, reserved: &Reserved) -> Result<(), String> {
        let before = &reserved.source.config;
        let now = reserved
            .idle
            .source_snapshot()
            .map_err(|_| APPROVAL_CHANGED)?
            .config;
        let permissions = self.coordinator.permissions().map_err(message)?.snapshot();
        let unchanged = now.identity == before.identity
            && now.generation == before.generation
            && Arc::ptr_eq(&now.config, &before.config)
            && permissions.yolo == reserved.permissions.yolo
            && permissions.stored_rules() == reserved.permissions.stored_rules()
            && staged(&reserved.target, &reserved.path) == reserved.staged;
        unchanged.then_some(()).ok_or(APPROVAL_CHANGED.into())
    }

    async fn commit_approval(&self, prepared: Prepared) -> Result<Approval, String> {
        let Prepared {
            reserved:
                Reserved {
                    target,
                    params,
                    root,
                    linked: in_new_session,
                    source,
                    permissions,
                    idle,
                    operation,
                    ..
                },
            plan,
            prompt,
            transaction,
            linked,
            defaults,
        } = prepared;
        let run = operation.presentation_id();
        if !in_new_session {
            operation.set_turn_displayed(true).map_err(message)?;
        }
        let last_message = source.history.ids.last().copied();
        let replacement = transaction
            .history_changed
            .then(|| HistorySnapshot::<Message> {
                epoch: source.history.epoch.wrapping_add(1),
                compacted: false,
                conversation: None,
                messages: Arc::default(),
                ids: Arc::default(),
                covered: last_message,
                retained: Arc::default(),
            });
        let (idle, committed, _) = idle
            .commit_prepared_transaction_held(operation, replacement, transaction)
            .await
            .map_err(message)?;
        let config = linked.as_ref().unwrap_or(&*committed.config.config);
        let model = config.model.id.clone();
        let record = || {
            if root {
                self.orchestration.catalog().record(&model);
            }
        };
        if let Some(choice) = defaults {
            choice.save(
                config,
                params.model_picked || params.selection.model_id().is_some(),
                params.selection.settings.thinking.is_some(),
            );
        }
        if let Some(config) = linked {
            let parent = ParentLink {
                session: self.coordinator.session_id(),
                message: last_message,
            };
            let session = self.link_session(&config, &params, &permissions, parent, &prompt)?;
            record();
            let provider = PreparedProvider {
                model: config.model.clone(),
                provider: Arc::clone(&config.provider),
            };
            return Ok(Approved::Linked {
                session: self.linked.keep(LinkedSession { session, provider }),
                draft: prompt,
            }
            .into());
        }
        let ticket = committed.ticket.ok_or(APPROVAL_CHANGED)?;
        record();
        Ok(Approval {
            approved: Approved::Implementing(Implementation {
                run,
                path: plan.path,
                content: plan.content,
                prompt,
            }),
            turn: Some(HeldTurn {
                idle,
                ticket,
                target,
            }),
        })
    }

    fn link_session(
        &self,
        config: &EffectiveAgentConfig,
        params: &ApproveParams,
        permissions: &PermissionSnapshot,
        parent: ParentLink,
        draft: &str,
    ) -> Result<StoredSession, String> {
        let cwd = config.context.cwd().to_string_lossy();
        let mut session = StoredSession::new(config.model.id.clone(), &cwd);
        session.set_parent(Some(parent));
        session.meta.yolo = permissions.yolo;
        session.meta.session_rules = permissions.stored_rules();
        let mut options = self.coordinator.read().options().config_values();
        if params.selection.model_id().is_some() || params.selection.settings.fast.is_some() {
            options.pending_fast_model = None;
        }
        session.meta.session_options = options.values.clone();
        session.meta.input_draft = Some(draft.to_owned());
        session.bind_root_id(AgentId::generate()).map_err(message)?;
        session
            .resolve_legacy_config(stored_agent_config(config, options).map_err(message)?)
            .map_err(message)?;
        Ok(session)
    }
}

impl Reserved {
    /// The mutation runs once, and the rest is still needed after it.
    fn take_mutation(mut self) -> (ConfigMutation, Self) {
        let spent: ConfigMutation = Box::new(|_, _| Err(APPROVAL_CHANGED.into()));
        (mem::replace(&mut self.mutation, spent), self)
    }
}

fn staged(target: &AgentRef, path: &Path) -> Option<PlanEntry> {
    let projection = target.manager().journal().projection();
    plan_state::saved_plan(&projection, target.id(), path)
}

fn message(error: impl Display) -> String {
    error.to_string()
}

fn idle_error_message(error: ManagerError) -> String {
    match error {
        ManagerError::BusySubtree(_) => APPROVAL_BUSY.into(),
        error => format!("{APPROVAL_UNAVAILABLE}: {error}."),
    }
}

/// Reads the plan that {target} works on, wherever its path starts from. One
/// that the user {submits} is ready for review from then on.
pub(crate) fn plan_of(
    target: &AgentRef,
    submits: bool,
) -> Result<impl Future<Output = Result<PlanContent, String>> + Send + 'static, String> {
    let config = target.effective_config().map_err(message)?.ok_or(NO_PLAN)?;
    let path = config.mode.plan_path().ok_or(NO_PLAN)?.to_path_buf();
    let absolute = config.context.cwd().join(&path);
    let submitted = submits.then(|| target.clone());
    Ok(async move {
        let read = smol::unblock(move || read_plan(&absolute)).await?;
        if let Some(target) = submitted.filter(|_| !read.content.trim().is_empty()) {
            plan_state::mark_submitted(&target, &path, &read.content)
                .map_err(|error| format!("{NOT_SUBMITTED}: {error}"))?;
        }
        Ok(PlanContent {
            path: path.display().to_string(),
            ..read
        })
    })
}

fn read_plan(path: &Path) -> Result<PlanContent, String> {
    let content = fs::read_to_string(path)
        .map_err(|error| format!("Could not read plan {}: {error}", path.display()))?;
    Ok(PlanContent {
        path: path.display().to_string(),
        content,
    })
}

pub fn implementation_prompt(plan: &PlanContent, parallel: bool) -> String {
    let PlanContent { path, content } = plan;
    let parallel = if parallel {
        IMPLEMENT_PARALLEL_HINT
    } else {
        ""
    };
    format!(
        "Implement the approved plan below, captured from `{path}`. Use this captured content, not a later revision of the file.{parallel}\n\n{content}"
    )
}

#[cfg(test)]
mod tests {
    use std::fs;

    use futures_lite::future::{block_on, poll_once};
    use makima_agent::AgentId;
    use test_case::test_case;

    use super::{IMPLEMENT_PARALLEL_HINT, PlanEdits, implementation_prompt, read_plan};

    const PLAN: &str = "Implement the selected design.";
    const PLAN_FILE: &str = "plan.md";

    #[test_case(false; "sequential")]
    #[test_case(true; "parallel")]
    fn captures_absolute_plan_content(parallel: bool) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(PLAN_FILE);
        fs::write(&path, PLAN).unwrap();
        let plan = read_plan(&path).unwrap();
        assert_eq!(plan.content, PLAN);
        assert_eq!(plan.path, path.display().to_string());
        let prompt = implementation_prompt(&plan, parallel);
        assert!(prompt.contains(&plan.path));
        assert_eq!(prompt.contains(IMPLEMENT_PARALLEL_HINT), parallel);
    }

    #[test]
    fn missing_plan_is_an_error_not_empty_content() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(PLAN_FILE);
        let error = read_plan(&path).unwrap_err();
        assert!(error.contains(&path.display().to_string()));
    }

    #[test]
    fn an_agent_waits_for_all_edits_of_its_own_plan() {
        let edits = PlanEdits::default();
        let (agent, other) = (AgentId::generate(), AgentId::generate());
        let (first, second) = (edits.begin(agent), edits.begin(agent));
        let mut ended = Box::pin(edits.ended(agent));
        assert!(block_on(poll_once(edits.ended(other))).is_some());
        drop(first);
        assert!(block_on(poll_once(ended.as_mut())).is_none());
        drop(second);
        assert!(block_on(poll_once(ended)).is_some());
    }
}
