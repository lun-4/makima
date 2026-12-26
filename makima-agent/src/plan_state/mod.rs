use crate::AgentRef;
use crate::ModeRegistry;
use crate::journal::SessionJournalSnapshot;
use crate::modes::{self, ModeError, ModeId, RestoredMode};
use crate::state::{
    StateAccess, StateEdit, StateError, StateRevision, StateScope, StateSlot, StateSlotSpec,
};
use makima_domain::ModelSelectionPatch;
use makima_domain::id::AgentId;
use makima_storage::session_state::StoredModeSnapshot;
use makima_storage::{
    plans::ApprovedPlan, plans::PLAN_STATE_KEY, plans::PLAN_STATE_VERSION, plans::PlanEntry,
    plans::PlanSlot, session_state::SessionStateView,
};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

const APPROVED_SHA_MISMATCH: &str = "Approved plan content does not match its SHA256";
const PLAN_PATH_MISMATCH: &str = "Plan slot path does not match the active Plan configuration";

mod path;
#[cfg(test)]
mod tests;

use path::restore_approved_file;
#[cfg(not(unix))]
use path::validate_legacy_plan_path;

pub fn slot(access: &StateAccess) -> Result<StateSlot<PlanSlot>, StateError> {
    access.journal().register_state(StateSlotSpec {
        key: PLAN_STATE_KEY.into(),
        scope: StateScope::Session,
        version: PLAN_STATE_VERSION,
    })
}

/// What {projection} keeps of {agent}'s plan, unless that is another one than
/// {path}.
pub fn saved_plan(
    projection: &SessionJournalSnapshot,
    agent: AgentId,
    path: &Path,
) -> Option<PlanEntry> {
    let stored = projection.plugin(None, PLAN_STATE_KEY)?;
    if stored.version != PLAN_STATE_VERSION {
        return None;
    }
    let mut plans: PlanSlot = serde_json::from_value(stored.value?).ok()?;
    plans
        .remove(&agent)
        .filter(|entry| projects_same_plan(projection, agent, &entry.path, path))
}

fn same_plan_path(access: &StateAccess, stored: &Path, requested: &Path) -> bool {
    let projection = access.journal().projection();
    projects_same_plan(&projection, access.target(), stored, requested)
}

fn projects_same_plan(
    projection: &SessionJournalSnapshot,
    agent: AgentId,
    stored: &Path,
    requested: &Path,
) -> bool {
    if stored == requested {
        return true;
    }
    let Ok(view) = projection.fold() else {
        return false;
    };
    match (
        resolved_plan_path(&view, agent, stored),
        resolved_plan_path(&view, agent, requested),
    ) {
        (Ok(stored), Ok(requested)) => stored == requested,
        _ => false,
    }
}

pub fn allocation_edit(target: &AgentRef, path: &Path) -> Result<Option<StateEdit>, StateError> {
    allocation_edit_with_access(&target.state_access(), path)
}

pub(crate) fn allocation_edit_with_access(
    access: &StateAccess,
    path: &Path,
) -> Result<Option<StateEdit>, StateError> {
    let slot = slot(access)?;
    let current = slot.get(access)?;
    let mut plans = current.value.unwrap_or_default();
    if plans
        .get(&access.target())
        .is_some_and(|entry| same_plan_path(access, &entry.path, path))
    {
        return Ok(None);
    }
    plans.insert(
        access.target(),
        PlanEntry {
            path: path.to_path_buf(),
            written: false,
            approved: None,
            staged_model: None,
            model_picked: false,
        },
    );
    slot.edit(access, Some(plans), Some(current.revision))
        .map(Some)
}

pub fn approval_edit(
    target: &AgentRef,
    path: &Path,
    content: String,
    selection: ModelSelectionPatch,
) -> Result<StateEdit, StateError> {
    let access = target.state_access();
    let slot = slot(&access)?;
    let current = slot.get(&access)?;
    let mut plans = current.value.unwrap_or_default();
    let mut entry = plans.remove(&target.id()).unwrap_or_else(|| PlanEntry {
        path: path.to_path_buf(),
        written: true,
        approved: None,
        staged_model: None,
        model_picked: false,
    });
    if !same_plan_path(&access, &entry.path, path) {
        return Err(StateError::Conflict);
    }
    entry.written = true;
    entry.approved = Some(ApprovedPlan {
        sha256: content_sha256(&content),
        content,
    });
    entry.staged_model = (!selection.is_empty()).then_some(selection);
    plans.insert(target.id(), entry);
    slot.edit(&access, Some(plans), Some(current.revision))
}

pub fn set_written(
    target: &AgentRef,
    path: &Path,
    written: bool,
) -> Result<StateRevision, StateError> {
    set_written_with_access(&target.state_access(), path, written)
}

pub(crate) fn set_written_with_access(
    access: &StateAccess,
    path: &Path,
    written: bool,
) -> Result<StateRevision, StateError> {
    update_entry(access, path, |entry| {
        entry.written = written;
        entry.approved = None;
    })
}

/// Marks the {plan} at {path} as ready for review. A plan that is marked keeps
/// its entry, which an approval may be using, unless another text was approved:
/// a restart would write that one over the file.
pub fn mark_submitted(target: &AgentRef, path: &Path, plan: &str) -> Result<(), StateError> {
    let access = target.state_access();
    let marked = slot(&access)?.get(&access)?.value.is_some_and(|plans| {
        plans.get(&target.id()).is_some_and(|entry| {
            entry.written
                && same_plan_path(&access, &entry.path, path)
                && entry
                    .approved
                    .as_ref()
                    .is_none_or(|approved| approved.sha256 == content_sha256(plan))
        })
    });
    if marked {
        return Ok(());
    }
    set_written(target, path, true).map(drop)
}

pub fn set_staged_model(
    target: &AgentRef,
    path: &Path,
    selection: ModelSelectionPatch,
    model_picked: bool,
) -> Result<StateRevision, StateError> {
    update_entry(&target.state_access(), path, |entry| {
        entry.staged_model = (!selection.is_empty()).then_some(selection);
        entry.model_picked = model_picked;
    })
}

fn update_entry(
    access: &StateAccess,
    path: &Path,
    update: impl FnOnce(&mut PlanEntry),
) -> Result<StateRevision, StateError> {
    let slot = slot(access)?;
    let current = slot.get(access)?;
    let mut plans = current.value.unwrap_or_default();
    let entry = plans.entry(access.target()).or_insert_with(|| PlanEntry {
        path: path.to_path_buf(),
        written: false,
        approved: None,
        staged_model: None,
        model_picked: false,
    });
    if !same_plan_path(access, &entry.path, path) {
        return Err(StateError::Conflict);
    }
    update(entry);
    slot.set(access, plans, Some(current.revision))
}

pub fn plan_entries(view: &SessionStateView) -> Result<PlanSlot, String> {
    let Some(stored) = view
        .scopes
        .get(&None)
        .and_then(|scope| scope.plugins.get(PLAN_STATE_KEY))
    else {
        return Ok(PlanSlot::default());
    };
    if stored.version != PLAN_STATE_VERSION {
        return Err(format!("Unsupported plan state version {}", stored.version));
    }
    stored.value.clone().map_or_else(
        || Ok(PlanSlot::default()),
        |value| {
            serde_json::from_value(value).map_err(|error| format!("Invalid plan state: {error}"))
        },
    )
}

/// The plan file that {agent} goes on with, by its saved configuration or,
/// from before sessions had one, by its plan entry.
pub fn working_plan(view: &SessionStateView, agent: AgentId) -> Option<PathBuf> {
    let config = view
        .scopes
        .get(&Some(agent))
        .and_then(|scope| scope.config.as_ref());
    match config {
        Some(config) => (ModeId::parse(&config.mode.id) == ModeId::Plan)
            .then(|| config.mode.restrict_write_to.clone())
            .flatten(),
        None => {
            let mut entries = plan_entries(view).unwrap_or_default();
            entries.remove(&agent).map(|entry| entry.path)
        }
    }
}

pub fn content_sha256(content: &str) -> String {
    format!("{:x}", Sha256::digest(content.as_bytes()))
}

pub fn restore_plan_file(entry: &PlanEntry) -> Result<(), String> {
    if !entry.path.is_absolute() {
        return Err("Relative plan paths require the stored agent working directory".into());
    }
    let Some(approved) = &entry.approved else {
        #[cfg(not(unix))]
        if entry.written {
            validate_legacy_plan_path(&entry.path, false).map_err(|error| error.to_string())?;
        }
        if entry.written && !entry.path.is_file() {
            return Err("Written plan file is missing or is not a regular file".into());
        }
        return Ok(());
    };
    if content_sha256(&approved.content) != approved.sha256 {
        return Err(APPROVED_SHA_MISMATCH.into());
    }
    restore_approved_file(&entry.path, approved.content.as_bytes())
        .map_err(|error| error.to_string())
}

pub fn resolved_plan_path(
    view: &SessionStateView,
    agent: AgentId,
    path: &Path,
) -> Result<PathBuf, String> {
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    let cwd = view
        .scopes
        .get(&Some(agent))
        .and_then(|scope| scope.config.as_ref())
        .map(|config| Path::new(&config.cwd))
        .filter(|cwd| cwd.is_absolute())
        .ok_or_else(|| {
            "Relative plan path has no absolute stored agent working directory".to_owned()
        })?;
    Ok(cwd.join(path))
}

fn project_plan_entry(
    view: &SessionStateView,
    agent: AgentId,
    entry: &PlanEntry,
    snapshot: Option<&StoredModeSnapshot>,
) -> Result<(), String> {
    let path = validated_plan_path(view, agent, entry, snapshot)?;
    let mut projection = entry.clone();
    projection.path = path;
    restore_plan_file(&projection)
}

pub(crate) fn validated_plan_path(
    view: &SessionStateView,
    agent: AgentId,
    entry: &PlanEntry,
    snapshot: Option<&StoredModeSnapshot>,
) -> Result<PathBuf, String> {
    let path = resolved_plan_path(view, agent, &entry.path)?;
    if let Some(snapshot) = snapshot.filter(|snapshot| snapshot.id == ModeId::Plan.key()) {
        let configured = snapshot
            .restrict_write_to
            .as_deref()
            .ok_or_else(|| "Active Plan configuration has no plan path".to_owned())?;
        if resolved_plan_path(view, agent, configured)? != path {
            return Err(PLAN_PATH_MISMATCH.into());
        }
    }
    Ok(path)
}

pub fn prepare_restore_for_agent(
    view: &SessionStateView,
    agent: AgentId,
    snapshot: &StoredModeSnapshot,
    registry: &ModeRegistry,
) -> Result<RestoredMode, ModeError> {
    prepare_restore_for_agent_with(view, agent, snapshot, registry, |entry| {
        project_plan_entry(view, agent, entry, Some(snapshot))
    })
}

fn prepare_restore_for_agent_with(
    view: &SessionStateView,
    agent: AgentId,
    snapshot: &StoredModeSnapshot,
    registry: &ModeRegistry,
    project: impl FnOnce(&PlanEntry) -> Result<(), String>,
) -> Result<RestoredMode, ModeError> {
    let projection = plan_entries(view).and_then(|plans| {
        let Some(entry) = plans.get(&agent) else {
            return if snapshot.id == ModeId::Plan.key() {
                Err("Active Plan configuration has no plan slot entry".into())
            } else {
                Ok(())
            };
        };
        project(entry)
    });
    if let Err(error) = projection {
        return Ok(modes::read_only_fallback(format!(
            "Cannot restore plan file: {error}"
        )));
    }
    let mut snapshot = snapshot.clone();
    if snapshot.id == ModeId::Plan.key()
        && let Some(path) = snapshot.restrict_write_to.as_deref()
    {
        match resolved_plan_path(view, agent, path) {
            Ok(path) => snapshot.restrict_write_to = Some(path),
            Err(error) => {
                return Ok(modes::read_only_fallback(format!(
                    "Cannot restore plan file: {error}"
                )));
            }
        }
    }
    modes::prepare_restore(&snapshot, registry)
}
