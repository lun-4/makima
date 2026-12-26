use std::collections::HashMap;
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use event_listener::Event;
use makima_config::{
    DefaultEffect, Effect, FILE_WRITE_TOOLS, PermissionRule, PermissionTarget, PermissionsConfig,
    ProjectConfig, ToolKey, ToolKeyParseError, append_permission_rule,
};
use makima_domain::LockExt;
use makima_storage::checkpoint::CheckpointPublication;
use makima_storage::session_state::StateChange;
use makima_storage::sessions::{StoredEffect, StoredRule};
use thiserror::Error;
use tracing::{info, warn};

mod scope;

use scope::{fold_command_head, rule_matches_scope};
pub use scope::{
    generalized_scopes, is_universal_scope, normalize_scope_path, physical_boundary_check,
    scope_matches,
};

use crate::calls::{CallRef, CallScope};
use crate::journal::{
    JournalChange, JournalCommit, JournalError, JournalIncarnation, SessionJournal,
};
use crate::session::PendingAnswer;
use crate::tools::{
    BASH_TOOL_NAME, PermissionScopes, TASK_SPAWN_TOOL_NAME, ToolContext, is_file_write_tool,
};
use crate::{AgentEvent, EventSender, Post, PostLevel};

pub const DEFAULT_DENY_GUIDANCE: &str =
    "Do not retry. Try a different approach or ask the user for guidance.";

/// Tests assert on this exact prefix; a wording tweak here updates them in one place.
pub const PERMISSION_DENIED_PREFIX: &str = "Permission denied for";

fn builtin_rules(cwd: &Path) -> Vec<PermissionRule> {
    let cwd_glob = format!(
        "{}/**",
        makima_storage::paths::canonicalize_clean(cwd).display()
    );
    let allow = |tool: &str, scope: &str| PermissionRule {
        tool: ToolKey::native(tool),
        scope: Some(scope.into()),
        effect: Effect::Allow,
    };
    let mut rules: Vec<PermissionRule> = FILE_WRITE_TOOLS
        .iter()
        .map(|tool| allow(tool, &cwd_glob))
        .collect();
    rules.push(allow(TASK_SPAWN_TOOL_NAME, "*"));
    rules
}

pub const BOUNDARY_UNVERIFIABLE_PREFIX: &str = "Cannot verify project boundary for";

/// Whether the builtin defaults treat `tool` specially. File write tools get
/// the cwd allow and the plan mode allow, `task_spawn` gets a blanket allow, and an
/// "allow always" for `bash` is stored under the first word of the command.
/// Rules are keyed by name alone, so a plugin taking one of these names
/// inherits all of it.
pub fn carries_builtin_defaults(tool: &str) -> bool {
    is_file_write_tool(tool) || matches!(tool, TASK_SPAWN_TOOL_NAME | BASH_TOOL_NAME)
}

#[derive(Debug)]
pub enum PermissionCheck {
    Allowed,
    Denied,
    NeedsPrompt {
        tool: ToolKey,
        scopes: Vec<String>,
        force_prompt: bool,
    },
}

#[derive(Debug, Error)]
pub enum PermissionError {
    #[error("{PERMISSION_DENIED_PREFIX} `{tool}` ({scope}). {guidance}")]
    Denied {
        tool: ToolKey,
        scope: String,
        guidance: String,
    },
    #[error("tool moved to the background before permission was answered")]
    Moved,
}

impl PermissionError {
    /// The refusal without the scope, which quotes the call as the input hooks
    /// left it.
    pub(crate) fn without_scope(&self) -> String {
        match self {
            Self::Denied { tool, guidance, .. } => {
                format!("{PERMISSION_DENIED_PREFIX} `{tool}`. {guidance}")
            }
            Self::Moved => self.to_string(),
        }
    }
}

#[derive(Debug, Error)]
pub enum PermissionDecisionError {
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error(
        "Could not save the permission rule for {tool} ({scope}); the rule still applies in this session: {message}"
    )]
    Config {
        tool: ToolKey,
        scope: String,
        message: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionAnswer {
    AllowOnce,
    AllowSession,
    AllowAlwaysProject,
    AllowAlwaysLocal,
    AllowAlwaysGlobal,
    Deny,
    DenyWithGuidance(String),
    DenyAlwaysProject,
    DenyAlwaysLocal,
    DenyAlwaysGlobal,
}

impl PermissionAnswer {
    pub fn is_allow(&self) -> bool {
        matches!(
            self,
            Self::AllowOnce
                | Self::AllowSession
                | Self::AllowAlwaysProject
                | Self::AllowAlwaysLocal
                | Self::AllowAlwaysGlobal
        )
    }

    pub fn encode(&self) -> String {
        match self {
            Self::AllowOnce => "allow".to_string(),
            Self::AllowSession => "allow_session".to_string(),
            Self::AllowAlwaysProject => "allow_always_project".to_string(),
            Self::AllowAlwaysLocal => "allow_always_local".to_string(),
            Self::AllowAlwaysGlobal => "allow_always_global".to_string(),
            Self::Deny => "deny".to_string(),
            Self::DenyWithGuidance(g) => format!("deny:{g}"),
            Self::DenyAlwaysProject => "deny_always_project".to_string(),
            Self::DenyAlwaysLocal => "deny_always_local".to_string(),
            Self::DenyAlwaysGlobal => "deny_always_global".to_string(),
        }
    }

    pub fn decode(s: &str) -> Option<Self> {
        match s {
            "allow" => Some(Self::AllowOnce),
            "allow_session" => Some(Self::AllowSession),
            "allow_always_project" => Some(Self::AllowAlwaysProject),
            "allow_always_local" => Some(Self::AllowAlwaysLocal),
            "allow_always_global" => Some(Self::AllowAlwaysGlobal),
            "deny" => Some(Self::Deny),
            "deny_always_project" => Some(Self::DenyAlwaysProject),
            "deny_always_local" => Some(Self::DenyAlwaysLocal),
            "deny_always_global" => Some(Self::DenyAlwaysGlobal),
            _ if s.starts_with("deny:") => {
                let guidance = s.strip_prefix("deny:").unwrap();
                if guidance.is_empty() {
                    Some(Self::Deny)
                } else {
                    Some(Self::DenyWithGuidance(guidance.to_string()))
                }
            }
            _ => None,
        }
    }

    pub fn guidance(&self) -> Option<&str> {
        match self {
            Self::DenyWithGuidance(g) => Some(g),
            _ => None,
        }
    }
}

/// Permission rules declared by Lua plugins via
/// `makima.api.register_permission_rule`, keyed by plugin name. Shared between
/// the Lua runtime (writer, on plugin load/unload) and every
/// [`PermissionManager`] (reader).
#[derive(Default)]
pub struct PluginRuleStore(Mutex<HashMap<Arc<str>, Vec<PermissionRule>>>);

impl PluginRuleStore {
    fn lock(&self) -> MutexGuard<'_, HashMap<Arc<str>, Vec<PermissionRule>>> {
        let guard = self.0.lock_unpoisoned();
        if self.0.is_poisoned() {
            warn!("plugin rule mutex was poisoned, recovering");
        }
        guard
    }

    /// An empty `rules` removes the entry, so a reload that registers
    /// nothing clears the stale rules.
    pub fn replace(&self, plugin: &str, rules: Vec<PermissionRule>) {
        let mut map = self.lock();
        if rules.is_empty() {
            map.remove(plugin);
        } else {
            map.insert(Arc::from(plugin), rules);
        }
    }

    pub fn remove(&self, plugin: &str) {
        self.lock().remove(plugin);
    }

    pub fn snapshot(&self) -> Vec<PermissionRule> {
        self.lock().values().flatten().cloned().collect()
    }
}

#[derive(Debug, Clone, Default)]
pub struct PermissionSnapshot {
    pub rules: Vec<PermissionRule>,
    pub yolo: Option<bool>,
}

impl PermissionSnapshot {
    pub fn from_stored(
        rules: &[StoredRule],
        yolo: Option<bool>,
    ) -> Result<Self, ToolKeyParseError> {
        Ok(Self {
            rules: rules
                .iter()
                .map(|rule| {
                    Ok(PermissionRule {
                        tool: ToolKey::parse(&rule.tool)?,
                        scope: rule.scope.clone(),
                        effect: match rule.effect {
                            StoredEffect::Allow => Effect::Allow,
                            StoredEffect::Deny => Effect::Deny,
                        },
                    })
                })
                .collect::<Result<_, ToolKeyParseError>>()?,
            yolo,
        })
    }

    pub fn stored_rules(&self) -> Vec<StoredRule> {
        self.rules
            .iter()
            .map(|rule| StoredRule {
                tool: rule.tool.to_string(),
                scope: rule.scope.clone(),
                effect: match rule.effect {
                    Effect::Allow => StoredEffect::Allow,
                    Effect::Deny => StoredEffect::Deny,
                },
            })
            .collect()
    }
}

#[derive(Clone)]
struct PermissionJournal {
    journal: Arc<SessionJournal>,
    incarnation: Option<JournalIncarnation>,
}

#[derive(Default)]
struct SessionPermissions {
    snapshot: PermissionSnapshot,
    binding: Option<PermissionJournal>,
}

pub struct PermissionManager {
    session: Mutex<SessionPermissions>,
    session_changed: Event,
    config_rules: Vec<PermissionRule>,
    builtin_rules: Mutex<Vec<PermissionRule>>,
    seed_yolo: bool,
    default: DefaultEffect,
    tool_defaults: HashMap<ToolKey, DefaultEffect>,
    cwd: Mutex<PathBuf>,
    project_config: ProjectConfig,
    plugin_rules: Arc<PluginRuleStore>,
}

impl PermissionManager {
    pub fn new(
        config: PermissionsConfig,
        cwd: PathBuf,
        project_config: ProjectConfig,
        plugin_rules: Arc<PluginRuleStore>,
    ) -> Self {
        let config_rules = config.rules;
        let builtin_rules = builtin_rules(&cwd);

        // Warn if wildcard deny is present — it blocks ALL tools including builtins.
        let has_wildcard_deny = config_rules
            .iter()
            .any(|r| matches!(r.tool, ToolKey::Wildcard) && r.effect == Effect::Deny);
        if has_wildcard_deny {
            warn!(
                "wildcard deny detected — this blocks ALL tools including \
                 builtins (write/edit/multiedit/task_spawn). Use per-tool rules \
                 instead if you want selective access."
            );
        }
        // Warn if wildcard allow is present — it permits ALL tools including write/edit/task_spawn.
        let has_wildcard_allow = config_rules
            .iter()
            .any(|r| matches!(r.tool, ToolKey::Wildcard) && r.effect == Effect::Allow);
        if has_wildcard_allow {
            warn!(
                "wildcard allow detected — this permits ALL tools including \
                 write/edit/multiedit/task_spawn. Use per-tool rules \
                 instead if you want selective access."
            );
        }

        Self {
            builtin_rules: Mutex::new(builtin_rules),
            session: Mutex::default(),
            session_changed: Event::new(),
            config_rules,
            seed_yolo: config.yolo,
            default: config.default,
            tool_defaults: config.tool_defaults,
            cwd: Mutex::new(cwd),
            project_config,
            plugin_rules,
        }
    }

    /// Fresh manager for a new session runtime: shares config and builtin
    /// rules plus the current yolo state, but owns empty session rules so
    /// restoring one session never clobbers another's grants.
    pub fn fork(&self) -> Self {
        Self {
            session: Mutex::new(SessionPermissions {
                snapshot: PermissionSnapshot {
                    rules: Vec::new(),
                    yolo: self.persisted_yolo(),
                },
                binding: None,
            }),
            session_changed: Event::new(),
            config_rules: self.config_rules.clone(),
            builtin_rules: Mutex::new(self.builtin_rules.lock_unpoisoned().clone()),
            seed_yolo: self.seed_yolo,
            default: self.default,
            tool_defaults: self.tool_defaults.clone(),
            cwd: Mutex::new(self.cwd.lock_unpoisoned().clone()),
            project_config: self.project_config.clone(),
            plugin_rules: Arc::clone(&self.plugin_rules),
        }
    }

    fn session(&self) -> MutexGuard<'_, SessionPermissions> {
        let guard = self.session.lock_unpoisoned();
        if self.session.is_poisoned() {
            warn!("permission mutex was poisoned, recovering");
        }
        guard
    }

    /// The order of the checks below is the policy itself, not an accident of
    /// how it was written: denies first, then yolo, then explicit allows, the
    /// plan file write, and last the defaults. Moving one moves the rules.
    fn check_inner(
        &self,
        tool: &ToolKey,
        scopes: &[&str],
        deny_scopes: &[String],
        force_prompt: bool,
        ignore_command_head_case: bool,
        plan_path: Option<&Path>,
    ) -> PermissionCheck {
        let session = self.session();
        let plugin = self.plugin_rules.snapshot();
        let builtin = self.builtin_rules.lock_unpoisoned();

        let rules = || {
            session
                .snapshot
                .rules
                .iter()
                .chain(&self.config_rules)
                .chain(builtin.iter())
                .chain(&plugin)
        };
        for scope in deny_scopes {
            let folded_scope = ignore_command_head_case.then(|| fold_command_head(scope));
            if rules().any(|rule| {
                rule.effect == Effect::Deny
                    && rule_matches_tool(&rule.tool, tool)
                    && rule_matches_scope(rule, scope, folded_scope.as_deref())
            }) {
                info!(tool = %tool, %scope, "permission denied");
                return PermissionCheck::Denied;
            }
        }

        let mut unclaimed_scopes: Vec<&str> = if force_prompt {
            Vec::new()
        } else {
            Vec::with_capacity(scopes.len())
        };

        for scope in scopes {
            let folded_scope = ignore_command_head_case.then(|| fold_command_head(scope));
            let mut has_allow = false;
            for r in rules() {
                if !rule_matches_tool(&r.tool, tool)
                    || !rule_matches_scope(r, scope, folded_scope.as_deref())
                {
                    continue;
                }
                match r.effect {
                    Effect::Deny => {
                        info!(tool = %tool, scope = %scope, "permission denied");
                        return PermissionCheck::Denied;
                    }
                    Effect::Allow => has_allow = true,
                }
            }

            if has_allow {
                // allow wins for this scope (no deny matched)
            } else if !force_prompt {
                unclaimed_scopes.push(scope);
            }
            // force_prompt: all scopes will be prompted anyway
        }

        if session.snapshot.yolo.unwrap_or(self.seed_yolo) {
            return PermissionCheck::Allowed;
        }

        let pending: Vec<&str> = if force_prompt {
            scopes.to_vec()
        } else {
            unclaimed_scopes
        };

        if pending.is_empty() {
            return PermissionCheck::Allowed;
        }

        // Plan file auto-allow: fires AFTER deny rules have been evaluated.
        // Only triggers if ALL pending scopes match the plan file path.
        // A single non-plan scope means we must prompt for the rest.
        if !force_prompt && !pending.is_empty() {
            let is_plan_write = plan_path.is_some_and(|pp| {
                matches!(tool, ToolKey::Native(name) if is_file_write_tool(name)) && {
                    let cwd = self.cwd.lock_unpoisoned();
                    let normalized_plan = normalize_scope_path(&pp.display().to_string(), &cwd);
                    pending
                        .iter()
                        .all(|s| normalize_scope_path(s, &cwd) == normalized_plan)
                }
            });
            if is_plan_write {
                return PermissionCheck::Allowed;
            }
        }

        let eff = self
            .tool_defaults
            .get(tool)
            .copied()
            .or_else(|| {
                // McpTool falls back to McpServer-level default (Arc clone, ~2ns)
                let server = match tool {
                    ToolKey::McpTool { server, .. } => server,
                    _ => return None,
                };
                self.tool_defaults
                    .get(&ToolKey::McpServer {
                        server: server.clone(),
                    })
                    .copied()
            })
            .unwrap_or(self.default);
        match eff {
            DefaultEffect::Deny => {
                info!(tool = %tool, "denied by default");
                PermissionCheck::Denied
            }
            DefaultEffect::Allow => PermissionCheck::Allowed,
            DefaultEffect::Prompt => PermissionCheck::NeedsPrompt {
                tool: tool.clone(),
                scopes: pending.into_iter().map(|s| s.to_string()).collect(),
                force_prompt,
            },
        }
    }

    pub fn check(&self, tool: &ToolKey, scope: &str, plan_path: Option<&Path>) -> PermissionCheck {
        self.check_inner(tool, &[scope], &[], false, false, plan_path)
    }

    pub fn check_multi(
        &self,
        tool: &ToolKey,
        scopes: &[&str],
        force_prompt: bool,
        plan_path: Option<&Path>,
    ) -> PermissionCheck {
        self.check_inner(tool, scopes, &[], force_prompt, false, plan_path)
    }

    pub fn bind_journal(
        &self,
        journal: Arc<SessionJournal>,
        incarnation: Option<JournalIncarnation>,
    ) -> Result<(), JournalError> {
        let mut session = self.session();
        let incarnations = incarnation.clone().into_iter().collect();
        journal.commit_with_apply(
            |_| JournalCommit {
                incarnations,
                ..Default::default()
            },
            || {
                session.binding = Some(PermissionJournal {
                    journal: Arc::clone(&journal),
                    incarnation,
                });
            },
        )?;
        Ok(())
    }

    pub fn commit_startup(&self, mut commit: JournalCommit) -> Result<u64, JournalError> {
        let binding = self.session().binding.clone().ok_or_else(|| {
            JournalError::Preparation("session permissions journal is not bound".into())
        })?;
        let _publication = binding.journal.try_publication_read().ok_or_else(|| {
            JournalError::Preparation(
                "startup checkpoint conflicts with prepared publication".into(),
            )
        })?;
        let session = self.session();
        if !same_permission_binding(session.binding.as_ref(), Some(&binding)) {
            return Err(JournalError::Preparation(
                "permission journal binding changed".into(),
            ));
        }
        let rules = session.snapshot.stored_rules();
        let yolo = session.snapshot.yolo;
        commit.incarnations.extend(binding.incarnation.clone());
        binding.journal.commit_with_apply(
            |current| {
                commit.histories.retain(|agent, history| {
                    current.histories.get(agent).is_none_or(|stored| {
                        stored.epoch != history.epoch
                            || stored.compacted != history.compacted
                            || stored.conversation != history.conversation
                            || stored.messages != history.messages
                    })
                });
                commit
                    .managed_histories
                    .retain(|agent| !current.managed_histories.contains(agent));
                commit.changes.retain(|change| match &change.change {
                    StateChange::Config(config) => {
                        current
                            .state
                            .iter()
                            .rev()
                            .find_map(|record| match &record.change {
                                StateChange::Config(config) if record.agent == change.agent => {
                                    Some(config)
                                }
                                _ => None,
                            })
                            != Some(config)
                    }
                    StateChange::Rules { .. } => false,
                    _ => true,
                });
                let latest = current
                    .state
                    .iter()
                    .rev()
                    .find_map(|record| match &record.change {
                        StateChange::Rules { rules, yolo } if record.agent.is_none() => {
                            Some((rules, *yolo))
                        }
                        _ => None,
                    });
                if latest != Some((&rules, yolo)) {
                    commit.changes.push(JournalChange {
                        agent: None,
                        generation: 0,
                        change: StateChange::Rules { rules, yolo },
                    });
                }
                commit
            },
            || (),
        )
    }

    pub fn snapshot(&self) -> PermissionSnapshot {
        self.session().snapshot.clone()
    }

    pub fn restore(&self, snapshot: PermissionSnapshot) {
        self.session().snapshot = snapshot;
        self.session_changed.notify(usize::MAX);
    }

    fn update_session<T>(
        &self,
        update: impl FnOnce(&mut PermissionSnapshot) -> T,
    ) -> Result<T, JournalError> {
        let binding = self.session().binding.clone();
        let _publication = binding
            .as_ref()
            .map(|binding| {
                binding.journal.try_publication_read().ok_or_else(|| {
                    JournalError::Preparation(
                        "permission mutation conflicts with prepared publication".into(),
                    )
                })
            })
            .transpose()?;
        self.update_session_bound(binding.as_ref(), update)
    }

    fn update_session_bound<T>(
        &self,
        expected: Option<&PermissionJournal>,
        update: impl FnOnce(&mut PermissionSnapshot) -> T,
    ) -> Result<T, JournalError> {
        let mut session = self.session();
        if !same_permission_binding(session.binding.as_ref(), expected) {
            return Err(JournalError::Preparation(
                "permission journal binding changed".into(),
            ));
        }
        let mut snapshot = session.snapshot.clone();
        let result = update(&mut snapshot);
        if snapshot.yolo == session.snapshot.yolo
            && snapshot.rules.len() == session.snapshot.rules.len()
            && snapshot
                .rules
                .iter()
                .zip(&session.snapshot.rules)
                .all(|(a, b)| a.tool == b.tool && a.scope == b.scope && a.effect == b.effect)
        {
            if let Some(binding) = &session.binding {
                binding.journal.commit(JournalCommit {
                    incarnations: binding.incarnation.clone().into_iter().collect(),
                    ..Default::default()
                })?;
            }
            return Ok(result);
        }
        if let Some(binding) = &session.binding {
            let journal = Arc::clone(&binding.journal);
            journal.record_rules_with_apply(
                binding.incarnation.clone(),
                snapshot.stored_rules(),
                snapshot.yolo,
                || session.snapshot = snapshot,
            )?;
        } else {
            session.snapshot = snapshot;
        }
        drop(session);
        self.session_changed.notify(usize::MAX);
        Ok(result)
    }

    fn add_session_rules(&self, rules: impl IntoIterator<Item = PermissionRule>) -> bool {
        let result = self.update_session(|snapshot| insert_session_rules(snapshot, rules));
        if let Err(error) = result {
            warn!(%error, "failed to commit session permission rules");
            return false;
        }
        true
    }

    pub fn add_session_rule(&self, rule: PermissionRule) {
        self.add_session_rules([rule]);
    }

    pub fn try_toggle_yolo(&self) -> Result<bool, JournalError> {
        self.update_session(|snapshot| {
            let enabled = !snapshot.yolo.unwrap_or(self.seed_yolo);
            snapshot.yolo = Some(enabled);
            enabled
        })
    }

    pub fn try_set_yolo(&self, enabled: bool) -> Result<(), JournalError> {
        self.update_session(|snapshot| snapshot.yolo = Some(enabled))
    }

    pub fn toggle_yolo(&self) -> bool {
        match self.try_toggle_yolo() {
            Ok(enabled) => enabled,
            Err(error) => {
                warn!(%error, "failed to commit session yolo intent");
                self.is_yolo()
            }
        }
    }

    pub fn set_yolo(&self, enabled: bool) {
        if let Err(error) = self.try_set_yolo(enabled) {
            warn!(%error, "failed to commit session yolo intent");
        }
    }

    /// Replaces stored intent without journaling during session restoration.
    pub fn set_session_yolo(&self, stored: Option<bool>) {
        self.session().snapshot.yolo = stored;
        self.session_changed.notify(usize::MAX);
    }

    pub fn is_yolo(&self) -> bool {
        self.session().snapshot.yolo.unwrap_or(self.seed_yolo)
    }

    /// Resolves once [`Self::is_yolo`] is not {known} any more. Cancel-safe.
    pub async fn yolo_changed(&self, known: bool) {
        loop {
            let changed = self.session_changed.listen();
            if self.is_yolo() != known {
                return;
            }
            changed.await;
        }
    }

    /// What the session may persist. A one-shot `--yolo` is a property of the
    /// invocation, so on its own it stores nothing.
    pub fn persisted_yolo(&self) -> Option<bool> {
        self.session().snapshot.yolo
    }

    pub fn set_cwd(&self, cwd: PathBuf) {
        *self.cwd.lock_unpoisoned() = cwd.clone();
        *self.builtin_rules.lock_unpoisoned() = builtin_rules(&cwd);
    }

    /// Outside-cwd paths are not blocked here. They flow through the normal
    /// permission prompt (which uses the same canonicalization via
    /// [`scope_matches`]). Only unresolvable boundaries are hard-blocked.
    pub fn boundary_block_reason(&self, path: &Path) -> Option<String> {
        let cwd = self.cwd.lock_unpoisoned();
        match physical_boundary_check(&cwd, path) {
            Some(_) => None,
            None => Some(format!(
                "{BOUNDARY_UNVERIFIABLE_PREFIX} {} \
                 (project root could not be resolved)",
                path.display()
            )),
        }
    }

    pub fn session_rules_snapshot(&self) -> Vec<PermissionRule> {
        self.session().snapshot.rules.clone()
    }

    pub fn load_session_rules(&self, rules: Vec<PermissionRule>) {
        self.session().snapshot.rules = rules;
    }

    pub fn project_is_trusted(&self) -> bool {
        self.project_config.is_trusted()
    }

    /// Where an always-answer gets written, or `None` when it only holds for
    /// this session. An untrusted folder gets nothing, for a different reason
    /// on each side. An allow saved there is stripped on the next start, so it
    /// would only look forgotten. A deny would survive, because an untrusted
    /// project still contributes its deny scopes, but saving it means Makima
    /// writing `.makima/permissions.toml` into a checkout the user declined to
    /// trust, and the next start would then ask them about a gated file Makima
    /// created itself. The durable deny is the global one, which lands in the
    /// user's own config and no repository can touch.
    fn persist_target(&self, answer: &PermissionAnswer) -> Option<PermissionTarget> {
        match answer {
            PermissionAnswer::AllowAlwaysProject
            | PermissionAnswer::AllowAlwaysLocal
            | PermissionAnswer::DenyAlwaysProject
            | PermissionAnswer::DenyAlwaysLocal => self
                .project_config
                .is_trusted()
                .then(|| PermissionTarget::Project(self.project_config.clone())),
            _ => Some(PermissionTarget::Global),
        }
    }

    pub fn apply_decision(&self, tool: &ToolKey, scopes: &[String], answer: &PermissionAnswer) {
        if let Err(error) = self.try_apply_decision(tool, scopes, answer) {
            warn!(%error, "permission decision reported an error");
        }
    }

    #[cfg(test)]
    fn apply_decision_checked(
        &self,
        tool: &ToolKey,
        scopes: &[String],
        answer: &PermissionAnswer,
    ) -> bool {
        self.try_apply_decision(tool, scopes, answer).is_ok()
    }

    pub fn try_apply_decision(
        &self,
        tool: &ToolKey,
        scopes: &[String],
        answer: &PermissionAnswer,
    ) -> Result<(), PermissionDecisionError> {
        let binding = self.session().binding.clone();
        let _publication = binding
            .as_ref()
            .map(|binding| {
                binding.journal.try_publication_read().ok_or_else(|| {
                    JournalError::Preparation(
                        "permission mutation conflicts with prepared publication".into(),
                    )
                })
            })
            .transpose()?;
        self.apply_decision_bound(tool, scopes, answer, binding.as_ref())
    }

    fn apply_decision_bound(
        &self,
        tool: &ToolKey,
        scopes: &[String],
        answer: &PermissionAnswer,
        binding: Option<&PermissionJournal>,
    ) -> Result<(), PermissionDecisionError> {
        let resolved = if answer.is_allow() || tool.is_mcp() {
            // MCP scopes are always wildcarded — both allow and deny generalize to "*".
            // This makes session and persisted rules consistent: a deny on an MCP tool
            // blocks the tool entirely, not just the specific input that triggered it.
            generalized_scopes(tool, scopes)
        } else {
            scopes.to_vec()
        };

        match answer {
            PermissionAnswer::AllowOnce
            | PermissionAnswer::Deny
            | PermissionAnswer::DenyWithGuidance(_) => {
                self.update_session_bound(binding, |_| ())?;
            }
            PermissionAnswer::AllowSession => {
                self.update_session_bound(binding, |snapshot| {
                    insert_session_rules(
                        snapshot,
                        resolved.iter().map(|scope| PermissionRule {
                            tool: tool.clone(),
                            scope: Some(scope.clone()),
                            effect: Effect::Allow,
                        }),
                    );
                })?;
            }
            PermissionAnswer::AllowAlwaysProject
            | PermissionAnswer::AllowAlwaysLocal
            | PermissionAnswer::AllowAlwaysGlobal
            | PermissionAnswer::DenyAlwaysProject
            | PermissionAnswer::DenyAlwaysLocal
            | PermissionAnswer::DenyAlwaysGlobal => {
                let effect = if answer.is_allow() {
                    Effect::Allow
                } else {
                    Effect::Deny
                };
                let target = self.persist_target(answer);
                if target.is_none() {
                    info!(
                        tool = %tool,
                        "project answer stays in this session because the folder is not trusted, the global answer is the one that lasts"
                    );
                }
                self.update_session_bound(binding, |snapshot| {
                    insert_session_rules(
                        snapshot,
                        resolved.iter().map(|scope| PermissionRule {
                            tool: tool.clone(),
                            scope: Some(scope.clone()),
                            effect,
                        }),
                    );
                })?;
                if let Some(target) = &target {
                    let mut failure = None;
                    for scope in resolved {
                        if let Err(message) =
                            append_permission_rule(tool, Some(&scope), effect, target)
                        {
                            failure.get_or_insert(PermissionDecisionError::Config {
                                tool: tool.clone(),
                                scope,
                                message,
                            });
                        }
                    }
                    if let Some(error) = failure {
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
    }

    /// Asks about what no rule decides, on behalf of the call in {ctx}. Once its
    /// outermost call moved to the background, nobody is asked.
    pub async fn enforce(
        &self,
        tool: &ToolKey,
        scopes: &PermissionScopes,
        ctx: &ToolContext,
    ) -> Result<(), PermissionError> {
        let ToolContext {
            event_tx, cancel, ..
        } = ctx;
        let scope_refs: Vec<&str> = scopes.scopes.iter().map(|s| s.as_str()).collect();
        let scope_display = || {
            if scopes.scopes.is_empty() {
                scopes.deny_scopes.first().cloned().unwrap_or_default()
            } else {
                scopes.scopes.join("; ")
            }
        };
        let deny = |guidance: Option<&str>| PermissionError::Denied {
            tool: tool.clone(),
            scope: scope_display(),
            guidance: guidance.map_or_else(
                || DEFAULT_DENY_GUIDANCE.to_owned(),
                |guidance| format!("User guidance: {guidance}"),
            ),
        };

        let (t2, s2) = match self.check_inner(
            tool,
            &scope_refs,
            &scopes.deny_scopes,
            scopes.force_prompt,
            scopes.ignore_command_head_case,
            ctx.restrict_write_to().as_deref(),
        ) {
            PermissionCheck::Allowed => return Ok(()),
            PermissionCheck::Denied => return Err(deny(None)),
            PermissionCheck::NeedsPrompt { tool, scopes, .. } => (tool, scopes),
        };

        let outermost = ctx.call.as_ref().and_then(CallScope::root);
        let moved = async {
            match &outermost {
                Some(call) => call.moved().await,
                None => std::future::pending().await,
            }
        };
        if outermost.as_ref().is_some_and(|call| call.is_moved()) {
            return Err(PermissionError::Moved);
        }
        let Some((answers, agent_id)) = ctx.answer_scope() else {
            warn!(tool = %tool, scope = %scope_display(), "no permission response route");
            return Err(deny(None));
        };
        let ask = PermissionAsk {
            pending: answers.register(agent_id),
            call: ctx.call_ref(),
            events: event_tx,
        };
        let prompt_binding = self.session().binding.clone();
        let (called, input) = match &ctx.call {
            Some(call) => {
                let view = call.feed().view();
                (view.tool, view.input)
            }
            None => (tool.to_string().into(), Arc::default()),
        };
        event_tx
            .send(AgentEvent::PermissionRequest {
                call: ask.call.clone(),
                ask: ask.pending.key(),
                tool: t2.clone(),
                scopes: s2.clone(),
                called,
                input,
            })
            .map_err(|_| deny(None))?;
        let answered = async { Some(cancel.race(ask.pending.recv()).await) };
        let withdrawn = async {
            moved.await;
            None
        };
        let answer = match futures_lite::future::or(answered, withdrawn).await {
            Some(Ok(Ok(raw))) => PermissionAnswer::decode(&raw).ok_or_else(|| deny(None))?,
            Some(_) => return Err(deny(None)),
            None => return Err(PermissionError::Moved),
        };
        let journal = prompt_binding
            .as_ref()
            .map(|binding| Arc::clone(&binding.journal));
        let _publication = if let Some(journal) = &journal {
            match cancel.race(journal.publication_read()).await {
                Ok(guard) => Some(guard),
                Err(_) => return Err(deny(None)),
            }
        } else {
            None
        };
        {
            let session = self.session();
            if !same_permission_binding(session.binding.as_ref(), prompt_binding.as_ref()) {
                return Err(deny(None));
            }
            if let Some(binding) = &prompt_binding
                && let Err(error) = binding.journal.commit(JournalCommit {
                    incarnations: binding.incarnation.clone().into_iter().collect(),
                    ..Default::default()
                })
            {
                warn!(%error, "discarding permission answer from stale incarnation");
                return Err(deny(None));
            }
        }
        if !cancel.claim_publication(&CheckpointPublication::default()) {
            return Err(deny(None));
        }
        match self.apply_decision_bound(&t2, &s2, &answer, prompt_binding.as_ref()) {
            Ok(()) => {}
            Err(PermissionDecisionError::Journal(_)) => return Err(deny(None)),
            Err(error @ PermissionDecisionError::Config { .. }) => {
                warn!(%error);
                let post = Post {
                    text: error.to_string(),
                    level: PostLevel::Warn,
                    agent: None,
                };
                if let Some(binding) = &prompt_binding
                    && let Some(agent) = binding
                        .incarnation
                        .as_ref()
                        .map(|binding| binding.agent)
                        .or_else(|| event_tx.identity().map(|identity| identity.agent_id))
                {
                    binding.journal.record_post(agent, post.clone());
                }
                event_tx.try_send(AgentEvent::Post(post));
            }
        }
        if answer.is_allow() {
            Ok(())
        } else {
            Err(deny(answer.guidance()))
        }
    }
}

/// A prompt that waits for its answer. When the wait ends without one, whatever
/// ended it, the frontends hear of it. They would show a prompt for a call that
/// has failed otherwise.
struct PermissionAsk<'a> {
    pending: PendingAnswer,
    call: CallRef,
    events: &'a EventSender,
}

impl Drop for PermissionAsk<'_> {
    fn drop(&mut self) {
        if self.pending.withdraw() {
            self.events.try_send(AgentEvent::PermissionWithdrawn {
                call: mem::take(&mut self.call),
                ask: self.pending.key(),
            });
        }
    }
}

fn insert_session_rules(
    snapshot: &mut PermissionSnapshot,
    rules: impl IntoIterator<Item = PermissionRule>,
) {
    for rule in rules {
        if !snapshot.rules.iter().any(|existing| {
            existing.tool == rule.tool
                && existing.scope == rule.scope
                && existing.effect == rule.effect
        }) {
            snapshot.rules.push(rule);
        }
    }
}

fn same_permission_binding(a: Option<&PermissionJournal>, b: Option<&PermissionJournal>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(&a.journal, &b.journal) && a.incarnation == b.incarnation,
        (None, None) => true,
        _ => false,
    }
}

fn rule_matches_tool(rule_key: &ToolKey, actual: &ToolKey) -> bool {
    match (rule_key, actual) {
        (ToolKey::Wildcard, _) => true,
        (ToolKey::McpServer { server: rs }, ToolKey::McpTool { server: as_, .. }) => rs == as_,
        _ => rule_key == actual,
    }
}

#[cfg(test)]
mod tests;
