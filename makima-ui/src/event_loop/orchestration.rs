use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use makima_domain::ModelPolicy;
use makima_lua::orchestration::{OrchestrationServices, TrustedTarget};

use super::{EventLoop, SessionRuntime, runtime_config_mutations};

pub(super) struct OrchestrationRevision {
    pub(super) runtime: u64,
    pub(super) selected: Option<makima_agent::AgentId>,
    pub(super) live: bool,
    pub(super) root_config: Option<Arc<makima_agent::EffectiveAgentConfig>>,
    pub(super) selected_config: Option<Arc<makima_agent::EffectiveAgentConfig>>,
    pub(super) model_policy: Arc<ModelPolicy>,
    pub(super) cwd: Arc<PathBuf>,
}

impl OrchestrationRevision {
    pub(super) fn matches(&self, other: &Self) -> bool {
        let same_config =
            |left: &Option<Arc<makima_agent::EffectiveAgentConfig>>,
             right: &Option<Arc<makima_agent::EffectiveAgentConfig>>| {
                match (left, right) {
                    (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                    (None, None) => true,
                    _ => false,
                }
            };
        self.runtime == other.runtime
            && self.selected == other.selected
            && self.live == other.live
            && self.cwd == other.cwd
            && same_config(&self.root_config, &other.root_config)
            && same_config(&self.selected_config, &other.selected_config)
            && Arc::ptr_eq(&self.model_policy, &other.model_policy)
    }
}

pub(super) fn orchestration_revision(runtime: &SessionRuntime) -> OrchestrationRevision {
    let (manager, root) = runtime.handles.manager_and_root();
    let selected = runtime
        .app
        .selected_agent_id()
        .or_else(|| runtime.app.is_main_chat().then_some(root));
    let config = |id| manager.effective_config(id).ok().flatten();
    OrchestrationRevision {
        runtime: runtime.generation,
        selected,
        live: selected.is_some_and(|id| {
            manager
                .lookup(id)
                .is_ok_and(|target| target.validate_live().is_ok())
        }),
        root_config: config(root),
        selected_config: selected.and_then(config),
        model_policy: Arc::clone(&runtime.handles.orchestration_template.model_policy),
        cwd: config(root)
            .map(|config| Arc::new(config.context.cwd().to_path_buf()))
            .unwrap_or_else(|| runtime.handles.cwd_slot().load_full()),
    }
}

impl EventLoop<'_> {
    pub(super) fn sync_orchestration(&mut self) {
        if self.orchestration_focus == Some(self.focused)
            && self.sessions.len() == self.orchestration_revisions.len()
            && self
                .sessions
                .iter()
                .zip(&self.orchestration_revisions)
                .all(|(runtime, previous)| orchestration_revision(runtime).matches(previous))
        {
            self.sync_plan_forms();
            return;
        }
        self.orchestration_focus = Some(self.focused);
        self.orchestration_revisions = self.sessions.iter().map(orchestration_revision).collect();
        let mut admissions = HashMap::new();
        let mut focused = None;
        for (index, runtime) in self.sessions.iter().enumerate() {
            let (manager, root_id) = runtime.handles.manager_and_root();
            let Ok(root) = manager.lookup(root_id) else {
                continue;
            };
            if root.validate_live().is_err() {
                continue;
            }
            let mut template = runtime.handles.orchestration_template.clone();
            if let Some(config) = runtime.config() {
                template.cwd = config.context.cwd().to_path_buf();
            }
            self.orchestration.register_root(
                TrustedTarget {
                    target: root.clone(),
                    template,
                },
                Some(runtime_config_mutations(
                    runtime,
                    Arc::clone(&self.orchestration),
                )),
            );
            self.orchestration.bind_commands(
                &root,
                self.ctx
                    .command_runtime
                    .command_runner(&runtime.app.command_target),
            );
            if let Some(target) = runtime.selected_live_agent() {
                if let Ok(template) = OrchestrationServices::template(&*self.orchestration, &target)
                {
                    admissions.insert(
                        runtime.app.command_target.id(),
                        TrustedTarget {
                            target: target.clone(),
                            template,
                        },
                    );
                }
                if index == self.focused {
                    focused = Some(target);
                }
            }
        }
        self.ctx.command_runtime.sync_admissions(admissions);
        self.orchestration.select(focused);
        self.sync_model_discovery();
        self.sync_plan_forms();
    }

    pub(super) fn sync_model_discovery(&mut self) {
        for runtime in &mut self.sessions {
            let models = if runtime.app.model_picker.is_open()
                && let Some(target) = &runtime.app.model_picker_target
            {
                target
                    .validate()
                    .ok()
                    .and_then(|()| self.ctx.catalog.models().load_full())
                    .map(|models| {
                        models
                            .iter()
                            .filter(|model| target.template.model_policy.allows(model))
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default()
            } else {
                runtime
                    .selected_live_agent()
                    .and_then(|target| {
                        OrchestrationServices::available_models(&*self.orchestration, &target)
                            .ok()
                            .map(|models| models.into_iter().map(|model| model.id).collect())
                    })
                    .unwrap_or_default()
            };
            runtime.app.project_model_discovery(models);
        }
    }

    /// Retires plan-form staging, and a picker editing it, once the plan it
    /// was staged for is gone.
    pub(super) fn sync_plan_forms(&mut self) {
        for runtime in &mut self.sessions {
            let (manager, _) = runtime.handles.manager_and_root();
            runtime.app.sync_child_plan_paths(|target| {
                manager
                    .actor(target)
                    .ok()?
                    .config_snapshot()?
                    .config
                    .mode
                    .plan_path()
                    .map(Path::to_path_buf)
            });
            runtime.app.sync_focused_plan_form();
        }
    }
}
