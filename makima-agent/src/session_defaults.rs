use makima_config::SessionDefaults;
use makima_providers::Model;
use makima_storage::StateDir;
use makima_storage::model::{persist_model, read_model};
use makima_storage::sessions::{Prefs, SessionMeta, StoredThinking, read_prefs, write_prefs};
use smol::Task;
use tracing::warn;

use crate::actor::{AgentActorHandle, EffectiveAgentConfig};

/// The toggles a session starts on, for every frontend. A session that has
/// spoken keeps its own; a {blank} one takes config on top of what it saved,
/// with the saved default thinking ahead of `always_thinking`. A stored
/// thinking (off included) wins on a spoken session; one that never recorded
/// a level falls back to the preference, then config. What {model} is known
/// not to do starts off; a capability still undiscovered keeps the choice.
/// The returned thinking is `None` for off.
pub fn resolve(
    config: SessionDefaults,
    prefs: &Prefs,
    meta: &SessionMeta,
    blank: bool,
    model: &Model,
) -> SessionDefaults {
    let configured = prefs.default_thinking.or(config.thinking);
    let thinking = if blank {
        configured.or(meta.thinking)
    } else {
        meta.thinking.or(configured)
    };
    SessionDefaults {
        fast: (meta.fast || blank && config.fast) && model.supports_fast(),
        workflow: meta.workflow || blank && config.workflow,
        thinking: thinking.filter(|_| model.supports_thinking() != Some(false)),
    }
}

/// Saves the root agent's model and thinking (off included) as the
/// defaults for new sessions. Only a value that differs from the stored one
/// is written, so repeated commits touch no file.
pub fn save_root_defaults(storage: &StateDir, config: &EffectiveAgentConfig) {
    let spec = config.model.spec();
    if read_model(storage).as_deref() != Some(spec.as_str()) {
        persist_model(storage, &spec);
    }
    let thinking = Some(StoredThinking::from(config.thinking));
    let mut prefs = read_prefs(storage);
    if prefs.default_thinking == thinking {
        return;
    }
    prefs.default_thinking = thinking;
    if let Err(error) = write_prefs(storage, &prefs) {
        warn!(%error, "default thinking could not be saved");
    }
}

/// Keeps the new-session defaults following the root agent: every config it
/// commits until the actor closes, when the task ends, and with
/// `save_current` (a resumed session, or one that carries its root config
/// in) the config it opened with. A brand-new session opens with the
/// defaults themselves, so saving them back would only pin what config
/// derived, like `always_thinking`. Every frontend publishes its session
/// through here; print, which saves no preferences, has no state dir to pass.
pub(crate) fn follow_root(
    storage: StateDir,
    root: &AgentActorHandle,
    save_current: bool,
) -> Task<()> {
    let commits = root.subscribe_config_commits();
    if save_current && let Some(commit) = root.config_snapshot() {
        save_root_defaults(&storage, &commit.config);
    }
    smol::spawn(async move {
        while let Ok(commit) = commits.recv_async().await {
            save_root_defaults(&storage, &commit.config);
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AgentMode, RunSettings};
    use makima_providers::ThinkingConfig;
    use makima_providers::model::{FastSupport, ThinkingSupport};
    use makima_providers::provider::unconfigured;
    use makima_storage::sessions::{Effort, StoredThinking};
    use std::fs;
    use tempfile::TempDir;
    use test_case::test_case;

    const SPEC: &str = "anthropic/claude-opus-5";
    const OTHER_SPEC: &str = "anthropic/claude-sonnet-4-20250514";
    const MODEL_FILE: &str = "model";
    const PREFS_FILE: &str = "prefs.json";
    const HIGH: Option<StoredThinking> = Some(StoredThinking::Effort {
        level: Effort::High,
    });
    const LOW: Option<StoredThinking> = Some(StoredThinking::Effort { level: Effort::Low });
    const OFF: Option<StoredThinking> = Some(StoredThinking::Off);

    struct Case {
        config: SessionDefaults,
        saved: Option<StoredThinking>,
        meta: SessionDefaults,
        blank: bool,
    }

    fn knobs(fast: bool, workflow: bool, thinking: Option<StoredThinking>) -> SessionDefaults {
        SessionDefaults {
            fast,
            workflow,
            thinking,
        }
    }

    fn model(supported: bool) -> Model {
        let mut model = Model::from_spec(SPEC).unwrap();
        model.fast_support = Some(if supported {
            FastSupport::Supported
        } else {
            FastSupport::Unsupported
        });
        model.thinking_support = Some(if supported {
            ThinkingSupport::Yes
        } else {
            ThinkingSupport::No
        });
        model
    }

    #[test_case(Case { config: knobs(true, true, HIGH), saved: None, meta: knobs(false, false, None), blank: true }
        => knobs(true, true, HIGH) ; "blank_session_takes_config")]
    #[test_case(Case { config: knobs(false, false, None), saved: None, meta: knobs(true, true, HIGH), blank: true }
        => knobs(true, true, HIGH) ; "silent_config_keeps_blank_session_toggles")]
    #[test_case(Case { config: knobs(false, false, HIGH), saved: LOW, meta: knobs(false, false, None), blank: true }
        => knobs(false, false, LOW) ; "saved_preference_beats_config")]
    #[test_case(Case { config: knobs(false, false, OFF), saved: None, meta: knobs(false, false, HIGH), blank: true }
        => knobs(false, false, OFF) ; "config_off_wins_on_blank_session")]
    #[test_case(Case { config: knobs(true, true, HIGH), saved: LOW, meta: knobs(false, false, OFF), blank: false }
        => knobs(false, false, OFF) ; "spoken_session_keeps_stored_off")]
    #[test_case(Case { config: knobs(false, false, HIGH), saved: LOW, meta: knobs(false, false, None), blank: false }
        => knobs(false, false, LOW) ; "spoken_session_without_level_takes_preference")]
    #[test_case(Case { config: knobs(false, false, HIGH), saved: None, meta: knobs(false, false, None), blank: false }
        => knobs(false, false, HIGH) ; "spoken_session_without_level_takes_config")]
    fn resolve_orders_session_preference_and_config(case: Case) -> SessionDefaults {
        let meta = SessionMeta {
            fast: case.meta.fast,
            workflow: case.meta.workflow,
            thinking: case.meta.thinking,
            ..Default::default()
        };
        let prefs = Prefs {
            default_thinking: case.saved,
        };
        resolve(case.config, &prefs, &meta, case.blank, &model(true))
    }

    #[test_case(true ; "blank_session")]
    #[test_case(false ; "spoken_session")]
    fn resolve_keeps_the_preference_while_thinking_support_is_unknown(blank: bool) {
        let mut model = model(false);
        model.thinking_support = None;
        let prefs = Prefs {
            default_thinking: HIGH,
        };
        let resolved = resolve(
            knobs(false, false, None),
            &prefs,
            &SessionMeta::default(),
            blank,
            &model,
        );
        assert_eq!(resolved.thinking, HIGH);
    }

    #[test]
    fn resolve_turns_off_what_the_model_cannot_do() {
        let resolved = resolve(
            knobs(true, true, HIGH),
            &Prefs::default(),
            &SessionMeta::default(),
            true,
            &model(false),
        );
        assert_eq!(resolved, knobs(false, true, None));
    }

    fn root_config(spec: &str, thinking: ThinkingConfig) -> EffectiveAgentConfig {
        EffectiveAgentConfig::new(
            RunSettings {
                provider: unconfigured(),
                model: Model::from_spec(spec).unwrap(),
                fast: false,
                workflow: false,
                thinking,
            },
            AgentMode::Build,
        )
    }

    #[test]
    fn save_root_defaults_writes_only_what_changed() {
        let directory = TempDir::new().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let model_path = directory.path().join(MODEL_FILE);
        let prefs_path = directory.path().join(PREFS_FILE);
        let saved_model = format!("{SPEC}\n");
        let saved_prefs = serde_json::to_string(&Prefs {
            default_thinking: HIGH,
        })
        .unwrap();
        fs::write(&model_path, &saved_model).unwrap();
        fs::write(&prefs_path, &saved_prefs).unwrap();
        save_root_defaults(
            &storage,
            &root_config(SPEC, ThinkingConfig::Effort(Effort::High)),
        );
        assert_eq!(fs::read_to_string(&model_path).unwrap(), saved_model);
        assert_eq!(fs::read_to_string(&prefs_path).unwrap(), saved_prefs);
        save_root_defaults(&storage, &root_config(OTHER_SPEC, ThinkingConfig::Off));
        assert_eq!(read_model(&storage).as_deref(), Some(OTHER_SPEC));
        assert_eq!(read_prefs(&storage).default_thinking, OFF);
    }
}
