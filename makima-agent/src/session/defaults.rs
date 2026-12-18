use std::sync::Arc;

use makima_config::SessionDefaults;
use makima_domain::ModelPolicy;
use makima_domain::{ModelId, StoredThinking};
use makima_providers::{Model, ProviderRegistry};
use makima_storage::StateDir;
use makima_storage::defaults::{DefaultsStore, SavedDefaults};
use makima_storage::sessions::{Prefs, SessionMeta};
use tracing::warn;

use crate::actor::EffectiveAgentConfig;
use crate::session::coordinator::SessionCoordinatorHandle;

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

/// The saved default thinking as prefs, from the process-wide store, so a
/// session opened right after a change starts on it.
pub fn saved_prefs(storage: &StateDir) -> Prefs {
    Prefs {
        default_thinking: DefaultsStore::shared(storage).current().thinking,
    }
}

/// The model a new session starts on when its invocation named none: the
/// saved default, when the policy allows it and a provider knows it. `None`
/// leaves the caller's fallback, as startup falls back to `default_model`.
pub fn saved_model(
    storage: &StateDir,
    providers: &ProviderRegistry,
    policy: &ModelPolicy,
) -> Option<Model> {
    usable_model(
        DefaultsStore::shared(storage).current().model,
        providers,
        policy,
    )
}

/// The `saved` default model, when the policy allows it and a provider knows
/// it.
pub fn usable_model(
    saved: Option<ModelId>,
    providers: &ProviderRegistry,
    policy: &ModelPolicy,
) -> Option<Model> {
    let saved = saved?;
    let model = policy
        .allows(&saved)
        .then(|| providers.model(&saved).ok())
        .flatten();
    if model.is_none() {
        warn!(model = %saved, "saved model unavailable or disallowed, falling back");
    }
    model
}

/// An explicit choice of the root's model or thinking, ordered where it was
/// committed, so a save that runs later still loses to a newer choice.
pub struct DefaultsChoice {
    store: Arc<DefaultsStore>,
    coordinator: SessionCoordinatorHandle,
    sequence: u64,
}

impl DefaultsChoice {
    pub(crate) fn new(store: Arc<DefaultsStore>, coordinator: SessionCoordinatorHandle) -> Self {
        let sequence = store.next_sequence();
        Self {
            store,
            coordinator,
            sequence,
        }
    }

    /// Saves the committed values of the fields the user chose, while the
    /// session is published, unless another root recorded a newer choice of
    /// that field. Where nothing is saved yet, the other field is left as
    /// `config` has it. Written off the executor by the store's writer.
    pub fn save(self, config: &EffectiveAgentConfig, model: bool, thinking: bool) {
        if !model && !thinking {
            return;
        }
        let published = || self.coordinator.is_published();
        let running = SavedDefaults {
            model: Some(config.model.id.clone()),
            thinking: Some(StoredThinking::from(config.thinking)),
        };
        let seeded = self.store.seed(published, &running);
        let recorded = self.store.record_ordered(
            self.sequence,
            published,
            running.model.as_ref().filter(|_| model),
            running.thinking.filter(|_| thinking),
        );
        if seeded || recorded {
            let store = self.store;
            smol::unblock(move || store.persist()).detach();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use makima_domain::{Effort, ModelId};
    use makima_providers::model::{FastSupport, ThinkingSupport};
    use test_case::test_case;

    const SPEC: &str = "anthropic/claude-opus-5";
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
        let mut model = Model::from_id(ModelId::parse(SPEC).unwrap());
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
}
