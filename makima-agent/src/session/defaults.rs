use std::sync::Arc;

use makima_config::SessionDefaults;
use makima_domain::ModelPolicy;
use makima_domain::{ModelId, StoredThinking};
use makima_providers::{Model, ProviderRegistry, ThinkingConfig};
use makima_storage::StateDir;
use makima_storage::defaults::{DefaultsStore, SavedDefaults};
use makima_storage::sessions::{Prefs, SessionMeta};
use tracing::warn;

use crate::actor::{AgentActorHandle, EffectiveAgentConfig};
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

fn saved_values(config: &EffectiveAgentConfig) -> SavedDefaults {
    SavedDefaults {
        model: Some(config.model.id.clone()),
        thinking: Some(StoredThinking::from(config.thinking)),
    }
}

/// Saves the root agent's model and thinking (off included) as the defaults
/// for new sessions whenever a commit changes either, until the actor closes
/// or `published` turns false (its session was replaced or retired). Another
/// commit, like swapping the startup provider for the prepared one, saves
/// nothing. With `save_opening` (a resumed session, or one that carries its
/// root config in) the config it opened with is saved too. A brand-new
/// session opens with the defaults themselves, so saving them back would only
/// pin what config derived, like `always_thinking`. Every frontend publishes
/// its session through here; print, which saves nothing, has no state dir.
///
/// Values are recorded in commit order under the actor lock and written off
/// the executor by the store's single writer.
pub(crate) fn follow_root(
    storage: &StateDir,
    root: &AgentActorHandle,
    published: impl Fn() -> bool + Send + 'static,
    save_opening: bool,
) {
    let store = DefaultsStore::shared(storage);
    root.follow_config(move |opening| {
        let mut last = opening.map(saved_values);
        if save_opening && let Some(values) = &last {
            save(
                &store,
                &published,
                values.model.as_ref(),
                values.thinking,
                None,
            );
        }
        Box::new(move |config: &EffectiveAgentConfig| {
            if !published() {
                return false;
            }
            let observed = saved_values(config);
            match &last {
                Some(last) => {
                    let model = (last.model != observed.model)
                        .then_some(observed.model.as_ref())
                        .flatten();
                    let thinking = (last.thinking != observed.thinking)
                        .then_some(observed.thinking)
                        .flatten();
                    save(&store, &published, model, thinking, Some(&observed));
                }
                None if save_opening => {
                    save(
                        &store,
                        &published,
                        observed.model.as_ref(),
                        observed.thinking,
                        None,
                    );
                }
                None => {}
            }
            last = Some(observed);
            true
        })
    });
}

/// Saves `level` as the default thinking for a root that was just given the
/// level it already had, which commits nothing for [`follow_root`] to see.
/// `sequence` is [`DefaultsStore::next_sequence`] taken when the reselection
/// happened. It records under the actor lock, ordered with the root's
/// commits, and only while the root still has `level` and its session is
/// published, and the store drops it when another root recorded a newer
/// choice meanwhile, so a late call never overwrites one.
pub fn reselect_thinking(
    storage: &StateDir,
    root: &AgentActorHandle,
    coordinator: &SessionCoordinatorHandle,
    level: ThinkingConfig,
    sequence: u64,
) {
    let store = DefaultsStore::shared(storage);
    let recorded = root.with_committed_config(|config| {
        config.is_some_and(|config| config.thinking == level)
            && store.record_ordered(
                sequence,
                || coordinator.is_published(),
                None,
                Some(StoredThinking::from(level)),
            )
    });
    if recorded {
        smol::unblock(move || store.persist()).detach();
    }
}

/// Records only while `published` holds, checked under the store's own lock,
/// so a replaced root cannot record after its replacement did, and only the
/// fields given, so a change of one never orders the other. The fields it did
/// not change are left as `running` has them where nothing is saved yet.
fn save(
    store: &Arc<DefaultsStore>,
    published: &impl Fn() -> bool,
    model: Option<&ModelId>,
    thinking: Option<StoredThinking>,
    running: Option<&SavedDefaults>,
) {
    let sequence = store.next_sequence();
    let changed = model.is_some() || thinking.is_some();
    let seeded = changed && running.is_some_and(|running| store.seed(published, running));
    if store.record_ordered(sequence, published, model, thinking) || seeded {
        let store = Arc::clone(store);
        smol::unblock(move || store.persist()).detach();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use makima_domain::Effort;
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
