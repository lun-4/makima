use super::*;
use makima_providers::Effort;
use test_case::test_case;

fn definition(id: &str, initial: &str) -> SessionOptionDefinition {
    SessionOptionDefinition {
        id: Arc::from(id),
        owner: SessionOptionOwner::Builtin,
        name: Arc::from(id),
        description: Arc::from("test option"),
        category: SessionOptionCategory::Mode,
        values: Arc::from([
            SessionOptionValue {
                value: Arc::from(DISABLED_VALUE),
                name: Arc::from("Disabled"),
            },
            SessionOptionValue {
                value: Arc::from(ENABLED_VALUE),
                name: Arc::from("Enabled"),
            },
        ]),
        free_value: None,
        initial_value: Arc::from(initial),
        persistent: true,
    }
}

fn set(
    options: &Arc<SessionOptions>,
    id: &str,
    value: &str,
) -> Result<SessionOptionsSnapshot, SessionOptionError> {
    let reservation = options.try_reserve(None)?;
    Ok(match options.prepare_set(id, value)? {
        Some(candidate) => reservation.commit(candidate),
        None => options.snapshot(),
    })
}

#[test]
fn plugin_values_include_transient_candidate_values_without_builtins() {
    const PLUGIN: &str = "plugin";
    const PERSISTENT: &str = "plugin.persistent";
    const TRANSIENT: &str = "plugin.transient";
    let mut persistent = definition(PERSISTENT, DISABLED_VALUE);
    persistent.owner = SessionOptionOwner::Plugin {
        plugin: Arc::from(PLUGIN),
        generation: 1,
    };
    let mut transient = persistent.clone();
    transient.id = Arc::from(TRANSIENT);
    transient.persistent = false;
    let options = SessionOptions::new(
        vec![
            definition(YOLO_OPTION_ID, ENABLED_VALUE),
            transient,
            persistent,
        ],
        &StoredOptions::default(),
    )
    .unwrap();
    let before = options.snapshot().values();
    assert_eq!(
        before,
        BTreeMap::from([
            (PERSISTENT.into(), DISABLED_VALUE.into()),
            (TRANSIENT.into(), DISABLED_VALUE.into()),
            (YOLO_OPTION_ID.into(), ENABLED_VALUE.into()),
        ])
    );
    let candidate = options
        .prepare_set_values(&[(PERSISTENT, ENABLED_VALUE), (TRANSIENT, ENABLED_VALUE)])
        .unwrap()
        .unwrap();
    let values = SessionOptions::candidate_snapshot(&candidate).values();
    assert_eq!(
        values,
        BTreeMap::from([
            (PERSISTENT.into(), ENABLED_VALUE.into()),
            (TRANSIENT.into(), ENABLED_VALUE.into()),
            (YOLO_OPTION_ID.into(), ENABLED_VALUE.into()),
        ])
    );
    assert_eq!(options.snapshot().values(), before);
    assert_eq!(
        options
            .reserve(&candidate)
            .unwrap()
            .commit(candidate)
            .values(),
        values
    );
}

#[test_case(true; "persistent")]
#[test_case(false; "transient")]
fn catalog_generation_change_preserves_complete_values(persistent: bool) {
    const PLUGIN: &str = "plugin";
    const OPTION: &str = "plugin.choice";
    let mut original = definition(OPTION, DISABLED_VALUE);
    original.owner = SessionOptionOwner::Plugin {
        plugin: Arc::from(PLUGIN),
        generation: 1,
    };
    original.persistent = persistent;
    let options = SessionOptions::new(vec![original.clone()], &StoredOptions::default()).unwrap();
    set(&options, OPTION, ENABLED_VALUE).unwrap();
    let before = options.snapshot();
    let mut replacement = original;
    replacement.owner = SessionOptionOwner::Plugin {
        plugin: Arc::from(PLUGIN),
        generation: 2,
    };
    let candidate = options
        .prepare_replace_plugin(PLUGIN, vec![replacement])
        .unwrap()
        .unwrap();
    let staged = SessionOptions::candidate_snapshot(&candidate);
    assert!(staged.version > before.version);
    assert_ne!(staged.options, before.options);
    assert_eq!(staged.values(), before.values());
    assert_eq!(options.snapshot(), before);
    options.reserve(&candidate).unwrap().commit(candidate);
    let removed = options
        .prepare_replace_plugin(PLUGIN, Vec::new())
        .unwrap()
        .unwrap();
    assert!(
        SessionOptions::candidate_snapshot(&removed)
            .values()
            .is_empty()
    );
    drop(removed);
    assert_eq!(options.snapshot().values(), before.values());
    drop(options.try_reserve(None).unwrap());
}

#[test_case(true, ENABLED_VALUE; "persistent_restored")]
#[test_case(false, DISABLED_VALUE; "transient_reset")]
fn resume_filters_transient_values_from_complete_config(persistent: bool, expected: &str) {
    const PLUGIN: &str = "plugin";
    const OPTION: &str = "plugin.choice";
    let mut option = definition(OPTION, DISABLED_VALUE);
    option.owner = SessionOptionOwner::Plugin {
        plugin: Arc::from(PLUGIN),
        generation: 1,
    };
    option.persistent = persistent;
    let options = SessionOptions::new(vec![option.clone()], &StoredOptions::default()).unwrap();
    set(&options, OPTION, ENABLED_VALUE).unwrap();
    let saved = options.snapshot().config_values();
    assert_eq!(saved.values[OPTION], ENABLED_VALUE);
    let resumed = SessionOptions::new(vec![option], &saved).unwrap();
    assert_eq!(resumed.snapshot().values()[OPTION], expected);
}

#[test]
fn pending_fast_is_internal_persistent_and_survives_complete_candidates() {
    const MODEL: &str = "provider/model";
    let model_id = ModelId::parse(MODEL).unwrap();
    let mut model = definition(MODEL_OPTION_ID, MODEL);
    model.values = Arc::from([SessionOptionValue {
        value: Arc::from(MODEL),
        name: Arc::from(MODEL),
    }]);
    let options = SessionOptions::new(
        vec![
            model,
            definition(FAST_OPTION_ID, DISABLED_VALUE),
            definition(THINKING_OPTION_ID, DISABLED_VALUE),
            definition(WORKFLOW_OPTION_ID, DISABLED_VALUE),
        ],
        &StoredOptions {
            values: BTreeMap::new(),
            pending_fast_model: Some(model_id.clone()),
        },
    )
    .unwrap();
    let before = options.snapshot();
    assert_eq!(before.pending_fast_model(), Some(&model_id));
    assert!(!before.values().contains_key(FAST_PENDING_MODEL_OPTION_ID));
    assert!(
        before
            .options
            .iter()
            .all(|option| matches!(option.definition.owner, SessionOptionOwner::Builtin))
    );
    assert!(matches!(
        options.prepare_set(FAST_PENDING_MODEL_OPTION_ID, "other"),
        Err(SessionOptionError::UnknownId(_))
    ));
    let candidate = options
        .prepare_actor_config(
            &model_id,
            DISABLED_VALUE,
            None,
            ThinkingConfig::Off,
            ENABLED_VALUE,
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        SessionOptions::candidate_snapshot(&candidate).pending_fast_model(),
        Some(&model_id)
    );
    options.reserve(&candidate).unwrap().commit(candidate);
    let mut candidate = options.unchanged_candidate();
    candidate.clear_pending_fast();
    assert!(
        SessionOptions::candidate_snapshot(&candidate)
            .pending_fast_model()
            .is_none()
    );
    assert_eq!(options.snapshot().pending_fast_model(), Some(&model_id));
    options.reserve(&candidate).unwrap().commit(candidate);
    assert!(options.snapshot().pending_fast_model().is_none());
}

#[test_case(true; "enabled")]
#[test_case(false; "changed_model")]
fn actor_config_clears_pending_fast_intent(enabled: bool) {
    const MODEL: &str = "provider/model";
    let model_id = ModelId::parse(MODEL).unwrap();
    let mut model = definition(MODEL_OPTION_ID, MODEL);
    model.values = Arc::from([SessionOptionValue {
        value: Arc::from(MODEL),
        name: Arc::from(MODEL),
    }]);
    let options = SessionOptions::new(
        vec![
            model,
            definition(FAST_OPTION_ID, DISABLED_VALUE),
            definition(THINKING_OPTION_ID, DISABLED_VALUE),
            definition(WORKFLOW_OPTION_ID, DISABLED_VALUE),
        ],
        &StoredOptions {
            values: BTreeMap::new(),
            pending_fast_model: Some(model_id.clone()),
        },
    )
    .unwrap();
    let other = ModelId::new("provider", "other");
    let candidate = options
        .prepare_actor_config(
            if enabled { &model_id } else { &other },
            if enabled {
                ENABLED_VALUE
            } else {
                DISABLED_VALUE
            },
            None,
            ThinkingConfig::Off,
            DISABLED_VALUE,
        )
        .unwrap()
        .unwrap();
    assert!(
        SessionOptions::candidate_snapshot(&candidate)
            .pending_fast_model()
            .is_none()
    );
    assert_eq!(options.snapshot().pending_fast_model(), Some(&model_id));
    options.reserve(&candidate).unwrap().commit(candidate);
    assert!(options.snapshot().pending_fast_model().is_none());
}

#[test]
fn session_option_values_are_isolated_per_session() {
    let definitions = vec![definition(YOLO_OPTION_ID, DISABLED_VALUE)];
    let first = SessionOptions::new(definitions.clone(), &StoredOptions::default()).unwrap();
    let second = SessionOptions::new(definitions, &StoredOptions::default()).unwrap();

    set(&first, YOLO_OPTION_ID, ENABLED_VALUE).unwrap();

    assert_eq!(
        first.snapshot().options[0].current_value.as_ref(),
        ENABLED_VALUE
    );
    assert_eq!(
        second.snapshot().options[0].current_value.as_ref(),
        DISABLED_VALUE
    );
}

#[test]
fn snapshot_order_is_stable() {
    let definitions = vec![
        definition(MODEL_OPTION_ID, DISABLED_VALUE),
        definition(YOLO_OPTION_ID, DISABLED_VALUE),
        definition(FAST_OPTION_ID, DISABLED_VALUE),
        definition(WORKFLOW_OPTION_ID, DISABLED_VALUE),
    ];
    let options = SessionOptions::new(definitions, &StoredOptions::default()).unwrap();

    assert_eq!(
        options
            .snapshot()
            .options
            .iter()
            .map(|option| option.definition.id.as_ref())
            .collect::<Vec<_>>(),
        [
            MODEL_OPTION_ID,
            YOLO_OPTION_ID,
            FAST_OPTION_ID,
            WORKFLOW_OPTION_ID,
        ]
    );
}

#[test]
fn model_definition_and_settings_are_staged_in_one_candidate() {
    let mut model = definition(MODEL_OPTION_ID, "old/model");
    model.values = Arc::from([SessionOptionValue {
        value: Arc::from("old/model"),
        name: Arc::from("old/model"),
    }]);
    let options = SessionOptions::new(
        vec![
            model,
            definition(FAST_OPTION_ID, DISABLED_VALUE),
            definition(THINKING_OPTION_ID, DISABLED_VALUE),
            definition(WORKFLOW_OPTION_ID, DISABLED_VALUE),
        ],
        &StoredOptions::default(),
    )
    .unwrap();
    let before = options.snapshot();

    let candidate = options
        .prepare_actor_config(
            &ModelId::new("new", "model"),
            ENABLED_VALUE,
            None,
            ThinkingConfig::Adaptive,
            DISABLED_VALUE,
        )
        .unwrap()
        .unwrap();
    let staged = SessionOptions::candidate_snapshot(&candidate);

    assert_eq!(options.snapshot(), before);
    assert_eq!(staged.version, before.version + 1);
    assert_eq!(staged.options[0].current_value.as_ref(), "new/model");
    assert!(staged.options[0].definition.accepts("new/model"));
    assert_eq!(staged.options[1].current_value.as_ref(), ENABLED_VALUE);
    assert_eq!(
        staged.options[2].current_value.as_ref(),
        ThinkingConfig::Adaptive.to_string()
    );
    assert_eq!(
        options.reserve(&candidate).unwrap().commit(candidate),
        staged
    );
}

#[test]
fn thinking_lists_what_the_model_has_and_what_it_holds() {
    const MODEL: &str = "provider/model";
    const HELD: ThinkingConfig = ThinkingConfig::Effort(Effort::Max);
    let model_id = ModelId::parse(MODEL).unwrap();
    let options = SessionOptions::new(
        vec![
            definition(MODEL_OPTION_ID, DISABLED_VALUE),
            definition(FAST_OPTION_ID, DISABLED_VALUE),
            definition(THINKING_OPTION_ID, DISABLED_VALUE),
            definition(WORKFLOW_OPTION_ID, DISABLED_VALUE),
        ],
        &StoredOptions::default(),
    )
    .unwrap();
    let commit = |levels: Option<&ThinkingLevels>| {
        let candidate = options
            .prepare_actor_config(&model_id, DISABLED_VALUE, levels, HELD, DISABLED_VALUE)
            .unwrap()?;
        let snapshot = options.reserve(&candidate).unwrap().commit(candidate);
        let thinking = &snapshot.options[2];
        assert_eq!(thinking.current_value.as_ref(), HELD.to_string());
        Some(
            thinking
                .definition
                .values
                .iter()
                .map(|value| (value.value.to_string(), value.name.to_string()))
                .collect::<Vec<_>>(),
        )
    };
    let listed = |values: &[(&str, &str)]| {
        values
            .iter()
            .map(|(value, name)| ((*value).to_owned(), (*name).to_owned()))
            .collect::<Vec<_>>()
    };
    let tokens = ThinkingLevels {
        low: ThinkingConfig::Budget(6_400),
        max: ThinkingConfig::Adaptive,
        ..ThinkingLevels::default()
    };

    assert_eq!(
        commit(None).unwrap(),
        listed(&ThinkingConfig::options().map(|name| (name, name)))
    );
    assert_eq!(
        commit(Some(&tokens)).unwrap(),
        listed(&[
            ("off", "off"),
            ("low", "low (6400 tokens)"),
            ("max", "max (sent as adaptive)"),
        ]),
        "levels alone are a change to publish"
    );
    assert_eq!(commit(Some(&tokens)), None);
}

#[test]
fn failed_option_set_is_atomic() {
    let options = SessionOptions::new(
        vec![definition(FAST_OPTION_ID, DISABLED_VALUE)],
        &StoredOptions::default(),
    )
    .unwrap();
    let before = options.snapshot();

    assert!(matches!(
        set(&options, FAST_OPTION_ID, "maybe"),
        Err(SessionOptionError::InvalidValue { .. })
    ));
    assert_eq!(options.snapshot(), before);
    let candidate = options
        .prepare_set(FAST_OPTION_ID, ENABLED_VALUE)
        .unwrap()
        .unwrap();
    let reservation = options.reserve(&candidate).unwrap();
    let concurrent = Arc::clone(&options);
    std::thread::spawn(move || {
        for value in [ENABLED_VALUE, DISABLED_VALUE] {
            assert!(matches!(
                set(&concurrent, FAST_OPTION_ID, value),
                Err(SessionOptionError::Busy)
            ));
        }
    })
    .join()
    .unwrap();
    assert_eq!(options.snapshot(), before);
    drop(reservation);
    let reservation = options.reserve(&candidate).unwrap();
    let committed = reservation.commit(candidate.clone());
    assert_eq!(committed.version, before.version + 1);
    assert!(matches!(
        options.reserve(&candidate),
        Err(SessionOptionError::StaleHandle(_))
    ));
    set(&options, FAST_OPTION_ID, DISABLED_VALUE).unwrap();
}

#[test]
fn persisted_value_is_used_only_when_still_selectable() {
    let persisted = StoredOptions {
        values: BTreeMap::from([
            (YOLO_OPTION_ID.into(), ENABLED_VALUE.into()),
            (FAST_OPTION_ID.into(), "removed".into()),
        ]),
        pending_fast_model: None,
    };
    let options = SessionOptions::new(
        vec![
            definition(YOLO_OPTION_ID, DISABLED_VALUE),
            definition(FAST_OPTION_ID, DISABLED_VALUE),
        ],
        &persisted,
    )
    .unwrap();
    let snapshot = options.snapshot();

    assert_eq!(snapshot.options[0].current_value.as_ref(), ENABLED_VALUE);
    assert_eq!(snapshot.options[1].current_value.as_ref(), DISABLED_VALUE);
}
