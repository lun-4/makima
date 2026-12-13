use super::*;
use test_case::test_case;

#[test]
fn completion_snapshot_preserves_composed_candidates_for_consumer_filtering() {
    let (provider, started, mut release, _events) =
        gated_snapshot_provider(CompletionItemNavigation::Terminal);
    let (_registry, session) = snapshot_session(
        provider,
        CompletionPolicy::Replace,
        CompletionProviders::default(),
    );
    let worker = start_snapshot(&session);
    let publisher = started.recv().unwrap();
    let item_count = MAX_COMPLETION_CANDIDATES + 100;
    let items = (0..item_count)
        .map(|index| completion_item(&format!("item-{index}")))
        .collect();

    let snapshot = publisher.publish(items).unwrap();

    assert_eq!(snapshot.candidates.len(), item_count);
    publisher.finish().unwrap();
    release.send();
    assert!(
        matches!(worker.join().unwrap(), CompletionResult::Items(items) if items.len() == item_count)
    );
}

#[test]
fn completion_snapshot_replacement_rejects_removed_value_before_validate_highlight_and_accept() {
    let (provider, started, mut release, events) =
        gated_snapshot_provider(CompletionItemNavigation::Terminal);
    let (_registry, session) = snapshot_session(
        provider,
        CompletionPolicy::Replace,
        CompletionProviders::default(),
    );
    let worker = start_snapshot(&session);
    let publisher = started.recv().unwrap();
    let first = publisher.publish(vec![completion_item("old")]).unwrap();
    let old = first.candidates[0].clone();
    let second = publisher.publish(Vec::new()).unwrap();
    assert!(second.candidates.is_empty());
    assert_eq!(session.validate(&old), Err(CompletionError::StaleRequest));
    assert_eq!(session.highlight(&old), Err(CompletionError::StaleRequest));
    assert_eq!(session.accept(old), Err(CompletionError::StaleRequest));
    publisher.finish().unwrap();
    release.send();
    assert!(matches!(worker.join().unwrap(), CompletionResult::Items(items) if items.is_empty()));
    assert!(events.lock().unwrap().is_empty());
}

#[test_case(false ; "finish")]
#[test_case(true ; "republish")]
fn completion_candidate_survives_snapshot_that_still_offers_it(republish: bool) {
    let (provider, started, mut release, events) =
        gated_snapshot_provider(CompletionItemNavigation::Terminal);
    let (_registry, session) = snapshot_session(
        provider,
        CompletionPolicy::Replace,
        CompletionProviders::default(),
    );
    let worker = start_snapshot(&session);
    let publisher = started.recv().unwrap();
    let first = publisher.publish(vec![completion_item("kept")]).unwrap();
    let old = first.candidates[0].clone();
    if republish {
        publisher
            .publish(vec![completion_item("kept"), completion_item("new")])
            .unwrap();
    }
    publisher.finish().unwrap();
    session.validate(&old).unwrap();
    session.highlight(&old).unwrap();
    session.accept(old).unwrap();
    release.send();
    worker.join().unwrap();
    assert_eq!(
        events.lock().unwrap().as_slice(),
        [
            CompletionLifecycleEvent::Highlight(completion_item("kept")),
            CompletionLifecycleEvent::Accept(completion_item("kept")),
        ]
    );
}

#[test]
fn completion_snapshot_replacement_rejects_changed_navigation_before_highlight_and_accept() {
    let (provider, started, mut release, events) =
        gated_snapshot_provider(CompletionItemNavigation::Terminal);
    let navigation = Arc::clone(&provider.navigation);
    let (_registry, session) = snapshot_session(
        provider,
        CompletionPolicy::Replace,
        CompletionProviders::default(),
    );
    let worker = start_snapshot(&session);
    let publisher = started.recv().unwrap();
    let first = publisher.publish(vec![completion_item("path")]).unwrap();
    let old = first.candidates[0].clone();
    *navigation.lock().unwrap() = CompletionItemNavigation::Directory;
    let second = publisher.publish(vec![completion_item("path")]).unwrap();
    let fresh = second.candidates[0].clone();
    assert_eq!(fresh.navigation(), CompletionItemNavigation::Directory);
    assert_eq!(session.validate(&old), Err(CompletionError::StaleRequest));
    assert_eq!(session.highlight(&old), Err(CompletionError::StaleRequest));
    assert_eq!(session.accept(old), Err(CompletionError::StaleRequest));
    session.validate(&fresh).unwrap();
    session.highlight(&fresh).unwrap();
    publisher.finish().unwrap();
    release.send();
    assert!(
        matches!(worker.join().unwrap(), CompletionResult::Items(items) if items[0].navigation() == CompletionItemNavigation::Directory)
    );
    assert_eq!(
        events.lock().unwrap().as_slice(),
        [CompletionLifecycleEvent::Highlight(completion_item("path"))]
    );
}

#[test]
fn completion_snapshot_replacement_rejects_old_custom_duplicate_provenance() {
    let (custom, custom_started, mut custom_release, custom_events) =
        gated_snapshot_provider(CompletionItemNavigation::Terminal);
    let (default, default_started, mut default_release, _default_events) =
        gated_snapshot_provider(CompletionItemNavigation::Directory);
    let defaults = CompletionProviders::default().with(CompletionKind::String, default);
    let (_registry, session) = snapshot_session(custom, CompletionPolicy::Extend, defaults);
    let worker = start_snapshot(&session);
    let default_publisher = default_started.recv().unwrap();
    let default_snapshot = default_publisher
        .publish(vec![completion_item("same")])
        .unwrap();
    let old = default_snapshot.candidates[0].clone();
    assert_eq!(old.source(), &CompletionSource::KindDefault);
    default_publisher.finish().unwrap();
    default_release.send();
    let custom_publisher = custom_started.recv().unwrap();
    let second = custom_publisher
        .publish(vec![completion_item("same")])
        .unwrap();
    let fresh = second.candidates[0].clone();
    assert!(matches!(fresh.source(), CompletionSource::Argument(_)));
    assert_eq!(session.validate(&old), Err(CompletionError::StaleRequest));
    assert_eq!(session.highlight(&old), Err(CompletionError::StaleRequest));
    assert_eq!(session.accept(old), Err(CompletionError::StaleRequest));
    session.validate(&fresh).unwrap();
    session.highlight(&fresh).unwrap();
    custom_publisher.finish().unwrap();
    custom_release.send();
    assert!(
        matches!(worker.join().unwrap(), CompletionResult::Items(items) if items[0].source() == fresh.source())
    );
    assert_eq!(
        custom_events.lock().unwrap().as_slice(),
        [CompletionLifecycleEvent::Highlight(completion_item("same"))]
    );
}

#[test]
fn finished_custom_provider_is_cancelled_when_default_candidate_wins() {
    let (custom, custom_started, mut custom_release, custom_events) =
        gated_snapshot_provider(CompletionItemNavigation::Terminal);
    let custom_preview = Arc::clone(&custom);
    let (default, default_started, mut default_release, default_events) =
        gated_snapshot_provider(CompletionItemNavigation::Terminal);
    let defaults = CompletionProviders::default().with(CompletionKind::String, default);
    let (_registry, session) = snapshot_session(custom, CompletionPolicy::Extend, defaults);
    let worker = start_snapshot(&session);
    let default_publisher = default_started.recv().unwrap();
    default_publisher
        .publish(vec![completion_item("default")])
        .unwrap();
    default_publisher.finish().unwrap();
    default_release.send();
    let custom_publisher = custom_started.recv().unwrap();
    custom_publisher
        .publish(vec![completion_item("custom")])
        .unwrap();
    custom_publisher.finish().unwrap();
    custom_release.send();
    let CompletionResult::Items(candidates) = worker.join().unwrap() else {
        panic!("finished providers must retain their candidates");
    };
    let custom_candidate = candidates
        .iter()
        .find(|candidate| candidate.item().insertion.as_ref() == "custom")
        .unwrap();
    let default_candidate = candidates
        .iter()
        .find(|candidate| candidate.item().insertion.as_ref() == "default")
        .unwrap();
    assert_eq!(default_candidate.source(), &CompletionSource::KindDefault);
    session.highlight(custom_candidate).unwrap();
    assert_eq!(
        *custom_preview.preview.lock().unwrap(),
        Some(completion_item("custom"))
    );
    session.accept(default_candidate.clone()).unwrap();
    session.cancel().unwrap();
    assert!(custom_preview.preview.lock().unwrap().is_none());
    assert_eq!(
        custom_events.lock().unwrap().as_slice(),
        [
            CompletionLifecycleEvent::Highlight(completion_item("custom")),
            CompletionLifecycleEvent::Cancel,
        ]
    );
    assert_eq!(
        default_events.lock().unwrap().as_slice(),
        [CompletionLifecycleEvent::Accept(completion_item("default"))]
    );
}

#[test_case(CompletionPolicy::Replace, CompletionProviders::default(), &[]; "replace_unavailable_is_empty")]
#[test_case(
    CompletionPolicy::Extend,
    CompletionProviders::default().with(CompletionKind::String, Arc::new(StaticCompletion("default"))),
    &["default"]
    ; "extend_unavailable_retains_defaults"
)]
fn unavailable_provider_follows_completion_policy(
    policy: CompletionPolicy,
    defaults: CompletionProviders,
    expected: &[&str],
) {
    let (_registry, session) = snapshot_session(Arc::new(UnavailableCompletion), policy, defaults);
    let CompletionResult::Items(items) = futures_lite::future::block_on(session.complete(
        Arc::from(""),
        Arc::from(""),
        0,
        Arc::from("insert"),
    )) else {
        panic!("unavailable provider should complete with policy-composed items");
    };
    assert_eq!(
        items
            .iter()
            .map(|candidate| candidate.item().insertion.as_ref())
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn completion_policy_composes_default_and_provider_items() {
    assert_eq!(
        CompletionPolicy::Disabled.compose(vec![1, 2], vec![3]),
        Vec::<i32>::new()
    );
    assert_eq!(
        CompletionPolicy::Replace.compose(vec![1, 2], vec![3]),
        vec![3]
    );
    assert_eq!(
        CompletionPolicy::Extend.compose(vec![1, 2], vec![3]),
        vec![1, 2, 3]
    );
    assert_eq!(
        CompletionPolicy::Default.compose(vec![1], Vec::<i32>::new()),
        vec![1]
    );
}

#[test]
fn variadic_replace_provider_registers_and_repeats_for_each_slot() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let provider = Arc::new(VariadicCompletionProbe {
        calls: Arc::clone(&calls),
    });
    let mut paths = PositionalArgument::required("paths", ArgumentKind::Directory);
    paths.variadic = true;
    paths.completion = CompletionPolicy::Replace;
    producer
        .replace(vec![
            positional_registration(
                "/paths",
                Arc::from([paths]),
                Arc::new(OutcomeBehavior(CommandOutcome::Completed)),
            )
            .with_argument_completion("paths", provider),
        ])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let command = registry.resolve_for(&target, "/paths").unwrap();
    let session = registry.open_completion(command, target.id()).unwrap();

    for (argument, range) in [("one", 0..3), ("two", 4..7), ("one", 0..3)] {
        let _ = futures_lite::future::block_on(session.complete_input(CompletionInput {
            arguments: Arc::from("one two three "),
            argument: Arc::from(argument),
            argument_index: 0,
            argument_range: Some(range),
            mode: Arc::from("insert"),
        }));
    }

    let calls = calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(argument, _)| argument.as_ref())
            .collect::<Vec<_>>(),
        ["one", "two", "one"]
    );
    assert!(calls[0].1.is_empty());
    assert_eq!(
        calls[1]
            .1
            .iter()
            .flat_map(|argument| argument.values.iter())
            .map(|value| match value {
                ArgumentValue::Directory(path) => path.to_string_lossy(),
                _ => unreachable!(),
            })
            .collect::<Vec<_>>(),
        ["one"]
    );
    assert!(calls[2].1.is_empty());
}

#[test]
fn completion_context_exposes_argument_semantics_and_legacy_input_stays_usable() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let probe = Arc::new(ContextProbe {
        context: Mutex::new(None),
    });
    producer
        .replace(vec![
            positional_registration(
                "/typed",
                Arc::from([
                    PositionalArgument::required(
                        "mode",
                        ArgumentKind::enum_with_default(
                            Arc::from([Arc::from("fast"), Arc::from("safe")]),
                            "safe",
                        ),
                    ),
                    PositionalArgument::optional("path", ArgumentKind::Directory)
                        .with_completion(CompletionPolicy::Replace),
                ]),
                Arc::new(OutcomeBehavior(CommandOutcome::Completed)),
            )
            .with_argument_completion("path", probe.clone()),
        ])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let command = registry.resolve_for(&target, "/typed").unwrap();
    let session = registry.open_completion(command, target.id()).unwrap();

    let _ = futures_lite::future::block_on(session.complete_input(CompletionInput {
        arguments: Arc::from("fast"),
        argument: Arc::from(""),
        argument_index: 1,
        argument_range: Some(0..0),
        mode: Arc::from("insert"),
    }));
    let context = probe.context.lock().unwrap().clone();
    assert_eq!(
        context
            .as_ref()
            .and_then(|value| value.argument_name.as_deref()),
        Some("path")
    );
    assert_eq!(
        context.as_ref().map(|value| value.completion_policy),
        Some(CompletionPolicy::Replace)
    );
    assert_eq!(
        context.as_ref().and_then(|value| value.next_argument_index),
        None
    );
    assert_eq!(
        context.as_ref().map(|value| value.navigation),
        Some(CompletionNavigation::Close)
    );
}

#[test]
fn completion_invalidation_detaches_without_locking_sessions() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let session = completion_session(&registry, &producer, Arc::new(CompletionProbe::default()));
    let session_lock = session.owner.core.state.lock_unpoisoned();
    let registry_for_thread = registry.clone();
    let producer_id = producer.id();
    let (detached_tx, detached_rx) = mpsc::sync_channel(1);

    let worker = thread::spawn(move || {
        let invalidations = registry_for_thread
            .0
            .state
            .lock_unpoisoned()
            .invalidate_completion_sessions(producer_id);
        detached_tx.send(invalidations).unwrap();
    });

    let invalidations = detached_rx.recv_timeout(LOCK_RELEASE_TIMEOUT).unwrap();
    drop(session_lock);
    worker.join().unwrap();
    for callback in invalidations
        .into_iter()
        .filter_map(CompletionInvalidation::prepare)
    {
        callback.call().unwrap();
    }
    assert!(matches!(
        futures_lite::future::block_on(session.complete(
            Arc::from(""),
            Arc::from(""),
            0,
            Arc::from("insert"),
        )),
        CompletionResult::Stale
    ));
}

#[test]
fn superseded_completion_cannot_return_items() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let session = completion_session(
        &registry,
        &producer,
        Arc::new(FirstRequestBlockingCompletion {
            entered: entered_tx,
            release: Mutex::new(release_rx),
        }),
    );
    let first_session = session.clone();
    let first = thread::spawn(move || {
        futures_lite::future::block_on(first_session.complete(
            Arc::from("a"),
            Arc::from("a"),
            0,
            Arc::from("insert"),
        ))
    });
    entered_rx.recv_timeout(LOCK_RELEASE_TIMEOUT).unwrap();

    let second = futures_lite::future::block_on(session.complete(
        Arc::from("ab"),
        Arc::from("ab"),
        0,
        Arc::from("insert"),
    ));
    release_tx.send(()).unwrap();

    assert!(matches!(second, CompletionResult::Items(_)));
    assert_eq!(first.join().unwrap(), CompletionResult::Cancelled);
}

#[test]
fn query_refresh_retains_provider_until_session_cancel() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let probe = Arc::new(CompletionProbe::default());
    let session = completion_session(&registry, &producer, probe.clone());

    for argument in ["a", "ab"] {
        assert!(matches!(
            futures_lite::future::block_on(session.complete(
                Arc::from(argument),
                Arc::from(argument),
                0,
                Arc::from("insert"),
            )),
            CompletionResult::Items(_)
        ));
    }
    assert!(probe.events.lock_unpoisoned().is_empty());

    session.cancel().unwrap();
    assert_eq!(
        *probe.events.lock_unpoisoned(),
        [CompletionLifecycleEvent::Cancel]
    );
}

#[test]
fn invalidating_in_flight_completion_returns_cancelled_then_stale() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let completion = Arc::new(BlockingCompletion {
        entered: entered_tx,
        release: Mutex::new(release_rx),
        events: Mutex::new(Vec::new()),
    });
    let session = completion_session(&registry, &producer, completion.clone());
    let session_for_thread = session.clone();
    let worker = thread::spawn(move || {
        futures_lite::future::block_on(session_for_thread.complete(
            Arc::from(""),
            Arc::from(""),
            0,
            Arc::from("insert"),
        ))
    });
    entered_rx.recv_timeout(LOCK_RELEASE_TIMEOUT).unwrap();

    producer.replace(Vec::new()).unwrap();
    release_tx.send(()).unwrap();

    assert_eq!(worker.join().unwrap(), CompletionResult::Cancelled);
    assert!(matches!(
        futures_lite::future::block_on(session.complete(
            Arc::from(""),
            Arc::from(""),
            0,
            Arc::from("insert"),
        )),
        CompletionResult::Stale
    ));
    assert_eq!(
        *completion.events.lock_unpoisoned(),
        [CompletionLifecycleEvent::Cancel]
    );
}

#[test]
fn final_session_owner_drop_cancels_once() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let probe = Arc::new(CompletionProbe::default());
    let session = completion_session(&registry, &producer, probe.clone());
    let clone = session.clone();
    complete_once(&session);

    drop(session);
    assert!(probe.events.lock_unpoisoned().is_empty());
    drop(clone);

    assert_eq!(
        *probe.events.lock_unpoisoned(),
        vec![CompletionLifecycleEvent::Cancel]
    );
}

#[test]
fn cancelled_completion_session_reopens_with_fresh_id() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let completion = Arc::new(CompletionProbe::default());
    let session = completion_session(&registry, &producer, completion.clone());
    let first = session.id();
    session.cancel().unwrap();

    let reopened = completion_session(&registry, &producer, completion);
    let second = reopened.id();

    assert_ne!(first, second);
}

#[test]
fn final_owner_drop_cancels_in_flight_completion() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let completion = Arc::new(BlockingCompletion {
        entered: entered_tx,
        release: Mutex::new(release_rx),
        events: Mutex::new(Vec::new()),
    });
    let session = completion_session(&registry, &producer, completion.clone());
    let future = session.complete(Arc::from(""), Arc::from(""), 0, Arc::from("insert"));
    let worker = thread::spawn(move || futures_lite::future::block_on(future));
    entered_rx.recv_timeout(LOCK_RELEASE_TIMEOUT).unwrap();

    drop(session);
    release_tx.send(()).unwrap();

    assert_eq!(worker.join().unwrap(), CompletionResult::Cancelled);
    assert_eq!(
        *completion.events.lock_unpoisoned(),
        vec![CompletionLifecycleEvent::Cancel]
    );
}

#[test]
fn accepting_completion_is_terminal_and_fires_once() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let probe = Arc::new(CompletionProbe::default());
    let session = completion_session(&registry, &producer, probe.clone());
    let candidate = complete_once(&session);
    let duplicate = candidate.clone();

    session.accept(candidate).unwrap();

    assert!(matches!(
        session.accept(duplicate),
        Err(CompletionError::StaleSession)
    ));
    assert!(matches!(
        futures_lite::future::block_on(session.complete(
            Arc::from(""),
            Arc::from(""),
            0,
            Arc::from("insert"),
        )),
        CompletionResult::Stale
    ));
    assert!(matches!(
        probe
            .events
            .lock_unpoisoned()
            .as_slice(),
        [CompletionLifecycleEvent::Accept(item)] if item.insertion.as_ref() == "candidate"
    ));
}

#[test_case(Some("objective"), true ; "named")]
#[test_case(None, false ; "unnamed")]
fn raw_argument_takes_one_completion_provider_with_a_name(name: Option<&str>, accepted: bool) {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let mut registration = registration_with(
        "/goal",
        &[],
        Arc::new(OutcomeBehavior(CommandOutcome::Completed)),
        TargetCapabilities::NONE,
    );
    registration.spec.arguments = CommandArguments::Raw {
        required: false,
        name: name.map(Arc::from),
    };
    registration.argument_completions = vec![Some(Arc::new(StaticCompletion("pause")))];
    let replaced = producer.replace(vec![registration]);
    assert_eq!(replaced.is_ok(), accepted, "{replaced:?}");
    if !accepted {
        return;
    }
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let command = registry.resolve_for(&target, "/goal").unwrap();
    let session = registry.open_completion(command, target.id()).unwrap();
    let CompletionResult::Items(items) = futures_lite::future::block_on(session.complete(
        Arc::from("pa"),
        Arc::from("pa"),
        0,
        Arc::from("insert"),
    )) else {
        panic!("expected completion items");
    };
    assert_eq!(
        items
            .iter()
            .map(|candidate| candidate.item().insertion.as_ref())
            .collect::<Vec<_>>(),
        ["pause"]
    );
}

#[test_case("a/x thinking=high hel{lo thi", None ; "brace_in_earlier_string")]
#[test_case("a/x thinking=high note b/y{fast=true, thi", Some("thi") ; "brace_after_multi_token_argument")]
#[test_case("a/x note b/y{thinking=high,", Some("") ; "empty_option_after_comma")]
#[test_case("a/x note \"b/y{thi", None ; "quoted_brace")]
fn model_brace_follows_argument_ownership(arguments: &str, option: Option<&str>) {
    let schema = [
        PositionalArgument::required("base", ArgumentKind::Model),
        PositionalArgument::required("note", ArgumentKind::String),
        PositionalArgument::optional("model", ArgumentKind::Model),
    ];
    let start = arguments
        .rfind(char::is_whitespace)
        .map_or(0, |index| index + 1);
    let input = CompletionInput {
        arguments: Arc::from(arguments),
        argument: Arc::from(&arguments[start..]),
        argument_index: 2,
        argument_range: Some(start..arguments.len()),
        mode: Arc::from("insert"),
    };
    let normalized = input.clone().normalized(&schema, arguments.len());
    match option {
        Some(option) => assert_eq!(normalized.argument.as_ref(), option),
        None => assert_eq!(normalized, input),
    }
}
