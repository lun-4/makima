use super::*;

#[test]
fn prepared_target_is_stale_until_activation() {
    let registry = CommandRegistry::new();
    let prepared = registry.prepare_target(TargetCapabilities::NONE, Arc::new(Host));
    let id = prepared.handle().id();

    assert!(matches!(
        registry.snapshot_for(prepared.handle()),
        Err(CommandError::StaleTarget)
    ));

    let target = prepared.activate();
    assert_eq!(target.id(), id);
    assert!(registry.snapshot_for(&target).is_ok());
}

#[test]
fn dropped_prepared_target_is_never_published() {
    let registry = CommandRegistry::new();
    let prepared = registry.prepare_target(TargetCapabilities::NONE, Arc::new(Host));
    let handle = prepared.handle().clone();
    drop(prepared);

    assert!(matches!(
        registry.snapshot_for(&handle),
        Err(CommandError::StaleTarget)
    ));
}

#[test]
fn positional_schema_validation_is_atomic() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    producer
        .replace(vec![registration("/old", TargetCapabilities::NONE)])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let generation = registry.snapshot_for(&target).unwrap().generation();
    let invalid = positional_registration(
        "/new",
        Arc::from([
            PositionalArgument::required("value", ArgumentKind::String),
            PositionalArgument::required("value", ArgumentKind::Integer),
        ]),
        Arc::new(OutcomeBehavior(CommandOutcome::Completed)),
    );

    assert!(matches!(
        producer.replace(vec![invalid]),
        Err(RegistrationError::InvalidArgumentSchema(name)) if name.as_ref() == "value"
    ));

    let snapshot = registry.snapshot_for(&target).unwrap();
    assert_eq!(snapshot.generation(), generation);
    assert_eq!(snapshot.commands().len(), 1);
    assert_eq!(snapshot.commands()[0].spec().name.as_ref(), "/old");
    assert!(registry.resolve_for(&target, "/new").is_err());
}

#[test]
fn portable_override_wins_over_restricted_builtin() {
    let registry = CommandRegistry::new();
    let builtin = registry.create_producer(ProducerPrecedence::Builtin);
    builtin
        .replace(vec![registration(
            "/shared",
            TargetCapabilities::from_capability(TargetCapability::InteractiveUi),
        )])
        .unwrap();
    let plugin = registry.create_producer(ProducerPrecedence::Plugin);
    plugin
        .replace(vec![registration("/shared", TargetCapabilities::NONE)])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));

    let resolved = registry.resolve_for(&target, "/shared").unwrap();
    assert_eq!(resolved.producer_id(), plugin.id());
    assert!(matches!(
        futures_lite::future::block_on(registry.dispatch_input(&target, "/shared".into())),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
}

#[test]
fn producer_replacement_is_atomic_on_validation_failure() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    producer
        .replace(vec![registration("/old", TargetCapabilities::NONE)])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let generation = registry.snapshot_for(&target).unwrap().generation();
    let invalid = positional_registration(
        "/invalid",
        Arc::from([
            PositionalArgument::optional("first", ArgumentKind::String),
            PositionalArgument::required("second", ArgumentKind::String),
        ]),
        Arc::new(OutcomeBehavior(CommandOutcome::Completed)),
    );

    assert!(matches!(
        producer.replace(vec![registration("/new", TargetCapabilities::NONE), invalid]),
        Err(RegistrationError::InvalidArgumentOrder(name)) if name.as_ref() == "second"
    ));

    let snapshot = registry.snapshot_for(&target).unwrap();
    assert_eq!(snapshot.generation(), generation);
    assert_eq!(snapshot.commands().len(), 1);
    assert_eq!(snapshot.commands()[0].spec().name.as_ref(), "/old");
    assert!(registry.resolve_for(&target, "/old").is_ok());
    assert!(registry.resolve_for(&target, "/new").is_err());
}

#[test]
fn winner_selection_is_deterministic_and_shared_with_projection() {
    let precedence_registry = CommandRegistry::new();
    let precedence_target =
        precedence_registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    for precedence in [
        ProducerPrecedence::Builtin,
        ProducerPrecedence::Application,
        ProducerPrecedence::Mcp,
        ProducerPrecedence::Plugin,
    ] {
        let producer = precedence_registry.create_producer(precedence);
        producer
            .replace(vec![registration("/precedence", TargetCapabilities::NONE)])
            .unwrap();
        assert_eq!(
            precedence_registry
                .resolve_for(&precedence_target, "/precedence")
                .unwrap()
                .producer_id(),
            producer.id()
        );
    }

    let registry = CommandRegistry::new();
    let alias = registry.create_producer(ProducerPrecedence::Plugin);
    alias
        .replace(vec![registration_with(
            "/alias-owner",
            &["/shared"],
            Arc::new(OutcomeBehavior(CommandOutcome::Completed)),
            TargetCapabilities::NONE,
        )])
        .unwrap();
    let first = registry.create_producer(ProducerPrecedence::Plugin);
    first
        .replace(vec![registration("/shared", TargetCapabilities::NONE)])
        .unwrap();
    let second = registry.create_producer(ProducerPrecedence::Plugin);
    second
        .replace(vec![registration("/shared", TargetCapabilities::NONE)])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));

    let winner = registry.resolve_for(&target, "/shared").unwrap();
    assert_eq!(winner.producer_id(), first.id());
    let projected = registry
        .snapshot_for(&target)
        .unwrap()
        .commands()
        .iter()
        .find(|command| command.invoked_name() == "/shared")
        .unwrap()
        .clone();
    assert_eq!(projected.producer_id(), winner.producer_id());

    assert!(first.remove());
    assert_eq!(
        registry
            .resolve_for(&target, "/shared")
            .unwrap()
            .producer_id(),
        second.id()
    );
    assert!(second.remove());
    assert_eq!(
        registry
            .resolve_for(&target, "/shared")
            .unwrap()
            .producer_id(),
        alias.id()
    );
}

#[test]
fn subscription_reports_final_generation() {
    let registry = CommandRegistry::new();
    let subscription = registry.subscribe();
    let initial = subscription.generation();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    producer
        .replace(vec![registration("/first", TargetCapabilities::NONE)])
        .unwrap();
    producer
        .replace(vec![registration("/second", TargetCapabilities::NONE)])
        .unwrap();

    let generation = futures_lite::future::block_on(subscription.changed(initial));
    assert_eq!(generation, subscription.generation());
    assert!(generation > initial);
}

#[test]
fn subscriber_waker_reenters_registry_after_lock_release() {
    let registry = CommandRegistry::new();
    let subscription = registry.subscribe();
    let initial = subscription.generation();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let (woke_tx, woke_rx) = mpsc::sync_channel(1);
    let mut changed = subscription.changed(initial);
    let waker = Waker::from(Arc::new(ReentrantRegistryWaker {
        registry: registry.clone(),
        woke: woke_tx,
    }));
    let mut context = Context::from_waker(&waker);
    assert!(matches!(changed.as_mut().poll(&mut context), Poll::Pending));
    let (done_tx, done_rx) = mpsc::sync_channel(1);

    let worker = thread::spawn(move || {
        let result = producer.replace(vec![registration("/changed", TargetCapabilities::NONE)]);
        done_tx.send(result).unwrap();
    });

    woke_rx.recv_timeout(LOCK_RELEASE_TIMEOUT).unwrap();
    done_rx.recv_timeout(LOCK_RELEASE_TIMEOUT).unwrap().unwrap();
    worker.join().unwrap();
    assert!(matches!(
        changed.as_mut().poll(&mut context),
        Poll::Ready(_)
    ));
}

#[test]
fn replacement_publishes_only_after_sessions_are_stale() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let session = completion_session(&registry, &producer, Arc::new(CompletionProbe::default()));
    let command = session.command().clone();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let initial = registry.snapshot_for(&target).unwrap();
    let session_lock = session.owner.core.state.lock_unpoisoned();
    let producer_for_thread = producer.clone();
    let worker = thread::spawn(move || producer_for_thread.replace(Vec::new()));

    let deadline = std::time::Instant::now() + LOCK_RELEASE_TIMEOUT;
    loop {
        let state = registry.0.state.lock_unpoisoned();
        if state.producers[0].generation % 2 == 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "replacement did not enter its invalidation phase"
        );
        drop(state);
        thread::yield_now();
    }
    let snapshot = registry.snapshot_for(&target).unwrap();
    assert_eq!(snapshot.generation(), initial.generation());
    assert_eq!(snapshot.commands()[0].command_id(), command.command_id());
    let late_subscription = registry.subscribe();
    assert_eq!(late_subscription.generation(), initial.generation());
    assert!(matches!(
        registry.open_completion(command, target.id()),
        Err(CompletionError::StaleCommand)
    ));

    drop(session_lock);
    worker.join().unwrap().unwrap();
    assert!(late_subscription.generation() > initial.generation());
    assert!(
        registry
            .snapshot_for(&target)
            .unwrap()
            .commands()
            .is_empty()
    );
}

#[test]
fn subscriber_observes_stale_session_at_new_generation() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let session = completion_session(&registry, &producer, Arc::new(CompletionProbe::default()));
    let subscription = registry.subscribe();
    let initial = subscription.generation();
    let mut changed = subscription.changed(initial);
    let (result_tx, result_rx) = mpsc::sync_channel(1);
    let waker = Waker::from(Arc::new(CompletionSessionWaker {
        session,
        result: result_tx,
    }));
    let mut context = Context::from_waker(&waker);
    assert!(matches!(changed.as_mut().poll(&mut context), Poll::Pending));

    producer.replace(Vec::new()).unwrap();

    assert_eq!(
        result_rx.recv_timeout(LOCK_RELEASE_TIMEOUT).unwrap(),
        CompletionResult::Stale
    );
    assert!(matches!(
        changed.as_mut().poll(&mut context),
        Poll::Ready(generation) if generation > initial
    ));
}

#[test]
fn producer_replacement_cancels_completion_once_and_rejects_reuse() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let probe = Arc::new(CompletionProbe::default());
    let session = completion_session(&registry, &producer, probe.clone());
    let candidate = complete_once(&session);

    producer.replace(Vec::new()).unwrap();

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
        session.highlight(&candidate),
        Err(CompletionError::StaleSession)
    ));
    assert!(matches!(
        session.accept(candidate),
        Err(CompletionError::StaleSession)
    ));
    assert_eq!(probe.completions.load(Ordering::Relaxed), 1);
    assert_eq!(
        *probe.events.lock_unpoisoned(),
        [CompletionLifecycleEvent::Cancel]
    );
    session.cancel().unwrap();
}

#[test]
fn producer_removal_cancels_completion_outside_registry_lock() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let probe = Arc::new(CompletionProbe {
        reenter: Some(registry.clone()),
        ..CompletionProbe::default()
    });
    let session = completion_session(&registry, &producer, probe.clone());
    drop(complete_once(&session));

    assert!(producer.remove());

    assert_eq!(
        *probe.events.lock_unpoisoned(),
        [CompletionLifecycleEvent::Cancel]
    );
    assert!(!producer.remove());
}
