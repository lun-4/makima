use super::*;
use test_case::test_case;

#[test]
fn queued_dispatch_pins_host_admission_before_focus_changes() {
    struct FocusHost(Arc<AtomicU64>);
    impl CommandHost for FocusHost {
        fn admission_context(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
            Some(Arc::new(self.0.load(Ordering::SeqCst)))
        }
        fn request(&self, _: HostRequest) -> CommandFuture<Result<HostResponse, CommandError>> {
            Box::pin(async { Ok(HostResponse::Completed) })
        }
    }
    struct Probe(Arc<AtomicU64>);
    impl CommandBehavior for Probe {
        fn execute(
            &self,
            invocation: CommandInvocation,
        ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
            self.0.store(
                *invocation.admission_context::<u64>().unwrap(),
                Ordering::SeqCst,
            );
            Box::pin(async { Ok(CommandOutcome::Completed) })
        }
    }
    let registry = CommandRegistry::new();
    let focus = Arc::new(AtomicU64::new(1));
    let seen = Arc::new(AtomicU64::new(0));
    let target = registry
        .prepare_target(TargetCapabilities::NONE, Arc::new(FocusHost(focus.clone())))
        .activate();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    producer
        .replace(vec![registration_with(
            "/pinned",
            &[],
            Arc::new(Probe(seen.clone())),
            TargetCapabilities::NONE,
        )])
        .unwrap();
    let queued = registry.dispatch_input(&target, "/pinned".into());
    focus.store(2, Ordering::SeqCst);
    assert!(matches!(
        futures_lite::future::block_on(queued),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    assert_eq!(seen.load(Ordering::SeqCst), 1);
}

#[test_case(1, Some(1); "pinned_subject")]
#[test_case(0, None; "pinned_absence")]
fn nested_dispatch_preserves_admission_after_focus_changes(initial: u64, expected: Option<u64>) {
    struct FocusHost {
        focus: Arc<AtomicU64>,
        seen: Arc<Mutex<Option<Option<u64>>>>,
    }
    impl CommandHost for FocusHost {
        fn admission_context(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
            let focus = self.focus.load(Ordering::SeqCst);
            (focus != 0).then(|| Arc::new(focus) as Arc<dyn std::any::Any + Send + Sync>)
        }
        fn request(&self, _: HostRequest) -> CommandFuture<Result<HostResponse, CommandError>> {
            panic!("nested request must carry admission")
        }
        fn request_with_admission(
            &self,
            _: HostRequest,
            admission: Option<Arc<dyn std::any::Any + Send + Sync>>,
        ) -> CommandFuture<Result<HostResponse, CommandError>> {
            *self.seen.lock().unwrap() =
                Some(admission.and_then(|value| value.downcast_ref::<u64>().copied()));
            Box::pin(async { Ok(HostResponse::Completed) })
        }
    }
    struct Nested(Arc<AtomicU64>);
    impl CommandBehavior for Nested {
        fn execute(
            &self,
            invocation: CommandInvocation,
        ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
            let focus = self.0.clone();
            Box::pin(async move {
                focus.store(2, Ordering::SeqCst);
                match invocation.dispatch("/probe".into()).await {
                    InputDispatch::Dispatched(outcome) => Ok(outcome),
                    InputDispatch::LiteralInput(_) => panic!("nested command did not dispatch"),
                }
            })
        }
    }
    struct Probe(Arc<Mutex<Option<Option<u64>>>>);
    impl CommandBehavior for Probe {
        fn execute(
            &self,
            invocation: CommandInvocation,
        ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
            *self.0.lock().unwrap() = Some(invocation.admission_context::<u64>().copied());
            Box::pin(async move {
                invocation
                    .host_request(HostRequest::Builtin(BuiltinOperation::OpenModelPicker))
                    .await?;
                Ok(CommandOutcome::Completed)
            })
        }
    }
    let registry = CommandRegistry::new();
    let focus = Arc::new(AtomicU64::new(initial));
    let seen = Arc::new(Mutex::new(None));
    let host_seen = Arc::new(Mutex::new(None));
    let target = registry.bind_target(
        TargetCapabilities::NONE,
        Arc::new(FocusHost {
            focus: focus.clone(),
            seen: host_seen.clone(),
        }),
    );
    let producer = registry.create_producer(ProducerPrecedence::Application);
    producer
        .replace(vec![
            registration_with(
                "/nested",
                &[],
                Arc::new(Nested(focus)),
                TargetCapabilities::NONE,
            ),
            registration_with(
                "/probe",
                &[],
                Arc::new(Probe(seen.clone())),
                TargetCapabilities::NONE,
            ),
        ])
        .unwrap();
    assert!(matches!(
        futures_lite::future::block_on(registry.dispatch_input(&target, "/nested".into())),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    assert_eq!(*seen.lock().unwrap(), Some(expected));
    assert_eq!(*host_seen.lock().unwrap(), Some(expected));
}

#[test]
fn resolve_input_uses_shared_parser_and_preserves_arguments() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Plugin);
    producer
        .replace(vec![registration("/test", TargetCapabilities::NONE)])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));

    let resolved = registry
        .resolve_input_for(&target, "  /TeSt alpha  beta ")
        .unwrap();

    assert_eq!(resolved.command.invoked_name(), "/TeSt");
    assert_eq!(resolved.arguments.as_ref(), "alpha  beta");
    assert!(matches!(
        registry.resolve_input_for(&target, "literal input"),
        Err(ResolutionError::UnknownCommand(name)) if name.as_ref() == "literal input"
    ));
}

#[test]
fn typed_dispatch_parses_quoted_arguments_before_behavior() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let executions = Arc::new(AtomicU64::new(0));
    producer
        .replace(vec![positional_registration(
            "/typed",
            Arc::from([
                PositionalArgument::required("message", ArgumentKind::String),
                PositionalArgument::required("count", ArgumentKind::Integer),
            ]),
            Arc::new(CountingBehavior(Arc::clone(&executions))),
        )])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));

    assert!(matches!(
        futures_lite::future::block_on(
            registry.dispatch_input(&target, "/typed \"hello world\" 3".into(),)
        ),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    assert_eq!(executions.load(Ordering::Relaxed), 1);
}

#[test]
fn invalid_typed_input_prevents_behavior_execution() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let executions = Arc::new(AtomicU64::new(0));
    producer
        .replace(vec![positional_registration(
            "/typed",
            Arc::from([PositionalArgument::required(
                "mode",
                ArgumentKind::Enum(Arc::from([Arc::from("fast"), Arc::from("safe")])),
            )]),
            Arc::new(CountingBehavior(Arc::clone(&executions))),
        )])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));

    let outcome =
        futures_lite::future::block_on(registry.dispatch_input(&target, "/typed slow".into()));

    assert!(matches!(
        outcome,
        InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::TypedArguments { .. }))
    ));
    assert_eq!(executions.load(Ordering::Relaxed), 0);
}

#[test]
fn projection_and_dispatch_share_capability_filter() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Builtin);
    let required = TargetCapabilities::from_capability(TargetCapability::InteractiveUi);
    producer
        .replace(vec![registration("/picker", required)])
        .unwrap();
    let portable = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let interactive = registry.bind_target(required, Arc::new(Host));

    assert!(registry.resolve_for(&portable, "/picker").is_err());
    assert!(registry.presented_commands(&portable).unwrap().is_empty());
    assert!(matches!(
        futures_lite::future::block_on(registry.dispatch_input(&portable, "/picker".into())),
        InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::UnknownCommand(_)))
    ));
    assert_eq!(registry.presented_commands(&interactive).unwrap().len(), 1);
    assert!(matches!(
        futures_lite::future::block_on(registry.dispatch_input(&interactive, "/picker".into())),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
}

#[test]
fn dispatch_capabilities_can_differ_from_presentation() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Builtin);
    let command_capability =
        TargetCapabilities::from_capability(TargetCapability::SessionReplacement);
    producer
        .replace(vec![registration("/new", command_capability)])
        .unwrap();
    let target = registry.bind_target_with_presentation(
        command_capability,
        TargetCapabilities::NONE,
        Arc::new(Host),
    );

    assert!(registry.presented_commands(&target).unwrap().is_empty());
    assert!(registry.resolve_for(&target, "/new").is_ok());
    assert!(matches!(
        futures_lite::future::block_on(registry.dispatch_input(&target, "/new".into())),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));

    let unexecutable = registry.bind_target_with_presentation(
        TargetCapabilities::NONE,
        command_capability,
        Arc::new(Host),
    );
    assert!(
        registry
            .presented_commands(&unexecutable)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn foreign_target_is_rejected() {
    let registry = CommandRegistry::new();
    let foreign_registry = CommandRegistry::new();
    let foreign = foreign_registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));

    assert!(matches!(
        registry.snapshot_for(&foreign),
        Err(CommandError::StaleTarget)
    ));
}

#[test]
fn replaced_resolved_command_is_stale() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    producer
        .replace(vec![registration("/old", TargetCapabilities::NONE)])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let resolved = registry.resolve_for(&target, "/old").unwrap();
    producer
        .replace(vec![registration("/new", TargetCapabilities::NONE)])
        .unwrap();

    let outcome = futures_lite::future::block_on(registry.dispatch_command(
        &target,
        resolved,
        Arc::from(""),
        "/old".into(),
    ));

    assert!(matches!(
        outcome,
        CommandOutcome::Failed(CommandError::StaleCommand)
    ));
}

#[test]
fn dispatch_rejects_foreign_command_and_target_without_execution() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let executions = Arc::new(AtomicU64::new(0));
    producer
        .replace(vec![registration_with(
            "/local",
            &[],
            Arc::new(CountingBehavior(Arc::clone(&executions))),
            TargetCapabilities::NONE,
        )])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let command = registry.resolve_for(&target, "/local").unwrap();
    let foreign_registry = CommandRegistry::new();
    let foreign_producer = foreign_registry.create_producer(ProducerPrecedence::Application);
    foreign_producer
        .replace(vec![registration("/foreign", TargetCapabilities::NONE)])
        .unwrap();
    let foreign_target = foreign_registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let foreign_command = foreign_registry
        .resolve_for(&foreign_target, "/foreign")
        .unwrap();

    assert!(matches!(
        futures_lite::future::block_on(registry.dispatch_input(&foreign_target, "/local".into())),
        InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::StaleTarget))
    ));
    assert!(matches!(
        futures_lite::future::block_on(registry.dispatch_command(
            &foreign_target,
            command,
            Arc::from(""),
            "/local".into(),
        )),
        CommandOutcome::Failed(CommandError::StaleTarget)
    ));
    assert!(matches!(
        futures_lite::future::block_on(registry.dispatch_command(
            &target,
            foreign_command,
            Arc::from(""),
            "/foreign".into(),
        )),
        CommandOutcome::Failed(CommandError::StaleCommand)
    ));
    assert_eq!(executions.load(Ordering::Relaxed), 0);
}

#[test_case("/lmao" => SlashClass::Command("/lmao") ; "single slash is a command")]
#[test_case(" /lmao" => SlashClass::Command("/lmao") ; "leading whitespace is trimmed")]
#[test_case("//lmao" => SlashClass::EscapedLiteral("/lmao") ; "double slash strips one slash")]
#[test_case("///lmao" => SlashClass::EscapedLiteral("//lmao") ; "triple slash strips one slash")]
#[test_case("//" => SlashClass::EscapedLiteral("/") ; "bare double slash")]
#[test_case("prose" => SlashClass::Plain ; "prose is plain")]
#[test_case("" => SlashClass::Plain ; "empty is plain")]
#[test_case("\u{200B}/lmao" => SlashClass::Plain ; "invisible prefix is not trimmed")]
fn classify_input_cases(input: &str) -> SlashClass<'_> {
    classify_input(input)
}

#[test_case("/lmao" => matches InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::UnknownCommand(name))) if name.as_ref() == "/lmao" ; "unknown slash is rejected with its name")]
#[test_case(" /lmao" => matches InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::UnknownCommand(name))) if name.as_ref() == "/lmao" ; "leading whitespace rejected with trimmed name")]
#[test_case("/" => matches InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::UnknownCommand(name))) if name.as_ref() == "/" ; "bare slash is rejected")]
#[test_case("//lmao" => matches InputDispatch::LiteralInput(content) if content.text.as_ref() == "/lmao" ; "escaped literal strips exactly one slash")]
#[test_case("///lmao" => matches InputDispatch::LiteralInput(content) if content.text.as_ref() == "//lmao" ; "triple slash strips exactly one slash")]
#[test_case(" //lmao" => matches InputDispatch::LiteralInput(content) if content.text.as_ref() == "/lmao" ; "leading whitespace escaped literal is trimmed")]
#[test_case("literal input" => matches InputDispatch::LiteralInput(content) if content.text.as_ref() == "literal input" ; "prose stays literal")]
#[test_case("/real" => matches InputDispatch::Dispatched(CommandOutcome::Completed) ; "registered command still dispatches")]
#[test_case("//real" => matches InputDispatch::LiteralInput(content) if content.text.as_ref() == "/real" ; "escaped registered command stays literal")]
fn dispatch_input_classifies_and_rejects(text: &str) -> InputDispatch {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    producer
        .replace(vec![registration("/real", TargetCapabilities::NONE)])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    futures_lite::future::block_on(registry.dispatch_input(&target, text.into()))
}

#[test]
fn escaped_literal_preserves_attachments() {
    let registry = CommandRegistry::new();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let attachments = Arc::from([CommandAttachment {
        media_type: Arc::from("image/png"),
        data: Arc::from("bytes"),
    }]);
    let content = CommandContent {
        text: Arc::from("//lmao"),
        attachments,
    };

    match futures_lite::future::block_on(registry.dispatch_input(&target, content)) {
        InputDispatch::LiteralInput(literal) => {
            assert_eq!(literal.text.as_ref(), "/lmao");
            assert_eq!(literal.attachments.len(), 1);
            assert_eq!(literal.attachments[0].media_type.as_ref(), "image/png");
            assert_eq!(literal.attachments[0].data.as_ref(), "bytes");
        }
        other => panic!("expected LiteralInput, got {other:?}"),
    }
}
