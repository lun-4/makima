use crate::support::BUNDLE;
use makima_lua::test_support::{EventHandleTestExt, PluginHostTestExt};
use std::sync::Arc;

use makima_commands::{
    CommandError, CommandHost, CommandOutcome, CommandRegistry, HostResponse, InputDispatch,
};
use makima_lua::test_support::HANG_GUARD;
use makima_lua::{EventHandle, PluginHost, UiAction};
use test_case::test_case;

const STALE_GENERATION_ARG: &str = "stale-generation";
const CURRENT_GENERATION_ARG: &str = "current-generation";
const COMMAND_PLUGIN: &str = r#"
    makima.api.register_command({
        name = "/typed",
        tui_only = false,
        arguments = {
            { name = "label", type = "string" },
            { name = "count", type = "integer" },
            { name = "source", type = "file" },
            { name = "destination", type = "directory" },
            { name = "tag", type = "string", optional = true },
            { name = "extras", type = "file", optional = true, variadic = true },
        },
        handler = function(opts)
            local values = opts.values
            local tag = values.tag == nil and "<nil>" or values.tag
            makima.notify(table.concat({
                opts.args,
                table.concat(opts.fargs, ","),
                values.label,
                tostring(values.count),
                values.source,
                values.destination,
                tag,
                table.concat(values.extras, ","),
            }, "|"))
        end,
    })
"#;

const GENERATION_A_PLUGIN: &str = r#"
    makima.api.register_command({
        name = "/typed",
        tui_only = false,
        arguments = { { name = "value", type = "string" } },
        handler = function(opts) makima.notify("A:" .. opts.values.value) end,
    })
"#;

const GENERATION_B_PLUGIN: &str = r#"
    makima.api.register_command({
        name = "/typed",
        tui_only = false,
        arguments = { { name = "value", type = "string" } },
        handler = function(opts) makima.notify("B:" .. opts.values.value) end,
    })
"#;

struct TestCommandHost;

impl CommandHost for TestCommandHost {
    fn request(
        &self,
        _request: makima_commands::HostRequest,
    ) -> makima_commands::CommandFuture<Result<HostResponse, makima_commands::CommandError>> {
        Box::pin(async { Ok(HostResponse::Completed) })
    }
}

fn setup() -> (
    PluginHost,
    CommandRegistry,
    makima_commands::TargetHandle,
    flume::Receiver<UiAction>,
) {
    let host = PluginHost::new(BUNDLE, Arc::new(makima_agent::tools::ToolRegistry::new())).unwrap();
    host.load_source("typed_routes", COMMAND_PLUGIN).unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(TestCommandHost),
    );
    let actions = host.ui_action_rx();
    (host, registry, target, actions)
}

fn next_notice(actions: &flume::Receiver<UiAction>) -> String {
    match actions
        .recv_timeout(HANG_GUARD)
        .expect("typed command handler did not run")
    {
        UiAction::Notice { text: message, .. } => message,
        _ => panic!("expected a flash from typed command handler"),
    }
}

fn dispatch_via_registry(
    registry: &CommandRegistry,
    target: &makima_commands::TargetHandle,
    actions: &flume::Receiver<UiAction>,
    raw_args: &str,
) -> String {
    let input = format!("   /typed {raw_args}   ");
    let outcome = smol::block_on(registry.dispatch_input(target, input.as_str().into()));
    assert!(matches!(
        outcome,
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    next_notice(actions)
}

#[test]
fn typed_registry_route_reaches_the_handler_with_parsed_values() {
    let cases = [
        (
            r#""hello world" 42 "src/input file.txt" "build output""#,
            r#""hello world" 42 "src/input file.txt" "build output"|hello world,42,src/input file.txt,build output|hello world|42|src/input file.txt|build output|<nil>|"#,
        ),
        (
            r#""hello world" 42 "src/input file.txt" "build output" "tag value" "extra one" extra-two"#,
            r#""hello world" 42 "src/input file.txt" "build output" "tag value" "extra one" extra-two|hello world,42,src/input file.txt,build output,tag value,extra one,extra-two|hello world|42|src/input file.txt|build output|tag value|extra one,extra-two"#,
        ),
    ];

    for (raw_args, expected) in cases {
        let (_host, registry, target, actions) = setup();
        assert_eq!(
            dispatch_via_registry(&registry, &target, &actions, raw_args),
            expected
        );
    }
}

fn assert_registry_rejects(raw_args: &str) {
    let (_host, registry, target, actions) = setup();
    let input = format!(" /typed {raw_args} ");
    let outcome = smol::block_on(registry.dispatch_input(&target, input.as_str().into()));
    assert!(matches!(
        outcome,
        InputDispatch::Dispatched(CommandOutcome::Failed(
            makima_commands::CommandError::TypedArguments { .. }
        ))
    ));
    assert!(matches!(
        actions.try_recv(),
        Err(flume::TryRecvError::Empty)
    ));
}

#[test]
fn queued_execute_command_rejects_retired_generation_before_worker_consumes_it() {
    let host = PluginHost::new(BUNDLE, Arc::new(makima_agent::tools::ToolRegistry::new())).unwrap();
    host.load_source("generation", GENERATION_A_PLUGIN).unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(TestCommandHost),
    );
    let actions = host.ui_action_rx();
    let release = host.pause_worker_for_test();

    let old_outcome = smol::spawn(registry.dispatch_input(&target, "/typed generation-a".into()));

    let replacement = host
        .queue_load_source_for_test("generation", GENERATION_B_PLUGIN)
        .unwrap();
    release.send(()).unwrap();
    replacement
        .recv()
        .expect("replacement load reply")
        .expect("replacement load failed");
    host.wait_for_worker_barrier_for_test();
    assert!(matches!(
        smol::block_on(old_outcome),
        InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::Producer(error)))
            if error.as_ref() == makima_lua::test_support::COMMAND_HANDLER_UNAVAILABLE
    ));

    assert!(matches!(
        actions.try_recv(),
        Err(flume::TryRecvError::Empty)
    ));

    let new_outcome =
        smol::block_on(registry.dispatch_input(&target, "/typed generation-b".into()));
    assert!(matches!(
        new_outcome,
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    assert_eq!(next_notice(&actions), "B:generation-b");
}

#[test]
fn callbacks_none_lifecycle_rejects_retired_generation() {
    let host = PluginHost::new(BUNDLE, Arc::new(makima_agent::tools::ToolRegistry::new())).unwrap();
    host.load_source(
        "lifecycle_generation",
        r#"
        makima.api.register_command({
            name = "/deploy",
            tui_only = false,
            arguments = { { name = "value", type = "string", completion = {
                items = {},
                on_cancel = function() makima.notify("old-generation") end,
            } } },
            handler = function() end,
        })
        "#,
    )
    .unwrap();
    let registry = host.command_registry();
    let target = registry.bind_target(
        makima_commands::TargetCapabilities::ALL,
        Arc::new(TestCommandHost),
    );
    let command = registry.resolve_for(&target, "/deploy").unwrap();
    let session = registry.open_completion(command, target.id()).unwrap();
    let _ = smol::block_on(session.complete(Arc::from(""), Arc::from(""), 0, Arc::from("build")));
    let context = makima_lua::CommandArgumentContext {
        command: Arc::from("/deploy"),
        plugin: Arc::from("lifecycle_generation"),
        args: STALE_GENERATION_ARG.into(),
        arg: STALE_GENERATION_ARG.into(),
        index: 0,
        mode: "build".into(),
        session: 1,
        generation: 0,
        command_generation: host
            .event_handle()
            .command_generation_for_test("lifecycle_generation", "/deploy"),
        argument_name: Some(Arc::from("value")),
        argument_kind: Some("string".into()),
        preceding_arguments: Arc::from([]),
    };
    host.load_source(
        "lifecycle_generation",
        r#"
        makima.api.register_command({
            name = "/deploy",
            tui_only = false,
            arguments = { { name = "value", type = "string", completion = {
                items = {},
                on_cancel = function(ctx) makima.notify(ctx.arg) end,
            } } },
            handler = function() end,
        })
        "#,
    )
    .unwrap();
    host.wait_for_worker_barrier_for_test();
    let new_generation = host
        .event_handle()
        .command_generation_for_test("lifecycle_generation", "/deploy");
    assert_ne!(context.command_generation, new_generation);
    let flashes = host.ui_action_rx();
    while flashes.try_recv().is_ok() {}
    let current = makima_lua::CommandArgumentContext {
        args: CURRENT_GENERATION_ARG.into(),
        arg: CURRENT_GENERATION_ARG.into(),
        command_generation: new_generation,
        ..context.clone()
    };
    handle_lifecycle_for_test(&host.event_handle(), context);
    handle_lifecycle_for_test(&host.event_handle(), current);
    let Ok(UiAction::Notice { text: message, .. }) = flashes.recv_timeout(HANG_GUARD) else {
        panic!("current generation lifecycle never flashed");
    };
    assert_eq!(
        message, CURRENT_GENERATION_ARG,
        "retired generation ran its hook"
    );
}

fn handle_lifecycle_for_test(handle: &EventHandle, context: makima_lua::CommandArgumentContext) {
    handle.command_argument_lifecycle(
        context,
        makima_lua::CommandArgumentLifecycle::Cancel,
        None,
        makima_agent::CancelToken::none(),
    );
}

#[test_case(r#""hello world" nope "src/input file.txt" "build output""# ; "invalid_integer")]
#[test_case(r#""hello world 42"# ; "unterminated_quote")]
#[test_case(r#""hello world" 42"# ; "missing_required_paths")]
fn invalid_typed_invocations_never_reach_the_handler(raw_args: &str) {
    assert_registry_rejects(raw_args);
}
