use crate::session::coordinator::SessionCoordinatorHandle;
use makima_commands::CommandHost;
use makima_config::locations::{CLAUDE_COMMANDS_DIR, COMMANDS_DIR, PROJECT_DIR};
use makima_domain::LockExt;
use makima_domain::ModelPolicy;
use makima_providers::{
    Effort, Model, ModelId, ModelSelectionPatch, ModelSettingsPatch, ThinkingConfig,
};
use makima_storage::checkpoint::ClaimingWriter;
use tempfile::TempDir;
use test_case::test_case;

use super::*;

#[test_case(
    "---\nname: review\ndescription: Code review\nargument-hint: <file>\n---\nReview $ARGUMENTS",
    "review", "Code review", true
    ; "full_frontmatter"
)]
#[test_case(
    "Review $ARGUMENTS",
    "test-cmd", "", true
    ; "body_placeholder_without_hint"
)]
#[test_case(
    "Just do things",
    "test-cmd", "", false
    ; "no_frontmatter_uses_filename"
)]
#[test_case(
    "---\ndescription: Quick fix\n---\nFix the code",
    "test-cmd", "Quick fix", false
    ; "no_args_placeholder"
)]
fn parse_command_fields(
    content: &str,
    expected_name: &str,
    expected_desc: &str,
    expected_has_args: bool,
) {
    let path = PathBuf::from("/fake/test-cmd.md");
    let cmd = parse_command(content, &path, CommandScope::Project).unwrap();
    assert_eq!(cmd.name, expected_name);
    assert_eq!(cmd.description, expected_desc);
    assert_eq!(cmd.has_args(), expected_has_args);
    assert_eq!(
        cmd.argument_hint.as_deref(),
        (content.contains("argument-hint")).then_some("<file>")
    );
}

struct FakeCommandHost;
fn test_coordinator(
    model: &str,
    models: &[&str],
) -> (
    crate::session::coordinator::SessionCoordinatorHandle,
    crate::headless::InteractiveHandle,
) {
    let checkpoint = ClaimingWriter::accept_all();
    let session_id = makima_domain::id::MakimaId::generate();
    let coordinator = crate::session::coordinator::SessionCoordinatorHandle::register(
        crate::session::coordinator::SessionCoordinatorParams {
            session_id,
            catalog: Default::default(),
            definitions: crate::session::coordinator::builtin_option_definitions(
                &ModelId::parse(model).unwrap(),
                models.iter().map(|model| ModelId::parse(model).unwrap()),
                false,
                false,
                false,
                ThinkingConfig::Off,
            ),
            persisted_options: Default::default(),
            model_policy: Arc::new(ModelPolicy::default()),
            checkpoint,
            mailbox: crate::SessionMailbox::new(session_id),
        },
    )
    .unwrap();
    let handle = crate::headless::tests::command_fixture(
        Model::from_id(ModelId::parse(model).unwrap()),
        coordinator.clone(),
    );
    smol::block_on(handle.initialized_root()).unwrap();
    coordinator
        .bind_permissions(Arc::clone(&handle.permissions))
        .unwrap();
    (coordinator, handle)
}

#[derive(Default)]
struct RecordingCommandHost(std::sync::Mutex<Vec<makima_commands::BuiltinOperation>>);

impl makima_commands::CommandHost for RecordingCommandHost {
    fn request(
        &self,
        request: makima_commands::HostRequest,
    ) -> CommandFuture<Result<makima_commands::HostResponse, CommandError>> {
        match request {
            HostRequest::Builtin(operation) => {
                self.0.lock_unpoisoned().push(operation);
                Box::pin(async { Ok(makima_commands::HostResponse::Completed) })
            }
            HostRequest::Context(request) => Box::pin(async move {
                let response = match request {
                    HostContextRequest::Models => HostContextResponse::Models {
                        listed: Arc::from([ModelId::new("openai", "gpt-5")]),
                        uncertain: Arc::default(),
                        unlisted: Arc::default(),
                    },
                    HostContextRequest::ThemeNames => {
                        HostContextResponse::Values(Arc::from([Arc::from("dark")]))
                    }
                    HostContextRequest::WorkingDirectory => {
                        HostContextResponse::WorkingDirectory(PathBuf::from("/project"))
                    }
                    HostContextRequest::FastModeSupported => {
                        HostContextResponse::FastModeSupported(true)
                    }
                    HostContextRequest::SessionId => {
                        HostContextResponse::SessionId(Arc::from("session-id"))
                    }
                };
                Ok(HostResponse::Context(response))
            }),
        }
    }
}

impl makima_commands::CommandHost for FakeCommandHost {
    fn request(
        &self,
        _request: makima_commands::HostRequest,
    ) -> CommandFuture<Result<makima_commands::HostResponse, CommandError>> {
        Box::pin(async { Ok(makima_commands::HostResponse::Completed) })
    }
}

fn target(registry: &makima_commands::CommandRegistry) -> makima_commands::TargetHandle {
    registry.bind_target(
        makima_commands::TargetCapabilities::default(),
        Arc::new(FakeCommandHost),
    )
}

fn custom_command(content: &str) -> CustomCommand {
    CustomCommand {
        name: "review".into(),
        description: "Code review".into(),
        content: content.into(),
        scope: CommandScope::Project,
        accepts_args: true,
        argument_hint: None,
    }
}

#[test]
fn frontmatter_argument_hint_is_published() {
    let path = PathBuf::from("/fake/review.md");
    let command = parse_command(
        "---\nargument-hint: <file>\n---\nReview $ARGUMENTS",
        &path,
        CommandScope::Project,
    )
    .unwrap();
    let registry = makima_commands::CommandRegistry::new();
    let producer = registry.create_producer(makima_commands::ProducerPrecedence::Application);
    register_commands(&producer, &[command]).unwrap();
    let target = target(&registry);
    assert_eq!(
        registry
            .resolve_for(&target, "/project:review")
            .unwrap()
            .spec()
            .docs
            .argument_hint
            .as_deref(),
        Some("<file>")
    );
}

#[test]
fn custom_command_dispatch_preserves_markdown_attachments() {
    let registry = makima_commands::CommandRegistry::new();
    let producer = registry.create_producer(makima_commands::ProducerPrecedence::Application);
    register_commands(&producer, &[custom_command("Review $ARGUMENTS")]).unwrap();
    let target = target(&registry);
    let attachments = Arc::from([makima_commands::CommandAttachment {
        media_type: Arc::from("text/markdown"),
        data: Arc::from("# Context"),
    }]);

    let result = smol::block_on(registry.dispatch_input(
        &target,
        makima_commands::CommandContent {
            text: Arc::from("/project:review src/lib.rs"),
            attachments: Arc::clone(&attachments),
        },
    ));

    let makima_commands::InputDispatch::Dispatched(makima_commands::CommandOutcome::AgentTurn(
        turn,
    )) = result
    else {
        panic!("custom command did not produce an agent turn");
    };
    assert_eq!(turn.content.text.as_ref(), "Review src/lib.rs");
    assert_eq!(turn.content.attachments, attachments);
}

#[test]
fn cd_parses_bare_quoted_and_rejects_extra_arguments() {
    let registry = makima_commands::CommandRegistry::new();
    let _commands =
        StandardCommands::register(&registry, &[], StandardCompletions::default()).unwrap();
    let host = Arc::new(RecordingCommandHost::default());
    let target = registry.bind_target(TargetCapabilities::ALL, host.clone());

    for input in ["/cd", r#"/cd "release notes""#] {
        assert!(matches!(
            smol::block_on(registry.dispatch_input(&target, input.into())),
            makima_commands::InputDispatch::Dispatched(CommandOutcome::Completed)
        ));
    }
    assert!(matches!(
        smol::block_on(registry.dispatch_input(&target, "/cd one two".into())),
        makima_commands::InputDispatch::Dispatched(CommandOutcome::Failed(
            CommandError::TypedArguments { .. }
        ))
    ));

    let operations = host.0.lock_unpoisoned();
    assert_eq!(operations.len(), 2);
    assert_eq!(
        operations[0],
        BuiltinOperation::ChangeDirectory {
            path: makima_storage::paths::home().unwrap_or_default(),
        }
    );
    assert_eq!(
        operations[1],
        BuiltinOperation::ChangeDirectory {
            path: PathBuf::from("/project/release notes"),
        }
    );
}

#[test]
fn builtin_arguments_are_centrally_interpreted() {
    let registry = makima_commands::CommandRegistry::new();
    let _commands =
        StandardCommands::register(&registry, &[], StandardCompletions::default()).unwrap();
    let host = Arc::new(RecordingCommandHost::default());
    let target = registry.bind_target(TargetCapabilities::ALL, host.clone());

    for input in [
        "/model",
        "/model openai/gpt-5",
        r#"/model "openai/"'gpt-5'"#,
        "/theme",
        "/theme dark",
        r#"/theme "da"'rk'"#,
        "/btw explain this",
        "/fast",
        "/reload-context",
    ] {
        let result = smol::block_on(registry.dispatch_input(&target, input.into()));
        assert!(matches!(
            result,
            makima_commands::InputDispatch::Dispatched(CommandOutcome::Completed)
        ));
    }

    assert_eq!(
        *host.0.lock_unpoisoned(),
        vec![
            makima_commands::BuiltinOperation::OpenModelPicker,
            makima_commands::BuiltinOperation::SetModel {
                model: ModelId::new("openai", "gpt-5"),
            },
            makima_commands::BuiltinOperation::SetModel {
                model: ModelId::new("openai", "gpt-5"),
            },
            makima_commands::BuiltinOperation::OpenThemePicker,
            makima_commands::BuiltinOperation::SetTheme {
                name: Arc::from("dark"),
            },
            makima_commands::BuiltinOperation::SetTheme {
                name: Arc::from("dark"),
            },
            makima_commands::BuiltinOperation::QuickQuestion {
                question: Arc::from("explain this"),
                attachments: Arc::from([]),
            },
            makima_commands::BuiltinOperation::ToggleFast,
            makima_commands::BuiltinOperation::ReloadContext,
        ]
    );

    let portable_host = Arc::new(RecordingCommandHost::default());
    let portable = registry.bind_target(portable_capabilities(), portable_host.clone());
    assert!(matches!(
        smol::block_on(registry.dispatch_input(&portable, "/model".into())),
        makima_commands::InputDispatch::Dispatched(CommandOutcome::Failed(
            CommandError::Producer(message)
        )) if message.as_ref() == NONINTERACTIVE_MODEL_USAGE
    ));
    assert!(portable_host.0.lock_unpoisoned().is_empty());
}

const STRUCTURED_MODEL_SPEC: &str = "openai/gpt-5";

fn dispatch_model_input(input: &str) -> (makima_commands::InputDispatch, Vec<BuiltinOperation>) {
    let registry = makima_commands::CommandRegistry::new();
    let _commands =
        StandardCommands::register(&registry, &[], StandardCompletions::default()).unwrap();
    let host = Arc::new(RecordingCommandHost::default());
    let target = registry.bind_target(portable_capabilities(), host.clone());
    let dispatched = smol::block_on(registry.dispatch_input(&target, input.into()));
    let operations = host.0.lock().unwrap().clone();
    (dispatched, operations)
}

#[test_case(
    &format!("/model {STRUCTURED_MODEL_SPEC}{{thinking=high, fast=true}}"),
    ModelSelectionPatch {
        model: ModelId::parse(STRUCTURED_MODEL_SPEC).unwrap().into(),
        settings: ModelSettingsPatch {
            thinking: Some(ThinkingConfig::Effort(Effort::High)),
            fast: Some(true),
        },
    }
    ; "spec_with_brace_options"
)]
#[test_case(
    "/model fast=false",
    ModelSelectionPatch {
        settings: ModelSettingsPatch { fast: Some(false), ..Default::default() },
        ..Default::default()
    }
    ; "fast_only"
)]
#[test_case(
    "/model thinking=2048",
    ModelSelectionPatch {
        settings: ModelSettingsPatch {
            thinking: Some(ThinkingConfig::Budget(2048)),
            ..Default::default()
        },
        ..Default::default()
    }
    ; "thinking_budget_only"
)]
fn structured_model_routes_options(input: &str, expected: ModelSelectionPatch) {
    let (dispatched, operations) = dispatch_model_input(input);
    assert!(matches!(
        dispatched,
        makima_commands::InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    assert_eq!(operations, vec![BuiltinOperation::SelectModel(expected)]);
}

#[test_case("/model fast=true fast=false" ; "duplicate_fast")]
#[test_case("/model thinking=high thinking=off" ; "duplicate_thinking")]
#[test_case("/model wat=true" ; "unknown_option")]
#[test_case("/model fast=on" ; "invalid_fast")]
#[test_case("/model thinking=0" ; "zero_budget")]
#[test_case("/model thinking=toggle" ; "thinking_toggle")]
#[test_case("/model fast=toggle" ; "fast_toggle")]
#[test_case(r#"/model "" fast=false"# ; "empty_quoted_spec")]
#[test_case(r#"/model "openai/gpt-5" "openai/gpt-4""# ; "two_quoted_specs")]
#[test_case(r#"/model "openai/gpt-5" thinking="high" thinking=off"# ; "duplicate_after_quoted_spec")]
#[test_case("/model openai/gpt-5 openai/gpt-4" ; "two_specs")]
fn structured_model_rejects_invalid_input(input: &str) {
    let (dispatched, operations) = dispatch_model_input(input);
    assert!(matches!(
        dispatched,
        makima_commands::InputDispatch::Dispatched(CommandOutcome::Failed(_))
    ));
    assert!(operations.is_empty());
}

#[test]
fn portable_target_separates_compaction_from_session_replacement() {
    let registry = makima_commands::CommandRegistry::new();
    let _commands =
        StandardCommands::register(&registry, &[], StandardCompletions::default()).unwrap();
    let target = registry.bind_target(
        portable_capabilities(),
        Arc::new(RecordingCommandHost::default()),
    );
    let presented = registry.presented_commands(&target).unwrap();
    let names: Vec<_> = presented
        .iter()
        .map(|command| command.name.as_ref())
        .collect();

    assert!(names.contains(&makima_commands::COMPACT_COMMAND_NAME));
    assert!(!names.contains(&"/new"));
    assert!(!names.contains(&"/clear"));
    assert!(!names.contains(&"/reload-context"));
    assert!(matches!(
        smol::block_on(registry.dispatch_input(&target, "/compact".into())),
        makima_commands::InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    for input in ["/new", "/clear", "/reload-context"] {
        assert!(matches!(
            smol::block_on(registry.dispatch_input(&target, input.into())),
            makima_commands::InputDispatch::Dispatched(CommandOutcome::Failed(
                CommandError::UnknownCommand(name)
            )) if name.as_ref() == input
        ));
    }
    let host = Arc::new(RecordingCommandHost::default());
    let session = registry.bind_target(session_capabilities(), host.clone());
    assert!(registry.resolve_for(&session, "/reload-context").is_ok());
    assert!(matches!(
        smol::block_on(registry.dispatch_input(&session, "/reload-context".into())),
        makima_commands::InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    assert_eq!(
        *host.0.lock().unwrap(),
        vec![BuiltinOperation::ReloadContext]
    );
}

#[test]
fn session_host_dispatches_portable_state_operations() {
    let (coordinator, handle) = test_coordinator(FAST_MODEL, &[FAST_MODEL, OFFLINE_MODEL]);
    let host = SessionCommandHost::new(
        handle.control_tx.clone(),
        coordinator.clone(),
        Arc::default(),
    );
    let request = |operation| HostRequest::Builtin(operation);
    assert!(matches!(
        smol::block_on(host.request(request(makima_commands::BuiltinOperation::ToggleYolo))),
        Ok(HostResponse::Completed)
    ));
    assert_eq!(
        option_value(&coordinator, crate::session::options::YOLO_OPTION_ID),
        crate::session::options::ENABLED_VALUE.into()
    );
    let fast = smol::block_on(host.request(request(makima_commands::BuiltinOperation::ToggleFast)));
    assert!(
        matches!(fast, Ok(HostResponse::Completed)),
        "{:?}",
        fast.err()
    );
    assert_eq!(
        option_value(&coordinator, crate::session::options::FAST_OPTION_ID),
        crate::session::options::ENABLED_VALUE.into()
    );
    assert!(matches!(
        smol::block_on(host.request(request(makima_commands::BuiltinOperation::ToggleWorkflow))),
        Ok(HostResponse::Completed)
    ));
    assert_eq!(
        option_value(&coordinator, crate::session::options::WORKFLOW_OPTION_ID),
        crate::session::options::ENABLED_VALUE.into()
    );

    let quick = smol::block_on(host.request(HostRequest::Builtin(
        makima_commands::BuiltinOperation::QuickQuestion {
            question: Arc::from("explain this"),
            attachments: Arc::from([]),
        },
    )));
    assert!(matches!(
        quick,
        Ok(HostResponse::IsolatedTurn(makima_commands::IsolatedTurn { content }))
            if content.text.as_ref() == "explain this"
    ));

    assert!(matches!(
        smol::block_on(host.request(request(makima_commands::BuiltinOperation::Compact(Some(
            "keep failing tests".into()
        ))))),
        Ok(HostResponse::ManualCompaction(Some(ref s))) if s == "keep failing tests"
    ));

    let target_dir = TempDir::new().unwrap();
    let target = target_dir.path().canonicalize().unwrap();
    let directory = smol::block_on(host.request(request(
        makima_commands::BuiltinOperation::ChangeDirectory {
            path: target.clone(),
        },
    )));
    assert!(matches!(
        directory,
        Ok(HostResponse::FrontendFeedback(
            makima_commands::FrontendFeedback::WorkingDirectory(path)
        )) if path == target
    ));
    assert_eq!(coordinator.read().cwd().unwrap(), target);
    let elsewhere = TempDir::new().unwrap();
    let elsewhere = smol::block_on(coordinator.change_directory(elsewhere.path().into())).unwrap();
    assert!(matches!(
        smol::block_on(host.request(HostRequest::Context(HostContextRequest::WorkingDirectory))),
        Ok(HostResponse::Context(HostContextResponse::WorkingDirectory(path))) if path == elsewhere
    ));

    let model = ModelId::parse(OFFLINE_MODEL).unwrap();
    let result = smol::block_on(host.request(HostRequest::Builtin(
        makima_commands::BuiltinOperation::SetModel {
            model: model.clone(),
        },
    )));
    assert!(matches!(result, Ok(HostResponse::Completed)));
    assert_eq!(
        option_value(&coordinator, crate::session::options::MODEL_OPTION_ID),
        model.to_string().into()
    );
    let registry = CommandRegistry::new();
    let _commands =
        StandardCommands::register(&registry, &[], StandardCompletions::default()).unwrap();
    let target = registry.bind_target(session_capabilities(), Arc::new(host));
    let reloaded = smol::block_on(registry.dispatch_input(&target, "/reload-context".into()));
    assert!(
        matches!(
            reloaded,
            makima_commands::InputDispatch::Dispatched(CommandOutcome::Completed)
        ),
        "{reloaded:?}"
    );
    let root = smol::block_on(handle.initialized_root()).unwrap();
    assert!(
        crate::context::root_context(&root.state_access())
            .unwrap()
            .is_some()
    );
    smol::block_on(handle.task.cancel());
    smol::block_on(coordinator.close()).unwrap();
}

fn option_value(coordinator: &SessionCoordinatorHandle, id: &str) -> Arc<str> {
    coordinator
        .read()
        .options()
        .options
        .iter()
        .find(|option| option.definition.id.as_ref() == id)
        .map(|option| Arc::clone(&option.current_value))
        .expect("test coordinator should define the requested option")
}

const FAST_MODEL: &str = "anthropic/claude-opus-4-8";
const OFFLINE_MODEL: &str = "openai/gpt-5";

#[test]
fn portable_fast_rejects_ineligible_model_before_host_operation() {
    let registry = makima_commands::CommandRegistry::new();
    let _commands =
        StandardCommands::register(&registry, &[], StandardCompletions::default()).unwrap();
    let (coordinator, handle) = test_coordinator(OFFLINE_MODEL, &[OFFLINE_MODEL]);
    let host = Arc::new(SessionCommandHost::new(
        handle.control_tx.clone(),
        coordinator.clone(),
        Arc::default(),
    ));
    let target = registry.bind_target(portable_capabilities(), host);

    let result = smol::block_on(registry.dispatch_input(&target, "/fast".into()));

    assert!(matches!(
        result,
        makima_commands::InputDispatch::Dispatched(CommandOutcome::Failed(
            CommandError::Producer(message)
        )) if message.as_ref() == FAST_UNSUPPORTED
    ));
    assert_eq!(
        option_value(&coordinator, crate::session::options::FAST_OPTION_ID),
        crate::session::options::DISABLED_VALUE.into()
    );
    smol::block_on(handle.task.cancel());
    smol::block_on(coordinator.close()).unwrap();
}

#[test]
fn local_builtin_rejects_attachments() {
    let registry = makima_commands::CommandRegistry::new();
    let commands =
        StandardCommands::register(&registry, &[], StandardCompletions::default()).unwrap();
    let target = registry.bind_target(portable_capabilities(), Arc::new(FakeCommandHost));
    let content = makima_commands::CommandContent {
        text: Arc::from("/compact"),
        attachments: Arc::from([makima_commands::CommandAttachment {
            media_type: Arc::from("image/png"),
            data: Arc::from("AAAA"),
        }]),
    };

    let result = smol::block_on(registry.dispatch_input(&target, content));

    assert!(matches!(
        result,
        makima_commands::InputDispatch::Dispatched(CommandOutcome::Failed(
            CommandError::Producer(message)
        )) if message.as_ref() == LOCAL_COMMAND_ATTACHMENTS
    ));
    drop(commands);
}

#[test]
fn standard_commands_register_only_once() {
    let registry = makima_commands::CommandRegistry::new();
    let first = StandardCommands::register(&registry, &[], StandardCompletions::default()).unwrap();
    let second = StandardCommands::register(&registry, &[], StandardCompletions::default());
    assert!(matches!(
        second,
        Err(CommandError::Producer(message)) if message.as_ref() == STANDARD_COMMANDS_ALREADY_REGISTERED
    ));
    drop(first);
    assert!(
        registry
            .presented_commands(&target(&registry))
            .unwrap()
            .is_empty()
    );
    let third = StandardCommands::register(&registry, &[], StandardCompletions::default());
    assert!(third.is_ok());
}

#[test]
fn parse_command_empty_body_returns_none() {
    let path = PathBuf::from("/fake/empty.md");
    assert!(parse_command("---\nname: empty\n---\n   \n", &path, CommandScope::User).is_none());
}

#[test_case(CommandScope::Project, "/project:review" ; "project_scope")]
#[test_case(CommandScope::User, "/user:review" ; "user_scope")]
fn display_name_prefix(scope: CommandScope, expected: &str) {
    let cmd = CustomCommand {
        name: "review".into(),
        description: String::new(),
        content: "body".into(),
        scope,
        accepts_args: false,
        argument_hint: None,
    };
    assert_eq!(cmd.display_name(), expected);
}

#[test]
fn discover_project_overrides_global() {
    let project = TempDir::new().unwrap();
    let cmd_dir = project.path().join(PROJECT_DIR).join(COMMANDS_DIR);
    fs::create_dir_all(&cmd_dir).unwrap();
    fs::write(
        cmd_dir.join("overlap.md"),
        "---\ndescription: Project version\n---\nProject content",
    )
    .unwrap();

    let global = TempDir::new().unwrap();
    let global_cmd_dir = global.path().join(COMMANDS_DIR);
    fs::create_dir_all(&global_cmd_dir).unwrap();
    fs::write(
        global_cmd_dir.join("overlap.md"),
        "---\ndescription: Global version\n---\nGlobal content",
    )
    .unwrap();

    let commands = discover_commands_inner(project.path(), None, Some(global.path()), false);
    let overlap: Vec<_> = commands.iter().filter(|c| c.name == "overlap").collect();
    assert_eq!(overlap.len(), 1);
    assert_eq!(overlap[0].description, "Project version");
    assert_eq!(overlap[0].scope, CommandScope::Project);
}

#[test_case(false ; "both_sources")]
#[test_case(true ; "no_project_skips_makima")]
fn discover_supports_both_dir_sources(ignore_project: bool) {
    let dir = TempDir::new().unwrap();

    for (cmd_dir, filename) in [
        (Path::new(PROJECT_DIR).join(COMMANDS_DIR), "a-cmd.md"),
        (Path::new(CLAUDE_COMMANDS_DIR).to_path_buf(), "b-cmd.md"),
    ] {
        let path = dir.path().join(cmd_dir);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join(filename), "Content").unwrap();
    }

    let commands = discover_commands_inner(dir.path(), None, None, ignore_project);
    let names: Vec<_> = commands.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names.contains(&"a-cmd"), !ignore_project);
    assert!(names.contains(&"b-cmd"));
}

#[test]
fn discover_ignores_non_md_files() {
    let dir = TempDir::new().unwrap();
    let cmd_dir = dir.path().join(PROJECT_DIR).join(COMMANDS_DIR);
    fs::create_dir_all(&cmd_dir).unwrap();
    fs::write(cmd_dir.join("valid.md"), "Content").unwrap();
    fs::write(cmd_dir.join("invalid.txt"), "Content").unwrap();

    let commands = discover_commands_inner(dir.path(), None, None, false);
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].name, "valid");
}

#[test_case(
    "---\n: invalid: yaml: [[\n---\nBody",
    None, "Body"
    ; "invalid_yaml_falls_back"
)]
#[test_case(
    "---\nname: oops\nThis never closes",
    None, "---\nname: oops\nThis never closes"
    ; "no_closing_delimiter"
)]
#[test_case(
    "  \n---\nname: trimmed\n---\nBody",
    Some("trimmed"), "Body"
    ; "leading_whitespace"
)]
fn parse_frontmatter_edge_cases(input: &str, expected_name: Option<&str>, expected_body: &str) {
    let (fm, body) = parse_frontmatter(input, Path::new("cmd.md"));
    assert_eq!(fm.name.as_deref(), expected_name);
    assert_eq!(body, expected_body);
}

#[test]
fn find_project_ancestor_dirs_stops_at_git() {
    let tmp = TempDir::new().unwrap();
    let deep = tmp.path().join("a/b/c");
    fs::create_dir_all(&deep).unwrap();
    fs::create_dir_all(tmp.path().join("a/.git")).unwrap();

    let dirs: Vec<_> = find_project_ancestor_dirs(&deep).collect();
    let dir_strs: Vec<_> = dirs
        .iter()
        .map(|d| d.to_string_lossy().into_owned())
        .collect();

    assert!(dir_strs.contains(&deep.to_string_lossy().into_owned()));
    assert!(dir_strs.contains(&tmp.path().join("a/b").to_string_lossy().into_owned()));
    assert!(dir_strs.contains(&tmp.path().join("a").to_string_lossy().into_owned()));
    assert!(
        !dir_strs.contains(&tmp.path().to_string_lossy().into_owned()),
        "should not traverse past .git"
    );
}

#[test_case("big-5-long", Ok("p/big-5-long") ; "a_whole_unlisted_id_beats_a_longer_one")]
#[test_case("5-5-long", Ok("p/big-5-5-long") ; "part_of_an_unlisted_id")]
#[test_case("5-5", Ok("p/big-5-5") ; "a_listed_model_comes_first")]
#[test_case("same-long", Err("ambiguous model: same-long") ; "one_unlisted_id_of_two_providers")]
#[test_case("other", Err("no model matches: other") ; "neither")]
fn an_unlisted_id_still_names_its_model(argument: &str, expected: Result<&str, &str>) {
    let ids = |specs: &[&str]| -> Vec<ModelId> {
        specs
            .iter()
            .map(|spec| ModelId::parse(spec).unwrap())
            .collect()
    };
    let listed = ids(&["p/big-5", "p/big-5-5", "q/big-5"]);
    let unlisted = ids(&[
        "p/big-5-long",
        "p/big-5-5-long",
        "p/same-long",
        "q/same-long",
    ]);
    let resolved = resolve_model(argument, &listed, &unlisted, &[])
        .map(|model| model.to_string())
        .map_err(|error| error.to_string());
    match (resolved, expected) {
        (Ok(model), Ok(expected)) => assert_eq!(model, expected),
        (Err(error), Err(expected)) => assert!(error.contains(expected), "{error}"),
        (resolved, _) => panic!("{argument}: {resolved:?}"),
    }
}
