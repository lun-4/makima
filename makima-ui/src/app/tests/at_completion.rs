use super::*;
use test_case::test_case;

#[test]
fn typing_at_opens_popup() {
    let (_tmp, mut app, _backend) = completion_app();
    app.update(Msg::Key(key(KeyCode::Char('@'))));
    assert!(app.file_completion.is_active());
    assert_eq!(app.input_box.buffer.value(), "@");
}

#[test]
fn at_completion_works_while_streaming() {
    let (_tmp, mut app, backend) = streaming_completion_app();
    seed_skill(&backend, "review");
    for c in "@skill:rev".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    assert!(app.file_completion.is_active());
    assert!(
        rendered_rows(&mut app, 80, 24)
            .iter()
            .any(|row| row.contains("skill:review"))
    );
    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "@skill:review");
}

const TEXT_WITH_SKILL: &str = "@skill:review now";
const SKILL_LABEL: &str = "skill:review";

/// A reference that comes with the text at once is checked too, not only one that is typed.
#[test_case(|app| { app.update(Msg::Paste(TEXT_WITH_SKILL.into())); } ; "paste")]
#[test_case(|app| {
    app.input_box.record_and_discard(TEXT_WITH_SKILL.into());
    app.update(Msg::Key(key(KeyCode::Up)));
} ; "history")]
fn a_reference_that_came_at_once_is_known(put: fn(&mut App)) {
    let (_tmp, mut app, backend) = completion_app();
    seed_skill(&backend, "review");
    put(&mut app);
    assert_eq!(app.input_box.buffer.value(), TEXT_WITH_SKILL);
    assert!(!app.file_completion.is_active());
    wait_for_label(&mut app);
}

/// An answer for the mode that was is no answer, so the labels are asked for again.
#[test]
fn labels_asked_before_a_mode_change_are_asked_again() {
    let (_tmp, mut app, backend) = completion_app();
    bind_root(&mut app, parked_root());
    app.update(Msg::Paste(TEXT_WITH_SKILL.into()));
    wait_for(
        || {
            app.hear_lines();
            app.asked_at_ref_labels
                .as_ref()
                .is_some_and(|(_, answer)| !answer.is_empty())
        },
        "the worker never answered",
    );
    set_root_mode(&mut app, Mode::from_key("plan"));
    seed_skill(&backend, "review");
    wait_for_label(&mut app);
}

fn wait_for_label(app: &mut App) {
    wait_for(
        || {
            app.hear_lines();
            let _ = app.poll_at_ref_labels();
            app.input_box
                .at_ref_labels
                .iter()
                .any(|label| label == SKILL_LABEL)
        },
        "the labels of the references never came",
    );
}

#[test]
fn no_token_no_popup() {
    let (_tmp, mut app, _backend) = completion_app();
    app.update(Msg::Key(key(KeyCode::Char('h'))));
    app.update(Msg::Key(key(KeyCode::Char('i'))));
    assert!(!app.file_completion.is_active());
}

#[test]
fn esc_closes_leaves_text() {
    let (_tmp, mut app, _backend) = completion_app();
    app.update(Msg::Key(key(KeyCode::Char('@'))));
    assert!(app.file_completion.is_active());
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(!app.file_completion.is_active());
    assert_eq!(app.input_box.buffer.value(), "@");
}

#[test]
fn enter_inserts_skill() {
    let (_tmp, mut app, backend) = completion_app();
    seed_skill(&backend, "review");
    for c in "@skill:rev".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "@skill:review");
    assert!(!app.file_completion.is_active());
}

#[test]
fn undo_takes_back_an_accepted_completion() {
    const TYPED: &str = "@skill:rev";
    let (_tmp, mut app, backend) = completion_app();
    seed_skill(&backend, "review");
    for c in TYPED.chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    app.press_enter();
    assert_ne!(app.input_box.buffer.value(), TYPED);

    app.update(Msg::Key(kb::UNDO.to_key_event()));

    assert_eq!(app.input_box.buffer.value(), TYPED);
    assert!(app.file_completion.is_active());

    app.update(Msg::Key(kb::UNDO.to_key_event()));

    assert!(app.input_box.is_empty());
    assert!(!app.file_completion.is_active());
}

#[test]
fn ctrl_c_closes_the_popup_and_undo_opens_it_again() {
    const TYPED: &str = "@skill:rev";
    let (_tmp, mut app, _backend) = completion_app();
    for c in TYPED.chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    assert!(app.file_completion.is_active());

    app.update(Msg::Key(kb::QUIT.to_key_event()));

    assert!(app.input_box.is_empty());
    assert!(!app.file_completion.is_active());

    app.update(Msg::Key(kb::UNDO.to_key_event()));

    assert_eq!(app.input_box.buffer.value(), TYPED);
    assert!(app.file_completion.is_active());
}

#[test_case(KeyModifiers::ALT ; "alt_left")]
#[test_case(KeyModifiers::CONTROL ; "ctrl_left")]
fn word_motion_left_with_completion_open_reaches_input(mods: KeyModifiers) {
    let (_tmp, mut app, backend) = completion_app();
    seed_skill(&backend, "review");
    for c in "@skill:rev".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    app.update(Msg::Key(KeyEvent::new(KeyCode::Left, mods)));
    assert_eq!(app.input_box.buffer.x(), 0);
}

#[test]
fn at_completion_insertion_synchronizes_argument_completion() {
    let (_tmp, mut app, _backend) = completion_app();
    let producer = app
        .fixture
        .command_runtime
        .registry
        .create_producer(makima_commands::ProducerPrecedence::Plugin);
    producer
        .replace(vec![makima_commands::Registration {
            spec: makima_commands::CommandSpec {
                name: Arc::from("/deploy"),
                aliases: Arc::from([]),
                arguments: makima_commands::CommandArguments::Positional(Arc::from([
                    makima_commands::PositionalArgument::optional(
                        "arg",
                        makima_commands::ArgumentKind::String,
                    )
                    .with_completion(makima_commands::CompletionPolicy::Replace),
                ])),
                docs: makima_commands::CommandDocs {
                    summary: Arc::from("Deploy"),
                    argument_hint: None,
                },
                required_capabilities: makima_commands::TargetCapabilities::default(),
            },
            behavior: makima_lua::LuaPort::disconnected_for_test()
                .command_behavior_for_test("deploy", "/deploy"),
            argument_completions: vec![Some(Arc::new(TestLuaCompletion {
                handle: makima_lua::LuaPort::disconnected_for_test(),
                plugin: Arc::from("deploy"),
            })
                as Arc<dyn makima_commands::CommandCompletion>)],
        }])
        .unwrap();
    let typed = "/deploy @rev";
    app.input_box.edit_input(typed, typed.len());
    let _ = app.command_palette.sync(typed);
    settle_command_palette(&mut app);
    let value = app.input_box.buffer.value();
    app.sync_command_arguments(&value, app.input_box.buffer.cursor_byte_offset());
    let cwd = app.saved().cwd().to_owned();
    app.file_completion.open(&cwd, Vec::new(), "rev", (8, 12));
    let generation = app.command_palette.argument_generation();

    app.insert_completion(CompletionItem {
        label: "skill:review".into(),
        kind: "skill".into(),
        insertion: "@skill:review".into(),
        description: None,
    });

    assert_eq!(app.input_box.buffer.value(), "/deploy @skill:review");
    assert!(app.command_palette.argument_generation() > generation);
}

#[test]
fn at_completion_layout_ignores_autocomplete_height() {
    let (_tmp, mut app, backend) = completion_app();
    backend.register_source(
        "skill",
        (0..8)
            .map(|i| makima_lua::ItemSpec {
                label: format!("skill:item-{i}"),
                kind: "skill".into(),
                insertion: format!("@skill:item-{i}"),
                description: None,
            })
            .collect(),
    );
    for c in "@skill:".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);

    app.ui_config.autocomplete_height = 0.2;
    let low_fraction = rendered_rows(&mut app, 80, 24);
    app.ui_config.autocomplete_height = 0.9;
    let high_fraction = rendered_rows(&mut app, 80, 24);

    assert_eq!(low_fraction, high_fraction);
}

#[test]
fn skills_complete_without_prefix() {
    let (_tmp, mut app, backend) = completion_app();
    seed_skill(&backend, "review");
    for c in "@rev".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "@skill:review");
}

#[test]
fn enter_inserts_file_verbatim() {
    let (tmp, mut app, _backend) = completion_app();
    write_completion_fixture(tmp.path(), "docs/read me.md", "content");
    for c in "@read".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "@\"docs/read me.md\"");
}

#[test]
fn space_closes_unquoted_completion_but_not_quoted_completion() {
    let (_tmp, mut app, _backend) = completion_app();
    for character in "@partial ".chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    assert!(!app.file_completion.is_active());

    app.input_box.set_input(String::new());
    for character in "@\"partial path".chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    assert!(app.file_completion.is_active());
}

#[test]
fn parent_path_completion_advances_then_finishes() {
    let (_tmp, mut app, _backend) = completion_app();
    let parent = tempfile::tempdir().unwrap();
    let project = parent.path().join("project");
    let sibling = parent.path().join("sibling");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir_all(&sibling).unwrap();
    std::fs::write(sibling.join("outside.txt"), b"outside").unwrap();
    set_completion_cwd(&mut app, &project);

    for character in "@../sib".chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    converge_completion(&mut app);
    app.press_enter();
    assert!(app.file_completion.is_active());
    assert_eq!(
        app.input_box.buffer.value(),
        format!("@../sibling{}", DIRECTORY_SUFFIX)
    );

    for character in "out".chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    converge_completion(&mut app);
    app.press_enter();
    assert_eq!(
        app.input_box.buffer.value(),
        format!("@../sibling{}outside.txt", DIRECTORY_SUFFIX)
    );
    assert!(!app.file_completion.is_active());
}

#[test]
fn absolute_path_completion_finds_external_file() {
    let (_tmp, mut app, _backend) = completion_app();
    let external = tempfile::tempdir().unwrap();
    let file = external.path().join("external-note.txt");
    std::fs::write(&file, b"external").unwrap();
    let query = format!(
        "@{}{}external",
        external.path().display(),
        std::path::MAIN_SEPARATOR
    );

    for character in query.chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    converge_completion(&mut app);
    app.press_enter();

    assert_eq!(app.input_box.buffer.value(), format!("@{}", file.display()));
    assert!(!app.file_completion.is_active());
}

#[test]
fn quoted_explicit_path_advances_then_closes_on_file() {
    let (_tmp, mut app, _backend) = completion_app();
    let parent = tempfile::tempdir().unwrap();
    let project = parent.path().join("project");
    let directory = parent.path().join("release notes");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("final report!.md"), b"report").unwrap();
    set_completion_cwd(&mut app, &project);

    for character in "@\"../release".chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    converge_completion(&mut app);
    app.press_enter();
    assert_eq!(
        app.input_box.buffer.value(),
        format!("@\"../release notes{}", DIRECTORY_SUFFIX)
    );
    assert!(app.file_completion.is_active());

    for character in "final".chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    converge_completion(&mut app);
    app.update(Msg::Key(key(KeyCode::Tab)));
    assert_eq!(
        app.input_box.buffer.value(),
        format!("@\"../release notes{}final report!.md\"", DIRECTORY_SUFFIX)
    );
    assert!(!app.file_completion.is_active());
}

#[test]
fn popup_closes_when_token_removed() {
    let (_tmp, mut app, _backend) = completion_app();
    app.update(Msg::Key(key(KeyCode::Char('@'))));
    app.update(Msg::Key(key(KeyCode::Char('x'))));
    assert!(app.file_completion.is_active());
    // Backspace the `x`, then the `@`: the token is gone and the popup closes.
    app.update(Msg::Key(key(KeyCode::Backspace)));
    assert_eq!(app.input_box.buffer.value(), "@");
    assert!(app.file_completion.is_active());
    app.update(Msg::Key(key(KeyCode::Backspace)));
    assert_eq!(app.input_box.buffer.value(), "");
    assert!(!app.file_completion.is_active());
}

#[test]
fn cd_completion_filters_directories_and_accepts_before_execution() {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir(tmp.path().join("alpha")).unwrap();
    std::fs::write(tmp.path().join("alpha.txt"), b"file").unwrap();

    for character in "/cd al".chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    converge_completion(&mut app);
    let items = app.command_palette.argument_match_items();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].label, format!("alpha{}", DIRECTORY_SUFFIX));

    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "/cd alpha/");
    assert!(!app.command_palette.is_active());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());

    app.press_enter();
    assert!(app.input_box.buffer.value().is_empty());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test_case("release notes", "release" ; "spaces")]
#[test_case("日本語 @release notes", "\"日本語 @rel" ; "unicode_spaces_and_at")]
fn cd_completion_keeps_paths_raw(directory: &str, query: &str) {
    let (tmp, mut app, backend) = completion_app();
    seed_skill(&backend, "release");
    let path = tmp.path().join(directory);
    std::fs::create_dir(&path).unwrap();

    app.update(Msg::Paste(format!("/cd {query}")));
    converge_completion(&mut app);
    app.press_enter();
    let expected = if directory.chars().any(char::is_whitespace) {
        format!("/cd \"{directory}/\"")
    } else {
        format!("/cd {directory}/")
    };
    assert_eq!(app.input_box.buffer.value(), expected);
    assert!(!app.command_palette.is_active());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());

    app.press_enter();
    assert!(app.input_box.buffer.value().is_empty());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test]
fn quoted_directory_descent_keeps_cursor_inside_quotes() {
    let (tmp, mut app, _backend) = completion_app();
    let parent = tmp.path().join("release notes");
    let child = parent.join("draft copy");
    std::fs::create_dir_all(&child).unwrap();

    app.update(Msg::Paste("/cd release".into()));
    converge_completion(&mut app);
    app.update(Msg::Key(key(KeyCode::Tab)));

    let descended = format!("/cd \"release notes{}\"", DIRECTORY_SUFFIX);
    assert_eq!(app.input_box.buffer.value(), descended);
    assert_eq!(
        app.input_box.buffer.cursor_byte_offset(),
        descended.len() - 1
    );

    app.update(Msg::Paste("draft copy".into()));
    assert_eq!(
        app.input_box.buffer.value(),
        format!("/cd \"release notes{}draft copy\"", DIRECTORY_SUFFIX)
    );
    converge_completion(&mut app);
    app.press_enter();
    app.press_enter();

    assert!(app.input_box.buffer.value().is_empty());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test_case(KeyCode::Right, 1 ; "right")]
#[test_case(KeyCode::Down, 2 ; "down")]
#[test_case(KeyCode::Left, 0 ; "left")]
#[test_case(KeyCode::Up, 0 ; "up")]
fn completion_grid_arrows_match_for_typed_paths_and_at(
    key_code: KeyCode,
    expected_selection: usize,
) {
    let mut selections = Vec::new();
    for input in ["/cd ", "@"] {
        let (tmp, mut app, _backend) = completion_app();
        for index in 0..7 {
            std::fs::create_dir(tmp.path().join(format!("entry-{index}"))).unwrap();
        }
        app.update(Msg::Paste(input.into()));
        converge_completion(&mut app);
        let deadline = Instant::now() + WALK_TIMEOUT;
        loop {
            let _ = app.file_completion.tick();
            let _ = app.command_palette.poll_arguments();
            let count = if input.starts_with("/cd") {
                app.command_palette.argument_match_items().len()
            } else {
                app.file_completion.match_items().len()
            };
            if count >= 7 {
                break;
            }
            assert!(Instant::now() < deadline, "completion rows did not settle");
            std::thread::yield_now();
        }
        let before = (
            app.input_box.buffer.value(),
            app.input_box.buffer.cursor_byte_offset(),
        );
        let _ = rendered(&mut app);
        app.update(Msg::Key(key(key_code)));
        selections.push(if input.starts_with("/cd") {
            app.command_palette.argument_selected_for_test()
        } else {
            app.file_completion.selected_for_test()
        });
        assert_eq!(
            (
                app.input_box.buffer.value(),
                app.input_box.buffer.cursor_byte_offset()
            ),
            before,
            "{key_code:?} must not move the prompt cursor"
        );
    }
    assert_eq!(selections, vec![expected_selection; 2]);
}

#[test]
fn cd_completion_tab_descends_and_renders_instead_of_slash_rows() {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir_all(tmp.path().join("alpha/bravo/charlie")).unwrap();
    std::fs::write(tmp.path().join("alpha.txt"), b"file").unwrap();
    for character in "/cd al".chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    converge_completion(&mut app);
    let screen = rendered(&mut app);
    assert!(screen.contains("alpha/"));
    assert!(!screen.contains("alpha.txt"));
    assert_eq!(screen.matches("/cd").count(), 1);

    for (input, child) in [("/cd alpha/", "bravo/"), ("/cd alpha/bravo/", "charlie/")] {
        app.update(Msg::Key(key(KeyCode::Tab)));
        assert_eq!(app.input_box.buffer.value(), input);
        assert!(app.command_palette.is_active());
        assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
        converge_completion(&mut app);
        let screen = rendered(&mut app);
        assert!(screen.contains(child));
        assert_eq!(screen.matches("/cd").count(), 1);
    }
    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "/cd alpha/bravo/charlie/");
    assert!(!app.command_palette.is_active());
    app.press_enter();
    assert!(app.input_box.buffer.value().is_empty());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test]
fn cd_completion_escape_preserves_partial_for_execution() {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir_all(tmp.path().join("alpha/child")).unwrap();
    app.update(Msg::Paste("/cd ./alpha".into()));
    converge_completion(&mut app);
    app.update(Msg::Key(key(KeyCode::Esc)));
    assert!(!app.command_palette.is_active());
    assert_eq!(app.input_box.buffer.value(), "/cd ./alpha");
    let _ = app.tick();
    assert!(!app.command_palette.is_active());
    app.press_enter();
    assert!(app.input_box.buffer.value().is_empty());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test_case(KeyCode::Esc, "/cd ./alpha"; "dismissed")]
#[test_case(KeyCode::Enter, "/cd ./alpha/"; "accepted")]
fn cd_completion_closed_popup_preserves_argument_ownership(close: KeyCode, expected: &str) {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir(tmp.path().join("alpha")).unwrap();
    app.update(Msg::Paste("/cd ./alpha".into()));
    converge_completion(&mut app);
    app.update(Msg::Key(key(close)));
    assert!(!app.command_palette.is_active());
    assert_eq!(rendered(&mut app).matches("/cd").count(), 1);
    let mode = app.root_mode().clone();
    app.update(Msg::Key(key(KeyCode::Tab)));
    assert_eq!(app.input_box.buffer.value(), expected);
    if close == KeyCode::Esc {
        assert_eq!(app.root_mode(), mode);
    }
    assert!(!app.command_palette.is_active());
    assert_eq!(rendered(&mut app).matches("/cd").count(), 1);
    app.press_enter();
    assert!(app.input_box.buffer.value().is_empty());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test_case("./missing" ; "no_match")]
#[test_case("./empty/" ; "empty_directory")]
fn cd_completion_no_match_tab_preserves_input_enter_submits(query: &str) {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir(tmp.path().join("empty")).unwrap();
    let input = format!("/cd {query}");
    app.update(Msg::Paste(input.clone()));
    settle_command_palette(&mut app);
    assert!(app.command_palette.is_active());
    assert!(!app.command_palette.has_argument_selectable());
    let mode = app.root_mode().clone();
    app.update(Msg::Key(key(KeyCode::Tab)));
    assert_eq!(app.input_box.buffer.value(), input);
    assert_eq!(app.root_mode(), mode);
    assert!(app.command_palette.is_active());
    app.press_enter();
    assert!(app.input_box.buffer.value().is_empty());
    assert!(!app.command_palette.is_active());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test_case(false ; "command_name_tab")]
#[test_case(true ; "paste")]
fn cd_completion_opens_after_command_name_tab_or_paste(paste: bool) {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir(tmp.path().join("alpha")).unwrap();
    if paste {
        app.update(Msg::Paste("/cd ".into()));
    } else {
        for character in "/cd".chars() {
            app.update(Msg::Key(key(KeyCode::Char(character))));
        }
        assert!(!app.file_completion.is_active());
        app.update(Msg::Key(key(KeyCode::Tab)));
    }
    assert_eq!(app.input_box.buffer.value(), "/cd ");
    assert!(app.command_palette.is_active());
    assert!(app.command_palette.has_argument_selectable() || app.command_palette.is_active());
    converge_completion(&mut app);
    app.update(Msg::Key(key(KeyCode::Tab)));
    assert_eq!(app.input_box.buffer.value(), "/cd alpha/");
}

#[test]
fn cd_slash_completion_uses_child_cwd_before_argument_dispatch() {
    let (root, mut app, _backend) = completion_app();
    let child = TempDir::new().unwrap();
    std::fs::create_dir(root.path().join("alpha-root")).unwrap();
    std::fs::create_dir(child.path().join("alpha-child")).unwrap();
    let (target, _) = spawn_input_child(&mut app, TASK_ID, "research");
    let actor = target.actor().unwrap();
    let update = actor.reserve_prepared_operation(None).unwrap();
    smol::block_on(update.commit_when_ready(Some(
        makima_agent::actor::ConfigChange::WorkingDirectory(child.path().to_path_buf()),
    )))
    .unwrap();
    app.active_chat = 1;
    bind_actor_target(&app, target);
    app.sync_focused_queue();
    for character in "/cd ./al".chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    converge_completion(&mut app);
    let labels: Vec<_> = app
        .command_palette
        .argument_match_items()
        .iter()
        .map(|item| item.label.to_string())
        .collect();
    assert_eq!(labels, ["./alpha-child/"]);
    app.update(Msg::Key(key(KeyCode::Tab)));
    assert_eq!(app.input_box.buffer.value(), "/cd ./alpha-child/");
    assert_eq!(app.saved().cwd(), root.path().to_string_lossy());
}

#[test]
fn cd_completion_does_not_hijack_plugin_override() {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir(tmp.path().join("alpha")).unwrap();
    let (handle, probe) = makima_lua::test_support::probed_port();
    let _producer = register_test_lua_command(
        &app.fixture.command_runtime.registry,
        TestLuaCommand {
            handle,
            name: Arc::from("/cd"),
            plugin: Arc::from("test"),
            max_args: None,
            completion: false,
        },
    );
    app.update(Msg::Paste("/cd al".into()));
    settle_command_palette(&mut app);
    assert!(!app.file_completion.is_active());
    let actions = app.press_enter();
    assert!(actions.is_empty(), "{LUA_COMMAND_NOT_SENT}");
    assert!(probe.try_recv().is_some(), "{LUA_COMMAND_RAN}");
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test]
fn cd_completion_switches_back_to_reference_sources() {
    let (tmp, mut app, backend) = completion_app();
    std::fs::create_dir(tmp.path().join("alpha")).unwrap();
    seed_skill(&backend, "review");
    app.update(Msg::Paste("/cd ./al".into()));
    converge_completion(&mut app);
    app.input_box.set_input(String::new());
    app.update(Msg::Paste("@skill:rev".into()));
    assert!(app.file_completion.is_active());
    converge_completion(&mut app);
    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "@skill:review");
    assert!(!app.file_completion.is_active());
}

#[test_case(false ; "active")]
#[test_case(true ; "dismissed")]
fn cd_completion_cwd_change_refreshes_typed_popup(dismissed: bool) {
    let (tmp, mut app, _backend) = completion_app();
    let next = TempDir::new().unwrap();
    std::fs::create_dir(tmp.path().join("alpha")).unwrap();
    std::fs::create_dir(next.path().join("alpine")).unwrap();
    let input = "/cd ./al";
    app.update(Msg::Paste(input.into()));
    converge_completion(&mut app);
    assert_eq!(
        app.command_palette.argument_match_items()[0].label,
        "./alpha/"
    );
    if dismissed {
        app.update(Msg::Key(key(KeyCode::Esc)));
    }

    let next = next.path().canonicalize().unwrap();
    set_completion_cwd(&mut app, &next);
    if !dismissed {
        converge_completion(&mut app);
    }

    assert_eq!(app.saved().cwd(), next.to_string_lossy());
    assert_eq!(app.command_palette.is_active(), !dismissed);
    assert_eq!(app.input_box.buffer.value(), input);
    if !dismissed {
        assert_eq!(
            app.command_palette.argument_match_items()[0].label,
            "./alpine/"
        );
    }
}

#[test_case(false ; "active")]
#[test_case(true ; "dismissed")]
fn cd_completion_cwd_change_refreshes_reference_popup(dismissed: bool) {
    let (tmp, mut app, _backend) = completion_app();
    let next = TempDir::new().unwrap();
    std::fs::create_dir(tmp.path().join("alpha")).unwrap();
    std::fs::create_dir(next.path().join("alpine")).unwrap();
    let input = "@./al";
    app.update(Msg::Paste(input.into()));
    converge_completion(&mut app);
    assert_eq!(app.file_completion.match_items()[0].label, "./alpha/");
    if dismissed {
        app.update(Msg::Key(key(KeyCode::Esc)));
    }

    let next = next.path().canonicalize().unwrap();
    set_completion_cwd(&mut app, &next);

    assert_eq!(app.saved().cwd(), next.to_string_lossy());
    assert_eq!(app.file_completion.is_active(), !dismissed);
    assert_eq!(app.input_box.buffer.value(), input);
    if !dismissed {
        assert!(!app.file_completion.needs_reopen(app.saved().cwd()));
        assert_eq!(app.file_completion.match_items()[0].label, "./alpine/");
    }
    let _ = app.tick();
    assert_eq!(app.file_completion.is_active(), !dismissed);
}

#[test]
fn cd_completion_ctrl_a_enter_executes_original_partial() {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir(tmp.path().join("alpha")).unwrap();
    app.update(Msg::Paste("/cd ./al".into()));
    converge_completion(&mut app);
    app.update(Msg::Key(KeyEvent::new(
        KeyCode::Char('a'),
        KeyModifiers::CONTROL,
    )));
    assert_eq!(app.input_box.buffer.x(), 0);
    assert!(!app.file_completion.is_active());
    app.press_enter();
    assert!(app.input_box.buffer.value().is_empty());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test]
fn cd_completion_click_command_name_closes_popup_before_enter() {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir(tmp.path().join("alpha")).unwrap();
    app.update(Msg::Paste("/cd ./al".into()));
    converge_completion(&mut app);
    let rows = rendered_rows(&mut app, 80, 24);
    let area = app
        .screen
        .pointer
        .zones
        .find(SelectionZone::Input)
        .unwrap()
        .area;
    let row = area.y;
    let column = rows[usize::from(row)]
        .chars()
        .collect::<Vec<_>>()
        .windows("/cd".len())
        .position(|window| window == ['/', 'c', 'd'])
        .unwrap() as u16;
    for kind in [
        MouseEventKind::Down(MouseButton::Left),
        MouseEventKind::Up(MouseButton::Left),
    ] {
        app.update(mouse_event(kind, column, row));
    }
    assert_eq!(app.input_box.buffer.cursor_byte_offset(), 0);
    assert_eq!(app.input_box.buffer.value(), "/cd ./al");
    assert!(!app.file_completion.is_active());
    app.press_enter();
    assert!(app.input_box.buffer.value().is_empty());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test]
fn cd_completion_ctrl_left_requeries_before_accepting() {
    let (tmp, mut app, _backend) = completion_app();
    for directory in ["release apple", "release notes"] {
        std::fs::create_dir(tmp.path().join(directory)).unwrap();
    }
    app.update(Msg::Paste("/cd \"./release no".into()));
    converge_completion(&mut app);
    assert_eq!(
        app.command_palette.argument_match_items()[0].label,
        "./release notes/"
    );
    app.update(Msg::Key(KeyEvent::new(
        KeyCode::Left,
        KeyModifiers::CONTROL,
    )));
    assert_eq!(
        app.input_box.buffer.cursor_byte_offset(),
        "/cd \"./release ".len()
    );
    converge_completion(&mut app);
    let items = app.command_palette.argument_match_items();
    assert_eq!(items.len(), 2);
    let quoted = items
        .iter()
        .find(|item| item.label.as_str() == "./release apple/")
        .expect("quoted requery must offer release apple");
    assert_eq!(quoted.label.as_str(), "./release apple/");
    app.command_palette.select_for_test(quoted);
    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "/cd \"./release apple/\"");
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
    app.press_enter();
    assert!(app.input_box.buffer.value().is_empty());
    assert_eq!(app.saved().cwd(), tmp.path().to_string_lossy());
}

#[test]
fn cd_completion_cursor_in_whitespace_before_path_does_not_panic() {
    let (_tmp, mut app, _backend) = completion_app();
    let input = "/cd  ./alpha";
    app.input_box.set_input(input.into());
    app.input_box.buffer.set_cursor_byte_offset(4);
    let _ = app.command_palette.sync(input);
    app.sync_command_arguments(input, 4);

    assert!(app.typed_path_completion_context().is_some());
    app.sync_file_completion();
    assert!(!app.file_completion.is_active());
}

#[test_case("/cd ", "  " ; "trailing_spaces")]
#[test_case("/cd \t ", " \t\nkeep @skill:review" ; "whitespace_and_following_line")]
fn cd_completion_preserves_text_outside_path(prefix: &str, remainder: &str) {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir(tmp.path().join("日本語 notes")).unwrap();
    let partial = format!("{prefix}./日本");
    let input = format!("{partial}{remainder}");
    app.input_box.set_input(input.clone());
    app.input_box.buffer.set_cursor_byte_offset(partial.len());
    let _ = app.command_palette.sync(&input);
    app.sync_command_arguments(&input, partial.len());
    app.sync_file_completion();
    converge_completion(&mut app);
    app.press_enter();
    assert_eq!(
        app.input_box.buffer.value(),
        format!("{prefix}\"./日本語 notes/\"{remainder}")
    );
    assert!(!app.file_completion.is_active());
}

#[test_case(KeyCode::Enter, KeyModifiers::SHIFT ; "shift_enter")]
#[test_case(KeyCode::Char('j'), KeyModifiers::CONTROL ; "ctrl_j")]
fn cd_completion_newline_closes_popup_at_new_cursor(code: KeyCode, modifiers: KeyModifiers) {
    let (tmp, mut app, _backend) = completion_app();
    std::fs::create_dir(tmp.path().join("alpha")).unwrap();
    app.update(Msg::Paste("/cd ./al".into()));
    converge_completion(&mut app);
    app.update(Msg::Key(KeyEvent::new(code, modifiers)));
    assert_eq!(app.input_box.buffer.value(), "/cd ./al\n");
    assert_eq!(app.input_box.buffer.y(), 1);
    assert!(!app.file_completion.is_active());
}

#[test]
fn command_palette_takes_precedence() {
    let (_tmp, mut app, _backend) = completion_app();
    // `/model ` takes an argument, so the palette stays matched while an
    // `@` token is added to that argument space.
    for c in "/model ".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    assert!(app.command_palette.is_active());
    app.update(Msg::Key(key(KeyCode::Char('@'))));
    assert!(
        app.command_palette.is_active(),
        "palette stays matched on /model"
    );
    assert!(
        !app.file_completion.is_active(),
        "@ popup suppressed while palette is up"
    );
}

#[test]
fn at_a_prefix_lists_subagents() {
    let (_tmp, mut app, backend) = completion_app();
    seed_subagents(&backend, "build");
    for c in "@a:".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    assert_eq!(
        subagent_match_names(&app),
        vec!["general".to_string(), "research".to_string()]
    );
}

#[test]
fn at_subagent_prefix_lists_subagents() {
    let (_tmp, mut app, backend) = completion_app();
    seed_subagents(&backend, "build");
    for c in "@subagent:".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    assert_eq!(
        subagent_match_names(&app),
        vec!["general".to_string(), "research".to_string()]
    );
}

#[test]
fn mode_switch_closes_completion_source_snapshot() {
    let (_tmp, mut app, backend) = completion_app();
    bind_root(&mut app, parked_root());
    seed_subagents(&backend, "build");
    for character in "@a:".chars() {
        app.update(Msg::Key(key(KeyCode::Char(character))));
    }
    converge_completion(&mut app);
    assert!(app.file_completion.is_active());

    set_root_mode(&mut app, Mode::from_key("plan"));
    assert!(!app.file_completion.is_active());
}

#[test]
fn at_a_prefix_in_plan_mode_hides_general() {
    let (_tmp, mut app, backend) = completion_app();
    bind_root(&mut app, parked_root());
    set_root_mode(&mut app, Mode::from_key("plan"));
    seed_subagents(&backend, "plan");
    for c in "@a:".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    let names = subagent_match_names(&app);
    assert!(!names.contains(&"general".to_string()));
    assert!(names.contains(&"plan_reviewer".to_string()));
    assert!(names.contains(&"research".to_string()));
}

#[test]
fn at_m_prefix_lists_models() {
    let (_tmp, mut app, backend) = completion_app();
    app.models.store(Some(Arc::new(vec![
        model_id("ollama/glm-5"),
        model_id("anthropic/claude"),
    ])));
    seed_models(&backend, &["ollama/glm-5", "anthropic/claude"]);
    for c in "@m:".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    let specs: Vec<String> = completion_match_items(&app)
        .into_iter()
        .filter(|i| i.kind == "model")
        .map(|i| {
            i.label
                .strip_prefix("model:")
                .map(|s| s.to_string())
                .unwrap_or(i.label)
        })
        .collect();
    assert_eq!(
        specs,
        vec!["ollama/glm-5".to_string(), "anthropic/claude".to_string()]
    );
}

#[test]
fn enter_inserts_subagent_reference_with_trailing_space() {
    let (_tmp, mut app, backend) = completion_app();
    seed_subagents(&backend, "build");
    for c in "@a:res".chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    converge_completion(&mut app);
    app.press_enter();
    assert_eq!(app.input_box.buffer.value(), "@subagent:research ");
}

#[test]
fn mixed_list_includes_skills_subagents_and_models() {
    let (_tmp, mut app, backend) = completion_app();
    seed_skill(&backend, "review");
    seed_subagents(&backend, "build");
    app.models
        .store(Some(Arc::new(vec![model_id("ollama/glm-5")])));
    seed_models(&backend, &["ollama/glm-5"]);
    app.update(Msg::Key(key(KeyCode::Char('@'))));
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    let items = loop {
        app.take_late_answers();
        let _ = app.file_completion.tick();
        let items = completion_match_items(&app);
        if ["skill", "subagent", "model"]
            .into_iter()
            .all(|kind| items.iter().any(|item| item.kind == kind))
        {
            break items;
        }
        assert!(
            Instant::now() < deadline,
            "mixed completion sources did not settle: {:?}",
            items
                .iter()
                .map(|item| (&item.kind, &item.label))
                .collect::<Vec<_>>()
        );
        std::thread::yield_now();
    };
    assert!(items.iter().any(|i| i.kind == "skill"));
    assert!(items.iter().any(|i| i.kind == "subagent"));
    assert!(items.iter().any(|i| i.kind == "model"));
}

#[test]
fn submit_expands_subagent_reference_in_place() {
    let (_tmp, app, backend) = completion_app();
    seed_subagents(&backend, "build");
    let message = expand_for_test(&app, "@subagent:research review this package");
    assert_eq!(message, "<subagent:research> review this package");
}

#[test]
fn submit_expands_subagent_model_and_skill_in_place() {
    let (_tmp, app, backend) = completion_app();
    seed_subagents(&backend, "build");
    seed_models(&backend, &["weak"]);
    seed_skill(&backend, "pdf");
    // `@m:weak` and `@skill:pdf` both expand; token order in the message is kept.
    let msg = expand_for_test(&app, "@subagent:general @m:weak @skill:pdf fix the report");
    assert_eq!(
        msg,
        "<subagent:general> <model:weak> <skill:pdf> fix the report"
    );
}

#[test]
fn submit_standalone_model_expands_in_place_no_action() {
    let (_tmp, mut app, backend) = completion_app();
    bind_root(&mut app, parked_root());
    seed_models(&backend, &["ollama/glm-5"]);
    // No ChangeModel: the `@model` path no longer switches the session model.
    assert!(matches!(
        app.submit_prompt(queued_msg("@model:ollama/glm-5 fix the bug")),
        SubmitOutcome::Started
    ));
    assert_eq!(root_submissions(&app), ["<model:ollama/glm-5> fix the bug"]);
}

#[test]
fn unrecognized_references_pass_through_at_submit() {
    let (_tmp, app, _backend) = completion_app();
    let message = expand_for_test(&app, "foo@bar @nothing:whatever fix it");
    assert_eq!(message, "foo@bar @nothing:whatever fix it");
}
