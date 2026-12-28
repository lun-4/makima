use super::bar::{entry, show_bar};
use super::*;
use crate::components::pointer::EDGE_SCROLL_LINES;
use crate::selection::ZoneRegistry;
use makima_lua::{BarRow, BarScope, UiAction};
use test_case::test_case;

const TOP_BAR_ITEM: u32 = 1;
const TOP_BAR_TEXT: &str = "TOPBAR";

#[test]
fn scrolled_argument_completion_accepts_offscreen_candidate() {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let (registry, _producer) = lua_registry_with_commands(vec![
        TestLuaCommand {
            handle: handle.clone(),
            name: Arc::from("/deploy"),
            plugin: Arc::from("deploy"),
            max_args: Some(1),
            completion: true,
        },
        TestLuaCommand {
            handle: handle.clone(),
            name: Arc::from("/deployer"),
            plugin: Arc::from("deployer"),
            max_args: Some(1),
            completion: true,
        },
    ]);
    let ui = UiConfig {
        autocomplete_height: 0.2,
        ..UiConfig::default()
    };
    let mut app = build_app_with_full(dir.clone(), None, registry, handle, ui);
    app.input_box.set_input("/de a".into());
    let _ = app.command_palette.sync("/de a");
    settle_command_palette(&mut app);
    app.command_palette.move_down();
    assert_eq!(
        app.command_palette
            .confirm("/de a")
            .unwrap()
            .command
            .name
            .as_ref(),
        "/deployer"
    );
    app.command_palette.set_argument_completions(
        (4, 5),
        (0..8)
            .map(|i| CommandArgumentItem {
                label: format!("candidate-{i}"),
                insertion: format!("candidate-{i}"),
                description: None,
            })
            .collect(),
    );
    app.command_palette.handle_key(key(KeyCode::Down), "/de a");
    app.command_palette.handle_key(key(KeyCode::Down), "/de a");
    let _ = rendered(&mut app);
    for _ in 0..5 {
        app.command_palette.handle_key(key(KeyCode::Down), "/de a");
    }
    assert_eq!(app.command_palette.argument_selected_for_test(), 7);

    let actions = app.press_enter();
    assert!(actions.is_empty());
    assert_eq!(app.input_box.buffer.value(), "/de candidate-7");
    assert_eq!(
        app.command_palette
            .confirm("/de candidate-7")
            .unwrap()
            .command
            .name
            .as_ref(),
        "/deployer"
    );
    app.press_enter();
    assert_eq!(
        probe.recv_command(SETTLE_TIMEOUT),
        Some(("/deployer".into(), "candidate-7".into(), 0))
    );
}

#[test]
fn click_on_scrolled_palette_runs_command_under_pointer() {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let (registry, _producer) = lua_registry_with_commands(
        (0..40)
            .map(|number| TestLuaCommand {
                handle: handle.clone(),
                name: format!("/cmd-{number:02}").into(),
                plugin: Arc::from("numbered"),
                max_args: Some(0),
                completion: false,
            })
            .collect(),
    );
    let mut app = build_app_with_full(dir, None, registry, handle, UiConfig::default());
    app.update(Msg::Paste("/cmd-".into()));
    settle_command_palette(&mut app);
    app.update(Msg::Key(key(KeyCode::Up)));

    let row = rendered_rows(&mut app, 80, 24)
        .iter()
        .position(|row| row.contains("/cmd-37"))
        .expect("window follows the selection to the last command") as u16;
    let pressed = app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 1, row));
    app.run_commands(pressed);
    let actions = app.update(mouse_event(MouseEventKind::Up(MouseButton::Left), 1, row));
    app.run_commands(actions);

    assert_eq!(
        probe.recv_command(SETTLE_TIMEOUT),
        Some(("/cmd-37".into(), String::new(), 0))
    );
}

#[test_case(ScrollbarFixture::Model; "model")]
#[test_case(ScrollbarFixture::Task; "task_list_picker")]
#[test_case(ScrollbarFixture::Input; "input")]
#[test_case(ScrollbarFixture::Search; "search")]
#[test_case(ScrollbarFixture::Help; "help")]
#[test_case(ScrollbarFixture::Split; "passive_split_pinned")]
#[test_case(ScrollbarFixture::Float; "passive_float_pinned")]
#[test_case(ScrollbarFixture::Transcript; "transcript")]
#[test_case(ScrollbarFixture::LongTranscript; "transcript_over_u16_rows")]
fn scrollbar_drag_survives_each_render(fixture: ScrollbarFixture) {
    let (mut app, owner) = scrollbar_fixture(fixture);
    let selection = scrollbar_selection(&app);
    app.scroll_owner_to(owner, u32::MAX);
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    let bottom = app.scroll_line(owner);
    assert!(bottom > 0);
    app.scroll_owner_to(owner, bottom / 3);
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    let initial = app.scroll_line(owner);
    let rect = app
        .screen
        .pointer
        .hits
        .rect_of(ClickTarget::Scrollbar(owner))
        .unwrap();
    let content = app.scroll_content_len(owner).unwrap();
    let (_, thumb_start) = crate::components::scrollbar::thumb(rect.height, content, initial);
    let thumb_y = rect.y + thumb_start;
    scrollbar_mouse_frame(
        &mut app,
        MouseEventKind::Down(MouseButton::Left),
        rect.x,
        thumb_y,
    );
    assert_eq!(app.scroll_line(owner), initial);
    assert!(app.screen.pointer.drag.is_some());
    scrollbar_mouse_frame(
        &mut app,
        MouseEventKind::Drag(MouseButton::Left),
        rect.x,
        thumb_y,
    );
    assert_eq!(app.scroll_line(owner), initial);
    scrollbar_mouse_frame(
        &mut app,
        MouseEventKind::Up(MouseButton::Left),
        rect.x,
        thumb_y,
    );
    assert_eq!(app.scroll_line(owner), initial);
    assert!(app.screen.pointer.drag.is_none());

    app.scroll_owner_to(owner, 0);
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    scrollbar_mouse_frame(
        &mut app,
        MouseEventKind::Down(MouseButton::Left),
        rect.x,
        rect.y,
    );
    scrollbar_mouse_frame(
        &mut app,
        MouseEventKind::Drag(MouseButton::Left),
        rect.x,
        rect.bottom() - 1,
    );
    assert_eq!(app.scroll_line(owner), bottom);
    assert!(app.screen.pointer.drag.is_some());
    scrollbar_mouse_frame(&mut app, MouseEventKind::Up(MouseButton::Left), 0, 0);
    assert_eq!(app.scroll_line(owner), 0);
    assert!(app.screen.pointer.drag.is_none());
    assert_eq!(scrollbar_selection(&app), selection);

    if matches!(fixture, ScrollbarFixture::Split | ScrollbarFixture::Float) {
        let rows = rendered_area(&mut app);
        assert!(rows.iter().any(|row| row.contains(PINNED_TOP)));
        assert!(rows.iter().any(|row| row.contains(PINNED_BOTTOM)));
        assert!(!app.screen.floats.is_focused());
    }
    if matches!(fixture, ScrollbarFixture::Model) {
        assert!(matches!(
            app.model_picker.handle_key(key(KeyCode::Enter)),
            crate::components::model_picker::ModelPickerAction::Select(selection)
                if selection.model_id() == Some(model_id("anthropic/model-0"))
        ));
    }
}

#[test_case(ScrollbarFixture::Model; "model")]
#[test_case(ScrollbarFixture::Task; "task_list_picker")]
#[test_case(ScrollbarFixture::Input; "input")]
#[test_case(ScrollbarFixture::Search; "search")]
#[test_case(ScrollbarFixture::Help; "help")]
#[test_case(ScrollbarFixture::Split; "passive_split")]
#[test_case(ScrollbarFixture::Float; "passive_float")]
#[test_case(ScrollbarFixture::Transcript; "transcript")]
#[test_case(ScrollbarFixture::LongTranscript; "transcript_over_u16_rows")]
fn scrollbar_track_jumps_and_release_uses_final_coordinates(fixture: ScrollbarFixture) {
    let (mut app, owner) = scrollbar_fixture(fixture);
    app.scroll_owner_to(owner, u32::MAX);
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    let bottom = app.scroll_line(owner);
    let selection = scrollbar_selection(&app);
    app.scroll_owner_to(owner, 0);
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    let rect = app
        .screen
        .pointer
        .hits
        .rect_of(ClickTarget::Scrollbar(owner))
        .unwrap();
    scrollbar_mouse_frame(
        &mut app,
        MouseEventKind::Down(MouseButton::Left),
        rect.x,
        rect.bottom() - 1,
    );
    assert_eq!(app.scroll_line(owner), bottom);
    scrollbar_mouse_frame(
        &mut app,
        MouseEventKind::Drag(MouseButton::Left),
        rect.x,
        rect.y,
    );
    assert_eq!(app.scroll_line(owner), 0);
    scrollbar_mouse_frame(
        &mut app,
        MouseEventKind::Up(MouseButton::Left),
        RENDER_AREA.width - 1,
        RENDER_AREA.height - 1,
    );
    assert_eq!(app.scroll_line(owner), bottom);
    assert!(app.screen.pointer.drag.is_none());
    assert_eq!(scrollbar_selection(&app), selection);
}

#[test_case(0; "resize")]
#[test_case(1; "upper_overlay")]
#[test_case(2; "content_change")]
fn scrollbar_render_invalidates_stale_drag(change: u8) {
    let (mut app, owner) = scrollbar_fixture(ScrollbarFixture::Input);
    app.scroll_owner_to(owner, 0);
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    let rect = app
        .screen
        .pointer
        .hits
        .rect_of(ClickTarget::Scrollbar(owner))
        .unwrap();
    scrollbar_mouse_frame(
        &mut app,
        MouseEventKind::Down(MouseButton::Left),
        rect.x,
        rect.y,
    );
    assert!(app.screen.pointer.drag.is_some());
    match change {
        0 => render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height + 8),
        1 => {
            app.help_modal.toggle();
            render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
        }
        _ => {
            app.input_box.buffer.clear();
            render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
        }
    }
    assert!(app.screen.pointer.drag.is_none());
    let offset = app.scroll_line(owner);
    let height = RENDER_AREA.height + if change == 0 { 8 } else { 0 };
    if change == 1 {
        let (_, help) = app.screen.pointer.hits.modal().unwrap();
        assert!(!help.contains(ratatui::layout::Position::new(rect.x, rect.bottom())));
    }
    assert!(
        app.update(mouse_event(
            MouseEventKind::Drag(MouseButton::Left),
            rect.x,
            rect.bottom()
        ))
        .is_empty()
    );
    render_app(&mut app, RENDER_AREA.width, height);
    assert!(
        app.update(mouse_event(
            MouseEventKind::Up(MouseButton::Left),
            rect.x,
            rect.bottom()
        ))
        .is_empty()
    );
    render_app(&mut app, RENDER_AREA.width, height);
    assert_eq!(app.scroll_line(owner), offset);
    assert!(app.screen.pointer.selection.is_none());
    if change == 1 {
        assert!(app.help_modal.is_open());
        assert_eq!(
            app.screen.pointer.hits.modal().map(|(surface, _)| surface),
            Some(Surface::Help)
        );
    }
}

#[test_case(0; "permission")]
#[test_case(1; "question")]
#[test_case(2; "upper_help_modal")]
fn rendered_upper_surface_blocks_covered_picker_and_wheel(surface: u8) {
    let mut app = app_with_tall_model_picker();
    let mut top_bar = entry(TOP_BAR_ITEM, TOP_BAR_TEXT, BarScope::Global);
    top_bar.item.bar = BarRow::Top;
    show_bar(&mut app, vec![top_bar]);
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    let covered_rows: Vec<_> = (0..40)
        .filter_map(|index| {
            let target = ClickTarget::PickerRow {
                picker: PickerId::Model,
                index,
            };
            app.screen
                .pointer
                .hits
                .rect_of(target)
                .map(|rect| (target, rect))
        })
        .collect();
    match surface {
        0 => {
            app.permission_prompt.open(
                makima_config::ToolKey::native(PERM_TOOL),
                vec![PERM_SCOPE.into()],
            );
            app.active_input = Some(InputKind::Permission);
        }
        1 => {
            let buf = Arc::new(makima_agent::SharedBuf::new());
            let (event_tx, _event_rx) = flume::bounded(8);
            let (_cmd_tx, cmd_rx) = flume::bounded(8);
            app.screen
                .floats
                .open(buf, below_input_config(16), true, event_tx, cmd_rx);
            app.active_input = Some(InputKind::Question);
        }
        _ => app.help_modal.toggle(),
    }
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    let upper = match surface {
        0 => Surface::Permission,
        1 => Surface::Float(0),
        _ => Surface::Help,
    };
    let upper_rect = app
        .screen
        .pointer
        .hits
        .rect_of(ClickTarget::Surface(upper))
        .unwrap();
    let (covered, pos) = covered_rows
        .iter()
        .flat_map(|&(target, rect)| {
            (rect.y..rect.bottom()).flat_map(move |y| {
                (rect.x..rect.right()).map(move |x| (target, ratatui::layout::Position::new(x, y)))
            })
        })
        .find(|&(_, pos)| {
            upper_rect.contains(pos)
                && (app.screen.pointer.hits.target_at(pos) == Some(ClickTarget::Surface(upper))
                    || (surface == 1
                        && app.screen.pointer.hits.target_at(pos)
                            == Some(ClickTarget::WindowContent(0))))
        })
        .expect("upper surface has an opaque blank area over a picker row");
    let picker_offset = app.scroll_line(ScrollOwner::Picker(PickerId::Model));
    let chat_offset = app.chats[0].scroll_top();
    assert_eq!(app.screen.pointer.hits.surface_at(pos), Some(upper));
    assert_ne!(app.screen.pointer.hits.target_at(pos), Some(covered));
    assert!(
        app.update(mouse_event(
            MouseEventKind::Down(MouseButton::Left),
            pos.x,
            pos.y
        ))
        .is_empty()
    );
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    assert!(
        app.update(mouse_event(
            MouseEventKind::Up(MouseButton::Left),
            pos.x,
            pos.y
        ))
        .is_empty()
    );
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    assert!(app.model_picker.is_open());
    assert!(
        app.update(Msg::Scroll {
            column: pos.x,
            row: pos.y,
            delta: -4
        })
        .is_empty()
    );
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    assert_eq!(
        app.scroll_line(ScrollOwner::Picker(PickerId::Model)),
        picker_offset
    );
    assert_eq!(app.chats[0].scroll_top(), chat_offset);
    // A wheel over the top bar row moves neither.
    assert!(
        app.update(Msg::Scroll {
            column: 0,
            row: 0,
            delta: -4
        })
        .is_empty()
    );
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    assert_eq!(
        app.scroll_line(ScrollOwner::Picker(PickerId::Model)),
        picker_offset
    );
    assert_eq!(app.chats[0].scroll_top(), chat_offset);
}

#[test_case(0; "help")]
#[test_case(1; "model_picker")]
#[test_case(2; "focused_float")]
fn wheel_scrolls_exposed_transcript_without_changing_modal(surface: u8) {
    let mut app = middle_scroll_transcript();
    match surface {
        0 => app.help_modal.toggle(),
        1 => {
            app.run_builtin(BuiltinAction::ModelPicker);
        }
        _ => {
            let buf = Arc::new(makima_agent::SharedBuf::new());
            let (event_tx, _event_rx) = flume::bounded(8);
            let (_cmd_tx, cmd_rx) = flume::bounded(8);
            app.screen.floats.open(
                buf,
                makima_lua::FloatConfig {
                    width: makima_lua::Dimension::Abs(40),
                    height: makima_lua::Dimension::Abs(10),
                    ..makima_lua::FloatConfig::default()
                },
                true,
                event_tx,
                cmd_rx,
            );
        }
    }
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    let modal = app.screen.pointer.hits.modal();
    assert!(modal.is_some());
    let area = app
        .screen
        .pointer
        .zones
        .find(SelectionZone::Messages)
        .unwrap()
        .area;
    let pos = (area.y..area.bottom())
        .flat_map(|y| (area.x..area.right()).map(move |x| ratatui::layout::Position::new(x, y)))
        .find(|&pos| app.screen.pointer.hits.scroll_surface_at(pos).is_none())
        .unwrap();
    let before = app.chats[0].scroll_top();
    assert!(before > 0);
    assert!(
        app.update(Msg::Scroll {
            column: pos.x,
            row: pos.y,
            delta: 4
        })
        .is_empty()
    );
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    assert!(app.chats[0].scroll_top() < before);
    assert_eq!(app.screen.pointer.hits.modal(), modal);
    assert_eq!(app.active_chat, 0);
    assert!(app.screen.pointer.selection.is_none());
}

#[test_case(ScrollbarFixture::Model; "lower_picker")]
#[test_case(ScrollbarFixture::Input; "input")]
#[test_case(ScrollbarFixture::Split; "passive_split")]
fn wheel_scrolls_exposed_lower_surface_without_click_activation(fixture: ScrollbarFixture) {
    let (mut app, owner) = scrollbar_fixture(fixture);
    app.scroll_owner_to(owner, 0);
    let (event_tx, _event_rx) = flume::bounded(8);
    let (_cmd_tx, cmd_rx) = flume::bounded(8);
    app.screen.floats.open(
        Arc::new(makima_agent::SharedBuf::new()),
        makima_lua::FloatConfig {
            kind: Some(makima_lua::WindowKind::Dialog),
            ..makima_lua::FloatConfig::default()
        },
        true,
        event_tx,
        cmd_rx,
    );
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    let dialog = app.screen.pointer.hits.modal().unwrap();
    let Surface::Float(dialog_id) = dialog.0 else {
        panic!("the dialog is in front, not {:?}", dialog.0);
    };
    let pos = if owner == ScrollOwner::Input {
        let area = app
            .screen
            .pointer
            .zones
            .find(SelectionZone::Input)
            .unwrap()
            .area;
        (area.y..area.bottom())
            .flat_map(|y| (area.x..area.right()).map(move |x| ratatui::layout::Position::new(x, y)))
            .find(|&pos| app.screen.pointer.hits.scroll_surface_at(pos).is_none())
    } else {
        let lower = match owner {
            ScrollOwner::Picker(picker) => Surface::Picker(picker),
            ScrollOwner::Float(id) => Surface::Float(id),
            _ => unreachable!(),
        };
        (0..RENDER_AREA.height)
            .flat_map(|y| (0..RENDER_AREA.width).map(move |x| ratatui::layout::Position::new(x, y)))
            .find(|&pos| app.screen.pointer.hits.scroll_surface_at(pos) == Some(lower))
    }
    .expect("lower surface remains exposed around the dialog");
    let dialog_offset = app.scroll_line(ScrollOwner::Float(dialog_id));
    let before = app.scroll_line(owner);
    let selection = scrollbar_selection(&app);
    assert!(app.screen.pointer.hits.target_at(pos).is_none());
    assert!(
        app.update(Msg::Scroll {
            column: pos.x,
            row: pos.y,
            delta: -4
        })
        .is_empty()
    );
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    assert!(app.scroll_line(owner) > before);
    assert_eq!(
        app.scroll_line(ScrollOwner::Float(dialog_id)),
        dialog_offset
    );
    assert_eq!(app.screen.pointer.hits.modal(), Some(dialog));
    assert_eq!(scrollbar_selection(&app), selection);
}

#[test]
fn rendered_outside_click_dismisses_only_upper_modal() {
    let mut app = app_with_tall_model_picker();
    app.help_modal.toggle();
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    assert_eq!(
        app.screen.pointer.hits.modal().map(|(surface, _)| surface),
        Some(Surface::Help)
    );
    assert!(
        app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 0, 0))
            .is_empty()
    );
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    assert!(
        app.update(mouse_event(MouseEventKind::Up(MouseButton::Left), 0, 0))
            .is_empty()
    );
    render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
    assert!(!app.help_modal.is_open());
    assert!(app.model_picker.is_open());
    assert_eq!(
        app.screen.pointer.hits.modal().map(|(surface, _)| surface),
        Some(Surface::Picker(PickerId::Model))
    );
    assert!(app.screen.pointer.selection.is_none());
}

#[test]
fn model_picker_action_opens_model_picker() {
    let mut app = test_app();
    let actions = app.run_builtin(BuiltinAction::ModelPicker);
    assert!(matches!(actions.as_slice(), [Action::RefreshModels]));
    assert!(app.model_picker.is_open());
}

#[test]
fn outside_click_closes_model_picker() {
    let mut app = test_app();
    app.run_builtin(makima_lua::BuiltinAction::ModelPicker);
    render_app(&mut app, 100, 40);
    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 0, 0));
    app.update(mouse_event(MouseEventKind::Up(MouseButton::Left), 0, 0));
    assert!(!app.model_picker.is_open());
}

#[test_case(true; "window_that_asks_for_it")]
#[test_case(false; "any_other_window")]
fn outside_click_closes_only_a_window_that_asks_for_it(asks: bool) {
    let mut app = test_app();
    let (event_tx, events) = flume::unbounded();
    let (_commands, cmd_rx) = flume::unbounded();
    let buf = Arc::new(makima_agent::SharedBuf::new());
    let config = makima_lua::FloatConfig {
        close_on_click_outside: asks,
        ..makima_lua::FloatConfig::default()
    };
    app.handle_open_win(buf, config, true, event_tx, cmd_rx);
    render_app(&mut app, 100, 40);
    let inside = app.screen.pointer.hits.modal().unwrap().1;
    for (column, row) in [(inside.x + 1, inside.y + 1), (0, 0)] {
        assert!(app.screen.floats.is_focused());
        app.update(mouse_event(
            MouseEventKind::Down(MouseButton::Left),
            column,
            row,
        ));
        app.update(mouse_event(
            MouseEventKind::Up(MouseButton::Left),
            column,
            row,
        ));
    }
    assert_eq!(app.screen.floats.is_focused(), !asks);
    let closed = events
        .drain()
        .any(|event| matches!(event, makima_lua::WinEvent::Close));
    assert_eq!(closed, asks);
}

#[test]
fn click_permission_hint_answers() {
    let mut app = test_app();
    app.permission_prompt.open(
        makima_config::ToolKey::native("bash"),
        vec!["execute".into()],
    );
    app.active_input = Some(crate::app::InputKind::Permission);
    render_app(&mut app, 100, 40);
    click_target(&mut app, ClickTarget::PermissionHint { row: 0, cell: 0 });
    assert!(!app.permission_prompt.is_open());
}

#[test_case(false; "unfiltered")]
#[test_case(true; "filtered")]
fn task_picker_inserts_descendants_in_subtree_preserving_selection(filtered: bool) {
    let mut app = streaming_app();
    let root = app.chats[0].agent_id.unwrap();
    let child = AgentId::generate();
    let grandchild = AgentId::generate();
    add_picker_agent(&mut app, child, root, "branch");
    add_picker_agent(&mut app, AgentId::generate(), root, "branch sibling");
    app.open_tasks();
    if filtered {
        app.update(Msg::Key(key(KeyCode::Char('b'))));
    }
    app.task_picker
        .select_item_by(|entry| entry.name == "branch");
    add_picker_agent(&mut app, grandchild, child, "branch leaf");

    assert_eq!(app.task_picker.selected_item().unwrap().name, "branch");
    app.update(Msg::Key(key(KeyCode::Down)));
    assert_eq!(app.task_picker.selected_item().unwrap().name, "branch leaf");
    assert_eq!(app.task_picker.selected_item().unwrap().depth(), 2);
    app.press_enter();
    assert_eq!(app.active_chat, app.agent_chat_index[&grandchild]);
}

#[test]
fn open_task_picker_appends_new_child_without_changing_selection() {
    let mut app = app_with_subagent();
    open_tasks_picker(&mut app);
    app.update(Msg::Key(key(KeyCode::Down)));

    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "new".into() },
        "task2",
        Some("build"),
    ));

    assert_eq!(app.task_picker.item(1).unwrap().name, "research");
    assert_eq!(app.task_picker.item(2).unwrap().name, "build");
    assert_eq!(app.task_picker.selected_item().unwrap().name, "research");
}

#[test]
fn task_picker_refresh_removes_missing_rows_and_preserves_selection_by_identity() {
    let mut app = app_with_subagent_id("task1");
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    open_tasks_picker(&mut app);
    app.task_picker
        .select_item_by(|entry| entry.name == "build");
    let removed_index = app.chat_index.remove("task1").unwrap();
    app.chats[removed_index].subagent_id = None;
    app.chats[removed_index].agent_id = None;
    app.sync_task_picker();

    let names: Vec<_> = (0..2)
        .map(|index| app.task_picker.item(index).unwrap().name.clone())
        .collect();
    assert_eq!(names, ["Main", "build"]);
    assert_eq!(app.task_picker.selected_item().unwrap().name, "build");
}

#[test]
fn scroll_disables_auto_scroll() {
    let mut app = test_app();
    set_zone(&mut app, SelectionZone::Messages, Rect::new(0, 0, 80, 20));
    app.active_chat().enable_auto_scroll();

    app.update(Msg::Scroll {
        column: 10,
        row: 10,
        delta: 3,
    });
    assert!(!app.chats[0].auto_scroll());
}

#[test]
fn scroll_outside_msg_area_ignored() {
    let mut app = test_app();
    set_zone(&mut app, SelectionZone::Messages, Rect::new(0, 0, 80, 20));
    app.active_chat().enable_auto_scroll();

    app.update(Msg::Scroll {
        column: 10,
        row: 25,
        delta: 3,
    });
    assert!(app.chats[0].auto_scroll());
}

#[test]
fn scroll_shortcuts_toggle_auto_scroll() {
    let mut app = test_app();
    app.active_chat().enable_auto_scroll();
    app.update(Msg::Key(kb::SCROLL_TOP.to_key_event()));
    assert!(!app.chats[0].auto_scroll());
    app.update(Msg::Key(kb::SCROLL_BOTTOM.to_key_event()));
    assert!(app.chats[0].auto_scroll());
}

#[test]
fn mouse_drag_updates_selection() {
    let mut app = test_app();
    set_zone(&mut app, SelectionZone::Messages, Rect::new(0, 0, 80, 20));
    app.active_chat().scroll_to_top();

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 5, 5));
    app.update(mouse_event(MouseEventKind::Drag(MouseButton::Left), 20, 10));

    let state = app.screen.pointer.selection.as_ref().unwrap();
    let (_, end) = state.sel().normalized();
    assert_eq!(end.row, 10);
    assert_eq!(end.col, 20);
}

#[test]
fn mouse_drag_clamps_to_area() {
    let mut app = test_app();
    set_zone(&mut app, SelectionZone::Messages, Rect::new(0, 0, 80, 20));
    app.active_chat().scroll_to_top();

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 5, 5));
    app.update(mouse_event(
        MouseEventKind::Drag(MouseButton::Left),
        100,
        50,
    ));

    let state = app.screen.pointer.selection.as_ref().unwrap();
    let (_, end) = state.sel().normalized();
    assert_eq!(end.col, 79);
    assert_eq!(end.row, 19, "clamped to area bottom");
    assert!(
        app.screen
            .pointer
            .selection
            .as_ref()
            .unwrap()
            .is_edge_scrolling(),
        "outside area triggers edge scroll"
    );
}

#[test_case(Rect::new(0, 2, 80, 20), (10, 12), (10, 1),  Some(EDGE_SCROLL_LINES)  ; "top_edge")]
#[test_case(Rect::new(0, 2, 80, 20), (10, 10), (10, 22), Some(-EDGE_SCROLL_LINES) ; "bottom_edge")]
#[test_case(Rect::new(0, 2, 80, 20), (10, 10), (20, 15), None                     ; "middle_no_scroll")]
fn edge_scroll_direction(zone: Rect, down: (u16, u16), drag: (u16, u16), expected: Option<i32>) {
    let mut app = test_app();
    set_zone(&mut app, SelectionZone::Messages, zone);
    app.active_chat().scroll_to_top();

    app.update(mouse_event(
        MouseEventKind::Down(MouseButton::Left),
        down.0,
        down.1,
    ));
    app.update(mouse_event(
        MouseEventKind::Drag(MouseButton::Left),
        drag.0,
        drag.1,
    ));

    let state = app.screen.pointer.selection.as_ref().unwrap();
    let edge_dir = match state {
        SelectionState::Dragging { edge_scroll, .. } => edge_scroll.as_ref().map(|es| es.dir),
        _ => None,
    };
    assert_eq!(edge_dir, expected);
}

#[test]
fn mouse_up_clears_edge_scroll() {
    let mut app = test_app();
    set_zone(&mut app, SelectionZone::Messages, Rect::new(0, 2, 80, 20));
    app.active_chat().scroll_to_top();

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 10, 10));
    app.update(mouse_event(MouseEventKind::Drag(MouseButton::Left), 10, 1));
    assert!(
        app.screen
            .pointer
            .selection
            .as_ref()
            .unwrap()
            .is_edge_scrolling()
    );

    app.update(mouse_event(MouseEventKind::Up(MouseButton::Left), 10, 1));
    let state = app.screen.pointer.selection.as_ref().unwrap();
    assert!(state.is_pending_copy());
}

#[test_case("fast=true fast=false" ; "duplicate_option")]
#[test_case("fast=on" ; "invalid_fast")]
#[test_case("thinking=0" ; "zero_budget")]
#[test_case("unknown=value" ; "unknown_option")]
fn model_invalid_selection_emits_no_model_change(args: &str) {
    let (mut app, models) = app_with_model_slot();
    models.store(Some(Arc::new(vec![model_id(LATE_MODEL_SPEC)])));
    let actions = app.execute_command(ParsedCommand {
        name: "/model".into(),
        args: args.into(),
    });
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, Action::SelectModel { .. } | Action::ChangeModel(_)))
    );
}

#[test_case(SelectionZone::Messages, true; "messages")]
#[test_case(SelectionZone::Input, false; "input")]
#[test_case(SelectionZone::Overlay, false; "overlay")]
fn middle_scroll_activation_targets(zone: SelectionZone, expected: bool) {
    let mut app = app_without_splash();
    set_zone(&mut app, zone, MIDDLE_TEST_AREA);
    activate_middle_scroll(&mut app);
    assert_eq!(app.screen.pointer.middle.is_some(), expected);
    app.update(mouse_event(
        MouseEventKind::Up(MouseButton::Middle),
        MIDDLE_COLUMN,
        MIDDLE_ORIGIN,
    ));
    assert_eq!(app.screen.pointer.middle.is_some(), expected);
    activate_middle_scroll(&mut app);
    assert!(app.screen.pointer.middle.is_none());
}

#[test_case(-10, 100, 5; "up")]
#[test_case(10, 100, -5; "down")]
#[test_case(5, 100, -1; "moderate_speed")]
#[test_case(17, 100, -12; "cap_threshold")]
#[test_case(-1, 100, 0; "upper_dead_zone")]
#[test_case(1, 100, 0; "lower_dead_zone")]
#[test_case(0, 100, 0; "anchor")]
#[test_case(31, 100, -12; "speed_cap")]
#[test_case(100, 10000, -12; "stall_clamp")]
#[test_case(6, 25, 0; "fractional_step")]
fn middle_scroll_motion_rates(displacement: i32, millis: u64, expected: i32) {
    let mut app = app_without_splash();
    set_zone(&mut app, SelectionZone::Messages, MIDDLE_TEST_AREA);
    activate_middle_scroll(&mut app);
    let now = Instant::now();
    let state = app.screen.pointer.middle.as_mut().unwrap();
    state.move_to((i32::from(MIDDLE_ORIGIN) + displacement) as u16, now);
    assert_eq!(state.delta(now + Duration::from_millis(millis)), expected);
}

#[test_case(2, -2; "fine_control")]
#[test_case(5, -16; "moderate_speed")]
#[test_case(10, -54; "fast_travel")]
#[test_case(17, -120; "capped_speed")]
fn middle_scroll_power_curve(displacement: u16, expected: i32) {
    const TICK_COUNT: u32 = 10;
    const TICK_INTERVAL: Duration = Duration::from_millis(100);
    let mut app = middle_scroll_transcript();
    activate_middle_scroll(&mut app);
    let now = Instant::now();
    let state = app.screen.pointer.middle.as_mut().unwrap();
    state.move_to(MIDDLE_ORIGIN + displacement, now);
    let delta: i32 = (1..=TICK_COUNT)
        .map(|step| state.delta(now + TICK_INTERVAL * step))
        .sum();
    assert_eq!(delta, expected);
}

#[test]
fn middle_scroll_fractional_direction_and_horizontal_motion() {
    let mut app = middle_scroll_transcript();
    activate_middle_scroll(&mut app);
    let now = Instant::now();
    let state = app.screen.pointer.middle.as_mut().unwrap();
    state.move_to(MIDDLE_ORIGIN + 6, now);
    assert_eq!(state.delta(now + Duration::from_millis(25)), 0);
    assert_eq!(state.delta(now + Duration::from_millis(50)), -1);
    state.move_to(MIDDLE_ORIGIN - 6, now + Duration::from_millis(50));
    assert_eq!(state.delta(now + Duration::from_millis(75)), 0);
    state.move_to(MIDDLE_ORIGIN, now + Duration::from_millis(75));
    state.move_to(MIDDLE_ORIGIN - 6, now + Duration::from_millis(100));
    assert_eq!(state.delta(now + Duration::from_millis(125)), 0);
    app.update(mouse_event(MouseEventKind::Moved, u16::MAX, MIDDLE_ORIGIN));
    let state = app.screen.pointer.middle.as_mut().unwrap();
    assert_eq!(state.origin.x, MIDDLE_COLUMN);
    assert_eq!(state.delta(now + Duration::from_secs(1)), 0);
}

#[test_case(0; "outside")]
#[test_case(1; "modal")]
#[test_case(2; "dragging")]
#[test_case(3; "pending_copy")]
fn middle_scroll_activation_rejected(cause: u8) {
    let mut app = middle_scroll_transcript();
    match cause {
        0 => app.screen.pointer.zones = ZoneRegistry::new(),
        1 => open_help(&mut app),
        2 => {
            app.update(mouse_event(
                MouseEventKind::Down(MouseButton::Left),
                MIDDLE_COLUMN,
                MIDDLE_ORIGIN,
            ));
        }
        _ => make_pending_copy(&mut app),
    }
    activate_middle_scroll(&mut app);
    assert!(app.screen.pointer.middle.is_none());
}

#[test]
fn middle_scroll_stationary_ticks_render() {
    let mut app = middle_scroll_transcript();
    activate_middle_scroll(&mut app);
    let now = Instant::now();
    app.screen.pointer.middle.as_mut().unwrap().move_to(0, now);
    let before = rendered(&mut app);
    for step in 1..=4 {
        assert_eq!(
            app.tick_middle_scroll_at(now + Duration::from_millis(step * 100)),
            Dirty::YES
        );
    }
    assert_ne!(rendered(&mut app), before);
}

#[test]
fn middle_scroll_anchor_render() {
    let mut app = middle_scroll_transcript();
    activate_middle_scroll(&mut app);
    let rows = rendered_rows(&mut app, 80, 24);
    assert_eq!(
        rows[usize::from(MIDDLE_ORIGIN)]
            .chars()
            .nth(usize::from(MIDDLE_COLUMN)),
        Some('+')
    );
    activate_middle_scroll(&mut app);
    let rows = rendered_rows(&mut app, 80, 24);
    assert_ne!(
        rows[usize::from(MIDDLE_ORIGIN)]
            .chars()
            .nth(usize::from(MIDDLE_COLUMN)),
        Some('+')
    );
}

#[test_case(0; "escape")]
#[test_case(1; "ordinary_key")]
#[test_case(2; "release")]
#[test_case(3; "paste")]
#[test_case(4; "wheel")]
#[test_case(5; "left_button")]
#[test_case(6; "right_button")]
fn middle_scroll_input_cancellation(input: u8) {
    let mut app = middle_scroll_transcript();
    activate_middle_scroll(&mut app);
    let msg = match input {
        0 => Msg::Key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)),
        1 => Msg::Key(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE)),
        2 => Msg::Key(KeyEvent::new_with_kind(
            KeyCode::Esc,
            KeyModifiers::NONE,
            KeyEventKind::Release,
        )),
        3 => Msg::Paste("paste".into()),
        4 => Msg::Scroll {
            column: MIDDLE_COLUMN,
            row: MIDDLE_ORIGIN,
            delta: 1,
        },
        5 => mouse_event(
            MouseEventKind::Down(MouseButton::Left),
            MIDDLE_COLUMN,
            MIDDLE_ORIGIN,
        ),
        _ => mouse_event(
            MouseEventKind::Down(MouseButton::Right),
            MIDDLE_COLUMN,
            MIDDLE_ORIGIN,
        ),
    };
    let actions = app.update(msg);
    assert_eq!(app.screen.pointer.middle.is_some(), input == 2);
    if input == 0 {
        assert!(actions.is_empty());
        assert!(app.last_esc.is_none());
    }
    if input == 1 {
        assert_eq!(app.input_box.buffer.value(), "x");
    }
    if input == 3 {
        assert_eq!(app.input_box.buffer.value(), "paste");
    }
    if input == 5 {
        assert!(app.screen.pointer.selection.is_some());
    }
}

#[test_case(0; "overlay")]
#[test_case(1; "geometry")]
#[test_case(2; "chat_identity")]
#[test_case(3; "reset")]
#[test_case(4; "preview")]
fn middle_scroll_target_invalidation(cause: u8) {
    let mut app = middle_scroll_transcript();
    activate_middle_scroll(&mut app);
    match cause {
        0 => open_help(&mut app),
        1 => {
            app.screen.pointer.zones = ZoneRegistry::new();
            set_zone(&mut app, SelectionZone::Messages, Rect::new(0, 0, 40, 10));
        }
        2 => app.chats[0].subagent_id = Some(TASK_ID.into()),
        3 => app.reset_ui_chrome(),
        _ => app.task_picker.open(vec![], TASK_ID),
    }
    let _ = app.tick_middle_scroll_at(Instant::now());
    assert!(app.screen.pointer.middle.is_none());
    app.close_all_overlays();
    assert_eq!(
        app.tick_middle_scroll_at(Instant::now() + Duration::from_secs(1)),
        Dirty::NO
    );
}

#[test]
fn middle_scroll_boundaries_and_reversal() {
    let mut app = middle_scroll_transcript();
    let bottom = app.chats[0].scroll_top();
    activate_middle_scroll(&mut app);
    let now = Instant::now();
    app.screen
        .pointer
        .middle
        .as_mut()
        .unwrap()
        .move_to(100, now);
    assert_eq!(
        app.tick_middle_scroll_at(now + Duration::from_millis(100)),
        Dirty::NO
    );
    app.screen
        .pointer
        .middle
        .as_mut()
        .unwrap()
        .move_to(0, now + Duration::from_millis(100));
    assert_eq!(
        app.tick_middle_scroll_at(now + Duration::from_millis(200)),
        Dirty::YES
    );
    assert_eq!(app.chats[0].scroll_top(), bottom - 5);
    app.chats[0].scroll_to_top();
    assert_eq!(
        app.tick_middle_scroll_at(now + Duration::from_millis(300)),
        Dirty::NO
    );
    app.screen
        .pointer
        .middle
        .as_mut()
        .unwrap()
        .move_to(20, now + Duration::from_millis(300));
    assert_eq!(
        app.tick_middle_scroll_at(now + Duration::from_millis(400)),
        Dirty::YES
    );
    assert_eq!(app.chats[0].scroll_top(), 5);
}

#[test_case(false; "above_bottom")]
#[test_case(true; "at_bottom")]
fn middle_scroll_streaming_follow_render(at_bottom: bool) {
    let mut app = middle_scroll_transcript();
    if !at_bottom {
        app.chats[0].scroll(10);
    }
    activate_middle_scroll(&mut app);
    let before = app.chats[0].scroll_top();
    app.chats[0].push(DisplayMessage::new(DisplayRole::User, "new output".into()));
    rendered(&mut app);
    assert_eq!(app.chats[0].scroll_top(), before);
    let _ = app.screen.pointer.cancel_middle();
    rendered(&mut app);
    assert_eq!(app.chats[0].scroll_top(), before);
    app.chats[0].scroll(-i32::from(u16::MAX));
    rendered(&mut app);
    assert!(app.chats[0].auto_scroll());
    let bottom = app.chats[0].scroll_top();
    app.chats[0].push(DisplayMessage::new(
        DisplayRole::User,
        "later output".into(),
    ));
    rendered(&mut app);
    assert!(app.chats[0].scroll_top() > bottom);
}

#[test]
fn middle_scroll_async_overlay_prevents_final_motion() {
    let mut app = middle_scroll_transcript();
    activate_middle_scroll(&mut app);
    let now = Instant::now();
    app.screen.pointer.middle.as_mut().unwrap().move_to(0, now);
    let before = app.chats[0].scroll_top();
    app.last_input = Some(now);
    assert!(app.begin_input_demand(bash_perm_demand()));
    app.last_input = Some(now - IDLE_AGE);
    let _ = app.tick_at(now + Duration::from_millis(100));
    assert!(app.permission_active());
    assert!(app.screen.pointer.middle.is_none());
    assert_eq!(app.chats[0].scroll_top(), before);
}

#[test]
fn middle_scroll_chat_switch_and_render_resize() {
    let mut app = middle_scroll_transcript();
    activate_middle_scroll(&mut app);
    app.update(subagent_msg(
        AgentEvent::TextDelta {
            text: TASK_ID.into(),
        },
        TASK_ID,
        Some(TASK_ID),
    ));
    app.active_chat = 1;
    let _ = app.tick_middle_scroll_at(Instant::now());
    assert!(app.screen.pointer.middle.is_none());
    app.active_chat = 0;
    assert_eq!(app.tick_middle_scroll_at(Instant::now()), Dirty::NO);
    activate_middle_scroll(&mut app);
    rendered_rows(&mut app, 60, 20);
    assert!(app.screen.pointer.middle.is_none());
}

#[test]
fn middle_scroll_selection_copy_render() {
    let mut app = middle_scroll_transcript();
    activate_middle_scroll(&mut app);
    app.update(mouse_event(
        MouseEventKind::Down(MouseButton::Left),
        MIDDLE_COLUMN,
        MIDDLE_ORIGIN,
    ));
    app.update(mouse_event(
        MouseEventKind::Drag(MouseButton::Left),
        MIDDLE_COLUMN + 8,
        MIDDLE_ORIGIN,
    ));
    app.update(mouse_event(
        MouseEventKind::Up(MouseButton::Left),
        MIDDLE_COLUMN + 8,
        MIDDLE_ORIGIN,
    ));
    assert!(
        app.screen
            .pointer
            .selection
            .as_ref()
            .is_some_and(SelectionState::is_pending_copy)
    );
    activate_middle_scroll(&mut app);
    assert!(app.screen.pointer.middle.is_none());
    let rows = rendered_rows(&mut app, 80, 24);
    assert_ne!(
        rows[usize::from(MIDDLE_ORIGIN)]
            .chars()
            .nth(usize::from(MIDDLE_COLUMN)),
        Some('+')
    );
}

#[test]
fn middle_scroll_cadence_restores_baseline() {
    let mut app = app_without_splash();
    set_zone(&mut app, SelectionZone::Messages, MIDDLE_TEST_AREA);
    let baseline = app.cadence();
    activate_middle_scroll(&mut app);
    assert_eq!(
        app.cadence(),
        Cadence::any([baseline, Cadence::after(MIDDLE_SCROLL_INTERVAL)])
    );
    assert_eq!(app.screen.pointer.cancel_middle(), Dirty::YES);
    assert_eq!(app.screen.pointer.cancel_middle(), Dirty::NO);
    assert_eq!(app.cadence(), baseline);
}

#[test]
fn edge_scroll_makes_app_animating() {
    let mut app = app_without_splash();
    assert_eq!(app.cadence(), Cadence::IDLE);
    let zone = Rect::new(0, 2, 80, 20);
    set_zone(&mut app, SelectionZone::Messages, zone);
    app.active_chat().scroll_to_top();
    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 10, 10));
    app.update(mouse_event(MouseEventKind::Drag(MouseButton::Left), 10, 1));
    assert_eq!(
        app.cadence(),
        Cadence::SMOOTH,
        "an edge-scrolling drag advances on a timer, with no events to wake us"
    );
}

#[test]
fn empty_click_clears_selection() {
    let mut app = test_app();
    set_zone(&mut app, SelectionZone::Messages, Rect::new(0, 0, 80, 20));

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 5, 5));
    app.update(mouse_event(MouseEventKind::Up(MouseButton::Left), 5, 5));
    assert!(app.screen.pointer.selection.is_none());
}

#[test_case(send_key as fn(&mut App) ; "key")]
#[test_case(send_scroll_outside_drag_zone as fn(&mut App) ; "scroll_outside_drag_zone")]
fn interrupt_clears_dragging_but_preserves_pending_copy(interrupt: fn(&mut App)) {
    let mut app = test_app();
    set_zone(&mut app, SelectionZone::Messages, DRAG_ZONE_AREA);
    set_zone(&mut app, SelectionZone::Input, OTHER_ZONE_AREA);
    app.update(mouse_event(
        MouseEventKind::Down(MouseButton::Left),
        DRAG_COL,
        DRAG_ROW,
    ));
    interrupt(&mut app);
    assert!(app.screen.pointer.selection.is_none(), "clears dragging");

    make_pending_copy(&mut app);
    interrupt(&mut app);
    assert!(
        app.screen
            .pointer
            .selection
            .as_ref()
            .unwrap()
            .is_pending_copy(),
        "preserves pending copy"
    );
}

#[test]
fn scroll_preserves_dragging_and_updates_cursor() {
    let mut app = test_app();
    for i in 0..50 {
        app.active_chat()
            .push(DisplayMessage::new(DisplayRole::User, format!("line {i}")));
    }

    let area = Rect::new(0, 0, 80, 20);
    set_zone(&mut app, SelectionZone::Messages, area);

    let backend = ratatui::backend::TestBackend::new(area.width, area.height);
    let mut terminal = ratatui::Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| {
            app.active_chat().view(frame, area, false, true);
        })
        .unwrap();

    let max_scroll = app.active_chat().scroll_top();
    assert!(
        max_scroll > 0,
        "scroll_top should be non-zero after rendering scrollable content"
    );

    app.update(Msg::Scroll {
        column: DRAG_COL,
        row: DRAG_ROW,
        delta: SCROLL_LINES,
    });
    let scroll_before = app.active_chat().scroll_top();
    assert!(
        scroll_before < max_scroll,
        "scroll up should move scroll_top away from max_scroll"
    );

    app.update(mouse_event(
        MouseEventKind::Down(MouseButton::Left),
        DRAG_COL,
        DRAG_ROW,
    ));

    app.update(Msg::Scroll {
        column: DRAG_COL,
        row: DRAG_ROW,
        delta: -SCROLL_LINES,
    });

    assert!(
        matches!(
            app.screen.pointer.selection.as_ref().unwrap(),
            SelectionState::Dragging { .. }
        ),
        "scroll keeps dragging"
    );

    let (start, end) = app
        .screen
        .pointer
        .selection
        .as_ref()
        .unwrap()
        .sel()
        .normalized();
    let anchor_row = scroll_before + DRAG_ROW as u32;
    assert_eq!(start.row, anchor_row, "anchor keeps its doc row");
    assert_eq!(
        end.row,
        anchor_row + SCROLL_LINES as u32,
        "cursor re-projects by the scrolled lines"
    );
    assert_eq!(start.col, DRAG_COL, "anchor column is unchanged");
    assert_eq!(end.col, DRAG_COL, "cursor column is unchanged");

    make_pending_copy(&mut app);
    app.update(Msg::Scroll {
        column: DRAG_COL,
        row: DRAG_ROW,
        delta: -SCROLL_LINES,
    });
    assert!(
        app.screen
            .pointer
            .selection
            .as_ref()
            .unwrap()
            .is_pending_copy(),
        "scroll preserves pending copy"
    );
}

#[test]
fn new_mouse_down_replaces_pending_copy_with_dragging() {
    let mut app = test_app();
    make_pending_copy(&mut app);

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 15, 15));
    assert!(matches!(
        app.screen.pointer.selection.as_ref().unwrap(),
        SelectionState::Dragging { .. }
    ));
}

#[test]
fn pending_copy_ignores_drag_and_tick() {
    let mut app = test_app();
    make_pending_copy(&mut app);

    app.update(mouse_event(MouseEventKind::Drag(MouseButton::Left), 50, 50));
    assert!(
        app.screen
            .pointer
            .selection
            .as_ref()
            .unwrap()
            .is_pending_copy()
    );

    let _ = app.tick_edge_scroll();
    assert!(
        app.screen
            .pointer
            .selection
            .as_ref()
            .unwrap()
            .is_pending_copy()
    );
}

#[test]
fn pending_copy_not_animating() {
    let mut app = app_without_splash();
    make_pending_copy(&mut app);
    assert_eq!(app.cadence(), Cadence::IDLE);
}

#[test]
fn edge_scroll_direction_switches_on_drag_reversal() {
    let mut app = test_app();
    let zone = Rect::new(0, 5, 80, 10);
    set_zone(&mut app, SelectionZone::Messages, zone);
    app.active_chat().scroll_to_top();

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 10, 8));
    app.update(mouse_event(MouseEventKind::Drag(MouseButton::Left), 10, 4));

    if let Some(SelectionState::Dragging { edge_scroll, .. }) = &app.screen.pointer.selection {
        assert!(
            edge_scroll.as_ref().unwrap().dir > 0,
            "scrolling up (positive dir)"
        );
    } else {
        panic!("expected Dragging");
    }

    app.update(mouse_event(MouseEventKind::Drag(MouseButton::Left), 10, 16));
    if let Some(SelectionState::Dragging { edge_scroll, .. }) = &app.screen.pointer.selection {
        assert!(
            edge_scroll.as_ref().unwrap().dir < 0,
            "scrolling down after reversal"
        );
    } else {
        panic!("expected Dragging");
    }
}

#[test]
fn drag_back_into_area_clears_edge_scroll() {
    let mut app = test_app();
    let zone = Rect::new(0, 5, 80, 10);
    set_zone(&mut app, SelectionZone::Messages, zone);
    app.active_chat().scroll_to_top();

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 10, 8));
    app.update(mouse_event(MouseEventKind::Drag(MouseButton::Left), 10, 4));
    assert!(
        app.screen
            .pointer
            .selection
            .as_ref()
            .unwrap()
            .is_edge_scrolling()
    );

    app.update(mouse_event(MouseEventKind::Drag(MouseButton::Left), 10, 10));
    assert!(
        !app.screen
            .pointer
            .selection
            .as_ref()
            .unwrap()
            .is_edge_scrolling(),
        "dragging back into area must stop edge scroll"
    );
}

#[test]
fn mouse_down_outside_all_zones_ignored() {
    let mut app = test_app();
    set_zone(&mut app, SelectionZone::Messages, Rect::new(0, 0, 40, 10));

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 50, 15));
    assert!(
        app.screen.pointer.selection.is_none(),
        "click outside zones must not create selection"
    );
}

#[test]
fn mouse_down_in_input_creates_input_zone_selection() {
    let mut app = test_app();
    let input = Rect::new(0, 15, 80, 5);
    set_zone(&mut app, SelectionZone::Messages, Rect::new(0, 0, 80, 15));
    set_zone(&mut app, SelectionZone::Input, input);

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 10, 16));
    let state = app.screen.pointer.selection.as_ref().unwrap();
    assert_eq!(state.sel().zone, SelectionZone::Input);
    assert_eq!(state.sel().area, input);
}

#[test_case(None; "omitted_optional_policy")]
#[test_case(Some("overwrite"); "selected_optional_policy")]
fn copy_typed_command_scenario(policy: Option<&str>) {
    let mut fixture = copy_tui_fixture();
    let before_tree = copy_tree(fixture.root.path());

    fixture
        .app
        .update(Msg::Paste("/copy \"source file.txt\" dest".into()));
    poll_copy_completion(&mut fixture.app);
    let rendered = rendered(&mut fixture.app);
    assert!(
        rendered.contains("destination:source file.txt"),
        "{rendered}"
    );
    assert_eq!(
        copy_candidate_labels(&fixture.app),
        vec!["destination:source file.txt"]
    );

    fixture.app.press_enter();
    assert_eq!(
        fixture.app.input_box.buffer.value(),
        "/copy \"source file.txt\" \"destination folder/\""
    );
    assert!(!fixture.app.command_palette.is_active());

    match policy {
        Some("overwrite") => {
            fixture.app.update(Msg::Key(key(KeyCode::Char(' '))));
            poll_copy_completion(&mut fixture.app);
            assert_eq!(
                copy_candidate_labels(&fixture.app),
                vec!["skip", "overwrite"]
            );
            fixture.app.update(Msg::Key(key(KeyCode::Down)));
            fixture.app.press_enter();
            assert_eq!(
                fixture.app.input_box.buffer.value(),
                "/copy \"source file.txt\" \"destination folder/\" overwrite"
            );
            assert!(!fixture.app.command_palette.is_active());
        }
        None => assert_eq!(
            fixture.app.input_box.buffer.value(),
            "/copy \"source file.txt\" \"destination folder/\""
        ),
        other => panic!("unsupported copy policy: {other:?}"),
    }

    fixture.app.press_enter();
    let message = wait_for_receiver(&fixture.actions, "copy handler did not record invocation");
    let expected_flash = match policy {
        Some(policy) => format!("source file.txt|destination folder/|{policy}"),
        None => "source file.txt|destination folder/|".to_owned(),
    };
    assert!(matches!(message, UiAction::Notice { text: value, .. } if value == expected_flash));
    assert_eq!(copy_tree(fixture.root.path()), before_tree);
}

#[test_case("/copy-default", vec!["destination folder/", "other directory/"], "default|source file.txt|destination folder/" ; "default")]
#[test_case("/copy-disabled", Vec::<&str>::new(), "disabled|source file.txt|destination folder/" ; "disabled")]
#[test_case("/copy-replace", vec!["replacement"], "replace|source file.txt|replacement folder/" ; "replace")]
#[test_case("/copy-extend", vec!["destination folder/", "other directory/", "custom"], "extend|source file.txt|destination folder/" ; "extend")]
fn copy_typed_completion_destination_policy(
    command: &str,
    expected_candidates: Vec<&str>,
    expected_flash: &str,
) {
    let mut fixture = copy_tui_fixture();
    let before_tree = copy_tree(fixture.root.path());
    fixture
        .app
        .update(Msg::Paste(format!("{command} \"source file.txt\" ")));
    if expected_candidates.is_empty() {
        assert!(
            fixture
                .app
                .command_palette
                .argument_match_items()
                .is_empty()
        );
    } else {
        poll_copy_candidates(&mut fixture.app, &expected_candidates);
        fixture.app.press_enter();
    }

    if expected_candidates.is_empty() {
        copy_type(&mut fixture.app, "\"destination folder/\"");
    }
    settle_command_palette(&mut fixture.app);
    fixture.app.press_enter();

    let message = wait_for_receiver(
        &fixture.actions,
        "copy policy handler did not record invocation",
    );
    assert!(matches!(message, UiAction::Notice { text: value, .. } if value == expected_flash));
    assert_eq!(copy_tree(fixture.root.path()), before_tree);
}

#[test_case(42, false ; "restores_scroll_position")]
#[test_case(0,  true  ; "restores_auto_scroll")]
fn search_escape_restores_scroll(scroll_top: u32, auto_scroll: bool) {
    let mut app = test_app();
    app.active_chat().restore_scroll(scroll_top, auto_scroll);

    app.update(Msg::Key(kb::SEARCH.to_key_event()));
    app.update(Msg::Key(key(KeyCode::Esc)));

    assert!(!app.screen.search.is_open());
    assert_eq!(app.active_chat().scroll_top(), scroll_top);
    assert_eq!(app.active_chat().auto_scroll(), auto_scroll);
}

#[test]
fn overlay_zone_click_gating() {
    let mut app = test_app();
    let msg = Rect::new(0, 0, 80, 15);
    let overlay = Rect::new(10, 3, 60, 10);
    set_zone(&mut app, SelectionZone::Messages, msg);
    set_zone(&mut app, SelectionZone::Overlay, overlay);
    app.screen
        .pointer
        .hits
        .surface(crate::click::Surface::Help, overlay, true);
    app.help_modal.toggle();

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 5, 1));
    assert!(app.screen.pointer.selection.is_none());

    app.update(mouse_event(MouseEventKind::Down(MouseButton::Left), 20, 5));
    let state = app.screen.pointer.selection.as_ref().unwrap();
    assert_eq!(state.sel().zone, SelectionZone::Overlay);
}
