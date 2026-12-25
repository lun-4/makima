use crate::support::BUNDLE;
use makima_lua::test_support::spawn_host_for_tests;
use makima_lua::{Dimension, FloatConfig, UiAction, WinCommand, WinEvent, WindowKind};
use test_case::test_case;

const PLUGIN: &str = "test_win";

#[test]
fn test_opt_bool_truthiness_visible_window() {
    let (_handle, guard) = spawn_host_for_tests(BUNDLE, &[]);
    let actions = guard.host().ui_action_rx();

    // 1. Window with omitted `visible` option must default to visible = true.
    guard
        .host()
        .load_source(
            "test_win_default_visible",
            r#"
            local buf = makima.ui.buf()
            makima.ui.open_win(buf, { title = "DefaultVisible" })
            "#,
        )
        .unwrap();

    let action = actions.recv().expect("expected OpenWin action");
    let UiAction::OpenWin { config, .. } = action else {
        panic!("expected OpenWin action");
    };
    assert_eq!(config.title, "DefaultVisible");
    assert!(
        config.visible,
        "omitted visible option must default to true"
    );

    // 2. Window with explicit `visible = false` option must set visible = false.
    guard
        .host()
        .load_source(
            "test_win_explicit_hidden",
            r#"
            local buf = makima.ui.buf()
            makima.ui.open_win(buf, { title = "ExplicitHidden", visible = false })
            "#,
        )
        .unwrap();

    let action = actions.recv().expect("expected OpenWin action");
    let UiAction::OpenWin { config, .. } = action else {
        panic!("expected OpenWin action");
    };
    assert_eq!(config.title, "ExplicitHidden");
    assert!(
        !config.visible,
        "explicit visible = false must set visible to false"
    );
}

#[test_case("kind = 'list', content_rows = 100000", Some(WindowKind::List), 100_000 ; "list")]
#[test_case("kind = 'dialog'", Some(WindowKind::Dialog), 0 ; "dialog")]
#[test_case("title = 'plain'", None, 0 ; "no_kind_keeps_the_old_defaults")]
fn a_window_tells_the_host_what_it_is(options: &str, kind: Option<WindowKind>, rows: usize) {
    let (_handle, guard) = spawn_host_for_tests(BUNDLE, &[]);
    let actions = guard.host().ui_action_rx();
    let source = format!("makima.ui.open_win(makima.ui.buf(), {{ {options} }})");
    guard.host().load_source(PLUGIN, &source).unwrap();

    let UiAction::OpenWin { config, .. } = actions.recv().unwrap() else {
        panic!("expected OpenWin action");
    };
    assert_eq!((config.kind, config.content_rows), (kind, rows));
    assert_eq!(
        (config.width, config.height),
        (Dimension::Percent(60), Dimension::Percent(70))
    );
}

#[test]
fn an_unknown_kind_names_the_ones_there_are() {
    let (_handle, guard) = spawn_host_for_tests(BUNDLE, &[]);
    let source = "makima.ui.open_win(makima.ui.buf(), { kind = 'popup' })";
    let error = guard.host().load_source(PLUGIN, source).unwrap_err();
    let error = error.to_string();
    for name in ["kind", "popup", "list", "dialog"] {
        assert!(error.contains(name), "{name} is missing from: {error}");
    }
}

#[test_case("" ; "without_a_kind")]
#[test_case("kind = 'list'" ; "with_a_kind")]
fn a_window_handle_has_the_size_of_the_last_resize(options: &str) {
    let (_handle, guard) = spawn_host_for_tests(BUNDLE, &[]);
    let actions = guard.host().ui_action_rx();
    let source = format!(
        "makima.async.run(function()
          local win = makima.ui.open_win(makima.ui.buf(), {{ {options} }})
          local ev = win:recv()
          makima.notify(ev.type .. ' ' .. win.width .. 'x' .. win.height)
        end)"
    );
    guard.host().load_source(PLUGIN, &source).unwrap();
    let UiAction::OpenWin { event_tx, .. } = actions.recv().unwrap() else {
        panic!("expected OpenWin action");
    };

    let resize = WinEvent::Resize {
        width: 58,
        height: 23,
    };
    event_tx.send(resize).unwrap();

    let UiAction::Notice { text, .. } = actions.recv().unwrap() else {
        panic!("expected a notice");
    };
    assert_eq!(text, "resize 58x23");
}

/// The windows have no `kind`, which is what older plugins open.
#[test_case("reserved_bottom = 3", |config| config.reserved_bottom => 3 ; "pinned_bottom")]
#[test_case("content_rows = 12", |config| config.content_rows => 12 ; "content_rows")]
fn set_config_changes_a_row_count(option: &str, rows: fn(&FloatConfig) -> usize) -> usize {
    let (_handle, guard) = spawn_host_for_tests(BUNDLE, &[]);
    let actions = guard.host().ui_action_rx();
    let source = format!(
        "local win = makima.ui.open_win(makima.ui.buf(), {{}})
        win:set_config({{ {option} }})"
    );
    guard.host().load_source(PLUGIN, &source).unwrap();

    let UiAction::OpenWin {
        mut config, cmd_rx, ..
    } = actions.recv().unwrap()
    else {
        panic!("expected OpenWin action");
    };
    let WinCommand::SetConfig(patch) = cmd_rx.recv().unwrap() else {
        panic!("expected SetConfig command");
    };
    config.apply_patch(patch);
    rows(&config)
}
