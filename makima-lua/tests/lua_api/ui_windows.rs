use crate::support::BUNDLE;
use makima_lua::test_support::spawn_host_for_tests;
use makima_lua::{FloatConfig, UiAction, WinCommand};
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

#[test_case("reserved_bottom = 3", |config| config.reserved_bottom => 3 ; "pinned_bottom")]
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
