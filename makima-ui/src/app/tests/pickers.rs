use super::*;
use makima_lua::{
    LoginNews, LoginOption, LoginPrompt, McpList, McpServer, McpStatus, PickerConfig,
    PickerItemSpec,
};
use std::fs;
use strum::VariantArray;

/// More than any picker shows at once.
const ROWS: usize = 40;
const NO_MATCH: &str = "zqzq";
const WHEEL_DOWN: i32 = -4;
const FILES_NEVER_LISTED: &str = "the file picker never listed its files";
const ENTER_LOST: &str = "the file picker lost the Enter";
const PASTE_NEVER_FILTERED: &str = "a paste never filtered the picker";

/// The picker {id}, open with more rows than fit.
fn app_with_open_picker(id: PickerId) -> App {
    let mut app = test_app();
    let labels = (0..ROWS).map(|row| format!("row-{row:02}"));
    match id {
        PickerId::Rewind => app.rewind_picker.open(
            labels
                .enumerate()
                .map(|(index, label)| RewindEntry {
                    index,
                    label,
                    section: String::new(),
                    planning: false,
                })
                .collect(),
            REWIND_WARNING,
        ),
        PickerId::Model => return scrollbar_fixture(ScrollbarFixture::Model).0,
        PickerId::Task => return scrollbar_fixture(ScrollbarFixture::Task).0,
        PickerId::Search => return scrollbar_fixture(ScrollbarFixture::Search).0,
        PickerId::Theme => app.theme_picker.open(),
        PickerId::Login => app.login_picker.hear_for_test(LoginNews::Asked {
            question: 1,
            prompt: LoginPrompt::Choice {
                prompt: "Provider".into(),
                options: labels
                    .map(|label| LoginOption {
                        id: label.clone(),
                        label,
                        detail: None,
                        section: None,
                    })
                    .collect(),
            },
        }),
        PickerId::Mcp => {
            app.mcp_picker = McpPicker::new(McpReader::of(McpList {
                servers: labels
                    .map(|name| McpServer {
                        name,
                        transport: "stdio".into(),
                        tools: 1,
                        prompts: 0,
                        status: McpStatus::Running,
                    })
                    .collect(),
                config_error: None,
            }));
            app.mcp_picker.open();
        }
        PickerId::Lua => {
            let items = labels
                .map(|label| PickerItemSpec {
                    label,
                    ..PickerItemSpec::default()
                })
                .collect();
            let (reply_tx, _) = flume::bounded(1);
            app.lua_picker
                .open(1, items, PickerConfig::default(), reply_tx);
        }
        PickerId::File => {
            let dir = TempDir::new().unwrap();
            for label in labels {
                fs::write(dir.path().join(label), "").unwrap();
            }
            app.file_picker.open(&dir.path().to_string_lossy());
            wait_for(
                || {
                    let _ = app.tick();
                    app.file_picker
                        .content_len()
                        .is_some_and(|rows| rows >= ROWS as u32)
                },
                FILES_NEVER_LISTED,
            );
        }
    }
    app
}

/// The key comes before any tick could have brought the matches.
#[test]
fn enter_right_after_a_file_query_puts_the_match_into_the_input() {
    const WANTED: &str = "row-07";
    let mut app = app_with_open_picker(PickerId::File);
    for c in WANTED.chars() {
        app.update(Msg::Key(key(KeyCode::Char(c))));
    }
    app.update(Msg::Key(key(KeyCode::Enter)));
    assert!(app.file_picker.is_open());
    wait_for(
        || {
            let _ = app.tick();
            !app.file_picker.is_open()
        },
        ENTER_LOST,
    );
    assert_eq!(app.input_box.buffer.value().trim(), WANTED);
}

#[test]
fn every_picker_is_in_every_order() {
    for order in [
        PickerId::DRAW_ORDER,
        PickerId::KEY_ORDER,
        PickerId::PASTE_ORDER,
    ] {
        for id in PickerId::VARIANTS {
            assert!(order.contains(id), "{id:?} is not in {order:?}");
        }
    }
}

#[test]
fn every_picker_takes_wheel_and_paste_and_closes() {
    for &id in PickerId::VARIANTS {
        let mut app = app_with_open_picker(id);
        let owner = ScrollOwner::Picker(id);
        let first_row = ClickTarget::PickerRow {
            picker: id,
            index: 0,
        };
        render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
        app.scroll_owner_to(owner, 0);
        render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
        let (surface, rect) = app
            .screen
            .pointer
            .hits
            .modal()
            .expect("the picker is drawn as a modal");
        assert_eq!(surface, Surface::Picker(id));
        assert!(app.any_overlay_open(), "{id:?}");
        assert!(
            app.screen.pointer.hits.rect_of(first_row).is_some(),
            "{id:?}"
        );

        app.update(Msg::Scroll {
            column: rect.x + rect.width / 2,
            row: rect.y + rect.height / 2,
            delta: WHEEL_DOWN,
        });
        assert!(app.scroll_line(owner) > 0, "{id:?} ignored the wheel");

        app.update(Msg::Paste(NO_MATCH.into()));
        assert_eq!(app.input_box.buffer.value(), "", "{id:?} leaked a paste");
        wait_for(
            || {
                let _ = app.tick();
                app.scroll_owner_to(owner, 0);
                render_app(&mut app, RENDER_AREA.width, RENDER_AREA.height);
                app.screen.pointer.hits.rect_of(first_row).is_none()
            },
            PASTE_NEVER_FILTERED,
        );
        assert!(app.picker(id).is_open(), "{id:?}");

        app.close_all_overlays();
        assert!(!app.picker(id).is_open(), "{id:?}");
        assert!(!app.any_overlay_open(), "{id:?}");
    }
}

/// A chosen row acts, or its picker moves on.
#[test]
fn every_picker_takes_a_click_on_a_row() {
    const WIDTH: u16 = 100;
    const HEIGHT: u16 = 40;
    for &id in PickerId::VARIANTS {
        let mut app = app_with_open_picker(id);
        let row = ClickTarget::PickerRow {
            picker: id,
            index: 1,
        };
        render_app(&mut app, WIDTH, HEIGHT);
        app.scroll_owner_to(ScrollOwner::Picker(id), 0);
        let actions = click_target(&mut app, row);
        render_app(&mut app, WIDTH, HEIGHT);
        assert!(
            !actions.is_empty() || app.screen.pointer.hits.rect_of(row).is_none(),
            "{id:?} ignored the click"
        );
    }
}
