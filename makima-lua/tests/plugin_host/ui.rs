use super::*;
use crate::support::BUNDLE;

/// `makima.ui.open_list_picker` blocks the command handler until the host
/// dialog replies; `on_change`/`on_timeout` fire from picker events sent by
/// id, and the reply carries the 1-based original index.
#[test]
fn host_list_picker_roundtrip_with_age() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use makima_lua::{PickerEvent, PickerResult, UiAction};

    const PICKER_TIMEOUT_MS: i64 = 5000;
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/pick",
            description = "host list picker roundtrip",
            tui_only = false,
            handler = function()
                local result = makima.ui.open_list_picker(
                    { "alpha", { label = "beta", detail = "b-d", section = "s", age = makima.time.at(1700000000) } },
                    {
                        title = "Pick",
                        cursor = 2,
                        submit_keys = { "ctrl+o" },
                        timeout_ms = 5000,
                        footer = { { "Enter", "open" }, { "Ctrl+O", "edit" } },
                        on_change = function(item, index)
                            makima.notify("change:" .. tostring(item.label or item) .. ":" .. index)
                        end,
                        on_timeout = function() makima.notify("timeout") end,
                    }
                )
                makima.notify("result:" .. result.type .. ":" .. tostring(result.index))
            end,
        })
        "#,
    )
    .unwrap();
    let rx = host.ui_action_rx();
    let handle = host.event_handle();
    let completion = run_command(&host.command_registry(), "/pick", 0, None);

    let UiAction::OpenListPicker {
        id,
        items,
        config,
        reply_tx,
        ..
    } = rx
        .recv_timeout(HANG_GUARD)
        .expect("OpenListPicker action never arrived")
    else {
        panic!("expected an OpenListPicker action");
    };
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].label, "alpha");
    assert_eq!(items[1].label, "beta");
    assert_eq!(items[1].detail.as_deref(), Some("b-d"));
    assert_eq!(items[1].section.as_deref(), Some("s"));
    assert_eq!(
        items[1].age,
        Some(Duration::from_secs(1_700_000_000)),
        "picker age metadata crosses the bridge as a Unix-epoch instant"
    );
    assert_eq!(config.title.as_deref(), Some("Pick"));
    assert_eq!(
        config.cursor,
        Some(1),
        "1-based Lua cursor decodes to 0-based"
    );
    assert_eq!(
        config.submit_keys,
        vec![KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL)]
    );
    assert_eq!(
        config.timeout,
        Some(Duration::from_millis(PICKER_TIMEOUT_MS as u64))
    );
    assert_eq!(
        config.footer,
        Some(vec![
            ("Enter".to_string(), "open".to_string()),
            ("Ctrl+O".to_string(), "edit".to_string())
        ])
    );

    handle.picker_event(id, PickerEvent::Change { index: 0 });
    let UiAction::Notice { text: msg, .. } = rx.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("expected a Flash action from on_change");
    };
    assert_eq!(
        msg, "change:alpha:1",
        "on_change must get the original item and 1-based index"
    );

    handle.picker_event(id, PickerEvent::Timeout);
    let UiAction::Notice { text: msg, .. } = rx.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("expected a Flash action from on_timeout");
    };
    assert_eq!(msg, "timeout");

    reply_tx
        .send(PickerResult::Choice(1))
        .expect("reply channel closed while the handler was still parked");
    completion
        .recv_timeout(HANG_GUARD)
        .expect("picker reply must complete the command")
        .expect("picker command should succeed");
    let UiAction::Notice { text: msg, .. } = rx.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("expected a Flash action for the picker result");
    };
    assert_eq!(
        msg, "result:choice:2",
        "choice must map to the 1-based original index"
    );

    handle.picker_event(id, PickerEvent::Done);
}

/// A dead UI process (reply sender dropped, `Done` never sent) unblocks the
/// parked call with `close` and drains the callback entry: a late
/// `Change` must not fire `on_change`.
#[test]
fn host_list_picker_ui_drop_drains_callbacks() {
    use makima_lua::{PickerEvent, UiAction};

    const LIVE_CHANGE_FLASH: &str = "change:1";
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    host.load_source(
        "p",
        r#"
        makima.api.register_command({
            name = "/pick",
            description = "host list picker drop path",
            tui_only = false,
            handler = function()
                local result = makima.ui.open_list_picker({ "alpha" }, {
                    on_change = function(item, index)
                        makima.notify("change:" .. index)
                    end,
                })
                makima.notify("result:" .. result.type)
            end,
        })
        "#,
    )
    .unwrap();
    let rx = host.ui_action_rx();
    let handle = host.event_handle();
    let open_picker = || {
        let completion = run_command(&host.command_registry(), "/pick", 0, None);
        let UiAction::OpenListPicker { id, reply_tx, .. } = rx
            .recv_timeout(HANG_GUARD)
            .expect("OpenListPicker action never arrived")
        else {
            panic!("expected an OpenListPicker action");
        };
        (completion, id, reply_tx)
    };
    let (completion, id, reply_tx) = open_picker();

    drop(reply_tx);
    completion
        .recv_timeout(HANG_GUARD)
        .expect("dropped reply must unblock the handler")
        .expect("dropped picker command should still complete");
    let UiAction::Notice { text: msg, .. } = rx.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("expected a Flash action for the picker result");
    };
    assert_eq!(
        msg, "result:close",
        "a dropped UI must report a clean dismiss"
    );

    let (_live_completion, live_id, _live_reply_tx) = open_picker();
    handle.picker_event(id, PickerEvent::Change { index: 0 });
    handle.picker_event(live_id, PickerEvent::Change { index: 0 });
    let UiAction::Notice { text: msg, .. } = rx.recv_timeout(HANG_GUARD).unwrap() else {
        panic!("expected the live picker's on_change flash");
    };
    assert_eq!(
        msg, LIVE_CHANGE_FLASH,
        "drained entry must not fire on_change"
    );
}

// ---- splashes_default plugin (home-screen) ----

fn frame_has_text(frame: &makima_lua::SplashFrame, needle: &str) -> bool {
    frame.rows.iter().any(|r| {
        matches!(r.style, makima_lua::SplashStyle::Rgba { .. }) && r.glyphs.contains(needle)
    })
}

#[test]
fn test_splash_host_boots_and_serves_frames() {
    let (handle, _guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    let frame = handle.wait_for_splash_frame(Some("makima"));
    assert_eq!(frame.width, 80);
    assert_eq!(frame.height, 20);
    assert!(!frame.rows.is_empty(), "frame has rows");
}

#[test]
fn test_splash_slot_default() {
    let (handle, _guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    handle.set_version("0.4.8-makima", None);
    let frame = handle.wait_for_splash_frame(Some("makima"));
    assert!(frame_has_text(&frame, "makima"), "{frame:?}");
    assert!(
        frame_has_text(&frame, "v0.4.8-makima"),
        "version current in default rows"
    );
    assert!(
        frame
            .rows
            .iter()
            .any(|r| r.style == makima_lua::SplashStyle::Field),
        "background is field-style"
    );

    // A newer version pushed into the Lua store surfaces as the update notice.
    handle.set_version("0.4.8-makima", Some("9.9.9"));
    let frame = handle.wait_for_splash_frame(Some("run makima update to get v9.9.9"));
    assert!(
        frame_has_text(&frame, "0.4.8-makima"),
        "still shows current"
    );
}

#[test]
fn test_splash_default_degrades_without_theme_colors() {
    const LOGO: &str = "makima";
    let (handle, _guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    let frame = handle.wait_for_splash_frame(Some(LOGO));
    // The test host never seeds theme colors, so every semantic name is nil
    // and the frame degrades to the host foreground instead of baking a
    // fallback palette.
    let rgba_rows: Vec<_> = frame
        .rows
        .iter()
        .filter(|r| matches!(r.style, makima_lua::SplashStyle::Rgba { .. }))
        .collect();
    assert!(!rgba_rows.is_empty(), "frame has explicit-style rows");
    assert!(
        rgba_rows
            .iter()
            .all(|r| { matches!(r.style, makima_lua::SplashStyle::Rgba { fg: None, .. }) }),
        "every explicit-style row degrades to the host foreground: {frame:?}"
    );
    assert!(
        rgba_rows.iter().any(|r| r.glyphs.contains(LOGO)),
        "logo row carries an explicit style"
    );
}

#[test]
fn test_splash_slot_override() {
    let (handle, guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    guard
        .host()
        .load_source(
            "matrix",
            r##"
makima.api.set_slot("splash.render", function(prev, w, h, t, fade)
  local rows = {}
  for i = 1, h do
    rows[i] = { { glyphs = string.rep("x", w), style = "#00ff41" } }
  end
  return rows
end)
"##,
        )
        .unwrap();
    let frame = handle.wait_for_splash_frame(None);
    assert!(
        frame
            .rows
            .iter()
            .all(|r| r.glyphs.chars().all(|c| c == 'x')),
        "override replaces the whole screen"
    );
    assert!(
        frame
            .rows
            .iter()
            .any(|r| matches!(r.style, makima_lua::SplashStyle::Hex(0, 0xff, 0x41))),
        "green override style present"
    );
}

#[test]
fn test_splash_renderer_error_suppresses() {
    let (handle, guard) =
        makima_lua::test_support::spawn_host_for_tests(BUNDLE, &["splashes_default"]);
    guard
        .host()
        .load_source(
            "broken_splash",
            r#"
makima.api.set_slot("splash.render", function(prev, w, h, t, fade)
  return "not a table"
end)
"#,
        )
        .unwrap();
    assert!(
        handle.splash_frame(80, 20, 0.0, 1.0).is_none(),
        "a failing renderer yields no frame"
    );
}

#[test]
fn test_version_api() {
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let handle = host.event_handle();
    host.load_source(
        "vprobe",
        r#"
makima.api.register_tool({
  name = "vprobe",
  description = "probe makima.version",
  schema = { type = "object", properties = {}, additionalProperties = false },
  handler = function()
    local v = makima.version()
    return string.format("%s|%s|%s", v.current, v.latest or "nil", tostring(v.update_available))
  end,
})
"#,
    )
    .unwrap();
    let out = exec_tool(&reg, "vprobe", json!({})).unwrap();
    assert!(out.contains("|nil|false"), "unset store: {out}");

    handle.set_version("1.2.3", Some("9.9.9"));
    let out = exec_tool(&reg, "vprobe", json!({})).unwrap();
    assert_eq!(out, "1.2.3|9.9.9|true", "set store: {out}");
}

#[test]
fn test_color_dim_is_identity_without_theme_colors() {
    const PROBE_COLOR: &str = "#8899aa";
    const DIM_FACTOR: &str = "0.5";
    let reg = fresh_registry();
    let host = PluginHost::new(BUNDLE, Arc::clone(&reg)).unwrap();
    let source = format!(
        r#"
makima.api.register_tool({{
  name = "dimprobe",
  description = "probe makima.color.dim",
  schema = {{ type = "object", properties = {{}}, additionalProperties = false }},
  handler = function()
    return require("makima.color").dim("{color}", {factor})
  end,
}})
"#,
        color = PROBE_COLOR,
        factor = DIM_FACTOR,
    );
    host.load_source("dimprobe", &source).unwrap();
    let out = exec_tool(&reg, "dimprobe", json!({})).unwrap();
    // Unseeded host: the background name is nil, so dim degrades to identity
    // instead of lerping toward a baked-in black.
    assert_eq!(
        out, PROBE_COLOR,
        "dim without theme colors must be identity, got {out}"
    );
}

/// Each label has its own policy and the last registration wins; every change
/// tells the UI to drop that label's cache, and a policy that errors or
/// returns nil leaves the default (`None`).
#[test]
fn label_policies_reply_per_label_and_announce_each_change() {
    use makima_domain::{ModelId, ModelSelection, ModelSettings};
    use makima_lua::{MessageLabel, MessageLabelAgent, MessageLabelContext, UiAction};
    use makima_providers::ModelReport;

    const NON_ASCII_LABEL: &str = "gpt-ü[thinking]";
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    let actions = host.ui_action_rx();
    let handle = host.event_handle();
    let ask = |label| {
        let ctx = MessageLabelContext {
            agent: MessageLabelAgent {
                id: AgentId::generate(),
                name: Some("worker".into()),
                parent: None,
            },
            model: ModelReport::Unresolved(ModelSelection {
                model: ModelId::new("p", "m-1"),
                settings: ModelSettings::default(),
            }),
            mode: "build".into(),
            generation: 3,
        };
        handle
            .request_message_label(label, ctx)
            .unwrap()
            .recv_timeout(HANG_GUARD)
            .unwrap()
    };
    assert_eq!(ask(MessageLabel::Assistant), None);

    host.load_source(
        "describes",
        r#"makima.ui.set_assistant_label(function(ctx, m)
            assert(ctx == nil)
            return table.concat({ m.model.provider, m.model.id, m.agent.name, m.mode, m.generation }, ":")
        end)"#,
    )
    .unwrap();
    host.load_source(
        "fails",
        r#"makima.ui.set_thinking_label(function() error("boom") end)"#,
    )
    .unwrap();
    assert_eq!(
        ask(MessageLabel::Assistant).as_deref(),
        Some("p:m-1:worker:build:3")
    );
    assert_eq!(ask(MessageLabel::Thinking), None);

    host.load_source("nil", "makima.ui.set_thinking_label(function() end)")
        .unwrap();
    assert_eq!(ask(MessageLabel::Thinking), None);
    host.load_source(
        "wins",
        &format!(r#"makima.ui.set_thinking_label(function() return "{NON_ASCII_LABEL}" end)"#),
    )
    .unwrap();
    assert_eq!(
        ask(MessageLabel::Thinking).as_deref(),
        Some(NON_ASCII_LABEL)
    );
    assert_eq!(
        ask(MessageLabel::Assistant).as_deref(),
        Some("p:m-1:worker:build:3")
    );

    host.unload("fails").unwrap();
    assert_eq!(
        ask(MessageLabel::Thinking).as_deref(),
        Some(NON_ASCII_LABEL)
    );
    host.unload("wins").unwrap();
    assert_eq!(ask(MessageLabel::Thinking), None);

    let changes: Vec<_> = actions
        .try_iter()
        .filter_map(|action| match action {
            UiAction::MessageLabelChanged(label) => Some(label),
            _ => None,
        })
        .collect();
    assert_eq!(
        changes,
        [
            MessageLabel::Assistant,
            MessageLabel::Thinking,
            MessageLabel::Thinking,
            MessageLabel::Thinking,
            MessageLabel::Thinking,
        ]
    );
}

/// A renderer draws the tokens of its prefix. Without one, or when it fails, a token has no look.
/// One that runs too long is cut off, and one that breaks the line fails. A failed load leaves
/// none behind, and unloading the plugin that drew a prefix gives it back to the one before. Each
/// change is announced.
#[test]
fn reference_renderers_draw_their_tokens_and_announce_each_change() {
    use makima_agent::{SnapshotLine, SnapshotSpan, SpanStyle};
    use makima_lua::{EventHandle, RenderedToken, UiAction};
    use makima_protocol::reference::IntentToken;

    const PLAIN: &str = "#skill:rev";
    const EARLIER_PLAIN: &str = "@skill:rev";
    let host = PluginHost::new(BUNDLE, fresh_registry()).unwrap();
    let actions = host.ui_action_rx();
    actions.drain();
    let handle = host.event_handle();
    let token = |prefix: &str| IntentToken {
        prefix: prefix.to_owned(),
        value: "rev".to_owned(),
    };
    let skill_text = |handle: &EventHandle| {
        let rendered = handle.render_references_for_test(vec![token("skill")]);
        rendered[0]
            .as_ref()
            .map(|it| (it.text.clone(), it.spans.spans.len()))
    };
    assert_eq!(skill_text(&handle), None);
    host.load_source(
        "earlier",
        &format!(
            r#"makima.api.register_reference_renderer("skill", function(ref)
                return {{ text = "{EARLIER_PLAIN}", spans = {{ {{ ref.prefix }}, {{ ref.value }} }} }}
            end)"#
        ),
    )
    .unwrap();
    assert_eq!(skill_text(&handle), Some((EARLIER_PLAIN.to_owned(), 2)));
    host.load_source(
        "draws",
        &format!(
            r#"makima.api.register_reference_renderer("skill", function(ref)
                return {{ text = "{PLAIN}", spans = {{ {{ ref.prefix, "keyword" }}, {{ ref.value }}, {{ "!" }} }}, chip = true }}
            end)
            makima.api.register_reference_renderer("broken", function() error("boom") end)"#
        ),
    )
    .unwrap();
    let rendered =
        handle.render_references_for_test(vec![token("skill"), token("none"), token("broken")]);
    let span = |text: &str, style| SnapshotSpan {
        text: text.to_owned(),
        style,
    };
    let drawn = RenderedToken {
        text: PLAIN.to_owned(),
        spans: SnapshotLine {
            spans: vec![
                span("skill", SpanStyle::Named("keyword".to_owned())),
                span("rev", SpanStyle::Default),
                span("!", SpanStyle::Default),
            ],
        },
        chip: true,
    };
    assert_eq!(rendered, [Some(drawn), None, None]);

    let failed = host.load_source(
        "fails",
        r#"makima.api.register_reference_renderer("none", function() return { text = "x" } end)
        error("the load fails")"#,
    );
    assert!(failed.is_err());
    assert_eq!(
        handle.render_references_for_test(vec![token("none")]),
        [None]
    );

    host.load_source(
        "waits",
        r#"makima.api.register_reference_renderer("slow", function()
            makima.async.sleep(60000)
            return { text = "never" }
        end)"#,
    )
    .unwrap();
    let rendered = handle.render_references_for_test(vec![token("slow"), token("skill")]);
    assert_eq!(rendered[0], None, "a renderer that waits is cut off");
    assert!(rendered[1].is_some(), "the others draw meanwhile");

    host.load_source(
        "breaks",
        r#"makima.api.register_reference_renderer("lines", function()
            return { text = "two\nlines" }
        end)"#,
    )
    .unwrap();
    assert_eq!(
        handle.render_references_for_test(vec![token("lines")]),
        [None]
    );

    host.unload("draws").unwrap();
    assert_eq!(skill_text(&handle), Some((EARLIER_PLAIN.to_owned(), 2)));
    let changes = actions
        .try_iter()
        .filter(|action| matches!(action, UiAction::RenderersChanged))
        .count();
    assert_eq!(changes, 5);
}
