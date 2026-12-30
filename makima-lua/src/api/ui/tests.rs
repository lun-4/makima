use super::toast::{
    BODY_REQUIRED, ON_CLOSE_TYPE_ERR, TOAST_CLOSED, TOAST_NOT_OWNED, ToastEntry, ToastEvent,
    ToastReader, ToastScope, ToastSpec, ToastStore, ToastWriter,
};
use super::*;
use crate::api::top::NoticeLevel;
use crate::api::util::command::NO_UI_ERR;
use crate::api::util::lua_serde::from_lua;
use crate::bundle::BUNDLE;
use crate::orchestration::CommandClient;
use crate::runtime::{TaskScope, lock_cell};
use crate::test_support::{DetachedCommandHost, HANG_GUARD, PluginHostTestExt, run_command};
use crate::{PluginHost, ViewSnapshot};
use makima_agent::SubmitWhen;
use makima_agent::tools::ToolRegistry;
use makima_commands::{CommandOutcome, InputDispatch, TargetCapabilities};
use test_case::test_case;

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const ORANGE_HEX: &str = "#ff8000";
const ACTION_PLUGIN: &str = "keymaps";

#[test_case("show_all_thinking", BuiltinAction::ShowAllThinking ; "show")]
#[test_case("collapse_all_thinking", BuiltinAction::CollapseAllThinking ; "collapse")]
fn thinking_action_sends_builtin(name: &str, expected: BuiltinAction) {
    let lua = Lua::new();
    let (tx, rx) = flume::unbounded();
    assert_eq!(
        action(&lua, tx, ACTION_PLUGIN.into(), name.into(), None).unwrap(),
        (Some(true), None)
    );
    assert!(matches!(
        rx.try_recv(),
        Ok(UiAction::Builtin { action, anchor: None, .. }) if action == expected
    ));
}

#[test_case(false ; "no_target")]
#[test_case(true ; "delegated")]
fn editor_does_not_resolve_focus_without_a_pinned_subject(delegated: bool) {
    struct Services;
    impl crate::orchestration::OrchestrationServices for Services {
        fn resolve_target(
            &self,
            _: Option<&makima_commands::CommandInvocation>,
        ) -> Result<Option<crate::orchestration::TrustedTarget>, String> {
            panic!("editor must not resolve current focus");
        }
    }
    let lua = Lua::new();
    lua.set_app_data(crate::orchestration::OrchestrationServicesSlot(Some(
        Arc::new(Services),
    )));
    let scope = crate::runtime::TaskScope::detached(&lua);
    if delegated {
        crate::runtime::lock_cell(scope.handle()).delegated_tool = Some(Default::default());
    }
    let (tx, rx) = flume::unbounded();
    assert_eq!(
        smol::block_on(open_editor(lua.clone(), tx, "plan.md".into())).unwrap(),
        -1
    );
    assert!(rx.is_empty());
}

#[test_case(false ; "active_own_agent")]
#[test_case(true ; "expired_turn")]
fn delegated_editor_uses_only_its_active_turn(expired: bool) {
    struct Services;
    impl crate::orchestration::OrchestrationServices for Services {
        fn resolve_target(
            &self,
            _: Option<&makima_commands::CommandInvocation>,
        ) -> Result<Option<crate::orchestration::TrustedTarget>, String> {
            panic!("delegated editor must not resolve focus");
        }

        fn validate_target(&self, target: &AgentRef) -> Result<(), String> {
            target.validate_live().map_err(|error| error.to_string())
        }
    }
    use makima_agent::{
        ActorBackend, AgentInput, AgentLimits, AgentManagerHandle, AgentRef, BackendResult,
        CurrentManagedTurn, TurnContext, WorkKind, actor::ActorHistory,
    };
    use std::{future::Future, pin::Pin};

    struct Backend(flume::Sender<CurrentManagedTurn>, flume::Receiver<()>);
    impl ActorBackend for Backend {
        fn run_turn<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            context: TurnContext,
            _: AgentInput,
            _: WorkKind,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            Box::pin(async move {
                self.0.send(context.managed_turn.unwrap()).unwrap();
                self.1.recv_async().await.unwrap();
                BackendResult::SetupFailed(None)
            })
        }
        fn run_compact<'a>(
            &'a mut self,
            _: ActorHistory<'a>,
            _: TurnContext,
            _: Option<&'a str>,
        ) -> Pin<Box<dyn Future<Output = BackendResult> + Send + 'a>> {
            unreachable!()
        }
    }
    smol::block_on(async {
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let (entered_tx, entered_rx) = flume::bounded(1);
        let (release_tx, release_rx) = flume::bounded(1);
        let root = manager
            .create_root(Vec::new(), None, Box::new(Backend(entered_tx, release_rx)))
            .await
            .unwrap();
        let ticket = manager
            .actor(root.id())
            .unwrap()
            .submit(
                AgentInput {
                    message: "editor".into(),
                    images: Vec::new(),
                    preamble: Vec::new(),
                    prompt: None,
                    resend: None,
                },
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let turn = entered_rx.recv_async().await.unwrap();
        if expired {
            release_tx.send(()).unwrap();
            ticket.wait().await;
        }
        let lua = Lua::new();
        lua.set_app_data(crate::orchestration::OrchestrationServicesSlot(Some(
            Arc::new(Services),
        )));
        let scope = crate::runtime::TaskScope::detached(&lua);
        {
            let mut cell = crate::runtime::lock_cell(scope.handle());
            cell.delegated_tool = Some(Default::default());
            cell.managed_turn = Some(turn);
        }
        let (tx, rx) = flume::unbounded();
        let request = open_editor(lua.clone(), tx, "plan.md".into());
        if expired {
            assert_eq!(request.await.unwrap(), -1);
            assert!(rx.is_empty());
        } else {
            let consume = async {
                let UiAction::OpenEditor {
                    target, reply_tx, ..
                } = rx.recv_async().await.unwrap()
                else {
                    panic!("expected editor request");
                };
                assert_eq!(target.unwrap().id(), root.id());
                reply_tx.send(0).unwrap();
            };
            let (code, ()) = futures_lite::future::zip(request, consume).await;
            assert_eq!(code.unwrap(), 0);
            release_tx.send(()).unwrap();
            ticket.wait().await;
        }
        manager.shutdown(SHUTDOWN_TIMEOUT).await;
    });
}

#[test]
fn standalone_editor_roundtrip_preserves_exit_code() {
    smol::block_on(async {
        let lua = Lua::new();
        let (tx, rx) = flume::unbounded();
        let request = open_editor(lua, tx, "plan.md".into());
        let consume = async {
            let UiAction::OpenEditor {
                target,
                path,
                reply_tx,
            } = rx.recv_async().await.unwrap()
            else {
                panic!("expected editor request");
            };
            assert!(target.is_none());
            assert_eq!(path, PathBuf::from("plan.md"));
            reply_tx.send(0).unwrap();
        };
        let (code, ()) = futures_lite::future::zip(request, consume).await;
        assert_eq!(code.unwrap(), 0);
    });
}

fn win_opts(lua: &Lua, source: &str) -> LuaResult<WinOpts> {
    from_lua(lua.load(format!("return {source}")).eval().unwrap())
}

fn field_opts(lua: &Lua, key: &str, value: Option<&str>) -> WinOpts {
    let table = lua.create_table().unwrap();
    table.raw_set(key, value).unwrap();
    from_lua(LuaValue::Table(table)).unwrap()
}

#[test]
fn footer_missing_is_empty() {
    let lua = Lua::new();
    assert!(
        win_opts(&lua, "{}")
            .unwrap()
            .into_config()
            .footer
            .is_empty()
    );
}

#[test]
fn footer_non_table_value_errors() {
    let lua = Lua::new();
    assert!(win_opts(&lua, r#"{ footer = "not a table" }"#).is_err());
}

#[test]
fn footer_preserves_entry_order() {
    let lua = Lua::new();
    let opts = win_opts(
        &lua,
        r#"{ footer = { { "q", "quit" }, { "j", "down" }, { "k", "up" } } }"#,
    )
    .unwrap();
    assert_eq!(
        opts.into_config().footer,
        vec![
            ("q".into(), "quit".into()),
            ("j".into(), "down".into()),
            ("k".into(), "up".into()),
        ]
    );
}

#[test_case(r#"{ footer = { { "q" } } }"# ; "missing_label")]
#[test_case(r#"{ footer = { { "q", {} } } }"# ; "non_string_element")]
fn footer_bad_entry_errors(source: &str) {
    let lua = Lua::new();
    assert!(win_opts(&lua, source).is_err());
}

#[test_case("{ width = 42 }", Some(Dimension::Abs(42)) ; "numeric_is_abs")]
#[test_case(r#"{ width = "0%" }"#, Some(Dimension::Percent(0)) ; "zero_percent")]
#[test_case(r#"{ width = "50%" }"#, Some(Dimension::Percent(50)) ; "half_percent")]
#[test_case(r#"{ width = "100%" }"#, Some(Dimension::Percent(100)) ; "full_percent")]
#[test_case(r#"{ width = "200%" }"#, Some(Dimension::Percent(200)) ; "over_hundred_accepted")]
#[test_case("{}", None ; "missing_key")]
#[test_case(r#"{ width = "abc" }"#, None ; "non_numeric_string")]
#[test_case(r#"{ width = "xx%" }"#, None ; "malformed_percent")]
fn patch_dimension_cases(source: &str, expected: Option<Dimension>) {
    let lua = Lua::new();
    assert_eq!(win_opts(&lua, source).unwrap().into_patch().width, expected);
}

#[test_case("{}" ; "missing_key")]
#[test_case(r#"{ width = "garbage" }"# ; "invalid_value")]
fn config_dimension_falls_back_to_default(source: &str) {
    let lua = Lua::new();
    assert_eq!(
        win_opts(&lua, source).unwrap().into_config().width,
        FloatConfig::default().width
    );
}

#[test_case("{ width = -1 }" ; "negative")]
#[test_case("{ width = 1.5 }" ; "fractional")]
#[test_case("{ width = true }" ; "boolean")]
fn dimension_wrong_type_errors(source: &str) {
    let lua = Lua::new();
    assert!(win_opts(&lua, source).is_err());
}

#[test_case(Some("NW"), Anchor::NW ; "nw")]
#[test_case(Some("NE"), Anchor::NE ; "ne")]
#[test_case(Some("SW"), Anchor::SW ; "sw")]
#[test_case(Some("SE"), Anchor::SE ; "se")]
#[test_case(Some("garbage"), Anchor::NW ; "invalid_falls_back_to_default")]
#[test_case(None, Anchor::default() ; "missing_uses_default")]
fn parse_anchor_cases(input: Option<&str>, expected: Anchor) {
    let lua = Lua::new();
    assert_eq!(
        field_opts(&lua, "anchor", input).into_config().anchor,
        expected
    );
}

#[test_case(Some("none"), Border::None ; "none")]
#[test_case(Some("single"), Border::Single ; "single")]
#[test_case(Some("double"), Border::Double ; "double")]
#[test_case(Some("rounded"), Border::Rounded ; "rounded")]
#[test_case(Some("garbage"), Border::Rounded ; "invalid_falls_back_to_default")]
#[test_case(None, Border::default() ; "missing_uses_default")]
fn parse_border_cases(input: Option<&str>, expected: Border) {
    let lua = Lua::new();
    assert_eq!(
        field_opts(&lua, "border", input).into_config().border,
        expected
    );
}

#[test_case(None, TitlePos::default() ; "missing_uses_default")]
#[test_case(Some("left"), TitlePos::Left ; "left")]
#[test_case(Some("center"), TitlePos::Center ; "center")]
#[test_case(Some("right"), TitlePos::Right ; "right")]
#[test_case(Some("garbage"), TitlePos::Left ; "invalid_falls_back_to_default")]
fn parse_title_pos_cases(input: Option<&str>, expected: TitlePos) {
    let lua = Lua::new();
    assert_eq!(
        field_opts(&lua, "title_pos", input).into_config().title_pos,
        expected
    );
}

fn segments_to_lua_lines(lua: &Lua, lines: &[Vec<StyledSegment>]) -> Table {
    lua.unpack(lines_to_lua(lua, &highlighted_lines(lines.to_vec())).unwrap())
        .unwrap()
}

fn seg(text: &str, bold: bool) -> StyledSegment {
    StyledSegment {
        text: text.into(),
        fg: (255, 128, 0),
        bold,
        italic: false,
        underline: false,
    }
}

#[test]
fn segments_to_lua_lines_empty_input() {
    let lua = Lua::new();
    let result = segments_to_lua_lines(&lua, &[]);
    assert_eq!(result.len().unwrap(), 0);
}

#[test]
fn segments_to_lua_lines_shape_and_fg_hex() {
    let lua = Lua::new();
    let lines = vec![vec![seg("fn ", true), seg("main", false)]];
    let result = segments_to_lua_lines(&lua, &lines);

    assert_eq!(result.len().unwrap(), 1);
    let line: Table = result.get(1).unwrap();
    assert_eq!(line.len().unwrap(), 2);

    let span: Table = line.get(1).unwrap();
    let text: String = span.get(1).unwrap();
    assert_eq!(text, "fn ");
    let style: Table = span.get(2).unwrap();
    let fg: String = style.get("fg").unwrap();
    assert_eq!(fg, ORANGE_HEX);
    let bold: bool = style.get("bold").unwrap();
    assert!(bold);
    assert!(style.get::<Option<bool>>("italic").unwrap().is_none());

    let span2: Table = line.get(2).unwrap();
    let text2: String = span2.get(1).unwrap();
    assert_eq!(text2, "main");
    let style2: Table = span2.get(2).unwrap();
    assert!(style2.get::<Option<bool>>("bold").unwrap().is_none());
}

#[test]
fn segments_to_lua_lines_preserves_utf8() {
    let lua = Lua::new();
    let utf8 = "héllo 🦀 ✨";
    let lines = vec![vec![seg(utf8, false)]];
    let result = segments_to_lua_lines(&lua, &lines);
    let line: Table = result.get(1).unwrap();
    let span: Table = line.get(1).unwrap();
    let text: String = span.get(1).unwrap();
    assert_eq!(text, utf8);
}

const STYLE_BOLD: &str = "bold";
const STYLE_BOLD_ITALIC: &str = "bold_italic";
const STYLE_HEADING: &str = "heading";
const STYLE_LIST_MARKER: &str = "list_marker";
const STYLE_HR: &str = "horizontal_rule";
const STYLE_PLAIN: &str = "";
const STYLE_CODE: &str = "inline_code";
const STYLE_CODE_BAR: &str = "code_gutter";
const STYLE_QUOTE_BAR: &str = "quote_bar";
const STYLE_ITALIC: &str = "italic";
const STYLE_STRIKE: &str = "strikethrough";
const STYLE_TABLE_BORDER: &str = "table_border";
const MD_WIDTH: u16 = 80;

fn render_markdown(lua: &Lua, input: &str) -> Table {
    let lines = makima_markdown::render::render(input, MD_WIDTH);
    lua.unpack(lines_to_lua(lua, &markdown_lines(lines)).unwrap())
        .unwrap()
}

fn span_style(line: &Table, idx: usize) -> String {
    let span: Table = line.get(idx).unwrap();
    match span.get::<mlua::Value>(2).unwrap() {
        mlua::Value::String(s) => s.to_str().unwrap().to_string(),
        other => panic!("expected string style, got {other:?}"),
    }
}

fn span_text(line: &Table, idx: usize) -> String {
    let span: Table = line.get(idx).unwrap();
    span.get::<String>(1).unwrap()
}

#[test_case("hello **world**", &[("hello ", STYLE_PLAIN), ("world", STYLE_BOLD)] ; "named_styles")]
#[test_case("***x***", &[("x", STYLE_BOLD_ITALIC)] ; "bold_italic_is_not_collapsed_to_bold")]
#[test_case("a*b", &[("a*b", STYLE_PLAIN)] ; "unknown_constructs_fall_through_as_plain")]
#[test_case("x `y` z", &[("x ", STYLE_PLAIN), ("y", STYLE_CODE), (" z", STYLE_PLAIN)] ; "code_span")]
#[test_case("# hello **world**", &[("hello ", STYLE_HEADING), ("world", STYLE_HEADING)] ; "heading_overrides_inline_emphasis")]
#[test_case("- **item**", &[("• ", STYLE_LIST_MARKER), ("item", STYLE_BOLD)] ; "list_marker_styled_apart_from_content")]
#[test_case("**`code`**", &[("code", STYLE_CODE)] ; "code_inside_bold_collapses_to_inline_code")]
#[test_case("*italic*", &[("italic", STYLE_ITALIC)] ; "italic")]
#[test_case("~~gone~~", &[("gone", STYLE_STRIKE)] ; "strikethrough")]
#[test_case("1. foo", &[("1. ", STYLE_LIST_MARKER), ("foo", STYLE_PLAIN)] ; "ordered_list_marker")]
#[test_case("1. **item**", &[("1. ", STYLE_LIST_MARKER), ("item", STYLE_BOLD)] ; "ordered_list_marker_with_bold_content")]
#[test_case("[a](b) https://c.d", &[("a", "link"), (" ", STYLE_PLAIN), ("(b)", "link_target"), (" ", STYLE_PLAIN), ("https://c.d", "link")] ; "links")]
#[test_case("> **item**", &[("│ ", STYLE_QUOTE_BAR), ("item", STYLE_BOLD)] ; "quote_bar_with_bold_content")]
fn markdown_inline_spans(input: &str, expected: &[(&str, &str)]) {
    let lua = Lua::new();
    let result = render_markdown(&lua, input);
    let line: Table = result.get(1).unwrap();
    let spans: Vec<(String, String)> = (1..=line.len().unwrap() as usize)
        .map(|i| (span_text(&line, i), span_style(&line, i)))
        .collect();
    let expected: Vec<(String, String)> = expected
        .iter()
        .map(|&(text, style)| (text.to_owned(), style.to_owned()))
        .collect();
    assert_eq!(spans, expected);
}

#[test]
fn markdown_horizontal_rule_emits_hr_span_filled_to_width() {
    let lua = Lua::new();
    let result = render_markdown(&lua, "---");
    let line: Table = result.get(1).unwrap();
    assert_eq!(line.len().unwrap(), 1);
    assert_eq!(span_style(&line, 1), STYLE_HR);
    let text = span_text(&line, 1);
    assert_eq!(text.chars().count(), MD_WIDTH as usize);
    assert!(text.chars().all(|c| c == '─'));
}

#[test]
fn markdown_multiline_emits_one_lua_line_per_logical_line() {
    let lua = Lua::new();
    let result = render_markdown(&lua, "line one\nline two\nline three");
    assert_eq!(result.len().unwrap(), 3);
    let l1: Table = result.get(1).unwrap();
    let l2: Table = result.get(2).unwrap();
    let l3: Table = result.get(3).unwrap();
    assert_eq!(span_text(&l1, 1), "line one");
    assert_eq!(span_text(&l2, 1), "line two");
    assert_eq!(span_text(&l3, 1), "line three");
}

#[test]
fn markdown_code_fence_emits_code_bar_prefix_with_highlight_span_tables() {
    let lua = Lua::new();
    let result = render_markdown(&lua, "```rust\nfn x() {}\n```");
    let lines = result.len().unwrap();
    let code_line: Table = (1..=lines)
        .find_map(|i| {
            let line: Table = result.get(i).ok()?;
            (line.len().ok()? > 0
                && line
                    .get::<Table>(1)
                    .and_then(|s| s.get::<String>(2))
                    .ok()
                    .is_some_and(|s| s == STYLE_CODE_BAR))
            .then_some(line)
        })
        .expect("code bar line");
    assert_eq!(span_style(&code_line, 1), STYLE_CODE_BAR);
    let content_span: Table = code_line.get(2).unwrap();
    let style = content_span.get::<mlua::Value>(2).unwrap();
    assert!(
        matches!(style, mlua::Value::Table(_)),
        "highlight span style must be an inline table"
    );
}

#[test_case("# a" ; "h1")]
#[test_case("## a" ; "h2")]
#[test_case("### a" ; "h3")]
#[test_case("###### a" ; "h6")]
fn markdown_heading_levels_all_surface_as_heading_style(input: &str) {
    let lua = Lua::new();
    let result = render_markdown(&lua, input);
    let line: Table = result.get(1).unwrap();
    assert_eq!(span_style(&line, 1), STYLE_HEADING);
}

fn seg_full(text: &str, bold: bool, italic: bool, underline: bool) -> StyledSegment {
    StyledSegment {
        text: text.into(),
        fg: (255, 128, 0),
        bold,
        italic,
        underline,
    }
}

#[test]
fn segments_to_lua_lines_modifier_flags_only_present_when_true() {
    let lua = Lua::new();
    let lines = vec![vec![
        seg_full("a", false, true, true),
        seg_full("b", false, false, false),
    ]];
    let result = segments_to_lua_lines(&lua, &lines);
    let line: Table = result.get(1).unwrap();
    let s1: Table = line.get(1).unwrap();
    let st1: Table = s1.get(2).unwrap();
    assert!(st1.get::<bool>("italic").unwrap());
    assert!(st1.get::<bool>("underline").unwrap());
    let s2: Table = line.get(2).unwrap();
    let st2: Table = s2.get(2).unwrap();
    assert!(st2.get::<Option<bool>>("italic").unwrap().is_none());
    assert!(st2.get::<Option<bool>>("underline").unwrap().is_none());
}

#[test]
fn segments_to_lua_lines_preserves_line_order() {
    let lua = Lua::new();
    let lines = vec![vec![seg("a", false)], vec![seg("b", false)]];
    let result = segments_to_lua_lines(&lua, &lines);
    assert_eq!(result.len().unwrap(), 2);
    let l1: Table = result.get(1).unwrap();
    let l2: Table = result.get(2).unwrap();
    let s1: Table = l1.get(1).unwrap();
    let s2: Table = l2.get(1).unwrap();
    assert_eq!(s1.get::<String>(1).unwrap(), "a");
    assert_eq!(s2.get::<String>(1).unwrap(), "b");
}

#[test]
fn markdown_table_has_border_and_data_spans() {
    let lua = Lua::new();
    let result = render_markdown(&lua, "| col1 | col2 |\n|------|------|\n| a    | b    |");
    let mut saw_border = false;
    let mut saw_plain = false;
    for i in 1..=result.len().unwrap() {
        let line: Table = result.get(i).unwrap();
        for j in 1..=line.len().unwrap() {
            let span: Table = line.get(j).unwrap();
            if let mlua::Value::String(s) = span.get::<mlua::Value>(2).unwrap() {
                let s = s.to_str().unwrap();
                if s == STYLE_TABLE_BORDER {
                    saw_border = true;
                } else if s == STYLE_PLAIN {
                    saw_plain = true;
                }
            }
        }
    }
    assert!(saw_border, "table must have border spans");
    assert!(saw_plain, "table must have data/content spans");
}

#[test]
fn markdown_large_input_does_not_panic() {
    let lua = Lua::new();
    let mut input = String::with_capacity(2048);
    for i in 0..200 {
        input.push_str(&format!(
            "# h{i}\n\npara **b{i}** *i{i}* `c{i}` ~~s{i}~~\n\n- item {i}\n\n"
        ));
    }
    assert!(input.len() >= 2000);
    let result = render_markdown(&lua, &input);
    assert!(result.len().unwrap() > 0);
}

#[test]
fn markdown_code_inside_heading_keeps_inline_code_style() {
    let lua = Lua::new();
    let result = render_markdown(&lua, "# foo `bar`");
    let line: Table = result.get(1).unwrap();
    let bar_idx = (1..=line.len().unwrap())
        .find(|&i| span_text(&line, i as usize) == "bar")
        .expect("bar span");
    assert_eq!(span_style(&line, bar_idx as usize), STYLE_CODE);
    let foo_idx = (1..=line.len().unwrap())
        .find(|&i| span_text(&line, i as usize).contains("foo"))
        .expect("foo span");
    assert_eq!(span_style(&line, foo_idx as usize), STYLE_HEADING);
}

#[test_case(false, false, false, false, "" ; "default_emphasis_is_empty")]
#[test_case(true, false, false, false, "bold" ; "bold_only")]
#[test_case(false, true, false, false, "italic" ; "italic_only")]
#[test_case(true, true, false, false, "bold_italic" ; "bold_and_italic")]
#[test_case(false, false, true, false, "strikethrough" ; "strike_only")]
#[test_case(true, false, true, false, "strikethrough" ; "strike_wins_over_bold")]
#[test_case(false, true, true, false, "strikethrough" ; "strike_wins_over_italic")]
#[test_case(false, false, false, true, "" ; "underline_alone_not_surfaced")]
#[test_case(true, false, false, true, "bold" ; "underline_ignored_with_bold")]
fn emphasis_style_name_combos(
    bold: bool,
    italic: bool,
    strike: bool,
    underline: bool,
    expected: &str,
) {
    let e = makima_markdown::Emphasis {
        bold,
        italic,
        strike,
        underline,
    };
    assert_eq!(emphasis_style_name(e), expected);
}

#[test]
fn markdown_style_highlight_is_inline() {
    for (bold, italic, underline) in [(true, false, false), (true, true, true)] {
        let span = makima_markdown::render::Span::new(
            "tok",
            makima_markdown::render::StyleToken::Highlight {
                fg: (255, 128, 0),
                bold,
                italic,
                underline,
            },
        );
        assert_eq!(
            markdown_style(&span),
            SpanStyle::Inline(InlineStyle {
                fg: Some((255, 128, 0)),
                bold,
                italic,
                underline,
                ..InlineStyle::default()
            })
        );
    }
}

#[test]
fn markdown_mixed_document_routes_styles_per_block_kind() {
    let lua = Lua::new();
    let result = render_markdown(&lua, "# Title\n\nBody **bold** here.\n\n- item");
    assert!(result.len().unwrap() >= 5);

    let heading_line: Table = result.get(1).unwrap();
    for i in 1..=heading_line.len().unwrap() {
        assert_eq!(span_style(&heading_line, i as usize), STYLE_HEADING);
    }

    let body_line: Table = result.get(3).unwrap();
    let mut saw_bold = false;
    for i in 1..=body_line.len().unwrap() {
        if span_style(&body_line, i as usize) == STYLE_BOLD {
            assert_eq!(span_text(&body_line, i as usize), "bold");
            saw_bold = true;
        }
    }
    assert!(saw_bold, "body line should contain a bold span");

    let list_line: Table = result.get(5).unwrap();
    assert_eq!(span_style(&list_line, 1), STYLE_LIST_MARKER);
}

#[test]
fn format_time_uses_explicit_clock_formats() {
    let lua = Lua::new();
    lua.set_app_data(ClockFormat::Hour12);
    let ui = create_ui_table(&lua, None, Arc::from("test"), None).unwrap();
    let f: mlua::Function = ui.get("format_time").unwrap();
    let twelve: String = f.call((0_u64, "time")).unwrap();
    lua.set_app_data(ClockFormat::Hour24);
    let twenty_four: String = f.call((0_u64, "time")).unwrap();
    assert!(twelve.contains("AM") || twelve.contains("PM"));
    assert!(!twenty_four.contains("AM") && !twenty_four.contains("PM"));
}

#[test_case(&[("plug", &["a"])], Some("plug"), &[] ; "clear_plugin_drops_its_hints")]
#[test_case(&[("zzz", &["z"]), ("aaa", &["a"])], None, &["aaa", "zzz"] ; "plugins_sort_by_name")]
#[test_case(&[("plug", &["a"]), ("plug", &[])], None, &[] ; "empty_set_clears")]
fn hint_store_snapshot(sets: &[(&str, &[&str])], cleared: Option<&str>, expected: &[&str]) {
    let mut store = HintStore::new();
    for &(plugin, hints) in sets {
        store.set(
            Arc::from(plugin),
            hints.iter().map(|&h| (h.into(), h.into())).collect(),
        );
    }
    if let Some(plugin) = cleared {
        store.clear_plugin(plugin);
    }
    let entries = store.snapshot_entries();
    let plugins: Vec<&str> = entries.iter().map(|entry| entry.0.as_ref()).collect();
    assert_eq!(plugins, expected);
}

const TOAST_OWNER: &str = "toasty";
const TOAST_WITNESS: &str = "witness";
const OPEN_CMD: &str = "/open";
const UPDATE_CMD: &str = "/update";
const CLOSE_CMD: &str = "/close";
const ID_CMD: &str = "/id";
const TOAST_TITLE: &str = "build";
const TOAST_BODY: &str = "a";
const TOAST_TIMEOUT: Duration = Duration::from_millis(1000);
const TOAST_SESSION: &str = "s1";
const UPDATED_BODY: &str = "b";
const UPDATED_STYLE: &str = "warning";
const UPDATED: &str = "updated";
const CLOSE_RETURNED: &str = "close returned, on_close pending";
const CLOSED_BY_CLOSE: &str = "on_close closed";
const CLOSED_BY_DISMISS: &str = "on_close dismissed";
const CLOSED_BY_TIMEOUT: &str = "on_close timeout";
const WITNESS_DISMISSED: &str = "witness dismissed";
const UNKNOWN_TOAST_KEY_ERR: &str = "unknown field `colour`";
const UNKNOWN_TOAST_CALLBACK_ERR: &str = "unknown field `on_clos`";
const TOAST_SCOPE_PATH_ERR: &str = "scope: unknown variant `sesion`";

/// Opens, updates and closes one toast through commands, and reports each
/// outcome as a notice. `/close` says whether `on_close` already ran.
const TOASTY_SOURCE: &str = r#"
local toast
local closed_with
local function command(name, handler)
  makima.api.register_command({ name = name, description = name, tui_only = false, handler = handler })
end
command("/open", function()
  toast = assert(makima.ui.toast({
    title = "build",
    body = "a",
    timeout_ms = 1000,
    scope = { session = "s1" },
    on_close = function(reason)
      closed_with = reason
      makima.notify("on_close " .. reason)
    end,
  }))
end)
command("/update", function()
  local ok, err = toast:update({ level = "warn", body = { { "b", "warning" } } })
  makima.notify(ok and "updated" or err)
end)
command("/close", function()
  local ok, err = toast:close()
  makima.notify(ok and ("close returned, on_close " .. (closed_with or "pending")) or err)
end)
command("/id", function()
  makima.notify(tostring(toast:id()))
end)
"#;

const WITNESS_SOURCE: &str = r#"
assert(makima.ui.toast({
  body = "witness",
  on_close = function(reason)
    makima.notify("witness " .. reason)
  end,
}))
"#;

/// The process-wide notify handler outlives a reload, so the next copy can
/// make this one close its toast while its own load is still running.
/// `on_close` moves the window's cursor: unlike a notice, a revoked owner
/// cannot block that, so the probe sees any run.
const OWNER_V1_SOURCE: &str = r#"
local win = makima.ui.open_win(makima.ui.buf(), {})
local toast = assert(makima.ui.toast({
  body = "v1",
  on_close = function()
    win:set_cursor(2)
  end,
}))
makima.set_notify_handler(function(msg)
  if msg == "close v1" then
    toast:close()
    return true
  end
  return false
end)
"#;

const OWNER_V2_SOURCE: &str = r#"makima.notify("close v1")"#;

/// Only the toast's `on_close` holds the window, so the window closes once
/// that callback is collected; a run would move its cursor first. `win` is
/// assigned after its declaration so Luau cannot cache the closure in the
/// chunk's constants.
const HELD_WINDOW_SOURCE: &str = r#"
do
  local win
  win = makima.ui.open_win(makima.ui.buf(), {})
  assert(makima.ui.toast({
    body = "held",
    on_close = function()
      win:set_cursor(2)
    end,
  }))
end
"#;

const RELOADED_SOURCE: &str = "-- the reloaded copy opens no toast";
const LIVE_COPY: &str = "live";
const PING: &str = "ping";
const PING_SOURCE: &str = r#"makima.notify("ping")"#;

const CANDIDATE_COPY: &str = "candidate";
const INSTALLER_PLUGIN: &str = "installer";
const INSTALLER_COPY: &str = "installer";

/// Shares a function that installs this plugin's titled handler.
const INSTALLER_SOURCE: &str = r#"
makima.store.register("notify_installer", "install", function()
  assert(makima.set_notify_handler(function(msg)
    assert(makima.ui.toast({ title = "installer", body = msg }))
  end))
end)
"#;

/// Shows each notice as a toast titled with the copy whose handler took it.
fn titled_handler_source(copy: &str) -> String {
    format!(
        r#"makima.set_notify_handler(function(msg)
  assert(makima.ui.toast({{ title = "{copy}", body = msg }}))
end)"#
    )
}
const FAILING_TAIL: &str = r#"error("the load fails")"#;

/// A toast and a bar item scoped to session `s1`, whose `on_click` alone
/// holds a window, next to a global toast and item.
const SESSION_SCOPED_SOURCE: &str = r#"
local win
win = makima.ui.open_win(makima.ui.buf(), {})
assert(makima.ui.toast({
  body = "session",
  scope = { session = "s1" },
  on_close = function(reason)
    makima.notify("on_close " .. reason)
  end,
}))
assert(makima.ui.toast({ body = "global" }))
assert(makima.ui.bar.update({
  session = {
    bar = "bottom", side = "left", order = 1, content = "session",
    scope = { session = "s1" },
    on_click = function() win:set_cursor(2) end,
  },
  global = { bar = "bottom", side = "left", order = 2, content = "global" },
}))
"#;
const GLOBAL_ID: &str = "global";
const CLOSE_EVENT: &str = "CloseThenUnload";
const CLOSE_QUEUED: &str = "close queued";

/// Closes its toast from an event callback, which queues `on_close`; only
/// that `on_close` holds the window.
const CLOSE_ON_EVENT_SOURCE: &str = r#"
local win
win = makima.ui.open_win(makima.ui.buf(), {})
local toast = assert(makima.ui.toast({
  body = "closing",
  on_close = function()
    win:set_cursor(2)
  end,
}))
makima.api.create_autocmd("CloseThenUnload", {
  callback = function()
    assert(toast:close())
    makima.notify("close queued")
  end,
})
"#;
const FOREIGN_PLUGIN: &str = "foreign";
const FOREIGN_GENERATION: u64 = 1;
const FOREIGN_POKE: &str = r#"
local _, update_err = toast:update({ body = "taken" })
local _, close_err = toast:close()
return update_err .. "|" .. close_err
"#;

const NO_RENDERER_SOURCE: &str = r#"
local toast, err = makima.ui.toast({ body = "x" })
makima.notify(toast == nil and err or "opened")
"#;

struct ToastFixture {
    host: PluginHost,
    toasts: ToastReader,
    actions: flume::Receiver<UiAction>,
}

impl ToastFixture {
    fn new() -> Self {
        let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
        let toasts = host.attach_toast_renderer();
        let actions = host.ui_action_rx();
        Self {
            host,
            toasts,
            actions,
        }
    }

    fn with_toasty() -> Self {
        let fixture = Self::new();
        fixture
            .host
            .load_source(TOAST_OWNER, TOASTY_SOURCE)
            .unwrap();
        fixture
    }

    fn run(&self, cmdline: &str) {
        run_command(&self.host.command_registry(), cmdline, 0, None)
            .recv_timeout(HANG_GUARD)
            .expect("command finished")
            .expect("command succeeded");
    }

    fn toast_ids(&self) -> Vec<u32> {
        self.toasts
            .load_full()
            .entries
            .iter()
            .map(|entry| entry.id)
            .collect()
    }

    fn only_toast(&self) -> Arc<ToastEntry> {
        let snapshot = self.toasts.load_full();
        assert_eq!(snapshot.entries.len(), 1, "{snapshot:?}");
        Arc::clone(&snapshot.entries[0])
    }

    /// The command channel of the next window a plugin opens.
    fn opened_window(&self) -> flume::Receiver<WinCommand> {
        loop {
            if let UiAction::OpenWin { cmd_rx, .. } = self
                .actions
                .recv_timeout(HANG_GUARD)
                .expect("window opened")
            {
                return cmd_rx;
            }
        }
    }

    /// Sends {event} and waits until the worker has handled it.
    fn toast_event(&self, id: u32, event: ToastEvent) {
        self.host.event_handle().toast_event(id, event);
        self.host.wait_for_worker_barrier_for_test();
    }

    /// Notices up to and including {last}.
    fn notices_until(&self, last: &str) -> Vec<String> {
        let mut notices: Vec<String> = Vec::new();
        while notices.last().is_none_or(|notice| notice != last) {
            if let UiAction::Notice { text, .. } = self
                .actions
                .recv_timeout(HANG_GUARD)
                .expect("notice arrived")
            {
                notices.push(text);
            }
        }
        notices
    }

    /// Notices sent so far, once every queued Lua task has finished.
    fn settled_notices(&self) -> Vec<String> {
        self.host.drain_tasks_for_test();
        self.actions
            .try_iter()
            .filter_map(|action| match action {
                UiAction::Notice { text, .. } => Some(text),
                _ => None,
            })
            .collect()
    }
}

#[test]
fn toast_open_update_close_fire_on_close_once() {
    let fixture = ToastFixture::with_toasty();

    fixture.run(OPEN_CMD);
    let opened = fixture.only_toast();
    assert_eq!(opened.epoch, 0);
    assert_eq!(
        opened.spec,
        ToastSpec {
            level: NoticeLevel::Info,
            title: Some(TOAST_TITLE.into()),
            body: SnapshotLine::plain(TOAST_BODY.into()),
            timeout: Some(TOAST_TIMEOUT),
            dismissible: true,
            scope: ToastScope::Session(TOAST_SESSION.into()),
        }
    );

    fixture.run(UPDATE_CMD);
    let updated = fixture.only_toast();
    assert_eq!((updated.id, updated.epoch), (opened.id, 1));
    assert_eq!(
        updated.spec,
        ToastSpec {
            level: NoticeLevel::Warn,
            body: SnapshotLine {
                spans: vec![SnapshotSpan {
                    text: UPDATED_BODY.into(),
                    style: SpanStyle::Named(UPDATED_STYLE.into()),
                }],
            },
            ..opened.spec.clone()
        }
    );

    fixture.run(CLOSE_CMD);
    assert!(fixture.toasts.load_full().entries.is_empty());
    assert_eq!(
        fixture.notices_until(CLOSED_BY_CLOSE),
        [UPDATED, CLOSE_RETURNED, CLOSED_BY_CLOSE]
    );
    fixture.run(CLOSE_CMD);
    assert_eq!(fixture.settled_notices(), [TOAST_CLOSED]);
}

#[test]
fn toast_on_close_runs_detached() {
    let fixture = ToastFixture::with_toasty();
    fixture.run(OPEN_CMD);
    fixture.run(CLOSE_CMD);
    assert_eq!(
        fixture.notices_until(CLOSED_BY_CLOSE),
        [CLOSE_RETURNED, CLOSED_BY_CLOSE]
    );
}

#[test]
fn stale_expiry_is_ignored() {
    let fixture = ToastFixture::with_toasty();
    fixture.run(OPEN_CMD);
    fixture.run(UPDATE_CMD);
    let toast = fixture.only_toast();
    let generation = fixture.toasts.load_full().generation;

    fixture.toast_event(toast.id, ToastEvent::Expired { epoch: 0 });
    assert_eq!(fixture.only_toast(), toast);
    assert_eq!(fixture.toasts.load_full().generation, generation);

    fixture.toast_event(toast.id, ToastEvent::Expired { epoch: 1 });
    assert!(fixture.toasts.load_full().entries.is_empty());
    assert_eq!(
        fixture.notices_until(CLOSED_BY_TIMEOUT),
        [UPDATED, CLOSED_BY_TIMEOUT]
    );

    let generation = fixture.toasts.load_full().generation;
    fixture.toast_event(toast.id, ToastEvent::Expired { epoch: 1 });
    fixture.toast_event(toast.id, ToastEvent::Dismissed);
    assert_eq!(fixture.toasts.load_full().generation, generation);
    assert!(fixture.settled_notices().is_empty());
}

#[test]
fn dismiss_ignores_epoch() {
    let fixture = ToastFixture::with_toasty();
    fixture.run(OPEN_CMD);
    fixture.run(UPDATE_CMD);
    fixture.run(UPDATE_CMD);
    let toast = fixture.only_toast();
    assert_eq!(toast.epoch, 2);

    fixture.toast_event(toast.id, ToastEvent::Dismissed);
    assert!(fixture.toasts.load_full().entries.is_empty());
    assert_eq!(
        fixture.notices_until(CLOSED_BY_DISMISS),
        [UPDATED, UPDATED, CLOSED_BY_DISMISS]
    );
}

/// A failed reload leaves the live copy's handler in place, and a committed
/// one that installs none leaves the default.
#[test_case(true ; "failed_reload_keeps_live_handler")]
#[test_case(false ; "committed_reload_retires_old_handler")]
fn notify_handler_follows_the_committed_copy(fail: bool) {
    let fixture = ToastFixture::new();
    fixture
        .host
        .load_source(TOAST_OWNER, &titled_handler_source(LIVE_COPY))
        .unwrap();
    if fail {
        let candidate = format!("{}\n{FAILING_TAIL}", titled_handler_source("candidate"));
        assert!(fixture.host.load_source(TOAST_OWNER, &candidate).is_err());
    } else {
        fixture
            .host
            .load_source(TOAST_OWNER, RELOADED_SOURCE)
            .unwrap();
    }
    fixture
        .host
        .load_source(TOAST_WITNESS, PING_SOURCE)
        .unwrap();

    if fail {
        assert_eq!(fixture.only_toast().spec.title.as_deref(), Some(LIVE_COPY));
    } else {
        assert_eq!(fixture.notices_until(PING), [PING]);
        assert!(fixture.toast_ids().is_empty());
    }
}

/// A notice delivered while a reload runs reaches the loading copy's handler,
/// and what that handler opens belongs to the loading copy: a failed load
/// closes it, a committed one keeps it.
#[test_case(true ; "failed_load_closes_it")]
#[test_case(false ; "committed_load_keeps_it")]
fn notice_during_reload_belongs_to_the_loading_copy(fail: bool) {
    let fixture = ToastFixture::new();
    fixture
        .host
        .load_source(TOAST_OWNER, &titled_handler_source(LIVE_COPY))
        .unwrap();
    let mut candidate = format!("{}\n{PING_SOURCE}", titled_handler_source(CANDIDATE_COPY));
    if fail {
        candidate = format!("{candidate}\n{FAILING_TAIL}");
        assert!(fixture.host.load_source(TOAST_OWNER, &candidate).is_err());
        assert!(fixture.toast_ids().is_empty());
    } else {
        fixture.host.load_source(TOAST_OWNER, &candidate).unwrap();
        assert_eq!(
            fixture.only_toast().spec.title.as_deref(),
            Some(CANDIDATE_COPY)
        );
    }
}

/// A handler another plugin installs while a load runs survives that load
/// failing.
#[test]
fn failed_load_keeps_a_handler_installed_since() {
    let fixture = ToastFixture::new();
    fixture
        .host
        .load_source(INSTALLER_PLUGIN, INSTALLER_SOURCE)
        .unwrap();
    let candidate = format!(
        "{}\nmakima.store.collect(\"notify_installer\").install()\n{FAILING_TAIL}",
        titled_handler_source(CANDIDATE_COPY)
    );
    assert!(fixture.host.load_source(TOAST_OWNER, &candidate).is_err());
    fixture
        .host
        .load_source(TOAST_WITNESS, PING_SOURCE)
        .unwrap();
    assert_eq!(
        fixture.only_toast().spec.title.as_deref(),
        Some(INSTALLER_COPY)
    );
}

#[test]
fn on_close_skipped_after_owner_reload() {
    let fixture = ToastFixture::new();
    fixture
        .host
        .load_source(TOAST_WITNESS, WITNESS_SOURCE)
        .unwrap();
    fixture
        .host
        .load_source(TOAST_OWNER, OWNER_V1_SOURCE)
        .unwrap();
    let window = fixture.opened_window();
    let witness = fixture.toasts.load_full().entries[0].id;

    fixture
        .host
        .load_source(TOAST_OWNER, OWNER_V2_SOURCE)
        .unwrap();
    assert_eq!(fixture.only_toast().id, witness);

    // The witness's callback is queued after the skipped one, so its notice
    // proves the first was already handled.
    fixture.toast_event(witness, ToastEvent::Dismissed);
    assert_eq!(
        fixture.notices_until(WITNESS_DISMISSED),
        [WITNESS_DISMISSED]
    );
    assert!(
        !window
            .try_iter()
            .any(|command| matches!(command, WinCommand::SetCursor(_))),
        "the replaced copy's on_close ran"
    );
}

/// The event and the unload wait in one lane while the worker is paused, so
/// the callback closes the toast while the unload drains, before it
/// revokes the owner, and the queued `on_close` is only spawned after.
#[test]
fn on_close_skipped_after_owner_unload() {
    let fixture = ToastFixture::new();
    fixture
        .host
        .load_source(TOAST_OWNER, CLOSE_ON_EVENT_SOURCE)
        .unwrap();
    let window = fixture.opened_window();

    let resume = fixture.host.pause_worker_for_test();
    fixture
        .host
        .event_handle()
        .fire_autocmd(CLOSE_EVENT, serde_json::json!({}));
    let unloaded = fixture.host.queue_unload_for_test(TOAST_OWNER).unwrap();
    drop(resume);
    unloaded
        .recv_timeout(HANG_GUARD)
        .expect("unload finished")
        .unwrap();

    assert_eq!(fixture.settled_notices(), [CLOSE_QUEUED]);
    assert!(fixture.toast_ids().is_empty());
    fixture.host.collect_garbage_for_test().unwrap();
    assert!(
        matches!(window.try_recv(), Ok(WinCommand::Close)),
        "on_close was released and collected without running"
    );
}

#[test]
fn reload_closes_old_copy_toasts() {
    let fixture = ToastFixture::new();
    fixture
        .host
        .load_source(TOAST_WITNESS, WITNESS_SOURCE)
        .unwrap();
    fixture
        .host
        .load_source(TOAST_OWNER, HELD_WINDOW_SOURCE)
        .unwrap();
    let window = fixture.opened_window();
    let open = fixture.toast_ids();
    let [witness, _old_copy] = open[..] else {
        panic!("expected the witness and the owner's toast: {open:?}");
    };

    fixture
        .host
        .load_source(TOAST_OWNER, RELOADED_SOURCE)
        .unwrap();
    assert_eq!(fixture.toast_ids(), [witness]);
    assert!(fixture.settled_notices().is_empty(), "no on_close ran");
    fixture.host.collect_garbage_for_test().unwrap();
    assert!(
        matches!(window.try_recv(), Ok(WinCommand::Close)),
        "the old copy's on_close was released and collected without running"
    );
}

#[test]
fn failed_load_closes_its_toasts() {
    let fixture = ToastFixture::new();
    fixture
        .host
        .load_source(TOAST_OWNER, WITNESS_SOURCE)
        .unwrap();
    let live = fixture.toast_ids();

    let failing = format!("{HELD_WINDOW_SOURCE}{FAILING_TAIL}");
    assert!(fixture.host.load_source(TOAST_OWNER, &failing).is_err());
    let window = fixture.opened_window();
    assert_eq!(fixture.toast_ids(), live, "the live copy's toast stays");
    assert!(fixture.settled_notices().is_empty(), "no on_close ran");
    fixture.host.collect_garbage_for_test().unwrap();
    assert!(
        matches!(window.try_recv(), Ok(WinCommand::Close)),
        "the failed copy's on_close was released and collected without running"
    );
}

#[test]
fn foreign_plugin_cannot_update_or_close_toast() {
    let lua = Lua::new();
    let (writer, reader) = ToastWriter::new();
    reader.attach();
    lua.set_app_data(ToastStore::new(writer));
    let ui = create_ui_table(&lua, None, Arc::from(TOAST_OWNER), None).unwrap();
    let toast: LuaValue = ui
        .get::<Function>("toast")
        .unwrap()
        .call(lua.load(r#"{ body = "mine" }"#).eval::<Table>().unwrap())
        .unwrap();
    lua.globals().set("toast", toast).unwrap();
    let opened = reader.load_full();

    let scope = TaskScope::detached(&lua);
    lock_cell(scope.handle())
        .set_plugin_origin(Some((Arc::from(FOREIGN_PLUGIN), FOREIGN_GENERATION)));
    let errors: String = lua.load(FOREIGN_POKE).eval().unwrap();
    drop(scope);

    assert_eq!(errors, format!("{TOAST_NOT_OWNED}|{TOAST_NOT_OWNED}"));
    assert!(
        Arc::ptr_eq(&opened, &reader.load_full()),
        "the toast is unchanged"
    );
}

#[test]
fn closed_session_drops_scoped_toasts_and_items() {
    let fixture = ToastFixture::new();
    let bar = fixture.host.bar_reader();
    fixture
        .host
        .load_source(TOAST_OWNER, SESSION_SCOPED_SOURCE)
        .unwrap();
    let window = fixture.opened_window();
    let global = fixture.toast_ids()[1];

    fixture
        .host
        .event_handle()
        .session_closed(TOAST_SESSION.into(), Vec::new());
    fixture.host.wait_for_worker_barrier_for_test();

    assert_eq!(fixture.toast_ids(), [global]);
    let items: Vec<String> = bar
        .load_full()
        .items
        .iter()
        .map(|entry| entry.id.clone())
        .collect();
    assert_eq!(items, [GLOBAL_ID]);
    assert_eq!(fixture.notices_until(CLOSED_BY_CLOSE), [CLOSED_BY_CLOSE]);
    fixture.host.collect_garbage_for_test().unwrap();
    assert!(
        matches!(window.try_recv(), Ok(WinCommand::Close)),
        "the session item's on_click was released and collected"
    );
}

#[test]
fn toast_unload_releases_keys_without_callback() {
    let fixture = ToastFixture::new();
    fixture
        .host
        .load_source(TOAST_OWNER, HELD_WINDOW_SOURCE)
        .unwrap();
    let window = fixture.opened_window();
    fixture.host.collect_garbage_for_test().unwrap();
    assert!(window.is_empty(), "the toast's on_close holds the window");

    fixture.host.unload(TOAST_OWNER).unwrap();
    assert!(fixture.toasts.load_full().entries.is_empty());
    fixture.host.collect_garbage_for_test().unwrap();
    assert!(
        matches!(window.try_recv(), Ok(WinCommand::Close)),
        "on_close was released and collected without running"
    );
}

#[test]
fn toast_without_renderer_returns_no_ui_error() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let actions = host.ui_action_rx();
    host.load_source(TOAST_OWNER, NO_RENDERER_SOURCE).unwrap();
    let notice = actions
        .try_iter()
        .find_map(|action| match action {
            UiAction::Notice { text, .. } => Some(text),
            _ => None,
        })
        .expect("load reported the toast result");
    assert_eq!(notice, NO_UI_ERR);
}

#[test]
fn closed_toast_methods_error() {
    let fixture = ToastFixture::with_toasty();
    fixture.run(OPEN_CMD);
    let id = fixture.only_toast().id;
    fixture.run(CLOSE_CMD);
    assert_eq!(
        fixture.notices_until(CLOSED_BY_CLOSE),
        [CLOSE_RETURNED, CLOSED_BY_CLOSE]
    );

    fixture.run(UPDATE_CMD);
    fixture.run(CLOSE_CMD);
    fixture.run(ID_CMD);
    let id = id.to_string();
    assert_eq!(
        fixture.settled_notices(),
        [TOAST_CLOSED, TOAST_CLOSED, id.as_str()]
    );
}

#[test_case("{ body = 'x', colour = 'red' }", UNKNOWN_TOAST_KEY_ERR ; "unknown_key")]
#[test_case("{ body = 'x', on_clos = function() end }", UNKNOWN_TOAST_CALLBACK_ERR ; "unknown_callback_key")]
#[test_case("{ body = 'x', scope = { sesion = 's' } }", TOAST_SCOPE_PATH_ERR ; "nested_field_path")]
#[test_case("{ body = 'x', on_close = 1 }", ON_CLOSE_TYPE_ERR ; "on_close_not_a_function")]
#[test_case("{ title = 't' }", BODY_REQUIRED ; "missing_body")]
fn toast_spec_rejects_bad_fields(spec: &str, expected: &str) {
    let lua = Lua::new();
    let ui = create_ui_table(&lua, None, Arc::from(TOAST_OWNER), None).unwrap();
    lua.globals().set("ui", ui).unwrap();
    let error = lua
        .load(format!("ui.toast({spec})"))
        .exec()
        .unwrap_err()
        .to_string();
    assert!(error.contains(expected), "{error}");
}

const VIEW_READER: &str = "view_reader";
/// Every view read a plugin can make without an agent, one result each.
const HEADLESS_VIEW_READS: &str = r#"
local results = {}
for _, read in ipairs({ makima.ui.session_view, makima.ui.session_views, makima.ui.agent_views }) do
  local views, err = read()
  table.insert(results, tostring(views) .. ":" .. tostring(err))
end
makima.notify(table.concat(results, "|"))
"#;
const VIEW_READS: usize = 3;
const UI_COMMAND: &str = "/ui";
const WINDOWS: &str = "windows";

#[test]
fn headless_view_reads_error() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let actions = host.ui_action_rx();
    host.load_source(VIEW_READER, HEADLESS_VIEW_READS).unwrap();
    let notice = actions
        .try_iter()
        .find_map(|action| match action {
            UiAction::Notice { text, .. } => Some(text),
            _ => None,
        })
        .expect("load reported the view reads");
    assert_eq!(
        notice,
        vec![format!("nil:{NO_UI_ERR}"); VIEW_READS].join("|")
    );
}

/// A client can only show windows that it draws, whatever the others show.
#[test_case(false, WINDOWS ; "a_client_with_windows")]
#[test_case(true, NO_UI_ERR ; "a_client_without")]
fn a_command_sees_the_ui_of_whoever_ran_it(text_only: bool, expected: &str) {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let source = format!(
        r#"makima.api.register_command({{
            name = "{UI_COMMAND}", tui_only = false,
            handler = function()
                local views, err = makima.ui.session_views()
                return views and "{WINDOWS}" or err
            end,
        }})"#
    );
    host.load_source(VIEW_READER, &source).unwrap();
    host.event_handle().publish_views(ViewSnapshot::default());
    let registry = host.command_registry();
    let target = registry.bind_target(TargetCapabilities::ALL, Arc::new(DetachedCommandHost));
    let client = CommandClient { seat: 1, text_only };
    let ran = registry.dispatch_input_with_admission(&target, UI_COMMAND.into(), Arc::new(client));
    let InputDispatch::Dispatched(CommandOutcome::FrontendFeedback(reply)) = smol::block_on(ran)
    else {
        panic!("the command did not reply");
    };
    assert_eq!(reply.to_string(), expected);
}
