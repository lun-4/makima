use super::*;
use makima_agent::SubmitWhen;
use makima_highlight::StyledSegment;
use mlua::Lua;
use test_case::test_case;

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const ORANGE_HEX: &str = "#ff8000";

#[test_case("show_all_thinking", BuiltinAction::ShowAllThinking ; "show")]
#[test_case("collapse_all_thinking", BuiltinAction::CollapseAllThinking ; "collapse")]
fn thinking_action_sends_builtin(name: &str, expected: BuiltinAction) {
    let lua = Lua::new();
    let (tx, rx) = flume::unbounded();
    assert_eq!(action(&lua, tx, name.into()).unwrap(), (Some(true), None));
    assert!(matches!(rx.try_recv(), Ok(UiAction::Builtin(actual)) if actual == expected));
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

fn footer_entry(lua: &Lua, key: &str, label: &str) -> Table {
    let t = lua.create_table().unwrap();
    t.raw_set(1, key).unwrap();
    t.raw_set(2, label).unwrap();
    t
}

#[test]
fn parse_footer_missing_returns_empty() {
    let lua = Lua::new();
    let tbl = lua.create_table().unwrap();
    assert!(parse_footer(&tbl).unwrap().is_empty());
}

#[test]
fn parse_footer_non_table_value_returns_empty() {
    let lua = Lua::new();
    let tbl = lua.create_table().unwrap();
    tbl.raw_set("footer", "not a table").unwrap();
    assert!(parse_footer(&tbl).unwrap().is_empty());
}

#[test]
fn parse_footer_preserves_entry_order() {
    let lua = Lua::new();
    let tbl = lua.create_table().unwrap();
    let entries = lua.create_table().unwrap();
    entries.raw_set(1, footer_entry(&lua, "q", "quit")).unwrap();
    entries.raw_set(2, footer_entry(&lua, "j", "down")).unwrap();
    entries.raw_set(3, footer_entry(&lua, "k", "up")).unwrap();
    tbl.raw_set("footer", entries).unwrap();

    let parsed = parse_footer(&tbl).unwrap();
    assert_eq!(
        parsed,
        vec![
            ("q".into(), "quit".into()),
            ("j".into(), "down".into()),
            ("k".into(), "up".into()),
        ]
    );
}

#[test]
fn parse_footer_missing_label_errors() {
    let lua = Lua::new();
    let tbl = lua.create_table().unwrap();
    let entries = lua.create_table().unwrap();
    let one_elem = lua.create_table().unwrap();
    one_elem.raw_set(1, "q").unwrap();
    entries.raw_set(1, one_elem).unwrap();
    tbl.raw_set("footer", entries).unwrap();

    assert!(parse_footer(&tbl).is_err());
}

#[test]
fn parse_footer_non_string_element_errors() {
    let lua = Lua::new();
    let tbl = lua.create_table().unwrap();
    let entries = lua.create_table().unwrap();
    let bad = lua.create_table().unwrap();
    bad.raw_set(1, "q").unwrap();
    bad.raw_set(2, lua.create_table().unwrap()).unwrap();
    entries.raw_set(1, bad).unwrap();
    tbl.raw_set("footer", entries).unwrap();

    assert!(parse_footer(&tbl).is_err());
}

fn lua_table(lua: &Lua, source: &str) -> Table {
    lua.load(format!("return {source}")).eval().unwrap()
}

fn field_table(lua: &Lua, key: &str, value: Option<&str>) -> Table {
    let table = lua.create_table().unwrap();
    table.raw_set(key, value).unwrap();
    table
}

#[test_case("{ width = 42 }", Some(Dimension::Abs(42)) ; "numeric_is_abs")]
#[test_case(r#"{ width = "0%" }"#, Some(Dimension::Percent(0)) ; "zero_percent")]
#[test_case(r#"{ width = "50%" }"#, Some(Dimension::Percent(50)) ; "half_percent")]
#[test_case(r#"{ width = "100%" }"#, Some(Dimension::Percent(100)) ; "full_percent")]
#[test_case(r#"{ width = "200%" }"#, Some(Dimension::Percent(200)) ; "over_hundred_accepted")]
#[test_case("{}", None ; "missing_key")]
#[test_case(r#"{ width = "abc" }"#, None ; "non_numeric_string")]
#[test_case(r#"{ width = "xx%" }"#, None ; "malformed_percent")]
fn try_parse_dimension_cases(source: &str, expected: Option<Dimension>) {
    let lua = Lua::new();
    assert_eq!(
        try_parse_dimension(&lua_table(&lua, source), "width"),
        expected
    );
}

#[test_case("{}", Dimension::Percent(60) ; "missing_key")]
#[test_case(r#"{ width = "garbage" }"#, Dimension::Abs(80) ; "invalid_value")]
fn parse_dimension_falls_back_to_default(source: &str, default: Dimension) {
    let lua = Lua::new();
    assert_eq!(
        parse_dimension(&lua_table(&lua, source), "width", default),
        default
    );
}

#[test_case(Some("NW"), Anchor::NW ; "nw")]
#[test_case(Some("NE"), Anchor::NE ; "ne")]
#[test_case(Some("SW"), Anchor::SW ; "sw")]
#[test_case(Some("SE"), Anchor::SE ; "se")]
#[test_case(Some("garbage"), Anchor::NW ; "invalid_falls_back_to_default")]
#[test_case(None, Anchor::default() ; "missing_uses_default")]
fn parse_anchor_cases(input: Option<&str>, expected: Anchor) {
    let lua = Lua::new();
    assert_eq!(parse_anchor(&field_table(&lua, "anchor", input)), expected);
}

#[test_case(Some("none"), Border::None ; "none")]
#[test_case(Some("single"), Border::Single ; "single")]
#[test_case(Some("double"), Border::Double ; "double")]
#[test_case(Some("rounded"), Border::Rounded ; "rounded")]
#[test_case(Some("garbage"), Border::Rounded ; "invalid_falls_back_to_default")]
#[test_case(None, Border::default() ; "missing_uses_default")]
fn parse_border_cases(input: Option<&str>, expected: Border) {
    let lua = Lua::new();
    assert_eq!(parse_border(&field_table(&lua, "border", input)), expected);
}

#[test_case(None, TitlePos::default() ; "missing_uses_default")]
#[test_case(Some("left"), TitlePos::Left ; "left")]
#[test_case(Some("center"), TitlePos::Center ; "center")]
#[test_case(Some("right"), TitlePos::Right ; "right")]
#[test_case(Some("garbage"), TitlePos::Left ; "invalid_falls_back_to_default")]
fn parse_title_pos_cases(input: Option<&str>, expected: TitlePos) {
    let lua = Lua::new();
    assert_eq!(
        parse_title_pos(&field_table(&lua, "title_pos", input)),
        expected
    );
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
    let result = segments_to_lua_lines(&lua, &[]).unwrap();
    assert_eq!(result.len().unwrap(), 0);
}

#[test]
fn segments_to_lua_lines_shape_and_fg_hex() {
    let lua = Lua::new();
    let lines = vec![vec![seg("fn ", true), seg("main", false)]];
    let result = segments_to_lua_lines(&lua, &lines).unwrap();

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
    let result = segments_to_lua_lines(&lua, &lines).unwrap();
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
const STYLE_ITALIC: &str = "italic";
const STYLE_STRIKE: &str = "strikethrough";
const STYLE_TABLE_BORDER: &str = "table_border";
const MD_WIDTH: u16 = 80;

fn render_markdown(lua: &Lua, input: &str) -> Table {
    let lines = makima_markdown::render::render(input, MD_WIDTH);
    markdown_lines_to_lua(lua, &lines).unwrap()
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
    let result = segments_to_lua_lines(&lua, &lines).unwrap();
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
    let result = segments_to_lua_lines(&lua, &lines).unwrap();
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
fn span_style_to_lua_highlight() {
    let lua = Lua::new();
    for (bold, italic, underline) in [(true, false, false), (true, true, true)] {
        let span = makima_markdown::render::Span {
            text: "tok".into(),
            style: makima_markdown::render::StyleToken::Highlight {
                fg: (255, 128, 0),
                bold,
                italic,
                underline,
            },
            emphasis: makima_markdown::Emphasis::default(),
        };
        let val = span_style_to_lua(&lua, &span).unwrap();
        let tbl = match val {
            mlua::Value::Table(t) => t,
            other => panic!("expected table, got {other:?}"),
        };
        assert_eq!(tbl.get::<String>("fg").unwrap(), ORANGE_HEX);
        assert_eq!(tbl.get::<bool>("bold").unwrap(), bold);
        assert_eq!(
            tbl.get::<Option<bool>>("italic").unwrap().unwrap_or(false),
            italic
        );
        assert_eq!(
            tbl.get::<Option<bool>>("underline")
                .unwrap()
                .unwrap_or(false),
            underline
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
fn status_content_store_orders_plugins_and_tracks_changes() {
    let mut store = StatusContentStore::new();
    assert!(store.set(
        Arc::from("zzz"),
        vec![crate::api::util::command::StatusEntry {
            text: "z".into(),
            style: "muted".into(),
            click: None
        }]
    ));
    assert!(store.set(
        Arc::from("aaa"),
        vec![crate::api::util::command::StatusEntry {
            text: "a".into(),
            style: "accent".into(),
            click: None
        }]
    ));
    assert!(!store.set(
        Arc::from("aaa"),
        vec![crate::api::util::command::StatusEntry {
            text: "a".into(),
            style: "accent".into(),
            click: None
        }]
    ));

    let entries = store.snapshot_entries();
    assert_eq!(entries[0].0.as_ref(), "aaa");
    assert_eq!(entries[1].0.as_ref(), "zzz");
    assert!(store.clear_plugin("aaa"));
    assert!(!store.clear_plugin("aaa"));
    assert_eq!(store.snapshot_entries()[0].0.as_ref(), "zzz");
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

#[test]
fn status_content_api_validates_strings_and_owns_plugin_entry() {
    let lua = Lua::new();
    lua.set_app_data(StatusContentStore::new());
    let (writer, reader) = StatusContentWriter::new();
    lua.set_app_data(writer);
    let ui = create_ui_table(&lua, None, Arc::from("plug"), None).unwrap();
    let other_ui = create_ui_table(&lua, None, Arc::from("other"), None).unwrap();
    lua.globals().set("ui", ui).unwrap();
    lua.globals().set("other_ui", other_ui).unwrap();

    lua.load(r#"ui.set_status_content({ { "ready", "success" } })"#)
        .exec()
        .unwrap();
    let snapshot = reader.load_full();
    assert_eq!(snapshot.generation, 1);
    assert_eq!(snapshot.entries[0].0.as_ref(), "plug");
    assert_eq!(
        snapshot.entries[0].1[0],
        crate::api::util::command::StatusEntry {
            text: "ready".into(),
            style: "success".into(),
            click: None
        }
    );

    lua.load(r#"ui.set_status_content({ { "ready", "success" } })"#)
        .exec()
        .unwrap();
    assert_eq!(reader.load_full().generation, 1);

    for source in [
        r#"ui.set_status_content({ { 1, "success" } })"#,
        r#"ui.set_status_content({ { "ready", false } })"#,
    ] {
        assert!(lua.load(source).exec().is_err(), "{source}");
    }
    lua.load(r#"ui.set_status_content(nil)"#).exec().unwrap();

    lua.load(r#"other_ui.set_status_content({ { "other", "muted" } })"#)
        .exec()
        .unwrap();
    lua.load("ui.set_status_content({})").exec().unwrap();
    let snapshot = reader.load_full();
    assert_eq!(snapshot.generation, 3);
    assert_eq!(snapshot.entries.len(), 1);
    assert_eq!(snapshot.entries[0].0.as_ref(), "other");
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
