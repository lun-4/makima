use std::collections::HashSet;
use std::sync::Arc;

use makima_agent::test_util::MockBackend;
use makima_agent::tools::ToolRegistry;
use makima_agent::{AgentLimits, AgentManagerHandle, SpanStyle};
use mlua::Lua;
use test_case::test_case;

use super::*;
use crate::PluginHost;
use crate::agent_autocmd::AGENT_CLOSED_EVENT;
use crate::agent_errors::AgentApiError;
use crate::api::ui::toast::TOAST_NOT_OWNED;
use crate::api::ui::{UNKNOWN_ANCHOR_ERR, create_ui_table};
use crate::api::util::command::{
    BuiltinAction, ProviderUsageInvalidation, ProviderUsageSnapshot, UiAction, WinCommand,
};
use crate::bundle::BUNDLE;
use crate::runtime::{DelegatedTool, TaskScope, lock_cell};
use crate::test_support::{HANG_GUARD, PluginHostTestExt, poll_until};

const OWNER: &str = "owner";
const OTHER: &str = "other";
const ITEM: &str = r#"{ bar = "bottom", side = "right", order = 1, content = "x" }"#;
const ITEM_ID: &str = "item";
const MISSING_ID: &str = "missing";
const PROBE_EVENT: &str = "BarProbe";
const SESSION_ID: &str = "session";
const SET_OK: &str = "true|nil";
const BAR_AUTHORITY_REQUIRED: &str = AgentApiError::BarAuthorityRequired.message();
const MISSING_BAR_ERR: &str = "missing field `bar`";
const BAD_BAR_ERR: &str = "bar: unknown variant `middle`";
const BAD_TRUNCATE_ERR: &str = "truncate: unknown variant `middle`";
const BAD_MIN_WIDTH_ERR: &str = "min_width: invalid value";
const UNKNOWN_KEY_ERR: &str = "unknown field `colour`";
const UNKNOWN_CALLBACK_ERR: &str = "unknown field `on_clik`";
const BAD_SCOPE_ERR: &str = "scope: unknown variant `sesion`";
const BAD_SPAN_ERR: &str = "content[0][0]: invalid type";
const NOT_A_TABLE_ERR: &str = "bar item";

/// A plugin whose item's `on_click` alone holds a window, so the window
/// closes once that callback is released and collected.
const HELD_WINDOW_SOURCE: &str = r#"
do
  local win
  win = makima.ui.open_win(makima.ui.buf(), {})
  assert(makima.ui.bar.set("held", {
    bar = "bottom", side = "left", order = 1, content = "held",
    on_click = function() win:set_cursor(2) end,
  }))
end
"#;

/// Sets an item scoped to the agent of each `BarProbe` event, whose
/// `on_click` alone holds a window, and one global item.
const AGENT_ITEM_SOURCE: &str = r#"
makima.api.create_autocmd("BarProbe", {
  callback = function(ev)
    local win
    win = makima.ui.open_win(makima.ui.buf(), {})
    assert(makima.ui.bar.update({
      agent = {
        bar = "bottom", side = "right", order = 1, content = "agent",
        scope = { agent = assert(ev.agent:ref()) },
        on_click = function() win:set_cursor(2) end,
      },
      global = { bar = "top", side = "left", order = 1, content = "global" },
    }))
  end,
})
"#;

/// The old copy: `a`, plus `b` and `c`; only `b`'s `on_click` holds a window.
const OLD_COPY_SOURCE: &str = r#"
local win
win = makima.ui.open_win(makima.ui.buf(), {})
assert(makima.ui.bar.update({
  a = { bar = "bottom", side = "left", order = 1, content = "a" },
  b = {
    bar = "bottom", side = "left", order = 2, content = "b",
    on_click = function() win:set_cursor(2) end,
  },
  c = { bar = "bottom", side = "left", order = 3, content = "c" },
}))
"#;

/// The new copy sets `a` exactly as the old one did, so only the drop
/// publishes.
const NEW_COPY_SOURCE: &str = r#"
assert(makima.ui.bar.set("a", { bar = "bottom", side = "left", order = 1, content = "a" }))
"#;

/// A copy that clears `a`, replaces `b`, adds `d`, then fails. Its
/// `on_click`s alone hold its window.
const FAILED_COPY_SOURCE: &str = r#"
local win
win = makima.ui.open_win(makima.ui.buf(), {})
assert(makima.ui.bar.update({
  a = false,
  b = {
    bar = "top", side = "right", order = 9, content = "failed b",
    on_click = function() win:set_cursor(2) end,
  },
  d = {
    bar = "top", side = "right", order = 9, content = "d",
    on_click = function() win:set_cursor(2) end,
  },
}))
error("the load fails")
"#;
const LIVE_CLICKABLE_ID: &str = "b";

const USAGE_ITEM_SOURCE: &str = r#"
makima.usage.on_change(function(snapshot)
  local ok, err = makima.ui.bar.set("usage", {
    bar = "bottom", side = "right", order = 1, provider_scoped = true,
    content = { { snapshot.status, "status_dim" } },
  })
  makima.notify(tostring(ok) .. "|" .. tostring(err))
end)
"#;

/// The item appears only after the callback has suspended, so it reaches
/// the reader from inside the task.
const AUTOCMD_ITEM_SOURCE: &str = r#"
makima.api.create_autocmd("BarProbe", {
  callback = function()
    makima.async.sleep(0)
    assert(makima.ui.bar.set("late", { bar = "top", side = "right", order = 1, content = "late" }))
  end,
})
"#;

/// Opens a toast and shares its handle with other plugins.
const SHARED_TOAST_SOURCE: &str = r#"
makima.store.register("bar_click_toast", "shared", { toast = assert(makima.ui.toast({ body = "other" })) })
"#;

/// An item whose `on_click` tries to close the shared toast and reports
/// the result.
const FOREIGN_CLOSE_SOURCE: &str = r#"
assert(makima.ui.bar.set("closer", {
  bar = "bottom", side = "left", order = 1, content = "closer",
  on_click = function()
    local ok, err = makima.store.collect("bar_click_toast").shared.toast:close()
    makima.notify(tostring(ok) .. "|" .. tostring(err))
  end,
}))
"#;

/// An item that reports the span each click names.
const SPAN_CLICK_SOURCE: &str = r#"
assert(makima.ui.bar.set("spans", {
  bar = "top", side = "left", order = 1, content = { { text = "x", id = "seg" } },
  on_click = function(span) makima.notify(tostring(span)) end,
}))
"#;

fn bare_lua(plugins: &[&str]) -> (Lua, BarReader) {
    ui_lua(plugins, None)
}

fn ui_lua(plugins: &[&str], actions: Option<flume::Sender<UiAction>>) -> (Lua, BarReader) {
    let lua = Lua::new();
    let (writer, reader) = BarWriter::new();
    lua.set_app_data(BarStore::new(writer));
    for plugin in plugins {
        let ui = create_ui_table(&lua, actions.clone(), Arc::from(*plugin), None).unwrap();
        lua.globals().set(*plugin, ui).unwrap();
    }
    (lua, reader)
}

fn call(lua: &Lua, source: &str) -> Pair<bool> {
    lua.load(source).eval().unwrap()
}

fn ids(reader: &BarReader) -> Vec<(String, String)> {
    reader
        .load_full()
        .items
        .iter()
        .map(|entry| (entry.plugin.to_string(), entry.id.clone()))
        .collect()
}

fn owned(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(plugin, id)| ((*plugin).to_owned(), (*id).to_owned()))
        .collect()
}

fn usage_snapshot() -> ProviderUsageSnapshot {
    ProviderUsageSnapshot {
        provider_id: "provider:1:0".into(),
        provider: "Provider".into(),
        model: "model".into(),
        status: "loading".into(),
        limits: Vec::new(),
        plan: None,
        error: None,
    }
}

/// The command channel of the next window a plugin opens.
fn opened_window(actions: &flume::Receiver<UiAction>) -> flume::Receiver<WinCommand> {
    loop {
        if let UiAction::OpenWin { cmd_rx, .. } = actions.recv_timeout(HANG_GUARD).unwrap() {
            return cmd_rx;
        }
    }
}

fn next_notice(actions: &flume::Receiver<UiAction>) -> String {
    loop {
        if let UiAction::Notice { text, .. } = actions.recv_timeout(HANG_GUARD).unwrap() {
            return text;
        }
    }
}

#[test]
fn bar_set_accepts_every_field() {
    let (lua, reader) = bare_lua(&[OWNER]);
    let source = format!(
        r##"return {OWNER}.bar.set("{ITEM_ID}", {{
            bar = "top", side = "left", order = -2, style = "accent", priority = 7,
            shrink_priority = 4, over_tasks = true, shorter = {{ "a", {{ {{ text = "b" }} }} }},
            truncate = "start", min_width = 3, pinned = true, scope = {{ session = "s1" }},
            provider_scoped = true, on_click = function() end,
            content = {{
                {{ "a" }}, {{ "b", "#ff0000" }}, {{ spinner = true }},
                {{ countdown_to = 5, style = "warning" }}, {{ elapsed_since = 9 }},
                {{ text = "c", id = "seg", bold = true, dim = true }},
            }},
        }})"##
    );
    assert_eq!(call(&lua, &source), (Some(true), None));
    let snapshot = reader.load_full();
    let [entry] = &snapshot.items[..] else {
        panic!("{snapshot:?}");
    };
    let accent = SpanStyle::Named("accent".into());
    let span = |kind, style: &SpanStyle| BarSpan {
        kind,
        style: style.clone(),
        bold: false,
        dim: false,
        id: None,
    };
    assert_eq!(
        entry.item,
        BarItem {
            bar: BarRow::Top,
            side: BarSide::Left,
            order: -2,
            content: vec![
                span(BarSpanKind::Text("a".into()), &accent),
                span(
                    BarSpanKind::Text("b".into()),
                    &SpanStyle::Named("#ff0000".into())
                ),
                span(BarSpanKind::Spinner, &accent),
                span(
                    BarSpanKind::CountdownTo(5),
                    &SpanStyle::Named("warning".into())
                ),
                span(BarSpanKind::ElapsedSince(9), &accent),
                BarSpan {
                    bold: true,
                    dim: true,
                    id: Some("seg".into()),
                    ..span(BarSpanKind::Text("c".into()), &accent)
                },
            ],
            shorter: vec![
                vec![span(BarSpanKind::Text("a".into()), &accent)],
                vec![span(BarSpanKind::Text("b".into()), &accent)],
            ],
            priority: 7,
            shrink_priority: Some(4),
            truncate: Some(BarTruncate::Start),
            min_width: 3,
            pinned: true,
            over_tasks: true,
            scope: BarScope::Session("s1".into()),
            provider_scoped: true,
        }
    );
    assert!(entry.clickable);
}

/// A control character takes a column when measured but none when drawn, so
/// none reaches the bar.
#[test_case(r#""a\nb""# ; "plain")]
#[test_case(r#"{ { "a\nb" } }"# ; "positional_span")]
#[test_case(r#"{ { text = "a\nb" } }"# ; "keyed_span")]
fn control_characters_show_as_spaces(content: &str) {
    let (lua, reader) = bare_lua(&[OWNER]);
    let source = format!(
        r#"return {OWNER}.bar.set("{ITEM_ID}", {{
            bar = "top", side = "left", order = 1, content = {content},
        }})"#
    );
    assert_eq!(call(&lua, &source), (Some(true), None));
    let shown = &reader.load_full().items[0].item.content[0].kind;
    assert_eq!(*shown, BarSpanKind::Text("a b".into()));
}

#[test_case(r#"{ side = "right", order = 1, content = "x" }"#, MISSING_BAR_ERR ; "missing_field")]
#[test_case(r#"{ bar = "middle", side = "right", order = 1, content = "x" }"#, BAD_BAR_ERR ; "bad_variant")]
#[test_case(r#"{ bar = "top", side = "right", order = 1, content = "x", truncate = "middle" }"#, BAD_TRUNCATE_ERR ; "bad_truncate")]
#[test_case(r#"{ bar = "top", side = "right", order = 1, content = "x", min_width = -1 }"#, BAD_MIN_WIDTH_ERR ; "negative_min_width")]
#[test_case(r#"{ bar = "top", side = "right", order = 1, content = "x", colour = "red" }"#, UNKNOWN_KEY_ERR ; "unknown_key")]
#[test_case(r#"{ bar = "top", side = "right", order = 1, content = "x", on_clik = function() end }"#, UNKNOWN_CALLBACK_ERR ; "unknown_callback_key")]
#[test_case(r#"{ bar = "top", side = "right", order = 1, content = "x", on_click = 1 }"#, ON_CLICK_TYPE_ERR ; "on_click_not_a_function")]
#[test_case(r#"{ bar = "top", side = "right", order = 1, content = "x", scope = { sesion = "s" } }"#, BAD_SCOPE_ERR ; "nested_scope_path")]
#[test_case(r#"{ bar = "top", side = "right", order = 1, content = "x", scope = { agent = "a", session = "s" } }"#, AGENT_SCOPE_KEYS_ERR ; "agent_scope_with_other_keys")]
#[test_case(r#"{ bar = "top", side = "right", order = 1, content = { { 1 } } }"#, BAD_SPAN_ERR ; "span_path")]
#[test_case(r#"{ bar = "top", side = "right", order = 1, content = { { spinner = true, elapsed_since = 1 } } }"#, SPAN_KIND_ERR ; "two_span_kinds")]
#[test_case(r#""x""#, NOT_A_TABLE_ERR ; "not_a_table")]
fn bar_set_validates_and_names_field(item: &str, expected: &str) {
    let (lua, reader) = bare_lua(&[OWNER]);
    let (ok, err) = call(
        &lua,
        &format!("return {OWNER}.bar.set('{ITEM_ID}', {item})"),
    );
    let err = err.unwrap();
    assert!(ok.is_none() && err.contains(expected), "{err}");
    assert_eq!(reader.load_full().generation, 0);
}

#[test]
fn bar_items_keyed_and_cleared_per_plugin() {
    let (lua, reader) = bare_lua(&[OWNER, OTHER]);
    for plugin in [OWNER, OTHER] {
        let source = format!("return {plugin}.bar.set('{ITEM_ID}', {ITEM})");
        assert_eq!(call(&lua, &source), (Some(true), None));
    }
    let source = format!("return {OTHER}.bar.set('second', {ITEM})");
    assert_eq!(call(&lua, &source), (Some(true), None));
    assert_eq!(
        ids(&reader),
        owned(&[(OTHER, ITEM_ID), (OTHER, "second"), (OWNER, ITEM_ID)])
    );
    let handles: HashSet<u32> = reader
        .load_full()
        .items
        .iter()
        .map(|entry| entry.handle)
        .collect();
    assert_eq!(handles.len(), 3);

    let source = format!("return {OWNER}.bar.clear('{ITEM_ID}')");
    assert_eq!(call(&lua, &source), (Some(true), None));
    assert_eq!(ids(&reader), owned(&[(OTHER, ITEM_ID), (OTHER, "second")]));

    let source = format!("return {OTHER}.bar.clear()");
    assert_eq!(call(&lua, &source), (Some(true), None));
    assert!(reader.load_full().items.is_empty());
}

#[test]
fn bar_set_keeps_the_handle_of_a_replaced_item() {
    let (lua, reader) = bare_lua(&[OWNER]);
    call(
        &lua,
        &format!("return {OWNER}.bar.set('{ITEM_ID}', {ITEM})"),
    );
    let first = Arc::clone(&reader.load_full().items[0]);
    let replaced =
        r#"{ bar = "top", side = "left", order = 2, content = "y", on_click = function() end }"#;
    call(
        &lua,
        &format!("return {OWNER}.bar.set('{ITEM_ID}', {replaced})"),
    );
    let second = Arc::clone(&reader.load_full().items[0]);
    assert_eq!(first.handle, second.handle);
    assert!(!first.clickable && second.clickable);
    assert!(click_callback(&lua, second.handle).is_some());

    call(
        &lua,
        &format!("return {OWNER}.bar.set('{ITEM_ID}', {ITEM})"),
    );
    assert!(click_callback(&lua, second.handle).is_none());
}

#[test]
fn bar_update_publishes_once() {
    let (lua, reader) = bare_lua(&[OWNER]);
    let source = format!("return {OWNER}.bar.update({{ a = {ITEM}, b = {ITEM}, c = {ITEM} }})");
    assert_eq!(call(&lua, &source), (Some(true), None));
    let snapshot = reader.load_full();
    assert_eq!((snapshot.generation, snapshot.items.len()), (1, 3));

    let changed = r#"{ bar = "top", side = "right", order = 1, content = "changed" }"#;
    let source = format!("return {OWNER}.bar.update({{ a = false, b = {changed}, c = {ITEM} }})");
    assert_eq!(call(&lua, &source), (Some(true), None));
    let snapshot = reader.load_full();
    assert_eq!((snapshot.generation, snapshot.items.len()), (2, 2));

    for unchanged in [
        format!("return {OWNER}.bar.update({{ c = {ITEM} }})"),
        format!("return {OWNER}.bar.clear('a')"),
    ] {
        assert_eq!(call(&lua, &unchanged), (Some(true), None));
        assert_eq!(reader.load_full().generation, 2, "{unchanged}");
    }
    assert_eq!(
        call(&lua, &format!("return {OWNER}.bar.clear()")),
        (Some(true), None)
    );
    assert_eq!(reader.load_full().generation, 3);
}

#[test]
fn bar_update_is_atomic() {
    let (lua, reader) = bare_lua(&[OWNER]);
    call(&lua, &format!("return {OWNER}.bar.set('kept', {ITEM})"));
    let before = reader.load_full();
    let bad = r#"{ bar = "middle", side = "right", order = 1, content = "x" }"#;
    let source =
        format!("return {OWNER}.bar.update({{ kept = false, added = {ITEM}, broken = {bad} }})");
    let (ok, err) = call(&lua, &source);
    let err = err.unwrap();
    assert!(ok.is_none(), "{err}");
    assert!(err.starts_with(&format!("broken: {BAD_BAR_ERR}")), "{err}");
    assert!(Arc::ptr_eq(&before, &reader.load_full()));
}

#[test]
fn bar_set_refuses_delegated_and_id_string_agent() {
    let (lua, reader) = bare_lua(&[OWNER]);
    let agent_id = AgentId::generate();
    let source = format!(
        r#"return {OWNER}.bar.set('{ITEM_ID}', {{
            bar = "top", side = "right", order = 1, content = "x", scope = {{ agent = "{agent_id}" }},
        }})"#
    );
    let (ok, err) = call(&lua, &source);
    assert_eq!((ok, err.as_deref()), (None, Some(AGENT_SCOPE_ERR)));

    let scope = TaskScope::detached(&lua);
    lock_cell(scope.handle()).delegated_tool = Some(DelegatedTool { session: None });
    for source in [
        format!("return {OWNER}.bar.set('{ITEM_ID}', {ITEM})"),
        format!("return {OWNER}.bar.update({{ {ITEM_ID} = {ITEM} }})"),
        format!("return {OWNER}.bar.clear()"),
    ] {
        let (ok, err) = call(&lua, &source);
        assert_eq!(
            (ok, err.as_deref()),
            (None, Some(BAR_AUTHORITY_REQUIRED)),
            "{source}"
        );
    }
    drop(scope);
    assert_eq!(reader.load_full().generation, 0);
}

#[test]
fn bar_unload_clears_items() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let reader = host.bar_reader();
    let actions = host.ui_action_rx();
    host.load_source(OWNER, HELD_WINDOW_SOURCE).unwrap();
    host.load_source(
        OTHER,
        &format!("assert(makima.ui.bar.set('{ITEM_ID}', {ITEM}))"),
    )
    .unwrap();
    let window = opened_window(&actions);
    host.collect_garbage_for_test().unwrap();
    assert!(window.is_empty(), "the item's on_click holds the window");

    host.unload(OWNER).unwrap();
    assert_eq!(ids(&reader), owned(&[(OTHER, ITEM_ID)]));
    host.collect_garbage_for_test().unwrap();
    assert!(
        matches!(window.try_recv(), Ok(WinCommand::Close)),
        "on_click was released and collected"
    );
}

/// How the frontend reports that the agent's chat went away.
enum ChatEnd {
    Chat,
    Session,
}

/// An agent's items outlive the agent: its chat stays on screen after it
/// stops. They go, click keys and all, when the frontend closes the chat or
/// the session that held it.
#[test_case(ChatEnd::Chat ; "chat_closed")]
#[test_case(ChatEnd::Session ; "session_closed")]
fn chat_closed_drops_agent_items_and_keys(end: ChatEnd) {
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root = smol::block_on(manager.create_root(Vec::new(), None, Box::new(MockBackend::STRICT)))
        .unwrap();
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let reader = host.bar_reader();
    let actions = host.ui_action_rx();
    host.load_source(OWNER, AGENT_ITEM_SOURCE).unwrap();
    let events = host.event_handle();

    events.fire_agent_autocmd(PROBE_EVENT, root.clone(), serde_json::json!({}));
    let window = opened_window(&actions);
    poll_until("agent item published", || {
        (reader.load_full().items.len() == 2).then_some(())
    });
    let agent_item = reader
        .load_full()
        .items
        .iter()
        .find(|entry| entry.id == "agent")
        .map(Arc::clone)
        .unwrap();
    assert_eq!(agent_item.item.scope, BarScope::Agent(root.id()));
    host.collect_garbage_for_test().unwrap();
    assert!(window.is_empty(), "the item's on_click holds the window");

    events.fire_agent_autocmd(AGENT_CLOSED_EVENT, root.clone(), serde_json::json!({}));
    host.wait_for_worker_barrier_for_test();
    assert_eq!(
        ids(&reader),
        owned(&[(OWNER, "agent"), (OWNER, "global")]),
        "the stopped agent's chat keeps its items"
    );

    match end {
        ChatEnd::Chat => events.chat_closed(root.id()),
        ChatEnd::Session => events.session_closed(SESSION_ID.into(), vec![root.id()]),
    }
    host.wait_for_worker_barrier_for_test();
    assert_eq!(ids(&reader), owned(&[(OWNER, "global")]));
    host.collect_garbage_for_test().unwrap();
    assert!(
        matches!(window.try_recv(), Ok(WinCommand::Close)),
        "on_click was released and collected"
    );
    assert!(
        smol::block_on(manager.shutdown(HANG_GUARD))
            .timed_out
            .is_empty()
    );
}

#[test]
fn usage_on_change_can_set_bar_item() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let reader = host.bar_reader();
    let actions = host.ui_action_rx();
    host.load_source(OWNER, USAGE_ITEM_SOURCE).unwrap();
    assert!(
        host.event_handle()
            .provider_usage_changed(usage_snapshot(), None)
    );
    assert_eq!(next_notice(&actions), SET_OK);
    let snapshot = reader.load_full();
    let [entry] = &snapshot.items[..] else {
        panic!("{snapshot:?}");
    };
    assert!(entry.item.provider_scoped);
}

#[test]
fn usage_ack_generation_includes_on_change_items() {
    const INVALIDATION: ProviderUsageInvalidation = ProviderUsageInvalidation(1);
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let reader = host.bar_reader();
    let actions = host.ui_action_rx();
    host.load_source(OWNER, USAGE_ITEM_SOURCE).unwrap();
    host.event_handle()
        .provider_usage_changed(usage_snapshot(), Some(INVALIDATION));
    let ack = loop {
        if let UiAction::ProviderUsageAck(ack) = actions.recv_timeout(HANG_GUARD).unwrap() {
            break ack;
        }
    };
    assert_eq!(ack.invalidation, INVALIDATION);
    let snapshot = reader.load_full();
    assert_eq!(snapshot.generation, ack.bar_generation);
    assert_eq!(ids(&reader), owned(&[(OWNER, "usage")]));
}

#[test]
fn bar_set_in_autocmd_task_publishes_without_another_request() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let reader = host.bar_reader();
    host.load_source(OWNER, AUTOCMD_ITEM_SOURCE).unwrap();
    host.event_handle()
        .fire_autocmd(PROBE_EVENT, serde_json::json!({}));
    poll_until("item set by the autocmd task", || {
        (!reader.load_full().items.is_empty()).then_some(())
    });
    assert_eq!(ids(&reader), owned(&[(OWNER, "late")]));
}

#[test]
fn reload_drops_old_copy_items() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let reader = host.bar_reader();
    let actions = host.ui_action_rx();
    host.load_source(OWNER, OLD_COPY_SOURCE).unwrap();
    let window = opened_window(&actions);
    let before = reader.load_full();
    assert_eq!(
        ids(&reader),
        owned(&[(OWNER, "a"), (OWNER, "b"), (OWNER, "c")])
    );
    host.collect_garbage_for_test().unwrap();
    assert!(window.is_empty(), "b's on_click holds the window");

    host.load_source(OWNER, NEW_COPY_SOURCE).unwrap();
    let after = reader.load_full();
    assert_eq!(ids(&reader), owned(&[(OWNER, "a")]));
    assert_eq!(after.generation, before.generation + 1);
    assert_eq!(after.items[0], before.items[0]);
    host.collect_garbage_for_test().unwrap();
    assert!(
        matches!(window.try_recv(), Ok(WinCommand::Close)),
        "b's on_click was released and collected"
    );
}

#[test_case(false ; "first_load")]
#[test_case(true ; "reload")]
fn failed_load_restores_bar_items_and_releases_keys(reload: bool) {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let reader = host.bar_reader();
    let actions = host.ui_action_rx();
    let live = reload.then(|| {
        host.load_source(OWNER, OLD_COPY_SOURCE).unwrap();
        opened_window(&actions)
    });
    let before = reader.load_full();

    assert!(host.load_source(OWNER, FAILED_COPY_SOURCE).is_err());
    let failed = opened_window(&actions);
    assert_eq!(reader.load_full().items, before.items);
    host.collect_garbage_for_test().unwrap();
    assert!(
        matches!(failed.try_recv(), Ok(WinCommand::Close)),
        "the failed copy's on_click keys were released and collected"
    );

    if let Some(live) = live {
        assert!(live.is_empty(), "the live copy's on_click holds its window");
        let clickable = before
            .items
            .iter()
            .find(|entry| entry.id == LIVE_CLICKABLE_ID)
            .unwrap();
        host.event_handle().click_region(clickable.handle, None);
        assert!(
            matches!(live.recv_timeout(HANG_GUARD), Ok(WinCommand::SetCursor(_))),
            "the restored item runs the live copy's on_click"
        );
    }
}

/// A click runs as the plugin that set the item, so it cannot close a toast
/// another plugin opened.
#[test]
fn click_acts_as_the_item_owner() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let _toasts = host.attach_toast_renderer();
    let reader = host.bar_reader();
    let actions = host.ui_action_rx();
    host.load_source(OTHER, SHARED_TOAST_SOURCE).unwrap();
    host.load_source(OWNER, FOREIGN_CLOSE_SOURCE).unwrap();
    let handle = reader.load_full().items[0].handle;

    host.event_handle().click_region(handle, None);
    assert_eq!(next_notice(&actions), format!("nil|{TOAST_NOT_OWNED}"));
}

#[test]
fn action_anchor_resolves_own_item() {
    let (tx, actions) = flume::unbounded();
    let (lua, reader) = ui_lua(&[OWNER], Some(tx));
    let set = format!(r#"return {OWNER}.bar.set("{ITEM_ID}", {ITEM})"#);
    assert_eq!(call(&lua, &set), (Some(true), None));
    let handle = reader.load_full().items[0].handle;
    let source = format!(r#"return {OWNER}.action("mode_menu", {{ anchor = "{ITEM_ID}" }})"#);
    assert_eq!(call(&lua, &source), (Some(true), None));
    assert!(matches!(
        actions.try_recv(),
        Ok(UiAction::Builtin { action: BuiltinAction::ModeMenu, anchor: Some(anchor) })
            if anchor == handle
    ));
}

#[test_case(None, "nil" ; "whole_item")]
#[test_case(Some("seg"), "seg" ; "named_span")]
fn click_passes_the_span_id(span: Option<&str>, expected: &str) {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let actions = host.ui_action_rx();
    host.load_source(OWNER, SPAN_CLICK_SOURCE).unwrap();
    let handle = host.bar_reader().load_full().items[0].handle;

    host.event_handle()
        .click_region(handle, span.map(str::to_owned));
    assert_eq!(next_notice(&actions), expected);
}

#[test]
fn focus_agent_names_the_referenced_agent() {
    let (tx, actions) = flume::unbounded();
    let (lua, _reader) = ui_lua(&[OWNER], Some(tx));
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root = smol::block_on(manager.create_root(Vec::new(), None, Box::new(MockBackend::STRICT)))
        .unwrap();
    lua.globals()
        .set("agent", LuaAgentRef::held(root.clone()))
        .unwrap();

    let focus = format!("return {OWNER}.focus_agent(agent)");
    assert_eq!(call(&lua, &focus), (Some(true), None));
    assert!(matches!(actions.try_recv(), Ok(UiAction::FocusAgent(id)) if id == root.id()));
}

#[test_case(MISSING_ID ; "unknown_id")]
#[test_case(ITEM_ID ; "foreign_plugin_item")]
fn action_anchor_unknown_id_errors(anchor: &str) {
    let (tx, actions) = flume::unbounded();
    let (lua, _reader) = ui_lua(&[OWNER, OTHER], Some(tx));
    let set = format!(r#"return {OTHER}.bar.set("{ITEM_ID}", {ITEM})"#);
    assert_eq!(call(&lua, &set), (Some(true), None));
    let source = format!(r#"return {OWNER}.action("mode_menu", {{ anchor = "{anchor}" }})"#);
    assert_eq!(
        call(&lua, &source),
        (None, Some(format!("{UNKNOWN_ANCHOR_ERR} '{anchor}'")))
    );
    assert!(actions.is_empty());
}
