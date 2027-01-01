use super::*;
use crate::components::keybindings::key;
use makima_agent::RetryInfo;
use makima_config::project::GatedFile;
use makima_lua::test_support::{PluginHostTestExt, RequestProbe, probed_port_on};
use makima_lua::{AGENT_VIEW_CHANGED, BarSpanKind, SESSION_VIEW_CHANGED};
use makima_storage::trusted_folders::CanonicalFolder;
use serde_json::Value;
use std::collections::BTreeMap;
use std::iter;

const CHILD_NAME: &str = "reviewer";
const CHILD_KEY: &str = "views-child";
const MAIN_NAME: &str = "Main";
const BUILD_MODE: &str = "build";
const IDLE: &str = "idle";
const BASH: &str = "bash";
const BASH_INPUT: &str = "!ls";
const CHAT_COST: f64 = 0.25;
const CONTEXT_SIZE: u32 = 12_000;
const RETRY_MESSAGE: &str = "rate limited";
const RETRY_ATTEMPT: u32 = 2;
const RETRY_DELAY: Duration = Duration::from_secs(30);
const COUNTDOWN_TICKS: usize = 3;
const SAVE_ERROR: &str = "Session not saved";
const REFUSAL: &str = "disk full";
const OUTAGE_SINCE_MS: u64 = 5;
const EARLY_PLUGIN: &str = "early_views";
const OTHER_MODEL: &str = "other-model";
const LATE_PLUGIN: &str = "late_views";
/// Mirrors every view into a bar item, seeding from the lists at load and
/// following the change events after, so two copies loaded at different
/// times can be compared item by item.
const VIEW_MIRROR: &str = r#"
local function agent_text(v)
  local retry = v.retry and table.concat({ v.retry.message, v.retry.attempt, v.retry.deadline_ms }, "@") or "nil"
  return table.concat({
    v.session_id, v.agent, v.name, tostring(v.subagent), tostring(v.finished), v.status,
    v.model.id, tostring(v.model.switch_queued), tostring(v.thinking_supported),
    tostring(v.fast), tostring(v.workflow), v.mode.id, v.mode.label,
    tostring(v.context.size), tostring(v.context.window), tostring(v.cost), retry,
    tostring(v.auto_scroll), tostring(v.closed),
  }, "|")
end

local function session_text(v)
  return table.concat({
    v.session_id, tostring(v.focused), v.title, tostring(v.displayed_agent),
    tostring(v.active_agent), tostring(v.yolo), tostring(v.restricted),
    tostring(v.storage.connected), tostring(v.storage.since_ms), tostring(v.storage.refusal),
    tostring(v.save_error), v.cwd, tostring(v.branch), tostring(v.total_cost),
    tostring(v.chat_count),
    tostring(v.input_prefix), tostring(v.restoring),
  }, "|")
end

local function show(id, text)
  assert(makima.ui.bar.set(id, { bar = "top", side = "left", order = 0, content = text }))
end

local function agent(v) show("agent:" .. v.agent, agent_text(v)) end
local function session(v) show("session:" .. v.session_id, session_text(v)) end

for _, entry in ipairs(makima.ui.agent_views() or {}) do
  agent(assert(makima.ui.agent_view(entry.agent)).view)
end
for _, v in ipairs(makima.ui.session_views() or {}) do
  session(v)
end
makima.api.create_autocmd("AgentViewChanged", { callback = function(ev) agent(ev.data) end })
makima.api.create_autocmd("SessionViewChanged", { callback = function(ev) session(ev.data) end })
"#;

const VIEW_CHECKER: &str = "view_checker";
/// How `VIEW_CHECK` marks a view the handler read back unchanged.
const MATCHED: &str = "true:";
const YOLO_ON: bool = true;
/// Shows, for each view event, whether the view the handler reads back is
/// the one the event carries, next to the chat's cost or the session's yolo.
const VIEW_CHECK: &str = r#"
local function same(a, b)
  if type(a) ~= "table" or type(b) ~= "table" then
    return a == b
  end
  for key, value in pairs(a) do
    if not same(value, b[key]) then
      return false
    end
  end
  for key in pairs(b) do
    if a[key] == nil then
      return false
    end
  end
  return true
end

local function record(id, matched, detail)
  local content = tostring(matched) .. ":" .. tostring(detail)
  assert(makima.ui.bar.set(id, { bar = "top", side = "left", order = 0, content = content }))
end

makima.api.create_autocmd("AgentViewChanged", {
  callback = function(ev)
    local entry = makima.ui.agent_view(assert(ev.agent:ref()))
    -- Agent events carry the agent's id on top of the view.
    ev.data.agent_id = nil
    record("agent", entry ~= nil and same(ev.data, entry.view), ev.data.cost)
  end,
})
makima.api.create_autocmd("SessionViewChanged", {
  callback = function(ev)
    record("session", same(ev.data, makima.ui.session_view(ev.data.session_id)), ev.data.yolo)
  end,
})
"#;

/// The text of each bar item {plugin} shows, by id.
fn bar_texts(host: &PluginHost, plugin: &str) -> BTreeMap<String, String> {
    host.bar_reader()
        .load_full()
        .items
        .iter()
        .filter(|entry| &*entry.plugin == plugin)
        .map(|entry| {
            let text = entry
                .item
                .content
                .iter()
                .filter_map(|span| match &span.kind {
                    BarSpanKind::Text(text) => Some(text.as_str()),
                    _ => None,
                })
                .collect();
            (entry.id.clone(), text)
        })
        .collect()
}

/// Spawns an idle child of the root and opens its chat, which becomes the
/// active one.
pub(super) fn spawn_child_chat(event_loop: &mut EventLoop<'_>) -> AgentId {
    let (manager, root_id) = event_loop.sessions[0].handles.manager_and_root();
    let root = manager.lookup(root_id).unwrap();
    let config = (*root.actor().unwrap().effective_config().unwrap()).clone();
    let child = smol::block_on(manager.spawn_child_trusted_with_config(
        &root,
        config,
        AgentMetadata {
            transcript_key: Some(CHILD_KEY.into()),
            ..Default::default()
        },
        Vec::new(),
        None,
        |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(ForwardedCommandBackend)),
    ))
    .unwrap();
    event_loop.settle_calls();
    event_loop.sync_orchestration();
    select_child_chat(event_loop, child.id(), CHILD_NAME);
    child.id()
}

/// Moves the loop onto a probed handle, so the view events it fires can be
/// read back.
fn probe_events(event_loop: &mut EventLoop<'_>) -> RequestProbe {
    let (handle, probe) = probed_port_on(event_loop.ctx.host().clone());
    event_loop.ctx.lua_event_handle = handle.clone();
    open_on(event_loop, 0, &handle);
    probe
}

/// A second session on the same handle.
fn push_session(event_loop: &mut EventLoop<'_>) {
    event_loop
        .sessions
        .push(test_runtime(model_named(OTHER_MODEL)));
    event_loop.sessions[1].ctx.worker = event_loop.ctx.worker.clone();
    let port = event_loop.ctx.lua_event_handle.clone();
    open_on(event_loop, 1, &port);
}

fn view_events(probe: &RequestProbe) -> Vec<(String, Value)> {
    iter::from_fn(|| probe.try_recv_autocmd())
        .filter(|(event, _)| event == AGENT_VIEW_CHANGED || event == SESSION_VIEW_CHANGED)
        .collect()
}

/// Publishes as if every runtime had just updated, and answers the view
/// events that fired.
fn publish(event_loop: &mut EventLoop<'_>, probe: &RequestProbe) -> Vec<(String, Value)> {
    event_loop.settle_calls();
    event_loop.hear_unshown();
    event_loop.mark_views_dirty();
    event_loop.publish_views();
    view_events(probe)
}

fn kinds(events: &[(String, Value)]) -> Vec<&str> {
    events.iter().map(|(event, _)| event.as_str()).collect()
}

fn agent_data(events: &[(String, Value)], agent: AgentId) -> &Value {
    let agent = agent.to_string();
    events
        .iter()
        .find(|(event, data)| event == AGENT_VIEW_CHANGED && data["agent"] == agent)
        .map(|(_, data)| data)
        .expect("the agent's view was published")
}

fn session_data(events: &[(String, Value)]) -> &Value {
    events
        .iter()
        .find(|(event, _)| event == SESSION_VIEW_CHANGED)
        .map(|(_, data)| data)
        .expect("the session's view was published")
}

#[test]
fn late_plugin_seeds_from_view_lists() {
    let harness = RuntimeHarness::new();
    harness
        ._host
        .load_source(EARLY_PLUGIN, VIEW_MIRROR)
        .unwrap();
    run_event_loop_with_host(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop, host| {
            spawn_child_chat(event_loop);
            event_loop.publish_views();
            event_loop.settle_calls();
            host.drain_tasks_for_test();
            host.load_source(LATE_PLUGIN, VIEW_MIRROR).unwrap();

            let early = bar_texts(host, EARLY_PLUGIN);
            assert_eq!(early.len(), 3, "one session and two chats: {early:?}");
            assert_eq!(bar_texts(host, LATE_PLUGIN), early);
        },
    );
}

#[test]
fn view_event_handler_reads_matching_snapshot() {
    let harness = RuntimeHarness::new();
    harness._host.load_source(VIEW_CHECKER, VIEW_CHECK).unwrap();
    run_event_loop_with_host(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop, host| {
            event_loop.mark_views_dirty();
            event_loop.publish_views();
            event_loop.settle_calls();
            host.drain_tasks_for_test();
            let first = bar_texts(host, VIEW_CHECKER);
            assert_eq!(first.len(), 2, "{first:?}");
            assert!(
                first.values().all(|text| text.starts_with(MATCHED)),
                "{first:?}"
            );

            let runtime = &mut event_loop.sessions[0];
            runtime.app.chats[0].cost = Some(CHAT_COST);
            runtime.handles.session.permissions.set_yolo(YOLO_ON);
            event_loop.settle_calls();
            event_loop.hear_unshown();
            event_loop.mark_views_dirty();
            event_loop.publish_views();
            event_loop.settle_calls();
            host.drain_tasks_for_test();
            let changed = bar_texts(host, VIEW_CHECKER);
            assert_eq!(
                changed.into_values().collect::<Vec<_>>(),
                [
                    format!("{MATCHED}{CHAT_COST}"),
                    format!("{MATCHED}{YOLO_ON}")
                ]
            );
        },
    );
}

#[test]
fn agent_view_fields_for_main_and_subagent() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        let child = spawn_child_chat(event_loop);
        let (_, root) = event_loop.sessions[0].handles.manager_and_root();
        let app = &mut event_loop.sessions[0].app;
        let child_name = app.chats[app.agent_chat_index[&child]].name.clone();
        app.active_chat = 0;
        app.chats[0].cost = Some(CHAT_COST);
        app.chats[0].context_size = CONTEXT_SIZE;
        let retry = RetryInfo::new(RETRY_ATTEMPT, RETRY_MESSAGE.into(), RETRY_DELAY);
        let deadline_ms = retry.deadline_ms;
        app.chats[0].retry_info = Some(retry);
        let session = app.state.id.to_string();
        let config = app.root_config();

        let events = publish(event_loop, &probe);

        let main = agent_data(&events, root);
        assert_eq!(main["session_id"], json!(session));
        assert_eq!(main["name"], json!(MAIN_NAME));
        assert_eq!(main["subagent"], json!(false));
        assert_eq!(main["status"], json!(IDLE));
        assert_eq!(
            main["model"],
            json!({ "id": config.model.id.to_string(), "switch_queued": false })
        );
        assert_eq!(main["mode"]["id"], json!(BUILD_MODE));
        assert_eq!(main["fast"], json!(config.settings.fast));
        assert_eq!(main["workflow"], json!(config.workflow));
        assert_eq!(
            main["context"],
            json!({ "size": CONTEXT_SIZE, "window": config.model.context_window })
        );
        assert_eq!(main["cost"], json!(CHAT_COST));
        assert_eq!(
            main["retry"],
            json!({ "message": RETRY_MESSAGE, "attempt": RETRY_ATTEMPT, "deadline_ms": deadline_ms })
        );
        assert_eq!(main["closed"], json!(false));

        let sub = agent_data(&events, child);
        assert_eq!(sub["session_id"], json!(session));
        assert_eq!(sub["name"], json!(child_name));
        assert_eq!(sub["subagent"], json!(true));
        assert_eq!(sub["finished"], json!(false));
        assert_eq!(sub["status"], json!(IDLE));
        assert_eq!(sub["model"]["id"], json!(config.model.id.to_string()));
        assert_eq!(sub["context"]["size"], json!(0));
        assert!(sub.get("retry").is_none(), "{sub}");
        assert!(sub.get("cost").is_none(), "{sub}");
    });
}

#[test]
fn session_view_fields_cover_outage_save_error_yolo_restricted() {
    let project = tempfile::tempdir().unwrap();
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        event_loop
            .handle_wake(Wake::Ui(
                0,
                UiAction::Storage(StorageState {
                    disconnected_since_ms: Some(OUTAGE_SINCE_MS),
                    refusal: Some(REFUSAL.into()),
                }),
            ))
            .unwrap();
        let session = &event_loop.sessions[0].handles.session;
        let journal = session.manager.journal();
        journal.set_checkpoint_error(Some(SAVE_ERROR.into()));
        session.permissions.set_yolo(true);
        let app = &mut event_loop.sessions[0].app;
        app.trust_question = Some(TrustQuestion {
            folder: CanonicalFolder::resolve(project.path()).unwrap(),
            present: vec![GatedFile::InitLua],
            added: Vec::new(),
        });
        app.input_box
            .buffer
            .replace_text(BASH_INPUT, BASH_INPUT.len());
        let cwd = app.focused_cwd().to_string_lossy().into_owned();
        let (_, root) = event_loop.sessions[0].handles.manager_and_root();

        let session = session_data(&publish(event_loop, &probe)).clone();

        assert_eq!(
            session["storage"],
            json!({ "connected": false, "since_ms": OUTAGE_SINCE_MS, "refusal": REFUSAL })
        );
        assert_eq!(session["save_error"], json!(SAVE_ERROR));
        assert_eq!(session["yolo"], json!(true));
        assert_eq!(session["restricted"], json!(true));
        assert_eq!(session["input_prefix"], json!(BASH));
        assert_eq!(session["focused"], json!(true));
        assert_eq!(session["cwd"], json!(cwd));
        assert_eq!(session["chat_count"], json!(1));
        assert_eq!(session["displayed_agent"], json!(root.to_string()));
        assert_eq!(session["active_agent"], json!(root.to_string()));
        assert_eq!(session["restoring"], json!(false));
        assert_eq!(session["closed"], json!(false));
    });
}

#[test]
fn view_follows_task_picker_preview() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        let child = spawn_child_chat(event_loop);
        let (_, root) = event_loop.sessions[0].handles.manager_and_root();
        let app = &mut event_loop.sessions[0].app;
        let _ = app.update(Msg::Key(key::TASKS.to_key_event()));
        assert!(app.task_picker.is_open());
        app.active_chat = 0;

        let session = session_data(&publish(event_loop, &probe)).clone();

        assert_eq!(session["displayed_agent"], json!(child.to_string()));
        assert_eq!(session["active_agent"], json!(root.to_string()));
    });
}

#[test]
fn view_events_fire_once_per_change() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        assert_eq!(
            kinds(&publish(event_loop, &probe)),
            [SESSION_VIEW_CHANGED, AGENT_VIEW_CHANGED]
        );
        assert!(
            publish(event_loop, &probe).is_empty(),
            "an update that changed nothing fires nothing"
        );

        event_loop.sessions[0].app.chats[0].cost = Some(CHAT_COST);
        event_loop.publish_views();
        assert!(
            view_events(&probe).is_empty(),
            "only runtimes an update or tick left dirty are compared"
        );

        let changed = publish(event_loop, &probe);
        assert_eq!(kinds(&changed), [AGENT_VIEW_CHANGED]);
        assert_eq!(changed[0].1["cost"], json!(CHAT_COST));
        assert!(publish(event_loop, &probe).is_empty());
    });
}

#[test]
fn cadence_frames_do_not_rebuild_views() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        publish(event_loop, &probe);
        event_loop.sessions[0].app.chats[0].cost = Some(CHAT_COST);

        assert!(event_loop.settle_frame(false, true), "motion owes a paint");
        assert!(
            view_events(&probe).is_empty(),
            "a frame owed to motion alone compares no views"
        );
        assert!(!event_loop.settle_frame(false, false));

        assert!(event_loop.settle_frame(true, false));
        assert_eq!(kinds(&view_events(&probe)), [AGENT_VIEW_CHANGED]);
    });
}

#[test]
fn retry_countdown_fires_no_view_events() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        publish(event_loop, &probe);
        event_loop.sessions[0].app.chats[0].retry_info = Some(RetryInfo::new(
            RETRY_ATTEMPT,
            RETRY_MESSAGE.into(),
            RETRY_DELAY,
        ));
        assert_eq!(kinds(&publish(event_loop, &probe)), [AGENT_VIEW_CHANGED]);

        for _ in 0..COUNTDOWN_TICKS {
            let _ = event_loop.tick();
            assert!(publish(event_loop, &probe).is_empty());
        }
    });
}

#[test]
fn closed_chat_fires_closed_view() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        let child = spawn_child_chat(event_loop);
        let app = &mut event_loop.sessions[0].app;
        app.active_chat = 0;
        let child_chat = app.agent_chat_index[&child];
        publish(event_loop, &probe);

        event_loop.sessions[0].app.chats.remove(child_chat);
        let events = publish(event_loop, &probe);

        let closed: Vec<_> = events
            .iter()
            .filter(|(event, _)| event == AGENT_VIEW_CHANGED)
            .collect();
        assert_eq!(closed.len(), 1, "{events:?}");
        assert_eq!(closed[0].1["agent"], json!(child.to_string()));
        assert_eq!(closed[0].1["closed"], json!(true));
        assert!(
            publish(event_loop, &probe).is_empty(),
            "a closed chat fires once and is dropped"
        );
    });
}

#[test]
fn restoring_flip_publishes_view() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        publish(event_loop, &probe);

        event_loop.sessions[0]
            .app
            .restoring
            .store(true, Ordering::Relaxed);
        let _ = event_loop.tick();
        event_loop.publish_views();

        let events = view_events(&probe);
        assert_eq!(kinds(&events), [SESSION_VIEW_CHANGED]);
        assert_eq!(events[0].1["restoring"], json!(true));
    });
}

#[test]
fn closed_session_fires_closed_view() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        push_session(event_loop);
        publish(event_loop, &probe);
        let other = event_loop.sessions.remove(1);
        let (session, root) = (other.id().to_string(), other.handles.manager_and_root().1);

        event_loop.publish_views();
        let events = view_events(&probe);
        release_runtime(other);

        assert_eq!(kinds(&events), [AGENT_VIEW_CHANGED, SESSION_VIEW_CHANGED]);
        assert_eq!(events[0].1["agent"], json!(root.to_string()));
        assert_eq!(events[0].1["closed"], json!(true));
        assert_eq!(events[1].1["session_id"], json!(session));
        assert_eq!(events[1].1["closed"], json!(true));
        assert!(
            publish(event_loop, &probe).is_empty(),
            "a closed session fires once and is dropped"
        );
    });
}

#[test]
fn closed_session_reports_session_closed() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        push_session(event_loop);
        publish(event_loop, &probe);
        let other = event_loop.sessions.remove(1);
        let (session, root) = (other.id().to_string(), other.handles.manager_and_root().1);

        event_loop.publish_views();
        release_runtime(other);

        assert_eq!(probe.try_recv_session_closed(), Some((session, vec![root])));
        assert_eq!(probe.try_recv_session_closed(), None);
    });
}

#[test]
fn closed_chat_reports_chat_closed() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        let child = spawn_child_chat(event_loop);
        let app = &mut event_loop.sessions[0].app;
        app.active_chat = 0;
        let child_chat = app.agent_chat_index[&child];
        publish(event_loop, &probe);

        event_loop.sessions[0].app.chats.remove(child_chat);
        event_loop.mark_views_dirty();
        event_loop.publish_views();

        assert_eq!(probe.try_recv_chat_closed(), Some(child));
        assert_eq!(probe.try_recv_chat_closed(), None);
    });
}

/// A runtime that takes over its session brings agents of its own: the
/// chat's view stays the same, yet its event fires again with the new
/// runtime's agent reference.
#[test]
fn runtime_replacement_refreshes_agent_ref_event() {
    with_event_loop(|event_loop| {
        let probe = probe_events(event_loop);
        publish(event_loop, &probe);
        assert!(publish(event_loop, &probe).is_empty());
        let current = &event_loop.sessions[0];
        let root = current.handles.manager_and_root().1;
        let seed = current_seed(current);
        reopen(&event_loop.ctx, &mut event_loop.sessions[0], seed);
        let events = publish(event_loop, &probe);

        assert_eq!(kinds(&events), [AGENT_VIEW_CHANGED]);
        assert_eq!(events[0].1["agent"], json!(root.to_string()));
    });
}

/// The loop publishes nothing here: the worker follows the root's
/// configuration by itself.
#[test]
fn a_new_provider_is_announced_without_the_loop() {
    const WATCHER: &str = "provider_watcher";
    const ITEM: &str = "announced";
    let source = format!(
        r#"makima.api.create_autocmd("ProviderChanged", {{ callback = function()
            assert(makima.ui.bar.set("{ITEM}", {{ bar = "top", side = "left", order = 0, content = "x" }}))
        end }})"#
    );
    let mut harness = RuntimeHarness::new();
    harness._host.load_source(WATCHER, &source).unwrap();
    let _loopback = harness.connect_loopback();
    run_event_loop_with_host(
        harness,
        |harness| harness.runtime(harness.session()),
        |event_loop, host| {
            event_loop.publish_views();
            let port = event_loop.ctx.lua_event_handle.clone();
            port.sync().unwrap().recv_timeout(PUMP_TIMEOUT).unwrap();
            assert!(bar_texts(host, WATCHER).is_empty());

            let slot = Arc::clone(&event_loop.sessions[0].model_slot);
            let current = slot.load();
            let expected = PreparedProvider {
                model: current.model.clone(),
                provider: Arc::clone(&current.provider) as Arc<dyn Provider>,
            };
            let replacement = slot.track_model(PreparedProvider {
                model: current.model.clone(),
                provider: Arc::new(StubProvider),
            });
            let id = event_loop.sessions[0].id();
            let sessions = event_loop.ctx.host();
            sessions.refresh_model_for_test(id, expected, replacement);
            let announced = poll_until(PUMP_TIMEOUT, || {
                bar_texts(host, WATCHER).contains_key(ITEM).then_some(())
            });
            assert!(smol::block_on(announced).is_some());
        },
    );
}
