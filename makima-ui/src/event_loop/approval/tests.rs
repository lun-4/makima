use crate::BUNDLE;
use makima_agent::SubmitWhen;
use makima_lua::test_support::PluginHostTestExt;
use std::fs;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crossterm::event::{Event, KeyCode, KeyEvent};
use makima_agent::actor::{
    ActorEvent, ActorStatus, AgentActorHandle, ConfigChange, ConfigCommit, ConfigPatch,
    PreparedPublication, TranscriptRequest,
};
use makima_agent::config_change::ConfigChangeError;
use makima_agent::journal::{JournalChange, JournalCommit};
use makima_agent::session::options::SessionOptionError;
use makima_agent::test_util::poll_until;
use makima_agent::tools::ToolRegistry;
use makima_agent::{AgentInput, AgentMode, ModeId};
use makima_domain::id::{AgentId, SessionRef};
use makima_domain::{
    Effort, ModelId, ModelSelectionPatch, ModelSettingsPatch,
    ThinkingConfig as DomainThinkingConfig,
};
use makima_lua::{Loopback, PluginHost, UiAction};
use makima_protocol::method::SESSION_EVENT;
use makima_providers::model::FastSupport;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    AgentError, ContentBlock, Invocation, Message, Model, ModelCapabilities, ModelSettings,
    ProviderEvent, RequestDelivery, Role, StopReason, StreamResponse, ThinkingSupport, TokenUsage,
};
use makima_storage::defaults::{DefaultsStore, SavedDefaults};
use makima_storage::model::{read_model, stored_recents};
use makima_storage::plans::{PLAN_STATE_KEY, PLAN_STATE_VERSION, PlanEntry, PlanSlot};
use makima_storage::session_lock;
use makima_storage::session_state::{StateChange, StoredAgentConfig, StoredStateRecord};
use makima_storage::sessions::StoredMode;
use smol::future::poll_once;
use test_case::test_case;

use super::super::EventLoop;
use super::super::lock::LOCK_LOST_MSG;
use super::super::tests::{
    catch_up, connect, preparer, pump_until, set_preparer, show_client, shutdown_manager,
    sync_preparer, with_event_loop,
};
use crate::AppSession;
use crate::app::mode::{Mode, PlanState};
use crate::app::outbox::ForLoop;
use crate::components::keybindings::key;
use crate::components::model_picker::{ModelPicker, ModelPickerAction};
use crate::components::picker::Picker;
use crate::components::{self, Action, DisplayRole, Status};
use crate::model_facts::ModelFacts;
use crate::model_id;
use makima_agent::session::coordinator::SessionCheckpoint;
use makima_lua::orchestration::{AgentOrchestration, OrchestrationServices, TrustedTarget};
use makima_lua::plan_approval::{
    APPROVAL_BUSY, APPROVAL_CHANGED, APPROVAL_CHECKPOINT_TIMEOUT, IMPLEMENT_PARALLEL_HINT,
    implementation_prompt,
};
use makima_lua::session_control::reserve_config_change;
use makima_lua::{Approved, PlanContent};
use makima_providers::PreparedProvider;
use makima_storage::checkpoint::{
    CheckpointClaim, CheckpointError, CheckpointFuture, CheckpointPublication, CheckpointRequest,
    CheckpointWriter, accept_all,
};

mod options;
mod pending_fast;

/// What a turn tells of itself, as lines call it.
const OF_A_TURN: [&str; 3] = ["text_delta", "turn_complete", "tool_start"];
const SOURCE_MODEL: &str = "anthropic/claude-opus-4-6";
const TARGET_MODEL: &str = "openai/gpt-5";
const HISTORY: &str = "existing planning conversation";
/// Only guards against hangs: recent models are stored off the UI thread.
const RECENT_MODEL_TIMEOUT: Duration = Duration::from_secs(30);
const RECENT_MODEL_NEVER_STORED: &str = "the implementation model never became the most recent one";
const PLAN: &str = "# Implementation\n\nImplement the regression tests.\n";
const RESPONSE: &str = "implementation finished";
const PROVIDER_FAILURE: &str = "approval provider preparation failed";
const GRAPH_SHUTDOWN_MSG: &str = "Implementation cannot start: agent graph is shutting down.";
/// Only guards against hangs; generous so a loaded runner cannot trip it.
const WAIT: Duration = Duration::from_secs(30);
const CHILD_COMMAND: &str = "/approval-child";
const CHILD_PROMPT: &str = "gated managed child";
const RESET_COMMAND: &str = "/approval-reset";
const START_COMMAND_PREFIX: &str = "/approval-start-";
const MODE_COMMAND_PREFIX: &str = "/approval-mode-";
const CHILD_TOOL_PREFIX: &str = "approval_child";
const CHILD_CALL_ID: &str = "approval-child-call";
const OBSERVER_PLUGIN: &str = "approval-observer";
const PLAN_FILE: &str = "approval-plan.md";
const RELATIVE_PLAN_FILE: &str = "relative-plan.md";
const MUTATED_PLAN: &str = "# Late edit\nDo not implement this changed revision.\n";
const MOVED_CWD: &str = "moved-cwd";
const TRANSCRIPT_PROBE_BYTES: usize = 1024;
const DRAFT: &str = "draft typed before approval";
const CLEAR_AND_IMPLEMENT_ROW: usize = 1;
const IMPLEMENT_ROW: usize = 2;
const USE_CURRENT_ROW: usize = 4;

type RecordedRequest = (ModelId, ModelSettings, Vec<Message>, String);

fn implementation_selection() -> ModelSelectionPatch {
    ModelSelectionPatch {
        model: model_id(TARGET_MODEL).into(),
        settings: ModelSettingsPatch {
            thinking: Some(DomainThinkingConfig::Effort(Effort::High)),
            fast: Some(false),
        },
    }
}

fn saved_defaults(event_loop: &EventLoop<'_>) -> SavedDefaults {
    DefaultsStore::shared(&event_loop.ctx.storage).current()
}

fn implementation_options() -> ModelSettings {
    ModelSettings {
        thinking: DomainThinkingConfig::Effort(Effort::High),
        fast: false,
    }
}

fn capable_model(id: ModelId) -> Model {
    let mut model = Model::from_id(id);
    model.thinking_support = Some(ThinkingSupport::Yes);
    model.fast_support = Some(FastSupport::Supported);
    model
}

fn stage_with_picker(event_loop: &mut EventLoop<'_>, index: usize) {
    let app = &mut event_loop.sessions[index].app;
    let current = capable_model(model_id(SOURCE_MODEL)).select(ModelSettings {
        thinking: DomainThinkingConfig::Off,
        fast: true,
    });
    app.models = ModelFacts::seeded(
        &[(
            TARGET_MODEL,
            ModelCapabilities::from(&capable_model(model_id(TARGET_MODEL))),
        )],
        &[],
    );
    app.model_picker = ModelPicker::new(app.models.clone());
    app.model_picker.open(
        current,
        ModelCapabilities::from(&capable_model(model_id(SOURCE_MODEL))),
        &model_id(TARGET_MODEL).into(),
    );
    app.model_picker.handle_key(components::key(KeyCode::Tab));
    app.model_picker.handle_paste("high");
    app.model_picker.handle_key(components::key(KeyCode::Tab));
    app.model_picker.handle_key(components::key(KeyCode::Left));
    let ModelPickerAction::Select(selection) =
        app.model_picker.handle_key(components::key(KeyCode::Enter))
    else {
        panic!("picker did not confirm implementation selection");
    };
    assert_eq!(selection, implementation_selection());
    app.stage_plan_selection(selection);
}

fn assert_actor_selection(actor: &AgentActorHandle, spec: &str, options: ModelSettings) {
    let config = actor.effective_config().unwrap();
    assert_eq!(config.model.id, model_id(spec));
    assert_eq!(config.thinking, options.thinking);
    assert_eq!(config.fast, options.fast);
    assert_eq!(config.mode, AgentMode::Build);
}

/// A plugin and tool name no other test in this process has used. Tests share
/// the global tool registry, and loading a plugin replaces everything that
/// plugin registered, so a fixed name would let one test pull the tool out
/// from under another's pinned bindings.
struct ChildNames {
    plugin: String,
    tool: String,
}

fn child_names() -> ChildNames {
    static SERIAL: AtomicUsize = AtomicUsize::new(0);
    let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
    ChildNames {
        plugin: format!("approval-child-{serial}"),
        tool: format!("{CHILD_TOOL_PREFIX}_{serial}"),
    }
}

fn child_tool(tool: &str, auto_deliver: bool) -> String {
    format!(
        r#"
    local sessions = {{}}
    makima.api.register_tool({{
        name = "{tool}", description = "start test child", kind = "read",
        schema = {{ type = "object", properties = {{}} }},
        audiences = {{ "main" }},
        handler = function(_, ctx)
            local child, err = makima.agent.spawn(ctx, {{ name = "approval child", system = "child", tools = makima.json.decode('[]'), auto_deliver = {auto_deliver} }})
            if err then return {{ llm_output = err, is_error = true }} end
            sessions[#sessions + 1] = child
            local ticket, send_err = assert(child:send(ctx, "{CHILD_PROMPT}", {{ when = "idle" }})):wait(ctx)
            if send_err then return {{ llm_output = send_err, is_error = true }} end
            return "child started"
        end,
    }})
"#
    )
}

fn observer() -> String {
    format!(
        r#"
    local starts = 0
    makima.api.create_autocmd("TurnStart", {{ callback = function()
        starts = starts + 1
        makima.api.register_command({{ name = "{START_COMMAND_PREFIX}" .. tostring(starts), description = "observed", tui_only = false, handler = function() end }})
    end }})
    local modes, mode = 0, "plan"
    makima.api.create_autocmd("ConfigChanged", {{ callback = function(ev)
        if ev.data.parent_id or ev.data.mode == mode then
            return
        end
        mode = ev.data.mode
        modes = modes + 1
        makima.api.register_command({{ name = "{MODE_COMMAND_PREFIX}" .. tostring(modes), description = "observed", tui_only = false, handler = function() end }})
    end }})
    makima.api.create_autocmd("SessionReset", {{ callback = function(ev)
        makima.api.register_command({{ name = "{RESET_COMMAND}", description = ev.data.session_id, tui_only = false, handler = function() end }})
    end }})
"#
    )
}

struct RecordingProvider {
    requests: flume::Sender<RecordedRequest>,
    release: Option<flume::Receiver<()>>,
}

impl Provider for RecordingProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        system: &'a str,
        _tools: &'a serde_json::Value,
        _events: &'a flume::Sender<ProviderEvent>,
        options: ModelSettings,
        _session: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            self.requests
                .send((model.id.clone(), options, messages.to_vec(), system.into()))
                .unwrap();
            if let Some(release) = &self.release {
                release.recv_async().await.unwrap();
            }
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text {
                        text: RESPONSE.into(),
                    }],
                    ..Message::user(String::new())
                },
                usage: TokenUsage::default(),
                stop_reason: Some(StopReason::EndTurn),
            })
        })
    }
}

struct ChildProvider {
    tool: String,
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
    root_requests: AtomicUsize,
}

impl Provider for ChildProvider {
    fn stream_message<'a>(
        &'a self,
        _model: &'a Model,
        messages: &'a [Message],
        system: &'a str,
        _tools: &'a serde_json::Value,
        _events: &'a flume::Sender<ProviderEvent>,
        _options: ModelSettings,
        _session: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let child = system == "child"
                || messages.iter().filter_map(Message::user_text).next_back() == Some(CHILD_PROMPT);
            let content = if child {
                self.entered.send(()).unwrap();
                self.release.recv_async().await.unwrap();
                ContentBlock::Text {
                    text: RESPONSE.into(),
                }
            } else if self.root_requests.fetch_add(1, Ordering::SeqCst) == 0 {
                ContentBlock::ToolUse {
                    id: CHILD_CALL_ID.into(),
                    name: self.tool.clone(),
                    input: serde_json::json!({}),
                    thought_signature: None,
                }
            } else {
                ContentBlock::Text {
                    text: RESPONSE.into(),
                }
            };
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![content],
                    ..Message::user(String::new())
                },
                usage: TokenUsage::default(),
                stop_reason: Some(if child || self.root_requests.load(Ordering::SeqCst) > 1 {
                    StopReason::EndTurn
                } else {
                    StopReason::ToolUse
                }),
            })
        })
    }
}

#[test_case(None; "active_child_rejected")]
#[test_case(Some(false); "late_child_result_after_abort")]
#[test_case(Some(true); "late_child_result_after_drop")]
fn rejects_active_managed_child_without_cancelling_it(drop_preparation: Option<bool>) {
    with_event_loop(|event_loop| {
        let (index, path, requests, host) =
            setup_with_registry(event_loop, Arc::clone(ToolRegistry::global()));
        let names = child_names();
        host.load_source(
            &names.plugin,
            &format!(
                r#"
            local sessions = {{}}
            makima.api.register_command({{
                name = "{CHILD_COMMAND}", tui_only = false,
                handler = function(_, ctx)
                    local child, err = makima.agent.spawn(ctx, {{
                        name = "approval child", system = "child",
                        tools = makima.json.decode('[]'), inherit_provider = true,
                        auto_deliver = {auto_deliver},
                    }})
                    assert(child, err)
                    sessions[#sessions + 1] = child
                    local ticket, send_err = assert(child:send(ctx, "{CHILD_PROMPT}", {{ when = "idle" }})):wait(ctx)
                    assert(ticket, send_err)
                end,
            }})
        "#,
                auto_deliver = drop_preparation.is_some()
            ),
        )
        .unwrap();
        event_loop.sessions[index]
            .handles
            .session
            .permissions
            .set_session_yolo(Some(true));
        let (entered, entry) = flume::bounded(1);
        let (release, gate) = flume::bounded(1);
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let provider = Arc::new(ChildProvider {
            tool: names.tool,
            entered,
            release: gate,
            root_requests: AtomicUsize::new(1),
        });
        apply_patch(&actor, model_patch(SOURCE_MODEL, provider.clone()));
        event_loop.set_focused(index);
        event_loop.sync_orchestration();
        let registry = event_loop.ctx.command_runtime.registry.clone();
        let target = event_loop.sessions[index]
            .commands
            .target_for_test()
            .clone();
        smol::spawn(registry.dispatch_input(&target, CHILD_COMMAND.into())).detach();
        entry.recv_timeout(WAIT).unwrap();
        pump_until(event_loop, |_| actor.snapshot().status == ActorStatus::Idle);
        assert_eq!(event_loop.sessions[index].app.status, Status::Idle);
        let children: Vec<_> = manager
            .snapshot()
            .into_iter()
            .filter(|node| node.parent_id == Some(root))
            .collect();
        assert_eq!(children.len(), 1);
        let child = manager.actor(children[0].agent_id).unwrap();
        if let Some(drop_preparation) = drop_preparation {
            let initial_calls = provider.root_requests.load(Ordering::SeqCst);
            release.send(()).unwrap();
            // An Idle status shows before a turn's outcome is published, and
            // approval refuses a subtree with a publication still pending.
            pump_until(event_loop, |event_loop| {
                provider.root_requests.load(Ordering::SeqCst) == initial_calls + 1
                    && manager.prepare_idle_subtree(root).is_ok()
                    && event_loop.sessions[index].app.status == Status::Idle
            });
            let preparation = hold_preparation(event_loop);
            approve(event_loop, index, true);
            preparation.entered();
            let frozen = actor.committed_history();
            let calls = provider.root_requests.load(Ordering::SeqCst);
            let ticket = child
                .submit(
                    AgentInput::new(CHILD_PROMPT.into(), Vec::new()),
                    None,
                    CHILD_PROMPT.into(),
                    SubmitWhen::Queue.into(),
                )
                .unwrap();
            entry.recv_timeout(WAIT).unwrap();
            release.send(()).unwrap();
            smol::block_on(ticket.wait());
            pump_until(event_loop, |_| child.snapshot().status == ActorStatus::Idle);
            assert_eq!(provider.root_requests.load(Ordering::SeqCst), calls);
            let source = actor.prepare_idle();
            assert!(source.is_err(), "approval source guard was released early");
            assert!(Arc::ptr_eq(&frozen, &actor.committed_history()));
            if drop_preparation {
                let port = event_loop.ctx.lua_event_handle.clone();
                connect(event_loop, index, &port, |_| {});
                let runtime = &mut event_loop.sessions[index];
                runtime.pending_approval = None;
                runtime.app.plan_approval_pending = false;
            } else {
                event_loop.dispatch(index, vec![Action::CancelPlanApproval]);
                let news = next_news(event_loop, index);
                assert_eq!(news.1, Ok(Approved::Cancelled));
                show(event_loop, index, news);
            }
            pump_until(event_loop, |event_loop| {
                provider.root_requests.load(Ordering::SeqCst) > calls
                    && actor.prepare_idle().is_ok()
                    && event_loop.sessions[index].app.status == Status::Idle
            });
            assert_eq!(provider.root_requests.load(Ordering::SeqCst), calls + 1);
            assert_eq!(event_loop.sessions[index].app.root_mode(), Mode::Plan);
            assert!(requests.is_empty());
            shutdown_manager(&manager);
            return;
        }
        let child_before = child.snapshot();
        assert!(matches!(child_before.status, ActorStatus::Running(_)));
        let history = actor.committed_history();
        let recent = stored_recents(&event_loop.ctx.storage).unwrap();
        let saved = saved_defaults(event_loop);
        let run = event_loop.sessions[index].app.run_id;
        let config = actor.effective_config().unwrap();
        approve(event_loop, index, true);
        settle(event_loop, index);
        assert_eq!(
            event_loop.sessions[index].app.last_notice(),
            Some(APPROVAL_BUSY)
        );
        assert_eq!(event_loop.sessions[index].app.run_id, run);
        assert!(Arc::ptr_eq(&config, &actor.effective_config().unwrap()));
        assert_eq!(child.snapshot().status, child_before.status);
        assert_eq!(child.snapshot().active_turn, child_before.active_turn);
        assert_eq!(child.snapshot().lifecycle, child_before.lifecycle);
        assert!(Arc::ptr_eq(&history, &actor.committed_history()));
        assert_eq!(stored_recents(&event_loop.ctx.storage).unwrap(), recent);
        assert_eq!(saved_defaults(event_loop), saved);
        assert_eq!(event_loop.sessions[index].app.root_mode(), Mode::Plan);
        assert_eq!(
            event_loop.sessions[index].app.state.plan.path(),
            Some(path.as_path())
        );
        assert!(requests.is_empty());
        release.send(()).unwrap();
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].app.status == Status::Idle
                && child.snapshot().status == ActorStatus::Idle
        });
        assert!(matches!(
            child.snapshot().latest,
            Some(makima_agent::TurnOutcome::Completed { turn_id, .. })
                if Some(turn_id) == child_before.active_turn
        ));
        shutdown_manager(&manager);
    });
}

#[test_case(false; "keep_context")]
#[test_case(true; "clear_context")]
fn historical_child_approval_never_falls_back_to_root(clear_context: bool) {
    with_event_loop(|event_loop| {
        let (index, path, requests, _host) = setup(event_loop);
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let config = actor.effective_config().unwrap();
        let history = actor.committed_history();
        let run_id = event_loop.sessions[index].app.run_id;
        let app = &mut event_loop.sessions[index].app;
        let mut child = crate::chat::Chat::new(
            CHILD_PROMPT.into(),
            app.ui_config.clone(),
            app.lua_event_handle.clone(),
            Arc::clone(&app.theme_provider),
        );
        child.agent_id = Some(makima_agent::AgentId::generate());
        child.subagent_id = Some(CHILD_PROMPT.into());
        app.chats.push(child);
        app.active_chat = 1;
        event_loop.sync_orchestration();
        event_loop.sessions[index].approve_plan(
            clear_context,
            ModelSelectionPatch::default(),
            false,
            false,
            path.clone(),
        );
        settle(event_loop, index);
        assert!(event_loop.sessions[index].app.last_notice().is_some());
        assert_eq!(event_loop.sessions[index].app.run_id, run_id);
        assert_eq!(
            event_loop.sessions[index].app.state.plan.path(),
            Some(path.as_path())
        );
        assert!(Arc::ptr_eq(&config, &actor.effective_config().unwrap()));
        assert!(Arc::ptr_eq(&history, &actor.committed_history()));
        assert!(requests.is_empty());
        shutdown_manager(&manager);
    });
}

#[test_case(false, false, false, false, false; "keep_context")]
#[test_case(true, false, false, false, false; "clear_context")]
#[test_case(true, true, false, false, false; "checkpoint_failure")]
#[test_case(true, false, true, false, false; "checkpoint_deadline")]
#[test_case(true, true, true, false, false; "checkpoint_deadline_with_late_failure")]
#[test_case(true, false, true, true, false; "checkpoint_escape")]
#[test_case(true, false, true, false, true; "checkpoint_lock_loss")]
#[test_case(false, false, false, false, true; "keep_context_lock_loss")]
fn managed_child_approval_is_pinned(
    clear_context: bool,
    fail_checkpoint: bool,
    delay_checkpoint: bool,
    escape: bool,
    lose_lock: bool,
) {
    managed_child_approval(
        clear_context,
        fail_checkpoint,
        delay_checkpoint,
        escape,
        lose_lock,
        None,
    );
}

enum ChildApprovalFailure {
    Unsupported,
    Cancel,
    Stale,
    RootUnsupported,
    RootCancel,
}

#[test_case(false, false, ChildApprovalFailure::Unsupported; "reject_active")]
#[test_case(true, true, ChildApprovalFailure::Unsupported; "reject_saved_clear_context")]
#[test_case(true, false, ChildApprovalFailure::Cancel; "cancel_active_clear_context")]
#[test_case(false, true, ChildApprovalFailure::Cancel; "cancel_saved")]
#[test_case(false, true, ChildApprovalFailure::Stale; "stale_saved")]
#[test_case(true, true, ChildApprovalFailure::RootUnsupported; "root_reject_saved_clear_context")]
#[test_case(false, true, ChildApprovalFailure::RootCancel; "root_cancel_saved")]
fn child_approval_failure_preserves_selection(
    clear_context: bool,
    saved: bool,
    failure: ChildApprovalFailure,
) {
    managed_child_approval(
        clear_context,
        false,
        false,
        false,
        false,
        Some((saved, failure)),
    );
}

fn managed_child_approval(
    clear_context: bool,
    fail_checkpoint: bool,
    delay_checkpoint: bool,
    escape: bool,
    lose_lock: bool,
    failure: Option<(bool, ChildApprovalFailure)>,
) {
    const CHECKPOINT_FAILURE: &str = "child approval checkpoint failed";
    const CHECKPOINT_FLASH: &str = "history checkpoint failed: child approval checkpoint failed";
    with_event_loop(|event_loop| {
        let (index, path, requests, host) =
            setup_with_registry(event_loop, Arc::clone(ToolRegistry::global()));
        let names = child_names();
        host.load_source(&names.plugin, &child_tool(&names.tool, false))
            .unwrap();
        event_loop.sessions[index]
            .handles
            .session
            .permissions
            .set_session_yolo(Some(true));
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let root_actor = manager.actor(root).unwrap();
        let mode = AgentMode::Build;
        let target = manager.lookup(root).unwrap();
        let reservation =
            reserve_config_change(&target, None, &event_loop.sessions[index].coordinator, None)
                .unwrap();
        smol::block_on(reservation.commit_change(ConfigChange::Mode {
            mode: mode.clone(),
            mode_def: Some(host.event_handle().mode_registry().current(&mode)),
        }))
        .unwrap();
        let (entered, entry) = flume::bounded(1);
        let (release, gate) = flume::bounded(1);
        apply_patch(
            &root_actor,
            model_patch(
                SOURCE_MODEL,
                Arc::new(ChildProvider {
                    tool: names.tool,
                    entered,
                    release: gate,
                    root_requests: AtomicUsize::new(0),
                }),
            ),
        );
        event_loop.submit_text(index, HISTORY.into()).unwrap();
        let entry_deadline = Instant::now() + WAIT;
        pump_until(event_loop, |event_loop| {
            if let Some(makima_agent::TurnOutcome::Failed { failure, .. }) =
                root_actor.snapshot().latest
            {
                panic!(
                    "root failed before pinned child start: {}",
                    failure.diagnostic
                );
            }
            let history = root_actor.committed_history();
            for message in history.iter() {
                for block in &message.content {
                    if let ContentBlock::ToolResult {
                        is_error: true,
                        content,
                        ..
                    } = block
                    {
                        panic!("pinned child tool failed before provider start: {content:?}");
                    }
                }
            }
            assert!(
                !entry.is_empty() || Instant::now() < entry_deadline,
                "pinned child provider not entered: root={:?}, app={:?}, graph={:?}, history={history:?}",
                root_actor.snapshot(),
                event_loop.sessions[index].app.status,
                manager.snapshot()
            );
            !entry.is_empty()
        });
        entry.recv_timeout(WAIT).unwrap();
        let child_id = manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id == Some(root))
            .unwrap()
            .agent_id;
        let child = manager.actor(child_id).unwrap();
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index]
                .app
                .chats
                .iter()
                .any(|chat| chat.agent_id == Some(child_id))
        });
        assert!(child.committed_message_count() > 0);
        let child_chat = event_loop.sessions[index]
            .app
            .chats
            .iter()
            .find(|chat| chat.agent_id == Some(child_id))
            .unwrap();
        let child_key = child_chat.subagent_id.clone().unwrap();
        manager.journal().record_post(
            child_id,
            makima_domain::Post {
                text: CHILD_PROMPT.into(),
                level: makima_domain::PostLevel::Info,
                agent: None,
            },
        );
        pump_until(event_loop, |event_loop| {
            let app = &event_loop.sessions[index].app;
            let chat = &app.chats[app.agent_chat_index[&child_id]];
            matches!(chat.last_message_role(), Some(DisplayRole::Post(_)))
        });
        let app = &event_loop.sessions[index].app;
        let chat = &app.chats[app.agent_chat_index[&child_id]];
        assert_eq!(chat.last_message_text(), CHILD_PROMPT);
        assert_eq!(
            chat.last_message_role(),
            Some(&DisplayRole::Post(makima_domain::PostLevel::Info))
        );
        let child_events = child.subscribe_events();
        release.send(()).unwrap();
        let idle_deadline = Instant::now() + WAIT;
        loop {
            let event = child_events
                .recv_timeout(idle_deadline.saturating_duration_since(Instant::now()))
                .expect("pinned child setup did not become idle");
            if matches!(event, ActorEvent::Idle { agent_id, .. } if agent_id == child_id) {
                break;
            }
        }
        let settled_deadline = Instant::now() + WAIT;
        pump_until(event_loop, |event_loop| {
            let settled = child.snapshot().status == ActorStatus::Idle
                && root_actor.snapshot().status == ActorStatus::Idle
                && event_loop.sessions[index].app.status == Status::Idle;
            assert!(
                settled || Instant::now() < settled_deadline,
                "pinned child setup did not settle: root={:?}, child={:?}, app={:?}",
                root_actor.snapshot(),
                child.snapshot(),
                event_loop.sessions[index].app.status
            );
            settled
        });
        let mode = AgentMode::Plan(path.clone());
        let ticket = child.reserve_prepared_operation(None).unwrap();
        smol::block_on(ticket.commit_when_ready(Some(ConfigChange::Mode {
            mode: mode.clone(),
            mode_def: Some(host.event_handle().mode_registry().current(&mode)),
        })))
        .unwrap();
        let config = child.effective_config().unwrap();
        let child_epoch = history_epoch(&child);
        let record = manager.journal().agent(child_id).unwrap();
        assert_eq!(record.transcript_key, child_key);
        checkpoint(event_loop, index);
        let root_config = root_actor.effective_config().unwrap();
        let root_history = root_actor.committed_history();
        let session = event_loop.sessions[index].id();
        let root_run = event_loop.sessions[index].app.run_id;
        let child_chat = event_loop.sessions[index]
            .app
            .chats
            .iter()
            .position(|chat| chat.agent_id == Some(child_id))
            .unwrap();
        if matches!(
            &failure,
            Some((
                _,
                ChildApprovalFailure::RootUnsupported | ChildApprovalFailure::RootCancel
            ))
        ) {
            let mode = AgentMode::Plan(path.clone());
            let reservation = reserve_config_change(
                &manager.lookup(root).unwrap(),
                None,
                &event_loop.sessions[index].coordinator,
                None,
            )
            .unwrap();
            smol::block_on(reservation.commit_change(ConfigChange::Mode {
                mode: mode.clone(),
                mode_def: Some(host.event_handle().mode_registry().current(&mode)),
            }))
            .unwrap();
            event_loop.settle_calls();
            event_loop.sessions[index].follow_config();
            event_loop.sync_orchestration();
            stage_with_picker(event_loop, index);
            if matches!(&failure, Some((_, ChildApprovalFailure::RootUnsupported))) {
                let prepare = preparer(&event_loop.ctx);
                set_preparer(
                    &event_loop.ctx,
                    Arc::new(move |spec| {
                        let prepared = prepare(spec);
                        Box::pin(async move {
                            let mut prepared = prepared.await?;
                            prepared.model.thinking_support = Some(ThinkingSupport::No);
                            Ok(prepared)
                        })
                    }),
                );
            }
            let root_config = root_actor.effective_config().unwrap();
            let root_history = root_actor.committed_history();
            let cancels = matches!(&failure, Some((_, ChildApprovalFailure::RootCancel)));
            let preparation = cancels.then(|| hold_preparation(event_loop));
            approve_selection(event_loop, index, clear_context, &path);
            event_loop.sessions[index].app.active_chat = child_chat;
            event_loop.sessions[index].app.sync_focused_queue();
            event_loop.sync_orchestration();
            assert!(!event_loop.sessions[index].app.plan_approval_pending);
            if let Some(preparation) = &preparation {
                preparation.entered();
                event_loop.sessions[index].end_plan_approval();
            }
            let news = next_news(event_loop, index);
            match &news.1 {
                Ok(outcome) => assert!(cancels && *outcome == Approved::Cancelled),
                Err(error) => {
                    assert!(error.contains(&SessionOptionError::ThinkingUnsupported.to_string()));
                }
            }
            show(event_loop, index, news);
            assert!(event_loop.sessions[index].pending_approval.is_none());
            assert!(!event_loop.sessions[index].app.plan_approval_pending);
            event_loop.sessions[index].app.active_chat = 0;
            event_loop.sessions[index].app.sync_focused_queue();
            event_loop.sync_orchestration();
            assert!(!event_loop.sessions[index].app.plan_approval_pending);
            assert_eq!(
                event_loop.sessions[index]
                    .app
                    .plan_form
                    .implementation_selection(),
                &implementation_selection()
            );
            assert!(Arc::ptr_eq(
                &root_config,
                &root_actor.effective_config().unwrap()
            ));
            assert!(Arc::ptr_eq(&root_history, &root_actor.committed_history()));
            assert!(Arc::ptr_eq(&config, &child.effective_config().unwrap()));
            assert!(requests.is_empty());
            shutdown_manager(&manager);
            return;
        }
        event_loop.sessions[index].app.active_chat = child_chat;
        event_loop.sessions[index].app.sync_focused_queue();
        event_loop.sync_orchestration();
        stage_with_picker(event_loop, index);
        let history = child.committed_history();
        let defaults = saved_defaults(event_loop);
        let recents = stored_recents(&event_loop.ctx.storage).unwrap();
        if matches!(&failure, Some((_, ChildApprovalFailure::Unsupported))) {
            let prepare = preparer(&event_loop.ctx);
            set_preparer(
                &event_loop.ctx,
                Arc::new(move |spec| {
                    let prepared = prepare(spec);
                    Box::pin(async move {
                        let mut prepared = prepared.await?;
                        prepared.model.thinking_support = Some(ThinkingSupport::No);
                        Ok(prepared)
                    })
                }),
            );
        }
        let pending_fast_model = seed_pending_fast(event_loop, index);
        let held = lose_lock && !clear_context
            || matches!(
                &failure,
                Some((
                    _,
                    ChildApprovalFailure::Cancel | ChildApprovalFailure::Stale
                ))
            );
        let preparation = held.then(|| hold_preparation(event_loop));
        let (checkpoint_release, checkpoint_gate) = flume::bounded(1);
        let (checkpoint_entered, checkpoint_entry) = flume::bounded(1);
        let (expire, expiration) = flume::bounded::<()>(1);
        if fail_checkpoint || delay_checkpoint {
            hook_child_checkpoint(event_loop, index, move |publish| {
                Box::new(move |snapshot, publication| {
                    Box::pin(async move {
                        if delay_checkpoint {
                            checkpoint_entered.send(()).unwrap();
                            publication.cancelled().await;
                            checkpoint_gate
                                .recv_async()
                                .await
                                .map_err(|error| error.to_string())?;
                        }
                        if fail_checkpoint {
                            Err(CHECKPOINT_FAILURE.into())
                        } else {
                            publish(snapshot, publication).await
                        }
                    })
                })
            });
        }
        if delay_checkpoint {
            let port = event_loop.ctx.lua_event_handle.clone();
            connect(event_loop, index, &port, |control| {
                control.checkpoint_deadline = Arc::new(move || {
                    let expiration = expiration.clone();
                    Box::pin(async move {
                        if expiration.recv_async().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    })
                });
            });
        }
        approve_selection(event_loop, index, clear_context, &path);
        assert_pending_fast(event_loop, index, Some(&pending_fast_model));
        assert!(event_loop.sessions[index].pending_approval.is_some());
        if let Some(preparation) = &preparation {
            preparation.entered();
        }
        if let Some((saved, failure)) = failure {
            let mut selection = implementation_selection();
            if matches!(failure, ChildApprovalFailure::Stale) {
                selection.settings.fast = Some(true);
                event_loop.sessions[index]
                    .app
                    .stage_plan_selection(selection.clone());
            }
            if saved {
                event_loop.sessions[index].app.active_chat = 0;
                event_loop.sessions[index].app.sync_focused_queue();
                event_loop.sync_orchestration();
                assert!(!event_loop.sessions[index].app.plan_approval_pending);
            }
            let expected = match failure {
                ChildApprovalFailure::Unsupported => {
                    Some(SessionOptionError::ThinkingUnsupported.to_string())
                }
                ChildApprovalFailure::Cancel => {
                    event_loop.sessions[index].end_plan_approval();
                    None
                }
                ChildApprovalFailure::Stale => {
                    preparation.as_ref().unwrap().release();
                    Some(APPROVAL_CHANGED.into())
                }
                ChildApprovalFailure::RootUnsupported | ChildApprovalFailure::RootCancel => {
                    unreachable!()
                }
            };
            let news = next_news(event_loop, index);
            match &expected {
                Some(expected) => assert!(news.1.as_ref().unwrap_err().contains(expected)),
                None => assert_eq!(news.1, Ok(Approved::Cancelled)),
            }
            let notice = news.1.clone().err();
            show(event_loop, index, news);
            assert!(event_loop.sessions[index].pending_approval.is_none());
            assert_eq!(
                event_loop.sessions[index].app.last_notice(),
                notice.as_deref()
            );
            event_loop.sessions[index].app.active_chat = child_chat;
            event_loop.sessions[index].app.sync_focused_queue();
            event_loop.sync_orchestration();
            assert!(!event_loop.sessions[index].app.plan_approval_pending);
            assert_eq!(
                event_loop.sessions[index]
                    .app
                    .plan_form
                    .implementation_selection(),
                &selection
            );
            assert!(Arc::ptr_eq(&config, &child.effective_config().unwrap()));
            assert!(Arc::ptr_eq(&history, &child.committed_history()));
            assert_pending_fast(event_loop, index, Some(&pending_fast_model));
            assert_eq!(
                child.effective_config().unwrap().mode,
                AgentMode::Plan(path)
            );
            assert!(Arc::ptr_eq(
                &root_config,
                &root_actor.effective_config().unwrap()
            ));
            assert!(Arc::ptr_eq(&root_history, &root_actor.committed_history()));
            assert_eq!(saved_defaults(event_loop), defaults);
            assert_eq!(stored_recents(&event_loop.ctx.storage).unwrap(), recents);
            assert!(requests.is_empty());
            shutdown_manager(&manager);
            return;
        }
        event_loop.sessions[index].app.active_chat = 0;
        event_loop.sessions[index].app.sync_focused_queue();
        if lose_lock && !clear_context {
            lose_lease(event_loop, index);
            let news = next_news(event_loop, index);
            assert_eq!(news.1, Ok(Approved::Cancelled));
            show(event_loop, index, news);
            assert!(event_loop.sessions[index].pending_approval.is_none());
            drop(child.prepare_idle().expect(LOCK_LOST_MSG));
            assert!(Arc::ptr_eq(&config, &child.effective_config().unwrap()));
            assert_eq!(history_epoch(&child), child_epoch);
            assert!(requests.is_empty());
            shutdown_manager(&manager);
            return;
        }
        if delay_checkpoint {
            checkpoint_entry.recv_timeout(WAIT).unwrap();
            if lose_lock {
                lose_lease(event_loop, index);
            } else if escape {
                event_loop.sessions[index].end_plan_approval();
                event_loop.settle_calls();
            } else {
                expire.send(()).unwrap();
            }
            checkpoint_release.send(()).unwrap();
            let news = next_news(event_loop, index);
            let error = news.1.as_ref().unwrap_err();
            assert!(escape || lose_lock || error == APPROVAL_CHECKPOINT_TIMEOUT);
            show(event_loop, index, news);
            assert!(event_loop.sessions[index].pending_approval.is_none());
            assert!(!event_loop.sessions[index].app.plan_approval_pending);
            drop(
                child
                    .prepare_idle()
                    .expect("deadline must release actor reservation"),
            );
            assert!(Arc::ptr_eq(&config, &child.effective_config().unwrap()));
            assert_eq!(history_epoch(&child), child_epoch);
            assert_pending_fast(event_loop, index, Some(&pending_fast_model));
            assert!(requests.is_empty());
            drop(checkpoint_release);
            event_loop.sessions[index].app.active_chat = child_chat;
            event_loop.sessions[index].app.sync_focused_queue();
            assert!(!event_loop.sessions[index].app.plan_approval_pending);
            if lose_lock {
                assert_eq!(
                    event_loop.sessions[index].app.last_notice(),
                    Some(LOCK_LOST_MSG)
                );
                shutdown_manager(&manager);
                return;
            }
            assert_eq!(
                event_loop.sessions[index]
                    .app
                    .plan_form
                    .implementation_selection(),
                &implementation_selection()
            );
            approve_selection(event_loop, index, clear_context, &path);
            assert!(event_loop.sessions[index].pending_approval.is_some());
        }
        let mut turn_events = 0;
        let news = next_news_with(event_loop, index, |event| {
            turn_events += usize::from(OF_A_TURN.contains(&event));
        });
        assert_eq!(turn_events, 0, "the turn was told of before the approval");
        let fail_checkpoint = fail_checkpoint && !delay_checkpoint;
        if !fail_checkpoint {
            if let Err(error) = &news.1 {
                panic!("child commit failed: {error}");
            }
            // The user gives up too late.
            event_loop.sessions[index].end_plan_approval();
            assert!(event_loop.sessions[index].pending_approval.is_some());
        }
        let input = &mut event_loop.sessions[index].app.input_box;
        input.set_input(DRAFT.into());
        show(event_loop, index, news);
        let input = &event_loop.sessions[index].app.input_box;
        assert_eq!(input.buffer.value(), DRAFT, "typed while it was approved");
        assert!(event_loop.sessions[index].pending_approval.is_none());
        assert_pending_fast(event_loop, index, Some(&pending_fast_model));
        if fail_checkpoint {
            let idle = child
                .prepare_idle()
                .expect("failed checkpoint must release actor reservation");
            drop(idle);
            assert!(Arc::ptr_eq(&config, &child.effective_config().unwrap()));
            assert_eq!(history_epoch(&child), child_epoch);
            assert!(requests.is_empty());
            assert_eq!(
                event_loop.sessions[index].app.last_notice(),
                Some(CHECKPOINT_FLASH)
            );
            event_loop.sessions[index].app.active_chat = child_chat;
            event_loop.sessions[index].app.sync_focused_queue();
            event_loop.sync_orchestration();
            assert!(!event_loop.sessions[index].app.plan_approval_pending);
            assert_eq!(
                event_loop.sessions[index]
                    .app
                    .plan_form
                    .implementation_selection(),
                &implementation_selection()
            );
            approve_selection(event_loop, index, clear_context, &path);
            let retry = next_news(event_loop, index);
            show(event_loop, index, retry);
        }
        {
            let prompt = expected_prompt(&path, false);
            pump_until(event_loop, |event_loop| {
                let rows = event_loop.sessions[index].app.chats[child_chat].messages();
                let place = rows.iter().rposition(|row| row.text == prompt);
                place.is_some_and(|place| rows[place - 1].plan_path.is_some())
            });
            pump_until(event_loop, |_| !requests.is_empty());
            let (model, options, messages, _) = requests.recv_timeout(WAIT).unwrap();
            assert_eq!(model, model_id(TARGET_MODEL));
            assert_eq!(options, implementation_options());
            assert_eq!(
                messages
                    .iter()
                    .any(|message| message.user_text() == Some(CHILD_PROMPT)),
                !clear_context
            );
            assert_actor_selection(&child, TARGET_MODEL, implementation_options());
            pump_until(event_loop, |_| child.snapshot().status == ActorStatus::Idle);
            checkpoint(event_loop, index);
            let restored = AppSession::load(session, &event_loop.ctx.storage).unwrap();
            assert_eq!(restored.agents()[&child_id].transcript_key, child_key);
            let view = restored.latest_state().unwrap();
            let config = view.scopes[&Some(child_id)].config.as_ref().unwrap();
            assert_eq!(config.model, model_id(TARGET_MODEL));
            assert_eq!(config.thinking, Some(options.thinking.into()));
            assert_eq!(config.fast, options.fast);
            assert_eq!(config.mode.id, ModeId::Build.key());
            event_loop.sessions[index].app.active_chat = child_chat;
            event_loop.sessions[index].app.sync_focused_queue();
            assert!(!event_loop.sessions[index].app.plan_approval_pending);
            assert_eq!(
                event_loop.sessions[index]
                    .app
                    .plan_form
                    .implementation_selection(),
                &ModelSelectionPatch::default()
            );
        }
        assert!(Arc::ptr_eq(
            &root_config,
            &root_actor.effective_config().unwrap()
        ));
        assert!(Arc::ptr_eq(&root_history, &root_actor.committed_history()));
        assert_eq!(event_loop.sessions[index].id(), session);
        assert_eq!(event_loop.sessions[index].app.run_id, root_run);
        shutdown_manager(&manager);
    });
}

fn setup(
    event_loop: &mut EventLoop<'_>,
) -> (usize, PathBuf, flume::Receiver<RecordedRequest>, PluginHost) {
    setup_with_registry(event_loop, Arc::new(ToolRegistry::new()))
}

fn setup_with_registry(
    event_loop: &mut EventLoop<'_>,
    registry: Arc<ToolRegistry>,
) -> (usize, PathBuf, flume::Receiver<RecordedRequest>, PluginHost) {
    let host = PluginHost::with_command_registry(
        BUNDLE,
        registry,
        event_loop.ctx.command_runtime.registry.clone(),
        false,
        makima_lua::ui_sink::HostUi::Frontend,
    )
    .unwrap();
    host.event_handle()
        .install_orchestration_services(event_loop.ctx.orchestration.clone());
    host.load_source(OBSERVER_PLUGIN, &observer()).unwrap();
    event_loop.use_plugins_of(host.event_handle());
    let path = PathBuf::from(&event_loop.ctx.workspace_cwd).join(PLAN_FILE);
    fs::write(&path, PLAN).unwrap();
    let (requests, receiver) = flume::unbounded();
    let mut session = AppSession::new(model_id(SOURCE_MODEL), &event_loop.ctx.workspace_cwd);
    session.meta.mode = Some(StoredMode::Plan);
    let root = AgentId::generate();
    session.bind_root_id(root).unwrap();
    session.push_state(StoredStateRecord {
        seq: 1,
        agent: None,
        generation: 0,
        change: StateChange::Plugin {
            key: PLAN_STATE_KEY.into(),
            version: PLAN_STATE_VERSION,
            value: Some(
                serde_json::to_value(PlanSlot::from([(
                    root,
                    PlanEntry {
                        path: path.clone(),
                        written: true,
                        approved: None,
                        staged_model: Some(implementation_selection()),
                        model_picked: false,
                    },
                )]))
                .unwrap(),
            ),
        },
    });
    session.meta.thinking = Some(DomainThinkingConfig::Off.into());
    session.meta.fast = true;
    session
        .resolve_legacy_mode(
            event_loop
                .ctx
                .lua_event_handle
                .host_for_test()
                .mode_registry()
                .current(&AgentMode::Plan(path.clone()))
                .stored_snapshot(&AgentMode::Plan(path.clone())),
        )
        .unwrap();
    session.push_message(Message::user(HISTORY.into()));
    let runtime = event_loop
        .ctx
        .spawn_runtime_with_provider(
            session,
            Some(PreparedProvider {
                model: capable_model(model_id(SOURCE_MODEL)),
                provider: Arc::new(RecordingProvider {
                    requests: requests.clone(),
                    release: None,
                }),
            }),
        )
        .unwrap();
    let index = event_loop.sessions.len();
    event_loop.push_runtime(runtime);
    event_loop.sessions[index]
        .app
        .stage_plan_selection(implementation_selection());
    set_preparer(
        &event_loop.ctx,
        sync_preparer(move |model| {
            Ok(PreparedProvider {
                model: capable_model(model.id),
                provider: Arc::new(RecordingProvider {
                    requests: requests.clone(),
                    release: None,
                }),
            })
        }),
    );
    (index, path, receiver, host)
}

fn press(event_loop: &mut EventLoop<'_>, key_event: KeyEvent) {
    event_loop.handle_input(Event::Key(key_event));
}

/// Reopening the form resets its selection to the first row.
fn choose_form_row(event_loop: &mut EventLoop<'_>, index: usize, row: usize, parallel: bool) {
    event_loop.settle_calls();
    event_loop.set_focused(index);
    event_loop.sync_orchestration();
    if event_loop.sessions[index].app.plan_form.is_visible() {
        press(event_loop, key::PLAN_TOGGLE.to_key_event());
    }
    press(event_loop, key::PLAN_TOGGLE.to_key_event());
    if event_loop.sessions[index].app.plan_form.parallel() != parallel {
        press(event_loop, components::key(KeyCode::Char(' ')));
    }
    for _ in 0..row {
        press(event_loop, components::key(KeyCode::Down));
    }
    event_loop.sessions[index].app.read_asks();
    press(event_loop, components::key(KeyCode::Enter));
}

fn approve(event_loop: &mut EventLoop<'_>, index: usize, fresh: bool) {
    let row = if fresh {
        CLEAR_AND_IMPLEMENT_ROW
    } else {
        IMPLEMENT_ROW
    };
    choose_form_row(event_loop, index, row, true);
}

/// Approves the plan of the selected agent as the form stages it.
fn approve_selection(
    event_loop: &mut EventLoop<'_>,
    index: usize,
    clear_context: bool,
    path: &Path,
) {
    event_loop.sessions[index].approve_plan(
        clear_context,
        implementation_selection(),
        false,
        false,
        path.to_path_buf(),
    );
}

fn expected_prompt(path: &Path, parallel: bool) -> String {
    let plan = PlanContent {
        path: path.display().to_string(),
        content: fs::read_to_string(path).unwrap(),
    };
    implementation_prompt(&plan, parallel)
}

/// What came of an approval, by its number.
type Approval = (u64, Result<Approved, String>);

/// What the worker says of the approval, not yet shown. The events that it told of before that, since
/// this waits, are shown.
fn next_news(event_loop: &mut EventLoop<'_>, index: usize) -> Approval {
    next_news_with(event_loop, index, |_| {})
}

/// {before} gets the kind of each of those events.
fn next_news_with(
    event_loop: &mut EventLoop<'_>,
    index: usize,
    mut before: impl FnMut(&str),
) -> Approval {
    let deadline = Instant::now() + WAIT;
    loop {
        while let Ok(event) = event_loop.internal_rx.try_recv() {
            event_loop.handle_internal(event);
        }
        let app = &mut event_loop.sessions[index].app;
        // One by one, as events of the turn may be right behind the answer.
        let line = app.hear_next();
        if let Some(approved) = app.approved.take() {
            return approved;
        }
        match line {
            Some(line) if line["method"] == SESSION_EVENT => {
                before(line["params"]["event"]["type"].as_str().unwrap());
            }
            Some(_) => {}
            None => std::thread::yield_now(),
        }
        match event_loop.sessions[index].app.take_for_loop() {
            Some(ForLoop::Event(envelope)) => event_loop.handle_agent(index, envelope),
            Some(ForLoop::Command(event)) => event_loop.handle_command(index, event),
            Some(ForLoop::Resumed) => panic!("the link was never away"),
            None => {}
        }
        assert!(Instant::now() < deadline, "the approval got no answer");
    }
}

/// Shows what came of the approval.
fn show(event_loop: &mut EventLoop<'_>, index: usize, news: Approval) {
    event_loop.sessions[index].app.approved = Some(news);
    event_loop.settle_approval(index);
}

/// Lets the client show what came of the approval.
fn settle(event_loop: &mut EventLoop<'_>, index: usize) {
    pump_until(event_loop, |event_loop| {
        let runtime = &event_loop.sessions[index];
        runtime.pending_approval.is_none() && !runtime.app.plan_approval_pending
    });
}

/// Something the worker does that waits for the test.
struct Held {
    entry: flume::Receiver<()>,
    release: flume::Sender<()>,
}

struct Gate {
    entered: flume::Sender<()>,
    released: flume::Receiver<()>,
}

impl Held {
    fn new() -> (Self, Gate) {
        let (entered, entry) = flume::unbounded();
        let (release, released) = flume::unbounded();
        (Self { entry, release }, Gate { entered, released })
    }

    fn entered(&self) {
        self.entry.recv_timeout(WAIT).unwrap();
    }

    /// Who waited may be cancelled by now.
    fn release(&self) {
        let _ = self.release.send(());
    }
}

impl Gate {
    /// Goes on once it is released, or nobody holds it any more.
    async fn pass(self) {
        let _ = self.entered.send(());
        let _ = self.released.recv_async().await;
    }
}

/// The next preparation of a model waits. The worker has read the plan and
/// what it changes by then, and saved nothing.
fn hold_preparation(event_loop: &EventLoop<'_>) -> Held {
    let prepare = preparer(&event_loop.ctx);
    let (held, gate) = Held::new();
    let gate = Mutex::new(Some(gate));
    set_preparer(
        &event_loop.ctx,
        Arc::new(move |model| {
            let prepared = prepare(model);
            let gate = gate.lock().unwrap().take();
            Box::pin(async move {
                if let Some(gate) = gate {
                    gate.pass().await;
                }
                prepared.await
            })
        }),
    );
    held
}

/// Has another process take the session, and the tab hear of it.
fn lose_lease(event_loop: &mut EventLoop<'_>, index: usize) {
    let id = event_loop.sessions[index].id();
    event_loop.ctx.host().lose_lease_for_test(id, false);
    let heard = poll_until(WAIT, || {
        event_loop.hear_unshown();
        event_loop.sessions[index].follow_end().then_some(())
    });
    assert!(smol::block_on(heard).is_some());
}

/// Has {hook} stand in for how the next change of a child is saved.
fn hook_child_checkpoint(
    event_loop: &EventLoop<'_>,
    index: usize,
    hook: impl FnOnce(PreparedPublication) -> PreparedPublication + Send + 'static,
) {
    let orchestration: &Arc<AgentOrchestration> = &event_loop.ctx.orchestration;
    let id = event_loop.sessions[index].id();
    let reserve = event_loop.ctx.host().config_mutations_for_test(id);
    let hook = Arc::new(Mutex::new(Some(hook)));
    let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
    let target = manager.lookup(root).unwrap();
    let template = orchestration.template(&target).unwrap();
    orchestration.register_root(
        TrustedTarget { target, template },
        Some(Arc::new(move |target, publication| {
            let mutation = reserve(target, publication)?;
            let hook = Arc::clone(&hook);
            Ok(Box::new(move |config, claim| {
                let mut transaction = mutation(config, claim)?;
                if let Some(hook) = hook.lock().unwrap().take() {
                    transaction.publish = hook(transaction.publish);
                }
                Ok(transaction)
            }))
        })),
    );
}

enum RootCheckpoint {
    Fail(&'static str),
    /// Before it is saved.
    Hold(Gate),
    /// Once it is, and before anybody hears of it.
    HoldSaved(Gate),
}

/// Does {next} to the next change of the root that is saved.
struct HookedWriter {
    inner: Arc<dyn CheckpointWriter<SessionCheckpoint>>,
    next: Mutex<Option<RootCheckpoint>>,
}

impl CheckpointWriter<SessionCheckpoint> for HookedWriter {
    fn checkpoint(&self, request: CheckpointRequest<SessionCheckpoint>) -> CheckpointFuture {
        self.inner.checkpoint(request)
    }

    fn checkpoint_guarded(
        &self,
        request: CheckpointRequest<SessionCheckpoint>,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> CheckpointFuture {
        let inner = Arc::clone(&self.inner);
        match self.next.lock().unwrap().take() {
            None => inner.checkpoint_guarded(request, publication, claim),
            Some(RootCheckpoint::Fail(message)) => {
                let session_id = request.session_id;
                Box::pin(async move {
                    Err(CheckpointError::Save {
                        session_id,
                        message: message.into(),
                    })
                })
            }
            Some(RootCheckpoint::Hold(gate)) => Box::pin(async move {
                gate.pass().await;
                inner.checkpoint_guarded(request, publication, claim).await
            }),
            Some(RootCheckpoint::HoldSaved(gate)) => Box::pin(async move {
                let saved = inner.checkpoint_guarded(request, publication, claim).await;
                gate.pass().await;
                saved
            }),
        }
    }
}

fn hook_root_checkpoint(event_loop: &EventLoop<'_>, index: usize, next: RootCheckpoint) {
    let coordinator = &event_loop.sessions[index].coordinator;
    let inner = coordinator.rebind_checkpoint_writer(accept_all()).unwrap();
    coordinator
        .rebind_checkpoint_writer(Arc::new(HookedWriter {
            inner,
            next: Mutex::new(Some(next)),
        }))
        .unwrap();
}

fn root_stored_config(event_loop: &EventLoop<'_>, index: usize) -> StoredAgentConfig {
    let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
    manager
        .journal()
        .snapshot()
        .state
        .iter()
        .rev()
        .find_map(|record| match &record.change {
            StateChange::Config(config) if record.agent == Some(root) => Some(config.clone()),
            _ => None,
        })
        .unwrap()
}

fn seed_pending_fast(event_loop: &EventLoop<'_>, index: usize) -> ModelId {
    let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
    let mut config = root_stored_config(event_loop, index);
    let model = config.model.clone();
    config.options.pending_fast_model = Some(model.clone());
    manager
        .journal()
        .commit(JournalCommit {
            changes: vec![JournalChange {
                agent: Some(root),
                generation: manager
                    .actor(root)
                    .unwrap()
                    .config_snapshot()
                    .unwrap()
                    .generation,
                change: StateChange::Config(config),
            }],
            ..Default::default()
        })
        .unwrap();
    model
}

fn assert_pending_fast(event_loop: &EventLoop<'_>, index: usize, model: Option<&ModelId>) {
    assert_eq!(
        root_stored_config(event_loop, index)
            .options
            .pending_fast_model
            .as_ref(),
        model
    );
}

fn apply_patch(actor: &AgentActorHandle, patch: ConfigPatch) -> ConfigCommit {
    let ticket = actor.reserve_prepared_operation(None).unwrap();
    smol::block_on(ticket.commit_when_ready(Some(ConfigChange::Patch(patch))))
        .unwrap()
        .config
}

fn model_patch(spec: &str, provider: Arc<dyn Provider>) -> ConfigPatch {
    ConfigPatch {
        model: Some(PreparedProvider {
            model: Model::from_id(model_id(spec)),
            provider,
        }),
        ..Default::default()
    }
}

fn disable_fast() -> ConfigPatch {
    ConfigPatch {
        fast: Some(false),
        ..Default::default()
    }
}

fn checkpoint(event_loop: &mut EventLoop<'_>, index: usize) {
    let runtime = &mut event_loop.sessions[index];
    runtime.app.persist_input();
    catch_up(runtime);
    let journal = runtime.handles.manager_and_root().0.journal();
    smol::block_on(journal.flush()).unwrap();
    catch_up(runtime);
    runtime.app.hear_saved();
}

fn history_epoch(actor: &AgentActorHandle) -> u64 {
    actor
        .transcript(TranscriptRequest {
            through_turn: None,
            last_messages: 1,
            max_bytes: TRANSCRIPT_PROBE_BYTES,
        })
        .unwrap()
        .epoch
}

fn checkpoint_settled(event_loop: &mut EventLoop<'_>, index: usize) {
    let manager = event_loop.sessions[index].handles.manager_and_root().0;
    smol::block_on(manager.wait_settled());
    checkpoint(event_loop, index);
}

fn assert_preserved(
    event_loop: &EventLoop<'_>,
    host: &PluginHost,
    index: usize,
    path: &Path,
    run_id: u64,
    flash: Option<&str>,
) {
    assert_preserved_selection(
        event_loop,
        host,
        index,
        path,
        run_id,
        flash,
        &implementation_selection(),
    );
}

fn assert_preserved_selection(
    event_loop: &EventLoop<'_>,
    host: &PluginHost,
    index: usize,
    path: &Path,
    run_id: u64,
    flash: Option<&str>,
    selection: &ModelSelectionPatch,
) {
    let app = &event_loop.sessions[index].app;
    assert_eq!(app.last_notice(), flash);
    assert_eq!(app.root_config().model.id, model_id(SOURCE_MODEL));
    assert_eq!(app.root_mode(), Mode::Plan);
    assert_eq!(app.state.plan.path(), Some(path));
    assert_eq!(app.plan_form.implementation_selection(), selection);
    assert_eq!(app.run_id, run_id);
    let journal = app.typed_journal();
    let history = journal.root_history().unwrap();
    assert_eq!(history.messages.len(), 1);
    assert_eq!(history.messages[0].user_text(), Some(HISTORY));
    assert!(!app.plan_approval_pending);
    assert!(observed(event_loop, host, START_COMMAND_PREFIX).is_empty());
}

/// Names and descriptions of the commands the observer plugin registered
/// under `prefix`.
fn observed(event_loop: &EventLoop<'_>, host: &PluginHost, prefix: &str) -> Vec<(String, String)> {
    host.drain_tasks_for_test();
    event_loop
        .ctx
        .command_runtime
        .registry
        .menu()
        .commands
        .iter()
        .filter(|command| command.name.starts_with(prefix))
        .map(|command| (command.name.to_string(), command.summary.to_string()))
        .collect()
}

#[test_case(false, false; "existing_context")]
#[test_case(true, false; "fresh_context")]
#[test_case(false, true; "after_config_only_commit")]
fn dispatch_uses_selected_provider_and_persists_completion(fresh: bool, prior_config: bool) {
    with_event_loop(|event_loop| {
        let (index, path, requests, host) = setup(event_loop);
        if prior_config {
            let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
            let operation = manager
                .actor(root)
                .unwrap()
                .reserve_prepared_operation(None)
                .unwrap();
            operation.resolve(None).unwrap();
            smol::block_on(operation.wait_ready()).unwrap();
            operation.commit().unwrap();
        }
        stage_with_picker(event_loop, index);
        let original_id = event_loop.sessions[index].id();
        let saved = saved_defaults(event_loop);
        let recents = stored_recents(&event_loop.ctx.storage).unwrap();
        let preparation = hold_preparation(event_loop);
        approve(event_loop, index, fresh);
        approve(event_loop, index, fresh);
        preparation.entered();
        assert!(requests.is_empty());
        assert_eq!(event_loop.sessions[index].id(), original_id);
        assert_eq!(stored_recents(&event_loop.ctx.storage).unwrap(), recents);
        assert_eq!(saved_defaults(event_loop), saved);
        assert_eq!(
            event_loop.sessions[index].app.root_config().model.id,
            model_id(SOURCE_MODEL)
        );
        assert!(observed(event_loop, &host, START_COMMAND_PREFIX).is_empty());
        preparation.release();
        pump_until(event_loop, |event_loop| {
            let runtime = &event_loop.sessions[index];
            let (manager, root) = runtime.handles.manager_and_root();
            let actor = manager.actor(root).unwrap();
            runtime.app.status == Status::Idle
                && runtime.app.run_id == actor.presentation_id()
                && !runtime.app.plan_approval_pending
                && actor.snapshot().status == ActorStatus::Idle
                && matches!(
                    actor.snapshot().latest,
                    Some(makima_agent::TurnOutcome::Completed { .. })
                )
                && actor.effective_config().is_some_and(|config| {
                    config.mode == AgentMode::Build && config.model.id == model_id(TARGET_MODEL)
                })
                && !requests.is_empty()
        });
        let starts: Vec<_> = observed(event_loop, &host, START_COMMAND_PREFIX)
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert_eq!(starts, [format!("{START_COMMAND_PREFIX}1")]);
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        assert_eq!(
            event_loop.sessions[index].app.run_id,
            manager.actor(root).unwrap().presentation_id()
        );
        let storage = event_loop.ctx.storage.clone();
        smol::block_on(poll_until(RECENT_MODEL_TIMEOUT, || {
            (stored_recents(&storage).unwrap().first() == Some(&model_id(TARGET_MODEL)))
                .then_some(())
        }))
        .expect(RECENT_MODEL_NEVER_STORED);
        let saved = saved_defaults(event_loop);
        assert_eq!(saved.model, Some(model_id(TARGET_MODEL)));
        assert_eq!(
            saved.thinking.map(DomainThinkingConfig::from),
            Some(implementation_options().thinking)
        );
        DefaultsStore::shared(&event_loop.ctx.storage)
            .persist()
            .unwrap();
        assert_eq!(
            read_model(&event_loop.ctx.storage),
            Some(model_id(TARGET_MODEL))
        );
        let (model, options, messages, _) = requests.recv_timeout(WAIT).unwrap();
        assert_eq!(model, model_id(TARGET_MODEL));
        assert_eq!(options, implementation_options());
        assert_actor_selection(
            &manager.actor(root).unwrap(),
            TARGET_MODEL,
            implementation_options(),
        );
        assert_eq!(
            messages
                .iter()
                .any(|message| message.user_text() == Some(HISTORY)),
            !fresh
        );
        let instruction = messages
            .iter()
            .filter_map(Message::user_text)
            .next_back()
            .unwrap();
        assert!(instruction.contains(&path.display().to_string()));
        assert!(instruction.contains(IMPLEMENT_PARALLEL_HINT));
        assert!(requests.is_empty());
        let runtime = &mut event_loop.sessions[index];
        assert_eq!(runtime.id() == original_id, !fresh);
        if fresh {
            let journal = runtime.app.typed_journal();
            let link = journal.parent().unwrap();
            assert_eq!(link.session, original_id);
            let parent = AppSession::load(original_id, &event_loop.ctx.storage).unwrap();
            let parent_root = parent.root_agent_id().unwrap();
            assert_eq!(
                parent.latest_state().unwrap().scopes[&Some(parent_root)]
                    .config
                    .as_ref()
                    .unwrap()
                    .mode
                    .id,
                ModeId::Plan.key()
            );
            assert!(
                parent
                    .messages()
                    .iter()
                    .any(|message| message.user_text() == Some(HISTORY))
            );
        }
        assert_eq!(runtime.app.root_mode(), Mode::Build);
        assert_eq!(runtime.app.root_config().model.id, model_id(TARGET_MODEL));
        assert_eq!(
            runtime.app.plan_form.implementation_selection(),
            &ModelSelectionPatch::default()
        );
        let (manager, root) = runtime.handles.manager_and_root();
        assert_eq!(
            manager
                .actor(root)
                .unwrap()
                .effective_config()
                .unwrap()
                .mode,
            AgentMode::Build
        );
        let id = runtime.id();
        checkpoint(event_loop, index);
        let restored = AppSession::load(id, &event_loop.ctx.storage).unwrap();
        let view = restored.latest_state().unwrap();
        let config = view.scopes[&Some(root)].config.as_ref().unwrap();
        assert_eq!(config.model, model_id(TARGET_MODEL));
        assert_eq!(config.mode.id, ModeId::Build.key());
        assert_eq!(config.thinking, Some(options.thinking.into()));
        assert_eq!(config.fast, options.fast);
        assert_eq!(
            restored
                .messages()
                .iter()
                .any(|message| message.user_text() == Some(HISTORY)),
            !fresh
        );
        assert!(restored.messages().iter().any(|message| {
            message
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::Text { text } if text == RESPONSE))
        }));
        assert!(requests.is_empty());
    });
}

#[test]
fn mode_transition_emits_once_and_config_only_emits_none() {
    with_event_loop(|event_loop| {
        let (index, _, requests, host) = setup(event_loop);
        let before = observed(event_loop, &host, MODE_COMMAND_PREFIX).len();
        approve(event_loop, index, false);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].app.root_mode() == Mode::Build
                && event_loop.sessions[index].app.status == Status::Idle
                && !requests.is_empty()
        });
        requests.recv_timeout(WAIT).unwrap();
        let _ = event_loop.tick();
        assert_eq!(
            observed(event_loop, &host, MODE_COMMAND_PREFIX).len(),
            before + 1
        );
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        apply_patch(&actor, disable_fast());
        event_loop.sessions[index].follow_config();
        let _ = event_loop.tick();
        assert_eq!(
            observed(event_loop, &host, MODE_COMMAND_PREFIX).len(),
            before + 1
        );
    });
}

#[test]
fn clear_context_links_new_runtime_and_preserves_planning_session() {
    with_event_loop(|event_loop| {
        let (index, path, requests, host) = setup(event_loop);
        let source = event_loop.sessions[index].id();
        let identity = event_loop.sessions[index].generation;
        let command_target = event_loop.sessions[index].commands.target_for_test().id();
        let permissions = Arc::clone(&event_loop.sessions[index].handles.session.permissions);
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let config = manager.actor(root).unwrap().effective_config().unwrap();
        let history = manager.actor(root).unwrap().committed_history();
        event_loop.sessions[index]
            .app
            .input_box
            .set_input(DRAFT.into());
        checkpoint(event_loop, index);
        let preparation = hold_preparation(event_loop);
        approve(event_loop, index, true);
        preparation.entered();
        assert_eq!(event_loop.sessions[index].id(), source);
        preparation.release();
        let news = next_news(event_loop, index);
        assert_eq!(event_loop.sessions[index].id(), source);
        assert!(requests.is_empty());
        show(event_loop, index, news);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].id() != source
                && event_loop.sessions[index].app.status == Status::Idle
                && !requests.is_empty()
        });
        let runtime = &event_loop.sessions[index];
        assert_ne!(identity, runtime.generation);
        assert!(!Arc::ptr_eq(
            &permissions,
            &runtime.handles.session.permissions
        ));
        assert_ne!(runtime.commands.target_for_test().id(), command_target);
        assert_eq!(runtime.app.root_mode(), Mode::Build);
        let link = runtime.app.typed_journal().parent().unwrap().clone();
        assert_eq!(link.session, source);
        requests.recv_timeout(WAIT).unwrap();
        assert!(requests.is_empty());
        assert!(observed(event_loop, &host, RESET_COMMAND).is_empty());
        checkpoint(event_loop, index);
        let implementation =
            AppSession::load(event_loop.sessions[index].id(), &event_loop.ctx.storage).unwrap();
        assert_eq!(implementation.parent(), Some(&link));
        let parent = AppSession::load(source, &event_loop.ctx.storage).unwrap();
        assert_eq!(
            serde_json::to_value(parent.messages()).unwrap(),
            serde_json::to_value(history.as_ref()).unwrap()
        );
        let view = parent.latest_state().unwrap();
        let stored = view.scopes[&Some(root)].config.as_ref().unwrap();
        assert_eq!(stored.model, config.model.id);
        assert_eq!(stored.mode.id, ModeId::Plan.key());
        assert_eq!(parent.meta.input_draft.as_deref(), Some(DRAFT));
        let plans = makima_agent::plan_state::plan_entries(&view).unwrap();
        assert_eq!(plans[&root].path, path);
        assert_eq!(plans[&root].approved.as_ref().unwrap().content, PLAN);
        assert_eq!(plans[&root].staged_model, Some(implementation_selection()));
        assert_eq!(link.message, parent.last_message_id());
    });
}

#[test_case(false; "existing_context")]
#[test_case(true; "fresh_context")]
fn postcommit_cancel_keeps_selected_build_runtime(fresh: bool) {
    with_event_loop(|event_loop| {
        let (index, _, requests, _host) = setup(event_loop);
        let source_id = event_loop.sessions[index].id();
        let (record, recorded) = flume::unbounded();
        let (release, gate) = flume::bounded(1);
        set_preparer(
            &event_loop.ctx,
            sync_preparer(move |model| {
                Ok(PreparedProvider {
                    model,
                    provider: Arc::new(RecordingProvider {
                        requests: record.clone(),
                        release: Some(gate.clone()),
                    }),
                })
            }),
        );
        approve(event_loop, index, fresh);
        pump_until(event_loop, |event_loop| {
            // The model may be asked before the approval is answered here. Until then the key would
            // take the approval back, which is too late, and the turn would go on.
            event_loop.sessions[index].pending_approval.is_none()
                && event_loop.sessions[index].app.root_mode() == Mode::Build
                && event_loop.sessions[index].app.status == Status::Streaming
                && !recorded.is_empty()
        });
        let (model, _, _, _) = recorded.recv_timeout(WAIT).unwrap();
        assert_eq!(model, model_id(TARGET_MODEL));
        let id = event_loop.sessions[index].id();
        let identity = event_loop.sessions[index].generation;
        assert_eq!(id == source_id, !fresh);
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let turn = actor.snapshot().active_turn.unwrap();
        press(event_loop, key::QUIT.to_key_event());
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].app.status == Status::Idle
                && actor.snapshot().status == ActorStatus::Idle
        });
        assert!(matches!(
            actor.snapshot().latest,
            Some(makima_agent::TurnOutcome::Cancelled { turn_id, .. }) if turn_id == turn
        ));
        assert_eq!(event_loop.sessions[index].id(), id);
        assert_eq!(identity, event_loop.sessions[index].generation);
        assert_eq!(event_loop.sessions[index].app.root_mode(), Mode::Build);
        assert_eq!(
            event_loop.sessions[index].app.root_config().model.id,
            model_id(TARGET_MODEL)
        );
        assert!(!event_loop.sessions[index].app.plan_approval_pending);
        assert!(event_loop.sessions[index].app.state.plan.path().is_none());
        assert!(recorded.is_empty());
        assert!(requests.is_empty());
        drop(release);
    });
}

#[test_case(false; "existing_context")]
#[test_case(true; "fresh_context")]
fn oversized_plan_rejects_approval_before_config_or_turn_commit(fresh: bool) {
    with_event_loop(|event_loop| {
        let (index, path, requests, _host) = setup(event_loop);
        fs::write(
            &path,
            "x".repeat(makima_storage::session_state::MAX_PLUGIN_VALUE_BYTES),
        )
        .unwrap();
        let runtime = &event_loop.sessions[index];
        let (manager, root) = runtime.handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let before_config = actor.effective_config().unwrap();
        let before_history = actor.committed_history();
        let access = manager.lookup(root).unwrap().state_access();
        let before_plan = makima_agent::plan_state::slot(&access)
            .unwrap()
            .get(&access)
            .unwrap();
        approve(event_loop, index, fresh);
        pump_until(event_loop, |event_loop| {
            !event_loop.sessions[index].app.plan_approval_pending
        });
        assert!(requests.is_empty());
        assert!(Arc::ptr_eq(
            &before_config,
            &actor.effective_config().unwrap()
        ));
        assert!(Arc::ptr_eq(&before_history, &actor.committed_history()));
        let access = manager.lookup(root).unwrap().state_access();
        assert_eq!(
            makima_agent::plan_state::slot(&access)
                .unwrap()
                .get(&access)
                .unwrap(),
            before_plan
        );
        assert!(
            event_loop.sessions[index]
                .app
                .last_notice()
                .unwrap()
                .contains("encoded bytes")
        );
    });
}

#[test_case(false; "existing_context")]
#[test_case(true; "fresh_context")]
fn captured_plan_survives_later_edits(fresh: bool) {
    with_event_loop(|event_loop| {
        let (index, path, requests, _host) = setup(event_loop);
        let parent_id = event_loop.sessions[index].id();
        let preparation = hold_preparation(event_loop);
        approve(event_loop, index, fresh);
        preparation.entered();
        fs::write(&path, MUTATED_PLAN).unwrap();
        preparation.release();
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].app.root_mode() == Mode::Build
                && event_loop.sessions[index].app.status == Status::Idle
                && !requests.is_empty()
        });
        let (_, _, messages, system) = requests.recv_timeout(WAIT).unwrap();
        let input = format!(
            "{}\n{}",
            system,
            messages
                .iter()
                .filter_map(Message::user_text)
                .collect::<Vec<_>>()
                .join("\n")
        );
        assert!(
            input.contains(PLAN.trim()),
            "approved content missing from implementation input"
        );
        assert!(!input.contains(MUTATED_PLAN.trim()));
        assert!(requests.is_empty());
        checkpoint(event_loop, index);
        let runtime = &event_loop.sessions[index];
        let saved = AppSession::load(
            if fresh { parent_id } else { runtime.id() },
            &event_loop.ctx.storage,
        )
        .unwrap();
        let plans = makima_agent::plan_state::plan_entries(&saved.latest_state().unwrap()).unwrap();
        let root = saved.root_agent_id().unwrap();
        let entry = &plans[&root];
        assert_eq!(entry.path, path);
        assert!(entry.written);
        assert_eq!(entry.staged_model, Some(implementation_selection()));
        let approved = entry.approved.as_ref().unwrap();
        assert_eq!(approved.content, PLAN);
        assert_eq!(
            approved.sha256,
            makima_agent::plan_state::content_sha256(PLAN)
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), MUTATED_PLAN);
    });
}

#[test_case(false; "existing_context")]
#[test_case(true; "fresh_context")]
fn inflight_heartbeat_does_not_abort(fresh: bool) {
    with_event_loop(|event_loop| {
        let (index, _, requests, _host) = setup(event_loop);
        let (entered, entry) = flume::bounded(1);
        let (release, gate) = flume::bounded(1);
        let id = event_loop.sessions[index].id();
        event_loop.ctx.host().beat_for_test(id, move |lease| {
            entered.send(()).unwrap();
            gate.recv().unwrap();
            (lease, Ok(session_lock::LockBeat::Held))
        });
        entry.recv_timeout(WAIT).unwrap();
        approve(event_loop, index, fresh);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].app.root_mode() == Mode::Build
                && event_loop.sessions[index].app.status == Status::Idle
                && !requests.is_empty()
        });
        requests.recv_timeout(WAIT).unwrap();
        assert!(requests.is_empty());
        release.send(()).unwrap();
    });
}

#[test_case(false; "existing_context")]
#[test_case(true; "fresh_context")]
fn lock_lost_while_waiting_keeps_lock_lost_message(fresh: bool) {
    with_event_loop(|event_loop| {
        let (index, _, requests, _host) = setup(event_loop);
        let (entered, entry) = flume::bounded(1);
        let (release, gate) = flume::bounded(1);
        let id = event_loop.sessions[index].id();
        event_loop.ctx.host().beat_for_test(id, move |lease| {
            entered.send(()).unwrap();
            gate.recv().unwrap();
            (lease, Ok(session_lock::LockBeat::Lost))
        });
        entry.recv_timeout(WAIT).unwrap();
        let preparation = hold_preparation(event_loop);
        approve(event_loop, index, fresh);
        preparation.entered();
        assert!(event_loop.sessions[index].app.plan_approval_pending);
        release.send(()).unwrap();
        pump_until(event_loop, |event_loop| {
            !event_loop.sessions[index].app.plan_approval_pending
        });
        assert_eq!(
            event_loop.sessions[index].app.last_notice(),
            Some(LOCK_LOST_MSG)
        );
        assert!(requests.is_empty());
    });
}

#[test]
fn unavailable_agent_graph_is_not_reported_busy() {
    with_event_loop(|event_loop| {
        let (index, _, requests, _host) = setup(event_loop);
        let (manager, _) = event_loop.sessions[index].handles.manager_and_root();
        shutdown_manager(&manager);
        approve(event_loop, index, false);
        settle(event_loop, index);
        assert_eq!(
            event_loop.sessions[index].app.last_notice(),
            Some(GRAPH_SHUTDOWN_MSG)
        );
        assert!(requests.is_empty());
    });
}

#[test]
fn clear_uses_actor_source_and_captured_absolute_path() {
    with_event_loop(|event_loop| {
        let (index, original_path, requests, _host) = setup(event_loop);
        let coordinator = event_loop.sessions[index].coordinator.clone();
        let cwd = coordinator.read().cwd().unwrap().join(MOVED_CWD);
        fs::create_dir(&cwd).unwrap();
        let cwd = smol::block_on(coordinator.change_directory(cwd)).unwrap();
        let relative = PathBuf::from(RELATIVE_PLAN_FILE);
        let absolute = cwd.join(&relative);
        fs::rename(original_path, &absolute).unwrap();
        catch_up(&event_loop.sessions[index]);
        let app = &mut event_loop.sessions[index].app;
        app.hear_saved();
        assert_eq!(app.saved().cwd(), cwd.to_string_lossy());
        event_loop.sessions[index].app.state.plan = PlanState::Ready(relative.clone());
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let mode = AgentMode::Plan(relative);
        let reservation =
            reserve_config_change(&manager.lookup(root).unwrap(), None, &coordinator, None)
                .unwrap();
        smol::block_on(
            reservation.commit_change(ConfigChange::Mode {
                mode: mode.clone(),
                mode_def: Some(
                    event_loop
                        .ctx
                        .lua_event_handle
                        .host_for_test()
                        .mode_registry()
                        .current(&mode),
                ),
            }),
        )
        .unwrap();
        let target = manager.lookup(root).unwrap();
        let access = target.state_access();
        let slot = makima_agent::plan_state::slot(&access).unwrap();
        slot.update(&access, |plans| {
            let mut plans = plans.unwrap();
            plans.get_mut(&root).unwrap().path = mode.plan_path().unwrap().to_path_buf();
            Ok(Some(plans))
        })
        .unwrap();
        approve(event_loop, index, true);
        let news = next_news(event_loop, index);
        let Ok(Approved::Linked { draft, .. }) = &news.1 else {
            panic!("the plan was not found: {news:?}");
        };
        assert_eq!(*draft, expected_prompt(&absolute, true));
        let last_message = manager.journal().projection().root_history().unwrap().ids[0];
        show(event_loop, index, news);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].app.root_mode() == Mode::Build
                && event_loop.sessions[index].app.status == Status::Idle
                && !requests.is_empty()
        });
        let (_, _, messages, _) = requests.recv_timeout(WAIT).unwrap();
        assert!(
            !messages
                .iter()
                .any(|message| message.user_text() == Some(HISTORY)
                    || message.user_text() == Some(RESPONSE))
        );
        assert!(
            messages
                .iter()
                .filter_map(Message::user_text)
                .any(|text| text.contains(&absolute.display().to_string()))
        );
        assert_eq!(
            event_loop.sessions[index].coordinator.read().cwd().unwrap(),
            cwd
        );
        let journal = event_loop.sessions[index].app.typed_journal();
        let parent = journal.parent();
        assert_eq!(parent.unwrap().message, Some(last_message));
        assert!(requests.is_empty());
    });
}

/// The loop asks for the edit and opens the editor once the worker says so.
/// An approval given in between is about the edited plan.
#[test]
fn an_approval_waits_for_the_edit_of_its_plan() {
    with_event_loop(|event_loop| {
        let (index, path, requests, host) = setup(event_loop);
        let loopback = Loopback::spawn(&host).unwrap();
        connect(event_loop, index, &loopback.port(), |_| {});
        let runtime = &event_loop.sessions[index];
        let (session, root) = (runtime.id(), runtime.handles.manager_and_root().1);

        event_loop.dispatch(index, vec![Action::EditPlan(root)]);
        let Ok(UiAction::EditCopy {
            session_id,
            path: copy,
            copy: _kept,
            reply_tx,
        }) = loopback.actions().recv_timeout(WAIT)
        else {
            panic!("the plan did not reach an editor");
        };
        assert_eq!(session_id, Some(session));
        assert_ne!(copy, path);
        assert_eq!(fs::read_to_string(&copy).unwrap(), PLAN);
        approve(event_loop, index, false);
        assert!(event_loop.sessions[index].app.plan_approval_pending);
        fs::write(&copy, MUTATED_PLAN).unwrap();
        reply_tx.send(0).unwrap();

        pump_until(event_loop, |_| !requests.is_empty());
        let (_, _, messages, system) = requests.recv().unwrap();
        let input: String = messages.iter().filter_map(Message::user_text).collect();
        assert!(format!("{system}{input}").contains(MUTATED_PLAN.trim()));
        assert_eq!(fs::read_to_string(&path).unwrap(), MUTATED_PLAN);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].app.status == Status::Idle
        });
    });
}

#[test]
fn stale_plan_path_rejects_approval() {
    with_event_loop(|event_loop| {
        let (index, path, requests, host) = setup(event_loop);
        let run = event_loop.sessions[index].app.run_id;
        let coordinator = event_loop.sessions[index].coordinator.clone();
        let cwd = coordinator.read().cwd().unwrap().join(MOVED_CWD);
        fs::create_dir(&cwd).unwrap();
        smol::block_on(coordinator.change_directory(cwd)).unwrap();
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let source = manager.actor(root).unwrap().config_snapshot().unwrap();
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index]
                .projected_config
                .as_ref()
                .map(|commit| commit.generation)
                == Some(source.generation)
        });
        let relative = PathBuf::from(path.file_name().unwrap());
        event_loop.set_focused(index);
        press(event_loop, key::PLAN_TOGGLE.to_key_event());
        event_loop.sessions[index].app.state.plan = PlanState::Ready(relative.clone());
        event_loop.dispatch(
            index,
            vec![Action::ApprovePlan {
                clear_context: true,
                selection: implementation_selection(),
                model_picked: false,
                parallel: true,
                path: relative.clone(),
            }],
        );
        pump_until(event_loop, |event_loop| {
            !event_loop.sessions[index].app.plan_approval_pending
        });
        assert_preserved_selection(
            event_loop,
            &host,
            index,
            &relative,
            run,
            Some(APPROVAL_CHANGED),
            &ModelSelectionPatch::default(),
        );
        assert_eq!(
            manager
                .actor(root)
                .unwrap()
                .effective_config()
                .unwrap()
                .mode,
            AgentMode::Plan(path),
        );
        assert!(requests.is_empty());
    });
}

#[test]
fn permission_change_before_publication_preserves_source() {
    with_event_loop(|event_loop| {
        let (index, path, requests, host) = setup(event_loop);
        let id = event_loop.sessions[index].id();
        let run = event_loop.sessions[index].app.run_id;
        let preparation = hold_preparation(event_loop);
        approve(event_loop, index, true);
        preparation.entered();
        event_loop.sessions[index]
            .handles
            .session
            .permissions
            .toggle_yolo();
        preparation.release();
        settle(event_loop, index);
        assert_preserved(event_loop, &host, index, &path, run, Some(APPROVAL_CHANGED));
        assert_eq!(event_loop.sessions[index].id(), id);
        assert!(requests.is_empty());
    });
}

#[test_case(false; "existing_context")]
#[test_case(true; "fresh_context")]
fn provider_preparation_failure_preserves_plan(fresh: bool) {
    with_event_loop(|event_loop| {
        let (index, path, requests, host) = setup(event_loop);
        let id = event_loop.sessions[index].id();
        let run = event_loop.sessions[index].app.run_id;
        let pending_fast_model = seed_pending_fast(event_loop, index);
        set_preparer(
            &event_loop.ctx,
            sync_preparer(|_| Err(PROVIDER_FAILURE.into())),
        );
        approve(event_loop, index, fresh);
        pump_until(event_loop, |event_loop| {
            !event_loop.sessions[index].app.plan_approval_pending
        });
        let failure = ConfigChangeError::ModelPreparation(PROVIDER_FAILURE.into()).to_string();
        assert_preserved(event_loop, &host, index, &path, run, Some(&failure));
        assert_pending_fast(event_loop, index, Some(&pending_fast_model));
        assert_eq!(event_loop.sessions[index].id(), id);
        assert!(requests.is_empty());
    });
}

#[test_case(false; "keep_context")]
#[test_case(true; "clear_context")]
fn cancel_during_provider_preparation_ignores_late_result(clear_context: bool) {
    with_event_loop(|event_loop| {
        let (index, path, requests, host) = setup(event_loop);
        let run = event_loop.sessions[index].app.run_id;
        let pending_fast_model = seed_pending_fast(event_loop, index);
        let (entered, entry) = flume::bounded(1);
        let (release, gate) = flume::bounded(1);
        let (completed, completion) = flume::bounded(1);
        let (record, late_requests) = flume::unbounded();
        set_preparer(
            &event_loop.ctx,
            sync_preparer(move |model| {
                entered.send(()).unwrap();
                gate.recv().unwrap();
                completed.send(()).unwrap();
                Ok(PreparedProvider {
                    model,
                    provider: Arc::new(RecordingProvider {
                        requests: record.clone(),
                        release: None,
                    }),
                })
            }),
        );
        approve(event_loop, index, clear_context);
        entry.recv_timeout(WAIT).unwrap();
        event_loop.dispatch(index, vec![Action::CancelPlanApproval]);
        settle(event_loop, index);
        assert_preserved(event_loop, &host, index, &path, run, None);
        assert_pending_fast(event_loop, index, Some(&pending_fast_model));
        release.send(()).unwrap();
        completion.recv_timeout(WAIT).unwrap();
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        event_loop.submit_text(index, RESPONSE.into()).unwrap();
        let (model, _, _, _) = requests.recv_timeout(WAIT).unwrap();
        assert_eq!(model, model_id(SOURCE_MODEL));
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].app.status == Status::Idle
                && actor.snapshot().status == ActorStatus::Idle
                && matches!(
                    actor.snapshot().latest,
                    Some(makima_agent::TurnOutcome::Completed { .. })
                )
        });
        assert!(requests.is_empty());
        assert!(late_requests.is_empty());
    });
}

#[test_case(false; "existing_context")]
#[test_case(true; "fresh_context")]
fn cancel_before_ready_preserves_plan(fresh: bool) {
    with_event_loop(|event_loop| {
        let (index, path, requests, host) = setup(event_loop);
        let run = event_loop.sessions[index].app.run_id;
        let pending_fast_model = seed_pending_fast(event_loop, index);
        let preparation = hold_preparation(event_loop);
        approve(event_loop, index, fresh);
        preparation.entered();
        assert_pending_fast(event_loop, index, Some(&pending_fast_model));
        event_loop.dispatch(index, vec![Action::CancelPlanApproval]);
        event_loop.settle_calls();
        preparation.release();
        settle(event_loop, index);
        let _ = event_loop.tick();
        assert_preserved(event_loop, &host, index, &path, run, None);
        assert_pending_fast(event_loop, index, Some(&pending_fast_model));
        assert!(requests.is_empty());
    });
}

#[test_case(false; "existing_context")]
#[test_case(true; "fresh_context")]
fn typed_draft_append_preserves_committed_selection(fresh: bool) {
    with_event_loop(|event_loop| {
        let (index, _, requests, _host) = setup(event_loop);
        approve(event_loop, index, fresh);
        pump_until(event_loop, |event_loop| {
            let runtime = &event_loop.sessions[index];
            let (manager, root) = runtime.handles.manager_and_root();
            let actor = manager.actor(root).unwrap();
            runtime.app.root_mode() == Mode::Build
                && runtime.app.status == Status::Idle
                && runtime.app.run_id == actor.presentation_id()
                && actor.snapshot().status == ActorStatus::Idle
                && matches!(
                    actor.snapshot().latest,
                    Some(makima_agent::TurnOutcome::Completed { .. })
                )
                && !requests.is_empty()
        });
        requests.recv_timeout(WAIT).unwrap();
        let id = event_loop.sessions[index].id();
        checkpoint_settled(event_loop, index);
        let app = &mut event_loop.sessions[index].app;
        app.input_box.set_input(DRAFT.into());
        checkpoint(event_loop, index);
        assert_eq!(
            event_loop.sessions[index]
                .app
                .saved()
                .draft(None)
                .map(|draft| draft.text()),
            Some(DRAFT)
        );
        assert_eq!(event_loop.sessions[index].id(), id);
        assert_eq!(
            event_loop.sessions[index].app.root_config().model.id,
            model_id(TARGET_MODEL)
        );
        assert_eq!(event_loop.sessions[index].app.root_mode(), Mode::Build);
        let restored = AppSession::load(id, &event_loop.ctx.storage).unwrap();
        assert_eq!(restored.meta.input_draft.as_deref(), Some(DRAFT));
        let (_, root) = event_loop.sessions[index].handles.manager_and_root();
        let view = restored.latest_state().unwrap();
        let config = view.scopes[&Some(root)].config.as_ref().unwrap();
        assert_eq!(config.model, model_id(TARGET_MODEL));
        assert_eq!(config.mode.id, ModeId::Build.key());
        assert_eq!(
            config.thinking,
            Some(implementation_options().thinking.into())
        );
        assert_eq!(config.fast, implementation_options().fast);
        assert!(requests.is_empty());
    });
}

#[test_case(false; "existing_context")]
#[test_case(true; "fresh_context")]
fn without_override_uses_actor_predecessor(fresh: bool) {
    with_event_loop(|event_loop| {
        let (index, _, requests, _host) = setup(event_loop);
        choose_form_row(event_loop, index, USE_CURRENT_ROW, false);
        assert_eq!(
            event_loop.sessions[index]
                .app
                .plan_form
                .implementation_selection(),
            &ModelSelectionPatch::default()
        );
        let (record, recorded) = flume::unbounded();
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        apply_patch(
            &actor,
            ConfigPatch {
                thinking: Some(DomainThinkingConfig::Off),
                fast: Some(false),
                ..model_patch(
                    TARGET_MODEL,
                    Arc::new(RecordingProvider {
                        requests: record,
                        release: None,
                    }),
                )
            },
        );
        set_preparer(
            &event_loop.ctx,
            sync_preparer(|_| panic!("no-override approval must reuse actor provider")),
        );
        let planning = event_loop.sessions[index].id();
        approve(event_loop, index, fresh);
        pump_until(event_loop, |event_loop| {
            let app = &event_loop.sessions[index].app;
            // A fresh context opens its session off the loop.
            let placed = !fresh || event_loop.sessions[index].id() != planning;
            if !app.plan_approval_pending && placed {
                assert_eq!(app.root_mode(), Mode::Build, "{:?}", app.last_notice());
            }
            let runtime = &event_loop.sessions[index];
            let (current_manager, current_root) = runtime.handles.manager_and_root();
            let current_actor = current_manager.actor(current_root).unwrap();
            !app.plan_approval_pending
                && placed
                && app.status == Status::Idle
                && current_actor.snapshot().status == ActorStatus::Idle
                && matches!(
                    current_actor.snapshot().latest,
                    Some(makima_agent::TurnOutcome::Completed { .. })
                )
                && !recorded.is_empty()
        });
        let (model, options, _, _) = recorded.recv_timeout(WAIT).unwrap();
        assert_eq!(model, model_id(TARGET_MODEL));
        assert_eq!(
            options,
            ModelSettings {
                thinking: DomainThinkingConfig::Off,
                fast: false
            }
        );
        assert!(recorded.is_empty());
        assert!(requests.is_empty());
        assert_eq!(
            event_loop.sessions[index].app.root_config().model.id,
            model_id(TARGET_MODEL)
        );
    });
}

#[test_case(false; "existing_context")]
#[test_case(true; "fresh_context")]
fn busy_rejection_preserves_active_turn(fresh: bool) {
    with_event_loop(|event_loop| {
        let (index, path, requests, _host) = setup(event_loop);
        let (active_requests, active_rx) = flume::unbounded();
        let (release, gate) = flume::bounded(1);
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        apply_patch(
            &actor,
            model_patch(
                SOURCE_MODEL,
                Arc::new(RecordingProvider {
                    requests: active_requests,
                    release: Some(gate),
                }),
            ),
        );
        event_loop.submit_text(index, HISTORY.into()).unwrap();
        active_rx.recv_timeout(WAIT).unwrap();
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].app.status == Status::Streaming
        });
        let active = actor.snapshot();
        assert!(matches!(active.status, ActorStatus::Running(_)));
        let id = event_loop.sessions[index].id();
        let run = event_loop.sessions[index].app.run_id;
        let config = actor.effective_config().unwrap();
        approve(event_loop, index, fresh);
        settle(event_loop, index);
        assert_eq!(event_loop.sessions[index].id(), id);
        assert_eq!(event_loop.sessions[index].app.run_id, run);
        assert_eq!(event_loop.sessions[index].app.status, Status::Streaming);
        assert_eq!(event_loop.sessions[index].app.root_mode(), Mode::Plan);
        assert_eq!(
            event_loop.sessions[index].app.state.plan.path(),
            Some(path.as_path())
        );
        assert_eq!(
            event_loop.sessions[index]
                .app
                .plan_form
                .implementation_selection(),
            &implementation_selection()
        );
        assert!(!event_loop.sessions[index].app.plan_approval_pending);
        assert_eq!(
            event_loop.sessions[index].app.last_notice(),
            Some(APPROVAL_BUSY)
        );
        assert!(Arc::ptr_eq(&config, &actor.effective_config().unwrap()));
        assert_eq!(actor.snapshot().status, active.status);
        assert_eq!(actor.snapshot().active_turn, active.active_turn);
        assert!(requests.is_empty());
        release.send(()).unwrap();
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[index].app.status == Status::Idle
                && actor.snapshot().status == ActorStatus::Idle
        });
        assert!(active_rx.is_empty());
    });
}

/// Whoever approved the plan is gone before it is saved for good. The turn
/// starts all the same, so the agent is not stuck.
#[test]
fn an_implementation_starts_without_the_client_that_approved_it() {
    with_event_loop(|event_loop| {
        let (index, _, requests, _host) = setup(event_loop);
        let port = event_loop.ctx.lua_event_handle.clone();
        let (checkpoint, gate) = Held::new();
        hook_root_checkpoint(event_loop, index, RootCheckpoint::HoldSaved(gate));
        approve(event_loop, index, false);
        checkpoint.entered();
        // A port follows a session once, so the worker lets go of the client that approved as soon as
        // it hears of this one. The new one has the journal only once the save is through.
        let session_id = event_loop.sessions[index].id().to_string();
        let mut subscribing = pin!(port.subscribe(session_id));
        assert!(smol::block_on(poll_once(&mut subscribing)).is_none());
        port.sync().unwrap().recv_timeout(WAIT).unwrap();
        checkpoint.release();
        let other = smol::block_on(subscribing).unwrap();
        show_client(&mut event_loop.sessions[index], other);
        let (model, _, _, _) = requests.recv_timeout(WAIT).unwrap();
        assert_eq!(model, model_id(TARGET_MODEL));
        let (manager, root) = event_loop.sessions[index].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        pump_until(event_loop, |_| actor.prepare_idle().is_ok());
    });
}
