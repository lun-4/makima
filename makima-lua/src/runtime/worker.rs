use super::async_task::{
    DeferQueue, SpawnQueue, drain_barrier, spawn_async_task, spawn_deferred_callback,
};
use super::commands::resolve_command_handler;
use super::gate::{GateGuard, InflightGate, covered, retain_nested_slot};
use super::hooks::{raised_message, run_compaction_strategy, run_hook, run_pre_tool_call_hook};
use super::plugins::LuaRuntime;
use super::request::{Request, RequestLanes};
use super::restore::{RestoreTracker, spawn_restore};
use super::task::{
    CommandArgs, ScopedFuture, TaskCell, TaskScope, bind_plugin_owner, dispatch_host_autocmd,
    lock_cell, resolve_root_buf, run_command_completion_scoped, run_command_scoped, run_detached,
    run_scoped, with_jobs,
};
use super::tool_call::{
    compute_header, compute_mutable_path, run_describe, run_tool_call, run_tool_start,
    strip_traceback,
};
use super::{COMMAND_HANDLER_UNAVAILABLE, DISPATCH_POLL_INTERVAL};
use crate::agent_errors::AgentApiError;
use crate::api::r#fn::deliver_job_event;
use crate::api::fs::FsBackend;
use crate::api::keymap::{KeymapReader, KeymapStore, KeymapWriter};
use crate::api::options::collect_plugin_options;
use crate::api::registry::release_keys;
use crate::api::renderer;
use crate::api::session_option::validate_option_value;
use crate::api::tool::ToolCallReply;
use crate::api::top::deliver_host_notice;
use crate::api::ui::bar::{self, BarReader, BarWriter};
use crate::api::ui::label::{LabelPolicies, run_policy};
use crate::api::ui::toast::{self, ToastReader, ToastWriter};
use crate::api::ui::view::FrontendViewStore;
use crate::api::util::command::{CommandEntry, CommandGenerationMap, HintWriter, UiAction};
use crate::api::util::ctx::LuaCtx;
use crate::api::util::lua_serde::into_lua_serde;
use crate::api::util::picker::{PickerCallbacks, PickerEvent};
use crate::api::{completion, timer};
use crate::bundle::Bundle;
use crate::error::PluginError;
use crate::splash::SplashPull;
use futures::future::BoxFuture;
use futures_lite::future::or;
use luau_host::INTERRUPT_DEADLINE_MSG;
use makima_agent::cancel::{CancelMap, CancelToken};
use makima_agent::permissions::PluginRuleStore;
use makima_agent::tools::ToolRegistry;
use makima_agent::{AgentReactivator, WakeError};
use makima_commands::CommandRegistry;
use makima_domain::LockExt;
use mlua::{Function, Lua, Value as LuaValue};
use serde::Serialize;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// A frame may exceed the UI's pull wait under load, but should not occupy the
/// Lua dispatcher for more than a couple of frame intervals.
const SPLASH_RENDER_DEADLINE: Duration = Duration::from_millis(100);
const SPLASH_RENDER_KILL_GRACE: Duration = Duration::from_millis(100);
/// Tokens show as they are while their renderers run, so those that take longer are cut off.
const RENDERER_DEADLINE: Duration = Duration::from_millis(500);

/// The argument a tool buffer's click handler receives.
#[derive(Serialize)]
struct ClickPayload {
    row: usize,
}

into_lua_serde!(ClickPayload);

pub(crate) struct LuaThread {
    pub lanes: RequestLanes,
    #[cfg(debug_assertions)]
    pub command_generations: Arc<Mutex<CommandGenerationMap>>,
    pub join: Option<JoinHandle<()>>,
    pub shutdown: Arc<AtomicBool>,
    pub keymap_reader: KeymapReader,
    pub hint_reader: crate::api::util::command::HintReader,
    pub bar_reader: BarReader,
    pub toast_reader: ToastReader,
    pub views: FrontendViewStore,
    pub ui_action_rx: flume::Receiver<UiAction>,
    pub modes: Arc<makima_agent::ModeRegistry>,
    pub session_options: makima_agent::session::coordinator::SessionOptionCatalog,
}

/// Pulls one `splash.render` frame. The shared Lua keeps the last task's
/// handle in app_data, so the slot call runs under a fresh scope: a stale
/// cancelled handle (a turn reset mid-flight) cannot kill the render, while
/// a short deadline and kill grace keep it from monopolizing the dispatcher.
pub(super) async fn splash_frame(
    lua: &Lua,
    width: u16,
    height: u16,
    elapsed_secs: f32,
    fade: f32,
) -> SplashPull {
    let args = mlua::MultiValue::from_vec(vec![
        LuaValue::Integer(width as i64),
        LuaValue::Integer(height as i64),
        LuaValue::Number(elapsed_secs as f64),
        LuaValue::Number(fade as f64),
    ]);
    let started = Instant::now();
    let cell = TaskCell::new(
        CancelToken::none(),
        Some(started + SPLASH_RENDER_DEADLINE),
        None,
    )
    .with_kill_grace(SPLASH_RENDER_KILL_GRACE);
    let scope = TaskScope::new(lua, cell);
    let pull = match crate::api::slot::invoke_slot_from_host(lua, "splash.render", args).await {
        // A starved Lua thread overruns the wall-clock budget as surely as a
        // slow renderer does, so a deadline kill says nothing about the
        // renderer. `Missing` would suppress the splash until it is next shown.
        Err(e) if e.to_string().contains(INTERRUPT_DEADLINE_MSG) => {
            tracing::debug!(error = %e, elapsed = ?started.elapsed(), "splash.render overran its deadline");
            SplashPull::Unknown
        }
        Err(e) => {
            tracing::warn!(error = %e, "splash.render failed");
            SplashPull::Missing
        }
        Ok(mv) => match mv.into_iter().next() {
            None | Some(LuaValue::Nil) => SplashPull::Missing,
            Some(v) => match crate::splash::frame_from_lua(v, width, height) {
                Ok(f) => SplashPull::Frame(f),
                Err(e) => {
                    tracing::warn!(error = %e, "splash.render bad frame");
                    SplashPull::Missing
                }
            },
        },
    };
    drop(scope);
    if let Some(mut perf) = lua.app_data_mut::<crate::splash::PerfInfo>() {
        perf.record_render(started.elapsed());
    }
    pull
}

pub struct SpawnConfig {
    pub command_registry: CommandRegistry,
    pub modes: Arc<makima_agent::ModeRegistry>,
    pub session_options: makima_agent::session::coordinator::SessionOptionCatalog,
    pub bundle: Bundle,
    pub jit: bool,
    pub plugin_rules: Arc<PluginRuleStore>,
    pub state_dir: Option<PathBuf>,
    pub fs: Arc<dyn FsBackend>,
    pub session_provider_preparer: Option<crate::api::agent::SessionProviderPreparer>,
    pub orchestration_services: crate::orchestration::OrchestrationServicesSlot,
}

/// Lua lives on its own OS thread (no Send needed). `smol::block_on`
/// drives async, load/clear requests wait for in-flight tools.
pub fn spawn(registry: Arc<ToolRegistry>, config: SpawnConfig) -> Result<LuaThread, PluginError> {
    let SpawnConfig {
        command_registry,
        modes,
        session_options,
        bundle,
        jit,
        plugin_rules,
        state_dir,
        fs,
        session_provider_preparer,
        orchestration_services,
    } = config;
    let (tx, rx) = flume::unbounded::<Request>();
    let (prio_tx, prio_rx) = flume::unbounded::<Request>();
    let lanes = RequestLanes::new(tx, prio_tx);
    let (reactivation_tx, reactivation_rx) = flume::bounded(0);
    let reactivator: Arc<dyn AgentReactivator> =
        Arc::new(move |manager, agent_id| -> BoxFuture<'static, _> {
            let tx = reactivation_tx.clone();
            Box::pin(async move {
                let unavailable = || WakeError::ReactivatorUnavailable(agent_id);
                let (reply, result) = flume::bounded(1);
                tx.send_async(Request::ReactivateAgent {
                    manager,
                    agent_id,
                    reply,
                })
                .await
                .map_err(|_| unavailable())?;
                result.recv_async().await.map_err(|_| unavailable())?
            })
        });
    let shutdown: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
    let shutdown_thread = Arc::clone(&shutdown);
    let modes_thread = Arc::clone(&modes);
    let (init_tx, init_rx) = flume::bounded::<Result<(), PluginError>>(1);
    let (ui_action_tx, ui_action_rx) = flume::unbounded::<UiAction>();
    let (keymap_writer, keymap_reader) = KeymapWriter::new();
    let (hint_writer, hint_reader) = HintWriter::new();
    let (bar_writer, bar_reader) = BarWriter::new();
    let (toast_writer, toast_reader) = ToastWriter::new();
    let views = FrontendViewStore::default();
    let views_thread = views.clone();
    let command_generations = Arc::new(Mutex::new(CommandGenerationMap::new()));
    let runtime_lanes = lanes.clone();
    let runtime_session_options = session_options.clone();

    let runtime_command_generations = Arc::clone(&command_generations);
    let handle = thread::Builder::new()
        .name("makima-lua".to_owned())
        .spawn(move || {
            let mut rt = match LuaRuntime::new(
                registry,
                modes_thread,
                runtime_lanes,
                shutdown_thread,
                bundle,
                Some(ui_action_tx),
                command_registry,
                runtime_command_generations,
                keymap_writer,
                hint_writer,
                bar_writer,
                toast_writer,
                jit,
                plugin_rules,
                runtime_session_options,
                state_dir,
                fs,
            ) {
                Ok(r) => {
                    if let Some(services) = &orchestration_services.0 {
                        services.set_reactivator(reactivator.clone());
                    }
                    r.lua.set_app_data(orchestration_services);
                    r.lua.set_app_data(views_thread);
                    if let Some(prepare) = session_provider_preparer {
                        r.lua.set_app_data(prepare);
                    }
                    let _ = init_tx.send(Ok(()));
                    r
                }
                Err(e) => {
                    let _ = init_tx.send(Err(e));
                    return;
                }
            };

            let ex = Rc::new(smol::LocalExecutor::new());
            {
                let lua = rt.lua.clone();
                ex.spawn(async move {
                    let mut event_buf = Vec::new();
                    loop {
                        with_jobs(&lua, |store| {
                            store.drain_plugin_events(&mut event_buf);
                        });
                        if !event_buf.is_empty() {
                            let scope = TaskScope::delivery(&lua);
                            for (job_id, event) in event_buf.drain(..) {
                                if let Err(e) = deliver_job_event(&lua, job_id, &event) {
                                    tracing::warn!(
                                        error = %strip_traceback(&e),
                                        "plugin job callback failed"
                                    );
                                }
                            }
                            drop(scope);
                        }
                        smol::Timer::after(DISPATCH_POLL_INTERVAL).await;
                    }
                })
                .detach();
            }
            let gate = Rc::new(InflightGate::new(rt.lua.clone()));
            let callbacks = Rc::new(InflightGate::new(rt.lua.clone()));
            let mutable_gate = Rc::new(InflightGate::new(rt.lua.clone()));
            let mutable_cancels = Rc::new(CancelMap::<Arc<str>>::new());
            let tool_calls = Rc::new(InflightGate::new(rt.lua.clone()));
            let tool_cancels = Rc::new(CancelMap::<Arc<str>>::new());
            let restores = Rc::new(RestoreTracker::default());
            let spawn_rx = rt
                .lua
                .app_data_ref::<SpawnQueue>()
                .expect("spawn queue installed at init")
                .rx
                .clone();
            let defer_rx = rt
                .lua
                .app_data_ref::<DeferQueue>()
                .expect("defer queue installed at init")
                .rx
                .clone();
            let timer_wake_rx = timer::wake_rx(&rt.lua);

            let mut codegen_armed = false;

            smol::block_on(ex.run(async {
                loop {
                    while let Ok(task) = spawn_rx.try_recv() {
                        spawn_async_task(&rt.lua, &ex, &gate, &callbacks, task);
                    }
                    while let Ok(cb) = defer_rx.try_recv() {
                        spawn_deferred_callback(&rt.lua, &ex, &gate, cb);
                    }
                    // Biased: user-initiated requests (commands, keybinds) jump
                    // ahead of bulk work like session restores so the UI stays
                    // snappy, and queued `makima.async.run` tasks jump ahead of
                    // plain requests. Timer fires lose to anything queued: a late
                    // fire is a refresh, not a request.
                    let timer_deadline = timer::next_deadline(&rt.lua);
                    let next = smol::future::or(
                        async { prio_rx.recv_async().await.map(Some) },
                        smol::future::or(
                            async {
                                let task = spawn_rx.recv_async().await?;
                                spawn_async_task(&rt.lua, &ex, &gate, &callbacks, task);
                                Ok(None)
                            },
                            smol::future::or(
                                async {
                                    let cb = defer_rx.recv_async().await?;
                                    spawn_deferred_callback(&rt.lua, &ex, &gate, cb);
                                    Ok(None)
                                },
                                smol::future::or(
                                    smol::future::or(
                                        async { rx.recv_async().await.map(Some) },
                                        async { reactivation_rx.recv_async().await.map(Some) },
                                    ),
                                    async {
                                        if codegen_armed && rt.codegen_step() {
                                            return Ok(None);
                                        }
                                        // A task may register a timer with a
                                        // deadline earlier than the one being
                                        // slept on; `set` pokes the wake channel
                                        // so the loop re-picks without the delay.
                                        if let Some(deadline) = timer_deadline {
                                            let _ = futures_lite::future::or(
                                                async { smol::Timer::at(deadline).await; },
                                                async {
                                                    let _ =
                                                        timer_wake_rx.recv_async().await;
                                                },
                                            )
                                            .await;
                                        } else {
                                            let _ = timer_wake_rx.recv_async().await;
                                        }
                                        for task in timer::due_tasks(&rt.lua) {
                                            spawn_async_task(&rt.lua, &ex, &gate, &callbacks, task);
                                        }
                                        Ok(None)
                                    },
                                ),
                            ),
                        ),
                    )
                    .await;
                    // Other threads drop registry keys without the VM. That only
                    // notes them down, and their values end here.
                    rt.lua.expire_registry_values();
                    let msg = match next {
                        Ok(Some(m)) => m,
                        Ok(None) => {
                            smol::future::yield_now().await;
                            continue;
                        }
                        Err(_) => break,
                    };
                    match msg {
                        Request::Shutdown => break,
                        Request::WarmJit => codegen_armed = true,
                        Request::NotifyStateRestored(target) => {
                            let manager = target.manager();
                            let journal = manager.journal();
                            crate::api::state::observe(&rt.lua, &journal, &target);
                            journal.notify_state_transition(makima_agent::state::StateChangeReason::Resume);
                            let lua = rt.lua.clone();
                            let callback = GateGuard::new(&callbacks);
                            ex.spawn(async move {
                                let _callback = callback;
                                run_detached(&lua, crate::api::agent::wake_restored_children(&lua, target)).await;
                            }).detach();
                        }
                        Request::ReactivateAgent { manager, agent_id, reply } => {
                            let lua = rt.lua.clone();
                            let callback = GateGuard::new(&callbacks);
                            ex.spawn(async move {
                                let _callback = callback;
                                let result = run_detached(
                                    &lua,
                                    crate::api::agent::reactivate_agent(&lua, manager, agent_id),
                                ).await;
                                let _ = reply.send(result);
                            }).detach();
                        }
                        Request::StateChanged { target, event } => {
                            if let Err(error) = crate::api::state::dispatch(&rt.lua, target, event) {
                                tracing::warn!(%error, "state notification failed");
                            }
                        }
                        Request::InstallOrchestrationServices(services) => {
                            if let Some(services) = &services.0 {
                                services.set_reactivator(reactivator.clone());
                            }
                            rt.lua.set_app_data(services);
                            if let Ok(Some(target)) = crate::orchestration::resolve_target(&rt.lua, None) {
                                crate::api::state::observe(&rt.lua, &target.target.manager().journal(), &target.target);
                                let lua = rt.lua.clone();
                                let callback = GateGuard::new(&callbacks);
                                ex.spawn(async move {
                                    let _callback = callback;
                                    run_detached(&lua, crate::api::agent::wake_restored_children(&lua, target.target)).await;
                                }).detach();
                            }
                        }
                        Request::IgnoreProject => {
                            rt.lua.set_app_data(crate::api::env::NoProject);
                        }
                        Request::SaveNoPreferences => {
                            rt.lua.set_app_data(crate::api::session::NoPreferences);
                        }
                        Request::InstallHeadlessSession(session) => {
                            rt.lua.set_app_data(session);
                        }
                        Request::LoadSource {
                            name,
                            source,
                            plugin_dir,
                            permissions,
                            opts,
                            reply,
                        } => {
                            mutable_cancels.remove(&name);
                            mutable_gate.drain().await;
                            drain_barrier(&rt.lua, &ex, &gate, &callbacks, &spawn_rx).await;
                            let res = rt
                                .load_source(
                                    (Arc::clone(&name), &name),
                                    &source,
                                    plugin_dir,
                                    &permissions,
                                    opts,
                                    None,
                                )
                                .await;
                            let _ = reply.send(res);
                        }
                        Request::CallTool {
                            plugin,
                            tool,
                            generation,
                            input,
                            mut ctx,
                            reply,
                            live,
                            nested,
                        } => {
                            let lua = rt.lua.clone();
                            let plugins = Rc::clone(&rt.plugins);
                            let live_tasks = Rc::clone(&rt.live_tasks);
                            let warm_tools = Rc::clone(&rt.warm_tools);
                            let shutdown_ref = Arc::clone(&rt.shutdown);
                            let g = Rc::clone(&gate);
                            let deadline = ctx.agent().map(|agent| agent.deadline.clone()).unwrap_or_default();
                            let worker_cancel = ctx.cancel.clone();
                            let (trigger, cancel) = ctx.cancel.child();
                            ctx.cancel = cancel.clone();
                            let cancels = Rc::clone(&tool_cancels);
                            let cancel_key = plugin.clone();
                            let registration = cancels.insert(cancel_key.clone(), trigger);
                            let call_slot = GateGuard::new(&tool_calls);
                            let nested_slot = retain_nested_slot(&g, nested);
                            ex.spawn(async move {
                                let _call_slot = call_slot;
                                let slot = if nested {
                                    nested_slot
                                } else {
                                    match g.acquire_before_abandoned(&cancel, &deadline).await {
                                        Ok(guard) => Some(guard),
                                        Err(msg) => {
                                            let _ = reply.send(ToolCallReply::err(msg));
                                            cancels.retire(&cancel_key, registration);
                                            return;
                                        }
                                    }
                                };
                                let res = covered(
                                    slot,
                                    run_tool_call(
                                        lua.clone(),
                                        plugin,
                                        tool,
                                        generation,
                                        input,
                                        ctx,
                                        worker_cancel,
                                        live,
                                        live_tasks,
                                        warm_tools,
                                        plugins,
                                        shutdown_ref,
                                    ),
                                )
                                .await;
                                let _ = reply.send(res);
                                cancels.retire(&cancel_key, registration);
                            })
                            .detach();
                        }
                        Request::ToolLifecycle { plugin, tool, generation, root, trigger, reply } => {
                            if reply.is_disconnected() { continue; }
                            let result = rt.tool_lifecycle(plugin, &tool, generation, root, trigger);
                            let _ = reply.send(result);
                        }
                        Request::ClearPlugin { plugin, reply } => {
                            rt.drain_tool_lifecycles(&plugin);
                            mutable_cancels.remove(&plugin);
                            mutable_gate.drain().await;
                            crate::orchestration::revoke_plugin(&rt.lua, &plugin);
                            drain_barrier(&rt.lua, &ex, &gate, &callbacks, &spawn_rx).await;
                            let result = rt.clear_plugin(&plugin).await;
                            let _ = reply.send(result);
                        }
                        Request::DropCommandKeys { plugin } => {
                            let entries = rt
                                .lua
                                .app_data_mut::<crate::api::util::command::RetiredCommandHandlerMap>()
                                .and_then(|mut retired| {
                                    retired
                                        .iter()
                                        .position(|(owner, _)| owner == &plugin)
                                        .map(|index| retired.remove(index).1)
                                })
                                .unwrap_or_default();
                            release_keys(
                                &rt.lua,
                                entries.into_values().flat_map(CommandEntry::into_keys),
                            );
                        }
                        #[cfg(debug_assertions)]
                        Request::Test(hook) => {
                            let drained = async {
                                mutable_gate.drain().await;
                                while !spawn_rx.is_empty() || callbacks.count.get() > 0 {
                                    drain_barrier(&rt.lua, &ex, &gate, &callbacks, &spawn_rx).await;
                                    callbacks.drain().await;
                                }
                            };
                            hook(&rt.lua, Box::pin(drained)).await;
                        }
                        Request::ExecuteCommand {
                            plugin,
                            command,
                            generation,
                            invocation,
                            cancel,
                            completion,
                        } => {
                            let handler_fn = resolve_command_handler(
                                &rt.lua,
                                &plugin,
                                &command,
                                generation,
                            );
                            if let Some(func) = handler_fn {
                                let target = crate::orchestration::resolve_target(&rt.lua, Some(&invocation));
                                let pinned = target.as_ref().ok().cloned().flatten();
                                let incarnation = invocation
                                    .admission_context::<crate::orchestration::PinnedCommandTarget>()
                                    .map(|target| Ok(target.incarnation()))
                                    .or_else(|| pinned.as_ref().map(|target| {
                                        target.target.incarnation().map_err(|error| error.to_string())
                                    }));
                                let owner = crate::orchestration::plugin_authority(&rt.lua, plugin.clone());
                                let lua = rt.lua.clone();
                                ex.spawn(async move {
                                    let opts = CommandArgs::new(&invocation);
                                    let run = async {
                                        bind_plugin_owner(&lua, plugin.clone(), owner)?;
                                        let ctx = target
                                            .map_err(mlua::Error::runtime)?
                                            .map(|target| LuaCtx::trusted_context_with_incarnation(
                                                &lua, target, plugin.clone(),
                                                incarnation.unwrap_or_else(|| Err(AgentApiError::InvocationExpired.into())),
                                            ));
                                        func.call_async::<LuaValue>((opts, ctx)).await
                                    };
                                    let Ok(result) =
                                        run_command_scoped(&lua, invocation, pinned, cancel, run).await
                                    else {
                                        return;
                                    };
                                    if let Err(error) = &result {
                                        tracing::warn!(plugin = %plugin, command = %command, %error, "command handler failed");
                                    }
                                    let _ = completion.send(match result {
                                        Ok(LuaValue::String(reply)) => Ok(Some(reply.to_string_lossy())),
                                        Ok(_) => Ok(None),
                                        Err(error) => Err(raised_message(&error)),
                                    });
                                })
                                .detach();
                            } else {
                                tracing::warn!(plugin = %plugin, command = %command, "{COMMAND_HANDLER_UNAVAILABLE}");
                                let _ = completion.send(Err(COMMAND_HANDLER_UNAVAILABLE.to_owned()));
                            }
                        }
                        Request::ComputeHeader {
                            plugin,
                            tool,
                            input,
                            reply,
                        } => {
                            let res =
                                compute_header(&rt.lua, &rt.plugins, &plugin, &tool, input).await;
                            let _ = reply.send(res);
                        }
                        Request::ComputePermissionScopes {
                            plugin,
                            tool,
                            input,
                            session_id,
                            reply,
                        } => {
                            let res = rt
                                .compute_permission_scopes(&plugin, &tool, input, session_id)
                                .await;
                            let _ = reply.send(res);
                        }
                        Request::MutablePath {
                            plugin,
                            tool,
                            generation,
                            input,
                            cwd,
                            session,
                            cancel,
                            deadline,
                            reply,
                        } => {
                            let lua = rt.lua.clone();
                            let plugins = Rc::clone(&rt.plugins);
                            let gate = Rc::clone(&mutable_gate);
                            let slot = GateGuard::new(&mutable_gate);
                            let cancels = Rc::clone(&mutable_cancels);
                            let (trigger, cancel) = cancel.child();
                            let registration = cancels.insert(plugin.clone(), trigger);
                            ex.spawn(async move {
                                let _slot = slot;
                                let result = compute_mutable_path(
                                    &lua, &plugins, &gate, &plugin, &tool, generation,
                                    input, cwd, session, cancel, deadline,
                                    async { smol::Timer::at(deadline).await; },
                                ).await;
                                cancels.retire(&plugin, registration);
                                let _ = reply.send(result);
                            }).detach();
                        }
                        Request::RunHook { run, reply } => {
                            // Spawned rather than awaited: a layer may park,
                            // and every other session is waiting on this
                            // request loop.
                            let lua = rt.lua.clone();
                            let plugins = Rc::clone(&rt.plugins);
                            let gate = Rc::clone(&gate);
                            ex.spawn(async move {
                                let verdict = run_hook(&lua, &plugins, &gate, run).await;
                                let _ = reply.send(verdict);
                            })
                            .detach();
                        }
                        Request::RunPreToolCallHook { run, reply } => {
                            let lua = rt.lua.clone();
                            let gate = Rc::clone(&gate);
                            ex.spawn(async move {
                                let verdict = run_pre_tool_call_hook(&lua, &gate, run).await;
                                let _ = reply.send(verdict);
                            })
                            .detach();
                        }
                        Request::ResolveCompaction { agent, name, reply } => {
                            let resolved =
                                crate::api::compaction::resolve_strategy(&rt.lua, agent, &name)
                                    .is_some();
                            let _ = reply.send(resolved);
                        }
                        Request::RunCompaction { call, reply } => {
                            let lua = rt.lua.clone();
                            let gate = Rc::clone(&gate);
                            ex.spawn(async move {
                                let result = run_compaction_strategy(&lua, &gate, call).await;
                                let _ = reply.send(result);
                            })
                            .detach();
                        }
                        Request::RunInitLua {
                            source,
                            source_name,
                            owner,
                            plugin_dir,
                            reply,
                        } => {
                            mutable_cancels.cancel_all();
                            mutable_gate.drain().await;
                            drain_barrier(&rt.lua, &ex, &gate, &callbacks, &spawn_rx).await;
                            let res = rt
                                .run_init_lua(&source, &source_name, Arc::clone(&owner), plugin_dir)
                                .await;
                            let _ = reply.send(res);
                        }
                        Request::CollectPromptSlots { reply } => {
                            let slots = rt.collect_prompt_slots().await;
                            let _ = reply.send(slots);
                        }
                        Request::SetClockFormat(format) => {
                            rt.lua.set_app_data(format);
                        }
                        Request::SetScreens(screens) => {
                            rt.lua.set_app_data(screens);
                        }
                        Request::SetShell(shell) => {
                            rt.lua.set_app_data(shell);
                        }
                        Request::CollectPluginOptions { reply } => {
                            let _ = reply.send(collect_plugin_options(&rt.lua));
                        }
                        Request::BuildProviderRegistry {
                            timeouts,
                            tiers,
                            reply,
                        } => {
                            let registry = Arc::new(crate::provider::build_registry(
                                &rt.lua, &rt.tx, timeouts, tiers,
                            ));
                            rt.lua.set_app_data(Arc::clone(&registry));
                            let _ = reply.send(registry);
                        }
                        Request::Provider { job, cancel } => {
                            let lua = rt.lua.clone();
                            ex.spawn(async move {
                                let scope =
                                    TaskScope::new(&lua, TaskCell::new(cancel.clone(), None, None));
                                let _ = run_scoped(&lua, scope, cancel.race(job(lua.clone()))).await;
                            })
                            .detach();
                        }
                        Request::RestoreToolAsync { item, sink } => {
                            spawn_restore(&ex, &gate, &restores, &rt, item, sink);
                        }
                        Request::RestoreComplete { on_idle } => {
                            restores.complete(on_idle);
                        }
                        Request::ClickTool {
                            tool_use_id,
                            row,
                            fallback,
                        } => {
                            let handle = rt
                                .live_tasks
                                .borrow()
                                .get(&tool_use_id)
                                .map(Arc::clone)
                                .or_else(|| {
                                    rt.warm_tools
                                        .borrow()
                                        .iter()
                                        .find(|w| w.id == tool_use_id)
                                        .map(|w| Arc::clone(&w.handle))
                                });
                            let func = handle
                                .as_ref()
                                .and_then(resolve_root_buf)
                                .and_then(|root| crate::api::ui::buf::click_fn(&rt.lua, &root));
                            let (Some(handle), Some(func)) = (handle, func) else {
                                // No handle, or a buf without a click handler
                                // (some plugins wire clicks only in restore):
                                // either way the fallback restore serves it.
                                if let Some(fb) = fallback {
                                    spawn_restore(
                                        &ex, &gate, &restores, &rt, fb.item, fb.sink,
                                    );
                                } else {
                                    tracing::debug!(tool_use_id, "unhandled click ignored");
                                }
                                continue;
                            };
                            let lua = rt.lua.clone();
                            let g = Rc::clone(&gate);
                            let arg = ClickPayload { row };
                            ex.spawn(async move {
                                let slot = Some(g.acquire().await);
                                let call = covered(
                                    slot,
                                    ScopedFuture::new(lua.clone(), handle, func.call_async::<()>(arg)),
                                );
                                if let Err(e) = call.await {
                                    tracing::warn!(tool_use_id, error = %e, "live click failed");
                                }
                            })
                            .detach();
                        }
                        Request::ClickRegion { id, span, client } => {
                            if let Some((func, plugin)) = bar::click_callback(&rt.lua, id) {
                                let owner = crate::orchestration::plugin_authority(&rt.lua, plugin.clone());
                                let mut cell = TaskCell::new(CancelToken::none(), None, None);
                                cell.client = client;
                                let handle = cell.into_handle();
                                let lua = rt.lua.clone();
                                let g = Rc::clone(&gate);
                                ex.spawn(async move {
                                    let slot = Some(g.acquire().await);
                                    let run = async {
                                        bind_plugin_owner(&lua, plugin, owner)?;
                                        func.call_async::<()>(span).await
                                    };
                                    let call = covered(slot, ScopedFuture::new(lua.clone(), handle, run));
                                    if let Err(e) = call.await {
                                        tracing::warn!(id, error = %e, "bar item click failed");
                                    }
                                })
                                .detach();
                            }
                        }
                        Request::ToastEvent { id, event } => {
                            toast::deliver_event(&rt.lua, id, event);
                        }
                        Request::Notify { session_id, notice } => {
                            deliver_host_notice(&rt.lua, session_id, notice);
                        }
                        Request::SessionClosed { session_id, agents } => {
                            toast::drop_session(&rt.lua, &session_id);
                            bar::drop_session(&rt.lua, &session_id, &agents);
                        }
                        Request::ChatClosed { agent } => {
                            bar::drop_chat(&rt.lua, agent);
                        }
                        Request::ObserveAgents { manager, tools } => {
                            crate::agent_autocmd::observe(&rt.lua, &manager, tools);
                            if let Ok(root) = manager.root() {
                                crate::api::state::observe(&rt.lua, &manager.journal(), &root);
                            }
                        }
                        Request::FireAutocmd { event, data, agent } => {
                            if event == crate::agent_autocmd::AGENT_CLOSED_EVENT
                                && let Some(agent) = &agent
                                && let Some(mut hooks) =
                                    rt.lua.app_data_mut::<crate::hook::AgentHooks>()
                            {
                                hooks.set(&rt.lua, agent.id(), None);
                            }
                            dispatch_host_autocmd(&rt.lua, &event, &data, agent.as_ref());
                            if event == crate::loader::PLUGINS_LOADED_EVENT {
                                crate::api::keymap::warn_unresolved(&rt.lua);
                            }
                            let root = agent.as_ref().is_none_or(|agent| {
                                agent.snapshot().is_ok_and(|node| node.parent_id.is_none())
                            });
                            if root && event == crate::agent_autocmd::TURN_END_EVENT {
                                rt.lua.gc_collect().ok();
                            }
                        }
                        Request::SplashFrame(work) => {
                            rt.codegen_budgeted();
                            let request = work.value();
                            let pull = splash_frame(
                                &rt.lua,
                                request.width,
                                request.height,
                                request.elapsed_secs,
                                request.fade,
                            )
                            .await;
                            // Unknown drops the reply unanswered, which the
                            // puller reads as "retry", like a superseded pull.
                            work.finish(|request| {
                                let frame = match pull {
                                    SplashPull::Frame(frame) => Some(frame),
                                    SplashPull::Missing => None,
                                    SplashPull::Unknown => return,
                                };
                                let _ = request.reply.send(frame);
                            });
                        }
                        Request::SetVersion { current, latest } => {
                            if let Some(mut info) = rt.lua.app_data_mut::<crate::splash::VersionInfo>() {
                                info.current = current;
                                info.latest = latest;
                            }
                        }
                        Request::ProviderUsageChanged {
                            snapshot,
                            invalidation,
                        } => {
                            crate::api::usage::publish(&rt.lua, snapshot);
                            if let Some(invalidation) = invalidation
                                && let Some(tx) = rt.ui_action_tx.as_ref()
                            {
                                let _ = tx.try_send(UiAction::ProviderUsageAck(
                                    crate::ProviderUsageAck {
                                        invalidation,
                                        bar_generation: bar::generation(&rt.lua),
                                    },
                                ));
                            }
                        }
                        Request::MessageLabel { label, ctx, reply } => {
                            let func = rt
                                .lua
                                .app_data_ref::<LabelPolicies>()
                                .and_then(|policies| policies.function(&rt.lua, label));
                            let Some(func) = func else {
                                reply(None);
                                continue;
                            };
                            let handle = TaskCell::new(CancelToken::none(), None, None).into_handle();
                            let lua = rt.lua.clone();
                            // Counted but never waited for: restores of a whole session may hold
                            // every slot, and a message would show nobody's name until they are done.
                            let slot = GateGuard::new(&gate);
                            ex.spawn(async move {
                                let call = covered(
                                    Some(slot),
                                    ScopedFuture::new(
                                        lua.clone(),
                                        handle,
                                        run_policy(&lua, func, label, *ctx),
                                    ),
                                );
                                reply(call.await);
                            })
                            .detach();
                        }
                        Request::RenderReferences { tokens, reply } => {
                            let lua = rt.lua.clone();
                            let slot = GateGuard::new(&gate);
                            // One deadline for all of them: a slow renderer must not keep the
                            // others from the screen. What is not done by then shows as it is.
                            let deadline = Instant::now() + RENDERER_DEADLINE;
                            ex.spawn(async move {
                                let mut rendered = Vec::with_capacity(tokens.len());
                                for token in &tokens {
                                    let Some(f) = renderer::renderer_for(&lua, token) else {
                                        rendered.push(None);
                                        continue;
                                    };
                                    let cell = TaskCell::new(CancelToken::none(), Some(deadline), None);
                                    let call = ScopedFuture::new(
                                        lua.clone(),
                                        cell.into_handle(),
                                        renderer::render(&lua, f, token),
                                    );
                                    let late = async {
                                        smol::Timer::at(deadline).await;
                                        None
                                    };
                                    rendered.push(or(call, late).await);
                                }
                                drop(slot);
                                reply(rendered);
                            })
                            .detach();
                        }
                        Request::Describe {
                            plugin,
                            tool,
                            dctx,
                            reply,
                        } => {
                            let _ = reply
                                .send(run_describe(&rt.lua, &rt.plugins, &plugin, &tool, &dctx));
                        }
                        Request::StartTool {
                            plugin,
                            tool,
                            input,
                            live,
                            ctx,
                            reply,
                            nested,
                        } => {
                            let func = {
                                let plugins = rt.plugins.borrow();
                                let owner = plugins.get(&*plugin);
                                owner
                                    .and_then(|p| p.tools.get(&*tool))
                                    .and_then(|tk| tk.start.as_ref())
                                    .and_then(|key| rt.lua.registry_value::<Function>(key).ok())
                            };
                            let Some(func) = func else {
                                let _ = reply.send(());
                                continue;
                            };
                            let lua = rt.lua.clone();
                            let g = Rc::clone(&gate);
                            ex.spawn(async move {
                                let slot = match nested {
                                    true => None,
                                    false => Some(g.acquire().await),
                                };
                                covered(
                                    slot,
                                    run_tool_start(
                                        &lua,
                                        func,
                                        &tool,
                                        input,
                                        live,
                                        ctx,
                                    ),
                                )
                                .await;
                                let _ = reply.send(());
                            })
                            .detach();
                        }
                        Request::RunKeybindCallback { id, target, client } => {
                            let func = rt.lua.app_data_ref::<KeymapStore>().and_then(|store| {
                                let plugin = store.snapshot_entries().into_iter().find(|entry| entry.id == id)?.plugin;
                                let key = store.callback_for_id(id)?;
                                Some((rt.lua.registry_value::<Function>(key).ok()?, plugin))
                            });
                            if let Some((func, plugin)) = func {
                                let caller = target.as_ref().map(|target| target.target.clone());
                                let target = crate::orchestration::validate_pinned_target(&rt.lua, target.map(|target| *target));
                                let owner = crate::orchestration::plugin_authority(&rt.lua, plugin.clone());
                                let lua = rt.lua.clone();
                                ex.spawn(async move {
                                    let scope = TaskScope::detached(&lua);
                                    lock_cell(scope.handle()).client = client;
                                    lock_cell(scope.handle()).caller = caller;
                                    if let Ok(Some(target)) = &target {
                                        lock_cell(scope.handle()).pinned_target = Some(target.clone());
                                    }
                                    let run = async {
                                        bind_plugin_owner(&lua, plugin.clone(), owner)?;
                                        let ctx = target
                                            .map_err(mlua::Error::runtime)?
                                            .map(|target| LuaCtx::trusted_context(&lua, target, plugin));
                                        func.call_async::<()>((LuaValue::Nil, ctx)).await
                                    };
                                    if let Err(e) = run_scoped(&lua, scope, run).await {
                                        tracing::warn!(keybind_id = id, error = %e, "keybind callback failed");
                                    }
                                }).detach();
                            }
                        }
                        Request::PickerEvent { id, ev } => {
                            let Some(store) = rt.lua.app_data_ref::<PickerCallbacks>() else {
                                continue;
                            };
                            let Some((func, payload)) = (match ev {
                                PickerEvent::Done => {
                                    store.remove(id);
                                    None
                                }
                                PickerEvent::Change { index } => store
                                    .change_payload(id, index)
                                    .map(|(func, item, index)| (func, Some((item, index)))),
                                PickerEvent::Timeout => store
                                    .timeout_callback(id)
                                    .map(|func| (func, None)),
                            }) else {
                                continue;
                            };
                            let lua = rt.lua.clone();
                            ex.spawn(async move {
                                let call = match payload {
                                    Some((item, index)) => func.call_async::<()>((item, index)),
                                    None => func.call_async::<()>(()),
                                };
                                if let Err(e) = run_detached(&lua, call).await {
                                    tracing::warn!(picker_id = id, error = %e, "picker callback failed");
                                }
                            })
                            .detach();
                        }
                        Request::CollectCompletionItems { ctx, reply } => {
                            let items =
                                run_detached(&rt.lua, completion::collect_completion_items(&rt.lua, &ctx))
                                    .await;
                            reply(items);
                        }
                        Request::CollectCommandArgumentItems(work) => {
                            let request = work.value();
                            let items = run_command_completion_scoped(
                                &rt.lua,
                                request.cancel.clone(),
                                crate::api::completion::collect_command_argument_items(
                                    &rt.lua,
                                    &request.context,
                                    request.callbacks.as_deref(),
                                ),
                            )
                            .await
                            .unwrap_or_default();
                            work.finish(|request| {
                                let _ = request.reply.send(items);
                            });
                        }
                        Request::CommandArgumentLifecycle(work) => {
                            if !work.is_superseded() {
                                let request = work.value();
                                let _ = run_command_completion_scoped(
                                    &rt.lua,
                                    request.cancel.clone(),
                                    crate::api::completion::run_command_argument_lifecycle(
                                        &rt.lua,
                                        request,
                                    ),
                                )
                                .await;
                            }
                            work.finish(drop);
                        }
                        Request::ExpandReferences {
                            text,
                            surface,
                            reply,
                        } => {
                            let expansion = completion::expand_text(&rt.lua, &text, surface);
                            let res = run_detached(&rt.lua, expansion).await;
                            reply(res);
                        }
                        Request::SetSessionOption {
                            coordinator,
                            id,
                            value,
                            publication,
                            cancel,
                            reply,
                        } => {
                            let snapshot = coordinator.read().options();
                            let validation = snapshot
                                .options
                                .iter()
                                .find(|option| option.definition.id == id)
                                .map_or(Ok(()), |option| {
                                    validate_option_value(&rt.lua, option, &value)
                                });
                            // Detached: a model change prepares its provider,
                            // and a Lua provider's prepare runs on this loop.
                            ex.spawn(async move {
                                let result = match validation {
                                    Ok(()) => coordinator
                                        .set_option_if_version_with_claim(
                                            id,
                                            value,
                                            Some(snapshot.version),
                                            publication,
                                            Arc::new(move |publication| {
                                                if cancel.claim_publication(publication) {
                                                    Ok(())
                                                } else {
                                                    Err(Arc::from(AgentApiError::InvocationExpired.message()))
                                                }
                                            }),
                                        )
                                        .await
                                        .map_err(Into::into),
                                    Err(error) => Err(
                                        makima_agent::config_change::ConfigChangeError::from(error)
                                            .into(),
                                    ),
                                };
                                let _ = reply.send(result);
                            })
                            .detach();
                        }
                    }
                }
                rt.shutdown.store(true, Ordering::Release);
                // Flume retains queued requests after disconnecting its last receiver.
                // A rendezvous channel lets us drain without accepting more requests.
                drop(reactivation_rx.drain());
                drop(reactivation_rx);
                tool_cancels.cancel_all();
                mutable_cancels.cancel_all();
                mutable_gate.drain().await;
                tool_calls.drain().await;
            }));
            crate::api::agent::detach_all_agents(&rt.lua);
            for (_, producer) in rt
                .command_producers
                .lock_unpoisoned()
                .drain()
            {
                producer.remove();
            }
            // Clones of the host (`EventHandle`, `LuaTool`) can still hold
            // a live sender, so dropping the receivers alone does not free
            // queued requests. Drain them so queued command work is dropped.
            for _ in rx.drain() {}
            for _ in prio_rx.drain() {}
            // Nobody cancels an auth check, so a provider call can still be
            // pending. Its processes end here, whatever else keeps the VM.
            with_jobs(&rt.lua, |store| store.kill_all());
            // Dropping `rt` collects the VM's garbage for the last time, and a
            // pending call that is dropped may leave some that holds the VM.
            drop(ex);
            drop(rt);
            drop((gate, callbacks, mutable_gate, tool_calls));
            // The VM is closed. What was sent since the last drain would stay
            // queued as long as a handle lives, and an event holds its agent.
            for _ in rx.drain() {}
            for _ in prio_rx.drain() {}
        })
        .map_err(|e| PluginError::Io {
            path: PathBuf::from("lua-thread"),
            source: e,
        })?;

    init_rx.recv().map_err(|_| PluginError::Lua {
        plugin: "<init>".to_owned(),
        source: mlua::Error::runtime("lua thread exited before init completed"),
    })??;

    Ok(LuaThread {
        lanes,
        #[cfg(debug_assertions)]
        command_generations,
        join: Some(handle),
        shutdown,
        keymap_reader,
        hint_reader,
        bar_reader,
        toast_reader,
        views,
        ui_action_rx,
        modes,
        session_options,
    })
}
